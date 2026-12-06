use std::{
    collections::BTreeMap,
    fs,
    path::{Path, PathBuf},
    process::Command,
    sync::{Arc, Mutex},
    time::Duration,
};

use chrono::Utc;
use serde_json::{json, Value};
use tempfile::tempdir;
use tokio_util::sync::CancellationToken;

use orch_runtime::{
    acceptance::RealAcceptanceRunner,
    config::Config,
    domain::{
        Access, CleanupState, DiffSummary, ExecutionState, FailureClass, TaskBrief,
        RECEIPT_MAX_BYTES,
    },
    git::{self, GitFinalizeHandler},
    mcp::McpServer,
    scheduler::{
        AcceptanceOutcome, AcceptanceRunner, AttemptOutcome, AttemptRequest, BoxFuture,
        MockAcceptanceRunner, MockFinalizeHandler, MockHealthChecker, MockWorkerExecutor,
        Scheduler, WorkerExecutor,
    },
    store::Store,
};

fn git_cmd(cwd: &Path, args: &[&str]) -> String {
    let out = Command::new("git")
        .args(args)
        .current_dir(cwd)
        .env("GIT_AUTHOR_NAME", "Orch Test")
        .env("GIT_AUTHOR_EMAIL", "orch@example.com")
        .env("GIT_COMMITTER_NAME", "Orch Test")
        .env("GIT_COMMITTER_EMAIL", "orch@example.com")
        .output()
        .expect("run git");
    assert!(
        out.status.success(),
        "git {:?} failed: {}",
        args,
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8_lossy(&out.stdout).trim().to_owned()
}

fn init_test_git_repo(dir: &Path) -> PathBuf {
    let repo_root = dir.join("repo");
    fs::create_dir_all(&repo_root).unwrap();
    git_cmd(&repo_root, &["init", "-b", "main"]);
    fs::write(repo_root.join("README.md"), "base repo\n").unwrap();
    git_cmd(&repo_root, &["add", "README.md"]);
    git_cmd(&repo_root, &["commit", "-m", "initial"]);
    git_cmd(
        &repo_root,
        &["update-ref", "refs/heads/orch/integration", "HEAD"],
    );
    repo_root
}

fn write_test_config(dir: &Path, repo_root: &Path) -> (PathBuf, Config) {
    let cfg_path = dir.join("orch.toml");
    let toml_str = format!(
        r#"
schema_version = 1

[runtime]
db_path = "{}"
worktree_root = "{}"
artifact_root = "{}"
wait_interval_ms = 25

[workers.hydrogen]
gateway_endpoint_env = "ORCH_GEMLATCH_LOCAL_ENDPOINT"

[workers.sol]
model = "agentrouter/gpt-6.2-sol"
credential_env = "ORCH_SOL_CREDENTIAL"

[repos.orch-pilot]
root = "{}"
target_ref = "refs/heads/orch/integration"
"#,
        dir.join("state/orch.sqlite3")
            .to_string_lossy()
            .replace('\\', "\\\\"),
        dir.join("state/worktrees")
            .to_string_lossy()
            .replace('\\', "\\\\"),
        dir.join("state/artifacts")
            .to_string_lossy()
            .replace('\\', "\\\\"),
        repo_root.to_string_lossy().replace('\\', "\\\\"),
    );
    fs::write(&cfg_path, toml_str).unwrap();
    let cfg = Config::load(&cfg_path).unwrap();
    (cfg_path, cfg)
}

fn write_brief(repo_id: &str, objective: &str) -> TaskBrief {
    TaskBrief {
        schema_version: 1,
        repo_id: repo_id.to_owned(),
        kind: "fix".to_owned(),
        access: Access::Write,
        objective: objective.to_owned(),
        context_files: vec![],
        allowed_globs: vec!["**".to_owned()],
        forbidden_paths: vec![".git/**".to_owned()],
        checks: vec![],
        upstream_artifacts: BTreeMap::new(),
        attempt_timeout_s: Some(30),
        task_deadline_s: Some(120),
        interaction_policy: None,
        second_review: None,
        request_id: None,
    }
}

fn read_brief(
    repo_id: &str,
    objective: &str,
    upstream_artifacts: BTreeMap<String, String>,
) -> TaskBrief {
    TaskBrief {
        schema_version: 1,
        repo_id: repo_id.to_owned(),
        kind: "recon".to_owned(),
        access: Access::Read,
        objective: objective.to_owned(),
        context_files: vec![],
        allowed_globs: vec![],
        forbidden_paths: vec![],
        checks: vec![],
        upstream_artifacts,
        attempt_timeout_s: Some(30),
        task_deadline_s: Some(120),
        interaction_policy: None,
        second_review: None,
        request_id: None,
    }
}

fn parse_tool_text(resp: &Value) -> (bool, Value) {
    let result = resp.get("result").expect("jsonrpc result");
    let is_err = result
        .get("isError")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let text = result["content"][0]["text"]
        .as_str()
        .expect("tool content text");
    let parsed: Value = serde_json::from_str(text).expect("tool json text");
    (is_err, parsed)
}

#[tokio::test]
async fn test_1_dispatch_graph_static_validation_and_idempotency() {
    let dir = tempdir().unwrap();
    let repo_root = dir.path().join("repo");
    fs::create_dir_all(&repo_root).unwrap();
    let (_cfg_path, cfg) = write_test_config(dir.path(), &repo_root);
    let mut store = Store::open(&cfg.runtime.db_path).unwrap();
    store.sync_repos(&cfg).unwrap();

    let scheduler = Arc::new(Scheduler::with_mocks(Arc::new(Mutex::new(store)), cfg));
    let mcp = McpServer::new(Arc::clone(&scheduler));

    // 1. Cycle rejection
    let cycle_resp = mcp
        .handle_request(&json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/call",
            "params": {
                "name": "dispatch_graph",
                "arguments": {
                    "schema_version": 1,
                    "repo_id": "orch-pilot",
                    "request_id": "req_cycle",
                    "nodes": [
                        { "node_id": "A", "brief": write_brief("orch-pilot", "a"), "depends_on": ["B"] },
                        { "node_id": "B", "brief": write_brief("orch-pilot", "b"), "depends_on": ["A"] }
                    ],
                    "result_node_ids": ["B"]
                }
            }
        }))
        .await
        .unwrap();
    let (is_err, val) = parse_tool_text(&cycle_resp);
    assert!(is_err);
    assert_eq!(val["error"], "validation_error");

    // 2. Missing dependency rejection
    let missing_dep_resp = mcp
        .handle_request(&json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "tools/call",
            "params": {
                "name": "dispatch_graph",
                "arguments": {
                    "schema_version": 1,
                    "repo_id": "orch-pilot",
                    "request_id": "req_missing",
                    "nodes": [
                        { "node_id": "A", "brief": write_brief("orch-pilot", "a"), "depends_on": ["NOPE"] }
                    ],
                    "result_node_ids": ["A"]
                }
            }
        }))
        .await
        .unwrap();
    let (is_err, val) = parse_tool_text(&missing_dep_resp);
    assert!(is_err);
    assert_eq!(val["error"], "validation_error");

    // 3. Duplicate node_id rejection
    let dup_node_resp = mcp
        .handle_request(&json!({
            "jsonrpc": "2.0",
            "id": 3,
            "method": "tools/call",
            "params": {
                "name": "dispatch_graph",
                "arguments": {
                    "schema_version": 1,
                    "repo_id": "orch-pilot",
                    "request_id": "req_dup",
                    "nodes": [
                        { "node_id": "A", "brief": write_brief("orch-pilot", "a1"), "depends_on": [] },
                        { "node_id": "A", "brief": write_brief("orch-pilot", "a2"), "depends_on": [] }
                    ],
                    "result_node_ids": ["A"]
                }
            }
        }))
        .await
        .unwrap();
    let (is_err, val) = parse_tool_text(&dup_node_resp);
    assert!(is_err);
    assert_eq!(val["error"], "validation_error");

    // 4. Cross-repo brief rejection
    let cross_repo_resp = mcp
        .handle_request(&json!({
            "jsonrpc": "2.0",
            "id": 4,
            "method": "tools/call",
            "params": {
                "name": "dispatch_graph",
                "arguments": {
                    "schema_version": 1,
                    "repo_id": "orch-pilot",
                    "request_id": "req_cross",
                    "nodes": [
                        { "node_id": "A", "brief": write_brief("other-repo", "a"), "depends_on": [] }
                    ],
                    "result_node_ids": ["A"]
                }
            }
        }))
        .await
        .unwrap();
    let (is_err, val) = parse_tool_text(&cross_repo_resp);
    assert!(is_err);
    assert_eq!(val["error"], "validation_error");

    // 5. Undeclared upstream_artifacts placeholder rejection
    let mut bad_art = BTreeMap::new();
    bad_art.insert("leak".to_owned(), "{{X.report_path}}".to_owned());
    let bad_art_resp = mcp
        .handle_request(&json!({
            "jsonrpc": "2.0",
            "id": 5,
            "method": "tools/call",
            "params": {
                "name": "dispatch_graph",
                "arguments": {
                    "schema_version": 1,
                    "repo_id": "orch-pilot",
                    "request_id": "req_bad_art",
                    "nodes": [
                        { "node_id": "X", "brief": write_brief("orch-pilot", "x"), "depends_on": [] },
                        { "node_id": "Y", "brief": read_brief("orch-pilot", "y", bad_art), "depends_on": [] }
                    ],
                    "result_node_ids": ["X"]
                }
            }
        }))
        .await
        .unwrap();
    let (is_err, val) = parse_tool_text(&bad_art_resp);
    assert!(is_err);
    assert_eq!(val["error"], "validation_error");

    // 6. Idempotent replay & conflict
    let valid_args = json!({
        "schema_version": 1,
        "repo_id": "orch-pilot",
        "request_id": "req_idem_ok",
        "nodes": [
            { "node_id": "A", "brief": write_brief("orch-pilot", "a"), "depends_on": [] }
        ],
        "result_node_ids": ["A"]
    });
    let r1 = mcp
        .handle_request(&json!({
            "jsonrpc": "2.0", "id": 6, "method": "tools/call",
            "params": { "name": "dispatch_graph", "arguments": valid_args }
        }))
        .await
        .unwrap();
    let (is_err, v1) = parse_tool_text(&r1);
    assert!(!is_err);
    assert_eq!(v1["deduplicated"], false);
    let g_id = v1["graph_id"].as_str().unwrap().to_owned();
    assert!(g_id.starts_with("g_"));

    let r2 = mcp
        .handle_request(&json!({
            "jsonrpc": "2.0", "id": 7, "method": "tools/call",
            "params": { "name": "dispatch_graph", "arguments": valid_args }
        }))
        .await
        .unwrap();
    let (is_err, v2) = parse_tool_text(&r2);
    assert!(!is_err);
    assert_eq!(v2["deduplicated"], true);
    assert_eq!(v2["graph_id"], g_id);

    let conflict_args = json!({
        "schema_version": 1,
        "repo_id": "orch-pilot",
        "request_id": "req_idem_ok",
        "nodes": [
            { "node_id": "A", "brief": write_brief("orch-pilot", "different"), "depends_on": [] }
        ],
        "result_node_ids": ["A"]
    });
    let r3 = mcp
        .handle_request(&json!({
            "jsonrpc": "2.0", "id": 8, "method": "tools/call",
            "params": { "name": "dispatch_graph", "arguments": conflict_args }
        }))
        .await
        .unwrap();
    let (is_err, v3) = parse_tool_text(&r3);
    assert!(is_err);
    assert_eq!(v3["error"], "idempotency_conflict");
}

struct DagGitWorker {
    c_saw_file2: Arc<Mutex<bool>>,
    c_saw_artifacts: Arc<Mutex<bool>>,
}

impl WorkerExecutor for DagGitWorker {
    fn execute<'a>(&'a self, req: AttemptRequest) -> BoxFuture<'a, AttemptOutcome> {
        Box::pin(async move {
            let node_id = req.task.node_id.as_deref().unwrap_or("");
            match node_id {
                "A" => {
                    let wt = req.worktree_path.as_ref().expect("A worktree");
                    fs::write(wt.join("file1.txt"), "from node A\n").unwrap();
                    AttemptOutcome::Completed {
                        session_id: "s_a".to_owned(),
                        candidate_oid: None,
                        summary: "Node A wrote file1.txt".to_owned(),
                        diff_stats: None,
                        usage: None,
                    }
                }
                "B" => {
                    let wt = req.worktree_path.as_ref().expect("B worktree");
                    let f1 =
                        fs::read_to_string(wt.join("file1.txt")).expect("B must see file1.txt");
                    assert_eq!(f1.trim(), "from node A");
                    fs::write(wt.join("file2.txt"), "from node B\n").unwrap();
                    AttemptOutcome::Completed {
                        session_id: "s_b".to_owned(),
                        candidate_oid: None,
                        summary: "Node B wrote file2.txt".to_owned(),
                        diff_stats: None,
                        usage: None,
                    }
                }
                "C" => {
                    let wt = req.worktree_path.as_ref().expect("C ro worktree");
                    let has_f2 = wt.join("file2.txt").exists();
                    *self.c_saw_file2.lock().unwrap() = has_f2;
                    let has_report = req
                        .upstream_artifact_paths
                        .get("b_report")
                        .is_some_and(|p| p.exists());
                    let has_diff = req
                        .upstream_artifact_paths
                        .get("b_diff")
                        .is_some_and(|p| p.exists());
                    *self.c_saw_artifacts.lock().unwrap() = has_report && has_diff;
                    AttemptOutcome::Completed {
                        session_id: "s_c".to_owned(),
                        candidate_oid: None,
                        summary: "Node C verified B".to_owned(),
                        diff_stats: None,
                        usage: None,
                    }
                }
                other => panic!("unexpected node_id {other}"),
            }
        })
    }
}

#[tokio::test]
async fn test_2_three_node_dag_branch_inheritance_and_real_git_worktree() {
    let dir = tempdir().unwrap();
    let repo_root = init_test_git_repo(dir.path());
    let (cfg_path, cfg) = write_test_config(dir.path(), &repo_root);
    let mut store = Store::open(&cfg.runtime.db_path).unwrap();
    store.sync_repos(&cfg).unwrap();
    let store_arc = Arc::new(Mutex::new(store));

    let c_saw_file2 = Arc::new(Mutex::new(false));
    let c_saw_artifacts = Arc::new(Mutex::new(false));
    let worker = Arc::new(DagGitWorker {
        c_saw_file2: Arc::clone(&c_saw_file2),
        c_saw_artifacts: Arc::clone(&c_saw_artifacts),
    });
    let acceptance = Arc::new(RealAcceptanceRunner::new(
        Arc::clone(&store_arc),
        cfg.clone(),
    ));
    let finalize = Arc::new(GitFinalizeHandler::new(
        Arc::clone(&store_arc),
        cfg.clone(),
        Arc::clone(&acceptance) as Arc<dyn AcceptanceRunner>,
    ));
    let scheduler = Arc::new(
        Scheduler::new(
            Arc::clone(&store_arc),
            cfg.clone(),
            worker,
            acceptance,
            finalize,
            Arc::new(MockHealthChecker::default()),
        )
        .with_git_management(true),
    );
    let mcp = McpServer::new(Arc::clone(&scheduler));

    let mut c_arts = BTreeMap::new();
    c_arts.insert("b_report".to_owned(), "{{B.report_path}}".to_owned());
    c_arts.insert("b_diff".to_owned(), "{{B.diff_path}}".to_owned());

    let dg = mcp
        .handle_request(&json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/call",
            "params": {
                "name": "dispatch_graph",
                "arguments": {
                    "schema_version": 1,
                    "repo_id": "orch-pilot",
                    "request_id": "req_3node",
                    "nodes": [
                        { "node_id": "A", "brief": write_brief("orch-pilot", "write file1"), "depends_on": [] },
                        { "node_id": "B", "brief": write_brief("orch-pilot", "write file2"), "depends_on": [], "base_from": "A" },
                        { "node_id": "C", "brief": read_brief("orch-pilot", "inspect B", c_arts), "depends_on": ["B"] }
                    ],
                    "result_node_ids": ["B"]
                }
            }
        }))
        .await
        .unwrap();
    let (is_err, dg_val) = parse_tool_text(&dg);
    assert!(!is_err, "dispatch_graph failed: {dg_val}");
    let graph_id = dg_val["graph_id"].as_str().unwrap().to_owned();

    let shutdown = CancellationToken::new();
    let sched_clone = Arc::clone(&scheduler);
    let sched_shutdown = shutdown.clone();
    let sched_handle = tokio::spawn(async move {
        let _ = sched_clone.run(sched_shutdown).await;
    });

    let wait_out = tokio::task::spawn_blocking({
        let cfg_path = cfg_path.clone();
        let graph_id = graph_id.clone();
        move || {
            Command::new(env!("CARGO_BIN_EXE_orch"))
                .args(["wait", &graph_id, "--config"])
                .arg(&cfg_path)
                .args(["--timeout", "20"])
                .output()
                .expect("run orch wait")
        }
    })
    .await
    .unwrap();

    shutdown.cancel();
    let _ = sched_handle.await;

    assert_eq!(
        wait_out.status.code(),
        Some(0),
        "orch wait failed: stdout={} stderr={}",
        String::from_utf8_lossy(&wait_out.stdout),
        String::from_utf8_lossy(&wait_out.stderr)
    );

    assert!(
        *c_saw_file2.lock().unwrap(),
        "C must see B's file2.txt via RO worktree mount"
    );
    assert!(
        *c_saw_artifacts.lock().unwrap(),
        "C must receive verified B report & diff"
    );

    {
        let store = store_arc.lock().unwrap();
        let tasks = store.list_graph_tasks(&graph_id).unwrap();
        let a = tasks
            .iter()
            .find(|t| t.node_id.as_deref() == Some("A"))
            .unwrap();
        let b = tasks
            .iter()
            .find(|t| t.node_id.as_deref() == Some("B"))
            .unwrap();
        assert_eq!(
            b.base_oid,
            a.candidate_oid.as_deref().expect("A candidate_oid"),
            "B.base_oid must equal A.candidate_oid"
        );
    }

    let collect_resp = mcp
        .handle_request(&json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "tools/call",
            "params": { "name": "task_collect", "arguments": { "id": graph_id } }
        }))
        .await
        .unwrap();
    let (is_err, collect_val) = parse_tool_text(&collect_resp);
    assert!(!is_err);
    assert!(
        collect_resp["result"]["content"][0]["text"]
            .as_str()
            .unwrap()
            .len()
            <= RECEIPT_MAX_BYTES
    );
    assert_eq!(collect_val["execution_state"], "ready");
    assert_eq!(collect_val["nodes"].as_array().unwrap().len(), 3);
}

#[tokio::test]
async fn test_3_branch_failure_skipped_propagation_and_graph_cancel() {
    let dir = tempdir().unwrap();
    let repo_root = dir.path().join("repo");
    fs::create_dir_all(&repo_root).unwrap();
    let (_cfg_path, cfg) = write_test_config(dir.path(), &repo_root);
    let mut store = Store::open(&cfg.runtime.db_path).unwrap();
    store.sync_repos(&cfg).unwrap();
    let store_arc = Arc::new(Mutex::new(store));

    // A fails on Sol with no Hydrogen fallback (Hydrogen unavailable)
    let health = MockHealthChecker::default();
    health.set_status(orch_runtime::scheduler::ChannelHealthStatus {
        worker: orch_runtime::domain::Worker::Hydrogen,
        available: false,
        breaker_state: "open".to_owned(),
        open_until: None,
        consecutive_failures: 0,
        last_failure_class: None,
        detail: Some("disabled".to_owned()),
    });
    let worker = Arc::new(MockWorkerExecutor::with_outcomes([
        AttemptOutcome::ChannelFault {
            failure_class: FailureClass::ExecutionError,
            detail: "boom".to_owned(),
            retry_after_s: None,
        },
        AttemptOutcome::Completed {
            session_id: "s_d".to_owned(),
            candidate_oid: Some("1111111111111111111111111111111111111111".to_owned()),
            summary: "D done".to_owned(),
            diff_stats: Some(DiffSummary {
                files: 1,
                added: 1,
                deleted: 0,
                net_lines: 1,
            }),
            usage: None,
        },
    ]));
    let acceptance = Arc::new(MockAcceptanceRunner::with_outcomes([AcceptanceOutcome {
        passed: true,
        checks_summary: BTreeMap::new(),
        failure_feedback: None,
        diff_stats: None,
    }]));

    let scheduler = Arc::new(Scheduler::new(
        Arc::clone(&store_arc),
        cfg,
        worker,
        acceptance,
        Arc::new(MockFinalizeHandler),
        Arc::new(health),
    ));
    let mcp = McpServer::new(Arc::clone(&scheduler));

    let dg = mcp
        .handle_request(&json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/call",
            "params": {
                "name": "dispatch_graph",
                "arguments": {
                    "schema_version": 1,
                    "repo_id": "orch-pilot",
                    "request_id": "req_skip_prop",
                    "nodes": [
                        { "node_id": "A", "brief": { "schema_version": 1, "repo_id": "orch-pilot", "kind": "fix", "access": "write", "objective": "fail", "allowed_globs": ["a/**"] }, "depends_on": [] },
                        { "node_id": "B", "brief": { "schema_version": 1, "repo_id": "orch-pilot", "kind": "fix", "access": "write", "objective": "depends on A", "allowed_globs": ["a/**"] }, "depends_on": ["A"], "base_from": "A" },
                        { "node_id": "D", "brief": { "schema_version": 1, "repo_id": "orch-pilot", "kind": "fix", "access": "write", "objective": "independent", "allowed_globs": ["d/**"] }, "depends_on": [] }
                    ],
                    "result_node_ids": ["B", "D"]
                }
            }
        }))
        .await
        .unwrap();
    let (_, dg_val) = parse_tool_text(&dg);
    let gid = dg_val["graph_id"].as_str().unwrap().to_owned();

    while scheduler.run_once().await.unwrap() {}

    {
        let store = store_arc.lock().unwrap();
        let g = store.get_graph_record(&gid).unwrap();
        assert_eq!(g.execution_state, ExecutionState::NeedsBrain);
        let tasks = store.list_graph_tasks(&gid).unwrap();
        let a = tasks
            .iter()
            .find(|t| t.node_id.as_deref() == Some("A"))
            .unwrap();
        let b = tasks
            .iter()
            .find(|t| t.node_id.as_deref() == Some("B"))
            .unwrap();
        let d = tasks
            .iter()
            .find(|t| t.node_id.as_deref() == Some("D"))
            .unwrap();
        assert_eq!(a.execution_state, ExecutionState::NeedsBrain);
        assert_eq!(b.execution_state, ExecutionState::Skipped);
        assert_eq!(d.execution_state, ExecutionState::Ready);
    }

    // Cancel propagation test
    let dg2 = mcp
        .handle_request(&json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "tools/call",
            "params": {
                "name": "dispatch_graph",
                "arguments": {
                    "schema_version": 1,
                    "repo_id": "orch-pilot",
                    "request_id": "req_cancel_graph",
                    "nodes": [
                        { "node_id": "A", "brief": write_brief("orch-pilot", "a"), "depends_on": [] },
                        { "node_id": "B", "brief": write_brief("orch-pilot", "b"), "depends_on": ["A"], "base_from": "A" }
                    ],
                    "result_node_ids": ["B"]
                }
            }
        }))
        .await
        .unwrap();
    let (_, dg2_val) = parse_tool_text(&dg2);
    let gid2 = dg2_val["graph_id"].as_str().unwrap().to_owned();

    let cancel_resp = mcp
        .handle_request(&json!({
            "jsonrpc": "2.0",
            "id": 3,
            "method": "tools/call",
            "params": {
                "name": "task_cancel",
                "arguments": { "request_id": "req_cancel_1", "id": gid2, "reason": "stop_all" }
            }
        }))
        .await
        .unwrap();
    let (is_err, cancel_val) = parse_tool_text(&cancel_resp);
    assert!(!is_err);
    assert_eq!(cancel_val["canceled"], true);
    assert_eq!(cancel_val["execution_state"], "canceled");
}

#[tokio::test]
async fn test_4_tampered_artifact_blocks_downstream_execution() {
    let dir = tempdir().unwrap();
    let repo_root = dir.path().join("repo");
    fs::create_dir_all(&repo_root).unwrap();
    let (_cfg_path, cfg) = write_test_config(dir.path(), &repo_root);
    let mut store = Store::open(&cfg.runtime.db_path).unwrap();
    store.sync_repos(&cfg).unwrap();
    let store_arc = Arc::new(Mutex::new(store));

    let worker = Arc::new(MockWorkerExecutor::with_outcomes([
        AttemptOutcome::Completed {
            session_id: "s_a".to_owned(),
            candidate_oid: Some("1111111111111111111111111111111111111111".to_owned()),
            summary: "authentic report".to_owned(),
            diff_stats: None,
            usage: None,
        },
        AttemptOutcome::Completed {
            session_id: "s_b".to_owned(),
            candidate_oid: None,
            summary: "should never run".to_owned(),
            diff_stats: None,
            usage: None,
        },
    ]));
    let acceptance = Arc::new(MockAcceptanceRunner::with_outcomes([AcceptanceOutcome {
        passed: true,
        checks_summary: BTreeMap::new(),
        failure_feedback: None,
        diff_stats: None,
    }]));

    let scheduler = Arc::new(Scheduler::new(
        Arc::clone(&store_arc),
        cfg.clone(),
        Arc::clone(&worker) as Arc<dyn WorkerExecutor>,
        acceptance,
        Arc::new(MockFinalizeHandler),
        Arc::new(MockHealthChecker::default()),
    ));
    let mcp = McpServer::new(Arc::clone(&scheduler));

    let mut b_arts = BTreeMap::new();
    b_arts.insert("a_rep".to_owned(), "{{A.report_path}}".to_owned());

    let dg = mcp
        .handle_request(&json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/call",
            "params": {
                "name": "dispatch_graph",
                "arguments": {
                    "schema_version": 1,
                    "repo_id": "orch-pilot",
                    "request_id": "req_tamper",
                    "nodes": [
                        { "node_id": "A", "brief": write_brief("orch-pilot", "produce report"), "depends_on": [] },
                        { "node_id": "B", "brief": read_brief("orch-pilot", "consume report", b_arts), "depends_on": ["A"] }
                    ],
                    "result_node_ids": ["A"]
                }
            }
        }))
        .await
        .unwrap();
    let (_, dg_val) = parse_tool_text(&dg);
    let gid = dg_val["graph_id"].as_str().unwrap().to_owned();
    let a_id = dg_val["node_task_ids"]["A"].as_str().unwrap().to_owned();

    // Run only A
    assert!(scheduler.run_once().await.unwrap());

    // Tamper 1 byte of A's published report artifact on disk
    let art_rel = {
        let store = store_arc.lock().unwrap();
        store
            .get_latest_task_artifact(&a_id, "report")
            .unwrap()
            .unwrap()
            .rel_path
    };
    let art_path = cfg.runtime.artifact_root.join(art_rel);
    let mut bytes = fs::read(&art_path).unwrap();
    bytes[0] ^= 0xFF;
    fs::write(&art_path, bytes).unwrap();

    // Run B -> should be blocked before worker is called
    assert!(scheduler.run_once().await.unwrap());
    assert_eq!(
        worker.recorded_requests().len(),
        1,
        "B must not be sent to worker"
    );

    let store = store_arc.lock().unwrap();
    let g = store.get_graph_record(&gid).unwrap();
    assert_eq!(g.execution_state, ExecutionState::Failed);
    let tasks = store.list_graph_tasks(&gid).unwrap();
    let b = tasks
        .iter()
        .find(|t| t.node_id.as_deref() == Some("B"))
        .unwrap();
    assert_eq!(b.execution_state, ExecutionState::Failed);
    assert_eq!(b.reason_code, "upstream_artifact_verification_failed");
}

#[tokio::test]
async fn test_5_read_lease_protects_upstream_worktree_until_released() {
    let dir = tempdir().unwrap();
    let repo_root = init_test_git_repo(dir.path());
    let (_cfg_path, cfg) = write_test_config(dir.path(), &repo_root);
    let mut store = Store::open(&cfg.runtime.db_path).unwrap();
    store.sync_repos(&cfg).unwrap();

    let base_oid = git::resolve_oid(&repo_root, "refs/heads/orch/integration")
        .await
        .unwrap();
    let enqueued = store
        .enqueue_task_idempotent(
            "dispatch",
            "req_lease_wt",
            &write_brief("orch-pilot", "wt"),
            &base_oid,
            cfg.runtime.task_defaults(),
        )
        .unwrap();
    let task_id = enqueued.receipt.id;
    let wt_path = git::create_task_worktree(
        &mut store,
        &repo_root,
        &cfg.runtime.worktree_root,
        "orch-pilot",
        &task_id,
        &base_oid,
    )
    .await
    .unwrap();
    assert!(wt_path.exists());

    store.acquire_worktree_lease(&task_id).unwrap();
    let store_arc = Arc::new(Mutex::new(store));

    let state1 = git::cleanup_task_worktree_guarded(&store_arc, &cfg, &task_id).await;
    assert_eq!(state1, CleanupState::CleanupPending);
    assert!(
        wt_path.exists(),
        "worktree must remain while read lease is active"
    );

    {
        let mut s = store_arc.lock().unwrap();
        s.release_worktree_lease(&task_id).unwrap();
    }

    let state2 = git::cleanup_task_worktree_guarded(&store_arc, &cfg, &task_id).await;
    assert_eq!(state2, CleanupState::Removed);
    assert!(
        !wt_path.exists(),
        "worktree must be removed after lease release"
    );
}

#[tokio::test]
async fn test_6_graph_deadline_timeout_and_cli_exit_code_12() {
    let dir = tempdir().unwrap();
    let repo_root = dir.path().join("repo");
    fs::create_dir_all(&repo_root).unwrap();
    let (cfg_path, cfg) = write_test_config(dir.path(), &repo_root);
    let mut store = Store::open(&cfg.runtime.db_path).unwrap();
    store.sync_repos(&cfg).unwrap();
    let store_arc = Arc::new(Mutex::new(store));

    let worker = Arc::new(MockWorkerExecutor::with_outcomes([
        AttemptOutcome::Completed {
            session_id: "s1".to_owned(),
            candidate_oid: None,
            summary: "slow".to_owned(),
            diff_stats: None,
            usage: None,
        },
    ]));
    worker.set_delay(Duration::from_secs(5));

    let scheduler = Arc::new(Scheduler::new(
        Arc::clone(&store_arc),
        cfg,
        worker,
        Arc::new(MockAcceptanceRunner::with_outcomes([])),
        Arc::new(MockFinalizeHandler),
        Arc::new(MockHealthChecker::default()),
    ));
    let mcp = McpServer::new(Arc::clone(&scheduler));

    let dg = mcp
        .handle_request(&json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/call",
            "params": {
                "name": "dispatch_graph",
                "arguments": {
                    "schema_version": 1,
                    "repo_id": "orch-pilot",
                    "request_id": "req_g_timeout",
                    "graph_deadline_s": 1,
                    "nodes": [
                        { "node_id": "A", "brief": write_brief("orch-pilot", "slow A"), "depends_on": [] },
                        { "node_id": "B", "brief": write_brief("orch-pilot", "queued B"), "depends_on": ["A"], "base_from": "A" }
                    ],
                    "result_node_ids": ["B"]
                }
            }
        }))
        .await
        .unwrap();
    let (_, dg_val) = parse_tool_text(&dg);
    let graph_id = dg_val["graph_id"].as_str().unwrap().to_owned();

    let shutdown = CancellationToken::new();
    let sched_clone = Arc::clone(&scheduler);
    let sched_shutdown = shutdown.clone();
    let sched_handle = tokio::spawn(async move {
        let _ = sched_clone.run(sched_shutdown).await;
    });

    // Wait until graph deadline expires and scheduler times out the graph
    tokio::time::sleep(Duration::from_millis(1400)).await;
    {
        let mut store = store_arc.lock().unwrap();
        let _ = store.timeout_expired_graphs(Utc::now());
    }

    let wait_out = tokio::task::spawn_blocking({
        let cfg_path = cfg_path.clone();
        let graph_id = graph_id.clone();
        move || {
            Command::new(env!("CARGO_BIN_EXE_orch"))
                .args(["wait", &graph_id, "--config"])
                .arg(&cfg_path)
                .args(["--timeout", "10"])
                .output()
                .expect("run orch wait")
        }
    })
    .await
    .unwrap();

    shutdown.cancel();
    let _ = sched_handle.await;

    assert_eq!(
        wait_out.status.code(),
        Some(12),
        "expected exit code 12 (timed_out), got {:?}, stdout={}",
        wait_out.status.code(),
        String::from_utf8_lossy(&wait_out.stdout)
    );
}

#[tokio::test]
async fn test_7_recover_on_startup_resets_orphaned_read_leases_for_cleanup() {
    let dir = tempdir().unwrap();
    let repo_root = init_test_git_repo(dir.path());
    let (_cfg_path, cfg) = write_test_config(dir.path(), &repo_root);
    let mut store = Store::open(&cfg.runtime.db_path).unwrap();
    store.sync_repos(&cfg).unwrap();

    let base_oid = git::resolve_oid(&repo_root, "refs/heads/orch/integration")
        .await
        .unwrap();
    let task_id = store
        .enqueue_task_idempotent(
            "dispatch",
            "req_recover_lease",
            &write_brief("orch-pilot", "crash lease"),
            &base_oid,
            cfg.runtime.task_defaults(),
        )
        .unwrap()
        .receipt
        .id;
    let wt_path = git::create_task_worktree(
        &mut store,
        &repo_root,
        &cfg.runtime.worktree_root,
        "orch-pilot",
        &task_id,
        &base_oid,
    )
    .await
    .unwrap();
    assert!(wt_path.exists());

    let art_id = store
        .register_artifact(&orch_runtime::store::NewArtifactRecord {
            task_id: task_id.clone(),
            attempt_id: None,
            kind: "diff".to_owned(),
            rel_path: "diff.patch".to_owned(),
            sha256: "0000000000000000000000000000000000000000000000000000000000000000".to_owned(),
            byte_len: 12,
            candidate_oid: Some(base_oid.clone()),
        })
        .unwrap();

    // Simulate crash leaving non-zero worktree & artifact read leases
    store.acquire_worktree_lease(&task_id).unwrap();
    store.acquire_artifact_lease(&art_id).unwrap();
    assert!(store.has_active_read_leases(&task_id).unwrap());
    assert_eq!(
        store
            .get_latest_task_artifact(&task_id, "diff")
            .unwrap()
            .unwrap()
            .read_lease_count,
        1
    );

    let store_arc = Arc::new(Mutex::new(store));
    let before = git::cleanup_task_worktree_guarded(&store_arc, &cfg, &task_id).await;
    assert_eq!(before, CleanupState::CleanupPending);
    assert!(wt_path.exists());

    // Startup recovery must clear orphaned read leases so worktree cleanup can succeed
    {
        let mut s = store_arc.lock().unwrap();
        s.recover_on_startup(Utc::now()).unwrap();
        assert!(!s.has_active_read_leases(&task_id).unwrap());
        assert_eq!(
            s.get_latest_task_artifact(&task_id, "diff")
                .unwrap()
                .unwrap()
                .read_lease_count,
            0
        );
    }

    let after = git::cleanup_task_worktree_guarded(&store_arc, &cfg, &task_id).await;
    assert_eq!(after, CleanupState::Removed);
    assert!(!wt_path.exists());
}

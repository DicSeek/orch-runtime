use std::{
    collections::BTreeMap,
    fs,
    path::{Path, PathBuf},
    process::Command,
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc, Mutex,
    },
    time::Duration,
};

use serde_json::{json, Value};
use tempfile::tempdir;
use tokio::sync::Barrier;
use tokio_util::sync::CancellationToken;

use orch_runtime::{
    acceptance::RealAcceptanceRunner,
    config::Config,
    domain::{Access, CleanupState, DiffSummary, ExecutionState, FinalizeState, TaskBrief},
    git::GitFinalizeHandler,
    mcp::McpServer,
    scheduler::{
        AttemptOutcome, AttemptRequest, BoxFuture, MockAcceptanceRunner, MockFinalizeHandler,
        MockHealthChecker, Scheduler, WorkerExecutor,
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
    fs::write(repo_root.join("README.md"), "line 1\nline 2\n").unwrap();
    git_cmd(&repo_root, &["add", "README.md"]);
    git_cmd(&repo_root, &["commit", "-m", "initial"]);
    git_cmd(
        &repo_root,
        &["update-ref", "refs/heads/orch/integration", "HEAD"],
    );
    repo_root
}

fn write_test_config(dir: &Path, repo_root: &Path, policy: &str, sol_max: u32) -> Config {
    let cfg_path = dir.join("orch.toml");
    let toml_str = format!(
        r#"
schema_version = 1

[runtime]
db_path = "{}"
worktree_root = "{}"
artifact_root = "{}"
wait_interval_ms = 20
second_review = "off"
sol_max_parallel = {}
path_conflict_policy = "{}"

[workers.hydrogen]
gateway_endpoint_env = "ORCH_GEMLATCH_LOCAL_ENDPOINT"

[workers.sol]
model = "gpt-5-codex"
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
        sol_max,
        policy,
        repo_root.to_string_lossy().replace('\\', "\\\\"),
    );
    fs::write(&cfg_path, toml_str).unwrap();
    Config::load(&cfg_path).unwrap()
}

fn write_brief_globs(repo_id: &str, objective: &str, allowed_globs: Vec<&str>) -> TaskBrief {
    TaskBrief {
        schema_version: 1,
        repo_id: Some(repo_id.to_owned()),
        repo_path: None,
        kind: "fix".to_owned(),
        access: Access::Write,
        objective: objective.to_owned(),
        context_files: vec![],
        allowed_globs: allowed_globs.into_iter().map(str::to_owned).collect(),
        forbidden_paths: vec![".git/**".to_owned()],
        checks: vec![],
        upstream_artifacts: BTreeMap::new(),
        attempt_timeout_s: Some(30),
        effort: None,
        task_deadline_s: Some(120),
        interaction_policy: None,
        second_review: None,
        auto_merge: None,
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

struct BarrierWorker {
    active: Arc<AtomicUsize>,
    peak: Arc<AtomicUsize>,
    started_count: Arc<AtomicUsize>,
    barrier: Arc<Barrier>,
}

impl WorkerExecutor for BarrierWorker {
    fn execute<'a>(&'a self, req: AttemptRequest) -> BoxFuture<'a, AttemptOutcome> {
        Box::pin(async move {
            let cur = self.active.fetch_add(1, Ordering::SeqCst) + 1;
            self.peak.fetch_max(cur, Ordering::SeqCst);

            let idx = self.started_count.fetch_add(1, Ordering::SeqCst);
            if idx < 5 {
                let _ = tokio::time::timeout(Duration::from_secs(3), self.barrier.wait()).await;
            } else {
                tokio::time::sleep(Duration::from_millis(30)).await;
            }

            self.active.fetch_sub(1, Ordering::SeqCst);
            AttemptOutcome::Completed {
                session_id: format!("sess_{}", req.task.id),
                candidate_oid: Some(format!("cand_{}", req.task.id)),
                summary: "done".to_owned(),
                diff_stats: Some(DiffSummary {
                    files: 1,
                    added: 1,
                    deleted: 0,
                    net_lines: 1,
                }),
                usage: None,
            }
        })
    }
}

#[tokio::test]
async fn test_1_sol_max_parallel_5_concurrent_slots() {
    let dir = tempdir().unwrap();
    let repo_root = dir.path().join("repo");
    fs::create_dir_all(&repo_root).unwrap();
    let cfg = write_test_config(dir.path(), &repo_root, "serialize", 5);
    let mut store = Store::open(&cfg.runtime.db_path).unwrap();
    store.sync_repos(&cfg).unwrap();
    let store_arc = Arc::new(Mutex::new(store));

    let active = Arc::new(AtomicUsize::new(0));
    let peak = Arc::new(AtomicUsize::new(0));
    let worker = Arc::new(BarrierWorker {
        active: Arc::clone(&active),
        peak: Arc::clone(&peak),
        started_count: Arc::new(AtomicUsize::new(0)),
        barrier: Arc::new(Barrier::new(5)),
    });

    let scheduler = Arc::new(Scheduler::new(
        Arc::clone(&store_arc),
        cfg,
        worker,
        Arc::new(MockAcceptanceRunner::with_outcomes([])),
        Arc::new(MockFinalizeHandler),
        Arc::new(MockHealthChecker::default()),
    ));
    let mcp = McpServer::new(Arc::clone(&scheduler));

    let mut task_ids = Vec::new();
    for i in 1..=6 {
        let glob = format!("src/m{i}/**");
        let resp = mcp
            .handle_request(&json!({
                "jsonrpc": "2.0",
                "id": i,
                "method": "tools/call",
                "params": {
                    "name": "dispatch",
                    "arguments": {
                        "request_id": format!("req_par_{i}"),
                        "brief": write_brief_globs("orch-pilot", &format!("m{i}"), vec![&glob])
                    }
                }
            }))
            .await
            .unwrap();
        let (is_err, val) = parse_tool_text(&resp);
        assert!(!is_err, "dispatch {i} failed: {val}");
        task_ids.push(val["task_id"].as_str().unwrap().to_owned());
    }

    let shutdown = CancellationToken::new();
    let sched_handle = tokio::spawn({
        let s = Arc::clone(&scheduler);
        let tok = shutdown.clone();
        async move { s.run(tok).await }
    });

    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let all_ready = {
            let store = store_arc.lock().unwrap();
            task_ids
                .iter()
                .all(|id| store.get_task(id).unwrap().execution_state == ExecutionState::Ready)
        };
        if all_ready {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for 6 parallel tasks"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    shutdown.cancel();
    let _ = sched_handle.await.unwrap();

    assert_eq!(peak.load(Ordering::SeqCst), 5);
    assert_eq!(active.load(Ordering::SeqCst), 0);
}

struct FileWritingWorker;

impl WorkerExecutor for FileWritingWorker {
    fn execute<'a>(&'a self, req: AttemptRequest) -> BoxFuture<'a, AttemptOutcome> {
        Box::pin(async move {
            // Even with the default policy off, the Auth case exercises the
            // independent review gate before either serialized merge.
            if req.task.brief.kind == "review" {
                assert_eq!(req.worker.as_str(), "hydrogen");
                assert_eq!(req.task.brief.access, Access::Read);
                let oid = req.task.candidate_oid.expect("frozen candidate");
                return AttemptOutcome::Completed {
                    session_id: format!("review_{}", req.task.id),
                    candidate_oid: None,
                    summary: json!({"verdict":"pass", "candidate_oid":oid, "blockers":[]})
                        .to_string(),
                    diff_stats: None,
                    usage: None,
                };
            }
            let wt = req.worktree_path.expect("worktree_path");
            match req.task.brief.objective.as_str() {
                "write_login" => {
                    let p = wt.join("src/Auth/login.rs");
                    fs::create_dir_all(p.parent().unwrap()).unwrap();
                    fs::write(&p, "pub fn login() -> bool { true }\n").unwrap();
                }
                "write_helper" => {
                    let p = wt.join("src/auth/helper.rs");
                    fs::create_dir_all(p.parent().unwrap()).unwrap();
                    fs::write(&p, "pub fn helper() -> u32 { 42 }\n").unwrap();
                }
                "write_mod_a" => {
                    let p = wt.join("src/mod_a/a.txt");
                    fs::create_dir_all(p.parent().unwrap()).unwrap();
                    fs::write(&p, "module a\n").unwrap();
                }
                "write_mod_b" => {
                    let p = wt.join("src/mod_b/b.txt");
                    fs::create_dir_all(p.parent().unwrap()).unwrap();
                    fs::write(&p, "module b\n").unwrap();
                }
                "conflict_1" => {
                    fs::write(wt.join("README.md"), "conflict one\nline 2\n").unwrap();
                }
                "conflict_2" => {
                    fs::write(wt.join("README.md"), "conflict two\nline 2\n").unwrap();
                }
                other => panic!("unexpected objective: {other}"),
            }

            AttemptOutcome::Completed {
                session_id: format!("sess_{}", req.task.id),
                candidate_oid: None,
                summary: "wrote file".to_owned(),
                diff_stats: None,
                usage: None,
            }
        })
    }
}

#[tokio::test]
async fn test_2_serialize_overlap_case_insensitive_and_rebase_after_finalize() {
    let dir = tempdir().unwrap();
    let repo_root = init_test_git_repo(dir.path());
    let cfg = write_test_config(dir.path(), &repo_root, "serialize", 5);
    let mut store = Store::open(&cfg.runtime.db_path).unwrap();
    store.sync_repos(&cfg).unwrap();
    let store_arc = Arc::new(Mutex::new(store));

    let acceptance = Arc::new(RealAcceptanceRunner::new(
        Arc::clone(&store_arc),
        cfg.clone(),
    ));
    let finalize_handler = Arc::new(GitFinalizeHandler::new(
        Arc::clone(&store_arc),
        cfg.clone(),
        Arc::clone(&acceptance) as Arc<dyn orch_runtime::scheduler::AcceptanceRunner>,
    ));
    let scheduler = Arc::new(
        Scheduler::new(
            Arc::clone(&store_arc),
            cfg.clone(),
            Arc::new(FileWritingWorker),
            acceptance,
            finalize_handler,
            Arc::new(MockHealthChecker::default()),
        )
        .with_git_management(true),
    );
    let mcp = McpServer::new(Arc::clone(&scheduler));

    let resp_a = mcp
        .handle_request(&json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/call",
            "params": {
                "name": "dispatch",
                "arguments": {
                    "request_id": "req_ser_a",
                    "brief": write_brief_globs("orch-pilot", "write_login", vec!["src/Auth/login.rs"])
                }
            }
        }))
        .await
        .unwrap();
    let (err_a, val_a) = parse_tool_text(&resp_a);
    assert!(!err_a, "dispatch A failed: {val_a}");
    let task_a = val_a["task_id"].as_str().unwrap().to_owned();

    let resp_b = mcp
        .handle_request(&json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "tools/call",
            "params": {
                "name": "dispatch",
                "arguments": {
                    "request_id": "req_ser_b",
                    "brief": write_brief_globs("orch-pilot", "write_helper", vec!["src/auth/**"])
                }
            }
        }))
        .await
        .unwrap();
    let (err_b, val_b) = parse_tool_text(&resp_b);
    assert!(!err_b, "dispatch B failed: {val_b}");
    let task_b = val_b["task_id"].as_str().unwrap().to_owned();

    let shutdown = CancellationToken::new();
    let sched_handle = tokio::spawn({
        let s = Arc::clone(&scheduler);
        let tok = shutdown.clone();
        async move { s.run(tok).await }
    });

    // Wait for A to become Ready; B must stay Queued while A is pending finalization.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        let (st_a, st_b) = {
            let store = store_arc.lock().unwrap();
            (
                store.get_task(&task_a).unwrap().execution_state,
                store.get_task(&task_b).unwrap().execution_state,
            )
        };
        if st_a == ExecutionState::Ready {
            assert_eq!(st_b, ExecutionState::Queued);
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for task A"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    // Give scheduler a few ticks to confirm B still does not start before A is finalized.
    tokio::time::sleep(Duration::from_millis(120)).await;
    {
        let store = store_arc.lock().unwrap();
        assert_eq!(
            store.get_task(&task_b).unwrap().execution_state,
            ExecutionState::Queued
        );
    }

    // Collect and merge A.
    let col_a = mcp
        .handle_request(&json!({
            "jsonrpc": "2.0",
            "id": 3,
            "method": "tools/call",
            "params": { "name": "task_collect", "arguments": { "id": task_a } }
        }))
        .await
        .unwrap();
    let (err_ca, val_ca) = parse_tool_text(&col_a);
    assert!(!err_ca, "collect A failed: {val_ca}");
    assert_eq!(val_ca["second_review"]["assurance"], "independent");
    let tok_a = val_ca["decision_token"].as_str().unwrap().to_owned();

    let fin_a = mcp
        .handle_request(&json!({
            "jsonrpc": "2.0",
            "id": 4,
            "method": "tools/call",
            "params": {
                "name": "task_finalize",
                "arguments": {
                    "request_id": "req_fin_a",
                    "id": task_a,
                    "action": "merge",
                    "decision_token": tok_a,
                    "cleanup": "remove"
                }
            }
        }))
        .await
        .unwrap();
    let (err_fa, val_fa) = parse_tool_text(&fin_a);
    assert!(!err_fa, "finalize A failed: {val_fa}");
    let oid_a = val_fa["new_oid"].as_str().unwrap().to_owned();
    scheduler.wake();

    // Now B should start, resolve base_oid == oid_a, and become Ready.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        let st_b = {
            let store = store_arc.lock().unwrap();
            store.get_task(&task_b).unwrap().execution_state
        };
        if st_b == ExecutionState::Ready {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for task B"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    {
        let store = store_arc.lock().unwrap();
        let rec_b = store.get_task(&task_b).unwrap();
        assert_eq!(rec_b.base_oid, oid_a);
    }

    let col_b = mcp
        .handle_request(&json!({
            "jsonrpc": "2.0",
            "id": 5,
            "method": "tools/call",
            "params": { "name": "task_collect", "arguments": { "id": task_b } }
        }))
        .await
        .unwrap();
    let (err_cb, val_cb) = parse_tool_text(&col_b);
    assert!(!err_cb, "collect B failed: {val_cb}");
    let tok_b = val_cb["decision_token"].as_str().unwrap().to_owned();

    let fin_b = mcp
        .handle_request(&json!({
            "jsonrpc": "2.0",
            "id": 6,
            "method": "tools/call",
            "params": {
                "name": "task_finalize",
                "arguments": {
                    "request_id": "req_fin_b",
                    "id": task_b,
                    "action": "merge",
                    "decision_token": tok_b,
                    "cleanup": "remove"
                }
            }
        }))
        .await
        .unwrap();
    let (err_fb, val_fb) = parse_tool_text(&fin_b);
    assert!(!err_fb, "finalize B failed: {val_fb}");
    assert_eq!(val_fb["finalize_state"], "merged");

    shutdown.cancel();
    let _ = sched_handle.await.unwrap();

    let tree_files = git_cmd(
        &repo_root,
        &[
            "ls-tree",
            "-r",
            "--name-only",
            "refs/heads/orch/integration",
        ],
    );
    let lower_files = tree_files.to_ascii_lowercase();
    assert!(lower_files.contains("src/auth/login.rs"));
    assert!(lower_files.contains("src/auth/helper.rs"));
}

#[tokio::test]
async fn test_3_reject_policy_and_dag_unsafe_write_conflict() {
    let dir = tempdir().unwrap();
    let repo_root = dir.path().join("repo");
    fs::create_dir_all(&repo_root).unwrap();
    let cfg = write_test_config(dir.path(), &repo_root, "reject", 5);
    let mut store = Store::open(&cfg.runtime.db_path).unwrap();
    store.sync_repos(&cfg).unwrap();

    let scheduler = Arc::new(Scheduler::with_mocks(Arc::new(Mutex::new(store)), cfg));
    let mcp = McpServer::new(Arc::clone(&scheduler));

    let resp_a = mcp
        .handle_request(&json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/call",
            "params": {
                "name": "dispatch",
                "arguments": {
                    "request_id": "req_rej_a",
                    "brief": write_brief_globs("orch-pilot", "a", vec!["src/auth/**"])
                }
            }
        }))
        .await
        .unwrap();
    let (err_a, val_a) = parse_tool_text(&resp_a);
    assert!(!err_a, "dispatch A failed: {val_a}");
    let task_a = val_a["task_id"].as_str().unwrap().to_owned();

    let resp_b = mcp
        .handle_request(&json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "tools/call",
            "params": {
                "name": "dispatch",
                "arguments": {
                    "request_id": "req_rej_b",
                    "brief": write_brief_globs("orch-pilot", "b", vec!["src/Auth/login.rs"])
                }
            }
        }))
        .await
        .unwrap();
    let (err_b, val_b) = parse_tool_text(&resp_b);
    assert!(err_b);
    assert_eq!(val_b["error"], "path_conflict");
    assert_eq!(val_b["conflicting_task_id"], task_a);
    assert!(val_b["overlap_rule"].as_str().unwrap().contains("src/auth"));

    // Unsafe overlapping write nodes in dispatch_graph without base_from
    let bad_graph = mcp
        .handle_request(&json!({
            "jsonrpc": "2.0",
            "id": 3,
            "method": "tools/call",
            "params": {
                "name": "dispatch_graph",
                "arguments": {
                    "schema_version": 1,
                    "repo_id": "orch-pilot",
                    "request_id": "req_unsafe_dag",
                    "nodes": [
                        {
                            "node_id": "N1",
                            "brief": write_brief_globs("orch-pilot", "n1", vec!["src/core/**"]),
                            "depends_on": []
                        },
                        {
                            "node_id": "N2",
                            "brief": write_brief_globs("orch-pilot", "n2", vec!["src/Core/engine.rs"]),
                            "depends_on": ["N1"]
                        }
                    ],
                    "result_node_ids": ["N2"]
                }
            }
        }))
        .await
        .unwrap();
    let (err_bg, val_bg) = parse_tool_text(&bad_graph);
    assert!(err_bg);
    assert_eq!(val_bg["error"], "path_conflict");
    let msg = val_bg["message"].as_str().unwrap();
    assert!(msg.contains("N1") && msg.contains("N2"));

    // Adding base_from makes it valid (use disjoint path from task_a so reject policy allows it).
    let good_graph = mcp
        .handle_request(&json!({
            "jsonrpc": "2.0",
            "id": 4,
            "method": "tools/call",
            "params": {
                "name": "dispatch_graph",
                "arguments": {
                    "schema_version": 1,
                    "repo_id": "orch-pilot",
                    "request_id": "req_safe_dag",
                    "nodes": [
                        {
                            "node_id": "N1",
                            "brief": write_brief_globs("orch-pilot", "n1", vec!["src/core/**"]),
                            "depends_on": []
                        },
                        {
                            "node_id": "N2",
                            "brief": write_brief_globs("orch-pilot", "n2", vec!["src/Core/engine.rs"]),
                            "depends_on": [],
                            "base_from": "N1"
                        }
                    ],
                    "result_node_ids": ["N2"]
                }
            }
        }))
        .await
        .unwrap();
    let (err_gg, val_gg) = parse_tool_text(&good_graph);
    assert!(!err_gg, "safe graph failed: {val_gg}");
}

#[tokio::test]
async fn test_4_multi_result_graph_merge_and_conflict_ref_safety() {
    // Part A: 2 disjoint parallel Sol write nodes in result_node_ids -> atomic graph merge
    let dir = tempdir().unwrap();
    let repo_root = init_test_git_repo(dir.path());
    let cfg = write_test_config(dir.path(), &repo_root, "serialize", 5);
    let mut store = Store::open(&cfg.runtime.db_path).unwrap();
    store.sync_repos(&cfg).unwrap();
    let store_arc = Arc::new(Mutex::new(store));

    let acceptance = Arc::new(RealAcceptanceRunner::new(
        Arc::clone(&store_arc),
        cfg.clone(),
    ));
    let finalize_handler = Arc::new(GitFinalizeHandler::new(
        Arc::clone(&store_arc),
        cfg.clone(),
        Arc::clone(&acceptance) as Arc<dyn orch_runtime::scheduler::AcceptanceRunner>,
    ));
    let scheduler = Arc::new(
        Scheduler::new(
            Arc::clone(&store_arc),
            cfg.clone(),
            Arc::new(FileWritingWorker),
            acceptance,
            finalize_handler,
            Arc::new(MockHealthChecker::default()),
        )
        .with_git_management(true),
    );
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
                    "request_id": "req_multi_ok",
                    "nodes": [
                        {
                            "node_id": "N1",
                            "brief": write_brief_globs("orch-pilot", "write_mod_a", vec!["src/mod_a/**"]),
                            "depends_on": []
                        },
                        {
                            "node_id": "N2",
                            "brief": write_brief_globs("orch-pilot", "write_mod_b", vec!["src/mod_b/**"]),
                            "depends_on": []
                        }
                    ],
                    "result_node_ids": ["N1", "N2"]
                }
            }
        }))
        .await
        .unwrap();
    let (err_dg, val_dg) = parse_tool_text(&dg);
    assert!(!err_dg, "dispatch_graph failed: {val_dg}");
    let graph_id = val_dg["graph_id"].as_str().unwrap().to_owned();

    assert!(scheduler.run_once().await.unwrap());

    let col = mcp
        .handle_request(&json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "tools/call",
            "params": { "name": "task_collect", "arguments": { "id": graph_id } }
        }))
        .await
        .unwrap();
    let (err_col, val_col) = parse_tool_text(&col);
    assert!(!err_col, "collect graph failed: {val_col}");
    assert_eq!(val_col["execution_state"], "ready");
    let token = val_col["decision_token"].as_str().unwrap().to_owned();

    let fin = mcp
        .handle_request(&json!({
            "jsonrpc": "2.0",
            "id": 3,
            "method": "tools/call",
            "params": {
                "name": "task_finalize",
                "arguments": {
                    "request_id": "req_fin_multi",
                    "id": graph_id,
                    "action": "merge",
                    "decision_token": token,
                    "cleanup": "remove"
                }
            }
        }))
        .await
        .unwrap();
    let (err_fin, val_fin) = parse_tool_text(&fin);
    assert!(!err_fin, "finalize graph failed: {val_fin}");
    assert_eq!(val_fin["finalize_state"], "merged");
    assert_eq!(val_fin["cleanup_state"], "removed");

    let tree_files = git_cmd(
        &repo_root,
        &[
            "ls-tree",
            "-r",
            "--name-only",
            "refs/heads/orch/integration",
        ],
    );
    assert!(tree_files.contains("src/mod_a/a.txt"));
    assert!(tree_files.contains("src/mod_b/b.txt"));

    {
        let store = store_arc.lock().unwrap();
        for t in store.list_graph_tasks(&graph_id).unwrap() {
            let wt = store.get_task_worktree(&t.id).unwrap().unwrap();
            assert_eq!(wt.cleanup_state, CleanupState::Removed);
            assert!(!Path::new(&wt.root_path).exists());
        }
    }

    // Part B: 2 conflicting result heads -> merge_conflict, ref untouched, temp worktree cleaned, finalize_state == pending
    let dir2 = tempdir().unwrap();
    let repo_root2 = init_test_git_repo(dir2.path());
    let cfg2 = write_test_config(dir2.path(), &repo_root2, "serialize", 5);
    let mut store2 = Store::open(&cfg2.runtime.db_path).unwrap();
    store2.sync_repos(&cfg2).unwrap();
    let store_arc2 = Arc::new(Mutex::new(store2));

    let mock_acc = Arc::new(MockAcceptanceRunner::with_outcomes([]));
    let finalize_handler2 = Arc::new(GitFinalizeHandler::new(
        Arc::clone(&store_arc2),
        cfg2.clone(),
        Arc::clone(&mock_acc) as Arc<dyn orch_runtime::scheduler::AcceptanceRunner>,
    ));
    let scheduler2 = Arc::new(
        Scheduler::new(
            Arc::clone(&store_arc2),
            cfg2.clone(),
            Arc::new(FileWritingWorker),
            mock_acc,
            finalize_handler2,
            Arc::new(MockHealthChecker::default()),
        )
        .with_git_management(true),
    );
    let mcp2 = McpServer::new(Arc::clone(&scheduler2));
    let before_oid = git_cmd(&repo_root2, &["rev-parse", "refs/heads/orch/integration"]);

    let dg2 = mcp2
        .handle_request(&json!({
            "jsonrpc": "2.0",
            "id": 10,
            "method": "tools/call",
            "params": {
                "name": "dispatch_graph",
                "arguments": {
                    "schema_version": 1,
                    "repo_id": "orch-pilot",
                    "request_id": "req_multi_conflict",
                    "nodes": [
                        {
                            "node_id": "C1",
                            "brief": write_brief_globs("orch-pilot", "conflict_1", vec!["c1/**"]),
                            "depends_on": []
                        },
                        {
                            "node_id": "C2",
                            "brief": write_brief_globs("orch-pilot", "conflict_2", vec!["c2/**"]),
                            "depends_on": []
                        }
                    ],
                    "result_node_ids": ["C1", "C2"]
                }
            }
        }))
        .await
        .unwrap();
    let (err_dg2, val_dg2) = parse_tool_text(&dg2);
    assert!(!err_dg2, "dispatch_graph 2 failed: {val_dg2}");
    let graph_id2 = val_dg2["graph_id"].as_str().unwrap().to_owned();

    assert!(scheduler2.run_once().await.unwrap());

    let col2 = mcp2
        .handle_request(&json!({
            "jsonrpc": "2.0",
            "id": 11,
            "method": "tools/call",
            "params": { "name": "task_collect", "arguments": { "id": graph_id2 } }
        }))
        .await
        .unwrap();
    let (err_col2, val_col2) = parse_tool_text(&col2);
    assert!(!err_col2, "collect 2 failed: {val_col2}");
    let token2 = val_col2["decision_token"].as_str().unwrap().to_owned();

    let fin2 = mcp2
        .handle_request(&json!({
            "jsonrpc": "2.0",
            "id": 12,
            "method": "tools/call",
            "params": {
                "name": "task_finalize",
                "arguments": {
                    "request_id": "req_fin_conflict",
                    "id": graph_id2,
                    "action": "merge",
                    "decision_token": token2,
                    "cleanup": "retain"
                }
            }
        }))
        .await
        .unwrap();
    let (err_fin2, val_fin2) = parse_tool_text(&fin2);
    assert!(err_fin2);
    assert_eq!(val_fin2["error"], "merge_conflict");

    let after_oid = git_cmd(&repo_root2, &["rev-parse", "refs/heads/orch/integration"]);
    assert_eq!(before_oid, after_oid);

    let g_rec = store_arc2
        .lock()
        .unwrap()
        .get_graph_record(&graph_id2)
        .unwrap();
    assert_eq!(g_rec.finalize_state, FinalizeState::Pending);

    let integ_leftovers: Vec<_> = fs::read_dir(&cfg2.runtime.worktree_root)
        .unwrap()
        .flatten()
        .filter(|e| e.file_name().to_string_lossy().starts_with("_integ_"))
        .collect();
    assert!(integ_leftovers.is_empty());
}

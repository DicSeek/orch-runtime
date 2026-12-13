use std::{
    collections::BTreeMap,
    fs,
    path::Path,
    sync::{Arc, Mutex},
};

use chrono::{DateTime, Utc};
use orch_runtime::{
    config::Config,
    domain::{
        Access, DiffSummary, ExecutionState, FailureClass, InteractionPolicy, Receipt,
        SecondReview, TaskBrief, Worker, SCHEMA_VERSION,
    },
    mcp::McpServer,
    scheduler::{
        AcceptanceOutcome, AttemptOutcome, MockAcceptanceRunner, MockClock, MockFinalizeHandler,
        MockHealthChecker, MockWorkerExecutor, Scheduler,
    },
    store::{BreakerKey, Store},
};
use serde_json::{json, Value};
use tempfile::tempdir;

fn test_config(root: &Path, repo_root: &Path) -> Config {
    let mut cfg = Config::parse(&format!(
        r#"
schema_version = 1

[runtime]
db_path = "{}"
worktree_root = "{}"
artifact_root = "{}"
attempt_timeout_s = 30
task_deadline_s = 120
graph_deadline_s = 300
validator_timeout_s = 30
finalize_timeout_s = 30
wait_interval_ms = 50
quality_repair_limit = 2
second_review = "key_only"
interaction_policy = "no_prompt"
sol_max_parallel = 5

[workers.hydrogen]
gateway_endpoint_env = "ORCH_TEST_HYDROGEN_ENDPOINT"
disable_gemlatch_acceptance_retry = true
max_parallel = 1

[workers.sol]
codex_bin = "codex"
provider = "openai"
model = "gpt-5-codex"
reasoning_effort = "xhigh"
credential_env = "ORCH_TEST_SOL_KEY"

[repos.demo]
root = "{}"
target_ref = "refs/heads/main"
policy_version = 1
"#,
        root.join("orch.sqlite3")
            .to_string_lossy()
            .replace('\\', "/"),
        root.join("worktrees").to_string_lossy().replace('\\', "/"),
        root.join("artifacts").to_string_lossy().replace('\\', "/"),
        repo_root.to_string_lossy().replace('\\', "/"),
    ))
    .unwrap();
    cfg.repos.get_mut("demo").unwrap().checks.insert(
        "unit".to_owned(),
        vec!["cargo".to_owned(), "test".to_owned()],
    );
    cfg
}

fn write_brief(globs: Vec<&str>, second_review: Option<SecondReview>) -> TaskBrief {
    TaskBrief {
        schema_version: SCHEMA_VERSION,
        repo_id: Some("demo".to_owned()),
        repo_path: None,
        kind: "implement".to_owned(),
        access: Access::Write,
        objective: "Implement feature".to_owned(),
        context_files: vec![],
        allowed_globs: globs.into_iter().map(str::to_owned).collect(),
        forbidden_paths: vec![],
        checks: vec![],
        upstream_artifacts: BTreeMap::new(),
        attempt_timeout_s: Some(30),
        effort: None,
        task_deadline_s: Some(120),
        interaction_policy: None,
        second_review,
        auto_merge: None,
        request_id: None,
    }
}

fn setup_store(cfg: &Config) -> Arc<Mutex<Store>> {
    let mut store = Store::open(&cfg.runtime.db_path).unwrap();
    store.sync_repos(cfg).unwrap();
    Arc::new(Mutex::new(store))
}

fn parse_tool_json(resp: &Value) -> Value {
    assert_eq!(resp["isError"], Value::Bool(false), "tool error: {resp}");
    let text = resp["content"][0]["text"].as_str().unwrap();
    serde_json::from_str(text).unwrap()
}

fn key_only_acceptance_pass() -> AcceptanceOutcome {
    AcceptanceOutcome {
        passed: true,
        checks_summary: BTreeMap::from([("diff_scope".to_owned(), "pass".to_owned())]),
        failure_feedback: None,
        diff_stats: Some(DiffSummary {
            files: 3,
            added: 12,
            deleted: 0,
            net_lines: 12,
        }),
    }
}

fn three_changed_paths() -> Vec<String> {
    vec![
        "src/a.rs".to_owned(),
        "src/b.rs".to_owned(),
        "src/c.rs".to_owned(),
    ]
}

async fn collect_receipt(mcp: &McpServer, task_id: &str) -> Receipt {
    let resp = mcp
        .handle_request(&json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/call",
            "params": { "name": "task_collect", "arguments": { "id": task_id } }
        }))
        .await
        .unwrap();
    serde_json::from_value(parse_tool_json(&resp["result"])).unwrap()
}

#[tokio::test]
async fn scenario_1_healthy_hydrogen_passes_without_sol_fallback() {
    let dir = tempdir().unwrap();
    let repo_root = dir.path().join("repo");
    fs::create_dir_all(&repo_root).unwrap();
    let cfg = test_config(dir.path(), &repo_root);
    let store = setup_store(&cfg);

    let worker = Arc::new(MockWorkerExecutor::with_outcomes([
        AttemptOutcome::Completed {
            session_id: "s1_author".to_owned(),
            candidate_oid: Some("oid_s1".to_owned()),
            summary: "done S1".to_owned(),
            diff_stats: None,
            usage: None,
        },
        AttemptOutcome::Completed {
            session_id: "s1_hydro".to_owned(),
            candidate_oid: None,
            summary: r#"{"verdict":"pass","candidate_oid":"oid_s1"}"#.to_owned(),
            diff_stats: None,
            usage: None,
        },
    ]));
    let acceptance = Arc::new(MockAcceptanceRunner::with_outcomes([
        key_only_acceptance_pass(),
    ]));
    acceptance.push_changed_paths(three_changed_paths());

    let scheduler = Arc::new(Scheduler::new(
        Arc::clone(&store),
        cfg.clone(),
        Arc::clone(&worker) as _,
        acceptance,
        Arc::new(MockFinalizeHandler),
        Arc::new(MockHealthChecker::default()),
    ));
    let mcp = McpServer::new(Arc::clone(&scheduler));

    let task_id = store
        .lock()
        .unwrap()
        .enqueue_task_idempotent(
            "dispatch",
            "req_s1",
            &write_brief(vec!["src/**"], None),
            "base0",
            cfg.runtime.task_defaults(),
        )
        .unwrap()
        .receipt
        .id;
    assert!(scheduler.run_once().await.unwrap());

    let snap = store.lock().unwrap().get_task(&task_id).unwrap();
    assert_eq!(snap.execution_state, ExecutionState::Ready);
    assert_eq!(snap.reason_code, "checks_and_second_review_passed");

    let reqs = worker.recorded_requests();
    assert_eq!(reqs.len(), 2);
    assert_eq!(reqs[0].worker, Worker::Sol);
    assert_eq!(reqs[1].worker, Worker::Hydrogen);
    assert_eq!(reqs[1].task.brief.kind, "review");
    assert!(!reqs.iter().any(|r| r.worker == Worker::Sol
        && r.read_only_diagnosis
        && r.task.brief.kind == "review"));

    let run = store
        .lock()
        .unwrap()
        .get_latest_review_run(&task_id)
        .unwrap()
        .unwrap();
    assert_eq!(run.verdict, "pass");
    assert_eq!(run.reviewer, Worker::Hydrogen);
    assert_eq!(run.review_channel.as_deref(), Some("hydrogen"));

    let receipt = collect_receipt(&mcp, &task_id).await;
    let sr = receipt.second_review.unwrap();
    assert_eq!(sr.status, "pass");
    assert_eq!(sr.worker, Some(Worker::Hydrogen));
    assert_eq!(sr.review_channel.as_deref(), Some("hydrogen"));
}

#[tokio::test]
async fn scenario_2_hydrogen_breaker_open_triggers_sol_fallback() {
    let dir = tempdir().unwrap();
    let repo_root = dir.path().join("repo");
    fs::create_dir_all(&repo_root).unwrap();
    let cfg = test_config(dir.path(), &repo_root);
    let store = setup_store(&cfg);

    let t0 = DateTime::parse_from_rfc3339("2026-12-13T00:00:00Z")
        .unwrap()
        .with_timezone(&Utc);
    let clock = Arc::new(MockClock::new(t0));

    let hydro_key = BreakerKey::for_worker(Worker::Hydrogen, &cfg);
    {
        let mut s = store.lock().unwrap();
        s.record_breaker_failure(
            &hydro_key,
            FailureClass::PaymentRequired402,
            None,
            &cfg.breaker,
            t0,
        )
        .unwrap();
        let b = s.get_breaker(&hydro_key).unwrap().unwrap();
        assert_eq!(b.state, "open");
    }

    let worker = Arc::new(MockWorkerExecutor::with_outcomes([
        AttemptOutcome::Completed {
            session_id: "s2_author".to_owned(),
            candidate_oid: Some("oid_s2".to_owned()),
            summary: "done S2".to_owned(),
            diff_stats: None,
            usage: None,
        },
        AttemptOutcome::Completed {
            session_id: "s2_sol_fallback".to_owned(),
            candidate_oid: None,
            summary: r#"{"verdict":"pass","candidate_oid":"oid_s2"}"#.to_owned(),
            diff_stats: None,
            usage: None,
        },
    ]));
    let acceptance = Arc::new(MockAcceptanceRunner::with_outcomes([
        key_only_acceptance_pass(),
    ]));
    acceptance.push_changed_paths(three_changed_paths());

    let scheduler = Arc::new(
        Scheduler::new(
            Arc::clone(&store),
            cfg.clone(),
            Arc::clone(&worker) as _,
            acceptance,
            Arc::new(MockFinalizeHandler),
            Arc::new(MockHealthChecker::default()),
        )
        .with_clock(Arc::clone(&clock) as _),
    );
    let mcp = McpServer::new(Arc::clone(&scheduler));

    let task_id = store
        .lock()
        .unwrap()
        .enqueue_task_idempotent(
            "dispatch",
            "req_s2",
            &write_brief(vec!["src/**"], None),
            "base0",
            cfg.runtime.task_defaults(),
        )
        .unwrap()
        .receipt
        .id;
    assert!(scheduler.run_once().await.unwrap());

    let snap = store.lock().unwrap().get_task(&task_id).unwrap();
    assert_eq!(snap.execution_state, ExecutionState::Ready);
    assert_eq!(snap.reason_code, "checks_and_second_review_passed");

    let reqs = worker.recorded_requests();
    assert_eq!(reqs.len(), 2);
    assert!(!reqs.iter().any(|r| r.worker == Worker::Hydrogen));
    assert_eq!(reqs[1].worker, Worker::Sol);
    assert!(reqs[1].read_only_diagnosis);
    assert_eq!(reqs[1].resume_session_id, None);
    assert_eq!(reqs[1].task.brief.access, Access::Read);
    assert_eq!(reqs[1].task.brief.kind, "review");
    assert_eq!(
        reqs[1].task.brief.interaction_policy,
        Some(InteractionPolicy::NoPrompt)
    );

    let sol_key = BreakerKey::for_worker(Worker::Sol, &cfg);
    let sol_breaker = store.lock().unwrap().get_breaker(&sol_key).unwrap();
    assert!(sol_breaker.is_some());
    assert_eq!(sol_breaker.unwrap().state, "closed");

    let run = store
        .lock()
        .unwrap()
        .get_latest_review_run(&task_id)
        .unwrap()
        .unwrap();
    assert_eq!(run.verdict, "pass");
    assert_eq!(run.reviewer, Worker::Sol);
    assert_eq!(run.review_channel.as_deref(), Some("sol_fallback"));

    let receipt = collect_receipt(&mcp, &task_id).await;
    let sr = receipt.second_review.unwrap();
    assert_eq!(sr.status, "pass");
    assert_eq!(sr.worker, Some(Worker::Sol));
    assert_eq!(sr.review_channel.as_deref(), Some("sol_fallback"));
}

#[tokio::test]
async fn scenario_3_hydrogen_transport_fault_triggers_sol_fallback() {
    let dir = tempdir().unwrap();
    let repo_root = dir.path().join("repo");
    fs::create_dir_all(&repo_root).unwrap();
    let cfg = test_config(dir.path(), &repo_root);
    let store = setup_store(&cfg);

    let worker = Arc::new(MockWorkerExecutor::with_outcomes([
        AttemptOutcome::Completed {
            session_id: "s3_author".to_owned(),
            candidate_oid: Some("oid_s3".to_owned()),
            summary: "done S3".to_owned(),
            diff_stats: None,
            usage: None,
        },
        AttemptOutcome::ChannelFault {
            failure_class: FailureClass::ExecutionError,
            detail: "hydrogen transport fault".to_owned(),
            retry_after_s: None,
            usage: None,
        },
        AttemptOutcome::Completed {
            session_id: "s3_sol_fallback".to_owned(),
            candidate_oid: None,
            summary: r#"{"verdict":"pass","candidate_oid":"oid_s3"}"#.to_owned(),
            diff_stats: None,
            usage: None,
        },
    ]));
    let acceptance = Arc::new(MockAcceptanceRunner::with_outcomes([
        key_only_acceptance_pass(),
    ]));
    acceptance.push_changed_paths(three_changed_paths());

    let scheduler = Arc::new(Scheduler::new(
        Arc::clone(&store),
        cfg.clone(),
        Arc::clone(&worker) as _,
        acceptance,
        Arc::new(MockFinalizeHandler),
        Arc::new(MockHealthChecker::default()),
    ));
    let mcp = McpServer::new(Arc::clone(&scheduler));

    let task_id = store
        .lock()
        .unwrap()
        .enqueue_task_idempotent(
            "dispatch",
            "req_s3",
            &write_brief(vec!["src/**"], None),
            "base0",
            cfg.runtime.task_defaults(),
        )
        .unwrap()
        .receipt
        .id;
    assert!(scheduler.run_once().await.unwrap());

    let snap = store.lock().unwrap().get_task(&task_id).unwrap();
    assert_eq!(snap.execution_state, ExecutionState::Ready);
    assert_eq!(snap.reason_code, "checks_and_second_review_passed");

    let reqs = worker.recorded_requests();
    assert_eq!(reqs.len(), 3);
    assert_eq!(reqs[1].worker, Worker::Hydrogen);
    assert_eq!(reqs[1].task.brief.kind, "review");
    assert_eq!(reqs[2].worker, Worker::Sol);
    assert_eq!(reqs[2].task.brief.kind, "review");
    assert!(reqs[2].read_only_diagnosis);
    assert_eq!(reqs[2].resume_session_id, None);
    assert_eq!(reqs[2].attempt_no, reqs[1].attempt_no + 1);

    let run = store
        .lock()
        .unwrap()
        .get_latest_review_run(&task_id)
        .unwrap()
        .unwrap();
    assert_eq!(run.verdict, "pass");
    assert_eq!(run.reviewer, Worker::Sol);
    assert_eq!(run.review_channel.as_deref(), Some("sol_fallback"));

    let receipt = collect_receipt(&mcp, &task_id).await;
    let sr = receipt.second_review.unwrap();
    assert_eq!(sr.status, "pass");
    assert_eq!(sr.worker, Some(Worker::Sol));
    assert_eq!(sr.review_channel.as_deref(), Some("sol_fallback"));
}

#[tokio::test]
async fn scenario_4_both_unavailable_fails_closed() {
    let dir = tempdir().unwrap();
    let repo_root = dir.path().join("repo");
    fs::create_dir_all(&repo_root).unwrap();
    let cfg = test_config(dir.path(), &repo_root);
    let store = setup_store(&cfg);

    let worker = Arc::new(MockWorkerExecutor::with_outcomes([
        AttemptOutcome::Completed {
            session_id: "s4_author".to_owned(),
            candidate_oid: Some("oid_s4".to_owned()),
            summary: "done S4".to_owned(),
            diff_stats: None,
            usage: None,
        },
        AttemptOutcome::ChannelFault {
            failure_class: FailureClass::ExecutionError,
            detail: "hydrogen unavailable".to_owned(),
            retry_after_s: None,
            usage: None,
        },
        AttemptOutcome::ChannelFault {
            failure_class: FailureClass::ExecutionError,
            detail: "sol fallback unavailable".to_owned(),
            retry_after_s: None,
            usage: None,
        },
    ]));
    let acceptance = Arc::new(MockAcceptanceRunner::with_outcomes([
        key_only_acceptance_pass(),
    ]));
    acceptance.push_changed_paths(three_changed_paths());

    let scheduler = Arc::new(Scheduler::new(
        Arc::clone(&store),
        cfg.clone(),
        Arc::clone(&worker) as _,
        acceptance,
        Arc::new(MockFinalizeHandler),
        Arc::new(MockHealthChecker::default()),
    ));
    let mcp = McpServer::new(Arc::clone(&scheduler));

    let task_id = store
        .lock()
        .unwrap()
        .enqueue_task_idempotent(
            "dispatch",
            "req_s4",
            &write_brief(vec!["src/**"], None),
            "base0",
            cfg.runtime.task_defaults(),
        )
        .unwrap()
        .receipt
        .id;
    assert!(scheduler.run_once().await.unwrap());

    let snap = store.lock().unwrap().get_task(&task_id).unwrap();
    assert_ne!(snap.execution_state, ExecutionState::Ready);
    assert_eq!(snap.execution_state, ExecutionState::NeedsBrain);
    assert_eq!(snap.reason_code, "review_blocker");
    assert_eq!(
        store
            .lock()
            .unwrap()
            .get_task_reason_summary(&task_id)
            .unwrap()
            .as_deref(),
        Some("second_review_unavailable")
    );

    let reqs = worker.recorded_requests();
    assert_eq!(reqs.len(), 3);
    assert_eq!(reqs[1].worker, Worker::Hydrogen);
    assert_eq!(reqs[2].worker, Worker::Sol);
    assert!(reqs[2].read_only_diagnosis);

    let run = store
        .lock()
        .unwrap()
        .get_latest_review_run(&task_id)
        .unwrap()
        .unwrap();
    assert_eq!(run.verdict, "inconclusive");
    assert_eq!(run.reviewer, Worker::Sol);
    assert_eq!(run.review_channel.as_deref(), Some("sol_fallback"));

    let receipt = collect_receipt(&mcp, &task_id).await;
    let sr = receipt.second_review.unwrap();
    assert_eq!(sr.status, "inconclusive");
    assert_eq!(sr.review_channel.as_deref(), Some("sol_fallback"));
}

#[tokio::test]
async fn scenario_5_hydrogen_changes_requested_stops_without_fallback() {
    let dir = tempdir().unwrap();
    let repo_root = dir.path().join("repo");
    fs::create_dir_all(&repo_root).unwrap();
    let cfg = test_config(dir.path(), &repo_root);
    let store = setup_store(&cfg);

    let worker = Arc::new(MockWorkerExecutor::with_outcomes([
        AttemptOutcome::Completed {
            session_id: "s5_author".to_owned(),
            candidate_oid: Some("oid_s5".to_owned()),
            summary: "done S5".to_owned(),
            diff_stats: None,
            usage: None,
        },
        AttemptOutcome::Completed {
            session_id: "s5_hydro".to_owned(),
            candidate_oid: None,
            summary: r#"{"verdict":"changes_requested","candidate_oid":"oid_s5"}"#.to_owned(),
            diff_stats: None,
            usage: None,
        },
    ]));
    let acceptance = Arc::new(MockAcceptanceRunner::with_outcomes([
        key_only_acceptance_pass(),
    ]));
    acceptance.push_changed_paths(three_changed_paths());

    let scheduler = Arc::new(Scheduler::new(
        Arc::clone(&store),
        cfg.clone(),
        Arc::clone(&worker) as _,
        acceptance,
        Arc::new(MockFinalizeHandler),
        Arc::new(MockHealthChecker::default()),
    ));
    let mcp = McpServer::new(Arc::clone(&scheduler));

    let task_id = store
        .lock()
        .unwrap()
        .enqueue_task_idempotent(
            "dispatch",
            "req_s5",
            &write_brief(vec!["src/**"], None),
            "base0",
            cfg.runtime.task_defaults(),
        )
        .unwrap()
        .receipt
        .id;
    assert!(scheduler.run_once().await.unwrap());

    let snap = store.lock().unwrap().get_task(&task_id).unwrap();
    assert_eq!(snap.execution_state, ExecutionState::NeedsBrain);
    assert_eq!(snap.reason_code, "review_blocker");
    assert_eq!(
        store
            .lock()
            .unwrap()
            .get_task_reason_summary(&task_id)
            .unwrap()
            .as_deref(),
        Some("second_review_changes_requested")
    );

    let reqs = worker.recorded_requests();
    assert_eq!(reqs.len(), 2);
    assert_eq!(reqs[1].worker, Worker::Hydrogen);
    assert_eq!(reqs[1].task.brief.kind, "review");
    assert!(!reqs.iter().any(|r| r.worker == Worker::Sol
        && r.read_only_diagnosis
        && r.task.brief.kind == "review"));

    let run = store
        .lock()
        .unwrap()
        .get_latest_review_run(&task_id)
        .unwrap()
        .unwrap();
    assert_eq!(run.verdict, "changes_requested");
    assert_eq!(run.reviewer, Worker::Hydrogen);
    assert_eq!(run.review_channel.as_deref(), Some("hydrogen"));

    let receipt = collect_receipt(&mcp, &task_id).await;
    let sr = receipt.second_review.unwrap();
    assert_eq!(sr.status, "changes_requested");
    assert_eq!(sr.worker, Some(Worker::Hydrogen));
    assert_eq!(sr.review_channel.as_deref(), Some("hydrogen"));
}

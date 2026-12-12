use std::{
    collections::BTreeMap,
    fs,
    path::Path,
    sync::{Arc, Mutex},
};

use chrono::{TimeDelta, Utc};
use orch_runtime::{
    config::Config,
    domain::{Access, ExecutionState, TaskBrief, TaskDefaults, SCHEMA_VERSION},
    mcp::McpServer,
    scheduler::{
        MockAcceptanceRunner, MockFinalizeHandler, MockHealthChecker, MockWorkerExecutor, Scheduler,
    },
    store::Store,
};
use serde_json::{json, Value};
use tempfile::tempdir;

fn setup(root: &Path) -> (Config, Arc<Mutex<Store>>) {
    let repo = root.join("repo");
    fs::create_dir_all(&repo).unwrap();
    let cfg = Config::parse(&format!(
        r#"
schema_version = 1
[runtime]
db_path = "{}"
worktree_root = "{}"
artifact_root = "{}"
wait_interval_ms = 25
[workers.hydrogen]
gateway_endpoint_env = "TEST_ENDPOINT"
[workers.sol]
model = "gpt-5-codex"
credential_env = "TEST_KEY"
[repos.demo]
root = "{}"
target_ref = "refs/heads/main"
"#,
        root.join("orch.sqlite3")
            .to_string_lossy()
            .replace('\\', "/"),
        root.join("worktrees").to_string_lossy().replace('\\', "/"),
        root.join("artifacts").to_string_lossy().replace('\\', "/"),
        repo.to_string_lossy().replace('\\', "/")
    ))
    .unwrap();
    let mut store = Store::open(&cfg.runtime.db_path).unwrap();
    store.sync_repos(&cfg).unwrap();
    (cfg, Arc::new(Mutex::new(store)))
}

#[tokio::test]
async fn terminal_failure_taxonomy_is_consistent_across_surfaces() {
    let dir = tempdir().unwrap();
    let (cfg, store) = setup(dir.path());
    let scheduler = Arc::new(Scheduler::new(
        store.clone(),
        cfg.clone(),
        Arc::new(MockWorkerExecutor::default()),
        Arc::new(MockAcceptanceRunner::default()),
        Arc::new(MockFinalizeHandler),
        Arc::new(MockHealthChecker::default()),
    ));
    let mcp = McpServer::new(scheduler);
    for (cause, state) in [
        ("scope_violation", ExecutionState::NeedsBrain),
        ("review_blocker", ExecutionState::NeedsBrain),
        ("check_fail_after_repair", ExecutionState::NeedsBrain),
        ("timeout", ExecutionState::InfraExhausted),
        ("breaker_open", ExecutionState::InfraExhausted),
    ] {
        let brief = TaskBrief {
            schema_version: SCHEMA_VERSION,
            repo_id: Some("demo".into()),
            repo_path: None,
            kind: "fix".into(),
            access: Access::Write,
            objective: cause.into(),
            context_files: vec![],
            allowed_globs: vec![],
            forbidden_paths: vec![],
            checks: vec![],
            upstream_artifacts: BTreeMap::new(),
            attempt_timeout_s: None,
            effort: None,
            task_deadline_s: None,
            interaction_policy: None,
            second_review: None,
            auto_merge: None,
            request_id: None,
        };
        let id = {
            let mut s = store.lock().unwrap();
            let task = s
                .enqueue_task_idempotent("test", cause, &brief, "base", TaskDefaults::default())
                .unwrap()
                .receipt
                .id;
            let rev = s
                .transition_execution_state(&task, 0, ExecutionState::Running, "test", None, None)
                .unwrap()
                .revision;
            s.transition_execution_state(&task, rev, state, cause, None, None)
                .unwrap();
            let row: (String, Option<String>) = rusqlite::Connection::open(&cfg.runtime.db_path)
                .unwrap()
                .query_row(
                    "SELECT reason_code, reason_summary FROM tasks WHERE id=?1",
                    [&task],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )
                .unwrap();
            assert_eq!(row, (cause.into(), Some(cause.into())));
            let report = s
                .ledger_report(
                    Utc::now() - TimeDelta::minutes(1),
                    Utc::now() + TimeDelta::minutes(1),
                )
                .unwrap();
            assert!(report.reason_codes.get(cause).copied().unwrap_or_default() >= 1);
            task
        };
        let response = mcp.handle_request(&json!({"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"task_collect","arguments":{"id":id}}})).await.unwrap();
        let receipt: Value =
            serde_json::from_str(response["result"]["content"][0]["text"].as_str().unwrap())
                .unwrap();
        assert_eq!(receipt["reason_code"], cause);
        assert_eq!(receipt["reason_summary"], cause);
        let log = fs::read_to_string(cfg.runtime.db_path.with_file_name("events.jsonl")).unwrap();
        let event: Value = log
            .lines()
            .filter_map(|line| serde_json::from_str::<Value>(line).ok())
            .find(|event| event["task_id"] == id)
            .unwrap();
        assert_eq!(event["reason_code"], cause);
        assert_eq!(event["reason_summary"], cause);
    }
}

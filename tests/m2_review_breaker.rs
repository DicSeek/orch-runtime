use std::{
    collections::BTreeMap,
    fs,
    path::Path,
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc, Mutex,
    },
    time::Duration,
};

use chrono::{DateTime, TimeDelta, Utc};
use orch_runtime::{
    config::Config,
    domain::{
        Access, DiffSummary, ExecutionState, FailureClass, GraphNodeSpec, GraphSpec,
        InteractionPolicy, Receipt, SecondReview, TaskBrief, Worker, SCHEMA_VERSION,
    },
    mcp::McpServer,
    scheduler::{
        AcceptanceOutcome, AttemptOutcome, AttemptRequest, BoxFuture, Clock, MockAcceptanceRunner,
        MockClock, MockFinalizeHandler, MockHealthChecker, MockWorkerExecutor, Scheduler,
        WorkerExecutor,
    },
    store::{BreakerKey, BreakerPermit, Store},
};
use serde_json::{json, Value};
use tempfile::tempdir;
use tokio_util::sync::CancellationToken;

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

fn read_brief(
    kind: &str,
    objective: &str,
    upstream_artifacts: BTreeMap<String, String>,
) -> TaskBrief {
    TaskBrief {
        schema_version: SCHEMA_VERSION,
        repo_id: Some("demo".to_owned()),
        repo_path: None,
        kind: kind.to_owned(),
        access: Access::Read,
        objective: objective.to_owned(),
        context_files: vec![],
        allowed_globs: vec![],
        forbidden_paths: vec![],
        checks: vec![],
        upstream_artifacts,
        attempt_timeout_s: Some(30),
        effort: None,
        task_deadline_s: Some(120),
        interaction_policy: Some(InteractionPolicy::NoPrompt),
        second_review: None,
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

#[tokio::test]
async fn test_1_key_only_second_review_boundaries_and_oid_binding() {
    let dir = tempdir().unwrap();
    let repo_root = dir.path().join("repo");
    fs::create_dir_all(&repo_root).unwrap();
    let cfg = test_config(dir.path(), &repo_root);
    let store = setup_store(&cfg);

    let worker = Arc::new(MockWorkerExecutor::with_outcomes([
        // Case A: 2 files, 150 net lines -> no second review
        AttemptOutcome::Completed {
            session_id: "s1".to_owned(),
            candidate_oid: Some("oid_case_a".to_owned()),
            summary: "done A".to_owned(),
            diff_stats: None,
            usage: None,
        },
        // Case B: 3 files -> triggers Hydrogen second review -> pass with matching OID
        AttemptOutcome::Completed {
            session_id: "s2".to_owned(),
            candidate_oid: Some("oid_case_b".to_owned()),
            summary: "done B".to_owned(),
            diff_stats: None,
            usage: None,
        },
        AttemptOutcome::Completed {
            session_id: "s2_rev".to_owned(),
            candidate_oid: None,
            summary: r#"{"verdict":"pass","candidate_oid":"oid_case_b"}"#.to_owned(),
            diff_stats: None,
            usage: None,
        },
        // Case C: 151 net lines -> triggers Hydrogen second review -> changes_requested
        AttemptOutcome::Completed {
            session_id: "s3".to_owned(),
            candidate_oid: Some("oid_case_c".to_owned()),
            summary: "done C".to_owned(),
            diff_stats: None,
            usage: None,
        },
        AttemptOutcome::Completed {
            session_id: "s3_rev".to_owned(),
            candidate_oid: None,
            summary: r#"{"verdict":"changes_requested","candidate_oid":"oid_case_c"}"#.to_owned(),
            diff_stats: None,
            usage: None,
        },
        // Case D: high-risk path src/auth/token.rs -> wrong candidate_oid -> rejected -> needs_brain
        AttemptOutcome::Completed {
            session_id: "s4".to_owned(),
            candidate_oid: Some("oid_case_d".to_owned()),
            summary: "done D".to_owned(),
            diff_stats: None,
            usage: None,
        },
        AttemptOutcome::Completed {
            session_id: "s4_rev".to_owned(),
            candidate_oid: None,
            summary: r#"{"verdict":"pass","candidate_oid":"oid_WRONG"}"#.to_owned(),
            diff_stats: None,
            usage: None,
        },
    ]));

    let acceptance = Arc::new(MockAcceptanceRunner::with_outcomes([
        AcceptanceOutcome {
            passed: true,
            checks_summary: BTreeMap::from([("diff_scope".to_owned(), "pass".to_owned())]),
            failure_feedback: None,
            diff_stats: Some(DiffSummary {
                files: 2,
                added: 150,
                deleted: 0,
                net_lines: 150,
            }),
        },
        AcceptanceOutcome {
            passed: true,
            checks_summary: BTreeMap::from([("diff_scope".to_owned(), "pass".to_owned())]),
            failure_feedback: None,
            diff_stats: Some(DiffSummary {
                files: 3,
                added: 10,
                deleted: 0,
                net_lines: 10,
            }),
        },
        AcceptanceOutcome {
            passed: true,
            checks_summary: BTreeMap::from([("diff_scope".to_owned(), "pass".to_owned())]),
            failure_feedback: None,
            diff_stats: Some(DiffSummary {
                files: 1,
                added: 151,
                deleted: 0,
                net_lines: 151,
            }),
        },
        AcceptanceOutcome {
            passed: true,
            checks_summary: BTreeMap::from([("diff_scope".to_owned(), "pass".to_owned())]),
            failure_feedback: None,
            diff_stats: Some(DiffSummary {
                files: 1,
                added: 5,
                deleted: 0,
                net_lines: 5,
            }),
        },
    ]));
    acceptance.push_changed_paths(vec!["src/a.rs".to_owned(), "src/b.rs".to_owned()]);
    acceptance.push_changed_paths(vec![
        "src/a.rs".to_owned(),
        "src/b.rs".to_owned(),
        "src/c.rs".to_owned(),
    ]);
    acceptance.push_changed_paths(vec!["src/a.rs".to_owned()]);
    acceptance.push_changed_paths(vec!["src/auth/token.rs".to_owned()]);

    let scheduler = Arc::new(Scheduler::new(
        Arc::clone(&store),
        cfg.clone(),
        Arc::clone(&worker) as _,
        acceptance,
        Arc::new(MockFinalizeHandler),
        Arc::new(MockHealthChecker::default()),
    ));
    let mcp = McpServer::new(Arc::clone(&scheduler));

    // Case A: 2 files / 150 net lines -> Ready without second review
    let t_a = store
        .lock()
        .unwrap()
        .enqueue_task_idempotent(
            "dispatch",
            "req_a",
            &write_brief(vec!["case_a/**"], None),
            "base0",
            cfg.runtime.task_defaults(),
        )
        .unwrap()
        .receipt
        .id;
    assert!(scheduler.run_once().await.unwrap());
    let snap_a = store.lock().unwrap().get_task(&t_a).unwrap();
    assert_eq!(snap_a.execution_state, ExecutionState::Ready);
    assert_eq!(worker.recorded_requests().len(), 1);
    let collect_a = mcp
        .handle_request(&json!({
            "jsonrpc": "2.0", "id": 1, "method": "tools/call",
            "params": { "name": "task_collect", "arguments": { "id": t_a } }
        }))
        .await
        .unwrap();
    let rec_a: Receipt = serde_json::from_value(parse_tool_json(&collect_a["result"])).unwrap();
    assert_eq!(
        rec_a.second_review.as_ref().map(|r| r.status.as_str()),
        Some("not_required")
    );

    // Case B: 3 files -> Hydrogen read-only review pass -> Ready
    let t_b = store
        .lock()
        .unwrap()
        .enqueue_task_idempotent(
            "dispatch",
            "req_b",
            &write_brief(vec!["case_b/**"], None),
            "base0",
            cfg.runtime.task_defaults(),
        )
        .unwrap()
        .receipt
        .id;
    assert!(scheduler.run_once().await.unwrap());
    let snap_b = store.lock().unwrap().get_task(&t_b).unwrap();
    assert_eq!(snap_b.execution_state, ExecutionState::Ready);
    let reqs = worker.recorded_requests();
    assert_eq!(reqs.len(), 3);
    assert_eq!(reqs[2].worker, Worker::Hydrogen);
    assert_eq!(reqs[2].task.brief.access, Access::Read);
    assert_eq!(reqs[2].task.brief.kind, "review");
    assert_eq!(
        reqs[2].task.brief.interaction_policy,
        Some(InteractionPolicy::NoPrompt)
    );
    let run_b = store
        .lock()
        .unwrap()
        .get_latest_review_run(&t_b)
        .unwrap()
        .unwrap();
    assert_eq!(run_b.verdict, "pass");
    assert_eq!(run_b.reviewer, Worker::Hydrogen);
    assert_eq!(run_b.candidate_oid, "oid_case_b");
    let collect_b = mcp
        .handle_request(&json!({
            "jsonrpc": "2.0", "id": 2, "method": "tools/call",
            "params": { "name": "task_collect", "arguments": { "id": t_b } }
        }))
        .await
        .unwrap();
    let rec_b: Receipt = serde_json::from_value(parse_tool_json(&collect_b["result"])).unwrap();
    let sr_b = rec_b.second_review.unwrap();
    assert_eq!(sr_b.status, "pass");
    assert_eq!(sr_b.worker, Some(Worker::Hydrogen));
    assert_eq!(sr_b.trigger.as_deref(), Some("files_gte_3"));
    assert_eq!(sr_b.candidate_oid.as_deref(), Some("oid_case_b"));

    // Case C: 151 net lines -> changes_requested -> NeedsBrain
    let t_c = store
        .lock()
        .unwrap()
        .enqueue_task_idempotent(
            "dispatch",
            "req_c",
            &write_brief(vec!["case_c/**"], None),
            "base0",
            cfg.runtime.task_defaults(),
        )
        .unwrap()
        .receipt
        .id;
    assert!(scheduler.run_once().await.unwrap());
    let snap_c = store.lock().unwrap().get_task(&t_c).unwrap();
    assert_eq!(snap_c.execution_state, ExecutionState::NeedsBrain);
    assert_eq!(snap_c.reason_code, "review_blocker");
    assert_eq!(
        store
            .lock()
            .unwrap()
            .get_task_reason_summary(&t_c)
            .unwrap()
            .as_deref(),
        Some("second_review_changes_requested")
    );
    let collect_c = mcp
        .handle_request(&json!({
            "jsonrpc": "2.0", "id": 3, "method": "tools/call",
            "params": { "name": "task_collect", "arguments": { "id": t_c } }
        }))
        .await
        .unwrap();
    let rec_c: Receipt = serde_json::from_value(parse_tool_json(&collect_c["result"])).unwrap();
    let sr_c = rec_c.second_review.unwrap();
    assert_eq!(sr_c.status, "changes_requested");
    assert_eq!(sr_c.trigger.as_deref(), Some("net_lines_gt_150"));

    // Case D: high-risk path -> wrong candidate_oid -> rejected -> NeedsBrain
    let t_d = store
        .lock()
        .unwrap()
        .enqueue_task_idempotent(
            "dispatch",
            "req_d",
            &write_brief(vec!["case_d/**"], None),
            "base0",
            cfg.runtime.task_defaults(),
        )
        .unwrap()
        .receipt
        .id;
    assert!(scheduler.run_once().await.unwrap());
    let snap_d = store.lock().unwrap().get_task(&t_d).unwrap();
    assert_eq!(snap_d.execution_state, ExecutionState::NeedsBrain);
    assert_eq!(snap_d.reason_code, "review_blocker");
    assert_eq!(
        store
            .lock()
            .unwrap()
            .get_task_reason_summary(&t_d)
            .unwrap()
            .as_deref(),
        Some("second_review_oid_mismatch")
    );
    let collect_d = mcp
        .handle_request(&json!({
            "jsonrpc": "2.0", "id": 4, "method": "tools/call",
            "params": { "name": "task_collect", "arguments": { "id": t_d } }
        }))
        .await
        .unwrap();
    let rec_d: Receipt = serde_json::from_value(parse_tool_json(&collect_d["result"])).unwrap();
    let sr_d = rec_d.second_review.unwrap();
    assert_eq!(sr_d.status, "oid_mismatch");
    assert_eq!(sr_d.trigger.as_deref(), Some("high_risk_auth"));
    assert_eq!(sr_d.candidate_oid.as_deref(), Some("oid_case_d"));
}

#[tokio::test]
async fn test_2_dag_explicit_review_of_node_reuse() {
    let dir = tempdir().unwrap();
    let repo_root = dir.path().join("repo");
    fs::create_dir_all(&repo_root).unwrap();
    let cfg = test_config(dir.path(), &repo_root);
    let store = setup_store(&cfg);

    let worker = Arc::new(MockWorkerExecutor::with_outcomes([
        AttemptOutcome::Completed {
            session_id: "sol_fix".to_owned(),
            candidate_oid: Some("oid_fix_1".to_owned()),
            summary: "fixed 3 files".to_owned(),
            diff_stats: Some(DiffSummary {
                files: 3,
                added: 20,
                deleted: 5,
                net_lines: 15,
            }),
            usage: None,
        },
        AttemptOutcome::Completed {
            session_id: "hyd_rev".to_owned(),
            candidate_oid: None,
            summary: r#"{"verdict":"pass","candidate_oid":"oid_fix_1"}"#.to_owned(),
            diff_stats: None,
            usage: None,
        },
    ]));
    let acceptance = Arc::new(MockAcceptanceRunner::with_outcomes([
        AcceptanceOutcome {
            passed: true,
            checks_summary: BTreeMap::from([("diff_scope".to_owned(), "pass".to_owned())]),
            failure_feedback: None,
            diff_stats: Some(DiffSummary {
                files: 3,
                added: 20,
                deleted: 5,
                net_lines: 15,
            }),
        },
        AcceptanceOutcome {
            passed: true,
            checks_summary: BTreeMap::from([("diff_scope".to_owned(), "pass".to_owned())]),
            failure_feedback: None,
            diff_stats: None,
        },
    ]));

    let scheduler = Arc::new(Scheduler::new(
        Arc::clone(&store),
        cfg.clone(),
        Arc::clone(&worker) as _,
        acceptance,
        Arc::new(MockFinalizeHandler),
        Arc::new(MockHealthChecker::default()),
    ));
    let mcp = McpServer::new(Arc::clone(&scheduler));

    let graph_spec = GraphSpec {
        schema_version: SCHEMA_VERSION,
        repo_id: "demo".to_owned(),
        nodes: vec![
            GraphNodeSpec {
                node_id: "fix".to_owned(),
                brief: write_brief(vec!["src/**"], None),
                depends_on: vec![],
                base_from: None,
                review_of: None,
            },
            GraphNodeSpec {
                node_id: "review".to_owned(),
                brief: read_brief(
                    "review",
                    "Review fix diff",
                    BTreeMap::from([("diff".to_owned(), "{{fix.diff_path}}".to_owned())]),
                ),
                depends_on: vec![],
                base_from: None,
                review_of: Some("fix".to_owned()),
            },
        ],
        result_node_ids: vec!["fix".to_owned()],
        graph_deadline_s: Some(300),
        auto_merge: None,
        request_id: Some("req_graph_review".to_owned()),
    };

    // A normal edge requires ready, but the parent cannot become ready until its
    // reviewer finishes. Reject this graph before persisting any of its edges.
    let mut duplicate = graph_spec.clone();
    duplicate.nodes[1].depends_on.push("fix".to_owned());
    let error = duplicate.validate().unwrap_err();
    assert!(error.to_string().contains("review_of"), "{error}");

    let mut indirect = graph_spec.clone();
    let mut check = graph_spec.nodes[1].clone();
    check.node_id = "check".to_owned();
    check.review_of = None;
    check.brief.upstream_artifacts.clear();
    check.depends_on.push("fix".to_owned());
    indirect.nodes.push(check);
    indirect.nodes[1].depends_on.push("check".to_owned());
    assert!(indirect
        .validate()
        .unwrap_err()
        .to_string()
        .contains("cycle"));
    indirect.nodes[2].depends_on.clear();
    indirect.validate().unwrap();

    let enq = store
        .lock()
        .unwrap()
        .enqueue_graph_idempotent(
            "dispatch_graph",
            "req_graph_review",
            &graph_spec,
            "base0",
            cfg.runtime.task_defaults(),
        )
        .unwrap();
    let fix_id = enq.node_task_ids["fix"].clone();
    let rev_id = enq.node_task_ids["review"].clone();

    // Tick 1: `fix` runs, enters `reviewing`, does NOT spawn duplicate internal review
    assert!(scheduler.run_once().await.unwrap());
    let fix_after_1 = store.lock().unwrap().get_task(&fix_id).unwrap();
    assert_eq!(fix_after_1.execution_state, ExecutionState::Reviewing);
    assert_eq!(fix_after_1.candidate_oid.as_deref(), Some("oid_fix_1"));
    assert_eq!(worker.recorded_requests().len(), 1);

    // Tick 2: `review` becomes runnable because `fix` is `reviewing` with candidate_oid, consumes {{fix.diff_path}}, passes -> `fix` becomes Ready, graph becomes Ready
    assert!(scheduler.run_once().await.unwrap());
    let reqs = worker.recorded_requests();
    assert_eq!(reqs.len(), 2);
    assert_eq!(reqs[1].task.id, rev_id);
    assert_eq!(reqs[1].worker, Worker::Hydrogen);
    assert!(reqs[1].upstream_artifact_paths.contains_key("diff"));
    assert!(reqs[1].upstream_artifact_paths["diff"].exists());

    let fix_final = store.lock().unwrap().get_task(&fix_id).unwrap();
    assert_eq!(fix_final.execution_state, ExecutionState::Ready);
    let graph_final = store
        .lock()
        .unwrap()
        .get_graph_record(&enq.graph_id)
        .unwrap();
    assert_eq!(graph_final.execution_state, ExecutionState::Ready);

    let collect_fix = mcp
        .handle_request(&json!({
            "jsonrpc": "2.0", "id": 10, "method": "tools/call",
            "params": { "name": "task_collect", "arguments": { "id": fix_id } }
        }))
        .await
        .unwrap();
    let rec_fix: Receipt = serde_json::from_value(parse_tool_json(&collect_fix["result"])).unwrap();
    let sr = rec_fix.second_review.unwrap();
    assert_eq!(sr.status, "pass");
    assert_eq!(sr.worker, Some(Worker::Hydrogen));
    assert_eq!(sr.trigger.as_deref(), Some("files_gte_3"));
    assert_eq!(sr.candidate_oid.as_deref(), Some("oid_fix_1"));
}

struct BarrierSolExecutor {
    sol_calls: AtomicUsize,
    hyd_calls: AtomicUsize,
    sol_delay: Duration,
}

impl WorkerExecutor for BarrierSolExecutor {
    fn execute<'a>(&'a self, req: AttemptRequest) -> BoxFuture<'a, AttemptOutcome> {
        Box::pin(async move {
            match req.worker {
                Worker::Sol => {
                    self.sol_calls.fetch_add(1, Ordering::SeqCst);
                    tokio::time::sleep(self.sol_delay).await;
                    AttemptOutcome::Completed {
                        session_id: format!("sol_probe_{}", req.task.id),
                        candidate_oid: Some(format!("cand_{}", req.task.id)),
                        summary: "probe ok".to_owned(),
                        diff_stats: Some(DiffSummary {
                            files: 1,
                            added: 2,
                            deleted: 0,
                            net_lines: 2,
                        }),
                        usage: None,
                    }
                }
                Worker::Hydrogen => {
                    self.hyd_calls.fetch_add(1, Ordering::SeqCst);
                    AttemptOutcome::Completed {
                        session_id: format!("hyd_{}", req.task.id),
                        candidate_oid: None,
                        summary: "unexpected Hydrogen call".to_owned(),
                        diff_stats: None,
                        usage: None,
                    }
                }
            }
        })
    }
}

#[test]
fn stale_completion_cannot_override_billing_cooldown_or_probe() {
    let dir = tempdir().unwrap();
    let cfg = test_config(dir.path(), dir.path());
    let mut db = Store::open(&cfg.runtime.db_path).unwrap();
    let key = BreakerKey::for_worker(Worker::Sol, &cfg);
    let now = Utc::now();
    let opened = db
        .record_breaker_failure(
            &key,
            FailureClass::PaymentRequired402,
            None,
            &cfg.breaker,
            now,
        )
        .unwrap();
    db.record_breaker_attempt_success(&key, "old", now).unwrap();
    for fault in [
        FailureClass::RateLimited429,
        FailureClass::Timeout,
        FailureClass::ExecutionError,
    ] {
        let b = db
            .record_breaker_attempt_failure(&key, "old", fault, Some(2), &cfg.breaker, now)
            .unwrap();
        assert_eq!(b.state, "open");
        assert_eq!(b.last_failure_class, Some(FailureClass::PaymentRequired402));
    }
    let later = opened.open_until.unwrap() + TimeDelta::seconds(1);
    assert_eq!(
        db.acquire_breaker_permit(&key, "probe", 30, later).unwrap(),
        BreakerPermit::HalfOpenProbe
    );
    db.record_breaker_attempt_success(&key, "old", later)
        .unwrap();
    db.record_breaker_attempt_failure(
        &key,
        "old",
        FailureClass::Timeout,
        None,
        &cfg.breaker,
        later,
    )
    .unwrap();
    assert_eq!(
        db.get_breaker(&key)
            .unwrap()
            .unwrap()
            .probe_lease_owner
            .as_deref(),
        Some("probe")
    );
    db.record_breaker_attempt_success(&key, "probe", later)
        .unwrap();
    assert_eq!(db.get_breaker(&key).unwrap().unwrap().state, "closed");
}

#[tokio::test]
async fn test_3_402_persistent_cooldown_restart_retention_and_single_half_open_probe() {
    let dir = tempdir().unwrap();
    let repo_root = dir.path().join("repo");
    fs::create_dir_all(&repo_root).unwrap();
    let cfg = test_config(dir.path(), &repo_root);
    let store = setup_store(&cfg);

    let t0 = DateTime::parse_from_rfc3339("2026-12-06T00:00:00Z")
        .unwrap()
        .with_timezone(&Utc);
    let clock = Arc::new(MockClock::new(t0));

    let worker1 = Arc::new(MockWorkerExecutor::with_outcomes([
        AttemptOutcome::ChannelFault {
            failure_class: FailureClass::PaymentRequired402,
            detail: "insufficient credits".to_owned(),
            retry_after_s: None,
            usage: None,
        },
    ]));

    let scheduler1 = Arc::new(
        Scheduler::new(
            Arc::clone(&store),
            cfg.clone(),
            Arc::clone(&worker1) as _,
            Arc::new(MockAcceptanceRunner::default()),
            Arc::new(MockFinalizeHandler),
            Arc::new(MockHealthChecker::default()),
        )
        .with_clock(Arc::clone(&clock) as _),
    );

    let t1 = store
        .lock()
        .unwrap()
        .enqueue_task_idempotent(
            "dispatch",
            "req_402_1",
            &write_brief(vec!["src/**"], None),
            "base0",
            cfg.runtime.task_defaults(),
        )
        .unwrap()
        .receipt
        .id;
    assert!(scheduler1.run_once().await.unwrap());
    assert_eq!(
        store.lock().unwrap().get_task(&t1).unwrap().execution_state,
        ExecutionState::InfraExhausted
    );

    let sol_key = BreakerKey::for_worker(Worker::Sol, &cfg);
    let b1 = store
        .lock()
        .unwrap()
        .get_breaker(&sol_key)
        .unwrap()
        .unwrap();
    assert_eq!(b1.state, "open");
    assert_eq!(b1.open_until, Some(t0 + TimeDelta::seconds(600)));
    assert_eq!(
        b1.last_failure_class,
        Some(FailureClass::PaymentRequired402)
    );

    // Task 2 while breaker is open -> Sol must NOT be called
    clock.advance(TimeDelta::seconds(10));
    let t2 = store
        .lock()
        .unwrap()
        .enqueue_task_idempotent(
            "dispatch",
            "req_402_2",
            &write_brief(vec!["tests/**"], None),
            "base0",
            cfg.runtime.task_defaults(),
        )
        .unwrap()
        .receipt
        .id;
    assert!(scheduler1.run_once().await.unwrap());
    assert_eq!(
        store.lock().unwrap().get_task(&t2).unwrap().execution_state,
        ExecutionState::InfraExhausted
    );
    for (id, summary) in [(&t1, "payment_required_402"), (&t2, "payment_circuit_open")] {
        let response = McpServer::new(Arc::clone(&scheduler1))
            .handle_request(&json!({
                "jsonrpc":"2.0", "id":1, "method":"tools/call",
                "params":{"name":"task_collect","arguments":{"id":id}}
            }))
            .await
            .unwrap();
        let receipt = parse_tool_json(&response["result"]);
        assert_eq!(receipt["reason_summary"], summary);
        assert_eq!(
            receipt["recommended_action"],
            "check_provider_balance_before_retry"
        );
    }
    let reqs1 = worker1.recorded_requests();
    assert_eq!(
        reqs1.iter().filter(|r| r.worker == Worker::Sol).count(),
        1,
        "Sol must not be invoked while breaker is open"
    );
    assert_eq!(
        reqs1
            .iter()
            .filter(|r| r.worker == Worker::Hydrogen)
            .count(),
        0
    );

    // Simulate process restart: drop scheduler1/store and reopen Store + Scheduler
    drop(scheduler1);
    drop(store);
    let reopened_store = Arc::new(Mutex::new(Store::open(&cfg.runtime.db_path).unwrap()));
    let barrier_exec = Arc::new(BarrierSolExecutor {
        sol_calls: AtomicUsize::new(0),
        hyd_calls: AtomicUsize::new(0),
        sol_delay: Duration::from_millis(120),
    });
    let scheduler2 = Arc::new(
        Scheduler::new(
            Arc::clone(&reopened_store),
            cfg.clone(),
            Arc::clone(&barrier_exec) as _,
            Arc::new(MockAcceptanceRunner::default()),
            Arc::new(MockFinalizeHandler),
            Arc::new(MockHealthChecker::default()),
        )
        .with_clock(Arc::clone(&clock) as _),
    );
    scheduler2.recover_on_startup().unwrap();
    let mcp2 = McpServer::new(Arc::clone(&scheduler2));

    let health_resp = mcp2
        .handle_request(&json!({
            "jsonrpc": "2.0", "id": 1, "method": "tools/call",
            "params": { "name": "channel_health", "arguments": { "channel": "sol" } }
        }))
        .await
        .unwrap();
    let health_json = parse_tool_json(&health_resp["result"]);
    assert_eq!(health_json["channels"]["sol"]["available"], false);
    assert_eq!(health_json["channels"]["sol"]["breaker_state"], "open");
    assert_eq!(
        health_json["channels"]["sol"]["last_failure_class"],
        "payment_required_402"
    );

    // Advance clock past 600s cooldown and dispatch 2 concurrent tasks -> strictly 1 half_open probe!
    clock.advance(TimeDelta::seconds(600));
    let p1 = reopened_store
        .lock()
        .unwrap()
        .enqueue_task_idempotent(
            "dispatch",
            "req_probe_1",
            &write_brief(vec!["a/**"], None),
            "base0",
            cfg.runtime.task_defaults(),
        )
        .unwrap()
        .receipt
        .id;
    let p2 = reopened_store
        .lock()
        .unwrap()
        .enqueue_task_idempotent(
            "dispatch",
            "req_probe_2",
            &write_brief(vec!["b/**"], None),
            "base0",
            cfg.runtime.task_defaults(),
        )
        .unwrap()
        .receipt
        .id;

    let shutdown = CancellationToken::new();
    let sched_run = Arc::clone(&scheduler2);
    let shut_run = shutdown.clone();
    let runner = tokio::spawn(async move { sched_run.run(shut_run).await });

    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let (s1, s2) = {
                let s = reopened_store.lock().unwrap();
                (
                    s.get_task(&p1).unwrap().execution_state,
                    s.get_task(&p2).unwrap().execution_state,
                )
            };
            if s1.is_terminal() && s2.is_terminal() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    shutdown.cancel();
    let _ = runner.await;

    assert_eq!(
        barrier_exec.sol_calls.load(Ordering::SeqCst),
        1,
        "strictly one concurrent task may acquire the half_open probe lease"
    );
    assert_eq!(barrier_exec.hyd_calls.load(Ordering::SeqCst), 0);

    let b_final = reopened_store
        .lock()
        .unwrap()
        .get_breaker(&sol_key)
        .unwrap()
        .unwrap();
    assert_eq!(b_final.state, "closed");
    assert_eq!(b_final.consecutive_failures, 0);
}

#[tokio::test]
async fn test_4_429_retry_after_and_transient_3_failure_threshold() {
    let dir = tempdir().unwrap();
    let repo_root = dir.path().join("repo");
    fs::create_dir_all(&repo_root).unwrap();
    let cfg = test_config(dir.path(), &repo_root);
    let store = setup_store(&cfg);

    let t0 = DateTime::parse_from_rfc3339("2026-12-06T01:00:00Z")
        .unwrap()
        .with_timezone(&Utc);
    let clock = Arc::new(MockClock::new(t0));

    let worker = Arc::new(MockWorkerExecutor::with_outcomes([
        // 1) 429 with retry_after_s = 42 -> opens for 42s
        AttemptOutcome::ChannelFault {
            failure_class: FailureClass::RateLimited429,
            detail: "slow down".to_owned(),
            retry_after_s: Some(42),
            usage: None,
        },
        // 2) Probe succeeds after 42s -> closes breaker
        AttemptOutcome::Completed {
            session_id: "sol_ok".to_owned(),
            candidate_oid: Some("oid_ok".to_owned()),
            summary: "ok".to_owned(),
            diff_stats: None,
            usage: None,
        },
        // 3) Disconnected #1 -> stays closed
        AttemptOutcome::ChannelFault {
            failure_class: FailureClass::Disconnected,
            detail: "reset 1".to_owned(),
            retry_after_s: None,
            usage: None,
        },
        // 4) Disconnected #2 -> stays closed
        AttemptOutcome::ChannelFault {
            failure_class: FailureClass::Disconnected,
            detail: "reset 2".to_owned(),
            retry_after_s: None,
            usage: None,
        },
        // 5) Disconnected #3 -> opens for transient_cooldown_s (120s)
        AttemptOutcome::ChannelFault {
            failure_class: FailureClass::Disconnected,
            detail: "reset 3".to_owned(),
            retry_after_s: None,
            usage: None,
        },
    ]));

    let scheduler = Arc::new(
        Scheduler::new(
            Arc::clone(&store),
            cfg.clone(),
            Arc::clone(&worker) as _,
            Arc::new(MockAcceptanceRunner::default()),
            Arc::new(MockFinalizeHandler),
            Arc::new(MockHealthChecker::default()),
        )
        .with_clock(Arc::clone(&clock) as _),
    );
    let sol_key = BreakerKey::for_worker(Worker::Sol, &cfg);

    // Step 1: 429 opens with retry_after_s = 42
    store
        .lock()
        .unwrap()
        .enqueue_task_idempotent(
            "dispatch",
            "r429",
            &write_brief(vec!["s_429/**"], None),
            "base0",
            cfg.runtime.task_defaults(),
        )
        .unwrap();
    assert!(scheduler.run_once().await.unwrap());
    let b429 = store
        .lock()
        .unwrap()
        .get_breaker(&sol_key)
        .unwrap()
        .unwrap();
    assert_eq!(b429.state, "open");
    assert_eq!(b429.open_until, Some(t0 + TimeDelta::seconds(42)));
    assert_eq!(b429.last_failure_class, Some(FailureClass::RateLimited429));

    // Step 2: Advance 43s -> probe succeeds -> closed
    clock.advance(TimeDelta::seconds(43));
    store
        .lock()
        .unwrap()
        .enqueue_task_idempotent(
            "dispatch",
            "r_recover",
            &write_brief(vec!["s_recover/**"], None),
            "base0",
            cfg.runtime.task_defaults(),
        )
        .unwrap();
    assert!(scheduler.run_once().await.unwrap());
    assert_eq!(
        store
            .lock()
            .unwrap()
            .get_breaker(&sol_key)
            .unwrap()
            .unwrap()
            .state,
        "closed"
    );

    // Step 3: 2 consecutive Disconnected stay closed, 3rd opens for 120s
    for (idx, expected_state) in [(1, "closed"), (2, "closed"), (3, "open")] {
        store
            .lock()
            .unwrap()
            .enqueue_task_idempotent(
                "dispatch",
                &format!("r_disc_{idx}"),
                &write_brief(vec![&format!("s_disc_{idx}/**")], None),
                "base0",
                cfg.runtime.task_defaults(),
            )
            .unwrap();
        assert!(scheduler.run_once().await.unwrap());
        let b = store
            .lock()
            .unwrap()
            .get_breaker(&sol_key)
            .unwrap()
            .unwrap();
        assert_eq!(b.state, expected_state);
        assert_eq!(b.consecutive_failures, idx);
        if expected_state == "open" {
            assert_eq!(
                b.open_until,
                Some(clock.now_utc() + TimeDelta::seconds(120))
            );
            assert_eq!(b.last_failure_class, Some(FailureClass::Disconnected));
        }
    }
    let requests = worker.recorded_requests();
    assert_eq!(requests.len(), 5);
    assert!(requests.iter().all(|req| req.worker == Worker::Sol));
}

#[tokio::test]
async fn test_5_cancel_explicit_review_of_node_transitions_parent_to_needs_brain_and_terminal_graph(
) {
    let dir = tempdir().unwrap();
    let repo_root = dir.path().join("repo");
    fs::create_dir_all(&repo_root).unwrap();
    let cfg = test_config(dir.path(), &repo_root);
    let store = setup_store(&cfg);

    let worker = Arc::new(MockWorkerExecutor::with_outcomes([
        AttemptOutcome::Completed {
            session_id: "sol_fix".to_owned(),
            candidate_oid: Some("oid_fix_cancel_rev".to_owned()),
            summary: "fixed".to_owned(),
            diff_stats: Some(DiffSummary {
                files: 3,
                added: 20,
                deleted: 5,
                net_lines: 15,
            }),
            usage: None,
        },
    ]));
    let acceptance = Arc::new(MockAcceptanceRunner::with_outcomes([AcceptanceOutcome {
        passed: true,
        checks_summary: BTreeMap::from([("diff_scope".to_owned(), "pass".to_owned())]),
        failure_feedback: None,
        diff_stats: Some(DiffSummary {
            files: 3,
            added: 20,
            deleted: 5,
            net_lines: 15,
        }),
    }]));

    let scheduler = Arc::new(Scheduler::new(
        Arc::clone(&store),
        cfg.clone(),
        Arc::clone(&worker) as _,
        acceptance,
        Arc::new(MockFinalizeHandler),
        Arc::new(MockHealthChecker::default()),
    ));
    let mcp = McpServer::new(Arc::clone(&scheduler));

    let graph_spec = GraphSpec {
        schema_version: SCHEMA_VERSION,
        repo_id: "demo".to_owned(),
        nodes: vec![
            GraphNodeSpec {
                node_id: "fix".to_owned(),
                brief: write_brief(vec!["src/**"], None),
                depends_on: vec![],
                base_from: None,
                review_of: None,
            },
            GraphNodeSpec {
                node_id: "review".to_owned(),
                brief: read_brief(
                    "review",
                    "Review fix diff",
                    BTreeMap::from([("diff".to_owned(), "{{fix.diff_path}}".to_owned())]),
                ),
                depends_on: vec![],
                base_from: None,
                review_of: Some("fix".to_owned()),
            },
        ],
        result_node_ids: vec!["fix".to_owned()],
        graph_deadline_s: Some(300),
        auto_merge: None,
        request_id: Some("req_cancel_review_of".to_owned()),
    };

    let resp = mcp
        .handle_request(&json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/call",
            "params": {
                "name": "dispatch_graph",
                "arguments": serde_json::to_value(&graph_spec).unwrap()
            }
        }))
        .await
        .unwrap();
    let parsed = parse_tool_json(&resp["result"]);
    let graph_id = parsed["graph_id"].as_str().unwrap().to_owned();
    let fix_id = parsed["node_task_ids"]["fix"].as_str().unwrap().to_owned();
    let review_id = parsed["node_task_ids"]["review"]
        .as_str()
        .unwrap()
        .to_owned();

    // Run only the `fix` task once so it enters `Reviewing` while `review` is still `Queued`.
    assert!(scheduler.run_once().await.unwrap());
    {
        let s = store.lock().unwrap();
        assert_eq!(
            s.get_task(&fix_id).unwrap().execution_state,
            ExecutionState::Reviewing
        );
        assert_eq!(
            s.get_task(&review_id).unwrap().execution_state,
            ExecutionState::Queued
        );
    }

    // Cancel the queued explicit `review_of` node -> parent immediately becomes `NeedsBrain` and graph becomes terminal.
    let (canceled, rev_state) = scheduler
        .cancel_task(&review_id, Some("user_canceled_review"))
        .unwrap();
    assert!(canceled);
    assert_eq!(rev_state, ExecutionState::Canceled);

    let s = store.lock().unwrap();
    let fix_snap = s.get_task(&fix_id).unwrap();
    assert_eq!(fix_snap.execution_state, ExecutionState::NeedsBrain);
    assert_eq!(fix_snap.reason_code, "review_blocker");
    assert_eq!(
        s.get_task_reason_summary(&fix_id).unwrap().as_deref(),
        Some("second_review_failed")
    );
    let graph = s.get_graph_record(&graph_id).unwrap();
    assert!(graph.execution_state.is_terminal());
    assert_eq!(graph.execution_state, ExecutionState::Canceled);
}

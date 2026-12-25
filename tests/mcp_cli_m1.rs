mod common;

use std::{
    collections::BTreeMap,
    fs,
    io::{BufRead, BufReader, Write},
    path::Path,
    process::{Command, Stdio},
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use chrono::{TimeDelta, Utc};
use serde_json::{json, Value};
use tempfile::tempdir;

use orch_runtime::{
    config::Config,
    domain::{
        Access, ExecutionState, FailureClass, FinalizeState, Receipt, TaskBrief, Worker,
        RECEIPT_MAX_BYTES,
    },
    mcp::McpServer,
    platform::CommandTimeout,
    scheduler::{
        AcceptanceOutcome, AttemptOutcome, AttemptRequest, BoxFuture, Clock, MockAcceptanceRunner,
        MockClock, MockFinalizeHandler, MockHealthChecker, MockWorkerExecutor, Scheduler,
        WorkerExecutor,
    },
    store::Store,
};

fn write_test_config(dir: &Path) -> (std::path::PathBuf, Config) {
    let repo_root = dir.join("repo");
    fs::create_dir_all(&repo_root).unwrap();
    let cfg_path = dir.join("orch.toml");
    let toml_str = format!(
        r#"
schema_version = 1

[runtime]
db_path = "state/orch.sqlite3"
worktree_root = "state/worktrees"
artifact_root = "state/artifacts"
wait_interval_ms = 50

[workers.hydrogen]
gateway_endpoint_env = "ORCH_GEMLATCH_LOCAL_ENDPOINT"

[workers.sol]
model = "gpt-5-codex"
credential_env = "ORCH_SOL_CREDENTIAL"

[repos.orch-pilot]
root = '{}'
target_ref = "refs/heads/orch/integration"

[repos.orch-pilot.checks]
rust_status_test = ["cargo", "test"]
"#,
        repo_root.to_string_lossy().replace('\\', "\\\\")
    );
    fs::write(&cfg_path, toml_str).unwrap();
    let cfg = Config::load(&cfg_path).unwrap();
    (cfg_path, cfg)
}

fn sample_write_brief(request_id: Option<&str>) -> TaskBrief {
    TaskBrief {
        schema_version: 1,
        repo_id: Some("orch-pilot".to_owned()),
        repo_path: None,
        kind: "fix".to_owned(),
        access: Access::Write,
        objective: "fix status sorting".to_owned(),
        context_files: vec![],
        allowed_globs: vec!["src/**".to_owned()],
        forbidden_paths: vec![".git/**".to_owned()],
        checks: vec!["rust_status_test".to_owned()],
        upstream_artifacts: BTreeMap::new(),
        attempt_timeout_s: Some(30),
        effort: None,
        task_deadline_s: Some(120),
        interaction_policy: None,
        second_review: None,
        auto_merge: None,
        request_id: request_id.map(str::to_owned),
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

#[test]
fn test_1_mcp_stdio_handshake_8_tools_and_ping() {
    let dir = tempdir().unwrap();
    let (cfg_path, cfg) = write_test_config(dir.path());
    let _owner = common::TestScheduler::start(
        &cfg_path,
        &cfg.runtime.db_path,
        &Command::new(env!("CARGO_BIN_EXE_orch")),
    );

    let mut child = Command::new(env!("CARGO_BIN_EXE_orch"))
        .args(["serve", "--config"])
        .arg(&cfg_path)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn orch serve");

    let mut stdin = child.stdin.take().unwrap();
    let stdout = child.stdout.take().unwrap();
    let mut reader = BufReader::new(stdout);

    let requests = [
        json!({"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {}}),
        json!({"jsonrpc": "2.0", "method": "notifications/initialized"}),
        json!({"jsonrpc": "2.0", "id": 2, "method": "tools/list", "params": {}}),
        json!({"jsonrpc": "2.0", "id": 3, "method": "ping", "params": {}}),
    ];

    for req in &requests {
        writeln!(stdin, "{}", req).unwrap();
    }
    stdin.flush().unwrap();

    let mut responses = Vec::new();
    for _ in 0..3 {
        let mut line = String::new();
        let n = reader.read_line(&mut line).unwrap();
        assert!(n > 0, "expected jsonrpc response line");
        let val: Value = serde_json::from_str(line.trim()).unwrap();
        responses.push(val);
    }

    drop(stdin);
    let status = child.wait().unwrap();
    assert!(
        status.success(),
        "orch serve should exit cleanly on stdin EOF"
    );

    // Concurrent JSON-RPC responses are correlated by ID, independently of arrival order.
    responses.sort_by_key(|response| response["id"].as_u64().unwrap());

    assert_eq!(responses[0]["id"], 1);
    assert!(responses[0]["result"]["capabilities"]["tools"].is_object());

    assert_eq!(responses[1]["id"], 2);
    let tools = responses[1]["result"]["tools"].as_array().unwrap();
    assert_eq!(tools.len(), 8);
    let names: Vec<&str> = tools.iter().map(|t| t["name"].as_str().unwrap()).collect();
    assert_eq!(
        names,
        vec![
            "dispatch",
            "dispatch_graph",
            "task_status",
            "task_collect",
            "task_cancel",
            "task_finalize",
            "channel_health",
            "ledger_report",
        ]
    );

    assert_eq!(responses[2]["id"], 3);
    assert_eq!(responses[2]["result"], json!({}));
}

#[tokio::test]
async fn test_2_full_dispatch_lifecycle_idempotency_collect_finalize_and_ledger() {
    let dir = tempdir().unwrap();
    let (_cfg_path, cfg) = write_test_config(dir.path());
    let mut store = Store::open(&cfg.runtime.db_path).unwrap();
    store.sync_repos(&cfg).unwrap();

    let scheduler = Arc::new(Scheduler::with_mocks(Arc::new(Mutex::new(store)), cfg));
    let mcp = McpServer::new(Arc::clone(&scheduler));

    // dispatch_graph is enabled in M2 and validates arguments
    let dg_resp = mcp
        .handle_request(&json!({
            "jsonrpc": "2.0",
            "id": 10,
            "method": "tools/call",
            "params": { "name": "dispatch_graph", "arguments": {} }
        }))
        .await
        .unwrap();
    let (is_err, dg_val) = parse_tool_text(&dg_resp);
    assert!(is_err);
    assert_eq!(dg_val["error"], "invalid_arguments");

    // 1. dispatch
    let brief = sample_write_brief(None);
    let d1 = mcp
        .handle_request(&json!({
            "jsonrpc": "2.0",
            "id": 11,
            "method": "tools/call",
            "params": {
                "name": "dispatch",
                "arguments": {
                    "request_id": "req_life_1",
                    "brief": brief
                }
            }
        }))
        .await
        .unwrap();
    let (is_err, d1_val) = parse_tool_text(&d1);
    assert!(!is_err);
    assert_eq!(d1_val["deduplicated"], false);
    let task_id = d1_val["task_id"].as_str().unwrap().to_owned();

    // Idempotent replay
    let d2 = mcp
        .handle_request(&json!({
            "jsonrpc": "2.0",
            "id": 12,
            "method": "tools/call",
            "params": {
                "name": "dispatch",
                "arguments": {
                    "request_id": "req_life_1",
                    "brief": sample_write_brief(None)
                }
            }
        }))
        .await
        .unwrap();
    let (is_err, d2_val) = parse_tool_text(&d2);
    assert!(!is_err);
    assert_eq!(d2_val["deduplicated"], true);
    assert_eq!(d2_val["task_id"], task_id);

    // Run scheduler once
    assert!(scheduler.run_once().await.unwrap());

    // task_status
    let st = mcp
        .handle_request(&json!({
            "jsonrpc": "2.0",
            "id": 13,
            "method": "tools/call",
            "params": { "name": "task_status", "arguments": { "id": task_id } }
        }))
        .await
        .unwrap();
    let (is_err, st_val) = parse_tool_text(&st);
    assert!(!is_err);
    assert_eq!(st_val["execution_state"], "ready");
    assert_eq!(st_val["finalize_state"], "pending");

    // task_collect
    let col = mcp
        .handle_request(&json!({
            "jsonrpc": "2.0",
            "id": 14,
            "method": "tools/call",
            "params": { "name": "task_collect", "arguments": { "id": task_id } }
        }))
        .await
        .unwrap();
    let raw_receipt_text = col["result"]["content"][0]["text"].as_str().unwrap();
    assert!(raw_receipt_text.len() <= RECEIPT_MAX_BYTES);
    let receipt: Receipt = serde_json::from_str(raw_receipt_text).unwrap();
    assert_eq!(receipt.execution_state, ExecutionState::Ready);
    let token = receipt
        .decision_token
        .clone()
        .expect("decision_token present");

    // Tampered token rejected
    let bad_fin = mcp
        .handle_request(&json!({
            "jsonrpc": "2.0",
            "id": 15,
            "method": "tools/call",
            "params": {
                "name": "task_finalize",
                "arguments": {
                    "request_id": "fin_bad",
                    "id": task_id,
                    "action": "merge",
                    "decision_token": format!("{token}_tampered"),
                    "cleanup": "remove"
                }
            }
        }))
        .await
        .unwrap();
    let (is_err, bad_fin_val) = parse_tool_text(&bad_fin);
    assert!(is_err);
    assert_eq!(bad_fin_val["error"], "invalid_decision_token");

    // Valid token merge + remove
    let good_fin = mcp
        .handle_request(&json!({
            "jsonrpc": "2.0",
            "id": 16,
            "method": "tools/call",
            "params": {
                "name": "task_finalize",
                "arguments": {
                    "request_id": "fin_good",
                    "id": task_id,
                    "action": "merge",
                    "decision_token": token,
                    "cleanup": "remove"
                }
            }
        }))
        .await
        .unwrap();
    let (is_err, good_fin_val) = parse_tool_text(&good_fin);
    assert!(!is_err);
    assert_eq!(good_fin_val["finalize_state"], "merged");
    assert_eq!(good_fin_val["cleanup_state"], "removed");

    // ledger_report
    let from_utc = (Utc::now() - TimeDelta::minutes(5)).to_rfc3339();
    let to_utc = (Utc::now() + TimeDelta::minutes(5)).to_rfc3339();
    let led = mcp
        .handle_request(&json!({
            "jsonrpc": "2.0",
            "id": 17,
            "method": "tools/call",
            "params": {
                "name": "ledger_report",
                "arguments": { "from_utc": from_utc, "to_utc": to_utc }
            }
        }))
        .await
        .unwrap();
    let (is_err, led_val) = parse_tool_text(&led);
    assert!(!is_err);
    assert!(led_val["total_entries"].as_u64().unwrap() >= 2);
    assert!(led_val["by_channel"]["sol"].is_object());
}

#[tokio::test]
async fn test_3_quality_repair_loop_passes_on_3rd_attempt_and_needs_brain_after_3_failures() {
    // Part A: fail twice, pass on 3rd attempt with same session_id
    let dir = tempdir().unwrap();
    let (_cfg_path, cfg) = write_test_config(dir.path());
    let mut store = Store::open(&cfg.runtime.db_path).unwrap();
    store.sync_repos(&cfg).unwrap();
    let enq = store
        .enqueue_task_idempotent(
            "dispatch",
            "req_rep_1",
            &sample_write_brief(None),
            "base0",
            cfg.runtime.task_defaults(),
        )
        .unwrap();

    let worker = Arc::new(MockWorkerExecutor::with_outcomes([
        AttemptOutcome::Completed {
            session_id: "sol_sess_fixed".to_owned(),
            candidate_oid: Some("cand_1".to_owned()),
            summary: "attempt 1".to_owned(),
            diff_stats: None,
            usage: None,
        },
        AttemptOutcome::Completed {
            session_id: "sol_sess_fixed".to_owned(),
            candidate_oid: Some("cand_2".to_owned()),
            summary: "attempt 2".to_owned(),
            diff_stats: None,
            usage: None,
        },
        AttemptOutcome::Completed {
            session_id: "sol_sess_fixed".to_owned(),
            candidate_oid: Some("cand_3".to_owned()),
            summary: "attempt 3".to_owned(),
            diff_stats: None,
            usage: None,
        },
    ]));
    let acceptance = Arc::new(MockAcceptanceRunner::with_outcomes([
        AcceptanceOutcome {
            passed: false,
            checks_summary: BTreeMap::from([("rust_status_test".to_owned(), "fail".to_owned())]),
            failure_feedback: Some("test failed #1".to_owned()),
            diff_stats: None,
        },
        AcceptanceOutcome {
            passed: false,
            checks_summary: BTreeMap::from([("rust_status_test".to_owned(), "fail".to_owned())]),
            failure_feedback: Some("test failed #2".to_owned()),
            diff_stats: None,
        },
        AcceptanceOutcome {
            passed: true,
            checks_summary: BTreeMap::from([("rust_status_test".to_owned(), "pass".to_owned())]),
            failure_feedback: None,
            diff_stats: None,
        },
    ]));

    let store_arc = Arc::new(Mutex::new(store));
    let scheduler = Scheduler::new(
        Arc::clone(&store_arc),
        cfg.clone(),
        Arc::clone(&worker) as _,
        acceptance,
        Arc::new(MockFinalizeHandler),
        Arc::new(MockHealthChecker::default()),
    );
    assert!(scheduler.run_once().await.unwrap());

    let snap = store_arc.lock().unwrap().get_task(&enq.receipt.id).unwrap();
    assert_eq!(snap.execution_state, ExecutionState::Ready);
    assert_eq!(snap.quality_repairs, 2);

    let reqs = worker.recorded_requests();
    assert_eq!(reqs.len(), 3);
    assert_eq!(reqs[0].resume_session_id, None);
    assert_eq!(reqs[1].resume_session_id.as_deref(), Some("sol_sess_fixed"));
    assert_eq!(reqs[1].repair_feedback.as_deref(), Some("test failed #1"));
    assert_eq!(reqs[2].resume_session_id.as_deref(), Some("sol_sess_fixed"));
    assert_eq!(reqs[2].repair_feedback.as_deref(), Some("test failed #2"));

    // Part B: 3 consecutive failures -> needs_brain
    let mut brief2 = sample_write_brief(None);
    brief2.allowed_globs = vec!["tests/**".to_owned()];
    let enq2 = store_arc
        .lock()
        .unwrap()
        .enqueue_task_idempotent(
            "dispatch",
            "req_rep_2",
            &brief2,
            "base0",
            cfg.runtime.task_defaults(),
        )
        .unwrap();
    let acceptance_all_fail = Arc::new(MockAcceptanceRunner::with_outcomes([
        AcceptanceOutcome {
            passed: false,
            checks_summary: BTreeMap::from([("rust_status_test".to_owned(), "fail".to_owned())]),
            failure_feedback: Some("fail 1".to_owned()),
            diff_stats: None,
        },
        AcceptanceOutcome {
            passed: false,
            checks_summary: BTreeMap::from([("rust_status_test".to_owned(), "fail".to_owned())]),
            failure_feedback: Some("fail 2".to_owned()),
            diff_stats: None,
        },
        AcceptanceOutcome {
            passed: false,
            checks_summary: BTreeMap::from([("rust_status_test".to_owned(), "fail".to_owned())]),
            failure_feedback: Some("fail 3".to_owned()),
            diff_stats: None,
        },
    ]));
    let scheduler2 = Scheduler::new(
        Arc::clone(&store_arc),
        cfg,
        Arc::new(MockWorkerExecutor::default()),
        acceptance_all_fail,
        Arc::new(MockFinalizeHandler),
        Arc::new(MockHealthChecker::default()),
    );
    assert!(scheduler2.run_once().await.unwrap());

    let snap2 = store_arc
        .lock()
        .unwrap()
        .get_task(&enq2.receipt.id)
        .unwrap();
    assert_eq!(snap2.execution_state, ExecutionState::NeedsBrain);
    assert_eq!(snap2.quality_repairs, 2);
    assert_eq!(snap2.reason_code, "check_fail_after_repair");
    assert_eq!(
        store_arc
            .lock()
            .unwrap()
            .get_task_reason_summary(&enq2.receipt.id)
            .unwrap()
            .as_deref(),
        Some("quality_repair_limit_exceeded")
    );
}

#[tokio::test]
async fn write_faults_stay_on_sol_and_preserve_permission_blockers() {
    for failure_class in [
        FailureClass::Timeout,
        FailureClass::Disconnected,
        FailureClass::RateLimited429,
        FailureClass::ExecutionError,
        FailureClass::PaymentRequired402,
        FailureClass::ApprovalBlocked,
    ] {
        let dir = tempdir().unwrap();
        let (_cfg_path, cfg) = write_test_config(dir.path());
        let mut store = Store::open(&cfg.runtime.db_path).unwrap();
        store.sync_repos(&cfg).unwrap();
        let enq = store
            .enqueue_task_idempotent(
                "dispatch",
                "req_sol_fault",
                &sample_write_brief(None),
                "base0",
                cfg.runtime.task_defaults(),
            )
            .unwrap();

        let worker = Arc::new(MockWorkerExecutor::with_outcomes([
            AttemptOutcome::ChannelFault {
                failure_class,
                detail: "worker fault".to_owned(),
                retry_after_s: None,
                usage: None,
            },
        ]));
        let store = Arc::new(Mutex::new(store));
        let scheduler = Scheduler::new(
            Arc::clone(&store),
            cfg,
            Arc::clone(&worker) as _,
            Arc::new(MockAcceptanceRunner::default()),
            Arc::new(MockFinalizeHandler),
            Arc::new(MockHealthChecker::default()),
        );
        assert!(scheduler.run_once().await.unwrap());

        let reqs = worker.recorded_requests();
        assert_eq!(reqs.len(), 1, "{failure_class:?}");
        assert_eq!(reqs[0].worker, Worker::Sol);
        let store = store.lock().unwrap();
        let snap = store.get_task(&enq.receipt.id).unwrap();
        let expected_state = if failure_class == FailureClass::ApprovalBlocked {
            ExecutionState::NeedsBrain
        } else {
            ExecutionState::InfraExhausted
        };
        assert_eq!(snap.execution_state, expected_state);
        let expected_reason = match failure_class {
            FailureClass::ApprovalBlocked => "permission_boundary",
            FailureClass::Timeout => "timeout",
            FailureClass::Disconnected => "disconnected",
            FailureClass::RateLimited429 => "rate_limited",
            FailureClass::PaymentRequired402 => "payment_required_402",
            FailureClass::ExecutionError => "worker_crash",
            _ => unreachable!(),
        };
        assert_eq!(snap.reason_code, expected_reason);
        assert_eq!(
            store
                .get_task_reason_summary(&enq.receipt.id)
                .unwrap()
                .as_deref(),
            Some(failure_class.as_str())
        );
        let report = store
            .ledger_report(
                Utc::now() - TimeDelta::minutes(5),
                Utc::now() + TimeDelta::minutes(5),
            )
            .unwrap();
        assert_eq!(report.failure_classes[failure_class.as_str()], 1);
        assert_eq!(report.downgrade_stats.downgraded_to_hydrogen, 0);
    }
}

#[tokio::test]
async fn sol_wall_timeout_resume_at_task_deadline_is_infra_exhausted() {
    const WALL_S: u64 = 9;

    struct TimeoutWorker {
        clock: Arc<MockClock>,
        requests: Mutex<Vec<AttemptRequest>>,
    }

    impl WorkerExecutor for TimeoutWorker {
        fn execute<'a>(&'a self, req: AttemptRequest) -> BoxFuture<'a, AttemptOutcome> {
            Box::pin(async move {
                let deadline = req.task.deadline_at.unwrap();
                let wall = self.clock.now_utc() + TimeDelta::seconds(WALL_S as i64);
                self.clock.set(deadline.min(wall));
                let session_id = (req.attempt_no == 1).then(|| "original_session".to_owned());
                self.requests.lock().unwrap().push(req);
                AttemptOutcome::TimedOut {
                    kind: Some(CommandTimeout::Wall),
                    session_id,
                    usage: None,
                }
            })
        }
    }

    // Scale the default 900s/1500s budgets down to 9s/15s and advance the clock without sleeping.
    for (deadline_s, budgets, expected_state, expected_reason) in [
        (15, &[9, 6][..], ExecutionState::InfraExhausted, "timeout"),
        (
            6,
            &[6][..],
            ExecutionState::TimedOut,
            "task_deadline_exceeded",
        ),
    ] {
        let dir = tempdir().unwrap();
        let (_, mut cfg) = write_test_config(dir.path());
        cfg.runtime.wall_timeout_s = WALL_S;
        cfg.runtime.task_deadline_s = deadline_s;
        let mut store = Store::open(&cfg.runtime.db_path).unwrap();
        store.sync_repos(&cfg).unwrap();
        let brief = TaskBrief {
            attempt_timeout_s: None,
            task_deadline_s: None,
            ..sample_write_brief(None)
        };
        let task_id = store
            .enqueue_task_idempotent(
                "dispatch",
                "req_sol_timeout",
                &brief,
                "base0",
                cfg.runtime.task_defaults(),
            )
            .unwrap()
            .receipt
            .id;
        let deadline = store.get_task(&task_id).unwrap().deadline_at.unwrap();
        let clock = Arc::new(MockClock::new(
            deadline - TimeDelta::seconds(deadline_s as i64),
        ));
        let worker = Arc::new(TimeoutWorker {
            clock: Arc::clone(&clock),
            requests: Mutex::new(Vec::new()),
        });
        let store = Arc::new(Mutex::new(store));
        let scheduler = Scheduler::new(
            Arc::clone(&store),
            cfg,
            Arc::clone(&worker) as _,
            Arc::new(MockAcceptanceRunner::default()),
            Arc::new(MockFinalizeHandler),
            Arc::new(MockHealthChecker::default()),
        )
        .with_clock(clock.clone());
        assert!(scheduler.run_once().await.unwrap());
        assert_eq!(clock.now_utc(), deadline);

        let requests = worker.requests.lock().unwrap();
        assert_eq!(requests.len(), budgets.len());
        for (req, &budget) in requests.iter().zip(budgets) {
            assert_eq!(req.worker, Worker::Sol);
            assert!(
                (Duration::from_secs(budget - 1)..=Duration::from_secs(budget))
                    .contains(&req.timeout)
            );
        }
        assert!(!requests[0].timeout_resume);
        assert!(requests[0].resume_session_id.is_none());
        if let Some(resume) = requests.get(1) {
            assert!(resume.timeout_resume);
            assert_eq!(
                resume.resume_session_id.as_deref(),
                Some("original_session")
            );
        }
        let task = store.lock().unwrap().get_task(&task_id).unwrap();
        assert_eq!(task.execution_state, expected_state);
        assert_eq!(task.reason_code, expected_reason);
        if expected_state == ExecutionState::InfraExhausted {
            assert_eq!(
                store
                    .lock()
                    .unwrap()
                    .get_task_reason_summary(&task_id)
                    .unwrap()
                    .as_deref(),
                Some("wall_timeout")
            );
        }
    }
}

#[test]
fn test_5_cli_wait_and_status_exit_codes_and_readonly_behavior() {
    let dir = tempdir().unwrap();
    let (cfg_path, cfg) = write_test_config(dir.path());
    let orch_bin = env!("CARGO_BIN_EXE_orch");

    // Exit code 22: DB does not exist yet
    let out_22_status = Command::new(orch_bin)
        .args(["status", "t_missing", "--config"])
        .arg(&cfg_path)
        .output()
        .unwrap();
    assert_eq!(out_22_status.status.code(), Some(22));
    assert!(
        !cfg.runtime.db_path.exists(),
        "readonly CLI must not create DB"
    );

    let out_22_wait = Command::new(orch_bin)
        .args(["wait", "t_missing", "--config"])
        .arg(&cfg_path)
        .output()
        .unwrap();
    assert_eq!(out_22_wait.status.code(), Some(22));

    for args in [
        &["init", "-b", "main"][..],
        &[
            "-c",
            "user.name=Orch Test",
            "-c",
            "user.email=orch-test@example.invalid",
            "commit",
            "--allow-empty",
            "-m",
            "baseline",
        ],
        &["branch", "orch/integration"],
    ] {
        let out = Command::new("git")
            .args(args)
            .current_dir(&cfg.repos["orch-pilot"].root)
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "{}",
            String::from_utf8_lossy(&out.stderr)
        );
    }

    // Create DB and enqueue tasks in each terminal state + 1 live task
    let mut store = Store::open(&cfg.runtime.db_path).unwrap();
    store.sync_repos(&cfg).unwrap();
    let defaults = cfg.runtime.task_defaults();

    let mut make_task = |req_id: &str, target: Option<ExecutionState>| -> String {
        let enq = store
            .enqueue_task_idempotent(
                "dispatch",
                req_id,
                &sample_write_brief(None),
                "b0",
                defaults,
            )
            .unwrap();
        let id = enq.receipt.id;
        if let Some(state) = target {
            match state {
                ExecutionState::Ready => {
                    let s = store
                        .transition_execution_state(
                            &id,
                            0,
                            ExecutionState::Running,
                            "run",
                            None,
                            None,
                        )
                        .unwrap();
                    let s = store
                        .transition_execution_state(
                            &id,
                            s.revision,
                            ExecutionState::Verifying,
                            "ver",
                            Some("c1"),
                            None,
                        )
                        .unwrap();
                    store
                        .transition_execution_state(
                            &id,
                            s.revision,
                            ExecutionState::Ready,
                            "ok",
                            None,
                            None,
                        )
                        .unwrap();
                }
                ExecutionState::NeedsBrain => {
                    let s = store
                        .transition_execution_state(
                            &id,
                            0,
                            ExecutionState::Running,
                            "run",
                            None,
                            None,
                        )
                        .unwrap();
                    store
                        .transition_execution_state(
                            &id,
                            s.revision,
                            ExecutionState::NeedsBrain,
                            "nb",
                            None,
                            None,
                        )
                        .unwrap();
                }
                ExecutionState::Failed | ExecutionState::InfraExhausted => {
                    store
                        .transition_execution_state(&id, 0, state, "fail", None, None)
                        .unwrap();
                }
                ExecutionState::TimedOut => {
                    store
                        .transition_execution_state(
                            &id,
                            0,
                            ExecutionState::TimedOut,
                            "to",
                            None,
                            None,
                        )
                        .unwrap();
                }
                ExecutionState::Canceled => {
                    store
                        .transition_execution_state(
                            &id,
                            0,
                            ExecutionState::Canceled,
                            "can",
                            None,
                            None,
                        )
                        .unwrap();
                }
                _ => {}
            }
        }
        id
    };

    let t_ready = make_task("cli_0", Some(ExecutionState::Ready));
    let t_nb = make_task("cli_10", Some(ExecutionState::NeedsBrain));
    let t_fail = make_task("cli_11", Some(ExecutionState::Failed));
    let t_to = make_task("cli_12", Some(ExecutionState::TimedOut));
    let t_can = make_task("cli_13", Some(ExecutionState::Canceled));
    let t_infra = make_task("cli_14", Some(ExecutionState::InfraExhausted));
    let t_live_timeout = make_task("cli_20", None);
    let t_live_bg = make_task("cli_bg", None);

    // Check status exit 0 & 21
    let st_ok = Command::new(orch_bin)
        .args(["status", &t_ready, "--config"])
        .arg(&cfg_path)
        .arg("--json")
        .output()
        .unwrap();
    assert_eq!(st_ok.status.code(), Some(0));
    let st_json: Value = serde_json::from_slice(&st_ok.stdout).unwrap();
    assert_eq!(st_json["execution_state"], "ready");

    let st_missing = Command::new(orch_bin)
        .args(["status", "t_does_not_exist", "--config"])
        .arg(&cfg_path)
        .output()
        .unwrap();
    assert_eq!(st_missing.status.code(), Some(21));

    // Both wait formats retain the execution exit code.
    for (tid, expected_code) in [
        (&t_ready, 0),
        (&t_nb, 10),
        (&t_fail, 11),
        (&t_to, 12),
        (&t_can, 13),
        (&t_infra, 14),
    ] {
        for collect in [false, true] {
            let mut wait = Command::new(orch_bin);
            wait.args(["wait", tid, "--config"]).arg(&cfg_path);
            if collect {
                wait.arg("--collect");
            }
            let out = wait.output().unwrap();
            assert_eq!(out.status.code(), Some(expected_code), "for task {tid}");
            let parsed: Value = serde_json::from_slice(&out.stdout).unwrap();
            assert_eq!(parsed["id"], *tid);
            if collect {
                assert!(out.stdout.len() <= 3000);
                assert_eq!(
                    store.get_decision_token(tid).unwrap().unwrap().0,
                    parsed["decision_token"]
                );
            }
        }
    }

    let out_21 = Command::new(orch_bin)
        .args(["wait", "t_does_not_exist", "--config"])
        .arg(&cfg_path)
        .output()
        .unwrap();
    assert_eq!(out_21.status.code(), Some(21));

    let out_20 = Command::new(orch_bin)
        .args(["wait", &t_live_timeout, "--config"])
        .arg(&cfg_path)
        .args(["--timeout", "1"])
        .output()
        .unwrap();
    assert_eq!(out_20.status.code(), Some(20));

    // Check orch wait wakes and exits immediately when background writer transitions task to Ready
    let db_path_bg = cfg.runtime.db_path.clone();
    let tid_bg = t_live_bg.clone();
    let started = Instant::now();
    let writer_handle = std::thread::spawn(move || {
        std::thread::sleep(Duration::from_millis(250));
        let mut s = Store::open(&db_path_bg).unwrap();
        let snap = s
            .transition_execution_state(&tid_bg, 0, ExecutionState::Running, "run", None, None)
            .unwrap();
        let snap = s
            .transition_execution_state(
                &tid_bg,
                snap.revision,
                ExecutionState::Verifying,
                "ver",
                Some("c_bg"),
                None,
            )
            .unwrap();
        s.transition_execution_state(
            &tid_bg,
            snap.revision,
            ExecutionState::Ready,
            "done",
            None,
            None,
        )
        .unwrap();
    });

    let out_bg = Command::new(orch_bin)
        .args(["wait", &t_live_bg, "--config"])
        .arg(&cfg_path)
        .args(["--timeout", "10"])
        .output()
        .unwrap();
    writer_handle.join().unwrap();
    assert_eq!(out_bg.status.code(), Some(0));
    assert!(
        started.elapsed() < Duration::from_secs(5),
        "orch wait should exit promptly"
    );
    let bg_json: Value = serde_json::from_slice(&out_bg.stdout).unwrap();
    assert_eq!(bg_json["execution_state"], "ready");

    // Verify FinalizeState check
    let snap_final = store.get_task(&t_ready).unwrap();
    assert_eq!(snap_final.finalize_state, FinalizeState::Pending);
}

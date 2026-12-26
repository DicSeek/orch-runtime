use super::*;
use serde_json::json;
use tempfile::{tempdir, TempDir};

struct Fixture {
    dir: TempDir,
    scheduler: Arc<Scheduler>,
    worker: Arc<MockWorkerExecutor>,
    id: String,
    key: BreakerKey,
}

fn pass() -> AttemptOutcome {
    AttemptOutcome::Completed {
        session_id: "review".into(),
        candidate_oid: None,
        summary: r#"{"verdict":"pass","candidate_oid":"candidate"}"#.into(),
        diff_stats: None,
        usage: Some(WorkerUsage {
            input_tokens: Some(4),
            cached_input_tokens: Some(2),
            cost_usd: Some(0.1),
            ..Default::default()
        }),
    }
}

impl Fixture {
    fn new(paths: &[&str], outcomes: Vec<AttemptOutcome>) -> Self {
        let dir = tempdir().unwrap();
        let mut cfg = Config::parse(include_str!("../../orch.example.toml")).unwrap();
        cfg.runtime.db_path = dir.path().join("orch.sqlite3");
        cfg.runtime.artifact_root = dir.path().join("artifacts");
        cfg.workers
            .sol
            .effort_by_kind
            .insert("review".into(), "low".into());
        cfg.workers
            .sol
            .effort_by_kind
            .insert("implement".into(), "high".into());
        cfg.repos.get_mut("orch-pilot").unwrap().root = dir.path().to_owned();
        let mut db = Store::open(&cfg.runtime.db_path).unwrap();
        db.sync_repos(&cfg).unwrap();
        let brief = serde_json::from_value(json!({"schema_version":1,"repo_id":"orch-pilot","access":"write","kind":"implement","objective":"Update source", "allowed_globs":["src/**"], "attempt_timeout_s":3, "task_deadline_s":3, "second_review":"always"})).unwrap();
        let id = db
            .enqueue_task_idempotent(
                "dispatch",
                "test",
                &brief,
                "base",
                cfg.runtime.task_defaults(),
            )
            .unwrap()
            .receipt
            .id;
        let key = BreakerKey::for_worker(Worker::Hydrogen, &cfg);
        let worker = Arc::new(MockWorkerExecutor::default());
        worker.push_outcome(AttemptOutcome::Completed {
            session_id: "author".into(),
            candidate_oid: Some("candidate".into()),
            summary: "done".into(),
            diff_stats: None,
            usage: None,
        });
        for result in outcomes {
            worker.push_outcome(result);
        }
        let acceptance = Arc::new(MockAcceptanceRunner::default());
        acceptance.push_changed_paths(paths.iter().map(|s| s.to_string()).collect());
        let scheduler = Arc::new(Scheduler::new(
            Arc::new(Mutex::new(db)),
            cfg,
            worker.clone(),
            acceptance,
            Arc::new(MockFinalizeHandler),
            Arc::new(MockHealthChecker::default()),
        ));
        Self {
            dir,
            scheduler,
            worker,
            id,
            key,
        }
    }

    fn event(&self) -> serde_json::Value {
        serde_json::from_str(
            &std::fs::read_to_string(self.dir.path().join("events.jsonl")).unwrap(),
        )
        .unwrap()
    }
}

#[tokio::test]
async fn queue_expiry_releases_probe_without_charging_hydrogen_and_falls_back() {
    let f = Fixture::new(&["src/demo.rs"], vec![pass()]);
    let scheduler = &f.scheduler;
    let _held = scheduler.hydrogen_sem.acquire().await.unwrap();
    scheduler
        .store
        .lock()
        .unwrap()
        .record_breaker_failure(
            &f.key,
            FailureClass::RateLimited429,
            Some(1),
            &scheduler.config.breaker,
            Utc::now() - chrono::TimeDelta::seconds(5),
        )
        .unwrap();
    scheduler.run_once().await.unwrap();
    let store = scheduler.store.lock().unwrap();
    let b = store.get_breaker(&f.key).unwrap().unwrap();
    assert_eq!(b.consecutive_failures, 1);
    assert_eq!(b.last_failure_class, Some(FailureClass::RateLimited429));
    assert!(b.probe_lease_owner.is_none());
    let requests = f.worker.recorded_requests();
    assert_eq!(requests.len(), 2);
    assert!(requests.iter().all(|r| r.worker == Worker::Sol));
    let e = f.event();
    assert_eq!(e["review_channel"], "sol_fallback");
    assert_eq!(e["review_assurance"], "same_channel");
    assert_eq!(e["queue_timeouts"]["review_queue"], 1);
    assert_eq!(e["runtime_build"], env!("ORCH_BUILD"));
    assert_eq!(e["outcome"], "ready");
    assert!(e["timing_ms"]["review_queue"].as_u64().unwrap() >= 400);
    assert_eq!(e["attempt_metrics"].as_array().unwrap().len(), 2);
    assert_eq!(e["cost_usd"], 0.1);
    let db = rusqlite::Connection::open(&scheduler.config.runtime.db_path).unwrap();
    let (cause,effort):(String,String) = db.query_row("SELECT (SELECT reason_code FROM attempts WHERE attempt_no=2),effort FROM attempts WHERE attempt_no=3",[],|r|Ok((r.get(0)?,r.get(1)?))).unwrap();
    assert_eq!(cause, "channel_queue_timeout");
    assert_eq!(effort, "low");
}

#[tokio::test]
async fn canceled_queue_never_invokes_review_or_opens_breaker() {
    let f = Fixture::new(&["src/demo.rs"], vec![pass()]);
    let _held = f.scheduler.hydrogen_sem.acquire().await.unwrap();
    let scheduler = Arc::clone(&f.scheduler);
    let worker = tokio::spawn(async move { scheduler.run_once().await.unwrap() });
    tokio::time::timeout(Duration::from_secs(2), async {
        while f
            .scheduler
            .store
            .lock()
            .unwrap()
            .get_task(&f.id)
            .unwrap()
            .execution_state
            != ExecutionState::Reviewing
        {
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    })
    .await
    .unwrap();
    f.scheduler.cancel_task(&f.id, None).unwrap();
    worker.await.unwrap();
    assert_eq!(f.worker.recorded_requests().len(), 1);
    assert!(f
        .scheduler
        .store
        .lock()
        .unwrap()
        .get_breaker(&f.key)
        .unwrap()
        .is_none());
    assert_eq!(f.event()["outcome"], "canceled");
}

#[tokio::test]
async fn short_deadline_reserves_fallback_even_when_primary_times_out() {
    let f = Fixture::new(&["src/demo.rs"], vec![AttemptOutcome::timed_out(), pass()]);
    f.scheduler.run_once().await.unwrap();
    let requests = f.worker.recorded_requests();
    assert_eq!(requests.len(), 3);
    assert!(requests[1].timeout <= Duration::from_secs(2));
    assert!(requests[2].timeout > Duration::ZERO);
    assert_eq!(f.event()["outcome"], "ready");
    assert_eq!(
        f.scheduler
            .store
            .lock()
            .unwrap()
            .get_breaker(&f.key)
            .unwrap()
            .unwrap()
            .last_failure_class,
        Some(FailureClass::Timeout)
    );
}

#[tokio::test]
async fn independent_review_preflight_stops_unavailable_channel_before_review() {
    let mut f = Fixture::new(&["src/auth/login.rs"], vec![pass()]);
    let checker = Arc::new(MockHealthChecker::default());
    checker.set_status(ChannelHealthStatus {
        worker: Worker::Hydrogen,
        available: false,
        breaker_state: "closed".into(),
        open_until: None,
        consecutive_failures: 0,
        last_failure_class: Some(FailureClass::Disconnected),
        detail: None,
    });
    Arc::get_mut(&mut f.scheduler).unwrap().health_checker = checker;
    f.scheduler.run_once().await.unwrap();
    assert_eq!(f.worker.recorded_requests().len(), 1);
    let event = f.event();
    assert_eq!(event["reason_summary"], "reviewer_preflight_failed");
    assert!(event["timing_ms"]["review_preflight"].is_u64());
    assert_eq!(event["blocked_attempts"], 1);
    assert_eq!(event["attempt_metrics"].as_array().unwrap().len(), 1);
}

#[tokio::test]
async fn budget_rejection_never_dispatches_or_bills_a_worker() {
    use crate::config::{BudgetConfig, BudgetUnit};
    let mut f = Fixture::new(&["src/demo.rs"], vec![pass()]);
    Arc::get_mut(&mut f.scheduler)
        .unwrap()
        .config
        .runtime
        .budget = Some(BudgetConfig {
        unit: BudgetUnit::Usd,
        daily_limit: 5.,
        task_limit: 0.5,
        retry_limit: 0.,
        reserve_per_call: 1.,
        usage_log: None,
    });
    f.scheduler.run_once().await.unwrap();
    assert!(f.worker.recorded_requests().is_empty());
    let event = f.event();
    assert_eq!(event["outcome"], "needs_brain");
    assert_eq!(event["reason_summary"], "task_budget_exceeded");
    assert_eq!(event["blocked_attempts"], 1);
    assert!(event["attempt_metrics"].as_array().unwrap().is_empty());
    assert!(event.get("budget_charges").is_none());
}

#[tokio::test]
async fn sensitive_change_requires_independent_evidence_before_ready() {
    let paths = ["src/a.rs", "src/b.rs", "src/auth/roles.rs"];
    let f = Fixture::new(&paths, vec![AttemptOutcome::timed_out(), pass()]);
    f.scheduler.run_once().await.unwrap();
    assert_eq!(f.worker.recorded_requests().len(), 2);
    assert_ne!(f.event()["outcome"], "ready");
    let f = Fixture::new(&paths, vec![pass()]);
    f.scheduler.run_once().await.unwrap();
    let event = f.event();
    assert_eq!(event["outcome"], "ready");
    assert_eq!(event["review_assurance"], "independent");
    let f = Fixture::new(&paths, vec![pass()]);
    std::fs::write(&f.scheduler.config.runtime.artifact_root, "not a directory").unwrap();
    f.scheduler.run_once().await.unwrap();
    assert_eq!(f.event()["reason_summary"], "review_evidence_missing");
}

#[tokio::test]
async fn payment_breaker_opened_during_wait_prevents_another_hydrogen_call() {
    let f = Fixture::new(&["src/demo.rs"], vec![pass()]);
    let held = f.scheduler.hydrogen_sem.acquire().await.unwrap();
    let scheduler = Arc::clone(&f.scheduler);
    let worker = tokio::spawn(async move { scheduler.run_once().await.unwrap() });
    let db = rusqlite::Connection::open(&f.scheduler.config.runtime.db_path).unwrap();
    tokio::time::timeout(Duration::from_secs(2), async {
        while db
            .query_row(
                "SELECT count(*) FROM attempts WHERE stage='review'",
                [],
                |r| r.get::<_, u64>(0),
            )
            .unwrap()
            == 0
        {
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    })
    .await
    .unwrap();
    tokio::time::sleep(Duration::from_millis(20)).await;
    f.scheduler
        .store
        .lock()
        .unwrap()
        .record_breaker_failure(
            &f.key,
            FailureClass::PaymentRequired402,
            None,
            &f.scheduler.config.breaker,
            Utc::now(),
        )
        .unwrap();
    drop(held);
    worker.await.unwrap();
    let reason: String = db
        .query_row(
            "SELECT reason_code FROM attempts WHERE attempt_no=2",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(reason, "payment_circuit_open");
    assert_eq!(f.event()["blocked_attempts"], 1);
    assert_eq!(f.event()["review_channel"], "sol_fallback");
    assert!(f
        .worker
        .recorded_requests()
        .iter()
        .all(|req| req.worker == Worker::Sol));
}

#[tokio::test]
async fn slow_primary_reviewer_leaves_real_time_for_sol() {
    struct SlowHydrogen(Arc<MockWorkerExecutor>, Mutex<Option<Duration>>);
    impl WorkerExecutor for SlowHydrogen {
        fn execute<'a>(&'a self, req: AttemptRequest) -> BoxFuture<'a, AttemptOutcome> {
            Box::pin(async move {
                if req.worker == Worker::Hydrogen {
                    *self.1.lock().unwrap() = Some(req.timeout);
                    req.cancel.cancelled().await;
                    AttemptOutcome::canceled()
                } else {
                    if req.task.brief.kind == "review" {
                        tokio::time::sleep(Duration::from_millis(50)).await;
                    }
                    self.0.execute(req).await
                }
            })
        }
    }
    let mut f = Fixture::new(&["src/demo.rs"], vec![pass()]);
    let slow = Arc::new(SlowHydrogen(f.worker.clone(), Mutex::new(None)));
    Arc::get_mut(&mut f.scheduler).unwrap().worker_executor = slow.clone();
    f.scheduler.run_once().await.unwrap();
    let e = f.event();
    assert_eq!(e["outcome"], "ready", "{e}");
    assert_eq!(e["review_channel"], "sol_fallback");
    assert_eq!(e["attempt_metrics"][1]["failure_class"], "timeout");
    assert_eq!(e["attempt_metrics"][2]["worker"], "sol");
    // The persisted deadline has second precision. Measure the actual primary
    // allocation, not a fixed fraction of an unrounded three-second deadline.
    let allocated = slow.1.lock().unwrap().unwrap();
    let elapsed = Duration::from_millis(e["attempt_metrics"][1]["duration_ms"].as_u64().unwrap());
    assert!(allocated >= Duration::from_secs(1) && allocated <= Duration::from_secs(2));
    assert!(elapsed + Duration::from_millis(20) >= allocated, "{e}");
    let fallback = f.worker.recorded_requests().pop().unwrap();
    assert_eq!(fallback.task.brief.kind, "review");
    assert!(fallback.timeout >= Duration::from_millis(250));
    assert_eq!(
        e["timing_ms"]["review"].as_u64().unwrap(),
        e["attempt_metrics"][1]["duration_ms"].as_u64().unwrap()
            + e["attempt_metrics"][2]["duration_ms"].as_u64().unwrap()
    );
}

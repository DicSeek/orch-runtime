use std::{collections::BTreeMap, fs};

use chrono::{Duration, Utc};
use tempfile::tempdir;

use super::*;
use crate::{
    config::Config,
    domain::{Access, ExecutionState, FailureClass, TaskBrief, TaskDefaults},
};

fn test_config(root: &std::path::Path) -> Config {
    let toml = format!(
        r#"
schema_version = 1

[runtime]
db_path = "state/orch.sqlite3"
worktree_root = "state/worktrees"
artifact_root = "state/artifacts"

[workers.hydrogen]
gateway_endpoint_env = "ORCH_GEMLATCH_LOCAL_ENDPOINT"

[workers.sol]
model = "gpt-5-codex"
credential_env = "ORCH_SOL_CREDENTIAL"

[repos.orch-pilot]
root = '{}'
target_ref = "refs/heads/orch/integration"
"#,
        root.join("repo").to_string_lossy().replace('\\', "\\\\")
    );
    Config::parse(&toml).unwrap()
}

fn sample_brief(repo_id: &str, objective: &str) -> TaskBrief {
    TaskBrief {
        schema_version: 1,
        repo_id: Some(repo_id.to_owned()),
        repo_path: None,
        kind: "fix".to_owned(),
        access: Access::Write,
        objective: objective.to_owned(),
        context_files: vec!["docs/status.md".to_owned()],
        allowed_globs: vec!["src/**".to_owned()],
        forbidden_paths: vec![".git/**".to_owned()],
        checks: vec!["rust_fmt".to_owned()],
        upstream_artifacts: BTreeMap::new(),
        attempt_timeout_s: None,
        effort: None,
        task_deadline_s: None,
        interaction_policy: None,
        second_review: None,
        auto_merge: None,
        request_id: Some("req_1".to_owned()),
    }
}

#[test]
fn repeated_cleanup_preserves_timestamps_until_something_changes() {
    let dir = tempdir().unwrap();
    let mut store = Store::open(dir.path().join("orch.sqlite3")).unwrap();
    store.sync_repos(&test_config(dir.path())).unwrap();
    let old = "2020-01-01T00:00:00Z";
    store.conn.execute(
        "INSERT INTO tasks (id, repo_id, brief_json, base_oid, execution_state, finalize_state,
                            cleanup_state, reason_code, created_at, updated_at)
         VALUES ('cleanup', 'orch-pilot', ?1, 'base', 'ready', 'merged', 'cleanup_pending', 'merged', ?2, ?2)",
        params![serde_json::to_string(&sample_brief("orch-pilot", "cleanup")).unwrap(), old],
    ).unwrap();
    store
        .register_worktree("cleanup", "orch-pilot", "branch", dir.path(), "base")
        .unwrap();
    store
        .conn
        .execute(
            "UPDATE worktrees SET cleanup_state='cleanup_pending', updated_at=?1",
            [old],
        )
        .unwrap();
    let times = |s: &Store| -> (String, String, bool) {
        s.conn
            .query_row(
                "SELECT t.updated_at, w.updated_at, w.write_locked FROM tasks t
                          JOIN worktrees w ON w.task_id = t.id WHERE t.id = 'cleanup'",
                [],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .unwrap()
    };
    for head in [None, Some("base")] {
        store
            .update_worktree_cleanup("cleanup", CleanupState::CleanupPending, head)
            .unwrap();
        store
            .record_task_cleanup("cleanup", CleanupState::CleanupPending)
            .unwrap();
        assert_eq!(times(&store), (old.to_owned(), old.to_owned(), true));
    }
    store
        .update_worktree_cleanup("cleanup", CleanupState::CleanupPending, Some("new"))
        .unwrap();
    assert_ne!(times(&store).1, old);
    store
        .update_worktree_cleanup("cleanup", CleanupState::Removed, None)
        .unwrap();
    store
        .record_task_cleanup("cleanup", CleanupState::Removed)
        .unwrap();
    let (task_time, _, locked) = times(&store);
    assert_ne!(task_time, old);
    assert!(!locked);
    let wt = store.get_task_worktree("cleanup").unwrap().unwrap();
    assert_eq!(wt.head_oid.as_deref(), Some("new"));
    assert_eq!(wt.cleanup_state, CleanupState::Removed);
}

#[test]
fn idempotent_enqueue_replays_same_payload_and_rejects_conflict() {
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("orch.sqlite3");
    let mut store = Store::open(&db_path).unwrap();
    let cfg = test_config(dir.path());
    store.sync_repos(&cfg).unwrap();

    let brief = sample_brief("orch-pilot", "fix status sort");
    let first = store
        .enqueue_task_idempotent(
            "dispatch",
            "req_abc",
            &brief,
            "deadbeef",
            TaskDefaults::default(),
        )
        .unwrap();
    assert!(!first.replayed);

    let replay = store
        .enqueue_task_idempotent(
            "dispatch",
            "req_abc",
            &brief,
            "deadbeef",
            TaskDefaults::default(),
        )
        .unwrap();
    assert!(replay.replayed);
    assert_eq!(first.receipt.id, replay.receipt.id);

    let different_brief = sample_brief("orch-pilot", "different objective");
    let err = store
        .enqueue_task_idempotent(
            "dispatch",
            "req_abc",
            &different_brief,
            "deadbeef",
            TaskDefaults::default(),
        )
        .unwrap_err();
    assert!(matches!(err, StoreError::IdempotencyConflict { .. }));
}

#[test]
fn ambiguous_legacy_submissions_conflict_in_the_canonical_namespace() {
    let dir = tempdir().unwrap();
    let mut store = Store::open(dir.path().join("orch.sqlite3")).unwrap();
    store.sync_repos(&test_config(dir.path())).unwrap();
    let mut brief = sample_brief("orch-pilot", "same legacy payload");
    brief.request_id = None;
    let id = Uuid::new_v4().to_string();
    let mut enqueue =
        |tool| store.enqueue_task_idempotent(tool, &id, &brief, "base", TaskDefaults::default());
    let cli = enqueue("run").unwrap();
    let mcp = enqueue("dispatch").unwrap();
    assert_ne!(cli.receipt.id, mcp.receipt.id);
    assert!(matches!(
        enqueue(crate::submission::SUBMIT_TASK),
        Err(StoreError::IdempotencyConflict { .. })
    ));
}

#[test]
fn cas_transition_rejects_stale_revision() {
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("orch.sqlite3");
    let mut store = Store::open(&db_path).unwrap();
    let cfg = test_config(dir.path());
    store.sync_repos(&cfg).unwrap();

    let brief = sample_brief("orch-pilot", "fix status sort");
    let enqueued = store
        .enqueue_task_idempotent(
            "dispatch",
            "req_cas",
            &brief,
            "deadbeef",
            TaskDefaults::default(),
        )
        .unwrap();

    let running = store
        .transition_execution_state(
            &enqueued.receipt.id,
            0,
            ExecutionState::Running,
            "dispatched_to_sol",
            None,
            None,
        )
        .unwrap();
    assert_eq!(running.revision, 1);

    let err = store
        .transition_execution_state(
            &enqueued.receipt.id,
            0,
            ExecutionState::Canceled,
            "user_cancel",
            None,
            None,
        )
        .unwrap_err();
    assert!(matches!(
        err,
        StoreError::CasConflict {
            expected_revision: 0,
            ..
        }
    ));

    let reason = "worker detail: ".repeat(20);
    let terminal = store
        .transition_execution_state(
            &running.id,
            running.revision,
            ExecutionState::NeedsBrain,
            &reason,
            None,
            None,
        )
        .unwrap();
    assert_eq!(terminal.reason_code, "other");
    let log = fs::read_to_string(db_path.with_file_name("events.jsonl")).unwrap();
    let event: serde_json::Value = serde_json::from_str(&log).unwrap();
    assert_eq!(event["reason_code"], "other");
    assert_eq!(event["reason_summary"], "unclassified_failure");
}

#[test]
fn readonly_open_does_not_write_or_create_file() {
    let dir = tempdir().unwrap();
    let missing_db = dir.path().join("missing.sqlite3");
    assert!(Store::open_readonly(&missing_db).is_err());
    assert!(!missing_db.exists());

    let db_path = dir.path().join("orch.sqlite3");
    let mut rw = Store::open(&db_path).unwrap();
    let cfg = test_config(dir.path());
    rw.sync_repos(&cfg).unwrap();
    let enqueued = rw
        .enqueue_task_idempotent(
            "dispatch",
            "req_ro",
            &sample_brief("orch-pilot", "readonly test"),
            "deadbeef",
            TaskDefaults::default(),
        )
        .unwrap();
    drop(rw);
    let before_bytes = fs::read(&db_path).unwrap();

    let mut ro = Store::open_readonly(&db_path).unwrap();
    assert!(ro.is_readonly());
    let snap = ro.get_task(&enqueued.receipt.id).unwrap();
    assert_eq!(snap.execution_state, ExecutionState::Queued);

    let write_err = ro
        .transition_execution_state(
            &enqueued.receipt.id,
            0,
            ExecutionState::Running,
            "should_fail",
            None,
            None,
        )
        .unwrap_err();
    assert!(matches!(write_err, StoreError::ReadOnly));
    let after_bytes = fs::read(&db_path).unwrap();
    assert_eq!(before_bytes, after_bytes);
}

#[test]
fn decision_token_rejects_any_tampered_binding_field() {
    let binding = DecisionBinding {
        task_id: "t_01".to_owned(),
        revision: 3,
        candidate_oid: "abc123".to_owned(),
        target_ref: "refs/heads/orch/integration".to_owned(),
        target_oid: "def456".to_owned(),
    };
    let token = issue_decision_token(&binding);
    assert!(verify_decision_token(&token, &binding));

    let mut tampered = binding.clone();
    tampered.task_id = "t_02".to_owned();
    assert!(!verify_decision_token(&token, &tampered));

    let mut tampered = binding.clone();
    tampered.revision = 4;
    assert!(!verify_decision_token(&token, &tampered));

    let mut tampered = binding.clone();
    tampered.candidate_oid = "abc124".to_owned();
    assert!(!verify_decision_token(&token, &tampered));

    let mut tampered = binding.clone();
    tampered.target_ref = "refs/heads/main".to_owned();
    assert!(!verify_decision_token(&token, &tampered));

    let mut tampered = binding;
    tampered.target_oid = "def457".to_owned();
    assert!(!verify_decision_token(&token, &tampered));
}

#[test]
fn recover_on_startup_handles_expired_interrupted_and_queued_tasks() {
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("orch.sqlite3");
    let mut store = Store::open(&db_path).unwrap();
    let cfg = test_config(dir.path());
    store.sync_repos(&cfg).unwrap();

    let short_brief = TaskBrief {
        attempt_timeout_s: Some(10),
        task_deadline_s: Some(10),
        ..sample_brief("orch-pilot", "expired task")
    };
    let expired = store
        .enqueue_task_idempotent(
            "dispatch",
            "req_exp",
            &short_brief,
            "base1",
            TaskDefaults::default(),
        )
        .unwrap();

    let running_task = store
        .enqueue_task_idempotent(
            "dispatch",
            "req_run",
            &sample_brief("orch-pilot", "running task"),
            "base2",
            TaskDefaults::default(),
        )
        .unwrap();
    store
        .transition_execution_state(
            &running_task.receipt.id,
            0,
            ExecutionState::Running,
            "started",
            None,
            None,
        )
        .unwrap();
    store
        .record_active_attempt(
            &running_task.receipt.id,
            1,
            "running",
            "sol",
            Utc::now() + Duration::minutes(10),
        )
        .unwrap();

    let queued_task = store
        .enqueue_task_idempotent(
            "dispatch",
            "req_q",
            &sample_brief("orch-pilot", "queued task"),
            "base3",
            TaskDefaults::default(),
        )
        .unwrap();

    let canceled_id = store
        .enqueue_task_idempotent(
            "dispatch",
            "req_cancel",
            &sample_brief("orch-pilot", "canceled during execution"),
            "base4",
            TaskDefaults::default(),
        )
        .unwrap()
        .receipt
        .id;
    let canceled_rev = store
        .transition_execution_state(
            &canceled_id,
            0,
            ExecutionState::Running,
            "started",
            None,
            None,
        )
        .unwrap()
        .revision;
    let canceled_attempt = store
        .record_active_attempt(
            &canceled_id,
            1,
            "execute",
            "sol",
            Utc::now() + Duration::minutes(10),
        )
        .unwrap();
    store
        .transition_execution_state(
            &canceled_id,
            canceled_rev,
            ExecutionState::Canceled,
            "user_canceled",
            None,
            None,
        )
        .unwrap();
    assert!(!db_path.with_file_name("events.jsonl").exists());
    assert!(matches!(
        store.record_active_attempt(&canceled_id, 2, "execute", "sol", Utc::now()),
        Err(StoreError::InvalidTransition {
            from: ExecutionState::Canceled,
            ..
        })
    ));

    drop(store);
    let mut store = Store::open(&db_path).unwrap();
    let recovery = store
        .recover_on_startup(Utc::now() + Duration::seconds(20))
        .unwrap();
    assert_eq!(recovery.timed_out_tasks, 1);
    assert_eq!(recovery.interrupted_tasks, 1);
    assert_eq!(recovery.interrupted_attempts, 2);
    assert_eq!(recovery.retained_queued_tasks, 1);

    assert_eq!(
        store.get_task(&expired.receipt.id).unwrap().execution_state,
        ExecutionState::TimedOut
    );
    let interrupted_snap = store.get_task(&running_task.receipt.id).unwrap();
    assert_eq!(
        interrupted_snap.execution_state,
        ExecutionState::InfraExhausted
    );
    assert_eq!(interrupted_snap.reason_code, "runtime_interrupted");
    let status: String = store
        .conn
        .query_row(
            "SELECT status FROM attempts WHERE id = ?1",
            [&canceled_attempt],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(status, "interrupted");
    let log = fs::read_to_string(db_path.with_file_name("events.jsonl")).unwrap();
    let events: Vec<serde_json::Value> = log
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    let canceled_events: Vec<_> = events
        .iter()
        .filter(|event| event["task_id"] == canceled_id)
        .collect();
    assert_eq!(canceled_events.len(), 1);
    assert_eq!(canceled_events[0]["outcome"], "canceled");
    assert_eq!(canceled_events[0]["reason_code"], "user_canceled");
    assert!(canceled_events[0].get("reason_summary").is_none());
    assert_eq!(
        store
            .get_task(&queued_task.receipt.id)
            .unwrap()
            .execution_state,
        ExecutionState::Queued
    );
}

fn running_execute_attempt(
    store: &mut Store,
    request_id: &str,
    finished_at: DateTime<Utc>,
) -> (TaskSnapshot, String, NewLedgerEntry) {
    let task_id = store
        .enqueue_task_idempotent(
            "dispatch",
            request_id,
            &sample_brief("orch-pilot", "validate worker changes"),
            "base",
            TaskDefaults::default(),
        )
        .unwrap()
        .receipt
        .id;
    let running = store
        .transition_execution_state(
            &task_id,
            0,
            ExecutionState::Running,
            "worker_started",
            None,
            None,
        )
        .unwrap();
    let attempt_id = store
        .record_active_attempt(
            &task_id,
            1,
            "execute",
            "sol",
            finished_at + Duration::minutes(1),
        )
        .unwrap();
    let ledger = NewLedgerEntry {
        object_type: "task".to_owned(),
        object_id: task_id,
        repo_id: "orch-pilot".to_owned(),
        occurred_at: finished_at,
        channel: "sol".to_owned(),
        stage: "execute".to_owned(),
        outcome: "success".to_owned(),
        failure_class: None,
        duration_ms: 31,
        input_tokens: Some(19),
        cached_input_tokens: None,
        output_tokens: Some(7),
        reasoning_tokens: None,
        cost_usd: None,
    };
    (running, attempt_id, ledger)
}

#[test]
fn worker_completion_rolls_back_if_the_validation_hold_fails() {
    let dir = tempdir().unwrap();
    let mut store = Store::open(dir.path().join("orch.sqlite3")).unwrap();
    store.sync_repos(&test_config(dir.path())).unwrap();
    let (running, attempt_id, ledger) = running_execute_attempt(&mut store, "rollback", Utc::now());
    store
        .conn
        .execute_batch(
            "CREATE TRIGGER reject_validation_start BEFORE UPDATE OF validation_active ON tasks
         WHEN NEW.validation_active = 1
         BEGIN SELECT RAISE(ABORT, 'test validation start failure'); END;",
        )
        .unwrap();
    let result = store.finish_execute_attempt_and_start_validation(
        &attempt_id,
        running.revision,
        "candidate",
        "session",
        &ledger,
    );
    assert!(matches!(result, Err(StoreError::Sqlite(_))));
    assert_eq!(store.get_task(&running.id).unwrap(), running);
    let entries: u64 = store
        .conn
        .query_row(
            "SELECT COUNT(*) FROM ledger_entries WHERE object_id = ?1",
            [&running.id],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(entries, 0);

    store
        .conn
        .execute_batch("DROP TRIGGER reject_validation_start")
        .unwrap();
    store
        .transition_execution_state(
            &running.id,
            running.revision,
            ExecutionState::Canceled,
            "user_canceled",
            None,
            None,
        )
        .unwrap();
    let log_path = dir.path().join("events.jsonl");
    assert!(
        !log_path.exists(),
        "the attempt remains active after rollback"
    );
    assert!(store
        .finish_execute_attempt_and_start_validation(
            &attempt_id,
            running.revision,
            "candidate",
            "session",
            &ledger,
        )
        .unwrap()
        .is_none());
    let event: serde_json::Value =
        serde_json::from_str(&fs::read_to_string(log_path).unwrap()).unwrap();
    assert_eq!(event["task_id"], running.id);
    assert_eq!(event["outcome"], "canceled");
    assert_eq!(event["duration_ms"], 31);
    assert_eq!(event["usage"]["input_tokens"], 19);
}

#[test]
fn startup_recovery_exports_orphaned_validation_duration_once() {
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("orch.sqlite3");
    let log_path = dir.path().join("events.jsonl");
    let mut store = Store::open(&db_path).unwrap();
    store.sync_repos(&test_config(dir.path())).unwrap();
    let validation_started =
        parse_utc(&format_utc(Utc::now()), "test time").unwrap() - Duration::seconds(10);
    let (running, attempt, ledger) =
        running_execute_attempt(&mut store, "active_validator", validation_started);
    store
        .finish_execute_attempt_and_start_validation(
            &attempt,
            running.revision,
            "candidate",
            "session",
            &ledger,
        )
        .unwrap()
        .unwrap();
    let (canceled, attempt, ledger) =
        running_execute_attempt(&mut store, "terminal_validator", validation_started);
    let verifying = store
        .finish_execute_attempt_and_start_validation(
            &attempt,
            canceled.revision,
            "candidate",
            "session",
            &ledger,
        )
        .unwrap()
        .unwrap();
    store
        .transition_execution_state(
            &canceled.id,
            verifying.revision,
            ExecutionState::Canceled,
            "user_canceled",
            None,
            None,
        )
        .unwrap();
    assert!(!log_path.exists());
    drop(store);

    let mut store = Store::open(&db_path).unwrap();
    let recovery_now = validation_started + Duration::milliseconds(12_500);
    let report = store.recover_on_startup(recovery_now).unwrap();
    assert_eq!(report.interrupted_tasks, 1);
    assert_eq!(report.interrupted_attempts, 0);
    store.recover_on_startup(recovery_now).unwrap();
    let active: u64 = store.conn.query_row(
        "SELECT COUNT(*) FROM tasks WHERE validation_active != 0 OR validation_started_at IS NOT NULL",
        [],
        |row| row.get(0),
    ).unwrap();
    assert_eq!(active, 0);
    let report = store
        .ledger_report(validation_started, recovery_now)
        .unwrap();
    let validator = &report.by_channel["validator"];
    assert_eq!(validator.total, 2);
    assert_eq!(validator.total_duration_ms, 0);
    assert_eq!(validator.avg_duration_ms, None);
    assert_eq!(report.stage_duration_ms["recovery_gap"], 25_000);
    assert_eq!(validator.failure_classes["runtime_interrupted"], 2);
    assert_eq!(validator.usage_known_count, 0);

    let log = fs::read_to_string(log_path).unwrap();
    let events: Vec<serde_json::Value> = log
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert_eq!(events.len(), 2);
    for (task_id, outcome) in [(&running.id, "infra_exhausted"), (&canceled.id, "canceled")] {
        let event = events
            .iter()
            .find(|event| event["task_id"].as_str() == Some(task_id))
            .unwrap();
        assert_eq!(event["outcome"], outcome);
        assert_eq!(event["duration_ms"], 31);
        assert_eq!(event["timing_ms"]["recovery_gap"], 12_500);
        assert_eq!(event["timing_ms"]["execute"], 31);
        assert_eq!(event["timing_ms"]["verify"], 0);
        assert_eq!(event["checks"], serde_json::json!({}));
        assert_eq!(
            event["usage"],
            serde_json::json!({
                "input_tokens": 19, "cached_input_tokens": null,
                "output_tokens": 7, "reasoning_tokens": null
            })
        );
    }
}

#[test]
fn phase1_registration_must_match_before_first_owner_is_persisted() {
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("phase1.sqlite3");
    let config = test_config(dir.path());
    let repo = &config.repos["orch-pilot"];
    let now = format_utc(Utc::now());
    let conn = Connection::open(&db_path).unwrap();
    for (version, sql) in [
        (1, MIGRATION_0001),
        (2, MIGRATION_0002),
        (3, MIGRATION_0003),
        (4, MIGRATION_0004),
        (5, MIGRATION_0005),
    ] {
        conn.execute_batch(sql).unwrap();
        conn.execute(
            "INSERT INTO schema_migrations VALUES (?1, 'fixture_phase1', ?2)",
            params![version, now],
        )
        .unwrap();
    }
    conn.execute(
        "INSERT INTO repos VALUES ('orch-pilot', ?1, ?2, ?3, ?4, ?5)",
        params![
            repo.root.to_string_lossy(),
            repo.target_ref,
            repo.policy_version,
            serde_json::to_string(repo).unwrap(),
            now
        ],
    )
    .unwrap();
    drop(conn);

    let mut store = Store::open(&db_path).unwrap();
    let owner = ConfigurationOwner {
        source: "fixture/orch.toml".to_owned(),
        fingerprint: "fixture".to_owned(),
    };
    let mut incompatible = config.clone();
    let mut invalid_root = repo.clone();
    invalid_root.root = dir.path().join("other");
    let mut invalid_target = repo.clone();
    invalid_target.target_ref = "refs/heads/elsewhere".to_owned();
    let mut invalid_policy = repo.clone();
    invalid_policy.forbidden_paths.push("secrets/**".to_owned());
    for invalid in [invalid_root, invalid_target, invalid_policy] {
        incompatible.repos.insert("orch-pilot".to_owned(), invalid);
        assert!(matches!(
            store.sync_repos_with_identities(&incompatible, &BTreeMap::new(), Some(&owner)),
            Err(StoreError::ConfigurationMismatch(_))
        ));
        assert_eq!(store.resolve_repo_config("orch-pilot").unwrap(), *repo);
        assert!(store.get_heartbeat().unwrap().is_none());
    }
    assert_eq!(store.validate_configuration(&config, &owner).unwrap(), None);
    store
        .sync_repos_with_identities(&config, &BTreeMap::new(), Some(&owner))
        .unwrap();
    assert_eq!(
        store.validate_configuration(&config, &owner).unwrap(),
        Some(true)
    );
}

#[test]
fn v8_migration_backfills_failure_summaries() {
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("orch.sqlite3");
    let conn = Connection::open(&db_path).unwrap();
    conn.execute_batch(
        &[
            MIGRATION_0001,
            "PRAGMA foreign_keys = OFF;",
            MIGRATION_0002,
            MIGRATION_0003,
            MIGRATION_0004,
            MIGRATION_0005,
            MIGRATION_0006,
            MIGRATION_0007,
            include_str!("../../migrations/0008_review_queries.sql"),
        ]
        .join("\n"),
    )
    .unwrap();
    conn.execute_batch(
        "INSERT INTO schema_migrations VALUES (1, 'v1', ''), (2, 'v2', ''), (3, 'v3', ''),
         (4, 'v4', ''), (5, 'v5', ''), (6, 'v6', ''), (7, 'v7', ''), (8, 'v8', '');
         INSERT INTO repos (id, root, target_ref, policy_version, config_json, updated_at)
         VALUES ('repo', 'repo', 'refs/heads/main', 1, '{}', '');
         INSERT INTO graphs (id, repo_id, result_node_ids_json, execution_state, finalize_state, reason_code, created_at, updated_at)
         VALUES ('g_old', 'repo', '[]', 'infra_exhausted', 'pending', 'node_infra_exhausted', '', '');
         INSERT INTO tasks (id, repo_id, graph_id, brief_json, base_oid, execution_state, finalize_state, reason_code, created_at, updated_at)
         VALUES ('t_old', 'repo', 'g_old', '{}', 'base', 'infra_exhausted', 'pending', 'wall_timeout', '', '');",
    ).unwrap();
    drop(conn);

    let readonly = Store::open_readonly(&db_path).unwrap();
    assert!(readonly.get_task_reason_summary("t_old").unwrap().is_none());
    drop(readonly);

    let store = Store::open(&db_path).unwrap();
    let version: u32 = store
        .conn
        .query_row("SELECT MAX(version) FROM schema_migrations", [], |r| {
            r.get(0)
        })
        .unwrap();
    assert_eq!(version, 11);
    assert_eq!(store.get_task("t_old").unwrap().reason_code, "timeout");
    assert_eq!(
        store.get_task_reason_summary("t_old").unwrap().as_deref(),
        Some("wall_timeout")
    );
    assert_eq!(
        store.get_graph_reason_summary("g_old").unwrap().as_deref(),
        Some("node_infra_exhausted")
    );
    let graph_reason: String = store
        .conn
        .query_row(
            "SELECT reason_code FROM graphs WHERE id = 'g_old'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(graph_reason, "worker_crash");
}

#[test]
fn v10_migration_adds_second_review_channel() {
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("v10.sqlite3");
    let conn = Connection::open(&db_path).unwrap();
    for (index, sql) in [
        MIGRATION_0001,
        MIGRATION_0002,
        MIGRATION_0003,
        MIGRATION_0004,
        MIGRATION_0005,
        MIGRATION_0006,
        MIGRATION_0007,
        include_str!("../../migrations/0008_review_queries.sql"),
        include_str!("../../migrations/0009_failure_taxonomy.sql"),
        MIGRATION_0010,
    ]
    .into_iter()
    .enumerate()
    {
        conn.execute_batch("PRAGMA foreign_keys = OFF;").unwrap();
        conn.execute_batch(sql).unwrap();
        conn.execute(
            "INSERT INTO schema_migrations VALUES (?1, 'fixture', '')",
            params![index + 1],
        )
        .unwrap();
    }
    drop(conn);

    let store = Store::open(&db_path).unwrap();
    let version: i64 = store
        .conn
        .query_row("SELECT MAX(version) FROM schema_migrations", [], |r| {
            r.get(0)
        })
        .unwrap();
    let has_column: bool = store
        .conn
        .query_row(
            "SELECT EXISTS (SELECT 1 FROM pragma_table_info('review_runs') WHERE name = 'review_channel')",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(version, 11);
    assert!(has_column);
    check_schema_version(&store.conn).unwrap();
}

#[tokio::test]
async fn review_channel_reaches_receipt_terminal_event_and_ledger() {
    let dir = tempdir().unwrap();
    let mut store = Store::open(dir.path().join("orch.sqlite3")).unwrap();
    let cfg = test_config(dir.path());
    store.sync_repos(&cfg).unwrap();

    let cases = [
        ("rev-hydro", Worker::Hydrogen, Some("hydrogen")),
        ("rev-fallback", Worker::Sol, Some("sol_fallback")),
        ("rev-sol", Worker::Sol, Some("sol")),
        ("rev-none", Worker::Hydrogen, None),
    ];
    let mut last_id = String::new();
    for (req_id, reviewer, channel) in cases {
        let mut brief = sample_brief("orch-pilot", "review channel");
        brief.access = crate::domain::Access::Write;
        let id = store
            .enqueue_task_idempotent("dispatch", req_id, &brief, "base", TaskDefaults::default())
            .unwrap()
            .receipt
            .id;
        last_id = id.clone();
        store
            .record_review_run_with_channel(
                &id,
                "cand_01",
                "base",
                reviewer,
                "pass",
                Utc::now(),
                None,
                channel,
            )
            .unwrap();
        assert_eq!(
            store
                .get_latest_review_run(&id)
                .unwrap()
                .and_then(|r| r.review_channel),
            channel.map(str::to_owned)
        );
        store
            .transition_execution_state(
                &id,
                0,
                ExecutionState::Canceled,
                "user_canceled",
                None,
                None,
            )
            .unwrap();

        let locked = std::sync::Mutex::new(store);
        let receipt = crate::receipt::collect(&locked, &id, None, false)
            .await
            .unwrap();
        let receipt_json: serde_json::Value = serde_json::from_str(&receipt.json).unwrap();
        match channel {
            Some(ch) => assert_eq!(receipt_json["second_review"]["review_channel"], ch),
            None => assert!(receipt_json["second_review"]
                .get("review_channel")
                .is_none()),
        }
        store = locked.into_inner().unwrap();
    }

    let log = fs::read_to_string(dir.path().join("events.jsonl")).unwrap();
    assert_eq!(log.lines().count(), cases.len());
    for (line, (_, _, channel)) in log.lines().zip(cases) {
        let event: serde_json::Value = serde_json::from_str(line).unwrap();
        match channel {
            Some(ch) => assert_eq!(event["review_channel"], ch),
            None => assert!(event.get("review_channel").is_none()),
        }
    }

    let report = store
        .ledger_report_filtered(
            Utc::now() - chrono::Duration::hours(1),
            Utc::now() + chrono::Duration::hours(1),
            Some("orch-pilot"),
            None,
            None,
            50,
        )
        .unwrap();
    assert_eq!(report.second_review_stats.total_reviews, 4);
    assert_eq!(
        report.second_review_stats.by_channel,
        BTreeMap::from([
            ("hydrogen".to_owned(), 1),
            ("sol".to_owned(), 1),
            ("sol_fallback".to_owned(), 1),
        ])
    );

    let mut oversized: Receipt = serde_json::from_str(
        &crate::receipt::collect(&std::sync::Mutex::new(store), &last_id, None, false)
            .await
            .unwrap()
            .json,
    )
    .unwrap();
    if let Some(ref mut sr) = oversized.second_review {
        sr.review_channel = Some("x".repeat(crate::domain::RECEIPT_MAX_BYTES));
    }
    let bounded = oversized
        .to_bounded_json(crate::domain::RECEIPT_MAX_BYTES - 1)
        .unwrap();
    assert!(!bounded.contains("\"review_channel\""));
}

#[test]
fn v9_migration_adds_effort_source() {
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("v9.sqlite3");
    let conn = Connection::open(&db_path).unwrap();
    for (index, sql) in [
        MIGRATION_0001,
        MIGRATION_0002,
        MIGRATION_0003,
        MIGRATION_0004,
        MIGRATION_0005,
        MIGRATION_0006,
        MIGRATION_0007,
        include_str!("../../migrations/0008_review_queries.sql"),
        include_str!("../../migrations/0009_failure_taxonomy.sql"),
    ]
    .into_iter()
    .enumerate()
    {
        conn.execute_batch("PRAGMA foreign_keys = OFF;").unwrap();
        conn.execute_batch(sql).unwrap();
        conn.execute(
            "INSERT INTO schema_migrations VALUES (?1, 'fixture', '')",
            params![index + 1],
        )
        .unwrap();
    }
    drop(conn);

    let store = Store::open(&db_path).unwrap();
    let version: i64 = store
        .conn
        .query_row("SELECT MAX(version) FROM schema_migrations", [], |r| {
            r.get(0)
        })
        .unwrap();
    let has_column: bool = store.conn.query_row(
        "SELECT EXISTS (SELECT 1 FROM pragma_table_info('attempts') WHERE name = 'effort_source')",
        [], |r| r.get(0),
    ).unwrap();
    assert_eq!(version, 11);
    assert!(has_column);
}

#[tokio::test]
async fn api_signal_reaches_terminal_events_and_receipts() {
    let dir = tempdir().unwrap();
    let mut store = Store::open(dir.path().join("orch.sqlite3")).unwrap();
    let cfg = test_config(dir.path());
    store.sync_repos(&cfg).unwrap();

    let mut cases = Vec::new();
    for (req_id, signal) in [
        ("sig-changed", Some("public_api_changed")),
        ("sig-clear", Some("clear")),
        ("sig-absent", None),
    ] {
        let mut brief = sample_brief("orch-pilot", "api signal");
        brief.access = crate::domain::Access::Write;
        let id = store
            .enqueue_task_idempotent("dispatch", req_id, &brief, "base", TaskDefaults::default())
            .unwrap()
            .receipt
            .id;
        if let Some(sig) = signal {
            store.set_api_signal(&id, sig).unwrap();
        }
        store
            .transition_execution_state(
                &id,
                0,
                ExecutionState::Canceled,
                "user_canceled",
                None,
                None,
            )
            .unwrap();
        let locked = std::sync::Mutex::new(store);
        let receipt = crate::receipt::collect(&locked, &id, None, false)
            .await
            .unwrap();
        let receipt_json: serde_json::Value = serde_json::from_str(&receipt.json).unwrap();
        match signal {
            Some(sig) => assert_eq!(receipt_json["api_signal"], sig),
            None => assert!(receipt_json.get("api_signal").is_none()),
        }
        store = locked.into_inner().unwrap();
        cases.push(signal);
    }

    let log = fs::read_to_string(dir.path().join("events.jsonl")).unwrap();
    assert_eq!(log.lines().count(), 3);
    for (line, signal) in log.lines().zip(cases) {
        let event: serde_json::Value = serde_json::from_str(line).unwrap();
        match signal {
            Some(sig) => assert_eq!(event["api_signal"], sig),
            None => assert!(event.get("api_signal").is_none()),
        }
    }
}

#[tokio::test]
async fn effort_sources_reach_terminal_events_and_receipts() {
    let dir = tempdir().unwrap();
    let mut store = Store::open(dir.path().join("orch.sqlite3")).unwrap();
    let mut cfg = test_config(dir.path());
    cfg.workers
        .sol
        .effort_by_kind
        .insert("fix".into(), "high".into());
    store.sync_repos(&cfg).unwrap();
    for source in ["brief", "kind", "default"] {
        let mut brief = sample_brief("orch-pilot", "effort source");
        brief.effort = (source == "brief").then_some(crate::domain::Effort::Xhigh);
        if source == "default" {
            brief.kind = "review".into();
        }
        let id = store
            .enqueue_task_idempotent("dispatch", source, &brief, "base", TaskDefaults::default())
            .unwrap()
            .receipt
            .id;
        let (effort, resolved_source) = cfg.workers.sol.resolve_effort(brief.effort, brief.kind);
        let source_token = serde_json::to_value(resolved_source).unwrap();
        let attempt = store
            .record_worker_attempt(
                &id,
                1,
                "execute",
                "sol",
                Some((effort, source_token.as_str().unwrap())),
                Utc::now(),
            )
            .unwrap()
            .unwrap();
        store
            .finish_attempt(&attempt, "success", None, None, None)
            .unwrap();
        store
            .transition_execution_state(
                &id,
                0,
                ExecutionState::Canceled,
                "user_canceled",
                None,
                None,
            )
            .unwrap();
        let locked = std::sync::Mutex::new(store);
        let receipt = crate::receipt::collect(&locked, &id, None, false)
            .await
            .unwrap();
        assert!(receipt.json.len() < RECEIPT_MAX_BYTES);
        let receipt: serde_json::Value = serde_json::from_str(&receipt.json).unwrap();
        assert_eq!(receipt["effort_source"], source);
        store = locked.into_inner().unwrap();
    }
    let log = fs::read_to_string(dir.path().join("events.jsonl")).unwrap();
    for (line, source) in log.lines().zip(["brief", "kind", "default"]) {
        let event: serde_json::Value = serde_json::from_str(line).unwrap();
        assert_eq!(event["effort_source"], source);
    }
    assert_eq!(log.lines().count(), 3);
}

#[test]
fn phase1_migration_preserves_existing_usage_and_reconciles_terminal_events() {
    use std::io::Write;

    let dir = tempdir().unwrap();
    let db_path = dir.path().join("orch.sqlite3");
    let events_path = dir.path().join("events.jsonl");
    let now = Utc::now();
    let now_str = format_utc(now);
    let brief = sample_brief("orch-pilot", "private objective for migration fixture");

    let conn = Connection::open(&db_path).unwrap();
    conn.execute_batch(MIGRATION_0001).unwrap();
    conn.execute_batch("PRAGMA foreign_keys = OFF;").unwrap();
    conn.execute_batch(MIGRATION_0002).unwrap();
    conn.execute_batch(MIGRATION_0003).unwrap();
    conn.execute(
        "INSERT INTO schema_migrations VALUES
         (1, '0001_init', ?1), (2, '0002_m2_dag', ?1), (3, '0003_m2_breaker', ?1)",
        params![now_str],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO repos VALUES ('orch-pilot', 'repo', 'refs/heads/orch/integration', 1, '{}', ?1)",
        params![now_str],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO tasks (
             id, repo_id, brief_json, base_oid, execution_state, finalize_state, reason_code, created_at, updated_at
         ) VALUES ('t_legacy', 'orch-pilot', ?1, 'base', 'ready', 'pending', 'checks_passed', ?2, ?2)",
        params![serde_json::to_string(&brief).unwrap(), now_str],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO ledger_entries (
             object_type, object_id, repo_id, occurred_at, channel, stage, outcome,
             duration_ms, input_tokens, output_tokens
         ) VALUES ('task', 't_legacy', 'orch-pilot', ?1, 'sol', 'execute', 'success', 15, 11, 7)",
        params![now_str],
    )
    .unwrap();
    drop(conn);

    let mut store = Store::open(&db_path).unwrap();
    let legacy = store.get_task_record("t_legacy").unwrap();
    assert_eq!(legacy.brief.effort, None);
    let report = store
        .ledger_report(now - Duration::minutes(1), now + Duration::minutes(1))
        .unwrap();
    assert_eq!(report.by_channel["sol"].total_input_tokens, Some(11));
    assert_eq!(report.by_channel["sol"].total_cached_input_tokens, None);
    assert_eq!(report.by_channel["sol"].total_reasoning_tokens, None);
    assert_eq!(
        report.usage_coverage.complete_token_coverage_ratio,
        Some(0.0)
    );

    store.recover_on_startup(now).unwrap();
    let legacy_log = fs::read_to_string(&events_path).unwrap();
    let event: serde_json::Value = serde_json::from_str(&legacy_log).unwrap();
    assert_eq!(event["duration_ms"], 15);
    assert_eq!(
        event["usage"],
        serde_json::json!({
            "input_tokens": 11, "cached_input_tokens": null,
            "output_tokens": 7, "reasoning_tokens": null
        })
    );
    let next = store
        .enqueue_task_idempotent(
            "dispatch",
            "new_task",
            &brief,
            "base",
            TaskDefaults::default(),
        )
        .unwrap()
        .receipt
        .id;

    // Simulate a crash after the first line was flushed and partway through the next append.
    store
        .conn
        .execute_batch("UPDATE terminal_task_events SET exported = 0")
        .unwrap();
    store
        .conn
        .execute(
            "UPDATE tasks SET execution_state = 'canceled' WHERE id = ?1",
            params![next],
        )
        .unwrap();
    drop(store);
    fs::OpenOptions::new()
        .append(true)
        .open(&events_path)
        .unwrap()
        .write_all(b"{\"task_id\":")
        .unwrap();

    let mut store = Store::open(&db_path).unwrap();
    store.recover_on_startup(now).unwrap();
    store.recover_on_startup(now).unwrap();
    let log = fs::read_to_string(&events_path).unwrap();
    assert!(log.starts_with(&legacy_log));
    assert!(!log.contains("private objective"));
    let events: Vec<serde_json::Value> = log
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert_eq!(events.len(), 2);
    assert_eq!(events[1]["task_id"], next);
    assert_eq!(events[1]["outcome"], "canceled");
    assert_eq!(
        events[1]["usage"],
        serde_json::json!({
            "input_tokens": null, "cached_input_tokens": null, "output_tokens": null,
            "reasoning_tokens": null
        })
    );
}

#[test]
fn report_separates_admission_failures_from_worker_attempts() {
    let dir = tempdir().unwrap();
    let mut store = Store::open(dir.path().join("orch.sqlite3")).unwrap();
    let now = Utc::now();
    for (channel, stage, outcome, ms) in [
        ("hydrogen", "review", "blocked", 0),
        ("scheduler", "review_queue", "blocked", 200),
        ("scheduler", "review_queue", "timed_out", 300),
        ("sol", "execute", "success", 100),
    ] {
        store
            .record_ledger_entry(&NewLedgerEntry {
                object_type: "task".into(),
                object_id: "sample".into(),
                repo_id: "orch-pilot".into(),
                occurred_at: now,
                channel: channel.into(),
                stage: stage.into(),
                outcome: outcome.into(),
                failure_class: (outcome == "blocked").then_some(FailureClass::PaymentRequired402),
                duration_ms: ms,
                input_tokens: (stage == "execute").then_some(10),
                cached_input_tokens: None,
                output_tokens: None,
                reasoning_tokens: None,
                cost_usd: None,
            })
            .unwrap();
    }
    let report = store
        .ledger_report(now - Duration::seconds(1), now + Duration::seconds(1))
        .unwrap();
    assert_eq!(report.total_entries, 4);
    assert_eq!(report.stage_duration_ms["review_queue"], 500);
    assert_eq!(report.blocked_by_channel["hydrogen"], 1);
    assert_eq!(report.blocked_by_channel["scheduler"], 1);
    assert_eq!(report.queue_timeouts["review_queue"], 1);
    assert!(!report.by_channel.contains_key("hydrogen"));
    assert_eq!(report.by_channel["scheduler"].total_duration_ms, 0);
    assert!(report.failure_classes.is_empty());
    assert_eq!(report.usage_coverage.total_attempts, 1);
}

#[test]
fn ledger_report_aggregates_and_preserves_none_for_missing_usage() {
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("orch.sqlite3");
    let mut store = Store::open(&db_path).unwrap();
    let now = Utc::now();

    store
        .record_ledger_entry(&NewLedgerEntry {
            object_type: "task".to_owned(),
            object_id: "t_1".to_owned(),
            repo_id: "orch-pilot".to_owned(),
            occurred_at: now - Duration::seconds(30),
            channel: "sol".to_owned(),
            stage: "running".to_owned(),
            outcome: "success".to_owned(),
            failure_class: None,
            duration_ms: 1200,
            input_tokens: Some(100),
            cached_input_tokens: None,
            output_tokens: Some(50),
            reasoning_tokens: None,
            cost_usd: Some(0.02),
        })
        .unwrap();

    store
        .record_ledger_entry(&NewLedgerEntry {
            object_type: "task".to_owned(),
            object_id: "t_2".to_owned(),
            repo_id: "orch-pilot".to_owned(),
            occurred_at: now - Duration::seconds(10),
            channel: "hydrogen".to_owned(),
            stage: "running".to_owned(),
            outcome: "failed".to_owned(),
            failure_class: Some(FailureClass::Timeout),
            duration_ms: 3000,
            input_tokens: None,
            cached_input_tokens: None,
            output_tokens: None,
            reasoning_tokens: None,
            cost_usd: None,
        })
        .unwrap();

    let report = store
        .ledger_report(now - Duration::minutes(5), now + Duration::minutes(5))
        .unwrap();
    assert_eq!(report.total_entries, 2);
    assert_eq!(report.usage_coverage_ratio, Some(0.5));
    assert_eq!(report.failure_classes.get("timeout"), Some(&1));
    let json = serde_json::to_value(&report).unwrap();
    assert!(json.get("reason_codes").is_none());
    assert_eq!(
        serde_json::from_value::<LedgerReport>(json).unwrap(),
        report
    );

    let sol = report.by_channel.get("sol").unwrap();
    assert_eq!(sol.succeeded, 1);
    assert_eq!(sol.total_input_tokens, Some(100));
    assert_eq!(sol.total_output_tokens, Some(50));

    let hydro = report.by_channel.get("hydrogen").unwrap();
    assert_eq!(hydro.failed, 1);
    assert_eq!(hydro.usage_known_count, 0);
    assert_eq!(hydro.total_input_tokens, None);
    assert_eq!(hydro.total_output_tokens, None);
    assert_eq!(hydro.total_cost_usd, None);
}

#[tokio::test]
async fn ledger_and_status_report_task_failure_reasons() {
    use std::sync::{Arc, Mutex};

    use serde_json::{json, Value};

    use crate::{cli::status_output, mcp::McpServer, scheduler::Scheduler};

    let dir = tempdir().unwrap();
    let db = dir.path().join("orch.sqlite3");
    let mut store = Store::open(&db).unwrap();
    let cfg = test_config(dir.path());
    store.sync_repos(&cfg).unwrap();
    let now = Utc::now();
    let brief = serde_json::to_string(&sample_brief("orch-pilot", "test reasons")).unwrap();
    store.conn.execute(
        "INSERT INTO tasks (id, repo_id, brief_json, base_oid, execution_state, finalize_state,
                            reason_code, reason_summary, created_at, updated_at) VALUES
         ('t_brain', 'orch-pilot', ?1, 'base', 'needs_brain', 'pending', 'diff_scope', 'diff_scope', ?2, ?2),
         ('t_scope', 'orch-pilot', ?1, 'base', 'needs_brain', 'pending', 'change_scope_violation', NULL, ?2, ?2),
         ('t_infra', 'orch-pilot', ?1, 'base', 'infra_exhausted', 'pending', 'wall_timeout', 'wall_timeout', ?2, ?2),
         ('t_ready', 'orch-pilot', ?1, 'base', 'ready', 'pending', 'checks_passed', '', ?2, ?2)",
        params![brief, format_utc(now)],
    ).unwrap();
    store.conn.execute(
        "INSERT INTO graphs (id, repo_id, result_node_ids_json, execution_state, finalize_state,
                             reason_code, reason_summary, created_at, updated_at) VALUES
         ('g_infra', 'orch-pilot', '[]', 'infra_exhausted', 'pending', 'node_infra_exhausted', 'node_infra_exhausted', ?1, ?1)",
        [format_utc(now)],
    ).unwrap();
    store.conn.execute(
        "INSERT INTO ledger_entries (object_type, object_id, repo_id, occurred_at, channel, stage, outcome, duration_ms) VALUES
         ('task', 't_brain', 'orch-pilot', ?1, 'sol', 'execute', 'success', 0),
         ('task', 't_brain', 'orch-pilot', ?1, 'sol', 'execute', 'success', 0)",
        [format_utc(now)],
    ).unwrap();

    let (from, to) = (now - Duration::minutes(1), now + Duration::minutes(1));
    let report = json!(store.ledger_report(from, to).unwrap());
    assert_eq!(
        report["reason_codes"],
        json!({"scope_violation": 2, "timeout": 1})
    );
    assert_eq!(
        report["execution_outcomes"],
        json!({"needs_brain": 2, "infra_exhausted": 1, "ready": 1})
    );
    let filtered = store
        .ledger_report_filtered(from, to, Some("orch-pilot"), Some("sol"), None, 1)
        .unwrap();
    assert_eq!(json!(filtered.reason_codes), json!({"scope_violation": 1}));

    let cli = Store::open_readonly(&db).unwrap();
    let mcp = McpServer::new(Arc::new(Scheduler::with_mocks(
        Arc::new(Mutex::new(store)),
        cfg,
    )));
    for (id, summary) in [
        ("t_brain", Some("diff_scope")),
        ("t_infra", Some("wall_timeout")),
        ("t_ready", None),
        ("g_infra", Some("node_infra_exhausted")),
    ] {
        let cli_json: Value =
            serde_json::from_str(&status_output(&cli, id, true).unwrap()).unwrap();
        let cli_text = status_output(&cli, id, false).unwrap();
        let response = mcp
            .handle_request(&json!({
                "jsonrpc": "2.0", "id": 1, "method": "tools/call",
                "params": {"name": "task_status", "arguments": {"id": id}}
            }))
            .await
            .unwrap();
        let result = &response["result"];
        assert_eq!(result["isError"], false);
        let mcp_json: Value =
            serde_json::from_str(result["content"][0]["text"].as_str().unwrap()).unwrap();
        let expected = summary.map(|summary| json!(summary));
        assert_eq!(cli_json.get("reason_summary"), expected.as_ref());
        assert_eq!(mcp_json.get("reason_summary"), expected.as_ref());
        assert_eq!(
            cli_text
                .split_once(" reason_summary=")
                .map(|(_, value)| value),
            summary
        );
    }
}

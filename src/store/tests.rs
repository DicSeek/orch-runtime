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
model = "agentrouter/gpt-6.2-sol"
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
        repo_id: repo_id.to_owned(),
        kind: "fix".to_owned(),
        access: Access::Write,
        objective: objective.to_owned(),
        context_files: vec!["docs/status.md".to_owned()],
        allowed_globs: vec!["src/**".to_owned()],
        forbidden_paths: vec![".git/**".to_owned()],
        checks: vec!["rust_fmt".to_owned()],
        upstream_artifacts: BTreeMap::new(),
        attempt_timeout_s: None,
        task_deadline_s: None,
        interaction_policy: None,
        second_review: None,
        request_id: Some("req_1".to_owned()),
    }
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

    let recovery = store
        .recover_on_startup(Utc::now() + Duration::seconds(20))
        .unwrap();
    assert_eq!(recovery.timed_out_tasks, 1);
    assert_eq!(recovery.interrupted_tasks, 1);
    assert_eq!(recovery.interrupted_attempts, 1);
    assert_eq!(recovery.retained_queued_tasks, 1);

    assert_eq!(
        store.get_task(&expired.receipt.id).unwrap().execution_state,
        ExecutionState::TimedOut
    );
    let interrupted_snap = store.get_task(&running_task.receipt.id).unwrap();
    assert_eq!(interrupted_snap.execution_state, ExecutionState::NeedsBrain);
    assert_eq!(interrupted_snap.reason_code, "runtime_interrupted");
    assert_eq!(
        store
            .get_task(&queued_task.receipt.id)
            .unwrap()
            .execution_state,
        ExecutionState::Queued
    );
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
            output_tokens: Some(50),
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
            output_tokens: None,
            cost_usd: None,
        })
        .unwrap();

    let report = store
        .ledger_report(now - Duration::minutes(5), now + Duration::minutes(5))
        .unwrap();
    assert_eq!(report.total_entries, 2);
    assert_eq!(report.usage_coverage_ratio, Some(0.5));
    assert_eq!(report.failure_classes.get("timeout"), Some(&1));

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

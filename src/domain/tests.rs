use super::failure_taxonomy::{classify_failure, sanitize_reason_summary};
use super::*;

#[test]
fn failure_taxonomy_maps_known_causes() {
    use ExecutionState::{InfraExhausted, NeedsBrain};
    let needs_brain = [
        ("change_scope_violation", "scope_violation"),
        ("ambiguity", "ambiguity"),
        ("second_review_changes_requested", "review_blocker"),
        ("quality_repair_limit_exceeded", "check_fail_after_repair"),
        ("approval_blocked", "permission_boundary"),
        ("unknown_repo", "brief_invalid"),
        ("worktree_create_failed", "other"),
    ];
    let infra_exhausted = [
        ("wall_timeout", "timeout"),
        ("disconnected", "disconnected"),
        ("rate_limited_429", "rate_limited"),
        ("payment_required_402", "payment_required_402"),
        ("circuit_open", "breaker_open"),
        ("execution_error", "worker_crash"),
        ("runtime_interrupted", "runtime_interrupted"),
    ];
    for (state, cases) in [
        (NeedsBrain, needs_brain.as_slice()),
        (InfraExhausted, &infra_exhausted),
    ] {
        for &(cause, code) in cases {
            let classified = classify_failure(state, cause);
            assert_eq!(classified, Some((code, cause.to_owned())), "{cause}");
        }
    }
}

#[test]
fn failure_taxonomy_ignores_other_states() {
    use ExecutionState::*;
    for state in [
        Queued, Running, Verifying, Reviewing, Ready, Failed, TimedOut, Canceled, Skipped,
    ] {
        assert_eq!(classify_failure(state, "timeout"), None, "{state:?}");
    }
}

#[test]
fn failure_taxonomy_replaces_unknown_causes() {
    use ExecutionState::{InfraExhausted, NeedsBrain};
    let classified = classify_failure(NeedsBrain, "approval_blocked: untrusted details");
    assert_eq!(classified, Some(("other", "unclassified_failure".into())));
    let classified = classify_failure(InfraExhausted, "wall_timeout: untrusted details");
    let summary = "unclassified_infrastructure_failure";
    assert_eq!(classified, Some(("worker_crash", summary.into())));
}

#[test]
fn failure_taxonomy_sanitizes_summary() {
    const KEY: &str = "ORCH_FAILURE_TAXONOMY_TEST_TOKEN";
    const SECRET: &str = "taxonomy-test-token-value";
    if std::env::var(KEY).as_deref() != Ok(SECRET) {
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "domain::tests::failure_taxonomy_sanitizes_summary",
            ])
            .env(KEY, SECRET)
            .output()
            .unwrap();
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(
            output.status.success() && stdout.contains("1 passed"),
            "{stdout}"
        );
        return;
    }
    let summary = format!("{SECRET}{}", "界".repeat(100));
    assert_eq!(
        sanitize_reason_summary(&summary),
        format!("[REDACTED]{}", "界".repeat(63))
    );
}

#[test]
fn task_brief_denies_unknown_fields_and_validates_paths() {
    let bad_json = r#"{
        "schema_version": 1,
        "repo_id": "orch-pilot",
        "kind": "fix",
        "access": "write",
        "objective": "test",
        "model": "gpt-4o"
    }"#;
    assert!(serde_json::from_str::<TaskBrief>(bad_json).is_err());

    let valid_json = r#"{
        "schema_version": 1,
        "repo_id": "orch-pilot",
        "kind": "fix",
        "access": "write",
        "objective": "test",
        "context_files": ["docs/a.md"],
        "allowed_globs": ["src/**"],
        "forbidden_paths": [".git/**"],
        "checks": ["rust_fmt"]
    }"#;
    let brief: TaskBrief = serde_json::from_str(valid_json).unwrap();
    assert!(brief.validate().is_ok());
}

#[test]
fn task_brief_effort_accepts_only_the_three_wire_values() {
    let mut input = serde_json::json!({
        "schema_version": 1,
        "repo_id": "orch-pilot",
        "kind": "fix",
        "access": "write",
        "objective": "fix"
    });
    let brief: TaskBrief = serde_json::from_value(input.clone()).unwrap();
    assert_eq!(brief.effort, None);
    assert!(serde_json::to_value(&brief)
        .unwrap()
        .get("effort")
        .is_none());
    for effort in [Effort::Medium, Effort::High, Effort::Xhigh] {
        input["effort"] = serde_json::json!(effort.as_str());
        let brief: TaskBrief = serde_json::from_value(input.clone()).unwrap();
        assert_eq!(brief.effort, Some(effort));
        assert_eq!(
            serde_json::to_value(&brief).unwrap()["effort"],
            input["effort"]
        );
    }
    for invalid in serde_json::json!(["low", "HIGH", " high", "", 3, null])
        .as_array()
        .unwrap()
    {
        input["effort"] = invalid.clone();
        assert!(serde_json::from_value::<TaskBrief>(input.clone()).is_err());
    }
}

#[test]
fn task_brief_rejects_dot_and_dotdot_path_segments() {
    for bad in [
        "../secret.txt",
        "src/../main.rs",
        "./src/lib.rs",
        "src/./lib.rs",
    ] {
        let mut brief = TaskBrief {
            schema_version: 1,
            repo_id: Some("orch-pilot".to_owned()),
            repo_path: None,
            kind: "fix".to_owned(),
            access: Access::Write,
            objective: "test".to_owned(),
            context_files: vec![bad.to_owned()],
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
        assert!(
            brief.validate().is_err(),
            "context_files should reject {bad}"
        );

        brief.context_files.clear();
        brief.allowed_globs = vec![bad.to_owned()];
        assert!(
            brief.validate().is_err(),
            "allowed_globs should reject {bad}"
        );

        brief.allowed_globs.clear();
        brief.forbidden_paths = vec![bad.to_owned()];
        assert!(
            brief.validate().is_err(),
            "forbidden_paths should reject {bad}"
        );
    }
}

#[test]
fn execution_and_finalize_state_transitions() {
    use ExecutionState::*;
    assert!(can_transition_execution(Queued, Running));
    assert!(can_transition_execution(Running, Verifying));
    assert!(can_transition_execution(Verifying, Reviewing));
    assert!(can_transition_execution(Reviewing, Ready));
    assert!(!can_transition_execution(Ready, Running));
    assert!(!can_transition_execution(Queued, Ready));
    assert!(can_transition_execution(Running, InfraExhausted));
    assert!(!can_transition_execution(InfraExhausted, NeedsBrain));
    assert_eq!(
        aggregate_graph_execution_state([InfraExhausted, Skipped]),
        InfraExhausted
    );

    assert!(can_transition_finalize(
        FinalizeState::Pending,
        FinalizeState::Merging,
        Ready
    ));
    assert!(!can_transition_finalize(
        FinalizeState::Pending,
        FinalizeState::Merging,
        NeedsBrain
    ));
    assert!(can_transition_finalize(
        FinalizeState::Pending,
        FinalizeState::Discarding,
        InfraExhausted
    ));
    assert!(!can_transition_finalize(
        FinalizeState::Pending,
        FinalizeState::Merging,
        InfraExhausted
    ));
}

#[test]
fn receipt_bounded_json_truncates_and_stays_under_3000_bytes() {
    let mut checks = BTreeMap::new();
    for i in 0..100 {
        checks.insert(format!("check_{i:03}"), "驗證結果😀\\\"\n".repeat(20));
    }
    let mut artifacts = BTreeMap::new();
    for i in 0..40 {
        artifacts.insert(
            format!("artifact_{i:02}"),
            format!("a_{i:02}_0123456789abcdef0123456789abcdef"),
        );
    }
    let receipt = Receipt {
        schema_version: 1,
        id: "t_01".to_owned(),
        execution_state: ExecutionState::NeedsBrain,
        finalize_state: FinalizeState::Pending,
        reason_code: "checks_failed".to_owned(),
        reason_summary: Some("s".repeat(200)),
        recommended_action: None,
        event_seq: 42,
        acceptance: Acceptance::Fail,
        acceptance_grade: Some("D".into()),
        decision_token: Some("dec_01".to_owned()),
        merge: MergeReceipt {
            auto_merged: Some(true),
            commit_sha: Some("a".repeat(40)),
            cleanup_state: Some(CleanupState::Removed),
            diff_stat: Some(DiffSummary {
                files: 2,
                added: 85,
                deleted: 65,
                net_lines: 20,
            }),
            ..MergeReceipt::default()
        },
        worker: Some(Worker::Sol),
        effort_source: Some("kind".to_owned()),
        quality_repairs: Some(2),
        checks,
        diff: Some(DiffSummary {
            files: 3,
            added: 42,
            deleted: 7,
            net_lines: 35,
        }),
        second_review: Some(ReviewSummary {
            assurance: Some("independent".into()),
            status: "pass".to_owned(),
            worker: Some(Worker::Hydrogen),
            trigger: Some("files_gte_3".to_owned()),
            candidate_oid: Some("cand_01".to_owned()),
            review_channel: None,
        }),
        api_signal: None,
        artifacts,
        truncated: false,
    };

    let full = receipt.to_bounded_json(usize::MAX).unwrap();
    let parsed: Receipt = serde_json::from_str(&full).unwrap();
    assert_eq!(parsed.reason_summary, receipt.reason_summary);
    let bounded = receipt.to_bounded_json(RECEIPT_MAX_BYTES).unwrap();
    assert!(bounded.len() <= RECEIPT_MAX_BYTES);
    assert!(bounded.contains("\"reason_summary\""));
    let parsed: Receipt = serde_json::from_str(&bounded).unwrap();
    assert!(parsed.truncated);
    assert_eq!(parsed.id, "t_01");
    assert_eq!(parsed.decision_token.as_deref(), Some("dec_01"));
    assert_eq!(parsed.merge, receipt.merge);
    assert_eq!(parsed.execution_state, ExecutionState::NeedsBrain);
    let mut oversized = receipt.clone();
    oversized.effort_source = Some("x".repeat(RECEIPT_MAX_BYTES));
    let bounded = oversized.to_bounded_json(RECEIPT_MAX_BYTES).unwrap();
    assert!(bounded.len() <= RECEIPT_MAX_BYTES);
    assert!(!bounded.contains("\"effort_source\""));
}

#[test]
fn receipt_bounded_json_keeps_or_drops_api_signal_by_budget() {
    let mut receipt = Receipt {
        schema_version: 1,
        id: "t_api".to_owned(),
        execution_state: ExecutionState::Ready,
        finalize_state: FinalizeState::Pending,
        reason_code: "checks_passed".to_owned(),
        reason_summary: Some("s".repeat(RECEIPT_MAX_BYTES)),
        recommended_action: None,
        event_seq: 1,
        acceptance: Acceptance::Pass,
        acceptance_grade: Some("A".into()),
        decision_token: Some("dec_api".to_owned()),
        merge: MergeReceipt::default(),
        worker: Some(Worker::Sol),
        effort_source: Some("kind".to_owned()),
        quality_repairs: Some(0),
        checks: BTreeMap::new(),
        diff: None,
        second_review: None,
        api_signal: Some("public_api_changed".to_owned()),
        artifacts: BTreeMap::new(),
        truncated: false,
    };

    let bounded = receipt.to_bounded_json(RECEIPT_MAX_BYTES).unwrap();
    assert!(bounded.len() <= RECEIPT_MAX_BYTES);
    let parsed: Receipt = serde_json::from_str(&bounded).unwrap();
    assert_eq!(parsed.api_signal.as_deref(), Some("public_api_changed"));

    receipt.api_signal = Some("x".repeat(RECEIPT_MAX_BYTES));
    let dropped = receipt.to_bounded_json(RECEIPT_MAX_BYTES).unwrap();
    assert!(dropped.len() <= RECEIPT_MAX_BYTES);
    assert!(!dropped.contains("\"api_signal\""));

    receipt.api_signal = None;
    let omitted = receipt.to_bounded_json(RECEIPT_MAX_BYTES).unwrap();
    assert!(!omitted.contains("\"api_signal\""));
}

#[test]
fn cli_exit_code_mapping() {
    assert_eq!(
        CliExitCode::for_execution_state(ExecutionState::Ready),
        Some(CliExitCode::Ready)
    );
    assert_eq!(
        CliExitCode::for_execution_state(ExecutionState::NeedsBrain),
        Some(CliExitCode::NeedsBrain)
    );
    assert_eq!(
        CliExitCode::for_execution_state(ExecutionState::Failed),
        Some(CliExitCode::Failed)
    );
    assert_eq!(
        CliExitCode::for_execution_state(ExecutionState::Skipped),
        Some(CliExitCode::Failed)
    );
    assert_eq!(
        CliExitCode::for_execution_state(ExecutionState::TimedOut),
        Some(CliExitCode::TimedOut)
    );
    assert_eq!(
        CliExitCode::for_execution_state(ExecutionState::Canceled),
        Some(CliExitCode::Canceled)
    );
    assert_eq!(
        CliExitCode::for_execution_state(ExecutionState::Running),
        None
    );
}

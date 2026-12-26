use super::ExecutionState;

pub(crate) const REASON_SUMMARY_MAX_BYTES: usize = 200;

pub(crate) fn recommended_action(cause: &str) -> Option<&'static str> {
    match cause {
        "task_budget_exceeded" | "daily_budget_exceeded" | "retry_budget_exceeded" => {
            Some("check_spending_limits_before_retry")
        }
        "budget_usage_unknown" => Some("reconcile_unpriced_attempts_before_retry"),
        "payment_required_402" | "payment_circuit_open" => {
            Some("check_provider_balance_before_retry")
        }
        "rate_limited_429" | "rate_limited" => Some("wait_for_rate_limit_reset"),
        "channel_queue_timeout" => Some("retry_when_worker_slot_is_available"),
        "independent_review_required" | "review_evidence_missing" => {
            Some("obtain_independent_review_for_candidate")
        }
        "second_review_unavailable" | "reviewer_preflight_failed" => {
            Some("check_reviewer_availability")
        }
        "second_review_inconclusive" | "second_review_oid_mismatch" | "parse_error" => {
            Some("review_frozen_candidate_with_structured_verdict")
        }
        "config_or_model_error" => Some("verify_worker_configuration_and_model"),
        "disconnected" => Some("verify_gateway_before_retry"),
        _ => None,
    }
}

pub(crate) fn classify_failure(
    state: ExecutionState,
    cause: &str,
) -> Option<(&'static str, String)> {
    // Only exact allowlisted causes are safe to preserve as summaries.
    let code = match state {
        ExecutionState::NeedsBrain => match cause {
            "task_budget_exceeded"
            | "daily_budget_exceeded"
            | "retry_budget_exceeded"
            | "budget_usage_unknown" => "budget_blocked",
            "scope_violation" | "change_scope_violation" | "diff_scope" => "scope_violation",
            "ambiguity" => "ambiguity",
            "review_blocker"
            | "second_review_blockers_not_clear"
            | "second_review_changes_requested"
            | "second_review_failed"
            | "second_review_inconclusive"
            | "second_review_oid_mismatch"
            | "independent_review_required"
            | "reviewer_preflight_failed"
            | "review_evidence_missing"
            | "second_review_unavailable" => "review_blocker",
            "check_fail_after_repair" | "quality_repair_limit_exceeded" => {
                "check_fail_after_repair"
            }
            "approval_blocked" | "permission_boundary" => "permission_boundary",
            "brief_invalid" | "unknown_repo" => "brief_invalid",
            "adhoc_candidate_diff_check_failed"
            | "base_oid_resolve_failed"
            | "freeze_candidate_failed"
            | "node_needs_brain"
            | "other"
            | "worktree_create_failed" => "other",
            _ => return Some(("other", "unclassified_failure".to_owned())),
        },
        ExecutionState::InfraExhausted => match cause {
            "timeout" | "attempt_timeout" | "idle_timeout" | "wall_timeout" => "timeout",
            "disconnected" => "disconnected",
            "channel_queue_timeout" => "queue_timeout",
            "payment_circuit_open" => "breaker_open",
            "rate_limited" | "rate_limited_429" => "rate_limited",
            "payment_required_402" => "payment_required_402",
            "breaker_open" | "circuit_open" => "breaker_open",
            "worker_crash"
            | "config_or_model_error"
            | "execution_error"
            | "node_infra_exhausted"
            | "parse_error" => "worker_crash",
            "runtime_interrupted" => "runtime_interrupted",
            _ => {
                let summary = "unclassified_infrastructure_failure";
                return Some(("worker_crash", summary.to_owned()));
            }
        },
        _ => return None,
    };
    Some((code, sanitize_reason_summary(cause)))
}

pub(crate) fn sanitize_reason_summary(summary: &str) -> String {
    crate::executors::sanitize_diagnostic(summary, REASON_SUMMARY_MAX_BYTES)
}

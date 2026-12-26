use super::Scheduler;
use crate::{
    acceptance::validate_changed_scope,
    domain::{Acceptance, Access, ExecutionState, SecondReview},
    git::{self, mergetx_risk::ApiRiskSignal, ChangedPath, INTEGRATION_REF},
    store::{AutoMergeState, StoreError, TaskRecord},
};

impl Scheduler {
    pub(super) async fn settle_auto_merge(&self, id: &str) -> Result<(), StoreError> {
        let task = {
            let store = self.store.lock().expect("store lock");
            let task = store.get_task_record(id)?;
            if task.execution_state != ExecutionState::Ready
                || task.graph_id.is_some()
                || !matches!(store.task_auto_merge(&task)?, Some(AutoMergeState::Pending))
            {
                return Ok(());
            }
            task
        };
        let reason = match self.auto_merge_block_reason(&task).await? {
            Some(reason) => reason.to_owned(),
            None => {
                let outcome = self
                    .finalize_handler
                    .auto_merge(&task, &task.base_oid)
                    .await;
                if outcome.success {
                    return Ok(());
                }
                outcome.reason_code
            }
        };
        self.store
            .lock()
            .expect("store lock")
            .block_auto_merge(id, &reason)
    }

    async fn auto_merge_block_reason(
        &self,
        task: &TaskRecord,
    ) -> Result<Option<&'static str>, StoreError> {
        if task.brief.access != Access::Write {
            return Ok(Some("write_access_required"));
        }
        if !self.manage_git_worktrees {
            return Ok(Some("git_worktree_required"));
        }
        let (repo, worktree) = {
            let store = self.store.lock().expect("store lock");
            (
                store.resolve_repo_config(&task.repo_id)?,
                store.get_task_worktree(&task.id)?,
            )
        };
        if repo.target_ref != INTEGRATION_REF {
            return Ok(Some("target_ref_not_integration"));
        }
        if task.brief.allowed_globs.is_empty() {
            return Ok(Some("allowed_globs_required"));
        }
        let (Some(candidate), Some(worktree)) = (task.candidate_oid.as_deref(), worktree) else {
            return Ok(Some("frozen_candidate_missing"));
        };
        if !git::commit_is_ancestor(&repo.root, &task.base_oid, candidate)
            .await
            .unwrap_or(false)
        {
            return Ok(Some("candidate_lineage_unverified"));
        }
        let Ok(diff) = git::committed_diff(&repo.root, &task.base_oid, candidate).await else {
            return Ok(Some("diff_stats_unavailable"));
        };
        if let Some(reason) = diff_risk(
            diff.stats.files,
            diff.stats.added,
            diff.stats.deleted,
            diff.binary,
            &diff.changes,
        ) {
            return Ok(Some(reason));
        }
        // numstat cannot distinguish additions from deletions. Reuse the
        // frozen-object classifier, including the configured executable.
        let root = repo.root.clone();
        let base = task.base_oid.clone();
        let head = candidate.to_owned();
        let bin = self.config.runtime.mergetx_bin.clone();
        let api_signal = tokio::task::spawn_blocking(move || {
            super::frozen_api_risk(Some(&root), &base, &head, bin.as_deref())
        })
        .await
        .unwrap_or(ApiRiskSignal::Unavailable);
        {
            let mut store = self.store.lock().expect("store lock");
            store.set_api_signal(&task.id, api_signal.as_str())?;
        }
        if let Some(reason) = api_risk_reason(api_signal) {
            return Ok(Some(reason));
        }
        if validate_changed_scope(
            worktree.root_path.as_ref(),
            &diff.changes,
            &repo.forbidden_paths,
            &task.brief.forbidden_paths,
            &task.brief.allowed_globs,
        )
        .is_err()
        {
            return Ok(Some("change_scope_violation"));
        }
        if repo.checks.is_empty() {
            return Ok(Some("no_repository_checks_configured"));
        }
        if task.brief.repo_path.is_none()
            && !repo.checks.keys().all(|id| task.brief.checks.contains(id))
        {
            return Ok(Some("repository_checks_not_selected"));
        }
        let mut store = self.store.lock().expect("store lock");
        let checks = store.list_check_runs(&task.id)?;
        if store
            .get_runtime_kv(&format!("validation_floor:{}", task.id))?
            .is_none()
            || crate::acceptance::evidence::grade(&checks) != Some("A")
        {
            return Ok(Some("functional_evidence_required"));
        }
        if store.get_task_acceptance(&task.id)?.0 != Acceptance::Pass
            || !repo
                .checks
                .keys()
                .all(|id| checks.get(id).is_some_and(|status| status == "pass"))
        {
            return Ok(Some("repository_checks_not_passed"));
        }
        let review = store.get_latest_review_run(&task.id)?;
        let required = store.get_second_review_meta(&task.id)?.is_some()
            || task.brief.second_review == Some(SecondReview::Always);
        if required || review.is_some() {
            let Some(review) = review.filter(|r| r.verdict == "pass") else {
                return Ok(Some("second_review_not_passed"));
            };
            if review.review_channel.as_deref() == Some("sol_fallback")
                || store.latest_attempt_worker(&task.id)? == Some(review.reviewer)
            {
                return Ok(Some("independent_review_required"));
            }
            if review.candidate_oid != candidate || review.input_digest != task.base_oid {
                return Ok(Some("second_review_candidate_mismatch"));
            }
            if !review.blockers_clear {
                return Ok(Some("second_review_blockers_not_clear"));
            }
        }
        store.record_task_acceptance(&task.id, Acceptance::Pass, Some(&diff.stats))?;
        Ok(None)
    }
}

fn api_risk_reason(signal: ApiRiskSignal) -> Option<&'static str> {
    match signal {
        ApiRiskSignal::Clear => None,
        ApiRiskSignal::PublicApiChanged
        | ApiRiskSignal::ApiUnknown
        | ApiRiskSignal::Unavailable => Some(signal.as_str()),
    }
}

fn diff_risk(
    files: u64,
    added: u64,
    deleted: u64,
    binary: bool,
    changes: &[ChangedPath],
) -> Option<&'static str> {
    if binary {
        return Some("binary_diff");
    }
    if files > 2 {
        return Some("too_many_changed_files");
    }
    if added.saturating_add(deleted) > 150 {
        return Some("too_much_churn");
    }
    if changes.iter().any(|change| {
        sensitive_path(&change.path) || change.old_path.as_deref().is_some_and(sensitive_path)
    }) {
        return Some("sensitive_path");
    }
    None
}

fn sensitive_path(path: &str) -> bool {
    let path = path.to_ascii_lowercase();
    path.split(['/', '\\']).any(|part| {
        matches!(
            part,
            ".git"
                | ".github"
                | ".circleci"
                | ".buildkite"
                | ".gitlab"
                | "jenkinsfile"
                | "codeowners"
                | "azure-pipelines.yml"
                | "azure-pipelines.yaml"
        ) || part.ends_with(".proto")
            || part.ends_with(".thrift")
            || part.split(['.', '_', '-']).any(|word| {
                matches!(
                    word,
                    "security"
                        | "auth"
                        | "authn"
                        | "authz"
                        | "authentication"
                        | "authorization"
                        | "sandbox"
                        | "ci"
                        | "workflow"
                        | "workflows"
                        | "protocol"
                        | "protocols"
                        | "api"
                        | "openapi"
                        | "swagger"
                        | "public"
                        | "mcp"
                        | "rpc"
                        | "schema"
                        | "schemas"
                )
            })
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::git::{mergetx_risk::ApiRiskSignal, ChangeKind};

    #[test]
    fn api_risk_blocks_every_non_clear_signal() {
        assert_eq!(api_risk_reason(ApiRiskSignal::Clear), None);
        assert_eq!(
            api_risk_reason(ApiRiskSignal::PublicApiChanged),
            Some("public_api_changed")
        );
        assert_eq!(
            api_risk_reason(ApiRiskSignal::ApiUnknown),
            Some("api_unknown")
        );
        assert_eq!(
            api_risk_reason(ApiRiskSignal::Unavailable),
            Some("api_signal_unavailable")
        );
    }

    #[test]
    fn counts_total_churn_and_both_rename_endpoints() {
        assert_eq!(diff_risk(2, 75, 75, false, &[]), None);
        assert_eq!(diff_risk(2, 76, 75, false, &[]), Some("too_much_churn"));
        assert_eq!(
            diff_risk(3, 1, 0, false, &[]),
            Some("too_many_changed_files")
        );
        assert_eq!(diff_risk(1, 0, 0, true, &[]), Some("binary_diff"));
        for path in [
            "src/Auth.rs",
            ".github/workflows/test.yml",
            "src/mcp/mod.rs",
            "spec/v1.proto",
        ] {
            let mut rename = ChangedPath {
                path: "docs/example.md".to_owned(),
                old_path: Some(path.to_owned()),
                kind: ChangeKind::Committed,
            };
            assert_eq!(
                diff_risk(1, 0, 0, false, &[rename.clone()]),
                Some("sensitive_path")
            );
            std::mem::swap(&mut rename.path, rename.old_path.as_mut().unwrap());
            assert_eq!(diff_risk(1, 0, 0, false, &[rename]), Some("sensitive_path"));
        }
    }
}

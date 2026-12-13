use std::path::Path;

use serde::Serialize;
use thiserror::Error;
use uuid::Uuid;

use crate::{
    config::{ConfigError, ConfigurationOwner},
    git::{self, GitError},
    platform::{PlatformError, SingleInstanceGuard},
    store::{Store, StoreError},
};

#[derive(Debug, Error)]
pub enum PromoteError {
    #[error("invalid request_id UUID: {0}")]
    InvalidRequestId(#[from] uuid::Error),
    #[error(transparent)]
    Config(#[from] ConfigError),
    #[error(transparent)]
    Platform(#[from] PlatformError),
    #[error(transparent)]
    Store(#[from] StoreError),
    #[error(transparent)]
    Git(#[from] GitError),
    #[error("unknown or ad-hoc repository: {0}")]
    UnknownRepo(String),
    #[error("finalization is currently merging; cannot promote")]
    MergingInProgress,
    #[error("scheduler heartbeat is online; stop scheduler before promoting")]
    SchedulerOnline,
}

impl PromoteError {
    pub fn code(&self) -> &'static str {
        match self {
            Self::InvalidRequestId(_) => "invalid_request_id",
            Self::UnknownRepo(_) => "unknown_repo",
            Self::MergingInProgress => "merging_in_progress",
            Self::SchedulerOnline => "scheduler_online",
            Self::Store(StoreError::ConfigurationMismatch(_)) => "configuration_mismatch",
            _ => "runtime_unavailable",
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct PromotePreflightOutcome {
    pub request_id: String,
    pub repo_id: String,
    pub primary_ref: String,
    pub target_ref: String,
    pub primary_oid: String,
    pub target_oid: String,
    pub promoted: bool,
    pub reason: &'static str,
    pub primary_checked_out: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub checked_out_worktree: Option<String>,
}

pub fn parse_request_id(raw: &str) -> Result<Uuid, PromoteError> {
    Ok(Uuid::parse_str(raw)?)
}

pub async fn preflight(
    config_path: &Path,
    repo_id: &str,
    request_id: Uuid,
) -> Result<PromotePreflightOutcome, PromoteError> {
    let (config, owner) = ConfigurationOwner::load(config_path)?;
    let repo = config
        .repos
        .get(repo_id)
        .ok_or_else(|| PromoteError::UnknownRepo(repo_id.to_owned()))?;
    let _guard = SingleInstanceGuard::acquire(&config.runtime.db_path)?;
    let store = Store::open(&config.runtime.db_path)?;
    if store.validate_configuration(&config, &owner)? == Some(false) {
        return Err(StoreError::ConfigurationMismatch(
            "database configuration differs from this configuration file",
        )
        .into());
    }
    let (_, latest) = ConfigurationOwner::load(config_path)?;
    if latest != owner {
        return Err(StoreError::ConfigurationMismatch(
            "configuration file changed since it was loaded",
        )
        .into());
    }
    if !store.list_merging_finalizations()?.is_empty() {
        return Err(PromoteError::MergingInProgress);
    }
    if store.get_heartbeat()?.is_some_and(|hb| hb.is_online()) {
        return Err(PromoteError::SchedulerOnline);
    }

    git::ensure_direct_ref(&repo.root, &repo.target_ref).await?;
    git::ensure_direct_ref(&repo.root, &repo.primary_ref).await?;
    let target_oid = git::resolve_oid(&repo.root, &repo.target_ref).await?;
    let primary_oid = git::resolve_oid(&repo.root, &repo.primary_ref).await?;
    let (primary_checked_out, checked_out_worktree) =
        match git::ensure_ref_not_checked_out(&repo.root, &repo.primary_ref).await {
            Ok(()) => (false, None),
            Err(GitError::TargetRefCheckedOut { worktree_path, .. }) => (true, Some(worktree_path)),
            Err(err) => return Err(err.into()),
        };

    let reason = if primary_oid == target_oid {
        "already_up_to_date"
    } else if git::commit_is_ancestor(&repo.root, &primary_oid, &target_oid).await? {
        "preflight_ok"
    } else {
        "diverged_primary"
    };

    Ok(PromotePreflightOutcome {
        request_id: request_id.to_string(),
        repo_id: repo_id.to_owned(),
        primary_ref: repo.primary_ref.clone(),
        target_ref: repo.target_ref.clone(),
        primary_oid,
        target_oid,
        promoted: false,
        reason,
        primary_checked_out,
        checked_out_worktree,
    })
}

#[cfg(test)]
mod tests {
    use std::{fs, process::Command};

    use tempfile::tempdir;

    use super::*;

    fn git_cmd(cwd: &Path, args: &[&str]) -> String {
        let out = Command::new("git")
            .args(args)
            .current_dir(cwd)
            .env("GIT_AUTHOR_NAME", "Orch Test")
            .env("GIT_AUTHOR_EMAIL", "orch@example.com")
            .env("GIT_COMMITTER_NAME", "Orch Test")
            .env("GIT_COMMITTER_EMAIL", "orch@example.com")
            .output()
            .expect("run git");
        assert!(out.status.success(), "git {args:?} failed");
        String::from_utf8_lossy(&out.stdout).trim().to_owned()
    }

    fn setup_repo(dir: &Path) -> (std::path::PathBuf, std::path::PathBuf) {
        let repo = dir.join("repo");
        fs::create_dir_all(&repo).unwrap();
        git_cmd(&repo, &["init", "-b", "main"]);
        fs::write(repo.join("README.md"), "base\n").unwrap();
        git_cmd(&repo, &["add", "README.md"]);
        git_cmd(&repo, &["commit", "-m", "initial"]);
        git_cmd(
            &repo,
            &["update-ref", "refs/heads/orch/integration", "HEAD"],
        );
        let cfg_path = dir.join("orch.toml");
        let toml = format!(
            "schema_version = 1\n[runtime]\ndb_path = '{}'\nworktree_root = '{}'\nartifact_root = '{}'\n[workers.hydrogen]\ngateway_endpoint_env = 'ORCH_GEMLATCH_LOCAL_ENDPOINT'\n[workers.sol]\nmodel = 'gpt-5-codex'\ncredential_env = 'ORCH_SOL_CREDENTIAL'\n[repos.pilot]\nroot = '{}'\ntarget_ref = 'refs/heads/orch/integration'\n",
            dir.join("state/orch.sqlite3").to_string_lossy().replace('\\', "\\\\"),
            dir.join("state/wt").to_string_lossy().replace('\\', "\\\\"),
            dir.join("state/art").to_string_lossy().replace('\\', "\\\\"),
            repo.to_string_lossy().replace('\\', "\\\\"),
        );
        fs::write(&cfg_path, toml).unwrap();
        (repo, cfg_path)
    }

    #[test]
    fn request_id_uuid_validation() {
        assert!(parse_request_id("550e8400-e29b-41d4-a716-446655440000").is_ok());
        assert!(parse_request_id("not-a-uuid").is_err());
    }

    #[tokio::test]
    async fn preflight_reports_up_to_date_and_diverged_primary() {
        let dir = tempdir().unwrap();
        let (repo, cfg_path) = setup_repo(dir.path());
        let req = Uuid::new_v4();

        let same = preflight(&cfg_path, "pilot", req).await.unwrap();
        assert!(!same.promoted);
        assert_eq!(same.reason, "already_up_to_date");
        assert!(same.primary_checked_out);

        fs::write(repo.join("README.md"), "main diverged\n").unwrap();
        git_cmd(&repo, &["add", "README.md"]);
        git_cmd(&repo, &["commit", "-m", "diverge main"]);
        let diverged = preflight(&cfg_path, "pilot", req).await.unwrap();
        assert!(!diverged.promoted);
        assert_eq!(diverged.reason, "diverged_primary");
        assert_ne!(diverged.primary_oid, diverged.target_oid);
    }
}

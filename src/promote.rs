use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
    time::Duration,
};

use serde::Serialize;
use thiserror::Error;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::{
    config::{Config, ConfigError, ConfigurationOwner, RepoConfig},
    git::{self, GitError},
    platform::{run_command_in_job, CommandSpec, PlatformError, SingleInstanceGuard},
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
    #[serde(skip_serializing_if = "Option::is_none")]
    pub manual_command: Option<String>,
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    pub checks: BTreeMap<String, String>,
}

pub fn parse_request_id(raw: &str) -> Result<Uuid, PromoteError> {
    Ok(Uuid::parse_str(raw)?)
}

pub async fn preflight(
    config_path: &Path,
    repo_id: &str,
    request_id: Uuid,
) -> Result<PromotePreflightOutcome, PromoteError> {
    let (outcome, _, _, _guard) = preflight_inner(config_path, repo_id, request_id).await?;
    Ok(outcome)
}

pub async fn promote(
    config_path: &Path,
    repo_id: &str,
    request_id: Uuid,
) -> Result<PromotePreflightOutcome, PromoteError> {
    let (mut outcome, config, repo, _guard) =
        preflight_inner(config_path, repo_id, request_id).await?;
    if outcome.reason != "preflight_ok" {
        return Ok(outcome);
    }

    let wt_path = config
        .runtime
        .worktree_root
        .join(format!("_promote_{}", Uuid::new_v4().simple()));
    if let Err(err) = git::add_detached_worktree(&repo.root, &wt_path, &outcome.target_oid).await {
        git::remove_detached_worktree(&repo.root, &wt_path).await;
        return Err(err.into());
    }

    let result = run_promote_checks_and_advance(&config, &repo, &wt_path, &mut outcome).await;
    git::remove_detached_worktree(&repo.root, &wt_path).await;
    result?;
    Ok(outcome)
}

async fn run_promote_checks_and_advance(
    config: &Config,
    repo: &RepoConfig,
    wt_path: &Path,
    outcome: &mut PromotePreflightOutcome,
) -> Result<(), PromoteError> {
    let tracejit_bin = config
        .runtime
        .tracejit_bin
        .clone()
        .unwrap_or_else(|| PathBuf::from("tracejit"));
    let tracejit_args = ["check", "--workspace-root", ".", "--preset", "release"]
        .map(str::to_owned)
        .to_vec();
    if !run_promote_check(
        config,
        repo,
        wt_path,
        "tracejit",
        &tracejit_bin,
        tracejit_args,
        &mut outcome.checks,
    )
    .await
    {
        outcome.promoted = false;
        outcome.reason = "checks_failed";
        return Ok(());
    }

    for (check_id, argv) in &repo.checks {
        let Some((program, args)) = argv.split_first() else {
            outcome.checks.insert(check_id.clone(), "fail".to_owned());
            outcome.promoted = false;
            outcome.reason = "checks_failed";
            return Ok(());
        };
        if !run_promote_check(
            config,
            repo,
            wt_path,
            check_id,
            Path::new(program),
            args.to_vec(),
            &mut outcome.checks,
        )
        .await
        {
            outcome.promoted = false;
            outcome.reason = "checks_failed";
            return Ok(());
        }
    }

    match git::ensure_ref_not_checked_out(&repo.root, &repo.primary_ref).await {
        Ok(()) => {}
        Err(GitError::TargetRefCheckedOut { worktree_path, .. }) => {
            outcome.promoted = false;
            outcome.reason = "primary_checked_out";
            outcome.primary_checked_out = true;
            outcome.checked_out_worktree = Some(worktree_path);
            outcome.manual_command = Some(format_manual_command(&repo.root, &outcome.target_oid));
            return Ok(());
        }
        Err(err) => return Err(err.into()),
    }

    match git::update_ref_cas(
        &repo.root,
        &repo.primary_ref,
        &outcome.target_oid,
        &outcome.primary_oid,
    )
    .await
    {
        Ok(()) => {
            outcome.promoted = true;
            outcome.reason = "promoted";
            outcome.primary_oid = outcome.target_oid.clone();
            Ok(())
        }
        Err(err) => {
            if let Ok(current_oid) = git::resolve_oid(&repo.root, &repo.primary_ref).await {
                if current_oid != outcome.primary_oid {
                    outcome.promoted = false;
                    outcome.reason = "primary_changed";
                    outcome.primary_oid = current_oid;
                    return Ok(());
                }
            }
            Err(err.into())
        }
    }
}

async fn run_promote_check(
    config: &Config,
    repo: &RepoConfig,
    wt_path: &Path,
    check_id: &str,
    program: &Path,
    args: Vec<String>,
    checks: &mut BTreeMap<String, String>,
) -> bool {
    let mut spec = command_spec_for(program, args, wt_path);
    spec.env_allowlist = config.runtime.acceptance_env_allowlist.clone();
    if let Some(target_dir) = &repo.cargo_target_dir {
        spec.env.insert(
            "CARGO_TARGET_DIR".to_owned(),
            target_dir.to_string_lossy().into_owned(),
        );
    }
    let timeout = Duration::from_secs(config.runtime.validator_timeout_s);
    match run_command_in_job(spec, timeout, CancellationToken::new()).await {
        Ok(out) if out.success() => {
            checks.insert(check_id.to_owned(), "pass".to_owned());
            true
        }
        Ok(out) if out.timed_out => {
            checks.insert(check_id.to_owned(), "timeout".to_owned());
            false
        }
        Ok(out) if out.canceled => {
            checks.insert(check_id.to_owned(), "canceled".to_owned());
            false
        }
        Ok(out) if out.stdout_truncated || out.stderr_truncated => {
            checks.insert(check_id.to_owned(), "output_incomplete".to_owned());
            false
        }
        Ok(_) | Err(_) => {
            checks.insert(check_id.to_owned(), "fail".to_owned());
            false
        }
    }
}

fn command_spec_for(program: &Path, args: Vec<String>, cwd: &Path) -> CommandSpec {
    #[cfg(windows)]
    {
        if program
            .extension()
            .and_then(|ext| ext.to_str())
            .is_some_and(|ext| ext.eq_ignore_ascii_case("cmd") || ext.eq_ignore_ascii_case("bat"))
        {
            return CommandSpec::new_cmd_batch(program, args, cwd);
        }
    }
    CommandSpec::new(program, args, cwd)
}

fn format_manual_command(repo_root: &Path, target_oid: &str) -> String {
    let root = repo_root.to_string_lossy();
    if root.contains(' ') {
        format!("git -C \"{root}\" merge --ff-only {target_oid}")
    } else {
        format!("git -C {root} merge --ff-only {target_oid}")
    }
}

async fn preflight_inner(
    config_path: &Path,
    repo_id: &str,
    request_id: Uuid,
) -> Result<
    (
        PromotePreflightOutcome,
        Config,
        RepoConfig,
        SingleInstanceGuard,
    ),
    PromoteError,
> {
    let (config, owner) = ConfigurationOwner::load(config_path)?;
    let repo = config
        .repos
        .get(repo_id)
        .cloned()
        .ok_or_else(|| PromoteError::UnknownRepo(repo_id.to_owned()))?;
    let guard = SingleInstanceGuard::acquire(&config.runtime.db_path)?;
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

    Ok((
        PromotePreflightOutcome {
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
            manual_command: None,
            checks: BTreeMap::new(),
        },
        config,
        repo,
        guard,
    ))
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

    fn write_stub_script(dir: &Path, name: &str, exit_code: i32) -> std::path::PathBuf {
        #[cfg(windows)]
        {
            let path = dir.join(format!("{name}.cmd"));
            fs::write(&path, format!("@echo off\r\nexit /b {exit_code}\r\n")).unwrap();
            path
        }
        #[cfg(not(windows))]
        {
            use std::os::unix::fs::PermissionsExt;
            let path = dir.join(format!("{name}.sh"));
            fs::write(&path, format!("#!/bin/sh\nexit {exit_code}\n")).unwrap();
            let mut perms = fs::metadata(&path).unwrap().permissions();
            perms.set_mode(0o755);
            fs::set_permissions(&path, perms).unwrap();
            path
        }
    }

    fn write_promote_config(
        dir: &Path,
        repo: &Path,
        tracejit_bin: &Path,
        check_bin: &Path,
    ) -> std::path::PathBuf {
        let cfg_path = dir.join("orch.toml");
        let toml = format!(
            "schema_version = 1\n[runtime]\ndb_path = '{}'\nworktree_root = '{}'\nartifact_root = '{}'\ntracejit_bin = '{}'\n[workers.hydrogen]\ngateway_endpoint_env = 'ORCH_GEMLATCH_LOCAL_ENDPOINT'\n[workers.sol]\nmodel = 'gpt-5-codex'\ncredential_env = 'ORCH_SOL_CREDENTIAL'\n[repos.pilot]\nroot = '{}'\ntarget_ref = 'refs/heads/orch/integration'\n[repos.pilot.checks]\nsmoke = ['{}']\n",
            dir.join("state/orch.sqlite3")
                .to_string_lossy()
                .replace('\\', "\\\\"),
            dir.join("state/wt")
                .to_string_lossy()
                .replace('\\', "\\\\"),
            dir.join("state/art")
                .to_string_lossy()
                .replace('\\', "\\\\"),
            tracejit_bin.to_string_lossy().replace('\\', "\\\\"),
            repo.to_string_lossy().replace('\\', "\\\\"),
            check_bin.to_string_lossy().replace('\\', "\\\\"),
        );
        fs::write(&cfg_path, toml).unwrap();
        cfg_path
    }

    fn assert_no_promote_worktrees(dir: &Path) {
        let wt_root = dir.join("state/wt");
        if wt_root.exists() {
            let leftover: Vec<_> = fs::read_dir(&wt_root)
                .unwrap()
                .filter_map(|e| e.ok())
                .filter(|e| e.file_name().to_string_lossy().starts_with("_promote_"))
                .collect();
            assert!(
                leftover.is_empty(),
                "leftover promote worktrees: {leftover:?}"
            );
        }
    }

    #[tokio::test]
    async fn promote_fast_forwards_when_primary_not_checked_out() {
        let dir = tempdir().unwrap();
        let (repo, _) = setup_repo(dir.path());
        git_cmd(&repo, &["checkout", "--detach", "HEAD"]);
        fs::write(repo.join("README.md"), "candidate\n").unwrap();
        git_cmd(&repo, &["add", "README.md"]);
        git_cmd(&repo, &["commit", "-m", "candidate"]);
        let target_oid = git_cmd(&repo, &["rev-parse", "HEAD"]);
        git_cmd(
            &repo,
            &["update-ref", "refs/heads/orch/integration", &target_oid],
        );

        let tj = write_stub_script(dir.path(), "tj_ok", 0);
        let chk = write_stub_script(dir.path(), "chk_ok", 0);
        let cfg_path = write_promote_config(dir.path(), &repo, &tj, &chk);

        let out = promote(&cfg_path, "pilot", Uuid::new_v4()).await.unwrap();
        assert!(out.promoted);
        assert_eq!(out.reason, "promoted");
        assert_eq!(out.primary_oid, target_oid);
        assert_eq!(
            git_cmd(&repo, &["rev-parse", "refs/heads/main"]),
            target_oid
        );
        assert_eq!(out.checks.get("tracejit").map(String::as_str), Some("pass"));
        assert_eq!(out.checks.get("smoke").map(String::as_str), Some("pass"));
        assert_no_promote_worktrees(dir.path());
    }

    #[tokio::test]
    async fn promote_refuses_overwrite_when_primary_checked_out() {
        let dir = tempdir().unwrap();
        let (repo, _) = setup_repo(dir.path());
        let base_oid = git_cmd(&repo, &["rev-parse", "refs/heads/main"]);
        git_cmd(&repo, &["checkout", "--detach", "HEAD"]);
        fs::write(repo.join("README.md"), "candidate\n").unwrap();
        git_cmd(&repo, &["add", "README.md"]);
        git_cmd(&repo, &["commit", "-m", "candidate"]);
        let target_oid = git_cmd(&repo, &["rev-parse", "HEAD"]);
        git_cmd(
            &repo,
            &["update-ref", "refs/heads/orch/integration", &target_oid],
        );
        git_cmd(&repo, &["checkout", "main"]);

        let tj = write_stub_script(dir.path(), "tj_ok", 0);
        let chk = write_stub_script(dir.path(), "chk_ok", 0);
        let cfg_path = write_promote_config(dir.path(), &repo, &tj, &chk);

        let out = promote(&cfg_path, "pilot", Uuid::new_v4()).await.unwrap();
        assert!(!out.promoted);
        assert_eq!(out.reason, "primary_checked_out");
        assert!(out.primary_checked_out);
        let manual = out.manual_command.as_deref().unwrap();
        assert!(manual.contains("merge --ff-only"));
        assert!(manual.contains(&target_oid));
        assert_eq!(git_cmd(&repo, &["rev-parse", "refs/heads/main"]), base_oid);
        assert_no_promote_worktrees(dir.path());
    }

    #[tokio::test]
    async fn promote_rejects_diverged_primary_without_mutating() {
        let dir = tempdir().unwrap();
        let (repo, _) = setup_repo(dir.path());
        git_cmd(&repo, &["checkout", "--detach", "HEAD"]);
        fs::write(repo.join("README.md"), "candidate\n").unwrap();
        git_cmd(&repo, &["add", "README.md"]);
        git_cmd(&repo, &["commit", "-m", "candidate"]);
        git_cmd(
            &repo,
            &["update-ref", "refs/heads/orch/integration", "HEAD"],
        );
        git_cmd(&repo, &["checkout", "main"]);
        fs::write(repo.join("README.md"), "diverged\n").unwrap();
        git_cmd(&repo, &["add", "README.md"]);
        git_cmd(&repo, &["commit", "-m", "diverge main"]);
        let main_oid = git_cmd(&repo, &["rev-parse", "refs/heads/main"]);

        let tj = write_stub_script(dir.path(), "tj_ok", 0);
        let chk = write_stub_script(dir.path(), "chk_ok", 0);
        let cfg_path = write_promote_config(dir.path(), &repo, &tj, &chk);

        let out = promote(&cfg_path, "pilot", Uuid::new_v4()).await.unwrap();
        assert!(!out.promoted);
        assert_eq!(out.reason, "diverged_primary");
        assert_eq!(git_cmd(&repo, &["rev-parse", "refs/heads/main"]), main_oid);
        assert_no_promote_worktrees(dir.path());
    }

    #[tokio::test]
    async fn promote_rejects_when_tracejit_or_repo_checks_fail() {
        let dir = tempdir().unwrap();
        let (repo, _) = setup_repo(dir.path());
        let base_oid = git_cmd(&repo, &["rev-parse", "refs/heads/main"]);
        git_cmd(&repo, &["checkout", "--detach", "HEAD"]);
        fs::write(repo.join("README.md"), "candidate\n").unwrap();
        git_cmd(&repo, &["add", "README.md"]);
        git_cmd(&repo, &["commit", "-m", "candidate"]);
        git_cmd(
            &repo,
            &["update-ref", "refs/heads/orch/integration", "HEAD"],
        );

        let tj_fail = write_stub_script(dir.path(), "tj_fail", 1);
        let chk_ok = write_stub_script(dir.path(), "chk_ok", 0);
        let cfg_fail_tj = write_promote_config(dir.path(), &repo, &tj_fail, &chk_ok);
        let out_tj = promote(&cfg_fail_tj, "pilot", Uuid::new_v4())
            .await
            .unwrap();
        assert!(!out_tj.promoted);
        assert_eq!(out_tj.reason, "checks_failed");
        assert_eq!(
            out_tj.checks.get("tracejit").map(String::as_str),
            Some("fail")
        );
        assert_eq!(git_cmd(&repo, &["rev-parse", "refs/heads/main"]), base_oid);
        assert_no_promote_worktrees(dir.path());

        let tj_ok = write_stub_script(dir.path(), "tj_ok", 0);
        let chk_fail = write_stub_script(dir.path(), "chk_fail", 1);
        let cfg_fail_chk = write_promote_config(dir.path(), &repo, &tj_ok, &chk_fail);
        let out_chk = promote(&cfg_fail_chk, "pilot", Uuid::new_v4())
            .await
            .unwrap();
        assert!(!out_chk.promoted);
        assert_eq!(out_chk.reason, "checks_failed");
        assert_eq!(
            out_chk.checks.get("tracejit").map(String::as_str),
            Some("pass")
        );
        assert_eq!(
            out_chk.checks.get("smoke").map(String::as_str),
            Some("fail")
        );
        assert_eq!(git_cmd(&repo, &["rev-parse", "refs/heads/main"]), base_oid);
        assert_no_promote_worktrees(dir.path());
    }

    enum StubDirt {
        Clean,
        ModifyTracked,
        Untracked,
    }

    fn write_git_clean_stub(dir: &Path, name: &str, dirt: StubDirt) -> std::path::PathBuf {
        #[cfg(windows)]
        {
            let path = dir.join(format!("{name}.cmd"));
            let mutate = match dirt {
                StubDirt::Clean => "",
                StubDirt::ModifyTracked => "echo dirty>>README.md\r\n",
                StubDirt::Untracked => "echo extra>untracked.txt\r\n",
            };
            let script = format!(
                "@echo off\r\n{mutate}for /f \"delims=\" %%i in ('git status --porcelain') do exit /b 1\r\ngit ls-files --eol -- README.md | findstr /r \"i/lf.*w/lf\" >nul || exit /b 1\r\nexit /b 0\r\n"
            );
            fs::write(&path, script).unwrap();
            path
        }
        #[cfg(not(windows))]
        {
            use std::os::unix::fs::PermissionsExt;
            let path = dir.join(format!("{name}.sh"));
            let mutate = match dirt {
                StubDirt::Clean => "",
                StubDirt::ModifyTracked => "echo dirty >> README.md\n",
                StubDirt::Untracked => "echo extra > untracked.txt\n",
            };
            let script = format!(
                "#!/bin/sh\n{mutate}if [ -n \"$(git status --porcelain)\" ]; then exit 1; fi\ngit ls-files --eol -- README.md | grep -q 'i/lf.*w/lf' || exit 1\nexit 0\n"
            );
            fs::write(&path, script).unwrap();
            let mut perms = fs::metadata(&path).unwrap().permissions();
            perms.set_mode(0o755);
            fs::set_permissions(&path, perms).unwrap();
            path
        }
    }

    #[tokio::test]
    async fn promote_normalizes_autocrlf_worktree_index_and_still_rejects_real_dirt() {
        let dir = tempdir().unwrap();
        let (repo, _) = setup_repo(dir.path());
        git_cmd(&repo, &["config", "core.autocrlf", "true"]);
        let base_oid = git_cmd(&repo, &["rev-parse", "refs/heads/main"]);
        git_cmd(&repo, &["checkout", "--detach", "HEAD"]);
        fs::write(repo.join("README.md"), "candidate\r\n").unwrap();
        git_cmd(&repo, &["add", "README.md"]);
        git_cmd(&repo, &["commit", "-m", "candidate"]);
        let target_oid = git_cmd(&repo, &["rev-parse", "HEAD"]);
        git_cmd(
            &repo,
            &["update-ref", "refs/heads/orch/integration", &target_oid],
        );

        let chk_ok = write_stub_script(dir.path(), "chk_ok", 0);
        let tj_dirty = write_git_clean_stub(dir.path(), "tj_dirty", StubDirt::ModifyTracked);
        let cfg_dirty = write_promote_config(dir.path(), &repo, &tj_dirty, &chk_ok);
        let out_dirty = promote(&cfg_dirty, "pilot", Uuid::new_v4()).await.unwrap();
        assert!(!out_dirty.promoted);
        assert_eq!(out_dirty.reason, "checks_failed");
        assert_eq!(
            out_dirty.checks.get("tracejit").map(String::as_str),
            Some("fail")
        );
        assert_eq!(git_cmd(&repo, &["rev-parse", "refs/heads/main"]), base_oid);
        assert_no_promote_worktrees(dir.path());

        let tj_untracked = write_git_clean_stub(dir.path(), "tj_untracked", StubDirt::Untracked);
        let cfg_untracked = write_promote_config(dir.path(), &repo, &tj_untracked, &chk_ok);
        let out_untracked = promote(&cfg_untracked, "pilot", Uuid::new_v4())
            .await
            .unwrap();
        assert!(!out_untracked.promoted);
        assert_eq!(out_untracked.reason, "checks_failed");
        assert_eq!(
            out_untracked.checks.get("tracejit").map(String::as_str),
            Some("fail")
        );
        assert_eq!(git_cmd(&repo, &["rev-parse", "refs/heads/main"]), base_oid);
        assert_no_promote_worktrees(dir.path());

        let tj_clean = write_git_clean_stub(dir.path(), "tj_clean", StubDirt::Clean);
        let cfg_clean = write_promote_config(dir.path(), &repo, &tj_clean, &chk_ok);
        let out_clean = promote(&cfg_clean, "pilot", Uuid::new_v4()).await.unwrap();
        assert!(out_clean.promoted);
        assert_eq!(out_clean.reason, "promoted");
        assert_eq!(
            git_cmd(&repo, &["rev-parse", "refs/heads/main"]),
            target_oid
        );
        assert_no_promote_worktrees(dir.path());
    }
}

use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::Duration,
};

use serde::{Deserialize, Serialize};
use thiserror::Error;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::{
    config::Config,
    domain::{Access, CleanupAction, CleanupState, DiffSummary, FinalizeAction, FinalizeState},
    platform::{directory_identity, run_command_in_job, CommandOutput, CommandSpec, PlatformError},
    scheduler::{AcceptanceRunner, BoxFuture, FinalizeHandler, FinalizeOutcome},
    store::{
        GraphDecisionBinding, GraphRecord, NewFinalizationRecord, Store, StoreError, TaskRecord,
        WorktreeRecord,
    },
};

pub(crate) use phase2::ensure_direct_ref;
pub use phase2::INTEGRATION_REF;
pub(crate) use phase2::{
    align_baseline, commit_is_ancestor, committed_diff, identify_repo, inspect_repo, is_adhoc_ref,
    seed_adhoc_ref, update_ref_cas, verify_whitespace, ZERO_OID,
};
use phase2::{git_output, run_git_exact};

const GIT_TIMEOUT: Duration = Duration::from_secs(120);
const ORCH_GIT_AUTHOR_NAME: &str = "OrchRuntime";
const ORCH_GIT_AUTHOR_EMAIL: &str = "orch@local.invalid";

#[derive(Debug, Error)]
pub enum GitError {
    #[error("platform error: {0}")]
    Platform(#[from] PlatformError),
    #[error("store error: {0}")]
    Store(#[from] StoreError),
    #[error("io error: {0}")]
    Io(#[from] std::io::Error),
    #[error("git command failed ({args}): {detail}")]
    CommandFailed { args: String, detail: String },
    #[error("invalid OID: {0}")]
    InvalidOid(String),
    #[error("target ref {target_ref} is checked out in worktree {worktree_path}")]
    TargetRefCheckedOut {
        target_ref: String,
        worktree_path: String,
    },
    #[error("invalid task worktree path or id: {0}")]
    InvalidPath(String),
    #[error("unknown repository: {0}")]
    UnknownRepo(String),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ChangeKind {
    Committed,
    Staged,
    Unstaged,
    Untracked,
    Ignored,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ChangedPath {
    pub path: String,
    pub old_path: Option<String>,
    pub kind: ChangeKind,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct FrozenCandidate {
    pub candidate_oid: String,
    pub diff_stats: DiffSummary,
    pub diff_text: String,
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct ReconcileReport {
    pub reconciled_merged: u64,
    pub reconciled_reverted: u64,
    pub needs_manual_review: u64,
}

fn git_identity_env() -> BTreeMap<String, String> {
    BTreeMap::from([
        (
            "GIT_AUTHOR_NAME".to_owned(),
            ORCH_GIT_AUTHOR_NAME.to_owned(),
        ),
        (
            "GIT_AUTHOR_EMAIL".to_owned(),
            ORCH_GIT_AUTHOR_EMAIL.to_owned(),
        ),
        (
            "GIT_COMMITTER_NAME".to_owned(),
            ORCH_GIT_AUTHOR_NAME.to_owned(),
        ),
        (
            "GIT_COMMITTER_EMAIL".to_owned(),
            ORCH_GIT_AUTHOR_EMAIL.to_owned(),
        ),
        ("GIT_TERMINAL_PROMPT".to_owned(), "0".to_owned()),
    ])
}

pub(crate) async fn run_git(
    cwd: &Path,
    args: Vec<String>,
    with_identity: bool,
) -> Result<Vec<u8>, GitError> {
    let out = git_output(cwd, &args, with_identity).await?;
    if !out.success() {
        return Err(git_failure(&args, &out));
    }
    Ok(out.stdout)
}

fn git_failure(args: &[String], out: &CommandOutput) -> GitError {
    let stderr = String::from_utf8_lossy(&out.stderr).trim().to_owned();
    let stdout = String::from_utf8_lossy(&out.stdout).trim().to_owned();
    let detail = if stderr.is_empty() { stdout } else { stderr };
    GitError::CommandFailed {
        args: args.join(" "),
        detail,
    }
}

pub fn is_valid_oid(oid: &str) -> bool {
    oid.len() == 40 && oid.bytes().all(|b| b.is_ascii_hexdigit())
}

pub async fn resolve_oid(repo_root: &Path, rev: &str) -> Result<String, GitError> {
    let stdout = run_git(
        repo_root,
        vec![
            "rev-parse".to_owned(),
            "--verify".to_owned(),
            rev.to_owned(),
        ],
        false,
    )
    .await?;
    let oid = String::from_utf8_lossy(&stdout).trim().to_owned();
    if !is_valid_oid(&oid) {
        return Err(GitError::InvalidOid(oid));
    }
    Ok(oid)
}

pub async fn ensure_ref_not_checked_out(
    repo_root: &Path,
    target_ref: &str,
) -> Result<(), GitError> {
    let stdout = run_git_exact(
        repo_root,
        vec![
            "worktree".to_owned(),
            "list".to_owned(),
            "--porcelain".to_owned(),
        ],
    )
    .await?;
    let text = String::from_utf8_lossy(&stdout);
    let mut current_wt = String::new();
    for line in text.lines() {
        if let Some(wt) = line.strip_prefix("worktree ") {
            current_wt = wt.trim().to_owned();
        } else if let Some(branch) = line.strip_prefix("branch ") {
            if branch.trim() == target_ref {
                return Err(GitError::TargetRefCheckedOut {
                    target_ref: target_ref.to_owned(),
                    worktree_path: current_wt,
                });
            }
        } else if line.trim().is_empty() {
            current_wt.clear();
        }
    }
    Ok(())
}

pub(crate) fn task_worktree_location(
    worktree_root: &Path,
    task_id: &str,
) -> Result<(String, PathBuf), GitError> {
    if task_id.is_empty()
        || task_id.contains(['/', '\\', ':', '\0'])
        || task_id == "."
        || task_id == ".."
    {
        return Err(GitError::InvalidPath(task_id.to_owned()));
    }
    Ok((format!("orch/{task_id}"), worktree_root.join(task_id)))
}

pub async fn git_add_task_worktree(
    repo_root: &Path,
    worktree_root: &Path,
    task_id: &str,
    base_oid: &str,
) -> Result<(String, PathBuf), GitError> {
    let (branch_name, worktree_path) = task_worktree_location(worktree_root, task_id)?;
    if !is_valid_oid(base_oid) {
        return Err(GitError::InvalidOid(base_oid.to_owned()));
    }

    fs::create_dir_all(worktree_root)?;

    run_git(
        repo_root,
        vec![
            "worktree".to_owned(),
            "add".to_owned(),
            "-b".to_owned(),
            branch_name.clone(),
            worktree_path.to_string_lossy().into_owned(),
            base_oid.to_owned(),
        ],
        false,
    )
    .await?;

    Ok((branch_name, worktree_path))
}

pub(crate) async fn add_detached_worktree(
    repo_root: &Path,
    worktree_path: &Path,
    oid: &str,
) -> Result<(), GitError> {
    if !is_valid_oid(oid) {
        return Err(GitError::InvalidOid(oid.to_owned()));
    }
    if let Some(parent) = worktree_path.parent() {
        fs::create_dir_all(parent)?;
    }
    run_git(
        repo_root,
        vec![
            "-c".to_owned(),
            "core.autocrlf=false".to_owned(),
            "worktree".to_owned(),
            "add".to_owned(),
            "--detach".to_owned(),
            worktree_path.to_string_lossy().into_owned(),
            oid.to_owned(),
        ],
        false,
    )
    .await?;
    Ok(())
}

pub(crate) async fn remove_detached_worktree(repo_root: &Path, worktree_path: &Path) {
    if worktree_path.exists() {
        let _ = run_git(
            repo_root,
            vec![
                "worktree".to_owned(),
                "remove".to_owned(),
                "--force".to_owned(),
                worktree_path.to_string_lossy().into_owned(),
            ],
            false,
        )
        .await;
    }
    if worktree_path.exists() {
        let _ = fs::remove_dir_all(worktree_path);
    }
    let _ = run_git(
        repo_root,
        vec!["worktree".to_owned(), "prune".to_owned()],
        false,
    )
    .await;
}

pub async fn create_task_worktree(
    store: &mut Store,
    repo_root: &Path,
    worktree_root: &Path,
    repo_id: &str,
    task_id: &str,
    base_oid: &str,
) -> Result<PathBuf, GitError> {
    let (branch_name, worktree_path) =
        git_add_task_worktree(repo_root, worktree_root, task_id, base_oid).await?;
    store.register_worktree(task_id, repo_id, &branch_name, &worktree_path, base_oid)?;
    Ok(worktree_path)
}

pub async fn collect_changed_paths(
    worktree_path: &Path,
    base_oid: &str,
) -> Result<Vec<ChangedPath>, GitError> {
    let mut out = Vec::new();

    let committed = run_git(
        worktree_path,
        vec![
            "diff".to_owned(),
            "--name-status".to_owned(),
            "-z".to_owned(),
            "-M".to_owned(),
            base_oid.to_owned(),
            "HEAD".to_owned(),
        ],
        false,
    )
    .await?;
    parse_name_status_z(&committed, ChangeKind::Committed, &mut out);

    let staged = run_git(
        worktree_path,
        vec![
            "diff".to_owned(),
            "--cached".to_owned(),
            "--name-status".to_owned(),
            "-z".to_owned(),
            "-M".to_owned(),
        ],
        false,
    )
    .await?;
    parse_name_status_z(&staged, ChangeKind::Staged, &mut out);

    let unstaged = run_git(
        worktree_path,
        vec![
            "diff".to_owned(),
            "--name-status".to_owned(),
            "-z".to_owned(),
            "-M".to_owned(),
        ],
        false,
    )
    .await?;
    parse_name_status_z(&unstaged, ChangeKind::Unstaged, &mut out);

    let untracked = run_git(
        worktree_path,
        vec![
            "ls-files".to_owned(),
            "--others".to_owned(),
            "--exclude-standard".to_owned(),
            "-z".to_owned(),
        ],
        false,
    )
    .await?;
    parse_nul_paths(&untracked, ChangeKind::Untracked, &mut out);

    let ignored = run_git(
        worktree_path,
        vec![
            "ls-files".to_owned(),
            "--others".to_owned(),
            "--ignored".to_owned(),
            "--exclude-standard".to_owned(),
            "-z".to_owned(),
        ],
        false,
    )
    .await?;
    parse_nul_paths(&ignored, ChangeKind::Ignored, &mut out);

    Ok(out)
}

fn parse_name_status_z(bytes: &[u8], kind: ChangeKind, out: &mut Vec<ChangedPath>) {
    let mut parts = bytes
        .split(|&b| b == 0)
        .filter(|s| !s.is_empty())
        .map(|s| String::from_utf8_lossy(s).into_owned());
    while let Some(status) = parts.next() {
        if status.starts_with('R') || status.starts_with('C') {
            if let (Some(old_path), Some(new_path)) = (parts.next(), parts.next()) {
                out.push(ChangedPath {
                    path: new_path,
                    old_path: Some(old_path),
                    kind,
                });
            }
        } else if let Some(path) = parts.next() {
            out.push(ChangedPath {
                path,
                old_path: None,
                kind,
            });
        }
    }
}

fn parse_nul_paths(bytes: &[u8], kind: ChangeKind, out: &mut Vec<ChangedPath>) {
    for part in bytes.split(|&b| b == 0).filter(|s| !s.is_empty()) {
        out.push(ChangedPath {
            path: String::from_utf8_lossy(part).into_owned(),
            old_path: None,
            kind,
        });
    }
}

pub async fn compute_diff_stats(
    worktree_path: &Path,
    base_oid: &str,
    target_rev: Option<&str>,
) -> Result<DiffSummary, GitError> {
    let mut args = vec![
        "diff".to_owned(),
        "--numstat".to_owned(),
        "-z".to_owned(),
        "-M".to_owned(),
        base_oid.to_owned(),
    ];
    if let Some(rev) = target_rev {
        args.push(rev.to_owned());
    }
    let stdout = run_git(worktree_path, args, false).await?;
    Ok(parse_numstat_z(&stdout))
}

fn parse_numstat_z(bytes: &[u8]) -> DiffSummary {
    let mut tokens = bytes.split(|&b| b == 0).peekable();
    let mut files: u64 = 0;
    let mut added: u64 = 0;
    let mut deleted: u64 = 0;

    while let Some(raw) = tokens.next() {
        if raw.is_empty() {
            continue;
        }
        let line = String::from_utf8_lossy(raw);
        let mut fields = line.splitn(3, '\t');
        let (Some(add_str), Some(del_str), Some(path_part)) =
            (fields.next(), fields.next(), fields.next())
        else {
            continue;
        };
        if path_part.is_empty() {
            // Rename/copy entry in -z mode: followed by old_path\0new_path\0
            let _ = tokens.next();
            let _ = tokens.next();
        }
        files += 1;
        if add_str != "-" {
            added += add_str.parse::<u64>().unwrap_or(0);
        }
        if del_str != "-" {
            deleted += del_str.parse::<u64>().unwrap_or(0);
        }
    }

    let net_lines =
        i64::try_from(added).unwrap_or(i64::MAX) - i64::try_from(deleted).unwrap_or(i64::MAX);
    DiffSummary {
        files,
        added,
        deleted,
        net_lines,
    }
}

pub async fn freeze_candidate_commit(
    worktree_path: &Path,
    base_oid: &str,
    task_id: &str,
) -> Result<FrozenCandidate, GitError> {
    let status = run_git(
        worktree_path,
        vec!["status".to_owned(), "--porcelain".to_owned()],
        false,
    )
    .await?;
    if !status.is_empty() {
        run_git(
            worktree_path,
            vec!["add".to_owned(), "-A".to_owned()],
            false,
        )
        .await?;
        run_git(
            worktree_path,
            vec![
                "commit".to_owned(),
                "-m".to_owned(),
                format!("orch: freeze candidate for {task_id}"),
            ],
            true,
        )
        .await?;
    }

    let candidate_oid = resolve_oid(worktree_path, "HEAD").await?;
    let diff_stats = compute_diff_stats(worktree_path, base_oid, Some(&candidate_oid)).await?;
    let diff_bytes = run_git(
        worktree_path,
        vec![
            "diff".to_owned(),
            base_oid.to_owned(),
            candidate_oid.clone(),
        ],
        false,
    )
    .await?;
    let diff_text = String::from_utf8_lossy(&diff_bytes).into_owned();

    Ok(FrozenCandidate {
        candidate_oid,
        diff_stats,
        diff_text,
    })
}

pub async fn remove_task_worktree(
    repo_root: &Path,
    worktree_root: &Path,
    worktree_path: &Path,
    task_id: &str,
) -> CleanupState {
    cleanup_result(
        remove_owned_worktree(
            repo_root,
            worktree_root,
            worktree_path,
            task_id,
            None,
            None,
            |_| Ok(()),
        )
        .await,
    )
}

#[derive(Deserialize, Eq, PartialEq, Serialize)]
struct WorktreeCleanupEvidence {
    directory_id: String,
    repo_identity: String,
    branch_oid: String,
    git_file: String,
}

// A failed Git removal can leave protected build directories behind. Check
// that we can enumerate the entire remainder before deleting any siblings.
// This is a preflight only. A concurrent change can still make removal fail.
fn check_detached_tree(root: &Path) -> Result<(), GitError> {
    let mut pending = vec![root.to_owned()];
    while let Some(dir) = pending.pop() {
        for entry in fs::read_dir(dir)? {
            let entry = entry?;
            let metadata = entry.metadata()?;
            #[cfg(windows)]
            let link = {
                use std::os::windows::fs::MetadataExt;
                use windows_sys::Win32::Storage::FileSystem::FILE_ATTRIBUTE_REPARSE_POINT;
                metadata.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT != 0
            };
            #[cfg(not(windows))]
            let link = metadata.is_symlink();
            if link {
                return Err(GitError::InvalidPath(entry.path().display().to_string()));
            }
            if metadata.is_dir() {
                pending.push(entry.path());
            }
        }
    }
    Ok(())
}

async fn remove_owned_worktree(
    repo_root: &Path,
    worktree_root: &Path,
    worktree_path: &Path,
    task_id: &str,
    recorded_head: Option<&str>,
    evidence: Option<&WorktreeCleanupEvidence>,
    save_evidence: impl FnOnce(&WorktreeCleanupEvidence) -> Result<(), StoreError>,
) -> Result<(), GitError> {
    let (branch, expected_path) = task_worktree_location(worktree_root, task_id)?;
    let path_identity = normalize_cmp_path(worktree_path);
    let invalid_path = || GitError::InvalidPath(worktree_path.display().to_string());
    let exists = worktree_path.try_exists()?;
    if path_identity != normalize_cmp_path(&expected_path)
        || !is_strictly_within_root(worktree_root, worktree_path)
        || fs::symlink_metadata(worktree_path).is_ok_and(|m| m.is_symlink())
    {
        return Err(invalid_path());
    }
    if exists
        && normalize_cmp_path(&fs::canonicalize(worktree_path)?)
            != normalize_cmp_path(&fs::canonicalize(worktree_root)?.join(task_id))
    {
        return Err(invalid_path());
    }

    let branch_ref = format!("refs/heads/{branch}");
    let entries = run_git_exact(
        repo_root,
        ["worktree", "list", "--porcelain", "-z"]
            .map(str::to_owned)
            .to_vec(),
    )
    .await?;
    let entries = std::str::from_utf8(&entries).map_err(|_| invalid_path())?;
    let canonical_identity = fs::canonicalize(worktree_path)
        .ok()
        .map(|p| normalize_cmp_path(&p));
    let mut matching = entries.split("\0\0").enumerate().filter(|(_, entry)| {
        entry
            .split('\0')
            .next()
            .and_then(|line| line.strip_prefix("worktree "))
            .is_some_and(|path| {
                let raw_p = Path::new(path);
                let norm = normalize_cmp_path(raw_p);
                norm == path_identity
                    || canonical_identity.as_deref().is_some_and(|canon| {
                        norm == canon
                            || fs::canonicalize(raw_p)
                                .ok()
                                .is_some_and(|cp| normalize_cmp_path(&cp) == canon)
                    })
            })
    });
    let git_file = worktree_path.join(".git");
    let mut expected_oid = evidence
        .map(|saved| saved.branch_oid.as_str())
        .or(recorded_head);
    if let Some((index, entry)) = matching.next() {
        let attributes = || entry.split('\0');
        let oid = attributes()
            .find_map(|line| line.strip_prefix("HEAD "))
            .filter(|oid| is_valid_oid(oid))
            .ok_or_else(invalid_path)?;
        if index == 0
            || matching.next().is_some()
            || !attributes().any(|line| line.strip_prefix("branch ") == Some(branch_ref.as_str()))
            || attributes().any(|line| line == "locked" || line.starts_with("locked "))
            || evidence.is_some_and(|saved| saved.branch_oid != oid)
        {
            return Err(invalid_path());
        }
        expected_oid = Some(oid);
        if exists {
            let repo = identify_repo(repo_root).await?;
            let current = WorktreeCleanupEvidence {
                directory_id: directory_identity(worktree_path)?,
                repo_identity: repo.identity,
                branch_oid: oid.to_owned(),
                git_file: fs::read_to_string(&git_file)?,
            };
            if identify_repo(worktree_path).await?.identity != current.repo_identity
                || evidence.is_some_and(|saved| saved != &current)
            {
                return Err(invalid_path());
            }
            // Check access after ownership is established, before Git may
            // partially remove a tree with an inaccessible or linked child.
            check_detached_tree(worktree_path)?;
            if evidence.is_none() {
                // Git can drop its registration even when a Windows handle
                // keeps part of the directory on disk.
                save_evidence(&current)?;
            }
        }
        run_git(
            repo_root,
            vec![
                "worktree".to_owned(),
                "remove".to_owned(),
                "--force".to_owned(),
                worktree_path.to_string_lossy().into_owned(),
            ],
            false,
        )
        .await?;
    } else if let Some(saved) = evidence {
        if identify_repo(repo_root).await?.identity != saved.repo_identity {
            return Err(invalid_path());
        }
        if exists {
            if directory_identity(worktree_path)? != saved.directory_id {
                return Err(invalid_path());
            }
            match fs::read_to_string(&git_file) {
                Ok(contents) if contents == saved.git_file => {}
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
                _ => return Err(invalid_path()),
            }
            check_detached_tree(worktree_path)?;
            fs::remove_dir_all(worktree_path)?;
        }
    } else if exists {
        return Err(invalid_path());
    }
    if worktree_path.try_exists()? {
        return Err(invalid_path());
    }

    let args = ["show-ref", "--verify", "--quiet", &branch_ref].map(str::to_owned);
    let reference = git_output(repo_root, &args, false).await?;
    if !reference.success() {
        return if reference.exit_code == Some(1)
            && !reference.timed_out
            && !reference.canceled
            && reference.stderr.is_empty()
        {
            Ok(())
        } else {
            Err(git_failure(&args, &reference))
        };
    }
    ensure_direct_ref(repo_root, &branch_ref).await?;
    let oid = resolve_oid(repo_root, &branch_ref).await?;
    if expected_oid.is_some_and(|expected| oid != expected) {
        return Err(GitError::InvalidOid(oid));
    }
    ensure_ref_not_checked_out(repo_root, &branch_ref).await?;
    run_git(
        repo_root,
        ["update-ref", "--no-deref", "-d", &branch_ref, &oid]
            .map(str::to_owned)
            .to_vec(),
        false,
    )
    .await?;
    Ok(())
}

fn cleanup_result(result: Result<(), GitError>) -> CleanupState {
    if let Err(err) = result {
        tracing::debug!(%err, "task worktree cleanup pending");
        CleanupState::CleanupPending
    } else {
        CleanupState::Removed
    }
}

fn normalize_cmp_path(p: &Path) -> String {
    let s = p.to_string_lossy().replace('/', "\\");
    let stripped = s
        .strip_prefix(r"\\?\UNC\")
        .map(|rest| format!(r"\\{rest}"))
        .or_else(|| s.strip_prefix(r"\\?\").map(str::to_owned))
        .unwrap_or(s);
    stripped.to_lowercase()
}

fn is_strictly_within_root(root: &Path, candidate: &Path) -> bool {
    let Ok(abs_root) = fs::canonicalize(root).or_else(|_| std::path::absolute(root)) else {
        return false;
    };
    let Ok(abs_cand) = fs::canonicalize(candidate).or_else(|_| std::path::absolute(candidate))
    else {
        return false;
    };
    let r = normalize_cmp_path(&abs_root);
    let c = normalize_cmp_path(&abs_cand);
    if r == c {
        return false;
    }
    let prefix = if r.ends_with('\\') {
        r
    } else {
        format!("{r}\\")
    };
    c.starts_with(&prefix)
}

pub async fn cleanup_task_worktree_guarded(
    store: &Arc<Mutex<Store>>,
    config: &Config,
    task_id: &str,
) -> CleanupState {
    let key = format!("task_worktree_cleanup:{task_id}");
    let (wt, repo_cfg, saved) = {
        let Ok(mut guard) = store.lock() else {
            return CleanupState::CleanupPending;
        };
        if guard.has_active_read_leases(task_id).unwrap_or(true) {
            let _ = guard.update_worktree_cleanup(task_id, CleanupState::CleanupPending, None);
            return CleanupState::CleanupPending;
        }
        let wt = match guard.get_task_worktree(task_id) {
            Ok(Some(wt)) => wt,
            Ok(None) => return CleanupState::Removed,
            Err(_) => return CleanupState::CleanupPending,
        };
        let Ok(repo) = guard.resolve_repo_config(&wt.repo_id) else {
            return CleanupState::CleanupPending;
        };
        let Ok(saved) = guard.get_runtime_kv(&key) else {
            return CleanupState::CleanupPending;
        };
        (wt, repo, saved)
    };
    let state = cleanup_recorded_worktree(config, &repo_cfg.root, &wt, saved.as_deref(), |value| {
        store
            .lock()
            .expect("store lock")
            .set_runtime_kv(&key, Some(value))
    })
    .await;
    if let Ok(mut guard) = store.lock() {
        let _ = guard.update_worktree_cleanup(task_id, state, None);
        if state == CleanupState::Removed {
            let _ = guard.set_runtime_kv(&key, None);
        }
    }
    state
}

async fn cleanup_recorded_worktree(
    config: &Config,
    repo_root: &Path,
    worktree: &WorktreeRecord,
    saved: Option<&str>,
    persist: impl FnOnce(&str) -> Result<(), StoreError>,
) -> CleanupState {
    if worktree.cleanup_state == CleanupState::Removed {
        return CleanupState::Removed;
    }
    let path = Path::new(&worktree.root_path);
    let artifacts = config.runtime.artifact_root.join(&worktree.task_id);
    let canonical_path = fs::canonicalize(path).unwrap_or_else(|_| path.to_owned());
    let canonical_artifacts = fs::canonicalize(&artifacts).unwrap_or(artifacts);
    if normalize_cmp_path(&canonical_artifacts) == normalize_cmp_path(&canonical_path)
        || is_strictly_within_root(path, &canonical_artifacts)
    {
        return CleanupState::CleanupPending;
    }
    let evidence = match saved.map(serde_json::from_str).transpose() {
        Ok(evidence) => evidence,
        Err(_) => return CleanupState::CleanupPending,
    };
    cleanup_result(
        remove_owned_worktree(
            repo_root,
            &config.runtime.worktree_root,
            path,
            &worktree.task_id,
            Some(worktree.head_oid.as_deref().unwrap_or(&worktree.base_oid)),
            evidence.as_ref(),
            |value| persist(&serde_json::to_string(value)?),
        )
        .await,
    )
}

pub struct GitFinalizeHandler {
    store: Arc<Mutex<Store>>,
    config: Config,
    acceptance_runner: Arc<dyn AcceptanceRunner>,
}

impl GitFinalizeHandler {
    pub fn new(
        store: Arc<Mutex<Store>>,
        config: Config,
        acceptance_runner: Arc<dyn AcceptanceRunner>,
    ) -> Self {
        Self {
            store,
            config,
            acceptance_runner,
        }
    }

    async fn cleanup_integ_worktree(repo_root: &Path, integ_path: &Path) {
        if integ_path.exists() {
            let _ = run_git(
                repo_root,
                vec![
                    "worktree".to_owned(),
                    "remove".to_owned(),
                    "--force".to_owned(),
                    integ_path.to_string_lossy().into_owned(),
                ],
                false,
            )
            .await;
        }
        let _ = run_git(
            repo_root,
            vec!["worktree".to_owned(), "prune".to_owned()],
            false,
        )
        .await;
    }

    async fn clear_integ_record_if_removed(&self, key: &str, path: &Path) {
        if path.exists() {
            return;
        }
        if let Ok(mut store) = self.store.lock() {
            if let Err(err) = store.set_runtime_kv(key, None) {
                tracing::error!(key, error = %err, "failed to clear integration worktree record");
            }
        }
    }
}

impl GitFinalizeHandler {
    fn finalize_task_attempt<'a>(
        &'a self,
        task: &'a TaskRecord,
        action: FinalizeAction,
        cleanup: CleanupAction,
        target_ref: &'a str,
        target_oid: &'a str,
        automatic: bool,
    ) -> BoxFuture<'a, FinalizeOutcome> {
        Box::pin(async move {
            let repo_cfg = self
                .store
                .lock()
                .expect("store lock")
                .resolve_repo_config(&task.repo_id);
            let Ok(repo_cfg) = repo_cfg else {
                return FinalizeOutcome {
                    success: false,
                    new_oid: None,
                    cleanup_state: task.cleanup_state,
                    reason_code: "unknown_repo".to_owned(),
                };
            };
            if automatic
                && (repo_cfg.target_ref != INTEGRATION_REF
                    || target_ref != INTEGRATION_REF
                    || task.graph_id.is_some())
            {
                return FinalizeOutcome {
                    success: false,
                    new_oid: None,
                    cleanup_state: task.cleanup_state,
                    reason_code: "target_ref_not_authorized".to_owned(),
                };
            }
            let repo_root = &repo_cfg.root;
            let worktree_root = &self.config.runtime.worktree_root;

            if action == FinalizeAction::Discard {
                let cleanup_state = match cleanup {
                    CleanupAction::Retain => CleanupState::Retained,
                    CleanupAction::Remove => {
                        cleanup_task_worktree_guarded(&self.store, &self.config, &task.id).await
                    }
                };
                if let Ok(mut store) = self.store.lock() {
                    let _ = store.update_worktree_cleanup(&task.id, cleanup_state, None);
                    let _ = store.finalize_task(
                        &task.id,
                        FinalizeState::Discarded,
                        cleanup_state,
                        "discarded",
                        &NewFinalizationRecord {
                            task_id: task.id.clone(),
                            approved_digest: task
                                .candidate_oid
                                .clone()
                                .unwrap_or_else(|| task.base_oid.clone()),
                            action: FinalizeAction::Discard,
                            target_ref: target_ref.to_owned(),
                            old_oid: target_oid.to_owned(),
                            new_oid: None,
                            phase: FinalizeState::Discarded.as_str().to_owned(),
                            cleanup_state,
                            reason_code: Some("discarded".to_owned()),
                        },
                    );
                }
                return FinalizeOutcome {
                    success: true,
                    new_oid: None,
                    cleanup_state,
                    reason_code: "discarded".to_owned(),
                };
            }

            if ensure_direct_ref(repo_root, target_ref).await.is_err() {
                return FinalizeOutcome {
                    success: false,
                    new_oid: None,
                    cleanup_state: task.cleanup_state,
                    reason_code: "target_ref_not_direct".to_owned(),
                };
            }
            if ensure_ref_not_checked_out(repo_root, target_ref)
                .await
                .is_err()
            {
                return FinalizeOutcome {
                    success: false,
                    new_oid: None,
                    cleanup_state: task.cleanup_state,
                    reason_code: "target_ref_checked_out".to_owned(),
                };
            }

            match resolve_oid(repo_root, target_ref).await {
                Ok(current_oid) if current_oid == target_oid => {}
                Ok(_) => {
                    return FinalizeOutcome {
                        success: false,
                        new_oid: None,
                        cleanup_state: task.cleanup_state,
                        reason_code: "target_ref_drifted".to_owned(),
                    };
                }
                Err(_) => {
                    return FinalizeOutcome {
                        success: false,
                        new_oid: None,
                        cleanup_state: task.cleanup_state,
                        reason_code: "target_ref_unresolved".to_owned(),
                    };
                }
            }

            let candidate_oid = task
                .candidate_oid
                .clone()
                .unwrap_or_else(|| task.base_oid.clone());

            let fin_id = {
                let mut store = self.store.lock().expect("store lock");
                match store.begin_task_finalization(
                    &NewFinalizationRecord {
                        task_id: task.id.clone(),
                        approved_digest: candidate_oid.clone(),
                        action: FinalizeAction::Merge,
                        target_ref: target_ref.to_owned(),
                        old_oid: target_oid.to_owned(),
                        new_oid: None,
                        phase: FinalizeState::Merging.as_str().to_owned(),
                        cleanup_state: task.cleanup_state,
                        reason_code: Some("merging".to_owned()),
                    },
                    automatic,
                    cleanup == CleanupAction::Remove,
                ) {
                    Ok(id) => id,
                    Err(_) => {
                        return FinalizeOutcome {
                            success: false,
                            new_oid: None,
                            cleanup_state: task.cleanup_state,
                            reason_code: "store_error".to_owned(),
                        };
                    }
                }
            };

            let integ_path =
                worktree_root.join(format!("_integ_{}_{}", task.id, Uuid::new_v4().simple()));
            let integ_kv_key = format!("integ_worktree:{}", task.id);
            if let Ok(mut store) = self.store.lock() {
                if let Err(err) =
                    store.set_runtime_kv(&integ_kv_key, Some(&integ_path.to_string_lossy()))
                {
                    tracing::error!(error = %err, "failed to persist integration worktree record");
                }
            }
            if let Err(err) = fs::create_dir_all(worktree_root) {
                let _ = err;
                let mut store = self.store.lock().expect("store lock");
                let _ = store.complete_finalization(
                    &fin_id,
                    &task.id,
                    FinalizeState::Pending,
                    task.cleanup_state,
                    None,
                    "integ_worktree_create_failed",
                );
                return FinalizeOutcome {
                    success: false,
                    new_oid: None,
                    cleanup_state: task.cleanup_state,
                    reason_code: "integ_worktree_create_failed".to_owned(),
                };
            }

            if run_git(
                repo_root,
                vec![
                    "worktree".to_owned(),
                    "add".to_owned(),
                    "--detach".to_owned(),
                    integ_path.to_string_lossy().into_owned(),
                    target_oid.to_owned(),
                ],
                false,
            )
            .await
            .is_err()
            {
                Self::cleanup_integ_worktree(repo_root, &integ_path).await;
                let mut store = self.store.lock().expect("store lock");
                let _ = store.complete_finalization(
                    &fin_id,
                    &task.id,
                    FinalizeState::Pending,
                    task.cleanup_state,
                    None,
                    "integ_worktree_create_failed",
                );
                return FinalizeOutcome {
                    success: false,
                    new_oid: None,
                    cleanup_state: task.cleanup_state,
                    reason_code: "integ_worktree_create_failed".to_owned(),
                };
            }

            if run_git(
                &integ_path,
                vec![
                    "merge".to_owned(),
                    "--no-ff".to_owned(),
                    "--no-edit".to_owned(),
                    candidate_oid.clone(),
                ],
                true,
            )
            .await
            .is_err()
            {
                let _ = run_git(
                    &integ_path,
                    vec!["merge".to_owned(), "--abort".to_owned()],
                    false,
                )
                .await;
                Self::cleanup_integ_worktree(repo_root, &integ_path).await;
                let mut store = self.store.lock().expect("store lock");
                let _ = store.complete_finalization(
                    &fin_id,
                    &task.id,
                    FinalizeState::Pending,
                    task.cleanup_state,
                    None,
                    "merge_conflict",
                );
                return FinalizeOutcome {
                    success: false,
                    new_oid: None,
                    cleanup_state: task.cleanup_state,
                    reason_code: "merge_conflict".to_owned(),
                };
            }

            let Ok(planned_new_oid) = resolve_oid(&integ_path, "HEAD").await else {
                Self::cleanup_integ_worktree(repo_root, &integ_path).await;
                let mut store = self.store.lock().expect("store lock");
                let _ = store.complete_finalization(
                    &fin_id,
                    &task.id,
                    FinalizeState::Pending,
                    task.cleanup_state,
                    None,
                    "integ_head_unresolved",
                );
                return FinalizeOutcome {
                    success: false,
                    new_oid: None,
                    cleanup_state: task.cleanup_state,
                    reason_code: "integ_head_unresolved".to_owned(),
                };
            };

            let mut integ_task = task.clone();
            integ_task.base_oid = target_oid.to_owned();
            integ_task.candidate_oid = Some(planned_new_oid.clone());

            let acceptance = self
                .acceptance_runner
                .run(
                    &integ_task,
                    Some(&planned_new_oid),
                    crate::platform::operation_limits(
                        Duration::from_secs(self.config.runtime.validator_timeout_s),
                        CancellationToken::new(),
                    )
                    .0,
                    crate::platform::operation_limits(
                        Duration::from_secs(self.config.runtime.validator_timeout_s),
                        CancellationToken::new(),
                    )
                    .1,
                )
                .await;

            let verified = if automatic && acceptance.passed {
                let validated_head = resolve_oid(&integ_path, "HEAD").await.ok();
                let planned_tree = resolve_oid(&integ_path, &format!("{planned_new_oid}^{{tree}}"))
                    .await
                    .ok();
                let candidate_tree = resolve_oid(repo_root, &format!("{candidate_oid}^{{tree}}"))
                    .await
                    .ok();
                let clean = run_git_exact(
                    &integ_path,
                    ["diff", "--no-ext-diff", "--quiet", &planned_new_oid, "--"]
                        .map(str::to_owned)
                        .to_vec(),
                )
                .await
                .is_ok();
                crate::acceptance::evidence::grade(&acceptance.checks_summary) == Some("A")
                    && repo_cfg.checks.keys().all(|id| {
                        acceptance
                            .checks_summary
                            .get(id)
                            .is_some_and(|status| status == "pass")
                    })
                    && validated_head.as_deref() == Some(planned_new_oid.as_str())
                    && planned_tree.is_some()
                    && planned_tree == candidate_tree
                    && clean
            } else if acceptance.passed && is_adhoc_ref(&repo_cfg.target_ref) {
                verify_whitespace(
                    &integ_path,
                    target_oid,
                    Some(&planned_new_oid),
                    crate::platform::operation_limits(
                        Duration::from_secs(self.config.runtime.validator_timeout_s),
                        CancellationToken::new(),
                    )
                    .0,
                    crate::platform::operation_limits(
                        Duration::from_secs(self.config.runtime.validator_timeout_s),
                        CancellationToken::new(),
                    )
                    .1,
                )
                .await
                .is_ok()
            } else {
                acceptance.passed
            };
            if !verified {
                Self::cleanup_integ_worktree(repo_root, &integ_path).await;
                self.clear_integ_record_if_removed(&integ_kv_key, &integ_path)
                    .await;
                let mut store = self.store.lock().expect("store lock");
                let _ = store.complete_finalization(
                    &fin_id,
                    &task.id,
                    FinalizeState::Pending,
                    task.cleanup_state,
                    None,
                    "integration_acceptance_failed",
                );
                return FinalizeOutcome {
                    success: false,
                    new_oid: None,
                    cleanup_state: task.cleanup_state,
                    reason_code: "integration_acceptance_failed".to_owned(),
                };
            }

            let planned_err = {
                let mut store = self.store.lock().expect("store lock");
                store
                    .set_finalization_planned_oid(&fin_id, &planned_new_oid)
                    .is_err()
            };
            if planned_err {
                Self::cleanup_integ_worktree(repo_root, &integ_path).await;
                self.clear_integ_record_if_removed(&integ_kv_key, &integ_path)
                    .await;
                let mut store = self.store.lock().expect("store lock");
                let _ = store.complete_finalization(
                    &fin_id,
                    &task.id,
                    FinalizeState::Pending,
                    task.cleanup_state,
                    None,
                    "store_error",
                );
                return FinalizeOutcome {
                    success: false,
                    new_oid: None,
                    cleanup_state: task.cleanup_state,
                    reason_code: "store_error".to_owned(),
                };
            }

            if ensure_ref_not_checked_out(repo_root, target_ref)
                .await
                .is_err()
            {
                Self::cleanup_integ_worktree(repo_root, &integ_path).await;
                self.clear_integ_record_if_removed(&integ_kv_key, &integ_path)
                    .await;
                let mut store = self.store.lock().expect("store lock");
                let _ = store.complete_finalization(
                    &fin_id,
                    &task.id,
                    FinalizeState::Pending,
                    task.cleanup_state,
                    None,
                    "target_ref_checked_out",
                );
                return FinalizeOutcome {
                    success: false,
                    new_oid: None,
                    cleanup_state: task.cleanup_state,
                    reason_code: "target_ref_checked_out".to_owned(),
                };
            }

            if update_ref_cas(repo_root, target_ref, &planned_new_oid, target_oid)
                .await
                .is_err()
            {
                // A cancellation can arrive after the CAS succeeds. Re-read the ref before
                // deciding whether the operation is retryable; never overwrite a confirmed
                // merge with Pending in that window.
                let observed = resolve_oid(repo_root, target_ref).await.ok();
                if observed.is_none() {
                    return FinalizeOutcome {
                        success: false,
                        new_oid: None,
                        cleanup_state: CleanupState::CleanupPending,
                        reason_code: "update_ref_unconfirmed".to_owned(),
                    };
                }
                if observed.as_deref() != Some(planned_new_oid.as_str()) {
                    Self::cleanup_integ_worktree(repo_root, &integ_path).await;
                    self.clear_integ_record_if_removed(&integ_kv_key, &integ_path)
                        .await;
                    let reason = if observed.as_deref().is_some_and(|oid| oid != target_oid) {
                        "target_ref_drifted"
                    } else {
                        "update_ref_failed"
                    };
                    let mut store = self.store.lock().expect("store lock");
                    let _ = store.complete_finalization(
                        &fin_id,
                        &task.id,
                        FinalizeState::Pending,
                        task.cleanup_state,
                        None,
                        reason,
                    );
                    return FinalizeOutcome {
                        success: false,
                        new_oid: None,
                        cleanup_state: task.cleanup_state,
                        reason_code: reason.to_owned(),
                    };
                }
            }

            Self::cleanup_integ_worktree(repo_root, &integ_path).await;
            self.clear_integ_record_if_removed(&integ_kv_key, &integ_path)
                .await;

            let cleanup_state = match cleanup {
                CleanupAction::Retain => CleanupState::Retained,
                CleanupAction::Remove => {
                    cleanup_task_worktree_guarded(&self.store, &self.config, &task.id).await
                }
            };

            {
                let mut store = self.store.lock().expect("store lock");
                let _ =
                    store.update_worktree_cleanup(&task.id, cleanup_state, Some(&candidate_oid));
                let _ = store.complete_finalization(
                    &fin_id,
                    &task.id,
                    FinalizeState::Merged,
                    cleanup_state,
                    Some(&planned_new_oid),
                    "merged",
                );
            }

            FinalizeOutcome {
                success: true,
                new_oid: Some(planned_new_oid),
                cleanup_state,
                reason_code: "merged".to_owned(),
            }
        })
    }
}

impl FinalizeHandler for GitFinalizeHandler {
    fn finalize<'a>(
        &'a self,
        task: &'a TaskRecord,
        action: FinalizeAction,
        cleanup: CleanupAction,
        target_ref: &'a str,
        target_oid: &'a str,
    ) -> BoxFuture<'a, FinalizeOutcome> {
        Box::pin(self.bounded(
            &task.id,
            self.finalize_task_attempt(task, action, cleanup, target_ref, target_oid, false),
        ))
    }

    fn auto_merge<'a>(
        &'a self,
        task: &'a TaskRecord,
        target_oid: &'a str,
    ) -> BoxFuture<'a, FinalizeOutcome> {
        Box::pin(self.bounded(
            &task.id,
            self.finalize_task_attempt(
                task,
                FinalizeAction::Merge,
                CleanupAction::Remove,
                INTEGRATION_REF,
                target_oid,
                true,
            ),
        ))
    }

    fn finalize_graph<'a>(
        &'a self,
        graph: &'a GraphRecord,
        binding: &'a GraphDecisionBinding,
        action: FinalizeAction,
        cleanup: CleanupAction,
    ) -> BoxFuture<'a, FinalizeOutcome> {
        Box::pin(self.bounded(
            &graph.id,
            self.finalize_graph_inner(graph, binding, action, cleanup),
        ))
    }
}

impl GitFinalizeHandler {
    #[allow(clippy::too_many_lines)]
    fn finalize_graph_inner<'a>(
        &'a self,
        graph: &'a GraphRecord,
        binding: &'a GraphDecisionBinding,
        action: FinalizeAction,
        cleanup: CleanupAction,
    ) -> BoxFuture<'a, FinalizeOutcome> {
        Box::pin(async move {
            let repo_cfg = self
                .store
                .lock()
                .expect("store lock")
                .resolve_repo_config(&graph.repo_id);
            let Ok(repo_cfg) = repo_cfg else {
                return FinalizeOutcome {
                    success: false,
                    new_oid: None,
                    cleanup_state: CleanupState::None,
                    reason_code: "unknown_repo".to_owned(),
                };
            };
            let repo_root = &repo_cfg.root;
            let worktree_root = &self.config.runtime.worktree_root;

            let graph_tasks = {
                let Ok(store) = self.store.lock() else {
                    return FinalizeOutcome {
                        success: false,
                        new_oid: None,
                        cleanup_state: CleanupState::None,
                        reason_code: "store_error".to_owned(),
                    };
                };
                match store.list_graph_tasks(&graph.id) {
                    Ok(t) => t,
                    Err(_) => {
                        return FinalizeOutcome {
                            success: false,
                            new_oid: None,
                            cleanup_state: CleanupState::None,
                            reason_code: "store_error".to_owned(),
                        };
                    }
                }
            };
            let result_task_ids: Vec<String> = binding
                .result_heads
                .iter()
                .map(|h| h.task_id.clone())
                .collect();

            if action == FinalizeAction::Discard {
                let mut overall_cleanup = match cleanup {
                    CleanupAction::Retain => CleanupState::Retained,
                    CleanupAction::Remove => CleanupState::Removed,
                };
                for t in &graph_tasks {
                    let t_clean = match cleanup {
                        CleanupAction::Retain => CleanupState::Retained,
                        CleanupAction::Remove => {
                            cleanup_task_worktree_guarded(&self.store, &self.config, &t.id).await
                        }
                    };
                    if t_clean == CleanupState::CleanupPending {
                        overall_cleanup = CleanupState::CleanupPending;
                    }
                    if let Ok(mut store) = self.store.lock() {
                        let _ = store.update_worktree_cleanup(&t.id, t_clean, None);
                    }
                }
                if let Ok(mut store) = self.store.lock() {
                    let _ = store.finalize_graph(
                        &graph.id,
                        &binding.old_target_oid,
                        FinalizeAction::Discard,
                        &binding.target_ref,
                        &binding.old_target_oid,
                        FinalizeState::Discarded,
                        overall_cleanup,
                        None,
                        "discarded",
                        &result_task_ids,
                    );
                }
                return FinalizeOutcome {
                    success: true,
                    new_oid: None,
                    cleanup_state: overall_cleanup,
                    reason_code: "discarded".to_owned(),
                };
            }

            if ensure_direct_ref(repo_root, &binding.target_ref)
                .await
                .is_err()
            {
                return FinalizeOutcome {
                    success: false,
                    new_oid: None,
                    cleanup_state: CleanupState::None,
                    reason_code: "target_ref_not_authorized".to_owned(),
                };
            }
            if ensure_ref_not_checked_out(repo_root, &binding.target_ref)
                .await
                .is_err()
            {
                return FinalizeOutcome {
                    success: false,
                    new_oid: None,
                    cleanup_state: CleanupState::None,
                    reason_code: "target_ref_checked_out".to_owned(),
                };
            }

            match resolve_oid(repo_root, &binding.target_ref).await {
                Ok(current_oid) if current_oid == binding.old_target_oid => {}
                Ok(_) => {
                    return FinalizeOutcome {
                        success: false,
                        new_oid: None,
                        cleanup_state: CleanupState::None,
                        reason_code: "target_ref_drifted".to_owned(),
                    };
                }
                Err(_) => {
                    return FinalizeOutcome {
                        success: false,
                        new_oid: None,
                        cleanup_state: CleanupState::None,
                        reason_code: "target_ref_unresolved".to_owned(),
                    };
                }
            }

            let approved_digest = format!("graph_{}_{}", graph.id, graph.revision);
            let fin_id = {
                let mut store = self.store.lock().expect("store lock");
                match store.begin_graph_finalization(
                    &graph.id,
                    &approved_digest,
                    FinalizeAction::Merge,
                    &binding.target_ref,
                    &binding.old_target_oid,
                    cleanup == CleanupAction::Remove,
                ) {
                    Ok(id) => id,
                    Err(_) => {
                        return FinalizeOutcome {
                            success: false,
                            new_oid: None,
                            cleanup_state: CleanupState::None,
                            reason_code: "store_error".to_owned(),
                        };
                    }
                }
            };

            let integ_path =
                worktree_root.join(format!("_integ_{}_{}", graph.id, Uuid::new_v4().simple()));
            let integ_kv_key = format!("integ_worktree:{}", graph.id);
            if let Ok(mut store) = self.store.lock() {
                if let Err(err) =
                    store.set_runtime_kv(&integ_kv_key, Some(&integ_path.to_string_lossy()))
                {
                    tracing::error!(error = %err, "failed to persist graph integration worktree record");
                }
            }
            if fs::create_dir_all(worktree_root).is_err()
                || run_git(
                    repo_root,
                    vec![
                        "worktree".to_owned(),
                        "add".to_owned(),
                        "--detach".to_owned(),
                        integ_path.to_string_lossy().into_owned(),
                        binding.old_target_oid.clone(),
                    ],
                    false,
                )
                .await
                .is_err()
            {
                Self::cleanup_integ_worktree(repo_root, &integ_path).await;
                self.clear_integ_record_if_removed(&integ_kv_key, &integ_path)
                    .await;
                let mut store = self.store.lock().expect("store lock");
                let _ = store.complete_graph_finalization(
                    &fin_id,
                    &graph.id,
                    FinalizeState::Pending,
                    CleanupState::None,
                    None,
                    "integ_worktree_create_failed",
                    &result_task_ids,
                );
                return FinalizeOutcome {
                    success: false,
                    new_oid: None,
                    cleanup_state: CleanupState::None,
                    reason_code: "integ_worktree_create_failed".to_owned(),
                };
            }

            for head in &binding.result_heads {
                if run_git(
                    &integ_path,
                    vec![
                        "merge".to_owned(),
                        "--no-ff".to_owned(),
                        "--no-edit".to_owned(),
                        head.candidate_oid.clone(),
                    ],
                    true,
                )
                .await
                .is_err()
                {
                    let _ = run_git(
                        &integ_path,
                        vec!["merge".to_owned(), "--abort".to_owned()],
                        false,
                    )
                    .await;
                    Self::cleanup_integ_worktree(repo_root, &integ_path).await;
                    self.clear_integ_record_if_removed(&integ_kv_key, &integ_path)
                        .await;
                    let mut store = self.store.lock().expect("store lock");
                    let _ = store.set_runtime_kv(
                        &format!("graph_merge_conflict:{}", graph.id),
                        Some(&head.node_id),
                    );
                    let _ = store.complete_graph_finalization(
                        &fin_id,
                        &graph.id,
                        FinalizeState::Pending,
                        CleanupState::None,
                        None,
                        "merge_conflict",
                        &result_task_ids,
                    );
                    return FinalizeOutcome {
                        success: false,
                        new_oid: None,
                        cleanup_state: CleanupState::None,
                        reason_code: "merge_conflict".to_owned(),
                    };
                }
            }

            let Ok(planned_new_oid) = resolve_oid(&integ_path, "HEAD").await else {
                Self::cleanup_integ_worktree(repo_root, &integ_path).await;
                self.clear_integ_record_if_removed(&integ_kv_key, &integ_path)
                    .await;
                let mut store = self.store.lock().expect("store lock");
                let _ = store.complete_graph_finalization(
                    &fin_id,
                    &graph.id,
                    FinalizeState::Pending,
                    CleanupState::None,
                    None,
                    "integ_head_unresolved",
                    &result_task_ids,
                );
                return FinalizeOutcome {
                    success: false,
                    new_oid: None,
                    cleanup_state: CleanupState::None,
                    reason_code: "integ_head_unresolved".to_owned(),
                };
            };

            let mut union_checks = BTreeSet::new();
            let mut union_allowed = BTreeSet::new();
            let mut any_unrestricted = false;
            let mut union_forbidden = BTreeSet::new();
            let mut template_task: Option<TaskRecord> = None;

            for head in &binding.result_heads {
                if let Some(t) = graph_tasks.iter().find(|t| t.id == head.task_id) {
                    if template_task.is_none() {
                        template_task = Some(t.clone());
                    }
                    for c in &t.brief.checks {
                        union_checks.insert(c.clone());
                    }
                    if t.brief.allowed_globs.is_empty() {
                        any_unrestricted = true;
                    } else {
                        for g in &t.brief.allowed_globs {
                            union_allowed.insert(g.clone());
                        }
                    }
                    for f in &t.brief.forbidden_paths {
                        union_forbidden.insert(f.clone());
                    }
                }
            }

            if let Some(mut integ_task) = template_task {
                integ_task.id = graph.id.clone();
                integ_task.base_oid = binding.old_target_oid.clone();
                integ_task.candidate_oid = Some(planned_new_oid.clone());
                integ_task.brief.access = Access::Write;
                integ_task.brief.checks = union_checks.into_iter().collect();
                integ_task.brief.allowed_globs = if any_unrestricted {
                    Vec::new()
                } else {
                    union_allowed.into_iter().collect()
                };
                integ_task.brief.forbidden_paths = union_forbidden.into_iter().collect();

                let acceptance = self
                    .acceptance_runner
                    .run(
                        &integ_task,
                        Some(&planned_new_oid),
                        crate::platform::operation_limits(
                            Duration::from_secs(self.config.runtime.validator_timeout_s),
                            CancellationToken::new(),
                        )
                        .0,
                        crate::platform::operation_limits(
                            Duration::from_secs(self.config.runtime.validator_timeout_s),
                            CancellationToken::new(),
                        )
                        .1,
                    )
                    .await;

                if !acceptance.passed {
                    Self::cleanup_integ_worktree(repo_root, &integ_path).await;
                    self.clear_integ_record_if_removed(&integ_kv_key, &integ_path)
                        .await;
                    let mut store = self.store.lock().expect("store lock");
                    let _ = store.complete_graph_finalization(
                        &fin_id,
                        &graph.id,
                        FinalizeState::Pending,
                        CleanupState::None,
                        None,
                        "integration_acceptance_failed",
                        &result_task_ids,
                    );
                    return FinalizeOutcome {
                        success: false,
                        new_oid: None,
                        cleanup_state: CleanupState::None,
                        reason_code: "integration_acceptance_failed".to_owned(),
                    };
                }
            }

            let planned_err = {
                let mut store = self.store.lock().expect("store lock");
                store
                    .set_finalization_planned_oid(&fin_id, &planned_new_oid)
                    .is_err()
            };
            if planned_err {
                Self::cleanup_integ_worktree(repo_root, &integ_path).await;
                self.clear_integ_record_if_removed(&integ_kv_key, &integ_path)
                    .await;
                let mut store = self.store.lock().expect("store lock");
                let _ = store.complete_graph_finalization(
                    &fin_id,
                    &graph.id,
                    FinalizeState::Pending,
                    CleanupState::None,
                    None,
                    "store_error",
                    &result_task_ids,
                );
                return FinalizeOutcome {
                    success: false,
                    new_oid: None,
                    cleanup_state: CleanupState::None,
                    reason_code: "store_error".to_owned(),
                };
            }

            if ensure_ref_not_checked_out(repo_root, &binding.target_ref)
                .await
                .is_err()
            {
                Self::cleanup_integ_worktree(repo_root, &integ_path).await;
                self.clear_integ_record_if_removed(&integ_kv_key, &integ_path)
                    .await;
                let mut store = self.store.lock().expect("store lock");
                let _ = store.complete_graph_finalization(
                    &fin_id,
                    &graph.id,
                    FinalizeState::Pending,
                    CleanupState::None,
                    None,
                    "target_ref_checked_out",
                    &result_task_ids,
                );
                return FinalizeOutcome {
                    success: false,
                    new_oid: None,
                    cleanup_state: CleanupState::None,
                    reason_code: "target_ref_checked_out".to_owned(),
                };
            }

            if update_ref_cas(
                repo_root,
                &binding.target_ref,
                &planned_new_oid,
                &binding.old_target_oid,
            )
            .await
            .is_err()
            {
                let observed = resolve_oid(repo_root, &binding.target_ref).await.ok();
                if observed.is_none() {
                    return FinalizeOutcome {
                        success: false,
                        new_oid: None,
                        cleanup_state: CleanupState::CleanupPending,
                        reason_code: "update_ref_unconfirmed".to_owned(),
                    };
                }
                if observed.as_deref() != Some(planned_new_oid.as_str()) {
                    Self::cleanup_integ_worktree(repo_root, &integ_path).await;
                    self.clear_integ_record_if_removed(&integ_kv_key, &integ_path)
                        .await;
                    let reason = if observed
                        .as_deref()
                        .is_some_and(|oid| oid != binding.old_target_oid)
                    {
                        "target_ref_drifted"
                    } else {
                        "update_ref_failed"
                    };
                    let mut store = self.store.lock().expect("store lock");
                    let _ = store.complete_graph_finalization(
                        &fin_id,
                        &graph.id,
                        FinalizeState::Pending,
                        CleanupState::None,
                        None,
                        reason,
                        &result_task_ids,
                    );
                    return FinalizeOutcome {
                        success: false,
                        new_oid: None,
                        cleanup_state: CleanupState::None,
                        reason_code: reason.to_owned(),
                    };
                }
            }

            Self::cleanup_integ_worktree(repo_root, &integ_path).await;
            self.clear_integ_record_if_removed(&integ_kv_key, &integ_path)
                .await;

            let mut overall_cleanup = match cleanup {
                CleanupAction::Retain => CleanupState::Retained,
                CleanupAction::Remove => CleanupState::Removed,
            };
            for t in &graph_tasks {
                let t_clean = match cleanup {
                    CleanupAction::Retain => CleanupState::Retained,
                    CleanupAction::Remove => {
                        cleanup_task_worktree_guarded(&self.store, &self.config, &t.id).await
                    }
                };
                if t_clean == CleanupState::CleanupPending {
                    overall_cleanup = CleanupState::CleanupPending;
                }
                if let Ok(mut store) = self.store.lock() {
                    let _ =
                        store.update_worktree_cleanup(&t.id, t_clean, t.candidate_oid.as_deref());
                }
            }

            {
                let mut store = self.store.lock().expect("store lock");
                let _ = store.complete_graph_finalization(
                    &fin_id,
                    &graph.id,
                    FinalizeState::Merged,
                    overall_cleanup,
                    Some(&planned_new_oid),
                    "merged",
                    &result_task_ids,
                );
            }

            FinalizeOutcome {
                success: true,
                new_oid: Some(planned_new_oid),
                cleanup_state: overall_cleanup,
                reason_code: "merged".to_owned(),
            }
        })
    }
}

impl GitFinalizeHandler {
    async fn bounded(&self, id: &str, future: BoxFuture<'_, FinalizeOutcome>) -> FinalizeOutcome {
        let cancel = crate::platform::REQUEST_CANCEL
            .try_with(Clone::clone)
            .unwrap_or_default();
        let (remaining, inherited_cancel) = crate::platform::operation_limits(
            Duration::from_secs(self.config.runtime.finalize_timeout_s),
            cancel.clone(),
        );
        let context = crate::platform::OperationContext {
            deadline: tokio::time::Instant::now() + remaining,
            cancel: inherited_cancel.clone(),
        };
        let deadline = context.deadline;
        let mut outcome = crate::platform::OPERATION.scope(context, future).await;
        if !outcome.success {
            if inherited_cancel.is_cancelled() {
                outcome.reason_code = "finalize_canceled".to_owned();
            } else if tokio::time::Instant::now() >= deadline {
                outcome.reason_code = "finalize_timeout".to_owned();
            }
        }
        if let Ok(mut store) = self.store.lock() {
            if let Err(err) = store.record_finalize_diagnostic(id, &outcome.reason_code) {
                tracing::error!(object_id = id, error = %err, "failed to persist finalize diagnostic");
                outcome.success = false;
                outcome.reason_code = "store_error".to_owned();
            }
        } else {
            outcome.success = false;
            outcome.reason_code = "store_error".to_owned();
        }
        outcome
    }
}

pub async fn reconcile_finalizations(
    store: &mut Store,
    config: &Config,
) -> Result<ReconcileReport, GitError> {
    let stale_integ = store.list_runtime_kv_prefix("integ_worktree:")?;
    for (key, integ_path_str) in stale_integ {
        let integ_path = PathBuf::from(&integ_path_str);
        if !is_strictly_within_root(&config.runtime.worktree_root, &integ_path) {
            continue;
        }
        if let Some(id) = key.strip_prefix("integ_worktree:") {
            let repo_id_opt = store
                .get_task_record(id)
                .map(|t| t.repo_id)
                .or_else(|_| store.get_graph_record(id).map(|g| g.repo_id))
                .ok();
            if let Some(repo_id) = repo_id_opt {
                if let Ok(repo_cfg) = store.resolve_repo_config(&repo_id) {
                    GitFinalizeHandler::cleanup_integ_worktree(&repo_cfg.root, &integ_path).await;
                }
            }
        }
        if matches!(integ_path.try_exists(), Ok(false)) {
            store.set_runtime_kv(&key, None)?;
        }
    }

    let merging = store.list_merging_finalizations()?;
    let mut report = ReconcileReport::default();

    for fin in merging {
        let task = store.get_task_record(&fin.task_id)?;
        let repo_cfg = store.resolve_repo_config(&task.repo_id)?;

        if let Ok(entries) = fs::read_dir(&config.runtime.worktree_root) {
            let prefix = format!("_integ_{}_", fin.task_id);
            for entry in entries.flatten() {
                let name = entry.file_name();
                if name.to_string_lossy().starts_with(&prefix)
                    && is_strictly_within_root(&config.runtime.worktree_root, &entry.path())
                {
                    GitFinalizeHandler::cleanup_integ_worktree(&repo_cfg.root, &entry.path()).await;
                }
            }
        }

        let actual_oid = resolve_oid(&repo_cfg.root, &fin.target_ref).await.ok();
        if let (Some(actual), Some(planned)) = (actual_oid.as_deref(), fin.new_oid.as_deref()) {
            if actual == planned
                || (planned != fin.old_oid
                    && commit_is_ancestor(&repo_cfg.root, planned, actual)
                        .await
                        .unwrap_or(false))
            {
                let mut cleanup_state = fin.cleanup_state;
                if fin.remove_requested {
                    cleanup_state =
                        reconcile_task_cleanup(store, config, &task, &repo_cfg.root).await?;
                }
                store.complete_finalization(
                    &fin.id,
                    &fin.task_id,
                    FinalizeState::Merged,
                    cleanup_state,
                    Some(planned),
                    "reconciled_merged",
                )?;
                report.reconciled_merged += 1;
                continue;
            }
        }
        if actual_oid.as_deref() == Some(fin.old_oid.as_str()) {
            store.complete_finalization(
                &fin.id,
                &fin.task_id,
                FinalizeState::Pending,
                fin.cleanup_state,
                None,
                "reconciled_reverted_to_pending",
            )?;
            report.reconciled_reverted += 1;
            continue;
        }

        store.complete_finalization(
            &fin.id,
            &fin.task_id,
            FinalizeState::Pending,
            fin.cleanup_state,
            None,
            "needs_manual_reconciliation",
        )?;
        report.needs_manual_review += 1;
    }

    let graph_merging = store.list_merging_graph_finalizations()?;
    for fin in graph_merging {
        let graph = store.get_graph_record(&fin.task_id)?;
        let repo_cfg = store.resolve_repo_config(&graph.repo_id)?;
        let tasks = store.list_graph_tasks(&graph.id)?;
        let result_task_ids: Vec<String> = tasks
            .iter()
            .filter(|t| {
                t.node_id
                    .as_deref()
                    .is_some_and(|nid| graph.result_node_ids.iter().any(|r| r == nid))
            })
            .map(|t| t.id.clone())
            .collect();

        if let Ok(entries) = fs::read_dir(&config.runtime.worktree_root) {
            let prefix = format!("_integ_{}_", graph.id);
            for entry in entries.flatten() {
                let name = entry.file_name();
                if name.to_string_lossy().starts_with(&prefix)
                    && is_strictly_within_root(&config.runtime.worktree_root, &entry.path())
                {
                    GitFinalizeHandler::cleanup_integ_worktree(&repo_cfg.root, &entry.path()).await;
                }
            }
        }

        let actual_oid = resolve_oid(&repo_cfg.root, &fin.target_ref).await.ok();
        if let (Some(actual), Some(planned)) = (actual_oid.as_deref(), fin.new_oid.as_deref()) {
            if actual == planned
                || (planned != fin.old_oid
                    && commit_is_ancestor(&repo_cfg.root, planned, actual)
                        .await
                        .unwrap_or(false))
            {
                // Record the removal obligation before touching any graph worktree.
                let cleanup = if fin.remove_requested {
                    CleanupState::CleanupPending
                } else {
                    fin.cleanup_state
                };
                store.complete_graph_finalization(
                    &fin.id,
                    &graph.id,
                    FinalizeState::Merged,
                    cleanup,
                    Some(planned),
                    "reconciled_merged",
                    &result_task_ids,
                )?;
                report.reconciled_merged += 1;
                continue;
            }
        }
        if actual_oid.as_deref() == Some(fin.old_oid.as_str()) {
            store.complete_graph_finalization(
                &fin.id,
                &graph.id,
                FinalizeState::Pending,
                fin.cleanup_state,
                None,
                "reconciled_reverted_to_pending",
                &result_task_ids,
            )?;
            report.reconciled_reverted += 1;
            continue;
        }

        store.complete_graph_finalization(
            &fin.id,
            &graph.id,
            FinalizeState::Pending,
            fin.cleanup_state,
            None,
            "needs_manual_reconciliation",
            &result_task_ids,
        )?;
        report.needs_manual_review += 1;
    }

    store.settle_interrupted_auto_merges()?;
    reconcile_terminal_cleanups(store, config).await?;
    Ok(report)
}

async fn reconcile_terminal_cleanups(store: &mut Store, config: &Config) -> Result<(), GitError> {
    for (kind, id) in store.pending_finalization_cleanups()? {
        if kind == "task" {
            let task = store.get_task_record(&id)?;
            let repo = store.resolve_repo_config(&task.repo_id)?;
            let state = reconcile_task_cleanup(store, config, &task, &repo.root).await?;
            store.record_task_cleanup(&id, state)?;
        } else {
            let graph = store.get_graph_record(&id)?;
            let repo = store.resolve_repo_config(&graph.repo_id)?;
            let mut all_removed = true;
            for task in store.list_graph_tasks(&id)? {
                let state = reconcile_task_cleanup(store, config, &task, &repo.root).await?;
                store.record_task_cleanup(&task.id, state)?;
                all_removed &= state == CleanupState::Removed;
            }
            if all_removed {
                store.record_graph_cleanup_removed(&id)?;
            }
        }
    }
    for id in store.unreclaimed_adhoc_worktrees()? {
        let task = store.get_task_record(&id)?;
        if store.needs_adhoc_read_cleanup(&task)? {
            let repo = store.resolve_repo_config(&task.repo_id)?;
            let state = reconcile_task_cleanup(store, config, &task, &repo.root).await?;
            store.record_task_cleanup(&id, state)?;
        }
    }
    Ok(())
}

pub(crate) async fn retry_task_cleanup(
    store: &mut Store,
    config: &Config,
    id: &str,
) -> Result<CleanupState, GitError> {
    let task = store.get_task_record(id)?;
    if !task.execution_state.is_terminal() || task.cleanup_state != CleanupState::CleanupPending {
        return Err(StoreError::InvalidQuery(
            "expected a terminal task with pending cleanup".into(),
        )
        .into());
    }
    let pending = CleanupState::CleanupPending;
    let Some(expected) = store.pending_cleanup_identity(id)? else {
        return Ok(pending);
    };
    let Some(wt) = store.get_task_worktree(id)? else {
        return Ok(pending);
    };
    let (branch, path) = task_worktree_location(&config.runtime.worktree_root, id)?;
    let recorded_path = Path::new(&wt.root_path);
    let same_worktree_path = normalize_cmp_path(&path) == normalize_cmp_path(recorded_path)
        || crate::platform::canonicalize_existing_prefix(&path)
            .ok()
            .zip(crate::platform::canonicalize_existing_prefix(recorded_path).ok())
            .is_some_and(|(a, b)| normalize_cmp_path(&a) == normalize_cmp_path(&b));
    if branch != wt.branch_name || !same_worktree_path {
        return Ok(pending);
    }
    let repo = store.resolve_repo_config(&task.repo_id)?;
    if identify_repo(&repo.root).await?.identity != expected {
        return Ok(pending);
    }
    let state = reconcile_task_cleanup(store, config, &task, &repo.root).await?;
    store.record_task_cleanup(id, state)?;
    Ok(state)
}

async fn reconcile_task_cleanup(
    store: &mut Store,
    config: &Config,
    task: &TaskRecord,
    repo_root: &Path,
) -> Result<CleanupState, GitError> {
    if store.has_active_read_leases(&task.id)? {
        return Ok(CleanupState::CleanupPending);
    }
    let Some(worktree) = store.get_task_worktree(&task.id)? else {
        return Ok(CleanupState::Removed);
    };
    if worktree.repo_id != task.repo_id {
        return Ok(CleanupState::CleanupPending);
    }
    let key = format!("task_worktree_cleanup:{}", task.id);
    let saved = store.get_runtime_kv(&key)?;
    let state =
        cleanup_recorded_worktree(config, repo_root, &worktree, saved.as_deref(), |value| {
            store.set_runtime_kv(&key, Some(value))
        })
        .await;
    store.update_worktree_cleanup(&task.id, state, task.candidate_oid.as_deref())?;
    if state == CleanupState::Removed {
        store.set_runtime_kv(&key, None)?;
    }
    Ok(state)
}
#[allow(dead_code, reason = "wired in Stage B3 Part 2")]
pub(crate) mod mergetx_risk;
mod phase2;

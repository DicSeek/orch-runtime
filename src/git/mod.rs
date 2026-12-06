use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::Duration,
};

use thiserror::Error;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::{
    config::Config,
    domain::{Access, CleanupAction, CleanupState, DiffSummary, FinalizeAction, FinalizeState},
    platform::{run_command_in_job, CommandSpec, PlatformError},
    scheduler::{AcceptanceRunner, BoxFuture, FinalizeHandler, FinalizeOutcome},
    store::{
        GraphDecisionBinding, GraphRecord, NewFinalizationRecord, Store, StoreError, TaskRecord,
    },
};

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

async fn run_git(cwd: &Path, args: Vec<String>, with_identity: bool) -> Result<Vec<u8>, GitError> {
    let mut spec = CommandSpec::new("git", args.clone(), cwd);
    if with_identity {
        spec.env = git_identity_env();
    } else {
        spec.env
            .insert("GIT_TERMINAL_PROMPT".to_owned(), "0".to_owned());
    }
    let out = run_command_in_job(spec, GIT_TIMEOUT, CancellationToken::new()).await?;
    if !out.success() {
        let stderr = String::from_utf8_lossy(&out.stderr).trim().to_owned();
        let stdout = String::from_utf8_lossy(&out.stdout).trim().to_owned();
        let detail = if stderr.is_empty() { stdout } else { stderr };
        return Err(GitError::CommandFailed {
            args: args.join(" "),
            detail,
        });
    }
    Ok(out.stdout)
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
    let stdout = run_git(
        repo_root,
        vec![
            "worktree".to_owned(),
            "list".to_owned(),
            "--porcelain".to_owned(),
        ],
        false,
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

pub async fn git_add_task_worktree(
    repo_root: &Path,
    worktree_root: &Path,
    task_id: &str,
    base_oid: &str,
) -> Result<(String, PathBuf), GitError> {
    if task_id.is_empty()
        || task_id.contains(['/', '\\', ':', '\0'])
        || task_id == "."
        || task_id == ".."
    {
        return Err(GitError::InvalidPath(task_id.to_owned()));
    }
    if !is_valid_oid(base_oid) {
        return Err(GitError::InvalidOid(base_oid.to_owned()));
    }

    fs::create_dir_all(worktree_root)?;
    let worktree_path = worktree_root.join(task_id);
    let branch_name = format!("orch/{task_id}");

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
    if !is_strictly_within_root(worktree_root, worktree_path) {
        return CleanupState::CleanupPending;
    }

    if worktree_path.exists() {
        let remove_res = run_git(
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
        if remove_res.is_err() || worktree_path.exists() {
            return CleanupState::CleanupPending;
        }
    }

    let _ = run_git(
        repo_root,
        vec!["worktree".to_owned(), "prune".to_owned()],
        false,
    )
    .await;

    let branch_ref = format!("refs/heads/orch/{task_id}");
    let ref_exists = run_git(
        repo_root,
        vec![
            "show-ref".to_owned(),
            "--verify".to_owned(),
            "--quiet".to_owned(),
            branch_ref.clone(),
        ],
        false,
    )
    .await
    .is_ok();

    if ref_exists
        && run_git(
            repo_root,
            vec!["update-ref".to_owned(), "-d".to_owned(), branch_ref],
            false,
        )
        .await
        .is_err()
    {
        return CleanupState::CleanupPending;
    }

    CleanupState::Removed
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
    let has_leases = {
        let Ok(guard) = store.lock() else {
            return CleanupState::CleanupPending;
        };
        guard.has_active_read_leases(task_id).unwrap_or(true)
    };
    if has_leases {
        if let Ok(mut guard) = store.lock() {
            let _ = guard.update_worktree_cleanup(task_id, CleanupState::CleanupPending, None);
        }
        return CleanupState::CleanupPending;
    }

    let wt_opt = {
        let Ok(guard) = store.lock() else {
            return CleanupState::CleanupPending;
        };
        guard.get_task_worktree(task_id).ok().flatten()
    };
    let Some(wt) = wt_opt else {
        return CleanupState::Removed;
    };
    let Some(repo_cfg) = config.repos.get(&wt.repo_id) else {
        return CleanupState::CleanupPending;
    };
    let state = remove_task_worktree(
        &repo_cfg.root,
        &config.runtime.worktree_root,
        Path::new(&wt.root_path),
        task_id,
    )
    .await;
    if let Ok(mut guard) = store.lock() {
        let _ = guard.update_worktree_cleanup(task_id, state, None);
    }
    state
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

    fn resolve_task_worktree_path(&self, task_id: &str) -> PathBuf {
        if let Ok(store) = self.store.lock() {
            if let Ok(Some(wt)) = store.get_task_worktree(task_id) {
                return PathBuf::from(wt.root_path);
            }
        }
        self.config.runtime.worktree_root.join(task_id)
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
        Box::pin(async move {
            let Some(repo_cfg) = self.config.repos.get(&task.repo_id) else {
                return FinalizeOutcome {
                    success: false,
                    new_oid: None,
                    cleanup_state: task.cleanup_state,
                    reason_code: "unknown_repo".to_owned(),
                };
            };
            let repo_root = &repo_cfg.root;
            let worktree_root = &self.config.runtime.worktree_root;
            let task_worktree_path = self.resolve_task_worktree_path(&task.id);

            if action == FinalizeAction::Discard {
                let cleanup_state = match cleanup {
                    CleanupAction::Retain => CleanupState::Retained,
                    CleanupAction::Remove => {
                        let leased = self
                            .store
                            .lock()
                            .ok()
                            .and_then(|s| s.has_active_read_leases(&task.id).ok())
                            .unwrap_or(true);
                        if leased {
                            CleanupState::CleanupPending
                        } else {
                            remove_task_worktree(
                                repo_root,
                                worktree_root,
                                &task_worktree_path,
                                &task.id,
                            )
                            .await
                        }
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
                match store.begin_finalization(&NewFinalizationRecord {
                    task_id: task.id.clone(),
                    approved_digest: candidate_oid.clone(),
                    action: FinalizeAction::Merge,
                    target_ref: target_ref.to_owned(),
                    old_oid: target_oid.to_owned(),
                    new_oid: None,
                    phase: FinalizeState::Merging.as_str().to_owned(),
                    cleanup_state: task.cleanup_state,
                    reason_code: Some("merging".to_owned()),
                }) {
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

            let integ_kv_key = format!("integ_worktree:{}", task.id);
            {
                let mut store = self.store.lock().expect("store lock");
                let _ = store.set_runtime_kv(&integ_kv_key, Some(&integ_path.to_string_lossy()));
            }

            let mut integ_task = task.clone();
            integ_task.base_oid = target_oid.to_owned();
            integ_task.candidate_oid = Some(planned_new_oid.clone());

            let acceptance = self
                .acceptance_runner
                .run(
                    &integ_task,
                    Some(&planned_new_oid),
                    Duration::from_secs(self.config.runtime.validator_timeout_s),
                    CancellationToken::new(),
                )
                .await;

            {
                let mut store = self.store.lock().expect("store lock");
                let _ = store.set_runtime_kv(&integ_kv_key, None);
            }

            if !acceptance.passed {
                Self::cleanup_integ_worktree(repo_root, &integ_path).await;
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

            if run_git(
                repo_root,
                vec![
                    "update-ref".to_owned(),
                    target_ref.to_owned(),
                    planned_new_oid.clone(),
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
                    "update_ref_failed",
                );
                return FinalizeOutcome {
                    success: false,
                    new_oid: None,
                    cleanup_state: task.cleanup_state,
                    reason_code: "update_ref_failed".to_owned(),
                };
            }

            Self::cleanup_integ_worktree(repo_root, &integ_path).await;

            let cleanup_state = match cleanup {
                CleanupAction::Retain => CleanupState::Retained,
                CleanupAction::Remove => {
                    let leased = self
                        .store
                        .lock()
                        .ok()
                        .and_then(|s| s.has_active_read_leases(&task.id).ok())
                        .unwrap_or(true);
                    if leased {
                        CleanupState::CleanupPending
                    } else {
                        remove_task_worktree(
                            repo_root,
                            worktree_root,
                            &task_worktree_path,
                            &task.id,
                        )
                        .await
                    }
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

    #[allow(clippy::too_many_lines)]
    fn finalize_graph<'a>(
        &'a self,
        graph: &'a GraphRecord,
        binding: &'a GraphDecisionBinding,
        action: FinalizeAction,
        cleanup: CleanupAction,
    ) -> BoxFuture<'a, FinalizeOutcome> {
        Box::pin(async move {
            let Some(repo_cfg) = self.config.repos.get(&graph.repo_id) else {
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
                    let wt_path = self.resolve_task_worktree_path(&t.id);
                    let t_clean = match cleanup {
                        CleanupAction::Retain => CleanupState::Retained,
                        CleanupAction::Remove => {
                            let leased = self
                                .store
                                .lock()
                                .ok()
                                .and_then(|s| s.has_active_read_leases(&t.id).ok())
                                .unwrap_or(true);
                            if leased {
                                CleanupState::CleanupPending
                            } else {
                                remove_task_worktree(repo_root, worktree_root, &wt_path, &t.id)
                                    .await
                            }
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

            let integ_kv_key = format!("integ_worktree:{}", graph.id);
            {
                let mut store = self.store.lock().expect("store lock");
                let _ = store.set_runtime_kv(&integ_kv_key, Some(&integ_path.to_string_lossy()));
            }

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
                        Duration::from_secs(self.config.runtime.validator_timeout_s),
                        CancellationToken::new(),
                    )
                    .await;

                {
                    let mut store = self.store.lock().expect("store lock");
                    let _ = store.set_runtime_kv(&integ_kv_key, None);
                }

                if !acceptance.passed {
                    Self::cleanup_integ_worktree(repo_root, &integ_path).await;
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
            } else {
                let mut store = self.store.lock().expect("store lock");
                let _ = store.set_runtime_kv(&integ_kv_key, None);
            }

            let planned_err = {
                let mut store = self.store.lock().expect("store lock");
                store
                    .set_finalization_planned_oid(&fin_id, &planned_new_oid)
                    .is_err()
            };
            if planned_err {
                Self::cleanup_integ_worktree(repo_root, &integ_path).await;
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

            if run_git(
                repo_root,
                vec![
                    "update-ref".to_owned(),
                    binding.target_ref.clone(),
                    planned_new_oid.clone(),
                    binding.old_target_oid.clone(),
                ],
                false,
            )
            .await
            .is_err()
            {
                Self::cleanup_integ_worktree(repo_root, &integ_path).await;
                let mut store = self.store.lock().expect("store lock");
                let _ = store.complete_graph_finalization(
                    &fin_id,
                    &graph.id,
                    FinalizeState::Pending,
                    CleanupState::None,
                    None,
                    "update_ref_failed",
                    &result_task_ids,
                );
                return FinalizeOutcome {
                    success: false,
                    new_oid: None,
                    cleanup_state: CleanupState::None,
                    reason_code: "update_ref_failed".to_owned(),
                };
            }

            Self::cleanup_integ_worktree(repo_root, &integ_path).await;

            let mut overall_cleanup = match cleanup {
                CleanupAction::Retain => CleanupState::Retained,
                CleanupAction::Remove => CleanupState::Removed,
            };
            for t in &graph_tasks {
                let wt_path = self.resolve_task_worktree_path(&t.id);
                let t_clean = match cleanup {
                    CleanupAction::Retain => CleanupState::Retained,
                    CleanupAction::Remove => {
                        let leased = self
                            .store
                            .lock()
                            .ok()
                            .and_then(|s| s.has_active_read_leases(&t.id).ok())
                            .unwrap_or(true);
                        if leased {
                            CleanupState::CleanupPending
                        } else {
                            remove_task_worktree(repo_root, worktree_root, &wt_path, &t.id).await
                        }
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

pub async fn reconcile_finalizations(
    store: &mut Store,
    config: &Config,
) -> Result<ReconcileReport, GitError> {
    let stale_integ = store.list_runtime_kv_prefix("integ_worktree:")?;
    for (key, integ_path_str) in stale_integ {
        let integ_path = PathBuf::from(&integ_path_str);
        if let Some(id) = key.strip_prefix("integ_worktree:") {
            let repo_id_opt = store
                .get_task_record(id)
                .map(|t| t.repo_id)
                .or_else(|_| store.get_graph_record(id).map(|g| g.repo_id))
                .ok();
            if let Some(repo_id) = repo_id_opt {
                if let Some(repo_cfg) = config.repos.get(&repo_id) {
                    GitFinalizeHandler::cleanup_integ_worktree(&repo_cfg.root, &integ_path).await;
                }
            }
        }
        if integ_path.exists()
            && is_strictly_within_root(&config.runtime.worktree_root, &integ_path)
        {
            let _ = fs::remove_dir_all(&integ_path);
        }
        store.set_runtime_kv(&key, None)?;
    }

    let merging = store.list_merging_finalizations()?;
    let mut report = ReconcileReport::default();

    for fin in merging {
        let task = store.get_task_record(&fin.task_id)?;
        let repo_cfg = config
            .repos
            .get(&task.repo_id)
            .ok_or_else(|| GitError::UnknownRepo(task.repo_id.clone()))?;

        if let Ok(entries) = fs::read_dir(&config.runtime.worktree_root) {
            let prefix = format!("_integ_{}_", fin.task_id);
            for entry in entries.flatten() {
                let name = entry.file_name();
                if name.to_string_lossy().starts_with(&prefix) {
                    GitFinalizeHandler::cleanup_integ_worktree(&repo_cfg.root, &entry.path()).await;
                    if entry.path().exists() {
                        let _ = fs::remove_dir_all(entry.path());
                    }
                }
            }
        }

        let actual_oid = resolve_oid(&repo_cfg.root, &fin.target_ref).await.ok();
        if let (Some(actual), Some(planned)) = (actual_oid.as_deref(), fin.new_oid.as_deref()) {
            if actual == planned {
                store.complete_finalization(
                    &fin.id,
                    &fin.task_id,
                    FinalizeState::Merged,
                    fin.cleanup_state,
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
        let repo_cfg = config
            .repos
            .get(&graph.repo_id)
            .ok_or_else(|| GitError::UnknownRepo(graph.repo_id.clone()))?;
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
                if name.to_string_lossy().starts_with(&prefix) {
                    GitFinalizeHandler::cleanup_integ_worktree(&repo_cfg.root, &entry.path()).await;
                    if entry.path().exists() {
                        let _ = fs::remove_dir_all(entry.path());
                    }
                }
            }
        }

        let actual_oid = resolve_oid(&repo_cfg.root, &fin.target_ref).await.ok();
        if let (Some(actual), Some(planned)) = (actual_oid.as_deref(), fin.new_oid.as_deref()) {
            if actual == planned {
                store.complete_graph_finalization(
                    &fin.id,
                    &graph.id,
                    FinalizeState::Merged,
                    fin.cleanup_state,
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

    Ok(report)
}

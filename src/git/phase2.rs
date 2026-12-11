use sha2::{Digest, Sha256};

use super::*;
use crate::platform::path_identity;

pub const INTEGRATION_REF: &str = "refs/heads/orch/integration";
pub(crate) const ZERO_OID: &str = "0000000000000000000000000000000000000000";
const ADHOC_PREFIX: &str = "refs/orch/adhoc/";

pub(crate) struct GitRepository {
    pub root: PathBuf,
    pub identity: String,
}

impl GitRepository {
    pub fn adhoc_target(&self) -> String {
        format!("{ADHOC_PREFIX}{}", self.identity)
    }
}

pub(crate) fn is_adhoc_ref(target: &str) -> bool {
    target
        .strip_prefix(ADHOC_PREFIX)
        .is_some_and(|hash| hash.len() == 64 && hash.bytes().all(|b| b.is_ascii_hexdigit()))
}

pub(super) async fn git_output(
    cwd: &Path,
    args: &[String],
    with_identity: bool,
) -> Result<CommandOutput, GitError> {
    let mut spec = CommandSpec::new("git", args.to_vec(), cwd);
    if with_identity {
        spec.env = git_identity_env();
    } else {
        spec.env
            .insert("GIT_TERMINAL_PROMPT".to_owned(), "0".to_owned());
    }
    let out = run_command_in_job(spec, GIT_TIMEOUT, CancellationToken::new()).await?;
    if out.stdout_truncated || out.stderr_truncated {
        return Err(GitError::CommandFailed {
            args: args.join(" "),
            detail: "git output incomplete: safety limit exceeded or collection failed".into(),
        });
    }
    Ok(out)
}

pub(super) async fn run_git_exact(cwd: &Path, args: Vec<String>) -> Result<Vec<u8>, GitError> {
    let out = git_output(cwd, &args, false).await?;
    if !out.success() {
        return Err(git_failure(&args, &out));
    }
    if out.stdout_truncated {
        return Err(GitError::CommandFailed {
            args: args.join(" "),
            detail: "output exceeded the safety limit".to_owned(),
        });
    }
    Ok(out.stdout)
}

pub(crate) async fn inspect_repo(path: &Path) -> Result<GitRepository, GitError> {
    let repo = identify_repo(path).await?;
    resolve_oid(path, "HEAD^{commit}").await?;
    Ok(repo)
}

pub(crate) async fn identify_repo(path: &Path) -> Result<GitRepository, GitError> {
    let invalid = || {
        GitError::InvalidPath(format!(
            "expected a Git worktree root with a commit at HEAD: {}",
            path.display()
        ))
    };
    if !path.is_absolute() || !path.is_dir() || !path.join(".git").exists() {
        return Err(invalid());
    }
    let args = [
        "rev-parse",
        "--path-format=absolute",
        "--is-bare-repository",
        "--show-toplevel",
        "--git-common-dir",
    ]
    .map(str::to_owned);
    let bytes = run_git_exact(path, args.to_vec()).await?;
    let text = std::str::from_utf8(&bytes).map_err(|_| invalid())?;
    let lines: Vec<_> = text.lines().collect();
    let ["false", root, common] = lines.as_slice() else {
        return Err(invalid());
    };
    let root = PathBuf::from(root);
    if path_identity(&fs::canonicalize(&root)?) != path_identity(&fs::canonicalize(path)?) {
        return Err(invalid());
    }
    let common = fs::canonicalize(common)?;
    let identity = hex::encode(Sha256::digest(path_identity(&common).as_bytes()));
    Ok(GitRepository { root, identity })
}

pub(crate) async fn commit_is_ancestor(
    cwd: &Path,
    old_oid: &str,
    new_oid: &str,
) -> Result<bool, GitError> {
    let args = ["merge-base", "--is-ancestor", old_oid, new_oid].map(str::to_owned);
    let out = git_output(cwd, &args, false).await?;
    match (out.exit_code, out.canceled || out.timed_out) {
        (Some(0), false) => Ok(true),
        (Some(1), false) => Ok(false),
        _ => Err(git_failure(&args, &out)),
    }
}

pub(super) async fn ensure_direct_ref(root: &Path, reference: &str) -> Result<(), GitError> {
    let args = ["symbolic-ref", "--quiet", reference].map(str::to_owned);
    let out = git_output(root, &args, false).await?;
    match (out.exit_code, out.canceled || out.timed_out) {
        (Some(1), false) => Ok(()),
        (Some(0), false) => Err(GitError::CommandFailed {
            args: args.join(" "),
            detail: "symbolic target refs are not supported".to_owned(),
        }),
        _ => Err(git_failure(&args, &out)),
    }
}

pub(super) async fn update_ref_cas(
    root: &Path,
    reference: &str,
    new_oid: &str,
    old_oid: &str,
) -> Result<(), GitError> {
    run_git(
        root,
        ["update-ref", "--no-deref", reference, new_oid, old_oid]
            .map(str::to_owned)
            .to_vec(),
        false,
    )
    .await?;
    Ok(())
}

pub(crate) async fn align_baseline(root: &Path) -> Result<(String, &'static str), GitError> {
    let target = resolve_oid(root, INTEGRATION_REF).await?;
    if ensure_direct_ref(root, INTEGRATION_REF).await.is_err() {
        return Ok((target, "symbolic_target"));
    }
    let head = resolve_oid(root, "HEAD").await?;
    if target == head {
        return Ok((target, "up_to_date"));
    }
    if !commit_is_ancestor(root, &target, &head).await? {
        let status = if commit_is_ancestor(root, &head, &target).await? {
            "integration_ahead"
        } else {
            "diverged"
        };
        return Ok((target, status));
    }
    match ensure_ref_not_checked_out(root, INTEGRATION_REF).await {
        Ok(()) => {}
        Err(GitError::TargetRefCheckedOut { .. }) => return Ok((target, "target_checked_out")),
        Err(err) => return Err(err),
    }
    if update_ref_cas(root, INTEGRATION_REF, &head, &target)
        .await
        .is_ok()
    {
        return Ok((head, "fast_forwarded"));
    }
    let current = resolve_oid(root, INTEGRATION_REF).await?;
    let status = if current == target {
        "fast_forward_failed"
    } else {
        "target_changed"
    };
    Ok((current, status))
}

pub(crate) async fn seed_adhoc_ref(
    root: &Path,
    target_ref: &str,
) -> Result<(String, &'static str), GitError> {
    ensure_direct_ref(root, target_ref).await?;
    if let Ok(oid) = resolve_oid(root, target_ref).await {
        return Ok((oid, "adhoc_existing"));
    }
    let head = resolve_oid(root, "HEAD^{commit}").await?;
    ensure_ref_not_checked_out(root, target_ref).await?;
    match update_ref_cas(root, target_ref, &head, ZERO_OID).await {
        Ok(()) => Ok((head, "adhoc_seeded")),
        Err(_) => Ok((resolve_oid(root, target_ref).await?, "adhoc_existing")),
    }
}

pub(crate) async fn verify_whitespace(
    worktree: &Path,
    base: &str,
    candidate: Option<&str>,
    timeout: Duration,
    cancel: CancellationToken,
) -> Result<(), GitError> {
    if !is_valid_oid(base) {
        return Err(GitError::InvalidOid(base.to_owned()));
    }
    let started = std::time::Instant::now();
    let mut commands = Vec::new();
    let mut diff = vec!["diff", "--no-ext-diff", "--no-textconv", "--check", base];
    if let Some(oid) = candidate {
        if !is_valid_oid(oid) {
            return Err(GitError::InvalidOid(oid.to_owned()));
        }
        diff.push(oid);
    } else {
        // Include new paths without staging content. The caller verified their scope.
        commands.push(vec!["add", "--intent-to-add", "--", "."]);
    }
    diff.push("--");
    commands.push(diff);
    for args in commands {
        let args: Vec<_> = args.into_iter().map(str::to_owned).collect();
        let spec = CommandSpec::new("git", args.clone(), worktree);
        let out = run_command_in_job(
            spec,
            timeout.saturating_sub(started.elapsed()),
            cancel.clone(),
        )
        .await?;
        if !out.success() {
            return Err(git_failure(&args, &out));
        }
    }
    Ok(())
}

pub(crate) struct CommittedDiff {
    pub stats: DiffSummary,
    pub changes: Vec<ChangedPath>,
    pub binary: bool,
}

/// Read both endpoints from NUL-delimited numstat. Invalid or partial output
/// cannot be used to authorize an automatic ref update.
pub(crate) async fn committed_diff(
    cwd: &Path,
    base: &str,
    candidate: &str,
) -> Result<CommittedDiff, GitError> {
    let args = [
        "diff",
        "--numstat",
        "-z",
        "-M",
        "--no-ext-diff",
        "--no-textconv",
        base,
        candidate,
        "--",
    ]
    .map(str::to_owned);
    let output = run_git_exact(cwd, args.to_vec()).await?;
    parse_committed_diff(&output).ok_or_else(|| GitError::CommandFailed {
        args: args.join(" "),
        detail: "invalid numstat output".to_owned(),
    })
}

fn parse_committed_diff(bytes: &[u8]) -> Option<CommittedDiff> {
    let text = std::str::from_utf8(bytes).ok()?;
    let mut tokens = text.split_terminator('\0');
    if !text.is_empty() && !text.ends_with('\0') {
        return None;
    }
    let mut added = 0u64;
    let mut deleted = 0u64;
    let mut binary = false;
    let mut changes = Vec::new();
    while let Some(entry) = tokens.next() {
        let (add, rest) = entry.split_once('\t')?;
        let (del, path) = rest.split_once('\t')?;
        match (add, del) {
            ("-", "-") => binary = true,
            (a, d) => {
                added = added.checked_add(a.parse().ok()?)?;
                deleted = deleted.checked_add(d.parse().ok()?)?;
            }
        }
        let (old_path, path) = if path.is_empty() {
            let old = tokens.next().filter(|s| !s.is_empty())?;
            let new = tokens.next().filter(|s| !s.is_empty())?;
            (Some(old.to_owned()), new)
        } else {
            (None, path)
        };
        changes.push(ChangedPath {
            path: path.to_owned(),
            old_path,
            kind: ChangeKind::Committed,
        });
    }
    let net_lines = i64::try_from(added).ok()? - i64::try_from(deleted).ok()?;
    Some(CommittedDiff {
        stats: DiffSummary {
            files: changes.len() as u64,
            added,
            deleted,
            net_lines,
        },
        changes,
        binary,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn numstat_keeps_rename_endpoints_and_rejects_incomplete_records() {
        let diff =
            parse_committed_diff(b"0\t0\t\0src/auth.rs\0src/plain.rs\0-\t-\timage.png\0").unwrap();
        assert_eq!(diff.stats.files, 2);
        assert_eq!(diff.changes[0].old_path.as_deref(), Some("src/auth.rs"));
        assert_eq!(diff.changes[0].path, "src/plain.rs");
        assert!(diff.binary);
        for invalid in [
            b"0\t0\t\0only-one-side\0".as_slice(),
            b"3\t-\tfile\0",
            b"3\t0\tfile",
            b"3\t0\t\xFF\0",
        ] {
            assert!(parse_committed_diff(invalid).is_none());
        }
    }
}

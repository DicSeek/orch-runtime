use std::{
    collections::BTreeMap,
    fs,
    path::{Path, PathBuf},
    process::Command,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use tempfile::tempdir;
use tokio_util::sync::CancellationToken;

use orch_runtime::{
    acceptance::{evaluate_second_review_trigger, validate_changed_scope, RealAcceptanceRunner},
    config::Config,
    domain::{
        Access, CleanupAction, CleanupState, DiffSummary, ExecutionState, FinalizeAction,
        FinalizeState, SecondReview, TaskBrief, TaskDefaults,
    },
    git::{
        collect_changed_paths, create_task_worktree, freeze_candidate_commit, is_valid_oid,
        reconcile_finalizations, resolve_oid, ChangeKind, ChangedPath, GitFinalizeHandler,
    },
    platform::{run_command_in_job, CommandSpec, PlatformError, SingleInstanceGuard},
    scheduler::{AcceptanceRunner, FinalizeHandler},
    store::{NewFinalizationRecord, Store, StoreError, TaskRecord},
};

fn run_git_sync(cwd: &Path, args: &[&str]) -> String {
    let out = Command::new("git")
        .args(args)
        .current_dir(cwd)
        .env("GIT_AUTHOR_NAME", "TestUser")
        .env("GIT_AUTHOR_EMAIL", "test@local.invalid")
        .env("GIT_COMMITTER_NAME", "TestUser")
        .env("GIT_COMMITTER_EMAIL", "test@local.invalid")
        .env("GIT_TERMINAL_PROMPT", "0")
        .output()
        .expect("git command should spawn");
    assert!(
        out.status.success(),
        "git {:?} failed: stdout={}, stderr={}",
        args,
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8_lossy(&out.stdout).trim().to_owned()
}

fn init_temp_repo(dir: &Path) -> (PathBuf, String) {
    let repo_root = dir.join("repo");
    fs::create_dir_all(repo_root.join("src")).unwrap();
    run_git_sync(&repo_root, &["init", "-b", "main"]);
    fs::write(
        repo_root.join("src").join("lib.rs"),
        "pub fn base() -> i32 { 1 }\n",
    )
    .unwrap();
    fs::write(repo_root.join("shared.txt"), "base\n").unwrap();
    run_git_sync(&repo_root, &["add", "-A"]);
    run_git_sync(&repo_root, &["commit", "-m", "initial commit"]);
    let base_oid = run_git_sync(&repo_root, &["rev-parse", "HEAD"]);
    run_git_sync(
        &repo_root,
        &["update-ref", "refs/heads/orch/integration", &base_oid],
    );
    (repo_root, base_oid)
}

fn write_test_config(dir: &Path, repo_root: &Path) -> Config {
    let cfg_path = dir.join("orch.toml");
    let toml_str = format!(
        r#"
schema_version = 1

[runtime]
db_path = "state/orch.sqlite3"
worktree_root = "state/worktrees"
artifact_root = "state/artifacts"
wait_interval_ms = 50
validator_timeout_s = 30

[workers.hydrogen]
gateway_endpoint_env = "ORCH_GEMLATCH_LOCAL_ENDPOINT"

[workers.sol]
model = "gpt-5-codex"
credential_env = "ORCH_SOL_CREDENTIAL"

[repos.orch-pilot]
root = '{}'
target_ref = "refs/heads/orch/integration"
forbidden_paths = ["Cargo.lock", "secrets/**"]

[repos.orch-pilot.checks]
pass_check = ["cmd", "/C", "exit 0"]
fail_check = ["cmd", "/C", "echo check_failed_stderr 1>&2 && exit 1"]
"#,
        repo_root.to_string_lossy().replace('\\', "\\\\")
    );
    fs::write(&cfg_path, toml_str).unwrap();
    Config::load(&cfg_path).unwrap()
}

fn make_brief(checks: Vec<&str>, allowed_globs: Vec<&str>, request_id: &str) -> TaskBrief {
    TaskBrief {
        schema_version: 1,
        repo_id: Some("orch-pilot".to_owned()),
        repo_path: None,
        kind: "fix".to_owned(),
        access: Access::Write,
        objective: format!("task {request_id}"),
        context_files: vec![],
        allowed_globs: allowed_globs.into_iter().map(str::to_owned).collect(),
        forbidden_paths: vec!["brief_forbidden/**".to_owned()],
        checks: checks.into_iter().map(str::to_owned).collect(),
        upstream_artifacts: BTreeMap::new(),
        attempt_timeout_s: Some(30),
        effort: None,
        task_deadline_s: Some(120),
        interaction_policy: None,
        second_review: None,
        auto_merge: None,
        request_id: Some(request_id.to_owned()),
    }
}

fn enqueue_task(store: &mut Store, brief: &TaskBrief, base_oid: &str, req_id: &str) -> TaskRecord {
    let out = store
        .enqueue_task_idempotent(
            "orch_dispatch_task",
            req_id,
            brief,
            base_oid,
            TaskDefaults::default(),
        )
        .unwrap();
    store.get_task_record(&out.receipt.id).unwrap()
}

async fn enqueue_and_create_worktree(
    cfg: &Config,
    repo_root: &Path,
    brief: &TaskBrief,
    base_oid: &str,
    req_id: &str,
) -> (TaskRecord, PathBuf) {
    let mut s = Store::open(&cfg.runtime.db_path).unwrap();
    let task = enqueue_task(&mut s, brief, base_oid, req_id);
    let wt = create_task_worktree(
        &mut s,
        repo_root,
        &cfg.runtime.worktree_root,
        &task.repo_id,
        &task.id,
        base_oid,
    )
    .await
    .unwrap();
    let mut rev = task.revision;
    for next in [
        ExecutionState::Running,
        ExecutionState::Verifying,
        ExecutionState::Ready,
    ] {
        rev = s
            .transition_execution_state(&task.id, rev, next, "test_setup", None, None)
            .unwrap()
            .revision;
    }
    let task = s.get_task_record(&task.id).unwrap();
    (task, wt)
}

#[cfg(windows)]
fn build_grandchild_lock_ps_script(lock_file: &Path, ready_file: &Path) -> String {
    let lock_escaped = lock_file.to_string_lossy().replace('\'', "''");
    let ready_escaped = ready_file.to_string_lossy().replace('\'', "''");
    let grandchild = format!(
        "$fs = [System.IO.File]::Open('{lock_escaped}', 'OpenOrCreate', 'ReadWrite', 'None'); \
         [System.IO.File]::WriteAllText('{ready_escaped}', 'locked'); \
         Start-Sleep -Seconds 60; \
         $fs.Dispose()"
    );
    let encoded_bytes: Vec<u8> = grandchild
        .encode_utf16()
        .flat_map(|u| u.to_le_bytes())
        .collect();
    let encoded_cmd = base64_encode(&encoded_bytes);
    format!(
        "Start-Process -FilePath powershell -ArgumentList @('-NoProfile','-NonInteractive','-EncodedCommand','{encoded_cmd}') -NoNewWindow; \
         Start-Sleep -Seconds 60"
    )
}

#[cfg(windows)]
fn base64_encode(bytes: &[u8]) -> String {
    const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::with_capacity(bytes.len().div_ceil(3) * 4);
    for chunk in bytes.chunks(3) {
        let b0 = chunk[0] as u32;
        let b1 = if chunk.len() > 1 { chunk[1] as u32 } else { 0 };
        let b2 = if chunk.len() > 2 { chunk[2] as u32 } else { 0 };
        let n = (b0 << 16) | (b1 << 8) | b2;
        out.push(TABLE[((n >> 18) & 0x3f) as usize] as char);
        out.push(TABLE[((n >> 12) & 0x3f) as usize] as char);
        if chunk.len() > 1 {
            out.push(TABLE[((n >> 6) & 0x3f) as usize] as char);
        } else {
            out.push('=');
        }
        if chunk.len() > 2 {
            out.push(TABLE[(n & 0x3f) as usize] as char);
        } else {
            out.push('=');
        }
    }
    out
}

#[cfg(windows)]
#[tokio::test]
async fn test_1_win32_job_object_kills_grandchild_tree_on_cancel_and_timeout() {
    // Part A: CancellationToken kills child + grandchild holding exclusive write lock.
    {
        let dir = tempdir().unwrap();
        let dir_path = dir.path().to_path_buf();
        let lock_file = dir_path.join("exclusive_lock.bin");
        let ready_file = dir_path.join("ready.txt");
        let script = build_grandchild_lock_ps_script(&lock_file, &ready_file);

        let spec = CommandSpec::new(
            "powershell",
            vec![
                "-NoProfile".to_owned(),
                "-NonInteractive".to_owned(),
                "-Command".to_owned(),
                script,
            ],
            &dir_path,
        );
        let cancel = CancellationToken::new();
        let cancel_clone = cancel.clone();
        let handle = tokio::spawn(async move {
            run_command_in_job(spec, Duration::from_secs(30), cancel_clone).await
        });

        let deadline = Instant::now() + Duration::from_secs(15);
        while !ready_file.exists() {
            assert!(
                Instant::now() < deadline,
                "grandchild process did not acquire lock in time"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert!(
            fs::OpenOptions::new().write(true).open(&lock_file).is_err(),
            "lock file should be exclusively locked while grandchild is alive"
        );

        cancel.cancel();
        let out = handle.await.unwrap().unwrap();
        assert!(out.canceled);
        assert!(!out.success());

        fs::remove_file(&lock_file)
            .expect("lock file should be immediately deletable after cancel");
        drop(dir);
        assert!(
            !dir_path.exists(),
            "temp directory should be cleanly removed"
        );
    }

    // Either limit kills the job, including a grandchild holding an exclusive lock.
    for kind in [
        orch_runtime::platform::CommandTimeout::Idle,
        orch_runtime::platform::CommandTimeout::Wall,
    ] {
        let dir = tempdir().unwrap();
        let dir_path = dir.path().to_path_buf();
        let lock_file = dir_path.join("exclusive_lock_timeout.bin");
        let ready_file = dir_path.join("ready_timeout.txt");
        let script = build_grandchild_lock_ps_script(&lock_file, &ready_file);

        let spec = CommandSpec::new(
            "powershell",
            vec![
                "-NoProfile".to_owned(),
                "-NonInteractive".to_owned(),
                "-Command".to_owned(),
                script,
            ],
            &dir_path,
        );
        let timeout = Duration::from_secs(3);
        let (wall, idle) = if kind == orch_runtime::platform::CommandTimeout::Idle {
            (Duration::from_secs(15), Some(timeout))
        } else {
            (timeout, None)
        };
        let out = orch_runtime::platform::run_command_with_timeouts_in_job(
            spec,
            wall,
            idle,
            CancellationToken::new(),
            |_| false,
        )
        .await
        .unwrap();
        assert!(out.timed_out);
        assert_eq!(out.timeout_kind, Some(kind));
        assert!(!out.success());

        assert!(
            ready_file.exists(),
            "grandchild should acquire lock before the limit"
        );
        fs::remove_file(&lock_file)
            .expect("lock file should be immediately deletable after timeout");
        drop(dir);
        assert!(
            !dir_path.exists(),
            "temp directory should be cleanly removed"
        );
    }
}

#[cfg(windows)]
#[tokio::test]
async fn streaming_progress_stdout_extends_idle_while_stderr_does_not() {
    use orch_runtime::platform::{run_command_with_timeouts_in_job, CommandTimeout};

    let dir = tempdir().unwrap();
    for (stream, expected) in [
        ("Out", CommandTimeout::Wall),
        ("Error", CommandTimeout::Idle),
    ] {
        let script = format!(
            "while ($true) {{ [Console]::{stream}.WriteLine('pulse'); [Console]::{stream}.Flush(); Start-Sleep -Milliseconds 150 }}"
        );
        let spec = CommandSpec::new(
            "powershell",
            vec![
                "-NoProfile".to_owned(),
                "-NonInteractive".to_owned(),
                "-Command".to_owned(),
                script,
            ],
            dir.path(),
        );
        let output = run_command_with_timeouts_in_job(
            spec,
            Duration::from_secs(3),
            Some(Duration::from_secs(2)),
            CancellationToken::new(),
            |_| true,
        )
        .await
        .unwrap();
        assert_eq!(output.timeout_kind, Some(expected), "{stream}");
        let bytes = if stream == "Out" {
            output.stdout
        } else {
            output.stderr
        };
        assert!(
            String::from_utf8_lossy(&bytes).lines().count() > 3,
            "{stream}"
        );
    }
}

#[test]
fn test_2_single_instance_mutex_blocks_duplicate_and_releases_on_drop() {
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("state").join("orch.sqlite3");

    let guard1 = SingleInstanceGuard::acquire(&db_path).expect("first acquire should succeed");
    let second = SingleInstanceGuard::acquire(&db_path);
    assert!(
        matches!(second, Err(PlatformError::AlreadyRunning { .. })),
        "second acquire while guard1 is alive must fail with AlreadyRunning"
    );

    drop(guard1);
    let guard2 = SingleInstanceGuard::acquire(&db_path).expect("acquire after drop should succeed");
    drop(guard2);
}

#[tokio::test]
async fn test_3_git_worktree_isolation_path_security_gate_and_second_review_boundaries() {
    let dir = tempdir().unwrap();
    let (repo_root, base_oid) = init_temp_repo(dir.path());
    let cfg = write_test_config(dir.path(), &repo_root);
    let mut store = Store::open(&cfg.runtime.db_path).unwrap();
    store.sync_repos(&cfg).unwrap();

    let brief = make_brief(vec!["pass_check"], vec!["src/**"], "req_iso");
    let task = enqueue_task(&mut store, &brief, &base_oid, "req_iso");
    let wt_path = create_task_worktree(
        &mut store,
        &repo_root,
        &cfg.runtime.worktree_root,
        &task.repo_id,
        &task.id,
        &base_oid,
    )
    .await
    .unwrap();

    assert!(wt_path.exists());
    let wt_rec = store.get_task_worktree(&task.id).unwrap().unwrap();
    assert_eq!(wt_rec.branch_name, format!("orch/{}", task.id));

    fs::write(wt_path.join("src").join("untracked.rs"), "pub fn u() {}\n").unwrap();
    let collected = collect_changed_paths(&wt_path, &base_oid).await.unwrap();
    assert!(collected
        .iter()
        .any(|c| c.path == "src/untracked.rs" && c.kind == ChangeKind::Untracked));

    let repo_forbidden = &cfg.repos["orch-pilot"].forbidden_paths;
    let brief_forbidden = &task.brief.forbidden_paths;
    let allowed = &task.brief.allowed_globs;

    // Allowed path passes.
    assert!(validate_changed_scope(
        &wt_path,
        &[ChangedPath {
            path: "src/lib.rs".to_owned(),
            old_path: None,
            kind: ChangeKind::Unstaged,
        }],
        repo_forbidden,
        brief_forbidden,
        allowed,
    )
    .is_ok());

    // Forbidden paths (.git, repo forbidden, brief forbidden) are rejected.
    for bad in [
        ".git/config",
        "Cargo.lock",
        "secrets/token.txt",
        "brief_forbidden/x.txt",
    ] {
        assert!(
            validate_changed_scope(
                &wt_path,
                &[ChangedPath {
                    path: bad.to_owned(),
                    old_path: None,
                    kind: ChangeKind::Untracked,
                }],
                repo_forbidden,
                brief_forbidden,
                allowed,
            )
            .is_err(),
            "forbidden path {bad} should be rejected"
        );
    }

    // Outside allowed_globs rejected.
    assert!(validate_changed_scope(
        &wt_path,
        &[ChangedPath {
            path: "README.md".to_owned(),
            old_path: None,
            kind: ChangeKind::Untracked,
        }],
        repo_forbidden,
        brief_forbidden,
        allowed,
    )
    .is_err());

    // Rename touching forbidden endpoint rejected.
    assert!(validate_changed_scope(
        &wt_path,
        &[ChangedPath {
            path: "src/moved.rs".to_owned(),
            old_path: Some("secrets/key.rs".to_owned()),
            kind: ChangeKind::Committed,
        }],
        repo_forbidden,
        brief_forbidden,
        allowed,
    )
    .is_err());

    // Windows ADS, traversal, and absolute paths rejected.
    for unsafe_path in [
        "src/lib.rs:Zone.Identifier",
        "../outside.rs",
        "C:\\Windows\\System32\\drivers\\etc\\hosts",
        "/etc/passwd",
    ] {
        assert!(
            validate_changed_scope(
                &wt_path,
                &[ChangedPath {
                    path: unsafe_path.to_owned(),
                    old_path: None,
                    kind: ChangeKind::Untracked,
                }],
                repo_forbidden,
                brief_forbidden,
                allowed,
            )
            .is_err(),
            "unsafe path {unsafe_path} should be rejected"
        );
    }

    // Second review trigger boundaries: 2/3 files, 150/151 net lines, 7 high-risk categories.
    let safe_diff = DiffSummary {
        files: 2,
        added: 150,
        deleted: 0,
        net_lines: 150,
    };
    assert_eq!(
        evaluate_second_review_trigger(SecondReview::KeyOnly, &safe_diff, &["src/a.rs".to_owned()]),
        None
    );
    assert_eq!(
        evaluate_second_review_trigger(
            SecondReview::KeyOnly,
            &DiffSummary {
                files: 3,
                added: 1,
                deleted: 0,
                net_lines: 1,
            },
            &["src/a.rs".to_owned()],
        ),
        Some("files_gte_3".to_owned())
    );
    assert_eq!(
        evaluate_second_review_trigger(
            SecondReview::KeyOnly,
            &DiffSummary {
                files: 1,
                added: 151,
                deleted: 0,
                net_lines: 151,
            },
            &["src/a.rs".to_owned()],
        ),
        Some("net_lines_gt_150".to_owned())
    );
    assert_eq!(
        evaluate_second_review_trigger(
            SecondReview::KeyOnly,
            &DiffSummary {
                files: 1,
                added: 0,
                deleted: 151,
                net_lines: -151,
            },
            &["src/a.rs".to_owned()],
        ),
        Some("net_lines_gt_150".to_owned())
    );
    for (path, expected) in [
        ("src/security/mod.rs", "high_risk_security"),
        ("src/auth/jwt.rs", "high_risk_auth"),
        ("src/sandbox/job.rs", "high_risk_sandbox"),
        ("src/concurrency/pool.rs", "high_risk_concurrency"),
        ("src/state_machine.rs", "high_risk_state_machine"),
        ("src/api/routes.rs", "high_risk_public_api"),
        ("migrations/0002_add.sql", "high_risk_persistence"),
    ] {
        assert_eq!(
            evaluate_second_review_trigger(SecondReview::KeyOnly, &safe_diff, &[path.to_owned()]),
            Some(expected.to_owned())
        );
    }
}

#[tokio::test]
async fn test_4_real_acceptance_runner_checks_and_freeze_candidate_commit() {
    let dir = tempdir().unwrap();
    let (repo_root, base_oid) = init_temp_repo(dir.path());
    let cfg = write_test_config(dir.path(), &repo_root);
    let store = Arc::new(Mutex::new(Store::open(&cfg.runtime.db_path).unwrap()));
    store.lock().unwrap().sync_repos(&cfg).unwrap();

    let brief = make_brief(vec!["pass_check"], vec!["src/**"], "req_acc_pass");
    let (task_pass, wt_path) =
        enqueue_and_create_worktree(&cfg, &repo_root, &brief, &base_oid, "req_acc_pass").await;

    fs::write(
        wt_path.join("src").join("feature.rs"),
        "pub fn feat() -> i32 { 42 }\n",
    )
    .unwrap();

    let runner = RealAcceptanceRunner::new(Arc::clone(&store), cfg.clone());
    let pass_out = runner
        .run(
            &task_pass,
            None,
            Duration::from_secs(30),
            CancellationToken::new(),
        )
        .await;
    assert!(
        pass_out.passed,
        "expected pass: {:?}",
        pass_out.failure_feedback
    );
    assert_eq!(
        pass_out
            .checks_summary
            .get("diff_scope")
            .map(String::as_str),
        Some("pass")
    );
    assert_eq!(
        pass_out
            .checks_summary
            .get("pass_check")
            .map(String::as_str),
        Some("pass")
    );

    // Failing check produces failure receipt with stderr snippet.
    let mut task_fail = task_pass.clone();
    task_fail.brief.checks = vec!["fail_check".to_owned()];
    let fail_out = runner
        .run(
            &task_fail,
            None,
            Duration::from_secs(30),
            CancellationToken::new(),
        )
        .await;
    assert!(!fail_out.passed);
    assert_eq!(
        fail_out
            .checks_summary
            .get("fail_check")
            .map(String::as_str),
        Some("fail")
    );
    assert!(fail_out
        .failure_feedback
        .as_deref()
        .unwrap_or("")
        .contains("check_failed_stderr"));

    // Unregistered check is rejected.
    let mut task_unreg = task_pass.clone();
    task_unreg.brief.checks = vec!["not_registered".to_owned()];
    let unreg_out = runner
        .run(
            &task_unreg,
            None,
            Duration::from_secs(30),
            CancellationToken::new(),
        )
        .await;
    assert!(!unreg_out.passed);
    assert!(unreg_out
        .failure_feedback
        .as_deref()
        .unwrap_or("")
        .contains("unregistered check ID"));

    // Freeze candidate commit and verify OID, diff stats, and clean worktree status.
    let frozen = freeze_candidate_commit(&wt_path, &base_oid, &task_pass.id)
        .await
        .unwrap();
    assert!(is_valid_oid(&frozen.candidate_oid));
    assert_ne!(frozen.candidate_oid, base_oid);
    assert_eq!(frozen.diff_stats.files, 1);
    assert_eq!(frozen.diff_stats.added, 1);
    assert!(frozen.diff_text.contains("pub fn feat()"));
    let status = run_git_sync(&wt_path, &["status", "--porcelain"]);
    assert!(status.is_empty(), "worktree should be clean after freeze");
}

#[tokio::test]
async fn test_5_git_finalize_handler_full_lifecycle_and_reconciliation() {
    let dir = tempdir().unwrap();
    let (repo_root, base_oid) = init_temp_repo(dir.path());
    let cfg = write_test_config(dir.path(), &repo_root);
    let store = Arc::new(Mutex::new(Store::open(&cfg.runtime.db_path).unwrap()));
    store.lock().unwrap().sync_repos(&cfg).unwrap();

    let runner = Arc::new(RealAcceptanceRunner::new(Arc::clone(&store), cfg.clone()));
    let handler = GitFinalizeHandler::new(Arc::clone(&store), cfg.clone(), runner);

    // Case A: Normal merge + cleanup=remove advances refs/heads/orch/integration without touching main worktree.
    let brief1 = make_brief(vec!["pass_check"], vec!["src/**"], "req_fin_1");
    let (mut task1, wt1) =
        enqueue_and_create_worktree(&cfg, &repo_root, &brief1, &base_oid, "req_fin_1").await;
    fs::write(wt1.join("src").join("task1.rs"), "pub fn t1() {}\n").unwrap();
    let frozen1 = freeze_candidate_commit(&wt1, &base_oid, &task1.id)
        .await
        .unwrap();
    task1.candidate_oid = Some(frozen1.candidate_oid.clone());

    let out1 = handler
        .finalize(
            &task1,
            FinalizeAction::Merge,
            CleanupAction::Remove,
            "refs/heads/orch/integration",
            &base_oid,
        )
        .await;
    assert!(out1.success, "merge should succeed: {}", out1.reason_code);
    assert_eq!(out1.cleanup_state, CleanupState::Removed);
    assert_eq!(out1.reason_code, "merged");
    let integ_oid_1 = out1.new_oid.clone().unwrap();
    assert_eq!(
        resolve_oid(&repo_root, "refs/heads/orch/integration")
            .await
            .unwrap(),
        integ_oid_1
    );
    assert_eq!(resolve_oid(&repo_root, "HEAD").await.unwrap(), base_oid);
    assert!(!wt1.exists(), "task1 worktree should be removed");

    // Case B: Target ref checked out in main worktree is rejected.
    let out_checked_out = handler
        .finalize(
            &task1,
            FinalizeAction::Merge,
            CleanupAction::Retain,
            "refs/heads/main",
            &base_oid,
        )
        .await;
    assert!(!out_checked_out.success);
    assert_eq!(out_checked_out.reason_code, "target_ref_checked_out");

    // Case C: Target ref drifted (stale old_oid) is rejected.
    let out_drifted = handler
        .finalize(
            &task1,
            FinalizeAction::Merge,
            CleanupAction::Retain,
            "refs/heads/orch/integration",
            &base_oid,
        )
        .await;
    assert!(!out_drifted.success);
    assert_eq!(out_drifted.reason_code, "target_ref_drifted");

    // Case D: Merge conflict reverts finalize_state to pending and leaves target_ref unchanged.
    let brief_d1 = make_brief(vec!["pass_check"], vec!["shared.txt"], "req_fin_d1");
    let (mut task_d1, wt_d1) =
        enqueue_and_create_worktree(&cfg, &repo_root, &brief_d1, &integ_oid_1, "req_fin_d1").await;
    fs::write(wt_d1.join("shared.txt"), "integration_side\n").unwrap();
    let frozen_d1 = freeze_candidate_commit(&wt_d1, &integ_oid_1, &task_d1.id)
        .await
        .unwrap();
    task_d1.candidate_oid = Some(frozen_d1.candidate_oid);
    let out_d1 = handler
        .finalize(
            &task_d1,
            FinalizeAction::Merge,
            CleanupAction::Remove,
            "refs/heads/orch/integration",
            &integ_oid_1,
        )
        .await;
    assert!(out_d1.success);
    let integ_oid_2 = out_d1.new_oid.unwrap();

    let brief_d2 = make_brief(vec!["pass_check"], vec!["shared.txt"], "req_fin_d2");
    let (mut task_d2, wt_d2) =
        enqueue_and_create_worktree(&cfg, &repo_root, &brief_d2, &base_oid, "req_fin_d2").await;
    fs::write(wt_d2.join("shared.txt"), "conflicting_side\n").unwrap();
    let frozen_d2 = freeze_candidate_commit(&wt_d2, &base_oid, &task_d2.id)
        .await
        .unwrap();
    task_d2.candidate_oid = Some(frozen_d2.candidate_oid);
    let out_conflict = handler
        .finalize(
            &task_d2,
            FinalizeAction::Merge,
            CleanupAction::Retain,
            "refs/heads/orch/integration",
            &integ_oid_2,
        )
        .await;
    assert!(!out_conflict.success);
    assert_eq!(out_conflict.reason_code, "merge_conflict");
    assert_eq!(
        resolve_oid(&repo_root, "refs/heads/orch/integration")
            .await
            .unwrap(),
        integ_oid_2
    );
    assert_eq!(
        store
            .lock()
            .unwrap()
            .get_task_record(&task_d2.id)
            .unwrap()
            .finalize_state,
        FinalizeState::Pending
    );

    // Case E: Integration acceptance failure leaves target_ref unchanged.
    let brief_e = make_brief(vec!["fail_check"], vec!["src/**"], "req_fin_e");
    let (mut task_e, wt_e) =
        enqueue_and_create_worktree(&cfg, &repo_root, &brief_e, &integ_oid_2, "req_fin_e").await;
    fs::write(wt_e.join("src").join("task_e.rs"), "pub fn te() {}\n").unwrap();
    let frozen_e = freeze_candidate_commit(&wt_e, &integ_oid_2, &task_e.id)
        .await
        .unwrap();
    task_e.candidate_oid = Some(frozen_e.candidate_oid);
    let out_e = handler
        .finalize(
            &task_e,
            FinalizeAction::Merge,
            CleanupAction::Retain,
            "refs/heads/orch/integration",
            &integ_oid_2,
        )
        .await;
    assert!(!out_e.success);
    assert_eq!(out_e.reason_code, "integration_acceptance_failed");
    assert_eq!(
        resolve_oid(&repo_root, "refs/heads/orch/integration")
            .await
            .unwrap(),
        integ_oid_2
    );
    assert_eq!(
        store
            .lock()
            .unwrap()
            .get_task_record(&task_e.id)
            .unwrap()
            .finalize_state,
        FinalizeState::Pending
    );

    // Case F: Discard with retain and remove.
    let out_discard_retain = handler
        .finalize(
            &task_e,
            FinalizeAction::Discard,
            CleanupAction::Retain,
            "refs/heads/orch/integration",
            &integ_oid_2,
        )
        .await;
    assert!(out_discard_retain.success);
    assert_eq!(out_discard_retain.cleanup_state, CleanupState::Retained);
    assert!(wt_e.exists());

    let out_discard_remove = handler
        .finalize(
            &task_d2,
            FinalizeAction::Discard,
            CleanupAction::Remove,
            "refs/heads/orch/integration",
            &integ_oid_2,
        )
        .await;
    assert!(out_discard_remove.success);
    assert_eq!(out_discard_remove.cleanup_state, CleanupState::Removed);
    assert!(!wt_d2.exists());

    // Case G: Simulated crash during `merging` after ref update is reconciled to `merged`.
    let brief_g = make_brief(vec!["pass_check"], vec!["src/**"], "req_fin_g");
    let (task_g, wt_g) =
        enqueue_and_create_worktree(&cfg, &repo_root, &brief_g, &integ_oid_2, "req_fin_g").await;
    fs::write(wt_g.join("src").join("task_g.rs"), "pub fn tg() {}\n").unwrap();
    let frozen_g = freeze_candidate_commit(&wt_g, &integ_oid_2, &task_g.id)
        .await
        .unwrap();
    let cand_g = frozen_g.candidate_oid;
    run_git_sync(
        &repo_root,
        &[
            "update-ref",
            "refs/heads/orch/integration",
            &cand_g,
            &integ_oid_2,
        ],
    );
    {
        let mut s = store.lock().unwrap();
        let fin_id = s
            .begin_finalization(&NewFinalizationRecord {
                task_id: task_g.id.clone(),
                approved_digest: cand_g.clone(),
                action: FinalizeAction::Merge,
                target_ref: "refs/heads/orch/integration".to_owned(),
                old_oid: integ_oid_2.clone(),
                new_oid: None,
                phase: FinalizeState::Merging.as_str().to_owned(),
                cleanup_state: CleanupState::None,
                reason_code: Some("merging".to_owned()),
            })
            .unwrap();
        s.set_finalization_planned_oid(&fin_id, &cand_g).unwrap();
    }

    let mut reconcile_store = Store::open(&cfg.runtime.db_path).unwrap();
    let report = reconcile_finalizations(&mut reconcile_store, &cfg)
        .await
        .unwrap();
    assert_eq!(report.reconciled_merged, 1);
    assert_eq!(
        store
            .lock()
            .unwrap()
            .get_task_record(&task_g.id)
            .unwrap()
            .finalize_state,
        FinalizeState::Merged
    );
}

#[tokio::test]
async fn begin_finalization_cas_conflict_and_reconcile_cleans_stale_integ_worktree() {
    let dir = tempdir().unwrap();
    let (repo_root, base_oid) = init_temp_repo(dir.path());
    let cfg = write_test_config(dir.path(), &repo_root);
    let mut store = Store::open(&cfg.runtime.db_path).unwrap();
    store.sync_repos(&cfg).unwrap();

    // 1. Queued task cannot begin_finalization(Merge).
    let brief_q = make_brief(vec!["pass_check"], vec!["src/**"], "req_cas_q");
    let task_q = enqueue_task(&mut store, &brief_q, &base_oid, "req_cas_q");
    let err_q = store
        .begin_finalization(&NewFinalizationRecord {
            task_id: task_q.id.clone(),
            approved_digest: base_oid.clone(),
            action: FinalizeAction::Merge,
            target_ref: "refs/heads/orch/integration".to_owned(),
            old_oid: base_oid.clone(),
            new_oid: None,
            phase: FinalizeState::Merging.as_str().to_owned(),
            cleanup_state: CleanupState::None,
            reason_code: Some("merging".to_owned()),
        })
        .unwrap_err();
    assert!(matches!(err_q, StoreError::FinalizeConflict { .. }));

    // 2. Ready task allows first begin_finalization, rejects second concurrent one.
    let brief_r = make_brief(vec!["pass_check"], vec!["src/**"], "req_cas_r");
    let (task_r, _wt_r) =
        enqueue_and_create_worktree(&cfg, &repo_root, &brief_r, &base_oid, "req_cas_r").await;
    let fin_rec = NewFinalizationRecord {
        task_id: task_r.id.clone(),
        approved_digest: base_oid.clone(),
        action: FinalizeAction::Merge,
        target_ref: "refs/heads/orch/integration".to_owned(),
        old_oid: base_oid.clone(),
        new_oid: None,
        phase: FinalizeState::Merging.as_str().to_owned(),
        cleanup_state: CleanupState::None,
        reason_code: Some("merging".to_owned()),
    };
    let _fin_id = store.begin_finalization(&fin_rec).unwrap();
    let err_dup = store.begin_finalization(&fin_rec).unwrap_err();
    assert!(matches!(err_dup, StoreError::FinalizeConflict { .. }));

    // 3. Stale integ_worktree:<task_id> and _integ_* worktree are cleaned up on reconcile.
    let stale_integ = cfg
        .runtime
        .worktree_root
        .join(format!("_integ_{}_stale", task_r.id));
    fs::create_dir_all(&cfg.runtime.worktree_root).unwrap();
    run_git_sync(
        &repo_root,
        &[
            "worktree",
            "add",
            "--detach",
            &stale_integ.to_string_lossy(),
            &base_oid,
        ],
    );
    assert!(stale_integ.exists());
    let kv_key = format!("integ_worktree:{}", task_r.id);
    store
        .set_runtime_kv(&kv_key, Some(&stale_integ.to_string_lossy()))
        .unwrap();

    reconcile_finalizations(&mut store, &cfg).await.unwrap();
    assert_eq!(store.get_runtime_kv(&kv_key).unwrap(), None);
    assert!(
        !stale_integ.exists(),
        "stale _integ_* worktree must be removed"
    );
}

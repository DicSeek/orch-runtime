use std::{fs, path::Path, process::Command, thread};

use orch_runtime::{
    diagnostics::{bind_panic_log, error_log_path, panic_log_path},
    store::Store,
};
use serde_json::Value;

fn init_git_repo(repo_dir: &Path) {
    fs::create_dir_all(repo_dir).unwrap();
    let git = |args: &[&str]| {
        let out = Command::new("git")
            .args(args)
            .current_dir(repo_dir)
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "git {:?} failed: {}",
            args,
            String::from_utf8_lossy(&out.stderr)
        );
    };
    git(&["init"]);
    git(&["config", "user.name", "Test"]);
    git(&["config", "user.email", "test@example.invalid"]);
    fs::write(repo_dir.join("README.md"), "init\n").unwrap();
    git(&["add", "README.md"]);
    git(&["commit", "-m", "init"]);
    git(&["branch", "orch/integration", "HEAD"]);
}

#[test]
fn panic_hook_and_runtime_failures_surface_redacted_diagnostics() {
    let dir = tempfile::tempdir().unwrap();
    let repo = dir.path().join("repo");
    init_git_repo(&repo);

    let config_path = dir.path().join("orch.toml");
    let raw_example = include_str!("../orch.example.toml");
    let repo_escaped = repo.display().to_string().replace('\\', "\\\\");
    let config_toml = raw_example.replace(
        r"root = 'C:\path\to\sample-rust-repo'",
        &format!("root = \"{repo_escaped}\""),
    );
    fs::write(&config_path, config_toml).unwrap();

    // Initialize and bind the database via `orch maint`.
    let maint = Command::new(env!("CARGO_BIN_EXE_orch"))
        .args(["maint", "--config"])
        .arg(&config_path)
        .current_dir(dir.path())
        .output()
        .unwrap();
    assert!(
        maint.status.success(),
        "maint failed: {}",
        String::from_utf8_lossy(&maint.stderr)
    );

    let db_path = dir.path().join("state").join("orch.sqlite3");
    let panic_file = panic_log_path(&db_path);
    assert!(
        !panic_file.exists(),
        "panic.jsonl must not exist before a panic occurs"
    );

    // Record an internal failure through Store::observe containing local paths.
    {
        let mut store = Store::open(&db_path).unwrap();
        store.observe::<(), _>(
            Err(r"worktree lock busy at D:\private_workspace\tree_01 and /Users/alice/key.pem"),
            "task_worktree_cleanup",
        );
    }

    // Bind the real process panic hook and trigger a genuine panic on a worker thread.
    bind_panic_log(&db_path);
    let join_res = thread::Builder::new()
        .name("diag-panic-worker".to_owned())
        .spawn(|| {
            panic!(r"scheduler invariant broken at C:\Users\secret_owner\state\orch.sqlite3");
        })
        .unwrap()
        .join();
    assert!(join_res.is_err(), "worker thread should have panicked");

    // Verify panic.jsonl is written, valid JSONL, and strictly redacted.
    let panic_raw = fs::read_to_string(&panic_file).unwrap();
    assert!(!panic_raw.contains("secret_owner"));
    assert!(!panic_raw.contains("orch.sqlite3"));
    let panic_entry: Value = serde_json::from_str(panic_raw.trim()).unwrap();
    assert_eq!(panic_entry["schema_version"], 1);
    assert_eq!(panic_entry["thread"], "diag-panic-worker");
    assert_eq!(
        panic_entry["location"]["file"],
        "tests/diagnostics_hooks.rs"
    );
    assert!(panic_entry["message"]
        .as_str()
        .unwrap()
        .contains("<LOCAL_PATH>"));

    // Verify `orch check-config --check-ledger` surfaces both runtime_failures and panic records read-only.
    let check_out = Command::new(env!("CARGO_BIN_EXE_orch"))
        .args(["check-config", "--config"])
        .arg(&config_path)
        .arg("--check-ledger")
        .env("ORCH_TEST_SECRET_TOKEN", "SensitiveValue9876")
        .current_dir(dir.path())
        .output()
        .unwrap();
    assert!(
        check_out.status.success(),
        "check-config failed: {}",
        String::from_utf8_lossy(&check_out.stderr)
    );
    let stdout_str = String::from_utf8(check_out.stdout).unwrap();
    assert!(!stdout_str.contains("private_workspace"));
    assert!(!stdout_str.contains("alice"));
    assert!(!stdout_str.contains("secret_owner"));

    let summary: Value = serde_json::from_str(&stdout_str).unwrap();
    assert_eq!(summary["ledger_match"], true);
    assert_eq!(summary["panic_count"], 1);
    assert_eq!(summary["recent_panics"].as_array().unwrap().len(), 1);

    let failures = summary["runtime_failures"].as_array().unwrap();
    assert_eq!(failures.len(), 1);
    assert_eq!(failures[0]["operation"], "task_worktree_cleanup");
    assert_eq!(failures[0]["count"], 1);
    assert_eq!(failures[0]["retry_required"], true);
    assert!(failures[0]["reason"]
        .as_str()
        .unwrap()
        .contains("<LOCAL_PATH>"));

    // Once the operation succeeds, `failure:*` clears while historical panic_count stays intact.
    {
        let mut store = Store::open(&db_path).unwrap();
        store.observe::<(), &str>(Ok(()), "task_worktree_cleanup");
    }
    let check_cleared = Command::new(env!("CARGO_BIN_EXE_orch"))
        .args(["check-config", "--config"])
        .arg(&config_path)
        .arg("--check-ledger")
        .current_dir(dir.path())
        .output()
        .unwrap();
    assert!(check_cleared.status.success());
    let cleared: Value = serde_json::from_slice(&check_cleared.stdout).unwrap();
    assert_eq!(cleared["runtime_failures"].as_array().unwrap().len(), 0);
    assert_eq!(cleared["panic_count"], 1);
    assert_eq!(cleared["error_log_count"], 0);
}

#[test]
fn cli_pre_enqueue_and_peripheral_gemlatch_errors_persist_and_redact() {
    let dir = tempfile::tempdir().unwrap();
    let repo = dir.path().join("repo");
    init_git_repo(&repo);

    // Create a fake peripheral GemLatch layout with `.runtime/errors.jsonl` two levels up from `target/release/gemlatch.exe`.
    let gemlatch_root = dir.path().join("gemlatch_ext");
    let gemlatch_bin_dir = gemlatch_root.join("target").join("release");
    let gemlatch_runtime_dir = gemlatch_root.join(".runtime");
    fs::create_dir_all(&gemlatch_bin_dir).unwrap();
    fs::create_dir_all(&gemlatch_runtime_dir).unwrap();
    let gemlatch_bin = gemlatch_bin_dir.join("gemlatch.exe");
    fs::write(&gemlatch_bin, b"stub").unwrap();

    let config_path = dir.path().join("orch.toml");
    let raw_example = include_str!("../orch.example.toml");
    let repo_escaped = repo.display().to_string().replace('\\', "\\\\");
    let gem_escaped = gemlatch_bin.display().to_string().replace('\\', "\\\\");
    let config_toml = raw_example
        .replace(
            r"root = 'C:\path\to\sample-rust-repo'",
            &format!("root = \"{repo_escaped}\""),
        )
        .replace(
            r"gemlatch_bin = 'C:\path\to\gemlatch.exe'",
            &format!("gemlatch_bin = \"{gem_escaped}\""),
        );
    fs::write(&config_path, config_toml).unwrap();

    let maint = Command::new(env!("CARGO_BIN_EXE_orch"))
        .args(["maint", "--config"])
        .arg(&config_path)
        .current_dir(dir.path())
        .output()
        .unwrap();
    assert!(maint.status.success());

    let db_path = dir.path().join("state").join("orch.sqlite3");
    let err_file = error_log_path(&db_path);
    assert!(
        !err_file.exists(),
        "errors.jsonl must not exist before a transient client error occurs"
    );

    // 1. Clap CLI argument error on `orch run` (missing --request-id).
    let clap_fail = Command::new(env!("CARGO_BIN_EXE_orch"))
        .args(["run", "--config"])
        .arg(&config_path)
        .args(["--brief-file", r"C:\Users\secret_cli_user\missing.json"])
        .env_remove("ORCH_ERROR_LOG_PATH")
        .current_dir(dir.path())
        .output()
        .unwrap();
    assert_eq!(clap_fail.status.code(), Some(2));

    // 2. Pre-enqueue invalid UUID `--request-id`.
    let bad_uuid = Command::new(env!("CARGO_BIN_EXE_orch"))
        .args(["run", "--config"])
        .arg(&config_path)
        .args([
            "--brief-file",
            r"D:\private_client\secret_brief.json",
            "--request-id",
            "not-a-uuid",
        ])
        .env_remove("ORCH_ERROR_LOG_PATH")
        .current_dir(dir.path())
        .output()
        .unwrap();
    assert_eq!(bad_uuid.status.code(), Some(22));
    assert!(String::from_utf8_lossy(&bad_uuid.stderr).contains("invalid_request_id"));

    // 3. Pre-enqueue brief validation error (corrupt JSON / missing brief at local path).
    let bad_brief = Command::new(env!("CARGO_BIN_EXE_orch"))
        .args(["run", "--config"])
        .arg(&config_path)
        .args([
            "--brief-file",
            r"C:\Users\secret_cli_user\missing_brief.json",
            "--request-id",
            "00000000-0000-4000-8000-000000000001",
        ])
        .env_remove("ORCH_ERROR_LOG_PATH")
        .current_dir(dir.path())
        .output()
        .unwrap();
    assert_eq!(bad_brief.status.code(), Some(22));
    assert!(String::from_utf8_lossy(&bad_brief.stderr).contains("validation_error"));

    // Verify `orch.errors.jsonl` captured all 3 transient client errors with strict path redaction.
    let raw_errors = fs::read_to_string(&err_file).unwrap();
    assert!(!raw_errors.contains("secret_cli_user"));
    assert!(!raw_errors.contains("private_client"));
    let lines: Vec<Value> = raw_errors
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    assert_eq!(lines.len(), 3);
    assert_eq!(lines[0]["source"], "orch-cli");
    assert_eq!(lines[0]["code"], "invalid_cli_args");
    assert_eq!(lines[1]["code"], "invalid_request_id");
    assert_eq!(lines[2]["code"], "validation_error");
    assert!(lines[2]["message"]
        .as_str()
        .unwrap()
        .contains("<LOCAL_PATH>"));

    // 4. Simulate standalone GemLatch peripheral DOM error in `<gemlatch_root>/.runtime/errors.jsonl`.
    fs::write(
        gemlatch_runtime_dir.join("errors.jsonl"),
        concat!(
            r#"{"schema_version":1,"occurred_at":"2026-12-26T23:59:59Z","source":"gemlatch","stage":"gemini_dom","code":"input_not_found","build":"0.8.1","pid":777,"message":"DOM selector failed at C:\\Users\\dom_secret\\profile"}"#,
            "\n"
        ),
    )
    .unwrap();

    // `check-config --check-ledger` aggregates both `orch.errors.jsonl` and peripheral GemLatch `.runtime/errors.jsonl` read-only.
    let check_out = Command::new(env!("CARGO_BIN_EXE_orch"))
        .args(["check-config", "--config"])
        .arg(&config_path)
        .arg("--check-ledger")
        .env_remove("ORCH_ERROR_LOG_PATH")
        .current_dir(dir.path())
        .output()
        .unwrap();
    assert!(check_out.status.success());
    let stdout_str = String::from_utf8(check_out.stdout).unwrap();
    assert!(!stdout_str.contains("dom_secret"));
    assert!(!stdout_str.contains("secret_cli_user"));
    let summary: Value = serde_json::from_str(&stdout_str).unwrap();
    assert_eq!(summary["error_log_count"], 4);
    let recent = summary["recent_errors"].as_array().unwrap();
    assert_eq!(recent.len(), 4);
    assert!(recent
        .iter()
        .any(|item| item["source"] == "gemlatch" && item["code"] == "input_not_found"));
}

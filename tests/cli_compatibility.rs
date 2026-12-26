use serde_json::Value;
use std::{fs, process::Command};

#[test]
fn version_and_check_config_are_offline_and_read_only() {
    let dir = tempfile::tempdir().unwrap();
    let cli = || {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_orch"));
        cmd.current_dir(dir.path());
        cmd
    };
    let version = cli().arg("--version").output().unwrap();
    assert!(version.status.success());
    let version = String::from_utf8(version.stdout).unwrap();
    assert!(version.starts_with(concat!("orch ", env!("CARGO_PKG_VERSION"), " (source ")));
    let config = dir.path().join("config.toml");
    let text = include_str!("../orch.example.toml").replace("second_review = \"key_only\"", "");
    fs::write(&config, &text).unwrap();
    let check = || {
        cli()
            .args(["check-config", "--config", "config.toml"])
            .output()
            .unwrap()
    };
    let out = check();
    assert!(out.status.success());
    let summary: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(summary["second_review"], "key_only");
    assert!(summary.get("ledger_match").is_none());
    let unbound = cli()
        .args(["check-config", "--config", "config.toml", "--check-ledger"])
        .output()
        .unwrap();
    assert_eq!(unbound.status.code(), Some(10));
    assert_eq!(
        serde_json::from_slice::<Value>(&unbound.stdout).unwrap()["ledger_match"],
        false
    );
    assert_eq!(
        summary["build"],
        version.trim().strip_prefix("orch ").unwrap()
    );
    fs::write(
        &config,
        text.replace(
            "[workers.hydrogen]",
            "[workers.hydrogen]\ncommand = 'not-to-be-printed'",
        ),
    )
    .unwrap();
    let invalid = check();
    assert!(!invalid.status.success());
    assert!(!String::from_utf8_lossy(&invalid.stderr).contains("not-to-be-printed"));
    fs::write(&config, "secret = 'unterminated-private-value").unwrap();
    let invalid = check();
    assert!(!invalid.status.success());
    assert!(String::from_utf8_lossy(&invalid.stderr).contains("invalid_config"));
    assert!(!String::from_utf8_lossy(&invalid.stderr).contains("private-value"));
    assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 1);
}

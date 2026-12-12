use std::{
    fs,
    path::{Path, PathBuf},
    process::{Command, Stdio},
    sync::atomic::{AtomicU64, Ordering},
    thread,
    time::{Duration, Instant},
};

use serde_json::Value;

const TIMEOUT: Duration = Duration::from_secs(10);
static NEXT_TEMP: AtomicU64 = AtomicU64::new(0);

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum ApiRiskSignal {
    Clear,
    PublicApiChanged,
    ApiUnknown,
    Unavailable,
}

impl ApiRiskSignal {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Clear => "clear",
            Self::PublicApiChanged => "public_api_changed",
            Self::ApiUnknown => "api_unknown",
            Self::Unavailable => "api_signal_unavailable",
        }
    }
}

#[derive(Clone, Debug)]
pub(crate) struct ChangedFile {
    pub status: String,
    pub path: String,
    pub old_path: Option<String>,
}

struct TempDir(PathBuf);
impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn temp_dir(root: &Path) -> std::io::Result<TempDir> {
    fs::create_dir_all(root)?;
    for _ in 0..20 {
        let id = NEXT_TEMP.fetch_add(1, Ordering::Relaxed);
        let path = root.join(format!("mergetx-risk-{}-{id}", std::process::id()));
        match fs::create_dir(&path) {
            Ok(()) => return Ok(TempDir(path)),
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => continue,
            Err(error) => return Err(error),
        }
    }
    Err(std::io::Error::new(
        std::io::ErrorKind::AlreadyExists,
        "temporary directory collision",
    ))
}

fn extract(repo: &Path, oid: &str, path: &str, output: &Path) -> std::io::Result<()> {
    let bytes = Command::new("git")
        .current_dir(repo)
        .args(["show", &format!("{oid}:{path}")])
        .output()?;
    if !bytes.status.success() {
        return Err(std::io::Error::other("could not extract git blob"));
    }
    fs::write(output, bytes.stdout)
}

fn run(bin: &Path, base: &Path, head: &Path, rel_path: &str) -> Option<(i32, Vec<u8>)> {
    let mut command;
    #[cfg(windows)]
    {
        let target = if bin.components().count() > 1 {
            bin.is_file().then_some(bin.to_path_buf())
        } else {
            std::env::var_os("PATH").and_then(|search| {
                std::env::split_paths(&search)
                    .flat_map(|dir| {
                        [
                            bin.to_path_buf(),
                            bin.with_extension("exe"),
                            bin.with_extension("cmd"),
                        ]
                        .map(|name| dir.join(name))
                    })
                    .find(|path| path.is_file())
            })
        }?;
        command = Command::new("cmd");
        command.args(["/C"]).arg(target);
    }
    #[cfg(not(windows))]
    {
        command = Command::new(bin);
    }
    let mut child = command
        .arg("diff-symbols")
        .arg(base)
        .arg(head)
        .arg("--path")
        .arg(rel_path)
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .ok()?;
    let start = Instant::now();
    loop {
        match child.try_wait().ok()? {
            Some(status) => {
                let output = child.wait_with_output().ok()?;
                return Some((status.code()?, output.stdout));
            }
            None if start.elapsed() < TIMEOUT => thread::sleep(Duration::from_millis(10)),
            None => {
                let _ = child.kill();
                let _ = child.wait();
                return None;
            }
        }
    }
}

fn classify_output(status: i32, output: &[u8]) -> ApiRiskSignal {
    match status {
        1 | 2 => ApiRiskSignal::ApiUnknown,
        0 => {
            let Ok(Value::Array(items)) = serde_json::from_slice::<Value>(output) else {
                return ApiRiskSignal::Unavailable;
            };
            let mut changed = false;
            for item in items {
                let Some(value) = item.get("api_surface_changed").and_then(Value::as_bool) else {
                    return ApiRiskSignal::Unavailable;
                };
                changed |= value;
            }
            if changed {
                ApiRiskSignal::PublicApiChanged
            } else {
                ApiRiskSignal::Clear
            }
        }
        _ => ApiRiskSignal::Unavailable,
    }
}

pub(crate) fn classify(
    repo: &Path,
    scratch: &Path,
    mergetx_bin: &Path,
    base_oid: &str,
    candidate_oid: &str,
    files: &[ChangedFile],
) -> ApiRiskSignal {
    let rust_files: Vec<_> = files
        .iter()
        .filter(|file| {
            file.path.ends_with(".rs")
                || file
                    .old_path
                    .as_deref()
                    .is_some_and(|path| path.ends_with(".rs"))
        })
        .collect();
    if rust_files.is_empty() {
        return ApiRiskSignal::Clear;
    }
    let Ok(temp) = temp_dir(scratch) else {
        return ApiRiskSignal::Unavailable;
    };
    let mut aggregate = ApiRiskSignal::Clear;
    for (index, file) in rust_files.iter().enumerate() {
        let base_file = temp.0.join(format!("{index}-base.rs"));
        let head_file = temp.0.join(format!("{index}-head.rs"));
        let base_path = file.old_path.as_deref().unwrap_or(&file.path);
        if file.status.starts_with('A') {
            if fs::write(&base_file, []).is_err() {
                return ApiRiskSignal::Unavailable;
            }
        } else if extract(repo, base_oid, base_path, &base_file).is_err() {
            return ApiRiskSignal::Unavailable;
        }
        if file.status.starts_with('D') {
            if fs::write(&head_file, []).is_err() {
                return ApiRiskSignal::Unavailable;
            }
        } else if extract(repo, candidate_oid, &file.path, &head_file).is_err() {
            return ApiRiskSignal::Unavailable;
        }
        let Some((status, output)) = run(mergetx_bin, &base_file, &head_file, &file.path) else {
            return ApiRiskSignal::Unavailable;
        };
        match classify_output(status, &output) {
            ApiRiskSignal::PublicApiChanged => aggregate = ApiRiskSignal::PublicApiChanged,
            ApiRiskSignal::ApiUnknown if aggregate == ApiRiskSignal::Clear => {
                aggregate = ApiRiskSignal::ApiUnknown
            }
            ApiRiskSignal::Unavailable => return ApiRiskSignal::Unavailable,
            _ => {}
        }
    }
    aggregate
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        fs,
        path::PathBuf,
        sync::atomic::{AtomicU64, Ordering},
    };

    static NEXT: AtomicU64 = AtomicU64::new(0);
    struct Fixture(PathBuf);
    impl Fixture {
        fn new() -> Self {
            let path = std::env::temp_dir().join(format!(
                "mergetx-test-{}-{}",
                std::process::id(),
                NEXT.fetch_add(1, Ordering::Relaxed)
            ));
            fs::create_dir_all(&path).unwrap();
            Self(path)
        }
        fn git(&self, args: &[&str]) -> String {
            let out = Command::new("git")
                .current_dir(&self.0)
                .args(args)
                .output()
                .unwrap();
            assert!(
                out.status.success(),
                "{}",
                String::from_utf8_lossy(&out.stderr)
            );
            String::from_utf8_lossy(&out.stdout).trim().to_owned()
        }
        fn repo(&self) -> (String, String) {
            self.git(&["init", "-q"]);
            self.git(&["config", "user.email", "test@example.invalid"]);
            self.git(&["config", "user.name", "Test"]);
            fs::write(self.0.join("a.rs"), "pub fn old() {}\n").unwrap();
            self.git(&["add", "."]);
            self.git(&["commit", "-qm", "base"]);
            let base = self.git(&["rev-parse", "HEAD"]);
            fs::write(self.0.join("a.rs"), "pub fn new() {}\n").unwrap();
            self.git(&["commit", "-qam", "head"]);
            let head = self.git(&["rev-parse", "HEAD"]);
            (base, head)
        }
        fn stub(&self, exit: i32, output: &str) -> PathBuf {
            #[cfg(unix)]
            let (name, body) = (
                "mergetx",
                format!(
                    "#!/bin/sh\nprintf '%s' '{}'\nexit {}\n",
                    output.replace('\'', "'\\''"),
                    exit
                ),
            );
            #[cfg(windows)]
            let (name, body) = (
                "mergetx.cmd",
                format!("@echo off\necho {}\nexit /b {}\n", output, exit),
            );
            let path = self.0.join(name);
            fs::write(&path, body).unwrap();
            #[cfg(unix)]
            {
                {
                    use std::os::unix::fs::PermissionsExt;
                    fs::set_permissions(&path, fs::Permissions::from_mode(0o755)).unwrap();
                }
            }
            path
        }
        fn classify(&self, bin: &Path, files: &[ChangedFile]) -> ApiRiskSignal {
            let (base, head) = self.repo();
            classify(&self.0, &self.0.join("scratch"), bin, &base, &head, files)
        }
    }
    impl Drop for Fixture {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }
    fn rust_file() -> ChangedFile {
        ChangedFile {
            status: "M".into(),
            path: "a.rs".into(),
            old_path: None,
        }
    }

    #[test]
    fn classifies_symbol_results_and_failures() {
        let fixture = Fixture::new();
        let clear = fixture.stub(0, "[]");
        assert_eq!(
            fixture.classify(&clear, &[rust_file()]),
            ApiRiskSignal::Clear
        );
        let changed = fixture.stub(0, r#"[{"api_surface_changed":true}]"#);
        assert_eq!(
            fixture.classify(&changed, &[rust_file()]),
            ApiRiskSignal::PublicApiChanged
        );
        let opaque = fixture.stub(2, "");
        assert_eq!(
            fixture.classify(&opaque, &[rust_file()]),
            ApiRiskSignal::ApiUnknown
        );
        let malformed = fixture.stub(0, "not json");
        assert_eq!(
            fixture.classify(&malformed, &[rust_file()]),
            ApiRiskSignal::Unavailable
        );
        assert_eq!(
            fixture.classify(&fixture.0.join("missing"), &[rust_file()]),
            ApiRiskSignal::Unavailable
        );
    }

    #[test]
    fn skips_non_rust_changes() {
        let fixture = Fixture::new();
        let file = ChangedFile {
            status: "M".into(),
            path: "readme.md".into(),
            old_path: None,
        };
        assert_eq!(
            classify(
                &fixture.0,
                &fixture.0,
                &fixture.0.join("missing"),
                "",
                "",
                &[file]
            ),
            ApiRiskSignal::Clear
        );
    }
}

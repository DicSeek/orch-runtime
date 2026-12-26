pub mod codex;
pub mod gemlatch;

use std::{
    env,
    io::{Read, Write},
    net::{IpAddr, Ipv4Addr, SocketAddr, TcpStream},
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::Duration,
};

use chrono::Utc;
use tokio_util::sync::CancellationToken;

use crate::{
    config::Config,
    domain::{FailureClass, Worker},
    platform::{run_command_in_job, CommandSpec},
    scheduler::{
        AttemptOutcome, AttemptRequest, BoxFuture, ChannelHealthStatus, HealthChecker,
        WorkerExecutor,
    },
    store::{BreakerKey, Store},
};

use self::{codex::CodexExecutor, gemlatch::GemLatchExecutor};

pub const MAX_SANITIZED_ARTIFACT_BYTES: usize = 64 * 1024;

pub struct RealWorkerExecutor {
    codex: CodexExecutor,
    gemlatch: GemLatchExecutor,
}

impl RealWorkerExecutor {
    pub fn new(store: Arc<Mutex<Store>>, config: Config) -> Self {
        Self {
            codex: CodexExecutor::new(Arc::clone(&store), config.clone()),
            gemlatch: GemLatchExecutor::new(store, config),
        }
    }
}

impl WorkerExecutor for RealWorkerExecutor {
    fn execute<'a>(&'a self, req: AttemptRequest) -> BoxFuture<'a, AttemptOutcome> {
        Box::pin(async move {
            match req.worker {
                Worker::Sol => self.codex.execute(req).await,
                Worker::Hydrogen => self.gemlatch.execute(req).await,
            }
        })
    }
}

pub struct RealHealthChecker {
    config: Config,
    store: Option<Arc<Mutex<Store>>>,
}

impl RealHealthChecker {
    pub fn new(config: Config) -> Self {
        Self {
            config,
            store: None,
        }
    }

    pub fn with_store(config: Config, store: Arc<Mutex<Store>>) -> Self {
        Self {
            config,
            store: Some(store),
        }
    }

    fn apply_breaker_overlay(&self, mut status: ChannelHealthStatus) -> ChannelHealthStatus {
        let Some(store_arc) = &self.store else {
            return status;
        };
        let key = BreakerKey::for_worker(status.worker, &self.config);
        if let Ok(store) = store_arc.lock() {
            if let Ok(Some(breaker)) = store.get_breaker(&key) {
                let now = Utc::now();
                status.breaker_state = breaker.state.clone();
                status.open_until = breaker.open_until;
                status.consecutive_failures = breaker.consecutive_failures;
                if breaker.last_failure_class.is_some() {
                    status.last_failure_class = breaker.last_failure_class;
                }
                if breaker.state == "open" && breaker.open_until.is_some_and(|u| now < u) {
                    status.available = false;
                }
            }
        }
        status
    }

    async fn check_sol(&self) -> ChannelHealthStatus {
        let sol = &self.config.workers.sol;
        if let Err(err) = sol.validate_allowlist() {
            return ChannelHealthStatus {
                worker: Worker::Sol,
                available: false,
                breaker_state: "closed".to_owned(),
                open_until: None,
                consecutive_failures: 0,
                last_failure_class: Some(FailureClass::ConfigOrModelError),
                detail: Some(err.to_string()),
            };
        }

        let Some(bin_path) = resolve_executable(&sol.codex_bin) else {
            return ChannelHealthStatus {
                worker: Worker::Sol,
                available: false,
                breaker_state: "closed".to_owned(),
                open_until: None,
                consecutive_failures: 0,
                last_failure_class: Some(FailureClass::ConfigOrModelError),
                detail: Some("codex_bin not found".to_owned()),
            };
        };

        let cwd = env::current_dir().unwrap_or_else(|_| PathBuf::from("."));
        let spec = build_command_spec(&bin_path, &["--version".to_owned()], &cwd);
        match run_command_in_job(spec, Duration::from_secs(5), CancellationToken::new()).await {
            Ok(out) if out.success() => ChannelHealthStatus {
                worker: Worker::Sol,
                available: true,
                breaker_state: "closed".to_owned(),
                open_until: None,
                consecutive_failures: 0,
                last_failure_class: None,
                detail: Some("codex_bin reachable".to_owned()),
            },
            Ok(out) if out.timed_out => ChannelHealthStatus {
                worker: Worker::Sol,
                available: false,
                breaker_state: "closed".to_owned(),
                open_until: None,
                consecutive_failures: 0,
                last_failure_class: Some(FailureClass::Timeout),
                detail: Some("codex --version timed out".to_owned()),
            },
            Ok(_) => ChannelHealthStatus {
                worker: Worker::Sol,
                available: false,
                breaker_state: "closed".to_owned(),
                open_until: None,
                consecutive_failures: 0,
                last_failure_class: Some(FailureClass::ExecutionError),
                detail: Some("codex --version failed".to_owned()),
            },
            Err(err) => ChannelHealthStatus {
                worker: Worker::Sol,
                available: false,
                breaker_state: "closed".to_owned(),
                open_until: None,
                consecutive_failures: 0,
                last_failure_class: Some(FailureClass::ExecutionError),
                detail: Some(format!("codex probe error: {err}")),
            },
        }
    }

    pub(crate) async fn check_hydrogen_at(&self, local_port: Option<u16>) -> ChannelHealthStatus {
        let hydro = &self.config.workers.hydrogen;
        if hydro
            .gemlatch_bin
            .as_deref()
            .and_then(resolve_executable)
            .is_none()
        {
            return ChannelHealthStatus {
                worker: Worker::Hydrogen,
                available: false,
                breaker_state: "closed".to_owned(),
                open_until: None,
                consecutive_failures: 0,
                last_failure_class: Some(FailureClass::ConfigOrModelError),
                detail: Some("gemlatch_bin not found".to_owned()),
            };
        }

        let Some(port) = local_port
            .or_else(|| resolve_loopback_port(&hydro.gateway_endpoint_env))
            .filter(|v| *v > 0)
        else {
            return ChannelHealthStatus {
                worker: Worker::Hydrogen,
                available: false,
                breaker_state: "closed".to_owned(),
                open_until: None,
                consecutive_failures: 0,
                last_failure_class: Some(FailureClass::ConfigOrModelError),
                detail: Some(
                    "gateway endpoint env unset or not a valid loopback endpoint".to_owned(),
                ),
            };
        };

        match probe_loopback_health(port, Duration::from_secs(2)).await {
            Ok(()) => ChannelHealthStatus {
                worker: Worker::Hydrogen,
                available: true,
                breaker_state: "closed".to_owned(),
                open_until: None,
                consecutive_failures: 0,
                last_failure_class: None,
                detail: Some(format!("loopback 127.0.0.1:{port}/health ok")),
            },
            Err(reason) => ChannelHealthStatus {
                worker: Worker::Hydrogen,
                available: false,
                breaker_state: "closed".to_owned(),
                open_until: None,
                consecutive_failures: 0,
                last_failure_class: Some(FailureClass::Disconnected),
                detail: Some(reason),
            },
        }
    }
}

impl HealthChecker for RealHealthChecker {
    fn check<'a>(&'a self, worker: Worker) -> BoxFuture<'a, ChannelHealthStatus> {
        Box::pin(async move {
            let status = match worker {
                Worker::Sol => self.check_sol().await,
                Worker::Hydrogen => self.check_hydrogen_at(None).await,
            };
            self.apply_breaker_overlay(status)
        })
    }
}

pub(crate) fn resolve_executable(bin: &Path) -> Option<PathBuf> {
    if bin.as_os_str().is_empty() {
        return None;
    }
    if bin.components().count() > 1 || bin.is_absolute() {
        return bin.is_file().then(|| bin.to_path_buf());
    }

    let name = bin.to_string_lossy();
    let candidates: Vec<String> = if bin.extension().is_some() {
        vec![name.into_owned()]
    } else if cfg!(windows) {
        vec![
            format!("{name}.exe"),
            format!("{name}.cmd"),
            format!("{name}.bat"),
            name.into_owned(),
        ]
    } else {
        vec![name.into_owned()]
    };

    if let Some(search_path) = env::var_os("PATH") {
        for dir in env::split_paths(&search_path).filter(|d| d.is_absolute()) {
            for cand in &candidates {
                let full = dir.join(cand);
                if full.is_file() {
                    return Some(full);
                }
            }
        }
    }
    None
}

pub(crate) fn is_cmd_or_bat(path: &Path) -> bool {
    path.extension()
        .and_then(|ext| ext.to_str())
        .is_some_and(|ext| ext.eq_ignore_ascii_case("cmd") || ext.eq_ignore_ascii_case("bat"))
}

pub(crate) fn build_command_spec(executable: &Path, args: &[String], cwd: &Path) -> CommandSpec {
    if cfg!(windows) && is_cmd_or_bat(executable) {
        if let Some(bypassed) = try_bypass_codex_npm_shim(executable, args, cwd) {
            return bypassed;
        }
        CommandSpec::new_cmd_batch(executable, args.to_vec(), cwd)
    } else {
        CommandSpec::new(executable, args.to_vec(), cwd)
    }
}

fn try_bypass_codex_npm_shim(
    executable: &Path,
    args: &[String],
    cwd: &Path,
) -> Option<CommandSpec> {
    let is_codex_shim = executable
        .file_stem()
        .and_then(|s| s.to_str())
        .is_some_and(|s| s.eq_ignore_ascii_case("codex"));
    if !is_codex_shim {
        return None;
    }
    let parent = executable.parent()?;

    let sibling_exe = parent.join("codex.exe");
    if sibling_exe.is_file() {
        return Some(CommandSpec::new(sibling_exe, args.to_vec(), cwd));
    }

    let codex_js = parent
        .join("node_modules")
        .join("@openai")
        .join("codex")
        .join("bin")
        .join("codex.js");
    if codex_js.is_file() {
        let sibling_node = parent.join("node.exe");
        let node_bin = if sibling_node.is_file() {
            Some(sibling_node)
        } else {
            resolve_executable(Path::new("node.exe"))
        };
        if let Some(node) = node_bin {
            let mut node_args = Vec::with_capacity(args.len() + 1);
            node_args.push(codex_js.to_string_lossy().into_owned());
            node_args.extend(args.iter().cloned());
            return Some(CommandSpec::new(node, node_args, cwd));
        }
    }

    None
}

pub(crate) fn resolve_loopback_port(env_name: &str) -> Option<u16> {
    let raw = env::var(env_name).ok()?;
    parse_loopback_port(&raw)
}

pub(crate) fn parse_loopback_port(raw: &str) -> Option<u16> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return None;
    }
    if let Ok(port) = trimmed.parse::<u16>() {
        return (port > 0).then_some(port);
    }
    let without_scheme = trimmed
        .strip_prefix("http://")
        .or_else(|| trimmed.strip_prefix("https://"))
        .unwrap_or(trimmed);
    let authority = without_scheme.split('/').next()?;
    let (host, port_str) = authority.rsplit_once(':')?;
    let host_clean = host.trim_start_matches('[').trim_end_matches(']');
    if !matches!(host_clean, "127.0.0.1" | "localhost" | "::1") {
        return None;
    }
    let port = port_str.parse::<u16>().ok()?;
    (port > 0).then_some(port)
}

fn validate_health(payload: &[u8]) -> Result<(), String> {
    let split = payload
        .windows(4)
        .position(|x| x == b"\r\n\r\n")
        .ok_or("malformed gateway response")?;
    let header = std::str::from_utf8(&payload[..split]).map_err(|_| "invalid gateway header")?;
    let mut status = header.lines().next().unwrap_or_default().split_whitespace();
    if !matches!(status.next(), Some("HTTP/1.0" | "HTTP/1.1")) || status.next() != Some("200") {
        return Err("gateway health status was not 200".into());
    }
    let raw = &payload[split + 4..];
    let body: serde_json::Value = serde_json::from_slice(raw).map_err(|_| "invalid health JSON")?;
    if body["status"] != "ok"
        || body["delegate"] != true
        || !body["lease_error"].is_null()
        || body["managed_recovery"]["status"] == "blocked"
        || body["snapshot_recovery"]["status"] == "blocked"
    {
        return Err("gateway delegation unavailable or recovery blocked".into());
    }
    Ok(())
}

async fn probe_loopback_health(port: u16, timeout: Duration) -> Result<(), String> {
    tokio::time::timeout(
        timeout,
        tokio::task::spawn_blocking(move || {
            let started = std::time::Instant::now();
            let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), port);
            let mut stream = TcpStream::connect_timeout(&addr, timeout)
                .map_err(|_| "loopback /health connect failed".to_owned())?;
            let _ = stream.set_read_timeout(Some(timeout));
            let _ = stream.set_write_timeout(Some(timeout));

            let req = format!(
                "GET /health HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nConnection: close\r\n\r\n"
            );
            stream
                .write_all(req.as_bytes())
                .map_err(|_| "loopback /health write failed".to_owned())?;

            let mut payload = Vec::new();
            let mut buf = [0; 4096];
            loop {
                let remaining = timeout
                    .checked_sub(started.elapsed())
                    .ok_or("gateway health timed out")?;
                stream
                    .set_read_timeout(Some(remaining))
                    .map_err(|_| "gateway health deadline")?;
                let n = stream
                    .read(&mut buf)
                    .map_err(|_| "loopback /health read failed")?;
                if n == 0 {
                    break;
                }
                if payload.len() + n > 65536 {
                    return Err("gateway health size limit".to_owned());
                }
                payload.extend_from_slice(&buf[..n]);
            }
            validate_health(&payload)
        }),
    )
    .await
    .map_err(|_| "gateway health timed out")?
    .map_err(|_| "loopback /health probe task panicked".to_owned())?
}

pub(crate) fn sanitize_diagnostic(text: &str, max_bytes: usize) -> String {
    let mut sanitized = text.to_owned();
    for (name, value) in env::vars() {
        let name = name.to_ascii_uppercase();
        if [
            "TOKEN",
            "SECRET",
            "PASSWORD",
            "CREDENTIAL",
            "API_KEY",
            "ENDPOINT",
        ]
        .iter()
        .any(|part| name.contains(part))
            && value.len() >= 4
        {
            sanitized = sanitized.replace(&value, "[REDACTED]");
        }
    }
    truncate_utf8(&sanitized, max_bytes)
}

pub(crate) fn sanitize_and_bound(text: &str, config: &Config, max_bytes: usize) -> String {
    let mut sanitized = text.to_owned();
    for env_name in [
        &config.workers.sol.credential_env,
        &config.workers.hydrogen.gateway_endpoint_env,
    ] {
        if let Ok(secret) = env::var(env_name) {
            let trimmed = secret.trim();
            if trimmed.len() >= 4 {
                sanitized = sanitized.replace(trimmed, "[REDACTED]");
            }
        }
    }
    truncate_utf8(&sanitized, max_bytes)
}

pub(crate) fn truncate_utf8(s: &str, max_bytes: usize) -> String {
    if s.len() <= max_bytes {
        return s.to_owned();
    }
    let mut end = max_bytes;
    while end > 0 && !s.is_char_boundary(end) {
        end -= 1;
    }
    s[..end].to_owned()
}

#[cfg(test)]
mod health_tests {
    use super::validate_health;
    #[test]
    fn only_valid_local_delegate_is_available() {
        for (body, expected) in [
            ("ok", false),
            (r#"{"status":"ok","delegate":false}"#, false),
            (
                r#"{"status":"ok","delegate":true,"lease_error":"blocked"}"#,
                false,
            ),
            (r#"{"status":"ok","delegate":true}"#, true),
        ] {
            assert_eq!(
                validate_health(format!("HTTP/1.1 200 OK\r\n\r\n{body}").as_bytes()).is_ok(),
                expected
            );
        }
    }
}

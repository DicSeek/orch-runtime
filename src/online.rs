//! A read-only observation must never start a scheduler or send a worker request.
use crate::{
    config::ConfigurationOwner,
    domain::Worker,
    platform::path_identity,
    store::{BreakerKey, Store, StoreError},
};
use chrono::Utc;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::{
    io,
    path::Path,
    sync::OnceLock,
    time::{Duration, Instant},
};

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct SchedulerIdentity {
    pub pid: u32,
    started: u64,
    image: String,
    build: String,
    pub resident: bool,
}

pub(crate) static OWNER: OnceLock<SchedulerIdentity> = OnceLock::new();

impl SchedulerIdentity {
    pub(crate) fn current(resident: bool) -> io::Result<Self> {
        let pid = std::process::id();
        let (started, image) = process(pid)?;
        Ok(Self {
            pid,
            started,
            image,
            build: env!("ORCH_BUILD").into(),
            resident,
        })
    }
    fn alive(&self) -> bool {
        process(self.pid).is_ok_and(|(start, image)| start == self.started && self.image == image)
    }
}

#[cfg(windows)]
fn process(pid: u32) -> io::Result<(u64, String)> {
    use std::os::windows::io::{AsRawHandle, FromRawHandle, OwnedHandle};
    use windows_sys::Win32::{
        Foundation::FILETIME,
        System::Threading::{
            GetExitCodeProcess, GetProcessTimes, OpenProcess, QueryFullProcessImageNameW,
            PROCESS_QUERY_LIMITED_INFORMATION,
        },
    };
    // Query access only. Keep one handle for all three queries to avoid PID reuse races.
    let raw = unsafe { OpenProcess(PROCESS_QUERY_LIMITED_INFORMATION, 0, pid) };
    if raw.is_null() {
        return Err(io::Error::last_os_error());
    }
    let handle = unsafe { OwnedHandle::from_raw_handle(raw) };
    let raw = handle.as_raw_handle();
    let mut times = [FILETIME {
        dwLowDateTime: 0,
        dwHighDateTime: 0,
    }; 4];
    let mut buf = vec![0u16; 32768];
    let mut len = buf.len() as u32;
    let mut code = 0;
    // All buffers outlive the calls and the image length is measured in UTF-16 units.
    unsafe {
        if GetProcessTimes(
            raw,
            &mut times[0],
            &mut times[1],
            &mut times[2],
            &mut times[3],
        ) == 0
            || QueryFullProcessImageNameW(raw, 0, buf.as_mut_ptr(), &mut len) == 0
            || GetExitCodeProcess(raw, &mut code) == 0
        {
            return Err(io::Error::last_os_error());
        }
    }
    if code != 259 {
        return Err(io::ErrorKind::NotFound.into());
    }
    let created = (u64::from(times[0].dwHighDateTime) << 32) | u64::from(times[0].dwLowDateTime);
    Ok((
        created,
        path_identity(Path::new(&String::from_utf16_lossy(&buf[..len as usize]))),
    ))
}

#[cfg(target_os = "linux")]
fn process(pid: u32) -> io::Result<(u64, String)> {
    let stat = std::fs::read_to_string(format!("/proc/{pid}/stat"))?;
    let start = stat
        .rsplit_once(')')
        .and_then(|(_, s)| s.split_whitespace().nth(19))
        .and_then(|s| s.parse().ok())
        .ok_or(io::ErrorKind::InvalidData)?;
    Ok((
        start,
        path_identity(&std::fs::read_link(format!("/proc/{pid}/exe"))?),
    ))
}

#[cfg(not(any(windows, target_os = "linux")))]
fn process(pid: u32) -> io::Result<(u64, String)> {
    if pid != std::process::id() {
        return Err(io::ErrorKind::Unsupported.into());
    }
    Ok((0, path_identity(&std::env::current_exe()?)))
}

pub(crate) async fn observe(path: &Path, stop: bool) -> Result<Value, StoreError> {
    let load = || {
        ConfigurationOwner::load(path)
            .map_err(|_| StoreError::InvalidQuery("invalid_config".into()))
    };
    let (cfg, owner) = load()?;
    let db = &cfg.runtime.db_path;
    let store = Store::open_readonly(db)?;
    store.require_configuration(&owner)?;
    let first = store.get_heartbeat()?.ok_or(StoreError::SchedulerOffline)?;
    let mut last = first.clone();
    let mut advanced = false;
    let timer = Instant::now();
    while first.is_online() && first.process.is_some() && timer.elapsed() < Duration::from_secs(2) {
        tokio::time::sleep(Duration::from_millis(60)).await;
        last = store.get_heartbeat()?.ok_or(StoreError::SchedulerOffline)?;
        if last.process != first.process || !last.is_online() {
            break;
        }
        if last.updated_at > first.updated_at {
            advanced = true;
            break;
        }
    }
    store.require_configuration(&owner)?;
    if load()?.1 != owner {
        return Err(StoreError::ConfigurationMismatch("changed"));
    }
    let process = last.process.as_ref();
    let build_match = process.is_some_and(|p| p.build == env!("ORCH_BUILD"));
    let alive = process.is_some_and(SchedulerIdentity::alive);
    let online = last.is_online() && advanced && alive && build_match;
    let mut channels = json!({});
    for worker in [Worker::Sol, Worker::Hydrogen] {
        let key = BreakerKey::for_worker(worker, &cfg);
        let b = store.get_breaker(&key)?;
        channels[&key.channel] = json!({"breaker":b.as_ref().map(|r|&r.state),
            "open_until":b.as_ref().and_then(|r|r.open_until),
            "last_failure":b.and_then(|r|r.last_failure_class),"upstream_verified":false});
    }
    let runtime_failures = store.runtime_failures()?;
    let panics = crate::diagnostics::read_panic_summary(db, 0);
    let errors =
        crate::diagnostics::read_error_summary(db, cfg.workers.hydrogen.gemlatch_bin.as_deref(), 0);
    let mut result = json!({"config_match":true,"online":online,"state":last.status,
        "pid":process.map(|p|p.pid),"resident":process.is_some_and(|p|p.resident),
        "process_verified":alive,"build_match":build_match,"build":process.map(|p|&p.build),
        "fresh":last.is_online(),"advancing":advanced,"age_ms":(Utc::now()-last.updated_at).num_milliseconds(),
        "channels":channels,"runtime_failures":runtime_failures,"panic_count":panics.count,
        "error_log_count":errors.count,"upstream_verified":false});
    if stop {
        if !online || !process.is_some_and(|p| p.resident) {
            return Err(StoreError::SchedulerOffline);
        }
        // This transition is fenced by the same SQLite write lock as CLI and MCP admission.
        Store::open_existing(db)?.request_idle_stop(&owner, &last)?;
        let timer = Instant::now();
        loop {
            let hb = store.get_heartbeat()?.ok_or(StoreError::SchedulerOffline)?;
            if hb.process != last.process || timer.elapsed() > Duration::from_secs(8) {
                return Err(StoreError::SchedulerOffline);
            }
            if hb.status == "stopped" {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        result["stopped"] = json!(true);
        result["online"] = json!(false);
        result["state"] = json!("stopped");
    }
    Ok(result)
}

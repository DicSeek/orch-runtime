//! Crash capture (`panic.jsonl`), unified client/peripheral error log (`errors.jsonl`),
//! and redaction helpers for local runtime diagnostics.

use std::{
    collections::VecDeque,
    env,
    fs::{self, OpenOptions},
    io::{BufRead, BufReader, Write},
    panic::PanicHookInfo,
    path::{Component, Path, PathBuf},
    sync::{Mutex, Once},
};

use chrono::{SecondsFormat, Utc};
use serde_json::{json, Value};

use crate::executors::{sanitize_diagnostic, truncate_utf8};

const MAX_PANIC_MESSAGE_BYTES: usize = 512;
const MAX_ERROR_MESSAGE_BYTES: usize = 512;
pub const ERROR_LOG_ENV: &str = "ORCH_ERROR_LOG_PATH";

static PANIC_HOOK_ONCE: Once = Once::new();
static PANIC_LOG_PATH: Mutex<Option<PathBuf>> = Mutex::new(None);

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct PanicSummary {
    pub count: u64,
    pub recent: Vec<Value>,
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct ErrorLogSummary {
    pub count: u64,
    pub recent: Vec<Value>,
}

pub fn panic_log_path(db_path: &Path) -> PathBuf {
    db_path.with_extension("panic.jsonl")
}

pub fn error_log_path(db_path: &Path) -> PathBuf {
    safe_env_error_log_path().unwrap_or_else(|| db_path.with_extension("errors.jsonl"))
}

/// Bind the process panic hook to `db_path.with_extension("panic.jsonl")`.
/// Never creates files until an actual panic occurs.
pub fn bind_panic_log(db_path: &Path) {
    PANIC_HOOK_ONCE.call_once(|| {
        let default_hook = std::panic::take_hook();
        std::panic::set_hook(Box::new(move |info| {
            let target = PANIC_LOG_PATH
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .clone();
            if let Some(path) = target {
                let _ = append_panic_hook_record(&path, info);
            }
            default_hook(info);
        }));
    });
    let mut slot = PANIC_LOG_PATH
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    *slot = Some(panic_log_path(db_path));
}

fn append_panic_hook_record(path: &Path, info: &PanicHookInfo<'_>) -> std::io::Result<()> {
    let payload = if let Some(s) = info.payload().downcast_ref::<&str>() {
        *s
    } else if let Some(s) = info.payload().downcast_ref::<String>() {
        s.as_str()
    } else {
        "non-string panic payload"
    };
    let location = info
        .location()
        .map(|loc| (loc.file(), loc.line(), loc.column()));
    let thread = std::thread::current()
        .name()
        .unwrap_or("unnamed")
        .to_owned();
    write_panic_record(path, &thread, location, payload)
}

pub fn write_panic_record(
    path: &Path,
    thread_name: &str,
    location: Option<(&str, u32, u32)>,
    raw_message: &str,
) -> std::io::Result<()> {
    if let Some(parent) = path.parent().filter(|p| !p.as_os_str().is_empty()) {
        if !parent.is_dir() {
            return Ok(());
        }
    }
    let loc_value = location.map(|(file, line, column)| {
        json!({
            "file": redact_file_location(file),
            "line": line,
            "column": column,
        })
    });
    let record = json!({
        "schema_version": 1,
        "occurred_at": Utc::now().to_rfc3339_opts(SecondsFormat::Secs, true),
        "build": env!("ORCH_BUILD"),
        "pid": std::process::id(),
        "thread": redact_diagnostic_text(thread_name, 128),
        "location": loc_value,
        "message": redact_diagnostic_text(raw_message, MAX_PANIC_MESSAGE_BYTES),
    });
    let mut line = serde_json::to_vec(&record).map_err(std::io::Error::other)?;
    line.push(b'\n');
    let mut file = OpenOptions::new().create(true).append(true).open(path)?;
    file.write_all(&line)?;
    file.sync_data()?;
    Ok(())
}

/// Read panic count and recent entries without creating or modifying `panic.jsonl`.
pub fn read_panic_summary(db_path: &Path, tail_limit: usize) -> PanicSummary {
    let path = panic_log_path(db_path);
    let Ok(file) = fs::File::open(path) else {
        return PanicSummary::default();
    };
    let mut reader = BufReader::new(file);
    let mut line = String::new();
    let mut count = 0_u64;
    let mut recent = VecDeque::with_capacity(tail_limit.min(32));
    loop {
        line.clear();
        let Ok(bytes) = reader.read_line(&mut line) else {
            break;
        };
        if bytes == 0 {
            break;
        }
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        if let Ok(mut val) = serde_json::from_str::<Value>(trimmed) {
            if let Some(obj) = val.as_object_mut() {
                if let Some(msg) = obj
                    .get("message")
                    .and_then(Value::as_str)
                    .map(str::to_owned)
                {
                    obj.insert(
                        "message".to_owned(),
                        json!(redact_diagnostic_text(&msg, MAX_PANIC_MESSAGE_BYTES)),
                    );
                }
                if let Some(thr) = obj.get("thread").and_then(Value::as_str).map(str::to_owned) {
                    obj.insert(
                        "thread".to_owned(),
                        json!(redact_diagnostic_text(&thr, 128)),
                    );
                }
                if let Some(loc) = obj.get_mut("location").and_then(Value::as_object_mut) {
                    if let Some(f) = loc.get("file").and_then(Value::as_str).map(str::to_owned) {
                        loc.insert("file".to_owned(), json!(redact_file_location(&f)));
                    }
                }
                count = count.saturating_add(1);
                if tail_limit > 0 {
                    if recent.len() == tail_limit {
                        recent.pop_front();
                    }
                    recent.push_back(val);
                }
            }
        }
    }
    PanicSummary {
        count,
        recent: recent.into_iter().collect(),
    }
}

fn is_reparse_or_symlink(meta: &fs::Metadata) -> bool {
    if meta.file_type().is_symlink() {
        return true;
    }
    #[cfg(windows)]
    {
        use std::os::windows::fs::MetadataExt;
        const FILE_ATTRIBUTE_REPARSE_POINT: u32 = 0x400;
        if meta.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT != 0 {
            return true;
        }
    }
    false
}

pub fn is_safe_local_path(path: &Path) -> bool {
    let raw = path.to_string_lossy();
    if raw.trim().is_empty() || raw.starts_with("//") || raw.starts_with(r"\\") {
        return false;
    }
    if path.components().any(|c| matches!(c, Component::ParentDir)) {
        return false;
    }
    let abs = std::path::absolute(path).unwrap_or_else(|_| path.to_path_buf());
    let ancestors: Vec<&Path> = abs.ancestors().collect();
    for candidate in ancestors.into_iter().rev() {
        match fs::symlink_metadata(candidate) {
            Ok(meta) => {
                if is_reparse_or_symlink(&meta) {
                    return false;
                }
            }
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => continue,
            Err(_) => return false,
        }
    }
    true
}

fn safe_env_error_log_path() -> Option<PathBuf> {
    let raw = env::var(ERROR_LOG_ENV).ok()?;
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return None;
    }
    let path = PathBuf::from(trimmed);
    if !is_safe_local_path(&path) {
        return None;
    }
    Some(path)
}

/// Resolve an optional peripheral GemLatch `.runtime/errors.jsonl` path from `gemlatch_bin`.
pub fn gemlatch_peripheral_error_log_path(gemlatch_bin: &Path) -> Option<PathBuf> {
    if !is_safe_local_path(gemlatch_bin) {
        return None;
    }
    let abs = std::path::absolute(gemlatch_bin).ok()?;
    let bin_dir = abs.parent()?;
    for (depth, dir) in bin_dir.ancestors().enumerate() {
        if depth > 3 {
            break;
        }
        let runtime_dir = dir.join(".runtime");
        if is_safe_local_path(&runtime_dir) && runtime_dir.is_dir() {
            let candidate = runtime_dir.join("errors.jsonl");
            if is_safe_local_path(&candidate) {
                return Some(candidate);
            }
        }
    }
    None
}

/// Best-effort resolve the error log target from `ORCH_ERROR_LOG_PATH` or `--config` TOML
/// even when unrelated config sections fail full schema validation.
pub fn resolve_cli_error_log_path(config_path: Option<&Path>) -> Option<PathBuf> {
    if let Some(path) = safe_env_error_log_path() {
        return Some(path);
    }
    let cfg_path = config_path?;
    if !is_safe_local_path(cfg_path) || !cfg_path.is_file() {
        return None;
    }
    if let Ok(cfg) = crate::config::Config::load(cfg_path) {
        let target = cfg.runtime.db_path.with_extension("errors.jsonl");
        if is_safe_local_path(&target) {
            return Some(target);
        }
    }
    let raw = fs::read_to_string(cfg_path).ok()?;
    let parsed: toml::Value = toml::from_str(&raw).ok()?;
    let raw_db = parsed.get("runtime")?.get("db_path")?.as_str()?.trim();
    if raw_db.is_empty() {
        return None;
    }
    let candidate = Path::new(raw_db);
    let base = std::path::absolute(cfg_path).ok()?;
    let resolved = if candidate.is_absolute() {
        candidate.to_path_buf()
    } else {
        base.parent()?.join(candidate)
    };
    let target = resolved.with_extension("errors.jsonl");
    is_safe_local_path(&target).then_some(target)
}

pub fn write_error_record(
    path: &Path,
    source: &str,
    stage: &str,
    code: &str,
    raw_message: &str,
) -> std::io::Result<()> {
    if !is_safe_local_path(path) {
        return Ok(());
    }
    if let Some(parent) = path.parent().filter(|p| !p.as_os_str().is_empty()) {
        if !parent.is_dir() {
            return Ok(());
        }
    }
    let record = json!({
        "schema_version": 1,
        "occurred_at": Utc::now().to_rfc3339_opts(SecondsFormat::Secs, true),
        "source": redact_diagnostic_text(source, 64),
        "stage": redact_diagnostic_text(stage, 64),
        "code": redact_diagnostic_text(code, 96),
        "build": env!("ORCH_BUILD"),
        "pid": std::process::id(),
        "message": redact_diagnostic_text(raw_message, MAX_ERROR_MESSAGE_BYTES),
    });
    let mut line = serde_json::to_vec(&record).map_err(std::io::Error::other)?;
    line.push(b'\n');
    let mut file = OpenOptions::new().create(true).append(true).open(path)?;
    file.write_all(&line)?;
    file.sync_data()?;
    Ok(())
}

pub fn record_cli_error(config_path: Option<&Path>, stage: &str, code: &str, raw_message: &str) {
    if let Some(path) = resolve_cli_error_log_path(config_path) {
        let _ = write_error_record(&path, "orch-cli", stage, code, raw_message);
    }
}

pub fn record_db_error(db_path: &Path, source: &str, stage: &str, code: &str, raw_message: &str) {
    let path = error_log_path(db_path);
    let _ = write_error_record(&path, source, stage, code, raw_message);
}

fn read_error_file_into(
    path: &Path,
    tail_limit: usize,
    count: &mut u64,
    collected: &mut Vec<Value>,
) {
    if !is_safe_local_path(path) {
        return;
    }
    let Ok(file) = fs::File::open(path) else {
        return;
    };
    let mut reader = BufReader::new(file);
    let mut line = String::new();
    let mut window = VecDeque::with_capacity(tail_limit.min(32));
    loop {
        line.clear();
        let Ok(bytes) = reader.read_line(&mut line) else {
            break;
        };
        if bytes == 0 {
            break;
        }
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        if let Ok(mut val) = serde_json::from_str::<Value>(trimmed) {
            if let Some(obj) = val.as_object_mut() {
                for (field, cap) in [
                    ("source", 64usize),
                    ("stage", 64),
                    ("code", 96),
                    ("build", 128),
                    ("message", MAX_ERROR_MESSAGE_BYTES),
                ] {
                    if let Some(s) = obj.get(field).and_then(Value::as_str).map(str::to_owned) {
                        obj.insert(field.to_owned(), json!(redact_diagnostic_text(&s, cap)));
                    }
                }
                *count = count.saturating_add(1);
                if tail_limit > 0 {
                    if window.len() == tail_limit {
                        window.pop_front();
                    }
                    window.push_back(val);
                }
            }
        }
    }
    collected.extend(window);
}

/// Read unified client & peripheral error records read-only without creating files.
pub fn read_error_summary(
    db_path: &Path,
    gemlatch_bin: Option<&Path>,
    tail_limit: usize,
) -> ErrorLogSummary {
    let primary = error_log_path(db_path);
    let mut count = 0_u64;
    let mut collected = Vec::new();
    read_error_file_into(&primary, tail_limit, &mut count, &mut collected);

    if let Some(peripheral) = gemlatch_bin.and_then(gemlatch_peripheral_error_log_path) {
        let same = std::path::absolute(&primary).ok() == std::path::absolute(&peripheral).ok();
        if !same {
            let before = collected.len();
            read_error_file_into(&peripheral, tail_limit, &mut count, &mut collected);
            if before > 0 && collected.len() > before {
                collected.sort_by(|a, b| {
                    let ta = a.get("occurred_at").and_then(Value::as_str).unwrap_or("");
                    let tb = b.get("occurred_at").and_then(Value::as_str).unwrap_or("");
                    ta.cmp(tb)
                });
                if collected.len() > tail_limit {
                    let drop_n = collected.len() - tail_limit;
                    collected.drain(0..drop_n);
                }
            }
        }
    }
    ErrorLogSummary {
        count,
        recent: collected,
    }
}

pub fn redact_file_location(file: &str) -> String {
    let normalized = file.replace('\\', "/");
    let stripped = normalized
        .strip_prefix("//?/")
        .or_else(|| normalized.strip_prefix("./"))
        .unwrap_or(&normalized);
    let is_abs = stripped.starts_with('/')
        || (stripped.len() >= 3
            && stripped.as_bytes()[0].is_ascii_alphabetic()
            && stripped.as_bytes()[1] == b':'
            && stripped.as_bytes()[2] == b'/');
    if !is_abs && !stripped.contains("..") {
        return stripped.to_owned();
    }
    if let Some(idx) = stripped.rfind("/src/") {
        return stripped[idx + 1..].to_owned();
    }
    if let Some(idx) = stripped.rfind("/tests/") {
        return stripped[idx + 1..].to_owned();
    }
    Path::new(stripped)
        .file_name()
        .and_then(|name| name.to_str())
        .unwrap_or("<external>")
        .to_owned()
}

pub fn redact_diagnostic_text(text: &str, max_bytes: usize) -> String {
    let expanded_cap = max_bytes.saturating_mul(2).max(512);
    let mut sanitized = sanitize_diagnostic(text, expanded_cap);
    for var in ["USERPROFILE", "HOME"] {
        if let Ok(home) = env::var(var) {
            let trimmed = home.trim();
            if trimmed.len() >= 3 {
                sanitized = sanitized.replace(trimmed, "<HOME>");
                let slash = trimmed.replace('\\', "/");
                if slash != trimmed {
                    sanitized = sanitized.replace(&slash, "<HOME>");
                }
            }
        }
    }
    let scrubbed = scrub_local_paths(&sanitized);
    truncate_utf8(&scrubbed, max_bytes)
}

fn is_path_boundary(prev: Option<char>) -> bool {
    match prev {
        None => true,
        Some(ch) => {
            ch.is_whitespace() || matches!(ch, '"' | '\'' | '(' | '[' | '{' | '=' | ',' | ';' | '`')
        }
    }
}

fn is_path_terminator(ch: char) -> bool {
    ch.is_whitespace()
        || matches!(
            ch,
            '"' | '\'' | ')' | ']' | '}' | ',' | ';' | '`' | '<' | '>' | '|'
        )
}

fn scrub_local_paths(input: &str) -> String {
    let normalized = input.replace(r"\\?\", "");
    let chars: Vec<char> = normalized.chars().collect();
    let mut out = String::with_capacity(normalized.len());
    let mut i = 0;
    while i < chars.len() {
        let prev = if i == 0 { None } else { Some(chars[i - 1]) };
        if is_path_boundary(prev) {
            // Windows drive path: X:\... or X:/...
            if i + 2 < chars.len()
                && chars[i].is_ascii_alphabetic()
                && chars[i + 1] == ':'
                && matches!(chars[i + 2], '\\' | '/')
            {
                i += 3;
                while i < chars.len() && !is_path_terminator(chars[i]) {
                    i += 1;
                }
                out.push_str("<LOCAL_PATH>");
                continue;
            }
            // UNC path: \\server\share...
            if i + 2 < chars.len()
                && chars[i] == '\\'
                && chars[i + 1] == '\\'
                && !chars[i + 2].is_whitespace()
            {
                i += 2;
                while i < chars.len() && !is_path_terminator(chars[i]) {
                    i += 1;
                }
                out.push_str("<LOCAL_PATH>");
                continue;
            }
            // POSIX home directories: /Users/... or /home/...
            let rest: String = chars[i..chars.len().min(i + 7)].iter().collect();
            if rest.starts_with("/Users/") || rest.starts_with("/home/") {
                while i < chars.len() && !is_path_terminator(chars[i]) {
                    i += 1;
                }
                out.push_str("<LOCAL_PATH>");
                continue;
            }
        }
        out.push(chars[i]);
        i += 1;
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn redacts_paths_and_file_locations() {
        assert_eq!(
            redact_file_location(r"src\scheduler\mod.rs"),
            "src/scheduler/mod.rs"
        );
        assert_eq!(
            redact_file_location(r"C:\Users\alice\.cargo\registry\src\tokio\src\task.rs"),
            "src/task.rs"
        );
        let msg = redact_diagnostic_text(
            r"failed opening C:\orch-test\state\orch.sqlite3 and /Users/alice/secret.toml",
            256,
        );
        assert!(!msg.contains("orch.sqlite3"));
        assert!(!msg.contains("alice"));
        assert!(msg.contains("<LOCAL_PATH>"));
    }
}

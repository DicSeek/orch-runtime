use std::{
    env,
    fs::{self, File},
    io::{BufRead, BufReader, Read},
    path::{Path, PathBuf},
};

use chrono::{DateTime, Local, Utc};
use serde::Deserialize;
use uuid::Uuid;

#[derive(Deserialize)]
struct RolloutHeader {
    #[serde(rename = "type")]
    kind: String,
    payload: SessionMetadata,
}

#[derive(Deserialize)]
struct SessionMetadata {
    id: String,
    cwd: PathBuf,
    timestamp: DateTime<Utc>,
}

pub(super) fn find_recent_session(worktree: &Path, started: DateTime<Local>) -> Option<String> {
    let home = env::var_os("CODEX_HOME")
        .filter(|value| !value.is_empty())
        .map(PathBuf::from)
        .or_else(|| {
            let home_env = if cfg!(windows) { "USERPROFILE" } else { "HOME" };
            env::var_os(home_env).map(|value| PathBuf::from(value).join(".codex"))
        })?;
    find_session(&home, worktree, started, Local::now())
}

fn find_session(
    codex_home: &Path,
    worktree: &Path,
    started: DateTime<Local>,
    ended: DateTime<Local>,
) -> Option<String> {
    let worktree = worktree.canonicalize().ok()?;
    let sessions = codex_home.join("sessions");
    let mut day = started.date_naive();
    let mut matching_id = None;
    while day <= ended.date_naive() {
        let folder = sessions.join(day.format("%Y/%m/%d").to_string());
        if let Ok(entries) = fs::read_dir(folder) {
            for entry in entries.flatten() {
                if !entry.file_type().is_ok_and(|kind| kind.is_file()) {
                    continue;
                }
                let name = entry.file_name();
                let name = name.to_string_lossy();
                if !name.starts_with("rollout-") || !name.ends_with(".jsonl") {
                    continue;
                }
                let Some(meta) = read_metadata(&entry.path()) else {
                    continue;
                };
                if meta.timestamp < started
                    || meta.timestamp > ended
                    || !meta.cwd.is_absolute()
                    || !meta.cwd.canonicalize().is_ok_and(|cwd| cwd == worktree)
                {
                    continue;
                }
                let Ok(session_id) = Uuid::parse_str(&meta.id) else {
                    continue;
                };
                if matching_id.is_some_and(|id| id != session_id) {
                    return None;
                }
                matching_id = Some(session_id);
            }
        }
        day = day.succ_opt()?;
    }
    matching_id.map(|id| id.to_string())
}

fn read_metadata(path: &Path) -> Option<SessionMetadata> {
    let file = File::open(path).ok()?;
    let mut line = Vec::new();
    BufReader::new(file.take(64 * 1024))
        .read_until(b'\n', &mut line)
        .ok()?;
    let header: RolloutHeader = serde_json::from_slice(&line).ok()?;
    (header.kind == "session_meta").then_some(header.payload)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fallback_requires_a_unique_session_created_in_the_same_worktree() {
        let dir = tempfile::tempdir().unwrap();
        let worktree = dir.path().join("worktree");
        fs::create_dir(&worktree).unwrap();
        let now = Local::now();
        let started = now - chrono::TimeDelta::seconds(2);
        let ended = now + chrono::TimeDelta::seconds(2);
        let day = dir
            .path()
            .join("sessions")
            .join(now.format("%Y/%m/%d").to_string());
        fs::create_dir_all(&day).unwrap();
        let rollout = |id, cwd: &Path, timestamp: DateTime<Local>| {
            fs::write(
                day.join(format!("rollout-{id}.jsonl")),
                serde_json::json!({
                    "type": "session_meta",
                    "payload": {"id": id, "cwd": cwd, "timestamp": timestamp},
                })
                .to_string(),
            )
            .unwrap();
        };
        rollout(Uuid::new_v4().to_string(), dir.path(), now);
        rollout(
            Uuid::new_v4().to_string(),
            &worktree,
            started - chrono::TimeDelta::seconds(1),
        );
        assert_eq!(find_session(dir.path(), &worktree, started, ended), None);

        let id = Uuid::new_v4().to_string();
        rollout(id.clone(), &worktree, now);
        assert_eq!(
            find_session(dir.path(), &worktree, started, ended),
            Some(id)
        );
        rollout(Uuid::new_v4().to_string(), &worktree, now);
        assert_eq!(find_session(dir.path(), &worktree, started, ended), None);
    }
}

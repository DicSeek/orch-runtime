use std::{
    collections::HashSet,
    fs::{File, OpenOptions},
    io::{BufRead, BufReader, Write},
    path::{Path, PathBuf},
};

use rusqlite::{params, Connection, OptionalExtension, TransactionBehavior};
use serde_json::{json, Value};

use crate::domain::{
    failure_taxonomy::sanitize_reason_summary, is_identifier, TaskBrief, WorkerUsage,
};

use super::{read_ledger_usage, StoreError};

pub(super) struct TerminalEventLog {
    path: PathBuf,
    writer: Option<EventWriter>,
}

impl TerminalEventLog {
    pub(super) fn new(path: PathBuf) -> Self {
        Self { path, writer: None }
    }

    pub(super) fn flush(&mut self, conn: &mut Connection) -> Result<(), StoreError> {
        let result = self.export_pending(conn);
        if result.is_err() {
            self.writer = None;
        }
        result
    }

    fn export_pending(&mut self, conn: &mut Connection) -> Result<(), StoreError> {
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let pending = {
            let mut stmt = tx.prepare(
                "SELECT event.task_id FROM terminal_task_events event
                 JOIN tasks ON tasks.id = event.task_id
                 WHERE event.exported = 0 AND tasks.validation_active = 0 AND NOT EXISTS (
                     SELECT 1 FROM attempts
                     WHERE attempts.task_id = event.task_id AND attempts.status = 'active'
                 )
                 ORDER BY event.rowid",
            )?;
            let rows = stmt.query_map([], |row| row.get::<_, String>(0))?;
            rows.collect::<Result<Vec<_>, _>>()?
        };
        if !pending.is_empty() {
            if self.writer.is_none() {
                self.writer = Some(EventWriter::open(&self.path)?);
            }
            let writer = self.writer.as_mut().expect("terminal event writer");

            for id in pending {
                if !writer.emitted.contains(&id) {
                    writer.append(&terminal_event(&tx, &id)?)?;
                    writer.emitted.insert(id.clone());
                }
                tx.execute(
                    "UPDATE terminal_task_events SET exported = 1 WHERE task_id = ?1",
                    params![id],
                )?;
            }
            // If the DB commit is interrupted after this sync, reopening the log
            // finds the task IDs already written and acknowledges them in SQLite.
            writer.file.sync_data()?;
        }
        tx.commit()?;
        Ok(())
    }
}

struct EventWriter {
    file: File,
    emitted: HashSet<String>,
}

impl EventWriter {
    fn open(path: &Path) -> Result<Self, StoreError> {
        let file = OpenOptions::new()
            .read(true)
            .append(true)
            .create(true)
            .open(path)?;
        let mut reader = BufReader::new(&file);
        let mut emitted = HashSet::new();
        let mut line = Vec::new();
        let mut complete_bytes = 0;
        loop {
            line.clear();
            let len = reader.read_until(b'\n', &mut line)?;
            if len == 0 {
                break;
            }
            if line.last() != Some(&b'\n') {
                // Discard the partial append and replay the pending row from SQLite.
                OpenOptions::new()
                    .write(true)
                    .open(path)?
                    .set_len(complete_bytes)?;
                break;
            }
            complete_bytes += len as u64;
            if let Ok(event) = serde_json::from_slice::<Value>(&line) {
                if let Some(id) = event.get("task_id").and_then(Value::as_str) {
                    emitted.insert(id.to_owned());
                }
            }
        }
        Ok(Self { file, emitted })
    }

    fn append(&mut self, event: &Value) -> Result<(), StoreError> {
        let mut line = serde_json::to_vec(event)?;
        line.push(b'\n');
        self.file.write_all(&line)?;
        self.file.flush()?;
        Ok(())
    }
}

fn terminal_event(conn: &Connection, task_id: &str) -> Result<Value, StoreError> {
    let task: (String, String, String, String, Option<String>) = conn.query_row(
        "SELECT repo_id, brief_json, execution_state, reason_code, reason_summary FROM tasks WHERE id = ?1",
        params![task_id],
        |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?, row.get(4)?)),
    )?;
    let (repo_id, brief_json, outcome, reason_code, reason_summary) = task;
    let brief: TaskBrief = serde_json::from_str(&brief_json)?;
    let attempt: Option<(String, Option<String>, Option<String>)> = conn
        .query_row(
            "SELECT worker, effort, effort_source FROM attempts
             WHERE task_id = ?1 AND stage = 'execute' ORDER BY attempt_no DESC LIMIT 1",
            params![task_id],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .optional()?;
    let (worker, effort, effort_source) = match attempt
        .as_ref()
        .map(|(worker, effort, source)| (worker.as_str(), effort, source))
    {
        Some(("sol", effort, source)) => (
            Some("sol"),
            normalized_effort(effort.as_deref()).or_else(|| brief.effort.map(|e| e.as_str())),
            source.as_deref(),
        ),
        Some(("hydrogen", _, _)) => (Some("hydrogen"), None, None),
        _ => (None, None, None),
    };

    let mut duration_ms = 0_u64;
    let mut usage = WorkerUsage::default();
    let mut stmt = conn.prepare(
        "SELECT duration_ms, input_tokens, cached_input_tokens, output_tokens, reasoning_tokens, cost_usd
         FROM ledger_entries WHERE object_type = 'task' AND object_id = ?1",
    )?;
    let rows = stmt.query_map(params![task_id], |row| {
        Ok((row.get::<_, i64>(0)?, read_ledger_usage(row, 1)?))
    })?;
    for row in rows {
        let (duration, attempt_usage) = row?;
        duration_ms = duration_ms.saturating_add(u64::try_from(duration).unwrap_or_default());
        usage.add(&attempt_usage);
    }

    let mut checks = super::read_check_runs(conn, task_id)?;
    checks.retain(|id, verdict| {
        is_identifier(id) && matches!(verdict.as_str(), "pass" | "fail" | "timeout" | "canceled")
    });

    let reason_code = if is_identifier(&reason_code) {
        reason_code
    } else {
        sanitize_reason_summary(&reason_code)
    };
    let mut event = json!({
        "task_id": task_id,
        "repo_id": repo_id,
        "kind": brief.kind,
        "worker": worker,
        "effort": effort,
        "effort_source": effort_source,
        "duration_ms": duration_ms,
        "usage": {
            "input_tokens": usage.input_tokens,
            "cached_input_tokens": usage.cached_input_tokens,
            "output_tokens": usage.output_tokens,
            "reasoning_tokens": usage.reasoning_tokens,
        },
        "outcome": outcome,
        "reason_code": reason_code,
        "checks": checks,
    });
    if let Some(summary) = reason_summary {
        event["reason_summary"] = json!(sanitize_reason_summary(&summary));
    }
    let api_signal: Option<String> = conn
        .query_row(
            "SELECT value FROM runtime_state WHERE key = ?1",
            params![format!("api_signal_meta:{task_id}")],
            |row| row.get(0),
        )
        .optional()?;
    if let Some(signal) = api_signal.filter(|value| is_identifier(value)) {
        event["api_signal"] = json!(signal);
    }
    let review_channel: Option<String> = conn
        .query_row(
            "SELECT review_channel FROM review_runs
             WHERE task_id = ?1
             ORDER BY created_at DESC, rowid DESC
             LIMIT 1",
            params![task_id],
            |row| row.get(0),
        )
        .optional()?
        .flatten();
    if let Some(ch) = review_channel.filter(|value| is_identifier(value)) {
        event["review_channel"] = json!(ch);
    }
    Ok(event)
}

fn normalized_effort(effort: Option<&str>) -> Option<&str> {
    effort.filter(|value| {
        matches!(
            *value,
            "none" | "minimal" | "low" | "medium" | "high" | "xhigh" | "max" | "ultra"
        )
    })
}

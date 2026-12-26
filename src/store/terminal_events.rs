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

use super::{is_wait_stage, ledger_stage, parse_utc, read_ledger_usage, StoreError};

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

    let (created,ended,first,repairs): (String,String,Option<String>,u32) = conn.query_row(
        "SELECT created_at, updated_at, (SELECT MIN(started_at) FROM attempts WHERE task_id = tasks.id AND stage='execute'), quality_repairs FROM tasks WHERE id = ?1",
        [task_id], |row| Ok((row.get(0)?,row.get(1)?,row.get(2)?,row.get(3)?)))?;
    let queue = first
        .as_deref()
        .map(|s| -> Result<i64, StoreError> {
            Ok(
                (parse_utc(s, "started_at")? - parse_utc(&created, "created_at")?)
                    .num_milliseconds()
                    .max(0),
            )
        })
        .transpose()?;
    let mut timings = std::collections::BTreeMap::from([
        ("execute", 0_u64),
        ("verify", 0),
        ("review", 0),
        ("execute_queue", 0),
        ("review_queue", 0),
        ("recovery_gap", 0),
    ]);
    let mut metrics = Vec::new();
    let mut queue_timeouts = std::collections::BTreeMap::<&str, u64>::new();
    let mut blocked_attempts = 0u64;
    let mut duration_ms = 0_u64;
    let mut usage = WorkerUsage::default();
    let mut stmt = conn.prepare(
        "SELECT duration_ms, input_tokens, cached_input_tokens, output_tokens, reasoning_tokens, cost_usd, stage, channel, outcome, failure_class
         FROM ledger_entries WHERE object_type = 'task' AND object_id = ?1 ORDER BY seq",
    )?;
    let rows = stmt.query_map(params![task_id], |row| {
        Ok((
            row.get::<_, i64>(0)?,
            read_ledger_usage(row, 1)?,
            row.get::<_, String>(6)?,
            row.get::<_, String>(7)?,
            row.get::<_, String>(8)?,
            row.get::<_, Option<String>>(9)?,
        ))
    })?;
    for row in rows {
        let (duration, attempt_usage, stage, channel, result, failure) = row?;
        let stage = ledger_stage(&stage, failure.as_deref());
        if result == "blocked" {
            blocked_attempts += 1;
        }
        if result == "timed_out" {
            match stage {
                "review_queue" => *queue_timeouts.entry("review_queue").or_default() += 1,
                "execute_queue" => *queue_timeouts.entry("execute_queue").or_default() += 1,
                _ => {}
            }
        }
        let duration = u64::try_from(duration).unwrap_or_default();
        if matches!(stage, "review_preflight" | "budget_check") {
            let name = if stage == "review_preflight" {
                "review_preflight"
            } else {
                "budget_check"
            };
            timings.entry(name).or_default();
        }
        if let Some(ms) = timings.get_mut(stage) {
            *ms = ms.saturating_add(duration);
        }
        if !is_wait_stage(stage) {
            duration_ms = duration_ms.saturating_add(duration);
        }
        if matches!(stage, "execute" | "review")
            && matches!(channel.as_str(), "sol" | "hydrogen")
            && result != "blocked"
        {
            metrics.push(json!({
                "stage":stage, "worker":channel, "duration_ms":duration,
                "outcome": if is_identifier(&result) {result.as_str()} else {"unknown"},
                "failure_class":failure.filter(|s| is_identifier(s)),
                "input_tokens":attempt_usage.input_tokens, "cached_input_tokens":attempt_usage.cached_input_tokens,
                "output_tokens":attempt_usage.output_tokens, "reasoning_tokens":attempt_usage.reasoning_tokens,
                "cost_usd":attempt_usage.cost_usd,
            }));
        }
        usage.add(&attempt_usage);
    }

    let mut checks = super::read_check_runs(conn, task_id)?;
    checks.retain(|id, verdict| {
        is_identifier(id)
            && matches!(
                verdict.as_str(),
                "pass"
                    | "fail"
                    | "timeout"
                    | "canceled"
                    | "not_run"
                    | "output_incomplete"
                    | "evidence_error"
            )
    });

    let reason_code = if is_identifier(&reason_code) {
        reason_code
    } else {
        sanitize_reason_summary(&reason_code)
    };
    let mut event = json!({
        "runtime_build": env!("ORCH_BUILD"),
        "queue_timeouts": queue_timeouts, "blocked_attempts": blocked_attempts,
        "created_at":created, "completed_at":ended, "access":brief.access,
        "timing_ms":timings, "quality_repairs":repairs, "attempt_metrics":metrics,
        "cost_usd":usage.cost_usd,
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
    event["timing_ms"]["queue"] = json!(queue);
    let mut budgets=conn.prepare("SELECT value FROM runtime_state WHERE key IN (SELECT 'spending:' || id FROM attempts WHERE task_id=?1) ORDER BY key")?;
    let mut charges = Vec::new();
    for item in budgets.query_map([task_id], |r| r.get::<_, String>(0))? {
        let row: Value = serde_json::from_str(&item?)?;
        charges.push(json!({"unit":row["unit"],"state":row["state"],"retry":row["retry"],"review":row["review"],"micros":row["micros"]}));
    }
    if !charges.is_empty() {
        event["budget_charges"] = json!(charges);
    }
    if brief.access == crate::domain::Access::Write
        && conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM runtime_state WHERE key='validation_floor:'||?1)",
            [task_id],
            |row| row.get::<_, bool>(0),
        )?
    {
        if let Some(grade) = crate::acceptance::evidence::grade(&checks) {
            event["acceptance_grade"] = json!(grade);
        }
    }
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
    let review: Option<(Option<String>, String, String)> = conn
        .query_row(
            "SELECT review_channel,reviewer,verdict FROM review_runs
             WHERE task_id = ?1
             ORDER BY created_at DESC, rowid DESC
             LIMIT 1",
            params![task_id],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .optional()?;
    if let Some((channel, reviewer, verdict)) = review {
        event["review_assurance"] = json!(crate::domain::review_assurance(
            worker,
            Some(&reviewer),
            Some(&verdict),
            channel.as_deref()
        ));
        if is_identifier(&verdict) {
            event["review_verdict"] = json!(verdict);
        }
        if let Some(ch) = channel.filter(|value| is_identifier(value)) {
            event["review_channel"] = json!(ch);
        }
    } else if brief.access == crate::domain::Access::Write {
        event["review_assurance"] = json!("unreviewed");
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

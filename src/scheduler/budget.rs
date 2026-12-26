//! Opt-in, per-ledger admission limits. Use integer millionths and hold the
//! reservation until a provider has returned a complete usage record.
use super::{AttemptOutcome, AttemptRequest, Config, DateTime, Store, StoreError, Utc, Worker};
use crate::config::{BudgetConfig, BudgetUnit};
use serde::{Deserialize, Serialize};
use std::{
    fs::File,
    io::{Read, Seek, SeekFrom},
    path::PathBuf,
};

#[derive(Serialize, Deserialize)]
struct Charge {
    task: String,
    day: String,
    retry: bool,
    review: bool,
    unit: BudgetUnit,
    micros: u64,
    state: String,
}

pub(super) struct Reservation {
    key: String,
    charge: Charge,
    log: Option<(PathBuf, u64, String)>,
}

fn micros(value: f64) -> Option<u64> {
    if !value.is_finite() || !(0.0..=1_000_000_000.0).contains(&value) {
        return None;
    }
    Some((value * 1_000_000.0).round() as u64)
}

fn admit(
    b: &BudgetConfig,
    next: &Charge,
    charges: impl Iterator<Item = Charge>,
) -> Result<(), &'static str> {
    let mut today = 0_u64;
    let mut task = 0_u64;
    let mut retries = 0_u64;
    for charge in charges.filter(|c| c.unit == b.unit) {
        if charge.day == next.day || charge.task == next.task {
            if charge.state == "unknown" {
                return Err("budget_usage_unknown");
            }
            if charge.day == next.day {
                today = today.saturating_add(charge.micros);
            }
            if charge.task == next.task {
                task = task.saturating_add(charge.micros);
                if charge.retry {
                    retries = retries.saturating_add(charge.micros);
                }
            }
        }
    }
    for (spent, limit, cause) in [
        (today, b.daily_limit, "daily_budget_exceeded"),
        (task, b.task_limit, "task_budget_exceeded"),
        (retries, b.retry_limit, "retry_budget_exceeded"),
    ] {
        if cause == "retry_budget_exceeded" && !next.retry {
            continue;
        }
        if spent.saturating_add(next.micros) > micros(limit).unwrap_or_default() {
            return Err(cause);
        }
    }
    Ok(())
}

pub(super) fn reserve(
    store: &mut Store,
    config: &Config,
    req: &AttemptRequest,
    id: &str,
    review: bool,
    now: DateTime<Utc>,
) -> Result<Result<Option<Reservation>, &'static str>, StoreError> {
    let Some(b) = config.runtime.budget.as_ref() else {
        return Ok(Ok(None));
    };
    let log = if let Some(path) = &b.usage_log {
        // Magpie bills the Sol route only. Other providers have a separate meter.
        if req.worker != Worker::Sol {
            return Ok(Ok(None));
        }
        let Ok(meta) = path.metadata() else {
            return Ok(Err("budget_usage_unknown"));
        };
        if !meta.is_file() {
            return Ok(Err("budget_usage_unknown"));
        }
        Some((path.clone(), meta.len(), config.workers.sol.model.clone()))
    } else {
        None
    };
    let row = Charge {
        task: req.task.id.clone(),
        day: now.date_naive().to_string(),
        retry: !review && req.attempt_no > 1,
        review,
        unit: b.unit,
        micros: micros(b.reserve_per_call).unwrap_or_default(),
        state: "reserved".into(),
    };
    let prior = store
        .budget_rows(&row.day, &row.task)?
        .into_iter()
        .map(|s| serde_json::from_str(&s))
        .collect::<Result<Vec<Charge>, _>>()?;
    if let Err(reason) = admit(b, &row, prior.into_iter()) {
        return Ok(Err(reason));
    }
    let reservation = Reservation {
        key: format!("spending:{id}"),
        charge: row,
        log,
    };
    reservation.save(store)?;
    Ok(Ok(Some(reservation)))
}

impl Reservation {
    pub(super) fn save(&self, store: &mut Store) -> Result<(), StoreError> {
        store.set_runtime_kv(&self.key, Some(&serde_json::to_string(&self.charge)?))
    }
    pub(super) fn settle(mut self, outcome: &AttemptOutcome) -> Self {
        let (session, usage) = match outcome {
            AttemptOutcome::Completed {
                session_id, usage, ..
            } => (Some(session_id.as_str()), usage),
            AttemptOutcome::TimedOut {
                session_id, usage, ..
            }
            | AttemptOutcome::Canceled { session_id, usage } => (session_id.as_deref(), usage),
            AttemptOutcome::ChannelFault { usage, .. } => (None, usage),
        };
        let measured = if let Some((path, start, model)) = &self.log {
            session
                .zip(usage.as_ref())
                .and_then(|(sid, u)| credits(path, *start, model, sid, u))
        } else {
            usage.as_ref().and_then(|u| u.cost_usd).and_then(micros)
        };
        if let Some(amount) = measured {
            self.charge.micros = amount;
            self.charge.state = "reported".into();
        } else {
            self.charge.state = "unknown".into();
        }
        self
    }
}

// Scan only newly appended lines. Validate both identity and token totals so
// concurrent sessions and a missing final invoice cannot make a call look free.
fn credits(
    path: &std::path::Path,
    start: u64,
    model: &str,
    session: &str,
    usage: &super::WorkerUsage,
) -> Option<u64> {
    if session.is_empty() {
        return None;
    }
    let mut file = File::open(path).ok()?;
    file.seek(SeekFrom::Start(start)).ok()?;
    let mut data = String::new();
    if file
        .take(8 * 1024 * 1024 + 1)
        .read_to_string(&mut data)
        .ok()?
        > 8 * 1024 * 1024
    {
        return None;
    }
    let (mut amount, mut input, mut cache, mut output) = (0_u64, 0_u64, 0_u64, 0_u64);
    let mut found = false;
    let mut seen = std::collections::BTreeSet::new();
    for line in data.lines().filter(|s| !s.trim().is_empty()) {
        let v: serde_json::Value = serde_json::from_str(line).ok()?;
        if v["native_session"]
            .as_str()
            .filter(|s| !s.is_empty())
            .or_else(|| v["session"].as_str())
            != Some(session)
        {
            continue;
        }
        if v["req"] != model
            || v["status"] != 200
            || (!v["cache_write"].is_null() && v["cache_write"].as_u64() != Some(0))
        {
            return None;
        }
        if let Some(id) = v["response_id"].as_str().filter(|s| !s.is_empty()) {
            if !seen.insert(id.to_owned()) {
                return None;
            }
        }
        found = true;
        amount = amount.checked_add(micros(v["credits"].as_f64()?)?)?;
        cache = cache.checked_add(v["cache_read"].as_u64()?)?;
        input = input.checked_add(v["in"].as_u64()?)?;
        output = output.checked_add(v["out"].as_u64()?)?;
    }
    (found
        && input.checked_add(cache)? == usage.input_tokens?
        && cache == usage.cached_input_tokens?
        && output == usage.output_tokens?)
        .then_some(amount)
}

#[cfg(test)]
mod tests {
    use super::*;
    fn config() -> BudgetConfig {
        BudgetConfig {
            unit: BudgetUnit::Usd,
            daily_limit: 3.,
            task_limit: 2.,
            retry_limit: 0.5,
            reserve_per_call: 1.,
            usage_log: None,
        }
    }
    fn charge(task: &str) -> Charge {
        Charge {
            task: task.into(),
            day: "2026-12-25".into(),
            retry: false,
            review: false,
            unit: BudgetUnit::Usd,
            micros: 1_000_000,
            state: "reserved".into(),
        }
    }
    #[test]
    fn counted_in_flight_and_unpriced_attempts() {
        let mut next = charge("t");
        let b = config();
        assert!(admit(&b, &next, [charge("t")].into_iter()).is_ok());
        assert_eq!(
            admit(&b, &next, [charge("t"), charge("t")].into_iter()),
            Err("task_budget_exceeded")
        );
        assert_eq!(
            admit(
                &b,
                &next,
                [charge("a"), charge("b"), charge("c")].into_iter()
            ),
            Err("daily_budget_exceeded")
        );
        let mut unknown = charge("x");
        unknown.state = "unknown".into();
        assert_eq!(
            admit(&b, &next, [unknown].into_iter()),
            Err("budget_usage_unknown")
        );
        next.retry = true;
        assert_eq!(
            admit(&b, &next, std::iter::empty()),
            Err("retry_budget_exceeded")
        );
    }
    #[test]
    fn reconcile_only_matching_new_session_rows() {
        let tmp = tempfile::tempdir().unwrap();
        let log = tmp.path().join("usage.jsonl");
        std::fs::write(&log,"old\n{\"session\":\"else\"}\n{\"session\":\"same\",\"req\":\"test\",\"in\":10,\"cache_read\":5,\"out\":2,\"status\":200,\"credits\":0.13}\n").unwrap();
        let mut u = super::super::WorkerUsage {
            input_tokens: Some(15),
            cached_input_tokens: Some(5),
            output_tokens: Some(2),
            ..Default::default()
        };
        assert_eq!(credits(&log, 4, "test", "same", &u), Some(130000));
        assert!(credits(&log, 4, "test", "other", &u).is_none());
        u.input_tokens = Some(16);
        assert!(credits(&log, 4, "test", "same", &u).is_none());
    }

    #[test]
    fn recovery_marks_only_unsettled_charges_unknown() {
        let tmp = tempfile::tempdir().unwrap();
        let mut db = Store::open(tmp.path().join("db")).unwrap();
        let mut old = charge("old");
        old.state = "reported".into();
        let mut other = charge("other");
        other.day = "2026-12-24".into();
        for row in [&old, &charge("t"), &other] {
            db.set_runtime_kv(
                &format!("spending:{}", row.task),
                Some(&serde_json::to_string(row).unwrap()),
            )
            .unwrap();
        }
        db.recover_on_startup(Utc::now()).unwrap();
        let mut states: Vec<_> = db
            .budget_rows(&old.day, "t")
            .unwrap()
            .into_iter()
            .map(|s| serde_json::from_str::<Charge>(&s).unwrap().state)
            .collect();
        states.sort();
        assert_eq!(states, ["reported", "unknown"]);
        assert_eq!(db.budget_rows("2026-12-26", "other").unwrap().len(), 1);
    }
}

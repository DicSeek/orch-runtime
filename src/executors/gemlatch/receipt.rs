use serde::Deserialize;

use crate::{domain::FailureClass, scheduler::WorkerUsage};

#[derive(Clone, Debug, Default, Deserialize)]
pub struct GemLatchReceipt {
    #[serde(default)]
    pub task_id: Option<String>,
    #[serde(default)]
    pub status: Option<String>,
    #[serde(default)]
    pub session_id: Option<String>,
    #[serde(default)]
    pub conversation_id: Option<String>,
    #[serde(default)]
    pub summary: Option<String>,
    #[serde(default)]
    pub error: Option<String>,
    #[serde(default)]
    pub usage: Option<WorkerUsage>,
    #[serde(default)]
    pub metrics: Option<serde_json::Value>,
    #[serde(default)]
    pub retry_after_sec: Option<u64>,
    #[serde(default)]
    pub partial_output: bool,
}

impl GemLatchReceipt {
    // Meter data belongs to the transport receipt. Never infer it from an
    // assistant message, a byte count or a model's self-reported estimate.
    fn metered_usage(&self) -> Option<WorkerUsage> {
        let nested = self
            .metrics
            .as_ref()
            .and_then(|m| m.get("usage").or(Some(m)))
            .and_then(|v| serde_json::from_value::<WorkerUsage>(v.clone()).ok());
        self.usage
            .clone()
            .filter(WorkerUsage::is_known)
            .or(nested)
            .filter(|u| {
                u.is_known()
                    && u.cost_usd.is_none_or(|v| v.is_finite() && v >= 0.0)
                    && !matches!((u.input_tokens,u.cached_input_tokens),(Some(t),Some(c)) if c>t)
                    && u.tokens().iter().flatten().all(|v| *v <= i64::MAX as u64)
            })
    }
}

pub(super) fn metering(stdout: &[u8]) -> (Option<WorkerUsage>, Option<u64>) {
    try_parse_receipt(stdout)
        .map(|r| {
            (
                r.metered_usage(),
                r.retry_after_sec.map(|v| v.clamp(1, 86400)),
            )
        })
        .unwrap_or_default()
}

#[derive(Clone, Debug, PartialEq)]
pub enum GemLatchExitMapping {
    Completed,
    TimedOut,
    Canceled,
    Fault(FailureClass),
}

#[derive(Clone, Debug, PartialEq)]
pub enum GemLatchParsedOutcome {
    Completed {
        session_id: String,
        summary: String,
        usage: Option<WorkerUsage>,
    },
    TimedOut,
    Canceled,
    Fault {
        failure_class: FailureClass,
        detail: String,
    },
}

pub fn map_gemlatch_exit_code(code: i32) -> GemLatchExitMapping {
    match code {
        0 => GemLatchExitMapping::Completed,
        2 | 14 => GemLatchExitMapping::Fault(FailureClass::ExecutionError),
        3 | 4 => GemLatchExitMapping::Fault(FailureClass::ApprovalBlocked),
        5 => GemLatchExitMapping::TimedOut,
        6 => GemLatchExitMapping::Canceled,
        7 => GemLatchExitMapping::Fault(FailureClass::ParseError),
        10 | 12 => GemLatchExitMapping::Fault(FailureClass::Disconnected),
        11 | 13 => GemLatchExitMapping::Fault(FailureClass::ConfigOrModelError),
        15 => GemLatchExitMapping::Fault(FailureClass::RateLimited429),
        _ => GemLatchExitMapping::Fault(FailureClass::ExecutionError),
    }
}

pub fn parse_gemlatch_output(
    stdout: &[u8],
    stderr: &[u8],
    exit_code: Option<i32>,
    report_file_content: Option<&str>,
) -> GemLatchParsedOutcome {
    let code = match exit_code {
        Some(c) => c,
        None => {
            return GemLatchParsedOutcome::Fault {
                failure_class: FailureClass::ExecutionError,
                detail: "gemlatch exited without exit code".to_owned(),
            };
        }
    };

    let mapping = map_gemlatch_exit_code(code);
    match mapping {
        GemLatchExitMapping::TimedOut => return GemLatchParsedOutcome::TimedOut,
        GemLatchExitMapping::Canceled => return GemLatchParsedOutcome::Canceled,
        GemLatchExitMapping::Fault(fc) => {
            let receipt = try_parse_receipt(stdout);
            let stderr_text = String::from_utf8_lossy(stderr).trim().to_owned();
            let detail = receipt
                .as_ref()
                .and_then(|r| r.error.clone().or_else(|| r.summary.clone()))
                .or_else(|| (!stderr_text.is_empty()).then_some(stderr_text))
                .unwrap_or_else(|| format!("gemlatch exited with code {code}"));
            return GemLatchParsedOutcome::Fault {
                failure_class: fc,
                detail,
            };
        }
        GemLatchExitMapping::Completed => {}
    }

    let Some(receipt) = try_parse_receipt(stdout) else {
        return GemLatchParsedOutcome::Fault {
            failure_class: FailureClass::ParseError,
            detail: "gemlatch exited 0 with invalid or missing JSON receipt".to_owned(),
        };
    };

    if receipt.partial_output || receipt.status.as_deref().is_some_and(|s| s != "completed") {
        return GemLatchParsedOutcome::Fault {
            failure_class: FailureClass::ParseError,
            detail: "incomplete GemLatch terminal receipt".into(),
        };
    }
    let usage = receipt.metered_usage();
    let session_id = receipt
        .session_id
        .or(receipt.conversation_id)
        .or(receipt.task_id)
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| "gemlatch_session".to_owned());

    let summary = receipt
        .summary
        .filter(|s| !s.trim().is_empty())
        .or_else(|| {
            report_file_content
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_owned)
        })
        .unwrap_or_else(|| "gemlatch completed".to_owned());

    GemLatchParsedOutcome::Completed {
        session_id,
        summary,
        usage,
    }
}

fn try_parse_receipt(stdout: &[u8]) -> Option<GemLatchReceipt> {
    let text = std::str::from_utf8(stdout).ok()?.trim();
    if text.is_empty() {
        return None;
    }
    if let Ok(r) = serde_json::from_str::<GemLatchReceipt>(text) {
        return Some(r);
    }
    for line in text.lines().rev() {
        let l = line.trim();
        if l.starts_with('{') {
            if let Ok(r) = serde_json::from_str::<GemLatchReceipt>(l) {
                return Some(r);
            }
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn authoritative_metering_on_success_and_limited_calls() {
        let raw=br#"{"metrics":{"usage":{"input_tokens":42,"cached_input_tokens":9,"cost_usd":0.02}},"retry_after_sec":37}"#;
        let (usage, delay) = metering(raw);
        let usage = usage.unwrap();
        assert_eq!(usage.input_tokens, Some(42));
        assert_eq!(usage.cost_usd, Some(0.02));
        assert_eq!(delay, Some(37));
        assert_eq!(
            map_gemlatch_exit_code(15),
            GemLatchExitMapping::Fault(FailureClass::RateLimited429)
        );
        for invalid in [
            r#"{"metrics":{"context_input_bytes":300},"summary":"cost_usd=0"}"#,
            r#"{"usage":{"input_tokens":3,"cached_input_tokens":5}}"#,
            r#"{"usage":{"cost_usd":-5}}"#,
        ] {
            assert!(metering(invalid.as_bytes()).0.is_none());
        }
        assert!(matches!(
            parse_gemlatch_output(
                br#"{"partial_output":true,"status":"completed","summary":"pass"}"#,
                b"",
                Some(0),
                None
            ),
            GemLatchParsedOutcome::Fault { .. }
        ));
    }
}

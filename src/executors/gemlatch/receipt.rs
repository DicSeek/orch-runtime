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

    let usage = receipt
        .usage
        .filter(|u| u.input_tokens.is_some() || u.output_tokens.is_some() || u.cost_usd.is_some());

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

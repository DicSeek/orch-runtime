use serde_json::Value;

use crate::{domain::FailureClass, scheduler::WorkerUsage};

pub const MAX_JSONL_LINE_BYTES: usize = 256 * 1024;

#[derive(Clone, Debug, PartialEq)]
pub struct CodexParsedOutput {
    pub session_id: String,
    pub summary: String,
    pub usage: Option<WorkerUsage>,
}

#[derive(Clone, Debug, PartialEq)]
pub enum CodexParseResult {
    Ok(CodexParsedOutput),
    Fault {
        failure_class: FailureClass,
        detail: String,
        retry_after_s: Option<u64>,
    },
}

pub fn parse_codex_output(
    stdout: &[u8],
    stderr: &[u8],
    exit_code: Option<i32>,
    last_message_from_file: Option<&str>,
) -> CodexParseResult {
    let mut session_id: Option<String> = None;
    let mut agent_message: Option<String> = None;
    let mut saw_turn_completed = false;
    let mut saw_turn_failed = false;
    let mut error_messages: Vec<String> = Vec::new();
    let mut input_tokens: Option<u64> = None;
    let mut output_tokens: Option<u64> = None;
    let mut cost_usd: Option<f64> = None;
    let mut skipped_overlong_lines = 0usize;

    for raw_line in stdout.split(|&b| b == b'\n') {
        let line_bytes = raw_line.strip_suffix(b"\r").unwrap_or(raw_line);
        if line_bytes.is_empty() {
            continue;
        }
        if line_bytes.len() > MAX_JSONL_LINE_BYTES {
            skipped_overlong_lines += 1;
            continue;
        }
        let Ok(line_str) = std::str::from_utf8(line_bytes) else {
            continue;
        };
        let trimmed = line_str.trim();
        if !trimmed.starts_with('{') {
            continue;
        }
        let Ok(val) = serde_json::from_str::<Value>(trimmed) else {
            continue;
        };

        if session_id.is_none() {
            session_id = extract_session_id(&val);
        }

        if let Some(usage_obj) = val
            .get("usage")
            .or_else(|| val.get("response").and_then(|r| r.get("usage")))
        {
            if let Some(inp) = usage_obj.get("input_tokens").and_then(Value::as_u64) {
                input_tokens = Some(input_tokens.unwrap_or(0).saturating_add(inp));
            }
            if let Some(out) = usage_obj.get("output_tokens").and_then(Value::as_u64) {
                output_tokens = Some(output_tokens.unwrap_or(0).saturating_add(out));
            }
            if let Some(cost) = usage_obj.get("cost_usd").and_then(Value::as_f64) {
                cost_usd = Some(cost_usd.unwrap_or(0.0) + cost);
            }
        }

        let event_type = val.get("type").and_then(Value::as_str).unwrap_or("");
        match event_type {
            "turn.completed" => {
                saw_turn_completed = true;
                if let Some(msg) = extract_message_text(&val) {
                    agent_message = Some(msg);
                }
            }
            "turn.failed" | "error" => {
                saw_turn_failed = true;
                if let Some(msg) = extract_error_text(&val) {
                    error_messages.push(msg);
                }
            }
            "item.completed" => {
                if let Some(item) = val.get("item") {
                    let item_type = item.get("type").and_then(Value::as_str).unwrap_or("");
                    if matches!(item_type, "agent_message" | "message") {
                        if let Some(msg) = extract_message_text(item) {
                            agent_message = Some(msg);
                        }
                    } else if item_type == "error" {
                        if let Some(msg) = extract_error_text(item) {
                            error_messages.push(msg);
                        }
                    }
                }
            }
            "message" | "response.completed" => {
                if let Some(msg) = extract_message_text(&val) {
                    agent_message = Some(msg);
                }
            }
            _ => {}
        }
    }

    let stderr_text = String::from_utf8_lossy(stderr).trim().to_owned();

    if saw_turn_failed || exit_code != Some(0) {
        let mut parts = Vec::new();
        if !error_messages.is_empty() {
            parts.push(error_messages.join("; "));
        }
        if !stderr_text.is_empty() {
            parts.push(stderr_text);
        }
        if parts.is_empty() {
            let stdout_text = String::from_utf8_lossy(stdout).trim().to_owned();
            if !stdout_text.is_empty() {
                parts.push(stdout_text.chars().take(600).collect());
            }
        }
        let combined = if parts.is_empty() {
            format!("codex exited with code {exit_code:?}")
        } else {
            parts.join(" | ")
        };
        let (failure_class, retry_after_s) = classify_codex_error(&combined);
        return CodexParseResult::Fault {
            failure_class,
            detail: combined.chars().take(800).collect(),
            retry_after_s,
        };
    }

    let file_msg = last_message_from_file
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned);

    let has_terminal_evidence = session_id.is_some()
        && (saw_turn_completed || agent_message.is_some() || file_msg.is_some());

    if !has_terminal_evidence {
        let detail = if skipped_overlong_lines > 0 {
            "codex exited 0 without terminal completion evidence (overlong JSONL lines skipped)"
                .to_owned()
        } else {
            "codex exited 0 without terminal completion evidence".to_owned()
        };
        return CodexParseResult::Fault {
            failure_class: FailureClass::ParseError,
            detail,
            retry_after_s: None,
        };
    }

    let summary = file_msg
        .or(agent_message)
        .unwrap_or_else(|| "codex completed".to_owned());

    let usage = if input_tokens.is_some() || output_tokens.is_some() || cost_usd.is_some() {
        Some(WorkerUsage {
            input_tokens,
            output_tokens,
            cost_usd,
        })
    } else {
        None
    };

    CodexParseResult::Ok(CodexParsedOutput {
        session_id: session_id.unwrap_or_default(),
        summary,
        usage,
    })
}

fn extract_session_id(val: &Value) -> Option<String> {
    val.get("thread_id")
        .and_then(Value::as_str)
        .or_else(|| val.get("session_id").and_then(Value::as_str))
        .or_else(|| {
            val.get("thread")
                .and_then(|t| t.get("id"))
                .and_then(Value::as_str)
        })
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
}

fn extract_message_text(val: &Value) -> Option<String> {
    if let Some(s) = val.get("text").and_then(Value::as_str) {
        let t = s.trim();
        if !t.is_empty() {
            return Some(t.to_owned());
        }
    }
    if let Some(s) = val.get("last_message").and_then(Value::as_str) {
        let t = s.trim();
        if !t.is_empty() {
            return Some(t.to_owned());
        }
    }
    if let Some(s) = val.get("message").and_then(Value::as_str) {
        let t = s.trim();
        if !t.is_empty() {
            return Some(t.to_owned());
        }
    }
    if let Some(arr) = val.get("content").and_then(Value::as_array) {
        let mut joined = Vec::new();
        for part in arr {
            if let Some(t) = part.get("text").and_then(Value::as_str) {
                if !t.trim().is_empty() {
                    joined.push(t.trim());
                }
            }
        }
        if !joined.is_empty() {
            return Some(joined.join("\n"));
        }
    }
    None
}

fn extract_error_text(val: &Value) -> Option<String> {
    val.get("error")
        .and_then(|e| {
            e.get("message")
                .and_then(Value::as_str)
                .or_else(|| e.as_str())
        })
        .or_else(|| val.get("message").and_then(Value::as_str))
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
}

pub fn classify_codex_error(text: &str) -> (FailureClass, Option<u64>) {
    let lower = text.to_ascii_lowercase();
    if lower.contains("402")
        || lower.contains("payment required")
        || lower.contains("payment_required")
        || lower.contains("insufficient_quota")
        || lower.contains("insufficient balance")
        || lower.contains("billing")
    {
        return (FailureClass::PaymentRequired402, None);
    }
    if lower.contains("429")
        || lower.contains("rate limit")
        || lower.contains("rate_limit")
        || lower.contains("too many requests")
    {
        let retry_after = extract_retry_after_seconds(&lower);
        return (FailureClass::RateLimited429, retry_after);
    }
    if lower.contains("401")
        || lower.contains("403")
        || lower.contains("unauthorized")
        || lower.contains("invalid api key")
        || lower.contains("authentication")
        || lower.contains("model_not_found")
        || lower.contains("unsupported model")
        || lower.contains("unknown model")
        || lower.contains("model_provider")
        || lower.contains("invalid config")
    {
        return (FailureClass::ConfigOrModelError, None);
    }
    if lower.contains("timed out") || lower.contains("timeout") {
        return (FailureClass::Timeout, None);
    }
    if lower.contains("connection")
        || lower.contains("econnreset")
        || lower.contains("econnrefused")
        || lower.contains("broken pipe")
        || lower.contains("unexpected eof")
        || lower.contains("network")
        || lower.contains("socket")
        || lower.contains("disconnect")
    {
        return (FailureClass::Disconnected, None);
    }
    (FailureClass::ExecutionError, None)
}

fn extract_retry_after_seconds(lower: &str) -> Option<u64> {
    for marker in ["retry-after:", "retry_after:", "retry after "] {
        if let Some(idx) = lower.find(marker) {
            let rest = lower[idx + marker.len()..].trim_start();
            let digits: String = rest.chars().take_while(|c| c.is_ascii_digit()).collect();
            if let Ok(secs) = digits.parse::<u64>() {
                return Some(secs);
            }
        }
    }
    None
}

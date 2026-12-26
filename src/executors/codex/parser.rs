use serde_json::Value;

use crate::domain::{FailureClass, WorkerUsage};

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
        usage: Option<WorkerUsage>,
    },
}

pub fn parse_codex_output(
    stdout: &[u8],
    stderr: &[u8],
    exit_code: Option<i32>,
    last_message_from_file: Option<&str>,
) -> CodexParseResult {
    let mut parser = CodexOutputParser::default();
    parser.push(stdout);
    parser.finish(stdout, stderr, exit_code, last_message_from_file)
}

#[derive(Default)]
pub(super) struct CodexOutputParser {
    line: Vec<u8>,
    overlong_line: bool,
    skipped_overlong_line: bool,
    session_id: Option<String>,
    agent_message: Option<String>,
    saw_turn_completed: bool,
    saw_turn_failed: bool,
    error_messages: String,
    // Keep the terminal provider diagnosis even if earlier retries filled the log.
    provider_fault: Option<(FailureClass, Option<u64>)>,
    usage: WorkerUsage,
    usage_snapshot: WorkerUsage,
}

impl CodexOutputParser {
    pub fn push(&mut self, mut chunk: &[u8]) -> bool {
        let mut progress = false;
        while let Some(end) = chunk.iter().position(|&byte| byte == b'\n') {
            self.push_line_bytes(&chunk[..end]);
            if self.end_line() {
                progress = true;
            }
            chunk = &chunk[end + 1..];
        }
        self.push_line_bytes(chunk);
        progress
    }

    fn push_line_bytes(&mut self, bytes: &[u8]) {
        if !self.overlong_line {
            if bytes.len() <= MAX_JSONL_LINE_BYTES - self.line.len() {
                self.line.extend_from_slice(bytes);
            } else {
                self.overlong_line = true;
                self.skipped_overlong_line = true;
            }
        }
    }

    fn end_line(&mut self) -> bool {
        let progress = if !self.overlong_line {
            if let Ok(val) = serde_json::from_slice::<Value>(&self.line) {
                self.parse_event(&val)
            } else {
                false
            }
        } else {
            false
        };
        self.line.clear();
        self.overlong_line = false;
        progress
    }

    fn parse_event(&mut self, val: &Value) -> bool {
        if self.session_id.is_none() {
            self.session_id = extract_session_id(val);
        }

        let event_type = val.get("type").and_then(Value::as_str).unwrap_or("");
        if let Some(usage) = val.get("usage").or_else(|| val.pointer("/response/usage")) {
            let usage = parse_usage(usage);
            if matches!(event_type, "turn.completed" | "turn.failed") {
                self.usage_snapshot = prefer_known(usage, &self.usage_snapshot);
            } else {
                self.usage.add(&usage);
            }
        }

        match event_type {
            "turn.completed" => {
                self.saw_turn_completed = true;
                if let Some(msg) = extract_message_text(val) {
                    self.agent_message = Some(msg);
                }
                true
            }
            "turn.failed" | "error" => {
                self.saw_turn_failed = true;
                self.record_error(val);
                false
            }
            "item.completed" => {
                if let Some(item) = val.get("item") {
                    let item_type = item.get("type").and_then(Value::as_str).unwrap_or("");
                    if matches!(item_type, "agent_message" | "message") {
                        if let Some(msg) = extract_message_text(item) {
                            self.agent_message = Some(msg);
                        }
                        true
                    } else if item_type == "error" {
                        self.record_error(item);
                        false
                    } else {
                        true
                    }
                } else {
                    false
                }
            }
            "message" | "response.completed" => {
                if let Some(msg) = extract_message_text(val) {
                    self.agent_message = Some(msg);
                }
                true
            }
            "" => false,
            _ => true,
        }
    }

    fn record_error(&mut self, val: &Value) {
        if let Some(fault) = provider_error(val, 0) {
            self.provider_fault = Some(fault);
        }
        if self.error_messages.len() < 8192 {
            if let Some(message) = extract_error_text(val) {
                if !self.error_messages.is_empty() {
                    self.error_messages.push_str(" | ");
                }
                self.error_messages.extend(message.chars().take(800));
            }
        }
    }

    pub fn partial(mut self) -> (Option<String>, Option<WorkerUsage>) {
        self.end_line();
        let usage = self.usage();
        (self.session_id, usage)
    }

    fn usage(&self) -> Option<WorkerUsage> {
        // A turn total can repeat usage reported by individual responses.
        let usage = prefer_known(self.usage_snapshot.clone(), &self.usage);
        usage.is_known().then_some(usage)
    }

    pub fn finish(
        mut self,
        stdout: &[u8],
        stderr: &[u8],
        exit_code: Option<i32>,
        last_message_from_file: Option<&str>,
    ) -> CodexParseResult {
        self.end_line();
        let usage = self.usage();
        let stderr_text = String::from_utf8_lossy(stderr);

        if self.saw_turn_failed || exit_code != Some(0) {
            let mut parts = Vec::new();
            if !self.error_messages.is_empty() {
                parts.push(self.error_messages);
            }
            if !stderr_text.trim().is_empty() {
                parts.push(stderr_text.trim().to_owned());
            }
            if parts.is_empty() {
                let stdout_text = String::from_utf8_lossy(stdout);
                if !stdout_text.trim().is_empty() {
                    parts.push(stdout_text.trim().chars().take(600).collect());
                }
            }
            let combined = if parts.is_empty() {
                format!("codex exited with code {exit_code:?}")
            } else {
                parts.join(" | ")
            };
            let (failure_class, retry_after_s) = self
                .provider_fault
                .unwrap_or_else(|| classify_codex_error(&combined));
            return CodexParseResult::Fault {
                failure_class,
                detail: combined.chars().take(800).collect(),
                retry_after_s,
                usage,
            };
        }

        let file_msg = last_message_from_file
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned);

        if self.session_id.is_none()
            || !(self.saw_turn_completed || self.agent_message.is_some() || file_msg.is_some())
        {
            let detail = if self.skipped_overlong_line {
                "codex exited 0 without terminal completion evidence (overlong JSONL lines skipped)"
            } else {
                "codex exited 0 without terminal completion evidence"
            };
            return CodexParseResult::Fault {
                failure_class: FailureClass::ParseError,
                detail: detail.to_owned(),
                retry_after_s: None,
                usage,
            };
        }

        CodexParseResult::Ok(CodexParsedOutput {
            session_id: self.session_id.unwrap_or_default(),
            summary: file_msg
                .or(self.agent_message)
                .unwrap_or_else(|| "codex completed".to_owned()),
            usage,
        })
    }
}

fn parse_usage(usage: &Value) -> WorkerUsage {
    WorkerUsage {
        input_tokens: usage.get("input_tokens").and_then(Value::as_u64),
        cached_input_tokens: usage
            .get("cached_input_tokens")
            .or_else(|| usage.pointer("/input_tokens_details/cached_tokens"))
            .and_then(Value::as_u64),
        output_tokens: usage.get("output_tokens").and_then(Value::as_u64),
        reasoning_tokens: usage
            .get("reasoning_tokens")
            .or_else(|| usage.get("reasoning_output_tokens"))
            .or_else(|| usage.pointer("/output_tokens_details/reasoning_tokens"))
            .and_then(Value::as_u64),
        cost_usd: usage
            .get("cost_usd")
            .and_then(Value::as_f64)
            .filter(|v| v.is_finite() && *v >= 0.0),
    }
}

fn prefer_known(first: WorkerUsage, second: &WorkerUsage) -> WorkerUsage {
    WorkerUsage {
        input_tokens: first.input_tokens.or(second.input_tokens),
        cached_input_tokens: first.cached_input_tokens.or(second.cached_input_tokens),
        output_tokens: first.output_tokens.or(second.output_tokens),
        reasoning_tokens: first.reasoning_tokens.or(second.reasoning_tokens),
        cost_usd: first.cost_usd.or(second.cost_usd),
    }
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

// Drivers may put the provider's JSON body inside error.message as a string.
// Inspect only error fields, never tool output or the successful model response.
fn provider_error(value: &Value, depth: u8) -> Option<(FailureClass, Option<u64>)> {
    if depth > 5 {
        return None;
    }
    let message = value
        .as_str()
        .or_else(|| value.get("message")?.as_str())
        .unwrap_or_default()
        .trim();
    let retry = value
        .get("retry_after")
        .and_then(|s| s.as_u64().or_else(|| s.as_str()?.parse().ok()))
        .or_else(|| extract_retry_after_seconds(&message.to_ascii_lowercase()));
    let nested = value
        .get("error")
        .and_then(|v| provider_error(v, depth + 1))
        .or_else(|| {
            if !message.starts_with('{') {
                return None;
            }
            provider_error(&serde_json::from_str::<Value>(message).ok()?, depth + 1)
        });
    let mut structured = None;
    for key in ["code", "type", "status", "status_code", "http_status"] {
        let Some(field) = value.get(key) else {
            continue;
        };
        let code = match field {
            Value::String(s) => s.to_ascii_lowercase(),
            Value::Number(n) => n.to_string(),
            _ => continue,
        };
        match code.as_str() {
            "402"
            | "insufficient_quota"
            | "insufficient_balance"
            | "payment_required"
            | "quota_exhausted"
            | "billing_hard_limit_reached"
            | "insufficient_credits" => return Some((FailureClass::PaymentRequired402, None)),
            "429" | "rate_limited" | "rate_limit_exceeded" | "rate_limit_error" => {
                structured.get_or_insert(FailureClass::RateLimited429);
            }
            "401" | "403" | "model_not_found" | "invalid_api_key" => {
                structured.get_or_insert(FailureClass::ConfigOrModelError);
            }
            _ => {}
        }
    }
    let (class, after) = classify_codex_error(message);
    // Some gateways wrap an exhausted balance in a generic HTTP 429.
    if class == FailureClass::PaymentRequired402
        || matches!(nested, Some((FailureClass::PaymentRequired402, _)))
    {
        return Some((FailureClass::PaymentRequired402, None));
    }
    let (class, after) = nested.unwrap_or((structured.unwrap_or(class), after));
    (class != FailureClass::ExecutionError).then_some((
        class,
        if class == FailureClass::RateLimited429 {
            after.or(retry)
        } else {
            None
        },
    ))
}

pub fn classify_codex_error(text: &str) -> (FailureClass, Option<u64>) {
    let lower = text.to_ascii_lowercase();
    let status = |code: &str| {
        lower.match_indices(code).any(|(offset, _)| {
            let prefix = lower[..offset]
                .trim_end_matches(|c: char| c.is_whitespace() || matches!(c, ':' | '=' | '"'));
            let suffix = &lower[offset + code.len()..];
            !suffix.starts_with(|c: char| c.is_ascii_alphanumeric() || c == '_')
                && (prefix.is_empty()
                    || [
                        "http",
                        "http/1.1",
                        "http/2",
                        "status",
                        "status_code",
                        "code",
                        "error",
                    ]
                    .iter()
                    .any(|marker| prefix.ends_with(marker)))
        })
    };
    if status("402")
        || lower.contains("payment required")
        || lower.contains("payment_required")
        || lower.contains("insufficient_quota")
        || lower.contains("insufficient balance")
        || lower.contains("insufficient_balance")
        || lower.contains("insufficient credits")
        || lower.contains("billing hard limit")
        || [
            "余额不足",
            "积分不足",
            "额度已耗尽",
            "额度耗尽",
            "额度不足",
            "配额已耗尽",
            "配额不足",
            "积分已用完",
            "积分耗尽",
            "余额已耗尽",
            "配额已用完",
            "额度已用完",
            "请充值后重试",
        ]
        .iter()
        .any(|term| lower.contains(term))
    {
        return (FailureClass::PaymentRequired402, None);
    }
    if status("429")
        || lower.contains("rate limit")
        || lower.contains("rate_limit")
        || lower.contains("too many requests")
    {
        let retry_after = extract_retry_after_seconds(&lower);
        return (FailureClass::RateLimited429, retry_after);
    }
    if status("401")
        || status("403")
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
    if [
        "approval required",
        "requires approval",
        "approval denied",
        "approval policy",
        "permission denied",
        "sandbox denied",
    ]
    .iter()
    .any(|pattern| lower.contains(pattern))
    {
        return (FailureClass::ApprovalBlocked, None);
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

#[cfg(test)]
mod tests {
    use super::CodexOutputParser;

    #[test]
    fn push_counts_only_non_error_typed_events_as_progress() {
        let mut parser = CodexOutputParser::default();
        assert!(!parser.push(b"Reconnecting... 1/5\n"));
        assert!(!parser.push(br#"{"type":"error","message":"connection refused"}"#));
        assert!(!parser.push(b"\n"));
        assert!(!parser.push(b"{\"type\":\"turn.failed\",\"error\":{\"message\":\"down\"}}\n"));
        assert!(!parser.push(
            b"{\"type\":\"item.completed\",\"item\":{\"type\":\"error\",\"message\":\"retry\"}}\n"
        ));
        assert!(parser.push(b"{\"type\":\"item.completed\",\"item\":{\"type\":\"agent_message\",\"text\":\"ok\"}}\n"));
        assert!(parser.push(b"{\"type\":\"turn.completed\"}\n"));
    }
}

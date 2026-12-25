pub mod parser;
mod session;

use std::{
    fs,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::Duration,
};

use chrono::Local;

use crate::{
    artifacts::publish_artifact,
    config::{is_valid_effort_token, Config},
    domain::{Access, FailureClass},
    executors::{
        build_command_spec, resolve_executable, sanitize_and_bound, sanitize_diagnostic,
        truncate_utf8, MAX_SANITIZED_ARTIFACT_BYTES,
    },
    platform::{run_command_with_timeouts_in_job, CommandTimeout},
    scheduler::{AttemptOutcome, AttemptRequest},
    store::Store,
};

use self::parser::{CodexOutputParser, CodexParseResult};

pub struct CodexExecutor {
    store: Arc<Mutex<Store>>,
    config: Config,
}

impl CodexExecutor {
    pub fn new(store: Arc<Mutex<Store>>, config: Config) -> Self {
        Self { store, config }
    }

    pub async fn execute(&self, req: AttemptRequest) -> AttemptOutcome {
        let task_id = req.task.id.clone();
        let attempt = req.attempt_no;
        let mut exit_code = None;
        let outcome = self.execute_inner(req, &mut exit_code).await;
        let (cause, retry) = match &outcome {
            AttemptOutcome::ChannelFault {
                failure_class,
                retry_after_s,
                ..
            } => (failure_class.as_str(), *retry_after_s),
            AttemptOutcome::TimedOut {
                kind: Some(CommandTimeout::Idle),
                ..
            } => ("idle_timeout", None),
            AttemptOutcome::TimedOut { .. } => ("wall_timeout", None),
            AttemptOutcome::Canceled { .. } => ("user_canceled", None),
            AttemptOutcome::Completed { .. } => return outcome,
        };
        // Never copy the provider body, session, prompt or command into this file.
        let error = serde_json::json!({
            "schema_version": 1, "worker":"sol", "attempt":attempt,
            "failure_class":cause, "retry_after_s":retry, "exit_code":exit_code,
            "action":crate::domain::failure_taxonomy::recommended_action(cause)
                .unwrap_or(if cause == "user_canceled" {"none"} else {"inspect_sanitized_transcript"}),
        });
        if let Ok(mut store) = self.store.lock() {
            let path = format!("{task_id}/codex_terminal_error_attempt_{attempt}.json");
            if let Err(err) = publish_artifact(
                &mut store,
                &self.config.runtime.artifact_root,
                &task_id,
                None,
                "terminal_error",
                &path,
                None,
                error.to_string().as_bytes(),
            ) {
                tracing::error!(%task_id, error = %err, "failed to publish terminal error");
            }
        }
        outcome
    }

    async fn execute_inner(
        &self,
        req: AttemptRequest,
        exit_code: &mut Option<i32>,
    ) -> AttemptOutcome {
        let sol = &self.config.workers.sol;
        if let Err(err) = sol.validate_allowlist() {
            return AttemptOutcome::ChannelFault {
                failure_class: FailureClass::ConfigOrModelError,
                detail: err.to_string(),
                retry_after_s: None,
                usage: None,
            };
        }

        let Some(codex_bin) = resolve_executable(&sol.codex_bin) else {
            return AttemptOutcome::ChannelFault {
                failure_class: FailureClass::ConfigOrModelError,
                detail: format!("codex_bin not found: {}", sol.codex_bin.display()),
                retry_after_s: None,
                usage: None,
            };
        };

        let worktree = req
            .worktree_path
            .clone()
            .or_else(|| {
                self.store
                    .lock()
                    .ok()?
                    .resolve_repo_config(&req.task.repo_id)
                    .ok()
                    .map(|r| r.root)
            })
            .unwrap_or_else(|| PathBuf::from("."));

        let task_art_dir = self.config.runtime.artifact_root.join(&req.task.id);
        if let Err(err) = fs::create_dir_all(&task_art_dir) {
            return AttemptOutcome::ChannelFault {
                failure_class: FailureClass::ExecutionError,
                detail: format!("failed to prepare artifact dir: {err}"),
                retry_after_s: None,
                usage: None,
            };
        }
        let last_msg_path =
            task_art_dir.join(format!("codex_last_msg_attempt_{}.txt", req.attempt_no));

        let args = match build_codex_args(&req, &worktree, &last_msg_path, &self.config) {
            Ok(a) => a,
            Err((fc, detail)) => {
                return AttemptOutcome::ChannelFault {
                    failure_class: fc,
                    detail,
                    retry_after_s: None,
                    usage: None,
                };
            }
        };

        let mut spec = build_command_spec(&codex_bin, &args, &worktree);
        spec.diagnostic_tail = true;
        spec.stdin_bytes = Some(build_codex_stdin(&req));

        let parser = Arc::new(Mutex::new(CodexOutputParser::default()));
        let reader_parser = Arc::clone(&parser);
        let started = Local::now();
        let runtime = &self.config.runtime;
        let output = match run_command_with_timeouts_in_job(
            spec,
            req.timeout.min(Duration::from_secs(runtime.wall_timeout_s)),
            Some(Duration::from_secs(runtime.idle_timeout_s)),
            req.cancel.clone(),
            move |chunk| {
                reader_parser
                    .lock()
                    .expect("codex JSONL parser lock")
                    .push(chunk)
            },
        )
        .await
        {
            Ok(out) => out,
            Err(err) => {
                return AttemptOutcome::ChannelFault {
                    failure_class: FailureClass::ExecutionError,
                    detail: format!("failed to spawn codex: {err}"),
                    retry_after_s: None,
                    usage: None,
                };
            }
        };

        let parser = std::mem::take(&mut *parser.lock().expect("codex JSONL parser lock"));

        *exit_code = output.exit_code;
        let sanitized_log = transcript(&output.stdout, &output.stderr, &self.config);
        if let Ok(mut store) = self.store.lock() {
            let rel_path = format!(
                "{}/codex_transcript_attempt_{}.log",
                req.task.id, req.attempt_no
            );
            if let Err(err) = publish_artifact(
                &mut store,
                &self.config.runtime.artifact_root,
                &req.task.id,
                None,
                "transcript",
                &rel_path,
                None,
                sanitized_log.as_bytes(),
            ) {
                tracing::error!(task_id = %req.task.id, error = %err, "failed to publish codex transcript");
            }
        }

        if output.canceled || output.timeout_kind.is_some() {
            let (reported_session, usage) = parser.partial();
            let session_id = req
                .resume_session_id
                .or_else(|| reported_session.filter(|id| is_valid_session_id(id)));
            if output.canceled {
                return AttemptOutcome::Canceled { session_id, usage };
            }
            let session_id = session_id.or_else(|| {
                (output.timeout_kind == Some(CommandTimeout::Wall)
                    && self.config.runtime.timeout_resume_limit > 0
                    && req.task.brief.access == Access::Write
                    && req.worktree_path.is_some())
                .then(|| session::find_recent_session(&worktree, started))
                .flatten()
            });
            return AttemptOutcome::TimedOut {
                kind: output.timeout_kind,
                session_id,
                usage,
            };
        }

        let last_msg_from_file = fs::read_to_string(&last_msg_path).ok();
        match parser.finish(
            &output.stdout,
            &output.stderr,
            output.exit_code,
            last_msg_from_file.as_deref(),
        ) {
            // The parser observes the complete stream. Preserve its terminal
            // faults, but never accept a success from incomplete capture.
            CodexParseResult::Ok(parsed) if output.stdout_truncated || output.stderr_truncated => {
                AttemptOutcome::ChannelFault {
                    failure_class: FailureClass::ExecutionError,
                    detail: "codex output incomplete (capture truncated)".to_owned(),
                    retry_after_s: None,
                    usage: parsed.usage,
                }
            }
            CodexParseResult::Ok(parsed)
                if !is_valid_session_id(&parsed.session_id)
                    || req
                        .resume_session_id
                        .as_ref()
                        .is_some_and(|id| id != &parsed.session_id) =>
            {
                AttemptOutcome::ChannelFault {
                    failure_class: FailureClass::ParseError,
                    detail: "codex reported an unexpected session ID".to_owned(),
                    retry_after_s: None,
                    usage: parsed.usage,
                }
            }
            CodexParseResult::Ok(parsed) => AttemptOutcome::Completed {
                session_id: parsed.session_id,
                candidate_oid: None,
                summary: sanitize_and_bound(&parsed.summary, &self.config, 8 * 1024),
                diff_stats: None,
                usage: parsed.usage,
            },
            CodexParseResult::Fault {
                failure_class,
                detail,
                retry_after_s,
                usage,
            } => AttemptOutcome::ChannelFault {
                failure_class,
                detail: sanitize_and_bound(&detail, &self.config, 2048),
                retry_after_s,
                usage,
            },
        }
    }
}

fn transcript(stdout: &[u8], stderr: &[u8], config: &Config) -> String {
    const HEADER: &str = "=== STDOUT ===\n";
    const DIVIDER: &str = "\n=== STDERR ===\n";
    let sanitize = |bytes: &[u8]| {
        let redacted = sanitize_and_bound(&String::from_utf8_lossy(bytes), config, usize::MAX);
        sanitize_diagnostic(&redacted, usize::MAX)
    };
    let out = sanitize(stdout);
    let err = sanitize(stderr);
    let budget = MAX_SANITIZED_ARTIFACT_BYTES - HEADER.len() - DIVIDER.len() - 1;
    let stderr_budget = err
        .len()
        .min((budget / 3).max(budget.saturating_sub(out.len())));
    let out = head_tail(&out, budget - stderr_budget);
    let err = head_tail(&err, stderr_budget);
    format!("{HEADER}{out}{DIVIDER}{err}\n")
}

fn head_tail(text: &str, limit: usize) -> String {
    const GAP: &str = "\n[... transcript truncated ...]\n";
    if text.len() <= limit || limit < GAP.len() {
        return truncate_utf8(text, limit);
    }
    let remaining = limit - GAP.len();
    let head = truncate_utf8(text, remaining / 2);
    let mut offset = text.len() - (remaining - head.len());
    while !text.is_char_boundary(offset) {
        offset += 1;
    }
    format!("{head}{GAP}{}", &text[offset..])
}

pub fn build_codex_args(
    req: &AttemptRequest,
    worktree: &Path,
    last_msg_path: &Path,
    config: &Config,
) -> Result<Vec<String>, (FailureClass, String)> {
    let sol = &config.workers.sol;
    if let Err(err) = sol.validate_allowlist() {
        return Err((FailureClass::ConfigOrModelError, err.to_string()));
    }

    let effort = sol
        .resolve_effort(req.task.brief.effort, req.task.brief.kind.clone())
        .0;
    if !is_valid_effort_token(effort) {
        return Err((
            FailureClass::ConfigOrModelError,
            "reasoning_effort contains invalid characters".to_owned(),
        ));
    }

    let provider_cfg = format!("model_provider={}", sol.provider);
    let effort_cfg = format!("model_reasoning_effort={effort}");
    let last_msg_str = last_msg_path.to_string_lossy().into_owned();

    let sandbox = if req.read_only_diagnosis || req.task.brief.access == Access::Read {
        "read-only"
    } else {
        "workspace-write"
    };

    if let Some(sid) = &req.resume_session_id {
        if !is_valid_session_id(sid) {
            return Err((
                FailureClass::ExecutionError,
                "invalid resume session ID".to_owned(),
            ));
        }
        let sandbox_cfg = format!("sandbox_mode={sandbox}");
        Ok(vec![
            "exec".to_owned(),
            "resume".to_owned(),
            "--json".to_owned(),
            "-m".to_owned(),
            sol.model.clone(),
            "-c".to_owned(),
            provider_cfg,
            "-c".to_owned(),
            effort_cfg,
            "-c".to_owned(),
            sandbox_cfg,
            "-o".to_owned(),
            last_msg_str,
            sid.clone(),
            "-".to_owned(),
        ])
    } else {
        Ok(vec![
            "exec".to_owned(),
            "--json".to_owned(),
            "-s".to_owned(),
            sandbox.to_owned(),
            "-C".to_owned(),
            worktree.to_string_lossy().into_owned(),
            "-m".to_owned(),
            sol.model.clone(),
            "-c".to_owned(),
            provider_cfg,
            "-c".to_owned(),
            effort_cfg,
            "--color".to_owned(),
            "never".to_owned(),
            "-o".to_owned(),
            last_msg_str,
            "-".to_owned(),
        ])
    }
}

pub fn build_codex_stdin(req: &AttemptRequest) -> Vec<u8> {
    if req.resume_session_id.is_some() {
        if req.timeout_resume {
            let mut message = format!(
                "The previous Codex attempt reached its wall timeout. Continue the original task from the current worktree and session state. Inspect existing changes before continuing and follow the original path and approval constraints.\n\nObjective:\n{}\n",
                req.task.brief.objective
            );
            if let Some(feedback) = &req.repair_feedback {
                message.push_str(&format!(
                    "\nThe interrupted attempt was addressing this acceptance feedback:\n{feedback}\n"
                ));
            }
            return message.into_bytes();
        }
        let feedback = req
            .repair_feedback
            .as_deref()
            .unwrap_or("Acceptance checks failed. Please inspect and fix.");
        return format!(
            "Acceptance verification failed on the previous attempt. Fix the issues below without touching forbidden paths:\n\n{feedback}\n"
        )
        .into_bytes();
    }

    let mut body = format!(
        "Task ID: {}\nRepo: {}\nKind: {}\nAccess: {}\n\nObjective:\n{}\n",
        req.task.id,
        req.task.repo_id,
        req.task.brief.kind,
        req.task.brief.access.as_str(),
        req.task.brief.objective
    );
    if !req.task.brief.context_files.is_empty() {
        body.push_str("\nContext files:\n");
        for f in &req.task.brief.context_files {
            body.push_str(&format!("- {f}\n"));
        }
    }
    if !req.task.brief.allowed_globs.is_empty() {
        body.push_str("\nAllowed globs:\n");
        for g in &req.task.brief.allowed_globs {
            body.push_str(&format!("- {g}\n"));
        }
    }
    if !req.task.brief.forbidden_paths.is_empty() {
        body.push_str("\nForbidden paths:\n");
        for p in &req.task.brief.forbidden_paths {
            body.push_str(&format!("- {p}\n"));
        }
    }
    if !req.task.brief.checks.is_empty() {
        body.push_str("\nAcceptance checks:\n");
        for c in &req.task.brief.checks {
            body.push_str(&format!("- {c}\n"));
        }
    }
    if !req.upstream_artifact_paths.is_empty() {
        body.push_str("\nUpstream artifacts (read-only paths):\n");
        for (name, path) in &req.upstream_artifact_paths {
            body.push_str(&format!("- {name}: {}\n", path.display()));
        }
    }
    body.into_bytes()
}

fn is_valid_session_id(id: &str) -> bool {
    !id.starts_with('-') && is_valid_cli_token(id, 128)
}

fn is_valid_cli_token(val: &str, max_len: usize) -> bool {
    !val.is_empty()
        && val.len() <= max_len
        && val
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'.' | b'-'))
}

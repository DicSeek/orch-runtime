pub mod parser;

use std::{
    fs,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
};

use crate::{
    artifacts::publish_artifact,
    config::Config,
    domain::{Access, FailureClass},
    executors::{
        build_command_spec, resolve_executable, sanitize_and_bound, MAX_SANITIZED_ARTIFACT_BYTES,
    },
    platform::run_command_in_job,
    scheduler::{AttemptOutcome, AttemptRequest},
    store::Store,
};

use self::parser::{parse_codex_output, CodexParseResult};

pub struct CodexExecutor {
    store: Arc<Mutex<Store>>,
    config: Config,
}

impl CodexExecutor {
    pub fn new(store: Arc<Mutex<Store>>, config: Config) -> Self {
        Self { store, config }
    }

    pub async fn execute(&self, req: AttemptRequest) -> AttemptOutcome {
        let sol = &self.config.workers.sol;
        if let Err(err) = sol.validate_allowlist() {
            return AttemptOutcome::ChannelFault {
                failure_class: FailureClass::ConfigOrModelError,
                detail: err.to_string(),
                retry_after_s: None,
            };
        }

        let Some(codex_bin) = resolve_executable(&sol.codex_bin) else {
            return AttemptOutcome::ChannelFault {
                failure_class: FailureClass::ConfigOrModelError,
                detail: format!("codex_bin not found: {}", sol.codex_bin.display()),
                retry_after_s: None,
            };
        };

        let worktree = req
            .worktree_path
            .clone()
            .or_else(|| {
                self.config
                    .repos
                    .get(&req.task.repo_id)
                    .map(|r| r.root.clone())
            })
            .unwrap_or_else(|| PathBuf::from("."));

        let task_art_dir = self.config.runtime.artifact_root.join(&req.task.id);
        if let Err(err) = fs::create_dir_all(&task_art_dir) {
            return AttemptOutcome::ChannelFault {
                failure_class: FailureClass::ExecutionError,
                detail: format!("failed to prepare artifact dir: {err}"),
                retry_after_s: None,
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
                };
            }
        };

        let mut spec = build_command_spec(&codex_bin, &args, &worktree);
        spec.stdin_bytes = Some(build_codex_stdin(&req));

        let output = match run_command_in_job(spec, req.timeout, req.cancel.clone()).await {
            Ok(out) => out,
            Err(err) => {
                return AttemptOutcome::ChannelFault {
                    failure_class: FailureClass::ExecutionError,
                    detail: format!("failed to spawn codex: {err}"),
                    retry_after_s: None,
                };
            }
        };

        if output.canceled {
            return AttemptOutcome::Canceled;
        }
        if output.timed_out {
            return AttemptOutcome::TimedOut;
        }

        let last_msg_from_file = fs::read_to_string(&last_msg_path).ok();
        let combined_log = format!(
            "=== STDOUT ===\n{}\n=== STDERR ===\n{}\n",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        let sanitized_log =
            sanitize_and_bound(&combined_log, &self.config, MAX_SANITIZED_ARTIFACT_BYTES);
        if let Ok(mut store) = self.store.lock() {
            let rel_path = format!(
                "{}/codex_transcript_attempt_{}.log",
                req.task.id, req.attempt_no
            );
            let _ = publish_artifact(
                &mut store,
                &self.config.runtime.artifact_root,
                &req.task.id,
                None,
                "transcript",
                &rel_path,
                None,
                sanitized_log.as_bytes(),
            );
        }

        match parse_codex_output(
            &output.stdout,
            &output.stderr,
            output.exit_code,
            last_msg_from_file.as_deref(),
        ) {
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
            } => AttemptOutcome::ChannelFault {
                failure_class,
                detail: sanitize_and_bound(&detail, &self.config, 2048),
                retry_after_s,
            },
        }
    }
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

    if !is_valid_cli_token(&sol.reasoning_effort, 128) {
        return Err((
            FailureClass::ConfigOrModelError,
            format!(
                "reasoning_effort {} contains invalid characters",
                sol.reasoning_effort
            ),
        ));
    }

    let provider_cfg = format!("model_provider={}", sol.provider);
    let effort_cfg = format!("model_reasoning_effort={}", sol.reasoning_effort);
    let last_msg_str = last_msg_path.to_string_lossy().into_owned();

    let sandbox = if req.read_only_diagnosis || req.task.brief.access == Access::Read {
        "read-only"
    } else {
        "workspace-write"
    };

    if let Some(sid) = &req.resume_session_id {
        if !is_valid_cli_token(sid, 128) {
            return Err((
                FailureClass::ExecutionError,
                format!("invalid resume_session_id: {sid}"),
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

fn is_valid_cli_token(val: &str, max_len: usize) -> bool {
    !val.is_empty()
        && val.len() <= max_len
        && val
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'.' | b'-'))
}

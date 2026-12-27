pub mod receipt;

use std::{
    fs,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::Duration,
};

use tokio::sync::Semaphore;
use tokio_util::sync::CancellationToken;

use crate::{
    artifacts::publish_artifact,
    config::Config,
    domain::{Access, FailureClass, InteractionPolicy},
    executors::{
        build_command_spec, resolve_executable, resolve_loopback_port, sanitize_and_bound,
        MAX_SANITIZED_ARTIFACT_BYTES,
    },
    platform::run_command_in_job,
    scheduler::{AttemptOutcome, AttemptRequest},
    store::Store,
};

use self::receipt::{parse_gemlatch_output, GemLatchParsedOutcome};

pub struct GemLatchExecutor {
    store: Arc<Mutex<Store>>,
    config: Config,
    serial_gate: Arc<Semaphore>,
}

impl GemLatchExecutor {
    pub fn new(store: Arc<Mutex<Store>>, config: Config) -> Self {
        Self {
            store,
            config,
            serial_gate: Arc::new(Semaphore::new(1)),
        }
    }

    pub async fn execute(&self, mut req: AttemptRequest) -> AttemptOutcome {
        let permit = tokio::select! {
            _ = req.cancel.cancelled() => return AttemptOutcome::canceled(),
            res = self.serial_gate.acquire() => match res {
                Ok(p) => p,
                Err(_) => return AttemptOutcome::ChannelFault {
                    failure_class: FailureClass::ExecutionError,
                    detail: "gemlatch serial gate closed".to_owned(),
                    retry_after_s: None,
                    usage: None,
                },
            }
        };
        let _permit = permit;

        let Some(bin_cfg) = &self.config.workers.hydrogen.gemlatch_bin else {
            return AttemptOutcome::ChannelFault {
                failure_class: FailureClass::ConfigOrModelError,
                detail: "gemlatch_bin is not configured".to_owned(),
                retry_after_s: None,
                usage: None,
            };
        };
        let Some(gemlatch_bin) = resolve_executable(bin_cfg) else {
            return AttemptOutcome::ChannelFault {
                failure_class: FailureClass::ConfigOrModelError,
                detail: format!("gemlatch_bin not found: {}", bin_cfg.display()),
                retry_after_s: None,
                usage: None,
            };
        };

        let workspace = req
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

        let brief_file =
            task_art_dir.join(format!("gemlatch_brief_attempt_{}.txt", req.attempt_no));
        let report_path =
            task_art_dir.join(format!("gemlatch_report_attempt_{}.md", req.attempt_no));
        let marker = format!("Orch attempt: {}", uuid::Uuid::new_v4());
        let brief_body = format!("{marker}\n{}", build_gemlatch_brief(&req));
        if let Err(err) = fs::write(&brief_file, brief_body) {
            return AttemptOutcome::ChannelFault {
                failure_class: FailureClass::ExecutionError,
                detail: format!("failed to write brief file: {err}"),
                retry_after_s: None,
                usage: None,
            };
        }

        let interaction_policy = req
            .task
            .brief
            .interaction_policy
            .unwrap_or(self.config.runtime.interaction_policy);
        let port = resolve_loopback_port(&self.config.workers.hydrogen.gateway_endpoint_env);
        // Keep cleanup inside the worker budget, including the primary review's
        // slice of the deadline. A remote delegate may outlive its local CLI.
        let cleanup = if port.is_some() {
            (req.timeout / 6).min(Duration::from_secs(3))
        } else {
            Duration::ZERO
        };
        req.timeout = req.timeout.saturating_sub(cleanup);
        let mut args = build_gemlatch_args(
            &req,
            &workspace,
            &brief_file,
            &report_path,
            interaction_policy,
        );
        if let Some(port) = port {
            args.extend(["--port".into(), port.to_string()]);
        }
        let mut spec = build_command_spec(&gemlatch_bin, &args, &workspace);
        spec.env.insert(
            crate::diagnostics::ERROR_LOG_ENV.to_owned(),
            crate::diagnostics::error_log_path(&self.config.runtime.db_path)
                .to_string_lossy()
                .into_owned(),
        );

        let output = match run_command_in_job(spec, req.timeout, req.cancel.clone()).await {
            Ok(out) => out,
            Err(err) => {
                return AttemptOutcome::ChannelFault {
                    failure_class: FailureClass::ExecutionError,
                    detail: format!("failed to spawn gemlatch: {err}"),
                    retry_after_s: None,
                    usage: None,
                };
            }
        };

        let (metered, retry) = if output.stdout_truncated {
            (None, None)
        } else {
            receipt::metering(&output.stdout)
        };
        if output.canceled || output.timed_out {
            if let Some(port) = port {
                Self::best_effort_cancel(&gemlatch_bin, &workspace, port, &marker, cleanup).await;
            }
            return if output.canceled {
                AttemptOutcome::Canceled {
                    session_id: None,
                    usage: metered,
                }
            } else {
                AttemptOutcome::TimedOut {
                    kind: None,
                    session_id: None,
                    usage: metered,
                }
            };
        }

        if output.stdout_truncated || output.stderr_truncated {
            return AttemptOutcome::ChannelFault {
                failure_class: FailureClass::ExecutionError,
                detail: format!(
                    "gemlatch output incomplete (stdout_truncated={}, stderr_truncated={})",
                    output.stdout_truncated, output.stderr_truncated
                ),
                retry_after_s: None,
                usage: None,
            };
        }

        let report_content = fs::read_to_string(&report_path).ok();
        let raw_receipt = String::from_utf8_lossy(&output.stdout).into_owned();
        let sanitized_receipt =
            sanitize_and_bound(&raw_receipt, &self.config, MAX_SANITIZED_ARTIFACT_BYTES);
        if let Ok(mut store) = self.store.lock() {
            let rel_path = format!(
                "{}/gemlatch_receipt_attempt_{}.json",
                req.task.id, req.attempt_no
            );
            if let Err(err) = publish_artifact(
                &mut store,
                &self.config.runtime.artifact_root,
                &req.task.id,
                None,
                "gemlatch_receipt",
                &rel_path,
                None,
                sanitized_receipt.as_bytes(),
            ) {
                tracing::error!(task_id = %req.task.id, error = %err, "failed to publish gemlatch receipt");
            }
        }

        match parse_gemlatch_output(
            &output.stdout,
            &output.stderr,
            output.exit_code,
            report_content.as_deref(),
        ) {
            GemLatchParsedOutcome::Completed {
                session_id,
                summary,
                usage,
            } => AttemptOutcome::Completed {
                session_id,
                candidate_oid: None,
                summary: sanitize_and_bound(&summary, &self.config, 8 * 1024),
                diff_stats: None,
                usage,
            },
            GemLatchParsedOutcome::TimedOut => AttemptOutcome::TimedOut {
                kind: None,
                session_id: None,
                usage: metered,
            },
            GemLatchParsedOutcome::Canceled => AttemptOutcome::Canceled {
                session_id: None,
                usage: metered,
            },
            GemLatchParsedOutcome::Fault {
                failure_class,
                detail,
            } => AttemptOutcome::ChannelFault {
                failure_class,
                detail: sanitize_and_bound(&detail, &self.config, 2048),
                retry_after_s: retry,
                usage: metered,
            },
        }
    }

    async fn best_effort_cancel(
        gemlatch_bin: &Path,
        workspace: &Path,
        port: u16,
        marker: &str,
        budget: Duration,
    ) {
        if budget.is_zero() {
            return;
        }
        let port_str = port.to_string();
        let status_args = vec![
            "task".to_owned(),
            "status".to_owned(),
            "--port".to_owned(),
            port_str.clone(),
        ];
        let Ok(status) = run_command_in_job(
            build_command_spec(gemlatch_bin, &status_args, workspace),
            budget / 2,
            CancellationToken::new(),
        )
        .await
        else {
            return;
        };
        if status.exit_code != Some(0)
            || status.timed_out
            || status.canceled
            || status.stdout_truncated
        {
            return;
        }
        let Ok(snapshot) = serde_json::from_slice::<serde_json::Value>(&status.stdout) else {
            return;
        };
        let Some(task_id) = owned_active_task(&snapshot, marker) else {
            return;
        };

        let cancel_args = vec![
            "task".to_owned(),
            "cancel".to_owned(),
            "--port".to_owned(),
            port_str,
            task_id.to_owned(),
        ];
        let _ = run_command_in_job(
            build_command_spec(gemlatch_bin, &cancel_args, workspace),
            budget / 2,
            CancellationToken::new(),
        )
        .await;
    }
}

// The gateway generates its own task ID. Never cancel the latest task solely
// because it is active or because its workspace matches the reviewed repo.
fn owned_active_task<'a>(status: &'a serde_json::Value, marker: &str) -> Option<&'a str> {
    let task = &status["latest"]["task"];
    let id = task["task_id"].as_str()?;
    if !id.starts_with("task_")
        || id.len() > 128
        || !id.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
        || task["prompt"].as_str()?.lines().next()? != marker
        || !matches!(task["status"].as_str()?, "pending" | "claimed" | "running")
    {
        return None;
    }
    status["active_task_ids"]
        .as_array()?
        .iter()
        .any(|v| v.as_str() == Some(id))
        .then_some(id)
}

pub fn build_gemlatch_args(
    req: &AttemptRequest,
    workspace: &Path,
    brief_file: &Path,
    report_path: &Path,
    interaction_policy: InteractionPolicy,
) -> Vec<String> {
    let template = if req.read_only_diagnosis {
        "recon"
    } else if req.task.brief.access == Access::Read {
        if req.task.brief.kind == "review" {
            "review"
        } else {
            "recon"
        }
    } else {
        match req.task.brief.kind.as_str() {
            "recon" => "recon",
            "test" => "test",
            "review" => "review",
            _ => "build",
        }
    };

    let approval_timeout_sec = match interaction_policy {
        InteractionPolicy::NoPrompt => "0",
        InteractionPolicy::AllowHumanPrompt => "180",
    };

    let budget_s = req.timeout.as_secs().max(1).to_string();

    let mut args = vec![
        "delegate".to_owned(),
        "--task-file".to_owned(),
        brief_file.to_string_lossy().into_owned(),
        "--workspace".to_owned(),
        workspace.to_string_lossy().into_owned(),
        "--template".to_owned(),
        template.to_owned(),
        "--ui-mode".to_owned(),
        "task".to_owned(),
        "--task-reasoning".to_owned(),
        if template == "review" {
            "deep"
        } else {
            "everyday"
        }
        .to_owned(),
        "--format".to_owned(),
        "json".to_owned(),
        "--max-acceptance-retries".to_owned(),
        "1".to_owned(),
        "--approval-timeout-sec".to_owned(),
        approval_timeout_sec.to_owned(),
        "--timeout-sec".to_owned(),
        budget_s,
        "--report-path".to_owned(),
        report_path.to_string_lossy().into_owned(),
    ];

    if req.resume_session_id.is_some() {
        args.push("--continue".to_owned());
    } else {
        args.push("--new-chat".to_owned());
        let mention = std::env::var("GEMLATCH_MENTION")
            .ok()
            .map(|v| v.trim().to_owned())
            .filter(|v| !v.is_empty())
            .unwrap_or_else(|| "MY".to_owned());
        args.push("--mention".to_owned());
        args.push(mention);
    }

    args
}

fn build_gemlatch_brief(req: &AttemptRequest) -> String {
    let mut body = format!(
        "Task ID: {}\nRepo: {}\nKind: {}\nAccess: {}\nReadOnlyDiagnosis: {}\n\nObjective:\n{}\n",
        req.task.id,
        req.task.repo_id,
        req.task.brief.kind,
        req.task.brief.access.as_str(),
        req.read_only_diagnosis,
        req.task.brief.objective
    );
    if !req.upstream_artifact_paths.is_empty() {
        body.push_str("\nUpstream artifacts (read-only paths):\n");
        for (name, path) in &req.upstream_artifact_paths {
            body.push_str(&format!("- {name}: {}\n", path.display()));
        }
    }
    if let Some(fb) = &req.repair_feedback {
        body.push_str(&format!("\nContext / Fault Feedback:\n{fb}\n"));
    }
    body
}

#[cfg(test)]
mod cancellation_tests {
    use super::*;
    use serde_json::json;

    fn snapshot() -> serde_json::Value {
        json!({"active_task_ids":["task_123"], "latest":{"task":{
            "task_id":"task_123", "status":"running", "prompt":"Orch attempt: sample\nTask ID: local_1"
        }}})
    }

    #[test]
    fn cancel_requires_an_active_remote_id_bound_to_this_attempt() {
        let mut s = snapshot();
        assert_eq!(
            owned_active_task(&s, "Orch attempt: sample"),
            Some("task_123")
        );
        assert_eq!(owned_active_task(&s, "Orch attempt: other"), None);
        s["active_task_ids"] = json!(["task_456"]);
        assert_eq!(owned_active_task(&s, "Orch attempt: sample"), None);
        s = snapshot();
        s["latest"]["task"]["status"] = json!("completed");
        assert_eq!(owned_active_task(&s, "Orch attempt: sample"), None);
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn only_the_matching_gateway_attempt_receives_cancel() {
        let tmp = tempfile::tempdir().unwrap();
        let bin = tmp.path().join("fake.cmd");
        let log = tmp.path().join("cancel.txt");
        fs::write(&bin, format!("@echo off\r\nif \"%2\"==\"status\" echo {}\r\nif \"%2\"==\"cancel\" echo %* >cancel.txt\r\nexit /b 0\r\n",snapshot())).unwrap();
        for marker in ["Orch attempt: other", "Orch attempt: sample"] {
            assert!(!log.exists());
            GemLatchExecutor::best_effort_cancel(
                &bin,
                tmp.path(),
                4321,
                marker,
                Duration::from_secs(3),
            )
            .await;
        }
        assert_eq!(
            fs::read_to_string(log).unwrap().trim(),
            "task cancel --port 4321 task_123"
        );
    }
}

use std::{
    fs,
    io::{self, Write},
    path::{Path, PathBuf},
    process::ExitCode,
    sync::Mutex,
    time::{Duration, Instant},
};

use clap::{Args, Parser, Subcommand};
use serde::de::DeserializeOwned;
use serde_json::{json, Value};
use uuid::Uuid;

use crate::{
    config::Config,
    domain::{
        failure_taxonomy::sanitize_reason_summary, AutoMerge, CliExitCode, GraphSpec, TaskBrief,
    },
    mcp::{jsonrpc_error, serve_io_with},
    promote,
    receipt::{self, CollectError, CollectedReceipt},
    runtime::{self, RuntimeClient, RuntimeError},
    store::{Store, StoreError},
    submission,
};

#[derive(Debug, Parser)]
#[command(name = "orch", version = env!("ORCH_BUILD"), about = "OrchRuntime CLI and MCP server")]
pub struct Cli {
    #[command(subcommand)]
    pub command: Commands,
}

#[derive(Debug, Subcommand)]
pub enum Commands {
    /// Probe the configured local reviewer without submitting any task.
    CheckReviewer {
        #[arg(long)]
        config: PathBuf,
        /// Override only the loopback port for shells outside the resident launcher.
        #[arg(long)]
        port: Option<u16>,
    },
    /// Validate configuration offline. The ledger is only opened with --check-ledger.
    CheckConfig {
        #[arg(long)]
        config: PathBuf,
        /// Require an exact match with the existing ledger owner, read-only.
        #[arg(long)]
        check_ledger: bool,
    },
    /// Observe two heartbeats, scheduler identity, version and breaker state, read-only.
    CheckRuntime {
        #[arg(long)]
        config: PathBuf,
    },
    /// Request a clean resident shutdown. Refuses active work.
    StopIfIdle {
        #[arg(long)]
        config: PathBuf,
    },
    /// Connect MCP stdio to the background scheduler.
    Serve {
        #[arg(long)]
        config: PathBuf,
        #[arg(long, default_value_t = true)]
        stdio: bool,
    },
    /// Enqueue a task or DAG, print its ID, then wait and collect the receipt.
    Run(RunArgs),
    /// Wait for a task or DAG to settle and optionally collect its receipt.
    Wait {
        id: String,
        #[arg(long)]
        config: PathBuf,
        #[arg(long)]
        timeout: Option<u64>,
        #[arg(long)]
        collect: bool,
    },
    /// Read a single task snapshot in read-only mode.
    Status {
        id: String,
        #[arg(long)]
        config: PathBuf,
        #[arg(long)]
        json: bool,
    },
    /// Run the scheduler in the foreground without the MCP stdio server.
    Scheduler {
        #[arg(long)]
        config: PathBuf,
        /// Keep the scheduler resident until Ctrl+C instead of idling out after five seconds.
        #[arg(long)]
        resident: bool,
    },
    /// Run preflight checks before promoting a repository's primary branch.
    Promote {
        repo_id: String,
        #[arg(long)]
        config: PathBuf,
        #[arg(long)]
        request_id: String,
        #[arg(long)]
        json: bool,
    },
    /// Reconcile interrupted finalizations and verified cleanup records while stopped.
    #[command(name = "maint", visible_alias = "maintenance")]
    Maintenance {
        #[arg(long)]
        config: PathBuf,
        /// Retry only this finalized task's pending cleanup. Never run global recovery.
        #[arg(long)]
        cleanup_task: Option<String>,
    },
}

#[derive(Debug, Args)]
pub struct RunArgs {
    #[arg(long)]
    config: PathBuf,
    #[arg(
        long,
        conflicts_with = "graph_file",
        required_unless_present = "graph_file"
    )]
    brief_file: Option<PathBuf>,
    #[arg(long)]
    graph_file: Option<PathBuf>,
    #[arg(long)]
    request_id: String,
    #[arg(long)]
    auto_merge_low_risk: bool,
    #[arg(long, conflicts_with = "graph_file")]
    repo_path: Option<PathBuf>,
}

fn extract_cli_config_and_mutating_flag() -> (Option<PathBuf>, bool) {
    let mut args = std::env::args_os().skip(1);
    let mut config_path: Option<PathBuf> = None;
    let mut subcommand: Option<String> = None;
    let mut has_submission_flag = false;
    while let Some(arg) = args.next() {
        let text = arg.to_string_lossy();
        if subcommand.is_none() && !text.starts_with('-') {
            subcommand = Some(text.into_owned());
            continue;
        }
        if text == "--config" {
            if let Some(val) = args.next() {
                config_path = Some(PathBuf::from(val));
            }
        } else if let Some(rest) = text.strip_prefix("--config=") {
            config_path = Some(PathBuf::from(rest));
        } else if text == "--brief-file"
            || text.starts_with("--brief-file=")
            || text == "--graph-file"
            || text.starts_with("--graph-file=")
            || text == "--request-id"
            || text.starts_with("--request-id=")
        {
            has_submission_flag = true;
        }
    }
    let mutating = has_submission_flag
        || matches!(subcommand.as_deref(), Some("run" | "promote" | "serve"))
        || std::env::var_os(crate::diagnostics::ERROR_LOG_ENV).is_some_and(|v| !v.is_empty());
    (config_path, mutating)
}

pub async fn run_cli() -> ExitCode {
    let cli = match Cli::try_parse() {
        Ok(cli) => cli,
        Err(err) => {
            if err.use_stderr() {
                let (cfg_path, mutating) = extract_cli_config_and_mutating_flag();
                if mutating {
                    crate::diagnostics::record_cli_error(
                        cfg_path.as_deref(),
                        "cli_args",
                        "invalid_cli_args",
                        &err.to_string(),
                    );
                }
                let _ = err.print();
                return ExitCode::from(2);
            }
            let _ = err.print();
            return ExitCode::SUCCESS;
        }
    };
    match cli.command {
        Commands::CheckRuntime { config } => runtime_probe(&config, false).await,
        Commands::StopIfIdle { config } => runtime_probe(&config, true).await,
        Commands::CheckReviewer { config, port } => {
            let Ok(cfg) = Config::load(&config) else {
                println!("{}", json!({"available":false,"reason":"invalid_config"}));
                return ExitCode::from(22);
            };
            let status = crate::executors::RealHealthChecker::new(cfg)
                .check_hydrogen_at(port)
                .await;
            println!(
                "{}",
                json!({"available":status.available,"probe":"local_gateway","upstream_verified":false,"reason":status.last_failure_class,"detail":status.detail})
            );
            if status.available {
                ExitCode::SUCCESS
            } else {
                ExitCode::from(10)
            }
        }
        Commands::CheckConfig {
            config,
            check_ledger,
        } => match crate::config::ConfigurationOwner::load(&config) {
            Ok((cfg, owner)) => {
                let mut summary = json!({"valid":true, "schema_version":cfg.schema_version,
                    "build": env!("ORCH_BUILD"), "second_review":cfg.runtime.second_review,
                    "registered_repositories": cfg.repos.len()});
                if check_ledger {
                    match Store::open_readonly(&cfg.runtime.db_path).and_then(|store| {
                        store.require_configuration(&owner)?;
                        store.runtime_failures()
                    }) {
                        Ok(failures) => {
                            let panics =
                                crate::diagnostics::read_panic_summary(&cfg.runtime.db_path, 5);
                            let errors = crate::diagnostics::read_error_summary(
                                &cfg.runtime.db_path,
                                cfg.workers.hydrogen.gemlatch_bin.as_deref(),
                                5,
                            );
                            summary["ledger_match"] = json!(true);
                            summary["runtime_failures"] = json!(failures);
                            summary["panic_count"] = json!(panics.count);
                            summary["error_log_count"] = json!(errors.count);
                            if !panics.recent.is_empty() {
                                summary["recent_panics"] = json!(panics.recent);
                            }
                            if !errors.recent.is_empty() {
                                summary["recent_errors"] = json!(errors.recent);
                            }
                        }
                        Err(_) => {
                            summary["ledger_match"] = json!(false);
                            println!("{summary}");
                            return ExitCode::from(10);
                        }
                    }
                }
                println!("{summary}");
                ExitCode::SUCCESS
            }
            // A TOML parser error can contain source lines from private configuration.
            Err(_) => stderr_error(
                "invalid_config",
                "Cannot load configuration. Check the file path, TOML syntax and runtime settings.",
            ),
        },
        Commands::Serve { config, stdio: _ } => run_serve(&config).await,
        Commands::Run(args) => run_submission(args).await,
        Commands::Wait {
            id,
            config,
            timeout,
            collect,
        } => run_wait(&id, &config, timeout, collect).await,
        Commands::Status { id, config, json } => run_status(id, config, json),
        Commands::Promote {
            repo_id,
            config,
            request_id,
            json,
        } => run_promote(repo_id, config, request_id, json).await,
        Commands::Scheduler { config, resident } => {
            let filter = tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info"));
            let _ = tracing_subscriber::fmt()
                .with_writer(io::stderr)
                .with_env_filter(filter)
                .try_init();
            match runtime::run_scheduler(&config, resident).await {
                Ok(()) => ExitCode::SUCCESS,
                Err(err) => stderr_error(err.code(), err),
            }
        }
        Commands::Maintenance {
            config,
            cleanup_task: Some(id),
        } => match runtime::retry_task_cleanup(&config, &id).await {
            Ok(state) => {
                println!("{}", json!({"cleanup_state": state.as_str()}));
                if state == crate::domain::CleanupState::Removed {
                    ExitCode::SUCCESS
                } else {
                    ExitCode::from(10)
                }
            }
            Err(err) => stderr_error(err.code(), err),
        },
        Commands::Maintenance {
            config,
            cleanup_task: None,
        } => match runtime::run_maintenance(&config).await {
            Ok((recovery, reconciliation)) => {
                println!(
                    "{}",
                    json!({
                        "status": "ok",
                        "recovery": {
                            "timed_out_tasks": recovery.timed_out_tasks,
                            "interrupted_tasks": recovery.interrupted_tasks,
                            "interrupted_attempts": recovery.interrupted_attempts,
                            "retained_queued_tasks": recovery.retained_queued_tasks
                        },
                        "reconciliation": {
                            "reconciled_merged": reconciliation.reconciled_merged,
                            "reconciled_reverted": reconciliation.reconciled_reverted,
                            "needs_manual_review": reconciliation.needs_manual_review
                        }
                    })
                );
                ExitCode::SUCCESS
            }
            Err(err) => stderr_error(err.code(), err),
        },
    }
}

async fn runtime_probe(path: &Path, stop: bool) -> ExitCode {
    match crate::online::observe(path, stop).await {
        Ok(value) => {
            println!("{value}");
            if value["online"] == true || value["stopped"] == true {
                ExitCode::SUCCESS
            } else {
                ExitCode::from(10)
            }
        }
        Err(e) => {
            let reason = match &e {
                StoreError::InvalidQuery(s) if s == "busy" => "busy",
                StoreError::InvalidQuery(_) => "invalid_config",
                StoreError::ConfigurationMismatch(_) => "configuration_mismatch",
                StoreError::SchedulerOffline => "scheduler_offline",
                _ => "ledger_unavailable",
            };
            println!(
                "{}",
                json!({"online":false,"reason":reason,"upstream_verified":false})
            );
            ExitCode::from(10)
        }
    }
}

async fn run_serve(config: &Path) -> ExitCode {
    let client = match RuntimeClient::open(config, false) {
        Ok(client) => client,
        Err(err) => return logged_stderr_error(config, "serve_connect", err.code(), err),
    };
    if let Err(err) = client.ensure_online().await {
        return logged_stderr_error(config, "serve_connect", err.code(), err);
    }
    let client = std::sync::Arc::new(client);
    let shutdown = tokio_util::sync::CancellationToken::new();
    let serve_shutdown = shutdown.clone();
    let serve = serve_io_with(
        move |req| {
            let client = std::sync::Arc::clone(&client);
            async move {
                match client.call_mcp(&req).await {
                    Ok(resp) => resp,
                    Err(err) => {
                        eprintln!("{err}");
                        req.get("id")
                            .map(|id| jsonrpc_error(id.clone(), -32603, err.code()))
                    }
                }
            }
        },
        tokio::io::stdin(),
        tokio::io::stdout(),
        serve_shutdown,
    );
    tokio::pin!(serve);
    let result = tokio::select! {
        res = &mut serve => res,
        signal = tokio::signal::ctrl_c() => {
            match signal {
                Ok(()) => { shutdown.cancel(); (&mut serve).await }
                Err(err) => Err(std::io::Error::other(err)),
            }
        }
    };
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => stderr_error("runtime_unavailable", err),
    }
}

enum Submission {
    Task(TaskBrief),
    Graph(GraphSpec),
}

fn read_json<T: DeserializeOwned>(path: &Path) -> Result<T, String> {
    let bytes = fs::read(path).map_err(|err| format!("{}: {err}", path.display()))?;
    serde_json::from_slice(&bytes).map_err(|err| format!("{}: {err}", path.display()))
}

fn read_submission(args: &RunArgs, request: Uuid) -> Result<Submission, String> {
    let request = request.to_string();
    if let Some(file) = &args.graph_file {
        let mut graph: GraphSpec = read_json(file)?;
        submission::normalize_request_id(&request, graph.request_id.as_deref())
            .map_err(|err| err.to_string())?;
        if args.auto_merge_low_risk {
            graph.auto_merge = Some(AutoMerge::LowRisk);
        }
        Ok(Submission::Graph(graph))
    } else {
        let mut brief: TaskBrief = read_json(args.brief_file.as_deref().expect("clap checked"))?;
        submission::normalize_request_id(&request, brief.request_id.as_deref())
            .map_err(|err| err.to_string())?;
        if let Some(path) = &args.repo_path {
            if brief.repo_path.as_ref().is_some_and(|other| path != other) {
                return Err("manifest repo_path must match --repo-path".to_owned());
            }
            brief.repo_path = Some(path.clone());
        }
        if args.auto_merge_low_risk {
            brief.auto_merge = Some(AutoMerge::LowRisk);
        }
        Ok(Submission::Task(brief))
    }
}

async fn run_submission(args: RunArgs) -> ExitCode {
    let request = match Uuid::parse_str(&args.request_id) {
        Ok(uuid) => uuid,
        Err(err) => {
            return logged_stderr_error(&args.config, "pre_enqueue", "invalid_request_id", err)
        }
    };
    let submission = match read_submission(&args, request) {
        Ok(submission) => submission,
        Err(err) => {
            return logged_stderr_error(&args.config, "pre_enqueue", "validation_error", err)
        }
    };
    let client = match RuntimeClient::open(&args.config, false) {
        Ok(client) => client,
        Err(err) => return logged_stderr_error(&args.config, "pre_enqueue", err.code(), err),
    };
    let request_id = request.to_string();
    let (id, id_field) = loop {
        if let Err(err) = client.ensure_online().await {
            return logged_stderr_error(&args.config, "pre_enqueue", err.code(), err);
        }
        let enqueued = match &submission {
            Submission::Task(brief) => {
                submission::enqueue_task(&client.store, &client.config, &request_id, brief)
                    .await
                    .map(|outcome| (outcome.receipt.id, "task_id"))
            }
            Submission::Graph(graph) => {
                submission::enqueue_graph(&client.store, &client.config, &request_id, graph)
                    .map(|outcome| (outcome.graph_id, "graph_id"))
            }
        };
        match enqueued {
            Ok(queued) => break queued,
            Err(StoreError::SchedulerOffline) => continue,
            Err(err @ StoreError::ConfigurationMismatch(_)) => {
                let err = RuntimeError::from(err);
                return logged_stderr_error(&args.config, "pre_enqueue", err.code(), err);
            }
            Err(err @ StoreError::UnknownRepo(_)) => {
                return logged_stderr_error(&args.config, "pre_enqueue", "unknown_repo", err)
            }
            Err(err @ StoreError::IdempotencyConflict { .. }) => {
                return logged_stderr_error(
                    &args.config,
                    "pre_enqueue",
                    "idempotency_conflict",
                    err,
                )
            }
            Err(err @ (StoreError::Validation(_) | StoreError::InvalidRepository(_))) => {
                return logged_stderr_error(&args.config, "pre_enqueue", "validation_error", err)
            }
            Err(err) => {
                return logged_stderr_error(&args.config, "pre_enqueue", "enqueue_failed", err)
            }
        }
    };
    if let Err(err) = write_line(&format!(
        r#"{{"{id_field}":{},"status":"queued"}}"#,
        json!(id)
    )) {
        return stderr_error("stdout_unavailable", err);
    }
    match wait_for(&client.store, &client.config, &id, None, Some(&client)).await {
        Ok((exit, json)) => write_result(exit, &json),
        Err(err) => {
            eprintln!("{}", err.json);
            ExitCode::from(err.exit.code())
        }
    }
}

async fn run_wait(id: &str, config_path: &Path, timeout_s: Option<u64>, collect: bool) -> ExitCode {
    let result = async {
        if collect {
            let client = RuntimeClient::open(config_path, true).map_err(WaitError::runtime)?;
            return wait_for(&client.store, &client.config, id, timeout_s, Some(&client)).await;
        }
        let cfg = Config::load(config_path).map_err(WaitError::unavailable)?;
        if !cfg.runtime.db_path.exists() {
            return Err(WaitError::unavailable("database file does not exist"));
        }
        let store = Store::open_readonly(&cfg.runtime.db_path).map_err(WaitError::unavailable)?;
        wait_for(&Mutex::new(store), &cfg, id, timeout_s, None).await
    }
    .await;
    match result {
        Ok((exit, json)) => write_result(exit, &json),
        Err(err) => write_result(err.exit, &err.json.to_string()),
    }
}

struct WaitError {
    exit: CliExitCode,
    json: Value,
}

impl WaitError {
    fn runtime(err: RuntimeError) -> Self {
        Self {
            exit: CliExitCode::RuntimeUnavailable,
            json: json!({"error": err.code(), "detail": err.to_string()}),
        }
    }

    fn unavailable(err: impl ToString) -> Self {
        Self {
            exit: CliExitCode::RuntimeUnavailable,
            json: json!({"error": "runtime_unavailable", "detail": err.to_string()}),
        }
    }

    fn for_id(exit: CliExitCode, error: &str, id: &str) -> Self {
        Self {
            exit,
            json: json!({"error": error, "id": id}),
        }
    }
}

async fn wait_for(
    store: &Mutex<Store>,
    cfg: &Config,
    id: &str,
    timeout_s: Option<u64>,
    client: Option<&RuntimeClient>,
) -> Result<(CliExitCode, String), WaitError> {
    let started = Instant::now();
    let mut next_probe = started;
    let interval = Duration::from_millis(cfg.runtime.wait_interval_ms.max(25));
    loop {
        let observed = if let Some(client) = client {
            if client
                .configuration_is_current()
                .map_err(WaitError::runtime)?
            {
                receipt::collect(store, id, None, true).await
            } else {
                Err(CollectError::NotReady)
            }
        } else {
            observe(store, id)
        };
        match observed {
            Ok(receipt) => {
                let exit = CliExitCode::for_execution_state(receipt.execution_state)
                    .expect("terminal receipt");
                return Ok((exit, receipt.json));
            }
            Err(CollectError::NotReady) => {}
            Err(CollectError::NotFound) => {
                return Err(WaitError::for_id(CliExitCode::NotFound, "not_found", id))
            }
            Err(err) => return Err(WaitError::unavailable(err)),
        }
        if client.is_none() {
            let heartbeat = store
                .lock()
                .expect("store lock")
                .get_heartbeat()
                .map_err(WaitError::unavailable)?;
            if heartbeat.is_some_and(|hb| hb.status == "stopped" || hb.is_stale()) {
                return Err(WaitError::for_id(
                    CliExitCode::RuntimeUnavailable,
                    "runtime_unavailable",
                    id,
                ));
            }
        }
        let remaining =
            timeout_s.map(|seconds| Duration::from_secs(seconds).saturating_sub(started.elapsed()));
        let timed_out = || WaitError::for_id(CliExitCode::WaitTimeout, "wait_timeout", id);
        if remaining.is_some_and(|duration| duration.is_zero()) {
            return Err(timed_out());
        }
        if let Some(client) = client.filter(|_| Instant::now() >= next_probe) {
            let online = client.ensure_online();
            match remaining {
                Some(budget) => tokio::time::timeout(budget, online)
                    .await
                    .map_err(|_| timed_out())?,
                None => online.await,
            }
            .map_err(WaitError::runtime)?;
            next_probe = Instant::now() + Duration::from_secs(1);
            continue;
        }
        tokio::time::sleep(remaining.map_or(interval, |duration| interval.min(duration))).await;
    }
}

fn observe(store: &Mutex<Store>, id: &str) -> Result<CollectedReceipt, CollectError> {
    let store = store.lock().expect("store lock");
    let (execution_state, finalize_state, reason_code, event_seq) = match store.get_task_record(id)
    {
        Ok(task) => {
            if !task.execution_state.is_terminal() || receipt::auto_merge_pending(&store, &task)? {
                return Err(CollectError::NotReady);
            }
            let task = store.get_task(id)?;
            (
                task.execution_state,
                task.finalize_state,
                task.reason_code,
                task.last_event_seq,
            )
        }
        Err(StoreError::NotFound { .. }) => match store.get_graph_record(id) {
            Ok(graph) => (
                graph.execution_state,
                graph.finalize_state,
                graph.reason_code,
                graph.last_event_seq,
            ),
            Err(StoreError::NotFound { .. }) => return Err(CollectError::NotFound),
            Err(err) => return Err(err.into()),
        },
        Err(err) => return Err(err.into()),
    };
    if !execution_state.is_terminal() {
        return Err(CollectError::NotReady);
    }
    Ok(CollectedReceipt {
        execution_state,
        json: json!({
            "id": id, "execution_state": execution_state, "finalize_state": finalize_state,
            "reason_code": reason_code, "event_seq": event_seq,
        })
        .to_string(),
    })
}

fn write_line(json: &str) -> io::Result<()> {
    let mut out = io::stdout().lock();
    writeln!(out, "{json}")?;
    out.flush()
}

fn write_result(exit: CliExitCode, json: &str) -> ExitCode {
    match write_line(json) {
        Ok(()) => ExitCode::from(exit.code()),
        Err(err) => stderr_error("stdout_unavailable", err),
    }
}

async fn run_promote(
    repo_id: String,
    config_path: PathBuf,
    request_id: String,
    as_json: bool,
) -> ExitCode {
    let uuid = match promote::parse_request_id(&request_id) {
        Ok(uuid) => uuid,
        Err(err) => return logged_stderr_error(&config_path, "promote", err.code(), err),
    };
    match promote::promote(&config_path, &repo_id, uuid).await {
        Ok(outcome) => {
            let line = if as_json {
                serde_json::to_string(&outcome).expect("serialize promote outcome")
            } else {
                let mut text = format!(
                    "{} reason={} promoted={} primary={} target={} checked_out={}",
                    outcome.repo_id,
                    outcome.reason,
                    outcome.promoted,
                    outcome.primary_oid,
                    outcome.target_oid,
                    outcome.primary_checked_out
                );
                if !outcome.checks.is_empty() {
                    let summary = outcome
                        .checks
                        .iter()
                        .map(|(k, v)| format!("{k}:{v}"))
                        .collect::<Vec<_>>()
                        .join(",");
                    text.push_str(&format!(" checks={summary}"));
                }
                if let Some(cmd) = &outcome.manual_command {
                    text.push_str(&format!(" manual_command={cmd:?}"));
                }
                text
            };
            let exit = if matches!(outcome.reason, "already_up_to_date" | "promoted") {
                CliExitCode::Ready
            } else {
                CliExitCode::Failed
            };
            write_result(exit, &line)
        }
        Err(err) => logged_stderr_error(&config_path, "promote", err.code(), err),
    }
}

fn logged_stderr_error(
    config_path: &Path,
    stage: &str,
    code: &str,
    err: impl ToString,
) -> ExitCode {
    let msg = err.to_string();
    crate::diagnostics::record_cli_error(Some(config_path), stage, code, &msg);
    stderr_error(code, msg)
}

fn stderr_error(code: &str, err: impl ToString) -> ExitCode {
    eprintln!("{}", json!({"error": code, "detail": err.to_string()}));
    ExitCode::from(CliExitCode::RuntimeUnavailable.code())
}

fn run_status(id: String, config_path: PathBuf, as_json: bool) -> ExitCode {
    let cfg = match Config::load(&config_path) {
        Ok(c) => c,
        Err(err) => {
            if as_json {
                println!(
                    "{}",
                    json!({"error": "runtime_unavailable", "detail": err.to_string()})
                );
            } else {
                eprintln!("runtime unavailable: {err}");
            }
            return ExitCode::from(CliExitCode::RuntimeUnavailable.code());
        }
    };

    if !cfg.runtime.db_path.exists() {
        if as_json {
            println!(
                "{}",
                json!({"error": "runtime_unavailable", "detail": "database file does not exist"})
            );
        } else {
            eprintln!("runtime unavailable: database file does not exist");
        }
        return ExitCode::from(CliExitCode::RuntimeUnavailable.code());
    }

    let store = match Store::open_readonly(&cfg.runtime.db_path) {
        Ok(s) => s,
        Err(err) => {
            if as_json {
                println!(
                    "{}",
                    json!({"error": "runtime_unavailable", "detail": err.to_string()})
                );
            } else {
                eprintln!("runtime unavailable: {err}");
            }
            return ExitCode::from(CliExitCode::RuntimeUnavailable.code());
        }
    };

    match status_output(&store, &id, as_json) {
        Ok(output) => {
            println!("{output}");
            ExitCode::SUCCESS
        }
        Err(StoreError::NotFound { .. }) => {
            if as_json {
                println!("{}", json!({"error": "not_found", "id": id}));
            } else {
                eprintln!("task not found: {id}");
            }
            ExitCode::from(CliExitCode::NotFound.code())
        }
        Err(err) => {
            if as_json {
                println!(
                    "{}",
                    json!({"error": "runtime_unavailable", "detail": err.to_string()})
                );
            } else {
                eprintln!("runtime unavailable: {err}");
            }
            ExitCode::from(CliExitCode::RuntimeUnavailable.code())
        }
    }
}

pub(crate) fn status_output(store: &Store, id: &str, as_json: bool) -> Result<String, StoreError> {
    store.with_read_snapshot(|store| {
        let (status, text, summary) = match store.get_task(id) {
            Ok(task) => (
                as_json.then(|| {
                    json!({
                        "id": task.id,
                        "repo_id": task.repo_id,
                        "execution_state": task.execution_state,
                        "finalize_state": task.finalize_state,
                        "cleanup_state": task.cleanup_state,
                        "reason_code": task.reason_code,
                        "quality_repairs": task.quality_repairs,
                        "event_seq": task.last_event_seq
                    })
                }),
                format!(
                    "{} state={} finalize={} reason={} repairs={}",
                    task.id,
                    task.execution_state.as_str(),
                    task.finalize_state.as_str(),
                    task.reason_code,
                    task.quality_repairs
                ),
                store.get_task_reason_summary(id)?,
            ),
            Err(StoreError::NotFound { .. }) => {
                let graph = store.get_graph_record(id)?;
                (
                    as_json.then(|| {
                        json!({
                            "id": graph.id,
                            "repo_id": graph.repo_id,
                            "execution_state": graph.execution_state,
                            "finalize_state": graph.finalize_state,
                            "reason_code": graph.reason_code,
                            "result_node_ids": graph.result_node_ids,
                            "event_seq": graph.last_event_seq
                        })
                    }),
                    format!(
                        "{} state={} finalize={} reason={}",
                        graph.id,
                        graph.execution_state.as_str(),
                        graph.finalize_state.as_str(),
                        graph.reason_code
                    ),
                    store.get_graph_reason_summary(id)?,
                )
            }
            Err(err) => return Err(err),
        };
        let summary = summary
            .as_deref()
            .filter(|s| !s.is_empty())
            .map(sanitize_reason_summary);
        Ok(if let Some(mut status) = status {
            if let Some(summary) = summary {
                status["reason_summary"] = json!(summary);
            }
            status.to_string()
        } else if let Some(summary) = summary {
            format!("{text} reason_summary={summary}")
        } else {
            text
        })
    })
}

#[cfg(test)]
mod tests {
    use clap::{CommandFactory, Parser};

    use super::{Cli, Commands};

    #[test]
    fn scheduler_command_is_public_and_resident_is_opt_in() {
        let help = Cli::command().render_help().to_string();
        assert!(help.lines().any(|line| line
            .split_whitespace()
            .collect::<Vec<_>>()
            .join(" ")
            .starts_with("scheduler Run the scheduler in the foreground")));

        let default = Cli::try_parse_from(["orch", "scheduler", "--config", "orch.toml"])
            .expect("scheduler command without resident flag");
        assert!(matches!(
            default.command,
            Commands::Scheduler {
                resident: false,
                ..
            }
        ));

        let resident =
            Cli::try_parse_from(["orch", "scheduler", "--config", "orch.toml", "--resident"])
                .expect("scheduler command with resident flag");
        assert!(matches!(
            resident.command,
            Commands::Scheduler { resident: true, .. }
        ));
    }
}

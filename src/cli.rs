use std::{
    path::PathBuf,
    process::ExitCode,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use chrono::Utc;
use clap::{Parser, Subcommand};
use serde_json::json;
use tokio_util::sync::CancellationToken;

use crate::{
    acceptance::RealAcceptanceRunner,
    config::Config,
    domain::CliExitCode,
    executors::{RealHealthChecker, RealWorkerExecutor},
    git::{self, GitFinalizeHandler},
    mcp::McpServer,
    platform::SingleInstanceGuard,
    scheduler::{AcceptanceRunner, Scheduler},
    store::{Store, StoreError},
};

#[derive(Debug, Parser)]
#[command(name = "orch", about = "OrchRuntime CLI and MCP server")]
pub struct Cli {
    #[command(subcommand)]
    pub command: Commands,
}

#[derive(Debug, Subcommand)]
pub enum Commands {
    /// Start the background scheduler and MCP stdio JSON-RPC 2.0 server.
    Serve {
        #[arg(long)]
        config: PathBuf,
        #[arg(long, default_value_t = true)]
        stdio: bool,
    },
    /// Wait read-only for a task to reach a terminal execution state.
    Wait {
        id: String,
        #[arg(long)]
        config: PathBuf,
        #[arg(long)]
        timeout: Option<u64>,
    },
    /// Read a single task snapshot in read-only mode.
    Status {
        id: String,
        #[arg(long)]
        config: PathBuf,
        #[arg(long)]
        json: bool,
    },
}

pub async fn run_cli() -> ExitCode {
    let cli = Cli::parse();
    match cli.command {
        Commands::Serve { config, stdio: _ } => run_serve(config).await,
        Commands::Wait {
            id,
            config,
            timeout,
        } => run_wait(id, config, timeout).await,
        Commands::Status { id, config, json } => run_status(id, config, json),
    }
}

async fn run_serve(config_path: PathBuf) -> ExitCode {
    let filter = tracing_subscriber::EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info"));
    let _ = tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .with_env_filter(filter)
        .try_init();

    let cfg = match Config::load(&config_path) {
        Ok(c) => c,
        Err(err) => {
            tracing::error!(error = %err, "failed to load config");
            return ExitCode::from(CliExitCode::RuntimeUnavailable.code());
        }
    };

    let _instance_guard = match SingleInstanceGuard::acquire(&cfg.runtime.db_path) {
        Ok(guard) => guard,
        Err(err) => {
            tracing::error!(error = %err, "failed to acquire single-instance lock");
            return ExitCode::from(CliExitCode::RuntimeUnavailable.code());
        }
    };

    let mut store = match Store::open(&cfg.runtime.db_path) {
        Ok(s) => s,
        Err(err) => {
            tracing::error!(error = %err, "failed to open store");
            return ExitCode::from(CliExitCode::RuntimeUnavailable.code());
        }
    };

    if let Err(err) = store.sync_repos(&cfg) {
        tracing::error!(error = %err, "failed to sync repos");
        return ExitCode::from(CliExitCode::RuntimeUnavailable.code());
    }

    if let Err(err) = store.recover_on_startup(Utc::now()) {
        tracing::error!(error = %err, "failed startup store recovery");
        return ExitCode::from(CliExitCode::RuntimeUnavailable.code());
    }

    if let Err(err) = git::reconcile_finalizations(&mut store, &cfg).await {
        tracing::error!(error = %err, "failed startup finalization reconciliation");
        return ExitCode::from(CliExitCode::RuntimeUnavailable.code());
    }

    let store_arc = Arc::new(Mutex::new(store));
    let worker_executor = Arc::new(RealWorkerExecutor::new(Arc::clone(&store_arc), cfg.clone()));
    let acceptance_runner = Arc::new(RealAcceptanceRunner::new(
        Arc::clone(&store_arc),
        cfg.clone(),
    ));
    let finalize_handler = Arc::new(GitFinalizeHandler::new(
        Arc::clone(&store_arc),
        cfg.clone(),
        Arc::clone(&acceptance_runner) as Arc<dyn AcceptanceRunner>,
    ));
    let health_checker = Arc::new(RealHealthChecker::with_store(
        cfg.clone(),
        Arc::clone(&store_arc),
    ));

    let scheduler = Arc::new(
        Scheduler::new(
            store_arc,
            cfg,
            worker_executor,
            acceptance_runner,
            finalize_handler,
            health_checker,
        )
        .with_git_management(true),
    );

    let shutdown = CancellationToken::new();
    let sched_clone = Arc::clone(&scheduler);
    let sched_shutdown = shutdown.clone();
    let sched_handle = tokio::spawn(async move {
        let _ = sched_clone.run(sched_shutdown).await;
    });

    let mcp = McpServer::new(Arc::clone(&scheduler));
    let serve_result = tokio::select! {
        res = mcp.serve_stdio() => res,
        _ = tokio::signal::ctrl_c() => Ok(()),
    };

    shutdown.cancel();
    let _ = sched_handle.await;

    match serve_result {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            tracing::error!(error = %err, "mcp stdio server exited with error");
            ExitCode::from(CliExitCode::RuntimeUnavailable.code())
        }
    }
}

async fn run_wait(id: String, config_path: PathBuf, timeout_s: Option<u64>) -> ExitCode {
    let cfg = match Config::load(&config_path) {
        Ok(c) => c,
        Err(err) => {
            println!(
                "{}",
                json!({"error": "runtime_unavailable", "detail": err.to_string()})
            );
            return ExitCode::from(CliExitCode::RuntimeUnavailable.code());
        }
    };

    if !cfg.runtime.db_path.exists() {
        println!(
            "{}",
            json!({"error": "runtime_unavailable", "detail": "database file does not exist"})
        );
        return ExitCode::from(CliExitCode::RuntimeUnavailable.code());
    }

    let store = match Store::open_readonly(&cfg.runtime.db_path) {
        Ok(s) => s,
        Err(err) => {
            println!(
                "{}",
                json!({"error": "runtime_unavailable", "detail": err.to_string()})
            );
            return ExitCode::from(CliExitCode::RuntimeUnavailable.code());
        }
    };

    let started = Instant::now();
    let interval = Duration::from_millis(cfg.runtime.wait_interval_ms.max(25));

    loop {
        match store.get_task(&id) {
            Ok(snap) => {
                if let Some(exit) = CliExitCode::for_execution_state(snap.execution_state) {
                    println!(
                        "{}",
                        json!({
                            "id": snap.id,
                            "execution_state": snap.execution_state,
                            "finalize_state": snap.finalize_state,
                            "reason_code": snap.reason_code,
                            "event_seq": snap.last_event_seq
                        })
                    );
                    return ExitCode::from(exit.code());
                }
            }
            Err(StoreError::NotFound { .. }) => match store.get_graph_record(&id) {
                Ok(graph) => {
                    if let Some(exit) = CliExitCode::for_execution_state(graph.execution_state) {
                        println!(
                            "{}",
                            json!({
                                "id": graph.id,
                                "execution_state": graph.execution_state,
                                "finalize_state": graph.finalize_state,
                                "reason_code": graph.reason_code,
                                "event_seq": graph.last_event_seq
                            })
                        );
                        return ExitCode::from(exit.code());
                    }
                }
                Err(StoreError::NotFound { .. }) => {
                    println!("{}", json!({"error": "not_found", "id": id}));
                    return ExitCode::from(CliExitCode::NotFound.code());
                }
                Err(err) => {
                    println!(
                        "{}",
                        json!({"error": "runtime_unavailable", "detail": err.to_string()})
                    );
                    return ExitCode::from(CliExitCode::RuntimeUnavailable.code());
                }
            },
            Err(err) => {
                println!(
                    "{}",
                    json!({"error": "runtime_unavailable", "detail": err.to_string()})
                );
                return ExitCode::from(CliExitCode::RuntimeUnavailable.code());
            }
        }

        if let Ok(Some(hb)) = store.get_heartbeat() {
            let stale = (Utc::now() - hb.updated_at).num_seconds() > 30;
            if hb.status == "stopped" || stale {
                println!("{}", json!({"error": "runtime_unavailable", "id": id}));
                return ExitCode::from(CliExitCode::RuntimeUnavailable.code());
            }
        }

        if let Some(secs) = timeout_s {
            if started.elapsed() >= Duration::from_secs(secs) {
                println!("{}", json!({"error": "wait_timeout", "id": id}));
                return ExitCode::from(CliExitCode::WaitTimeout.code());
            }
        }

        tokio::time::sleep(interval).await;
    }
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

    match store.get_task(&id) {
        Ok(snap) => {
            if as_json {
                println!(
                    "{}",
                    json!({
                        "id": snap.id,
                        "repo_id": snap.repo_id,
                        "execution_state": snap.execution_state,
                        "finalize_state": snap.finalize_state,
                        "cleanup_state": snap.cleanup_state,
                        "reason_code": snap.reason_code,
                        "quality_repairs": snap.quality_repairs,
                        "event_seq": snap.last_event_seq
                    })
                );
            } else {
                println!(
                    "{} state={} finalize={} reason={} repairs={}",
                    snap.id,
                    snap.execution_state.as_str(),
                    snap.finalize_state.as_str(),
                    snap.reason_code,
                    snap.quality_repairs
                );
            }
            ExitCode::SUCCESS
        }
        Err(StoreError::NotFound { .. }) => match store.get_graph_record(&id) {
            Ok(graph) => {
                if as_json {
                    println!(
                        "{}",
                        json!({
                            "id": graph.id,
                            "repo_id": graph.repo_id,
                            "execution_state": graph.execution_state,
                            "finalize_state": graph.finalize_state,
                            "reason_code": graph.reason_code,
                            "result_node_ids": graph.result_node_ids,
                            "event_seq": graph.last_event_seq
                        })
                    );
                } else {
                    println!(
                        "{} state={} finalize={} reason={}",
                        graph.id,
                        graph.execution_state.as_str(),
                        graph.finalize_state.as_str(),
                        graph.reason_code
                    );
                }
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
        },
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

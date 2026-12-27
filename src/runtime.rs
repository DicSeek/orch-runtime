use std::{
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use chrono::Utc;
use serde_json::Value;
use thiserror::Error;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::{
    acceptance::RealAcceptanceRunner,
    config::{Config, ConfigError, ConfigurationOwner},
    executors::{RealHealthChecker, RealWorkerExecutor},
    git::{self, GitError, GitFinalizeHandler, ReconcileReport},
    mcp::{jsonrpc_error, McpServer},
    platform::{spawn_scheduler, PlatformError, SchedulerProcess, SingleInstanceGuard},
    scheduler::{AcceptanceRunner, Scheduler},
    store::{RecoveryReport, Store, StoreError},
    submission,
};

const START_TIMEOUT: Duration = Duration::from_secs(30);
const IDLE_TIMEOUT: Duration = Duration::from_secs(5);
const CONTROL_POLL: Duration = Duration::from_millis(25);

#[derive(Debug, Error)]
pub(crate) enum RuntimeError {
    #[error(transparent)]
    Config(#[from] ConfigError),
    #[error(transparent)]
    Io(#[from] std::io::Error),
    #[error(transparent)]
    Platform(#[from] PlatformError),
    #[error(transparent)]
    Store(#[from] StoreError),
    #[error(transparent)]
    Git(#[from] GitError),
    #[error("scheduler did not come online; see {}", .0.display())]
    Startup(PathBuf),
}

impl RuntimeError {
    pub fn code(&self) -> &'static str {
        match self {
            Self::Platform(PlatformError::UnsupportedHostJob) => "unsupported_host_job",
            Self::Store(StoreError::ConfigurationMismatch(_)) => "configuration_mismatch",
            _ => "runtime_unavailable",
        }
    }
}

pub(crate) struct RuntimeClient {
    pub config: Config,
    pub store: Mutex<Store>,
    config_path: PathBuf,
    owner: ConfigurationOwner,
}

impl RuntimeClient {
    pub fn open(config_path: &Path, require_existing_db: bool) -> Result<Self, RuntimeError> {
        let config_path = std::path::absolute(config_path)?;
        let (config, owner) = ConfigurationOwner::load(&config_path)?;
        if require_existing_db && !config.runtime.db_path.try_exists()? {
            return Err(std::io::Error::new(
                std::io::ErrorKind::NotFound,
                "database file does not exist",
            )
            .into());
        }
        let mut store = Store::open(&config.runtime.db_path)?;
        store.validate_configuration(&config, &owner)?;
        if !require_existing_db {
            crate::diagnostics::bind_panic_log(&config.runtime.db_path);
        }
        store.bind_client_configuration(owner.clone());
        Ok(Self {
            config,
            store: Mutex::new(store),
            config_path,
            owner,
        })
    }

    pub fn configuration_is_current(&self) -> Result<bool, RuntimeError> {
        Ok(self
            .store
            .lock()
            .expect("store lock")
            .validate_configuration(&self.config, &self.owner)?
            .unwrap_or(true))
    }

    pub async fn ensure_online(&self) -> Result<(), RuntimeError> {
        let start = Instant::now();
        let db_path = &self.config.runtime.db_path;
        let log = db_path.with_extension("scheduler.log");
        let previous_heartbeat = self
            .store
            .lock()
            .expect("store lock")
            .get_heartbeat()?
            .map(|hb| hb.updated_at);
        let mut child: Option<SchedulerProcess> = None;
        loop {
            match SingleInstanceGuard::acquire(db_path) {
                Ok(probe) => {
                    let needs_spawn = match &mut child {
                        None => true,
                        Some(child) => match child.try_wait()? {
                            None => false,
                            Some(true) => true, // another contender won the mutex
                            Some(false) => return Err(RuntimeError::Startup(log)),
                        },
                    };
                    if needs_spawn {
                        require_current_file(&self.config_path, &self.owner)?;
                        self.configuration_is_current()?;
                        drop(probe);
                        child = Some(spawn_scheduler(&self.config_path, &log)?);
                    }
                }
                Err(PlatformError::AlreadyRunning { .. }) => {
                    let store = self.store.lock().expect("store lock");
                    if store
                        .get_heartbeat()?
                        // Another frontend can briefly hold the mutex while
                        // probing. Require a new tick from the scheduler.
                        .is_some_and(|hb| {
                            hb.is_online() && Some(hb.updated_at) != previous_heartbeat
                        })
                    {
                        store.require_configuration(&self.owner)?;
                        return Ok(());
                    }
                }
                Err(err) => return Err(err.into()),
            }
            if start.elapsed() >= START_TIMEOUT {
                return Err(RuntimeError::Startup(log));
            }
            tokio::time::sleep(CONTROL_POLL).await;
        }
    }

    pub async fn call_mcp(&self, req: &Value) -> Result<Option<Value>, RuntimeError> {
        if req.get("id").is_none() {
            return Ok(None);
        }
        let id = Uuid::new_v4().to_string();
        loop {
            self.ensure_online().await?;
            let result = self
                .store
                .lock()
                .expect("store lock")
                .queue_mcp_request(&id, req);
            match result {
                Ok(()) => break,
                Err(StoreError::SchedulerOffline) => continue,
                Err(err) => return Err(err.into()),
            }
        }
        let cancel = crate::platform::REQUEST_CANCEL
            .try_with(Clone::clone)
            .unwrap_or_default();
        let mut last_probe = Instant::now();
        loop {
            if cancel.is_cancelled() {
                self.store
                    .lock()
                    .expect("store lock")
                    .cancel_mcp_request(&id)?;
            }

            if let Some(response) = self
                .store
                .lock()
                .expect("store lock")
                .take_mcp_response(&id)?
            {
                return Ok(response);
            }
            if last_probe.elapsed() >= Duration::from_secs(1) {
                self.ensure_online().await?;
                last_probe = Instant::now();
            }
            tokio::time::sleep(CONTROL_POLL).await;
        }
    }
}

fn require_current_file(path: &Path, owner: &ConfigurationOwner) -> Result<(), RuntimeError> {
    let (_, latest) = ConfigurationOwner::load(path)?;
    if latest != *owner {
        return Err(StoreError::ConfigurationMismatch(
            "configuration file changed since it was loaded; restart the client",
        )
        .into());
    }
    Ok(())
}

pub(crate) async fn run_scheduler(path: &Path, resident: bool) -> Result<(), RuntimeError> {
    let (config, owner) = ConfigurationOwner::load(path)?;
    let _owner = match SingleInstanceGuard::acquire(&config.runtime.db_path) {
        Ok(guard) => guard,
        Err(PlatformError::AlreadyRunning { .. }) => {
            let store = Store::open(&config.runtime.db_path)?;
            let matches = store.validate_configuration(&config, &owner)?;
            if matches != Some(true) && store.get_heartbeat()?.is_some_and(|hb| hb.is_online()) {
                store.require_configuration(&owner)?;
            }
            return Ok(());
        }
        Err(err) => return Err(err.into()),
    };
    let mut store = Store::open(&config.runtime.db_path)?;
    store.validate_configuration(&config, &owner)?;
    crate::diagnostics::bind_panic_log(&config.runtime.db_path);
    let identities = submission::registered_repo_identities(&config).await;
    require_current_file(path, &owner)?;
    store.sync_repos_with_identities(&config, &identities, Some(&owner))?;
    let _ = crate::online::OWNER.set(crate::online::SchedulerIdentity::current(resident)?);
    let recovery = store.recover_on_startup(Utc::now())?;
    let reconciliation = git::reconcile_finalizations(&mut store, &config).await?;
    tracing::info!(?recovery, ?reconciliation, "startup recovery completed");
    store.prune_mcp_responses()?;

    let store = Arc::new(Mutex::new(store));
    let worker = Arc::new(RealWorkerExecutor::new(Arc::clone(&store), config.clone()));
    let acceptance = Arc::new(RealAcceptanceRunner::new(
        Arc::clone(&store),
        config.clone(),
    ));
    let finalize = Arc::new(GitFinalizeHandler::new(
        Arc::clone(&store),
        config.clone(),
        Arc::clone(&acceptance) as Arc<dyn AcceptanceRunner>,
    ));
    let health = Arc::new(RealHealthChecker::with_store(
        config.clone(),
        Arc::clone(&store),
    ));
    let scheduler = Arc::new(
        Scheduler::new(store, config, worker, acceptance, finalize, health)
            .with_git_management(true),
    );
    let mcp = McpServer::new(Arc::clone(&scheduler));
    let shutdown = CancellationToken::new();
    let (scheduler_result, mcp_result) = tokio::join!(
        async {
            let result = run_scheduler_loop(&scheduler, &shutdown, resident).await;
            shutdown.cancel();
            result
        },
        async {
            let result = process_mcp_requests(&mcp, &owner.fingerprint, &shutdown).await;
            if result.is_err() {
                shutdown.cancel();
            }
            result
        }
    );
    scheduler_result?;
    mcp_result?;
    Ok(())
}

/// Run crash recovery and verified worktree/finalization reconciliation without
/// starting the worker scheduler. The database mutex and configuration binding
/// are held for the whole operation so this is safe as a stopped-runtime
/// maintenance action.
pub(crate) async fn run_maintenance(
    path: &Path,
) -> Result<(RecoveryReport, ReconcileReport), RuntimeError> {
    let (config, owner) = ConfigurationOwner::load(path)?;
    let _guard = SingleInstanceGuard::acquire(&config.runtime.db_path)?;
    let mut store = Store::open(&config.runtime.db_path)?;
    store.validate_configuration(&config, &owner)?;
    crate::diagnostics::bind_panic_log(&config.runtime.db_path);
    require_current_file(path, &owner)?;
    let identities = submission::registered_repo_identities(&config).await;
    store.sync_repos_with_identities(&config, &identities, Some(&owner))?;
    let recovery = store.recover_on_startup(Utc::now())?;
    let reconciliation = git::reconcile_finalizations(&mut store, &config).await?;
    store.prune_mcp_responses()?;
    Ok((recovery, reconciliation))
}

pub(crate) async fn retry_task_cleanup(
    path: &Path,
    id: &str,
) -> Result<crate::domain::CleanupState, RuntimeError> {
    let (config, owner) = ConfigurationOwner::load(path)?;
    if !config.runtime.db_path.is_file() {
        return Err(std::io::Error::new(
            std::io::ErrorKind::NotFound,
            "database file does not exist",
        )
        .into());
    }
    let _guard = SingleInstanceGuard::acquire(&config.runtime.db_path)?;
    let mut store = Store::open(&config.runtime.db_path)?;
    store.require_configuration(&owner)?;
    crate::diagnostics::bind_panic_log(&config.runtime.db_path);
    require_current_file(path, &owner)?;
    Ok(git::retry_task_cleanup(&mut store, &config, id).await?)
}

async fn run_scheduler_loop(
    scheduler: &Scheduler,
    shutdown: &CancellationToken,
    resident: bool,
) -> Result<(), RuntimeError> {
    if !resident {
        return scheduler
            .run_online(shutdown.clone(), Some(IDLE_TIMEOUT))
            .await
            .map_err(RuntimeError::from);
    }

    #[cfg(windows)]
    unsafe {
        use windows_sys::Win32::System::Console::SetConsoleCtrlHandler;
        let _ = SetConsoleCtrlHandler(None, 0);
    }

    let run = scheduler.run_online(shutdown.clone(), None);
    tokio::pin!(run);
    tokio::select! {
        result = &mut run => result.map_err(RuntimeError::from),
        signal = tokio::signal::ctrl_c() => match signal {
            Ok(()) => {
                shutdown.cancel();
                run.await.map_err(RuntimeError::from)
            }
            Err(err) => {
                shutdown.cancel();
                let _ = run.await;
                Err(RuntimeError::from(err))
            }
        }
    }
}

async fn process_mcp_requests(
    mcp: &McpServer,
    fingerprint: &str,
    shutdown: &CancellationToken,
) -> Result<(), StoreError> {
    let mut running = std::collections::HashMap::<String, CancellationToken>::new();
    let mut joins = tokio::task::JoinSet::<(String, Result<(), StoreError>)>::new();
    while !shutdown.is_cancelled() {
        while let Some(result) = joins.try_join_next() {
            let (id, result) = result
                .map_err(|err| StoreError::InvalidQuery(format!("MCP handler failed: {err}")))?;
            running.remove(&id);
            result?;
        }
        let batch = mcp
            .scheduler()
            .store()
            .lock()
            .expect("store lock")
            .pending_mcp_batch()?;
        for (id, request, accepted, canceled) in batch {
            if let Some(token) = running.get(&id) {
                if canceled {
                    token.cancel();
                }
                continue;
            }
            if running.len() >= 128 {
                continue;
            }
            let token = shutdown.child_token();
            if canceled {
                token.cancel();
            }
            running.insert(id.clone(), token.clone());
            let server = mcp.clone();
            let compatible = accepted.as_deref() == Some(fingerprint);
            joins.spawn(async move {
                let response = if !compatible {
                    request
                        .get("id")
                        .map(|id| jsonrpc_error(id.clone(), -32603, "configuration_mismatch"))
                } else if token.is_cancelled() {
                    request
                        .get("id")
                        .map(|id| jsonrpc_error(id.clone(), -32800, "request canceled"))
                } else {
                    crate::platform::REQUEST_CANCEL
                        .scope(token, server.handle_request(&request))
                        .await
                };
                let result = server
                    .scheduler()
                    .store()
                    .lock()
                    .expect("store lock")
                    .complete_mcp_request(&id, response);
                (id, result)
            });
        }
        tokio::select! {_=shutdown.cancelled()=>break,_=tokio::time::sleep(CONTROL_POLL)=>{}}
    }
    for token in running.values() {
        token.cancel();
    }
    while let Some(result) = joins.join_next().await {
        let (_, result) =
            result.map_err(|err| StoreError::InvalidQuery(format!("MCP handler failed: {err}")))?;
        result?;
    }
    Ok(())
}

mod auto_merge;
mod budget;
pub mod path_mutex;
#[cfg(test)]
mod review_tests;

fn frozen_api_risk(
    repo: Option<&std::path::Path>,
    base: &str,
    candidate: &str,
    bin: Option<&std::path::Path>,
) -> git::mergetx_risk::ApiRiskSignal {
    use git::mergetx_risk::{classify, ApiRiskSignal, ChangedFile};
    let collect = || -> Option<ApiRiskSignal> {
        let repo = repo?;
        let output = std::process::Command::new("git")
            .current_dir(repo)
            .args([
                "diff",
                "--name-status",
                "-z",
                "--find-renames",
                base,
                candidate,
                "--",
            ])
            .output()
            .ok()?;
        if !output.status.success() {
            return None;
        }
        let text = String::from_utf8(output.stdout).ok()?;
        let mut paths = text.split_terminator('\0');
        let mut files = Vec::new();
        while let Some(status) = paths.next() {
            let first = paths.next()?.to_owned();
            let (path, old_path) = if status.starts_with(['R', 'C']) {
                (paths.next()?.to_owned(), Some(first))
            } else {
                (first, None)
            };
            if path.ends_with(".rs") || old_path.as_deref().is_some_and(|p| p.ends_with(".rs")) {
                files.push(ChangedFile {
                    status: status.to_owned(),
                    path,
                    old_path,
                });
            }
        }
        if files.is_empty() {
            return Some(ApiRiskSignal::Clear);
        }
        Some(classify(
            repo,
            &std::env::temp_dir(),
            bin?,
            base,
            candidate,
            &files,
        ))
    };
    collect().unwrap_or(ApiRiskSignal::Unavailable)
}

use std::{
    collections::{BTreeMap, HashMap, VecDeque},
    future::Future,
    path::PathBuf,
    pin::Pin,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use tokio::{
    sync::{Notify, Semaphore},
    task::JoinSet,
};
use tokio_util::sync::CancellationToken;

use crate::{
    acceptance::{evaluate_second_review_trigger_with_api_risk, parse_review_verdict},
    artifacts::{publish_artifact, resolve_upstream_artifacts},
    config::Config,
    domain::{
        Acceptance, Access, CleanupAction, CleanupState, DiffSummary, ExecutionState, FailureClass,
        FinalizeAction, InteractionPolicy, SecondReview, Worker,
    },
    git,
    platform::CommandTimeout,
    store::{
        BreakerKey, BreakerPermit, GraphDecisionBinding, GraphEdgeKind, GraphRecord,
        NewLedgerEntry, RecoveryReport, SecondReviewMeta, Store, StoreError, TaskRecord,
    },
};

pub use crate::domain::WorkerUsage;

pub trait Clock: Send + Sync {
    fn now_utc(&self) -> DateTime<Utc>;
}

#[derive(Default)]
pub struct SystemClock;

impl Clock for SystemClock {
    fn now_utc(&self) -> DateTime<Utc> {
        Utc::now()
    }
}

pub struct MockClock {
    now: Mutex<DateTime<Utc>>,
}

impl MockClock {
    pub fn new(initial: DateTime<Utc>) -> Self {
        Self {
            now: Mutex::new(initial),
        }
    }

    pub fn advance(&self, delta: chrono::TimeDelta) {
        let mut guard = self.now.lock().expect("mock clock lock");
        *guard += delta;
    }

    pub fn set(&self, dt: DateTime<Utc>) {
        *self.now.lock().expect("mock clock lock") = dt;
    }
}

impl Clock for MockClock {
    fn now_utc(&self) -> DateTime<Utc> {
        *self.now.lock().expect("mock clock lock")
    }
}

pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

#[derive(Clone, Debug)]
pub struct AttemptRequest {
    pub task: TaskRecord,
    pub attempt_no: u32,
    pub worker: Worker,
    pub worktree_path: Option<PathBuf>,
    pub upstream_artifact_paths: BTreeMap<String, PathBuf>,
    pub read_only_diagnosis: bool,
    pub resume_session_id: Option<String>,
    pub repair_feedback: Option<String>,
    pub timeout_resume: bool,
    pub timeout: Duration,
    pub cancel: CancellationToken,
}

#[derive(Clone, Debug)]
pub enum AttemptOutcome {
    Completed {
        session_id: String,
        candidate_oid: Option<String>,
        summary: String,
        diff_stats: Option<DiffSummary>,
        usage: Option<WorkerUsage>,
    },
    ChannelFault {
        failure_class: FailureClass,
        detail: String,
        retry_after_s: Option<u64>,
        usage: Option<WorkerUsage>,
    },
    Canceled {
        session_id: Option<String>,
        usage: Option<WorkerUsage>,
    },
    TimedOut {
        kind: Option<CommandTimeout>,
        session_id: Option<String>,
        usage: Option<WorkerUsage>,
    },
}

impl AttemptOutcome {
    pub(crate) fn canceled() -> Self {
        Self::Canceled {
            session_id: None,
            usage: None,
        }
    }

    #[cfg(test)]
    pub(crate) fn timed_out() -> Self {
        Self::TimedOut {
            kind: None,
            session_id: None,
            usage: None,
        }
    }
}

#[derive(Clone, Debug)]
pub struct AcceptanceOutcome {
    pub passed: bool,
    pub checks_summary: BTreeMap<String, String>,
    pub failure_feedback: Option<String>,
    pub diff_stats: Option<DiffSummary>,
}

impl AcceptanceOutcome {
    fn timed_out(settled: Option<Self>) -> Self {
        let (mut checks_summary, diff_stats) = settled
            .map(|outcome| (outcome.checks_summary, outcome.diff_stats))
            .unwrap_or_default();
        checks_summary
            .entry("validator".to_owned())
            .or_insert_with(|| "timeout".to_owned());
        Self {
            passed: false,
            checks_summary,
            failure_feedback: Some("acceptance validator timed out".to_owned()),
            diff_stats,
        }
    }
}

#[derive(Clone, Debug)]
pub struct FinalizeOutcome {
    pub success: bool,
    pub new_oid: Option<String>,
    pub cleanup_state: CleanupState,
    pub reason_code: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ChannelHealthStatus {
    pub worker: Worker,
    pub available: bool,
    pub breaker_state: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub open_until: Option<DateTime<Utc>>,
    #[serde(default)]
    pub consecutive_failures: u32,
    pub last_failure_class: Option<FailureClass>,
    pub detail: Option<String>,
}

pub trait WorkerExecutor: Send + Sync {
    fn execute<'a>(&'a self, req: AttemptRequest) -> BoxFuture<'a, AttemptOutcome>;
}

pub trait AcceptanceRunner: Send + Sync {
    fn run<'a>(
        &'a self,
        task: &'a TaskRecord,
        candidate_oid: Option<&'a str>,
        timeout: Duration,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, AcceptanceOutcome>;

    fn last_changed_paths(&self, _task_id: &str) -> Vec<String> {
        Vec::new()
    }
}

pub trait FinalizeHandler: Send + Sync {
    fn finalize<'a>(
        &'a self,
        task: &'a TaskRecord,
        action: FinalizeAction,
        cleanup: CleanupAction,
        target_ref: &'a str,
        target_oid: &'a str,
    ) -> BoxFuture<'a, FinalizeOutcome>;

    fn auto_merge<'a>(
        &'a self,
        task: &'a TaskRecord,
        _target_oid: &'a str,
    ) -> BoxFuture<'a, FinalizeOutcome> {
        Box::pin(async {
            FinalizeOutcome {
                success: false,
                new_oid: None,
                cleanup_state: task.cleanup_state,
                reason_code: "automatic_finalizer_unavailable".to_owned(),
            }
        })
    }

    fn finalize_graph<'a>(
        &'a self,
        _graph: &'a GraphRecord,
        _binding: &'a GraphDecisionBinding,
        action: FinalizeAction,
        cleanup: CleanupAction,
    ) -> BoxFuture<'a, FinalizeOutcome> {
        Box::pin(async move {
            let cleanup_state = match cleanup {
                CleanupAction::Retain => CleanupState::Retained,
                CleanupAction::Remove => CleanupState::Removed,
            };
            match action {
                FinalizeAction::Merge => FinalizeOutcome {
                    success: true,
                    new_oid: None,
                    cleanup_state,
                    reason_code: "merged".to_owned(),
                },
                FinalizeAction::Discard => FinalizeOutcome {
                    success: true,
                    new_oid: None,
                    cleanup_state,
                    reason_code: "discarded".to_owned(),
                },
            }
        })
    }
}

pub trait HealthChecker: Send + Sync {
    fn check<'a>(&'a self, worker: Worker) -> BoxFuture<'a, ChannelHealthStatus>;
}

#[derive(Default)]
pub struct MockWorkerExecutor {
    outcomes: Mutex<VecDeque<AttemptOutcome>>,
    recorded_requests: Mutex<Vec<AttemptRequest>>,
    delay: Mutex<Option<Duration>>,
}

impl MockWorkerExecutor {
    pub fn with_outcomes(outcomes: impl IntoIterator<Item = AttemptOutcome>) -> Self {
        Self {
            outcomes: Mutex::new(outcomes.into_iter().collect()),
            recorded_requests: Mutex::new(Vec::new()),
            delay: Mutex::new(None),
        }
    }

    pub fn set_delay(&self, delay: Duration) {
        *self.delay.lock().expect("mock delay lock") = Some(delay);
    }

    pub fn push_outcome(&self, outcome: AttemptOutcome) {
        self.outcomes
            .lock()
            .expect("mock outcomes lock")
            .push_back(outcome);
    }

    pub fn recorded_requests(&self) -> Vec<AttemptRequest> {
        self.recorded_requests
            .lock()
            .expect("mock recorded_requests lock")
            .clone()
    }
}

impl WorkerExecutor for MockWorkerExecutor {
    fn execute<'a>(&'a self, req: AttemptRequest) -> BoxFuture<'a, AttemptOutcome> {
        Box::pin(async move {
            let delay = *self.delay.lock().expect("mock delay lock");
            self.recorded_requests
                .lock()
                .expect("mock recorded_requests lock")
                .push(req.clone());

            if let Some(d) = delay {
                tokio::select! {
                    _ = req.cancel.cancelled() => return AttemptOutcome::canceled(),
                    _ = tokio::time::sleep(d) => {}
                }
            } else if req.cancel.is_cancelled() {
                return AttemptOutcome::canceled();
            }

            if let Some(next) = self
                .outcomes
                .lock()
                .expect("mock outcomes lock")
                .pop_front()
            {
                return next;
            }

            let session_id = req
                .resume_session_id
                .unwrap_or_else(|| format!("mock_sess_{}_{}", req.worker.as_str(), req.attempt_no));
            AttemptOutcome::Completed {
                session_id,
                candidate_oid: Some(format!("cand_{}_{}", req.task.id, req.attempt_no)),
                summary: if req.read_only_diagnosis {
                    "read-only diagnosis completed".to_owned()
                } else {
                    "mock worker completed".to_owned()
                },
                diff_stats: if req.read_only_diagnosis {
                    None
                } else {
                    Some(DiffSummary {
                        files: 1,
                        added: 5,
                        deleted: 2,
                        net_lines: 3,
                    })
                },
                usage: Some(WorkerUsage {
                    input_tokens: Some(120),
                    cached_input_tokens: None,
                    output_tokens: Some(45),
                    reasoning_tokens: None,
                    cost_usd: Some(0.002),
                }),
            }
        })
    }
}

#[derive(Default)]
pub struct MockAcceptanceRunner {
    outcomes: Mutex<VecDeque<AcceptanceOutcome>>,
    changed_paths_queue: Mutex<VecDeque<Vec<String>>>,
    last_paths: Mutex<HashMap<String, Vec<String>>>,
}

impl MockAcceptanceRunner {
    pub fn with_outcomes(outcomes: impl IntoIterator<Item = AcceptanceOutcome>) -> Self {
        Self {
            outcomes: Mutex::new(outcomes.into_iter().collect()),
            changed_paths_queue: Mutex::new(VecDeque::new()),
            last_paths: Mutex::new(HashMap::new()),
        }
    }

    pub fn push_outcome(&self, outcome: AcceptanceOutcome) {
        self.outcomes
            .lock()
            .expect("mock acceptance lock")
            .push_back(outcome);
    }

    pub fn push_changed_paths(&self, paths: Vec<String>) {
        self.changed_paths_queue
            .lock()
            .expect("mock changed paths lock")
            .push_back(paths);
    }
}

impl AcceptanceRunner for MockAcceptanceRunner {
    fn run<'a>(
        &'a self,
        task: &'a TaskRecord,
        _candidate_oid: Option<&'a str>,
        _timeout: Duration,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, AcceptanceOutcome> {
        Box::pin(async move {
            if let Some(paths) = self
                .changed_paths_queue
                .lock()
                .expect("mock changed paths lock")
                .pop_front()
            {
                self.last_paths
                    .lock()
                    .expect("mock last paths lock")
                    .insert(task.id.clone(), paths);
            }
            if cancel.is_cancelled() {
                return AcceptanceOutcome {
                    passed: false,
                    checks_summary: BTreeMap::new(),
                    failure_feedback: Some("canceled during acceptance".to_owned()),
                    diff_stats: None,
                };
            }
            if let Some(next) = self
                .outcomes
                .lock()
                .expect("mock acceptance lock")
                .pop_front()
            {
                return next;
            }
            let mut checks = BTreeMap::new();
            for check_id in &task.brief.checks {
                checks.insert(check_id.clone(), "pass".to_owned());
            }
            checks.insert("diff_scope".to_owned(), "pass".to_owned());
            AcceptanceOutcome {
                passed: true,
                checks_summary: checks,
                failure_feedback: None,
                diff_stats: Some(DiffSummary {
                    files: 1,
                    added: 5,
                    deleted: 2,
                    net_lines: 3,
                }),
            }
        })
    }

    fn last_changed_paths(&self, task_id: &str) -> Vec<String> {
        self.last_paths
            .lock()
            .expect("mock last paths lock")
            .get(task_id)
            .cloned()
            .unwrap_or_default()
    }
}

#[derive(Default)]
pub struct MockFinalizeHandler;

impl FinalizeHandler for MockFinalizeHandler {
    fn finalize<'a>(
        &'a self,
        task: &'a TaskRecord,
        action: FinalizeAction,
        cleanup: CleanupAction,
        _target_ref: &'a str,
        target_oid: &'a str,
    ) -> BoxFuture<'a, FinalizeOutcome> {
        Box::pin(async move {
            let cleanup_state = match cleanup {
                CleanupAction::Retain => CleanupState::Retained,
                CleanupAction::Remove => CleanupState::Removed,
            };
            match action {
                FinalizeAction::Merge => FinalizeOutcome {
                    success: true,
                    new_oid: task
                        .candidate_oid
                        .clone()
                        .or_else(|| Some(target_oid.to_owned())),
                    cleanup_state,
                    reason_code: "merged".to_owned(),
                },
                FinalizeAction::Discard => FinalizeOutcome {
                    success: true,
                    new_oid: None,
                    cleanup_state,
                    reason_code: "discarded".to_owned(),
                },
            }
        })
    }
}

pub struct MockHealthChecker {
    statuses: Mutex<BTreeMap<Worker, ChannelHealthStatus>>,
}

impl Default for MockHealthChecker {
    fn default() -> Self {
        let mut map = BTreeMap::new();
        for worker in [Worker::Hydrogen, Worker::Sol] {
            map.insert(
                worker,
                ChannelHealthStatus {
                    worker,
                    available: true,
                    breaker_state: "closed".to_owned(),
                    open_until: None,
                    consecutive_failures: 0,
                    last_failure_class: None,
                    detail: None,
                },
            );
        }
        Self {
            statuses: Mutex::new(map),
        }
    }
}

impl MockHealthChecker {
    pub fn set_status(&self, status: ChannelHealthStatus) {
        self.statuses
            .lock()
            .expect("mock health lock")
            .insert(status.worker, status);
    }
}

impl HealthChecker for MockHealthChecker {
    fn check<'a>(&'a self, worker: Worker) -> BoxFuture<'a, ChannelHealthStatus> {
        Box::pin(async move {
            self.statuses
                .lock()
                .expect("mock health lock")
                .get(&worker)
                .cloned()
                .unwrap_or(ChannelHealthStatus {
                    worker,
                    available: true,
                    breaker_state: "closed".to_owned(),
                    open_until: None,
                    consecutive_failures: 0,
                    last_failure_class: None,
                    detail: None,
                })
        })
    }
}

pub struct Scheduler {
    store: Arc<Mutex<Store>>,
    config: Config,
    worker_executor: Arc<dyn WorkerExecutor>,
    acceptance_runner: Arc<dyn AcceptanceRunner>,
    finalize_handler: Arc<dyn FinalizeHandler>,
    health_checker: Arc<dyn HealthChecker>,
    clock: Arc<dyn Clock>,
    wake_notify: Arc<Notify>,
    active_cancels: Arc<Mutex<HashMap<String, CancellationToken>>>,
    hydrogen_sem: Arc<Semaphore>,
    manage_git_worktrees: bool,
}

impl Scheduler {
    pub fn new(
        store: Arc<Mutex<Store>>,
        config: Config,
        worker_executor: Arc<dyn WorkerExecutor>,
        acceptance_runner: Arc<dyn AcceptanceRunner>,
        finalize_handler: Arc<dyn FinalizeHandler>,
        health_checker: Arc<dyn HealthChecker>,
    ) -> Self {
        Self {
            store,
            config,
            worker_executor,
            acceptance_runner,
            finalize_handler,
            health_checker,
            clock: Arc::new(SystemClock),
            wake_notify: Arc::new(Notify::new()),
            active_cancels: Arc::new(Mutex::new(HashMap::new())),
            hydrogen_sem: Arc::new(Semaphore::new(1)),
            manage_git_worktrees: false,
        }
    }

    fn clone_handle(&self) -> Self {
        Self {
            store: Arc::clone(&self.store),
            config: self.config.clone(),
            worker_executor: Arc::clone(&self.worker_executor),
            acceptance_runner: Arc::clone(&self.acceptance_runner),
            finalize_handler: Arc::clone(&self.finalize_handler),
            health_checker: Arc::clone(&self.health_checker),
            clock: Arc::clone(&self.clock),
            wake_notify: Arc::clone(&self.wake_notify),
            active_cancels: Arc::clone(&self.active_cancels),
            hydrogen_sem: Arc::clone(&self.hydrogen_sem),
            manage_git_worktrees: self.manage_git_worktrees,
        }
    }

    pub fn with_clock(mut self, clock: Arc<dyn Clock>) -> Self {
        self.clock = clock;
        self
    }

    pub fn now_utc(&self) -> DateTime<Utc> {
        self.clock.now_utc()
    }

    pub fn manage_git_worktrees(&self) -> bool {
        self.manage_git_worktrees
    }

    pub fn with_git_management(mut self, enabled: bool) -> Self {
        self.manage_git_worktrees = enabled;
        self
    }

    pub fn with_mocks(store: Arc<Mutex<Store>>, config: Config) -> Self {
        Self::new(
            store,
            config,
            Arc::new(MockWorkerExecutor::default()),
            Arc::new(MockAcceptanceRunner::default()),
            Arc::new(MockFinalizeHandler),
            Arc::new(MockHealthChecker::default()),
        )
    }

    pub fn store(&self) -> &Arc<Mutex<Store>> {
        &self.store
    }

    pub fn config(&self) -> &Config {
        &self.config
    }

    pub fn finalize_handler(&self) -> &Arc<dyn FinalizeHandler> {
        &self.finalize_handler
    }

    pub fn health_checker(&self) -> &Arc<dyn HealthChecker> {
        &self.health_checker
    }

    pub fn wake(&self) {
        self.wake_notify.notify_one();
    }

    pub fn recover_on_startup(&self) -> Result<RecoveryReport, StoreError> {
        let now = self.now_utc();
        let mut store = self.store.lock().expect("store lock");
        let report = store.recover_on_startup(now)?;
        store.set_heartbeat("running", now)?;
        Ok(report)
    }

    pub fn cancel_task(
        &self,
        task_id: &str,
        reason: Option<&str>,
    ) -> Result<(bool, ExecutionState), StoreError> {
        if let Some(token) = self
            .active_cancels
            .lock()
            .expect("active_cancels lock")
            .get(task_id)
            .cloned()
        {
            token.cancel();
        }

        let mut store = self.store.lock().expect("store lock");
        let task_rec = store.get_task_record(task_id)?;
        if task_rec.execution_state.is_terminal() {
            return Ok((false, task_rec.execution_state));
        }
        let res = match store.transition_execution_state(
            task_id,
            task_rec.revision,
            ExecutionState::Canceled,
            reason.unwrap_or("user_canceled"),
            None,
            None,
        ) {
            Ok(updated) => (true, updated.execution_state),
            Err(StoreError::CasConflict { .. } | StoreError::InvalidTransition { .. }) => {
                let latest = store.get_task(task_id)?;
                (
                    latest.execution_state == ExecutionState::Canceled,
                    latest.execution_state,
                )
            }
            Err(err) => return Err(err),
        };
        if res.1 == ExecutionState::Canceled {
            if let Some(gid) = task_rec.graph_id.as_deref() {
                self.reconcile_failed_review_of_parents(&mut store, gid, task_id)?;
                let _ = store.propagate_skipped_dependents(gid)?;
                let _ = store.refresh_graph_state(gid)?;
            }
        }
        Ok(res)
    }

    pub fn cancel_graph(
        &self,
        graph_id: &str,
        reason: Option<&str>,
    ) -> Result<(bool, ExecutionState), StoreError> {
        let (canceled, state, running_task_ids) = {
            let mut store = self.store.lock().expect("store lock");
            store.cancel_graph(graph_id, reason)?
        };
        if !running_task_ids.is_empty() {
            let cancels = self.active_cancels.lock().expect("active_cancels lock");
            for tid in running_task_ids {
                if let Some(token) = cancels.get(&tid) {
                    token.cancel();
                }
            }
        }
        Ok((canceled, state))
    }

    fn cancel_running_tokens(&self, task_ids: &[String]) {
        if task_ids.is_empty() {
            return;
        }
        let cancels = self.active_cancels.lock().expect("active_cancels lock");
        for tid in task_ids {
            if let Some(token) = cancels.get(tid) {
                token.cancel();
            }
        }
    }

    pub async fn run(&self, shutdown: CancellationToken) -> Result<(), StoreError> {
        let _ = self.recover_on_startup()?;
        self.run_online(shutdown, None).await
    }

    pub(crate) async fn run_online(
        &self,
        shutdown: CancellationToken,
        idle_timeout: Option<Duration>,
    ) -> Result<(), StoreError> {
        let poll_interval =
            Duration::from_millis(self.config.runtime.wait_interval_ms.clamp(50, 500));
        let defaults = self.config.runtime.task_defaults();
        let sol_limit = self.config.runtime.sol_max_parallel.max(1) as usize;
        let hyd_limit = self.config.workers.hydrogen.max_parallel.max(1) as usize;

        let mut in_flight: JoinSet<(String, Worker)> = JoinSet::new();
        let mut active_sol: usize = 0;
        let mut active_hyd: usize = 0;
        let mut idle_since: Option<Instant> = None;

        loop {
            while let Some(res) = in_flight.try_join_next() {
                if let Ok((_, worker)) = res {
                    match worker {
                        Worker::Sol => active_sol = active_sol.saturating_sub(1),
                        Worker::Hydrogen => active_hyd = active_hyd.saturating_sub(1),
                    }
                }
            }

            if shutdown.is_cancelled() {
                break;
            }

            let sol_free = sol_limit.saturating_sub(active_sol);
            let hyd_free = hyd_limit.saturating_sub(active_hyd);
            let (expired_running, claimed) = {
                let mut store = self.store.lock().expect("store lock");
                let now = self.now_utc();
                if let Some(timeout) = idle_timeout {
                    if in_flight.is_empty() && !store.runtime_has_work()? {
                        let since = idle_since.get_or_insert_with(Instant::now);
                        if since.elapsed() >= timeout && store.stop_if_idle()? {
                            break;
                        }
                    } else {
                        idle_since = None;
                    }
                }
                if !store.tick_online(now)? {
                    break;
                }
                let expired = store.timeout_expired_graphs(now)?;
                let claimed = if sol_free > 0 || hyd_free > 0 {
                    store.claim_runnable_tasks(now, defaults, sol_free, hyd_free)?
                } else {
                    Vec::new()
                };
                (expired, claimed)
            };
            self.cancel_running_tokens(&expired_running);

            for task in claimed {
                let worker = select_primary_worker(&task);
                match worker {
                    Worker::Sol => active_sol += 1,
                    Worker::Hydrogen => active_hyd += 1,
                }
                let task_id = task.id.clone();
                let sched = self.clone_handle();
                let child_shutdown = shutdown.clone();
                in_flight.spawn(async move {
                    if let Err(err) = sched.process_task(task, &child_shutdown).await {
                        tracing::error!(error = %err, "scheduler task processing error");
                    }
                    (task_id, worker)
                });
            }

            tokio::select! {
                _ = shutdown.cancelled() => break,
                Some(res) = in_flight.join_next(), if !in_flight.is_empty() => {
                    if let Ok((_, worker)) = res {
                        match worker {
                            Worker::Sol => active_sol = active_sol.saturating_sub(1),
                            Worker::Hydrogen => active_hyd = active_hyd.saturating_sub(1),
                        }
                    }
                }
                _ = self.wake_notify.notified() => {}
                _ = tokio::time::sleep(poll_interval) => {}
            }
        }

        while let Some(res) = in_flight.join_next().await {
            if let Ok((_, worker)) = res {
                match worker {
                    Worker::Sol => active_sol = active_sol.saturating_sub(1),
                    Worker::Hydrogen => active_hyd = active_hyd.saturating_sub(1),
                }
            }
        }

        if let Ok(mut store) = self.store.lock() {
            let _ = store.set_heartbeat("stopped", Utc::now());
        }
        Ok(())
    }

    pub async fn run_once(&self) -> Result<bool, StoreError> {
        let defaults = self.config.runtime.task_defaults();
        let sol_limit = self.config.runtime.sol_max_parallel.max(1) as usize;
        let hyd_limit = self.config.workers.hydrogen.max_parallel.max(1) as usize;
        let (expired_running, claimed) = {
            let mut store = self.store.lock().expect("store lock");
            let now = self.now_utc();
            let expired = store.timeout_expired_graphs(now)?;
            let claimed = store.claim_runnable_tasks(now, defaults, sol_limit, hyd_limit)?;
            (expired, claimed)
        };
        self.cancel_running_tokens(&expired_running);

        if claimed.is_empty() {
            return Ok(false);
        }

        let shutdown = CancellationToken::new();
        let mut set: JoinSet<Result<(), StoreError>> = JoinSet::new();
        for task in claimed {
            let sched = self.clone_handle();
            let child_shutdown = shutdown.clone();
            set.spawn(async move { sched.process_task(task, &child_shutdown).await });
        }
        while let Some(res) = set.join_next().await {
            if let Ok(Err(err)) = res {
                return Err(err);
            }
        }
        Ok(true)
    }

    async fn process_task(
        &self,
        initial_task: TaskRecord,
        shutdown: &CancellationToken,
    ) -> Result<(), StoreError> {
        let task_id = initial_task.id.clone();
        let graph_id = initial_task.graph_id.clone();
        let isolated_read = self.manage_git_worktrees
            && initial_task.brief.access == Access::Read
            && initial_task.brief.repo_path.is_some();
        let remaining = self.remaining_until_opt(initial_task.deadline_at);
        if remaining.is_zero() {
            let mut store = self.store.lock().expect("store lock");
            let _ = try_transition(
                &mut store,
                &task_id,
                initial_task.revision,
                ExecutionState::TimedOut,
                "task_deadline_exceeded",
                None,
                None,
            )?;
            if let Some(gid) = &graph_id {
                let _ = store.propagate_skipped_dependents(gid)?;
                let _ = store.refresh_graph_state(gid)?;
            }
            return Ok(());
        }

        let task_cancel = shutdown.child_token();
        self.active_cancels
            .lock()
            .expect("active_cancels lock")
            .insert(task_id.clone(), task_cancel.clone());

        let result = self.execute_task_loop(initial_task, task_cancel).await;

        self.active_cancels
            .lock()
            .expect("active_cancels lock")
            .remove(&task_id);

        if isolated_read {
            let cleanup_needed = {
                let store = self.store.lock().expect("store lock");
                store.needs_adhoc_read_cleanup(&store.get_task_record(&task_id)?)?
            };
            if cleanup_needed {
                // The worker, its subprocesses and its leases have settled.
                let state =
                    git::cleanup_task_worktree_guarded(&self.store, &self.config, &task_id).await;
                self.store
                    .lock()
                    .expect("store lock")
                    .record_task_cleanup(&task_id, state)?;
            }
        }

        if let Some(gid) = &graph_id {
            let mut store = self.store.lock().expect("store lock");
            self.reconcile_failed_review_of_parents(&mut store, gid, &task_id)?;
            let _ = store.propagate_skipped_dependents(gid)?;
            let _ = store.refresh_graph_state(gid)?;
        } else if let Err(err) = self.settle_auto_merge(&task_id).await {
            tracing::error!(%err, %task_id, "automatic finalization failed");
            self.store
                .lock()
                .expect("store lock")
                .block_auto_merge(&task_id, "auto_merge_evaluation_failed")?;
        }

        result
    }

    async fn execute_task_loop(
        &self,
        task: TaskRecord,
        task_cancel: CancellationToken,
    ) -> Result<(), StoreError> {
        let revision = if task.execution_state == ExecutionState::Running {
            task.revision
        } else {
            let mut store = self.store.lock().expect("store lock");
            match try_transition(
                &mut store,
                &task.id,
                task.revision,
                ExecutionState::Running,
                "dispatched_to_worker",
                None,
                None,
            )? {
                Some(snap) => snap.revision,
                None => return Ok(()),
            }
        };

        let mut lease_guard = LeaseGuard::new(Arc::clone(&self.store));
        let res = self
            .execute_task_loop_inner(task, revision, task_cancel, &mut lease_guard)
            .await;
        lease_guard.release();
        res
    }

    #[allow(clippy::too_many_lines)]
    async fn execute_task_loop_inner(
        &self,
        mut task: TaskRecord,
        mut revision: u64,
        task_cancel: CancellationToken,
        lease_guard: &mut LeaseGuard,
    ) -> Result<(), StoreError> {
        let worker = select_primary_worker(&task);
        // If every permitted write lies in a sensitive area, avoid spending the
        // author's budget before confirming the independent path is reachable.
        if task.brief.access == Access::Write
            && !task.brief.allowed_globs.is_empty()
            && task.brief.allowed_globs.iter().all(|g| {
                crate::acceptance::matched_high_risk_path(std::slice::from_ref(g)).is_some()
            })
            && !self
                .reviewer_preflight(&task, revision, Worker::Hydrogen, &task_cancel)
                .await?
        {
            return Ok(());
        }

        let upstream_artifact_paths = if let Some(gid) = &task.graph_id {
            let resolved = {
                let mut store = self.store.lock().expect("store lock");
                resolve_upstream_artifacts(
                    &mut store,
                    &self.config.runtime.artifact_root,
                    gid,
                    &task,
                )
            };
            match resolved {
                Ok(r) => {
                    lease_guard.artifact_ids.extend(r.leased_artifact_ids);
                    r.paths
                }
                Err(_) => {
                    let mut store = self.store.lock().expect("store lock");
                    let _ = try_transition(
                        &mut store,
                        &task.id,
                        revision,
                        ExecutionState::Failed,
                        "upstream_artifact_verification_failed",
                        None,
                        None,
                    )?;
                    return Ok(());
                }
            }
        } else {
            BTreeMap::new()
        };

        let mut inherited_ro_worktree: Option<PathBuf> = None;
        let mut has_base_from = false;
        if let Some(gid) = &task.graph_id {
            let mut store = self.store.lock().expect("store lock");
            let edges = store.list_graph_edges(gid)?;
            if task.brief.access == Access::Write {
                if let Some(base_edge) = edges
                    .iter()
                    .find(|e| e.to_task_id == task.id && e.edge_kind == GraphEdgeKind::BaseFrom)
                {
                    has_base_from = true;
                    let parent = store.get_task_record(&base_edge.from_task_id)?;
                    let Some(parent_cand) = parent.candidate_oid else {
                        let _ = try_transition(
                            &mut store,
                            &task.id,
                            revision,
                            ExecutionState::Failed,
                            "base_from_missing_candidate_oid",
                            None,
                            None,
                        )?;
                        return Ok(());
                    };
                    store.record_baseline(&task.id, &parent_cand, "inherited")?;
                    task.base_oid = parent_cand;
                }
            } else {
                for edge in edges.iter().filter(|e| e.to_task_id == task.id) {
                    if let Ok(Some(wt)) = store.get_task_worktree(&edge.from_task_id) {
                        if wt.cleanup_state != CleanupState::Removed {
                            let wt_path = PathBuf::from(&wt.root_path);
                            if wt_path.exists() {
                                store.acquire_worktree_lease(&edge.from_task_id)?;
                                lease_guard
                                    .worktree_task_ids
                                    .push(edge.from_task_id.clone());
                                inherited_ro_worktree = Some(wt_path);
                                break;
                            }
                        }
                    }
                }
            }
        }

        let (repo_root_opt, worktree_path_opt, adhoc) = if self.manage_git_worktrees {
            let repo_cfg = self
                .store
                .lock()
                .expect("store lock")
                .resolve_repo_config(&task.repo_id);
            let Ok(repo_cfg) = repo_cfg else {
                let mut store = self.store.lock().expect("store lock");
                let _ = try_transition(
                    &mut store,
                    &task.id,
                    revision,
                    ExecutionState::NeedsBrain,
                    "unknown_repo",
                    None,
                    None,
                )?;
                return Ok(());
            };

            let adhoc = git::is_adhoc_ref(&repo_cfg.target_ref);
            let isolated = task.brief.access == Access::Write || adhoc;
            let existing_wt = if isolated {
                let store = self.store.lock().expect("store lock");
                store.get_task_worktree(&task.id)?
            } else {
                None
            };

            let should_resolve_base = !has_base_from
                && ((isolated && existing_wt.is_none())
                    || !git::is_valid_oid(&task.base_oid)
                    || task.base_oid == git::ZERO_OID);

            if should_resolve_base {
                let baseline = if adhoc && task.brief.access == Access::Write {
                    git::seed_adhoc_ref(&repo_cfg.root, &repo_cfg.target_ref).await
                } else if adhoc {
                    git::resolve_oid(&repo_cfg.root, "HEAD")
                        .await
                        .map(|oid| (oid, "adhoc_read_head"))
                } else if task.brief.access == Access::Write
                    && repo_cfg.target_ref == git::INTEGRATION_REF
                {
                    git::align_baseline(&repo_cfg.root).await
                } else {
                    git::resolve_oid(&repo_cfg.root, &repo_cfg.target_ref)
                        .await
                        .map(|oid| (oid, "configured_target"))
                };
                match baseline {
                    Ok((oid, status)) => {
                        let mut store = self.store.lock().expect("store lock");
                        store.record_baseline(&task.id, &oid, status)?;
                        task.base_oid = oid;
                    }
                    Err(_) => {
                        let mut store = self.store.lock().expect("store lock");
                        let _ = try_transition(
                            &mut store,
                            &task.id,
                            revision,
                            ExecutionState::NeedsBrain,
                            "base_oid_resolve_failed",
                            None,
                            None,
                        )?;
                        return Ok(());
                    }
                }
            }

            let wt_path = if isolated {
                if let Some(wt) = existing_wt {
                    PathBuf::from(wt.root_path)
                } else {
                    let read = task.brief.access == Access::Read;
                    if read {
                        // Record ownership before Git runs so startup recovery
                        // can reclaim a worktree even if creation is interrupted.
                        let (branch, path) = git::task_worktree_location(
                            &self.config.runtime.worktree_root,
                            &task.id,
                        )
                        .map_err(|err| StoreError::InvalidRepository(err.to_string()))?;
                        let mut store = self.store.lock().expect("store lock");
                        if store
                            .get_task_record(&task.id)?
                            .execution_state
                            .is_terminal()
                        {
                            return Ok(());
                        }
                        store.register_worktree(
                            &task.id,
                            &task.repo_id,
                            &branch,
                            &path,
                            &task.base_oid,
                        )?;
                    }
                    match git::git_add_task_worktree(
                        &repo_cfg.root,
                        &self.config.runtime.worktree_root,
                        &task.id,
                        &task.base_oid,
                    )
                    .await
                    {
                        Ok((branch_name, path)) => {
                            if !read {
                                let mut store = self.store.lock().expect("store lock");
                                store.register_worktree(
                                    &task.id,
                                    &task.repo_id,
                                    &branch_name,
                                    &path,
                                    &task.base_oid,
                                )?;
                            }
                            path
                        }
                        Err(_) => {
                            let mut store = self.store.lock().expect("store lock");
                            let _ = try_transition(
                                &mut store,
                                &task.id,
                                revision,
                                ExecutionState::NeedsBrain,
                                "worktree_create_failed",
                                None,
                                None,
                            )?;
                            return Ok(());
                        }
                    }
                }
            } else {
                inherited_ro_worktree.unwrap_or_else(|| repo_cfg.root.clone())
            };

            (Some(repo_cfg.root), Some(wt_path), adhoc)
        } else {
            (None, inherited_ro_worktree, false)
        };

        let mut attempt_no: u32 = 1;
        let mut session_id: Option<String> = None;
        let mut repair_feedback: Option<String> = None;
        let mut timeout_resume = false;
        let mut timeout_resumes = 0;
        let mut quality_repairs = task.quality_repairs;
        let quality_limit = self
            .config
            .runtime
            .quality_repair_limit
            .min(crate::domain::MAX_QUALITY_REPAIRS);
        loop {
            if task_cancel.is_cancelled() {
                let mut store = self.store.lock().expect("store lock");
                let _ = try_transition(
                    &mut store,
                    &task.id,
                    revision,
                    ExecutionState::Canceled,
                    "user_canceled",
                    None,
                    None,
                )?;
                return Ok(());
            }

            let remaining = self.remaining_until_opt(task.deadline_at);
            if remaining.is_zero() {
                let (state, reason) = if timeout_resume {
                    (ExecutionState::InfraExhausted, "wall_timeout")
                } else {
                    (ExecutionState::TimedOut, "task_deadline_exceeded")
                };
                let mut store = self.store.lock().expect("store lock");
                let _ = try_transition(&mut store, &task.id, revision, state, reason, None, None)?;
                return Ok(());
            }

            let attempt_limit = self.attempt_limit(&task, worker);
            let attempt_budget = attempt_limit.min(remaining);
            let now_attempt = self.now_utc();
            let attempt_deadline = now_attempt
                + chrono::TimeDelta::from_std(attempt_budget)
                    .unwrap_or_else(|_| chrono::TimeDelta::seconds(1));

            let breaker_key = BreakerKey::for_worker(worker, &self.config);
            let (attempt_id, breaker_permit) = {
                let mut store = self.store.lock().expect("store lock");
                let Some(attempt_id) = store.record_worker_attempt(
                    &task.id,
                    attempt_no,
                    "execute",
                    worker.as_str(),
                    self.worker_effort(&task, worker),
                    attempt_deadline,
                )?
                else {
                    return Ok(());
                };
                let permit = store.acquire_breaker_permit(
                    &breaker_key,
                    &attempt_id,
                    attempt_budget.as_secs().saturating_add(15),
                    now_attempt,
                )?;
                (attempt_id, permit)
            };

            if let Some(failure_class) = blocked_breaker_failure(&breaker_permit) {
                let mut store = self.store.lock().expect("store lock");
                let cause = if failure_class == Some(FailureClass::PaymentRequired402) {
                    "payment_circuit_open"
                } else {
                    "circuit_open"
                };
                store.finish_attempt_with_ledger(
                    &attempt_id,
                    "failed",
                    cause,
                    None,
                    &attempt_ledger(
                        &task,
                        (worker, "execute"),
                        self.now_utc(),
                        0,
                        "blocked",
                        failure_class,
                        None,
                    ),
                )?;
                let _ = try_transition(
                    &mut store,
                    &task.id,
                    revision,
                    ExecutionState::InfraExhausted,
                    cause,
                    None,
                    None,
                )?;
                return Ok(());
            }

            let req = AttemptRequest {
                task: task.clone(),
                attempt_no,
                worker,
                worktree_path: worktree_path_opt.clone(),
                upstream_artifact_paths: upstream_artifact_paths.clone(),
                read_only_diagnosis: false,
                resume_session_id: session_id.clone(),
                repair_feedback: repair_feedback.clone(),
                timeout_resume,
                timeout: attempt_budget,
                cancel: task_cancel.child_token(),
            };
            let Some((outcome, duration_ms)) = self
                .run_worker_attempt(req, &attempt_id, revision, false)
                .await?
            else {
                return Ok(());
            };

            match outcome {
                AttemptOutcome::Canceled {
                    session_id: observed_session,
                    usage,
                } => {
                    let now_done = self.now_utc();
                    let session_id = session_id.or(observed_session);
                    let mut store = self.store.lock().expect("store lock");
                    store.finish_attempt_with_ledger(
                        &attempt_id,
                        "canceled",
                        "user_canceled",
                        session_id.as_deref(),
                        &attempt_ledger(
                            &task,
                            (worker, "execute"),
                            now_done,
                            duration_ms,
                            "canceled",
                            None,
                            usage,
                        ),
                    )?;
                    if let Some(sid) = session_id.as_deref() {
                        store.upsert_worker_session(&task.id, worker, &breaker_key.model, sid)?;
                    }
                    let _ = try_transition(
                        &mut store,
                        &task.id,
                        revision,
                        ExecutionState::Canceled,
                        "user_canceled",
                        None,
                        None,
                    )?;
                    return Ok(());
                }
                AttemptOutcome::TimedOut {
                    kind,
                    session_id: observed_session,
                    usage,
                } => {
                    let now_done = self.now_utc();
                    let reason = timeout_reason(kind);
                    let previous_session = session_id.take().or(observed_session);
                    let ledger = attempt_ledger(
                        &task,
                        (worker, "execute"),
                        now_done,
                        duration_ms,
                        "failed",
                        Some(FailureClass::Timeout),
                        usage,
                    );
                    let mut store = self.store.lock().expect("store lock");
                    store.finish_attempt_with_ledger(
                        &attempt_id,
                        "timed_out",
                        reason,
                        previous_session.as_deref(),
                        &ledger,
                    )?;
                    if let Some(sid) = previous_session.as_deref() {
                        store.upsert_worker_session(&task.id, worker, &breaker_key.model, sid)?;
                    }

                    let task_expired = self.remaining_until_opt(task.deadline_at).is_zero()
                        || (kind != Some(CommandTimeout::Idle) && remaining <= attempt_limit);
                    if !task_expired
                        && worker == Worker::Sol
                        && kind == Some(CommandTimeout::Wall)
                        && previous_session.is_some()
                        && timeout_resumes < self.config.runtime.timeout_resume_limit
                    {
                        session_id = previous_session;
                        timeout_resume = true;
                        timeout_resumes += 1;
                        attempt_no += 1;
                        continue;
                    }
                    let (state, reason) = if task_expired && !timeout_resume {
                        (ExecutionState::TimedOut, "task_deadline_exceeded")
                    } else {
                        (ExecutionState::InfraExhausted, reason)
                    };
                    let _ =
                        try_transition(&mut store, &task.id, revision, state, reason, None, None)?;
                    return Ok(());
                }
                AttemptOutcome::ChannelFault {
                    failure_class,
                    usage,
                    ..
                } => {
                    let now_done = self.now_utc();
                    let mut store = self.store.lock().expect("store lock");
                    store.finish_attempt_with_ledger(
                        &attempt_id,
                        "failed",
                        failure_class.as_str(),
                        None,
                        &attempt_ledger(
                            &task,
                            (worker, "execute"),
                            now_done,
                            duration_ms,
                            "failed",
                            Some(failure_class),
                            usage,
                        ),
                    )?;
                    let _ = try_transition(
                        &mut store,
                        &task.id,
                        revision,
                        failure_execution_state(failure_class),
                        failure_class.as_str(),
                        None,
                        None,
                    )?;
                    return Ok(());
                }
                AttemptOutcome::Completed {
                    session_id: new_sid,
                    candidate_oid,
                    summary,
                    diff_stats,
                    usage,
                } => {
                    let cand_oid = candidate_oid.unwrap_or_else(|| task.base_oid.clone());
                    {
                        let mut store = self.store.lock().expect("store lock");
                        store.upsert_worker_session(
                            &task.id,
                            worker,
                            &breaker_key.model,
                            &new_sid,
                        )?;

                        if !summary.is_empty() {
                            let rel_path = format!("{}/report_attempt_{attempt_no}.txt", task.id);
                            let _ = publish_artifact(
                                &mut store,
                                &self.config.runtime.artifact_root,
                                &task.id,
                                Some(&attempt_id),
                                "report",
                                &rel_path,
                                Some(&cand_oid),
                                summary.as_bytes(),
                            );
                        }

                        let Some(snapshot) = store.finish_execute_attempt_and_start_validation(
                            &attempt_id,
                            revision,
                            &cand_oid,
                            &new_sid,
                            &attempt_ledger(
                                &task,
                                (worker, "execute"),
                                self.now_utc(),
                                duration_ms,
                                "success",
                                None,
                                usage,
                            ),
                        )?
                        else {
                            return Ok(());
                        };
                        task.candidate_oid = snapshot.candidate_oid;
                        revision = snapshot.revision;
                    }

                    let val_budget = Duration::from_secs(self.config.runtime.validator_timeout_s)
                        .min(self.remaining_until_opt(task.deadline_at));
                    let (acceptance, verify_ms, timed_out) = self
                        .run_validation(&task, &cand_oid, val_budget, &task_cancel)
                        .await;
                    let (outcome, failure_class) = if acceptance.passed {
                        ("success", None)
                    } else if timed_out
                        || acceptance
                            .checks_summary
                            .values()
                            .any(|verdict| verdict == "timeout")
                    {
                        ("failed", Some(FailureClass::Timeout))
                    } else if task_cancel.is_cancelled() {
                        ("canceled", None)
                    } else {
                        ("failed", None)
                    };

                    let final_diff = acceptance.diff_stats.clone().or(diff_stats);
                    let grade = crate::acceptance::evidence::grade(&acceptance.checks_summary);
                    let validation = if !acceptance.passed {
                        Acceptance::Fail
                    } else if self.manage_git_worktrees
                        && task.brief.access == Access::Write
                        && matches!(grade, Some("B" | "C"))
                    {
                        Acceptance::Inconclusive
                    } else {
                        Acceptance::Pass
                    };
                    {
                        let mut store = self.store.lock().expect("store lock");
                        store.complete_validation(
                            &task,
                            &cand_oid,
                            &acceptance.checks_summary,
                            validation,
                            final_diff.as_ref(),
                            &NewLedgerEntry::validation(
                                &task.id,
                                &task.repo_id,
                                self.now_utc(),
                                verify_ms,
                                outcome,
                                failure_class,
                            ),
                        )?;
                    }

                    if self.remaining_until_opt(task.deadline_at).is_zero() {
                        let mut store = self.store.lock().expect("store lock");
                        let _ = try_transition(
                            &mut store,
                            &task.id,
                            revision,
                            ExecutionState::TimedOut,
                            "task_deadline_exceeded",
                            None,
                            None,
                        )?;
                        return Ok(());
                    }

                    if task_cancel.is_cancelled() {
                        let mut store = self.store.lock().expect("store lock");
                        let _ = try_transition(
                            &mut store,
                            &task.id,
                            revision,
                            ExecutionState::Canceled,
                            "user_canceled",
                            None,
                            None,
                        )?;
                        return Ok(());
                    }

                    if acceptance.passed {
                        let mut final_cand_oid = cand_oid.clone();
                        let mut frozen_diff_stats = final_diff.clone();
                        let mut has_binary_diff = false;
                        if self.manage_git_worktrees && task.brief.access == Access::Write {
                            if let Some(wt_path) = &worktree_path_opt {
                                match git::freeze_candidate_commit(
                                    wt_path,
                                    &task.base_oid,
                                    &task.id,
                                )
                                .await
                                {
                                    Ok(frozen) => {
                                        if adhoc
                                            && git::verify_whitespace(
                                                wt_path,
                                                &task.base_oid,
                                                Some(&frozen.candidate_oid),
                                                self.remaining_until_opt(task.deadline_at).min(
                                                    Duration::from_secs(
                                                        self.config.runtime.validator_timeout_s,
                                                    ),
                                                ),
                                                task_cancel.clone(),
                                            )
                                            .await
                                            .is_err()
                                        {
                                            let mut store = self.store.lock().expect("store lock");
                                            store.record_check_run(
                                                &task.id,
                                                &frozen.candidate_oid,
                                                &task.base_oid,
                                                crate::submission::ADHOC_DIFF_CHECK,
                                                "fail",
                                                task.deadline_at.unwrap_or_else(|| self.now_utc()),
                                                None,
                                            )?;
                                            store.record_task_acceptance(
                                                &task.id,
                                                Acceptance::Fail,
                                                Some(&frozen.diff_stats),
                                            )?;
                                            let _ = try_transition(
                                                &mut store,
                                                &task.id,
                                                revision,
                                                ExecutionState::NeedsBrain,
                                                "adhoc_candidate_diff_check_failed",
                                                Some(&frozen.candidate_oid),
                                                None,
                                            )?;
                                            return Ok(());
                                        }
                                        final_cand_oid = frozen.candidate_oid.clone();
                                        frozen_diff_stats = Some(frozen.diff_stats.clone());
                                        has_binary_diff =
                                            frozen.diff_text.contains("Binary files ");
                                        let mut store = self.store.lock().expect("store lock");
                                        let diff_rel =
                                            format!("{}/diff_attempt_{attempt_no}.patch", task.id);
                                        let _ = publish_artifact(
                                            &mut store,
                                            &self.config.runtime.artifact_root,
                                            &task.id,
                                            Some(&attempt_id),
                                            "diff",
                                            &diff_rel,
                                            Some(&final_cand_oid),
                                            frozen.diff_text.as_bytes(),
                                        );
                                        store.record_task_acceptance(
                                            &task.id,
                                            validation,
                                            Some(&frozen.diff_stats),
                                        )?;
                                    }
                                    Err(_) => {
                                        let mut store = self.store.lock().expect("store lock");
                                        let _ = try_transition(
                                            &mut store,
                                            &task.id,
                                            revision,
                                            ExecutionState::NeedsBrain,
                                            "freeze_candidate_failed",
                                            None,
                                            None,
                                        )?;
                                        return Ok(());
                                    }
                                }
                            }
                        } else if task.brief.access == Access::Write {
                            let mut store = self.store.lock().expect("store lock");
                            if store.get_latest_task_artifact(&task.id, "diff")?.is_none() {
                                let diff_rel =
                                    format!("{}/diff_attempt_{attempt_no}.patch", task.id);
                                let diff_body = format!("# candidate_oid: {final_cand_oid}\n");
                                let _ = publish_artifact(
                                    &mut store,
                                    &self.config.runtime.artifact_root,
                                    &task.id,
                                    Some(&attempt_id),
                                    "diff",
                                    &diff_rel,
                                    Some(&final_cand_oid),
                                    diff_body.as_bytes(),
                                );
                            }
                        }

                        if task.brief.access == Access::Read {
                            let mut store = self.store.lock().expect("store lock");
                            self.complete_explicit_review_of_parents(
                                &mut store, &task, worker, &summary,
                            )?;
                            let _ = try_transition(
                                &mut store,
                                &task.id,
                                revision,
                                ExecutionState::Ready,
                                "checks_passed",
                                Some(&final_cand_oid),
                                None,
                            )?;
                            return Ok(());
                        }

                        // Writable task: evaluate heterogeneous second review gate
                        let policy = task
                            .brief
                            .second_review
                            .unwrap_or(self.config.runtime.second_review);
                        let changed_paths = self.acceptance_runner.last_changed_paths(&task.id);
                        let mut api_risk = git::mergetx_risk::ApiRiskSignal::Clear;
                        if policy != SecondReview::Off && self.manage_git_worktrees {
                            let repo = worktree_path_opt.clone().or_else(|| repo_root_opt.clone());
                            let base = task.base_oid.clone();
                            let candidate = final_cand_oid.clone();
                            let bin = self.config.runtime.mergetx_bin.clone();
                            api_risk = tokio::task::spawn_blocking(move || {
                                frozen_api_risk(repo.as_deref(), &base, &candidate, bin.as_deref())
                            })
                            .await
                            .unwrap_or(git::mergetx_risk::ApiRiskSignal::Unavailable);
                            let mut store = self.store.lock().expect("store lock");
                            store.set_api_signal(&task.id, api_risk.as_str())?;
                        }
                        let trigger = match policy {
                            SecondReview::Off => None,
                            SecondReview::Always => Some("always".to_owned()),
                            SecondReview::KeyOnly => {
                                if self.manage_git_worktrees
                                    && (frozen_diff_stats.is_none() || has_binary_diff)
                                {
                                    Some("binary_or_missing_diff_stats".to_owned())
                                } else {
                                    let stats = frozen_diff_stats.clone().unwrap_or(DiffSummary {
                                        files: 0,
                                        added: 0,
                                        deleted: 0,
                                        net_lines: 0,
                                    });
                                    evaluate_second_review_trigger_with_api_risk(
                                        policy,
                                        &stats,
                                        &changed_paths,
                                        api_risk,
                                    )
                                }
                            }
                        };

                        // Risk must take priority over a generic file-count or
                        // size trigger, otherwise a large auth change could fall back.
                        let risk = crate::acceptance::matched_high_risk_path(&changed_paths)
                            .or_else(|| {
                                (api_risk != git::mergetx_risk::ApiRiskSignal::Clear)
                                    .then(|| api_risk.as_str().to_owned())
                            })
                            .or_else(|| {
                                (has_binary_diff
                                    || (self.manage_git_worktrees && frozen_diff_stats.is_none()))
                                .then(|| "binary_or_missing_diff_stats".to_owned())
                            });
                        let Some(trigger_reason) = risk.or(trigger) else {
                            let mut store = self.store.lock().expect("store lock");
                            let _ = try_transition(
                                &mut store,
                                &task.id,
                                revision,
                                ExecutionState::Ready,
                                if validation == Acceptance::Inconclusive {
                                    "manual_functional_review_required"
                                } else {
                                    "checks_passed"
                                },
                                Some(&final_cand_oid),
                                None,
                            )?;
                            return Ok(());
                        };

                        return self
                            .execute_second_review_gate(
                                &task,
                                revision,
                                worker,
                                &final_cand_oid,
                                &trigger_reason,
                                attempt_no + 1,
                                worktree_path_opt.or(repo_root_opt),
                                task_cancel,
                            )
                            .await;
                    }

                    let mut store = self.store.lock().expect("store lock");

                    if quality_repairs < quality_limit {
                        match store.transition_for_quality_repair(
                            &task.id,
                            revision,
                            "quality_repair_retry",
                            None,
                        ) {
                            Ok(snap) => {
                                revision = snap.revision;
                                quality_repairs = snap.quality_repairs;
                                session_id = Some(new_sid);
                                timeout_resume = false;
                                repair_feedback = acceptance
                                    .failure_feedback
                                    .or_else(|| Some("acceptance checks failed".to_owned()));
                                attempt_no += 1;
                                continue;
                            }
                            Err(
                                StoreError::CasConflict { .. }
                                | StoreError::InvalidTransition { .. },
                            ) => {
                                return Ok(());
                            }
                            Err(err) => return Err(err),
                        }
                    } else {
                        let _ = try_transition(
                            &mut store,
                            &task.id,
                            revision,
                            ExecutionState::NeedsBrain,
                            "quality_repair_limit_exceeded",
                            Some(&cand_oid),
                            None,
                        )?;
                        return Ok(());
                    }
                }
            }
        }
    }

    async fn run_validation(
        &self,
        task: &TaskRecord,
        candidate_oid: &str,
        budget: Duration,
        task_cancel: &CancellationToken,
    ) -> (AcceptanceOutcome, u64, bool) {
        if budget.is_zero() {
            return (AcceptanceOutcome::timed_out(None), 0, true);
        }

        let started = Instant::now();
        let cancel = task_cancel.child_token();
        let mut runner =
            self.acceptance_runner
                .run(task, Some(candidate_oid), budget, cancel.clone());
        let (outcome, timed_out) = match tokio::time::timeout(budget, &mut runner).await {
            Ok(outcome) => (outcome, false),
            Err(_) => {
                cancel.cancel();
                // Give the runner time to reap its checks and return their verdicts.
                let settled = tokio::time::timeout(Duration::from_secs(8), runner)
                    .await
                    .ok();
                (AcceptanceOutcome::timed_out(settled), true)
            }
        };
        (outcome, started.elapsed().as_millis() as u64, timed_out)
    }

    fn remaining_until_opt(&self, deadline: Option<chrono::DateTime<Utc>>) -> Duration {
        match deadline {
            Some(dt) => {
                let delta = dt - self.now_utc();
                delta.to_std().unwrap_or(Duration::ZERO)
            }
            None => Duration::from_secs(3600),
        }
    }

    fn attempt_limit(&self, task: &TaskRecord, worker: Worker) -> Duration {
        let explicit = task.brief.attempt_timeout_s;
        let seconds = match worker {
            Worker::Hydrogen => explicit.unwrap_or(self.config.runtime.attempt_timeout_s),
            Worker::Sol => {
                let wall = self.config.runtime.wall_timeout_s;
                explicit.map_or(wall, |limit| wall.min(limit))
            }
        };
        Duration::from_secs(seconds)
    }

    fn worker_effort(&self, task: &TaskRecord, worker: Worker) -> Option<(&str, &'static str)> {
        (worker == Worker::Sol).then(|| {
            let (effort, source) = self
                .config
                .workers
                .sol
                .resolve_effort(task.brief.effort, task.brief.kind.clone());
            (
                effort,
                match source {
                    crate::config::EffortSource::Brief => "brief",
                    crate::config::EffortSource::Kind => "kind",
                    crate::config::EffortSource::Default => "default",
                },
            )
        })
    }

    // An attempt may end locally before the executor is invoked. Keep that
    // time out of worker latencies, usage coverage and the provider breaker.
    async fn run_worker_attempt(
        &self,
        mut req: AttemptRequest,
        id: &str,
        revision: u64,
        review: bool,
    ) -> Result<Option<(AttemptOutcome, u64)>, StoreError> {
        let started_waiting = Instant::now();
        let queue_budget = if review {
            (req.timeout / 3).min(Duration::from_secs(30))
        } else {
            req.timeout
        };
        let permit = if req.worker == Worker::Hydrogen && !req.cancel.is_cancelled() {
            tokio::select! {
                biased;
                _ = req.cancel.cancelled() => None,
                permit = tokio::time::timeout(queue_budget, self.hydrogen_sem.acquire()) => permit.ok().and_then(Result::ok),
            }
        } else {
            None
        };
        let queued = started_waiting.elapsed();
        let now = self.now_utc();
        req.timeout = req
            .timeout
            .saturating_sub(queued)
            .min(self.remaining_until_opt(req.task.deadline_at));
        let canceled = req.cancel.is_cancelled();
        let expired = req.timeout.is_zero() || (req.worker == Worker::Hydrogen && permit.is_none());
        let wait_ms = queued.as_millis() as u64;
        let key = BreakerKey::for_worker(req.worker, &self.config);
        {
            let mut store = self.store.lock().expect("store lock");
            // Another request may have opened the circuit while we queued.
            let breaker = store.get_breaker(&key)?;
            let blocked = breaker.as_ref().is_some_and(|b| {
                b.state == "open"
                    || b.state == "half_open" && b.probe_lease_owner.as_deref() != Some(id)
            });
            let state = if canceled {
                "canceled"
            } else if blocked {
                "blocked"
            } else if expired {
                "timed_out"
            } else {
                "success"
            };
            let mut queued_entry = attempt_ledger(
                &req.task,
                (
                    req.worker,
                    if review {
                        "review_queue"
                    } else {
                        "execute_queue"
                    },
                ),
                now,
                wait_ms,
                state,
                None,
                None,
            );
            queued_entry.channel = "scheduler".into();
            if canceled || expired || blocked {
                store.release_probe_lease(&key, id, now)?;
                let deadline = self.remaining_until_opt(req.task.deadline_at).is_zero();
                let (to, reason) = if canceled {
                    (ExecutionState::Canceled, "user_canceled")
                } else if deadline {
                    (ExecutionState::TimedOut, "task_deadline_exceeded")
                } else if blocked {
                    let cause = if breaker.and_then(|b| b.last_failure_class)
                        == Some(FailureClass::PaymentRequired402)
                    {
                        "payment_circuit_open"
                    } else {
                        "circuit_open"
                    };
                    (ExecutionState::InfraExhausted, cause)
                } else {
                    (ExecutionState::InfraExhausted, "channel_queue_timeout")
                };
                store.finish_attempt_with_ledger(
                    id,
                    if blocked { "failed" } else { state },
                    reason,
                    None,
                    &queued_entry,
                )?;
                if !review || canceled || deadline {
                    let _ =
                        try_transition(&mut store, &req.task.id, revision, to, reason, None, None)?;
                }
                return Ok(None);
            }
            if wait_ms != 0 && req.worker == Worker::Hydrogen {
                store.record_ledger_entry(&queued_entry)?;
            }
        }
        // Admission and accounting use the same store mutex across worker lanes.
        // An in-flight request already consumes its reservation when peers arrive.
        let reservation = {
            let mut store = self.store.lock().expect("store lock");
            match budget::reserve(&mut store, &self.config, &req, id, review, now)? {
                Ok(reservation) => reservation,
                Err(cause) => {
                    store.release_probe_lease(&key, id, now)?;
                    let mut entry = attempt_ledger(
                        &req.task,
                        (req.worker, "budget_check"),
                        now,
                        0,
                        "blocked",
                        None,
                        None,
                    );
                    entry.channel = "scheduler".into();
                    store.finish_attempt_with_ledger(id, "failed", cause, None, &entry)?;
                    let _ = try_transition(
                        &mut store,
                        &req.task.id,
                        revision,
                        ExecutionState::NeedsBrain,
                        cause,
                        None,
                        None,
                    )?;
                    return Ok(None);
                }
            }
        };
        let result = self.run_admitted_worker(req, review).await;
        let settlement = reservation.map(|r| r.settle(&result.0));
        // Publish the outcome before releasing the Hydrogen slot. The next
        // waiter must see a circuit opened by this attempt on its recheck.
        {
            let mut store = self.store.lock().expect("store lock");
            let now = self.now_utc();
            if let Some(settled) = settlement {
                settled.save(&mut store)?;
            }
            match &result.0 {
                AttemptOutcome::Canceled { .. } => store.release_probe_lease(&key, id, now)?,
                AttemptOutcome::Completed { summary, .. }
                    if review && parse_review_verdict(summary).is_none() =>
                {
                    store.record_breaker_attempt_failure(
                        &key,
                        id,
                        FailureClass::ParseError,
                        None,
                        &self.config.breaker,
                        now,
                    )?;
                }
                AttemptOutcome::Completed { .. } => {
                    store.record_breaker_attempt_success(&key, id, now)?
                }
                AttemptOutcome::TimedOut { .. } => {
                    store.record_breaker_attempt_failure(
                        &key,
                        id,
                        FailureClass::Timeout,
                        None,
                        &self.config.breaker,
                        now,
                    )?;
                }
                AttemptOutcome::ChannelFault {
                    failure_class,
                    retry_after_s,
                    ..
                } => {
                    store.record_breaker_attempt_failure(
                        &key,
                        id,
                        *failure_class,
                        *retry_after_s,
                        &self.config.breaker,
                        now,
                    )?;
                }
            }
        }
        drop(permit);
        Ok(Some(result))
    }

    async fn run_admitted_worker(
        &self,
        mut req: AttemptRequest,
        review: bool,
    ) -> (AttemptOutcome, u64) {
        let started = Instant::now();
        let budget = req.timeout;
        let remaining = self.remaining_until_opt(req.task.deadline_at);
        let grace = if review {
            Duration::ZERO
        } else {
            Duration::from_secs(2)
        };
        let external_cancel = req.cancel.clone();
        req.cancel = external_cancel.child_token();
        let cancel = req.cancel.clone();
        let executor = Arc::clone(&self.worker_executor);
        let mut worker_task = JoinSet::new();
        worker_task.spawn(async move { executor.execute(req).await });

        let outcome = match tokio::time::timeout(budget + grace, worker_task.join_next()).await {
            Ok(Some(Ok(outcome))) => outcome,
            Ok(_) => AttemptOutcome::ChannelFault {
                failure_class: FailureClass::ExecutionError,
                detail: "worker execution task stopped unexpectedly".to_owned(),
                retry_after_s: None,
                usage: None,
            },
            Err(_) => {
                cancel.cancel();
                let cleanup = if review {
                    remaining
                        .saturating_sub(started.elapsed())
                        .min(Duration::from_millis(250))
                } else {
                    Duration::from_secs(8)
                };
                let outcome = tokio::time::timeout(cleanup, worker_task.join_next()).await;
                worker_task.shutdown().await;
                match outcome {
                    Ok(Some(Ok(outcome @ AttemptOutcome::TimedOut { .. }))) => outcome,
                    late => {
                        let (session_id, usage) = match late {
                            Ok(Some(Ok(AttemptOutcome::Canceled { session_id, usage }))) => {
                                (session_id, usage)
                            }
                            Ok(Some(Ok(AttemptOutcome::Completed {
                                session_id, usage, ..
                            }))) => (Some(session_id), usage),
                            Ok(Some(Ok(AttemptOutcome::ChannelFault { usage, .. }))) => {
                                (None, usage)
                            }
                            _ => (None, None),
                        };
                        if external_cancel.is_cancelled() {
                            AttemptOutcome::Canceled { session_id, usage }
                        } else {
                            AttemptOutcome::TimedOut {
                                kind: None,
                                session_id,
                                usage,
                            }
                        }
                    }
                }
            }
        };
        (outcome, started.elapsed().as_millis() as u64)
    }

    async fn reviewer_preflight(
        &self,
        task: &TaskRecord,
        revision: u64,
        worker: Worker,
        cancel: &CancellationToken,
    ) -> Result<bool, StoreError> {
        let started = Instant::now();
        let limit = self
            .remaining_until_opt(task.deadline_at)
            .min(Duration::from_millis(2500));
        let health = tokio::select! {
            biased;
            _ = cancel.cancelled()=>None,
            result = tokio::time::timeout(limit,self.health_checker.check(worker))=>result.ok(),
        };
        let failure = health.as_ref().and_then(|h| h.last_failure_class);
        let (state, reason) = if cancel.is_cancelled() {
            (ExecutionState::Canceled, "user_canceled")
        } else if self.remaining_until_opt(task.deadline_at).is_zero() {
            (ExecutionState::TimedOut, "task_deadline_exceeded")
        } else if health.is_some_and(|h| h.available) {
            let mut entry = attempt_ledger(
                task,
                (worker, "review_preflight"),
                self.now_utc(),
                started.elapsed().as_millis() as u64,
                "success",
                None,
                None,
            );
            entry.channel = "scheduler".into();
            self.store
                .lock()
                .expect("store lock")
                .record_ledger_entry(&entry)?;
            return Ok(true);
        } else {
            (ExecutionState::NeedsBrain, "reviewer_preflight_failed")
        };
        let mut entry = attempt_ledger(
            task,
            (worker, "review_preflight"),
            self.now_utc(),
            started.elapsed().as_millis() as u64,
            "blocked",
            failure,
            None,
        );
        entry.channel = "scheduler".into();
        let mut store = self.store.lock().expect("store lock");
        let _ = try_transition(
            &mut store,
            &task.id,
            revision,
            state,
            reason,
            None,
            Some(&entry),
        )?;
        Ok(false)
    }

    #[allow(clippy::too_many_arguments, clippy::too_many_lines)]
    async fn execute_second_review_gate(
        &self,
        task: &TaskRecord,
        mut revision: u64,
        author_worker: Worker,
        candidate_oid: &str,
        trigger: &str,
        review_attempt_no: u32,
        review_worktree: Option<PathBuf>,
        task_cancel: CancellationToken,
    ) -> Result<(), StoreError> {
        let reviewer_worker = match author_worker {
            Worker::Sol => Worker::Hydrogen,
            Worker::Hydrogen => Worker::Sol,
        };
        if independent_review_required(trigger)
            && !self
                .reviewer_preflight(task, revision, reviewer_worker, &task_cancel)
                .await?
        {
            return Ok(());
        }

        if let Some(gid) = &task.graph_id {
            let mut store = self.store.lock().expect("store lock");
            let edges = store.list_graph_edges(gid)?;
            for edge in edges
                .iter()
                .filter(|e| e.from_task_id == task.id && e.edge_kind == GraphEdgeKind::ReviewOf)
            {
                let review_node = store.get_task_record(&edge.to_task_id)?;
                if select_primary_worker(&review_node) == reviewer_worker
                    && !review_node.execution_state.is_terminal()
                {
                    store.set_second_review_meta(
                        &task.id,
                        &SecondReviewMeta {
                            trigger: trigger.to_owned(),
                            reviewer: reviewer_worker,
                            explicit_review_task_id: Some(review_node.id.clone()),
                            review_channel: None,
                        },
                    )?;
                    let _ = try_transition(
                        &mut store,
                        &task.id,
                        revision,
                        ExecutionState::Reviewing,
                        "awaiting_explicit_second_review",
                        Some(candidate_oid),
                        None,
                    )?;
                    return Ok(());
                }
            }
        }

        let mut diff_paths = BTreeMap::new();
        {
            let mut store = self.store.lock().expect("store lock");
            store.set_second_review_meta(
                &task.id,
                &SecondReviewMeta {
                    trigger: trigger.to_owned(),
                    reviewer: reviewer_worker,
                    explicit_review_task_id: None,
                    review_channel: None,
                },
            )?;
            revision = match try_transition(
                &mut store,
                &task.id,
                revision,
                ExecutionState::Reviewing,
                "second_review_in_progress",
                Some(candidate_oid),
                None,
            )? {
                Some(snap) => snap.revision,
                None => return Ok(()),
            };
            if let Ok(Some(diff_art)) = store.get_latest_task_artifact(&task.id, "diff") {
                diff_paths.insert(
                    "diff".to_owned(),
                    self.config.runtime.artifact_root.join(&diff_art.rel_path),
                );
            }
        }

        let primary_channel = match reviewer_worker {
            Worker::Hydrogen => "hydrogen",
            Worker::Sol => "sol",
        };
        let independent_required = independent_review_required(trigger);
        let can_fallback = reviewer_worker == Worker::Hydrogen && !independent_required;
        let primary_res = self
            .run_single_review_attempt(
                task,
                revision,
                candidate_oid,
                trigger,
                reviewer_worker,
                primary_channel,
                review_attempt_no,
                false,
                can_fallback,
                review_worktree.clone(),
                diff_paths.clone(),
                &task_cancel,
            )
            .await?;

        let (final_worker, final_channel, final_res) = match primary_res {
            ReviewAttemptResult::Settled => return Ok(()),
            ReviewAttemptResult::Completed {
                now_done,
                parsed: Some(rv),
                evidence_id,
            } => (
                reviewer_worker,
                primary_channel,
                ReviewAttemptResult::Completed {
                    now_done,
                    parsed: Some(rv),
                    evidence_id,
                },
            ),
            ReviewAttemptResult::Completed {
                now_done,
                parsed: None,
                evidence_id,
            } if !can_fallback => (
                reviewer_worker,
                primary_channel,
                ReviewAttemptResult::Completed {
                    now_done,
                    parsed: None,
                    evidence_id,
                },
            ),
            ReviewAttemptResult::Unavailable { now_done } if !can_fallback => (
                reviewer_worker,
                primary_channel,
                ReviewAttemptResult::Unavailable { now_done },
            ),
            ReviewAttemptResult::Completed { parsed: None, .. }
            | ReviewAttemptResult::Unavailable { .. } => {
                let fallback_res = self
                    .run_single_review_attempt(
                        task,
                        revision,
                        candidate_oid,
                        trigger,
                        Worker::Sol,
                        "sol_fallback",
                        review_attempt_no + 1,
                        true,
                        false,
                        review_worktree,
                        diff_paths,
                        &task_cancel,
                    )
                    .await?;
                match fallback_res {
                    ReviewAttemptResult::Settled => return Ok(()),
                    other => (Worker::Sol, "sol_fallback", other),
                }
            }
        };

        let mut store = self.store.lock().expect("store lock");
        match final_res {
            ReviewAttemptResult::Settled => Ok(()),
            ReviewAttemptResult::Completed {
                now_done,
                parsed,
                evidence_id,
            } => {
                let blockers_clear = parsed.as_ref().is_some_and(|review| review.blockers_clear);
                let (recorded_verdict, next_state, reason_code) = evaluate_review_evidence(
                    parsed,
                    candidate_oid,
                    independent_required,
                    final_worker != author_worker && evidence_id.is_some(),
                );
                let review_id = store.record_review_run_with_channel(
                    &task.id,
                    candidate_oid,
                    &task.base_oid,
                    final_worker,
                    recorded_verdict,
                    task.deadline_at.unwrap_or(now_done),
                    evidence_id.as_deref(),
                    Some(final_channel),
                )?;
                if recorded_verdict == "pass" && blockers_clear {
                    store.record_review_blockers_clear(&review_id)?;
                }
                let _ = try_transition(
                    &mut store,
                    &task.id,
                    revision,
                    next_state,
                    reason_code,
                    None,
                    None,
                )?;
                Ok(())
            }
            ReviewAttemptResult::Unavailable { now_done } => {
                store.record_review_run_with_channel(
                    &task.id,
                    candidate_oid,
                    &task.base_oid,
                    final_worker,
                    "inconclusive",
                    task.deadline_at.unwrap_or(now_done),
                    None,
                    Some(final_channel),
                )?;
                let _ = try_transition(
                    &mut store,
                    &task.id,
                    revision,
                    ExecutionState::NeedsBrain,
                    if independent_required {
                        "independent_review_required"
                    } else {
                        "second_review_unavailable"
                    },
                    None,
                    None,
                )?;
                Ok(())
            }
        }
    }

    #[allow(clippy::too_many_arguments, clippy::too_many_lines)]
    async fn run_single_review_attempt(
        &self,
        task: &TaskRecord,
        revision: u64,
        candidate_oid: &str,
        trigger: &str,
        reviewer_worker: Worker,
        review_channel: &'static str,
        review_attempt_no: u32,
        read_only_diagnosis: bool,
        reserve_fallback: bool,
        review_worktree: Option<PathBuf>,
        diff_paths: BTreeMap<String, PathBuf>,
        task_cancel: &CancellationToken,
    ) -> Result<ReviewAttemptResult, StoreError> {
        let remaining = self.remaining_until_opt(task.deadline_at);
        if remaining.is_zero() {
            let mut store = self.store.lock().expect("store lock");
            let _ = try_transition(
                &mut store,
                &task.id,
                revision,
                ExecutionState::TimedOut,
                "task_deadline_exceeded",
                None,
                None,
            )?;
            return Ok(ReviewAttemptResult::Settled);
        }

        let attempt_limit = self.attempt_limit(task, reviewer_worker);
        let reserve = if reserve_fallback {
            (remaining / 3).min(self.attempt_limit(task, Worker::Sol))
        } else {
            Duration::ZERO
        };
        let attempt_budget = attempt_limit.min(remaining.saturating_sub(reserve));
        let now_review = self.now_utc();
        let attempt_deadline = now_review
            + chrono::TimeDelta::from_std(attempt_budget)
                .unwrap_or_else(|_| chrono::TimeDelta::seconds(1));
        let breaker_key = BreakerKey::for_worker(reviewer_worker, &self.config);
        let mut review_task = task.clone();
        review_task.candidate_oid = Some(candidate_oid.to_owned());
        review_task.brief.access = Access::Read;
        review_task.brief.kind = "review".to_owned();
        review_task.brief.interaction_policy = Some(InteractionPolicy::NoPrompt);
        review_task.brief.allowed_globs = Vec::new();

        let (attempt_id, permit) = {
            let mut store = self.store.lock().expect("store lock");
            store.set_second_review_meta(
                &task.id,
                &SecondReviewMeta {
                    trigger: trigger.to_owned(),
                    reviewer: reviewer_worker,
                    explicit_review_task_id: None,
                    review_channel: Some(review_channel.to_owned()),
                },
            )?;
            let Some(attempt_id) = store.record_worker_attempt(
                &task.id,
                review_attempt_no,
                "review",
                reviewer_worker.as_str(),
                self.worker_effort(&review_task, reviewer_worker),
                attempt_deadline,
            )?
            else {
                return Ok(ReviewAttemptResult::Settled);
            };
            let permit = store.acquire_breaker_permit(
                &breaker_key,
                &attempt_id,
                attempt_budget.as_secs().saturating_add(15),
                now_review,
            )?;
            (attempt_id, permit)
        };

        if let Some(last_failure_class) = blocked_breaker_failure(&permit) {
            let now_done = self.now_utc();
            let mut store = self.store.lock().expect("store lock");
            store.finish_attempt_with_ledger(
                &attempt_id,
                "failed",
                if last_failure_class == Some(FailureClass::PaymentRequired402) {
                    "payment_circuit_open"
                } else {
                    "circuit_open"
                },
                None,
                &attempt_ledger(
                    task,
                    (reviewer_worker, "review"),
                    now_done,
                    0,
                    "blocked",
                    last_failure_class,
                    None,
                ),
            )?;
            return Ok(ReviewAttemptResult::Unavailable { now_done });
        }

        let blockers = if task.brief.auto_merge.is_some() {
            ",\"blockers\":[\"describe each blocking finding, or use an empty array\"]"
        } else {
            ""
        };
        review_task.brief.objective = format!(
            "Read-only second review via {review_channel} (trigger: {trigger}) for task {} candidate_oid {candidate_oid}. Return JSON {{\"verdict\":\"pass|changes_requested|inconclusive\",\"candidate_oid\":\"{candidate_oid}\"{blockers}}}.\nOriginal objective: {}",
            task.id, task.brief.objective
        );

        let req = AttemptRequest {
            task: review_task,
            attempt_no: review_attempt_no,
            worker: reviewer_worker,
            worktree_path: review_worktree,
            upstream_artifact_paths: diff_paths,
            read_only_diagnosis,
            resume_session_id: None,
            repair_feedback: None,
            timeout_resume: false,
            timeout: attempt_budget,
            cancel: task_cancel.child_token(),
        };

        let Some((outcome, duration_ms)) = self
            .run_worker_attempt(req, &attempt_id, revision, true)
            .await?
        else {
            return Ok(
                if task_cancel.is_cancelled()
                    || self.remaining_until_opt(task.deadline_at).is_zero()
                {
                    ReviewAttemptResult::Settled
                } else {
                    ReviewAttemptResult::Unavailable {
                        now_done: self.now_utc(),
                    }
                },
            );
        };

        match outcome {
            AttemptOutcome::Canceled { session_id, usage } => {
                let now_done = self.now_utc();
                let mut store = self.store.lock().expect("store lock");
                store.finish_attempt_with_ledger(
                    &attempt_id,
                    "canceled",
                    "user_canceled",
                    session_id.as_deref(),
                    &attempt_ledger(
                        task,
                        (reviewer_worker, "review"),
                        now_done,
                        duration_ms,
                        "canceled",
                        None,
                        usage,
                    ),
                )?;
                let _ = try_transition(
                    &mut store,
                    &task.id,
                    revision,
                    ExecutionState::Canceled,
                    "user_canceled",
                    None,
                    None,
                )?;
                Ok(ReviewAttemptResult::Settled)
            }
            AttemptOutcome::TimedOut {
                kind,
                session_id,
                usage,
            } => {
                let now_done = self.now_utc();
                let mut store = self.store.lock().expect("store lock");
                store.finish_attempt_with_ledger(
                    &attempt_id,
                    "timed_out",
                    timeout_reason(kind),
                    session_id.as_deref(),
                    &attempt_ledger(
                        task,
                        (reviewer_worker, "review"),
                        now_done,
                        duration_ms,
                        "failed",
                        Some(FailureClass::Timeout),
                        usage,
                    ),
                )?;
                if self.remaining_until_opt(task.deadline_at).is_zero()
                    || (!reserve_fallback
                        && kind != Some(CommandTimeout::Idle)
                        && remaining <= attempt_limit)
                {
                    let _ = try_transition(
                        &mut store,
                        &task.id,
                        revision,
                        ExecutionState::TimedOut,
                        "task_deadline_exceeded",
                        None,
                        None,
                    )?;
                    Ok(ReviewAttemptResult::Settled)
                } else {
                    Ok(ReviewAttemptResult::Unavailable { now_done })
                }
            }
            AttemptOutcome::ChannelFault {
                failure_class,
                usage,
                ..
            } => {
                let now_done = self.now_utc();
                let mut store = self.store.lock().expect("store lock");
                store.finish_attempt_with_ledger(
                    &attempt_id,
                    "failed",
                    failure_class.as_str(),
                    None,
                    &attempt_ledger(
                        task,
                        (reviewer_worker, "review"),
                        now_done,
                        duration_ms,
                        "failed",
                        Some(failure_class),
                        usage,
                    ),
                )?;
                Ok(ReviewAttemptResult::Unavailable { now_done })
            }
            AttemptOutcome::Completed {
                session_id: new_sid,
                summary,
                usage,
                ..
            } => {
                let now_done = self.now_utc();
                let mut store = self.store.lock().expect("store lock");
                let parsed = parse_review_verdict(&summary);
                let malformed = parsed.is_none();
                store.finish_attempt_with_ledger(
                    &attempt_id,
                    if malformed { "failed" } else { "completed" },
                    if malformed {
                        "parse_error"
                    } else {
                        "review_completed"
                    },
                    Some(&new_sid),
                    &attempt_ledger(
                        task,
                        (reviewer_worker, "review"),
                        now_done,
                        duration_ms,
                        if malformed { "failed" } else { "success" },
                        malformed.then_some(FailureClass::ParseError),
                        usage,
                    ),
                )?;

                let evidence_id = if !summary.is_empty() {
                    let rel_path = format!("{}/review_attempt_{review_attempt_no}.txt", task.id);
                    publish_artifact(
                        &mut store,
                        &self.config.runtime.artifact_root,
                        &task.id,
                        Some(&attempt_id),
                        "review_report",
                        &rel_path,
                        Some(candidate_oid),
                        summary.as_bytes(),
                    )
                    .ok()
                    .map(|p| p.id)
                } else {
                    None
                };

                Ok(ReviewAttemptResult::Completed {
                    now_done,
                    parsed,
                    evidence_id,
                })
            }
        }
    }

    fn complete_explicit_review_of_parents(
        &self,
        store: &mut Store,
        review_task: &TaskRecord,
        reviewer: Worker,
        summary: &str,
    ) -> Result<(), StoreError> {
        let Some(gid) = &review_task.graph_id else {
            return Ok(());
        };
        let edges = store.list_graph_edges(gid)?;
        let evidence_id = store
            .get_latest_task_artifact(&review_task.id, "report")?
            .map(|a| a.id);
        let parsed = parse_review_verdict(summary);
        let now = self.now_utc();

        for edge in edges
            .iter()
            .filter(|e| e.to_task_id == review_task.id && e.edge_kind == GraphEdgeKind::ReviewOf)
        {
            let parent = store.get_task_record(&edge.from_task_id)?;
            if parent.execution_state != ExecutionState::Reviewing {
                continue;
            }
            let Some(expected_oid) = parent.candidate_oid.as_deref() else {
                continue;
            };
            let required = store
                .get_second_review_meta(&parent.id)?
                .is_some_and(|m| independent_review_required(&m.trigger));
            let (recorded_verdict, next_state, reason_code) = evaluate_review_evidence(
                parsed.clone(),
                expected_oid,
                required,
                reviewer != select_primary_worker(&parent) && evidence_id.is_some(),
            );
            store.record_review_run(
                &parent.id,
                expected_oid,
                &parent.base_oid,
                reviewer,
                recorded_verdict,
                parent.deadline_at.unwrap_or(now),
                evidence_id.as_deref(),
            )?;
            let _ = try_transition(
                store,
                &parent.id,
                parent.revision,
                next_state,
                reason_code,
                None,
                None,
            )?;
        }
        Ok(())
    }

    fn reconcile_failed_review_of_parents(
        &self,
        store: &mut Store,
        graph_id: &str,
        review_task_id: &str,
    ) -> Result<(), StoreError> {
        let review_task = store.get_task_record(review_task_id)?;
        if review_task.execution_state == ExecutionState::Ready {
            return Ok(());
        }
        let edges = store.list_graph_edges(graph_id)?;
        let reviewer = select_primary_worker(&review_task);
        let now = self.now_utc();
        for edge in edges
            .iter()
            .filter(|e| e.to_task_id == review_task_id && e.edge_kind == GraphEdgeKind::ReviewOf)
        {
            let parent = store.get_task_record(&edge.from_task_id)?;
            if parent.execution_state != ExecutionState::Reviewing {
                continue;
            }
            let expected_oid = parent.candidate_oid.as_deref().unwrap_or(&parent.base_oid);
            if store.get_latest_review_run(&parent.id)?.is_none() {
                store.record_review_run(
                    &parent.id,
                    expected_oid,
                    &parent.base_oid,
                    reviewer,
                    "inconclusive",
                    parent.deadline_at.unwrap_or(now),
                    None,
                )?;
            }
            let _ = try_transition(
                store,
                &parent.id,
                parent.revision,
                ExecutionState::NeedsBrain,
                "second_review_failed",
                None,
                None,
            )?;
        }
        Ok(())
    }
}

struct LeaseGuard {
    store: Arc<Mutex<Store>>,
    artifact_ids: Vec<String>,
    worktree_task_ids: Vec<String>,
}

impl LeaseGuard {
    fn new(store: Arc<Mutex<Store>>) -> Self {
        Self {
            store,
            artifact_ids: Vec::new(),
            worktree_task_ids: Vec::new(),
        }
    }

    fn release(mut self) {
        self.release_inner();
    }

    fn release_inner(&mut self) {
        let artifact_ids = std::mem::take(&mut self.artifact_ids);
        let worktree_task_ids = std::mem::take(&mut self.worktree_task_ids);
        if artifact_ids.is_empty() && worktree_task_ids.is_empty() {
            return;
        }
        if let Ok(mut store) = self.store.lock() {
            for art_id in &artifact_ids {
                let _ = store.release_artifact_lease(art_id);
            }
            for wt_task_id in &worktree_task_ids {
                let _ = store.release_worktree_lease(wt_task_id);
            }
        }
    }
}

impl Drop for LeaseGuard {
    fn drop(&mut self) {
        self.release_inner();
    }
}

enum ReviewAttemptResult {
    Settled,
    Unavailable {
        now_done: DateTime<Utc>,
    },
    Completed {
        now_done: DateTime<Utc>,
        parsed: Option<crate::acceptance::ParsedReviewVerdict>,
        evidence_id: Option<String>,
    },
}

fn independent_review_required(trigger: &str) -> bool {
    trigger.starts_with("high_risk_")
        || matches!(
            trigger,
            "public_api_changed"
                | "api_unknown"
                | "api_signal_unavailable"
                | "binary_or_missing_diff_stats"
        )
}

fn evaluate_review_evidence(
    parsed: Option<crate::acceptance::ParsedReviewVerdict>,
    oid: &str,
    independent_required: bool,
    evidence: bool,
) -> (&'static str, ExecutionState, &'static str) {
    let verdict = evaluate_parsed_review(parsed, oid);
    if independent_required && verdict.0 == "pass" && !evidence {
        (
            "inconclusive",
            ExecutionState::NeedsBrain,
            "review_evidence_missing",
        )
    } else {
        verdict
    }
}

fn evaluate_parsed_review(
    parsed: Option<crate::acceptance::ParsedReviewVerdict>,
    expected_oid: &str,
) -> (&'static str, ExecutionState, &'static str) {
    let Some(rv) = parsed else {
        return (
            "inconclusive",
            ExecutionState::NeedsBrain,
            "second_review_inconclusive",
        );
    };
    if rv.verdict == "inconclusive" && rv.candidate_oid.is_none() {
        return (
            "inconclusive",
            ExecutionState::NeedsBrain,
            "second_review_inconclusive",
        );
    }
    if rv.candidate_oid.as_deref() != Some(expected_oid) {
        return (
            "oid_mismatch",
            ExecutionState::NeedsBrain,
            "second_review_oid_mismatch",
        );
    }
    match rv.verdict.as_str() {
        "pass" => (
            "pass",
            ExecutionState::Ready,
            "checks_and_second_review_passed",
        ),
        "changes_requested" => (
            "changes_requested",
            ExecutionState::NeedsBrain,
            "second_review_changes_requested",
        ),
        _ => (
            "inconclusive",
            ExecutionState::NeedsBrain,
            "second_review_inconclusive",
        ),
    }
}

fn select_primary_worker(task: &TaskRecord) -> Worker {
    match task.brief.access {
        crate::domain::Access::Read => Worker::Hydrogen,
        crate::domain::Access::Write => Worker::Sol,
    }
}

fn blocked_breaker_failure(permit: &BreakerPermit) -> Option<Option<FailureClass>> {
    match permit {
        BreakerPermit::Open {
            last_failure_class, ..
        } => Some(*last_failure_class),
        BreakerPermit::ProbeInProgress { .. } => Some(None),
        BreakerPermit::Closed | BreakerPermit::HalfOpenProbe => None,
    }
}

fn timeout_reason(kind: Option<CommandTimeout>) -> &'static str {
    match kind {
        Some(CommandTimeout::Idle) => "idle_timeout",
        Some(CommandTimeout::Wall) => "wall_timeout",
        None => "attempt_timeout",
    }
}

fn failure_execution_state(failure: FailureClass) -> ExecutionState {
    if failure == FailureClass::ApprovalBlocked {
        ExecutionState::NeedsBrain
    } else {
        ExecutionState::InfraExhausted
    }
}

fn attempt_ledger(
    task: &TaskRecord,
    (worker, stage): (Worker, &str),
    occurred_at: DateTime<Utc>,
    duration_ms: u64,
    outcome: &str,
    failure_class: Option<FailureClass>,
    usage: Option<WorkerUsage>,
) -> NewLedgerEntry {
    let usage = usage.unwrap_or_default();
    NewLedgerEntry {
        object_type: "task".to_owned(),
        object_id: task.id.clone(),
        repo_id: task.repo_id.clone(),
        occurred_at,
        channel: worker.as_str().to_owned(),
        stage: stage.to_owned(),
        outcome: outcome.to_owned(),
        failure_class,
        duration_ms,
        input_tokens: usage.input_tokens,
        cached_input_tokens: usage.cached_input_tokens,
        output_tokens: usage.output_tokens,
        reasoning_tokens: usage.reasoning_tokens,
        cost_usd: usage.cost_usd,
    }
}

fn try_transition(
    store: &mut Store,
    task_id: &str,
    expected_revision: u64,
    to_state: ExecutionState,
    reason_code: &str,
    candidate_oid: Option<&str>,
    ledger_entry: Option<&NewLedgerEntry>,
) -> Result<Option<crate::store::TaskSnapshot>, StoreError> {
    match store.transition_execution_state(
        task_id,
        expected_revision,
        to_state,
        reason_code,
        candidate_oid,
        ledger_entry,
    ) {
        Ok(snap) => Ok(Some(snap)),
        Err(StoreError::CasConflict { .. } | StoreError::InvalidTransition { .. }) => Ok(None),
        Err(err) => Err(err),
    }
}

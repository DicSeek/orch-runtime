pub mod path_mutex;

use std::{
    collections::{BTreeMap, HashMap, VecDeque},
    future::Future,
    path::PathBuf,
    pin::Pin,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, Mutex,
    },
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
    acceptance::{evaluate_second_review_trigger, parse_review_verdict},
    artifacts::{publish_artifact, resolve_upstream_artifacts},
    config::Config,
    domain::{
        Acceptance, Access, CleanupAction, CleanupState, DiffSummary, ExecutionState, FailureClass,
        FinalizeAction, InteractionPolicy, SecondReview, Worker,
    },
    git,
    store::{
        BreakerKey, BreakerPermit, GraphDecisionBinding, GraphEdgeKind, GraphRecord,
        NewLedgerEntry, RecoveryReport, SecondReviewMeta, Store, StoreError, TaskRecord,
    },
};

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
    pub timeout: Duration,
    pub cancel: CancellationToken,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct WorkerUsage {
    pub input_tokens: Option<u64>,
    pub output_tokens: Option<u64>,
    pub cost_usd: Option<f64>,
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
    },
    Canceled,
    TimedOut,
}

#[derive(Clone, Debug)]
pub struct AcceptanceOutcome {
    pub passed: bool,
    pub checks_summary: BTreeMap<String, String>,
    pub failure_feedback: Option<String>,
    pub diff_stats: Option<DiffSummary>,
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
                    _ = req.cancel.cancelled() => return AttemptOutcome::Canceled,
                    _ = tokio::time::sleep(d) => {}
                }
            } else if req.cancel.is_cancelled() {
                return AttemptOutcome::Canceled;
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
                    output_tokens: Some(45),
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
        let poll_interval = Duration::from_millis(self.config.runtime.wait_interval_ms.max(50));
        let defaults = self.config.runtime.task_defaults();
        let sol_limit = self.config.runtime.sol_max_parallel.max(1) as usize;
        let hyd_limit = self.config.workers.hydrogen.max_parallel.max(1) as usize;

        let mut in_flight: JoinSet<(String, Worker)> = JoinSet::new();
        let mut active_sol: usize = 0;
        let mut active_hyd: usize = 0;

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
                let _ = store.set_heartbeat("running", now);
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

        if let Some(gid) = &graph_id {
            let mut store = self.store.lock().expect("store lock");
            self.reconcile_failed_review_of_parents(&mut store, gid, &task_id)?;
            let _ = store.propagate_skipped_dependents(gid)?;
            let _ = store.refresh_graph_state(gid)?;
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
        let mut current_worker = select_primary_worker(&task);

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
                    store.update_task_base_oid(&task.id, &parent_cand)?;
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

        let (repo_root_opt, worktree_path_opt) = if self.manage_git_worktrees {
            let Some(repo_cfg) = self.config.repos.get(&task.repo_id).cloned() else {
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

            let existing_wt = if task.brief.access == Access::Write {
                let store = self.store.lock().expect("store lock");
                store.get_task_worktree(&task.id)?
            } else {
                None
            };

            let should_resolve_base =
                (task.brief.access == Access::Write && !has_base_from && existing_wt.is_none())
                    || !git::is_valid_oid(&task.base_oid)
                    || task.base_oid == "0000000000000000000000000000000000000000";

            if should_resolve_base {
                match git::resolve_oid(&repo_cfg.root, &repo_cfg.target_ref).await {
                    Ok(oid) => {
                        let mut store = self.store.lock().expect("store lock");
                        store.update_task_base_oid(&task.id, &oid)?;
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

            let wt_path = if task.brief.access == Access::Write {
                if let Some(wt) = existing_wt {
                    PathBuf::from(wt.root_path)
                } else {
                    match git::git_add_task_worktree(
                        &repo_cfg.root,
                        &self.config.runtime.worktree_root,
                        &task.id,
                        &task.base_oid,
                    )
                    .await
                    {
                        Ok((branch_name, path)) => {
                            let mut store = self.store.lock().expect("store lock");
                            store.register_worktree(
                                &task.id,
                                &task.repo_id,
                                &branch_name,
                                &path,
                                &task.base_oid,
                            )?;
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

            (Some(repo_cfg.root), Some(wt_path))
        } else {
            (None, inherited_ro_worktree)
        };

        let mut attempt_no: u32 = 1;
        let mut session_id: Option<String> = None;
        let mut repair_feedback: Option<String> = None;
        let mut degraded_to_hydrogen = false;
        let mut quality_repairs = task.quality_repairs;
        let quality_limit = self
            .config
            .runtime
            .quality_repair_limit
            .min(crate::domain::MAX_QUALITY_REPAIRS);
        let interaction_policy = task
            .brief
            .interaction_policy
            .unwrap_or(self.config.runtime.interaction_policy);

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

            let attempt_timeout_s = task
                .brief
                .attempt_timeout_s
                .unwrap_or(self.config.runtime.attempt_timeout_s);
            let attempt_budget = Duration::from_secs(attempt_timeout_s).min(remaining);
            let now_attempt = self.now_utc();
            let attempt_deadline = now_attempt
                + chrono::TimeDelta::from_std(attempt_budget)
                    .unwrap_or_else(|_| chrono::TimeDelta::seconds(1));

            let breaker_key = BreakerKey::for_worker(current_worker, &self.config);
            let (attempt_id, breaker_permit) = {
                let mut store = self.store.lock().expect("store lock");
                let attempt_id = store.record_active_attempt(
                    &task.id,
                    attempt_no,
                    "execute",
                    current_worker.as_str(),
                    attempt_deadline,
                )?;
                let permit = store.acquire_breaker_permit(
                    &breaker_key,
                    &attempt_id,
                    attempt_timeout_s.saturating_add(15),
                    now_attempt,
                )?;
                (attempt_id, permit)
            };

            match breaker_permit {
                BreakerPermit::Open {
                    last_failure_class, ..
                } => {
                    {
                        let mut store = self.store.lock().expect("store lock");
                        store.finish_attempt(
                            &attempt_id,
                            "failed",
                            last_failure_class,
                            Some("circuit_open"),
                            None,
                        )?;
                        store.record_ledger_entry(&NewLedgerEntry {
                            object_type: "task".to_owned(),
                            object_id: task.id.clone(),
                            repo_id: task.repo_id.clone(),
                            occurred_at: self.now_utc(),
                            channel: current_worker.as_str().to_owned(),
                            stage: "execute".to_owned(),
                            outcome: "failed".to_owned(),
                            failure_class: last_failure_class,
                            duration_ms: 0,
                            input_tokens: None,
                            output_tokens: None,
                            cost_usd: None,
                        })?;
                    }
                    if current_worker == Worker::Sol
                        && !degraded_to_hydrogen
                        && self.is_hydrogen_available().await
                    {
                        degraded_to_hydrogen = true;
                        current_worker = Worker::Hydrogen;
                        session_id = None;
                        repair_feedback = Some("Sol circuit_open".to_owned());
                        attempt_no += 1;
                        continue;
                    }
                    let mut store = self.store.lock().expect("store lock");
                    let reason = last_failure_class
                        .map(FailureClass::as_str)
                        .unwrap_or("circuit_open");
                    let _ = try_transition(
                        &mut store,
                        &task.id,
                        revision,
                        ExecutionState::NeedsBrain,
                        reason,
                        None,
                        None,
                    )?;
                    return Ok(());
                }
                BreakerPermit::ProbeInProgress { .. } => {
                    {
                        let mut store = self.store.lock().expect("store lock");
                        store.finish_attempt(
                            &attempt_id,
                            "failed",
                            None,
                            Some("circuit_open"),
                            None,
                        )?;
                        store.record_ledger_entry(&NewLedgerEntry {
                            object_type: "task".to_owned(),
                            object_id: task.id.clone(),
                            repo_id: task.repo_id.clone(),
                            occurred_at: self.now_utc(),
                            channel: current_worker.as_str().to_owned(),
                            stage: "execute".to_owned(),
                            outcome: "failed".to_owned(),
                            failure_class: None,
                            duration_ms: 0,
                            input_tokens: None,
                            output_tokens: None,
                            cost_usd: None,
                        })?;
                    }
                    if current_worker == Worker::Sol
                        && !degraded_to_hydrogen
                        && self.is_hydrogen_available().await
                    {
                        degraded_to_hydrogen = true;
                        current_worker = Worker::Hydrogen;
                        session_id = None;
                        repair_feedback = Some("Sol circuit_open".to_owned());
                        attempt_no += 1;
                        continue;
                    }
                    let mut store = self.store.lock().expect("store lock");
                    let _ = try_transition(
                        &mut store,
                        &task.id,
                        revision,
                        ExecutionState::NeedsBrain,
                        "circuit_open",
                        None,
                        None,
                    )?;
                    return Ok(());
                }
                BreakerPermit::Closed | BreakerPermit::HalfOpenProbe => {}
            }

            let read_only_diagnosis = degraded_to_hydrogen
                && task.brief.access == crate::domain::Access::Write
                && interaction_policy == InteractionPolicy::NoPrompt;

            let attempt_worktree = if read_only_diagnosis {
                repo_root_opt.clone()
            } else {
                worktree_path_opt.clone()
            };

            let attempt_cancel = task_cancel.child_token();
            let req = AttemptRequest {
                task: task.clone(),
                attempt_no,
                worker: current_worker,
                worktree_path: attempt_worktree,
                upstream_artifact_paths: upstream_artifact_paths.clone(),
                read_only_diagnosis,
                resume_session_id: session_id.clone(),
                repair_feedback: repair_feedback.clone(),
                timeout: attempt_budget,
                cancel: attempt_cancel.clone(),
            };

            let _hyd_permit = if current_worker == Worker::Hydrogen {
                Some(self.hydrogen_sem.acquire().await.expect("hydrogen sem"))
            } else {
                None
            };

            let started = Instant::now();
            let timed_out_by_watchdog = Arc::new(AtomicBool::new(false));
            let watchdog_flag = Arc::clone(&timed_out_by_watchdog);
            let watchdog_cancel = attempt_cancel.clone();
            let watchdog = tokio::spawn(async move {
                tokio::time::sleep(attempt_budget + Duration::from_secs(2)).await;
                watchdog_flag.store(true, Ordering::SeqCst);
                watchdog_cancel.cancel();
            });
            let outer_grace = attempt_budget + Duration::from_secs(10);
            let outcome =
                match tokio::time::timeout(outer_grace, self.worker_executor.execute(req)).await {
                    Ok(out) => {
                        if timed_out_by_watchdog.load(Ordering::SeqCst)
                            && matches!(out, AttemptOutcome::Canceled)
                        {
                            AttemptOutcome::TimedOut
                        } else {
                            out
                        }
                    }
                    Err(_) => AttemptOutcome::TimedOut,
                };
            watchdog.abort();
            let duration_ms = started.elapsed().as_millis() as u64;

            match outcome {
                AttemptOutcome::Canceled => {
                    let mut store = self.store.lock().expect("store lock");
                    if breaker_permit == BreakerPermit::HalfOpenProbe {
                        let _ =
                            store.release_probe_lease(&breaker_key, &attempt_id, self.now_utc());
                    }
                    store.finish_attempt(
                        &attempt_id,
                        "canceled",
                        None,
                        Some("user_canceled"),
                        None,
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
                    return Ok(());
                }
                AttemptOutcome::TimedOut => {
                    {
                        let now_done = self.now_utc();
                        let mut store = self.store.lock().expect("store lock");
                        let _ = store.record_breaker_failure(
                            &breaker_key,
                            FailureClass::Timeout,
                            None,
                            &self.config.breaker,
                            now_done,
                        )?;
                        store.finish_attempt(
                            &attempt_id,
                            "timed_out",
                            Some(FailureClass::Timeout),
                            Some("attempt_timeout"),
                            None,
                        )?;
                        store.record_ledger_entry(&NewLedgerEntry {
                            object_type: "task".to_owned(),
                            object_id: task.id.clone(),
                            repo_id: task.repo_id.clone(),
                            occurred_at: now_done,
                            channel: current_worker.as_str().to_owned(),
                            stage: "execute".to_owned(),
                            outcome: "failed".to_owned(),
                            failure_class: Some(FailureClass::Timeout),
                            duration_ms,
                            input_tokens: None,
                            output_tokens: None,
                            cost_usd: None,
                        })?;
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
                    if current_worker == Worker::Sol
                        && !degraded_to_hydrogen
                        && self.is_hydrogen_available().await
                    {
                        degraded_to_hydrogen = true;
                        current_worker = Worker::Hydrogen;
                        session_id = None;
                        repair_feedback = Some("Sol attempt timed out".to_owned());
                        attempt_no += 1;
                        continue;
                    }
                    let mut store = self.store.lock().expect("store lock");
                    let _ = try_transition(
                        &mut store,
                        &task.id,
                        revision,
                        ExecutionState::NeedsBrain,
                        "attempt_timeout",
                        None,
                        None,
                    )?;
                    return Ok(());
                }
                AttemptOutcome::ChannelFault {
                    failure_class,
                    detail,
                    retry_after_s,
                } => {
                    {
                        let now_done = self.now_utc();
                        let mut store = self.store.lock().expect("store lock");
                        let _ = store.record_breaker_failure(
                            &breaker_key,
                            failure_class,
                            retry_after_s,
                            &self.config.breaker,
                            now_done,
                        )?;
                        store.finish_attempt(
                            &attempt_id,
                            "failed",
                            Some(failure_class),
                            Some(failure_class.as_str()),
                            None,
                        )?;
                        store.record_ledger_entry(&NewLedgerEntry {
                            object_type: "task".to_owned(),
                            object_id: task.id.clone(),
                            repo_id: task.repo_id.clone(),
                            occurred_at: now_done,
                            channel: current_worker.as_str().to_owned(),
                            stage: "execute".to_owned(),
                            outcome: "failed".to_owned(),
                            failure_class: Some(failure_class),
                            duration_ms,
                            input_tokens: None,
                            output_tokens: None,
                            cost_usd: None,
                        })?;
                    }

                    if current_worker == Worker::Sol
                        && !degraded_to_hydrogen
                        && self.is_hydrogen_available().await
                    {
                        degraded_to_hydrogen = true;
                        current_worker = Worker::Hydrogen;
                        session_id = None;
                        repair_feedback = Some(format!(
                            "Sol channel fault ({}): {}",
                            failure_class.as_str(),
                            detail
                        ));
                        attempt_no += 1;
                        continue;
                    }

                    let mut store = self.store.lock().expect("store lock");
                    let _ = try_transition(
                        &mut store,
                        &task.id,
                        revision,
                        ExecutionState::NeedsBrain,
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
                    let cand_oid = candidate_oid
                        .clone()
                        .unwrap_or_else(|| task.base_oid.clone());
                    let model_name = match current_worker {
                        Worker::Sol => self.config.workers.sol.model.as_str(),
                        Worker::Hydrogen => "gemini-4-hydrogen",
                    };

                    {
                        let now_done = self.now_utc();
                        let mut store = self.store.lock().expect("store lock");
                        store.record_breaker_success(&breaker_key, now_done)?;
                        store.finish_attempt(
                            &attempt_id,
                            "completed",
                            None,
                            Some("worker_completed"),
                            Some(&new_sid),
                        )?;
                        store.upsert_worker_session(
                            &task.id,
                            current_worker,
                            model_name,
                            &new_sid,
                        )?;
                        store.record_ledger_entry(&NewLedgerEntry {
                            object_type: "task".to_owned(),
                            object_id: task.id.clone(),
                            repo_id: task.repo_id.clone(),
                            occurred_at: now_done,
                            channel: current_worker.as_str().to_owned(),
                            stage: "execute".to_owned(),
                            outcome: if degraded_to_hydrogen {
                                "degraded".to_owned()
                            } else {
                                "success".to_owned()
                            },
                            failure_class: None,
                            duration_ms,
                            input_tokens: usage.as_ref().and_then(|u| u.input_tokens),
                            output_tokens: usage.as_ref().and_then(|u| u.output_tokens),
                            cost_usd: usage.as_ref().and_then(|u| u.cost_usd),
                        })?;

                        if read_only_diagnosis {
                            let rel_path = format!("{}/diagnosis_attempt_{attempt_no}.md", task.id);
                            let _ = publish_artifact(
                                &mut store,
                                &self.config.runtime.artifact_root,
                                &task.id,
                                Some(&attempt_id),
                                "diagnosis",
                                &rel_path,
                                None,
                                summary.as_bytes(),
                            );
                            store.record_task_acceptance(&task.id, Acceptance::NotRun, None)?;
                            let _ = try_transition(
                                &mut store,
                                &task.id,
                                revision,
                                ExecutionState::NeedsBrain,
                                "sol_degraded_to_hydrogen_diagnosis",
                                None,
                                None,
                            )?;
                            return Ok(());
                        }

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

                        revision = match try_transition(
                            &mut store,
                            &task.id,
                            revision,
                            ExecutionState::Verifying,
                            "verifying_candidate",
                            Some(&cand_oid),
                            None,
                        )? {
                            Some(snap) => {
                                task.candidate_oid = snap.candidate_oid.clone();
                                snap.revision
                            }
                            None => return Ok(()),
                        };
                    }

                    let verify_remaining = self.remaining_until_opt(task.deadline_at);
                    if verify_remaining.is_zero() {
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

                    let val_budget = Duration::from_secs(self.config.runtime.validator_timeout_s)
                        .min(verify_remaining);
                    let verify_started = Instant::now();
                    let acceptance = match tokio::time::timeout(
                        val_budget,
                        self.acceptance_runner.run(
                            &task,
                            Some(&cand_oid),
                            val_budget,
                            task_cancel.clone(),
                        ),
                    )
                    .await
                    {
                        Ok(res) => res,
                        Err(_) => AcceptanceOutcome {
                            passed: false,
                            checks_summary: BTreeMap::from([(
                                "validator".to_owned(),
                                "timeout".to_owned(),
                            )]),
                            failure_feedback: Some("acceptance validator timed out".to_owned()),
                            diff_stats: diff_stats.clone(),
                        },
                    };
                    let verify_ms = verify_started.elapsed().as_millis() as u64;

                    let final_diff = acceptance.diff_stats.clone().or(diff_stats);
                    {
                        let mut store = self.store.lock().expect("store lock");
                        for (check_id, verdict) in &acceptance.checks_summary {
                            store.record_check_run(
                                &task.id,
                                &cand_oid,
                                &task.base_oid,
                                check_id,
                                verdict,
                                task.deadline_at.unwrap_or_else(|| self.now_utc()),
                                None,
                            )?;
                        }
                        store.record_task_acceptance(
                            &task.id,
                            if acceptance.passed {
                                Acceptance::Pass
                            } else {
                                Acceptance::Fail
                            },
                            final_diff.as_ref(),
                        )?;
                        store.record_ledger_entry(&NewLedgerEntry {
                            object_type: "task".to_owned(),
                            object_id: task.id.clone(),
                            repo_id: task.repo_id.clone(),
                            occurred_at: self.now_utc(),
                            channel: "validator".to_owned(),
                            stage: "verify".to_owned(),
                            outcome: if acceptance.passed {
                                "success".to_owned()
                            } else {
                                "failed".to_owned()
                            },
                            failure_class: None,
                            duration_ms: verify_ms,
                            input_tokens: None,
                            output_tokens: None,
                            cost_usd: None,
                        })?;
                    }

                    if acceptance.passed {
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
                                            Acceptance::Pass,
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
                                &mut store,
                                &task,
                                current_worker,
                                &summary,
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
                                    evaluate_second_review_trigger(policy, &stats, &changed_paths)
                                }
                            }
                        };

                        let Some(trigger_reason) = trigger else {
                            let mut store = self.store.lock().expect("store lock");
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
                        };

                        return self
                            .execute_second_review_gate(
                                &task,
                                revision,
                                current_worker,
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

    fn remaining_until_opt(&self, deadline: Option<chrono::DateTime<Utc>>) -> Duration {
        match deadline {
            Some(dt) => {
                let delta = dt - self.now_utc();
                delta.to_std().unwrap_or(Duration::ZERO)
            }
            None => Duration::from_secs(3600),
        }
    }

    async fn is_hydrogen_available(&self) -> bool {
        let h_status = self.health_checker.check(Worker::Hydrogen).await;
        if !h_status.available {
            return false;
        }
        let now = self.now_utc();
        let key = BreakerKey::for_worker(Worker::Hydrogen, &self.config);
        let store = self.store.lock().expect("store lock");
        !matches!(
            store.get_breaker(&key),
            Ok(Some(b)) if b.state == "open" && b.open_until.is_some_and(|u| now < u)
        )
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
            return Ok(());
        }

        let attempt_timeout_s = task
            .brief
            .attempt_timeout_s
            .unwrap_or(self.config.runtime.attempt_timeout_s);
        let attempt_budget = Duration::from_secs(attempt_timeout_s).min(remaining);
        let now_review = self.now_utc();
        let attempt_deadline = now_review
            + chrono::TimeDelta::from_std(attempt_budget)
                .unwrap_or_else(|_| chrono::TimeDelta::seconds(1));
        let breaker_key = BreakerKey::for_worker(reviewer_worker, &self.config);

        let (attempt_id, permit) = {
            let mut store = self.store.lock().expect("store lock");
            let attempt_id = store.record_active_attempt(
                &task.id,
                review_attempt_no,
                "review",
                reviewer_worker.as_str(),
                attempt_deadline,
            )?;
            let permit = store.acquire_breaker_permit(
                &breaker_key,
                &attempt_id,
                attempt_timeout_s.saturating_add(15),
                now_review,
            )?;
            (attempt_id, permit)
        };

        if matches!(
            permit,
            BreakerPermit::Open { .. } | BreakerPermit::ProbeInProgress { .. }
        ) {
            let last_failure_class = match permit {
                BreakerPermit::Open {
                    last_failure_class, ..
                } => last_failure_class,
                _ => None,
            };
            let mut store = self.store.lock().expect("store lock");
            store.finish_attempt(
                &attempt_id,
                "failed",
                last_failure_class,
                Some("circuit_open"),
                None,
            )?;
            store.record_ledger_entry(&NewLedgerEntry {
                object_type: "task".to_owned(),
                object_id: task.id.clone(),
                repo_id: task.repo_id.clone(),
                occurred_at: self.now_utc(),
                channel: reviewer_worker.as_str().to_owned(),
                stage: "review".to_owned(),
                outcome: "failed".to_owned(),
                failure_class: last_failure_class,
                duration_ms: 0,
                input_tokens: None,
                output_tokens: None,
                cost_usd: None,
            })?;
            store.record_review_run(
                &task.id,
                candidate_oid,
                &task.base_oid,
                reviewer_worker,
                "inconclusive",
                task.deadline_at.unwrap_or_else(|| self.now_utc()),
                None,
            )?;
            let _ = try_transition(
                &mut store,
                &task.id,
                revision,
                ExecutionState::NeedsBrain,
                "second_review_unavailable",
                None,
                None,
            )?;
            return Ok(());
        }

        let mut review_task = task.clone();
        review_task.candidate_oid = Some(candidate_oid.to_owned());
        review_task.brief.access = Access::Read;
        review_task.brief.kind = "review".to_owned();
        review_task.brief.interaction_policy = Some(InteractionPolicy::NoPrompt);
        review_task.brief.allowed_globs = Vec::new();
        review_task.brief.objective = format!(
            "Heterogeneous read-only second review (trigger: {trigger}) for task {} candidate_oid {candidate_oid}. Return JSON {{\"verdict\":\"pass|changes_requested|inconclusive\",\"candidate_oid\":\"{candidate_oid}\"}}.\nOriginal objective: {}",
            task.id, task.brief.objective
        );

        let attempt_cancel = task_cancel.child_token();
        let req = AttemptRequest {
            task: review_task,
            attempt_no: review_attempt_no,
            worker: reviewer_worker,
            worktree_path: review_worktree,
            upstream_artifact_paths: diff_paths,
            read_only_diagnosis: false,
            resume_session_id: None,
            repair_feedback: None,
            timeout: attempt_budget,
            cancel: attempt_cancel.clone(),
        };

        let _hyd_permit = if reviewer_worker == Worker::Hydrogen {
            Some(self.hydrogen_sem.acquire().await.expect("hydrogen sem"))
        } else {
            None
        };

        let started = Instant::now();
        let timed_out_by_watchdog = Arc::new(AtomicBool::new(false));
        let watchdog_flag = Arc::clone(&timed_out_by_watchdog);
        let watchdog_cancel = attempt_cancel.clone();
        let watchdog = tokio::spawn(async move {
            tokio::time::sleep(attempt_budget + Duration::from_secs(2)).await;
            watchdog_flag.store(true, Ordering::SeqCst);
            watchdog_cancel.cancel();
        });
        let outer_grace = attempt_budget + Duration::from_secs(10);
        let outcome =
            match tokio::time::timeout(outer_grace, self.worker_executor.execute(req)).await {
                Ok(out) => {
                    if timed_out_by_watchdog.load(Ordering::SeqCst)
                        && matches!(out, AttemptOutcome::Canceled)
                    {
                        AttemptOutcome::TimedOut
                    } else {
                        out
                    }
                }
                Err(_) => AttemptOutcome::TimedOut,
            };
        watchdog.abort();
        let duration_ms = started.elapsed().as_millis() as u64;

        match outcome {
            AttemptOutcome::Canceled => {
                let mut store = self.store.lock().expect("store lock");
                if permit == BreakerPermit::HalfOpenProbe {
                    let _ = store.release_probe_lease(&breaker_key, &attempt_id, self.now_utc());
                }
                store.finish_attempt(&attempt_id, "canceled", None, Some("user_canceled"), None)?;
                let _ = try_transition(
                    &mut store,
                    &task.id,
                    revision,
                    ExecutionState::Canceled,
                    "user_canceled",
                    None,
                    None,
                )?;
                Ok(())
            }
            AttemptOutcome::TimedOut => {
                let now_done = self.now_utc();
                let mut store = self.store.lock().expect("store lock");
                let _ = store.record_breaker_failure(
                    &breaker_key,
                    FailureClass::Timeout,
                    None,
                    &self.config.breaker,
                    now_done,
                )?;
                store.finish_attempt(
                    &attempt_id,
                    "timed_out",
                    Some(FailureClass::Timeout),
                    Some("attempt_timeout"),
                    None,
                )?;
                store.record_ledger_entry(&NewLedgerEntry {
                    object_type: "task".to_owned(),
                    object_id: task.id.clone(),
                    repo_id: task.repo_id.clone(),
                    occurred_at: now_done,
                    channel: reviewer_worker.as_str().to_owned(),
                    stage: "review".to_owned(),
                    outcome: "failed".to_owned(),
                    failure_class: Some(FailureClass::Timeout),
                    duration_ms,
                    input_tokens: None,
                    output_tokens: None,
                    cost_usd: None,
                })?;
                if self.remaining_until_opt(task.deadline_at).is_zero() {
                    let _ = try_transition(
                        &mut store,
                        &task.id,
                        revision,
                        ExecutionState::TimedOut,
                        "task_deadline_exceeded",
                        None,
                        None,
                    )?;
                } else {
                    store.record_review_run(
                        &task.id,
                        candidate_oid,
                        &task.base_oid,
                        reviewer_worker,
                        "inconclusive",
                        task.deadline_at.unwrap_or(now_done),
                        None,
                    )?;
                    let _ = try_transition(
                        &mut store,
                        &task.id,
                        revision,
                        ExecutionState::NeedsBrain,
                        "second_review_unavailable",
                        None,
                        None,
                    )?;
                }
                Ok(())
            }
            AttemptOutcome::ChannelFault {
                failure_class,
                retry_after_s,
                ..
            } => {
                let now_done = self.now_utc();
                let mut store = self.store.lock().expect("store lock");
                let _ = store.record_breaker_failure(
                    &breaker_key,
                    failure_class,
                    retry_after_s,
                    &self.config.breaker,
                    now_done,
                )?;
                store.finish_attempt(
                    &attempt_id,
                    "failed",
                    Some(failure_class),
                    Some(failure_class.as_str()),
                    None,
                )?;
                store.record_ledger_entry(&NewLedgerEntry {
                    object_type: "task".to_owned(),
                    object_id: task.id.clone(),
                    repo_id: task.repo_id.clone(),
                    occurred_at: now_done,
                    channel: reviewer_worker.as_str().to_owned(),
                    stage: "review".to_owned(),
                    outcome: "failed".to_owned(),
                    failure_class: Some(failure_class),
                    duration_ms,
                    input_tokens: None,
                    output_tokens: None,
                    cost_usd: None,
                })?;
                store.record_review_run(
                    &task.id,
                    candidate_oid,
                    &task.base_oid,
                    reviewer_worker,
                    "inconclusive",
                    task.deadline_at.unwrap_or(now_done),
                    None,
                )?;
                let _ = try_transition(
                    &mut store,
                    &task.id,
                    revision,
                    ExecutionState::NeedsBrain,
                    "second_review_unavailable",
                    None,
                    None,
                )?;
                Ok(())
            }
            AttemptOutcome::Completed {
                session_id: new_sid,
                summary,
                usage,
                ..
            } => {
                let now_done = self.now_utc();
                let mut store = self.store.lock().expect("store lock");
                store.record_breaker_success(&breaker_key, now_done)?;
                store.finish_attempt(
                    &attempt_id,
                    "completed",
                    None,
                    Some("review_completed"),
                    Some(&new_sid),
                )?;
                store.record_ledger_entry(&NewLedgerEntry {
                    object_type: "task".to_owned(),
                    object_id: task.id.clone(),
                    repo_id: task.repo_id.clone(),
                    occurred_at: now_done,
                    channel: reviewer_worker.as_str().to_owned(),
                    stage: "review".to_owned(),
                    outcome: "success".to_owned(),
                    failure_class: None,
                    duration_ms,
                    input_tokens: usage.as_ref().and_then(|u| u.input_tokens),
                    output_tokens: usage.as_ref().and_then(|u| u.output_tokens),
                    cost_usd: usage.as_ref().and_then(|u| u.cost_usd),
                })?;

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

                let (recorded_verdict, next_state, reason_code) =
                    evaluate_parsed_review(parse_review_verdict(&summary), candidate_oid);
                store.record_review_run(
                    &task.id,
                    candidate_oid,
                    &task.base_oid,
                    reviewer_worker,
                    recorded_verdict,
                    task.deadline_at.unwrap_or(now_done),
                    evidence_id.as_deref(),
                )?;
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
            let (recorded_verdict, next_state, reason_code) =
                evaluate_parsed_review(parsed.clone(), expected_oid);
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

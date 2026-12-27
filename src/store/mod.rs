mod failure_taxonomy;
mod phase2;
mod submission_requests;
mod terminal_events;
use self::phase2::{
    persist_configuration, repo_reservations, require_client_online, validate_configuration,
};

use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    path::Path,
    str::FromStr,
};

use chrono::{DateTime, SecondsFormat, TimeDelta, Utc};
use rusqlite::{params, Connection, OpenFlags, OptionalExtension, Row, TransactionBehavior};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use thiserror::Error;
use uuid::Uuid;

use crate::{
    config::{BreakerConfig, Config, ConfigurationOwner, PathConflictPolicy},
    domain::{
        aggregate_graph_execution_state, failure_taxonomy::classify_failure, Acceptance, Access,
        CleanupState, DiffSummary, ExecutionState, FailureClass, FinalizeAction, FinalizeState,
        GraphSpec, Receipt, ReceiptError, TaskBrief, TaskDefaults, ValidationError, Worker,
        WorkerUsage, RECEIPT_MAX_BYTES, SCHEMA_VERSION,
    },
    scheduler::path_mutex::{
        find_overlapping_projection, format_overlap_rule, project_allowed_globs,
        projection_from_reserved, validate_graph_write_conflicts, PathProjection,
    },
};

use self::failure_taxonomy::{backfill_reason_summaries, failure_summary};
use self::submission_requests::{replay_graph_request, replay_task_request};
use self::terminal_events::TerminalEventLog;

const MIGRATION_0001: &str = include_str!("../../migrations/0001_init.sql");
const MIGRATION_0002: &str = include_str!("../../migrations/0002_m2_dag.sql");
const MIGRATION_0003: &str = include_str!("../../migrations/0003_m2_breaker.sql");
const MIGRATION_0004: &str = include_str!("../../migrations/0004_phase1_execution.sql");
const MIGRATION_0005: &str = include_str!("../../migrations/0005_validation_events.sql");
const MIGRATION_0006: &str = include_str!("../../migrations/0006_phase2.sql");
const MIGRATION_0007: &str = include_str!("../../migrations/0007_configuration_owner.sql");
const MIGRATION_0010: &str = include_str!("../../migrations/0010_effort_by_kind.sql");
const MIGRATION_0011: &str = include_str!("../../migrations/0011_second_review_channel.sql");
pub(crate) use phase2::AutoMergeState;
pub(crate) use phase2::GRAPH_AUTO_MERGE_BLOCK;

#[derive(Debug, Error)]
pub enum StoreError {
    #[error("invalid query: {0}")]
    InvalidQuery(String),
    #[error("database schema version {0} is newer than supported version 10")]
    FutureSchema(i64),
    #[error("sqlite error: {0}")]
    Sqlite(#[from] rusqlite::Error),
    #[error("json error: {0}")]
    Json(#[from] serde_json::Error),
    #[error(transparent)]
    Validation(#[from] ValidationError),
    #[error(transparent)]
    Receipt(#[from] ReceiptError),
    #[error("io error: {0}")]
    Io(#[from] std::io::Error),
    #[error("idempotency conflict for ({tool}, {request_id})")]
    IdempotencyConflict { tool: String, request_id: String },
    #[error("{entity} not found: {id}")]
    NotFound { entity: &'static str, id: String },
    #[error("CAS conflict on task {task_id} at expected revision {expected_revision}")]
    CasConflict {
        task_id: String,
        expected_revision: u64,
    },
    #[error("finalize conflict on task {task_id}")]
    FinalizeConflict { task_id: String },
    #[error("invalid execution state transition: {from:?} -> {to:?}")]
    InvalidTransition {
        from: ExecutionState,
        to: ExecutionState,
    },
    #[error("unknown repository: {0}")]
    UnknownRepo(String),
    #[error("invalid repository: {0}")]
    InvalidRepository(String),
    #[error("store is open in read-only mode")]
    ReadOnly,
    #[error("scheduler is not online")]
    SchedulerOffline,
    #[error("{0}")]
    ConfigurationMismatch(&'static str),
    #[error("corrupt stored value in {field}: {detail}")]
    CorruptData { field: &'static str, detail: String },
    #[error("path conflict with {conflicting_id} on {overlap_rule}")]
    PathConflict {
        conflicting_id: String,
        overlap_rule: String,
    },
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct EnqueueOutcome {
    pub receipt: Receipt,
    pub replayed: bool,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TaskSnapshot {
    pub id: String,
    pub repo_id: String,
    pub base_oid: String,
    pub candidate_oid: Option<String>,
    pub execution_state: ExecutionState,
    pub finalize_state: FinalizeState,
    pub cleanup_state: CleanupState,
    pub reason_code: String,
    pub deadline_at: Option<DateTime<Utc>>,
    pub quality_repairs: u32,
    pub revision: u64,
    pub last_event_seq: u64,
}

#[derive(Clone, Debug)]
pub struct NewLedgerEntry {
    pub object_type: String,
    pub object_id: String,
    pub repo_id: String,
    pub occurred_at: DateTime<Utc>,
    pub channel: String,
    pub stage: String,
    pub outcome: String,
    pub failure_class: Option<FailureClass>,
    pub duration_ms: u64,
    pub input_tokens: Option<u64>,
    pub cached_input_tokens: Option<u64>,
    pub output_tokens: Option<u64>,
    pub reasoning_tokens: Option<u64>,
    pub cost_usd: Option<f64>,
}

impl NewLedgerEntry {
    pub(crate) fn validation(
        task_id: &str,
        repo_id: &str,
        occurred_at: DateTime<Utc>,
        duration_ms: u64,
        outcome: &str,
        failure_class: Option<FailureClass>,
    ) -> Self {
        Self {
            object_type: "task".to_owned(),
            object_id: task_id.to_owned(),
            repo_id: repo_id.to_owned(),
            occurred_at,
            channel: "validator".to_owned(),
            stage: "verify".to_owned(),
            outcome: outcome.to_owned(),
            failure_class,
            duration_ms,
            input_tokens: None,
            cached_input_tokens: None,
            output_tokens: None,
            reasoning_tokens: None,
            cost_usd: None,
        }
    }
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct DecisionBinding {
    pub task_id: String,
    pub revision: u64,
    pub candidate_oid: String,
    pub target_ref: String,
    pub target_oid: String,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct GraphResultHead {
    pub node_id: String,
    pub task_id: String,
    pub candidate_oid: String,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct GraphDecisionBinding {
    pub graph_id: String,
    pub revision: u64,
    pub result_heads: Vec<GraphResultHead>,
    pub target_ref: String,
    pub old_target_oid: String,
}

#[derive(Clone, Debug)]
pub struct TaskRecord {
    pub id: String,
    pub repo_id: String,
    pub graph_id: Option<String>,
    pub node_id: Option<String>,
    pub brief: TaskBrief,
    pub base_oid: String,
    pub candidate_oid: Option<String>,
    pub execution_state: ExecutionState,
    pub finalize_state: FinalizeState,
    pub cleanup_state: CleanupState,
    pub reason_code: String,
    pub deadline_at: Option<DateTime<Utc>>,
    pub quality_repairs: u32,
    pub revision: u64,
    pub last_event_seq: u64,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub enum GraphEdgeKind {
    #[serde(rename = "depends_on")]
    DependsOn,
    #[serde(rename = "base_from")]
    BaseFrom,
    #[serde(rename = "review_of")]
    ReviewOf,
}

impl GraphEdgeKind {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::DependsOn => "depends_on",
            Self::BaseFrom => "base_from",
            Self::ReviewOf => "review_of",
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct GraphRecord {
    pub id: String,
    pub repo_id: String,
    pub result_node_ids: Vec<String>,
    pub execution_state: ExecutionState,
    pub finalize_state: FinalizeState,
    pub reason_code: String,
    pub deadline_at: Option<DateTime<Utc>>,
    pub revision: u64,
    pub last_event_seq: u64,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct GraphEdgeRecord {
    pub from_task_id: String,
    pub to_task_id: String,
    pub edge_kind: GraphEdgeKind,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct GraphEnqueueOutcome {
    pub graph_id: String,
    pub execution_state: ExecutionState,
    pub node_task_ids: BTreeMap<String, String>,
    pub event_seq: u64,
    pub deduplicated: bool,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ArtifactRecord {
    pub id: String,
    pub task_id: String,
    pub kind: String,
    pub rel_path: String,
    pub sha256: String,
    pub byte_len: u64,
    pub candidate_oid: Option<String>,
    pub read_lease_count: i64,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RepoRecord {
    pub id: String,
    pub root: String,
    pub target_ref: String,
    pub policy_version: u32,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct HeartbeatState {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub process: Option<crate::online::SchedulerIdentity>,
    pub status: String,
    pub updated_at: DateTime<Utc>,
}

#[derive(Clone, Debug)]
pub struct NewFinalizationRecord {
    pub task_id: String,
    pub approved_digest: String,
    pub action: FinalizeAction,
    pub target_ref: String,
    pub old_oid: String,
    pub new_oid: Option<String>,
    pub phase: String,
    pub cleanup_state: CleanupState,
    pub reason_code: Option<String>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct WorktreeRecord {
    pub id: String,
    pub task_id: String,
    pub repo_id: String,
    pub branch_name: String,
    pub root_path: String,
    pub base_oid: String,
    pub head_oid: Option<String>,
    pub cleanup_state: CleanupState,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct FinalizationRecord {
    pub id: String,
    pub task_id: String,
    pub approved_digest: String,
    pub action: FinalizeAction,
    pub target_ref: String,
    pub old_oid: String,
    pub new_oid: Option<String>,
    pub phase: String,
    pub cleanup_state: CleanupState,
    pub reason_code: Option<String>,
    pub remove_requested: bool,
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct RecoveryReport {
    pub timed_out_tasks: u64,
    pub interrupted_tasks: u64,
    pub interrupted_attempts: u64,
    pub retained_queued_tasks: u64,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ChannelLedgerStats {
    pub total: u64,
    pub succeeded: u64,
    pub degraded: u64,
    pub failed: u64,
    pub failure_classes: BTreeMap<String, u64>,
    pub fault_counts: BTreeMap<String, u64>,
    pub total_duration_ms: u64,
    pub avg_duration_ms: Option<f64>,
    pub p50_duration_ms: Option<u64>,
    pub p95_duration_ms: Option<u64>,
    pub usage_known_count: u64,
    pub known_usage_entries: u64,
    pub usage_coverage_ratio: Option<f64>,
    pub total_input_tokens: Option<u64>,
    pub total_cached_input_tokens: Option<u64>,
    pub total_output_tokens: Option<u64>,
    pub total_reasoning_tokens: Option<u64>,
    pub input_tokens_sum: Option<u64>,
    pub output_tokens_sum: Option<u64>,
    pub total_cost_usd: Option<f64>,
}

#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
pub struct QualityRepairStats {
    pub total_repairs: u64,
    pub tasks_with_repairs: u64,
    pub max_repairs_hit: u64,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct DowngradeStats {
    pub sol_attempts: u64,
    pub downgraded_to_hydrogen: u64,
    pub downgrade_rate: Option<f64>,
}

#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
pub struct LatencyStatsMs {
    pub queue_p50_ms: Option<u64>,
    pub queue_p95_ms: Option<u64>,
    pub exec_p50_ms: Option<u64>,
    pub exec_p95_ms: Option<u64>,
}

#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
pub struct SecondReviewStats {
    pub total_reviews: u64,
    pub passed: u64,
    pub changes_requested: u64,
    pub inconclusive: u64,
    pub explicit_reused: u64,
    pub internal_spawned: u64,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub by_channel: BTreeMap<String, u64>,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct UsageCoverageStats {
    pub total_attempts: u64,
    pub attempts_with_usage: u64,
    pub coverage_ratio: Option<f64>,
    #[serde(default)]
    pub attempts_with_complete_token_usage: u64,
    pub complete_token_coverage_ratio: Option<f64>,
    #[serde(default)]
    pub token_fields: BTreeMap<String, TokenFieldCoverage>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct TokenFieldCoverage {
    pub attempts_with_value: u64,
    pub coverage_ratio: Option<f64>,
    pub total_tokens: Option<u64>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct LedgerReport {
    #[serde(default)]
    pub stage_duration_ms: BTreeMap<String, u64>,
    #[serde(default)]
    pub blocked_by_channel: BTreeMap<String, u64>,
    #[serde(default)]
    pub queue_timeouts: BTreeMap<String, u64>,
    pub from_utc: DateTime<Utc>,
    pub to_utc: DateTime<Utc>,
    pub total_entries: u64,
    pub usage_coverage_ratio: Option<f64>,
    pub failure_classes: BTreeMap<String, u64>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub reason_codes: BTreeMap<String, u64>,
    pub by_channel: BTreeMap<String, ChannelLedgerStats>,
    pub execution_outcomes: BTreeMap<String, u64>,
    pub quality_repairs: QualityRepairStats,
    pub downgrade_stats: DowngradeStats,
    pub latency_ms: LatencyStatsMs,
    pub second_review_stats: SecondReviewStats,
    pub usage_coverage: UsageCoverageStats,
    pub entries: Vec<serde_json::Value>,
    pub next_cursor: Option<String>,
    pub snapshot_seq: u64,
}

#[derive(Clone, Debug)]
pub struct NewArtifactRecord {
    pub task_id: String,
    pub attempt_id: Option<String>,
    pub kind: String,
    pub rel_path: String,
    pub sha256: String,
    pub byte_len: u64,
    pub candidate_oid: Option<String>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ReviewRunRecord {
    pub id: String,
    pub task_id: String,
    pub candidate_oid: String,
    pub input_digest: String,
    pub reviewer: Worker,
    pub verdict: String,
    pub blockers_clear: bool,
    pub review_channel: Option<String>,
    pub deadline_at: DateTime<Utc>,
    pub evidence_artifact_id: Option<String>,
    pub created_at: DateTime<Utc>,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct SecondReviewMeta {
    pub trigger: String,
    pub reviewer: Worker,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub explicit_review_task_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub review_channel: Option<String>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct BreakerKey {
    pub channel: String,
    pub provider: String,
    pub model: String,
}

impl BreakerKey {
    pub fn for_worker(worker: Worker, config: &Config) -> Self {
        match worker {
            Worker::Sol => Self {
                channel: "sol".to_owned(),
                provider: config.workers.sol.provider.clone(),
                model: config.workers.sol.model.clone(),
            },
            Worker::Hydrogen => Self {
                channel: "hydrogen".to_owned(),
                provider: "gemlatch".to_owned(),
                model: "gemini-4-hydrogen".to_owned(),
            },
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ChannelBreakerRecord {
    pub channel: String,
    pub provider: String,
    pub model: String,
    pub state: String,
    pub consecutive_failures: u32,
    pub open_until: Option<DateTime<Utc>>,
    pub probe_lease_owner: Option<String>,
    pub probe_lease_expires_at: Option<DateTime<Utc>>,
    pub last_failure_class: Option<FailureClass>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum BreakerPermit {
    Closed,
    HalfOpenProbe,
    Open {
        open_until: DateTime<Utc>,
        last_failure_class: Option<FailureClass>,
    },
    ProbeInProgress {
        lease_owner: String,
        lease_expires_at: DateTime<Utc>,
    },
}

pub struct Store {
    conn: Connection,
    readonly: bool,
    terminal_events: Option<TerminalEventLog>,
    client_configuration: Option<ConfigurationOwner>,
}

impl Store {
    pub fn open(path: impl AsRef<Path>) -> Result<Self, StoreError> {
        let path = path.as_ref();
        if let Some(parent) = path.parent().filter(|p| !p.as_os_str().is_empty()) {
            fs::create_dir_all(parent)?;
        }
        let mut conn = Connection::open(path)?;
        check_schema_version(&conn)?;
        conn.execute_batch(
            "PRAGMA busy_timeout = 5000;
             PRAGMA journal_mode = WAL;
             PRAGMA foreign_keys = ON;",
        )?;
        apply_migrations(&mut conn)?;
        Ok(Self {
            conn,
            readonly: false,
            terminal_events: Some(TerminalEventLog::new(path.with_file_name("events.jsonl"))),
            client_configuration: None,
        })
    }

    /// Open only a pre-existing database. Administrative operations never migrate it.
    pub(crate) fn open_existing(path: &Path) -> Result<Self, StoreError> {
        let conn = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_WRITE)?;
        check_schema_version(&conn)?;
        conn.execute_batch("PRAGMA busy_timeout=5000; PRAGMA foreign_keys=ON;")?;
        Ok(Self {
            conn,
            readonly: false,
            terminal_events: None,
            client_configuration: None,
        })
    }

    pub fn open_readonly(path: impl AsRef<Path>) -> Result<Self, StoreError> {
        let flags = OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX;
        let conn = Connection::open_with_flags(path.as_ref(), flags)?;
        check_schema_version(&conn)?;
        conn.execute_batch(
            "PRAGMA foreign_keys = ON;
             PRAGMA busy_timeout = 5000;
             PRAGMA query_only = ON;",
        )?;
        Ok(Self {
            conn,
            readonly: true,
            terminal_events: None,
            client_configuration: None,
        })
    }

    pub fn is_readonly(&self) -> bool {
        self.readonly
    }

    pub(crate) fn with_read_snapshot<T>(
        &self,
        read: impl FnOnce(&Self) -> Result<T, StoreError>,
    ) -> Result<T, StoreError> {
        let _snapshot = self.conn.unchecked_transaction()?;
        read(self)
    }

    fn flush_terminal_events(&mut self) {
        if let Some(log) = &mut self.terminal_events {
            if let Err(err) = log.flush(&mut self.conn) {
                tracing::warn!(error = %err, "failed to export terminal task events");
            }
        }
    }

    pub fn sync_repos(&mut self, config: &Config) -> Result<usize, StoreError> {
        self.sync_repos_with_identities(config, &BTreeMap::new(), None)
    }

    pub(crate) fn sync_repos_with_identities(
        &mut self,
        config: &Config,
        identities: &BTreeMap<String, String>,
        owner: Option<&ConfigurationOwner>,
    ) -> Result<usize, StoreError> {
        self.ensure_writable()?;
        let now = format_utc(Utc::now());
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        if let Some(owner) = owner {
            validate_configuration(&tx, config, owner)?;
            persist_configuration(&tx, owner, &now)?;
        }
        tx.execute(
            "UPDATE repos SET active = 0 WHERE is_adhoc = 0 AND active = 1",
            [],
        )?;
        let mut count = 0;
        {
            let mut stmt = tx.prepare(
                "INSERT INTO repos (id, root, target_ref, policy_version, config_json, updated_at, git_identity)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)
                 ON CONFLICT(id) DO UPDATE SET
                    root = excluded.root,
                    target_ref = excluded.target_ref,
                    policy_version = excluded.policy_version,
                    config_json = excluded.config_json,
                    git_identity = COALESCE(
                        excluded.git_identity,
                        CASE WHEN repos.root = excluded.root THEN repos.git_identity END
                    ),
                    is_adhoc = 0,
                    active = 1,
                    updated_at = excluded.updated_at",
            )?;
            for (repo_id, repo) in &config.repos {
                stmt.execute(params![
                    repo_id,
                    repo.root.to_string_lossy(),
                    repo.target_ref,
                    repo.policy_version,
                    serde_json::to_string(repo)?,
                    now,
                    identities.get(repo_id),
                ])?;
                count += 1;
            }
        }
        tx.commit()?;
        Ok(count)
    }

    pub fn enqueue_task_idempotent(
        &mut self,
        tool: &str,
        request_id: &str,
        brief: &TaskBrief,
        base_oid: &str,
        defaults: TaskDefaults,
    ) -> Result<EnqueueOutcome, StoreError> {
        self.enqueue_task_idempotent_with_policy(
            tool,
            request_id,
            brief,
            base_oid,
            defaults,
            PathConflictPolicy::Serialize,
        )
    }

    pub fn enqueue_task_idempotent_with_policy(
        &mut self,
        tool: &str,
        request_id: &str,
        brief: &TaskBrief,
        base_oid: &str,
        defaults: TaskDefaults,
        policy: PathConflictPolicy,
    ) -> Result<EnqueueOutcome, StoreError> {
        brief.validate_with_defaults(defaults)?;
        let repo_id = brief.repo_id.as_deref().ok_or_else(|| {
            ValidationError::new("repo_path", "requires repository resolution before enqueue")
        })?;
        self.enqueue_task_with_repo(tool, request_id, brief, base_oid, repo_id, defaults, policy)
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn enqueue_task_with_repo(
        &mut self,
        tool: &str,
        request_id: &str,
        brief: &TaskBrief,
        base_oid: &str,
        repo_id: &str,
        defaults: TaskDefaults,
        policy: PathConflictPolicy,
    ) -> Result<EnqueueOutcome, StoreError> {
        self.ensure_writable()?;
        let resolved_brief = brief.with_defaults(defaults)?;
        let brief_json = serde_json::to_string(&resolved_brief)?;
        let payload_sha256 = hash_request_payload(tool, brief, base_oid)?;

        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        require_client_online(&tx, self.client_configuration.as_ref())?;
        let repo: Option<(bool, bool)> = tx
            .query_row(
                "SELECT is_adhoc, active FROM repos WHERE id = ?1",
                [repo_id],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()?;
        // Public repository IDs have never been a way to select an ad-hoc policy.
        if brief.repo_path.is_none() && repo.is_some_and(|(adhoc, _)| adhoc) {
            return Err(StoreError::UnknownRepo(repo_id.to_owned()));
        }
        if let Some(receipt_json) = replay_task_request(&tx, tool, request_id, brief, base_oid)? {
            let receipt = serde_json::from_str(&receipt_json)?;
            tx.commit()?;
            return Ok(EnqueueOutcome {
                receipt,
                replayed: true,
            });
        }
        if !repo.is_some_and(|(_, active)| active) {
            return Err(StoreError::UnknownRepo(repo_id.to_owned()));
        }

        if policy == PathConflictPolicy::Reject && resolved_brief.access == Access::Write {
            let new_proj = project_allowed_globs(&resolved_brief.allowed_globs);
            check_repo_write_conflicts_tx(&tx, repo_id, &new_proj)?;
        }

        let now = Utc::now();
        let now_str = format_utc(now);
        let deadline_secs = resolved_brief
            .task_deadline_s
            .unwrap_or(defaults.task_deadline_s);
        let deadline_delta = i64::try_from(deadline_secs)
            .ok()
            .and_then(TimeDelta::try_seconds)
            .ok_or_else(|| {
                ValidationError::new("task_deadline_s", "must be a positive supported duration")
            })?;
        let deadline_str = format_utc(now + deadline_delta);
        let task_id = format!("t_{}", Uuid::new_v4().simple());

        tx.execute(
            "INSERT INTO tasks (
                id, repo_id, graph_id, node_id, brief_json, base_oid, candidate_oid,
                execution_state, finalize_state, cleanup_state, reason_code, deadline_at,
                quality_repairs, revision, created_at, updated_at, auto_merge_state
             ) VALUES (?1, ?2, NULL, NULL, ?3, ?4, NULL, 'queued', 'pending', 'none', 'queued', ?5, 0, 0, ?6, ?6, ?7)",
            params![
                task_id,
                repo_id,
                brief_json,
                base_oid,
                deadline_str,
                now_str,
                resolved_brief.auto_merge.map(|_| "pending"),
            ],
        )?;

        tx.execute(
            "INSERT INTO events (object_type, object_id, event_type, payload_json, occurred_at)
             VALUES ('task', ?1, 'task_enqueued', ?2, ?3)",
            params![
                task_id,
                serde_json::json!({ "repo_id": repo_id, "base_oid": base_oid }).to_string(),
                now_str
            ],
        )?;
        let event_seq = u64::try_from(tx.last_insert_rowid()).unwrap_or(0);

        let receipt = Receipt {
            schema_version: SCHEMA_VERSION,
            id: task_id,
            execution_state: ExecutionState::Queued,
            finalize_state: FinalizeState::Pending,
            reason_code: "queued".to_owned(),
            reason_summary: None,
            recommended_action: None,
            event_seq,
            acceptance: Acceptance::NotRun,
            acceptance_grade: None,
            decision_token: None,
            merge: Default::default(),
            worker: None,
            effort_source: None,
            quality_repairs: None,
            checks: BTreeMap::new(),
            diff: None,
            second_review: None,
            api_signal: None,
            artifacts: BTreeMap::new(),
            truncated: false,
        };
        let receipt_json = receipt.to_bounded_json(RECEIPT_MAX_BYTES)?;

        tx.execute(
            "INSERT INTO requests (tool, request_id, payload_sha256, receipt_json, created_at)
             VALUES (?1, ?2, ?3, ?4, ?5)",
            params![tool, request_id, payload_sha256, receipt_json, now_str],
        )?;

        tx.commit()?;
        Ok(EnqueueOutcome {
            receipt,
            replayed: false,
        })
    }

    pub fn transition_execution_state(
        &mut self,
        task_id: &str,
        expected_revision: u64,
        to_state: ExecutionState,
        reason_code: &str,
        candidate_oid: Option<&str>,
        ledger_entry: Option<&NewLedgerEntry>,
    ) -> Result<TaskSnapshot, StoreError> {
        self.ensure_writable()?;
        let now_str = format_utc(Utc::now());
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;

        let snapshot = Self::update_task_execution_state(
            &tx,
            task_id,
            expected_revision,
            to_state,
            reason_code,
            candidate_oid,
            &now_str,
        )?;
        if let Some(entry) = ledger_entry {
            insert_ledger_entry(&tx, entry)?;
        }
        tx.commit()?;
        if to_state.is_terminal() {
            self.flush_terminal_events();
        }
        Ok(snapshot)
    }

    fn update_task_execution_state(
        tx: &rusqlite::Transaction<'_>,
        task_id: &str,
        expected_revision: u64,
        to_state: ExecutionState,
        reason_code: &str,
        candidate_oid: Option<&str>,
        now_str: &str,
    ) -> Result<TaskSnapshot, StoreError> {
        #[allow(clippy::type_complexity)]
        let row: Option<(
            String,
            String,
            String,
            u64,
            String,
            String,
            Option<String>,
            Option<String>,
            u32,
        )> = tx
            .query_row(
                "SELECT execution_state, finalize_state, cleanup_state, revision, repo_id, base_oid, candidate_oid, deadline_at, quality_repairs
                 FROM tasks WHERE id = ?1",
                params![task_id],
                |r| {
                    Ok((
                        r.get(0)?,
                        r.get(1)?,
                        r.get(2)?,
                        r.get(3)?,
                        r.get(4)?,
                        r.get(5)?,
                        r.get(6)?,
                        r.get(7)?,
                        r.get(8)?,
                    ))
                },
            )
            .optional()?;

        let (
            exec_str,
            fin_str,
            clean_str,
            current_rev,
            repo_id,
            base_oid,
            current_cand,
            deadline_str,
            quality_repairs,
        ) = row.ok_or_else(|| StoreError::NotFound {
            entity: "task",
            id: task_id.to_owned(),
        })?;

        if current_rev != expected_revision {
            return Err(StoreError::CasConflict {
                task_id: task_id.to_owned(),
                expected_revision,
            });
        }

        let from_state = parse_execution_state(&exec_str)?;
        if !from_state.can_transition_to(to_state) {
            return Err(StoreError::InvalidTransition {
                from: from_state,
                to: to_state,
            });
        }

        let (stored_reason_code, reason_summary) = classify_failure(to_state, reason_code)
            .map(|(code, summary)| (code, Some(summary)))
            .unwrap_or((reason_code, None));

        let updated = tx.execute(
            "UPDATE tasks
             SET execution_state = ?1,
                 reason_code = ?2,
                 reason_summary = ?3,
                 candidate_oid = COALESCE(?4, candidate_oid),
                 revision = revision + 1,
                 updated_at = ?5
             WHERE id = ?6 AND revision = ?7",
            params![
                to_state.as_str(),
                stored_reason_code,
                reason_summary,
                candidate_oid,
                now_str,
                task_id,
                expected_revision
            ],
        )?;
        if updated != 1 {
            return Err(StoreError::CasConflict {
                task_id: task_id.to_owned(),
                expected_revision,
            });
        }

        if matches!(
            to_state,
            ExecutionState::Failed
                | ExecutionState::InfraExhausted
                | ExecutionState::Canceled
                | ExecutionState::TimedOut
                | ExecutionState::Skipped
        ) {
            tx.execute(
                "DELETE FROM path_reservations WHERE task_id = ?1",
                params![task_id],
            )?;
        }

        tx.execute(
            "INSERT INTO events (object_type, object_id, event_type, payload_json, occurred_at)
             VALUES ('task', ?1, 'task_state_changed', ?2, ?3)",
            params![
                task_id,
                serde_json::json!({
                    "from": from_state.as_str(),
                    "to": to_state.as_str(),
                    "reason_code": stored_reason_code,
                    "revision": expected_revision + 1
                })
                .to_string(),
                now_str
            ],
        )?;
        let event_seq = u64::try_from(tx.last_insert_rowid()).unwrap_or(0);

        Ok(TaskSnapshot {
            id: task_id.to_owned(),
            repo_id,
            base_oid,
            candidate_oid: candidate_oid.map(str::to_owned).or(current_cand),
            execution_state: to_state,
            finalize_state: parse_finalize_state(&fin_str)?,
            cleanup_state: parse_cleanup_state(&clean_str)?,
            reason_code: stored_reason_code.to_owned(),
            deadline_at: deadline_str
                .as_deref()
                .map(|s| parse_utc(s, "tasks.deadline_at"))
                .transpose()?,
            quality_repairs,
            revision: expected_revision + 1,
            last_event_seq: event_seq,
        })
    }

    pub fn get_task(&self, task_id: &str) -> Result<TaskSnapshot, StoreError> {
        #[allow(clippy::type_complexity)]
        let row: Option<(
            String,
            String,
            String,
            Option<String>,
            String,
            String,
            String,
            String,
            Option<String>,
            u32,
            u64,
        )> = self
            .conn
            .query_row(
                "SELECT id, repo_id, base_oid, candidate_oid, execution_state, finalize_state, cleanup_state, reason_code, deadline_at, quality_repairs, revision
                 FROM tasks WHERE id = ?1",
                params![task_id],
                |r| {
                    Ok((
                        r.get(0)?,
                        r.get(1)?,
                        r.get(2)?,
                        r.get(3)?,
                        r.get(4)?,
                        r.get(5)?,
                        r.get(6)?,
                        r.get(7)?,
                        r.get(8)?,
                        r.get(9)?,
                        r.get(10)?,
                    ))
                },
            )
            .optional()?;

        let (
            id,
            repo_id,
            base_oid,
            candidate_oid,
            exec_str,
            fin_str,
            clean_str,
            reason_code,
            deadline_str,
            quality_repairs,
            revision,
        ) = row.ok_or_else(|| StoreError::NotFound {
            entity: "task",
            id: task_id.to_owned(),
        })?;

        let last_event_seq: u64 = self.conn.query_row(
            "SELECT COALESCE(MAX(seq), 0) FROM events WHERE object_id = ?1",
            params![task_id],
            |r| r.get(0),
        )?;

        Ok(TaskSnapshot {
            id,
            repo_id,
            base_oid,
            candidate_oid,
            execution_state: parse_execution_state(&exec_str)?,
            finalize_state: parse_finalize_state(&fin_str)?,
            cleanup_state: parse_cleanup_state(&clean_str)?,
            reason_code,
            deadline_at: deadline_str
                .as_deref()
                .map(|s| parse_utc(s, "tasks.deadline_at"))
                .transpose()?,
            quality_repairs,
            revision,
            last_event_seq,
        })
    }

    pub fn record_active_attempt(
        &mut self,
        task_id: &str,
        attempt_no: u32,
        stage: &str,
        worker: &str,
        deadline_at: DateTime<Utc>,
    ) -> Result<String, StoreError> {
        match self.record_worker_attempt(task_id, attempt_no, stage, worker, None, deadline_at)? {
            Some(attempt_id) => Ok(attempt_id),
            None => Err(StoreError::InvalidTransition {
                from: self.get_task(task_id)?.execution_state,
                to: ExecutionState::Running,
            }),
        }
    }

    pub(crate) fn record_worker_attempt(
        &mut self,
        task_id: &str,
        attempt_no: u32,
        stage: &str,
        worker: &str,
        effort: Option<(&str, &str)>,
        deadline_at: DateTime<Utc>,
    ) -> Result<Option<String>, StoreError> {
        self.ensure_writable()?;
        let attempt_id = format!("att_{}", Uuid::new_v4().simple());
        let now_str = format_utc(Utc::now());
        let inserted = self.conn.execute(
            "INSERT INTO attempts (id, task_id, attempt_no, stage, worker, deadline_at, status, started_at, effort, effort_source)
             SELECT ?1, ?2, ?3, ?4, ?5, ?6, 'active', ?7, ?8, ?9
             FROM tasks WHERE id = ?2 AND execution_state IN ('queued', 'running', 'verifying', 'reviewing')",
            params![
                attempt_id,
                task_id,
                attempt_no,
                stage,
                worker,
                format_utc(deadline_at),
                now_str,
                effort.map(|(value, _)| value),
                effort.filter(|_| worker == "sol").map(|(_, source)| source),
            ],
        )?;
        Ok((inserted == 1).then_some(attempt_id))
    }

    pub fn record_ledger_entry(&mut self, entry: &NewLedgerEntry) -> Result<u64, StoreError> {
        self.ensure_writable()?;
        insert_ledger_entry(&self.conn, entry)
    }

    pub fn register_artifact(
        &mut self,
        artifact: &NewArtifactRecord,
    ) -> Result<String, StoreError> {
        self.ensure_writable()?;
        let id = format!("a_{}", Uuid::new_v4().simple());
        let now_str = format_utc(Utc::now());
        let byte_len = i64::try_from(artifact.byte_len).map_err(|_| StoreError::CorruptData {
            field: "artifacts.byte_len",
            detail: "artifact size exceeds i64::MAX".to_owned(),
        })?;
        self.conn.execute(
            "INSERT INTO artifacts (id, task_id, attempt_id, kind, rel_path, sha256, byte_len, candidate_oid, read_lease_count, created_at)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, 0, ?9)",
            params![
                id,
                artifact.task_id,
                artifact.attempt_id,
                artifact.kind,
                artifact.rel_path,
                artifact.sha256,
                byte_len,
                artifact.candidate_oid,
                now_str
            ],
        )?;
        Ok(id)
    }

    pub fn recover_on_startup(
        &mut self,
        now_utc: DateTime<Utc>,
    ) -> Result<RecoveryReport, StoreError> {
        self.ensure_writable()?;
        let now_str = format_utc(now_utc);
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;

        // No previous worker still owns a reservation after startup recovery.
        // Its final charge may exceed the estimate, so fail closed for the day.
        tx.execute(
            "UPDATE runtime_state SET value = json_set(value, '$.state', 'unknown'), updated_at=?1
             WHERE key GLOB 'spending:*' AND json_extract(value,'$.state')='reserved'",
            [&now_str],
        )?;
        recover_interrupted_validations(&tx, now_utc)?;

        let mut active_tasks = Vec::new();
        {
            let mut stmt = tx.prepare(
                "SELECT t.id, t.repo_id, t.execution_state, t.deadline_at, g.deadline_at
                 FROM tasks t LEFT JOIN graphs g ON g.id = t.graph_id
                 WHERE t.execution_state IN ('queued', 'running', 'verifying', 'reviewing')",
            )?;
            let rows = stmt.query_map([], |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, String>(2)?,
                    r.get::<_, Option<String>>(3)?,
                    r.get::<_, Option<String>>(4)?,
                ))
            })?;
            for row in rows {
                active_tasks.push(row?);
            }
        }

        let mut report = RecoveryReport::default();

        for (task_id, repo_id, state_str, deadline_opt, graph_deadline_opt) in active_tasks {
            let state = parse_execution_state(&state_str)?;
            let deadline = deadline_opt
                .as_deref()
                .map(|s| parse_utc(s, "tasks.deadline_at"))
                .transpose()?;
            let graph_deadline = graph_deadline_opt
                .as_deref()
                .map(|s| parse_utc(s, "graphs.deadline_at"))
                .transpose()?;

            let expired_reason = if graph_deadline.is_some_and(|d| d <= now_utc) {
                Some("graph_deadline_exceeded")
            } else if deadline.is_some_and(|d| d <= now_utc) {
                Some("task_deadline_exceeded")
            } else {
                None
            };
            if let Some(reason) = expired_reason {
                tx.execute(
                    "UPDATE tasks
                     SET execution_state = 'timed_out',
                         reason_code = ?3,
                         revision = revision + 1,
                         updated_at = ?1
                     WHERE id = ?2",
                    params![now_str, task_id, reason],
                )?;
                let interrupted_att = tx.execute(
                    "UPDATE attempts
                     SET status = 'interrupted',
                         failure_class = 'timeout',
                         reason_code = ?3,
                         ended_at = ?1
                     WHERE task_id = ?2 AND status = 'active'",
                    params![now_str, task_id, reason],
                )?;
                report.interrupted_attempts += interrupted_att as u64;
                tx.execute(
                    "INSERT INTO events (object_type, object_id, event_type, payload_json, occurred_at)
                     VALUES ('task', ?1, 'task_timed_out_on_recovery', ?2, ?3)",
                    params![task_id, serde_json::json!({"reason": reason}).to_string(), now_str],
                )?;
                report.timed_out_tasks += 1;
            } else if matches!(
                state,
                ExecutionState::Running | ExecutionState::Verifying | ExecutionState::Reviewing
            ) {
                let summary =
                    failure_summary(ExecutionState::InfraExhausted, "runtime_interrupted");
                tx.execute(
                    "UPDATE tasks
                     SET execution_state = 'infra_exhausted',
                         reason_code = 'runtime_interrupted',
                         reason_summary = ?3,
                         revision = revision + 1,
                         updated_at = ?1
                     WHERE id = ?2",
                    params![now_str, task_id, summary],
                )?;
                let interrupted_att = tx.execute(
                    "UPDATE attempts
                     SET status = 'interrupted',
                         failure_class = 'runtime_interrupted',
                         reason_code = 'runtime_interrupted',
                         ended_at = ?1
                     WHERE task_id = ?2 AND status = 'active'",
                    params![now_str, task_id],
                )?;
                report.interrupted_attempts += interrupted_att as u64;
                tx.execute(
                    "INSERT INTO events (object_type, object_id, event_type, payload_json, occurred_at)
                     VALUES ('task', ?1, 'task_interrupted_on_recovery', '{\"reason\":\"runtime_interrupted\"}', ?2)",
                    params![task_id, now_str],
                )?;
                tx.execute(
                    "INSERT INTO ledger_entries (object_type, object_id, repo_id, occurred_at, channel, stage, outcome, failure_class, duration_ms, input_tokens, output_tokens, cost_usd)
                     VALUES ('task', ?1, ?2, ?3, 'runtime', ?4, 'failed', 'runtime_interrupted', 0, NULL, NULL, NULL)",
                    params![task_id, repo_id, now_str, state.as_str()],
                )?;
                report.interrupted_tasks += 1;
            } else if state == ExecutionState::Queued {
                report.retained_queued_tasks += 1;
            }
        }

        // A cancellation or graph deadline can make a task terminal before its worker exits.
        report.interrupted_attempts += tx.execute(
            "UPDATE attempts
             SET status = 'interrupted',
                 failure_class = 'runtime_interrupted',
                 reason_code = 'runtime_interrupted',
                 ended_at = ?1
             WHERE status = 'active'",
            params![now_str],
        )? as u64;

        tx.execute(
            "DELETE FROM path_reservations
             WHERE task_id IN (
                 SELECT id FROM tasks
                 WHERE execution_state IN ('queued', 'failed', 'infra_exhausted', 'timed_out', 'canceled', 'skipped')
                    OR finalize_state IN ('merged', 'discarded')
                    OR (graph_id IS NOT NULL AND graph_id IN (
                        SELECT id FROM graphs WHERE finalize_state IN ('merged', 'discarded')
                    ))
             )",
            [],
        )?;

        // Preserve non-expired `open` cooldowns across restarts; only clear expired orphan half_open probe leases.
        tx.execute(
            "UPDATE channel_breakers
             SET probe_lease_owner = NULL,
                 probe_lease_expires_at = NULL,
                 probe_lease_id = NULL,
                 updated_at = ?1
             WHERE state = 'half_open'
               AND (probe_lease_expires_at IS NULL OR probe_lease_expires_at <= ?1)",
            params![now_str],
        )?;

        // On startup recovery no in-memory readers remain alive; clear orphaned read leases.
        tx.execute(
            "UPDATE worktrees SET read_refcount = 0 WHERE read_refcount != 0",
            [],
        )?;
        tx.execute(
            "UPDATE artifacts SET read_lease_count = 0 WHERE read_lease_count != 0",
            [],
        )?;

        tx.commit()?;
        self.flush_terminal_events();
        let active_graphs = {
            let mut stmt = self
                .conn
                .prepare("SELECT id FROM graphs WHERE execution_state IN ('queued', 'running')")?;
            let rows = stmt.query_map([], |r| r.get::<_, String>(0))?;
            rows.collect::<Result<Vec<_>, _>>()?
        };
        for graph_id in &active_graphs {
            self.propagate_skipped_dependents(graph_id)?;
            self.refresh_graph_state(graph_id)?;
        }
        Ok(report)
    }

    pub fn ledger_report(
        &self,
        from_utc: DateTime<Utc>,
        to_utc: DateTime<Utc>,
    ) -> Result<LedgerReport, StoreError> {
        self.ledger_report_filtered(from_utc, to_utc, None, None, None, 100)
    }

    pub fn ledger_report_filtered(
        &self,
        from_utc: DateTime<Utc>,
        to_utc: DateTime<Utc>,
        repo_id: Option<&str>,
        channel: Option<&str>,
        cursor: Option<&str>,
        limit: usize,
    ) -> Result<LedgerReport, StoreError> {
        if from_utc > to_utc || !(1..=1000).contains(&limit) {
            return Err(StoreError::InvalidQuery(
                "invalid time range or limit (1..=1000)".into(),
            ));
        }
        let filter = hex::encode(Sha256::digest(serde_json::to_vec(&(
            from_utc, to_utc, repo_id, channel,
        ))?));
        let (snapshot_seq, after_time, after_seq): (u64, String, u64) = if let Some(cursor) = cursor
        {
            if cursor.len() > 4096 {
                return Err(StoreError::InvalidQuery("ledger cursor too long".into()));
            }
            let decoded = hex::decode(cursor)
                .map_err(|_| StoreError::InvalidQuery("invalid ledger cursor".into()))?;
            let (binding, high, time, seq): (String, u64, String, u64) =
                serde_json::from_slice(&decoded)
                    .map_err(|_| StoreError::InvalidQuery("invalid ledger cursor".into()))?;
            if binding != filter || seq > high || high > i64::MAX as u64 {
                return Err(StoreError::InvalidQuery(
                    "cursor does not match query".into(),
                ));
            }
            (high, time, seq)
        } else {
            (
                self.conn.query_row(
                    "SELECT COALESCE(MAX(seq), 0) FROM ledger_entries",
                    [],
                    |r| r.get(0),
                )?,
                String::new(),
                0,
            )
        };
        let from = format_utc(
            from_utc
                .checked_add_signed(TimeDelta::seconds(i64::from(
                    from_utc.timestamp_subsec_nanos() > 0,
                )))
                .ok_or_else(|| StoreError::InvalidQuery("time range overflow".into()))?,
        );
        let to = format_utc(to_utc);
        let filters = format!(
            "{}{}",
            if repo_id.is_some() {
                " AND repo_id = ?3"
            } else {
                ""
            },
            if channel.is_some() {
                " AND channel = ?4"
            } else {
                ""
            }
        );
        let mut page_stmt = self.conn.prepare(&format!(
            "SELECT seq, occurred_at, object_type, object_id, repo_id, channel, stage, outcome, failure_class, duration_ms, input_tokens, output_tokens, cost_usd, cached_input_tokens, reasoning_tokens
             FROM ledger_entries WHERE occurred_at >= ?1 AND occurred_at <= ?2
             {filters} AND seq <= ?5
             AND (occurred_at > ?6 OR (occurred_at = ?6 AND seq > ?7))
             ORDER BY occurred_at, seq LIMIT ?8"))?;
        let mut entries = page_stmt.query_map(params![from, to, repo_id, channel, snapshot_seq, after_time, after_seq, limit + 1], |r| {
            let stage = ledger_stage(r.get_ref(6)?.as_str()?, r.get::<_, Option<String>>(8)?.as_deref());
            Ok(serde_json::json!({"seq": r.get::<_, u64>(0)?, "occurred_at": r.get::<_, String>(1)?,
                "object_type": r.get::<_, String>(2)?, "object_id": r.get::<_, String>(3)?, "repo_id": r.get::<_, String>(4)?,
                "channel": r.get::<_, String>(5)?, "stage": stage, "outcome": r.get::<_, String>(7)?,
                "cached_input_tokens": r.get::<_, Option<u64>>(13)?, "reasoning_tokens": r.get::<_, Option<u64>>(14)?,
                "failure_class": r.get::<_, Option<String>>(8)?, "duration_ms": r.get::<_, u64>(9)?,
                "input_tokens": r.get::<_, Option<u64>>(10)?, "output_tokens": r.get::<_, Option<u64>>(11)?, "cost_usd": r.get::<_, Option<f64>>(12)?}))
        })?.collect::<Result<Vec<_>, _>>()?;
        let next_cursor = if entries.len() > limit {
            entries.truncate(limit);
            let last = entries.last().expect("nonempty page");
            Some(hex::encode(serde_json::to_vec(&(
                filter,
                snapshot_seq,
                last["occurred_at"].as_str().unwrap(),
                last["seq"].as_u64().unwrap(),
            ))?))
        } else {
            None
        };
        let mut stmt = self.conn.prepare(&format!(
            "SELECT occurred_at, channel, outcome, failure_class, duration_ms,
                    input_tokens, cached_input_tokens, output_tokens, reasoning_tokens, cost_usd, stage
             FROM ledger_entries WHERE occurred_at >= ?1 AND occurred_at <= ?2 {filters} AND seq <= ?5",
        ))?;
        let rows = stmt.query_map(params![from, to, repo_id, channel, snapshot_seq], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, Option<String>>(3)?,
                r.get::<_, i64>(4)?,
                read_ledger_usage(r, 5)?,
                r.get::<_, String>(10)?,
            ))
        })?;

        #[derive(Default)]
        struct Accumulator {
            total: u64,
            succeeded: u64,
            degraded: u64,
            failed: u64,
            failure_classes: BTreeMap<String, u64>,
            durations: Vec<u64>,
            total_duration_ms: u64,
            usage_known_count: u64,
            usage: WorkerUsage,
        }

        let mut per_channel: BTreeMap<String, Accumulator> = BTreeMap::new();
        let mut global_failures: BTreeMap<String, u64> = BTreeMap::new();
        let mut total_entries = 0u64;
        let mut usage_coverage = UsageCoverageStats::default();
        let mut field_counts = [0_u64; 4];
        let mut worker_usage = WorkerUsage::default();
        let mut stage_duration_ms: BTreeMap<String, u64> = BTreeMap::new();
        let mut blocked_by_channel = BTreeMap::new();
        let mut queue_timeouts = BTreeMap::new();
        let mut exec_latencies = Vec::new();

        for row in rows {
            let (occurred_str, channel, outcome, failure_class, duration_ms_raw, usage, raw_stage) =
                row?;
            let occurred = parse_utc(&occurred_str, "ledger_entries.occurred_at")?;
            if occurred < from_utc || occurred > to_utc {
                continue;
            }

            total_entries += 1;
            let duration_ms = u64::try_from(duration_ms_raw).unwrap_or(0);
            let stage = ledger_stage(&raw_stage, failure_class.as_deref());
            let total = stage_duration_ms.entry(stage.to_owned()).or_default();
            *total = total.saturating_add(duration_ms);
            if outcome == "blocked" {
                *blocked_by_channel.entry(channel).or_default() += 1;
                continue;
            }
            if matches!(stage, "execute_queue" | "review_queue") && outcome == "timed_out" {
                *queue_timeouts.entry(stage.to_owned()).or_default() += 1;
            }
            if stage == "execute" && matches!(channel.as_str(), "sol" | "hydrogen") {
                exec_latencies.push(duration_ms);
            }
            let has_usage = usage.is_known();
            if matches!(channel.as_str(), "sol" | "hydrogen") {
                usage_coverage.total_attempts += 1;
                usage_coverage.attempts_with_usage += u64::from(has_usage);
                let tokens = usage.tokens();
                usage_coverage.attempts_with_complete_token_usage +=
                    u64::from(tokens.iter().all(Option::is_some));
                for (count, value) in field_counts.iter_mut().zip(tokens) {
                    *count += u64::from(value.is_some());
                }
                worker_usage.add(&usage);
            }
            let acc = per_channel.entry(channel).or_default();

            acc.total += 1;
            match outcome.as_str() {
                "success" | "ready" => acc.succeeded += 1,
                "degraded" => acc.degraded += 1,
                _ => acc.failed += 1,
            }
            if let Some(fc) = failure_class {
                *acc.failure_classes.entry(fc.clone()).or_insert(0) += 1;
                *global_failures.entry(fc).or_insert(0) += 1;
            }
            if !is_wait_stage(stage) {
                acc.durations.push(duration_ms);
                acc.total_duration_ms = acc.total_duration_ms.saturating_add(duration_ms);
            }
            if has_usage {
                acc.usage_known_count += 1;
            }
            acc.usage.add(&usage);
        }

        let by_channel = per_channel
            .into_iter()
            .map(|(ch, mut acc)| {
                acc.durations.sort_unstable();
                let avg_duration_ms = if !acc.durations.is_empty() {
                    Some(acc.total_duration_ms as f64 / acc.durations.len() as f64)
                } else {
                    None
                };
                let p50_duration_ms = percentile(&acc.durations, 50);
                let p95_duration_ms = percentile(&acc.durations, 95);
                let usage_coverage_ratio = if acc.total > 0 {
                    Some(acc.usage_known_count as f64 / acc.total as f64)
                } else {
                    None
                };
                (
                    ch,
                    ChannelLedgerStats {
                        total: acc.total,
                        succeeded: acc.succeeded,
                        degraded: acc.degraded,
                        failed: acc.failed,
                        failure_classes: acc.failure_classes.clone(),
                        fault_counts: acc.failure_classes,
                        total_duration_ms: acc.total_duration_ms,
                        avg_duration_ms,
                        p50_duration_ms,
                        p95_duration_ms,
                        usage_known_count: acc.usage_known_count,
                        known_usage_entries: acc.usage_known_count,
                        usage_coverage_ratio,
                        total_input_tokens: acc.usage.input_tokens,
                        total_cached_input_tokens: acc.usage.cached_input_tokens,
                        total_output_tokens: acc.usage.output_tokens,
                        total_reasoning_tokens: acc.usage.reasoning_tokens,
                        input_tokens_sum: acc.usage.input_tokens,
                        output_tokens_sum: acc.usage.output_tokens,
                        total_cost_usd: acc.usage.cost_usd,
                    },
                )
            })
            .collect();

        let total_attempts = usage_coverage.total_attempts;
        let ratio = |count| (total_attempts > 0).then_some(count as f64 / total_attempts as f64);
        let usage_coverage_ratio = ratio(usage_coverage.attempts_with_usage);
        usage_coverage.coverage_ratio = usage_coverage_ratio;
        usage_coverage.complete_token_coverage_ratio =
            ratio(usage_coverage.attempts_with_complete_token_usage);
        for ((field, count), total) in WorkerUsage::TOKEN_FIELDS
            .into_iter()
            .zip(field_counts)
            .zip(worker_usage.tokens())
        {
            usage_coverage.token_fields.insert(
                field.to_owned(),
                TokenFieldCoverage {
                    attempts_with_value: count,
                    coverage_ratio: ratio(count),
                    total_tokens: total,
                },
            );
        }

        let mut execution_outcomes: BTreeMap<String, u64> = BTreeMap::new();
        let mut reason_codes = BTreeMap::new();
        let mut quality_repairs = QualityRepairStats::default();
        {
            let mut task_stmt = self.conn.prepare(
                "SELECT execution_state, quality_repairs, reason_code, reason_summary, updated_at FROM tasks
                 WHERE updated_at >= ?1 AND updated_at <= ?2 AND (?3 IS NULL OR repo_id = ?3)
                 AND (?4 IS NULL OR EXISTS (SELECT 1 FROM ledger_entries l WHERE l.object_id = tasks.id AND l.channel = ?4 AND l.seq <= ?5))",
            )?;
            let task_rows =
                task_stmt.query_map(params![from, to, repo_id, channel, snapshot_seq], |r| {
                    Ok((
                        r.get::<_, String>(0)?,
                        r.get::<_, u32>(1)?,
                        r.get::<_, String>(2)?,
                        r.get::<_, Option<String>>(3)?,
                        r.get::<_, String>(4)?,
                    ))
                })?;
            for row in task_rows {
                let (exec_str, repairs, reason_code, reason_summary, updated_str) = row?;
                let updated_at = parse_utc(&updated_str, "tasks.updated_at")?;
                if updated_at < from_utc || updated_at > to_utc {
                    continue;
                }
                let state = parse_execution_state(&exec_str)?;
                if state.is_terminal() {
                    *execution_outcomes.entry(exec_str).or_insert(0) += 1;
                }
                if let Some((code, _)) = classify_failure(state, &reason_code) {
                    *reason_codes.entry(code.to_owned()).or_insert(0) += 1;
                }
                if repairs > 0 {
                    quality_repairs.total_repairs += u64::from(repairs);
                    quality_repairs.tasks_with_repairs += 1;
                }
                if reason_summary.as_deref() == Some("quality_repair_limit_exceeded") {
                    quality_repairs.max_repairs_hit += 1;
                }
            }
        }

        let mut queue_latencies: Vec<u64> = Vec::new();
        let mut sol_attempts = 0u64;
        let mut task_worker_attempts: BTreeMap<String, (Option<u32>, Option<u32>)> =
            BTreeMap::new();
        {
            let mut att_stmt = self.conn.prepare(
                "SELECT a.task_id, a.attempt_no, a.worker, a.stage, a.started_at, t.created_at, a.reason_code
                 FROM attempts a
                 JOIN tasks t ON t.id = a.task_id
                 WHERE a.started_at >= ?1 AND a.started_at <= ?2 AND (?3 IS NULL OR t.repo_id = ?3)
                 AND (?4 IS NULL OR a.worker = ?4)",
            )?;
            let att_rows = att_stmt.query_map(params![from, to, repo_id, channel], |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, u32>(1)?,
                    r.get::<_, String>(2)?,
                    r.get::<_, String>(3)?,
                    r.get::<_, String>(4)?,
                    r.get::<_, String>(5)?,
                    r.get::<_, Option<String>>(6)?,
                ))
            })?;
            for row in att_rows {
                let (task_id, attempt_no, worker, stage, started_str, created_str, reason) = row?;
                let started_at = parse_utc(&started_str, "attempts.started_at")?;
                if started_at < from_utc || started_at > to_utc {
                    continue;
                }
                if attempt_no == 1 {
                    let created_at = parse_utc(&created_str, "tasks.created_at")?;
                    let q_ms = (started_at - created_at).num_milliseconds().max(0) as u64;
                    queue_latencies.push(q_ms);
                }
                if stage == "execute"
                    && !matches!(
                        reason.as_deref(),
                        Some("circuit_open" | "payment_circuit_open" | "channel_queue_timeout")
                    )
                {
                    let entry = task_worker_attempts.entry(task_id).or_insert((None, None));
                    if worker == "sol" {
                        sol_attempts += 1;
                        entry.0 = Some(entry.0.map_or(attempt_no, |prev| prev.min(attempt_no)));
                    } else if worker == "hydrogen" {
                        entry.1 = Some(entry.1.map_or(attempt_no, |prev| prev.max(attempt_no)));
                    }
                }
            }
        }
        let downgraded_to_hydrogen = task_worker_attempts
            .values()
            .filter(|(sol_min, hydro_max)| match (sol_min, hydro_max) {
                (Some(s), Some(h)) => h > s,
                _ => false,
            })
            .count() as u64;
        let downgrade_rate = if sol_attempts > 0 {
            Some(downgraded_to_hydrogen as f64 / sol_attempts as f64)
        } else {
            None
        };
        let downgrade_stats = DowngradeStats {
            sol_attempts,
            downgraded_to_hydrogen,
            downgrade_rate,
        };

        queue_latencies.sort_unstable();
        exec_latencies.sort_unstable();
        let latency_ms = LatencyStatsMs {
            queue_p50_ms: nearest_rank_percentile(&queue_latencies, 50),
            queue_p95_ms: nearest_rank_percentile(&queue_latencies, 95),
            exec_p50_ms: nearest_rank_percentile(&exec_latencies, 50),
            exec_p95_ms: nearest_rank_percentile(&exec_latencies, 95),
        };

        let mut second_review_stats = SecondReviewStats::default();
        {
            let mut ch_stmt = self
                .conn
                .prepare("SELECT r.created_at, r.review_channel FROM review_runs r JOIN tasks t ON t.id = r.task_id
                WHERE r.created_at >= ?1 AND r.created_at <= ?2 AND (?3 IS NULL OR t.repo_id = ?3)
                AND (?4 IS NULL OR r.reviewer = ?4) AND r.review_channel IS NOT NULL")?;
            let ch_rows = ch_stmt.query_map(params![from, to, repo_id, channel], |r| {
                Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
            })?;
            for row in ch_rows {
                let (created_str, review_channel) = row?;
                let created_at = parse_utc(&created_str, "review_runs.created_at")?;
                if created_at < from_utc || created_at > to_utc {
                    continue;
                }
                *second_review_stats
                    .by_channel
                    .entry(review_channel)
                    .or_insert(0) += 1;
            }
        }
        {
            let mut rev_stmt = self
                .conn
                .prepare("SELECT r.task_id, r.verdict, r.created_at FROM review_runs r JOIN tasks t ON t.id = r.task_id
                WHERE r.created_at >= ?1 AND r.created_at <= ?2 AND (?3 IS NULL OR t.repo_id = ?3)
                AND (?4 IS NULL OR r.reviewer = ?4)")?;
            let rev_rows = rev_stmt.query_map(params![from, to, repo_id, channel], |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, String>(2)?,
                ))
            })?;
            for row in rev_rows {
                let (task_id, verdict, created_str) = row?;
                let created_at = parse_utc(&created_str, "review_runs.created_at")?;
                if created_at < from_utc || created_at > to_utc {
                    continue;
                }
                second_review_stats.total_reviews += 1;
                match verdict.as_str() {
                    "pass" => second_review_stats.passed += 1,
                    "changes_requested" => second_review_stats.changes_requested += 1,
                    _ => second_review_stats.inconclusive += 1,
                }
                let is_explicit = match self.get_second_review_meta(&task_id)? {
                    Some(meta) => meta.explicit_review_task_id.is_some(),
                    None => {
                        let count: i64 = self.conn.query_row(
                            "SELECT COUNT(*) FROM graph_edges WHERE from_task_id = ?1 AND edge_kind = 'review_of'",
                            params![task_id],
                            |r| r.get(0),
                        )?;
                        count > 0
                    }
                };
                if is_explicit {
                    second_review_stats.explicit_reused += 1;
                } else {
                    second_review_stats.internal_spawned += 1;
                }
            }
        }

        Ok(LedgerReport {
            stage_duration_ms,
            blocked_by_channel,
            queue_timeouts,
            from_utc,
            to_utc,
            total_entries,
            usage_coverage_ratio,
            failure_classes: global_failures,
            reason_codes,
            by_channel,
            execution_outcomes,
            quality_repairs,
            downgrade_stats,
            latency_ms,
            second_review_stats,
            usage_coverage,
            entries,
            next_cursor,
            snapshot_seq,
        })
    }

    pub fn observe<T, E: std::fmt::Display>(&mut self, result: Result<T, E>, operation: &str) {
        if let Err(err) = result {
            let detail = crate::diagnostics::redact_diagnostic_text(&err.to_string(), 2000);
            tracing::error!(operation, error = %detail, "runtime operation failed; retry may be required");
            let key = format!("failure:{operation}");
            let previous = self
                .get_runtime_kv(&key)
                .ok()
                .flatten()
                .and_then(|s| serde_json::from_str::<serde_json::Value>(&s).ok());
            let count = previous
                .as_ref()
                .and_then(|v| v["count"].as_u64())
                .unwrap_or(0)
                + 1;
            let value = serde_json::json!({"operation":operation,"reason":detail,"count":count,"last_failed_at":format_utc(Utc::now()),"retry_required":true});
            if let Err(err) = self.set_runtime_kv(&key, Some(&value.to_string())) {
                tracing::error!(error = %err, operation, "failed to persist runtime failure");
            }
        } else {
            let key = format!("failure:{operation}");
            if let Err(err) = self.set_runtime_kv(&key, None) {
                tracing::error!(error = %err, operation, "failed to clear recovered runtime failure");
            }
        }
    }

    pub fn runtime_failures(&self) -> Result<Vec<serde_json::Value>, StoreError> {
        let rows = self.list_runtime_kv_prefix("failure:")?;
        let mut out = Vec::with_capacity(rows.len());
        for (key, raw) in rows {
            let fallback_op = key.strip_prefix("failure:").unwrap_or(&key);
            let parsed = serde_json::from_str::<serde_json::Value>(&raw).ok();
            if let Some(obj) = parsed.as_ref().and_then(serde_json::Value::as_object) {
                let op = obj
                    .get("operation")
                    .and_then(serde_json::Value::as_str)
                    .unwrap_or(fallback_op);
                let reason = obj
                    .get("reason")
                    .and_then(serde_json::Value::as_str)
                    .map(|s| crate::diagnostics::redact_diagnostic_text(s, 500))
                    .unwrap_or_default();
                let count = obj
                    .get("count")
                    .and_then(serde_json::Value::as_u64)
                    .unwrap_or(1);
                let last_failed_at = obj
                    .get("last_failed_at")
                    .cloned()
                    .unwrap_or(serde_json::Value::Null);
                let retry_required = obj
                    .get("retry_required")
                    .and_then(serde_json::Value::as_bool)
                    .unwrap_or(true);
                out.push(serde_json::json!({
                    "operation": op,
                    "reason": reason,
                    "count": count,
                    "last_failed_at": last_failed_at,
                    "retry_required": retry_required,
                }));
            } else {
                out.push(serde_json::json!({
                    "operation": fallback_op,
                    "reason": "corrupt_failure_record",
                    "count": 1,
                    "last_failed_at": serde_json::Value::Null,
                    "retry_required": true,
                }));
            }
        }
        Ok(out)
    }

    pub fn record_finalize_diagnostic(&mut self, id: &str, reason: &str) -> Result<(), StoreError> {
        self.ensure_writable()?;
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let c1 = tx.execute(
            "UPDATE tasks SET reason_code = ?2 WHERE id = ?1 AND reason_code != ?2",
            params![id, reason],
        )?;
        let c2 = tx.execute(
            "UPDATE graphs SET reason_code = ?2 WHERE id = ?1 AND reason_code != ?2",
            params![id, reason],
        )?;
        let c3 = tx.execute(
            "UPDATE finalizations SET reason_code = ?2 WHERE object_id = ?1 AND phase = 'merging' AND COALESCE(reason_code, '') != ?2",
            params![id, reason],
        )?;
        if c1 + c2 + c3 > 0 {
            tx.execute("INSERT INTO events(object_type,object_id,event_type,payload_json,occurred_at)
                VALUES(CASE WHEN EXISTS(SELECT 1 FROM graphs WHERE id=?1) THEN 'graph' ELSE 'task' END,?1,'finalize_diagnostic',?2,?3)",
                params![id,serde_json::json!({"reason_code":reason}).to_string(),format_utc(Utc::now())])?;
        }
        tx.commit()?;
        Ok(())
    }

    pub fn status_events(
        &self,
        id: &str,
        cursor: u64,
    ) -> Result<(Vec<serde_json::Value>, u64, bool), StoreError> {
        let high: u64 =
            self.conn
                .query_row("SELECT COALESCE(MAX(seq), 0) FROM events", [], |r| r.get(0))?;
        if cursor > high {
            return Err(StoreError::InvalidQuery(
                "cursor is ahead of event log".into(),
            ));
        }
        let mut stmt = self.conn.prepare("SELECT seq, object_id, event_type, payload_json, occurred_at FROM events
            WHERE seq > ?1 AND seq <= ?2 AND (object_id = ?3 OR object_id IN (SELECT id FROM tasks WHERE graph_id = ?3))
            ORDER BY seq LIMIT 101")?;
        let mut events = stmt.query_map(params![cursor, high, id], |r| {
            Ok(serde_json::json!({"seq": r.get::<_, u64>(0)?, "object_id": r.get::<_, String>(1)?,
                "event_type": r.get::<_, String>(2)?, "payload": r.get::<_, String>(3)?, "occurred_at": r.get::<_, String>(4)?}))
        })?.collect::<Result<Vec<_>, _>>()?;
        for event in &mut events {
            event["payload"] = serde_json::from_str(event["payload"].as_str().unwrap())?;
        }
        let has_more = events.len() > 100;
        events.truncate(100);
        let next = if has_more {
            events.last().unwrap()["seq"].as_u64().unwrap()
        } else {
            high
        };
        Ok((events, next, has_more))
    }

    pub fn get_task_record(&self, task_id: &str) -> Result<TaskRecord, StoreError> {
        #[allow(clippy::type_complexity)]
        let row: Option<(
            String,
            String,
            Option<String>,
            Option<String>,
            String,
            String,
            Option<String>,
            String,
            String,
            String,
            String,
            Option<String>,
            u32,
            u64,
            String,
            String,
        )> = self
            .conn
            .query_row(
                "SELECT id, repo_id, graph_id, node_id, brief_json, base_oid, candidate_oid, execution_state, finalize_state, cleanup_state, reason_code, deadline_at, quality_repairs, revision, created_at, updated_at
                 FROM tasks WHERE id = ?1",
                params![task_id],
                |r| {
                    Ok((
                        r.get(0)?,
                        r.get(1)?,
                        r.get(2)?,
                        r.get(3)?,
                        r.get(4)?,
                        r.get(5)?,
                        r.get(6)?,
                        r.get(7)?,
                        r.get(8)?,
                        r.get(9)?,
                        r.get(10)?,
                        r.get(11)?,
                        r.get(12)?,
                        r.get(13)?,
                        r.get(14)?,
                        r.get(15)?,
                    ))
                },
            )
            .optional()?;

        let (
            id,
            repo_id,
            graph_id,
            node_id,
            brief_json,
            base_oid,
            candidate_oid,
            exec_str,
            fin_str,
            clean_str,
            reason_code,
            deadline_str,
            quality_repairs,
            revision,
            created_str,
            updated_str,
        ) = row.ok_or_else(|| StoreError::NotFound {
            entity: "task",
            id: task_id.to_owned(),
        })?;

        let last_event_seq: u64 = self.conn.query_row(
            "SELECT COALESCE(MAX(seq), 0) FROM events WHERE object_id = ?1",
            params![task_id],
            |r| r.get(0),
        )?;

        Ok(TaskRecord {
            id,
            repo_id,
            graph_id,
            node_id,
            brief: serde_json::from_str(&brief_json)?,
            base_oid,
            candidate_oid,
            execution_state: parse_execution_state(&exec_str)?,
            finalize_state: parse_finalize_state(&fin_str)?,
            cleanup_state: parse_cleanup_state(&clean_str)?,
            reason_code,
            deadline_at: deadline_str
                .as_deref()
                .map(|s| parse_utc(s, "tasks.deadline_at"))
                .transpose()?,
            quality_repairs,
            revision,
            last_event_seq,
            created_at: parse_utc(&created_str, "tasks.created_at")?,
            updated_at: parse_utc(&updated_str, "tasks.updated_at")?,
        })
    }

    pub fn next_queued_task(&self) -> Result<Option<TaskRecord>, StoreError> {
        let next_id: Option<String> = self
            .conn
            .query_row(
                "SELECT id FROM tasks WHERE execution_state = 'queued' ORDER BY created_at ASC, id ASC LIMIT 1",
                [],
                |r| r.get(0),
            )
            .optional()?;
        match next_id {
            Some(id) => self.get_task_record(&id).map(Some),
            None => Ok(None),
        }
    }

    pub fn get_repo(&self, repo_id: &str) -> Result<RepoRecord, StoreError> {
        let row: Option<(String, String, String, u32)> = self
            .conn
            .query_row(
                "SELECT id, root, target_ref, policy_version FROM repos WHERE id = ?1",
                params![repo_id],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
            )
            .optional()?;
        let (id, root, target_ref, policy_version) = row.ok_or_else(|| StoreError::NotFound {
            entity: "repo",
            id: repo_id.to_owned(),
        })?;
        Ok(RepoRecord {
            id,
            root,
            target_ref,
            policy_version,
        })
    }

    pub fn finish_attempt(
        &mut self,
        attempt_id: &str,
        status: &str,
        failure_class: Option<FailureClass>,
        reason_code: Option<&str>,
        session_id: Option<&str>,
    ) -> Result<(), StoreError> {
        self.finish_attempt_inner(
            attempt_id,
            status,
            failure_class,
            reason_code,
            session_id,
            None,
        )
    }

    pub(crate) fn finish_attempt_with_ledger(
        &mut self,
        attempt_id: &str,
        status: &str,
        reason_code: &str,
        session_id: Option<&str>,
        ledger: &NewLedgerEntry,
    ) -> Result<(), StoreError> {
        self.finish_attempt_inner(
            attempt_id,
            status,
            ledger.failure_class,
            Some(reason_code),
            session_id,
            Some(ledger),
        )
    }

    pub(crate) fn finish_execute_attempt_and_start_validation(
        &mut self,
        attempt_id: &str,
        expected_revision: u64,
        candidate_oid: &str,
        session_id: &str,
        ledger: &NewLedgerEntry,
    ) -> Result<Option<TaskSnapshot>, StoreError> {
        self.ensure_writable()?;
        let now_str = format_utc(ledger.occurred_at);
        let task_id = &ledger.object_id;
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        if !finish_active_attempt(
            &tx,
            attempt_id,
            "completed",
            None,
            Some("worker_completed"),
            Some(session_id),
            &now_str,
        )? {
            return Ok(None);
        }
        insert_ledger_entry(&tx, ledger)?;

        let snapshot = match Self::update_task_execution_state(
            &tx,
            task_id,
            expected_revision,
            ExecutionState::Verifying,
            "verifying_candidate",
            Some(candidate_oid),
            &now_str,
        ) {
            Ok(snapshot) => {
                tx.execute(
                    "UPDATE tasks SET validation_active = 1, validation_started_at = ?2 WHERE id = ?1",
                    params![
                        task_id,
                        ledger.occurred_at.to_rfc3339_opts(SecondsFormat::Millis, true)
                    ],
                )?;
                Some(snapshot)
            }
            // Cancellation can win the CAS while the attempt is still active.
            // Its export still needs the completed attempt's duration and usage.
            Err(StoreError::CasConflict { .. } | StoreError::InvalidTransition { .. }) => None,
            Err(err) => return Err(err),
        };
        let pending = snapshot.is_none() && has_pending_terminal_event(&tx, task_id)?;
        tx.commit()?;
        if pending {
            self.flush_terminal_events();
        }
        Ok(snapshot)
    }

    fn finish_attempt_inner(
        &mut self,
        attempt_id: &str,
        status: &str,
        failure_class: Option<FailureClass>,
        reason_code: Option<&str>,
        session_id: Option<&str>,
        ledger: Option<&NewLedgerEntry>,
    ) -> Result<(), StoreError> {
        self.ensure_writable()?;
        let now_str = format_utc(Utc::now());
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        if finish_active_attempt(
            &tx,
            attempt_id,
            status,
            failure_class,
            reason_code,
            session_id,
            &now_str,
        )? {
            if let Some(entry) = ledger {
                insert_ledger_entry(&tx, entry)?;
            }
        }
        let terminal_event_pending: bool = tx.query_row(
            "SELECT EXISTS (
                 SELECT 1 FROM attempts
                 JOIN terminal_task_events event ON attempts.task_id = event.task_id
                 WHERE attempts.id = ?1 AND event.exported = 0
             )",
            params![attempt_id],
            |row| row.get(0),
        )?;
        tx.commit()?;
        if terminal_event_pending {
            self.flush_terminal_events();
        }
        Ok(())
    }

    pub fn upsert_worker_session(
        &mut self,
        task_id: &str,
        worker: Worker,
        model: &str,
        external_session_id: &str,
    ) -> Result<(), StoreError> {
        self.ensure_writable()?;
        let now_str = format_utc(Utc::now());
        let id = format!("ws_{}", Uuid::new_v4().simple());
        self.conn.execute(
            "INSERT INTO worker_sessions (id, task_id, worker, model, worktree_id, external_session_id, created_at, updated_at)
             VALUES (?1, ?2, ?3, ?4, NULL, ?5, ?6, ?6)
             ON CONFLICT(task_id, worker, external_session_id) DO UPDATE SET
                model = excluded.model,
                updated_at = excluded.updated_at",
            params![id, task_id, worker.as_str(), model, external_session_id, now_str],
        )?;
        Ok(())
    }

    pub fn transition_for_quality_repair(
        &mut self,
        task_id: &str,
        expected_revision: u64,
        reason_code: &str,
        ledger_entry: Option<&NewLedgerEntry>,
    ) -> Result<TaskSnapshot, StoreError> {
        self.ensure_writable()?;
        let now_str = format_utc(Utc::now());
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;

        #[allow(clippy::type_complexity)]
        let row: Option<(
            String,
            String,
            String,
            u64,
            String,
            String,
            Option<String>,
            Option<String>,
            u32,
        )> = tx
            .query_row(
                "SELECT execution_state, finalize_state, cleanup_state, revision, repo_id, base_oid, candidate_oid, deadline_at, quality_repairs
                 FROM tasks WHERE id = ?1",
                params![task_id],
                |r| {
                    Ok((
                        r.get(0)?,
                        r.get(1)?,
                        r.get(2)?,
                        r.get(3)?,
                        r.get(4)?,
                        r.get(5)?,
                        r.get(6)?,
                        r.get(7)?,
                        r.get(8)?,
                    ))
                },
            )
            .optional()?;

        let (
            exec_str,
            fin_str,
            clean_str,
            current_rev,
            repo_id,
            base_oid,
            candidate_oid,
            deadline_str,
            quality_repairs,
        ) = row.ok_or_else(|| StoreError::NotFound {
            entity: "task",
            id: task_id.to_owned(),
        })?;

        if current_rev != expected_revision {
            return Err(StoreError::CasConflict {
                task_id: task_id.to_owned(),
                expected_revision,
            });
        }

        let from_state = parse_execution_state(&exec_str)?;
        if !from_state.can_transition_to(ExecutionState::Running) {
            return Err(StoreError::InvalidTransition {
                from: from_state,
                to: ExecutionState::Running,
            });
        }

        let updated = tx.execute(
            "UPDATE tasks
             SET execution_state = 'running',
                 reason_code = ?1,
                 quality_repairs = quality_repairs + 1,
                 revision = revision + 1,
                 updated_at = ?2
             WHERE id = ?3 AND revision = ?4",
            params![reason_code, now_str, task_id, expected_revision],
        )?;
        if updated != 1 {
            return Err(StoreError::CasConflict {
                task_id: task_id.to_owned(),
                expected_revision,
            });
        }

        tx.execute(
            "INSERT INTO events (object_type, object_id, event_type, payload_json, occurred_at)
             VALUES ('task', ?1, 'task_state_changed', ?2, ?3)",
            params![
                task_id,
                serde_json::json!({
                    "from": from_state.as_str(),
                    "to": ExecutionState::Running.as_str(),
                    "reason_code": reason_code,
                    "quality_repairs": quality_repairs + 1,
                    "revision": expected_revision + 1
                })
                .to_string(),
                now_str
            ],
        )?;
        let event_seq = u64::try_from(tx.last_insert_rowid()).unwrap_or(0);

        if let Some(entry) = ledger_entry {
            insert_ledger_entry(&tx, entry)?;
        }

        tx.commit()?;
        Ok(TaskSnapshot {
            id: task_id.to_owned(),
            repo_id,
            base_oid,
            candidate_oid,
            execution_state: ExecutionState::Running,
            finalize_state: parse_finalize_state(&fin_str)?,
            cleanup_state: parse_cleanup_state(&clean_str)?,
            reason_code: reason_code.to_owned(),
            deadline_at: deadline_str
                .as_deref()
                .map(|s| parse_utc(s, "tasks.deadline_at"))
                .transpose()?,
            quality_repairs: quality_repairs + 1,
            revision: expected_revision + 1,
            last_event_seq: event_seq,
        })
    }

    #[allow(clippy::too_many_arguments)]
    pub fn record_check_run(
        &mut self,
        task_id: &str,
        candidate_oid: &str,
        input_digest: &str,
        check_id: &str,
        verdict: &str,
        deadline_at: DateTime<Utc>,
        evidence_artifact_id: Option<&str>,
    ) -> Result<String, StoreError> {
        self.ensure_writable()?;
        let id = format!("chk_{}", Uuid::new_v4().simple());
        let now_str = format_utc(Utc::now());
        self.conn.execute(
            "INSERT INTO check_runs (id, task_id, candidate_oid, input_digest, check_id, verdict, deadline_at, evidence_artifact_id, created_at)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)",
            params![
                id,
                task_id,
                candidate_oid,
                input_digest,
                check_id,
                verdict,
                format_utc(deadline_at),
                evidence_artifact_id,
                now_str
            ],
        )?;
        Ok(id)
    }

    pub fn list_check_runs(&self, task_id: &str) -> Result<BTreeMap<String, String>, StoreError> {
        read_check_runs(&self.conn, task_id)
    }

    pub fn list_task_artifacts(
        &self,
        task_id: &str,
    ) -> Result<BTreeMap<String, String>, StoreError> {
        let mut stmt = self.conn.prepare(
            "SELECT kind, id FROM artifacts WHERE task_id = ?1 ORDER BY created_at ASC, rowid ASC",
        )?;
        let rows = stmt.query_map(params![task_id], |r| {
            Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
        })?;
        let mut map = BTreeMap::new();
        for row in rows {
            let (kind, id) = row?;
            map.insert(kind, id);
        }
        Ok(map)
    }

    pub fn latest_attempt_worker(&self, task_id: &str) -> Result<Option<Worker>, StoreError> {
        let raw: Option<String> = self
            .conn
            .query_row(
                "SELECT worker FROM attempts WHERE task_id = ?1 AND stage = 'execute' ORDER BY attempt_no DESC LIMIT 1",
                params![task_id],
                |r| r.get(0),
            )
            .optional()?;
        raw.map(|s| {
            serde_json::from_value(serde_json::Value::String(s)).map_err(|err| {
                StoreError::CorruptData {
                    field: "attempts.worker",
                    detail: err.to_string(),
                }
            })
        })
        .transpose()
    }

    pub(crate) fn latest_attempt_effort_source(
        &self,
        task_id: &str,
    ) -> Result<Option<String>, StoreError> {
        Ok(self.conn.query_row(
            "SELECT CASE WHEN worker = 'sol' THEN effort_source END FROM attempts WHERE task_id = ?1 AND stage = 'execute' ORDER BY attempt_no DESC LIMIT 1",
            params![task_id], |r| r.get(0),
        ).optional()?.flatten())
    }

    pub fn record_task_acceptance(
        &mut self,
        task_id: &str,
        acceptance: Acceptance,
        diff: Option<&DiffSummary>,
    ) -> Result<(), StoreError> {
        self.ensure_writable()?;
        insert_task_acceptance(
            &self.conn,
            task_id,
            acceptance,
            diff,
            &format_utc(Utc::now()),
        )?;
        Ok(())
    }

    pub(crate) fn complete_validation(
        &mut self,
        task: &TaskRecord,
        candidate_oid: &str,
        checks: &BTreeMap<String, String>,
        acceptance: Acceptance,
        diff: Option<&DiffSummary>,
        ledger_entry: &NewLedgerEntry,
    ) -> Result<(), StoreError> {
        self.ensure_writable()?;
        let now = ledger_entry.occurred_at;
        let now_str = format_utc(now);
        let deadline = format_utc(task.deadline_at.unwrap_or(now));
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;

        // The marker release and result writes become visible together at commit.
        let cleared = tx.execute(
            "UPDATE tasks SET validation_active = 0, validation_started_at = NULL
             WHERE id = ?1 AND validation_active = 1",
            params![task.id],
        )?;
        if cleared == 0 {
            return Ok(());
        }
        // A repair may change the set of checks. Keep the audit rows, but never
        // mix an earlier run's proof with the current validation.
        tx.execute(
            "INSERT INTO runtime_state(key,value,updated_at)
             SELECT ?1, CAST(COALESCE(MAX(rowid),0) AS TEXT), ?2 FROM check_runs WHERE task_id=?3
             ON CONFLICT(key) DO UPDATE SET value=excluded.value,updated_at=excluded.updated_at",
            params![format!("validation_floor:{}", task.id), now_str, task.id],
        )?;
        for (check_id, verdict) in checks {
            let id = format!("chk_{}", Uuid::new_v4().simple());
            tx.execute(
                "INSERT INTO check_runs (id, task_id, candidate_oid, input_digest, check_id, verdict, deadline_at, evidence_artifact_id, created_at)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, NULL, ?8)",
                params![
                    id,
                    task.id,
                    candidate_oid,
                    task.base_oid,
                    check_id,
                    verdict,
                    deadline,
                    now_str
                ],
            )?;
        }

        insert_task_acceptance(&tx, &task.id, acceptance, diff, &now_str)?;
        insert_ledger_entry(&tx, ledger_entry)?;
        let pending = has_pending_terminal_event(&tx, &task.id)?;
        tx.commit()?;
        if pending {
            self.flush_terminal_events();
        }
        Ok(())
    }

    pub fn get_task_acceptance(
        &self,
        task_id: &str,
    ) -> Result<(Acceptance, Option<DiffSummary>), StoreError> {
        let payload_json: Option<String> = self
            .conn
            .query_row(
                "SELECT payload_json FROM events
                 WHERE object_id = ?1 AND event_type = 'task_acceptance_recorded'
                 ORDER BY seq DESC LIMIT 1",
                params![task_id],
                |r| r.get(0),
            )
            .optional()?;
        match payload_json {
            Some(raw) => {
                #[derive(Deserialize)]
                struct AcceptancePayload {
                    acceptance: Acceptance,
                    diff: Option<DiffSummary>,
                }
                let parsed: AcceptancePayload = serde_json::from_str(&raw)?;
                Ok((parsed.acceptance, parsed.diff))
            }
            None => Ok((Acceptance::NotRun, None)),
        }
    }

    pub fn save_decision_token(
        &mut self,
        task_id: &str,
        token: &str,
        binding: &DecisionBinding,
    ) -> Result<(), StoreError> {
        self.ensure_writable()?;
        let key = format!("decision_token:{task_id}");
        let value = serde_json::json!({
            "token": token,
            "binding": binding,
        })
        .to_string();
        let now_str = format_utc(Utc::now());
        self.conn.execute(
            "INSERT INTO runtime_state (key, value, updated_at)
             VALUES (?1, ?2, ?3)
             ON CONFLICT(key) DO UPDATE SET value = excluded.value, updated_at = excluded.updated_at",
            params![key, value, now_str],
        )?;
        Ok(())
    }

    pub fn get_decision_token(
        &self,
        task_id: &str,
    ) -> Result<Option<(String, DecisionBinding)>, StoreError> {
        let key = format!("decision_token:{task_id}");
        let raw: Option<String> = self
            .conn
            .query_row(
                "SELECT value FROM runtime_state WHERE key = ?1",
                params![key],
                |r| r.get(0),
            )
            .optional()?;
        match raw {
            Some(json) => {
                #[derive(Deserialize)]
                struct Stored {
                    token: String,
                    binding: DecisionBinding,
                }
                let parsed: Stored = serde_json::from_str(&json)?;
                Ok(Some((parsed.token, parsed.binding)))
            }
            None => Ok(None),
        }
    }

    pub fn save_graph_decision_token(
        &mut self,
        graph_id: &str,
        token: &str,
        binding: &GraphDecisionBinding,
    ) -> Result<(), StoreError> {
        self.ensure_writable()?;
        let key = format!("graph_decision_token:{graph_id}");
        let value = serde_json::json!({
            "token": token,
            "binding": binding,
        })
        .to_string();
        let now_str = format_utc(Utc::now());
        self.conn.execute(
            "INSERT INTO runtime_state (key, value, updated_at)
             VALUES (?1, ?2, ?3)
             ON CONFLICT(key) DO UPDATE SET value = excluded.value, updated_at = excluded.updated_at",
            params![key, value, now_str],
        )?;
        Ok(())
    }

    pub fn get_graph_decision_token(
        &self,
        graph_id: &str,
    ) -> Result<Option<(String, GraphDecisionBinding)>, StoreError> {
        let key = format!("graph_decision_token:{graph_id}");
        let raw: Option<String> = self
            .conn
            .query_row(
                "SELECT value FROM runtime_state WHERE key = ?1",
                params![key],
                |r| r.get(0),
            )
            .optional()?;
        match raw {
            Some(json) => {
                #[derive(Deserialize)]
                struct Stored {
                    token: String,
                    binding: GraphDecisionBinding,
                }
                let parsed: Stored = serde_json::from_str(&json)?;
                Ok(Some((parsed.token, parsed.binding)))
            }
            None => Ok(None),
        }
    }

    pub fn check_idempotency(
        &self,
        tool: &str,
        request_id: &str,
        payload_sha256: &str,
    ) -> Result<Option<String>, StoreError> {
        let existing: Option<(String, String)> = self
            .conn
            .query_row(
                "SELECT payload_sha256, receipt_json FROM requests WHERE tool = ?1 AND request_id = ?2",
                params![tool, request_id],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()?;
        match existing {
            Some((stored_sha, response_json)) => {
                if stored_sha == payload_sha256 {
                    Ok(Some(response_json))
                } else {
                    Err(StoreError::IdempotencyConflict {
                        tool: tool.to_owned(),
                        request_id: request_id.to_owned(),
                    })
                }
            }
            None => Ok(None),
        }
    }

    pub fn save_idempotency(
        &mut self,
        tool: &str,
        request_id: &str,
        payload_sha256: &str,
        response_json: &str,
    ) -> Result<(), StoreError> {
        self.ensure_writable()?;
        let now_str = format_utc(Utc::now());
        self.conn.execute(
            "INSERT INTO requests (tool, request_id, payload_sha256, receipt_json, created_at)
             VALUES (?1, ?2, ?3, ?4, ?5)",
            params![tool, request_id, payload_sha256, response_json, now_str],
        )?;
        Ok(())
    }

    pub fn finalize_task(
        &mut self,
        task_id: &str,
        to_finalize: FinalizeState,
        to_cleanup: CleanupState,
        reason_code: &str,
        record: &NewFinalizationRecord,
    ) -> Result<TaskSnapshot, StoreError> {
        self.ensure_writable()?;
        let now_str = format_utc(Utc::now());
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;

        #[allow(clippy::type_complexity)]
        let row: Option<(
            String,
            String,
            String,
            u64,
            String,
            String,
            Option<String>,
            Option<String>,
            u32,
        )> = tx
            .query_row(
                "SELECT execution_state, finalize_state, cleanup_state, revision, repo_id, base_oid, candidate_oid, deadline_at, quality_repairs
                 FROM tasks WHERE id = ?1",
                params![task_id],
                |r| {
                    Ok((
                        r.get(0)?,
                        r.get(1)?,
                        r.get(2)?,
                        r.get(3)?,
                        r.get(4)?,
                        r.get(5)?,
                        r.get(6)?,
                        r.get(7)?,
                        r.get(8)?,
                    ))
                },
            )
            .optional()?;

        let (
            exec_str,
            fin_str,
            clean_str,
            revision,
            repo_id,
            base_oid,
            candidate_oid,
            deadline_str,
            quality_repairs,
        ) = row.ok_or_else(|| StoreError::NotFound {
            entity: "task",
            id: task_id.to_owned(),
        })?;

        let exec_state = parse_execution_state(&exec_str)?;
        let existing_fin_id: Option<(String, String)> = tx
            .query_row(
                "SELECT id, phase FROM finalizations
                 WHERE object_type = 'task' AND object_id = ?1 AND approved_digest = ?2
                 ORDER BY created_at DESC, rowid DESC LIMIT 1",
                params![task_id, record.approved_digest],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()?;

        if let Some((fin_id, phase)) = existing_fin_id {
            if phase == to_finalize.as_str() && fin_str == to_finalize.as_str() {
                let last_seq: u64 = tx
                    .query_row(
                        "SELECT COALESCE(MAX(seq), 0) FROM events WHERE object_id = ?1",
                        params![task_id],
                        |r| r.get(0),
                    )
                    .unwrap_or(0);
                tx.commit()?;
                return Ok(TaskSnapshot {
                    id: task_id.to_owned(),
                    repo_id,
                    base_oid,
                    candidate_oid,
                    execution_state: exec_state,
                    finalize_state: parse_finalize_state(&fin_str)?,
                    cleanup_state: parse_cleanup_state(&clean_str)?,
                    reason_code: reason_code.to_owned(),
                    deadline_at: deadline_str
                        .as_deref()
                        .map(|s| parse_utc(s, "tasks.deadline_at"))
                        .transpose()?,
                    quality_repairs,
                    revision,
                    last_event_seq: last_seq,
                });
            }
            let _ = fin_id;
        }

        tx.execute(
            "UPDATE tasks
             SET finalize_state = ?1,
                 cleanup_state = ?2,
                 updated_at = ?3
             WHERE id = ?4",
            params![to_finalize.as_str(), to_cleanup.as_str(), now_str, task_id],
        )?;

        if matches!(
            to_finalize,
            FinalizeState::Merged | FinalizeState::Discarded
        ) {
            tx.execute(
                "DELETE FROM path_reservations WHERE task_id = ?1",
                params![task_id],
            )?;
        }

        let fin_id = format!("fin_{}", Uuid::new_v4().simple());
        tx.execute(
            "INSERT INTO finalizations (id, object_type, object_id, approved_digest, action, target_ref, old_oid, new_oid, phase, cleanup_state, reason_code, created_at, updated_at)
             VALUES (?1, 'task', ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?11)",
            params![
                fin_id,
                record.task_id,
                record.approved_digest,
                record.action.as_str(),
                record.target_ref,
                record.old_oid,
                record.new_oid,
                record.phase,
                record.cleanup_state.as_str(),
                record.reason_code,
                now_str
            ],
        )?;

        tx.execute(
            "INSERT INTO events (object_type, object_id, event_type, payload_json, occurred_at)
             VALUES ('task', ?1, 'task_finalized', ?2, ?3)",
            params![
                task_id,
                serde_json::json!({
                    "finalize_state": to_finalize.as_str(),
                    "cleanup_state": to_cleanup.as_str(),
                    "reason_code": reason_code,
                    "finalization_id": fin_id,
                })
                .to_string(),
                now_str
            ],
        )?;
        let event_seq = u64::try_from(tx.last_insert_rowid()).unwrap_or(0);

        tx.commit()?;
        Ok(TaskSnapshot {
            id: task_id.to_owned(),
            repo_id,
            base_oid,
            candidate_oid,
            execution_state: exec_state,
            finalize_state: to_finalize,
            cleanup_state: to_cleanup,
            reason_code: reason_code.to_owned(),
            deadline_at: deadline_str
                .as_deref()
                .map(|s| parse_utc(s, "tasks.deadline_at"))
                .transpose()?,
            quality_repairs,
            revision,
            last_event_seq: event_seq,
        })
    }

    pub fn register_worktree(
        &mut self,
        task_id: &str,
        repo_id: &str,
        branch_name: &str,
        root_path: &Path,
        base_oid: &str,
    ) -> Result<String, StoreError> {
        self.ensure_writable()?;
        let id = format!("wt_{}", Uuid::new_v4().simple());
        let now_str = format_utc(Utc::now());
        let root_str = root_path.to_string_lossy().into_owned();
        self.conn.execute(
            "INSERT INTO worktrees (id, task_id, repo_id, branch_name, root_path, base_oid, head_oid, write_locked, cleanup_state, created_at, updated_at)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?6, 1, 'none', ?7, ?7)",
            params![id, task_id, repo_id, branch_name, root_str, base_oid, now_str],
        )?;
        Ok(id)
    }

    pub fn get_task_worktree(&self, task_id: &str) -> Result<Option<WorktreeRecord>, StoreError> {
        type WorktreeRow = (
            String,
            String,
            String,
            String,
            String,
            String,
            Option<String>,
            String,
        );
        let row: Option<WorktreeRow> = self
            .conn
            .query_row(
                "SELECT id, task_id, repo_id, branch_name, root_path, base_oid, head_oid, cleanup_state
                 FROM worktrees WHERE task_id = ?1 ORDER BY created_at DESC, rowid DESC LIMIT 1",
                params![task_id],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?, r.get(5)?, r.get(6)?, r.get(7)?)),
            )
            .optional()?;
        row.map(
            |(id, task_id, repo_id, branch_name, root_path, base_oid, head_oid, clean_str)| {
                Ok(WorktreeRecord {
                    id,
                    task_id,
                    repo_id,
                    branch_name,
                    root_path,
                    base_oid,
                    head_oid,
                    cleanup_state: parse_cleanup_state(&clean_str)?,
                })
            },
        )
        .transpose()
    }

    pub fn update_task_base_oid(
        &mut self,
        task_id: &str,
        base_oid: &str,
    ) -> Result<(), StoreError> {
        self.ensure_writable()?;
        let now_str = format_utc(Utc::now());
        let updated = self.conn.execute(
            "UPDATE tasks SET base_oid = ?1, updated_at = ?2 WHERE id = ?3",
            params![base_oid, now_str, task_id],
        )?;
        if updated != 1 {
            return Err(StoreError::NotFound {
                entity: "task",
                id: task_id.to_owned(),
            });
        }
        Ok(())
    }

    pub fn update_worktree_cleanup(
        &mut self,
        task_id: &str,
        cleanup_state: CleanupState,
        head_oid: Option<&str>,
    ) -> Result<(), StoreError> {
        self.ensure_writable()?;
        let now_str = format_utc(Utc::now());
        self.conn.execute(
            "UPDATE worktrees
             SET cleanup_state = ?1,
                 head_oid = COALESCE(?2, head_oid),
                 write_locked = CASE WHEN ?1 = 'removed' THEN 0 ELSE write_locked END,
                 updated_at = ?3
             WHERE task_id = ?4 AND (
                 cleanup_state <> ?1 OR (?2 IS NOT NULL AND head_oid IS NOT ?2)
                 OR (?1 = 'removed' AND write_locked <> 0)
             )",
            params![cleanup_state.as_str(), head_oid, now_str, task_id],
        )?;
        Ok(())
    }

    pub fn begin_finalization(
        &mut self,
        record: &NewFinalizationRecord,
    ) -> Result<String, StoreError> {
        self.begin_task_finalization(record, false, false)
    }

    pub(crate) fn begin_task_finalization(
        &mut self,
        record: &NewFinalizationRecord,
        automatic: bool,
        remove_requested: bool,
    ) -> Result<String, StoreError> {
        self.ensure_writable()?;
        let now_str = format_utc(Utc::now());
        let fin_id = format!("fin_{}", Uuid::new_v4().simple());
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let updated = match record.action {
            FinalizeAction::Merge => tx.execute(
                "UPDATE tasks
                 SET finalize_state = ?1, updated_at = ?2
                 WHERE id = ?3 AND finalize_state = 'pending' AND execution_state = 'ready'
                   AND COALESCE(auto_merge_state = 'pending', 0) = ?4",
                params![record.phase, now_str, record.task_id, automatic],
            )?,
            FinalizeAction::Discard => tx.execute(
                "UPDATE tasks
                 SET finalize_state = ?1, updated_at = ?2
                 WHERE id = ?3 AND finalize_state = 'pending'
                   AND execution_state IN ('ready', 'needs_brain', 'infra_exhausted', 'failed', 'timed_out', 'canceled', 'skipped')",
                params![record.phase, now_str, record.task_id],
            )?,
        };
        if updated != 1 {
            return Err(StoreError::FinalizeConflict {
                task_id: record.task_id.clone(),
            });
        }
        tx.execute(
            "INSERT INTO finalizations (id, object_type, object_id, approved_digest, action, target_ref, old_oid, new_oid, phase, cleanup_state, reason_code, created_at, updated_at, remove_requested)
             VALUES (?1, 'task', ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?11, ?12)",
            params![
                fin_id,
                record.task_id,
                record.approved_digest,
                record.action.as_str(),
                record.target_ref,
                record.old_oid,
                record.new_oid,
                record.phase,
                record.cleanup_state.as_str(),
                record.reason_code,
                now_str,
                remove_requested,
            ],
        )?;
        tx.commit()?;
        Ok(fin_id)
    }

    pub fn set_finalization_planned_oid(
        &mut self,
        fin_id: &str,
        planned_new_oid: &str,
    ) -> Result<(), StoreError> {
        self.ensure_writable()?;
        let now_str = format_utc(Utc::now());
        self.conn.execute(
            "UPDATE finalizations SET new_oid = ?1, updated_at = ?2 WHERE id = ?3",
            params![planned_new_oid, now_str, fin_id],
        )?;
        Ok(())
    }

    pub fn complete_finalization(
        &mut self,
        fin_id: &str,
        task_id: &str,
        to_finalize: FinalizeState,
        to_cleanup: CleanupState,
        new_oid: Option<&str>,
        reason_code: &str,
    ) -> Result<(), StoreError> {
        self.ensure_writable()?;
        let now_str = format_utc(Utc::now());
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        tx.execute(
            "UPDATE finalizations
             SET phase = ?1,
                 cleanup_state = ?2,
                 new_oid = COALESCE(?3, new_oid),
                 reason_code = ?4,
                 updated_at = ?5
             WHERE id = ?6",
            params![
                to_finalize.as_str(),
                to_cleanup.as_str(),
                new_oid,
                reason_code,
                now_str,
                fin_id
            ],
        )?;
        tx.execute(
            "UPDATE tasks
             SET finalize_state = ?1,
                 cleanup_state = ?2,
                 reason_code = ?5,
                 updated_at = ?3,
                 auto_merge_block_reason = CASE
                     WHEN auto_merge_state = 'pending' AND execution_state = 'ready' AND ?1 = 'pending'
                     THEN ?5 ELSE auto_merge_block_reason END,
                 auto_merge_state = CASE
                     WHEN auto_merge_state = 'pending' AND execution_state = 'ready' THEN
                         CASE ?1 WHEN 'merged' THEN 'merged' WHEN 'pending' THEN 'blocked' ELSE auto_merge_state END
                     ELSE auto_merge_state END
             WHERE id = ?4",
            params![to_finalize.as_str(), to_cleanup.as_str(), now_str, task_id, reason_code],
        )?;
        if matches!(
            to_finalize,
            FinalizeState::Merged | FinalizeState::Discarded
        ) {
            tx.execute(
                "DELETE FROM path_reservations WHERE task_id = ?1",
                params![task_id],
            )?;
        }
        tx.execute(
            "INSERT INTO events (object_type, object_id, event_type, payload_json, occurred_at)
             VALUES ('task', ?1, 'task_finalized', ?2, ?3)",
            params![
                task_id,
                serde_json::json!({
                    "finalize_state": to_finalize.as_str(),
                    "cleanup_state": to_cleanup.as_str(),
                    "reason_code": reason_code,
                    "finalization_id": fin_id,
                })
                .to_string(),
                now_str
            ],
        )?;
        tx.commit()?;
        Ok(())
    }

    pub fn list_merging_finalizations(&self) -> Result<Vec<FinalizationRecord>, StoreError> {
        let mut stmt = self.conn.prepare(
            "SELECT id, object_id, approved_digest, action, target_ref, old_oid, new_oid, phase, cleanup_state, reason_code, remove_requested
             FROM finalizations
             WHERE object_type = 'task' AND phase = 'merging'
             ORDER BY created_at ASC, rowid ASC",
        )?;
        let rows = stmt.query_map([], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, String>(3)?,
                r.get::<_, String>(4)?,
                r.get::<_, String>(5)?,
                r.get::<_, Option<String>>(6)?,
                r.get::<_, String>(7)?,
                r.get::<_, String>(8)?,
                r.get::<_, Option<String>>(9)?,
                r.get::<_, bool>(10)?,
            ))
        })?;
        let mut out = Vec::new();
        for row in rows {
            let (
                id,
                task_id,
                approved_digest,
                action_str,
                target_ref,
                old_oid,
                new_oid,
                phase,
                clean_str,
                reason_code,
                remove_requested,
            ) = row?;
            let action = match action_str.as_str() {
                "merge" => FinalizeAction::Merge,
                "discard" => FinalizeAction::Discard,
                _ => {
                    return Err(StoreError::CorruptData {
                        field: "finalizations.action",
                        detail: action_str,
                    })
                }
            };
            out.push(FinalizationRecord {
                id,
                task_id,
                approved_digest,
                action,
                target_ref,
                old_oid,
                new_oid,
                phase,
                cleanup_state: parse_cleanup_state(&clean_str)?,
                reason_code,
                remove_requested,
            });
        }
        Ok(out)
    }

    pub fn list_merging_graph_finalizations(&self) -> Result<Vec<FinalizationRecord>, StoreError> {
        let mut stmt = self.conn.prepare(
            "SELECT id, object_id, approved_digest, action, target_ref, old_oid, new_oid, phase, cleanup_state, reason_code, remove_requested
             FROM finalizations
             WHERE object_type = 'graph' AND phase = 'merging'
             ORDER BY created_at ASC, rowid ASC",
        )?;
        let rows = stmt.query_map([], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, String>(3)?,
                r.get::<_, String>(4)?,
                r.get::<_, String>(5)?,
                r.get::<_, Option<String>>(6)?,
                r.get::<_, String>(7)?,
                r.get::<_, String>(8)?,
                r.get::<_, Option<String>>(9)?,
                r.get::<_, bool>(10)?,
            ))
        })?;
        let mut out = Vec::new();
        for row in rows {
            let (
                id,
                graph_id,
                approved_digest,
                action_str,
                target_ref,
                old_oid,
                new_oid,
                phase,
                clean_str,
                reason_code,
                remove_requested,
            ) = row?;
            let action = match action_str.as_str() {
                "merge" => FinalizeAction::Merge,
                "discard" => FinalizeAction::Discard,
                _ => {
                    return Err(StoreError::CorruptData {
                        field: "finalizations.action",
                        detail: action_str,
                    })
                }
            };
            out.push(FinalizationRecord {
                id,
                task_id: graph_id,
                approved_digest,
                action,
                target_ref,
                old_oid,
                new_oid,
                phase,
                cleanup_state: parse_cleanup_state(&clean_str)?,
                reason_code,
                remove_requested,
            });
        }
        Ok(out)
    }

    pub fn begin_graph_finalization(
        &mut self,
        graph_id: &str,
        approved_digest: &str,
        action: FinalizeAction,
        target_ref: &str,
        old_oid: &str,
        remove_requested: bool,
    ) -> Result<String, StoreError> {
        self.ensure_writable()?;
        let now_str = format_utc(Utc::now());
        let fin_id = format!("fin_{}", Uuid::new_v4().simple());
        let phase = match action {
            FinalizeAction::Merge => FinalizeState::Merging,
            FinalizeAction::Discard => FinalizeState::Discarding,
        };
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let updated = match action {
            FinalizeAction::Merge => tx.execute(
                "UPDATE graphs
                 SET finalize_state = ?1, updated_at = ?2
                 WHERE id = ?3 AND finalize_state = 'pending' AND execution_state = 'ready'",
                params![phase.as_str(), now_str, graph_id],
            )?,
            FinalizeAction::Discard => tx.execute(
                "UPDATE graphs
                 SET finalize_state = ?1, updated_at = ?2
                 WHERE id = ?3 AND finalize_state = 'pending'
                   AND execution_state IN ('ready', 'needs_brain', 'infra_exhausted', 'failed', 'timed_out', 'canceled', 'skipped')",
                params![phase.as_str(), now_str, graph_id],
            )?,
        };
        if updated != 1 {
            return Err(StoreError::FinalizeConflict {
                task_id: graph_id.to_owned(),
            });
        }
        tx.execute(
            "INSERT INTO finalizations (id, object_type, object_id, approved_digest, action, target_ref, old_oid, new_oid, phase, cleanup_state, reason_code, created_at, updated_at, remove_requested)
             VALUES (?1, 'graph', ?2, ?3, ?4, ?5, ?6, NULL, ?7, 'none', ?7, ?8, ?8, ?9)",
            params![
                fin_id,
                graph_id,
                approved_digest,
                action.as_str(),
                target_ref,
                old_oid,
                phase.as_str(),
                now_str,
                remove_requested,
            ],
        )?;
        tx.commit()?;
        Ok(fin_id)
    }

    #[allow(clippy::too_many_arguments)]
    pub fn complete_graph_finalization(
        &mut self,
        fin_id: &str,
        graph_id: &str,
        to_finalize: FinalizeState,
        to_cleanup: CleanupState,
        new_oid: Option<&str>,
        reason_code: &str,
        result_task_ids: &[String],
    ) -> Result<(), StoreError> {
        self.ensure_writable()?;
        let now_str = format_utc(Utc::now());
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        tx.execute(
            "UPDATE finalizations
             SET phase = ?1,
                 cleanup_state = ?2,
                 new_oid = COALESCE(?3, new_oid),
                 reason_code = ?4,
                 updated_at = ?5
             WHERE id = ?6",
            params![
                to_finalize.as_str(),
                to_cleanup.as_str(),
                new_oid,
                reason_code,
                now_str,
                fin_id
            ],
        )?;
        tx.execute(
            "UPDATE graphs
             SET finalize_state = ?1,
                 reason_code = ?2,
                 updated_at = ?3
             WHERE id = ?4",
            params![to_finalize.as_str(), reason_code, now_str, graph_id],
        )?;
        if to_finalize == FinalizeState::Merged {
            for tid in result_task_ids {
                tx.execute(
                    "UPDATE tasks
                     SET finalize_state = 'merged',
                         cleanup_state = ?1,
                         updated_at = ?2
                     WHERE id = ?3",
                    params![to_cleanup.as_str(), now_str, tid],
                )?;
            }
            tx.execute(
                "DELETE FROM path_reservations WHERE task_id IN (SELECT id FROM tasks WHERE graph_id = ?1)",
                params![graph_id],
            )?;
        } else if to_finalize == FinalizeState::Discarded {
            tx.execute(
                "UPDATE tasks
                 SET finalize_state = 'discarded',
                     cleanup_state = ?1,
                     updated_at = ?2
                 WHERE graph_id = ?3",
                params![to_cleanup.as_str(), now_str, graph_id],
            )?;
            tx.execute(
                "DELETE FROM path_reservations WHERE task_id IN (SELECT id FROM tasks WHERE graph_id = ?1)",
                params![graph_id],
            )?;
        }
        tx.execute(
            "INSERT INTO events (object_type, object_id, event_type, payload_json, occurred_at)
             VALUES ('graph', ?1, 'graph_finalized', ?2, ?3)",
            params![
                graph_id,
                serde_json::json!({
                    "finalize_state": to_finalize.as_str(),
                    "cleanup_state": to_cleanup.as_str(),
                    "reason_code": reason_code,
                    "finalization_id": fin_id,
                })
                .to_string(),
                now_str
            ],
        )?;
        tx.commit()?;
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    pub fn finalize_graph(
        &mut self,
        graph_id: &str,
        approved_digest: &str,
        action: FinalizeAction,
        target_ref: &str,
        old_oid: &str,
        to_finalize: FinalizeState,
        to_cleanup: CleanupState,
        new_oid: Option<&str>,
        reason_code: &str,
        result_task_ids: &[String],
    ) -> Result<GraphRecord, StoreError> {
        self.ensure_writable()?;
        let now_str = format_utc(Utc::now());
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let existing_fin: Option<(String, String)> = tx
            .query_row(
                "SELECT id, phase FROM finalizations
                 WHERE object_type = 'graph' AND object_id = ?1 AND approved_digest = ?2
                 ORDER BY created_at DESC, rowid DESC LIMIT 1",
                params![graph_id, approved_digest],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()?;
        let graph_fin_str: String = tx
            .query_row(
                "SELECT finalize_state FROM graphs WHERE id = ?1",
                params![graph_id],
                |r| r.get(0),
            )
            .optional()?
            .ok_or_else(|| StoreError::NotFound {
                entity: "graph",
                id: graph_id.to_owned(),
            })?;

        if let Some((_fin_id, phase)) = existing_fin {
            if phase == to_finalize.as_str() && graph_fin_str == to_finalize.as_str() {
                tx.commit()?;
                return self.get_graph_record(graph_id);
            }
        }

        let fin_id = format!("fin_{}", Uuid::new_v4().simple());
        tx.execute(
            "INSERT INTO finalizations (id, object_type, object_id, approved_digest, action, target_ref, old_oid, new_oid, phase, cleanup_state, reason_code, created_at, updated_at)
             VALUES (?1, 'graph', ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?11)",
            params![
                fin_id,
                graph_id,
                approved_digest,
                action.as_str(),
                target_ref,
                old_oid,
                new_oid,
                to_finalize.as_str(),
                to_cleanup.as_str(),
                reason_code,
                now_str
            ],
        )?;
        tx.execute(
            "UPDATE graphs
             SET finalize_state = ?1,
                 reason_code = CASE WHEN ?1 = 'pending' THEN reason_code ELSE ?2 END,
                 updated_at = ?3
             WHERE id = ?4",
            params![to_finalize.as_str(), reason_code, now_str, graph_id],
        )?;
        if to_finalize == FinalizeState::Merged {
            for tid in result_task_ids {
                tx.execute(
                    "UPDATE tasks
                     SET finalize_state = 'merged',
                         cleanup_state = ?1,
                         updated_at = ?2
                     WHERE id = ?3",
                    params![to_cleanup.as_str(), now_str, tid],
                )?;
            }
            tx.execute(
                "DELETE FROM path_reservations WHERE task_id IN (SELECT id FROM tasks WHERE graph_id = ?1)",
                params![graph_id],
            )?;
        } else if to_finalize == FinalizeState::Discarded {
            tx.execute(
                "UPDATE tasks
                 SET finalize_state = 'discarded',
                     cleanup_state = ?1,
                     updated_at = ?2
                 WHERE graph_id = ?3",
                params![to_cleanup.as_str(), now_str, graph_id],
            )?;
            tx.execute(
                "DELETE FROM path_reservations WHERE task_id IN (SELECT id FROM tasks WHERE graph_id = ?1)",
                params![graph_id],
            )?;
        }
        tx.execute(
            "INSERT INTO events (object_type, object_id, event_type, payload_json, occurred_at)
             VALUES ('graph', ?1, 'graph_finalized', ?2, ?3)",
            params![
                graph_id,
                serde_json::json!({
                    "finalize_state": to_finalize.as_str(),
                    "cleanup_state": to_cleanup.as_str(),
                    "reason_code": reason_code,
                    "finalization_id": fin_id,
                })
                .to_string(),
                now_str
            ],
        )?;
        tx.commit()?;
        self.get_graph_record(graph_id)
    }

    pub fn set_runtime_kv(&mut self, key: &str, value: Option<&str>) -> Result<(), StoreError> {
        self.ensure_writable()?;
        match value {
            Some(v) => {
                let now_str = format_utc(Utc::now());
                self.conn.execute(
                    "INSERT INTO runtime_state (key, value, updated_at)
                     VALUES (?1, ?2, ?3)
                     ON CONFLICT(key) DO UPDATE SET value = excluded.value, updated_at = excluded.updated_at",
                    params![key, v, now_str],
                )?;
            }
            None => {
                self.conn
                    .execute("DELETE FROM runtime_state WHERE key = ?1", params![key])?;
            }
        }
        Ok(())
    }

    pub fn get_runtime_kv(&self, key: &str) -> Result<Option<String>, StoreError> {
        let val: Option<String> = self
            .conn
            .query_row(
                "SELECT value FROM runtime_state WHERE key = ?1",
                params![key],
                |r| r.get(0),
            )
            .optional()?;
        Ok(val)
    }

    pub(crate) fn budget_rows(&self, day: &str, task: &str) -> Result<Vec<String>, StoreError> {
        let mut stmt = self.conn.prepare(
            "SELECT value FROM runtime_state WHERE key GLOB 'spending:*'
             AND (json_extract(value, '$.day')=?1 OR json_extract(value, '$.task')=?2)",
        )?;
        let rows = stmt.query_map(params![day, task], |r| r.get(0))?;
        Ok(rows.collect::<Result<_, _>>()?)
    }

    pub fn list_runtime_kv_prefix(
        &self,
        prefix: &str,
    ) -> Result<Vec<(String, String)>, StoreError> {
        let mut stmt = self.conn.prepare(
            "SELECT key, value FROM runtime_state WHERE substr(key, 1, length(?1)) = ?1 ORDER BY key ASC",
        )?;
        let rows = stmt.query_map(params![prefix], |r| Ok((r.get(0)?, r.get(1)?)))?;
        let mut out = Vec::new();
        for row in rows {
            out.push(row?);
        }
        Ok(out)
    }

    pub fn set_heartbeat(
        &mut self,
        status: &str,
        now_utc: DateTime<Utc>,
    ) -> Result<(), StoreError> {
        self.ensure_writable()?;
        phase2::write_heartbeat(&self.conn, status, now_utc)
    }

    pub fn get_heartbeat(&self) -> Result<Option<HeartbeatState>, StoreError> {
        phase2::read_heartbeat(&self.conn)
    }

    #[allow(clippy::too_many_lines)]
    pub fn enqueue_graph_idempotent(
        &mut self,
        tool: &str,
        request_id: &str,
        graph_spec: &GraphSpec,
        default_base_oid: &str,
        defaults: TaskDefaults,
    ) -> Result<GraphEnqueueOutcome, StoreError> {
        self.enqueue_graph_idempotent_with_policy(
            tool,
            request_id,
            graph_spec,
            default_base_oid,
            defaults,
            PathConflictPolicy::Serialize,
        )
    }

    #[allow(clippy::too_many_lines)]
    pub fn enqueue_graph_idempotent_with_policy(
        &mut self,
        tool: &str,
        request_id: &str,
        graph_spec: &GraphSpec,
        default_base_oid: &str,
        defaults: TaskDefaults,
        policy: PathConflictPolicy,
    ) -> Result<GraphEnqueueOutcome, StoreError> {
        self.ensure_writable()?;
        graph_spec.validate_with_defaults(defaults)?;
        if let Err(conflict) = validate_graph_write_conflicts(graph_spec) {
            return Err(StoreError::PathConflict {
                conflicting_id: format!("{}, {}", conflict.node_a, conflict.node_b),
                overlap_rule: conflict.overlap_rule,
            });
        }

        let payload_sha256 = hash_request_payload(tool, graph_spec, default_base_oid)?;

        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        require_client_online(&tx, self.client_configuration.as_ref())?;
        if let Some(receipt_json) =
            replay_graph_request(&tx, tool, request_id, graph_spec, default_base_oid)?
        {
            let mut outcome: GraphEnqueueOutcome = serde_json::from_str(&receipt_json)?;
            outcome.deduplicated = true;
            tx.commit()?;
            return Ok(outcome);
        }

        let repo_exists: Option<String> = tx
            .query_row(
                "SELECT id FROM repos WHERE id = ?1 AND is_adhoc = 0 AND active = 1",
                params![graph_spec.repo_id],
                |row| row.get(0),
            )
            .optional()?;
        if repo_exists.is_none() {
            return Err(StoreError::UnknownRepo(graph_spec.repo_id.clone()));
        }

        if policy == PathConflictPolicy::Reject {
            for node in &graph_spec.nodes {
                if node.brief.access == Access::Write {
                    let node_proj = project_allowed_globs(&node.brief.allowed_globs);
                    check_repo_write_conflicts_tx(&tx, &graph_spec.repo_id, &node_proj)?;
                }
            }
        }

        let now = Utc::now();
        let now_str = format_utc(now);
        let graph_deadline_str = if let Some(secs) = graph_spec.graph_deadline_s {
            let delta = i64::try_from(secs)
                .ok()
                .and_then(TimeDelta::try_seconds)
                .ok_or_else(|| {
                    ValidationError::new(
                        "graph_deadline_s",
                        "must be a positive supported duration",
                    )
                })?;
            Some(format_utc(now + delta))
        } else {
            None
        };

        let graph_id = format!("g_{}", Uuid::new_v4().simple());
        let result_node_ids_json = serde_json::to_string(&graph_spec.result_node_ids)?;
        let auto_merge_requested = graph_spec.auto_merge.is_some()
            || graph_spec
                .nodes
                .iter()
                .any(|n| n.brief.auto_merge.is_some());

        tx.execute(
            "INSERT INTO graphs (
                id, repo_id, result_node_ids_json, execution_state, finalize_state,
                reason_code, deadline_at, revision, created_at, updated_at, auto_merge_requested
             ) VALUES (?1, ?2, ?3, 'queued', 'pending', 'queued', ?4, 0, ?5, ?5, ?6)",
            params![
                graph_id,
                graph_spec.repo_id,
                result_node_ids_json,
                graph_deadline_str,
                now_str,
                auto_merge_requested,
            ],
        )?;

        let mut node_task_ids = BTreeMap::new();
        for node in &graph_spec.nodes {
            let task_id = format!("t_{}", Uuid::new_v4().simple());
            let resolved_brief = node.brief.with_defaults(defaults)?;
            let brief_json = serde_json::to_string(&resolved_brief)?;

            tx.execute(
                "INSERT INTO tasks (
                    id, repo_id, graph_id, node_id, brief_json, base_oid, candidate_oid,
                    execution_state, finalize_state, cleanup_state, reason_code, deadline_at,
                    quality_repairs, revision, created_at, updated_at
                 ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, NULL, 'queued', 'pending', 'none', 'queued', NULL, 0, 0, ?7, ?7)",
                params![
                    task_id,
                    graph_spec.repo_id,
                    graph_id,
                    node.node_id,
                    brief_json,
                    default_base_oid,
                    now_str
                ],
            )?;
            node_task_ids.insert(node.node_id.clone(), task_id);
        }

        for node in &graph_spec.nodes {
            let to_task_id = &node_task_ids[&node.node_id];
            for dep in &node.depends_on {
                let from_task_id = &node_task_ids[dep];
                tx.execute(
                    "INSERT OR IGNORE INTO graph_edges (from_task_id, to_task_id, edge_kind) VALUES (?1, ?2, 'depends_on')",
                    params![from_task_id, to_task_id],
                )?;
            }
            if let Some(base_from) = &node.base_from {
                let from_task_id = &node_task_ids[base_from];
                tx.execute(
                    "INSERT OR IGNORE INTO graph_edges (from_task_id, to_task_id, edge_kind) VALUES (?1, ?2, 'base_from')",
                    params![from_task_id, to_task_id],
                )?;
            }
            if let Some(review_of) = &node.review_of {
                let from_task_id = &node_task_ids[review_of];
                tx.execute(
                    "INSERT OR IGNORE INTO graph_edges (from_task_id, to_task_id, edge_kind) VALUES (?1, ?2, 'review_of')",
                    params![from_task_id, to_task_id],
                )?;
            }
        }

        tx.execute(
            "INSERT INTO events (object_type, object_id, event_type, payload_json, occurred_at)
             VALUES ('graph', ?1, 'graph_enqueued', ?2, ?3)",
            params![
                graph_id,
                serde_json::json!({
                    "repo_id": graph_spec.repo_id,
                    "node_count": graph_spec.nodes.len(),
                })
                .to_string(),
                now_str
            ],
        )?;
        let event_seq = u64::try_from(tx.last_insert_rowid()).unwrap_or(0);

        let outcome = GraphEnqueueOutcome {
            graph_id,
            execution_state: ExecutionState::Queued,
            node_task_ids,
            event_seq,
            deduplicated: false,
        };
        let receipt_json = serde_json::to_string(&outcome)?;
        tx.execute(
            "INSERT INTO requests (tool, request_id, payload_sha256, receipt_json, created_at)
             VALUES (?1, ?2, ?3, ?4, ?5)",
            params![tool, request_id, payload_sha256, receipt_json, now_str],
        )?;

        tx.commit()?;
        Ok(outcome)
    }

    pub fn get_graph_record(&self, graph_id: &str) -> Result<GraphRecord, StoreError> {
        #[allow(clippy::type_complexity)]
        let row: Option<(
            String,
            String,
            String,
            String,
            String,
            String,
            Option<String>,
            u64,
            String,
            String,
        )> = self
            .conn
            .query_row(
                "SELECT id, repo_id, result_node_ids_json, execution_state, finalize_state, reason_code, deadline_at, revision, created_at, updated_at
                 FROM graphs WHERE id = ?1",
                params![graph_id],
                |r| {
                    Ok((
                        r.get(0)?,
                        r.get(1)?,
                        r.get(2)?,
                        r.get(3)?,
                        r.get(4)?,
                        r.get(5)?,
                        r.get(6)?,
                        r.get(7)?,
                        r.get(8)?,
                        r.get(9)?,
                    ))
                },
            )
            .optional()?;

        let (
            id,
            repo_id,
            result_node_ids_json,
            exec_str,
            fin_str,
            reason_code,
            deadline_str,
            revision,
            created_str,
            updated_str,
        ) = row.ok_or_else(|| StoreError::NotFound {
            entity: "graph",
            id: graph_id.to_owned(),
        })?;

        let last_event_seq: u64 = self.conn.query_row(
            "SELECT COALESCE(MAX(seq), 0) FROM events WHERE object_id = ?1",
            params![graph_id],
            |r| r.get(0),
        )?;

        Ok(GraphRecord {
            id,
            repo_id,
            result_node_ids: serde_json::from_str(&result_node_ids_json)?,
            execution_state: parse_execution_state(&exec_str)?,
            finalize_state: parse_finalize_state(&fin_str)?,
            reason_code,
            deadline_at: deadline_str
                .as_deref()
                .map(|s| parse_utc(s, "graphs.deadline_at"))
                .transpose()?,
            revision,
            last_event_seq,
            created_at: parse_utc(&created_str, "graphs.created_at")?,
            updated_at: parse_utc(&updated_str, "graphs.updated_at")?,
        })
    }

    pub fn list_graph_tasks(&self, graph_id: &str) -> Result<Vec<TaskRecord>, StoreError> {
        let mut stmt = self.conn.prepare(
            "SELECT id FROM tasks WHERE graph_id = ?1 ORDER BY created_at ASC, rowid ASC",
        )?;
        let rows = stmt.query_map(params![graph_id], |r| r.get::<_, String>(0))?;
        let mut tasks = Vec::new();
        for row in rows {
            tasks.push(self.get_task_record(&row?)?);
        }
        Ok(tasks)
    }

    pub fn list_graph_edges(&self, graph_id: &str) -> Result<Vec<GraphEdgeRecord>, StoreError> {
        let mut stmt = self.conn.prepare(
            "SELECT ge.from_task_id, ge.to_task_id, ge.edge_kind
             FROM graph_edges ge
             JOIN tasks t ON t.id = ge.to_task_id
             WHERE t.graph_id = ?1",
        )?;
        let rows = stmt.query_map(params![graph_id], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
            ))
        })?;
        let mut edges = Vec::new();
        for row in rows {
            let (from_task_id, to_task_id, kind_str) = row?;
            let edge_kind = match kind_str.as_str() {
                "depends_on" => GraphEdgeKind::DependsOn,
                "base_from" => GraphEdgeKind::BaseFrom,
                "review_of" => GraphEdgeKind::ReviewOf,
                other => {
                    return Err(StoreError::CorruptData {
                        field: "graph_edges.edge_kind",
                        detail: other.to_owned(),
                    })
                }
            };
            edges.push(GraphEdgeRecord {
                from_task_id,
                to_task_id,
                edge_kind,
            });
        }
        Ok(edges)
    }

    pub fn find_runnable_tasks(
        &mut self,
        now_utc: DateTime<Utc>,
        defaults: TaskDefaults,
    ) -> Result<Vec<TaskRecord>, StoreError> {
        self.ensure_writable()?;
        let now_str = format_utc(now_utc);
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;

        let mut candidate_ids = Vec::new();
        {
            let mut stmt = tx.prepare(
                "SELECT t.id, t.brief_json, t.deadline_at, t.graph_id
                 FROM tasks t
                 WHERE t.execution_state = 'queued'
                   AND NOT EXISTS (
                       SELECT 1 FROM graph_edges ge
                       JOIN tasks up ON up.id = ge.from_task_id
                       WHERE ge.to_task_id = t.id
                         AND NOT (
                             up.execution_state = 'ready'
                             OR (
                                 ge.edge_kind = 'review_of'
                                 AND up.execution_state = 'reviewing'
                                 AND up.candidate_oid IS NOT NULL
                             )
                         )
                   )
                 ORDER BY t.created_at ASC, t.rowid ASC",
            )?;
            let rows = stmt.query_map([], |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, Option<String>>(2)?,
                    r.get::<_, Option<String>>(3)?,
                ))
            })?;
            for row in rows {
                candidate_ids.push(row?);
            }
        }

        let mut ids_to_return = Vec::with_capacity(candidate_ids.len());
        let mut graph_ids_to_activate = BTreeSet::new();
        for (task_id, brief_json, deadline_opt, graph_id_opt) in candidate_ids {
            if deadline_opt.is_none() {
                let brief: TaskBrief = serde_json::from_str(&brief_json)?;
                let deadline_secs = brief.task_deadline_s.unwrap_or(defaults.task_deadline_s);
                let delta = i64::try_from(deadline_secs)
                    .ok()
                    .and_then(TimeDelta::try_seconds)
                    .ok_or_else(|| {
                        ValidationError::new(
                            "task_deadline_s",
                            "must be a positive supported duration",
                        )
                    })?;
                let deadline_str = format_utc(now_utc + delta);
                tx.execute(
                    "UPDATE tasks SET deadline_at = ?1, updated_at = ?2 WHERE id = ?3 AND deadline_at IS NULL",
                    params![deadline_str, now_str, task_id],
                )?;
            }
            if let Some(gid) = graph_id_opt {
                graph_ids_to_activate.insert(gid);
            }
            ids_to_return.push(task_id);
        }

        for gid in graph_ids_to_activate {
            tx.execute(
                "UPDATE graphs
                 SET execution_state = 'running',
                     reason_code = 'running',
                     revision = revision + 1,
                     updated_at = ?1
                 WHERE id = ?2 AND execution_state = 'queued'",
                params![now_str, gid],
            )?;
        }

        tx.commit()?;

        let mut records = Vec::with_capacity(ids_to_return.len());
        for id in ids_to_return {
            records.push(self.get_task_record(&id)?);
        }
        Ok(records)
    }

    #[allow(clippy::too_many_lines)]
    pub fn claim_runnable_tasks(
        &mut self,
        now_utc: DateTime<Utc>,
        defaults: TaskDefaults,
        mut sol_slots: usize,
        mut hyd_slots: usize,
    ) -> Result<Vec<TaskRecord>, StoreError> {
        self.ensure_writable()?;
        if sol_slots == 0 && hyd_slots == 0 {
            return Ok(Vec::new());
        }
        let now_str = format_utc(now_utc);
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;

        #[allow(clippy::type_complexity)]
        let mut candidate_rows: Vec<(
            String,
            String,
            String,
            Option<String>,
            Option<String>,
            u64,
        )> = Vec::new();
        {
            let mut stmt = tx.prepare(
                "SELECT t.id, t.repo_id, t.brief_json, t.deadline_at, t.graph_id, t.revision
                 FROM tasks t
                 WHERE t.execution_state = 'queued'
                   AND NOT EXISTS (
                       SELECT 1 FROM graph_edges ge
                       JOIN tasks up ON up.id = ge.from_task_id
                       WHERE ge.to_task_id = t.id
                         AND NOT (
                             up.execution_state = 'ready'
                             OR (
                                 ge.edge_kind = 'review_of'
                                 AND up.execution_state = 'reviewing'
                                 AND up.candidate_oid IS NOT NULL
                             )
                         )
                   )
                 ORDER BY t.created_at ASC, t.rowid ASC",
            )?;
            let rows = stmt.query_map([], |r| {
                Ok((
                    r.get(0)?,
                    r.get(1)?,
                    r.get(2)?,
                    r.get(3)?,
                    r.get(4)?,
                    r.get(5)?,
                ))
            })?;
            for row in rows {
                candidate_rows.push(row?);
            }
        }

        let mut claimed_ids = Vec::new();
        let mut graph_ids_to_activate = BTreeSet::new();

        for (task_id, repo_id, brief_json, deadline_opt, graph_id_opt, revision) in candidate_rows {
            if sol_slots == 0 && hyd_slots == 0 {
                break;
            }
            let brief: TaskBrief = serde_json::from_str(&brief_json)?;
            match brief.access {
                Access::Read => {
                    if hyd_slots == 0 {
                        continue;
                    }
                    hyd_slots -= 1;
                }
                Access::Write => {
                    if sol_slots == 0 {
                        continue;
                    }
                    let projections = project_allowed_globs(&brief.allowed_globs);
                    let mut blocked = false;
                    for (reserved_path, holder_task_id) in repo_reservations(&tx, &repo_id)? {
                        let holder_proj = [projection_from_reserved(&reserved_path)];
                        if find_overlapping_projection(&projections, &holder_proj).is_some() {
                            if graph_id_opt.is_some()
                                && is_base_from_ancestor_tx(&tx, &holder_task_id, &task_id)?
                            {
                                continue;
                            }
                            blocked = true;
                            break;
                        }
                    }
                    if blocked {
                        continue;
                    }

                    for proj in &projections {
                        tx.execute(
                            "INSERT OR IGNORE INTO path_reservations (repo_id, normalized_path, task_id, created_at)
                             VALUES (?1, ?2, ?3, ?4)",
                            params![repo_id, proj.prefix, task_id, now_str],
                        )?;
                    }
                    sol_slots -= 1;
                }
            }

            if deadline_opt.is_none() {
                let deadline_secs = brief.task_deadline_s.unwrap_or(defaults.task_deadline_s);
                let delta = i64::try_from(deadline_secs)
                    .ok()
                    .and_then(TimeDelta::try_seconds)
                    .ok_or_else(|| {
                        ValidationError::new(
                            "task_deadline_s",
                            "must be a positive supported duration",
                        )
                    })?;
                let deadline_str = format_utc(now_utc + delta);
                tx.execute(
                    "UPDATE tasks SET deadline_at = ?1, updated_at = ?2 WHERE id = ?3 AND deadline_at IS NULL",
                    params![deadline_str, now_str, task_id],
                )?;
            }

            let updated = tx.execute(
                "UPDATE tasks
                 SET execution_state = 'running',
                     reason_code = 'dispatched_to_worker',
                     revision = revision + 1,
                     updated_at = ?1
                 WHERE id = ?2 AND revision = ?3 AND execution_state = 'queued'",
                params![now_str, task_id, revision],
            )?;
            if updated == 1 {
                tx.execute(
                    "INSERT INTO events (object_type, object_id, event_type, payload_json, occurred_at)
                     VALUES ('task', ?1, 'task_state_changed', ?2, ?3)",
                    params![
                        task_id,
                        serde_json::json!({
                            "from": "queued",
                            "to": "running",
                            "reason_code": "dispatched_to_worker",
                            "revision": revision + 1
                        })
                        .to_string(),
                        now_str
                    ],
                )?;
                if let Some(gid) = graph_id_opt {
                    graph_ids_to_activate.insert(gid);
                }
                claimed_ids.push(task_id);
            }
        }

        for gid in graph_ids_to_activate {
            tx.execute(
                "UPDATE graphs
                 SET execution_state = 'running',
                     reason_code = 'running',
                     revision = revision + 1,
                     updated_at = ?1
                 WHERE id = ?2 AND execution_state = 'queued'",
                params![now_str, gid],
            )?;
        }

        tx.commit()?;

        let mut records = Vec::with_capacity(claimed_ids.len());
        for id in claimed_ids {
            records.push(self.get_task_record(&id)?);
        }
        Ok(records)
    }

    pub fn propagate_skipped_dependents(
        &mut self,
        graph_id: &str,
    ) -> Result<Vec<String>, StoreError> {
        self.ensure_writable()?;
        let now_str = format_utc(Utc::now());
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let mut skipped = Vec::new();

        loop {
            let mut batch = Vec::new();
            {
                let mut stmt = tx.prepare(
                    "SELECT t.id, t.revision
                     FROM tasks t
                     WHERE t.graph_id = ?1
                       AND t.execution_state = 'queued'
                       AND EXISTS (
                           SELECT 1 FROM graph_edges ge
                           JOIN tasks up ON up.id = ge.from_task_id
                           WHERE ge.to_task_id = t.id
                             AND up.execution_state IN ('failed', 'needs_brain', 'infra_exhausted', 'timed_out', 'canceled', 'skipped')
                       )",
                )?;
                let rows = stmt.query_map(params![graph_id], |r| {
                    Ok((r.get::<_, String>(0)?, r.get::<_, u64>(1)?))
                })?;
                for row in rows {
                    batch.push(row?);
                }
            }
            if batch.is_empty() {
                break;
            }
            for (task_id, rev) in batch {
                let updated = tx.execute(
                    "UPDATE tasks
                     SET execution_state = 'skipped',
                         reason_code = 'upstream_not_ready',
                         revision = revision + 1,
                         updated_at = ?1
                     WHERE id = ?2 AND revision = ?3 AND execution_state = 'queued'",
                    params![now_str, task_id, rev],
                )?;
                if updated == 1 {
                    tx.execute(
                        "INSERT INTO events (object_type, object_id, event_type, payload_json, occurred_at)
                         VALUES ('task', ?1, 'task_state_changed', ?2, ?3)",
                        params![
                            task_id,
                            serde_json::json!({
                                "from": "queued",
                                "to": "skipped",
                                "reason_code": "upstream_not_ready",
                                "revision": rev + 1
                            })
                            .to_string(),
                            now_str
                        ],
                    )?;
                    skipped.push(task_id);
                }
            }
        }

        tx.commit()?;
        if !skipped.is_empty() {
            self.flush_terminal_events();
        }
        Ok(skipped)
    }

    pub fn refresh_graph_state(
        &mut self,
        graph_id: &str,
    ) -> Result<Option<GraphRecord>, StoreError> {
        self.ensure_writable()?;
        let now_str = format_utc(Utc::now());
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;

        let row: Option<(String, u64)> = tx
            .query_row(
                "SELECT execution_state, revision FROM graphs WHERE id = ?1",
                params![graph_id],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()?;
        let (exec_str, revision) = row.ok_or_else(|| StoreError::NotFound {
            entity: "graph",
            id: graph_id.to_owned(),
        })?;
        let current_state = parse_execution_state(&exec_str)?;
        if current_state.is_terminal() {
            tx.commit()?;
            return Ok(None);
        }

        let mut states = Vec::new();
        {
            let mut stmt = tx.prepare("SELECT execution_state FROM tasks WHERE graph_id = ?1")?;
            let rows = stmt.query_map(params![graph_id], |r| r.get::<_, String>(0))?;
            for row in rows {
                states.push(parse_execution_state(&row?)?);
            }
        }

        let agg = aggregate_graph_execution_state(states);
        if agg.is_terminal() {
            let reason = match agg {
                ExecutionState::Ready => "all_nodes_ready",
                ExecutionState::Canceled => "graph_canceled",
                ExecutionState::TimedOut => "graph_timed_out",
                ExecutionState::NeedsBrain => "node_needs_brain",
                ExecutionState::InfraExhausted => "node_infra_exhausted",
                ExecutionState::Failed => "node_failed",
                ExecutionState::Skipped => "node_skipped",
                _ => "terminal",
            };
            let (reason_code, reason_summary) = classify_failure(agg, reason)
                .map(|(code, summary)| (code, Some(summary)))
                .unwrap_or((reason, None));
            let updated = tx.execute(
                "UPDATE graphs
                 SET execution_state = ?1,
                     reason_code = ?2,
                     reason_summary = ?3,
                     revision = revision + 1,
                     updated_at = ?4
                 WHERE id = ?5 AND revision = ?6",
                params![
                    agg.as_str(),
                    reason_code,
                    reason_summary,
                    now_str,
                    graph_id,
                    revision
                ],
            )?;
            if updated == 1 {
                tx.execute(
                    "INSERT INTO events (object_type, object_id, event_type, payload_json, occurred_at)
                     VALUES ('graph', ?1, 'graph_terminal', ?2, ?3)",
                    params![
                        graph_id,
                        serde_json::json!({
                            "execution_state": agg.as_str(),
                            "reason_code": reason_code,
                            "revision": revision + 1
                        })
                        .to_string(),
                        now_str
                    ],
                )?;
                tx.commit()?;
                return self.get_graph_record(graph_id).map(Some);
            }
        } else if agg == ExecutionState::Running && current_state == ExecutionState::Queued {
            tx.execute(
                "UPDATE graphs
                 SET execution_state = 'running',
                     reason_code = 'running',
                     revision = revision + 1,
                     updated_at = ?1
                 WHERE id = ?2 AND revision = ?3",
                params![now_str, graph_id, revision],
            )?;
        }

        tx.commit()?;
        Ok(None)
    }

    pub fn cancel_graph(
        &mut self,
        graph_id: &str,
        reason: Option<&str>,
    ) -> Result<(bool, ExecutionState, Vec<String>), StoreError> {
        self.ensure_writable()?;
        let now_str = format_utc(Utc::now());
        let reason_str = reason.unwrap_or("user_canceled");
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;

        let row: Option<(String, u64)> = tx
            .query_row(
                "SELECT execution_state, revision FROM graphs WHERE id = ?1",
                params![graph_id],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()?;
        let (graph_exec_str, graph_rev) = row.ok_or_else(|| StoreError::NotFound {
            entity: "graph",
            id: graph_id.to_owned(),
        })?;
        let graph_state = parse_execution_state(&graph_exec_str)?;
        if graph_state.is_terminal() {
            tx.commit()?;
            return Ok((false, graph_state, Vec::new()));
        }

        let mut live_tasks = Vec::new();
        {
            let mut stmt = tx.prepare(
                "SELECT id, execution_state, revision
                 FROM tasks
                 WHERE graph_id = ?1 AND execution_state IN ('queued', 'running', 'verifying', 'reviewing')",
            )?;
            let rows = stmt.query_map(params![graph_id], |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, u64>(2)?,
                ))
            })?;
            for row in rows {
                live_tasks.push(row?);
            }
        }

        let mut running_task_ids = Vec::new();
        let mut any_canceled = false;
        for (task_id, state_str, rev) in live_tasks {
            let state = parse_execution_state(&state_str)?;
            if matches!(
                state,
                ExecutionState::Running | ExecutionState::Verifying | ExecutionState::Reviewing
            ) {
                running_task_ids.push(task_id.clone());
            }
            let updated = tx.execute(
                "UPDATE tasks
                 SET execution_state = 'canceled',
                     reason_code = ?1,
                     revision = revision + 1,
                     updated_at = ?2
                 WHERE id = ?3 AND revision = ?4",
                params![reason_str, now_str, task_id, rev],
            )?;
            if updated == 1 {
                any_canceled = true;
                tx.execute(
                    "DELETE FROM path_reservations WHERE task_id = ?1",
                    params![task_id],
                )?;
                tx.execute(
                    "INSERT INTO events (object_type, object_id, event_type, payload_json, occurred_at)
                     VALUES ('task', ?1, 'task_state_changed', ?2, ?3)",
                    params![
                        task_id,
                        serde_json::json!({
                            "from": state_str,
                            "to": "canceled",
                            "reason_code": reason_str,
                            "revision": rev + 1
                        })
                        .to_string(),
                        now_str
                    ],
                )?;
            }
        }

        tx.commit()?;
        if any_canceled {
            self.flush_terminal_events();
        }
        let _ = self.refresh_graph_state(graph_id)?;
        let latest = self.get_graph_record(graph_id)?;
        let _ = graph_rev;
        Ok((any_canceled, latest.execution_state, running_task_ids))
    }

    pub fn timeout_expired_graphs(
        &mut self,
        now_utc: DateTime<Utc>,
    ) -> Result<Vec<String>, StoreError> {
        self.ensure_writable()?;
        let now_str = format_utc(now_utc);
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;

        let mut expired_graphs = Vec::new();
        {
            let mut stmt = tx.prepare(
                "SELECT id FROM graphs
                 WHERE execution_state IN ('queued', 'running')
                   AND deadline_at IS NOT NULL
                   AND deadline_at <= ?1",
            )?;
            let rows = stmt.query_map(params![now_str], |r| r.get::<_, String>(0))?;
            for row in rows {
                expired_graphs.push(row?);
            }
        }

        let mut running_to_cancel = Vec::new();
        for graph_id in &expired_graphs {
            let mut live_tasks = Vec::new();
            {
                let mut stmt = tx.prepare(
                    "SELECT id, execution_state, revision
                     FROM tasks
                     WHERE graph_id = ?1 AND execution_state IN ('queued', 'running', 'verifying', 'reviewing')",
                )?;
                let rows = stmt.query_map(params![graph_id], |r| {
                    Ok((
                        r.get::<_, String>(0)?,
                        r.get::<_, String>(1)?,
                        r.get::<_, u64>(2)?,
                    ))
                })?;
                for row in rows {
                    live_tasks.push(row?);
                }
            }
            for (task_id, state_str, rev) in live_tasks {
                let state = parse_execution_state(&state_str)?;
                if matches!(
                    state,
                    ExecutionState::Running | ExecutionState::Verifying | ExecutionState::Reviewing
                ) {
                    running_to_cancel.push(task_id.clone());
                }
                let updated = tx.execute(
                    "UPDATE tasks
                     SET execution_state = 'timed_out',
                         reason_code = 'graph_deadline_exceeded',
                         revision = revision + 1,
                         updated_at = ?1
                     WHERE id = ?2 AND revision = ?3",
                    params![now_str, task_id, rev],
                )?;
                if updated == 1 {
                    tx.execute(
                        "DELETE FROM path_reservations WHERE task_id = ?1",
                        params![task_id],
                    )?;
                    tx.execute(
                        "INSERT INTO events (object_type, object_id, event_type, payload_json, occurred_at)
                         VALUES ('task', ?1, 'task_state_changed', ?2, ?3)",
                        params![
                            task_id,
                            serde_json::json!({
                                "from": state_str,
                                "to": "timed_out",
                                "reason_code": "graph_deadline_exceeded",
                                "revision": rev + 1
                            })
                            .to_string(),
                            now_str
                        ],
                    )?;
                }
            }
        }

        tx.commit()?;

        if !expired_graphs.is_empty() {
            self.flush_terminal_events();
        }
        for graph_id in expired_graphs {
            let _ = self.refresh_graph_state(&graph_id)?;
        }

        Ok(running_to_cancel)
    }

    pub fn get_latest_task_artifact(
        &self,
        task_id: &str,
        kind: &str,
    ) -> Result<Option<ArtifactRecord>, StoreError> {
        #[allow(clippy::type_complexity)]
        let row: Option<(String, String, String, String, String, i64, Option<String>, i64)> = self
            .conn
            .query_row(
                "SELECT id, task_id, kind, rel_path, sha256, byte_len, candidate_oid, read_lease_count
                 FROM artifacts
                 WHERE task_id = ?1 AND kind = ?2
                 ORDER BY created_at DESC, rowid DESC
                 LIMIT 1",
                params![task_id, kind],
                |r| {
                    Ok((
                        r.get(0)?,
                        r.get(1)?,
                        r.get(2)?,
                        r.get(3)?,
                        r.get(4)?,
                        r.get(5)?,
                        r.get(6)?,
                        r.get(7)?,
                    ))
                },
            )
            .optional()?;

        Ok(row.map(
            |(id, task_id, kind, rel_path, sha256, byte_len, candidate_oid, read_lease_count)| {
                ArtifactRecord {
                    id,
                    task_id,
                    kind,
                    rel_path,
                    sha256,
                    byte_len: u64::try_from(byte_len).unwrap_or(0),
                    candidate_oid,
                    read_lease_count,
                }
            },
        ))
    }

    pub fn acquire_artifact_lease(&mut self, artifact_id: &str) -> Result<(), StoreError> {
        self.ensure_writable()?;
        let updated = self.conn.execute(
            "UPDATE artifacts SET read_lease_count = read_lease_count + 1 WHERE id = ?1",
            params![artifact_id],
        )?;
        if updated != 1 {
            return Err(StoreError::NotFound {
                entity: "artifact",
                id: artifact_id.to_owned(),
            });
        }
        Ok(())
    }

    pub fn release_artifact_lease(&mut self, artifact_id: &str) -> Result<(), StoreError> {
        self.ensure_writable()?;
        self.conn.execute(
            "UPDATE artifacts SET read_lease_count = MAX(0, read_lease_count - 1) WHERE id = ?1",
            params![artifact_id],
        )?;
        Ok(())
    }

    pub fn acquire_worktree_lease(&mut self, task_id: &str) -> Result<(), StoreError> {
        self.ensure_writable()?;
        let updated = self.conn.execute(
            "UPDATE worktrees SET read_refcount = read_refcount + 1 WHERE task_id = ?1",
            params![task_id],
        )?;
        if updated == 0 {
            return Err(StoreError::NotFound {
                entity: "worktree",
                id: task_id.to_owned(),
            });
        }
        Ok(())
    }

    pub fn release_worktree_lease(&mut self, task_id: &str) -> Result<(), StoreError> {
        self.ensure_writable()?;
        self.conn.execute(
            "UPDATE worktrees SET read_refcount = MAX(0, read_refcount - 1) WHERE task_id = ?1",
            params![task_id],
        )?;
        Ok(())
    }

    pub fn has_active_read_leases(&self, task_id: &str) -> Result<bool, StoreError> {
        let wt_leases: i64 = self.conn.query_row(
            "SELECT COALESCE(SUM(read_refcount), 0) FROM worktrees WHERE task_id = ?1",
            params![task_id],
            |r| r.get(0),
        )?;
        if wt_leases > 0 {
            return Ok(true);
        }

        let art_leases: i64 = self.conn.query_row(
            "SELECT COALESCE(SUM(read_lease_count), 0) FROM artifacts WHERE task_id = ?1",
            params![task_id],
            |r| r.get(0),
        )?;
        if art_leases > 0 {
            return Ok(true);
        }

        let active_downstream: i64 = self.conn.query_row(
            "SELECT COUNT(*)
                 FROM graph_edges ge
                 JOIN tasks down ON down.id = ge.to_task_id
                 WHERE ge.from_task_id = ?1
                   AND down.execution_state IN ('queued', 'running', 'verifying', 'reviewing')",
            params![task_id],
            |r| r.get(0),
        )?;
        Ok(active_downstream > 0)
    }

    #[allow(clippy::too_many_arguments)]
    pub fn record_review_run(
        &mut self,
        task_id: &str,
        candidate_oid: &str,
        input_digest: &str,
        reviewer: Worker,
        verdict: &str,
        deadline_at: DateTime<Utc>,
        evidence_artifact_id: Option<&str>,
    ) -> Result<String, StoreError> {
        self.ensure_writable()?;
        let id = format!("rev_{}", Uuid::new_v4().simple());
        let now_str = format_utc(Utc::now());
        self.conn.execute(
            "INSERT INTO review_runs (
                id, task_id, candidate_oid, input_digest, reviewer, verdict,
                deadline_at, evidence_artifact_id, created_at
             ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)",
            params![
                id,
                task_id,
                candidate_oid,
                input_digest,
                reviewer.as_str(),
                verdict,
                format_utc(deadline_at),
                evidence_artifact_id,
                now_str
            ],
        )?;
        Ok(id)
    }

    #[allow(clippy::too_many_arguments)]
    pub fn record_review_run_with_channel(
        &mut self,
        task_id: &str,
        candidate_oid: &str,
        input_digest: &str,
        reviewer: Worker,
        verdict: &str,
        deadline_at: DateTime<Utc>,
        evidence_artifact_id: Option<&str>,
        review_channel: Option<&str>,
    ) -> Result<String, StoreError> {
        self.ensure_writable()?;
        let id = format!("rev_{}", Uuid::new_v4().simple());
        let now_str = format_utc(Utc::now());
        self.conn.execute(
            "INSERT INTO review_runs (
                id, task_id, candidate_oid, input_digest, reviewer, verdict,
                deadline_at, evidence_artifact_id, created_at, review_channel
             ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)",
            params![
                id,
                task_id,
                candidate_oid,
                input_digest,
                reviewer.as_str(),
                verdict,
                format_utc(deadline_at),
                evidence_artifact_id,
                now_str,
                review_channel
            ],
        )?;
        Ok(id)
    }

    pub fn get_review_channel(&self, task_id: &str) -> Result<Option<String>, StoreError> {
        Ok(self
            .conn
            .query_row(
                "SELECT review_channel FROM review_runs
                 WHERE task_id = ?1
                 ORDER BY created_at DESC, rowid DESC
                 LIMIT 1",
                params![task_id],
                |r| r.get::<_, Option<String>>(0),
            )
            .optional()?
            .flatten())
    }

    pub fn get_latest_review_run(
        &self,
        task_id: &str,
    ) -> Result<Option<ReviewRunRecord>, StoreError> {
        #[allow(clippy::type_complexity)]
        let row: Option<(
            String,
            String,
            String,
            String,
            String,
            String,
            String,
            Option<String>,
            String,
            bool,
        )> = self
            .conn
            .query_row(
                "SELECT id, task_id, candidate_oid, input_digest, reviewer, verdict, deadline_at, evidence_artifact_id, created_at, blockers_clear
                 FROM review_runs
                 WHERE task_id = ?1
                 ORDER BY created_at DESC, rowid DESC
                 LIMIT 1",
                params![task_id],
                |r| {
                    Ok((
                        r.get(0)?,
                        r.get(1)?,
                        r.get(2)?,
                        r.get(3)?,
                        r.get(4)?,
                        r.get(5)?,
                        r.get(6)?,
                        r.get(7)?,
                        r.get(8)?,
                        r.get(9)?,
                    ))
                },
            )
            .optional()?;
        row.map(
            |(
                id,
                task_id,
                candidate_oid,
                input_digest,
                reviewer_str,
                verdict,
                deadline_str,
                evidence_artifact_id,
                created_str,
                blockers_clear,
            )| {
                let reviewer = parse_worker(&reviewer_str)?;
                Ok(ReviewRunRecord {
                    review_channel: self.get_review_channel(&task_id)?,
                    id,
                    task_id,
                    candidate_oid,
                    input_digest,
                    reviewer,
                    verdict,
                    blockers_clear,
                    deadline_at: parse_utc(&deadline_str, "review_runs.deadline_at")?,
                    evidence_artifact_id,
                    created_at: parse_utc(&created_str, "review_runs.created_at")?,
                })
            },
        )
        .transpose()
    }

    pub fn set_second_review_meta(
        &mut self,
        task_id: &str,
        meta: &SecondReviewMeta,
    ) -> Result<(), StoreError> {
        let val = serde_json::to_string(meta)?;
        self.set_runtime_kv(&format!("second_review_meta:{task_id}"), Some(&val))
    }

    pub fn get_second_review_meta(
        &self,
        task_id: &str,
    ) -> Result<Option<SecondReviewMeta>, StoreError> {
        let Some(raw) = self.get_runtime_kv(&format!("second_review_meta:{task_id}"))? else {
            return Ok(None);
        };
        Ok(Some(serde_json::from_str(&raw)?))
    }

    pub fn set_api_signal(&mut self, task_id: &str, signal: &str) -> Result<(), StoreError> {
        self.set_runtime_kv(&format!("api_signal_meta:{task_id}"), Some(signal))
    }

    pub fn get_api_signal(&self, task_id: &str) -> Result<Option<String>, StoreError> {
        self.get_runtime_kv(&format!("api_signal_meta:{task_id}"))
    }

    pub fn get_breaker(
        &self,
        key: &BreakerKey,
    ) -> Result<Option<ChannelBreakerRecord>, StoreError> {
        Self::read_breaker(&self.conn, key)
    }

    fn read_breaker(
        conn: &Connection,
        key: &BreakerKey,
    ) -> Result<Option<ChannelBreakerRecord>, StoreError> {
        #[allow(clippy::type_complexity)]
        let row: Option<(
            String,
            u32,
            Option<String>,
            Option<String>,
            Option<String>,
            Option<String>,
            String,
        )> = conn
            .query_row(
                "SELECT state, consecutive_failures, open_until, probe_lease_owner, probe_lease_expires_at, last_failure_class, updated_at
                 FROM channel_breakers
                 WHERE channel = ?1 AND provider = ?2 AND model = ?3",
                params![key.channel, key.provider, key.model],
                |r| {
                    Ok((
                        r.get(0)?,
                        r.get(1)?,
                        r.get(2)?,
                        r.get(3)?,
                        r.get(4)?,
                        r.get(5)?,
                        r.get(6)?,
                    ))
                },
            )
            .optional()?;
        row.map(
            |(
                state,
                consecutive_failures,
                open_until_str,
                probe_lease_owner,
                probe_lease_expires_str,
                last_failure_str,
                updated_str,
            )| {
                Ok(ChannelBreakerRecord {
                    channel: key.channel.clone(),
                    provider: key.provider.clone(),
                    model: key.model.clone(),
                    state,
                    consecutive_failures,
                    open_until: open_until_str
                        .as_deref()
                        .map(|s| parse_utc(s, "channel_breakers.open_until"))
                        .transpose()?,
                    probe_lease_owner,
                    probe_lease_expires_at: probe_lease_expires_str
                        .as_deref()
                        .map(|s| parse_utc(s, "channel_breakers.probe_lease_expires_at"))
                        .transpose()?,
                    last_failure_class: last_failure_str
                        .as_deref()
                        .map(parse_failure_class)
                        .transpose()?,
                    updated_at: parse_utc(&updated_str, "channel_breakers.updated_at")?,
                })
            },
        )
        .transpose()
    }

    pub fn acquire_breaker_permit(
        &mut self,
        key: &BreakerKey,
        attempt_id: &str,
        lease_duration_s: u64,
        now_utc: DateTime<Utc>,
    ) -> Result<BreakerPermit, StoreError> {
        self.ensure_writable()?;
        let now_str = format_utc(now_utc);
        let lease_delta = TimeDelta::seconds(i64::try_from(lease_duration_s.max(1)).unwrap_or(600));
        let lease_expires_str = format_utc(now_utc + lease_delta);
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;

        #[allow(clippy::type_complexity)]
        let row: Option<(
            String,
            Option<String>,
            Option<String>,
            Option<String>,
            Option<String>,
        )> = tx
            .query_row(
                "SELECT state, open_until, probe_lease_owner, probe_lease_expires_at, last_failure_class
                 FROM channel_breakers
                 WHERE channel = ?1 AND provider = ?2 AND model = ?3",
                params![key.channel, key.provider, key.model],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?)),
            )
            .optional()?;

        let Some((state, open_until_str, owner_opt, expires_str, last_fail_str)) = row else {
            tx.commit()?;
            return Ok(BreakerPermit::Closed);
        };

        let last_failure_class = last_fail_str
            .as_deref()
            .map(parse_failure_class)
            .transpose()?;

        match state.as_str() {
            "closed" => {
                tx.commit()?;
                Ok(BreakerPermit::Closed)
            }
            "open" => {
                if let Some(until_str) = open_until_str {
                    let until = parse_utc(&until_str, "channel_breakers.open_until")?;
                    if now_utc < until {
                        tx.commit()?;
                        return Ok(BreakerPermit::Open {
                            open_until: until,
                            last_failure_class,
                        });
                    }
                }
                tx.execute(
                    "UPDATE channel_breakers
                     SET state = 'half_open',
                         probe_lease_owner = ?1,
                         probe_lease_expires_at = ?2,
                         probe_lease_id = ?1,
                         updated_at = ?3
                     WHERE channel = ?4 AND provider = ?5 AND model = ?6",
                    params![
                        attempt_id,
                        lease_expires_str,
                        now_str,
                        key.channel,
                        key.provider,
                        key.model
                    ],
                )?;
                tx.commit()?;
                Ok(BreakerPermit::HalfOpenProbe)
            }
            "half_open" => {
                if let (Some(owner), Some(exp_str)) = (owner_opt, expires_str) {
                    let exp = parse_utc(&exp_str, "channel_breakers.probe_lease_expires_at")?;
                    if now_utc < exp {
                        tx.commit()?;
                        return Ok(BreakerPermit::ProbeInProgress {
                            lease_owner: owner,
                            lease_expires_at: exp,
                        });
                    }
                }
                tx.execute(
                    "UPDATE channel_breakers
                     SET state = 'half_open',
                         probe_lease_owner = ?1,
                         probe_lease_expires_at = ?2,
                         probe_lease_id = ?1,
                         updated_at = ?3
                     WHERE channel = ?4 AND provider = ?5 AND model = ?6",
                    params![
                        attempt_id,
                        lease_expires_str,
                        now_str,
                        key.channel,
                        key.provider,
                        key.model
                    ],
                )?;
                tx.commit()?;
                Ok(BreakerPermit::HalfOpenProbe)
            }
            other => Err(StoreError::CorruptData {
                field: "channel_breakers.state",
                detail: other.to_owned(),
            }),
        }
    }

    pub fn record_breaker_success(
        &mut self,
        key: &BreakerKey,
        now_utc: DateTime<Utc>,
    ) -> Result<(), StoreError> {
        self.record_breaker_attempt_success(key, "", now_utc)
    }

    pub fn record_breaker_attempt_success(
        &mut self,
        key: &BreakerKey,
        attempt_id: &str,
        now_utc: DateTime<Utc>,
    ) -> Result<(), StoreError> {
        self.ensure_writable()?;
        let now_str = format_utc(now_utc);
        self.conn.execute(
            "INSERT INTO channel_breakers (
                channel, provider, model, state, consecutive_failures,
                open_until, probe_lease_id, probe_lease_owner, probe_lease_expires_at,
                last_failure_class, updated_at
             ) VALUES (?1, ?2, ?3, 'closed', 0, NULL, NULL, NULL, NULL, NULL, ?4)
             ON CONFLICT(channel, provider, model) DO UPDATE SET
                state = 'closed',
                consecutive_failures = 0,
                open_until = NULL,
                probe_lease_id = NULL,
                probe_lease_owner = NULL,
                probe_lease_expires_at = NULL,
                last_failure_class = NULL,
                updated_at = excluded.updated_at
             WHERE state = 'closed' OR (state = 'half_open' AND probe_lease_owner = ?5)",
            params![key.channel, key.provider, key.model, now_str, attempt_id],
        )?;
        Ok(())
    }

    pub fn record_breaker_failure(
        &mut self,
        key: &BreakerKey,
        failure_class: FailureClass,
        retry_after_s: Option<u64>,
        cfg: &BreakerConfig,
        now_utc: DateTime<Utc>,
    ) -> Result<ChannelBreakerRecord, StoreError> {
        self.record_breaker_attempt_failure(key, "", failure_class, retry_after_s, cfg, now_utc)
    }

    pub fn record_breaker_attempt_failure(
        &mut self,
        key: &BreakerKey,
        attempt_id: &str,
        failure_class: FailureClass,
        retry_after_s: Option<u64>,
        cfg: &BreakerConfig,
        now_utc: DateTime<Utc>,
    ) -> Result<ChannelBreakerRecord, StoreError> {
        self.ensure_writable()?;
        let now_str = format_utc(now_utc);
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;

        // Completions from already running requests must not clear a cooldown
        // or steal a newer probe. A billing rejection outranks a transient fault.
        let existing = Self::read_breaker(&tx, key)?;
        if let Some(b) = existing.as_ref() {
            if (b.state == "open"
                && (failure_class != FailureClass::PaymentRequired402
                    || b.last_failure_class == Some(FailureClass::PaymentRequired402)))
                || (b.state == "half_open" && b.probe_lease_owner.as_deref() != Some(attempt_id))
            {
                return Ok(existing.expect("existing breaker"));
            }
        }
        let (prev_state, prev_failures) = existing
            .map(|b| (b.state, b.consecutive_failures))
            .unwrap_or_else(|| ("closed".to_owned(), 0));
        let next_failures = prev_failures.saturating_add(1);

        let (next_state, open_until) = match failure_class {
            FailureClass::PaymentRequired402 => {
                let delta =
                    TimeDelta::seconds(i64::try_from(cfg.payment_cooldown_s.max(1)).unwrap_or(600));
                ("open", Some(now_utc + delta))
            }
            FailureClass::RateLimited429 => {
                let secs = retry_after_s
                    .unwrap_or(cfg.rate_limit_default_s)
                    .clamp(1, 86400);
                let delta = TimeDelta::seconds(i64::try_from(secs).unwrap_or(60));
                ("open", Some(now_utc + delta))
            }
            FailureClass::ConfigOrModelError if key.channel == "hydrogen" => {
                let delta = TimeDelta::seconds(cfg.transient_cooldown_s.clamp(1, 86400) as i64);
                ("open", Some(now_utc + delta))
            }
            FailureClass::Timeout | FailureClass::Disconnected | FailureClass::ParseError => {
                if prev_state == "half_open" || next_failures >= cfg.transient_failures_to_open {
                    let delta = TimeDelta::seconds(
                        i64::try_from(cfg.transient_cooldown_s.max(1)).unwrap_or(120),
                    );
                    ("open", Some(now_utc + delta))
                } else {
                    ("closed", None)
                }
            }
            _ => {
                if prev_state == "half_open" {
                    let delta = TimeDelta::seconds(
                        i64::try_from(cfg.transient_cooldown_s.max(1)).unwrap_or(120),
                    );
                    ("open", Some(now_utc + delta))
                } else {
                    ("closed", None)
                }
            }
        };

        let open_until_str = open_until.map(format_utc);
        tx.execute(
            "INSERT INTO channel_breakers (
                channel, provider, model, state, consecutive_failures,
                open_until, probe_lease_id, probe_lease_owner, probe_lease_expires_at,
                last_failure_class, updated_at
             ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, NULL, NULL, NULL, ?7, ?8)
             ON CONFLICT(channel, provider, model) DO UPDATE SET
                state = excluded.state,
                consecutive_failures = excluded.consecutive_failures,
                open_until = excluded.open_until,
                probe_lease_id = NULL,
                probe_lease_owner = NULL,
                probe_lease_expires_at = NULL,
                last_failure_class = excluded.last_failure_class,
                updated_at = excluded.updated_at",
            params![
                key.channel,
                key.provider,
                key.model,
                next_state,
                next_failures,
                open_until_str,
                failure_class.as_str(),
                now_str
            ],
        )?;
        tx.commit()?;

        Ok(ChannelBreakerRecord {
            channel: key.channel.clone(),
            provider: key.provider.clone(),
            model: key.model.clone(),
            state: next_state.to_owned(),
            consecutive_failures: next_failures,
            open_until,
            probe_lease_owner: None,
            probe_lease_expires_at: None,
            last_failure_class: Some(failure_class),
            updated_at: now_utc,
        })
    }

    pub fn release_probe_lease(
        &mut self,
        key: &BreakerKey,
        attempt_id: &str,
        now_utc: DateTime<Utc>,
    ) -> Result<(), StoreError> {
        self.ensure_writable()?;
        let now_str = format_utc(now_utc);
        self.conn.execute(
            "UPDATE channel_breakers
             SET probe_lease_owner = NULL,
                 probe_lease_expires_at = NULL,
                 probe_lease_id = NULL,
                 updated_at = ?1
             WHERE channel = ?2 AND provider = ?3 AND model = ?4 AND probe_lease_owner = ?5",
            params![now_str, key.channel, key.provider, key.model, attempt_id],
        )?;
        Ok(())
    }

    pub fn set_breaker_open_until(
        &mut self,
        key: &BreakerKey,
        open_until: DateTime<Utc>,
        now_utc: DateTime<Utc>,
    ) -> Result<(), StoreError> {
        self.ensure_writable()?;
        self.conn.execute(
            "UPDATE channel_breakers
             SET open_until = ?1,
                 updated_at = ?2
             WHERE channel = ?3 AND provider = ?4 AND model = ?5",
            params![
                format_utc(open_until),
                format_utc(now_utc),
                key.channel,
                key.provider,
                key.model
            ],
        )?;
        Ok(())
    }

    fn ensure_writable(&self) -> Result<(), StoreError> {
        if self.readonly {
            return Err(StoreError::ReadOnly);
        }
        Ok(())
    }
}

pub fn issue_graph_decision_token(binding: &GraphDecisionBinding) -> String {
    let mut hasher = Sha256::new();
    let rev_bytes = binding.revision.to_be_bytes();
    let count_bytes = (binding.result_heads.len() as u64).to_be_bytes();
    for part in [
        b"orch_graph_decision_v1".as_slice(),
        binding.graph_id.as_bytes(),
        &rev_bytes,
        &count_bytes,
        binding.target_ref.as_bytes(),
        binding.old_target_oid.as_bytes(),
    ] {
        hasher.update((part.len() as u64).to_be_bytes());
        hasher.update(part);
    }
    for head in &binding.result_heads {
        for part in [
            head.node_id.as_bytes(),
            head.task_id.as_bytes(),
            head.candidate_oid.as_bytes(),
        ] {
            hasher.update((part.len() as u64).to_be_bytes());
            hasher.update(part);
        }
    }
    format!("dtg_{}", hex::encode(hasher.finalize()))
}

pub fn verify_graph_decision_token(token: &str, binding: &GraphDecisionBinding) -> bool {
    let expected = issue_graph_decision_token(binding);
    let a = token.as_bytes();
    let b = expected.as_bytes();
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (&x, &y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

fn check_repo_write_conflicts_tx(
    tx: &rusqlite::Transaction<'_>,
    repo_id: &str,
    new_proj: &[PathProjection],
) -> Result<(), StoreError> {
    for (norm_path, holder_task_id) in repo_reservations(tx, repo_id)? {
        let holder_proj = [projection_from_reserved(&norm_path)];
        if let Some((pa, pb)) = find_overlapping_projection(new_proj, &holder_proj) {
            return Err(StoreError::PathConflict {
                conflicting_id: holder_task_id,
                overlap_rule: format_overlap_rule(pa, pb),
            });
        }
    }

    let mut queued = Vec::new();
    {
        let mut stmt = tx.prepare(
            "SELECT t.id, t.brief_json FROM tasks t
             JOIN repos r ON r.id = t.repo_id
             JOIN repos requested ON requested.id = ?1
             WHERE (r.id = requested.id OR r.git_identity = requested.git_identity)
               AND t.execution_state = 'queued'",
        )?;
        let rows = stmt.query_map(params![repo_id], |r| {
            Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
        })?;
        for row in rows {
            queued.push(row?);
        }
    }
    for (queued_id, brief_json) in queued {
        let brief: TaskBrief = serde_json::from_str(&brief_json)?;
        if brief.access == Access::Write {
            let queued_proj = project_allowed_globs(&brief.allowed_globs);
            if let Some((pa, pb)) = find_overlapping_projection(new_proj, &queued_proj) {
                return Err(StoreError::PathConflict {
                    conflicting_id: queued_id,
                    overlap_rule: format_overlap_rule(pa, pb),
                });
            }
        }
    }
    Ok(())
}

fn is_base_from_ancestor_tx(
    tx: &rusqlite::Transaction<'_>,
    ancestor_task_id: &str,
    task_id: &str,
) -> Result<bool, StoreError> {
    let mut current = task_id.to_owned();
    for _ in 0..256 {
        let parent: Option<String> = tx
            .query_row(
                "SELECT from_task_id FROM graph_edges WHERE to_task_id = ?1 AND edge_kind = 'base_from' LIMIT 1",
                params![current],
                |r| r.get(0),
            )
            .optional()?;
        let Some(p) = parent else {
            return Ok(false);
        };
        if p == ancestor_task_id {
            return Ok(true);
        }
        current = p;
    }
    Ok(false)
}

pub fn issue_decision_token(binding: &DecisionBinding) -> String {
    let mut hasher = Sha256::new();
    for part in [
        binding.task_id.as_bytes(),
        &binding.revision.to_be_bytes(),
        binding.candidate_oid.as_bytes(),
        binding.target_ref.as_bytes(),
        binding.target_oid.as_bytes(),
    ] {
        hasher.update((part.len() as u64).to_be_bytes());
        hasher.update(part);
    }
    format!("dec_{}", hex::encode(hasher.finalize()))
}

pub fn verify_decision_token(token: &str, binding: &DecisionBinding) -> bool {
    let expected = issue_decision_token(binding);
    let a = token.as_bytes();
    let b = expected.as_bytes();
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (&x, &y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

fn check_schema_version(conn: &Connection) -> Result<(), StoreError> {
    let exists: bool = conn.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'schema_migrations')", [], |r| r.get(0))?;
    if exists {
        let version: i64 = conn.query_row(
            "SELECT COALESCE(MAX(version), 0) FROM schema_migrations",
            [],
            |r| r.get(0),
        )?;
        if version > 11 {
            return Err(StoreError::FutureSchema(version));
        }
    }
    Ok(())
}

fn apply_migrations(conn: &mut Connection) -> Result<(), StoreError> {
    {
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        tx.execute_batch(
            "CREATE TABLE IF NOT EXISTS schema_migrations (
                version INTEGER PRIMARY KEY,
                name TEXT NOT NULL,
                applied_at TEXT NOT NULL
            );",
        )?;
        let applied: Option<i64> = tx
            .query_row(
                "SELECT version FROM schema_migrations WHERE version = 1",
                [],
                |r| r.get(0),
            )
            .optional()?;
        if applied.is_none() {
            tx.execute_batch(MIGRATION_0001)?;
            tx.execute(
                "INSERT INTO schema_migrations (version, name, applied_at) VALUES (1, '0001_init', ?1)",
                params![format_utc(Utc::now())],
            )?;
        }
        tx.commit()?;
    }

    // Migration 2 rebuilds tables referenced by foreign keys. Inspect and apply
    // migrations inside the same writer transaction so concurrent openers agree.
    conn.execute_batch("PRAGMA foreign_keys = OFF;")?;
    {
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        for (version, name, sql) in [
            (2, "0002_m2_dag", MIGRATION_0002),
            (3, "0003_m2_breaker", MIGRATION_0003),
            (4, "0004_phase1_execution", MIGRATION_0004),
            (5, "0005_validation_events", MIGRATION_0005),
            (6, "0006_phase2", MIGRATION_0006),
            (7, "0007_configuration_owner", MIGRATION_0007),
            (
                8,
                "0008_review_queries",
                include_str!("../../migrations/0008_review_queries.sql"),
            ),
            (
                9,
                "0009_failure_taxonomy",
                include_str!("../../migrations/0009_failure_taxonomy.sql"),
            ),
            (10, "0010_effort_by_kind", MIGRATION_0010),
            (11, "0011_second_review_channel", MIGRATION_0011),
        ] {
            let applied: bool = tx.query_row(
                "SELECT EXISTS (SELECT 1 FROM schema_migrations WHERE version = ?1)",
                params![version],
                |r| r.get(0),
            )?;
            if !applied {
                tx.execute_batch(sql)?;
                if version == 9 {
                    backfill_reason_summaries(&tx)?;
                }
                tx.execute(
                    "INSERT INTO schema_migrations (version, name, applied_at) VALUES (?1, ?2, ?3)",
                    params![version, name, format_utc(Utc::now())],
                )?;
            }
        }
        tx.commit()?;
    }
    conn.execute_batch("PRAGMA foreign_keys = ON;")?;
    Ok(())
}

fn finish_active_attempt(
    conn: &Connection,
    attempt_id: &str,
    status: &str,
    failure_class: Option<FailureClass>,
    reason_code: Option<&str>,
    session_id: Option<&str>,
    now_str: &str,
) -> Result<bool, StoreError> {
    let finished = conn.execute(
        "UPDATE attempts
         SET status = ?1,
             failure_class = ?2,
             reason_code = ?3,
             session_id = COALESCE(?4, session_id),
             ended_at = ?5
         WHERE id = ?6 AND status = 'active'",
        params![
            status,
            failure_class.map(FailureClass::as_str),
            reason_code,
            session_id,
            now_str,
            attempt_id
        ],
    )?;
    Ok(finished == 1)
}

fn has_pending_terminal_event(conn: &Connection, task_id: &str) -> Result<bool, StoreError> {
    Ok(conn.query_row(
        "SELECT EXISTS (
             SELECT 1 FROM terminal_task_events WHERE task_id = ?1 AND exported = 0
         )",
        params![task_id],
        |row| row.get(0),
    )?)
}

fn insert_task_acceptance(
    conn: &Connection,
    task_id: &str,
    acceptance: Acceptance,
    diff: Option<&DiffSummary>,
    now_str: &str,
) -> Result<(), StoreError> {
    conn.execute(
        "INSERT INTO events (object_type, object_id, event_type, payload_json, occurred_at)
         VALUES ('task', ?1, 'task_acceptance_recorded', ?2, ?3)",
        params![
            task_id,
            serde_json::json!({"acceptance": acceptance, "diff": diff}).to_string(),
            now_str
        ],
    )?;
    Ok(())
}

// Before the timing split, recovery wrote the entire downtime as verification.
// Normalize both formats while reading instead of rewriting historical entries.
fn ledger_stage<'a>(stage: &'a str, failure: Option<&str>) -> &'a str {
    if stage == "verify" && failure == Some("runtime_interrupted") {
        "recovery_gap"
    } else {
        stage
    }
}

fn is_wait_stage(stage: &str) -> bool {
    matches!(
        stage,
        "recovery_gap" | "execute_queue" | "review_queue" | "review_preflight" | "budget_check"
    )
}

fn recover_interrupted_validations(
    conn: &Connection,
    now: DateTime<Utc>,
) -> Result<(), StoreError> {
    {
        let mut stmt = conn.prepare(
            "SELECT id, repo_id, validation_started_at FROM tasks WHERE validation_active = 1",
        )?;
        let rows = stmt.query_map([], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, String>(2)?,
            ))
        })?;
        for row in rows {
            let (task_id, repo_id, started_at) = row?;
            let started_at = parse_utc(&started_at, "tasks.validation_started_at")?;
            let duration_ms = u64::try_from((now - started_at).num_milliseconds()).unwrap_or(0);
            let mut gap = NewLedgerEntry::validation(
                &task_id,
                &repo_id,
                now,
                duration_ms,
                "failed",
                Some(FailureClass::RuntimeInterrupted),
            );
            gap.stage = "recovery_gap".to_owned();
            insert_ledger_entry(conn, &gap)?;
        }
    }
    conn.execute(
        "UPDATE tasks SET validation_active = 0, validation_started_at = NULL
         WHERE validation_active = 1",
        [],
    )?;
    Ok(())
}

fn insert_ledger_entry(conn: &Connection, entry: &NewLedgerEntry) -> Result<u64, StoreError> {
    let duration_ms = i64::try_from(entry.duration_ms).unwrap_or(i64::MAX);
    let input_tokens = entry.input_tokens.and_then(|v| i64::try_from(v).ok());
    let cached_input_tokens = entry
        .cached_input_tokens
        .and_then(|v| i64::try_from(v).ok());
    let output_tokens = entry.output_tokens.and_then(|v| i64::try_from(v).ok());
    let reasoning_tokens = entry.reasoning_tokens.and_then(|v| i64::try_from(v).ok());
    conn.execute(
        "INSERT INTO ledger_entries (
            object_type, object_id, repo_id, occurred_at, channel, stage, outcome,
            failure_class, duration_ms, input_tokens, output_tokens, cost_usd,
            cached_input_tokens, reasoning_tokens
         ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14)",
        params![
            entry.object_type,
            entry.object_id,
            entry.repo_id,
            format_utc(entry.occurred_at),
            entry.channel,
            entry.stage,
            entry.outcome,
            entry.failure_class.map(FailureClass::as_str),
            duration_ms,
            input_tokens,
            output_tokens,
            entry.cost_usd,
            cached_input_tokens,
            reasoning_tokens,
        ],
    )?;
    Ok(u64::try_from(conn.last_insert_rowid()).unwrap_or(0))
}

fn read_ledger_usage(row: &Row<'_>, offset: usize) -> rusqlite::Result<WorkerUsage> {
    let tokens = |column| {
        row.get::<_, Option<i64>>(column)
            .map(|value| value.and_then(|value| u64::try_from(value).ok()))
    };
    Ok(WorkerUsage {
        input_tokens: tokens(offset)?,
        cached_input_tokens: tokens(offset + 1)?,
        output_tokens: tokens(offset + 2)?,
        reasoning_tokens: tokens(offset + 3)?,
        cost_usd: row.get(offset + 4)?,
    })
}

fn read_check_runs(
    conn: &Connection,
    task_id: &str,
) -> Result<BTreeMap<String, String>, StoreError> {
    let mut stmt = conn.prepare(
        "SELECT check_id, verdict FROM check_runs WHERE task_id = ?1 AND rowid > COALESCE(
            (SELECT CAST(value AS INTEGER) FROM runtime_state WHERE key='validation_floor:'||?1),0)
            ORDER BY rowid ASC",
    )?;
    let rows = stmt.query_map(params![task_id], |r| Ok((r.get(0)?, r.get(1)?)))?;
    Ok(rows.collect::<Result<_, _>>()?)
}

fn hash_request_payload(
    tool: &str,
    payload: &impl Serialize,
    base_oid: &str,
) -> Result<String, StoreError> {
    let canonical = serde_json::to_vec(payload)?;
    let mut hasher = Sha256::new();
    for part in [tool.as_bytes(), &canonical, base_oid.as_bytes()] {
        hasher.update((part.len() as u64).to_be_bytes());
        hasher.update(part);
    }
    Ok(hex::encode(hasher.finalize()))
}

fn format_utc(dt: DateTime<Utc>) -> String {
    dt.to_rfc3339_opts(SecondsFormat::Secs, true)
}

fn parse_utc(raw: &str, field: &'static str) -> Result<DateTime<Utc>, StoreError> {
    DateTime::<chrono::FixedOffset>::from_str(raw)
        .map(|dt| dt.with_timezone(&Utc))
        .map_err(|err| StoreError::CorruptData {
            field,
            detail: err.to_string(),
        })
}

fn parse_execution_state(raw: &str) -> Result<ExecutionState, StoreError> {
    serde_json::from_value(serde_json::Value::String(raw.to_owned())).map_err(|err| {
        StoreError::CorruptData {
            field: "tasks.execution_state",
            detail: err.to_string(),
        }
    })
}

fn parse_finalize_state(raw: &str) -> Result<FinalizeState, StoreError> {
    serde_json::from_value(serde_json::Value::String(raw.to_owned())).map_err(|err| {
        StoreError::CorruptData {
            field: "tasks.finalize_state",
            detail: err.to_string(),
        }
    })
}

fn parse_cleanup_state(raw: &str) -> Result<CleanupState, StoreError> {
    serde_json::from_value(serde_json::Value::String(raw.to_owned())).map_err(|err| {
        StoreError::CorruptData {
            field: "tasks.cleanup_state",
            detail: err.to_string(),
        }
    })
}

fn parse_worker(raw: &str) -> Result<Worker, StoreError> {
    serde_json::from_value(serde_json::Value::String(raw.to_owned())).map_err(|err| {
        StoreError::CorruptData {
            field: "worker",
            detail: err.to_string(),
        }
    })
}

fn parse_failure_class(raw: &str) -> Result<FailureClass, StoreError> {
    serde_json::from_value(serde_json::Value::String(raw.to_owned())).map_err(|err| {
        StoreError::CorruptData {
            field: "failure_class",
            detail: err.to_string(),
        }
    })
}

pub fn nearest_rank_percentile(sorted: &[u64], pct: usize) -> Option<u64> {
    if sorted.is_empty() {
        return None;
    }
    if pct == 0 {
        return Some(sorted[0]);
    }
    let rank = (sorted.len().saturating_mul(pct)).div_ceil(100).max(1);
    let idx = rank.saturating_sub(1).min(sorted.len() - 1);
    Some(sorted[idx])
}

fn percentile(sorted: &[u64], pct: usize) -> Option<u64> {
    nearest_rank_percentile(sorted, pct)
}

#[cfg(test)]
mod tests;

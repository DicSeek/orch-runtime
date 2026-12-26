pub(crate) mod failure_taxonomy;
mod paths;

use std::{
    collections::{BTreeMap, BTreeSet, HashMap, VecDeque},
    path::PathBuf,
};

use serde::{Deserialize, Serialize};
use thiserror::Error;

pub(crate) use paths::{relative_components, validate_repo_pattern};

pub const SCHEMA_VERSION: u32 = 1;
pub const RECEIPT_MAX_BYTES: usize = 3_000;
pub const MAX_QUALITY_REPAIRS: u32 = 2;

macro_rules! wire_enum {
    ($name:ident { $($variant:ident = $value:literal),+ $(,)? }) => {
        #[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd, Serialize, schemars::JsonSchema)]
        pub enum $name {
            $(#[serde(rename = $value)] $variant),+
        }

        impl $name {
            pub const fn as_str(self) -> &'static str {
                match self { $(Self::$variant => $value),+ }
            }
        }
    };
}

wire_enum!(Access { Read = "read", Write = "write" });
wire_enum!(InteractionPolicy {
    NoPrompt = "no_prompt",
    AllowHumanPrompt = "allow_human_prompt",
});
wire_enum!(SecondReview { KeyOnly = "key_only", Always = "always", Off = "off" });
wire_enum!(Effort { Medium = "medium", High = "high", Xhigh = "xhigh" });
pub type TaskKind = String;
wire_enum!(AutoMerge { LowRisk = "low_risk" });
wire_enum!(ExecutionState {
    Queued = "queued",
    Running = "running",
    Verifying = "verifying",
    Reviewing = "reviewing",
    Ready = "ready",
    NeedsBrain = "needs_brain",
    InfraExhausted = "infra_exhausted",
    Failed = "failed",
    TimedOut = "timed_out",
    Canceled = "canceled",
    Skipped = "skipped",
});
wire_enum!(FinalizeState {
    Pending = "pending",
    Merging = "merging",
    Merged = "merged",
    Discarding = "discarding",
    Discarded = "discarded",
});
wire_enum!(CleanupState {
    None = "none",
    Retained = "retained",
    Removed = "removed",
    CleanupPending = "cleanup_pending",
});
wire_enum!(FailureClass {
    PaymentRequired402 = "payment_required_402",
    RateLimited429 = "rate_limited_429",
    Timeout = "timeout",
    Disconnected = "disconnected",
    ConfigOrModelError = "config_or_model_error",
    ExecutionError = "execution_error",
    ParseError = "parse_error",
    ApprovalBlocked = "approval_blocked",
    RuntimeInterrupted = "runtime_interrupted",
});
wire_enum!(Worker { Hydrogen = "hydrogen", Sol = "sol" });
wire_enum!(FinalizeAction { Merge = "merge", Discard = "discard" });
wire_enum!(CleanupAction { Retain = "retain", Remove = "remove" });
wire_enum!(Acceptance {
    Pass = "pass",
    Fail = "fail",
    Inconclusive = "inconclusive",
    NotRun = "not_run",
});

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct WorkerUsage {
    pub input_tokens: Option<u64>,
    pub cached_input_tokens: Option<u64>,
    pub output_tokens: Option<u64>,
    #[serde(alias = "reasoning_output_tokens")]
    pub reasoning_tokens: Option<u64>,
    pub cost_usd: Option<f64>,
}

impl WorkerUsage {
    pub(crate) const TOKEN_FIELDS: [&'static str; 4] = [
        "input_tokens",
        "cached_input_tokens",
        "output_tokens",
        "reasoning_tokens",
    ];

    pub(crate) fn tokens(&self) -> [Option<u64>; 4] {
        [
            self.input_tokens,
            self.cached_input_tokens,
            self.output_tokens,
            self.reasoning_tokens,
        ]
    }

    pub(crate) fn is_known(&self) -> bool {
        self.tokens().iter().any(Option::is_some) || self.cost_usd.is_some()
    }

    pub(crate) fn add(&mut self, other: &Self) {
        fn add_tokens(total: &mut Option<u64>, value: Option<u64>) {
            if let Some(value) = value {
                *total = Some(total.unwrap_or_default().saturating_add(value));
            }
        }

        add_tokens(&mut self.input_tokens, other.input_tokens);
        add_tokens(&mut self.cached_input_tokens, other.cached_input_tokens);
        add_tokens(&mut self.output_tokens, other.output_tokens);
        add_tokens(&mut self.reasoning_tokens, other.reasoning_tokens);
        if let Some(cost) = other.cost_usd {
            self.cost_usd = Some(self.cost_usd.unwrap_or_default() + cost);
        }
    }
}

impl ExecutionState {
    pub const fn is_terminal(self) -> bool {
        use ExecutionState::*;
        matches!(
            self,
            Ready | NeedsBrain | InfraExhausted | Failed | TimedOut | Canceled | Skipped
        )
    }

    pub const fn can_transition_to(self, to: Self) -> bool {
        use ExecutionState::*;
        if self.is_terminal() {
            return false;
        }
        matches!(to, Canceled | TimedOut | Failed | InfraExhausted)
            || matches!(
                (self, to),
                (Queued, Running | Skipped)
                    | (Running, Verifying | NeedsBrain)
                    | (Verifying, Running | Reviewing | Ready | NeedsBrain)
                    | (Reviewing, Ready | NeedsBrain)
            )
    }
}

impl FinalizeState {
    pub const fn can_transition_to(self, to: Self, execution: ExecutionState) -> bool {
        use FinalizeState::*;
        execution.is_terminal()
            && match (self, to) {
                (Pending, Merging) => matches!(execution, ExecutionState::Ready),
                (Pending, Discarding)
                | (Merging, Merged | Pending)
                | (Discarding, Discarded | Pending) => true,
                _ => false,
            }
    }
}

impl CleanupState {
    pub const fn can_transition_to(self, to: Self) -> bool {
        use CleanupState::*;
        matches!(
            (self, to),
            (None, Retained | Removed | CleanupPending)
                | (Retained, Removed | CleanupPending)
                | (CleanupPending, Removed)
        )
    }
}

pub const fn can_transition_execution(from: ExecutionState, to: ExecutionState) -> bool {
    from.can_transition_to(to)
}

pub const fn can_transition_finalize(
    from: FinalizeState,
    to: FinalizeState,
    execution: ExecutionState,
) -> bool {
    from.can_transition_to(to, execution)
}

#[repr(u8)]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CliExitCode {
    Ready = 0,
    NeedsBrain = 10,
    Failed = 11,
    TimedOut = 12,
    Canceled = 13,
    InfraExhausted = 14,
    WaitTimeout = 20,
    NotFound = 21,
    RuntimeUnavailable = 22,
}

impl CliExitCode {
    pub const fn for_execution_state(state: ExecutionState) -> Option<Self> {
        use ExecutionState::*;
        Some(match state {
            Ready => Self::Ready,
            NeedsBrain => Self::NeedsBrain,
            InfraExhausted => Self::InfraExhausted,
            Failed | Skipped => Self::Failed,
            TimedOut => Self::TimedOut,
            Canceled => Self::Canceled,
            Queued | Running | Verifying | Reviewing => return None,
        })
    }

    pub const fn code(self) -> u8 {
        self as u8
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct TaskDefaults {
    pub attempt_timeout_s: u64,
    pub task_deadline_s: u64,
    pub interaction_policy: InteractionPolicy,
    pub second_review: SecondReview,
}

impl Default for TaskDefaults {
    fn default() -> Self {
        Self {
            attempt_timeout_s: 600,
            task_deadline_s: 1_500,
            interaction_policy: InteractionPolicy::NoPrompt,
            second_review: SecondReview::KeyOnly,
        }
    }
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct TaskBrief {
    pub schema_version: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub repo_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub repo_path: Option<PathBuf>,
    pub kind: String,
    pub access: Access,
    pub objective: String,
    #[serde(default)]
    pub context_files: Vec<String>,
    #[serde(default)]
    pub allowed_globs: Vec<String>,
    #[serde(default)]
    pub forbidden_paths: Vec<String>,
    #[serde(default)]
    pub checks: Vec<String>,
    #[serde(default)]
    pub upstream_artifacts: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub attempt_timeout_s: Option<u64>,
    #[serde(
        default,
        deserialize_with = "deserialize_effort",
        skip_serializing_if = "Option::is_none"
    )]
    pub effort: Option<Effort>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task_deadline_s: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub interaction_policy: Option<InteractionPolicy>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub second_review: Option<SecondReview>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub auto_merge: Option<AutoMerge>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub request_id: Option<String>,
}

fn deserialize_effort<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<Effort>, D::Error> {
    Effort::deserialize(deserializer).map(Some)
}

#[derive(Clone, Copy, Debug, Error, Eq, PartialEq)]
#[error("{field}: {message}")]
pub struct ValidationError {
    pub field: &'static str,
    pub message: &'static str,
}

impl ValidationError {
    pub(crate) const fn new(field: &'static str, message: &'static str) -> Self {
        Self { field, message }
    }
}

impl TaskBrief {
    pub fn validate(&self) -> Result<(), ValidationError> {
        self.validate_with_defaults(TaskDefaults::default())
    }

    pub fn validate_with_defaults(&self, defaults: TaskDefaults) -> Result<(), ValidationError> {
        if self.schema_version != SCHEMA_VERSION {
            return Err(ValidationError::new("schema_version", "must be 1"));
        }
        match (&self.repo_id, &self.repo_path) {
            (Some(id), None) if is_identifier(id) => {}
            (Some(_), None) => return Err(ValidationError::new("repo_id", "invalid identifier")),
            (None, Some(path))
                if path.is_absolute() && !path.to_string_lossy().chars().any(char::is_control) => {}
            (None, Some(_)) => {
                return Err(ValidationError::new(
                    "repo_path",
                    "must be an absolute path",
                ));
            }
            _ => {
                return Err(ValidationError::new(
                    "repo_id",
                    "provide exactly one of repo_id and repo_path",
                ));
            }
        }
        if !is_identifier(&self.kind) {
            return Err(ValidationError::new("kind", "invalid identifier"));
        }
        if self.objective.trim().is_empty() || self.objective.contains('\0') {
            return Err(ValidationError::new("objective", "invalid or empty text"));
        }
        if self
            .request_id
            .as_deref()
            .is_some_and(|id| id.trim().is_empty() || id.contains('\0'))
        {
            return Err(ValidationError::new("request_id", "invalid or empty ID"));
        }
        if self.access == Access::Read && !self.allowed_globs.is_empty() {
            return Err(ValidationError::new(
                "allowed_globs",
                "must be empty for read access",
            ));
        }
        for path in &self.context_files {
            relative_components(path, false)
                .map_err(|_| ValidationError::new("context_files", "invalid relative path"))?;
        }
        for (field, patterns) in [
            ("allowed_globs", &self.allowed_globs),
            ("forbidden_paths", &self.forbidden_paths),
        ] {
            for pattern in patterns {
                validate_repo_pattern(pattern, field)?;
            }
        }
        if self.checks.iter().any(|check| !is_identifier(check)) {
            return Err(ValidationError::new("checks", "invalid check ID"));
        }
        if self
            .upstream_artifacts
            .iter()
            .any(|(name, reference)| !is_identifier(name) || !valid_artifact_reference(reference))
        {
            return Err(ValidationError::new(
                "upstream_artifacts",
                "invalid artifact name or reference",
            ));
        }
        validate_task_timeouts(
            self.attempt_timeout_s.unwrap_or(defaults.attempt_timeout_s),
            self.task_deadline_s.unwrap_or(defaults.task_deadline_s),
        )
    }

    pub(crate) fn with_defaults(&self, defaults: TaskDefaults) -> Result<Self, ValidationError> {
        self.validate_with_defaults(defaults)?;
        let mut brief = self.clone();
        if brief.access == Access::Read {
            brief
                .attempt_timeout_s
                .get_or_insert(defaults.attempt_timeout_s);
        }
        brief
            .task_deadline_s
            .get_or_insert(defaults.task_deadline_s);
        brief
            .interaction_policy
            .get_or_insert(defaults.interaction_policy);
        brief.second_review.get_or_insert(defaults.second_review);
        Ok(brief)
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ArtifactRefKind {
    ReportPath,
    DiffPath,
}

impl ArtifactRefKind {
    pub const fn db_kind(self) -> &'static str {
        match self {
            Self::ReportPath => "report",
            Self::DiffPath => "diff",
        }
    }
}

pub fn is_node_id(value: &str) -> bool {
    !value.is_empty()
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-'))
}

pub(crate) fn is_identifier(value: &str) -> bool {
    !value.is_empty()
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-' | b'.'))
}

pub fn parse_artifact_reference(value: &str) -> Option<(&str, ArtifactRefKind)> {
    let inner = value.strip_prefix("{{")?.strip_suffix("}}")?;
    let (node, kind_str) = inner.rsplit_once('.')?;
    if !is_node_id(node) {
        return None;
    }
    let kind = match kind_str {
        "report_path" => ArtifactRefKind::ReportPath,
        "diff_path" => ArtifactRefKind::DiffPath,
        _ => return None,
    };
    Some((node, kind))
}

fn valid_artifact_reference(value: &str) -> bool {
    parse_artifact_reference(value).is_some()
}

pub(crate) fn validate_task_timeouts(attempt: u64, deadline: u64) -> Result<(), ValidationError> {
    validate_timeout("attempt_timeout_s", attempt)?;
    validate_timeout("task_deadline_s", deadline)
}

pub(crate) fn validate_timeout(field: &'static str, seconds: u64) -> Result<(), ValidationError> {
    if seconds == 0
        || i64::try_from(seconds)
            .ok()
            .and_then(chrono::TimeDelta::try_seconds)
            .is_none()
    {
        return Err(ValidationError::new(
            field,
            "must be a positive supported duration",
        ));
    }
    Ok(())
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize, schemars::JsonSchema)]
pub struct Receipt {
    pub schema_version: u32,
    pub id: String,
    pub execution_state: ExecutionState,
    pub finalize_state: FinalizeState,
    pub reason_code: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason_summary: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub recommended_action: Option<String>,
    pub event_seq: u64,
    pub acceptance: Acceptance,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub acceptance_grade: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub decision_token: Option<String>,
    #[serde(flatten)]
    pub merge: MergeReceipt,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub worker: Option<Worker>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub effort_source: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub quality_repairs: Option<u32>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub checks: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub diff: Option<DiffSummary>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub second_review: Option<ReviewSummary>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub api_signal: Option<String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub artifacts: BTreeMap<String, String>,
    #[serde(default)]
    pub truncated: bool,
}

#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq, Serialize, schemars::JsonSchema)]
pub struct MergeReceipt {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub auto_merged: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub auto_merge_block_reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cleanup_state: Option<CleanupState>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub commit_sha: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub diff_stat: Option<DiffSummary>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub baseline_status: Option<String>,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize, schemars::JsonSchema)]
pub struct DiffSummary {
    pub files: u64,
    pub added: u64,
    pub deleted: u64,
    pub net_lines: i64,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize, schemars::JsonSchema)]
pub struct ReviewSummary {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub assurance: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub review_channel: Option<String>,
    pub status: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub worker: Option<Worker>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trigger: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub candidate_oid: Option<String>,
}

pub(crate) fn review_assurance(
    author: Option<&str>,
    reviewer: Option<&str>,
    verdict: Option<&str>,
    channel: Option<&str>,
) -> &'static str {
    if !matches!(verdict, Some("pass" | "changes_requested")) {
        return "unreviewed";
    }
    if channel == Some("sol_fallback") {
        return "same_channel";
    }
    match (author, reviewer) {
        (Some(a), Some(b)) if a == b => "same_channel",
        (Some("sol"), Some("hydrogen")) | (Some("hydrogen"), Some("sol")) => "independent",
        _ => "unknown",
    }
}

#[derive(Debug, Error)]
pub enum ReceiptError {
    #[error("required receipt fields exceed {max_bytes} UTF-8 bytes")]
    RequiredFieldsTooLarge { max_bytes: usize },
    #[error(transparent)]
    Json(#[from] serde_json::Error),
}

impl Receipt {
    /// Keep decision and merge fields while omitting optional details to fit the budget.
    pub fn to_bounded_json(&self, max_bytes: usize) -> Result<String, ReceiptError> {
        let full = serde_json::to_string(self)?;
        if full.len() <= max_bytes {
            return Ok(full);
        }

        let mut receipt = Self {
            schema_version: self.schema_version,
            id: self.id.clone(),
            execution_state: self.execution_state,
            finalize_state: self.finalize_state,
            reason_code: self.reason_code.clone(),
            reason_summary: None,
            recommended_action: None,
            event_seq: self.event_seq,
            acceptance: self.acceptance,
            acceptance_grade: self.acceptance_grade.clone(),
            decision_token: self.decision_token.clone(),
            merge: self.merge.clone(),
            worker: None,
            effort_source: None,
            quality_repairs: None,
            checks: BTreeMap::new(),
            diff: None,
            second_review: None,
            api_signal: None,
            artifacts: BTreeMap::new(),
            truncated: true,
        };
        let mut json = serde_json::to_string(&receipt)?;
        if json.len() > max_bytes {
            return Err(ReceiptError::RequiredFieldsTooLarge { max_bytes });
        }

        receipt.reason_summary = self.reason_summary.clone();
        if !update_if_fits(&receipt, &mut json, max_bytes)? {
            receipt.reason_summary = None;
        }
        receipt.recommended_action = self.recommended_action.clone();
        if !update_if_fits(&receipt, &mut json, max_bytes)? {
            receipt.recommended_action = None;
        }
        receipt.second_review = self.second_review.clone();
        if !update_if_fits(&receipt, &mut json, max_bytes)? {
            receipt.second_review = None;
        }
        for (name, id) in &self.artifacts {
            if name.len().saturating_add(id.len()) > max_bytes {
                continue;
            }
            receipt.artifacts.insert(name.clone(), id.clone());
            if !update_if_fits(&receipt, &mut json, max_bytes)? {
                receipt.artifacts.remove(name);
            }
        }
        receipt.worker = self.worker;
        if !update_if_fits(&receipt, &mut json, max_bytes)? {
            receipt.worker = None;
        }
        receipt.effort_source = self.effort_source.clone();
        if !update_if_fits(&receipt, &mut json, max_bytes)? {
            receipt.effort_source = None;
        }
        receipt.quality_repairs = self.quality_repairs;
        if !update_if_fits(&receipt, &mut json, max_bytes)? {
            receipt.quality_repairs = None;
        }
        receipt.diff = self.diff.clone();
        if !update_if_fits(&receipt, &mut json, max_bytes)? {
            receipt.diff = None;
        }
        receipt.api_signal = self.api_signal.clone();
        if !update_if_fits(&receipt, &mut json, max_bytes)? {
            receipt.api_signal = None;
        }
        for (check, result) in &self.checks {
            if check.len().saturating_add(result.len()) > max_bytes {
                continue;
            }
            receipt.checks.insert(check.clone(), result.clone());
            if !update_if_fits(&receipt, &mut json, max_bytes)? {
                receipt.checks.remove(check);
            }
        }
        Ok(json)
    }
}

fn update_if_fits(
    receipt: &impl Serialize,
    json: &mut String,
    max_bytes: usize,
) -> Result<bool, serde_json::Error> {
    let candidate = serde_json::to_string(receipt)?;
    if candidate.len() > max_bytes {
        return Ok(false);
    }
    *json = candidate;
    Ok(true)
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct GraphNodeSpec {
    pub node_id: String,
    pub brief: TaskBrief,
    #[serde(default)]
    pub depends_on: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub base_from: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub review_of: Option<String>,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct GraphSpec {
    pub schema_version: u32,
    pub repo_id: String,
    pub nodes: Vec<GraphNodeSpec>,
    pub result_node_ids: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub graph_deadline_s: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub auto_merge: Option<AutoMerge>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub request_id: Option<String>,
}

impl GraphSpec {
    pub fn validate(&self) -> Result<(), ValidationError> {
        self.validate_with_defaults(TaskDefaults::default())
    }

    pub fn validate_with_defaults(&self, defaults: TaskDefaults) -> Result<(), ValidationError> {
        if self.schema_version != SCHEMA_VERSION {
            return Err(ValidationError::new("schema_version", "must be 1"));
        }
        if !is_identifier(&self.repo_id) {
            return Err(ValidationError::new("repo_id", "invalid identifier"));
        }
        if self
            .request_id
            .as_deref()
            .is_some_and(|id| id.trim().is_empty() || id.contains('\0'))
        {
            return Err(ValidationError::new("request_id", "invalid or empty ID"));
        }
        if let Some(secs) = self.graph_deadline_s {
            validate_timeout("graph_deadline_s", secs)?;
        }
        if self.nodes.is_empty() {
            return Err(ValidationError::new("nodes", "must not be empty"));
        }
        if self.result_node_ids.is_empty() {
            return Err(ValidationError::new("result_node_ids", "must not be empty"));
        }

        let mut node_map: HashMap<&str, &GraphNodeSpec> = HashMap::with_capacity(self.nodes.len());
        for node in &self.nodes {
            if !is_node_id(&node.node_id) {
                return Err(ValidationError::new("node_id", "invalid node identifier"));
            }
            if node_map.insert(node.node_id.as_str(), node).is_some() {
                return Err(ValidationError::new(
                    "node_id",
                    "duplicate node_id in graph",
                ));
            }
            if node.brief.repo_path.is_some() {
                return Err(ValidationError::new(
                    "brief.repo_path",
                    "DAG nodes require a registered repository ID",
                ));
            }
            node.brief.validate_with_defaults(defaults)?;
            if node.brief.repo_id.as_deref() != Some(self.repo_id.as_str()) {
                return Err(ValidationError::new(
                    "brief.repo_id",
                    "node brief repo_id must match graph repo_id",
                ));
            }
        }

        // A review consumes a candidate before its parent is ready. Splitting
        // these phases also catches indirect cycles through other reviewers.
        #[derive(Clone, Copy, PartialEq, Eq, Hash)]
        enum Phase<'a> {
            Candidate(&'a str),
            Ready(&'a str),
        }
        use Phase::{Candidate, Ready};
        let mut in_degree = HashMap::new();
        let mut adj = HashMap::new();
        let mut edge = |from, to| {
            adj.entry(from).or_insert_with(Vec::new).push(to);
            in_degree.entry(from).or_insert(0usize);
            *in_degree.entry(to).or_insert(0usize) += 1;
        };

        for node in &self.nodes {
            edge(Candidate(&node.node_id), Ready(&node.node_id));
            let mut declared_deps: BTreeSet<&str> = BTreeSet::new();

            for dep in &node.depends_on {
                if dep == &node.node_id {
                    return Err(ValidationError::new(
                        "depends_on",
                        "self-dependency is not allowed",
                    ));
                }
                if !node_map.contains_key(dep.as_str()) {
                    return Err(ValidationError::new(
                        "depends_on",
                        "unknown dependency node_id",
                    ));
                }
                declared_deps.insert(dep.as_str());
            }

            if let Some(base_from) = &node.base_from {
                if node.brief.access != Access::Write {
                    return Err(ValidationError::new(
                        "base_from",
                        "base_from is only allowed on write nodes",
                    ));
                }
                if base_from == &node.node_id {
                    return Err(ValidationError::new(
                        "base_from",
                        "self-dependency is not allowed",
                    ));
                }
                let Some(parent) = node_map.get(base_from.as_str()) else {
                    return Err(ValidationError::new(
                        "base_from",
                        "unknown base_from node_id",
                    ));
                };
                if parent.brief.access != Access::Write {
                    return Err(ValidationError::new(
                        "base_from",
                        "base_from must reference a write node",
                    ));
                }
                declared_deps.insert(base_from.as_str());
            }

            if let Some(review_of) = &node.review_of {
                if node.brief.access != Access::Read {
                    return Err(ValidationError::new(
                        "review_of",
                        "review_of is only allowed on read nodes",
                    ));
                }
                if review_of == &node.node_id {
                    return Err(ValidationError::new(
                        "review_of",
                        "self-dependency is not allowed",
                    ));
                }
                if declared_deps.contains(review_of.as_str()) {
                    return Err(ValidationError::new(
                        "depends_on",
                        "review_of already provides the candidate dependency; remove its target from depends_on",
                    ));
                }
                let Some(target) = node_map.get(review_of.as_str()) else {
                    return Err(ValidationError::new(
                        "review_of",
                        "unknown review_of node_id",
                    ));
                };
                if target.brief.access != Access::Write {
                    return Err(ValidationError::new(
                        "review_of",
                        "review_of must reference a write node",
                    ));
                }
                declared_deps.insert(review_of.as_str());
            }

            for reference in node.brief.upstream_artifacts.values() {
                let Some((ref_node_id, _)) = parse_artifact_reference(reference) else {
                    return Err(ValidationError::new(
                        "upstream_artifacts",
                        "invalid artifact placeholder",
                    ));
                };
                if !declared_deps.contains(ref_node_id) {
                    return Err(ValidationError::new(
                        "upstream_artifacts",
                        "artifact placeholder references undeclared dependency",
                    ));
                }
            }

            for dep in declared_deps {
                if node.review_of.as_deref() == Some(dep) {
                    edge(Candidate(dep), Candidate(&node.node_id));
                    edge(Ready(&node.node_id), Ready(dep));
                } else {
                    edge(Ready(dep), Candidate(&node.node_id));
                }
            }
        }

        // Kahn's algorithm for cycle detection
        let mut queue: VecDeque<_> = in_degree
            .iter()
            .filter_map(|(&id, &deg)| if deg == 0 { Some(id) } else { None })
            .collect();
        let mut visited = 0usize;
        while let Some(u) = queue.pop_front() {
            visited += 1;
            if let Some(neighbors) = adj.get(&u) {
                for &v in neighbors {
                    let deg = in_degree.get_mut(&v).expect("v in deg");
                    *deg -= 1;
                    if *deg == 0 {
                        queue.push_back(v);
                    }
                }
            }
        }
        if visited != in_degree.len() {
            return Err(ValidationError::new("nodes", "graph contains a cycle"));
        }

        let mut seen_results = BTreeSet::new();
        for res_id in &self.result_node_ids {
            if !seen_results.insert(res_id.as_str()) {
                return Err(ValidationError::new(
                    "result_node_ids",
                    "duplicate node_id in result_node_ids",
                ));
            }
            let Some(node) = node_map.get(res_id.as_str()) else {
                return Err(ValidationError::new(
                    "result_node_ids",
                    "result_node_ids references unknown node_id",
                ));
            };
            if node.brief.access != Access::Write {
                return Err(ValidationError::new(
                    "result_node_ids",
                    "result_node_ids must reference write nodes",
                ));
            }
        }

        Ok(())
    }
}

pub fn aggregate_graph_execution_state(
    states: impl IntoIterator<Item = ExecutionState>,
) -> ExecutionState {
    let mut has_queued = false;
    let mut has_running = false;
    let mut has_canceled = false;
    let mut has_timed_out = false;
    let mut has_needs_brain = false;
    let mut has_infra_exhausted = false;
    let mut has_failed = false;
    let mut has_skipped = false;
    let mut count = 0usize;

    for state in states {
        count += 1;
        match state {
            ExecutionState::Queued => has_queued = true,
            ExecutionState::Running | ExecutionState::Verifying | ExecutionState::Reviewing => {
                has_running = true
            }
            ExecutionState::Canceled => has_canceled = true,
            ExecutionState::TimedOut => has_timed_out = true,
            ExecutionState::NeedsBrain => has_needs_brain = true,
            ExecutionState::InfraExhausted => has_infra_exhausted = true,
            ExecutionState::Failed => has_failed = true,
            ExecutionState::Skipped => has_skipped = true,
            ExecutionState::Ready => {}
        }
    }

    if has_running {
        ExecutionState::Running
    } else if has_queued {
        ExecutionState::Queued
    } else if count == 0 {
        ExecutionState::Failed
    } else if has_canceled {
        ExecutionState::Canceled
    } else if has_timed_out {
        ExecutionState::TimedOut
    } else if has_needs_brain {
        ExecutionState::NeedsBrain
    } else if has_infra_exhausted {
        ExecutionState::InfraExhausted
    } else if has_failed {
        ExecutionState::Failed
    } else if has_skipped {
        ExecutionState::Skipped
    } else {
        ExecutionState::Ready
    }
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct GraphNodeSummary {
    pub node_id: String,
    pub task_id: String,
    pub execution_state: ExecutionState,
    pub finalize_state: FinalizeState,
    pub reason_code: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub base_oid: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub candidate_oid: Option<String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub artifacts: BTreeMap<String, String>,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct GraphReceipt {
    pub schema_version: u32,
    pub graph_id: String,
    pub execution_state: ExecutionState,
    pub finalize_state: FinalizeState,
    pub reason_code: String,
    pub event_seq: u64,
    pub nodes: Vec<GraphNodeSummary>,
    pub result_node_ids: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub decision_token: Option<String>,
    #[serde(flatten)]
    pub merge: MergeReceipt,
    #[serde(default)]
    pub truncated: bool,
}

impl GraphReceipt {
    pub fn to_bounded_json(&self, max_bytes: usize) -> Result<String, ReceiptError> {
        let full = serde_json::to_string(self)?;
        if full.len() <= max_bytes {
            return Ok(full);
        }

        let mut receipt = Self {
            schema_version: self.schema_version,
            graph_id: self.graph_id.clone(),
            execution_state: self.execution_state,
            finalize_state: self.finalize_state,
            reason_code: self.reason_code.clone(),
            event_seq: self.event_seq,
            nodes: Vec::new(),
            result_node_ids: Vec::new(),
            decision_token: self.decision_token.clone(),
            merge: self.merge.clone(),
            truncated: true,
        };
        let mut json = serde_json::to_string(&receipt)?;
        if json.len() > max_bytes {
            return Err(ReceiptError::RequiredFieldsTooLarge { max_bytes });
        }

        for id in &self.result_node_ids {
            receipt.result_node_ids.push(id.clone());
            if !update_if_fits(&receipt, &mut json, max_bytes)? {
                receipt.result_node_ids.pop();
                break;
            }
        }
        for node in &self.nodes {
            receipt.nodes.push(node.clone());
            if update_if_fits(&receipt, &mut json, max_bytes)? {
                continue;
            }
            receipt.nodes.pop();

            let compact_node = GraphNodeSummary {
                node_id: node.node_id.clone(),
                task_id: node.task_id.clone(),
                execution_state: node.execution_state,
                finalize_state: node.finalize_state,
                reason_code: node.reason_code.clone(),
                base_oid: None,
                candidate_oid: None,
                artifacts: BTreeMap::new(),
            };
            receipt.nodes.push(compact_node);
            if update_if_fits(&receipt, &mut json, max_bytes)? {
                continue;
            }
            receipt.nodes.pop();
        }
        Ok(json)
    }
}

#[cfg(test)]
mod tests;

use std::{
    collections::{BTreeMap, BTreeSet},
    env, fs, io,
    path::{Path, PathBuf},
};

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use thiserror::Error;

use crate::domain::{
    is_identifier, validate_repo_pattern, validate_task_timeouts, validate_timeout, Effort,
    TaskDefaults, TaskKind, ValidationError, MAX_QUALITY_REPAIRS, SCHEMA_VERSION,
};

pub const DEFAULT_SOL_PROVIDER: &str = "openai";
pub const ALLOWED_SOL_PROVIDERS: [&str; 1] = ["openai"];
pub const SOL_MODEL: &str = "gpt-5-codex";
pub const DEFAULT_SOL_REASONING_EFFORT: &str = "high";

pub fn is_valid_sol_token(val: &str) -> bool {
    !val.is_empty()
        && val.len() <= 128
        && val
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'.' | b':' | b'/' | b'-'))
}

pub(crate) fn is_valid_effort_token(val: &str) -> bool {
    !val.is_empty()
        && val.len() <= 128
        && val
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'.' | b'-'))
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum EffortSource {
    Brief,
    Kind,
    Default,
}

#[derive(Debug, Error)]
pub enum ConfigError {
    #[error("could not read configuration: {0}")]
    Io(#[from] io::Error),
    #[error("invalid configuration TOML at byte {offset}")]
    Toml { offset: usize },
    #[error("could not fingerprint effective configuration")]
    Fingerprint,
    #[error(transparent)]
    Validation(#[from] ValidationError),
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    pub schema_version: u32,
    #[serde(default)]
    pub runtime: RuntimeConfig,
    pub workers: WorkersConfig,
    #[serde(default)]
    pub breaker: BreakerConfig,
    #[serde(default)]
    pub repos: BTreeMap<String, RepoConfig>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct RuntimeConfig {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub budget: Option<BudgetConfig>,
    pub db_path: PathBuf,
    pub worktree_root: PathBuf,
    pub artifact_root: PathBuf,
    pub attempt_timeout_s: u64,
    pub idle_timeout_s: u64,
    pub wall_timeout_s: u64,
    pub timeout_resume_limit: u32,
    pub task_deadline_s: u64,
    pub graph_deadline_s: u64,
    pub validator_timeout_s: u64,
    pub finalize_timeout_s: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub acceptance_env_allowlist: Option<Vec<String>>,
    pub wait_interval_ms: u64,
    pub quality_repair_limit: u32,
    pub second_review: crate::domain::SecondReview,
    pub interaction_policy: crate::domain::InteractionPolicy,
    pub sol_max_parallel: u32,
    pub path_conflict_policy: PathConflictPolicy,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub mergetx_bin: Option<PathBuf>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tracejit_bin: Option<PathBuf>,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum PathConflictPolicy {
    Serialize,
    Reject,
}

impl Default for RuntimeConfig {
    fn default() -> Self {
        let defaults = TaskDefaults::default();
        Self {
            budget: None,
            db_path: PathBuf::from("state").join("orch.sqlite3"),
            worktree_root: PathBuf::from("state").join("worktrees"),
            artifact_root: PathBuf::from("state").join("artifacts"),
            attempt_timeout_s: defaults.attempt_timeout_s,
            idle_timeout_s: 180,
            wall_timeout_s: 900,
            timeout_resume_limit: 1,
            task_deadline_s: defaults.task_deadline_s,
            graph_deadline_s: 4_500,
            validator_timeout_s: 180,
            finalize_timeout_s: 300,
            acceptance_env_allowlist: None,
            wait_interval_ms: 500,
            quality_repair_limit: MAX_QUALITY_REPAIRS,
            second_review: defaults.second_review,
            interaction_policy: defaults.interaction_policy,
            sol_max_parallel: 5,
            path_conflict_policy: PathConflictPolicy::Serialize,
            mergetx_bin: Some(detect_mergetx_bin()),
            tracejit_bin: None,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BudgetUnit {
    Usd,
    MagpieCredits,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BudgetConfig {
    pub unit: BudgetUnit,
    pub daily_limit: f64,
    pub task_limit: f64,
    pub retry_limit: f64,
    pub reserve_per_call: f64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub usage_log: Option<PathBuf>,
}

impl RuntimeConfig {
    pub fn task_defaults(&self) -> TaskDefaults {
        TaskDefaults {
            attempt_timeout_s: self.attempt_timeout_s,
            task_deadline_s: self.task_deadline_s,
            interaction_policy: self.interaction_policy,
            second_review: self.second_review,
        }
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct WorkersConfig {
    pub hydrogen: HydrogenConfig,
    pub sol: SolConfig,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct HydrogenConfig {
    pub gemlatch_bin: Option<PathBuf>,
    pub gateway_endpoint_env: String,
    #[serde(default = "enabled")]
    pub disable_gemlatch_acceptance_retry: bool,
    #[serde(default = "one")]
    pub max_parallel: u32,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct SolConfig {
    #[serde(default = "detect_codex_bin")]
    pub codex_bin: PathBuf,
    #[serde(default = "default_sol_provider")]
    pub provider: String,
    pub model: String,
    #[serde(default = "default_allowed_sol_providers")]
    pub allowed_providers: Vec<String>,
    #[serde(default = "default_allowed_sol_models")]
    pub allowed_models: Vec<String>,
    #[serde(default = "default_reasoning_effort")]
    pub reasoning_effort: String,
    #[serde(default)]
    pub effort_by_kind: BTreeMap<TaskKind, String>,
    pub credential_env: String,
}

impl SolConfig {
    pub fn resolve_effort(&self, explicit: Option<Effort>, kind: TaskKind) -> (&str, EffortSource) {
        if let Some(effort) = explicit {
            (effort.as_str(), EffortSource::Brief)
        } else if let Some(effort) = self.effort_by_kind.get(&kind) {
            (effort, EffortSource::Kind)
        } else {
            (&self.reasoning_effort, EffortSource::Default)
        }
    }

    pub fn effort_for(&self, effort: Option<Effort>) -> &str {
        self.resolve_effort(effort, TaskKind::default()).0
    }

    pub fn validate_allowlist(&self) -> Result<(), ValidationError> {
        if self.allowed_providers.is_empty() {
            return Err(ValidationError::new(
                "workers.sol.allowed_providers",
                "must not be empty",
            ));
        }
        if !self
            .allowed_providers
            .iter()
            .all(|provider| is_valid_sol_token(provider))
        {
            return Err(ValidationError::new(
                "workers.sol.allowed_providers",
                "contains invalid characters",
            ));
        }
        if self.allowed_models.is_empty() {
            return Err(ValidationError::new(
                "workers.sol.allowed_models",
                "must not be empty",
            ));
        }
        if !self
            .allowed_models
            .iter()
            .all(|model| is_valid_sol_token(model))
        {
            return Err(ValidationError::new(
                "workers.sol.allowed_models",
                "contains invalid characters",
            ));
        }
        if !is_valid_sol_token(&self.provider)
            || !self
                .allowed_providers
                .iter()
                .any(|provider| provider == &self.provider)
        {
            return Err(ValidationError::new(
                "workers.sol.provider",
                "provider is not allowlisted",
            ));
        }
        if !is_valid_sol_token(&self.model)
            || !self.allowed_models.iter().any(|model| model == &self.model)
        {
            return Err(ValidationError::new(
                "workers.sol.model",
                "model is not allowlisted",
            ));
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub struct BreakerConfig {
    pub payment_cooldown_s: u64,
    pub rate_limit_default_s: u64,
    pub transient_failures_to_open: u32,
    pub transient_cooldown_s: u64,
}

impl Default for BreakerConfig {
    fn default() -> Self {
        Self {
            payment_cooldown_s: 600,
            rate_limit_default_s: 60,
            transient_failures_to_open: 3,
            transient_cooldown_s: 120,
        }
    }
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct RepoConfig {
    pub root: PathBuf,
    pub target_ref: String,
    #[serde(default = "default_primary_ref")]
    pub primary_ref: String,
    #[serde(default = "one")]
    pub policy_version: u32,
    #[serde(default)]
    pub forbidden_paths: Vec<String>,
    pub cargo_target_dir: Option<PathBuf>,
    #[serde(default)]
    pub checks: BTreeMap<String, Vec<String>>,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub(crate) struct ConfigurationOwner {
    pub source: String,
    pub fingerprint: String,
}

impl ConfigurationOwner {
    pub fn load(path: &Path) -> Result<(Config, Self), ConfigError> {
        let source = crate::platform::path_identity(&fs::canonicalize(path)?);
        let config = Config::load(path)?;
        // Config contains environment variable names, never their values.
        let effective = serde_json::to_vec(&config).map_err(|_| ConfigError::Fingerprint)?;
        let fingerprint = hex::encode(Sha256::digest(effective));
        Ok((
            config,
            Self {
                source,
                fingerprint,
            },
        ))
    }
}

impl Config {
    pub fn parse(source: &str) -> Result<Self, ConfigError> {
        let config: Self = toml::from_str(source).map_err(|error: toml::de::Error| {
            // TOML diagnostics can embed the source line, including credential literals.
            ConfigError::Toml {
                offset: error.span().map_or(0, |span| span.start),
            }
        })?;
        config.validate()?;
        Ok(config)
    }

    pub fn load(path: impl AsRef<Path>) -> Result<Self, ConfigError> {
        let path = std::path::absolute(path)?;
        let mut config = Self::parse(&fs::read_to_string(&path)?)?;
        if let Some(base) = path.parent() {
            for path in [
                &mut config.runtime.db_path,
                &mut config.runtime.worktree_root,
                &mut config.runtime.artifact_root,
            ] {
                *path = base.join(&*path);
            }
            if let Some(path) = &mut config.workers.hydrogen.gemlatch_bin {
                *path = base.join(&*path);
            }
            if let Some(path) = &mut config.runtime.mergetx_bin {
                if path.components().count() > 1 {
                    *path = base.join(&*path);
                }
            }
            if let Some(path) = &mut config.runtime.tracejit_bin {
                if path.components().count() > 1 {
                    *path = base.join(&*path);
                }
            }
            let codex_bin = &mut config.workers.sol.codex_bin;
            if codex_bin.components().count() > 1 {
                *codex_bin = base.join(&*codex_bin);
            }
            for repo in config.repos.values_mut() {
                repo.root = base.join(&repo.root);
                if let Some(path) = &mut repo.cargo_target_dir {
                    *path = base.join(&*path);
                }
            }
        }
        config.validate()?;
        Ok(config)
    }

    pub fn validate(&self) -> Result<(), ValidationError> {
        if self.schema_version != SCHEMA_VERSION {
            return Err(ValidationError::new("schema_version", "must be 1"));
        }
        self.validate_runtime()?;
        self.validate_workers()?;

        let mut roots = BTreeSet::new();
        for (id, repo) in &self.repos {
            if !is_identifier(id) {
                return Err(ValidationError::new("repos", "invalid repository ID"));
            }
            validate_path("repos.root", &repo.root)?;
            let root_key = repo
                .root
                .components()
                .collect::<PathBuf>()
                .to_string_lossy()
                .replace('\\', "/")
                .to_lowercase();
            if !roots.insert(root_key) {
                return Err(ValidationError::new(
                    "repos.root",
                    "duplicate repository root",
                ));
            }
            if !valid_branch_ref(&repo.target_ref) {
                return Err(ValidationError::new(
                    "repos.target_ref",
                    "must be a valid refs/heads/ reference",
                ));
            }
            if !valid_branch_ref(&repo.primary_ref) {
                return Err(ValidationError::new(
                    "repos.primary_ref",
                    "must be a valid refs/heads/ reference",
                ));
            }
            if repo.policy_version == 0 {
                return Err(ValidationError::new(
                    "repos.policy_version",
                    "must be positive",
                ));
            }
            if let Some(path) = &repo.cargo_target_dir {
                validate_path("repos.cargo_target_dir", path)?;
            }
            for pattern in &repo.forbidden_paths {
                validate_repo_pattern(pattern, "repos.forbidden_paths")?;
            }
            for (check, argv) in &repo.checks {
                if check == crate::acceptance::evidence::FUNCTIONAL
                    || !is_identifier(check)
                    || argv.first().is_none_or(|command| command.trim().is_empty())
                    || argv.iter().any(|argument| argument.contains('\0'))
                {
                    return Err(ValidationError::new(
                        "repos.checks",
                        "invalid check ID or argv",
                    ));
                }
            }
        }
        Ok(())
    }

    fn validate_runtime(&self) -> Result<(), ValidationError> {
        let runtime = &self.runtime;
        if let Some(b) = &runtime.budget {
            let limits = [
                b.daily_limit,
                b.task_limit,
                b.retry_limit,
                b.reserve_per_call,
            ];
            if limits
                .iter()
                .any(|x| !x.is_finite() || !(0.0..=1_000_000_000.0).contains(x))
                || b.reserve_per_call < 0.000001
            {
                return Err(ValidationError::new(
                    "runtime.budget",
                    "invalid spending limits or reservation",
                ));
            }
            match (b.unit, &b.usage_log) {
                (BudgetUnit::Usd, None) => {}
                (BudgetUnit::MagpieCredits, Some(p)) if p.is_absolute()
                    && !p.to_string_lossy().starts_with(r"\\") && !p.to_string_lossy().starts_with("//")
                    && self.workers.sol.provider == "magpie" => {}
                _ => return Err(ValidationError::new(
                    "runtime.budget.usage_log",
                    "Magpie credits require the magpie provider and an absolute local usage log. USD uses worker charges.",
                )),
            }
        }
        validate_task_timeouts(runtime.attempt_timeout_s, runtime.task_deadline_s)?;
        for (field, seconds) in [
            ("idle_timeout_s", runtime.idle_timeout_s),
            ("wall_timeout_s", runtime.wall_timeout_s),
            ("graph_deadline_s", runtime.graph_deadline_s),
            ("validator_timeout_s", runtime.validator_timeout_s),
            ("finalize_timeout_s", runtime.finalize_timeout_s),
            (
                "breaker.payment_cooldown_s",
                self.breaker.payment_cooldown_s,
            ),
            (
                "breaker.rate_limit_default_s",
                self.breaker.rate_limit_default_s,
            ),
            (
                "breaker.transient_cooldown_s",
                self.breaker.transient_cooldown_s,
            ),
        ] {
            validate_timeout(field, seconds)?;
        }
        if let Some(names) = &runtime.acceptance_env_allowlist {
            for name in names {
                validate_env_name("runtime.acceptance_env_allowlist", name)?;
            }
        }
        if runtime.wait_interval_ms == 0 {
            return Err(ValidationError::new("wait_interval_ms", "must be positive"));
        }
        if self.breaker.transient_failures_to_open == 0 {
            return Err(ValidationError::new(
                "breaker.transient_failures_to_open",
                "must be positive",
            ));
        }
        if runtime.quality_repair_limit > MAX_QUALITY_REPAIRS {
            return Err(ValidationError::new(
                "quality_repair_limit",
                "must be at most 2",
            ));
        }
        if runtime.timeout_resume_limit > 1 {
            return Err(ValidationError::new(
                "timeout_resume_limit",
                "must be 0 or 1",
            ));
        }
        if !(1..=5).contains(&runtime.sol_max_parallel) {
            return Err(ValidationError::new("sol_max_parallel", "must be in 1..=5"));
        }
        if let Some(path) = &runtime.tracejit_bin {
            validate_path("runtime.tracejit_bin", path)?;
        }
        for (field, path) in [
            ("runtime.db_path", &runtime.db_path),
            ("runtime.worktree_root", &runtime.worktree_root),
            ("runtime.artifact_root", &runtime.artifact_root),
        ] {
            validate_path(field, path)?;
        }
        Ok(())
    }

    fn validate_workers(&self) -> Result<(), ValidationError> {
        let hydrogen = &self.workers.hydrogen;
        let sol = &self.workers.sol;
        if hydrogen.max_parallel != 1 {
            return Err(ValidationError::new(
                "workers.hydrogen.max_parallel",
                "must be 1",
            ));
        }
        if !hydrogen.disable_gemlatch_acceptance_retry {
            return Err(ValidationError::new(
                "workers.hydrogen.disable_gemlatch_acceptance_retry",
                "must be enabled",
            ));
        }
        sol.validate_allowlist()?;
        for (field, effort) in
            std::iter::once(("workers.sol.reasoning_effort", &sol.reasoning_effort)).chain(
                sol.effort_by_kind
                    .values()
                    .map(|effort| ("workers.sol.effort_by_kind", effort)),
            )
        {
            if !is_valid_effort_token(effort) {
                return Err(ValidationError::new(field, "invalid reasoning effort"));
            }
        }
        validate_path("workers.sol.codex_bin", &sol.codex_bin)?;
        if let Some(gemlatch_bin) = &hydrogen.gemlatch_bin {
            validate_path("workers.hydrogen.gemlatch_bin", gemlatch_bin)?;
        }
        validate_env_name("workers.sol.credential_env", &sol.credential_env)?;
        validate_env_name(
            "workers.hydrogen.gateway_endpoint_env",
            &hydrogen.gateway_endpoint_env,
        )?;
        Ok(())
    }
}

fn validate_path(field: &'static str, path: &Path) -> Result<(), ValidationError> {
    if path.as_os_str().is_empty() || path.to_string_lossy().chars().any(char::is_control) {
        return Err(ValidationError::new(field, "invalid or empty path"));
    }
    Ok(())
}

fn validate_env_name(field: &'static str, name: &str) -> Result<(), ValidationError> {
    let mut bytes = name.bytes();
    let valid = bytes.next().is_some_and(|byte| byte.is_ascii_uppercase())
        && bytes.all(|byte| byte.is_ascii_uppercase() || byte.is_ascii_digit() || byte == b'_');
    if !valid {
        return Err(ValidationError::new(
            field,
            "expected an environment variable name",
        ));
    }
    Ok(())
}

fn valid_branch_ref(reference: &str) -> bool {
    reference.strip_prefix("refs/heads/").is_some_and(|name| {
        !name.ends_with('.')
            && !name.contains("..")
            && !name.contains("@{")
            && !name.chars().any(|ch| {
                ch.is_control() || matches!(ch, ' ' | '~' | '^' | ':' | '?' | '*' | '[' | '\\')
            })
            && name
                .split('/')
                .all(|part| !part.is_empty() && !part.starts_with('.') && !part.ends_with(".lock"))
    })
}

fn enabled() -> bool {
    true
}

fn default_primary_ref() -> String {
    "refs/heads/main".to_owned()
}

fn one() -> u32 {
    1
}

fn default_sol_provider() -> String {
    DEFAULT_SOL_PROVIDER.to_owned()
}

fn default_allowed_sol_providers() -> Vec<String> {
    ALLOWED_SOL_PROVIDERS
        .iter()
        .map(|s| (*s).to_owned())
        .collect()
}

fn default_allowed_sol_models() -> Vec<String> {
    vec![SOL_MODEL.to_owned()]
}

fn default_reasoning_effort() -> String {
    DEFAULT_SOL_REASONING_EFFORT.to_owned()
}

fn detect_codex_bin() -> PathBuf {
    let appdata_shim = env::var_os("APPDATA")
        .map(PathBuf::from)
        .filter(|root| root.is_absolute())
        .map(|root| root.join("npm").join("codex.cmd"));
    if let Some(path) = appdata_shim.as_ref().filter(|path| path.is_file()) {
        return path.clone();
    }
    if let Some(search_path) = env::var_os("PATH") {
        for dir in env::split_paths(&search_path).filter(|dir| dir.is_absolute()) {
            for executable in ["codex.cmd", "codex.exe"] {
                let path = dir.join(executable);
                if path.is_file() {
                    return path;
                }
            }
        }
    }
    appdata_shim.unwrap_or_else(|| PathBuf::from("codex.cmd"))
}

fn detect_mergetx_bin() -> PathBuf {
    let local = PathBuf::from(".cargo").join("bin").join("mergetx.exe");
    if local.is_file() {
        return local;
    }
    if let Some(search_path) = env::var_os("PATH") {
        for dir in env::split_paths(&search_path).filter(|dir| dir.is_absolute()) {
            for executable in ["mergetx", "mergetx.exe"] {
                let path = dir.join(executable);
                if path.is_file() {
                    return path;
                }
            }
        }
    }
    PathBuf::from("mergetx")
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod effort_tests {
    use super::*;

    fn config(fields: &str) -> Result<Config, ConfigError> {
        Config::parse(&format!(
            "schema_version = 1\n[workers.hydrogen]\ngateway_endpoint_env = 'ENDPOINT'\n\
             [workers.sol]\nmodel = 'gpt-5-codex'\ncredential_env = 'CREDENTIAL'\n{fields}"
        ))
    }

    #[test]
    fn omitted_kind_efforts_preserve_defaults_and_strict_fields() {
        let cfg = config("").unwrap();
        assert!(cfg.workers.sol.effort_by_kind.is_empty());
        assert_eq!(
            cfg.workers.sol.resolve_effort(None, "fix".into()),
            ("high", EffortSource::Default)
        );
        assert!(matches!(
            config("unknown = 1"),
            Err(ConfigError::Toml { .. })
        ));
    }

    #[test]
    fn effort_resolution_prioritizes_brief_then_kind_then_default() {
        let cfg = config("reasoning_effort = 'medium'\neffort_by_kind = { fix = 'high' }").unwrap();
        let sol = &cfg.workers.sol;
        assert_eq!(
            sol.resolve_effort(Some(Effort::Xhigh), "fix".into()),
            ("xhigh", EffortSource::Brief)
        );
        assert_eq!(
            sol.resolve_effort(None, "fix".into()),
            ("high", EffortSource::Kind)
        );
        assert_eq!(
            sol.resolve_effort(None, "review".into()),
            ("medium", EffortSource::Default)
        );
    }

    #[test]
    fn rejects_invalid_default_and_kind_effort_tokens() {
        for token in [
            "",
            " ",
            "bad token",
            "high;exec",
            "high\\n",
            "high/low",
            &"x".repeat(129),
        ] {
            for (field, value) in [
                ("reasoning_effort", format!("\"{token}\"")),
                (
                    "effort_by_kind",
                    format!("{{ fix = 'high', review = \"{token}\" }}"),
                ),
            ] {
                let Err(ConfigError::Validation(err)) = config(&format!("{field} = {value}"))
                else {
                    panic!("expected validation failure for {field}: {token:?}");
                };
                assert_eq!(err.field, format!("workers.sol.{field}"));
            }
        }
    }
}

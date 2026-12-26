use std::{
    collections::{BTreeMap, HashMap},
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use globset::{GlobBuilder, GlobSet, GlobSetBuilder};
use serde::Deserialize;
use tokio_util::sync::CancellationToken;

use crate::{
    config::Config,
    domain::{relative_components, DiffSummary, SecondReview},
    git::{
        collect_changed_paths, compute_diff_stats, is_adhoc_ref, verify_whitespace, ChangedPath,
    },
    platform::{has_out_of_tree_reparse_point, run_command_in_job, CommandSpec},
    scheduler::{AcceptanceOutcome, AcceptanceRunner, BoxFuture},
    store::{Store, TaskRecord},
    submission::{ADHOC_CARGO_CHECK, ADHOC_DIFF_CHECK},
};

mod adhoc;
pub(crate) mod evidence;
const BUILTIN_FORBIDDEN_PATHS: [&str; 2] = [".git", ".git/**"];

pub struct RealAcceptanceRunner {
    store: Arc<Mutex<Store>>,
    config: Config,
    last_paths: Mutex<HashMap<String, Vec<String>>>,
}

impl RealAcceptanceRunner {
    pub fn new(store: Arc<Mutex<Store>>, config: Config) -> Self {
        Self {
            store,
            config,
            last_paths: Mutex::new(HashMap::new()),
        }
    }

    fn resolve_worktree_path(&self, task_id: &str) -> PathBuf {
        if let Ok(store) = self.store.lock() {
            if let Ok(Some(integ)) = store.get_runtime_kv(&format!("integ_worktree:{task_id}")) {
                return PathBuf::from(integ);
            }
            if let Ok(Some(wt)) = store.get_task_worktree(task_id) {
                return PathBuf::from(wt.root_path);
            }
        }
        self.config.runtime.worktree_root.join(task_id)
    }
}

impl AcceptanceRunner for RealAcceptanceRunner {
    fn run<'a>(
        &'a self,
        task: &'a TaskRecord,
        candidate_oid: Option<&'a str>,
        timeout: Duration,
        cancel: CancellationToken,
    ) -> BoxFuture<'a, AcceptanceOutcome> {
        Box::pin(async move {
            let started = Instant::now();
            let mut checks_summary = BTreeMap::new();

            let repo_cfg = self
                .store
                .lock()
                .expect("store lock")
                .resolve_repo_config(&task.repo_id);
            let Ok(mut repo_cfg) = repo_cfg else {
                checks_summary.insert("diff_scope".to_owned(), "fail".to_owned());
                return AcceptanceOutcome {
                    passed: false,
                    checks_summary,
                    failure_feedback: Some(format!("unknown repository: {}", task.repo_id)),
                    diff_stats: None,
                };
            };

            let adhoc = is_adhoc_ref(&repo_cfg.target_ref);
            let mut changed = Vec::new();
            let worktree_path = if task.brief.access == crate::domain::Access::Read && !adhoc {
                checks_summary.insert("diff_scope".to_owned(), "pass".to_owned());
                if task.brief.checks.is_empty()
                    && (task.brief.repo_path.is_none() || repo_cfg.checks.is_empty())
                {
                    return AcceptanceOutcome {
                        passed: true,
                        checks_summary,
                        failure_feedback: None,
                        diff_stats: None,
                    };
                }
                repo_cfg.root.clone()
            } else {
                let wt = self.resolve_worktree_path(&task.id);
                let initial_changes = match collect_changed_paths(&wt, &task.base_oid).await {
                    Ok(changes) => changes,
                    Err(err) => {
                        checks_summary.insert("diff_scope".to_owned(), "fail".to_owned());
                        return AcceptanceOutcome {
                            passed: false,
                            checks_summary,
                            failure_feedback: Some(format!(
                                "failed to collect changed paths: {err}"
                            )),
                            diff_stats: None,
                        };
                    }
                };

                if let Err(reason) = validate_changed_scope(
                    &wt,
                    &initial_changes,
                    &repo_cfg.forbidden_paths,
                    &task.brief.forbidden_paths,
                    &task.brief.allowed_globs,
                ) {
                    checks_summary.insert("diff_scope".to_owned(), "fail".to_owned());
                    return AcceptanceOutcome {
                        passed: false,
                        checks_summary,
                        failure_feedback: Some(reason),
                        diff_stats: None,
                    };
                }
                checks_summary.insert("diff_scope".to_owned(), "pass".to_owned());
                changed = initial_changes;
                wt
            };

            let mut selected_checks = task.brief.checks.clone();
            if adhoc {
                if worktree_path.join("Cargo.toml").is_file() {
                    repo_cfg
                        .checks
                        .entry(ADHOC_CARGO_CHECK.to_owned())
                        .or_insert_with(|| ["cargo", "test"].map(str::to_owned).to_vec());
                }
                selected_checks.retain(|id| id != ADHOC_DIFF_CHECK);
                if let Err(err) = verify_whitespace(
                    &worktree_path,
                    &task.base_oid,
                    None,
                    timeout.saturating_sub(started.elapsed()),
                    cancel.clone(),
                )
                .await
                {
                    checks_summary.insert(ADHOC_DIFF_CHECK.to_owned(), "fail".to_owned());
                    return AcceptanceOutcome {
                        passed: false,
                        checks_summary,
                        failure_feedback: Some(err.to_string()),
                        diff_stats: None,
                    };
                }
                checks_summary.insert(ADHOC_DIFF_CHECK.to_owned(), "pass".to_owned());
            }
            if task.brief.repo_path.is_some() || adhoc {
                for id in repo_cfg.checks.keys() {
                    if !(selected_checks.contains(id) || adhoc && id == ADHOC_DIFF_CHECK) {
                        selected_checks.push(id.clone());
                    }
                }
            }

            let mut checks = Vec::new();
            for check_id in &selected_checks {
                let Some((program, args)) = repo_cfg
                    .checks
                    .get(check_id)
                    .and_then(|argv| argv.split_first())
                else {
                    checks_summary.insert(check_id.clone(), "fail".to_owned());
                    return AcceptanceOutcome {
                        passed: false,
                        checks_summary,
                        failure_feedback: Some(format!("unregistered check ID: {check_id}")),
                        diff_stats: None,
                    };
                };
                let mut spec = CommandSpec::new(program, args.to_vec(), &worktree_path);
                spec.env_allowlist = self.config.runtime.acceptance_env_allowlist.clone();
                if let Some(target_dir) = &repo_cfg.cargo_target_dir {
                    spec.env.insert(
                        "CARGO_TARGET_DIR".to_owned(),
                        target_dir.to_string_lossy().into_owned(),
                    );
                }
                checks.push((check_id.clone(), spec));
            }
            if adhoc && task.brief.access == crate::domain::Access::Write {
                let plan = match adhoc::plan(&worktree_path, &task.base_oid, &changed).await {
                    Ok(plan) => plan,
                    Err(reason) => {
                        checks_summary.insert("project_checks".into(), "fail".into());
                        return AcceptanceOutcome {
                            passed: false,
                            checks_summary,
                            failure_feedback: Some(reason),
                            diff_stats: None,
                        };
                    }
                };
                checks_summary.extend(plan.skipped);
                for (id, mut spec) in plan.commands {
                    spec.env_allowlist = Some(
                        self.config
                            .runtime
                            .acceptance_env_allowlist
                            .clone()
                            .unwrap_or_else(adhoc::default_env),
                    );
                    checks.push((id, spec));
                }
                if checks.is_empty() && !checks_summary.values().any(|v| v == "not_run") {
                    checks_summary.insert("functional_tests".into(), "not_run".into());
                }
            }
            let ran_checks = !checks.is_empty();
            let checked_files =
                if adhoc && ran_checks && task.brief.access == crate::domain::Access::Write {
                    match adhoc::candidate_files(&worktree_path, &changed) {
                        Ok(files) => Some(files),
                        Err(reason) => {
                            checks_summary.insert("project_checks".into(), "fail".into());
                            return AcceptanceOutcome {
                                passed: false,
                                checks_summary,
                                failure_feedback: Some(reason),
                                diff_stats: None,
                            };
                        }
                    }
                } else {
                    None
                };
            for (check_id, spec) in checks {
                if cancel.is_cancelled() {
                    checks_summary.insert(check_id.clone(), "canceled".to_owned());
                    return AcceptanceOutcome {
                        passed: false,
                        checks_summary,
                        failure_feedback: Some("canceled during acceptance".to_owned()),
                        diff_stats: None,
                    };
                }
                let remaining = timeout.saturating_sub(started.elapsed());
                if remaining.is_zero() {
                    checks_summary.insert(check_id.clone(), "timeout".to_owned());
                    return AcceptanceOutcome {
                        passed: false,
                        checks_summary,
                        failure_feedback: Some(format!(
                            "acceptance timeout before check {check_id}"
                        )),
                        diff_stats: None,
                    };
                }

                let cwd = spec.cwd.clone();
                let output = run_command_in_job(spec, remaining, cancel.clone()).await;
                let mut observed = evidence::Evidence::Other;
                if let Ok(out) = &output {
                    let mut evidence = out.evidence();
                    observed = evidence::observe(&check_id, &out.stdout, &out.stderr, !adhoc);
                    evidence["tests_passed"] = match observed {
                        evidence::Evidence::Passed(n) => serde_json::json!(n),
                        _ => serde_json::Value::Null,
                    };
                    evidence["check_id"] = serde_json::json!(check_id);
                    evidence["cwd"] = serde_json::json!(cwd);
                    evidence["stdout_excerpt"] =
                        serde_json::json!(crate::executors::sanitize_and_bound(
                            &String::from_utf8_lossy(&out.stdout),
                            &self.config,
                            4096
                        ));
                    evidence["stderr_excerpt"] =
                        serde_json::json!(crate::executors::sanitize_and_bound(
                            &String::from_utf8_lossy(&out.stderr),
                            &self.config,
                            4096
                        ));
                    let evidence_task_id = {
                        let store = self.store.lock().expect("store lock");
                        if store.get_task_record(&task.id).is_ok() {
                            task.id.clone()
                        } else {
                            match store.list_graph_tasks(&task.id) {
                                Ok(tasks) => tasks
                                    .into_iter()
                                    .find(|node| node.node_id == task.node_id)
                                    .map(|node| node.id)
                                    .unwrap_or_else(|| task.id.clone()),
                                Err(_) => task.id.clone(),
                            }
                        }
                    };
                    let published = crate::artifacts::publish_artifact(
                        &mut self.store.lock().expect("store lock"),
                        &self.config.runtime.artifact_root,
                        &evidence_task_id,
                        None,
                        "check_evidence",
                        &format!(
                            "{}/checks/{}.json",
                            evidence_task_id,
                            uuid::Uuid::new_v4().simple()
                        ),
                        candidate_oid,
                        evidence.to_string().as_bytes(),
                    );
                    if let Err(err) = published {
                        checks_summary.insert(check_id.clone(), "evidence_error".into());
                        return AcceptanceOutcome {
                            passed: false,
                            checks_summary,
                            failure_feedback: Some(format!(
                                "check evidence could not be published: {err}"
                            )),
                            diff_stats: None,
                        };
                    }
                }
                match output {
                    Ok(out) if out.stdout_truncated || out.stderr_truncated => {
                        checks_summary.insert(check_id.clone(), "output_incomplete".to_owned());
                        return AcceptanceOutcome { passed: false, checks_summary, failure_feedback: Some(format!("check {check_id}: output incomplete (stdout_truncated={}, stderr_truncated={})", out.stdout_truncated, out.stderr_truncated)), diff_stats: None };
                    }
                    Ok(out) if out.success() => match observed {
                        evidence::Evidence::Failed => {
                            checks_summary.insert(check_id.clone(), "fail".into());
                            return AcceptanceOutcome {
                                passed: false,
                                checks_summary,
                                diff_stats: None,
                                failure_feedback: Some(format!(
                                    "check {check_id} reported failing or invalid test counts"
                                )),
                            };
                        }
                        evidence::Evidence::NotRun => {
                            checks_summary.insert(check_id, "not_run".into());
                        }
                        evidence::Evidence::Passed(_) | evidence::Evidence::Other => {
                            if matches!(observed, evidence::Evidence::Passed(_)) {
                                checks_summary.insert(evidence::FUNCTIONAL.into(), "pass".into());
                            }
                            checks_summary.insert(check_id, "pass".into());
                        }
                    },
                    Ok(out) if out.timed_out => {
                        checks_summary.insert(check_id.clone(), "timeout".to_owned());
                        return AcceptanceOutcome {
                            passed: false,
                            checks_summary,
                            failure_feedback: Some(format!("check {check_id} timed out")),
                            diff_stats: None,
                        };
                    }
                    Ok(out) if out.canceled => {
                        checks_summary.insert(check_id.clone(), "canceled".to_owned());
                        return AcceptanceOutcome {
                            passed: false,
                            checks_summary,
                            failure_feedback: Some(format!("check {check_id} canceled")),
                            diff_stats: None,
                        };
                    }
                    Ok(out) => {
                        checks_summary.insert(check_id.clone(), "fail".to_owned());
                        let stderr = String::from_utf8_lossy(&out.stderr).trim().to_owned();
                        let stdout = String::from_utf8_lossy(&out.stdout).trim().to_owned();
                        let detail = if stderr.is_empty() { stdout } else { stderr };
                        let snippet =
                            crate::executors::sanitize_and_bound(&detail, &self.config, 600);
                        return AcceptanceOutcome {
                            passed: false,
                            checks_summary,
                            failure_feedback: Some(format!(
                                "check {check_id} failed (exit {:?}): {snippet}",
                                out.exit_code
                            )),
                            diff_stats: None,
                        };
                    }
                    Err(err) => {
                        checks_summary.insert(check_id.clone(), "fail".to_owned());
                        return AcceptanceOutcome {
                            passed: false,
                            checks_summary,
                            failure_feedback: Some(format!(
                                "failed to run check {check_id}: {err}"
                            )),
                            diff_stats: None,
                        };
                    }
                }
            }

            // Re-verify changed paths after checks so tests cannot write into forbidden areas.
            let post_changes = match collect_changed_paths(&worktree_path, &task.base_oid).await {
                Ok(changes) => changes,
                Err(err) => {
                    checks_summary.insert("diff_scope".to_owned(), "fail".to_owned());
                    return AcceptanceOutcome {
                        passed: false,
                        checks_summary,
                        failure_feedback: Some(format!("failed post-check path collection: {err}")),
                        diff_stats: None,
                    };
                }
            };
            if let Err(reason) = validate_changed_scope(
                &worktree_path,
                &post_changes,
                &repo_cfg.forbidden_paths,
                &task.brief.forbidden_paths,
                &task.brief.allowed_globs,
            ) {
                checks_summary.insert("diff_scope".to_owned(), "fail".to_owned());
                return AcceptanceOutcome {
                    passed: false,
                    checks_summary,
                    failure_feedback: Some(format!("post-check scope violation: {reason}")),
                    diff_stats: None,
                };
            }
            if let Some(before) = checked_files {
                let result = adhoc::candidate_files(&worktree_path, &post_changes);
                if result.as_ref() != Ok(&before) {
                    checks_summary.insert("candidate_consistency".into(), "fail".into());
                    return AcceptanceOutcome {
                        passed:false, checks_summary, diff_stats:None,
                        failure_feedback:Some(result.err().unwrap_or_else(|| "project checks modified candidate files; configure non-mutating checks or ignore generated output".into())),
                    };
                }
                checks_summary.insert("candidate_consistency".into(), "pass".into());
            }
            if adhoc && ran_checks {
                if let Err(err) = verify_whitespace(
                    &worktree_path,
                    &task.base_oid,
                    None,
                    timeout.saturating_sub(started.elapsed()),
                    cancel.clone(),
                )
                .await
                {
                    checks_summary.insert(ADHOC_DIFF_CHECK.to_owned(), "fail".to_owned());
                    return AcceptanceOutcome {
                        passed: false,
                        checks_summary,
                        failure_feedback: Some(err.to_string()),
                        diff_stats: None,
                    };
                }
            }

            let diff_stats = compute_diff_stats(&worktree_path, &task.base_oid, candidate_oid)
                .await
                .ok();
            let changed_paths: Vec<String> = post_changes
                .into_iter()
                .filter(|c| c.kind != crate::git::ChangeKind::Ignored)
                .flat_map(|c| std::iter::once(c.path).chain(c.old_path))
                .collect();
            if let Ok(mut map) = self.last_paths.lock() {
                map.insert(task.id.clone(), changed_paths);
            }

            AcceptanceOutcome {
                passed: true,
                checks_summary,
                failure_feedback: None,
                diff_stats,
            }
        })
    }

    fn last_changed_paths(&self, task_id: &str) -> Vec<String> {
        self.last_paths
            .lock()
            .ok()
            .and_then(|map| map.get(task_id).cloned())
            .unwrap_or_default()
    }
}

pub fn validate_changed_scope(
    worktree_path: &Path,
    changes: &[ChangedPath],
    repo_forbidden: &[String],
    brief_forbidden: &[String],
    allowed_globs: &[String],
) -> Result<(), String> {
    let mut forbidden_patterns = Vec::new();
    for pat in BUILTIN_FORBIDDEN_PATHS {
        forbidden_patterns.push(pat.to_owned());
    }
    forbidden_patterns.extend(repo_forbidden.iter().cloned());
    forbidden_patterns.extend(brief_forbidden.iter().cloned());

    let forbidden_set = build_glob_set(&forbidden_patterns)?;
    let allowed_set = if allowed_globs.is_empty() {
        None
    } else {
        Some(build_glob_set(allowed_globs)?)
    };

    for change in changes {
        let mut endpoints = vec![change.path.as_str()];
        if let Some(old) = change.old_path.as_deref() {
            endpoints.push(old);
        }
        for raw in endpoints {
            let norm = normalize_and_check_repo_path(worktree_path, raw)?;
            if forbidden_set.is_match(&norm) {
                return Err(format!("changed path touches forbidden scope: {norm}"));
            }
            if change.kind != crate::git::ChangeKind::Ignored {
                if let Some(allowed) = &allowed_set {
                    if !allowed.is_match(&norm) {
                        return Err(format!("changed path outside allowed_globs: {norm}"));
                    }
                }
            }
        }
    }
    Ok(())
}

pub fn normalize_and_check_repo_path(worktree_path: &Path, raw: &str) -> Result<String, String> {
    if raw.is_empty() || raw.starts_with(['/', '\\']) || raw.contains(':') {
        return Err(format!("unsafe path rejected: {raw}"));
    }
    let parts = relative_components(raw, false)
        .map_err(|()| format!("invalid relative path components: {raw}"))?;
    for part in &parts {
        if *part == "." || *part == ".." {
            return Err(format!("path traversal rejected: {raw}"));
        }
    }
    let norm = parts.join("/");
    match has_out_of_tree_reparse_point(worktree_path, &norm) {
        Ok(true) => Err(format!("out-of-tree reparse point rejected: {norm}")),
        Ok(false) => Ok(norm),
        Err(err) => Err(format!("reparse point check failed for {norm}: {err}")),
    }
}

fn build_glob_set(patterns: &[String]) -> Result<GlobSet, String> {
    let mut builder = GlobSetBuilder::new();
    for pat in patterns {
        let parts =
            relative_components(pat, true).map_err(|()| format!("invalid glob pattern: {pat}"))?;
        let glob = GlobBuilder::new(&parts.join("/"))
            .literal_separator(true)
            .case_insensitive(true)
            .build()
            .map_err(|err| format!("invalid glob {pat}: {err}"))?;
        builder.add(glob);
    }
    builder
        .build()
        .map_err(|err| format!("failed to build glob set: {err}"))
}

pub fn evaluate_second_review_trigger(
    policy: SecondReview,
    diff_stats: &DiffSummary,
    changed_paths: &[String],
) -> Option<String> {
    match policy {
        SecondReview::Off => None,
        SecondReview::Always => Some("always".to_owned()),
        SecondReview::KeyOnly => {
            if diff_stats.files >= 3 {
                return Some("files_gte_3".to_owned());
            }
            if diff_stats.net_lines.abs() > 150 {
                return Some("net_lines_gt_150".to_owned());
            }
            matched_high_risk_path(changed_paths)
        }
    }
}

pub(crate) fn evaluate_second_review_trigger_with_api_risk(
    policy: SecondReview,
    diff_stats: &DiffSummary,
    changed_paths: &[String],
    api_risk: crate::git::mergetx_risk::ApiRiskSignal,
) -> Option<String> {
    evaluate_second_review_trigger(policy, diff_stats, changed_paths).or_else(|| {
        (policy == SecondReview::KeyOnly
            && api_risk != crate::git::mergetx_risk::ApiRiskSignal::Clear)
            .then(|| api_risk.as_str().to_owned())
    })
}

pub(crate) fn matched_high_risk_path(changed_paths: &[String]) -> Option<String> {
    const RULES: [(&str, &[&str]); 7] = [
        ("high_risk_security", &["security"]),
        ("high_risk_auth", &["auth", "authn", "authz"]),
        ("high_risk_sandbox", &["sandbox"]),
        ("high_risk_concurrency", &["concurrency", "locks", "lock"]),
        (
            "high_risk_state_machine",
            &["state_machine", "statemachine"],
        ),
        ("high_risk_public_api", &["api", "openapi", "public"]),
        (
            "high_risk_persistence",
            &["db", "storage", "persistence", "migrations", "migration"],
        ),
    ];

    for raw in changed_paths {
        let norm = raw.replace('\\', "/").to_ascii_lowercase();
        let components: Vec<&str> = norm.split('/').filter(|c| !c.is_empty()).collect();
        for (idx, comp) in components.iter().enumerate() {
            let stem = if idx + 1 == components.len() {
                comp.rsplit_once('.').map_or(*comp, |(s, _)| s)
            } else {
                *comp
            };
            let tokens: Vec<&str> = stem.split(['_', '-']).filter(|t| !t.is_empty()).collect();
            for (rule_name, keywords) in RULES {
                if keywords.iter().any(|kw| stem == *kw || tokens.contains(kw)) {
                    return Some(rule_name.to_owned());
                }
            }
        }
    }
    None
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ParsedReviewVerdict {
    pub verdict: String,
    pub candidate_oid: Option<String>,
    pub blockers_clear: bool,
}

pub fn parse_review_verdict(summary: &str) -> Option<ParsedReviewVerdict> {
    let ambiguous = || ParsedReviewVerdict {
        verdict: "inconclusive".into(),
        candidate_oid: None,
        blockers_clear: false,
    };
    if summary.len() > 32 * 1024 {
        return Some(ambiguous());
    }
    let trimmed = summary.trim().trim_start_matches('\u{feff}').trim();
    let lower = trimmed.to_ascii_lowercase();
    let mentions = |key: &str| {
        let field = format!("\"{key}\"");
        let json = lower
            .match_indices(&field)
            .filter(|(i, _)| lower[i + field.len()..].trim_start().starts_with(':'))
            .count();
        let labels = lower
            .lines()
            .filter(|line| {
                line.trim_start()
                    .strip_prefix(key)
                    .is_some_and(|rest| rest.trim_start().starts_with([':', '=']))
            })
            .count();
        json + labels
    };
    // Ambiguous and negative evidence must not be overwritten by a fallback review.
    let blockers = mentions("blockers");
    if mentions("verdict") > 1 || mentions("candidate_oid") > 1 || blockers > 1 {
        return Some(ambiguous());
    }
    let parsed = parse_single_review(trimmed);
    // Some reviewers append a separate finding to a JSON or labelled verdict.
    // A plain-text label never supplies the explicit empty array for auto-merge.
    let finding = lower.lines().any(|line| {
        let Some(value) = line
            .trim_start()
            .strip_prefix("blocker")
            .and_then(|s| s.trim_start().strip_prefix([':', '=']))
        else {
            return false;
        };
        !matches!(
            value.split_whitespace().next(),
            Some("none" | "none." | "[]")
        )
    });
    if parsed
        .as_ref()
        .is_some_and(|r| r.verdict == "pass" && (finding || (blockers > 0 && !r.blockers_clear)))
    {
        return Some(ambiguous());
    }
    if parsed.is_none()
        && (lower.contains("changes_requested")
            || lower.contains("inconclusive")
            || blockers > 0
            || finding)
    {
        return Some(ambiguous());
    }
    parsed
}

fn parse_single_review(trimmed: &str) -> Option<ParsedReviewVerdict> {
    #[derive(Deserialize)]
    struct JsonReview {
        verdict: Option<String>,
        candidate_oid: Option<String>,
        blockers: Option<serde_json::Value>,
    }

    fn normalize_verdict(raw: &str) -> Option<String> {
        let lower = raw.trim().to_ascii_lowercase();
        match lower.as_str() {
            "pass" | "changes_requested" | "inconclusive" => Some(lower),
            _ => None,
        }
    }

    fn into_verdict(parsed: JsonReview) -> Option<ParsedReviewVerdict> {
        let mut verdict = normalize_verdict(parsed.verdict.as_deref()?)?;
        if let Some(blockers) = parsed.blockers.as_ref() {
            if !blockers.as_array()?.is_empty() && verdict == "pass" {
                verdict = "changes_requested".to_owned();
            }
        }
        Some(ParsedReviewVerdict {
            verdict,
            candidate_oid: parsed.candidate_oid,
            blockers_clear: parsed
                .blockers
                .as_ref()
                .and_then(serde_json::Value::as_array)
                .is_some_and(Vec::is_empty),
        })
    }

    // One local formatting repair is permitted. Never fill in a verdict, OID
    // or blockers on the reviewer's behalf and never replay a model for syntax.
    fn parse_object(text: &str) -> Option<ParsedReviewVerdict> {
        let parsed = serde_json::from_str::<JsonReview>(text).ok().or_else(|| {
            let tail = text.strip_suffix('}')?.trim_end().strip_suffix(',')?;
            serde_json::from_str::<JsonReview>(&format!("{tail}}}")).ok()
        })?;
        into_verdict(parsed)
    }
    if let Some(verdict) = parse_object(trimmed) {
        return Some(verdict);
    }
    let objects: Vec<_> = trimmed
        .lines()
        .map(str::trim)
        .filter(|l| l.starts_with('{') && l.ends_with('}'))
        .collect();
    if objects.len() > 1 {
        return Some(ParsedReviewVerdict {
            verdict: "inconclusive".into(),
            candidate_oid: None,
            blockers_clear: false,
        });
    }
    for line in trimmed.lines() {
        let line = line.trim();
        let line = line
            .strip_prefix("```")
            .map(|rest| {
                let rest = rest.trim_start();
                rest.strip_prefix("json").unwrap_or(rest)
            })
            .unwrap_or(line)
            .trim()
            .trim_end_matches("```")
            .trim();
        if line.starts_with('{') && line.ends_with('}') {
            return parse_object(line);
        }
    }

    if let (Some(start), Some(end)) = (trimmed.find('{'), trimmed.rfind('}')) {
        return parse_object(trimmed.get(start..=end)?);
    }

    let mut found_verdict: Option<String> = None;
    let mut found_oid: Option<String> = None;
    for line in trimmed.lines() {
        let l = line.trim();
        let lower = l.to_ascii_lowercase();
        if let Some(rest) = lower
            .strip_prefix("verdict:")
            .or_else(|| lower.strip_prefix("verdict="))
        {
            if found_verdict.is_some() {
                return None;
            }
            found_verdict = Some(normalize_verdict(rest)?);
        } else if let Some(idx) = lower
            .strip_prefix("candidate_oid:")
            .or_else(|| lower.strip_prefix("candidate_oid="))
        {
            let orig_rest = &l[l.len() - idx.len()..];
            let oid = orig_rest.trim();
            if found_oid.is_some() {
                return None;
            }
            if !oid.is_empty() {
                found_oid = Some(oid.to_owned());
            }
        }
    }

    found_verdict.map(|verdict| ParsedReviewVerdict {
        verdict,
        candidate_oid: found_oid,
        blockers_clear: false,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bounded_review_repair_preserves_negative_and_ambiguous_results() {
        let parsed=parse_review_verdict("\u{feff}```json\n{\n\"verdict\":\"pass\",\"candidate_oid\":\"a\",\"blockers\":[],\n}\n```").unwrap();
        assert!(parsed.blockers_clear);
        assert_eq!(parsed.candidate_oid.as_deref(), Some("a"));
        assert_eq!(
            parse_review_verdict(r#"{"verdict":"pass","candidate_oid":"a","blockers":["fix"]}"#)
                .unwrap()
                .verdict,
            "changes_requested"
        );
        assert_eq!(
            parse_review_verdict("{\"verdict\":\"pass\"}\n{\"verdict\":\"changes_requested\"}")
                .unwrap()
                .verdict,
            "inconclusive"
        );
        for text in [
            "Verdict: changes_requested\nVerdict: pass",
            "{\"verdict\":\"pass\",\"candidate_oid\":\"a\"}\nVerdict: changes_requested",
            "{\"verdict\":\"pass\",\"blockers\":\"fix this\"}",
            "{\"verdict\":\"changes_requested\",",
        ] {
            assert_eq!(parse_review_verdict(text).unwrap().verdict, "inconclusive");
        }
    }

    #[test]
    fn pass_cannot_ignore_separately_reported_blockers() {
        for summary in [
            "Verdict: pass\ncandidate_oid: abc\nBlockers: [\"fix this\"]",
            "{\"verdict\":\"pass\",\"candidate_oid\":\"abc\"}\nBlockers: needs work",
            "{\"verdict\":\"pass\",\"candidate_oid\":\"abc\",\"blockers\":[]}\nBLOCKER: test is failing",
            r#"{"verdict":"pass","candidate_oid":"abc","blockers":null}"#,
        ] {
            let parsed = parse_review_verdict(summary).unwrap();
            assert_eq!(parsed.verdict, "inconclusive", "{summary}");
            assert!(!parsed.blockers_clear);
        }
    }

    #[test]
    fn parse_review_verdict_reads_labeled_json_summary() {
        let summary = r#"JSON
{"verdict":"pass","candidate_oid":"5b95495faa97445e241b81953ca78e467cda6041"}

Review Findings (5b95495faa97445e241b81953ca78e467cda6041)
BLOCKER: None. {later prose}
"#;
        let parsed = parse_review_verdict(summary).unwrap();
        assert_eq!(parsed.verdict, "pass");
        assert_eq!(
            parsed.candidate_oid.as_deref(),
            Some("5b95495faa97445e241b81953ca78e467cda6041")
        );
    }

    #[test]
    fn parse_review_verdict_reads_fenced_json() {
        let parsed = parse_review_verdict(
            "```json\n{\"verdict\":\"pass\",\"candidate_oid\":\"abc\",\"blockers\":[]}\n```",
        )
        .unwrap();
        assert_eq!(parsed.verdict, "pass");
        assert_eq!(parsed.candidate_oid.as_deref(), Some("abc"));
        assert!(parsed.blockers_clear);
    }

    #[test]
    fn parse_review_verdict_rejects_conflicting_inline_json() {
        let summary = concat!(
            "{\"verdict\":\"pass\",\"candidate_oid\":\"first\"}\n",
            "later text {\"verdict\":\"changes_requested\",\"candidate_oid\":\"decoy\"}"
        );
        let parsed = parse_review_verdict(summary).unwrap();
        assert_eq!(parsed.verdict, "inconclusive");
        assert_eq!(parsed.candidate_oid, None);
    }

    #[test]
    fn parse_review_verdict_keeps_plain_label_fallback() {
        let parsed = parse_review_verdict("Verdict: pass\ncandidate_oid: plain").unwrap();
        assert_eq!(parsed.verdict, "pass");
        assert_eq!(parsed.candidate_oid.as_deref(), Some("plain"));
    }

    #[test]
    fn parse_review_verdict_returns_none_without_verdict() {
        assert_eq!(
            parse_review_verdict("JSON\n{\"candidate_oid\":\"abc\"}"),
            None
        );
    }

    #[test]
    fn second_review_trigger_respects_api_risk() {
        use crate::git::mergetx_risk::ApiRiskSignal;
        let stats = DiffSummary {
            files: 1,
            added: 1,
            deleted: 0,
            net_lines: 1,
        };
        for signal in [
            ApiRiskSignal::Clear,
            ApiRiskSignal::PublicApiChanged,
            ApiRiskSignal::ApiUnknown,
            ApiRiskSignal::Unavailable,
        ] {
            let expected = (signal != ApiRiskSignal::Clear).then(|| signal.as_str().to_owned());
            let trigger = |policy| {
                evaluate_second_review_trigger_with_api_risk(
                    policy,
                    &stats,
                    &["src/utils.rs".to_owned()],
                    signal,
                )
            };
            assert_eq!(trigger(SecondReview::KeyOnly), expected);
            assert_eq!(trigger(SecondReview::Off), None);
            assert_eq!(trigger(SecondReview::Always), Some("always".to_owned()));
        }
    }

    #[test]
    fn second_review_trigger_respects_file_net_line_and_high_risk_boundaries() {
        let small = DiffSummary {
            files: 2,
            added: 150,
            deleted: 0,
            net_lines: 150,
        };
        assert_eq!(
            evaluate_second_review_trigger(
                SecondReview::KeyOnly,
                &small,
                &["src/utils/format.rs".to_owned()]
            ),
            None
        );

        let three_files = DiffSummary {
            files: 3,
            added: 10,
            deleted: 0,
            net_lines: 10,
        };
        assert_eq!(
            evaluate_second_review_trigger(
                SecondReview::KeyOnly,
                &three_files,
                &["src/a.rs".to_owned()]
            ),
            Some("files_gte_3".to_owned())
        );

        let net_151 = DiffSummary {
            files: 1,
            added: 151,
            deleted: 0,
            net_lines: 151,
        };
        assert_eq!(
            evaluate_second_review_trigger(
                SecondReview::KeyOnly,
                &net_151,
                &["src/a.rs".to_owned()]
            ),
            Some("net_lines_gt_150".to_owned())
        );

        let net_neg_151 = DiffSummary {
            files: 1,
            added: 0,
            deleted: 151,
            net_lines: -151,
        };
        assert_eq!(
            evaluate_second_review_trigger(
                SecondReview::KeyOnly,
                &net_neg_151,
                &["src/a.rs".to_owned()]
            ),
            Some("net_lines_gt_150".to_owned())
        );

        for (path, expected) in [
            ("src/Security/policy.rs", "high_risk_security"),
            ("src/auth/token.rs", "high_risk_auth"),
            ("src/sandbox/job.rs", "high_risk_sandbox"),
            ("src/locks/mutex.rs", "high_risk_concurrency"),
            ("src/state_machine.rs", "high_risk_state_machine"),
            ("docs/OpenAPI/spec.yaml", "high_risk_public_api"),
            ("src/db/store.rs", "high_risk_persistence"),
        ] {
            assert_eq!(
                evaluate_second_review_trigger(SecondReview::KeyOnly, &small, &[path.to_owned()]),
                Some(expected.to_owned()),
                "path {path} did not match {expected}"
            );
        }

        assert_eq!(
            evaluate_second_review_trigger(SecondReview::Always, &small, &["src/a.rs".to_owned()]),
            Some("always".to_owned())
        );
        assert_eq!(
            evaluate_second_review_trigger(
                SecondReview::Off,
                &net_151,
                &["src/auth/mod.rs".to_owned()]
            ),
            None
        );
    }
}

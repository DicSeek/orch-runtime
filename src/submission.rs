use std::{collections::BTreeMap, sync::Mutex};

use uuid::Uuid;

use crate::{
    config::{Config, RepoConfig},
    domain::{GraphSpec, TaskBrief, ValidationError},
    git::{self, ZERO_OID},
    store::{EnqueueOutcome, GraphEnqueueOutcome, Store, StoreError},
};

pub(crate) const SUBMIT_TASK: &str = "submit_task";
pub(crate) const SUBMIT_GRAPH: &str = "submit_graph";
pub(crate) const ADHOC_DIFF_CHECK: &str = "git_diff_check";
pub(crate) const ADHOC_CARGO_CHECK: &str = "cargo_test";

pub(crate) fn canonical_request_id(id: &str) -> String {
    Uuid::parse_str(id).map_or_else(|_| id.to_owned(), |uuid| uuid.to_string())
}

pub(crate) fn normalize_request_id(
    id: &str,
    embedded: Option<&str>,
) -> Result<String, ValidationError> {
    if id.trim().is_empty() || id.contains('\0') {
        return Err(ValidationError::new("request_id", "invalid or empty ID"));
    }
    let id = canonical_request_id(id);
    if embedded.is_some_and(|embedded| canonical_request_id(embedded) != id) {
        return Err(ValidationError::new(
            "request_id",
            "embedded request_id must match the outer request_id",
        ));
    }
    Ok(id)
}

pub(crate) async fn registered_repo_identities(config: &Config) -> BTreeMap<String, String> {
    let mut identities = BTreeMap::new();
    for (id, repo) in &config.repos {
        if let Ok(git_repo) = git::identify_repo(&repo.root).await {
            identities.insert(id.clone(), git_repo.identity);
        }
    }
    identities
}

pub(crate) async fn enqueue_task(
    store: &Mutex<Store>,
    config: &Config,
    request_id: &str,
    brief: &TaskBrief,
) -> Result<EnqueueOutcome, StoreError> {
    let request_id = normalize_request_id(request_id, brief.request_id.as_deref())?;
    let mut brief = brief.clone();
    brief.request_id = None;
    let defaults = config.runtime.task_defaults();
    let policy = config.runtime.path_conflict_policy;
    brief.validate_with_defaults(defaults)?;
    let Some(path) = brief.repo_path.as_deref() else {
        return store
            .lock()
            .expect("store lock")
            .enqueue_task_idempotent_with_policy(
                SUBMIT_TASK,
                &request_id,
                &brief,
                ZERO_OID,
                defaults,
                policy,
            );
    };

    // The submitted path is part of the payload. A replay does not depend on
    // the checkout still existing or HEAD staying at the same commit.
    if let Some(outcome) = store.lock().expect("store lock").replay_task_enqueue(
        SUBMIT_TASK,
        &request_id,
        &brief,
        ZERO_OID,
    )? {
        return Ok(outcome);
    }
    let git_repo = git::inspect_repo(path)
        .await
        .map_err(|e| StoreError::InvalidRepository(e.to_string()))?;
    let unbound = store
        .lock()
        .expect("store lock")
        .registered_repos_without_identity()?;
    for (id, root) in unbound {
        if let Ok(registered) = git::identify_repo(&root).await {
            store
                .lock()
                .expect("store lock")
                .set_repo_identity(&id, &registered.identity)?;
        }
    }
    let mut checks = BTreeMap::from([(
        ADHOC_DIFF_CHECK.to_owned(),
        ["git", "diff", "--check"].map(str::to_owned).to_vec(),
    )]);
    if git_repo.root.join("Cargo.toml").is_file() {
        checks.insert(
            ADHOC_CARGO_CHECK.to_owned(),
            ["cargo", "test"].map(str::to_owned).to_vec(),
        );
    }
    let repo = RepoConfig {
        target_ref: git_repo.adhoc_target(),
        primary_ref: "refs/heads/main".to_owned(),
        root: git_repo.root,
        policy_version: 1,
        forbidden_paths: Vec::new(),
        cargo_target_dir: None,
        checks,
    };
    let mut store = store.lock().expect("store lock");
    let id = store.resolve_path_repo(
        &git_repo.identity,
        &format!("adhoc-{}", git_repo.identity),
        &repo,
    )?;
    store.enqueue_task_with_repo(
        SUBMIT_TASK,
        &request_id,
        &brief,
        ZERO_OID,
        &id,
        defaults,
        policy,
    )
}

pub(crate) fn enqueue_graph(
    store: &Mutex<Store>,
    config: &Config,
    request_id: &str,
    graph: &GraphSpec,
) -> Result<GraphEnqueueOutcome, StoreError> {
    let request_id = normalize_request_id(request_id, graph.request_id.as_deref())?;
    let mut graph = graph.clone();
    graph.request_id = None;
    store
        .lock()
        .expect("store lock")
        .enqueue_graph_idempotent_with_policy(
            SUBMIT_GRAPH,
            &request_id,
            &graph,
            ZERO_OID,
            config.runtime.task_defaults(),
            config.runtime.path_conflict_policy,
        )
}

use std::{
    collections::{BTreeSet, HashMap},
    sync::Mutex,
};

use thiserror::Error;

use crate::{
    domain::{
        failure_taxonomy::sanitize_reason_summary, Acceptance, Access, CleanupState,
        ExecutionState, FinalizeState, GraphNodeSummary, GraphReceipt, MergeReceipt, Receipt,
        ReceiptError, ReviewSummary, RECEIPT_MAX_BYTES, SCHEMA_VERSION,
    },
    executors::truncate_utf8,
    git,
    store::{
        issue_decision_token, issue_graph_decision_token, AutoMergeState, DecisionBinding,
        GraphDecisionBinding, GraphEdgeRecord, GraphResultHead, Store, StoreError, TaskRecord,
        GRAPH_AUTO_MERGE_BLOCK,
    },
};

#[derive(Debug, Error)]
pub(crate) enum CollectError {
    #[error("task or graph not found")]
    NotFound,
    #[error("node_id not found in graph")]
    NodeNotFound,
    #[error("execution or automatic finalization is still in progress")]
    NotReady,
    #[error("could not read the current target for a merge decision: {0}")]
    TargetRef(#[source] git::GitError),
    #[error(transparent)]
    Store(#[from] StoreError),
    #[error(transparent)]
    Receipt(#[from] ReceiptError),
}

pub(crate) struct CollectedReceipt {
    pub execution_state: ExecutionState,
    pub json: String,
}

pub(crate) fn auto_merge_pending(store: &Store, task: &TaskRecord) -> Result<bool, StoreError> {
    Ok(task.execution_state == ExecutionState::Ready
        && matches!(store.task_auto_merge(task)?, Some(AutoMergeState::Pending)))
}

pub(crate) async fn collect(
    store: &Mutex<Store>,
    id: &str,
    node_id: Option<&str>,
    manage_git: bool,
) -> Result<CollectedReceipt, CollectError> {
    let task = store.lock().expect("store lock").get_task_record(id);
    match task {
        Ok(task) => return collect_task(store, task, manage_git).await,
        Err(StoreError::NotFound { .. }) => {}
        Err(err) => return Err(err.into()),
    }
    let (graph, tasks) = {
        let store = store.lock().expect("store lock");
        let graph = match store.get_graph_record(id) {
            Ok(graph) => graph,
            Err(StoreError::NotFound { .. }) => return Err(CollectError::NotFound),
            Err(err) => return Err(err.into()),
        };
        let tasks = store.list_graph_tasks(&graph.id)?;
        (graph, tasks)
    };
    if graph.finalize_state == FinalizeState::Merging {
        return Err(CollectError::NotReady);
    }
    if let Some(node_id) = node_id {
        let task = tasks
            .into_iter()
            .find(|t| t.node_id.as_deref() == Some(node_id))
            .ok_or(CollectError::NodeNotFound)?;
        return collect_task(store, task, manage_git).await;
    }
    if !graph.execution_state.is_terminal() {
        return Err(CollectError::NotReady);
    }
    let (edges, repo) = {
        let store = store.lock().expect("store lock");
        (
            store.list_graph_edges(&graph.id)?,
            store.resolve_repo_config(&graph.repo_id)?,
        )
    };

    let target = if manage_git || repo.root.join(".git").exists() {
        git::resolve_oid(&repo.root, &repo.target_ref).await.ok()
    } else {
        None
    };
    let binding = GraphDecisionBinding {
        graph_id: graph.id.clone(),
        revision: graph.revision,
        result_heads: topo_sort_result_heads(&tasks, &edges, &graph.result_node_ids),
        target_ref: repo.target_ref,
        old_target_oid: target.unwrap_or_else(|| {
            tasks
                .first()
                .map_or_else(|| git::ZERO_OID.to_owned(), |task| task.base_oid.clone())
        }),
    };
    let token = issue_graph_decision_token(&binding);
    let mut store = store.lock().expect("store lock");
    let graph = store.get_graph_record(&graph.id)?;
    if graph.finalize_state == FinalizeState::Merging || graph.revision != binding.revision {
        return Err(CollectError::NotReady);
    }
    store.save_graph_decision_token(&graph.id, &token, &binding)?;
    let nodes = tasks
        .into_iter()
        .map(|t| {
            let artifacts = store.list_task_artifacts(&t.id).unwrap_or_default();
            GraphNodeSummary {
                node_id: t.node_id.unwrap_or_else(|| t.id.clone()),
                task_id: t.id,
                execution_state: t.execution_state,
                finalize_state: t.finalize_state,
                reason_code: t.reason_code,
                base_oid: Some(t.base_oid),
                candidate_oid: t.candidate_oid,
                artifacts,
            }
        })
        .collect();
    let mut merge = MergeReceipt::default();
    if store.graph_auto_merge_requested(&graph.id)? {
        merge.auto_merged = Some(false);
        merge.auto_merge_block_reason = Some(GRAPH_AUTO_MERGE_BLOCK.to_owned());
    }
    if matches!(
        graph.finalize_state,
        FinalizeState::Merged | FinalizeState::Discarded
    ) {
        if let Some((oid, cleanup)) =
            store.finalization_receipt_fields("graph", &graph.id, graph.finalize_state)?
        {
            merge.cleanup_state = Some(cleanup);
            merge.commit_sha = oid;
        }
    }
    let mut receipt = GraphReceipt {
        schema_version: SCHEMA_VERSION,
        graph_id: graph.id,
        execution_state: graph.execution_state,
        finalize_state: graph.finalize_state,
        reason_code: graph.reason_code,
        event_seq: graph.last_event_seq,
        nodes,
        result_node_ids: graph.result_node_ids,
        decision_token: Some(token),
        merge,
        truncated: false,
    };
    // Leave room for the JSONL delimiter used by the CLI.
    let budget = RECEIPT_MAX_BYTES - 1;
    let json = match receipt.to_bounded_json(budget) {
        Err(ReceiptError::RequiredFieldsTooLarge { .. }) => {
            receipt.reason_code = truncate_utf8(&receipt.reason_code, 200);
            receipt.truncated = true;
            receipt.to_bounded_json(budget)?
        }
        other => other?,
    };
    Ok(CollectedReceipt {
        execution_state: receipt.execution_state,
        json,
    })
}

async fn collect_task(
    store: &Mutex<Store>,
    task: TaskRecord,
    manage_git: bool,
) -> Result<CollectedReceipt, CollectError> {
    let (task, repo) = {
        let store = store.lock().expect("store lock");
        let task = store.get_task_record(&task.id)?;
        if !task.execution_state.is_terminal()
            || task.finalize_state == FinalizeState::Merging
            || auto_merge_pending(&store, &task)?
            || (manage_git
                && task.cleanup_state == CleanupState::None
                && store.needs_adhoc_read_cleanup(&task)?)
        {
            return Err(CollectError::NotReady);
        }
        let repo = store.resolve_repo_config(&task.repo_id)?;
        (task, repo)
    };
    let target_oid = if manage_git
        && task.brief.access == Access::Write
        && task.execution_state == ExecutionState::Ready
        && task.finalize_state == FinalizeState::Pending
    {
        git::resolve_oid(&repo.root, &repo.target_ref)
            .await
            .map_err(CollectError::TargetRef)?
    } else {
        task.base_oid.clone()
    };
    let binding = DecisionBinding {
        task_id: task.id.clone(),
        revision: task.revision,
        candidate_oid: task
            .candidate_oid
            .clone()
            .unwrap_or_else(|| task.base_oid.clone()),
        target_ref: repo.target_ref,
        target_oid,
    };
    let mut store = store.lock().expect("store lock");
    let current = store.get_task_record(&task.id)?;
    if current.revision != task.revision || current.finalize_state != task.finalize_state {
        return Err(CollectError::NotReady);
    }
    let task = current;
    let token = issue_decision_token(&binding);
    store.save_decision_token(&task.id, &token, &binding)?;

    let (acceptance, diff) = store
        .get_task_acceptance(&task.id)
        .unwrap_or((Acceptance::NotRun, None));
    let mut merge = MergeReceipt {
        baseline_status: store.get_baseline_status(&task.id)?,
        cleanup_state: Some(task.cleanup_state),
        ..MergeReceipt::default()
    };
    match store.task_auto_merge(&task)? {
        Some(AutoMergeState::Merged) => merge.auto_merged = Some(true),
        Some(AutoMergeState::Blocked(reason)) => {
            merge.auto_merged = Some(false);
            merge.auto_merge_block_reason = Some(truncate_utf8(&reason, 150));
        }
        Some(AutoMergeState::Pending) => return Err(CollectError::NotReady),
        None => {}
    }
    if task.finalize_state == FinalizeState::Merged {
        if let Some((Some(oid), _)) =
            store.finalization_receipt_fields("task", &task.id, FinalizeState::Merged)?
        {
            merge.commit_sha = Some(oid);
            merge.diff_stat = diff.clone();
        }
    }

    let worker = store.latest_attempt_worker(&task.id)?;
    let review = store.get_latest_review_run(&task.id)?;
    let meta = store.get_second_review_meta(&task.id).ok().flatten();
    let second_review = if let Some(run) = review {
        Some(ReviewSummary {
            assurance: Some(
                crate::domain::review_assurance(
                    worker.map(|w| w.as_str()),
                    Some(run.reviewer.as_str()),
                    Some(&run.verdict),
                    run.review_channel.as_deref(),
                )
                .into(),
            ),
            status: run.verdict,
            worker: Some(run.reviewer),
            trigger: meta.as_ref().map(|m| m.trigger.clone()),
            candidate_oid: Some(run.candidate_oid),
            review_channel: run
                .review_channel
                .or_else(|| meta.and_then(|m| m.review_channel)),
        })
    } else if task.brief.access == Access::Write && task.execution_state == ExecutionState::Ready {
        Some(ReviewSummary {
            assurance: Some("unreviewed".into()),
            status: "not_required".to_owned(),
            worker: None,
            trigger: None,
            candidate_oid: task.candidate_oid.clone(),
            review_channel: None,
        })
    } else {
        meta.map(|meta| ReviewSummary {
            assurance: Some("unreviewed".into()),
            status: "inconclusive".to_owned(),
            worker: Some(meta.reviewer),
            trigger: Some(meta.trigger),
            candidate_oid: task.candidate_oid,
            review_channel: meta.review_channel,
        })
    };
    let api_signal = if task.brief.access == Access::Write {
        store.get_api_signal(&task.id)?
    } else {
        None
    };
    let reason_summary = store
        .get_task_reason_summary(&task.id)?
        .map(|summary| sanitize_reason_summary(&summary));
    let checks = store.list_check_runs(&task.id)?;
    let grade = (task.brief.access == Access::Write
        && store
            .get_runtime_kv(&format!("validation_floor:{}", task.id))?
            .is_some())
    .then(|| crate::acceptance::evidence::grade(&checks))
    .flatten();
    let recommended_action = crate::domain::failure_taxonomy::recommended_action(
        reason_summary.as_deref().unwrap_or(&task.reason_code),
    )
    .or_else(|| {
        (task.execution_state == ExecutionState::Ready
            && task.finalize_state == FinalizeState::Pending
            && matches!(grade, Some("B" | "C")))
        .then_some("verify_functional_behavior_before_manual_merge")
    })
    .map(str::to_owned);
    let mut receipt = Receipt {
        schema_version: SCHEMA_VERSION,
        id: task.id.clone(),
        execution_state: task.execution_state,
        finalize_state: task.finalize_state,
        reason_code: task.reason_code,
        reason_summary,
        recommended_action,
        event_seq: task.last_event_seq,
        acceptance,
        acceptance_grade: grade.map(str::to_owned),
        decision_token: Some(token),
        merge,
        worker,
        effort_source: store.latest_attempt_effort_source(&task.id)?,
        quality_repairs: Some(task.quality_repairs),
        checks,
        diff,
        second_review,
        api_signal,
        artifacts: store.list_task_artifacts(&task.id).unwrap_or_default(),
        truncated: false,
    };
    let budget = RECEIPT_MAX_BYTES - 1;
    let json = match receipt.to_bounded_json(budget) {
        Err(ReceiptError::RequiredFieldsTooLarge { .. }) => {
            receipt.reason_code = truncate_utf8(&receipt.reason_code, 200);
            receipt.truncated = true;
            receipt.to_bounded_json(budget)?
        }
        other => other?,
    };
    Ok(CollectedReceipt {
        execution_state: receipt.execution_state,
        json,
    })
}

fn topo_sort_result_heads(
    tasks: &[TaskRecord],
    edges: &[GraphEdgeRecord],
    result_node_ids: &[String],
) -> Vec<GraphResultHead> {
    let task_map: HashMap<&str, &TaskRecord> = tasks.iter().map(|t| (t.id.as_str(), t)).collect();
    let mut in_deg: HashMap<&str, usize> = tasks.iter().map(|t| (t.id.as_str(), 0)).collect();
    let mut adj: HashMap<&str, Vec<&str>> =
        tasks.iter().map(|t| (t.id.as_str(), Vec::new())).collect();
    let mut seen_edges = BTreeSet::new();
    for edge in edges {
        if seen_edges.insert((edge.from_task_id.as_str(), edge.to_task_id.as_str())) {
            if let (Some(neighbors), Some(deg)) = (
                adj.get_mut(edge.from_task_id.as_str()),
                in_deg.get_mut(edge.to_task_id.as_str()),
            ) {
                neighbors.push(edge.to_task_id.as_str());
                *deg += 1;
            }
        }
    }
    let mut ready: BTreeSet<(String, String)> = BTreeSet::new();
    for (&tid, &deg) in &in_deg {
        if deg == 0 {
            ready.insert((
                task_map[tid].node_id.clone().unwrap_or_default(),
                tid.to_owned(),
            ));
        }
    }
    let result_set: BTreeSet<&str> = result_node_ids.iter().map(String::as_str).collect();
    let mut heads = Vec::new();
    while let Some((nid, tid)) = ready.pop_first() {
        if result_set.contains(nid.as_str()) {
            let t = task_map[tid.as_str()];
            heads.push(GraphResultHead {
                node_id: nid,
                task_id: t.id.clone(),
                candidate_oid: t
                    .candidate_oid
                    .clone()
                    .unwrap_or_else(|| t.base_oid.clone()),
            });
        }
        if let Some(neighbors) = adj.get(tid.as_str()) {
            for &next_tid in neighbors {
                let deg = in_deg.get_mut(next_tid).expect("next_tid in in_deg");
                *deg -= 1;
                if *deg == 0 {
                    ready.insert((
                        task_map[next_tid].node_id.clone().unwrap_or_default(),
                        next_tid.to_owned(),
                    ));
                }
            }
        }
    }
    heads
}

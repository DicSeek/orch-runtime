use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    path::Path,
    sync::Arc,
};

use chrono::{DateTime, Utc};
use serde::Deserialize;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

use crate::{
    domain::{
        Access, CleanupAction, ExecutionState, FinalizeAction, FinalizeState, GraphNodeSummary,
        GraphReceipt, GraphSpec, Receipt, ReceiptError, ReviewSummary, TaskBrief, Worker,
        RECEIPT_MAX_BYTES, SCHEMA_VERSION,
    },
    scheduler::Scheduler,
    store::{
        issue_decision_token, issue_graph_decision_token, verify_decision_token,
        verify_graph_decision_token, BreakerKey, DecisionBinding, GraphDecisionBinding,
        GraphEdgeRecord, GraphResultHead, NewFinalizationRecord, Store, StoreError, TaskRecord,
    },
};

pub struct McpServer {
    scheduler: Arc<Scheduler>,
}

impl McpServer {
    pub fn new(scheduler: Arc<Scheduler>) -> Self {
        Self { scheduler }
    }

    pub fn scheduler(&self) -> &Arc<Scheduler> {
        &self.scheduler
    }

    pub async fn serve_stdio(&self) -> Result<(), std::io::Error> {
        let stdin = tokio::io::stdin();
        let mut stdout = tokio::io::stdout();
        let mut lines = BufReader::new(stdin).lines();

        while let Some(line) = lines.next_line().await? {
            let trimmed = line.trim();
            if trimmed.is_empty() {
                continue;
            }
            let response = match serde_json::from_str::<Value>(trimmed) {
                Ok(req) => self.handle_request(&req).await,
                Err(err) => Some(jsonrpc_error(
                    Value::Null,
                    -32700,
                    &format!("parse error: {err}"),
                )),
            };
            if let Some(resp) = response {
                let mut serialized = serde_json::to_string(&resp)
                    .unwrap_or_else(|_| r#"{"jsonrpc":"2.0","id":null,"error":{"code":-32603,"message":"serialization error"}}"#.to_owned());
                serialized.push('\n');
                stdout.write_all(serialized.as_bytes()).await?;
                stdout.flush().await?;
            }
        }
        Ok(())
    }

    pub async fn handle_request(&self, req: &Value) -> Option<Value> {
        let id = req.get("id").cloned();
        let method = match req.get("method").and_then(Value::as_str) {
            Some(m) => m,
            None => {
                return id.map(|req_id| jsonrpc_error(req_id, -32600, "missing method"));
            }
        };

        let req_id = id?;
        let params = req.get("params").cloned().unwrap_or_else(|| json!({}));

        let result = match method {
            "initialize" => Ok(json!({
                "protocolVersion": "2024-11-05",
                "capabilities": {
                    "tools": {}
                },
                "serverInfo": {
                    "name": "orch-runtime",
                    "version": env!("CARGO_PKG_VERSION")
                }
            })),
            "ping" => Ok(json!({})),
            "tools/list" => Ok(json!({
                "tools": tool_definitions()
            })),
            "tools/call" => self.handle_tool_call(params).await,
            _ => Err((-32601, format!("method not found: {method}"))),
        };

        Some(match result {
            Ok(val) => json!({
                "jsonrpc": "2.0",
                "id": req_id,
                "result": val
            }),
            Err((code, msg)) => jsonrpc_error(req_id, code, &msg),
        })
    }

    async fn handle_tool_call(&self, params: Value) -> Result<Value, (i32, String)> {
        let name = params
            .get("name")
            .and_then(Value::as_str)
            .ok_or_else(|| (-32602, "missing tool name".to_owned()))?;
        let args = params
            .get("arguments")
            .cloned()
            .unwrap_or_else(|| json!({}));

        let outcome = match name {
            "dispatch" => self.tool_dispatch(args),
            "dispatch_graph" => self.tool_dispatch_graph(args),
            "task_status" => self.tool_task_status(args),
            "task_collect" => self.tool_task_collect(args).await,
            "task_cancel" => self.tool_task_cancel(args),
            "task_finalize" => self.tool_task_finalize(args).await,
            "channel_health" => self.tool_channel_health(args).await,
            "ledger_report" => self.tool_ledger_report(args),
            _ => return Err((-32602, format!("unknown tool: {name}"))),
        };

        Ok(outcome)
    }

    fn tool_dispatch(&self, args: Value) -> Value {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Args {
            request_id: String,
            brief: TaskBrief,
        }

        let parsed: Args = match serde_json::from_value(args) {
            Ok(v) => v,
            Err(err) => return tool_err("invalid_arguments", &err.to_string()),
        };

        if parsed.request_id.trim().is_empty() || parsed.request_id.contains('\0') {
            return tool_err("validation_error", "request_id must be non-empty");
        }

        let defaults = self.scheduler.config().runtime.task_defaults();
        if let Err(err) = parsed.brief.validate_with_defaults(defaults) {
            return tool_err("validation_error", &err.to_string());
        }

        let base_oid = "0000000000000000000000000000000000000000";
        let policy = self.scheduler.config().runtime.path_conflict_policy;
        let outcome = {
            let mut store = self.scheduler.store().lock().expect("store lock");
            store.enqueue_task_idempotent_with_policy(
                "dispatch",
                &parsed.request_id,
                &parsed.brief,
                base_oid,
                defaults,
                policy,
            )
        };

        match outcome {
            Ok(enqueued) => {
                if !enqueued.replayed {
                    self.scheduler.wake();
                }
                tool_ok_json(json!({
                    "task_id": enqueued.receipt.id,
                    "execution_state": enqueued.receipt.execution_state,
                    "event_seq": enqueued.receipt.event_seq,
                    "deduplicated": enqueued.replayed
                }))
            }
            Err(StoreError::IdempotencyConflict { .. }) => tool_err(
                "idempotency_conflict",
                "request_id already used with different payload",
            ),
            Err(StoreError::UnknownRepo(repo)) => {
                tool_err("unknown_repo", &format!("unknown repository: {repo}"))
            }
            Err(StoreError::PathConflict {
                conflicting_id,
                overlap_rule,
            }) => tool_err_with_details(
                "path_conflict",
                &format!("path conflict with {conflicting_id} on {overlap_rule}"),
                json!({
                    "conflicting_task_id": conflicting_id,
                    "overlap_rule": overlap_rule,
                }),
            ),
            Err(err) => tool_err("store_error", &err.to_string()),
        }
    }

    fn tool_dispatch_graph(&self, args: Value) -> Value {
        let parsed: GraphSpec = match serde_json::from_value(args) {
            Ok(v) => v,
            Err(err) => return tool_err("invalid_arguments", &err.to_string()),
        };

        let Some(request_id) = parsed.request_id.clone() else {
            return tool_err("validation_error", "request_id is required");
        };
        if request_id.trim().is_empty() || request_id.contains('\0') {
            return tool_err("validation_error", "request_id must be non-empty");
        }

        let defaults = self.scheduler.config().runtime.task_defaults();
        if let Err(err) = parsed.validate_with_defaults(defaults) {
            return tool_err("validation_error", &err.to_string());
        }

        let base_oid = "0000000000000000000000000000000000000000";
        let policy = self.scheduler.config().runtime.path_conflict_policy;
        let outcome = {
            let mut store = self.scheduler.store().lock().expect("store lock");
            store.enqueue_graph_idempotent_with_policy(
                "dispatch_graph",
                &request_id,
                &parsed,
                base_oid,
                defaults,
                policy,
            )
        };

        match outcome {
            Ok(enqueued) => {
                if !enqueued.deduplicated {
                    self.scheduler.wake();
                }
                tool_ok_json(json!({
                    "graph_id": enqueued.graph_id,
                    "execution_state": enqueued.execution_state,
                    "node_task_ids": enqueued.node_task_ids,
                    "event_seq": enqueued.event_seq,
                    "deduplicated": enqueued.deduplicated
                }))
            }
            Err(StoreError::IdempotencyConflict { .. }) => tool_err(
                "idempotency_conflict",
                "request_id already used with different payload",
            ),
            Err(StoreError::UnknownRepo(repo)) => {
                tool_err("unknown_repo", &format!("unknown repository: {repo}"))
            }
            Err(StoreError::PathConflict {
                conflicting_id,
                overlap_rule,
            }) => tool_err_with_details(
                "path_conflict",
                &format!("path conflict involving {conflicting_id} on {overlap_rule}"),
                json!({
                    "conflicting_id": conflicting_id,
                    "overlap_rule": overlap_rule,
                }),
            ),
            Err(StoreError::Validation(err)) => tool_err("validation_error", &err.to_string()),
            Err(err) => tool_err("store_error", &err.to_string()),
        }
    }

    fn tool_task_status(&self, args: Value) -> Value {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Args {
            id: String,
            #[serde(default)]
            #[allow(dead_code)]
            cursor: Option<u64>,
        }

        let parsed: Args = match serde_json::from_value(args) {
            Ok(v) => v,
            Err(err) => return tool_err("invalid_arguments", &err.to_string()),
        };

        let store = self.scheduler.store().lock().expect("store lock");
        match store.get_task_record(&parsed.id) {
            Ok(task) => {
                let elapsed_ms = (Utc::now() - task.created_at).num_milliseconds().max(0) as u64;
                tool_ok_json(json!({
                    "id": task.id,
                    "execution_state": task.execution_state,
                    "finalize_state": task.finalize_state,
                    "reason_code": task.reason_code,
                    "event_seq": task.last_event_seq,
                    "quality_repairs": task.quality_repairs,
                    "elapsed_ms": elapsed_ms
                }))
            }
            Err(StoreError::NotFound { .. }) => match store.get_graph_record(&parsed.id) {
                Ok(graph) => {
                    let elapsed_ms =
                        (Utc::now() - graph.created_at).num_milliseconds().max(0) as u64;
                    let nodes: Vec<Value> = store
                        .list_graph_tasks(&graph.id)
                        .unwrap_or_default()
                        .into_iter()
                        .map(|t| {
                            json!({
                                "node_id": t.node_id,
                                "task_id": t.id,
                                "execution_state": t.execution_state,
                                "finalize_state": t.finalize_state,
                                "reason_code": t.reason_code,
                            })
                        })
                        .collect();
                    tool_ok_json(json!({
                        "id": graph.id,
                        "graph_id": graph.id,
                        "execution_state": graph.execution_state,
                        "finalize_state": graph.finalize_state,
                        "reason_code": graph.reason_code,
                        "event_seq": graph.last_event_seq,
                        "elapsed_ms": elapsed_ms,
                        "nodes": nodes
                    }))
                }
                Err(StoreError::NotFound { .. }) => {
                    tool_err("not_found", "task or graph not found")
                }
                Err(err) => tool_err("store_error", &err.to_string()),
            },
            Err(err) => tool_err("store_error", &err.to_string()),
        }
    }

    async fn tool_task_collect(&self, args: Value) -> Value {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Args {
            id: String,
            #[serde(default)]
            node_id: Option<String>,
        }

        let parsed: Args = match serde_json::from_value(args) {
            Ok(v) => v,
            Err(err) => return tool_err("invalid_arguments", &err.to_string()),
        };

        let (graph, tasks, edges, repo) = {
            let mut store = self.scheduler.store().lock().expect("store lock");
            match store.get_task_record(&parsed.id) {
                Ok(task) => return Self::collect_single_task(&mut store, task),
                Err(StoreError::NotFound { .. }) => {}
                Err(err) => return tool_err("store_error", &err.to_string()),
            }

            let graph = match store.get_graph_record(&parsed.id) {
                Ok(g) => g,
                Err(StoreError::NotFound { .. }) => {
                    return tool_err("not_found", "task or graph not found")
                }
                Err(err) => return tool_err("store_error", &err.to_string()),
            };

            let tasks = match store.list_graph_tasks(&graph.id) {
                Ok(t) => t,
                Err(err) => return tool_err("store_error", &err.to_string()),
            };

            if let Some(target_node_id) = &parsed.node_id {
                let Some(node_task) = tasks
                    .into_iter()
                    .find(|t| t.node_id.as_deref() == Some(target_node_id.as_str()))
                else {
                    return tool_err("not_found", "node_id not found in graph");
                };
                return Self::collect_single_task(&mut store, node_task);
            }

            if !graph.execution_state.is_terminal() {
                return tool_err(
                    "not_ready",
                    "graph has not reached a terminal execution state",
                );
            }

            let edges = match store.list_graph_edges(&graph.id) {
                Ok(e) => e,
                Err(err) => return tool_err("store_error", &err.to_string()),
            };

            let repo = match store.get_repo(&graph.repo_id) {
                Ok(r) => r,
                Err(err) => return tool_err("store_error", &err.to_string()),
            };
            (graph, tasks, edges, repo)
        };

        let resolved_target_oid = if self.scheduler.manage_git_worktrees()
            || Path::new(&repo.root).join(".git").exists()
        {
            crate::git::resolve_oid(Path::new(&repo.root), &repo.target_ref)
                .await
                .ok()
        } else {
            None
        };
        let old_target_oid = resolved_target_oid.unwrap_or_else(|| {
            tasks
                .first()
                .map(|t| t.base_oid.clone())
                .unwrap_or_else(|| "0000000000000000000000000000000000000000".to_owned())
        });

        let result_heads = topo_sort_result_heads(&tasks, &edges, &graph.result_node_ids);
        let binding = GraphDecisionBinding {
            graph_id: graph.id.clone(),
            revision: graph.revision,
            result_heads,
            target_ref: repo.target_ref,
            old_target_oid,
        };
        let token = issue_graph_decision_token(&binding);

        let nodes = {
            let mut store = self.scheduler.store().lock().expect("store lock");
            if let Err(err) = store.save_graph_decision_token(&graph.id, &token, &binding) {
                return tool_err("store_error", &err.to_string());
            }
            let mut nodes = Vec::with_capacity(tasks.len());
            for t in tasks {
                let artifacts = store.list_task_artifacts(&t.id).unwrap_or_default();
                nodes.push(GraphNodeSummary {
                    node_id: t.node_id.unwrap_or_else(|| t.id.clone()),
                    task_id: t.id,
                    execution_state: t.execution_state,
                    finalize_state: t.finalize_state,
                    reason_code: t.reason_code,
                    base_oid: Some(t.base_oid),
                    candidate_oid: t.candidate_oid,
                    artifacts,
                });
            }
            nodes
        };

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
            truncated: false,
        };

        let json_str = match receipt.to_bounded_json(RECEIPT_MAX_BYTES) {
            Ok(s) => s,
            Err(ReceiptError::RequiredFieldsTooLarge { .. }) => {
                receipt.reason_code = truncate_utf8(&receipt.reason_code, 200);
                receipt.truncated = true;
                match receipt.to_bounded_json(RECEIPT_MAX_BYTES) {
                    Ok(s) => s,
                    Err(err) => return tool_err("receipt_error", &err.to_string()),
                }
            }
            Err(err) => return tool_err("receipt_error", &err.to_string()),
        };

        tool_ok_text(json_str)
    }

    fn collect_single_task(store: &mut Store, task: TaskRecord) -> Value {
        if !task.execution_state.is_terminal() {
            return tool_err(
                "not_ready",
                "task has not reached a terminal execution state",
            );
        }

        let repo = match store.get_repo(&task.repo_id) {
            Ok(r) => r,
            Err(err) => return tool_err("store_error", &err.to_string()),
        };

        let decision_token = if task.execution_state == ExecutionState::Ready {
            let cand_oid = task
                .candidate_oid
                .clone()
                .unwrap_or_else(|| task.base_oid.clone());
            let binding = DecisionBinding {
                task_id: task.id.clone(),
                revision: task.revision,
                candidate_oid: cand_oid,
                target_ref: repo.target_ref.clone(),
                target_oid: task.base_oid.clone(),
            };
            let token = issue_decision_token(&binding);
            if let Err(err) = store.save_decision_token(&task.id, &token, &binding) {
                return tool_err("store_error", &err.to_string());
            }
            Some(token)
        } else {
            // Also issue a decision token bound to the terminal task so discard can be verified
            let cand_oid = task
                .candidate_oid
                .clone()
                .unwrap_or_else(|| task.base_oid.clone());
            let binding = DecisionBinding {
                task_id: task.id.clone(),
                revision: task.revision,
                candidate_oid: cand_oid,
                target_ref: repo.target_ref.clone(),
                target_oid: task.base_oid.clone(),
            };
            let token = issue_decision_token(&binding);
            if let Err(err) = store.save_decision_token(&task.id, &token, &binding) {
                return tool_err("store_error", &err.to_string());
            }
            Some(token)
        };

        let worker = store.latest_attempt_worker(&task.id).ok().flatten();
        let checks = store.list_check_runs(&task.id).unwrap_or_default();
        let artifacts = store.list_task_artifacts(&task.id).unwrap_or_default();
        let (acceptance, diff) = store
            .get_task_acceptance(&task.id)
            .unwrap_or((crate::domain::Acceptance::NotRun, None));

        let review_run = store.get_latest_review_run(&task.id).ok().flatten();
        let review_meta = store.get_second_review_meta(&task.id).ok().flatten();
        let second_review = if let Some(run) = review_run {
            Some(ReviewSummary {
                status: run.verdict,
                worker: Some(run.reviewer),
                trigger: review_meta.map(|m| m.trigger),
                candidate_oid: Some(run.candidate_oid),
            })
        } else if task.brief.access == Access::Write
            && task.execution_state == ExecutionState::Ready
        {
            Some(ReviewSummary {
                status: "not_required".to_owned(),
                worker: None,
                trigger: None,
                candidate_oid: task.candidate_oid.clone(),
            })
        } else if let Some(meta) = review_meta {
            Some(ReviewSummary {
                status: "inconclusive".to_owned(),
                worker: Some(meta.reviewer),
                trigger: Some(meta.trigger),
                candidate_oid: task.candidate_oid.clone(),
            })
        } else {
            None
        };

        let mut receipt = Receipt {
            schema_version: SCHEMA_VERSION,
            id: task.id,
            execution_state: task.execution_state,
            finalize_state: task.finalize_state,
            reason_code: task.reason_code,
            event_seq: task.last_event_seq,
            acceptance,
            decision_token,
            worker,
            quality_repairs: Some(task.quality_repairs),
            checks,
            diff,
            second_review,
            artifacts,
            truncated: false,
        };

        let json_str = match receipt.to_bounded_json(RECEIPT_MAX_BYTES) {
            Ok(s) => s,
            Err(ReceiptError::RequiredFieldsTooLarge { .. }) => {
                receipt.reason_code = truncate_utf8(&receipt.reason_code, 200);
                receipt.truncated = true;
                match receipt.to_bounded_json(RECEIPT_MAX_BYTES) {
                    Ok(s) => s,
                    Err(err) => return tool_err("receipt_error", &err.to_string()),
                }
            }
            Err(err) => return tool_err("receipt_error", &err.to_string()),
        };

        tool_ok_text(json_str)
    }

    fn tool_task_cancel(&self, args: Value) -> Value {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Args {
            request_id: String,
            id: String,
            #[serde(default)]
            reason: Option<String>,
        }

        let parsed: Args = match serde_json::from_value(args) {
            Ok(v) => v,
            Err(err) => return tool_err("invalid_arguments", &err.to_string()),
        };

        let payload_sha = hash_json(&json!({
            "id": parsed.id,
            "reason": parsed.reason,
        }));
        {
            let store = self.scheduler.store().lock().expect("store lock");
            match store.check_idempotency("task_cancel", &parsed.request_id, &payload_sha) {
                Ok(Some(cached)) => return tool_ok_text(cached),
                Ok(None) => {}
                Err(StoreError::IdempotencyConflict { .. }) => {
                    return tool_err(
                        "idempotency_conflict",
                        "request_id already used with different payload",
                    );
                }
                Err(err) => return tool_err("store_error", &err.to_string()),
            }
        }

        let cancel_res = match self
            .scheduler
            .cancel_task(&parsed.id, parsed.reason.as_deref())
        {
            Err(StoreError::NotFound { .. }) => self
                .scheduler
                .cancel_graph(&parsed.id, parsed.reason.as_deref()),
            other => other,
        };

        match cancel_res {
            Ok((canceled, execution_state)) => {
                let resp = json!({
                    "id": parsed.id,
                    "canceled": canceled,
                    "execution_state": execution_state
                });
                let resp_str = resp.to_string();
                let mut store = self.scheduler.store().lock().expect("store lock");
                let _ = store.save_idempotency(
                    "task_cancel",
                    &parsed.request_id,
                    &payload_sha,
                    &resp_str,
                );
                tool_ok_text(resp_str)
            }
            Err(StoreError::NotFound { .. }) => tool_err("not_found", "task or graph not found"),
            Err(err) => tool_err("store_error", &err.to_string()),
        }
    }

    async fn tool_task_finalize(&self, args: Value) -> Value {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Args {
            request_id: String,
            id: String,
            action: FinalizeAction,
            decision_token: String,
            cleanup: CleanupAction,
        }

        let parsed: Args = match serde_json::from_value(args) {
            Ok(v) => v,
            Err(err) => return tool_err("invalid_arguments", &err.to_string()),
        };

        let payload_sha = hash_json(&json!({
            "id": parsed.id,
            "action": parsed.action,
            "decision_token": parsed.decision_token,
            "cleanup": parsed.cleanup,
        }));

        enum FinalizeTarget {
            Task(Box<TaskRecord>, DecisionBinding),
            Graph(crate::store::GraphRecord, GraphDecisionBinding),
        }

        let target = {
            let store = self.scheduler.store().lock().expect("store lock");
            match store.check_idempotency("task_finalize", &parsed.request_id, &payload_sha) {
                Ok(Some(cached)) => return tool_ok_text(cached),
                Ok(None) => {}
                Err(StoreError::IdempotencyConflict { .. }) => {
                    return tool_err(
                        "idempotency_conflict",
                        "request_id already used with different payload",
                    );
                }
                Err(err) => return tool_err("store_error", &err.to_string()),
            }

            match store.get_task_record(&parsed.id) {
                Ok(task) => {
                    if !task.execution_state.is_terminal() {
                        return tool_err("not_ready", "task is not in a terminal execution state");
                    }
                    if parsed.action == FinalizeAction::Merge
                        && task.execution_state != ExecutionState::Ready
                    {
                        return tool_err("invalid_state", "merge is only allowed for ready tasks");
                    }
                    if task.finalize_state != FinalizeState::Pending {
                        return tool_err("invalid_state", "task finalize_state is not pending");
                    }
                    let (stored_token, binding) = match store.get_decision_token(&parsed.id) {
                        Ok(Some(pair)) => pair,
                        Ok(None) => {
                            return tool_err(
                                "invalid_decision_token",
                                "no decision_token issued for task",
                            );
                        }
                        Err(err) => return tool_err("store_error", &err.to_string()),
                    };
                    let expected_cand = task
                        .candidate_oid
                        .clone()
                        .unwrap_or_else(|| task.base_oid.clone());
                    if stored_token != parsed.decision_token
                        || !verify_decision_token(&parsed.decision_token, &binding)
                        || binding.task_id != task.id
                        || binding.revision != task.revision
                        || binding.candidate_oid != expected_cand
                    {
                        return tool_err(
                            "invalid_decision_token",
                            "decision_token is invalid or expired",
                        );
                    }
                    FinalizeTarget::Task(Box::new(task), binding)
                }
                Err(StoreError::NotFound { .. }) => {
                    let graph = match store.get_graph_record(&parsed.id) {
                        Ok(g) => g,
                        Err(StoreError::NotFound { .. }) => {
                            return tool_err("not_found", "task or graph not found")
                        }
                        Err(err) => return tool_err("store_error", &err.to_string()),
                    };
                    if !graph.execution_state.is_terminal() {
                        return tool_err("not_ready", "graph is not in a terminal execution state");
                    }
                    if parsed.action == FinalizeAction::Merge
                        && graph.execution_state != ExecutionState::Ready
                    {
                        return tool_err("invalid_state", "merge is only allowed for ready graphs");
                    }
                    if graph.finalize_state != FinalizeState::Pending {
                        return tool_err("invalid_state", "graph finalize_state is not pending");
                    }
                    let (stored_token, binding) = match store.get_graph_decision_token(&graph.id) {
                        Ok(Some(pair)) => pair,
                        Ok(None) => {
                            return tool_err(
                                "invalid_decision_token",
                                "no decision_token issued for graph",
                            );
                        }
                        Err(err) => return tool_err("store_error", &err.to_string()),
                    };
                    let tasks = match store.list_graph_tasks(&graph.id) {
                        Ok(t) => t,
                        Err(err) => return tool_err("store_error", &err.to_string()),
                    };
                    let heads_match = binding.result_heads.iter().all(|h| {
                        tasks.iter().any(|t| {
                            t.id == h.task_id
                                && t.candidate_oid.as_deref().unwrap_or(&t.base_oid)
                                    == h.candidate_oid
                        })
                    });
                    if stored_token != parsed.decision_token
                        || !verify_graph_decision_token(&parsed.decision_token, &binding)
                        || binding.graph_id != graph.id
                        || binding.revision != graph.revision
                        || !heads_match
                    {
                        return tool_err(
                            "invalid_decision_token",
                            "decision_token is invalid or expired",
                        );
                    }
                    FinalizeTarget::Graph(graph, binding)
                }
                Err(err) => return tool_err("store_error", &err.to_string()),
            }
        };

        match target {
            FinalizeTarget::Task(task, binding) => {
                let outcome = self
                    .scheduler
                    .finalize_handler()
                    .finalize(
                        &task,
                        parsed.action,
                        parsed.cleanup,
                        &binding.target_ref,
                        &binding.target_oid,
                    )
                    .await;

                let to_finalize = if outcome.success {
                    match parsed.action {
                        FinalizeAction::Merge => FinalizeState::Merged,
                        FinalizeAction::Discard => FinalizeState::Discarded,
                    }
                } else {
                    FinalizeState::Pending
                };

                let record = NewFinalizationRecord {
                    task_id: task.id.clone(),
                    approved_digest: parsed.decision_token.clone(),
                    action: parsed.action,
                    target_ref: binding.target_ref.clone(),
                    old_oid: binding.target_oid.clone(),
                    new_oid: outcome.new_oid.clone(),
                    phase: to_finalize.as_str().to_owned(),
                    cleanup_state: outcome.cleanup_state,
                    reason_code: Some(outcome.reason_code.clone()),
                };

                let mut store = self.scheduler.store().lock().expect("store lock");
                let snap = match store.finalize_task(
                    &task.id,
                    to_finalize,
                    outcome.cleanup_state,
                    &outcome.reason_code,
                    &record,
                ) {
                    Ok(s) => s,
                    Err(err) => return tool_err("store_error", &err.to_string()),
                };

                if !outcome.success {
                    return tool_err(
                        &outcome.reason_code,
                        &format!("finalization failed: {}", outcome.reason_code),
                    );
                }

                let resp = json!({
                    "id": snap.id,
                    "action": parsed.action,
                    "finalize_state": snap.finalize_state,
                    "cleanup_state": snap.cleanup_state,
                    "target_ref": binding.target_ref,
                    "new_oid": outcome.new_oid,
                    "reason_code": snap.reason_code,
                });
                let resp_str = resp.to_string();
                let _ = store.save_idempotency(
                    "task_finalize",
                    &parsed.request_id,
                    &payload_sha,
                    &resp_str,
                );
                tool_ok_text(resp_str)
            }
            FinalizeTarget::Graph(graph, binding) => {
                let outcome = self
                    .scheduler
                    .finalize_handler()
                    .finalize_graph(&graph, &binding, parsed.action, parsed.cleanup)
                    .await;

                let to_finalize = if outcome.success {
                    match parsed.action {
                        FinalizeAction::Merge => FinalizeState::Merged,
                        FinalizeAction::Discard => FinalizeState::Discarded,
                    }
                } else {
                    FinalizeState::Pending
                };
                let result_task_ids: Vec<String> = binding
                    .result_heads
                    .iter()
                    .map(|h| h.task_id.clone())
                    .collect();

                let mut store = self.scheduler.store().lock().expect("store lock");
                let updated_graph = match store.finalize_graph(
                    &graph.id,
                    &parsed.decision_token,
                    parsed.action,
                    &binding.target_ref,
                    &binding.old_target_oid,
                    to_finalize,
                    outcome.cleanup_state,
                    outcome.new_oid.as_deref(),
                    &outcome.reason_code,
                    &result_task_ids,
                ) {
                    Ok(g) => g,
                    Err(err) => return tool_err("store_error", &err.to_string()),
                };

                if !outcome.success {
                    let conflict_node = store
                        .get_runtime_kv(&format!("graph_merge_conflict:{}", graph.id))
                        .ok()
                        .flatten();
                    let details = conflict_node
                        .as_deref()
                        .map(|n| json!({ "conflict_node_id": n }))
                        .unwrap_or_else(|| json!({}));
                    return tool_err_with_details(
                        &outcome.reason_code,
                        &format!("graph finalization failed: {}", outcome.reason_code),
                        details,
                    );
                }

                let resp = json!({
                    "id": updated_graph.id,
                    "graph_id": updated_graph.id,
                    "action": parsed.action,
                    "finalize_state": updated_graph.finalize_state,
                    "cleanup_state": outcome.cleanup_state,
                    "target_ref": binding.target_ref,
                    "new_oid": outcome.new_oid,
                    "reason_code": updated_graph.reason_code,
                });
                let resp_str = resp.to_string();
                let _ = store.save_idempotency(
                    "task_finalize",
                    &parsed.request_id,
                    &payload_sha,
                    &resp_str,
                );
                tool_ok_text(resp_str)
            }
        }
    }

    async fn tool_channel_health(&self, args: Value) -> Value {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Args {
            #[serde(default)]
            channel: Option<Worker>,
        }

        let parsed: Args = match serde_json::from_value(args) {
            Ok(v) => v,
            Err(err) => return tool_err("invalid_arguments", &err.to_string()),
        };

        let workers = match parsed.channel {
            Some(w) => vec![w],
            None => vec![Worker::Hydrogen, Worker::Sol],
        };

        let mut map = BTreeMap::new();
        let now = self.scheduler.now_utc();
        for w in workers {
            let mut status = self.scheduler.health_checker().check(w).await;
            let key = BreakerKey::for_worker(w, self.scheduler.config());
            if let Ok(store) = self.scheduler.store().lock() {
                if let Ok(Some(breaker)) = store.get_breaker(&key) {
                    status.breaker_state = breaker.state.clone();
                    status.open_until = breaker.open_until;
                    status.consecutive_failures = breaker.consecutive_failures;
                    if breaker.last_failure_class.is_some() {
                        status.last_failure_class = breaker.last_failure_class;
                    }
                    if breaker.state == "open" && breaker.open_until.is_some_and(|u| now < u) {
                        status.available = false;
                    }
                }
            }
            map.insert(w.as_str().to_owned(), status);
        }

        tool_ok_json(json!({ "channels": map }))
    }

    fn tool_ledger_report(&self, args: Value) -> Value {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Args {
            from_utc: DateTime<Utc>,
            to_utc: DateTime<Utc>,
            #[serde(default)]
            #[allow(dead_code)]
            repo_id: Option<String>,
            #[serde(default)]
            #[allow(dead_code)]
            channel: Option<String>,
            #[serde(default)]
            #[allow(dead_code)]
            cursor: Option<String>,
        }

        let parsed: Args = match serde_json::from_value(args) {
            Ok(v) => v,
            Err(err) => return tool_err("invalid_arguments", &err.to_string()),
        };

        let store = self.scheduler.store().lock().expect("store lock");
        match store.ledger_report(parsed.from_utc, parsed.to_utc) {
            Ok(report) => tool_ok_json(json!(report)),
            Err(err) => tool_err("store_error", &err.to_string()),
        }
    }
}

fn jsonrpc_error(id: Value, code: i32, message: &str) -> Value {
    json!({
        "jsonrpc": "2.0",
        "id": id,
        "error": {
            "code": code,
            "message": message
        }
    })
}

fn tool_ok_json(value: Value) -> Value {
    tool_ok_text(value.to_string())
}

fn tool_ok_text(text: String) -> Value {
    json!({
        "content": [{
            "type": "text",
            "text": text
        }],
        "isError": false
    })
}

fn tool_err(code: &str, message: &str) -> Value {
    json!({
        "content": [{
            "type": "text",
            "text": json!({
                "error": code,
                "message": message
            }).to_string()
        }],
        "isError": true
    })
}

fn tool_err_with_details(code: &str, message: &str, details: Value) -> Value {
    let mut obj = json!({
        "error": code,
        "message": message
    });
    if let (Some(dst), Some(src)) = (obj.as_object_mut(), details.as_object()) {
        for (k, v) in src {
            dst.insert(k.clone(), v.clone());
        }
    }
    json!({
        "content": [{
            "type": "text",
            "text": obj.to_string()
        }],
        "isError": true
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
            let nid = task_map[tid].node_id.clone().unwrap_or_default();
            ready.insert((nid, tid.to_owned()));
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
                    let next_nid = task_map[next_tid].node_id.clone().unwrap_or_default();
                    ready.insert((next_nid, next_tid.to_owned()));
                }
            }
        }
    }
    heads
}

fn hash_json(val: &Value) -> String {
    let bytes = serde_json::to_vec(val).unwrap_or_default();
    hex::encode(Sha256::digest(bytes))
}

fn truncate_utf8(s: &str, max_bytes: usize) -> String {
    if s.len() <= max_bytes {
        return s.to_owned();
    }
    let mut end = max_bytes;
    while end > 0 && !s.is_char_boundary(end) {
        end -= 1;
    }
    s[..end].to_owned()
}

fn tool_definitions() -> Value {
    let brief_schema = json!({
        "type": "object",
        "properties": {
            "effort": {
                "type": "string",
                "enum": ["medium", "high", "xhigh"],
                "description": "Sol reasoning effort. Defaults to the runtime Sol setting."
            }
        }
    });
    json!([
        {
            "name": "dispatch",
            "description": "Validate and idempotently enqueue a single task brief.",
            "inputSchema": {
                "type": "object",
                "required": ["request_id", "brief"],
                "properties": {
                    "request_id": { "type": "string" },
                    "brief": brief_schema
                }
            }
        },
        {
            "name": "dispatch_graph",
            "description": "Validate and atomically enqueue a DAG of tasks.",
            "inputSchema": {
                "type": "object",
                "required": ["schema_version", "repo_id", "request_id", "nodes", "result_node_ids"],
                "properties": {
                    "schema_version": { "type": "integer" },
                    "repo_id": { "type": "string" },
                    "request_id": { "type": "string" },
                    "nodes": {
                        "type": "array",
                        "items": { "type": "object", "properties": { "brief": brief_schema } }
                    },
                    "result_node_ids": { "type": "array", "items": { "type": "string" } },
                    "graph_deadline_s": { "type": "integer" }
                }
            }
        },
        {
            "name": "task_status",
            "description": "Read a compact, log-free status snapshot for a task.",
            "inputSchema": {
                "type": "object",
                "required": ["id"],
                "properties": {
                    "id": { "type": "string" },
                    "cursor": { "type": "integer" }
                }
            }
        },
        {
            "name": "task_collect",
            "description": "Collect a bounded (<= 3000 UTF-8 bytes) receipt and decision token for a terminal task or graph, including infra_exhausted.",
            "inputSchema": {
                "type": "object",
                "required": ["id"],
                "properties": {
                    "id": { "type": "string" },
                    "node_id": { "type": "string" }
                }
            }
        },
        {
            "name": "task_cancel",
            "description": "Cancel a live task via CancellationToken and CAS state transition.",
            "inputSchema": {
                "type": "object",
                "required": ["request_id", "id"],
                "properties": {
                    "request_id": { "type": "string" },
                    "id": { "type": "string" },
                    "reason": { "type": "string" }
                }
            }
        },
        {
            "name": "task_finalize",
            "description": "Merge or discard a terminal task using a verified decision_token and explicit cleanup.",
            "inputSchema": {
                "type": "object",
                "required": ["request_id", "id", "action", "decision_token", "cleanup"],
                "properties": {
                    "request_id": { "type": "string" },
                    "id": { "type": "string" },
                    "action": { "type": "string", "enum": ["merge", "discard"] },
                    "decision_token": { "type": "string" },
                    "cleanup": { "type": "string", "enum": ["retain", "remove"] }
                }
            }
        },
        {
            "name": "channel_health",
            "description": "Probe hydrogen and sol worker channel availability and breaker status.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "channel": { "type": "string", "enum": ["hydrogen", "sol"] }
                }
            }
        },
        {
            "name": "ledger_report",
            "description": "Return UTC ledger totals, terminal outcomes, and coverage for each worker token field.",
            "inputSchema": {
                "type": "object",
                "required": ["from_utc", "to_utc"],
                "properties": {
                    "from_utc": { "type": "string" },
                    "to_utc": { "type": "string" },
                    "repo_id": { "type": "string" },
                    "channel": { "type": "string" },
                    "cursor": { "type": "string" }
                }
            }
        }
    ])
}

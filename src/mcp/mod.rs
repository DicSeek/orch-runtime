use std::{
    collections::{BTreeMap, HashMap},
    future::Future,
    sync::Arc,
};

use chrono::{DateTime, Utc};
use serde::Deserialize;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use tokio::{
    io::{AsyncBufReadExt, AsyncRead, AsyncWrite, AsyncWriteExt, BufReader},
    sync::{mpsc, Mutex as AsyncMutex},
    task::JoinSet,
};
use tokio_util::sync::CancellationToken;

use crate::{
    domain::{
        failure_taxonomy::sanitize_reason_summary, CleanupAction, ExecutionState, FinalizeAction,
        FinalizeState, GraphSpec, TaskBrief, Worker,
    },
    receipt::{auto_merge_pending, CollectError},
    scheduler::Scheduler,
    store::{
        verify_decision_token, verify_graph_decision_token, BreakerKey, DecisionBinding,
        GraphDecisionBinding, NewFinalizationRecord, StoreError, TaskRecord,
    },
    submission,
};

#[derive(Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
struct DispatchArgs {
    request_id: String,
    brief: TaskBrief,
}

#[derive(Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
struct GraphDispatchArgs {
    schema_version: u32,
    repo_id: String,
    nodes: Vec<crate::domain::GraphNodeSpec>,
    result_node_ids: Vec<String>,
    #[serde(default)]
    graph_deadline_s: Option<u64>,
    #[serde(default)]
    auto_merge: Option<crate::domain::AutoMerge>,
    request_id: String,
}

#[derive(Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
struct StatusArgs {
    id: String,
    #[serde(default)]
    cursor: Option<u64>,
}
#[derive(Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
struct CollectArgs {
    id: String,
    #[serde(default)]
    node_id: Option<String>,
}
#[derive(Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
struct CancelArgs {
    request_id: String,
    id: String,
    #[serde(default)]
    reason: Option<String>,
}
#[derive(Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
struct FinalizeArgs {
    request_id: String,
    id: String,
    action: FinalizeAction,
    decision_token: String,
    cleanup: CleanupAction,
}
#[derive(Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
struct HealthArgs {
    #[serde(default)]
    channel: Option<Worker>,
}
#[derive(Deserialize, schemars::JsonSchema)]
#[serde(deny_unknown_fields)]
struct LedgerArgs {
    from_utc: DateTime<Utc>,
    to_utc: DateTime<Utc>,
    #[serde(default)]
    repo_id: Option<String>,
    #[serde(default)]
    channel: Option<String>,
    #[serde(default)]
    cursor: Option<String>,
    #[serde(default)]
    limit: Option<usize>,
}

pub(crate) async fn serve_stdio_with<F, Fut>(handle: F) -> Result<(), std::io::Error>
where
    F: Fn(Value) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Option<Value>> + Send + 'static,
{
    serve_io_with(
        handle,
        tokio::io::stdin(),
        tokio::io::stdout(),
        CancellationToken::new(),
    )
    .await
}

pub(crate) async fn serve_io_with<R, W, F, Fut>(
    handle: F,
    input: R,
    output: W,
    shutdown: CancellationToken,
) -> Result<(), std::io::Error>
where
    R: AsyncRead + Unpin,
    W: AsyncWrite + Unpin + Send + 'static,
    F: Fn(Value) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Option<Value>> + Send + 'static,
{
    let handle = Arc::new(handle);
    let mut lines = BufReader::new(input).lines();
    let (tx, mut rx) = mpsc::channel::<Value>(128);
    let requests: Arc<AsyncMutex<HashMap<String, CancellationToken>>> = Arc::default();
    let mut writer = tokio::spawn(async move {
        let mut stdout = output;
        while let Some(resp) = rx.recv().await {
            let mut serialized = serde_json::to_string(&resp).unwrap_or_else(|_| r#"{"jsonrpc":"2.0","id":null,"error":{"code":-32603,"message":"serialization error"}}"#.to_owned());
            serialized.push('\n');
            stdout.write_all(serialized.as_bytes()).await?;
            stdout.flush().await?;
        }
        Ok::<(), std::io::Error>(())
    });
    let mut pending = JoinSet::new();
    let mut writer_result = None;
    let mut read_error = None;
    let mut input_eof = false;
    loop {
        let line = tokio::select! {
            result = lines.next_line() => match result {
                Ok(Some(line)) => line,
                Ok(None) => { input_eof = true; break }
                Err(err) => { read_error = Some(err); break; }
            },
            _ = shutdown.cancelled() => break,
            result = &mut writer => { writer_result = Some(result); break; }
        };
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let req = match serde_json::from_str::<Value>(trimmed) {
            Ok(req) => req,
            Err(err) => {
                tx.send(jsonrpc_error(
                    Value::Null,
                    -32700,
                    &format!("parse error: {err}"),
                ))
                .await
                .map_err(std::io::Error::other)?;
                continue;
            }
        };
        if req.get("method").and_then(Value::as_str) == Some("notifications/cancelled") {
            if let Some(id) = req.pointer("/params/requestId") {
                if let Some(token) = requests.lock().await.get(&id.to_string()) {
                    token.cancel();
                }
            }
            continue;
        }
        if req.get("id").is_none() {
            continue;
        }
        let id_key = req["id"].to_string();
        if requests.lock().await.contains_key(&id_key) {
            tx.send(jsonrpc_error(
                req["id"].clone(),
                -32600,
                "duplicate in-flight request ID",
            ))
            .await
            .map_err(std::io::Error::other)?;
            continue;
        }
        if requests.lock().await.len() >= 128 {
            tx.send(jsonrpc_error(
                req["id"].clone(),
                -32000,
                "too many in-flight requests; retry later",
            ))
            .await
            .map_err(std::io::Error::other)?;
            continue;
        }
        let token = CancellationToken::new();
        requests.lock().await.insert(id_key.clone(), token.clone());
        let handle = Arc::clone(&handle);
        let tx = tx.clone();
        let requests = Arc::clone(&requests);
        pending.spawn(async move {
            let response = crate::platform::REQUEST_CANCEL
                .scope(token, handle(req))
                .await;
            if let Some(response) = response {
                let _ = tx.send(response).await;
            }
            requests.lock().await.remove(&id_key);
        });
        while let Some(result) = pending.try_join_next() {
            if let Err(err) = result {
                tracing::error!(error = %err, "MCP request task failed");
            }
        }
    }
    if !input_eof {
        for token in requests.lock().await.values() {
            token.cancel();
        }
    }
    while let Some(result) = pending.join_next().await {
        if let Err(err) = result {
            tracing::error!(error = %err, "MCP request task failed");
        }
    }
    drop(tx);
    match writer_result {
        Some(result) => result,
        None => writer.await,
    }
    .map_err(std::io::Error::other)??;
    if let Some(err) = read_error {
        return Err(err);
    }
    Ok(())
}

#[derive(Clone)]
pub struct McpServer {
    scheduler: Arc<Scheduler>,
    finalize_locks: Arc<AsyncMutex<HashMap<String, Arc<AsyncMutex<()>>>>>,
}

impl McpServer {
    pub fn new(scheduler: Arc<Scheduler>) -> Self {
        Self {
            scheduler,
            finalize_locks: Arc::default(),
        }
    }

    pub fn scheduler(&self) -> &Arc<Scheduler> {
        &self.scheduler
    }

    pub async fn serve_stdio(&self) -> Result<(), std::io::Error> {
        let server = self.clone();
        serve_stdio_with(move |req| {
            let server = server.clone();
            async move { server.handle_request(&req).await }
        })
        .await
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
            "dispatch" => self.tool_dispatch(args).await,
            "dispatch_graph" => self.tool_dispatch_graph(args),
            "task_status" => self.tool_task_status(args),
            "task_collect" => self.tool_task_collect(args).await,
            "task_cancel" => self.tool_task_cancel(args),
            "task_finalize" => {
                let context = crate::platform::OperationContext {
                    deadline: tokio::time::Instant::now()
                        + std::time::Duration::from_secs(
                            self.scheduler.config().runtime.finalize_timeout_s,
                        ),
                    cancel: crate::platform::REQUEST_CANCEL
                        .try_with(Clone::clone)
                        .unwrap_or_default(),
                };
                crate::platform::OPERATION
                    .scope(context, self.tool_task_finalize(args))
                    .await
            }
            "channel_health" => self.tool_channel_health(args).await,
            "ledger_report" => self.tool_ledger_report(args),
            _ => return Err((-32602, format!("unknown tool: {name}"))),
        };

        Ok(outcome)
    }

    fn record_pre_enqueue_error(&self, code: &str, detail: &str) {
        crate::diagnostics::record_db_error(
            &self.scheduler.config().runtime.db_path,
            "orch-mcp",
            "pre_enqueue",
            code,
            detail,
        );
    }

    async fn tool_dispatch(&self, args: Value) -> Value {
        let parsed: DispatchArgs = match serde_json::from_value(args) {
            Ok(v) => v,
            Err(err) => {
                let msg = err.to_string();
                self.record_pre_enqueue_error("invalid_arguments", &msg);
                return tool_err("invalid_arguments", &msg);
            }
        };

        let outcome = submission::enqueue_task(
            self.scheduler.store(),
            self.scheduler.config(),
            &parsed.request_id,
            &parsed.brief,
        )
        .await;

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
            Err(StoreError::IdempotencyConflict { .. }) => {
                let msg = "request_id already used with different payload";
                self.record_pre_enqueue_error("idempotency_conflict", msg);
                tool_err("idempotency_conflict", msg)
            }
            Err(StoreError::UnknownRepo(repo)) => {
                let msg = format!("unknown repository: {repo}");
                self.record_pre_enqueue_error("unknown_repo", &msg);
                tool_err("unknown_repo", &msg)
            }
            Err(err @ (StoreError::Validation(_) | StoreError::InvalidRepository(_))) => {
                let msg = err.to_string();
                self.record_pre_enqueue_error("validation_error", &msg);
                tool_err("validation_error", &msg)
            }
            Err(StoreError::PathConflict {
                conflicting_id,
                overlap_rule,
            }) => {
                let msg = format!("path conflict with {conflicting_id} on {overlap_rule}");
                self.record_pre_enqueue_error("path_conflict", &msg);
                tool_err_with_details(
                    "path_conflict",
                    &msg,
                    json!({
                        "conflicting_task_id": conflicting_id,
                        "overlap_rule": overlap_rule,
                    }),
                )
            }
            Err(err) => {
                let msg = err.to_string();
                self.record_pre_enqueue_error("store_error", &msg);
                tool_err("store_error", &msg)
            }
        }
    }

    fn tool_dispatch_graph(&self, args: Value) -> Value {
        let wire: GraphDispatchArgs = match serde_json::from_value(args) {
            Ok(v) => v,
            Err(err) => {
                let msg = err.to_string();
                self.record_pre_enqueue_error("invalid_arguments", &msg);
                return tool_err("invalid_arguments", &msg);
            }
        };
        let request_id = wire.request_id.clone();
        let parsed = GraphSpec {
            schema_version: wire.schema_version,
            repo_id: wire.repo_id,
            nodes: wire.nodes,
            result_node_ids: wire.result_node_ids,
            graph_deadline_s: wire.graph_deadline_s,
            auto_merge: wire.auto_merge,
            request_id: Some(request_id.clone()),
        };
        let outcome = submission::enqueue_graph(
            self.scheduler.store(),
            self.scheduler.config(),
            &request_id,
            &parsed,
        );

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
            Err(StoreError::IdempotencyConflict { .. }) => {
                let msg = "request_id already used with different payload";
                self.record_pre_enqueue_error("idempotency_conflict", msg);
                tool_err("idempotency_conflict", msg)
            }
            Err(StoreError::UnknownRepo(repo)) => {
                let msg = format!("unknown repository: {repo}");
                self.record_pre_enqueue_error("unknown_repo", &msg);
                tool_err("unknown_repo", &msg)
            }
            Err(StoreError::PathConflict {
                conflicting_id,
                overlap_rule,
            }) => {
                let msg = format!("path conflict involving {conflicting_id} on {overlap_rule}");
                self.record_pre_enqueue_error("path_conflict", &msg);
                tool_err_with_details(
                    "path_conflict",
                    &msg,
                    json!({
                        "conflicting_id": conflicting_id,
                        "overlap_rule": overlap_rule,
                    }),
                )
            }
            Err(StoreError::Validation(err)) => {
                let msg = err.to_string();
                self.record_pre_enqueue_error("validation_error", &msg);
                tool_err("validation_error", &msg)
            }
            Err(err) => {
                let msg = err.to_string();
                self.record_pre_enqueue_error("store_error", &msg);
                tool_err("store_error", &msg)
            }
        }
    }

    fn tool_task_status(&self, args: Value) -> Value {
        let parsed: StatusArgs = match serde_json::from_value(args) {
            Ok(v) => v,
            Err(err) => return tool_err("invalid_arguments", &err.to_string()),
        };

        let store = self.scheduler.store().lock().expect("store lock");
        let (events, next_cursor, has_more) =
            match store.status_events(&parsed.id, parsed.cursor.unwrap_or(0)) {
                Ok(page) => page,
                Err(StoreError::InvalidQuery(msg)) => return tool_err("invalid_arguments", &msg),
                Err(err) => return tool_err("store_error", &err.to_string()),
            };
        let (mut status, summary) = match store.get_task_record(&parsed.id) {
            Ok(task) => {
                let elapsed_ms = (Utc::now() - task.created_at).num_milliseconds().max(0) as u64;
                let status = json!({
                    "id": task.id,
                    "execution_state": task.execution_state,
                    "finalize_state": task.finalize_state,
                    "reason_code": task.reason_code,
                    "event_seq": task.last_event_seq,
                    "events": events, "next_cursor": next_cursor, "has_more": has_more,
                    "cleanup_state": task.cleanup_state,
                    "quality_repairs": task.quality_repairs,
                    "elapsed_ms": elapsed_ms
                });
                (status, store.get_task_reason_summary(&task.id))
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
                    let status = json!({
                        "id": graph.id,
                        "graph_id": graph.id,
                        "execution_state": graph.execution_state,
                        "finalize_state": graph.finalize_state,
                        "reason_code": graph.reason_code,
                        "event_seq": graph.last_event_seq,

                        "events": events, "next_cursor": next_cursor, "has_more": has_more,
                        "elapsed_ms": elapsed_ms,
                        "nodes": nodes
                    });
                    (status, store.get_graph_reason_summary(&graph.id))
                }
                Err(StoreError::NotFound { .. }) => {
                    return tool_err("not_found", "task or graph not found");
                }
                Err(err) => return tool_err("store_error", &err.to_string()),
            },
            Err(err) => return tool_err("store_error", &err.to_string()),
        };
        match summary {
            Ok(Some(summary)) if !summary.is_empty() => {
                status["reason_summary"] = json!(sanitize_reason_summary(&summary));
            }
            Ok(_) => {}
            Err(err) => return tool_err("store_error", &err.to_string()),
        }
        tool_ok_json(status)
    }

    async fn tool_task_collect(&self, args: Value) -> Value {
        let parsed: CollectArgs = match serde_json::from_value(args) {
            Ok(v) => v,
            Err(err) => return tool_err("invalid_arguments", &err.to_string()),
        };

        match crate::receipt::collect(
            self.scheduler.store(),
            &parsed.id,
            parsed.node_id.as_deref(),
            self.scheduler.manage_git_worktrees(),
        )
        .await
        {
            Ok(receipt) => tool_ok_text(receipt.json),
            Err(err) => {
                let code = match &err {
                    CollectError::NotFound | CollectError::NodeNotFound => "not_found",
                    CollectError::NotReady => "not_ready",
                    CollectError::TargetRef(_) => "target_ref_unresolved",
                    CollectError::Store(_) => "store_error",
                    CollectError::Receipt(_) => "receipt_error",
                };
                tool_err(code, &err.to_string())
            }
        }
    }

    fn tool_task_cancel(&self, args: Value) -> Value {
        let parsed: CancelArgs = match serde_json::from_value(args) {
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
        let parsed: FinalizeArgs = match serde_json::from_value(args) {
            Ok(v) => v,
            Err(err) => return tool_err("invalid_arguments", &err.to_string()),
        };

        let lock = {
            self.finalize_locks
                .lock()
                .await
                .entry(parsed.id.clone())
                .or_default()
                .clone()
        };
        let cancel = crate::platform::REQUEST_CANCEL
            .try_with(Clone::clone)
            .unwrap_or_default();
        let _guard = tokio::select! {guard=lock.lock()=>guard,_=cancel.cancelled()=>return tool_err("finalize_canceled","canceled while waiting"),_ = tokio::time::sleep(crate::platform::operation_limits(std::time::Duration::from_secs(self.scheduler.config().runtime.finalize_timeout_s),cancel.clone()).0)=>return tool_err("finalize_timeout","budget exhausted while waiting")};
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
                    match auto_merge_pending(&store, &task) {
                        Ok(true) => {
                            return tool_err("not_ready", "automatic finalization is in progress")
                        }
                        Ok(false) => {}
                        Err(err) => return tool_err("store_error", &err.to_string()),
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

                // A finalizer may have completed the CAS while cancellation or timeout
                // interrupted the response path. Preserve the persisted `merging` marker so
                // startup reconciliation can inspect the ref instead of retrying blindly.
                if !outcome.success
                    && self
                        .scheduler
                        .store()
                        .lock()
                        .expect("store lock")
                        .get_task_record(&task.id)
                        .map(|current| current.finalize_state == FinalizeState::Merging)
                        .unwrap_or(false)
                {
                    return tool_err(
                        &outcome.reason_code,
                        &format!("finalization interrupted: {}", outcome.reason_code),
                    );
                }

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
                if !outcome.success
                    && store
                        .get_graph_record(&graph.id)
                        .map(|current| current.finalize_state == FinalizeState::Merging)
                        .unwrap_or(false)
                {
                    return tool_err(
                        &outcome.reason_code,
                        &format!("graph finalization interrupted: {}", outcome.reason_code),
                    );
                }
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
        let parsed: HealthArgs = match serde_json::from_value(args) {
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
        let parsed: LedgerArgs = match serde_json::from_value(args) {
            Ok(v) => v,
            Err(err) => return tool_err("invalid_arguments", &err.to_string()),
        };

        let store = self.scheduler.store().lock().expect("store lock");
        match store.ledger_report_filtered(
            parsed.from_utc,
            parsed.to_utc,
            parsed.repo_id.as_deref(),
            parsed.channel.as_deref(),
            parsed.cursor.as_deref(),
            parsed.limit.unwrap_or(100),
        ) {
            Ok(report) => tool_ok_json(json!(report)),
            Err(StoreError::InvalidQuery(msg)) => tool_err("invalid_arguments", &msg),
            Err(err) => tool_err("store_error", &err.to_string()),
        }
    }
}

pub(crate) fn jsonrpc_error(id: Value, code: i32, message: &str) -> Value {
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
                "message": message,
                "retryable": retryable_error(code)
            }).to_string()
        }],
        "isError": true
    })
}

fn tool_err_with_details(code: &str, message: &str, details: Value) -> Value {
    let mut obj = json!({
        "error": code,
        "message": message,
        "retryable": retryable_error(code)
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

fn retryable_error(code: &str) -> bool {
    matches!(
        code,
        "store_error"
            | "runtime_unavailable"
            | "finalize_timeout"
            | "finalize_canceled"
            | "update_ref_failed"
            | "cleanup_pending"
            | "channel_unavailable"
    )
}

fn hash_json(val: &Value) -> String {
    let bytes = serde_json::to_vec(val).unwrap_or_default();
    hex::encode(Sha256::digest(bytes))
}

fn tool_definitions() -> Value {
    let brief_schema = json!({
        "type": "object",
        "properties": {
            "repo_id": { "type": "string" },
            "repo_path": { "type": "string", "description": "Absolute Git worktree root, for a standalone task." },
            "auto_merge": { "type": "string", "enum": ["low_risk"] },
            "effort": {
                "type": "string",
                "enum": ["medium", "high", "xhigh"],
                "description": "Sol reasoning effort. Defaults to the runtime Sol setting."
            }
        }
    });
    let mut definitions = json!([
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
                    "graph_deadline_s": { "type": "integer" },
                    "auto_merge": { "type": "string", "enum": ["low_risk"] }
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
                    "cursor": { "type": "integer", "minimum": 0 }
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
                    "cursor": { "type": "string" },
                    "limit": { "type": "integer", "minimum": 1, "maximum": 1000, "default": 100 }
                }
            }
        }
    ]);
    let schemas = [
        (
            "dispatch",
            serde_json::to_value(schemars::schema_for!(DispatchArgs)).unwrap_or_default(),
        ),
        (
            "dispatch_graph",
            serde_json::to_value(schemars::schema_for!(GraphDispatchArgs)).unwrap_or_default(),
        ),
        (
            "task_status",
            serde_json::to_value(schemars::schema_for!(StatusArgs)).unwrap_or_default(),
        ),
        (
            "task_collect",
            serde_json::to_value(schemars::schema_for!(CollectArgs)).unwrap_or_default(),
        ),
        (
            "task_cancel",
            serde_json::to_value(schemars::schema_for!(CancelArgs)).unwrap_or_default(),
        ),
        (
            "task_finalize",
            serde_json::to_value(schemars::schema_for!(FinalizeArgs)).unwrap_or_default(),
        ),
        (
            "channel_health",
            serde_json::to_value(schemars::schema_for!(HealthArgs)).unwrap_or_default(),
        ),
        (
            "ledger_report",
            serde_json::to_value(schemars::schema_for!(LedgerArgs)).unwrap_or_default(),
        ),
    ];
    if let Some(tools) = definitions.as_array_mut() {
        for tool in tools {
            if let Some(name) = tool.get("name").and_then(Value::as_str) {
                if let Some((_, schema)) = schemas.iter().find(|(tool_name, _)| *tool_name == name)
                {
                    tool["inputSchema"] = schema.clone();
                }
            }
        }
    }
    definitions
}

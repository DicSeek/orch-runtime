use rusqlite::Transaction;
use serde_json::Value;

use super::*;
use crate::{config::RepoConfig, domain::AutoMerge, platform::path_identity};

pub(crate) const GRAPH_AUTO_MERGE_BLOCK: &str = "graph_auto_merge_unsupported";

pub(crate) enum AutoMergeState {
    Pending,
    Blocked(String),
    Merged,
}

impl HeartbeatState {
    pub(crate) fn is_online(&self) -> bool {
        self.status == "running" && !self.is_stale()
    }

    pub(crate) fn is_stale(&self) -> bool {
        !(-1000..=30_000).contains(&(Utc::now() - self.updated_at).num_milliseconds())
    }
}

pub(super) fn require_client_online(
    conn: &Connection,
    client: Option<&ConfigurationOwner>,
) -> Result<(), StoreError> {
    if let Some(client) = client {
        require_configuration(conn, client)?;
        require_online(conn)?;
    }
    Ok(())
}

fn configuration_owner(conn: &Connection) -> Result<Option<ConfigurationOwner>, StoreError> {
    let raw: Option<String> = conn
        .query_row(
            "SELECT value FROM runtime_state WHERE key = 'configuration_owner'",
            [],
            |r| r.get(0),
        )
        .optional()?;
    raw.map(|raw| serde_json::from_str(&raw).map_err(StoreError::from))
        .transpose()
}

fn require_configuration(conn: &Connection, owner: &ConfigurationOwner) -> Result<(), StoreError> {
    if configuration_owner(conn)?.as_ref() == Some(owner) {
        Ok(())
    } else {
        Err(StoreError::ConfigurationMismatch(
            "scheduler configuration differs from this client; use the database's configuration and restart the client",
        ))
    }
}

pub(super) fn validate_configuration(
    conn: &Connection,
    config: &Config,
    owner: &ConfigurationOwner,
) -> Result<Option<bool>, StoreError> {
    if let Some(saved) = configuration_owner(conn)? {
        if saved.source != owner.source {
            return Err(StoreError::ConfigurationMismatch(
                "database is pinned to a different configuration file",
            ));
        }
        return Ok(Some(saved == *owner));
    }

    let mut stmt = conn.prepare(
        "SELECT id, root, target_ref, policy_version, config_json FROM repos WHERE is_adhoc = 0",
    )?;
    let rows = stmt.query_map([], |row| {
        Ok((
            row.get::<_, String>(0)?,
            row.get::<_, String>(1)?,
            row.get::<_, String>(2)?,
            row.get::<_, u32>(3)?,
            row.get::<_, String>(4)?,
        ))
    })?;
    let mismatch = || {
        StoreError::ConfigurationMismatch(
        "existing database registrations differ from this configuration; start with the existing repository roots, targets and policies",
    )
    };
    let identity =
        |path: &Path| path_identity(&fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf()));
    let mut count = 0;
    for row in rows {
        let (id, root, target, version, json) = row?;
        let requested = config.repos.get(&id).ok_or_else(mismatch)?;
        let mut saved: RepoConfig = serde_json::from_str(&json)?;
        if identity(Path::new(&root)) != identity(&requested.root)
            || identity(&saved.root) != identity(&requested.root)
            || target != requested.target_ref
            || version != requested.policy_version
        {
            return Err(mismatch());
        }
        saved.root.clone_from(&requested.root);
        if saved != *requested {
            return Err(mismatch());
        }
        count += 1;
    }
    if count != 0 && count != config.repos.len() {
        return Err(mismatch());
    }
    Ok(None)
}

pub(super) fn persist_configuration(
    conn: &Connection,
    owner: &ConfigurationOwner,
    now: &str,
) -> Result<(), StoreError> {
    conn.execute(
        "INSERT INTO runtime_state (key, value, updated_at) VALUES ('configuration_owner', ?1, ?2)
         ON CONFLICT(key) DO UPDATE SET value = excluded.value, updated_at = excluded.updated_at",
        params![serde_json::to_string(owner)?, now],
    )?;
    write_heartbeat(conn, "starting", Utc::now())
}

fn require_online(conn: &Connection) -> Result<(), StoreError> {
    if read_heartbeat(conn)?.is_some_and(|heartbeat| heartbeat.is_online()) {
        Ok(())
    } else {
        Err(StoreError::SchedulerOffline)
    }
}

pub(super) fn read_heartbeat(conn: &Connection) -> Result<Option<HeartbeatState>, StoreError> {
    let raw: Option<String> = conn
        .query_row(
            "SELECT value FROM runtime_state WHERE key = 'scheduler_heartbeat'",
            [],
            |r| r.get(0),
        )
        .optional()?;
    raw.map(|s| serde_json::from_str(&s).map_err(StoreError::from))
        .transpose()
}

pub(super) fn write_heartbeat(
    conn: &Connection,
    status: &str,
    now: DateTime<Utc>,
) -> Result<(), StoreError> {
    let value = serde_json::to_string(&HeartbeatState {
        process: crate::online::OWNER.get().cloned(),
        status: status.to_owned(),
        updated_at: now,
    })?;
    conn.execute(
        "INSERT INTO runtime_state (key, value, updated_at)
         VALUES ('scheduler_heartbeat', ?1, ?2)
         ON CONFLICT(key) DO UPDATE SET value = excluded.value, updated_at = excluded.updated_at",
        params![value, format_utc(now)],
    )?;
    Ok(())
}

pub(super) fn repo_reservations(
    tx: &Transaction<'_>,
    repo_id: &str,
) -> Result<Vec<(String, String)>, StoreError> {
    let mut stmt = tx.prepare(
        "SELECT p.normalized_path, p.task_id FROM path_reservations p
         JOIN repos r ON r.id = p.repo_id
         JOIN repos requested ON requested.id = ?1
         WHERE r.id = requested.id OR r.git_identity = requested.git_identity",
    )?;
    let rows = stmt.query_map([repo_id], |r| Ok((r.get(0)?, r.get(1)?)))?;
    Ok(rows.collect::<Result<_, _>>()?)
}

fn runtime_has_work(conn: &Connection) -> Result<bool, StoreError> {
    Ok(conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM tasks WHERE
             execution_state IN ('queued','running','verifying','reviewing')
             OR (execution_state = 'ready' AND auto_merge_state = 'pending'))
         OR EXISTS(SELECT 1 FROM mcp_requests WHERE response_json IS NULL)",
        [],
        |r| r.get(0),
    )?)
}

impl Store {
    pub(crate) fn bind_client_configuration(&mut self, owner: ConfigurationOwner) {
        self.client_configuration = Some(owner);
    }

    pub(crate) fn validate_configuration(
        &self,
        config: &Config,
        owner: &ConfigurationOwner,
    ) -> Result<Option<bool>, StoreError> {
        validate_configuration(&self.conn, config, owner)
    }

    pub(crate) fn require_configuration(
        &self,
        owner: &ConfigurationOwner,
    ) -> Result<(), StoreError> {
        require_configuration(&self.conn, owner)
    }

    pub fn resolve_repo_config(&self, repo_id: &str) -> Result<RepoConfig, StoreError> {
        let json: String = self
            .conn
            .query_row(
                "SELECT config_json FROM repos WHERE id = ?1",
                [repo_id],
                |r| r.get(0),
            )
            .optional()?
            .ok_or_else(|| StoreError::UnknownRepo(repo_id.to_owned()))?;
        Ok(serde_json::from_str(&json)?)
    }

    pub(crate) fn registered_repos_without_identity(
        &self,
    ) -> Result<Vec<(String, std::path::PathBuf)>, StoreError> {
        let mut stmt = self.conn.prepare(
            "SELECT id, root FROM repos
                      WHERE is_adhoc = 0 AND active = 1 AND git_identity IS NULL",
        )?;
        let rows = stmt.query_map([], |row| {
            Ok((
                row.get(0)?,
                std::path::PathBuf::from(row.get::<_, String>(1)?),
            ))
        })?;
        Ok(rows.collect::<Result<_, _>>()?)
    }

    pub(crate) fn set_repo_identity(&mut self, id: &str, identity: &str) -> Result<(), StoreError> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        require_client_online(&tx, self.client_configuration.as_ref())?;
        tx.execute(
            "UPDATE repos SET git_identity = ?2 WHERE id = ?1 AND git_identity IS NULL
             AND is_adhoc = 0 AND active = 1",
            [id, identity],
        )?;
        tx.commit()?;
        Ok(())
    }

    pub(crate) fn resolve_path_repo(
        &mut self,
        identity: &str,
        adhoc_id: &str,
        config: &RepoConfig,
    ) -> Result<String, StoreError> {
        self.ensure_writable()?;
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        require_client_online(&tx, self.client_configuration.as_ref())?;
        let existing = {
            let mut stmt = tx.prepare(
                "SELECT id, is_adhoc FROM repos WHERE git_identity = ?1 AND active = 1
                 ORDER BY is_adhoc ASC, id ASC LIMIT 2",
            )?;
            let rows = stmt.query_map([identity], |r| {
                Ok((r.get::<_, String>(0)?, r.get::<_, bool>(1)?))
            })?;
            let mut entries = rows.collect::<Result<Vec<_>, _>>()?.into_iter();
            let first = entries.next();
            if first.as_ref().is_some_and(|(_, adhoc)| !adhoc)
                && entries.next().is_some_and(|(_, adhoc)| !adhoc)
            {
                return Err(StoreError::InvalidRepository(
                    "multiple registered policies match this Git repository; use repo_id"
                        .to_owned(),
                ));
            }
            first.map(|(id, _)| id)
        };
        let root = config.root.to_string_lossy();
        let previous_config: Option<String> = tx
            .query_row(
                "SELECT config_json FROM repos
                 WHERE id = ?1 AND git_identity = ?2 AND is_adhoc = 1 AND root <> ?3",
                params![adhoc_id, identity, root],
                |row| row.get(0),
            )
            .optional()?;
        if let Some(previous_config) = previous_config {
            // Keep the original checks and target, including for older tasks
            // when a registered policy now handles new submissions.
            let mut saved: RepoConfig = serde_json::from_str(&previous_config)?;
            saved.root = config.root.clone();
            tx.execute(
                "UPDATE repos SET root = ?2, config_json = ?3, updated_at = ?4 WHERE id = ?1",
                params![
                    adhoc_id,
                    root,
                    serde_json::to_string(&saved)?,
                    format_utc(Utc::now())
                ],
            )?;
        }
        let id =
            if let Some(id) = existing {
                id
            } else {
                tx.execute(
                "INSERT INTO repos (id, root, target_ref, policy_version, config_json, updated_at,
                                    git_identity, is_adhoc)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, 1)",
                params![
                    adhoc_id, root, config.target_ref,
                    config.policy_version, serde_json::to_string(config)?,
                    format_utc(Utc::now()), identity,
                ],
            )?;
                adhoc_id.to_owned()
            };
        tx.commit()?;
        Ok(id)
    }

    pub(crate) fn replay_task_enqueue(
        &self,
        tool: &str,
        request_id: &str,
        brief: &TaskBrief,
        base: &str,
    ) -> Result<Option<EnqueueOutcome>, StoreError> {
        require_client_online(&self.conn, self.client_configuration.as_ref())?;
        replay_task_request(&self.conn, tool, request_id, brief, base)?
            .map(|json| {
                Ok(EnqueueOutcome {
                    receipt: serde_json::from_str(&json)?,
                    replayed: true,
                })
            })
            .transpose()
    }

    pub(crate) fn record_baseline(
        &mut self,
        task_id: &str,
        base_oid: &str,
        status: &str,
    ) -> Result<(), StoreError> {
        self.ensure_writable()?;
        self.conn.execute(
            "UPDATE tasks SET base_oid = ?1, baseline_status = ?2, updated_at = ?3 WHERE id = ?4",
            params![base_oid, status, format_utc(Utc::now()), task_id],
        )?;
        Ok(())
    }

    pub(crate) fn get_baseline_status(&self, task_id: &str) -> Result<Option<String>, StoreError> {
        Ok(self.conn.query_row(
            "SELECT baseline_status FROM tasks WHERE id = ?1",
            [task_id],
            |r| r.get(0),
        )?)
    }

    pub(crate) fn task_auto_merge(
        &self,
        task: &TaskRecord,
    ) -> Result<Option<AutoMergeState>, StoreError> {
        if task.brief.auto_merge != Some(AutoMerge::LowRisk) {
            return Ok(None);
        }
        if task.graph_id.is_some() {
            return Ok(Some(AutoMergeState::Blocked(
                GRAPH_AUTO_MERGE_BLOCK.to_owned(),
            )));
        }
        if task.execution_state.is_terminal() && task.execution_state != ExecutionState::Ready {
            return Ok(Some(AutoMergeState::Blocked(task.reason_code.clone())));
        }
        let (state, reason): (Option<String>, Option<String>) = self.conn.query_row(
            "SELECT auto_merge_state, auto_merge_block_reason FROM tasks WHERE id = ?1",
            [&task.id],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )?;
        Ok(Some(match state.as_deref() {
            Some("pending") => AutoMergeState::Pending,
            Some("merged") => AutoMergeState::Merged,
            _ => AutoMergeState::Blocked(
                reason.unwrap_or_else(|| "auto_merge_unavailable".to_owned()),
            ),
        }))
    }

    pub(crate) fn block_auto_merge(
        &mut self,
        task_id: &str,
        reason: &str,
    ) -> Result<(), StoreError> {
        self.ensure_writable()?;
        self.conn.execute(
            "UPDATE tasks SET auto_merge_state = 'blocked', auto_merge_block_reason = ?1,
             updated_at = ?2 WHERE id = ?3 AND auto_merge_state = 'pending'
             AND finalize_state = 'pending'",
            params![reason, format_utc(Utc::now()), task_id],
        )?;
        Ok(())
    }

    pub(crate) fn settle_interrupted_auto_merges(&mut self) -> Result<(), StoreError> {
        self.ensure_writable()?;
        self.conn.execute(
            "UPDATE tasks SET auto_merge_state = 'blocked',
             auto_merge_block_reason = 'auto_merge_interrupted', updated_at = ?1
             WHERE execution_state = 'ready' AND auto_merge_state = 'pending'
             AND finalize_state = 'pending'",
            [format_utc(Utc::now())],
        )?;
        Ok(())
    }

    pub(crate) fn graph_auto_merge_requested(&self, graph_id: &str) -> Result<bool, StoreError> {
        Ok(self.conn.query_row(
            "SELECT auto_merge_requested FROM graphs WHERE id = ?1",
            [graph_id],
            |r| r.get(0),
        )?)
    }

    pub(crate) fn finalization_receipt_fields(
        &self,
        object_type: &str,
        id: &str,
        phase: FinalizeState,
    ) -> Result<Option<(Option<String>, CleanupState)>, StoreError> {
        let row: Option<(Option<String>, String)> = self
            .conn
            .query_row(
                "SELECT new_oid, cleanup_state FROM finalizations
             WHERE object_type = ?1 AND object_id = ?2 AND phase = ?3
             ORDER BY rowid DESC LIMIT 1",
                [object_type, id, phase.as_str()],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()?;
        row.map(|(oid, cleanup)| Ok((oid, parse_cleanup_state(&cleanup)?)))
            .transpose()
    }

    /// Pending manual retries must not release a lease, reset a running task or
    /// change a finalization decision. A frozen write flag alone is normal here.
    pub(crate) fn pending_cleanup_identity(&self, id: &str) -> Result<Option<String>, StoreError> {
        if self.has_active_read_leases(id)? {
            return Ok(None);
        }
        Ok(self
            .conn
            .query_row(
                "SELECT r.git_identity FROM tasks t JOIN worktrees w ON w.task_id=t.id
             JOIN repos r ON r.id=t.repo_id AND w.repo_id=t.repo_id
             WHERE t.id=?1 AND t.finalize_state IN ('merged','discarded') AND t.validation_active=0
               AND t.cleanup_state='cleanup_pending' AND w.cleanup_state='cleanup_pending'
               AND (SELECT COUNT(*) FROM worktrees WHERE task_id=t.id)=1
               AND NOT EXISTS(SELECT 1 FROM path_reservations WHERE task_id=t.id)
               AND EXISTS(SELECT 1 FROM finalizations WHERE object_type='task' AND object_id=t.id
                          AND phase=t.finalize_state AND cleanup_state='cleanup_pending')",
                [id],
                |row| row.get::<_, Option<String>>(0),
            )
            .optional()?
            .flatten())
    }

    pub(crate) fn pending_finalization_cleanups(
        &self,
    ) -> Result<Vec<(String, String)>, StoreError> {
        let mut stmt = self.conn.prepare(
            "SELECT DISTINCT f.object_type, f.object_id FROM finalizations f
             LEFT JOIN tasks t ON f.object_type = 'task' AND t.id = f.object_id
             LEFT JOIN graphs g ON f.object_type = 'graph' AND g.id = f.object_id
             WHERE f.phase IN ('merged', 'discarded')
               AND f.cleanup_state = 'cleanup_pending'
               AND f.phase = COALESCE(t.finalize_state, g.finalize_state)
               AND (t.cleanup_state = 'cleanup_pending' OR g.id IS NOT NULL)",
        )?;
        let rows = stmt.query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?;
        Ok(rows.collect::<Result<_, _>>()?)
    }

    pub(crate) fn needs_adhoc_read_cleanup(&self, task: &TaskRecord) -> Result<bool, StoreError> {
        if task.brief.access != Access::Read
            || !task.execution_state.is_terminal()
            || !matches!(
                task.cleanup_state,
                CleanupState::None | CleanupState::CleanupPending
            )
        {
            return Ok(false);
        }
        Ok(self.conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM worktrees w JOIN repos r ON r.id = w.repo_id
                           WHERE w.task_id = ?1 AND r.id = ?2 AND r.is_adhoc = 1)",
            params![task.id, task.repo_id],
            |row| row.get(0),
        )?)
    }

    pub(crate) fn unreclaimed_adhoc_worktrees(&self) -> Result<Vec<String>, StoreError> {
        let mut stmt = self.conn.prepare(
            "SELECT DISTINCT t.id FROM tasks t JOIN repos r ON r.id = t.repo_id
             JOIN worktrees w ON w.task_id = t.id AND w.repo_id = r.id
             WHERE r.is_adhoc = 1 AND t.cleanup_state IN ('none', 'cleanup_pending')
               AND t.execution_state NOT IN ('queued', 'running', 'verifying', 'reviewing')",
        )?;
        let rows = stmt.query_map([], |row| row.get(0))?;
        Ok(rows.collect::<Result<_, _>>()?)
    }

    pub(crate) fn record_task_cleanup(
        &mut self,
        task_id: &str,
        state: CleanupState,
    ) -> Result<(), StoreError> {
        self.ensure_writable()?;
        let now = format_utc(Utc::now());
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        tx.execute(
            "UPDATE tasks SET cleanup_state = ?2, updated_at = ?3
             WHERE id = ?1 AND cleanup_state IN ('none', 'cleanup_pending')
               AND cleanup_state <> ?2
               AND execution_state NOT IN ('queued', 'running', 'verifying', 'reviewing')",
            params![task_id, state.as_str(), now],
        )?;
        if state == CleanupState::Removed {
            tx.execute(
                "UPDATE finalizations SET cleanup_state = 'removed', updated_at = ?2
                 WHERE object_type = 'task' AND object_id = ?1 AND cleanup_state = 'cleanup_pending'
                   AND phase IN ('merged', 'discarded')
                   AND phase = (SELECT finalize_state FROM tasks WHERE id = ?1)",
                params![task_id, now],
            )?;
        }
        tx.commit()?;
        Ok(())
    }

    pub(crate) fn record_graph_cleanup_removed(&mut self, id: &str) -> Result<(), StoreError> {
        self.ensure_writable()?;
        self.conn.execute(
            "UPDATE finalizations SET cleanup_state = 'removed', updated_at = ?2
             WHERE object_type = 'graph' AND object_id = ?1 AND cleanup_state = 'cleanup_pending'
               AND phase IN ('merged', 'discarded')
               AND phase = (SELECT finalize_state FROM graphs WHERE id = ?1)",
            params![id, format_utc(Utc::now())],
        )?;
        Ok(())
    }

    pub(crate) fn record_review_blockers_clear(
        &mut self,
        review_id: &str,
    ) -> Result<(), StoreError> {
        self.ensure_writable()?;
        self.conn.execute(
            "UPDATE review_runs SET blockers_clear = 1 WHERE id = ?1",
            [review_id],
        )?;
        Ok(())
    }

    #[allow(clippy::type_complexity)]
    pub(crate) fn pending_mcp_batch(
        &self,
    ) -> Result<Vec<(String, Value, Option<String>, bool)>, StoreError> {
        let mut stmt=self.conn.prepare("SELECT id,request_json,configuration_fingerprint,canceled FROM mcp_requests WHERE response_json IS NULL ORDER BY rowid LIMIT 128")?;
        let rows = stmt
            .query_map([], |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, Option<String>>(2)?,
                    r.get::<_, bool>(3)?,
                ))
            })?
            .collect::<Result<Vec<_>, _>>()?;
        rows.into_iter()
            .map(|(id, raw, f, c)| Ok((id, serde_json::from_str(&raw)?, f, c)))
            .collect()
    }
    pub(crate) fn cancel_mcp_request(&mut self, id: &str) -> Result<(), StoreError> {
        self.conn.execute(
            "UPDATE mcp_requests SET canceled=1 WHERE id=?1 AND response_json IS NULL",
            [id],
        )?;
        Ok(())
    }
    pub(crate) fn queue_mcp_request(&mut self, id: &str, req: &Value) -> Result<(), StoreError> {
        self.ensure_writable()?;
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        require_client_online(&tx, self.client_configuration.as_ref())?;
        tx.execute(
            "INSERT INTO mcp_requests (id, request_json, configuration_fingerprint) VALUES (?1, ?2, ?3)",
            params![id, serde_json::to_string(req)?, self.client_configuration.as_ref().map(|owner| &owner.fingerprint)],
        )?;
        tx.commit()?;
        Ok(())
    }

    pub(crate) fn complete_mcp_request(
        &mut self,
        id: &str,
        response: Option<Value>,
    ) -> Result<(), StoreError> {
        self.ensure_writable()?;
        self.conn.execute(
            "UPDATE mcp_requests SET response_json = ?1, completed_at = ?2 WHERE id = ?3",
            params![
                serde_json::to_string(&response)?,
                format_utc(Utc::now()),
                id
            ],
        )?;
        Ok(())
    }

    pub(crate) fn take_mcp_response(
        &mut self,
        id: &str,
    ) -> Result<Option<Option<Value>>, StoreError> {
        let Some(json) = self.conn.query_row(
            "SELECT response_json FROM mcp_requests WHERE id = ?1 AND response_json IS NOT NULL",
            [id], |r| r.get::<_, String>(0),
        ).optional()? else { return Ok(None); };
        let response = serde_json::from_str(&json)?;
        self.conn
            .execute("DELETE FROM mcp_requests WHERE id = ?1", [id])?;
        Ok(Some(response))
    }

    pub(crate) fn prune_mcp_responses(&mut self) -> Result<(), StoreError> {
        self.conn.execute(
            "DELETE FROM mcp_requests WHERE completed_at < ?1",
            [format_utc(Utc::now() - TimeDelta::days(1))],
        )?;
        Ok(())
    }

    pub(crate) fn runtime_has_work(&self) -> Result<bool, StoreError> {
        runtime_has_work(&self.conn)
    }

    pub(crate) fn request_idle_stop(
        &mut self,
        owner: &ConfigurationOwner,
        expected: &HeartbeatState,
    ) -> Result<(), StoreError> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        require_configuration(&tx, owner)?;
        let mut hb = read_heartbeat(&tx)?.ok_or(StoreError::SchedulerOffline)?;
        if hb.process != expected.process || !hb.is_online() {
            return Err(StoreError::SchedulerOffline);
        }
        if runtime_has_work(&tx)? || tx.query_row("SELECT EXISTS(SELECT 1 FROM attempts WHERE status='active') OR EXISTS(SELECT 1 FROM tasks WHERE finalize_state='merging' OR validation_active<>0) OR EXISTS(SELECT 1 FROM graphs WHERE finalize_state='merging')",[],|r|r.get::<_,bool>(0))? {
            return Err(StoreError::InvalidQuery("busy".into()));
        }
        hb.status = "stopping".into();
        tx.execute(
            "UPDATE runtime_state SET value=?1,updated_at=?2 WHERE key='scheduler_heartbeat'",
            params![serde_json::to_string(&hb)?, format_utc(Utc::now())],
        )?;
        tx.commit()?;
        Ok(())
    }

    pub(crate) fn tick_online(&mut self, now: DateTime<Utc>) -> Result<bool, StoreError> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        if read_heartbeat(&tx)?.is_some_and(|hb| {
            hb.status == "stopping" && hb.process.as_ref() == crate::online::OWNER.get()
        }) {
            return Ok(false);
        }
        write_heartbeat(&tx, "running", now)?;
        tx.commit()?;
        Ok(true)
    }

    pub(crate) fn stop_if_idle(&mut self) -> Result<bool, StoreError> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let idle = !runtime_has_work(&tx)?;
        if idle {
            // The same writer transaction fences both CLI dispatch and the MCP mailbox.
            write_heartbeat(&tx, "stopped", Utc::now())?;
        }
        tx.commit()?;
        Ok(idle)
    }
}

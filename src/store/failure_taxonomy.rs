use rusqlite::{params, Transaction};

use crate::domain::{failure_taxonomy::classify_failure, ExecutionState};

use super::{parse_execution_state, Store, StoreError};

pub(super) fn failure_summary(state: ExecutionState, reason: &str) -> Option<String> {
    classify_failure(state, reason).map(|(_, summary)| summary)
}

pub(super) fn backfill_reason_summaries(tx: &Transaction<'_>) -> Result<(), StoreError> {
    for table in ["tasks", "graphs"] {
        let mut select = tx.prepare(&format!(
            "SELECT id, execution_state, reason_code FROM {table}
             WHERE execution_state IN ('needs_brain', 'infra_exhausted')"
        ))?;
        let rows = select
            .query_map([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))?
            .collect::<Result<Vec<(String, String, String)>, _>>()?;
        let mut update = tx.prepare(&format!(
            "UPDATE {table} SET reason_code = ?2, reason_summary = ?3 WHERE id = ?1"
        ))?;
        for (id, state, reason) in rows {
            let classified = classify_failure(parse_execution_state(&state)?, &reason);
            if let Some((code, summary)) = classified {
                update.execute(params![id, code, summary])?;
            }
        }
    }
    Ok(())
}

impl Store {
    pub fn get_task_reason_summary(&self, task_id: &str) -> Result<Option<String>, StoreError> {
        self.get_reason_summary("tasks", task_id)
    }

    pub fn get_graph_reason_summary(&self, graph_id: &str) -> Result<Option<String>, StoreError> {
        self.get_reason_summary("graphs", graph_id)
    }

    fn get_reason_summary(&self, table: &str, id: &str) -> Result<Option<String>, StoreError> {
        // Read-only status can open a database from before the reason_summary migration.
        let columns = if self.readonly { "*" } else { "reason_summary" };
        Ok(self.conn.query_row(
            &format!("SELECT {columns} FROM {table} WHERE id = ?1"),
            [id],
            |row| match row.get("reason_summary") {
                Err(rusqlite::Error::InvalidColumnName(_)) => Ok(None),
                result => result,
            },
        )?)
    }
}

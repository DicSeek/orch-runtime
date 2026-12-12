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
            "UPDATE {table} SET reason_summary = ?2 WHERE id = ?1"
        ))?;
        for (id, state, reason) in rows {
            update.execute(params![
                id,
                failure_summary(parse_execution_state(&state)?, &reason)
            ])?;
        }
    }
    Ok(())
}

impl Store {
    pub fn get_task_reason_summary(&self, task_id: &str) -> Result<Option<String>, StoreError> {
        Ok(self.conn.query_row(
            "SELECT reason_summary FROM tasks WHERE id = ?1",
            [task_id],
            |row| row.get(0),
        )?)
    }

    pub fn get_graph_reason_summary(&self, graph_id: &str) -> Result<Option<String>, StoreError> {
        Ok(self.conn.query_row(
            "SELECT reason_summary FROM graphs WHERE id = ?1",
            [graph_id],
            |row| row.get(0),
        )?)
    }
}

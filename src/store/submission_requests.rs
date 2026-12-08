use super::*;
use crate::submission::{canonical_request_id, SUBMIT_GRAPH, SUBMIT_TASK};

pub(super) fn replay_task_request(
    conn: &Connection,
    tool: &str,
    request_id: &str,
    brief: &TaskBrief,
    base: &str,
) -> Result<Option<String>, StoreError> {
    replay_request(conn, tool, request_id, brief, base, |legacy_tool, id| {
        let mut brief = brief.clone();
        brief.request_id = Some(id.to_owned());
        hash_request_payload(legacy_tool, &brief, base)
    })
}

pub(super) fn replay_graph_request(
    conn: &Connection,
    tool: &str,
    request_id: &str,
    graph: &GraphSpec,
    base: &str,
) -> Result<Option<String>, StoreError> {
    replay_request(conn, tool, request_id, graph, base, |legacy_tool, id| {
        let mut graph = graph.clone();
        graph.request_id = Some(id.to_owned());
        hash_request_payload(legacy_tool, &graph, base)
    })
}

fn replay_request(
    conn: &Connection,
    tool: &str,
    request_id: &str,
    payload: &impl Serialize,
    base: &str,
    embedded_hash: impl Fn(&str, &str) -> Result<String, StoreError>,
) -> Result<Option<String>, StoreError> {
    let conflict = || StoreError::IdempotencyConflict {
        tool: tool.to_owned(),
        request_id: request_id.to_owned(),
    };
    let existing: Option<(String, String)> = conn
        .query_row(
            "SELECT payload_sha256, receipt_json FROM requests WHERE tool = ?1 AND request_id = ?2",
            params![tool, request_id],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()?;
    if let Some((stored_sha, receipt)) = existing {
        return if stored_sha == hash_request_payload(tool, payload, base)? {
            Ok(Some(receipt))
        } else {
            Err(conflict())
        };
    }
    let legacy_namespace = match tool {
        SUBMIT_TASK => "dispatch",
        SUBMIT_GRAPH => "dispatch_graph",
        _ => return Ok(None),
    };
    let (sql, key, urn) = if let Ok(uuid) = Uuid::parse_str(request_id) {
        let key = uuid.simple().to_string();
        (
            "SELECT tool, request_id, payload_sha256, receipt_json FROM requests
             WHERE tool IN ('run', ?1)
               AND lower(trim(replace(request_id, '-', ''), '{}')) IN (?2, ?3)",
            key.clone(),
            Some(format!("urn:uuid:{key}")),
        )
    } else {
        (
            "SELECT tool, request_id, payload_sha256, receipt_json FROM requests
             WHERE tool IN ('run', ?1) AND request_id IN (?2, ?3)",
            request_id.to_owned(),
            None,
        )
    };
    let mut stmt = conn.prepare(sql)?;
    let rows = stmt.query_map(params![legacy_namespace, key, urn], |row| {
        Ok((
            row.get::<_, String>(0)?,
            row.get::<_, String>(1)?,
            row.get::<_, String>(2)?,
            row.get::<_, String>(3)?,
        ))
    })?;
    let is_graph = tool == SUBMIT_GRAPH;
    let mut replay = None;
    for row in rows {
        let (legacy_tool, legacy_id, stored_hash, receipt) = row?;
        if canonical_request_id(&legacy_id) != request_id {
            continue;
        }
        let parsed: serde_json::Value = serde_json::from_str(&receipt)?;
        // Legacy CLI shared the run namespace across both payload shapes.
        if legacy_tool == "run"
            && parsed
                .get(if is_graph { "id" } else { "graph_id" })
                .is_some()
        {
            continue;
        }
        if replay.is_some() {
            return Err(conflict());
        }
        if stored_hash != hash_request_payload(&legacy_tool, payload, base)? {
            let embedded = if is_graph {
                Some(legacy_id)
            } else {
                legacy_task_request_id(conn, &parsed)?
            };
            let embedded = embedded
                .filter(|id| canonical_request_id(id) == request_id)
                .ok_or_else(conflict)?;
            if stored_hash != embedded_hash(&legacy_tool, &embedded)? {
                return Err(conflict());
            }
        }
        replay = Some(receipt);
    }
    Ok(replay)
}

fn legacy_task_request_id(
    conn: &Connection,
    receipt: &serde_json::Value,
) -> Result<Option<String>, StoreError> {
    let Some(task_id) = receipt.get("id").and_then(serde_json::Value::as_str) else {
        return Ok(None);
    };
    let brief: Option<String> = conn
        .query_row(
            "SELECT brief_json FROM tasks WHERE id = ?1",
            [task_id],
            |row| row.get(0),
        )
        .optional()?;
    match brief {
        Some(brief) => Ok(serde_json::from_str::<TaskBrief>(&brief)?.request_id),
        None => Ok(None),
    }
}

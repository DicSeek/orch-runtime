PRAGMA foreign_keys = ON;

CREATE TABLE IF NOT EXISTS schema_migrations (
    version INTEGER PRIMARY KEY,
    name TEXT NOT NULL,
    applied_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS repos (
    id TEXT PRIMARY KEY,
    root TEXT NOT NULL UNIQUE,
    target_ref TEXT NOT NULL,
    policy_version INTEGER NOT NULL,
    config_json TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS graphs (
    id TEXT PRIMARY KEY,
    repo_id TEXT NOT NULL REFERENCES repos(id),
    result_node_ids_json TEXT NOT NULL,
    execution_state TEXT NOT NULL,
    finalize_state TEXT NOT NULL,
    reason_code TEXT NOT NULL,
    deadline_at TEXT NOT NULL,
    revision INTEGER NOT NULL DEFAULT 0,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS tasks (
    id TEXT PRIMARY KEY,
    repo_id TEXT NOT NULL REFERENCES repos(id),
    graph_id TEXT REFERENCES graphs(id),
    node_id TEXT,
    brief_json TEXT NOT NULL,
    base_oid TEXT NOT NULL,
    candidate_oid TEXT,
    execution_state TEXT NOT NULL,
    finalize_state TEXT NOT NULL,
    cleanup_state TEXT NOT NULL DEFAULT 'none',
    reason_code TEXT NOT NULL,
    deadline_at TEXT NOT NULL,
    quality_repairs INTEGER NOT NULL DEFAULT 0,
    revision INTEGER NOT NULL DEFAULT 0,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_tasks_state_deadline
    ON tasks(execution_state, deadline_at);

CREATE UNIQUE INDEX IF NOT EXISTS idx_tasks_graph_node
    ON tasks(graph_id, node_id)
    WHERE graph_id IS NOT NULL;

CREATE TABLE IF NOT EXISTS graph_edges (
    from_task_id TEXT NOT NULL REFERENCES tasks(id) ON DELETE CASCADE,
    to_task_id TEXT NOT NULL REFERENCES tasks(id) ON DELETE CASCADE,
    edge_kind TEXT NOT NULL,
    PRIMARY KEY (from_task_id, to_task_id, edge_kind)
);

CREATE INDEX IF NOT EXISTS idx_graph_edges_to
    ON graph_edges(to_task_id);

CREATE TABLE IF NOT EXISTS worktrees (
    id TEXT PRIMARY KEY,
    task_id TEXT NOT NULL REFERENCES tasks(id),
    repo_id TEXT NOT NULL REFERENCES repos(id),
    branch_name TEXT NOT NULL,
    root_path TEXT NOT NULL UNIQUE,
    base_oid TEXT NOT NULL,
    head_oid TEXT,
    write_locked INTEGER NOT NULL DEFAULT 0,
    cleanup_state TEXT NOT NULL DEFAULT 'none',
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS attempts (
    id TEXT PRIMARY KEY,
    task_id TEXT NOT NULL REFERENCES tasks(id),
    attempt_no INTEGER NOT NULL,
    stage TEXT NOT NULL,
    worker TEXT NOT NULL,
    deadline_at TEXT NOT NULL,
    status TEXT NOT NULL,
    failure_class TEXT,
    reason_code TEXT,
    session_id TEXT,
    started_at TEXT NOT NULL,
    ended_at TEXT,
    UNIQUE (task_id, attempt_no)
);

CREATE INDEX IF NOT EXISTS idx_attempts_status
    ON attempts(status);

CREATE TABLE IF NOT EXISTS worker_sessions (
    id TEXT PRIMARY KEY,
    task_id TEXT NOT NULL REFERENCES tasks(id),
    worker TEXT NOT NULL,
    model TEXT NOT NULL,
    worktree_id TEXT REFERENCES worktrees(id),
    external_session_id TEXT NOT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    UNIQUE (task_id, worker, external_session_id)
);

CREATE TABLE IF NOT EXISTS artifacts (
    id TEXT PRIMARY KEY,
    task_id TEXT NOT NULL REFERENCES tasks(id),
    attempt_id TEXT REFERENCES attempts(id),
    kind TEXT NOT NULL,
    rel_path TEXT NOT NULL UNIQUE,
    sha256 TEXT NOT NULL,
    byte_len INTEGER NOT NULL,
    candidate_oid TEXT,
    read_lease_count INTEGER NOT NULL DEFAULT 0,
    created_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS check_runs (
    id TEXT PRIMARY KEY,
    task_id TEXT NOT NULL REFERENCES tasks(id),
    candidate_oid TEXT NOT NULL,
    input_digest TEXT NOT NULL,
    check_id TEXT NOT NULL,
    verdict TEXT NOT NULL,
    deadline_at TEXT NOT NULL,
    evidence_artifact_id TEXT REFERENCES artifacts(id),
    created_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS review_runs (
    id TEXT PRIMARY KEY,
    task_id TEXT NOT NULL REFERENCES tasks(id),
    candidate_oid TEXT NOT NULL,
    input_digest TEXT NOT NULL,
    reviewer TEXT NOT NULL,
    verdict TEXT NOT NULL,
    deadline_at TEXT NOT NULL,
    evidence_artifact_id TEXT REFERENCES artifacts(id),
    created_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS events (
    seq INTEGER PRIMARY KEY AUTOINCREMENT,
    object_type TEXT NOT NULL,
    object_id TEXT NOT NULL,
    event_type TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    occurred_at TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_events_object_seq
    ON events(object_id, seq);

CREATE TABLE IF NOT EXISTS ledger_entries (
    seq INTEGER PRIMARY KEY AUTOINCREMENT,
    object_type TEXT NOT NULL,
    object_id TEXT NOT NULL,
    repo_id TEXT NOT NULL,
    occurred_at TEXT NOT NULL,
    channel TEXT NOT NULL,
    stage TEXT NOT NULL,
    outcome TEXT NOT NULL,
    failure_class TEXT,
    duration_ms INTEGER NOT NULL,
    input_tokens INTEGER,
    output_tokens INTEGER,
    cost_usd REAL
);

CREATE INDEX IF NOT EXISTS idx_ledger_occurred_channel
    ON ledger_entries(occurred_at, channel);

CREATE TABLE IF NOT EXISTS channel_breakers (
    channel TEXT NOT NULL,
    provider TEXT NOT NULL,
    model TEXT NOT NULL,
    state TEXT NOT NULL,
    consecutive_failures INTEGER NOT NULL DEFAULT 0,
    open_until TEXT,
    probe_lease_id TEXT,
    updated_at TEXT NOT NULL,
    PRIMARY KEY (channel, provider, model)
);

CREATE TABLE IF NOT EXISTS requests (
    tool TEXT NOT NULL,
    request_id TEXT NOT NULL,
    payload_sha256 TEXT NOT NULL,
    receipt_json TEXT NOT NULL,
    created_at TEXT NOT NULL,
    PRIMARY KEY (tool, request_id)
);

CREATE TABLE IF NOT EXISTS finalizations (
    id TEXT PRIMARY KEY,
    object_type TEXT NOT NULL,
    object_id TEXT NOT NULL,
    approved_digest TEXT NOT NULL,
    action TEXT NOT NULL,
    target_ref TEXT NOT NULL,
    old_oid TEXT NOT NULL,
    new_oid TEXT,
    phase TEXT NOT NULL,
    cleanup_state TEXT NOT NULL,
    reason_code TEXT,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS runtime_state (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS path_reservations (
    repo_id TEXT NOT NULL REFERENCES repos(id),
    normalized_path TEXT NOT NULL,
    task_id TEXT NOT NULL REFERENCES tasks(id) ON DELETE CASCADE,
    created_at TEXT NOT NULL,
    PRIMARY KEY (repo_id, normalized_path, task_id)
);

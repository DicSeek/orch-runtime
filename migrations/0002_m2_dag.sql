CREATE TABLE graphs_m2 (
    id TEXT PRIMARY KEY,
    repo_id TEXT NOT NULL REFERENCES repos(id),
    result_node_ids_json TEXT NOT NULL,
    execution_state TEXT NOT NULL,
    finalize_state TEXT NOT NULL,
    reason_code TEXT NOT NULL,
    deadline_at TEXT,
    revision INTEGER NOT NULL DEFAULT 0,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

INSERT INTO graphs_m2 (id, repo_id, result_node_ids_json, execution_state, finalize_state, reason_code, deadline_at, revision, created_at, updated_at)
SELECT id, repo_id, result_node_ids_json, execution_state, finalize_state, reason_code, deadline_at, revision, created_at, updated_at FROM graphs;

DROP TABLE graphs;
ALTER TABLE graphs_m2 RENAME TO graphs;

CREATE TABLE tasks_m2 (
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
    deadline_at TEXT,
    quality_repairs INTEGER NOT NULL DEFAULT 0,
    revision INTEGER NOT NULL DEFAULT 0,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

INSERT INTO tasks_m2 (id, repo_id, graph_id, node_id, brief_json, base_oid, candidate_oid, execution_state, finalize_state, cleanup_state, reason_code, deadline_at, quality_repairs, revision, created_at, updated_at)
SELECT id, repo_id, graph_id, node_id, brief_json, base_oid, candidate_oid, execution_state, finalize_state, cleanup_state, reason_code, deadline_at, quality_repairs, revision, created_at, updated_at FROM tasks;

DROP TABLE tasks;
ALTER TABLE tasks_m2 RENAME TO tasks;

CREATE INDEX IF NOT EXISTS idx_tasks_state_deadline
    ON tasks(execution_state, deadline_at);

CREATE UNIQUE INDEX IF NOT EXISTS idx_tasks_graph_node
    ON tasks(graph_id, node_id)
    WHERE graph_id IS NOT NULL;

ALTER TABLE worktrees ADD COLUMN read_refcount INTEGER NOT NULL DEFAULT 0;

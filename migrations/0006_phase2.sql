-- A checkout may be registered after an ad-hoc task has used it. Preserve the
-- original policy and target for that task alongside the new registry entry.
CREATE TABLE repos_phase2 (
    id TEXT PRIMARY KEY,
    root TEXT NOT NULL,
    target_ref TEXT NOT NULL,
    policy_version INTEGER NOT NULL,
    config_json TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    git_identity TEXT,
    is_adhoc INTEGER NOT NULL DEFAULT 0
);
INSERT INTO repos_phase2 (id, root, target_ref, policy_version, config_json, updated_at)
    SELECT id, root, target_ref, policy_version, config_json, updated_at FROM repos;
DROP TABLE repos;
ALTER TABLE repos_phase2 RENAME TO repos;
CREATE INDEX idx_repos_git_identity ON repos(git_identity);

ALTER TABLE tasks ADD COLUMN baseline_status TEXT;
ALTER TABLE tasks ADD COLUMN auto_merge_state TEXT;
ALTER TABLE tasks ADD COLUMN auto_merge_block_reason TEXT;
ALTER TABLE graphs ADD COLUMN auto_merge_requested INTEGER NOT NULL DEFAULT 0;
ALTER TABLE review_runs ADD COLUMN blockers_clear INTEGER NOT NULL DEFAULT 0;
ALTER TABLE finalizations ADD COLUMN remove_requested INTEGER NOT NULL DEFAULT 0;

CREATE TABLE mcp_requests (
    id TEXT PRIMARY KEY,
    request_json TEXT NOT NULL,
    response_json TEXT,
    completed_at TEXT
);

CREATE INDEX IF NOT EXISTS idx_ledger_time_seq ON ledger_entries(occurred_at, seq);
CREATE INDEX IF NOT EXISTS idx_ledger_repo_channel_time ON ledger_entries(repo_id, channel, occurred_at, seq);
CREATE INDEX IF NOT EXISTS idx_ledger_channel_time ON ledger_entries(channel, occurred_at, seq);
CREATE INDEX IF NOT EXISTS idx_ledger_object_channel ON ledger_entries(object_id, channel, seq);
CREATE INDEX IF NOT EXISTS idx_tasks_updated_repo ON tasks(updated_at, repo_id);
CREATE INDEX IF NOT EXISTS idx_attempts_started ON attempts(started_at, task_id, worker);
CREATE INDEX IF NOT EXISTS idx_reviews_created ON review_runs(created_at, task_id, reviewer);
CREATE INDEX IF NOT EXISTS idx_ledger_repo_time ON ledger_entries(repo_id, occurred_at, seq);
ALTER TABLE mcp_requests ADD COLUMN canceled INTEGER NOT NULL DEFAULT 0;

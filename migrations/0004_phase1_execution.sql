ALTER TABLE ledger_entries ADD COLUMN cached_input_tokens INTEGER;
ALTER TABLE ledger_entries ADD COLUMN reasoning_tokens INTEGER;
ALTER TABLE attempts ADD COLUMN effort TEXT;

CREATE INDEX idx_ledger_task ON ledger_entries(object_type, object_id);
CREATE INDEX idx_check_runs_task ON check_runs(task_id, created_at);

CREATE TABLE terminal_task_events (
    task_id TEXT PRIMARY KEY REFERENCES tasks(id) ON DELETE CASCADE,
    exported INTEGER NOT NULL DEFAULT 0
);

CREATE INDEX idx_terminal_task_events_pending
    ON terminal_task_events(exported) WHERE exported = 0;

INSERT INTO terminal_task_events (task_id)
SELECT id FROM tasks
WHERE execution_state IN ('ready', 'needs_brain', 'infra_exhausted', 'failed', 'timed_out', 'canceled', 'skipped')
ORDER BY updated_at, id;

CREATE TRIGGER queue_terminal_task_event
AFTER UPDATE OF execution_state ON tasks
WHEN NEW.execution_state IN ('ready', 'needs_brain', 'infra_exhausted', 'failed', 'timed_out', 'canceled', 'skipped')
 AND OLD.execution_state <> NEW.execution_state
BEGIN
    INSERT OR IGNORE INTO terminal_task_events (task_id) VALUES (NEW.id);
END;

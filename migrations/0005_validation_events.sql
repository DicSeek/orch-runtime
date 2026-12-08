ALTER TABLE tasks
ADD COLUMN validation_active INTEGER NOT NULL DEFAULT 0
CHECK (validation_active IN (0, 1));

ALTER TABLE tasks
ADD COLUMN validation_started_at TEXT
CHECK ((validation_started_at IS NOT NULL) = validation_active);

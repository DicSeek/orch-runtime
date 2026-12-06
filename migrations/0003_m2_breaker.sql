ALTER TABLE channel_breakers ADD COLUMN probe_lease_owner TEXT;
ALTER TABLE channel_breakers ADD COLUMN probe_lease_expires_at TEXT;
ALTER TABLE channel_breakers ADD COLUMN last_failure_class TEXT;

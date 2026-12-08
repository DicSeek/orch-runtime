-- Keep retired registrations for existing tasks without routing new work to them.
ALTER TABLE repos ADD COLUMN active INTEGER NOT NULL DEFAULT 1;

-- Bind queued control requests to the effective configuration that accepted them.
ALTER TABLE mcp_requests ADD COLUMN configuration_fingerprint TEXT;

-- Look up UUIDs as they could have been spelled by the old MCP entry points.
CREATE INDEX idx_requests_uuid ON requests(tool, lower(trim(replace(request_id, '-', ''), '{}')));

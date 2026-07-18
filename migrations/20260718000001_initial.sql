CREATE TABLE IF NOT EXISTS jobs (
    id TEXT PRIMARY KEY,
    idempotency_key TEXT UNIQUE,
    status TEXT NOT NULL,
    gateway TEXT NOT NULL,
    line INTEGER NOT NULL,
    transport TEXT NOT NULL,
    destination TEXT NOT NULL,
    text TEXT NOT NULL,
    response TEXT,
    error TEXT,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS jobs_status_created ON jobs(status, created_at);
CREATE INDEX IF NOT EXISTS jobs_status_updated ON jobs(status, updated_at);

CREATE TABLE IF NOT EXISTS events (
    id TEXT PRIMARY KEY,
    event_type TEXT NOT NULL,
    payload TEXT NOT NULL,
    created_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS webhook_deliveries (
    event_id TEXT NOT NULL REFERENCES events(id),
    webhook_index INTEGER NOT NULL,
    status TEXT NOT NULL DEFAULT 'pending',
    attempts INTEGER NOT NULL DEFAULT 0,
    next_attempt_at TEXT NOT NULL,
    last_error TEXT,
    PRIMARY KEY(event_id, webhook_index)
);

CREATE INDEX IF NOT EXISTS webhook_due
    ON webhook_deliveries(status, next_attempt_at);
CREATE INDEX IF NOT EXISTS events_created ON events(created_at);

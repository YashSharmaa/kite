CREATE TABLE IF NOT EXISTS steps (
    id INTEGER PRIMARY KEY, tenant TEXT NOT NULL, process TEXT NOT NULL, key TEXT NOT NULL, body TEXT NOT NULL,
    undone INTEGER NOT NULL DEFAULT 0,
    UNIQUE (tenant, process, key)
);

CREATE TABLE IF NOT EXISTS moves (
    tenant TEXT NOT NULL, process TEXT NOT NULL, object_type TEXT NOT NULL, object TEXT NOT NULL, step INTEGER NOT NULL,
    before TEXT NOT NULL, after TEXT NOT NULL,
    PRIMARY KEY (tenant, process, object_type, object, step)
) WITHOUT ROWID;

CREATE INDEX IF NOT EXISTS moves_by_step ON moves (step);

CREATE TABLE IF NOT EXISTS overrides (
    tenant TEXT NOT NULL, process TEXT NOT NULL, id TEXT NOT NULL, expires_at INTEGER NOT NULL, body TEXT NOT NULL,
    used_by TEXT, revoked TEXT,
    PRIMARY KEY (tenant, process, id)
) WITHOUT ROWID;

CREATE TABLE IF NOT EXISTS refusals (
    tenant TEXT NOT NULL, process TEXT NOT NULL, object_type TEXT NOT NULL, object TEXT NOT NULL, rule TEXT NOT NULL,
    principal TEXT NOT NULL, person TEXT NOT NULL, at INTEGER NOT NULL,
    PRIMARY KEY (tenant, process, object_type, object, rule, principal, person)
) WITHOUT ROWID;

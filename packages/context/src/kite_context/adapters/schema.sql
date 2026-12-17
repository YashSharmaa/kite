CREATE TABLE IF NOT EXISTS watches (
    tenant TEXT, id TEXT, context TEXT NOT NULL, until INTEGER NOT NULL, look_at INTEGER, changes_at INTEGER,
    checked_at INTEGER, verdict TEXT NOT NULL, told INTEGER NOT NULL, now TEXT, at INTEGER NOT NULL, body TEXT NOT NULL,
    PRIMARY KEY (tenant, id)
) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS watches_due ON watches (tenant, look_at) WHERE look_at IS NOT NULL;
CREATE INDEX IF NOT EXISTS watches_until ON watches (tenant, until);
CREATE TABLE IF NOT EXISTS reliances (
    tenant TEXT, kind TEXT, key TEXT, ask TEXT, watch TEXT, version TEXT,
    PRIMARY KEY (tenant, kind, key, ask, watch, version)
) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS reliances_by_watch ON reliances (tenant, watch);
CREATE TABLE IF NOT EXISTS shelf (
    tenant TEXT, context TEXT, until INTEGER NOT NULL, PRIMARY KEY (tenant, context)
) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS shelf_until ON shelf (tenant, until);
CREATE TABLE IF NOT EXISTS about (
    tenant TEXT, thing TEXT, id TEXT, PRIMARY KEY (tenant, thing, id)
) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS about_by_id ON about (tenant, id);
CREATE TABLE IF NOT EXISTS notices (number INTEGER PRIMARY KEY AUTOINCREMENT, tenant TEXT NOT NULL, body TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS positions (
    tenant TEXT, source TEXT, position TEXT NOT NULL, lease INTEGER NOT NULL, PRIMARY KEY (tenant, source)
) WITHOUT ROWID;

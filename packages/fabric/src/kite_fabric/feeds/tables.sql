CREATE TABLE IF NOT EXISTS feed_places (
    tenant TEXT, feed TEXT, name TEXT, source TEXT NOT NULL, position TEXT NOT NULL, holder TEXT NOT NULL,
    until INTEGER NOT NULL, again_at INTEGER, whole_at INTEGER, at INTEGER, failures INTEGER NOT NULL,
    problem TEXT NOT NULL, done INTEGER NOT NULL, refused INTEGER NOT NULL, lost INTEGER NOT NULL, lag_s REAL,
    PRIMARY KEY (tenant, feed, name)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS feed_texts (
    tenant TEXT, id TEXT, feed TEXT NOT NULL, source TEXT NOT NULL, thread TEXT, version TEXT NOT NULL,
    modified INTEGER NOT NULL, seen INTEGER NOT NULL, changed INTEGER NOT NULL, body TEXT, unread INTEGER NOT NULL,
    told INTEGER NOT NULL, known INTEGER NOT NULL, PRIMARY KEY (tenant, id)
) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS feed_texts_untold ON feed_texts (tenant, feed, changed) WHERE told = 0;
CREATE INDEX IF NOT EXISTS feed_texts_by_feed ON feed_texts (tenant, feed, seen);
CREATE INDEX IF NOT EXISTS feed_texts_by_source ON feed_texts (tenant, source, id);
CREATE INDEX IF NOT EXISTS feed_texts_by_thread ON feed_texts (tenant, thread, id) WHERE thread IS NOT NULL;
CREATE TABLE IF NOT EXISTS feed_about (
    tenant TEXT, record TEXT, id TEXT, PRIMARY KEY (tenant, record, id)
) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS feed_about_by_id ON feed_about (tenant, id);
CREATE TABLE IF NOT EXISTS feed_queries (
    tenant TEXT, id TEXT, source TEXT NOT NULL, body TEXT NOT NULL, runs INTEGER NOT NULL, people INTEGER NOT NULL,
    first INTEGER NOT NULL, last INTEGER NOT NULL, PRIMARY KEY (tenant, id)
) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS feed_queries_by_runs ON feed_queries (tenant, runs);
CREATE INDEX IF NOT EXISTS feed_queries_by_last ON feed_queries (tenant, last);
CREATE TABLE IF NOT EXISTS feed_askers (
    tenant TEXT, query TEXT, person TEXT, runs INTEGER NOT NULL, total INTEGER NOT NULL, first INTEGER NOT NULL,
    last INTEGER NOT NULL, PRIMARY KEY (tenant, query, person)
) WITHOUT ROWID;

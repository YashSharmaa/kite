-- Names that many rows repeat: tenants and entity types.
CREATE TABLE IF NOT EXISTS names (id INTEGER PRIMARY KEY, text TEXT NOT NULL UNIQUE);
-- What the bodies below have in common, so that each is stored without it. Fixed when the file is created.
CREATE TABLE IF NOT EXISTS dictionary (data BLOB NOT NULL);
CREATE TABLE IF NOT EXISTS revisions (tenant INTEGER PRIMARY KEY, revision INTEGER NOT NULL);

CREATE TABLE IF NOT EXISTS events (
    tenant INTEGER NOT NULL, seq INTEGER NOT NULL, hash BLOB NOT NULL, body BLOB NOT NULL, PRIMARY KEY (tenant, seq)
) WITHOUT ROWID;

-- Not in the events: the records themselves, the blocks they are found by, and the limits they ran into.
CREATE TABLE IF NOT EXISTS records (
    rid INTEGER PRIMARY KEY, tenant INTEGER NOT NULL, source TEXT NOT NULL, id TEXT NOT NULL,
    entity INTEGER, -- the first record of the entity it belongs to
    changed INTEGER NOT NULL, -- the revision in which it, or what connects it to others, last changed
    type INTEGER NOT NULL, typed INTEGER NOT NULL, -- the entity type, and the last event when it was given
    model INTEGER, observed INTEGER NOT NULL, keys BLOB NOT NULL, body BLOB NOT NULL,
    UNIQUE (tenant, source, id)
);
CREATE INDEX IF NOT EXISTS records_entity ON records (entity);
CREATE INDEX IF NOT EXISTS records_type ON records (tenant, type, model);
CREATE INDEX IF NOT EXISTS records_typed ON records (tenant, typed);
CREATE TABLE IF NOT EXISTS blocks (
    tenant INTEGER NOT NULL, key INTEGER NOT NULL, rid INTEGER NOT NULL, PRIMARY KEY (tenant, key, rid)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS limits (
    tenant INTEGER NOT NULL, kind TEXT NOT NULL, rule TEXT NOT NULL, value TEXT NOT NULL, size INTEGER NOT NULL,
    skipped INTEGER NOT NULL, last_at TEXT NOT NULL, PRIMARY KEY (tenant, kind, rule, value)
) WITHOUT ROWID;
-- Values that say nothing because too many people hold them, by the key that their records are found by.
CREATE TABLE IF NOT EXISTS commons (
    tenant INTEGER NOT NULL, key INTEGER NOT NULL, feature TEXT NOT NULL, source TEXT NOT NULL,
    until INTEGER, -- the number of records in the source from which on it has to be counted again
    PRIMARY KEY (tenant, key)
) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS commons_due ON commons (tenant, source, until) WHERE until IS NOT NULL;
CREATE TABLE IF NOT EXISTS sources (
    tenant INTEGER NOT NULL, type INTEGER NOT NULL, source TEXT NOT NULL, records INTEGER NOT NULL,
    PRIMARY KEY (tenant, type, source)
) WITHOUT ROWID;

-- The last number given to a record. Loads take theirs at the start, and are stored in pieces beside others who write.
CREATE TABLE IF NOT EXISTS numbers (last INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS loads (
    tenant INTEGER PRIMARY KEY, since INTEGER NOT NULL, ends INTEGER, records INTEGER NOT NULL,
    stored INTEGER NOT NULL DEFAULT 0
);
-- What others changed while somebody loads.
CREATE TABLE IF NOT EXISTS changes (
    tenant INTEGER NOT NULL, revision INTEGER NOT NULL, rids BLOB NOT NULL, PRIMARY KEY (tenant, revision)
) WITHOUT ROWID;

-- Keys whose records, up to a number, still have to be marked as waiting to be matched again.
CREATE TABLE IF NOT EXISTS stale (
    tenant INTEGER NOT NULL, key INTEGER NOT NULL, after INTEGER NOT NULL, upto INTEGER NOT NULL,
    PRIMARY KEY (tenant, key)
) WITHOUT ROWID;

-- Everything below is folded from the events.
CREATE TABLE IF NOT EXISTS entities (
    birth INTEGER PRIMARY KEY, tenant INTEGER NOT NULL, id TEXT NOT NULL, type INTEGER NOT NULL,
    version INTEGER NOT NULL, confidence REAL NOT NULL, waiting INTEGER NOT NULL, since TEXT NOT NULL,
    UNIQUE (tenant, id)
);
CREATE TABLE IF NOT EXISTS matches (
    tenant INTEGER NOT NULL, low INTEGER NOT NULL, high INTEGER NOT NULL, probability REAL NOT NULL,
    refused INTEGER NOT NULL, seq INTEGER NOT NULL, type INTEGER, -- only when it is a question for a steward
    rank INTEGER, -- while the question is open: minus the pairs of records that the answer decides
    PRIMARY KEY (tenant, low, high)
) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS matches_high ON matches (tenant, high);
CREATE INDEX IF NOT EXISTS matches_open ON matches (tenant, rank, probability, low, high)
    WHERE rank IS NOT NULL;
CREATE INDEX IF NOT EXISTS matches_open_by_type ON matches (tenant, type, rank, probability, low, high)
    WHERE rank IS NOT NULL;
CREATE TABLE IF NOT EXISTS rulings (
    tenant INTEGER NOT NULL, rid INTEGER NOT NULL, seq INTEGER NOT NULL, side INTEGER NOT NULL, same INTEGER NOT NULL,
    PRIMARY KEY (tenant, rid, seq)
) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS rulings_seq ON rulings (tenant, seq, side);
CREATE TABLE IF NOT EXISTS entity_events (
    entity INTEGER NOT NULL, seq INTEGER NOT NULL, PRIMARY KEY (entity, seq)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS crosswalk (
    tenant INTEGER NOT NULL, seq INTEGER NOT NULL, rid INTEGER NOT NULL, entity INTEGER NOT NULL, at INTEGER NOT NULL,
    PRIMARY KEY (tenant, seq, rid)
) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS crosswalk_record ON crosswalk (tenant, rid);

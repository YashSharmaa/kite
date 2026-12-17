CREATE TABLE IF NOT EXISTS happenings (
    tenant TEXT, id TEXT, kind TEXT NOT NULL, name TEXT NOT NULL, about TEXT NOT NULL, at INTEGER NOT NULL,
    body TEXT NOT NULL, PRIMARY KEY (tenant, id)
) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS happenings_by_time ON happenings (tenant, kind, at);
CREATE TABLE IF NOT EXISTS states (
    tenant TEXT, kind TEXT, name TEXT, about TEXT, at INTEGER NOT NULL, happening TEXT NOT NULL,
    PRIMARY KEY (tenant, kind, name, about)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS timers (
    tenant TEXT, rule TEXT, happening TEXT, step INTEGER, due INTEGER NOT NULL,
    PRIMARY KEY (tenant, rule, happening, step)
) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS timers_by_due ON timers (tenant, due);
CREATE TABLE IF NOT EXISTS notices (
    tenant TEXT, cause TEXT, person TEXT, way TEXT, pile TEXT NOT NULL, due INTEGER NOT NULL, letter TEXT,
    acknowledged INTEGER, body TEXT NOT NULL, PRIMARY KEY (tenant, cause, person, way)
) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS notices_waiting ON notices (tenant, due) WHERE letter IS NULL;
CREATE INDEX IF NOT EXISTS notices_first ON notices (tenant, due)
    WHERE letter IS NULL AND pile >= 'rule always/' AND pile < 'rule always0';
CREATE INDEX IF NOT EXISTS notices_by_letter ON notices (tenant, letter);
CREATE TABLE IF NOT EXISTS letters (
    tenant TEXT, id TEXT, person TEXT NOT NULL, pile TEXT NOT NULL, state TEXT NOT NULL, due INTEGER NOT NULL,
    channel TEXT, fence INTEGER NOT NULL, attempts INTEGER NOT NULL DEFAULT 0, at INTEGER, ref TEXT, problem TEXT,
    opened INTEGER, PRIMARY KEY (tenant, id)
) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS letters_open ON letters (tenant, due) WHERE state IN ('sending', 'waiting');
CREATE INDEX IF NOT EXISTS letters_first ON letters (tenant, due)
    WHERE state IN ('sending', 'waiting') AND pile >= 'rule always/' AND pile < 'rule always0';
CREATE INDEX IF NOT EXISTS letters_by_person ON letters (tenant, person, pile, at);
-- Events of tenants that the copy which read them does not serve.
CREATE TABLE IF NOT EXISTS parked (
    tenant TEXT, id TEXT, at INTEGER NOT NULL, body TEXT NOT NULL, PRIMARY KEY (tenant, id)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS profiles (
    tenant TEXT, person TEXT, body TEXT NOT NULL, PRIMARY KEY (tenant, person)
) WITHOUT ROWID;
-- `at` is the hour it has now, `asked` the one it was announced for; a plan moves the first.
CREATE TABLE IF NOT EXISTS contacts (
    tenant TEXT, id TEXT, person TEXT NOT NULL, message TEXT NOT NULL, channel TEXT NOT NULL, at INTEGER NOT NULL,
    language TEXT, address TEXT, system TEXT, list TEXT, asked INTEGER NOT NULL, owner TEXT NOT NULL, by TEXT NOT NULL,
    round TEXT NOT NULL, state TEXT NOT NULL DEFAULT 'planned', revision INTEGER NOT NULL DEFAULT 0, decision TEXT,
    shown TEXT NOT NULL DEFAULT 'planned', sent INTEGER, reached INTEGER NOT NULL DEFAULT 0, PRIMARY KEY (tenant, id)
) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS contacts_by_person ON contacts (tenant, person, at);
CREATE INDEX IF NOT EXISTS contacts_open ON contacts (tenant, message, at)
    WHERE state IN ('planned', 'held', 'covered');
CREATE INDEX IF NOT EXISTS contacts_undecided ON contacts (tenant, id) WHERE decision IS NULL;
-- One for each contact and tool that has ever had to be told something. `audience`: whom the tool means by it.
CREATE TABLE IF NOT EXISTS errands (
    tenant TEXT, contact TEXT, system TEXT, audience TEXT NOT NULL, want TEXT NOT NULL, told TEXT NOT NULL,
    first TEXT NOT NULL, under TEXT NOT NULL, refused TEXT, due INTEGER NOT NULL, lease INTEGER NOT NULL DEFAULT 0, turn INTEGER NOT NULL,
    state TEXT NOT NULL, attempts INTEGER NOT NULL DEFAULT 0, about TEXT NOT NULL, recall TEXT, erased TEXT,
    PRIMARY KEY (tenant, contact, system)
) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS errands_open ON errands (tenant, due) WHERE state IN ('waiting', 'asked', 'watched');
CREATE INDEX IF NOT EXISTS errands_by_audience ON errands (tenant, system, audience);
CREATE INDEX IF NOT EXISTS errands_lanes ON errands (tenant, system, due)
    WHERE state IN ('waiting', 'asked', 'watched');
-- Audiences that are described and not listed: who asked and for whom until they are taken in, and the size told.
CREATE TABLE IF NOT EXISTS audiences (
    tenant TEXT, message TEXT, list TEXT, wish TEXT, size TEXT, least INTEGER NOT NULL, turn INTEGER NOT NULL DEFAULT 0,
    at INTEGER NOT NULL, lease INTEGER NOT NULL DEFAULT 0, problem TEXT, PRIMARY KEY (tenant, message, list)
) WITHOUT ROWID;
-- Whose audience it is, whether or not anybody is in it.
CREATE TABLE IF NOT EXISTS lists (
    tenant TEXT, message TEXT, list TEXT, owner TEXT NOT NULL, by TEXT NOT NULL, PRIMARY KEY (tenant, message, list)
) WITHOUT ROWID;
INSERT OR IGNORE INTO lists SELECT DISTINCT tenant, message, list, owner, by FROM contacts WHERE list IS NOT NULL;
CREATE TABLE IF NOT EXISTS stops (
    tenant TEXT, message TEXT, list TEXT, by TEXT NOT NULL, at INTEGER NOT NULL, each INTEGER NOT NULL,
    PRIMARY KEY (tenant, message, list)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS plans (
    tenant TEXT, person TEXT, digest TEXT, body TEXT NOT NULL, PRIMARY KEY (tenant, person, digest)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS erasures (
    tenant TEXT, id TEXT, pseudonyms TEXT NOT NULL, what TEXT NOT NULL, count INTEGER NOT NULL, at INTEGER NOT NULL,
    digest TEXT NOT NULL, PRIMARY KEY (tenant, id)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS refreshes (tenant TEXT PRIMARY KEY, at INTEGER NOT NULL) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS positions (
    tenant TEXT, source TEXT, position INTEGER NOT NULL, lease INTEGER NOT NULL, PRIMARY KEY (tenant, source)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS secrets (
    tenant TEXT, name TEXT, value BLOB NOT NULL, PRIMARY KEY (tenant, name)
) WITHOUT ROWID;

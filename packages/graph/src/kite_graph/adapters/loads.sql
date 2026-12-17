CREATE TABLE IF NOT EXISTS loads (
    tenant TEXT, id TEXT, wanted TEXT NOT NULL, status TEXT NOT NULL, by TEXT NOT NULL, created INTEGER NOT NULL,
    ended INTEGER, cleared INTEGER NOT NULL DEFAULT 0, secret BLOB, PRIMARY KEY (tenant, id)
);
CREATE UNIQUE INDEX IF NOT EXISTS loads_open ON loads (tenant, wanted) WHERE ended IS NULL;
CREATE INDEX IF NOT EXISTS loads_latest ON loads (tenant, created);
CREATE TABLE IF NOT EXISTS load_tables (
    tenant TEXT, load TEXT, nr INTEGER, name TEXT NOT NULL, status TEXT NOT NULL, body TEXT NOT NULL,
    PRIMARY KEY (tenant, load, nr)
);
CREATE TABLE IF NOT EXISTS load_pieces (
    tenant TEXT, load TEXT, nr INTEGER, name TEXT NOT NULL, kind TEXT NOT NULL, body TEXT NOT NULL,
    waits INTEGER NOT NULL, holder TEXT, until INTEGER NOT NULL DEFAULT 0, tries INTEGER NOT NULL DEFAULT 0,
    result TEXT, PRIMARY KEY (tenant, load, nr)
);
CREATE INDEX IF NOT EXISTS load_pieces_due ON load_pieces (tenant, load, until) WHERE result IS NULL AND waits = 0;
CREATE TABLE IF NOT EXISTS load_order (
    tenant TEXT, load TEXT, before INTEGER, nr INTEGER, PRIMARY KEY (tenant, load, before, nr)
);

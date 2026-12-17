CREATE TABLE IF NOT EXISTS actions (
    tenant TEXT NOT NULL, id TEXT NOT NULL, state TEXT NOT NULL, type TEXT NOT NULL, digest TEXT, object TEXT NOT NULL,
    requester TEXT NOT NULL, -- the person behind the request, where one is known
    loss REAL NOT NULL DEFAULT 0, begun REAL, fence INTEGER NOT NULL DEFAULT 0,
    model TEXT, due REAL, -- of the forecast: the causal model it comes from, and when it can be checked
    body TEXT NOT NULL, PRIMARY KEY (tenant, id)
) WITHOUT ROWID;

CREATE INDEX IF NOT EXISTS actions_by_type ON actions (tenant, type, state);
DROP INDEX IF EXISTS actions_open; -- of earlier versions
CREATE INDEX IF NOT EXISTS actions_unsettled ON actions (tenant, id)
    WHERE state IN ('checking', 'proposed', 'approved', 'executing', 'compensating', 'stuck');

CREATE INDEX IF NOT EXISTS actions_by_model ON actions (tenant, model) WHERE model IS NOT NULL;
CREATE INDEX IF NOT EXISTS actions_due ON actions (tenant, due) WHERE state = 'committed' AND due IS NOT NULL;

CREATE TABLE IF NOT EXISTS entries (
    seq INTEGER PRIMARY KEY AUTOINCREMENT, tenant TEXT NOT NULL, action TEXT NOT NULL, key TEXT NOT NULL,
    step TEXT NOT NULL, at REAL NOT NULL, body TEXT NOT NULL, delivered INTEGER NOT NULL DEFAULT 0,
    UNIQUE (tenant, action, key)
);

CREATE INDEX IF NOT EXISTS entries_waiting ON entries (tenant, seq) WHERE NOT delivered;

-- Whom and what actions name: ids of records and entities, or the marks that an erasure put in their place.
CREATE TABLE IF NOT EXISTS names (
    tenant TEXT NOT NULL, name TEXT NOT NULL, action TEXT NOT NULL, PRIMARY KEY (tenant, name, action)
) WITHOUT ROWID;

CREATE INDEX IF NOT EXISTS names_by_action ON names (tenant, action);

-- What an action does that may be done only once.
CREATE TABLE IF NOT EXISTS intents (
    tenant TEXT NOT NULL, key TEXT NOT NULL, action TEXT NOT NULL, PRIMARY KEY (tenant, key)
) WITHOUT ROWID;

CREATE INDEX IF NOT EXISTS intents_by_action ON intents (tenant, action);

CREATE TABLE IF NOT EXISTS locks (
    tenant TEXT NOT NULL, name TEXT NOT NULL, action TEXT NOT NULL, PRIMARY KEY (tenant, name)
) WITHOUT ROWID;

CREATE TABLE IF NOT EXISTS approvals (
    seq INTEGER PRIMARY KEY, tenant TEXT NOT NULL, action TEXT NOT NULL, digest TEXT NOT NULL, body TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS approvals_by_case ON approvals (tenant, action, digest);

-- `until` is when others may take over, and NULL once the work is done.
CREATE TABLE IF NOT EXISTS runs (
    tenant TEXT NOT NULL, id TEXT NOT NULL, fence INTEGER NOT NULL, until REAL, PRIMARY KEY (tenant, id)
) WITHOUT ROWID;

CREATE INDEX IF NOT EXISTS runs_unfinished ON runs (tenant, until) WHERE until IS NOT NULL;

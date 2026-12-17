-- works with: 1
DO $$ BEGIN
    IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'kite_app') THEN
        RAISE EXCEPTION 'create the role kite_app first; the application signs in as a member of it';
    END IF;
END $$;

CREATE SCHEMA IF NOT EXISTS kite;
REVOKE ALL ON SCHEMA kite FROM PUBLIC;
GRANT USAGE ON SCHEMA kite TO kite_app;

-- `works_with` is the oldest release of the schema whose code still runs on this one.
CREATE TABLE kite.migrations (
    version int PRIMARY KEY, works_with int NOT NULL, applied_at timestamptz NOT NULL DEFAULT now()
);
GRANT SELECT ON kite.migrations TO kite_app;

CREATE TABLE kite.tenants (id int GENERATED ALWAYS AS IDENTITY PRIMARY KEY, name text COLLATE "C" NOT NULL UNIQUE);

-- Ties a transaction to one tenant, the only one whose rows it can then see. A number that another tenant has now, as
-- after a restore, is refused.
CREATE FUNCTION kite.enter(tenant text, known int, register boolean) RETURNS int
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
DECLARE found int;
BEGIN
    SELECT t.id INTO found FROM kite.tenants t WHERE t.name = tenant;
    IF found IS NULL AND register THEN
        INSERT INTO kite.tenants (name) VALUES (tenant) ON CONFLICT DO NOTHING;
        SELECT t.id INTO found FROM kite.tenants t WHERE t.name = tenant;
    END IF;
    IF known IS NOT NULL AND known IS DISTINCT FROM found THEN
        RAISE EXCEPTION 'the tenant has another number' USING ERRCODE = 'KT001';
    END IF;
    PERFORM set_config('kite.tenant', coalesce(found::text, ''), true);
    RETURN found;
END $$;
REVOKE ALL ON FUNCTION kite.enter FROM PUBLIC;
GRANT EXECUTE ON FUNCTION kite.enter TO kite_app;

-- Identity. `rid` counts the records of a tenant in order of arrival; an entity goes by the `rid` of its first record.
CREATE TABLE kite.identity_dictionary (id int PRIMARY KEY DEFAULT 1 CHECK (id = 1), data bytea NOT NULL);
GRANT SELECT, INSERT ON kite.identity_dictionary TO kite_app;

CREATE TABLE kite.identity_heads (
    tenant int PRIMARY KEY, seq bigint NOT NULL, hash bytea NOT NULL, records int NOT NULL
);
CREATE TABLE kite.identity_types (tenant int, id int, name text COLLATE "C" NOT NULL, PRIMARY KEY (tenant, id));
CREATE TABLE kite.identity_events (
    seq bigint, tenant int, hash bytea NOT NULL, body bytea NOT NULL, PRIMARY KEY (tenant, seq)
) PARTITION BY HASH (seq);
CREATE TABLE kite.identity_records (
    tenant int, rid int, entity int, source text COLLATE "C" NOT NULL, id text COLLATE "C" NOT NULL,
    keys bytea NOT NULL, body bytea NOT NULL, PRIMARY KEY (tenant, rid), UNIQUE (tenant, source, id)
);
CREATE INDEX identity_records_entity ON kite.identity_records (tenant, entity, rid);
CREATE TABLE kite.identity_blocks (
    key bigint, tenant int, rid int, PRIMARY KEY (key, tenant, rid)
) PARTITION BY HASH (key);
CREATE TABLE kite.identity_limits (
    tenant int, digest bytea, kind text COLLATE "C" NOT NULL, rule text COLLATE "C", value text COLLATE "C" NOT NULL,
    size int NOT NULL, skipped bigint NOT NULL, last_at timestamptz NOT NULL,
    place int NOT NULL GENERATED ALWAYS AS (
        CASE WHEN kind = 'component' THEN 0 WHEN rule = 'identifier' THEN 1 ELSE 2 END) STORED,
    PRIMARY KEY (tenant, digest)
);
CREATE INDEX identity_limits_by_weight ON kite.identity_limits (tenant, place, (-skipped), digest);

-- From here on folded from the events.
CREATE TABLE kite.identity_entities (
    tenant int, birth int, type int NOT NULL, version int NOT NULL, confidence float8 NOT NULL,
    since timestamptz NOT NULL, id text COLLATE "C" NOT NULL, status text COLLATE "C" NOT NULL,
    PRIMARY KEY (tenant, birth), UNIQUE (tenant, id)
);
-- `type` is set on a question for a steward; `rank`, while it is open, is minus the records in the two entities.
CREATE TABLE kite.identity_matches (
    tenant int, low int, high int, type int, rank int, seq bigint NOT NULL, probability float8 NOT NULL,
    PRIMARY KEY (tenant, low, high)
);
CREATE INDEX identity_matches_high ON kite.identity_matches (tenant, high);
CREATE INDEX identity_matches_open ON kite.identity_matches (tenant, probability, rank, low, high)
    WHERE rank IS NOT NULL;
CREATE INDEX identity_matches_open_by_type ON kite.identity_matches (tenant, type, probability, rank, low, high)
    WHERE rank IS NOT NULL;
CREATE TABLE kite.identity_rulings (
    tenant int, low int, high int, seq bigint NOT NULL, same boolean NOT NULL, PRIMARY KEY (tenant, low, high)
);
CREATE INDEX identity_rulings_high ON kite.identity_rulings (tenant, high);
CREATE TABLE kite.identity_entity_events (tenant int, entity int, seq bigint, PRIMARY KEY (tenant, entity, seq));
CREATE TABLE kite.identity_crosswalk (
    tenant int, rid int, seq bigint, entity int NOT NULL, at timestamptz NOT NULL, PRIMARY KEY (tenant, seq, rid)
);

-- Guarded steps of processes.
CREATE TABLE kite.guard_steps (
    tenant int NOT NULL, id bigint GENERATED ALWAYS AS IDENTITY, process text COLLATE "C" NOT NULL,
    key text COLLATE "C" NOT NULL, body text NOT NULL, undone boolean NOT NULL DEFAULT false,
    PRIMARY KEY (tenant, id), UNIQUE (tenant, process, key)
);
CREATE TABLE kite.guard_moves (
    tenant int, process text COLLATE "C", object_type text COLLATE "C", object text COLLATE "C", step bigint,
    before text NOT NULL, after text NOT NULL, PRIMARY KEY (tenant, process, object_type, object, step)
);
CREATE INDEX guard_moves_by_step ON kite.guard_moves (tenant, step);
CREATE TABLE kite.guard_overrides (
    tenant int, process text COLLATE "C", id text COLLATE "C", expires_at timestamptz NOT NULL, body text NOT NULL,
    used_by text COLLATE "C", revoked text, PRIMARY KEY (tenant, process, id)
);
CREATE TABLE kite.guard_refusals (
    tenant int, process text COLLATE "C", object_type text COLLATE "C", object text COLLATE "C", rule text COLLATE "C",
    principal text COLLATE "C", person text COLLATE "C", at timestamptz NOT NULL,
    PRIMARY KEY (tenant, process, object_type, object, rule, principal, person)
);

-- Actions on other systems.
CREATE TABLE kite.actions (
    tenant int, id text COLLATE "C", state text COLLATE "C" NOT NULL, type text COLLATE "C" NOT NULL,
    digest text COLLATE "C", object text COLLATE "C" NOT NULL, requester text COLLATE "C" NOT NULL,
    intent text COLLATE "C", loss float8 NOT NULL DEFAULT 0, begun timestamptz, fence int NOT NULL DEFAULT 0,
    model text COLLATE "C", due timestamptz, body text NOT NULL, PRIMARY KEY (tenant, id)
);
CREATE UNIQUE INDEX actions_by_intent ON kite.actions (tenant, intent) WHERE intent IS NOT NULL;
CREATE INDEX actions_by_type ON kite.actions (tenant, type, state);
CREATE INDEX actions_unsettled ON kite.actions (tenant, id)
    WHERE state IN ('proposed', 'executing', 'compensating', 'stuck');
CREATE INDEX actions_by_model ON kite.actions (tenant, model);
CREATE INDEX actions_due ON kite.actions (tenant, due) WHERE state = 'committed' AND due IS NOT NULL;
CREATE TABLE kite.action_entries (
    tenant int NOT NULL, seq bigint GENERATED ALWAYS AS IDENTITY, action text COLLATE "C" NOT NULL,
    key text COLLATE "C" NOT NULL, step text COLLATE "C" NOT NULL, outcome text COLLATE "C" NOT NULL,
    at timestamptz NOT NULL, body text NOT NULL, delivered boolean NOT NULL DEFAULT false,
    PRIMARY KEY (tenant, seq), UNIQUE (tenant, action, key)
);
CREATE INDEX action_entries_waiting ON kite.action_entries (tenant, seq) WHERE NOT delivered;
CREATE INDEX action_entries_undone ON kite.action_entries (tenant, at) WHERE step = 'undo';
CREATE TABLE kite.action_locks (
    tenant int, name text COLLATE "C", action text COLLATE "C" NOT NULL, PRIMARY KEY (tenant, name)
);
CREATE INDEX action_locks_by_action ON kite.action_locks (tenant, action);
CREATE TABLE kite.approvals (
    tenant int NOT NULL, seq bigint GENERATED ALWAYS AS IDENTITY, action text COLLATE "C" NOT NULL,
    digest text COLLATE "C" NOT NULL, body text NOT NULL, PRIMARY KEY (tenant, seq)
);
CREATE INDEX approvals_by_case ON kite.approvals (tenant, action, digest, seq);
-- `until` is when others may take over, and NULL once the work is done.
CREATE TABLE kite.runs (
    tenant int, id text COLLATE "C", fence int NOT NULL, until timestamptz, PRIMARY KEY (tenant, id)
);
CREATE INDEX runs_unfinished ON kite.runs (tenant, until) WHERE until IS NOT NULL;

DO $$
DECLARE
    name text;
    granted text;
BEGIN
    FOREACH name IN ARRAY ARRAY['identity_events', 'identity_blocks'] LOOP
        FOR part IN 0..15 LOOP
            EXECUTE format('CREATE TABLE kite.%I PARTITION OF kite.%I FOR VALUES WITH (MODULUS 16, REMAINDER %s)
                WITH (autovacuum_vacuum_insert_scale_factor = 0.05)', name || '_' || part, name, part);
        END LOOP;
    END LOOP;
    -- What has happened can be added to and read, never changed.
    FOR name, granted IN VALUES
        ('identity_heads', 'SELECT, INSERT, UPDATE'), ('identity_types', 'SELECT, INSERT'),
        ('identity_events', 'SELECT, INSERT'), ('identity_records', 'SELECT, INSERT, UPDATE'),
        ('identity_blocks', 'SELECT, INSERT, DELETE'), ('identity_limits', 'SELECT, INSERT, UPDATE'),
        ('identity_entities', 'SELECT, INSERT, UPDATE, DELETE'), ('identity_matches', 'SELECT, INSERT, UPDATE, DELETE'),
        ('identity_rulings', 'SELECT, INSERT, UPDATE, DELETE'), ('identity_entity_events', 'SELECT, INSERT, DELETE'),
        ('identity_crosswalk', 'SELECT, INSERT, DELETE'), ('guard_steps', 'SELECT, INSERT, UPDATE (body, undone)'),
        ('guard_moves', 'SELECT, INSERT, DELETE'), ('guard_overrides', 'SELECT, INSERT, UPDATE (used_by, revoked)'),
        ('guard_refusals', 'SELECT, INSERT, UPDATE (at)'), ('actions', 'SELECT, INSERT, UPDATE'),
        ('action_entries', 'SELECT, INSERT, UPDATE (delivered)'), ('action_locks', 'SELECT, INSERT, DELETE'),
        ('approvals', 'SELECT, INSERT'), ('runs', 'SELECT, INSERT, UPDATE')
    LOOP
        EXECUTE format('GRANT %s ON kite.%I TO kite_app', granted, name);
        EXECUTE format('ALTER TABLE kite.%I ENABLE ROW LEVEL SECURITY', name);
        EXECUTE format('CREATE POLICY one_tenant ON kite.%I TO kite_app
            USING (tenant = nullif(current_setting(''kite.tenant'', true), '''')::int)', name);
    END LOOP;
END $$;

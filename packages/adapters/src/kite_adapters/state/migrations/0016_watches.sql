-- works with: 12
-- Who is told when something a context relied on changes, and which kept context is about whom.
CREATE TABLE kite.watches (
    tenant int, id text COLLATE "C", context text COLLATE "C" NOT NULL, until timestamptz NOT NULL, look_at timestamptz,
    changes_at timestamptz, checked_at timestamptz, verdict text COLLATE "C" NOT NULL, told boolean NOT NULL, now text COLLATE "C", at timestamptz NOT NULL,
    body text NOT NULL, PRIMARY KEY (tenant, id)
);
CREATE INDEX watches_due ON kite.watches (tenant, look_at) WHERE look_at IS NOT NULL;
CREATE INDEX watches_until ON kite.watches (tenant, until);
CREATE TABLE kite.watch_reliances (
    tenant int, kind text COLLATE "C", key text COLLATE "C", ask text COLLATE "C", watch text COLLATE "C",
    version text COLLATE "C", PRIMARY KEY (tenant, kind, key, ask, watch, version)
);
CREATE INDEX watch_reliances_by_watch ON kite.watch_reliances (tenant, watch);
CREATE TABLE kite.context_shelf (
    tenant int, context text COLLATE "C", until timestamptz NOT NULL, PRIMARY KEY (tenant, context)
);
CREATE INDEX context_shelf_until ON kite.context_shelf (tenant, until);
CREATE TABLE kite.context_about (
    tenant int, thing text COLLATE "C", id text COLLATE "C", PRIMARY KEY (tenant, thing, id)
);
CREATE INDEX context_about_by_id ON kite.context_about (tenant, id);
-- What a holder has to be told, until it is published.
CREATE TABLE kite.watch_notices (
    tenant int, number bigint GENERATED ALWAYS AS IDENTITY, body text NOT NULL, PRIMARY KEY (tenant, number)
);
-- Where one copy goes on reading for all; `lease` is when another may.
CREATE TABLE kite.watch_positions (
    tenant int, source text COLLATE "C", position text NOT NULL, lease timestamptz NOT NULL, PRIMARY KEY (tenant, source)
);
DO $$
DECLARE name text;
BEGIN
    FOREACH name IN ARRAY ARRAY[
        'watches', 'watch_reliances', 'context_shelf', 'context_about', 'watch_notices',
        'watch_positions'] LOOP
        EXECUTE format('GRANT SELECT, INSERT, UPDATE, DELETE ON kite.%I TO kite_app', name);
        EXECUTE format('ALTER TABLE kite.%I ENABLE ROW LEVEL SECURITY', name);
        EXECUTE format('CREATE POLICY one_tenant ON kite.%I TO kite_app
            USING (tenant = nullif(current_setting(''kite.tenant'', true), '''')::int)', name);
    END LOOP;
END $$;

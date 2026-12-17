-- works with: 26
-- What is being loaded, in pieces that any copy takes. `until` is when another copy may take a piece over.
CREATE TABLE kite.loads (
    tenant int, id text COLLATE "C", wanted text COLLATE "C" NOT NULL, status text COLLATE "C" NOT NULL,
    by text NOT NULL, created timestamptz NOT NULL, ended timestamptz, cleared boolean NOT NULL DEFAULT false,
    secret bytea, PRIMARY KEY (tenant, id)
);
CREATE UNIQUE INDEX loads_open ON kite.loads (tenant, wanted) WHERE ended IS NULL;
CREATE INDEX loads_latest ON kite.loads (tenant, created);
CREATE INDEX loads_uncleared ON kite.loads (tenant, id) WHERE ended IS NOT NULL AND NOT cleared;
CREATE TABLE kite.load_tables (
    tenant int, load text COLLATE "C", nr int, name text COLLATE "C" NOT NULL, status text COLLATE "C" NOT NULL,
    body text NOT NULL, PRIMARY KEY (tenant, load, nr)
);
CREATE UNIQUE INDEX load_tables_by_name ON kite.load_tables (tenant, load, name);
CREATE TABLE kite.load_pieces (
    tenant int, load text COLLATE "C", nr bigint, name text COLLATE "C" NOT NULL, kind text COLLATE "C" NOT NULL,
    body text NOT NULL, waits int NOT NULL, holder text COLLATE "C", until timestamptz NOT NULL DEFAULT '-infinity',
    tries int NOT NULL DEFAULT 0, result text, PRIMARY KEY (tenant, load, nr)
);
CREATE INDEX load_pieces_due ON kite.load_pieces (tenant, load, until) WHERE result IS NULL AND waits = 0;
CREATE INDEX load_pieces_by_kind ON kite.load_pieces (tenant, load, name, kind, nr);
CREATE TABLE kite.load_order (
    tenant int, load text COLLATE "C", before bigint, nr bigint, PRIMARY KEY (tenant, load, before, nr)
);
DO $$
DECLARE name text;
BEGIN
    FOREACH name IN ARRAY ARRAY['loads', 'load_tables', 'load_pieces', 'load_order'] LOOP
        EXECUTE format('GRANT SELECT, INSERT, UPDATE, DELETE ON kite.%I TO kite_app', name);
        EXECUTE format('ALTER TABLE kite.%I ENABLE ROW LEVEL SECURITY', name);
        EXECUTE format('CREATE POLICY one_tenant ON kite.%I TO kite_app
            USING (tenant = nullif(current_setting(''kite.tenant'', true), '''')::int)', name);
    END LOOP;
END $$;

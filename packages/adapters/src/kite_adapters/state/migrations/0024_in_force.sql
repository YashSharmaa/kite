-- works with: 22
-- The commit whose restrictive definitions are in force, kept apart from Git, so that who can rewrite the Git server
-- cannot take a new copy back to older ones; and the tokens that a tenant spent on each model alias in a month (UTC).
CREATE TABLE kite.ir_in_force (
    tenant int, branch text COLLATE "C", commit text COLLATE "C" NOT NULL, at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (tenant, branch)
);
CREATE TABLE kite.llm_spent (
    tenant int, alias text COLLATE "C", month text COLLATE "C", tokens bigint NOT NULL CHECK (tokens >= 0),
    PRIMARY KEY (tenant, alias, month)
);

DO $$
DECLARE name text;
BEGIN
    FOREACH name IN ARRAY ARRAY['ir_in_force', 'llm_spent'] LOOP
        EXECUTE format('GRANT SELECT, INSERT, UPDATE ON kite.%I TO kite_app', name);
        EXECUTE format('ALTER TABLE kite.%I ENABLE ROW LEVEL SECURITY', name);
        EXECUTE format('CREATE POLICY one_tenant ON kite.%I TO kite_app
            USING (tenant = nullif(current_setting(''kite.tenant'', true), '''')::int)', name);
    END LOOP;
END $$;

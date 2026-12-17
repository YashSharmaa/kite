-- works with: 22
-- Loads of many records are stored in pieces, beside others who write. Who loads for a tenant, and what others change
-- meanwhile.
CREATE TABLE kite.identity_loads (
    tenant int PRIMARY KEY, since bigint NOT NULL, ends timestamptz NOT NULL, records bigint NOT NULL,
    stored bigint NOT NULL DEFAULT 0
);
CREATE TABLE kite.identity_changes (tenant int, revision bigint, rids bigint[] NOT NULL, PRIMARY KEY (tenant, revision));
-- Keys whose records, up to a number, still have to be marked as waiting to be matched again.
CREATE TABLE kite.identity_stale (
    tenant int, key bigint, after bigint NOT NULL, upto bigint NOT NULL, PRIMARY KEY (tenant, key)
);
GRANT SELECT, INSERT, UPDATE, DELETE ON kite.identity_loads, kite.identity_changes, kite.identity_stale TO kite_app;
ALTER TABLE kite.identity_stale ENABLE ROW LEVEL SECURITY;
CREATE POLICY one_tenant ON kite.identity_stale TO kite_app
    USING (tenant = nullif(current_setting('kite.tenant', true), '')::int);
ALTER TABLE kite.identity_loads ENABLE ROW LEVEL SECURITY;
ALTER TABLE kite.identity_changes ENABLE ROW LEVEL SECURITY;
CREATE POLICY one_tenant ON kite.identity_loads TO kite_app
    USING (tenant = nullif(current_setting('kite.tenant', true), '')::int);
CREATE POLICY one_tenant ON kite.identity_changes TO kite_app
    USING (tenant = nullif(current_setting('kite.tenant', true), '')::int);

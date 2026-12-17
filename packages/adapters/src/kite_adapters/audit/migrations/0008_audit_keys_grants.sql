-- works with: 1
-- Taken from what is appended, so that neither needs the log read through: the first tree size each signing key
-- signed, where every older key ends, and the entries made under or about each emergency grant, keyed by the SHA-256
-- of the grant id so that an id of any length is recorded. Rows are added and read, never changed. Older copies keep
-- appending while this runs: appends wait until the rows already appended are taken and the triggers are in place.
LOCK TABLE kite.audit_leaves, kite.audit_heads IN SHARE ROW EXCLUSIVE MODE;

CREATE TABLE kite.audit_keys (tenant int, key bytea, first bigint NOT NULL, PRIMARY KEY (tenant, key));
CREATE TABLE kite.audit_grants (tenant int, id bytea, index bigint, PRIMARY KEY (tenant, id, index));

-- The grant ids an entry states, split on exactly the characters Python's str.split() splits on, whatever the locale.
CREATE FUNCTION kite.audit_grant_ids(event bytea) RETURNS SETOF bytea
LANGUAGE sql IMMUTABLE STRICT SET search_path = pg_catalog, pg_temp AS $$
    SELECT DISTINCT sha256(convert_to(g.id, 'UTF8'))
    FROM regexp_split_to_table(
        kite.audit_said(event) ->> 'emergency_grant',
        '[\x09-\x0d\x1c-\x20\x85\xa0\u1680\u2000-\u200a\u2028\u2029\u202f\u205f\u3000]+'
    ) AS g (id)
    WHERE g.id <> ''
$$;

CREATE FUNCTION kite.audit_key_first() RETURNS trigger LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
BEGIN
    INSERT INTO kite.audit_keys (tenant, key, first)
        VALUES (NEW.tenant, substring(NEW.signature FROM 1 FOR 4), NEW.size) ON CONFLICT DO NOTHING;
    RETURN NULL;
END $$;

CREATE FUNCTION kite.audit_grant_entries() RETURNS trigger LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
BEGIN
    INSERT INTO kite.audit_grants (tenant, id, index)
        SELECT NEW.tenant, g, NEW.index FROM kite.audit_grant_ids(NEW.event) g;
    RETURN NULL;
END $$;

-- Entries an older copy appended while 0004 filled the index, which neither its fill nor audit_append indexed.
INSERT INTO kite.audit_index (tenant, index, of, at, action)
    SELECT l.tenant, l.index, e ->> 'tenant', (e ->> 'at')::timestamptz, e ->> 'action'
    FROM kite.audit_leaves l CROSS JOIN LATERAL kite.audit_said(l.event) AS j (e)
    WHERE NOT EXISTS (SELECT FROM kite.audit_index i WHERE i.tenant = l.tenant AND i.index = l.index);
INSERT INTO kite.audit_keys (tenant, key, first)
    SELECT tenant, substring(signature FROM 1 FOR 4), min(size) FROM kite.audit_heads GROUP BY 1, 2;
INSERT INTO kite.audit_grants (tenant, id, index)
    SELECT l.tenant, g, l.index FROM kite.audit_leaves l CROSS JOIN LATERAL kite.audit_grant_ids(l.event) g;

CREATE TRIGGER key_first AFTER INSERT ON kite.audit_heads FOR EACH ROW EXECUTE FUNCTION kite.audit_key_first();
CREATE TRIGGER grant_entries AFTER INSERT ON kite.audit_leaves FOR EACH ROW EXECUTE FUNCTION kite.audit_grant_entries();

DO $$
DECLARE
    name text;
BEGIN
    FOREACH name IN ARRAY ARRAY['audit_keys', 'audit_grants'] LOOP
        EXECUTE format('GRANT SELECT ON kite.%I TO kite_app', name);
        EXECUTE format('ALTER TABLE kite.%I ENABLE ROW LEVEL SECURITY', name);
        EXECUTE format('CREATE POLICY one_tenant ON kite.%I TO kite_app
            USING (tenant = nullif(current_setting(''kite.tenant'', true), '''')::int)', name);
        EXECUTE format('CREATE TRIGGER append_only BEFORE UPDATE OR DELETE ON kite.%I
            FOR EACH ROW EXECUTE FUNCTION kite.audit_append_only()', name);
        EXECUTE format('CREATE TRIGGER append_only_truncate BEFORE TRUNCATE ON kite.%I
            FOR EACH STATEMENT EXECUTE FUNCTION kite.audit_append_only()', name);
    END LOOP;
END $$;

-- works with: 1
-- What each audit entry says of itself (its tenant, time and action), taken from the entry as it is appended, so that
-- entries are found by tenant, time and kind without reading the log through. Rows are added and read, never changed.
LOCK TABLE kite.audit_leaves IN SHARE ROW EXCLUSIVE MODE;  -- older copies' appends wait for the index
CREATE TABLE kite.audit_index (
    tenant int, index bigint, of text COLLATE "C" NOT NULL, at timestamptz NOT NULL, action text COLLATE "C" NOT NULL,
    PRIMARY KEY (tenant, index)
);
CREATE INDEX audit_index_by_time ON kite.audit_index (tenant, of, at, index);

-- An entry read as jsonb, which cannot hold U+0000: each \u0000 it holds reads as \ufffd, after every escaped backslash
-- is written \u005c so that no escape is mistaken for another. What the index holds may differ from the entry only
-- there, and Kite reads the entry itself to decide what matches.
CREATE FUNCTION kite.audit_said(event bytea) RETURNS jsonb
LANGUAGE sql IMMUTABLE STRICT SET search_path = pg_catalog, pg_temp AS $$
    SELECT replace(replace(convert_from(event, 'UTF8'), E'\\\\', E'\\u005c'), E'\\u0000', E'\\ufffd')::jsonb
$$;

INSERT INTO kite.audit_index (tenant, index, of, at, action)
    SELECT l.tenant, l.index, e ->> 'tenant', (e ->> 'at')::timestamptz, e ->> 'action'
    FROM kite.audit_leaves l CROSS JOIN LATERAL kite.audit_said(l.event) AS j (e);

CREATE OR REPLACE FUNCTION kite.audit_append(
    entry bigint, leaf bytea, event bytea, root bytea, signature bytea, levels smallint[], indexes bigint[],
    hashes bytea[]
) RETURNS void
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    t int := nullif(current_setting('kite.tenant', true), '')::int;
    next bigint;
    said jsonb;
BEGIN
    IF t IS NULL THEN
        RAISE EXCEPTION 'no tenant was entered' USING ERRCODE = 'KT003';
    END IF;
    PERFORM pg_advisory_xact_lock(1635083380, t);
    SELECT coalesce(max(l.index) + 1, 0) INTO next FROM kite.audit_leaves l WHERE l.tenant = t;
    IF entry IS DISTINCT FROM next OR leaf IS DISTINCT FROM sha256('\x00'::bytea || event)
        OR length(root) <> 32 OR length(signature) <> 68
        OR cardinality(levels) <> cardinality(indexes) OR cardinality(levels) <> cardinality(hashes)
        OR EXISTS (
            SELECT FROM unnest(levels, indexes, hashes) AS n (level, index, hash)
            WHERE n.level <= 0 OR n.level % 8 <> 0 OR n.level > 62 OR length(n.hash) <> 32
                OR (entry + 1) % (1::bigint << n.level) <> 0 OR n.index <> entry >> n.level
        )
    THEN
        RAISE EXCEPTION 'not the next entry of the audit log' USING ERRCODE = 'KT003';
    END IF;
    said := kite.audit_said(event);
    INSERT INTO kite.audit_leaves (tenant, index, hash, event) VALUES (t, entry, leaf, event);
    INSERT INTO kite.audit_index (tenant, index, of, at, action)
        VALUES (t, entry, said ->> 'tenant', (said ->> 'at')::timestamptz, said ->> 'action');
    INSERT INTO kite.audit_nodes (tenant, level, index, hash) SELECT t, * FROM unnest(levels, indexes, hashes);
    INSERT INTO kite.audit_heads (tenant, size, root, signature) VALUES (t, entry + 1, root, signature);
END $$;

GRANT SELECT ON kite.audit_index TO kite_app;
ALTER TABLE kite.audit_index ENABLE ROW LEVEL SECURITY;
CREATE POLICY one_tenant ON kite.audit_index TO kite_app
    USING (tenant = nullif(current_setting('kite.tenant', true), '')::int);
CREATE TRIGGER append_only BEFORE UPDATE OR DELETE ON kite.audit_index
    FOR EACH ROW EXECUTE FUNCTION kite.audit_append_only();
CREATE TRIGGER append_only_truncate BEFORE TRUNCATE ON kite.audit_index
    FOR EACH STATEMENT EXECUTE FUNCTION kite.audit_append_only();

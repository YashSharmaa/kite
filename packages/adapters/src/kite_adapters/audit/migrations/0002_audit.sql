-- works with: 1
-- The audit ledger: RFC 6962 leaves, a signed tree head per size, and the hash of every complete subtree whose
-- height is a multiple of eight, so that any proof reads few hashes. Rows are added and read, never changed.
CREATE TABLE kite.audit_leaves (
    tenant int, index bigint, hash bytea NOT NULL, event bytea NOT NULL, at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (tenant, index)
);
CREATE UNIQUE INDEX audit_leaves_by_hash ON kite.audit_leaves (tenant, hash);
CREATE TABLE kite.audit_heads (
    tenant int, size bigint, root bytea NOT NULL, signature bytea NOT NULL, at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (tenant, size)
);
CREATE TABLE kite.audit_nodes (tenant int, level smallint, index bigint, hash bytea NOT NULL, PRIMARY KEY (tenant, level, index));

CREATE FUNCTION kite.audit_append_only() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'the audit log is append-only' USING ERRCODE = 'KT002';
END $$;

-- The application's only way to write: the next entry of its tenant's log, its leaf hash, the head it produces and
-- the subtrees it completes. Nothing can be written ahead of the log, so nothing written can stop it.
CREATE FUNCTION kite.audit_append(
    entry bigint, leaf bytea, event bytea, root bytea, signature bytea, levels smallint[], indexes bigint[],
    hashes bytea[]
) RETURNS void
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    t int := nullif(current_setting('kite.tenant', true), '')::int;
    next bigint;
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
    INSERT INTO kite.audit_leaves (tenant, index, hash, event) VALUES (t, entry, leaf, event);
    INSERT INTO kite.audit_nodes (tenant, level, index, hash) SELECT t, * FROM unnest(levels, indexes, hashes);
    INSERT INTO kite.audit_heads (tenant, size, root, signature) VALUES (t, entry + 1, root, signature);
END $$;
REVOKE ALL ON FUNCTION kite.audit_append FROM PUBLIC;
GRANT EXECUTE ON FUNCTION kite.audit_append TO kite_app;

DO $$
DECLARE
    name text;
BEGIN
    FOREACH name IN ARRAY ARRAY['audit_leaves', 'audit_heads', 'audit_nodes'] LOOP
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

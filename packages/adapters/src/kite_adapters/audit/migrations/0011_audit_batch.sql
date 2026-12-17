-- works with: 11
-- Group commit: the entries that waited while another group was appended go in together, in one transaction, with the
-- subtrees they complete and one signed head for all of them. Earlier versions verify a head at every size, so they
-- stop here; audit_append, which they called, appends a group of one. An entry holding U+0000 is indexed as 0004 and
-- 0008 now read it; they are defined again here for databases that took those versions before they could.
CREATE OR REPLACE FUNCTION kite.audit_said(event bytea) RETURNS jsonb
LANGUAGE sql IMMUTABLE STRICT SET search_path = pg_catalog, pg_temp AS $$
    SELECT replace(replace(convert_from(event, 'UTF8'), E'\\\\', E'\\u005c'), E'\\u0000', E'\\ufffd')::jsonb
$$;

CREATE OR REPLACE FUNCTION kite.audit_grant_ids(event bytea) RETURNS SETOF bytea
LANGUAGE sql IMMUTABLE STRICT SET search_path = pg_catalog, pg_temp AS $$
    SELECT DISTINCT sha256(convert_to(g.id, 'UTF8'))
    FROM regexp_split_to_table(
        kite.audit_said(event) ->> 'emergency_grant',
        '[\x09-\x0d\x1c-\x20\x85\xa0\u1680\u2000-\u200a\u2028\u2029\u202f\u205f\u3000]+'
    ) AS g (id)
    WHERE g.id <> ''
$$;

CREATE FUNCTION kite.audit_append_all(
    entry bigint, leaves bytea[], events bytea[], root bytea, signature bytea, levels smallint[], indexes bigint[],
    hashes bytea[]
) RETURNS void
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    t int := nullif(current_setting('kite.tenant', true), '')::int;
    n int := coalesce(cardinality(leaves), 0);
    next bigint;
BEGIN
    IF t IS NULL THEN
        RAISE EXCEPTION 'no tenant was entered' USING ERRCODE = 'KT003';
    END IF;
    PERFORM pg_advisory_xact_lock(1635083380, t);
    SELECT coalesce(max(l.index) + 1, 0) INTO next FROM kite.audit_leaves l WHERE l.tenant = t;
    -- every subtree the group completes, and nothing else: those of level l end at the multiples of 2**l in the group
    IF entry IS DISTINCT FROM next OR n = 0 OR n IS DISTINCT FROM cardinality(events)
        OR length(root) <> 32 OR length(signature) <> 68
        OR cardinality(levels) <> cardinality(indexes) OR cardinality(levels) <> cardinality(hashes)
        OR cardinality(levels) <> (SELECT sum(((entry + n) >> l) - (entry >> l)) FROM generate_series(8, 56, 8) AS s (l))
        OR EXISTS (
            SELECT FROM unnest(leaves, events) AS e (leaf, event)
            WHERE e.leaf IS DISTINCT FROM sha256('\x00'::bytea || e.event)
        )
        OR EXISTS (
            SELECT FROM unnest(levels, indexes, hashes) AS x (level, index, hash)
            WHERE x.level <= 0 OR x.level % 8 <> 0 OR x.level > 56 OR length(x.hash) <> 32
                OR x.index < entry >> x.level OR x.index >= (entry + n) >> x.level
        )
    THEN
        RAISE EXCEPTION 'not the next entry of the audit log' USING ERRCODE = 'KT003';
    END IF;
    INSERT INTO kite.audit_leaves (tenant, index, hash, event)
        SELECT t, entry + e.i - 1, e.leaf, e.event FROM unnest(leaves, events) WITH ORDINALITY AS e (leaf, event, i);
    INSERT INTO kite.audit_index (tenant, index, of, at, action)
        SELECT t, entry + e.i - 1, j.said ->> 'tenant', (j.said ->> 'at')::timestamptz, j.said ->> 'action'
        FROM unnest(events) WITH ORDINALITY AS e (event, i) CROSS JOIN LATERAL kite.audit_said(e.event) AS j (said);
    INSERT INTO kite.audit_nodes (tenant, level, index, hash) SELECT t, * FROM unnest(levels, indexes, hashes);
    INSERT INTO kite.audit_heads (tenant, size, root, signature) VALUES (t, entry + n, root, signature);
END $$;
REVOKE ALL ON FUNCTION kite.audit_append_all FROM PUBLIC;
GRANT EXECUTE ON FUNCTION kite.audit_append_all TO kite_app;

CREATE OR REPLACE FUNCTION kite.audit_append(
    entry bigint, leaf bytea, event bytea, root bytea, signature bytea, levels smallint[], indexes bigint[],
    hashes bytea[]
) RETURNS void
LANGUAGE sql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
    SELECT kite.audit_append_all(entry, ARRAY[leaf], ARRAY[event], root, signature, levels, indexes, hashes)
$$;

-- works with: 22
-- Identity: values that say nothing because too many people hold them, by the key that their records are found by, and
-- how many records each source has. Records stored before wait to be matched again: `identity.rematch`.
-- Records are numbered with 64 bits from here on.
DROP FUNCTION kite.identity_turn, kite.identity_reached;
ALTER TABLE kite.identity_heads ALTER records TYPE bigint;
ALTER TABLE kite.identity_records ALTER rid TYPE bigint, ALTER entity TYPE bigint;
ALTER TABLE kite.identity_blocks ALTER rid TYPE bigint;
ALTER TABLE kite.identity_entities ALTER birth TYPE bigint;
ALTER TABLE kite.identity_matches ALTER low TYPE bigint, ALTER high TYPE bigint;
ALTER TABLE kite.identity_rulings ALTER rid TYPE bigint;
ALTER TABLE kite.identity_entity_events ALTER entity TYPE bigint;
ALTER TABLE kite.identity_crosswalk ALTER rid TYPE bigint, ALTER entity TYPE bigint;

CREATE TABLE kite.identity_commons (
    tenant int, key bigint, feature text NOT NULL, source text NOT NULL,
    until bigint, -- the number of records in the source from which on it has to be counted again
    PRIMARY KEY (tenant, key)
);
CREATE INDEX identity_commons_due ON kite.identity_commons (tenant, source, until) WHERE until IS NOT NULL;
CREATE TABLE kite.identity_sources (
    tenant int, type int, source text, records bigint NOT NULL, PRIMARY KEY (tenant, type, source)
);
INSERT INTO kite.identity_sources SELECT tenant, type, source, count(*) FROM kite.identity_records
    WHERE type IS NOT NULL GROUP BY tenant, type, source;
GRANT SELECT, INSERT, UPDATE, DELETE ON kite.identity_commons, kite.identity_sources TO kite_app;
ALTER TABLE kite.identity_commons ENABLE ROW LEVEL SECURITY;
ALTER TABLE kite.identity_sources ENABLE ROW LEVEL SECURITY;
CREATE POLICY one_tenant ON kite.identity_commons TO kite_app
    USING (tenant = nullif(current_setting('kite.tenant', true), '')::int);
CREATE POLICY one_tenant ON kite.identity_sources TO kite_app
    USING (tenant = nullif(current_setting('kite.tenant', true), '')::int);

-- Waits for the turn to write. `holds`: nobody has changed the records `seen`, nor any in the blocks `offered`, since.
CREATE FUNCTION kite.identity_turn(
    who int, since bigint, seen bigint[], offered bigint[],
    OUT seq bigint, OUT hash bytea, OUT records bigint, OUT revision bigint, OUT types text[], OUT holds boolean
) LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
BEGIN
    LOOP
        SELECT h.seq, h.hash, h.records, h.revision INTO seq, hash, records, revision
            FROM kite.identity_heads h WHERE h.tenant = who FOR UPDATE;
        EXIT WHEN FOUND;
        INSERT INTO kite.identity_heads (tenant, seq, hash, records) VALUES (who, 0, decode(repeat('00', 32), 'hex'), 0)
            ON CONFLICT DO NOTHING;
    END LOOP;
    types := ARRAY(SELECT t.name FROM kite.identity_types t WHERE t.tenant = who ORDER BY t.id);
    holds := since = revision OR NOT (
        SELECT coalesce(bool_or(moved), false) FROM (
            SELECT (SELECT r.changed > since FROM kite.identity_records r WHERE r.tenant = who AND r.rid = s)
                FROM unnest(seen) s
            UNION ALL SELECT (SELECT bool_or((
                SELECT r.changed > since FROM kite.identity_records r WHERE r.tenant = who AND r.rid = b.rid))
                FROM kite.identity_blocks b WHERE b.tenant = who AND b.key = k) FROM unnest(offered) k) changes (moved));
END $$;

-- The records that the `seeds` lead to: through links, rulings that join, and entities.
CREATE FUNCTION kite.identity_reached(who int, seeds bigint[], link_at float8) RETURNS bigint[]
LANGUAGE plpgsql STABLE SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    reached bigint[] := '{}';
    edge bigint[] := seeds;
BEGIN
    WHILE cardinality(edge) > 0 LOOP
        reached := reached || edge;
        -- OFFSET 0: an index for each row, whatever the database knows about the tables.
        edge := ARRAY(SELECT next.rid FROM (
            SELECT m.rid FROM unnest(edge) e CROSS JOIN LATERAL (
                SELECT high AS rid FROM kite.identity_matches
                WHERE tenant = who AND low = e AND probability >= link_at AND NOT refused OFFSET 0) m
            UNION SELECT m.rid FROM unnest(edge) e CROSS JOIN LATERAL (
                SELECT low AS rid FROM kite.identity_matches
                WHERE tenant = who AND high = e AND probability >= link_at AND NOT refused OFFSET 0) m
            UNION SELECT y.rid FROM unnest(edge) e
                CROSS JOIN LATERAL (
                    SELECT seq FROM kite.identity_rulings WHERE tenant = who AND rid = e AND same OFFSET 0) x
                CROSS JOIN LATERAL (SELECT rid FROM kite.identity_rulings WHERE tenant = who AND seq = x.seq OFFSET 0) y
            UNION SELECT r.rid FROM (
                SELECT DISTINCT (SELECT entity FROM kite.identity_records WHERE tenant = who AND rid = e) AS entity
                FROM unnest(edge) e) home
                CROSS JOIN LATERAL (
                    SELECT rid FROM kite.identity_records WHERE tenant = who AND entity = home.entity OFFSET 0) r) next
            WHERE next.rid <> ALL (reached));
    END LOOP;
    RETURN reached;
END $$;
REVOKE ALL ON FUNCTION kite.identity_turn, kite.identity_reached FROM PUBLIC;
GRANT EXECUTE ON FUNCTION kite.identity_turn, kite.identity_reached TO kite_app;

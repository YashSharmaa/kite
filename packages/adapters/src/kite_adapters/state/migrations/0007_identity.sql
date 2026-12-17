-- works with: 7
-- Identity: changes are found by record and block instead of by the head of the chain, records remember their type and
-- the model they were matched with, and a ruling is about two sets of records. What was stored before waits to be
-- matched again: `identity.rematch`.
ALTER TABLE kite.identity_heads ADD revision bigint NOT NULL DEFAULT 0; -- goes up with every commit
ALTER TABLE kite.identity_records
    ADD changed bigint NOT NULL DEFAULT 0, -- the revision in which it, or what connects it to others, last changed
    ADD type int, ADD typed bigint NOT NULL DEFAULT 1, -- the entity type, and the last event when it was given
    ADD model bigint, -- names the match model; NULL while it waits to be matched
    ADD observed timestamptz;
UPDATE kite.identity_records r SET type = e.type FROM kite.identity_entities e
    WHERE e.tenant = r.tenant AND e.birth = r.entity;
CREATE INDEX identity_records_type ON kite.identity_records (tenant, type, model, rid);
CREATE INDEX identity_records_typed ON kite.identity_records (tenant, typed, rid);
ALTER TABLE kite.identity_entities ADD waiting boolean NOT NULL DEFAULT false;
ALTER TABLE kite.identity_entities DROP COLUMN status;
ALTER TABLE kite.identity_matches ADD refused boolean NOT NULL DEFAULT false;

ALTER TABLE kite.identity_rulings RENAME TO identity_rulings_before;
CREATE TABLE kite.identity_rulings (
    tenant int, rid int, seq bigint, side int, same boolean NOT NULL, PRIMARY KEY (tenant, rid, seq)
);
INSERT INTO kite.identity_rulings SELECT tenant, low, seq, 0, same FROM kite.identity_rulings_before
    UNION ALL SELECT tenant, high, seq, 1, same FROM kite.identity_rulings_before;
DROP TABLE kite.identity_rulings_before;
CREATE INDEX identity_rulings_seq ON kite.identity_rulings (tenant, seq, side);
GRANT SELECT, INSERT, DELETE ON kite.identity_rulings TO kite_app;
ALTER TABLE kite.identity_rulings ENABLE ROW LEVEL SECURITY;
CREATE POLICY one_tenant ON kite.identity_rulings TO kite_app
    USING (tenant = nullif(current_setting('kite.tenant', true), '')::int);

-- Waits for the turn to write. `holds`: nobody has changed the records `seen`, nor any in the blocks `offered`, since.
CREATE FUNCTION kite.identity_turn(
    who int, since bigint, seen int[], offered bigint[],
    OUT seq bigint, OUT hash bytea, OUT records int, OUT revision bigint, OUT types text[], OUT holds boolean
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
CREATE FUNCTION kite.identity_reached(who int, seeds int[], link_at float8) RETURNS int[]
LANGUAGE plpgsql STABLE SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    reached int[] := '{}';
    edge int[] := seeds;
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

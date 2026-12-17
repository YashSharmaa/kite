-- What each id stands for now: a record for its entity, and an entity that lost its last record to another for the
-- entity where that record is now. Input: crosswalk(record, entity, seq), which need not be whole: the answer holds for
-- records with all of their moves in it, and for entities with all moves of every record that they ever had.
WITH belonged AS (
    SELECT
        record, entity,
        row_number() OVER (PARTITION BY record ORDER BY seq DESC) AS age,
        lead(entity) OVER (PARTITION BY record ORDER BY seq) AS next_entity,
        lead(seq) OVER (PARTITION BY record ORDER BY seq) AS left_at
    FROM crosswalk
),
latest AS (
    SELECT record, entity FROM belonged WHERE age = 1
),
in_use AS (
    SELECT record AS id FROM latest UNION SELECT entity FROM latest
),
departures AS (
    SELECT
        b.entity AS id, b.record,
        row_number() OVER (PARTITION BY b.entity ORDER BY b.left_at DESC, b.record DESC) AS place
    FROM belonged b
    LEFT JOIN in_use u ON u.id = b.entity
    WHERE b.next_entity <> b.entity AND u.id IS NULL
)
SELECT record AS id, entity FROM latest
UNION ALL
SELECT d.id, l.entity FROM departures d JOIN latest l ON l.record = d.record WHERE d.place = 1

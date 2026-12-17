-- Each event in the life of each object, next to the one before it. An event that names an object in several roles,
-- or under several records of one entity, counts once.
-- Inputs: relations, ids(id, entity). Parameters: start, stop (either may be null).
WITH taken_part AS (
    SELECT
        r.object_type, coalesce(w.entity, r.object) AS object, r.event,
        min(r.activity) AS activity, min(r.happened_at) AS happened_at, min(r.seq) AS seq
    FROM relations r
    LEFT JOIN ids w ON w.id = r.object
    GROUP BY r.object_type, coalesce(w.entity, r.object), r.event
),
lives AS (
    SELECT
        object_type, object, event, activity, happened_at, seq,
        row_number() OVER (PARTITION BY object_type, object ORDER BY happened_at, seq, event) AS position,
        lag(event) OVER (PARTITION BY object_type, object ORDER BY happened_at, seq, event) AS prior_event,
        lag(activity) OVER (PARTITION BY object_type, object ORDER BY happened_at, seq, event) AS prior_activity,
        lag(happened_at) OVER (PARTITION BY object_type, object ORDER BY happened_at, seq, event) AS prior_at,
        lag(seq) OVER (PARTITION BY object_type, object ORDER BY happened_at, seq, event) AS prior_seq,
        lead(event) OVER (PARTITION BY object_type, object ORDER BY happened_at, seq, event) AS next_event
    FROM taken_part
)
SELECT
    object_type, object, event, activity, happened_at, position, prior_event, prior_activity,
    next_event IS NULL AS is_last,
    date_diff('microsecond', prior_at, happened_at) / 1000000.0 AS elapsed_s,
    prior_at = happened_at AND prior_seq = seq AS uncertain,
    prior_at = max(prior_at) OVER (PARTITION BY event) AS last_to_arrive,
    (CAST($start AS TIMESTAMP WITH TIME ZONE) IS NULL OR happened_at >= $start)
        AND (CAST($stop AS TIMESTAMP WITH TIME ZONE) IS NULL OR happened_at < $stop) AS counted
FROM lives

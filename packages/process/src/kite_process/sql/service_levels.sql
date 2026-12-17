-- How each service level is kept as of a moment, and what its breaches cost.
-- Inputs: steps, levels (one row for each activity that stops the clock). Parameter: as_of.
WITH terms AS (
    SELECT DISTINCT name, object_type, start, within_s, per_breach, per_day, cap, currency FROM levels
),
started AS (
    SELECT t.name, s.object, min(s.position) AS position, min(s.happened_at) AS started_at
    FROM terms t
    JOIN steps s ON s.object_type = t.object_type AND s.activity = t.start
    WHERE s.happened_at <= $as_of
    GROUP BY t.name, s.object
),
stopped AS (
    SELECT b.name, b.object, min(s.happened_at) AS stopped_at
    FROM started b
    JOIN levels l ON l.name = b.name
    JOIN steps s ON s.object_type = l.object_type AND s.object = b.object AND s.activity = l.stop
    WHERE s.position > b.position AND s.happened_at <= $as_of
    GROUP BY b.name, b.object
),
clocks AS (
    SELECT
        t.name, t.object_type, t.within_s, t.per_breach, t.per_day, t.cap, t.currency, b.object,
        e.stopped_at IS NULL AS is_open,
        date_diff('microsecond', b.started_at, coalesce(e.stopped_at, $as_of)) / 1000000.0 AS used_s
    FROM terms t
    LEFT JOIN started b ON b.name = t.name
    LEFT JOIN stopped e ON e.name = b.name AND e.object = b.object
),
owed AS (
    SELECT
        *,
        CASE WHEN used_s > within_s THEN used_s - within_s ELSE 0 END AS over_s,
        CASE WHEN used_s > within_s
            THEN per_breach + per_day * CAST(ceil((used_s - within_s) / 86400) AS BIGINT) ELSE 0 END AS amount
    FROM clocks
)
SELECT
    name, object_type, currency, count(object) AS objects,
    sum(CASE WHEN NOT is_open AND used_s <= within_s THEN 1 ELSE 0 END) AS met,
    sum(CASE WHEN NOT is_open AND used_s > within_s THEN 1 ELSE 0 END) AS breached,
    sum(CASE WHEN is_open AND used_s > within_s THEN 1 ELSE 0 END) AS overdue,
    sum(CASE WHEN is_open AND used_s > 0.8 * within_s AND used_s <= within_s THEN 1 ELSE 0 END) AS at_risk,
    sum(CASE WHEN is_open AND used_s <= 0.8 * within_s THEN 1 ELSE 0 END) AS running,
    sum(over_s) / 3600 AS over_hours,
    coalesce(sum(CASE WHEN amount > cap THEN cap ELSE amount END), 0) AS penalty
FROM owed
GROUP BY name, object_type, currency
ORDER BY name

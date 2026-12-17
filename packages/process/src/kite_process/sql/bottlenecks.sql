-- Where time goes beyond what it should take, or beyond the median where nothing says what it should take.
-- Inputs: steps, targets(object_type, source, target, within_s). Parameter: min_objects.
WITH pairs AS (
    SELECT object_type, object, prior_activity AS source, activity AS target, elapsed_s, last_to_arrive
    FROM steps
    WHERE counted AND prior_event IS NOT NULL
),
usual AS (
    SELECT
        object_type, source, target,
        percentile_cont(0.5) WITHIN GROUP (ORDER BY elapsed_s) AS median_s,
        percentile_cont(0.9) WITHIN GROUP (ORDER BY elapsed_s) AS p90_s
    FROM pairs
    GROUP BY object_type, source, target
),
measured AS (
    SELECT
        p.object_type, p.object, p.source, p.target, p.last_to_arrive, u.median_s, u.p90_s,
        coalesce(t.within_s, u.median_s) AS reference_s,
        CASE WHEN t.within_s IS NULL THEN 'median' ELSE 'service level' END AS reference,
        CASE WHEN p.elapsed_s > coalesce(t.within_s, u.median_s)
            THEN p.elapsed_s - coalesce(t.within_s, u.median_s) ELSE 0 END AS excess_s
    FROM pairs p
    JOIN usual u ON u.object_type = p.object_type AND u.source = p.source AND u.target = p.target
    LEFT JOIN targets t ON t.object_type = p.object_type AND t.source = p.source AND t.target = p.target
),
totals AS (
    SELECT
        object_type, source, target, reference_s, reference, median_s, p90_s,
        count(DISTINCT object) AS objects,
        count(*) AS traversals,
        sum(excess_s) AS excess_s,
        avg(CASE WHEN last_to_arrive THEN 1.0 ELSE 0.0 END) AS last_to_arrive
    FROM measured
    GROUP BY object_type, source, target, reference_s, reference, median_s, p90_s
),
shared AS (
    SELECT *, coalesce(excess_s / nullif(sum(excess_s) OVER (), 0), 0) AS share FROM totals
)
SELECT *, excess_s / objects AS excess_per_object_s
FROM shared
WHERE objects >= $min_objects
ORDER BY excess_s DESC, object_type, source, target

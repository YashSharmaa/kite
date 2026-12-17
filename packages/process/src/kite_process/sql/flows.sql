-- The object-centric directly-follows graph. Input: steps.
SELECT
    object_type, prior_activity AS source, activity AS target,
    count(*) AS traversals,
    count(DISTINCT object) AS objects,
    count(DISTINCT prior_event || chr(31) || event) AS event_pairs,
    sum(CASE WHEN uncertain THEN 1 ELSE 0 END) AS uncertain,
    avg(elapsed_s) AS mean_s,
    percentile_cont(0.5) WITHIN GROUP (ORDER BY elapsed_s) AS median_s,
    percentile_cont(0.9) WITHIN GROUP (ORDER BY elapsed_s) AS p90_s
FROM steps
WHERE counted AND prior_event IS NOT NULL
GROUP BY object_type, prior_activity, activity
ORDER BY object_type, traversals DESC, source, target

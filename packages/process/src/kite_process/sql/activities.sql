-- Input: steps.
SELECT
    object_type, activity,
    count(DISTINCT event) AS events,
    count(DISTINCT object) AS objects,
    sum(CASE WHEN position = 1 THEN 1 ELSE 0 END) AS starts,
    sum(CASE WHEN is_last THEN 1 ELSE 0 END) AS ends
FROM steps
WHERE counted
GROUP BY object_type, activity
ORDER BY object_type, events DESC, activity

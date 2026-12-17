-- How many objects of each type take part in an activity. Input: steps.
WITH sizes AS (
    SELECT event, activity, object_type, count(*) AS size FROM steps GROUP BY event, activity, object_type
),
totals AS (
    SELECT activity, count(DISTINCT event) AS events FROM steps GROUP BY activity
)
SELECT s.activity, s.object_type, t.events, count(*) AS together, max(s.size) AS most
FROM sizes s
JOIN totals t ON t.activity = s.activity
GROUP BY s.activity, s.object_type, t.events
ORDER BY s.activity, s.object_type

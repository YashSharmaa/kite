-- Whole lives of the objects that did something in the window, as sequences of activities.
-- Input: steps. Parameter: most.
WITH lives AS (
    SELECT
        object_type, object,
        string_agg(activity, chr(31) ORDER BY position) AS activities,
        sum(elapsed_s) AS duration_s
    FROM steps
    GROUP BY object_type, object
    HAVING max(CASE WHEN counted THEN 1 ELSE 0 END) = 1
),
variants AS (
    SELECT
        object_type, activities, count(*) AS objects,
        percentile_cont(0.5) WITHIN GROUP (ORDER BY coalesce(duration_s, 0)) AS median_s
    FROM lives
    GROUP BY object_type, activities
),
ranked AS (
    SELECT
        object_type, activities, objects, median_s,
        CAST(objects AS DOUBLE PRECISION) / sum(objects) OVER (PARTITION BY object_type) AS share,
        row_number() OVER (PARTITION BY object_type ORDER BY objects DESC, activities) AS place
    FROM variants
)
SELECT object_type, activities, objects, share, median_s
FROM ranked
WHERE place <= $most
ORDER BY object_type, place

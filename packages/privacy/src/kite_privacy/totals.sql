-- Totals that can be published. Inputs: facts(person, part, measure), one row or more for each person; noise(value,
-- above), where above is how likely a smaller value is, see noise.py. Nobody counts in more than $most parts.
-- The noise of a number follows from who is in it and, for sums, from the share that each of them has. The same people
-- give the same noise in whatever question, so asking again, or for a multiple, teaches nothing.
WITH mine AS (
    SELECT part, person, sum(measure ORDER BY measure) AS measure  -- in one order, so that it always ends in the same bits
    FROM facts
    WHERE person IS NOT NULL
    GROUP BY part, person
    HAVING sum(measure ORDER BY measure) <> 0  -- who adds nothing is not in it, or they would change the noise
    QUALIFY row_number() OVER (PARTITION BY person ORDER BY md5($secret || person || '/' || part)) <= $most
),
cells AS (
    SELECT
        part, count(*) AS people, max(abs(measure), 2 * $edge + 1) AS largest,
        bit_xor(md5_number_lower($secret || person))::VARCHAR AS who
    FROM mine
    GROUP BY part
),
drawn AS (
    SELECT c.*, n.value AS more, md5_number_lower($secret || 'rank' || who) / 18446744073709551616.0 AS at
    FROM (SELECT *, md5_number_lower($secret || 'count' || who) / 18446744073709551616.0 AS at FROM cells) c
    ASOF JOIN noise n ON c.at >= n.above
),
-- No one counts for more in a sum than twice what the person of a rank adds that nobody knows, and this is also the
-- measure of its noise. So the sum does not say whether the largest is there, and how large they are. Twice, as this
-- brings sums of uneven amounts closest to the truth.
capped AS (
    SELECT d.part, d.people, d.more, d.who, coalesce(2 * d.largest[$edge + 1 + n.value], 0) AS cap
    FROM drawn d
    ASOF JOIN noise n ON d.at >= n.above
),
sums AS (
    SELECT
        c.part, sum(greatest(least(m.measure, c.cap), -c.cap) ORDER BY m.measure) AS total,
        bit_xor(md5_number_lower($secret || m.person || '/' || round(m.measure / nullif(c.cap, 0), 9)))::VARCHAR AS what
    FROM capped c
    JOIN mine m ON m.part = c.part
    WHERE $summed
    GROUP BY c.part
),
added AS (
    SELECT
        *, md5_number_lower($secret || 'sum' || what) / 18446744073709551616.0 AS at,
        md5_number_lower($secret || 'between' || what) / 18446744073709551616.0 - 0.5 AS between
    FROM sums
)
SELECT
    c.part, c.people + c.more AS people, a.total + (n.value + a.between) * c.cap AS total,
    people >= $smallest + CASE WHEN $summed THEN greatest($edge, 3 * $edge + 2 - $smallest) ELSE $edge END AS shown,
    md5($secret || string_agg(c.who || '/' || coalesce(a.what, ''), ',' ORDER BY c.who, a.what) OVER ()) AS question,
    (SELECT max(parts) FROM (SELECT count(*) AS parts FROM mine GROUP BY person)) AS parts
FROM capped c
LEFT JOIN added a ON a.part = c.part
ASOF LEFT JOIN noise n ON a.at >= n.above
ORDER BY c.part

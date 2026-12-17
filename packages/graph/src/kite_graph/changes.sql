-- What a load of one table has to state, given what its earlier loads stated.
-- Inputs: said, every cell the rows hold, empty ones included, and each row once more without a predicate;
-- spoken, every claim of the earlier loads, corrected ones included. The table was last loaded as read at $before.
-- `guessed`: nobody knows since when the value holds, as the table gives no time and held it at its first load already.
WITH latest AS (
    SELECT * FROM spoken
    QUALIFY row_number() OVER (PARTITION BY id ORDER BY seq DESC) = 1
),
standing AS (
    SELECT
        subject, predicate, object, value, valid_from, starts_with(id, $guess) AS guessed,
        coalesce(object, value) AS what,
        coalesce(valid_to, 'infinity'::TIMESTAMPTZ) AS until
    FROM latest
    WHERE op = 'assert'
),
told AS (
    SELECT DISTINCT subject, predicate FROM spoken
),
records AS (
    SELECT
        subject,
        count(*) AS entries,
        count(updated) = count(*) AND count(DISTINCT updated) = 1 AS together  -- all were updated at once
    FROM said
    WHERE predicate IS NULL
    GROUP BY ALL
),
cells AS (
    SELECT
        *,
        coalesce(object, value) AS what,
        coalesce(updated, $read_at) AS seen,
        coalesce(valid_to, 'infinity'::TIMESTAMPTZ) AS until,
        updated IS NULL AND (subject, predicate) NOT IN (FROM told)
            AND ($before::TIMESTAMPTZ IS NULL OR subject IN (SELECT subject FROM told)) AS guessed,
        max(updated) OVER (
            PARTITION BY subject, predicate ORDER BY updated
            RANGE BETWEEN UNBOUNDED PRECEDING AND INTERVAL 1 MICROSECOND PRECEDING) AS previous
    FROM said
    WHERE predicate IS NOT NULL
),
-- Relations that only one row speaks of, now and at the last load.
single AS (
    SELECT c.subject, c.predicate
    FROM cells c
    JOIN records r ON r.subject = c.subject AND r.entries = 1
    LEFT JOIN (
        SELECT subject, predicate, count(DISTINCT what) AS open
        FROM standing
        WHERE until > $read_at
        GROUP BY ALL
    ) s ON s.subject = c.subject AND s.predicate = c.predicate
    GROUP BY ALL
    HAVING count(*) >= coalesce(any_value(s.open), 0)
),
dated AS (
    SELECT subject, predicate, object, value, what, valid_from, until, false AS inferred, false AS guessed
    FROM cells
    WHERE valid_from IS NOT NULL
),
undated AS (
    SELECT * FROM cells WHERE valid_from IS NULL AND what IS NOT NULL
),
-- A start the source does not give is the one its value was first given, for as long as the value stands.
kept AS (
    SELECT c.subject, c.predicate, c.object, c.value, c.what, k.valid_from, c.until, true AS inferred, k.guessed
    FROM standing k
    ASOF JOIN undated c
        ON c.subject = k.subject AND c.predicate = k.predicate AND c.what = k.what AND k.until > c.seen
    WHERE c.seen >= k.valid_from
),
-- It starts at its row's own time when it is new, and once more when another row was updated since: rows may be
-- versions, and then the value has returned.
begun AS (
    SELECT c.subject, c.predicate, c.object, c.value, c.what, c.seen AS valid_from, c.until, true AS inferred, c.guessed
    FROM undated c
    ASOF LEFT JOIN standing k
        ON k.subject = c.subject AND k.predicate = c.predicate AND k.what = c.what AND k.valid_from <= c.seen
    WHERE k.valid_from IS NULL OR k.until <= c.seen OR (c.updated IS NOT NULL AND c.previous > k.valid_from)
),
stated AS (
    SELECT subject, predicate, object, value, what, valid_from, max(until) AS until, bool_and(inferred) AS inferred,
        bool_and(guessed) AS guessed
    FROM (FROM dated UNION ALL FROM kept UNION ALL FROM begun)
    WHERE what IS NOT NULL AND valid_from < until
    GROUP BY ALL
),
fresh AS (
    SELECT * FROM stated ANTI JOIN standing USING (subject, predicate, what, valid_from, until)
),
gone AS (
    SELECT * FROM standing ANTI JOIN stated USING (subject, predicate, what, valid_from)
),
-- A new statement ends an old one where it starts. When only the dates changed, the old one was never right. Where a
-- record has several rows, the new one may come from another row. It then takes the place of the old one only if it
-- has the same value or start, or if it starts after the old one was last read.
replaced AS (
    SELECT g.subject, g.predicate, g.what, g.valid_from, min(f.valid_from) AS at, bool_or(f.what = g.what) AS redated
    FROM gone g
    JOIN fresh f
        ON f.subject = g.subject AND f.predicate = g.predicate AND f.valid_from < g.until AND g.valid_from < f.until
    JOIN records r ON r.subject = g.subject
    LEFT JOIN single o ON o.subject = g.subject AND o.predicate = g.predicate
    WHERE f.what = g.what OR f.valid_from = g.valid_from
        OR (f.valid_from > $before::TIMESTAMPTZ AND f.valid_from <= $read_at)
        OR (g.until > $read_at AND (o.subject IS NOT NULL OR (f.inferred AND r.together)))
    GROUP BY ALL
),
-- When a row was last updated, the value it no longer holds had ended. An empty cell tells, or an only row.
emptied AS (
    SELECT c.subject, c.predicate, max(c.updated) AS at
    FROM cells c
    JOIN records r ON r.subject = c.subject
    LEFT JOIN single o ON o.subject = c.subject AND o.predicate = c.predicate
    WHERE c.updated <= $read_at AND (r.together OR c.updated > $before::TIMESTAMPTZ)
        AND (c.what IS NULL OR coalesce(c.valid_from, c.seen) >= c.until OR o.subject IS NOT NULL)
    GROUP BY ALL
),
last AS (
    SELECT subject, predicate, max(valid_from) AS starts FROM stated GROUP BY ALL
),
-- The rest ended when its row was updated, or else ends now, unless it ends by itself before what the row says next.
-- What was over when the table was last read stays as it was.
ended AS (
    SELECT
        g.*,
        coalesce(r.at, CASE WHEN e.at > g.valid_from THEN e.at END, $read_at) AS ends,
        coalesce(r.redated, false) OR ends <= g.valid_from AS wrong
    FROM gone g
    LEFT JOIN replaced r USING (subject, predicate, what, valid_from)
    LEFT JOIN emptied e
        ON e.subject = g.subject AND e.predicate = g.predicate
        AND (g.until > $read_at OR e.at > $before::TIMESTAMPTZ)
    LEFT JOIN last l USING (subject, predicate)
    WHERE r.at IS NOT NULL OR (g.until > ends AND g.until > coalesce(l.starts, '-infinity'::TIMESTAMPTZ))
),
changes AS (
    SELECT 'assert' AS op, subject, predicate, object, value, what, valid_from, until, guessed FROM fresh
    UNION ALL
    SELECT
        CASE WHEN wrong THEN 'retract' ELSE 'assert' END,
        subject, predicate, object, value, what, valid_from,
        CASE WHEN wrong THEN until ELSE ends END,
        guessed
    FROM ended
),
known AS (
    SELECT DISTINCT subject, r.subject IS NULL AS vanished
    FROM standing s
    LEFT JOIN records r USING (subject)
    WHERE s.until > $read_at
),
-- What the source wrote for a value that is a translation.
wrote AS (
    SELECT subject, predicate, what, min(written) AS written FROM cells WHERE written IS NOT NULL GROUP BY ALL
)
SELECT
    op, subject, predicate, object, value, written, valid_from, nullif(until, 'infinity'::TIMESTAMPTZ) AS valid_to,
    guessed, coalesce(vanished, false) AS vanished,
    (SELECT count(*) FROM known) AS known,
    (SELECT count(*) FROM known WHERE vanished) AS missing,
    (SELECT max(observed_at) FROM spoken) AS newest
FROM changes
LEFT JOIN known USING (subject)
LEFT JOIN wrote USING (subject, predicate, what)
ORDER BY subject, predicate, valid_from, what

-- What a source that is followed says beyond what the ledger has from it.
-- Inputs: told (see following.py) with the pseudonym `mark` of its row; removed(mark): rows that the source says are gone;
-- holders(who, record): whose records people are, where their key does not say it; said: every statement from this feed;
-- crosswalk(record): whom identity knows.
-- $whole: told is all that the source has, so what is not in it is gone. $state: a row says how things stand now, and is
-- written over. $grows: rows are only added. $never: what is gone was never said.
WITH latest AS (
    SELECT * FROM said WHERE stated
    QUALIFY row_number() OVER (PARTITION BY id ORDER BY tx_from DESC) = 1
),
stands AS (
    SELECT
        * REPLACE (coalesce(undated, false) AS undated),
        row_number() OVER (PARTITION BY line, record, purpose, channel ORDER BY decided_at DESC, tx_from DESC, id) = 1 AS is_last
    FROM latest
    WHERE NOT mistaken
),
named AS (
    SELECT t.*, CASE WHEN $linked THEN h.record ELSE $prefix || t.who END AS record
    FROM told t LEFT JOIN holders h ON h.who = t.who
),
dated AS (
    SELECT
        mark, line, record, purpose, channel, choice, "by", method, undated, starts, least(coalesce(told_at, $seen), $seen) AS decided_at,
        -- a no of tomorrow holds from now on, and is the same one when it is told again
        CASE WHEN undated OR told_at IS NULL OR low IS NULL OR told_at > $seen AND low = told_at THEN '-infinity' ELSE low END AS low,
        choice = 'given' AS yes, until,
        CASE
            WHEN yes AND low > $seen + INTERVAL 5 MINUTE THEN 'a yes that is dated in the future'
            WHEN yes AND until <= greatest(told_at, coalesce(starts, told_at)) THEN 'a yes that ended before it began'
        END AS wrong
    FROM named
    WHERE purpose IS NOT NULL AND record IS NOT NULL
),
heard AS (
    SELECT DISTINCT * EXCLUDE (wrong) REPLACE (CASE WHEN yes OR until > decided_at THEN until END AS until)
    FROM dated WHERE wrong IS NULL
),
-- Of states that are told again and again, the first of each run. A change that was told late falls into its place.
changed AS (
    SELECT * EXCLUDE (known, before) FROM (
        SELECT
            *,
            lag(CASE WHEN choice = 'ended' THEN 'ended' WHEN yes THEN 'yes' ELSE 'no' END) OVER (
                PARTITION BY mark, record, purpose, channel ORDER BY decided_at, known DESC, yes DESC) AS before
        FROM (
            SELECT *, false AS known FROM heard
            UNION ALL BY NAME
            SELECT
                line AS mark, record, purpose, channel, choice, "by", method, undated, starts, decided_at, choice = 'given' AS yes,
                until, true AS known
            FROM stands WHERE $state AND $grows
        )
    )
    WHERE NOT known AND (NOT ($state AND $grows)
        OR before IS DISTINCT FROM CASE WHEN choice = 'ended' THEN 'ended' WHEN yes THEN 'yes' ELSE 'no' END)
),
-- A no after a yes takes it back.
worded AS (
    SELECT * EXCLUDE (known) FROM (
        SELECT * REPLACE (
            CASE
                WHEN choice = 'refused' AND bool_or(yes) OVER (
                    PARTITION BY record, purpose, channel ORDER BY decided_at, yes DESC
                    ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) THEN 'withdrawn'
                ELSE choice END AS choice)
        FROM (
            SELECT *, false AS known FROM changed
            UNION ALL BY NAME
            SELECT record, purpose, channel, choice, decided_at, true AS yes, true AS known FROM stands WHERE choice = 'given'
        )
    ) WHERE NOT known
),
now AS (
    SELECT *, row_number() OVER () AS n FROM worded
),
same AS (
    SELECT n.n, s.id
    FROM now n
    JOIN stands s ON s.line = n.mark AND s.record = n.record AND s.purpose = n.purpose AND s.channel = n.channel
        AND s.choice = n.choice AND s."by" = n."by"
        AND s.until IS NOT DISTINCT FROM n.until AND s.starts IS NOT DISTINCT FROM n.starts
        AND CASE WHEN n.low = '-infinity' THEN s.is_last ELSE s.decided_at BETWEEN n.low AND n.decided_at END
),
fresh AS (
    SELECT * FROM now ANTI JOIN same USING (n)
),
looked AS (
    SELECT mark FROM told UNION SELECT mark FROM removed
),
slots AS (
    SELECT mark, record, purpose, channel, max(decided_at) AS last_at, min(decided_at) FILTER (yes) AS yes_at FROM now GROUP BY ALL
),
rows_now AS (
    SELECT mark, list(DISTINCT record) AS records FROM now GROUP BY mark
),
-- Another row that still holds the same yes.
beside AS (
    SELECT record, purpose, channel, count(DISTINCT mark) AS held FROM (
        SELECT mark, record, purpose, channel FROM now WHERE yes
        UNION
        SELECT line, record, purpose, channel FROM stands
        WHERE choice = 'given' AND NOT $whole AND line NOT IN (FROM looked)
    ) GROUP BY ALL
),
judged AS (
    SELECT
        s.*,
        CASE
            WHEN s.choice = 'ended' THEN  -- the yes is there again, or under another key
                CASE WHEN n.yes_at <= s.decided_at OR (NOT $state AND r.mark IS NULL AND b.held > 0) THEN 'back' END
            WHEN $state AND (NOT s.is_last OR n.last_at > s.decided_at) THEN NULL  -- that is how it stood then
            WHEN n.mark IS NOT NULL OR (r.mark IS NOT NULL AND (NOT $state OR NOT list_contains(r.records, s.record))) THEN 'back'
            WHEN s.choice <> 'given' THEN CASE WHEN $never THEN 'back' ELSE 'kept' END
            WHEN NOT s.is_last THEN NULL  -- it has ended already
            WHEN $never OR (NOT $state AND b.held > 0) THEN 'back'
            ELSE 'end'
        END AS act
    FROM stands s
    ANTI JOIN same m ON m.id = s.id
    LEFT JOIN slots n ON n.mark = s.line AND n.record = s.record AND n.purpose = s.purpose AND n.channel = s.channel
    LEFT JOIN rows_now r ON r.mark = s.line
    LEFT JOIN beside b ON b.record = s.record AND b.purpose = s.purpose AND b.channel = s.channel
    WHERE NOT $grows AND ($whole OR s.line IN (FROM looked))
),
counted AS (
    SELECT 'rows' AS what, count(DISTINCT mark) AS n FROM told WHERE purpose IS NULL AND note IS NULL
    UNION ALL SELECT 'nobody', count(*) FROM told WHERE purpose IS NULL AND note IS NULL AND who IS NULL
    UNION ALL SELECT 'unmatched', count(DISTINCT mark) FROM named WHERE who IS NOT NULL AND record IS NULL
    UNION ALL SELECT 'unmatched noes', count(DISTINCT mark) FROM named WHERE record IS NULL AND choice IN ('refused', 'withdrawn')
    UNION ALL SELECT 'statements', count(*) FROM now
    UNION ALL SELECT 'unknown people', count(DISTINCT record) FROM now WHERE record NOT IN (SELECT record FROM crosswalk)
    UNION ALL SELECT 'kept noes', count(*) FROM judged WHERE act = 'kept'
    UNION ALL SELECT 'odd: ' || note, count(DISTINCT mark) FROM told WHERE note IS NOT NULL GROUP BY note
    UNION ALL SELECT 'odd: ' || wrong, count(DISTINCT mark) FROM dated WHERE wrong IS NOT NULL GROUP BY wrong
),
acts AS (
    SELECT
        'say' AS act, yes AS permits, NULL AS id, mark, line, record, purpose, channel, choice, decided_at, undated, starts, until,
        "by", method
    FROM fresh
    UNION ALL
    SELECT 'back', choice <> 'given', id, line, NULL, record, purpose, channel, choice, decided_at, undated, starts, until, "by", method
    FROM judged WHERE act = 'back'
    UNION ALL
    SELECT 'end', false, NULL, line, NULL, record, purpose, channel, 'ended', $seen, false, NULL, NULL, 'self', method
    FROM judged WHERE act = 'end'
)
SELECT NULL::VARCHAR AS what, NULL::BIGINT AS n, * FROM acts
UNION ALL BY NAME
SELECT what, n, NULL::VARCHAR AS act FROM counted
UNION ALL BY NAME
SELECT 'newest' AS what, NULL::BIGINT AS n, NULL::VARCHAR AS act, max(decided_at) AS decided_at FROM heard WHERE NOT undated
ORDER BY act IS NULL DESC, permits, record, purpose, channel, decided_at, mark

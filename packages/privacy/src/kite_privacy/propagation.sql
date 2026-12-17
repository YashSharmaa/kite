-- What each system did after a person had said no, or had asked to be erased, or had done before and then left off.
-- Inputs: said (see consent.py), crosswalk(record, entity, seq), uses(record, system, what, purpose, channel, at,
-- proof), free(purpose): purposes that rest on no choice.
WITH stay AS (
    SELECT record, arg_max(entity, seq) AS entity FROM crosswalk GROUP BY record
),
who AS (
    SELECT record AS name, entity FROM stay
    UNION
    SELECT entity, entity FROM stay
),
word AS (
    SELECT
        *, min(tx_from) OVER (PARTITION BY id) AS known_at,
        min(tx_from) FILTER (stated) OVER (PARTITION BY id) AS stated_at
    FROM said
    WHERE stated OR (choice = 'given') = mistaken
    QUALIFY row_number() OVER (PARTITION BY id ORDER BY tx_from DESC, stated DESC) = 1
),
spoken AS (
    SELECT
        coalesce(s.entity, w.record) AS entity,
        w.* REPLACE (CASE WHEN decided_at < $until THEN decided_at ELSE known_at END AS decided_at, coalesce(undated, false) AS undated,
            greatest(decided_at, coalesce(starts, decided_at)) AS starts)
    FROM word w LEFT JOIN stay s USING (record)
    WHERE NOT mistaken
),
childhood AS (
    SELECT entity, max(until) AS decides_from FROM spoken WHERE choice = 'child' GROUP BY entity
),
yes AS (
    -- what a guardian said counts for as long as childhood lasts
    SELECT s.* REPLACE (CASE WHEN s."by" = 'guardian' THEN least(s.until, c.decides_from) ELSE s.until END AS until)
    FROM spoken s LEFT JOIN childhood c USING (entity)
    WHERE choice = 'given' AND (
        s."by" IN ('guardian', 'representative')
        OR (s."by" = 'self' AND (c.decides_from IS NULL OR s.decided_at >= c.decides_from)))
),
no AS (
    SELECT
        id, entity, purpose, channel, decided_at, known_at, entry, source, until, undated, "by" = 'self' AS own,
        CASE WHEN choice IN ('leaving', 'erased') THEN 'erasure' ELSE choice END AS kind,
        choice = 'erased' AS gone
    FROM spoken
    WHERE choice IN ('refused', 'withdrawn', 'leaving', 'erased') AND decided_at < $until
),
acts AS (
    SELECT coalesce(w.entity, u.record) AS entity, u.*, f.purpose IS NOT NULL AS needs_no_choice
    FROM uses u
    LEFT JOIN who w ON w.name = u.record
    LEFT JOIN free f ON f.purpose = u.purpose
),
-- A source that tells an older yes again after the no has not taken the no in.
repeated AS (
    SELECT
        y.entity, y.source AS system, 'still_says_yes' AS what, y.purpose, y.channel, y.tx_from AS "at",
        'entry ' || y.entry AS proof, false AS needs_no_choice, y.decided_at AS said_at
    FROM yes y
    WHERE y.tx_from > y.stated_at
),
against AS (
    SELECT
        n.*, a.system, a.what, a."at", a.proof,
        a."at" >= n.decided_at AND NOT EXISTS (
            FROM yes y
            WHERE y.entity = n.entity AND y.purpose = a.purpose AND y.decided_at > n.decided_at AND y.decided_at <= a."at"
                AND (y.until IS NULL OR y.until > a."at") AND y.starts <= a."at" AND n.kind <> 'erasure'
                AND (y."by" = 'self' OR NOT n.own)
                AND (NOT y.undated OR (n.undated AND y.source = n.source AND y.channel = n.channel))
                AND CASE WHEN n.channel = 'any' THEN y.channel IN (a.channel, 'any') ELSE y.channel = n.channel END
        ) AS since_no
    FROM no n
    JOIN acts a ON a.entity = n.entity
        AND (n.purpose = '-' OR a.purpose = n.purpose OR starts_with(a.purpose, n.purpose || '.'))
        AND (n.channel = 'any' OR coalesce(a.channel, 'any') IN (n.channel, 'any'))
        AND (n.until IS NULL OR n.until > a."at")
        AND (n.gone OR NOT a.needs_no_choice)
    UNION ALL
    SELECT n.*, r.system, r.what, r."at", r.proof, true
    FROM no n
    JOIN repeated r ON r.entity = n.entity AND r.system <> n.source AND r.said_at <= n.decided_at AND r."at" > n.known_at
        AND (r.purpose = n.purpose OR starts_with(r.purpose, n.purpose || '.'))
        AND (n.channel = 'any' OR r.channel IN (n.channel, 'any'))
),
told AS (
    SELECT
        entity, kind, purpose, channel, decided_at, known_at, entry, system, gone,
        bool_or(since_no) AS went_on,
        max("at") FILTER (since_no) AS last_after,
        count(*) FILTER (since_no) AS times,
        arg_max(what, "at") FILTER (since_no) AS did,
        arg_max(proof, "at") FILTER (since_no) AS proof,
        max("at") AS last,
        arg_max(proof, "at") AS last_proof
    FROM against
    GROUP BY entity, kind, purpose, channel, decided_at, known_at, entry, system, gone, what = 'still_says_yes'
    UNION ALL
    SELECT
        entity, kind, purpose, channel, decided_at, known_at, entry, 'kite', gone, false, NULL, 0, NULL, NULL, known_at, NULL
    FROM no
    WHERE known_at >= $since AND kind <> 'erasure'
),
-- Several noes are one for what a system did after all of them: the first. A no that a yes ended stands by itself, as
-- it may have been kept although the next one was not.
wanted AS (
    SELECT * FROM told
    WHERE went_on OR NOT $late_only
    WINDOW
        same_thing AS (PARTITION BY entity, kind, purpose, channel, system, gone, did = 'still_says_yes'),
        same_act AS (
            PARTITION BY entity, kind, purpose, channel, system, gone, did = 'still_says_yes', went_on, last_after, proof
            ORDER BY decided_at, known_at
        )
    QUALIFY row_number() OVER same_act = 1 AND (went_on OR NOT bool_or(went_on) OVER same_thing)
)
SELECT c.checked, w.*
FROM (SELECT count(DISTINCT (entity, kind, purpose, channel)) AS checked FROM no WHERE kind <> 'erasure') c
LEFT JOIN wanted w ON true

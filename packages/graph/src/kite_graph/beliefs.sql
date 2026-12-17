-- Facts believed as of ledger batch $batch, which ends at claim $last, and instant $known, over all valid time.
-- Inputs: claims, crosswalk(record, entity, seq, tx_from), policies(one for a predicate, and for a predicate and a table), authorities(source, accuracy, synced_at).
WITH said AS (
    SELECT * FROM claims
    WHERE batch BETWEEN 1 AND $batch AND seq BETWEEN 1 AND $last AND tx_from <= $known
    QUALIFY row_number() OVER (PARTITION BY id ORDER BY seq DESC) = 1
),
-- What a person said is not so, from some day on, though the source says it. Only what was stated before is meant.
denied AS (
    SELECT c.id, min(greatest(d.valid_from, c.valid_from)) AS from_then
    FROM said c
    JOIN said d ON (d.subject, d.predicate, d.qualifiers, d.source) = (c.subject, c.predicate, c.qualifiers, c.source)
        AND coalesce(d.object, d.value) = coalesce(c.object, c.value) AND d.seq > c.seq
        AND (c.valid_to IS NULL OR d.valid_from < c.valid_to) AND (d.valid_to IS NULL OR d.valid_to > c.valid_from)
    WHERE c.op = 'assert' AND d.op = 'deny'
    GROUP BY c.id
),
who AS (
    SELECT record, arg_max(entity, seq) AS entity FROM crosswalk
    WHERE tx_from <= $known AND record IN (SELECT subject FROM said UNION ALL SELECT object FROM said)
    GROUP BY record
),
resolved AS (
    SELECT
        c.id, c.seq, c.source, c.subject AS record, c.predicate, c.qualifiers, c.value, c.valid_from,
        least(c.valid_to, n.from_then) AS valid_to,
        CASE WHEN starts_with(c.lineage, $corrects) THEN substr(c.lineage, length($corrects) + 1) END AS corrected_by,
        c.confidence, c.observed_at, starts_with(c.id, $guess) AS guessed,
        coalesce(c.lineage, c.source) AS voice,
        coalesce(s.entity, c.subject) AS subject,
        coalesce(o.entity, c.object) AS object,
        coalesce(q.functional, p.functional, false) AS functional,
        CASE WHEN q.predicate IS NOT NULL THEN q.half_life_days
            WHEN p.predicate IS NULL THEN 365.0 ELSE p.half_life_days END AS half_life,
        coalesce(q.accept_at, p.accept_at, 0.80) AS accept_at,
        coalesce(q.margin, p.margin, 0.20) AS margin,
        coalesce(q.relevance, p.relevance, 1.0) AS relevance,
        CASE WHEN starts_with(c.lineage, $corrects) THEN $corrected ELSE coalesce(a.accuracy, 0.5) END AS reliability,
        a.synced_at
    FROM said c
    LEFT JOIN who s ON s.record = c.subject
    LEFT JOIN who o ON o.record = c.object
    LEFT JOIN policies p ON p.predicate = c.predicate AND p.kept_in IS NULL
    LEFT JOIN policies q ON q.predicate = c.predicate AND q.kept_in = split_part(c.subject, '/', 1)
    LEFT JOIN authorities a ON a.source = c.source
    LEFT JOIN denied n ON n.id = c.id
    WHERE c.op = 'assert' AND (n.from_then IS NULL OR n.from_then > c.valid_from)
),
-- A source's later word on a record ends its own earlier one, never another source's.
spoken AS (
    SELECT
        *,
        hash(subject, predicate, qualifiers, CASE WHEN functional THEN NULL ELSE coalesce(object, value) END) AS bucket,
        CASE WHEN functional THEN '' ELSE coalesce(object, value) END AS alone,
        coalesce(valid_to, 'infinity'::TIMESTAMPTZ) AS stated_to,
        least(stated_to, CASE WHEN functional THEN coalesce(
            lead(valid_from) OVER (PARTITION BY record, predicate, qualifiers, source ORDER BY valid_from, seq),
            'infinity'::TIMESTAMPTZ) ELSE 'infinity'::TIMESTAMPTZ END) AS until,
        power(2, -greatest(0, epoch($known::TIMESTAMPTZ) - epoch(greatest(observed_at, coalesce(synced_at, observed_at))))
            / (86400 * half_life)) AS decay
    FROM resolved
),
-- What is known to hold from some day on takes the place of what nobody can date, however many repeat that.
known AS (
    SELECT DISTINCT bucket, subject, predicate, qualifiers, coalesce(object, value) AS what, valid_from, until
    FROM spoken
    WHERE functional AND NOT guessed AND valid_from < until
),
overtaken AS (
    SELECT u.id, min(greatest(k.valid_from, u.valid_from)) AS overtaken_at
    FROM spoken u
    JOIN known k ON (k.bucket, k.subject, k.predicate, k.qualifiers) = (u.bucket, u.subject, u.predicate, u.qualifiers)
    WHERE u.functional AND u.guessed AND k.what <> coalesce(u.object, u.value) AND k.until > u.valid_from
    GROUP BY u.id
),
voiced AS (
    SELECT
        * REPLACE (least(until, overtaken_at) AS until),
        coalesce(decay, 1.0) AS freshness,
        CASE WHEN functional
            THEN 1 / 11.0 + (reliability - 1 / 11.0) * confidence * coalesce(decay, 1.0)
            ELSE 0.5 + (reliability - 0.5) * confidence * coalesce(decay, 1.0) END AS accuracy,
        ln(accuracy / (1 - accuracy)) + CASE WHEN functional THEN ln(10) ELSE 0 END AS weight
    FROM spoken
    LEFT JOIN overtaken USING (id)
    WHERE valid_from < least(until, overtaken_at)
),
moments AS (
    SELECT bucket, subject, predicate, qualifiers, alone, valid_from AS moment FROM voiced
    UNION
    SELECT bucket, subject, predicate, qualifiers, alone, until FROM voiced
),
spans AS (
    SELECT *, lead(moment) OVER slot AS next_moment, row_number() OVER slot AS nth
    FROM moments
    WINDOW slot AS (PARTITION BY bucket, subject, predicate, qualifiers, alone ORDER BY moment)
),
-- Both ends of a claim are moments of its slot, so its spans are found by number, not by comparing it with each one.
spanned AS (
    SELECT v.*, unnest(range(a.nth, z.nth)) AS nth
    FROM voiced v
    JOIN spans a ON (a.bucket, a.subject, a.predicate, a.qualifiers, a.alone, a.moment)
        = (v.bucket, v.subject, v.predicate, v.qualifiers, v.alone, v.valid_from)
    JOIN spans z ON (z.bucket, z.subject, z.predicate, z.qualifiers, z.alone, z.moment)
        = (v.bucket, v.subject, v.predicate, v.qualifiers, v.alone, v.until)
),
-- Copies of one origin count once per value: only the strongest speaks.
votes AS (
    SELECT v.*, t.moment, t.next_moment
    FROM spanned v
    JOIN spans t USING (bucket, subject, predicate, qualifiers, alone, nth)
    QUALIFY row_number() OVER (
        PARTITION BY v.subject, v.predicate, v.qualifiers, v.object, v.value, t.moment, v.voice
        ORDER BY v.weight DESC, v.seq DESC) = 1
),
scored AS (
    SELECT
        subject, predicate, object, value, qualifiers, alone, moment AS valid_from, next_moment AS valid_to,
        functional, accept_at, margin, relevance,
        sum(weight ORDER BY id) AS score,
        list({'claim': id, 'record': record, 'source': source, 'accuracy': accuracy, 'freshness': freshness, 'weight': weight,
                'guessed': guessed, 'by': corrected_by}
            ORDER BY weight DESC, id) AS votes
    FROM votes
    GROUP BY ALL
),
tallied AS (
    SELECT *, count(*) OVER rivals AS candidates, max(score) OVER rivals AS top
    FROM scored
    WINDOW rivals AS (PARTITION BY subject, predicate, qualifiers, alone, valid_from)
),
-- Ten unseen values share the probability that the observed ones leave over.
weighed AS (
    SELECT *, CASE WHEN functional
        THEN exp(score - top) / (sum(exp(score - top)) OVER rivals + greatest(0, 11 - candidates) * exp(-top))
        ELSE 1 / (1 + exp(-score)) END AS belief
    FROM tallied
    WINDOW rivals AS (PARTITION BY subject, predicate, qualifiers, alone, valid_from)
),
ranked AS (
    SELECT
        *,
        row_number() OVER race = 1
            AND belief >= accept_at
            AND belief - coalesce(lead(belief) OVER race, 0) >= margin AS wins
    FROM weighed
    WINDOW race AS (
        PARTITION BY subject, predicate, qualifiers, alone, valid_from ORDER BY belief DESC, object, value)
),
judged AS (
    SELECT
        *,
        CASE
            WHEN wins THEN 'accepted'
            WHEN bool_or(wins) OVER (PARTITION BY subject, predicate, qualifiers, alone, valid_from) THEN 'rejected'
            WHEN candidates > 1 THEN 'contested'
            ELSE 'unconfirmed'
        END AS status
    FROM ranked
),
-- A fact splits wherever any claim on its slot starts or ends. It is held for as long as its status stays the same.
breaks AS (
    SELECT *, valid_from IS DISTINCT FROM lag(valid_to) OVER (
        PARTITION BY subject, predicate, qualifiers, object, value, status ORDER BY valid_from) AS starts
    FROM judged
),
runs AS (
    SELECT *, count(*) FILTER (starts) OVER (
        PARTITION BY subject, predicate, qualifiers, object, value, status ORDER BY valid_from) AS run
    FROM breaks
)
SELECT
    subject, predicate, object, value, qualifiers, valid_from, nullif(valid_to, 'infinity'::TIMESTAMPTZ) AS valid_to,
    belief, relevance, votes, status, functional,
    min(valid_from) OVER held AS held_from,
    nullif(max(valid_to) OVER held, 'infinity'::TIMESTAMPTZ) AS held_to
FROM runs
WINDOW held AS (PARTITION BY subject, predicate, qualifiers, object, value, status, run)
ORDER BY subject, predicate, qualifiers, valid_from, belief DESC, object, value

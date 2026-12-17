-- What each person's consent comes to for one purpose and channel.
-- Inputs: asked(person), said (see consent.py), crosswalk(record, entity, seq, tx_from).
-- $known null: everything recorded so far.
WITH stay AS (
    SELECT record, arg_max(entity, seq) AS entity FROM crosswalk
    WHERE $known::TIMESTAMPTZ IS NULL OR tx_from <= $known
    GROUP BY record
),
alive AS (SELECT DISTINCT entity FROM stay),
-- An entity that others replaced stands for every one that has its records now; the strictest of them decides.
heirs AS (
    SELECT DISTINCT c.entity AS retired, s.entity
    FROM crosswalk c
    ANTI JOIN alive a ON a.entity = c.entity
    JOIN stay s ON s.record = c.record
    WHERE $known::TIMESTAMPTZ IS NULL OR c.tx_from <= $known
),
stands_for AS (
    SELECT p.person, coalesce(s.entity, h.entity, p.person) AS entity
    FROM (SELECT DISTINCT person FROM asked WHERE person IS NOT NULL) p
    LEFT JOIN stay s ON s.record = p.person
    LEFT JOIN heirs h ON h.retired = p.person AND s.record IS NULL
),
-- What the ledger has not confirmed yet counts only where it restricts. A yes that was taken back as a mistake stays
-- taken back, however often its source tells it again.
word AS (
    SELECT *, min(tx_from) OVER (PARTITION BY id) AS first_known FROM said
    WHERE ($known::TIMESTAMPTZ IS NULL OR tx_from <= $known) AND (stated OR (choice = 'given') = mistaken)
    QUALIFY row_number() OVER (PARTITION BY id ORDER BY tx_from DESC, stated DESC) = 1
        AND NOT (choice = 'given' AND bool_or(mistaken) OVER (PARTITION BY id))
),
-- Nobody decides in the future: what claims so is as old as when it was known. So a no counts at once, and a yes is no
-- later than the noes of that time, and counts from when it says.
spoken AS (
    SELECT
        coalesce(s.entity, w.record) AS entity, w.* REPLACE (
            least(decided_at, first_known) AS decided_at, coalesce(undated, false) AS undated,
            greatest(decided_at, coalesce(starts, decided_at)) AS starts)
    FROM word w
    LEFT JOIN stay s ON s.record = w.record
    WHERE NOT w.mistaken
),
leaving AS (
    SELECT entity, bool_or(choice = 'erased') AS gone FROM spoken
    WHERE choice IN ('erased', 'leaving') AND decided_at <= $valid
    GROUP BY entity
),
childhood AS (
    SELECT entity, max(until) AS decides_from FROM spoken WHERE choice = 'child' AND decided_at <= $valid GROUP BY entity
),
relevant AS (
    SELECT
        s.*, c.decides_from,
        choice IN ('refused', 'withdrawn') AS is_no,
        until IS NULL OR until > $valid AS lasts,
        -- the last time that this source said that there is no yes any more
        max(decided_at) FILTER (choice = 'ended') OVER (PARTITION BY record, source, purpose, channel) AS ended_here,
        max(decided_at) FILTER (choice = 'ended' AND channel = 'any') OVER (PARTITION BY record, source, purpose) AS ended
    FROM spoken s
    LEFT JOIN childhood c ON c.entity = s.entity
    WHERE choice IN ('given', 'refused', 'withdrawn', 'ended') AND decided_at <= $valid
        AND (channel IN ($channel, 'any') OR $channel = 'any')
),
-- Whoever has grown up decides alone: what a guardian said ended with childhood. Where no birth date is known, the yes
-- of a guardian counts, but never against a no of the person.
sides AS (
    SELECT
        *,
        choice = 'given' AND purpose = $purpose AND lasts AND starts <= $valid
            AND decided_at > greatest(coalesce(ended_here, '-infinity'), coalesce(ended, '-infinity'))
            AND CASE "by"
                WHEN 'self' THEN decides_from IS NULL OR decided_at >= decides_from
                WHEN 'guardian' THEN decides_from IS NULL OR $valid < decides_from
                WHEN 'representative' THEN true
                ELSE false END AS is_yes
    FROM relevant
),
dated AS (
    SELECT
        *,
        max(decided_at) FILTER (is_yes AND NOT undated AND "by" = 'self') OVER here AS own_here,
        max(decided_at) FILTER (is_yes AND NOT undated AND "by" = 'self' AND channel IN ($channel, 'any')) OVER everywhere
            AS own_everywhere,
        max(decided_at) FILTER (is_yes AND NOT undated) OVER here AS any_here,
        max(decided_at) FILTER (is_yes AND NOT undated AND channel IN ($channel, 'any')) OVER everywhere AS any_everywhere,
        -- a yes without a time ends only a no without a time, and only of the same source, which told it later
        max(decided_at) FILTER (is_yes AND undated AND "by" = 'self') OVER (PARTITION BY record, source, channel) AS told
    FROM sides
    WINDOW here AS (PARTITION BY entity, channel), everywhere AS (PARTITION BY entity)
),
-- A no to every channel ends with a later yes; a no to one channel only with a later yes to that channel. A no of the
-- person ends only with their own yes.
noes AS (
    SELECT
        * EXCLUDE (is_no),
        is_no AND NOT (undated AND coalesce(told > decided_at, false)) AND decided_at >= coalesce(
            CASE WHEN "by" = 'self' THEN CASE WHEN channel = 'any' THEN own_everywhere ELSE own_here END
                ELSE CASE WHEN channel = 'any' THEN any_everywhere ELSE any_here END END,
            '-infinity') AS stands
    FROM dated
),
-- Structs compare field by field, so of two statements at one moment it is always the same one that is named. A no that
-- stands when its time is over leaves silence behind: the yes before it does not come back.
heard AS (
    SELECT
        entity,
        max({'decided_at': decided_at, 'source': source}) FILTER (is_yes AND channel IN ($channel, 'any')) AS yes,
        max({'decided_at': decided_at, 'choice': choice, 'source': source, 'purpose': purpose})
            FILTER (stands AND lasts) AS no,
        max(decided_at) FILTER (stands) AS silent_since
    FROM noes
    GROUP BY entity
),
judged AS (
    SELECT
        p.person, coalesce(c.decides_from > $valid, false) AS young,
        h.yes IS NOT NULL AND coalesce(h.yes.decided_at > h.silent_since, true) AS agreed,
        CASE
            WHEN l.gone THEN 'erased'
            WHEN l.entity IS NOT NULL AND $mode <> 'free' THEN 'erasure-asked'
            WHEN young AND $children = 'never' THEN 'child-protected'
            WHEN h.no IS NOT NULL AND $mode <> 'free' THEN 'consent-' || h.no.choice
            WHEN young AND $children = 'guardian' AND NOT agreed THEN 'guardian-needed'
            WHEN $mode = 'free' THEN $free
            WHEN agreed THEN 'consent-given'
            WHEN $mode = 'objection' THEN 'not-objected'
            ELSE 'no-consent'
        END AS rule,
        CASE WHEN rule IN ($free, 'consent-given', 'not-objected') THEN 'allow' ELSE 'refuse' END AS outcome,
        CASE
            WHEN rule = 'consent-given' THEN h.yes.decided_at WHEN rule LIKE 'consent-%' THEN h.no.decided_at
        END AS decided_at,
        CASE WHEN rule = 'consent-given' THEN h.yes.source WHEN rule LIKE 'consent-%' THEN h.no.source END AS source,
        CASE WHEN rule = 'consent-given' THEN $purpose WHEN rule LIKE 'consent-%' THEN h.no.purpose END AS purpose
    FROM stands_for p
    LEFT JOIN heard h ON h.entity = p.entity
    LEFT JOIN childhood c ON c.entity = p.entity
    LEFT JOIN leaving l ON l.entity = p.entity
)
SELECT person, outcome, rule, decided_at, source, purpose
FROM judged
QUALIFY row_number() OVER (PARTITION BY person ORDER BY outcome DESC, rule, decided_at DESC, source, purpose) = 1

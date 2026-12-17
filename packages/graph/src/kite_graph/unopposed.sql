-- Which of the facts that the caller may see stand at $at although Kite knows more than the caller may. Inputs: seen (the
-- facts, with nr), known (everything that is believed), pairs (kept_in, predicate, now: a property that keeps what was
-- said before, and the one that says it today).
WITH stands AS (
    SELECT DISTINCT subject, predicate, qualifiers, coalesce(object, value) AS what, functional, status
    FROM known
    WHERE valid_from <= $at AND (valid_to IS NULL OR valid_to > $at)
),
shown AS (
    SELECT DISTINCT subject, predicate, qualifiers, coalesce(object, value) AS what
    FROM seen
    WHERE valid_from <= $at AND (valid_to IS NULL OR valid_to > $at)
),
hidden AS (
    SELECT * FROM stands s
    WHERE status <> 'rejected' AND NOT EXISTS (
        FROM shown o
        WHERE (o.subject, o.predicate, o.qualifiers, o.what) = (s.subject, s.predicate, s.qualifiers, s.what))
),
opposed AS (  -- by what is said otherwise now
    SELECT subject, predicate, qualifiers, what FROM hidden WHERE functional
    UNION ALL
    SELECT h.subject, p.predicate, h.qualifiers, h.what
    FROM hidden h
    JOIN pairs p ON p.now = h.predicate
        AND p.kept_in = CASE WHEN contains(h.subject, '/') THEN split_part(h.subject, '/', 1) ELSE '' END
)
SELECT m.nr FROM seen m
WHERE m.valid_from > $at OR (m.valid_to IS NOT NULL AND m.valid_to <= $at) OR (
    EXISTS (
        FROM stands s
        WHERE (s.subject, s.predicate, s.qualifiers, s.what)
            = (m.subject, m.predicate, m.qualifiers, coalesce(m.object, m.value)))
    AND NOT EXISTS (
        FROM opposed o
        WHERE (o.subject, o.predicate, o.qualifiers) = (m.subject, m.predicate, m.qualifiers)
            AND o.what <> coalesce(m.object, m.value)))
ORDER BY m.nr

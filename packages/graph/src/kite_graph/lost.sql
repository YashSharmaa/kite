-- How much of what a table's loads have stated so far the rows no longer hold, and when it was last read.
-- Inputs: rows(record), spoken(id, seq, op, subject, valid_to, observed_at).
WITH known AS (
    SELECT subject, arg_max(op, seq) AS op, arg_max(coalesce(valid_to, 'infinity'::TIMESTAMPTZ), seq) AS until
    FROM spoken
    GROUP BY subject, id
),
open AS (
    SELECT DISTINCT subject FROM known WHERE op = 'assert' AND until > $read_at
)
SELECT
    count(*) AS known,
    count(*) FILTER (WHERE record IS NULL) AS missing,
    (SELECT max(observed_at) FROM spoken) AS newest
FROM open
LEFT JOIN (SELECT DISTINCT record FROM rows) ON record = subject

-- Every event with its objects, in order, under the golden entity and under the record that the source named.
-- Inputs: relations, ids(id, entity).
SELECT DISTINCT
    r.happened_at, r.seq, r.event, r.activity, r.object_type, coalesce(w.entity, r.object) AS object, r.object AS record
FROM relations r
LEFT JOIN ids w ON w.id = r.object
ORDER BY r.happened_at, r.seq, r.event, r.object_type, object, record

-- works with: 9
-- Whom and what actions name: ids of records and entities, or the marks that an erasure put in their place. From now on
-- bodies are sealed, which older copies of Kite would read as actions with nothing left to do.
CREATE TABLE kite.action_names (
    tenant int, name text COLLATE "C", action text COLLATE "C", PRIMARY KEY (tenant, name, action)
);
CREATE INDEX action_names_by_action ON kite.action_names (tenant, action);
GRANT SELECT, INSERT, DELETE ON kite.action_names TO kite_app;
ALTER TABLE kite.action_names ENABLE ROW LEVEL SECURITY;
CREATE POLICY one_tenant ON kite.action_names TO kite_app
    USING (tenant = nullif(current_setting('kite.tenant', true), '')::int);

INSERT INTO kite.action_names (tenant, name, action)
SELECT tenant, object, id FROM kite.actions
UNION
SELECT b.tenant, found.id #>> '{}', b.action
FROM (SELECT tenant, id AS action, body FROM kite.actions UNION ALL SELECT tenant, action, body FROM kite.action_entries) b,
    jsonb_path_query(b.body::jsonb, 'strict $.** ? (@.type() == "string")') AS found (id)
WHERE length(found.id #>> '{}') <= 500 AND found.id #>> '{}' !~ '^(kite:|sha256:|\d{4}-\d\d-\d\dT)'
    AND found.id #>> '{}' ~ '^([^:[:space:]]+:(?!//)[^[:space:]].*|ge_(dev_)?[0-9a-f]{32})$';

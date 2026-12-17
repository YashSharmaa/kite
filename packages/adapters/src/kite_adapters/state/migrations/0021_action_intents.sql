-- works with: 21
-- What an action does that may be done only once: a key for each record that it is about, so that what an entity has
-- received still counts once it is merged with another. Older copies of Kite would go on to write the column.
CREATE TABLE kite.action_intents (
    tenant int, key text COLLATE "C", action text COLLATE "C" NOT NULL, PRIMARY KEY (tenant, key)
);
CREATE INDEX action_intents_by_action ON kite.action_intents (tenant, action);
GRANT SELECT, INSERT, DELETE ON kite.action_intents TO kite_app;
ALTER TABLE kite.action_intents ENABLE ROW LEVEL SECURITY;
CREATE POLICY one_tenant ON kite.action_intents TO kite_app
    USING (tenant = nullif(current_setting('kite.tenant', true), '')::int);

INSERT INTO kite.action_intents (tenant, key, action)
SELECT tenant, intent, id FROM kite.actions WHERE intent IS NOT NULL;
ALTER TABLE kite.actions DROP COLUMN intent;

DROP INDEX kite.actions_unsettled;
CREATE INDEX actions_unsettled ON kite.actions (tenant, id)
    WHERE state IN ('checking', 'proposed', 'executing', 'compensating', 'stuck');

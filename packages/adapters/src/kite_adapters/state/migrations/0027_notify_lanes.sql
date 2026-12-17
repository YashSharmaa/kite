-- works with: 22
-- Audiences that are described and not listed: who asked and for whom until they are taken in, and the size that was
-- told, so that no later answer says more. One lane for each sending tool, and one for alerts that come before all.
CREATE TABLE kite.contact_audiences (
    tenant int, message text COLLATE "C", list text COLLATE "C", wish text, size text, least bigint NOT NULL,
    turn bigint NOT NULL DEFAULT 0, at timestamptz NOT NULL, lease timestamptz NOT NULL, problem text,
    PRIMARY KEY (tenant, message, list)
);
CREATE INDEX contact_audiences_waiting ON kite.contact_audiences (tenant, at) WHERE wish IS NOT NULL;
CREATE INDEX contact_errands_lanes ON kite.contact_errands (tenant, system, due)
    WHERE state IN ('waiting', 'asked', 'watched');
CREATE INDEX notify_letters_first ON kite.notify_letters (tenant, due)
    WHERE state IN ('sending', 'waiting') AND pile >= 'rule always/' AND pile < 'rule always0';
CREATE INDEX notify_notices_first ON kite.notify_notices (tenant, due)
    WHERE letter IS NULL AND pile >= 'rule always/' AND pile < 'rule always0';

GRANT SELECT, INSERT, UPDATE, DELETE ON kite.contact_audiences TO kite_app;
GRANT UPDATE ON kite.notify_timers, kite.notify_parked TO kite_app;
ALTER TABLE kite.contact_audiences ENABLE ROW LEVEL SECURITY;
CREATE POLICY one_tenant ON kite.contact_audiences TO kite_app
    USING (tenant = nullif(current_setting('kite.tenant', true), '')::int);

-- works with: 17
-- What each sending tool was last told of each contact, beside what it is to believe, in place of single orders; whose
-- a contact is; audiences that somebody has stopped; and events put aside for the copy that serves their tenant.
ALTER TABLE kite.contacts ADD COLUMN asked timestamptz, ADD COLUMN owner text COLLATE "C" NOT NULL DEFAULT '',
    ADD COLUMN by text COLLATE "C" NOT NULL DEFAULT '', ADD COLUMN round text COLLATE "C" NOT NULL DEFAULT '';
UPDATE kite.contacts SET asked = at;
ALTER TABLE kite.contacts ALTER COLUMN asked SET NOT NULL;
DROP INDEX kite.contacts_open;
DROP INDEX kite.contacts_due;
CREATE INDEX contacts_open ON kite.contacts (tenant, message, at) WHERE state IN ('planned', 'held', 'covered');
CREATE INDEX contacts_due ON kite.contacts (tenant, at) WHERE state IN ('planned', 'held', 'covered');
CREATE INDEX contacts_undecided ON kite.contacts (tenant, id) WHERE decision IS NULL;
CREATE TABLE kite.contact_errands (
    tenant int, contact text COLLATE "C", system text COLLATE "C", audience text COLLATE "C" NOT NULL,
    want text NOT NULL, told text NOT NULL, first text NOT NULL, under text NOT NULL, refused text,
    due timestamptz NOT NULL, lease timestamptz NOT NULL, turn int NOT NULL, state text COLLATE "C" NOT NULL,
    attempts int NOT NULL DEFAULT 0, about text NOT NULL, recall text, erased text,
    PRIMARY KEY (tenant, contact, system)
);
CREATE INDEX contact_errands_open ON kite.contact_errands (tenant, due) WHERE state IN ('waiting', 'asked', 'watched');
CREATE INDEX contact_errands_by_audience ON kite.contact_errands (tenant, system, audience);
CREATE INDEX contact_errands_by_state ON kite.contact_errands (tenant, state, due);
CREATE INDEX contact_errands_erased ON kite.contact_errands (tenant, md5(erased)) WHERE erased IS NOT NULL;
CREATE TABLE kite.contact_stops (
    tenant int, message text COLLATE "C", list text COLLATE "C", by text NOT NULL, at timestamptz NOT NULL,
    each boolean NOT NULL, PRIMARY KEY (tenant, message, list)
);
CREATE TABLE kite.notify_parked (
    tenant int, id text COLLATE "C", at timestamptz NOT NULL, body text NOT NULL, PRIMARY KEY (tenant, id)
);
CREATE INDEX notify_parked_by_time ON kite.notify_parked (tenant, at, id);
-- whoever is held now may still be in the audience of a tool: it is asked once more to leave them out
UPDATE kite.contacts SET decision = NULL WHERE state IN ('planned', 'held', 'covered');
DROP TABLE kite.contact_recalls;

DO $$
DECLARE name text;
BEGIN
    FOREACH name IN ARRAY ARRAY['contact_errands', 'contact_stops', 'notify_parked'] LOOP
        EXECUTE format('GRANT SELECT, INSERT, UPDATE, DELETE ON kite.%I TO kite_app', name);
        EXECUTE format('ALTER TABLE kite.%I ENABLE ROW LEVEL SECURITY', name);
        EXECUTE format('CREATE POLICY one_tenant ON kite.%I TO kite_app
            USING (tenant = nullif(current_setting(''kite.tenant'', true), '''')::int)', name);
    END LOOP;
END $$;

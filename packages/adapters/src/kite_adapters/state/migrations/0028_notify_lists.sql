-- works with: 22
-- Whose audience it is, whether or not anybody is in it: an answer that depends on that would tell who is.
CREATE TABLE kite.contact_lists (
    tenant int, message text COLLATE "C", list text COLLATE "C", owner text NOT NULL, by text NOT NULL,
    PRIMARY KEY (tenant, message, list)
);
INSERT INTO kite.contact_lists (tenant, message, list, owner, by)
    SELECT DISTINCT ON (tenant, message, list) tenant, message, list, owner, by FROM kite.contacts
    WHERE list IS NOT NULL ORDER BY tenant, message, list, by;
GRANT SELECT, INSERT, DELETE ON kite.contact_lists TO kite_app;
ALTER TABLE kite.contact_lists ENABLE ROW LEVEL SECURITY;
CREATE POLICY one_tenant ON kite.contact_lists TO kite_app
    USING (tenant = nullif(current_setting('kite.tenant', true), '')::int);

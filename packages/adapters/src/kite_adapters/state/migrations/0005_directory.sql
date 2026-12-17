-- works with: 1
-- People and groups. `folded` is the name as it is compared. What a person signs in with and who is in a group stand in
-- tables of their own: with row level security PostgreSQL uses no GIN index, as its operators could leak a row.
CREATE SEQUENCE kite.directory_versions;
CREATE TABLE kite.directory_entries (
    tenant int, kind text COLLATE "C", id text COLLATE "C", folded text COLLATE "C" NOT NULL,
    external_id text COLLATE "C", source text COLLATE "C" NOT NULL, deleted boolean NOT NULL,
    version bigint NOT NULL, written text COLLATE "C" NOT NULL, created timestamptz NOT NULL, updated timestamptz NOT NULL,
    body text NOT NULL, PRIMARY KEY (tenant, kind, id)
);
CREATE UNIQUE INDEX directory_names ON kite.directory_entries (tenant, kind, folded) WHERE NOT deleted;
CREATE UNIQUE INDEX directory_external_ids ON kite.directory_entries (tenant, kind, external_id) WHERE NOT deleted;
CREATE INDEX directory_names_ever ON kite.directory_entries (tenant, kind, folded);
CREATE INDEX directory_external_ids_ever ON kite.directory_entries (tenant, kind, external_id);
CREATE TABLE kite.directory_subjects (
    tenant int, subject text COLLATE "C", person text COLLATE "C", PRIMARY KEY (tenant, subject, person)
);
CREATE INDEX directory_subjects_by_person ON kite.directory_subjects (tenant, person);
CREATE TABLE kite.directory_members (
    tenant int, member text COLLATE "C", grp text COLLATE "C", place int NOT NULL, PRIMARY KEY (tenant, member, grp)
);
CREATE INDEX directory_members_by_group ON kite.directory_members (tenant, grp, place);
CREATE TABLE kite.used_credentials (
    tenant int, digest text COLLATE "C", until timestamptz NOT NULL, PRIMARY KEY (tenant, digest)
);
CREATE INDEX used_credentials_by_end ON kite.used_credentials (tenant, until);

GRANT USAGE ON SEQUENCE kite.directory_versions TO kite_app;
DO $$
DECLARE
    name text;
    granted text;
BEGIN
    FOR name, granted IN VALUES
        ('directory_entries', 'SELECT, INSERT, UPDATE, DELETE'), ('directory_subjects', 'SELECT, INSERT, DELETE'),
        ('directory_members', 'SELECT, INSERT, UPDATE, DELETE'), ('used_credentials', 'SELECT, INSERT, UPDATE, DELETE')
    LOOP
        EXECUTE format('GRANT %s ON kite.%I TO kite_app', granted, name);
        EXECUTE format('ALTER TABLE kite.%I ENABLE ROW LEVEL SECURITY', name);
        EXECUTE format('CREATE POLICY one_tenant ON kite.%I TO kite_app
            USING (tenant = nullif(current_setting(''kite.tenant'', true), '''')::int)', name);
    END LOOP;
END $$;

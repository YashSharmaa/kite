-- works with: 12
-- The keys of people's records. Generation 0 makes the names under which they are kept, and never changes; the highest
-- wraps new keys. All of them are wrapped with the customer's master key, which the database never sees.
CREATE TABLE kite.subject_roots (
    tenant int, generation int, master text COLLATE "C" NOT NULL, wrapped bytea NOT NULL, PRIMARY KEY (tenant, generation)
);
-- `wrapped` is NULL once the key is destroyed, and stays so. Rows are cleaned at once, so that little of an old key
-- remains in the files.
CREATE TABLE kite.subject_keys (
    tenant int, name bytea, generation int NOT NULL, wrapped bytea, PRIMARY KEY (tenant, name)
) WITH (autovacuum_vacuum_threshold = 0, autovacuum_vacuum_scale_factor = 0);
CREATE TABLE kite.subject_epochs (tenant int PRIMARY KEY, epoch bigint NOT NULL);
CREATE FUNCTION kite.subject_key_stays_destroyed() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'a destroyed key is never made again' USING ERRCODE = 'KT004';
END $$;
CREATE TRIGGER stays_destroyed BEFORE UPDATE ON kite.subject_keys
    FOR EACH ROW WHEN (OLD.wrapped IS NULL AND NEW.wrapped IS NOT NULL)
    EXECUTE FUNCTION kite.subject_key_stays_destroyed();

GRANT SELECT, INSERT ON kite.subject_roots TO kite_app;
GRANT SELECT, INSERT, UPDATE (wrapped) ON kite.subject_keys TO kite_app;
GRANT SELECT, INSERT, UPDATE ON kite.subject_epochs TO kite_app;
DO $$
DECLARE name text;
BEGIN
    FOREACH name IN ARRAY ARRAY['subject_roots', 'subject_keys', 'subject_epochs'] LOOP
        EXECUTE format('ALTER TABLE kite.%I ENABLE ROW LEVEL SECURITY', name);
        EXECUTE format('CREATE POLICY one_tenant ON kite.%I TO kite_app
            USING (tenant = nullif(current_setting(''kite.tenant'', true), '''')::int)', name);
    END LOOP;
END $$;

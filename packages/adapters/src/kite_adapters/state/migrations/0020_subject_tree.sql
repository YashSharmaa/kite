-- works with: 20
-- The keys of people's records come from one tree for each tenant, and only what is left of it after the destroyed keys
-- is kept (kite_privacy.keytree and keygaps say how). Records from before keep the key of their own in subject_keys;
-- none is added there. Older code would make such a key for somebody who has one from the tree already, so it stops.
CREATE TABLE kite.subject_gaps (
    tenant int, after bytea, until bytea NOT NULL, epoch bigint NOT NULL, generation int NOT NULL, near bytea NOT NULL,
    far bytea NOT NULL, PRIMARY KEY (tenant, after)
) WITH (toast_tuple_target = 256, autovacuum_vacuum_threshold = 0, autovacuum_vacuum_scale_factor = 0);
ALTER TABLE kite.subject_gaps ALTER near SET STORAGE PLAIN, ALTER far SET STORAGE EXTERNAL;
ALTER TABLE kite.subject_epochs ADD tree boolean NOT NULL DEFAULT false, ADD destroyed bigint NOT NULL DEFAULT 0;

-- A gap only ever gets smaller, and none goes away: joining two of them would bring a destroyed key back.
CREATE FUNCTION kite.subject_gap_shrinks() RETURNS trigger LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
BEGIN
    IF NEW.after <> OLD.after OR NEW.epoch < OLD.epoch OR NEW.until <> OLD.until AND (
        NEW.until = '' OR OLD.until <> '' AND NEW.until > OLD.until OR NEW.until <= OLD.after
    ) THEN
        RAISE EXCEPTION 'a destroyed key is never made again' USING ERRCODE = 'KT004';
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER shrinks BEFORE UPDATE ON kite.subject_gaps FOR EACH ROW EXECUTE FUNCTION kite.subject_gap_shrinks();
CREATE FUNCTION kite.subject_epoch_grows() RETURNS trigger LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
BEGIN
    IF NEW.epoch < OLD.epoch OR NEW.destroyed < OLD.destroyed OR OLD.tree AND NOT NEW.tree THEN
        RAISE EXCEPTION 'a destroyed key is never made again' USING ERRCODE = 'KT004';
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER grows BEFORE UPDATE ON kite.subject_epochs FOR EACH ROW EXECUTE FUNCTION kite.subject_epoch_grows();

REVOKE INSERT, UPDATE ON kite.subject_keys FROM kite_app;
GRANT DELETE ON kite.subject_keys TO kite_app;
GRANT SELECT, INSERT, UPDATE ON kite.subject_gaps TO kite_app;
ALTER TABLE kite.subject_gaps ENABLE ROW LEVEL SECURITY;
CREATE POLICY one_tenant ON kite.subject_gaps TO kite_app
    USING (tenant = nullif(current_setting('kite.tenant', true), '')::int);

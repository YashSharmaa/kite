-- works with: 9
-- An erasure puts a mark in the place of the ids of a person. A grant stays as it was made but for that and its reason.
CREATE FUNCTION kite.guard_override_unchanged() RETURNS trigger LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
BEGIN
    IF NEW.body <> OLD.body AND (
        NEW.body::jsonb ->> 'reason' <> 'taken out by an erasure'
        OR NEW.body::jsonb - '{reason,objects}'::text[] <> OLD.body::jsonb - '{reason,objects}'::text[]
        OR jsonb_array_length(NEW.body::jsonb -> 'objects') <> jsonb_array_length(OLD.body::jsonb -> 'objects')
    ) THEN
        RAISE EXCEPTION 'an override is not rewritten' USING ERRCODE = 'KT003';
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER unchanged BEFORE UPDATE ON kite.guard_overrides
    FOR EACH ROW EXECUTE FUNCTION kite.guard_override_unchanged();
GRANT UPDATE (key) ON kite.guard_steps TO kite_app; -- the key of a state taken over from the log names its record
GRANT UPDATE (body) ON kite.guard_overrides TO kite_app;
GRANT DELETE ON kite.guard_refusals TO kite_app;

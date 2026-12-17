-- works with: 1
-- A grant stays as it was made. The one change it may see is an erasure: ids of people give way to their pseudonyms and
-- texts to nothing. With the old ids and texts put back, the new version has to be the old one again.
CREATE FUNCTION kite.put_back(before jsonb, after jsonb, named text[], said text[]) RETURNS jsonb
LANGUAGE plpgsql IMMUTABLE AS $$
DECLARE
    path text;
    gone CONSTANT text := '^(aud:[0-9a-f]{32}|erased)$';
    result jsonb := after - 'erased_at';
BEGIN
    FOREACH path IN ARRAY named LOOP  -- a pseudonym itself gives way to nothing: another one would be somebody else
        IF after #>> path::text[] ~ gone AND before #>> path::text[] !~ gone THEN
            result := jsonb_set(result, path::text[], coalesce(before #> path::text[], 'null'), false);
        END IF;
    END LOOP;
    FOREACH path IN ARRAY said LOOP
        IF after #>> path::text[] = '' THEN
            result := jsonb_set(result, path::text[], coalesce(before #> path::text[], 'null'), false);
        END IF;
    END LOOP;
    RETURN result;
END $$;
CREATE FUNCTION kite.emergency_grants_unchanged() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    body jsonb := OLD.body::jsonb;
    opened text[];
BEGIN
    IF NEW.body = OLD.body AND (OLD.revoked IS NULL OR NEW.revoked = OLD.revoked)
        AND (OLD.review IS NULL OR NEW.review = OLD.review) THEN
        RETURN NEW;
    END IF;
    SELECT coalesce(array_agg(format('{scope,records,%s}', n)), '{}') INTO opened
        FROM generate_series(0, jsonb_array_length(coalesce(body #> '{scope,records}', '[]')) - 1) AS n;
    IF NEW.body::jsonb ->> 'erased_at' IS NULL
        OR kite.put_back(body, NEW.body::jsonb, opened || '{"{grantee,id}","{scope,entity,id}"}'::text[], '{"{reason}"}')
            IS DISTINCT FROM body - 'erased_at'
        OR kite.put_back(OLD.revoked::jsonb, NEW.revoked::jsonb, '{"{by,id}"}', '{"{reason}"}')
            IS DISTINCT FROM OLD.revoked::jsonb
        OR kite.put_back(OLD.review::jsonb, NEW.review::jsonb, '{"{reviewer,id}"}', '{"{note}"}')
            IS DISTINCT FROM OLD.review::jsonb THEN
        RAISE EXCEPTION 'an emergency grant is not rewritten' USING ERRCODE = 'KT003';
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER unchanged BEFORE UPDATE ON kite.emergency_grants
    FOR EACH ROW EXECUTE FUNCTION kite.emergency_grants_unchanged();
GRANT UPDATE (body) ON kite.emergency_grants TO kite_app;

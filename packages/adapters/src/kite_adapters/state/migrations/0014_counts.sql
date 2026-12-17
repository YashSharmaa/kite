-- works with: 12
-- What an action is judged by is counted as it happens, so that the answer takes no longer as the history grows. The
-- database counts, so copies of Kite from before this count too.
CREATE TABLE kite.action_counts (
    tenant int, type text COLLATE "C", digest text COLLATE "C", committed bigint NOT NULL,
    PRIMARY KEY (tenant, type, digest)
) WITH (fillfactor = 50);
CREATE TABLE kite.forecast_counts (
    tenant int, model text COLLATE "C", held bigint NOT NULL, missed bigint NOT NULL, PRIMARY KEY (tenant, model)
) WITH (fillfactor = 50);

CREATE FUNCTION kite.count_committed(tenant int, type text, digest text, n int) RETURNS void
LANGUAGE sql SET search_path = pg_catalog, pg_temp AS $$
    INSERT INTO kite.action_counts AS c VALUES (tenant, type, digest, n)
    ON CONFLICT ON CONSTRAINT action_counts_pkey DO UPDATE SET committed = c.committed + excluded.committed
$$;
CREATE FUNCTION kite.count_forecast(tenant int, model text, outcome text, n int) RETURNS void
LANGUAGE sql SET search_path = pg_catalog, pg_temp AS $$
    INSERT INTO kite.forecast_counts AS c
    SELECT tenant, model, CASE outcome WHEN 'ok' THEN n ELSE 0 END, CASE outcome WHEN 'failed' THEN n ELSE 0 END
    WHERE model IS NOT NULL AND outcome IN ('ok', 'failed')
    ON CONFLICT ON CONSTRAINT forecast_counts_pkey
    DO UPDATE SET held = c.held + excluded.held, missed = c.missed + excluded.missed
$$;

CREATE FUNCTION kite.action_counted() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
DECLARE measured text;
BEGIN
    IF (OLD.state, OLD.type, OLD.digest) IS DISTINCT FROM (NEW.state, NEW.type, NEW.digest) THEN
        IF OLD.state = 'committed' AND OLD.digest IS NOT NULL THEN
            PERFORM kite.count_committed(OLD.tenant, OLD.type, OLD.digest, -1);
        END IF;
        IF NEW.state = 'committed' AND NEW.digest IS NOT NULL THEN
            PERFORM kite.count_committed(NEW.tenant, NEW.type, NEW.digest, 1);
        END IF;
    END IF;
    IF OLD.model IS DISTINCT FROM NEW.model THEN
        SELECT e.outcome INTO measured FROM kite.action_entries e
        WHERE e.tenant = NEW.tenant AND e.action = NEW.id AND e.key = 'forecast';
        PERFORM kite.count_forecast(NEW.tenant, OLD.model, measured, -1);
        PERFORM kite.count_forecast(NEW.tenant, NEW.model, measured, 1);
    END IF;
    RETURN NULL;
END $$;
CREATE FUNCTION kite.forecast_counted() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
BEGIN
    PERFORM kite.count_forecast(a.tenant, a.model, NEW.outcome, 1)
    FROM kite.actions a WHERE a.tenant = NEW.tenant AND a.id = NEW.action;
    RETURN NULL;
END $$;
REVOKE ALL ON FUNCTION kite.count_committed, kite.count_forecast, kite.action_counted, kite.forecast_counted FROM PUBLIC;
-- An action starts out as proposed, so only a change of it can count.
CREATE TRIGGER counted AFTER UPDATE OF state, type, digest, model ON kite.actions
    FOR EACH ROW EXECUTE FUNCTION kite.action_counted();
CREATE TRIGGER counted AFTER INSERT ON kite.action_entries
    FOR EACH ROW WHEN (NEW.key = 'forecast') EXECUTE FUNCTION kite.forecast_counted();

INSERT INTO kite.action_counts SELECT tenant, type, digest, count(*) FROM kite.actions
    WHERE state = 'committed' AND digest IS NOT NULL GROUP BY tenant, type, digest;
INSERT INTO kite.forecast_counts
    SELECT tenant, a.model, count(*) FILTER (WHERE e.outcome = 'ok'), count(*) FILTER (WHERE e.outcome = 'failed')
    FROM kite.actions a JOIN kite.action_entries e USING (tenant)
    WHERE e.action = a.id AND e.key = 'forecast' AND a.model IS NOT NULL GROUP BY tenant, a.model;

CREATE INDEX actions_by_risk ON kite.actions (tenant, type, object, requester, begun) INCLUDE (state, loss, id);
DROP INDEX kite.actions_by_type, kite.actions_by_model;
-- A page of the directory is found, and all of it counted, without reading the entries.
CREATE INDEX directory_pages ON kite.directory_entries (tenant, kind, id) INCLUDE (source) WHERE NOT deleted;

DO $$
DECLARE name text;
BEGIN
    FOREACH name IN ARRAY ARRAY['action_counts', 'forecast_counts'] LOOP
        EXECUTE format('GRANT SELECT ON kite.%I TO kite_app', name);
        EXECUTE format('ALTER TABLE kite.%I ENABLE ROW LEVEL SECURITY', name);
        EXECUTE format('CREATE POLICY one_tenant ON kite.%I TO kite_app
            USING (tenant = nullif(current_setting(''kite.tenant'', true), '''')::int)', name);
    END LOOP;
END $$;

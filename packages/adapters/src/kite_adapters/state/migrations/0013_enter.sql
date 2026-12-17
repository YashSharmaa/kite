-- works with: 12
-- Every transaction says which version of the code it comes from, so that a copy which is running while the tables are
-- upgraded stops when it does not work with them any more. Code from before this can only say nothing: it is taken for
-- the last version that did.
CREATE FUNCTION kite.enter(tenant text, known int, register boolean, code int) RETURNS int
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
DECLARE found int;
BEGIN
    IF code < (SELECT max(works_with) FROM kite.migrations) THEN
        RAISE EXCEPTION 'the tables do not work with this version of Kite any more' USING ERRCODE = 'KT005';
    END IF;
    SELECT t.id INTO found FROM kite.tenants t WHERE t.name = tenant;
    IF found IS NULL AND register THEN
        INSERT INTO kite.tenants (name) VALUES (tenant) ON CONFLICT DO NOTHING;
        SELECT t.id INTO found FROM kite.tenants t WHERE t.name = tenant;
    END IF;
    IF known IS NOT NULL AND known IS DISTINCT FROM found THEN
        RAISE EXCEPTION 'the tenant has another number' USING ERRCODE = 'KT001';
    END IF;
    PERFORM set_config('kite.tenant', coalesce(found::text, ''), true);
    RETURN found;
END $$;
REVOKE ALL ON FUNCTION kite.enter(text, int, boolean, int) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION kite.enter(text, int, boolean, int) TO kite_app;
CREATE OR REPLACE FUNCTION kite.enter(tenant text, known int, register boolean) RETURNS int
LANGUAGE sql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS 'SELECT kite.enter(tenant, known, register, 12)';

-- works with: 30
-- What Kite goes on reading beside bound tables. Times are microseconds since 1970.
CREATE TABLE kite.feed_places (
    tenant int, feed text COLLATE "C", name text COLLATE "C", source text COLLATE "C" NOT NULL, position text NOT NULL,
    holder text COLLATE "C" NOT NULL, until bigint NOT NULL, again_at bigint, whole_at bigint, at bigint,
    failures int NOT NULL, problem text NOT NULL, done bigint NOT NULL, refused bigint NOT NULL, lost bigint NOT NULL,
    lag_s double precision, PRIMARY KEY (tenant, feed, name)
);
-- `body` is sealed, or names the object that holds it. `told`: whether others know of this version; `known`: of any.
CREATE TABLE kite.feed_texts (
    tenant int, id text COLLATE "C", feed text COLLATE "C" NOT NULL, source text COLLATE "C" NOT NULL,
    thread text COLLATE "C", version text COLLATE "C" NOT NULL, modified bigint NOT NULL, seen bigint NOT NULL,
    changed bigint NOT NULL, body text, unread int NOT NULL, told int NOT NULL, known int NOT NULL,
    PRIMARY KEY (tenant, id)
);
CREATE INDEX feed_texts_untold ON kite.feed_texts (tenant, feed, changed) WHERE told = 0;
CREATE INDEX feed_texts_by_feed ON kite.feed_texts (tenant, feed, seen);
CREATE INDEX feed_texts_by_source ON kite.feed_texts (tenant, source, id);
CREATE INDEX feed_texts_by_thread ON kite.feed_texts (tenant, thread, id) WHERE thread IS NOT NULL;
CREATE INDEX feed_texts_unread ON kite.feed_texts (tenant, id) WHERE unread = 1;
CREATE TABLE kite.feed_about (
    tenant int, record text COLLATE "C", id text COLLATE "C", PRIMARY KEY (tenant, record, id)
);
CREATE INDEX feed_about_by_id ON kite.feed_about (tenant, id);
CREATE TABLE kite.feed_queries (
    tenant int, id text COLLATE "C", source text COLLATE "C" NOT NULL, body text NOT NULL, runs bigint NOT NULL,
    people bigint NOT NULL, first bigint NOT NULL, last bigint NOT NULL, PRIMARY KEY (tenant, id)
);
CREATE INDEX feed_queries_by_runs ON kite.feed_queries (tenant, runs);
CREATE INDEX feed_queries_by_last ON kite.feed_queries (tenant, last);
-- `total`: what a source counts since it began to count; -1 where it tells single runs.
CREATE TABLE kite.feed_askers (
    tenant int, query text COLLATE "C", person text COLLATE "C", runs bigint NOT NULL, total bigint NOT NULL,
    first bigint NOT NULL, last bigint NOT NULL, PRIMARY KEY (tenant, query, person)
);
DO $$
DECLARE name text;
BEGIN
    FOREACH name IN ARRAY ARRAY['feed_places', 'feed_texts', 'feed_about', 'feed_queries', 'feed_askers'] LOOP
        EXECUTE format('GRANT SELECT, INSERT, UPDATE, DELETE ON kite.%I TO kite_app', name);
        EXECUTE format('ALTER TABLE kite.%I ENABLE ROW LEVEL SECURITY', name);
        EXECUTE format('CREATE POLICY one_tenant ON kite.%I TO kite_app
            USING (tenant = nullif(current_setting(''kite.tenant'', true), '''')::int)', name);
    END LOOP;
END $$;

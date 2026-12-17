-- works with: 30
-- What the company's own identity service says, who has to be looked at again because of it, and notes: what was read,
-- doubts that somebody raised, and where the crosswalk is published.
CREATE TABLE kite.identity_said (
    tenant int, feed bigint, "row" text COLLATE "C", subject text COLLATE "C" NOT NULL, object text COLLATE "C",
    label text, scope text, valid_from timestamptz, valid_to timestamptz, confidence float8,
    PRIMARY KEY (tenant, feed, "row")
);
CREATE INDEX identity_said_subject ON kite.identity_said (tenant, subject);
CREATE INDEX identity_said_object ON kite.identity_said (tenant, object) WHERE object IS NOT NULL;
CREATE TABLE kite.identity_due (
    tenant int, seq bigint GENERATED ALWAYS AS IDENTITY, subject text COLLATE "C" NOT NULL, at timestamptz NOT NULL,
    PRIMARY KEY (tenant, seq)
);
CREATE INDEX identity_due_at ON kite.identity_due (tenant, at, seq);
CREATE INDEX identity_due_subject ON kite.identity_due (tenant, subject);
CREATE TABLE kite.identity_notes (tenant int, key text COLLATE "C", text text NOT NULL, PRIMARY KEY (tenant, key));
CREATE TABLE kite.identity_book (tenant int PRIMARY KEY, position bigint NOT NULL);
DO $$
DECLARE name text;
BEGIN
    FOREACH name IN ARRAY ARRAY['identity_said', 'identity_due', 'identity_notes', 'identity_book'] LOOP
        EXECUTE format('GRANT SELECT, INSERT, UPDATE, DELETE ON kite.%I TO kite_app', name);
        EXECUTE format('ALTER TABLE kite.%I ENABLE ROW LEVEL SECURITY', name);
        EXECUTE format('CREATE POLICY one_tenant ON kite.%I TO kite_app
            USING (tenant = nullif(current_setting(''kite.tenant'', true), '''')::int)', name);
    END LOOP;
END $$;

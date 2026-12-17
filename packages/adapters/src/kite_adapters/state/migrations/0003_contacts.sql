-- works with: 1
-- Alerts to staff and what is planned for people (kite_notify), and emergency access (kite_governance).
CREATE TABLE kite.notify_happenings (
    tenant int, id text COLLATE "C", kind text COLLATE "C" NOT NULL, name text COLLATE "C" NOT NULL,
    about text COLLATE "C" NOT NULL, at timestamptz NOT NULL, body text NOT NULL, PRIMARY KEY (tenant, id)
);
CREATE INDEX notify_happenings_by_time ON kite.notify_happenings (tenant, kind, at, id);
CREATE INDEX notify_happenings_by_age ON kite.notify_happenings (tenant, at);
CREATE INDEX notify_happenings_by_about ON kite.notify_happenings (tenant, about);
CREATE TABLE kite.notify_states (
    tenant int, kind text COLLATE "C", name text COLLATE "C", about text COLLATE "C", state text COLLATE "C" NOT NULL,
    at timestamptz NOT NULL, happening text COLLATE "C" NOT NULL, PRIMARY KEY (tenant, kind, name, about)
);
CREATE INDEX notify_states_by_happening ON kite.notify_states (tenant, happening);
CREATE INDEX notify_states_by_about ON kite.notify_states (tenant, about);
CREATE TABLE kite.notify_timers (
    tenant int, rule text COLLATE "C", happening text COLLATE "C", step int, due timestamptz NOT NULL,
    PRIMARY KEY (tenant, rule, happening, step)
);
CREATE INDEX notify_timers_by_due ON kite.notify_timers (tenant, due);
CREATE INDEX notify_timers_by_happening ON kite.notify_timers (tenant, happening);
-- One row for each person and cause, so nobody is told twice of one thing.
CREATE TABLE kite.notify_notices (
    tenant int, cause text COLLATE "C", person text COLLATE "C", way text COLLATE "C", pile text COLLATE "C" NOT NULL,
    due timestamptz NOT NULL, letter text COLLATE "C", acknowledged timestamptz, body text NOT NULL,
    PRIMARY KEY (tenant, cause, person, way)
);
CREATE INDEX notify_notices_waiting ON kite.notify_notices (tenant, due) WHERE letter IS NULL;
CREATE INDEX notify_notices_by_pile ON kite.notify_notices (tenant, person, pile) WHERE letter IS NULL;
CREATE INDEX notify_notices_by_letter ON kite.notify_notices (tenant, letter);
CREATE INDEX notify_notices_by_person ON kite.notify_notices (tenant, person);
CREATE TABLE kite.notify_letters (
    tenant int, id text COLLATE "C", person text COLLATE "C" NOT NULL, pile text COLLATE "C" NOT NULL,
    state text COLLATE "C" NOT NULL, due timestamptz NOT NULL, channel text COLLATE "C", fence int NOT NULL,
    attempts int NOT NULL DEFAULT 0, at timestamptz, ref text, problem text, PRIMARY KEY (tenant, id)
);
-- Two copies cannot both begin a letter to one person about the same: the database lets the first one win.
CREATE UNIQUE INDEX notify_letters_one_open ON kite.notify_letters (tenant, person, pile)
    WHERE state IN ('sending', 'waiting');
CREATE INDEX notify_letters_open ON kite.notify_letters (tenant, due) WHERE state IN ('sending', 'waiting');
CREATE INDEX notify_letters_by_person ON kite.notify_letters (tenant, person, pile, at);
CREATE INDEX notify_letters_by_age ON kite.notify_letters (tenant, at);
CREATE TABLE kite.notify_profiles (tenant int, person text COLLATE "C", body text NOT NULL, PRIMARY KEY (tenant, person));
CREATE TABLE kite.notify_secrets (tenant int, name text COLLATE "C", value bytea NOT NULL, PRIMARY KEY (tenant, name));

CREATE TABLE kite.contacts (
    tenant int, id text COLLATE "C", person text COLLATE "C" NOT NULL, message text COLLATE "C" NOT NULL,
    channel text COLLATE "C" NOT NULL, at timestamptz NOT NULL, language text, address text, system text, list text,
    state text COLLATE "C" NOT NULL DEFAULT 'planned', revision bigint NOT NULL DEFAULT 0, decision text,
    shown text COLLATE "C" NOT NULL DEFAULT 'planned', sent timestamptz, reached boolean NOT NULL DEFAULT false,
    PRIMARY KEY (tenant, id)
);
CREATE INDEX contacts_by_person ON kite.contacts (tenant, person, at);
CREATE INDEX contacts_by_time ON kite.contacts (tenant, (coalesce(sent, at)));
CREATE INDEX contacts_by_message ON kite.contacts (tenant, message, list);
CREATE INDEX contacts_open ON kite.contacts (tenant, message, at) WHERE state NOT IN ('sent', 'gone');
CREATE INDEX contacts_due ON kite.contacts (tenant, at) WHERE state NOT IN ('sent', 'gone');
CREATE INDEX contacts_to_show ON kite.contacts (tenant, id) WHERE shown <> state;
CREATE TABLE kite.contact_recalls (
    tenant int, id text COLLATE "C", contact text COLLATE "C" NOT NULL, state text COLLATE "C" NOT NULL,
    due timestamptz NOT NULL, lease timestamptz NOT NULL, body text NOT NULL, PRIMARY KEY (tenant, id)
);
CREATE INDEX contact_recalls_open ON kite.contact_recalls (tenant, due) WHERE state IN ('waiting', 'asked');
CREATE INDEX contact_recalls_by_contact ON kite.contact_recalls (tenant, contact, state);
CREATE INDEX contact_recalls_by_state ON kite.contact_recalls (tenant, state, due);
CREATE TABLE kite.contact_plans (
    tenant int, person text COLLATE "C", digest text COLLATE "C", body text NOT NULL, PRIMARY KEY (tenant, person, digest)
);
CREATE TABLE kite.contact_erasures (
    tenant int, id text COLLATE "C", pseudonyms text[] NOT NULL, what text NOT NULL, count int NOT NULL,
    at timestamptz NOT NULL, digest text NOT NULL, PRIMARY KEY (tenant, id)
);
CREATE TABLE kite.contact_refreshes (tenant int PRIMARY KEY, at timestamptz NOT NULL);
CREATE TABLE kite.contact_positions (
    tenant int, source text COLLATE "C", position bigint NOT NULL, lease timestamptz NOT NULL,
    PRIMARY KEY (tenant, source)
);

-- `body` is the grant as it was made; what happened to it later stands beside it and is written once.
CREATE TABLE kite.emergency_grants (
    tenant int, id text COLLATE "C", drill boolean NOT NULL, granted_at timestamptz NOT NULL,
    review_due timestamptz NOT NULL, body text NOT NULL, revoked text, review text, PRIMARY KEY (tenant, id)
);
CREATE INDEX emergency_grants_unreviewed ON kite.emergency_grants (tenant, review_due, id) WHERE review IS NULL;
CREATE FUNCTION kite.emergency_grants_kept() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP <> 'DELETE' THEN
        RAISE EXCEPTION 'emergency grants are not taken away' USING ERRCODE = 'KT003';
    END IF;
    IF OLD.granted_at > now() - interval '6 years' THEN
        RAISE EXCEPTION 'emergency grants are kept for six years' USING ERRCODE = 'KT003';
    END IF;
    RETURN OLD;
END $$;
CREATE TRIGGER kept BEFORE DELETE ON kite.emergency_grants
    FOR EACH ROW EXECUTE FUNCTION kite.emergency_grants_kept();
CREATE TRIGGER kept_truncate BEFORE TRUNCATE ON kite.emergency_grants
    FOR EACH STATEMENT EXECUTE FUNCTION kite.emergency_grants_kept();

DO $$
DECLARE
    name text;
    granted text;
BEGIN
    FOR name, granted IN VALUES
        ('notify_happenings', 'SELECT, INSERT, DELETE'), ('notify_states', 'SELECT, INSERT, UPDATE, DELETE'),
        ('notify_timers', 'SELECT, INSERT, DELETE'), ('notify_notices', 'SELECT, INSERT, UPDATE, DELETE'),
        ('notify_letters', 'SELECT, INSERT, UPDATE, DELETE'), ('notify_profiles', 'SELECT, INSERT, UPDATE, DELETE'),
        ('notify_secrets', 'SELECT, INSERT'), ('contacts', 'SELECT, INSERT, UPDATE, DELETE'),
        ('contact_recalls', 'SELECT, INSERT, UPDATE, DELETE'), ('contact_plans', 'SELECT, INSERT, UPDATE, DELETE'),
        ('contact_erasures', 'SELECT, INSERT'), ('contact_refreshes', 'SELECT, INSERT, UPDATE'),
        ('contact_positions', 'SELECT, INSERT, UPDATE'), ('emergency_grants', 'SELECT, INSERT, UPDATE (revoked, review)')
    LOOP
        EXECUTE format('GRANT %s ON kite.%I TO kite_app', granted, name);
        EXECUTE format('ALTER TABLE kite.%I ENABLE ROW LEVEL SECURITY', name);
        EXECUTE format('CREATE POLICY one_tenant ON kite.%I TO kite_app
            USING (tenant = nullif(current_setting(''kite.tenant'', true), '''')::int)', name);
    END LOOP;
END $$;

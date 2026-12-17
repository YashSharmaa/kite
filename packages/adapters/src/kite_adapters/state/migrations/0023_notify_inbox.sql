-- works with: 22
-- When somebody opened a letter in their inbox.
ALTER TABLE kite.notify_letters ADD COLUMN opened timestamptz;
CREATE INDEX notify_letters_unread ON kite.notify_letters (tenant, person) WHERE opened IS NULL;

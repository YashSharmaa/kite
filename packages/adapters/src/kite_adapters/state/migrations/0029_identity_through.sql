-- works with: 25
-- A load that has given its turn back still resolves what was left: it stays known until it is through.
ALTER TABLE kite.identity_loads ALTER COLUMN ends DROP NOT NULL;

-- works with: 7
-- Questions for stewards are ranked by how many pairs of records the answer decides.
DROP INDEX kite.identity_matches_open;
DROP INDEX kite.identity_matches_open_by_type;
CREATE INDEX identity_matches_open ON kite.identity_matches (tenant, rank, probability, low, high)
    WHERE rank IS NOT NULL;
CREATE INDEX identity_matches_open_by_type ON kite.identity_matches (tenant, type, rank, probability, low, high)
    WHERE rank IS NOT NULL;
-- Of any two entities one question stays, and its rank counts pairs of records; a first load can make many at once.
ALTER TABLE kite.identity_matches ALTER COLUMN rank TYPE bigint;

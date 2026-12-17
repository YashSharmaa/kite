-- works with: 10
-- Every move of one record, for questions about a few people among millions.
CREATE INDEX identity_crosswalk_record ON kite.identity_crosswalk (tenant, rid, seq);

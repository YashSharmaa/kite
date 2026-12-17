-- works with: 26
-- An action that everybody has agreed to is `approved` until it begins. Older copies of Kite do not know this state.
DROP INDEX kite.actions_unsettled;
CREATE INDEX actions_unsettled ON kite.actions (tenant, id)
    WHERE state IN ('checking', 'proposed', 'approved', 'executing', 'compensating', 'stuck');

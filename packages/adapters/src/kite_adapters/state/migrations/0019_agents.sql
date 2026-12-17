-- works with: 1
-- A schema of its own for what libraries keep in tables that they make themselves, such as tasks of agents and shared
-- rate limits. Kite may create there and nowhere else.
CREATE SCHEMA IF NOT EXISTS kite_agents;
REVOKE ALL ON SCHEMA kite_agents FROM PUBLIC;
GRANT USAGE, CREATE ON SCHEMA kite_agents TO kite_app;

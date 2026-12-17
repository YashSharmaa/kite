"""Kite's own state in PostgreSQL 15 or later, shared by any number of copies: who is who, which steps were taken, which
actions are under way. One pool and one schema for all of it; the database itself keeps the tenants apart."""

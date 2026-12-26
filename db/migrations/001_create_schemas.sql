-- Monarch 0.4.0 PostgreSQL Pre-Provision Migration 001: Isolated Schemas
-- Production runs pre-provisioned migrations rather than startup auto-DDL (R-23).
-- Same database, dual-schema isolation:
--   monarch_journal  : Tier-1 authoritative EventSourcedBehavior journal, tags, and snapshots
--   monarch_readside : Tier-3 rebuildable projection offsets, management state, and read tables

CREATE SCHEMA IF NOT EXISTS monarch_journal;
CREATE SCHEMA IF NOT EXISTS monarch_readside;

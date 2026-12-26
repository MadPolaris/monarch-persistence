-- Monarch 0.4.0 PostgreSQL Pre-Provision Migration 003: Akka Projection JDBC 1.2.5 Official Schema
-- Exact column-for-column parity with akka-projection-jdbc 1.2.5 PostgresDialect
-- Scoped to schema monarch_readside (same DB & TX as monarch_rs_* for exactlyOnce).

CREATE TABLE IF NOT EXISTS monarch_readside.akka_projection_offset_store (
  projection_name VARCHAR(255) NOT NULL,
  projection_key VARCHAR(255) NOT NULL,
  current_offset VARCHAR(255) NOT NULL,
  manifest VARCHAR(4) NOT NULL,
  mergeable BOOLEAN NOT NULL,
  last_updated BIGINT NOT NULL,
  PRIMARY KEY(projection_name, projection_key)
);

CREATE INDEX IF NOT EXISTS projection_name_index
  ON monarch_readside.akka_projection_offset_store (projection_name);

CREATE TABLE IF NOT EXISTS monarch_readside.akka_projection_management (
  projection_name VARCHAR(255) NOT NULL,
  projection_key VARCHAR(255) NOT NULL,
  paused BOOLEAN NOT NULL,
  last_updated BIGINT NOT NULL,
  PRIMARY KEY(projection_name, projection_key)
);

-- Monarch 0.4.0 PostgreSQL Pre-Provision Migration 005: L1 Spatial Custody ReadSide Materialized Views
-- Scoped to schema monarch_readside (same DB & ACID TX as akka_projection_offset_store and 004_monarch_readside_tables_pg.sql).

CREATE TABLE IF NOT EXISTS monarch_readside.monarch_rs_custody_pool_view (
  pool_id VARCHAR(255) PRIMARY KEY,
  zone_kind VARCHAR(32) NOT NULL,
  bound_area_id VARCHAR(255),
  pool_phase VARCHAR(32) NOT NULL,
  updated_at_millis BIGINT NOT NULL,
  last_global_seq BIGINT NOT NULL,
  payload_json TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_custody_pool_bound_area ON monarch_readside.monarch_rs_custody_pool_view (bound_area_id);
CREATE INDEX IF NOT EXISTS idx_custody_pool_phase ON monarch_readside.monarch_rs_custody_pool_view (pool_phase);

CREATE TABLE IF NOT EXISTS monarch_readside.monarch_rs_delivery_transfer_view (
  transfer_id VARCHAR(255) PRIMARY KEY,
  process_batch_id VARCHAR(255) NOT NULL,
  work_order_id VARCHAR(255) NOT NULL,
  custody_stage VARCHAR(32) NOT NULL,
  verification_status VARCHAR(32) NOT NULL,
  updated_at_millis BIGINT NOT NULL,
  last_global_seq BIGINT NOT NULL,
  payload_json TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_transfer_work_order ON monarch_readside.monarch_rs_delivery_transfer_view (work_order_id);
CREATE INDEX IF NOT EXISTS idx_transfer_batch ON monarch_readside.monarch_rs_delivery_transfer_view (process_batch_id);
CREATE INDEX IF NOT EXISTS idx_transfer_stage ON monarch_readside.monarch_rs_delivery_transfer_view (custody_stage);

CREATE TABLE IF NOT EXISTS monarch_readside.monarch_rs_custody_rebatch_view (
  rebatch_id VARCHAR(255) PRIMARY KEY,
  work_order_id VARCHAR(255) NOT NULL,
  rebatch_phase VARCHAR(32) NOT NULL,
  verification_status VARCHAR(32) NOT NULL,
  updated_at_millis BIGINT NOT NULL,
  last_global_seq BIGINT NOT NULL,
  payload_json TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_rebatch_work_order ON monarch_readside.monarch_rs_custody_rebatch_view (work_order_id);
CREATE INDEX IF NOT EXISTS idx_rebatch_phase ON monarch_readside.monarch_rs_custody_rebatch_view (rebatch_phase);

-- Monarch 0.4.0 PostgreSQL Pre-Provision Migration 004: Monarch ReadSide Single-Slot Materialized Views
-- Scoped to schema monarch_readside (same DB & ACID TX as akka_projection_offset_store).
-- Single-slot design (Barry 2026-12-27): rebuild stops projection, clears views, calls official
-- Akka ProjectionManagement.clearOffset(projectionId), and replays from seq 1 while API reports Rebuilding/Replay.

CREATE TABLE IF NOT EXISTS monarch_readside.monarch_rs_projection_meta (
  singleton_id VARCHAR(64) PRIMARY KEY,
  projection_phase VARCHAR(32) NOT NULL,
  halt_reason VARCHAR(64) NOT NULL,
  rebuild_operator_id VARCHAR(255) NOT NULL,
  rebuild_reason TEXT NOT NULL,
  journal_cursor_caught_up INTEGER NOT NULL,
  last_global_seq BIGINT NOT NULL,
  side_branch_count BIGINT NOT NULL,
  grouping_load_count BIGINT NOT NULL,
  aggregate_versions_json TEXT NOT NULL,
  invariant_witness_json TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS monarch_readside.monarch_rs_work_order_view (
  work_order_id VARCHAR(255) PRIMARY KEY,
  phase VARCHAR(32) NOT NULL,
  activation_key VARCHAR(255) NOT NULL,
  updated_at_millis BIGINT NOT NULL,
  last_global_seq BIGINT NOT NULL,
  payload_json TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_wo_phase ON monarch_readside.monarch_rs_work_order_view (phase);
CREATE INDEX IF NOT EXISTS idx_wo_activation_key ON monarch_readside.monarch_rs_work_order_view (activation_key);

CREATE TABLE IF NOT EXISTS monarch_readside.monarch_rs_lot_view (
  original_lot_id VARCHAR(255) PRIMARY KEY,
  work_order_id VARCHAR(255) NOT NULL,
  is_runnable INTEGER NOT NULL,
  updated_at_millis BIGINT NOT NULL,
  last_global_seq BIGINT NOT NULL,
  payload_json TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_lot_work_order ON monarch_readside.monarch_rs_lot_view (work_order_id);
CREATE INDEX IF NOT EXISTS idx_lot_runnable ON monarch_readside.monarch_rs_lot_view (is_runnable);

CREATE TABLE IF NOT EXISTS monarch_readside.monarch_rs_control_plane_view (
  singleton_id VARCHAR(64) PRIMARY KEY,
  updated_at_millis BIGINT NOT NULL,
  last_global_seq BIGINT NOT NULL,
  payload_json TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS monarch_readside.monarch_rs_equipment_area_view (
  area_id VARCHAR(255) PRIMARY KEY,
  updated_at_millis BIGINT NOT NULL,
  last_global_seq BIGINT NOT NULL,
  payload_json TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS monarch_readside.monarch_rs_timeline_view (
  entry_idx BIGINT PRIMARY KEY,
  global_seq BIGINT NOT NULL,
  occurred_at_millis BIGINT NOT NULL,
  correlation_id VARCHAR(255) NOT NULL,
  lane VARCHAR(32) NOT NULL,
  aggregate_type VARCHAR(64) NOT NULL,
  aggregate_id VARCHAR(255) NOT NULL,
  event_type VARCHAR(255) NOT NULL,
  payload_json TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_timeline_global_seq ON monarch_readside.monarch_rs_timeline_view (global_seq, entry_idx);
CREATE INDEX IF NOT EXISTS idx_timeline_correlation ON monarch_readside.monarch_rs_timeline_view (correlation_id, global_seq);
CREATE INDEX IF NOT EXISTS idx_timeline_aggregate ON monarch_readside.monarch_rs_timeline_view (aggregate_id, global_seq);
CREATE INDEX IF NOT EXISTS idx_timeline_occurred ON monarch_readside.monarch_rs_timeline_view (occurred_at_millis);

CREATE TABLE IF NOT EXISTS monarch_readside.monarch_rs_invariant_violation_view (
  violation_id VARCHAR(255) PRIMARY KEY,
  global_seq BIGINT NOT NULL,
  invariant_code VARCHAR(64) NOT NULL,
  payload_json TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_violation_seq ON monarch_readside.monarch_rs_invariant_violation_view (global_seq);

CREATE TABLE IF NOT EXISTS monarch_readside.monarch_rs_split_merge_edge (
  edge_id VARCHAR(255) PRIMARY KEY,
  work_order_id VARCHAR(255) NOT NULL,
  original_lot_id VARCHAR(255) NOT NULL,
  global_seq BIGINT NOT NULL,
  payload_json TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_edge_lot ON monarch_readside.monarch_rs_split_merge_edge (original_lot_id, global_seq);
CREATE INDEX IF NOT EXISTS idx_edge_work_order ON monarch_readside.monarch_rs_split_merge_edge (work_order_id, global_seq);

CREATE TABLE IF NOT EXISTS monarch_readside.monarch_rs_branch_view (
  branch_id VARCHAR(255) PRIMARY KEY,
  work_order_id VARCHAR(255) NOT NULL,
  original_lot_id VARCHAR(255) NOT NULL,
  counts_toward_conservation INTEGER NOT NULL,
  payload_json TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_branch_lot ON monarch_readside.monarch_rs_branch_view (original_lot_id, branch_id);

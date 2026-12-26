-- Monarch 0.4.0 PostgreSQL Pre-Provision Migration 004: Monarch ReadSide Materialized Views & Blue-Green Slots
-- Scoped to schema monarch_readside (same DB & ACID TX as akka_projection_offset_store).
-- Dual-slot (Blue/Green) pointer enables zero-downtime full replay rebuilds with I-1..I-10 verification.

CREATE TABLE IF NOT EXISTS monarch_readside.monarch_rs_active_slot (
  pointer_id VARCHAR(64) PRIMARY KEY,
  active_slot VARCHAR(16) NOT NULL
);
INSERT INTO monarch_readside.monarch_rs_active_slot (pointer_id, active_slot)
VALUES ('active-slot', 'Blue')
ON CONFLICT (pointer_id) DO NOTHING;

CREATE TABLE IF NOT EXISTS monarch_readside.monarch_rs_projection_meta (
  slot_name VARCHAR(16) NOT NULL,
  singleton_id VARCHAR(64) NOT NULL,
  projection_phase VARCHAR(32) NOT NULL,
  halt_reason VARCHAR(64) NOT NULL,
  rebuild_shadow_ready INTEGER NOT NULL,
  rebuild_operator_id VARCHAR(255) NOT NULL,
  rebuild_reason TEXT NOT NULL,
  active_slot VARCHAR(16) NOT NULL,
  journal_cursor_caught_up INTEGER NOT NULL,
  last_global_seq BIGINT NOT NULL,
  side_branch_count BIGINT NOT NULL,
  grouping_load_count BIGINT NOT NULL,
  aggregate_versions_json TEXT NOT NULL,
  invariant_witness_json TEXT NOT NULL,
  PRIMARY KEY (slot_name, singleton_id)
);

CREATE TABLE IF NOT EXISTS monarch_readside.monarch_rs_work_order_view (
  slot_name VARCHAR(16) NOT NULL,
  work_order_id VARCHAR(255) NOT NULL,
  phase VARCHAR(32) NOT NULL,
  activation_key VARCHAR(255) NOT NULL,
  updated_at_millis BIGINT NOT NULL,
  last_global_seq BIGINT NOT NULL,
  payload_json TEXT NOT NULL,
  PRIMARY KEY (slot_name, work_order_id)
);
CREATE INDEX IF NOT EXISTS idx_wo_phase ON monarch_readside.monarch_rs_work_order_view (slot_name, phase);
CREATE INDEX IF NOT EXISTS idx_wo_activation_key ON monarch_readside.monarch_rs_work_order_view (slot_name, activation_key);

CREATE TABLE IF NOT EXISTS monarch_readside.monarch_rs_lot_view (
  slot_name VARCHAR(16) NOT NULL,
  original_lot_id VARCHAR(255) NOT NULL,
  work_order_id VARCHAR(255) NOT NULL,
  is_runnable INTEGER NOT NULL,
  updated_at_millis BIGINT NOT NULL,
  last_global_seq BIGINT NOT NULL,
  payload_json TEXT NOT NULL,
  PRIMARY KEY (slot_name, original_lot_id)
);
CREATE INDEX IF NOT EXISTS idx_lot_work_order ON monarch_readside.monarch_rs_lot_view (slot_name, work_order_id);
CREATE INDEX IF NOT EXISTS idx_lot_runnable ON monarch_readside.monarch_rs_lot_view (slot_name, is_runnable);

CREATE TABLE IF NOT EXISTS monarch_readside.monarch_rs_control_plane_view (
  slot_name VARCHAR(16) NOT NULL,
  singleton_id VARCHAR(64) NOT NULL,
  updated_at_millis BIGINT NOT NULL,
  last_global_seq BIGINT NOT NULL,
  payload_json TEXT NOT NULL,
  PRIMARY KEY (slot_name, singleton_id)
);

CREATE TABLE IF NOT EXISTS monarch_readside.monarch_rs_equipment_area_view (
  slot_name VARCHAR(16) NOT NULL,
  area_id VARCHAR(255) NOT NULL,
  updated_at_millis BIGINT NOT NULL,
  last_global_seq BIGINT NOT NULL,
  payload_json TEXT NOT NULL,
  PRIMARY KEY (slot_name, area_id)
);

CREATE TABLE IF NOT EXISTS monarch_readside.monarch_rs_timeline_view (
  slot_name VARCHAR(16) NOT NULL,
  entry_idx BIGINT NOT NULL,
  global_seq BIGINT NOT NULL,
  occurred_at_millis BIGINT NOT NULL,
  correlation_id VARCHAR(255) NOT NULL,
  lane VARCHAR(32) NOT NULL,
  aggregate_type VARCHAR(64) NOT NULL,
  aggregate_id VARCHAR(255) NOT NULL,
  event_type VARCHAR(255) NOT NULL,
  payload_json TEXT NOT NULL,
  PRIMARY KEY (slot_name, entry_idx)
);
CREATE INDEX IF NOT EXISTS idx_timeline_global_seq ON monarch_readside.monarch_rs_timeline_view (slot_name, global_seq, entry_idx);
CREATE INDEX IF NOT EXISTS idx_timeline_correlation ON monarch_readside.monarch_rs_timeline_view (slot_name, correlation_id, global_seq);
CREATE INDEX IF NOT EXISTS idx_timeline_aggregate ON monarch_readside.monarch_rs_timeline_view (slot_name, aggregate_id, global_seq);
CREATE INDEX IF NOT EXISTS idx_timeline_occurred ON monarch_readside.monarch_rs_timeline_view (slot_name, occurred_at_millis);

CREATE TABLE IF NOT EXISTS monarch_readside.monarch_rs_invariant_violation_view (
  slot_name VARCHAR(16) NOT NULL,
  violation_id VARCHAR(255) NOT NULL,
  global_seq BIGINT NOT NULL,
  invariant_code VARCHAR(64) NOT NULL,
  payload_json TEXT NOT NULL,
  PRIMARY KEY (slot_name, violation_id)
);
CREATE INDEX IF NOT EXISTS idx_violation_seq ON monarch_readside.monarch_rs_invariant_violation_view (slot_name, global_seq);

CREATE TABLE IF NOT EXISTS monarch_readside.monarch_rs_split_merge_edge (
  slot_name VARCHAR(16) NOT NULL,
  edge_id VARCHAR(255) NOT NULL,
  work_order_id VARCHAR(255) NOT NULL,
  original_lot_id VARCHAR(255) NOT NULL,
  global_seq BIGINT NOT NULL,
  payload_json TEXT NOT NULL,
  PRIMARY KEY (slot_name, edge_id)
);
CREATE INDEX IF NOT EXISTS idx_edge_lot ON monarch_readside.monarch_rs_split_merge_edge (slot_name, original_lot_id, global_seq);
CREATE INDEX IF NOT EXISTS idx_edge_work_order ON monarch_readside.monarch_rs_split_merge_edge (slot_name, work_order_id, global_seq);

CREATE TABLE IF NOT EXISTS monarch_readside.monarch_rs_branch_view (
  slot_name VARCHAR(16) NOT NULL,
  branch_id VARCHAR(255) NOT NULL,
  work_order_id VARCHAR(255) NOT NULL,
  original_lot_id VARCHAR(255) NOT NULL,
  counts_toward_conservation INTEGER NOT NULL,
  payload_json TEXT NOT NULL,
  PRIMARY KEY (slot_name, branch_id)
);
CREATE INDEX IF NOT EXISTS idx_branch_lot ON monarch_readside.monarch_rs_branch_view (slot_name, original_lot_id, branch_id);

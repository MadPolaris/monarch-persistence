/**
 * Centralized constants, reject codes, table names, SSE events, and UI thresholds (R-21 / R-30).
 * Zero magic numbers or scattered inline error strings are permitted outside this pool.
 */

export const MonitorRejectCodes = {
  // MonitorUi.SwitchMode (10 rules)
  UI_INVALID_REPLAY_SEQ: "UI_INVALID_REPLAY_SEQ",
  UI_CONTROL_FORBIDDEN_IN_REPLAY: "UI_CONTROL_FORBIDDEN_IN_REPLAY",
  UI_CONTROL_FORBIDDEN_WHEN_HALTED: "UI_CONTROL_FORBIDDEN_WHEN_HALTED",
  UI_CONTROL_AUTHZ_REQUIRED: "UI_CONTROL_AUTHZ_REQUIRED",
  UI_CONTROL_TOKEN_ROLE_MISMATCH: "UI_CONTROL_TOKEN_ROLE_MISMATCH",

  // MonitorUi.ApplyProjectionPatch (16 rules)
  UI_PATCH_MODE_MISMATCH: "UI_PATCH_MODE_MISMATCH",
  UI_ZERO_ITEM_BATCH_FORBIDDEN: "UI_ZERO_ITEM_BATCH_FORBIDDEN",
  UI_SYNTHETIC_HISTORY_TIMESTAMP_FORBIDDEN: "UI_SYNTHETIC_HISTORY_TIMESTAMP_FORBIDDEN",
  UI_ESCALATION_AUTO_RELEASE_FORBIDDEN: "UI_ESCALATION_AUTO_RELEASE_FORBIDDEN",
  UI_NEGATIVE_METRIC_FORBIDDEN: "UI_NEGATIVE_METRIC_FORBIDDEN",
  UI_CONWIP_FORMULA_MISMATCH: "UI_CONWIP_FORMULA_MISMATCH",
  UI_DEV_COUNT_DIVERGENT: "UI_DEV_COUNT_DIVERGENT",

  // MonitorUi.SubmitControlAction (12 rules)
  UI_CONTROL_DISABLED_IN_REPLAY: "UI_CONTROL_DISABLED_IN_REPLAY",
  UI_CONTROL_REQUIRES_CONTROL_MODE: "UI_CONTROL_REQUIRES_CONTROL_MODE",
  UI_CONTROL_BLOCKED_BY_PROJECTION_HALT: "UI_CONTROL_BLOCKED_BY_PROJECTION_HALT",
  UI_AUDIT_OPERATOR_REQUIRED: "UI_AUDIT_OPERATOR_REQUIRED",
  UI_AUDIT_REASON_REQUIRED: "UI_AUDIT_REASON_REQUIRED",
  UI_ARBITRARY_HOLD_CLEAR_FORBIDDEN: "UI_ARBITRARY_HOLD_CLEAR_FORBIDDEN",
  UI_GLOBAL_BREAKPOINT_FORBIDDEN: "UI_GLOBAL_BREAKPOINT_FORBIDDEN",
  UI_TARGET_ENTRY_NOT_FOUND: "UI_TARGET_ENTRY_NOT_FOUND",
  UI_TARGET_IDENTITY_MISMATCH: "UI_TARGET_IDENTITY_MISMATCH",
  BREAKPOINT_HOLD_NOT_FOUND: "BREAKPOINT_HOLD_NOT_FOUND",

  // MonitorUi.SubmitEquipmentControlAction (18 rules — Wave 2b3)
  UI_EQUIPMENT_START_FORBIDDEN: "UI_EQUIPMENT_START_FORBIDDEN",
  CAPABILITY_NOT_SUPPORTED: "CAPABILITY_NOT_SUPPORTED",
  INVALID_STATE: "INVALID_STATE",
  HOST_INVALID_VERIFICATION_RESOLUTION: "HOST_INVALID_VERIFICATION_RESOLUTION",
  HOST_NOT_IN_VERIFICATION: "HOST_NOT_IN_VERIFICATION",

  // MonitorUi.ConfigureSplitMergeDrawer (6 rules)
  UI_DUAL_BANDWIDTH_ENCODING_FORBIDDEN: "UI_DUAL_BANDWIDTH_ENCODING_FORBIDDEN",
  UI_CROSS_WO_MERGE_EDGE_FORBIDDEN: "UI_CROSS_WO_MERGE_EDGE_FORBIDDEN",
  UI_LOT_NOT_FOUND: "UI_LOT_NOT_FOUND",
  UI_LOT_IDENTITY_MISMATCH: "UI_LOT_IDENTITY_MISMATCH",
  UI_INVALID_BRANCH_COUNT: "UI_INVALID_BRANCH_COUNT",

  // MonitorUi.RenderSpatialCustody (23 rules — Wave 2b4)
  UI_SPATIAL_CONSERVATION_HALT: "UI_SPATIAL_CONSERVATION_HALT",
  UI_SPATIAL_NEGATIVE_METRIC: "UI_SPATIAL_NEGATIVE_METRIC",
  UI_SPATIAL_INVALID_POOL_CAP: "UI_SPATIAL_INVALID_POOL_CAP",
  UI_SPATIAL_CAP_EXCEEDED: "UI_SPATIAL_CAP_EXCEEDED",
  UI_SPATIAL_I11_MISMATCH: "UI_SPATIAL_I11_MISMATCH",
  UI_UX2_INFLIGHT_BADGE_MISMATCH: "UI_UX2_INFLIGHT_BADGE_MISMATCH",
  UI_UX1_UNIT_CONTEXT_MISSING: "UI_UX1_UNIT_CONTEXT_MISSING",
  UI_CUSTODY_HIGHLIGHT_TARGET_MISSING: "UI_CUSTODY_HIGHLIGHT_TARGET_MISSING",

  // Protocol / Transport Boundary Reject Codes
  UI_INVALID_JSON_SYNTAX: "UI_INVALID_JSON_SYNTAX",
  UI_INVALID_SCHEMA_PAYLOAD: "UI_INVALID_SCHEMA_PAYLOAD",
  UI_HTTP_REQUEST_FAILED: "UI_HTTP_REQUEST_FAILED",
  UI_SSE_STREAM_DISCONNECTED: "UI_SSE_STREAM_DISCONNECTED",
  UI_CONTROL_ACTION_FAILED: "UI_CONTROL_ACTION_FAILED",
} as const;

export type MonitorRejectCode =
  (typeof MonitorRejectCodes)[keyof typeof MonitorRejectCodes];

export const MonitorTableNames = {
  WorkOrderView: "WorkOrderView",
  LotView: "LotView",
  ControlPlaneView: "ControlPlaneView",
  EquipmentAreaView: "EquipmentAreaView",
  TimelineView: "TimelineView",
  InvariantViolationView: "InvariantViolationView",
  SplitMergeEdge: "SplitMergeEdge",
  BranchView: "BranchView",
  CustodyPoolView: "CustodyPoolView",
  DeliveryTransferView: "DeliveryTransferView",
  CustodyReBatchView: "CustodyReBatchView",
} as const;

export const MonitorSseEventNames = {
  Patch: "patch",
  SnapshotRequired: "snapshot-required",
  Heartbeat: "heartbeat",
} as const;

export const MonitorSseOps = {
  Upsert: "upsert",
  Delete: "delete",
} as const;

export const MonitorEndpoints = {
  Health: "/monitor/health",
  Snapshot: "/monitor/snapshot",
  Stream: "/monitor/stream",
  ControlPlane: "/monitor/control-plane",
  Timeline: "/monitor/timeline",
  Violations: "/monitor/violations",
  Lots: "/monitor/lots",
  Custody: "/monitor/custody",
  Transfers: "/monitor/transfers",
} as const;

export const ControlEndpoints = {
  Policies: "/control/breakpoints/policies",
  RotationsInitiate: "/control/rotations/initiate",
  LotsPrefix: "/control/lots",
  AreasPrefix: "/control/areas",
  DefaultDispositionSummary: "OPERATOR_DISPOSITION",
} as const;

export const MonitorThresholds = {
  CanvasWidth4K: 2400,
  CanvasHeight4K: 1350,
  MinViewportScale: 0.25,
  MaxViewportScale: 1.6,
  PercentScale: 100,
  DefaultPageLimit: 50,
  MaxPageLimit: 500,
  HealthPollIntervalMs: 3000,
  AuxPollInitialDelayMs: 250,
  MaxBranchHydrationLots: 10,
  SseReconnectDelayMs: 2000,
  LagDegradedThresholdMs: 5000,
  EscalationRemind15mMs: 900000,
  EscalationOps60mMs: 3600000,
  AreaNearFullPct: 90,
  HttpOkMin: 200,
  HttpOkMax: 299,
  FingerprintPreviewLength: 12,
} as const;

export const MonitorStoreActionTypes = {
  SnapshotLoaded: "SNAPSHOT_LOADED",
  AuxViewsLoaded: "AUX_VIEWS_LOADED",
  ReplayFixtureLoaded: "REPLAY_FIXTURE_LOADED",
  SseMessage: "SSE_MESSAGE",
  SwitchMode: "SWITCH_MODE",
  SubmitControl: "SUBMIT_CONTROL",
  SubmitEquipmentControl: "SUBMIT_EQUIPMENT_CONTROL",
  ControlActionResult: "CONTROL_ACTION_RESULT",
  ConfigureSplitMerge: "CONFIGURE_SPLIT_MERGE",
  RenderSpatialCustody: "RENDER_SPATIAL_CUSTODY",
} as const;

export const MonitorStatusLabels = {
  InvariantPass: "PASS",
  InvariantFailHalted: "FAIL_HALTED",
  InvariantI11: "I-11",
  ExecIdle: "Idle",
  ExecRunning: "Running",
  ExecPaused: "Paused",
  OccAvailable: "Available",
  OccOccupied: "Occupied",
  OccPostConditioning: "PostConditioning",
  MaintenanceNormal: "Normal",
  MaintenanceDraining: "Draining",
  VerificationConfirmedNotStarted: "ConfirmedNotStarted",
  VerificationConfirmedStoppedAwaitingUnload: "ConfirmedStoppedAwaitingUnload",
  PhaseRunning: "Running",
  PhaseHalted: "Halted",
  PhaseRebuilding: "Rebuilding",
  HealthHealthy: "Healthy",
  HealthLagging: "Lagging",
  HealthHalted: "Halted",
  ModeLive: "Live",
  ModeReplay: "Replay",
  AuthzReadOnly: "ReadOnly",
  AuthzControl: "Control",
  ConnConnected: "Connected",
  ConnDegradedLag: "DegradedLag",
  ConnDisconnected: "Disconnected",
  ConnSnapshotRequired: "SnapshotRequired",
  ConnProjectionHalted: "ProjectionHalted",
  AxisEventOrder: "EventOrder",
  AxisWallTime: "WallTime",
  BandwidthItems: "Items",
  BandwidthAmountMinor: "AmountMinor",
  EscalationNone: "None",
  EscalationRemind15m: "Remind15m",
  EscalationEscalated60m: "Escalated60m",
  TargetDataSourceMode: "dataSourceMode",
  TargetAuthzMode: "authzMode",
  TargetConnectionState: "connectionState",
  LotBpPaused: "BP_PAUSED",
  PoolPhaseActive: "Active",
  PoolPhaseDraining: "Draining",
  PoolPhaseClosed: "Closed",
  SlotStateReserved: "Reserved",
  SlotStateOccupied: "Occupied",
  DwellAlertNone: "None",
  DwellAlertWarning: "Warning",
  DwellAlertEscalated: "Escalated",
  TransferStagePlanned: "Planned",
  TransferStageAcquiring: "Acquiring",
  TransferStageInTransit: "InTransit",
  TransferStageDepositing: "Depositing",
  TransferStageDelivered: "Delivered",
  TransferStageAbortedAtSource: "AbortedAtSource",
  TransferBindingReserved: "Reserved",
  TransferBindingUnbound: "Unbound",
  VerificationClear: "Clear",
  VerificationRequired: "VerificationRequired",
  ZoneSharedStaging: "SharedStaging",
  ReBatchPhaseLockingSources: "LockingSources",
  ReBatchPhaseCompleted: "Completed",
  ReBatchPhaseAborted: "Aborted",
} as const;

import { z } from "zod";
import {
  AreaIdSchema,
  BranchIdSchema,
  BreakpointRuleIdSchema,
  EquipmentAreaBatchIdSchema,
  EquipmentIdSchema,
  ExecutionTokenIdSchema,
  ForkIdSchema,
  HoldIdSchema,
  IntSchema,
  LotIdSchema,
  NodeIdSchema,
  NonNegIntSchema,
  OriginalLotIdSchema,
  PosIntSchema,
  ProcessBatchIdSchema,
  WorkOrderIdSchema,
} from "./brandSchemas";
import { MonitorRejectCodes, type MonitorRejectCode } from "./monitorConstants";

/**
 * Fail-closed Zod schemas for core read-table views & branded domain IDs
 * matching Scala `ReadSideJsonCodecs` byte-for-byte (R-21 / R-30 / R-38).
 */

// --- 1. Branded Domain Identifiers (Single-Source re-export from brandSchemas.ts) ---

export {
  AreaIdSchema,
  BranchIdSchema,
  BreakpointRuleIdSchema,
  EquipmentAreaBatchIdSchema,
  EquipmentIdSchema,
  ExecutionTokenIdSchema,
  ForkIdSchema,
  HoldIdSchema,
  IntSchema,
  LotIdSchema,
  NodeIdSchema,
  NonNegIntSchema,
  OriginalLotIdSchema,
  PosIntSchema,
  ProcessBatchIdSchema,
  WorkOrderIdSchema,
  type AreaId,
  type BranchId,
  type BreakpointRuleId,
  type EquipmentAreaBatchId,
  type EquipmentId,
  type ExecutionTokenId,
  type ForkId,
  type HoldId,
  type LotId,
  type NodeId,
  type OriginalLotId,
  type ProcessBatchId,
  type WorkOrderId,
} from "./brandSchemas";

// --- 2. Strict Closed Enums (Scala Rule 10 fail-closed parity) ---

export const DataSourceModeSchema = z.enum(["Live", "Replay"]);
export const AuthzModeSchema = z.enum(["ReadOnly", "Control"]);
export const ConnectionStateSchema = z.enum([
  "Connected",
  "DegradedLag",
  "Disconnected",
  "SnapshotRequired",
  "ProjectionHalted",
]);
export const TimelineAxisModeSchema = z.enum(["EventOrder", "WallTime"]);
export const BandwidthEncodingSchema = z.enum(["Items", "AmountMinor"]);
export const UiEscalationLevelSchema = z.enum(["None", "Remind15m", "Escalated60m"]);

export const WorkOrderPhaseSchema = z.enum(["Active", "Held", "Terminal", "Tombstoned"]);
export const LotPhaseSchema = z.enum(["Active", "Held", "Terminal", "Tombstoned"]);
export const FeederBlockedBySchema = z.enum(["None", "Conwip", "FirstAreaFull", "Starved"]);
export const EscalationStateSchema = z.enum(["Normal", "Remind15m", "Escalated60m"]);
export const BarrierPhaseSchema = z.enum(["Active", "Stuck", "Escalated"]);
export const ExecutionStateSchema = z.enum([
  "Idle",
  "Preparing",
  "Ready",
  "Starting",
  "Running",
  "Pausing",
  "Paused",
  "Resuming",
  "Stopping",
  "Aborting",
]);
export const OccupancyPhaseSchema = z.enum([
  "Available",
  "Occupied",
  "StoppedAwaitingUnload",
  "PostConditioning",
]);
export const AreaMaintenanceModeSchema = z.enum(["Normal", "Draining"]);
export const LifecycleCommandKindSchema = z.enum([
  "Prepare",
  "Start",
  "Pause",
  "Resume",
  "GracefulStop",
  "Abort",
]);
export const VerificationResolutionSchema = z.enum([
  "ConfirmedNotStarted",
  "ConfirmedStoppedAwaitingUnload",
]);
export const TimelineLaneSchema = z.enum(["PHYSICAL", "JUDGMENT", "CONTROL"]);
export const SplitMergeEdgeKindSchema = z.enum([
  "Split",
  "Join",
  "JoinWait",
  "ReworkLoop",
  "GroupingLoad",
]);
export const BranchStatusSchema = z.enum([
  "Active",
  "WaitingJoin",
  "Held",
  "Completed",
  "Failed",
  "Uncertain",
]);
export const ProjectionPhaseSchema = z.enum(["Running", "Halted", "Rebuilding"]);
export const ProjectionHealthSchema = z.enum(["Healthy", "Lagging", "Halted"]);
export const InvariantStatusSchema = z.enum(["PASS", "FAIL_HALTED"]);

export type DataSourceMode = z.infer<typeof DataSourceModeSchema>;
export type AuthzMode = z.infer<typeof AuthzModeSchema>;
export type ConnectionState = z.infer<typeof ConnectionStateSchema>;
export type TimelineAxisMode = z.infer<typeof TimelineAxisModeSchema>;
export type BandwidthEncoding = z.infer<typeof BandwidthEncodingSchema>;
export type UiEscalationLevel = z.infer<typeof UiEscalationLevelSchema>;
export type TimelineLane = z.infer<typeof TimelineLaneSchema>;
export type SplitMergeEdgeKind = z.infer<typeof SplitMergeEdgeKindSchema>;
export type AreaMaintenanceMode = z.infer<typeof AreaMaintenanceModeSchema>;
export type LifecycleCommandKind = z.infer<typeof LifecycleCommandKindSchema>;
export type VerificationResolution = z.infer<typeof VerificationResolutionSchema>;

// --- 3. Sub-DTO & Read-Table Schemas (exact Scala play-json wire layout) ---

export const HoldSummaryDtoSchema = z.object({
  holdId: HoldIdSchema,
  reasonCode: z.string().min(1),
  judgeId: z.string().min(1),
  ruleVersion: z.string().min(1),
  isBreakpoint: z.boolean(),
  createdAtMillis: NonNegIntSchema,
}).strict();

export const ProcessBatchRowSchema = z.object({
  processBatchId: ProcessBatchIdSchema,
  nodeId: NodeIdSchema,
  areaId: AreaIdSchema.optional(),
  itemCount: NonNegIntSchema,
  amountMinor: NonNegIntSchema,
  executionTokenId: ExecutionTokenIdSchema,
  isDecisionPoint: z.boolean(),
  countsTowardConservation: z.boolean(),
}).strict();

export const PendingBreakpointRowSchema = z.object({
  primaryHoldId: HoldIdSchema,
  associatedHoldIds: z.array(HoldIdSchema),
  ruleIds: z.array(z.string().min(1)),
  sourceNode: NodeIdSchema,
  targetNode: NodeIdSchema,
  itemCount: NonNegIntSchema,
  amountMinor: NonNegIntSchema,
  countsTowardConservation: z.boolean(),
  parkedAtMillis: NonNegIntSchema,
  escalationState: EscalationStateSchema,
}).strict();

export const NodeSummaryDtoSchema = z.object({
  nodeId: NodeIdSchema,
  visitCount: NonNegIntSchema,
  totalSucceededItems: NonNegIntSchema,
  totalFailedItems: NonNegIntSchema,
  totalUncertainItems: NonNegIntSchema,
  firstEnteredAtMillis: NonNegIntSchema,
  lastExitedAtMillis: NonNegIntSchema,
}).strict();

export const WorkOrderViewSchema = z.object({
  identity: z.object({
    workOrderId: WorkOrderIdSchema,
    activationKey: z.string(),
    paramFingerprint: z.string(),
    parentActivationKey: z.string().optional(),
    phase: WorkOrderPhaseSchema,
    terminalReceiptRef: z.string().optional(),
    totalRegisteredItemsKnown: z.boolean(),
    totalRegisteredAmountKnown: z.boolean(),
  }).strict(),
  items: z.object({
    totalRegisteredItems: IntSchema,
    scannedItems: IntSchema,
    unscannedItems: IntSchema,
    dispatchedItems: IntSchema,
    businessRejectedItems: IntSchema,
    completedItems: IntSchema,
    failedItems: IntSchema,
    uncertainHeldItems: IntSchema,
    inFlightItems: IntSchema,
    pendingBreakpointItems: IntSchema,
  }).strict(),
  amounts: z.object({
    totalRegisteredAmountMinor: IntSchema,
    scannedAmountMinor: IntSchema,
    unscannedAmountMinor: IntSchema,
    dispatchedAmountMinor: IntSchema,
    businessRejectedAmountMinor: IntSchema,
    completedAmountMinor: IntSchema,
    failedAmountMinor: IntSchema,
    uncertainHeldAmountMinor: IntSchema,
    inFlightAmountMinor: IntSchema,
    pendingBreakpointAmountMinor: IntSchema,
  }).strict(),
  conwip: z.object({
    conwipMaxInFlightItems: IntSchema,
    conwipMaxInFlightBytes: IntSchema.optional(),
    conwipActiveWipBytes: IntSchema,
    feederCursorSortKey: z.string(),
    feederCursorEpoch: IntSchema,
    feederBlockedBy: FeederBlockedBySchema,
    updatedAtMillis: IntSchema,
    lastGlobalSeq: IntSchema,
  }).strict(),
}).strict();

export const LotViewSchema = z.object({
  workOrderId: WorkOrderIdSchema,
  originalLotId: OriginalLotIdSchema,
  lotId: LotIdSchema,
  lotPhase: LotPhaseSchema,
  counters: z.object({
    totalItems: IntSchema,
    totalAmountMinor: IntSchema,
    completedItems: IntSchema,
    failedItems: IntSchema,
    uncertainItems: IntSchema,
    inFlightItems: IntSchema,
    pendingBreakpointItems: IntSchema,
    completedAmountMinor: IntSchema,
    failedAmountMinor: IntSchema,
    uncertainAmountMinor: IntSchema,
    inFlightAmountMinor: IntSchema,
    pendingBreakpointAmountMinor: IntSchema,
  }).strict(),
  awaitingToken: z.boolean(),
  activeHolds: z.array(HoldSummaryDtoSchema),
  activeNodes: z.array(NodeIdSchema),
  activeProcessBatches: z.array(ProcessBatchRowSchema),
  pendingBreakpoints: z.array(PendingBreakpointRowSchema),
  historySummary: z.record(z.string(), NodeSummaryDtoSchema),
  updatedAtMillis: IntSchema,
  lastGlobalSeq: IntSchema,
}).strict();

export const RotationBarrierDtoSchema = z.object({
  scope: z.string().min(1),
  targetGeneration: NonNegIntSchema,
  expectedAreas: z.array(AreaIdSchema),
  ackedAreas: z.array(AreaIdSchema),
  phase: BarrierPhaseSchema,
  initiatedAtMillis: NonNegIntSchema,
  stuckAtMillis: NonNegIntSchema.optional(),
  escalatedAtMillis: NonNegIntSchema.optional(),
  operatorId: z.string(),
  reason: z.string(),
}).strict();

const SHA256_HEX_REGEX = /^[0-9a-f]{64}$/;

export const TokenAuditDtoSchema = z.object({
  tokenFingerprintSha256: z.string().regex(SHA256_HEX_REGEX),
  issuerId: z.string(),
  keyId: z.string(),
  scopeSummary: z.string(),
  generationsSummary: z.string(),
  expiresAtMillis: NonNegIntSchema,
  issuedAtMillis: NonNegIntSchema,
  operatorId: z.string(),
  reason: z.string(),
}).strict();

export const BreakpointRuleDtoSchema = z.object({
  ruleId: BreakpointRuleIdSchema,
  workOrderId: WorkOrderIdSchema,
  lotIds: z.array(LotIdSchema),
  targetNodes: z.array(NodeIdSchema),
  judgeId: z.string(),
  ruleVersion: z.string(),
  createdAtMillis: NonNegIntSchema,
}).strict();

export const ControlPlaneViewSchema = z.object({
  singletonId: z.string().min(1),
  systemGeneration: NonNegIntSchema,
  workOrderGenerations: z.record(z.string(), IntSchema),
  lotGenerations: z.record(z.string(), IntSchema),
  areaGenerations: z.record(z.string(), IntSchema),
  activeBarrier: RotationBarrierDtoSchema.optional(),
  excludedAreas: z.array(AreaIdSchema),
  maxIssuedExpiresAtMillis: z.record(z.string(), IntSchema),
  issuedTokenAudits: z.array(TokenAuditDtoSchema),
  breakpointRules: z.array(BreakpointRuleDtoSchema),
  updatedAtMillis: IntSchema,
  lastGlobalSeq: IntSchema,
}).strict();

export const ProvenanceAnchorDtoSchema = z.object({
  equipmentId: EquipmentIdSchema,
  areaId: AreaIdSchema,
  equipmentAreaBatchId: EquipmentAreaBatchIdSchema,
  enteredAtMillis: NonNegIntSchema,
  departedAtMillis: NonNegIntSchema.optional(),
}).strict();

export const AreaQueuedBatchRowSchema = z.object({
  processBatchId: ProcessBatchIdSchema,
  workOrderId: WorkOrderIdSchema,
  lotId: LotIdSchema,
  itemCount: NonNegIntSchema,
  byteSize: NonNegIntSchema,
  originalLotId: OriginalLotIdSchema.optional(),
  registeredAtMillis: NonNegIntSchema,
  amountMinor: NonNegIntSchema,
}).strict();

export const EquipmentUnitRowSchema = z.object({
  equipmentId: EquipmentIdSchema,
  areaId: AreaIdSchema,
  executionState: ExecutionStateSchema,
  occupancyPhase: OccupancyPhaseSchema,
  activeAreaBatchId: EquipmentAreaBatchIdSchema.optional(),
  taskRunEpoch: NonNegIntSchema,
  transitionEpoch: NonNegIntSchema,
  externalTicketRef: z.string().optional(),
  heartbeatLost: z.boolean(),
  heartbeatLostReason: z.string().optional(),
  verificationRequired: z.boolean(),
  verificationReason: z.string().optional(),
  keepAliveAlert: z.boolean(),
  pendingOutboxCount: NonNegIntSchema,
  lastProvenanceAnchor: ProvenanceAnchorDtoSchema.optional(),
  capabilities: z
    .array(LifecycleCommandKindSchema)
    .refine((items) => new Set(items).size === items.length, {
      message: "duplicate equipment capabilities",
    }),
  activeWorkOrderId: WorkOrderIdSchema.optional(),
  activeLotId: LotIdSchema.optional(),
  activeItemCount: PosIntSchema.optional(),
}).strict().refine(
  (u) =>
    u.occupancyPhase !== "Available" ||
    (u.activeAreaBatchId === undefined &&
      u.activeWorkOrderId === undefined &&
      u.activeLotId === undefined &&
      u.activeItemCount === undefined),
  { message: "available equipment unit must not carry active batch context" }
);

export const EquipmentAreaViewSchema = z.object({
  areaId: AreaIdSchema,
  maxItems: NonNegIntSchema,
  maxBytes: NonNegIntSchema,
  maxBatchItems: NonNegIntSchema,
  maxConcurrentBatches: NonNegIntSchema,
  allocatedItems: NonNegIntSchema,
  queuedItems: NonNegIntSchema,
  inFlightItems: NonNegIntSchema,
  usedBytes: NonNegIntSchema,
  queuedBatches: z.array(AreaQueuedBatchRowSchema),
  units: z.array(EquipmentUnitRowSchema),
  updatedAtMillis: IntSchema,
  lastGlobalSeq: IntSchema,
  maintenanceMode: AreaMaintenanceModeSchema,
  maintenanceOperatorId: z.string().optional(),
  maintenanceReason: z.string().optional(),
  maintenanceUpdatedAtMillis: NonNegIntSchema.optional(),
}).strict();

export const TimelineViewSchema = z.object({
  globalSeq: NonNegIntSchema,
  occurredAtMillis: NonNegIntSchema,
  correlationId: z.string(),
  lane: TimelineLaneSchema,
  aggregateType: z.string(),
  aggregateId: z.string(),
  eventType: z.string(),
  summary: z.string(),
  workOrderId: z.string().optional(),
  originalLotId: z.string().optional(),
  lotId: z.string().optional(),
  equipmentId: z.string().optional(),
  areaId: z.string().optional(),
  equipmentAreaBatchId: z.string().optional(),
  operatorId: z.string().optional(),
  reason: z.string().optional(),
}).strict();

export const InvariantViolationViewSchema = z.object({
  violationId: z.string().min(1),
  invariantCode: z.string().min(1),
  severity: z.literal("FATAL_HALT"),
  globalSeq: NonNegIntSchema,
  aggregateType: z.string(),
  aggregateId: z.string(),
  expectedFormula: z.string(),
  actualValuesJson: z.string(),
  detectedAtMillis: NonNegIntSchema,
  projectionHalted: z.boolean(),
}).strict();

export const SplitMergeEdgeSchema = z.object({
  edgeId: z.string().min(1),
  workOrderId: WorkOrderIdSchema,
  originalLotId: OriginalLotIdSchema,
  edgeKind: SplitMergeEdgeKindSchema,
  fromIds: z.array(z.string()),
  toIds: z.array(z.string()),
  forkId: ForkIdSchema.optional(),
  nodeId: NodeIdSchema.optional(),
  areaId: AreaIdSchema.optional(),
  itemCount: NonNegIntSchema,
  amountMinor: NonNegIntSchema,
  countsTowardConservation: z.boolean(),
  occurredAtMillis: NonNegIntSchema,
  globalSeq: NonNegIntSchema,
}).strict();

export const BranchViewSchema = z.object({
  workOrderId: WorkOrderIdSchema,
  originalLotId: OriginalLotIdSchema,
  branchId: BranchIdSchema,
  executionTokenId: ExecutionTokenIdSchema,
  parentBranchId: BranchIdSchema.optional(),
  forkId: ForkIdSchema.optional(),
  currentNodeId: NodeIdSchema,
  status: BranchStatusSchema,
  itemCount: NonNegIntSchema,
  amountMinor: NonNegIntSchema,
  countsTowardConservation: z.boolean(),
  updatedAtMillis: NonNegIntSchema,
}).strict();

export type WorkOrderView = z.infer<typeof WorkOrderViewSchema>;
export type LotView = z.infer<typeof LotViewSchema>;
export type PendingBreakpointRow = z.infer<typeof PendingBreakpointRowSchema>;
export type ControlPlaneView = z.infer<typeof ControlPlaneViewSchema>;
export type EquipmentAreaView = z.infer<typeof EquipmentAreaViewSchema>;
export type AreaQueuedBatchRow = z.infer<typeof AreaQueuedBatchRowSchema>;
export type EquipmentUnitRow = z.infer<typeof EquipmentUnitRowSchema>;
export type TimelineView = z.infer<typeof TimelineViewSchema>;
export type InvariantViolationView = z.infer<typeof InvariantViolationViewSchema>;
export type SplitMergeEdge = z.infer<typeof SplitMergeEdgeSchema>;
export type BranchView = z.infer<typeof BranchViewSchema>;

export {
  ConveyanceUnitIdSchema,
  CustodyEntryIdSchema,
  CustodyEntryRowSchema,
  CustodyLocationRefSchema,
  CustodyPartitionIdSchema,
  CustodyPartitionRowSchema,
  CustodyPoolIdSchema,
  CustodyPoolPhaseSchema,
  CustodyPoolViewSchema,
  CustodyReBatchPhaseSchema,
  CustodyReBatchViewSchema,
  CustodyReservationIdSchema,
  CustodySlotIdSchema,
  CustodySlotStateSchema,
  CustodyZoneKindSchema,
  DeliveryTransferStageSchema,
  DeliveryTransferViewSchema,
  DwellAlertLevelSchema,
  EMPTY_SPATIAL_CONSERVATION_SUMMARY,
  ReBatchIdSchema,
  ReBatchVerificationResolutionSchema,
  ReBatchVerificationStatusSchema,
  SpatialConservationSummarySchema,
  TransferDestBindingSchema,
  TransferIdSchema,
  TransferVerificationResolutionSchema,
  TransferVerificationStatusSchema,
  type ConveyanceUnitId,
  type CustodyEntryId,
  type CustodyEntryRow,
  type CustodyLocationRef,
  type CustodyPartitionId,
  type CustodyPartitionRow,
  type CustodyPoolId,
  type CustodyPoolPhase,
  type CustodyPoolView,
  type CustodyReBatchPhase,
  type CustodyReBatchView,
  type CustodyReservationId,
  type CustodySlotId,
  type CustodySlotState,
  type CustodyZoneKind,
  type DeliveryTransferStage,
  type DeliveryTransferView,
  type DwellAlertLevel,
  type ReBatchId,
  type ReBatchVerificationResolution,
  type ReBatchVerificationStatus,
  type SpatialConservationSummary,
  type TransferDestBinding,
  type TransferId,
  type TransferVerificationResolution,
  type TransferVerificationStatus,
} from "./custodySchemas";

// --- 4. Fail-Closed Boundary Decoders (Zero `any`, Never Throw) ---

export type DecodeResult<T> =
  | { readonly ok: true; readonly value: T }
  | { readonly ok: false; readonly code: MonitorRejectCode; readonly detail: string };

export function decodeValue<TOut, TIn = unknown>(
  input: unknown,
  schema: z.ZodType<TOut, z.ZodTypeDef, TIn>
): DecodeResult<TOut> {
  const parsed = schema.safeParse(input);
  if (parsed.success) {
    return { ok: true, value: parsed.data };
  }
  const detail = parsed.error.issues
    .map((issue) => `${issue.path.join(".")}:${issue.message}`)
    .join("; ");
  return {
    ok: false,
    code: MonitorRejectCodes.UI_INVALID_SCHEMA_PAYLOAD,
    detail,
  };
}

export function decodeJson<TOut, TIn = unknown>(
  raw: string,
  schema: z.ZodType<TOut, z.ZodTypeDef, TIn>
): DecodeResult<TOut> {
  try {
    const parsed: unknown = JSON.parse(raw);
    return decodeValue(parsed, schema);
  } catch (err: unknown) {
    const detail = err instanceof Error ? err.message : String(err);
    return {
      ok: false,
      code: MonitorRejectCodes.UI_INVALID_JSON_SYNTAX,
      detail,
    };
  }
}

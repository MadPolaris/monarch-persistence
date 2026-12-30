import { z } from "zod";
import {
  MonitorSseOps,
  MonitorStatusLabels,
  MonitorTableNames,
  MonitorThresholds,
} from "./monitorConstants";
import {
  AreaIdSchema,
  AreaQueuedBatchRowSchema,
  BranchViewSchema,
  ControlPlaneViewSchema,
  CustodyPoolViewSchema,
  CustodyReBatchViewSchema,
  DataSourceModeSchema,
  DeliveryTransferStageSchema,
  DeliveryTransferViewSchema,
  EquipmentAreaViewSchema,
  EquipmentIdSchema,
  EquipmentUnitRowSchema,
  ExecutionStateSchema,
  IntSchema,
  InvariantStatusSchema,
  InvariantViolationViewSchema,
  LotViewSchema,
  NonNegIntSchema,
  OccupancyPhaseSchema,
  OriginalLotIdSchema,
  ProjectionHealthSchema,
  ProjectionPhaseSchema,
  ProvenanceAnchorDtoSchema,
  SpatialConservationSummarySchema,
  SplitMergeEdgeSchema,
  TimelineViewSchema,
  WorkOrderIdSchema,
  WorkOrderViewSchema,
  type EquipmentAreaView,
  type WorkOrderView,
} from "./readSideSchemas";

/**
 * Fail-closed Zod schemas for ALL 10+1 REST/SSE API responses, Replay fixtures,
 * and single-source derived metric formulas (Must-Fix 1, 3, 5).
 *
 * Strictly pairs SSE `op: "upsert"` with non-null typed row and `op: "delete"` with `view: null`.
 */

export const ApiErrorResponseSchema = z.object({
  code: z.string().min(1),
  message: z.string(),
  status: NonNegIntSchema,
}).strict();

export const MonitorHealthResponseSchema = z.object({
  projectedSeq: NonNegIntSchema,
  journalHeadSeq: NonNegIntSchema,
  lag: IntSchema,
  lagMillis: NonNegIntSchema,
  invariantStatus: InvariantStatusSchema,
  projectionPhase: ProjectionPhaseSchema,
  projectionHealth: ProjectionHealthSchema,
  dataSourceMode: DataSourceModeSchema,
  violationCount: NonNegIntSchema,
}).strict();

export const MonitorSnapshotResponseSchema = z.object({
  snapshotSeq: NonNegIntSchema,
  projectionPhase: ProjectionPhaseSchema,
  dataSourceMode: DataSourceModeSchema,
  workOrders: z.array(WorkOrderViewSchema),
  lots: z.array(LotViewSchema),
  controlPlane: ControlPlaneViewSchema,
  areas: z.array(EquipmentAreaViewSchema),
  violations: z.array(InvariantViolationViewSchema),
  limit: NonNegIntSchema,
  offset: NonNegIntSchema,
  custodyPools: z.array(CustodyPoolViewSchema),
  deliveryTransfers: z.array(DeliveryTransferViewSchema),
  custodyReBatches: z.array(CustodyReBatchViewSchema),
  spatialSummary: SpatialConservationSummarySchema,
}).strict();

export const CustodyPoolsQueryResponseSchema = z.object({
  snapshotSeq: NonNegIntSchema,
  projectionPhase: ProjectionPhaseSchema,
  dataSourceMode: DataSourceModeSchema,
  boundAreaFilter: AreaIdSchema.optional(),
  custodyPools: z.array(CustodyPoolViewSchema),
  spatialSummary: SpatialConservationSummarySchema,
  limit: NonNegIntSchema,
  offset: NonNegIntSchema,
}).strict();

export const DeliveryTransfersQueryResponseSchema = z.object({
  snapshotSeq: NonNegIntSchema,
  projectionPhase: ProjectionPhaseSchema,
  dataSourceMode: DataSourceModeSchema,
  workOrderFilter: WorkOrderIdSchema.optional(),
  stageFilter: DeliveryTransferStageSchema.optional(),
  transfers: z.array(DeliveryTransferViewSchema),
  reBatches: z.array(CustodyReBatchViewSchema),
  limit: NonNegIntSchema,
  offset: NonNegIntSchema,
}).strict();

export const WorkOrderDetailResponseSchema = z.object({
  workOrder: WorkOrderViewSchema,
  lots: z.array(LotViewSchema),
  limit: NonNegIntSchema,
  offset: NonNegIntSchema,
}).strict();

export const LotDetailResponseSchema = z.object({
  lot: LotViewSchema,
}).strict();

export const LotBranchesResponseSchema = z.object({
  originalLotId: OriginalLotIdSchema,
  edges: z.array(SplitMergeEdgeSchema),
  branches: z.array(BranchViewSchema),
  limit: NonNegIntSchema,
  offset: NonNegIntSchema,
}).strict();

export const AreaDetailResponseSchema = z.object({
  area: EquipmentAreaViewSchema,
  totalUnits: NonNegIntSchema,
  availableUnits: NonNegIntSchema,
  busyUnits: NonNegIntSchema,
  alertUnits: NonNegIntSchema,
  waitRatePct: NonNegIntSchema,
  safeForPatch: z.boolean(),
  units: z.array(EquipmentUnitRowSchema),
  queuedBatches: z.array(AreaQueuedBatchRowSchema),
  limit: NonNegIntSchema,
  offset: NonNegIntSchema,
}).strict();

export const ControlPlaneDetailResponseSchema = z.object({
  scope: z.string().optional(),
  controlPlane: ControlPlaneViewSchema,
}).strict();

export const TimelineQueryResponseSchema = z.object({
  correlationId: z.string().optional(),
  aggregateId: z.string().optional(),
  fromSeq: NonNegIntSchema,
  limit: NonNegIntSchema,
  entries: z.array(TimelineViewSchema),
}).strict();

export const ViolationsQueryResponseSchema = z.object({
  limit: NonNegIntSchema,
  offset: NonNegIntSchema,
  violations: z.array(InvariantViolationViewSchema),
}).strict();

export const EquipmentProgressResponseSchema = z.object({
  equipmentId: EquipmentIdSchema,
  areaId: AreaIdSchema,
  samplingChannel: z.string().min(1),
  highFreqFdcAvailable: z.boolean(),
  fdcNotice: z.string(),
  window: z.string().optional(),
  executionState: ExecutionStateSchema,
  occupancyPhase: OccupancyPhaseSchema,
  heartbeatLost: z.boolean(),
  heartbeatLostReason: z.string().optional(),
  verificationRequired: z.boolean(),
  keepAliveAlert: z.boolean(),
  lastProvenanceAnchor: ProvenanceAnchorDtoSchema.optional(),
  observedAtMillis: NonNegIntSchema,
}).strict();

export const SseSnapshotRequiredPayloadSchema = z.object({
  reason: z.string().min(1),
  lastSeenSeq: NonNegIntSchema,
  retentionFloorSeq: NonNegIntSchema,
  lastServedSeq: NonNegIntSchema,
  snapshotPath: z.string().min(1),
}).strict();

export const SseHeartbeatPayloadSchema = z.object({
  lastServedSeq: NonNegIntSchema,
  observedAtMillis: NonNegIntSchema,
}).strict();

// Strictly paired op/view schema: upsert MUST have non-null view, delete MUST have null view (P0-3).
function pairedSseRowSchema<TTable extends string, TView extends z.ZodTypeAny>(
  table: TTable,
  viewSchema: TView
): z.ZodDiscriminatedUnion<
  "op",
  [
    z.ZodObject<
      {
        seq: typeof NonNegIntSchema;
        table: z.ZodLiteral<TTable>;
        key: z.ZodString;
        op: z.ZodLiteral<typeof MonitorSseOps.Upsert>;
        view: TView;
      },
      "strict"
    >,
    z.ZodObject<
      {
        seq: typeof NonNegIntSchema;
        table: z.ZodLiteral<TTable>;
        key: z.ZodString;
        op: z.ZodLiteral<typeof MonitorSseOps.Delete>;
        view: z.ZodNull;
      },
      "strict"
    >,
  ]
> {
  return z.discriminatedUnion("op", [
    z.object({
      seq: NonNegIntSchema,
      table: z.literal(table),
      key: z.string().min(1),
      op: z.literal(MonitorSseOps.Upsert),
      view: viewSchema,
    }).strict(),
    z.object({
      seq: NonNegIntSchema,
      table: z.literal(table),
      key: z.string().min(1),
      op: z.literal(MonitorSseOps.Delete),
      view: z.null(),
    }).strict(),
  ]);
}

export const SsePatchEnvelopeSchema = z.union([
  pairedSseRowSchema(MonitorTableNames.WorkOrderView, WorkOrderViewSchema),
  pairedSseRowSchema(MonitorTableNames.LotView, LotViewSchema),
  pairedSseRowSchema(MonitorTableNames.ControlPlaneView, ControlPlaneViewSchema),
  pairedSseRowSchema(MonitorTableNames.EquipmentAreaView, EquipmentAreaViewSchema),
  pairedSseRowSchema(MonitorTableNames.TimelineView, TimelineViewSchema),
  pairedSseRowSchema(MonitorTableNames.InvariantViolationView, InvariantViolationViewSchema),
  pairedSseRowSchema(MonitorTableNames.SplitMergeEdge, SplitMergeEdgeSchema),
  pairedSseRowSchema(MonitorTableNames.BranchView, BranchViewSchema),
  pairedSseRowSchema(MonitorTableNames.CustodyPoolView, CustodyPoolViewSchema),
  pairedSseRowSchema(MonitorTableNames.DeliveryTransferView, DeliveryTransferViewSchema),
  pairedSseRowSchema(MonitorTableNames.CustodyReBatchView, CustodyReBatchViewSchema),
]);

export const MonarchReplayFixtureSchema = z.object({
  scenarioId: z.string().min(1),
  exportedAtMillis: NonNegIntSchema,
  health: MonitorHealthResponseSchema,
  snapshot: MonitorSnapshotResponseSchema,
  controlPlane: ControlPlaneDetailResponseSchema,
  branchesByLot: z.array(LotBranchesResponseSchema),
  timelinesByCorrelation: z.array(TimelineQueryResponseSchema),
  violations: ViolationsQueryResponseSchema,
}).strict();

export type ApiErrorResponse = z.infer<typeof ApiErrorResponseSchema>;
export type MonitorHealthResponse = z.infer<typeof MonitorHealthResponseSchema>;
export type MonitorSnapshotResponse = z.infer<typeof MonitorSnapshotResponseSchema>;
export type CustodyPoolsQueryResponse = z.infer<typeof CustodyPoolsQueryResponseSchema>;
export type DeliveryTransfersQueryResponse = z.infer<typeof DeliveryTransfersQueryResponseSchema>;
export type WorkOrderDetailResponse = z.infer<typeof WorkOrderDetailResponseSchema>;
export type LotDetailResponse = z.infer<typeof LotDetailResponseSchema>;
export type LotBranchesResponse = z.infer<typeof LotBranchesResponseSchema>;
export type AreaDetailResponse = z.infer<typeof AreaDetailResponseSchema>;
export type ControlPlaneDetailResponse = z.infer<typeof ControlPlaneDetailResponseSchema>;
export type TimelineQueryResponse = z.infer<typeof TimelineQueryResponseSchema>;
export type ViolationsQueryResponse = z.infer<typeof ViolationsQueryResponseSchema>;
export type EquipmentProgressResponse = z.infer<typeof EquipmentProgressResponseSchema>;
export type SsePatchEnvelope = z.infer<typeof SsePatchEnvelopeSchema>;
export type SseSnapshotRequiredPayload = z.infer<typeof SseSnapshotRequiredPayloadSchema>;
export type SseHeartbeatPayload = z.infer<typeof SseHeartbeatPayloadSchema>;
export type MonarchReplayFixture = z.infer<typeof MonarchReplayFixtureSchema>;

// --- Single-Source Derived Metric Formulas (Must-Fix 1, 3, 5) ---

export interface DerivedWorkOrderMetrics {
  readonly activeWipItems: number;
  readonly conwipUtilizationPct: number;
  readonly conservationDeltaItems: number;
  readonly conservationDeltaAmountMinor: number;
}

export function deriveWorkOrderMetrics(wo: WorkOrderView): DerivedWorkOrderMetrics {
  const activeWipItems =
    wo.items.inFlightItems +
    wo.items.uncertainHeldItems +
    wo.items.pendingBreakpointItems;
  const conwipUtilizationPct =
    wo.conwip.conwipMaxInFlightItems <= 0
      ? 0
      : Math.round(
          (activeWipItems * MonitorThresholds.PercentScale) /
            wo.conwip.conwipMaxInFlightItems
        );
  const conservationDeltaItems =
    wo.items.dispatchedItems -
    (wo.items.completedItems +
      wo.items.failedItems +
      wo.items.uncertainHeldItems +
      wo.items.inFlightItems +
      wo.items.pendingBreakpointItems);
  const conservationDeltaAmountMinor =
    wo.amounts.dispatchedAmountMinor -
    (wo.amounts.completedAmountMinor +
      wo.amounts.failedAmountMinor +
      wo.amounts.uncertainHeldAmountMinor +
      wo.amounts.inFlightAmountMinor +
      wo.amounts.pendingBreakpointAmountMinor);
  return {
    activeWipItems,
    conwipUtilizationPct,
    conservationDeltaItems,
    conservationDeltaAmountMinor,
  };
}

export interface DerivedAreaMetrics {
  readonly totalUnits: number;
  readonly availableUnits: number;
  readonly busyUnits: number;
  readonly alertUnits: number;
  readonly waitRatePct: number;
  readonly safeForPatch: boolean;
}

export function deriveAreaMetrics(area: EquipmentAreaView): DerivedAreaMetrics {
  const totalUnits = area.units.length;
  const availableUnits = area.units.filter(
    (u) =>
      u.executionState === MonitorStatusLabels.ExecIdle &&
      u.occupancyPhase === MonitorStatusLabels.OccAvailable
  ).length;
  const busyUnits = totalUnits - availableUnits;
  const alertUnits = area.units.filter(
    (u) => u.heartbeatLost || u.verificationRequired || u.keepAliveAlert
  ).length;
  const waitRatePct =
    area.allocatedItems === 0
      ? 0
      : Math.round(
          (area.queuedItems * MonitorThresholds.PercentScale) /
            area.allocatedItems
        );
  const safeForPatch =
    area.maintenanceMode === MonitorStatusLabels.MaintenanceDraining &&
    area.allocatedItems === 0 &&
    busyUnits === 0;
  return { totalUnits, availableUnits, busyUnits, alertUnits, waitRatePct, safeForPatch };
}

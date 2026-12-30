import { z } from "zod";
import {
  AreaIdSchema,
  ConveyanceUnitIdSchema,
  CustodyEntryIdSchema,
  CustodyLocationRefSchema,
  CustodyPartitionIdSchema,
  CustodyPoolIdSchema,
  CustodyReservationIdSchema,
  CustodySlotIdSchema,
  LotIdSchema,
  NodeIdSchema,
  NonBlankStr,
  NonNegIntSchema,
  OriginalLotIdSchema,
  PosIntSchema,
  ProcessBatchIdSchema,
  ReBatchIdSchema,
  TransferIdSchema,
  WorkOrderIdSchema,
  isSumWithinCap,
} from "./brandSchemas";
import { MonitorStatusLabels } from "./monitorConstants";

/**
 * Fail-closed Zod schemas for Wave 2b4 spatial custody read-side views
 * (`CustodyPoolView`, `DeliveryTransferView`, `CustodyReBatchView`, `SpatialConservationSummary`),
 * matching Scala `ReadSideJsonCodecs` + `ReadSideJsonCodecValidators` byte-for-byte (R-21 / R-30 / R-38).
 */

export {
  ConveyanceUnitIdSchema,
  CustodyEntryIdSchema,
  CustodyLocationRefSchema,
  CustodyPartitionIdSchema,
  CustodyPoolIdSchema,
  CustodyReservationIdSchema,
  CustodySlotIdSchema,
  ReBatchIdSchema,
  TransferIdSchema,
  type ConveyanceUnitId,
  type CustodyEntryId,
  type CustodyLocationRef,
  type CustodyPartitionId,
  type CustodyPoolId,
  type CustodyReservationId,
  type CustodySlotId,
  type ReBatchId,
  type TransferId,
} from "./brandSchemas";

// --- 2. Strict Closed Enums ---

export const CustodyZoneKindSchema = z.enum(["AreaOutput", "AreaStaging", "SharedStaging"]);
export const CustodyPoolPhaseSchema = z.enum(["Active", "Draining", "Closed"]);
export const CustodySlotStateSchema = z.enum(["Reserved", "Occupied", "LockedForReBatch"]);
export const DwellAlertLevelSchema = z.enum(["None", "Warning", "Escalated"]);
export const DeliveryTransferStageSchema = z.enum([
  "Planned",
  "Acquiring",
  "InTransit",
  "Depositing",
  "Delivered",
  "AbortedAtSource",
]);
export const TransferDestBindingSchema = z.enum(["Reserved", "Unbound"]);
export const TransferVerificationStatusSchema = z.enum(["Clear", "VerificationRequired"]);
export const TransferVerificationResolutionSchema = z.enum([
  "ConfirmedDelivered",
  "ConfirmedReturnedToSource",
]);
export const CustodyReBatchPhaseSchema = z.enum([
  "LockingSources",
  "CommittingLineage",
  "MaterializingTargets",
  "CompensatingLocks",
  "Completed",
  "Aborted",
]);
export const ReBatchVerificationStatusSchema = z.enum(["Clear", "VerificationRequired"]);
export const ReBatchVerificationResolutionSchema = z.enum([
  "ConfirmedCompleted",
  "ConfirmedAborted",
]);

export type CustodyZoneKind = z.infer<typeof CustodyZoneKindSchema>;
export type CustodyPoolPhase = z.infer<typeof CustodyPoolPhaseSchema>;
export type CustodySlotState = z.infer<typeof CustodySlotStateSchema>;
export type DwellAlertLevel = z.infer<typeof DwellAlertLevelSchema>;
export type DeliveryTransferStage = z.infer<typeof DeliveryTransferStageSchema>;
export type TransferDestBinding = z.infer<typeof TransferDestBindingSchema>;
export type TransferVerificationStatus = z.infer<typeof TransferVerificationStatusSchema>;
export type TransferVerificationResolution = z.infer<typeof TransferVerificationResolutionSchema>;
export type CustodyReBatchPhase = z.infer<typeof CustodyReBatchPhaseSchema>;
export type ReBatchVerificationStatus = z.infer<typeof ReBatchVerificationStatusSchema>;
export type ReBatchVerificationResolution = z.infer<typeof ReBatchVerificationResolutionSchema>;

// --- 3. Validation Helpers (CCN <= 10, mirroring ReadSideJsonCodecValidators) ---

const SpatialInvariantStatusSchema = z.enum(["PASS", "FAIL_HALTED"]);

function isDistinct(values: ReadonlyArray<string>): boolean {
  return new Set(values).size === values.length;
}

interface EntryPairShape {
  readonly slotState: CustodySlotState;
  readonly dwellAlertLevel: DwellAlertLevel;
  readonly entryId?: string | undefined;
  readonly storedAtMillis?: number | undefined;
  readonly reservationExpiresAtMillis?: number | undefined;
  readonly reBatchId?: string | undefined;
}

function isValidReservedEntry(e: EntryPairShape): boolean {
  return (
    e.reservationExpiresAtMillis !== undefined &&
    e.reservationExpiresAtMillis > 0 &&
    e.dwellAlertLevel === MonitorStatusLabels.DwellAlertNone &&
    e.entryId === undefined &&
    e.storedAtMillis === undefined &&
    e.reBatchId === undefined
  );
}

function isValidMaterialEntry(e: EntryPairShape): boolean {
  return (
    e.entryId !== undefined &&
    e.storedAtMillis !== undefined &&
    e.storedAtMillis > 0 &&
    e.reservationExpiresAtMillis === undefined
  );
}

function isValidEntryOptionPair(e: EntryPairShape): boolean {
  if (e.slotState === MonitorStatusLabels.SlotStateReserved) {
    return isValidReservedEntry(e);
  }
  if (!isValidMaterialEntry(e)) {
    return false;
  }
  return e.slotState === MonitorStatusLabels.SlotStateOccupied
    ? e.reBatchId === undefined
    : e.reBatchId !== undefined;
}

function isValidPoolZoneBinding(
  zoneKind: CustodyZoneKind,
  boundAreaId: string | undefined
): boolean {
  const requiresArea = zoneKind !== MonitorStatusLabels.ZoneSharedStaging;
  return requiresArea ? boundAreaId !== undefined : boundAreaId === undefined;
}

interface PoolPartitionUsageShape {
  readonly partitionId: string;
  readonly maxBatchSlots: number;
  readonly maxTotalItems: number;
  readonly occupiedSlots: number;
  readonly reservedSlots: number;
  readonly occupiedItems: number;
  readonly reservedItems: number;
  readonly occupiedAmountMinor: number;
  readonly reservedAmountMinor: number;
}

interface PoolStructureShape {
  readonly poolPhase: CustodyPoolPhase;
  readonly maxBatchSlots: number;
  readonly maxTotalItems: number;
  readonly occupiedSlots: number;
  readonly reservedSlots: number;
  readonly occupiedItems: number;
  readonly reservedItems: number;
  readonly occupiedAmountMinor: number;
  readonly reservedAmountMinor: number;
  readonly partitions: ReadonlyArray<PoolPartitionUsageShape>;
  readonly entries: ReadonlyArray<{
    readonly slotId: string;
    readonly partitionId: string;
    readonly processBatchId: string;
    readonly reservationId: string;
    readonly entryId?: string | undefined;
  }>;
  readonly auditOperatorId?: string | undefined;
  readonly auditReason?: string | undefined;
}

function isZeroUsage6(
  occSlots: number,
  resSlots: number,
  occItems: number,
  resItems: number,
  occAmt: number,
  resAmt: number
): boolean {
  return (
    occSlots === 0 &&
    resSlots === 0 &&
    occItems === 0 &&
    resItems === 0 &&
    occAmt === 0 &&
    resAmt === 0
  );
}

function isPoolClosedClean(p: PoolStructureShape): boolean {
  if (p.poolPhase !== MonitorStatusLabels.PoolPhaseClosed) {
    return true;
  }
  return (
    p.entries.length === 0 &&
    isZeroUsage6(
      p.occupiedSlots,
      p.reservedSlots,
      p.occupiedItems,
      p.reservedItems,
      p.occupiedAmountMinor,
      p.reservedAmountMinor
    ) &&
    p.partitions.every((part) =>
      isZeroUsage6(
        part.occupiedSlots,
        part.reservedSlots,
        part.occupiedItems,
        part.reservedItems,
        part.occupiedAmountMinor,
        part.reservedAmountMinor
      )
    )
  );
}

function isPartitionUsageLeGlobal(
  p: PoolStructureShape,
  part: PoolPartitionUsageShape
): boolean {
  return (
    part.occupiedSlots <= p.occupiedSlots &&
    part.reservedSlots <= p.reservedSlots &&
    part.occupiedItems <= p.occupiedItems &&
    part.reservedItems <= p.reservedItems &&
    part.occupiedAmountMinor <= p.occupiedAmountMinor &&
    part.reservedAmountMinor <= p.reservedAmountMinor
  );
}

function isPartitionWithinPool(
  p: PoolStructureShape,
  part: PoolPartitionUsageShape
): boolean {
  return (
    part.maxBatchSlots <= p.maxBatchSlots &&
    part.maxTotalItems <= p.maxTotalItems &&
    isPartitionUsageLeGlobal(p, part)
  );
}

function arePoolEntriesUnique(
  p: PoolStructureShape,
  partSet: ReadonlySet<string>
): boolean {
  const entryIds = p.entries
    .map((e) => e.entryId)
    .filter((id): id is string => id !== undefined);
  return (
    p.entries.every((e) => partSet.has(e.partitionId)) &&
    isDistinct(p.entries.map((e) => e.slotId)) &&
    isDistinct(p.entries.map((e) => e.reservationId)) &&
    isDistinct(p.entries.map((e) => e.processBatchId)) &&
    isDistinct(entryIds)
  );
}

function isPoolPartitionsAndEntriesValid(p: PoolStructureShape): boolean {
  const partIds = p.partitions.map((part) => part.partitionId);
  const partSet = new Set(partIds);
  const partsOk =
    p.partitions.length > 0 &&
    isDistinct(partIds) &&
    p.partitions.every((part) => isPartitionWithinPool(p, part));
  return partsOk && arePoolEntriesUnique(p, partSet);
}

function isValidPoolStructure(p: PoolStructureShape): boolean {
  const auditOk = (p.auditOperatorId !== undefined) === (p.auditReason !== undefined);
  return (
    isPoolPartitionsAndEntriesValid(p) &&
    auditOk &&
    isPoolClosedClean(p) &&
    isSumWithinCap(p.occupiedSlots, p.reservedSlots, p.maxBatchSlots) &&
    isSumWithinCap(p.occupiedItems, p.reservedItems, p.maxTotalItems)
  );
}

function isTransferTerminal(stage: DeliveryTransferStage): boolean {
  return (
    stage === MonitorStatusLabels.TransferStageDelivered ||
    stage === MonitorStatusLabels.TransferStageAbortedAtSource
  );
}

interface TransferCrossShape {
  readonly custodyStage: DeliveryTransferStage;
  readonly destBinding: TransferDestBinding;
  readonly verificationStatus: TransferVerificationStatus;
  readonly sourceLocation: string;
  readonly destLocation: string;
  readonly reservationId?: string | undefined;
  readonly leaseExpiresAtMillis?: number | undefined;
  readonly faultReason?: string | undefined;
  readonly resolution?: TransferVerificationResolution | undefined;
}

function isTransferBindingValid(t: TransferCrossShape): boolean {
  const pairOk =
    t.destBinding === MonitorStatusLabels.TransferBindingReserved
      ? t.reservationId !== undefined &&
        t.leaseExpiresAtMillis !== undefined &&
        t.leaseExpiresAtMillis > 0
      : t.reservationId === undefined && t.leaseExpiresAtMillis === undefined;
  if (!pairOk) {
    return false;
  }
  if (t.custodyStage === MonitorStatusLabels.TransferStageInTransit) {
    return true;
  }
  const expected = isTransferTerminal(t.custodyStage)
    ? MonitorStatusLabels.TransferBindingUnbound
    : MonitorStatusLabels.TransferBindingReserved;
  return t.destBinding === expected;
}

function isTransferResolutionValid(t: TransferCrossShape): boolean {
  if (t.resolution === undefined) {
    return true;
  }
  return (
    (t.custodyStage === MonitorStatusLabels.TransferStageDelivered &&
      t.resolution === "ConfirmedDelivered") ||
    (t.custodyStage === MonitorStatusLabels.TransferStageAbortedAtSource &&
      t.resolution === "ConfirmedReturnedToSource")
  );
}

function isValidTransferCrossFields(t: TransferCrossShape): boolean {
  const locOk = t.sourceLocation.trim() !== t.destLocation.trim();
  const nonVerifStage =
    t.custodyStage === MonitorStatusLabels.TransferStagePlanned ||
    isTransferTerminal(t.custodyStage);
  const verifOk = !nonVerifStage || t.verificationStatus === MonitorStatusLabels.VerificationClear;
  const faultOk =
    t.verificationStatus !== MonitorStatusLabels.VerificationRequired ||
    t.faultReason !== undefined;
  return (
    locOk && isTransferBindingValid(t) && verifOk && faultOk && isTransferResolutionValid(t)
  );
}

interface ReBatchCrossShape {
  readonly reBatchPhase: CustodyReBatchPhase;
  readonly verificationStatus: ReBatchVerificationStatus;
  readonly sourceProcessBatchIds: ReadonlyArray<string>;
  readonly targetProcessBatchIds: ReadonlyArray<string>;
  readonly sourceItemsTotal: number;
  readonly targetItemsTotal: number;
  readonly sourceAmountMinorTotal: number;
  readonly targetAmountMinorTotal: number;
  readonly faultReason?: string | undefined;
  readonly resolution?: ReBatchVerificationResolution | undefined;
}

function isReBatchMembersValid(r: ReBatchCrossShape): boolean {
  const srcSet = new Set(r.sourceProcessBatchIds);
  return (
    r.sourceProcessBatchIds.length > 0 &&
    r.targetProcessBatchIds.length > 0 &&
    isDistinct(r.sourceProcessBatchIds) &&
    isDistinct(r.targetProcessBatchIds) &&
    r.targetProcessBatchIds.every((id) => !srcSet.has(id))
  );
}

function isReBatchResolutionValid(r: ReBatchCrossShape): boolean {
  if (r.resolution === undefined) {
    return true;
  }
  return (
    (r.reBatchPhase === MonitorStatusLabels.ReBatchPhaseCompleted &&
      r.resolution === "ConfirmedCompleted") ||
    (r.reBatchPhase === MonitorStatusLabels.ReBatchPhaseAborted &&
      r.resolution === "ConfirmedAborted")
  );
}

function isReBatchVerifValid(r: ReBatchCrossShape): boolean {
  const nonVerifiable =
    r.reBatchPhase === MonitorStatusLabels.ReBatchPhaseLockingSources ||
    r.reBatchPhase === MonitorStatusLabels.ReBatchPhaseCompleted ||
    r.reBatchPhase === MonitorStatusLabels.ReBatchPhaseAborted;
  const verifOk = !nonVerifiable || r.verificationStatus === MonitorStatusLabels.VerificationClear;
  const faultOk =
    r.verificationStatus !== MonitorStatusLabels.VerificationRequired ||
    r.faultReason !== undefined;
  return verifOk && faultOk;
}

function isValidReBatchCrossFields(r: ReBatchCrossShape): boolean {
  const totalsOk =
    r.reBatchPhase === MonitorStatusLabels.ReBatchPhaseCompleted
      ? r.targetItemsTotal === r.sourceItemsTotal &&
        r.targetAmountMinorTotal === r.sourceAmountMinorTotal
      : r.targetItemsTotal === 0 && r.targetAmountMinorTotal === 0;
  return (
    isReBatchMembersValid(r) &&
    isReBatchVerifValid(r) &&
    isReBatchResolutionValid(r) &&
    totalsOk
  );
}

// --- 4. Spatial Custody View Schemas ---

export const CustodyPartitionRowSchema = z
  .object({
    partitionId: CustodyPartitionIdSchema,
    maxBatchSlots: PosIntSchema,
    maxTotalItems: PosIntSchema,
    occupiedSlots: NonNegIntSchema,
    reservedSlots: NonNegIntSchema,
    occupiedItems: NonNegIntSchema,
    reservedItems: NonNegIntSchema,
    occupiedAmountMinor: NonNegIntSchema,
    reservedAmountMinor: NonNegIntSchema,
  })
  .strict()
  .refine(
    (p) =>
      isSumWithinCap(p.occupiedSlots, p.reservedSlots, p.maxBatchSlots) &&
      isSumWithinCap(p.occupiedItems, p.reservedItems, p.maxTotalItems),
    { message: "custody partition usage exceeds cap" }
  );

export const CustodyEntryRowSchema = z
  .object({
    slotId: CustodySlotIdSchema,
    partitionId: CustodyPartitionIdSchema,
    processBatchId: ProcessBatchIdSchema,
    workOrderId: WorkOrderIdSchema,
    lotId: LotIdSchema,
    originalLotId: OriginalLotIdSchema,
    entryId: CustodyEntryIdSchema.optional(),
    reservationId: CustodyReservationIdSchema,
    itemCount: PosIntSchema,
    amountMinor: NonNegIntSchema,
    slotState: CustodySlotStateSchema,
    dwellAlertLevel: DwellAlertLevelSchema,
    storedAtMillis: NonNegIntSchema.optional(),
    reservationExpiresAtMillis: NonNegIntSchema.optional(),
    reBatchId: ReBatchIdSchema.optional(),
    dispositionTag: NonBlankStr.optional(),
    targetNextNode: NodeIdSchema.optional(),
  })
  .strict()
  .refine(isValidEntryOptionPair, {
    message: "custody entry option pairing inconsistent with slotState",
  });

export const CustodyPoolViewSchema = z
  .object({
    poolId: CustodyPoolIdSchema,
    zoneKind: CustodyZoneKindSchema,
    boundAreaId: AreaIdSchema.optional(),
    poolPhase: CustodyPoolPhaseSchema,
    maxBatchSlots: PosIntSchema,
    maxTotalItems: PosIntSchema,
    occupiedSlots: NonNegIntSchema,
    reservedSlots: NonNegIntSchema,
    occupiedItems: NonNegIntSchema,
    reservedItems: NonNegIntSchema,
    occupiedAmountMinor: NonNegIntSchema,
    reservedAmountMinor: NonNegIntSchema,
    partitions: z.array(CustodyPartitionRowSchema),
    entries: z.array(CustodyEntryRowSchema),
    updatedAtMillis: NonNegIntSchema,
    lastGlobalSeq: NonNegIntSchema,
    auditOperatorId: NonBlankStr.optional(),
    auditReason: NonBlankStr.optional(),
  })
  .strict()
  .refine((p) => isValidPoolZoneBinding(p.zoneKind, p.boundAreaId), {
    message: "custody pool boundAreaId inconsistent with zoneKind",
  })
  .refine(isValidPoolStructure, {
    message: "custody pool structural invariants violated",
  });

export const DeliveryTransferViewSchema = z
  .object({
    transferId: TransferIdSchema,
    processBatchId: ProcessBatchIdSchema,
    workOrderId: WorkOrderIdSchema,
    lotId: LotIdSchema,
    itemCount: PosIntSchema,
    amountMinor: NonNegIntSchema,
    custodyStage: DeliveryTransferStageSchema,
    destBinding: TransferDestBindingSchema,
    verificationStatus: TransferVerificationStatusSchema,
    sourceLocation: CustodyLocationRefSchema,
    destLocation: CustodyLocationRefSchema,
    reservationId: CustodyReservationIdSchema.optional(),
    leaseExpiresAtMillis: NonNegIntSchema.optional(),
    attemptEpoch: NonNegIntSchema,
    divertCount: NonNegIntSchema,
    conveyanceUnitId: ConveyanceUnitIdSchema.optional(),
    faultReason: NonBlankStr.optional(),
    resolution: TransferVerificationResolutionSchema.optional(),
    updatedAtMillis: NonNegIntSchema,
    lastGlobalSeq: NonNegIntSchema,
  })
  .strict()
  .refine(isValidTransferCrossFields, {
    message: "delivery transfer cross-field invariants violated",
  });

export const CustodyReBatchViewSchema = z
  .object({
    reBatchId: ReBatchIdSchema,
    workOrderId: WorkOrderIdSchema,
    lotId: LotIdSchema,
    reBatchPhase: CustodyReBatchPhaseSchema,
    verificationStatus: ReBatchVerificationStatusSchema,
    sourceProcessBatchIds: z.array(ProcessBatchIdSchema),
    targetProcessBatchIds: z.array(ProcessBatchIdSchema),
    sourceItemsTotal: PosIntSchema,
    targetItemsTotal: NonNegIntSchema,
    sourceAmountMinorTotal: NonNegIntSchema,
    targetAmountMinorTotal: NonNegIntSchema,
    lineageReceiptId: NonBlankStr.optional(),
    faultReason: NonBlankStr.optional(),
    resolution: ReBatchVerificationResolutionSchema.optional(),
    updatedAtMillis: NonNegIntSchema,
    lastGlobalSeq: NonNegIntSchema,
  })
  .strict()
  .refine(isValidReBatchCrossFields, {
    message: "custody re-batch cross-field invariants violated",
  });

export const SpatialConservationSummarySchema = z
  .object({
    equipmentQueuedItems: NonNegIntSchema,
    equipmentActiveItems: NonNegIntSchema,
    custodyPoolItems: NonNegIntSchema,
    inTransitItems: NonNegIntSchema,
    equipmentQueuedAmountMinor: NonNegIntSchema,
    equipmentActiveAmountMinor: NonNegIntSchema,
    custodyPoolAmountMinor: NonNegIntSchema,
    inTransitAmountMinor: NonNegIntSchema,
    i11Status: SpatialInvariantStatusSchema,
  })
  .strict();

export type CustodyPartitionRow = z.infer<typeof CustodyPartitionRowSchema>;
export type CustodyEntryRow = z.infer<typeof CustodyEntryRowSchema>;
export type CustodyPoolView = z.infer<typeof CustodyPoolViewSchema>;
export type DeliveryTransferView = z.infer<typeof DeliveryTransferViewSchema>;
export type CustodyReBatchView = z.infer<typeof CustodyReBatchViewSchema>;
export type SpatialConservationSummary = z.infer<typeof SpatialConservationSummarySchema>;

export const EMPTY_SPATIAL_CONSERVATION_SUMMARY: SpatialConservationSummary = {
  equipmentQueuedItems: 0,
  equipmentActiveItems: 0,
  custodyPoolItems: 0,
  inTransitItems: 0,
  equipmentQueuedAmountMinor: 0,
  equipmentActiveAmountMinor: 0,
  custodyPoolAmountMinor: 0,
  inTransitAmountMinor: 0,
  i11Status: MonitorStatusLabels.InvariantPass,
};

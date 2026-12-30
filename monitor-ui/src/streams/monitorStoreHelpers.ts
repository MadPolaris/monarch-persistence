import {
  MonitorSseOps,
  MonitorStatusLabels,
  MonitorThresholds,
} from "../protocol/monitorConstants";
import {
  deriveAreaMetrics,
  deriveWorkOrderMetrics,
  type MonitorHealthResponse,
} from "../protocol/readSideApiSchemas";
import type {
  ConnectionState,
  CustodyPoolView,
  DeliveryTransferView,
  EquipmentAreaView,
  InvariantViolationView,
  LotView,
  SpatialConservationSummary,
  UiEscalationLevel,
  WorkOrderView,
} from "../protocol/readSideSchemas";

import type {
  AuxViewsLoadedEvent,
  MonitorStoreState,
} from "./monitorStoreReducer";

/** Pure immutable derived-metric & non-destructive collection merge helpers for `MonitorRxStore`. */

export interface DerivedUiPatchInput {
  readonly deltaItems: number;
  readonly deltaAmountMinor: number;
  readonly inFlightItems: number;
  readonly uncertainHeldItems: number;
  readonly pendingBreakpointItems: number;
  readonly activeWipItems: number;
  readonly totalUnits: number;
  readonly availableUnits: number;
  readonly busyUnits: number;
  readonly zeroItemBatchPresent: boolean;
  readonly historyTimestampSynthesized: boolean;
  readonly escalationLevel: UiEscalationLevel;
}

function maxEscalation(a: UiEscalationLevel, b: UiEscalationLevel): UiEscalationLevel {
  if (
    a === MonitorStatusLabels.EscalationEscalated60m ||
    b === MonitorStatusLabels.EscalationEscalated60m
  ) {
    return MonitorStatusLabels.EscalationEscalated60m;
  }
  if (
    a === MonitorStatusLabels.EscalationRemind15m ||
    b === MonitorStatusLabels.EscalationRemind15m
  ) {
    return MonitorStatusLabels.EscalationRemind15m;
  }
  return MonitorStatusLabels.EscalationNone;
}

function deriveEscalationFromLots(lots: ReadonlyArray<LotView>): UiEscalationLevel {
  return lots.reduce<UiEscalationLevel>((acc, lot) => {
    const lotMax = lot.pendingBreakpoints.reduce<UiEscalationLevel>((bpAcc, bp) => {
      const mapped: UiEscalationLevel =
        bp.escalationState === "Normal"
          ? MonitorStatusLabels.EscalationNone
          : bp.escalationState;
      return maxEscalation(bpAcc, mapped);
    }, MonitorStatusLabels.EscalationNone);
    return maxEscalation(acc, lotMax);
  }, MonitorStatusLabels.EscalationNone);
}

function hasZeroItemBatch(
  lots: ReadonlyArray<LotView>,
  areas: ReadonlyArray<EquipmentAreaView>
): boolean {
  return (
    lots.some((lot) => lot.activeProcessBatches.some((pb) => pb.itemCount === 0)) ||
    areas.some((area) => area.queuedBatches.some((qb) => qb.itemCount === 0))
  );
}

function hasSyntheticHistoryTimestamp(lots: ReadonlyArray<LotView>): boolean {
  return lots.some((lot) =>
    Object.values(lot.historySummary).some(
      (summary) =>
        summary.visitCount > 0 &&
        (summary.firstEnteredAtMillis === 0 ||
          summary.lastExitedAtMillis < summary.firstEnteredAtMillis)
    )
  );
}

export function computeDerivedUiMetrics(
  workOrders: ReadonlyArray<WorkOrderView>,
  lots: ReadonlyArray<LotView>,
  areas: ReadonlyArray<EquipmentAreaView>
): DerivedUiPatchInput {
  const woSum = workOrders.reduce(
    (acc, wo) => {
      const m = deriveWorkOrderMetrics(wo);
      return {
        deltaItems: acc.deltaItems + m.conservationDeltaItems,
        deltaAmountMinor: acc.deltaAmountMinor + m.conservationDeltaAmountMinor,
        inFlightItems: acc.inFlightItems + wo.items.inFlightItems,
        uncertainHeldItems: acc.uncertainHeldItems + wo.items.uncertainHeldItems,
        pendingBreakpointItems: acc.pendingBreakpointItems + wo.items.pendingBreakpointItems,
        activeWipItems: acc.activeWipItems + m.activeWipItems,
      };
    },
    {
      deltaItems: 0,
      deltaAmountMinor: 0,
      inFlightItems: 0,
      uncertainHeldItems: 0,
      pendingBreakpointItems: 0,
      activeWipItems: 0,
    }
  );
  const areaSum = areas.reduce(
    (acc, area) => {
      const m = deriveAreaMetrics(area);
      return {
        totalUnits: acc.totalUnits + m.totalUnits,
        availableUnits: acc.availableUnits + m.availableUnits,
        busyUnits: acc.busyUnits + m.busyUnits,
      };
    },
    { totalUnits: 0, availableUnits: 0, busyUnits: 0 }
  );
  return {
    ...woSum,
    ...areaSum,
    zeroItemBatchPresent: hasZeroItemBatch(lots, areas),
    historyTimestampSynthesized: hasSyntheticHistoryTimestamp(lots),
    escalationLevel: deriveEscalationFromLots(lots),
  };
}

export interface HaltedSignalContext {
  readonly extraProjectionPhases?: ReadonlyArray<
    MonitorHealthResponse["projectionPhase"] | undefined
  >;
  readonly spatialSummary?: SpatialConservationSummary;
}

function hasExtraHaltSignal(extra: HaltedSignalContext | undefined): boolean {
  if (extra === undefined) {
    return false;
  }
  const phaseHalted =
    extra.extraProjectionPhases?.some((p) => p === MonitorStatusLabels.PhaseHalted) ?? false;
  const spatialHalted =
    extra.spatialSummary?.i11Status === MonitorStatusLabels.InvariantFailHalted;
  return phaseHalted || spatialHalted;
}

function isHealthHalted(health: MonitorHealthResponse): boolean {
  return (
    health.projectionPhase === MonitorStatusLabels.PhaseHalted ||
    health.projectionHealth === MonitorStatusLabels.HealthHalted ||
    health.invariantStatus === MonitorStatusLabels.InvariantFailHalted ||
    health.violationCount > 0
  );
}

export function deriveConnectionStateFromHealth(
  health: MonitorHealthResponse | undefined,
  violationsCount: number,
  extra?: HaltedSignalContext
): ConnectionState {
  if (violationsCount > 0 || hasExtraHaltSignal(extra)) {
    return MonitorStatusLabels.ConnProjectionHalted;
  }
  if (health === undefined) {
    return MonitorStatusLabels.ConnConnected;
  }
  if (isHealthHalted(health)) {
    return MonitorStatusLabels.ConnProjectionHalted;
  }
  if (health.projectionPhase === MonitorStatusLabels.PhaseRebuilding) {
    return MonitorStatusLabels.ConnSnapshotRequired;
  }
  if (
    health.projectionHealth === MonitorStatusLabels.HealthLagging ||
    health.lagMillis >= MonitorThresholds.LagDegradedThresholdMs
  ) {
    return MonitorStatusLabels.ConnDegradedLag;
  }
  return MonitorStatusLabels.ConnConnected;
}

// Preserves existing row order on upsert to avoid visual table jitter (P2-14).
export function upsertByKey<T>(
  list: ReadonlyArray<T>,
  keyOf: (item: T) => string,
  targetKey: string,
  op: "upsert" | "delete",
  nextValue: T | null
): ReadonlyArray<T> {
  if (op === MonitorSseOps.Delete || nextValue === null) {
    return list.filter((item) => keyOf(item) !== targetKey);
  }
  const exists = list.some((item) => keyOf(item) === targetKey);
  return exists
    ? list.map((item) => (keyOf(item) === targetKey ? nextValue : item))
    : [...list, nextValue];
}

// Non-destructive merge by key: preserves rows not present in partial poll batches (P0-3).
export function mergeByKey<T>(
  existing: ReadonlyArray<T>,
  incoming: ReadonlyArray<T>,
  keyOf: (item: T) => string,
  sortFn?: (a: T, b: T) => number
): ReadonlyArray<T> {
  const byKey = new Map<string, T>();
  for (const item of existing) {
    byKey.set(keyOf(item), item);
  }
  for (const item of incoming) {
    byKey.set(keyOf(item), item);
  }
  const merged = Array.from(byKey.values());
  return sortFn === undefined ? merged : merged.sort(sortFn);
}

export function collectSideBranchIds(lots: ReadonlyArray<LotView>): ReadonlySet<string> {
  return new Set(
    lots
      .flatMap((lot) => lot.activeProcessBatches)
      .filter((pb) => !pb.countsTowardConservation)
      .map((pb) => pb.processBatchId)
  );
}

function matchesPoolDeposit(
  e: CustodyPoolView["entries"][number],
  resId: string,
  transfer: DeliveryTransferView
): boolean {
  return (
    e.slotState !== MonitorStatusLabels.SlotStateReserved &&
    e.reservationId === resId &&
    e.processBatchId === transfer.processBatchId &&
    e.workOrderId === transfer.workOrderId &&
    e.lotId === transfer.lotId &&
    e.itemCount === transfer.itemCount &&
    e.amountMinor === transfer.amountMinor
  );
}

function matchesQueuedDeposit(
  q: EquipmentAreaView["queuedBatches"][number],
  transfer: DeliveryTransferView
): boolean {
  return (
    q.processBatchId === transfer.processBatchId &&
    q.workOrderId === transfer.workOrderId &&
    q.lotId === transfer.lotId &&
    q.itemCount === transfer.itemCount &&
    q.amountMinor === transfer.amountMinor
  );
}

function matchesActiveUnitDeposit(
  u: EquipmentAreaView["units"][number],
  transfer: DeliveryTransferView
): boolean {
  return (
    u.occupancyPhase !== MonitorStatusLabels.OccAvailable &&
    u.occupancyPhase !== MonitorStatusLabels.OccPostConditioning &&
    u.activeWorkOrderId === transfer.workOrderId &&
    u.activeLotId === transfer.lotId &&
    u.activeItemCount === transfer.itemCount
  );
}

function isTransferCountedInTransit(
  transfer: DeliveryTransferView,
  custodyPools: ReadonlyArray<CustodyPoolView>,
  areas: ReadonlyArray<EquipmentAreaView>
): boolean {
  if (transfer.custodyStage === MonitorStatusLabels.TransferStageInTransit) {
    return true;
  }
  if (transfer.custodyStage !== MonitorStatusLabels.TransferStageDepositing) {
    return false;
  }
  const destNorm = transfer.destLocation.trim();
  const resId = transfer.reservationId;
  const depositedInPool =
    resId !== undefined &&
    custodyPools.some(
      (pool) =>
        pool.poolId === destNorm &&
        pool.entries.some((e) => matchesPoolDeposit(e, resId, transfer))
    );
  const depositedInArea = areas.some(
    (area) =>
      area.areaId === destNorm &&
      (area.queuedBatches.some((q) => matchesQueuedDeposit(q, transfer)) ||
        area.units.some((u) => matchesActiveUnitDeposit(u, transfer)))
  );
  return !(depositedInPool || depositedInArea);
}

interface EquipmentSpatialTotals {
  readonly queuedItems: number;
  readonly queuedAmountMinor: number;
  readonly activeItems: number;
  readonly underflowDetected: boolean;
}

function sumEquipmentSpatial(
  areas: ReadonlyArray<EquipmentAreaView>,
  sideBranchIds: ReadonlySet<string>
): EquipmentSpatialTotals {
  return areas.reduce<EquipmentSpatialTotals>(
    (acc, area) => {
      const queuedRows = area.queuedBatches.filter((q) => !sideBranchIds.has(q.processBatchId));
      const queuedItems = queuedRows.reduce((s, q) => s + q.itemCount, 0);
      const queuedAmt = queuedRows.reduce((s, q) => s + q.amountMinor, 0);
      const postCondItems = area.units
        .filter((u) => u.occupancyPhase === MonitorStatusLabels.OccPostConditioning)
        .reduce((s, u) => s + (u.activeItemCount ?? 0), 0);
      const underflow = area.inFlightItems < postCondItems;
      const activeItems = underflow ? 0 : area.inFlightItems - postCondItems;
      return {
        queuedItems: acc.queuedItems + queuedItems,
        queuedAmountMinor: acc.queuedAmountMinor + queuedAmt,
        activeItems: acc.activeItems + activeItems,
        underflowDetected: acc.underflowDetected || underflow,
      };
    },
    { queuedItems: 0, queuedAmountMinor: 0, activeItems: 0, underflowDetected: false }
  );
}

function sumCustodyPoolsSpatial(
  custodyPools: ReadonlyArray<CustodyPoolView>,
  sideBranchIds: ReadonlySet<string>
): { readonly items: number; readonly amountMinor: number } {
  return custodyPools
    .flatMap((pool) => pool.entries)
    .filter(
      (e) =>
        e.slotState !== MonitorStatusLabels.SlotStateReserved &&
        !sideBranchIds.has(e.processBatchId)
    )
    .reduce(
      (acc, e) => ({
        items: acc.items + e.itemCount,
        amountMinor: acc.amountMinor + e.amountMinor,
      }),
      { items: 0, amountMinor: 0 }
    );
}

function sumInTransitSpatial(
  deliveryTransfers: ReadonlyArray<DeliveryTransferView>,
  custodyPools: ReadonlyArray<CustodyPoolView>,
  areas: ReadonlyArray<EquipmentAreaView>,
  sideBranchIds: ReadonlySet<string>
): { readonly items: number; readonly amountMinor: number } {
  return deliveryTransfers
    .filter(
      (t) =>
        !sideBranchIds.has(t.processBatchId) &&
        isTransferCountedInTransit(t, custodyPools, areas)
    )
    .reduce(
      (acc, t) => ({
        items: acc.items + t.itemCount,
        amountMinor: acc.amountMinor + t.amountMinor,
      }),
      { items: 0, amountMinor: 0 }
    );
}

function resolveSpatialI11Status(
  prev: SpatialConservationSummary,
  violations: ReadonlyArray<InvariantViolationView>,
  underflowDetected: boolean
): SpatialConservationSummary["i11Status"] {
  const halted =
    underflowDetected ||
    prev.i11Status === MonitorStatusLabels.InvariantFailHalted ||
    violations.some((v) => v.invariantCode === MonitorStatusLabels.InvariantI11);
  return halted ? MonitorStatusLabels.InvariantFailHalted : MonitorStatusLabels.InvariantPass;
}

export type SpatialSsePatchTarget = "lot" | "area" | "pool" | "transfer" | "violation";

export function recomputeSpatialSummaryForSse(
  target: SpatialSsePatchTarget,
  prev: SpatialConservationSummary,
  lots: ReadonlyArray<LotView>,
  areas: ReadonlyArray<EquipmentAreaView>,
  custodyPools: ReadonlyArray<CustodyPoolView>,
  deliveryTransfers: ReadonlyArray<DeliveryTransferView>,
  violations: ReadonlyArray<InvariantViolationView>
): SpatialConservationSummary {
  if (target === "violation") {
    return { ...prev, i11Status: resolveSpatialI11Status(prev, violations, false) };
  }
  const sideBranchIds = collectSideBranchIds(lots);
  const transitSum = sumInTransitSpatial(deliveryTransfers, custodyPools, areas, sideBranchIds);
  if (target === "transfer") {
    return {
      ...prev,
      inTransitItems: transitSum.items,
      inTransitAmountMinor: transitSum.amountMinor,
      i11Status: resolveSpatialI11Status(prev, violations, false),
    };
  }
  if (target === "pool") {
    const poolSum = sumCustodyPoolsSpatial(custodyPools, sideBranchIds);
    return {
      ...prev,
      custodyPoolItems: poolSum.items,
      custodyPoolAmountMinor: poolSum.amountMinor,
      inTransitItems: transitSum.items,
      inTransitAmountMinor: transitSum.amountMinor,
      i11Status: resolveSpatialI11Status(prev, violations, false),
    };
  }
  const areaTotals = sumEquipmentSpatial(areas, sideBranchIds);
  if (target === "lot") {
    const poolSum = sumCustodyPoolsSpatial(custodyPools, sideBranchIds);
    return {
      ...prev,
      equipmentQueuedItems: areaTotals.queuedItems,
      equipmentQueuedAmountMinor: areaTotals.queuedAmountMinor,
      custodyPoolItems: poolSum.items,
      custodyPoolAmountMinor: poolSum.amountMinor,
      inTransitItems: transitSum.items,
      inTransitAmountMinor: transitSum.amountMinor,
      i11Status: resolveSpatialI11Status(prev, violations, false),
    };
  }
  return {
    ...prev,
    equipmentQueuedItems: areaTotals.queuedItems,
    equipmentQueuedAmountMinor: areaTotals.queuedAmountMinor,
    equipmentActiveItems: areaTotals.activeItems,
    inTransitItems: transitSum.items,
    inTransitAmountMinor: transitSum.amountMinor,
    i11Status: resolveSpatialI11Status(prev, violations, areaTotals.underflowDetected),
  };
}

export function isAnySpatialHaltActive(
  prior: SpatialConservationSummary,
  health: MonitorHealthResponse,
  incoming?: SpatialConservationSummary
): boolean {
  return (
    prior.i11Status === MonitorStatusLabels.InvariantFailHalted ||
    health.invariantStatus === MonitorStatusLabels.InvariantFailHalted ||
    incoming?.i11Status === MonitorStatusLabels.InvariantFailHalted
  );
}

export function detectAuxRebuildingSeq(event: AuxViewsLoadedEvent): number | undefined {
  if (event.health.projectionPhase === MonitorStatusLabels.PhaseRebuilding) {
    return event.health.projectedSeq;
  }
  if (event.custodyProjectionPhase === MonitorStatusLabels.PhaseRebuilding) {
    return event.custodySnapshotSeq ?? event.health.projectedSeq;
  }
  if (event.transfersProjectionPhase === MonitorStatusLabels.PhaseRebuilding) {
    return event.transfersSnapshotSeq ?? event.health.projectedSeq;
  }
  return undefined;
}

export function auxModesMatchLive(event: AuxViewsLoadedEvent): boolean {
  const custodyOk =
    event.custodyDataSourceMode === undefined ||
    event.custodyDataSourceMode === MonitorStatusLabels.ModeLive;
  const transfersOk =
    event.transfersDataSourceMode === undefined ||
    event.transfersDataSourceMode === MonitorStatusLabels.ModeLive;
  return event.health.dataSourceMode === MonitorStatusLabels.ModeLive && custodyOk && transfersOk;
}

function pickIfFresh<T>(fresh: boolean, incoming: T | undefined, fallback: T): T {
  return fresh && incoming !== undefined ? incoming : fallback;
}

export function mergeSpatialAuxMonotonic(
  state: MonitorStoreState,
  event: AuxViewsLoadedEvent
): Pick<
  MonitorStoreState,
  "custodyPools" | "spatialSummary" | "deliveryTransfers" | "custodyReBatches"
> {
  const custodyFresh =
    event.custodySnapshotSeq === undefined || event.custodySnapshotSeq >= state.lastEventSeq;
  const transfersFresh =
    event.transfersSnapshotSeq === undefined || event.transfersSnapshotSeq >= state.lastEventSeq;
  const baseSpatial = pickIfFresh(custodyFresh, event.spatialSummary, state.spatialSummary);
  const effectiveSpatial: SpatialConservationSummary =
    event.spatialSummary?.i11Status === MonitorStatusLabels.InvariantFailHalted ||
    state.spatialSummary.i11Status === MonitorStatusLabels.InvariantFailHalted
      ? {
          ...baseSpatial,
          i11Status: MonitorStatusLabels.InvariantFailHalted,
        }
      : baseSpatial;
  return {
    custodyPools: pickIfFresh(custodyFresh, event.custodyPools, state.custodyPools),
    spatialSummary: effectiveSpatial,
    deliveryTransfers: pickIfFresh(
      transfersFresh,
      event.deliveryTransfers,
      state.deliveryTransfers
    ),
    custodyReBatches: pickIfFresh(transfersFresh, event.custodyReBatches, state.custodyReBatches),
  };
}

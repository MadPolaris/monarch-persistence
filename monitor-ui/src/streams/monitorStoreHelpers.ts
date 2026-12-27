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
  EquipmentAreaView,
  LotView,
  UiEscalationLevel,
  WorkOrderView,
} from "../protocol/readSideSchemas";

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

export function deriveConnectionStateFromHealth(
  health: MonitorHealthResponse | undefined,
  violationsCount: number
): ConnectionState {
  if (violationsCount > 0) {
    return MonitorStatusLabels.ConnProjectionHalted;
  }
  if (health === undefined) {
    return MonitorStatusLabels.ConnConnected;
  }
  if (
    health.projectionPhase === MonitorStatusLabels.PhaseHalted ||
    health.projectionHealth === MonitorStatusLabels.HealthHalted ||
    health.invariantStatus === MonitorStatusLabels.InvariantFailHalted ||
    health.violationCount > 0
  ) {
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

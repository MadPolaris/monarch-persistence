import { isSumWithinCap } from "../protocol/brandSchemas";
import { MonitorStatusLabels } from "../protocol/monitorConstants";
import type { CustodyPoolView, LotView } from "../protocol/readSideSchemas";
import {
  computeTotalRouteInFlightItems,
  isBusyEquipmentUnit,
  isBusyUnitContextComplete,
  type RenderSpatialCustodyCommand,
} from "../state/monitorStateMachine";
import { collectSideBranchIds } from "./monitorStoreHelpers";
import type { MonitorStoreState } from "./monitorStoreReducer";

/**
 * Pure audit-command builder for `RenderSpatialCustody` click-to-highlight checks.
 *
 * Mirrors Scala `SpatialConservationHelper.conservedPoolOccupied` (`R-18`) for I-11 comparison
 * while keeping physical dual-cap checks exact via BigInt (`R-34`) so `UI_SPATIAL_CAP_EXCEEDED`
 * is never masked by Fork side-branch exclusion.
 */

interface AuditPoolSnapshot {
  readonly maxBatchSlots: number;
  readonly maxTotalItems: number;
  readonly occupiedSlots: number;
  readonly reservedSlots: number;
  readonly occupiedItems: number;
  readonly reservedItems: number;
}

function hasPoolCapOrNegativeBreach(pool: CustodyPoolView): boolean {
  return (
    pool.maxBatchSlots < 1 ||
    pool.maxTotalItems < 1 ||
    pool.occupiedSlots < 0 ||
    pool.reservedSlots < 0 ||
    pool.occupiedItems < 0 ||
    pool.reservedItems < 0
  );
}

export function hasPhysicalPoolCapBreach(pool: CustodyPoolView): boolean {
  return (
    hasPoolCapOrNegativeBreach(pool) ||
    !isSumWithinCap(pool.occupiedSlots, pool.reservedSlots, pool.maxBatchSlots) ||
    !isSumWithinCap(pool.occupiedItems, pool.reservedItems, pool.maxTotalItems)
  );
}

export function computeConservedPoolOccupiedItems(
  pool: CustodyPoolView,
  sideBranchIds: ReadonlySet<string>
): number {
  const materialEntries = pool.entries.filter(
    (e) => e.slotState !== MonitorStatusLabels.SlotStateReserved
  );
  const conservedFromEntries = materialEntries
    .filter((e) => !sideBranchIds.has(e.processBatchId))
    .reduce((sum, e) => sum + e.itemCount, 0);
  const sideBranchFromEntries = materialEntries
    .filter((e) => sideBranchIds.has(e.processBatchId))
    .reduce((sum, e) => sum + e.itemCount, 0);
  const rawMinusSide = pool.occupiedItems - sideBranchFromEntries;
  return Math.max(conservedFromEntries, rawMinusSide);
}

function isPoolViolatingSpatialRender(
  pool: CustodyPoolView,
  spatialCustodyPoolItems: number,
  sideBranchIds: ReadonlySet<string>
): boolean {
  if (hasPhysicalPoolCapBreach(pool)) {
    return true;
  }
  return computeConservedPoolOccupiedItems(pool, sideBranchIds) > spatialCustodyPoolItems;
}

function toAuditPoolSnapshot(
  pool: CustodyPoolView,
  sideBranchIds: ReadonlySet<string>
): AuditPoolSnapshot {
  const occupiedForCommand = hasPhysicalPoolCapBreach(pool)
    ? pool.occupiedItems
    : computeConservedPoolOccupiedItems(pool, sideBranchIds);
  return {
    maxBatchSlots: pool.maxBatchSlots,
    maxTotalItems: pool.maxTotalItems,
    occupiedSlots: pool.occupiedSlots,
    reservedSlots: pool.reservedSlots,
    occupiedItems: occupiedForCommand,
    reservedItems: pool.reservedItems,
  };
}

function selectAuditPoolSnapshot(state: MonitorStoreState): AuditPoolSnapshot {
  const sideBranchIds = collectSideBranchIds(state.lots);
  const pool =
    state.custodyPools.find((p) =>
      isPoolViolatingSpatialRender(p, state.spatialSummary.custodyPoolItems, sideBranchIds)
    ) ?? state.custodyPools[0];
  if (pool === undefined) {
    return {
      maxBatchSlots: 1,
      maxTotalItems: 1,
      occupiedSlots: 0,
      reservedSlots: 0,
      occupiedItems: 0,
      reservedItems: 0,
    };
  }
  return toAuditPoolSnapshot(pool, sideBranchIds);
}

function readBusyUnitContextSummary(state: MonitorStoreState): {
  readonly complete: boolean;
  readonly minActiveItems: number;
} {
  const busyUnits = state.areas.flatMap((a) => a.units).filter(isBusyEquipmentUnit);
  if (busyUnits.length === 0) {
    return { complete: true, minActiveItems: 0 };
  }
  return {
    complete: busyUnits.every(isBusyUnitContextComplete),
    minActiveItems: Math.min(...busyUnits.map((u) => u.activeItemCount ?? 0)),
  };
}

export function buildSpatialCustodyHighlightCommand(
  state: MonitorStoreState,
  targetLot: LotView | undefined,
  highlightLotExists: boolean
): RenderSpatialCustodyCommand {
  const pool = selectAuditPoolSnapshot(state);
  const busyCtx = readBusyUnitContextSummary(state);
  const hasI11Violation =
    state.spatialSummary.i11Status !== MonitorStatusLabels.InvariantPass ||
    state.violations.some((v) => v.invariantCode === MonitorStatusLabels.InvariantI11);
  return {
    patchSourceMatchesMode: true,
    spatialViolationActive: hasI11Violation,
    spatialEquipmentQueuedItems: state.spatialSummary.equipmentQueuedItems,
    spatialEquipmentActiveItems: state.spatialSummary.equipmentActiveItems,
    spatialCustodyPoolItems: state.spatialSummary.custodyPoolItems,
    spatialInTransitItems: state.spatialSummary.inTransitItems,
    poolMaxBatchSlots: pool.maxBatchSlots,
    poolMaxTotalItems: pool.maxTotalItems,
    poolOccupiedSlots: pool.occupiedSlots,
    poolReservedSlots: pool.reservedSlots,
    poolOccupiedItems: pool.occupiedItems,
    poolReservedItems: pool.reservedItems,
    routeInFlightBadgeItems: computeTotalRouteInFlightItems(targetLot),
    activeInFlightNodeItems: targetLot?.counters.inFlightItems ?? 0,
    busyUnitContextComplete: busyCtx.complete,
    busyUnitActiveItemCount: busyCtx.minActiveItems,
    highlightLotRequested: true,
    highlightLotExists,
  };
}

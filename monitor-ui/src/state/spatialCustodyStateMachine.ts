import {
  MonitorRejectCodes,
  MonitorStatusLabels,
  type MonitorRejectCode,
} from "../protocol/monitorConstants";
import type {
  DeliveryTransferView,
  EquipmentUnitRow,
  LotView,
  NodeId,
} from "../protocol/readSideSchemas";
import type { MonitorUiState, UiTransitionOutcome } from "./monitorStateMachine";

/**
 * Pure Immutable State Machine for ALL 23 locked `MonitorUi.RenderSpatialCustody` EARS rules
 * (`wave_2b4/monitor_ui_render_spatial_custody.ears`), plus single-source UX-1 / UX-2 / spatial
 * derivation helpers.
 *
 * Strictly zero React/RxJS/DOM imports, zero `let`, zero `throw`, zero `Date.now()`, CCN <= 10 (R-30).
 */

export interface RenderSpatialCustodyCommand {
  readonly patchSourceMatchesMode: boolean;
  readonly spatialViolationActive: boolean;
  readonly spatialEquipmentQueuedItems: number;
  readonly spatialEquipmentActiveItems: number;
  readonly spatialCustodyPoolItems: number;
  readonly spatialInTransitItems: number;
  readonly poolMaxBatchSlots: number;
  readonly poolMaxTotalItems: number;
  readonly poolOccupiedSlots: number;
  readonly poolReservedSlots: number;
  readonly poolOccupiedItems: number;
  readonly poolReservedItems: number;
  readonly routeInFlightBadgeItems: number;
  readonly activeInFlightNodeItems: number;
  readonly busyUnitContextComplete: boolean;
  readonly busyUnitActiveItemCount: number;
  readonly highlightLotRequested: boolean;
  readonly highlightLotExists: boolean;
}

function rejectSpatial(
  state: MonitorUiState,
  code: MonitorRejectCode
): UiTransitionOutcome {
  return { kind: "Rejected", code, nextState: state };
}

function validateSpatialTotals(
  cmd: RenderSpatialCustodyCommand
): MonitorRejectCode | undefined {
  if (!cmd.patchSourceMatchesMode) {
    return MonitorRejectCodes.UI_PATCH_MODE_MISMATCH;
  }
  if (cmd.spatialViolationActive) {
    return MonitorRejectCodes.UI_SPATIAL_CONSERVATION_HALT;
  }
  const hasNegSpatial =
    cmd.spatialEquipmentQueuedItems < 0 ||
    cmd.spatialEquipmentActiveItems < 0 ||
    cmd.spatialCustodyPoolItems < 0 ||
    cmd.spatialInTransitItems < 0;
  return hasNegSpatial
    ? MonitorRejectCodes.UI_SPATIAL_NEGATIVE_METRIC
    : undefined;
}

function safeIntToBigInt(n: number): bigint | undefined {
  return Number.isInteger(n) ? BigInt(n) : undefined;
}

function isExactWithinCap(occupied: number, reserved: number, maxCap: number): boolean {
  const o = safeIntToBigInt(occupied);
  const r = safeIntToBigInt(reserved);
  const m = safeIntToBigInt(maxCap);
  if (o === undefined || r === undefined || m === undefined) {
    return false;
  }
  return o + r <= m;
}

function validatePoolBounds(
  cmd: RenderSpatialCustodyCommand
): MonitorRejectCode | undefined {
  if (cmd.poolMaxBatchSlots < 1 || cmd.poolMaxTotalItems < 1) {
    return MonitorRejectCodes.UI_SPATIAL_INVALID_POOL_CAP;
  }
  const hasNegPool =
    cmd.poolOccupiedSlots < 0 ||
    cmd.poolReservedSlots < 0 ||
    cmd.poolOccupiedItems < 0 ||
    cmd.poolReservedItems < 0;
  if (hasNegPool) {
    return MonitorRejectCodes.UI_SPATIAL_NEGATIVE_METRIC;
  }
  const slotsOk = isExactWithinCap(
    cmd.poolOccupiedSlots,
    cmd.poolReservedSlots,
    cmd.poolMaxBatchSlots
  );
  const itemsOk = isExactWithinCap(
    cmd.poolOccupiedItems,
    cmd.poolReservedItems,
    cmd.poolMaxTotalItems
  );
  if (!slotsOk || !itemsOk) {
    return MonitorRejectCodes.UI_SPATIAL_CAP_EXCEEDED;
  }
  return undefined;
}

function isSpatialTotalEqualWip(
  state: MonitorUiState,
  cmd: RenderSpatialCustodyCommand
): boolean {
  const q = safeIntToBigInt(cmd.spatialEquipmentQueuedItems);
  const a = safeIntToBigInt(cmd.spatialEquipmentActiveItems);
  const p = safeIntToBigInt(cmd.spatialCustodyPoolItems);
  const t = safeIntToBigInt(cmd.spatialInTransitItems);
  const w = safeIntToBigInt(state.conwipActiveWipItems);
  if (
    q === undefined ||
    a === undefined ||
    p === undefined ||
    t === undefined ||
    w === undefined
  ) {
    return false;
  }
  return q + a + p + t === w;
}

function validateI11AndUx2(
  state: MonitorUiState,
  cmd: RenderSpatialCustodyCommand
): MonitorRejectCode | undefined {
  if (
    !isSpatialTotalEqualWip(state, cmd) ||
    cmd.poolOccupiedItems > cmd.spatialCustodyPoolItems
  ) {
    return MonitorRejectCodes.UI_SPATIAL_I11_MISMATCH;
  }
  if (
    cmd.routeInFlightBadgeItems < 0 ||
    cmd.routeInFlightBadgeItems !== cmd.activeInFlightNodeItems
  ) {
    return MonitorRejectCodes.UI_UX2_INFLIGHT_BADGE_MISMATCH;
  }
  return undefined;
}

function validateUx1AndHighlight(
  state: MonitorUiState,
  cmd: RenderSpatialCustodyCommand
): MonitorRejectCode | undefined {
  if (state.busyUnits > 0) {
    if (!cmd.busyUnitContextComplete || cmd.busyUnitActiveItemCount < 1) {
      return MonitorRejectCodes.UI_UX1_UNIT_CONTEXT_MISSING;
    }
  }
  if (cmd.highlightLotRequested && !cmd.highlightLotExists) {
    return MonitorRejectCodes.UI_CUSTODY_HIGHLIGHT_TARGET_MISSING;
  }
  return undefined;
}

export function renderSpatialCustody(
  state: MonitorUiState,
  cmd: RenderSpatialCustodyCommand
): UiTransitionOutcome {
  const err =
    validateSpatialTotals(cmd) ??
    validatePoolBounds(cmd) ??
    validateI11AndUx2(state, cmd) ??
    validateUx1AndHighlight(state, cmd);
  if (err !== undefined) {
    return rejectSpatial(state, err);
  }
  return { kind: "SucceededEmpty", nextState: state };
}

// --- Pure Single-Source UX-1 / UX-2 / Spatial Helpers ---

export function isBusyEquipmentUnit(unit: EquipmentUnitRow): boolean {
  return !(
    unit.executionState === MonitorStatusLabels.ExecIdle &&
    unit.occupancyPhase === MonitorStatusLabels.OccAvailable
  );
}

export function isBusyUnitContextComplete(unit: EquipmentUnitRow): boolean {
  return (
    unit.activeWorkOrderId !== undefined &&
    unit.activeLotId !== undefined &&
    unit.activeItemCount !== undefined &&
    unit.activeItemCount >= 1
  );
}

export function isTransferActive(transfer: DeliveryTransferView): boolean {
  return (
    transfer.custodyStage !== MonitorStatusLabels.TransferStageDelivered &&
    transfer.custodyStage !== MonitorStatusLabels.TransferStageAbortedAtSource
  );
}

export function computeNodeInFlightItems(lot: LotView): ReadonlyMap<NodeId, number> {
  const conservedBatches = lot.activeProcessBatches.filter(
    (pb) => pb.countsTowardConservation && pb.itemCount > 0
  );
  const nodeIds = Array.from(new Set(conservedBatches.map((pb) => pb.nodeId)));
  return new Map(
    nodeIds.map((nid) => [
      nid,
      conservedBatches
        .filter((pb) => pb.nodeId === nid)
        .reduce((acc, pb) => acc + pb.itemCount, 0),
    ])
  );
}

export function computeTotalRouteInFlightItems(lot: LotView | undefined): number {
  if (lot === undefined) {
    return 0;
  }
  return lot.activeProcessBatches
    .filter((pb) => pb.countsTowardConservation && pb.itemCount > 0)
    .reduce((acc, pb) => acc + pb.itemCount, 0);
}

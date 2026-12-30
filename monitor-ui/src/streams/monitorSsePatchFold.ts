import {
  MonitorSseOps,
  MonitorTableNames,
} from "../protocol/monitorConstants";
import type { SsePatchEnvelope } from "../protocol/readSideApiSchemas";
import type { ControlPlaneView } from "../protocol/readSideSchemas";
import {
  recomputeSpatialSummaryForSse,
  upsertByKey,
} from "./monitorStoreHelpers";
import type { MonitorStoreState } from "./monitorStoreReducer";

/**
 * Pure immutable SSE table-row fold for all 11 read-side views (`R-30`, `CCN <= 10`).
 * Keeps `spatialSummary` live-synchronized on spatial, area, and I-11 violation SSE patches.
 */

function applyControlPlaneRow(
  state: MonitorStoreState,
  op: "upsert" | "delete",
  view: ControlPlaneView | null
): MonitorStoreState {
  return {
    ...state,
    controlPlane: op === MonitorSseOps.Delete || view === null ? undefined : view,
  };
}

function tryApplyCoreEntityRow(
  state: MonitorStoreState,
  env: SsePatchEnvelope
): MonitorStoreState | undefined {
  if (env.table === MonitorTableNames.WorkOrderView) {
    return {
      ...state,
      workOrders: upsertByKey(
        state.workOrders,
        (w) => w.identity.workOrderId,
        env.key,
        env.op,
        env.view
      ),
    };
  }
  if (env.table === MonitorTableNames.LotView) {
    const nextLots = upsertByKey(state.lots, (l) => l.originalLotId, env.key, env.op, env.view);
    return {
      ...state,
      lots: nextLots,
      spatialSummary: recomputeSpatialSummaryForSse(
        "lot",
        state.spatialSummary,
        nextLots,
        state.areas,
        state.custodyPools,
        state.deliveryTransfers,
        state.violations
      ),
    };
  }
  if (env.table === MonitorTableNames.ControlPlaneView) {
    return applyControlPlaneRow(state, env.op, env.view);
  }
  if (env.table === MonitorTableNames.EquipmentAreaView) {
    const nextAreas = upsertByKey(state.areas, (a) => a.areaId, env.key, env.op, env.view);
    return {
      ...state,
      areas: nextAreas,
      spatialSummary: recomputeSpatialSummaryForSse(
        "area",
        state.spatialSummary,
        state.lots,
        nextAreas,
        state.custodyPools,
        state.deliveryTransfers,
        state.violations
      ),
    };
  }
  return undefined;
}

function tryApplyObservabilityRow(
  state: MonitorStoreState,
  env: SsePatchEnvelope
): MonitorStoreState | undefined {
  if (env.table === MonitorTableNames.TimelineView) {
    return {
      ...state,
      timeline: upsertByKey(state.timeline, (t) => String(t.globalSeq), env.key, env.op, env.view),
    };
  }
  if (env.table === MonitorTableNames.InvariantViolationView) {
    const nextViolations = upsertByKey(
      state.violations,
      (v) => v.violationId,
      env.key,
      env.op,
      env.view
    );
    return {
      ...state,
      violations: nextViolations,
      spatialSummary: recomputeSpatialSummaryForSse(
        "violation",
        state.spatialSummary,
        state.lots,
        state.areas,
        state.custodyPools,
        state.deliveryTransfers,
        nextViolations
      ),
    };
  }
  if (env.table === MonitorTableNames.SplitMergeEdge) {
    return {
      ...state,
      splitMergeEdges: upsertByKey(
        state.splitMergeEdges,
        (e) => e.edgeId,
        env.key,
        env.op,
        env.view
      ),
    };
  }
  if (env.table === MonitorTableNames.BranchView) {
    return {
      ...state,
      branches: upsertByKey(state.branches, (b) => b.branchId, env.key, env.op, env.view),
    };
  }
  return undefined;
}

function tryApplySpatialRow(
  state: MonitorStoreState,
  env: SsePatchEnvelope
): MonitorStoreState | undefined {
  if (env.table === MonitorTableNames.CustodyPoolView) {
    const nextPools = upsertByKey(state.custodyPools, (p) => p.poolId, env.key, env.op, env.view);
    return {
      ...state,
      custodyPools: nextPools,
      spatialSummary: recomputeSpatialSummaryForSse(
        "pool",
        state.spatialSummary,
        state.lots,
        state.areas,
        nextPools,
        state.deliveryTransfers,
        state.violations
      ),
    };
  }
  if (env.table === MonitorTableNames.DeliveryTransferView) {
    const nextTransfers = upsertByKey(
      state.deliveryTransfers,
      (t) => t.transferId,
      env.key,
      env.op,
      env.view
    );
    return {
      ...state,
      deliveryTransfers: nextTransfers,
      spatialSummary: recomputeSpatialSummaryForSse(
        "transfer",
        state.spatialSummary,
        state.lots,
        state.areas,
        state.custodyPools,
        nextTransfers,
        state.violations
      ),
    };
  }
  if (env.table === MonitorTableNames.CustodyReBatchView) {
    return {
      ...state,
      custodyReBatches: upsertByKey(
        state.custodyReBatches,
        (r) => r.reBatchId,
        env.key,
        env.op,
        env.view
      ),
    };
  }
  return undefined;
}

export function applySseTableRow(
  state: MonitorStoreState,
  env: SsePatchEnvelope
): MonitorStoreState {
  return (
    tryApplyCoreEntityRow(state, env) ??
    tryApplyObservabilityRow(state, env) ??
    tryApplySpatialRow(state, env) ??
    state
  );
}

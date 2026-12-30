import {
  MonitorStatusLabels,
  MonitorStoreActionTypes,
  type MonitorRejectCode,
} from "../protocol/monitorConstants";
import type {
  MonarchReplayFixture,
  MonitorHealthResponse,
  MonitorSnapshotResponse,
  SseHeartbeatPayload,
  SsePatchEnvelope,
  SseSnapshotRequiredPayload,
} from "../protocol/readSideApiSchemas";
import {
  EMPTY_SPATIAL_CONSERVATION_SUMMARY,
  type BranchView,
  type ConnectionState,
  type ControlPlaneView,
  type CustodyPoolView,
  type CustodyReBatchView,
  type DataSourceMode,
  type DeliveryTransferView,
  type EquipmentAreaView,
  type InvariantViolationView,
  type LotView,
  type SpatialConservationSummary,
  type SplitMergeEdge,
  type TimelineView,
  type WorkOrderView,
} from "../protocol/readSideSchemas";
import {
  INITIAL_MONITOR_UI_STATE,
  applyProjectionPatch,
  configureSplitMergeDrawer,
  renderSpatialCustody,
  submitControlAction,
  submitEquipmentControlAction,
  switchMode,
  type ConfigureSplitMergeDrawerCommand,
  type MonitorUiState,
  type RenderSpatialCustodyCommand,
  type SubmitControlActionCommand,
  type SubmitEquipmentControlActionCommand,
  type SwitchModeCommand,
  type UiTransitionOutcome,
} from "../state/monitorStateMachine";
import {
  auxModesMatchLive,
  computeDerivedUiMetrics,
  deriveConnectionStateFromHealth,
  detectAuxRebuildingSeq,
  isAnySpatialHaltActive,
  mergeByKey,
  mergeSpatialAuxMonotonic,
} from "./monitorStoreHelpers";
import { applySseTableRow } from "./monitorSsePatchFold";

/**
 * Pure immutable reducer & atomic fold for `MonitorRxStore` (P0-1..P0-4, P1-1, R-30).
 */

export type SseServerMessage =
  | { readonly kind: "patch"; readonly payload: SsePatchEnvelope }
  | { readonly kind: "snapshot-required"; readonly payload: SseSnapshotRequiredPayload }
  | { readonly kind: "heartbeat"; readonly payload: SseHeartbeatPayload }
  | { readonly kind: "disconnected"; readonly code: MonitorRejectCode; readonly detail: string };

export interface MonitorStoreState {
  readonly ui: MonitorUiState;
  readonly health: MonitorHealthResponse | undefined;
  readonly snapshotSeq: number;
  readonly lastEventSeq: number;
  readonly lastHeartbeatSeq: number;
  readonly workOrders: ReadonlyArray<WorkOrderView>;
  readonly lots: ReadonlyArray<LotView>;
  readonly controlPlane: ControlPlaneView | undefined;
  readonly areas: ReadonlyArray<EquipmentAreaView>;
  readonly violations: ReadonlyArray<InvariantViolationView>;
  readonly timeline: ReadonlyArray<TimelineView>;
  readonly branches: ReadonlyArray<BranchView>;
  readonly splitMergeEdges: ReadonlyArray<SplitMergeEdge>;
  readonly custodyPools: ReadonlyArray<CustodyPoolView>;
  readonly deliveryTransfers: ReadonlyArray<DeliveryTransferView>;
  readonly custodyReBatches: ReadonlyArray<CustodyReBatchView>;
  readonly spatialSummary: SpatialConservationSummary;
  readonly lastRejectCode: MonitorRejectCode | undefined;
  readonly lastRejectDetail: string | undefined;
  readonly lastControlNotice: string | undefined;
  readonly snapshotRequiredReason: string | undefined;
}

export const INITIAL_MONITOR_STORE_STATE: MonitorStoreState = {
  ui: INITIAL_MONITOR_UI_STATE,
  health: undefined,
  snapshotSeq: 0,
  lastEventSeq: 0,
  lastHeartbeatSeq: 0,
  workOrders: [],
  lots: [],
  controlPlane: undefined,
  areas: [],
  violations: [],
  timeline: [],
  branches: [],
  splitMergeEdges: [],
  custodyPools: [],
  deliveryTransfers: [],
  custodyReBatches: [],
  spatialSummary: EMPTY_SPATIAL_CONSERVATION_SUMMARY,
  lastRejectCode: undefined,
  lastRejectDetail: undefined,
  lastControlNotice: undefined,
  snapshotRequiredReason: undefined,
};

export interface AuxViewsLoadedEvent {
  readonly type: typeof MonitorStoreActionTypes.AuxViewsLoaded;
  readonly health: MonitorHealthResponse;
  readonly violations: ReadonlyArray<InvariantViolationView>;
  readonly timeline: ReadonlyArray<TimelineView>;
  readonly branches: ReadonlyArray<BranchView>;
  readonly splitMergeEdges: ReadonlyArray<SplitMergeEdge>;
  readonly custodyPools?: ReadonlyArray<CustodyPoolView>;
  readonly spatialSummary?: SpatialConservationSummary;
  readonly custodyProjectionPhase?: MonitorHealthResponse["projectionPhase"];
  readonly custodyDataSourceMode?: DataSourceMode;
  readonly custodySnapshotSeq?: number;
  readonly deliveryTransfers?: ReadonlyArray<DeliveryTransferView>;
  readonly custodyReBatches?: ReadonlyArray<CustodyReBatchView>;
  readonly transfersProjectionPhase?: MonitorHealthResponse["projectionPhase"];
  readonly transfersDataSourceMode?: DataSourceMode;
  readonly transfersSnapshotSeq?: number;
}

export type MonitorStoreEvent =
  | {
      readonly type: typeof MonitorStoreActionTypes.SnapshotLoaded;
      readonly snapshot: MonitorSnapshotResponse;
      readonly health: MonitorHealthResponse;
    }
  | AuxViewsLoadedEvent
  | {
      readonly type: typeof MonitorStoreActionTypes.ReplayFixtureLoaded;
      readonly fixture: MonarchReplayFixture;
    }
  | { readonly type: typeof MonitorStoreActionTypes.SseMessage; readonly message: SseServerMessage }
  | { readonly type: typeof MonitorStoreActionTypes.SwitchMode; readonly cmd: SwitchModeCommand }
  | {
      readonly type: typeof MonitorStoreActionTypes.SubmitControl;
      readonly cmd: SubmitControlActionCommand;
    }
  | {
      readonly type: typeof MonitorStoreActionTypes.SubmitEquipmentControl;
      readonly cmd: SubmitEquipmentControlActionCommand;
    }
  | {
      readonly type: typeof MonitorStoreActionTypes.ControlActionResult;
      readonly ok: true;
      readonly summary: string;
    }
  | {
      readonly type: typeof MonitorStoreActionTypes.ControlActionResult;
      readonly ok: false;
      readonly code: MonitorRejectCode;
      readonly detail: string;
    }
  | {
      readonly type: typeof MonitorStoreActionTypes.ConfigureSplitMerge;
      readonly cmd: ConfigureSplitMergeDrawerCommand;
    }
  | {
      readonly type: typeof MonitorStoreActionTypes.RenderSpatialCustody;
      readonly cmd: RenderSpatialCustodyCommand;
    };

interface TransportErrorInfo {
  readonly code: MonitorRejectCode;
  readonly detail: string;
}

// 100% atomic patch fold (P0-1 & P0-5): on reject, rolls back to `prevState` completely.
function foldUiMetricsPatch(
  prevState: MonitorStoreState,
  candidateState: MonitorStoreState,
  patchConnection: ConnectionState,
  sourceModeMatches: boolean,
  transportError?: TransportErrorInfo
): MonitorStoreState {
  const derived = computeDerivedUiMetrics(
    candidateState.workOrders,
    candidateState.lots,
    candidateState.areas
  );
  const outcome = applyProjectionPatch(candidateState.ui, {
    patchConnection,
    patchSourceMatchesMode: sourceModeMatches,
    zeroItemBatchPresent: derived.zeroItemBatchPresent,
    historyTimestampSynthesized: derived.historyTimestampSynthesized,
    autoReleaseAttempted: false,
    patchDeltaItems: derived.deltaItems,
    patchDeltaAmountMinor: derived.deltaAmountMinor,
    patchInFlightItems: derived.inFlightItems,
    patchUncertainHeldItems: derived.uncertainHeldItems,
    patchPendingBreakpointItems: derived.pendingBreakpointItems,
    patchActiveWipItems: derived.activeWipItems,
    patchTotalUnits: derived.totalUnits,
    patchAvailableUnits: derived.availableUnits,
    patchBusyUnits: derived.busyUnits,
    patchEscalationLevel: derived.escalationLevel,
  });

  if (outcome.kind === "Rejected") {
    return {
      ...prevState,
      ui: outcome.nextState,
      lastRejectCode: outcome.code,
      lastRejectDetail: outcome.code,
      lastControlNotice: undefined,
    };
  }
  return {
    ...candidateState,
    ui: outcome.nextState,
    lastRejectCode: transportError?.code,
    lastRejectDetail: transportError?.detail,
    lastControlNotice: transportError === undefined ? candidateState.lastControlNotice : undefined,
  };
}

function reduceSsePatch(
  state: MonitorStoreState,
  payload: SsePatchEnvelope,
  isLiveMode: boolean
): MonitorStoreState {
  if (isLiveMode && payload.seq < state.lastEventSeq) {
    return state;
  }
  const updated = applySseTableRow(state, payload);
  const candidate: MonitorStoreState = {
    ...updated,
    lastEventSeq: Math.max(updated.lastEventSeq, payload.seq),
  };
  const conn = deriveConnectionStateFromHealth(candidate.health, candidate.violations.length, {
    spatialSummary: candidate.spatialSummary,
  });
  return foldUiMetricsPatch(state, candidate, conn, isLiveMode);
}

function reduceSseMessage(
  state: MonitorStoreState,
  message: SseServerMessage
): MonitorStoreState {
  const isLiveMode = state.ui.dataSourceMode === MonitorStatusLabels.ModeLive;
  switch (message.kind) {
    case "patch":
      return reduceSsePatch(state, message.payload, isLiveMode);
    case "snapshot-required":
      return foldUiMetricsPatch(
        state,
        { ...state, snapshotRequiredReason: message.payload.reason },
        MonitorStatusLabels.ConnSnapshotRequired,
        isLiveMode
      );
    case "heartbeat":
      return isLiveMode
        ? {
            ...state,
            lastHeartbeatSeq: Math.max(state.lastHeartbeatSeq, message.payload.lastServedSeq),
          }
        : state;
    case "disconnected":
      return foldUiMetricsPatch(
        state,
        state,
        MonitorStatusLabels.ConnDisconnected,
        isLiveMode,
        { code: message.code, detail: message.detail }
      );
  }
}

function enterRebuildingState(
  state: MonitorStoreState,
  health: MonitorHealthResponse,
  replaySeq: number,
  preserveSpatialHalt: boolean
): MonitorStoreState {
  const modeRes = switchMode(state.ui, {
    modeAction: "EnterReplay",
    targetReplaySeq: replaySeq,
    controlTokenValid: false,
    controlTokenRoleMatches: false,
  });
  const rebuildingHealth: MonitorHealthResponse = {
    ...health,
    projectionPhase: MonitorStatusLabels.PhaseRebuilding,
    invariantStatus: preserveSpatialHalt
      ? MonitorStatusLabels.InvariantFailHalted
      : health.invariantStatus,
  };
  const spatialSummary: SpatialConservationSummary = preserveSpatialHalt
    ? {
        ...EMPTY_SPATIAL_CONSERVATION_SUMMARY,
        i11Status: MonitorStatusLabels.InvariantFailHalted,
      }
    : EMPTY_SPATIAL_CONSERVATION_SUMMARY;
  const candidate: MonitorStoreState = {
    ...INITIAL_MONITOR_STORE_STATE,
    ui: modeRes.nextState,
    health: rebuildingHealth,
    snapshotSeq: replaySeq,
    lastEventSeq: replaySeq,
    lastHeartbeatSeq: replaySeq,
    spatialSummary,
    snapshotRequiredReason: MonitorStatusLabels.PhaseRebuilding,
  };
  return foldUiMetricsPatch(state, candidate, MonitorStatusLabels.ConnSnapshotRequired, true);
}

function reduceSnapshotLoaded(
  state: MonitorStoreState,
  snapshot: MonitorSnapshotResponse,
  health: MonitorHealthResponse
): MonitorStoreState {
  if (
    snapshot.projectionPhase === MonitorStatusLabels.PhaseRebuilding ||
    health.projectionPhase === MonitorStatusLabels.PhaseRebuilding
  ) {
    const haltActive = isAnySpatialHaltActive(state.spatialSummary, health, snapshot.spatialSummary);
    return enterRebuildingState(state, health, snapshot.snapshotSeq, haltActive);
  }
  const sourceMatches = snapshot.dataSourceMode === state.ui.dataSourceMode;
  const conn = deriveConnectionStateFromHealth(health, snapshot.violations.length, {
    extraProjectionPhases: [snapshot.projectionPhase],
    spatialSummary: snapshot.spatialSummary,
  });
  const candidate: MonitorStoreState = {
    ...state,
    health,
    snapshotSeq: snapshot.snapshotSeq,
    lastEventSeq: snapshot.snapshotSeq,
    lastHeartbeatSeq: snapshot.snapshotSeq,
    workOrders: snapshot.workOrders,
    lots: snapshot.lots,
    controlPlane: snapshot.controlPlane,
    areas: snapshot.areas,
    violations: snapshot.violations,
    timeline: [],
    branches: [],
    splitMergeEdges: [],
    custodyPools: snapshot.custodyPools,
    deliveryTransfers: snapshot.deliveryTransfers,
    custodyReBatches: snapshot.custodyReBatches,
    spatialSummary: snapshot.spatialSummary,
    lastControlNotice: undefined,
    snapshotRequiredReason: undefined,
  };
  return foldUiMetricsPatch(state, candidate, conn, sourceMatches);
}

function reduceAuxViewsLoaded(
  state: MonitorStoreState,
  event: AuxViewsLoadedEvent
): MonitorStoreState {
  if (state.ui.dataSourceMode !== MonitorStatusLabels.ModeLive) {
    return state;
  }
  const rebuildingSeq = detectAuxRebuildingSeq(event);
  if (rebuildingSeq !== undefined) {
    const haltActive = isAnySpatialHaltActive(
      state.spatialSummary,
      event.health,
      event.spatialSummary
    );
    return enterRebuildingState(state, event.health, rebuildingSeq, haltActive);
  }
  const mergedSpatial = mergeSpatialAuxMonotonic(state, event);
  const candidate: MonitorStoreState = {
    ...state,
    health: event.health,
    violations: event.violations,
    timeline: mergeByKey(
      state.timeline,
      event.timeline,
      (t) => String(t.globalSeq),
      (a, b) => a.globalSeq - b.globalSeq
    ),
    branches: mergeByKey(state.branches, event.branches, (b) => b.branchId),
    splitMergeEdges: mergeByKey(
      state.splitMergeEdges,
      event.splitMergeEdges,
      (e) => e.edgeId
    ),
    ...mergedSpatial,
  };
  const conn = deriveConnectionStateFromHealth(event.health, event.violations.length, {
    extraProjectionPhases: [event.custodyProjectionPhase, event.transfersProjectionPhase],
    spatialSummary: mergedSpatial.spatialSummary,
  });
  return foldUiMetricsPatch(state, candidate, conn, auxModesMatchLive(event));
}

function reduceReplayFixtureLoaded(
  state: MonitorStoreState,
  fixture: MonarchReplayFixture
): MonitorStoreState {
  const modeOutcome = switchMode(state.ui, {
    modeAction: "EnterReplay",
    targetReplaySeq: fixture.snapshot.snapshotSeq,
    controlTokenValid: false,
    controlTokenRoleMatches: false,
  });
  const candidate: MonitorStoreState = {
    ...state,
    ui: modeOutcome.nextState,
    health: fixture.health,
    snapshotSeq: fixture.snapshot.snapshotSeq,
    lastEventSeq: fixture.snapshot.snapshotSeq,
    lastHeartbeatSeq: fixture.snapshot.snapshotSeq,
    workOrders: fixture.snapshot.workOrders,
    lots: fixture.snapshot.lots,
    controlPlane: fixture.controlPlane.controlPlane,
    areas: fixture.snapshot.areas,
    violations: fixture.violations.violations,
    timeline: fixture.timelinesByCorrelation.flatMap((t) => t.entries),
    branches: fixture.branchesByLot.flatMap((b) => b.branches),
    splitMergeEdges: fixture.branchesByLot.flatMap((b) => b.edges),
    custodyPools: fixture.snapshot.custodyPools,
    deliveryTransfers: fixture.snapshot.deliveryTransfers,
    custodyReBatches: fixture.snapshot.custodyReBatches,
    spatialSummary: fixture.snapshot.spatialSummary,
    lastControlNotice: undefined,
    snapshotRequiredReason: undefined,
  };
  const conn = deriveConnectionStateFromHealth(
    fixture.health,
    fixture.violations.violations.length,
    {
      extraProjectionPhases: [fixture.snapshot.projectionPhase],
      spatialSummary: fixture.snapshot.spatialSummary,
    }
  );
  return foldUiMetricsPatch(state, candidate, conn, true);
}

function applyUiOutcome(
  state: MonitorStoreState,
  outcome: UiTransitionOutcome
): MonitorStoreState {
  if (outcome.kind === "Rejected") {
    return {
      ...state,
      ui: outcome.nextState,
      lastRejectCode: outcome.code,
      lastRejectDetail: outcome.code,
      lastControlNotice: undefined,
    };
  }
  return {
    ...state,
    ui: outcome.nextState,
    lastRejectCode: undefined,
    lastRejectDetail: undefined,
    lastControlNotice: undefined,
  };
}

function reduceSwitchMode(
  state: MonitorStoreState,
  cmd: SwitchModeCommand
): MonitorStoreState {
  const outcome = switchMode(state.ui, cmd);
  const next = applyUiOutcome(state, outcome);
  if (
    outcome.kind !== "Rejected" &&
    cmd.modeAction === "EnterLive" &&
    state.ui.dataSourceMode === MonitorStatusLabels.ModeReplay
  ) {
    return {
      ...INITIAL_MONITOR_STORE_STATE,
      ui: {
        ...INITIAL_MONITOR_UI_STATE,
        dataSourceMode: outcome.nextState.dataSourceMode,
        authzMode: outcome.nextState.authzMode,
        connectionState: outcome.nextState.connectionState,
        liveBadgeVisible: outcome.nextState.liveBadgeVisible,
        replayBadgeVisible: outcome.nextState.replayBadgeVisible,
        controlChannelEnabled: outcome.nextState.controlChannelEnabled,
        replaySeq: outcome.nextState.replaySeq,
        timelineAxisMode: outcome.nextState.timelineAxisMode,
        bandwidthEncoding: outcome.nextState.bandwidthEncoding,
      },
    };
  }
  return next;
}

function reduceControlActionResult(
  state: MonitorStoreState,
  event: Extract<
    MonitorStoreEvent,
    { readonly type: typeof MonitorStoreActionTypes.ControlActionResult }
  >
): MonitorStoreState {
  if (state.ui.dataSourceMode !== MonitorStatusLabels.ModeLive) {
    return state;
  }
  return event.ok
    ? {
        ...state,
        lastControlNotice: event.summary,
        lastRejectCode: undefined,
        lastRejectDetail: undefined,
      }
    : {
        ...state,
        lastControlNotice: undefined,
        lastRejectCode: event.code,
        lastRejectDetail: event.detail,
      };
}

function tryReduceDataEvent(
  state: MonitorStoreState,
  event: MonitorStoreEvent
): MonitorStoreState | undefined {
  if (event.type === MonitorStoreActionTypes.SnapshotLoaded) {
    return reduceSnapshotLoaded(state, event.snapshot, event.health);
  }
  if (event.type === MonitorStoreActionTypes.AuxViewsLoaded) {
    return reduceAuxViewsLoaded(state, event);
  }
  if (event.type === MonitorStoreActionTypes.ReplayFixtureLoaded) {
    return reduceReplayFixtureLoaded(state, event.fixture);
  }
  if (event.type === MonitorStoreActionTypes.SseMessage) {
    return reduceSseMessage(state, event.message);
  }
  if (event.type === MonitorStoreActionTypes.ControlActionResult) {
    return reduceControlActionResult(state, event);
  }
  return undefined;
}

function reduceUiCommandEvent(
  state: MonitorStoreState,
  event: MonitorStoreEvent
): MonitorStoreState {
  if (event.type === MonitorStoreActionTypes.SwitchMode) {
    return reduceSwitchMode(state, event.cmd);
  }
  if (event.type === MonitorStoreActionTypes.SubmitControl) {
    return applyUiOutcome(state, submitControlAction(state.ui, event.cmd));
  }
  if (event.type === MonitorStoreActionTypes.SubmitEquipmentControl) {
    return applyUiOutcome(state, submitEquipmentControlAction(state.ui, event.cmd));
  }
  if (event.type === MonitorStoreActionTypes.ConfigureSplitMerge) {
    return applyUiOutcome(state, configureSplitMergeDrawer(state.ui, event.cmd));
  }
  if (event.type === MonitorStoreActionTypes.RenderSpatialCustody) {
    return applyUiOutcome(state, renderSpatialCustody(state.ui, event.cmd));
  }
  return state;
}

export function reduceMonitorStore(
  state: MonitorStoreState,
  event: MonitorStoreEvent
): MonitorStoreState {
  return tryReduceDataEvent(state, event) ?? reduceUiCommandEvent(state, event);
}

import {
  MonitorSseOps,
  MonitorStatusLabels,
  MonitorStoreActionTypes,
  MonitorTableNames,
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
import type {
  BranchView,
  ConnectionState,
  ControlPlaneView,
  EquipmentAreaView,
  InvariantViolationView,
  LotView,
  SplitMergeEdge,
  TimelineView,
  WorkOrderView,
} from "../protocol/readSideSchemas";
import {
  INITIAL_MONITOR_UI_STATE,
  applyProjectionPatch,
  configureSplitMergeDrawer,
  submitControlAction,
  submitEquipmentControlAction,
  switchMode,
  type ConfigureSplitMergeDrawerCommand,
  type MonitorUiState,
  type SubmitControlActionCommand,
  type SubmitEquipmentControlActionCommand,
  type SwitchModeCommand,
  type UiTransitionOutcome,
} from "../state/monitorStateMachine";
import {
  computeDerivedUiMetrics,
  deriveConnectionStateFromHealth,
  mergeByKey,
  upsertByKey,
} from "./monitorStoreHelpers";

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
    };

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

function applySseTableRow(
  state: MonitorStoreState,
  env: SsePatchEnvelope
): MonitorStoreState {
  switch (env.table) {
    case MonitorTableNames.WorkOrderView:
      return {
        ...state,
        workOrders: upsertByKey(state.workOrders, (w) => w.identity.workOrderId, env.key, env.op, env.view),
      };
    case MonitorTableNames.LotView:
      return {
        ...state,
        lots: upsertByKey(state.lots, (l) => l.originalLotId, env.key, env.op, env.view),
      };
    case MonitorTableNames.ControlPlaneView:
      return applyControlPlaneRow(state, env.op, env.view);
    case MonitorTableNames.EquipmentAreaView:
      return {
        ...state,
        areas: upsertByKey(state.areas, (a) => a.areaId, env.key, env.op, env.view),
      };
    case MonitorTableNames.TimelineView:
      return {
        ...state,
        timeline: upsertByKey(state.timeline, (t) => String(t.globalSeq), env.key, env.op, env.view),
      };
    case MonitorTableNames.InvariantViolationView:
      return {
        ...state,
        violations: upsertByKey(state.violations, (v) => v.violationId, env.key, env.op, env.view),
      };
    case MonitorTableNames.SplitMergeEdge:
      return {
        ...state,
        splitMergeEdges: upsertByKey(state.splitMergeEdges, (e) => e.edgeId, env.key, env.op, env.view),
      };
    case MonitorTableNames.BranchView:
      return {
        ...state,
        branches: upsertByKey(state.branches, (b) => b.branchId, env.key, env.op, env.view),
      };
  }
}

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
  const conn = deriveConnectionStateFromHealth(candidate.health, candidate.violations.length);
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
  replaySeq: number
): MonitorStoreState {
  const modeRes = switchMode(state.ui, {
    modeAction: "EnterReplay",
    targetReplaySeq: replaySeq,
    controlTokenValid: false,
    controlTokenRoleMatches: false,
  });
  const candidate: MonitorStoreState = {
    ...INITIAL_MONITOR_STORE_STATE,
    ui: modeRes.nextState,
    health,
    snapshotSeq: replaySeq,
    lastEventSeq: replaySeq,
    lastHeartbeatSeq: replaySeq,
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
    return enterRebuildingState(state, health, snapshot.snapshotSeq);
  }
  const sourceMatches = snapshot.dataSourceMode === state.ui.dataSourceMode;
  const conn = deriveConnectionStateFromHealth(health, snapshot.violations.length);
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
  if (event.health.projectionPhase === MonitorStatusLabels.PhaseRebuilding) {
    return enterRebuildingState(state, event.health, event.health.projectedSeq);
  }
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
  };
  const conn = deriveConnectionStateFromHealth(event.health, event.violations.length);
  return foldUiMetricsPatch(state, candidate, conn, true);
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
    lastControlNotice: undefined,
    snapshotRequiredReason: undefined,
  };
  const conn = deriveConnectionStateFromHealth(fixture.health, fixture.violations.violations.length);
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

export function reduceMonitorStore(
  state: MonitorStoreState,
  event: MonitorStoreEvent
): MonitorStoreState {
  switch (event.type) {
    case MonitorStoreActionTypes.SnapshotLoaded:
      return reduceSnapshotLoaded(state, event.snapshot, event.health);
    case MonitorStoreActionTypes.AuxViewsLoaded:
      return reduceAuxViewsLoaded(state, event);
    case MonitorStoreActionTypes.ReplayFixtureLoaded:
      return reduceReplayFixtureLoaded(state, event.fixture);
    case MonitorStoreActionTypes.SseMessage:
      return reduceSseMessage(state, event.message);
    case MonitorStoreActionTypes.SwitchMode:
      return reduceSwitchMode(state, event.cmd);
    case MonitorStoreActionTypes.SubmitControl:
      return applyUiOutcome(state, submitControlAction(state.ui, event.cmd));
    case MonitorStoreActionTypes.SubmitEquipmentControl:
      return applyUiOutcome(state, submitEquipmentControlAction(state.ui, event.cmd));
    case MonitorStoreActionTypes.ControlActionResult:
      return reduceControlActionResult(state, event);
    case MonitorStoreActionTypes.ConfigureSplitMerge:
      return applyUiOutcome(state, configureSplitMergeDrawer(state.ui, event.cmd));
  }
}

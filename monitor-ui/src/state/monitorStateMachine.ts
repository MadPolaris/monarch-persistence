import {
  MonitorRejectCodes,
  MonitorStatusLabels,
  type MonitorRejectCode,
} from "../protocol/monitorConstants";
import type {
  AuthzMode,
  BandwidthEncoding,
  ConnectionState,
  DataSourceMode,
  TimelineAxisMode,
  UiEscalationLevel,
} from "../protocol/readSideSchemas";

export {
  isUnitCapableForAction,
  isUnitStateEligibleForAction,
  isUnitVerificationEligible,
  submitEquipmentControlAction,
  type EquipmentControlActionKind,
  type SubmitEquipmentControlActionCommand,
} from "./equipmentControlStateMachine";
export {
  computeNodeInFlightItems,
  computeTotalRouteInFlightItems,
  isBusyEquipmentUnit,
  isBusyUnitContextComplete,
  isTransferActive,
  renderSpatialCustody,
  type RenderSpatialCustodyCommand,
} from "./spatialCustodyStateMachine";

/**
 * Pure Immutable State Machine for ALL 85 locked `MonitorUi` EARS rules:
 *   - MonitorUi.SwitchMode (10 rules)
 *   - MonitorUi.ApplyProjectionPatch (16 rules)
 *   - MonitorUi.SubmitControlAction (12 rules)
 *   - MonitorUi.SubmitEquipmentControlAction (18 rules)
 *   - MonitorUi.ConfigureSplitMergeDrawer (6 rules)
 *   - MonitorUi.RenderSpatialCustody (23 rules)
 *
 * Strictly zero React/RxJS/DOM imports, zero `let`, zero `throw`, zero `Date.now()`,
 * CCN <= 10 per function (R-30). Single source of truth for both browser UI and Scala TCK bridge.
 */

export interface MonitorUiState {
  readonly dataSourceMode: DataSourceMode;
  readonly authzMode: AuthzMode;
  readonly connectionState: ConnectionState;
  readonly timelineAxisMode: TimelineAxisMode;
  readonly bandwidthEncoding: BandwidthEncoding;
  readonly escalationAlertLevel: UiEscalationLevel;
  readonly liveBadgeVisible: boolean;
  readonly replayBadgeVisible: boolean;
  readonly controlChannelEnabled: boolean;
  readonly conservationDeltaItems: number;
  readonly conservationDeltaAmountMinor: number;
  readonly conservationRedAlert: boolean;
  readonly conwipActiveWipItems: number;
  readonly pendingBreakpointItems: number;
  readonly inFlightItems: number;
  readonly uncertainHeldItems: number;
  readonly totalUnits: number;
  readonly availableUnits: number;
  readonly busyUnits: number;
  readonly replaySeq: number;
}

export const INITIAL_MONITOR_UI_STATE: MonitorUiState = {
  dataSourceMode: MonitorStatusLabels.ModeLive,
  authzMode: MonitorStatusLabels.AuthzReadOnly,
  connectionState: MonitorStatusLabels.ConnConnected,
  timelineAxisMode: MonitorStatusLabels.AxisEventOrder,
  bandwidthEncoding: MonitorStatusLabels.BandwidthItems,
  escalationAlertLevel: MonitorStatusLabels.EscalationNone,
  liveBadgeVisible: true,
  replayBadgeVisible: false,
  controlChannelEnabled: false,
  conservationDeltaItems: 0,
  conservationDeltaAmountMinor: 0,
  conservationRedAlert: false,
  conwipActiveWipItems: 0,
  pendingBreakpointItems: 0,
  inFlightItems: 0,
  uncertainHeldItems: 0,
  totalUnits: 0,
  availableUnits: 0,
  busyUnits: 0,
  replaySeq: 0,
};

export type MonitorTransitionTarget =
  | typeof MonitorStatusLabels.TargetDataSourceMode
  | typeof MonitorStatusLabels.TargetAuthzMode
  | typeof MonitorStatusLabels.TargetConnectionState;

export type UiTransitionOutcome =
  | {
      readonly kind: "Rejected";
      readonly code: MonitorRejectCode;
      readonly nextState: MonitorUiState;
    }
  | {
      readonly kind: "Transitioned";
      readonly target: MonitorTransitionTarget;
      readonly value: string;
      readonly nextState: MonitorUiState;
    }
  | {
      readonly kind: "SucceededEmpty";
      readonly nextState: MonitorUiState;
    };

export type SwitchModeAction =
  | "EnterReplay"
  | "EnterLive"
  | "EnableControl"
  | "ReturnReadOnly";

export interface SwitchModeCommand {
  readonly modeAction: SwitchModeAction;
  readonly targetReplaySeq: number;
  readonly controlTokenValid: boolean;
  readonly controlTokenRoleMatches: boolean;
}

export interface ApplyProjectionPatchCommand {
  readonly patchConnection: ConnectionState;
  readonly patchSourceMatchesMode: boolean;
  readonly zeroItemBatchPresent: boolean;
  readonly historyTimestampSynthesized: boolean;
  readonly autoReleaseAttempted: boolean;
  readonly patchDeltaItems: number;
  readonly patchDeltaAmountMinor: number;
  readonly patchInFlightItems: number;
  readonly patchUncertainHeldItems: number;
  readonly patchPendingBreakpointItems: number;
  readonly patchActiveWipItems: number;
  readonly patchTotalUnits: number;
  readonly patchAvailableUnits: number;
  readonly patchBusyUnits: number;
  readonly patchEscalationLevel: UiEscalationLevel;
}

export type ControlActionKind =
  | "ReleaseBreakpoint"
  | "StepToNextOutcome"
  | "ApplyDisposition"
  | "UpsertBreakpointPolicy"
  | "InitiateRotation"
  | "ClearAnyHold"
  | "GlobalBreakpoint";

export interface SubmitControlActionCommand {
  readonly actionKind: ControlActionKind;
  readonly operatorPresent: boolean;
  readonly reasonPresent: boolean;
  readonly targetEntryExists: boolean;
  readonly identityMatches: boolean;
  readonly storedHoldIsBreakpoint: boolean;
}

export interface ConfigureSplitMergeDrawerCommand {
  readonly targetAxis: TimelineAxisMode;
  readonly targetEncoding: BandwidthEncoding;
  readonly dualEncodingRequested: boolean;
  readonly crossWoMergeEdgeRequested: boolean;
  readonly targetEntryExists: boolean;
  readonly lotIdMatches: boolean;
  readonly branchCount: number;
}

function reject(
  state: MonitorUiState,
  code: MonitorRejectCode
): UiTransitionOutcome {
  return { kind: "Rejected", code, nextState: state };
}

function transition(
  nextState: MonitorUiState,
  target: MonitorTransitionTarget,
  value: string
): UiTransitionOutcome {
  return { kind: "Transitioned", target, value, nextState };
}

// --- 1. MonitorUi.SwitchMode (10 rules) ---

function handleEnterReplay(
  state: MonitorUiState,
  targetReplaySeq: number
): UiTransitionOutcome {
  if (targetReplaySeq < 0) {
    return reject(state, MonitorRejectCodes.UI_INVALID_REPLAY_SEQ);
  }
  const nextState: MonitorUiState = {
    ...state,
    dataSourceMode: MonitorStatusLabels.ModeReplay,
    liveBadgeVisible: false,
    replayBadgeVisible: true,
    controlChannelEnabled: false,
    replaySeq: targetReplaySeq,
  };
  return transition(
    nextState,
    MonitorStatusLabels.TargetDataSourceMode,
    MonitorStatusLabels.ModeReplay
  );
}

function handleEnterLive(state: MonitorUiState): UiTransitionOutcome {
  const enableCtrl =
    state.authzMode === MonitorStatusLabels.AuthzControl &&
    state.connectionState !== MonitorStatusLabels.ConnProjectionHalted;
  const nextState: MonitorUiState = {
    ...state,
    dataSourceMode: MonitorStatusLabels.ModeLive,
    liveBadgeVisible: true,
    replayBadgeVisible: false,
    controlChannelEnabled: enableCtrl,
  };
  return transition(
    nextState,
    MonitorStatusLabels.TargetDataSourceMode,
    MonitorStatusLabels.ModeLive
  );
}

function handleEnableControl(
  state: MonitorUiState,
  cmd: SwitchModeCommand
): UiTransitionOutcome {
  if (state.dataSourceMode === MonitorStatusLabels.ModeReplay) {
    return reject(state, MonitorRejectCodes.UI_CONTROL_FORBIDDEN_IN_REPLAY);
  }
  if (state.connectionState === MonitorStatusLabels.ConnProjectionHalted) {
    return reject(state, MonitorRejectCodes.UI_CONTROL_FORBIDDEN_WHEN_HALTED);
  }
  if (!cmd.controlTokenValid) {
    return reject(state, MonitorRejectCodes.UI_CONTROL_AUTHZ_REQUIRED);
  }
  if (!cmd.controlTokenRoleMatches) {
    return reject(state, MonitorRejectCodes.UI_CONTROL_TOKEN_ROLE_MISMATCH);
  }
  const nextState: MonitorUiState = {
    ...state,
    authzMode: MonitorStatusLabels.AuthzControl,
    controlChannelEnabled: true,
  };
  return transition(
    nextState,
    MonitorStatusLabels.TargetAuthzMode,
    MonitorStatusLabels.AuthzControl
  );
}

function handleReturnReadOnly(state: MonitorUiState): UiTransitionOutcome {
  const nextState: MonitorUiState = {
    ...state,
    authzMode: MonitorStatusLabels.AuthzReadOnly,
    controlChannelEnabled: false,
  };
  return transition(
    nextState,
    MonitorStatusLabels.TargetAuthzMode,
    MonitorStatusLabels.AuthzReadOnly
  );
}

export function switchMode(
  state: MonitorUiState,
  cmd: SwitchModeCommand
): UiTransitionOutcome {
  switch (cmd.modeAction) {
    case "EnterReplay":
      return handleEnterReplay(state, cmd.targetReplaySeq);
    case "EnterLive":
      return handleEnterLive(state);
    case "EnableControl":
      return handleEnableControl(state, cmd);
    case "ReturnReadOnly":
      return handleReturnReadOnly(state);
  }
}

// --- 2. MonitorUi.ApplyProjectionPatch (16 rules) ---

function validatePatchIntegrityFlags(
  cmd: ApplyProjectionPatchCommand
): MonitorRejectCode | undefined {
  if (!cmd.patchSourceMatchesMode) {
    return MonitorRejectCodes.UI_PATCH_MODE_MISMATCH;
  }
  if (cmd.zeroItemBatchPresent) {
    return MonitorRejectCodes.UI_ZERO_ITEM_BATCH_FORBIDDEN;
  }
  if (cmd.historyTimestampSynthesized) {
    return MonitorRejectCodes.UI_SYNTHETIC_HISTORY_TIMESTAMP_FORBIDDEN;
  }
  if (cmd.autoReleaseAttempted) {
    return MonitorRejectCodes.UI_ESCALATION_AUTO_RELEASE_FORBIDDEN;
  }
  return undefined;
}

function validatePatchNonNegativeMetrics(
  cmd: ApplyProjectionPatchCommand
): MonitorRejectCode | undefined {
  const hasNegative =
    cmd.patchInFlightItems < 0 ||
    cmd.patchUncertainHeldItems < 0 ||
    cmd.patchPendingBreakpointItems < 0 ||
    cmd.patchAvailableUnits < 0 ||
    cmd.patchBusyUnits < 0;
  return hasNegative
    ? MonitorRejectCodes.UI_NEGATIVE_METRIC_FORBIDDEN
    : undefined;
}

function validatePatchFormulas(
  cmd: ApplyProjectionPatchCommand
): MonitorRejectCode | undefined {
  const expectedActiveWip =
    cmd.patchInFlightItems +
    cmd.patchUncertainHeldItems +
    cmd.patchPendingBreakpointItems;
  if (cmd.patchActiveWipItems !== expectedActiveWip) {
    return MonitorRejectCodes.UI_CONWIP_FORMULA_MISMATCH;
  }
  if (cmd.patchTotalUnits !== cmd.patchAvailableUnits + cmd.patchBusyUnits) {
    return MonitorRejectCodes.UI_DEV_COUNT_DIVERGENT;
  }
  return undefined;
}

export function applyProjectionPatch(
  state: MonitorUiState,
  cmd: ApplyProjectionPatchCommand
): UiTransitionOutcome {
  const precheckError =
    validatePatchIntegrityFlags(cmd) ??
    validatePatchNonNegativeMetrics(cmd) ??
    validatePatchFormulas(cmd);
  if (precheckError !== undefined) {
    return reject(state, precheckError);
  }

  const isHalted =
    cmd.patchConnection === MonitorStatusLabels.ConnProjectionHalted;
  const isLiveCtrl =
    state.dataSourceMode === MonitorStatusLabels.ModeLive &&
    state.authzMode === MonitorStatusLabels.AuthzControl;
  const deltaNonZero =
    cmd.patchDeltaItems !== 0 || cmd.patchDeltaAmountMinor !== 0;

  const nextState: MonitorUiState = {
    ...state,
    connectionState: cmd.patchConnection,
    controlChannelEnabled: !isHalted && isLiveCtrl,
    conservationDeltaItems: cmd.patchDeltaItems,
    conservationDeltaAmountMinor: cmd.patchDeltaAmountMinor,
    conservationRedAlert: isHalted || deltaNonZero,
    inFlightItems: cmd.patchInFlightItems,
    uncertainHeldItems: cmd.patchUncertainHeldItems,
    pendingBreakpointItems: cmd.patchPendingBreakpointItems,
    conwipActiveWipItems: cmd.patchActiveWipItems,
    availableUnits: cmd.patchAvailableUnits,
    busyUnits: cmd.patchBusyUnits,
    totalUnits: cmd.patchTotalUnits,
    escalationAlertLevel: cmd.patchEscalationLevel,
  };
  return transition(
    nextState,
    MonitorStatusLabels.TargetConnectionState,
    cmd.patchConnection
  );
}

// --- 3. MonitorUi.SubmitControlAction (12 rules) ---

function validateControlChannelGate(
  state: MonitorUiState
): MonitorRejectCode | undefined {
  if (state.dataSourceMode === MonitorStatusLabels.ModeReplay) {
    return MonitorRejectCodes.UI_CONTROL_DISABLED_IN_REPLAY;
  }
  if (state.authzMode === MonitorStatusLabels.AuthzReadOnly) {
    return MonitorRejectCodes.UI_CONTROL_REQUIRES_CONTROL_MODE;
  }
  if (state.connectionState === MonitorStatusLabels.ConnProjectionHalted) {
    return MonitorRejectCodes.UI_CONTROL_BLOCKED_BY_PROJECTION_HALT;
  }
  return undefined;
}

function validateControlAuditAndAction(
  cmd: SubmitControlActionCommand
): MonitorRejectCode | undefined {
  if (!cmd.operatorPresent) {
    return MonitorRejectCodes.UI_AUDIT_OPERATOR_REQUIRED;
  }
  if (!cmd.reasonPresent) {
    return MonitorRejectCodes.UI_AUDIT_REASON_REQUIRED;
  }
  if (cmd.actionKind === "ClearAnyHold") {
    return MonitorRejectCodes.UI_ARBITRARY_HOLD_CLEAR_FORBIDDEN;
  }
  if (cmd.actionKind === "GlobalBreakpoint") {
    return MonitorRejectCodes.UI_GLOBAL_BREAKPOINT_FORBIDDEN;
  }
  return undefined;
}

function validateControlTarget(
  cmd: SubmitControlActionCommand
): MonitorRejectCode | undefined {
  if (!cmd.targetEntryExists) {
    return MonitorRejectCodes.UI_TARGET_ENTRY_NOT_FOUND;
  }
  if (!cmd.identityMatches) {
    return MonitorRejectCodes.UI_TARGET_IDENTITY_MISMATCH;
  }
  if (cmd.actionKind === "ReleaseBreakpoint" && !cmd.storedHoldIsBreakpoint) {
    return MonitorRejectCodes.BREAKPOINT_HOLD_NOT_FOUND;
  }
  return undefined;
}

export function submitControlAction(
  state: MonitorUiState,
  cmd: SubmitControlActionCommand
): UiTransitionOutcome {
  const err =
    validateControlChannelGate(state) ??
    validateControlAuditAndAction(cmd) ??
    validateControlTarget(cmd);
  if (err !== undefined) {
    return reject(state, err);
  }
  return {
    kind: "SucceededEmpty",
    nextState: { ...state, controlChannelEnabled: true },
  };
}

// --- 4. MonitorUi.ConfigureSplitMergeDrawer (6 rules) ---

function validateSplitMergeDrawer(
  cmd: ConfigureSplitMergeDrawerCommand
): MonitorRejectCode | undefined {
  if (cmd.dualEncodingRequested) {
    return MonitorRejectCodes.UI_DUAL_BANDWIDTH_ENCODING_FORBIDDEN;
  }
  if (cmd.crossWoMergeEdgeRequested) {
    return MonitorRejectCodes.UI_CROSS_WO_MERGE_EDGE_FORBIDDEN;
  }
  if (!cmd.targetEntryExists) {
    return MonitorRejectCodes.UI_LOT_NOT_FOUND;
  }
  if (!cmd.lotIdMatches) {
    return MonitorRejectCodes.UI_LOT_IDENTITY_MISMATCH;
  }
  if (cmd.branchCount < 0) {
    return MonitorRejectCodes.UI_INVALID_BRANCH_COUNT;
  }
  return undefined;
}

export function configureSplitMergeDrawer(
  state: MonitorUiState,
  cmd: ConfigureSplitMergeDrawerCommand
): UiTransitionOutcome {
  const err = validateSplitMergeDrawer(cmd);
  if (err !== undefined) {
    return reject(state, err);
  }
  return {
    kind: "SucceededEmpty",
    nextState: {
      ...state,
      timelineAxisMode: cmd.targetAxis,
      bandwidthEncoding: cmd.targetEncoding,
    },
  };
}

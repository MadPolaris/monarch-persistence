import {
  MonitorRejectCodes,
  MonitorStatusLabels,
  type MonitorRejectCode,
} from "../protocol/monitorConstants";
import type {
  EquipmentUnitRow,
  LifecycleCommandKind,
  VerificationResolution,
} from "../protocol/readSideSchemas";
import type { MonitorUiState, UiTransitionOutcome } from "./monitorStateMachine";

/**
 * Pure Immutable State Machine for ALL 18 locked `MonitorUi.SubmitEquipmentControlAction` EARS rules
 * (`wave_2b3/monitor_ui_equipment_control_action.ears`).
 *
 * Strictly zero React/RxJS/DOM imports, zero `let`, zero `throw`, zero `Date.now()`, CCN <= 10 (R-30).
 */

export type EquipmentControlActionKind =
  | "DrainArea"
  | "ResumeArea"
  | "EquipmentStart"
  | "EquipmentPause"
  | "EquipmentResume"
  | "EquipmentGracefulStop"
  | "EquipmentAbort"
  | "EquipmentResolveVerification";

export interface SubmitEquipmentControlActionCommand {
  readonly equipActionKind: EquipmentControlActionKind;
  readonly operatorPresent: boolean;
  readonly reasonPresent: boolean;
  readonly targetEntryExists: boolean;
  readonly identityMatches: boolean;
  readonly capabilitySupported: boolean;
  readonly equipmentStateEligible: boolean;
  readonly verificationResolutionValid: boolean;
}

function rejectEquipment(
  state: MonitorUiState,
  code: MonitorRejectCode
): UiTransitionOutcome {
  return { kind: "Rejected", code, nextState: state };
}

function validateChannelGate(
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

function validateAuditAndForbiddenStart(
  cmd: SubmitEquipmentControlActionCommand
): MonitorRejectCode | undefined {
  if (!cmd.operatorPresent) {
    return MonitorRejectCodes.UI_AUDIT_OPERATOR_REQUIRED;
  }
  if (!cmd.reasonPresent) {
    return MonitorRejectCodes.UI_AUDIT_REASON_REQUIRED;
  }
  if (cmd.equipActionKind === "EquipmentStart") {
    return MonitorRejectCodes.UI_EQUIPMENT_START_FORBIDDEN;
  }
  return undefined;
}

function validateTargetIdentity(
  cmd: SubmitEquipmentControlActionCommand
): MonitorRejectCode | undefined {
  if (!cmd.targetEntryExists) {
    return MonitorRejectCodes.UI_TARGET_ENTRY_NOT_FOUND;
  }
  if (!cmd.identityMatches) {
    return MonitorRejectCodes.UI_TARGET_IDENTITY_MISMATCH;
  }
  return undefined;
}

function validateCapFirstUnit(
  cmd: SubmitEquipmentControlActionCommand
): MonitorRejectCode | undefined {
  if (!cmd.capabilitySupported) {
    return MonitorRejectCodes.CAPABILITY_NOT_SUPPORTED;
  }
  if (!cmd.equipmentStateEligible) {
    return MonitorRejectCodes.INVALID_STATE;
  }
  return undefined;
}

function validateAbortUnit(
  cmd: SubmitEquipmentControlActionCommand
): MonitorRejectCode | undefined {
  if (!cmd.equipmentStateEligible) {
    return MonitorRejectCodes.INVALID_STATE;
  }
  if (!cmd.capabilitySupported) {
    return MonitorRejectCodes.CAPABILITY_NOT_SUPPORTED;
  }
  return undefined;
}

function validateResolveVerification(
  cmd: SubmitEquipmentControlActionCommand
): MonitorRejectCode | undefined {
  if (!cmd.verificationResolutionValid) {
    return MonitorRejectCodes.HOST_INVALID_VERIFICATION_RESOLUTION;
  }
  if (!cmd.equipmentStateEligible) {
    return MonitorRejectCodes.HOST_NOT_IN_VERIFICATION;
  }
  return undefined;
}

function validateActionSpecificRules(
  cmd: SubmitEquipmentControlActionCommand
): MonitorRejectCode | undefined {
  switch (cmd.equipActionKind) {
    case "DrainArea":
    case "ResumeArea":
      return undefined;
    case "EquipmentStart":
      return MonitorRejectCodes.UI_EQUIPMENT_START_FORBIDDEN;
    case "EquipmentPause":
    case "EquipmentResume":
    case "EquipmentGracefulStop":
      return validateCapFirstUnit(cmd);
    case "EquipmentAbort":
      return validateAbortUnit(cmd);
    case "EquipmentResolveVerification":
      return validateResolveVerification(cmd);
  }
}

export function submitEquipmentControlAction(
  state: MonitorUiState,
  cmd: SubmitEquipmentControlActionCommand
): UiTransitionOutcome {
  const err =
    validateChannelGate(state) ??
    validateAuditAndForbiddenStart(cmd) ??
    validateTargetIdentity(cmd) ??
    validateActionSpecificRules(cmd);
  if (err !== undefined) {
    return rejectEquipment(state, err);
  }
  return {
    kind: "SucceededEmpty",
    nextState: { ...state, controlChannelEnabled: true },
  };
}

// --- Pure Single-Source UI Eligibility Helpers (aligned 1:1 with EquipmentHost) ---

function requiredCapabilityForAction(
  action: EquipmentControlActionKind
): LifecycleCommandKind | undefined {
  switch (action) {
    case "EquipmentStart":
      return "Start";
    case "EquipmentPause":
      return "Pause";
    case "EquipmentResume":
      return "Resume";
    case "EquipmentGracefulStop":
      return "GracefulStop";
    case "EquipmentAbort":
      return "Abort";
    case "DrainArea":
    case "ResumeArea":
    case "EquipmentResolveVerification":
      return undefined;
  }
}

export function isUnitCapableForAction(
  unit: EquipmentUnitRow,
  action: EquipmentControlActionKind
): boolean {
  const cap = requiredCapabilityForAction(action);
  if (cap === undefined) {
    return true;
  }
  return unit.capabilities.includes(cap);
}

function isUnitGracefulStopEligible(unit: EquipmentUnitRow): boolean {
  return (
    unit.executionState === MonitorStatusLabels.ExecRunning ||
    unit.executionState === MonitorStatusLabels.ExecPaused
  );
}

export function isUnitVerificationEligible(
  unit: EquipmentUnitRow,
  resolution: VerificationResolution | undefined
): boolean {
  if (unit.occupancyPhase !== MonitorStatusLabels.OccOccupied) {
    return false;
  }
  if (resolution === MonitorStatusLabels.VerificationConfirmedNotStarted) {
    return unit.executionState === MonitorStatusLabels.ExecIdle;
  }
  if (resolution === MonitorStatusLabels.VerificationConfirmedStoppedAwaitingUnload) {
    return (
      unit.executionState === MonitorStatusLabels.ExecIdle ||
      unit.verificationRequired ||
      unit.heartbeatLost
    );
  }
  return false;
}

export function isUnitStateEligibleForAction(
  unit: EquipmentUnitRow,
  action: EquipmentControlActionKind,
  resolution?: VerificationResolution
): boolean {
  switch (action) {
    case "DrainArea":
    case "ResumeArea":
      return true;
    case "EquipmentStart":
      return false;
    case "EquipmentPause":
      return unit.executionState === MonitorStatusLabels.ExecRunning;
    case "EquipmentResume":
      return unit.executionState === MonitorStatusLabels.ExecPaused;
    case "EquipmentGracefulStop":
      return isUnitGracefulStopEligible(unit);
    case "EquipmentAbort":
      return unit.executionState !== MonitorStatusLabels.ExecIdle;
    case "EquipmentResolveVerification":
      return isUnitVerificationEligible(unit, resolution);
  }
}

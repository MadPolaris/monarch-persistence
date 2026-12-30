import * as readline from "node:readline";
import { z } from "zod";
import {
  AuthzModeSchema,
  BandwidthEncodingSchema,
  ConnectionStateSchema,
  DataSourceModeSchema,
  TimelineAxisModeSchema,
  UiEscalationLevelSchema,
  decodeJson,
} from "../protocol/readSideSchemas";
import {
  INITIAL_MONITOR_UI_STATE,
  applyProjectionPatch,
  configureSplitMergeDrawer,
  renderSpatialCustody,
  submitControlAction,
  submitEquipmentControlAction,
  switchMode,
  type MonitorUiState,
  type UiTransitionOutcome,
} from "../state/monitorStateMachine";

/**
 * Single-Source Node CLI Bridge for all 6 locked Scala `MonitorUi*EarsContractSpec.scala` TCKs.
 *
 * Reads newline-delimited JSON witness requests from stdin, validates strictly via Zod,
 * executes the REAL TypeScript `monitorStateMachine.ts`, and emits JSON results on stdout.
 * Zero duplicated Scala state-machine logic!
 */

const IntSchema = z.number().int();

const PartialStateSchema = z.object({
  authzMode: AuthzModeSchema,
  availableUnits: IntSchema,
  bandwidthEncoding: BandwidthEncodingSchema.optional(),
  busyUnits: IntSchema,
  connectionState: ConnectionStateSchema,
  conservationDeltaAmountMinor: IntSchema.optional(),
  conservationDeltaItems: IntSchema.optional(),
  conservationRedAlert: z.boolean().optional(),
  controlChannelEnabled: z.boolean(),
  conwipActiveWipItems: IntSchema,
  dataSourceMode: DataSourceModeSchema,
  escalationAlertLevel: UiEscalationLevelSchema.optional(),
  inFlightItems: IntSchema,
  liveBadgeVisible: z.boolean(),
  pendingBreakpointItems: IntSchema,
  replayBadgeVisible: z.boolean(),
  replaySeq: IntSchema,
  timelineAxisMode: TimelineAxisModeSchema.optional(),
  totalUnits: IntSchema,
  uncertainHeldItems: IntSchema,
}).strict();

const SwitchModeRequestSchema = z.object({
  slice: z.literal("SwitchMode"),
  state: PartialStateSchema,
  modeAction: z.enum(["EnterReplay", "EnterLive", "EnableControl", "ReturnReadOnly"]),
  targetReplaySeq: IntSchema,
  controlTokenValid: z.boolean(),
  controlTokenRoleMatches: z.boolean(),
}).strict();

const ApplyProjectionPatchRequestSchema = z.object({
  slice: z.literal("ApplyProjectionPatch"),
  state: PartialStateSchema,
  patchConnection: ConnectionStateSchema,
  patchSourceMatchesMode: z.boolean(),
  zeroItemBatchPresent: z.boolean(),
  historyTimestampSynthesized: z.boolean(),
  autoReleaseAttempted: z.boolean(),
  patchDeltaItems: IntSchema,
  patchDeltaAmountMinor: IntSchema,
  patchInFlightItems: IntSchema,
  patchUncertainHeldItems: IntSchema,
  patchPendingBreakpointItems: IntSchema,
  patchActiveWipItems: IntSchema,
  patchTotalUnits: IntSchema,
  patchAvailableUnits: IntSchema,
  patchBusyUnits: IntSchema,
  patchEscalationLevel: UiEscalationLevelSchema,
}).strict();

const SubmitControlActionRequestSchema = z.object({
  slice: z.literal("SubmitControlAction"),
  state: PartialStateSchema,
  actionKind: z.enum([
    "ReleaseBreakpoint",
    "StepToNextOutcome",
    "ApplyDisposition",
    "UpsertBreakpointPolicy",
    "InitiateRotation",
    "ClearAnyHold",
    "GlobalBreakpoint",
  ]),
  operatorPresent: z.boolean(),
  reasonPresent: z.boolean(),
  targetEntryExists: z.boolean(),
  identityMatches: z.boolean(),
  storedHoldIsBreakpoint: z.boolean(),
}).strict();

const SubmitEquipmentControlActionRequestSchema = z.object({
  slice: z.literal("SubmitEquipmentControlAction"),
  state: PartialStateSchema,
  equipActionKind: z.enum([
    "DrainArea",
    "ResumeArea",
    "EquipmentStart",
    "EquipmentPause",
    "EquipmentResume",
    "EquipmentGracefulStop",
    "EquipmentAbort",
    "EquipmentResolveVerification",
  ]),
  operatorPresent: z.boolean(),
  reasonPresent: z.boolean(),
  targetEntryExists: z.boolean(),
  identityMatches: z.boolean(),
  capabilitySupported: z.boolean(),
  equipmentStateEligible: z.boolean(),
  verificationResolutionValid: z.boolean(),
}).strict();

const ConfigureSplitMergeDrawerRequestSchema = z.object({
  slice: z.literal("ConfigureSplitMergeDrawer"),
  state: PartialStateSchema,
  targetAxis: TimelineAxisModeSchema,
  targetEncoding: BandwidthEncodingSchema,
  dualEncodingRequested: z.boolean(),
  crossWoMergeEdgeRequested: z.boolean(),
  targetEntryExists: z.boolean(),
  lotIdMatches: z.boolean(),
  branchCount: IntSchema,
}).strict();

const RenderSpatialCustodyRequestSchema = z.object({
  slice: z.literal("RenderSpatialCustody"),
  state: PartialStateSchema,
  patchSourceMatchesMode: z.boolean(),
  spatialViolationActive: z.boolean(),
  spatialEquipmentQueuedItems: IntSchema,
  spatialEquipmentActiveItems: IntSchema,
  spatialCustodyPoolItems: IntSchema,
  spatialInTransitItems: IntSchema,
  poolMaxBatchSlots: IntSchema,
  poolMaxTotalItems: IntSchema,
  poolOccupiedSlots: IntSchema,
  poolReservedSlots: IntSchema,
  poolOccupiedItems: IntSchema,
  poolReservedItems: IntSchema,
  routeInFlightBadgeItems: IntSchema,
  activeInFlightNodeItems: IntSchema,
  busyUnitContextComplete: z.boolean(),
  busyUnitActiveItemCount: IntSchema,
  highlightLotRequested: z.boolean(),
  highlightLotExists: z.boolean(),
}).strict();

const BridgeRequestSchema = z.discriminatedUnion("slice", [
  SwitchModeRequestSchema,
  ApplyProjectionPatchRequestSchema,
  SubmitControlActionRequestSchema,
  SubmitEquipmentControlActionRequestSchema,
  ConfigureSplitMergeDrawerRequestSchema,
  RenderSpatialCustodyRequestSchema,
]);

type PartialState = z.infer<typeof PartialStateSchema>;
type BridgeRequest = z.infer<typeof BridgeRequestSchema>;

function hydrateState(partial: PartialState): MonitorUiState {
  return {
    dataSourceMode: partial.dataSourceMode,
    authzMode: partial.authzMode,
    connectionState: partial.connectionState,
    timelineAxisMode: partial.timelineAxisMode ?? INITIAL_MONITOR_UI_STATE.timelineAxisMode,
    bandwidthEncoding: partial.bandwidthEncoding ?? INITIAL_MONITOR_UI_STATE.bandwidthEncoding,
    escalationAlertLevel:
      partial.escalationAlertLevel ?? INITIAL_MONITOR_UI_STATE.escalationAlertLevel,
    liveBadgeVisible: partial.liveBadgeVisible,
    replayBadgeVisible: partial.replayBadgeVisible,
    controlChannelEnabled: partial.controlChannelEnabled,
    conservationDeltaItems: partial.conservationDeltaItems ?? 0,
    conservationDeltaAmountMinor: partial.conservationDeltaAmountMinor ?? 0,
    conservationRedAlert: partial.conservationRedAlert ?? false,
    conwipActiveWipItems: partial.conwipActiveWipItems,
    pendingBreakpointItems: partial.pendingBreakpointItems,
    inFlightItems: partial.inFlightItems,
    uncertainHeldItems: partial.uncertainHeldItems,
    totalUnits: partial.totalUnits,
    availableUnits: partial.availableUnits,
    busyUnits: partial.busyUnits,
    replaySeq: partial.replaySeq,
  };
}

function executeRequest(req: BridgeRequest): {
  readonly before: MonitorUiState;
  readonly outcome: UiTransitionOutcome;
} {
  const before = hydrateState(req.state);
  switch (req.slice) {
    case "SwitchMode":
      return { before, outcome: switchMode(before, req) };
    case "ApplyProjectionPatch":
      return { before, outcome: applyProjectionPatch(before, req) };
    case "SubmitControlAction":
      return { before, outcome: submitControlAction(before, req) };
    case "SubmitEquipmentControlAction":
      return { before, outcome: submitEquipmentControlAction(before, req) };
    case "ConfigureSplitMergeDrawer":
      return { before, outcome: configureSplitMergeDrawer(before, req) };
    case "RenderSpatialCustody":
      return { before, outcome: renderSpatialCustody(before, req) };
  }
}

function handleLine(line: string): string {
  const decoded = decodeJson(line, BridgeRequestSchema);
  if (!decoded.ok) {
    return JSON.stringify({
      error: decoded.code,
      detail: decoded.detail,
    });
  }
  const { before, outcome } = executeRequest(decoded.value);
  return JSON.stringify({
    before,
    outcome:
      outcome.kind === "Rejected"
        ? { kind: outcome.kind, code: outcome.code }
        : outcome.kind === "Transitioned"
          ? { kind: outcome.kind, target: outcome.target, value: outcome.value }
          : { kind: outcome.kind },
    after: outcome.nextState,
  });
}

const rl = readline.createInterface({
  input: process.stdin,
  crlfDelay: Infinity,
});

rl.on("line", (line: string) => {
  const trimmed = line.trim();
  if (trimmed.length === 0) {
    return;
  }
  process.stdout.write(`${handleLine(trimmed)}\n`);
});

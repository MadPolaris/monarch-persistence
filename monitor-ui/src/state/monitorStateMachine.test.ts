import { describe, expect, it } from "vitest";
import { MonitorRejectCodes } from "../protocol/monitorConstants";
import {
  INITIAL_MONITOR_UI_STATE,
  applyProjectionPatch,
  computeNodeInFlightItems,
  computeTotalRouteInFlightItems,
  configureSplitMergeDrawer,
  isUnitCapableForAction,
  isUnitStateEligibleForAction,
  renderSpatialCustody,
  submitControlAction,
  submitEquipmentControlAction,
  switchMode,
  type ApplyProjectionPatchCommand,
  type ConfigureSplitMergeDrawerCommand,
  type MonitorUiState,
  type RenderSpatialCustodyCommand,
  type SubmitControlActionCommand,
  type SubmitEquipmentControlActionCommand,
} from "./monitorStateMachine";
import { EquipmentUnitRowSchema, LotViewSchema, decodeValue } from "../protocol/readSideSchemas";

function basePatch(
  overrides: Partial<ApplyProjectionPatchCommand> = {}
): ApplyProjectionPatchCommand {
  return {
    patchConnection: "Connected",
    patchSourceMatchesMode: true,
    zeroItemBatchPresent: false,
    historyTimestampSynthesized: false,
    autoReleaseAttempted: false,
    patchDeltaItems: 0,
    patchDeltaAmountMinor: 0,
    patchInFlightItems: 30,
    patchUncertainHeldItems: 5,
    patchPendingBreakpointItems: 10,
    patchActiveWipItems: 45,
    patchTotalUnits: 12,
    patchAvailableUnits: 7,
    patchBusyUnits: 5,
    patchEscalationLevel: "None",
    ...overrides,
  };
}

function liveControlState(): MonitorUiState {
  const res = switchMode(INITIAL_MONITOR_UI_STATE, {
    modeAction: "EnableControl",
    targetReplaySeq: 0,
    controlTokenValid: true,
    controlTokenRoleMatches: true,
  });
  return res.nextState;
}

describe("monitorStateMachine — Golden Exemplar (62 EARS rules)", () => {
  it("enforces LIVE <-> REPLAY mutual exclusion and disables Control channel in Replay", () => {
    const armed = liveControlState();
    expect(armed.authzMode).toBe("Control");
    expect(armed.controlChannelEnabled).toBe(true);
    expect(armed.liveBadgeVisible).toBe(true);
    expect(armed.replayBadgeVisible).toBe(false);

    const replayOutcome = switchMode(armed, {
      modeAction: "EnterReplay",
      targetReplaySeq: 128,
      controlTokenValid: true,
      controlTokenRoleMatches: true,
    });
    expect(replayOutcome.kind).toBe("Transitioned");
    expect(replayOutcome.nextState.dataSourceMode).toBe("Replay");
    expect(replayOutcome.nextState.liveBadgeVisible).toBe(false);
    expect(replayOutcome.nextState.replayBadgeVisible).toBe(true);
    expect(replayOutcome.nextState.controlChannelEnabled).toBe(false);
    expect(replayOutcome.nextState.replaySeq).toBe(128);

    const backLive = switchMode(replayOutcome.nextState, {
      modeAction: "EnterLive",
      targetReplaySeq: 0,
      controlTokenValid: false,
      controlTokenRoleMatches: false,
    });
    expect(backLive.kind).toBe("Transitioned");
    expect(backLive.nextState.dataSourceMode).toBe("Live");
    expect(backLive.nextState.liveBadgeVisible).toBe(true);
    expect(backLive.nextState.replayBadgeVisible).toBe(false);
    expect(backLive.nextState.controlChannelEnabled).toBe(true);
  });

  it("rejects all invalid SwitchMode transitions with exact MonitorRejectCodes", () => {
    const badSeq = switchMode(INITIAL_MONITOR_UI_STATE, {
      modeAction: "EnterReplay",
      targetReplaySeq: -1,
      controlTokenValid: false,
      controlTokenRoleMatches: false,
    });
    expect(badSeq).toEqual({
      kind: "Rejected",
      code: MonitorRejectCodes.UI_INVALID_REPLAY_SEQ,
      nextState: INITIAL_MONITOR_UI_STATE,
    });

    const replayState = switchMode(INITIAL_MONITOR_UI_STATE, {
      modeAction: "EnterReplay",
      targetReplaySeq: 42,
      controlTokenValid: false,
      controlTokenRoleMatches: false,
    }).nextState;

    const ctrlInReplay = switchMode(replayState, {
      modeAction: "EnableControl",
      targetReplaySeq: 0,
      controlTokenValid: true,
      controlTokenRoleMatches: true,
    });
    expect(ctrlInReplay).toEqual({
      kind: "Rejected",
      code: MonitorRejectCodes.UI_CONTROL_FORBIDDEN_IN_REPLAY,
      nextState: replayState,
    });

    const noToken = switchMode(INITIAL_MONITOR_UI_STATE, {
      modeAction: "EnableControl",
      targetReplaySeq: 0,
      controlTokenValid: false,
      controlTokenRoleMatches: true,
    });
    expect(noToken).toEqual({
      kind: "Rejected",
      code: MonitorRejectCodes.UI_CONTROL_AUTHZ_REQUIRED,
      nextState: INITIAL_MONITOR_UI_STATE,
    });

    const wrongRole = switchMode(INITIAL_MONITOR_UI_STATE, {
      modeAction: "EnableControl",
      targetReplaySeq: 0,
      controlTokenValid: true,
      controlTokenRoleMatches: false,
    });
    expect(wrongRole).toEqual({
      kind: "Rejected",
      code: MonitorRejectCodes.UI_CONTROL_TOKEN_ROLE_MISMATCH,
      nextState: INITIAL_MONITOR_UI_STATE,
    });
  });

  it("enforces all 6 Mandatory Fixes and fail-closed ProjectionHalted in ApplyProjectionPatch", () => {
    const okPatch = applyProjectionPatch(INITIAL_MONITOR_UI_STATE, basePatch());
    expect(okPatch.kind).toBe("Transitioned");
    expect(okPatch.nextState.conservationRedAlert).toBe(false);
    expect(okPatch.nextState.conwipActiveWipItems).toBe(45);
    expect(okPatch.nextState.totalUnits).toBe(12);

    const breachPatch = applyProjectionPatch(
      liveControlState(),
      basePatch({ patchDeltaItems: 3, patchDeltaAmountMinor: 0 })
    );
    expect(breachPatch.kind).toBe("Transitioned");
    expect(breachPatch.nextState.conservationRedAlert).toBe(true);
    expect(breachPatch.nextState.conservationDeltaItems).toBe(3);

    const haltedPatch = applyProjectionPatch(
      liveControlState(),
      basePatch({ patchConnection: "ProjectionHalted", patchEscalationLevel: "Escalated60m" })
    );
    expect(haltedPatch.kind).toBe("Transitioned");
    expect(haltedPatch.nextState.connectionState).toBe("ProjectionHalted");
    expect(haltedPatch.nextState.controlChannelEnabled).toBe(false);
    expect(haltedPatch.nextState.conservationRedAlert).toBe(true);
    expect(haltedPatch.nextState.escalationAlertLevel).toBe("Escalated60m");

    const negativeCases: ReadonlyArray<{
      readonly cmd: ApplyProjectionPatchCommand;
      readonly expected: string;
    }> = [
      { cmd: basePatch({ patchSourceMatchesMode: false }), expected: MonitorRejectCodes.UI_PATCH_MODE_MISMATCH },
      { cmd: basePatch({ zeroItemBatchPresent: true }), expected: MonitorRejectCodes.UI_ZERO_ITEM_BATCH_FORBIDDEN },
      { cmd: basePatch({ historyTimestampSynthesized: true }), expected: MonitorRejectCodes.UI_SYNTHETIC_HISTORY_TIMESTAMP_FORBIDDEN },
      { cmd: basePatch({ autoReleaseAttempted: true }), expected: MonitorRejectCodes.UI_ESCALATION_AUTO_RELEASE_FORBIDDEN },
      { cmd: basePatch({ patchInFlightItems: -1 }), expected: MonitorRejectCodes.UI_NEGATIVE_METRIC_FORBIDDEN },
      { cmd: basePatch({ patchActiveWipItems: 44 }), expected: MonitorRejectCodes.UI_CONWIP_FORMULA_MISMATCH },
      { cmd: basePatch({ patchTotalUnits: 13 }), expected: MonitorRejectCodes.UI_DEV_COUNT_DIVERGENT },
    ];

    for (const tc of negativeCases) {
      const res = applyProjectionPatch(INITIAL_MONITOR_UI_STATE, tc.cmd);
      expect(res).toEqual({
        kind: "Rejected",
        code: tc.expected,
        nextState: INITIAL_MONITOR_UI_STATE,
      });
    }
  });

  it("enforces Control action audit, C-08 non-breakpoint reject, and bans ClearAnyHold/GlobalBreakpoint", () => {
    const armed = liveControlState();
    const baseCmd: SubmitControlActionCommand = {
      actionKind: "ReleaseBreakpoint",
      operatorPresent: true,
      reasonPresent: true,
      targetEntryExists: true,
      identityMatches: true,
      storedHoldIsBreakpoint: true,
    };

    expect(submitControlAction(armed, baseCmd)).toEqual({
      kind: "SucceededEmpty",
      nextState: armed,
    });

    const nonBp = submitControlAction(armed, { ...baseCmd, storedHoldIsBreakpoint: false });
    expect(nonBp).toEqual({
      kind: "Rejected",
      code: MonitorRejectCodes.BREAKPOINT_HOLD_NOT_FOUND,
      nextState: armed,
    });

    const clearAny = submitControlAction(armed, { ...baseCmd, actionKind: "ClearAnyHold" });
    expect(clearAny).toEqual({
      kind: "Rejected",
      code: MonitorRejectCodes.UI_ARBITRARY_HOLD_CLEAR_FORBIDDEN,
      nextState: armed,
    });

    const globalBp = submitControlAction(armed, { ...baseCmd, actionKind: "GlobalBreakpoint" });
    expect(globalBp).toEqual({
      kind: "Rejected",
      code: MonitorRejectCodes.UI_GLOBAL_BREAKPOINT_FORBIDDEN,
      nextState: armed,
    });

    const noOp = submitControlAction(armed, { ...baseCmd, operatorPresent: false });
    expect(noOp).toEqual({
      kind: "Rejected",
      code: MonitorRejectCodes.UI_AUDIT_OPERATOR_REQUIRED,
      nextState: armed,
    });

    const inReadOnly = submitControlAction(INITIAL_MONITOR_UI_STATE, baseCmd);
    expect(inReadOnly).toEqual({
      kind: "Rejected",
      code: MonitorRejectCodes.UI_CONTROL_REQUIRES_CONTROL_MODE,
      nextState: INITIAL_MONITOR_UI_STATE,
    });
  });

  it("enforces Split/Merge drawer single-encoding and bans cross-WO merge edge", () => {
    const okCmd: ConfigureSplitMergeDrawerCommand = {
      targetAxis: "WallTime",
      targetEncoding: "AmountMinor",
      dualEncodingRequested: false,
      crossWoMergeEdgeRequested: false,
      targetEntryExists: true,
      lotIdMatches: true,
      branchCount: 4,
    };
    const okRes = configureSplitMergeDrawer(INITIAL_MONITOR_UI_STATE, okCmd);
    expect(okRes.kind).toBe("SucceededEmpty");
    expect(okRes.nextState.timelineAxisMode).toBe("WallTime");
    expect(okRes.nextState.bandwidthEncoding).toBe("AmountMinor");

    expect(
      configureSplitMergeDrawer(INITIAL_MONITOR_UI_STATE, { ...okCmd, dualEncodingRequested: true })
    ).toEqual({
      kind: "Rejected",
      code: MonitorRejectCodes.UI_DUAL_BANDWIDTH_ENCODING_FORBIDDEN,
      nextState: INITIAL_MONITOR_UI_STATE,
    });

    expect(
      configureSplitMergeDrawer(INITIAL_MONITOR_UI_STATE, { ...okCmd, crossWoMergeEdgeRequested: true })
    ).toEqual({
      kind: "Rejected",
      code: MonitorRejectCodes.UI_CROSS_WO_MERGE_EDGE_FORBIDDEN,
      nextState: INITIAL_MONITOR_UI_STATE,
    });

    expect(
      configureSplitMergeDrawer(INITIAL_MONITOR_UI_STATE, { ...okCmd, branchCount: -1 })
    ).toEqual({
      kind: "Rejected",
      code: MonitorRejectCodes.UI_INVALID_BRANCH_COUNT,
      nextState: INITIAL_MONITOR_UI_STATE,
    });
  });

  it("enforces all 18 SubmitEquipmentControlAction rules (forbids manual Start, cap-first Pause/Resume/Stop, state-first Abort, ResolveVerification)", () => {
    const armed = liveControlState();
    const baseEquipCmd: SubmitEquipmentControlActionCommand = {
      equipActionKind: "DrainArea",
      operatorPresent: true,
      reasonPresent: true,
      targetEntryExists: true,
      identityMatches: true,
      capabilitySupported: true,
      equipmentStateEligible: true,
      verificationResolutionValid: true,
    };

    // Accepted paths: DrainArea, ResumeArea, Pause/Resume/GracefulStop, Abort, ResolveVerification
    for (const kind of [
      "DrainArea",
      "ResumeArea",
      "EquipmentPause",
      "EquipmentResume",
      "EquipmentGracefulStop",
      "EquipmentAbort",
      "EquipmentResolveVerification",
    ] as const) {
      expect(submitEquipmentControlAction(armed, { ...baseEquipCmd, equipActionKind: kind })).toEqual({
        kind: "SucceededEmpty",
        nextState: armed,
      });
    }

    // Channel gate & audit guards
    const replayState = switchMode(INITIAL_MONITOR_UI_STATE, {
      modeAction: "EnterReplay",
      targetReplaySeq: 10,
      controlTokenValid: false,
      controlTokenRoleMatches: false,
    }).nextState;
    expect(submitEquipmentControlAction(replayState, baseEquipCmd)).toEqual({
      kind: "Rejected",
      code: MonitorRejectCodes.UI_CONTROL_DISABLED_IN_REPLAY,
      nextState: replayState,
    });
    expect(submitEquipmentControlAction(INITIAL_MONITOR_UI_STATE, baseEquipCmd)).toEqual({
      kind: "Rejected",
      code: MonitorRejectCodes.UI_CONTROL_REQUIRES_CONTROL_MODE,
      nextState: INITIAL_MONITOR_UI_STATE,
    });
    const haltedState: MonitorUiState = {
      ...armed,
      connectionState: "ProjectionHalted",
      controlChannelEnabled: false,
    };
    expect(submitEquipmentControlAction(haltedState, baseEquipCmd)).toEqual({
      kind: "Rejected",
      code: MonitorRejectCodes.UI_CONTROL_BLOCKED_BY_PROJECTION_HALT,
      nextState: haltedState,
    });
    expect(
      submitEquipmentControlAction(armed, { ...baseEquipCmd, operatorPresent: false })
    ).toEqual({
      kind: "Rejected",
      code: MonitorRejectCodes.UI_AUDIT_OPERATOR_REQUIRED,
      nextState: armed,
    });
    expect(
      submitEquipmentControlAction(armed, { ...baseEquipCmd, reasonPresent: false })
    ).toEqual({
      kind: "Rejected",
      code: MonitorRejectCodes.UI_AUDIT_REASON_REQUIRED,
      nextState: armed,
    });

    // Manual EquipmentStart ALWAYS forbidden
    expect(
      submitEquipmentControlAction(armed, { ...baseEquipCmd, equipActionKind: "EquipmentStart" })
    ).toEqual({
      kind: "Rejected",
      code: MonitorRejectCodes.UI_EQUIPMENT_START_FORBIDDEN,
      nextState: armed,
    });

    // Capability-first vs State-first ordering
    expect(
      submitEquipmentControlAction(armed, {
        ...baseEquipCmd,
        equipActionKind: "EquipmentPause",
        capabilitySupported: false,
        equipmentStateEligible: false,
      })
    ).toEqual({
      kind: "Rejected",
      code: MonitorRejectCodes.CAPABILITY_NOT_SUPPORTED,
      nextState: armed,
    });
    expect(
      submitEquipmentControlAction(armed, {
        ...baseEquipCmd,
        equipActionKind: "EquipmentAbort",
        capabilitySupported: false,
        equipmentStateEligible: false,
      })
    ).toEqual({
      kind: "Rejected",
      code: MonitorRejectCodes.INVALID_STATE,
      nextState: armed,
    });
    expect(
      submitEquipmentControlAction(armed, {
        ...baseEquipCmd,
        equipActionKind: "EquipmentAbort",
        capabilitySupported: false,
        equipmentStateEligible: true,
      })
    ).toEqual({
      kind: "Rejected",
      code: MonitorRejectCodes.CAPABILITY_NOT_SUPPORTED,
      nextState: armed,
    });

    // ResolveVerification: no capability check, resolution before state eligibility
    expect(
      submitEquipmentControlAction(armed, {
        ...baseEquipCmd,
        equipActionKind: "EquipmentResolveVerification",
        capabilitySupported: false,
        verificationResolutionValid: false,
        equipmentStateEligible: false,
      })
    ).toEqual({
      kind: "Rejected",
      code: MonitorRejectCodes.HOST_INVALID_VERIFICATION_RESOLUTION,
      nextState: armed,
    });
    expect(
      submitEquipmentControlAction(armed, {
        ...baseEquipCmd,
        equipActionKind: "EquipmentResolveVerification",
        capabilitySupported: false,
        verificationResolutionValid: true,
        equipmentStateEligible: false,
      })
    ).toEqual({
      kind: "Rejected",
      code: MonitorRejectCodes.HOST_NOT_IN_VERIFICATION,
      nextState: armed,
    });

    // Unit eligibility helpers + duplicate capability schema fail-closed
    const unitRes = decodeValue(
      {
        equipmentId: "DEV-X",
        areaId: "AREA-X",
        executionState: "Idle",
        occupancyPhase: "Occupied",
        taskRunEpoch: 2,
        transitionEpoch: 2,
        heartbeatLost: false,
        verificationRequired: true,
        keepAliveAlert: false,
        pendingOutboxCount: 0,
        capabilities: ["Prepare", "Start", "Abort"],
      },
      EquipmentUnitRowSchema
    );
    expect(unitRes.ok).toBe(true);
    if (unitRes.ok) {
      expect(isUnitCapableForAction(unitRes.value, "EquipmentPause")).toBe(false);
      expect(isUnitCapableForAction(unitRes.value, "EquipmentAbort")).toBe(true);
      expect(isUnitStateEligibleForAction(unitRes.value, "EquipmentAbort")).toBe(false);
      expect(
        isUnitStateEligibleForAction(
          unitRes.value,
          "EquipmentResolveVerification",
          "ConfirmedNotStarted"
        )
      ).toBe(true);
      expect(
        isUnitStateEligibleForAction(
          unitRes.value,
          "EquipmentResolveVerification",
          "ConfirmedStoppedAwaitingUnload"
        )
      ).toBe(true);
      expect(isUnitStateEligibleForAction(unitRes.value, "EquipmentResolveVerification")).toBe(false);
      expect(isUnitStateEligibleForAction(unitRes.value, "EquipmentStart")).toBe(false);

      // Non-Idle Occupied units with verificationRequired=true or heartbeatLost=true:
      // ConfirmedNotStarted is ineligible, ConfirmedStoppedAwaitingUnload is eligible (matches EquipmentHost.requireVerificationEligible)
      const stuckStoppingUnit = {
        ...unitRes.value,
        executionState: "Stopping" as const,
        occupancyPhase: "Occupied" as const,
        verificationRequired: true,
        heartbeatLost: false,
      };
      expect(
        isUnitStateEligibleForAction(
          stuckStoppingUnit,
          "EquipmentResolveVerification",
          "ConfirmedNotStarted"
        )
      ).toBe(false);
      expect(
        isUnitStateEligibleForAction(
          stuckStoppingUnit,
          "EquipmentResolveVerification",
          "ConfirmedStoppedAwaitingUnload"
        )
      ).toBe(true);

      const hbLostRunningUnit = {
        ...unitRes.value,
        executionState: "Running" as const,
        occupancyPhase: "Occupied" as const,
        verificationRequired: false,
        heartbeatLost: true,
      };
      expect(
        isUnitStateEligibleForAction(
          hbLostRunningUnit,
          "EquipmentResolveVerification",
          "ConfirmedNotStarted"
        )
      ).toBe(false);
      expect(
        isUnitStateEligibleForAction(
          hbLostRunningUnit,
          "EquipmentResolveVerification",
          "ConfirmedStoppedAwaitingUnload"
        )
      ).toBe(true);

      const healthyRunningUnit = {
        ...unitRes.value,
        executionState: "Running" as const,
        occupancyPhase: "Occupied" as const,
        verificationRequired: false,
        heartbeatLost: false,
      };
      expect(
        isUnitStateEligibleForAction(
          healthyRunningUnit,
          "EquipmentResolveVerification",
          "ConfirmedStoppedAwaitingUnload"
        )
      ).toBe(false);
    }

    const dupUnitRes = decodeValue(
      {
        equipmentId: "DEV-DUP",
        areaId: "AREA-X",
        executionState: "Idle",
        occupancyPhase: "Available",
        taskRunEpoch: 1,
        transitionEpoch: 1,
        heartbeatLost: false,
        verificationRequired: false,
        keepAliveAlert: false,
        pendingOutboxCount: 0,
        capabilities: ["Pause", "Pause"],
      },
      EquipmentUnitRowSchema
    );
    expect(dupUnitRes.ok).toBe(false);
  });

  it("enforces all 23 RenderSpatialCustody rules (single-field perturbation across I-11, pool caps, UX-1, UX-2, highlight)", () => {
    const busyState: MonitorUiState = {
      ...liveControlState(),
      inFlightItems: 30,
      uncertainHeldItems: 5,
      pendingBreakpointItems: 10,
      conwipActiveWipItems: 45,
      totalUnits: 2,
      availableUnits: 1,
      busyUnits: 1,
    };
    const idleState: MonitorUiState = {
      ...busyState,
      availableUnits: 2,
      busyUnits: 0,
    };
    const baseSpatialCmd: RenderSpatialCustodyCommand = {
      patchSourceMatchesMode: true,
      spatialViolationActive: false,
      spatialEquipmentQueuedItems: 10,
      spatialEquipmentActiveItems: 20,
      spatialCustodyPoolItems: 10,
      spatialInTransitItems: 5,
      poolMaxBatchSlots: 4,
      poolMaxTotalItems: 100,
      poolOccupiedSlots: 1,
      poolReservedSlots: 1,
      poolOccupiedItems: 10,
      poolReservedItems: 15,
      routeInFlightBadgeItems: 20,
      activeInFlightNodeItems: 20,
      busyUnitContextComplete: true,
      busyUnitActiveItemCount: 20,
      highlightLotRequested: true,
      highlightLotExists: true,
    };

    expect(renderSpatialCustody(busyState, baseSpatialCmd)).toEqual({
      kind: "SucceededEmpty",
      nextState: busyState,
    });
    expect(
      renderSpatialCustody(idleState, {
        ...baseSpatialCmd,
        busyUnitContextComplete: false,
        busyUnitActiveItemCount: 0,
      })
    ).toEqual({
      kind: "SucceededEmpty",
      nextState: idleState,
    });

    const perturbationCases: ReadonlyArray<{
      readonly state: MonitorUiState;
      readonly override: Partial<RenderSpatialCustodyCommand>;
      readonly expected: string;
    }> = [
      { state: busyState, override: { patchSourceMatchesMode: false }, expected: MonitorRejectCodes.UI_PATCH_MODE_MISMATCH },
      { state: busyState, override: { spatialViolationActive: true }, expected: MonitorRejectCodes.UI_SPATIAL_CONSERVATION_HALT },
      { state: busyState, override: { spatialEquipmentQueuedItems: -1 }, expected: MonitorRejectCodes.UI_SPATIAL_NEGATIVE_METRIC },
      { state: busyState, override: { spatialEquipmentActiveItems: -1 }, expected: MonitorRejectCodes.UI_SPATIAL_NEGATIVE_METRIC },
      { state: busyState, override: { spatialCustodyPoolItems: -1 }, expected: MonitorRejectCodes.UI_SPATIAL_NEGATIVE_METRIC },
      { state: busyState, override: { spatialInTransitItems: -1 }, expected: MonitorRejectCodes.UI_SPATIAL_NEGATIVE_METRIC },
      { state: busyState, override: { poolMaxBatchSlots: 0 }, expected: MonitorRejectCodes.UI_SPATIAL_INVALID_POOL_CAP },
      { state: busyState, override: { poolMaxTotalItems: 0 }, expected: MonitorRejectCodes.UI_SPATIAL_INVALID_POOL_CAP },
      { state: busyState, override: { poolOccupiedSlots: -1 }, expected: MonitorRejectCodes.UI_SPATIAL_NEGATIVE_METRIC },
      { state: busyState, override: { poolReservedSlots: -1 }, expected: MonitorRejectCodes.UI_SPATIAL_NEGATIVE_METRIC },
      { state: busyState, override: { poolOccupiedItems: -1 }, expected: MonitorRejectCodes.UI_SPATIAL_NEGATIVE_METRIC },
      { state: busyState, override: { poolReservedItems: -1 }, expected: MonitorRejectCodes.UI_SPATIAL_NEGATIVE_METRIC },
      { state: busyState, override: { poolOccupiedSlots: 3, poolReservedSlots: 2 }, expected: MonitorRejectCodes.UI_SPATIAL_CAP_EXCEEDED },
      { state: busyState, override: { poolOccupiedItems: 60, poolReservedItems: 41 }, expected: MonitorRejectCodes.UI_SPATIAL_CAP_EXCEEDED },
      { state: busyState, override: { spatialInTransitItems: 6 }, expected: MonitorRejectCodes.UI_SPATIAL_I11_MISMATCH },
      { state: busyState, override: { poolOccupiedItems: 11 }, expected: MonitorRejectCodes.UI_SPATIAL_I11_MISMATCH },
      { state: busyState, override: { routeInFlightBadgeItems: -1 }, expected: MonitorRejectCodes.UI_UX2_INFLIGHT_BADGE_MISMATCH },
      { state: busyState, override: { routeInFlightBadgeItems: 19 }, expected: MonitorRejectCodes.UI_UX2_INFLIGHT_BADGE_MISMATCH },
      { state: busyState, override: { busyUnitContextComplete: false }, expected: MonitorRejectCodes.UI_UX1_UNIT_CONTEXT_MISSING },
      { state: busyState, override: { busyUnitActiveItemCount: 0 }, expected: MonitorRejectCodes.UI_UX1_UNIT_CONTEXT_MISSING },
      { state: idleState, override: { highlightLotExists: false }, expected: MonitorRejectCodes.UI_CUSTODY_HIGHLIGHT_TARGET_MISSING },
      { state: busyState, override: { highlightLotExists: false }, expected: MonitorRejectCodes.UI_CUSTODY_HIGHLIGHT_TARGET_MISSING },
    ];

    for (const tc of perturbationCases) {
      expect(renderSpatialCustody(tc.state, { ...baseSpatialCmd, ...tc.override })).toEqual({
        kind: "Rejected",
        code: tc.expected,
        nextState: tc.state,
      });
    }

    // Exact BigInt I-11 sum above IEEE-754 2^53 precision boundary (Finding #5 / R-34)
    const twoPow53 = 9007199254740992;
    const hugeState: MonitorUiState = {
      ...idleState,
      conwipActiveWipItems: twoPow53,
    };
    const hugeCmd: RenderSpatialCustodyCommand = {
      ...baseSpatialCmd,
      spatialEquipmentQueuedItems: twoPow53,
      spatialEquipmentActiveItems: 0,
      spatialCustodyPoolItems: 0,
      spatialInTransitItems: 1,
      poolOccupiedItems: 0,
      poolReservedItems: 0,
    };
    expect(renderSpatialCustody(hugeState, hugeCmd)).toEqual({
      kind: "Rejected",
      code: MonitorRejectCodes.UI_SPATIAL_I11_MISMATCH,
      nextState: hugeState,
    });
    expect(
      renderSpatialCustody(hugeState, {
        ...hugeCmd,
        spatialInTransitItems: 0,
      })
    ).toEqual({
      kind: "SucceededEmpty",
      nextState: hugeState,
    });
    expect(
      renderSpatialCustody(busyState, {
        ...baseSpatialCmd,
        spatialInTransitItems: 5.5,
      })
    ).toEqual({
      kind: "Rejected",
      code: MonitorRejectCodes.UI_SPATIAL_I11_MISMATCH,
      nextState: busyState,
    });

    // Exact BigInt dual-cap checks above IEEE-754 2^53 precision boundary (2^54 - 1 === 2^54 in Number; Finding #3 / R-34)
    const twoPow54 = 18014398509481984;
    expect(
      renderSpatialCustody(idleState, {
        ...baseSpatialCmd,
        poolMaxBatchSlots: twoPow54,
        poolOccupiedSlots: twoPow54,
        poolReservedSlots: 1,
      })
    ).toEqual({
      kind: "Rejected",
      code: MonitorRejectCodes.UI_SPATIAL_CAP_EXCEEDED,
      nextState: idleState,
    });
    expect(
      renderSpatialCustody(idleState, {
        ...baseSpatialCmd,
        poolMaxTotalItems: twoPow54,
        poolOccupiedItems: 1,
        poolReservedItems: twoPow54,
      })
    ).toEqual({
      kind: "Rejected",
      code: MonitorRejectCodes.UI_SPATIAL_CAP_EXCEEDED,
      nextState: idleState,
    });
    expect(
      renderSpatialCustody(idleState, {
        ...baseSpatialCmd,
        poolOccupiedSlots: 1.5,
      })
    ).toEqual({
      kind: "Rejected",
      code: MonitorRejectCodes.UI_SPATIAL_CAP_EXCEEDED,
      nextState: idleState,
    });
    expect(
      renderSpatialCustody(idleState, {
        ...baseSpatialCmd,
        poolMaxBatchSlots: twoPow54,
        poolOccupiedSlots: twoPow54,
        poolReservedSlots: 0,
      })
    ).toEqual({
      kind: "SucceededEmpty",
      nextState: idleState,
    });
  });

  it("excludes countsTowardConservation=false Fork side branches from UX-2 Route Graph IN-FLIGHT counts (R-18)", () => {
    const lotRes = decodeValue(
      {
        workOrderId: "WO-1",
        originalLotId: "LOT-1",
        lotId: "LOT-1",
        lotPhase: "Active",
        counters: {
          totalItems: 200,
          totalAmountMinor: 20000,
          completedItems: 80,
          failedItems: 0,
          uncertainItems: 0,
          inFlightItems: 120,
          pendingBreakpointItems: 0,
          completedAmountMinor: 8000,
          failedAmountMinor: 0,
          uncertainAmountMinor: 0,
          inFlightAmountMinor: 12000,
          pendingBreakpointAmountMinor: 0,
        },
        awaitingToken: false,
        activeHolds: [],
        activeNodes: ["NODE-A3"],
        activeProcessBatches: [
          {
            processBatchId: "PB-MAIN",
            nodeId: "NODE-A3",
            areaId: "AREA-01",
            itemCount: 120,
            amountMinor: 12000,
            executionTokenId: "TK-1",
            isDecisionPoint: true,
            countsTowardConservation: true,
          },
          {
            processBatchId: "PB-SIDE",
            nodeId: "NODE-A3",
            areaId: "AREA-02",
            itemCount: 40,
            amountMinor: 4000,
            executionTokenId: "TK-2",
            isDecisionPoint: false,
            countsTowardConservation: false,
          },
        ],
        pendingBreakpoints: [],
        historySummary: {},
        updatedAtMillis: 1700001000000,
        lastGlobalSeq: 10,
      },
      LotViewSchema
    );
    expect(lotRes.ok).toBe(true);
    if (lotRes.ok) {
      expect(computeTotalRouteInFlightItems(lotRes.value)).toBe(120);
      expect(Array.from(computeNodeInFlightItems(lotRes.value).entries())).toEqual([
        ["NODE-A3", 120],
      ]);
    }
  });
});

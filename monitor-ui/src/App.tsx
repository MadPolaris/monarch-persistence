import { useEffect, useState, type ReactElement } from "react";
import { AdaptiveViewport, type ViewportScaleMode } from "./components/AdaptiveViewport";
import { ControlPlaneAndViolationsPanel } from "./components/ControlPlaneAndViolationsPanel";
import { CustodyZonesPanel } from "./components/CustodyZonesPanel";
import {
  EquipmentAreasPanel,
  type EquipmentControlDispatchRequest,
} from "./components/EquipmentAreasPanel";
import { HoldAndSplitMergeColumn } from "./components/HoldAndSplitMergeColumn";
import {
  RouteAndInspectorColumn,
  type ControlDispatchRequest,
} from "./components/RouteAndInspectorColumn";
import { TimelineDrawer } from "./components/TimelineDrawer";
import { TopConservationBar } from "./components/TopConservationBar";
import { WorkOrderColumn } from "./components/WorkOrderColumn";
import { loadBuiltInReplayFixture } from "./protocol/demoReplayFixture";
import { MonitorStoreActionTypes } from "./protocol/monitorConstants";
import type { MonarchReplayFixture } from "./protocol/readSideApiSchemas";
import {
  VerificationResolutionSchema,
  type BandwidthEncoding,
  type TimelineAxisMode,
} from "./protocol/readSideSchemas";
import {
  isUnitCapableForAction,
  isUnitStateEligibleForAction,
  type SubmitEquipmentControlActionCommand,
} from "./state/monitorStateMachine";
import { buildSpatialCustodyHighlightCommand } from "./streams/spatialAuditBuilder";
import {
  useMonitorSession,
  useMonitorStoreState,
  type MonitorRxStore,
  type MonitorStoreState,
} from "./streams/monitorStore";
import type {
  ControlHttpDispatchPayload,
  ControlPlaneConfig,
} from "./streams/controlPlaneClient";
import type { LiveStreamConfig } from "./streams/monitorTransport";

export interface AppProps {
  readonly store?: MonitorRxStore;
  readonly liveConfig?: LiveStreamConfig;
  readonly controlConfig?: ControlPlaneConfig;
  readonly initialReplayFixture?: MonarchReplayFixture;
  readonly initialControlTokenValid?: boolean;
  readonly initialControlTokenRoleMatches?: boolean;
}

function computeReferenceNowMillis(state: MonitorStoreState): number {
  const candidates: number[] = [
    state.controlPlane?.updatedAtMillis ?? 0,
    ...state.workOrders.map((w) => w.conwip.updatedAtMillis),
    ...state.lots.map((l) => l.updatedAtMillis),
    ...state.areas.map((a) => a.updatedAtMillis),
    ...state.custodyPools.map((p) => p.updatedAtMillis),
    ...state.deliveryTransfers.map((t) => t.updatedAtMillis),
    ...state.custodyReBatches.map((r) => r.updatedAtMillis),
  ];
  return Math.max(0, ...candidates);
}

function resolveWorkOrderId(
  req: ControlDispatchRequest,
  storeState: MonitorStoreState,
  effectiveLotWoId: string | undefined
): string {
  if (req.workOrderId !== undefined) {
    return req.workOrderId;
  }
  const matchedLot = storeState.lots.find(
    (l) => l.lotId === req.lotId || l.originalLotId === req.lotId
  );
  if (req.actionKind === "UpsertBreakpointPolicy") {
    return matchedLot?.workOrderId ?? "";
  }
  return (
    matchedLot?.workOrderId ??
    effectiveLotWoId ??
    storeState.workOrders[0]?.identity.workOrderId ??
    ""
  );
}

function buildControlHttpPayload(
  req: ControlDispatchRequest,
  storeState: MonitorStoreState,
  effectiveLotId: string | undefined,
  effectiveLotWoId: string | undefined
): ControlHttpDispatchPayload {
  return {
    actionKind: req.actionKind,
    operatorId: req.operatorId,
    reason: req.reason,
    workOrderId: resolveWorkOrderId(req, storeState, effectiveLotWoId),
    lotId: req.lotId ?? effectiveLotId ?? "",
    holdId: req.holdId ?? "",
    targetNodeId: req.targetNodeId ?? "",
    expectedAreas: storeState.areas.map((a) => a.areaId),
  };
}

function isAreaMaintenanceKind(
  kind: EquipmentControlDispatchRequest["equipActionKind"]
): boolean {
  return kind === "DrainArea" || kind === "ResumeArea";
}

function resolveEquipmentTarget(
  req: EquipmentControlDispatchRequest,
  storeState: MonitorStoreState
): {
  readonly isAreaAction: boolean;
  readonly targetExists: boolean;
  readonly identityMatches: boolean;
  readonly unit: MonitorStoreState["areas"][number]["units"][number] | undefined;
} {
  const isAreaAction = isAreaMaintenanceKind(req.equipActionKind);
  const area = storeState.areas.find((a) => a.areaId === req.areaId);
  if (isAreaAction) {
    const exists = area !== undefined;
    return {
      isAreaAction: true,
      targetExists: exists,
      identityMatches: exists && area.areaId === req.areaId,
      unit: undefined,
    };
  }
  const unit =
    area === undefined || req.equipmentId === undefined
      ? undefined
      : area.units.find((u) => u.equipmentId === req.equipmentId);
  return {
    isAreaAction: false,
    targetExists: unit !== undefined,
    identityMatches:
      unit !== undefined &&
      unit.areaId === req.areaId &&
      unit.equipmentId === req.equipmentId,
    unit,
  };
}

function evaluateEquipmentControlCommand(
  req: EquipmentControlDispatchRequest,
  storeState: MonitorStoreState
): SubmitEquipmentControlActionCommand {
  const target = resolveEquipmentTarget(req, storeState);
  const trimmedOperator = req.operatorId.trim();
  const trimmedReason = req.reason.trim();
  const resolutionValid =
    req.equipActionKind !== "EquipmentResolveVerification" ||
    VerificationResolutionSchema.safeParse(req.resolution).success;
  return {
    equipActionKind: req.equipActionKind,
    operatorPresent: trimmedOperator.length > 0,
    reasonPresent: trimmedReason.length > 0,
    targetEntryExists: target.targetExists,
    identityMatches: target.identityMatches,
    capabilitySupported:
      target.unit === undefined
        ? target.isAreaAction
        : isUnitCapableForAction(target.unit, req.equipActionKind),
    equipmentStateEligible:
      target.unit === undefined
        ? target.isAreaAction
        : isUnitStateEligibleForAction(target.unit, req.equipActionKind, req.resolution),
    verificationResolutionValid: resolutionValid,
  };
}

function StatusBanners({
  storeState,
}: {
  readonly storeState: MonitorStoreState;
}): ReactElement | null {
  const showDetail =
    storeState.lastRejectDetail !== undefined &&
    storeState.lastRejectDetail !== storeState.lastRejectCode;
  return (
    <>
      {storeState.lastRejectCode !== undefined ? (
        <div
          data-testid="reject-banner"
          className="px-5 py-1.5 bg-err-bg border-b border-err-bd text-err text-xs font-semibold shrink-0"
        >
          REJECTED: {storeState.lastRejectCode}
          {showDetail ? ` — ${storeState.lastRejectDetail}` : ""}
        </div>
      ) : null}
      {storeState.lastControlNotice !== undefined ? (
        <div
          data-testid="control-notice-banner"
          className="px-5 py-1.5 bg-ok-bg border-b border-ok-bd text-ok text-xs font-semibold shrink-0"
        >
          CONTROL ACCEPTED: {storeState.lastControlNotice}
        </div>
      ) : null}
    </>
  );
}

/**
 * Full Monarch v0.4 4K Monitoring & Control Unified Wallboard (Segments A+B):
 *   - Top Conservation Bar (live `d`, mutually exclusive LIVE/REPLAY, Projection Honesty, Control switch)
 *   - 4 Synchronized Columns: WorkOrders & Exception-First Lots (L0) | Route & Paused-Lot Inspector |
 *     Pending-Release Queue & Multi-Hold & L1 Split/Merge Drawer | Dynamic Equipment Areas & Control-Plane & Violations
 *   - Bottom 3-Lane (`PHYSICAL` / `JUDGMENT` / `CONTROL`) Event Timeline Drawer
 */
export function App({
  store,
  liveConfig,
  controlConfig,
  initialReplayFixture,
  initialControlTokenValid = false,
  initialControlTokenRoleMatches = false,
}: AppProps): ReactElement {
  const activeStore = useMonitorSession(store, liveConfig);
  const storeState: MonitorStoreState = useMonitorStoreState(activeStore);
  const [scaleMode, setScaleMode] = useState<ViewportScaleMode>("fit");
  const [selectedWorkOrderId, setSelectedWorkOrderId] = useState<string | undefined>(undefined);
  const [selectedLotId, setSelectedLotId] = useState<string | undefined>(undefined);
  const [highlightedLotId, setHighlightedLotId] = useState<string | undefined>(undefined);
  const [selectedAreaId, setSelectedAreaId] = useState<string | undefined>(undefined);

  useEffect(() => {
    if (initialReplayFixture !== undefined) {
      activeStore.dispatch({
        type: MonitorStoreActionTypes.ReplayFixtureLoaded,
        fixture: initialReplayFixture,
      });
    }
  }, [activeStore, initialReplayFixture]);

  const effectiveLot =
    storeState.lots.find((l) => l.originalLotId === selectedLotId) ?? storeState.lots[0];
  const effectiveLotId = effectiveLot?.originalLotId;
  const lotBranches =
    effectiveLotId === undefined
      ? []
      : storeState.branches.filter((b) => b.originalLotId === effectiveLotId);
  const lotEdges =
    effectiveLotId === undefined
      ? []
      : storeState.splitMergeEdges.filter((e) => e.originalLotId === effectiveLotId);
  const referenceNowMillis = computeReferenceNowMillis(storeState);

  const handleModeSwitch = (
    action: "EnterLive" | "EnterReplay" | "EnableControl" | "ReturnReadOnly"
  ): void => {
    activeStore.dispatch({
      type: MonitorStoreActionTypes.SwitchMode,
      cmd: {
        modeAction: action,
        targetReplaySeq: storeState.lastEventSeq,
        controlTokenValid: initialControlTokenValid,
        controlTokenRoleMatches: initialControlTokenRoleMatches,
      },
    });
  };

  const handleLoadReplayFixture = (): void => {
    const fixture = initialReplayFixture ?? loadBuiltInReplayFixture();
    if (fixture !== undefined) {
      activeStore.dispatch({
        type: MonitorStoreActionTypes.ReplayFixtureLoaded,
        fixture,
      });
    }
  };

  const handleSubmitControl = (req: ControlDispatchRequest): void => {
    const trimmedOperator = req.operatorId.trim();
    const trimmedReason = req.reason.trim();
    const resolvedWoId = resolveWorkOrderId(req, storeState, effectiveLot?.workOrderId);
    const policyWoValid =
      req.actionKind !== "UpsertBreakpointPolicy" || resolvedWoId.length > 0;
    const targetNonEmpty =
      policyWoValid &&
      req.targetId.length > 0 &&
      !req.targetId.startsWith(":") &&
      !req.targetId.endsWith(":");
    activeStore.dispatch({
      type: MonitorStoreActionTypes.SubmitControl,
      cmd: {
        actionKind: req.actionKind,
        operatorPresent: trimmedOperator.length > 0,
        reasonPresent: trimmedReason.length > 0,
        targetEntryExists: targetNonEmpty,
        identityMatches: targetNonEmpty,
        storedHoldIsBreakpoint: req.storedHoldIsBreakpoint,
      },
    });
    if (activeStore.getSnapshot().lastRejectCode !== undefined) {
      return;
    }
    if (controlConfig !== undefined) {
      activeStore.submitControlHttp(
        controlConfig,
        buildControlHttpPayload(
          { ...req, operatorId: trimmedOperator, reason: trimmedReason },
          storeState,
          effectiveLot?.lotId,
          effectiveLot?.workOrderId
        )
      );
    } else {
      activeStore.dispatch({
        type: MonitorStoreActionTypes.ControlActionResult,
        ok: true,
        summary: `${req.actionKind} validated locally (no control endpoint configured)`,
      });
    }
  };

  const handleSubmitEquipmentControl = (req: EquipmentControlDispatchRequest): void => {
    const trimmedOperator = req.operatorId.trim();
    const trimmedReason = req.reason.trim();
    const cmd = evaluateEquipmentControlCommand(req, storeState);
    activeStore.dispatch({
      type: MonitorStoreActionTypes.SubmitEquipmentControl,
      cmd,
    });
    if (activeStore.getSnapshot().lastRejectCode !== undefined) {
      return;
    }
    if (controlConfig !== undefined) {
      activeStore.submitEquipmentControlHttp(controlConfig, {
        equipActionKind: req.equipActionKind,
        operatorId: trimmedOperator,
        reason: trimmedReason,
        areaId: req.areaId,
        ...(req.equipmentId === undefined ? {} : { equipmentId: req.equipmentId }),
        ...(req.resolution === undefined ? {} : { resolution: req.resolution }),
      });
    } else {
      activeStore.dispatch({
        type: MonitorStoreActionTypes.ControlActionResult,
        ok: true,
        summary: `${req.equipActionKind} validated locally (no control endpoint configured)`,
      });
    }
  };

  const handleConfigureDrawer = (
    axis: TimelineAxisMode,
    encoding: BandwidthEncoding
  ): void => {
    activeStore.dispatch({
      type: MonitorStoreActionTypes.ConfigureSplitMerge,
      cmd: {
        targetAxis: axis,
        targetEncoding: encoding,
        dualEncodingRequested: false,
        crossWoMergeEdgeRequested: false,
        targetEntryExists: effectiveLot !== undefined,
        lotIdMatches: effectiveLot !== undefined,
        branchCount: lotBranches.length,
      },
    });
  };

  const highlightedLotAliasIds = new Set(
    highlightedLotId === undefined
      ? []
      : storeState.lots
          .filter((l) => l.originalLotId === highlightedLotId || l.lotId === highlightedLotId)
          .flatMap((l) => [l.originalLotId, l.lotId])
  );

  const handleHighlightCustodyLot = (targetLotId: string): void => {
    const matched = storeState.lots.find(
      (l) => l.originalLotId === targetLotId || l.lotId === targetLotId
    );
    activeStore.dispatch({
      type: MonitorStoreActionTypes.RenderSpatialCustody,
      cmd: buildSpatialCustodyHighlightCommand(
        storeState,
        matched ?? effectiveLot,
        matched !== undefined
      ),
    });
    if (matched !== undefined && activeStore.getSnapshot().lastRejectCode === undefined) {
      if (selectedWorkOrderId !== undefined && selectedWorkOrderId !== matched.workOrderId) {
        setSelectedWorkOrderId(undefined);
      }
      setSelectedLotId(matched.originalLotId);
      setHighlightedLotId(matched.originalLotId);
    }
  };

  return (
    <AdaptiveViewport scaleMode={scaleMode}>
      <TopConservationBar
        storeState={storeState}
        scaleMode={scaleMode}
        liveAvailable={liveConfig !== undefined || store !== undefined}
        onToggleScaleMode={() => {
          setScaleMode((prev) => (prev === "fit" ? "native4k" : "fit"));
        }}
        onLoadReplayFixture={handleLoadReplayFixture}
        onRequestModeSwitch={handleModeSwitch}
      />

      <StatusBanners storeState={storeState} />

      {/* 4-Column 4K Wallboard Workspace */}
      <main className="flex-1 min-h-0 p-3 grid grid-cols-12 gap-3 overflow-hidden">
        <div className="col-span-2 flex flex-col min-h-0">
          <WorkOrderColumn
            workOrders={storeState.workOrders}
            lots={storeState.lots}
            branches={storeState.branches}
            selectedWorkOrderId={selectedWorkOrderId}
            selectedLotId={effectiveLotId}
            highlightedLotId={highlightedLotId}
            onSelectWorkOrder={setSelectedWorkOrderId}
            onSelectLot={(lotId) => {
              setSelectedLotId(lotId);
              setHighlightedLotId(undefined);
            }}
          />
        </div>

        <div className="col-span-3 flex flex-col min-h-0">
          <RouteAndInspectorColumn
            ui={storeState.ui}
            selectedLot={effectiveLot}
            lotEdges={lotEdges}
            referenceNowMillis={referenceNowMillis}
            onSubmitControl={handleSubmitControl}
          />
        </div>

        <div className="col-span-3 flex flex-col min-h-0">
          <HoldAndSplitMergeColumn
            ui={storeState.ui}
            lots={storeState.lots}
            areas={storeState.areas}
            selectedLot={effectiveLot}
            lotBranches={lotBranches}
            lotEdges={lotEdges}
            referenceNowMillis={referenceNowMillis}
            onSelectLot={setSelectedLotId}
            onConfigureDrawer={handleConfigureDrawer}
          />
        </div>

        <div className="col-span-4 flex flex-col gap-2 min-h-0 overflow-y-auto pr-0.5">
          <EquipmentAreasPanel
            ui={storeState.ui}
            areas={storeState.areas}
            selectedAreaId={selectedAreaId}
            referenceNowMillis={referenceNowMillis}
            onSelectArea={setSelectedAreaId}
            onSubmitEquipmentControl={handleSubmitEquipmentControl}
            onHighlightLot={handleHighlightCustodyLot}
          />
          <CustodyZonesPanel
            custodyPools={storeState.custodyPools}
            deliveryTransfers={storeState.deliveryTransfers}
            custodyReBatches={storeState.custodyReBatches}
            spatialSummary={storeState.spatialSummary}
            referenceNowMillis={referenceNowMillis}
            highlightedLotId={highlightedLotId}
            highlightedLotAliasIds={highlightedLotAliasIds}
            onHighlightLot={handleHighlightCustodyLot}
          />
          <ControlPlaneAndViolationsPanel
            ui={storeState.ui}
            controlPlane={storeState.controlPlane}
            violations={storeState.violations}
            onSubmitControl={handleSubmitControl}
          />
        </div>
      </main>

      <TimelineDrawer entries={storeState.timeline} />
    </AdaptiveViewport>
  );
}

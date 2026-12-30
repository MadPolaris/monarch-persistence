import type { ReactElement } from "react";
import { Activity, Boxes, ShieldAlert, ShieldCheck, Sliders } from "lucide-react";
import { MonitorStatusLabels } from "../protocol/monitorConstants";
import { formatNumber } from "../protocol/monitorFormatters";
import type { MonitorStoreState } from "../streams/monitorStore";
import type { ViewportScaleMode } from "./AdaptiveViewport";

export interface TopConservationBarProps {
  readonly storeState: MonitorStoreState;
  readonly scaleMode: ViewportScaleMode;
  readonly liveAvailable?: boolean;
  readonly onToggleScaleMode: () => void;
  readonly onLoadReplayFixture?: () => void;
  readonly onRequestModeSwitch: (
    action: "EnterLive" | "EnterReplay" | "EnableControl" | "ReturnReadOnly"
  ) => void;
}

interface AggregateTotals {
  readonly totalRegistered: number;
  readonly scanned: number;
  readonly done: number;
  readonly fail: number;
  readonly uncertain: number;
  readonly inFlight: number;
  readonly pendingBp: number;
}

function summarizeWorkOrderTotals(state: MonitorStoreState): AggregateTotals {
  return state.workOrders.reduce<AggregateTotals>(
    (acc, wo) => ({
      totalRegistered: acc.totalRegistered + wo.items.totalRegisteredItems,
      scanned: acc.scanned + wo.items.scannedItems,
      done: acc.done + wo.items.completedItems,
      fail: acc.fail + wo.items.failedItems,
      uncertain: acc.uncertain + wo.items.uncertainHeldItems,
      inFlight: acc.inFlight + wo.items.inFlightItems,
      pendingBp: acc.pendingBp + wo.items.pendingBreakpointItems,
    }),
    {
      totalRegistered: 0,
      scanned: 0,
      done: 0,
      fail: 0,
      uncertain: 0,
      inFlight: 0,
      pendingBp: 0,
    }
  );
}

function connectionBadgeClass(conn: MonitorStoreState["ui"]["connectionState"]): string {
  switch (conn) {
    case MonitorStatusLabels.ConnConnected:
      return "border-ok-bd bg-ok-bg text-ok";
    case MonitorStatusLabels.ConnDegradedLag:
    case MonitorStatusLabels.ConnSnapshotRequired:
      return "border-warn-bd bg-warn-bg text-warn";
    case MonitorStatusLabels.ConnDisconnected:
      return "border-err-bd bg-err-bg text-err";
    case MonitorStatusLabels.ConnProjectionHalted:
      return "border-err-bd bg-err-bg text-err font-semibold";
  }
}

function controlButtonClass(isArmed: boolean, isBlocked: boolean): string {
  if (isArmed) {
    return "border-control-amber bg-control-amber text-canvas";
  }
  if (isBlocked) {
    return "border-line-1 bg-surface-2 text-text-muted opacity-50 cursor-not-allowed";
  }
  return "border-info-bd bg-info-bg text-info hover:brightness-110";
}

function LeftStatusCluster({
  storeState,
  invariantPass,
}: {
  readonly storeState: MonitorStoreState;
  readonly invariantPass: boolean;
}): ReactElement {
  const { ui, health } = storeState;
  const lagMs = health === undefined ? 0 : health.lagMillis;

  return (
    <div className="flex items-center gap-4">
      <div className="flex items-center gap-2 text-lg font-bold tracking-wider text-text-primary">
        <Activity className="w-5 h-5 text-info" />
        <span>MONARCH</span>
      </div>

      {ui.liveBadgeVisible ? (
        <span
          data-testid="badge-live"
          className="px-2.5 py-1 rounded border border-ok-bd bg-ok-bg text-ok text-xs font-semibold tracking-wider"
        >
          ● LIVE
        </span>
      ) : (
        <span
          data-testid="badge-replay"
          className="px-2.5 py-1 rounded border border-bp-bd bg-bp-bg text-bp text-xs font-semibold tracking-wider"
        >
          ◈ REPLAY @{ui.replaySeq}
        </span>
      )}

      <span
        data-testid="badge-connection"
        className={`px-2.5 py-1 rounded border text-xs tracking-wide ${connectionBadgeClass(
          ui.connectionState
        )}`}
      >
        {ui.connectionState}
      </span>

      <span className="text-xs text-text-secondary">
        SEQ <strong className="text-text-primary">{storeState.lastEventSeq}</strong>
      </span>
      <span className="text-xs text-text-secondary">
        LAG <strong className="text-text-primary">{lagMs}ms</strong>
      </span>

      <span
        data-testid="badge-invariant"
        className={`px-2.5 py-1 rounded border text-xs font-semibold flex items-center gap-1.5 ${
          invariantPass
            ? "border-ok-bd bg-ok-bg text-ok"
            : "border-err-bd bg-err-bg text-err"
        }`}
      >
        {invariantPass ? (
          <ShieldCheck className="w-3.5 h-3.5" />
        ) : (
          <ShieldAlert className="w-3.5 h-3.5" />
        )}
        INVARIANT: {invariantPass ? MonitorStatusLabels.InvariantPass : MonitorStatusLabels.InvariantFailHalted}
      </span>
    </div>
  );
}

function controlButtonLabel(
  isControlArmed: boolean,
  isControlAuthz: boolean
): string {
  if (isControlArmed) {
    return "CONTROL ARMED";
  }
  if (isControlAuthz) {
    return "CONTROL (LOCKED)";
  }
  return "READ-ONLY";
}

function RightControlCluster({
  storeState,
  scaleMode,
  liveAvailable,
  isControlArmed,
  controlBlocked,
  onToggleScaleMode,
  onLoadReplayFixture,
  onRequestModeSwitch,
}: {
  readonly storeState: MonitorStoreState;
  readonly scaleMode: ViewportScaleMode;
  readonly liveAvailable: boolean;
  readonly isControlArmed: boolean;
  readonly controlBlocked: boolean;
  readonly onToggleScaleMode: () => void;
  readonly onLoadReplayFixture?: (() => void) | undefined;
  readonly onRequestModeSwitch: TopConservationBarProps["onRequestModeSwitch"];
}): ReactElement {
  const isLive = storeState.ui.dataSourceMode === MonitorStatusLabels.ModeLive;
  const isControlAuthz = storeState.ui.authzMode === MonitorStatusLabels.AuthzControl;
  const switchDisabled = !isLive && !liveAvailable;

  return (
    <div className="flex items-center gap-2">
      {onLoadReplayFixture !== undefined ? (
        <button
          type="button"
          data-testid="btn-load-replay-fixture"
          onClick={onLoadReplayFixture}
          className="px-2.5 py-1.5 rounded border border-bp-bd bg-bp-bg text-bp hover:brightness-110 text-xs"
        >
          LOAD REPLAY
        </button>
      ) : null}

      <button
        type="button"
        data-testid="btn-scale-mode"
        onClick={onToggleScaleMode}
        className="px-2.5 py-1.5 rounded border border-line-2 bg-surface-2 text-text-secondary hover:text-text-primary text-xs"
      >
        {scaleMode === "fit" ? "VIEW: FIT" : "VIEW: 4K 1:1"}
      </button>

      <button
        type="button"
        data-testid="btn-toggle-source"
        disabled={switchDisabled}
        onClick={() => {
          onRequestModeSwitch(isLive ? "EnterReplay" : "EnterLive");
        }}
        className="px-2.5 py-1.5 rounded border border-line-2 bg-surface-2 text-text-secondary hover:text-text-primary text-xs disabled:opacity-40"
      >
        {isLive ? "SWITCH TO REPLAY" : "RETURN TO LIVE"}
      </button>

      <button
        type="button"
        data-testid="btn-toggle-control"
        disabled={controlBlocked && !isControlAuthz}
        onClick={() => {
          onRequestModeSwitch(isControlAuthz ? "ReturnReadOnly" : "EnableControl");
        }}
        className={`px-3 py-1.5 rounded border text-xs font-semibold flex items-center gap-1.5 ${controlButtonClass(
          isControlArmed,
          controlBlocked && !isControlAuthz
        )}`}
      >
        <Sliders className="w-3.5 h-3.5" />
        {controlButtonLabel(isControlArmed, isControlAuthz)}
      </button>
    </div>
  );
}

function AnomalyPills({
  storeState,
}: {
  readonly storeState: MonitorStoreState;
}): ReactElement {
  const bpCount = storeState.lots.reduce((a, l) => a + l.pendingBreakpoints.length, 0);
  const awaitTkn = storeState.lots.filter((l) => l.awaitingToken).length;
  const hbLost = storeState.areas.reduce(
    (a, area) => a + area.units.filter((u) => u.heartbeatLost).length,
    0
  );
  const verifReq = storeState.areas.reduce(
    (a, area) => a + area.units.filter((u) => u.verificationRequired).length,
    0
  );
  return (
    <div data-testid="top-anomaly-pills" className="flex items-center gap-1.5 text-[11px]">
      {bpCount > 0 ? (
        <span className="px-2 py-0.5 rounded bg-bp-bg border border-bp-bd text-bp font-semibold">
          BP {bpCount}
        </span>
      ) : null}
      {awaitTkn > 0 ? (
        <span className="px-2 py-0.5 rounded bg-info-bg border border-info-bd text-info font-semibold">
          AWAIT_TKN {awaitTkn}
        </span>
      ) : null}
      {hbLost > 0 ? (
        <span className="px-2 py-0.5 rounded bg-err-bg border border-err-bd text-err font-semibold">
          HB_LOST {hbLost}
        </span>
      ) : null}
      {verifReq > 0 ? (
        <span className="px-2 py-0.5 rounded bg-warn-bg border border-warn-bd text-warn font-semibold">
          VERIF_REQ {verifReq}
        </span>
      ) : null}
    </div>
  );
}

function SpatialConservationStrip({
  storeState,
}: {
  readonly storeState: MonitorStoreState;
}): ReactElement {
  const { spatialSummary, violations } = storeState;
  const hasI11Violation =
    spatialSummary.i11Status !== MonitorStatusLabels.InvariantPass ||
    violations.some((v) => v.invariantCode === MonitorStatusLabels.InvariantI11);
  const spatialPass = !hasI11Violation;

  return (
    <div
      data-testid="spatial-conservation-strip"
      className="flex items-center gap-2 text-xs px-2.5 py-1.5 rounded border border-line-2 bg-surface-2"
    >
      <span
        data-testid="badge-spatial-i11"
        className={`px-2 py-0.5 rounded border text-[11px] font-semibold flex items-center gap-1 ${
          spatialPass
            ? "border-ok-bd bg-ok-bg text-ok"
            : "border-err-bd bg-err-bg text-err"
        }`}
      >
        <Boxes className="w-3 h-3" />
        SPATIAL I-11:{" "}
        {spatialPass ? MonitorStatusLabels.InvariantPass : MonitorStatusLabels.InvariantFailHalted}
      </span>
      <span data-testid="spatial-staged-total" className="text-[11px] text-text-secondary">
        STAGED <strong className="text-ok">{formatNumber(spatialSummary.custodyPoolItems)}</strong>
      </span>
      <span data-testid="spatial-intransit-total" className="text-[11px] text-text-secondary">
        IN-TRANSIT{" "}
        <strong className="text-info">{formatNumber(spatialSummary.inTransitItems)}</strong>
      </span>
    </div>
  );
}

function isInvariantHealthy(storeState: MonitorStoreState): boolean {
  const { ui, health, spatialSummary, violations } = storeState;
  const healthInvariantPass =
    health === undefined || health.invariantStatus === MonitorStatusLabels.InvariantPass;
  return (
    healthInvariantPass &&
    !ui.conservationRedAlert &&
    spatialSummary.i11Status === MonitorStatusLabels.InvariantPass &&
    violations.length === 0 &&
    ui.connectionState !== MonitorStatusLabels.ConnProjectionHalted
  );
}

/**
 * Top Conservation & Mode Control Bar matching `monarch-monitor-4k-12areas-2026-12-23.html`
 * (Must-Fix 1 live `d`, Must-Fix 2 LIVE|REPLAY mutex, Missing-2 projection honesty, Missing-5 Control switch).
 */
export function TopConservationBar({
  storeState,
  scaleMode,
  liveAvailable = true,
  onToggleScaleMode,
  onLoadReplayFixture,
  onRequestModeSwitch,
}: TopConservationBarProps): ReactElement {
  const { ui } = storeState;
  const totals = summarizeWorkOrderTotals(storeState);
  const isControlArmed =
    ui.authzMode === MonitorStatusLabels.AuthzControl && ui.controlChannelEnabled;
  const invariantPass = isInvariantHealthy(storeState);
  const controlBlocked =
    ui.dataSourceMode === MonitorStatusLabels.ModeReplay ||
    ui.connectionState === MonitorStatusLabels.ConnProjectionHalted;

  return (
    <header
      data-testid="top-conservation-bar"
      data-authz-mode={ui.authzMode}
      data-source-mode={ui.dataSourceMode}
      className={`h-[80px] shrink-0 px-5 border-b flex items-center justify-between gap-3 ${
        isControlArmed
          ? "bg-control-amber-bg border-control-amber"
          : "bg-surface-1 border-line-1"
      }`}
    >
      <LeftStatusCluster storeState={storeState} invariantPass={invariantPass} />

      <div className="flex items-center gap-2.5">
        <div
          data-testid="conservation-ledger"
          className="flex items-center gap-3 text-xs px-3.5 py-1.5 rounded border border-line-2 bg-surface-2"
        >
          <span>T <strong className="text-text-primary">{totals.totalRegistered}</strong></span>
          <span>S <strong className="text-text-primary">{totals.scanned}</strong></span>
          <span>DONE <strong className="text-ok">{totals.done}</strong></span>
          <span>FAIL <strong className="text-err">{totals.fail}</strong></span>
          <span>UNC <strong className="text-warn">{totals.uncertain}</strong></span>
          <span>FLY <strong className="text-info">{totals.inFlight}</strong></span>
          <span>BP <strong className="text-bp">{totals.pendingBp}</strong></span>
          <span
            data-testid="conservation-delta"
            className={`px-2 py-0.5 rounded font-semibold ${
              ui.conservationRedAlert
                ? "bg-err-bg border border-err-bd text-err"
                : "bg-ok-bg border border-ok-bd text-ok"
            }`}
          >
            d={ui.conservationDeltaItems} / amt={ui.conservationDeltaAmountMinor}
          </span>
        </div>
        <SpatialConservationStrip storeState={storeState} />
        <AnomalyPills storeState={storeState} />
      </div>

      <RightControlCluster
        storeState={storeState}
        scaleMode={scaleMode}
        liveAvailable={liveAvailable}
        isControlArmed={isControlArmed}
        controlBlocked={controlBlocked}
        onToggleScaleMode={onToggleScaleMode}
        onLoadReplayFixture={onLoadReplayFixture}
        onRequestModeSwitch={onRequestModeSwitch}
      />
    </header>
  );
}

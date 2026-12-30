import { useState, type ReactElement } from "react";
import { AlertTriangle, Lock, Play, SkipForward, SlidersHorizontal } from "lucide-react";
import { formatDurationMs, formatNumber, formatUtcTime } from "../protocol/monitorFormatters";
import type { LotView, PendingBreakpointRow, SplitMergeEdge } from "../protocol/readSideSchemas";
import {
  computeNodeInFlightItems,
  computeTotalRouteInFlightItems,
  type ControlActionKind,
  type MonitorUiState,
} from "../state/monitorStateMachine";

export interface ControlDispatchRequest {
  readonly actionKind: ControlActionKind;
  readonly operatorId: string;
  readonly reason: string;
  readonly targetId: string;
  readonly storedHoldIsBreakpoint: boolean;
  readonly workOrderId?: string;
  readonly lotId?: string;
  readonly holdId?: string;
  readonly targetNodeId?: string;
}

export interface RouteAndInspectorColumnProps {
  readonly ui: MonitorUiState;
  readonly selectedLot: LotView | undefined;
  readonly lotEdges: ReadonlyArray<SplitMergeEdge>;
  readonly referenceNowMillis: number;
  readonly onSubmitControl: (req: ControlDispatchRequest) => void;
}

function RouteNodeCard({
  nid,
  hist,
  inFlightCount,
  isActive,
  isBpTarget,
}: {
  readonly nid: string;
  readonly hist: LotView["historySummary"][string] | undefined;
  readonly inFlightCount: number;
  readonly isActive: boolean;
  readonly isBpTarget: boolean;
}): ReactElement {
  const cardClass = isBpTarget
    ? "border-bp-bd bg-bp-bg"
    : isActive
      ? "border-info-bd bg-info-bg"
      : "border-line-1 bg-canvas";
  const okItems = hist === undefined ? 0 : hist.totalSucceededItems;
  const failItems = hist === undefined ? 0 : hist.totalFailedItems;
  const uncItems = hist === undefined ? 0 : hist.totalUncertainItems;
  const visits = hist === undefined ? 0 : hist.visitCount;
  return (
    <div
      data-testid={`route-node-card-${nid}`}
      className={`p-2 rounded border text-[11px] ${cardClass}`}
    >
      <div className="flex items-center justify-between gap-1">
        <span className="font-bold text-text-primary">{nid}</span>
        <div className="flex items-center gap-1">
          {inFlightCount > 0 ? (
            <span
              data-testid={`route-node-inflight-${nid}`}
              className="px-1 rounded border border-info-bd bg-canvas text-info text-[9px] font-bold"
            >
              IN-FLIGHT {formatNumber(inFlightCount)}
            </span>
          ) : null}
          {isBpTarget ? (
            <span className="px-1 rounded bg-bp text-canvas text-[9px] font-bold">B</span>
          ) : null}
        </div>
      </div>
      <div className="text-[10px] text-text-secondary mt-1">
        OK {okItems} · F {failItems} · U {uncItems}
      </div>
      <div className="text-[9px] text-text-muted">VISITS {visits}</div>
    </div>
  );
}

function RouteGraphSection({
  lot,
  lotEdges,
}: {
  readonly lot: LotView | undefined;
  readonly lotEdges: ReadonlyArray<SplitMergeEdge>;
}): ReactElement {
  if (lot === undefined) {
    return (
      <div className="p-3 rounded border border-line-1 bg-surface-2 text-xs text-text-muted">
        Select a lot to inspect route graph & node history.
      </div>
    );
  }
  const historyNodes = Object.values(lot.historySummary);
  const bpTargets = new Set(lot.pendingBreakpoints.map((bp) => bp.targetNode));
  const activeSet = new Set(lot.activeNodes);
  const inFlightByNode = computeNodeInFlightItems(lot);
  const totalRouteInFlight = computeTotalRouteInFlightItems(lot);
  const nodeIds = Array.from(
    new Set([
      ...historyNodes.map((h) => h.nodeId),
      ...lot.activeNodes,
      ...Array.from(inFlightByNode.keys()),
      ...lot.pendingBreakpoints.map((bp) => bp.targetNode),
    ])
  ).sort();

  return (
    <div
      data-testid="route-graph-panel"
      className="p-3 rounded border border-line-1 bg-surface-2 flex flex-col gap-2"
    >
      <div className="flex items-center justify-between text-xs border-b border-line-1 pb-1 gap-2">
        <span className="font-semibold text-text-primary">
          ROUTE GRAPH ({lot.originalLotId})
        </span>
        <div className="flex items-center gap-1.5">
          <span
            data-testid="route-graph-inflight-total"
            className="px-1.5 py-0.5 rounded border border-info-bd bg-info-bg text-info text-[9px] font-bold"
          >
            IN-FLIGHT {formatNumber(totalRouteInFlight)}
          </span>
          <span className="text-[10px] text-text-muted">B = BREAKPOINT TARGET</span>
        </div>
      </div>

      <div className="grid grid-cols-3 gap-2">
        {nodeIds.map((nid) => {
          const inFlightCount = inFlightByNode.get(nid) ?? 0;
          return (
            <RouteNodeCard
              key={nid}
              nid={nid}
              hist={lot.historySummary[nid]}
              inFlightCount={inFlightCount}
              isActive={activeSet.has(nid) || inFlightCount > 0}
              isBpTarget={bpTargets.has(nid)}
            />
          );
        })}
      </div>

      {lotEdges.length > 0 ? (
        <div className="text-[10px] text-info flex flex-wrap gap-2 pt-1 border-t border-line-1">
          {lotEdges.map((edge) => (
            <span key={edge.edgeId} className="px-1.5 py-0.5 rounded bg-canvas border border-line-2">
              {edge.edgeKind}: {edge.fromIds.join(",")} → {edge.toIds.join(",")} ({edge.itemCount})
            </span>
          ))}
        </div>
      ) : null}
    </div>
  );
}

function InspectorHeaderStatus({
  bp,
  bpHoldActive,
  pauseElapsedMs,
}: {
  readonly bp: PendingBreakpointRow | undefined;
  readonly bpHoldActive: boolean;
  readonly pauseElapsedMs: number;
}): ReactElement {
  if (bp !== undefined && bpHoldActive) {
    return (
      <span className="text-[11px] text-warn font-semibold">
        PAUSE: {formatDurationMs(pauseElapsedMs)} · {bp.escalationState}
      </span>
    );
  }
  if (bp !== undefined) {
    return (
      <span
        data-testid="inspector-bp-released-waiting"
        className="text-[10px] text-info font-semibold"
      >
        BP RELEASED · WAITING ORTHOGONAL HOLD
      </span>
    );
  }
  return <span className="text-[10px] text-text-muted">NO ACTIVE BREAKPOINT</span>;
}

function PausedLotInspector({
  ui,
  lot,
  referenceNowMillis,
  onSubmitControl,
}: {
  readonly ui: MonitorUiState;
  readonly lot: LotView;
  readonly referenceNowMillis: number;
  readonly onSubmitControl: (req: ControlDispatchRequest) => void;
}): ReactElement {
  const [operatorId, setOperatorId] = useState("");
  const [reason, setReason] = useState("");
  const [bpIndex, setBpIndex] = useState(0);

  const lastBpIdx =
    lot.pendingBreakpoints.length > 0 ? lot.pendingBreakpoints.length - 1 : 0;
  const clampedBpIdx = bpIndex <= lastBpIdx ? bpIndex : lastBpIdx;
  const bp: PendingBreakpointRow | undefined = lot.pendingBreakpoints[clampedBpIdx];
  const hasOrthogonalBlock =
    lot.awaitingToken || lot.activeHolds.some((h) => !h.isBreakpoint);
  const bpHoldActive =
    bp !== undefined &&
    lot.activeHolds.some((h) => h.holdId === bp.primaryHoldId && h.isBreakpoint);
  const pauseElapsedMs =
    bp === undefined ? 0 : Math.max(0, referenceNowMillis - bp.parkedAtMillis);

  const dispatchAction = (actionKind: ControlActionKind): void => {
    onSubmitControl({
      actionKind,
      operatorId: operatorId.trim(),
      reason: reason.trim(),
      targetId: bp !== undefined && bpHoldActive ? bp.primaryHoldId : "",
      storedHoldIsBreakpoint: bpHoldActive,
      workOrderId: lot.workOrderId,
      lotId: lot.lotId,
      holdId: bp !== undefined && bpHoldActive ? bp.primaryHoldId : "",
      targetNodeId: bp?.targetNode ?? "",
    });
  };

  return (
    <div
      data-testid="paused-lot-inspector"
      className="p-3 rounded border border-line-2 bg-surface-2 flex flex-col gap-2"
    >
      <div className="flex items-center justify-between text-xs border-b border-line-1 pb-1">
        <span className="font-semibold text-bp">
          PAUSED-LOT INSPECTOR · {lot.originalLotId}
        </span>
        <InspectorHeaderStatus
          bp={bp}
          bpHoldActive={bpHoldActive}
          pauseElapsedMs={pauseElapsedMs}
        />
      </div>

      {lot.pendingBreakpoints.length > 1 ? (
        <div className="flex items-center gap-1 flex-wrap text-[10px]">
          {lot.pendingBreakpoints.map((row, idx) => (
            <button
              key={row.primaryHoldId}
              type="button"
              onClick={() => {
                setBpIndex(idx);
              }}
              className={`px-2 py-0.5 rounded border ${
                idx === clampedBpIdx
                  ? "border-bp-bd bg-bp-bg text-bp font-semibold"
                  : "border-line-1 bg-canvas text-text-muted"
              }`}
            >
              {row.primaryHoldId} ({row.targetNode})
            </button>
          ))}
        </div>
      ) : null}

      {bp !== undefined ? (
        <div className="grid grid-cols-3 gap-2 text-[11px]">
          <div className="p-2 rounded bg-canvas border border-line-1">
            <div className="text-[10px] text-text-muted">NEXT HOP</div>
            <div className="text-info font-semibold mt-0.5">
              {bp.sourceNode} → {bp.targetNode}
            </div>
          </div>
          <div className="p-2 rounded bg-canvas border border-line-1">
            <div className="text-[10px] text-text-muted">MATCHED POLICY</div>
            <div className="text-bp font-semibold mt-0.5">{bp.ruleIds.join(", ")}</div>
          </div>
          <div className="p-2 rounded bg-canvas border border-line-1">
            <div className="text-[10px] text-text-muted">PARKED VOLUME</div>
            <div className="text-text-primary font-semibold mt-0.5">
              {formatNumber(bp.itemCount)} items (0 AREA CAP)
            </div>
          </div>
        </div>
      ) : null}

      <div className="text-[10px] text-text-secondary bg-canvas border border-line-1 rounded p-2">
        NEXT HOP HELD · NO PB CREATED · ZERO AREA CAPACITY OCCUPIED. Disposition leaves
        HistorySummary unchanged.
        {hasOrthogonalBlock ? (
          <span
            data-testid="orthogonal-block-notice"
            className="block text-warn mt-1 font-semibold"
          >
            ORTHOGONAL BLOCK ACTIVE (non-breakpoint hold or AWAIT_TKN): after disposition, next hop
            stays parked until orthogonal blockers clear.
          </span>
        ) : null}
      </div>

      {/* Control Mode Audited Actions (Missing-5: mandatory operatorId + reason, ZERO ClearAnyHold) */}
      {ui.controlChannelEnabled ? (
        <div className="flex flex-col gap-2 pt-1 border-t border-line-1">
          <div className="grid grid-cols-2 gap-2">
            <input
              type="text"
              data-testid="input-inspector-operator"
              value={operatorId}
              onChange={(e) => {
                setOperatorId(e.target.value);
              }}
              placeholder="operatorId (required)"
              className="px-2 py-1 rounded bg-canvas border border-control-amber text-xs text-text-primary placeholder:text-text-muted"
            />
            <input
              type="text"
              data-testid="input-inspector-reason"
              value={reason}
              onChange={(e) => {
                setReason(e.target.value);
              }}
              placeholder="audit reason (required)"
              className="px-2 py-1 rounded bg-canvas border border-control-amber text-xs text-text-primary placeholder:text-text-muted"
            />
          </div>
          <div className="flex items-center gap-2">
            <button
              type="button"
              data-testid="btn-bp-release"
              onClick={() => {
                dispatchAction("ReleaseBreakpoint");
              }}
              className="px-2.5 py-1 rounded bg-info-bg border border-info-bd text-info text-xs font-semibold flex items-center gap-1"
            >
              <Play className="w-3 h-3" /> Release Breakpoint
            </button>
            <button
              type="button"
              data-testid="btn-bp-step"
              onClick={() => {
                dispatchAction("StepToNextOutcome");
              }}
              className="px-2.5 py-1 rounded bg-bp-bg border border-bp-bd text-bp text-xs font-semibold flex items-center gap-1"
            >
              <SkipForward className="w-3 h-3" /> Step to next outcome
            </button>
            <button
              type="button"
              data-testid="btn-bp-disposition"
              onClick={() => {
                dispatchAction("ApplyDisposition");
              }}
              className="px-2.5 py-1 rounded bg-warn-bg border border-warn-bd text-warn text-xs font-semibold flex items-center gap-1"
            >
              <SlidersHorizontal className="w-3 h-3" /> Disposition
            </button>
          </div>
        </div>
      ) : (
        <div
          data-testid="inspector-control-locked"
          className="text-[11px] text-text-muted flex items-center gap-1.5 pt-1 border-t border-line-1"
        >
          <Lock className="w-3.5 h-3.5" />
          Control actions disabled ({ui.dataSourceMode} / {ui.authzMode} / {ui.connectionState})
        </div>
      )}
    </div>
  );
}

/**
 * Column 2: Route Graph + Paused-Lot Inspector + History Summary (Must-Fix 6 same-source timestamps).
 */
export function RouteAndInspectorColumn({
  ui,
  selectedLot,
  lotEdges,
  referenceNowMillis,
  onSubmitControl,
}: RouteAndInspectorColumnProps): ReactElement {
  const historyRows =
    selectedLot === undefined ? [] : Object.values(selectedLot.historySummary);

  return (
    <section
      data-testid="col-route-inspector"
      className="flex flex-col gap-2.5 min-h-0 overflow-y-auto bg-surface-1 border border-line-1 rounded p-3"
    >
      <RouteGraphSection lot={selectedLot} lotEdges={lotEdges} />

      {selectedLot !== undefined ? (
        <PausedLotInspector
          ui={ui}
          lot={selectedLot}
          referenceNowMillis={referenceNowMillis}
          onSubmitControl={onSubmitControl}
        />
      ) : null}

      {/* History Summary (Must-Fix 6: timestamps strictly from NodeSummaryDto occurredAtMillis) */}
      <div
        data-testid="history-summary-panel"
        className="p-3 rounded border border-line-1 bg-surface-2 flex flex-col gap-1.5"
      >
        <div className="flex items-center justify-between text-xs border-b border-line-1 pb-1">
          <span className="font-semibold text-text-primary">
            HISTORY SUMMARY {selectedLot === undefined ? "" : `(${selectedLot.originalLotId})`}
          </span>
          <span className="text-[10px] text-text-muted">SAME-SOURCE TIMESTAMPS</span>
        </div>

        {historyRows.map((h) => (
          <div
            key={h.nodeId}
            className="flex items-center justify-between text-[11px] px-2 py-1.5 rounded bg-canvas border border-line-1"
          >
            <span className="font-bold text-info">
              {h.nodeId} ×{h.visitCount}
            </span>
            <span className="text-text-secondary">
              OK <strong className="text-ok">{formatNumber(h.totalSucceededItems)}</strong> · FAIL{" "}
              <strong className="text-err">{h.totalFailedItems}</strong> · UNC{" "}
              <strong className="text-warn">{h.totalUncertainItems}</strong>
            </span>
            <span className="text-[10px] text-text-muted">
              IN {formatUtcTime(h.firstEnteredAtMillis)} · OUT {formatUtcTime(h.lastExitedAtMillis)}
            </span>
          </div>
        ))}

        {historyRows.length === 0 ? (
          <div className="text-xs text-text-muted flex items-center gap-1.5 p-2">
            <AlertTriangle className="w-3.5 h-3.5" />
            No node execution history recorded yet.
          </div>
        ) : null}
      </div>
    </section>
  );
}

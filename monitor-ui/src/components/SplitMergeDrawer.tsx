import { useMemo, useState, type ReactElement } from "react";
import { AlertCircle, CheckCircle2, GitFork } from "lucide-react";
import { formatNumber, formatUtcTime } from "../protocol/monitorFormatters";
import type {
  BandwidthEncoding,
  BranchView,
  LotView,
  SplitMergeEdge,
  TimelineAxisMode,
} from "../protocol/readSideSchemas";
import type { MonitorUiState } from "../state/monitorStateMachine";

export interface SplitMergeDrawerProps {
  readonly ui: MonitorUiState;
  readonly selectedLot: LotView | undefined;
  readonly lotBranches: ReadonlyArray<BranchView>;
  readonly lotEdges: ReadonlyArray<SplitMergeEdge>;
  readonly onConfigureDrawer: (
    axis: TimelineAxisMode,
    encoding: BandwidthEncoding
  ) => void;
}

const COMPACT_BRANCH_CAP = 12;
const WINDOWED_BRANCH_CAP = 50;
const MIN_STROKE_PX = 2;
const MAX_STROKE_PX = 10;
const LANE_HEIGHT_PX = 34;
const SVG_WIDTH = 640;
const WIDE_SPAN_THRESHOLD_MS = 3600000;

function branchColor(status: BranchView["status"]): string {
  switch (status) {
    case "Completed":
      return "#4edea3";
    case "Failed":
      return "#ffb4ab";
    case "Held":
    case "Uncertain":
      return "#f59e0b";
    case "WaitingJoin":
      return "#c0c1ff";
    case "Active":
      return "#4cd7f6";
  }
}

function branchMetricValue(b: BranchView, enc: BandwidthEncoding): number {
  return enc === "Items" ? b.itemCount : b.amountMinor;
}

function computeStrokeWidth(value: number, maxValue: number): number {
  if (maxValue <= 0) {
    return MIN_STROKE_PX;
  }
  const ratio = Math.min(1, Math.max(0, value / maxValue));
  return Math.round(MIN_STROKE_PX + ratio * (MAX_STROKE_PX - MIN_STROKE_PX));
}

function scaleGuardrailLabel(count: number): string {
  if (count <= COMPACT_BRANCH_CAP) {
    return `FULL (${count} <= 12)`;
  }
  if (count <= WINDOWED_BRANCH_CAP) {
    return `SCROLLABLE (${count} / 13-50)`;
  }
  return `TRUNCATED TOP ${WINDOWED_BRANCH_CAP} OF ${count} (>50 GUARDRAIL)`;
}

interface I10Summary {
  readonly hasBranches: boolean;
  readonly liveSum: number;
  readonly termSum: number;
  readonly expectedTotal: number;
  readonly conserved: boolean;
}

function computeI10Summary(
  lot: LotView | undefined,
  branches: ReadonlyArray<BranchView>,
  encoding: BandwidthEncoding
): I10Summary {
  const conservedBranches = branches.filter((b) => b.countsTowardConservation);
  const liveSum = conservedBranches
    .filter((b) => b.status !== "Completed" && b.status !== "Failed")
    .reduce((acc, b) => acc + branchMetricValue(b, encoding), 0);
  const termSum = conservedBranches
    .filter((b) => b.status === "Completed" || b.status === "Failed")
    .reduce((acc, b) => acc + branchMetricValue(b, encoding), 0);
  const expectedTotal =
    lot === undefined
      ? 0
      : encoding === "Items"
        ? lot.counters.totalItems
        : lot.counters.totalAmountMinor;
  const hasBranches = branches.length > 0;
  return {
    hasBranches,
    liveSum,
    termSum,
    expectedTotal,
    conserved: lot !== undefined && (!hasBranches || liveSum + termSum === expectedTotal),
  };
}

function DrawerHeaderControls({
  ui,
  lotId,
  onConfigureDrawer,
}: {
  readonly ui: MonitorUiState;
  readonly lotId: string | undefined;
  readonly onConfigureDrawer: SplitMergeDrawerProps["onConfigureDrawer"];
}): ReactElement {
  return (
    <div className="flex items-center justify-between gap-2 border-b border-line-1 pb-1.5 flex-wrap">
      <div className="flex items-center gap-1.5 text-xs font-semibold text-text-primary">
        <GitFork className="w-3.5 h-3.5 text-info" />
        <span>L1 SPLIT/MERGE TIMELINE {lotId === undefined ? "" : `(${lotId})`}</span>
      </div>
      <div className="flex items-center gap-1.5 text-[10px]">
        <button
          type="button"
          data-testid="btn-axis-event-order"
          onClick={() => {
            onConfigureDrawer("EventOrder", ui.bandwidthEncoding);
          }}
          className={`px-2 py-0.5 rounded border ${
            ui.timelineAxisMode === "EventOrder"
              ? "border-info-bd bg-info-bg text-info font-semibold"
              : "border-line-2 bg-canvas text-text-muted"
          }`}
        >
          EVENT-ORDER
        </button>
        <button
          type="button"
          data-testid="btn-axis-wall-time"
          onClick={() => {
            onConfigureDrawer("WallTime", ui.bandwidthEncoding);
          }}
          className={`px-2 py-0.5 rounded border ${
            ui.timelineAxisMode === "WallTime"
              ? "border-info-bd bg-info-bg text-info font-semibold"
              : "border-line-2 bg-canvas text-text-muted"
          }`}
        >
          REAL-TIME
        </button>
        <span className="text-line-2">|</span>
        <button
          type="button"
          data-testid="btn-enc-items"
          onClick={() => {
            onConfigureDrawer(ui.timelineAxisMode, "Items");
          }}
          className={`px-2 py-0.5 rounded border ${
            ui.bandwidthEncoding === "Items"
              ? "border-bp-bd bg-bp-bg text-bp font-semibold"
              : "border-line-2 bg-canvas text-text-muted"
          }`}
        >
          ITEMS
        </button>
        <button
          type="button"
          data-testid="btn-enc-amount"
          onClick={() => {
            onConfigureDrawer(ui.timelineAxisMode, "AmountMinor");
          }}
          className={`px-2 py-0.5 rounded border ${
            ui.bandwidthEncoding === "AmountMinor"
              ? "border-bp-bd bg-bp-bg text-bp font-semibold"
              : "border-line-2 bg-canvas text-text-muted"
          }`}
        >
          AMOUNT
        </button>
      </div>
    </div>
  );
}

const BAR_START_X = 236;
const BAR_END_X = 510;
const BAR_SPAN_X = BAR_END_X - BAR_START_X;

function computeBranchBarBounds(
  branch: BranchView,
  axisMode: TimelineAxisMode,
  minTimeMs: number,
  maxTimeMs: number,
  logCompressed: boolean
): { readonly x1: number; readonly x2: number } {
  if (axisMode === "EventOrder" || maxTimeMs <= minTimeMs) {
    return { x1: BAR_START_X, x2: BAR_END_X };
  }
  const offsetMs = Math.max(0, branch.updatedAtMillis - minTimeMs);
  const totalMs = Math.max(1, maxTimeMs - minTimeMs);
  const frac = logCompressed
    ? Math.log1p(offsetMs) / Math.log1p(totalMs)
    : offsetMs / totalMs;
  const clamped = Math.max(0.15, Math.min(1, frac));
  return { x1: BAR_START_X, x2: Math.round(BAR_START_X + BAR_SPAN_X * clamped) };
}

function BranchSvgCanvas({
  branches,
  encoding,
  axisMode,
  edges,
  groupingEdges,
  wideSpanCompressed,
}: {
  readonly branches: ReadonlyArray<BranchView>;
  readonly encoding: BandwidthEncoding;
  readonly axisMode: TimelineAxisMode;
  readonly edges: ReadonlyArray<SplitMergeEdge>;
  readonly groupingEdges: ReadonlyArray<SplitMergeEdge>;
  readonly wideSpanCompressed: boolean;
}): ReactElement {
  const maxVal = branches.reduce((mx, b) => Math.max(mx, branchMetricValue(b, encoding)), 1);
  const svgHeight = Math.max(LANE_HEIGHT_PX, branches.length * LANE_HEIGHT_PX);
  const unitLabel = encoding === "Items" ? "items" : "minor";
  const allTimes = [
    ...edges.map((e) => e.occurredAtMillis),
    ...branches.map((b) => b.updatedAtMillis),
  ];
  const minTimeMs = allTimes.length > 0 ? Math.min(...allTimes) : 0;
  const maxTimeMs = allTimes.length > 0 ? Math.max(...allTimes) : 0;

  return (
    <div className="flex-1 min-h-[120px] overflow-y-auto rounded bg-canvas border border-line-1 p-2">
      {branches.length > 0 ? (
        <svg
          width="100%"
          height={svgHeight}
          viewBox={`0 0 ${SVG_WIDTH} ${svgHeight}`}
          role="img"
          aria-label="L1 Split Merge Branch Timeline"
        >
          {branches.map((b, idx) => {
            const y = idx * LANE_HEIGHT_PX + Math.round(LANE_HEIGHT_PX / 2);
            const val = branchMetricValue(b, encoding);
            const color = branchColor(b.status);
            const shortId =
              b.branchId.length > 18 ? `${b.branchId.slice(0, 17)}…` : b.branchId;
            const bounds = computeBranchBarBounds(
              b,
              axisMode,
              minTimeMs,
              maxTimeMs,
              wideSpanCompressed
            );
            return (
              <g key={b.branchId}>
                <text x={8} y={y + 4} fill="#e2e2e6" fontSize={11} fontWeight="bold">
                  {shortId}
                </text>
                <text x={156} y={y + 4} fill="#bcc9cd" fontSize={10}>
                  {formatNumber(val)} {unitLabel}
                </text>
                <line
                  x1={bounds.x1}
                  y1={y}
                  x2={bounds.x2}
                  y2={y}
                  stroke={color}
                  strokeWidth={computeStrokeWidth(val, maxVal)}
                  strokeDasharray={b.countsTowardConservation ? undefined : "6 4"}
                />
                <circle cx={bounds.x2} cy={y} r={4} fill={color} />
                <text x={524} y={y + 4} fill={color} fontSize={10} fontWeight="600">
                  {b.countsTowardConservation ? b.status.toUpperCase() : "SIDE (NON-CONS)"}
                </text>
              </g>
            );
          })}
        </svg>
      ) : (
        <div className="text-xs text-text-muted p-4 text-center">
          No split/merge branches recorded for selected lot.
        </div>
      )}

      {groupingEdges.length > 0 ? (
        <div className="flex flex-wrap gap-1.5 mt-2 pt-2 border-t border-line-1">
          {groupingEdges.map((g) => (
            <span
              key={g.edgeId}
              data-testid="badge-same-load"
              className="px-2 py-0.5 rounded bg-info-bg border border-info-bd text-info text-[10px]"
            >
              SAME-LOAD ({g.fromIds.join(" + ")} → {g.toIds.join(",")}) · NO MERGE EDGE
            </span>
          ))}
        </div>
      ) : null}
    </div>
  );
}

function I10ConservationFooter({
  i10,
  encoding,
}: {
  readonly i10: I10Summary;
  readonly encoding: BandwidthEncoding;
}): ReactElement {
  const borderCls = !i10.hasBranches
    ? "border-line-2 bg-canvas text-text-secondary"
    : i10.conserved
      ? "border-ok-bd bg-ok-bg text-ok"
      : "border-err-bd bg-err-bg text-err";

  return (
    <div
      data-testid="i10-conservation-footer"
      className={`px-2.5 py-1.5 rounded border text-[11px] flex items-center justify-between ${borderCls}`}
    >
      {i10.hasBranches ? (
        <>
          <span className="flex items-center gap-1.5 font-semibold">
            {i10.conserved ? (
              <CheckCircle2 className="w-3.5 h-3.5" />
            ) : (
              <AlertCircle className="w-3.5 h-3.5" />
            )}
            I-10: LIVE ({formatNumber(i10.liveSum)}) + TERM ({formatNumber(i10.termSum)}) ={" "}
            {formatNumber(i10.liveSum + i10.termSum)} / LOT TOTAL {formatNumber(i10.expectedTotal)}
          </span>
          <span>{i10.conserved ? "CONSERVATION OK" : "I-10 BREACH"}</span>
        </>
      ) : (
        <>
          <span className="font-semibold">
            I-10: SINGLE LINEAR LOT ({formatNumber(i10.expectedTotal)}{" "}
            {encoding === "Items" ? "items" : "minor"})
          </span>
          <span>NO SPLIT RECORDED</span>
        </>
      )}
    </div>
  );
}

/**
 * L1 Split/Merge Timeline Drawer (`W2b2-T3`).
 */
export function SplitMergeDrawer({
  ui,
  selectedLot,
  lotBranches,
  lotEdges,
  onConfigureDrawer,
}: SplitMergeDrawerProps): ReactElement {
  const [branchFilter, setBranchFilter] = useState("");

  const filteredBranches = useMemo(() => {
    const q = branchFilter.trim().toLowerCase();
    return q.length === 0
      ? lotBranches
      : lotBranches.filter((b) => b.branchId.toLowerCase().includes(q));
  }, [lotBranches, branchFilter]);

  const visibleBranches = filteredBranches.slice(0, WINDOWED_BRANCH_CAP);
  const i10 = computeI10Summary(selectedLot, lotBranches, ui.bandwidthEncoding);
  const groupingEdges = lotEdges.filter((e) => e.edgeKind === "GroupingLoad");
  const edgeTimes = lotEdges.map((e) => e.occurredAtMillis);
  const wallSpanMs =
    edgeTimes.length >= 2 ? Math.max(...edgeTimes) - Math.min(...edgeTimes) : 0;
  const wideSpanCompressed =
    ui.timelineAxisMode === "WallTime" && wallSpanMs >= WIDE_SPAN_THRESHOLD_MS;

  return (
    <div
      data-testid="l1-split-merge-drawer"
      className="flex-1 min-h-0 flex flex-col gap-2 p-3 rounded border border-line-2 bg-surface-2 overflow-hidden"
    >
      <DrawerHeaderControls
        ui={ui}
        lotId={selectedLot?.originalLotId}
        onConfigureDrawer={onConfigureDrawer}
      />

      <div className="flex items-center justify-between gap-2 text-[10px] text-text-muted">
        <span data-testid="sm-scale-guardrail">{scaleGuardrailLabel(lotBranches.length)}</span>
        {lotBranches.length > COMPACT_BRANCH_CAP ? (
          <input
            type="text"
            value={branchFilter}
            onChange={(e) => {
              setBranchFilter(e.target.value);
            }}
            placeholder="Filter branchId..."
            className="px-2 py-0.5 rounded bg-canvas border border-line-2 text-text-primary text-[10px]"
          />
        ) : (
          <span>SINGLE ENCODING: {ui.bandwidthEncoding.toUpperCase()} (NO DUAL)</span>
        )}
      </div>

      {wideSpanCompressed ? (
        <div className="px-2 py-1 rounded bg-warn-bg border border-warn-bd text-warn text-[10px]">
          WALL-TIME WIDE SPAN ({Math.round(wallSpanMs / 60000)}m): log-compressed axis active.
        </div>
      ) : null}

      <BranchSvgCanvas
        branches={visibleBranches}
        encoding={ui.bandwidthEncoding}
        axisMode={ui.timelineAxisMode}
        edges={lotEdges}
        groupingEdges={groupingEdges}
        wideSpanCompressed={wideSpanCompressed}
      />

      {lotEdges.length > 0 ? (
        <div className="max-h-[90px] overflow-y-auto rounded bg-canvas border border-line-1 p-1.5 text-[10px] flex flex-col gap-1">
          {lotEdges.map((edge) => (
            <div key={edge.edgeId} className="flex items-center justify-between text-text-secondary">
              <span>
                #{edge.globalSeq} {formatUtcTime(edge.occurredAtMillis)}{" "}
                <strong className="text-info">{edge.edgeKind}</strong> {edge.fromIds.join(",")} →{" "}
                {edge.toIds.join(",")}
              </span>
              <span className="text-text-muted">
                {formatNumber(edge.itemCount)} items / {formatNumber(edge.amountMinor)} minor
              </span>
            </div>
          ))}
        </div>
      ) : null}

      <I10ConservationFooter i10={i10} encoding={ui.bandwidthEncoding} />
    </div>
  );
}

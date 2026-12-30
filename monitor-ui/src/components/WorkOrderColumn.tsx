import { useMemo, useState, type ReactElement } from "react";
import { GitBranch, Search } from "lucide-react";
import { MonitorStatusLabels } from "../protocol/monitorConstants";
import {
  computeLotIsAbnormal,
  formatNumber,
  paginateSlice,
} from "../protocol/monitorFormatters";
import { deriveWorkOrderMetrics } from "../protocol/readSideApiSchemas";
import type { BranchView, LotView, WorkOrderView } from "../protocol/readSideSchemas";

export interface WorkOrderColumnProps {
  readonly workOrders: ReadonlyArray<WorkOrderView>;
  readonly lots: ReadonlyArray<LotView>;
  readonly branches: ReadonlyArray<BranchView>;
  readonly selectedWorkOrderId: string | undefined;
  readonly selectedLotId: string | undefined;
  readonly highlightedLotId?: string | undefined;
  readonly onSelectWorkOrder: (workOrderId: string | undefined) => void;
  readonly onSelectLot: (originalLotId: string) => void;
}

const WO_PAGE_SIZE = 4;
const LOT_PAGE_SIZE = 6;
const SPARKLINE_W = 48;
const SPARKLINE_H = 12;

function L0BranchSparkline({
  lotBranches,
}: {
  readonly lotBranches: ReadonlyArray<BranchView>;
}): ReactElement | null {
  if (lotBranches.length <= 1) {
    return null;
  }
  const liveCount = lotBranches.filter(
    (b) => b.status !== "Completed" && b.status !== "Failed"
  ).length;
  const termCount = lotBranches.length - liveCount;
  const stepY = SPARKLINE_H / Math.max(2, Math.min(lotBranches.length, 4));

  return (
    <div
      data-testid="l0-branch-summary"
      className="flex items-center justify-between gap-2 pt-1 mt-1 border-t border-line-1 text-[10px]"
    >
      <span className="text-info flex items-center gap-1">
        <GitBranch className="w-3 h-3" />
        BR {lotBranches.length} · LIVE {liveCount} · TERM {termCount}
      </span>
      <svg
        width={SPARKLINE_W}
        height={SPARKLINE_H}
        viewBox={`0 0 ${SPARKLINE_W} ${SPARKLINE_H}`}
        aria-label="L0 branch sparkline"
        className="shrink-0"
      >
        {lotBranches.slice(0, 4).map((b, idx) => {
          const y = Math.round(2 + idx * stepY);
          const stroke =
            b.status === "Completed"
              ? "#4edea3"
              : b.status === "Held"
                ? "#f59e0b"
                : "#4cd7f6";
          return (
            <line
              key={b.branchId}
              x1={2}
              y1={y}
              x2={SPARKLINE_W - 2}
              y2={y}
              stroke={stroke}
              strokeWidth={b.countsTowardConservation ? 2 : 1}
              strokeDasharray={b.countsTowardConservation ? undefined : "2 2"}
            />
          );
        })}
      </svg>
    </div>
  );
}

function WorkOrderCard({
  wo,
  selected,
  onSelect,
}: {
  readonly wo: WorkOrderView;
  readonly selected: boolean;
  readonly onSelect: () => void;
}): ReactElement {
  const m = deriveWorkOrderMetrics(wo);
  const maxWip = Math.max(1, wo.conwip.conwipMaxInFlightItems);
  const flyPct = Math.min(100, Math.round((wo.items.inFlightItems * 100) / maxWip));
  const bpPct = Math.min(
    100 - flyPct,
    Math.round((wo.items.pendingBreakpointItems * 100) / maxWip)
  );
  const uncPct = Math.min(
    100 - flyPct - bpPct,
    Math.round((wo.items.uncertainHeldItems * 100) / maxWip)
  );

  return (
    <button
      type="button"
      data-testid={`wo-card-${wo.identity.workOrderId}`}
      onClick={onSelect}
      className={`w-full text-left p-2.5 rounded border transition-colors ${
        selected
          ? "border-info bg-surface-3"
          : "border-line-1 bg-surface-2 hover:border-line-2"
      }`}
    >
      <div className="flex items-center justify-between gap-2 text-xs">
        <span className="font-bold text-info">{wo.identity.workOrderId}</span>
        <div className="flex items-center gap-1.5">
          <span className="px-1.5 py-0.5 rounded bg-ok-bg border border-ok-bd text-ok text-[10px]">
            {wo.identity.phase}
          </span>
          <span className="text-[10px] text-text-muted">WIP</span>
          <span
            data-testid={`wo-conwip-${wo.identity.workOrderId}`}
            className="text-[11px] text-text-primary font-semibold"
          >
            {m.activeWipItems}/{wo.conwip.conwipMaxInFlightItems}
          </span>
        </div>
      </div>

      {/* Must-Fix 5: CONWIP bar includes inFlight + pendingBreakpoint + uncertainHeld */}
      <div className="h-2 w-full rounded bg-canvas overflow-hidden flex my-1.5 border border-line-1">
        <div style={{ width: `${flyPct}%` }} className="bg-info h-full" />
        <div style={{ width: `${bpPct}%` }} className="bg-bp h-full" />
        <div style={{ width: `${uncPct}%` }} className="bg-warn h-full" />
      </div>

      <div className="flex items-center justify-between text-[11px] text-text-secondary">
        <span>FLY {wo.items.inFlightItems}</span>
        <span className="text-bp">BP {wo.items.pendingBreakpointItems}</span>
        <span className="text-warn">HELD {wo.items.uncertainHeldItems}</span>
      </div>
      <div className="text-[10px] text-text-muted mt-1 leading-relaxed">
        DONE {formatNumber(wo.items.completedItems)} · FAIL {wo.items.failedItems} · REJ{" "}
        {wo.items.businessRejectedItems} · UNSCAN {wo.items.unscannedItems}
      </div>
      <div className="text-[10px] text-text-muted truncate">
        FEEDER {wo.conwip.feederCursorSortKey} · BLOCKED: {wo.conwip.feederBlockedBy}
      </div>
    </button>
  );
}

function LotRowCard({
  lot,
  lotBranches,
  selected,
  highlighted,
  onSelect,
}: {
  readonly lot: LotView;
  readonly lotBranches: ReadonlyArray<BranchView>;
  readonly selected: boolean;
  readonly highlighted: boolean;
  readonly onSelect: () => void;
}): ReactElement {
  return (
    <button
      type="button"
      data-testid={`lot-card-${lot.originalLotId}`}
      data-highlighted={highlighted ? "true" : "false"}
      onClick={onSelect}
      className={`w-full text-left p-2.5 rounded border transition-colors ${
        highlighted
          ? "border-warn bg-warn-bg"
          : selected
            ? "border-info bg-surface-3"
            : "border-line-1 bg-surface-2 hover:border-line-2"
      }`}
    >
      <div className="flex items-center justify-between gap-1 text-xs">
        <div className="flex items-center gap-1.5 min-w-0">
          <span className="font-bold text-text-primary">{lot.originalLotId}</span>
          <span className="text-[10px] text-text-muted">{lot.workOrderId}</span>
          <span
            className={`px-1.5 py-0.5 rounded text-[10px] border ${
              lot.pendingBreakpoints.length > 0
                ? "bg-bp-bg border-bp-bd text-bp"
                : lot.activeHolds.length > 0
                  ? "bg-err-bg border-err-bd text-err"
                  : "bg-ok-bg border-ok-bd text-ok"
            }`}
          >
            {lot.pendingBreakpoints.length > 0 ? MonitorStatusLabels.LotBpPaused : lot.lotPhase}
          </span>
        </div>
        <span className="text-[10px] text-text-secondary">
          {lot.activeNodes.length > 0 ? lot.activeNodes.join(",") : "IDLE"}
        </span>
      </div>

      <div className="text-[10px] text-text-secondary mt-1 flex items-center justify-between">
        <span>
          ITEMS {formatNumber(lot.counters.totalItems)} · AMT{" "}
          {formatNumber(lot.counters.totalAmountMinor)}
        </span>
        <span>PB {lot.activeProcessBatches.length}</span>
      </div>

      <div className="text-[10px] text-text-muted mt-0.5">
        DONE {lot.counters.completedItems} · FLY {lot.counters.inFlightItems} · BP{" "}
        {lot.counters.pendingBreakpointItems} · UNC {lot.counters.uncertainItems}
      </div>

      <div className="flex items-center gap-1.5 mt-1 flex-wrap">
        {lot.activeHolds.length > 0 ? (
          <span className="px-1.5 py-0.5 rounded bg-err-bg border border-err-bd text-err text-[10px]">
            HOLD {lot.activeHolds.length}
          </span>
        ) : null}
        {lot.awaitingToken ? (
          <span className="px-1.5 py-0.5 rounded bg-info-bg border border-info-bd text-info text-[10px]">
            AWAIT_TKN
          </span>
        ) : null}
      </div>

      <L0BranchSparkline lotBranches={lotBranches} />
    </button>
  );
}

/**
 * Column 1: Work Orders (CONWIP incl. pendingBreakpoint) + Exception-First Lot List
 * with search, filter, pagination (Missing-1 for 5,000-item scale), and L0 branch sparkline.
 */
export function WorkOrderColumn({
  workOrders,
  lots,
  branches,
  selectedWorkOrderId,
  selectedLotId,
  highlightedLotId,
  onSelectWorkOrder,
  onSelectLot,
}: WorkOrderColumnProps): ReactElement {
  const [query, setQuery] = useState("");
  const [onlyAbnormalLots, setOnlyAbnormalLots] = useState(false);
  const [woPage, setWoPage] = useState(0);
  const [lotPage, setLotPage] = useState(0);

  const filteredWos = useMemo(() => {
    const q = query.trim().toLowerCase();
    return q.length === 0
      ? workOrders
      : workOrders.filter((w) => w.identity.workOrderId.toLowerCase().includes(q));
  }, [workOrders, query]);

  const sortedFilteredLots = useMemo(() => {
    const q = query.trim().toLowerCase();
    const filtered = lots.filter((l) => {
      if (selectedWorkOrderId !== undefined && l.workOrderId !== selectedWorkOrderId) {
        return false;
      }
      if (onlyAbnormalLots && !computeLotIsAbnormal(l)) {
        return false;
      }
      if (q.length === 0) {
        return true;
      }
      return (
        l.originalLotId.toLowerCase().includes(q) ||
        l.workOrderId.toLowerCase().includes(q)
      );
    });
    return [...filtered].sort((a, b) => {
      const scoreA = computeLotIsAbnormal(a) ? 0 : 1;
      const scoreB = computeLotIsAbnormal(b) ? 0 : 1;
      return scoreA - scoreB;
    });
  }, [lots, selectedWorkOrderId, onlyAbnormalLots, query]);

  const woPaged = paginateSlice(filteredWos, woPage, WO_PAGE_SIZE);
  const lotPaged = paginateSlice(sortedFilteredLots, lotPage, LOT_PAGE_SIZE);

  return (
    <section
      data-testid="col-workorders-lots"
      className="flex flex-col gap-2.5 min-h-0 overflow-hidden bg-surface-1 border border-line-1 rounded p-3"
    >
      {/* Search & Filter (Missing-1) */}
      <div className="flex items-center gap-2">
        <div className="relative flex-1">
          <Search className="w-3.5 h-3.5 text-text-muted absolute left-2.5 top-2" />
          <input
            type="text"
            data-testid="input-wo-lot-search"
            value={query}
            onChange={(e) => {
              setQuery(e.target.value);
              setWoPage(0);
              setLotPage(0);
            }}
            placeholder="Filter WO / Lot ID..."
            className="w-full pl-8 pr-2 py-1 rounded bg-canvas border border-line-2 text-xs text-text-primary placeholder:text-text-muted focus:outline-none focus:border-info"
          />
        </div>
        <button
          type="button"
          data-testid="btn-only-abnormal-lots"
          onClick={() => {
            setOnlyAbnormalLots((prev) => !prev);
            setLotPage(0);
          }}
          className={`px-2 py-1 rounded border text-[10px] ${
            onlyAbnormalLots
              ? "border-warn-bd bg-warn-bg text-warn"
              : "border-line-2 bg-surface-2 text-text-secondary"
          }`}
        >
          EXC-ONLY
        </button>
      </div>

      {/* Work Orders List */}
      <div className="flex items-center justify-between text-[11px] text-text-secondary border-b border-line-1 pb-1">
        <span className="font-semibold tracking-wider text-text-primary">
          WORK ORDERS ({filteredWos.length})
        </span>
        {selectedWorkOrderId !== undefined ? (
          <button
            type="button"
            onClick={() => {
              onSelectWorkOrder(undefined);
            }}
            className="text-info text-[10px] hover:underline"
          >
            CLEAR WO FILTER
          </button>
        ) : (
          <span className="text-[10px] text-text-muted">CONWIP = FLY + BP + UNC</span>
        )}
      </div>

      <div className="flex flex-col gap-2 overflow-y-auto max-h-[38%] pr-1">
        {woPaged.slice.map((wo) => (
          <WorkOrderCard
            key={wo.identity.workOrderId}
            wo={wo}
            selected={selectedWorkOrderId === wo.identity.workOrderId}
            onSelect={() => {
              onSelectWorkOrder(
                selectedWorkOrderId === wo.identity.workOrderId
                  ? undefined
                  : wo.identity.workOrderId
              );
            }}
          />
        ))}
        {woPaged.slice.length === 0 ? (
          <div className="text-xs text-text-muted p-3 text-center border border-dashed border-line-1 rounded">
            No work orders matching filter
          </div>
        ) : null}
      </div>

      {woPaged.totalPages > 1 ? (
        <div className="flex items-center justify-between text-[10px] text-text-muted">
          <button
            type="button"
            disabled={woPaged.clampedPage === 0}
            onClick={() => {
              setWoPage(Math.max(0, woPaged.clampedPage - 1));
            }}
            className="px-2 py-0.5 rounded border border-line-2 disabled:opacity-40"
          >
            PREV
          </button>
          <span>
            WO PAGE {woPaged.clampedPage + 1}/{woPaged.totalPages}
          </span>
          <button
            type="button"
            disabled={woPaged.clampedPage >= woPaged.totalPages - 1}
            onClick={() => {
              setWoPage(woPaged.clampedPage + 1);
            }}
            className="px-2 py-0.5 rounded border border-line-2 disabled:opacity-40"
          >
            NEXT
          </button>
        </div>
      ) : null}

      {/* Exception-First Lot List */}
      <div className="flex items-center justify-between text-[11px] text-text-secondary border-b border-line-1 pb-1 pt-1">
        <span className="font-semibold tracking-wider text-text-primary">
          LOT LIST (EXCEPTION-FIRST)
        </span>
        <span className="text-[10px] text-text-muted">
          {sortedFilteredLots.length} SHOWN
        </span>
      </div>

      <div className="flex-1 flex flex-col gap-2 overflow-y-auto pr-1 min-h-0">
        {lotPaged.slice.map((lot) => (
          <LotRowCard
            key={lot.originalLotId}
            lot={lot}
            lotBranches={branches.filter((b) => b.originalLotId === lot.originalLotId)}
            selected={selectedLotId === lot.originalLotId}
            highlighted={
              highlightedLotId === lot.originalLotId || highlightedLotId === lot.lotId
            }
            onSelect={() => {
              onSelectLot(lot.originalLotId);
            }}
          />
        ))}
        {lotPaged.slice.length === 0 ? (
          <div className="text-xs text-text-muted p-3 text-center border border-dashed border-line-1 rounded">
            No lots matching filter
          </div>
        ) : null}
      </div>

      {lotPaged.totalPages > 1 ? (
        <div className="flex items-center justify-between text-[10px] text-text-muted pt-1">
          <button
            type="button"
            disabled={lotPaged.clampedPage === 0}
            onClick={() => {
              setLotPage(Math.max(0, lotPaged.clampedPage - 1));
            }}
            className="px-2 py-0.5 rounded border border-line-2 disabled:opacity-40"
          >
            PREV
          </button>
          <span>
            LOT PAGE {lotPaged.clampedPage + 1}/{lotPaged.totalPages}
          </span>
          <button
            type="button"
            disabled={lotPaged.clampedPage >= lotPaged.totalPages - 1}
            onClick={() => {
              setLotPage(lotPaged.clampedPage + 1);
            }}
            className="px-2 py-0.5 rounded border border-line-2 disabled:opacity-40"
          >
            NEXT
          </button>
        </div>
      ) : null}
    </section>
  );
}

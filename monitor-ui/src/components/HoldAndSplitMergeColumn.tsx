import type { ReactElement } from "react";
import { Clock, ShieldAlert } from "lucide-react";
import {
  formatDurationMs,
  summarizeProvenanceAnchors,
} from "../protocol/monitorFormatters";
import type {
  BandwidthEncoding,
  BranchView,
  EquipmentAreaView,
  LotView,
  SplitMergeEdge,
  TimelineAxisMode,
} from "../protocol/readSideSchemas";
import type { MonitorUiState } from "../state/monitorStateMachine";
import { SplitMergeDrawer } from "./SplitMergeDrawer";

export interface HoldAndSplitMergeColumnProps {
  readonly ui: MonitorUiState;
  readonly lots: ReadonlyArray<LotView>;
  readonly areas: ReadonlyArray<EquipmentAreaView>;
  readonly selectedLot: LotView | undefined;
  readonly lotBranches: ReadonlyArray<BranchView>;
  readonly lotEdges: ReadonlyArray<SplitMergeEdge>;
  readonly referenceNowMillis: number;
  readonly onSelectLot: (originalLotId: string) => void;
  readonly onConfigureDrawer: (
    axis: TimelineAxisMode,
    encoding: BandwidthEncoding
  ) => void;
}

interface PendingReleaseEntry {
  readonly primaryHoldId: string;
  readonly lotId: string;
  readonly sourceNode: string;
  readonly targetNode: string;
  readonly pauseMs: number;
  readonly escalationState: "Normal" | "Remind15m" | "Escalated60m";
}

function escalationBadgeClass(state: PendingReleaseEntry["escalationState"]): string {
  switch (state) {
    case "Escalated60m":
      return "border-err-bd bg-err-bg text-err font-semibold";
    case "Remind15m":
      return "border-warn-bd bg-warn-bg text-warn font-semibold";
    case "Normal":
      return "border-line-2 bg-canvas text-text-secondary";
  }
}

/**
 * Column 3: Pending-Release Queue (sorted by pause duration, 15m/60m escalation NEVER auto-release)
 * + Multi-Hold Panel (Breakpoint vs Other holds + FutureHold & Containment 5/5 contract honesty)
 * + L1 Split/Merge Timeline Drawer.
 */
export function HoldAndSplitMergeColumn({
  ui,
  lots,
  areas,
  selectedLot,
  lotBranches,
  lotEdges,
  referenceNowMillis,
  onSelectLot,
  onConfigureDrawer,
}: HoldAndSplitMergeColumnProps): ReactElement {
  const pendingQueue: ReadonlyArray<PendingReleaseEntry> = lots
    .flatMap((lot) =>
      lot.pendingBreakpoints.map((bp) => ({
        primaryHoldId: bp.primaryHoldId,
        lotId: lot.originalLotId,
        sourceNode: bp.sourceNode,
        targetNode: bp.targetNode,
        pauseMs: Math.max(0, referenceNowMillis - bp.parkedAtMillis),
        escalationState: bp.escalationState,
      }))
    )
    .sort((a, b) => b.pauseMs - a.pauseMs);

  const breakpointHolds = lots.flatMap((lot) =>
    lot.activeHolds
      .filter((h) => h.isBreakpoint)
      .map((h) => ({ lotId: lot.originalLotId, hold: h }))
  );
  const otherHolds = lots.flatMap((lot) =>
    lot.activeHolds
      .filter((h) => !h.isBreakpoint)
      .map((h) => ({ lotId: lot.originalLotId, hold: h }))
  );
  const provenance = summarizeProvenanceAnchors(areas);

  return (
    <section
      data-testid="col-holds-splitmerge"
      className="flex flex-col gap-2.5 min-h-0 overflow-hidden bg-surface-1 border border-line-1 rounded p-3"
    >
      {/* Pending-Release Queue (15m/60m Escalation — NEVER AUTO-RELEASE) */}
      <div
        data-testid="pending-release-queue"
        className="p-2.5 rounded border border-line-1 bg-surface-2 flex flex-col gap-1.5 max-h-[20%] overflow-y-auto"
      >
        <div className="flex items-center justify-between text-xs border-b border-line-1 pb-1">
          <span className="font-semibold text-text-primary flex items-center gap-1.5">
            <Clock className="w-3.5 h-3.5 text-warn" />
            PENDING-RELEASE QUEUE ({pendingQueue.length})
          </span>
          <span className="text-[10px] text-warn">15m/60m ESCALATE · NEVER AUTO-RELEASE</span>
        </div>

        {pendingQueue.map((entry) => (
          <button
            key={`${entry.lotId}-${entry.primaryHoldId}`}
            type="button"
            onClick={() => {
              onSelectLot(entry.lotId);
            }}
            className="w-full flex items-center justify-between text-[11px] px-2 py-1 rounded bg-canvas border border-line-1 hover:border-info"
          >
            <span className="font-semibold text-text-primary">{entry.lotId}</span>
            <span className="text-text-secondary">
              {entry.sourceNode} → {entry.targetNode}
            </span>
            <span
              className={`px-1.5 py-0.5 rounded border text-[10px] ${escalationBadgeClass(
                entry.escalationState
              )}`}
            >
              {formatDurationMs(entry.pauseMs)} · {entry.escalationState}
            </span>
          </button>
        ))}

        {pendingQueue.length === 0 ? (
          <div className="text-[11px] text-text-muted">No lots waiting for breakpoint release.</div>
        ) : null}
      </div>

      {/* Multi-Hold Panel + Contract Honesty Annotations */}
      <div
        data-testid="multi-hold-panel"
        className="p-2.5 rounded border border-line-1 bg-surface-2 flex flex-col gap-1.5 max-h-[28%] overflow-y-auto"
      >
        <div className="flex items-center justify-between text-xs border-b border-line-1 pb-1">
          <span className="font-semibold text-text-primary flex items-center gap-1.5">
            <ShieldAlert className="w-3.5 h-3.5 text-err" />
            MULTI-HOLD PANEL
          </span>
          <span className="text-[10px] text-text-muted">
            {breakpointHolds.length + otherHolds.length} TOTAL
          </span>
        </div>

        <div className="text-[10px] text-bp font-semibold">
          BREAKPOINT HOLDS ({breakpointHolds.length})
        </div>
        {breakpointHolds.map((row) => (
          <div
            key={`${row.lotId}-${row.hold.holdId}`}
            className="flex items-center justify-between text-[10px] px-2 py-1 rounded bg-bp-bg border border-bp-bd text-bp"
          >
            <span>
              {row.lotId} · {row.hold.holdId}
            </span>
            <span>
              {row.hold.reasonCode} · {row.hold.judgeId} {row.hold.ruleVersion}
            </span>
          </div>
        ))}

        <div className="text-[10px] text-err font-semibold pt-1">
          OTHER HOLDS ({otherHolds.length})
        </div>
        {otherHolds.map((row) => (
          <div
            key={`${row.lotId}-${row.hold.holdId}`}
            className="flex items-center justify-between text-[10px] px-2 py-1 rounded bg-err-bg border border-err-bd text-err"
          >
            <span>
              {row.lotId} · {row.hold.holdId}
            </span>
            <span>
              {row.hold.reasonCode} · {row.hold.judgeId} {row.hold.ruleVersion}
            </span>
          </div>
        ))}

        <div className="text-[10px] text-text-secondary border-t border-line-1 pt-1.5 flex flex-col gap-0.5">
          <span>Clearing one hold does not release a lot while other holds or AWAIT_TKN remain.</span>
          <span data-testid="contract-future-hold" className="text-text-muted">
            FUTURE-HOLD: CONTRACT RESERVED (engine not implemented)
          </span>
          <span data-testid="contract-containment-anchors" className="text-ok">
            CONTAINMENT ANCHORS (equipment/area/EAB/entered/departed):{" "}
            {provenance.unitsWithCompleteFiveAnchors}/{provenance.totalUnits} UNITS 5/5 PRESENT
          </span>
        </div>
      </div>

      {/* L1 Split/Merge Timeline Drawer */}
      <SplitMergeDrawer
        ui={ui}
        selectedLot={selectedLot}
        lotBranches={lotBranches}
        lotEdges={lotEdges}
        onConfigureDrawer={onConfigureDrawer}
      />
    </section>
  );
}

import { useMemo, useState, type ReactElement } from "react";
import { Search } from "lucide-react";
import { formatUtcTime, paginateSlice } from "../protocol/monitorFormatters";
import type { TimelineLane, TimelineView } from "../protocol/readSideSchemas";

export interface TimelineDrawerProps {
  readonly entries: ReadonlyArray<TimelineView>;
}

const TIMELINE_PAGE_SIZE = 12;
const CANONICAL_LANES: ReadonlyArray<TimelineLane> = ["PHYSICAL", "JUDGMENT", "CONTROL"];

function laneBadgeClass(lane: TimelineLane): string {
  switch (lane) {
    case "PHYSICAL":
      return "text-info border-info-bd bg-info-bg";
    case "JUDGMENT":
      return "text-bp border-bp-bd bg-bp-bg";
    case "CONTROL":
      return "text-warn border-warn-bd bg-warn-bg";
  }
}

/**
 * Bottom 3-Lane Event Timeline Drawer (`PHYSICAL` / `JUDGMENT` / `CONTROL`)
 * with correlationId / aggregateId search & pagination (Missing-1).
 */
export function TimelineDrawer({ entries }: TimelineDrawerProps): ReactElement {
  const [filterText, setFilterText] = useState("");
  const [page, setPage] = useState(0);

  const filtered = useMemo(() => {
    const q = filterText.trim().toLowerCase();
    const matched =
      q.length === 0
        ? [...entries]
        : entries.filter(
            (e) =>
              e.correlationId.toLowerCase().includes(q) ||
              e.aggregateId.toLowerCase().includes(q) ||
              e.eventType.toLowerCase().includes(q)
          );
    return matched.sort((a, b) => b.globalSeq - a.globalSeq);
  }, [entries, filterText]);

  const paged = paginateSlice(filtered, page, TIMELINE_PAGE_SIZE);

  return (
    <footer
      data-testid="timeline-drawer"
      className="h-[175px] shrink-0 border-t border-line-2 bg-surface-1 px-4 py-2 flex flex-col gap-1.5 overflow-hidden"
    >
      <div className="flex items-center justify-between gap-3 text-xs">
        <span className="font-semibold tracking-wider text-text-primary">
          EVENT TIMELINE DRAWER (3 CANONICAL LANES · {filtered.length} EVENTS)
        </span>
        <div className="flex items-center gap-2">
          <div className="relative">
            <Search className="w-3 h-3 text-text-muted absolute left-2 top-1.5" />
            <input
              type="text"
              data-testid="input-timeline-filter"
              value={filterText}
              onChange={(e) => {
                setFilterText(e.target.value);
                setPage(0);
              }}
              placeholder="Filter correlationId / aggregateId..."
              className="pl-7 pr-2 py-0.5 rounded bg-canvas border border-line-2 text-[11px] text-text-primary w-64"
            />
          </div>
          {paged.totalPages > 1 ? (
            <div className="flex items-center gap-1 text-[10px] text-text-muted">
              <button
                type="button"
                disabled={paged.clampedPage === 0}
                onClick={() => {
                  setPage(Math.max(0, paged.clampedPage - 1));
                }}
                className="px-1.5 py-0.5 rounded border border-line-2 disabled:opacity-40"
              >
                PREV
              </button>
              <span>
                {paged.clampedPage + 1}/{paged.totalPages}
              </span>
              <button
                type="button"
                disabled={paged.clampedPage >= paged.totalPages - 1}
                onClick={() => {
                  setPage(paged.clampedPage + 1);
                }}
                className="px-1.5 py-0.5 rounded border border-line-2 disabled:opacity-40"
              >
                NEXT
              </button>
            </div>
          ) : null}
        </div>
      </div>

      <div className="flex-1 flex flex-col gap-1 overflow-y-auto">
        {CANONICAL_LANES.map((lane) => {
          const laneEntries = paged.slice.filter((e) => e.lane === lane);
          return (
            <div
              key={lane}
              data-testid={`timeline-lane-${lane}`}
              className="flex items-center gap-2 text-[11px] bg-canvas border border-line-1 rounded px-2 py-1 overflow-x-auto whitespace-nowrap"
            >
              <span
                className={`px-2 py-0.5 rounded border text-[10px] font-bold w-24 text-center shrink-0 ${laneBadgeClass(
                  lane
                )}`}
              >
                {lane}
              </span>
              {laneEntries.length === 0 ? (
                <span className="text-text-muted text-[10px]">— no events in window —</span>
              ) : (
                laneEntries.map((ev) => (
                  <span
                    key={`${ev.globalSeq}-${ev.eventType}`}
                    className="text-text-secondary text-[10px] px-1.5 py-0.5 rounded bg-surface-2 border border-line-1"
                  >
                    [{formatUtcTime(ev.occurredAtMillis)} #{ev.globalSeq}]{" "}
                    <strong className="text-text-primary">{ev.aggregateId}</strong> {ev.summary}
                  </span>
                ))
              )}
            </div>
          );
        })}
      </div>
    </footer>
  );
}

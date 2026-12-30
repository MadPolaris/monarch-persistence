import { MonitorStatusLabels, MonitorThresholds } from "./monitorConstants";
import type { EquipmentAreaView, LotView } from "./readSideSchemas";

/**
 * Pure deterministic display formatters and view-level aggregation helpers (R-30).
 * Never calls `Date.now()`; timestamps are passed explicitly from snapshot/view metadata.
 */

const MS_PER_SECOND = 1000;
const SECONDS_PER_MINUTE = 60;
const MINUTES_PER_HOUR = 60;
const PAD_TWO = 2;

export function formatUtcTime(epochMillis: number): string {
  if (epochMillis <= 0) {
    return "--:--:--";
  }
  const d = new Date(epochMillis);
  const hh = String(d.getUTCHours()).padStart(PAD_TWO, "0");
  const mm = String(d.getUTCMinutes()).padStart(PAD_TWO, "0");
  const ss = String(d.getUTCSeconds()).padStart(PAD_TWO, "0");
  return `${hh}:${mm}:${ss}`;
}

/** UX-1 explicit timezone timestamp formatter (`HH:mm:ss UTC`). */
export function formatUtcTimeWithTz(epochMillis: number): string {
  if (epochMillis <= 0) {
    return "--:--:-- UTC";
  }
  return `${formatUtcTime(epochMillis)} UTC`;
}

export function formatDurationMs(durationMillis: number): string {
  const safeMs = Math.max(0, durationMillis);
  const totalSec = Math.floor(safeMs / MS_PER_SECOND);
  const hours = Math.floor(totalSec / (SECONDS_PER_MINUTE * MINUTES_PER_HOUR));
  const mins = Math.floor((totalSec % (SECONDS_PER_MINUTE * MINUTES_PER_HOUR)) / SECONDS_PER_MINUTE);
  const secs = totalSec % SECONDS_PER_MINUTE;
  const hh = String(hours).padStart(PAD_TWO, "0");
  const mm = String(mins).padStart(PAD_TWO, "0");
  const ss = String(secs).padStart(PAD_TWO, "0");
  return `${hh}:${mm}:${ss}`;
}

export function formatNumber(n: number): string {
  return n.toLocaleString("en-US");
}

export function computeLotIsAbnormal(lot: LotView): boolean {
  return (
    lot.activeHolds.length > 0 ||
    lot.pendingBreakpoints.length > 0 ||
    lot.awaitingToken ||
    lot.counters.failedItems > 0 ||
    lot.counters.uncertainItems > 0
  );
}

export function computeAreaIsAbnormal(area: EquipmentAreaView): boolean {
  const hasAlertUnit = area.units.some(
    (u) => u.heartbeatLost || u.verificationRequired || u.keepAliveAlert || u.pendingOutboxCount > 0
  );
  const nearFull =
    area.maxItems > 0 &&
    (area.allocatedItems * MonitorThresholds.PercentScale) / area.maxItems >=
      MonitorThresholds.AreaNearFullPct;
  return (
    hasAlertUnit ||
    nearFull ||
    area.queuedItems > 0 ||
    area.maintenanceMode === MonitorStatusLabels.MaintenanceDraining
  );
}

export interface ProvenanceAuditSummary {
  readonly unitsWithAnchor: number;
  readonly unitsWithCompleteFiveAnchors: number;
  readonly totalUnits: number;
}

export function summarizeProvenanceAnchors(
  areas: ReadonlyArray<EquipmentAreaView>
): ProvenanceAuditSummary {
  return areas.reduce<ProvenanceAuditSummary>(
    (acc, area) =>
      area.units.reduce<ProvenanceAuditSummary>((inner, unit) => {
        const anchor = unit.lastProvenanceAnchor;
        if (anchor === undefined) {
          return { ...inner, totalUnits: inner.totalUnits + 1 };
        }
        const hasAllFive =
          anchor.equipmentId.length > 0 &&
          anchor.areaId.length > 0 &&
          anchor.equipmentAreaBatchId.length > 0 &&
          anchor.enteredAtMillis > 0 &&
          anchor.departedAtMillis !== undefined &&
          anchor.departedAtMillis >= anchor.enteredAtMillis;
        return {
          totalUnits: inner.totalUnits + 1,
          unitsWithAnchor: inner.unitsWithAnchor + 1,
          unitsWithCompleteFiveAnchors:
            inner.unitsWithCompleteFiveAnchors + (hasAllFive ? 1 : 0),
        };
      }, acc),
    { unitsWithAnchor: 0, unitsWithCompleteFiveAnchors: 0, totalUnits: 0 }
  );
}

export function paginateSlice<T>(
  items: ReadonlyArray<T>,
  pageIndex: number,
  pageSize: number
): { readonly slice: ReadonlyArray<T>; readonly totalPages: number; readonly clampedPage: number } {
  const safeSize = Math.max(1, pageSize);
  const totalPages = Math.max(1, Math.ceil(items.length / safeSize));
  const clampedPage = Math.min(Math.max(0, pageIndex), totalPages - 1);
  const start = clampedPage * safeSize;
  return {
    slice: items.slice(start, start + safeSize),
    totalPages,
    clampedPage,
  };
}

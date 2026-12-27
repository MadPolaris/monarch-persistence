import { useMemo, useState, type ReactElement } from "react";
import { Activity, Cpu, Filter, Radio } from "lucide-react";
import {
  computeAreaIsAbnormal,
  formatNumber,
  formatUtcTime,
} from "../protocol/monitorFormatters";
import { deriveAreaMetrics } from "../protocol/readSideApiSchemas";
import type { EquipmentAreaView, EquipmentUnitRow } from "../protocol/readSideSchemas";

export interface EquipmentAreasPanelProps {
  readonly areas: ReadonlyArray<EquipmentAreaView>;
  readonly selectedAreaId: string | undefined;
  readonly onSelectArea: (areaId: string | undefined) => void;
}

function AreaCard({
  area,
  selected,
  onSelect,
}: {
  readonly area: EquipmentAreaView;
  readonly selected: boolean;
  readonly onSelect: () => void;
}): ReactElement {
  const m = deriveAreaMetrics(area);
  const capPct =
    area.maxItems <= 0 ? 0 : Math.round((area.allocatedItems * 100) / area.maxItems);
  // Must-Fix 4: strictly filter itemCount > 0 (zero-item PB never rendered!)
  const positiveQueuedBatches = area.queuedBatches.filter((qb) => qb.itemCount > 0);

  return (
    <button
      type="button"
      data-testid={`area-card-${area.areaId}`}
      onClick={onSelect}
      className={`text-left p-2 rounded border transition-colors ${
        selected
          ? "border-info bg-surface-3"
          : m.alertUnits > 0
            ? "border-err-bd bg-err-bg"
            : "border-line-1 bg-canvas hover:border-line-2"
      }`}
    >
      <div className="flex items-center justify-between text-[11px]">
        <span className="font-bold text-text-primary">{area.areaId}</span>
        <span className="text-[10px] text-info">
          CAP {formatNumber(area.allocatedItems)}/{formatNumber(area.maxItems)} ({capPct}%)
        </span>
      </div>
      <div className="text-[10px] text-text-secondary mt-1">
        LOADED {formatNumber(area.inFlightItems)} + QUEUED {formatNumber(area.queuedItems)} ={" "}
        {formatNumber(area.allocatedItems)}
      </div>
      <div className="text-[10px] text-text-muted mt-0.5 flex items-center justify-between">
        <span data-testid={`area-dev-${area.areaId}`}>
          DEV {m.totalUnits} (AVAIL {m.availableUnits} · BUSY {m.busyUnits} · FLT {m.alertUnits})
        </span>
        <span data-testid={`area-waitrate-${area.areaId}`} className="text-warn font-semibold">
          WAIT RATE {m.waitRatePct}%
        </span>
      </div>
      <div className="text-[9px] text-text-muted mt-0.5 truncate">
        BATCH QTY:{" "}
        {positiveQueuedBatches.length === 0
          ? "NONE"
          : positiveQueuedBatches
              .map((qb) => `${qb.processBatchId} ${formatNumber(qb.itemCount)}`)
              .join(" · ")}
      </div>
    </button>
  );
}

function DeviceProvenanceSpan({ unit }: { readonly unit: EquipmentUnitRow }): ReactElement | null {
  const anchor = unit.lastProvenanceAnchor;
  if (anchor === undefined) {
    return null;
  }
  const dep = anchor.departedAtMillis === undefined ? "--" : formatUtcTime(anchor.departedAtMillis);
  return (
    <span className="text-text-muted">
      IN {formatUtcTime(anchor.enteredAtMillis)} · DEP {dep}
    </span>
  );
}

function DeviceAlertsBanner({ unit }: { readonly unit: EquipmentUnitRow }): ReactElement | null {
  const hasAlert = unit.heartbeatLost || unit.verificationRequired || unit.keepAliveAlert;
  if (!hasAlert) {
    return null;
  }
  return (
    <div className="flex items-center gap-1.5 text-err font-semibold">
      {unit.heartbeatLost ? <span>HB_LOST ({unit.heartbeatLostReason ?? "TIMEOUT"})</span> : null}
      {unit.verificationRequired ? (
        <span>VERIF_REQ ({unit.verificationReason ?? "HOLD"})</span>
      ) : null}
      {unit.keepAliveAlert ? <span>DANGEROUS_KEEP_ALIVE</span> : null}
    </div>
  );
}

function DeviceRow({ unit }: { readonly unit: EquipmentUnitRow }): ReactElement {
  const hasAlert = unit.heartbeatLost || unit.verificationRequired || unit.keepAliveAlert;
  return (
    <div
      data-testid={`device-row-${unit.equipmentId}`}
      className={`p-2 rounded border text-[10px] flex flex-col gap-1 ${
        hasAlert ? "border-err-bd bg-err-bg" : "border-line-1 bg-canvas"
      }`}
    >
      <div className="flex items-center justify-between gap-1">
        <span className="font-bold text-text-primary">
          {unit.equipmentId} ({unit.areaId})
        </span>
        <div className="flex items-center gap-1">
          <span className="px-1.5 py-0.5 rounded border border-info-bd bg-info-bg text-info font-semibold">
            {unit.executionState}
          </span>
          <span className="px-1.5 py-0.5 rounded border border-bp-bd bg-bp-bg text-bp font-semibold">
            {unit.occupancyPhase}
          </span>
        </div>
      </div>

      <div className="flex items-center justify-between text-text-secondary">
        <span>
          EAB {unit.activeAreaBatchId ?? "--"} · EP {unit.taskRunEpoch} · OUTBOX{" "}
          {unit.pendingOutboxCount}
        </span>
        <DeviceProvenanceSpan unit={unit} />
      </div>

      <DeviceAlertsBanner unit={unit} />
    </div>
  );
}

/**
 * Column 4a: Dynamic N Equipment Areas (NEVER hardcoded to 12) + Single-Source DEV counts (Must-Fix 3)
 * + Positive BATCH QTY (Must-Fix 4) + ONLY-ABNORMAL filter + Dual-Badge Devices + FDC P2 Placeholder
 * + FeedbackAck Outbox non-blocking banner.
 */
export function EquipmentAreasPanel({
  areas,
  selectedAreaId,
  onSelectArea,
}: EquipmentAreasPanelProps): ReactElement {
  const [onlyAbnormal, setOnlyAbnormal] = useState(false);

  const visibleAreas = useMemo(
    () => (onlyAbnormal ? areas.filter(computeAreaIsAbnormal) : areas),
    [areas, onlyAbnormal]
  );

  // Must-Fix 3: single-source total units across ALL registered areas
  const totalUnitsAll = areas.reduce((acc, a) => acc + deriveAreaMetrics(a).totalUnits, 0);
  const displayedUnits = useMemo(() => {
    const scoped =
      selectedAreaId === undefined
        ? visibleAreas
        : visibleAreas.filter((a) => a.areaId === selectedAreaId);
    return scoped.flatMap((a) => a.units);
  }, [visibleAreas, selectedAreaId]);

  const totalPendingOutbox = areas.reduce(
    (acc, a) => acc + a.units.reduce((uAcc, u) => uAcc + u.pendingOutboxCount, 0),
    0
  );

  return (
    <div
      data-testid="equipment-areas-panel"
      className="flex flex-col gap-2 p-3 rounded border border-line-1 bg-surface-2 overflow-hidden"
    >
      {/* Dynamic Header + ONLY-ABNORMAL Filter */}
      <div className="flex items-center justify-between gap-2 border-b border-line-1 pb-1 text-xs">
        <span className="font-semibold text-text-primary flex items-center gap-1.5">
          <Cpu className="w-3.5 h-3.5 text-info" />
          EQUIPMENT AREAS & DEVICES
        </span>
        <div className="flex items-center gap-2 text-[10px]">
          <button
            type="button"
            data-testid="btn-only-abnormal-areas"
            onClick={() => {
              setOnlyAbnormal((prev) => !prev);
            }}
            className={`px-2 py-0.5 rounded border flex items-center gap-1 ${
              onlyAbnormal
                ? "border-warn-bd bg-warn-bg text-warn font-semibold"
                : "border-line-2 bg-canvas text-text-secondary"
            }`}
          >
            <Filter className="w-3 h-3" />
            ONLY-ABNORMAL
          </button>
          <span data-testid="areas-dev-header-count" className="text-text-secondary">
            {areas.length} AREAS / {totalUnitsAll} DEV
          </span>
        </div>
      </div>

      {/* Dynamic Area Grid (adapts cleanly to 3, 6, 12, or N areas) */}
      <div className="grid grid-cols-3 gap-1.5 max-h-[260px] overflow-y-auto pr-1">
        {visibleAreas.map((area) => (
          <AreaCard
            key={area.areaId}
            area={area}
            selected={selectedAreaId === area.areaId}
            onSelect={() => {
              onSelectArea(selectedAreaId === area.areaId ? undefined : area.areaId);
            }}
          />
        ))}
        {visibleAreas.length === 0 ? (
          <div className="col-span-3 text-xs text-text-muted p-3 text-center border border-dashed border-line-1 rounded">
            No equipment areas matching filter.
          </div>
        ) : null}
      </div>

      {/* Devices Grid (10-state Exec x 4-phase Occupancy) */}
      <div className="grid grid-cols-2 gap-1.5 max-h-[210px] overflow-y-auto pr-1">
        {displayedUnits.map((unit) => (
          <DeviceRow key={`${unit.areaId}-${unit.equipmentId}`} unit={unit} />
        ))}
      </div>

      {/* FeedbackAck Outbox & FDC P2 Placeholder */}
      <div className="grid grid-cols-2 gap-2 text-[10px] pt-1 border-t border-line-1">
        <div
          data-testid="feedback-outbox-banner"
          className="px-2 py-1.5 rounded bg-canvas border border-line-2 flex items-center justify-between"
        >
          <span className="text-text-primary font-semibold flex items-center gap-1">
            <Radio className="w-3 h-3 text-info" />
            ACK OUTBOX: {totalPendingOutbox} PENDING
          </span>
          <span className="text-ok">ACK DOES NOT BLOCK DEVICE OR NEXT BATCH</span>
        </div>

        <div
          data-testid="fdc-p2-placeholder"
          className="px-2 py-1.5 rounded bg-canvas border border-line-2 flex items-center justify-between"
        >
          <span className="text-info font-semibold flex items-center gap-1">
            <Activity className="w-3 h-3" />
            FDC HEARTBEAT CHANNEL (P1)
          </span>
          <span className="text-text-muted">HIGH-FREQ CURVES DEFERRED TO P2</span>
        </div>
      </div>
    </div>
  );
}

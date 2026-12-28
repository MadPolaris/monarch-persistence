import { useMemo, useState, type ReactElement } from "react";
import { Activity, Cpu, Filter, Radio, ShieldAlert, Wrench } from "lucide-react";
import { MonitorStatusLabels } from "../protocol/monitorConstants";
import {
  computeAreaIsAbnormal,
  formatNumber,
  formatUtcTime,
} from "../protocol/monitorFormatters";
import { deriveAreaMetrics } from "../protocol/readSideApiSchemas";
import type {
  EquipmentAreaView,
  EquipmentUnitRow,
  VerificationResolution,
} from "../protocol/readSideSchemas";
import {
  isUnitCapableForAction,
  isUnitStateEligibleForAction,
  type EquipmentControlActionKind,
  type MonitorUiState,
} from "../state/monitorStateMachine";

export interface EquipmentControlDispatchRequest {
  readonly equipActionKind: EquipmentControlActionKind;
  readonly operatorId: string;
  readonly reason: string;
  readonly areaId: string;
  readonly equipmentId?: string;
  readonly resolution?: VerificationResolution;
}

export interface EquipmentAreasPanelProps {
  readonly ui: MonitorUiState;
  readonly areas: ReadonlyArray<EquipmentAreaView>;
  readonly selectedAreaId: string | undefined;
  readonly onSelectArea: (areaId: string | undefined) => void;
  readonly onSubmitEquipmentControl: (req: EquipmentControlDispatchRequest) => void;
}

function AreaMaintenanceBadge({
  area,
  safeForPatch,
}: {
  readonly area: EquipmentAreaView;
  readonly safeForPatch: boolean;
}): ReactElement {
  if (safeForPatch) {
    return (
      <span
        data-testid={`area-safe-for-patch-${area.areaId}`}
        className="px-1.5 py-0.5 rounded border border-ok-bd bg-ok-bg text-ok font-bold text-[9px]"
      >
        DRAINED · SAFE_FOR_PATCH
      </span>
    );
  }
  if (area.maintenanceMode === MonitorStatusLabels.MaintenanceDraining) {
    return (
      <span
        data-testid={`area-maint-${area.areaId}`}
        className="px-1.5 py-0.5 rounded border border-warn-bd bg-warn-bg text-warn font-bold text-[9px]"
      >
        DRAINING
      </span>
    );
  }
  return (
    <span
      data-testid={`area-maint-${area.areaId}`}
      className="px-1 py-0.5 rounded border border-line-2 bg-surface-2 text-text-muted text-[9px]"
    >
      NORMAL
    </span>
  );
}

function AreaCard({
  area,
  selected,
  controlEnabled,
  onSelect,
  onDrainOrResume,
}: {
  readonly area: EquipmentAreaView;
  readonly selected: boolean;
  readonly controlEnabled: boolean;
  readonly onSelect: () => void;
  readonly onDrainOrResume: (kind: "DrainArea" | "ResumeArea") => void;
}): ReactElement {
  const m = deriveAreaMetrics(area);
  const capPct =
    area.maxItems <= 0 ? 0 : Math.round((area.allocatedItems * 100) / area.maxItems);
  // Must-Fix 4: strictly filter itemCount > 0 (zero-item PB never rendered!)
  const positiveQueuedBatches = area.queuedBatches.filter((qb) => qb.itemCount > 0);
  const isDraining = area.maintenanceMode === MonitorStatusLabels.MaintenanceDraining;

  return (
    <div
      className={`p-2 rounded border transition-colors flex flex-col gap-1 ${
        selected
          ? "border-info bg-surface-3"
          : m.alertUnits > 0
            ? "border-err-bd bg-err-bg"
            : isDraining
              ? "border-warn-bd bg-warn-bg"
              : "border-line-1 bg-canvas hover:border-line-2"
      }`}
    >
      <button
        type="button"
        data-testid={`area-card-${area.areaId}`}
        onClick={onSelect}
        className="text-left w-full"
      >
        <div className="flex items-center justify-between gap-1 text-[11px]">
          <span className="font-bold text-text-primary">{area.areaId}</span>
          <AreaMaintenanceBadge area={area} safeForPatch={m.safeForPatch} />
        </div>
        <div className="text-[10px] text-info mt-0.5">
          CAP {formatNumber(area.allocatedItems)}/{formatNumber(area.maxItems)} ({capPct}%)
        </div>
        <div className="text-[10px] text-text-secondary mt-0.5">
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

      {controlEnabled ? (
        <div className="flex items-center justify-between gap-1 pt-1 border-t border-line-1">
          <span className="text-[9px] text-text-muted truncate">
            {area.maintenanceReason ?? "PLANNED MAINT"}
          </span>
          {isDraining ? (
            <button
              type="button"
              data-testid={`btn-area-resume-${area.areaId}`}
              onClick={() => {
                onDrainOrResume("ResumeArea");
              }}
              className="px-1.5 py-0.5 rounded border border-ok-bd bg-ok-bg text-ok font-semibold text-[9px] hover:opacity-90 shrink-0"
            >
              RESUME AREA
            </button>
          ) : (
            <button
              type="button"
              data-testid={`btn-area-drain-${area.areaId}`}
              onClick={() => {
                onDrainOrResume("DrainArea");
              }}
              className="px-1.5 py-0.5 rounded border border-warn-bd bg-warn-bg text-warn font-semibold text-[9px] hover:opacity-90 shrink-0"
            >
              DRAIN AREA
            </button>
          )}
        </div>
      ) : null}
    </div>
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

interface UnitActionButtonSpec {
  readonly kind: EquipmentControlActionKind;
  readonly label: string;
  readonly testId: string;
  readonly styleClass: string;
}

function DeviceControlActions({
  unit,
  onUnitAction,
  onResolveVerification,
}: {
  readonly unit: EquipmentUnitRow;
  readonly onUnitAction: (kind: EquipmentControlActionKind) => void;
  readonly onResolveVerification: (resolution: VerificationResolution) => void;
}): ReactElement {
  // ZERO manual EquipmentStart button (owned strictly by orchestration per EARS UI_EQ_FORBID_MANUAL_START)
  const lifecycleButtons: ReadonlyArray<UnitActionButtonSpec> = [
    {
      kind: "EquipmentPause",
      label: "PAUSE",
      testId: `btn-eq-pause-${unit.equipmentId}`,
      styleClass: "border-warn-bd bg-warn-bg text-warn",
    },
    {
      kind: "EquipmentResume",
      label: "RESUME",
      testId: `btn-eq-resume-${unit.equipmentId}`,
      styleClass: "border-ok-bd bg-ok-bg text-ok",
    },
    {
      kind: "EquipmentGracefulStop",
      label: "GRACEFUL STOP",
      testId: `btn-eq-gstop-${unit.equipmentId}`,
      styleClass: "border-info-bd bg-info-bg text-info",
    },
    {
      kind: "EquipmentAbort",
      label: "ABORT",
      testId: `btn-eq-abort-${unit.equipmentId}`,
      styleClass: "border-err-bd bg-err-bg text-err",
    },
  ];
  const canVerifyNotStarted = isUnitStateEligibleForAction(
    unit,
    "EquipmentResolveVerification",
    MonitorStatusLabels.VerificationConfirmedNotStarted
  );
  const canVerifyStoppedUnload = isUnitStateEligibleForAction(
    unit,
    "EquipmentResolveVerification",
    MonitorStatusLabels.VerificationConfirmedStoppedAwaitingUnload
  );

  return (
    <div
      data-testid={`device-controls-${unit.equipmentId}`}
      className="flex flex-wrap items-center gap-1 pt-1 border-t border-line-1"
    >
      {lifecycleButtons.map((btn) => {
        const capable = isUnitCapableForAction(unit, btn.kind);
        const eligible = isUnitStateEligibleForAction(unit, btn.kind);
        const enabled = capable && eligible;
        return (
          <button
            key={btn.kind}
            type="button"
            data-testid={btn.testId}
            disabled={!enabled}
            title={
              !capable
                ? `Capability not supported by ${unit.equipmentId}`
                : !eligible
                  ? `Ineligible in ${unit.executionState}`
                  : btn.label
            }
            onClick={() => {
              onUnitAction(btn.kind);
            }}
            className={`px-1.5 py-0.5 rounded border font-semibold text-[9px] ${
              enabled
                ? `${btn.styleClass} hover:opacity-90`
                : "border-line-1 bg-surface-2 text-text-muted opacity-50 cursor-not-allowed"
            }`}
          >
            {btn.label}
          </button>
        );
      })}
      {canVerifyNotStarted ? (
        <button
          type="button"
          data-testid={`btn-eq-verif-not-started-${unit.equipmentId}`}
          onClick={() => {
            onResolveVerification(MonitorStatusLabels.VerificationConfirmedNotStarted);
          }}
          className="px-1.5 py-0.5 rounded border border-ok-bd bg-ok-bg text-ok font-semibold text-[9px] hover:opacity-90"
        >
          VERIFY: NOT_STARTED
        </button>
      ) : null}
      {canVerifyStoppedUnload ? (
        <button
          type="button"
          data-testid={`btn-eq-verif-stopped-${unit.equipmentId}`}
          onClick={() => {
            onResolveVerification(MonitorStatusLabels.VerificationConfirmedStoppedAwaitingUnload);
          }}
          className="px-1.5 py-0.5 rounded border border-warn-bd bg-warn-bg text-warn font-semibold text-[9px] hover:opacity-90"
        >
          VERIFY: STOPPED_UNLOAD
        </button>
      ) : null}
    </div>
  );
}

function DeviceRow({
  unit,
  controlEnabled,
  onUnitAction,
  onResolveVerification,
}: {
  readonly unit: EquipmentUnitRow;
  readonly controlEnabled: boolean;
  readonly onUnitAction: (kind: EquipmentControlActionKind) => void;
  readonly onResolveVerification: (resolution: VerificationResolution) => void;
}): ReactElement {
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

      {controlEnabled ? (
        <DeviceControlActions
          unit={unit}
          onUnitAction={onUnitAction}
          onResolveVerification={onResolveVerification}
        />
      ) : null}
    </div>
  );
}

/**
 * Column 4a: Dynamic N Equipment Areas + Single-Source DEV counts (Must-Fix 3)
 * + Positive BATCH QTY (Must-Fix 4) + Planned Maintenance (`DRAIN`/`RESUME`/`SAFE_FOR_PATCH`)
 * + Capability/State-Gated Single-Equipment Controls (`Pause`/`Resume`/`GracefulStop`/`Abort`/`ResolveVerification`,
 * zero manual `EquipmentStart`) + FeedbackAck Outbox & FDC P2 Placeholder.
 */
export function EquipmentAreasPanel({
  ui,
  areas,
  selectedAreaId,
  onSelectArea,
  onSubmitEquipmentControl,
}: EquipmentAreasPanelProps): ReactElement {
  const [onlyAbnormal, setOnlyAbnormal] = useState(false);
  const [operatorId, setOperatorId] = useState("");
  const [reason, setReason] = useState("");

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

  const dispatchAreaAction = (areaId: string, kind: "DrainArea" | "ResumeArea"): void => {
    onSubmitEquipmentControl({
      equipActionKind: kind,
      operatorId: operatorId.trim(),
      reason: reason.trim(),
      areaId,
    });
  };

  const dispatchUnitAction = (
    unit: EquipmentUnitRow,
    kind: EquipmentControlActionKind,
    resolution?: VerificationResolution
  ): void => {
    onSubmitEquipmentControl({
      equipActionKind: kind,
      operatorId: operatorId.trim(),
      reason: reason.trim(),
      areaId: unit.areaId,
      equipmentId: unit.equipmentId,
      ...(resolution === undefined ? {} : { resolution }),
    });
  };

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

      {/* Audited Operator & Reason Bar (visible strictly when CONTROL ARMED) */}
      {ui.controlChannelEnabled ? (
        <div
          data-testid="equipment-control-audit-bar"
          className="flex items-center gap-1.5 px-2 py-1 rounded border border-warn-bd bg-warn-bg text-[10px]"
        >
          <Wrench className="w-3 h-3 text-warn shrink-0" />
          <input
            type="text"
            data-testid="equip-ctrl-operator"
            value={operatorId}
            onChange={(e) => {
              setOperatorId(e.target.value);
            }}
            placeholder="operatorId (required)"
            className="w-32 px-1.5 py-0.5 rounded border border-line-2 bg-canvas text-text-primary"
          />
          <input
            type="text"
            data-testid="equip-ctrl-reason"
            value={reason}
            onChange={(e) => {
              setReason(e.target.value);
            }}
            placeholder="audit reason (required)"
            className="flex-1 px-1.5 py-0.5 rounded border border-line-2 bg-canvas text-text-primary"
          />
          <span className="text-[9px] text-text-muted flex items-center gap-1 shrink-0">
            <ShieldAlert className="w-3 h-3 text-warn" />
            NO MANUAL START
          </span>
        </div>
      ) : null}

      {/* Dynamic Area Grid (adapts cleanly to 3, 6, 12, or N areas) */}
      <div className="grid grid-cols-3 gap-1.5 max-h-[260px] overflow-y-auto pr-1">
        {visibleAreas.map((area) => (
          <AreaCard
            key={area.areaId}
            area={area}
            selected={selectedAreaId === area.areaId}
            controlEnabled={ui.controlChannelEnabled}
            onSelect={() => {
              onSelectArea(selectedAreaId === area.areaId ? undefined : area.areaId);
            }}
            onDrainOrResume={(kind) => {
              dispatchAreaAction(area.areaId, kind);
            }}
          />
        ))}
        {visibleAreas.length === 0 ? (
          <div className="col-span-3 text-xs text-text-muted p-3 text-center border border-dashed border-line-1 rounded">
            No equipment areas matching filter.
          </div>
        ) : null}
      </div>

      {/* Devices Grid (10-state Exec x 4-phase Occupancy + Capability-Gated Controls) */}
      <div className="grid grid-cols-2 gap-1.5 max-h-[220px] overflow-y-auto pr-1">
        {displayedUnits.map((unit) => (
          <DeviceRow
            key={`${unit.areaId}-${unit.equipmentId}`}
            unit={unit}
            controlEnabled={ui.controlChannelEnabled}
            onUnitAction={(kind) => {
              dispatchUnitAction(unit, kind);
            }}
            onResolveVerification={(res) => {
              dispatchUnitAction(unit, "EquipmentResolveVerification", res);
            }}
          />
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

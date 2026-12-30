import type { ReactElement } from "react";
import { MonitorStatusLabels } from "../protocol/monitorConstants";
import { formatNumber, formatUtcTimeWithTz } from "../protocol/monitorFormatters";
import type {
  EquipmentUnitRow,
  VerificationResolution,
} from "../protocol/readSideSchemas";
import {
  isBusyEquipmentUnit,
  isBusyUnitContextComplete,
  isUnitCapableForAction,
  isUnitStateEligibleForAction,
  type EquipmentControlActionKind,
} from "../state/monitorStateMachine";

/**
 * Single Equipment Unit Card (10-state Exec x 4-phase Occupancy + UX-1 active batch context
 * & explicit UTC timezone provenance + Capability/State-Gated Controls, zero manual Start).
 */

function DeviceProvenanceSpan({ unit }: { readonly unit: EquipmentUnitRow }): ReactElement | null {
  const anchor = unit.lastProvenanceAnchor;
  if (anchor === undefined) {
    return null;
  }
  const dep =
    anchor.departedAtMillis === undefined
      ? "--"
      : formatUtcTimeWithTz(anchor.departedAtMillis);
  return (
    <span data-testid={`device-provenance-${unit.equipmentId}`} className="text-text-muted">
      IN {formatUtcTimeWithTz(anchor.enteredAtMillis)} · DEP {dep}
    </span>
  );
}

function DeviceActiveBatchContext({
  unit,
  onHighlightLot,
}: {
  readonly unit: EquipmentUnitRow;
  readonly onHighlightLot?: ((lotId: string) => void) | undefined;
}): ReactElement | null {
  const busy = isBusyEquipmentUnit(unit);
  if (!busy && unit.activeWorkOrderId === undefined && unit.activeLotId === undefined) {
    return null;
  }
  if (!isBusyUnitContextComplete(unit)) {
    return (
      <div
        data-testid={`device-active-ctx-${unit.equipmentId}`}
        className="text-[9px] text-warn font-semibold"
      >
        ACTIVE CTX PENDING (WO/LOT/QTY)
      </div>
    );
  }
  const activeLotId = unit.activeLotId;
  const activeWoId = unit.activeWorkOrderId;
  const activeQty = unit.activeItemCount;
  if (activeLotId === undefined || activeWoId === undefined || activeQty === undefined) {
    return null;
  }
  return (
    <div
      data-testid={`device-active-ctx-${unit.equipmentId}`}
      className="flex items-center justify-between gap-1 text-[9px] px-1.5 py-0.5 rounded bg-surface-1 border border-line-1 text-text-secondary"
    >
      <span className="truncate">
        WO <strong className="text-info">{activeWoId}</strong> · LOT{" "}
        {onHighlightLot === undefined ? (
          <strong className="text-text-primary">{activeLotId}</strong>
        ) : (
          <button
            type="button"
            data-testid={`btn-device-highlight-lot-${unit.equipmentId}`}
            onClick={() => {
              onHighlightLot(activeLotId);
            }}
            className="text-info font-bold hover:underline"
          >
            {activeLotId}
          </button>
        )}
      </span>
      <span className="text-ok font-semibold shrink-0">QTY {formatNumber(activeQty)}</span>
    </div>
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

export function EquipmentUnitCard({
  unit,
  controlEnabled,
  onUnitAction,
  onResolveVerification,
  onHighlightLot,
}: {
  readonly unit: EquipmentUnitRow;
  readonly controlEnabled: boolean;
  readonly onUnitAction: (kind: EquipmentControlActionKind) => void;
  readonly onResolveVerification: (resolution: VerificationResolution) => void;
  readonly onHighlightLot?: ((lotId: string) => void) | undefined;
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

      <DeviceActiveBatchContext unit={unit} onHighlightLot={onHighlightLot} />

      <div className="flex items-center justify-between text-text-secondary gap-1">
        <span className="truncate">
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

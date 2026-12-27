import { useState, type ReactElement } from "react";
import { KeyRound, Lock, ShieldAlert, ShieldCheck } from "lucide-react";
import type { ControlPlaneView, InvariantViolationView } from "../protocol/readSideSchemas";
import type { MonitorUiState } from "../state/monitorStateMachine";
import type { ControlDispatchRequest } from "./RouteAndInspectorColumn";

export interface ControlPlaneAndViolationsPanelProps {
  readonly ui: MonitorUiState;
  readonly controlPlane: ControlPlaneView | undefined;
  readonly violations: ReadonlyArray<InvariantViolationView>;
  readonly onSubmitControl: (req: ControlDispatchRequest) => void;
}

function InvariantViolationsCard({
  violations,
}: {
  readonly violations: ReadonlyArray<InvariantViolationView>;
}): ReactElement | null {
  if (violations.length === 0) {
    return null;
  }
  return (
    <div
      data-testid="invariant-violation-view"
      className="p-2.5 rounded border border-err-bd bg-err-bg flex flex-col gap-1.5"
    >
      <div className="flex items-center justify-between text-xs font-bold text-err">
        <span className="flex items-center gap-1.5">
          <ShieldAlert className="w-4 h-4" />
          INVARIANT VIOLATION HALT ({violations.length})
        </span>
        <span>PROJECTION HALTED FAIL-CLOSED</span>
      </div>
      <div className="max-h-[120px] overflow-y-auto flex flex-col gap-1 text-[10px]">
        {violations.map((v) => (
          <div
            key={v.violationId}
            className="p-1.5 rounded bg-canvas border border-err-bd text-err flex flex-col gap-0.5"
          >
            <div className="flex items-center justify-between font-semibold">
              <span>
                [{v.invariantCode}] #{v.globalSeq} · {v.aggregateType}/{v.aggregateId}
              </span>
              <span>{v.severity}</span>
            </div>
            <div className="text-text-secondary">EXPECTED: {v.expectedFormula}</div>
            <div className="text-text-muted truncate">ACTUAL: {v.actualValuesJson}</div>
          </div>
        ))}
      </div>
    </div>
  );
}

function ControlPlaneForms({
  onSubmitControl,
}: {
  readonly onSubmitControl: (req: ControlDispatchRequest) => void;
}): ReactElement {
  const [operatorId, setOperatorId] = useState("");
  const [reason, setReason] = useState("");
  const [policyLotId, setPolicyLotId] = useState("");
  const [policyNodeId, setPolicyNodeId] = useState("");

  const handleUpsertPolicy = (): void => {
    const cleanLot = policyLotId.trim();
    const cleanNode = policyNodeId.trim();
    const scopeTarget = `${cleanLot}:${cleanNode}`;
    onSubmitControl({
      actionKind: "UpsertBreakpointPolicy",
      operatorId: operatorId.trim(),
      reason: reason.trim(),
      targetId: scopeTarget,
      storedHoldIsBreakpoint: false,
      lotId: cleanLot,
      targetNodeId: cleanNode,
    });
  };

  const handleInitiateRotation = (): void => {
    onSubmitControl({
      actionKind: "InitiateRotation",
      operatorId: operatorId.trim(),
      reason: reason.trim(),
      targetId: "system",
      storedHoldIsBreakpoint: false,
    });
  };

  return (
    <div
      data-testid="control-plane-forms"
      className="p-2 rounded bg-control-amber-bg border border-control-amber flex flex-col gap-1.5 text-[10px]"
    >
      <div className="font-semibold text-warn">
        CONTROL-PLANE ACTIONS (LotNodesScope ONLY · ZERO GLOBAL BREAKPOINT)
      </div>
      <div className="grid grid-cols-2 gap-1.5">
        <input
          type="text"
          data-testid="input-cp-operator"
          value={operatorId}
          onChange={(e) => {
            setOperatorId(e.target.value);
          }}
          placeholder="operatorId (required)"
          className="px-2 py-1 rounded bg-canvas border border-line-2 text-text-primary"
        />
        <input
          type="text"
          data-testid="input-cp-reason"
          value={reason}
          onChange={(e) => {
            setReason(e.target.value);
          }}
          placeholder="audit reason (required)"
          className="px-2 py-1 rounded bg-canvas border border-line-2 text-text-primary"
        />
      </div>
      <div className="grid grid-cols-3 gap-1.5">
        <input
          type="text"
          data-testid="input-bp-lot-id"
          value={policyLotId}
          onChange={(e) => {
            setPolicyLotId(e.target.value);
          }}
          placeholder="lotId (non-empty)"
          className="px-2 py-1 rounded bg-canvas border border-line-2 text-text-primary"
        />
        <input
          type="text"
          data-testid="input-bp-node-id"
          value={policyNodeId}
          onChange={(e) => {
            setPolicyNodeId(e.target.value);
          }}
          placeholder="targetNode (non-empty)"
          className="px-2 py-1 rounded bg-canvas border border-line-2 text-text-primary"
        />
        <div className="flex items-center gap-1">
          <button
            type="button"
            data-testid="btn-upsert-bp-policy"
            onClick={handleUpsertPolicy}
            className="flex-1 px-2 py-1 rounded bg-bp-bg border border-bp-bd text-bp font-semibold"
          >
            SET BP POLICY
          </button>
          <button
            type="button"
            data-testid="btn-initiate-rotation"
            onClick={handleInitiateRotation}
            className="px-2 py-1 rounded bg-warn-bg border border-warn-bd text-warn font-semibold"
          >
            ROTATE
          </button>
        </div>
      </div>
    </div>
  );
}

function ControlPlaneDetails({
  controlPlane,
}: {
  readonly controlPlane: ControlPlaneView;
}): ReactElement {
  const barrier = controlPlane.activeBarrier;
  const pendingAreas =
    barrier === undefined
      ? []
      : barrier.expectedAreas.filter((a) => !barrier.ackedAreas.includes(a));

  return (
    <>
      <div className="grid grid-cols-4 gap-1.5 text-[10px]">
        <div className="p-1.5 rounded bg-canvas border border-line-1">
          <span className="text-text-muted">SYSTEM</span>
          <div className="text-ok font-bold">G:{controlPlane.systemGeneration}</div>
        </div>
        <div className="p-1.5 rounded bg-canvas border border-line-1">
          <span className="text-text-muted">WORK-ORDERS</span>
          <div className="text-info font-bold">
            {Object.keys(controlPlane.workOrderGenerations).length} SCOPED
          </div>
        </div>
        <div className="p-1.5 rounded bg-canvas border border-line-1">
          <span className="text-text-muted">LOTS</span>
          <div className="text-info font-bold">
            {Object.keys(controlPlane.lotGenerations).length} SCOPED
          </div>
        </div>
        <div className="p-1.5 rounded bg-canvas border border-line-1">
          <span className="text-text-muted">AREAS</span>
          <div className="text-ok font-bold">
            {Object.keys(controlPlane.areaGenerations).length} TRACKED
          </div>
        </div>
      </div>

      {barrier !== undefined ? (
        <div className="px-2 py-1.5 rounded bg-canvas border border-line-2 text-[10px] text-text-secondary">
          ROTATION ({barrier.scope} → G:{barrier.targetGeneration}) · PHASE {barrier.phase}
          {pendingAreas.length > 0 ? (
            <span className="text-err font-semibold">
              {" "}
              · STUCK AT {pendingAreas.join(", ")}
            </span>
          ) : null}
        </div>
      ) : null}

      <div className="flex flex-col gap-1 text-[10px]">
        <div className="text-text-muted font-semibold">
          TOKEN AUDITS ({controlPlane.issuedTokenAudits.length} · FINGERPRINT ONLY)
        </div>
        {controlPlane.issuedTokenAudits.slice(0, 3).map((audit) => (
          <div
            key={audit.tokenFingerprintSha256}
            className="px-2 py-1 rounded bg-canvas border border-line-1 text-text-secondary flex items-center justify-between"
          >
            <span>
              {audit.scopeSummary} · {audit.generationsSummary} · {audit.issuerId}
            </span>
            <span className="text-text-muted">
              sha256:{audit.tokenFingerprintSha256.slice(0, 12)}
            </span>
          </div>
        ))}
      </div>

      <div className="flex items-center gap-1.5 flex-wrap text-[10px]">
        <span className="text-text-muted font-semibold">BP POLICIES:</span>
        {controlPlane.breakpointRules.map((rule) => (
          <span
            key={rule.ruleId}
            className="px-2 py-0.5 rounded bg-bp-bg border border-bp-bd text-bp"
          >
            {rule.ruleId} ({rule.lotIds.length} lots → {rule.targetNodes.join(",")})
          </span>
        ))}
      </div>
    </>
  );
}

/**
 * Column 4b: InvariantViolationView (Missing-3) + Control-Plane 4-Layer Generations,
 * Rotation Barrier, Sanitized Token Audits, Breakpoint Policies & Control Forms (Missing-5).
 */
export function ControlPlaneAndViolationsPanel({
  ui,
  controlPlane,
  violations,
  onSubmitControl,
}: ControlPlaneAndViolationsPanelProps): ReactElement {
  const barrier = controlPlane?.activeBarrier;

  return (
    <div
      data-testid="control-plane-panel"
      className="flex-1 min-h-0 flex flex-col gap-2 p-3 rounded border border-line-1 bg-surface-2 overflow-y-auto"
    >
      <InvariantViolationsCard violations={violations} />

      <div className="flex items-center justify-between text-xs border-b border-line-1 pb-1">
        <span className="font-semibold text-text-primary flex items-center gap-1.5">
          <KeyRound className="w-3.5 h-3.5 text-ok" />
          CONTROL-PLANE PANEL
        </span>
        {barrier !== undefined ? (
          <span
            className={`px-2 py-0.5 rounded border text-[10px] font-semibold ${
              barrier.phase === "Active"
                ? "border-ok-bd bg-ok-bg text-ok"
                : "border-err-bd bg-err-bg text-err"
            }`}
          >
            LOCK BARRIER: {barrier.ackedAreas.length}/{barrier.expectedAreas.length} ACKS (
            {barrier.phase})
          </span>
        ) : (
          <span className="text-[10px] text-ok flex items-center gap-1">
            <ShieldCheck className="w-3 h-3" /> BARRIER IDLE
          </span>
        )}
      </div>

      {controlPlane !== undefined ? <ControlPlaneDetails controlPlane={controlPlane} /> : null}

      {ui.controlChannelEnabled ? (
        <ControlPlaneForms onSubmitControl={onSubmitControl} />
      ) : (
        <div className="text-[10px] text-text-muted flex items-center gap-1.5 pt-1 border-t border-line-1">
          <Lock className="w-3 h-3" />
          Control-plane mutations locked ({ui.dataSourceMode} / {ui.authzMode})
        </div>
      )}
    </div>
  );
}

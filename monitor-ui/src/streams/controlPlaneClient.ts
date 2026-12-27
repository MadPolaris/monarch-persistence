import { z } from "zod";
import {
  ControlEndpoints,
  MonitorRejectCodes,
  MonitorStoreActionTypes,
  MonitorThresholds,
} from "../protocol/monitorConstants";
import { decodeJson } from "../protocol/readSideSchemas";
import type { ControlActionKind } from "../state/monitorStateMachine";
import type { MonitorStoreEvent } from "./monitorStoreReducer";

/**
 * Strongly typed Control-Plane HTTP Client (`POST /control/*`, R-21 / R-25 / R-30).
 *
 * - Physically isolated from read-only `/monitor/*` transport (`monitorTransport.ts`).
 * - Transmits Control-Plane `Authorization: Bearer <controlToken>` exclusively.
 * - Strictly validates every JSON response via Zod (`decodeJson`); never uses raw `JSON.parse`.
 */

export interface ControlPlaneConfig {
  readonly baseUrl: string;
  readonly controlToken: string;
}

export interface ControlHttpDispatchPayload {
  readonly actionKind: ControlActionKind;
  readonly operatorId: string;
  readonly reason: string;
  readonly workOrderId: string;
  readonly lotId: string;
  readonly holdId: string;
  readonly targetNodeId: string;
  readonly expectedAreas: ReadonlyArray<string>;
}

const ControlErrorResponseSchema = z.object({
  error: z.string().min(1),
  message: z.string().optional(),
}).strict();

const LotBreakpointAckSchema = z.object({
  workOrderId: z.string().min(1),
  lotId: z.string().min(1),
  holdId: z.string().min(1),
  action: z.string().min(1),
  operatorId: z.string().min(1),
  reason: z.string().min(1),
}).strict();

const UpsertPolicyResponseSchema = z.object({
  ruleCount: z.number().int().nonnegative(),
  ruleIds: z.array(z.string().min(1)),
}).strict();

const RotationInitiatedResponseSchema = z.object({
  scope: z.string().min(1),
  newGeneration: z.number().int().positive(),
  issuerId: z.string().min(1),
  keyId: z.string().min(1),
}).strict();

interface PreparedControlRequest {
  readonly url: string;
  readonly body: string;
  readonly label: string;
}

function buildRuleId(lotId: string, nodeId: string): string {
  const cleanLot = lotId.replace(/[^A-Za-z0-9_-]/g, "");
  const cleanNode = nodeId.replace(/[^A-Za-z0-9_-]/g, "");
  return `BP-${cleanLot}-${cleanNode}`;
}

function prepareControlRequest(
  cfg: ControlPlaneConfig,
  payload: ControlHttpDispatchPayload
): PreparedControlRequest | undefined {
  const encLot = encodeURIComponent(payload.lotId);
  switch (payload.actionKind) {
    case "ReleaseBreakpoint":
      return {
        url: `${cfg.baseUrl}${ControlEndpoints.LotsPrefix}/${encLot}/breakpoints/release`,
        body: JSON.stringify({
          workOrderId: payload.workOrderId,
          holdId: payload.holdId,
          reason: payload.reason,
        }),
        label: `RELEASE ${payload.lotId}/${payload.holdId}`,
      };
    case "StepToNextOutcome":
      return {
        url: `${cfg.baseUrl}${ControlEndpoints.LotsPrefix}/${encLot}/breakpoints/step-next`,
        body: JSON.stringify({
          workOrderId: payload.workOrderId,
          holdId: payload.holdId,
          reason: payload.reason,
        }),
        label: `STEP ${payload.lotId}/${payload.holdId}`,
      };
    case "ApplyDisposition":
      return {
        url: `${cfg.baseUrl}${ControlEndpoints.LotsPrefix}/${encLot}/breakpoints/disposition`,
        body: JSON.stringify({
          workOrderId: payload.workOrderId,
          holdId: payload.holdId,
          disposition: ControlEndpoints.DefaultDispositionSummary,
          reason: payload.reason,
        }),
        label: `DISPOSITION ${payload.lotId}/${payload.holdId}`,
      };
    case "UpsertBreakpointPolicy":
      return {
        url: `${cfg.baseUrl}${ControlEndpoints.Policies}`,
        body: JSON.stringify({
          ruleId: buildRuleId(payload.lotId, payload.targetNodeId),
          scopeKind: "LotNodes",
          workOrderId: payload.workOrderId,
          lotIds: [payload.lotId],
          targetNodes: [payload.targetNodeId],
          judgeId: payload.operatorId,
          ruleVersion: "v1",
          reason: payload.reason,
        }),
        label: `BP POLICY ${payload.lotId}→${payload.targetNodeId}`,
      };
    case "InitiateRotation":
      return {
        url: `${cfg.baseUrl}${ControlEndpoints.RotationsInitiate}`,
        body: JSON.stringify({
          scopeKind: "SystemScope",
          expectedAreas: payload.expectedAreas,
          reason: payload.reason,
        }),
        label: "ROTATION SystemScope",
      };
    case "ClearAnyHold":
    case "GlobalBreakpoint":
      return undefined;
  }
}

function summarizeSuccessResponse(
  actionKind: ControlActionKind,
  rawBody: string,
  fallbackLabel: string
): MonitorStoreEvent {
  if (
    actionKind === "ReleaseBreakpoint" ||
    actionKind === "StepToNextOutcome" ||
    actionKind === "ApplyDisposition"
  ) {
    const parsed = decodeJson(rawBody, LotBreakpointAckSchema);
    if (!parsed.ok) {
      return {
        type: MonitorStoreActionTypes.ControlActionResult,
        ok: false,
        code: parsed.code,
        detail: parsed.detail,
      };
    }
    return {
      type: MonitorStoreActionTypes.ControlActionResult,
      ok: true,
      summary: `${parsed.value.action} accepted for ${parsed.value.lotId} (${parsed.value.holdId}) by ${parsed.value.operatorId}`,
    };
  }
  if (actionKind === "UpsertBreakpointPolicy") {
    const parsed = decodeJson(rawBody, UpsertPolicyResponseSchema);
    if (!parsed.ok) {
      return {
        type: MonitorStoreActionTypes.ControlActionResult,
        ok: false,
        code: parsed.code,
        detail: parsed.detail,
      };
    }
    return {
      type: MonitorStoreActionTypes.ControlActionResult,
      ok: true,
      summary: `${fallbackLabel} saved (${parsed.value.ruleCount} active rules: ${parsed.value.ruleIds.join(", ")})`,
    };
  }
  const rotParsed = decodeJson(rawBody, RotationInitiatedResponseSchema);
  if (!rotParsed.ok) {
    return {
      type: MonitorStoreActionTypes.ControlActionResult,
      ok: false,
      code: rotParsed.code,
      detail: rotParsed.detail,
    };
  }
  return {
    type: MonitorStoreActionTypes.ControlActionResult,
    ok: true,
    summary: `Rotation initiated (${rotParsed.value.scope} → G:${rotParsed.value.newGeneration})`,
  };
}

function decodeControlError(status: number, rawBody: string): MonitorStoreEvent {
  const parsed = decodeJson(rawBody, ControlErrorResponseSchema);
  const detail = parsed.ok
    ? `HTTP ${status}: ${parsed.value.error}`
    : `HTTP ${status}`;
  return {
    type: MonitorStoreActionTypes.ControlActionResult,
    ok: false,
    code: MonitorRejectCodes.UI_CONTROL_ACTION_FAILED,
    detail,
  };
}

export async function executeControlHttpAction(
  cfg: ControlPlaneConfig,
  payload: ControlHttpDispatchPayload,
  signal?: AbortSignal
): Promise<MonitorStoreEvent> {
  const prepared = prepareControlRequest(cfg, payload);
  if (prepared === undefined) {
    return {
      type: MonitorStoreActionTypes.ControlActionResult,
      ok: false,
      code: MonitorRejectCodes.UI_CONTROL_ACTION_FAILED,
      detail: `Unsupported control action: ${payload.actionKind}`,
    };
  }
  const init: RequestInit = {
    method: "POST",
    headers: {
      Authorization: `Bearer ${cfg.controlToken}`,
      "Content-Type": "application/json",
    },
    body: prepared.body,
    ...(signal === undefined ? {} : { signal }),
  };
  try {
    const res = await fetch(prepared.url, init);
    const rawBody = await res.text();
    const isOk =
      res.status >= MonitorThresholds.HttpOkMin &&
      res.status <= MonitorThresholds.HttpOkMax;
    return isOk
      ? summarizeSuccessResponse(payload.actionKind, rawBody, prepared.label)
      : decodeControlError(res.status, rawBody);
  } catch (err: unknown) {
    return {
      type: MonitorStoreActionTypes.ControlActionResult,
      ok: false,
      code: MonitorRejectCodes.UI_CONTROL_ACTION_FAILED,
      detail: err instanceof Error ? err.message : String(err),
    };
  }
}

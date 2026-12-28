import { z } from "zod";
import {
  ControlEndpoints,
  MonitorRejectCodes,
  MonitorStoreActionTypes,
  MonitorThresholds,
  type MonitorRejectCode,
} from "../protocol/monitorConstants";
import {
  AreaMaintenanceModeSchema,
  ExecutionStateSchema,
  VerificationResolutionSchema,
  decodeJson,
  type VerificationResolution,
} from "../protocol/readSideSchemas";
import type {
  ControlActionKind,
  EquipmentControlActionKind,
} from "../state/monitorStateMachine";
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

export interface EquipmentControlHttpDispatchPayload {
  readonly equipActionKind: EquipmentControlActionKind;
  readonly operatorId: string;
  readonly reason: string;
  readonly areaId: string;
  readonly equipmentId?: string;
  readonly resolution?: VerificationResolution;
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

const AreaMaintenanceActionAckSchema = z.object({
  areaId: z.string().min(1),
  action: z.string().min(1),
  maintenanceMode: AreaMaintenanceModeSchema,
  safeForPatch: z.boolean(),
  usedItems: z.number().int().nonnegative(),
  operatorId: z.string().min(1),
  reason: z.string().min(1),
}).strict();

const SHA256_HEX_REGEX = /^[0-9a-f]{64}$/;

const EquipmentLifecycleActionAckSchema = z.object({
  areaId: z.string().min(1),
  equipmentId: z.string().min(1),
  action: z.string().min(1),
  executionState: ExecutionStateSchema,
  tokenFingerprintSha256: z.string().regex(SHA256_HEX_REGEX),
  operatorId: z.string().min(1),
  reason: z.string().min(1),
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

function equipmentActionSegment(kind: EquipmentControlActionKind): string | undefined {
  switch (kind) {
    case "EquipmentPause":
      return "pause";
    case "EquipmentResume":
      return "resume";
    case "EquipmentGracefulStop":
      return "graceful-stop";
    case "EquipmentAbort":
      return "abort";
    case "EquipmentResolveVerification":
      return "resolve-verification";
    case "DrainArea":
    case "ResumeArea":
    case "EquipmentStart":
      return undefined;
  }
}

type PrepareEquipmentResult =
  | { readonly ok: true; readonly request: PreparedControlRequest }
  | { readonly ok: false; readonly code: MonitorRejectCode; readonly detail: string };

function prepareUnitLifecycleRequest(
  cfg: ControlPlaneConfig,
  payload: EquipmentControlHttpDispatchPayload
): PrepareEquipmentResult {
  const seg = equipmentActionSegment(payload.equipActionKind);
  if (seg === undefined) {
    return {
      ok: false,
      code:
        payload.equipActionKind === "EquipmentStart"
          ? MonitorRejectCodes.UI_EQUIPMENT_START_FORBIDDEN
          : MonitorRejectCodes.UI_CONTROL_ACTION_FAILED,
      detail: `Unsupported equipment control action: ${payload.equipActionKind}`,
    };
  }
  if (payload.equipmentId === undefined || payload.equipmentId.length === 0) {
    return {
      ok: false,
      code: MonitorRejectCodes.UI_TARGET_ENTRY_NOT_FOUND,
      detail: `Missing equipmentId for ${payload.equipActionKind}`,
    };
  }
  const encArea = encodeURIComponent(payload.areaId);
  const encEq = encodeURIComponent(payload.equipmentId);
  const url = `${cfg.baseUrl}${ControlEndpoints.AreasPrefix}/${encArea}/equipment/${encEq}/${seg}`;
  const label = `${payload.equipActionKind} ${payload.areaId}/${payload.equipmentId}`;
  if (payload.equipActionKind === "EquipmentResolveVerification") {
    const parsedRes = VerificationResolutionSchema.safeParse(payload.resolution);
    if (!parsedRes.success) {
      return {
        ok: false,
        code: MonitorRejectCodes.HOST_INVALID_VERIFICATION_RESOLUTION,
        detail: "Missing or invalid verification resolution",
      };
    }
    return {
      ok: true,
      request: {
        url,
        body: JSON.stringify({ resolution: parsedRes.data, reason: payload.reason }),
        label,
      },
    };
  }
  return {
    ok: true,
    request: { url, body: JSON.stringify({ reason: payload.reason }), label },
  };
}

function prepareEquipmentControlRequest(
  cfg: ControlPlaneConfig,
  payload: EquipmentControlHttpDispatchPayload
): PrepareEquipmentResult {
  const encArea = encodeURIComponent(payload.areaId);
  if (payload.equipActionKind === "DrainArea") {
    return {
      ok: true,
      request: {
        url: `${cfg.baseUrl}${ControlEndpoints.AreasPrefix}/${encArea}/drain`,
        body: JSON.stringify({ reason: payload.reason }),
        label: `DRAIN ${payload.areaId}`,
      },
    };
  }
  if (payload.equipActionKind === "ResumeArea") {
    return {
      ok: true,
      request: {
        url: `${cfg.baseUrl}${ControlEndpoints.AreasPrefix}/${encArea}/resume`,
        body: JSON.stringify({ reason: payload.reason }),
        label: `RESUME ${payload.areaId}`,
      },
    };
  }
  return prepareUnitLifecycleRequest(cfg, payload);
}

function summarizeEquipmentSuccessResponse(
  actionKind: EquipmentControlActionKind,
  rawBody: string
): MonitorStoreEvent {
  if (actionKind === "DrainArea" || actionKind === "ResumeArea") {
    const parsed = decodeJson(rawBody, AreaMaintenanceActionAckSchema);
    if (!parsed.ok) {
      return {
        type: MonitorStoreActionTypes.ControlActionResult,
        ok: false,
        code: parsed.code,
        detail: parsed.detail,
      };
    }
    const patchBadge = parsed.value.safeForPatch ? " [SAFE_FOR_PATCH]" : "";
    return {
      type: MonitorStoreActionTypes.ControlActionResult,
      ok: true,
      summary: `${parsed.value.action} accepted for ${parsed.value.areaId} (${parsed.value.maintenanceMode}${patchBadge}) by ${parsed.value.operatorId}`,
    };
  }
  const parsed = decodeJson(rawBody, EquipmentLifecycleActionAckSchema);
  if (!parsed.ok) {
    return {
      type: MonitorStoreActionTypes.ControlActionResult,
      ok: false,
      code: parsed.code,
      detail: parsed.detail,
    };
  }
  const shortFp = parsed.value.tokenFingerprintSha256.slice(
    0,
    MonitorThresholds.FingerprintPreviewLength
  );
  return {
    type: MonitorStoreActionTypes.ControlActionResult,
    ok: true,
    summary: `${parsed.value.action} accepted for ${parsed.value.equipmentId}@${parsed.value.areaId} → ${parsed.value.executionState} (fp:${shortFp})`,
  };
}

export async function executeEquipmentControlHttpAction(
  cfg: ControlPlaneConfig,
  payload: EquipmentControlHttpDispatchPayload,
  signal?: AbortSignal
): Promise<MonitorStoreEvent> {
  const prepared = prepareEquipmentControlRequest(cfg, payload);
  if (!prepared.ok) {
    return {
      type: MonitorStoreActionTypes.ControlActionResult,
      ok: false,
      code: prepared.code,
      detail: prepared.detail,
    };
  }
  const init: RequestInit = {
    method: "POST",
    headers: {
      Authorization: `Bearer ${cfg.controlToken}`,
      "Content-Type": "application/json",
    },
    body: prepared.request.body,
    ...(signal === undefined ? {} : { signal }),
  };
  try {
    const res = await fetch(prepared.request.url, init);
    const rawBody = await res.text();
    const isOk =
      res.status >= MonitorThresholds.HttpOkMin &&
      res.status <= MonitorThresholds.HttpOkMax;
    return isOk
      ? summarizeEquipmentSuccessResponse(payload.equipActionKind, rawBody)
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

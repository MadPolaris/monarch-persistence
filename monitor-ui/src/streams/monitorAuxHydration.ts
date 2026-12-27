import { Observable } from "rxjs";
import type { ZodType, ZodTypeDef } from "zod";
import {
  MonitorEndpoints,
  MonitorRejectCodes,
  MonitorStoreActionTypes,
  MonitorThresholds,
  type MonitorRejectCode,
} from "../protocol/monitorConstants";
import {
  LotBranchesResponseSchema,
  MonitorHealthResponseSchema,
  TimelineQueryResponseSchema,
  ViolationsQueryResponseSchema,
  type LotBranchesResponse,
  type MonitorHealthResponse,
  type TimelineQueryResponse,
  type ViolationsQueryResponse,
} from "../protocol/readSideApiSchemas";
import {
  decodeJson,
  type EquipmentAreaView,
  type LotView,
  type TimelineView,
  type WorkOrderView,
} from "../protocol/readSideSchemas";
import type { MonitorStoreEvent } from "./monitorStoreReducer";

/**
 * Fail-closed Live Auxiliary Hydration for `/monitor/health`, `/monitor/violations`,
 * `/monitor/timeline?aggregateId=...` (including EquipmentHost device IDs), and
 * `/monitor/lots/{id}/branches` (P0-2, P0-3).
 */

export interface AuxHydrationConfig {
  readonly baseUrl: string;
  readonly readToken: string;
  readonly pageLimit: number;
}

export interface AuxTargetSnapshot {
  readonly controlPlaneId: string | undefined;
  readonly workOrders: ReadonlyArray<WorkOrderView>;
  readonly lots: ReadonlyArray<LotView>;
  readonly areas: ReadonlyArray<EquipmentAreaView>;
}

type FetchResult<T> =
  | { readonly ok: true; readonly value: T }
  | { readonly ok: false; readonly code: MonitorRejectCode; readonly detail: string };

function isHttpOk(status: number): boolean {
  return status >= MonitorThresholds.HttpOkMin && status <= MonitorThresholds.HttpOkMax;
}

function disconnectEvt(code: MonitorRejectCode, detail: string): MonitorStoreEvent {
  return {
    type: MonitorStoreActionTypes.SseMessage,
    message: { kind: "disconnected", code, detail },
  };
}

async function fetchTyped<TOut, TIn>(
  url: string,
  schema: ZodType<TOut, ZodTypeDef, TIn>,
  init: RequestInit
): Promise<FetchResult<TOut>> {
  const res = await fetch(url, init);
  if (!isHttpOk(res.status)) {
    return {
      ok: false,
      code: MonitorRejectCodes.UI_HTTP_REQUEST_FAILED,
      detail: `HTTP ${res.status} (${url})`,
    };
  }
  const decoded = decodeJson(await res.text(), schema);
  return decoded.ok
    ? { ok: true, value: decoded.value }
    : { ok: false, code: decoded.code, detail: decoded.detail };
}

function dedupeAndSortTimeline(
  entries: ReadonlyArray<TimelineView>
): ReadonlyArray<TimelineView> {
  const bySeq = new Map<number, TimelineView>();
  for (const entry of entries) {
    bySeq.set(entry.globalSeq, entry);
  }
  return Array.from(bySeq.values()).sort((a, b) => a.globalSeq - b.globalSeq);
}

export function collectHydrationTargets(snap: AuxTargetSnapshot): {
  readonly lotIds: ReadonlyArray<string>;
  readonly aggregateIds: ReadonlyArray<string>;
} {
  const lotIds = Array.from(new Set(snap.lots.map((l) => l.originalLotId)));
  const deviceIds = snap.areas.flatMap((a) => a.units.map((u) => u.equipmentId));
  const rawAggIds: string[] = [
    ...(snap.controlPlaneId === undefined ? [] : [snap.controlPlaneId]),
    ...snap.workOrders.map((w) => w.identity.workOrderId),
    ...lotIds,
    ...snap.areas.map((a) => a.areaId),
    ...deviceIds,
  ];
  return {
    lotIds,
    aggregateIds: Array.from(new Set(rawAggIds)),
  };
}

function firstFailure<T>(
  results: ReadonlyArray<FetchResult<T>>
): { readonly code: MonitorRejectCode; readonly detail: string } | undefined {
  for (const r of results) {
    if (!r.ok) {
      return { code: r.code, detail: r.detail };
    }
  }
  return undefined;
}

function unwrapAll<T>(results: ReadonlyArray<FetchResult<T>>): ReadonlyArray<T> {
  const out: T[] = [];
  for (const r of results) {
    if (r.ok) {
      out.push(r.value);
    }
  }
  return out;
}

export async function fetchLiveAuxiliaryViews(
  cfg: AuxHydrationConfig,
  lotIds: ReadonlyArray<string>,
  aggregateIds: ReadonlyArray<string>,
  signal?: AbortSignal
): Promise<MonitorStoreEvent | undefined> {
  const headers: Record<string, string> = {
    Authorization: `Bearer ${cfg.readToken}`,
  };
  const init: RequestInit = signal === undefined ? { headers } : { headers, signal };
  try {
    const healthUrl = `${cfg.baseUrl}${MonitorEndpoints.Health}`;
    const violUrl = `${cfg.baseUrl}${MonitorEndpoints.Violations}?limit=${cfg.pageLimit}&offset=0`;
    const [healthRes, violRes, timelineResList, branchResList] = await Promise.all([
      fetchTyped<MonitorHealthResponse, unknown>(healthUrl, MonitorHealthResponseSchema, init),
      fetchTyped<ViolationsQueryResponse, unknown>(violUrl, ViolationsQueryResponseSchema, init),
      Promise.all(
        aggregateIds.map((id) =>
          fetchTyped<TimelineQueryResponse, unknown>(
            `${cfg.baseUrl}${MonitorEndpoints.Timeline}?aggregateId=${encodeURIComponent(id)}&limit=${cfg.pageLimit}`,
            TimelineQueryResponseSchema,
            init
          )
        )
      ),
      Promise.all(
        lotIds.map((id) =>
          fetchTyped<LotBranchesResponse, unknown>(
            `${cfg.baseUrl}${MonitorEndpoints.Lots}/${encodeURIComponent(id)}/branches`,
            LotBranchesResponseSchema,
            init
          )
        )
      ),
    ]);

    if (!healthRes.ok) {
      return disconnectEvt(healthRes.code, healthRes.detail);
    }
    if (!violRes.ok) {
      return disconnectEvt(violRes.code, violRes.detail);
    }
    const tlErr = firstFailure(timelineResList);
    if (tlErr !== undefined) {
      return disconnectEvt(tlErr.code, tlErr.detail);
    }
    const brErr = firstFailure(branchResList);
    if (brErr !== undefined) {
      return disconnectEvt(brErr.code, brErr.detail);
    }

    const timelineEntries = unwrapAll(timelineResList).flatMap((t) => t.entries);
    const branchPayloads = unwrapAll(branchResList);
    return {
      type: MonitorStoreActionTypes.AuxViewsLoaded,
      health: healthRes.value,
      violations: violRes.value.violations,
      timeline: dedupeAndSortTimeline(timelineEntries),
      branches: branchPayloads.flatMap((b) => b.branches),
      splitMergeEdges: branchPayloads.flatMap((b) => b.edges),
    };
  } catch (err: unknown) {
    if (signal?.aborted === true) {
      return undefined;
    }
    return disconnectEvt(
      MonitorRejectCodes.UI_HTTP_REQUEST_FAILED,
      err instanceof Error ? err.message : String(err)
    );
  }
}

export function createAuxViewsOnceObservable(
  cfg: AuxHydrationConfig,
  getTargets: () => AuxTargetSnapshot
): Observable<MonitorStoreEvent> {
  return new Observable<MonitorStoreEvent>((subscriber) => {
    const controller = new AbortController();
    const { lotIds, aggregateIds } = collectHydrationTargets(getTargets());
    void fetchLiveAuxiliaryViews(cfg, lotIds, aggregateIds, controller.signal).then((evt) => {
      if (!controller.signal.aborted && evt !== undefined) {
        subscriber.next(evt);
      }
      subscriber.complete();
    });
    return (): void => {
      controller.abort();
    };
  });
}

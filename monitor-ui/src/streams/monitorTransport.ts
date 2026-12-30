import { Observable, Subject, concat, merge, of, timer } from "rxjs";
import { catchError, exhaustMap, finalize, switchMap, takeUntil, takeWhile } from "rxjs/operators";
import {
  MonitorEndpoints,
  MonitorRejectCodes,
  MonitorSseEventNames,
  MonitorStatusLabels,
  MonitorStoreActionTypes,
  MonitorThresholds,
  type MonitorRejectCode,
} from "../protocol/monitorConstants";
import {
  MonitorHealthResponseSchema,
  MonitorSnapshotResponseSchema,
  SseHeartbeatPayloadSchema,
  SsePatchEnvelopeSchema,
  SseSnapshotRequiredPayloadSchema,
} from "../protocol/readSideApiSchemas";
import { decodeJson } from "../protocol/readSideSchemas";
import {
  createAuxViewsOnceObservable,
  fetchLiveAuxiliaryViews,
  type AuxTargetSnapshot,
} from "./monitorAuxHydration";
import type { MonitorStoreEvent } from "./monitorStoreReducer";

export { fetchLiveAuxiliaryViews };

/**
 * Authenticated Live HTTP & Fetch-ReadableStream SSE RxJS Transport Adapter (P0-1, P0-2, R-24, R-30).
 *
 * - Transmits `Authorization: Bearer <token>` and `Last-Event-ID` on every request.
 * - Treats server-initiated `snapshot-required` as a clean terminal frame (does NOT overwrite
 *   with `UI_SSE_STREAM_DISCONNECTED` when the server closes the chunked response).
 * - Fails closed immediately on ANY malformed/unknown SSE frame.
 * - Ties live auxiliary polling (`health` / `violations` / `timeline` / `branches`) to SSE
 *   lifecycle via `takeUntil` so polling stops immediately when SSE terminates.
 */

export interface LiveStreamConfig {
  readonly baseUrl: string;
  readonly readToken: string;
  readonly pageLimit: number;
}

export interface ParsedSseFrame {
  readonly event: string;
  readonly data: string;
}

export function parseSseFrame(rawFrame: string): ParsedSseFrame | undefined {
  const normalized = rawFrame.replace(/\r\n/g, "\n");
  const lines = normalized.split("\n");
  const eventLine = lines.find((l) => l.startsWith("event:"));
  const dataLines = lines
    .filter((l) => l.startsWith("data:"))
    .map((l) => l.slice("data:".length).trimStart());
  if (dataLines.length === 0) {
    return undefined;
  }
  const eventName =
    eventLine === undefined
      ? MonitorSseEventNames.Patch
      : eventLine.slice("event:".length).trim();
  return {
    event: eventName,
    data: dataLines.join("\n"),
  };
}

function disconnectEvent(code: MonitorRejectCode, detail: string): MonitorStoreEvent {
  return {
    type: MonitorStoreActionTypes.SseMessage,
    message: { kind: "disconnected", code, detail },
  };
}

interface DecodedFrameResult {
  readonly event: MonitorStoreEvent;
  readonly isTerminal: boolean;
}

function decodeSseFrameToResult(frame: ParsedSseFrame): DecodedFrameResult {
  if (frame.event === MonitorSseEventNames.Patch) {
    const decoded = decodeJson(frame.data, SsePatchEnvelopeSchema);
    return decoded.ok
      ? {
          event: {
            type: MonitorStoreActionTypes.SseMessage,
            message: { kind: "patch", payload: decoded.value },
          },
          isTerminal: false,
        }
      : { event: disconnectEvent(decoded.code, decoded.detail), isTerminal: true };
  }
  if (frame.event === MonitorSseEventNames.SnapshotRequired) {
    const decoded = decodeJson(frame.data, SseSnapshotRequiredPayloadSchema);
    return decoded.ok
      ? {
          event: {
            type: MonitorStoreActionTypes.SseMessage,
            message: { kind: "snapshot-required", payload: decoded.value },
          },
          isTerminal: true,
        }
      : { event: disconnectEvent(decoded.code, decoded.detail), isTerminal: true };
  }
  if (frame.event === MonitorSseEventNames.Heartbeat) {
    const decoded = decodeJson(frame.data, SseHeartbeatPayloadSchema);
    return decoded.ok
      ? {
          event: {
            type: MonitorStoreActionTypes.SseMessage,
            message: { kind: "heartbeat", payload: decoded.value },
          },
          isTerminal: false,
        }
      : { event: disconnectEvent(decoded.code, decoded.detail), isTerminal: true };
  }
  return {
    event: disconnectEvent(
      MonitorRejectCodes.UI_INVALID_SCHEMA_PAYLOAD,
      `unknown SSE event type: ${frame.event}`
    ),
    isTerminal: true,
  };
}

export async function fetchMonitorSnapshotAndHealth(
  cfg: LiveStreamConfig,
  signal?: AbortSignal
): Promise<MonitorStoreEvent> {
  const headers: Record<string, string> = {
    Authorization: `Bearer ${cfg.readToken}`,
  };
  const init: RequestInit = signal === undefined ? { headers } : { headers, signal };
  try {
    const [healthRes, snapRes] = await Promise.all([
      fetch(`${cfg.baseUrl}${MonitorEndpoints.Health}`, init),
      fetch(`${cfg.baseUrl}${MonitorEndpoints.Snapshot}?limit=${cfg.pageLimit}&offset=0`, init),
    ]);
    if (
      healthRes.status < MonitorThresholds.HttpOkMin ||
      healthRes.status > MonitorThresholds.HttpOkMax ||
      snapRes.status < MonitorThresholds.HttpOkMin ||
      snapRes.status > MonitorThresholds.HttpOkMax
    ) {
      return disconnectEvent(
        MonitorRejectCodes.UI_HTTP_REQUEST_FAILED,
        `HTTP health=${healthRes.status} snapshot=${snapRes.status}`
      );
    }
    const [healthRaw, snapRaw] = await Promise.all([healthRes.text(), snapRes.text()]);
    const healthDecoded = decodeJson(healthRaw, MonitorHealthResponseSchema);
    if (!healthDecoded.ok) {
      return disconnectEvent(healthDecoded.code, healthDecoded.detail);
    }
    const snapDecoded = decodeJson(snapRaw, MonitorSnapshotResponseSchema);
    if (!snapDecoded.ok) {
      return disconnectEvent(snapDecoded.code, snapDecoded.detail);
    }
    return {
      type: MonitorStoreActionTypes.SnapshotLoaded,
      health: healthDecoded.value,
      snapshot: snapDecoded.value,
    };
  } catch (err: unknown) {
    return disconnectEvent(
      MonitorRejectCodes.UI_HTTP_REQUEST_FAILED,
      err instanceof Error ? err.message : String(err)
    );
  }
}

function buildSseHeaders(cfg: LiveStreamConfig, lastSeenSeq: number): Record<string, string> {
  const base: Record<string, string> = {
    Authorization: `Bearer ${cfg.readToken}`,
    Accept: "text/event-stream",
  };
  return lastSeenSeq > 0 ? { ...base, "Last-Event-ID": String(lastSeenSeq) } : base;
}

interface DrainResult {
  readonly remainder: string;
  readonly terminalEvent: MonitorStoreEvent | undefined;
}

function drainFrames(
  buffer: string,
  emit: (evt: MonitorStoreEvent) => void
): DrainResult {
  const normalized = buffer.replace(/\r\n/g, "\n");
  const parts = normalized.split("\n\n");
  const remainder = parts[parts.length - 1] ?? "";
  const complete = parts.slice(0, parts.length - 1);
  for (const rawFrame of complete) {
    const parsed = parseSseFrame(rawFrame);
    if (parsed !== undefined) {
      const result = decodeSseFrameToResult(parsed);
      if (result.isTerminal) {
        return { remainder: "", terminalEvent: result.event };
      }
      emit(result.event);
    }
  }
  return { remainder, terminalEvent: undefined };
}

function cancelReaderSafely(
  reader: ReadableStreamDefaultReader<Uint8Array> | undefined,
  onError: (err: unknown) => void
): void {
  if (reader === undefined) {
    return;
  }
  reader.cancel().then(
    () => undefined,
    (err: unknown) => {
      onError(err);
    }
  );
}

export function createSseObservable(
  cfg: LiveStreamConfig,
  lastSeenSeq = 0
): Observable<MonitorStoreEvent> {
  return new Observable<MonitorStoreEvent>((subscriber) => {
    const controller = new AbortController();
    const decoder = new TextDecoder();
    let activeReader: ReadableStreamDefaultReader<Uint8Array> | undefined;
    const streamUrl =
      lastSeenSeq > 0
        ? `${cfg.baseUrl}${MonitorEndpoints.Stream}?lastSeenSeq=${lastSeenSeq}`
        : `${cfg.baseUrl}${MonitorEndpoints.Stream}`;

    const abortAndComplete = (evt: MonitorStoreEvent): void => {
      subscriber.next(evt);
      controller.abort();
      cancelReaderSafely(activeReader, () => undefined);
      activeReader = undefined;
      subscriber.complete();
    };

    const pump = (
      reader: ReadableStreamDefaultReader<Uint8Array>,
      pending: string
    ): Promise<void> =>
      reader.read().then((chunk) => {
        if (controller.signal.aborted) {
          return undefined;
        }
        if (chunk.done) {
          const tail = drainFrames(`${pending}\n\n`, (e) => {
            subscriber.next(e);
          });
          abortAndComplete(
            tail.terminalEvent ?? disconnectEvent(MonitorRejectCodes.UI_SSE_STREAM_DISCONNECTED, streamUrl)
          );
          return undefined;
        }
        const nextBuf = pending + decoder.decode(chunk.value, { stream: true });
        const drained = drainFrames(nextBuf, (e) => {
          subscriber.next(e);
        });
        if (drained.terminalEvent !== undefined) {
          abortAndComplete(drained.terminalEvent);
          return undefined;
        }
        return pump(reader, drained.remainder);
      });

    void fetch(streamUrl, {
      method: "GET",
      headers: buildSseHeaders(cfg, lastSeenSeq),
      signal: controller.signal,
    })
      .then((res) => {
        if (controller.signal.aborted) {
          return undefined;
        }
        if (res.status < MonitorThresholds.HttpOkMin || res.status > MonitorThresholds.HttpOkMax) {
          abortAndComplete(
            disconnectEvent(
              MonitorRejectCodes.UI_HTTP_REQUEST_FAILED,
              `SSE HTTP ${res.status} (${streamUrl})`
            )
          );
          return undefined;
        }
        if (res.body === null) {
          abortAndComplete(
            disconnectEvent(MonitorRejectCodes.UI_SSE_STREAM_DISCONNECTED, "empty SSE response body")
          );
          return undefined;
        }
        activeReader = res.body.getReader();
        return pump(activeReader, "");
      })
      .catch((err: unknown) => {
        if (controller.signal.aborted) {
          return;
        }
        abortAndComplete(
          disconnectEvent(
            MonitorRejectCodes.UI_SSE_STREAM_DISCONNECTED,
            err instanceof Error ? err.message : String(err)
          )
        );
      });

    return (): void => {
      controller.abort();
      cancelReaderSafely(activeReader, () => undefined);
      activeReader = undefined;
    };
  });
}

function createInitialSnapshotObservable(cfg: LiveStreamConfig): Observable<MonitorStoreEvent> {
  return new Observable<MonitorStoreEvent>((subscriber) => {
    const controller = new AbortController();
    void fetchMonitorSnapshotAndHealth(cfg, controller.signal).then((evt) => {
      if (controller.signal.aborted) {
        return;
      }
      subscriber.next(evt);
      subscriber.complete();
    });
    return (): void => {
      controller.abort();
    };
  });
}

function isAuxPhaseRebuilding(
  evt: Extract<MonitorStoreEvent, { readonly type: typeof MonitorStoreActionTypes.AuxViewsLoaded }>
): boolean {
  return (
    evt.health.projectionPhase === MonitorStatusLabels.PhaseRebuilding ||
    evt.custodyProjectionPhase === MonitorStatusLabels.PhaseRebuilding ||
    evt.transfersProjectionPhase === MonitorStatusLabels.PhaseRebuilding
  );
}

function isAuxModeMismatch(
  evt: Extract<MonitorStoreEvent, { readonly type: typeof MonitorStoreActionTypes.AuxViewsLoaded }>
): boolean {
  const custodyMismatch =
    evt.custodyDataSourceMode !== undefined &&
    evt.custodyDataSourceMode !== MonitorStatusLabels.ModeLive;
  const transfersMismatch =
    evt.transfersDataSourceMode !== undefined &&
    evt.transfersDataSourceMode !== MonitorStatusLabels.ModeLive;
  return (
    evt.health.dataSourceMode !== MonitorStatusLabels.ModeLive ||
    custodyMismatch ||
    transfersMismatch
  );
}

function isTerminalAuxEvent(evt: MonitorStoreEvent): boolean {
  if (evt.type === MonitorStoreActionTypes.SseMessage && evt.message.kind === "disconnected") {
    return true;
  }
  if (evt.type !== MonitorStoreActionTypes.AuxViewsLoaded) {
    return false;
  }
  return isAuxPhaseRebuilding(evt) || isAuxModeMismatch(evt);
}

function isLiveRebuildingInitial(
  evt: Extract<MonitorStoreEvent, { readonly type: typeof MonitorStoreActionTypes.SnapshotLoaded }>
): boolean {
  return (
    evt.snapshot.projectionPhase === MonitorStatusLabels.PhaseRebuilding ||
    evt.health.projectionPhase === MonitorStatusLabels.PhaseRebuilding
  );
}

function attachLiveSseAndAux(
  cfg: LiveStreamConfig,
  initialEvent: Extract<
    MonitorStoreEvent,
    { readonly type: typeof MonitorStoreActionTypes.SnapshotLoaded }
  >,
  getTargets?: () => AuxTargetSnapshot
): Observable<MonitorStoreEvent> {
  const snapshotTargets: AuxTargetSnapshot = {
    controlPlaneId: initialEvent.snapshot.controlPlane.singletonId,
    workOrders: initialEvent.snapshot.workOrders,
    lots: initialEvent.snapshot.lots,
    areas: initialEvent.snapshot.areas,
    custodyPools: initialEvent.snapshot.custodyPools,
    deliveryTransfers: initialEvent.snapshot.deliveryTransfers,
    custodyReBatches: initialEvent.snapshot.custodyReBatches,
  };
  const sseEnded$ = new Subject<void>();
  const auxEnded$ = new Subject<void>();
  const sse$ = createSseObservable(cfg, initialEvent.snapshot.snapshotSeq).pipe(
    takeUntil(auxEnded$),
    finalize(() => {
      sseEnded$.next();
      sseEnded$.complete();
    })
  );
  const auxPolling$ = timer(
    MonitorThresholds.AuxPollInitialDelayMs,
    MonitorThresholds.HealthPollIntervalMs
  ).pipe(
    takeUntil(sseEnded$),
    exhaustMap(() =>
      createAuxViewsOnceObservable(cfg, () =>
        getTargets === undefined ? snapshotTargets : getTargets()
      )
    ),
    takeUntil(sseEnded$),
    takeWhile((evt) => !isTerminalAuxEvent(evt), true),
    finalize(() => {
      auxEnded$.next();
      auxEnded$.complete();
    })
  );
  return concat(of(initialEvent), merge(sse$, auxPolling$));
}

/**
 * End-to-end live RxJS stream: fetches initial `/monitor/health` + `/monitor/snapshot`,
 * emits `SNAPSHOT_LOADED`, and (unless already `Rebuilding`) attaches authenticated
 * `/monitor/stream` from `snapshotSeq` alongside mutually fail-closed auxiliary polling.
 */
export function createLiveMonitorStream(
  cfg: LiveStreamConfig,
  getTargets?: () => AuxTargetSnapshot
): Observable<MonitorStoreEvent> {
  return createInitialSnapshotObservable(cfg).pipe(
    switchMap((initialEvent) => {
      if (
        initialEvent.type === MonitorStoreActionTypes.SnapshotLoaded &&
        !isLiveRebuildingInitial(initialEvent)
      ) {
        return attachLiveSseAndAux(cfg, initialEvent, getTargets);
      }
      return of(initialEvent);
    }),
    catchError((err: unknown) =>
      of(
        disconnectEvent(
          MonitorRejectCodes.UI_SSE_STREAM_DISCONNECTED,
          err instanceof Error ? err.message : String(err)
        )
      )
    )
  );
}

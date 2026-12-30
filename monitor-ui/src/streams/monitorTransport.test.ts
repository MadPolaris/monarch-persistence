import { afterEach, describe, expect, it, vi } from "vitest";
import {
  MonitorRejectCodes,
  MonitorStoreActionTypes,
  MonitorTableNames,
} from "../protocol/monitorConstants";
import {
  createLiveMonitorStream,
  createSseObservable,
  fetchLiveAuxiliaryViews,
  fetchMonitorSnapshotAndHealth,
  parseSseFrame,
  type LiveStreamConfig,
} from "./monitorTransport";
import {
  executeControlHttpAction,
  type ControlPlaneConfig,
} from "./controlPlaneClient";
import {
  INITIAL_MONITOR_STORE_STATE,
  reduceMonitorStore,
  type MonitorStoreEvent,
} from "./monitorStore";
import { loadBuiltInReplayFixture } from "../protocol/demoReplayFixture";
import { decodeValue } from "../protocol/readSideSchemas";
import { SsePatchEnvelopeSchema } from "../protocol/readSideApiSchemas";

const TEST_CFG: LiveStreamConfig = {
  baseUrl: "http://127.0.0.1:8082",
  readToken: "monitor-read-token-01",
  pageLimit: 50,
};

const VALID_HEALTH_JSON = JSON.stringify({
  projectedSeq: 20,
  journalHeadSeq: 20,
  lag: 0,
  lagMillis: 8,
  invariantStatus: "PASS",
  projectionPhase: "Running",
  projectionHealth: "Healthy",
  dataSourceMode: "Live",
  violationCount: 0,
});

const VALID_SNAPSHOT_JSON = JSON.stringify({
  snapshotSeq: 20,
  projectionPhase: "Running",
  dataSourceMode: "Live",
  workOrders: [],
  lots: [],
  controlPlane: {
    singletonId: "control-plane",
    systemGeneration: 1,
    workOrderGenerations: {},
    lotGenerations: {},
    areaGenerations: {},
    excludedAreas: [],
    maxIssuedExpiresAtMillis: {},
    issuedTokenAudits: [],
    breakpointRules: [],
    updatedAtMillis: 1700001000000,
    lastGlobalSeq: 20,
  },
  areas: [],
  violations: [],
  limit: 50,
  offset: 0,
  custodyPools: [],
  deliveryTransfers: [],
  custodyReBatches: [],
  spatialSummary: {
    equipmentQueuedItems: 0,
    equipmentActiveItems: 0,
    custodyPoolItems: 0,
    inTransitItems: 0,
    equipmentQueuedAmountMinor: 0,
    equipmentActiveAmountMinor: 0,
    custodyPoolAmountMinor: 0,
    inTransitAmountMinor: 0,
    i11Status: "PASS",
  },
});

const VALID_CUSTODY_JSON = JSON.stringify({
  snapshotSeq: 20,
  projectionPhase: "Running",
  dataSourceMode: "Live",
  custodyPools: [],
  spatialSummary: {
    equipmentQueuedItems: 0,
    equipmentActiveItems: 0,
    custodyPoolItems: 0,
    inTransitItems: 0,
    equipmentQueuedAmountMinor: 0,
    equipmentActiveAmountMinor: 0,
    custodyPoolAmountMinor: 0,
    inTransitAmountMinor: 0,
    i11Status: "PASS",
  },
  limit: 50,
  offset: 0,
});

const VALID_TRANSFERS_JSON = JSON.stringify({
  snapshotSeq: 20,
  projectionPhase: "Running",
  dataSourceMode: "Live",
  transfers: [],
  reBatches: [],
  limit: 50,
  offset: 0,
});

function makeSseResponse(chunks: ReadonlyArray<string>, status = 200): Response {
  const encoder = new TextEncoder();
  const stream = new ReadableStream<Uint8Array>({
    start(controller): void {
      for (const c of chunks) {
        controller.enqueue(encoder.encode(c));
      }
      controller.close();
    },
  });
  return new Response(stream, {
    status,
    headers: { "Content-Type": "text/event-stream; charset=utf-8" },
  });
}

function requestUrl(input: string | URL | Request): string {
  if (typeof input === "string") {
    return input;
  }
  return input instanceof URL ? input.href : input.url;
}

describe("monitorTransport — Authenticated Fetch + ReadableStream SSE", () => {
  afterEach(() => {
    vi.restoreAllMocks();
  });

  it("parses standard SSE frames with LF and CRLF line endings", () => {
    const parsed = parseSseFrame('event: heartbeat\r\ndata: {"lastServedSeq":21,"observedAtMillis":1700001000001}');
    expect(parsed).toEqual({
      event: "heartbeat",
      data: '{"lastServedSeq":21,"observedAtMillis":1700001000001}',
    });
    expect(parseSseFrame(": keep-alive comment")).toBeUndefined();
  });

  it("sends Authorization Bearer header on health & snapshot fetch and fails closed on 401", async () => {
    const seenAuth: string[] = [];
    vi.stubGlobal(
      "fetch",
      vi.fn((input: string | URL | Request, init?: RequestInit): Promise<Response> => {
        const url = requestUrl(input);
        const hdrs = new Headers(init?.headers);
        seenAuth.push(hdrs.get("Authorization") ?? "");
        if (url.endsWith("/monitor/health")) {
          return Promise.resolve(new Response(VALID_HEALTH_JSON, { status: 200 }));
        }
        return Promise.resolve(new Response(VALID_SNAPSHOT_JSON, { status: 200 }));
      })
    );

    const okEvent = await fetchMonitorSnapshotAndHealth(TEST_CFG);
    expect(okEvent.type).toBe(MonitorStoreActionTypes.SnapshotLoaded);
    expect(seenAuth).toEqual([
      "Bearer monitor-read-token-01",
      "Bearer monitor-read-token-01",
    ]);

    vi.stubGlobal(
      "fetch",
      vi.fn((): Promise<Response> => Promise.resolve(new Response("unauthorized", { status: 401 })))
    );
    const failEvent = await fetchMonitorSnapshotAndHealth(TEST_CFG);
    expect(failEvent).toEqual({
      type: MonitorStoreActionTypes.SseMessage,
      message: {
        kind: "disconnected",
        code: MonitorRejectCodes.UI_HTTP_REQUEST_FAILED,
        detail: "HTTP health=401 snapshot=401",
      },
    });
  });

  it("transmits Bearer + Last-Event-ID on SSE stream, decodes heartbeat/patch, and halts immediately on malformed frame without emitting subsequent frames", async () => {
    const seenHeaders: Array<{ readonly auth: string; readonly lastId: string; readonly url: string }> = [];
    const sseFrames = [
      'event: heartbeat\ndata: {"lastServedSeq":21,"observedAtMillis":1700001000001}\n\n',
      `event: patch\ndata: {"seq":22,"table":"${MonitorTableNames.WorkOrderView}","key":"wo-1","op":"delete","view":null}\n\n`,
      'event: heartbeat\ndata: {"badField":1}\n\n',
      `event: patch\ndata: {"seq":23,"table":"${MonitorTableNames.WorkOrderView}","key":"wo-2","op":"delete","view":null}\n\n`,
    ];

    vi.stubGlobal(
      "fetch",
      vi.fn((input: string | URL | Request, init?: RequestInit): Promise<Response> => {
        const url = requestUrl(input);
        const hdrs = new Headers(init?.headers);
        seenHeaders.push({
          auth: hdrs.get("Authorization") ?? "",
          lastId: hdrs.get("Last-Event-ID") ?? "",
          url,
        });
        return Promise.resolve(makeSseResponse(sseFrames));
      })
    );

    const events: MonitorStoreEvent[] = [];
    await new Promise<void>((resolve) => {
      createSseObservable(TEST_CFG, 20).subscribe({
        next: (evt) => {
          events.push(evt);
        },
        complete: () => {
          resolve();
        },
      });
    });

    expect(seenHeaders).toEqual([
      {
        auth: "Bearer monitor-read-token-01",
        lastId: "20",
        url: "http://127.0.0.1:8082/monitor/stream?lastSeenSeq=20",
      },
    ]);
    // Exactly 3 events: 2 valid frames + 1 fatal malformed disconnect (4th frame & trailing EOF never emitted!)
    expect(events.length).toBe(3);
    expect(events[0]).toEqual({
      type: MonitorStoreActionTypes.SseMessage,
      message: { kind: "heartbeat", payload: { lastServedSeq: 21, observedAtMillis: 1700001000001 } },
    });
    expect(events[1]).toEqual({
      type: MonitorStoreActionTypes.SseMessage,
      message: {
        kind: "patch",
        payload: {
          seq: 22,
          table: MonitorTableNames.WorkOrderView,
          key: "wo-1",
          op: "delete",
          view: null,
        },
      },
    });
    const malformedEvt = events[2];
    expect(malformedEvt?.type).toBe(MonitorStoreActionTypes.SseMessage);
    if (malformedEvt?.type === MonitorStoreActionTypes.SseMessage) {
      expect(malformedEvt.message.kind).toBe("disconnected");
      if (malformedEvt.message.kind === "disconnected") {
        expect(malformedEvt.message.code).toBe(MonitorRejectCodes.UI_INVALID_SCHEMA_PAYLOAD);
      }
    }
  });

  it("treats server-initiated snapshot-required as a clean terminal event without trailing UI_SSE_STREAM_DISCONNECTED (P0-1)", async () => {
    vi.stubGlobal(
      "fetch",
      vi.fn((): Promise<Response> =>
        Promise.resolve(
          makeSseResponse([
            'event: snapshot-required\ndata: {"reason":"RETENTION_GAP","lastSeenSeq":5,"retentionFloorSeq":15,"lastServedSeq":21,"snapshotPath":"/monitor/snapshot"}\n\n',
          ])
        )
      )
    );
    const events: MonitorStoreEvent[] = [];
    await new Promise<void>((resolve) => {
      createSseObservable(TEST_CFG, 5).subscribe({
        next: (evt) => {
          events.push(evt);
        },
        complete: () => {
          resolve();
        },
      });
    });
    expect(events).toEqual([
      {
        type: MonitorStoreActionTypes.SseMessage,
        message: {
          kind: "snapshot-required",
          payload: {
            reason: "RETENTION_GAP",
            lastSeenSeq: 5,
            retentionFloorSeq: 15,
            lastServedSeq: 21,
            snapshotPath: "/monitor/snapshot",
          },
        },
      },
    ]);
  });

  it("cancels an open non-closing ReadableStream reader cleanly on unsubscribe (P0-2)", async () => {
    let streamCanceled = false;
    const openStream = new ReadableStream<Uint8Array>({
      start(controller): void {
        controller.enqueue(
          new TextEncoder().encode(
            'event: heartbeat\ndata: {"lastServedSeq":30,"observedAtMillis":1700001000010}\n\n'
          )
        );
      },
      cancel(): void {
        streamCanceled = true;
      },
    });

    vi.stubGlobal(
      "fetch",
      vi.fn((): Promise<Response> =>
        Promise.resolve(
          new Response(openStream, {
            status: 200,
            headers: { "Content-Type": "text/event-stream; charset=utf-8" },
          })
        )
      )
    );

    const events: MonitorStoreEvent[] = [];
    await new Promise<void>((resolve) => {
      const sub = createSseObservable(TEST_CFG, 20).subscribe({
        next: (evt) => {
          events.push(evt);
          sub.unsubscribe();
          resolve();
        },
      });
    });
    await new Promise<void>((resolve) => {
      setTimeout(resolve, 10);
    });

    expect(events.length).toBe(1);
    expect(streamCanceled).toBe(true);
  });

  it("chains snapshot hydration into authenticated SSE stream via createLiveMonitorStream and aborts cleanly", async () => {
    let aborted = false;
    vi.stubGlobal(
      "fetch",
      vi.fn((input: string | URL | Request, init?: RequestInit): Promise<Response> => {
        const url = requestUrl(input);
        if (url.endsWith("/monitor/health")) {
          return Promise.resolve(new Response(VALID_HEALTH_JSON, { status: 200 }));
        }
        if (url.includes("/monitor/snapshot")) {
          return Promise.resolve(new Response(VALID_SNAPSHOT_JSON, { status: 200 }));
        }
        init?.signal?.addEventListener("abort", () => {
          aborted = true;
        });
        return Promise.resolve(
          makeSseResponse(['event: heartbeat\ndata: {"lastServedSeq":25,"observedAtMillis":1700001000005}\n\n'])
        );
      })
    );

    const events: MonitorStoreEvent[] = [];
    await new Promise<void>((resolve) => {
      const sub = createLiveMonitorStream(TEST_CFG).subscribe({
        next: (evt) => {
          events.push(evt);
          if (events.length === 2) {
            sub.unsubscribe();
            resolve();
          }
        },
      });
    });

    expect(events[0]?.type).toBe(MonitorStoreActionTypes.SnapshotLoaded);
    expect(events[1]).toEqual({
      type: MonitorStoreActionTypes.SseMessage,
      message: { kind: "heartbeat", payload: { lastServedSeq: 25, observedAtMillis: 1700001000005 } },
    });
    expect(aborted).toBe(true);
  });

  it("aborts in-flight initial snapshot fetch cleanly if unsubscribed before resolution", async () => {
    let abortCount = 0;
    vi.stubGlobal(
      "fetch",
      vi.fn((_input: string | URL | Request, init?: RequestInit): Promise<Response> =>
        new Promise<Response>((_resolve, reject) => {
          init?.signal?.addEventListener("abort", () => {
            abortCount += 1;
            reject(new Error("aborted"));
          });
        })
      )
    );

    const events: MonitorStoreEvent[] = [];
    const sub = createLiveMonitorStream(TEST_CFG).subscribe((evt) => {
      events.push(evt);
    });
    sub.unsubscribe();
    await new Promise<void>((resolve) => {
      setTimeout(resolve, 10);
    });

    expect(abortCount).toBe(2);
    expect(events.length).toBe(0);
  });

  it("hydrates /monitor/health, /monitor/violations, /monitor/custody, /monitor/transfers, /monitor/timeline?aggregateId=..., and /monitor/lots/{id}/branches fail-closed with Bearer auth (P0-2, P0-3)", async () => {
    const requestedUrls: string[] = [];
    vi.stubGlobal(
      "fetch",
      vi.fn((input: string | URL | Request, init?: RequestInit): Promise<Response> => {
        const url = requestUrl(input);
        const hdrs = new Headers(init?.headers);
        expect(hdrs.get("Authorization")).toBe("Bearer monitor-read-token-01");
        requestedUrls.push(url);
        if (url.endsWith("/monitor/health")) {
          return Promise.resolve(new Response(VALID_HEALTH_JSON, { status: 200 }));
        }
        if (url.includes("/monitor/violations")) {
          return Promise.resolve(
            new Response(JSON.stringify({ limit: 50, offset: 0, violations: [] }), { status: 200 })
          );
        }
        if (url.includes("/monitor/custody")) {
          return Promise.resolve(new Response(VALID_CUSTODY_JSON, { status: 200 }));
        }
        if (url.includes("/monitor/transfers")) {
          return Promise.resolve(new Response(VALID_TRANSFERS_JSON, { status: 200 }));
        }
        if (url.includes("/monitor/timeline?aggregateId=")) {
          return Promise.resolve(
            new Response(
              JSON.stringify({
                aggregateId: "WO-1",
                fromSeq: 0,
                limit: 50,
                entries: [
                  {
                    globalSeq: 12,
                    occurredAtMillis: 1700001000012,
                    correlationId: "WO-1",
                    lane: "JUDGMENT",
                    aggregateType: "WorkOrder",
                    aggregateId: "WO-1",
                    eventType: "wo.WorkOrderActivated.v1",
                    summary: "activated",
                  },
                  {
                    globalSeq: 5,
                    occurredAtMillis: 1700001000005,
                    correlationId: "control-plane",
                    lane: "CONTROL",
                    aggregateType: "ControlPlane",
                    aggregateId: "control-plane",
                    eventType: "cp.BreakpointPolicyUpserted.v1",
                    summary: "bp rule",
                  },
                ],
              }),
              { status: 200 }
            )
          );
        }
        return Promise.resolve(
          new Response(
            JSON.stringify({
              originalLotId: "LOT-1",
              edges: [],
              branches: [],
              limit: 50,
              offset: 0,
            }),
            { status: 200 }
          )
        );
      })
    );

    const evt = await fetchLiveAuxiliaryViews(TEST_CFG, ["LOT-1"], ["control-plane", "WO-1"]);
    expect(requestedUrls).toEqual([
      "http://127.0.0.1:8082/monitor/health",
      "http://127.0.0.1:8082/monitor/violations?limit=50&offset=0",
      "http://127.0.0.1:8082/monitor/custody?limit=50&offset=0",
      "http://127.0.0.1:8082/monitor/transfers?limit=50&offset=0",
      "http://127.0.0.1:8082/monitor/timeline?aggregateId=control-plane&limit=50",
      "http://127.0.0.1:8082/monitor/timeline?aggregateId=WO-1&limit=50",
      "http://127.0.0.1:8082/monitor/lots/LOT-1/branches",
    ]);
    expect(evt?.type).toBe(MonitorStoreActionTypes.AuxViewsLoaded);
    if (evt?.type === MonitorStoreActionTypes.AuxViewsLoaded) {
      expect(evt.timeline.map((t) => t.globalSeq)).toEqual([5, 12]);
      expect(evt.health.projectedSeq).toBe(20);
      expect(evt.violations).toEqual([]);
      expect(evt.custodyPools).toEqual([]);
      expect(evt.deliveryTransfers).toEqual([]);
      expect(evt.spatialSummary?.i11Status).toBe("PASS");
    }

    // Fail-closed check: malformed /monitor/custody payload MUST emit disconnected (never swallow!)
    vi.stubGlobal(
      "fetch",
      vi.fn((input: string | URL | Request): Promise<Response> => {
        const url = requestUrl(input);
        if (url.endsWith("/monitor/health")) {
          return Promise.resolve(new Response(VALID_HEALTH_JSON, { status: 200 }));
        }
        if (url.includes("/monitor/violations")) {
          return Promise.resolve(
            new Response(JSON.stringify({ limit: 50, offset: 0, violations: [] }), { status: 200 })
          );
        }
        if (url.includes("/monitor/custody")) {
          return Promise.resolve(new Response(JSON.stringify({ badCustody: true }), { status: 200 }));
        }
        if (url.includes("/monitor/transfers")) {
          return Promise.resolve(new Response(VALID_TRANSFERS_JSON, { status: 200 }));
        }
        return Promise.resolve(
          new Response(
            JSON.stringify({ originalLotId: "LOT-1", edges: [], branches: [], limit: 50, offset: 0 }),
            { status: 200 }
          )
        );
      })
    );
    const badCustody = await fetchLiveAuxiliaryViews(TEST_CFG, ["LOT-1"], []);
    expect(badCustody?.type).toBe(MonitorStoreActionTypes.SseMessage);
    if (badCustody?.type === MonitorStoreActionTypes.SseMessage) {
      expect(badCustody.message.kind).toBe("disconnected");
      if (badCustody.message.kind === "disconnected") {
        expect(badCustody.message.code).toBe(MonitorRejectCodes.UI_INVALID_SCHEMA_PAYLOAD);
      }
    }

    // Fail-closed check: malformed /monitor/lots/{id}/branches payload MUST emit disconnected (never swallow!)
    vi.stubGlobal(
      "fetch",
      vi.fn((input: string | URL | Request): Promise<Response> => {
        const url = requestUrl(input);
        if (url.endsWith("/monitor/health")) {
          return Promise.resolve(new Response(VALID_HEALTH_JSON, { status: 200 }));
        }
        if (url.includes("/monitor/violations")) {
          return Promise.resolve(
            new Response(JSON.stringify({ limit: 50, offset: 0, violations: [] }), { status: 200 })
          );
        }
        if (url.includes("/monitor/custody")) {
          return Promise.resolve(new Response(VALID_CUSTODY_JSON, { status: 200 }));
        }
        if (url.includes("/monitor/transfers")) {
          return Promise.resolve(new Response(VALID_TRANSFERS_JSON, { status: 200 }));
        }
        return Promise.resolve(
          new Response(JSON.stringify({ originalLotId: "LOT-1", edges: [], branches: [] }), {
            status: 200,
          })
        );
      })
    );
    const badAux = await fetchLiveAuxiliaryViews(TEST_CFG, ["LOT-1"], []);
    expect(badAux?.type).toBe(MonitorStoreActionTypes.SseMessage);
    if (badAux?.type === MonitorStoreActionTypes.SseMessage) {
      expect(badAux.message.kind).toBe("disconnected");
      if (badAux.message.kind === "disconnected") {
        expect(badAux.message.code).toBe(MonitorRejectCodes.UI_INVALID_SCHEMA_PAYLOAD);
      }
    }
  });

  it("dispatches Control-Plane HTTP actions with Bearer token and decodes 200 OK & 404 BREAKPOINT_HOLD_NOT_FOUND fail-closed", async () => {
    const ctrlCfg: ControlPlaneConfig = {
      baseUrl: "http://127.0.0.1:8081",
      controlToken: "ctrl-token-99",
    };
    const seen: Array<{ readonly url: string; readonly auth: string; readonly method: string }> = [];
    vi.stubGlobal(
      "fetch",
      vi.fn((input: string | URL | Request, init?: RequestInit): Promise<Response> => {
        const url = requestUrl(input);
        const hdrs = new Headers(init?.headers);
        seen.push({
          url,
          auth: hdrs.get("Authorization") ?? "",
          method: init?.method ?? "",
        });
        if (url.endsWith("/breakpoints/release")) {
          return Promise.resolve(
            new Response(
              JSON.stringify({
                error: "BREAKPOINT_HOLD_NOT_FOUND",
                message: "BREAKPOINT_HOLD_NOT_FOUND",
              }),
              { status: 404 }
            )
          );
        }
        return Promise.resolve(
          new Response(
            JSON.stringify({ ruleCount: 2, ruleIds: ["BP-RULE-GATE", "BP-LOT-2-NODE-EXIT"] }),
            { status: 200 }
          )
        );
      })
    );

    const okRes = await executeControlHttpAction(ctrlCfg, {
      actionKind: "UpsertBreakpointPolicy",
      operatorId: "op-admin",
      reason: "set rule",
      workOrderId: "WO-1",
      lotId: "LOT-2",
      holdId: "",
      targetNodeId: "NODE-EXIT",
      expectedAreas: ["AREA-01"],
    });
    expect(okRes).toEqual({
      type: MonitorStoreActionTypes.ControlActionResult,
      ok: true,
      summary: "BP POLICY LOT-2→NODE-EXIT saved (2 active rules: BP-RULE-GATE, BP-LOT-2-NODE-EXIT)",
    });

    const errRes = await executeControlHttpAction(ctrlCfg, {
      actionKind: "ReleaseBreakpoint",
      operatorId: "op-admin",
      reason: "double release",
      workOrderId: "WO-1",
      lotId: "LOT-1",
      holdId: "HOLD-BP-1",
      targetNodeId: "NODE-PROC",
      expectedAreas: ["AREA-01"],
    });
    expect(errRes).toEqual({
      type: MonitorStoreActionTypes.ControlActionResult,
      ok: false,
      code: MonitorRejectCodes.UI_CONTROL_ACTION_FAILED,
      detail: "HTTP 404: BREAKPOINT_HOLD_NOT_FOUND",
    });
    expect(seen).toEqual([
      {
        url: "http://127.0.0.1:8081/control/breakpoints/policies",
        auth: "Bearer ctrl-token-99",
        method: "POST",
      },
      {
        url: "http://127.0.0.1:8081/control/lots/LOT-1/breakpoints/release",
        auth: "Bearer ctrl-token-99",
        method: "POST",
      },
    ]);
  });

  it("does not open /monitor/stream or aux polling when initial snapshot/health reports Rebuilding", async () => {
    const requestedUrls: string[] = [];
    const rebuildingHealth = JSON.stringify({
      projectedSeq: 0,
      journalHeadSeq: 20,
      lag: 20,
      lagMillis: 0,
      invariantStatus: "PASS",
      projectionPhase: "Rebuilding",
      projectionHealth: "Lagging",
      dataSourceMode: "Replay",
      violationCount: 0,
    });
    vi.stubGlobal(
      "fetch",
      vi.fn((input: string | URL | Request): Promise<Response> => {
        const url = requestUrl(input);
        requestedUrls.push(url);
        if (url.endsWith("/monitor/health")) {
          return Promise.resolve(new Response(rebuildingHealth, { status: 200 }));
        }
        return Promise.resolve(new Response(VALID_SNAPSHOT_JSON, { status: 200 }));
      })
    );

    const events: MonitorStoreEvent[] = [];
    await new Promise<void>((resolve) => {
      createLiveMonitorStream(TEST_CFG).subscribe({
        next: (evt) => {
          events.push(evt);
        },
        complete: () => {
          resolve();
        },
      });
    });

    expect(events.length).toBe(1);
    expect(events[0]?.type).toBe(MonitorStoreActionTypes.SnapshotLoaded);
    expect(requestedUrls).toEqual([
      "http://127.0.0.1:8082/monitor/health",
      "http://127.0.0.1:8082/monitor/snapshot?limit=50&offset=0",
    ]);
  });

  it("emits aux disconnected event without swallowing AND aborts SSE + stops aux polling (R3-P0)", async () => {
    let sseAborted = false;
    let healthCalls = 0;
    vi.stubGlobal(
      "fetch",
      vi.fn((input: string | URL | Request, init?: RequestInit): Promise<Response> => {
        const url = requestUrl(input);
        if (url.endsWith("/monitor/health")) {
          healthCalls += 1;
          return healthCalls === 1
            ? Promise.resolve(new Response(VALID_HEALTH_JSON, { status: 200 }))
            : Promise.resolve(new Response("server error", { status: 500 }));
        }
        if (url.includes("/monitor/snapshot")) {
          return Promise.resolve(new Response(VALID_SNAPSHOT_JSON, { status: 200 }));
        }
        if (url.includes("/monitor/violations")) {
          return Promise.resolve(
            new Response(JSON.stringify({ limit: 50, offset: 0, violations: [] }), { status: 200 })
          );
        }
        if (url.includes("/monitor/custody")) {
          return Promise.resolve(new Response(VALID_CUSTODY_JSON, { status: 200 }));
        }
        if (url.includes("/monitor/transfers")) {
          return Promise.resolve(new Response(VALID_TRANSFERS_JSON, { status: 200 }));
        }
        if (url.includes("/monitor/stream")) {
          init?.signal?.addEventListener("abort", () => {
            sseAborted = true;
          });
          const openStream = new ReadableStream<Uint8Array>({
            start(): void {
              // Stays open until aborted when aux fails
            },
          });
          return Promise.resolve(
            new Response(openStream, {
              status: 200,
              headers: { "Content-Type": "text/event-stream; charset=utf-8" },
            })
          );
        }
        return Promise.resolve(
          new Response(JSON.stringify({ aggregateId: "control-plane", fromSeq: 0, limit: 50, entries: [] }), {
            status: 200,
          })
        );
      })
    );

    const events: MonitorStoreEvent[] = [];
    await new Promise<void>((resolve) => {
      createLiveMonitorStream(TEST_CFG).subscribe({
        next: (evt) => {
          events.push(evt);
        },
        complete: () => {
          resolve();
        },
      });
    });

    expect(sseAborted).toBe(true);
    expect(events.length).toBe(2);
    expect(events[0]?.type).toBe(MonitorStoreActionTypes.SnapshotLoaded);
    expect(events[1]?.type).toBe(MonitorStoreActionTypes.SseMessage);
    if (events[1]?.type === MonitorStoreActionTypes.SseMessage) {
      expect(events[1].message.kind).toBe("disconnected");
      if (events[1].message.kind === "disconnected") {
        expect(events[1].message.code).toBe(MonitorRejectCodes.UI_HTTP_REQUEST_FAILED);
      }
    }
  });

  it("emits runtime AuxViewsLoaded(Rebuilding) AND aborts SSE + completes stream cleanly (R3-P1)", async () => {
    let sseAborted = false;
    let healthCalls = 0;
    const rebuildingHealth = JSON.stringify({
      projectedSeq: 0,
      journalHeadSeq: 20,
      lag: 20,
      lagMillis: 0,
      invariantStatus: "PASS",
      projectionPhase: "Rebuilding",
      projectionHealth: "Lagging",
      dataSourceMode: "Replay",
      violationCount: 0,
    });
    vi.stubGlobal(
      "fetch",
      vi.fn((input: string | URL | Request, init?: RequestInit): Promise<Response> => {
        const url = requestUrl(input);
        if (url.endsWith("/monitor/health")) {
          healthCalls += 1;
          return healthCalls === 1
            ? Promise.resolve(new Response(VALID_HEALTH_JSON, { status: 200 }))
            : Promise.resolve(new Response(rebuildingHealth, { status: 200 }));
        }
        if (url.includes("/monitor/snapshot")) {
          return Promise.resolve(new Response(VALID_SNAPSHOT_JSON, { status: 200 }));
        }
        if (url.includes("/monitor/violations")) {
          return Promise.resolve(
            new Response(JSON.stringify({ limit: 50, offset: 0, violations: [] }), { status: 200 })
          );
        }
        if (url.includes("/monitor/custody")) {
          return Promise.resolve(new Response(VALID_CUSTODY_JSON, { status: 200 }));
        }
        if (url.includes("/monitor/transfers")) {
          return Promise.resolve(new Response(VALID_TRANSFERS_JSON, { status: 200 }));
        }
        if (url.includes("/monitor/stream")) {
          init?.signal?.addEventListener("abort", () => {
            sseAborted = true;
          });
          const openStream = new ReadableStream<Uint8Array>({
            start(): void {
              // Stays open until aborted on runtime Rebuilding
            },
          });
          return Promise.resolve(
            new Response(openStream, {
              status: 200,
              headers: { "Content-Type": "text/event-stream; charset=utf-8" },
            })
          );
        }
        return Promise.resolve(
          new Response(JSON.stringify({ aggregateId: "control-plane", fromSeq: 0, limit: 50, entries: [] }), {
            status: 200,
          })
        );
      })
    );

    const events: MonitorStoreEvent[] = [];
    await new Promise<void>((resolve) => {
      createLiveMonitorStream(TEST_CFG).subscribe({
        next: (evt) => {
          events.push(evt);
        },
        complete: () => {
          resolve();
        },
      });
    });

    expect(sseAborted).toBe(true);
    expect(events.length).toBe(2);
    expect(events[0]?.type).toBe(MonitorStoreActionTypes.SnapshotLoaded);
    expect(events[1]?.type).toBe(MonitorStoreActionTypes.AuxViewsLoaded);
    if (events[1]?.type === MonitorStoreActionTypes.AuxViewsLoaded) {
      expect(events[1].health.projectionPhase).toBe("Rebuilding");
    }
  });

  it("aborts SSE and enters honest Rebuilding when /monitor/custody or /monitor/transfers reports Rebuilding while /monitor/health is still Running (Finding #1)", async () => {
    const rebuildingCustody = JSON.stringify({
      snapshotSeq: 0,
      projectionPhase: "Rebuilding",
      dataSourceMode: "Replay",
      custodyPools: [],
      spatialSummary: {
        equipmentQueuedItems: 0,
        equipmentActiveItems: 0,
        custodyPoolItems: 0,
        inTransitItems: 0,
        equipmentQueuedAmountMinor: 0,
        equipmentActiveAmountMinor: 0,
        custodyPoolAmountMinor: 0,
        inTransitAmountMinor: 0,
        i11Status: "PASS",
      },
      limit: 50,
      offset: 0,
    });
    const rebuildingTransfers = JSON.stringify({
      snapshotSeq: 0,
      projectionPhase: "Rebuilding",
      dataSourceMode: "Replay",
      transfers: [],
      reBatches: [],
      limit: 50,
      offset: 0,
    });

    for (const which of ["custody", "transfers"] as const) {
      let sseAborted = false;
      vi.stubGlobal(
        "fetch",
        vi.fn((input: string | URL | Request, init?: RequestInit): Promise<Response> => {
          const url = requestUrl(input);
          if (url.endsWith("/monitor/health")) {
            return Promise.resolve(new Response(VALID_HEALTH_JSON, { status: 200 }));
          }
          if (url.includes("/monitor/snapshot")) {
            return Promise.resolve(new Response(VALID_SNAPSHOT_JSON, { status: 200 }));
          }
          if (url.includes("/monitor/violations")) {
            return Promise.resolve(
              new Response(JSON.stringify({ limit: 50, offset: 0, violations: [] }), { status: 200 })
            );
          }
          if (url.includes("/monitor/custody")) {
            return Promise.resolve(
              new Response(which === "custody" ? rebuildingCustody : VALID_CUSTODY_JSON, { status: 200 })
            );
          }
          if (url.includes("/monitor/transfers")) {
            return Promise.resolve(
              new Response(which === "transfers" ? rebuildingTransfers : VALID_TRANSFERS_JSON, { status: 200 })
            );
          }
          if (url.includes("/monitor/stream")) {
            init?.signal?.addEventListener("abort", () => {
              sseAborted = true;
            });
            const openStream = new ReadableStream<Uint8Array>({
              start(): void {
                // Remains open until aborted on Rebuilding
              },
            });
            return Promise.resolve(
              new Response(openStream, {
                status: 200,
                headers: { "Content-Type": "text/event-stream; charset=utf-8" },
              })
            );
          }
          return Promise.resolve(
            new Response(JSON.stringify({ aggregateId: "control-plane", fromSeq: 0, limit: 50, entries: [] }), {
              status: 200,
            })
          );
        })
      );

      const events: MonitorStoreEvent[] = [];
      await new Promise<void>((resolve) => {
        createLiveMonitorStream(TEST_CFG).subscribe({
          next: (evt) => {
            events.push(evt);
          },
          complete: () => {
            resolve();
          },
        });
      });

      expect(sseAborted).toBe(true);
      expect(events.length).toBe(2);
      const reduced = events.reduce(reduceMonitorStore, INITIAL_MONITOR_STORE_STATE);
      expect(reduced.ui.dataSourceMode).toBe("Replay");
      expect(reduced.ui.connectionState).toBe("SnapshotRequired");
      expect(reduced.health?.projectionPhase).toBe("Rebuilding");
      expect(reduced.custodyPools).toEqual([]);
      expect(reduced.deliveryTransfers).toEqual([]);
    }
  });

  it("rejects non-rebuilding aux payload with dataSourceMode!=Live and guards spatial state against stale snapshotSeq rollback (Finding #1)", () => {
    const fixture = loadBuiltInReplayFixture();
    if (fixture === undefined) {
      throw new Error("expected fixture");
    }
    const liveHealth = { ...fixture.health, dataSourceMode: "Live" as const };
    const liveSnap = { ...fixture.snapshot, dataSourceMode: "Live" as const };
    const loaded = reduceMonitorStore(INITIAL_MONITOR_STORE_STATE, {
      type: MonitorStoreActionTypes.SnapshotLoaded,
      health: liveHealth,
      snapshot: liveSnap,
    });

    // Apply newer SSE DeliveryTransferView delete at seq=490 -> deliveryTransfers becomes []
    const delPatch = decodeValue(
      {
        seq: 490,
        table: MonitorTableNames.DeliveryTransferView,
        key: "XFER-901",
        op: "delete",
        view: null,
      },
      SsePatchEnvelopeSchema
    );
    expect(delPatch.ok).toBe(true);
    if (!delPatch.ok) {
      return;
    }
    const afterSse = reduceMonitorStore(loaded, {
      type: MonitorStoreActionTypes.SseMessage,
      message: { kind: "patch", payload: delPatch.value },
    });
    expect(afterSse.lastEventSeq).toBe(490);
    expect(afterSse.deliveryTransfers).toEqual([]);
    expect(afterSse.spatialSummary.inTransitItems).toBe(0);

    // Stale aux poll at snapshotSeq=482 (< 490) MUST NOT overwrite newer SSE spatial state
    const afterStalePoll = reduceMonitorStore(afterSse, {
      type: MonitorStoreActionTypes.AuxViewsLoaded,
      health: liveHealth,
      violations: [],
      timeline: [],
      branches: [],
      splitMergeEdges: [],
      custodyPools: [],
      spatialSummary: { ...liveSnap.spatialSummary, custodyPoolItems: 999 },
      custodyProjectionPhase: "Running",
      custodyDataSourceMode: "Live",
      custodySnapshotSeq: 482,
      deliveryTransfers: liveSnap.deliveryTransfers,
      custodyReBatches: [],
      transfersProjectionPhase: "Running",
      transfersDataSourceMode: "Live",
      transfersSnapshotSeq: 482,
    });
    expect(afterStalePoll.lastRejectCode).toBeUndefined();
    expect(afterStalePoll.custodyPools.length).toBe(2);
    expect(afterStalePoll.deliveryTransfers).toEqual([]);
    expect(afterStalePoll.spatialSummary.custodyPoolItems).toBe(53);

    // Fresh aux poll at snapshotSeq=490 (>= 490) with dataSourceMode="Replay" MUST reject UI_PATCH_MODE_MISMATCH atomically
    const afterModeMismatch = reduceMonitorStore(afterSse, {
      type: MonitorStoreActionTypes.AuxViewsLoaded,
      health: liveHealth,
      violations: [],
      timeline: [],
      branches: [],
      splitMergeEdges: [],
      custodyPools: [],
      spatialSummary: liveSnap.spatialSummary,
      custodyProjectionPhase: "Running",
      custodyDataSourceMode: "Replay",
      custodySnapshotSeq: 490,
      deliveryTransfers: liveSnap.deliveryTransfers,
      custodyReBatches: [],
      transfersProjectionPhase: "Running",
      transfersDataSourceMode: "Live",
      transfersSnapshotSeq: 490,
    });
    expect(afterModeMismatch.lastRejectCode).toBe(MonitorRejectCodes.UI_PATCH_MODE_MISMATCH);
    expect(afterModeMismatch.custodyPools.length).toBe(2);
    expect(afterModeMismatch.deliveryTransfers).toEqual([]);
  });

  it("preserves sticky FAIL_HALTED spatialSummary across Rebuilding and disarms armed Control on cross-endpoint Halted/FAIL_HALTED races (Finding #1 / R-20 / R-24)", () => {
    const fixture = loadBuiltInReplayFixture();
    if (fixture === undefined) {
      throw new Error("expected fixture");
    }
    const liveHealth = { ...fixture.health, dataSourceMode: "Live" as const };
    const liveSnap = { ...fixture.snapshot, dataSourceMode: "Live" as const };

    // 1. SnapshotLoaded Rebuilding with incoming FAIL_HALTED preserves sticky i11Status="FAIL_HALTED"
    const rebuildFromHaltedSnap = reduceMonitorStore(INITIAL_MONITOR_STORE_STATE, {
      type: MonitorStoreActionTypes.SnapshotLoaded,
      health: {
        ...liveHealth,
        projectionPhase: "Rebuilding",
        invariantStatus: "FAIL_HALTED",
        dataSourceMode: "Replay",
      },
      snapshot: {
        ...liveSnap,
        snapshotSeq: 0,
        projectionPhase: "Rebuilding",
        dataSourceMode: "Replay",
        custodyPools: [],
        deliveryTransfers: [],
        custodyReBatches: [],
        spatialSummary: {
          equipmentQueuedItems: 0,
          equipmentActiveItems: 0,
          custodyPoolItems: 0,
          inTransitItems: 0,
          equipmentQueuedAmountMinor: 0,
          equipmentActiveAmountMinor: 0,
          custodyPoolAmountMinor: 0,
          inTransitAmountMinor: 0,
          i11Status: "FAIL_HALTED",
        },
      },
    });
    expect(rebuildFromHaltedSnap.ui.dataSourceMode).toBe("Replay");
    expect(rebuildFromHaltedSnap.ui.connectionState).toBe("SnapshotRequired");
    expect(rebuildFromHaltedSnap.ui.controlChannelEnabled).toBe(false);
    expect(rebuildFromHaltedSnap.spatialSummary.i11Status).toBe("FAIL_HALTED");
    expect(rebuildFromHaltedSnap.spatialSummary.custodyPoolItems).toBe(0);
    expect(rebuildFromHaltedSnap.health?.invariantStatus).toBe("FAIL_HALTED");

    // 2. Armed Live Control + AuxViewsLoaded entering Rebuilding from halted spatialSummary preserves FAIL_HALTED
    const liveLoaded = reduceMonitorStore(INITIAL_MONITOR_STORE_STATE, {
      type: MonitorStoreActionTypes.SnapshotLoaded,
      health: liveHealth,
      snapshot: liveSnap,
    });
    const armedLive = reduceMonitorStore(liveLoaded, {
      type: MonitorStoreActionTypes.SwitchMode,
      cmd: {
        modeAction: "EnableControl",
        targetReplaySeq: 0,
        controlTokenValid: true,
        controlTokenRoleMatches: true,
      },
    });
    expect(armedLive.ui.controlChannelEnabled).toBe(true);

    const auxRebuildHalted = reduceMonitorStore(armedLive, {
      type: MonitorStoreActionTypes.AuxViewsLoaded,
      health: liveHealth,
      violations: [],
      timeline: [],
      branches: [],
      splitMergeEdges: [],
      custodyProjectionPhase: "Rebuilding",
      custodyDataSourceMode: "Replay",
      custodySnapshotSeq: 0,
      custodyPools: [],
      spatialSummary: {
        equipmentQueuedItems: 0,
        equipmentActiveItems: 0,
        custodyPoolItems: 0,
        inTransitItems: 0,
        equipmentQueuedAmountMinor: 0,
        equipmentActiveAmountMinor: 0,
        custodyPoolAmountMinor: 0,
        inTransitAmountMinor: 0,
        i11Status: "FAIL_HALTED",
      },
    });
    expect(auxRebuildHalted.ui.dataSourceMode).toBe("Replay");
    expect(auxRebuildHalted.ui.connectionState).toBe("SnapshotRequired");
    expect(auxRebuildHalted.ui.controlChannelEnabled).toBe(false);
    expect(auxRebuildHalted.spatialSummary.i11Status).toBe("FAIL_HALTED");
    expect(auxRebuildHalted.health?.invariantStatus).toBe("FAIL_HALTED");

    // 3. Cross-endpoint Promise.all race: health is Running/PASS, while snapshot/custody/transfers reports Halted or FAIL_HALTED
    const raceCases = [
      reduceMonitorStore(armedLive, {
        type: MonitorStoreActionTypes.SnapshotLoaded,
        health: liveHealth,
        snapshot: { ...liveSnap, projectionPhase: "Halted" },
      }),
      reduceMonitorStore(armedLive, {
        type: MonitorStoreActionTypes.SnapshotLoaded,
        health: liveHealth,
        snapshot: {
          ...liveSnap,
          spatialSummary: { ...liveSnap.spatialSummary, i11Status: "FAIL_HALTED" },
        },
      }),
      reduceMonitorStore(armedLive, {
        type: MonitorStoreActionTypes.AuxViewsLoaded,
        health: liveHealth,
        violations: [],
        timeline: [],
        branches: [],
        splitMergeEdges: [],
        custodyProjectionPhase: "Halted",
        custodyDataSourceMode: "Live",
        custodySnapshotSeq: 490,
      }),
      reduceMonitorStore(armedLive, {
        type: MonitorStoreActionTypes.AuxViewsLoaded,
        health: liveHealth,
        violations: [],
        timeline: [],
        branches: [],
        splitMergeEdges: [],
        transfersProjectionPhase: "Halted",
        transfersDataSourceMode: "Live",
        transfersSnapshotSeq: 490,
      }),
      reduceMonitorStore(armedLive, {
        type: MonitorStoreActionTypes.AuxViewsLoaded,
        health: liveHealth,
        violations: [],
        timeline: [],
        branches: [],
        splitMergeEdges: [],
        spatialSummary: { ...liveSnap.spatialSummary, i11Status: "FAIL_HALTED" },
        custodyProjectionPhase: "Running",
        custodyDataSourceMode: "Live",
        custodySnapshotSeq: 490,
      }),
      reduceMonitorStore(INITIAL_MONITOR_STORE_STATE, {
        type: MonitorStoreActionTypes.ReplayFixtureLoaded,
        fixture: {
          ...fixture,
          snapshot: {
            ...fixture.snapshot,
            spatialSummary: { ...fixture.snapshot.spatialSummary, i11Status: "FAIL_HALTED" },
          },
        },
      }),
    ];

    for (const raced of raceCases) {
      expect(raced.ui.connectionState).toBe("ProjectionHalted");
      expect(raced.ui.controlChannelEnabled).toBe(false);
    }
  });
});

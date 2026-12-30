import { StrictMode } from "react";
import { act, fireEvent, render, screen } from "@testing-library/react";
import { Subject } from "rxjs";
import { afterEach, describe, expect, it, vi } from "vitest";
import { App } from "../App";
import {
  MonitorRejectCodes,
  MonitorStoreActionTypes,
  MonitorTableNames,
} from "../protocol/monitorConstants";
import {
  MonarchReplayFixtureSchema,
  MonitorHealthResponseSchema,
  MonitorSnapshotResponseSchema,
  SsePatchEnvelopeSchema,
  type MonitorHealthResponse,
  type MonitorSnapshotResponse,
} from "../protocol/readSideApiSchemas";
import {
  EMPTY_SPATIAL_CONSERVATION_SUMMARY,
  decodeJson,
  decodeValue,
} from "../protocol/readSideSchemas";
import {
  INITIAL_MONITOR_STORE_STATE,
  MonitorRxStore,
  type MonitorStoreEvent,
} from "./monitorStore";
import { executeEquipmentControlHttpAction } from "./controlPlaneClient";
import { deriveConnectionStateFromHealth } from "./monitorStoreHelpers";

function buildHealth(overrides: Record<string, unknown> = {}): MonitorHealthResponse {
  const decoded = decodeValue(
    {
      projectedSeq: 50,
      journalHeadSeq: 50,
      lag: 0,
      lagMillis: 12,
      invariantStatus: "PASS",
      projectionPhase: "Running",
      projectionHealth: "Healthy",
      dataSourceMode: "Live",
      violationCount: 0,
      ...overrides,
    },
    MonitorHealthResponseSchema
  );
  if (!decoded.ok) {
    throw new Error(decoded.detail);
  }
  return decoded.value;
}

function makeWorkOrderPayload(workOrderId: string, deltaItemsOverride = 0): Record<string, unknown> {
  return {
    identity: {
      workOrderId,
      activationKey: `act-${workOrderId}`,
      paramFingerprint: `fp-${workOrderId}`,
      phase: "Active",
      totalRegisteredItemsKnown: true,
      totalRegisteredAmountKnown: true,
    },
    items: {
      totalRegisteredItems: 100,
      scannedItems: 100,
      unscannedItems: 0,
      dispatchedItems: 100 + deltaItemsOverride,
      businessRejectedItems: 0,
      completedItems: 40,
      failedItems: 5,
      uncertainHeldItems: 5,
      inFlightItems: 35,
      pendingBreakpointItems: 15,
    },
    amounts: {
      totalRegisteredAmountMinor: 10000,
      scannedAmountMinor: 10000,
      unscannedAmountMinor: 0,
      dispatchedAmountMinor: 10000,
      businessRejectedAmountMinor: 0,
      completedAmountMinor: 4000,
      failedAmountMinor: 500,
      uncertainHeldAmountMinor: 500,
      inFlightAmountMinor: 3500,
      pendingBreakpointAmountMinor: 1500,
    },
    conwip: {
      conwipMaxInFlightItems: 80,
      conwipMaxInFlightBytes: 65536,
      conwipActiveWipBytes: 4096,
      feederCursorSortKey: "k-100",
      feederCursorEpoch: 1,
      feederBlockedBy: "None",
      updatedAtMillis: 1700001000000,
      lastGlobalSeq: 50,
    },
  };
}

function buildSnapshot(
  deltaItemsOverride = 0,
  extra: Record<string, unknown> = {}
): MonitorSnapshotResponse {
  const decoded = decodeValue(
    {
      snapshotSeq: 50,
      projectionPhase: "Running",
      dataSourceMode: "Live",
      workOrders: [makeWorkOrderPayload("wo-golden-1", deltaItemsOverride)],
      lots: [],
      controlPlane: {
        singletonId: "control-plane",
        systemGeneration: 2,
        workOrderGenerations: { "wo-golden-1": 1 },
        lotGenerations: {},
        areaGenerations: { "area-01": 2 },
        excludedAreas: [],
        maxIssuedExpiresAtMillis: {},
        issuedTokenAudits: [],
        breakpointRules: [],
        updatedAtMillis: 1700001000000,
        lastGlobalSeq: 50,
      },
      areas: [
        {
          areaId: "area-01",
          maxItems: 500,
          maxBytes: 65536,
          maxBatchItems: 100,
          maxConcurrentBatches: 4,
          allocatedItems: 100,
          queuedItems: 25,
          inFlightItems: 75,
          usedBytes: 4096,
          queuedBatches: [],
          units: [
            {
              equipmentId: "eq-01",
              areaId: "area-01",
              executionState: "Idle",
              occupancyPhase: "Available",
              taskRunEpoch: 1,
              transitionEpoch: 1,
              heartbeatLost: false,
              verificationRequired: false,
              keepAliveAlert: false,
              pendingOutboxCount: 0,
              capabilities: ["Abort", "GracefulStop", "Pause", "Prepare", "Resume", "Start"],
            },
            {
              equipmentId: "eq-02",
              areaId: "area-01",
              executionState: "Running",
              occupancyPhase: "Occupied",
              activeAreaBatchId: "eab-01",
              taskRunEpoch: 2,
              transitionEpoch: 2,
              heartbeatLost: false,
              verificationRequired: false,
              keepAliveAlert: false,
              pendingOutboxCount: 0,
              capabilities: ["Abort", "GracefulStop", "Pause", "Prepare", "Resume", "Start"],
            },
          ],
          updatedAtMillis: 1700001000000,
          lastGlobalSeq: 50,
          maintenanceMode: "Normal",
        },
      ],
      violations: [],
      limit: 50,
      offset: 0,
      custodyPools: [],
      deliveryTransfers: [],
      custodyReBatches: [],
      spatialSummary: EMPTY_SPATIAL_CONSERVATION_SUMMARY,
      ...extra,
    },
    MonitorSnapshotResponseSchema
  );
  if (!decoded.ok) {
    throw new Error(decoded.detail);
  }
  return decoded.value;
}

describe("MonitorRxStore & Golden Exemplar UI (React + RxJS Observable)", () => {
  afterEach(() => {
    vi.restoreAllMocks();
  });

  it("hydrates from RxJS stream, updates live conservation & DEV counts, preserves row order, and guards stale seq", () => {
    const external$ = new Subject<MonitorStoreEvent>();
    const store = new MonitorRxStore(INITIAL_MONITOR_STORE_STATE, external$);
    const observedSeqs: number[] = [];
    const seqSub = store.select$((s) => s.lastEventSeq).subscribe((seq) => {
      observedSeqs.push(seq);
    });

    render(
      <App
        store={store}
        initialControlTokenValid={true}
        initialControlTokenRoleMatches={true}
      />
    );

    act(() => {
      external$.next({
        type: MonitorStoreActionTypes.SnapshotLoaded,
        health: buildHealth(),
        snapshot: buildSnapshot(0, {
          workOrders: [makeWorkOrderPayload("wo-a"), makeWorkOrderPayload("wo-b")],
        }),
      });
    });

    expect(screen.getByTestId("badge-live")).toHaveTextContent("● LIVE");
    expect(screen.queryByTestId("badge-replay")).toBeNull();
    expect(screen.getByTestId("conservation-delta")).toHaveTextContent("d=0 / amt=0");
    expect(screen.getByTestId("wo-conwip-wo-a")).toHaveTextContent("55/80");
    expect(screen.getByTestId("areas-dev-header-count")).toHaveTextContent("1 AREAS / 2 DEV");

    // Heartbeat with lastServedSeq=51 MUST NOT advance lastEventSeq or cause patch(seq=51) to be dropped (P0-1)
    act(() => {
      external$.next({
        type: MonitorStoreActionTypes.SseMessage,
        message: { kind: "heartbeat", payload: { lastServedSeq: 51, observedAtMillis: 1700001000005 } },
      });
    });
    expect(store.getSnapshot().lastEventSeq).toBe(50);
    expect(store.getSnapshot().lastHeartbeatSeq).toBe(51);

    // In-place SSE upsert on wo-a at seq=51 still applies after heartbeat(51), preserves [wo-a, wo-b] row order, and raises red alert on d=+4
    const breachedWoA = buildSnapshot(4, { workOrders: [makeWorkOrderPayload("wo-a", 4)] }).workOrders[0];
    if (breachedWoA === undefined) {
      throw new Error("expected wo-a");
    }
    const patchDecoded = decodeValue(
      {
        seq: 51,
        table: MonitorTableNames.WorkOrderView,
        key: "wo-a",
        op: "upsert",
        view: breachedWoA,
      },
      SsePatchEnvelopeSchema
    );
    expect(patchDecoded.ok).toBe(true);
    if (!patchDecoded.ok) {
      return;
    }

    act(() => {
      external$.next({
        type: MonitorStoreActionTypes.SseMessage,
        message: { kind: "patch", payload: patchDecoded.value },
      });
    });

    expect(store.getSnapshot().workOrders.map((w) => w.identity.workOrderId)).toEqual(["wo-a", "wo-b"]);
    expect(screen.getByTestId("conservation-delta")).toHaveTextContent("d=4 / amt=0");
    expect(screen.getByTestId("badge-invariant")).toHaveTextContent("INVARIANT: FAIL_HALTED");

    // Stale/out-of-order SSE patch (seq 50 <= 51) is ignored deterministically (P1-8)
    const staleDelete = decodeValue(
      {
        seq: 50,
        table: MonitorTableNames.WorkOrderView,
        key: "wo-a",
        op: "delete",
        view: null,
      },
      SsePatchEnvelopeSchema
    );
    expect(staleDelete.ok).toBe(true);
    if (staleDelete.ok) {
      act(() => {
        external$.next({
          type: MonitorStoreActionTypes.SseMessage,
          message: { kind: "patch", payload: staleDelete.value },
        });
      });
    }
    expect(store.getSnapshot().workOrders.map((w) => w.identity.workOrderId)).toEqual(["wo-a", "wo-b"]);

    // Valid delete at seq 52 removes wo-b
    const validDelete = decodeValue(
      {
        seq: 52,
        table: MonitorTableNames.WorkOrderView,
        key: "wo-b",
        op: "delete",
        view: null,
      },
      SsePatchEnvelopeSchema
    );
    expect(validDelete.ok).toBe(true);
    if (validDelete.ok) {
      act(() => {
        external$.next({
          type: MonitorStoreActionTypes.SseMessage,
          message: { kind: "patch", payload: validDelete.value },
        });
      });
    }
    expect(store.getSnapshot().workOrders.map((w) => w.identity.workOrderId)).toEqual(["wo-a"]);
    expect(observedSeqs).toEqual([0, 50, 51, 52]);

    seqSub.unsubscribe();
    store.dispose();
    external$.complete();
  });

  it("enforces atomic rejection (P0-1): LIVE SSE cannot contaminate REPLAY, and zero-item batch does not poison store", () => {
    const store = new MonitorRxStore(INITIAL_MONITOR_STORE_STATE);
    store.dispatch({
      type: MonitorStoreActionTypes.SnapshotLoaded,
      health: buildHealth(),
      snapshot: buildSnapshot(0),
    });
    store.dispatch({
      type: MonitorStoreActionTypes.SwitchMode,
      cmd: {
        modeAction: "EnterReplay",
        targetReplaySeq: 50,
        controlTokenValid: false,
        controlTokenRoleMatches: false,
      },
    });

    // LIVE SSE patch with seq <= replaySeq arriving while in Replay STILL rejects with UI_PATCH_MODE_MISMATCH (P0-1)
    const patchLowSeq = decodeValue(
      {
        seq: 40,
        table: MonitorTableNames.WorkOrderView,
        key: "wo-golden-1",
        op: "delete",
        view: null,
      },
      SsePatchEnvelopeSchema
    );
    if (!patchLowSeq.ok) {
      throw new Error(patchLowSeq.detail);
    }
    store.dispatch({
      type: MonitorStoreActionTypes.SseMessage,
      message: { kind: "patch", payload: patchLowSeq.value },
    });
    expect(store.getSnapshot().lastRejectCode).toBe(MonitorRejectCodes.UI_PATCH_MODE_MISMATCH);
    expect(store.getSnapshot().lastEventSeq).toBe(50);
    expect(store.getSnapshot().workOrders.length).toBe(1);

    // LIVE SSE patch with higher seq arriving while in Replay: MUST be rejected atomically with zero table/seq mutation
    const patch = decodeValue(
      {
        seq: 99,
        table: MonitorTableNames.WorkOrderView,
        key: "wo-golden-1",
        op: "delete",
        view: null,
      },
      SsePatchEnvelopeSchema
    );
    if (!patch.ok) {
      throw new Error(patch.detail);
    }
    store.dispatch({
      type: MonitorStoreActionTypes.SseMessage,
      message: { kind: "patch", payload: patch.value },
    });

    expect(store.getSnapshot().lastRejectCode).toBe(MonitorRejectCodes.UI_PATCH_MODE_MISMATCH);
    expect(store.getSnapshot().lastEventSeq).toBe(50);
    expect(store.getSnapshot().workOrders.length).toBe(1);

    // Return to Live clears stale Replay rows (P1-1), then hydrate Live snapshot(50) & verify zero-item batch atomic rejection
    store.dispatch({
      type: MonitorStoreActionTypes.SwitchMode,
      cmd: {
        modeAction: "EnterLive",
        targetReplaySeq: 0,
        controlTokenValid: false,
        controlTokenRoleMatches: false,
      },
    });
    expect(store.getSnapshot().snapshotSeq).toBe(0);
    expect(store.getSnapshot().workOrders.length).toBe(0);

    store.dispatch({
      type: MonitorStoreActionTypes.SnapshotLoaded,
      health: buildHealth(),
      snapshot: buildSnapshot(0),
    });
    expect(store.getSnapshot().snapshotSeq).toBe(50);

    const zeroBatchSnap = buildSnapshot(0, {
      snapshotSeq: 55,
      areas: [
        {
          areaId: "area-01",
          maxItems: 500,
          maxBytes: 65536,
          maxBatchItems: 100,
          maxConcurrentBatches: 4,
          allocatedItems: 0,
          queuedItems: 0,
          inFlightItems: 0,
          usedBytes: 0,
          queuedBatches: [
            {
              processBatchId: "pb-bad-0",
              workOrderId: "wo-golden-1",
              lotId: "lot-1",
              itemCount: 0,
              byteSize: 64,
              registeredAtMillis: 1700001000000,
              amountMinor: 0,
            },
          ],
          units: [],
          updatedAtMillis: 1700001000000,
          lastGlobalSeq: 55,
          maintenanceMode: "Normal",
        },
      ],
    });
    store.dispatch({
      type: MonitorStoreActionTypes.SnapshotLoaded,
      health: buildHealth({ projectedSeq: 55, journalHeadSeq: 55 }),
      snapshot: zeroBatchSnap,
    });
    expect(store.getSnapshot().lastRejectCode).toBe(MonitorRejectCodes.UI_ZERO_ITEM_BATCH_FORBIDDEN);
    expect(store.getSnapshot().snapshotSeq).toBe(50);
    expect(store.getSnapshot().areas[0]?.queuedBatches.length).toBe(0);

    // Subsequent valid snapshot succeeds (store was NOT bricked)
    store.dispatch({
      type: MonitorStoreActionTypes.SnapshotLoaded,
      health: buildHealth({ projectedSeq: 56, journalHeadSeq: 56, lagMillis: 5000 }),
      snapshot: buildSnapshot(0, { snapshotSeq: 56 }),
    });
    expect(store.getSnapshot().lastRejectCode).toBeUndefined();
    expect(store.getSnapshot().snapshotSeq).toBe(56);
    expect(store.getSnapshot().ui.connectionState).toBe("DegradedLag");

    store.dispose();
  });

  it("handles Rebuilding snapshot honestly, preserves disconnected error (P0-5), and survives external stream error (P1-8)", () => {
    const external$ = new Subject<MonitorStoreEvent>();
    const store = new MonitorRxStore(INITIAL_MONITOR_STORE_STATE, external$);
    render(<App store={store} />);

    // 1. Disconnected SSE event preserves reject banner (P0-5)
    act(() => {
      external$.next({
        type: MonitorStoreActionTypes.SseMessage,
        message: {
          kind: "disconnected",
          code: MonitorRejectCodes.UI_SSE_STREAM_DISCONNECTED,
          detail: "upstream EOF",
        },
      });
    });
    expect(screen.getByTestId("badge-connection")).toHaveTextContent("Disconnected");
    expect(screen.getByTestId("reject-banner")).toHaveTextContent(
      "REJECTED: UI_SSE_STREAM_DISCONNECTED — upstream EOF"
    );

    // 2. External stream error is caught cleanly without killing store intent$ (P1-8)
    act(() => {
      external$.error(new Error("socket reset"));
    });
    expect(store.getSnapshot().lastRejectDetail).toBe("socket reset");

    // 3. Rebuilding snapshot clears stale timeline/branches/edges & transitions to Replay + empty views (P1-1)
    const timelinePatch = decodeValue(
      {
        seq: 5,
        table: MonitorTableNames.TimelineView,
        key: "5",
        op: "upsert",
        view: {
          globalSeq: 5,
          occurredAtMillis: 1700001000005,
          correlationId: "corr-1",
          lane: "PHYSICAL",
          aggregateType: "WorkOrder",
          aggregateId: "wo-golden-1",
          eventType: "workorder.WorkOrderActivated.v1",
          summary: "Activated",
        },
      },
      SsePatchEnvelopeSchema
    );
    if (timelinePatch.ok) {
      act(() => {
        store.dispatch({
          type: MonitorStoreActionTypes.SseMessage,
          message: { kind: "patch", payload: timelinePatch.value },
        });
      });
    }
    expect(store.getSnapshot().timeline.length).toBe(1);

    act(() => {
      store.dispatch({
        type: MonitorStoreActionTypes.SnapshotLoaded,
        health: buildHealth({
          projectionPhase: "Rebuilding",
          dataSourceMode: "Replay",
          projectedSeq: 0,
        }),
        snapshot: buildSnapshot(0, {
          snapshotSeq: 0,
          projectionPhase: "Rebuilding",
          dataSourceMode: "Replay",
          workOrders: [],
          lots: [],
          areas: [],
        }),
      });
    });
    expect(store.getSnapshot().ui.dataSourceMode).toBe("Replay");
    expect(store.getSnapshot().ui.connectionState).toBe("SnapshotRequired");
    expect(store.getSnapshot().workOrders.length).toBe(0);
    expect(store.getSnapshot().timeline.length).toBe(0);
    expect(store.getSnapshot().branches.length).toBe(0);
    expect(store.getSnapshot().splitMergeEdges.length).toBe(0);

    store.dispose();
  });

  it("detects synthetic history timestamps (P1-9), supports ReplayFixtureLoaded, CONTROL (LOCKED) disarm (P2-12), and StrictMode unmount (P0-4)", () => {
    const store = new MonitorRxStore(INITIAL_MONITOR_STORE_STATE);
    const view = render(
      <StrictMode>
        <App
          store={store}
          initialControlTokenValid={true}
          initialControlTokenRoleMatches={true}
        />
      </StrictMode>
    );

    // Arm Control, switch to Replay, verify CONTROL (LOCKED) button stays enabled and disarms back to ReadOnly
    fireEvent.click(screen.getByTestId("btn-toggle-control"));
    expect(screen.getByTestId("btn-toggle-control")).toHaveTextContent("CONTROL ARMED");
    fireEvent.click(screen.getByTestId("btn-toggle-source"));
    expect(screen.getByTestId("btn-toggle-control")).toHaveTextContent("CONTROL (LOCKED)");
    expect(screen.getByTestId("btn-toggle-control")).not.toBeDisabled();
    fireEvent.click(screen.getByTestId("btn-toggle-control"));
    expect(store.getSnapshot().ui.authzMode).toBe("ReadOnly");

    // Scale mode toggle in AdaptiveViewport
    fireEvent.click(screen.getByTestId("btn-scale-mode"));
    expect(screen.getByTestId("adaptive-viewport-root").getAttribute("data-scale-mode")).toBe("native4k");

    // ReplayFixtureLoaded with synthetic history timestamp is rejected atomically (Must-Fix 6)
    const badFixture = decodeValue(
      {
        scenarioId: "synth-history-neg",
        exportedAtMillis: 1700001000000,
        health: buildHealth({ dataSourceMode: "Replay" }),
        snapshot: buildSnapshot(0, {
          dataSourceMode: "Replay",
          lots: [
            {
              workOrderId: "wo-golden-1",
              originalLotId: "olot-1",
              lotId: "lot-1",
              lotPhase: "Active",
              counters: {
                totalItems: 10,
                totalAmountMinor: 1000,
                completedItems: 10,
                failedItems: 0,
                uncertainItems: 0,
                inFlightItems: 0,
                pendingBreakpointItems: 0,
                completedAmountMinor: 1000,
                failedAmountMinor: 0,
                uncertainAmountMinor: 0,
                inFlightAmountMinor: 0,
                pendingBreakpointAmountMinor: 0,
              },
              awaitingToken: false,
              activeHolds: [],
              activeNodes: [],
              activeProcessBatches: [],
              pendingBreakpoints: [],
              historySummary: {
                "node-a1": {
                  nodeId: "node-a1",
                  visitCount: 1,
                  totalSucceededItems: 10,
                  totalFailedItems: 0,
                  totalUncertainItems: 0,
                  firstEnteredAtMillis: 0,
                  lastExitedAtMillis: 100,
                },
              },
              updatedAtMillis: 1700001000000,
              lastGlobalSeq: 50,
            },
          ],
        }),
        controlPlane: { controlPlane: buildSnapshot(0).controlPlane },
        branchesByLot: [],
        timelinesByCorrelation: [],
        violations: { limit: 50, offset: 0, violations: [] },
      },
      MonarchReplayFixtureSchema
    );
    expect(badFixture.ok).toBe(true);
    if (badFixture.ok) {
      act(() => {
        store.dispatch({
          type: MonitorStoreActionTypes.ReplayFixtureLoaded,
          fixture: badFixture.value,
        });
      });
    }
    expect(store.getSnapshot().lastRejectCode).toBe(
      MonitorRejectCodes.UI_SYNTHETIC_HISTORY_TIMESTAMP_FORBIDDEN
    );

    view.unmount();
    store.dispose();

    // Owned store inside StrictMode mounts & unmounts cleanly without leaking
    const ownedView = render(
      <StrictMode>
        <App />
      </StrictMode>
    );
    expect(screen.getByTestId("badge-live")).toHaveTextContent("● LIVE");
    ownedView.unmount();
  });

  it("fails closed on malformed JSON, unknown schema tags, and (op: upsert, view: null) (P0-3)", () => {
    const badSyntax = decodeJson("{broken", MonitorHealthResponseSchema);
    expect(badSyntax.ok).toBe(false);
    if (!badSyntax.ok) {
      expect(badSyntax.code).toBe(MonitorRejectCodes.UI_INVALID_JSON_SYNTAX);
    }

    const badUpsertNull = decodeValue(
      {
        seq: 51,
        table: MonitorTableNames.WorkOrderView,
        key: "wo-1",
        op: "upsert",
        view: null,
      },
      SsePatchEnvelopeSchema
    );
    expect(badUpsertNull.ok).toBe(false);
    if (!badUpsertNull.ok) {
      expect(badUpsertNull.code).toBe(MonitorRejectCodes.UI_INVALID_SCHEMA_PAYLOAD);
    }
  });

  it("tears down live SSE immediately on SWITCH TO REPLAY (preventing UI_PATCH_MODE_MISMATCH) and re-attaches on RETURN TO LIVE", async () => {
    let sseOpenCount = 0;
    let sseAbortCount = 0;
    vi.stubGlobal(
      "fetch",
      vi.fn((input: string | URL | Request, init?: RequestInit): Promise<Response> => {
        const url = typeof input === "string" ? input : input instanceof URL ? input.href : input.url;
        if (url.endsWith("/monitor/health")) {
          return Promise.resolve(new Response(JSON.stringify(buildHealth()), { status: 200 }));
        }
        if (url.includes("/monitor/snapshot")) {
          return Promise.resolve(new Response(JSON.stringify(buildSnapshot(0)), { status: 200 }));
        }
        if (url.includes("/monitor/stream")) {
          sseOpenCount += 1;
          init?.signal?.addEventListener("abort", () => {
            sseAbortCount += 1;
          });
          const openStream = new ReadableStream<Uint8Array>({
            start(): void {
              // Stays open until aborted on mode switch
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
          new Response(JSON.stringify({ aggregateId: "x", fromSeq: 0, limit: 50, entries: [] }), { status: 200 })
        );
      })
    );

    const view = render(
      <App
        liveConfig={{ baseUrl: "http://127.0.0.1:8082", readToken: "tok-1", pageLimit: 50 }}
      />
    );
    await act(async () => {
      await new Promise<void>((resolve) => {
        setTimeout(resolve, 30);
      });
    });
    expect(sseOpenCount).toBe(1);
    expect(sseAbortCount).toBe(0);

    fireEvent.click(screen.getByTestId("btn-toggle-source"));
    expect(screen.getByTestId("badge-replay")).toHaveTextContent("REPLAY");
    expect(sseAbortCount).toBe(1);
    expect(screen.queryByTestId("reject-banner")).toBeNull();

    fireEvent.click(screen.getByTestId("btn-toggle-source"));
    await act(async () => {
      await new Promise<void>((resolve) => {
        setTimeout(resolve, 30);
      });
    });
    expect(screen.getByTestId("badge-live")).toHaveTextContent("● LIVE");
    expect(sseOpenCount).toBe(2);

    view.unmount();
  });

  it("locks out armed Control on runtime Rebuilding, resets non-zero Replay ui metrics on EnterLive, and fails closed on HealthHalted / violationCount > 0", () => {
    expect(deriveConnectionStateFromHealth(undefined, 1)).toBe("ProjectionHalted");
    expect(
      deriveConnectionStateFromHealth(buildHealth({ projectionHealth: "Halted" }), 0)
    ).toBe("ProjectionHalted");
    expect(
      deriveConnectionStateFromHealth(buildHealth({ violationCount: 2 }), 0)
    ).toBe("ProjectionHalted");

    // 1. Non-vacuous Replay -> EnterLive reset check (must carry non-zero metrics in Replay before EnterLive)
    const replayStore = new MonitorRxStore(INITIAL_MONITOR_STORE_STATE);
    replayStore.dispatch({
      type: MonitorStoreActionTypes.SnapshotLoaded,
      health: buildHealth(),
      snapshot: buildSnapshot(4),
    });
    replayStore.dispatch({
      type: MonitorStoreActionTypes.SwitchMode,
      cmd: {
        modeAction: "EnterReplay",
        targetReplaySeq: 50,
        controlTokenValid: false,
        controlTokenRoleMatches: false,
      },
    });
    expect(replayStore.getSnapshot().ui.dataSourceMode).toBe("Replay");
    expect(replayStore.getSnapshot().ui.conservationDeltaItems).toBe(4);
    expect(replayStore.getSnapshot().ui.conservationRedAlert).toBe(true);
    expect(replayStore.getSnapshot().ui.totalUnits).toBe(2);

    replayStore.dispatch({
      type: MonitorStoreActionTypes.SwitchMode,
      cmd: {
        modeAction: "EnterLive",
        targetReplaySeq: 0,
        controlTokenValid: false,
        controlTokenRoleMatches: false,
      },
    });
    expect(replayStore.getSnapshot().ui.dataSourceMode).toBe("Live");
    expect(replayStore.getSnapshot().ui.conservationDeltaItems).toBe(0);
    expect(replayStore.getSnapshot().ui.conservationRedAlert).toBe(false);
    expect(replayStore.getSnapshot().ui.totalUnits).toBe(0);
    replayStore.dispose();

    // 2. Runtime Rebuilding via AuxViewsLoaded MUST drop back to Replay, disable armed Control, and clear views
    const store = new MonitorRxStore(INITIAL_MONITOR_STORE_STATE);
    store.dispatch({
      type: MonitorStoreActionTypes.SnapshotLoaded,
      health: buildHealth(),
      snapshot: buildSnapshot(4),
    });
    store.dispatch({
      type: MonitorStoreActionTypes.SwitchMode,
      cmd: {
        modeAction: "EnableControl",
        targetReplaySeq: 0,
        controlTokenValid: true,
        controlTokenRoleMatches: true,
      },
    });
    expect(store.getSnapshot().ui.controlChannelEnabled).toBe(true);

    store.dispatch({
      type: MonitorStoreActionTypes.AuxViewsLoaded,
      health: buildHealth({
        projectionPhase: "Rebuilding",
        dataSourceMode: "Replay",
        projectedSeq: 0,
      }),
      violations: [],
      timeline: [],
      branches: [],
      splitMergeEdges: [],
    });
    expect(store.getSnapshot().ui.dataSourceMode).toBe("Replay");
    expect(store.getSnapshot().ui.controlChannelEnabled).toBe(false);
    expect(store.getSnapshot().ui.connectionState).toBe("SnapshotRequired");
    expect(store.getSnapshot().workOrders.length).toBe(0);
    expect(store.getSnapshot().controlPlane).toBeUndefined();

    store.dispose();
  });

  it("dispatches area maintenance & single-equipment HTTP actions with strict Zod decoding and forbids EquipmentStart", async () => {
    const cfg = { baseUrl: "http://127.0.0.1:8081", controlToken: "ctrl-tok-1" };

    // Manual EquipmentStart rejected locally without firing fetch
    const fetchSpy = vi.spyOn(globalThis, "fetch");
    const startRes = await executeEquipmentControlHttpAction(cfg, {
      equipActionKind: "EquipmentStart",
      operatorId: "op-1",
      reason: "forbidden",
      areaId: "AREA-01",
      equipmentId: "DEV-01",
    });
    expect(startRes).toEqual({
      type: MonitorStoreActionTypes.ControlActionResult,
      ok: false,
      code: MonitorRejectCodes.UI_EQUIPMENT_START_FORBIDDEN,
      detail: "Unsupported equipment control action: EquipmentStart",
    });
    expect(fetchSpy).not.toHaveBeenCalled();

    // Missing verification resolution fails closed locally without firing fetch
    const missingRes = await executeEquipmentControlHttpAction(cfg, {
      equipActionKind: "EquipmentResolveVerification",
      operatorId: "op-1",
      reason: "missing-res",
      areaId: "AREA-01",
      equipmentId: "DEV-01",
    });
    expect(missingRes).toEqual({
      type: MonitorStoreActionTypes.ControlActionResult,
      ok: false,
      code: MonitorRejectCodes.HOST_INVALID_VERIFICATION_RESOLUTION,
      detail: "Missing or invalid verification resolution",
    });
    expect(fetchSpy).not.toHaveBeenCalled();

    // Non-64-hex tokenFingerprintSha256 (e.g. raw token leak) fails closed with UI_INVALID_SCHEMA_PAYLOAD
    fetchSpy.mockResolvedValueOnce(
      new Response(
        JSON.stringify({
          areaId: "AREA-01",
          equipmentId: "DEV-01",
          action: "Pause",
          executionState: "Pausing",
          tokenFingerprintSha256: "raw-bearer-token-leak-not-sha256",
          operatorId: "op-1",
          reason: "check",
        }),
        { status: 200, headers: { "Content-Type": "application/json" } }
      )
    );
    const badFpRes = await executeEquipmentControlHttpAction(cfg, {
      equipActionKind: "EquipmentPause",
      operatorId: "op-1",
      reason: "check",
      areaId: "AREA-01",
      equipmentId: "DEV-01",
    });
    expect(badFpRes.type).toBe(MonitorStoreActionTypes.ControlActionResult);
    if (badFpRes.type === MonitorStoreActionTypes.ControlActionResult) {
      expect(badFpRes.ok).toBe(false);
      if (!badFpRes.ok) {
        expect(badFpRes.code).toBe(MonitorRejectCodes.UI_INVALID_SCHEMA_PAYLOAD);
      }
    }

    // DrainArea 200 OK -> AreaMaintenanceActionAck decoded with SAFE_FOR_PATCH summary
    fetchSpy.mockResolvedValueOnce(
      new Response(
        JSON.stringify({
          areaId: "AREA-01",
          action: "DrainArea",
          maintenanceMode: "Draining",
          safeForPatch: true,
          usedItems: 0,
          operatorId: "op-1",
          reason: "patch",
        }),
        { status: 200, headers: { "Content-Type": "application/json" } }
      )
    );
    const drainRes = await executeEquipmentControlHttpAction(cfg, {
      equipActionKind: "DrainArea",
      operatorId: "op-1",
      reason: "patch",
      areaId: "AREA-01",
    });
    expect(drainRes).toEqual({
      type: MonitorStoreActionTypes.ControlActionResult,
      ok: true,
      summary: "DrainArea accepted for AREA-01 (Draining [SAFE_FOR_PATCH]) by op-1",
    });

    // EquipmentResolveVerification 200 OK -> EquipmentLifecycleActionAck decoded (fingerprint only)
    fetchSpy.mockResolvedValueOnce(
      new Response(
        JSON.stringify({
          areaId: "AREA-01",
          equipmentId: "DEV-01",
          action: "ResolveVerification",
          executionState: "Idle",
          tokenFingerprintSha256: "abcdef0123456789abcdef0123456789abcdef0123456789abcdef0123456789",
          operatorId: "op-1",
          reason: "checked-empty",
        }),
        { status: 200, headers: { "Content-Type": "application/json" } }
      )
    );
    const verifRes = await executeEquipmentControlHttpAction(cfg, {
      equipActionKind: "EquipmentResolveVerification",
      operatorId: "op-1",
      reason: "checked-empty",
      areaId: "AREA-01",
      equipmentId: "DEV-01",
      resolution: "ConfirmedNotStarted",
    });
    expect(verifRes).toEqual({
      type: MonitorStoreActionTypes.ControlActionResult,
      ok: true,
      summary: "ResolveVerification accepted for DEV-01@AREA-01 → Idle (fp:abcdef012345)",
    });

    // 404 Error response decoded cleanly
    fetchSpy.mockResolvedValueOnce(
      new Response(JSON.stringify({ error: "AREA_NOT_FOUND", message: "AREA_NOT_FOUND" }), {
        status: 404,
      })
    );
    const notFoundRes = await executeEquipmentControlHttpAction(cfg, {
      equipActionKind: "ResumeArea",
      operatorId: "op-1",
      reason: "done",
      areaId: "AREA-MISSING",
    });
    expect(notFoundRes).toEqual({
      type: MonitorStoreActionTypes.ControlActionResult,
      ok: false,
      code: MonitorRejectCodes.UI_CONTROL_ACTION_FAILED,
      detail: "HTTP 404: AREA_NOT_FOUND",
    });

    fetchSpy.mockRestore();
  });
});

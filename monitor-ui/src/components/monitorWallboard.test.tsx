import { act, fireEvent, render, screen } from "@testing-library/react";
import { describe, expect, it } from "vitest";
import { App } from "../App";
import { loadBuiltInReplayFixture } from "../protocol/demoReplayFixture";
import {
  MonitorRejectCodes,
  MonitorStoreActionTypes,
  MonitorTableNames,
} from "../protocol/monitorConstants";
import { SsePatchEnvelopeSchema } from "../protocol/readSideApiSchemas";
import { decodeValue } from "../protocol/readSideSchemas";
import {
  INITIAL_MONITOR_STORE_STATE,
  MonitorRxStore,
} from "../streams/monitorStore";

describe("Monarch v0.4 4K Wallboard — Full 4-Module Acceptance Probes (W2b2-T3 & W2b2-T4)", () => {
  it("renders all 4 modules + 3-lane timeline + 6 mandatory fixes + 5 missing items from isomorphic Replay fixture", () => {
    const fixture = loadBuiltInReplayFixture();
    expect(fixture !== undefined).toBe(true);
    if (fixture === undefined) {
      return;
    }

    const store = new MonitorRxStore(INITIAL_MONITOR_STORE_STATE);
    render(
      <App
        store={store}
        initialReplayFixture={fixture}
        initialControlTokenValid={true}
        initialControlTokenRoleMatches={true}
      />
    );

    // Must-Fix 1 & 2: Live computed d=0 / amt=0, mutually exclusive REPLAY badge (no LIVE badge)
    expect(screen.queryByTestId("badge-live")).toBeNull();
    expect(screen.getByTestId("badge-replay")).toHaveTextContent("◈ REPLAY @482");
    expect(screen.getByTestId("conservation-delta")).toHaveTextContent("d=0 / amt=0");
    expect(screen.getByTestId("badge-invariant")).toHaveTextContent("INVARIANT: PASS");

    // Must-Fix 3: Single-source dynamic N areas (3 areas, 4 units — never hardcoded to 12!)
    expect(screen.getByTestId("areas-dev-header-count")).toHaveTextContent("3 AREAS / 4 DEV");
    expect(screen.getByTestId("area-dev-AREA-01")).toHaveTextContent("DEV 2 (AVAIL 1 · BUSY 1 · FLT 0)");
    expect(screen.getByTestId("area-waitrate-AREA-01")).toHaveTextContent("WAIT RATE 29%");
    expect(screen.getByTestId("area-waitrate-AREA-03")).toHaveTextContent("WAIT RATE 0%");

    // Must-Fix 5: CONWIP includes pendingBreakpoint (344 + 18 + 60 = 422/450)
    expect(screen.getByTestId("wo-conwip-WO-1042")).toHaveTextContent("422/450");

    // L0 Sparkline + L1 Split/Merge Drawer + SAME-LOAD (no merge edge) + I-10 conservation
    expect(screen.getByTestId("l0-branch-summary")).toHaveTextContent("BR 4 · LIVE 3 · TERM 1");
    expect(screen.getByTestId("badge-same-load")).toHaveTextContent("SAME-LOAD");
    expect(screen.getByTestId("i10-conservation-footer")).toHaveTextContent(
      "I-10: LIVE (180) + TERM (320) = 500 / LOT TOTAL 500"
    );
    expect(screen.getByTestId("i10-conservation-footer")).toHaveTextContent("CONSERVATION OK");

    // Contract honesty: FutureHold reserved, Containment 5/5 anchors, Outbox non-blocking, FDC P2 placeholder
    expect(screen.getByTestId("contract-future-hold")).toHaveTextContent(
      "FUTURE-HOLD: CONTRACT RESERVED (engine not implemented)"
    );
    expect(screen.getByTestId("contract-containment-anchors")).toHaveTextContent("4/4 UNITS 5/5 PRESENT");
    expect(screen.getByTestId("feedback-outbox-banner")).toHaveTextContent(
      "ACK DOES NOT BLOCK DEVICE OR NEXT BATCH"
    );
    expect(screen.getByTestId("fdc-p2-placeholder")).toHaveTextContent("HIGH-FREQ CURVES DEFERRED TO P2");

    // 3 Canonical Timeline Lanes
    expect(screen.getByTestId("timeline-lane-PHYSICAL")).toHaveTextContent("DEV-01 LOADED LOT-2201 EAB-401");
    expect(screen.getByTestId("timeline-lane-JUDGMENT")).toHaveTextContent("HOLD-870 GATE_INV");
    expect(screen.getByTestId("timeline-lane-CONTROL")).toHaveTextContent("LOCK BARRIER 2/3 ACKS");

    // ONLY-ABNORMAL filter hides idle AREA-03 while keeping abnormal AREA-01 & AREA-02
    fireEvent.click(screen.getByTestId("btn-only-abnormal-areas"));
    expect(screen.queryByTestId("area-card-AREA-03")).toBeNull();
    expect(screen.getByTestId("area-card-AREA-02")).toHaveTextContent("AREA-02");

    // L1 Split/Merge Axis & Single Bandwidth Encoding switch (Items -> AmountMinor, EventOrder -> WallTime)
    fireEvent.click(screen.getByTestId("btn-axis-wall-time"));
    fireEvent.click(screen.getByTestId("btn-enc-amount"));
    expect(store.getSnapshot().ui.timelineAxisMode).toBe("WallTime");
    expect(store.getSnapshot().ui.bandwidthEncoding).toBe("AmountMinor");
    expect(screen.getByTestId("i10-conservation-footer")).toHaveTextContent(
      "I-10: LIVE (180,000) + TERM (320,000) = 500,000 / LOT TOTAL 500,000"
    );

    // REPLAY mode locks Control actions
    expect(screen.getByTestId("inspector-control-locked")).toHaveTextContent("Control actions disabled");

    store.dispose();
  });

  it("enforces Control mode mandatory operatorId+reason audit, switches header amber, and renders InvariantViolationView on fatal halt", () => {
    const fixture = loadBuiltInReplayFixture();
    if (fixture === undefined) {
      throw new Error("expected replay fixture");
    }

    const store = new MonitorRxStore(INITIAL_MONITOR_STORE_STATE);
    render(
      <App
        store={store}
        initialReplayFixture={fixture}
        initialControlTokenValid={true}
        initialControlTokenRoleMatches={true}
      />
    );

    // Switch Replay -> Live clears stale Replay rows (P1-1), then hydrate Live snapshot -> Arm Control
    fireEvent.click(screen.getByTestId("btn-toggle-source"));
    expect(screen.getByTestId("badge-live")).toHaveTextContent("● LIVE");
    expect(store.getSnapshot().workOrders.length).toBe(0);

    act(() => {
      store.dispatch({
        type: MonitorStoreActionTypes.SnapshotLoaded,
        health: { ...fixture.health, dataSourceMode: "Live" },
        snapshot: { ...fixture.snapshot, dataSourceMode: "Live" },
      });
    });

    fireEvent.click(screen.getByTestId("btn-toggle-control"));
    expect(screen.getByTestId("btn-toggle-control")).toHaveTextContent("CONTROL ARMED");
    expect(screen.getByTestId("top-conservation-bar").getAttribute("data-authz-mode")).toBe("Control");

    // Attempt Release Breakpoint without operatorId -> rejected with UI_AUDIT_OPERATOR_REQUIRED
    fireEvent.click(screen.getByTestId("btn-bp-release"));
    expect(screen.getByTestId("reject-banner")).toHaveTextContent(
      `REJECTED: ${MonitorRejectCodes.UI_AUDIT_OPERATOR_REQUIRED}`
    );

    // Fill operatorId only -> rejected with UI_AUDIT_REASON_REQUIRED
    fireEvent.change(screen.getByTestId("input-inspector-operator"), {
      target: { value: "op-alice" },
    });
    fireEvent.click(screen.getByTestId("btn-bp-release"));
    expect(screen.getByTestId("reject-banner")).toHaveTextContent(
      `REJECTED: ${MonitorRejectCodes.UI_AUDIT_REASON_REQUIRED}`
    );

    // Fill both operatorId + reason -> succeeds cleanly
    fireEvent.change(screen.getByTestId("input-inspector-reason"), {
      target: { value: "verified-inspection-ok" },
    });
    fireEvent.click(screen.getByTestId("btn-bp-release"));
    expect(screen.queryByTestId("reject-banner")).toBeNull();

    // Control-Plane Breakpoint Policy form rejects empty LotNodesScope (zero global breakpoint!)
    fireEvent.change(screen.getByTestId("input-cp-operator"), { target: { value: "op-alice" } });
    fireEvent.change(screen.getByTestId("input-cp-reason"), { target: { value: "set-bp" } });
    fireEvent.click(screen.getByTestId("btn-upsert-bp-policy"));
    expect(screen.getByTestId("reject-banner")).toHaveTextContent(
      `REJECTED: ${MonitorRejectCodes.UI_TARGET_ENTRY_NOT_FOUND}`
    );

    // Inject an InvariantViolation SSE patch -> ProjectionHalted, InvariantViolationView visible, Control locked!
    const vioPatch = decodeValue(
      {
        seq: 483,
        table: MonitorTableNames.InvariantViolationView,
        key: "vio-i1-483",
        op: "upsert",
        view: {
          violationId: "vio-i1-483",
          invariantCode: "I-1",
          severity: "FATAL_HALT",
          globalSeq: 483,
          aggregateType: "WorkOrder",
          aggregateId: "WO-1042",
          expectedFormula: "dispatched == completed + failed + uncertain + inFlight + pendingBreakpoint",
          actualValuesJson: '{"deltaItems":5}',
          detectedAtMillis: 1700002200000,
          projectionHalted: true,
        },
      },
      SsePatchEnvelopeSchema
    );
    expect(vioPatch.ok).toBe(true);
    if (vioPatch.ok) {
      act(() => {
        store.dispatch({
          type: MonitorStoreActionTypes.SseMessage,
          message: { kind: "patch", payload: vioPatch.value },
        });
      });
    }

    expect(screen.getByTestId("badge-connection")).toHaveTextContent("ProjectionHalted");
    expect(screen.getByTestId("invariant-violation-view")).toHaveTextContent("[I-1] #483");
    expect(screen.getByTestId("inspector-control-locked")).toHaveTextContent("ProjectionHalted");

    store.dispose();
  });
});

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

  it("gates EquipmentAreasPanel maintenance & unit lifecycle controls in CONTROL ARMED mode, displays SAFE_FOR_PATCH via SSE, and never renders manual Start", () => {
    const fixture = loadBuiltInReplayFixture();
    expect(fixture?.snapshot.areas.length).toBe(3);
    if (fixture === undefined) {
      return;
    }

    const store = new MonitorRxStore(INITIAL_MONITOR_STORE_STATE);
    const liveHealth = { ...fixture.health, dataSourceMode: "Live" as const };
    const liveSnapshot = { ...fixture.snapshot, dataSourceMode: "Live" as const };
    store.dispatch({
      type: MonitorStoreActionTypes.SnapshotLoaded,
      health: liveHealth,
      snapshot: liveSnapshot,
    });

    render(
      <App
        store={store}
        initialControlTokenValid={true}
        initialControlTokenRoleMatches={true}
      />
    );

    // ReadOnly mode: equipment control bar and action buttons are hidden
    expect(screen.queryByTestId("equipment-control-audit-bar")).toBeNull();
    expect(screen.queryByTestId("btn-area-drain-AREA-01")).toBeNull();
    expect(screen.queryByTestId("device-controls-DEV-01")).toBeNull();

    // Arm Control mode
    fireEvent.click(screen.getByTestId("btn-toggle-control"));
    expect(screen.getByTestId("equipment-control-audit-bar")).toBeInTheDocument();
    expect(screen.getByTestId("btn-area-drain-AREA-01")).toBeInTheDocument();

    // ZERO manual Start button anywhere
    expect(screen.queryByTestId("btn-eq-start-DEV-01")).toBeNull();
    expect(screen.queryByTestId("btn-eq-start-DEV-02")).toBeNull();

    // Capability & state gating on DEV-01 (Running), DEV-03 (Paused), DEV-04 (Idle/Available, no Pause/Resume/Stop)
    expect(screen.getByTestId("btn-eq-pause-DEV-01")).not.toBeDisabled();
    expect(screen.getByTestId("btn-eq-resume-DEV-01")).toBeDisabled();
    expect(screen.getByTestId("btn-eq-gstop-DEV-01")).not.toBeDisabled();
    expect(screen.getByTestId("btn-eq-abort-DEV-01")).not.toBeDisabled();

    expect(screen.getByTestId("btn-eq-pause-DEV-03")).toBeDisabled();
    expect(screen.getByTestId("btn-eq-resume-DEV-03")).not.toBeDisabled();
    expect(screen.getByTestId("btn-eq-gstop-DEV-03")).not.toBeDisabled();
    expect(screen.getByTestId("btn-eq-abort-DEV-03")).not.toBeDisabled();

    expect(screen.getByTestId("btn-eq-pause-DEV-04")).toBeDisabled();
    expect(screen.getByTestId("btn-eq-resume-DEV-04")).toBeDisabled();
    expect(screen.getByTestId("btn-eq-gstop-DEV-04")).toBeDisabled();
    expect(screen.getByTestId("btn-eq-abort-DEV-04")).toBeDisabled();

    // Drain with empty or whitespace-only operatorId / reason rejected fail-closed
    fireEvent.click(screen.getByTestId("btn-area-drain-AREA-01"));
    expect(screen.getByTestId("reject-banner")).toHaveTextContent(
      `REJECTED: ${MonitorRejectCodes.UI_AUDIT_OPERATOR_REQUIRED}`
    );
    fireEvent.change(screen.getByTestId("equip-ctrl-operator"), { target: { value: "   " } });
    fireEvent.change(screen.getByTestId("equip-ctrl-reason"), { target: { value: "planned-patch" } });
    fireEvent.click(screen.getByTestId("btn-area-drain-AREA-01"));
    expect(screen.getByTestId("reject-banner")).toHaveTextContent(
      `REJECTED: ${MonitorRejectCodes.UI_AUDIT_OPERATOR_REQUIRED}`
    );
    fireEvent.change(screen.getByTestId("equip-ctrl-operator"), { target: { value: "op-maint" } });
    fireEvent.change(screen.getByTestId("equip-ctrl-reason"), { target: { value: " \t " } });
    fireEvent.click(screen.getByTestId("btn-area-drain-AREA-01"));
    expect(screen.getByTestId("reject-banner")).toHaveTextContent(
      `REJECTED: ${MonitorRejectCodes.UI_AUDIT_REASON_REQUIRED}`
    );

    // Fill operatorId + reason -> DrainArea & Pause DEV-01 succeed cleanly
    fireEvent.change(screen.getByTestId("equip-ctrl-reason"), { target: { value: "planned-patch" } });
    fireEvent.click(screen.getByTestId("btn-area-drain-AREA-01"));
    expect(screen.queryByTestId("reject-banner")).toBeNull();
    expect(screen.getByTestId("control-notice-banner")).toHaveTextContent("DrainArea");

    fireEvent.click(screen.getByTestId("btn-eq-pause-DEV-01"));
    expect(screen.queryByTestId("reject-banner")).toBeNull();
    expect(screen.getByTestId("control-notice-banner")).toHaveTextContent("EquipmentPause");

    // SSE EquipmentAreaView patch: AREA-03 Draining + 0 allocated + Idle/Available -> SAFE_FOR_PATCH + RESUME AREA
    const area3 = fixture.snapshot.areas.find((a) => a.areaId === "AREA-03");
    expect(area3?.areaId).toBe("AREA-03");
    if (area3 !== undefined) {
      const safePatch = decodeValue(
        {
          seq: 484,
          table: MonitorTableNames.EquipmentAreaView,
          key: "AREA-03",
          op: "upsert",
          view: {
            ...area3,
            maintenanceMode: "Draining",
            maintenanceOperatorId: "op-maint",
            maintenanceReason: "patch-window",
            maintenanceUpdatedAtMillis: 1700002210000,
            lastGlobalSeq: 484,
          },
        },
        SsePatchEnvelopeSchema
      );
      expect(safePatch.ok).toBe(true);
      if (safePatch.ok) {
        act(() => {
          store.dispatch({
            type: MonitorStoreActionTypes.SseMessage,
            message: { kind: "patch", payload: safePatch.value },
          });
        });
      }
      expect(screen.getByTestId("area-safe-for-patch-AREA-03")).toHaveTextContent(
        "DRAINED · SAFE_FOR_PATCH"
      );
      expect(screen.getByTestId("btn-area-resume-AREA-03")).toBeInTheDocument();

      // SSE patch putting DEV-04 into (Idle, Occupied) verification hold -> renders VERIFY buttons
      const verifPatch = decodeValue(
        {
          seq: 485,
          table: MonitorTableNames.EquipmentAreaView,
          key: "AREA-03",
          op: "upsert",
          view: {
            ...area3,
            maintenanceMode: "Draining",
            units: area3.units.map((u) => ({
              ...u,
              executionState: "Idle",
              occupancyPhase: "Occupied",
              verificationRequired: true,
              verificationReason: "DANGEROUS_KEEP_ALIVE",
            })),
            lastGlobalSeq: 485,
          },
        },
        SsePatchEnvelopeSchema
      );
      expect(verifPatch.ok).toBe(true);
      if (verifPatch.ok) {
        act(() => {
          store.dispatch({
            type: MonitorStoreActionTypes.SseMessage,
            message: { kind: "patch", payload: verifPatch.value },
          });
        });
      }
      expect(screen.queryByTestId("area-safe-for-patch-AREA-03")).toBeNull();
      expect(screen.getByTestId("btn-eq-verif-not-started-DEV-04")).toBeInTheDocument();
      expect(screen.getByTestId("btn-eq-verif-stopped-DEV-04")).toBeInTheDocument();
      fireEvent.click(screen.getByTestId("btn-eq-verif-not-started-DEV-04"));
      expect(screen.getByTestId("control-notice-banner")).toHaveTextContent(
        "EquipmentResolveVerification"
      );

      // Non-Idle Occupied unit with verificationRequired=true (e.g. Stopping after GracefulStopFailed):
      // hides VERIFY: NOT_STARTED, shows VERIFY: STOPPED_UNLOAD, and dispatches cleanly!
      const stuckStoppingPatch = decodeValue(
        {
          seq: 486,
          table: MonitorTableNames.EquipmentAreaView,
          key: "AREA-03",
          op: "upsert",
          view: {
            ...area3,
            maintenanceMode: "Draining",
            units: area3.units.map((u) => ({
              ...u,
              executionState: "Stopping",
              occupancyPhase: "Occupied",
              verificationRequired: true,
              verificationReason: "GRACEFUL_STOP_FAILED",
            })),
            lastGlobalSeq: 486,
          },
        },
        SsePatchEnvelopeSchema
      );
      expect(stuckStoppingPatch.ok).toBe(true);
      if (stuckStoppingPatch.ok) {
        act(() => {
          store.dispatch({
            type: MonitorStoreActionTypes.SseMessage,
            message: { kind: "patch", payload: stuckStoppingPatch.value },
          });
        });
      }
      expect(screen.queryByTestId("btn-eq-verif-not-started-DEV-04")).toBeNull();
      expect(screen.getByTestId("btn-eq-verif-stopped-DEV-04")).toBeInTheDocument();
      fireEvent.click(screen.getByTestId("btn-eq-verif-stopped-DEV-04"));
      expect(screen.queryByTestId("reject-banner")).toBeNull();
      expect(screen.getByTestId("control-notice-banner")).toHaveTextContent(
        "EquipmentResolveVerification"
      );

      // Non-Idle Occupied unit with heartbeatLost=true (Running):
      // hides VERIFY: NOT_STARTED, shows VERIFY: STOPPED_UNLOAD, and dispatches cleanly!
      const hbLostPatch = decodeValue(
        {
          seq: 487,
          table: MonitorTableNames.EquipmentAreaView,
          key: "AREA-03",
          op: "upsert",
          view: {
            ...area3,
            maintenanceMode: "Draining",
            units: area3.units.map((u) => ({
              ...u,
              executionState: "Running",
              occupancyPhase: "Occupied",
              verificationRequired: false,
              heartbeatLost: true,
              heartbeatLostReason: "HB_TIMEOUT",
            })),
            lastGlobalSeq: 487,
          },
        },
        SsePatchEnvelopeSchema
      );
      expect(hbLostPatch.ok).toBe(true);
      if (hbLostPatch.ok) {
        act(() => {
          store.dispatch({
            type: MonitorStoreActionTypes.SseMessage,
            message: { kind: "patch", payload: hbLostPatch.value },
          });
        });
      }
      expect(screen.queryByTestId("btn-eq-verif-not-started-DEV-04")).toBeNull();
      expect(screen.getByTestId("btn-eq-verif-stopped-DEV-04")).toBeInTheDocument();
      fireEvent.click(screen.getByTestId("btn-eq-verif-stopped-DEV-04"));
      expect(screen.queryByTestId("reject-banner")).toBeNull();
      expect(screen.getByTestId("control-notice-banner")).toHaveTextContent(
        "EquipmentResolveVerification"
      );
    }

    store.dispose();
  });
});

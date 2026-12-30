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
import {
  CustodyEntryRowSchema,
  CustodyPoolViewSchema,
  CustodyReBatchViewSchema,
  DeliveryTransferViewSchema,
  EquipmentUnitRowSchema,
  LotViewSchema,
  ProcessBatchRowSchema,
  decodeValue,
} from "../protocol/readSideSchemas";
import { INITIAL_MONITOR_STORE_STATE, MonitorRxStore } from "../streams/monitorStore";
import {
  buildSpatialCustodyHighlightCommand,
  hasPhysicalPoolCapBreach,
} from "../streams/spatialAuditBuilder";
import { renderSpatialCustody } from "../state/monitorStateMachine";

describe("Spatial Custody Wallboard (W2b4-06: SPATIAL I-11, CustodyZonesPanel, UX-1 & UX-2)", () => {
  it("renders SPATIAL I-11 PASS, STAGED/IN-TRANSIT totals, CustodyZonesPanel bars & dwell timers, UX-1 equipment context/UTC/wait, UX-2 Route Graph IN-FLIGHT badges, and click-to-highlight Lot", () => {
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

    // TopConservationBar SPATIAL I-11 + STAGED / IN-TRANSIT totals
    expect(screen.getByTestId("badge-spatial-i11")).toHaveTextContent("SPATIAL I-11: PASS");
    expect(screen.getByTestId("spatial-staged-total")).toHaveTextContent("STAGED 53");
    expect(screen.getByTestId("spatial-intransit-total")).toHaveTextContent("IN-TRANSIT 30");

    // CustodyZonesPanel global + partition dual-cap bars, dwell list & live wait duration, active transfers
    expect(screen.getByTestId("custody-zones-summary")).toHaveTextContent(
      "2 POOLS · STAGED 53 · TRANSIT 30 (1)"
    );
    expect(screen.getByTestId("custody-pool-slots-POOL-AREA01-OUT")).toHaveTextContent("1+0/6 (17%)");
    expect(screen.getByTestId("custody-pool-items-POOL-AREA01-OUT")).toHaveTextContent("33+0/200 (17%)");
    expect(screen.getByTestId("custody-partition-POOL-AREA01-OUT-PART-A1-MAIN")).toHaveTextContent(
      "PART-A1-MAIN"
    );
    expect(screen.getByTestId("custody-pool-slots-POOL-STAGING-01")).toHaveTextContent("1+1/8 (25%)");
    expect(screen.getByTestId("custody-pool-items-POOL-STAGING-01")).toHaveTextContent("20+30/300 (17%)");
    expect(screen.getByTestId("custody-entry-dwell-SLOT-A1-01")).toHaveTextContent(
      "WAIT 00:15:00 · Warning"
    );
    expect(screen.getByTestId("custody-entry-dwell-SLOT-STG-01")).toHaveTextContent(
      "WAIT 01:00:00 · Escalated"
    );
    expect(screen.getByTestId("custody-entry-dwell-SLOT-STG-02")).toHaveTextContent("UTC · None");
    expect(screen.getByTestId("transfer-row-XFER-901")).toHaveTextContent(
      "XFER-901 · PB-802 · LOT-2207 (30) · POOL-AREA01-OUT → POOL-STAGING-01 [AGV-07]"
    );

    // UX-1: Equipment card active batch context (WO / Lot / Qty), explicit UTC timezone, queued wait duration
    expect(screen.getByTestId("device-active-ctx-DEV-01")).toHaveTextContent(
      "WO WO-1042 · LOT LOT-2201"
    );
    expect(screen.getByTestId("device-active-ctx-DEV-01")).toHaveTextContent("QTY 120");
    expect(screen.getByTestId("device-provenance-DEV-01")).toHaveTextContent("UTC");
    expect(screen.getByTestId("area-queued-wait-AREA-01")).toHaveTextContent("WAIT 00:06:40");
    expect(screen.getByTestId("device-active-ctx-DEV-03")).toHaveTextContent(
      "WO WO-1045 · LOT LOT-2207"
    );
    expect(screen.queryByTestId("device-active-ctx-DEV-02")).toBeNull();

    // UX-2: Route Graph live IN-FLIGHT badge matches LOT-2201 activeProcessBatches (120 items on NODE-A3)
    expect(screen.getByTestId("route-graph-inflight-total")).toHaveTextContent("IN-FLIGHT 120");
    expect(screen.getByTestId("route-node-inflight-NODE-A3")).toHaveTextContent("IN-FLIGHT 120");
    expect(screen.queryByTestId("route-node-inflight-NODE-A1")).toBeNull();

    // Click-to-highlight Lot from CustodyZonesPanel dwell entry -> highlights LOT-2207 & updates Route Graph to 60 on NODE-A5
    fireEvent.click(screen.getByTestId("custody-entry-SLOT-STG-01"));
    expect(screen.queryByTestId("reject-banner")).toBeNull();
    expect(screen.getByTestId("lot-card-LOT-2207").getAttribute("data-highlighted")).toBe("true");
    expect(screen.getByTestId("lot-card-LOT-2201").getAttribute("data-highlighted")).toBe("false");
    expect(screen.getByTestId("route-graph-inflight-total")).toHaveTextContent("IN-FLIGHT 60");
    expect(screen.getByTestId("route-node-inflight-NODE-A5")).toHaveTextContent("IN-FLIGHT 60");

    // Click-to-highlight Lot from Active Transfer row -> keeps LOT-2207 highlighted cleanly
    fireEvent.click(screen.getByTestId("transfer-row-XFER-901"));
    expect(screen.queryByTestId("reject-banner")).toBeNull();
    expect(screen.getByTestId("lot-card-LOT-2207").getAttribute("data-highlighted")).toBe("true");
    expect(screen.getByTestId("transfer-row-XFER-901").getAttribute("data-highlighted")).toBe("true");

    // Cross-WO click-to-highlight: filter by WO-1042, then click SLOT-STG-01 (LOT-2207 / WO-1045) -> clears WO filter so LOT-2207 is visible & highlighted
    fireEvent.click(screen.getByTestId("wo-card-WO-1042"));
    expect(screen.queryByTestId("lot-card-LOT-2207")).toBeNull();
    fireEvent.click(screen.getByTestId("custody-entry-SLOT-STG-01"));
    expect(screen.getByTestId("lot-card-LOT-2207").getAttribute("data-highlighted")).toBe("true");

    // Click EquipmentUnitCard active lot highlight button (DEV-01 -> LOT-2201)
    fireEvent.click(screen.getByTestId("btn-device-highlight-lot-DEV-01"));
    expect(screen.queryByTestId("reject-banner")).toBeNull();
    expect(screen.getByTestId("lot-card-LOT-2201").getAttribute("data-highlighted")).toBe("true");

    store.dispose();
  });

  it("updates CustodyZonesPanel & SPATIAL I-11 live via SSE patches and rejects click-to-highlight when target Lot is missing", () => {
    const fixture = loadBuiltInReplayFixture();
    if (fixture === undefined) {
      throw new Error("expected replay fixture");
    }

    const store = new MonitorRxStore(INITIAL_MONITOR_STORE_STATE);
    store.dispatch({
      type: MonitorStoreActionTypes.SnapshotLoaded,
      health: { ...fixture.health, dataSourceMode: "Live" },
      snapshot: { ...fixture.snapshot, dataSourceMode: "Live" },
    });

    render(<App store={store} />);

    // SSE DeliveryTransferView patch with unknown lot -> renders row, clicking rejects UI_CUSTODY_HIGHLIGHT_TARGET_MISSING
    const orphanTransferPatch = decodeValue(
      {
        seq: 485,
        table: MonitorTableNames.DeliveryTransferView,
        key: "XFER-ORPHAN",
        op: "upsert",
        view: {
          transferId: "XFER-ORPHAN",
          processBatchId: "PB-999",
          workOrderId: "WO-1045",
          lotId: "LOT-MISSING-999",
          itemCount: 10,
          amountMinor: 10000,
          custodyStage: "InTransit",
          destBinding: "Unbound",
          verificationStatus: "Clear",
          sourceLocation: "POOL-AREA01-OUT",
          destLocation: "POOL-STAGING-01",
          attemptEpoch: 1,
          divertCount: 0,
          updatedAtMillis: 1700002210000,
          lastGlobalSeq: 485,
        },
      },
      SsePatchEnvelopeSchema
    );
    expect(orphanTransferPatch.ok).toBe(true);
    if (orphanTransferPatch.ok) {
      act(() => {
        store.dispatch({
          type: MonitorStoreActionTypes.SseMessage,
          message: { kind: "patch", payload: orphanTransferPatch.value },
        });
      });
    }
    expect(screen.getByTestId("spatial-intransit-total")).toHaveTextContent("IN-TRANSIT 40");
    expect(screen.getByTestId("transfer-row-XFER-ORPHAN")).toHaveTextContent("LOT-MISSING-999");

    // SSE CustodyReBatchView patch renders ReBatch Sagas section
    const rebatchPatch = decodeValue(
      {
        seq: 486,
        table: MonitorTableNames.CustodyReBatchView,
        key: "RB-501",
        op: "upsert",
        view: {
          reBatchId: "RB-501",
          workOrderId: "WO-1042",
          lotId: "LOT-2201",
          reBatchPhase: "Completed",
          verificationStatus: "Clear",
          sourceProcessBatchIds: ["PB-773"],
          targetProcessBatchIds: ["PB-774"],
          sourceItemsTotal: 33,
          targetItemsTotal: 33,
          sourceAmountMinorTotal: 33000,
          targetAmountMinorTotal: 33000,
          lineageReceiptId: "LIN-501",
          updatedAtMillis: 1700002215000,
          lastGlobalSeq: 486,
        },
      },
      SsePatchEnvelopeSchema
    );
    expect(rebatchPatch.ok).toBe(true);
    if (rebatchPatch.ok) {
      act(() => {
        store.dispatch({
          type: MonitorStoreActionTypes.SseMessage,
          message: { kind: "patch", payload: rebatchPatch.value },
        });
      });
    }
    expect(screen.getByTestId("rebatch-row-RB-501")).toHaveTextContent("RB-501 · LOT-2201 · 33 → 33");

    // Remove XFER-ORPHAN back to exact I-11 match (703) then test missing lot highlight via transfer with missing lot in balanced state
    const delOrphanPatch = decodeValue(
      {
        seq: 487,
        table: MonitorTableNames.DeliveryTransferView,
        key: "XFER-ORPHAN",
        op: "delete",
        view: null,
      },
      SsePatchEnvelopeSchema
    );
    expect(delOrphanPatch.ok).toBe(true);
    if (delOrphanPatch.ok) {
      act(() => {
        store.dispatch({
          type: MonitorStoreActionTypes.SseMessage,
          message: { kind: "patch", payload: delOrphanPatch.value },
        });
      });
    }
    expect(screen.getByTestId("spatial-intransit-total")).toHaveTextContent("IN-TRANSIT 30");

    // Replace XFER-901 with missing lotId (keeping itemCount=30 so I-11 stays 703) -> clicking rejects UI_CUSTODY_HIGHLIGHT_TARGET_MISSING
    const missingLotXferPatch = decodeValue(
      {
        seq: 488,
        table: MonitorTableNames.DeliveryTransferView,
        key: "XFER-901",
        op: "upsert",
        view: {
          transferId: "XFER-901",
          processBatchId: "PB-802",
          workOrderId: "WO-1045",
          lotId: "LOT-GHOST-404",
          itemCount: 30,
          amountMinor: 30000,
          custodyStage: "InTransit",
          destBinding: "Reserved",
          verificationStatus: "Clear",
          sourceLocation: "POOL-AREA01-OUT",
          destLocation: "POOL-STAGING-01",
          reservationId: "RES-901",
          leaseExpiresAtMillis: 1700002800000,
          attemptEpoch: 1,
          divertCount: 0,
          updatedAtMillis: 1700002220000,
          lastGlobalSeq: 488,
        },
      },
      SsePatchEnvelopeSchema
    );
    expect(missingLotXferPatch.ok).toBe(true);
    if (missingLotXferPatch.ok) {
      act(() => {
        store.dispatch({
          type: MonitorStoreActionTypes.SseMessage,
          message: { kind: "patch", payload: missingLotXferPatch.value },
        });
      });
    }
    fireEvent.click(screen.getByTestId("transfer-row-XFER-901"));
    expect(screen.getByTestId("reject-banner")).toHaveTextContent(
      `REJECTED: ${MonitorRejectCodes.UI_CUSTODY_HIGHLIGHT_TARGET_MISSING}`
    );

    // SSE I-11 InvariantViolationView flips SPATIAL I-11 badge to FAIL_HALTED
    const i11VioPatch = decodeValue(
      {
        seq: 489,
        table: MonitorTableNames.InvariantViolationView,
        key: "vio-i11-489",
        op: "upsert",
        view: {
          violationId: "vio-i11-489",
          invariantCode: "I-11",
          severity: "FATAL_HALT",
          globalSeq: 489,
          aggregateType: "CustodyPool",
          aggregateId: "POOL-AREA01-OUT",
          expectedFormula: "spatialTotal == conwipActiveWipItems",
          actualValuesJson: '{"spatialTotal":705,"wip":703}',
          detectedAtMillis: 1700002225000,
          projectionHalted: true,
        },
      },
      SsePatchEnvelopeSchema
    );
    expect(i11VioPatch.ok).toBe(true);
    if (i11VioPatch.ok) {
      act(() => {
        store.dispatch({
          type: MonitorStoreActionTypes.SseMessage,
          message: { kind: "patch", payload: i11VioPatch.value },
        });
      });
    }
    expect(screen.getByTestId("badge-spatial-i11")).toHaveTextContent("SPATIAL I-11: FAIL_HALTED");

    store.dispose();
  });

  it("handles SSE CustodyPoolView upsert/delete, Depositing handoff (pool + area), Fork side-branch exclusion, PostConditioning deduction, SHOW ALL toggle, split-lot highlight, pool-1 & UX-2 audit", () => {
    const fixture = loadBuiltInReplayFixture();
    if (fixture === undefined) {
      throw new Error("expected replay fixture");
    }
    const store = new MonitorRxStore(INITIAL_MONITOR_STORE_STATE);
    store.dispatch({
      type: MonitorStoreActionTypes.SnapshotLoaded,
      health: { ...fixture.health, dataSourceMode: "Live" },
      snapshot: { ...fixture.snapshot, dataSourceMode: "Live" },
    });
    const mainView = render(<App store={store} />);

    // 1. SSE CustodyPoolView delete removes POOL-AREA01-OUT (33 items) -> STAGED drops 53 -> 20
    const delPoolPatch = decodeValue(
      {
        seq: 490,
        table: MonitorTableNames.CustodyPoolView,
        key: "POOL-AREA01-OUT",
        op: "delete",
        view: null,
      },
      SsePatchEnvelopeSchema
    );
    expect(delPoolPatch.ok).toBe(true);
    if (delPoolPatch.ok) {
      act(() => {
        store.dispatch({
          type: MonitorStoreActionTypes.SseMessage,
          message: { kind: "patch", payload: delPoolPatch.value },
        });
      });
    }
    expect(screen.getByTestId("spatial-staged-total")).toHaveTextContent("STAGED 20");

    // 2. SSE CustodyPoolView upsert restores POOL-AREA01-OUT + adds Fork side-branch PB-SIDE (40 items)
    const pool0 = fixture.snapshot.custodyPools[0];
    const lot0 = fixture.snapshot.lots[0];
    if (pool0 === undefined || lot0 === undefined) {
      throw new Error("expected pool0 and lot0");
    }
    const sideLotPatch = decodeValue(
      {
        seq: 491,
        table: MonitorTableNames.LotView,
        key: lot0.originalLotId,
        op: "upsert",
        view: {
          ...lot0,
          activeProcessBatches: [
            ...lot0.activeProcessBatches,
            {
              processBatchId: "PB-SIDE-40",
              nodeId: "NODE-A3",
              areaId: "AREA-01",
              itemCount: 40,
              amountMinor: 40000,
              executionTokenId: "TK-SIDE",
              isDecisionPoint: false,
              countsTowardConservation: false,
            },
          ],
        },
      },
      SsePatchEnvelopeSchema
    );
    expect(sideLotPatch.ok).toBe(true);
    if (sideLotPatch.ok) {
      act(() => {
        store.dispatch({
          type: MonitorStoreActionTypes.SseMessage,
          message: { kind: "patch", payload: sideLotPatch.value },
        });
      });
    }
    // UX-2 Route Graph badge MUST still show 120 (excluding 40-item side branch)
    expect(screen.getByTestId("route-graph-inflight-total")).toHaveTextContent("IN-FLIGHT 120");

    const upsertPoolWithSide = decodeValue(
      {
        seq: 492,
        table: MonitorTableNames.CustodyPoolView,
        key: pool0.poolId,
        op: "upsert",
        view: {
          ...pool0,
          occupiedSlots: 2,
          occupiedItems: 73,
          occupiedAmountMinor: 73000,
          partitions: [
            {
              ...pool0.partitions[0],
              occupiedSlots: 2,
              occupiedItems: 73,
              occupiedAmountMinor: 73000,
            },
            ...pool0.partitions.slice(1),
          ],
          entries: [
            ...pool0.entries,
            {
              slotId: "SLOT-A1-SIDE",
              partitionId: "PART-A1-MAIN",
              processBatchId: "PB-SIDE-40",
              workOrderId: "WO-1042",
              lotId: "LOT-2201",
              originalLotId: "LOT-2201",
              entryId: "ENT-SIDE-40",
              reservationId: "RES-SIDE-40",
              itemCount: 40,
              amountMinor: 40000,
              slotState: "Occupied",
              dwellAlertLevel: "None",
              storedAtMillis: 1700002000000,
            },
          ],
        },
      },
      SsePatchEnvelopeSchema
    );
    expect(upsertPoolWithSide.ok).toBe(true);
    if (upsertPoolWithSide.ok) {
      act(() => {
        store.dispatch({
          type: MonitorStoreActionTypes.SseMessage,
          message: { kind: "patch", payload: upsertPoolWithSide.value },
        });
      });
    }
    // Side branch PB-SIDE-40 excluded from STAGED -> remains 53 (33 + 20)
    expect(screen.getByTestId("spatial-staged-total")).toHaveTextContent("STAGED 53");

    // Finding #2: clicking SLOT-A1-01 while Fork side-branch PB-SIDE-40 (40 items) is staged in POOL-AREA01-OUT
    // MUST succeed without triggering UI_SPATIAL_I11_MISMATCH (conserved occupied 33 <= 53, raw 73 <= 200 cap)
    fireEvent.click(screen.getByTestId("custody-entry-SLOT-A1-01"));
    expect(screen.queryByTestId("reject-banner")).toBeNull();
    expect(screen.getByTestId("lot-card-LOT-2201")).toHaveAttribute("data-highlighted", "true");

    // 3. Depositing transfer matching occupied POOL-AREA01-OUT entry (PB-773 / RES-773) is deduplicated from IN-TRANSIT
    const depositingPoolHandoff = decodeValue(
      {
        seq: 493,
        table: MonitorTableNames.DeliveryTransferView,
        key: "XFER-DEP-POOL",
        op: "upsert",
        view: {
          transferId: "XFER-DEP-POOL",
          processBatchId: "PB-773",
          workOrderId: "WO-1042",
          lotId: "LOT-2201",
          itemCount: 33,
          amountMinor: 33000,
          custodyStage: "Depositing",
          destBinding: "Reserved",
          verificationStatus: "Clear",
          sourceLocation: "AREA-01",
          destLocation: "POOL-AREA01-OUT",
          reservationId: "RES-773",
          leaseExpiresAtMillis: 1700003000000,
          attemptEpoch: 1,
          divertCount: 0,
          updatedAtMillis: 1700002210000,
          lastGlobalSeq: 493,
        },
      },
      SsePatchEnvelopeSchema
    );
    expect(depositingPoolHandoff.ok).toBe(true);
    if (depositingPoolHandoff.ok) {
      act(() => {
        store.dispatch({
          type: MonitorStoreActionTypes.SseMessage,
          message: { kind: "patch", payload: depositingPoolHandoff.value },
        });
      });
    }
    expect(screen.getByTestId("spatial-intransit-total")).toHaveTextContent("IN-TRANSIT 30");

    // 4. Depositing transfer matching active destination-area unit (DEV-01: WO-1042 / LOT-2201 / 120) is deduplicated from IN-TRANSIT
    const depositingAreaActive = decodeValue(
      {
        seq: 494,
        table: MonitorTableNames.DeliveryTransferView,
        key: "XFER-DEP-AREA",
        op: "upsert",
        view: {
          transferId: "XFER-DEP-AREA",
          processBatchId: "PB-771",
          workOrderId: "WO-1042",
          lotId: "LOT-2201",
          itemCount: 120,
          amountMinor: 120000,
          custodyStage: "Depositing",
          destBinding: "Reserved",
          verificationStatus: "Clear",
          sourceLocation: "POOL-STAGING-01",
          destLocation: "AREA-01",
          reservationId: "RES-AREA-01",
          leaseExpiresAtMillis: 1700003000000,
          attemptEpoch: 1,
          divertCount: 0,
          updatedAtMillis: 1700002215000,
          lastGlobalSeq: 494,
        },
      },
      SsePatchEnvelopeSchema
    );
    expect(depositingAreaActive.ok).toBe(true);
    if (depositingAreaActive.ok) {
      act(() => {
        store.dispatch({
          type: MonitorStoreActionTypes.SseMessage,
          message: { kind: "patch", payload: depositingAreaActive.value },
        });
      });
    }
    expect(screen.getByTestId("spatial-intransit-total")).toHaveTextContent("IN-TRANSIT 30");

    // 5. Terminal Delivered transfer hidden by default -> SHOW ALL / ACTIVE ONLY toggle reveals and hides it
    const deliveredTransfer = decodeValue(
      {
        seq: 495,
        table: MonitorTableNames.DeliveryTransferView,
        key: "XFER-DONE-1",
        op: "upsert",
        view: {
          transferId: "XFER-DONE-1",
          processBatchId: "PB-770",
          workOrderId: "WO-1042",
          lotId: "LOT-2201",
          itemCount: 10,
          amountMinor: 10000,
          custodyStage: "Delivered",
          destBinding: "Unbound",
          verificationStatus: "Clear",
          sourceLocation: "POOL-AREA01-OUT",
          destLocation: "POOL-STAGING-01",
          attemptEpoch: 1,
          divertCount: 0,
          updatedAtMillis: 1700002220000,
          lastGlobalSeq: 495,
        },
      },
      SsePatchEnvelopeSchema
    );
    expect(deliveredTransfer.ok).toBe(true);
    if (deliveredTransfer.ok) {
      act(() => {
        store.dispatch({
          type: MonitorStoreActionTypes.SseMessage,
          message: { kind: "patch", payload: deliveredTransfer.value },
        });
      });
    }
    expect(screen.queryByTestId("transfer-row-XFER-DONE-1")).toBeNull();
    fireEvent.click(screen.getByTestId("btn-toggle-all-transfers"));
    expect(screen.getByTestId("transfer-row-XFER-DONE-1")).toBeInTheDocument();
    fireEvent.click(screen.getByTestId("btn-toggle-all-transfers"));
    expect(screen.queryByTestId("transfer-row-XFER-DONE-1")).toBeNull();

    // 6. PostConditioning unit activeItemCount deducted from equipmentActiveItems
    const area1 = fixture.snapshot.areas[0];
    if (area1 !== undefined) {
      const postCondPatch = decodeValue(
        {
          seq: 496,
          table: MonitorTableNames.EquipmentAreaView,
          key: area1.areaId,
          op: "upsert",
          view: {
            ...area1,
            units: area1.units.map((u) =>
              u.equipmentId === "DEV-01" ? { ...u, occupancyPhase: "PostConditioning" } : u
            ),
          },
        },
        SsePatchEnvelopeSchema
      );
      expect(postCondPatch.ok).toBe(true);
      if (postCondPatch.ok) {
        act(() => {
          store.dispatch({
            type: MonitorStoreActionTypes.SseMessage,
            message: { kind: "patch", payload: postCondPatch.value },
          });
        });
      }
      expect(store.getSnapshot().spatialSummary.equipmentActiveItems).toBe(280);
    }

    mainView.unmount();
    store.dispose();

    // 7. Split-lot highlight parity on CustodyReBatchView & ActiveTransfersList + UX-2 drift detection
    const cleanStore = new MonitorRxStore(INITIAL_MONITOR_STORE_STATE);
    const splitLotRes = decodeValue({ ...lot0, lotId: "LOT-2201-SPLIT-B" }, LotViewSchema);
    const splitRbRes = decodeValue(
      {
        reBatchId: "RB-SPLIT-1",
        workOrderId: "WO-1042",
        lotId: "LOT-2201-SPLIT-B",
        reBatchPhase: "Completed",
        verificationStatus: "Clear",
        sourceProcessBatchIds: ["PB-773"],
        targetProcessBatchIds: ["PB-774"],
        sourceItemsTotal: 33,
        targetItemsTotal: 33,
        sourceAmountMinorTotal: 33000,
        targetAmountMinorTotal: 33000,
        updatedAtMillis: 1700002225000,
        lastGlobalSeq: 482,
      },
      CustodyReBatchViewSchema
    );
    expect(splitLotRes.ok).toBe(true);
    expect(splitRbRes.ok).toBe(true);
    if (splitLotRes.ok && splitRbRes.ok) {
      cleanStore.dispatch({
        type: MonitorStoreActionTypes.SnapshotLoaded,
        health: { ...fixture.health, dataSourceMode: "Live" },
        snapshot: {
          ...fixture.snapshot,
          dataSourceMode: "Live",
          lots: [splitLotRes.value, ...fixture.snapshot.lots.slice(1)],
          custodyReBatches: [splitRbRes.value],
        },
      });
      const { unmount } = render(<App store={cleanStore} />);
      const splitReBatchRow = screen.getByTestId("rebatch-row-RB-SPLIT-1");
      fireEvent.click(splitReBatchRow);
      expect(splitReBatchRow.getAttribute("data-highlighted")).toBe("true");
      unmount();
    }
    cleanStore.dispose();

    // 8. Pool-1 violation (pool[1].occupiedItems > spatialSummary.custodyPoolItems) is caught on click-to-highlight (not pool-0-only)
    const pool1ViolationStore = new MonitorRxStore(INITIAL_MONITOR_STORE_STATE);
    const pool1 = fixture.snapshot.custodyPools[1];
    if (pool1 !== undefined) {
      pool1ViolationStore.dispatch({
        type: MonitorStoreActionTypes.SnapshotLoaded,
        health: { ...fixture.health, dataSourceMode: "Live" },
        snapshot: {
          ...fixture.snapshot,
          dataSourceMode: "Live",
          custodyPools: [
            pool0,
            { ...pool1, occupiedItems: 60 },
          ],
        },
      });
      const renderedPool1 = render(<App store={pool1ViolationStore} />);
      fireEvent.click(renderedPool1.getByTestId("custody-entry-SLOT-STG-01"));
      expect(renderedPool1.getByTestId("reject-banner")).toHaveTextContent(
        `REJECTED: ${MonitorRejectCodes.UI_SPATIAL_I11_MISMATCH}`
      );
      renderedPool1.unmount();
    }
    pool1ViolationStore.dispose();

    // 9. Non-tautological UX-2 mismatch between activeProcessBatches (120) and lot.counters.inFlightItems (110) rejects UI_UX2_INFLIGHT_BADGE_MISMATCH
    const ux2DriftStore = new MonitorRxStore(INITIAL_MONITOR_STORE_STATE);
    ux2DriftStore.dispatch({
      type: MonitorStoreActionTypes.SnapshotLoaded,
      health: { ...fixture.health, dataSourceMode: "Live" },
      snapshot: {
        ...fixture.snapshot,
        dataSourceMode: "Live",
        lots: [
          {
            ...lot0,
            counters: { ...lot0.counters, inFlightItems: 110 },
          },
          ...fixture.snapshot.lots.slice(1),
        ],
      },
    });
    const renderedUx2 = render(<App store={ux2DriftStore} />);
    fireEvent.click(renderedUx2.getByTestId("custody-entry-SLOT-A1-01"));
    expect(renderedUx2.getByTestId("reject-banner")).toHaveTextContent(
      `REJECTED: ${MonitorRejectCodes.UI_UX2_INFLIGHT_BADGE_MISMATCH}`
    );
    renderedUx2.unmount();
    ux2DriftStore.dispose();
  });

  it("enforces fail-closed Zod boundary decoding on CustodyPoolView, DeliveryTransferView, CustodyReBatchView, and UX-1 EquipmentUnitRow", () => {
    // SharedStaging with boundAreaId must fail closed
    const badZonePool = decodeValue(
      {
        poolId: "POOL-BAD",
        zoneKind: "SharedStaging",
        boundAreaId: "AREA-01",
        poolPhase: "Active",
        maxBatchSlots: 4,
        maxTotalItems: 100,
        occupiedSlots: 0,
        reservedSlots: 0,
        occupiedItems: 0,
        reservedItems: 0,
        occupiedAmountMinor: 0,
        reservedAmountMinor: 0,
        partitions: [
          {
            partitionId: "P1",
            maxBatchSlots: 4,
            maxTotalItems: 100,
            occupiedSlots: 0,
            reservedSlots: 0,
            occupiedItems: 0,
            reservedItems: 0,
            occupiedAmountMinor: 0,
            reservedAmountMinor: 0,
          },
        ],
        entries: [],
        updatedAtMillis: 1,
        lastGlobalSeq: 1,
      },
      CustodyPoolViewSchema
    );
    expect(badZonePool.ok).toBe(false);

    // Transfer with same sourceLocation and destLocation must fail closed
    const badTransfer = decodeValue(
      {
        transferId: "XFER-BAD",
        processBatchId: "PB-1",
        workOrderId: "WO-1",
        lotId: "LOT-1",
        itemCount: 10,
        amountMinor: 100,
        custodyStage: "InTransit",
        destBinding: "Unbound",
        verificationStatus: "Clear",
        sourceLocation: "P1",
        destLocation: "P1",
        attemptEpoch: 1,
        divertCount: 0,
        updatedAtMillis: 1,
        lastGlobalSeq: 1,
      },
      DeliveryTransferViewSchema
    );
    expect(badTransfer.ok).toBe(false);

    // ReBatch with overlapping source/target batch IDs must fail closed
    const badReBatch = decodeValue(
      {
        reBatchId: "RB-BAD",
        workOrderId: "WO-1",
        lotId: "LOT-1",
        reBatchPhase: "Completed",
        verificationStatus: "Clear",
        sourceProcessBatchIds: ["PB-1"],
        targetProcessBatchIds: ["PB-1"],
        sourceItemsTotal: 10,
        targetItemsTotal: 10,
        sourceAmountMinorTotal: 100,
        targetAmountMinorTotal: 100,
        updatedAtMillis: 1,
        lastGlobalSeq: 1,
      },
      CustodyReBatchViewSchema
    );
    expect(badReBatch.ok).toBe(false);

    // Available EquipmentUnitRow carrying activeWorkOrderId must fail closed
    const badAvailableUnit = decodeValue(
      {
        equipmentId: "DEV-BAD",
        areaId: "AREA-01",
        executionState: "Idle",
        occupancyPhase: "Available",
        taskRunEpoch: 1,
        transitionEpoch: 1,
        heartbeatLost: false,
        verificationRequired: false,
        keepAliveAlert: false,
        pendingOutboxCount: 0,
        capabilities: ["Start"],
        activeWorkOrderId: "WO-1",
      },
      EquipmentUnitRowSchema
    );
    expect(badAvailableUnit.ok).toBe(false);
  });

  it("preserves backend equipmentActiveItems across non-area SSE patches and fails closed on EquipmentAreaView post-conditioning underflow (Finding #2)", () => {
    const fixture = loadBuiltInReplayFixture();
    if (fixture === undefined) {
      throw new Error("expected fixture");
    }
    const area0 = fixture.snapshot.areas[0];
    const pool0 = fixture.snapshot.custodyPools[0];
    const xfer0 = fixture.snapshot.deliveryTransfers[0];
    const lot0 = fixture.snapshot.lots[0];
    if (area0 === undefined || pool0 === undefined || xfer0 === undefined || lot0 === undefined) {
      throw new Error("expected fixture rows");
    }

    // Backend spatialSummary.equipmentActiveItems (150) intentionally differs from raw area.inFlightItems (e.g. departed batch / side branch excluded by backend)
    const divergentFixture = {
      ...fixture,
      health: { ...fixture.health, dataSourceMode: "Live" as const },
      snapshot: {
        ...fixture.snapshot,
        dataSourceMode: "Live" as const,
        areas: [
          { ...area0, inFlightItems: area0.inFlightItems + 40 },
          ...fixture.snapshot.areas.slice(1),
        ],
        spatialSummary: {
          ...fixture.snapshot.spatialSummary,
          equipmentActiveItems: 150,
        },
      },
    };
    const store = new MonitorRxStore(INITIAL_MONITOR_STORE_STATE);
    store.dispatch({
      type: MonitorStoreActionTypes.SnapshotLoaded,
      health: divergentFixture.health,
      snapshot: divergentFixture.snapshot,
    });
    const view = render(<App store={store} />);
    expect(store.getSnapshot().spatialSummary.equipmentActiveItems).toBe(150);

    // 1. CustodyPoolView, DeliveryTransferView, LotView, and non-I11 InvariantViolationView SSE patches MUST NOT clobber equipmentActiveItems
    const nonAreaPatches = [
      decodeValue(
        {
          seq: 501,
          table: MonitorTableNames.CustodyPoolView,
          key: pool0.poolId,
          op: "upsert",
          view: { ...pool0, lastGlobalSeq: 501 },
        },
        SsePatchEnvelopeSchema
      ),
      decodeValue(
        {
          seq: 502,
          table: MonitorTableNames.DeliveryTransferView,
          key: xfer0.transferId,
          op: "upsert",
          view: { ...xfer0, lastGlobalSeq: 502 },
        },
        SsePatchEnvelopeSchema
      ),
      decodeValue(
        {
          seq: 503,
          table: MonitorTableNames.LotView,
          key: lot0.originalLotId,
          op: "upsert",
          view: { ...lot0, lastGlobalSeq: 503 },
        },
        SsePatchEnvelopeSchema
      ),
    ];
    for (const p of nonAreaPatches) {
      expect(p.ok).toBe(true);
      if (p.ok) {
        act(() => {
          store.dispatch({
            type: MonitorStoreActionTypes.SseMessage,
            message: { kind: "patch", payload: p.value },
          });
        });
      }
      expect(store.getSnapshot().spatialSummary.equipmentActiveItems).toBe(150);
    }

    // 2. EquipmentAreaView SSE patch where inFlightItems < PostConditioning unit activeItemCount MUST NOT underflow negative; fails closed with FAIL_HALTED
    const unit0 = area0.units[0];
    if (unit0 === undefined) {
      throw new Error("expected area0.units[0]");
    }
    const underflowAreaPatch = decodeValue(
      {
        seq: 504,
        table: MonitorTableNames.EquipmentAreaView,
        key: area0.areaId,
        op: "upsert",
        view: {
          ...area0,
          inFlightItems: 5,
          units: [
            {
              ...unit0,
              executionState: "Idle",
              occupancyPhase: "PostConditioning",
              activeItemCount: 50,
            },
            ...area0.units.slice(1),
          ],
          lastGlobalSeq: 504,
        },
      },
      SsePatchEnvelopeSchema
    );
    expect(underflowAreaPatch.ok).toBe(true);
    if (underflowAreaPatch.ok) {
      act(() => {
        store.dispatch({
          type: MonitorStoreActionTypes.SseMessage,
          message: { kind: "patch", payload: underflowAreaPatch.value },
        });
      });
    }
    expect(store.getSnapshot().spatialSummary.equipmentActiveItems).toBeGreaterThanOrEqual(0);
    expect(store.getSnapshot().spatialSummary.i11Status).toBe("FAIL_HALTED");
    expect(store.getSnapshot().ui.connectionState).toBe("ProjectionHalted");
    expect(screen.getByTestId("badge-spatial-i11")).toHaveTextContent("SPATIAL I-11: FAIL_HALTED");
    expect(screen.getByTestId("badge-invariant")).toHaveTextContent("INVARIANT: FAIL_HALTED");

    view.unmount();
    store.dispose();
  });

  it("never masks physical pool cap breach (or 2^54 overflow) behind Fork side-branch exclusion during click-to-highlight audit (Findings #2 & #3)", () => {
    const fixture = loadBuiltInReplayFixture();
    if (fixture === undefined) {
      throw new Error("expected fixture");
    }
    const pool0 = fixture.snapshot.custodyPools[0];
    const lot0 = fixture.snapshot.lots[0];
    if (pool0 === undefined || lot0 === undefined) {
      throw new Error("expected pool0 and lot0");
    }

    const store = new MonitorRxStore(INITIAL_MONITOR_STORE_STATE);
    store.dispatch({
      type: MonitorStoreActionTypes.ReplayFixtureLoaded,
      fixture,
    });
    const baseState = store.getSnapshot();
    const entry0 = pool0.entries[0];
    const batch0 = lot0.activeProcessBatches[0];
    if (entry0 === undefined || batch0 === undefined) {
      throw new Error("expected entry0 and batch0");
    }
    const sideEntryDecoded = decodeValue(
      { ...entry0, slotId: "SLOT-A1-SIDE", processBatchId: "PB-SIDE-40", itemCount: 40 },
      CustodyEntryRowSchema
    );
    const sideBatchDecoded = decodeValue(
      { ...batch0, processBatchId: "PB-SIDE-40", itemCount: 40, countsTowardConservation: false },
      ProcessBatchRowSchema
    );
    expect(sideEntryDecoded.ok).toBe(true);
    expect(sideBatchDecoded.ok).toBe(true);
    if (!sideEntryDecoded.ok || !sideBatchDecoded.ok) {
      return;
    }
    const breachedPool = {
      ...pool0,
      maxTotalItems: 200,
      occupiedItems: 73,
      reservedItems: 130,
      entries: [...pool0.entries, sideEntryDecoded.value],
    };
    const sideLot = {
      ...lot0,
      activeProcessBatches: [...lot0.activeProcessBatches, sideBatchDecoded.value],
    };
    const cmd = buildSpatialCustodyHighlightCommand(
      {
        ...baseState,
        lots: [sideLot, ...baseState.lots.slice(1)],
        custodyPools: [breachedPool, ...baseState.custodyPools.slice(1)],
      },
      sideLot,
      true
    );
    expect(cmd.poolOccupiedItems).toBe(73);
    expect(renderSpatialCustody(baseState.ui, cmd)).toEqual({
      kind: "Rejected",
      code: MonitorRejectCodes.UI_SPATIAL_CAP_EXCEEDED,
      nextState: baseState.ui,
    });

    const twoPow54 = 18014398509481984;
    expect(
      hasPhysicalPoolCapBreach({
        ...pool0,
        maxTotalItems: twoPow54,
        occupiedItems: 1,
        reservedItems: twoPow54,
      })
    ).toBe(true);
    expect(
      hasPhysicalPoolCapBreach({
        ...pool0,
        maxTotalItems: twoPow54,
        occupiedItems: twoPow54,
        reservedItems: 0,
      })
    ).toBe(false);

    store.dispose();
  });
});

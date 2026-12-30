import { expect, test } from "@playwright/test";
import demoFixture from "../src/protocol/demoReplayFixture.json" with { type: "json" };

const VIEWPORT_4K = { width: 3840, height: 2160 };
const VIEWPORT_1080P = { width: 1920, height: 1080 };
const SHOT_DIR = "test-results/screenshots";

test.describe("Monarch v0.4 4K & 1080p Real-Chromium Visual & Functional E2E (W2b2-T3/T4)", () => {
  test("renders full 4-column wallboard at native 4K (3840x2160) with zero console/page errors and exact conservation values", async ({
    page,
  }) => {
    const errors: string[] = [];
    page.on("pageerror", (err) => {
      errors.push(err.message);
    });
    page.on("console", (msg) => {
      if (msg.type() === "error") {
        errors.push(msg.text());
      }
    });

    await page.setViewportSize(VIEWPORT_4K);
    await page.goto("/?ctrl=1");

    // Verify adaptive scale is 1.6000 at native 4K (2400x1350 logical wallboard filling 3840x2160 100%)
    await expect(page.getByTestId("adaptive-viewport-root")).toHaveAttribute("data-scale", "1.6000");
    await expect(page.getByTestId("badge-replay")).toHaveText("◈ REPLAY @482");
    await expect(page.getByTestId("badge-live")).toHaveCount(0);
    await expect(page.getByTestId("conservation-delta")).toHaveText("d=0 / amt=0");
    await expect(page.getByTestId("badge-invariant")).toHaveText("INVARIANT: PASS");
    await expect(page.getByTestId("badge-spatial-i11")).toHaveText("SPATIAL I-11: PASS");
    await expect(page.getByTestId("spatial-staged-total")).toHaveText("STAGED 53");
    await expect(page.getByTestId("spatial-intransit-total")).toHaveText("IN-TRANSIT 30");
    await expect(page.getByTestId("wo-conwip-WO-1042")).toHaveText("422/450");
    await expect(page.getByTestId("areas-dev-header-count")).toHaveText("3 AREAS / 4 DEV");
    await expect(page.getByTestId("area-waitrate-AREA-01")).toHaveText("WAIT RATE 29%");
    await expect(page.getByTestId("device-active-ctx-DEV-01")).toHaveText("WO WO-1042 · LOT LOT-2201QTY 120");
    await expect(page.getByTestId("device-provenance-DEV-01")).toContainText("UTC");
    await expect(page.getByTestId("route-graph-inflight-total")).toHaveText("IN-FLIGHT 120");
    await expect(page.getByTestId("route-node-inflight-NODE-A3")).toHaveText("IN-FLIGHT 120");
    await expect(page.getByTestId("custody-zones-panel")).toBeVisible();
    await expect(page.getByTestId("custody-pool-card-POOL-AREA01-OUT")).toBeVisible();
    await expect(page.getByTestId("custody-pool-card-POOL-STAGING-01")).toBeVisible();
    await expect(page.getByTestId("transfer-row-XFER-901")).toBeVisible();
    await expect(page.getByTestId("l0-branch-summary")).toHaveText("BR 4 · LIVE 3 · TERM 1");
    await expect(page.getByTestId("i10-conservation-footer")).toHaveText(
      "I-10: LIVE (180) + TERM (320) = 500 / LOT TOTAL 500CONSERVATION OK"
    );
    await expect(page.getByTestId("timeline-lane-PHYSICAL")).toBeVisible();
    await expect(page.getByTestId("timeline-lane-JUDGMENT")).toBeVisible();
    await expect(page.getByTestId("timeline-lane-CONTROL")).toBeVisible();

    // Click custody dwell entry for LOT-2207 -> highlights LOT-2207 and switches Route Graph IN-FLIGHT to 60
    await page.getByTestId("custody-entry-SLOT-STG-01").click();
    await expect(page.getByTestId("lot-card-LOT-2207")).toHaveAttribute("data-highlighted", "true");
    await expect(page.getByTestId("route-graph-inflight-total")).toHaveText("IN-FLIGHT 60");
    await expect(page.getByTestId("route-node-inflight-NODE-A5")).toHaveText("IN-FLIGHT 60");
    await page.getByTestId("custody-entry-SLOT-A1-01").click();
    await expect(page.getByTestId("lot-card-LOT-2201")).toHaveAttribute("data-highlighted", "true");

    await page.screenshot({
      path: `${SHOT_DIR}/monarch_4k_replay_readonly.png`,
      fullPage: false,
    });

    // Offline Replay-only mode disables RETURN TO LIVE so stale Replay rows never masquerade as LIVE (P1-1)
    await expect(page.getByTestId("btn-toggle-source")).toBeDisabled();

    // Verify real Live mode + Control Armed via mocked Play /monitor/* endpoints
    const liveHealth = { ...demoFixture.health, dataSourceMode: "Live" };
    const liveSnapshot = { ...demoFixture.snapshot, dataSourceMode: "Live" };
    await page.route("**/monitor/**", async (route) => {
      const url = route.request().url();
      if (url.includes("/monitor/health")) {
        await route.fulfill({ status: 200, contentType: "application/json", body: JSON.stringify(liveHealth) });
      } else if (url.includes("/monitor/snapshot")) {
        await route.fulfill({ status: 200, contentType: "application/json", body: JSON.stringify(liveSnapshot) });
      } else if (url.includes("/monitor/violations")) {
        await route.fulfill({ status: 200, contentType: "application/json", body: JSON.stringify(demoFixture.violations) });
      } else if (url.includes("/monitor/custody")) {
        await route.fulfill({
          status: 200,
          contentType: "application/json",
          body: JSON.stringify({
            snapshotSeq: liveSnapshot.snapshotSeq,
            projectionPhase: liveSnapshot.projectionPhase,
            dataSourceMode: "Live",
            custodyPools: liveSnapshot.custodyPools,
            spatialSummary: liveSnapshot.spatialSummary,
            limit: 50,
            offset: 0,
          }),
        });
      } else if (url.includes("/monitor/transfers")) {
        await route.fulfill({
          status: 200,
          contentType: "application/json",
          body: JSON.stringify({
            snapshotSeq: liveSnapshot.snapshotSeq,
            projectionPhase: liveSnapshot.projectionPhase,
            dataSourceMode: "Live",
            transfers: liveSnapshot.deliveryTransfers,
            reBatches: liveSnapshot.custodyReBatches,
            limit: 50,
            offset: 0,
          }),
        });
      } else if (url.includes("/monitor/timeline")) {
        await route.fulfill({
          status: 200,
          contentType: "application/json",
          body: JSON.stringify(demoFixture.timelinesByCorrelation[0]),
        });
      } else if (url.includes("/branches")) {
        await route.fulfill({
          status: 200,
          contentType: "application/json",
          body: JSON.stringify(demoFixture.branchesByLot[0]),
        });
      } else if (url.includes("/monitor/stream")) {
        await route.fulfill({
          status: 200,
          contentType: "text/event-stream; charset=utf-8",
          body: 'event: heartbeat\ndata: {"lastServedSeq":482,"observedAtMillis":1700002200000}\n\n',
        });
      } else {
        await route.fulfill({ status: 404, body: "{}" });
      }
    });

    await page.goto("/?token=e2e-read-token&ctrlToken=e2e-ctrl-token");
    await expect(page.getByTestId("badge-live")).toHaveText("● LIVE");
    await expect(page.getByTestId("badge-replay")).toHaveCount(0);
    await expect(page.getByTestId("wo-conwip-WO-1042")).toHaveText("422/450");
    await page.getByTestId("btn-toggle-control").click();
    await expect(page.getByTestId("top-conservation-bar")).toHaveAttribute(
      "data-authz-mode",
      "Control"
    );
    await expect(page.getByTestId("btn-toggle-control")).toHaveText("CONTROL ARMED");

    await page.screenshot({
      path: `${SHOT_DIR}/monarch_4k_live_control_armed.png`,
      fullPage: false,
    });

    // Mandatory audit check: Release without operatorId rejected with exact code
    await page.getByTestId("btn-bp-release").click();
    await expect(page.getByTestId("reject-banner")).toHaveText(
      "REJECTED: UI_AUDIT_OPERATOR_REQUIRED"
    );

    // Wave 2b3 Equipment Control & Planned Maintenance E2E against mocked /control/areas/* endpoints
    const postedControlUrls: string[] = [];
    await page.route("**/control/areas/**", async (route) => {
      const url = route.request().url();
      postedControlUrls.push(url);
      if (url.endsWith("/drain")) {
        await route.fulfill({
          status: 200,
          contentType: "application/json",
          body: JSON.stringify({
            areaId: "AREA-03",
            action: "DrainArea",
            maintenanceMode: "Draining",
            safeForPatch: true,
            usedItems: 0,
            operatorId: "op-e2e",
            reason: "patch-e2e",
          }),
        });
      } else if (url.endsWith("/pause")) {
        await route.fulfill({
          status: 200,
          contentType: "application/json",
          body: JSON.stringify({
            areaId: "AREA-01",
            equipmentId: "DEV-01",
            action: "Pause",
            executionState: "Paused",
            tokenFingerprintSha256: "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
            operatorId: "op-e2e",
            reason: "patch-e2e",
          }),
        });
      } else {
        await route.fulfill({ status: 404, body: '{"error":"NOT_FOUND"}' });
      }
    });

    await expect(page.getByTestId("equipment-control-audit-bar")).toBeVisible();
    await page.getByTestId("equip-ctrl-operator").fill("op-e2e");
    await page.getByTestId("equip-ctrl-reason").fill("patch-e2e");
    await page.getByTestId("btn-area-drain-AREA-03").click();
    await expect(page.getByTestId("control-notice-banner")).toContainText(
      "DrainArea accepted for AREA-03 (Draining [SAFE_FOR_PATCH])"
    );
    await page.getByTestId("btn-eq-pause-DEV-01").click();
    await expect(page.getByTestId("control-notice-banner")).toContainText(
      "Pause accepted for DEV-01@AREA-01 → Paused (fp:0123456789ab)"
    );
    expect(postedControlUrls.some((u) => u.endsWith("/control/areas/AREA-03/drain"))).toBe(true);
    expect(postedControlUrls.some((u) => u.endsWith("/control/areas/AREA-01/equipment/DEV-01/pause"))).toBe(true);

    expect(errors).toEqual([]);
  });

  test("scales smoothly at 1080p (1920x1080) in FIT mode (0.8000) and keeps left edge reachable in 4K 1:1 mode", async ({
    page,
  }) => {
    await page.setViewportSize(VIEWPORT_1080P);
    await page.goto("/");

    await expect(page.getByTestId("adaptive-viewport-root")).toHaveAttribute("data-scale", "0.8000");
    await expect(page.getByTestId("adaptive-viewport-root")).toHaveAttribute(
      "data-scale-mode",
      "fit"
    );
    await page.screenshot({
      path: `${SHOT_DIR}/monarch_1080p_fit_scaled.png`,
      fullPage: false,
    });

    // Toggle to 4K 1:1 native mode and verify left edge of TopConservationBar is NOT clipped (x >= 0)
    await page.getByTestId("btn-scale-mode").click();
    await expect(page.getByTestId("adaptive-viewport-root")).toHaveAttribute(
      "data-scale-mode",
      "native4k"
    );
    await expect(page.getByTestId("adaptive-viewport-root")).toHaveAttribute("data-scale", "1.0000");
    const box = await page.getByTestId("badge-replay").boundingBox();
    expect(box !== null).toBe(true);
    if (box !== null) {
      expect(box.x >= 0).toBe(true);
    }
  });
});

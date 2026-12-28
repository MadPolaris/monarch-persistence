# Ring 5 Attribution & Retro — Slice `W2b3-03`

- **Slice ID**: `W2b3-03` — *Monitor UI Area Maintenance & Single-Equipment Lifecycle Control Panel + Playwright & Live Walkthrough*
- **Branch / Base SHA / Impl Commit**: `feat/equipment-manager` · base `e746375` (`W2b3-02` approved) → impl `1c858b0`
- **Date**: 2026-12-28
- **Status**: `awaiting_ring5_review` (`pending_human_gate: "ring5_retro"`)

---

## 1. Delivered Scope & Full 48/48 Locked TCK Closure

1. **Strict Protocol & Schema Alignment (`monitorConstants.ts`, `readSideSchemas.ts`, `readSideApiSchemas.ts`, `monitorFormatters.ts`, `demoReplayFixture.json`)**:
   - Added closed Zod enums `AreaMaintenanceModeSchema` (`Normal | Draining`), `LifecycleCommandKindSchema`, and `VerificationResolutionSchema` (`ConfirmedNotStarted | ConfirmedStoppedAwaitingUnload`).
   - Updated `.strict()` `EquipmentUnitRowSchema` with deduplicated `capabilities` and `EquipmentAreaViewSchema` with `maintenanceMode` + optional maintenance audit fields (`maintenanceOperatorId`, `maintenanceReason`, `maintenanceUpdatedAtMillis`), plus `safeForPatch` on `AreaDetailResponseSchema` and `deriveAreaMetrics` (`maintenanceMode === "Draining" && allocatedItems === 0 && busyUnits === 0`, 1:1 with `ReadSideViews.scala`).
   - Updated `computeAreaIsAbnormal` to highlight `Draining` areas in the `ONLY-ABNORMAL` filter and enriched `demoReplayFixture.json` with canonical `maintenanceMode` and per-unit `capabilities`.
2. **Pure State Machine & 5th Locked `MonitorUi` TCK Driver (`equipmentControlStateMachine.ts`, `monitorStateMachine.ts`, `earsContractCli.ts`, `MonitorUiContractTckDriversSpec.scala`)**:
   - Implemented all 18 locked rules of `wave_2b3/monitor_ui_equipment_control_action.ears` in pure immutable TypeScript (`CCN <= 10`, zero React/RxJS/DOM/mutation/throw), including exact priority order (`Replay -> ReadOnly -> ProjectionHalted -> NoOperator -> NoReason -> UI_EQUIPMENT_START_FORBIDDEN -> TargetMissing -> IdentityMismatch -> CapFirst(Pause/Resume/GracefulStop) / StateFirst(Abort) / ResolutionFirst(ResolveVerification)`).
   - Implemented resolution-aware `isUnitVerificationEligible` (`ConfirmedNotStarted` iff `Idle && Occupied`; `ConfirmedStoppedAwaitingUnload` iff `Occupied && (Idle || verificationRequired || heartbeatLost)`), matching `EquipmentHost.requireVerificationEligible` 1:1.
   - Wired `MonitorUiSubmitEquipmentControlActionDriverSpec` in `MonitorUiContractTckDriversSpec.scala` through the single-source Node CLI bridge (`earsContractCli.ts`), bringing **all 48/48 locked Contract TCKs across Waves 1.5–2b3 to 100% wired (`wired=48`, 0 deferred)**!
3. **Isolated Control-Plane HTTP Client & RxJS Store (`controlPlaneClient.ts`, `monitorStoreReducer.ts`, `monitorStore.ts`, `App.tsx`)**:
   - Wired all 7 Control-Plane equipment/area endpoints (`POST /control/areas/{id}/{drain|resume}` and `/control/areas/{id}/equipment/{eqId}/{pause|resume|graceful-stop|abort|resolve-verification}`) with strict Zod decoding (`AreaMaintenanceActionAckSchema`, `EquipmentLifecycleActionAckSchema` enforcing 64-char lowercase hex SHA-256 `/^[0-9a-f]{64}$/` on `tokenFingerprintSha256` — zero raw token exposure).
   - Enforced local fail-closed rejection without firing `fetch` for `EquipmentStart` (`UI_EQUIPMENT_START_FORBIDDEN`) and missing/invalid `resolution` (`HOST_INVALID_VERIFICATION_RESOLUTION`), plus orchestration-boundary `.trim()` on `operatorId` and `reason` in `App.tsx`.
4. **UI Panel (`EquipmentAreasPanel.tsx`) & Tests (`monitorStateMachine.test.ts`, `monitorStore.test.tsx`, `monitorWallboard.test.tsx`, `monitor-wallboard.spec.ts`)**:
   - Rendered `NORMAL` / `DRAINING` / `DRAINED · SAFE_FOR_PATCH` badges on area cards and, strictly when `CONTROL ARMED`, the audited `operatorId`/`reason` bar, per-area `DRAIN AREA` / `RESUME AREA` buttons (valid sibling DOM, zero nested `<button>`), capability/state-gated `PAUSE` / `RESUME` / `GRACEFUL STOP` / `ABORT`, and independently gated `VERIFY: NOT_STARTED` / `VERIFY: STOPPED_UNLOAD` buttons — with **ZERO manual Start button**.

---

## 2. Adversarial Code Review Attribution

| Round | Reviewer | Verdict | Findings & Resolution |
| :--- | :--- | :--- | :--- |
| **R1** | Fresh Read-Only Adversarial Reviewer (`57c83ade`) | `REJECT` (`4` findings) | **F1 (HIGH)**: `isUnitVerificationEligible` checked only `Idle && Occupied` for both resolutions, blocking `ConfirmedStoppedAwaitingUnload` on non-Idle faulted units (`verificationRequired=true` / `heartbeatLost=true`) → made `isUnitVerificationEligible` & `isUnitStateEligibleForAction` resolution-aware, independently gated `btn-eq-verif-not-started-*` vs `btn-eq-verif-stopped-*` in `EquipmentAreasPanel.tsx`, passed `req.resolution` in `App.tsx`, and added unit + wallboard tests for `Stopping`/`verificationRequired` and `Running`/`heartbeatLost`.<br>**F2 (MEDIUM)**: `EquipmentLifecycleActionAckSchema.tokenFingerprintSha256` used `z.string().min(1)` instead of strict 64-hex SHA-256 → tightened to `/^[0-9a-f]{64}$/` + negative test rejecting raw token leak with `UI_INVALID_SCHEMA_PAYLOAD`.<br>**F3 (MEDIUM)**: `App.tsx` did not `.trim()` `operatorId`/`reason` at orchestration boundary → added `.trim()` across `evaluateEquipmentControlCommand`, `handleSubmitEquipmentControl`, and `handleSubmitControl` + whitespace-only audit rejection tests.<br>**F4 (LOW)**: `prepareEquipmentControlRequest` sent `{ resolution: "" }` when missing + inline literal `12` + stale `4 TCK / 44 rules` comments → fail-closed locally with `HOST_INVALID_VERIFICATION_RESOLUTION` without calling `fetch`, extracted `MonitorThresholds.FingerprintPreviewLength = 12`, updated comments to `5 TCK / 62 rules`. |
| **R2** | Fresh Read-Only Adversarial Re-Reviewer (`748495fa`) | **`APPROVE` (`0` findings)** | Verified all 4 fixes, 18-rule EARS & backend DTO/route parity, zero manual Start, zero locked TCK edits, max prod file `571 <= 600` LOC, max test file `949 <= 1500` LOC, `tsc`/`eslint`/`ts-hygiene-gate` (`0` violations)/`44/44` R-30 probes/`P0 65/65` all PASS. |

---

## 3. Verbatim Gate Transcript Summary

1. **Frontend Verification (`monitor-ui`)**:
   - `npm run typecheck && npm run lint && npm test && npm run build`: **Exit 0** (`tsc --noEmit` PASS; `eslint --max-warnings 0` PASS; `ts-hygiene-gate` `0 violations across 26 production file(s) & 6 test file(s)`; `verify-ts-lint-probes` **`44/44 PASS`**; `vitest run` **`29/29 PASS`** across 4 test files; `vite build` `362.95 kB`).
   - `npx playwright test` (real Chromium 4K + 1080p E2E including `/control/areas/*` drain & pause): **`2/2 PASS` (6.1s)**.
2. **Locked `MonitorUi` TCK Suite (5/5 TCKs via Node CLI Bridge)**:
   - `sbt -batch scalafmtAll "testOnly net.imadz.monarch.persistence.readside.MonitorUiContractTckDriversSpec"`: **`66/66 PASS`** (`1.225s`, including `MonitorUiSubmitEquipmentControlActionDriverSpec` `19/19 PASS`).
3. **Official `--tier2` Gate (NO `--tck-scope` — Full 48/48 Closure)**:
   ```bash
   cd /Users/zhongdj/Workspaces/mad-polaris/monarch-persistence && \
     ./scripts/monarch-persistence-gate.sh --tier2 --changed-since e746375 --allow-empty
   ```
   - **Exit code**: `0` (`GATE PASSED (--tier2)`, elapsed `13m10s`)
   - **Tier 0 Runtime Red-Lines & Purity**: `13/13 PASS` (`0` hits)
   - **Event Journal Protobuf (`R-22`)**: `PASS` (`26` Protobuf bindings, `0` non-Protobuf, `97` canonical write events, `0` mirrors)
   - **Scala Hygiene + Self-Test Probes + TS R-30 Probes + `guardrail-ssot` (`R-01..R-32`)**: ALL `PASS` (`44/44` TS probes, `0` Scala regressions)
   - **Z3 / EARS / Statechart / Coverage Matrix**: ALL `PASS` (`wave_2b1` / `wave_2b2` / `wave_2b3` strict atomic reject-branches PASS)
   - **Slice Traceability (FULL — ZERO DEFERRED)**: **`PASS`** (`29/29` baseline REQs, `74` EARS slices, `74/74` fresh `.feature` locks, **`840/840` rules anchored**, **`48/48` locked Contract TCKs wired (`wired=48`, `0` deferred)**)
   - **P0 Contract & Wave 2b2 Binding**: `PASS` (`65/65` versioned events aligned)
   - **CRAP & Scoverage Gate**: `PASS` (`656` methods across `35` readside v0.4 files: **Wave Stmt Cov `96.03%` >= 90%**, **Wave Branch Cov `92.36%` >= 85%**, **Max CCN `10` <= 10**, **Max CRAP `10.50` <= 15**)
   - **Uninstrumented ReadSide Tests + MonitorUi TCKs + Real PG16 + MiMa**: **`372/372 PASS`** (`0` failed, `0` canceled)
   - **Mutation Gate (`--changed-since e746375 --allow-empty`)**: `0 target files (--allow-empty enabled; PASS)`

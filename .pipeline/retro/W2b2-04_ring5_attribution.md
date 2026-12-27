# Ring 5 Attribution & Sign-Off Pack — `W2b2-04`

- **Slice**: `W2b2-04` (`ui` / `monitor-frontend`) — 4K Monitoring & Control Unified Frontend (Segments A+B) + L0/L1 Split-Merge Timeline & UI Probes (`W2b2-T3` + UI `W2b2-T4`)
- **Base SHA**: `41e110e`
- **Deliverable Commit**: `203c543` (`knowledge_base/monarch` binding & Equipment EARS audit: `c03877e`)
- **Adversarial Review Rounds**: `7` total across 2 gated milestones:
  - **Golden Exemplar (`monitor-ui-rxjs-golden`)**: 3 fresh independent rounds (`14 -> 6 -> 1 -> 0` -> **`VERDICT: APPROVE / FINDINGS_COUNT: 0`**)
  - **Full 4-Module UI + Live Control/Hydration**: 4 fresh independent rounds (`10 -> 4 -> 4 -> 0` -> **`VERDICT: APPROVE / FINDINGS_COUNT: 0`**)
- **Scala Production Code Modified**: `0` files (`src/main/scala/` untouched; `0` business words across all Scala & TypeScript production sources)

## 1. Deliverables (All TS prod `<= 600` LOC, TS test `<= 1,500` LOC, `CCN <= 10`, `0` weak assertions)

| Component / Layer | Files | LOC | Coverage |
| :--- | :-: | :-: | :--- |
| **R-30 TS Lint & Hygiene Gate + Self-Test Probes** | `monitor-ui/eslint.config.js`, `monitor-ui/scripts/ts-hygiene-gate.mjs` (504), `monitor-ui/scripts/verify-ts-lint-probes.mjs` (507), `AGENTS.md`, `scripts/monarch-persistence-gate.sh`, `scripts/gate-step-recorder.mjs` | 1,011+ | 4-layer fail-closed TS gate (`tsc --noEmit` + `eslint --max-warnings 0` + `ts-hygiene-gate.mjs` + `44/44` red/green negative probes); wired directly into official `monarch-persistence-gate.sh` Tier 0 |
| **Protocol & Zod Runtime Schemas** | `readSideSchemas.ts` (445), `readSideApiSchemas.ts` (309), `monitorConstants.ts` (154), `monitorFormatters.ts` (110), `demoReplayFixture.ts` (15) + JSON | 1,033 | Strict `.strict()` Zod 3.24 decoders for all `/monitor/*` REST & SSE frames (`snapshot-required`, `heartbeat`, `patch`, `slow-client-fallback`), `/control/*` payloads, zero `any`/`as`/`!` |
| **Pure EARS State Machine & Locked Scala TCK Bridge** | `monitorStateMachine.ts` (466), `earsContractCli.ts` (200), `MonitorUiContractTckDriversSpec.scala` (510) | 1,176 | 44-rule pure reducer covering all 4 `wave_2b2/monitor_ui_*.ears` specs; bridged via Node CLI into all 4 locked Scala `MonitorUi*EarsContractSpec` suites |
| **RxJS 7 Streams, Aux Hydration & Control HTTP Client** | `monitorStore.ts` (269), `monitorStoreReducer.ts` (516), `monitorStoreHelpers.ts` (195), `monitorTransport.ts` (426), `monitorAuxHydration.ts` (221), `controlPlaneClient.ts` (252) | 1,879 | `BehaviorSubject` + `useSyncExternalStore` bridge, SSE + 3s auxiliary polling (`health`, `violations`, `branches`, `timeline?aggregateId=...` across ControlPlane/WO/Lot/Area/EquipmentHost), real `/control/*` HTTP write client with Bearer auth & `AbortSignal`, single-slot `Rebuilding` honest reset + mutually fail-closed stream teardown |
| **4K/1080p Unified Wallboard UI (Segments A+B)** | `App.tsx` (313), `main.tsx` (51), `AdaptiveViewport.tsx` (79), `TopConservationBar.tsx` (348), `WorkOrderColumn.tsx` (447), `RouteAndInspectorColumn.tsx` (394), `HoldAndSplitMergeColumn.tsx` (211), `EquipmentAreasPanel.tsx` (257), `ControlPlaneAndViolationsPanel.tsx` (302), `SplitMergeDrawer.tsx` (438), `TimelineDrawer.tsx` (137) | 2,977 | 6 Mandatory Fixes (live `I-1 d`, `LIVE\|REPLAY` mutual exclusion, single-source `DEV`, `BATCH QTY > 0`, `CONWIP` w/ `pendingBreakpoint`, same-source `HistorySummary` timestamps), 5 Missing Items (search/filter/pagination, honest `Rebuilding`/`Halted` UI, `InvariantViolationView`, FDC placeholder, ReadOnly↔Control arming with audit & separate Bearer token), L0 sparkline + L1 `EVENT-ORDER`/`WALL-TIME` Split-Merge SVG drawer, 3-lane (`PHYSICAL`/`JUDGMENT`/`CONTROL`) Event Timeline drawer |
| **Tests, Playwright E2E & Live Play/Akka Demo Runner** | `monitorStateMachine.test.ts` (278), `monitorStore.test.tsx` (800), `monitorTransport.test.ts` (745), `monitorWallboard.test.tsx` (194), `e2e/monitor-wallboard.spec.ts` (138), `Wave2b2LiveDemoMain.scala` (820) | 2,975 | Vitest `26/26` unit/stream/UI tests, Playwright real-Chromium 4K/1080p E2E (`2/2`), and live Play `ReadSideServer` (`:8082`) + `ControlPlaneHttpServer` (`:8081`) + Akka Persistence/Projection JDBC walkthrough runner |

## 2. Verification Evidence (Verbatim Outputs)

- **Official `--tier2 --changed-since 41e110e --allow-empty`**: **`GATE PASSED (--tier2)`** (`exit 0`, `12m53s`):
  - Tier 0 Runtime Red-Lines: `13/13 PASS` (`0` hits on forbidden business words, weak assertions, conservation clamps, untyped JSON DOM, etc.)
  - Tier 0 Event Journal Protobuf (`R-22`): `26` Protobuf bindings verified across `10` conf files, `0` non-Protobuf, `95` canonical write-side events, `0` mirror duplicates
  - Tier 0 Scala Hygiene + Self-Test Probes: `102` main files + `62` handwritten specs (`0` regressions); **`36/36`** Scala probes PASS
  - Tier 0 TypeScript Lint & Hygiene (`R-30`): **`44/44`** TS negative/positive probes PASS; `tsc --noEmit` (`0` errors); `eslint --max-warnings 0` (`0` errors, `0` warnings); `ts-hygiene-gate.mjs` (`0` violations across `25` prod + `6` test files)
  - Tier 0 Guardrail SSOT (`G4`): `AGENTS.md & catalog aligned at R-01..R-30; 0 stale prompt ranges`
  - Tier 0 Scala Static Checks (`WartRemover + Scapegoat + Scalafix + Scalafmt`): PASS
  - Tier 0 Formal Verification: `Z3` algebraic invariants PASS; `67` EARS slices (`760/760` rules) PASS; `verify-statechart` (`aggregates=8, flatRaw=13352 -> localStates=103 (-99.2%)`) PASS; `slice-traceability` (`40/40` locked Contract TCKs) PASS; `p0-contract` (`63/63`) PASS; `wave2b2-binding` (`6/6` decisions, `6/6` exemplars, `0` business words) PASS
  - Monitor UI Unit Tests & Production Build: Vitest **`4/4` files, `26/26` tests PASS**; Vite production build PASS (`2.54s`)
  - Instrumented Coverage & CRAP (`readside.*Spec`, incl. `MonitorUiContractTckDriversSpec` + `PostgresJdbcProjectionSpec`): **`330 / 330 PASS`** (`26` suites, `0` aborted), **`Wave Stmt Cov: 95.96% (9427/9824)`**, **`Wave Branch Cov: 92.28% (1578/1710)`**, **`Max CCN: 10 (<= 10)`**, **`Max CRAP: 10.50 (<= 15)`** (`651/651` methods PASS)
  - Clean Uninstrumented Build, Test & MiMa: **`330 / 330 PASS`** (`26` suites, `0` aborted), real PostgreSQL 16 Testcontainers `PostgresJdbcProjectionSpec` PASS, MiMa PASS (`0` binary issues)
  - Mutation Gate (`--allow-empty`): `0` Scala prod files modified (`PASS`)
- **Playwright Real Chromium E2E** (`npm --prefix monitor-ui run test:e2e`): **`2/2 PASS (5.7s)`** (`0` console/page errors across 4K `3840x2160` Replay/Live Control Armed + 1080p `1920x1080` adaptive fit scaling).

## 3. Ring 5 Root-Cause Attribution & Harness Improvements

1. **Frontend Type-Safety & Architecture Fence (`R-30`, 4-Layer TS Gate + 44 Probes)**:
   - *Root Cause*: Prior to `W2b2-04`, all 29 guardrails (`R-01..R-29`) protected Scala only; React+RxJS+TS UI code had zero static protection against `any`/`as`/`!`, raw `fetch`/`EventSource`/`.subscribe()` leaks inside React components, conservation clamps, magic numbers, or business-word leakage.
   - *Permanent Fix*: Ported the full Scala plain-FP hygiene discipline into `R-30` (`eslint.config.js` + `ts-hygiene-gate.mjs` + `44/44` `verify-ts-lint-probes.mjs` + Tier 0 wiring in `scripts/monarch-persistence-gate.sh` + `AGENTS.md` + `monarch_guardrails_catalog.md`), verified green on every `--tier1`/`--tier2` run.
2. **RxJS 7 `tap` Synchronous Re-Entrancy Frame Loss (Caught in Adversarial Review R3)**:
   - *Root Cause*: Signaling a sibling cancellation `Subject` (`auxFailed$.next()`) inside RxJS 7 `tap` synchronously triggered `sse$` teardown -> `sseEnded$.next()` -> upstream `takeUntil(sseEnded$)` BEFORE `tap` forwarded the terminal `disconnected` / `AuxViewsLoaded(Rebuilding)` event downstream, silently dropping the terminal frame.
   - *Permanent Fix*: Replaced `tap`-based cross-cancellation with inclusive `takeWhile((evt) => !isTerminalAuxEvent(evt), true)` followed by downstream `finalize(...)`, locked with dedicated regression tests in `monitorTransport.test.ts` (initial `Rebuilding`, aux HTTP 500 fail-closed abort, runtime `AuxViewsLoaded(Rebuilding)` abort without `UI_PATCH_MODE_MISMATCH`).
3. **Live Browser + Real Backend Walkthrough Catches (`Wave2b2LiveDemoMain` + Barry's Chromium Session)**:
   - *Root Cause*: Unit mocks alone hid real protocol friction: `/monitor/timeline` enforces `TIMELINE_FILTER_REQUIRED_400` (requiring per-`aggregateId` hydration including `EquipmentHost` IDs), `SWITCH TO REPLAY` left live SSE open causing `UI_PATCH_MODE_MISMATCH`, un-split lots triggered false red `I-10 BREACH` in `SplitMergeDrawer`, and `WO` CONWIP display (`0 / 200`) looked like total items without a `WIP` prefix.
   - *Permanent Fix*: Added `monitorAuxHydration.ts`, real `/control/*` HTTP wiring (`controlPlaneClient.ts`), `isLiveMode`-gated `useMonitorSession`, neutral `NO SPLIT RECORDED` state, `BP RELEASED · WAITING ORTHOGONAL HOLD` status distinction, and `WIP` CONWIP label.
4. **Deferred Scope Properly Audited (Route A — Next Standalone Slice)**:
   - Recorded 4-layer EARS & code audit in [equipment_lifecycle_control_ears_audit_2026_12_27.md](file:///Users/zhongdj/Workspaces/mad-polaris/knowledge_base/monarch/equipment_lifecycle_control_ears_audit_2026_12_27.md) (`c03877e`): single-equipment `Start`/`Pause`/`Resume`/`GracefulStop` EARS + `/control/equipment/*` routes and Area-level planned maintenance (`DrainArea`/`ResumeArea`) are logged for a dedicated follow-up slice starting from Ring 0 EARS without polluting `W2b2-04`.

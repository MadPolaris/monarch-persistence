# Ring 5 Attribution & Sign-Off Pack — `W2b2-03`

- **Slice**: `W2b2-03` (`e2e` / `scala-persistence`) — Dual-Scenario Real Akka Persistence E2E (Bank 6-Area + Fab Etch) & Backend Positive/Negative Acceptance Probes (`W2b2-T1` + Backend `W2b2-T4`)
- **Base SHA**: `b316e80`
- **Adversarial Review Rounds**: 2 (`REJECT (8 findings: 3 P0, 3 P1, 2 P2)` -> `REJECT (1 follow-up P1)` -> **`VERDICT: APPROVE / FINDINGS_COUNT: 0`**)
- **Production Code Modified**: `0` files (`src/main/scala/` untouched; 0 business words across all 5 v0.4 production dirs)

## 1. Deliverables (`4` test files, all `<= 1,500` LOC per `R-27`, `0` weak assertions)

| File | LOC | Coverage |
| :--- | :-: | :--- |
| `src/test/scala/net/imadz/monarch/persistence/e2e/Wave2b2E2eHarness.scala` | 757 | Shared H2 PostgreSQL-mode JDBC harness, bounded Play HTTP/SSE frame reader, P0 63-event + Protobuf serializer + all 5 P0 §3 host provenance anchor + `AreaGroupingLoaded` + untagged-row + `TimelineLane` auditor, isomorphic `MonarchReplayFixture` exporter, temp-dir cleanup |
| `src/test/scala/net/imadz/monarch/persistence/e2e/Wave2b2BankSixAreaE2eSpec.scala` | 1,301 | Bank 6-Area Salary Deposit real Akka Persistence E2E strictly via `PipelineFlowFacade.assembleWorkOrder` (`step-1-reserve` .. `step-6-notify`, pass-through `step-2-sftp-upload`, irreversible `step-5-fund-release`, all 6 areas executed `closedProvenanceCycles == 6`, Multi-Hold + single-step breakpoint 0-area-occupancy release & manual disposition within persisted `ControlPlane` policy, conserved Split/JoinWait/Join + live `countsTowardConservation=false` Fork side-branch CONWIP exclusion, `needsPostConditioning=false` direct release decoupled from `FeedbackAck`, zero Fab words, isomorphic REPLAY fixture round-trip) |
| `src/test/scala/net/imadz/monarch/persistence/e2e/Wave2b2FabEtchE2eSpec.scala` | 1,366 | Fab Etch real Akka Persistence E2E strictly via `ConstrainedFlowFacade.assembleWorkOrder` (`area-fab-etch` + `area-fab-metrology`, Gate-1 pre-admission reject, Gate-2 3-way through real `EquipmentHost` + live Play `/monitor/areas` verification of `DangerousKeepAlive` `alertUnits == 1` & `!heartbeatLost` before unfreezing, shift-handover `AreaScope` rotation + stale `TOKEN_STALE_GENERATION` rejection, cross-WO `GroupingLoad`, `Abort -> Unload -> PostConditioningCompleted` honestly settled as `Uncertain -> Rework` + real `metro-01` execution via `ReleaseBreakpointHoldCommand` + Lot 2 manual `ApplyBreakpointDispositionCommand` under per-WO `ControlPlane` policies, `closedProvenanceCycles == 3`, isomorphic REPLAY fixture round-trip) |
| `src/test/scala/net/imadz/monarch/persistence/e2e/Wave2b2ReadSideProbesSpec.scala` | 974 | Backend T4 Positive & Negative Probes: Pos-1 full single-slot replay (`ProjectionManagement.clearStoppedOffset`) == incremental across all 7 non-empty read tables; Pos-2 kill-process (`ActorTestKit` shutdown & restart) resume without duplication; Pos-3 60s disconnected Play HTTP SSE catch-up via `lastSeenSeq` & `Last-Event-ID`; Neg-1&2 live `MonarchReadSideBootstrap` I-1 conservation auto-halt freezing `akka_projection_offset_store == 1` & auto-syncing `/monitor/health` to `Halted` + `UNKNOWN_EVENT_TYPE` & dual `SEQUENCE_GAP` (`sequenceNr` & `globalSeq`) surfaced via `MonarchReadSideBootstrap`; Neg-3 `BREAKPOINT_HOLD_NOT_FOUND` leaving business Hold intact; Neg-4 zero-item PB rejected at `LotEntity` (`EMPTY_PROCESS_BATCH`) & halted at `ReadSideFold + InvariantValidator` (`I-4`); Neg-5 slow SSE subscriber on live `MonarchReadSideBootstrap` Play HTTP server receives `SLOW_CLIENT_FALLBACK` without blocking projection or fast HTTP SSE client; Neg-6 fail-closed `MES` + 12 business-word scan across 57 v0.4 prod files (`0` hits) + Play 405/403 isolation |
| `scripts/monarch-persistence-gate.sh` | +4/-1 | Fixed `--tier2` test-only v0.4 package scoping (`e2e/` has no `src/main/scala/.../e2e` dir): falls back to full v0.4 test suites so whole-v0.4 Scoverage/CRAP (`>= 90% / >= 85%`) remains strictly enforced without false failure |

## 2. Verification Evidence (Verbatim Outputs)

- **Tier-0 Redlines & Hygiene**: `0` weak assertions, `0` forbidden business words, `26` Protobuf bindings (`0` non-Protobuf), `36/36` Scala Check Negative Probes PASS, `AGENTS.md` & catalog aligned at `R-01..R-29`, `WartRemover / Scapegoat / Scalafix / Scalafmt` PASS, `Z3` + `67` EARS slices (`760/760` rules) + `63/63` P0 contract + Wave 2b2 binding PASS.
- **Official `--tier2 --changed-since b316e80 --tck-scope WorkOrder,Lot,ControlPlane,ReadSide --allow-empty`**: **`GATE PASSED (--tier2)`** (`exit 0`, 13m38s):
  - Instrumented v0.4 Full Suites: **`776 / 776 PASS`** (`60` suites, `0` failed)
  - Whole v0.4 Scoverage & CRAP: **`Wave Stmt Cov: 97.59% (20068/20564)`**, **`Wave Branch Cov: 94.97% (3153/3320)`**, **`Max CCN: 10 (<= 10)`**, **`Max CRAP: 10.50 (<= 15)`** (`1,255 / 1,255` methods PASS)
  - Clean Uninstrumented Full v0.4 Suites + Real PG 16 Testcontainers + MiMa: **`776 / 776 PASS`** (`PostgresJdbcProjectionSpec` 5/5 PASS, `0` binary issues, `0` orphan Docker containers)
  - Mutation Gate (`--allow-empty`): `0` production files modified (`PASS`)

## 3. Ring 5 Root-Cause Attribution & Harness Improvement

1. **Gate-Script Blind Spot on Test-Only Packages (`scripts/monarch-persistence-gate.sh`)**:
   - *Root Cause*: When `--changed-since` touched only `src/test/scala/.../e2e/`, `discover_changed_v4_packages` narrowed `sbt` to `e2e.*Spec` while `target_dirs` was empty (no `src/main/scala/.../e2e`), leaving `scala-crap-gate.mjs` to grade all 5 production v0.4 directories against coverage from `e2e.*Spec` alone.
   - *Permanent Fix*: Updated `scripts/monarch-persistence-gate.sh` to run full v0.4 test suites whenever `changed_pkgs` has 0 matching `src/main/scala` directories, guaranteeing whole-v0.4 coverage integrity on every test-only / E2E slice.
2. **Adversarial Review Value (First-Pass E2E Shortcuts Caught Before Merge)**:
   - Fresh adversarial review caught 3 real E2E rigor gaps (unexecuted `step-5-fund-release` & `area-fab-metrology`, circular `initialHealth = Halted` instead of live `MonarchReadSideBootstrap` I-1 auto-halt, and `woId != woId2` breakpoint scope mismatch) and 5 audit/hygiene enhancements (`auditPersistedJournal` payload-field checks, bounded SSE reader timeout, fail-closed `scannedFiles >= 40` + `MES` word scan). All resolved and confirmed `VERDICT: APPROVE / FINDINGS_COUNT: 0`.

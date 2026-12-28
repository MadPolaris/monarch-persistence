# Ring 5 Attribution & Retro — Slice `W2b3-01`

- **Slice ID**: `W2b3-01` — *Write-Side Area Planned Maintenance (`DrainArea`/`ResumeArea` + Protobuf) & ControlPlane Equipment Gateway (`/control/areas/*` + 7 Locked Equipment TCK Drivers)*
- **Branch / Base SHA / Impl Commit**: `feat/equipment-manager` · base `52f6ca0` (`W2b3-00` approved) → impl `c680d00`
- **Date**: 2026-12-27
- **Status**: `awaiting_ring5_review` (`pending_human_gate: "ring5_retro"`)

---

## 1. Delivered Scope & Architectural Invariants Verified

1. **Write-Side Durable Orthogonal Maintenance Mode (`EquipmentManager` + Protobuf)**:
   - `src/main/protobuf/equipment_manager.proto`: additive `AreaMaintenanceDrainStartedPO` (tag 9), `AreaMaintenanceResumedPO` (tag 10), and state fields `maintenance_mode` (tag 16, proto3 default `0 = Normal`), `maintenance_operator_id` (17), `maintenance_reason` (18), `maintenance_updated_at_millis` (19). Unknown `maintenance_mode` fails closed.
   - `EquipmentManagerProtocol.scala` / `EquipmentManagerState.scala` / `EquipmentManager.scala` / `EquipmentManagerSerializer.scala`:
     - **Q1 Orthogonality**: `maintenanceMode: Normal | Draining` is strictly orthogonal to rotation `admissionMode: Open | ExcludedAwaitingSync` (`SyncAreaGeneration` never un-drains `Draining`, and `ResumeArea` never clears `ExcludedAwaitingSync`).
     - **Q2 Natural Drain**: `RegisterBatch` rejects with `AREA_MAINTENANCE_DRAINING` (ordered strictly after `AREA_EXCLUDED_AWAITING_SYNC`), while `PullBatch`/`UnregisterBatch`/`ReleaseCapacity` continue draining existing batches until `usedItems == 0L` (`safeForPatch == true`).
     - Zero circular dependency (`equipment` imports only `net.imadz.monarch.domain._`, zero `controlplane` coupling, zero `F-13` breakpoint leakage).
   - `EquipmentHostProtocol.scala` / `EquipmentHostState.scala`: exposed `activeWorkOrderId` and `activeLotId` on `EquipmentHostView` so the gateway can resolve live-task scope for `Resume`.
2. **ControlPlane Equipment Gateway & HTTP Sub-Router (`controlplane/`)**:
   - `EquipmentControlGateway.scala` (`369` LOC), `ControlPlaneEquipmentRoutes.scala` (`249` LOC), `ControlPlaneHttpServer.scala` (`140` LOC, extracted to keep `ControlPlaneHttpRoutes.scala` at `476` LOC `<= 600` per `R-21`), plus `ControlPlaneHttpJsonCodecs.scala`.
   - **Q3 Token & Security Boundary**:
     - `POST /control/areas/{areaId}/{drain|resume}` and `POST /control/areas/{areaId}/equipment/{equipmentId}/{pause|resume|graceful-stop|abort|resolve-verification}` enforce RBAC, audit, configured `opsTokenTtl` (`1ms <= ttl <= AreaOpsTokenScope.HardMaxTtl`), strict path segment validation, and target pre-validation **before** calling `IssueTokenCommand` (zero phantom `TokenIssuedAudit` or `tokenExpiryBounds` pollution).
     - `POST /control/areas/{areaId}/equipment/{equipmentId}/start` checks RBAC first (`403 CONTROL_PERMISSION_DENIED` for `MonitorReadOnly`) and always forbids manual start (`403 UI_EQUIPMENT_START_FORBIDDEN` for operators).
     - `Pause`/`GracefulStop`/`Abort`/`ResolveVerification` mint internal short-TTL `AreaOpsTokenScope`; `Resume` (`isAdvance == true`) resolves live `(activeWorkOrderId, activeLotId)` and mints task-scoped `LotTokenScope(woId, lotId, Some(areaId))`. Both pass Stage-1 `EquipmentManager.PreCheckAndForwardCommand` then Stage-2 `EquipmentHost`.
     - Zero raw `FencingToken`, signatures, or private keys ever appear on the HTTP wire (`EquipmentLifecycleActionAck` returns `tokenFingerprintSha256` only).
3. **Read-Side Exhaustive-Match Parity & P0 Contract Cleanup**:
   - Wired `area.AreaMaintenanceDrainStarted.v1` and `area.AreaMaintenanceResumed.v1` in `ProjectionEnvelope.scala` (`65/65` `P0EventRegistry`), `JournalEventPayload.scala` (`TimelineLane.Control`), `JournalEnvelopeAdapter.scala`, `AreaReadSideValidator.scala`, `AreaReadSideFolder.scala`, `ReadSideProjectionSpec.scala`, and removed `OPTIONAL_2B3_EM_EVENTS` from `scripts/verify-p0-contract.mjs` (full `EquipmentAreaView` DTO/SQL/REST/SSE exposure stays scoped to `W2b3-02`).
4. **7 Locked Wave 2b3 Equipment Contract TCK Drivers + End-to-End Route Tests**:
   - `EquipmentWave2b3ContractTckDriversSpec.scala`: drives all 7 locked Equipment TCKs (`EquipmentHost{Start,Pause,Resume,GracefulStop}` + `EquipmentManager{DrainArea,ResumeArea,RegisterBatch}`) against real event-sourced Akka Persistence actors, deriving `Outcome.SucceededEmpty` vs `Outcome.Emitted(...)` directly from `PersistenceTestKit.persistedInStorage(...)`.
   - `ControlPlaneEquipmentRoutesSpec.scala` & `EquipmentManagerSerializerSpec.scala`: verify RBAC, audit, natural drain to `safeForPatch`, real stop/respawn crash persistence, bidirectional rotation orthogonality, `/start` 403, missing/out-of-bounds `opsTokenTtl`, zero phantom audits on 404/`Unavailable`, full `Pause -> Resume -> GracefulStop -> Abort -> ResolveVerification` lifecycle, and Protobuf unknown-enum fail-closed rejection.

---

## 2. Adversarial Code Review & Root-Cause Attribution

| Round | Reviewer | Verdict | Findings & Resolution |
| :--- | :--- | :--- | :--- |
| **R1** | Fresh Read-Only Adversarial Reviewer (`71e0bc6f`) | `REJECT` (`6` findings) | **F1 (P0)**: `EquipmentManager.handleFencingAndHostCommand` & `EquipmentManagerSerializer.eventFromProto` hit `CCN=11 > 10` → split into `handleInternalCommand` & `decodeControlEvent` (`max CCN <= 10`).<br>**F2 (P1)**: `ControlPlaneEquipmentRoutes` minted `AreaOpsTokenScope` before verifying target existence (phantom `TokenIssuedAudit` + `tokenExpiryBounds` pollution) & `resolveActiveTaskScope` checked host before manager → added `verifyTargetExists` pre-check before `IssueTokenCommand` and manager-first lookup in `resolveActiveTaskScope`.<br>**F3 (P1)**: Maintenance TCK drivers inferred `SucceededEmpty` from pre-state instead of persisted journal events → wired `PersistenceTestKit.persistedInStorage(...)` event delta verification across all 7 TCK drivers.<br>**F4 (P1)**: `opsTokenTtl` lacked `AreaOpsTokenScope.HardMaxTtl` upper bound and accepted `< 1ms` (truncating to `0ms`) → enforced `d.toMillis > 0L && d <= AreaOpsTokenScope.HardMaxTtl` in both `ControlPlaneHttpConfig.create` and `ControlPlaneEquipmentRoutes.requireConfiguredOpsTtl`.<br>**F5 (P2)**: Loose path segment parsing and `/start` returning `UI_EQUIPMENT_START_FORBIDDEN` before RBAC → enforced `isValidSegment` (`nonEmpty && !contains('/')`) and `requireOperateRole` prior to `/start` rejection.<br>**F6 (P2)**: Missing real crash-restart & `SyncAreaGeneration`-while-`Draining` assertions in `ControlPlaneEquipmentRoutesSpec` → added both tests plus phantom-audit/TTL/RBAC/path tests. |
| **R2** | Fresh Read-Only Adversarial Re-Reviewer (`c6272bca`) | **`APPROVE` (`0` findings)** | Verified all 6 fixes (`F1..F6`), confirmed `0` methods > CCN 10 across all 16 changed/new main files, `0` modifications to locked `*EarsContractSpec.scala`, `0` secret leaks, `0` hygiene/P0/Protobuf regressions. |

### Ring 5 Root-Cause Observations (For Process & Next-Slice Hardening)

1. **`scalafmtAll` vs Locked Generated `*EarsContractSpec.scala`**:
   - Running `sbt scalafmtAll` silently reformatted newly emitted Wave 2b3 `*EarsContractSpec.scala` files until they were added to `.scalafmt.conf` `project.excludePaths` (matching the Wave 2b2 pattern). Restored all 8 locked TCK files cleanly to `HEAD` (`52f6ca0`) and excluded them in `.scalafmt.conf`.
   - **Follow-up candidate**: Using a single wildcard `"glob:**/*EarsContractSpec.scala"` in `.scalafmt.conf` would prevent this recurring friction on future waves without ever touching generated contract locks.
2. **Pre-Issuance Target Validation Pattern (`F2`)**:
   - Any control-plane HTTP gateway that mints audited tokens (`IssueTokenCommand`) MUST validate target existence and gateway availability **before** minting so 404/unavailable calls never pollute `TokenIssuedAudit` or `tokenExpiryBounds`.
3. **Mutation Gate Surviving-Mutant Signal**:
   - Overall mutation kill rate passed (`345 / 400 = 86.25% >= 85%`, `0` compile errors; `EquipmentManager.scala` `71/71 = 100%`, `EquipmentHostState.scala` `31/31 = 100%`, `ControlPlaneHttpRoutes.scala` `27/27 = 100%`, `EquipmentManagerState.scala` `30/31 = 96.77%`).
   - Four `usesLotScope: Boolean = false` mutants in `EquipmentControlGateway.scala` survived because `ControlPlaneEquipmentRoutesSpec` checked audit reasons (`inspect-unit`/`resume-unit`/`stop-for-patch`) without asserting exact `audit.scope` ADT variants (`AreaOpsTokenScope` vs `LotTokenScope`). Worth tightening in future control-plane tests to kill scope-swap mutants directly.

---

## 3. Verbatim `--tier2` Gate Transcript Summary

Command executed:
```bash
cd /Users/zhongdj/Workspaces/mad-polaris/monarch-persistence && \
  ./scripts/monarch-persistence-gate.sh --tier2 --changed-since 52f6ca0 \
  --tck-scope WorkOrder,Lot,ControlPlane,ReadSide,Equipment
```

- **Exit code**: `0` (`GATE PASSED (--tier2)`, elapsed `27m39s`)
- **Tier 0 Runtime Red-Lines & Purity**: `13/13 PASS` (`0` hits on `F-13`, forbidden business words, private key leak, weak assertions, etc.)
- **Event Journal Protobuf & Single Event Source of Truth (`R-22`)**: `PASS` (`26` Protobuf bindings, `0` non-Protobuf, `97` canonical write events, `0` readside mirror duplicates)
- **Scala Hygiene Gate (`R-21..R-27` + `P1`)**: `PASS` (`105` main files + `64` handwritten specs, `0` regressions)
- **Gate Self-Test Negative Probes**: Scala `32/32 PASS`, TypeScript `44/44 PASS` (`R-30`, `29` TS files typecheck + ESLint PASS)
- **Guardrail SSOT (`G4`)**: `PASS` (`R-01..R-30`)
- **Scala Static Check Suite (`WartRemover` + `Scapegoat` + `Scalafix` + `Scalafmt`)**: `PASS`
- **Z3 / EARS / Statechart P0–P5 / Coverage Matrix**: `PASS` (`8/8` aggregates, `flatRaw=13384 -> localStates=105`)
- **Slice Traceability (`--tck-scope WorkOrder,Lot,ControlPlane,ReadSide,Equipment`)**: `PASS` (`29/29` baseline REQs, `74` EARS slices, `840/840` rules anchored, `48` locked TCKs: `wired=47, spec-lock-deferred=1`)
- **P0 Contract**: `PASS` (`65` rows, `65` unique versioned events aligned across all 5 aggregates & `monarch_types.json`)
- **Wave 2b2 Binding**: `PASS`
- **CRAP & Scoverage Gate**: `PASS` (`1051` concrete methods across `52` v0.4 files: **Wave Stmt Cov `96.82%` >= 90%**, **Wave Branch Cov `93.48%` >= 85%**, **Max CCN `10` <= 10**, **Max CRAP `10.50` <= 15**)
- **Uninstrumented Full v4-fast Tests + Real PostgreSQL 16 Testcontainers + MiMa**: **`487/487 PASS`** (`0` failed, `0` canceled)
- **Mutation Gate (`--changed-since 52f6ca0`)**: **`PASS`** (`400` candidates, `400` valid, **`0` compile errors**, **`345 / 400 = 86.25%`** >= `85%`)

# Ring 5 Attribution & Retro — Slice `W2b3-02`

- **Slice ID**: `W2b3-02` — *Read-Side Projection & REST/SSE Exposure for Area Maintenance State & `safeForPatch`*
- **Branch / Base SHA / Impl Commit**: `feat/equipment-manager` · base `634a8ec` (`W2b3-01` approved) → impl `de46c06`
- **Date**: 2026-12-28
- **Status**: `awaiting_ring5_review` (`pending_human_gate: "ring5_retro"`)

---

## 1. Delivered Scope & P0 §4.2.4 Alignment

1. **Read-Side DTOs & Derived `safeForPatch` (`ReadSideViews.scala`, `ProjectionEnvelope.scala`, `ReadSideMessages.scala`)**:
   - `EquipmentAreaView` extended with `maintenanceMode` (`"Normal" | "Draining"`), `maintenanceOperatorId: Option[String]`, `maintenanceReason: Option[String]`, `maintenanceUpdatedAtMillis: Option[Long]`, and derived `safeForPatch = maintenanceMode == "Draining" && allocatedItems == 0L && busyUnits == 0`.
   - `EquipmentUnitRow` extended with `capabilities: Vector[String]` (sorted canonical `LifecycleCommandKind` names).
   - `AreaDetailResponse` (`ReadSideApiProtocol.scala` / `ReadSideQueryHandler.scala`) exposes top-level `safeForPatch` alongside `area` and paginated `units[*].capabilities` + `queuedBatches`.
2. **Fail-Closed Validation, Folder & JSON Codecs (`AreaReadSideValidator.scala`, `AreaReadSideFolder.scala`, `ReadSideJsonCodecs.scala`)**:
   - `AreaReadSideValidator` validates non-blank `operatorId`/`reason` AND exact parity with `envelope.operatorId`/`envelope.reason` on both `AreaMaintenanceDrainStarted` and `AreaMaintenanceResumed`, eliminating any possibility of split-brain audit trails between `EquipmentAreaView` and `TimelineView`.
   - `AreaReadSideFolder.foldMaintenance` projects maintenance transitions cleanly onto `EquipmentAreaView` while preserving all capacity limits, queued batches, allocated/in-flight counters, and unit rows.
   - `ReadSideJsonCodecs` validates `maintenanceMode` (`ValidMaintenanceModes`) and `EquipmentUnitRow.capabilities` (both enum membership via `ValidLifecycleCapabilities` AND duplicate rejection `distinct.size == size`).
3. **End-to-End Capabilities Seeding, Single-Slot Rebuild & REST/SSE Exposure (`ReadSideFold.scala`, `MonarchJdbcProjection.scala`, `MonarchReadSideBootstrap.scala`)**:
   - `ReadSideFold.seedUnitCapabilities` configures canonical per-unit capabilities without inventing defaults and strictly preserves live execution/occupancy/epoch state and sibling unit rows.
   - Wired `configuredUnitCapabilities` through `MonarchReadSideBootstrap` (`startFromDataSources` & `startFromJdbc` via `TopologySeed`) into `MonarchJdbcProjection.exactlyOnce`, ensuring full parity across live ingestion and single-slot replay rebuild from seq 1.
   - Verified `GET /monitor/areas/{id}`, `GET /monitor/snapshot`, `GET /monitor/timeline?aggregateId={areaId}` (`CONTROL` lane), and live `GET /monitor/stream` (`EquipmentAreaView` upsert SSE frames) on H2 + Play 2.8.19, plus real PostgreSQL 16 Testcontainers E2E + single-slot rebuild fidelity.
4. **Tests (`ReadSideAreaMaintenanceProjectionSpec.scala`, `PostgresJdbcProjectionSpec.scala`)**:
   - Added [ReadSideAreaMaintenanceProjectionSpec.scala](file:///Users/zhongdj/Workspaces/mad-polaris/monarch-persistence/src/test/scala/net/imadz/monarch/persistence/readside/ReadSideAreaMaintenanceProjectionSpec.scala) (`982` LOC <= `1500`): pure fold & `safeForPatch` truth table, fail-closed audit/codec/boundary tests, and live H2 + `MonarchReadSideBootstrap` + Play REST & SSE end-to-end test.
   - Extended [PostgresJdbcProjectionSpec.scala](file:///Users/zhongdj/Workspaces/mad-polaris/monarch-persistence/src/test/scala/net/imadz/monarch/persistence/readside/PostgresJdbcProjectionSpec.scala) (`1103` LOC <= `1500`): real PostgreSQL 16 `DrainArea -> safeForPatch -> ResumeArea` + `CONTROL` timeline + single-slot rebuild parity.

---

## 2. Adversarial Code Review & Mutation Hardening Attribution

| Round | Reviewer / Gate | Verdict | Findings & Resolution |
| :--- | :--- | :--- | :--- |
| **R1** | Fresh Read-Only Adversarial Reviewer (`a9007abd`) | `REJECT` (`3` findings) | **F1 (HIGH)**: `ReadSideJsonCodecs.equipmentUnitRowFormat` accepted duplicate `capabilities` (`["Pause","Pause"]`) and left `MsgInvalidEquipmentCapabilities` unused → added chained `.filter(JsonValidationError(MsgInvalidEquipmentCapabilities))` checking both membership and `distinct.size == size`.<br>**F2 (HIGH)**: `AreaReadSideValidator.hasValidMaintenanceAudit` checked event fields without checking `envelope.operatorId`/`envelope.reason` parity (split-brain risk between `EquipmentAreaView` and `TimelineView`) → passed `envelope` into `matchesAudit` enforcing exact parity.<br>**F3 (MEDIUM)**: Missing test coverage for blank `reason` on `AreaMaintenanceResumed`, sibling unit preservation in `seedUnitCapabilities`, duplicate capabilities JSON rejection, and full maintenance/capabilities assertions on `/monitor/snapshot` → closed all 4 test gaps. |
| **R2** | Fresh Read-Only Adversarial Re-Reviewer (`e28042c7`) | **`APPROVE` (`0` findings)** | Verified all 3 fixes, confirmed `max CCN <= 10` and `<= 600` LOC across all 11 changed prod files, zero static/hygiene/P0/binding/protobuf/weak-assertion regressions, zero edits to locked `*EarsContractSpec.scala`. |
| **Tier 2 R1 → R2** | Mutation Gate (`--changed-since 634a8ec`) | `84.07%` → **`87.09% PASS`** | Initial run hit `306/364 = 84.07%` (< 85% by 4 mutants). Added 13 exact behavioral assertions in `ReadSideAreaMaintenanceProjectionSpec` (freshly seeded unit alert flags, `alertUnits` 3-flag OR disjunction, independent `EquipmentUnitRow` / `WorkOrderView` enum rejects, `ReadSideApiConfig` boundary values, blank `correlationId`, idempotent same-gen `AreaGenerationSynced`) → re-run passed at **`317/364 = 87.09%`** (`0` compile errors; `ReadSideViews`, `ReadSideJsonCodecs`, `ReadSideApiProtocol`, `ProjectionEnvelope` all **`100.00%`**, `ReadSideFold` **`97.56%`**). |

### Downstream Handoff Note for `W2b3-03` (`monitor-ui`)
- `monitor-ui/src/protocol/readSideSchemas.ts` (`EquipmentUnitRowSchema`, `EquipmentAreaViewSchema`) and `readSideApiSchemas.ts` (`AreaDetailResponseSchema`) use `.strict()` Zod schemas and will be updated in `W2b3-03` alongside the `EquipmentAreasPanel` maintenance & unit lifecycle controls and `MonitorUi.SubmitEquipmentControlAction` locked TCK driver.

---

## 3. Verbatim `--tier2` Gate Transcript Summary

Command executed:
```bash
cd /Users/zhongdj/Workspaces/mad-polaris/monarch-persistence && \
  ./scripts/monarch-persistence-gate.sh --tier2 --changed-since 634a8ec \
  --tck-scope WorkOrder,Lot,ControlPlane,ReadSide,Equipment
```

- **Exit code**: `0` (`GATE PASSED (--tier2)`, elapsed `43m20s`)
- **Tier 0 Runtime Red-Lines & Purity**: `13/13 PASS` (`0` hits)
- **Event Journal Protobuf & Single Event Source of Truth (`R-22`)**: `PASS` (`26` Protobuf bindings, `0` non-Protobuf, `97` canonical write events, `0` readside mirror duplicates)
- **Scala Hygiene Gate (`R-21..R-31` + `P1`)**: `PASS` (`105` main files + `65` handwritten specs, `0` regressions)
- **Gate Self-Test Negative Probes**: Scala `36/36 PASS`, TypeScript `44/44 PASS` (`R-30`, `29` TS files typecheck + ESLint PASS)
- **Guardrail SSOT (`G4`)**: `PASS` (`AGENTS.md & catalog aligned at R-01..R-31; 0 stale prompt ranges`)
- **Scala Static Check Suite (`WartRemover` + `Scapegoat` + `Scalafix` + `Scalafmt`)**: `PASS`
- **Z3 / EARS / Statechart P0–P5 / Coverage Matrix**: `PASS` (`8/8` aggregates, `flatRaw=13384 -> localStates=105`)
- **Slice Traceability (`--tck-scope WorkOrder,Lot,ControlPlane,ReadSide,Equipment`)**: `PASS` (`29/29` baseline REQs, `74` EARS slices, `840/840` rules anchored, `48` locked TCKs: `wired=47, spec-lock-deferred=1`)
- **P0 Contract**: `PASS` (`65/65` versioned events aligned across all 5 aggregates & `monarch_types.json`)
- **Wave 2b2 Binding**: `PASS`
- **CRAP & Scoverage Gate**: `PASS` (`656` concrete methods across `35` readside v0.4 files: **Wave Stmt Cov `96.03%` >= 90%**, **Wave Branch Cov `92.36%` >= 85%**, **Max CCN `10` <= 10**, **Max CRAP `10.50` <= 15**)
- **Uninstrumented Full ReadSide Tests + Real PostgreSQL 16 Testcontainers + MiMa**: **`334/334 PASS`** (`0` failed, `0` canceled)
- **Mutation Gate (`--changed-since 634a8ec`, 11 changed prod files)**: **`PASS`** (`364` candidates, `364` valid, **`0` compile errors**, **`317 / 364 = 87.09%`** >= `85%`)

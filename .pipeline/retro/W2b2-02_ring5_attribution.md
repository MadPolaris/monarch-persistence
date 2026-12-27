# Ring 5 Round Attribution & Harness Hardening Proposal — W2b2-02 (+ Single-Slot ReadSide Simplification)

- **Generated At**: 2026-12-27T06:06:00Z
- **Profile**: `readside-backend`
- **Slice Base SHA**: `606d6fc`
- **Verified Delivery Commits**:
  - `knowledge_base/monarch`: `711f25c` (Single-slot Truth & Runtime Binding, 14 files, `+284 / -507`)
  - `monarch-persistence`: `e984758` (W2b2-02 code checkpoint) → `00bd69d` (Single-slot simplification) → `f5db13a` (Final Review Findings 1–4) → `17608a8` (CCN split) → `0ee54b8` (Play ClassLoader binding + Mutation Killer Pack)
- **Final Verification Scorecard (`0ee54b8`, official `--tier2 --changed-since 606d6fc --tck-scope WorkOrder,Lot,ControlPlane,ReadSide`)**:
  - Tier-0 Red-Lines + R-22 Protobuf + Scala Hygiene (0 regressions) + 34/34 Negative Probes + Guardrail SSOT: **PASS**
  - WartRemover + Scapegoat (`354 files - 0 errors 0 warns 24 infos`) + Scalafix + Scalafmt: **PASS**
  - Z3 + EARS + Statechart (`8/8`) + Coverage Matrix (`8/8`, 0 gaps/deadlocks/crashViol) + Traceability (`760/760`) + P0 Contract (`63/63`) + Wave 2b2 Binding: **PASS**
  - Scoverage + CCN/CRAP: **Wave Stmt = `95.94%` (`9425/9824` >= 90%)**, **Wave Branch = `92.22%` (`1577/1710` >= 85%)**, **Max CCN = `10` (<= 10)**, **Max CRAP = `10.50` (<= 15)** (`651/651` methods PASS)
  - Full Uninstrumented Tests + Real PostgreSQL 16 Testcontainers + MiMa: **`236/236 PASS`** (`PostgresJdbcProjectionSpec` `5/5 PASS`, `docker ps --filter ancestor=postgres:16-alpine` = 0 orphan containers)
  - Mutation Gate (`--changed-since 606d6fc`, 19 files): **`415 / 477 = 87.00%` (>= 85%)**, **`0` compile errors**
  - Fresh Adversarial Final Release Review (`e871ed7d-909a-4bb6-999b-39a2a3b032a0`): **`VERDICT: APPROVE` / `FINDINGS_COUNT: 0`**
- **Status**: **Awaiting Human Ring 5 Sign-Off (`pending_human_gate: ring5_retro`)**

---

## 1. Cross-Stage Defects & Key Findings Observed in W2b2-02

| # | Stage | Severity | Root Cause Summary | Resolution Commit |
| :-: | :--- | :---: | :--- | :---: |
| 1 | `code` review (Round 1→2) | P1 | `MonarchReadSideBootstrap` async `stop()` race & missing `PostStop` cleanup; `ReadSideSseHub` missing channel-identity (`eq`) guard on `deliverToSubscriber`/`markSlowFallback`; `ReadSideHttpRoutesSpec` raw string SSE decode instead of typed codec. | `e984758` (Re-Review `APPROVE / 0`) |
| 2 | Scope simplification (Barry 2026-12-27) | Architectural | Blue-Green dual-slot (`BlueGreenSlot`, `monarch_rs_active_slot`, `servingSlot`/`rebuildTargetSlot`) over-engineered an observation plane that does not require zero-downtime rebuilds (~575 LOC of unnecessary pointer-swap surface). | `711f25c` + `00bd69d` |
| 3 | Final Release Review (Round 1) | **P0** | **PostgreSQL `READ COMMITTED` EvalPlanQual (EPQ) `DELETE + INSERT` vs `SELECT ... FOR UPDATE`**: `ReadSideTable.NonTimeline` deleted and re-inserted `monarch_rs_projection_meta` on every write, breaking PostgreSQL's `ctid` update chain so a blocked `FOR UPDATE` reader woke up with `Right(None)` (risking silent sticky `haltReason` erasure) and leaving cold-start empty table unlocked. | `f5db13a` |
| 4 | Final Release Review (Round 1) | P1 | `/monitor/health` reported `invariantStatus = "PASS"` during fault-recovery `Rebuilding(Some(cause), ...)` because `beginRebuild` cleared `monarch_rs_invariant_violation_view` while sticky `haltReason` remained active. | `f5db13a` |
| 5 | Final Release Review (Round 1) | P1 | Connected `Streaming` SSE subscribers were not notified with `snapshot-required` when `recordUnbufferedSeq` suppressed live patches during `Rebuilding`. | `f5db13a` |
| 6 | Final Release Review (Round 1) | P2 | `MonarchJdbcSession` constructor leaked HikariCP connection if `setAutoCommit(false)` threw. | `f5db13a` |
| 7 | `harden` (`--tier2` CRAP) | P2 | `MonarchReadSideBootstrap.publishCommittedPatch` reached `CCN = 11` (> 10) due to two nested `match` blocks. | `17608a8` |
| 8 | `harden` (`--tier2` Mutation) | **P1** | `ReadSideServer` used `Environment.simple(new File("."), Mode.Prod)` which bound Play's `ActorSystem` to Play JAR's parent `ClassLoader` instead of `this.getClass.getClassLoader`, causing `ClassNotFoundException: DeliveryWireSerializer` under isolated/warm-JVM classloaders. | `0ee54b8` |
| 9 | `harden` (`--tier2` Mutation) | P2 | `ReadSideHttpRoutes` repeated 22 dummy boolean literals (`timelineFilterPresent=false, identityOk=true, targetExists=true`) across 8 global/entity routes where the state machine ignores them, generating 22 unkillable equivalent mutants and depressing kill rate to 79.0%. | `0ee54b8` (kill rate → `87.00%`) |

---

## 2. Root-Cause Attribution & Escape Analysis

### Finding Class A — PostgreSQL `READ COMMITTED` EvalPlanQual `DELETE+INSERT` Breaks `FOR UPDATE` (`P0`)
- **Escape layer**: `scala-hygiene-gate.mjs` (`R-27`) checked that `JdbcReadSideSchema` contained `SELECT ... FOR UPDATE` on `monarch_rs_projection_meta`, **and** `PostgresJdbcProjectionSpec` test 5 raced `Running -> Running` against `beginRebuild(None)`, which accidentally matched the `None -> ReadSideProjectionState()` fallback and masked PostgreSQL's EPQ delete skip!
- **Structural fix**:
  1. Never delete a row that serves as a `SELECT ... FOR UPDATE` concurrency lock (`monarch_rs_projection_meta`); seed idempotently via `INSERT ... ON CONFLICT DO NOTHING` before `FOR UPDATE` and mutate strictly via in-place `UPDATE ... WHERE singleton_id = ?` (`updated == 1`).
  2. Strengthened `PostgresJdbcProjectionSpec` test 5 with Sub-probes A & B proving TX1's committed `Halted(InvariantViolation)` survives into TX2's `beginRebuild -> Rebuilding(Some(InvariantViolation), ...)`.

### Finding Class B — Play Framework `Environment.simple` Parent-ClassLoader Trap (`P1`)
- **Escape layer**: Normal `sbt test` uses a flat classpath where Play JARs and compiled `target/scala-2.13/classes` share the same classloader, hiding `Environment.simple`'s `Environment.getClass.getClassLoader` binding until the warm-JVM mutation runner isolated `depsLoader` (JARs) from `evalLoader` (project classes).
- **Structural fix**: Explicitly pass `val appClassLoader = this.getClass.getClassLoader` to both `ConfigFactory.load(appClassLoader)` and `Environment(new File("."), appClassLoader, Mode.Prod)`.

### Finding Class C — Equivalent-Mutant Inflation from Repeated Unused Boolean Parameters (`P2`)
- **Escape layer**: Passing unused boolean literals (`false, true, true`) directly at every HTTP route call site inflated the mutant pool with 22 structurally unkillable equivalent mutants.
- **Structural fix**: Encapsulate route-class defaults in focused helpers (`guardGlobalQuery`, `guardEntityQuery`, `guardTimelineQuery`), cutting 52 LOC and lifting `ReadSideHttpRoutes.scala` mutation kill rate from `61.33%` to `86.27%`.

---

## 3. Proposed Permanent Guardrail Ratchets (Awaiting Barry Sign-Off)

1. **`R-28` (`HYGIENE_FOR_UPDATE_TABLE_DELETED` in `scala-hygiene-gate.mjs` + negative probe)**:
   - Any table locked via `SELECT ... FROM <table> ... FOR UPDATE` in `src/main/scala/` MUST NOT appear in any `DELETE FROM <table>` statement; lock-anchor metadata rows must be seeded with `ON CONFLICT DO NOTHING` and updated strictly via in-place `UPDATE` to guarantee PostgreSQL `READ COMMITTED` `ctid` chain continuity.
2. **`R-29` (`HYGIENE_PLAY_ENVIRONMENT_SIMPLE_IN_PROD` in `scala-hygiene-gate.mjs` + negative probe)**:
   - Ban `Environment.simple(` in `src/main/scala/`; require `Environment(rootPath = ..., classLoader = this.getClass.getClassLoader, mode = ...)` + `ConfigFactory.load(this.getClass.getClassLoader)` so embedded Play servers work reliably across isolated classloaders, plugin containers, and warm-JVM mutation runners.
3. **API Contract Change Record (`DEC-SINGLE-SLOT-REBUILD-2026-12-27`, already locked in `wave_2b2.runtime-binding.json`)**:
   - Removed `servingSlot` and `rebuildTargetSlot` from `MonitorHealthResponse` and `servingSlot` from `MonitorSnapshotResponse`.
   - During `Rebuilding`, both `/monitor/health` and `/monitor/snapshot` report `projectionPhase = "Rebuilding"` and `dataSourceMode = "Replay"`, `/monitor/health` preserves `invariantStatus = "FAIL_HALTED"` when sticky `haltReason` is present, `/monitor/snapshot` returns empty view collections, and live SSE patches are suppressed with connected clients receiving terminal `snapshot-required` (`RETENTION_GAP`).

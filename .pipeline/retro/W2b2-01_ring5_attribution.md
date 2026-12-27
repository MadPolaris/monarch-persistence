# Ring 5 Round Attribution & Harness Hardening Proposal — W2b2-01

- **Generated At**: 2026-12-26T17:20:24.965703+00:00
- **Profile**: `readside-backend`
- **Slice Base SHA**: `5e0ab24`
- **Accumulated Cross-Stage Feedback Count**: 32
- **Status**: Awaiting Human Discussion & Tooling/Gate/Skill Sign-Off

---

# Ring 5 归因分析与 Harness 演进提案 — Slice `W2b2-01`

> **分析范围与透明声明**：本报告严格基于嵌入的 `Slice Packet`、`Accumulated 3-Stage Round Feedback Ledger`、`Slice Audit Telemetry`（头部截断至末尾 20,000 字符，覆盖 `2026-12-26T04:07Z`–`17:17Z` 精确耗时与 token 明细；`2026-12-25` 轮次来源于 Feedback Ledger）、`tools/dashboard/improvements.json` 与 `git diff --stat 5e0ab24`（67 files changed, `+31,153 / -175`）产出，未执行任何文件读取或修改。

---

## 1. 本轮跨阶段反馈总账（Cross-Stage Feedback Ledger）

### 阶段总览
- **`specify` 阶段**：**0 次失败/驳回**（本切片直接承接 `W2b2-00` 已锁定的 5 份 `wave_2b2/readside_projection_*.ears`；外部只读仓无未提交变更）。
- **`code` 阶段**：跨多次人工重启共记录 **16 条反馈账本条目**（**13 次 `reviewer_reject`** + **3 次 `worker_timeout` (`rc=124`)**），此外遥测还记录到 **1 次 `rc=3` 续跑秒崩**（`05:26:52Z`, `7.08s`）与 **1 次终轮 `worker_timeout` (`rc=124`)**（`09:12:46Z`, `1202.04s`，因代码变更已落盘仍继续跑完 `--tier1` 并在 `09:26:57Z` 获得 `APPROVE`）。总计 `code` 阶段审查通过率为 **`1 / 14`（7.1%）**，且中途发生了从 **手写 SQLite WAL** 到 **Akka Persistence/Projection JDBC (PG16/H2)** 的架构切换（`AGENTS.md` 指纹经历 3 次变更：`7026054f1395` → `00f8afb0543a` → `16a0ecbaca9d`）。
- **`harden` 阶段**：`pre_gate_baseline` 失败（`crap_scoverage_gate`, **26 findings**, `611.64s`）→ **3 次连续 `worker_timeout` (`rc=124`, 各 `1202.0s`)** → Attempt 3 `mutation_gate` 失败（`BASELINE_FAIL`, `984.99s`）→ 调整 `gate_timeout_sec: 1800 → 3600` 与 `scala-mutation-gate.mjs` 后重启，最终 `--tier2` 耗时 **`2698.06s`（45.0 分钟）** 通过、`harden` Reviewer 一次 **`APPROVE`**（`174.24s`, `0` findings）。

### 全量失败/驳回明细表

| # | 时间 (UTC) | 阶段 | 尝试 | 来源 / 退出码 | 模型 | 耗时 | 核心缺陷摘要 |
| :-: | :--- | :---: | :---: | :--- | :--- | :---: | :--- |
| 1 | 2026-12-25 13:45 | `code` | 2 | `reviewer_reject` | Gemini Neon (High) | *ledger* | *[SQLite 时期]* `Map.updated` 键碰撞与 `I-6` 业务 Hold 覆写；`(eabId, taskRunEpoch)` 不匹配未拒/未停 `I-8`；缺 `conwipMaxInFlightItems`、越界 `outcomeKind`、非法 Scope、跨 Lot 升级；`executeFullBlueGreenRebuild` 放行 `Halted` 重放。 |
| 2 | 2026-12-25 14:11 | `code` | 3 | `reviewer_reject` | Gemini Neon (High) | *ledger* | *[SQLite 时期]* `ReadSideFold` 直接查找漏 `.isLiveStatus`；`buildSplitBranches` 删 `Completed` 分支复活为活跃分支；`checkSingleLotI10` 漏查 `termItems == completedItems + failedItems`。 |
| 3 | 2026-12-25 14:38 | `code` | 1 | `reviewer_reject` | Gemini Neon (High) | *ledger* | *[SQLite 时期]* 5 处真实五聚合事件误触发 `FATAL_HALT`；过期 `(eab-1, taskRunEpoch=1)` 的 `HeartbeatLostRecorded`/`StartFailed` 静默污染 `Available` 或 `epoch=2` 设备且无 `I-8` 告警。 |
| 4 | 2026-12-25 14:58 | `code` | 2 | `worker_timeout` (`rc=124`) | Gemini Neon (High) | `1202.0s` | Worker 触发 20 分钟硬超时，跳过重型门禁续跑。 |
| 5 | 2026-12-25 15:18 | `code` | 3 | `reviewer_reject` | Gemini Neon (High) | *ledger* | *[SQLite 时期]* 4 `code-defect` + 1 `test-gap`：越界枚举/跨聚合追踪缺陷；缺 `Halted`/`Rebuilding` 崩溃恢复与 `countsTowardConservation = false` 的 `R-11` 存储往返夹具。 |
| 6 | 2026-12-25 15:59 | `code` | 1 | `reviewer_reject` | Gemini Neon (High) | *ledger* | *[SQLite 时期]* `LotBreakpointDispatchParked` 静默覆写 `lot.activeHolds` 既有业务 Hold，绕过 `I-6` / `C-08`。 |
| 7 | 2026-12-25 18:02 | `code` | 1 | `reviewer_reject` | Gemini Neon (High) | *ledger* | *[SQLite 时期]* 设置单测配置了 `Delete/Full` 模式却只断言状态键集合，未实际校验 `readJournalMode()` / `PRAGMA synchronous` 生效（非因果测试）。 |
| 8 | 2026-12-25 18:49 | `code` | 1 | `reviewer_reject` | Gemini Neon (High) | *ledger* | *[拆分 Folder 后]* `[CRITICAL]` `WorkOrderTombstoned` 身份/阶段绕过与终态 WorkOrder WIP 漏检（`REQ-3.9`/`I-1`/`I-9`/`R-14`）。 |
| 9 | 2026-12-25 22:13 | `code` | 2 | `worker_timeout` (`rc=124`) | Gemini Neon (High) | `1202.0s` | Worker 触发 20 分钟硬超时。 |
| 10 | 2026-12-25 22:42 | `code` | 3 | `reviewer_reject` | Gemini Neon (High) | *ledger* | *[R-21/R-22 后]* 校验顺序缺陷：`aggregateKind != payload.aggregateKind` 叠加不支持 `schemaVersion=99` 先命中 `!isSchemaSupported` 导致状态变更为 `Halted(UnknownEventType)`，而非无副作用拒码 `PROJECTION_INVALID_ENVELOPE_IDENTITY`。 |
| 11 | 2026-12-26 03:10 | `code` | 1 | `reviewer_reject` | Gemini Neon (High) | *ledger* | *[切换 Akka JDBC 后]* 5 处代码缺陷 + 负例缺口：`Halted`/`Rebuilding` 时推进 `akka_projection_offset_store`、多 Store 并发切槽清活槽、未结算 `countsTowardConservation=false` 侧枝关闭未触发 `I-1`、缺 `JdbcReadJournal → MonarchJdbcProjection` 端到端闭环。 |
| 12 | 2026-12-26 04:07 | `code` | 1 | `reviewer_reject` | Gemini Neon (High) | `413.5s` | 6 处运行时缺陷（3 critical / 2 high），含 `clearSlotTables` + `persistStateForSlot` 与 `pruneTimelineOlderThan` 竞态导致已清理时间线行“复活”及 `entry_idx` 重排。 |
| 13 | 2026-12-26 04:27 | `code` | 2 | `worker_timeout` (`rc=124`) | Gemini Neon (High) | `1202.0s` | 续跑会话 (`resumed=true`) 20 分钟硬超时，单次消耗 `943,540` tok / `19.45M` cache read。 |
| 14 | 2026-12-26 04:59 | `code` | 3 | `reviewer_reject` | Gemini Neon (High) | `435.0s` | 真实 `LotEntity` 在 Fork 侧枝排空后正常终态关闭，却在 `LotReadSideFolder` vs `InvariantCheckRules` 误触发 `I-1` `FATAL_HALT`。 |
| 15 | 2026-12-26 05:26 | `code` | 1 | `reviewer_reject` | Gemini Neon (High) | `511.4s` | `ProjectionManagement.clearOffset` 临时 `mgmtActor` 未等 `Terminated` 即完成 `Future[Done]`，与同 `ProjectionId` 后续启动产生注册竞态。（紧随其后 05:26:52 续跑 Att2 `rc=3` 在 `7.08s` 崩溃）。 |
| 16 | 2026-12-26 08:19 | `code` | 1 | `reviewer_reject` | Gemini Neon (High) | `494.3s` | 5 处缺陷：PG `READ COMMITTED` 下 `MonarchJdbcProjectionHandler` 与 `startShadowRebuild` 缺 `FOR UPDATE` 竞态；`verifyShadowSlot`/`commitBlueGreenSwap` 允许 shadow 停在 `Halted.lastGlobalSeq` 未追过 `violations.max(globalSeq)`；不均等 `LotSplit → 部分 FeedbackSettled → LotJoined` `I-10` 缺陷；越界枚举 `RotationSuperseded`/`ExcludedAreaRejoined`。 |
| 17 | 2026-12-26 08:52 | `code` | 2 | `reviewer_reject` | Gemini Neon (High) | `482.7s` | 非活跃槽 (`slot != activeSlot`) 在主槽非 `Rebuilding` 时未 fail-closed 阻断写入与偏移量推进；部分终态结算后侧枝 `LotSplit` 重绑合成根再 `LotJoined` 出现悬空 `parentBranchId`。*(随后 Att3 Worker 再次 `rc=124` 超时 `1202.0s`，但 `--tier1` 通过并获 `APPROVE`)*。 |
| 18 | 2026-12-26 09:37 | `harden` | 0 | `pre_gate_baseline` (`rc=1`) | — | `611.6s` | `crap_scoverage_gate` 失败，暴露 **26 个** 复杂度/覆盖率缺口。 |
| 19 | 2026-12-26 09:57 | `harden` | 1 | `worker_timeout` (`rc=124`) | Gemini Neon (High) | `1202.0s` | Harden Worker 首次 20 分钟硬超时（`633,173` tok）。 |
| 20 | 2026-12-26 10:17 | `harden` | 2 | `worker_timeout` (`rc=124`) | Gemini Neon (High) | `1202.0s` | Harden Worker 续跑再次 20 分钟硬超时（`75,622` delta tok）。*(随后 Att3 再次 `rc=124` `1202.0s`)*。 |
| 21 | 2026-12-26 10:53 | `harden` | 3 | `gate_fail` (`rc=1`) | — | `985.0s` | `mutation_gate` 在 Warm JVM 基线执行期失败：`BASELINE_FAIL`（`ControlPlaneActorSpec` 伴随 SLF4J 初始化重放日志，`failure_kind: "unknown"`）。 |

---

## 2. 根因归因与穿透层诊断（Root-Cause Attribution & Escape Analysis）

### 缺陷类 A：切片中途技术范式推倒重来（SQLite WAL → Akka Persistence/Projection JDBC）
- **分类**：`(c) Skill/Prompt/Workflow gap` + `(b) Deterministic Gate gap`
- **5-Why 与穿透层**：
  1. `W2b2-01` 在 12-25 连续经历 10 次失败（约 9 小时墙钟）均围绕手写 SQLite WAL、Jackson DOM 与 4,263 行单体展开；
  2. 为何逃过 `W2b2-00`（`specify`）？`wave_2b2.runtime-binding.json` 当时只校验 HTTP 路由与分页上限，**缺少框架选型拍板记录（`R-25`）与 Akka Projection 框架主权边界（`R-24`）**；
  3. 尽管本轮中途已紧急下沉 `R-21..R-25` 及 [verify-wave2b2-binding.mjs](file:///Users/zhongdj/Workspaces/mad-polaris/monarch-persistence/scripts/verify-wave2b2-binding.mjs)（`+560` 行），但下游新波次（如 `W2b2-02` REST/SSE、`W2c`、前端）若不在 `specify` 准出前做全仓框架选型冻结，仍可能重演。

### 缺陷类 B：63 事件 ReadSide Fold 与 `I-1..I-10` 跨聚合语义漂移（占 `code` REJECT 主体）
- **分类**：`(a) Spec/Formalism gap` + `(b) Deterministic Gate gap`
- **5-Why 与穿透层**：
  1. **9+ 次 `code_reviewer` REJECT** 暴露的全是读侧 Fold 与写侧五聚合语义不一致：Split 复活 `Completed` 分支、`I-10` 漏查 `termItems == completedItems + failedItems`、Fork `countsTowardConservation=false` 侧枝在终态关闭时误停 `I-1`（与反向漏停）、`LotBreakpointDispatchParked` 覆写业务 Hold（`I-6`）、过期 `(eabId, taskRunEpoch)` 静默篡改设备态、以及非法 `aggregateKind` 先触发 `Halted` 再查身份；
  2. **为何穿透 `--tier0` + 5 份锁定 `*EarsContractSpec` TCK？**
     - 5 份 `wave_2b2/readside_projection_*.ears` 只对**外层生命周期壳**（`Running/Halted/Rebuilding` 与信封路由）做了形式化与 Z3 证明（实测零状态图缺陷！），而 63 个事件分支的 Fold 逻辑与 10 条跨聚合不变量全落在 EARS 抽象层之下；
     - 缺乏一套**确定性的写侧→读侧差分重放门禁（Write-to-Read Differential Gate）**：没有把真实 `WorkOrderEntity`/`LotEntity`/`EquipmentHost`/`EquipmentManager`/`ControlPlaneActor` 产出的持久化事件流直接喂入 `JournalEnvelopeAdapter → ReadSideFold → InvariantValidator` 验证“合法写侧轨迹 0 误停 + 任意单点破坏精准停红”。

### 缺陷类 C：PostgreSQL 并发、蓝绿切槽水位线与 Akka Projection 生命周期竞态
- **分类**：`(a) Spec/Formalism gap` + `(b) Deterministic Gate gap`
- **5-Why 与穿透层**：
  1. 切换 Akka JDBC 后仍有 **5 次 `code_reviewer` REJECT** 集中在底层运行时竞态：`READ COMMITTED` 缺 `SELECT ... FOR UPDATE` 丢更新、`clearSlotTables` 全删全插复活已 `pruneTimelineOlderThan` 的历史行、`verifyShadowSlot` 未强制追平 `max(lastGlobalSeq, violations.max(globalSeq))`、非活跃槽在非 `Rebuilding` 下推进偏移量、`ProjectionManagement` 临时 Actor 未等 `Terminated` 引发同 `ProjectionId` 冲突；
  2. **穿透原因**：`readside_projection_rebuild_blue_green.ears` 未将 `shadowReplaySeq >= max(lastGlobalSeq, maxViolationGlobalSeq)` 与“非活跃槽仅在 `Rebuilding` 可写”纳入 Z3 前置条件；同时 [scala-hygiene-gate.mjs](file:///Users/zhongdj/Workspaces/mad-polaris/monarch-persistence/scripts/scala-hygiene-gate.mjs) 虽拦截了 `ReentrantLock` 与 `session.commit`，却未静态检测槽位元数据读写是否加 `FOR UPDATE`、也未禁止对可裁剪时间线表做全表清空回写。

### 缺陷类 D：切片过度膨胀、11k 行测试单体与慢性 20 分钟 Worker 超时（`rc=124`）
- **分类**：`(c) Skill/Prompt/Workflow gap` + `(d) Model/Context-handoff friction`
- **5-Why 与穿透层**：
  1. 本切片一次性交付 **67 文件 / +31,153 行**（27 个生产文件 + **19,698 行测试**，其中 [ReadSideProjectionSpec.scala](file:///Users/zhongdj/Workspaces/mad-polaris/monarch-persistence/src/test/scala/net/imadz/monarch/persistence/readside/ReadSideProjectionSpec.scala) 单文件高达 **11,280 行**，为生产单文件上限 600 行的 18.8 倍！）；
  2. 导致 `--tier1` 单次耗时 **411–457 秒（7.2 分钟）**（内含 Testcontainers PostgreSQL 启停 + 11k 行测试编译运行），Worker 在 1200s 超时窗口内跑两次 `--tier1` 就只剩约 5 分钟编码，引发 **6 次 `rc=124` 硬超时**（含 `harden` 连续 3/3 全部超时！）；
  3. **续跑上下文雪崩**：遥测显示 `resumed=true` 会话（`conv 21f08056`）在 `code` Att2 单次暴涨至 **`1,886,874` delta tokens / `23,817,700` cache_read_tokens**（且在 `05:26:52Z` 触发 `rc=3` 崩溃），而新开会话（`resumed=false`）仅需 `111k–239k` tokens，性价比相差近 **8–10 倍**。

### 缺陷类 E：Warm-JVM 变异基线范围污染与观测账本缺口
- **分类**：`(b) Deterministic Gate gap` + `(c) Pipeline/Ledger gap`
- **5-Why 与穿透层**：
  1. `W2b2-01` 为给五聚合打 Projection Tag 仅各改了 **2–6 行**（[ControlPlaneActor.scala](file:///Users/zhongdj/Workspaces/mad-polaris/monarch-persistence/src/main/scala/net/imadz/monarch/persistence/controlplane/ControlPlaneActor.scala) 等 5 个文件），但 `--changed-since 5e0ab24` 将这 5 个重型写侧实体连同 `ControlPlaneActorSpec` 全部拖入 `W2b2-01` 的 Warm-JVM 变异基线，既把 `--tier2` 拖慢到 **45.0 分钟**，又在 `10:53Z` 因 `ControlPlaneActorSpec` + SLF4J 初始化日志引发 `BASELINE_FAIL`（`985s` 白跑）；
  2. **账本遥测失真**：6 条可见 `code` `REJECT` 遥测的 `findings_count` 全为 `null`（仅 `APPROVE` 记了 `0`），使 `W2b2-00` 建好的缺陷密度指标失效；且 `05:26:52Z` `rc=3` 秒崩重复记录了上一次的 `943,540` tokens，虚增成本核算。

---

## 3. 解决方案工具化 / 确定化 / 技能化 / 硬化提案（Concrete Ratchet Actions）

### 3.1 编译器与形式验证硬化（Tooling / Formalism）
- **目标**：[metarch-truthsrc/lib/ears/](file:///Users/zhongdj/Workspaces/mad-polaris/metarch-truthsrc/lib/ears/) + 永久回归单测
  1. **蓝绿重放水位下界与非活跃槽隔离 SMT 规则**：在 `binder.mjs` / `smt-liveness.mjs` 支持单调恢复水位约束（`shadowReplaySeq >= max(lastGlobalSeq, maxViolationGlobalSeq)`）与槽位守卫（`targetSlot != activeSlot => lifecycle == Rebuilding`），并补入 `wave_2b2/readside_projection_rebuild_blue_green.ears` 及 `metarch-truthsrc/test/` 永久回归探针。
  2. **无副作用身份预检先于 `Halted` 转移的静态顺序检查**：在 `lib/ears/` 新增静态规则，若同一命令同时存在 `Outcome.Rejected(INVALID_*_IDENTITY)` 与 `Outcome.Transitioned(Halted)`，要求身份不匹配守卫不得排在会变更持久化状态的 `Halted` 分支之后（防 `aggregateKind` 错配误触发 `UnknownEventType` 停红）。

### 3.2 确定性门禁硬化（Deterministic Gate）
- **目标**：[monarch-persistence-gate.sh](file:///Users/zhongdj/Workspaces/mad-polaris/monarch-persistence/scripts/monarch-persistence-gate.sh)、[scala-hygiene-gate.mjs](file:///Users/zhongdj/Workspaces/mad-polaris/monarch-persistence/scripts/scala-hygiene-gate.mjs)、[scala-mutation-gate.mjs](file:///Users/zhongdj/Workspaces/mad-polaris/monarch-persistence/scripts/scala-mutation-gate.mjs)、[verify-p0-contract.mjs](file:///Users/zhongdj/Workspaces/mad-polaris/monarch-persistence/scripts/verify-p0-contract.mjs)
  1. **写侧→读侧差分回归门禁（接入 `--tier2`）**：在 [monarch-persistence-gate.sh](file:///Users/zhongdj/Workspaces/mad-polaris/monarch-persistence/scripts/monarch-persistence-gate.sh) 强制运行跨聚合 `WriteToReadDifferentialSpec`——直接驱动真实五聚合 Actor 产生持久化事件流（涵盖 Fork `countsTowardConservation=false` 侧枝排空终态关闭、不均等 `LotSplit → 部分结算 → LotJoined`、过期 `(eabId, taskRunEpoch)` 迟到事件、WorkOrder 终态墓碑化），喂入 `JournalEnvelopeAdapter → ReadSideFold → InvariantValidator` 断言 0 误报 + 单点破坏精确触发对应 `I-1..I-10`。
  2. **`scala-hygiene-gate.mjs` 新增 3 条 `--tier0` 确定性传感器**：
     - `HYGIENE_JDBC_SLOT_META_WITHOUT_FOR_UPDATE`：凡 `readside/*Store*.scala` 在事务内读取并更新槽位元数据/状态表，必须走带 `FOR UPDATE` 的显式 SQL 常量；
     - `HYGIENE_TEST_FILE_LOC_CAP`：限制单个 `*Spec.scala` `<= 1,500` LOC（禁止再长出 11,280 行测试巨无霸）；
     - `HYGIENE_STORE_SENTINEL_BOOLEAN_ADT_COVERAGE`（扩展 `R-11`）：静态核对 `*StoreSpec` / `*SerializerSpec` 往返测试同时覆盖 `countsTowardConservation = false` 及 `ProjectionLifecycle` 全部 3 个分支（`Running`/`Halted`/`Rebuilding`），并对配置项测试检查是否真正断言了生效值（阻断“设了配置不读回”非因果测试）。
  3. **`scala-mutation-gate.mjs` 变更隔离与基线容错诊断**：
     - 在 [monarch-persistence-gate.sh](file:///Users/zhongdj/Workspaces/mad-polaris/monarch-persistence/scripts/monarch-persistence-gate.sh) 与 [scala-mutation-gate.mjs](file:///Users/zhongdj/Workspaces/mad-polaris/monarch-persistence/scripts/scala-mutation-gate.mjs) 支持 `--mutation-scope-filter`（或自动跳过仅改动 `.withTagger(...)` 的跨聚合单行接线文件），杜绝 2 行 tag 改动拖入 5 个写侧实体及 `ControlPlaneActorSpec`；
     - 在 Warm-JVM 基线执行器中将 SLF4J 初始化重放告警与真实断言失败解耦，输出精确 `failure_kind: "mutation_baseline_fail"` 并在启动 6 并发 JVM 池前先做单线程快速冒烟校验。

### 3.3 工作流与技能固化（Workflow / Skill）
- **目标**：[SKILL.md](file:///Users/zhongdj/Workspaces/mad-polaris/.agents/skills/ub-mode-workflow/SKILL.md)、[AGENTS.md](file:///Users/zhongdj/Workspaces/mad-polaris/monarch-persistence/AGENTS.md)、`.pipeline/prompts/`、`monarch_pipeline.py`
  1. **切片复杂度硬预算（`slicer.md` + `SKILL.md`）**：立项时强制校验单切片 **`<= 12` 生产文件 / `<= 4,000` 生产 LOC / 单一架构关注点**；明确将“纯领域 Fold + 校验核”与“JDBC/Projection 存储引擎 + Docker E2E”拆成两个串联切片（`W2b2-01a` / `W2b2-01b` 范式），防止后续 `W2b2-02`（HTTP/SSE）重蹈 67 文件覆辙。
  2. **Harden 工作流与续跑策略修正（`monarch_pipeline.py` + `SKILL.md`）**：
     - 限制 `resumed=true` 的最大缓存阈值（如 `cache_read_tokens > 8M` 或最多续跑 1 次即强制开新会话 + 注入精简 diff 摘要），消灭 `23.8M` cache 雪崩与 `rc=3` 崩溃；
     - 在 `harden` Prompt 中明令 Worker **禁止在 20 分钟窗口内手跑全量 `--tier2`**，改用单文件定向 `scala-crap-gate.mjs` + `scala-mutation-gate.mjs --targets <single-file>` 逐个消灭缺口，将全量 `--tier2` 交由外部 `gate_timeout_sec=3600` 管线执行；
     - 修复 `monarch_pipeline.py` 两处记账缺陷：① 在 `code_reviewer.md` 强制结尾输出机器可读 `FINDINGS_COUNT: <n>` 并回填 `audit.jsonl`；② Worker 非 0 退出且会话未新增轮次（`rc=3`）时 `usage` 增量置 `0`，杜绝 `943k` token 双重计费。
  3. **并发与持久化 5 项必测负例清单（`SKILL.md` + `specifier.md` + `code_reviewer.md`）**：凡涉及数据库事务/蓝绿槽/Akka Projection，Specify 与 Code 阶段必须显式覆盖：(1) 并发处理 vs 重建 `FOR UPDATE`；(2) 非活跃槽拒写且不推进 offset；(3) shadow 水位 `>= max(lastGlobalSeq, maxViolationGlobalSeq)`；(4) 管理 Actor 停止等待 `Terminated`；(5) `prune` 与并发写入不复活已删记录。

### 3.4 永久反例登记（Guardrail Ratchet）
> 注：`R-21..R-25` 已在本轮中段登记至 [AGENTS.md](file:///Users/zhongdj/Workspaces/mad-polaris/monarch-persistence/AGENTS.md) 与 [monarch_guardrails_catalog.md](file:///Users/zhongdj/Workspaces/mad-polaris/.agents/skills/ub-mode-workflow/references/monarch_guardrails_catalog.md)，以下仅追加尚未固化的 **`R-26`** 与 **`R-27`**：

- **`R-26`（写读差分一致性、信封身份预检先于停机与分裂合并全守恒）**：
  - *Counterexample*：`W2b2-01` 经历 9+ 次 `code_reviewer` 驳回均源于 63 事件 Fold 与 `I-1..I-10` 语义漂移（`LotSplit` 复活 `Completed` 分支且 `I-10` 漏查 `termItems == completedItems + failedItems`；Fork `countsTowardConservation=false` 侧枝排空关闭误停 `I-1`；`LotBreakpointDispatchParked` 覆写 `I-6` 业务 Hold；过期 `(eabId, taskRunEpoch)` 静默污染设备；错配 `aggregateKind` 先触发 `Halted(UnknownEventType)` 再做身份校验）。
  - *Permanent Invariant*：① 无副作用信封身份/枚举预检必须严格排在任何状态变更的 `Halted` 转移之前；② 读侧 Fold 必须通过真实五聚合事件流 Write-to-Read 差分回归门禁（含 Fork 非守恒侧枝、不均等 Split/Join、过期 epoch、终态关闭）；③ `I-10` 须同时断言 `liveItems + termItems == totalItems`、`termItems == completedItems + failedItems` 与零悬空 `parentBranchId`。
- **`R-27`（切片复杂度预算、变基范围隔离与存储并发/Actor 终止屏障）**：
  - *Counterexample*：`W2b2-01` 单切片塞入 67 文件 / 31,153 行（含 11,280 行 `ReadSideProjectionSpec.scala`）与 5 写侧实体 2 行 tag 改动，导致 6 次 20 分钟 Worker 超时（`rc=124`）、`--tier2` 长达 45 分钟、`ControlPlaneActorSpec` SLF4J `BASELINE_FAIL` 污染变异基线、`clearSlotTables` 复活 `pruneTimelineOlderThan` 历史行及 `mgmtActor` 未等 `Terminated` 引发同 `ProjectionId` 冲突。
  - *Permanent Invariant*：① 单切片强制受控规模（纯逻辑与存储/E2E 分离，单 `*Spec.scala <= 1,500` LOC）；② 读侧存储严禁对可裁剪时间线表做全删回插，槽位元数据须经 `SELECT ... FOR UPDATE` 串行化，临时管理 Actor 须等待 `Terminated` 后才完成停止 `Future[Done]`；③ 变异测试范围按实质改动隔离，tag-only 跨聚合接线不得拖入无关写侧实体基线。

---

## 4. 效能与模型配比优化建议（Efficiency & Model Routing）

基于 `Slice Audit Telemetry` 实测数据：
1. **模型配比结论（保留高阶审查，优化 Worker 重试形态）**：
   - **`code_reviewer` 坚持 `Gemini Neon (High)`**：6 次可见审查耗时 `393.6s–511.4s`（均约 `7.6 分钟`，`356k–453k` tok），连续精准捕获 PG `READ COMMITTED`、`I-1`/`I-10`、Actor 终止竞态等高阶语义 Bug，ROI 极高，**不可降级**；
   - **`harden_reviewer` 可维持或按需降阶**：本轮仅用 `174.2s` / `177.7k` tok 即完成全量验收；
   - **Worker 止血优先不是换小模型，而是“禁多轮长续跑 + 缩短 `--tier1`”**：`resumed=true` 续跑把单次消耗推高到 `1,886,874` tok（`23.8M` cache），而新开会话（`resumed=false`）仅 `111k–239k` tok。将 `max_resumes` 设为 `0`（每次失败用精简摘要开新会话）预计直接降低 `code/harden` token 消耗 **60%–75%**。
2. **测试分层（`slice_spec` 拆快慢环）**：
   - 当前 `--tier1` 固定跑 4 套含 Docker PostgreSQL Testcontainers 与 11k 行单体的全套，每次耗时 **`411s–457s`（7.2 分钟）**，直接挤爆 20 分钟 Worker 超时线；
   - 建议将 **`PostgresJdbcProjectionSpec`（Docker Testcontainers）移出高频 `--tier1` 内环**，仅在 `code` 提审前最终门禁与 `--tier2` 执行，并将 `ReadSideProjectionSpec.scala` 按聚合拆分为 5 个 `<= 1,500` LOC 文件，预计 `--tier1` 从 **7.2 分钟降至 ~90–120 秒**，彻底消除 `rc=124` 超时。
3. **对上一波 `improvements.json` 预期的实测回填**：
   - `W2b2-00` 状态图门禁（`20d5ade`）：**达标**——全轮 14 次 `code` 审查对 `ProjectionLifecycle` 状态图编码 **0 缺陷**；
   - `W2b1-03` Hygiene 静态门禁（`f09a23f`）：**部分达标**——低级杂味（弱断言/Jackson DOM/`var`/禁词）在 R-21..R-24 落地后归零，但 `code` 审查通过率仍仅 `7.1%`（缺陷已上移至跨聚合业务语义与并发）；
   - `W2b1-03` `sbt-protoc 1.0.7`（`7591aa0`）：FIFO 死锁未复现，但 `harden --tier2` 仍耗时 **45.0 分钟**（主因切片体积过大 + 写侧 5 实体污染变异基线，而非 protoc 死锁）；
   - `W2b2-00` Per-step 记账 + `findings_count`（`a5cf536`）：**部分未达标**——`gate_steps.jsonl` 生效，但 `REJECT` 时的 `findings_count` 全为 `null` 且 `rc=3` 双重计费，需立即修复。

---

## 5. 待人类参与讨论与拍板议题（Human Discussion Agenda）

在执行 `python3 monarch_pipeline.py approve W2b2-01` 之前，请拍板以下 4 项决策：

1. **是否立即批准 `R-26` + `R-27` 并为 `W2b2-02` 启用切片规模硬红线？**
   - 建议：`<= 12` 生产文件/切片、`*Spec.scala <= 1,500` LOC；对 `W2b2-01` 既有 11,280 行 [ReadSideProjectionSpec.scala](file:///Users/zhongdj/Workspaces/mad-polaris/monarch-persistence/src/test/scala/net/imadz/monarch/persistence/readside/ReadSideProjectionSpec.scala)，决定是按 5 聚合拆分后再进入 `W2b2-02`，还是登记豁免仅约束后续新文件。
2. **是否将 `PostgresJdbcProjectionSpec`（Docker Testcontainers）从每次 `--tier1` 内环拆至提审前/`--tier2`？**
   - 权衡：可立刻把 `--tier1` 从 `7.2 min` 压缩至 `~2 min` 并根治 `rc=124` 超时；代价是 PG 特有 SQL 差异（如 `FOR UPDATE`）推迟到提审前门禁暴露（H2 PostgreSQL Mode 仍留在 `--tier1`）。
3. **优先投资“写侧→读侧差分回归门禁（Write-to-Read Differential Gate）”还是“把 63 事件全量写进 EARS”？**
   - 推荐：优先在 `--tier2` 落地真实五聚合事件流差分回归门禁（投入小、直接堵死 9+ 次 Fold/I-1..I-10 漂移），仅把蓝绿切槽水位与非活跃槽守卫两条高价值不变量补进 EARS/Z3。
4. **是否立即修复 `monarch_pipeline.py` 三项工程止血点（禁长续跑雪崩 + 修复 `REJECT` `findings_count=null` / `rc=3` 重复记账 + 变异测试隔离 tag-only 跨聚合改动）？**
   - 推荐：在启动 `W2b2-02` 前优先合入，避免 `W2b2-02` 重演 45 分钟 `--tier2` 与 23.8M 缓存雪崩。

---

## 6. Dashboard 持续改进时间线标准产出（`improvements_entries`）

```json improvements_entries
[
  {
    "date": "2026-12-26",
    "link": "specifier",
    "problem": "W2b2-01 前 10 次 code 失败（约 9h）因未先冻结框架选型与归属边界而手写 SQLite/Jackson，表明 W2b2-00 Binding 门禁尚不足以拦截范式级返工",
    "fix": "落地 R-21..R-25 与 scripts/verify-wave2b2-binding.mjs(+560 LOC) 强制选型/金样登记，并固化至 AGENTS.md 与 .pipeline/prompts/specifier.md",
    "expect": "yield(code reviewer approve率)↑，cost(tok/rule)↓（消除跨天框架推倒重来）"
  },
  {
    "date": "2026-12-26",
    "link": "gate",
    "problem": "W2b2-01 code 阶段 reviewer 通过率仅 1/14(7.1%)，9+ 次 REJECT 集中在 63 事件 Fold 与 I-1..I-10 跨聚合语义漂移（W2b1-03 hygiene 门禁已清零语法杂味但未覆盖语义一致性）",
    "fix": "在 scripts/monarch-persistence-gate.sh (--tier2) 接入五聚合真实事件流 Write-to-Read 差分回归门禁，并在 ../metarch-truthsrc/lib/ears/ 增加身份预检先于 Halted 静态规则与 R-26",
    "expect": "yield(code reviewer approve率)↑，cycle(min/rule)↓"
  },
  {
    "date": "2026-12-26",
    "link": "specifier",
    "problem": "W2b2-01 切至 Akka JDBC 后仍有 5 次 code REJECT 来自 PG READ COMMITTED 丢更新、非活跃槽写入、shadow 未追过 max(violationSeq) 切槽、prune 复活与 mgmtActor 未等 Terminated 竞态",
    "fix": "在 ../metarch-truthsrc/lib/ears/ 补齐 shadowReplaySeq>=max(lastGlobalSeq,maxViolationGlobalSeq) 与非活跃槽守卫证明，并在 scripts/scala-hygiene-gate.mjs 增加 FOR UPDATE 静态检查",
    "expect": "yield(code reviewer approve率)↑，数据库并发与切槽缺陷前移至 specify/tier0"
  },
  {
    "date": "2026-12-26",
    "link": "pipeline",
    "problem": "W2b2-01 单切片膨胀至 67 文件/31,153 行（ReadSideProjectionSpec 11,280 行），致使 --tier1 每次 7.2 分钟、harden --tier2 达 45.0 分钟（抵消 W2b1-03 cycle↓ 预期）并触发 6 次 20 分钟 worker 超时(rc=124)",
    "fix": "在 .pipeline/prompts/slicer.md、AGENTS.md 与 scripts/scala-hygiene-gate.mjs 落地 R-27 切片与单 Spec(<=1,500 LOC) 预算，拆分 --tier1 快速单测与 --tier2 Testcontainers E2E",
    "expect": "cycle(min/rule)↓，worker 超时率↓"
  },
  {
    "date": "2026-12-26",
    "link": "gate",
    "problem": "W2b2-01 harden Att3 mutation_gate 跑 16.4 分钟后因 5 个写侧实体 2 行 tag 改动拖入 ControlPlaneActorSpec 触发 SLF4J BASELINE_FAIL 失败",
    "fix": "在 scripts/scala-mutation-gate.mjs 与 scripts/monarch-persistence-gate.sh 隔离 tag-only 跨聚合接线改动、过滤 SLF4J 初始化重放告警并输出精确 failure_kind=mutation_baseline_fail",
    "expect": "cycle(min/rule)↓，harden gate 一次通过率↑"
  },
  {
    "date": "2026-12-26",
    "link": "ledger",
    "problem": "W2b2-01 续跑会话(conv 21f08056)单次膨胀至 1.89M tok/23.8M cache 并触发 rc=3 崩溃与 943k tok 重复记账，且 6 次可见 REJECT 的 findings_count 均为 null（W2b2-00 a5cf536 记账预期未完全兑现）",
    "fix": "在 monarch_pipeline.py 限制续跑缓存上限自动新开会话、修复 rc=3 增量清零，并在 .pipeline/prompts/code_reviewer.md 强制输出结构化 FINDINGS_COUNT",
    "expect": "cost(tok/rule)↓，ledger 良率与单价指标可信度↑"
  }
]
```

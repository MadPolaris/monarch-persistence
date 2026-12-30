# Ring 5 Round Attribution & Harness Hardening Proposal — W2b4-05

- **Generated At**: 2026-12-30T08:14:16.134122+00:00
- **Profile**: `readside-backend`
- **Slice Base SHA**: `a055fcc`
- **Accumulated Cross-Stage Feedback Count**: 10
- **Status**: Awaiting Human Discussion & Tooling/Gate/Skill Sign-Off

---

# Ring 5 归因与工程基础设施演进报告 — `W2b4-05`（ReadSide & I-11 Spatial Conservation Glue 2）

> **基线范围**：`a055fcc` → `e75c717`（55 files changed, `+12,769 / -158` LOC；34 个生产文件、14 个测试文件、2 份 SQL 迁移、4 份门禁/文档文件）  
> **执行阶段**：`code` → `harden`（未执行 `specify`；`knowledge_base/monarch/slice_specs/wave_2b4` 零变更）  
> **端到端总耗时**：约 **8 小时 54 分钟（~534 min）**（首条失败前 `~23:16:42Z` → 终审通过 `08:11:01Z`，较 `W2b4-04` 的 `104.64m` 膨胀 **5.1×**）  
> **可见 Token 总账**：**4,839,095 tok**（因 `Slice Audit Telemetry` 尾部截断至 20,000 字符，不含 `code` Run 1 前半程的 Att 1–3 Worker 与 Att 2 Reviewer；可见段内 Reviewer 占比达 **63.5% / 3.07M tok**）

---

### 1. 本轮跨阶段反馈总账（Cross-Stage Feedback Ledger）

#### A. 跨阶段失败/驳回明细（共 10 条 Ledger 记录 + 2 条仅在 Audit Telemetry 暴露的异常）

| # | 时间 (UTC) | 阶段 | 轮次 / `run_id` | 来源 | 模型 | 耗时 / Token | 缺陷摘要（含截断披露） |
| :-: | :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| 1 | `12-29 23:41` | `code` | Run 1 Att 1 | `worker_timeout` (`rc=124`) | Gemini Neon (High) | `1,502.0s` (25.0m) / *(遥测截断)* | Worker 触达 25m 硬超时，跳过重门禁直接续跑 |
| 2 | `12-30 00:09` | `code` | Run 1 Att 2 | `reviewer_reject` (`7` findings) | Gemini Neon (High) | *(遥测截断)* | `ReadSideJsonCodecs` 放行非法 `resolution`/`i11Status`；`JdbcCustodyReadSideSchema` 对可空 `bound_area_id` 写 `""` 非 `NULL`；`ReadSideQueryHandler` 热查询调全表 `store.loadState()`；单测超长、`Xfer3` 越阶发故障、Test 3 遮蔽 Finding #1、缺大量负向探针 *(23,999→3,000 截断)* |
| 3 | `12-30 00:42` | `code` | Run 1 Att 3 | `reviewer_reject` (`5` findings) | Gemini Neon (High) | *(耗时截断)* / `469.4k` tok | `TransferReBatchReadSideValidator` 存在 `divertCount + 1L` 64 位溢出、未 trim 位置比较、缺 `ReBatchInitiated` 成员唯一性校验、`TransferReservationLostInTransit`/`TransferVerificationResolved` 读写漂移及 fail-open `reservationExpiresAtMillis.forall(...)`；缺真 Bootstrap I-11 Halt E2E 与 `departedAreaBatches` 清理断言 *(18,790→3,000 截断)* |
| 4 | `12-30 01:06` | `code` | Run 2 Att 1 (`005424Z_55415`) | `reviewer_reject` (`4` `code-defect`) | Gemini Neon (High) | `393.1s` / `472.7k` tok | 维度 2/3/5 缺陷（中段截断）+ `HostReadSideFolder.scala:349` 冗余 `ev.itemCount.exists(_ <= 0L)` 制造等价/不可达变异体 *(13,462→3,000 截断)* |
| *A* | `12-30 01:20` | `code` | Run 2 Att 2 (`005424Z_55415`) | **中段 `worker rc=3`** *(未入 Ledger)* | Gemini Neon (High) | `844.1s` (14.1m) / `283.3k` tok | 非冷启动（`844s > 90s`）`rc=3` 异常中断，迫使重跑并产生 1 次冗余 `297.6s` `--tier1`（`012521Z_3175`） |
| 5 | `12-30 01:44` | `code` | Run 4 Att 1 (`013116Z_84414`) | `reviewer_reject` (`4` code + `1` test-gap) | Gemini Neon (High) | `506.7s` / `584.0k` tok | 畸形 JSON 解码/脏 `Closed` 池/空白查询参数 `?param=%20%20` 放行、`SpatialConservationHelper` 负/零条目与 `Depositing` 交接错配、单测超长、`pollUntil` 用 `.fold(_ => false, ...)` 吞存储错误 *(19,248→3,000 截断；此后期中热补了 `R-38`)* |
| 6 | `12-30 02:27` | `code` | Run 5 Att 1 (`021539Z_92299`) | `reviewer_reject` (`2` `code-defect`) | Gemini Neon (High) | `444.8s` / `472.6k` tok | 维度 5 编解码缺陷（截断）+ `SpatialConservationHelper.matchesActiveWitnessDeposit` 对 `workOrderId`/`lotId` 使用 fail-open `Option.forall` 且空 `batchMembers` 走无校验 `else` 分支，导致错误工单/批次交接静默绕过 I-11 Halt *(10,953→3,000 截断)* |
| *B* | `12-30 03:03` | `harden` | Run 1 Att 0 (`025532Z_92299`) | `pre_gate_baseline` FAIL (`crap_scoverage_gate`) | Gate (`--tier2`) | `497.2s` (8.3m) | 在第 20/22 步因覆盖率/CRAP 提前退出，**未运行 `mutation_gate`**，导致后续 Harden Worker 盲打 |
| 7 | `12-30 03:33` | `harden` | Run 1 Att 1 (`025532Z_92299`) | `worker_timeout` (`rc=124`) | Gemini Neon (High) | `1,802.0s` (30.0m) / `473.1k` tok (`11.93M` cache) | Worker 触达 30m 硬超时 |
| 8 | `12-30 04:03` | `harden` | Run 1 Att 2 (`025532Z_92299`) | `worker_timeout` (`rc=124`) | Gemini Neon (High) | `1,802.0s` (30.0m) / `252.6k` tok (`6.69M` cache) | Worker 连续第二次触达 30m 硬超时（Att 3 耗 `21.8m` 完成；此后期中优化了 `scala-mutation-gate.mjs`） |
| 9 | `12-30 06:05` | `harden` | Run 2 Att 1 (`051803Z_64073`) | `gate_fail` (`mutation_gate`, 19 findings) | `handoff-existing` (`--tier2`) | `2,830.0s` (47.2m; 变异 `35.5m`) | 总击杀率 `93.66%` (`1,447/1,545`, `0` 编译错)，但 3 个轻改历史基础设施文件跌破 `R-35` `75%` 单文件底线：`JdbcReadSideStore` (`66.67%`), `MonarchJdbcProjection` (`72.22%`), `MonarchReadSideBootstrap` (`68.42%`) |
| 10 | `12-30 07:10` | `harden` | Run 2 Att 2 (`051803Z_64073`) | `reviewer_reject` (`4` `test-gap`) | Gemini Neon (High) | `401.5s` / `337.9k` tok | 放过非等价 `&& -> ||` 存活变异：`SpatialConservationHelper#39`（单维跨桶 64 位溢出在 `workOrders` 为空时被绕过）、`SpatialPoolStructuralChecks#10/#11`（全局池双上限被未同步的 `partitions`/`entries` 遮蔽）+ 2 项中段截断 *(9,514→3,000 截断)* |

#### B. 关键良率与耗时汇总

| 指标 | `W2b4-04` 基线 | `W2b4-05` 实测 | 变化与评价 |
| :--- | :---: | :---: | :--- |
| `code` Reviewer Approve 率 | `50.0%` (1/2) | **`16.7%` (1/6)** | 严重回退（5 轮 REJECT 共 23 项缺陷） |
| `harden` Reviewer Approve 率 | `100.0%` (1/1) | **`50.0%` (1/2)** | 回退（4 项 `&& -> ||` 存活变异漏网） |
| `--tier1` 一次通过率 / 均耗时 | `100%` (2/2, `4.74m`) | **`100%` (5/5 可见, `4.92m`)** | 保持稳定（`R-35` CCN 前移持续生效） |
| `--tier2` 基础设施 OOM (`tool_fault`) | `0` (2/2) | **`0` (4/4)** | 保持归零（`R-36` `-Xmx4G` 经受住 12.7k LOC 压力） |
| `--tier2` 单次全量耗时 | `15.7–16.4m` | **`42.4–47.2m`** (共耗 `140.4m`) | 膨胀 **2.8×**（1,545 变异体 across 34 文件） |
| Worker `rc=124` 超时次数 | `0` (0/3) | **`3` 次**（`harden` 超时率 `40%`，浪耗 `85.1m`） | 严重复发 |
| Harden 成功 Worker 均耗时 | `17.61m` | **`17.30m`** (`21.8m / 16.5m / 13.6m`) | 未兑现 `<= 5m` 目标 |
| 审查 Token 占比（可见段） | `52.6%` | **`63.5%`** (`3.07M / 4.84M`) | 未兑现 `<= 38%` 目标（复审仅降 `7.2%–10.8%`） |

---

### 2. 根因归因与穿透层诊断（Root-Cause Attribution & Escape Analysis）

#### 缺陷类 A：超大 Glue 切片（55 文件 / +12.7k LOC / 1,545 变异体）引发全链路雪崩
- **5-Why**：
  1. 为什么 `code` 驳回 5 轮、`harden` 超时 2 次、`--tier2` 耗 `140.4m`？因为单个切片同时塞入了 34 个事件适配器/校验器/折叠器、I-11 实时空间守恒、UX-1 债务偿还、PG16 DDL/Store、HTTP/SSE 查询与 10/10 TCK 接线。
  2. 为什么规划阶段没拦住这么大的切片？因为 `R-34` 仅以**锁定 TCK 数量（`<= 10`）**作为切片粒度红线；`W2b4-05` 只有 1 份新 `.ears`（48 条规则），在 TCK 维度上显得“很小”，实则承载了 34 个新事件扇入与 34 个生产文件。
  3. 为什么 `harden` Att 1/2 连续撞上 30m `rc=124`？因为面对 34 个文件且 `pre_gate_baseline` 未产出变异清单，Worker 试图在 30 分钟窗口内自行执行全量覆盖/变异摸排与多文件补测。
- **穿透层**：**(c) 工作流与切片规划缺口**（缺乏生产文件数 / 事件扇入 / 预估变异体三维预算）+ **(b) 门禁粒度缺口**（轻改历史大文件仍强制全文件变异）。

#### 缺陷类 B：ReadSide 边界与 34 事件折叠缺乏规约与 Tier-0 传感器（23 项 `code` 驳回主因）
- **5-Why**：
  1. 为什么 `Option.forall`（[SpatialConservationHelper.scala](file:///Users/zhongdj/Workspaces/mad-polaris/monarch-persistence/src/main/scala/net/imadz/monarch/persistence/readside/SpatialConservationHelper.scala) `matchesActiveWitnessDeposit`）、JDBC 可空列写 `""`（[JdbcCustodyReadSideSchema.scala](file:///Users/zhongdj/Workspaces/mad-polaris/monarch-persistence/src/main/scala/net/imadz/monarch/persistence/readside/JdbcCustodyReadSideSchema.scala)）、热查询全表 `store.loadState()`（[ReadSideQueryHandler.scala](file:///Users/zhongdj/Workspaces/mad-polaris/monarch-persistence/src/main/scala/net/imadz/monarch/persistence/readside/ReadSideQueryHandler.scala)）、空白 HTTP 过滤参数放行及 `TransferReBatchReadSideValidator` 溢出/漂移，全部逃过 `--tier0`/`--tier1` 直到人工/LLM 审查？
  2. 一方面，`W2b4-05` 复演了 `W2b4-04` 的 Glue-Slice 盲区——未走 `specify` 阶段，仅对纯 `SpatialConservationValidator` 有 1 份 EARS，34 个新事件折叠、JSON 编解码与 HTTP 查询边界全无 EARS/TCK 约束。
  3. 另一方面，Tier-0 静态门禁（[scala-hygiene-gate.mjs](file:///Users/zhongdj/Workspaces/mad-polaris/monarch-persistence/scripts/scala-hygiene-gate.mjs)）只拦截了 `R-17` 的 `state.<map>.get(k).exists(...)`，未覆盖等价的 fail-open `Option.forall`（`None.forall(...) == true`）、JDBC `Option.getOrElse("")`、热路径 `store.loadState()`；而且本轮期中热补的 `R-38` 传感器写死了 6 个类型名（`HYGIENE_RAW_CUSTODY_CODEC_FORMAT`）与 `ReadSideSpatial` 文件名前缀（`HYGIENE_POLL_SWALLOWED_STORE_ERROR`），无法泛化保护其他 ReadSide/实体模块。
- **穿透层**：**(a) 规约/形式化缺口**（Glue 切片未覆盖事件折叠与查询边界）+ **(b) 确定性门禁缺口**（缺 `Option.forall` / JDBC `""` / 热查询 `loadState()` 规则且 `R-38` 规则过窄）。

#### 缺陷类 C：多子句不变式与跨桶溢出的 `&& -> ||` 遮蔽型存活变异体逃过 `--tier2`
- **5-Why**：
  1. 为什么 [SpatialConservationHelper.scala](file:///Users/zhongdj/Workspaces/mad-polaris/monarch-persistence/src/main/scala/net/imadz/monarch/persistence/readside/SpatialConservationHelper.scala)（击杀率 `99.30%`，仅 1 个存活）与 [SpatialPoolStructuralChecks.scala](file:///Users/zhongdj/Workspaces/mad-polaris/monarch-persistence/src/main/scala/net/imadz/monarch/persistence/readside/SpatialPoolStructuralChecks.scala)（`94.38%`，5 个存活）已高分通过 `--tier2`，却仍被 `harden_reviewer` 揪出致命的 `&& -> ||` 漏洞（单维跨桶溢出绕过 I-11、全局双上限绕过）？
  2. 因为测试构造使用了**非自洽单字段拷贝**（`minOkPool.copy(reservedSlots = 1L)` 未同步更新 `partitions`/`entries`），导致前置子句 `poolPartitionsConsistent`/`entriesMatchCounters` 先报错，**遮蔽**了后置全局双上限子句 `#10/#11`。
  3. 而 [scala-mutation-gate.mjs](file:///Users/zhongdj/Workspaces/mad-polaris/monarch-persistence/scripts/scala-mutation-gate.mjs) 仅将 `nowMs < deadline` 与 `compareAndSet(false,true)` 标为 `[HIGH_RISK_NON_EQUIVALENT]`，未对核心不变式/校验器（`*Validator`/`*Checks`/`Spatial*`）中的 `BOOLEAN_CONNECTOR`（`&& -> ||`）存活变异做高危阻断。
- **穿透层**：**(b) 确定性门禁缺口**（不变式 `&& -> ||` 未纳高危阻断）+ **(c) 测试方法论缺口**（缺“自洽单子句隔离扰动”规范）。

#### 缺陷类 D：`pre_gate_baseline` 早退导致 3 处单文件变异底线延迟 4 小时才暴露
- **5-Why**：
  1. 为什么 `JdbcReadSideStore`（`66.67%`）、`MonarchJdbcProjection`（`72.22%`）、`MonarchReadSideBootstrap`（`68.42%`）在 `06:05Z`（进入 `harden` 3 小时后）才被 `mutation_gate` 首次发现？
  2. 因为 `03:03Z` 的 `pre_gate_baseline` 在第 20/22 步（`crap_scoverage_gate`）直接 fail-fast 退出，跳过 `mutation_gate`；Worker 经历了两次 30m 超时 + 1 次 21.8m 修复才终于跑通 CRAP 并第一次看到变异底线清单，随后又被迫多跑 2 次 `42.5m` 全量 `--tier2`（额外消耗 **~85m**）。
- **穿透层**：**(b) 门禁编排缺口**（baseline 模式未在测试通过时合并收集 CRAP + 变异底线）+ **(d) 上下文交接摩擦**（Harden Worker 无精确存活变异体列表而盲跑重命令）。

#### 缺陷类 E：`W2b4-04` 承诺的 3 项 Pipeline/Ledger/Reviewer 升级未实际生效
- **实证核对**：
  1. **Feedback Ledger 仍截断为 3,000 字符**：6 次 Reviewer REJECT 全部丢失中段 Findings，且 `### 1. File Audit Coverage Table` / `10-Dimension Attack Matrix Summary` 仍占用前导字符；`.pipeline/slices.json` 中 `round_feedback_count` 仍为 **`0`**（实际 10 条）。
  2. **增量复审未生效**：`code` Run 5 Att 2 仅复审 2 项修复却耗 `421.5k tok`（相对首审 `472.6k` 仅 `-10.8%`）；`harden` Att 3 仅复审 4 项 `test-gap` 仍耗 `313.5k tok`（仅 `-7.2%`），远未达 `-40%~50%` 目标。
  3. **中段 `rc=3` 无续跑 + Ring 5 遥测截断**：`code` Run 2 Att 2 在 `844.1s` 撞 `rc=3`（超出 `<90s` 冷启动自动重试阈值）导致整轮中止并多跑一次 `297.6s` `--tier1`；Ring 5 审计遥测按 20k 尾部截断，使 `code` Run 1 前半程账单不可见。
  - *(正向确认：`run_id` 在 `gate`/`worker`/`reviewer` 间已 100% 对齐，如 `20261230T021539Z_92299` 与 `20261230T051803Z_64073`。)*
- **穿透层**：**(c) Pipeline/Ledger 工程落盘缺口**（W2b4-04 复盘提案中仅 `run_id` 落地，其余 3 项未合入 `monarch_pipeline.py` 与 `.pipeline/prompts/`）。

---

### 3. 解决方案工具化 / 确定化 / 技能化 / 硬化提案（Concrete Ratchet Actions）

#### 3.1 编译器与形式验证硬化（Tooling / Formalism）
1. **多子句不变式“自洽单子句隔离”TCK 合成** — 目标：[lib/ears/](file:///Users/zhongdj/Workspaces/mad-polaris/metarch-truthsrc/lib/ears/) + `../metarch-truthsrc/test/` 回归探针
   - 当 EARS 规约中的 `WHEN`/`IF` 守卫包含 `>= 2` 个合取子句（如 `itemsWithinCap && slotsWithinCap`、`totalItemsValid && totalAmountValid`），`emit-tests` 除生成正向路径外，强制为每个子句生成独立负向 Contract 用例，要求其余子句保持自洽为真、仅破坏单个子句；确保 `&& -> ||` 变异体在 TCK 层即被 100% 击杀。
2. **ReadSide Glue 切片 P0 契约与审计/查询面双校验** — 目标：[verify-p0-contract.mjs](file:///Users/zhongdj/Workspaces/mad-polaris/monarch-persistence/scripts/verify-p0-contract.mjs) 与 [verify-slice-traceability.mjs](file:///Users/zhongdj/Workspaces/mad-polaris/knowledge_base/monarch/slice_specs/verify-slice-traceability.mjs)
   - 扫描新增 P0 事件注册（如 `CustodyReadSideConstants.AllSpecs`）：凡属 `Control`/含 `operatorId`+`reason` 字段的审计事件，自动核对读侧校验器中存在 `envelope.operatorId`/`reason` 1:1 校验引用；同时对新增 HTTP 查询端点校验其在 `ReadSideHttpRoutes` 统一走 `parseOptionalStrictQuery`（禁止裸 `.getQueryString` 吞空白）。

#### 3.2 确定性门禁硬化（Deterministic Gate）
1. **泛化 `R-38` 并新增 3 条 Tier-0 零容忍静态传感器** — 目标：[monarch-persistence-gate.sh](file:///Users/zhongdj/Workspaces/mad-polaris/monarch-persistence/scripts/monarch-persistence-gate.sh)、[scala-hygiene-gate.mjs](file:///Users/zhongdj/Workspaces/mad-polaris/monarch-persistence/scripts/scala-hygiene-gate.mjs)、[verify-scala-checks-probes.mjs](file:///Users/zhongdj/Workspaces/mad-polaris/monarch-persistence/scripts/verify-scala-checks-probes.mjs)
   - **泛化 `HYGIENE_RAW_CUSTODY_CODEC_FORMAT` → `HYGIENE_RAW_READSIDE_CODEC_FORMAT`**：覆盖 `readside/*JsonCodecs*.scala` 中全部持久化 `*View` / `*Row` / `*Summary` 类型（仅对显式声明的纯响应外层包装白名单放行）。
   - **泛化 `HYGIENE_POLL_SWALLOWED_STORE_ERROR`**：去掉 `rel.includes("ReadSideSpatial")` 文件名限制，扩展至全仓 `src/test/scala/**/*Spec.scala`。
   - **新增 `HYGIENE_FAIL_OPEN_OPTION_FORALL`**：在 `*Validator.scala`、`*Helper.scala`、`*Checks.scala` 中禁止对 `Option` 身份/期限字段（`workOrderId|lotId|processBatchId|areaId|equipmentId|.*ExpiresAtMillis`）调用 `.forall(`，强制改为 `.contains(...)` 或显式 `match`。
   - **新增 `HYGIENE_JDBC_OPTION_EMPTY_STRING`**：在 `Jdbc*Schema.scala` 中禁止 `setString(..., *.getOrElse(""))` 将可空 `Option` 列写入空串，强制使用 `setNull(idx, Types.VARCHAR)`。
   - **新增 `HYGIENE_READSIDE_HOT_QUERY_FULL_LOAD_STATE`**：在 `ReadSideQueryHandler.scala` 中禁止调用全表 `store.loadState()`（仅允许定向视图查询方法，避免每次 `/monitor/snapshot` 扫描 30 天时间线表）。
2. **不变式/校验器 `&& -> ||` 存活变异体升格为高危阻断** — 目标：[scala-mutation-gate.mjs](file:///Users/zhongdj/Workspaces/mad-polaris/monarch-persistence/scripts/scala-mutation-gate.mjs)
   - 将 `*Validator.scala`、`*Checks.scala`、`SpatialConservationHelper.scala` 中存活的 `[BOOLEAN_CONNECTOR] && -> ||` 变异体自动标注 `[HIGH_RISK_NON_EQUIVALENT]`，在 `--tier2` 启用 `--max-high-risk-survived 0`（直接堵住 `SpatialConservationHelper#39` 与 `SpatialPoolStructuralChecks#10/#11` 假绿）。
3. **`--tier2 --diagnostic-baseline` 合并诊断模式** — 目标：[monarch-persistence-gate.sh](file:///Users/zhongdj/Workspaces/mad-polaris/monarch-persistence/scripts/monarch-persistence-gate.sh)
   - `pre_gate_baseline` 在 `sbt test` 绿灯但 `crap_scoverage_gate` 未过时，不提前中断，而是继续执行变异门禁（或至少对本次变更文件跑完单文件底线摸排）并输出结构化 JSON（Uncovered Branches + Failing Floor Files + Surviving Mutants），让 `harden` Att 1 一次拿全所有缺陷清单。

#### 3.3 工作流与技能固化（Workflow / Skill）
1. **三维切片规模预算硬上限** — 目标：[SKILL.md](file:///Users/zhongdj/Workspaces/mad-polaris/.agents/skills/ub-mode-workflow/SKILL.md)、[AGENTS.md](file:///Users/zhongdj/Workspaces/mad-polaris/monarch-persistence/AGENTS.md)
   - 升级 `R-34` 切片粒度规则为三维硬上限：**`<= 10` 锁定 TCK 且 `<= 12` 生产文件 且预估变异体 `<= 600`**。
   - 凡事件扇入 `> 15` 的 ReadSide Glue 切片，强制拆分为两片：
     - **Sub-slice A（纯域投影层）**：Direct Event ADT 接线 + Validator/Folder + 实时不变式校验 + 锁定 Contract TCK（无 Docker/JDBC/HTTP，单次 `--tier2 <= 12m`）；
     - **Sub-slice B（持久化与观测面）**：PG16 DDL + JDBC Schema/Store + REST/SSE 查询 + PG16 E2E。
2. **彻底落地 `W2b4-04` 遗留的 Pipeline/Ledger/Reviewer 工程项** — 目标：`monarch_pipeline.py`、`.pipeline/prompts/{code_reviewer.md,harden_reviewer.md,harden.md}`
   - **增量复审（Attempt >= 2）**：在 `monarch_pipeline.py` 为复审注入 `git diff <prev_attempt_sha>..HEAD` + 上轮 `Findings` 列表，并在 `code_reviewer.md`/`harden_reviewer.md` 明确指示仅核验受影响文件与回归边界、禁重读未改动的 PASS 大文件。
   - **结构化 Feedback Ledger + `round_feedback_count` + 预聚合遥测**：剥离 `File Audit Coverage Table` / `10-Dimension Attack Matrix Summary`，按 `### Findings` 提取并扩容至 `10,000` 字符；修复 `slices.json` 的 `round_feedback_count` 写入；向 Ring 5 注入全轮预聚合统计 JSON（总耗时、各阶段/环节 Token、Approve 率、超时数），再附最近原始日志。
   - **Harden Worker 禁跑重门禁 + 中段 `rc=3` 续跑**：在 `harden.md` 硬禁执行 `--tier2` 或不带 `--targets <SingleFile>` 的变异命令；对 `rc=3`（即使耗时 `> 90s`）若工作区存在已落盘编辑，支持 1 次免丢弃重入验证或直接衔接 `--tier1` 而非整轮重来。

#### 3.4 永久反例登记（Guardrail Ratchet — 新增 `R-39`）
> 注：`R-38` 已于 `W2b4-05` 期中写入 [AGENTS.md](file:///Users/zhongdj/Workspaces/mad-polaris/monarch-persistence/AGENTS.md) 与 [monarch_guardrails_catalog.md](file:///Users/zhongdj/Workspaces/mad-polaris/.agents/skills/ub-mode-workflow/references/monarch_guardrails_catalog.md)，以下为下一编号 **`R-39`** 提案：

- **`AGENTS.md` 精简条目（1 行，保持总行数 <= 150）**：
  - **`R-39`（禁 `Option.forall` 放行/JDBC 空串/热查询全表读、不变式 `&&->||` 自洽隔离与三维切片上限）**：校验器禁对 `Option` 身份/期限用 `.forall(`（改 `.contains`/`match`，`HYGIENE_FAIL_OPEN_OPTION_FORALL`）；JDBC 可空列禁写 `""`（改 `setNull`，`HYGIENE_JDBC_OPTION_EMPTY_STRING`），热查询禁 `store.loadState()`（`HYGIENE_READSIDE_HOT_QUERY_FULL_LOAD_STATE`）并泛化 `R-38` 至全量 `*View/*Row` 与 `*Spec.scala`；多子句不变式配自洽单子句隔离探针且 `*Validator/*Checks/Spatial*` 的 `&& -> ||` 存活变异归高危阻断；单切片严控 `<= 10` TCK 且 `<= 12` 生产文件 / `<= 600` 预估变异体（事件扇入 `> 15` 的 ReadSide Glue 拆为纯投影与 JDBC/HTTP 双子切片）。
- **`monarch_guardrails_catalog.md` 完整行**：
  - **`R-39`** | **Fail-open `Option.forall` 交接绕过、JDBC 可空列写 `""`、热查询扫 30 天时间线、非自洽遮蔽放过 `&& -> ||` 存活变异及 55 文件超大 Glue 切片雪崩（Wave 2b4 `W2b4-05`）**：`SpatialConservationHelper.matchesActiveWitnessDeposit` 用 `Option.forall` 放行 `None` 致错误 `(workOrderId, lotId)` 抑制 I-11 Halt；`JdbcCustodyReadSideSchema` 将 `None` 写成 `""`；`ReadSideQueryHandler` 每次 `/monitor/snapshot` 调 `store.loadState()` 加载全量时间线；`minOkPool.copy(reservedSlots = 1L)` 未同步 `partitions`/`entries` 遮蔽全局双上限 `&& -> ||` 存活变异；单切片 55 文件/1,545 变异体引发 5 次 code REJECT、3 次 `rc=124` 超时与 8.9h 总耗时。 | Tier-0 零容忍拦截 `HYGIENE_FAIL_OPEN_OPTION_FORALL`、`HYGIENE_JDBC_OPTION_EMPTY_STRING`、`HYGIENE_READSIDE_HOT_QUERY_FULL_LOAD_STATE` 并泛化 `R-38` 覆盖全量 `*View/*Row` 编解码与全仓 `*Spec.scala`；`scala-mutation-gate.mjs` 将 `*Validator/*Checks/Spatial*` 中的 `&& -> ||` 存活变异标为 `[HIGH_RISK_NON_EQUIVALENT]` 并在 `--tier2` 阻断；多子句不变式测试必须保持其余子句自洽、单点破坏目标子句；单切片强制 `<= 10` TCK 且 `<= 12` 生产文件 / `<= 600` 预估变异体，事件扇入 `> 15` 的 ReadSide Glue 拆为“纯 Fold+不变式+TCK”与“PG16/JDBC+HTTP/SSE”双子切片。

---

### 4. 效能与模型配比优化建议（Efficiency & Model Routing）

1. **首要杠杆：切小切片而非盲目加大超时**
   - 本轮 `harden` 耗用 **315.5m**，其中 `--tier2` 门禁独占 **140.4m（44.5%）**，2 次 30m 超时占 **60.1m（19.0%）**。若将 `W2b4-05` 按三维预算拆为 2 个子切片（每片 `<= 12` 生产文件 / `~500–600` 变异体），单次 `--tier2` 将由 `42–47m` 降至 **`<= 14m`**，Worker 无需触碰 30m 超时天花板。
2. **变异门禁二次提速空间（面向大变更集）**
   - 本轮期中在 [scala-mutation-gate.mjs](file:///Users/zhongdj/Workspaces/mad-polaris/monarch-persistence/scripts/scala-mutation-gate.mjs) 引入的无损短回路 + 历史杀手套件排序已将 1,545 变异体压至 `35.5m`（`~1.38s/mutant`）。下一步可对 **`harden` Att >= 2 的迭代门禁**引入**两段式验证**：先仅对 `prev_attempt_sha..HEAD` 仍未达标/有改动的文件重跑变异（~3–6m），待全部单文件达标且高危存活归零后，再由终态 `--tier2` 做一次全切片确认，直接砍掉中间轮次的 `42m` 等待。
3. **模型阶梯与复审路由**
   - 全轮全部 16+ 次 Worker/Reviewer 调用均使用 **Gemini Neon (High)**，仅可见审查就烧掉 **3.07M tok（63.5%）**。建议：
     - **首审（Att 1）** 维持高推理档位（Gemini Neon High），发挥其跨文件深挖能力（本轮确实捕获了 `Option.forall` 与 `&& -> ||` 重大隐患）；
     - **复审（Att >= 2）** 在开启**增量 diff + 上轮 Findings 裁剪**后，可保持高质量同时把单次复审由 `313k–421k tok` 压至 **`<= 180k tok`**；对 `0-finding` 候选复审（如仅补单测杀变异的 `harden` Att 3）试点降至中等推理档位（Gemini Neon Medium），预计再省 `35%` 成本。
   - **修复 `--tier1` 测试作用域冗余**：本轮 `code` Run 3（`012521Z_3175`）与 Run 4（`013116Z_84414`）在无任何代码变更情况下连续跑了两次完全相同的 `297.5s` `--tier1`。应在 `monarch_pipeline.py` 增加基于 `(HEAD_sha, git_diff_hash, gate_cmd)` 的短期门禁结果缓存，避免人工重启重复烧 `5m`。

---

### 5. 待人类参与讨论与拍板议题（Human Discussion Agenda）

1. **切片拆分红线拍板（三维预算）**：是否批准将 `SKILL.md` / `AGENTS.md` 中的切片上限由单一 `<= 10 TCK` 升级为 **`<= 10 TCK` + `<= 12` 生产文件 + `<= 600` 预估变异体**，并要求后续大型 Glue/前端集成切片（如 `W2b4-06` 等）拆分为“纯领域/状态机”与“适配/E2E”双子切片？
2. **`--tier2` 高危存活变异体阻断策略**：是否批准在 `scala-mutation-gate.mjs` 中将 `*Validator`/`*Checks`/`Spatial*` 里的存活 `BOOLEAN_CONNECTOR`（`&& -> ||`）升级为 `[HIGH_RISK_NON_EQUIVALENT]` 并默认 `--max-high-risk-survived 0`（可能导致极少数等价合取需重构消除冗余条件，如本轮 `HostReadSideFolder.scala:349`）？
3. **历史轻改文件的单文件变异底线处理**：当切片仅修改某个历史基础设施文件 6–60 行（如 `MonarchReadSideBootstrap.scala` +6 行）却触发整文件 `75%` 底线失败时，应坚持**顺手还清整文件测试债**（当前策略，质量最高但放大波次耗时），还是改用 **`--diagnostic-baseline` 提前在 `t=0` 暴露债务**并保持整文件 `75%` 不松口？（推荐后者：不降质量底线，但提前 4 小时暴露）。
4. **`W2b4-04` 遗留 Pipeline 债务优先清零**：`W2b4-04` 提出但本轮仍未生效的 3 项核心机制（Feedback Ledger 去表保正文 + `round_feedback_count` 修复、Attempt >= 2 增量复审裁剪、`pre_gate_baseline` 合并诊断），是否在执行 `python3 monarch_pipeline.py approve W2b4-05` 之后、启动 `W2b4-06` 之前一次性落地并加单元测试锁死？

---

### 6. Dashboard 持续改进时间线标准产出（`improvements_entries`）

```json improvements_entries
[
  {
    "date": "2026-12-30",
    "link": "specifier",
    "problem": "回填 W2b4-04 specifier 改进未兑现且暴露切片超载：W2b4-05 跳过 specify 仅靠 1 份既有 I-11 EARS 却单批捆绑 55 文件(+12,769 LOC、34 事件、1,545 变异体)，致 code 阶段 5 次 REJECT 共 23 项缺陷(approve 率由 50.0% 跌至 16.7%)、3 次 worker rc=124 超时与 ~8.9h 总耗时",
    "fix": "在 ../.agents/skills/ub-mode-workflow/SKILL.md 与 AGENTS.md 确立三维切片预算上限(<=10 TCK 且 <=12 生产文件 / <=600 预估变异体，事件扇入 >15 的 ReadSide Glue 拆为纯 Fold+I-11 与 PG16/HTTP 双子切片)，并在 scripts/verify-p0-contract.mjs 强制新增事件/查询面补齐增量规约与审计校验登记(R-39)",
    "expect": "yield(code reviewer approve率)↑（由 16.7% 恢复至 >=50%），cycle(min/rule)↓（--tier2 由 42-47m 降至 <=15m），worker rc=124 超时率归零"
  },
  {
    "date": "2026-12-30",
    "link": "gate",
    "problem": "回填 W2b4-04 门禁硬化：--tier1 维持 100%(5/5, 均 4.92m)、Scoverage OOM 归零(4/4 --tier2) 且 R-35 单文件底线拦截 3 处低击杀文件(66.7%-72.2%)已兑现；新暴露 W2b4-05 code 5 轮 REJECT 中 Option.forall 放行(SpatialConservationHelper)、JDBC 可空列写空串 \"\"、热查询全表 loadState() 逃逸 Tier-0，且期中新增的 R-38 两个传感器范围过窄(仅硬编码 6 类型与 ReadSideSpatial 文件名)",
    "fix": "在 scripts/scala-hygiene-gate.mjs 与 scripts/verify-scala-checks-probes.mjs 泛化 R-38 传感器至全量 *View/*Row 编解码与全仓 *Spec.scala，并新增零容忍规则 HYGIENE_FAIL_OPEN_OPTION_FORALL、HYGIENE_JDBC_OPTION_EMPTY_STRING 与 HYGIENE_READSIDE_HOT_QUERY_FULL_LOAD_STATE，登记 R-39",
    "expect": "yield(code reviewer approve率)↑，将 ReadSide 边界与 fail-open code-defect 前置至 <1s Tier-0 拦截，cost(tok/rule)↓"
  },
  {
    "date": "2026-12-30",
    "link": "gate",
    "problem": "W2b4-05 harden Att2 通过 --tier2(总击杀率 93.66%、单文件 94.38%-99.30%)后仍因 SpatialConservationHelper#39 与 SpatialPoolStructuralChecks#10/#11 等 4 项非等价 && -> || 存活变异被 harden reviewer REJECT(approve 率由 100% 降至 50.0%)，触发额外 42.6m --tier2 重跑与 467k tok 返工",
    "fix": "在 scripts/scala-mutation-gate.mjs 将 *Validator/*Checks/Spatial* 中的存活 BOOLEAN_CONNECTOR(&& -> ||) 标为 [HIGH_RISK_NON_EQUIVALENT] 并在 --tier2 启用 --max-high-risk-survived 0，同时在 ../metarch-truthsrc/lib/ears/ 与 ../.agents/skills/ub-mode-workflow/SKILL.md 增加多子句自洽隔离负向探针规范(R-39)",
    "expect": "yield(harden reviewer approve率)↑（恢复至 >=85%），消除单维溢出与双上限遮蔽变异引发的二次 --tier2 浪费，cycle(min/rule)↓"
  },
  {
    "date": "2026-12-30",
    "link": "pipeline",
    "problem": "回填 W2b4-04 pipeline 改进未兑现：W2b4-05 复发 3 次 worker rc=124 超时(code Att1 25m + harden Att1/2 各 30m, 浪耗 85.1m)，harden 成功 worker 均耗仍达 17.3m(未达 <=5m 目标)，且 pre_gate_baseline 在 crap_scoverage_gate 提前退出致 3 个单文件变异底线延迟 4h 才暴露、code Run2 Att2 在 844.1s 遇中段 rc=3 未自动续跑并触发重复 297.6s --tier1",
    "fix": "在 scripts/monarch-persistence-gate.sh 增加 --diagnostic-baseline 在测试绿灯时一并输出覆盖缺口与变异底线清单，在 monarch_pipeline.py 为 harden worker 注入精确存活变异命令、增加门禁同 diff 缓存与中段 rc=3 续跑，并在 .pipeline/prompts/harden.md 硬禁 worker 内跑全量 --tier2",
    "expect": "cycle(min/rule)↓（harden worker 压至 <=6m、消除 60m+ 超时与 4h 延迟发现），端到端无人值守率↑"
  },
  {
    "date": "2026-12-30",
    "link": "reviewer",
    "problem": "回填 W2b4-04 审查优化未兑现：W2b4-05 可见审查 token 占比由 52.6% 反升至 63.5%(3.07M/4.84M tok)，且 code Run5 Att2 仅复审 2 项缺陷仍耗 421.5k tok(仅较首审降 10.8%)、harden Att3 复审 4 项 test-gap 仍耗 313.5k tok(仅降 7.2%)，远未达复审降 40%-50% 目标",
    "fix": "在 monarch_pipeline.py 与 .pipeline/prompts/code_reviewer.md、harden_reviewer.md 实装 attempt>=2 增量复审上下文裁剪(仅注入前轮 Findings 与前次提交到 HEAD 的增量 diff，禁止重读未改动的 PASS 大文件)",
    "expect": "cost(tok/rule)↓（复审单次 token 下降 40%-50%，审查总占比压至 <=40%），同时保持 yield 稳定"
  },
  {
    "date": "2026-12-30",
    "link": "ledger",
    "problem": "回填 W2b4-04 ledger 修复部分未兑现：gate/worker/reviewer 的 run_id 对齐已 100% 兑现，但全部 6 次 reviewer REJECT 在 Feedback Ledger 仍被截断为 3,000 字符并保留覆盖表头致中段 Findings 丢失，slices.json 的 round_feedback_count 仍停在 0(实际 10 条)，且 Ring 5 审计遥测 20k 尾部截断丢失 code Run1 前半程 token 账单",
    "fix": "在 monarch_pipeline.py 实装结构化 Finding 段落提取(剥离覆盖表与矩阵摘要、保留全部 Findings 至 10,000 字符)、修复 round_feedback_count 持久化累加，并在 Ring 5 提示注入前预聚合全轮 stage/phase token 与耗时汇总表",
    "expect": "Ring 5 缺陷原文与全轮指标覆盖率达 100%，自动化复盘与看板统计零失真"
  }
]
```

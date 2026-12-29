# Ring 5 Round Attribution & Harness Hardening Proposal — W2b4-01

- **Generated At**: 2026-12-29T11:37:47.322286+00:00
- **Profile**: `scala-persistence`
- **Slice Base SHA**: `e1813ce`
- **Accumulated Cross-Stage Feedback Count**: 6
- **Status**: Awaiting Human Discussion & Tooling/Gate/Skill Sign-Off

---

# Ring 5 归因与 Harness 演进分析报告 — `W2b4-01`（`CustodyPool` & `BatchDispatchComparator`）

> **切片范围**：`e1813ce` → `ff972fc`（19 files, `+8,652 / -6` LOC；12 个生产文件 `3,382` LOC，全部 `<= 539` LOC；6 个测试文件 `5,225` LOC，全部 `<= 1,321` LOC；15 份锁定 `*EarsContractSpec.scala` 100% 接入 `CustodyPool` 实 Actor + `PersistenceTestKit`）。  
> **执行阶段**：本切片仅执行 `code` → `harden`（`specify` 已在前置切片 `W2b4-00` 冻结），全流程总活跃耗时 **`191.47 min`（`11,488.1s`）**，总消耗 **`3.60M` non-cache tokens** + **`46.04M` cache-read tokens**。

---

### 1. 本轮跨阶段反馈总账（Cross-Stage Feedback Ledger）

#### 1.1 全量失败、超时与驳回明细

| 阶段 | Run / Attempt | 触发源（Source） | 模型 | 耗时 | 记账缺陷数 / 实际缺陷数 | 缺陷摘要与关键证据 |
| :--- | :---: | :--- | :--- | :---: | :---: | :--- |
| `specify` | —（`W2b4-00`） | 无本轮记录 | — | — | `0` | 本切片直接承接 `W2b4-00` 产出的 15 份 `wave_2b4/custody_pool_*.ears` 与 `monarch_statecharts.json` |
| `code` | Run1 / Att 1 | `worker_timeout` (`rc=124`) | `gemini-4-neon-high` | `1202.0s` (`20.0m`) | — | 首次从零编写 19 文件 / 8.6k LOC 触发 1200s 硬超时（`623k tok`, `12.58M cache`），跳过门禁直接进 Att 2 |
| `code` | Run1 / Att 2 | `reviewer_reject` | `gemini-4-neon-high` | `213.5s` (`3.6m`) | 记账 `13` / 实际 **`6`** (`code-defect: 6`) | ① `CustodyPoolCommandLogic` 64 位 `Long` 溢出绕过全局/分区容量上限且 `leaseTtlMillis` 溢出致 Actor 毒丸死循环；② 过期定时器竞态误杀新活定时器；③ 跨槽 ID 冲突；④ Statechart `derivedFields` 矛盾；⑤⑥ `CustodyDwellAlertEscalatedPO` 复用 `dwellFromCode` 误放 `None(1)`、`stateFromProto` 在 `PhaseUninitialized` 静默忽略脏集合/审计 |
| `code` | Run1 / Att 3 | `worker_timeout` (`rc=124`) *(未记入 Ledger)* | `gemini-4-neon-high` | `1202.0s` (`20.0m`) | — | 修复 6 项缺陷期间再次触发 1200s 硬超时；但末次尝试**未记录 `worker_timeout` 且未跳过门禁**，直接跑完 `--tier1`（`273.7s`）与 Reviewer |
| `code` | Run1 / Att 3 | `reviewer_reject` | `gemini-4-neon-high` | `344.4s` (`5.7m`) | `3` (`code-defect: 2, test-gap: 1`) | ①② 2 处代码缺陷；③ 缺少 `autoArmTimers = true` 真实崩溃恢复自动触发 `CustodyReservationExpired` + `CustodyDwellAlertEscalated` 测试、`CustodyPoolSerializerSpec` 缺 `dwellFromCode(0/99)` 与 `(None, Some(1L))` 负向用例、`CustodyPoolTckHarness.seedPool` 未为 `Occupied` 槽记录 `anyResId` 致静默回落 `"res-dup-fallback"` |
| `code` | Run2 / Att 1 | `reviewer_reject` *(无前置 worker 记录)* | `gemini-4-neon-high` | `350.8s` (`5.8m`) | `3` (`code-defect: 2, test-gap: 1`) | Run1 耗尽 3 次后于 29 分钟后新开 PID `81474` 直跑 `--tier1`+审查；检出 `BatchDispatchComparator.validateAll` 静默接受空白 `ProcessBatchId("   ")` 并将其排在合法批次前（`LhsFirst`）等 3 项问题 |
| `code` | Run2 / Att 2 | `reviewer_reject` | `gemini-4-neon-high` | `274.4s` (`4.6m`) | 记账 `9` / 实际 **`2`** (`code-defect: 2`) | ① `[P0]` `RenewReservation` 允许缩短租期并制造快照恢复毒丸；② `R-19` 回归：`MaterialCustodyEntry` / `CustodySlotRecord` 密封层次在 `CustodyPool.scala`（`reconcileSlotTimer`）与 `CustodyPoolLedger` 中出现 `case _ => ledger` / `case _ => false` / `case _ => ()` 静默兜底，绕过了 Tier-0 仅匹配 `Effect.none\|this\|state` 的窄正则 |
| `code` | Run2 / Att 3 | `APPROVE` | `gemini-4-neon-high` | `224.5s` (`3.7m`) | `0` | 第 5 次审查零缺陷通过（`--tier1` 5/5 全绿，均值 `4.64 min`） |
| `harden` | Att 0 | `pre_gate_baseline` (`rc=1`) | — | `436.4s` (`7.3m`) | `7` (`crap_scoverage_gate`) | `--tier2` 基线在 `crap_scoverage_gate` 报 7 项覆盖率/CRAP 缺口（属 `code->harden` 预期基线） |
| `harden` | Att 1 | `worker_timeout` (`rc=124`) | `gemini-4-neon-high` | `1202.0s` (`20.0m`) | — | 补写 1,321 行 `CustodyPoolRuntimeHardeningSpec` + 跑 `--tier2`（单次 14 分钟）超出 20 分钟硬超时（`306k tok`, `5.68M cache`） |
| `harden` | Att 2 | `APPROVE` | `gemini-4-neon-high` | `120.2s` (`2.0m`) | `0` | `--tier2`（`838.9s` = `14.0m`，21 步含 Scoverage/CRAP/MiMa/Mutation）一次全绿，Harden Reviewer 首轮零缺陷通过 |

#### 1.2 核心汇总指标
- **Reviewer 一次/累计通过率**：`code` 阶段 **`1/5`（`20.0%`）**（高于 `W2b2-01` 的 `7.1%`，但明显低于 `W2b3-01..03` 的 2 轮收敛）；`harden` 阶段 **`1/1`（`100.0%`）**；合计 **`2/6`（`33.3%`）**。
- **Worker 超时率（`rc=124`）**：**`3/7`（`42.9%`）**（`code` `2/5`、`harden` `1/2`）。
- **既有红线守门效果（正向验证）**：`R-10`（14/14 P0 1:1 对账）、`R-21..R-25`（零 `var`/Jackson/`Map[String,Any]`/业务词/未登记依赖、文件 LOC 全达标）、`R-27`（测试文件 `<= 1,500` LOC、`--tier2` 从 `45.0m` 降至 `14.0m`）、`R-31`（15/15 锁定 TCK 直查 `PersistenceTestKit` 真实 Journal 增量）均 **首轮零违例通过**。

---

### 2. 根因归因与穿透层诊断（Root-Cause Attribution & Escape Analysis）

本轮所有逃逸至对抗审查或触发超时的缺陷可收敛为 **6 类结构性根因**：

| 缺陷类别 | 5-Why 根因链 | 穿透层（Escape Layer） | 归因分类 |
| :--- | :--- | :--- | :---: |
| **D1. 64 位 `Long` 溢出与 `RenewReservation` 租期单调性毒丸**<br>（Run1 Att2 #1, Run2 Att2 #1） | 1) 容量上限与 TTL 使用裸 `Long` 加法 `used + delta <= cap` / `now + ttl`；2) 大数边界触发 64 位有符号回绕变负，绕过上限并使定时器/快照持久化非法时间戳；3) `RenewReservation` 未校验 `newExpiresAt >= currentExpiresAt && >= reservedAt`，导致重放快照时解码器拒绝加载形成永久毒丸；4) EARS/Z3 采用无界数学整数 `Int` 而非 `Int64`；5) 单元测试与 TCK 驱动均使用小数值哨兵（如 `10`/`1000L`），未施加 `Long.MaxValue` 边界探针。 | 穿透 `specify`（Z3 `Int` 理论盲区）→ 穿透 `--tier0`（`R-17` 仅禁 `math.max` 减法钳制，未扫描加法溢出）→ 穿透 `--tier1`（无溢出/单调性边界用例）→ 直到 LLM Reviewer 逐行审计才拦截。 | **(a) Spec/Formalism 缺口** + **(b) Deterministic Gate 缺口** |
| **D2. `R-19` 密封层次静默 `case _` 逃逸 Tier-0 门禁**<br>（Run2 Att2 #2） | 1) `CustodyPool.scala`（`reconcileSlotTimer`）与 `CustodyPoolLedger.scala` 在匹配密封层次 `MaterialCustodyEntry` / `CustodySlotRecord` 时写了 `case _ => ledger` / `case _ => false` / `case _ => ()`；2) 未来新增子类型将绕过 Scala `-Werror` 穷尽性检查；3) 规则 `R-19` 早已存在，但 Tier-0 正则**仅匹配** `case _ => (Effect.none\|this\|state)` 且作用域局限在 `*Actor/*Entity/*State`；4) 辅助模块与返回 `ledger`/`false`/`()` 的静默兜底完全透明穿过 `--tier0`。 | 穿透 `--tier0`（确定性门禁正则过窄、目标文件面不全）→ 逃逸至第 4 轮 LLM Reviewer。 | **(b) Deterministic Gate 缺口** |
| **D3. Protobuf 负向反序列化不对称（Fail-Open Replay）**<br>（Run1 Att2 #6, Run1 Att3 #3） | 1) `CustodyDwellAlertEscalatedPO.new_level` 语义上只允许 `{2=Warning, 3=Escalated}`，但解码复用全量 `dwellFromCode` 放行了 `1=None`；2) `stateFromProto` 仅对 `PhaseClosed` 强校空集合，漏检 `PhaseUninitialized` 中的脏槽位/分区上限/审计记录；3) `CustodyPoolSerializerSpec` 仅测合法非零往返（满足 `R-11`），漏测非法枚举码 `0/99/1` 与不对称配对 `Option` `(None, Some(1L))`。 | 穿透 `--tier0`（`R-11` 仅约束正向非零哨兵，`R-22` 仅核对注册）→ 穿透 `--tier1`（缺少负向序列化契约约束）→ 逃逸至 LLM Reviewer。 | **(b) Gate / Test-Contract 缺口** + **(c) Skill 缺口** |
| **D4. Statechart 首次落地的定时器恢复闭环与 TCK 驱动回退哨兵**<br>（Run1 Att2, Run1 Att3 #3） | 1) `W2b4-01` 是首个按 `Statechart-First Core/Shell persistAndReconcile` + `monarch_statecharts.json` 9 项纯 `derivedFields` 落地的聚合；2) 初始实现存在旧定时器误杀新活定时器、跨槽 ID 碰撞及 `derivedFields` 语义矛盾；3) 测试仅手工注入 `*TimerTick`，未在 `autoArmTimers = true` 下证明崩溃重启后自动触发租期过期与滞留告警；4) `CustodyPoolTckHarness.seedPool` 仅在 `Reserved` 分支记录 `anyResId`，导致 `Occupied`-only 场景静默回落假字符串 `"res-dup-fallback"`。 | 穿透 `--tier0`（`verify-slice-traceability.mjs` 仅验文件指纹与 Driver 接线，不检 `fallback` 假哨兵）→ 穿透 `--tier1`（手动 tick 掩盖了恢复重挂逻辑）。 | **(c) Skill / Exemplar 缺口** + **(b) Gate 缺口** |
| **D5. 纯 SPI 边界值对象空串逃逸**<br>（Run2 Att1 #1） | 1) `BatchDispatchComparator` 是纯排序 SPI 而非 ES 聚合，未纳入 EARS 实体信封预检（`R-26`）；2) `ProcessBatchId` 在 `monarch-core` 中仅包装 `String` 未做构造期非空约束，`validateAll` 校验了 `itemCount`/`priorityTier`/时间戳却漏校 `processBatchId.value.trim.nonEmpty`；3) 空白 ID `"   "` 按字典序排在合法批次前（`LhsFirst`）；4) 更值得注意的是该缺陷自 Att 1 即存在，却直到第 3 轮审查才暴露（**多轮审查挤牙膏效应**）。 | 穿透 `specify`（纯 SPI 未配非空 ID 规约）→ 穿透前 2 轮 LLM Reviewer（缺乏结构化边界检查清单）→ 第 3 轮才拦截。 | **(a) Spec 缺口** + **(d) Reviewer 覆盖漂移** |
| **D6. 切片体量 × 20 分钟超时 × 记账/超时回退管道失配**<br>（3/7 次 `rc=124`、`findings_count` 失真） | 1) 单切片承载 15 份 EARS、14 个 P0 事件、2 个 Protobuf 序列化器、9 个生产文件与 15 套 TCK 驱动（`8,652` LOC），首轮冷启动即超 20 分钟；2) `harden` 中 `--tier2` 单次需 `14.0 min`，20 分钟超时仅给 Worker 留出 **`6.0 min`** 编码空间，几乎必然超时；3) Worker 内部跑完 `--tier1`/`--tier2` 后，Pipeline 立即原样再跑一遍（`code` 仅 Pipeline 侧 `--tier1` 就重复耗去 `23.2 min`）；4) `audit.jsonl` 解析 `findings_count` 误把正文编号计入（`6->13`, `2->9`），且末次 `rc=124` 未记 `worker_timeout` 并放行半成品进门禁与审查（浪费 `618s` + `304k tok`）。 | Pipeline 编排与遥测层结构性设计缺陷。 | **(c) Workflow/Pipeline 缺口** + **(d) 超时/记账摩擦** |

---

### 3. 解决方案工具化 / 确定化 / 技能化 / 硬化提案（Concrete Ratchet Actions）

所有改进均严格锚定授权硬化目标，按“编译器 → 确定性门禁 → 工作流/技能 → 永久反例”四层推进：

#### 3.1 编译器与形式验证硬化（Tooling / Formalism）
- **目标 1**：[metarch-truthsrc/lib/ears/](file:///Users/zhongdj/Workspaces/mad-polaris/metarch-truthsrc/lib/ears/)
  1. **64 位整数边界与租期单调性规则（`EARS_INT64_OVERFLOW_GUARD` / `EARS_RENEWAL_MONOTONICITY`）**：
     - 对 EARS 守卫/后置条件中的 `x + y <= cap` / `now + ttl` 模式发出确定性诊断：要求关联维度在 `monarch_types.json` 声明 `maxBound`（或显式约束 `ttl <= maxLeaseTtl`）并在生成的锁定 `*EarsContractSpec.scala` 中自动追加 **1 组近 `Long.MaxValue` 边界溢出负向见证**。
     - 对命名或语义属于续期/延期的切片（`renew*` / `extend*`），在 SMT 检查中强制验证 `post(expiresAt) >= pre(expiresAt)` 且 `post(expiresAt) >= pre(createdAt/reservedAt)`（除非规则显式标注 `@allow-shorten`），堵死快照恢复毒丸。
     - 按 Ring 5 铁律在 `../metarch-truthsrc/test/` 补对应永久回归单测。
- **目标 2**：[verify-slice-traceability.mjs](file:///Users/zhongdj/Workspaces/mad-polaris/knowledge_base/monarch/slice_specs/verify-slice-traceability.mjs)
  2. **TCK Harness 假回退哨兵门禁（`TCK_HARNESS_DUMMY_FALLBACK`）**：
     - 扫描 `*ContractTckDriversSpec.scala` 与 `*TckHarness.scala`，禁止在见证构造逻辑中出现 `fallback` / `dummy-` / `placeholder` 字面量回退（拦截如 `anyResId.getOrElse("res-dup-fallback")` 这类掩盖状态注入漏配的静默降级），改为缺失必要前置种子时立即 `fail(...)`。

#### 3.2 确定性门禁硬化（Deterministic Gate）
- **目标 1**：[monarch-persistence-gate.sh](file:///Users/zhongdj/Workspaces/mad-polaris/monarch-persistence/scripts/monarch-persistence-gate.sh)（及同目录 Tier-0 卫生脚本 `scala-hygiene-gate.mjs`）
  1. **全面升级 `R-19` `v4-no-sealed-silent-wildcard`（堵死 D2 逃逸口）**：
     - 将扫描范围从 `*Actor/*Entity/*State` 扩展至 **全部 v0.4 `src/main/scala/` 生产文件**；
     - 将匹配模式从窄正则 `case _ => (Effect.none|this|state)` 升级为：**拦截所有 `case _ =>` 静默兜底**（仅放行显式匹配基础类型 `Int`/`Long`/`String`/`Throwable`/`Array[Byte]` 且附带标准注释 `// hygiene:primitive-wildcard` 的编解码/异常边界），彻底消除 `case _ => ledger` / `false` / `()` 逃逸。
  2. **新增 Tier-0 `v4-no-unchecked-long-capacity-add`（堵死 D1 逃逸口）**：
     - 静态扫描 v0.4 生产代码中的容量/金额/TTL 比较式（如 `\b(used|current|total|occupied|reserved|now|stored|expires)\w*\s*\+\s*\w*(Items|Amount|Ttl|Millis|Count|Slots)\b`），强制要求使用溢出安全减法形式（`delta <= cap - used`）或显式 `Math.addExact` / `BigInt` 辅助函数。
  3. **新增 Tier-0 `v4-serializer-negative-coverage` & `v4-auto-arm-timer-recovery-test`（堵死 D3/D4 逃逸口）**：
     - 凡新增 `*Serializer.scala` / `*StateSerializer.scala`，强制其配对 `*SerializerSpec.scala` 必须包含负向反序列化用例标记/断言（至少覆盖非法枚举码 `0`/`99`、受限子集枚举码拒绝、`Uninitialized`/`Closed` 非空状态拒绝与不对称 `Option` 字段拒绝）。
     - 凡 ES 实体使用 `TimerScheduler` + `autoArmTimers` 配置项，强制其测试套件至少包含 1 个 `autoArmTimers = true` 崩溃重启后自动触发定时事件的实测探针（禁止 100% 依赖手工注入 `*TimerTick`）。
- **目标 2**：[verify-p0-contract.mjs](file:///Users/zhongdj/Workspaces/mad-polaris/monarch-persistence/scripts/verify-p0-contract.mjs)
  4. **Protobuf 受限子集枚举与纯 SPI 边界对账**：
     - 校验 `.proto` 中带受限枚举值注释（如 `2 = Warning, 3 = Escalated`）的事件字段在对应 `*Serializer.scala` 中不得直接调用包含基准值（如 `1 = None`）的通用枚举解码器，防止反序列化静默降级状态。

#### 3.3 工作流与技能固化（Workflow / Skill）
- **目标 1**：[SKILL.md](file:///Users/zhongdj/Workspaces/mad-polaris/.agents/skills/ub-mode-workflow/SKILL.md) 与 [AGENTS.md](file:///Users/zhongdj/Workspaces/mad-polaris/monarch-persistence/AGENTS.md)
  1. **补齐 Statechart Core/Shell + Pure SPI 编码核查清单位移至 Step 2 前置自检**：
     - 强制 Coder 在提交前完成 5 项高发缺陷自检：① 64 位容量/金额/TTL 防溢出与续期单调性；② 所有密封层次 0 `case _`；③ Protobuf 负向解码对称性（子集枚举 + `Uninitialized`/`Closed` 空状态 + 配对 `Option`）；④ `autoArmTimers = true` 崩溃重启自动触发定时事件；⑤ 纯 SPI 入口对全部值对象 ID 强校 `.value.trim.nonEmpty`。
  2. **细化 `R-27` 切片预算**：新增 ES 聚合若锁定 TCK `>= 12` 份，优先按“① 聚合核心 + Protobuf + Serializer + SPI”与“② 全量 TCK 驱动 + 崩溃/定时器加固”拆分，或明确单切片 `<= 10` 份 TCK，避免单次 `code` Att 1 撞 1200s 墙。
- **目标 2（Pipeline / Prompt 联动建议，待人类拍板）**：`monarch_pipeline.py` 与 `.pipeline/prompts/{code_reviewer.md,harden.md}`
  3. **修复 `findings_count` 解析器**：只解析独立末行 `^FINDINGS_COUNT:\s*(\d+)$`（并与 `findings_by_origin` 计数交叉核对），根治 `6 -> 13` / `2 -> 9` 遥测失真。
  4. **统一 `rc=124` 超时回退策略**：任何 attempt（含末次）遇 `rc=124` 均须写入 `worker_timeout` 至 Feedback Ledger，禁止直接放行未完工产物进 `--tier1` + Reviewer 烧 token；改为触发受控续跑或立即以 `timeout_exhausted` 停报。
  5. **消除 `code_reviewer` 多轮“挤牙膏”**：在 `code_reviewer.md` 首轮审查增加强制 6 项固定对抗扫雷清单（64 位溢出 / 续期与恢复毒丸 / Protobuf 负向解码 / 密封 `case _` / 纯 SPI 空白 ID / `autoArmTimers` 恢复实测），力争将 `code` 审查收敛从 5 轮压回 2 轮以内。

#### 3.4 永久反例登记（Guardrail Ratchet）
- **目标文件**：[monarch_guardrails_catalog.md](file:///Users/zhongdj/Workspaces/mad-polaris/.agents/skills/ub-mode-workflow/references/monarch_guardrails_catalog.md) 与 [AGENTS.md](file:///Users/zhongdj/Workspaces/mad-polaris/monarch-persistence/AGENTS.md)
- **拟新增条目 `R-34`**：

| # | Counterexample (What Went Wrong) | Permanent Guardrail / Invariant |
| :-: | :--- | :--- |
| **R-34** | **64 位 `Long` 溢出/续期毒丸、Protobuf 负向解码漏检、窄 `case _` 门禁逃逸与纯 SPI 空白 ID（Wave 2b4 `W2b4-01`）**：`CustodyPoolCommandLogic` 裸 `Long` 加法溢出绕过容量上限且 `leaseTtlMillis` 与 `RenewReservation` 缩短租期制造恢复毒丸；`CustodyPoolSerializer` 对仅允许 `Warning\|Escalated` 的事件复用 `dwellFromCode` 放行 `None(1)` 且在 `PhaseUninitialized` 忽略脏状态；`BatchDispatchComparator` 接受空白 `ProcessBatchId("   ")` 并优先排序；`case _ => ledger`/`false`/`()` 绕过 Tier-0 仅匹配 `Effect.none\|this\|state` 的窄 `R-19` 正则；缺少 `autoArmTimers = true` 重启自动定时触发实测且 TCK Harness 曾以 `"res-dup-fallback"` 静默兜底。 | ① 容量/金额/TTL 比较与累加一律采用防溢出算术（`delta <= cap - used` 或 `Math.addExact` + 上界校验），续期命令须保 `expiresAt >= currentExpiresAt && >= reservedAt` 单调性；② Protobuf 反序列化须与前向状态机对称 fail-closed（专用子集枚举解码器、`Uninitialized`/`Closed` 禁非空集合/审计、配对 `Option` 同生共死），并在 `*SerializerSpec` 配齐负向测试（扩展 `R-11`）；③ 纯 SPI 须对所有值对象 ID 强校 `.value.trim.nonEmpty`；④ `v4-no-sealed-silent-wildcard` 覆盖全量 v0.4 生产文件并拦截一切领域/ADT `case _ =>`；⑤ 含 `TimerScheduler` 的 `persistAndReconcile` 实体必配 `autoArmTimers = true` 崩溃恢复实测，TCK Harness 禁 `fallback`/`dummy` 假哨兵。 |

- **`AGENTS.md` 浓缩一行版（守住 ≤ 150 行上限）**：
  > - **`R-34`（防溢出与续期单调、Protobuf 负向对称、全仓禁 `case _`、纯 SPI 非空 ID 与真定时恢复）**：容量/金额/TTL 一律防 64 位溢出（`delta <= cap - used`/`Math.addExact`）且续期保 `expiresAt` 单调不减；Protobuf 解码须用子集枚举解码器并在 `Uninitialized`/`Closed` 拒脏状态（配 `*SerializerSpec` 负向用例）；纯 SPI 拒空白值对象 ID；全仓 v0.4 生产代码禁领域 ADT `case _ =>`；`TimerScheduler` 实体必配 `autoArmTimers = true` 重启实测且 TCK Harness 禁 `fallback` 假哨兵。

---

### 4. 效能与模型配比优化建议（Efficiency & Model Routing）

#### 4.1 遥测成本与耗时拆解

| 阶段 / 角色 | 次数 | 活跃耗时 | 占比 | Non-Cache Tokens | Cache-Read Tokens | 关键诊断 |
| :--- | :---: | :---: | :---: | :---: | :---: | :--- |
| `code` Worker | 5（含 2 超时） | `85.00 min` | `44.4%` | `1,499,942` | `26,542,487` | 首轮 8.6k LOC 与 Att3 均撞 1200s 墙；修 2 缺陷仍耗 `12.6–18.0 min`（被内部重跑门禁拖慢） |
| `code` Gate (`--tier1`) | 5（5/5 绿） | `23.21 min` | `12.1%` | — | — | 单次稳定 `4.64 min`，与 Worker 内部自测高度重复 |
| `code` Reviewer | 5（1/5 过） | `23.46 min` | `12.3%` | `1,431,655` | `9,614,640` | 审查 Token 几乎与编码 Worker 持平（`1.43M` vs `1.50M`）！4 轮挤牙膏是最大 Token 漏斗 |
| `harden` Pre-Gate | 1（基线红） | `7.27 min` | `3.8%` | — | — | 在 `crap_scoverage_gate` 提前止损，耗时合理 |
| `harden` Worker | 2（含 1 超时） | `36.53 min` | `19.1%` | `512,359` | `8,936,457` | Att1 因在 20 分钟预算内塞入 14 分钟 `--tier2` 必然触发 `rc=124` |
| `harden` Gate (`--tier2`) | 1（1/1 绿） | `13.98 min` | `7.3%` | — | — | 较 `W2b2-01`（`45.0 min`）下降 **69%**，`R-27` 隔离生效 |
| `harden` Reviewer | 1（1/1 过） | `2.00 min` | `1.0%` | `155,140` | `944,777` | 一次通过，成本极低 |
| **合计（15 EARS）** | **13 LLM + 7 Gate** | **`191.47 min`** | **100%** | **`3,599,096`** | **`46,038,361`** | 单位成本：**`239.9k tok / EARS`**，**`12.76 min / EARS`** |

#### 4.2 具体调优建议
1. **解耦 Worker 内部验证与 Pipeline 全量门禁（预计立省 `35–45%` 耗时并清零 `harden` 超时）**：
   - **`code` Worker**：明确指令在迭代修复期仅跑 `--tier0`（`< 1s`）+ 聚焦 `sbt "testOnly *CustodyPoolSpec *BatchDispatchComparatorSpec"`，**禁止**在交棒前反复运行完整 `--tier1`（`4.6m`），将完整 `--tier1` 交给 Pipeline 门禁单次把关；若必须本地验 `--tier1`，由 Pipeline 校验 `HEAD` 与通过摘要避免紧接着二次重跑。
   - **`harden` Worker**：明确指令在 Worker 内仅跑定向 `coverage + scala-crap-gate.mjs` 或 `scala-mutation-gate.mjs --targets <failing-files>`（1–3 分钟），**严禁在 20 分钟 Worker 内全量执行 14 分钟的 `--tier2`**；同时将 `harden` Worker 硬超时从 `1200s` 提升至 `1800s`（或 `code` 大切片首轮提升至 `1500s`）。
2. **模型路由与审查分级（预计立省 `~30%` Token）**：
   - **`code` Reviewer 首轮强扫 + 复审降级**：首轮审查保持 `gemini-4-neon-high` 并加载上述 6 项固定对抗扫雷清单，把溢出/解码/通配符/空白 ID 一次性在 Att 1 全部揪出；当上轮 `findings_count <= 3` 且仅做定点修复时，复审（Verify-Fix Review）可由 `gemini-4-neon-high` 聚焦增量 diff（附带 `git diff <prev_review_sha>..HEAD`），或对 `harden` Reviewer（`W2b4-01` 仅耗时 `120s`、`0` 缺陷）试点中档模型验证是否保持 100% 召回。
   - **`code` Worker 修复小缺陷提速**：当仅修复 `<= 3` 项明确 Reviewer 缺陷（如 Run2 Att2/Att3）时，向 Worker 直接注入精确文件行号与最小测试命令，可将 `12.6–18.0 min` 修复耗时压至 `3–5 min`。
3. **切片粒度与 `--tck-scope` 治理**：
   - 当前 `--tck-scope WorkOrder,Lot,ControlPlane,CustodyPool` 在 Wave 2b4 分片期间属合理防回归配置（因 `W2b4-02` 尚未落地），但 `15` 份 TCK + `8,652` LOC 接近单次 Worker 20 分钟吞吐上限；建议后续 `W2b4-02`（`ReBatch` 等）若锁定 TCK `> 10` 份，拆分为“① 聚合核心 + Protobuf + 单元/序列化测试”与“② TCK 驱动 + 恢复/SPI 集成”两片，防止再次触发 `code` Att 1 `rc=124`。

---

### 5. 待人类参与讨论与拍板议题（Human Discussion Agenda）

在执行 `python3 monarch_pipeline.py approve W2b4-01` 之前，建议就以下 **4 项议题**拍板优先级：

1. **【P0 · 确定性门禁立即落地】是否立即在本轮后执行 `R-34` 门禁升级（特别是放宽 `v4-no-sealed-silent-wildcard` 覆盖全仓 v0.4 并拦截所有非原始类型 `case _ =>`）？**
   - 影响评估：全仓已有 v0.4 生产代码中对 `Int`/`String`/`Throwable` 的合法 `case _` 需标注 `// hygiene:primitive-wildcard` 或由 AST/类型启发式排除；投入小（~1h），可永久消灭 `R-19` 逃逸。
2. **【P0 · Pipeline 超时与重复门禁修复】`harden` Worker 20 分钟超时与 `14 min` `--tier2` 的结构性冲突，优先采用哪种方案？**
   - 方案 A（推荐）：修改 `harden.md` 提示词禁止 Worker 内跑全量 `--tier2`（改用定向 CRAP/Mutation 命令），同时将 `harden` 超时放宽至 `1800s`，并修复 `audit.jsonl` `findings_count` 解析与末次 `rc=124` 跳过门禁逻辑；
   - 方案 B：仅调高超时至 `2400s`（简单但不解决双重跑 `--tier2` 的时间浪费）。
3. **【P1 · 编译器侧 `Int64` 溢出与续期单调性规则】是否在 `metarch-truthsrc/lib/ears/` 立项新增溢出/单调性静态与 SMT 规则，还是先在 `monarch-persistence` Tier-0 用静态扫描 + `R-34` 模板覆盖？**
   - 权衡：先下沉 `monarch-persistence` Tier-0 可在进入 `W2b4-02` 前 30 分钟内生效；同步在 `metarch-truthsrc` 补齐 `EARS_RENEWAL_MONOTONICITY` 与边界溢出见证生成，可从 Ring 0 惠及所有下游仓库。
4. **【P1 · `W2b4-02` 切片体量预检】进入 `W2b4-02` 前，是否按 `<= 10` 份锁定 TCK 核查其工作量，避免重演 `W2b4-01` `code` Att 1 20 分钟冷启动超时与 5 轮审查？**

---

### 6. Dashboard 持续改进时间线标准产出（`improvements_entries`）

> 严格遵循 append-only、一问题一条、效果回填与精确 5 键 Schema（`date`/`link`/`problem`/`fix`/`expect`）：

```json improvements_entries
[
  {
    "date": "2026-12-29",
    "link": "gate",
    "problem": "W2b4-01 code Run2 Att2 REJECT 暴露 R-19 静态正则仅匹配 case _ => (Effect.none|this|state) 且限于 *Actor/*Entity/*State，放过了 CustodyPool.scala 与 CustodyPoolLedger.scala 中对密封层次的 case _ => ledger/false/() 兜底",
    "fix": "升级 scripts/monarch-persistence-gate.sh 与 scripts/scala-hygiene-gate.mjs 中的 v4-no-sealed-silent-wildcard 扫描全部 v0.4 生产文件并拦截一切领域 ADT 静默 case _ =>，登记 R-34",
    "expect": "yield(code reviewer approve率)↑，密封层次穷尽性缺陷在 Tier-0 100% 拦截不再逃逸至 LLM 审查"
  },
  {
    "date": "2026-12-29",
    "link": "gate",
    "problem": "W2b4-01 code Run1 Att2 与 Run2 Att2 两次 P0 REJECT 暴露 64 位 Long 容量/TTL 加法溢出绕过上限与 RenewReservation 缩短租期造成快照恢复毒丸，穿透了使用无界 Int 的 Z3/EARS 与 --tier0",
    "fix": "在 scripts/monarch-persistence-gate.sh 增加 v4-no-unchecked-long-capacity-add 静态门禁，在 ../metarch-truthsrc/lib/ears/ 补充续期单调性检查与 Int64 边界见证，并在 AGENTS.md/monarch_guardrails_catalog.md 固化 R-34",
    "expect": "yield(code reviewer approve率)↑，消除 64 位溢出与恢复毒丸类 P0 返工"
  },
  {
    "date": "2026-12-29",
    "link": "reviewer",
    "problem": "W2b4-01 code reviewer approve 率 1/5(20.0%)，虽高于 W2b2-01(7.1%) 但显著低于 W2b3(~50%)，14 项缺陷（含 Protobuf 子集枚举/Uninitialized 负向漏检、纯 SPI 空白 ProcessBatchId、缺 autoArmTimers=true 恢复实测）分 4 轮挤牙膏式暴露耗去 1.43M 审查 tok",
    "fix": "在 scripts/monarch-persistence-gate.sh 与 verify-slice-traceability.mjs 补充 Protobuf 负向测试、autoArmTimers 恢复实测与 TCK Harness 禁 fallback 哨兵校验，并在 ../agents/skills/ub-mode-workflow/SKILL.md 与 .pipeline/prompts/code_reviewer.md 固化 6 项首轮对抗扫雷清单",
    "expect": "yield(code reviewer approve率)↑（向 >=50% 收敛），cost(tok/rule)↓"
  },
  {
    "date": "2026-12-29",
    "link": "pipeline",
    "problem": "回填 W2b2-01 R-27 预期：W2b4-01 --tier2 耗时由 45.0 降至 14.0 分钟(-69%)、--tier1 由 7.2 降至 4.6 分钟(-36%) 已兑现，但 worker 超时率仍高达 3/7(42.9% rc=124)，因 15-TCK/8.6k-LOC 切片与 14 分钟 --tier2 塞入 20 分钟 worker 仅余 6 分钟编码空间",
    "fix": "在 .pipeline/prompts/harden.md 与 monarch_pipeline.py 禁止 worker 内全量跑 --tier2（改为定向 CRAP/Mutation 命令）并将 harden 超时提至 1800s，同时在 AGENTS.md 细化单切片 <=10 TCK 粒度上限",
    "expect": "cycle(min/rule)↓（消除双跑门禁与 42.9% rc=124 超时重做），worker 超时率↓"
  },
  {
    "date": "2026-12-29",
    "link": "ledger",
    "problem": "回填 W2b2-01 ledger 修复：续跑缓存雪球已止住（峰值 23.8M→12.58M、0 次 rc=3），但 W2b4-01 audit.jsonl 仍将 code Run1 Att2 FINDINGS_COUNT:6 误记为 13、Run2 Att2 FINDINGS_COUNT:2 误记为 9，且 Run1 Att3 rc=124 漏记 worker_timeout 并放行进门禁/审查浪费 618s 与 304k tok",
    "fix": "修复 monarch_pipeline.py 严格按独立行 ^FINDINGS_COUNT:\\s*(\\d+)$ 解析并与 findings_by_origin 对账，统一所有 attempt（含末次）的 rc=124 均写入 worker_timeout 并跳过半成品门禁/审查",
    "expect": "ledger 良率与缺陷密度指标可信度↑，cost(tok/rule)↓（消除超时半成品无效审查浪费）"
  }
]
```

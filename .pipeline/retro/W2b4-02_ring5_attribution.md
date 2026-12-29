# Ring 5 Round Attribution & Harness Hardening Proposal — W2b4-02

- **Generated At**: 2026-12-29T15:51:10.698319+00:00
- **Profile**: `scala-persistence`
- **Slice Base SHA**: `d43ecb7`
- **Accumulated Cross-Stage Feedback Count**: 4
- **Status**: Awaiting Human Discussion & Tooling/Gate/Skill Sign-Off

---

# Ring 5 归因与 Harness 演进分析报告 — `W2b4-02`（`DeliveryTransfer` L1 在途保管 ES 聚合）

- **切片范围**：`W2b4-02`（`d43ecb7..2776ee3`，16 文件，`+6,862 / -6` 行；13 份锁定 EARS / Contract TCK；12 条 P0 事件 rows 80–91；生产 10 文件全 `<= 527` LOC，测试 5 文件全 `<= 1,163` LOC）
- **阶段覆盖**：`specify` 已于 Wave 2b4 前置规约切片锁定（本轮 `knowledge_base/monarch/slice_specs/wave_2b4` 零未提交漂移）；本轮执行 `code`（Run 1 + Run 2）与 `harden`
- **关键遥测总览**：活跃总耗时 **`151.77 min`**（`9,106s`，另含 `rc=3` 后人工重启等待 ~68 min）｜总 Token **`2.63M`**（输入 `2.24M` + 输出 `394k`，思考 `216k`，缓存读 `29.35M`，单会话峰值 `9.16M`）｜单 TCK 均摊 **`202.4k tok/TCK`**、**`11.67 min/TCK`**｜Worker `rc=124` 超时率 **`0/6 (0.0%)`**（较 `W2b4-01` 的 `42.9%` 归零）｜Reviewer 一次通过率 **`code 1/3 (33.3%)`**、**`harden 1/2 (50.0%)`**、合计 **`2/5 (40.0%)`**

---

### 1. 本轮跨阶段反馈总账（Cross-Stage Feedback Ledger）

| 阶段 | Run / Attempt | 失败来源 | 模型 | 耗时 | Token（Total / Cache） | 缺陷与事件摘要 |
| :--- | :--- | :--- | :--- | --: | --: | :--- |
| `specify` | — | 无（前置锁定） | — | — | — | Wave 2b4 13 份 `delivery_transfer_*.ears` 与 `monarch_types.json` / `monarch_statecharts.json` 已于前置切片签收，本轮零漂移。 |
| `code` | Run 1 · Att 1 | `gate_fail`（`--tier1`） | —（Worker: Gemini Neon (High)） | `590.39s`（9.84m） | —（Worker: `439.8k` / `9.16M`） | 在第 17/19 步才执行 `< 1s` 的 `tier1_static_ccn`，检出 4 个方法超过 `CCN <= 10`：[DeliveryTransfer.scala](file:///Users/zhongdj/Workspaces/mad-polaris/monarch-persistence/src/main/scala/net/imadz/monarch/persistence/custody/DeliveryTransfer.scala) `reconcileAfterPersist`(12)、[DeliveryTransferCommandLogic.scala](file:///Users/zhongdj/Workspaces/mad-polaris/monarch-persistence/src/main/scala/net/imadz/monarch/persistence/custody/DeliveryTransferCommandLogic.scala) `validateResolutionTarget`(13)、[DeliveryTransferState.scala](file:///Users/zhongdj/Workspaces/mad-polaris/monarch-persistence/src/main/scala/net/imadz/monarch/persistence/custody/DeliveryTransferState.scala) `InTransit.applyEvent`(11)、[DeliveryTransferStateSerializer.scala](file:///Users/zhongdj/Workspaces/mad-polaris/monarch-persistence/src/main/scala/net/imadz/monarch/persistence/custody/DeliveryTransferStateSerializer.scala) `decodeAbortedAtSource`(12)。 |
| `code` | Run 1 · Att 2 | `worker_abort`（`rc=3`） | Gemini Neon (High) | `31.41s` | `68.6k` / `112.5k` | 全新会话（`resumed=false`，非缓存雪球）31s 后异常退出 `rc=3`，导致流水线停摆 ~68 分钟直至人工重跑（重启后 Run 2 `attempt` 重置为 `1`）。 |
| `code` | Run 2 · Att 1 | `reviewer_reject`（5 项：`4 code-defect + 1 test-gap`） | Gemini Neon (High) | `384.44s`（6.41m） | `282.8k` / `3.08M` | ① `DeliveryTransfer.scala` 2 项运行时壳缺陷；② 序列化器 2 项校验/负向缺口（事件空白字段/零 epoch 等）；③ `DeliveryTransferSettings.requireBoundedPositiveDuration` 对 `FiniteDuration` 做永真上限 `ms <= MaxFiniteDurationMillis` 检查，制造不可杀等价变异体；④ [DeliveryTransferSpec.scala](file:///Users/zhongdj/Workspaces/mad-polaris/monarch-persistence/src/test/scala/net/imadz/monarch/persistence/custody/DeliveryTransferSpec.scala) 缺时钟回拨/早触发重挂实测、`BindDivertedReservation` 单字段扰动表、同步 SPI 抛异常 & `monitorTransit`/`deposit` `Future.failed`、3 条终态 `terminalRecord` 精确断言及 7 态 `State.derived == View.derived`。 |
| `code` | Run 2 · Att 2 | `reviewer_reject`（3 项：`1 code-defect + 2 test-gap`） | Gemini Neon (High) | `362.78s`（6.05m） | `274.4k` / `2.63M` | ① 1 项残余代码缺陷；② 空白故障原因规范化仅测了 `InTransitFault("   ")`，遗漏 `AcquireFault("   ") -> DefaultAcquireFaultReason` 与 `DepositFault("   ") -> DefaultDepositFaultReason`；③ 崩溃恢复测试验证了 `Acquiring`/`Depositing` 重挂次数，但未断言 `InTransit(Clear)` 重调 `monitorTransit` 1 次且 `InTransit(VerificationRequired)` 不重调。 |
| `code` | Run 2 · Att 3 | `APPROVE`（0 项） | Gemini Neon (High) | `303.09s`（5.05m） | `282.5k` / `2.88M` | `--tier1`（`304.39s`）与审查均 0 缺陷通过。 |
| `harden` | Att 0（基线） | `pre_gate_baseline` **假绿**（`--tier2` `rc=0`） | — | `895.47s`（14.92m） | — | `--tier2` 整体变异击杀率达标（`>= 85%`）返回 `rc=0`，但掩盖了核心运行壳 [DeliveryTransfer.scala](file:///Users/zhongdj/Workspaces/mad-polaris/monarch-persistence/src/main/scala/net/imadz/monarch/persistence/custody/DeliveryTransfer.scala) 仅 **`65.00%`** 击杀率的单文件悬崖，导致直接跳入 `harden` Reviewer Att 1。 |
| `harden` | Att 1 | `reviewer_reject`（4 项；**缺失 `findings_by_origin`**） | Gemini Neon (High) | `284.96s`（4.75m） | `216.1k` / `1.91M` | ①–③ `DeliveryTransfer.scala` 击杀率仅 `65.00%`（epoch 围栏、verification 守卫、故障 epoch 递增存在大量存活变异体）；④ [DeliveryTransferSerializerSpec.scala](file:///Users/zhongdj/Workspaces/mad-polaris/monarch-persistence/src/test/scala/net/imadz/monarch/persistence/custody/DeliveryTransferSerializerSpec.scala) 未测合法下边界（`itemCount=1L`、`divertCount=1L`、快照 `amountMinor=0L`），且 `leaseExpiresAtMillis=0L` 仅在 `plannedPo`（`divertCount==0`）测过，被 `minLeaseOpt=Some(plannedAt)` 遮蔽，导致改道快照（`divertCount>0`）唯一防线 [DeliveryTransferStateSerializer.scala](file:///Users/zhongdj/Workspaces/mad-polaris/monarch-persistence/src/main/scala/net/imadz/monarch/persistence/custody/DeliveryTransferStateSerializer.scala) L373 变异体 `#30` 存活。 |
| `harden` | Att 2 | `APPROVE`（0 项） | Gemini Neon (High) | `201.71s`（3.36m） | `293.8k` / `1.45M` | 补齐 [DeliveryTransferRuntimeHardeningSpec.scala](file:///Users/zhongdj/Workspaces/mad-polaris/monarch-persistence/src/test/scala/net/imadz/monarch/persistence/custody/DeliveryTransferRuntimeHardeningSpec.scala)（459 LOC）与序列化边界/改道负向探针，Worker `1077.09s`（17.95m）无超时、`--tier2` `808.22s`（13.47m）与审查 0 缺陷通过。 |

**W2b4-01 改进项效果回填核验**：
- **已兑现**：① `R-34` 静态门禁生效：本轮 `case _` 静默兜底与 64 位 `Long` 溢出/恢复毒丸逃逸均为 **0**；② Worker `rc=124` 超时率由 **`42.9% (3/7) -> 0.0% (0/6)`**；③ `--tier2` 耗时维持 **`13.5–14.9 min`**（与 W2b4-01 的 `14.0 min` 持平）；④ `FINDINGS_COUNT` 解析 **`100%` 准确**（`5 / 3 / 4` 与原文及 `findings_by_origin` 严格一致）；⑤ 单会话缓存峰值 **`9.16M`**（低于 W2b4-01 `12.58M` 与 W2b2-01 `23.8M`）。
- **未完全兑现 / 新暴露**：① `code` 审查通过率虽从 `20.0% (1/5)` 升至 **`33.3% (1/3)`**、代码审查总 Token 从 `1.43M` 降至 **`840k`（-41%）**，仍低于 `>= 50%` 目标；② `--tier2` 变异门禁仅卡全仓均值，放行 `65.00%` 单文件悬崖；③ `< 1s` 静态 CCN 门禁挂在 `--tier1` 第 17/19 步造成 9.84m 慢失败；④ `harden` 审查员遗漏 `findings_by_origin`，`rc=3` 瞬态退出缺自动重试。

---

### 2. 根因归因与穿透层诊断（Root-Cause Attribution & Escape Analysis）

#### 缺陷类 A：全仓平均变异击杀率掩盖核心运行壳 `65.00%` 悬崖 — **(b) Deterministic Gate gap**
- **5-Why**：
  1. 为什么 `harden` Reviewer Att 1 必须手查变异报告才拦截 `DeliveryTransfer.scala`（`65.00%`）？因为 `--tier2` `pre_gate_baseline` 返回了 `rc=0`。
  2. 为什么 `65.00%` 远低于 `85%` 却能过 `--tier2`？因为 `scala-mutation-gate.mjs` 只检查变更文件集合的**加权平均击杀率 `>= 85%`**，不检查单文件下限。
  3. 为什么均值仍 `>= 85%`？纯函数层（`DeliveryTransferCommandLogic`/`DeliveryTransferState`/`DeliveryTransferModel`）由 13 份锁定 Contract TCK 拉高至 90%+，摊平了 Ephemeral Runtime Shell（`DeliveryTransfer.scala`）的 35% 存活变异体。
  4. 为什么 Ephemeral Runtime Shell 存活率尤其高？因为 Contract TCK 测的是 Durable Core 决策与状态折叠，而 `attemptEpoch` 围栏、异步回调 `verification.isClear` 守卫、故障 `attemptEpoch + 1L` 递增位于 Actor 壳层，缺乏独立强制击杀底线。
  5. **穿透层**：穿透 `--tier2` 变异门禁（假绿），迫使流水线跳过 `harden` Worker Att 1 而改由 LLM Reviewer 充当人工阈值检查器（多耗 `285s` + `216k tok` + 二次 `--tier2` `808s`）。

#### 缺陷类 B：`< 1s` 静态 CCN 门禁后置于 `--tier1` 第 17 步 — **(b) Deterministic Gate gap**
- **5-Why**：
  1. 为什么 4 个 `CCN > 10` 方法（11–13）消耗了 `590.39s`（9.84m）才报错？因为 `tier1_static_ccn` 排在 `--tier1` 的第 17/19 步，位于完整 `sbt` 编译、Scapegoat 与 `testOnly` 之后。
  2. 为什么 Worker 在提交前未自检出 CCN 超限？因为 `--tier0` 不包含 `scala-ccn-only`，Worker 编码期高频跑 `--tier0` 全绿，直到收尾才触达 `--tier1` 尾部。
  3. **穿透层**：穿透 `--tier0`（Ring 1 秒级背压失效），放大为 `590s` 门禁浪费 + Run 1 Att 2 `rc=3` 停摆 + Run 2 Att 1 返工（`385s` / `162k tok` + `578s` 门禁）。

#### 缺陷类 C：多阶段对称测试遗漏、`R-11` 与下边界/跨字段条件遮蔽冲突、永真 `FiniteDuration` 守卫 — **(c) Skill/Prompt/Workflow gap + (b) Gate gap**
- **5-Why**：
  1. 为什么 `code` Att 1–2 连续出现同类边界漏测（`AcquireFault`/`DepositFault` 空白回退、`InTransit(Clear/VerificationRequired)` `monitorTransit` 恢复、`BindDivertedReservation` 单字段扰动、`State.derived == View.derived`）？因为 `R-14` / `R-34` 虽写入 `AGENTS.md` 散文，但缺乏“**按正交阶段矩阵逐格打勾**”的机械检查。
  2. 为什么 `DeliveryTransferSerializerSpec` 遗漏 `itemCount=1L`/`divertCount=1L`/`amountMinor=0L` 且 `leaseExpiresAtMillis=0L` 被 `divertCount==0` 遮蔽？因为 `R-11` 禁止往返样例用零值/空集合，导致编码者只构造了高位非零哨兵（如 `divertCount=3L`），既未补“**合法最小边界往返样例**”，也未对序列化器中含条件分支（`divertCount == 0` vs `> 0`）的同一字段做**分路径去遮蔽负向探针**。
  3. 为什么 `DeliveryTransferSettings` 写出永真的 `ms <= MaxFiniteDurationMillis`？因为编码者机械套用 `R-34`（该条针对 `Long` 持久化毫秒字段，防 `Long.MaxValue` 溢出）到已由 Scala 标准库保证 `|toNanos| <= Long.MaxValue` 的 `FiniteDuration` 上，未对齐仓内金样 `CustodyPoolSettings.requirePositiveDuration`。
  4. **穿透层**：穿透 `--tier0`/`--tier1`（无静态检测永真 `FiniteDuration` 上限、无序列化器双夹具/分路径检查），依赖 `code` Reviewer Att 1–2 与 `harden` Reviewer Att 1 三轮人工扫雷。

#### 缺陷类 D：瞬态 `rc=3` 无自动重试与 `harden` 遥测字段断档 — **(d) Pipeline/Model friction + (c) Prompt/Ledger gap**
- **5-Why**：
  1. 为什么 `code` Run 1 Att 2 在 `resumed=false`、`cache_read=112k`、`31.41s` 处 `rc=3` 直接卡停 ~68 分钟？因为流水线未区分“雪球崩溃”与“冷启动瞬态 `rc=3`”，缺少有界退避重试；人工重启后又未在 Worker/Reviewer 审计事件写入 `run_id` / `run_seq`，导致 `attempt=1` 重复出现。
  2. 为什么 `harden` Reviewer Att 1（`REJECT, findings_count=4`）在 `audit.jsonl` 中缺失 `findings_by_origin`？因为 `.pipeline/prompts/harden_reviewer.md` 未与 `code_reviewer.md` 同步强制结构化 `[ORIGIN: ...]` 标签输出。
  3. **穿透层**：属于编排与记账面缺口，不产生产品缺陷，但直接拉长端到端周期并降低看板归因覆盖率。

#### 缺陷类 E（轻度潜在盲区）：恢复壳多阶段钩子矩阵未显式纳入 EARS 恢复断言 — **(a) Spec/Formalism gap**
- **诊断**：`delivery_transfer_on_recovery_completed.ears` 定义了恢复后的状态与瞬态重置，但未强制把 `ActiveDriverStage = {Acquiring, InTransit, Depositing} × VerificationStatus = {Clear, VerificationRequired}` 的全部 6 个单元映射到壳层驱动重挂契约（特别是 `InTransit` 仅重挂 `monitorTransit` 且不挂超时定时器），导致 `code` Att 2 遗漏 `InTransit` 恢复断言。

---

### 3. 解决方案工具化 / 确定化 / 技能化 / 硬化提案（Concrete Ratchet Actions）

#### 1. 编译器与形式验证硬化（Tooling / Formalism）
- **目标文件**：[`../metarch-truthsrc/lib/ears/`](file:///Users/zhongdj/Workspaces/mad-polaris/metarch-truthsrc/lib/ears/)（`smt-liveness.mjs` / `binder.mjs` + `test/` 永久回归测试）
  1. **多活跃阶段 × 查证态恢复覆盖探针**：当 `monarch_types.json` / `monarch_statecharts.json` 声明 `onRecoveryCompleted` 且实体存在多于 1 个活跃驱动阶段（含瞬态 `driverHookActive` / `inFlightHookActive`）与正交 `verificationStatus` 维度时，静态校验 `*_on_recovery_completed.ears` 覆盖全部 `ActiveStage × {Clear, VerificationRequired}` 单元（缺任一单元报 `EARS_RECOVERY_MATRIX_INCOMPLETE`），杜绝像 `InTransit` 漏建恢复规则。
  2. **边界条件对称提示**：对 EARS 中形如 `x >= 1` / `x >= 0` 的数值守卫，在生成的 `.feature` / TCK 注释或 IR 中标记下边界见证值（`1` / `0`），供序列化器与属性测试对齐，并补充永久回归探针。

#### 2. 确定性门禁硬化（Deterministic Gate）
- **目标文件 1**：[`scripts/monarch-persistence-gate.sh`](file:///Users/zhongdj/Workspaces/mad-polaris/monarch-persistence/scripts/monarch-persistence-gate.sh)（及由其调用的 `scripts/scala-mutation-gate.mjs` / `scripts/scala-hygiene-gate.mjs`）
  1. **前置静态 CCN 至 `--tier0`（Fail-Fast）**：将 `< 1s` 的 `scala-ccn-only`（`CCN <= 10`）从 `--tier1` 第 17 步**上移至 `--tier0`**（并保留在 `--tier1` 调用 `--tier0` 的前置链路中），彻底消灭“跑完 9.8 分钟 `sbt` 再报 CCN 超限”的反模式。
  2. **变异门禁新增单文件底线（`--min-file-kill-rate`）**：在 `--tier2` / `--tier3` 传参中为 `scala-mutation-gate.mjs` 增加单文件最低击杀率门禁——建议**普通生产文件 `>= 75%`、核心状态机/运行壳（含 `EventSourcedBehavior`）`>= 80%`**（且整体维持 `>= 85%`），对变动文件 `mutants >= 10` 强制 fail-closed，终结“均值 86% 遮蔽单文件 65%”的假绿漏洞。
  3. **静态禁用 `FiniteDuration` 永真上限检查**：在 `scala-hygiene-gate.mjs` 新增规则 `HYGIENE_REDUNDANT_FINITE_DURATION_UPPER_BOUND`（检出对 `FiniteDuration` 的 `.toMillis <= Long.MaxValue / ...` 或 `<= MaxFiniteDurationMillis`），防止在 Settings 层制造不可杀等价变异体。
- **目标文件 2**：[`../knowledge_base/monarch/slice_specs/verify-slice-traceability.mjs`](file:///Users/zhongdj/Workspaces/mad-polaris/knowledge_base/monarch/slice_specs/verify-slice-traceability.mjs)
  1. **序列化器双夹具校验**：扫描新增 `*SerializerSpec.scala`，除既有 `R-11` 非零哨兵检查外，要求显式包含**合法最小边界往返测试**（如 `itemCount = 1L` / 最小枚举 / 最小非负额）及**针对所有 `optional`/条件分支状态字段的独立负向探针**（配合标注或 AST 计数门禁），降低跨字段遮蔽存活率。
- **目标文件 3**：[`scripts/verify-p0-contract.mjs`](file:///Users/zhongdj/Workspaces/mad-polaris/monarch-persistence/scripts/verify-p0-contract.mjs)
  1. 维持 P0 事件 1:1 对账（本轮 `delivery_transfer.proto` 12/12 一次全对），建议增补检查：当某聚合同时拥有多个 `*FaultRecorded` 事件时，核对所有对应 `*Fault` 均在 P0 与 Protobuf 具备一致的 `next_attempt_epoch` 与非空 `reason` 契约。

#### 3. 工作流与技能固化（Workflow / Skill）
- **目标文件 1**：[`../.agents/skills/ub-mode-workflow/SKILL.md`](file:///Users/zhongdj/Workspaces/mad-polaris/.agents/skills/ub-mode-workflow/SKILL.md)
  1. 在 Step 2 编码自查清单新增 **“多阶段对称与双边界测试律”**：
     - 凡聚合含 `N` 个活跃阶段（如 `Acquiring`/`InTransit`/`Depositing`）及正交故障/查证态，崩溃恢复测试必须覆盖完整 `N × {Clear, VerificationRequired}` 矩阵，所有 `M` 个 SPI 故障分支必须全部测到空白 `reason` 回退常量、同步抛异常与 `Future.failed`；
     - 序列化器测试必须实施 **“双夹具 + 去遮蔽负向”**：① `R-11` 非零互异哨兵全变体往返；② 合法下边界往返（`1L`/`0L`）；③ 对存在条件前置守卫的字段（如 `divertCount == 0` vs `> 0`）按条件分支分别构造单字段越界负例。
  2. 明确 `FiniteDuration` 配置校验统一复用金样 `d.toMillis >= 1L`（无需再检 `<= Long.MaxValue / 1e6`），仅对持久化原始 `Long` TTL/时间戳做 64 位上限封顶。
- **目标文件 2**：`AGENTS.md`（见下方 `R-35`，严格压在 `<= 150` 行锁定上限内，可将旧条目 `R-31..R-33` 略作字数紧缩以腾出 2 行空间）与 `.pipeline/prompts/harden_reviewer.md` / `monarch_pipeline.py`（补齐 `harden` Reviewer 的 `findings_by_origin` 强制格式；对 `resumed=false` 瞬态 `rc=3` 增加 1–2 次短退避自动重试并记录 `run_id`）。

#### 4. 永久反例登记（Guardrail Ratchet）

- **建议写入 [`monarch_guardrails_catalog.md`](file:///Users/zhongdj/Workspaces/mad-polaris/.agents/skills/ub-mode-workflow/references/monarch_guardrails_catalog.md) 的完整条目**：

| # | Counterexample (What Went Wrong) | Permanent Guardrail / Invariant |
| :-: | :--- | :--- |
| **R-35** | **Aggregate mutation average masking a 65% single-file cliff, fail-slow Tier-1 CCN, `FiniteDuration` tautological upper bound, sibling-stage recovery/fault gaps & cross-field serializer negative masking (Wave 2b4 `W2b4-02`)**: `--tier2` aggregate mutation passed (`>= 85%`) while core actor shell `DeliveryTransfer.scala` sat at `65.00%` kill rate (unkilled epoch/verification/fault-epoch guards); `< 1s` `tier1_static_ccn` ran at step 17/19 after `9.84 min` of `sbt`; `DeliveryTransferSettings` checked tautological `ms <= MaxFiniteDurationMillis` on `FiniteDuration`; `DeliveryTransferSpec` omitted `AcquireFault`/`DepositFault` blank-reason fallbacks and `InTransit(Clear/VerificationRequired)` `monitorTransit` recovery assertions; `DeliveryTransferSerializerSpec` followed `R-11` non-zero sentinels without separate valid lower-bound fixtures (`itemCount=1L`, `divertCount=1L`, `amountMinor=0L`) and only tested `leaseExpiresAtMillis=0L` when `divertCount==0` (masked by `minLeaseOpt=Some(plannedAt)`), leaving diverted-snapshot guard line 373 unkilled. | Enforce **per-file mutation kill-rate floor** (`>= 75%` general / `>= 80%` `EventSourcedBehavior` shells when `mutants >= 10`, alongside `>= 85%` aggregate) in `scala-mutation-gate.mjs`; run `< 1s` `scala-ccn-only` inside `--tier0` before any `sbt` invocation; ban tautological `FiniteDuration` upper-bound checks (`HYGIENE_REDUNDANT_FINITE_DURATION_UPPER_BOUND`, validate `d.toMillis >= 1L` only and reserve `Long.MaxValue/1e6` caps for raw `Long` persisted TTLs); require full `ActiveStage x {Clear, VerificationRequired}` recovery + all-sibling blank-reason/throw/`Future.failed` SPI tests; pair `R-11` non-zero sentinel round-trips with dedicated **valid lower-boundary round-trips** (`1L`/`0L`) and **branch-unmasked negative probes** for conditional serializer guards. |

- **建议写入 [`AGENTS.md`](file:///Users/zhongdj/Workspaces/mad-polaris/monarch-persistence/AGENTS.md) 的 1 行精简版（严守 `<= 150` 行）**：
  > - **`R-35`（变异单文件底线、CCN 前置 Tier-0、`FiniteDuration` 去永真、多阶段对称与序列化双夹具去遮蔽）**：`--tier2` 变异门禁在整体 `>= 85%` 外增设单文件底线（运行壳 `>= 80%` / 普通 `>= 75%`）；`< 1s` `scala-ccn-only` 前置入 `--tier0`；禁对 `FiniteDuration` 写永真上限检查（仅校 `>= 1ms`，64 位上限留给原始 `Long` TTL）；多阶段运行壳必测全量 `ActiveStage × {Clear, VerificationRequired}` 恢复与全部 SPI 故障空白回退/同步异常；`*SerializerSpec` 在 `R-11` 非零哨兵外必配独立合法下边界（`1L`/`0L`）与分条件去遮蔽负向探针。

---

### 4. 效能与模型配比优化建议（Efficiency & Model Routing）

基于 `audit.jsonl` 精确耗时与 Token 分布（总活跃耗时 `151.77 min` = Worker `67.79m` 44.7% + Gate `58.36m` 38.5% + Reviewer `25.62m` 16.9%）：

1. **最大节拍优化不在换模型，而在消灭 2 次本可避免的慢门禁**：
   - 本轮仅因 `tier1_static_ccn` 后置（浪费 `9.84m` 门禁 + `6.42m` 修复 + `9.63m` 重跑 ≈ **`25.9 min`**）与 `--tier2` 缺单文件底线（多跑 1 轮 `harden` Reviewer `4.75m` + 多跑 1 轮全量 `--tier2` `13.47m` ≈ **`18.2 min`**），合计浪费约 **`44 min`（占总周期 29%）与 `~378k tok`**。
   - 落地 **Tier-0 CCN 前置 + `--tier2` 单文件变异底线** 后，同类 13-TCK 切片周期可直接从 `152 min` 压缩至 **`~105 min`（~8 min/TCK）**。
2. **模型阶梯配比建议（`Gemini Neon (High)` 为主，纯机械修复降档）**：
   - **保留 `Gemini Neon (High)`**：`code` Att 1 架构与状态机首写、全部 `code`/`harden` 对抗审查（本轮 3 次 REJECT 共揪出 12 项高价值缺陷，含单文件 65% 变异悬崖与改道快照遮蔽漏洞，高推理深度回报极高）、以及 `harden` 复杂变异体击杀。
   - **可降档场景（`Gemini Neon (Medium)` 或 `Flash`）**：仅当 `gate_fail` 属于**纯局部机械门禁失败**（如 `tier1_static_ccn` 拆函数、格式化/hygiene 违例，无语义变更）时，自动路由至低成本档位修复；本轮 Run 2 Att 1 纯拆 4 个 CCN 函数仍使用 High 耗掉 `162k tok / 6.4m`。
3. **测试范围与切片粒度（`slice_spec` / TCK 上限）**：
   - `W2b4-02` 虽比 `W2b4-01`（15 TCKs / 8.6k LOC）收敛至 13 TCKs / 6.9k LOC 且实现 **0 超时**，但 `--tier1` 仍耗时 `5.1–9.8 min`（主要消耗在全仓 Scapegoat 重编译）。建议确认 `--tier1` 仅对变更包触发增量编译/Scapegoat，同时后续 Wave 2b4 协调切片（`W2b4-03`+）继续坚持 **`<= 10` 锁定 TCK / 切片**，确保 `code` 一次审查通过率向 `>= 50%` 收敛。

---

### 5. 待人类参与讨论与拍板议题（Human Discussion Agenda）

在执行 `python3 monarch_pipeline.py approve W2b4-02` 前，请拍板以下 4 项工程决策：

1. **单文件变异击杀率底线阈值设定（P0）**：在 `scripts/scala-mutation-gate.mjs` 新增 `--min-file-kill-rate` 时，采用 **方案 A（推荐）：核心 `EventSourcedBehavior` 运行壳 `>= 80%`、其余变更文件（`mutants >= 10`）`>= 75%`、聚合总均值仍 `>= 85%`**，还是 **方案 B：所有变更文件统一 `>= 80%`**？
2. **`scala-ccn-only` 正式并入 `--tier0`（P0）**：是否批准将 `< 1s` 静态 CCN 门禁从 `--tier1` 第 17 步前移至 `--tier0` 必跑项（立即拦截超复杂度函数，无需等待 5–10 分钟 `sbt`）？
3. **流水线冷启动 `rc=3` 自动退避重试策略（P1）**：对 `resumed=false` 且耗时 `< 120s` 的瞬态 `rc=3`，是否允许 `monarch_pipeline.py` 自动指数退避重试最多 **2 次**（并持久化 `run_id` 至 Worker/Reviewer 审计行），同时补齐 `.pipeline/prompts/harden_reviewer.md` 的 `findings_by_origin` 强制格式？
4. **登记 `R-35` 与 `W2b4-02` 放行节奏（P1）**：是否先执行 `python3 monarch_pipeline.py approve W2b4-02` 签收本切片（全量 13 TCK、4 级门禁与 Fresh Review 已 0 缺陷通过），再单开 1 个轻量 Harness 硬化提交同步落盘 `R-35` + Tier-0 CCN + 单文件变异底线，以确保 `W2b4-03` 立刻受益？

---

### 6. Dashboard 持续改进时间线标准产出（`improvements_entries`）

```json improvements_entries
[
  {
    "date": "2026-12-29",
    "link": "gate",
    "problem": "W2b4-02 harden pre_gate_baseline(--tier2) 在核心运行壳 DeliveryTransfer.scala 变异击杀率仅 65.00% 时仍因全仓均值达标而假绿放行，迫使 harden reviewer Att1 REJECT(4项/216k tok) 并重跑 13.5m --tier2",
    "fix": "在 scripts/monarch-persistence-gate.sh 与 scripts/scala-mutation-gate.mjs 增加单文件变异击杀率底线（EventSourcedBehavior 壳 >=80%、普通文件 >=75%，mutants>=10 生效）并登记 R-35",
    "expect": "yield(harden reviewer approve率)↑，消除单文件变异悬崖假绿与二次 --tier2 浪费，cycle(min/rule)↓"
  },
  {
    "date": "2026-12-29",
    "link": "gate",
    "problem": "W2b4-02 code Run1 Att1 的 <1s 静态 CCN 门禁(tier1_static_ccn)排在 --tier1 第 17/19 步，跑完 9.84m sbt/Scapegoat 后才报 4 个方法 CCN 11-13 超限，引发 162k tok 与 ~26m 慢失败返工",
    "fix": "在 scripts/monarch-persistence-gate.sh 将 <1s 的 scala-ccn-only(CCN<=10) 前移至 --tier0 毫秒级拦截，并在 scala-hygiene-gate.mjs 增加 HYGIENE_REDUNDANT_FINITE_DURATION_UPPER_BOUND",
    "expect": "cycle(min/rule)↓，code gate 一次通过率↑，cost(tok/rule)↓"
  },
  {
    "date": "2026-12-29",
    "link": "reviewer",
    "problem": "回填 W2b4-01 门禁/审查改进：code approve 率由 20.0%(1/5) 升至 33.3%(1/3)、代码审查 tok 由 1.43M 降至 840k(-41%) 且 0 次 case_/Int64 逃逸，但仍未达 >=50% 目标，因 W2b4-02 code Att1-2 遗漏多阶段对称测试(AcquireFault/DepositFault 空白回退、InTransit 恢复)与序列化器下边界/改道快照去遮蔽负向探针",
    "fix": "在 ../.agents/skills/ub-mode-workflow/SKILL.md、../metarch-truthsrc/lib/ears/ 与 verify-slice-traceability.mjs 固化 ActiveStage×VerificationStatus 恢复矩阵检查及序列化器“R-11非零哨兵+合法下边界+分条件去遮蔽负向”双夹具律，并登记 R-35",
    "expect": "yield(code reviewer approve率)↑（向 >=50% 收敛），cost(tok/rule)↓"
  },
  {
    "date": "2026-12-29",
    "link": "pipeline",
    "problem": "回填 W2b4-01 pipeline 修复：worker rc=124 超时率由 42.9%(3/7) 归零至 0.0%(0/6) 且 --tier2 稳在 13.5-14.9m 已兑现；新暴露 W2b4-02 code Run1 Att2 冷启动(resumed=false, 31.4s, 112k cache) 瞬态 rc=3 无重试导致停摆 ~68 分钟",
    "fix": "在 monarch_pipeline.py 为冷启动瞬态 rc=3 增加最多 2 次短退避自动重试，并维持单切片 <=10 锁定 TCK 粒度上限",
    "expect": "cycle(min/rule)↓（消除瞬态 rc=3 人工重启等待），端到端无人值守完成率↑"
  },
  {
    "date": "2026-12-29",
    "link": "ledger",
    "problem": "回填 W2b4-01 ledger 修复：W2b4-02 所有 REJECT 的 FINDINGS_COUNT(5/3/4) 100% 准确已兑现；新暴露 harden reviewer Att1 缺失 findings_by_origin 字段，且 Run1→Run2 重启重置 attempt=1 却未在 worker/reviewer 记录写入 run_id",
    "fix": "在 .pipeline/prompts/harden_reviewer.md 对齐 code_reviewer.md 强制输出结构化 [ORIGIN] 标签，并在 monarch_pipeline.py 为所有 worker/reviewer 审计行统一写入 run_id",
    "expect": "ledger 跨阶段缺陷来源归因覆盖率达 100%，重启轮次可审计性↑"
  }
]
```

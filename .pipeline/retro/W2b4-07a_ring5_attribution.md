# Ring 5 Round Attribution & Harness Hardening Proposal — W2b4-07a

- **Generated At**: 2026-12-30T22:39:22.578642+00:00
- **Profile**: `scala-persistence`
- **Slice Base SHA**: `4df1273`
- **Accumulated Cross-Stage Feedback Count**: 5
- **Status**: Awaiting Human Discussion & Tooling/Gate/Skill Sign-Off

---

# Ring 5 Attribution & Harness Evolution Report — `W2b4-07a`

> **Slice**: `W2b4-07a` — Slice 7a [Glue 4a · Routing, Planning & Actor SPI Executors] (`4df1273..34cf0d3`, 10 files, `+6,708 / -9` LOC; 5 prod files `<= 567` LOC + 4 test files `<= 1,193` LOC)
> **Stages Executed**: `code` (2 runs, 4 review cycles) → `harden` (2 runs, 2 review cycles); `specify` skipped (`slice_kind: "infra"`, `ears_files: []`)
> **Round Totals (Recorded Active)**: **154.07 min (2.57 h)** · **2,624,332 non-cached tokens** (+ 30.57M cache_read) · Reviewer Share **63.1%** · Code Approve Rate **25.0% (1/4)** · Harden Approve Rate **50.0% (1/2)**

---

### 1. 本轮跨阶段反馈总账（Cross-Stage Feedback Ledger）

#### A. 失败 / 驳回明细表

| # | Stage / Run | Attempt | Source | Model | Elapsed | Findings | Defect Summary（基于 Ledger 留存原文） |
| :-: | :--- | :-: | :--- | :--- | --: | :-: | :--- |
| 1 | `code` (Run 1) | 1 | `gate_fail` (`--tier1`, step 9 `scala_static_suite`) | `handoff-existing` | 1.33m (`79.99s`) | 16 (3 Scapegoat errors) | [CustodyDeliveryPlanner.scala](file:///Users/zhongdj/Workspaces/mad-polaris/monarch-persistence/src/main/scala/net/imadz/monarch/persistence/custody/CustodyDeliveryPlanner.scala#L121-L125) 触发 3 处 Scapegoat `[UnsafeTraversableMethods]`（`distinctGroups.head`、`distinctPrios.head`、`deadlines.min`）。 |
| 2 | `code` (Run 1) | 2 | `reviewer_reject` | `gemini-4-neon-high` | 5.96m (`357.48s`) | 7 (`6 code-defect`, `1 test-gap`) | #1 `ActorBackedReBatchExecutor` 伪造 `reBatchId` 作用域 `BranchId` 破坏 ReadSide `I-10`（Split→Merge / Split→Split）；#2 `StepRouteRegistry.materializeDispatch` 缺解码 `BatchManifest` 对等校验；#3/#5 身份/重复 ID/消费前预检缺口；#4 `AtomicReference` `destRef` 未与持久化 `destLocation` 校对等；#6 `sanitizeActorSegment` 死分支 `startsWith("$")`（必活等价变异）及空白修剪碰撞；#7 `decideRoute`/`recordSplitLineage`/`materializeDispatch` 等核心路径零单测且断言不全。*(注：Ledger 8k 截断丢失 #1–#5 完整正文)* |
| 3 | `code` (Run 1) | 3 | `reviewer_reject` | `gemini-4-neon-high` | 7.76m (`465.89s`) | 6 (`5 code-defect`, `1 test-gap`) | #1 `StepRouteRegistry.validateReworkTransition` 忽略 `targetStep.reversible` 放行不可逆步骤返工；#2–#4 ReBatch 缺源守恒和/源目标互斥、合并血缘 `activeBranchCount <= 0L`/`waitingJoinCount` 顺序错误、conveyance 绑定不对称；#5 `buildTerminalConwipUpdate` 漏 `deltaActiveWipBytes`、`sanitizeActorSegment` 原样输出 `"."`/`".."`；#6 被动测试桩丢弃出站命令关键布尔标志（`destinationAuthorized`/`duplicateCustodyElsewhere`/`lineageCommitted`/`conservationPreserved`），`SettlementClass.Failed` 与 `usedBytes` 溢出/全 5 个 ID 构造器 `seq<=0` 未测。*(注：Ledger 8k 截断丢失 #1–#5 完整正文)* |
| 4 | `code` (Run 2) | 1 | `reviewer_reject` | `gemini-4-neon-high` | 5.54m (`332.46s`) | 4 (`3 code-defect`, `1 test-gap`) | #1 `compensateLocks` 跳过前置校验致空源/空白 ID 经 `AlreadyUnlockedCodes` 放行；#2 `lockSources` 未全量预检源池即先改 `pool1`；#3 `validateSingleTarget` 消费源前未校目标 `CustodyPoolDescriptor` 合法性及 `StepRouteRegistry`/conveyance 空白值对象 ID 漏洞；#4 缺单字段扰动表、同值空白 ID 去遮蔽（`R-36`）、`validateDistinctSources` 单子句隔离（`R-39`）、`SlotNotVacant` 重试耗尽与 `ReserveSlotCommand` 超时单测。*(注：Ledger 8k 截断丢失 #1–#3 完整正文)* |
| 5 | `harden` (Run 2) | 1 | `reviewer_reject` | `gemini-4-neon-high` | 5.15m (`308.98s`) | 4 (`4 test-gap`) | `--tier2` 已绿但残留高危非等价存活变异与覆盖盲区：#1 `ActorBackedReBatchExecutor` L217 `#17`（`- -> +` `missingWaits`）与 L234 `#23`（`<= -> <` `waitingJoinCount <= activeBranchCount`）崩溃恢复合并路径零测试；#2 `CustodyDeliveryPlanner` `preferredGroupKey` 亲和决胜、空区准入、零金额 ReBatch 守恒未覆盖；#3 `StepRouteRegistry` `1L`/`0L` 合法下边界与 `validateReworkTransition` 缺失；#4 `CustodyDeliveryExecutors` L241/L350（`>= 1L` `>= -> >`）与双文件复制的 `formatAskFailure`（L37 / L40 `#1/#2`）被 `r.take(prefix.length) shouldBe prefix` 弱断言掩盖。 |

#### B. 阶段汇总遥测账单（Audit Telemetry）

| Stage | Phase | Runs | Pass / Approve | Active Time | Total Tokens (Non-Cached) | Cache Read Tokens |
| :--- | :--- | --: | :-: | --: | --: | --: |
| `code` | `gate` (`--tier1`) | 5 | 4 / 5 (`80.0%`) | 21.39m (`1,283.66s`) | — | — |
| `code` | `worker` | 3 *(缺 Run1 Att1/Run2 Att1 handoff)* | 3 / 3 (`rc=0`) | 33.42m (`2,005.13s`) | 744,136 | 9,097,954 |
| `code` | `reviewer` | 4 | **1 / 4 (`25.0%`)** | 24.39m (`1,463.68s`) | 1,168,839 | 13,490,038 |
| `harden` | `pre_gate_baseline` (`--tier2`) | 2 *(Run 1 重复浪费 15.91m)* | 2 / 2 (`100%`) | 32.66m (`1,959.92s`) | — | — |
| `harden` | `gate` (`--tier2`) | 1 | 1 / 1 (`100%`) | 16.89m (`1,013.66s`) | — | — |
| `harden` | `worker` | 1 | 1 / 1 (`rc=0`) | 16.80m (`1,007.93s`) | 224,369 | 3,550,009 |
| `harden` | `reviewer` | 2 | **1 / 2 (`50.0%`)** | 8.50m (`510.01s`) | 486,988 | 4,427,903 |
| **Total** | **All** | **18** | **Reviewer 2/6 (`33.3%`)** | **154.07m (`9,243.99s`)** | **2,624,332** | **30,565,904** |

> **正向进展核验**：将巨型 `W2b4-07` 拆为 `W2b4-07a`（5 生产文件 `<=567` LOC + 4 测试文件 `<=1,193` LOC）+ `W2b4-07b` 成效显著——`--tier2` 单次耗时由 `W2b4-05` 的 `42–47m` 压降至 **`15.91–16.89m`**（均 `16.52m`），且 `worker` `rc=124`/`rc=3` 均维持 **`0/4 (0.0%)`**，全部 5 个生产文件零 `var`/`null`/`Any`/`case _`/`Option.forall` 回归。

---

### 2. 根因归因与穿透层诊断（Root-Cause Attribution & Escape Analysis）

#### 缺陷类 A：`infra` 标签豁免 `specify`，致 2,376 LOC 领域/守恒/血缘逻辑“裸奔”进 `code`（14 项 `code-defect`）
- **5-Why**：
  1. 为何 `code` 阶段连续 3 轮被拒并爆发 14 项高危 `code-defect`（伪造 `BranchId` 破坏 `I-10`、忽略 `targetStep.reversible`、消费前未预检、`compensateLocks` 空白 ID 放行、丢 `deltaActiveWipBytes` 等）？因为实现期缺乏前置契约约束，30 个新拒码与跨聚合血缘规则由 Coder 边写边拍。
  2. 为何没有前置契约？因为 `W2b4-07a` 标为 `slice_kind: "infra"`、`stages: ["code", "harden"]`、`ears_files: []`，完全跳过了 `specify` 阶段。
  3. 为何含 30 个拒码与 Saga 补偿状态逻辑的模块会被标为免规约 `infra`？因为工作流将“非 `EventSourcedBehavior`”等同于“无领域契约的纯胶水”。
  4. 为何 `W2b4-04` 提出的“Glue Slice 新增 `*RejectCodes`/跨聚合规则必补增量规约”未拦截？因为该规则仅停留在 `improvements.json`，尚未落地到 `verify-p0-contract.mjs` 与 `SKILL.md` 准入门禁。
- **穿透层与归类**：**(a) Spec/Formalism gap + (c) Skill/Prompt/Workflow gap**（规约层直接缺席，全部 14 项结构性语义缺陷被迫下沉到昂贵的 `code_reviewer` 兜底，耗去 1.17M 审查 token）。

#### 缺陷类 B：静态确定性门禁盲区（`.head`/`.min` 延迟至 `sbt`、重复 `formatAskFailure`、被动桩非可证伪、`.take(...)` 绕过 `startWith`）
- **5-Why**：
  1. 为何 `code` Att1 等到 `79.99s` `sbt` Scapegoat 才拦截 `.head`/`.min`？因为 `<1s` Tier-0 `scala-hygiene-gate.mjs` 未覆盖 Scapegoat `UnsafeTraversableMethods`。
  2. 为何 `formatAskFailure` 被原样复制到 [CustodyDeliveryExecutors.scala](file:///Users/zhongdj/Workspaces/mad-polaris/monarch-persistence/src/main/scala/net/imadz/monarch/persistence/custody/CustodyDeliveryExecutors.scala#L36-L39) 与 [CustodyDeliveryReBatchExecutor.scala](file:///Users/zhongdj/Workspaces/mad-polaris/monarch-persistence/src/main/scala/net/imadz/monarch/persistence/custody/CustodyDeliveryReBatchExecutor.scala#L40) 且双双逃过测试与门禁？一方面违背单一真源（无重复 helper 传感器），另一方面单测用 `r.take(askFailPrefix.length) shouldBe askFailPrefix` 绕过了 `C-01`/`R-21` 的 `startWith` 静态禁令。
  3. 为何被动桩忽略 `destinationAuthorized`/`duplicateCustodyElsewhere`/`lineageCommitted`/`conservationPreserved` 直到 `code` Att3 才被 LLM 揪出？因为无静态检查拦截测试中 `Behaviors.receiveMessage { ... => replyTo ! Right(...) }` 不检查命令字段的哑桩模式。
- **穿透层与归类**：**(b) Deterministic Gate gap + (c) Skill/Prompt/Workflow gap**。

#### 缺陷类 C：高危非等价存活变异穿透 `--tier2` 触发 `harden` 二次返工（4 项 `test-gap`）
- **5-Why**：
  1. 为何 `--tier2` 全绿（总击杀率 `>=85%`、单文件 `>=75%`）仍被 `harden` Att1 驳回？因为高分平均值掩盖了 4 处高危语义缺口：合并恢复 `missingWaits = activeBranchCount - waitingJoinCount`（`- -> +`）与 `waitingJoinCount <= activeBranchCount`（`<= -> <`）、下边界 `itemCount >= 1L` / `byteSize >= 1L`（`>= -> >`）、以及 `preferredGroupKey` 亲和决胜。
  2. 为何这些非等价存活变异未被 `--tier2` 自动阻断？因为 `W2b4-05` 提出的 `[HIGH_RISK_NON_EQUIVALENT]` + `--max-high-risk-survived 0` 门禁尚未落地（且需同时覆盖 `ARITHMETIC`、`RELATIONAL_BOUNDARY >= 1L / <=` 与 `BOOLEAN_CONNECTOR`）；同时 `R-35` 双夹具法（非零哨兵 + `1L`/`0L` 合法下边界）仅写明针对 `*SerializerSpec`，未覆盖纯 SPI/Planner/Registry 校验器。
- **穿透层与归类**：**(b) Deterministic Gate gap + (c) Skill/Prompt/Workflow gap**。

#### 缺陷类 D：流水线 / 审查 / 台账基础设施改进连续 4 波“只记不落”（Proposal-without-Landing Drift）
- **5-Why**：
  1. 为何 `W2b4-04`、`W2b4-05`、`W2b4-06` 连续 3 波提出的 4 项基础改进在 `W2b4-07a` 全部复发？
     - **同 diff 门禁缓存未落地**：`harden` Run 1 跑完 `--tier2`（`15.91m`）中断，Run 2 原封不动重跑 `--tier2`（`16.75m`），白耗 `15.91m`；
     - **`harden` worker 仍耗时 `16.80m`**：4 项简单单测补丁耗时接近一次完整 `--tier2`（`W2b4-04` `17.61m`、`W2b4-05` `17.3m`、`W2b4-07a` `16.80m`），远高于 `<=5–6m` 目标；
     - **审查 token 占比连续 3 波卡死 `63%`**（`W2b4-05` `63.5%` → `W2b4-06` `63.25%` → `W2b4-07a` `63.1%`），且 `code` 复审 token 不降反升（Att2 `256.9k` → Att3 `343.1k` +33.6% → Run2 Att2 0 缺陷 `283.0k` +10.2%）；
     - **Feedback Ledger 仍保留 Attack Matrix 致 8k 截断砍掉 70%+ Findings 正文**，且 `slices.json` 的 `round_feedback_count` 仍为 `0`（实际 5 条），同时 Run1 Att1 / Run2 Att1 handoff 修改缺少 `audit.jsonl` worker 账单。
  2. 根本原因：Ring 5 产出写入 `improvements.json` 后缺乏“下波启动前必须关闭高优 Harness 债”的阻断门或排期机制，导致业务切片一路推进、基础设施债务跨 4 波滚雪球。
- **穿透层与归类**：**(d) Model/Context-handoff & Pipeline Ops gap**。

---

### 3. 解决方案工具化 / 确定化 / 技能化 / 硬化提案（Concrete Ratchet Actions）

#### 1. 编译器与形式验证硬化（Tooling / Formalism）
- **目标**：[metarch-truthsrc/lib/ears/](file:///Users/zhongdj/Workspaces/mad-polaris/metarch-truthsrc/lib/ears/)
  1. **支持纯无状态/SPI Glue 轻量化规约模式（`stateless-spi` / 增量契约块）**：允许非 `EventSourcedBehavior` 的路由/规划/执行器切片声明纯函数/SPI 的 `preconditions`（含 `>= 1L`/`>= 0L` 下边界、互斥集、可逆性标志）、`reject_codes`（强制与 Scala `*RejectCodes` 1:1 映射）及跨聚合不变量引用（如 `I-10` BranchId 血缘格式、`I-11` 原始 ID `LocationRef`），并由 `emit-tests` 自动生成最小扰动矩阵脚手架（覆盖单字段扰动 + `1L`/`0L` 合法下边界 + 同值空白 ID 去遮蔽）。
  2. **补回归探针**：在 `metarch-truthsrc/test/` 新增对应测试，校验 `stateless-spi` 切片拒码 1:1 映射与下边界探针生成。

#### 2. 确定性门禁硬化（Deterministic Gate）
- **目标**：[scripts/monarch-persistence-gate.sh](file:///Users/zhongdj/Workspaces/mad-polaris/monarch-persistence/scripts/monarch-persistence-gate.sh)、[scripts/verify-p0-contract.mjs](file:///Users/zhongdj/Workspaces/mad-polaris/monarch-persistence/scripts/verify-p0-contract.mjs)、[verify-slice-traceability.mjs](file:///Users/zhongdj/Workspaces/mad-polaris/knowledge_base/monarch/slice_specs/verify-slice-traceability.mjs)（及配套 `scripts/scala-hygiene-gate.mjs`、`scripts/scala-mutation-gate.mjs`）
  1. **Tier-0 秒级拦截新增 4 条零容忍传感器**（挂入 `monarch-persistence-gate.sh --tier0`）：
     - `HYGIENE_UNSAFE_TRAVERSABLE_METHOD`：扫描 v0.4 生产文件禁用 `.head`/`.tail`/`.init`/`.last`/`.min`/`.max`/`.reduce(`（`headOption`/`minOption` 替代），将本轮 `79.99s` `sbt` Scapegoat 失败前移至 `<1s` Tier-0；
     - `HYGIENE_WEAK_ASSERTION_PREFIX_SLICE`：扫描 `*Spec.scala` 禁用 `.take(...).shouldBe(` / `.take(...) ==` 前缀截取弱断言变体（堵住本轮 `r.take(askFailPrefix.length) shouldBe askFailPrefix` 绕过 `startWith` 漏洞）；
     - `HYGIENE_DUPLICATE_LOCAL_HELPER`：扫描同包内完全相同的私有辅助函数签名/实现（如本轮跨 `CustodyDeliveryExecutors.scala` 与 `CustodyDeliveryReBatchExecutor.scala` 复制的 `formatAskFailure`），强制抽离单一真源；
     - `HYGIENE_PASSIVE_ACTOR_STUB`：启发式预警测试中 `Behaviors.receiveMessage` 仅模式匹配 `replyTo` 却以 `_` 丢弃其余全部命令字段并直接回复 `Right(...)` 的哑桩。
  2. **Glue Slice 拒码/契约强制准入门禁（`verify-p0-contract.mjs` + `verify-slice-traceability.mjs`）**：
     - 凡新切片新增 `*RejectCodes` 对象或 `>= 5` 个新拒码常量，若 `.pipeline/slices.json` 中 `ears_files` 为空且未附带经签收的轻量契约清单，直接在 `--tier0` 失败阻断（杜绝重演本轮 30 拒码无规约直进 `code`）。
  3. **`--tier2` 高危存活变异阻断（`scala-mutation-gate.mjs` via `monarch-persistence-gate.sh --tier2`）**：
     - 将 `*Executor/*Validator/*Planner/*Registry/*Helper` 中的存活 `BOOLEAN_CONNECTOR (&& -> ||)`、`ARITHMETIC (- -> +)`（恢复/守恒计数）与 `RELATIONAL_BOUNDARY (>= -> > / <= -> <)`（涉及 `1L`/`0L`/恢复计数）自动标为 `[HIGH_RISK_NON_EQUIVALENT]`，启用 `--max-high-risk-survived 0`，直接把本轮 `harden` Att1 4 项返工拦截在第一次 `--tier2`！
  4. **同提交门禁缓存与 `monarch_pipeline.py` 必落债**：
     - 按 `(HEAD, git_status_hash, gate_cmd)` 缓存 `--tier1`/`--tier2` 成功结果，彻底消除 `harden` Run 1→Run 2 重复 `15.91m` `--tier2` 浪费。

#### 3. 工作流与技能固化（Workflow / Skill）
- **目标**：[SKILL.md](file:///Users/zhongdj/Workspaces/mad-polaris/.agents/skills/ub-mode-workflow/SKILL.md)、[AGENTS.md](file:///Users/zhongdj/Workspaces/mad-polaris/monarch-persistence/AGENTS.md)（及 `.pipeline/prompts/{code_reviewer,harden_reviewer,harden}.md`）
  1. **收紧 `slice_kind: "infra"` 免 `specify` 边界**：仅允许纯 DI 装配/无新拒码/无领域守恒计算的接线切片跳过 `specify`；凡新增 `*RejectCodes`、跨聚合血缘/坐标映射或 Saga 补偿逻辑的 Glue 切片（含即将开展的 `W2b4-07b` `CustodyDeliveryCoordinator`），必须先落轻量契约矩阵（拒码表 + 预检顺序 + 跨聚合 `I-10`/`I-11` 对齐 + 恢复边界）再进 `code`。
  2. **扩展 `R-35` 双夹具与崩溃恢复中间态法则**：在 `SKILL.md` 明确将“非零哨兵 + 合法下边界（`1L`/`0L`）”与“崩溃恢复部分进度态（如 `0 < waitingJoinCount < activeBranchCount` 及 `==` 临界态）”扩展至全部纯规划器/注册表/SPI 执行器。
  3. **强制落地 3 项已拖延 4 波的 Pipeline 改造（在启动 `W2b4-07b` 前合入）**：
     - `monarch_pipeline.py` + `code_reviewer.md` / `harden_reviewer.md`：对 `attempt >= 2` 启用增量复审上下文（仅传前轮 Findings + 增量 diff，禁重读已 PASS 文件）；
     - `monarch_pipeline.py` + `harden.md`：将 `pre_gate_baseline` 解析出的精确存活变异行号与单文件 `--targets` 命令注入 `harden` worker，硬禁 worker 内部重跑全量 `--tier2`；
     - `monarch_pipeline.py` Ledger 提取器：按 `### 3. Findings` 段落提取写入（剥离覆盖表与 10-Dimension Attack Matrix，上限 `12,000` 字符），修复 `round_feedback_count` 持久化计数，并补齐 handoff/重跑阶段的 `audit.jsonl` 记录。

#### 4. 永久反例登记（Guardrail Ratchet）
建议向 [monarch_guardrails_catalog.md](file:///Users/zhongdj/Workspaces/mad-polaris/.agents/skills/ub-mode-workflow/references/monarch_guardrails_catalog.md) 与 [AGENTS.md](file:///Users/zhongdj/Workspaces/mad-polaris/monarch-persistence/AGENTS.md) 登记 **`R-41`**（控制 `AGENTS.md` ≤ 150 行红线，必要时精简历史 `R-01..R-10` 措辞）：

- **`R-41`（Glue/SPI 切片规约准入、`.take(...)` 弱断言变体禁令、可证伪 Actor 桩、安全遍历前置与高危存活变异归零）**：
  - **Counterexample (`W2b4-07a`)**：将含 30 个新拒码、Split/Merge `I-10` 血缘、Rework 可逆性与 Saga 预检的 5 个 Glue 文件标为 `infra` 跳过 `specify`，引发 3 轮 `code` REJECT（14 项 `code-defect`）；`.head`/`.min` 迟至 `79.99s` `sbt` 才被 Scapegoat 拦截；被动 Actor 桩忽略出站安全/守恒标志；`formatAskFailure` 双文件复制且被 `r.take(prefix.length) shouldBe prefix` 绕过 `startWith` 禁令；`missingWaits`（`- -> +`）、`waitingJoinCount <= activeBranchCount`（`<= -> <`）与 `1L`/`0L` 下边界存活变异穿透 `--tier2` 导致 `harden` REJECT。
  - **Permanent Invariant**：① 新增 `*RejectCodes` 或跨聚合守恒/血缘/Saga 逻辑的 Glue 切片不得豁免规约；② Tier-0 零容忍拦截 `UnsafeTraversableMethods`（`.head`/`.min` 等）、`.take(...)` 前缀截取弱断言变体及同包重复私有辅助函数；③ 测试 Actor 桩必须捕获并断言出站命令关键安全/守恒/血缘标志并配至少 1 条真实目标 Actor 往返测试；④ 规划器/注册表/SPI 须覆盖 `1L`/`0L` 合法下边界与部分恢复临界态，且 `--tier2` 对高危 `ARITHMETIC`/`RELATIONAL_BOUNDARY`/`BOOLEAN_CONNECTOR` 存活变异执行 `--max-high-risk-survived 0`。

---

### 4. 效能与模型配比优化建议（Efficiency & Model Routing）

1. **切片粒度继续保持 `W2b4-07a` 标杆（已见效）**：
   - 5 生产文件（`<=567` LOC）+ 4 测试文件（`<=1,193` LOC）使 `--tier2` 稳定在 `16.5m`、worker `rc=124` 归零。后续 `W2b4-07b`（`CustodyDeliveryCoordinator` + `CustodyDeliveryState` + `CustodyDeliveryBootstrap`）务必守住 `<= 6` 生产文件、每文件 `<= 600` LOC、测试按场景拆 `< 1,200` LOC。
2. **审查模型阶梯与增量复审（最高 ROI，可立省 ~700k–900k tok / 切片）**：
   - 本轮全部 6 次审查均钉死 `gemini-4-neon-high`，共耗 **1.66M tokens（占全轮 63.1%）**，其中 2 次 0 缺陷 `APPROVE` 复审（`code` Run2 Att2 `283.0k`、`harden` Run2 Att2 `227.5k`）就烧掉 **510.5k tokens**。
   - **建议路由**：
     - 首审（`attempt == 1`）保持 `gemini-4-neon-high`；
     - `attempt >= 2` 复审强制切**增量复审上下文**（只喂前轮 Findings + 增量 diff），且当 `harden` `attempt >= 2` 仅涉及 `test-gap` 且 `--tier2`（含 `--max-high-risk-survived 0`）全绿时，路由降级至 `gemini-4-neon-medium` / `flash` 核验 Findings 闭合清单，预计复审 token 下降 **45%–55%**，审查总占比由 `63.1%` 压至 `<= 40%`。
3. **测试范围（`slice_spec`）与 `harden` Worker 瘦身**：
   - 当前 `slice_spec`（`CustodyDeliveryFoundationUnitSpec CustodyDeliveryExecutorUnitSpec Custody*Spec Equipment*Spec Lot*Spec`）导致每次 `--tier1` 固定跑 `~5.02m`（4 次累计 `20.06m`），且 `W2b4-07a` 后期拆分出的 `CustodyDeliveryReBatchHardeningSpec` / `CustodyDeliveryReBatchPrecheckSpec` 仅靠 `Custody*Spec` 通配覆盖。建议 `code` 迭代阶段允许 worker 定向只跑 `CustodyDelivery*Spec`（`< 90s`），仅在提交前门禁跑全量 `slice_spec`。
   - `harden` worker 本轮耗 `16.80m`（36.7k out tok），强烈提示 worker 内部运行了慢速全量测试/变异；通过向 worker 注入精确单文件 `--targets <file>` 变异命令并禁跑 `--tier2`，可将 `harden` worker 从 `16.80m` 压至 **`<= 5–6m`**。
   - 落地同提交 `--tier2` 门禁缓存后，可避免类似本轮 `harden` Run 1→Run 2 的 `15.91m` 重复空跑。

---

### 5. 待人类参与讨论与拍板议题（Human Discussion Agenda）

1. **【P0 · 止债决策】是否在启动 `W2b4-07b` 之前，安排一个独立短窗口（~1–2h）一次性落地已顺延 4 波的 Pipeline/Gate 基础设施改造？**
   - 包含：① 同 diff 门禁缓存（立省 `15.9m+`/次中断）；② `attempt >= 2` 增量复审 + 审查模型阶梯（审查占比 `63.1% → <=40%`）；③ Feedback Ledger 剥离 Attack Matrix 提取 `### 3. Findings` + 修复 `round_feedback_count`；④ `--tier2` 高危存活变异阻断 + Tier-0 新增 3 条 hygiene 规则。
   - 若不先止债，`W2b4-07b`（状态机更复杂的 `CustodyDeliveryCoordinator`）极可能重演 `63%+` 审查占比与多轮 REJECT。
2. **【P0 · 规约准入决策】`W2b4-07b`（`CustodyDeliveryCoordinator` + `CustodyDeliveryState` + `CustodyDeliveryBootstrap`）当前在 `.pipeline/slices.json` 仍标为 `slice_kind: "infra"`, `stages: ["code", "harden"]`, `ears_files: []`——是否升级为先过轻量 `specify`（含 `BatchLifecycle/TransferPhase` 状态机闭环与出箱幂等/回滚契约）？**
   - `W2b4-07a` 已经证明：跳过 `specify` 的高逻辑密度 Glue 切片会导致 `code` approve 率跌至 `25%` 并浪费 3 轮重审；`W2b4-07b` 引入显式 `BatchLifecycle/TransferPhase` ADT，强烈建议补齐轻量规约再进 `code`。
3. **【P1 · 代码卫生小清理】`CustodyDeliveryExecutors.scala:36` 与 `CustodyDeliveryReBatchExecutor.scala:40` 存在完全相同的 `formatAskFailure` 私有函数副本——是否在本轮签收后随 `W2b4-07b` 顺手收敛至 `CustodyDeliveryModel`/`CustodyDeliveryPlanner`（或立刻补一个微提交）？**
4. **【P1 · `AGENTS.md` 行数预算】登记 `R-41` 将触及 `AGENTS.md` ≤ 150 行硬约束——是否同意把已完全沉入 Tier-0 确定性门禁的早期条目（如 `R-05`、`R-15`、`R-16`）在 `AGENTS.md` 合并索引（详表完整保留在 `monarch_guardrails_catalog.md`）以腾出空间？**

---

### 6. Dashboard 持续改进时间线标准产出（`improvements_entries`）

```json improvements_entries
[
  {
    "date": "2026-12-30",
    "link": "specifier",
    "problem": "回填 W2b4-05/06 切片与规约改进：拆分为 W2b4-07a(5 生产文件/+2,376 prod LOC)成功将 --tier2 由 42-47m 压至 15.9-16.9m(均 16.52m)且 rc=124 归零(0/4)，但将含 30 个新 *RejectCodes、Split/Merge I-10 血缘与 Saga 预检逻辑的 W2b4-07a 标为 infra(ears_files=[])跳过 specify，致 code approve 率由 33.3% 跌至 25.0%(1/4，3 轮 REJECT 共 14 code-defect + 3 test-gap)",
    "fix": "在 ../.agents/skills/ub-mode-workflow/SKILL.md、AGENTS.md、scripts/verify-p0-contract.mjs 与 ../metarch-truthsrc/lib/ears/ 收紧 infra 豁免边界，强制新增 *RejectCodes 或跨聚合守恒/血缘/状态机逻辑的 Glue 切片(含 W2b4-07b)先落轻量契约矩阵与拒码 1:1 校验，登记 R-41",
    "expect": "yield(code reviewer approve率)↑（由 25.0% 提升至 >=50%），消除无规约 Glue 切片 14 项级 code-defect 逃逸，cost(tok/rule)↓"
  },
  {
    "date": "2026-12-30",
    "link": "gate",
    "problem": "回填 W2b4-05/06 门禁改进：--tier2 保持 100%(3/3)，但 harden approve 率由 100%(W2b4-06)回落至 50.0%(1/2)——ActorBackedReBatchExecutor#17(- -> +)/#23(<= -> <)、Executors#25/#101(>=1L -> >1L)及双文件复制的 formatAskFailure 存活变异穿透 --tier2，且 r.take(prefix.length) shouldBe prefix 绕过 startWith 弱断言禁令、3 处 .head/.min 迟至 79.99s sbt 才被 Scapegoat 拦截",
    "fix": "在 scripts/monarch-persistence-gate.sh 接入 Tier-0 传感器(HYGIENE_UNSAFE_TRAVERSABLE_METHOD、HYGIENE_WEAK_ASSERTION_PREFIX_SLICE、HYGIENE_DUPLICATE_LOCAL_HELPER、HYGIENE_PASSIVE_ACTOR_STUB)，并在 --tier2 变异门禁启用高危 ARITHMETIC/RELATIONAL_BOUNDARY/BOOLEAN_CONNECTOR --max-high-risk-survived 0 与 R-41 双夹具下边界法则",
    "expect": "yield(harden reviewer approve率)↑（由 50.0% 恢复至 >=85%），将 Scapegoat 与高危存活变异返工前置拦截，cycle(min/rule)↓"
  },
  {
    "date": "2026-12-30",
    "link": "pipeline",
    "problem": "回填 W2b4-04/05/06 pipeline 改进连续 4 波未完全兑现：rc=124 与 rc=3 维持 0%(0/4)，但同 diff 门禁缓存仍未落地致 W2b4-07a harden Run1(15.91m)中断后 Run2 原样重跑 --tier2(16.75m)纯浪费 15.91m，且 harden Run2 Att2 worker 修复 4 项 test-gap 仍耗时 16.80m(较 W2b4-04 17.61m/W2b4-05 17.3m 几乎持平，未达 <=5-6m 目标)",
    "fix": "在启动 W2b4-07b 前优先落地 monarch_pipeline.py 基于 (HEAD, git_status_hash, gate_cmd) 的同提交门禁缓存，并向 harden worker 注入精确存活变异行号与单文件 --targets 命令，在 .pipeline/prompts/harden.md 硬禁 worker 内跑全量 --tier2",
    "expect": "cycle(min/rule)↓（harden worker 由 16.8m 压至 <=6m，消除中断重启 15.9m+ 重复 --tier2，单轮总耗时由 154m 降至 <=85m）"
  },
  {
    "date": "2026-12-30",
    "link": "reviewer",
    "problem": "回填 W2b4-04/05/06 审查优化连续 4 波未兑现：W2b4-07a 审查 token 占比仍高达 63.1%(1.66M/2.62M tok，与 W2b4-05 63.5%/W2b4-06 63.25% 持平，远高于 <=40% 目标)，code Att3(343.1k, +33.6%)与 Run2 Att2 0 缺陷 APPROVE(283.0k, +10.2%)均高于首审(256.9k)，harden Att2 0 缺陷 APPROVE(227.5k)仅降 12.3% 且全部 6 审钉死 gemini-4-neon-high",
    "fix": "在启动 W2b4-07b 前合入 monarch_pipeline.py 与 .pipeline/prompts/code_reviewer.md、harden_reviewer.md 的 attempt>=2 增量复审上下文裁剪(仅注前轮 Findings 与增量 diff)，并对 --tier2 全绿且仅核验 test-gap 的 harden 复审启用低成本模型阶梯",
    "expect": "cost(tok/rule)↓（复审 token 降 45%-55%，审查总占比由 63.1% 压至 <=40%），同时维持 yield 稳定"
  },
  {
    "date": "2026-12-30",
    "link": "ledger",
    "problem": "回填 W2b4-04/05/06 ledger 修复连续 4 波未兑现：run_id 对齐维持 100%(18/18 行)，但 W2b4-07a 全部 4 次 reviewer REJECT(14.9k-23.3k 字符)仍因未剥离 10-Dimension Attack Matrix 被 8,000 字符截断丢失 Findings #1-#5(>70% 缺陷正文)，slices.json 的 round_feedback_count 仍为 0(实际 5 条)，且 Run1 Att1/Run2 Att1 handoff 修改缺 audit.jsonl worker 账单",
    "fix": "在 monarch_pipeline.py 实装按 '### 3. Findings' 段落提取写入 Feedback Ledger(剥离覆盖表与 Attack Matrix、上限提至 12,000 字符)、修复 round_feedback_count 持久化计数，并为 handoff/重跑入口补齐 audit.jsonl 遥测记录",
    "expect": "Ring 5 缺陷正文与全轮耗时/token 账单覆盖率由 <30% 升至 100%，看板与自动复盘统计零失真"
  }
]
```

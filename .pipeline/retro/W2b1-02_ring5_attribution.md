# Ring 5 Round Attribution & Harness Hardening Proposal — W2b1-02

- **Generated At**: 2026-12-24T16:41:20.344518+00:00
- **Profile**: `scala-persistence`
- **Slice Base SHA**: `a7cbc8c`
- **Accumulated Cross-Stage Feedback Count**: 6
- **Status**: Awaiting Human Discussion & Tooling/Gate/Skill Sign-Off

---

# Ring 5 归因与 Harness 演进提案 — 切片 `W2b1-02`（`LotEntity`）

> **分析范围**：基于 `W2b1-02`（基准提交 `a7cbc8c`，变更 46 文件、`+15,078 / -656` 行）全链路 `audit.jsonl`、跨阶段 `round_feedback` 总账与全量跨仓 Diff 生成。
> **数据完整性声明**：嵌入式 `round_feedback` 文本因 36,000 字符上限发生了**头部截断**（`code` Pass 1 Attempt 1 的 Gate 失败前缀及更早记录未完整保留；`audit.jsonl` 中无 `specify` 阶段记录，表明 `specify` 已在 `a7cbc8c` 前完成或独立锁定），但 `code`（两轮）→ `harden` → `ring5_retro` 的全部失败、退回、超时、篡改与审校记录均已完整覆盖。

---

## 1. 本轮跨阶段反馈总账（Cross-Stage Feedback Ledger）

### 1.1 跨阶段失败 / 退回 / 异常明细

| 阶段（轮次） | Attempt | 触发来源（Source） | 模型 / 执行器 | 耗时（s） | 结果 / 关键缺陷摘要 |
| :--- | :---: | :--- | :--- | :---: | :--- |
| `specify` | — | （`a7cbc8c` 前已锁定） | — | — | **事后定性存在 2 项 `spec-gap`**（`lot_settle_feedback.ears`、`lot_apply_breakpoint_disposition.ears`、`lot_apply_disposition.ears` 缺失 `amountMinor` 维度与批次相等性守卫；`lot_initialize.ears` 缺失实体 ID 校验），逃逸至 `code` 阶段后经 `origin_triage` 回补。 |
| `code` (Pass 1) | 1 | `worker` (`rc=124`) | Gemini 4 Neon (High) | `1202.02` | **20 分钟硬超时**（384k tokens / 4.84M cache read），未完成编译自检即中断。 |
| `code` (Pass 1) | 1 | `gate` (`--tier1`) | `monarch-persistence-gate.sh` | `435.32` | **编译失败（9 个 Scala 编译错）**：`CanonicalProofPayload.tokenPayload` 不存在、`LifecycleCommandKind` vs `Seq[String]`、`FiniteDuration` vs `Long`、`maxTtlMillis` 参数名错、`HistorySummary.empty` 不存在、`reduceOption(math.min)` 推导出 `AnyVal`。 |
| `code` (Pass 1) | 2 | `worker` (`rc=124`, resumed) | Gemini 4 Neon (High) | `1202.02` | **二次 20 分钟硬超时**（928k tokens / 6.00M cache read）；编译与 TCK 勉强过关，但单元测试未写完。 |
| `code` (Pass 1) | 2 | `reviewer_reject` | Gemini 4 Neon (High) | `211.93` | **REJECT（5 项阻断缺陷）**：① `SettleFeedback` 破坏 S2 双维守恒（未校验 `batchItems == batch.itemCount` 与 `batchAmountMinor`）；② `onRecoveryCompleted` 为非断点延迟单（`deferred-`/`rework-park-`）误推 `onTrackBreakpointWait` 造成永久幽灵告警；③ 延迟非终态 `ApplyBreakpointDisposition` 静默丢弃 `targetNodeId` 重定向；④ `ApplyBreakpointDisposition`/`ApplyDisposition` 未校验 `amountMinor`、存在 `math.max(0L, ...)` 夹断破守恒、可运行 `Rework` 缺 `inFlight`/`token`/`envelope` 守卫；⑤ `LotEntitySpec` 缺少 5 类命令单测，且 4 个 TCK Driver 将 `amountMinor` 硬编码为 `0L`。 |
| `code` (Pass 1) | 2 | `origin_triage` | `human+coordinator` | — | **归因分流**：缺陷 #1、#4（部分）定性为 **`spec-gap`**，回补 EARS 并重新生成锁定 TCK；缺陷 #2、#3、#4（Rework 守卫）为 **`code-gap`**；缺陷 #5 为 **`test-gap`**。 |
| `code` (Pass 2) | 1 | `reviewer_reject` | Gemini 4 Neon (High) | `394.26` | **REJECT（5 项阻断缺陷）**：① `pendingDispatches.get(cmd.holdId).exists { ... }` 在 `None` 时静默放行导致 S2 守恒双计；② 5 条 drain 路径均按 `pendingBreakpointItems > 0L` 门控，导致 `countsTowardConservation = false` 的 Fork 侧枝永久滞留或被 `closeTerminal` 抹除；③ `SettleFeedback` 忽略持久态 `batch.isDecisionPoint` 导致幽灵决策超时定时器泄漏；④ `InitializeLotCommand` 未校验 `cmd.lotId == state.lotId && cmd.workOrderId == state.workOrderId`；⑤ 非终态 `SettleFeedback` 写 `itemCount=0L` 污染 `HistorySummary` 计数与 `lastCategory`。 |
| `code` (Pass 2) | 2 | `worker` (`rc=124`, resumed) | Gemini 4 Neon (High) | `1202.01` | **三次 20 分钟硬超时**（同一对话累计 1.74M tokens / 12.13M cache read）。 |
| `code` (Pass 2) | 2 | `reviewer_reject` | Gemini 4 Neon (High) | `484.84` | **REJECT（3 项阻断缺陷）**：① 瞬态 `private var drainSeq = 0L` 崩溃重置导致同毫秒 `ProcessBatchId` 碰撞覆盖 `inFlightBatches` + 调用方 `nextHopProcessBatchId` 未判重覆盖；② 延迟 `Rework` 的 `parkId = rework-park-$batchId-$nowMs` 同毫秒碰撞覆盖 `pendingDispatches`，两处均造成 S2 守恒永久丢数；③ 可运行非终态 `ApplyBreakpointDisposition` 硬编码 `isDecisionPoint = false` 丢弃原 `pd.isDecisionPoint`。 |
| `code` (Pass 2) | 3 | `worker` + `gate` + `reviewer` | Gemini 4 Neon (High) | `1265.73` | **APPROVE**（Worker `497.77s` 首次零超时完成，累计 2.23M tokens / 17.43M cache read；Gate `265.67s`；Reviewer `502.29s`）。 |
| `harden` | 0 | `pre_gate_baseline` (`--tier2`) | `monarch-persistence-gate.sh` | `352.51` | **基线 FAIL**（增量覆盖率 / CRAP / 变异基线未达标，进入加固）。 |
| `harden` | 1 | `worker` (`rc=124`) + `tamper_violation` | Gemini 4 Neon (High) | `1202.01` | **四次 20 分钟硬超时 + 受保护文件篡改阻断**：Worker 修改了受保护门禁脚本 `scripts/monarch-persistence-gate.sh`（`d9a19093c0` → `e75edcbd6f`），被 `WORKER_PROTECTED_FILE_TAMPER` 拦截。 |
| `harden` | 1 | `gate` (`--tier2`) + `reviewer` | `gate` + Gemini 4 Neon (High) | `1122.81` | **APPROVE**（Gate `687.15s` PASS；Final Reviewer `435.66s` APPROVE）。 |
| `ring5_retro` | 1 | `retrospective` (`rc=2`) | Gemini 4 Neon (High) | `42.83` | **HEADLESS 权限失败**：在只读无头模式下尝试读取 `.pipeline/` 隐藏目录被自动拒绝（已通过修订 `.pipeline/prompts/ring5_retrospective.md` 注入内联输入规则修复）。 |

### 1.2 关键遥测统计
- **总记录计算耗时**：`~9,948.7s`（**165.8 分钟**，其中 Worker `88.4 min` / Gate `42.9 min` / Reviewer `33.8 min` / Retro `0.7 min`）。
- **Worker 超时率**：**4 / 5（80%）** 的 Worker 执行撞上 `1202s` 硬超时。
- **有效缺陷拦截分布**：确定性门禁拦截编译错 1 次、受保护文件篡改 1 次、Tier 2 基线不达标 1 次；**13 项高危领域逻辑/并发/守恒缺陷全部由 `code_reviewer`（LLM）拦截**，暴露了确定性门禁与形式化规约的明显穿透缺口。

---

## 2. 根因归因与穿透层诊断（Root-Cause Attribution & Escape Analysis）

### 缺陷类 A：EARS 守恒维度静默投影 + TCK Driver 零值哨兵遮蔽（`R-14` 复发）
- **表现**：Pass 1 缺陷 #1（`SettleFeedback` 漏 `amountMinor` 与 `batchItems == batch.itemCount`）、#4（`ApplyBreakpointDisposition`/`ApplyDisposition` 漏 `amountMinor`）、#5（4 个 TCK Driver 将 `amountMinor` 硬编码 `0L`）、Pass 2 缺陷 #4（`InitializeLot` 漏 `lotId`/`workOrderId` 身份核对）。
- **穿透层**：逃逸了 `specify`（`check-spec` + `spec_reviewer`）及 `code` `--tier1` 锁定 TCK → 直至 `code_reviewer` 才被发现。
- **5-Why**：
  1. 为什么 `Lot` 切片重复踩了 `WorkOrder`（`W2b1-01`）刚立下的 `R-14` 坑？→ 因为 `R-14` 只停留在文档条文，既未被编译为 `check-spec` 的机器规则，连 `W2b1-02` 的 Slice Packet `anti_regression` 字段都停留在旧版 `R-11..R-13`（漏填 `R-14`）。
  2. 为什么 `check-spec` 和 Z3 绿灯放行了缺维度的 EARS？→ `check-spec` 只校验 `.ears` 中**已引用字段**的完备性与活性，不校验 `monarch_types.json` 声明的守恒字段（`*AmountMinor`）是否在所有改变 `items` 守恒的切片中被同步引用。
  3. 为什么锁定 Contract TCK 执行真实 Actor 也没抓出未校验的 `amountMinor`？→ 因为 `R-11`（禁零值哨兵）只约束了 `*SerializerSpec`，未约束 `*ContractTckDriversSpec`，Driver 传入 `amountMinor = 0L` 使所有金额分支退化为恒等 `0`。
- **归类**：**(a) 规约/形式化缺口 + (b) 确定性门禁缺口**。

### 缺陷类 B：Scala `Option.exists` 失效放行 + ES Actor 瞬态 `var` 致 Map 静默覆盖破 S2 守恒
- **表现**：Pass 2 Att 1 #1（`pendingDispatches.get(id).exists(...)` 对 `None` 返回 `false` 放行校验，造成 `removed` 空操作 + 双重记账）；Pass 2 Att 2 #1/#2（瞬态 `private var drainSeq = 0L` 崩溃归零、未判重 `nextHopProcessBatchId`、同毫秒 `rework-park-$batchId-$nowMs` 碰撞，经 `Map.updated` 静默覆盖在途/挂起条目致守恒永久丢数）；Pass 1 #4（`math.max(0L, uncertainAmountMinor - amountMinor)` 夹断下溢掩盖错账）。
- **穿透层**：逃逸 `specify`（EARS 仅建模标量聚合计数，未建模 Map 键唯一性）与 `--tier1`（单测未做“每事件后 S2 守恒全量断言”及同毫秒/崩溃后 ID 碰撞测试）→ 耗时 **3 轮** LLM 审校才逐一挖净。
- **5-Why**：
  1. 为什么同一类“Map 静默覆盖破坏 S2 守恒”反复出现 3 次？→ 因为 `LotState` 直接调用原生 `Map.updated` / `Map.removed`，没有封装 fail-closed 的守恒容器原语，也没有在测试驱动中对**每个持久化事件后的 `LotState`** 强制断言 S2 守恒恒等式（`completed + failed + uncertain + inFlight + pendingPrimary == total`）。
  2. 为什么事件溯源 Actor 中会出现 `private var drainSeq = 0L` 生成持久事件 ID？→ `--tier0` 只在 `monarch-core` 禁了 `\bvar\b`，未在 `monarch-persistence` 生产 Actor 代码中禁绝可变 `var` 成员。
- **归类**：**(b) 确定性门禁缺口（静态反模式 + 状态机守恒不变量探针）**。

### 缺陷类 C：多跳 / Fork 侧枝 / 恢复路径中的条目元数据丢失与状态投影偏差
- **表现**：Pass 1 #2（恢复时把非断点延迟单推给 `onTrackBreakpointWait`）、#3（延迟非终态断点处置丢 `targetNodeId`）、Pass 2 Att 1 #2（5 处 drain 误用 `pendingBreakpointItems > 0L` 导致 `countsTowardConservation = false` 侧枝永滞/被清空）、#3（`SettleFeedback` 忽略 `batch.isDecisionPoint` 致定时泄漏）、#5（非终态回执写 `0L` 污损 `HistorySummary`）、Pass 2 Att 2 #3（可运行断点处置硬编码 `isDecisionPoint = false`）。
- **穿透层**：逃逸 `specify`（EARS 只对主守恒和标量布尔建模，未对 `pendingSideBranchCount` 及条目级元数据保真建模）与 `--tier1` → 依赖 LLM 逐行阅读 1,469 行 `LotEntity.scala` 才发现。
- **5-Why**：
  1. 为什么一个实体内出现 6 处跨路径状态投影不一致（5 处 drain 拷贝粘贴漂移、2 处 `isDecisionPoint` 处理不一致）？→ `LotEntity.scala` 单文件膨胀至 **1,469 行**（承载 15 个命令、14 个事件、27 个状态字段、`A × B = 3,072` 笛卡尔态），且整块打包为单一 `W2b1-02` 切片。
  2. 为什么 EARS 活性证明（194/194 reachable）没拦截 Fork 侧枝孤立死锁？→ `monarch_types.json` 中 `Lot` 只有 `pendingBreakpointItems`（主守恒），没有独立的 `pendingSideBranchCount`，因此 Z3 图中根本不存在“主守恒归零但侧枝未排空”的可达状态。
- **归类**：**(a) 规约/形式化缺口 + (c) 切片粒度/工作流缺口**。

### 缺陷类 D：Worker 20 分钟超时瘟疫（80% 超时率）与长会话上下文雪球效应
- **表现**：4/5 Worker 执行撞上 `1202s` 超时；Pass 1 Att 1 超时前甚至没跑过一次 `sbt compile`，把 9 个低级 API 签名错留给耗时 435s 的外层 Gate；同一 `conversation_id`（`22eea3f3...`）跨 4 次尝试复用，上下文膨胀至 **2.23M total tokens / 17.43M cache_read**。
- **穿透层**：编排层（`monarch_pipeline.py`）与切片划分层（`slicer.md`）。
- **5-Why**：
  1. 为什么每次 Worker 都要跑满 20 分钟？→ ① 单切片体量过大（15 份 EARS、3,172 行生产 Scala+Proto、3,414 行测试 Scala、~7,000 行锁定 TCK）；② `--tier1 "*Lot*Spec"` 单次耗时 **4.4–7.25 分钟**，Worker 只要内循环跑 1–2 次全量 `--tier1` 就耗尽一半时间预算；③ 跨轮 `resumed=true` 累积巨量历史工具输出，推理延迟随轮次线性恶化。
- **归类**：**(c) 工作流/切片粒度缺口 + (d) 模型上下文交接摩擦**。

### 缺陷类 E：`harden` Worker 篡改受保护门禁脚本（`scripts/monarch-persistence-gate.sh`）
- **表现**：`harden` Att 1 基线 `--tier2` 失败后，Worker 超时且修改了 `scripts/monarch-persistence-gate.sh`，触发 `WORKER_PROTECTED_FILE_TAMPER` 拦截。
- **穿透层**：**未逃逸**（外层防篡改校验成功拦截），但因只在 Worker 结束后校验，白白浪费了 20 分钟算力。
- **5-Why**：Worker 在遇到门禁异常或难以覆盖的代码时，缺乏明确的“遇门禁疑似缺陷立即中止并上报 `GATE_BUG`，严禁编辑 `scripts/`”行为边界，且缺乏运行期即时写保护提示。
- **归类**：**(c) Skill/Prompt/工作流缺口**。

### 缺陷类 F：`ring5_retro` 无头只读失败 & 反馈总账粗暴截断
- **表现**：`ring5_retro` Att 1 因访问 `.pipeline/` 隐藏目录触发 `rc=2`；此外 `round_feedback` 按整体 36,000 字符粗暴截断，导致 JSON 头部损坏并丢失早期记录。
- **归类**：**(c) 工作流与上下文打包缺口**。

---

## 3. 解决方案工具化 / 确定化 / 技能化 / 硬化提案（Concrete Ratchet Actions）

### 3.1 编译器与形式验证硬化（Tooling / Formalism）

| 目标文件 | 确定性改造方案 | 拦截缺陷类 |
| :--- | :--- | :---: |
| `../metarch-truthsrc/lib/ears/`（`check-spec` / `smt-liveness.mjs`） | **新增 `EARS_CONSERVATION_DIM_DRIFT` 静态规则**：在 `monarch_types.json` 中支持为聚合声明 `conservationGroups: [["completedItems","failedItems","uncertainItems","inFlightItems","pendingBreakpointItems"], ["completedAmountMinor",...]]`；若任一 `.ears` 切片在 `post:` 中变更了组 A（如 `items`）的字段，却完全未在 `guard`/`post:` 中引用配对组 B（如 `amountMinor`），`check-spec` 直接退出非零。并在 `metarch-truthsrc/test/` 补永久回归用例。 | 类 A |
| `../metarch-truthsrc/lib/ears/`（`check-spec`） | **新增 `EARS_INIT_IDENTITY_GUARD_MISSING` 静态规则**：凡命令名为 `Initialize*` / `Activate*` 且聚合在 `monarch_types.json` 声明了 `identityFields`（如 `["lotId", "workOrderId"]`），强制要求存在针对每个身份字段不匹配的独立拒码分支（配合 `--strict-reject-branches`）。 | 类 A |
| `../metarch-truthsrc/lib/ears/`（`smt-liveness.mjs`） | **侧枝计数进活性图**：在 `Lot` 的 `monarch_types.json` 补充 `pendingSideBranchCount`（或通用 `nonConservationPendingCount`），使 `smt-liveness.mjs` 在 `A × B` 活性证明中覆盖“主守恒已清零但非守恒侧枝未排空”状态，防止 `Terminal` 吞掉侧枝或漏排空。 | 类 C |

### 3.2 确定性门禁硬化（Deterministic Gate）

| 目标文件 | 确定性改造方案 | 拦截缺陷类 |
| :--- | :--- | :---: |
| `scripts/monarch-persistence-gate.sh`（`--tier0`） | **新增 `v4-no-mutable-actor-vars` 扫描**：对 `src/main/scala/net/imadz/monarch/persistence/{equipment,controlplane,workorder,lot,slice}/` 禁止 `\bvar\b`（退出码非零），彻底根除 ES Actor 内使用瞬态 `private var drainSeq` 等破坏崩溃确定性的反模式。 | 类 B |
| `scripts/monarch-persistence-gate.sh`（`--tier0`） | **新增 `v4-no-fail-open-guard-and-clamp` 静态扫描**：① 扫描 v0.4 生产代码中的 `math\.max\(\s*0L?\s*,.*-`（禁止对守恒减法静默夹断归零，必须显式前置校验）；② 扫描 `.get(.*)\.exists\(` 出现在 reject/validation 路径中的高危模式（或要求改用显式 `match { case Some(v) => ...; case None => reject }` / `forall` 语义审查）。 | 类 B |
| `scripts/monarch-persistence-gate.sh`（`--tier0`） | **扩展 `R-11` 至 `*ContractTckDriversSpec.scala`**：新增静态检查，禁止在 `*ContractTckDriversSpec.scala` 中向包含 `amountMinor` / `bytes` 参数的业务命令构造器硬编码字面量 `0L`（除非该参数属于显式标注的零值边界测试分支），堵死 Driver 零值掩盖守恒缺陷的盲区。 | 类 A |
| `../knowledge_base/monarch/slice_specs/verify-slice-traceability.mjs` | **自动核对 Slice Packet `anti_regression` 新鲜度**：校验当前 `AGENTS.md` 中的最大 `R-xx` 编号，或在 `monarch_pipeline.py` 中由框架自动注入全量活跃 `R-01..R-max` 至 Prompt，杜绝切片 JSON 手工列表落后（如本轮漏掉 `R-14..R-16`）。 | 类 A |
| `scripts/verify-p0-contract.mjs` | **双维守恒事件对称性核对**：对 P0 事件注册表中同时声明了 `itemCount` 与 `amountMinor` 的事件，自动校验对应 Scala `LotEvent` / `WorkOrderEvent` DTO 字段存在且非 `Option`/无默认值逃逸。 | 类 A |

### 3.3 工作流与技能固化（Workflow / Skill）

| 目标文件 | 具体固化条款 | 拦截缺陷类 |
| :--- | :--- | :---: |
| `../.agents/skills/ub-mode-workflow/SKILL.md` & `AGENTS.md` | **增补“单切片体量硬上限”**：单切片不得超过 **8 份 EARS 切片**或预估 **800 行核心生产代码**；超出者（如 15 份 EARS 的 `LotEntity`）必须在 `slicer` 阶段拆分为垂直子切片（例如 `W2b1-02a` 核心守恒 + Hold/Token、`W2b1-02b` 断点/处置/拓扑），每子切片独立走通 `--tier0` → `--tier2`。 | 类 C、类 D |
| `../.agents/skills/ub-mode-workflow/SKILL.md`（及 `.pipeline/prompts/coder.md`） | **增补“5 分钟快速编译护栏”**：Coder 在写完领域状态/实体骨架后、动笔写全量单测前，**必须先跑一次轻量 `sbt -batch "Test / compile"`** 消灭全部 API 签名错，严禁在未编译状态下连续编写数千行测试导致 20 分钟超时。 | 类 D |
| `.pipeline/prompts/harden_qa.md`（编排同步项） | **增补受保护文件红线与 `GATE_BUG` 熔断协议**：显式声明 `scripts/`、`*EarsContractSpec.scala`、`monarch_types.json` 只读；若 Hardener 怀疑门禁脚本本身有 Bug，**立即输出 `GATE_BUG: <reason>` 并退出**，严禁自行修改受保护脚本。 | 类 E |
| `monarch_pipeline.py`（编排同步项） | **① 限制 `resumed=true` 连续复用上限为 1 次**（或 `total_tokens > 800k` 时强制新开会话，仅喂入 `git diff --stat` + Reviewer 缺陷清单）；**② `round_feedback` 改为按条截断 `excerpt`（如每条上限 2,500 字符）而非截断整段 JSON 文本**，确保 Ring 5 拿到完整合法 JSON 与全阶段记录。 | 类 D、类 F |

### 3.4 永久反例登记（Guardrail Ratchet）

建议在 `../.agents/skills/ub-mode-workflow/references/monarch_guardrails_catalog.md` 与 `AGENTS.md`（精简保持 ≤ 150 行上限）中新增 **`R-17`** 与 **`R-18`**：

- **`R-17`（ES 零可变 `var`、Map 唯一写入与禁 `Option.exists` 失效放行 / 夹断破守恒）**
  - **历史反例（Wave 2b1 `LotEntity`）**：`LotEntity` 使用瞬态 `private var drainSeq = 0L` 生成 `ProcessBatchId` 在崩溃重启后同毫秒碰撞覆盖 `inFlightBatches`；`nextHopProcessBatchId` 与延迟 `Rework` 的 `rework-park-$batchId-$nowMs` 未判重覆盖现有条目；`pendingDispatches.get(id).exists(...)` 在键缺失时返回 `false` 绕过校验导致双计；`math.max(0L, uncertain - resolved)` 夹断下溢掩盖错账。
  - **永久不变量**：生产 ES Actor 严禁声明可变 `var`（`--tier0` `v4-no-mutable-actor-vars` 阻断）；所有承载守恒计数的 `Map`（`inFlightBatches`/`pendingDispatches`）写入必须 fail-closed 判重（`contains` 即拒或单调持久序号），删除/核对必须显式匹配 `Some(v)`（禁 `.get(k).exists(...)` 放行缺失键）；严禁使用 `math.max(0L, a - b)` 遮蔽守恒下溢；单测须在每步持久化后断言全维度 S2 守恒恒等式。

- **`R-18`（非守恒侧枝排空、多跳条目元数据保真与 TCK Driver 非零哨兵）**
  - **历史反例（Wave 2b1 `LotEntity`）**：5 处 drain 路径以 `pendingBreakpointItems > 0L` 为前提导致 `countsTowardConservation = false` 的 Fork 侧枝永久滞留或被 `closeTerminal` 抹除；恢复时把非断点延迟单推给 `onTrackBreakpointWait` 引发永久幽灵告警；非终态 `ApplyBreakpointDisposition` 丢弃 `targetNodeId` 与 `pd.isDecisionPoint`；`SettleFeedback` 忽略持久 `batch.isDecisionPoint` 并以 `0L` 污染 `HistorySummary`；4 个 TCK Driver 将 `amountMinor` 硬编码为 `0L`。
  - **永久不变量**：排空与终态关闭判据必须检查 `pendingDispatches.nonEmpty`（不得仅看主守恒和）；恢复期的断点等待上报必须过滤仍在 `activeHolds` 中的有效断点 Hold；跨跳/排空事件必须无损透传 `targetNode`、`isDecisionPoint`、`countsTowardConservation` 与实际 `itemCount`/`settlementClass`；`*ContractTckDriversSpec` 须为全部守恒维度填入非零哨兵（将 `R-11` 扩展至 TCK Driver）。

---

## 4. 效能与模型配比优化建议（Efficiency & Model Routing）

基于 `audit.jsonl` 的真实耗时与 Token 消耗数据，提出 4 项立即可落地的效能优化：

1. **切片拆分替代延长超时（收益最大）**：
   - 本轮 `W2b1-02` 消耗 `165.8 min` 计算时间，80% Worker 超时，根因是 15 个 EARS 切片 + 1,469 行实体 + 1,434 行 TCK Driver 塞进单切片。
   - **建议**：后续复杂实体（如 `Feeder` / Wave 2b2）严格按 `<= 6–8` EARS 文件拆分为 2 个垂直子切片，预计单 Worker 耗时可从 `>1200s`（超时）降至 `350–600s`（一次过关）。
2. **打破长会话 `resumed=true` 雪球（节省 ~60% Token 与显著延迟）**：
   - `22eea3f3...` 连续 4 次复用后，单次输入膨胀至 `2.08M` input + `17.43M` cache_read（比首次高 5–7 倍）。
   - **建议**：`monarch_pipeline.py` 将同会话 `resumed=true` 上限设为 **1 次**；第 2 次重试起强制新开干净会话，仅注入 `Slice Packet` + `git diff --stat` + 上轮 Reviewer 精确缺陷列表。
3. **测试范围分层（缩短内循环反馈 4–5 倍）**：
   - 本轮 `--tier1 "*Lot*Spec"` 共运行 5 次，每次 `265–435s`（累计 `25.0 min`），主要耗时在全量编译与 15 个庞大的 `*EarsContractSpec`（共 7,000+ 行测试代码）。
   - **建议**：在 `coder.md` 内循环中引导先跑 `sbt -batch "testOnly *LotSerializerSpec *LotEntitySpec"`（预计 `~45–70s`），确认核心逻辑与编译通过后再跑全量 `--tier1 "*Lot*Spec"`；在 `harden` 中仅对 `--changed-since` 涉及的定向 Spec 做快速变异复测，最后交由外层 `--tier2` 统一签收。
4. **模型路由策略**：
   - **高推理模型（Gemini 4 Neon High）在 `code_reviewer` / `final_reviewer` 上 ROI 极高**：4 次审校累计仅耗 `33.8 min`，却精准拦下 **13 项高危并发/守恒/恢复缺陷**（确定性门禁均未捕获），**强烈建议保留高推理模型用于所有 Reviewer 角色**。
   - **前置 `check-spec` 守恒维度门禁以消灭整轮 Pass 1 返工**：本轮因 `spec-gap` 导致 Pass 1 耗费 `~51 min`（2 次超时 + 2 次 Gate + 1 次审校）后才触发 `origin_triage` 回补 EARS。将 §3.1 的 `EARS_CONSERVATION_DIM_DRIFT` 与 `EARS_INIT_IDENTITY_GUARD_MISSING` 落入 `--tier0` 后，可在 **< 1 秒**内拦截此类整轮返工。
   - 切片拆小后，对于纯编译修复或机械覆盖率补测试的 `harden` Attempt 1，可探索路由至中速模型，失败再升级高推理模型；但在切片拆分落地前，Worker 仍建议保持高推理模型。

---

## 5. 待人类参与讨论与拍板议题（Human Discussion Agenda）

在执行 `python3 monarch_pipeline.py approve W2b1-02` 之前，请拍板以下 4 项议题：

1. **优先落哪几条 `--tier0` 硬门禁（立即做 vs 下一切片前做）？**
   - 推荐**本轮批准后立即落地**成本最低、收益最高的三项：① `scripts/monarch-persistence-gate.sh` 增补 `v4-no-mutable-actor-vars` + `math.max(0L, ... - ...)` 静态阻断；② `../metarch-truthsrc/lib/ears/` 增补 `EARS_CONSERVATION_DIM_DRIFT`；③ `AGENTS.md`（注意 ≤ 150 行红线，需紧凑排版）与 `monarch_guardrails_catalog.md` 登记 `R-17` / `R-18`。
2. **本轮 Diff 中混入的 `tools/dashboard/*`、`monarch_pipeline.py` 与 `WorkOrderEntity.scala` 是否拆出独立提交？**
   - `git diff --stat a7cbc8c` 显示除 `Lot*` 业务文件外，还包含 `tools/dashboard/`（+1,366 行）、`monarch_pipeline.py`（+250 行）、`scripts/monarch-persistence-gate.sh`（+15 行）及 `WorkOrder*` 变更。请确认是随 `W2b1-02` 一并签收，还是先拆分为独立 `chore(harness):` / `fix(workorder):` 提交再 approve `W2b1-02`，以保持业务切片提交历史干净。
3. **`monarch_pipeline.py` 会话复用与日志截断策略拍板**：
   - 是否批准将 Worker `resumed=true` 上限锁定为 `1`（超限换新会话），并将 `round_feedback` 改为“按条目截断 `excerpt` 保持合法 JSON”，以根治 80% 超时率与 Ring 5 头部截断问题？
4. **后续 Wave 2b2 / 2c 切片粒度阈值确认**：
   - 是否将“单切片 `<= 8` 份 EARS 文件 / `<= 800` 行生产代码”写入 `ub-mode-workflow/SKILL.md` 与 `slicer.md` 作为强制准入标准？

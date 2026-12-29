# Ring 5 Round Attribution & Harness Hardening Proposal — W2b4-03

- **Generated At**: 2026-12-29T18:08:54.208548+00:00
- **Profile**: `scala-persistence`
- **Slice Base SHA**: `7b11763`
- **Accumulated Cross-Stage Feedback Count**: 3
- **Status**: Awaiting Human Discussion & Tooling/Gate/Skill Sign-Off

---

# Ring 5 归因与 Harness 演进分析报告 — `W2b4-03` (`CustodyReBatch`)

- **分析切片**：`W2b4-03` — `CustodyReBatch` Explicit Lineage-Preserving Saga ES Aggregate & Protobuf（9 Locked TCKs）
- **变更范围**：`7b11763..bcee81d`（18 files, `+6,462 / -6` LOC；其中 8 个生产 Scala 文件共 2,698 LOC，单文件最高 553 LOC；5 个测试 Scala 文件共 3,564 LOC，单文件最高 1,136 LOC）
- **执行阶段**：`code` → `harden`（`specify` 阶段已于前置规约切片完成，本轮未运行）
- **核心结论**：本轮 **0 个生产逻辑缺陷（`prod-bug = 0/8`）**、**0 次 `--tier1` 门禁失败（`3/3` 全绿）**、**0 次 `rc=124` worker 超时（`0/5`）**，证明 `R-34` / `R-35` 生产护栏已见效；但全部 3 次人工审查 REJECT 均源于 **测试盲区（`test-gap = 8/8`）**，叠加 1 次 `--tier2` Scoverage JVM OOM（`tool_fault`）与 1 次 `rc=3` 冷启动中断，导致总活跃耗时达 **122.84 min**、审查 Token 消耗（`1.31M`）反超 Worker（`1.06M`）。

---

### 1. 本轮跨阶段反馈总账（Cross-Stage Feedback Ledger）

| 阶段 | 轮次 / 尝试 | 来源 | 模型 / 门禁 | 耗时 | Token（不含 cache） | 缺陷摘要与来源分类 |
| :--- | :---: | :--- | :--- | :---: | :---: | :--- |
| `specify` | — | 未运行 | — | — | — | 前置切片已完成，本轮 0 失败 |
| `code` | Att 1 | `reviewer_reject` | `gemini-4-neon-high` | `356.96s` (5.95m) | `289,394` | **REJECT (`4` findings, `test-gap: 4`)**：[CustodyReBatchSpec.scala](file:///Users/zhongdj/Workspaces/mad-polaris/monarch-persistence/src/test/scala/net/imadz/monarch/persistence/custody/CustodyReBatchSpec.scala#L628-L802) 对 `terminalRecord` 使用 `.getClass.getSimpleName` 弱断言忽略负载字段，且 3 条 `ResolveReBatchVerification` 终态路径完全漏断言 `terminalRecord` |
| `code` | Att 2 | `reviewer_reject` | `gemini-4-neon-high` | `429.58s` (7.16m) | `327,649` | **REJECT (`2` findings, `test-gap: 2`)**：① 缺失"实体 ID 与命令 ID 同为空白 `ReBatchId("   ")`"的单字段去遮蔽扰动用例；② `State.toView(hook)` 对等循环（L900–L910）漏断言 `v.driverHookActive`，放过 `verification.isClear &&` 删改 |
| `code` | Att 3 | `reviewer_approve` | `gemini-4-neon-high` | `295.41s` (4.92m) | `279,569` | **APPROVE (`0` findings)** |
| `harden` | Run1 Att 0 | `pre_gate_baseline` | `--tier2` (`sbt_coverage_test`) | `510.95s` (8.52m) | — | **FAIL (`rc=1`, `tool_fault`)**：Scoverage 插桩单测阶段 JVM 堆内存不足 OOM；随后补入 [.jvmopts](file:///Users/zhongdj/Workspaces/mad-polaris/monarch-persistence/.jvmopts) 与 [monarch-persistence-gate.sh](file:///Users/zhongdj/Workspaces/mad-polaris/monarch-persistence/scripts/monarch-persistence-gate.sh#L18) `SBT_OPTS` `-Xmx4G` 底线 |
| `harden` | Run1 Att 1 | `worker` 异常终止 | `gemini-4-neon-high` | `34.71s` (0.58m) | `78,118` | **ABORT (`rc=3`, `resumed=false`)**：在 `pre_gate_baseline` `tool_fault` 后被派发，冷启动 34.7s 触发瞬态 `rc=3` 未自动重试，流程停摆 ~4.8m 等待人工介入重启（PID `95545` → `18849`） |
| `harden` | Run2 Att 1 | `reviewer_reject` | `gemini-4-neon-high` | `209.99s` (3.50m) | `229,556` | **REJECT (`2` findings, `test-gap: 2`)**：`--tier2` 虽过底线，但核心运行壳 [CustodyReBatch.scala](file:///Users/zhongdj/Workspaces/mad-polaris/monarch-persistence/src/main/scala/net/imadz/monarch/persistence/custody/CustodyReBatch.scala) 仍留 **5 个非等价存活变异体**：`#12`（L132 `LockingSources` 已激活时重复 `ReconcileReBatchRecoveryCommand` 的 `compareAndSet(false,true)`）、`#8/#19`（锁超时 `nowMs == deadline` 精确边界）、`#22`（补偿重试 `nowMs == deadline` 精确边界）、`#4`（`safeRemainingDelayMillis` `Long.MaxValue` 饱和边界） |
| `harden` | Run2 Att 2 | `reviewer_approve` | `gemini-4-neon-high` | `165.83s` (2.76m) | `186,360` | **APPROVE (`0` findings)** |

**本轮总指标汇总**：
- **活跃总耗时**：`7,370.46s`（**122.84 min**，含重启间隔壁钟 ~127.6 min）——门禁占 `40.9%`（`3,015.01s`）、Worker 占 `39.3%`（`2,897.68s`）、Reviewer 占 `19.8%`（`1,457.77s`）。
- **总 Token（非 cache）**：`2,369,003`（Worker `1,056,475` = `44.6%`，Reviewer `1,312,528` = **`55.4%`**；总 `cache_read` `23.02M`，单次峰值 `7.46M`，`resumed=false` 零雪球）。
- **良率**：`code` approve 率 **`33.3% (1/3)`**，`harden` approve 率 **`50.0% (1/2)`**，全轮 **`40.0% (2/5)`**；`--tier1` 一次通过率 **`100% (3/3)`**；生产代码缺陷 **`0`**。

---

### 2. 根因归因与穿透层诊断（Root-Cause Attribution & Escape Analysis）

#### 缺陷类 1：类名反射弱断言逃逸（`code` Att1，`test-gap`）
- **5-Why**：
  1. 为什么逃到 `code` Reviewer？[CustodyReBatchSpec.scala](file:///Users/zhongdj/Workspaces/mad-polaris/monarch-persistence/src/test/scala/net/imadz/monarch/persistence/custody/CustodyReBatchSpec.scala#L628-L662) 用 `_.getClass.getSimpleName == "AbortedAfterCompensation"` 规避校验 `completedAtMillis`/`reason`，且 3 条验证终态路径漏断言 `terminalRecord`。
  2. 为什么 `--tier0` 弱断言门禁未拦截？`v4-no-weak-assertions` / `scala-hygiene-gate.mjs` 仅扫描 `isRight|isLeft|include(|startWith|\.asInstanceOf` 与 `.fold(_ => false, _ => true)`，未覆盖反射/类型标签变体（`.getClass.getSimpleName` / `.getClass.getName` / `.productPrefix` / `.isInstanceOf[`）。
  3. 为什么 Coder 用了这种写法？未在终态路径测试注入确定性时钟，导致精确构造 `ReBatchTerminalRecord` 困难而退化为只比对类名。
- **穿透层与归类**：**(b) Deterministic Gate Gap**（弱断言正则存在等价绕过口）+ **(c) Skill/Prompt Gap**（未强制终态路径注入确定性时钟并断言完整 `terminalRecord`）。

#### 缺陷类 2：复合守卫遮蔽 & `State.toView` 漏验字段（`code` Att2，`test-gap`）
- **5-Why**：
  1. 为什么 `code` Att2 又出现 2 个新 `test-gap`（挤牙膏式两轮返工）？
     - 复合身份校验 `entityReBatchId == cmd.reBatchId && cmd.reBatchId.value.trim.nonEmpty` 中，只要常规测试传入不同 ID 就会先命中前项，只有构造 `entityReBatchId == cmd.reBatchId == ReBatchId("   ")` 才能去遮蔽测试后项；
     - `State.toView(hook)` 对等循环逐字段手写断言时漏写了 `v.driverHookActive`，导致删掉 `verification.isClear &&` 仍全绿。
  2. 为什么逃过 `--tier1`？`--tier1` 不跑变异测试；逐字段断言而非整对象 `View(...)` 等值比较不会因缺字段报编译错；EARS Contract TCK 未针对"同值空白 ID"自动生成去遮蔽用例。
  3. 为什么 `code` Reviewer Att1 没一次抓完？首轮发现 4 处显性终态缺口后认知预算消耗殆尽，次轮重审才暴露更深层的遮蔽与漏字段问题。
- **穿透层与归类**：**(a) Spec/Formalism Gap**（复合守卫未自动派生去遮蔽负例）+ **(b) Deterministic Gate Gap**（未静态检查 `toView` 断言的字段完备性）+ **(c) Skill/Prompt Gap**（未将 `R-35` 序列化器去遮蔽原则推广到 `CommandLogic`）。

#### 缺陷类 3：定时器精确截止边界与恢复重入幂等性 5 个非等价存活变异体（`harden` Att1，`test-gap`）
- **5-Why**：
  1. 为什么通过 `pre_gate_baseline (--tier2)` 却被 `harden` Reviewer REJECT？`R-35` 单文件底线（`EventSourcedBehavior >= 80%`）已防住 `W2b4-02` 的 65% 悬崖，[CustodyReBatch.scala](file:///Users/zhongdj/Workspaces/mad-polaris/monarch-persistence/src/main/scala/net/imadz/monarch/persistence/custody/CustodyReBatch.scala) 达标过线；但因 `pre_gate_baseline` 返回 `rc=0`，流水线**跳过了 `harden worker`** 直接送审，5 个非等价存活变异体（`#12` `compareAndSet` 重入、`#8/#19/#22` `nowMs < deadline` 精确截止、`#4` `safeRemainingDelayMillis` 饱和边界）全由 LLM Reviewer 人工捞出并触发二次 `13.6m` `--tier2`。
  2. 为什么每个新定时器聚合反复长出相同的 `#4/#8/#19/#22` 变异体？`safeDeadlineMillis` / `safeRemainingDelayMillis` 在 [CustodyReBatch.scala](file:///Users/zhongdj/Workspaces/mad-polaris/monarch-persistence/src/main/scala/net/imadz/monarch/persistence/custody/CustodyReBatch.scala#L43-L58) 中被各聚合**原地复制一份**（违背"一个功能只做一份"铁律），每复制一次就重新制造一遍边界变异面。
- **穿透层与归类**：**(b) Deterministic Gate & Architecture Gap**（缺共享定时器数学单一真源；`--tier2` 绿灯未识别高危非等价边界存活模式）+ **(c) Workflow Gap**（`pre_gate_baseline` 过底线但有明显非等价边界存活时直接送审，引发昂贵二次 `--tier2`）。

#### 缺陷类 4：Scoverage JVM OOM（`tool_fault`）+ 盲派 Worker + `rc=3` 未重试 + `run_id` 缺失（Pipeline / Infra）
- **5-Why**：
  1. 为什么 `pre_gate_baseline` 跑 8.52m 后 OOM？Wave 2b4 增至 6 个聚合后，全量插桩测试超出默认 sbt JVM 堆上限，仓内无 `.jvmopts` 且 `monarch-persistence-gate.sh` 未设 `SBT_OPTS` 默认底线（本轮已补 `-Xmx4G`）。
  2. 为什么 `tool_fault` 后还启动了 `harden worker` 并撞 `rc=3`？流水线未区分 `tool_fault`（基础设施故障）与 `code/test_fault`，仍派发 LLM worker；且 `W2b4-02` 提案的"冷启动 `rc=3` 自动重试"与"`worker/reviewer` 补齐 `run_id`"尚未实装到 `monarch_pipeline.py`。
- **穿透层与归类**：**(b) Deterministic Gate/Infra Gap**（JVM 堆底线缺失）+ **(d) Pipeline / Telemetry Friction**（`tool_fault` 未熔断、`W2b4-02` 两项 pipeline/ledger 改进未落地）。

---

### 3. 解决方案工具化 / 确定化 / 技能化 / 硬化提案（Concrete Ratchet Actions）

#### 1) 编译器与形式验证硬化（Tooling / Formalism）
- **目标文件**：[../metarch-truthsrc/lib/ears/](file:///Users/zhongdj/Workspaces/mad-polaris/metarch-truthsrc/lib/ears/)（`test-ir.mjs`、`scala-contract-tck.mjs`）+ `../metarch-truthsrc/test/` 永久回归测试
- **硬化动作**：
  1. **复合前置守卫去遮蔽负例合成**：当同一前置条件包含等值守卫与非空守卫（如 `entityId == cmd.id && nonBlank(cmd.id)`）时，自动额外发射一条"满足前项但违反后项"的扰动用例（`entityId == cmd.id == "   "`），确保不会在 `CommandLogic` 层被遮蔽。
  2. **时间截止精确边界 TCK 模板**：凡含 `TimeElapsed` / `deadline` 的 EARS 定时器切片，在生成 `.feature` / `*EarsContractSpec.scala` 时强制同时包含 `nowMs == deadline - 1`（自动重挂不触发）与 `nowMs == deadline`（立即触发）两条精确边界样例。

#### 2) 确定性门禁与单一真源硬化（Deterministic Gate）
- **目标文件**：[scripts/monarch-persistence-gate.sh](file:///Users/zhongdj/Workspaces/mad-polaris/monarch-persistence/scripts/monarch-persistence-gate.sh)、`scripts/scala-hygiene-gate.mjs`、`scripts/scala-mutation-gate.mjs`、[../knowledge_base/monarch/slice_specs/verify-slice-traceability.mjs](file:///Users/zhongdj/Workspaces/mad-polaris/knowledge_base/monarch/slice_specs/verify-slice-traceability.mjs)
- **硬化动作**：
  1. **弱断言禁令扩容（Tier 0 秒级拦截）**：在 `monarch-persistence-gate.sh` 弱断言扫描与 `scala-hygiene-gate.mjs` 新增规则 `HYGIENE_WEAK_ASSERTION_CLASS_TAG`，对所有 v0.4 `*Spec.scala` 零容忍拦截 `\.getClass\.getSimpleName`、`\.getClass\.getName`、`\.productPrefix`、`\.isInstanceOf\[`（允许在生产日志/异常格式化如 `formatFailure` 中使用，严禁出现在测试断言文件）。
  2. **抽取共享纯函数单一真源（消除重复变异面）**：将 [CustodyReBatch.scala](file:///Users/zhongdj/Workspaces/mad-polaris/monarch-persistence/src/main/scala/net/imadz/monarch/persistence/custody/CustodyReBatch.scala#L43-L58) 与 `DeliveryTransfer` 等聚合各自复制的 `safeDeadlineMillis` / `safeRemainingDelayMillis` 合并抽取为唯一真源（如 `net.imadz.monarch.persistence.common.MonarchTimerMath`），单点维持 100% 变异击杀，并在 `scala-hygiene-gate.mjs` 拦截各聚合私自复制 `def safeDeadlineMillis|def safeRemainingDelayMillis`。
  3. **高危非等价存活变异体标注**：在 `scripts/scala-mutation-gate.mjs` 对存活变异体增加模式分类标签——凡命中 `nowMs < deadline`（`< -> <=`）或 `compareAndSet(false, true)` 的存活体标为 `[HIGH_RISK_NON_EQUIVALENT]` 并在摘要 JSON 中输出 `highRiskSurvivors` 计数，供 `harden` 流水线决策。
  4. **Tier-0 校验 `.jvmopts` 堆底线**：在 `monarch-persistence-gate.sh --tier0` 校验 `.jvmopts` 存在且 `-Xmx >= 4G`，永久防止 Scoverage OOM 回归。

#### 3) 工作流与技能固化（Workflow / Skill / Pipeline）
- **目标文件**：[../.agents/skills/ub-mode-workflow/SKILL.md](file:///Users/zhongdj/Workspaces/mad-polaris/.agents/skills/ub-mode-workflow/SKILL.md)、[AGENTS.md](file:///Users/zhongdj/Workspaces/mad-polaris/monarch-persistence/AGENTS.md)、`monarch_pipeline.py`、`.pipeline/prompts/harden.md`
- **硬化动作**：
  1. **`SKILL.md` Step 2 Coder 提交前 `test-gap` 四项必检（直击 `code` 33.3% approve 率瓶颈）**：
     - 终态路径测试必注入确定性时钟并断言完整 `terminalRecord` 案例类全值；
     - 复合身份守卫必测"同值空白 ID"去遮蔽单字段扰动；
     - `State.toView(hook)` 对等测试必对比完整 `View(...)` 或显式断言全部派生字段（含 `VerificationRequired` 下 `driverHookActive == false`）；
     - 含 `TimerScheduler` + `RecoveryCompleted` 的运行壳必测 `nowMs == deadline` 精确截止边界与 `driverHookActive == true` 下重入 `Reconcile*RecoveryCommand` 幂等不重驱。
  2. **`monarch_pipeline.py` 三项确定性修复（含补齐 `W2b4-02` 未落地的 2 项）**：
     - **实装**冷启动 `rc=3`（`resumed=false` 且 `elapsed < 90s`）自动退避重试（最多 2 次）；
     - **实装**所有 `worker` / `reviewer` 审计行写入 `run_id`；
     - **新增** `pre_gate_baseline` 遇 `failure_kind == "tool_fault"` 时立即熔断挂起，严禁盲派 `harden worker`；遇 `rc == 0` 但 `highRiskSurvivors > 0` 时自动先走 `harden worker` 消杀再送审。
  3. **`.pipeline/prompts/harden.md` 禁止 worker 内重型门禁循环**：严禁 `harden worker` 在内部运行完整 `--tier2` 或多文件全量变异，仅允许针对被点名的单个目标文件跑 `sbt "testOnly *<TargetSpec>"` 与 `node scripts/scala-mutation-gate.mjs --targets <single-file>`，将 `harden` 补丁回合耗时从 `14m` 压回 `<= 5m`。

#### 4) 永久反例登记（Guardrail Ratchet — 拟定 `R-36`）
建议同步追加至 [monarch_guardrails_catalog.md](file:///Users/zhongdj/Workspaces/mad-polaris/.agents/skills/ub-mode-workflow/references/monarch_guardrails_catalog.md) §2B 与 [AGENTS.md](file:///Users/zhongdj/Workspaces/mad-polaris/monarch-persistence/AGENTS.md) §4（注意保持 `AGENTS.md <= 150` 行预算，必要时微缩旧条目表述）：

- **`R-36`（类名反射弱断言禁令、复合 ID 去遮蔽、视图全字段对等、定时器精确截止/共享真源与 Scoverage 堆底线）**：
  - **反例（Wave 2b4 `W2b4-03`）**：`CustodyReBatchSpec` 以 `.getClass.getSimpleName` 跳过 `terminalRecord` 负载与时间校验并漏测 `ResolveReBatchVerification` 终态记录；复合身份守卫漏测 `entityId == cmd.id == "   "` 去遮蔽扰动；`toView` 矩阵漏断言 `driverHookActive` 放过 `verification.isClear &&` 删改；各聚合复制 `safeDeadlineMillis`/`safeRemainingDelayMillis` 且漏测 `nowMs == deadline` 与恢复重入幂等导致 `CustodyReBatch.scala` 遗留 5 个非等价存活变异体；Scoverage 因缺 `-Xmx4G` 堆底线 OOM。
  - **永久不变式**：`*Spec.scala` 严禁 `.getClass.getSimpleName`/`.getClass.getName`/`.productPrefix`/`.isInstanceOf[` 弱断言（Tier-0 拦截），终态路径必注确定性时钟断言完整 `terminalRecord`；复合守卫必配同值空白 ID 去遮蔽扰动；`toView(hook)` 对等必断言完整 `View` 字段（含 `driverHookActive`）；定时器截止/剩余延迟计算收归单一共享纯函数且运行壳必测 `nowMs == deadline` 与恢复重入幂等；仓内锁定 `.jvmopts` + `SBT_OPTS -Xmx4G` 且 `pre_gate_baseline` `tool_fault` 快速熔断。

---

### 4. 效能与模型配比优化建议（Efficiency & Model Routing）

1. **解决“审查 Token 反超开发（55.4% vs 44.6%）”的杠杆点**：
   - 本轮 5 次审查全用 `gemini-4-neon-high`，共耗 **`1.31M` tok**，但 **100% 发现均为机械可检的 `test-gap`**（0 生产 Bug）。与其在 Reviewer 降级模型冒漏审风险，不如将上述 4 类高频 `test-gap`（反射弱断言、视图漏字段、精确截止边界、共享定时器工具）前置为 Tier-0 静态门禁 + Coder 提交前自检，将 `code` 轮次从 `3` 轮压到 `1–2` 轮、`harden` 压到 `1` 轮，直接削减 **`~450k–650k` tok（-35% ~ -50% 审查成本）** 与 **~30–40 min** 周期。
2. **审查通过确认轮次（Verification-Only Re-Review）的轻量路由试点**：
   - 当上一轮 REJECT 的 `findings_by_origin` 为 **100% `test-gap`**、且新一轮 `git diff` **0 行生产代码改动**（纯 `*Spec.scala` 补测试，如本轮 `code` Att3 与 `harden` Att2，分别耗时 `4.92m / 280k tok` 和 `2.76m / 186k tok`）时，可在保持门禁绿灯前提下，试点将复审切换为中等推理档或仅审查增量 diff + 逐条核销清单，预计复审成本下降 `40%+` 且零生产回归风险。
3. **遏制 `harden worker` 14.06m 慢操作**：
   - `harden` Run2 Att2 仅补 5 处断言（`16.8k` output tok）却耗时 `843.76s`（14.06m），随后流水线又跑了 `817.57s`（13.63m）`--tier2`，等于**单次微修花费 27.7 分钟**。强制 `harden` worker 只跑单文件 `testOnly` + `--targets <single-file>` 变异可将 worker 压缩至 `<= 4–5 min`，单次返工净省 ~10 min。
4. **单切片粒度结论**：
   - `W2b4-03`（9 Locked TCKs / 6.4k LOC）保持了 `0%` `rc=124` 超时与稳定的 `13.6m` `--tier2`，再次验证 `<= 10` TCK 切分策略（`R-34`）合理，后续切片（`W2b4-04+`）继续沿用。

---

### 5. 待人类参与讨论与拍板议题（Human Discussion Agenda）

在执行 `python3 monarch_pipeline.py approve W2b4-03` 前，请拍板以下 4 项决策：

1. **共享定时器边界计算单一真源（`MonarchTimerMath`）落地时机**：是否批准在 `W2b4-04` 开工前先做一个极小重构提交，将 `DeliveryTransfer` / `CustodyReBatch` 重复的 `safeDeadlineMillis` / `safeRemainingDelayMillis` 合并至唯一共享纯函数（100% 变异击杀），并用静态门禁禁止后续聚合复制？
2. **`W2b4-02` 未落地的 2 项 `monarch_pipeline.py` 修复 + `tool_fault` 熔断**：是否立即补齐（① 冷启动 `rc=3` 2 次自动重试；② `worker`/`reviewer` 补写 `run_id`；③ `pre_gate_baseline` `tool_fault` 熔断不派 worker），避免 `W2b4-04` 再次出现人工重启和审计断链？
3. **纯测试修复复审的轻量路由策略**：对于"上一轮 100% `test-gap` + 本轮生产代码 0 行 diff"的复审轮次（如 `code` Att3 / `harden` Att2），是否允许从全量重审切换为"增量 diff + 逐条核销清单"模式以压降 55.4% 的审查 Token 占比？
4. **`AGENTS.md` 行数预算（`<= 150` 行锁定）与 `R-36` 合入**：`AGENTS.md` 当前已接近 150 行上限，登记 `R-36` 时是否同意将历史稳定条目（如早期 `R-01..R-10` 中已 100% 下沉为 Tier-0 门禁的条款）在 `AGENTS.md` 索引层做紧凑合并（完整反例保留在 `monarch_guardrails_catalog.md`）以严格守住 `<= 150` 行硬约束？

---

### 6. Dashboard 持续改进时间线标准产出（`improvements_entries`）

```json improvements_entries
[
  {
    "date": "2026-12-29",
    "link": "gate",
    "problem": "W2b4-03 harden pre_gate_baseline(--tier2) 在 sbt_coverage_test 运行 510.95s 后因默认 JVM 堆不足触发 Scoverage OOM(tool_fault)，中断流程并连带触发 1 次无效 harden worker 派发(78k tok)",
    "fix": "在 .jvmopts 与 scripts/monarch-persistence-gate.sh 固化 SBT_OPTS=-Xmx4G 堆底线(bcee81d)，并在 --tier0 增加 .jvmopts 堆底线校验与 monarch_pipeline.py 对 tool_fault 快速熔断",
    "expect": "cycle(min/rule)↓（消除 8.5m OOM 浪费与无效 worker 派发），--tier2 基础设施一次通过率↑"
  },
  {
    "date": "2026-12-29",
    "link": "gate",
    "problem": "回填 W2b4-02 门禁硬化：W2b4-03 生产缺陷归零(0/8)、--tier1 一次通过率升至 100%(3/3, 均 4.81m)、65% 单文件变异悬崖消失已兑现；新暴露 code Att1 的 .getClass.getSimpleName 弱断言逃过正则，且各聚合复制 safeDeadlineMillis/safeRemainingDelayMillis 致 harden Att1 再留 5 个定时器边界与恢复重入非等价存活变异体",
    "fix": "在 scripts/monarch-persistence-gate.sh 与 scripts/scala-hygiene-gate.mjs 将 .getClass.getSimpleName/.productPrefix/.isInstanceOf 纳入 Tier-0 弱断言禁令，抽取共享定时器边界计算单一真源并在 AGENTS.md/monarch_guardrails_catalog.md 登记 R-36",
    "expect": "yield(code/harden reviewer approve率)↑（向 >=50% 收敛），消除重复定时器边界变异返工，cost(tok/rule)↓"
  },
  {
    "date": "2026-12-29",
    "link": "reviewer",
    "problem": "回填 W2b4-02 审查改进：code approve 率仍停在 33.3%(1/3，未达 >=50%)且 code 审查消耗由 840k 略升至 897k tok（全轮审查占总 token 55.4%），全部 8 项驳回(code 6 + harden 2)均为 test-gap（同值空白 ID 遮蔽、toView 漏验 driverHookActive、nowMs==deadline 与恢复重入未测）",
    "fix": "在 ../.agents/skills/ub-mode-workflow/SKILL.md 固化终态全值/复合 ID 去遮蔽/toView 全字段/精确截止边界与恢复重入自检清单，并在 ../metarch-truthsrc/lib/ears/ 自动合成复合 ID 与时间截止边界 TCK 用例",
    "expect": "yield(code reviewer approve率)↑（突破 >=50%），cost(tok/rule)↓（压降审查 token 占比）"
  },
  {
    "date": "2026-12-29",
    "link": "pipeline",
    "problem": "回填 W2b4-02 pipeline 修复：worker rc=124 超时率维持 0.0%(0/5) 已兑现，但冷启动 rc=3 自动重试未生效（W2b4-03 harden Att1 34.71s/252k cache 撞 rc=3 仍中断）；另 harden Att2 仅补 5 处断言耗时 14.06m(843.8s)，疑似 worker 内重复跑重型 sbt/变异命令",
    "fix": "在 monarch_pipeline.py 实装冷启动 rc=3(resumed=false 且 <90s)最多 2 次自动退避重试，并在 .pipeline/prompts/harden.md 严限仅跑单文件定向 testOnly 与 --targets 变异",
    "expect": "cycle(min/rule)↓（harden worker 耗时由 14m 降至 <=5m 并消除 rc=3 人工等待），无人值守通过率↑"
  },
  {
    "date": "2026-12-29",
    "link": "ledger",
    "problem": "回填 W2b4-02 ledger 修复：harden reviewer findings_by_origin 100% 覆盖已兑现，但全部 10 条 worker/reviewer 审计行仍缺失 run_id（仅 gate/pre_gate_baseline 有 run_id），致 W2b4-03 harden Run1(95545) 与 Run2(18849) 跨重启轮次仍需人工按时间戳拼接",
    "fix": "在 monarch_pipeline.py 审计写入入口为所有 worker 与 reviewer 事件强制补齐 run_id 字段",
    "expect": "ledger 跨重启轮次可审计性达 100%，自动化看板指标归因零手工拼接"
  }
]
```

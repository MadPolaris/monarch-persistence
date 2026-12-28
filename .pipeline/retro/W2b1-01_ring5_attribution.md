# Ring 5 Round Attribution & Harness Hardening Proposal — W2b1-01

- **Generated At**: 2026-12-24T07:49:59.455724+00:00
- **Profile**: `scala-persistence`
- **Slice Base SHA**: `bb06beb`
- **Accumulated Cross-Stage Feedback Count**: 6
- **Status**: Awaiting Human Discussion & Tooling/Gate/Skill Sign-Off

---

# Ring 5 Attribution & Harness Evolution Proposal — Slice `W2b1-01` (`WorkOrderEntity`)

> **Mode**: Strict Read-Only Analysis | **Base SHA**: `bb06beb` | **Stages Executed**: `code` (3 attempts) → `harden` (3 quota-failed + 2 post-failover attempts) *(note: `specify` was locked in wave-wide `W2b1-00`)*

---

## 1. 本轮跨阶段反馈总账（Cross-Stage Feedback Ledger）

| Stage | Attempt | Phase / Source | Model | Elapsed (s) | Outcome | Defect / Event Summary |
| :--- | :---: | :--- | :--- | ---: | :---: | :--- |
| `specify` | — | *(Inherited from `W2b1-00`)* | — | — | `LOCKED` | 7 `WorkOrder` `.ears` slices + locked `*EarsContractSpec.scala` |
| `code` | 1 | `worker` (`86492fb0`, fresh) | Gemini 4 Neon (High) | 1,202.02 | `rc=124` (Timeout) | 触达 1200s 硬超时，但已落盘代码恰好通过后续 `--tier1` |
| `code` | 1 | `gate` (`--tier1`) | Deterministic | 178.13 | `PASS` | `--tier0` + `*WorkOrder*Spec` 全绿 |
| `code` | 1 | `reviewer_reject` (`2f614a93`) | Gemini 4 Neon (High) | 533.28 | `REJECT` | **3 项阻塞缺陷**：(1) `upperBoundBytes=None` 绕过字节 CONWIP (`REQ-3.4`/`I-2`)；(2) 正数 `deltaActiveWipBytes` 无上界 & `clearsConwip` 忽略字节余量；(3) `ActivateWorkOrder` 忽略 `workOrderId` / `activationKey` 不匹配 (`REQ-3.2`/`3.3`) |
| `code` | 2 | `worker` (`86492fb0`, resumed) | Gemini 4 Neon (High) | 392.58 | `rc=0` | 修复上述 3 项并补充单测 |
| `code` | 2 | `gate` (`--tier1`) | Deterministic | 177.93 | `PASS` | `--tier0` + `*WorkOrder*Spec` 全绿 |
| `code` | 2 | `reviewer_reject` (`0220b445`) | Gemini 4 Neon (High) | 575.05 | `REJECT` | **2 项阻塞缺陷**：(1) 激活未拒绝负数 `totalRegisteredItems` / `totalRegisteredAmountMinor` (`REQ-3.6`/`I-1`)；(2) [verify-p0-contract.mjs](file:///Users/zhongdj/Workspaces/mad-polaris/monarch-persistence/scripts/verify-p0-contract.mjs) 未接入 `WorkOrderState.scala` 事件对账 (`R-10`) |
| `code` | 3 | `worker` (`86492fb0`, resumed) | Gemini 4 Neon (High) | 508.51 | `rc=0` | 修复负总数拦截并接入 P0 对账 |
| `code` | 3 | `gate` (`--tier1`) | Deterministic | 185.11 | `PASS` | `--tier0` + `*WorkOrder*Spec` 全绿 |
| `code` | 3 | `reviewer` (`24eb50e6`) | Gemini 4 Neon (High) | 491.98 | `APPROVE` | `code` 阶段通过（累计 **4,244.6s / 70.7 min**） |
| `harden` | 1–3 | `worker_error` (`bad31276`) | Gemini 4 Neon (High) | 424.47 | `rc=3` × 3 | `403 insufficient_user_quota` 连续撞墙 3 次（随后中途上线 `auth_failover` 切 `tenant#1`） |
| `harden` | 1 (post) | `worker` (`353568a9`, fresh) | Gemini 4 Neon (High) | 1,202.01 | `rc=124` (Timeout) | 在 Worker 内跑全量 `--tier2` 触达 1200s 硬超时 |
| `harden` | 1 (post) | `gate_fail` (`--tier2`) | Deterministic | 463.46 | `FAIL` | 129/129 单测全绿，但 **Mutation Kill Rate = 70.05% (131/187) < 85%**（`WorkOrderEntity.scala` 69.74% 存活 46；`WorkOrderState.scala` 67.74% 存活 10） |
| `harden` | 2 (post) | `worker` (`353568a9`, resumed) | Gemini 4 Neon (High) | 790.25 | `rc=0` | 补齐边界/金额/字节/零增量变异杀伤用例 |
| `harden` | 2 (post) | `gate` (`--tier2`) | Deterministic | 422.33 | `PASS` | CRAP + Scoverage + MiMa + Mutation >= 85% 全绿 |
| `harden` | 2 (post) | `reviewer` (`f8c9322f`) | Gemini 4 Neon (High) | 622.13 | `APPROVE` | `harden` 阶段通过（累计 **3,924.7s / 65.4 min**） |

**全轮总耗时**：**8,169.2s（136.2 分钟）**，其中 Worker 超时 + 重复跑门禁 + 配额重试消耗了约 **40%+** 的墙钟时间。

---

## 2. 根因归因与穿透层诊断（Root-Cause Attribution & Escape Analysis）

### 缺陷类 A：EARS 维度投影盲区（Shadow-Dimension Escape）— 导致 `code` 两次打回 + `harden` 变异率骤降
- **现象**：Code Attempt 1 的 3 个缺陷（字节 CONWIP 绕过、正 `deltaActiveWipBytes`/字节盲解封、`workOrderId`/`activationKey` 不匹配）与 Attempt 2 的缺陷 #1（负 `totalRegisteredItems`/`totalRegisteredAmountMinor`），**全部穿透了 `specify`（EARS + Z3 + 7 套锁定 Contract TCK）和 `--tier1`**，被迫由耗时 ~9 分钟/次的 LLM Code Reviewer 逐轮人工挑出。
- **5-Why 穿透分析**：
  1. 查阅 [monarch_types.json](file:///Users/zhongdj/Workspaces/mad-polaris/knowledge_base/monarch/slice_specs/monarch_types.json#L4-L88) 与 [work_order_activate.ears](file:///Users/zhongdj/Workspaces/mad-polaris/knowledge_base/monarch/slice_specs/wave_2b1/work_order_activate.ears)、[work_order_advance_feeder_cursor.ears](file:///Users/zhongdj/Workspaces/mad-polaris/knowledge_base/monarch/slice_specs/wave_2b1/work_order_advance_feeder_cursor.ears)、[work_order_update_conwip.ears](file:///Users/zhongdj/Workspaces/mad-polaris/knowledge_base/monarch/slice_specs/wave_2b1/work_order_update_conwip.ears) 可见：EARS 模型**仅建模了 `Items` 单维度**与 `paramMatches` 布尔摘要，完全省略了生产代码中真实存在的 3 个“影子维度”：
     - **Byte 维度**：`activeWipBytes`、`maxInFlightBytes`、`upperBoundBytes`、`deltaActiveWipBytes`；
     - **Amount 维度**：`scannedAmountMinor`、`dispatchedAmountMinor`、`totalRegisteredAmountMinor`、`delta*AmountMinor`；
     - **身份与有限总量守卫**：`workOrderId` / `activationKey` 匹配、`totalRegistered* >= 0`。
  2. 因此 Z3 只证明了 `Items` 投影子空间的守恒，7 套锁定 `*EarsContractSpec.scala` 也只对 `Items` 做了 4 步断言。
  3. **次生灾难（联动 `harden`）**：`harden` Attempt 1 存活的 56 个变异体中，超过半数集中在 `amountMinor`（`WorkOrderState#7,10,12,18,20,26,29,30`；`WorkOrderEntity#60,61,103..114,139..147`）和 `bytes`（`WorkOrderEntity#31,40,47,76,121..124`）——正是 EARS 未建模的影子维度！
- **归因分类**：**(a) Spec/Formalism Gap**（规约投影缺失 + 缺少“生产状态字段/命令守卫 vs EARS 覆盖率”的显式审计）。

### 缺陷类 B：P0 契约验证器与变异门禁的静态白名单漂移（Hardcoded Registry Drift）
- **现象**：Code Attempt 2 缺陷 #2 指出 `WorkOrderState.scala` 已落地但 [verify-p0-contract.mjs](file:///Users/zhongdj/Workspaces/mad-polaris/monarch-persistence/scripts/verify-p0-contract.mjs#L21-L36) 未校验它；同时 [scala-mutation-gate.mjs](file:///Users/zhongdj/Workspaces/mad-polaris/monarch-persistence/scripts/scala-mutation-gate.mjs#L62-L90) 也依赖手写 `PRIMARY_SUITE_BY_BASENAME`（本轮不得不手改补充 `WORKORDER_SUITES`）。
- **5-Why 穿透分析**：两个核心门禁脚本都把聚合列表写死为静态常量，而不是像 [monarch-persistence-gate.sh](file:///Users/zhongdj/Workspaces/mad-polaris/monarch-persistence/scripts/monarch-persistence-gate.sh#L99-L110) 的 `collect_v4_main_files` 那样基于 `V4_SUBPACKAGES` 自动发现。**下一片 `W2b1-02`（`LotEntity`）落地时，同类漏接必然重演。**
- **归因分类**：**(b) Deterministic Gate Gap**。

### 缺陷类 C：Worker 内部重复跑重型 `--tier2` 触发 1200s 硬超时（`rc=124`）与 2x 门禁冗余
- **现象**：`code` Attempt 1（1,202.02s）和 `harden` Attempt 1（1,202.01s）双双撞上 `timeout_sec=1200` 强杀；且 `harden` Worker 跑完一轮 `--tier2`（~460s）后，Pipeline 外部紧接着又跑一轮完全相同的 `--tier2`（463.46s / 422.33s）。
- **5-Why 穿透分析**：
  1. [harden_qa.md](file:///Users/zhongdj/Workspaces/mad-polaris/monarch-persistence/.pipeline/prompts/harden_qa.md#L4-L8) 要求 Worker 自己运行完整的 `./scripts/monarch-persistence-gate.sh --tier2 --changed-since {slice_start_sha}`。
  2. [monarch-persistence-gate.sh](file:///Users/zhongdj/Workspaces/mad-polaris/monarch-persistence/scripts/monarch-persistence-gate.sh#L276-L315) 的 `--tier2` 始终对**全部 v0.4 子包**（16 suites / 129 tests）执行两次 `sbt clean; testOnly`（一次插桩 coverage + 一次无插桩 MiMa），再跑 Warm-JVM 变异（~141s），单次耗时高达 **7–8 分钟**。Worker 在 20 分钟窗口内稍微迭代 2 轮即必然 `rc=124`。
  3. 同时，本轮 `W2b1-01` 的切片 diff 混入了 `monarch_pipeline.py` 与 `.pipeline/pipeline_config.json`（配额 failover 改造）以及门禁脚本改动，导致 Reviewer 侧 diff 被截断 197,750 字符。
- **归因分类**：**(c) Skill/Prompt/Workflow Gap + (d) Harness Orchestration Friction**。

### 缺陷类 D：高维多字段守恒守卫引发 `BOOLEAN_CONNECTOR` 变异体爆炸
- **现象**：`WorkOrderEntity.scala` 的 `validateConwipConservation`（L477–L497）和 `isZeroItemDeltas` / `isZeroAmountAndByteDeltas`（L501–L515）包含 10 项 `&&` / `||` 链，一口气产生 ~30 个 `|| -> &&` / `&& -> ||` 存活变异体。
- **5-Why 穿透分析**：当 10 个平铺字段写成 `a == 0 && b == 0 && ...` 或 `a < 0 || b < 0 || ...` 时，仅靠常规集成场景极难把每个字段“单独非零/单独为负、其余全合规”全部覆盖；相比之下，用 `Seq(...).forall(_ == 0L)` / `Seq(...).exists(_ < 0L)` 或在 Coder 阶段就配好“单字段扰动参数化表驱动测试”，可一次性消除此类变异风暴。
- **归因分类**：**(c) Skill/Prompt Gap（Coder 阶段未预防性构造单字段扰动表测试）**。

---

## 3. 解决方案工具化 / 确定化 / 技能化 / 硬化提案（Concrete Ratchet Actions）

### 1. 编译器与形式验证硬化（Tooling / Formalism）
- **目标文件**：`../metarch-truthsrc/lib/ears/`（`check-spec` 校验器 + `test/` 永久回归测试）
  - **新增规则 `EARS_CONSERVATION_SHADOW_DIM_WARN` / 多维度伴生检查**：支持在 `monarch_types.json` 中为聚合声明 `companionDimensions`（例如 `WorkOrder` 声明 `["items", "amountMinor", "bytes"]`）或要求凡涉及 `Optional` 上界守卫（如 `maxInFlightBytes`）与 `totalRegistered*` 有限总量的命令，必须在 `.ears` 中显式建模对应谓词（不可仅靠 `items` 单维投影放行）。
  - **对 `WorkOrder`（及即将实现的 `Lot`）补齐 EARS 维度**：在 `knowledge_base/monarch/slice_specs/wave_2b1/work_order_*.ears` 与 `monarch_types.json` 中补入 `bytes`（`maxInFlightBytesEnabled`、`upperBoundBytesPresent`、`byteConwipFits`、`deltaActiveWipBytes`）、`identityMatches`（`workOrderId` + `activationKey`）与 `registeredTotalsNonNeg`，使后续所有回归由锁定 `*EarsContractSpec.scala` 机械兜底。

### 2. 确定性门禁硬化（Deterministic Gate）
- **目标文件 1**：[scripts/verify-p0-contract.mjs](file:///Users/zhongdj/Workspaces/mad-polaris/monarch-persistence/scripts/verify-p0-contract.mjs)
  - **自动发现替代静态白名单**：遍历 `monarch_types.json` 的 `aggregates` 键与 `src/main/scala/net/imadz/monarch/persistence/{equipment,controlplane,workorder,lot,slice}/*State.scala`；只要某聚合的 `*State.scala` 文件已存在于磁盘，自动强制执行 `verifyCodeAggregateAlignment`（不再依赖手工添加 `LOT_STATE_PATH`）。这样 `W2b1-02`（`LotState.scala`）一落地即自动受 `--tier0` 保护，彻底杜绝 Defect #2（`R-10` 漏接）。
- **目标文件 2**：[scripts/scala-mutation-gate.mjs](file:///Users/zhongdj/Workspaces/mad-polaris/monarch-persistence/scripts/scala-mutation-gate.mjs)
  - **动态子包测试映射替代手写 `PRIMARY_SUITE_BY_BASENAME`**：当某生产文件未命中显式覆盖表时，自动将其映射到同子包（`workorder` / `lot` / `equipment` / `controlplane` / `slice`）下 `discoverV4Suites` 发现的全部 `*Spec`（含 `*ContractDriverSpec`），无需每个波次手改 `scala-mutation-gate.mjs`。
- **目标文件 3**：[scripts/monarch-persistence-gate.sh](file:///Users/zhongdj/Workspaces/mad-polaris/monarch-persistence/scripts/monarch-persistence-gate.sh)
  - **为 `--tier2` 增加子包快路径选项 `--scope-pkg <pkg>`（或复用 `--tck-scope` 仅在 `--tier2` 阶段收敛 `coverage` / `testOnly` 到目标子包）**，同时保留 `--tier3` 全量全仓运行。预计可将单次 `--tier2` 从 ~440s 压降至 ~220s，直接消除 Worker `rc=124` 超时。
  - **新增 `--tier2-fast-mutate`（跳过重复 `clean; coverage`）供 `harden` Worker 迭代杀变异体使用**：Worker 在开发循环内只跑增量编译 + 定向 `scala-mutation-gate.mjs --targets ...`，仅在交付前交由 Pipeline 跑一次权威完整 `--tier2`，彻底消灭 2× 重复 450s 门禁。

### 3. 工作流与技能固化（Workflow / Skill）
- **目标文件 1**：[../.agents/skills/ub-mode-workflow/SKILL.md](file:///Users/zhongdj/Workspaces/mad-polaris/.agents/skills/ub-mode-workflow/SKILL.md) 与 [AGENTS.md](file:///Users/zhongdj/Workspaces/mad-polaris/monarch-persistence/AGENTS.md)
  - **Step 1 Specifier 增补“多维守恒 & 身份边界防投影清单”**：任何具有多计量维度（`items` / `amountMinor` / `bytes`）或可选上限（`Option[Long]`）的聚合，必须在 Step 1 显式声明：① `Option` 上限激活时缺失对应 `upperBound` 必须 fail-closed；② 结算命令单调/非增维度（如 `deltaActiveWipBytes <= 0`）与解除阻塞条件必须涵盖**全部**活跃维度；③ 激活/幂等命令必须校验完整身份元组（`entityId` + `activationKey` + `paramFingerprint`）及有限总量非负。
- **目标文件 2**：[.pipeline/prompts/coder.md](file:///Users/zhongdj/Workspaces/mad-polaris/monarch-persistence/.pipeline/prompts/coder.md) 与 [.pipeline/prompts/harden_qa.md](file:///Users/zhongdj/Workspaces/mad-polaris/monarch-persistence/.pipeline/prompts/harden_qa.md)
  - **`coder.md`**：增加“单字段隔离扰动表测试（Single-Field Perturbation Table）”要求——凡出现 >= 3 个并列守恒字段（items/amount/bytes）的校验与 `isZero*` 判定，Coder 阶段即用 `Table` / `for` 逐字段构造单维越界/单维非零用例，避免把 40+ 存活变异体甩锅给 `harden`。
  - **`harden_qa.md`**：明确禁止 Worker 在内部反复执行完整 `--tier2`（改用定向 `sbt "testOnly *<Slice>*Spec"` + `node scripts/scala-mutation-gate.mjs --targets <file>` 快速闭环），把完整 `--tier2` 留给 Pipeline 外部最终验证，彻底根治 `rc=124`。
- **目标文件 3**：[.pipeline/prompts/spec_reviewer.md](file:///Users/zhongdj/Workspaces/mad-polaris/monarch-persistence/.pipeline/prompts/spec_reviewer.md)
  - 增加第 5 条硬核清单：**Dimension & Identity Parity Check**——比对基线 `REQ-*` / P0 `I-1..I-10` 与 `.ears` 字段表，凡存在未建模的字节/金额/身份/非负总量维度直接 `REJECT`。

### 4. 永久反例登记（Guardrail Ratchet）
建议在 [monarch_guardrails_catalog.md](file:///Users/zhongdj/Workspaces/mad-polaris/.agents/skills/ub-mode-workflow/references/monarch_guardrails_catalog.md) 与 [AGENTS.md](file:///Users/zhongdj/Workspaces/mad-polaris/monarch-persistence/AGENTS.md) 登记 **`R-14`**：

| # | Counterexample (What Went Wrong) | Permanent Guardrail / Invariant |
| :-: | :--- | :--- |
| **R-14** | **多维 CONWIP/守恒的 EARS 单维投影盲区 + 门禁静态白名单漏接（Wave 2b1 `WorkOrderEntity`）**：EARS 仅建模 `items` 维度，导致 `maxInFlightBytes = Some(_)` 配 `upperBoundBytes = None` 静默绕过字节上限、正 `deltaActiveWipBytes` 突破 `I-2`、`clearsConwip` 忽略字节余量、`ActivateWorkOrder` 忽略 `workOrderId`/`activationKey` 不匹配与负数 `totalRegistered*` 破坏 `I-1`，且 `verify-p0-contract.mjs` 未自动纳入新落地的 `WorkOrderState.scala`（同时引发 56 个金额/字节/连接词变异体存活）。 | ① 凡多维守恒/CONWIP（`items` × `amountMinor` × `bytes`），可选上限激活时缺失对应 `upperBound` 必须 fail-closed，解除阻塞必须同时校验所有活跃维度，激活/幂等必须校验完整身份元组与非负有限总量；② `verify-p0-contract.mjs` 与 `scala-mutation-gate.mjs` 必须按 `V4_SUBPACKAGES` 自动发现全部已落地 `*State.scala` 与同子包 `*Spec`，严禁手工维护静态白名单。 |

---

## 4. 效能与模型配比优化建议（Efficiency & Model Routing）

基于本轮 `audit.jsonl` 遥测数据（总耗时 8,169s / 136 min）：

1. **解决 `rc=124` 超时与重复跑门禁（单切片预计节省 35–45 分钟）**：
   - `code` Attempt 1（1,202s）与 `harden` Attempt 1（1,202s）均在 1200s 被强杀，随后 Pipeline 又跑了 178s / 463s 门禁。
   - **建议**：
     - 改写 `harden_qa.md` 让 Worker 只用 `node scripts/scala-mutation-gate.mjs --targets <changed-files> --jobs 4` 做快迭代（~140s），**不在 Worker 内跑全套 `--tier2`**；
     - 在 [pipeline_config.json](file:///Users/zhongdj/Workspaces/mad-polaris/monarch-persistence/.pipeline/pipeline_config.json) 中将 `harden` Worker 单独配置 `timeout_sec: 1500` 或按上述方案减负后保持 `1200` 即可游刃有余。
2. **`--tier2` 测试作用域收敛（单次门禁预计节省 200+ 秒）**：
   - 当前 `--tier2` 对全部 16 个 v0.4 suites 跑两遍 `sbt clean; testOnly`（共 ~320s），即使 `W2b1-01` 只改了 `workorder/`。
   - **建议**：`--tier2` 支持仅对变更子包跑 `coverage + testOnly + mimaReportBinaryIssues`，把全 v0.4 + 遗留多 JVM 全量回归留给 `--tier3`。
3. **模型梯队与评审成本优化**：
   - 当前 `worker_models` 三次重试全配 `gemini-4-neon-high`（单次 `code` Worker 输入高达 1.25M–2.26M tokens；3 次 fresh Reviewer 耗时 533s / 575s / 492s）。
   - **建议**：
     - 保持 **Spec Reviewer / Code Reviewer / Final Reviewer** 使用最高推理档位（本轮 5 个真实阻塞缺陷全靠高配 Reviewer 拦住，ROI 极高）；
     - 将 **Harden Attempt 1**（机械补变异测试）评估降配至 `flash` / 中档模型，失败后再升档至 `gemini-4-neon-high`；
     - **严禁把 Pipeline 基础设施改造（`monarch_pipeline.py`、`pipeline_config.json`）混入业务切片提交**：本轮因此导致 Reviewer 侧 diff 被截断近 200 KB，不仅浪费 token，还可能遮蔽业务代码缺陷。

---

## 5. 待人类参与讨论与拍板议题（Human Discussion Agenda）

在执行 `python3 monarch_pipeline.py approve W2b1-01` 及启动 `W2b1-02`（`LotEntity`）之前，请拍板以下 4 项决策：

1. **基础设施改动是否拆分独立 Commit**：当前工作区/diff 中 `monarch_pipeline.py`、`.pipeline/pipeline_config.json`、`scripts/monarch-persistence-gate.sh`、`scripts/scala-mutation-gate.mjs` 与 `WorkOrderEntity` 业务代码混在同一区间。是否先将 Harness/Pipeline 改动单独提交为 `chore(harness): ...`，再干净签收 `W2b1-01`？
2. **在 `W2b1-02`（`LotEntity`）开工前立即落地两项零风险确定性门禁硬化**：
   - [verify-p0-contract.mjs](file:///Users/zhongdj/Workspaces/mad-polaris/monarch-persistence/scripts/verify-p0-contract.mjs) 改为自动发现 `V4_SUBPACKAGES/*State.scala`（防止 `LotState.scala` 再次漏接 `R-10`）；
   - [scala-mutation-gate.mjs](file:///Users/zhongdj/Workspaces/mad-polaris/monarch-persistence/scripts/scala-mutation-gate.mjs) 改为同子包自动发现 `*Spec`（防止 `Lot*` 再次需要手改白名单）。是否批准立即合入？
3. **是否把 `WorkOrder` 影子维度（`bytes` / `amountMinor` / `activationKey` / 负总数）回补到 `wave_2b1/work_order_*.ears`**：
   - 选项 A（推荐）：立即回补并重新锁定 `*EarsContractSpec.scala`，顺手在 `W2b1-02` 动工前对 `lot_*.ears` 做一次同类“维度投影审计”；
   - 选项 B：保持当前 EARS 冻结，仅通过 `R-14` + `WorkOrderEntitySpec` 兜底，留待 Wave 2b 收口统一升级 EARS 维度。
4. **`--tier2` 提速与 `harden_qa.md` 去重跑策略**：是否批准 `--tier2` 支持子包作用域收敛 + 禁止 `harden` Worker 内部重复跑全量 `--tier2`（改用定向 `--targets` 变异迭代），以消除 1200s `rc=124` 超时？

# Ring 5 Round Attribution & Harness Hardening Proposal — W2b4-04

- **Generated At**: 2026-12-29T23:15:22.388040+00:00
- **Profile**: `scala-persistence`
- **Slice Base SHA**: `4eb9f49`
- **Accumulated Cross-Stage Feedback Count**: 1
- **Status**: Awaiting Human Discussion & Tooling/Gate/Skill Sign-Off

---

# Ring 5 归因与 Harness 演进分析报告 — `W2b4-04`

> **切片**：`W2b4-04` — Slice 4 [Glue 1 · Equipment Boundary] `EquipmentHost` `CustodyHandoffProof` + `EquipmentManager` `BatchDispatchComparator` Pull + Write-Side Unload/AreaOutput/Direct-Transport Wiring  
> **基线 Commit**：`4eb9f49` → `25d9ef8`（19 files, `+2,721 / -101` LOC；`knowledge_base/monarch` 0 变更）  
> **执行概览**：单次无人值守跑通（`PID 15150`，`0` 次 `rc=124` 超时，`0` 次 `rc=3` 崩溃，`0` 次 `tool_fault` OOM），总耗时 **104.64 min**（`6,278.42s`），总非缓存 Token **1.82M**（`1,816,878` tok；Cache Read `25.96M`）。`code` 审查通过率 **50.0% (1/2)**（首次达标 `>= 50%`），`harden` 审查通过率 **100.0% (1/1)**，综合审查通过率 **66.7% (2/3)**。

---

### 1. 本轮跨阶段反馈总账（Cross-Stage Feedback Ledger）

本切片配置为 Glue Slice，**未执行 `specify` 阶段**（直接进入 `code -> harden`，复用既有 `wave_2a1/equipment_host_material_departed.ears`）。跨阶段全部门禁与审查记录如下：

| 阶段 | 环节 | 尝试 | 来源 / 结论 | 模型 | 耗时 | Token (非缓存 / Cache) | 缺陷 / 失败摘要 |
| :--- | :--- | :-: | :--- | :--- | --: | --: | :--- |
| `specify` | — | — | **未执行（跳过）** | — | 0.00m | 0 | 复用旧 `wave_2a1/equipment_host_material_departed.ears`，`knowledge_base/monarch` 零变更 |
| `code` | `worker` | 1 | `rc=0` | `gemini-4-neon-high` | 18.79m (`1127.34s`) | 511.7k / 13.28M | 首次实现（缓存读峰值 `13.28M`） |
| `code` | `gate` (`--tier1`) | 1 | **PASS** (`rc=0`, 19 steps) | — | 4.48m (`269.01s`) | — | 一次通过 |
| `code` | `reviewer` | 1 | **REJECT** (`5` 项) | `gemini-4-neon-high` | 6.19m (`371.56s`) | 365.3k / 2.90M | `findings_by_origin`: **`2 code-defect` + `3 test-gap`**。覆盖表显示 `#3/#4` 为 `EquipmentHost`/`EquipmentHostProtocol` 测试缺口、`#5` 为 `EquipmentHostSerializer` 测试缺口（见下）；**`#1–#4` 正文被 Ledger 截断（22,696 → 2,500 chars）**；`#5` 明确指出 `EquipmentHostSerializerSpec` 遗漏 3 条 `requireAbsentOpt` 交叉污染负向测试（`EquipmentHostSerializer.scala:722,723,732` 删行仍绿）、`None` vs `"   "` 对称性、`custodyHandoffKind=Some("None")` 以及 `HostActiveTaskContext.itemCount` 的 `Some(1L)`/`None`/`Some(0L)` 下边界与负向测试（违反 `R-35`） |
| `code` | `worker` | 2 | `rc=0` | `gemini-4-neon-high` | 12.22m (`733.29s`) | 209.1k / 2.56M | 修复 5 项缺陷 |
| `code` | `gate` (`--tier1`) | 2 | **PASS** (`rc=0`, 19 steps) | — | 4.99m (`299.40s`) | — | 一次通过 |
| `code` | `reviewer` | 2 | **APPROVE** (`0` 项) | `gemini-4-neon-high` | 5.90m (`354.12s`) | 363.8k / 4.34M | 0 findings 放行（但复审 token 几乎与首审持平） |
| `harden` | `pre_gate_baseline` (`--tier2`) | 0 | **FAIL** (`rc=1`, `baseline`, `2` 项) | — | 16.39m (`983.17s`) | — | 失败步骤：`mutation_gate`（`findings_count: 2`，`sbt_coverage_test` 零 OOM 通过；`R-35` 单文件变异底线成功前置拦截） |
| `harden` | `worker` | 1 | `rc=0` | `gemini-4-neon-high` | 17.61m (`1056.76s`) | 140.1k / 1.76M | 新增 490-LOC [EquipmentCustodyHandoffHardeningSpec.scala](file:///Users/zhongdj/Workspaces/mad-polaris/monarch-persistence/src/test/scala/net/imadz/monarch/persistence/equipment/EquipmentCustodyHandoffHardeningSpec.scala) 补齐变异击杀（仅 `13.8k` output tok 却耗时 `17.61m`） |
| `harden` | `gate` (`--tier2`) | 1 | **PASS** (`rc=0`, 22 steps) | — | 15.68m (`940.57s`) | — | 全量 `--tier2` 绿灯 |
| `harden` | `reviewer` | 1 | **APPROVE** (`0` 项) | `gemini-4-neon-high` | 2.39m (`143.20s`) | 226.9k / 1.12M | 一次通过 |

**阶段汇总**：
- **`code` 阶段**：`52.58 min`（`3,154.72s`），`1,449.9k` tok（worker `720.8k` + reviewer `729.1k`），`--tier1` 2/2 绿灯（均 `4.74m`），审查 1/2 通过（`50.0%`）。
- **`harden` 阶段**：`52.06 min`（`3,123.70s`），`367.0k` tok（worker `140.1k` + reviewer `226.9k`），`pre_gate_baseline` 确定性拦截 2 项 `mutation_gate` 缺陷，审查 1/1 通过（`100.0%`）。
- **前轮（`W2b4-03`）改进回填快览**：
  - ✅ **已兑现**：Scoverage OOM 归零（`--tier2` 2/2 无 `tool_fault`）；`R-35` 单文件变异底线在 `pre_gate_baseline` 前置拦截并促成 `harden` 审查 `100%(1/1)`；`code` 审查通过率由 `33.3%` 升至 **`50.0%`**、`code` 审查消耗由 `897k` 降至 **`729k` (`-18.7%`)**；零 `R-36` 类名弱断言与重复定时器逃逸；`rc=124` 维持 `0%`、`rc=3` 归零；`10/10` 审计行补齐 `run_id`。
  - ❌ **未兑现 / 新暴露**：`harden worker` 耗时未降至 `<= 5m` 反而由 `14.06m` 升至 **`17.61m`**（`+25.2%`）；Ledger 机械截断丢失 `code` Att 1 的 4/5 缺陷正文；Glue Slice 绕过 `specify`/EARS 与 Protobuf 扁平判别列导致 `R-35` 序列化器测试缺口复发。

---

### 2. 根因归因与穿透层诊断（Root-Cause Attribution & Escape Analysis）

#### 缺陷类 1：Protobuf 扁平判别列引发序列化器交叉污染与 `R-35` 下边界/对称负向漏测（`code` Att 1 Finding #5 + `harden` `mutation_gate` 2 项基线失败）
- **归类**：**(b) Deterministic Gate Gap + (a) Schema/Formalism Modeling Gap**
- **5-Why**：
  1. 为什么 `EquipmentHostSerializerSpec` 在 `code` Att 1 漏测 `EquipmentHostSerializer.scala:722,723,732`（3 处 `requireAbsentOpt`）、`None` vs `"   "` 对称性、`"None"` 未知判别符，以及 `HostActiveTaskContext.itemCount` 的 `Some(1L)`/`None`/`Some(0L)`？→ 因为 `decodeHandoffRecord` 手写了 ~20 条独立负向分支，作者只覆盖了主路径和部分负向样例。
  2. 为什么一个只有 2 个变体的 `sealed trait MaterialDepartedHandoffRecord` 会产生 ~20 条负向校验分支？→ 因为 [equipment_host.proto](file:///Users/zhongdj/Workspaces/mad-polaris/monarch-persistence/src/main/protobuf/equipment_host.proto#L232-L237) 将密封 ADT 拍平为 **6 个可选标量列 + 字符串判别符**（`custody_handoff_kind` + `custody_reservation_id`/`custody_destination_ref` + `terminal_exit_*`），而不是 Protobuf 原生 `oneof` 嵌套子消息。
  3. 为什么明明已在 `W2b4-02` 登记了 `R-35`（非零哨兵 + 合法下边界 `1L`/`0L` + 分路径去遮蔽负向探针），依然复发？→ 因为 `R-35` 的序列化器双夹具与分分支负向约束只停留在 `AGENTS.md` / `monarch_guardrails_catalog.md` 散文中，**没有下沉为 Tier-0 确定性传感器**。
  4. 为什么 `code` 阶段的 `--tier1` 没有拦截这些被删行仍绿的守卫？→ `--tier1` 不执行变异测试；直到 `harden` 的 `pre_gate_baseline`（`--tier2`）`mutation_gate` 才以 `2` 项失败拦截残余变异体。
- **穿透层**：穿透 `proto` 设计约束 → 穿透 `--tier0` 卫生门禁 → 穿透 `--tier1` 单测 → 分别由 LLM `code` Reviewer（Att 1）和 `harden` `pre_gate_baseline`（`mutation_gate`）兜底。

#### 缺陷类 2：Glue Slice 跳过 `specify` 导致新增领域契约（4 个拒码 + 8 个持久化字段）无 EARS/Z3/TCK 覆盖（`code` Att 1 `2 code-defect` + `#3/#4 test-gap`）
- **归类**：**(a) Spec/Formalism Gap + (c) Workflow/Process Gap**
- **5-Why**：
  1. 为什么 `W2b4-04` 在 `code` Att 1 仍出现 `2 code-defect` + `2` 处 `EquipmentHost`/`EquipmentHostProtocol` 测试缺口（尽管前轮 `W2b4-03` 新聚合切片实现了 `0 code-defect`）？→ 因为 `W2b4-04` 新增了 [EquipmentHostProtocol.scala](file:///Users/zhongdj/Workspaces/mad-polaris/monarch-persistence/src/main/scala/net/imadz/monarch/persistence/equipment/EquipmentHostProtocol.scala#L33-L36) 的 4 个新拒码（`UNLOAD_RESERVATION_REQUIRED` / `RESERVATION_EXPIRED` / `RESERVATION_MISMATCH` / `HOST_PREPARE_ITEM_COUNT_MISMATCH`）、`EquipmentHostHandoffValidator` 全部状态守卫以及 `EquipmentManager.RegisterBatchCommand`/`PullBatchCommand` 的调度元数据校验与排序，但**全程没有任何锁定 `*EarsContractSpec`**覆盖这些新分支。
  2. 为什么新聚合切片（`W2b4-01..03`）有完整锁定 TCK，而 Glue Slice（`W2b4-04`）没有？→ `W2b4-04` 跳过了 `specify` 阶段，只挂接了旧波次 `wave_2a1/equipment_host_material_departed.ears`；`knowledge_base/monarch` 全程 `0` 改动。
  3. 为什么 `--tier0`（`verify-p0-contract.mjs` 与 `verify-slice-traceability.mjs`）完全绿灯放行？→ `verify-p0-contract.mjs` 只核对事件类名 1:1 映射，不核对**既有事件新增持久化字段**（`PrepareRequested.itemCount`、`MaterialDepartedRecorded.handoffRecord`）与**新增 `*RejectCodes` 是否在 EARS/TCK 存在对应规则**。
- **穿透层**：跳过 `specify` → 穿透 `--tier0` 契约追溯门禁 → 穿透 `--tier1` → 全部压给 LLM `code` Reviewer（消耗 `365.3k` tok）。
- **关联隐患（Diff 扫描发现）**：[EquipmentHostProtocol.scala](file:///Users/zhongdj/Workspaces/mad-polaris/monarch-persistence/src/main/scala/net/imadz/monarch/persistence/equipment/EquipmentHostProtocol.scala#L221-L225) 中当 `requireReservation = false` 时直接 `Right(None)`，若调用方显式传入了非法 `Some(proof)` 会被静默忽略而非记录/告警（且因无 EARS 规约，该边界未形成契约决策）。

#### 缺陷类 3：历史大文件豁免债 + `harden` Worker 内部重跑重型命令致单阶段耗时 52.06m（`harden` Att 1 `17.61m` 远超 `<=5m` 预期）
- **归类**：**(c) Workflow/Skill Gap + (b) Deterministic Gate Gap（祖父豁免失控）**
- **5-Why**：
  1. 为什么 `harden` worker Att 1 仅生成 `13,833` output tok（`140.1k` total tok，LLM 思考+输出仅约 2 分钟），实际运行却耗去 **`17.61 min`**（较 `W2b4-03` 的 `14.06m` 不降反升 `+25.2%`）？→ 约 **15 分钟**耗在 worker 内部执行的 `sbt`/变异命令上，随后 pipeline `harden gate` 又完整跑了一次 `15.68 min` 的 `--tier2`（加上 `pre_gate_baseline` `16.39m`，同一份代码连跑三遍重型构建/变异共 `49.68 min`）。
  2. 为什么即使改了 `.pipeline/prompts/harden.md` 仍耗时 17.6m？→ ① `pre_gate_baseline` 的失败输出未以结构化“精确存活变异体列表 + 单文件最小 `--targets` 命令”直接喂给 worker，worker 需自行摸索/重跑；② 本切片修改了祖父豁免的历史巨石文件 [EquipmentHost.scala](file:///Users/zhongdj/Workspaces/mad-polaris/monarch-persistence/src/main/scala/net/imadz/monarch/persistence/equipment/EquipmentHost.scala)（**1,222 LOC**，超过 `R-21` 600 LOC 上限 2 倍）与 [EquipmentHostSerializer.scala](file:///Users/zhongdj/Workspaces/mad-polaris/monarch-persistence/src/main/scala/net/imadz/monarch/persistence/equipment/EquipmentHostSerializer.scala)（**777 LOC**），并将新增 `EquipmentHostHandoffValidator` 直接塞入 [EquipmentHostProtocol.scala](file:///Users/zhongdj/Workspaces/mad-polaris/monarch-persistence/src/main/scala/net/imadz/monarch/persistence/equipment/EquipmentHostProtocol.scala)（膨胀至 **524 LOC**），导致哪怕只定向变异单个改动文件，也必须编译并测试数百个历史变异体。
  3. 为什么祖父大文件越改越大没被 `--tier0` 拦下？→ `scala-hygiene-gate.mjs` 的 `<= 600` LOC 门禁豁免了 Wave 2a1/2a2 旧文件，但没有对豁免文件施加**“禁止净增长（ratchet-only）”**约束。
- **穿透层**：无单调棘轮文件体积门禁 → `code` 阶段将新逻辑塞入旧巨石文件 → `harden` 变异爆炸 + worker 内部重复跑重型命令。

#### 缺陷类 4：Feedback Ledger 机械截断丢失 80% 缺陷原文 + 元数据轻微漂移（Observability / Ring 5 Blind Spot）
- **归类**：**(d) Model/Context-Handoff & Pipeline Ledger Friction**
- **5-Why**：
  1. 为什么本轮 Ring 5 复盘看不到 `code` Att 1 的前 4 项缺陷（含全部 `2` 项 `code-defect`）？→ Reviewer 报告前部是 19 行的 `File Audit Coverage Table`（含超长 `file:///` 绝对路径），Ledger 写入器对 `22,696` 字符做机械头尾截断（`2,500` chars），导致正文中间的 Findings `#1–#4` 全部被切掉。
  2. 为什么 [.pipeline/slices.json](file:///Users/zhongdj/Workspaces/mad-polaris/monarch-persistence/.pipeline/slices.json#L1661) 中 `"round_feedback_count": 0` 与 Ledger 存在 1 条 `REJECT`（5 项缺陷）矛盾，且 `gate` 事件的 `run_id`（如 `20261229T214657Z_15150`）与 `worker`/`reviewer` 的 `run_id`（`20261229T212809Z_15150`）时间戳前缀不一致？→ `monarch_pipeline.py` 未在 `reviewer_reject` 写入时同步累加 `round_feedback_count`，且未将 `PIPELINE_RUN_ID` 环境变量透传给 `scripts/monarch-persistence-gate.sh`（后者自行按当前时间重新生成前缀）。

---

### 3. 解决方案工具化 / 确定化 / 技能化 / 硬化提案（Concrete Ratchet Actions）

#### 1. 编译器与形式验证硬化（Tooling / Formalism）
- **目标**：`../metarch-truthsrc/lib/ears/`
  1. **增量 EARS / Glue Slice 契约扩展检查**：在 `../metarch-truthsrc/lib/ears/` 支持对已有聚合追加独立 `.ears` 切片（如 `wave_2b4/equipment_host_custody_handoff.ears`）时，自动合并同聚合所有 `.ears` 切片校验 `rejectCode` 唯一性与全图可达性，避免 Glue Slice 因“复用旧 `.ears`”而跳过形式化建模，并在 `metarch-truthsrc` 补充对应回归测试。
  2. **序列化器边界与交叉变体测试模板扩展**：若后续由 `emit-tests` 扩展辅助生成器，可将 `monarch_types.json` 中标记 `positiveLong` / `nonBlankString` / `union` 的字段自动输出下边界（`1L`/`0L`）与 `None` vs `"   "` 负向矩阵清单，避免手工漏写。

#### 2. 确定性门禁硬化（Deterministic Gate）
- **目标**：[scripts/monarch-persistence-gate.sh](file:///Users/zhongdj/Workspaces/mad-polaris/monarch-persistence/scripts/monarch-persistence-gate.sh)、[scripts/verify-p0-contract.mjs](file:///Users/zhongdj/Workspaces/mad-polaris/monarch-persistence/scripts/verify-p0-contract.mjs)、[../knowledge_base/monarch/slice_specs/verify-slice-traceability.mjs](file:///Users/zhongdj/Workspaces/mad-polaris/knowledge_base/monarch/slice_specs/verify-slice-traceability.mjs)（及同目录 `scripts/scala-hygiene-gate.mjs`）
  1. **`HYGIENE_PROTO_FLAT_DISCRIMINATOR_COLUMNS`（Tier-0）**：扫描 `src/main/protobuf/*.proto`，凡同一 `message` 中新增 `*_kind` / `*_type` 可选字符串判别符且伴随 `>= 2` 个同前缀可选载荷列（而非 `oneof` 子消息），直接 fail-closed 拦截（对历史存量做基线白名单锁定，新增零容忍）。从 Schema 根源消灭手写 10+ `requireAbsentOpt` 及其变异漏测。
  2. **`HYGIENE_GRANDFATHERED_FILE_NO_GROWTH`（Tier-0）**：对超过 `600` LOC 的祖父豁免文件（如 `EquipmentHost.scala` 1,222 LOC、`EquipmentHostSerializer.scala` 777 LOC）锁定当前行数为只降不增上限（ratchet cap）；Glue 切片新增校验器/编解码器必须拆分为独立 `<= 300` LOC 纯辅助文件（如独立 `EquipmentHostHandoffValidator.scala`、`EquipmentHostHandoffCodec.scala`），同时自动缩小 `--tier2` 增量变异面。
  3. **Glue Slice 拒码与持久化事件字段追溯门禁（Tier-0）**：在 `verify-p0-contract.mjs` 与 `verify-slice-traceability.mjs` 中新增两项检查：
     - 凡 `*RejectCodes` 新增业务拒码，必须在关联 `.ears` 规则（或显式豁免登记表）中存在 1:1 引用；
     - 凡 `src/main/protobuf/*.proto` 既有事件消息新增持久化字段，必须在 P0 契约文档中登记字段级说明，杜绝“代码改了持久化 Schema 而契约/EARS 零更新”。
  4. **`R-35` 序列化器下边界与负向对称静态探针（Tier-0）**：在 `scripts/monarch-persistence-gate.sh` 增设轻量静态检查：凡变更 `*Serializer.scala` 含 `validateOptionalPositiveLong` / `requireAbsentOpt` / `requireNonBlankOpt`，对应 `*SerializerSpec.scala` 必须同时包含 `Some(1L)`、`Some(0L)` 与空白字符串 `"   "` 负向用例，提前在 `<1s` 拦截 Finding #5 类漏测。
  5. **`PIPELINE_RUN_ID` 透传**：`scripts/monarch-persistence-gate.sh` 优先读取 `${PIPELINE_RUN_ID:-...}` 写入 `audit.jsonl`，与 `worker`/`reviewer` 保持 100% 一致的关联主键。

#### 3. 工作流与技能固化（Workflow / Skill）
- **目标**：[../.agents/skills/ub-mode-workflow/SKILL.md](file:///Users/zhongdj/Workspaces/mad-polaris/.agents/skills/ub-mode-workflow/SKILL.md)、[AGENTS.md](file:///Users/zhongdj/Workspaces/mad-polaris/monarch-persistence/AGENTS.md)（以及 pipeline 侧 `monarch_pipeline.py` / `.pipeline/prompts/{harden,code_reviewer}.md`）
  1. **Glue Slice 准入规则（`SKILL.md` / `AGENTS.md`）**：明确“凡修改既有聚合且新增 `>= 1` 个 `*RejectCodes` 或持久化事件字段的 Glue Slice，不得跳过 `specify` 阶段”，必须补写独立增量 `.ears`（如 `equipment_host_custody_handoff.ears`）并锁定 4 步 `*EarsContractSpec.scala`。
  2. **Harden 精确交接与防重跑协议（`monarch_pipeline.py` + `.pipeline/prompts/harden.md`）**：`pre_gate_baseline` 失败于 `mutation_gate` 时，由 pipeline 自动解析失败文件名 + 存活变异体行号/算子摘要 + 精确单文件定向校验命令（`scala-mutation-gate.mjs --targets <failed_files>`）注入 `harden` worker 首条上下文；并在 `harden` worker 提示词/命令检查中**硬禁运行 `--tier2` 或全量 `sbt test`**（仅允许单测类 `testOnly` 与精确 `--targets` 变异），将 `harden` worker 压回 `<= 5 min`。
  3. **Feedback Ledger 结构化 Findings 提取（`monarch_pipeline.py`）**：写 Ledger 时不再做机械 `2,500` 字符头尾截断，改为提取全部 `Finding #N`（严重度、origin、文件路径、核心描述与 Required Fix），剥离冗长的 `File Audit Coverage Table`；同步修复 `slices.json` 中 `round_feedback_count` 未累加的问题。
  4. **Code Reviewer Att 2+ 增量复审协议（`.pipeline/prompts/code_reviewer.md` + `monarch_pipeline.py`）**：当 `attempt >= 2` 时，向 Reviewer 提供“Att 1 Finding 清单 + Att 1→Att 2 增量 diff + 仅变更文件全文”，无需重读 Att 1 已标 `PASS` 且未改动的 1,200-LOC 巨石文件。

#### 4. 永久反例登记（Guardrail Ratchet — 提案 `R-37`）
- **目标**：[../.agents/skills/ub-mode-workflow/references/monarch_guardrails_catalog.md](file:///Users/zhongdj/Workspaces/mad-polaris/.agents/skills/ub-mode-workflow/references/monarch_guardrails_catalog.md) 与 [AGENTS.md](file:///Users/zhongdj/Workspaces/mad-polaris/monarch-persistence/AGENTS.md)
- **拟增条目 `R-37`**：
  - **反例（`W2b4-04`）**：`HostMaterialDepartedPO` 将 2 变体密封 ADT `MaterialDepartedHandoffRecord` 拍平为 6 个可选字符串列 + 字符串判别符，滋生 10+ 手写 `requireAbsentOpt` 守卫并在 `code` Att 1 漏测 3 处交叉污染与 `R-35` 下边界/对称负向探针；Glue Slice 跳过 `specify` 致 4 个新拒码与 8 个新 proto 字段无 EARS/TCK 覆盖；修改祖父巨石文件 `EquipmentHost.scala`(1,222 LOC)/`EquipmentHostSerializer.scala`(777 LOC) 并入新校验器放大了 `--tier2` 变异面，致 `harden` worker 耗时 `17.61m`；Ledger 2,500 字符机械截断吞掉前 4 项缺陷正文。
  - **永久不变式**：① Protobuf 序列化多变体 `sealed trait` 载荷严禁拍平为字符串判别符 + 多组可选列，必须使用原生 `oneof` 嵌套子消息（`HYGIENE_PROTO_FLAT_DISCRIMINATOR_COLUMNS`）；② 凡新增 `*RejectCodes` 或持久化事件字段的 Glue Slice 必跑增量 EARS/P0 契约更新与锁定 TCK，禁以旧 `.ears` 静默绕过；③ 超过 `600` LOC 的历史祖父文件锁定只降不增上限（新校验/编解码抽离独立 `<= 300` LOC 纯模块），`harden` worker 仅接收基线存活变异体清单并跑单文件定向验证，严禁内嵌重型 `--tier2`；④ Feedback Ledger 按结构化 Finding 段落落盘（零吞项）。

---

### 4. 效能与模型配比优化建议（Efficiency & Model Routing）

基于 `W2b4-04` `Slice Audit Telemetry` 的实测耗时与 Token 分布：

| 维度 | `W2b4-04` 实测 | 瓶颈诊断 | 具体优化建议 |
| :--- | :--- | :--- | :--- |
| **总耗时结构** | `104.64m` = Worker `48.62m` (46.5%) + Gate `41.54m` (39.7%) + Reviewer `14.48m` (13.8%) | `harden` 单阶段 `52.06m` 占全轮 49.8%（三轮重型编译/变异串联：`16.39m` + `~15m` + `15.68m`） | 1) 向 `harden` worker 注入 `pre_gate_baseline` 解析后的精确存活变异体列表 + 单文件 `--targets` 命令，硬禁 worker 内跑 `--tier2`，预期 `harden` worker 从 `17.6m` 压至 `<= 5m`（立省 `12–13m`）；2) 抽离祖父大文件新增逻辑为独立小模块，减少 `--tier2` 变异体总量（预期 `--tier2` 由 `16m` 压回 `<= 12m`） |
| **审查 Token 占比** | 审查 `955.9k` / 总 `1,816.9k` (**52.6%**)；`code` Att 2 复审 `363.8k` ≈ Att 1 首审 `365.3k` | Att 2 复审全量重读未改动的 1,222-LOC/777-LOC 文件与 1,256-LOC 集成测试，造成重复输入开销 | 对 `code` Att 2+ 启用“增量复审模式”（只读 Att 1 Findings + Att 1→2 增量 diff + 关联受影响文件），预计复审 token 从 `364k` 降至 `~160–190k`（`-48%`），审查总占比压至 `<= 38%` |
| **模型配比与阶梯** | 全程 6 次调用均使用 `gemini-4-neon-high` | `code` worker Att 1 与首审高价值（1 轮收敛到 0 缺陷），**继续保留 `gemini-4-neon-high`**；但 `harden` worker（仅补 490 LOC 测试，`140k` tok）与 `harden` reviewer（`0` findings、`143s`）和 `code` Att 2 复审任务确定性极高 | 1) `code` worker Att 1 & `code` reviewer Att 1：保持 `gemini-4-neon-high`（守住 `>=50%` 一次通过率）；2) `harden` worker Att 1 & `harden` reviewer Att 1（当 `pre_gate_baseline` 已定位到精确存活变异体且仅补测试文件时）：试点降档至 medium/标准档模型，遇 REJECT 再升级 `gemini-4-neon-high`；3) `code` worker Att 1 缓存读达 `13.28M`（逼近 `W2b4-01` 峰值），保持当前单切片变更上限，并在 Glue 切片优先拆分子模块控制单次上下文膨胀 |
| **测试作用域 (`slice_spec`)** | `--tier1` 跑 `*Equipment*Spec Custody*Spec DeliveryTransfer*Spec`（`4.48m` / `4.99m`，均 `4.74m`） | 耗时非常健康稳定（< 5m），无需进一步收窄；反而在 `code` Att 1 完成后如只改动 `*Serializer.scala`，可由 worker 自检跑一次单文件 `scala-mutation-gate.mjs --targets EquipmentHostSerializer.scala`（~30–60s），避免把 `requireAbsentOpt` 漏测拖到 `harden` | 将“改动 `*Serializer.scala` 时 `code` worker 必跑单文件定向变异”写入 `SKILL.md` / `code` prompt |

---

### 5. 待人类参与讨论与拍板议题（Human Discussion Agenda）

在执行 `python3 monarch_pipeline.py approve W2b4-04` 之前，建议人类工程师就以下 **4 项议题**拍板：

1. **是否签收 `W2b4-04` 的扁平 Protobuf 现状，还是仅对后续切片启用 `oneof` 禁令？**
   - [equipment_host.proto](file:///Users/zhongdj/Workspaces/mad-polaris/monarch-persistence/src/main/protobuf/equipment_host.proto#L232-L237) 目前以 6 个可选字符串列实现了 `HostMaterialDepartedPO` 的 `CustodyHandoffProof`，且已通过 `code` + `harden` 全部门禁与审查。建议确认：**保留 `W2b4-04` 当前实现直接签收（避免返工），同时将 `HYGIENE_PROTO_FLAT_DISCRIMINATOR_COLUMNS` 设为新增零容忍门禁**；还是趁尚在 Wave 2b4 内部重构为 Protobuf `oneof`？
2. **后续 Glue Slices（`W2b4-05`、`W2b4-06` 等）是否强制开启增量 `specify` 阶段？**
   - 本轮证明：无增量 `.ears` + 锁定 TCK 的 Glue Slice 容易退回“靠 LLM 审查抓 `code-defect`”。请拍板是否对**新增任何 `*RejectCodes` 或持久化字段的 Glue Slice** 强制要求增量 `.ears` 与锁定 Contract TCK，并下沉 `--tier0` 阻断门禁。
3. **`EquipmentHostHandoffValidator` 在 `requireCustodyReservation = false` 时静默忽略非空 `Some(proof)` 是否符合预期？**
   - 当前 [EquipmentHostProtocol.scala](file:///Users/zhongdj/Workspaces/mad-polaris/monarch-persistence/src/main/scala/net/imadz/monarch/persistence/equipment/EquipmentHostProtocol.scala#L221-L225) 当 `requireReservation = false` 时直接返回 `Right(None)`。请确认是否维持“关闭开关即完全旁路”，还是要求“若调用方显式传了 `Some(proof)` 则仍需校验并落盘”。
4. **Pipeline 效能与可观测性改造优先级拍板（`W2b4-05` 前立即落地项）**：
   - 建议立即优先落地三项高 ROI 改造：① **Ledger 结构化 Findings 提取**（根治 80% 缺陷原文被截断，同时修 `round_feedback_count` 与 `PIPELINE_RUN_ID` 透传）；② **`pre_gate_baseline` 精确存活变异体清单直喂 `harden` worker + 硬禁内跑 `--tier2`**（冲刺 `harden` worker `17.6m -> <= 5m`）；③ **`code` Att 2+ 增量复审模式**（冲刺复审 token 减半）。是否授权在本轮 `approve` 前合并这些 Harness 升级？

---

### 6. Dashboard 持续改进时间线标准产出（`improvements_entries`）

```json improvements_entries
[
  {
    "date": "2026-12-29",
    "link": "gate",
    "problem": "回填 W2b4-03 门禁硬化：Scoverage OOM 归零(2/2 --tier2 零 tool_fault)、R-35 单文件变异底线在 pre_gate_baseline 前置拦截 2 项缺陷促成 harden 审查 100%(1/1) 一次通过、--tier1 维持 100%(2/2, 均 4.74m) 已兑现；新暴露 W2b4-04 在 HostMaterialDepartedPO 将密封 ADT 拍平为 6 个可选字符串列+判别符，致 decodeHandoffRecord 滋生 10+ 交叉守卫并在 code Att1 漏测 3 处 requireAbsentOpt 与 R-35 下边界/对称负向探针(Finding #5 REJECT)",
    "fix": "在 scripts/monarch-persistence-gate.sh 与 scripts/scala-hygiene-gate.mjs 增加 HYGIENE_PROTO_FLAT_DISCRIMINATOR_COLUMNS(强制多变体用 Protobuf oneof)、祖父大文件只降不增上限及 *SerializerSpec 下边界/空白负向静态探针，并在 AGENTS.md 与 monarch_guardrails_catalog.md 登记 R-37",
    "expect": "yield(code reviewer approve率)↑（向 >=60% 收敛），消除序列化器交叉字段漏测与冗余变异体，cost(tok/rule)↓"
  },
  {
    "date": "2026-12-29",
    "link": "specifier",
    "problem": "W2b4-04 作为 Glue Slice 向既有聚合 EquipmentHost/EquipmentManager 新增 4 个拒码、8 个持久化 proto 字段及 CustodyHandoffProof/BatchDispatchComparator 接线，但跳过 specify 阶段仅复用旧 wave_2a1/equipment_host_material_departed.ears(knowledge_base/monarch 0 变更)，致新守卫无 EARS/Z3/锁定 TCK 覆盖，code Att1 发生 5 项 REJECT(2 code-defect + 3 test-gap, 耗 365.3k tok)",
    "fix": "在 ../.agents/skills/ub-mode-workflow/SKILL.md、scripts/verify-p0-contract.mjs 与 ../knowledge_base/monarch/slice_specs/verify-slice-traceability.mjs 强制新增 *RejectCodes 或持久化事件字段的 Glue Slice 补齐增量 .ears、P0 契约字段登记与锁定 TCK，并在 ../metarch-truthsrc/lib/ears/ 支持同聚合增量切片合并校验",
    "expect": "yield(code reviewer approve率)↑，消除 Glue Slice 规约盲区与 code-defect 逃逸，cost(tok/rule)↓"
  },
  {
    "date": "2026-12-29",
    "link": "pipeline",
    "problem": "回填 W2b4-03 pipeline 修复：worker rc=124 维持 0.0%(0/3) 且 rc=3 归零实现单次无人值守跑通(104.64m)已兑现，但 harden worker <=5m 目标未兑现——W2b4-04 harden Att1 仅产出 13.8k output tok(140.1k total)却耗时 17.61m(较 W2b4-03 的 14.06m 反升 +25.2%)，叠加上下游两次 --tier2(16.39m+15.68m)致 harden 占 52.06m(49.8%)，且修改 1222-LOC EquipmentHost.scala 放大了全文件变异耗时",
    "fix": "在 monarch_pipeline.py 将 pre_gate_baseline 解析出的精确存活变异体列表与单文件 --targets 命令直接注入 harden worker 上下文，在 .pipeline/prompts/harden.md 硬禁 worker 内跑 --tier2/全量变异，并配合祖父大文件只降不增上限强制新校验逻辑拆入独立 <=300 LOC 纯模块",
    "expect": "cycle(min/rule)↓（harden worker 由 17.6m 压至 <=5m，单轮总耗时由 105m 降至 <=75m）"
  },
  {
    "date": "2026-12-29",
    "link": "ledger",
    "problem": "回填 W2b4-03 ledger 修复：全量 10/10 审计行补齐 run_id 已 100% 兑现；新暴露 W2b4-04 code Att1 REJECT 的 22,696 字符评审报告写入 Feedback Ledger 时被机械头尾截断至 2,500 字符，完整丢失前 4 项缺陷正文(含全部 2 项 code-defect)，且 slices.json 的 round_feedback_count 仍为 0、gate 与 pipeline run_id 时间戳前缀未对齐",
    "fix": "在 monarch_pipeline.py 改为按结构化 Finding 段落提取写入 Feedback Ledger(剥离长文件覆盖表、完整保留全部 Finding 标题/位置/根因)，同步修正 round_feedback_count 累加并将 PIPELINE_RUN_ID 透传至 scripts/monarch-persistence-gate.sh",
    "expect": "Ring 5 归因缺陷原文覆盖率由 20%(1/5) 升至 100%，ledger 跨阶段指标一致性与自动复盘可信度↑"
  },
  {
    "date": "2026-12-29",
    "link": "reviewer",
    "problem": "回填 W2b4-03 审查改进：W2b4-04 code approve 率由 33.3%(1/3) 升至 50.0%(1/2) 首次达标、harden approve 率达 100%(1/1)、code 审查消耗由 897k 降至 729k tok(-18.7%) 且零 R-36 弱断言逃逸已兑现；但全轮审查仍占总 token 52.6%(955.9k/1.82M)，且 code Att2 复审 0 缺陷仍消耗 363.8k tok(几乎与首审 365.3k tok 持平)",
    "fix": "在 .pipeline/prompts/code_reviewer.md 与 monarch_pipeline.py 为 attempt>=2 复审启用增量核验模式(聚焦 Att1 Findings 清单与 Att1->Att2 增量 diff，免重读已 PASS 的未改动大文件)，并对 0-finding harden 环节试点低成本路由阶梯",
    "expect": "cost(tok/rule)↓（复审 token 下降 40%-50%，审查总占比由 52.6% 降至 <=38%），同时保持 yield >= 50%"
  }
]
```

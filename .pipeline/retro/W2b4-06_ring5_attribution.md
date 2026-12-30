# Ring 5 Round Attribution & Harness Hardening Proposal — W2b4-06

- **Generated At**: 2026-12-30T10:05:29.869713+00:00
- **Profile**: `monitor-frontend`
- **Slice Base SHA**: `4afd838`
- **Accumulated Cross-Stage Feedback Count**: 5
- **Status**: Awaiting Human Discussion & Tooling/Gate/Skill Sign-Off

---

# Ring 5 Attribution & Harness Evolution Report — `W2b4-06` (`Monitor UI` Spatial Custody Glue 3 · 88/88 TCKs Wired)

> **Slice**: `W2b4-06` (`4afd838` → `aef9615`, 34 files, `+5,987 / -484` LOC, Profile: `monitor-frontend`, 23 locked EARS rules → **88/88** Wave 2b4 TCKs wired)  
> **Round Outcome**: `specify` 跳过（复用既有 `wave_2b4/monitor_ui_render_spatial_custody.ears`，`knowledge_base/monarch` 0 变更）→ `code` 经 2 个 Run 共 3 次 `gate_fail` + 2 次 `REJECT` + 1 次 `APPROVE`（审查通过率 `33.3%`）→ `harden` 经 2 次 `pre_gate_baseline`（0 次 worker）+ 1 次 `APPROVE`（审查通过率 `100.0%`）。  
> **数据完整性声明**：① `Slice Audit Telemetry` 因 20,000 字符截断丢失了 `code` Run 1（`20261230T081648Z_20318`）Att 1–2 的 worker/gate 遥测（且截断处产出非完整 JSON 头部）；② `Feedback Ledger` 因 8,000 字符头尾截断丢失了 `code` Att 1 的 Finding `#3–#5` 及 Att 2 的 Finding `#2–#3` 完整正文（下文归因严格依据可见正文与 10-Dimension Attack Matrix 摘要，未对缺失段落做臆断）。

---

### 1. 本轮跨阶段反馈总账（Cross-Stage Feedback Ledger）

#### 1.1 失败 / 驳回逐条明细

| Stage | Run / Attempt | Source | Model | 耗时 (sec) | 缺陷 / 失败摘要 |
| :--- | :--- | :--- | :--- | ---: | :--- |
| `specify` | — | skipped | — | 0 | 复用既有 `wave_2b4/monitor_ui_render_spatial_custody.ears`（23 条锁定规则），未覆盖多端点并发水合与跨端点故障语义。 |
| `code` | Run 1 / Att 1 (`08:34:49Z`) | `gate_fail` | Gemini Neon (High) | *truncated* | `npm --prefix monitor-ui run test -- monitor-ui` → `vitest run monitor-ui` 匹配 0 个测试文件（`No test files found, exiting with code 1`）。 |
| `code` | Run 1 / Att 2 (`08:38:40Z`) | `gate_fail` | Gemini Neon (High) | *truncated* | 同上：`vitest run monitor-ui` 再次因 `{slice_spec}` 被当成 Vitest 文件名过滤词退出（`rc=1`）。 |
| `code` | Run 1 / Att 3 (`08:40:55Z`) | `gate_fail` | Gemini Neon (High) | Worker `129.42` + Gate `4.68` | 同上：`typecheck` PASS（`3.95s`），`vitest run monitor-ui` 0.73s 失败（`failure_kind: "unknown"`），Run 1 整轮浪耗 **24.12 min** 后人工修复 `pipeline_config.json` / `monarch_pipeline.py`。 |
| `code` | Run 2 / Att 1 (`08:52:52Z`) | `reviewer_reject` | Gemini Neon (High) | `326.01`（`350.2k` tok） | **7 项缺陷**（`6 code-defect`, `1 test-gap`）：① `AuxViewsLoaded` 丢弃 `/monitor/custody` 与 `/monitor/transfers` 的 `projectionPhase`/`dataSourceMode`/`snapshotSeq`，造成 `Rebuilding` 静默隐藏与旧轮询回滚活态 SSE（`R-24`/`R-30`）；② `recomputeSpatialSummaryForSse` 与 Scala `SpatialConservationHelper` 语义漂移（Fork 侧枝、`Depositing` 交接去重、`PostConditioning`、`amountMinor`）且 `demoReplayFixture.json` 虚构 `"pool:"` 前缀（`R-18`/`R-30`）；③–⑤ *Ledger 8k 截断丢失正文*；⑥ 死导出 `summarizeCustodyPoolTotals`、3 处重复 `INVARIANT_I11_CODE`、11 个未引用 `MonitorStatusLabels` 与硬编码字面量；⑦ `custodySchemas.ts` 510 LOC 仅 4 条负向 Zod 探针，缺 SSE/Aux/Fork/跨 WO 高亮/切换按钮单测（`R-30`/`R-35`）。 |
| `code` | Run 2 / Att 2 (`09:18:43Z`) | `reviewer_reject` | Gemini Neon (High) | `379.69`（`361.5k` tok） | **4 项缺陷**（`4 code-defect`）：① 单槽重建期间清除粘性 `FAIL_HALTED` 且跨端点 `Halted` 竞态使控制通道保持武装（`R-20`）；②–③ *正文被截断，据 Attack Matrix Row 2/3/9 确认为 IEEE-754 `2^54` 上限溢出与 Fork 侧枝暂存态点击高亮失败*；④ `MonitorSnapshotResponseSchema` 与 `AreaQueuedBatchRowSchema` 使用 `.default(...)` 静默伪造 `i11Status: "PASS"` / `0`，`boundAreaFilter`/`workOrderFilter`/`AreaQueuedBatchRow` 接受纯空白 ID，且 `custodySchemas.ts` 重复定义 6 个 `Custody*IdSchema`（`R-30`/`R-38`）。 |
| `code` | Run 2 / Att 3 (`09:41:25Z`) | `reviewer_approve` | Gemini Neon (High) | `261.61`（`380.2k` tok） | **APPROVE**（`0` findings；Worker Att 3 耗 `800.26s` / `290.6k` tok；`commit aef9615`）。 |
| `harden` | Run 1 (`09:41:25Z`–`09:46:45Z`) | `pre_gate_baseline` | — | `320.05` | 5 项基线门禁全绿（含 `290.67s` `--tier1`），但无后续 Reviewer 审计事件，间隔 `7.65m` 后由新进程 `12382` 重启。 |
| `harden` | Run 2 / Att 1 (`10:02:55Z`) | `reviewer_approve` | Gemini Neon (High) | Gate `312.91` + Rev `197.70`（`267.9k` tok） | 重复执行相同 5 项 `pre_gate_baseline` 全绿（跳过 Harden Worker，`0` tok）→ **APPROVE**（`0` findings）。 |

#### 1.2 全轮关键度量汇总（基于可见遥测）
- **端到端挂钟耗时**：`08:16:48Z` → `10:02:55Z` = **`106.12 min`**（其中 Run 1 配置故障浪费 `24.12 min`、`harden` 重启间隙 + 重复基线浪费 `12.87 min`，净有效开发与验证耗时 `~69.1 min`）。
- **可见 Token 消耗**：Worker（3 次可见）`789,956` tok + Reviewer（4 次）`1,359,805` tok = **`2,149,761` tok**（`cache_read` `27.79M`），**审查占比高达 `63.25%`**（未计入被截断的 Run 1 Att 1–2 worker）。
- **门禁健康度**：前端本地门禁（`typecheck+test+lint`）仅 `18.5–21.6s`、`build+lint+test+test:e2e` 仅 `29.4–31.3s`；Scala `--tier1 "*MonitorUi*Spec"` 5/5 次 100% 通过，但单次均耗 `283.3s`（`4.72m`），合计 `23.61 min`（其中在零变更提交 `aef9615` 上连续重复跑了 3 次，纯浪费 `9.54 min`）。
- **单文件上限临界观测（潜在隐患）**：最终 Diff 中 `App.tsx`（`591` LOC）、`monitorStoreReducer.ts`（`585` LOC）、`custodySchemas.ts`（`581` LOC）均紧贴 `600` LOC 上限，下个波次任一增量修改均可能触发爆线返工。

---

### 2. 根因归因与穿透层诊断（Root-Cause Attribution & Escape Analysis）

| 缺陷类别 | 5-Why 根因链（精简） | 逃逸层（Escape Layer） | 归因分类 |
| :--- | :--- | :--- | :--- |
| **A. `monitor-frontend` 门禁模板错把 `{slice_spec}` 传给 Vitest/Playwright（3x `gate_fail`, `-24.1m`）** | ① `vitest run monitor-ui` 0 匹配失败 → ② `slices.json` 的 `slice_spec="monitor-ui"` 是目录名而非测试文件正则/用例标题 → ③ `monitor-frontend` profile 直接照搬 Scala `testOnly {slice_spec}` 模板且无 dry-run 校验 → ④ `monarch_pipeline.py` 将 `No test files found` 归为 `failure_kind: "unknown"` 而非 `config_fault` → ⑤ 未熔断导致连续重试 3 次才由人工介入修配置。 | **绕过启动前校验 & `tool_fault` 快速熔断**，穿透至 `code` Run 1 全部 3 次尝试。 | **(c) Workflow/Config 缺口** |
| **B. 多端点水合 `Rebuilding`/`Halted` 失步与 `snapshotSeq` 倒退（Att 1 `#1`, Att 2 `#1`）** | ① `AuxViewsLoaded` 丢弃 `/monitor/custody` 与 `/monitor/transfers` 的 `projectionPhase`/`dataSourceMode`/`snapshotSeq`；重建分支清空了粘性 `FAIL_HALTED` → ② 并发 `Promise.all` 返回不同步的投影快照且无单调序号守卫 → ③ 既有 `monitor_ui_render_spatial_custody.ears` 只建了单命令 UI 渲染切片，未建多端点并发水合与跨端点 `Halted` 传播不变量 → ④ 前端 Reducer 无针对 `projectionPhase`/`snapshotSeq` 消费完整性的静态或属性检查 → ⑤ 逃逸所有门禁，靠两轮 LLM 审查才收敛。 | **逃逸 `specify`（未建模多端点水合状态机）+ 逃逸 `ts-hygiene-gate.mjs` / Vitest 门禁**。 | **(a) Spec/Formalism 缺口 + (b) Deterministic Gate 缺口** |
| **C. Scala↔TS 跨语言契约与算术漂移（Att 1 `#2`, Att 2 `#2/#3/#4`）** | ① `MonitorSnapshotResponseSchema` 对后端必选字段挂 `.default(...)` 静默伪造 `i11Status: "PASS"`，空白 ID 仅用 `z.string().min(1)` 放行，6 个 `Custody*IdSchema` 重复定义，TS `recomputeSpatialSummaryForSse` 偏离 Scala `SpatialConservationHelper` 且未护 `Number.MAX_SAFE_INTEGER` → ② 后端 R-34/R-38 已在 Scala Tier-0 硬化，但未同步对等下沉到 `monitor-ui` Zod/TS 门禁，且缺少“Scala 序列化真值 JSON ↔ TS Zod + 空间聚合”跨语言契约互验测试 → ③ 前端门禁绿灯，缺陷穿透至两轮 Code Reviewer。 | **逃逸 `ts-hygiene-gate.mjs`（未禁 `.default` 线协议必选字段/裸 `min(1)` ID）+ 缺少 Scala↔TS 金样互验 TCK**。 | **(b) Deterministic Gate 缺口** |
| **D. 死导出、重复常量与未引用状态标签（Att 1 `#6`）** | ① `summarizeCustodyPoolTotals` 零调用、`INVARIANT_I11_CODE` 3 处复制、11 个新增 `MonitorStatusLabels` 常量零引用而组件硬编码字面量 → ② Scala 端已在 R-38 上线 `HYGIENE_UNUSED_READSIDE_MESSAGE_CONST`，但 TS 端未部署等价的未引用常量/死导出静态传感器 → ③ ESLint `no-unused-vars` 不检查 `export const` 对象属性与被 re-export 的死函数。 | **逃逸 `eslint` + `ts-hygiene-gate.mjs`**。 | **(b) Deterministic Gate 缺口** |
| **E. 负向 Zod 与实时交互测试覆盖缺口（Att 1 `#7`, Att 2 Row 9）** | ① 510 LOC `custodySchemas.ts` 首轮仅 4 条负向探针，SSE/Aux/Fork/跨 WO 高亮全未测 → ② `monitor-frontend` 的 `code`/`harden` 门禁完全缺失 Vitest 覆盖率门槛（`Stmt >= 90% / Branch >= 85%`）与变异测试，任何弱覆盖代码只要编译+现有用例通过即可直达 Reviewer → ③ 迫使 LLM Reviewer 充当人工覆盖率审计员。 | **逃逸 `monitor-frontend` 确定性门禁（缺 Vitest coverage 门禁）**。 | **(b) Deterministic Gate 缺口** |
| **F. 连续 3 波未兑现的管道/审查/账本债（跨轮次重复浪费）** | ① 同提交零变更重复跑 3 次 `--tier1`（浪费 `9.54m`）；② `attempt >= 2` 复审未做增量裁剪导致 Att 2（`361.5k`）/ Att 3（`380.2k`）反超 Att 1（`350.2k`），零改动 `harden` 仍耗 `267.9k` tok 重审全量 Diff；③ 8,000 字符截断未先剥离 10-Dimension Matrix 导致中段 Findings 仍丢失、`round_feedback_count` 仍为 `0`、`audit.jsonl` 20k 截断砍掉头部。 → 根因：前两轮 Ring 5 提案仅落地了部分参数调整（如 3k→8k），未作为强制性可执行阻塞项绑定到下一波启动前检查。 | **Ring 5 闭环回填执行漂移（提案未完整落地即开下一波）**。 | **(c) Workflow/Pipeline 缺口 + (d) Context 传递摩擦** |

---

### 3. 解决方案工具化 / 确定化 / 技能化 / 硬化提案（Concrete Ratchet Actions）

#### 3.1 编译器与形式验证硬化（Tooling / Formalism）
1. **前端多端点并发水合与跨端点故障传播切片建模（`../metarch-truthsrc/lib/ears/`）**
   - 扩展 `lib/ears/` 合约检查，支持声明 `projectionPhase ∈ {Running, Rebuilding, Halted}` 的 **单调降级与粘性保持（sticky-halt）** 组合公理模板（类似已有 `crashNoBypassRules`），让前端 `monitor_ui_*` 切片能形式化约束“多端点任意 `Rebuilding`/`Halted` 不得被并发 `Running` 覆盖、单槽重建不得清除 `FAIL_HALTED`、`snapshotSeq < lastEventSeq` 不得回滚活态状态”。
   - 在 `../metarch-truthsrc/test/` 补齐前端粘性 `FAIL_HALTED` 与并发水合回归用例。
2. **EARS 契约桥接自检（`../knowledge_base/monarch/slice_specs/verify-slice-traceability.mjs`）**
   - 对带前端桥接的切片，校对 `monitor-ui/src/bridge/earsContractCli.ts` 注册的 `slice` 集合与 `MonitorUi*EarsContractSpec.scala` 1:1 对齐，并校验 `demoReplayFixture.json` 不含未在 P0 契约登记的位置前缀（如 `"pool:"`）。

#### 3.2 确定性门禁硬化（Deterministic Gate）
1. **TypeScript 边界与死代码门禁向 Scala R-38/R-39 对齐（`scripts/monarch-persistence-gate.sh` 接入 `monitor-ui/scripts/ts-hygiene-gate.mjs` + `verify-ts-lint-probes.mjs`）**
   - 新增 5 条零容忍静态规则（随 `--tier0` / `npm run lint` 执行，并配正负向探针）：
     - `TS_HYGIENE_WIRE_SCHEMA_SILENT_DEFAULT`：禁止 `readSideApiSchemas.ts` / `readSideSchemas.ts` / `custodySchemas.ts` 中对后端必选线协议字段使用 `.default(...)` 或 `.optional().default(...)`（防静默伪造 `i11Status: "PASS"`）。
     - `TS_HYGIENE_BRAND_ID_ALLOWS_BLANK`：强制所有 `*IdSchema` 必须集中在单一真源 `brandSchemas.ts` 且包含 `.trim().length > 0`（或非空正则），禁止在其他 Schema 文件重复定义带 `Brand` 的 ID Schema（消除 6 份重复 `Custody*IdSchema`）。
     - `TS_HYGIENE_UNUSED_STATUS_LABEL`：扫描 `monitorConstants.ts` 中 `MonitorStatusLabels` 与 `MonitorThresholds` 每一个 key，在 `monitor-ui/src/` 其余文件引用数为 `0` 即 FAIL（与 Scala `HYGIENE_UNUSED_READSIDE_MESSAGE_CONST` 1:1 对等）。
     - `TS_HYGIENE_UNREFERENCED_STATE_EXPORT`：扫描 `monitor-ui/src/state/` 与 `monitor-ui/src/streams/` 的具名 `export function`，要求在非自身/非仅 re-export 文件中至少 1 处运行时调用（杜绝 `summarizeCustodyPoolTotals` 类死岛）。
     - `TS_HYGIENE_AUX_HYDRATION_DROPPED_META`：对 `monitorAuxHydration.ts` 中解析多端点 `*QueryResponseSchema` 的组装函数，静态检查 `projectionPhase`、`dataSourceMode`、`snapshotSeq` 均被显式读取透传至事件载荷。
2. **前端 Vitest 分支/语句覆盖率硬门禁（`scripts/monarch-persistence-gate.sh` 与 `.pipeline/pipeline_config.json` `monitor-frontend`）**
   - 为 `monitor-ui/src/{protocol,state,streams}/` 启用 `vitest run --coverage` 硬门槛：**Statements >= 90%、Branches >= 85%**（耗时 < 5s，远低于单轮 350k tok 的 Reviewer 成本），直接前置拦截 Att 1 Finding `#7`（510 LOC 仅 4 条负向 Zod 探针）。
3. **Scala↔TS 真值线协议互验探针（`scripts/verify-p0-contract.mjs` & `MonitorUiContractTckDriversSpec.scala`）**
   - 新增一条跨语言序列化契约测试：由 Scala `ReadSideApiProtocol` 序列化真实 `MonitorSnapshotResponse` / `CustodyPoolsQueryResponse` / `DeliveryTransfersQueryResponse`（含 Fork 侧枝、`Depositing` 交接、`Halted` 态），经 Node 桥接直接喂给 TS Zod Schema + `recomputeSpatialSummaryForSse`，断言 100% 解析通过且与 Scala `SpatialConservationHelper` 算出的 `SpatialConservationSummary` 逐字段全等（根除 `recomputeSpatialSummaryForSse` 漂移与 `demoReplayFixture.json` 伪造前缀）。
4. **管道启动前门禁干跑与配置故障快速熔断（`monarch_pipeline.py` / `scripts/monarch-persistence-gate.sh`）**
   - 启动 `code` 前校验 `gates` 中展开后的命令（若检测到 `vitest run <arg>` 且输出含 `No test files found`，立即归类为 `failure_kind: "config_fault"` 并 **0 重试熔断退出**，杜绝 3x 空转烧掉 `24.1m`）。
   - 为 `run_gate` 增加基于 `(git rev-parse HEAD, git status --porcelain, gate_cmd)` 的同态结果缓存：同一干净提交上的相同 `--tier1` 门禁直接复用绿灯证明，消除 `aef9615` 上连续 3 次重复跑 `4.72m` `--tier1` 的 `9.54m` 纯浪费。

#### 3.3 工作流与技能固化（Workflow / Skill）
1. **更新 `../.agents/skills/ub-mode-workflow/SKILL.md`**：
   - 补充 **前端 Glue Slice 交付清单**：① 跨语言 wire JSON 必须经 Scala 序列化样本实测（禁手写 mock 前缀）；② `Promise.all` 多端点水合必须全量透传并收敛 `{projectionPhase, dataSourceMode, snapshotSeq}`，严禁单端点判断覆盖全局 `Rebuilding`/`Halted`；③ TypeScript 数值上限/差值守卫必须显式校验 `Number.isSafeInteger`（对等 Scala R-34 64 位防溢出）；④ 当单文件接近 `550+` LOC（如 `App.tsx` 591、`monitorStoreReducer.ts` 585、`custodySchemas.ts` 581）时在编码阶段即拆分模块。
2. **修补 `.pipeline/prompts/code_reviewer.md`、`harden_reviewer.md` 与 `monarch_pipeline.py`（彻底清算连续 3 波未落地的审查与账本债）**：
   - **增量复审落地**：`attempt >= 2` 时仅注入“前轮 Findings + `prev_attempt_sha..HEAD` 增量 diff”，禁止复审重扫未改动且前轮 PASS 的文件。
   - **零改动 `harden` 轻量核验**：当 `harden` `pre_gate_baseline` 100% 绿灯且 `HEAD == code_approved_sha`（0 行新代码）时，`harden_reviewer` 仅审核新增的 `build` / `test:e2e` / 截图或覆盖率增量证据（无需重审已被 `code` Reviewer 刚签收的全量 5,987 行 diff）。
   - **Ring 5 账本无损提取**：写入 Feedback Ledger 时先用正则剥离 `### 1.` 文件表与 `### 2. 10-Dimension Attack Matrix`（保留 `### 3. Findings` 全文至 `12,000` 字符）；修复 `slices.json` 的 `round_feedback_count` 持久化写入；对 `audit.jsonl` 改用预聚合阶段汇总表 + 完整事件列表（避免头部截断产出非法 JSON）。

#### 3.4 永久反例登记（Guardrail Ratchet — 提案 `R-40`）

- **建议写入 `../.agents/skills/ub-mode-workflow/references/monarch_guardrails_catalog.md` §2B**：

| # | Counterexample (What Went Wrong) | Permanent Guardrail / Invariant |
| :-: | :--- | :--- |
| **R-40** | **Multi-endpoint UI hydration `Rebuilding`/sticky-`FAIL_HALTED` erasure, fail-open Zod `.default` & blank branded IDs, Scala↔TS spatial drift, and unguarded `vitest run {slice_spec}` 3x loop (Wave 2b4 `W2b4-06`)**: `fetchLiveAuxiliaryViews` dropped `/monitor/custody` & `/monitor/transfers` `projectionPhase`/`dataSourceMode`/`snapshotSeq` (hiding `Rebuilding` and allowing stale HTTP polls to roll back live SSE) and single-slot rebuild cleared sticky `FAIL_HALTED`; `MonitorSnapshotResponseSchema` attached `.default(...)` silently fabricating `i11Status: "PASS"` while `z.string().min(1)` accepted blank IDs and duplicated 6 `Custody*IdSchema`s; 11 unused `MonitorStatusLabels` + dead `summarizeCustodyPoolTotals` + 510-LOC Zod schemas with only 4 negative probes escaped because TS lacked Scala R-38/R-39 sensors and Vitest coverage gates; `vitest run monitor-ui` failed 3x (`24.1m`) as `failure_kind: unknown`. | ① Multi-endpoint UI hydration MUST propagate and converge `projectionPhase` (any `Rebuilding`/`Halted` wins; sticky `FAIL_HALTED` survives rebuild), reject `dataSourceMode !== "Live"` in live mode, and guard collection replacement with `snapshotSeq >= lastEventSeq`; ② Enforce Tier-0 TS sensors (`TS_HYGIENE_WIRE_SCHEMA_SILENT_DEFAULT`, `TS_HYGIENE_BRAND_ID_ALLOWS_BLANK` via single-source `brandSchemas.ts`, `TS_HYGIENE_UNUSED_STATUS_LABEL`, `TS_HYGIENE_UNREFERENCED_STATE_EXPORT`), `Number.isSafeInteger` bounds, Scala↔TS wire/spatial parity tests, and Vitest coverage floors (`Stmt >= 90% / Branch >= 85%`) on `src/{protocol,state,streams}/`; ③ Classify `No test files found` as `config_fault` (0-retry fast-fail) and cache identical-HEAD `--tier1` gates. |

- **建议写入 `AGENTS.md` §4 的精简条目（确保 `AGENTS.md` 总行数仍锁定 `<= 150` 行）**：
  > - **`R-40`（前端多端点水合与粘性故障守恒、TS 边界对等门禁与 Vitest 覆盖底线）**：多端点水合须全量透传并收敛 `projectionPhase`/`dataSourceMode`/`snapshotSeq`（任一 `Rebuilding`/`Halted` 生效、重建保粘性 `FAIL_HALTED`、防旧 poll 回滚活态 SSE）；TS 门禁对齐 R-38/R-39 禁线协议必选字段 `.default(...)`、禁空白/重复品牌 ID（收归 `brandSchemas.ts`）、禁未引用 `MonitorStatusLabels` 与死导出并校验 `Number.isSafeInteger`；前端门禁启用 `src/{protocol,state,streams}/` Vitest 覆盖底线（`Stmt>=90%/Branch>=85%`）及 Scala↔TS 空间汇总互验；`No test files found` 归 `config_fault` 快速熔断且同提交复用 `--tier1`。

---

### 4. 效能与模型配比优化建议（Efficiency & Model Routing）

基于 `W2b4-06` 实测遥测（总挂钟 `106.12 min`、可见总消耗 `2.15M` tok、审查占比 `63.25%`），提出 5 项高杠杆优化：

1. **同提交门禁缓存 + 前端快环与 JVM `--tier1` 解耦（直接省 `10–15 min/slice`）**：
   - 实测：`--tier1 "*MonitorUi*Spec"` 跑了 5 次共 `23.61 min`（占全部门禁耗时 `93%+`），其中在零变更提交 `aef9615` 上连续重复跑了 3 次（`278.5s + 290.7s + 281.7s`），**纯浪费 `9.54 min`**。
   - 建议：在 `monarch_pipeline.py` 增加基于 `(HEAD, git_status_hash, gate_cmd)` 的门禁缓存；同时对 `monitor-frontend` 的 `code` 门禁将 `ts-hygiene + typecheck + vitest --coverage + lint`（共 `~25s`）与 Scala `--tier1 "*MonitorUi*Spec"` 排序为“快门禁全绿再跑 JVM `--tier1`”（已满足），并在 `harden` 复用已通过的 `code` `--tier1` 缓存。
2. **彻底落地 `attempt >= 2` 增量复审 + 零改动 `harden` 轻路由（预计降审查 Token `40%–50%`）**：
   - 实测：`code` Att 1 (`350.2k`) → Att 2 (`361.5k`, `+3.2%`) → Att 3 (`380.2k`, `+8.6%`) 呈逆向递增；且 `harden` Att 1 在 **0 行代码变更** 下重审全量 diff 又消耗 `267.9k` tok（`3.30m`）。
   - 建议：
     - `code_reviewer` `attempt >= 2` 强制增量模式（仅读前轮 Findings + 增量 diff），预计将 Att 2/3 从 `~370k` 压至 `~160k–190k` tok；
     - 当 `harden` `pre_gate_baseline` 全绿且 `HEAD == code_approved_sha` 时，`harden_reviewer` 路由至 `Gemini Neon (Medium)`（仅核验新增的 `build`/`test:e2e`/覆盖率证据，跳过全量代码复审），单次可由 `268k` 压至 `< 80k` tok。
3. **`code` Worker 首轮与修复轮模型配比保持稳健，不建议降级，但需前置确定性覆盖门禁**：
   - 实测：Worker Run 2 Att 2（`14.25m`, `344k` tok）与 Att 3（`13.34m`, `291k` tok）均稳定在 `rc=0` 且零 `rc=124` 超时，但因缺少 Vitest 覆盖率与 TS 边界传感器，首轮将 7 项结构性缺陷带入审查。用 `< 5s` 的 `vitest --coverage` + 5 条 TS 静态规则替代一轮 `350k` tok 审查 + `344k` tok 返工，单切片直接净省 `~700k` tok 与 `~20 min`。
4. **单文件 600-LOC 预警线与切片粒度控制**：
   - `W2b4-06` 触及 `34` 文件（含 ~19 个生产文件、`+5,987` LOC），仍高于 `R-39` 建议的 `<= 12` 生产文件上限，是 `code` 审查首轮产出 7 项缺陷（approve 率停在 `33.3%`）的重要推手。
   - 且 `App.tsx`（`591`）、`monitorStoreReducer.ts`（`585`）、`custodySchemas.ts`（`581`）均已逼近 `600` LOC 硬顶，建议在 `ts-hygiene-gate.mjs` 增加 `550` LOC 预警提示（或在下一波前端切片先拆分 `App.tsx` 布局容器与 `monitorStoreReducer.ts` 空间子 reducer）。
5. **配置故障 `0`-Retry 快速熔断**：
   - `monitor-frontend` 首跑因 `slice_spec="monitor-ui"` 撞 `No test files found` 白烧 3 次 worker 与 `24.12 min`。增加启动前 `vitest --list` / `config_fault` 识别后，此类故障耗时可从 `24.12 min` 压缩至 **`< 5s`**。

---

### 5. 待人类参与讨论与拍板议题（Human Discussion Agenda）

在执行 `python3 monarch_pipeline.py approve W2b4-06` 前，建议重点拍板以下 4 项议题：

1. **是否将连续 3 波未落地的管道/审查/账本债（增量复审、同提交门禁缓存、Feedback Ledger 去矩阵保留全部 Findings、`round_feedback_count` 修复、20k 遥测预聚合）列为进入 `W2b4-07` 前的硬前置项？**
   - 现状：审查 token 占比已连续两波卡在 `~63%`，且 Ring 5 连续 3 波因截断丢失中段 Findings；仅花 1 次小型 Harness PR 即可在后续所有切片持续回本。
2. **是否为 `monitor-ui` 正式启用 R-40 对等门禁（5 条 `ts-hygiene-gate.mjs` 规则 + `src/{protocol,state,streams}/` Vitest `Stmt>=90% / Branch>=85%` + Scala↔TS 空间汇总互验测试）？**
   - 权衡：本地前端门禁耗时仅增加 `~3–5s`，却能拦截本轮 Att 1/2 中 70%+ 的 `code-defect` 与 `test-gap`。
3. **对于 `pre_gate_baseline` 全绿且 `HEAD == code_approved_sha` 的 `harden` 阶段，是否批准采用“轻量增量复审 / `Gemini Neon (Medium)` 仅审新增 E2E 与构建证据”策略？**
   - 收益：避免 `code` 刚 `APPROVE` 后 20 分钟内在零改动代码上再烧 `268k` tok 重审全量 diff，同时保留对 E2E/Playwright/Build 证据的独立把关。
4. **是否顺手批准在 `W2b4-07`（或后续 UI 切片）前拆离已逼近 600-LOC 上限的 3 个前端文件（`App.tsx` 591、`monitorStoreReducer.ts` 585、`custodySchemas.ts` 581）？**
   - 风险：当前 3 文件距红线仅余 `9–19` 行，不拆离将在下一次 UI 修改时立刻撞 `max-lines <= 600` 门禁。

---

### 6. Dashboard 持续改进时间线标准产出（`improvements_entries`）

```json improvements_entries
[
  {
    "date": "2026-12-30",
    "link": "pipeline",
    "problem": "回填 W2b4-05 pipeline 修复：worker rc=124 归零(0/3 可见)且 harden 借 pre_gate_baseline 跳过 worker(17.3m→0m)已兑现，但同 diff 门禁缓存未落地——W2b4-06 在零改动提交 aef9615 上连续 3 次重跑 --tier1(14.18m, 纯浪费 9.54m)且 harden Run1 无审查收尾重启耗 7.65m；新暴露 monitor-frontend 将 slice_spec='monitor-ui' 传给 vitest run 致 code Run1 连续 3 次 No test files found 归为 unknown 浪耗 24.12m",
    "fix": "在 monarch_pipeline.py 与 scripts/monarch-persistence-gate.sh 将 No test files found 归类为 config_fault 并 0 重试熔断，实装基于 (HEAD, git_status_hash, gate_cmd) 的同提交门禁缓存，修复 harden 异常中断状态恢复",
    "expect": "cycle(min/rule)↓（消除 9.5m+ 零变更重复 --tier1 与 24m 配置空转），端到端无人值守通过率↑"
  },
  {
    "date": "2026-12-30",
    "link": "gate",
    "problem": "回填 W2b4-05 gate 改进：harden approve 率由 50.0% 恢复至 100.0%(1/1)且 --tier1 维持 100%(5/5, 均 4.72m)已兑现；新暴露 monitor-ui 缺失与 Scala R-38/R-39 对等的 TS 传感器及 Vitest 覆盖门槛，致 W2b4-06 code 两轮 REJECT 放行 10 项 code-defect 与 1 项 test-gap(.default 伪造 i11Status PASS、空白与重复 6 份品牌 ID、11 个未引用 MonitorStatusLabels、死导出 summarizeCustodyPoolTotals、510 LOC Zod 仅 4 条负向探针)",
    "fix": "在 scripts/monarch-persistence-gate.sh 接入 ts-hygiene-gate.mjs 新增 5 条零容忍规则(禁线协议必选 .default、单源非空 brandSchemas.ts、禁未引用 MonitorStatusLabels 与死导出、校多端点水合元数据透传)，为 src/{protocol,state,streams}/ 启用 Vitest Stmt>=90%/Branch>=85% 硬门禁并登记 R-40",
    "expect": "yield(code reviewer approve率)↑（由 33.3% 升至 >=60%），将前端边界与覆盖缺口前置至 <25s 本地门禁，cost(tok/rule)↓"
  },
  {
    "date": "2026-12-30",
    "link": "specifier",
    "problem": "回填 W2b4-05 specifier 改进未完全兑现：W2b4-06 code approve 率虽由 16.7% 升至 33.3%(1/3)但仍低于 >=50% 目标，主因复用单命令 monitor_ui_render_spatial_custody.ears 未覆盖多端点并发水合与跨语言空间聚合，致 AuxViewsLoaded 丢弃 projectionPhase/snapshotSeq、重建清除粘性 FAIL_HALTED 及 TS recomputeSpatialSummaryForSse 偏离 Scala SpatialConservationHelper 逃逸至两轮代码审查",
    "fix": "在 ../metarch-truthsrc/lib/ears/ 增加多端点投影状态单调降级与粘性 FAIL_HALTED 保持公理模板，在 scripts/verify-p0-contract.mjs 与 MonitorUiContractTckDriversSpec.scala 增加 Scala 序列化真值 JSON 直喂 TS Zod 与空间汇总逐字段互验测试，并在 ../.agents/skills/ub-mode-workflow/SKILL.md 固化前端水合与 Number.isSafeInteger 核对清单(R-40)",
    "expect": "yield(code reviewer approve率)↑（突破 >=50%），消除跨语言 wire/空间语义漂移与多端点重建故障逃逸"
  },
  {
    "date": "2026-12-30",
    "link": "reviewer",
    "problem": "回填 W2b4-04/W2b4-05 审查优化连续 3 波未兑现：W2b4-06 可见审查 token 占比仍达 63.25%(1.36M/2.15M tok, 距 <=40% 目标差 23pp)，code Att2(361.5k, +3.2%)与 Att3(380.2k, +8.6%, 0 findings)反超首审(350.2k)，且零代码改动的 harden Att1 仍耗 267.9k tok 重审已被 code Att3 刚签收的全量 diff",
    "fix": "在 monarch_pipeline.py 与 .pipeline/prompts/code_reviewer.md、harden_reviewer.md 强制落地 attempt>=2 增量复审(仅注入前轮 Findings 与增量 diff)，并对 HEAD==code_approved_sha 且 pre_gate_baseline 全绿的 harden 审查启用轻量增量核验路由(仅审新增 build/E2E/覆盖证据)",
    "expect": "cost(tok/rule)↓（复审降 40%-50%、零改动 harden 降 >=65%，审查总占比由 63.3% 压至 <=40%），同时维持 yield 稳定"
  },
  {
    "date": "2026-12-30",
    "link": "ledger",
    "problem": "回填 W2b4-04/W2b4-05 ledger 修复连续 3 波未兑现：W2b4-06 虽将 Feedback Ledger 截断上限扩至 8,000 字符，但未剥离前置 10-Dimension Attack Matrix 致 Att1(19.6k→8k)丢失 #3-#5 与 Att2(18.9k→8k)丢失 #2-#3 正文，slices.json 的 round_feedback_count 仍为 0(实际 5 条)，且 20k 遥测截断砍掉 code Run1 Att1-2 并产出非完整 JSON 头部",
    "fix": "在 monarch_pipeline.py 实装按 '### 3. Findings' 段落提取写入 Feedback Ledger(剥离文件覆盖表与 Attack Matrix、上限提至 12,000 字符)，修复 round_feedback_count 持久化计数，并在 Ring 5 注入前生成结构化全轮 stage/phase token 与耗时预聚合表替代原始 20k 截断",
    "expect": "Ring 5 缺陷正文与全轮 token/耗时账单覆盖率由 ~55% 升至 100%，自动化看板指标零失真"
  }
]
```

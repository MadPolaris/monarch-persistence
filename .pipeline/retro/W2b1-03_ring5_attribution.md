# Ring 5 Round Attribution & Harness Hardening Proposal — W2b1-03

- **Generated At**: 2026-12-24T18:57:11.634409+00:00
- **Profile**: `scala-persistence`
- **Slice Base SHA**: `626c5da`
- **Accumulated Cross-Stage Feedback Count**: 1
- **Status**: Awaiting Human Discussion & Tooling/Gate/Skill Sign-Off

---

# Ring 5 归因分析与 Harness 演进提案 — `W2b1-03`

> **分析范围**：`W2b1-03`（`monarch-control-plane` 独立进程与 15m/60m `BreakpointWait` 升级，基线 `626c5da` → `267ea53`，13 files changed, +2,381 / -88）  
> **模式**：Strict Read-Only（未修改任何文件）

---

## 1. 本轮跨阶段反馈总账（Cross-Stage Feedback Ledger）

本轮 `specify` 阶段已于前置波次锁定（4 份 `wave_2b1/control_plane_*.ears` 与 `monarch_types.json` 无未提交变更），实际执行 `code → harden` 两阶段，总耗时 **6,184.30s（103.1 分钟）**，总非缓存 Token 消耗 **3,712,009**（Cache Read **25,513,643**）。

| 阶段 | 环节 | Attempt | 来源 / 命令 | 模型 | 结果 | 耗时 (s) | Token (Total / Cache Read) | 缺陷 / 现象摘要 |
| :--- | :--- | :-: | :--- | :--- | :-: | --: | --: | :--- |
| `specify` | — | — | 已前置锁定 | — | SKIP/LOCKED | 0.00 | — | 4 份 `wave_2b1` EARS 与 `monarch_types.json` 已提交且无漂移 |
| `code` | `worker` | 1 | 实现 + TCK Driver + HTTP | `gemini-4-neon-high` | PASS (`rc=0`) | 1,160.58 | 917,711 / 9,326,615 | 一次完成 2,381 行增量（含 757 行 HTTP 路由与 545 行 HTTP 单测） |
| `code` | `gate` | 1 | `--tier1 "*ControlPlane*Spec"` | — | PASS | 258.84 | — | Tier 0 + 定向编译单测一次通过 |
| `code` | `reviewer` | 1 | Code Review | `gemini-4-neon-high` | APPROVE | 344.44 | 562,658 / 2,089,494 | 0 驳回 |
| `harden` | `pre_gate_baseline` | 0 | `--tier2 --changed-since 626c5da` | — | FAIL | 347.46 | — | 预期基线失败（`harden` 前 CRAP/覆盖/变异缺口） |
| `harden` | `worker` | 1 | 清理与加固 | `gemini-4-neon-high` | **TIMEOUT (`rc=124`)** | **1,202.01** | 673,326 / 5,693,618 | 触及 1200s 单次 Worker 超时上限，未完成退出 |
| `harden` | `gate` | 1 | `--tier2 --changed-since 626c5da` | — | **TIMEOUT (1800s)** | **1,802.01** | — | **Ledger 唯一失败记录**：在 `sbt` 执行 `Compiling 10 protobuf files` 处卡死满 1800s |
| `harden` | `worker` | 2 | 续跑 (`resumed=true`) | `gemini-4-neon-high` | PASS (`rc=0`) | 406.99 | 1,348,888 / 8,115,011 | 续跑完成加固并收尾 |
| `harden` | `gate` | 2 | `--tier2 --changed-since 626c5da` | — | PASS | 559.43 | — | Tier 0 + Scoverage/CRAP + 无插桩测试/MiMa + 变异门禁全绿 |
| `harden` | `reviewer` | 2 | Harden Review | `gemini-4-neon-high` | APPROVE | 102.54 | 209,426 / 288,905 | 0 驳回 |

### 业务代码与门禁潜在盲区清点（Diff 深度审阅发现）
虽然 `code` 与 `harden` 均获 `APPROVE` 且 `--tier2` 通过，但对截断后完整源码的静态审计发现 **4 类穿透门禁与 Reviewer 的潜在盲区**：
1. **HTTP 边界无界资源与不完整关闭**（[ControlPlaneHttpRoutes.scala](file:///Users/zhongdj/Workspaces/mad-polaris/monarch-persistence/src/main/scala/net/imadz/monarch/persistence/controlplane/ControlPlaneHttpRoutes.scala#L688-L726)）：
   - L688 使用无界 `Executors.newCachedThreadPool()`（非 daemon 线程且无并发上限，违背 §9.3 参数化留空与生产背压原则）；
   - L697 使用无上限 `exchange.getRequestBody.readAllBytes()`（单请求可触发 OOM/DoS）；
   - L726 `ControlPlaneStandaloneHandle.stop()` 仅停 `HttpServer` 与 `executor.shutdown()`，未停止 `system.systemActorOf` 派生的 `ControlPlaneActor`。
2. **拆分模式匹配中的通配符 `case _` 破坏 `sealed trait` 穷尽性检查**：
   - [ControlPlaneActor.scala](file:///Users/zhongdj/Workspaces/mad-polaris/monarch-persistence/src/main/scala/net/imadz/monarch/persistence/controlplane/ControlPlaneActor.scala#L139)（`handleTimerCommand` 末尾 `case _ => Effect.none`）与 [ControlPlaneState.scala](file:///Users/zhongdj/Workspaces/mad-polaris/monarch-persistence/src/main/scala/net/imadz/monarch/persistence/controlplane/ControlPlaneState.scala#L159)（`applyGovernanceEvent` 末尾 `case _ => this`）为降低 CCN 将 `sealed trait` 拆分为两个 helper，但末段兜底 `case _` 使 `-Werror` 无法在未来新增 `ControlPlaneCommand`/`ControlPlaneEvent` 时报非穷尽错误。
3. **持久层 `breakpointWaitLevels` 无淘汰/清理机制**：
   - [ControlPlaneActor.scala](file:///Users/zhongdj/Workspaces/mad-polaris/monarch-persistence/src/main/scala/net/imadz/monarch/persistence/controlplane/ControlPlaneActor.scala#L419-L428) `handleClearBreakpointWait` 仅清理瞬态 `trackedWaits`，而 [ControlPlaneState.scala](file:///Users/zhongdj/Workspaces/mad-polaris/monarch-persistence/src/main/scala/net/imadz/monarch/persistence/controlplane/ControlPlaneState.scala#L117) 持久化的 `breakpointWaitLevels`（写入快照 `ControlPlaneStatePO` field 17）只增不减，缺少类似 `maxTokenAuditRetained` 的上界或显式清理事件。
4. **`LotControlGateway` 生产端尚未接线 + HTTP 路由零 EARS 覆写**：
   - [ControlPlaneHttpRoutes.scala](file:///Users/zhongdj/Workspaces/mad-polaris/monarch-persistence/src/main/scala/net/imadz/monarch/persistence/controlplane/ControlPlaneHttpRoutes.scala#L738) 默认 `lotGateway = LotControlGateway.Unavailable`（仅在单测中注入替身），生产端尚未接线至 `LotEntity`；且 757 行 HTTP 路由/RBAC/状态码映射完全位于 EARS 与 Contract TCK 覆写范围之外。

---

## 2. 根因归因与穿透层诊断（Root-Cause Attribution & Escape Analysis）

### 缺陷类 A：`harden` Attempt 1 超时（`rc=124`）引发后续 Tier-2 门禁卡死 1800s
- **类别**：`(c) Workflow/Pipeline Harness 缺陷` + `(d) 切片粒度与时间预算摩擦`
- **5-Why**：
  1. 为什么浪费了 50.1 分钟（占总耗时 48.6%）？`harden` Attempt 1 Worker 1202s 超时后，Pipeline 仍继续执行了 Attempt 1 `--tier2` Gate，后者在 `sbt` 编译 protobuf 阶段卡死 1802s。
  2. 为什么 Worker 在 1200s 内做不完 `harden`？单切片包含 **2,381 行增量**（其中 1,302 行为新增 HTTP 服务器与测试），Worker 需在 1200s 内反复运行重型 `sbt` + 覆盖率 + 变异门禁。
  3. 为什么 Gate 会在 `Compiling 10 protobuf files` 处卡死 1800s？Worker `rc=124` 被终止时若未整组清理子进程（`PGID`），残留的 `sbt`/JVM 进程或未释放的 `HttpServer`/文件锁会与紧随其后的 Gate `sbt clean` 发生锁竞争或阻塞。
  4. 为什么 Worker 已经 `rc=124`（超时未完成）Pipeline 还要跑 30 分钟的 `--tier2` Gate？编排器在 Worker 非零退出时未短路跳过 Gate。
  5. 为什么 `slices.json` 显示 `round_feedback_count: 0` 而 Ledger 有 1 条失败？状态机未将 `gate_fail` 计数同步回 `slices.json`。
- **穿透层**：`Workflow/Pipeline` 编排层——超时后缺少“进程组强杀 + 跳过 Gate 直接续跑”护栏。

### 缺陷类 B：HTTP 边界无界资源（`newCachedThreadPool` / `readAllBytes` / 未停 Actor）穿透门禁与 Reviewer
- **类别**：`(a) Spec/Formalism 缺口` + `(b) Deterministic Gate 缺口`
- **5-Why**：
  1. 为什么无界线程池、无上限 Body 读取与 `stop()` 泄漏 Actor 能通过全部门禁？
  2. 为什么 `--tier0` 未拦截？[monarch-persistence-gate.sh](file:///Users/zhongdj/Workspaces/mad-polaris/monarch-persistence/scripts/monarch-persistence-gate.sh#L238-L295) 目前只扫描 `Await`、业务词、私钥、`InMemory*`、守恒夹断、`var` 等，尚未覆盖 HTTP/IO 边界资源红线。
  3. 为什么 EARS/Z3 未拦截？`W2b1-03` 的 4 份 EARS 仅建模 `ControlPlaneActor` 的 `BreakpointWait`，未覆盖 `ControlPlaneHttpRoutes` 与 `ControlPlaneHttpServer`。
  4. 为什么两次 LLM Reviewer 均给 `APPROVE`？757 行 HTTP 路由与 545 行测试同屏评审时，Reviewer 重点核对了 RBAC/401/403/审计与 TCK 接线，忽略了 JDK `HttpServer` 底层的资源上界与句柄回收细节。
- **穿透层**：`specify`（HTTP 边界未纳入参数化留空清单）→ `--tier0`（缺 HTTP 资源静态扫描）→ `code/harden reviewer`（长文件注意力稀释）。

### 缺陷类 C：为降 CCN 拆分 `sealed trait` 匹配引入 `case _` 吞掉编译期穷尽性
- **类别**：`(b) Deterministic Gate 缺口`
- **5-Why**：
  1. 为什么 `ControlPlaneActor.handleTimerCommand` 与 `ControlPlaneState.applyGovernanceEvent` 出现 `case _`？
  2. 为满足 CRAP 门禁 `CCN <= 10`，将单一 `match` 拆成 `handleCommand -> handleGovernanceCommand -> handleTimerCommand` 和 `applyRotationEvent -> applyGovernanceEvent`。
  3. 拆分后每段仅匹配部分子类型，Scala 编译器在 `-Werror` 下会报非穷尽警告，作者用 `case _ => Effect.none` / `case _ => this` 消除了警告。
  4. 结果把“未来新增命令/事件漏处理”的风险从**编译期错误**退化成了**静默丢弃（Runtime Silent Drop）**。
- **穿透层**：`--tier0`（未检测 `*Actor/*Entity/*State` 中 `sealed trait` 末段 `case _` 静默兜底）→ `harden`（CRAP 降复杂度激励无意诱导了 `case _`）。

### 缺陷类 D：`breakpointWaitLevels` 持久状态无界增长 & `LotControlGateway` 接线留债
- **类别**：`(a) Spec/Formalism 缺口` + `(c) Workflow/Integration 追踪缺口`
- **5-Why**：
  1. 为什么 `ClearBreakpointWait` 不清理 `breakpointWaitLevels`？EARS 将 `bpWaitLevel` 标为 `durable` 且 `ClearBreakpointWait` 的 `produces: []`（符合 `EARS_DURABLE_MUTATION_WITHOUT_EVENT`），因此实现严格服从了 EARS。
  2. 但 EARS 建模时只验证了“单条 `LotId+HoldId` 生命周期活性”，未检查“长期运行下只写不删的 `durable Map` 快照膨胀”。
  3. 同理，`LotControlGateway.Unavailable` 作为默认桩满足单切片隔离测试，但缺少跨切片接线追踪项，存在遗忘为断线死岛的风险（触及全局单一真源与端到端接线铁律）。
- **穿透层**：`specify`（缺持久集合有界/回收规约检查）。

---

## 3. 解决方案工具化 / 确定化 / 技能化 / 硬化提案（Concrete Ratchet Actions）

### 3.1 编译器与形式验证硬化（Tooling / Formalism）
- **目标文件**：`../metarch-truthsrc/lib/ears/`（及对应回归测试）
- **具体改动**：
  1. **持久状态集合回收/有界性静态提示（`EARS_DURABLE_KEYED_STATE_NO_PRUNE`）**：在 `check-spec` 对聚合全图做静态检查时，若 `monarch_types.json` 中声明了持久态字段（或 keyed escalation 状态）存在单调递增写入事件，但整个聚合所有切片中均无任何清理/归档/上界声明，发出显式告警（`warn`，可选 `--strict` 升级为 `error`），倒逼在 Stage 1 明确选择“事件清理”或“有界保留（如 `maxRetained`）”。
  2. **回归探针**：在 `metarch-truthsrc` 补充一条对应 `ControlPlane` 持久升级表无清理路径的单元测试用例。

### 3.2 确定性门禁硬化（Deterministic Gate）
- **目标文件**：[scripts/monarch-persistence-gate.sh](file:///Users/zhongdj/Workspaces/mad-polaris/monarch-persistence/scripts/monarch-persistence-gate.sh)
- **具体改动**：
  1. **新增 `--tier0` 静态扫描 `v4-no-unbounded-http-primitives`**：
     - 在 `v4_main_files` 中阻断 `Executors\.newCachedThreadPool`、`Executors\.newFixedThreadPool`（无自定义有界队列/daemon 工厂）与裸 `getRequestBody\.readAllBytes\(\)`，强制 HTTP 边界线程数、队列长度与 `maxBodyBytes` 经 `ControlPlaneHttpConfig` 参数化注入（落实 §9.3）。
  2. **新增 `--tier0` 静态扫描 `v4-no-sealed-silent-wildcard`**：
     - 在 `*Actor.scala`、`*Entity.scala`、`*State.scala` 中扫描 `case _ => Effect\.none` 与 `case _ => this`（排除明确的注释白名单或强制拆分为嵌套 `sealed trait` 子层级：`RotationCommand` / `GovernanceCommand` / `TimerCommand`，既满足 `CCN <= 10` 又 100% 保留 `-Werror` 穷尽性检查）。
  3. **优化 `--tier2` 的 `sbt` 启动次数与防卡死保护**（[scripts/monarch-persistence-gate.sh](file:///Users/zhongdj/Workspaces/mad-polaris/monarch-persistence/scripts/monarch-persistence-gate.sh#L394-L401)）：
     - 将后段两次独立的 `sbt -batch` 调用（`clean; ${test_cmd}; mimaReportBinaryIssues` 与 `export Test / fullClasspath`）合并为单次 `sbt` 会话或复用已编译 classpath，减少一次冷启动（省 ~40–60s）；
     - 在 `--tier2` 入口增加孤儿 `sbt`/锁检测提示，避免锁竞争直接空等 1800s。

### 3.3 工作流与技能固化（Workflow / Skill）
- **目标文件**：`../.agents/skills/ub-mode-workflow/SKILL.md`、[AGENTS.md](file:///Users/zhongdj/Workspaces/mad-polaris/monarch-persistence/AGENTS.md)（及 Pipeline 编排脚本说明）
- **具体改动**：
  1. **Worker `rc=124` 超时短路规则**：Pipeline 编排器在 Worker 返回 `rc=124`（超时）时，**必须立即按进程组（`PGID`）清理残留 `sbt`/`java` 子进程并跳过本轮 Gate**，直接进入下一次 `resumed=true` Worker 续跑（避免对半成品跑 30 分钟注定失败/挂死的 `--tier2`）。
  2. **切片拆分红线（写入 `ub-mode-workflow/SKILL.md`）**：单一 Slice 严禁把“事件溯源实体状态机（EARS 驱动）”与“>300 行的独立 HTTP/传输层适配器”捆绑交付；两者应拆分为独立切片，确保单次 Worker 稳定在 5–10 分钟内收敛。
  3. **显式接线债追踪**：在 Wave 2b2/2c 准出清单中强制登记 `LotControlGateway` 从 `Unavailable` 切换为真实 `LotEntity` 集群分片网关，并在 Wave 2c `--tier0` 禁止生产入口默认绑定 `*.Unavailable`。

### 3.4 永久反例登记（Guardrail Ratchet）
- **目标文件**：`../.agents/skills/ub-mode-workflow/references/monarch_guardrails_catalog.md` 与 [AGENTS.md](file:///Users/zhongdj/Workspaces/mad-polaris/monarch-persistence/AGENTS.md)
- **拟新增条目 `R-19`**：
  - **编号**：`R-19`（HTTP 边界有界资源、句柄闭环与密封类型穷尽性铁律）
  - **反例（Counterexample）**：Wave 2b1 `W2b1-03` 中 `ControlPlaneHttpServer` 使用无界 `Executors.newCachedThreadPool()` 与无上限 `getRequestBody.readAllBytes()`，`ControlPlaneStandaloneHandle.stop()` 未终止派生的 `ControlPlaneActor`；同时 `ControlPlaneActor`/`ControlPlaneState` 为降 CCN 拆分 `match` 时引入 `case _ => Effect.none` / `case _ => this`，屏蔽了 Scala `-Werror` 密封类型穷尽性检查。
  - **永久不变量（Permanent Invariant）**：生产 HTTP 入口必须参数化注入有界线程池与 `maxRequestBodyBytes` 并在 `stop()` 完整回收 Actor + Server 资源；拆分 `sealed trait` 模式匹配必须通过子 `sealed trait` 分层保持编译期 100% 穷尽性，严禁在 `*Actor/*Entity/*State` 写入静默 `case _` 兜底（由 `--tier0` `v4-no-unbounded-http-primitives` 与 `v4-no-sealed-silent-wildcard` 静态阻断）。

---

## 4. 效能与模型配比优化建议（Efficiency & Model Routing）

基于 `audit.jsonl` 实测数据（总耗时 **103.1 min**，其中 **50.1 min / 48.6%** 为 Attempt 1 超时与挂死损耗）：

1. **消除最大瓶颈（预期直接降耗 ~45–50%）**：
   - 修复 Worker `rc=124` 后误触发 `--tier2` Gate（-1,802s）及子进程孤儿锁问题；
   - 将类似 `W2b1-03` 的混合切片拆为 `Actor/EARS` + `HTTP/Standalone` 两片，消除单次 Worker 1200s 超时（-1,202s）。
2. **`harden` 阶段 `pre_gate_baseline` 减负（预期每次省 ~4–5 分钟）**：
   - 当前 `pre_gate_baseline` 跑完整 `--tier2`（耗时 347.46s），而 `harden` Worker 拿到结果后仍需反复迭代并重跑。建议 `pre_gate_baseline` 仅跑 `Tier 0 + Scoverage/CRAP + 变更文件变异快筛`（跳过重复的干净构建与 MiMa），把完整无插桩 `clean; testOnly; mimaReportBinaryIssues` 留给最终收口 Gate。
   - 在 `harden` Prompt 中明确要求 Worker 迭代期只对单文件运行 `node scripts/scala-mutation-gate.mjs --targets <file>`，严禁在 1200s 预算内多次运行全量 `--tier2`。
3. **模型配比建议**：
   - `code` Worker（19.3m, 917k tokens）与 `harden` Worker 均保持 `gemini-4-neon-high`（一次通过 Code Reviewer，质量稳定）。
   - `harden` Reviewer 仅耗时 102.5s / 209k tokens（在 `--tier2` 全绿后做机械核对），可继续保持或试行降档以节省配额；但 **`code` Reviewer 必须保持高档位**，并在 Prompt 中补充“非 EARS 覆盖文件（如 HTTP/Transport/IO）的边界资源与关闭闭环专项核对项”。

---

## 5. 待人类参与讨论与拍板议题（Human Discussion Agenda）

在执行 `python3 monarch_pipeline.py approve W2b1-03` 前，请拍板以下 4 项决策：

1. **是否在本切片审批前立即修复 `ControlPlaneHttpRoutes.scala` 的 3 处 HTTP 资源边界缺陷？**
   - 选项 A（推荐）：在 `approve` 前补一个小型收口提交，为 `ControlPlaneHttpConfig` 增加 `maxBodyBytes` 与有界线程池参数（替换 `newCachedThreadPool` 和裸 `readAllBytes`），并在 `ControlPlaneStandaloneHandle.stop()` 中优雅停止 `ControlPlaneActor`。
   - 选项 B：先签收 `W2b1-03`，将 HTTP 资源硬化与 `LotControlGateway` 真实接线打包至 Wave 2b2 独立切片处理。
2. **是否落地 `R-19` 两条 `--tier0` 静态门禁（`v4-no-unbounded-http-primitives` 与 `v4-no-sealed-silent-wildcard`）？**
   - 若启用 `v4-no-sealed-silent-wildcard`，需将 `ControlPlaneCommand` / `ControlPlaneEvent` 按子 `sealed trait`（如 `RotationCommand` / `GovernanceCommand` / `TimerCommand`）分层，既保持 `CCN <= 10` 又恢复 100% 编译期穷尽性。
3. **`ControlPlaneState.breakpointWaitLevels` 持久 Map 的长期增长策略如何定案？**
   - 选项 A：保持现状至 Wave 2b2，后续增加 `BreakpointWaitCleared` 轻量事件或在快照写入时按已关闭批次裁剪；
   - 选项 B：参照 `maxTokenAuditRetained` 增加有界 LRU/上限配置（需同步更新 `monarch_types.json` 与 EARS）。
4. **Pipeline 编排器优化优先级**：
   - 建议优先合入“Worker `rc=124` 强制清理 `PGID` + 跳过 Gate 直接续跑”与 `slices.json` `round_feedback_count` 同步修复，以彻底杜绝 30 分钟级 Gate 空转卡死。

# Monarch 0.4.0 (`monarch-persistence`) 单写者工程工作流规范

> 长度锁定 ≤ 150 行。基于 [ub-mode-workflow](../.agents/skills/ub-mode-workflow/SKILL.md) 定制，承接 `monarch-core` Wave 1.5 + 1.6 签收基线，用于 Wave 2 运行时持久化层交付。

## 0. 真理来源与切片喂料纪律
- **唯一基线**：[monarch_v0_4_baseline_spec.md](../knowledge_base/monarch/monarch_v0_4_baseline_spec.md) 与 [monarch_v0_4_rewrite_execution_plan.md](../knowledge_base/monarch/monarch_v0_4_rewrite_execution_plan.md)（含 §4.0–§4.7 Wave 2 升级规划）。
- **防回退附件**：[monarch_v0_4_story_and_research_appendix.md](../knowledge_base/monarch/monarch_v0_4_story_and_research_appendix.md)（206 KB）**严禁默认全量加载**，仅遇设计争议按模块检索。
- **Slice Packet 喂料**：每次只做一个授权波次切片（严禁越波），开工仅加载 3 样：① 本切片 `REQ-*`；② 相关 `F-01..F-13` 反驳禁区；③ 目标源码路径。遵循 F-04/P6 真单轨退场节奏（未授权波次不得提前改造或误删旧轨）。

## 1. 绝对红线（运行时层，违背即 FAIL）
1. **零阻塞与零退役概念**：全仓 `src/main/scala/` 严禁出现 `Await.result` / `Await.ready`、`FeederCredit`、`LotAPlusState`。
2. **纯净度与设备区零耦合**：
   - 所有 v0.4 生产文件严禁出现 12 个业务禁词：`recipe|wafer|foup|etch|sftp|salary|fundcode|tenant|quota|prebatch|bank|fab`（随各波旧轨退场，Wave 2c 扩展至全仓 = 0）；
   - `src/main/scala/net/imadz/monarch/persistence/equipment/`（含 `EquipmentHost` / `EquipmentManager`）严禁出现任何 `breakpoint` / `singlestep` 概念（F-13）。
3. **P1/P4 安全与序列化红线**：
   - 私钥严禁进入业务应用、journal、snapshot 或日志；`EquipmentHost` / `EquipmentManager` 只注入 `TokenProofVerifier`；
   - `GEN|v1` 换锁通道与 `TOK|v1` 命令通道绝对隔离（`TOK|v1` 绝不改 `authGen`）；
   - P4 载荷持久化一律经显式 `EncodedPayload(codecTypeId, schemaVersion, bytes)` + Protobuf，零 Java 序列化、零 Jackson 反射；
   - 严禁嵌第二套微步引擎或开放 `saveCheckpoint(bytes)`（F-06）。
4. **防幻觉与留空铁律（§9.3）**：超时时长、心跳失联阈值、Outbox 重推间隔、准备退避上限等全部经配置参数化注入，严禁在领域/宿主状态机中拍脑袋写死默认值。
5. **禁弱断言与严格编译**：`-release:11 -deprecation -feature -unchecked -Xlint -Werror` 零警告；所有 v0.4 单测弱断言扫描（`isRight|isLeft|include(|startWith|\.asInstanceOf`）必须为 `0`，一律断言完整值或精确 `RejectCode(disposition, businessCode)`。
6. **退出码即权威**：声称通过前必须实跑门禁退出码 = `0`，按 **设计结论 / 业务事实 / 代码错误** 三栏交付并附 **Commit Hash + 门禁原文输出**。

## 2. 四级确定性门禁命令（运行时六门禁）
- **Tier 0 · 秒级静态 + Z3（< 1s，每次修改即跑）**：`./scripts/monarch-persistence-gate.sh --tier0`
  （零 `Await` + 零退役概念 + 设备区零断点耦合 + v0.4 业务词归零 + v0.4 弱断言归零 + Z3 四证明回归）
- **Tier 1 · 快迭代编译单测（Step 2 高频跑）**：`./scripts/monarch-persistence-gate.sh --tier1 "*<TargetSpec>"`
- **Tier 2 · 清理与增量加固（~1 min，Step 3 跑）**：`./scripts/monarch-persistence-gate.sh --tier2 --changed-since <base-commit>`（命中 0 文件默认 fail-closed，纯测试/护栏提交需显式 `--allow-empty`）
  （Tier 0 + v0.4 增量插桩覆盖率 `clean; coverage; testOnly <v4-suites>; coverageReport` + 运行时 CRAP `CCN <= 10 / CRAP <= 15 / Stmt >= 90% / Branch >= 85%` + **后段无插桩** `clean; testOnly <v4-suites>; mimaReportBinaryIssues` + 变更文件热 JVM 变异 `>= 85%, compileErrors = 0`；遗留多 JVM 恢复套件留至 Tier 3）
- **Tier 3 · 波次全量准出（Step 4 签收前必跑）**：`./scripts/monarch-persistence-gate.sh --tier3`
  （Tier 0 + 全仓含遗留多 JVM 套件插桩覆盖率/CRAP 本波与全仓双报 + 无插桩全仓 `clean; test; mimaReportBinaryIssues` + 全部 v0.4 生产文件热 JVM 变异五数分报 `>= 85%, compileErrors = 0`）

## 3. 单写者四步闭环（Step 2 Commit 后推荐 `/clear` 换棒）
- **Step 1 · 防回退、留空声明与设计提纲（写业务代码前停待确认）**：列出触及 `REQ-*`、`F-xx` 禁区、全部参数化留空项、proto/状态机与旧探针翻新映射；遇未决项（如 Wave 2a2 前 `U-3`）立即停报。
- **Step 2 · Coder（最小实现 + 精确测试）**：写聚焦精确单测与实现，跑通 `--tier1`（零警告）后提交干净 Commit。**[在此停机执行 `/clear` 换棒，携 Commit Hash 进入 Step 3，破除作者盲审]**
- **Step 3 · Cleaner + Mutant（清理与加固）**：不改外部行为，跑通 `--tier2 --changed-since <base-commit>`；消灭超限复杂度、覆盖缺口与存活变异体。
- **Step 4 · QA 与证据交付**：跑通 `--tier3`，检查 `git diff --stat`，按三栏格式交付 Commit Hash + 全部门禁原始输出。

## 4. 运行时反例索引（Guardrail Ratchet）
- **沿用 `monarch-core` `C-01..C-12`**（见 Skill catalog §1B）。
- **`R-01`（容量释放与 `FeedbackAck` 解耦）**：`ProcessingCompleted` 仅置 `Idle + StoppedAwaitingUnload` 并写独立 Outbox；容量释放唯一挂接设备/EAP 上报的 `MaterialDeparted(needsPostConditioning=false)` 或 `PostConditioningCompleted`（幂等键 `(eabId, taskRunEpoch)`），`FeedbackAck` 延迟永不阻塞下一批。
- **`R-02`（`GEN|v1` vs `TOK|v1` 与 `startGen`）**：`TOK|v1` 命令通道永不修改 `authGen`（高代际拒 `TOKEN_FUTURE_GENERATION`）；`startGen` 在 `Prepare` 落账时按四层向量原子捕获，跨 `Pause/Resume` 不变，至 `MaterialDeparted` 清除。
- **`R-03`（`Idle && Available` 硬前置）**：`Prepare` 与 `onPassivate` 仅在 `Idle && Available` 合法，否则拒 `HOST_OCCUPANCY_NOT_AVAILABLE:<phase>`。
- **`R-04`（先停后判与心跳失联）**：`Abort` 经递增 `transitionEpoch` 抢占中间态（被抢占旧 Future 迟到不落 `Paused`/`Running`）；心跳失联超可配阈值进入不确定查证环，严禁伪造未进设备或自动释放容量。
- **`R-05`（Warm-JVM 管道排空与无插桩 MiMa）**：`WarmJvmWorker` 必须持续排空 `proc.stderr` 防止管道满阻塞；`mimaReportBinaryIssues` 严格置于后段无插桩 `clean; test; mimaReportBinaryIssues` 中执行。

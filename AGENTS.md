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
- **Tier 0 · 秒级静态 + Z3 + 1 档 EARS + P0 三方对账（< 1s，每次修改即跑）**：`./scripts/monarch-persistence-gate.sh --tier0`
  （零 `Await` + 零退役概念 + 设备区零断点耦合 + v0.4 业务词归零 + v0.4 弱断言归零 + Z3 五证明含活性/崩溃回归 + 1 档切片 EARS `truthsrc check-spec --types monarch_types.json --solver z3` 强类型缺口/冲突/归纳校验 + P0 契约/符号表/代码事件三方 1:1 对账）
- **Tier 1 · 快迭代编译单测（Step 2 高频跑）**：`./scripts/monarch-persistence-gate.sh --tier1 "*<TargetSpec>"`
- **Tier 2 · 清理与增量加固（~1 min，Step 3 跑）**：`./scripts/monarch-persistence-gate.sh --tier2 --changed-since <base-commit>`（命中 0 文件默认 fail-closed，纯测试/护栏提交需显式 `--allow-empty`）
  （Tier 0 + v0.4 增量插桩覆盖率 `clean; coverage; testOnly <v4-suites>; coverageReport` + 运行时 CRAP `CCN <= 10 / CRAP <= 15 / Stmt >= 90% / Branch >= 85%` + **后段无插桩** `clean; testOnly <v4-suites>; mimaReportBinaryIssues` + 变更文件热 JVM 变异 `>= 85%, compileErrors = 0`；遗留多 JVM 恢复套件留至 Tier 3）
- **Tier 3 · 波次全量准出（Step 4 签收前必跑）**：`./scripts/monarch-persistence-gate.sh --tier3`
  （Tier 0 + 全仓含遗留多 JVM 套件插桩覆盖率/CRAP 本波与全仓双报 + 无插桩全仓 `clean; test; mimaReportBinaryIssues` + 全部 v0.4 生产文件热 JVM 变异五数分报 `>= 85%, compileErrors = 0`）

## 3. 单写者四步闭环（Step 2 Commit 后推荐 `/clear` 换棒）
- **Step 1 · 防回退、留空声明与切片 EARS/BDD 生命周期闭环规约（写业务代码前必须落盘并停待确认）**：
  1. 列出触及 `REQ-*`、`F-xx` 禁区、全部参数化留空项、proto/状态机与旧探针翻新映射；遇未决项立即停报；
  2. **1 档切片 EARS / BDD 强制落盘与全链路锚定（禁仅留聊天记录，无需重型 `truth/` YAML）**：在 `knowledge_base/monarch/slice_specs/monarch_types.json` 登记本波聚合字段/命令/事件符号表，将核心命令切片写入 `knowledge_base/monarch/slice_specs/<wave>/*.ears`（首行必填 `# @req: REQ-x.y`），经 `truthsrc check-spec --types monarch_types.json --solver z3` 清零错误并由 `emit-tests --types ... --out-features` 投影锁定 `.feature`；Step 2 单测须以 `// @spec: <RULE_ID>` 100% 锚定每条 EARS 规则，由 `--tier0` `verify-slice-traceability.mjs` 自动校对 `REQ-*`、`.feature` SHA-256 新鲜度与单测覆盖率；
  3. **有状态实体 / Akka ES `A × B` 笛卡尔积剪枝与单一真源活性闭环（禁手抄状态机 `.smt2` 与隐形 `Future`）**：① 按正交维度做 **笛卡尔积 `A × B`** → 用 `axioms:` 剪掉非法格 → 对每个剩余合法格补齐出入边（凡进查证/挂起/告警态必定义显式退出命令、鉴权审计与退出事件）；② **暂态恢复与并发策略进 EARS**：凡含外部副作用暂态，必补 `<Entity>.OnRecoveryCompleted.ears`（幂等重试窗 / 非幂等查证 / 超窗转失败），并显式声明暂态期间并发请求走 Akka `Effect.stash()`、暂态拒码还是抢占状态转移；③ 在 `monarch_types.json` 声明 `enumValues` 与 `liveness.goal`，由 `truthsrc check-spec --types monarch_types.json --solver z3` **直接从 `.ears` 自动编译合图活性 SMT 证明全图零黑洞**（手写 `.smt2` 仅保留纯代数定理）；④ `--tier0` 契约与全链路指纹对账。
- **Step 2 · Coder（最小实现 + 精确测试）**：写聚焦精确单测与实现，跑通 `--tier1`（零警告）后提交干净 Commit。**[在此停机执行 `/clear` 换棒，携 Commit Hash 进入 Step 3，破除作者盲审]**
- **Step 3 · Cleaner + Mutant（清理与加固）**：不改外部行为，跑通 `--tier2 --changed-since <base-commit>`；消灭超限复杂度、覆盖缺口与存活变异体。
- **Step 4 · QA 与证据交付**：跑通 `--tier3`，检查 `git diff --stat`，按三栏格式交付 Commit Hash + 全部门禁原始输出。

## 4. 运行时反例索引（Guardrail Ratchet）
- **沿用 `monarch-core` `C-01..C-12`**（见 Skill catalog §1B）。
- **`R-01`（容量释放与 `FeedbackAck` 解耦）**：`ProcessingCompleted` 仅置 `Idle + StoppedAwaitingUnload` 并写独立 Outbox；容量释放唯一挂接设备/EAP 上报的 `MaterialDeparted(needsPostConditioning=false)` 或 `PostConditioningCompleted`（幂等键 `(eabId, taskRunEpoch)`），`FeedbackAck` 延迟永不阻塞下一批。
- **`R-02`（`GEN|v1` vs `TOK|v1` 与 `startGen`）**：`TOK|v1` 命令通道永不修改 `authGen`（高代际拒 `TOKEN_FUTURE_GENERATION`）；`startGen` 在 `Prepare` 落账时按四层向量原子捕获，跨 `Pause/Resume` 不变，至 `MaterialDeparted` 清除。
- **`R-03`（`Idle && Available` 硬前置）**：`Prepare` 与 `onPassivate` 仅在 `Idle && Available` 合法，否则拒 `HOST_OCCUPANCY_NOT_AVAILABLE:<phase>`。
- **`R-04`（先停后判与心跳失联）**：`Abort` 经递增 `transitionEpoch` 抢占中间态（被抢占旧 Future 迟到不落 `Paused`/`Running`）；心跳失联超可配阈值进入不确定查证环，严禁伪造未进设备或自动释放容量。
- **`R-05`（Warm-JVM 管道排空与无插桩 MiMa）**：`WarmJvmWorker` 必须持续排空 `proc.stderr` 防止管道满阻塞；`mimaReportBinaryIssues` 严格置于后段无插桩 `clean; test; mimaReportBinaryIssues` 中执行；`!` 变异算子仅匹配前缀一元逻辑非（排除 Akka 中缀发送算子 `!`）。
- **`R-06`（`(Idle, Occupied)` 查证态闭环与崩溃输入可见性）**：`PrepareRejected(HoldForVerification)` / `StartFailed` 进入 `(Idle, Occupied)` 必须具备显式带审计解冻退出路径（`ResolveVerificationCommand`），且重启处于 `Occupied`/`activeTask.isDefined` 时 `onRecoveryCompleted` 必须收到解码后的 `frozenInput`（绝不因 `Idle` 置 `None`）；人工解冻转 `StoppedAwaitingUnload` 时若尚未产出 Outbox 反馈，必须补发不确定反馈防上游 `LotEntity` 永等。
- **`R-07`（中间态崩溃恢复活性）**：任意中间态（尤其是 `Aborting`）崩溃重启后瞬态 `inFlightHookActive` 为 `false`，`onRecoveryCompleted` 与重试 `AbortCommand` 必须能重驱 `abort()`，严禁返回 `AlreadyApplied` 导致永久卡死。
- **`R-08`（异步钝化竞态防护）**：`RequestPassivate` / `PassivateRetryTick` / `PassivateHookSettled` 必须受 `passivating` 互斥锁与 `passivateEpoch` 保护并二次校验 `Idle && Available`，杜绝并发 `Prepare` 后被迟到钝化回调 `.thenStop()` 杀掉。
- **`R-09`（超时纪元作废与失败停机诚实性）**：`transitionTimeout` 必须持久化推进 `transitionEpoch` 并落告警（阻断迟到钩子分脑与二次回包）；`Abort` / `GracefulStop` 钩子失败严禁转 `StoppedAwaitingUnload`，必须保持未停稳查证态并触发 `DangerousKeepAlive` 告警。
- **`R-10`（契约单一真源机器对账）**：`--tier0` 运行 `scripts/verify-p0-contract.mjs` 强制核对 Scala 持久化事件与 P0 注册表 1:1 映射、一行一事件、唯一三泳道 `{PHYSICAL, JUDGMENT, CONTROL}` 与 U-3/I-1..I-10/DTO 字段；宿主侧须校验 `departedAtMillis >= enteredAtMillis`、`FeedbackAck.processBatchId` 一致，且 `verificationRequired` 不得污染 `heartbeatLost`。

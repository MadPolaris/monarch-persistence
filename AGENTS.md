# Monarch 0.4.0 (`monarch-persistence`) 单写者工程工作流规范

> 长度锁定 ≤ 150 行。基于 [ub-mode-workflow](../.agents/skills/ub-mode-workflow/SKILL.md) 定制，承接 `monarch-core` Wave 1.5 + 1.6 签收基线，用于 Wave 2 运行时持久化层交付。

## 0. 真理来源与切片喂料纪律
- **唯一基线**：[monarch_v0_4_baseline_spec.md](../knowledge_base/monarch/monarch_v0_4_baseline_spec.md) 与 [monarch_v0_4_rewrite_execution_plan.md](../knowledge_base/monarch/monarch_v0_4_rewrite_execution_plan.md)（含 §4.0–§4.7 Wave 2 升级规划）。
- **防回退附件**：[monarch_v0_4_story_and_research_appendix.md](../knowledge_base/monarch/monarch_v0_4_story_and_research_appendix.md)（206 KB）**严禁默认全量加载**，仅遇设计争议按模块检索。
- **Slice Packet 喂料**：每次只做一个授权波次切片（严禁越波），开工仅加载 3 样：① 本切片 `REQ-*`；② 相关 `F-01..F-13` 反驳禁区；③ 目标源码路径。遵循 F-04/P6 真单轨退场节奏（未授权波次不得提前改造或误删旧轨）。

## 1. 绝对红线（运行时层，违背即 FAIL）
1. **零阻塞、零退役概念与分布式 ES 纯净性**：全仓 `src/main/scala/` 严禁出现 `Await.result` / `Await.ready`、`FeederCredit`、`LotAPlusState`，严禁出现非事件溯源内存态存储（`class InMemory*` / `with TestOnly*`，内存替身仅允许位于 `src/test/scala/`，`R-15`）。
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
  （零 `Await` + 零退役概念 + 设备区零断点耦合 + v0.4 业务词归零 + v0.4 弱断言归零 + Z3 四代数证明 + 1 档切片 EARS `truthsrc check-spec --types monarch_types.json --solver z3` 含枚举域自动注入 / `EARS_DURABLE_MUTATION_WITHOUT_EVENT` / 合图与隐式 `Crash` 活性证明 + Wave 2b1+ 自动强制 `--strict-reject-branches` + `verify-slice-traceability.mjs` 含锁定 `*EarsContractSpec.scala` 校验 + P0 契约/符号表/代码事件三方 1:1 对账）
- **Tier 1 · 快迭代编译单测（Step 2 高频跑）**：`./scripts/monarch-persistence-gate.sh --tier1 "*<TargetSpec>"`
- **Tier 2 · 清理与增量加固（~1 min，Step 3 跑）**：`./scripts/monarch-persistence-gate.sh --tier2 --changed-since <base-commit>`（命中 0 文件默认 fail-closed，纯测试/护栏提交需显式 `--allow-empty`）
  （Tier 0 + v0.4 增量插桩覆盖率 `clean; coverage; testOnly <v4-suites>; coverageReport` + 运行时 CRAP `CCN <= 10 / CRAP <= 15 / Stmt >= 90% / Branch >= 85%` + **后段无插桩** `clean; testOnly <v4-suites>; mimaReportBinaryIssues` + 变更文件热 JVM 变异 `>= 85%, compileErrors = 0`；遗留多 JVM 恢复套件留至 Tier 3）
- **Tier 3 · 波次全量准出（Step 4 签收前必跑）**：`./scripts/monarch-persistence-gate.sh --tier3`
  （Tier 0 + 全仓含遗留多 JVM 套件插桩覆盖率/CRAP 本波与全仓双报 + 无插桩全仓 `clean; test; mimaReportBinaryIssues` + 全部 v0.4 生产文件热 JVM 变异五数分报 `>= 85%, compileErrors = 0`）

## 3. 单写者四步闭环（Step 2 Commit 后推荐 `/clear` 换棒）
- **Step 1 · 防回退、留空声明与切片 EARS/BDD 生命周期闭环规约（写业务代码前必须落盘并停待确认）**：
  1. 列出触及 `REQ-*`、`F-xx` 禁区、全部参数化留空项、proto/状态机与旧探针翻新映射；遇未决项立即停报；
  2. **1 档切片 EARS / BDD 与锁定可执行 Contract TCK 强制落盘（禁仅留聊天记录，无需重型 `truth/` YAML）**：在 `knowledge_base/monarch/slice_specs/monarch_types.json` 登记本波聚合字段类型、`enumValues`、`persistence: "durable" | "transient"`（瞬态必填 `resetValue`）与命令/事件符号表，将核心切片写入 `knowledge_base/monarch/slice_specs/<wave>/*.ears`（首行必填 `# @req: REQ-x.y`）；Wave 2b1+ 强制通过 `truthsrc check-spec --types monarch_types.json --strict-reject-branches --solver z3`（1 拒因 = 1 `[RULE_ID]`）并由 `emit-tests --types ... --out-features ... --out-scala ... --scala-mode contract-trait` 锁定 `.feature` 与 **4 步闭环 `*EarsContractSpec.scala`**（`before` 前置自检 + 精确 `Outcome` + 全量 `post:` 断言），Step 2 用极薄 Driver 子类接入真实被测对象，由 `--tier0` `verify-slice-traceability.mjs` 自动校验全链路 SHA-256 与 Driver 接线；
  3. **有状态实体 / Akka ES `A × B` 笛卡尔积 + ES 崩溃/TTL/异步驱动器活性闭环（禁手抄状态机 `.smt2` 与隐形 `Future`）**：① 按正交维度做 **笛卡尔积 `A × B`** → 用 `axioms:` 剪掉非法格 → 为每个合法格补齐出入边（查证/挂起/告警态必带显式退出命令、审计与事件）；② **ES 持久/瞬态分离、TTL 过期与内部驱动器进 EARS**：凡 `produces: []` 禁改 `durable` 字段（`EARS_DURABLE_MUTATION_WITHOUT_EVENT`），缓存 TTL 凭证必建 `proofFresh` + `TimeElapsed` 边，`TimerScheduler`（`*TimerTick`）与 `pipeToSelf`（`*ReplyAdapted`）须与外部同步命令分切片建模（一次性定时器未到阈值自动重挂，终态错误停周期重试），并发请求显式声明 `Effect.stash()` / 暂态拒码 / 抢占转移；③ 在 `monarch_types.json` 声明 `liveness.goal`，由 `truthsrc check-spec` 自动编译全图 + 隐式 `Crash` 恢复活性 SMT 证明零黑洞；④ `--tier0` 契约与全链路指纹对账。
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
- **`R-11`（Codec 零值样例盲区禁令）**：所有 `*SerializerSpec` 事件与快照往返样例**严禁**使用类型零值（`0`/`0L`/`false`/`None`/`Vector.empty`），每个带参字段必须填非零、非空、互相区分的哨兵值，杜绝丢字段撞默认值假绿。
- **`R-12`（ES 持久/瞬态分离与过期 `GEN|v1` 防鬼魂扇出）**：`monarch_types.json` 显式区分 `persistence: "durable" | "transient"`（瞬态含 `resetValue`）；重启恢复禁止复活已过期 `GEN|v1` 历史扇出，`stillLive.isEmpty` 同步恢复 `admissionMode = Open`，扇出中途遇 `TOKEN_EXPIRED` 立即取消无效周期重试，唤醒追平不盲发过期 proof。
- **`R-13`（一次性定时器时钟偏差重挂 + 1 拒因 1 Rule ID + 4 步锁定 Contract TCK）**：内部一次性定时器（`*TimerTick`）若遇墙钟/单调钟偏差提前触发（`elapsed < threshold`）必须自动重挂严禁静默丢弃；已 `heldForVerification` 批次禁止经 `AccountPrepareFailed` 绕过查证冻结释容；Wave 2b1+ 强制 `--strict-reject-branches` 并以 `--scala-mode contract-trait` 锁定 4 步可执行 `*EarsContractSpec.scala` 替代弱注释贴签。
- **`R-14`（EARS 全维度守卫无静默投影 + 门禁零硬编码白名单 + 单字段扰动表）**：EARS 切片严禁静默省略 `REQ-*`/P0/`monarch-core` 中的任何守卫维度（如 `bytes`/`amountMinor`/身份匹配/非负总量），Spec Reviewer 强制做维度与身份核对；多字段并行守卫（`>= 3` 字段）单测必含单字段扰动表；门禁脚本与变异测试严禁硬编码实体/套件白名单。
- **`R-15`（分布式 ES 铁律：生产代码零非 ES 内存态存储）**：Monarch 为分布式系统，`src/main/scala/` 严禁定义 `class InMemory*` 或 `extends/with TestOnly*` 非事件溯源内存存储（`--tier0` `v4-no-in-memory-state-stores` 静态阻断）；测试替身严格归位 `src/test/scala/`。
- **`R-16`（EARS 先提交再生成 TCK 铁律）**：每轮 specify/回补修改 `../knowledge_base/monarch/slice_specs/` 后，**必须先在 `../knowledge_base/monarch` git 仓提交**（`ears(<wave>): <slice> <what changed>`），再重生成 `.feature` 与 `*EarsContractSpec.scala`；任一 TCK 的 `sourceSha256` 若未命中已提交 EARS 版本即 `--tier0` 阻断。
- **`R-17`（零 `State` 可变 `var`、Map 唯一写入与禁 `Option.exists` 失效放行 / 守恒夹断）**：`*State/*Protocol/*Serializer` 严禁 `\bvar\b`；守恒 `Map`（`inFlightBatches`/`pendingDispatches`）写入须 fail-closed 判重或碰撞避让，校验缺失键严禁 `if (state.<map>.get(k).exists(...))` 静默放行，严禁 `math.max(0L, ... - ...)` 遮蔽守恒下溢（`--tier0` 静态阻断）；须配确定性种子状态机公理 Property 测试每步断言精确等式。
- **`R-18`（非守恒侧枝排空、多跳元数据保真与 TCK Driver 非零哨兵）**：排空与终态关闭须检查 `pendingDispatches.nonEmpty`（禁仅看 `pendingBreakpointItems > 0` 吞掉 `countsTowardConservation=false` 侧枝）；恢复期断点等待须过滤仍在 `activeHolds` 中的有效断点；跨跳/排空无损透传 `targetNode`/`isDecisionPoint`/实际件数与金额，不污损 `HistorySummary`；`*ContractTckDriversSpec` 须为全部守恒维度填非零哨兵。
- **`R-19`（HTTP 边界有界资源、句柄闭环与密封类型穷尽性）**：生产 HTTP 入口严禁使用无界 `Executors.newCachedThreadPool`、`Executors.newFixedThreadPool` 或裸 `getRequestBody.readAllBytes()`，须参数化注入有界守护 `ThreadPoolExecutor` 与 `maxBodyBytes`（超限返回 `413`），且 `stop()` 须同步终止派生 Actor；`*Actor/*Entity/*State` 为降 CCN 拆分 `sealed trait` 匹配时须通过子 `sealed trait` 分层保持 `-Werror` 100% 穷尽性，严禁 `case _ => Effect.none` / `case _ => this` 静默兜底（由 `--tier0` `v4-no-unbounded-http-primitives` 与 `v4-no-sealed-silent-wildcard` 阻断）。
- **`R-20`（崩溃恢复不绕过失败闭锁、Transition 枚举与 TCK 零 `[object Object]`、Binding↔EARS 边界对齐）**：持久失败态（`Halted`/`Fenced`）在进入中间恢复态（如 `Rebuilding`）期间严禁提前清空 `haltReason`，须在原子提交/切换成功时才清零，由 `liveness.crashNoBypassRules` 与 `auditProjections`/`projectedFieldsRationale` 在 Z3 证明；`SHALL transition` 必须落入声明枚举或有类型表达式，严禁 `[object Object]` 损坏 TCK（`binder.mjs`/`test-ir.mjs`/`scala-contract-tck.mjs`/`verify-slice-traceability.mjs` 联合拦截）；`verify-wave2b2-binding.mjs` 接入 `--tier0` 校验 Binding 与 EARS 分页/边界对齐；覆盖表必须包含**崩溃恢复维**与**终态闭合维**。
- **`R-21`（强类型边界、`play-json` 宏优先与 21 条 Plain FP 编码铁律，Project DNA）**：生产代码（`src/main/scala/`）**严禁**使用无类型 JSON DOM（Jackson `JsonNode`/`ObjectNode`/`ArrayNode`/`ObjectMapper`）、`Map[String, Any]` 及业务逻辑层 `JsValue`/`JsObject` 字符串键拆包；HTTP/读表 JSON 边界统一用 `play-json` 宏派生 **`Json.format[T]` / `Json.valueFormat[Id]`**（遵循内层先声明、`KeyReads`/`KeyWrites`、>22 字段分记录 `.inmap`、`.filter` 枚举校验，避免手写 `Reads`/`Writes`）。同时全面执行 Plain FP 21 条（含第 21 条禁硬编码/错误码常量化/SQL 参数化+表名枚举/连接池与方言经配置注入/单文件 `<= 600` LOC/禁 `Long.MaxValue` 伪默认/禁 `identityHandler` 静默放行/禁 `Try.toOption` 吞错），由 `checks.sbt`（`Wart.Any`/`EitherProjectionPartial`/`While`/`MutableDataStructures`）、`.scalafix.conf`、`scripts/scala-hygiene-gate.mjs`（12 类静态检查）在 `--tier0` 阻断；新模块 Specify 须附**架构 / 风格 / 安全三栏参照声明**。
- **`R-22`（Event Journal 强制 Protobuf + 单一事件真源，禁 ReadSide 镜像事件层）**：所有落盘到 Event Journal 的持久化事件与快照**必须**经 `akka.actor.serialization-bindings` 绑定继承 `SerializerWithStringManifest` 的 Protobuf（`scalapb` `.proto`）序列化器，严禁绑定 `jackson-json`/`jackson-cbor`/`java`；`monarch-readside` 投影层**必须直接消费 5 个写侧 Protobuf Event ADT**（仅允许极薄联合包装 + `Unknown` 停红分支），**严禁**在 `readside/` 重写 `*ProjectionEvent` / `*ReadSideEvent` 镜像事件层或重复定义写侧事件 `case class`（由 `--tier0` `scripts/verify-journal-protobuf-gate.mjs` 与 `HYGIENE_DUPLICATE_PROJECTION_EVENT_MIRROR` 零容忍阻断）。
- **`R-23`（标准 Akka Persistence/Projection JDBC over PostgreSQL/H2）**：统一用 Apache-2.0 `akka-persistence-jdbc 5.1.0` + `akka-projection-jdbc 1.2.5` + PostgreSQL 16+（双 schema `monarch_journal`/`monarch_readside` + `db/migrations/001..004` + HikariCP 池隔离）；H2 仅作快速测试档。门禁：`verify-wave2b2-binding.mjs` + `PostgresJdbcProjectionSpec`。
- **`R-24`（Akka Projection 框架主权与单一事务边界，零容忍）**：`JdbcHandler.process` 只做纯 `event fold + 单槽读表 CRUD`；偏移量/事务提交回滚/停机 100% 归框架（`HandlerRecoveryStrategy.fail` + `ProjectionManagement.clearOffset`）；单槽重建走官方停机清表 + `ProjectionManagement.clearOffset` + 重启重放（Barry 2026-12-27 拍板禁用双槽自研）；禁手写 `akka_projection_*` DML、禁 `session.commit/rollback/close`、禁 `currentEventsByTag` 旁路重放、禁 `ReentrantLock`、禁 `val _ = store.save*` 丢弃写结果、禁静默掩盖元数据错误。门禁：`scala-hygiene-gate.mjs`（`HYGIENE_PROJECTION_FRAMEWORK_FIGHT` / `HYGIENE_DISCARDED_SIDE_EFFECT_RESULT` / `HYGIENE_SILENT_SLOT_FALLBACK`）+ `verify-wave2b2-binding.mjs#enforcedDecisions`。
- **`R-25`（技术选型先沟通、后黄金样例、未登记 fail-closed）**：凡会让几百行以上代码长成其形状的常用 library（序列化/HTTP/DB 池等）或编程范式框架（Akka Persistence/Projection/前端框架等），**必须先停下来向 Barry 呈交候选清单（版本与现有栈对齐）+ 取舍（替掉/替不掉/手写上限）+ 推荐理由，等 Barry 拍板后才能写代码**（小工具/纯内部细节自定并登记）；拍板后**先查仓内既有金样**（如 `metarch-truthsrc/golden/...`、`playAkkaCQRS`）照着加工，找不到才先写 1 个最小完整金样（正例主干道 + 扩展/组装点 + 独立负例探针段）经确认后再铺开，并登记进 Binding `referenceCheck.{registeredCompileLibraries, goldenExemplars, enforcedDecisions}`。门禁：`verify-wave2b2-binding.mjs` 拦截任何 `build.sbt` 未登记的 Compile 依赖及缺少候选/手写上限/金样引用的选型（`BINDING_UNREGISTERED_COMPILE_DEPENDENCY` / `BINDING_DECISION_MISSING_SELECTION_FIELDS`）。
- **`R-26`（写读差分一致性、身份预检先于停机与分裂合并全守恒）**：无副作用信封身份/枚举预检必须严排在任何状态变更的 `Halted` 转移之前；读侧 Fold 须经真实五聚合事件流写读端到端检验（覆盖 Fork 非守恒侧枝、不均等 Split/Join、过期 epoch、终态关闭）零误停且单点破坏精准停红；`I-10` 须同时断言 `liveItems + termItems == totalItems`、`termItems == completedItems + failedItems` 与零悬空 `parentBranchId`。
- **`R-27`（切片复杂度预算、变基范围隔离、快慢环分层与存储/Actor 屏障）**：单切片受控规模（纯逻辑与存储/HTTP/E2E 分离），新增手写 `*Spec.scala` 硬上限 `<= 1,500` LOC（`HYGIENE_TEST_FILE_LOC_CAP`）；`readside/*Store|*Schema` 写 `monarch_rs_projection_meta` 元数据须经 `FOR UPDATE` 串行化（`HYGIENE_JDBC_SLOT_META_WITHOUT_FOR_UPDATE`），临时管理 Actor 停止须等待 `Terminated`；Docker Testcontainers 归位 `--tier2`（`--tier1` 跑快环）；`scala-mutation-gate.mjs` 增量模式自动跳过仅含 `.withTagger(...)` 的跨聚合单行接线文件；`monarch_pipeline.py` 默认禁长续跑防缓存雪崩。
- **门禁优先原则（Harness Discipline）**：凡违例 ≥ 2 次的规则必须下沉 Tier-0 确定性传感器而非扩写散文，严禁复制冗余样板副本。

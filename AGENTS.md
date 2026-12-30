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

## 4. 运行时反例索引（Guardrail Ratchet — 完整详表见 `../.agents/skills/ub-mode-workflow/references/monarch_guardrails_catalog.md`）
- **沿用 `monarch-core` `C-01..C-12`**（见 Skill catalog §1B）。
- **`R-01`**：`ProcessingCompleted` 仅置 `Idle + StoppedAwaitingUnload` + 独立 Outbox，容量唯一由 `MaterialDeparted(false)`/`PostConditioningCompleted` 释放，`FeedbackAck` 永不阻塞下批。
- **`R-02`**：`GEN|v1` 与 `TOK|v1` 通道隔离（`TOK|v1` 禁改 `authGen`）；`startGen` 在 `Prepare` 原子捕获、跨 `Pause/Resume` 不变、离站清零。
- **`R-03`**：`Prepare` 与 `onPassivate` 仅在 `Idle && Available` 合法，否则拒 `HOST_OCCUPANCY_NOT_AVAILABLE:<phase>`。
- **`R-04`**：`Abort` 经递增 `transitionEpoch` 抢占中间态；心跳失联进查证环，禁伪造未进设备或自动释容。
- **`R-05`**：`WarmJvmWorker` 持续排空 `stderr`；MiMa 仅在无插桩段执行；`!` 变异算子限一元前缀逻辑非（排除 Akka tell `!`）。
- **`R-06`**：`(Idle, Occupied)` 查证态必有带审计 `ResolveVerificationCommand` 退出；重启 `Occupied`/`activeTask.isDefined` 必须向 `onRecoveryCompleted` 交付解码 `frozenInput`。
- **`R-07`**：中间态（尤 `Aborting`）重启瞬态 `inFlightHookActive = false`，恢复与重试 `AbortCommand` 必能重驱 `abort()`。
- **`R-08`**：钝化受 `passivating` + `passivateEpoch` 保护并二次校验 `Idle && Available`，防并发 `Prepare` 后被迟到回调误杀。
- **`R-09`**：`transitionTimeout` 持久化推进 `transitionEpoch` + 告警；失败 `Abort`/`GracefulStop` 保持查证态并触发 `DangerousKeepAlive` 告警。
- **`R-10`**：`--tier0` `verify-p0-contract.mjs` 强校事件 1:1 映射、三泳道 `{PHYSICAL, JUDGMENT, CONTROL}` 与 U-3/I-1..I-10/DTO；宿主校 `departedAtMillis >= enteredAtMillis` 且 `verificationRequired` 不污 `heartbeatLost`。
- **`R-11`**：`*SerializerSpec` 往返样例严禁零值/空集合（`0`/`false`/`None`/`Vector.empty`），全部带参字段须填非零互异哨兵。
- **`R-12`**：`monarch_types.json` 声明 `persistence: "durable" | "transient"`（含 `resetValue`）；重启不复活过期 `GEN|v1` 扇出，遇 `TOKEN_EXPIRED` 即停周期重试。
- **`R-13`**：一次性定时器遇时钟偏差提前触发必自动重挂；`heldForVerification` 禁经 `AccountPrepareFailed` 释容；Wave 2b1+ 强执 `--strict-reject-branches` + 4 步锁定 `*EarsContractSpec.scala`。
- **`R-14`**：EARS 禁静默投影 `REQ-*`/P0/`monarch-core` 维度；`>= 3` 字段并行守卫配单字段扰动表；门禁脚本禁硬编码实体/套件白名单。
- **`R-15`**：分布式 ES 铁律：`src/main/scala/` 严禁 `class InMemory*` 或 `extends/with TestOnly*`（`v4-no-in-memory-state-stores`）。
- **`R-16`**：改 EARS/`monarch_types.json` 必须先在 `knowledge_base/monarch` 提交，再生成 `.feature` 与 `*EarsContractSpec.scala`（`sourceSha256` 校验）。
- **`R-17`**：`*State/*Protocol/*Serializer` 禁 `\bvar\b`、禁守恒 `math.max(0L, ... - ...)` 钳制、禁 `Option.exists` 失效放行；配确定性种子公理 Property 测试。
- **`R-18`**：排空/终态按 `pendingDispatches.nonEmpty` 判（保护非守恒侧枝），保留多跳 `targetNode`/`isDecisionPoint` 与 `HistorySummary`，TCK 驱动全维填非零哨兵。
- **`R-19`**：HTTP 边界参数化有界守护 `ThreadPoolExecutor` 与 `maxBodyBytes`（超限 `413`）且 `stop()` 停 Actor；`sealed trait` 拆分禁 `case _` 静默兜底。
- **`R-20`**：持久故障态跨中间恢复态严禁提前清 `haltReason`（Z3 `crashNoBypassRules`）；`SHALL transition` 严校枚举禁 `[object Object]` 损坏 TCK；覆盖表含崩溃恢复维与终态闭合维。
- **`R-21`**：强类型边界与 21 条 Plain FP：禁 Jackson DOM/`Map[String, Any]`/业务逻辑 `JsValue`；用 `play-json` `Json.format[T]`；`<= 600` LOC、参数化 SQL、禁 `Long.MaxValue` 伪默认/弱断言变体（`scala-hygiene-gate.mjs`）。
- **`R-22`**：Event Journal 强制 Protobuf（`scalapb` + `SerializerWithStringManifest`）；读侧直接消费写侧 Event ADT，禁镜像 `*ProjectionEvent`（`verify-journal-protobuf-gate.mjs`）。
- **`R-23`**：统一 `akka-persistence-jdbc 5.1.0` + `akka-projection-jdbc 1.2.5` + PG 16+ 双 schema + HikariCP；生产默认 fail-closed（`Postgres`、`autoCreateTables = false`）。
- **`R-24`**：Akka Projection 框架主权：`JdbcHandler.process` 仅做纯 `event fold + 单槽 CRUD`，offset/事务/重建全交框架（`ProjectionManagement.clearOffset`，禁用双槽自研），重建如实暴露 `Rebuilding` + 空视图。
- **`R-25`**：重大库/框架选型须先呈交候选与手写上限经用户拍板，优先复用仓内金样，再登记进 Binding（`verify-wave2b2-binding.mjs` 拦截未登记依赖）。
- **`R-26`**：无副作用信封身份/枚举预检先于 `Halted` 转移；读侧经真实五聚合端到端写读检验；`I-10` 严校 `liveItems + termItems == totalItems` 与零悬空 `parentBranchId`。
- **`R-27`**：新增手写 `*Spec.scala` `<= 1,500` LOC；`monarch_rs_projection_meta` 写前须 `FOR UPDATE`，停临时管理 Actor 等 `Terminated`；PG16 Docker 归 `--tier2`；增量变异跳过纯 `.withTagger` 接线文件。
- **`R-28`**：`SELECT ... FOR UPDATE` 锁锚表禁 `DELETE FROM`（防 PG `READ COMMITTED` EvalPlanQual 丢状态），须 `INSERT ... ON CONFLICT DO NOTHING` + 原地 `UPDATE`（`updated == 1`）。
- **`R-29`**：嵌入式 Play 生产禁 `Environment.simple(`，须显式传 `this.getClass.getClassLoader` 给 `Environment` 与 `ConfigFactory.load`；路由守卫收敛重复哑布尔防等价变异。
- **`R-30`**：前端 React+RxJS+TS 四层门禁（`tsconfig` 严苛 + `eslint --max-warnings 0` + `ts-hygiene-gate.mjs` + 44 探针）；按 `LIVE/REPLAY` 启停 SSE；RxJS 7 禁在 `tap` 同步触发上游 `takeUntil`（改 `takeWhile(..., true)` + `finalize`）。
- **`R-31`**：控制面网关凡内部签发 `IssueTokenCommand`，须先校验网关可用性与目标 `(areaId, equipmentId)` 存在（先 Manager 后 Host）防 404/`Unavailable` 污染 `TokenIssuedAudit` 与 `tokenExpiryBounds`；`opsTokenTtl` 双端强校 `1ms <= ttl <= HardMaxTtl`；路径分段拒空/含 `/` 返 404，`/start` 禁令排在 RBAC 后；ES TCK 驱动须查 `PersistenceTestKit` 真实 Journal 增量判定 `SucceededEmpty`/`Emitted`；新 `*EarsContractSpec.scala` 先加入 `.scalafmt.conf` 排除再跑 `scalafmtAll`。
- **`R-32`（读侧审计信封↔事件体防裂脑 + 集合语义编解码去重）**：凡同时写入物化读表与 `TimelineView` 的管控/审计事件，读侧校验器须强校非空且 `envelope.operatorId`/`reason` 与事件体 1:1 相等（违背拒 `PROJECTION_INVALID_ENVELOPE_IDENTITY`），杜绝读表与时间线审计裂脑；`play-json` 中具集合语义的枚举数组字段（如 `capabilities`）须经独立 `.filter(JsonValidationError(...))` 同时校成员合法性与 `distinct.size == size` 去重，且严禁遗留未引用错误常量。
- **`R-33`（前端控制资格变体对齐、64 位指纹强 Schema 与发前本地 Fail-Closed）**：前端镜像多变体后端资格守卫（如 `ResolveVerification` 区分 `ConfirmedNotStarted` 与 `ConfirmedStoppedAwaitingUnload`）须按变体/决议独立判定并分别门控按钮，严禁收窄为最窄分支致故障设备无法解冻；前端 Zod 对密码学指纹（`*FingerprintSha256`）须强校 `/^[0-9a-f]{64}$/` 禁 `z.string().min(1)`；编排层须统一 `.trim()` 审计字段并在必填枚举缺失时本地 fail-closed 拒发 `fetch`。
- **`R-34`（64 位防溢出与续期单调、ABA 定时与 `PostStop`、Protobuf 全量负向对称、零死配置、全仓禁领域 `case _` 与真定时恢复）**：① 容量/金额/TTL 比较跨 CommandLogic/`State`/`View` 一律防 64 位溢出（`delta <= max - used`/`Math.addExact`），持久 TTL 封顶 `<= min(Long.MaxValue/1e6, Long.MaxValue - nowMs)` 且续期保 `newExpiresAt >= currentExpiresAt && >= reservedAt` 单调，原值阈值（`0 <= warn <= esc`）先于派生布尔，时钟回拨防下溢，`State.derived == View.derived` 全态对等；② `Behaviors.withTimers` 必接 `PostStop => timers.cancelAll()`，过期 Tick 遇 `Some(other)` 禁 `timers.cancel(sharedKey)`，跨集合 ID 唯一且幂等分支全字段凭证对等；③ Event ADT↔`.proto` 1:1 零丢弃，快照全量解码（含 `Uninitialized`/`Closed`、窄枚举、空白 ID/审计串、倒挂租约）Fail-Closed 并配 `*SerializerSpec` 正向全变体+负向探针；④ `*Settings` 零死字段（`C-05`），纯 SPI 拒空白值对象 ID，全仓 v0.4 禁领域 ADT 静默 `case _ =>`，`TimerScheduler` 必配 `autoArmTimers = true` 恢复实测且 TCK Harness 禁 `fallback`/`dummy` 假哨兵；单切片 `<= 10` TCK 优先。
- **`R-35`（变异单文件底线、CCN 前置 Tier-0、`FiniteDuration` 去永真、多阶段对称与序列化双夹具去遮蔽）**：`--tier2`/`--tier3` 变异门禁在全仓 `>= 85%` 外增设单文件底线（`EventSourcedBehavior` 运行壳 `>= 80%` / 其他生产文件 `>= 75%`，`valid >= 10` 生效）；`< 1s` `scala-ccn-only`（`CCN <= 10`）前置入 `--tier0` 秒级拦截；禁对 `FiniteDuration` 写永真上限检查（仅校 `d.toMillis >= 1L`，64 位上限仅用于原始 `Long` TTL）；多阶段运行壳必测全量 `ActiveStage × {Clear, VerificationRequired}` 恢复矩阵与全部 SPI 故障分支的空白回退/同步抛异常/`Future.failed`；`*SerializerSpec` 在 `R-11` 非零哨兵外必配独立**合法下边界往返**（`1L`/`0L`）及条件守卫**分路径去遮蔽负向探针**。
- **`R-36`（类名反射弱断言禁令、复合 ID 去遮蔽、视图全字段对等、定时器单一真源与 Scoverage 堆底线）**：手写 `*Spec.scala` 严禁 `.getClass.getSimpleName`/`.getClass.getName`/`.productPrefix`/`.isInstanceOf[`（`HYGIENE_WEAK_ASSERTION_CLASS_TAG` Tier-0 零容忍拦截），终态路径必注确定性时钟断言完整 `terminalRecord`；复合身份守卫必配同值空白 ID 去遮蔽扰动；`State.toView` 对等必断言全字段（含 `driverHookActive`）；定时器截止/剩余延迟计算收归唯一共享纯函数 `CustodyTimerMath`（`HYGIENE_DUPLICATE_TIMER_MATH` 禁聚合复制）且运行壳必测 `nowMs == deadline` 与激活态恢复重入幂等；Tier-0 锁定 `.jvmopts` `-Xmx >= 4G` 底线且 `pre_gate_baseline` `tool_fault` 快速熔断。
- **`R-37`（Protobuf `oneof` 优先、历史巨石文件只降不增拆离与 Feedback Ledger 去表保正文）**：新增多变体 `sealed trait` Protobuf 载荷优先使用原生 `oneof` 子消息，避免扁平字符串判别列滋生手写 `requireAbsentOpt` 交叉守卫；改动 `> 600` LOC 历史祖父文件时将新校验/编解码器抽离为独立 `<= 300` LOC 纯模块以控制增量变异面；`monarch_pipeline.py` 统一向 `run_gate` 透传 `stage_run_id` 并在 Ring 5 Feedback Ledger 压缩时剥离冗长覆盖表以完整保留全部 Findings 正文。
- **`R-38`（ReadSide JSON 边界全量 Fail-Closed、死消息常量归零、严格空白查询参数与轮询快速失败）**：持久化读侧视图 Codec 禁裸用 `Json.format[T]`（`HYGIENE_RAW_CUSTODY_CODEC_FORMAT`），须统一校非空 ID、集合 `distinct` 去重、数值界、配对 `Option` 及 `Closed`/终态清零；`ReadSideMessages.scala` 零未引用常量（`HYGIENE_UNUSED_READSIDE_MESSAGE_CONST`）；HTTP 显式传入空白查询参数须 `400` 拒绝（禁静默转 `None`）；`ReadSideSpatial*Spec` 轮询断言禁 `.fold(_ => false, ...)` 吞错（`HYGIENE_POLL_SWALLOWED_STORE_ERROR`）且单测文件主动拆分保持 `< 1,200` LOC。
- **`R-39`（禁 `Option.forall` 放行/JDBC 空串/热查询全表读、多子句自洽隔离与无损变异短路）**：校验/辅助模块禁对 `Option` 身份/期限用 `.forall(`（`HYGIENE_FAIL_OPEN_OPTION_FORALL`）；JDBC 可空列禁写 `""`（`HYGIENE_JDBC_OPTION_EMPTY_STRING`，改 `SqlParam.OptStr`/`setNull`）；`ReadSideQueryHandler` 禁热路径 `store.loadState()`（`HYGIENE_READSIDE_HOT_QUERY_FULL_LOAD_STATE`）；全仓 `*Spec` 禁轮询吞错（`HYGIENE_POLL_SWALLOWED_STORE_ERROR`）；多子句不变式必配自洽单子句隔离负向探针防 `&& -> ||` 遮蔽，变异引擎采用逐套件 fail-fast 短路与历史杀手套件置顶无损加速，超大 Glue 切片按 `<= 10` TCK / `<= 12` 生产文件拆分。
- **`R-40`（前端多端点水合粘性故障守恒与 TS 线协议零默认门禁）**：多端点水合必须全量透传并收敛 `projectionPhase`/`dataSourceMode`/`snapshotSeq`（任一 `Rebuilding`/`Halted` 生效、单槽重建保留粘性 `FAIL_HALTED`、防旧 poll 回滚活态 SSE）；线协议 Zod Schema（`src/protocol/*Schemas.ts`）严禁 `.default(...)` 静默伪造缺省值（`TS_HYGIENE_WIRE_SCHEMA_SILENT_DEFAULT`），品牌 ID 拒绝空白且收归单一真源，前端数值上界校验 `Number.isSafeInteger`，`monitor-frontend` 门禁全量跑通 `typecheck + test + lint + test:e2e + --tier1 "*MonitorUi*Spec"`。
- **`R-41`（Glue/SPI 切片前置契约、安全遍历 Tier-0 前置、可证伪 Actor 桩与恢复/下界双夹具）**：含新 `*RejectCodes`、跨聚合血缘/坐标映射或状态机的 Glue 切片动工前须落状态迁移与拒码蓝图；Tier-0 零容忍拦截 `custody/` 与 `readside/` 不安全遍历方法（`HYGIENE_UNSAFE_TRAVERSABLE_METHOD` 禁 `.head`/`.tail`/`.min`/`.max`）；测试 Actor 桩须捕获断言出站安全/守恒标志并配真实 Actor 往返测试；规划器/注册表/SPI 必测 `1L`/`0L` 合法下边界、部分恢复临界态（如 `0 < waitingJoinCount <= activeBranchCount`）与自洽 64-bit 溢出回绕探针；Feedback Ledger 跳过 Attack Matrix 直接保留 `Findings` 正文（`12k` 上限）。
- **门禁优先原则（Harness Discipline）**：凡违例 ≥ 2 次的规则必须下沉 Tier-0 确定性传感器而非扩写散文，严禁复制冗余样板副本。

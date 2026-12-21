# Monarch 类型设计提案（2026-12-20）

> Barry 2026-12-20 21:50–21:51 亲定：把存工资业务扩展包里扩展 Monarch library 的部分弄出来，
> 按 Scala 把类型写出来、怎么注册写出来、怎么 trigger 让它跑写出来；
> 完备性总原则 [Barry 2026-12-20 23:04]：业务扩展与 library 自身能完成的部分分清，library 完备、业务扩展尽量少；机制/创建/调度/记账/生命周期归 library，业务只剩策略、规则与对接实现。据此复扫：区/manager/注册表创建原在业务 Assembly.build，已收回 library `EngineAssembly.build`+`AreaConfig`（业务只声明节点、区配置数值、codec）；其余业务侧均为策略/规则/对接（规格、feeder 查询、切分/命名策略、equipment、classifier、边表、额度账），无行为泄漏。
> 实现不用完整，类型签名要能过、泛型拼装要真验证，作为类型设计提案放进去。
> 配套源码同目录：`Library.scala`（library 扩展点）/ `Business.scala`（存工资业务扩展包）/
> `Main.scala`（只剩组装 `EngineAssembly.build（业务 Assembly 只声明）` + trigger + 探针断言；创建/supply/派发全在 library Scheduler）。真编译真跑证据在附录。
> 三档口径：**[已定]** Barry 亲定；**[提案]** Lora 推导待裁；**[现状]** 已核实代码事实。
> 命名以 2026-12-20 21:31–21:45 定案为准：`EquipmentArea` / `EquipmentAreaBatch` / `ProcessBatch`。
> 类图以 v6 为提案（另一路在画），本文不依赖图面、概念以文字为准。
> 本轮同步（Barry 裁决）：Coordinator 改名 **Scheduler**（旧名仅在此与代码注释留痕）——
> 它做调度执行：收 outcome → RouteFactory 下一跳 → 申请容量 → 递货 delegate →
> equipment trackIn/run/trackOut → feedback → 下一跳。WO-11/12/13、RT-12..16、EA-12、EA-16、
> SC-08 已裁 [已定]，SC-10/11 排后，EA-13/14/15 [提案]，详见 §4 末与 §6/§7。
> 修正（Barry 2026-12-20 23:04 批评，代码已改真跑 21 PASS）：创建 Lot/ProcessBatch/ProcessBatchPolicy、
> supply 调用、派发全在 library `Scheduler[Biz, Spec, Item]`（`run`/`dispatch`/`executeDecisions`/
> `createLots`/`createProcessBatch`），Main 只剩组装+trigger+探针，业务只提供策略/接口；
> prebatch 是路线入口正式节点，业务在该环节只占用全局 quota、其余无关，Hooks 只剩 `afterFinish`；
> 新增 `LotNamingPolicy`（library 接口+默认 `DefaultLotNaming`，业务实现 `SalaryLotNaming`）、
> `EngineAssembly`（library 形状）；`SalaryWorkOrderHooks` 无 ledger；`SalaryRouteFactory` 移入
> `Business.scala`（异构边表含 prebatch/verify/notify 边）。

## 1. 提案结论先行

1. **泛型拼装能工作**：Scheduler `run` 全链——count→自然创建子 lot（children）→建 ProcessBatchPolicy→
   调 feeder `supply`→建 ProcessBatch→派发入口 prebatch（只占用全局 quota）ready→transfer 三分→
   成功 Fork 通知/攒批申购、失败 Exit、不确定 verify 成功攒批申购，整条执行链真跑通
   （附录 TRACE 17 行，`lot=wo-2026-12-21-lot-0` 起，21 PASS）。
2. **擦除躲不掉、只能收敛**（探针已证，本提案沿用）：异构节点进蓝图时擦除收敛到 `ErasedNode`
   一处入口校验 + codec 注册表一处；错类型 fail-closed 带码，不抛 ClassCastException。
3. **Outcome 多个已裁**（§4，Barry 2026-12-20 21:59）：一个 outcome = 一类结果 + 它那组货；
   Classifier 交回一串 outcome、每个自带组；路线工厂挨个按类别查边表。
   单大 outcome 带三份名单的现算/类别化两案已否掉。
4. **history 异构风险仍在**（§5）：`List[Visit[_]]` 取回靠 pattern match，新增 outcome 类型旧代码静默落 unknown。

## 2. library 扩展点清单（`Library.scala`）

| 扩展点 | 签名要点 | 谁实现 | 档 |
|---|---|---|---|
| `WorkOrder[Biz]` | Biz 只是配置，不承载结果；无 tenant 契约 | 业务给 Biz 类型 | [已定]；参数个数未定 |
| `DataSpec[Spec]` / `LotPartitionPolicy[Spec]` | 抽象类型只定约束；Monarch 不知道按时间还是按 ID 切；WO-11 规格幂等归业务、Monarch 发现 count 对不上/切片重漏停下带码（`SupplyCheck`） | 业务 | [已定]；抽象约束形状未决 |
| `FeederRepository[Spec, Item]` | 被动 SPI：Scheduler 调 `count` 定 totalWork 再拆 lot、调 `supply(三规格, 第几个)` 取数（supply 调用收回 library，业务只实现接口）；WO-12 查询不绑任务状态、游标/条件+稳定排序取数；WO-13 业务总量归业务 | 业务 | [已定] |
| `LotNamingPolicy[Biz]` + `DefaultLotNaming` | lot 命名策略接口（library 定）+ 默认实现 workOrderId+序号；工单开始工作时 Scheduler 据此自然创建子 lot（children） | 业务可换实现（`SalaryLotNaming`） | [已定，2026-12-20 23:04] |
| `WorkOrderHooks[Biz]` / `LotHooks` | 只剩 `afterFinish`：结束后非成批回调，无 beforeStart；成批处理货、结果影响路线的事项是正式节点（如 prebatch），不挂 hook | 业务 | [已定机制]；签名/失败语义 [提案] |
| `ProcessBatchPolicy` / `EquipmentAreaBatchPolicy` | 流程层管身份 / 设备区层管容量（含缓冲排队） | 配置 | [已定] |
| `Lot[Spec]` / `ProcessBatch[Item]` / `EquipmentAreaBatch[Item]` / `ItemGroup[Item]` | 创建链：工单→子 lot（children）→ProcessBatch→EquipmentAreaBatch，创建行为全在 Scheduler；ItemGroup 只装 item、不装 outcome | library | [已定] |
| `RouteFactory[Item, O <: Outcome[Item]]` + `RouteContext` | 编排唯一主人，挨个 outcome 按类别答下一跳、返回一串 Decision；context 三件：货（在各 outcome 的 group 里）+历史+outcomes 一串，跟着货走；RT-12 outcome 兼容性归业务（protobuf 声明字段、协议定义差异） | 业务/生成 | [已定]；签名 [提案] |
| `StaticRouteFactory` / `DynamicRouteFactory` | 静态边表按类别查 / 动态现算两形态 | library/业务 | [已定方向] |
| `Decision` 五种 | Stay / MoveTo(成批策略) / Split(货划分) / Fork(同组复制并行) / Exit(带本层 outcome)；RT-13 路线是一组指令、物料调度经设备调度；RT-16 无 stage 实体 | library | [已定]；形状 [提案] |
| `BatchingPolicy` / `MergePolicy` | Immediate/Collect(size,window)；WaitAll/PassThrough；RT-15 两者不统一 | 配置下发 | [已定]；类型 [提案] |
| `Outcome[Item]` + `Classifier[Feedback, Item, O]` | 一个 outcome=一类结果+它那组货；classify 交回一串 outcome；原始 feedback 只到这一层，不降格；RT-14 feedback 一协议多次 report、每次交 classifier | 业务 | [已定] |
| `Equipment[Item, Feedback, Admission]` | trackIn/trackOut 一等操作：可审计、带校验、Either 拒绝；run 带 report 回调装多次 feedback（RT-14）；EA-16 每请求超时、失联转不确定 | 业务 | [已定强形状]；Admission 带什么 [提案 EA-13] |
| `EquipmentArea` | 地方：队列+队列大小+batch policy，队列满拒收带码；EA-12 与 EquipmentDelegate 分开 | library 实体 | [已定]；queueSize 配置/动态 [提案 EA-14] |
| `EquipmentManager` / `EquipmentDelegate` / `Reservation` / `ClientSession` | 一区一 manager；注册带 totalWork、回复合并首份圈存+delegate；delegate 现创建、用完销毁；Capacity 定性 [提案 EA-15] | library（PR #7 已实现未合并） | [现状+已定] |
| `WorkItemCodec[T]` + `CodecRegistry` | 序列化边界找回类型；查不到/错型 fail-closed 带码 | 业务实现 codec | [已定] |
| `Scheduler[Biz, Spec, Item]`（旧名 Coordinator）+ `SupplyCheck` | 创建与派发行为的主人：`run`（count→建子 lot→建 policy→调 supply→WO-11 对账→建 ProcessBatch→派发入口节点→路线→执行决定→afterFinish）、`createLots`/`createProcessBatch`、`dispatch`（申请容量→递货 delegate→trackIn/run/trackOut→classifier 一串 outcome）、`executeDecisions`；SC-08 buffer 事件溯源（骨架追加事件）；WO-11 供给对账停下带码。业务只提供策略/接口 | library | [已定] |
| `EngineAssembly` | 装配结果的 library 形状：节点注册表+各区 manager+codec 注册表；业务组装处注册扩展，之后创建/派发全在 library | library | [已定，2026-12-20 23:04] |
| `NodeRegistry` | 注册类型化节点、装配时擦除收敛；重复 NodeId fail-closed | library | [提案] |

实体判据 [Barry 确认]：新概念先问独占什么状态。Scheduler（旧名 Coordinator；货卡在哪+buffer+窗口计时）、
EquipmentArea（容量占用/在途/排队/设备状态）、EquipmentManager（容量账本）、
EquipmentDelegate（per-client 租约会话）是实体；CompositeArea 无独占状态，已去掉 [已定]。

## 3. 存工资业务扩展包（`Business.scala`，完整实例化）

业务包依赖 library，library 不知道 SalaryPlan/业务额度/tenant。每个扩展点都有实例：

| 业务类 | 实例化哪个扩展点 |
|---|---|
| `SalaryPlan(planId, fundCode, processBatchSize)` | `WorkOrder[SalaryPlan]` 的 Biz 配置 |
| `SalaryItem(itemId, originLotId, userId, amount)` | 货，带来源 lot 血缘 |
| `SalaryDataSpec` + `SalaryLotPartition` | `DataSpec` / `LotPartitionPolicy` |
| `SalaryLotNaming` | `LotNamingPolicy[SalaryPlan]` 业务实现（组装时注入 Scheduler 替代默认命名） |
| `SalaryFeeder` | `FeederRepository`（骨架内存造数，supply 由 Scheduler 调用；WO-12 真实须游标/条件+稳定排序、查询不绑任务状态、源头过滤、不全量 load） |
| `QuotaLedger`/`LedgerEntry` + `SalaryWorkOrderHooks` | 额度账由 prebatch 节点占用时写入；`SalaryWorkOrderHooks` 无 ledger、只剩 afterFinish；release 带 itemId 幂等、重复释放拒绝带码 |
| `PrebatchEquipment` + `PrebatchClassifier` + `PrebatchOutcome`（ready/rejected） | 路线入口正式节点：业务只做一件事——`run` 里占用全局 quota（总额度预留），其余无关 |
| `TransferEquipment` + `TransferClassifier` | 提交转账节点（交回成功/失败/不确定三个 outcome，各带组） |
| `VerifyEquipment` + `VerifyClassifier` | 查证节点（不确定去单独的区） |
| `NotifyEquipment` + `NotifyClassifier` | P2P 通知节点（Fork 支路，不阻塞主支路） |
| `PurchaseEquipment` + `PurchaseClassifier` | 申购节点（Item 类型不同，异构节点证据） |
| `SalaryItemCodec` | `WorkItemCodec[SalaryItem]`，注册进 `CodecRegistry` |
| `SalaryRouteFactory`（在 `Business.scala`） | 异构边表实例，按类别查：prebatch ready→transfer/rejected→Exit，transfer success→Fork/failed→Exit/uncertain→verify，verify success→Collect 申购/failed→Exit，p2p-notify sent→Exit |

## 4. 怎么注册、怎么 trigger（`Main.scala`）

**注册**：`EngineAssembly.build（业务 Assembly 只声明）()` 把五个类型化节点（prebatch/transfer/verify/p2p-notify/purchase）逐个注册进
`NodeRegistry`（重复 NodeId 返回 `Left(NODE_DUPLICATE:...)`，不许重复件），每区建一个
`EquipmentManager`，codec 注册进 `CodecRegistry`，组装结果是 library 形状 `EngineAssembly`
（registry/managers/codecs）。注册是装配期动作，擦除只发生在这里（`ErasedNode`）；Main 只剩组装+trigger+探针。

**trigger**：入口只递工单配置与取数规格（HTTP/timer/消息三种触发汇同一入口，job 幂等键 = workOrderId），
构造 `Scheduler[SalaryPlan, SalaryDataSpec, SalaryItem]` 后调 `scheduler.run(assembly, entryNode=prebatch, …)`；
创建/supply/派发全在 library，业务只注入策略/接口（feeder、切分策略、命名策略、route factory、hooks）。
`run` 执行链：调 feeder `count` 定 totalWork → `createLots` 自然创建子 lot（children，命名经 LotNamingPolicy）→
建 ProcessBatchPolicy → 调 feeder `supply` 取数 → WO-11 供给对账（count 对不上/切片重漏停下带码）→
`createProcessBatch` → `dispatch` 入口节点 prebatch（向该区 manager 注册 client session 申请容量、递货 delegate、
equipment trackIn/run/trackOut，业务只占用全局 quota）→ feedback 交 classifier 分类成一串 outcome →
RouteFactory 挨个按类别查异构边表给一串 Decision（一组指令，RT-13）→ `executeDecisions` 对每个下一跳
再 `dispatch` 真跑：prebatch ready→transfer 三分，成功组 Fork（通知区真跑 + Collect 攒批去申购）、
失败组 Exit、不确定组 MoveTo verify 真跑查证后 Collect 申购；全链终态后 `afterFinish` 收尾。

**Outcome 多个 [已定，Barry 2026-12-20 21:59]**：原拼装问题是单大 outcome 带三份名单时静态边表
按值查表匹配不上每批名单。已裁形状：一个 outcome = 一类结果 + 它那组货（成功组一个、失败组一个、
30 个不确定一个），Classifier 交回一串 outcome、每个自带组，路线工厂挨个按类别查边表；
名单在 outcome 的 group 里，边表只写类别 → 去向。单大 outcome 的现算/类别化两案已否掉，不再并存。

### 本轮裁决同步 [已定，Barry 亲定]

- **改名**：Coordinator → Scheduler（代码标识符/注释/本文；旧名只留改名说明）。
- **WO-11**：规格幂等归业务；Monarch 发现 count 对不上/切片重漏停下带码（`SupplyCheck`，负例断言 `wo11.*`）。
- **WO-12**：feeder 查询不绑任务状态，游标/条件+稳定排序取数，supply 由 Scheduler 调用。**WO-13**：业务总量归业务（prebatch 正式节点占用全局 quota，不挂 hook）。
- **创建归 library**（2026-12-20 23:04）：创建 Lot/ProcessBatch/policy、supply、派发全在 Scheduler，业务只给策略/接口；lot 命名 `LotNamingPolicy`+默认 `DefaultLotNaming`，业务实现 `SalaryLotNaming`；Hooks 只剩 afterFinish；装配形状 `EngineAssembly`。
- **RT-12**：outcome 兼容性归业务，protobuf 声明字段、协议里定义差异，读/处理业务自理。
- **RT-13**：物料调度经设备调度完成（不直接操作物料），路线给出的是一组指令。
- **RT-14**：feedback 一协议多次 report，每次交 classifier。**RT-15**：Merge/Batching 不统一。
- **RT-16**：无 stage 实体。**EA-12**：EquipmentArea 与 EquipmentDelegate 分开。
- **EA-16**：每请求超时，失联转不确定。**SC-08**：Scheduler buffer 事件溯源。
- **SC-10/11**（message transport / embedding contract）：排后，本骨架不承接。
- **EA-13** Admission 带什么、**EA-14** queueSize 配置/动态、**EA-15** Capacity 定性：[提案]，待裁。

## 5. 擦除与 history 风险（探针结论，本提案复验）

1. **异构蓝图擦除收敛一处**：`ErasedNode` 入口 ClassTag 逐件校验，错类型货实测
   `Left(ROUTE_TYPE_MISMATCH)`；节点内部全程类型化；全提案业务 cast 只有这一处 + codec 一处。
   异构边表 outcome 只能 `Any`——选项：(a) 接受 Any + 入口校验；(b) 边表按节点分片类型化。待 Barry 裁。
2. **序列化边界**：codec 注册表往返可工作，未知 typeId/目标类型错都 Left 带码；
   未接真 Akka，serializer 与 codec 成对缺一启动红、schemaVersion 演进是缺口。
3. **history 异构**：只能 `List[Visit[_]]`，取回 pattern match 穷举已知 outcome，
   新增类型旧代码静默落 unknown、编译器不报错——三处里最阴。
   RT-12 [已定]：outcome 兼容性归业务（protobuf 声明字段、协议定义差异）；本骨架 history 只作审计展示、不回读参与决策。

## 6. Concern 承接表（编号与技术需求规格同一套）

编号出自 `monarch-tech-requirements-2026-12-20.md` §1.6/§2.6/§3.6/§4.6，概要设计（类图）引用同一编号。
每类标注承接哪个 concern；「骨架」= 签名承接、实现最小；「未承接」= 本提案没碰、留给概要设计/落地。

| 类（文件） | 承接 concern | 程度 |
|---|---|---|
| `WorkOrder[Biz]`（Library） | WO-01 | 骨架 |
| `Lot` / `ProcessBatch` / `EquipmentAreaBatch`（Library，Scheduler 创建） | WO-02、WO-03 | 骨架真跑 |
| `LotNamingPolicy`/`DefaultLotNaming` / `SalaryLotNaming` | WO-02（子 lot children 命名） | 骨架 |
| `DataSpec` / `LotPartitionPolicy` / `SalaryDataSpec` / `SalaryLotPartition` / `SupplyCheck` | WO-04、WO-11（count 对不上/切片重漏停下带码，负例断言） | 骨架真跑 |
| `FeederRepository` / `SalaryFeeder` | WO-05、WO-12（查询不绑状态、游标取数 [已定]） | 骨架；WO-06 真分页未承接 |
| `SalaryItem.originLotId` | WO-07 | 骨架 |
| `ItemGroup[Item]` | WO-08、RT-05 | 完整（只装 item） |
| `PrebatchEquipment`/`PrebatchClassifier`/`PrebatchOutcome` + `QuotaLedger`；`WorkOrderHooks`/`LotHooks`（afterFinish only）/ `SalaryWorkOrderHooks`（无 ledger） | WO-09、WO-13（prebatch 正式节点只占用全局 quota、业务总量归业务 [已定]；hook 只剩结束后非成批回调） | 骨架真跑 |
| `RouteFactory` / `SalaryRouteFactory` | RT-01、RT-04、RT-11（outcome 多个、按类别查边表）、RT-13（一组指令、物料经设备调度）、RT-16（无 stage 实体） | 骨架真跑 |
| `RouteContext` / `Visit` | RT-02、RT-12（兼容性归业务 protobuf [已定]；history 风险复验） | 骨架 |
| `Classifier` + 五节点 classifier（含 prebatch） | RT-03、RT-14（一协议多次 report 交 classifier） | 骨架真跑 |
| `Decision` 五种 | RT-05、RT-09（NoEdge/ConservationBroken） | 骨架真跑 |
| `BatchingPolicy` / `MergePolicy` | RT-06、RT-07、RT-15（不统一 [已定]） | 类型骨架 |
| `NotifyEquipment`（Fork 支路） | RT-10 | 骨架；重试数值未定 |
| `EquipmentArea` | EA-01、EA-06、EA-12（与 Delegate 分开 [已定]）、EA-14（queueCapacity 配置形 [提案]） | 骨架 |
| `EquipmentManager` | EA-02、EA-03、EA-04（锁定截止字段）、EA-15（Capacity 定性 [提案]，骨架 Int） | 骨架；EA-09 真账本在 PR #7 |
| `EquipmentDelegate` / `Reservation` / `ClientSession` | EA-05、EA-08（Ack 时序回调形） | 骨架 |
| `Equipment` + 五节点 equipment（含 prebatch 入口） | EA-07、EA-13（Admission 占位 [提案]）、EA-16（每请求超时失联转不确定 [已定]） | 骨架真跑；EA-16 超时机制未实现 |
| `WorkItemEnvelope`/`WorkItemCodec`/`CodecRegistry` | EA-11 | 骨架真跑；真 Akka 未接 |
| `ErasedNode` / `NodeRegistry` | RT-09、SC-04（装配） | 骨架真跑 |
| `Scheduler[Biz, Spec, Item]`（run/dispatch/executeDecisions/createLots/createProcessBatch）/ `Main.trigger` / `EngineAssembly.build（业务 Assembly 只声明）`→`EngineAssembly` | SC-01（work order 范围 Scheduler 创建+执行链）、SC-02（一对多 session 形状）、SC-03（入口形状）、SC-04（完整循环）、SC-08（buffer 事件溯源，骨架追加事件） | 骨架真跑 |
| — | WO-10、RT-08、EA-10、SC-05..SC-07、SC-09、SC-12；SC-10/SC-11 排后 [已定] | 未承接/排后，见技术需求 |

## 7. 未决清单（待 Barry 裁；本轮已裁已移出）

1. 异构边表 Any 一张表 vs 按节点分片类型化；Admission 最终带什么 [提案 EA-13]。
2. afterFinish hook 签名与失败语义（提案形状未定，错误码类型化未定）。
3. DataSpec/分 lot 策略的抽象约束与机器校验（WO-11 责任划分已定，形状未定）。
4. 两级拆接口；拆合批记录归 Saga 形状；泛化是否成立（SC-08 buffer 事件溯源已定，落 journal 细节落地时补）。
5. queueSize 配置或动态、拆合触发、何时合决策归属 [提案 EA-14]；Capacity 定性 [提案 EA-15]。
6. 通知重试上限数值/退避；WorkOrder 类型参数个数。
7. Scheduler 真实形态（事件溯源实体、跨区 session 账本）与本骨架的差距，落地时补；SC-10/11 排后。

## 附录：编译与运行证据（原文）

环境：Scala 2.13.14（scala-library/compiler/reflect 三 jar，Maven Central），JDK 11，本 VM。
domain 无 throw/require，拒绝全是 Either 值；断言精确到完整值与错误码。

编译命令：

```
java -cp scala-library.jar:scala-compiler.jar:scala-reflect.jar scala.tools.nsc.Main \
  -cp scala-library.jar -d /tmp/monarch-proposal-classes Library.scala Business.scala Main.scala
scalac exit=0
```

运行命令与输出原文（`/tmp/monarch-run.txt`，2026-12-20 23:04 修正后真跑）：

```
java -cp scala-library.jar:/tmp/monarch-proposal-classes business.salarysaving.Main
PASS registry.nodes = List(p2p-notify, prebatch, purchase, transfer, verify)
TRACE workOrder=wo-2026-12-21 totalWork=3 lots=1 lot=wo-2026-12-21-lot-0 processBatch=wo-2026-12-21-lot-0-pb-0 items=3
TRACE scheduler.nextHop=prebatch session=client-1 capacityQuota=3
TRACE prebatchOutcomes=List(ready:List(u1, u2, u3))
TRACE decisions=List(MoveTo(transfer))
TRACE scheduler.nextHop=transfer session=client-1 capacityQuota=3
TRACE transferOutcomes=List(success:List(u1), failed:List(u2), uncertain:List(u3))
TRACE decisions@transfer=List(Fork, Exit(failed), MoveTo(verify))
TRACE scheduler.nextHop=p2p-notify session=client-1 capacityQuota=1
TRACE p2p-notifyOutcomes=List(sent:List(u1))
TRACE decisions@p2p-notify=List(Exit(sent))
TRACE exit=sent:List(u1)
TRACE queued@purchase=List(u1) batching=Collect(1000,120000)
TRACE exit=failed:List(u2)
TRACE scheduler.nextHop=verify session=client-1 capacityQuota=1
TRACE verifyOutcomes=List(success:List(u3))
TRACE decisions@verify=List(MoveTo(purchase))
TRACE queued@purchase=List(u3) batching=Collect(1000,120000)
PASS trigger.trace = List(workOrder=wo-2026-12-21 totalWork=3 lots=1 lot=wo-2026-12-21-lot-0 processBatch=wo-2026-12-21-lot-0-pb-0 items=3, scheduler.nextHop=prebatch session=client-1 capacityQuota=3, prebatchOutcomes=List(ready:List(u1, u2, u3)), decisions=List(MoveTo(transfer)), scheduler.nextHop=transfer session=client-1 capacityQuota=3, transferOutcomes=List(success:List(u1), failed:List(u2), uncertain:List(u3)), decisions@transfer=List(Fork, Exit(failed), MoveTo(verify)), scheduler.nextHop=p2p-notify session=client-1 capacityQuota=1, p2p-notifyOutcomes=List(sent:List(u1)), decisions@p2p-notify=List(Exit(sent)), exit=sent:List(u1), queued@purchase=List(u1) batching=Collect(1000,120000), exit=failed:List(u2), scheduler.nextHop=verify session=client-1 capacityQuota=1, verifyOutcomes=List(success:List(u3)), decisions@verify=List(MoveTo(purchase)), queued@purchase=List(u3) batching=Collect(1000,120000))
PASS quota.ledger = List(LedgerEntry(wo-2026-12-21-lot-0,reserve-total,3))
PASS classifier.oneOutcome = List((success,List(u1)))
PASS wo11.ok = Right(())
PASS delegate.submitOk = Right(())
PASS codec.roundtrip = Right(SalaryItem(u1,wo-2026-12-21-lot-0,user-1,100))
PASS scheduler.bufferEvents = List(supplied:3, feedback:transfer)
PASS history.recovered = List(transfer-success:1,transfer-failed:1,transfer-uncertain:1, verify-success:1)
PASS registry.duplicate = Left(NODE_DUPLICATE:transfer)
PASS registry.missing = Left(NODE_NOT_REGISTERED:nope)
PASS quota.duplicateRelease = Left(QUOTA_DUPLICATE:release-total:u2)
PASS wo11.countMismatch = Left(WO_COUNT_MISMATCH:expected=3:actual=2)
PASS wo11.sliceDuplicate = Left(WO_SLICE_DUPLICATE:u1)
PASS erased.wrongType = Left(ROUTE_TYPE_MISMATCH)
PASS route.noEdge = Left(ROUTE_NO_EDGE)
PASS trackIn.reject = Left(TRACKIN_BAD_AMOUNT)
PASS delegate.quotaExceeded = Left(DELEGATE_QUOTA_EXCEEDED)
PASS area.queueFull = Left(AREA_QUEUE_FULL)
PASS codec.unknownType = Left(CODEC_UNKNOWN_TYPE:nope)
PASS codec.wrongTargetType = Left(CODEC_TYPE_MISMATCH:salary-item)
ALL PASS
run exit=0
```

断言 21 条 PASS、TRACE 17 行，`ALL PASS`，scalac/run exit=0。正例 trace：`lot=wo-2026-12-21-lot-0`
→ prebatch ready（只占用全局 quota，`quota.ledger` key=lot 身份）→ transfer 三分 → Fork 通知/攒批申购、
Exit failed、verify 成功攒批申购；创建/supply/派发全在 Scheduler，Main 只组装+trigger+探针。
负例覆盖：重复注册、节点未注册、业务额度重复释放、WO-11 count 对不上/切片重复、错类型进节点、
查不到边、trackIn 拒绝、delegate 超容量 quota、area 队列满、codec 未知/错型——全部 fail-closed 带错误码，无静默截断、无异常。
未验：真 Akka 序列化与集群、崩溃恢复、并发容量账本、feeder 真分页——骨架不冒充落地。

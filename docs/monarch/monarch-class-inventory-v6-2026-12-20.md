# Monarch 类清单汇总 v6（2026-12-20 晚）

> 依据：v5 文字汇总 + Barry 2026-12-20 21:18–21:46 新定案 + 泛型探针报告（真编译真跑，Scala 2.13.14/JDK 11，17 条断言全 PASS）。
> Barry 定顺序：先文字汇总更新，再据文字画图。
> 完备性总原则 [Barry 2026-12-20 23:04]：业务扩展与 library 自身能完成的部分分清，library 完备、业务扩展尽量少；机制/创建/调度/记账/生命周期归 library，业务只剩策略、规则与对接实现。据此复扫：区/manager/注册表创建原在业务 Assembly.build，已收回 library `EngineAssembly.build`+`AreaConfig`（业务只声明节点、区配置数值、codec）；其余业务侧均为策略/规则/对接（规格、feeder 查询、切分/命名策略、equipment、classifier、边表、额度账），无行为泄漏。
> 修订（2026-12-20 晚，Barry 本轮裁决同步）：Coordinator 改名 Scheduler 并写实执行链；WO-11/12/13、RT-12~16、EA-10/12/16、SC-08/10/11 标 [已定]，EA-13/14/15 标 [提案]；EquipmentArea 含多种设备、合批合回原身份。本文件是文字汇总，配套图 `monarch-class-diagram-v6-2026-12-20.puml`（一等交付物）+ 同名 `.html` 渲染。
> 修订（2026-12-20 23:04，Barry 批评后代码已改、真跑 21 PASS）：创建 Lot/ProcessBatch/ProcessBatchPolicy、supply 调用、派发全在 library `Scheduler[Biz, Spec, Item]`（`run`/`dispatch`/`executeDecisions`/`createLots`/`createProcessBatch`），Main 只剩组装+trigger+探针；业务只提供策略/接口。prebatch 是路线入口正式节点，业务在该环节只做一件事——占用全局 quota（总额度预留），其余无关；`WorkOrderHooks`/`LotHooks` 只剩 `afterFinish`。新增 `LotNamingPolicy`（library 接口+默认 `DefaultLotNaming`，业务实现 `SalaryLotNaming`）、`EngineAssembly`（library 形状）、业务 `PrebatchEquipment`/`PrebatchClassifier`/`PrebatchOutcome`；`SalaryWorkOrderHooks` 无 ledger；`SalaryRouteFactory` 在 `Business.scala`（异构边表含 prebatch/verify/notify 边）。
> 三档口径：**[已定]** = Barry 亲定或明确同意；**[提案]** = Lora 推导，待 Barry 裁，不冒充定案；**[现状]** = monarch-core 0.3.0 / monarch-persistence 0.3.1 / PR #7 未合并的已核实事实。
> 实体判据 [Barry 确认]：新概念先问「独占什么状态」，答不上不进类图。值对象/SPI 接口不独占状态，靠被实体持有或被实现挣位置，表中单独标注。
> 本次只动类图相关文件；v2–v5 未改；未动任何代码仓，未合并 PR。
> **范围 [Barry 2026-12-20 21:53 定]**：本件是概要设计的一部分，现在先只做类图这一部分；状态图和时序图先不做（太复杂、有风险）。每类在表中讲清三件事：是不是泛型、带什么类型参数、职责是什么（独占什么状态）。

---

## 0. v6 相对 v5 的收正（Barry 2026-12-20 21:18–21:46）

1. **改名三件** [已定]：`ExternalArea`→`EquipmentArea`（区 = equipment + 缓冲排队容量，多出来那部分容量正是「area」二字的语义）；`PhysicalBatch`→`EquipmentAreaBatch`（按设备区的容量切的批，派发批可为机器批两三倍，因为区里能排队）；`LogicalBatch`→`ProcessBatch`（physical 改名后 logical 失去对仗；process batch 是流程层的批、身份贯穿全程，equipment area batch 是设备区的批——一层管身份、一层管容量）。图与文字不留旧名，改名理由记 §4。
2. **Equipment 形状用更强的** [已定]：入站/出站不是弱钩子，按 fab track-in/track-out 一等操作——本身是可审计事件、带校验、能拒绝；拒绝是 Either 值、不 throw（入站校验不过货进不去）；中间是真正运行的函数。签名按探针实测形状（§1.6）：`Equipment[Item, Feedback, Admission]`，接口归 library、实现归业务。
3. **Scheduler 范围与注册关系** [已定]：Scheduler 是 **work order 范围**（跨 lot 合批的 regroup buffer 在它手里，lot 范围看不见别的 lot 的货）；它对每个区的 EquipmentManager **各注册一个 client session（一对多）**，v5 图面一对一是误读，v6 标明一对多。一个区一个 manager；manager 可对应多个 delegate；delegate 对应一个 equipment；多个 Scheduler 可注册到同一 manager。
4. **业务扩展包完整展开** [已定，Barry 重点要求]：拿 salary plan / salary saving 例子，把所有该扩展的点都扩展出来放进业务扩展包，不只放 SalaryPlan 一个类（§2）。每类标它实现/实例化 library 哪个扩展点。
5. **ItemGroup 只装 item list、不装 outcome** [已定口径]：outcome 是这组货在某节点被分类的结果，属于 RouteContext 配对，不属于货本身——同组货走多站 outcome 一站一变、合批时各组 outcome 可能不同，放进 group 必过期/必写错。
6. **泛型探针结论并入**（§6）：能工作，但擦除躲不掉、只能收敛到一处；待 Barry 裁四条列未决（§5）。
7. **Coordinator 改名 Scheduler** [已定]：它是真干活的执行器——收到 outcome 后把货塞进下一跳设备区，不只是协调。全文（类名、文字、图边标签）改名，旧名只在本节与 §4 改名理由中保留。Scheduler 职责写实见模块四与 §3.1/3.2 执行链。
8. **concerns 逐条裁决同步** [已定/提案]：WO-11/12/13、RT-12~16、EA-10/12/16、SC-08/10/11 已定，EA-13/14/15 为提案，分别落进各模块 Concerns 清单与相关类行；未决清单（§5）已裁项移出。
9. **Outcome 多个** [已定，Barry 2026-12-20 21:59]：一个 outcome = 一类结果 + 它那组货（成功组一个、失败组一个、30 个不确定一个）；Classifier 交回一串 outcome、每个自带组；路线工厂挨个按类别查边表。否掉单大 outcome 带三份名单的现算/类别化两案。
10. **创建行为归 library、prebatch 正式节点** [已定，Barry 2026-12-20 23:04]：工单开始工作时自然创建子 lot（children）——创建 Lot/ProcessBatch/ProcessBatchPolicy、调用 `supply`、派发全在 library `Scheduler[Biz, Spec, Item]`，业务只提供策略/接口（取数规格、feeder、切分策略、命名策略、equipment、classifier、route factory、Biz 配置）；lot 命名经 `LotNamingPolicy`（library 定接口+默认 `DefaultLotNaming`=workOrderId+序号，业务扩展提供 `SalaryLotNaming`）。prebatch（批前准备）不是 hook，是路线入口正式节点：业务在该环节只占用全局 quota，其余无关，结果 ready/rejected 影响路线；hook 只剩非成批回调 `afterFinish`。判据：成批出现、处理这批货、结果影响去向的是正式环节；不处理货、不影响路线、只是通知业务的才是 hook。

沿用 v5 已定（不重述理由，见 v5 汇总）：CompositeArea 已删（编排是逻辑层的事）、编排归 RouteFactory + RouteContext 三件、library/业务分包单向依赖、Disposition 枚举已删、Classifier.classify、Exit 带本层 Outcome、BatchingPolicy/MergePolicy/Fork 通知支路语义、业务总量管理不进核心（prebatch 正式节点占用全局 quota、hook 只剩 afterFinish）、feeder 被动 count/supply 且 supply 由 Scheduler 调用、WorkOrder[Biz] 无 tenant 契约。

---
## 模块一：工单管理

### Concerns 清单

1. 一天的工单怎么定义：业务配置怎么挂进来、总量 totalWork 怎么定、截止与取消。
2. 20 万级数据怎么切：lot / process batch / equipment area batch 三级颗粒度，身份与容量分开管。
3. 数据规格可重复执行：同一批数据稳定拿到，不全量 load、入口内存安全。
4. 供数被动化：引擎拉取而非 feeder 主动推，count 先于切分。
5. 业务特有总量管理不进核心：prebatch 是路线入口正式节点，业务在该环节只占用全局 quota（总额度预留）、其余无关；hook 只剩 `afterFinish` 非成批回调，Monarch 只保证回调时机。
6. 货的身份与血缘：合批只合并投递，来源 lot 可追溯。
7. WO-11 [已定]：数据规格可重复/幂等由业务负责；Monarch 须发现 count 对不上或切片重漏，发现即带错误码停下，不静默继续。
8. WO-12 [已定]：feeder 查询不绑任务状态，走游标取数（稳定排序+游标，保证切片相邻、可重复、不重不漏）。
9. WO-13 [已定]：业务总量归业务算；Scheduler 只管货卡在哪与派发，不算业务总量。
10. 创建行为归 library [已定，2026-12-20 23:04]：工单开始工作时自然创建子 lot（children）；创建 Lot/ProcessBatch/ProcessBatchPolicy、调用 supply 全在 Scheduler，业务只给策略/接口，lot 命名经 LotNamingPolicy。

### 类清单（library + salary saving 业务扩展）

| 类 | 泛型与类型参数 | 一句话职责 | 独占状态 / 挣位置的理由 | 档 |
|---|---|---|---|---|
| `WorkOrder<Biz>` | 泛型，参数 Biz（业务配置类型） | 一天的工单：带业务类型参数（如 `WorkOrder[SalaryPlan]`），管总量与截止；开始工作时由 Scheduler 自然创建子 lot（children） | 实体：工单身份、totalWork、切分进度；Biz 只是配置不承载结果，无 tenant 契约 | [已定]；参数个数未定 |
| `Lot` | 非泛型（代码形 `Lot[Spec]`） | 工单的一片（子 lot/children 之一）：持可重复执行的数据规格；由 Scheduler `createLots` 创建、命名经 `LotNamingPolicy`，ProcessBatch 由 Scheduler `createProcessBatch` 创建（lotId+序号拼身份） | 实体：lot 身份、数据规格、已切批数；现状近似 job | [已定]；[现状] 无 lot 词 |
| `ProcessBatch`（原 LogicalBatch） | 非泛型 | 流程层的一批，身份贯穿全程；无 stage 实体、节点就是区 [RT-16 已定] | 实体：批身份、itemIds | [已定改名]；RT-16 [已定] |
| `EquipmentAreaBatch`（原 PhysicalBatch） | 非泛型 | 按设备区容量切的一批，自带具体错误信息直交 classifier | 值对象：批身份与成员快照，状态在执行它的 area | [已定改名] |
| `Item` | 非泛型（业务形态由 SalaryItem 等具体化） | 一件货，带来源 lot 标识 | 实体：item 身份、originLotId 血缘；合批只合并投递不合并身份 | [已定]；originLotId [提案] |
| `ItemGroup<Item>` | 泛型，参数 Item（货的类型） | 同命运一组货，分叉/成批/advance 的基本单位；**只装 item list，不装 outcome** | 值对象：成员列表 | [已定] |
| `DataSpec<Spec>` | 泛型，参数 Spec（规格形态） | 取数规格：可重复执行、稳定拿同一批，类比 where 条件但逻辑/物理分开 | 抽象类型：只定约束，实现归使用方；Monarch 不知道按时间还是按 ID 切 | [已定方向]，形状未决 |
| `LotPartitionPolicy` | 非泛型（抽象类型，子集规则由实现定） | 分 lot 策略：子集规则由客户定；切分规则归业务、创建 Lot 行为归 Scheduler | 抽象类型，同上 | [已定方向] |
| `LotNamingPolicy<Biz>` / `DefaultLotNaming` | 泛型，参数 Biz | lot 命名策略接口（library 定）：`lotId(order, index)`；默认实现 `DefaultLotNaming` = workOrderId+序号（如 `wo-2026-12-21-lot-0`），业务可换自己的实现 | SPI + library 默认实现；命名规则可覆盖、创建行为不外泄 | [已定，2026-12-20 23:04] |
| `ProcessBatchPolicy`（原 LogicalBatchPolicy） | 非泛型 | process batch 批大小（旧代码 5000）；policy 对象由 Scheduler 从 Biz 配置读批大小后创建 | 值对象 | [已定改名] |
| `EquipmentAreaBatchPolicy`（原 PhysicalBatchPolicy） | 非泛型 | 各设备区自己的批大小（区容量含缓冲排队） | 值对象 | [已定改名] |

创建链 [已定]：WorkOrder 开始工作时自然创建子 Lot（children），Lot 下多个 ProcessBatch，ProcessBatch 下多个 EquipmentAreaBatch；EquipmentAreaBatch 与 ProcessBatch 都含 Item。创建行为全在 library Scheduler（`createLots`/`createProcessBatch`/建 `ProcessBatchPolicy`，命名经 `LotNamingPolicy`），业务只提供切分/命名等策略与接口。例：20 万/lot → 40 个 process batch（5000）→ 200 个 equipment area batch（1000）。

| 类 | 泛型与类型参数 | 一句话职责 | 独占状态 / 挣位置的理由 | 档 |
|---|---|---|---|---|
| `FeederRepository<Spec, Item>` | 泛型，参数 Spec+Item | 被动供数接口：`count(spec)` 供 Scheduler 定 totalWork 再拆 lot；`supply(取数规格, lot 分批规格, process batch 规格, 第几个)` 由 Scheduler 调用取数（supply 调用收回 library，业务只实现 feeder 接口） | SPI：引擎 kick off 后 Scheduler 来调，feeder 不是 client、不主动调 Scheduler | [已定]；探针只探签名形状 |
| `WorkOrderHooks<Biz>` / `LotHooks` | 泛型 Biz / 非泛型 | 只剩 `afterFinish`：工单/lot 结束后的非成批业务回调（如对账通知），无 beforeStart；成批处理货、结果影响路线的事项（如 prebatch 占用全局 quota）是正式节点、不挂 hook | SPI：业务事项不进核心，Monarch 只保证回调时机 | [已定机制，2026-12-20 23:04 收窄]；签名/失败语义未决 |

业务扩展（实现/实例化上表扩展点）：

| 类 | 泛型与类型参数 | 一句话职责 | 实现/实例化哪个扩展点 | 档 |
|---|---|---|---|---|
| `SalaryPlan` | 非泛型（实例化 WorkOrder[SalaryPlan]） | 存工资计划配置；只是配置，不承载结果、给不出分类 | `WorkOrder[SalaryPlan]` 的 Biz 实例化 | [已定] |
| `SalaryItem` | 非泛型（Item 具体形态） | 一件货：一名用户的存工资计划行（userId/amount/planId），带 originLotId | `Item` 的业务形态；`ItemGroup[SalaryItem]` | [已定示例] |
| `SalaryDataSpec` | 非泛型（DataSpec 具体规格） | 取数规格实现：`STATUS=Active AND NEXT_EXECUTION_DATE=executeDate` 稳定排序、可重复执行 | 实现 `DataSpec<Spec>` | [已定示例]；规格形状未决 |
| `SalaryLotPartition` | 非泛型 | 分 lot 策略实现：按 ID 区间/兼容键切子集 | 实现 `LotPartitionPolicy` | [提案示例] |
| `SalaryLotNaming` | 非泛型 | lot 命名策略业务实现：给子 lot 定业务侧名字（组装时注入 Scheduler，替代默认命名） | 实现 `LotNamingPolicy<SalaryPlan>` | [已定，2026-12-20 23:04] |
| `SalaryFeeder` | 非泛型（FeederRepository[SalaryDataSpec, SalaryItem] 具体化） | 被动供数：count 定 totalWork，supply 按三规格+批号游标分页取数、源头过滤；supply 由 Scheduler 调用 | 实现 `FeederRepository<SalaryDataSpec, SalaryItem>` | [已定示例]；supply 全程未探 |

| 类 | 泛型与类型参数 | 一句话职责 | 实现/实例化哪个扩展点 | 档 |
|---|---|---|---|---|
| `QuotaLedger` / `LedgerEntry` | 非泛型 | 金融代销额度池（total/user 两维，带 itemId 幂等只算一次）；fab 可能不存在 | 由 `PrebatchEquipment.run` 占用全局 quota 时写入，非 Monarch 核心、不经 hook | [已定] |
| `SalaryWorkOrderHooks` | 非泛型 | 只剩 `afterFinish` 非成批回调（结束后对账通知类）；无 ledger、不锁额度 | 实现 `WorkOrderHooks<SalaryPlan>` | [已定机制，2026-12-20 23:04]；签名未决 |

### Concern → Class 对照

| Concern | 落地 class | 职责落点 |
|---|---|---|
| 工单定义与总量 | `WorkOrder<Biz>`、`FeederRepository.count` | WorkOrder 独占工单身份/totalWork/切分进度；Biz 只作配置 |
| 三级切分 | `Lot`、`ProcessBatch`、`EquipmentAreaBatch` 及三 policy | ProcessBatch 管身份，EquipmentAreaBatch 管区容量 |
| 可重复取数 | `DataSpec<Spec>`、`LotPartitionPolicy`、`SalaryDataSpec` | 规格抽象归 library，具体条件归业务 |
| 被动供数 | `FeederRepository<Spec, Item>`、`SalaryFeeder` | Scheduler 调用 count/supply，feeder 只实现接口、不主动推 |
| 业务总量管理不进核心（WO-09/WO-13） | `PrebatchEquipment`/`PrebatchClassifier`/`PrebatchOutcome`、`QuotaLedger`、`WorkOrderHooks`/`LotHooks`（afterFinish only）、`SalaryWorkOrderHooks` | prebatch 正式节点只占用全局 quota；hook 只剩结束后非成批回调，library 不碰业务额度 |
| 身份血缘 | `Item.originLotId`、`ItemGroup<Item>` | 合批不合并身份，按 originLotId 拆回记账 |

---

## 模块二：工艺路线管理

### Concerns 清单

1. 下一跳谁决定：编排职责单一归属，不混进 area/Scheduler（CompositeArea 已删的根源）。
2. 决策依据是什么：当前这批货 + 加工历史 + 本次分类结果（一串 outcome、每个带组），原始反馈不进调度层。
3. 结果分类：事实与解释分开，每节点 outcome 类型不同、不降格，disposition 不是独立类型。
4. 分叉形态：分组分叉（Split，货划分）vs 并行分叉（Fork，同组复制，通知副作用支路）。
5. 静态路线与动态路线：银行固定 graph vs fab 按分类定下一站，一套接口两种实现。
6. 异构节点类型安全：擦除收敛一处、fail-closed；history 异构 outcome 风险。
7. 查不到边不许猜：fail-closed 带错误码。
8. RT-12 [已定]：outcome 兼容性归业务——用 protobuf 声明字段并在协议里定义差异，读/处理时业务自理，Monarch 不做兼容转换。
9. RT-13 [已定]：物料调度经设备调度完成，不另设独立物料调度层（不能直接操作晶圆，移动须操作天车等设备）；路线可能给一组指令而非单个下一跳。
10. RT-14 [已定]：feedback 一个协议、多次 report，交 classifier 决定何时产出 outcome（不搞多协议共存）。
11. RT-15 [已定]：MergePolicy 与 BatchingPolicy 不统一，各管各的（成批时机 vs 区内合批）。
12. RT-16 [已定]：无 stage 实体，节点就是区（EquipmentArea）；充值/申购这类区群组不另设 stage 实体节点。

### 类清单（library + salary saving 业务扩展）

| 类 | 泛型与类型参数 | 一句话职责 | 独占状态 / 挣位置的理由 | 档 |
|---|---|---|---|---|
| `RouteFactory<Item, O <: Outcome[Item]>` | 泛型，参数 Item+O | 逻辑编排的唯一主人：看 RouteContext，对一串 outcome 挨个按类别回答下一跳 `next(context): Either[RouteError, List[Decision]]`，直派 equipment area | 接口：编排逻辑本身；静态/动态两实现。职责不混进 area/Scheduler | [已定]；签名 [提案] |
| `RouteContext<Item, O>` | 泛型，参数 Item+O（history 异构见 §6） | 跟着货走的编排上下文，三件：当前这批货（在一串 outcome 各自的 group 里 + 当前节点）、加工历史（history）、这一次工区反馈的分类结果（outcomes 一串） | 值对象：advance 时随货传递；原始反馈不进来 | [已定三件]；字段形状 [提案]；history 异构见 §6 |
| `StaticRouteFactory` | 泛型（同 RouteFactory 的 Item+O，边表实例时具体化） | 静态实现：边表 `Map[(NodeId, 类别), DecisionTemplate]`，挨个 outcome 按类别查表、套到该 outcome 自带的组；真源描述图生成实例 | 实体（配置态）：边表 | [已定方向]；异构边表见 §6 |
| `NodeId` | 非泛型 | 节点（equipment area）标识，RouteFactory 只引用不实例化 | 值对象 | [提案] |
| `Visit<Item, O>` | 泛型，参数 Item+O | 走过的一站：到过哪、当时交回哪一串 outcome；history 的元素 | 值对象 | [提案] |
| `Decision<Item, O>` | 泛型，参数 Item+O | 下一跳的五种可能（见下）；工厂返回一串，每个 outcome 一个 | sealed 值对象族 | [已定方向]；形状 [提案] |
| `Stay` | 泛型（Decision 子类，Item+O） | 监控正常原地等下一条 feedback，不派新节点 | — | [提案] |
| `MoveTo(next, group, batching)` | 泛型（Decision 子类，Item+O） | 整组去下一站：去哪 + 怎么成批 | — | [提案] |
| `Split(branches)` | 泛型（Decision 子类，Item+O） | 分组分叉：成功/失败/不确定各去各的，货的划分、总量守恒 | — | [提案] |
| `Fork(branches)` | 泛型（Decision 子类，Item+O） | 并行分叉：同一组货复制去两条支路（通知支路是副作用，不消耗货） | — | [提案]；通知语义 [已定]，见 §3.3 |
| `Exit(outcome)` | 泛型（Decision 子类，Item+O） | 退出本层，带本层 Outcome 交回上一层当其输入 | — | [已定] |
| `RouteError`（`NoEdge` / `ConservationBroken` / `TypeMismatch`） | 非泛型 | 无边 fail-closed 不许猜；分叉后 item 总数对不上；错类型货进节点（探针 `ROUTE_TYPE_MISMATCH`） | 值对象 | [提案]；TypeMismatch 探针实测 |
| `ErasedNode` | 非泛型（擦除边界，内部持有类型化节点） | 异构蓝图的唯一擦除点：入口 ClassTag 逐件校验，错类型 fail-closed 带码，不抛 ClassCastException | 边界适配：擦除收敛一处，节点内部不擦除 | [探针实测]；采用与否待 Barry 裁（§5） |

| 类 | 泛型与类型参数 | 一句话职责 | 独占状态 / 挣位置的理由 | 档 |
|---|---|---|---|---|
| `Feedback` | 非泛型（抽象类型，各节点自有形态） | area 交回的原始事实/监控数据，只到 classifier 层为止，量太大不进调度层 | 抽象类型：业务各节点自有形态 | [已定] |
| `Outcome<Item>` | 泛型，参数 Item | 一个 outcome = 一类结果（category，查边表的键）+ 它那组货（group）[已定] | 值对象：分类结果与组同生，不另存名单 | [已定] |
| `Classifier<Feedback, Item, O <: Outcome[Item]>` | 泛型，参数 Feedback+Item+O | `classify(feedback, group): List[O]`，事实→解释，交回一串 outcome、每个自带组；每节点类型可不同、不降格 | SPI：分类规则归业务，接口归 library | [已定] |

物料调度经设备调度完成、路线可能给一组指令 [RT-13 已定]；outcome 兼容性归业务（protobuf 声明字段）[RT-12 已定]。

链条 [已定]：EquipmentArea/EquipmentDelegate 交回 feedback → `Classifier.classify` → 一串 outcome 进 RouteContext → `RouteFactory.next(context)` 挨个按类别查边表 → 一串 Decision。

业务扩展（各节点 Feedback/Outcome/Classifier 与边表实例）：

| 类 | 泛型与类型参数 | 一句话职责 | 实现/实例化哪个扩展点 | 档 |
|---|---|---|---|---|
| `PrebatchFeedback` / `PrebatchOutcome` | 非泛型 | 路线入口 prebatch 节点的原始事实与分类结果：ready（占用全局 quota 成功）/ rejected（失败整批停）各带组 | `Feedback` / `Outcome[SalaryItem]` 业务形态 | [已定，2026-12-20 23:04] |
| `PrebatchClassifier` | 非泛型（Classifier 具体化） | PrebatchFeedback → ready/rejected outcome 一串 | 实现 `Classifier[PrebatchFeedback, SalaryItem, PrebatchOutcome]` | [已定] |
| `TransferFeedback` | 非泛型 | 提交转账的原始事实：逐 item 成功/失败/不确定明细 | `Feedback` 的业务形态（只到 classifier） | [已定示例] |
| `TransferOutcome` | 非泛型（Outcome[SalaryItem] 具体化） | 一串 outcome 的元素类型：TransferSucceeded/TransferFailed/TransferUncertain 各带自己的组 | `Outcome[SalaryItem]`（一串进 RouteContext） | [已定示例] |
| `TransferClassifier` | 非泛型（Classifier 具体化） | TransferFeedback → 成功/失败/不确定三个 outcome（空组不交） | 实现 `Classifier[TransferFeedback, SalaryItem, TransferOutcome]` | [已定示例] |
| `ReconfirmClassifier` | 非泛型（Classifier 具体化） | 查证反馈 → 成功/失败 outcome 一串 | 实现 `Classifier[ReconfirmFeedback, SalaryItem, ReconfirmOutcome]` | [提案示例] |
| `PurchaseFeedback` / `PurchaseOutcome` | 非泛型 | 申购申请的原始事实与分类结果（受理/驳回/不确定，各带组） | `Feedback` / `Outcome[Item]` 业务形态 | [已定示例] |
| `PurchaseClassifier` | 非泛型（Classifier 具体化） | PurchaseFeedback → PurchaseOutcome 一串 | 实现 `Classifier[PurchaseFeedback, Item, PurchaseOutcome]` | [已定示例] |

| 类 | 泛型与类型参数 | 一句话职责 | 实现/实例化哪个扩展点 | 档 |
|---|---|---|---|---|
| `SalaryRouteFactory`（在 `Business.scala`） | 非泛型（异构边表实例，业务示例） | 静态异构边表：prebatch ready→transfer、rejected→Exit；transfer success→Fork（P2P 通知 + Collect 成批申购）、failed→Exit、uncertain→verify；verify success→Collect 申购、failed→Exit；p2p-notify sent→Exit | 业务边表实例（真源描述图生成）；异构擦除收敛 ErasedNode/ErasedRouteFactory 一处 | [已定流转]；异构边表形状未决（§6） |

### Concern → Class 对照

| Concern | 落地 class | 职责落点 |
|---|---|---|
| 下一跳决策 | `RouteFactory<Item, O>.next(context)` | 编排唯一主人，挨个 outcome 按类别答下一跳 |
| 决策依据三件 | `RouteContext<Item, O>`（current/history/outcomes 一串） | 跟着货走，货在各 outcome 的 group 里 |
| 事实→解释 | `Feedback`、`Classifier<Feedback, Item, O>`、`Outcome<Item>`、业务 Classifier 实现 | 原始数据只到 classifier；交回一串 outcome |
| 分叉形态 | `Decision` 五子类：Stay/MoveTo/Split/Fork/Exit | Split 划分守恒，Fork 复制不消耗货 |
| 静态/动态路线 | `StaticRouteFactory`、`SalaryRouteFactory` 异构边表实例（Business.scala，含 prebatch/verify/notify 边） | 银行静态表；fab 动态实现未决 |
| 异构类型安全 | `ErasedNode`、`RouteError.TypeMismatch` | 擦除一处，入口校验 fail-closed |
| 无边 fail-closed | `RouteError.NoEdge` | 不许默认路线 |

---

## 模块三：设备区管理

### Concerns 清单

1. 区是什么：equipment + 缓冲排队容量，队列/队列大小/并行度/批大小归谁。
2. 容量怎么管：多 Scheduler 抢同一区，先到先得、圈存锁定超时、双维（条数+字节）界。
3. 货经谁的手进区：per-client 代理会话的创建/销毁/旧 ref 作废，拒收可见不静默丢。
4. 真干活的 equipment 接口：track-in 校验准入、run、track-out 记录，入站出站一等操作可审计。
5. 区内拆合批：拆/合独立能力、合批策略下发、拆合记录血缘。
6. 设备状态感知：equipment 上报状态/可用容量，area 据此派工与背压。
7. 货过 actor/序列化边界：envelope + codec 注册表，成对缺一启动红。
8. EA-10 [已定]：合批合回原身份——子组带母批标识，合批恢复原批号；不同母批不能混；血缘可追溯（见 SplitMergeRecord）。
9. EA-12 [已定]：EquipmentArea 与 EquipmentDelegate 分开（生命周期不同：区跨工单持久，delegate 是 per-client 瞬时会话）。
10. EA-13 [提案]：Admission 最小集（只带准入必需，如 recipeVersion），细节待裁。
11. EA-14 [提案]：queueSize 走配置，不动态伸缩。
12. EA-15 [提案]：Capacity 是值对象+约束，不是实体。
13. EA-16 [已定]：每请求带超时；设备失联标不确定、走查证，不当失败直接终结。

### 类清单（library + salary saving 业务扩展）

| 类 | 泛型与类型参数 | 一句话职责 | 独占状态 / 挣位置的理由 | 档 |
|---|---|---|---|---|
| `EquipmentArea`（原 ExternalArea） | 非泛型 | 设备区 = 一片地方 + 里面所有设备 + 缓冲排队容量：区里含多种设备（如机械臂/蚀刻机/天车），Area 管这一片地方和里面全部设备，每次让谁干活就把数据交给它；自带队列与队列大小（queueSize 配置 [提案 EA-14]），可发起拆批/合批；货进它的队列、由它派给区内 equipment | 实体：独占容量占用、在途、排队、设备状态；跨工单持久存在 | [已定改名] |
| `Equipment` | 泛型，参数 Item+Feedback+Admission | 真干活的单元（真设备/外部系统）：track-in 校验准入、run 干活、track-out 记录交回。签名见下 | SPI：接口归 library、实现归业务；干活状态在它自己身上（设备状态由 area 汇总感知） | [已定形状]；签名探针实测 |
| `EquipmentManager` | 非泛型 | 某 area 的容量管家：client 注册、容量 quota 圈存/锁定/释放、空闲回调补给；控制面串行账本、事件溯源 | 实体：容量账本（Σlocked+ΣinFlight ≤ capacity 双维）；一个区一个 manager | [现状 PR #7 未合并] |
| `EquipmentDelegate` | 非泛型 | manager 分容量 quota 时现创建的代理：client 直发真工作给它，它把货入 area 队列、回递 feedback；用完/过期销毁、旧 ref 作废 | 实体（瞬时）：per-client 租约会话状态；一个 delegate 对应一个 equipment | [现状 PR #7] |
| `Reservation` | 非泛型 | 一次容量圈存：容量 quota 条数/字节、lockDeadline、状态 | 实体：租约 | [现状 PR #7] |
| `ClientSession` | 非泛型 | client = Scheduler会话身份；一个 Scheduler 对每个区的 manager 各一份 session（一对多）；feeder 不是 client | 实体：totalWork/remainingWork | [现状 PR #7]；一对多 [已定] |
| `Capacity` | 非泛型 | area 容量界：maxItems/maxBytes/parallelism/batchSize（条数与字节双界，哪个先到顶按哪个） | 值对象+约束，不是实体（不独占状态） | [提案 EA-15] |
| `Quota` | 非泛型 | 容量协议的条数/字节额度（设备区容量，非业务金融额度） | 值对象 | [现状] |

Equipment 签名 [已定形状，探针实测可工作]：

```scala
trait Equipment[Item, Feedback, Admission] {
  // 入站 track-in：一等操作，可审计事件，校验能拒绝，拒绝是值
  def trackIn(group: ItemGroup[Item]): Future[Either[TrackInRejection, Admission]]
  // 真正运行：干活，feedback 可多次上报（监控型），返回值是最终 Feedback
  def run(group: ItemGroup[Item], report: Feedback => Future[Unit]): Future[Feedback]
  // 出站 track-out：记录结果，交回反馈
  def trackOut(group: ItemGroup[Item], feedback: Feedback): Future[Either[TrackOutRejection, Unit]]
}
```

- `Admission` 留类型占位、可带 recipeVersion（探针 `TransferAdmission(recipe-v3)` 实测）；最小集为 [提案 EA-13]，细节待裁（§5）。
- 入站/出站本身是可审计事件（进加工历史），不是悄悄执行的回调；钩子只做这台设备自己的准备/收尾，不得在里面做编排（下一站归 RouteFactory）。
- area 与 equipment 的协议三件：① area 派一批货（dispatch，按 area 的 batchSize/parallelism）→ equipment trackIn；② equipment run 回 feedback（可多次）+ 完成结果 → trackOut 交回 area，再经 delegate 回 Scheduler、经 classifier 分类；③ equipment 上报自身状态/可用容量，area 据此派工与队列背压。③每请求带超时，设备失联标不确定、走查证 [EA-16 已定]；上报频率形状未决。feedback 一个协议多次 report、交 classifier 决定 [RT-14 已定]。

| 类 | 泛型与类型参数 | 一句话职责 | 独占状态 / 挣位置的理由 | 档 |
|---|---|---|---|---|
| `WorkItemEnvelope` | 非泛型 | 业务 item 的编码信封：id/sequence/compatibilityKey/typeId/schemaVersion/payload/byteCount | 值对象：delegate 只见 envelope | [已定] |
| `WorkItemCodec<T>` | 泛型，参数 T（业务类型） | 业务类型 T 与 envelope 互编，codec 与 Akka serializer 成对缺一启动红；注册表解码靠 typeId 查表，错型 fail-closed | SPI：业务实现 | [已定]；探针往返实测 |

业务扩展（各区 Equipment 实现与 codec）：

| 类 | 泛型与类型参数 | 一句话职责 | 实现/实例化哪个扩展点 | 档 |
|---|---|---|---|---|
| `PrebatchAdmission` | 非泛型 | prebatch 准入凭证，带 recipeVersion（`prebatch-v1`） | `Equipment` 的 Admission 占位实例 | [已定示例] |
| `PrebatchEquipment` | 非泛型（Equipment[SalaryItem, PrebatchFeedback, PrebatchAdmission] 具体化） | 路线入口正式节点：业务在此只做一件事——`run` 里占用全局 quota（总额度预留，写 QuotaLedger），其余无关；trackIn 验非空、trackOut 记录 | 实现 `Equipment[SalaryItem, PrebatchFeedback, PrebatchAdmission]` | [已定，2026-12-20 23:04] |
| `TransferAdmission` | 非泛型 | 转账准入凭证，带 recipeVersion（文件协议版本） | `Equipment` 的 Admission 占位实例 | [探针实测]；最小集 [提案 EA-13] |
| `TransferEquipment` | 非泛型（Equipment[SalaryItem, TransferFeedback, TransferAdmission] 具体化） | 提交转账申请：trackIn 验金额>0 等、run 生成 SFTP 文件上传拉回确认、trackOut 记录 | 实现 `Equipment[SalaryItem, TransferFeedback, TransferAdmission]` | [已定示例] |
| `ReconfirmEquipment` | 非泛型（Equipment 具体化） | 查证区：对不确定项查证充值结果，归成功/失败 | 实现 `Equipment[SalaryItem, ReconfirmFeedback, _]` | [已定示例] |
| `P2pNotifyEquipment` | 非泛型（Equipment 具体化） | P2P 通知（Fork 副作用支路）：只需通知、失败独立重试、超限转人工，不阻塞主支路 | 实现 `Equipment[SalaryItem, NotifyFeedback, _]` | [已定语义] |
| `PurchaseEquipment` | 非泛型（Equipment 具体化） | 发起申购申请：文件协议与充值同构、错误码不同 | 实现 `Equipment[SalaryItem, PurchaseFeedback, _]` | [已定示例] |

| 类 | 泛型与类型参数 | 一句话职责 | 实现/实例化哪个扩展点 | 档 |
|---|---|---|---|---|
| `SalaryItemCodec` | 非泛型（WorkItemCodec[SalaryItem] 具体化） | SalaryItem ↔ WorkItemEnvelope（typeId=`salary-item`），与 Akka serializer 成对注册 | 实现 `WorkItemCodec<SalaryItem>` | [已定]；探针往返实测 |

### Concern → Class 对照

| Concern | 落地 class | 职责落点 |
|---|---|---|
| 区的容量与队列 | `EquipmentArea`、`Capacity`、`DeviceBuffer` | area 独占容量占用/在途/排队/设备状态 |
| 容量账与圈存 | `EquipmentManager`、`Reservation`、`ClientSession`、`Quota` | 一区一 manager，Σlocked+ΣinFlight ≤ capacity |
| 货进门代理 | `EquipmentDelegate` | per-client 会话，现创建/销毁，一个 delegate 一个 equipment |
| 干活接口 | `Equipment<Item, Feedback, Admission>`、业务 Equipment 实现 | trackIn Either 拒绝/准入，run 多次 report，trackOut 记录 |
| 区内拆合 | `EquipmentArea.initiateSplit/initiateMerge`、`MergePolicy`、`SplitMergeRecord` | 拆合独立，分别记账 |
| 状态感知 | `Equipment.reportState`（形状未决） | area 汇总设备状态决定派工 |
| 序列化边界 | `WorkItemEnvelope`、`WorkItemCodec<T>`、`SalaryItemCodec` | delegate 只见 envelope，codec 查表找回类型 |

---

## 模块四：调度执行

### Concerns 清单

1. 何时派 vs 去哪：调度只管时机与卡点，编排归工艺路线管理（模块二）。
2. 跨 lot 成批：成功组太小要攒批，立即发 vs 等窗口凑够/超时走。
3. 货卡在哪一锅：未派发数据在 Scheduler 内存 buffer，内存界可算。
4. 两级拆合：一级 Scheduler 按路线/成批，二级设备区按空间/batch。
5. 通知支路独立性：Fork 通知失败重试不阻塞主支路，超限转人工。
6. 结果回递时序：feedback 先到 Scheduler、Ack 后才补给，防未收到先被喂新货。
7. SC-08 [已定]：RegroupBuffer 事件溯源；内存界可算，超界走背压拒收（带码、可见），不静默丢、不无界涨。
8. SC-10 [已定，排后]：message transport 落地排后，先留槽位不先做。
9. SC-11 [已定，排后]：embedding contract 加槽位（宿主嵌入式引擎的 API/SPI/生命周期），落地排后。

### 类清单（library；业务侧无独立类，策略实例在边表/配置）

| 类 | 泛型与类型参数 | 一句话职责 | 独占状态 / 挣位置的理由 | 档 |
|---|---|---|---|---|
| `Scheduler<Biz, Spec, Item>`（原 Coordinator） | 泛型，参数 Biz+Spec+Item（work order 范围实体） | 真干活的执行器，**work order 范围一个**、事件溯源实体，创建与派发行为的主人：`run`（count→建子 lot→建 ProcessBatchPolicy→调 feeder `supply`→WO-11 对账→建 ProcessBatch→派发入口节点 prebatch→outcome→路线→执行决定→`afterFinish` 收尾）、`createLots`（命名经 LotNamingPolicy）、`createProcessBatch`、`dispatch`（申请容量→递货 delegate→区递进 equipment→trackIn/run/trackOut→classifier 一串 outcome）、`executeDecisions`（MoveTo/Fork/Split/Exit/Stay 落地）；对每个区的 manager 各注册一个 client session（一对多），跨区 session 账本在它手里。业务只提供策略/接口，Main 只剩组装+trigger+探针 | 实体（事件溯源）：独占货卡在哪、regroup buffer、窗口计时、跨区 session 账本。编排（去哪）不归它，归 RouteFactory；它负责把货真塞进下一跳设备区 | [已定改名] |
| `EngineAssembly` | 非泛型（library 形状） | 装配结果：节点注册表 + 各区 EquipmentManager + codec 注册表；业务在组装处（`EngineAssembly.build（业务 Assembly 只声明）`）把扩展实现注册进来，之后创建/派发全在 library | 值对象（装配态）：registry/managers/codecs | [已定，2026-12-20 23:04] |
| `BatchingPolicy`（`Immediate` / `Collect(size, window)`） | 非泛型 | 重分组/成批策略：立即发，或等窗口凑够发一波、超时自己走 | 值对象；与现状 `BatchPolicy.CountOrWait` 同概念 | [已定形态]；类型 [提案] |
| `RegroupBuffer` | 非泛型（pending 分组为 ItemGroup） | Scheduler 侧缓冲区（跨 lot 汇合处）：未派发数据在此等（金融虚拟无空间，只是内存问题）；事件溯源，内存界可算、超界背压拒收带码 [SC-08 已定] | 实体（事件溯源）：pending 分组 + 窗口 deadline；形状细节未决 | [已定归属]；SC-08 [已定] |
| `DeviceBuffer` | 非泛型 | 设备区物理缓存：真实存在则大小固定、占物理空间，满了天车卸不下货 | 实体：炉外排队分组 + 容量槽位 | [已定] |
| `MergePolicy`（`WaitAll` / `PassThrough`） | 非泛型 | 合批策略下发给 EquipmentArea 执行：等齐合完一起走，或出来一个走一个不合；与 BatchingPolicy 不统一 [RT-15 已定] | 值对象 | [已定形态]；RT-15 [已定]；类型 [提案] |
| `SplitMergeRecord` | 非泛型 | 进出设备拆批/合批的记录与血缘，split/merge 分别记不捆绑；**合批合回原身份** [EA-10 已定]：子组带母批标识，合批恢复原批号，不同母批不能混，血缘可追溯 | 实体：parent/child 批血缘+母批标识；归 Saga 那一块，形状未决 | [已定需要]；EA-10 [已定] |

成批场景（业务示例）：三 lot 成功率各约三分之一，成功组直递下一环节批太小；Immediate 立即发，Collect 等窗口（如两分钟）凑够发一波、超时自己走。两级拆合 [方向已定]：一级 Scheduler 侧按路线/成批拆合，二级设备区侧按空间/设备 batch 再拆；物理缓存时派发批可放大两三倍再拆；有需要再合、没需要继续流转。拆与合是两个独立能力：可只拆不合，或拆后做完再合。

### Concern → Class 对照

| Concern | 落地 class | 职责落点 |
|---|---|---|
| 何时派/卡点账 + 创建行为 | `Scheduler<Biz, Spec, Item>`（work order 范围）、`EngineAssembly` | 独占货卡在哪/buffer/窗口计时；创建 Lot/ProcessBatch/policy、supply 调用、派发全在它手里；对每区 manager 各一 session |
| 成批策略 | `BatchingPolicy`（Immediate/Collect）、`MoveTo.batching` | 边上声明，Scheduler 执行 |
| 跨 lot 攒批 | `RegroupBuffer` | pending 分组 + 窗口 deadline |
| 两级拆合记账 | `SplitMergeRecord`（一级 Scheduler、二级 area） | split/merge 分别记，归 Saga 形状未决 |
| 通知独立重试 | `Fork` 支路语义 + `P2pNotifyEquipment`（模块三） | 重试上限配置，超限转人工 |
| 回递时序 | `EquipmentDelegate` feedback/Ack/Completed（模块三） | Scheduler Ack 后 manager 才发下一份 |

---

## 跨模块关系

只讲模块间边、接口与数据流，模块内部细节见各模块节。配套图：类图文件最后一张跨模块关系图。

| 从 → 到 | 接口 / 数据流 | 说明 |
|---|---|---|
| 工单管理 → 调度执行 | Scheduler `run` 内创建子 Lot/ProcessBatch 并调 supply 取 ItemGroup（规格/切分/命名策略由业务提供） | 创建行为归 library Scheduler，策略归业务；时机归调度 |
| 工单管理 → 设备区管理 | Scheduler 调 FeederRepository supply 产出 ItemGroup，派发入口节点 prebatch、经 delegate 入区队列 | feeder 被动，Scheduler 拉取 |
| 工艺路线管理 → 调度执行 | `RouteFactory.next(context): Decision` | 路线答去哪，调度定何时派 |
| 调度执行 → 设备区管理 | Scheduler 以 client 注册 EquipmentManager（每区一 session），submitTasks 经 delegate | 容量圈存与背压在设备区管理 |
| 设备区管理 → 工艺路线管理 | Feedback → Classifier → Outcome 写进 RouteContext | 原始事实只到 classifier，分类结果进编排 |
| 调度执行 → 工艺路线管理 | 每组货带 RouteContext 问下一跳，Decision 回调度执行 | context 跟着货走，不在 Scheduler 手里 |
| 工单管理 ↔ 业务总量管理 | prebatch 正式节点（PrebatchEquipment 只占用全局 quota）+ WorkOrderHooks/LotHooks `afterFinish` 回调（示例 SalaryWorkOrderHooks，无 ledger） | 成批事项走正式节点、非成批事项走 afterFinish；业务额度全在业务侧 |
| 设备区管理 ↔ 调度执行 | feedback 先给 Scheduler、Ack 后 manager 补给 | 回递时序防未收到先喂新货 |

模块依赖方向：调度执行依赖工艺路线（问下一跳）与设备区（派货）；工艺路线不依赖调度/设备区实现，只引用 NodeId；设备区不依赖路线；工单管理被调度消费、不反向依赖。业务扩展依赖 library 四模块的 SPI，library 不依赖业务。

---

业务侧扩展点全清单（对照 library SPI）：Biz 实例化、Item 形态、DataSpec、LotPartitionPolicy、LotNamingPolicy（SalaryLotNaming）、FeederRepository、每节点 Equipment + Feedback/Outcome + Classifier（含入口 prebatch 节点，只占用全局 quota）、StaticRouteFactory 异构边表（SalaryRouteFactory，Business.scala）、Hooks（afterFinish only）、WorkItemCodec。创建/供给调用/派发不在业务侧，全在 Scheduler。没有遗漏的 library 扩展点未被示例覆盖；反过来业务类没有一个需要 library 知道它的名字。

---

## 3. 关系主线

### 3.1 货怎么流

1. Scheduler `run` 先调 FeederRepository `count` 定 totalWork，按业务 LotPartitionPolicy 切分、经 LotNamingPolicy 命名自然创建子 Lot（children），建 ProcessBatchPolicy 后调 `supply` 取数、创建 ProcessBatch（lotId+序号），执行时再拆 EquipmentAreaBatch。业务只提供规格/feeder/切分/命名策略，创建行为不外泄。
2. 一组货带着 RouteContext 走：到一个节点（EquipmentArea）执行，equipment trackIn→run→trackOut 交回 Feedback，Classifier 分类成一串 outcome 写进 RouteContext（每个 outcome 自带组，group 本身不装 outcome），RouteFactory 挨个按类别查边表回答一串 Decision。
3. Scheduler（work order 范围一个、事件溯源实体）是真干活的执行器，执行链：派发入口节点 prebatch（业务只占用全局 quota，ready→transfer、rejected→Exit）→收 outcome→问 RouteFactory 拿下一跳（一串 Decision）→向目标区 EquipmentManager 申请容量→递货给 EquipmentDelegate→设备区递进 Equipment→trackIn/run/trackOut/feedback 回来→下一跳循环到终态→`afterFinish` 收尾。派发细节：MoveTo 按 BatchingPolicy 进 RegroupBuffer 跨 lot 攒批/立即发；Split 分组各去各的；Fork 同组复制并行；Stay 原地等 feedback；Exit 带 outcome 交回上一层。
4. 派发经容量协议进 area（§3.2），area 内可再拆批（二级拆），出来按 MergePolicy 合或不合；拆/合分别记 SplitMergeRecord，合批只合并投递、按 originLotId 可拆回各 lot 记账。

### 3.2 容量怎么管：EquipmentArea / EquipmentManager / EquipmentDelegate / Equipment 一条线

谁管容量、谁是代理、货经谁的手：

1. **EquipmentArea 是「地方」**：equipment + 缓冲排队容量；队列、队列大小、batchSize、parallelism、设备状态都在它身上，跨工单持久存在。货最终进它的队列、由它派给 equipment。
2. **EquipmentManager 是这个地方的容量管家**：一个区一个 manager，管该区容量账。Scheduler（work order 范围）对每个区的 manager 各注册一个 client session（一对多），`registerClient(totalWork)` 后 manager 圈存容量 quota（条数+字节双维，Σlocked+ΣinFlight ≤ capacity），回复带首份圈存与 delegate 的 actorRef；无容量时容量 quota=0，等 SupplyRequest 回调补给。多个 Scheduler 可注册到同一 manager 先到先得。
3. **EquipmentDelegate 是 per-client 的代理会话**：manager 分容量 quota 时现创建、用完/过期销毁、旧 ref 作废不复用；一个 delegate 对应一个 equipment。Scheduler 把货直发 delegate（只见 WorkItemEnvelope），delegate 验 chunk ≤ 容量 quota 后把货入 EquipmentArea 队列；队列满走背压/拒收带码（容量 quota 不该超过队列剩余空间），不静默丢。
4. **Equipment 真干活**：area dispatch 派批 → trackIn 校验准入（拒绝是值、货进不去）→ run 干活（feedback 可多次上报）→ trackOut 记录交回。入站/出站是可审计事件，进加工历史。
5. **结果回递走 delegate**：feedback 先给 Scheduler，Scheduler 回 FeedbackAck，delegate 收到回执后才发 EquipmentDelegateCompleted 给 manager，manager 才发下一份 SupplyRequest——防Scheduler未收到结果先被补给。feedback 一个协议多次 report、交 classifier 决定何时产出 outcome [RT-14 已定]（金融可只报一次，fab 监控多次，同一协议）。
6. 账目对账：offered = accepted + rejected；崩溃恢复时旧 delegate ref 作废重绑、在途占用保留至Scheduler reconcileCompleted 对账 [现状 PR #7]。

### 3.3 编排谁做 + 具体流转（提交转账三分）[已定]

- 编排（去哪）只归 RouteFactory；Scheduler 只管何时派、货卡在哪；area 只管干活与本地拆合。规划是逻辑编排层面的事，不进 area。
- 业务示例：提交转账申请是一个 EquipmentArea（TransferEquipment），交回成功/失败/不确定三个 outcome，出口即分组：不确定组 → 查证区（ReconfirmEquipment，单独的区）；成功组、失败组各走各的。
- 成功并行 Fork 两叉：一叉 P2pNotifyEquipment 通知成功，一叉回 Scheduler 按成批策略（Collect 凑申购批）流向 PurchaseEquipment。通知支路只需通知、失败重试、不阻塞主支路，申购不等待通知回执；重试上限可设计（配置），超限转人工处理、人工可再触发重试；上限数值与退避形状未定。
- 业务示例续：入口 prebatch 先占用全局 quota（ready 才进 transfer，rejected 整批 Exit）；失败组 Exit，额度释放是业务侧事项（不进 Monarch 核心、不挂 beforeStart hook）；不确定去查证区，查证归成功后同样 Collect 进申购。

---

## 4. 已删除 / 已改名及理由

| 项 | 理由 | 档 |
|---|---|---|
| `ExternalArea` → `EquipmentArea` | external 是视角词，equipment area 是它本身：equipment + 缓冲排队容量 | [已定改名] |
| `PhysicalBatch` → `EquipmentAreaBatch` | 按设备区容量（含缓冲）切的批，不是抽象「物理」 | [已定改名] |
| `LogicalBatch` → `ProcessBatch` | physical 改名后 logical 失去对仗；流程层批 vs 设备区批，一层管身份一层管容量 | [已定改名] |
| `CompositeArea`（删除） | 规划是逻辑编排层面的事，area 不需要有这种东西；且无独占状态。Barry 最终拍板去掉 | [已定删除] |
| `Disposition` 枚举（删除） | 写死三分类站不住；disposition 只是上一层眼里的 outcome。Exit 带本层 Outcome | [已定删除] |
| `Area` 接口（删除） | 只剩一个实现，不再挣位置；节点契约由 NodeId + RouteFactory 承担 | [提案删除] |
| `RouteBlueprint`/`Cursor`/`StaticBlueprint`（改名） | Barry 收正为 RouteFactory/RouteContext/StaticRouteFactory，不并存 | [已定改名] |
| `Coordinator` → `Scheduler` | 它是真干活的执行器：收到 outcome 后把货塞进下一跳设备区，不只是协调 | [已定改名] |
| Scheduler 的 `totalQuotaReservation`（删除） | 业务总量管理不进核心（prebatch 正式节点占用全局 quota） | [已定删除] |
| Hooks 的 beforeStart/beforeWorkOrder/beforeLot（删除） | 成批处理货、结果影响路线的事项是正式节点（prebatch），不是 hook；hook 只剩 `afterFinish` [Barry 2026-12-20 23:04] | [已定删除] |
| `SalaryQuotaHooks`（拆分改名） | 锁额度移入 `PrebatchEquipment.run`；hook 实现改名 `SalaryWorkOrderHooks` 且无 ledger、只剩 afterFinish | [已定] |
| `Assembly` 形状 → `EngineAssembly` | 装配结果是 library 形状（registry/managers/codecs）；`EngineAssembly.build（业务 Assembly 只声明）` 只在组装处注册业务扩展，Main 只剩组装+trigger+探针 | [已定] |
| WorkOrder 的 tenantId 必需契约（删除） | Monarch 不关心 tenant | [已定删除] |

---

## 5. 未决清单（待 Barry 裁，不替他拍）

已裁移出：WO-11/12/13、RT-12~16、EA-10/12/16、SC-08（[已定]，见各模块 Concerns）；SC-10 message transport、SC-11 embedding contract 槽位已定排后，不在此列。EA-13 Admission 最小集、EA-14 queueSize 配置、EA-15 Capacity 值对象+约束为 [提案]，细节仍待裁（见下 3/9/14）。

1. **异构边表**（探针）：Any 一张表 + 入口校验 vs 按节点分片类型化（擦除点不变，边表内部保类型，组装更繁）。
2. **RouteContext history**（探针）：只审计不回读（RouteFactory 只看本次 outcome+货+历史节点序列）vs envelope 编码回读。风险：异构 outcome 存 `List[Visit[_]]`，新增 outcome 类型旧代码静默落 unknown、编译器不报错——三处边界里最阴的一处。
3. **Admission 最小集细节** [提案 EA-13]：占位已留、带 recipeVersion 实测可工作；fab track-in 绑定 recipe，银行可能不需要，最终带什么待裁。
4. **DataSpec/Feeder 全程再探**：探针只探签名形状，supply 全程与规格校验未探。
5. **Buffer 形状细节**：RegroupBuffer 事件溯源+内存界背压拒收已定 [SC-08]；独立实体与否、窗口计时恢复形状未决。
6. **两级拆接口**：一级（Scheduler 路线/成批）与二级（设备区空间/batch）接口边界与策略归属。
7. **拆合批记录归 Saga 的形状**：合回原身份已定 [EA-10]；与既有 Saga 严格/非严格两套如何对接未决。
8. **泛化是否成立**：当前形状能否同时覆盖金融虚拟与 fab 物理空间，Barry 未下结论。
9. **queueSize 配置细节** [提案 EA-14]；拆合触发条件；何时合决策归属。
10. **等齐合批部分失败处置**（Merge/Batching 不统一已定 [RT-15]）。
11. **通知重试数值/退避**（不阻塞、超限转人工已定）。
12. **Equipment 状态上报形状**：reportState 频率（每请求超时、失联标不确定走查证已定 [EA-16]）。
13. 承接旧未决：规格类型形状、RouteFactory 动态形态（fab 动态图）、afterFinish hook 签名与失败语义、WorkOrder 参数个数、Capacity 值对象+约束细节 [提案 EA-15]、Lot/ProcessBatch 身份读法、BatchingPolicy 维度（按字节/兼容键分组）。

---

## 6. 泛型探针结论（真编译真跑，证据在探针报告）

**能工作，但擦除躲不掉，只能收敛。** 单节点、单 Item/Outcome 路线全程类型化；异构蓝图静态类型装不下，擦除必然发生，探针证明可收敛到蓝图边上一处（`ErasedNode` 入口 ClassTag 逐件校验，错类型 `Left(ROUTE_TYPE_MISMATCH)` fail-closed，不抛 ClassCastException；全探针业务 cast 只有这一处 + codec 一处，节点内部不擦除）。

- 能工作：`WorkOrder[SalaryPlan]`、`ItemGroup[Item]`（只装 item）、`Equipment[Item, Feedback, Admission]`（trackIn Either、run 多次 report+最终 Feedback、trackOut）、`Classifier[Feedback, Item, O]` 交回一串 outcome、`Decision` 的 Fork+Exit+MoveTo 一串、`StaticRouteFactory` 按类别查不到边 `Left(ROUTE_NO_EDGE)`（类型提案真编译真跑复验）。
- 要擦除：异构边表 outcome 只能 `Any`（负例：两节点硬塞类型化 Map 编译器直接拒，type mismatch 原文在报告）；codec 注册表解码靠 typeId 查表+cast，错型 fail-closed。
- 部分擦除：`RouteContext.history` 只能 `List[Visit[_]]`，pattern match 回读，新增 outcome 静默 unknown（见 §5.2）。
- 未探缺口：真 Akka serializer 与 codec 成对缺一启动红、schemaVersion 演进、feeder 真分页。
- 类型提案真跑复验（2026-12-20 23:04 修正后）：21 PASS、TRACE 17 行（`lot=wo-2026-12-21-lot-0` → prebatch ready → transfer 三分 → Fork 通知/攒批申购、Exit failed、verify 成功攒批申购），scalac/run exit=0，证据原文在类型提案附录。

---

## 现状对照 [现状]

- monarch-core 0.3.0：纯 stage 队列引擎，无 job/batch/area/equipment/workOrder；Stage/State 是宿主不透明类型。
- monarch-persistence 0.3.1：area 是 BatchDefinition 里的静态定义、非独立实体；`BatchPolicy.CountOrWait` 已有（与 BatchingPolicy 同概念）；无 parent/subflow/workOrder/equipment。
- equipment 容量协议（EquipmentManager/Delegate/Reservation/ClientSession）在 PR #7 已实现未合并（堆叠 PR #3 容量配置化，均待 Barry 拍合并）。
- 本清单与 v6 图是目标形，不是现有代码类图。
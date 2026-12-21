package monarch.library

import scala.concurrent.{ExecutionContext, Future}
import scala.reflect.ClassTag

// =====================================================================
// Monarch library 扩展点（类型设计提案，2026-12-20）
// 命名以 Barry 2026-12-20 21:31-21:45 定案为准：
//   EquipmentArea / EquipmentAreaBatch / ProcessBatch
// 实体判据：新概念先问独占什么状态，答不上不进类图。
// 本文件只定签名与最小骨架，不做完整实现；签名真编译、拼装真跑见 Main.scala。
// 改名 [Barry 本轮裁决]：Coordinator 改名 Scheduler——它做的是调度执行（收 outcome、
// 问 RouteFactory 下一跳、申请容量、递货 delegate、收 feedback 再下一跳），不是泛泛协调。
// =====================================================================

// ---------- 一、工单管理：水平切分与供给 SPI（concerns WO-01..WO-09） ----------

/** 工单：带业务类型参数。Biz 只是配置，不承载结果；Monarch 不关心 tenant。 */
final case class WorkOrder[Biz](id: String, biz: Biz)

/** 取数规格：可重复执行、稳定拿同一批。抽象类型，只定约束，实现归使用方；
  * Monarch 不知道按时间还是按 ID 切。
  * WO-11 [已定]：规格幂等/可重复执行由业务负责；Monarch 负责发现 count 对不上、
  * 切片重漏并停下带码（见 SupplyCheck），不替业务保证规格本身。 */
trait DataSpec[Spec] { def spec: Spec }

/** 分 lot 策略：子集规则由客户定，抽象类型。 */
trait LotPartitionPolicy[Spec] {
  /** 给定总量与规格，算出每个 lot 的规格（可重复执行）。 */
  def partition(spec: Spec, totalWork: Long): List[Spec]
}

/** ProcessBatch 批大小（流程层，管身份）。 */
final case class ProcessBatchPolicy(size: Int)
/** EquipmentAreaBatch 批大小（设备区层，管容量；区带缓冲排队，派发批可大于机器批）。 */
final case class EquipmentAreaBatchPolicy(size: Int, parallelism: Int)

/** 供给 SPI：被动接口。引擎 kick off 后需要数据时来调，feeder 不是 client、不主动调 Scheduler。
  * count 供 WorkOrder 定 totalWork 再拆 lot；supply 供 Lot 取数。
  * WO-12 [已定]：feeder 查询不绑任务状态，走游标/条件+稳定排序取数（递交改状态已否）；
  * WO-13 [已定]：业务总量归业务算（经 hook 挂载），Scheduler 只管货卡在哪与派发。 */
trait FeederRepository[Spec, Item] {
  def count(spec: Spec): Future[Long]
  /** 三规格一起给：取数规格 + lot 分批规格 + process batch 规格，外加当前第几个 process batch。 */
  def supply(
      dataSpec: Spec,
      lotSpec: Spec,
      processBatchPolicy: ProcessBatchPolicy,
      processBatchIndex: Int): Future[List[Item]]
}

/** Lot 命名策略 [Barry 2026-12-20 23:04]：创建 lot 的行为在 library（Scheduler），
  * 命名规则是业务可覆盖的接口；默认 library 给 workOrderId+序号，业务组装时可换自己的。 */
trait LotNamingPolicy[Biz] {
  def lotId(order: WorkOrder[Biz], index: Int): String
}
object DefaultLotNaming {
  def apply[Biz](): LotNamingPolicy[Biz] = new LotNamingPolicy[Biz] {
    def lotId(order: WorkOrder[Biz], index: Int): String = s"${order.id}-lot-$index"
  }
}

/** 工单/lot 回调点 [Barry 2026-12-20 23:04 重新定形]：hook 只留非成批的业务事项回调
  * （如工单结束后的对账通知），Monarch 只保证回调时机。
  * prebatch（批前准备，如金融锁额度）不是 hook——它是路线图上的正式节点：
  * 一个 equipment area 的 equipment，trackIn/run/trackOut 与其他环节同形状，
  * 可审计、可超时（EA-16）、feedback 交 classifier 分类成 outcome 再走路线。
  * 边界判据：成批出现、要处理这批货、结果影响路线去向的，是正式环节；
  * 不处理货、不影响路线、只是通知业务的，才是 hook。签名/失败语义未决，提案形状。 */
trait WorkOrderHooks[Biz] {
  def afterFinish(order: WorkOrder[Biz]): Future[Unit]
}
trait LotHooks {
  def afterFinish(lotId: String): Future[Unit]
}

/** Lot：工单的一片，持可重复执行的数据规格。 */
final case class Lot[Spec](id: String, spec: Spec, itemCount: Long)

/** ProcessBatch：流程层的一批，身份贯穿流程不变，管身份。 */
final case class ProcessBatch[Item](id: String, lotId: String, index: Int, items: List[Item])

/** EquipmentAreaBatch：设备区层的一批，按区的容量（含缓冲排队）切，管容量。 */
final case class EquipmentAreaBatch[Item](id: String, areaId: String, items: List[Item])

/** ItemGroup 只装 item list，不装 outcome（outcome 属 RouteContext）。 */
final case class ItemGroup[Item](items: List[Item]) {
  def size: Int = items.size
}

// ---------- 二、工艺路线管理：RouteFactory + RouteContext（concerns RT-01..RT-10） ----------

final case class NodeId(value: String)

/** 一个 outcome = 一类结果 + 它那组货 [Barry 2026-12-20 21:59 定案]。
  * 成功组一个 outcome、失败组一个、30 个不确定一个；不是一个大 outcome 带三份名单。
  * category 是路线工厂查边表的键，group 是这一类结果的那组货。 */
trait Outcome[Item] {
  def category: String
  def group: ItemGroup[Item]
}

/** 走过的一站：到过哪、当时交回哪一串 outcome。 */
final case class Visit[Item, O](node: NodeId, outcomes: List[O])

/** RouteContext 三件 [已定]：当前这批货 / 加工历史 / 这一次工区反馈的分类结果。
  * 当前这批货就在 outcomes 各自的 group 里（每个 outcome 自带组，不另存一份货）；
  * 跟着货走，不在 Scheduler 手里；原始反馈不进来。
  * RT-12 [已定]：outcome 兼容性归业务——用 protobuf 声明字段、在协议里定义差异，
  * 读/处理时业务自理；library 不替业务做 outcome 版本兼容。
  * history 异构：每站 Outcome 类型不同，只能 List[Visit[_, _]]（风险见提案 §5）。 */
final case class RouteContext[Item, O](
    current: NodeId,
    history: List[Visit[_, _]],
    outcomes: List[O])

/** RT-15 [已定]：MergePolicy 与 BatchingPolicy 不统一——成批（攒）与合流（等齐）是两件事，各管各的。 */
sealed trait BatchingPolicy
case object Immediate extends BatchingPolicy
final case class Collect(size: Int, windowMillis: Long) extends BatchingPolicy

sealed trait MergePolicy
case object WaitAll extends MergePolicy      // 等齐合完一起走
case object PassThrough extends MergePolicy  // 出来一个走一个，不合

/** RT-16 [已定]：无 stage 实体——区群组/阶段只是路线与调度的组合，不独占状态、不进类图。
  * 下一跳的五种可能。Split 是货的划分（总量守恒），Fork 是同组复制并行（通知支路不消耗货）。
  * 路线工厂对一串 outcome 挨个给决定，返回 List[Decision]，每个 outcome 一个去向。 */
sealed trait Decision[Item, O]
final case class Stay[Item, O]() extends Decision[Item, O]
final case class MoveTo[Item, O](next: NodeId, group: ItemGroup[Item], batching: BatchingPolicy)
    extends Decision[Item, O]
final case class Split[Item, O](branches: List[(ItemGroup[Item], Decision[Item, O])])
    extends Decision[Item, O]
final case class Fork[Item, O](branches: List[(ItemGroup[Item], Decision[Item, O])])
    extends Decision[Item, O]
/** Exit 带本层 Outcome 交回上一层当其输入；没有独立 Disposition 枚举。 */
final case class Exit[Item, O](outcome: O) extends Decision[Item, O]

sealed trait RouteError { def code: String }
final case class NoEdge(node: NodeId, category: String) extends RouteError { val code = "ROUTE_NO_EDGE" }
final case class ConservationBroken(expected: Int, actual: Int) extends RouteError {
  val code = "ROUTE_CONSERVATION_BROKEN"
}
final case class TypeMismatch(expected: String, actual: String) extends RouteError {
  val code = "ROUTE_TYPE_MISMATCH"
}

/** 编排的唯一主人 [已定]：只回答下一跳，不生成整条未来路线；职责不混进 area/Scheduler。
  * RT-13 [已定]：路线给出的是一组指令；物料调度不独立成层，经设备调度完成
  * （不能直接操作物料，移动须操作设备）——Scheduler 按指令申请容量、递货 delegate。
  * 对 context 里的一串 outcome 挨个决定，返回一串 Decision。 */
trait RouteFactory[Item, O <: Outcome[Item]] {
  def next(context: RouteContext[Item, O]): Either[RouteError, List[Decision[Item, O]]]
}

/** 静态边表的一条边：按 outcome 类别查到后，套到该 outcome 自带的组上。
  * 名单在 outcome 的 group 里，边表只写类别 -> 去向，不写每批名单。 */
sealed trait DecisionTemplate[Item, O] {
  def applyTo(outcome: O): Decision[Item, O]
}
final case class MoveToTemplate[Item, O <: Outcome[Item]](next: NodeId, batching: BatchingPolicy)
    extends DecisionTemplate[Item, O] {
  def applyTo(outcome: O): Decision[Item, O] = MoveTo(next, outcome.group, batching)
}
final case class ForkTemplate[Item, O <: Outcome[Item]](
    branches: List[DecisionTemplate[Item, O]])
    extends DecisionTemplate[Item, O] {
  def applyTo(outcome: O): Decision[Item, O] =
    Fork(branches.map(t => outcome.group -> t.applyTo(outcome)))
}
final case class ExitTemplate[Item, O]() extends DecisionTemplate[Item, O] {
  def applyTo(outcome: O): Decision[Item, O] = Exit(outcome)
}

/** 静态实现：边表 Map[(NodeId, 类别), 边模板]。挨个 outcome 按类别查表；
  * 任一 outcome 查不到边，整体 fail-closed 带码，不许默认/猜路线。 */
final class StaticRouteFactory[Item, O <: Outcome[Item]](
    edges: Map[(NodeId, String), DecisionTemplate[Item, O]])
    extends RouteFactory[Item, O] {
  def next(context: RouteContext[Item, O]): Either[RouteError, List[Decision[Item, O]]] = {
    val decisions = context.outcomes.map { outcome =>
      edges.get((context.current, outcome.category)) match {
        case Some(template) => Right(template.applyTo(outcome))
        case None           => Left(NoEdge(context.current, outcome.category))
      }
    }
    decisions.collectFirst { case Left(e) => e } match {
      case Some(e) => Left(e)
      case None    => Right(decisions.collect { case Right(d) => d })
    }
  }
}

/** 动态实现形状：按 RouteContext 现算下一跳。精确形态未决，此处只定签名。 */
trait DynamicRouteFactory[Item, O <: Outcome[Item]] extends RouteFactory[Item, O]

// ---------- 分类：feedback -> 一串 outcome ----------

/** Classifier：事实 -> 解释。原始 feedback 只到这一层；交回一串 outcome，
  * RT-14 [已定]：feedback 一协议多次 report，每次 report 交 classifier 分类，
  * 不为单次/多次分两套协议。
  * 每个 outcome = 一类结果 + 它那组货 [已定]；每节点类型可不同、类型一路穿过去不降格。
  * 入参 group 是进站的那批货，分类时按结果拆组装进各 outcome。 */
trait Classifier[Feedback, Item, O <: Outcome[Item]] {
  def classify(feedback: Feedback, group: ItemGroup[Item]): List[O]
}

// ---------- 三、设备区管理：容量协议与 Equipment（concerns EA-01..EA-11） ----------

final case class TrackInRejection(code: String, reason: String)
final case class TrackOutRejection(code: String, reason: String)

/** Equipment 强形状 [Barry 定用更强的]：track-in/track-out 是一等操作——
  * 本身可审计、带校验、能拒绝（Either，拒绝是值不是异常）；中间是真正运行的函数。
  * run 带 report 回调，装下单次与多次 feedback 两种协议形态。
  * Admission 留类型占位（可带 recipe 版本等），最终带什么 [提案 EA-13]。
  * EA-16 [已定]：每请求带超时，超时/失联转不确定 outcome 交 classifier，不静默当成功或失败。
  * 接口归 library、实现归业务。入站/出站只做设备自己的准备收尾与校验，
  * 不能偷偷做编排（决定下一站是 RouteFactory 的事）。 */
trait Equipment[Item, Feedback, Admission] {
  def trackIn(group: ItemGroup[Item]): Future[Either[TrackInRejection, Admission]]
  def run(group: ItemGroup[Item], report: Feedback => Future[Unit]): Future[Feedback]
  def trackOut(group: ItemGroup[Item], feedback: Feedback): Future[Either[TrackOutRejection, Unit]]
}

/** 一个类型化节点 = Equipment + Classifier，节点内部全程类型化。 */
final case class TypedNode[Item, Feedback, O <: Outcome[Item], Admission](
    id: NodeId,
    equipment: Equipment[Item, Feedback, Admission],
    classifier: Classifier[Feedback, Item, O])

/** EquipmentArea：真干活的地方，自带队列与队列大小，可发起拆批/合批。
  * 独占状态：容量占用、在途、排队、设备状态；跨工单持久存在。
  * EA-12 [已定]：EquipmentArea 与 EquipmentDelegate 分开——区是地方（容量/队列），
  * delegate 是 per-client 租约会话，两者独占状态不同，不合并。
  * queueCapacity 配置形 [提案 EA-14]：配置还是动态、拆合触发待裁。
  * 骨架实现只记队列深度与在途数，真实实现为事件溯源实体。 */
final class EquipmentArea(val id: String, val queueCapacity: Int, val batchPolicy: EquipmentAreaBatchPolicy) {
  private var queued: Int = 0
  private var inFlight: Int = 0
  def queueDepth: Int = queued
  def inFlightCount: Int = inFlight
  /** 入队：队列满拒收带码，不静默丢。 */
  def enqueue(count: Int): Either[String, Unit] =
    if (queued + count > queueCapacity) Left("AREA_QUEUE_FULL")
    else { queued += count; Right(()) }
  def dispatch(count: Int): Unit = { queued -= count; inFlight += count }
  def complete(count: Int): Unit = { inFlight -= count }
}

/** 一次容量圈存：容量 quota 条数（设备区容量，非金融额度）、锁定截止、状态。 */
final case class Reservation(id: String, quota: Int, lockDeadlineMillis: Long)

/** ClientSession：client = 协调人会话身份（现在 job、将来 work order）；feeder 不是 client。
  * Scheduler 是 work order 范围，对每个区的 manager 各注册一个 session（一对多）。
  * Capacity 定性（值对象/约束/实体）[提案 EA-15]，骨架暂以 Int 容量 quota 表达。 */
final case class ClientSession(clientId: String, totalWork: Long, var remainingWork: Long)

/** EquipmentManager：一个区的容量管家。注册、圈存容量 quota、现创建 delegate、空闲回调补给。
  * 骨架为内存账本；真实实现（PR #7）为事件溯源账本，Σlocked+ΣinFlight ≤ capacity。 */
final class EquipmentManager(val area: EquipmentArea, val capacity: Int) {
  private var locked: Int = 0
  private var seq: Int = 0
  def lockedCount: Int = locked
  /** 注册带 totalWork，回复合并首份圈存与 delegate；无容量时容量 quota=0 等 SupplyRequest。 */
  def registerClient(totalWork: Long): (ClientSession, Reservation, EquipmentDelegate) = {
    seq += 1
    val session = ClientSession(s"client-$seq", totalWork, totalWork)
    val quota = math.min(capacity - locked, totalWork.toInt)
    locked += quota
    val reservation = Reservation(s"rsv-$seq", quota, System.currentTimeMillis() + 180000L)
    (session, reservation, new EquipmentDelegate(this, session, reservation))
  }
  def release(quota: Int): Unit = { locked -= quota }
}

/** EquipmentDelegate：manager 分容量 quota 时现创建的 per-client 代理会话；
  * client 直发真工作给它，它验 chunk ≤ 容量 quota 后把货入 area 队列；用完/过期销毁、旧 ref 作废。 */
final class EquipmentDelegate(
    manager: EquipmentManager,
    session: ClientSession,
    reservation: Reservation) {
  private var used: Int = 0
  def quota: Int = reservation.quota
  /** 递交一批货：超容量 quota 拒收带码；入队满拒收带码；不静默截断。 */
  def submit(count: Int): Either[String, Unit] =
    if (used + count > reservation.quota) Left("DELEGATE_QUOTA_EXCEEDED")
    else
      manager.area.enqueue(count) match {
        case Left(e) => Left(e)
        case Right(_) => used += count; Right(())
      }
  /** feedback 先给协调人、Ack 后才报 manager（硬时序）；骨架以回调顺序表达。 */
  def completeAndAck(count: Int, feedbackToScheduler: () => Unit): Unit = {
    feedbackToScheduler()            // 1. delegate 先 feedback 给 Scheduler
    // 2. Scheduler 回 FeedbackAck（骨架同步表达）
    manager.area.complete(count)     // 3. 收到 Ack 后才报 manager 完成
    manager.release(count)           // 4. manager 释放容量额度，才发下一份 SupplyRequest
    session.remainingWork -= count
  }
}

// ---------- Scheduler：调度执行实体（旧名 Coordinator，Barry 本轮改名） ----------

/** 装配结果（library 形状）：节点注册表 + 各区 manager + codec 注册表。
  * 业务在组装处把扩展实现注册进来，之后创建/派发行为全在 library。 */
final case class EngineAssembly(
    registry: NodeRegistry,
    managers: Map[String, EquipmentManager],
    codecs: CodecRegistry)

/** 区配置：业务只给数值，EquipmentArea/EquipmentManager 的创建归 library。 */
final case class AreaConfig(id: String, queueCapacity: Int, batchSize: Int, parallelism: Int)

object EngineAssembly {
  /** 组装行为归 library [Barry 完备性原则]：建注册表、跑业务注册回调、
    * 按区配置建 area+manager、建 codec 注册表。业务只声明节点、区配置与 codec。 */
  def build(
      areaConfigs: List[AreaConfig],
      codecs: List[WorkItemCodec[_]])(
      register: NodeRegistry => List[Either[String, Unit]])(
      implicit ec: ExecutionContext): Either[String, EngineAssembly] = {
    val registry = new NodeRegistry
    register(registry).collectFirst { case Left(e) => e } match {
      case Some(e) => Left(e)
      case None =>
        Right(EngineAssembly(
          registry,
          areaConfigs.map { c =>
            c.id -> new EquipmentManager(
              new EquipmentArea(c.id, c.queueCapacity, EquipmentAreaBatchPolicy(c.batchSize, c.parallelism)),
              c.queueCapacity)
          }.toMap,
          new CodecRegistry(codecs)))
    }
  }
}

/** Scheduler：work order 范围的调度执行者，创建与派发行为的主人
  * [Barry 2026-12-20 23:04：创建 Lot/ProcessBatch/policy/item 供给不许泄漏到 library 外]。
  * 业务只提供策略/接口（取数规格、feeder、lot 切分策略、lot 命名策略、equipment、
  * classifier、route factory、业务配置类型）；Scheduler 负责：
  * count -> 切 lot 并建 Lot（命名经 LotNamingPolicy）-> 建 ProcessBatchPolicy
  * -> supply 取 item 并建 ProcessBatch -> 派发入口节点（prebatch 正式环节）
  * -> 收 outcome 问 RouteFactory 下一跳 -> 申请容量递货 delegate
  * -> equipment trackIn/run/trackOut -> feedback 分类 -> 再下一跳，循环到 Exit。
  * 独占状态：货卡在哪、buffer、窗口计时。
  * SC-08 [已定]：buffer 事件溯源——buffer 变化以事件追加记录、重放恢复；
  * 骨架以追加事件列表达，真实实现落 journal。SC-10/SC-11 排后，本骨架不承接。 */
final class Scheduler[Biz, Spec, Item](
    val order: WorkOrder[Biz],
    processBatchSizeOf: Biz => Int,
    itemIdOf: Item => String)(
    implicit ec: ExecutionContext) {
  private var bufferEvents: List[String] = Nil
  def recordBufferEvent(event: String): Unit = bufferEvents = bufferEvents :+ event
  def events: List[String] = bufferEvents
  def workOrderId: String = order.id

  /** 建子 Lot（children）：工单开始工作时自然创建自己的子 lot；
    * 切分/命名策略归业务接口，创建行为归 library。supply 同理：Scheduler 拿
    * lot spec+policy 调 feeder 接口取数，外面只实现接口。 */
  def createLots(
      spec: Spec,
      totalWork: Long,
      partition: LotPartitionPolicy[Spec],
      naming: LotNamingPolicy[Biz]): List[Lot[Spec]] =
    partition.partition(spec, totalWork).zipWithIndex.map { case (lotSpec, i) =>
      Lot(naming.lotId(order, i), lotSpec, totalWork)
    }

  /** 建 ProcessBatchPolicy：批大小从业务配置读，policy 对象 library 建。 */
  def processBatchPolicy: ProcessBatchPolicy = ProcessBatchPolicy(processBatchSizeOf(order.biz))

  /** 建 ProcessBatch：身份 library 拼（lotId+序号），货由 supply 供给后装入。 */
  def createProcessBatch(lot: Lot[Spec], index: Int, items: List[Item]): ProcessBatch[Item] =
    ProcessBatch(s"${lot.id}-pb-$index", lot.id, index, items)

  /** 派发一个节点：向目标区 manager 申请容量 -> 递货 delegate 入队 -> 区 dispatch
    * -> equipment trackIn/run/trackOut -> classifier 交回一串 outcome。
    * RT-13 [已定] 物料移动经设备调度，不直接操作物料。拒收停下带码，不静默。 */
  def dispatch(
      assembly: EngineAssembly,
      nodeId: NodeId,
      items: List[Item],
      trace: scala.collection.mutable.ListBuffer[String]): Either[String, List[Outcome[Item]]] = {
    val manager = assembly.managers.getOrElse(nodeId.value, return Left(s"AREA_NOT_REGISTERED:${nodeId.value}"))
    val (session, reservation, delegate) = manager.registerClient(items.size.toLong)
    trace += s"scheduler.nextHop=${nodeId.value} session=${session.clientId} capacityQuota=${reservation.quota}"
    delegate.submit(items.size) match {
      case Left(e)  => return Left(e)
      case Right(_) => ()
    }
    manager.area.dispatch(items.size)
    val node = assembly.registry.get(nodeId) match {
      case Right(n) => n
      case Left(e)  => return Left(e)
    }
    val executed = scala.concurrent.Await.result(
      node.execute(ItemGroup[Any](items), _ => Future.successful(())), scala.concurrent.duration.Duration(10, "seconds"))
    delegate.completeAndAck(items.size, () => recordBufferEvent(s"feedback:${nodeId.value}"))
    executed match {
      case Left(err)       => Left(err.code)
      case Right(outcomes) => Right(outcomes.map(_.asInstanceOf[Outcome[Item]]))
    }
  }

  /** 执行一串 Decision：MoveTo Immediate 真派发并递归问下一跳；
    * MoveTo Collect 进攒批队列（不立即派）；Fork/Split 分支挨个执行；
    * Exit 记录终态；Stay 原地等。路线决定归 RouteFactory，落地归 Scheduler。 */
  def executeDecisions(
      assembly: EngineAssembly,
      routeFactory: ErasedRouteFactory,
      decisions: List[Decision[Any, Outcome[Any]]],
      trace: scala.collection.mutable.ListBuffer[String]): Either[String, Unit] = {
    def go(ds: List[Decision[Any, Outcome[Any]]]): Either[String, Unit] = ds match {
      case Nil => Right(())
      case d :: rest =>
        val step: Either[String, Unit] = d match {
          case MoveTo(next, group, Immediate) =>
            dispatch(assembly, next, group.items.map(_.asInstanceOf[Item]), trace) match {
              case Left(e) => Left(e)
              case Right(outcomes) =>
                trace += s"${next.value}Outcomes=${outcomes.map(o => s"${o.category}:${o.group.items.map(itemIdOf)}")}"
                routeFactory.next(RouteContext[Any, Outcome[Any]](
                  next, Nil, outcomes.map(_.asInstanceOf[Outcome[Any]]))) match {
                  case Left(err) if err.code == "ROUTE_NO_EDGE" => Right(()) // 终点节点无出边即终态
                  case Left(err)  => Left(err.code)
                  case Right(nextDecisions) =>
                    trace += s"decisions@${next.value}=${nextDecisions.map(describe)}"
                    go(nextDecisions)
                }
            }
          case MoveTo(next, group, batching) =>
            trace += s"queued@${next.value}=${group.items.map(i => itemIdOf(i.asInstanceOf[Item]))} batching=$batching"
            Right(())
          case Fork(branches)  => go(branches.map(_._2))
          case Split(branches) => go(branches.map(_._2))
          case Exit(outcome) =>
            trace += s"exit=${outcome.category}:${outcome.group.items.map(i => itemIdOf(i.asInstanceOf[Item]))}"
            Right(())
          case Stay() => Right(())
        }
        step.flatMap(_ => go(rest))
    }
    go(decisions)
  }

  private def describe(d: Decision[Any, Outcome[Any]]): String = d match {
    case Fork(_)          => "Fork"
    case Split(_)         => "Split"
    case Exit(o)          => s"Exit(${o.category})"
    case MoveTo(n, _, _)  => s"MoveTo(${n.value})"
    case Stay()           => "Stay"
  }

  /** 正例主干道（工单全链，创建/派发全在 library）：
    * count -> 建 Lot -> 建 policy -> supply -> WO-11 对账 -> 建 ProcessBatch
    * -> 派发入口节点（prebatch 正式环节）-> outcome -> 路线 -> 执行决定 -> hook 收尾。 */
  def run(
      assembly: EngineAssembly,
      entryNode: NodeId,
      spec: Spec,
      feeder: FeederRepository[Spec, Item],
      partition: LotPartitionPolicy[Spec],
      naming: LotNamingPolicy[Biz],
      routeFactory: ErasedRouteFactory,
      hooks: WorkOrderHooks[Biz]): Future[Either[String, List[String]]] = {
    val trace = scala.collection.mutable.ListBuffer.empty[String]
    val totalWork = scala.concurrent.Await.result(feeder.count(spec), scala.concurrent.duration.Duration(10, "seconds"))
    val lots = createLots(spec, totalWork, partition, naming)
    val lot = lots.head
    val policy = processBatchPolicy
    val items = scala.concurrent.Await.result(
      feeder.supply(spec, lot.spec, policy, 0), scala.concurrent.duration.Duration(10, "seconds"))
    SupplyCheck.check(totalWork, items.map(itemIdOf)) match {
      case Left(e)  => return Future.successful(Left(e))
      case Right(_) => recordBufferEvent(s"supplied:${items.size}")
    }
    val batch = createProcessBatch(lot, 0, items)
    trace += s"workOrder=${order.id} totalWork=$totalWork lots=${lots.size} lot=${lot.id} processBatch=${batch.id} items=${batch.items.size}"
    dispatch(assembly, entryNode, batch.items, trace) match {
      case Left(e) => Future.successful(Left(e))
      case Right(outcomes) =>
        trace += s"${entryNode.value}Outcomes=${outcomes.map(o => s"${o.category}:${o.group.items.map(itemIdOf)}")}"
        routeFactory.next(RouteContext[Any, Outcome[Any]](
          entryNode, Nil, outcomes.map(_.asInstanceOf[Outcome[Any]]))) match {
          case Left(err) => Future.successful(Left(err.code))
          case Right(decisions) =>
            trace += s"decisions=${decisions.map(describe)}"
            executeDecisions(assembly, routeFactory, decisions, trace) match {
              case Left(e) => Future.successful(Left(e))
              case Right(_) =>
                hooks.afterFinish(order).map(_ => Right(trace.toList))
            }
        }
    }
  }
}

/** WO-11 [已定] 供给对账：规格幂等归业务，Monarch 发现 count 对不上/切片重漏即停下带码，
  * 不静默截断、不带病往下跑。 */
object SupplyCheck {
  def check(expectedCount: Long, suppliedIds: List[String]): Either[String, Unit] =
    if (suppliedIds.size.toLong != expectedCount)
      Left(s"WO_COUNT_MISMATCH:expected=$expectedCount:actual=${suppliedIds.size}")
    else
      suppliedIds.diff(suppliedIds.distinct).headOption match {
        case Some(dup) => Left(s"WO_SLICE_DUPLICATE:$dup")
        case None      => Right(())
      }
}

// ---------- 工作项契约：序列化边界 ----------

final case class WorkItemEnvelope(typeId: String, schemaVersion: Int, payload: String, byteCount: Int)
trait WorkItemCodec[T] {
  def typeId: String
  def encode(value: T): WorkItemEnvelope
  def decode(env: WorkItemEnvelope): Either[String, T]
}
/** codec 注册表：泛型过不了序列化边界，typeId+注册表是找回类型的唯一通道；
  * 查不到/目标类型错 fail-closed 带码。codec 与 Akka serializer 成对缺一启动红 [已定要求]。 */
final class CodecRegistry(codecs: List[WorkItemCodec[_]]) {
  private val byId: Map[String, WorkItemCodec[_]] = codecs.map(c => c.typeId -> c).toMap
  def decode[T: ClassTag](env: WorkItemEnvelope): Either[String, T] =
    byId.get(env.typeId) match {
      case None => Left(s"CODEC_UNKNOWN_TYPE:${env.typeId}")
      case Some(c) =>
        c.decode(env) match {
          case Left(e) => Left(e)
          case Right(v) =>
            val ct = implicitly[ClassTag[T]]
            if (ct.runtimeClass.isInstance(v)) Right(v.asInstanceOf[T])
            else Left(s"CODEC_TYPE_MISMATCH:${env.typeId}")
        }
    }
}

// ---------- 异构蓝图：擦除收敛到一处 ----------

/** 蓝图装异构节点时静态类型装不下，擦除必然发生（探针已证）。
  * ErasedNode 是唯一擦除点：入口 ClassTag 逐件校验，错类型 fail-closed 带码，
  * 不抛 ClassCastException；节点内部不擦除。全提案业务 cast 只有这一处 + codec 一处。 */
final class ErasedNode[Item: ClassTag, Feedback, O <: Outcome[Item], Admission](
    node: TypedNode[Item, Feedback, O, Admission])(
    implicit ec: ExecutionContext) {

  def id: NodeId = node.id

  def execute(
      group: ItemGroup[Any],
      report: Any => Future[Unit]): Future[Either[RouteError, List[Any]]] = {
    val ct = implicitly[ClassTag[Item]]
    group.items.find(i => !ct.runtimeClass.isInstance(i)) match {
      case Some(b) =>
        Future.successful(Left(TypeMismatch(ct.runtimeClass.getName, b.getClass.getName)))
      case None =>
        val typed = ItemGroup(group.items.map(_.asInstanceOf[Item])) // 唯一 cast，已校验
        node.equipment.trackIn(typed).flatMap {
          case Left(rej) =>
            Future.successful(Left(TypeMismatch("ADMITTED", rej.code)): Either[RouteError, List[Any]])
          case Right(_) =>
            node.equipment.run(typed, fb => report(fb)).flatMap { fb =>
              node.equipment.trackOut(typed, fb).map {
                case Left(rej) => Left(TypeMismatch("TRACKED_OUT", rej.code))
                case Right(_)  => Right(node.classifier.classify(fb, typed).map(o => o: Any))
              }
            }
        }
    }
  }
}

/** 异构边表：类别是 String 键、边模板擦除为 Any（选项 a）；按节点分片类型化（选项 b）待 Barry 裁。
  * outcome 多个后边表按类别查，不再按带名单的 outcome 值查。 */
final class ErasedRouteFactory(edges: Map[(NodeId, String), DecisionTemplate[Any, Outcome[Any]]]) {
  def next(context: RouteContext[Any, Outcome[Any]]): Either[RouteError, List[Decision[Any, Outcome[Any]]]] =
    new StaticRouteFactory[Any, Outcome[Any]](edges).next(context)
}

// ---------- 注册/装配形状（concerns SC-02/SC-04） ----------

/** 节点注册表：业务把类型化节点注册进来，装配时擦除收敛；
  * 重复 NodeId 注册 fail-closed 带码，不许重复件。 */
final class NodeRegistry(implicit ec: ExecutionContext) {
  private var nodes: Map[NodeId, ErasedNode[_, _, _, _]] = Map.empty
  def register[Item: ClassTag, Feedback, O <: Outcome[Item], Admission](
      node: TypedNode[Item, Feedback, O, Admission]): Either[String, Unit] =
    if (nodes.contains(node.id)) Left(s"NODE_DUPLICATE:${node.id.value}")
    else { nodes += node.id -> new ErasedNode(node); Right(()) }
  def get(id: NodeId): Either[String, ErasedNode[_, _, _, _]] =
    nodes.get(id).toRight(s"NODE_NOT_REGISTERED:${id.value}")
  def registeredIds: List[String] = nodes.keys.map(_.value).toList.sorted
}

package business.salarysaving

import monarch.library._
import scala.concurrent.Future

// =====================================================================
// 存工资业务扩展包：完整实例化 library 每个扩展点。
// SalaryPlan 不在 library 命名空间；library 不知道 SalaryPlan/quota/tenant。
// 实现为骨架：签名真、行为最小，不做完整业务。
// =====================================================================

// ---------- 工单配置与货 ----------

/** 存工资计划配置：WorkOrder[SalaryPlan] 的 Biz。只是配置，不承载结果。 */
final case class SalaryPlan(planId: String, fundCode: String, processBatchSize: Int)

/** 一件货：带来源 lot 标识（合批只合并投递不合并身份，可拆回各 lot 记账）。 */
final case class SalaryItem(itemId: String, originLotId: String, userId: String, amount: Long)

// ---------- 取数规格与供给实现 ----------

/** 业务取数规格：执行日 + ID 区间（可重复执行、稳定拿同一批）。 */
final case class SalaryDataSpec(executeDate: String, idFrom: Long, idTo: Long)

/** lot 命名策略：业务扩展提供实现 [Barry 2026-12-20 23:04]；
  * 工单开始工作时 Scheduler 自然创建自己的子 lot（children），命名规则经此接口。 */
object SalaryLotNaming extends LotNamingPolicy[SalaryPlan] {
  def lotId(order: WorkOrder[SalaryPlan], index: Int): String = s"${order.id}-lot-$index"
}

object SalaryLotPartition extends LotPartitionPolicy[SalaryDataSpec] {
  def partition(spec: SalaryDataSpec, totalWork: Long): List[SalaryDataSpec] = {
    val lotSize = 200000L // 例：20 万/lot（示例数值，非定案）
    val lots = math.max(1L, (totalWork + lotSize - 1) / lotSize)
    (0L until lots).toList.map { i =>
      SalaryDataSpec(spec.executeDate, spec.idFrom + i * lotSize, math.min(spec.idTo, spec.idFrom + (i + 1) * lotSize))
    }
  }
}

/** feeder 实现骨架：内存造数。WO-12 [已定] 真实实现走游标/条件+稳定排序取数、
  * 查询不绑任务状态、源头过滤、不全量 load、五计数对账；WO-11 规格幂等归业务。 */
final class SalaryFeeder(rows: List[SalaryItem]) extends FeederRepository[SalaryDataSpec, SalaryItem] {
  def count(spec: SalaryDataSpec): Future[Long] = Future.successful(rows.size.toLong)
  def supply(
      dataSpec: SalaryDataSpec,
      lotSpec: SalaryDataSpec,
      processBatchPolicy: ProcessBatchPolicy,
      processBatchIndex: Int): Future[List[SalaryItem]] =
    Future.successful(
      rows.slice(processBatchIndex * processBatchPolicy.size, (processBatchIndex + 1) * processBatchPolicy.size))
}

// ---------- quota：金融特有，业务侧prebatch 正式环节处理（WO-13 [已定] 业务总量归业务） ----------

final case class LedgerEntry(itemId: String, kind: String, amount: Long)

/** 额度账（total/user 两维，带 itemId 幂等只算一次；release 防重试重复释放）。 */
final class QuotaLedger {
  private var entries: List[LedgerEntry] = Nil
  private var seen: Set[String] = Set.empty
  def reserveTotal(itemId: String, amount: Long): Either[String, Unit] = record(itemId, "reserve-total", amount)
  def releaseTotal(itemId: String, amount: Long): Either[String, Unit] = record(itemId, "release-total", amount)
  def releaseUser(itemId: String, amount: Long): Either[String, Unit] = record(itemId, "release-user", amount)
  private def record(itemId: String, kind: String, amount: Long): Either[String, Unit] = {
    val key = s"$kind:$itemId"
    if (seen.contains(key)) Left(s"QUOTA_DUPLICATE:$key") // 幂等：重复释放/预留拒绝带码
    else { seen += key; entries ::= LedgerEntry(itemId, kind, amount); Right(()) }
  }
  def all: List[LedgerEntry] = entries.reverse
}

/** 工单 hook 实现 [Barry 2026-12-20 23:04]：只留非成批回调（结束后对账通知）。
  * 锁额度不在 hook——prebatch 是正式环节（见下方 PrebatchEquipment 节点）。 */
final class SalaryWorkOrderHooks extends WorkOrderHooks[SalaryPlan] {
  def afterFinish(order: WorkOrder[SalaryPlan]): Future[Unit] = Future.successful(())
}

// ---------- 节点零：prebatch 批前准备（正式环节，不是 hook） ----------

/** prebatch [Barry 2026-12-20 23:04 定形]：路线图入口的正式节点。
  * 金融场景在此只做一件事：占用全局 quota（总额度预留），其余与它无关
  * （其他场景可换自己的批前准备，或不设此节点）；
  * 与其他环节同形状：trackIn 校验、run 干活、trackOut 交回、classifier 分类，
  * 可审计、可超时、结果（ready/failed）影响路线去向——这正是它不该是 hook 的理由。 */
sealed trait PrebatchFeedback
final case class PrebatchDone(reserved: Long) extends PrebatchFeedback
final case class PrebatchFailed(reason: String) extends PrebatchFeedback
sealed trait PrebatchOutcome extends Outcome[SalaryItem]
final case class PrebatchReady(group: ItemGroup[SalaryItem]) extends PrebatchOutcome {
  val category = "ready"
}
final case class PrebatchRejected(group: ItemGroup[SalaryItem]) extends PrebatchOutcome {
  val category = "rejected"
}
final case class PrebatchAdmission(recipeVersion: String)

final class PrebatchEquipment(ledger: QuotaLedger)
    extends Equipment[SalaryItem, PrebatchFeedback, PrebatchAdmission] {
  def trackIn(group: ItemGroup[SalaryItem]): Future[Either[TrackInRejection, PrebatchAdmission]] =
    if (group.items.isEmpty)
      Future.successful(Left(TrackInRejection("TRACKIN_EMPTY_BATCH", "prebatch needs items")))
    else Future.successful(Right(PrebatchAdmission("prebatch-v1")))
  def run(group: ItemGroup[SalaryItem], report: PrebatchFeedback => Future[Unit]): Future[PrebatchFeedback] =
    Future.successful(
      ledger.reserveTotal(group.items.head.originLotId, group.items.size.toLong) match {
        case Right(_) => PrebatchDone(group.items.size.toLong)
        case Left(e)  => PrebatchFailed(e)
      })
  def trackOut(group: ItemGroup[SalaryItem], feedback: PrebatchFeedback)
      : Future[Either[TrackOutRejection, Unit]] = Future.successful(Right(()))
}
object PrebatchClassifier extends Classifier[PrebatchFeedback, SalaryItem, PrebatchOutcome] {
  def classify(feedback: PrebatchFeedback, group: ItemGroup[SalaryItem]): List[PrebatchOutcome] =
    feedback match {
      case PrebatchDone(_)   => List(PrebatchReady(group))
      case PrebatchFailed(_) => List(PrebatchRejected(group))
    }
}

// ---------- 节点一：提交转账 ----------

sealed trait TransferFeedback
final case class TransferDone(results: List[(String, String)]) extends TransferFeedback
/** 一个 outcome = 一类结果 + 它那组货 [已定]：成功组/失败组/不确定组各一个。 */
sealed trait TransferOutcome extends Outcome[SalaryItem]
final case class TransferSucceeded(group: ItemGroup[SalaryItem]) extends TransferOutcome {
  val category = "success"
}
final case class TransferFailed(group: ItemGroup[SalaryItem]) extends TransferOutcome {
  val category = "failed"
}
final case class TransferUncertain(group: ItemGroup[SalaryItem]) extends TransferOutcome {
  val category = "uncertain"
}
final case class TransferAdmission(recipeVersion: String)

final class TransferEquipment extends Equipment[SalaryItem, TransferFeedback, TransferAdmission] {
  def trackIn(group: ItemGroup[SalaryItem]): Future[Either[TrackInRejection, TransferAdmission]] =
    if (group.items.exists(_.amount <= 0))
      Future.successful(Left(TrackInRejection("TRACKIN_BAD_AMOUNT", "amount must be positive")))
    else Future.successful(Right(TransferAdmission("recipe-v3")))
  def run(group: ItemGroup[SalaryItem], report: TransferFeedback => Future[Unit]): Future[TransferFeedback] = {
    val fin = TransferDone(group.items.map { i =>
      i.itemId -> (if (i.itemId.endsWith("1")) "success"
                   else if (i.itemId.endsWith("2")) "failed"
                   else "uncertain")
    })
    report(TransferDone(group.items.map(i => i.itemId -> "processing")))
      .map(_ => fin)(scala.concurrent.ExecutionContext.global)
  }
  def trackOut(group: ItemGroup[SalaryItem], feedback: TransferFeedback)
      : Future[Either[TrackOutRejection, Unit]] = Future.successful(Right(()))
}
object TransferClassifier extends Classifier[TransferFeedback, SalaryItem, TransferOutcome] {
  def classify(feedback: TransferFeedback, group: ItemGroup[SalaryItem]): List[TransferOutcome] =
    feedback match {
      case TransferDone(results) =>
        val byId = group.items.map(i => i.itemId -> i).toMap
        def grp(status: String): ItemGroup[SalaryItem] =
          ItemGroup(results.collect { case (id, s) if s == status => byId(id) })
        List(
          TransferSucceeded(grp("success")),
          TransferFailed(grp("failed")),
          TransferUncertain(grp("uncertain"))).filter(_.group.items.nonEmpty)
    }
}

// ---------- 节点二：查证（不确定去单独的区） ----------

sealed trait VerifyFeedback
final case class VerifyDone(results: List[(String, String)]) extends VerifyFeedback
sealed trait VerifyOutcome extends Outcome[SalaryItem]
final case class VerifySucceeded(group: ItemGroup[SalaryItem]) extends VerifyOutcome {
  val category = "success"
}
final case class VerifyFailed(group: ItemGroup[SalaryItem]) extends VerifyOutcome {
  val category = "failed"
}
final case class VerifyAdmission(channel: String)

final class VerifyEquipment extends Equipment[SalaryItem, VerifyFeedback, VerifyAdmission] {
  def trackIn(group: ItemGroup[SalaryItem]): Future[Either[TrackInRejection, VerifyAdmission]] =
    Future.successful(Right(VerifyAdmission("eams-query")))
  def run(group: ItemGroup[SalaryItem], report: VerifyFeedback => Future[Unit]): Future[VerifyFeedback] =
    Future.successful(VerifyDone(group.items.map(i => i.itemId -> "success")))
  def trackOut(group: ItemGroup[SalaryItem], feedback: VerifyFeedback)
      : Future[Either[TrackOutRejection, Unit]] = Future.successful(Right(()))
}
object VerifyClassifier extends Classifier[VerifyFeedback, SalaryItem, VerifyOutcome] {
  def classify(feedback: VerifyFeedback, group: ItemGroup[SalaryItem]): List[VerifyOutcome] =
    feedback match {
      case VerifyDone(results) =>
        val byId = group.items.map(i => i.itemId -> i).toMap
        def grp(status: String): ItemGroup[SalaryItem] =
          ItemGroup(results.collect { case (id, s) if s == status => byId(id) })
        List(VerifySucceeded(grp("success")), VerifyFailed(grp("failed")))
          .filter(_.group.items.nonEmpty)
    }
}

// ---------- 节点三：P2P 通知（Fork 支路，不阻塞主支路） ----------

sealed trait NotifyFeedback
final case class NotifyDone(notified: List[String]) extends NotifyFeedback
sealed trait NotifyOutcome extends Outcome[SalaryItem] { def count: Int = group.size }
final case class NotifySent(group: ItemGroup[SalaryItem]) extends NotifyOutcome {
  val category = "sent"
}
final case class NotifyAdmission(channel: String)

final class NotifyEquipment extends Equipment[SalaryItem, NotifyFeedback, NotifyAdmission] {
  def trackIn(group: ItemGroup[SalaryItem]): Future[Either[TrackInRejection, NotifyAdmission]] =
    Future.successful(Right(NotifyAdmission("p2p-http")))
  def run(group: ItemGroup[SalaryItem], report: NotifyFeedback => Future[Unit]): Future[NotifyFeedback] =
    Future.successful(NotifyDone(group.items.map(_.itemId)))
  def trackOut(group: ItemGroup[SalaryItem], feedback: NotifyFeedback)
      : Future[Either[TrackOutRejection, Unit]] = Future.successful(Right(()))
}
object NotifyClassifier extends Classifier[NotifyFeedback, SalaryItem, NotifyOutcome] {
  def classify(feedback: NotifyFeedback, group: ItemGroup[SalaryItem]): List[NotifyOutcome] =
    feedback match {
      case NotifyDone(ids) =>
        val byId = group.items.map(i => i.itemId -> i).toMap
        List(NotifySent(ItemGroup(ids.map(byId))))
    }
}

// ---------- 节点四：发起申购（Item 类型不同，异构节点） ----------

final case class PurchaseItem(itemId: String, fundCode: String, amount: Long)
sealed trait PurchaseFeedback
final case class PurchaseDone(accepted: List[String]) extends PurchaseFeedback
sealed trait PurchaseOutcome extends Outcome[PurchaseItem]
final case class PurchaseAccepted(group: ItemGroup[PurchaseItem]) extends PurchaseOutcome {
  val category = "accepted"
  def count: Int = group.size
}
final case class PurchaseAdmission(channel: String)

final class PurchaseEquipment extends Equipment[PurchaseItem, PurchaseFeedback, PurchaseAdmission] {
  def trackIn(group: ItemGroup[PurchaseItem]): Future[Either[TrackInRejection, PurchaseAdmission]] =
    Future.successful(Right(PurchaseAdmission("p2b")))
  def run(group: ItemGroup[PurchaseItem], report: PurchaseFeedback => Future[Unit]): Future[PurchaseFeedback] =
    Future.successful(PurchaseDone(group.items.map(_.itemId)))
  def trackOut(group: ItemGroup[PurchaseItem], feedback: PurchaseFeedback)
      : Future[Either[TrackOutRejection, Unit]] = Future.successful(Right(()))
}
object PurchaseClassifier extends Classifier[PurchaseFeedback, PurchaseItem, PurchaseOutcome] {
  def classify(feedback: PurchaseFeedback, group: ItemGroup[PurchaseItem]): List[PurchaseOutcome] =
    feedback match {
      case PurchaseDone(ids) =>
        val byId = group.items.map(i => i.itemId -> i).toMap
        List(PurchaseAccepted(ItemGroup(ids.map(byId))))
    }
}

// ---------- codec 注册 ----------

object SalaryItemCodec extends WorkItemCodec[SalaryItem] {
  val typeId = "salary-item"
  def encode(v: SalaryItem): WorkItemEnvelope =
    WorkItemEnvelope(typeId, 1, s"${v.itemId}|${v.originLotId}|${v.userId}|${v.amount}", v.itemId.length)
  def decode(env: WorkItemEnvelope): Either[String, SalaryItem] =
    env.payload.split("\\|").toList match {
      case List(id, lot, user, amt) =>
        scala.util.Try(amt.toLong).toEither.left.map(_ => "CODEC_BAD_PAYLOAD")
          .map(a => SalaryItem(id, lot, user, a))
      case _ => Left("CODEC_BAD_PAYLOAD")
    }
}

// ---------- 业务路线：静态边表按 outcome 类别查（异构边表擦除形） ----------

/** 业务路线工厂 [Barry 2026-12-20 21:59 定案]：一个 outcome = 一类结果 + 它那组货，
  * Classifier 交回一串，工厂挨个按类别查边表；名单在 outcome 的 group 里。
  * 路线：prebatch ready -> transfer；transfer 成功 Fork(通知+攒批申购)、
  * 失败 Exit（业务释放额度）、不确定 MoveTo 查证；查证成功攒批申购、失败 Exit；
  * 通知 sent Exit。prebatch rejected Exit（锁额度失败整批停）。 */
object SalaryRouteFactory {
  private def move(next: String, batching: BatchingPolicy): DecisionTemplate[Any, Outcome[Any]] =
    MoveToTemplate[Any, Outcome[Any]](NodeId(next), batching)
  private def fork(branches: List[DecisionTemplate[Any, Outcome[Any]]]): DecisionTemplate[Any, Outcome[Any]] =
    ForkTemplate[Any, Outcome[Any]](branches)
  private val exit: DecisionTemplate[Any, Outcome[Any]] = ExitTemplate[Any, Outcome[Any]]()
  val edges: Map[(NodeId, String), DecisionTemplate[Any, Outcome[Any]]] = Map(
    (NodeId("prebatch"), "ready") -> move("transfer", Immediate),
    (NodeId("prebatch"), "rejected") -> exit,
    (NodeId("transfer"), "success") -> fork(List(
      move("p2p-notify", Immediate),
      move("purchase", Collect(1000, 120000L)))),
    (NodeId("transfer"), "failed") -> exit,
    (NodeId("transfer"), "uncertain") -> move("verify", Immediate),
    (NodeId("verify"), "success") -> move("purchase", Collect(1000, 120000L)),
    (NodeId("verify"), "failed") -> exit,
    (NodeId("p2p-notify"), "sent") -> exit)
  val factory: ErasedRouteFactory = new ErasedRouteFactory(edges)
  /** 类型化视图（单节点探针用）：transfer 节点边表类型化查。 */
  val transferFactory: RouteFactory[SalaryItem, TransferOutcome] =
    new StaticRouteFactory[SalaryItem, TransferOutcome](Map(
      (NodeId("transfer"), "success") -> ForkTemplate(List(
        MoveToTemplate(NodeId("p2p-notify"), Immediate),
        MoveToTemplate(NodeId("purchase"), Collect(1000, 120000L)))),
      (NodeId("transfer"), "failed") -> ExitTemplate(),
      (NodeId("transfer"), "uncertain") -> MoveToTemplate(NodeId("verify"), Immediate)))
}

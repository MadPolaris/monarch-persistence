package business.salarysaving

import monarch.library._
import scala.concurrent.{Await, ExecutionContext, Future}
import scala.concurrent.duration._

// =====================================================================
// 组装（怎么注册）+ trigger 入口 + 探针断言（concerns SC-01..SC-04）。
// [Barry 2026-12-20 23:04] 创建 Lot/ProcessBatch/policy、supply、派发全在
// library Scheduler；Main 只剩：组装 Assembly、trigger 递工单、探针断言。
// 业务只提供策略/接口：规格、feeder、切分策略、命名策略（默认 library）、
// equipment、classifier、route factory、SalaryPlan 配置。
// prebatch 是路线入口正式节点（锁额度），不是 hook；hook 只留 afterFinish。
// 正例主干道见 trigger -> Scheduler.run；负例探针在 main 后半段单独标注。
// =====================================================================

object Assembly {
  /** 业务只声明：节点清单、区配置数值、codec；创建/组装行为全在 library。 */
  def build(ledger: QuotaLedger)(implicit ec: ExecutionContext): Either[String, EngineAssembly] =
    EngineAssembly.build(
      areaConfigs = List(
        AreaConfig("prebatch", 5000, 5000, 1),
        AreaConfig("transfer", 5000, 1000, 4),
        AreaConfig("verify", 5000, 1000, 2),
        AreaConfig("p2p-notify", 5000, 2000, 2),
        AreaConfig("purchase", 5000, 1000, 4)),
      codecs = List(SalaryItemCodec)) { registry =>
      List(
        registry.register(TypedNode(NodeId("prebatch"), new PrebatchEquipment(ledger), PrebatchClassifier)),
        registry.register(TypedNode(NodeId("transfer"), new TransferEquipment, TransferClassifier)),
        registry.register(TypedNode(NodeId("verify"), new VerifyEquipment, VerifyClassifier)),
        registry.register(TypedNode(NodeId("p2p-notify"), new NotifyEquipment, NotifyClassifier)),
        registry.register(TypedNode(NodeId("purchase"), new PurchaseEquipment, PurchaseClassifier)))
    }
}

object Main {
  implicit val ec: ExecutionContext = ExecutionContext.global
  private var failures = 0
  private def check[A](name: String, actual: A, expected: A): Unit =
    if (actual == expected) println(s"PASS $name = $actual")
    else { failures += 1; println(s"FAIL $name actual=$actual expected=$expected") }
  private def await[A](f: Future[A]): A = Await.result(f, 10.seconds)

  /** trigger 入口（正例主干道）：外部触发只递工单配置与取数规格，
    * 创建/供给/派发全链由 library Scheduler 执行，入口节点 = prebatch 正式环节。 */
  def trigger(
      assembly: EngineAssembly,
      order: WorkOrder[SalaryPlan],
      spec: SalaryDataSpec,
      feeder: SalaryFeeder): Future[Either[String, List[String]]] = {
    val scheduler = new Scheduler[SalaryPlan, SalaryDataSpec, SalaryItem](
      order, plan => plan.processBatchSize, item => item.itemId)
    scheduler.run(
      assembly,
      entryNode = NodeId("prebatch"),
      spec = spec,
      feeder = feeder,
      partition = SalaryLotPartition,
      naming = SalaryLotNaming,
      routeFactory = SalaryRouteFactory.factory,
      hooks = new SalaryWorkOrderHooks)
  }

  def main(args: Array[String]): Unit = {
    val ledger = new QuotaLedger
    val assembly = Assembly.build(ledger).toOption.get

    // ---------- 正例：注册 + 全链真跑 ----------
    check("registry.nodes", assembly.registry.registeredIds,
      List("p2p-notify", "prebatch", "purchase", "transfer", "verify"))
    val rows = List(
      SalaryItem("u1", "wo-2026-12-21-lot-0", "user-1", 100),
      SalaryItem("u2", "wo-2026-12-21-lot-0", "user-2", 200),
      SalaryItem("u3", "wo-2026-12-21-lot-0", "user-3", 300))
    val order = WorkOrder("wo-2026-12-21", SalaryPlan("plan-1", "FUND-X", 5000))
    await(trigger(assembly, order, SalaryDataSpec("2026-12-21", 0, 3), new SalaryFeeder(rows))) match {
      case Left(e) => check("trigger", Left(e), Right(Nil))
      case Right(trace) =>
        trace.foreach(t => println(s"TRACE $t"))
        check("trigger.trace", trace, List(
          "workOrder=wo-2026-12-21 totalWork=3 lots=1 lot=wo-2026-12-21-lot-0 processBatch=wo-2026-12-21-lot-0-pb-0 items=3",
          "scheduler.nextHop=prebatch session=client-1 capacityQuota=3",
          "prebatchOutcomes=List(ready:List(u1, u2, u3))",
          "decisions=List(MoveTo(transfer))",
          "scheduler.nextHop=transfer session=client-1 capacityQuota=3",
          "transferOutcomes=List(success:List(u1), failed:List(u2), uncertain:List(u3))",
          "decisions@transfer=List(Fork, Exit(failed), MoveTo(verify))",
          "scheduler.nextHop=p2p-notify session=client-1 capacityQuota=1",
          "p2p-notifyOutcomes=List(sent:List(u1))",
          "decisions@p2p-notify=List(Exit(sent))",
          "exit=sent:List(u1)",
          "queued@purchase=List(u1) batching=Collect(1000,120000)",
          "exit=failed:List(u2)",
          "scheduler.nextHop=verify session=client-1 capacityQuota=1",
          "verifyOutcomes=List(success:List(u3))",
          "decisions@verify=List(MoveTo(purchase))",
          "queued@purchase=List(u3) batching=Collect(1000,120000)"))
    }
    // prebatch 正式环节锁额度（业务账本，key=lot 身份）
    check("quota.ledger", ledger.all,
      List(LedgerEntry("wo-2026-12-21-lot-0", "reserve-total", 3L)))
    // 正例：全成功一批只交回一个 outcome
    val allSuccess = TransferClassifier.classify(
      TransferDone(List("u1" -> "success")), ItemGroup(List(rows.head)))
    check("classifier.oneOutcome", allSuccess.map(o => (o.category, o.group.items.map(_.itemId))),
      List(("success", List("u1"))))
    check("wo11.ok", SupplyCheck.check(3, List("u1", "u2", "u3")), Right(()))
    check("delegate.submitOk", {
      val m = new EquipmentManager(new EquipmentArea("ok", 2, EquipmentAreaBatchPolicy(2, 1)), 2)
      m.registerClient(10)._3.submit(2)
    }, Right(()))
    val env = SalaryItemCodec.encode(rows.head)
    check("codec.roundtrip", assembly.codecs.decode[SalaryItem](env), Right(rows.head))
    // SC-08：Scheduler buffer 事件溯源（追加事件、顺序可重放）
    val sch = new Scheduler[SalaryPlan, SalaryDataSpec, SalaryItem](order, _.processBatchSize, _.itemId)
    sch.recordBufferEvent("supplied:3"); sch.recordBufferEvent("feedback:transfer")
    check("scheduler.bufferEvents", sch.events, List("supplied:3", "feedback:transfer"))
    // history 异构正例：pattern match 取回
    val history: List[Visit[_, _]] = List(
      Visit(NodeId("transfer"), List(
        TransferSucceeded(ItemGroup(List(rows(0)))),
        TransferFailed(ItemGroup(List(rows(1)))),
        TransferUncertain(ItemGroup(List(rows(2)))))),
      Visit(NodeId("verify"), List(VerifySucceeded(ItemGroup(List(rows(2)))))))
    val recovered = history.map { v =>
      v.outcomes match {
        case os: List[_] =>
          os.map {
            case o: TransferOutcome => s"transfer-${o.category}:${o.group.size}"
            case o: VerifyOutcome   => s"verify-${o.category}:${o.group.size}"
            case _                  => "unknown"
          }.mkString(",")
        case _ => "unknown"
      }
    }
    check("history.recovered", recovered,
      List("transfer-success:1,transfer-failed:1,transfer-uncertain:1", "verify-success:1"))

    // ---------- 负例探针（fail-closed 带码，与正例分开） ----------
    val dup = assembly.registry.register(
      TypedNode(NodeId("transfer"), new TransferEquipment, TransferClassifier))
    check("registry.duplicate", dup, Left("NODE_DUPLICATE:transfer"))
    check("registry.missing", assembly.registry.get(NodeId("nope")).left.map(identity),
      Left("NODE_NOT_REGISTERED:nope"))
    check("quota.duplicateRelease",
      ledger.releaseTotal("u2", 200).flatMap(_ => ledger.releaseTotal("u2", 200)),
      Left("QUOTA_DUPLICATE:release-total:u2"))
    check("wo11.countMismatch", SupplyCheck.check(3, List("u1", "u2")),
      Left("WO_COUNT_MISMATCH:expected=3:actual=2"))
    check("wo11.sliceDuplicate", SupplyCheck.check(3, List("u1", "u1", "u3")),
      Left("WO_SLICE_DUPLICATE:u1"))
    val transferNode = assembly.registry.get(NodeId("transfer")).toOption.get
    val wrong = await(transferNode.execute(
      ItemGroup[Any](List(PurchaseItem("p1", "FUND-X", 100))), _ => Future.successful(())))
    check("erased.wrongType", wrong.left.map(_.code), Left("ROUTE_TYPE_MISMATCH"))
    val noEdge = SalaryRouteFactory.transferFactory.next(
      RouteContext[SalaryItem, TransferOutcome](NodeId("verify"), Nil,
        List(TransferSucceeded(ItemGroup(List(rows.head))))))
    check("route.noEdge", noEdge.left.map(_.code), Left("ROUTE_NO_EDGE"))
    val rejected = await(new TransferEquipment().trackIn(
      ItemGroup(List(SalaryItem("u9", "lot-A", "user-9", 0)))))
    check("trackIn.reject", rejected.left.map(_.code), Left("TRACKIN_BAD_AMOUNT"))
    val smallManager = new EquipmentManager(
      new EquipmentArea("small", 2, EquipmentAreaBatchPolicy(2, 1)), 2)
    val (_, _, smallDelegate) = smallManager.registerClient(10)
    check("delegate.quotaExceeded", smallDelegate.submit(3), Left("DELEGATE_QUOTA_EXCEEDED"))
    smallDelegate.submit(2) // 填满队列后下一件拒收
    check("area.queueFull", smallManager.area.enqueue(1), Left("AREA_QUEUE_FULL"))
    check("codec.unknownType",
      assembly.codecs.decode[SalaryItem](WorkItemEnvelope("nope", 1, "x", 1)),
      Left("CODEC_UNKNOWN_TYPE:nope"))
    check("codec.wrongTargetType", assembly.codecs.decode[PurchaseItem](env),
      Left("CODEC_TYPE_MISMATCH:salary-item"))

    if (failures == 0) println("ALL PASS") else { println(s"FAILURES=$failures"); System.exit(1) }
  }
}

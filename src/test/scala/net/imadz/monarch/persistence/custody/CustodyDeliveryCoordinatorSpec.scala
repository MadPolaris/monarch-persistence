package net.imadz.monarch.persistence.custody

import akka.actor.testkit.typed.scaladsl.ScalaTestWithActorTestKit
import akka.actor.typed.ActorRef
import akka.persistence.testkit.scaladsl.EventSourcedBehaviorTestKit
import com.typesafe.config.ConfigFactory
import net.imadz.monarch.domain._
import net.imadz.monarch.persistence.controlplane.ControlPlaneCommand._
import net.imadz.monarch.persistence.controlplane._
import net.imadz.monarch.persistence.custody.CustodyDeliveryCommand._
import net.imadz.monarch.persistence.custody.CustodyPoolCommand._
import net.imadz.monarch.persistence.equipment.EquipmentHostCommand._
import net.imadz.monarch.persistence.equipment.EquipmentManagerCommand._
import net.imadz.monarch.persistence.equipment._
import net.imadz.monarch.persistence.lot.LotCommand._
import net.imadz.monarch.persistence.lot._
import net.imadz.monarch.persistence.workorder.WorkOrderCommand._
import net.imadz.monarch.persistence.workorder._
import org.scalatest.concurrent.{Eventually, ScalaFutures}
import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpecLike

import java.nio.charset.StandardCharsets.UTF_8
import java.time.Instant
import java.util.UUID
import java.util.concurrent.atomic.{AtomicBoolean, AtomicLong, AtomicReference}
import scala.concurrent.Future
import scala.concurrent.duration._

/** End-to-end runtime orchestration tests for Wave 2b4 Glue 4b1 (`W2b4-07b1` Core Coordinator & Bootstrap):
  *   - `StepRouteRegistry` F-01 single-source `RouteEdge.convert`, pass-through protection & conservation validation
  *   - `CustodyDeliverySettings` & `CustodyDeliveryPlanner` overflow-safe capacity / `BatchDispatchComparator` ranking
  *   - `CustodyDeliveryBootstrap` full-stack assembly with ZERO no-op callbacks and ZERO dead islands:
  *     1. Multi-hop direct transport (Decision -> Pass-Through -> TerminalVerifiedExit + Rotation Broadcast + Progress
  *        Anomaly)
  *     2. Draining/Busy downstream -> `AreaOutput` buffering -> Resume -> `BatchDispatchComparator` priority pull
  *     3. `GracefulStop` -> `SharedStaging` unload with unchanged `Lot` disposition -> re-dispatch pull
  */
object CustodyDeliveryCoordinatorSpec {
  final case class RuntimeFixture(
      handle: CustodyDeliveryRuntimeHandle[WholeBatchInput[String], String, String],
      areaA: AreaId,
      areaB: AreaId,
      areaC: AreaId,
      eqA: EquipmentId,
      eqB: EquipmentId,
      eqC: EquipmentId,
      areaOutPoolId: CustodyPoolId,
      sharedPoolId: CustodyPoolId
  )
}

final class CustodyDeliveryCoordinatorSpec
    extends ScalaTestWithActorTestKit(
      ConfigFactory
        .parseString("akka.actor.allow-java-serialization = off")
        .withFallback(EventSourcedBehaviorTestKit.config)
        .withFallback(ConfigFactory.parseResources("custody-reference.conf"))
        .withFallback(ConfigFactory.parseResources("equipment-reference.conf"))
        .withFallback(ConfigFactory.load())
    )
    with AnyWordSpecLike
    with Matchers
    with Eventually
    with ScalaFutures {

  override implicit val patienceConfig: PatienceConfig =
    PatienceConfig(timeout = 10.seconds, interval = 50.millis)

  private val baseEpochMs: Long = 1798600000000L
  private val codecSettings: PayloadCodecSettings =
    PayloadCodecSettings.create(4096).fold(e => fail(e.toString), identity)

  private val (signer, pubEntry) =
    JcaAsymmetricProof.generateEcdsaP256("cp-coord-spec", "k1").fold(e => fail(e.toString), identity)
  private val verifier = new KeyRingProofVerifier("cp-coord-spec", Vector(pubEntry))

  private val adminActor = ControlActorContext("op-admin-coord", ControlPlaneRole.ControlAdmin, "coord-bootstrap")
  private val opsActor = ControlActorContext("op-ops-coord", ControlPlaneRole.ControlOperator, "coord-ops")

  private val nodeA = NodeId("node-step-a")
  private val nodeB = NodeId("node-step-b")
  private val nodeC = NodeId("node-step-c")

  private val judgeAttr = JudgeAttribution(JudgeId("coord-judge"), RuleVersion("v1"), ReasonCode("COORD_CLASSIFY"))

  private final class StringPayloadCodec(override val codecTypeId: String)
      extends BoundedPayloadCodec[String](codecSettings) {
    override val currentSchemaVersion: Int = 1
    override val minReadableSchemaVersion: Int = 1
    override protected def encodePayload(value: String): Either[RejectCode, Array[Byte]] = Right(value.getBytes(UTF_8))
    override protected def decodePayload(schemaVersion: Int, bytes: Array[Byte]): Either[RejectCode, String] =
      Right(new String(bytes, UTF_8))
  }

  private final class WholeBatchPayloadCodec(override val codecTypeId: String)
      extends BoundedPayloadCodec[WholeBatchInput[String]](codecSettings) {
    override val currentSchemaVersion: Int = 1
    override val minReadableSchemaVersion: Int = 1

    override protected def encodePayload(value: WholeBatchInput[String]): Either[RejectCode, Array[Byte]] = {
      val m = value.manifest
      val wire =
        s"${value.whole}|${m.batchId.value}|${m.originalLotId.value}|${m.lotId.value}|${m.itemCount}|${m.totalAmountMinor}"
      Right(wire.getBytes(UTF_8))
    }

    override protected def decodePayload(
        schemaVersion: Int,
        bytes: Array[Byte]
    ): Either[RejectCode, WholeBatchInput[String]] = {
      val p = new String(bytes, UTF_8).split("\\|", -1)
      val m = BatchManifest(
        ProcessBatchId(p(1)),
        OriginalLotId(p(2)),
        LotId(p(3)),
        p(4).toLong,
        p(5).toLong,
        Vector.empty
      )
      Right(WholeBatchInput(p(0), m))
    }
  }

  private final class SimpleStepBehavior extends EquipmentBehavior[WholeBatchInput[String], String] {
    override val capabilities: Set[LifecycleCommandKind] = LifecycleCommandKind.all
    override def prepare(input: WholeBatchInput[String]): Future[Either[RejectCode, Unit]] =
      Future.successful(Right(()))
    override def start(
        input: WholeBatchInput[String],
        report: Report
    ): Future[Either[RejectCode, Option[ExternalTicketRef]]] =
      Future.successful(Right(Some(ExternalTicketRef(s"tkt-${input.manifest.batchId.value}"))))
    override def pause(): Future[Either[RejectCode, Unit]] = Future.successful(Right(()))
    override def resume(): Future[Either[RejectCode, Unit]] = Future.successful(Right(()))
    override def gracefulStop(): Future[Either[RejectCode, Unit]] = Future.successful(Right(()))
    override def abort(): Future[Either[RejectCode, Unit]] = Future.successful(Right(()))
    override def onPassivate(): Future[Either[RejectCode, Unit]] = Future.successful(Right(()))
    override def onRecoveryCompleted(ctx: RecoveryContext[WholeBatchInput[String]]): Future[Either[RejectCode, Unit]] =
      Future.successful(Right(()))
  }

  private def decisionClassifier(
      anomalyToken: String = "ANOMALY"
  ): Classifier[String, WholeBatchInput[String], String] =
    new Classifier[String, WholeBatchInput[String], String] {
      override val attribution: JudgeAttribution = judgeAttr
      override val declaredCategories: Set[OutcomeCategory] =
        Set(OutcomeCategory.Succeeded, OutcomeCategory.Failed, OutcomeCategory.Uncertain)
      override def classifyProgress(
          feedback: String,
          input: WholeBatchInput[String]
      ): Either[RejectCode, ProgressAssessment] =
        if (feedback == anomalyToken) Right(ProgressAssessment.FlagAnomaly(CoreRejectCodes.harmless("PROGRESS_DRIFT")))
        else Right(ProgressAssessment.Continue)
      override def classifyTerminal(
          feedback: String,
          input: WholeBatchInput[String]
      ): Either[RejectCode, Vector[Outcome[String]]] =
        if (feedback == "FAIL_TERMINAL") {
          Right(
            Vector(
              GenericOutcome(
                OutcomeCategory.Failed,
                input.manifest.itemCount,
                input.manifest.totalAmountMinor,
                feedback
              )
            )
          )
        } else {
          Right(
            Vector(
              GenericOutcome(
                OutcomeCategory.Succeeded,
                input.manifest.itemCount,
                input.manifest.totalAmountMinor,
                feedback
              )
            )
          )
        }
      override def onUncertain(reasonCode: String, input: WholeBatchInput[String]): Outcome[String] =
        GenericOutcome(OutcomeCategory.Uncertain, input.manifest.itemCount, input.manifest.totalAmountMinor, reasonCode)
    }

  private def passThroughClassifier(
      invoked: AtomicBoolean
  ): Classifier[String, WholeBatchInput[String], String] =
    new Classifier[String, WholeBatchInput[String], String] {
      override val attribution: JudgeAttribution = judgeAttr
      override val declaredCategories: Set[OutcomeCategory] =
        Set(OutcomeCategory.DefaultPassThrough, OutcomeCategory.Uncertain)
      override def classifyProgress(
          feedback: String,
          input: WholeBatchInput[String]
      ): Either[RejectCode, ProgressAssessment] = Right(ProgressAssessment.Continue)
      override def classifyTerminal(
          feedback: String,
          input: WholeBatchInput[String]
      ): Either[RejectCode, Vector[Outcome[String]]] = {
        invoked.set(true)
        Left(CoreRejectCodes.harmless("PASSTHROUGH_MUST_NOT_CLASSIFY"))
      }
      override def onUncertain(reasonCode: String, input: WholeBatchInput[String]): Outcome[String] =
        GenericOutcome(OutcomeCategory.Uncertain, input.manifest.itemCount, input.manifest.totalAmountMinor, reasonCode)
    }

  private def uid(prefix: String): String = s"$prefix-${UUID.randomUUID().toString.take(8)}"

  private def makeDeliverySettings: CustodyDeliverySettings =
    CustodyDeliverySettings
      .create(
        askTimeout = 5.seconds,
        directTransportLeaseTtl = 60.seconds,
        poolReservationLeaseTtl = 60.seconds,
        defaultGroupKey = GroupKey("grp-default"),
        defaultPriorityTier = 1L,
        transferSettings = DeliveryTransferSettings
          .create(30.seconds, 30.seconds, 2L, 50, 2)
          .fold(e => fail(e.toString), identity)
      )
      .fold(e => fail(e.toString), identity)

  private def makeControlPlaneSettings: ControlPlaneSettings =
    ControlPlaneSettings
      .create(10.seconds, 30.seconds, 5.seconds, 60.seconds, 15.minutes, 60.minutes, 2, 100, 50, 2)
      .fold(e => fail(e.toString), identity)

  private def makeHostSettings: EquipmentHostSettings =
    EquipmentHostSettings
      .create(codecSettings, 5.minutes, 5.minutes, 50.millis, 1, None, 50, 2, requireCustodyReservation = true)
      .fold(e => fail(e.toString), identity)

  private def makeManagerSettings(maxItems: Long = 200L): EquipmentManagerSettings = {
    val cap = Capacity.create(maxItems, 65536L, 100L, 10).fold(e => fail(e.toString), identity)
    EquipmentManagerSettings
      .create(cap, GroupingPolicy.WithinWorkOrder(), 1, 2.seconds, 200.millis, 50, 2)
      .fold(e => fail(e.toString), identity)
  }

  private def makePoolSettings: CustodyPoolSettings =
    CustodyPoolSettings
      .create(60.seconds, 15.minutes, 60.minutes, 50, 2)
      .fold(e => fail(e.toString), identity)

  private def makeWorkOrderSettings: WorkOrderSettings = {
    val conwip = WorkOrderConwipLimit.create(500L, Some(100000L)).fold(e => fail(e.toString), identity)
    val policy = ActivationRetentionPolicy.create(60000L).fold(e => fail(e.toString), identity)
    WorkOrderSettings.create(conwip, policy, 50, 2).fold(e => fail(e.toString), identity)
  }

  private def makeLotSettings: LotSettings = {
    val budget = EnvelopeBudget.create(65536).fold(e => fail(e.toString), identity)
    LotSettings.create(5.minutes, 64, budget, 3, 50, 2).fold(e => fail(e.toString), identity)
  }

  private def buildThreeStepRegistry(
      woId: WorkOrderId,
      origLotId: OriginalLotId,
      lotId: LotId,
      ptInvoked: AtomicBoolean,
      aId: AreaId,
      bId: AreaId,
      cId: AreaId
  ): StepRouteRegistry[WholeBatchInput[String], String, String] = {
    val inCodecA = new WholeBatchPayloadCodec("coord.a.in")
    val inCodecB = new WholeBatchPayloadCodec("coord.b.in")
    val inCodecC = new WholeBatchPayloadCodec("coord.c.in")
    val fbCodec = new StringPayloadCodec("coord.fb")
    val decCls = decisionClassifier()
    val ptCls = passThroughClassifier(ptInvoked)

    val handleA = TypedNodeHandle[WholeBatchInput[String], String](
      nodeA,
      aId,
      decCls.declaredCategories,
      inCodecA,
      isDecisionPoint = true
    )
    val handleB = TypedNodeHandle[WholeBatchInput[String], String](
      nodeB,
      bId,
      ptCls.declaredCategories,
      inCodecB,
      isDecisionPoint = false
    )
    val handleC = TypedNodeHandle[WholeBatchInput[String], String](
      nodeC,
      cId,
      decCls.declaredCategories,
      inCodecC,
      isDecisionPoint = true
    )

    val graph = StaticRouteGraph
      .compile[String](
        nodes = Vector(
          StaticRouteGraph.NodeSpec.fromHandle(handleA),
          StaticRouteGraph.NodeSpec.fromHandle(handleB),
          StaticRouteGraph.NodeSpec.fromHandle(handleC)
        ),
        bindings = Vector(
          StaticRouteGraph.EdgeBinding[String](
            nodeA,
            OutcomeCategory.Succeeded,
            RouteTarget.NextHop(
              RouteEdge(
                handleB,
                (o, nextPbId) =>
                  WholeBatchInput(
                    s"${o.payload}->B",
                    BatchManifest(nextPbId, origLotId, lotId, o.itemCount, o.amountMinor, Vector.empty)
                  )
              )
            )
          ),
          StaticRouteGraph
            .EdgeBinding[String](nodeA, OutcomeCategory.Failed, RouteTarget.TerminalExit(SettlementClass.Failed)),
          StaticRouteGraph
            .EdgeBinding[String](nodeA, OutcomeCategory.Uncertain, RouteTarget.TerminalExit(SettlementClass.Uncertain)),
          StaticRouteGraph.EdgeBinding[String](
            nodeB,
            OutcomeCategory.DefaultPassThrough,
            RouteTarget.NextHop(
              RouteEdge(
                handleC,
                (o, nextPbId) =>
                  WholeBatchInput(
                    s"${o.payload}->C",
                    BatchManifest(nextPbId, origLotId, lotId, o.itemCount, o.amountMinor, Vector.empty)
                  )
              )
            )
          ),
          StaticRouteGraph
            .EdgeBinding[String](nodeB, OutcomeCategory.Uncertain, RouteTarget.TerminalExit(SettlementClass.Uncertain)),
          StaticRouteGraph
            .EdgeBinding[String](nodeC, OutcomeCategory.Succeeded, RouteTarget.TerminalExit(SettlementClass.Succeeded)),
          StaticRouteGraph
            .EdgeBinding[String](nodeC, OutcomeCategory.Failed, RouteTarget.TerminalExit(SettlementClass.Failed)),
          StaticRouteGraph
            .EdgeBinding[String](nodeC, OutcomeCategory.Uncertain, RouteTarget.TerminalExit(SettlementClass.Uncertain))
        )
      )
      .fold(e => fail(e.toString), identity)

    val steps = Map(
      nodeA -> RuntimeStepBinding(
        nodeA,
        aId,
        new SimpleStepBehavior,
        decCls,
        inCodecA,
        fbCodec,
        isDecisionPoint = true
      ),
      nodeB -> RuntimeStepBinding(
        nodeB,
        bId,
        new SimpleStepBehavior,
        ptCls,
        inCodecB,
        fbCodec,
        isDecisionPoint = false,
        passThroughPayload = Some("PT_OK")
      ),
      nodeC -> RuntimeStepBinding(nodeC, cId, new SimpleStepBehavior, decCls, inCodecC, fbCodec, isDecisionPoint = true)
    )
    StepRouteRegistry
      .create(woId, nodeA, steps, graph, defaultNeedsPostConditioning = false)
      .fold(e => fail(e.toString), identity)
  }

  import CustodyDeliveryCoordinatorSpec.RuntimeFixture

  private def buildRuntime(
      woId: WorkOrderId,
      origLotId: OriginalLotId,
      lotId: LotId,
      clockMs: AtomicLong,
      ptInvoked: AtomicBoolean,
      observers: CustodyDeliveryObservers = CustodyDeliveryObservers.NoOp
  ): RuntimeFixture = {
    val aId = AreaId(uid("area-a"))
    val bId = AreaId(uid("area-b"))
    val cId = AreaId(uid("area-c"))
    val uA = EquipmentId(uid("unit-a"))
    val uB = EquipmentId(uid("unit-b"))
    val uC = EquipmentId(uid("unit-c"))
    val registry = buildThreeStepRegistry(woId, origLotId, lotId, ptInvoked, aId, bId, cId)
    val areaOutPoolId = CustodyPoolId(uid("pool-out-a"))
    val sharedPoolId = CustodyPoolId(uid("pool-shared"))
    val config = CustodyDeliveryBootstrapConfig(
      controlPlaneId = uid("cp-rt"),
      tokenSigner = signer,
      proofVerifier = verifier,
      controlPlaneSettings = makeControlPlaneSettings,
      registry = registry,
      areas = Vector(
        AreaBootstrapSpec(aId, nodeA, makeManagerSettings(), makeHostSettings, Vector(uA)),
        AreaBootstrapSpec(bId, nodeB, makeManagerSettings(), makeHostSettings, Vector(uB)),
        AreaBootstrapSpec(cId, nodeC, makeManagerSettings(), makeHostSettings, Vector(uC))
      ),
      pools = Vector(
        CustodyPoolBootstrapSpec(
          poolId = areaOutPoolId,
          zoneKind = CustodyZoneKind.AreaOutput,
          boundAreaId = Some(aId),
          maxBatchSlots = 4L,
          maxTotalItems = 100L,
          partitionCaps = Map(CustodyPartitionId("part-a-out") -> CustodyPartitionCap(4L, 100L)),
          slotIds = Vector(CustodySlotId("ao-1"), CustodySlotId("ao-2"), CustodySlotId("ao-3"), CustodySlotId("ao-4")),
          poolSettings = makePoolSettings
        ),
        CustodyPoolBootstrapSpec(
          poolId = sharedPoolId,
          zoneKind = CustodyZoneKind.SharedStaging,
          boundAreaId = None,
          maxBatchSlots = 6L,
          maxTotalItems = 200L,
          partitionCaps = Map(CustodyPartitionId("part-shared") -> CustodyPartitionCap(6L, 200L)),
          slotIds = Vector(
            CustodySlotId("sh-1"),
            CustodySlotId("sh-2"),
            CustodySlotId("sh-3"),
            CustodySlotId("sh-4"),
            CustodySlotId("sh-5"),
            CustodySlotId("sh-6")
          ),
          poolSettings = makePoolSettings
        )
      ),
      deliverySettings = makeDeliverySettings,
      bootstrapOperator = adminActor,
      terminalExitActor = Some(opsActor),
      observers = observers,
      autoArmPoolTimers = false,
      clock = () => Instant.ofEpochMilli(clockMs.get())
    )
    val handle = CustodyDeliveryBootstrap.start(system, config).futureValue.fold(e => fail(e.toString), identity)
    RuntimeFixture(handle, aId, bId, cId, uA, uB, uC, areaOutPoolId, sharedPoolId)
  }

  private def hostSnap(ref: ActorRef[EquipmentHostCommand[WholeBatchInput[String], String]]): EquipmentHostView = {
    val p = testKit.createTestProbe[EquipmentHostView]()
    ref ! GetHostSnapshot(p.ref)
    p.receiveMessage()
  }

  private def mgrSnap(ref: ActorRef[EquipmentManagerCommand[WholeBatchInput[String], String]]): EquipmentManagerView = {
    val p = testKit.createTestProbe[EquipmentManagerView]()
    ref ! GetManagerSnapshot(p.ref)
    p.receiveMessage()
  }

  private def poolSnap(ref: ActorRef[CustodyPoolCommand]): CustodyPoolView = {
    val p = testKit.createTestProbe[CustodyPoolView]()
    ref ! GetPoolSnapshot(p.ref)
    p.receiveMessage()
  }

  private def lotSnap(ref: ActorRef[LotCommand]): LotView = {
    val p = testKit.createTestProbe[LotView]()
    ref ! GetLotSnapshot(p.ref)
    p.receiveMessage()
  }

  private def woSnap(ref: ActorRef[WorkOrderCommand]): WorkOrderView = {
    val p = testKit.createTestProbe[WorkOrderView]()
    ref ! GetWorkOrderSnapshot(p.ref)
    p.receiveMessage()
  }

  private def cpSnap(ref: ActorRef[ControlPlaneCommand]): ControlPlaneView = {
    val p = testKit.createTestProbe[ControlPlaneView]()
    ref ! GetControlPlaneSnapshot(p.ref)
    p.receiveMessage()
  }

  private def coordSnap(
      ref: ActorRef[CustodyDeliveryCommand[WholeBatchInput[String], String, String]]
  ): CoordinatorView = {
    val p = testKit.createTestProbe[CoordinatorView]()
    ref ! GetCoordinatorSnapshot(p.ref)
    p.receiveMessage()
  }

  private def bootstrapWorkOrderAndLot(
      handle: CustodyDeliveryRuntimeHandle[WholeBatchInput[String], String, String],
      woId: WorkOrderId,
      origLotId: OriginalLotId,
      lotId: LotId,
      totalItems: Long,
      totalAmountMinor: Long,
      clockMs: AtomicLong
  ): (ActorRef[WorkOrderCommand], ActorRef[LotCommand], FencingToken) = {
    val tokP = testKit.createTestProbe[Either[RejectCode, IssueToken]]()
    handle.controlPlane ! IssueTokenCommand(
      LotTokenScope(woId, lotId, None),
      Instant.ofEpochMilli(clockMs.get()).plusSeconds(3600L),
      opsActor,
      tokP.ref
    )
    val tok = tokP.receiveMessage().fold(e => fail(e.toString), _.token)

    val woRef = handle.spawnWorkOrder(woId, makeWorkOrderSettings).futureValue.fold(e => fail(e.toString), identity)
    val woActP = testKit.createTestProbe[Either[RejectCode, WorkOrderActivationReply]]()
    woRef ! ActivateWorkOrderCommand(
      ActivationRequest(ActivationKey(uid("ak")), woId, "fp-1", None),
      totalRegisteredItems = Some(totalItems),
      totalRegisteredAmountMinor = Some(totalAmountMinor),
      replyTo = woActP.ref
    )
    woActP.receiveMessage().fold(e => fail(e.toString), _.view.phase) shouldBe "Active"

    val woMutP = testKit.createTestProbe[Either[RejectCode, WorkOrderMutationReply]]()
    woRef ! AdvanceFeederCursorCommand(
      FeederAdvanceOutcome.Dispatched(
        ProcessBatchId(uid("pb-feed")),
        FeederItemEntry("entry-1", totalItems, totalAmountMinor, 512L, FeederCursor("0001", 1L)),
        upperBoundItems = totalItems,
        upperBoundBytes = Some(512L)
      ),
      woMutP.ref
    )
    woMutP.receiveMessage().fold(e => fail(e.toString), _.view.inFlightItems) shouldBe totalItems

    val lotRef =
      handle.spawnLot(origLotId, lotId, woId, makeLotSettings, tok).futureValue.fold(e => fail(e.toString), identity)
    val lotInitP = testKit.createTestProbe[Either[RejectCode, LotMutationReply]]()
    lotRef ! InitializeLotCommand(
      lotId = lotId,
      workOrderId = woId,
      totalItems = totalItems,
      totalAmountMinor = totalAmountMinor,
      entryNodeId = nodeA,
      rootExecutionTokenId = ExecutionTokenId("et-root"),
      token = tok,
      replyTo = lotInitP.ref
    )
    lotInitP.receiveMessage().fold(e => fail(e.toString), _.view.lotPhase) shouldBe LotPhase.Active.name
    (woRef, lotRef, tok)
  }

  "CustodyDeliveryBootstrap & CustodyDeliveryCoordinator end-to-end runtime wiring" should {

    "autonomously chain Rotation Broadcast -> Outbox -> Classifier -> Lot -> RouteEdge.convert -> Direct Transport -> Pass-Through -> TerminalVerifiedExit" in {
      val clockMs = new AtomicLong(baseEpochMs)
      val ptInvoked = new AtomicBoolean(false)
      val anomalySeen = new AtomicReference[Option[RejectCode]](None)
      val woId = WorkOrderId(uid("wo-direct"))
      val origId = OriginalLotId(uid("orig-direct"))
      val lotId = LotId(uid("lot-direct"))

      val observers = CustodyDeliveryObservers(
        onProgressAnomaly = (_, _, code) => anomalySeen.set(Some(code))
      )
      val fx = buildRuntime(woId, origId, lotId, clockMs, ptInvoked, observers)
      val handle = fx.handle
      try {
        // 1. ControlPlane rotation automatically broadcasts to all 3 areas & commits gen=2!
        val rotP = testKit.createTestProbe[Either[RejectCode, UpdateAuthoritativeGeneration]]()
        handle.controlPlane ! InitiateRotationCommand(
          RotationScope.SystemScope,
          Set(fx.areaA, fx.areaB, fx.areaC),
          None,
          adminActor,
          rotP.ref
        )
        rotP.receiveMessage().fold(e => fail(e.toString), _.newGeneration) shouldBe 2L
        eventually {
          cpSnap(handle.controlPlane).authoritative.system shouldBe 2L
          cpSnap(handle.controlPlane).activeBarrier shouldBe None
          mgrSnap(handle.areaManagers(fx.areaA)).authoritativeGenerations.system shouldBe 2L
          hostSnap(handle.hosts((fx.areaC, fx.eqC))).authoritativeGenerations.system shouldBe 2L
        }

        // 2. Spawn WorkOrder + Lot & Submit entry batch -> automatically arrives Running on Host A
        val (woRef, lotRef, tok) = bootstrapWorkOrderAndLot(handle, woId, origId, lotId, 25L, 2500L, clockMs)
        val pbA = ProcessBatchId("pb-direct-hop-a")
        val inputA = WholeBatchInput("payload-a", BatchManifest(pbA, origId, lotId, 25L, 2500L, Vector.empty))
        val subP = testKit.createTestProbe[Either[RejectCode, EntryBatchSubmissionAck]]()
        handle.coordinator ! SubmitEntryBatchCommand(
          woId,
          origId,
          lotId,
          nodeA,
          pbA,
          ExecutionTokenId("et-root"),
          inputA,
          512L,
          None,
          None,
          None,
          tok,
          subP.ref
        )
        val ack = subP.receiveMessage().fold(e => fail(e.toString), identity)
        val eabA = ack.equipmentAreaBatchId.getOrElse(fail("Expected Host A to pull & start immediately"))
        hostSnap(handle.hosts((fx.areaA, fx.eqA))).executionState shouldBe EquipmentState.Running

        // 3. Progress anomaly flows through EquipmentHostCallbacks.onProgressReport -> Classifier.classifyProgress
        val repP = testKit.createTestProbe[Either[RejectCode, Unit]]()
        handle.hosts((fx.areaA, fx.eqA)) ! ReportFromEquipment(eabA, 1L, ProgressReport("ANOMALY"), repP.ref)
        repP.receiveMessage() shouldBe Right(())
        eventually {
          anomalySeen.get() shouldBe Some(CoreRejectCodes.harmless("PROGRESS_DRIFT"))
        }

        // 4. Complete Host A -> ZERO manual orchestration: flows through DeliveryTransfer -> Area B -> Host B Running!
        clockMs.addAndGet(1000L)
        handle.hosts((fx.areaA, fx.eqA)) ! ReportFromEquipment(eabA, 1L, TerminalReport("step-a-ok"), repP.ref)
        repP.receiveMessage() shouldBe Right(())

        eventually {
          hostSnap(handle.hosts((fx.areaA, fx.eqA))).occupancyPhase shouldBe OccupancyPhase.Available
          hostSnap(handle.hosts((fx.areaA, fx.eqA))).pendingOutboxIds shouldBe Vector.empty
          mgrSnap(handle.areaManagers(fx.areaA)).usedItems shouldBe 0L
          hostSnap(handle.hosts((fx.areaB, fx.eqB))).executionState shouldBe EquipmentState.Running
          hostSnap(handle.hosts((fx.areaB, fx.eqB))).activeItemCount shouldBe Some(25L)
        }

        // 5. Complete Pass-Through Host B -> NEVER invokes classifyTerminal -> flows to Host C Running!
        val viewB = hostSnap(handle.hosts((fx.areaB, fx.eqB)))
        val eabB = viewB.activeAreaBatchId.getOrElse(fail("Missing EAB on Host B"))
        clockMs.addAndGet(1000L)
        handle.hosts((fx.areaB, fx.eqB)) ! ReportFromEquipment(
          eabB,
          viewB.taskRunEpoch,
          TerminalReport("step-b-raw"),
          repP.ref
        )
        repP.receiveMessage() shouldBe Right(())

        eventually {
          ptInvoked.get() shouldBe false
          hostSnap(handle.hosts((fx.areaB, fx.eqB))).occupancyPhase shouldBe OccupancyPhase.Available
          hostSnap(handle.hosts((fx.areaC, fx.eqC))).executionState shouldBe EquipmentState.Running
          hostSnap(handle.hosts((fx.areaC, fx.eqC))).activeItemCount shouldBe Some(25L)
        }

        // 6. Complete Terminal Host C -> Lot Terminal, WO CONWIP completed, Host C TerminalVerifiedExit Available!
        val viewC = hostSnap(handle.hosts((fx.areaC, fx.eqC)))
        val eabC = viewC.activeAreaBatchId.getOrElse(fail("Missing EAB on Host C"))
        clockMs.addAndGet(1000L)
        handle.hosts((fx.areaC, fx.eqC)) ! ReportFromEquipment(
          eabC,
          viewC.taskRunEpoch,
          TerminalReport("step-c-ok"),
          repP.ref
        )
        repP.receiveMessage() shouldBe Right(())

        eventually {
          lotSnap(lotRef).lotPhase shouldBe LotPhase.Terminal.name
          lotSnap(lotRef).completedItems shouldBe 25L
          lotSnap(lotRef).completedAmountMinor shouldBe 2500L
          woSnap(woRef).completedItems shouldBe 25L
          woSnap(woRef).activeWipItems shouldBe 0L
          hostSnap(handle.hosts((fx.areaC, fx.eqC))).occupancyPhase shouldBe OccupancyPhase.Available
          hostSnap(handle.hosts((fx.areaC, fx.eqC))).pendingOutboxIds shouldBe Vector.empty
          mgrSnap(handle.areaManagers(fx.areaC)).usedItems shouldBe 0L
          coordSnap(handle.coordinator).activeBatchCount shouldBe 0
        }
      } finally handle.stop()
    }

    "buffer into AreaOutput CustodyPool when downstream Area B is Draining and pull highest priority first via BatchDispatchComparator" in {
      val clockMs = new AtomicLong(baseEpochMs)
      val ptInvoked = new AtomicBoolean(false)
      val woId = WorkOrderId(uid("wo-buf"))
      val origId = OriginalLotId(uid("orig-buf"))
      val lotId = LotId(uid("lot-buf"))

      val fx = buildRuntime(woId, origId, lotId, clockMs, ptInvoked)
      val handle = fx.handle
      val areaOutPoolId = fx.areaOutPoolId
      try {
        val (_, _, tok) = bootstrapWorkOrderAndLot(handle, woId, origId, lotId, 30L, 3000L, clockMs)

        // Drain Area B via wired EquipmentControlGateway so Area B refuses direct transport
        handle.equipmentControlGateway
          .drainArea(fx.areaB, opsActor)
          .futureValue
          .fold(e => fail(e.toString), _.maintenanceMode) shouldBe
          AreaMaintenanceMode.DrainingName

        // Submit & complete Batch 1 (priority 1, 10 items) -> automatically buffered in AreaOutput CustodyPool
        val pb1 = ProcessBatchId("pb-low-prio")
        val in1 = WholeBatchInput("low", BatchManifest(pb1, origId, lotId, 10L, 1000L, Vector.empty))
        val subP = testKit.createTestProbe[Either[RejectCode, EntryBatchSubmissionAck]]()
        handle.coordinator ! SubmitEntryBatchCommand(
          woId,
          origId,
          lotId,
          nodeA,
          pb1,
          ExecutionTokenId("et-root"),
          in1,
          256L,
          None,
          Some(1L),
          None,
          tok,
          subP.ref
        )
        val eab1 =
          subP.receiveMessage().fold(e => fail(e.toString), _.equipmentAreaBatchId.getOrElse(fail("Expected EAB 1")))
        val repP = testKit.createTestProbe[Either[RejectCode, Unit]]()
        clockMs.addAndGet(500L)
        handle.hosts((fx.areaA, fx.eqA)) ! ReportFromEquipment(eab1, 1L, TerminalReport("ok-1"), repP.ref)
        repP.receiveMessage() shouldBe Right(())

        eventually {
          poolSnap(handle.custodyPools(areaOutPoolId)).occupiedItems shouldBe 10L
          hostSnap(handle.hosts((fx.areaA, fx.eqA))).occupancyPhase shouldBe OccupancyPhase.Available
          mgrSnap(handle.areaManagers(fx.areaA)).usedItems shouldBe 0L
        }

        // Submit & complete Batch 2 (priority 9, 20 items) -> also buffered in AreaOutput CustodyPool
        val pb2 = ProcessBatchId("pb-high-prio")
        val in2 = WholeBatchInput("high", BatchManifest(pb2, origId, lotId, 20L, 2000L, Vector.empty))
        clockMs.addAndGet(500L)
        handle.coordinator ! SubmitEntryBatchCommand(
          woId,
          origId,
          lotId,
          nodeA,
          pb2,
          ExecutionTokenId("et-root"),
          in2,
          256L,
          None,
          Some(9L),
          None,
          tok,
          subP.ref
        )
        val eab2 =
          subP.receiveMessage().fold(e => fail(e.toString), _.equipmentAreaBatchId.getOrElse(fail("Expected EAB 2")))
        clockMs.addAndGet(500L)
        handle.hosts((fx.areaA, fx.eqA)) ! ReportFromEquipment(eab2, 2L, TerminalReport("ok-2"), repP.ref)
        repP.receiveMessage() shouldBe Right(())

        eventually {
          poolSnap(handle.custodyPools(areaOutPoolId)).occupiedItems shouldBe 30L
          poolSnap(handle.custodyPools(areaOutPoolId)).occupiedSlots shouldBe 2L
        }

        // Resume Area B and drain staged -> BatchDispatchComparator MUST pick priority 9 (20 items) first!
        handle.equipmentControlGateway
          .resumeArea(fx.areaB, opsActor)
          .futureValue
          .fold(e => fail(e.toString), _.maintenanceMode) shouldBe
          AreaMaintenanceMode.NormalName

        val highPrioStagedPbId = poolSnap(handle.custodyPools(areaOutPoolId)).slots.values
          .collectFirst {
            case slot if slot.slotHoldsMaterial && slot.itemCount == 20L => slot.processBatchId
          }
          .flatten
          .getOrElse(fail("Expected priority-9 (20-item) staged entry in AreaOutput"))

        val drainP = testKit.createTestProbe[Either[RejectCode, StagedDrainResult]]()
        clockMs.addAndGet(500L)
        handle.coordinator ! DrainStagedForAreaCommand(fx.areaB, drainP.ref)
        val drained = drainP.receiveMessage().fold(e => fail(e.toString), identity)
        drained.transferredBatchId shouldBe Some(highPrioStagedPbId)

        eventually {
          hostSnap(handle.hosts((fx.areaB, fx.eqB))).executionState shouldBe EquipmentState.Running
          hostSnap(handle.hosts((fx.areaB, fx.eqB))).activeItemCount shouldBe Some(20L)
          poolSnap(handle.custodyPools(areaOutPoolId)).occupiedItems shouldBe 10L
        }
      } finally handle.stop()
    }

    "unload GracefulStop into SharedStaging with unchanged Lot disposition and later re-dispatch to Area A" in {
      val clockMs = new AtomicLong(baseEpochMs)
      val ptInvoked = new AtomicBoolean(false)
      val woId = WorkOrderId(uid("wo-gstop"))
      val origId = OriginalLotId(uid("orig-gstop"))
      val lotId = LotId(uid("lot-gstop"))

      val fx = buildRuntime(woId, origId, lotId, clockMs, ptInvoked)
      val handle = fx.handle
      val sharedPoolId = fx.sharedPoolId
      try {
        val (_, lotRef, tok) = bootstrapWorkOrderAndLot(handle, woId, origId, lotId, 20L, 2000L, clockMs)
        val pb1 = ProcessBatchId("pb-gstop-1")
        val in1 = WholeBatchInput("gstop-in", BatchManifest(pb1, origId, lotId, 20L, 2000L, Vector.empty))
        val subP = testKit.createTestProbe[Either[RejectCode, EntryBatchSubmissionAck]]()
        handle.coordinator ! SubmitEntryBatchCommand(
          woId,
          origId,
          lotId,
          nodeA,
          pb1,
          ExecutionTokenId("et-root"),
          in1,
          256L,
          None,
          Some(3L),
          None,
          tok,
          subP.ref
        )
        subP.receiveMessage().fold(e => fail(e.toString), _.equipmentAreaBatchId.isDefined) shouldBe true

        // Trigger GracefulStop via wired EquipmentControlGateway
        val opsTokP = testKit.createTestProbe[Either[RejectCode, IssueToken]]()
        handle.controlPlane ! IssueTokenCommand(
          AreaOpsTokenScope(fx.areaA, "ops-graceful-stop", Set(LifecycleCommandKind.GracefulStop), 600.seconds),
          Instant.ofEpochMilli(clockMs.get()).plusSeconds(600L),
          opsActor,
          opsTokP.ref
        )
        val opsTok = opsTokP.receiveMessage().fold(e => fail(e.toString), _.token)
        clockMs.addAndGet(1000L)
        handle.equipmentControlGateway
          .executeEquipmentAction(fx.areaA, fx.eqA, EquipmentControlAction.GracefulStop, opsTok, None, opsActor)
          .futureValue
          .fold(e => fail(e.toString), _.action) shouldBe EquipmentControlAction.GracefulStop.name

        // Automatically unloaded into SharedStaging; Host A Available; Lot disposition strictly UNCHANGED (still Active & inFlight=20)!
        eventually {
          hostSnap(handle.hosts((fx.areaA, fx.eqA))).occupancyPhase shouldBe OccupancyPhase.Available
          hostSnap(handle.hosts((fx.areaA, fx.eqA))).pendingOutboxIds shouldBe Vector.empty
          mgrSnap(handle.areaManagers(fx.areaA)).usedItems shouldBe 0L
          poolSnap(handle.custodyPools(sharedPoolId)).occupiedItems shouldBe 20L
          lotSnap(lotRef).lotPhase shouldBe LotPhase.Active.name
          lotSnap(lotRef).inFlightItems shouldBe 20L
          lotSnap(lotRef).completedItems shouldBe 0L
          lotSnap(lotRef).failedItems shouldBe 0L
          coordSnap(handle.coordinator).stagedBatchIds shouldBe Vector(pb1)
        }

        // Re-dispatch from SharedStaging back onto Area A Host A via DrainStagedForAreaCommand
        val drainP = testKit.createTestProbe[Either[RejectCode, StagedDrainResult]]()
        clockMs.addAndGet(1000L)
        handle.coordinator ! DrainStagedForAreaCommand(fx.areaA, drainP.ref)
        drainP.receiveMessage().fold(e => fail(e.toString), _.transferredBatchId) shouldBe Some(pb1)

        eventually {
          poolSnap(handle.custodyPools(sharedPoolId)).occupiedItems shouldBe 0L
          hostSnap(handle.hosts((fx.areaA, fx.eqA))).executionState shouldBe EquipmentState.Running
          hostSnap(handle.hosts((fx.areaA, fx.eqA))).activeItemCount shouldBe Some(20L)
        }
      } finally handle.stop()
    }

    "settle terminal Failed outcome via TerminalVerifiedExit and release WorkOrder CONWIP & Host capacity" in {
      val clockMs = new AtomicLong(baseEpochMs)
      val ptInvoked = new AtomicBoolean(false)
      val woId = WorkOrderId(uid("wo-fail"))
      val origId = OriginalLotId(uid("orig-fail"))
      val lotId = LotId(uid("lot-fail"))

      val fx = buildRuntime(woId, origId, lotId, clockMs, ptInvoked)
      val handle = fx.handle
      try {
        val (woRef, lotRef, tok) = bootstrapWorkOrderAndLot(handle, woId, origId, lotId, 12L, 1200L, clockMs)
        val pbFail = ProcessBatchId("pb-fail-1")
        val inFail = WholeBatchInput("fail-in", BatchManifest(pbFail, origId, lotId, 12L, 1200L, Vector.empty))
        val subP = testKit.createTestProbe[Either[RejectCode, EntryBatchSubmissionAck]]()
        handle.coordinator ! SubmitEntryBatchCommand(
          woId,
          origId,
          lotId,
          nodeA,
          pbFail,
          ExecutionTokenId("et-root"),
          inFail,
          256L,
          None,
          None,
          None,
          tok,
          subP.ref
        )
        val eab =
          subP.receiveMessage().fold(e => fail(e.toString), _.equipmentAreaBatchId.getOrElse(fail("Missing EAB")))

        val repP = testKit.createTestProbe[Either[RejectCode, Unit]]()
        clockMs.addAndGet(500L)
        handle.hosts((fx.areaA, fx.eqA)) ! ReportFromEquipment(eab, 1L, TerminalReport("FAIL_TERMINAL"), repP.ref)
        repP.receiveMessage() shouldBe Right(())

        eventually {
          lotSnap(lotRef).lotPhase shouldBe LotPhase.Terminal.name
          lotSnap(lotRef).failedItems shouldBe 12L
          lotSnap(lotRef).failedAmountMinor shouldBe 1200L
          woSnap(woRef).failedItems shouldBe 12L
          woSnap(woRef).activeWipItems shouldBe 0L
          hostSnap(handle.hosts((fx.areaA, fx.eqA))).occupancyPhase shouldBe OccupancyPhase.Available
          hostSnap(handle.hosts((fx.areaA, fx.eqA))).pendingOutboxIds shouldBe Vector.empty
          mgrSnap(handle.areaManagers(fx.areaA)).usedItems shouldBe 0L
          coordSnap(handle.coordinator).activeBatchCount shouldBe 0
        }
      } finally handle.stop()
    }

    "fail closed with UnsupportedRouteFlow on deferred BreakpointParked routes and invoke onLotBatchDispatched" in {
      val clockMs = new AtomicLong(baseEpochMs)
      val ptInvoked = new AtomicBoolean(false)
      val woId = WorkOrderId(uid("wo-def-bp"))
      val origId = OriginalLotId(uid("orig-def-bp"))
      val lotId = LotId(uid("lot-def-bp"))
      val coordErrors = new java.util.concurrent.CopyOnWriteArrayList[(String, RejectCode)]()
      val dispatchedBatches = new java.util.concurrent.CopyOnWriteArrayList[ProcessBatchId]()
      val obs = CustodyDeliveryObservers(
        onLotBatchDispatched = (_, pbId, _, _, _) => { val _ = dispatchedBatches.add(pbId) },
        onCoordinationError = (c, err) => { val _ = coordErrors.add((c, err)) }
      )
      val fx = buildRuntime(woId, origId, lotId, clockMs, ptInvoked, observers = obs)
      val handle = fx.handle
      try {
        val (_, lotRef, tok) = bootstrapWorkOrderAndLot(handle, woId, origId, lotId, 10L, 1000L, clockMs)
        val bpP = testKit.createTestProbe[Either[RejectCode, BreakpointPolicy]]()
        handle.controlPlane ! UpsertBreakpointPolicyCommand(
          BreakpointRuleId("bp-def-b"),
          BreakpointScopeRequest.LotNodes(woId, Set(lotId), Set(nodeB)),
          JudgeAttribution(JudgeId("bp-ops"), RuleVersion("v1"), ReasonCode.Breakpoint),
          opsActor,
          bpP.ref
        )
        bpP.receiveMessage().fold(e => fail(e.toString), _.rules.size) shouldBe 1

        val pb1 = ProcessBatchId("pb-def-bp-1")
        val in1 = WholeBatchInput("def-bp", BatchManifest(pb1, origId, lotId, 10L, 1000L, Vector.empty))
        val subP = testKit.createTestProbe[Either[RejectCode, EntryBatchSubmissionAck]]()
        handle.coordinator ! SubmitEntryBatchCommand(
          woId,
          origId,
          lotId,
          nodeA,
          pb1,
          ExecutionTokenId("et-root"),
          in1,
          256L,
          None,
          None,
          None,
          tok,
          subP.ref
        )
        val eab =
          subP.receiveMessage().fold(e => fail(e.toString), _.equipmentAreaBatchId.getOrElse(fail("Expected EAB")))
        val repP = testKit.createTestProbe[Either[RejectCode, Unit]]()
        clockMs.addAndGet(500L)
        handle.hosts((fx.areaA, fx.eqA)) ! ReportFromEquipment(eab, 1L, TerminalReport("ok-a"), repP.ref)
        repP.receiveMessage() shouldBe Right(())

        eventually {
          dispatchedBatches.contains(pb1) shouldBe true
          val hasErr = coordErrors
            .stream()
            .anyMatch(e =>
              e._2.businessCode == s"${CustodyDeliveryRuntimeRejectCodes.UnsupportedRouteFlow}:BreakpointParked"
            )
          hasErr shouldBe true
          lotSnap(lotRef).pendingBreakpointItems shouldBe 0L
        }
      } finally handle.stop()
    }
  }
}

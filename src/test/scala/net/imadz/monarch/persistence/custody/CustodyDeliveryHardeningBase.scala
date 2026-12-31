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
import java.util.concurrent.atomic.AtomicLong
import scala.concurrent.Future
import scala.concurrent.duration._

/** Shared test harness & fixtures for `CustodyDeliveryCoordinatorHardeningSpec` and
  * `CustodyDeliveryCoordinatorReBatchHardeningSpec` so every handwritten spec stays well under 1,200 LOC
  * (`R-27`/`R-38`).
  */
private[custody] abstract class CustodyDeliveryHardeningBase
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
    PatienceConfig(timeout = 10.seconds, interval = 40.millis)

  protected val baseEpochMs: Long = 1798700000000L
  protected val codecSettings: PayloadCodecSettings =
    PayloadCodecSettings.create(4096).fold(e => fail(e.toString), identity)

  protected val (signer, pubEntry) =
    JcaAsymmetricProof.generateEcdsaP256("cp-coord-harden", "k1").fold(e => fail(e.toString), identity)
  protected val verifier = new KeyRingProofVerifier("cp-coord-harden", Vector(pubEntry))

  protected val adminActor: ControlActorContext =
    ControlActorContext("op-admin-harden", ControlPlaneRole.ControlAdmin, "harden-bootstrap")
  protected val opsActor: ControlActorContext =
    ControlActorContext("op-ops-harden", ControlPlaneRole.ControlOperator, "harden-ops")

  protected val nodeA: NodeId = NodeId("node-h-a")
  protected val nodeB: NodeId = NodeId("node-h-b")
  protected val nodeSide: NodeId = NodeId("node-h-side")
  protected val judgeAttr: JudgeAttribution =
    JudgeAttribution(JudgeId("harden-judge"), RuleVersion("v1"), ReasonCode("HARDEN_CLS"))

  protected final class StringCodec(override val codecTypeId: String)
      extends BoundedPayloadCodec[String](codecSettings) {
    override val currentSchemaVersion: Int = 1
    override val minReadableSchemaVersion: Int = 1
    override protected def encodePayload(value: String): Either[RejectCode, Array[Byte]] = Right(value.getBytes(UTF_8))
    override protected def decodePayload(schemaVersion: Int, bytes: Array[Byte]): Either[RejectCode, String] =
      Right(new String(bytes, UTF_8))
  }

  protected final class BatchCodec(override val codecTypeId: String)
      extends BoundedPayloadCodec[WholeBatchInput[String]](codecSettings) {
    override val currentSchemaVersion: Int = 1
    override val minReadableSchemaVersion: Int = 1
    override protected def encodePayload(value: WholeBatchInput[String]): Either[RejectCode, Array[Byte]] = {
      val m = value.manifest
      Right(
        s"${value.whole}|${m.batchId.value}|${m.originalLotId.value}|${m.lotId.value}|${m.itemCount}|${m.totalAmountMinor}"
          .getBytes(UTF_8)
      )
    }
    override protected def decodePayload(
        schemaVersion: Int,
        bytes: Array[Byte]
    ): Either[RejectCode, WholeBatchInput[String]] = {
      val p = new String(bytes, UTF_8).split("\\|", -1)
      Right(
        WholeBatchInput(
          p(0),
          BatchManifest(ProcessBatchId(p(1)), OriginalLotId(p(2)), LotId(p(3)), p(4).toLong, p(5).toLong, Vector.empty)
        )
      )
    }
  }

  protected final class ConfigurableStepBehavior(
      prepareFn: WholeBatchInput[String] => Either[RejectCode, Unit] = _ => Right(()),
      startFn: WholeBatchInput[String] => Either[RejectCode, Option[ExternalTicketRef]] = input =>
        Right(Some(ExternalTicketRef(s"tkt-${input.manifest.batchId.value}")))
  ) extends EquipmentBehavior[WholeBatchInput[String], String] {
    override val capabilities: Set[LifecycleCommandKind] = LifecycleCommandKind.all
    override def prepare(input: WholeBatchInput[String]): Future[Either[RejectCode, Unit]] =
      Future.successful(prepareFn(input))
    override def start(
        input: WholeBatchInput[String],
        report: Report
    ): Future[Either[RejectCode, Option[ExternalTicketRef]]] =
      Future.successful(startFn(input))
    override def pause(): Future[Either[RejectCode, Unit]] = Future.successful(Right(()))
    override def resume(): Future[Either[RejectCode, Unit]] = Future.successful(Right(()))
    override def gracefulStop(): Future[Either[RejectCode, Unit]] = Future.successful(Right(()))
    override def abort(): Future[Either[RejectCode, Unit]] = Future.successful(Right(()))
    override def onPassivate(): Future[Either[RejectCode, Unit]] = Future.successful(Right(()))
    override def onRecoveryCompleted(ctx: RecoveryContext[WholeBatchInput[String]]): Future[Either[RejectCode, Unit]] =
      Future.successful(Right(()))
  }

  protected def stdClassifier: Classifier[String, WholeBatchInput[String], String] =
    new Classifier[String, WholeBatchInput[String], String] {
      override val attribution: JudgeAttribution = judgeAttr
      override val declaredCategories: Set[OutcomeCategory] =
        Set(OutcomeCategory.Succeeded, OutcomeCategory.Failed, OutcomeCategory.Uncertain)
      override def classifyProgress(
          feedback: String,
          input: WholeBatchInput[String]
      ): Either[RejectCode, ProgressAssessment] =
        Right(ProgressAssessment.Continue)
      override def classifyTerminal(
          feedback: String,
          input: WholeBatchInput[String]
      ): Either[RejectCode, Vector[Outcome[String]]] =
        if (feedback == "UNCERTAIN") {
          Right(
            Vector(
              GenericOutcome(
                OutcomeCategory.Uncertain,
                input.manifest.itemCount,
                input.manifest.totalAmountMinor,
                "UNCERTAIN_FB"
              )
            )
          )
        } else if (feedback == "FAIL") {
          Right(
            Vector(
              GenericOutcome(
                OutcomeCategory.Failed,
                input.manifest.itemCount,
                input.manifest.totalAmountMinor,
                "FAIL_FB"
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

  protected def uid(prefix: String): String = s"$prefix-${UUID.randomUUID().toString.take(8)}"

  protected def deliverySettings(poolLeaseTtl: FiniteDuration = 60.seconds): CustodyDeliverySettings =
    CustodyDeliverySettings
      .create(
        askTimeout = 5.seconds,
        directTransportLeaseTtl = 60.seconds,
        poolReservationLeaseTtl = poolLeaseTtl,
        defaultGroupKey = GroupKey("grp-harden"),
        defaultPriorityTier = 1L,
        transferSettings =
          DeliveryTransferSettings.create(30.seconds, 30.seconds, 2L, 50, 2).fold(e => fail(e.toString), identity)
      )
      .fold(e => fail(e.toString), identity)

  protected def cpSettings: ControlPlaneSettings =
    ControlPlaneSettings
      .create(10.seconds, 30.seconds, 5.seconds, 60.seconds, 15.minutes, 60.minutes, 2, 100, 50, 2)
      .fold(e => fail(e.toString), identity)

  protected def hostSettingsWithRetry(feedbackAckRetryInterval: FiniteDuration): EquipmentHostSettings =
    EquipmentHostSettings
      .create(
        codecSettings,
        5.minutes,
        feedbackAckRetryInterval,
        50.millis,
        1,
        None,
        50,
        2,
        requireCustodyReservation = true
      )
      .fold(e => fail(e.toString), identity)

  protected def hostSettings: EquipmentHostSettings = hostSettingsWithRetry(5.minutes)

  protected def mgrSettings(maxRedispatches: Int = 1): EquipmentManagerSettings = {
    val cap = Capacity.create(300L, 65536L, 100L, 10).fold(e => fail(e.toString), identity)
    EquipmentManagerSettings
      .create(cap, GroupingPolicy.WithinWorkOrder(), maxRedispatches, 2.seconds, 200.millis, 50, 2)
      .fold(e => fail(e.toString), identity)
  }

  protected def poolSettings(leaseTtl: FiniteDuration = 60.seconds): CustodyPoolSettings =
    CustodyPoolSettings.create(leaseTtl, 15.minutes, 60.minutes, 50, 2).fold(e => fail(e.toString), identity)

  protected def woSettings: WorkOrderSettings = {
    val conwip = WorkOrderConwipLimit.create(500L, Some(100000L)).fold(e => fail(e.toString), identity)
    val policy = ActivationRetentionPolicy.create(60000L).fold(e => fail(e.toString), identity)
    WorkOrderSettings.create(conwip, policy, 50, 2).fold(e => fail(e.toString), identity)
  }

  protected def lotSettings: LotSettings = {
    val budget = EnvelopeBudget.create(65536).fold(e => fail(e.toString), identity)
    LotSettings.create(5.minutes, 64, budget, 3, 50, 2).fold(e => fail(e.toString), identity)
  }

  protected def hostSnap(ref: ActorRef[EquipmentHostCommand[WholeBatchInput[String], String]]): EquipmentHostView = {
    val p = testKit.createTestProbe[EquipmentHostView]()
    ref ! GetHostSnapshot(p.ref)
    p.receiveMessage()
  }

  protected def mgrSnap(
      ref: ActorRef[EquipmentManagerCommand[WholeBatchInput[String], String]]
  ): EquipmentManagerView = {
    val p = testKit.createTestProbe[EquipmentManagerView]()
    ref ! GetManagerSnapshot(p.ref)
    p.receiveMessage()
  }

  protected def poolSnap(ref: ActorRef[CustodyPoolCommand]): CustodyPoolView = {
    val p = testKit.createTestProbe[CustodyPoolView]()
    ref ! GetPoolSnapshot(p.ref)
    p.receiveMessage()
  }

  protected def lotSnap(ref: ActorRef[LotCommand]): LotView = {
    val p = testKit.createTestProbe[LotView]()
    ref ! GetLotSnapshot(p.ref)
    p.receiveMessage()
  }

  protected def woSnap(ref: ActorRef[WorkOrderCommand]): WorkOrderView = {
    val p = testKit.createTestProbe[WorkOrderView]()
    ref ! GetWorkOrderSnapshot(p.ref)
    p.receiveMessage()
  }

  protected def coordSnap(
      ref: ActorRef[CustodyDeliveryCommand[WholeBatchInput[String], String, String]]
  ): CoordinatorView = {
    val p = testKit.createTestProbe[CoordinatorView]()
    ref ! GetCoordinatorSnapshot(p.ref)
    p.receiveMessage()
  }

  protected def cpSnap(ref: ActorRef[ControlPlaneCommand]): ControlPlaneView = {
    val p = testKit.createTestProbe[ControlPlaneView]()
    ref ! GetControlPlaneSnapshot(p.ref)
    p.receiveMessage()
  }

  protected def stageViaGracefulStop(
      handle: CustodyDeliveryRuntimeHandle[WholeBatchInput[String], String, String],
      areaId: AreaId,
      eqId: EquipmentId,
      sharedPoolId: CustodyPoolId,
      pbId: ProcessBatchId,
      woId: WorkOrderId,
      origId: OriginalLotId,
      lotId: LotId,
      items: Long,
      amount: Long,
      tok: FencingToken,
      clockMs: AtomicLong
  ): CustodySlotSnapshot = {
    val input = WholeBatchInput(s"stage-${pbId.value}", BatchManifest(pbId, origId, lotId, items, amount, Vector.empty))
    val subP = testKit.createTestProbe[Either[RejectCode, EntryBatchSubmissionAck]]()
    handle.coordinator ! SubmitEntryBatchCommand(
      woId,
      origId,
      lotId,
      nodeA,
      pbId,
      ExecutionTokenId("et-root"),
      input,
      256L,
      None,
      None,
      None,
      tok,
      subP.ref
    )
    subP.receiveMessage().fold(e => fail(e.toString), _.equipmentAreaBatchId) should not be None

    val opsTokP = testKit.createTestProbe[Either[RejectCode, IssueToken]]()
    handle.controlPlane ! IssueTokenCommand(
      AreaOpsTokenScope(areaId, "ops-gs-conc", Set(LifecycleCommandKind.GracefulStop), 600.seconds),
      Instant.ofEpochMilli(clockMs.get()).plusSeconds(600L),
      opsActor,
      opsTokP.ref
    )
    val opsTok = opsTokP.receiveMessage().fold(e => fail(e.toString), _.token)
    handle.equipmentControlGateway
      .executeEquipmentAction(areaId, eqId, EquipmentControlAction.GracefulStop, opsTok, None, opsActor)
      .futureValue
      .fold(e => fail(e.toString), _.action) shouldBe EquipmentControlAction.GracefulStop.name

    eventually {
      val slotOpt = poolSnap(handle.custodyPools(sharedPoolId)).slots.values
        .find(s => s.slotState == CustodySlotStateNames.Occupied && s.processBatchId.contains(pbId))
      slotOpt should not be None
    }
    poolSnap(handle.custodyPools(sharedPoolId)).slots.values
      .find(s => s.slotState == CustodySlotStateNames.Occupied && s.processBatchId.contains(pbId))
      .getOrElse(fail(s"Expected staged slot for ${pbId.value}"))
  }

  protected def bootstrapWoAndLot(
      handle: CustodyDeliveryRuntimeHandle[WholeBatchInput[String], String, String],
      woId: WorkOrderId,
      origId: OriginalLotId,
      lotId: LotId,
      totalItems: Long,
      totalAmount: Long,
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

    val woRef = handle.spawnWorkOrder(woId, woSettings).futureValue.fold(e => fail(e.toString), identity)
    val woActP = testKit.createTestProbe[Either[RejectCode, WorkOrderActivationReply]]()
    woRef ! ActivateWorkOrderCommand(
      ActivationRequest(ActivationKey(uid("ak")), woId, "fp-h", None),
      totalRegisteredItems = Some(totalItems),
      totalRegisteredAmountMinor = Some(totalAmount),
      replyTo = woActP.ref
    )
    woActP.receiveMessage().fold(e => fail(e.toString), _.view.phase) shouldBe "Active"

    val woMutP = testKit.createTestProbe[Either[RejectCode, WorkOrderMutationReply]]()
    woRef ! AdvanceFeederCursorCommand(
      FeederAdvanceOutcome.Dispatched(
        ProcessBatchId(uid("pb-f")),
        FeederItemEntry("e-1", totalItems, totalAmount, 512L, FeederCursor("0001", 1L)),
        totalItems,
        Some(512L)
      ),
      woMutP.ref
    )
    woMutP.receiveMessage().fold(e => fail(e.toString), _.view.inFlightItems) shouldBe totalItems

    val lotRef =
      handle.spawnLot(origId, lotId, woId, lotSettings, tok).futureValue.fold(e => fail(e.toString), identity)
    val lotInitP = testKit.createTestProbe[Either[RejectCode, LotMutationReply]]()
    lotRef ! InitializeLotCommand(
      lotId,
      woId,
      totalItems,
      totalAmount,
      nodeA,
      ExecutionTokenId("et-root"),
      tok,
      replyTo = lotInitP.ref
    )
    lotInitP.receiveMessage().fold(e => fail(e.toString), _.view.lotPhase) shouldBe LotPhase.Active.name
    (woRef, lotRef, tok)
  }

  protected def buildTwoAreaRegistry(
      woId: WorkOrderId,
      origId: OriginalLotId,
      lotId: LotId,
      aId: AreaId,
      bId: AreaId,
      behaviorA: EquipmentBehavior[WholeBatchInput[String], String] = new ConfigurableStepBehavior(),
      behaviorB: EquipmentBehavior[WholeBatchInput[String], String] = new ConfigurableStepBehavior()
  ): StepRouteRegistry[WholeBatchInput[String], String, String] = {
    val inA = new BatchCodec("h.a.in")
    val inB = new BatchCodec("h.b.in")
    val fb = new StringCodec("h.fb")
    val cls = stdClassifier
    val hA =
      TypedNodeHandle[WholeBatchInput[String], String](nodeA, aId, cls.declaredCategories, inA, isDecisionPoint = true)
    val hB =
      TypedNodeHandle[WholeBatchInput[String], String](nodeB, bId, cls.declaredCategories, inB, isDecisionPoint = true)
    val graph = StaticRouteGraph
      .compile[String](
        Vector(StaticRouteGraph.NodeSpec.fromHandle(hA), StaticRouteGraph.NodeSpec.fromHandle(hB)),
        Vector(
          StaticRouteGraph.EdgeBinding[String](
            nodeA,
            OutcomeCategory.Succeeded,
            RouteTarget.NextHop(
              RouteEdge(
                hB,
                (o, nextPb) =>
                  WholeBatchInput(
                    s"${o.payload}->B",
                    BatchManifest(nextPb, origId, lotId, o.itemCount, o.amountMinor, Vector.empty)
                  )
              )
            )
          ),
          StaticRouteGraph
            .EdgeBinding[String](nodeA, OutcomeCategory.Failed, RouteTarget.TerminalExit(SettlementClass.Failed)),
          StaticRouteGraph
            .EdgeBinding[String](nodeA, OutcomeCategory.Uncertain, RouteTarget.TerminalExit(SettlementClass.Uncertain)),
          StaticRouteGraph
            .EdgeBinding[String](nodeB, OutcomeCategory.Succeeded, RouteTarget.TerminalExit(SettlementClass.Succeeded)),
          StaticRouteGraph
            .EdgeBinding[String](nodeB, OutcomeCategory.Failed, RouteTarget.TerminalExit(SettlementClass.Failed)),
          StaticRouteGraph
            .EdgeBinding[String](nodeB, OutcomeCategory.Uncertain, RouteTarget.TerminalExit(SettlementClass.Uncertain))
        )
      )
      .fold(e => fail(e.toString), identity)
    val steps = Map(
      nodeA -> RuntimeStepBinding(nodeA, aId, behaviorA, cls, inA, fb, isDecisionPoint = true),
      nodeB -> RuntimeStepBinding(nodeB, bId, behaviorB, cls, inB, fb, isDecisionPoint = true)
    )
    StepRouteRegistry
      .create(woId, nodeA, steps, graph, defaultNeedsPostConditioning = false)
      .fold(e => fail(e.toString), identity)
  }

  protected def buildRuntime(
      woId: WorkOrderId,
      origId: OriginalLotId,
      lotId: LotId,
      clockMs: AtomicLong,
      aId: AreaId,
      bId: AreaId,
      eqsA: Vector[EquipmentId],
      eqsB: Vector[EquipmentId],
      registry: StepRouteRegistry[WholeBatchInput[String], String, String],
      observers: CustodyDeliveryObservers = CustodyDeliveryObservers.NoOp,
      autoArmPoolTimers: Boolean = false,
      poolLeaseTtl: FiniteDuration = 60.seconds,
      feedbackAckRetryInterval: FiniteDuration = 5.minutes
  ): (CustodyDeliveryRuntimeHandle[WholeBatchInput[String], String, String], CustodyPoolId, CustodyPoolId) = {
    val areaOutId = CustodyPoolId(uid("p-out"))
    val sharedId = CustodyPoolId(uid("p-shared"))
    val hSettings = hostSettingsWithRetry(feedbackAckRetryInterval)
    val config = CustodyDeliveryBootstrapConfig(
      controlPlaneId = uid("cp-h"),
      tokenSigner = signer,
      proofVerifier = verifier,
      controlPlaneSettings = cpSettings,
      registry = registry,
      areas = Vector(
        AreaBootstrapSpec(aId, nodeA, mgrSettings(), hSettings, eqsA),
        AreaBootstrapSpec(bId, nodeB, mgrSettings(), hSettings, eqsB)
      ),
      pools = Vector(
        CustodyPoolBootstrapSpec(
          areaOutId,
          CustodyZoneKind.AreaOutput,
          Some(aId),
          4L,
          100L,
          Map(CustodyPartitionId("pa") -> CustodyPartitionCap(4L, 100L)),
          Vector(CustodySlotId("ao-1"), CustodySlotId("ao-2"), CustodySlotId("ao-3"), CustodySlotId("ao-4")),
          poolSettings(poolLeaseTtl)
        ),
        CustodyPoolBootstrapSpec(
          sharedId,
          CustodyZoneKind.SharedStaging,
          None,
          6L,
          200L,
          Map(CustodyPartitionId("ps") -> CustodyPartitionCap(6L, 200L)),
          Vector(
            CustodySlotId("sh-1"),
            CustodySlotId("sh-2"),
            CustodySlotId("sh-3"),
            CustodySlotId("sh-4"),
            CustodySlotId("sh-5"),
            CustodySlotId("sh-6")
          ),
          poolSettings(poolLeaseTtl)
        )
      ),
      deliverySettings = deliverySettings(poolLeaseTtl),
      bootstrapOperator = adminActor,
      terminalExitActor = Some(opsActor),
      observers = observers,
      autoArmPoolTimers = autoArmPoolTimers,
      clock = () => Instant.ofEpochMilli(clockMs.get())
    )
    val handle = CustodyDeliveryBootstrap.start(system, config).futureValue.fold(e => fail(e.toString), identity)
    (handle, areaOutId, sharedId)
  }
}

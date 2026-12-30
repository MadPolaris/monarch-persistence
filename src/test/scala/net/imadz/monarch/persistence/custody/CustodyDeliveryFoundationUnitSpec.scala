package net.imadz.monarch.persistence.custody

import akka.actor.testkit.typed.scaladsl.ScalaTestWithActorTestKit
import akka.persistence.testkit.scaladsl.EventSourcedBehaviorTestKit
import com.typesafe.config.ConfigFactory
import net.imadz.monarch.domain._
import net.imadz.monarch.facade.{PipelineFlowFacade, PipelineSlicingStrategy}
import net.imadz.monarch.persistence.equipment._
import org.scalatest.concurrent.ScalaFutures
import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpecLike

import java.nio.charset.StandardCharsets.UTF_8
import java.time.Instant
import java.util.concurrent.atomic.AtomicBoolean
import scala.concurrent.Future
import scala.concurrent.duration._

/** Focused unit and single-field perturbation tests for Wave 2b4 Slice 7a foundation: `StepRouteRegistry` and
  * `CustodyDeliveryPlanner` (`R-14`, `R-17`, `R-26`, `R-34`).
  */
final class CustodyDeliveryFoundationUnitSpec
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
    with ScalaFutures {

  override implicit val patienceConfig: PatienceConfig =
    PatienceConfig(timeout = 10.seconds, interval = 50.millis)

  private val baseEpochMs: Long = 1798600000000L
  private val codecSettings: PayloadCodecSettings =
    PayloadCodecSettings.create(4096).fold(e => fail(e.toString), identity)

  private val (_, pubEntry) =
    JcaAsymmetricProof.generateEcdsaP256("cp-found-unit", "k1").fold(e => fail(e.toString), identity)
  private val verifier = new KeyRingProofVerifier("cp-found-unit", Vector(pubEntry))

  private val nodeA = NodeId("node-unit-a")
  private val nodeB = NodeId("node-unit-b")
  private val areaA = AreaId("area-unit-a")
  private val areaB = AreaId("area-unit-b")
  private val eqA = EquipmentId("unit-a-1")
  private val judgeAttr = JudgeAttribution(JudgeId("unit-judge"), RuleVersion("v1"), ReasonCode("UNIT_CLASSIFY"))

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
      Future.successful(Right(None))
    override def pause(): Future[Either[RejectCode, Unit]] = Future.successful(Right(()))
    override def resume(): Future[Either[RejectCode, Unit]] = Future.successful(Right(()))
    override def gracefulStop(): Future[Either[RejectCode, Unit]] = Future.successful(Right(()))
    override def abort(): Future[Either[RejectCode, Unit]] = Future.successful(Right(()))
    override def onPassivate(): Future[Either[RejectCode, Unit]] = Future.successful(Right(()))
    override def onRecoveryCompleted(ctx: RecoveryContext[WholeBatchInput[String]]): Future[Either[RejectCode, Unit]] =
      Future.successful(Right(()))
  }

  private def decisionClassifier: Classifier[String, WholeBatchInput[String], String] =
    new Classifier[String, WholeBatchInput[String], String] {
      override val attribution: JudgeAttribution = judgeAttr
      override val declaredCategories: Set[OutcomeCategory] =
        Set(OutcomeCategory.Succeeded, OutcomeCategory.Failed, OutcomeCategory.Uncertain)
      override def classifyProgress(
          feedback: String,
          input: WholeBatchInput[String]
      ): Either[RejectCode, ProgressAssessment] =
        if (feedback == "ANOMALY") Right(ProgressAssessment.FlagAnomaly(CoreRejectCodes.harmless("PROGRESS_DRIFT")))
        else Right(ProgressAssessment.Continue)
      override def classifyTerminal(
          feedback: String,
          input: WholeBatchInput[String]
      ): Either[RejectCode, Vector[Outcome[String]]] =
        if (feedback == "BAD_SUM") {
          Right(
            Vector(
              GenericOutcome(
                OutcomeCategory.Succeeded,
                input.manifest.itemCount + 1L,
                input.manifest.totalAmountMinor,
                feedback
              )
            )
          )
        } else if (feedback == "EMPTY_OUT") {
          Right(Vector.empty)
        } else if (feedback == "OVERFLOW_SUM") {
          Right(
            Vector(
              GenericOutcome(OutcomeCategory.Succeeded, Long.MaxValue, 0L, feedback),
              GenericOutcome(OutcomeCategory.Succeeded, 1L, 0L, feedback)
            )
          )
        } else if (feedback == "OVERFLOW_AMT") {
          Right(
            Vector(
              GenericOutcome(OutcomeCategory.Succeeded, 1L, Long.MaxValue, feedback),
              GenericOutcome(OutcomeCategory.Succeeded, 1L, 1L, feedback)
            )
          )
        } else if (feedback == "NEG_AMT") {
          Right(Vector(GenericOutcome(OutcomeCategory.Succeeded, input.manifest.itemCount, -1L, feedback)))
        } else if (feedback == "ZERO_ITEMS") {
          Right(Vector(GenericOutcome(OutcomeCategory.Succeeded, 0L, input.manifest.totalAmountMinor, feedback)))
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

  private def passThroughClassifier(invoked: AtomicBoolean): Classifier[String, WholeBatchInput[String], String] =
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

  private def buildTwoStepRegistry(
      woId: WorkOrderId,
      origLotId: OriginalLotId,
      lotId: LotId,
      ptInvoked: AtomicBoolean
  ): StepRouteRegistry[WholeBatchInput[String], String, String] = {
    val inCodecA = new WholeBatchPayloadCodec("unit.a.in")
    val inCodecB = new WholeBatchPayloadCodec("unit.b.in")
    val fbCodec = new StringPayloadCodec("unit.fb")
    val decCls = decisionClassifier
    val ptCls = passThroughClassifier(ptInvoked)
    val handleA = TypedNodeHandle[WholeBatchInput[String], String](
      nodeA,
      areaA,
      decCls.declaredCategories,
      inCodecA,
      isDecisionPoint = true
    )
    val handleB = TypedNodeHandle[WholeBatchInput[String], String](
      nodeB,
      areaB,
      ptCls.declaredCategories,
      inCodecB,
      isDecisionPoint = false
    )
    val graph = StaticRouteGraph
      .compile[String](
        nodes = Vector(StaticRouteGraph.NodeSpec.fromHandle(handleA), StaticRouteGraph.NodeSpec.fromHandle(handleB)),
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
            RouteTarget.TerminalExit(SettlementClass.Succeeded)
          ),
          StaticRouteGraph
            .EdgeBinding[String](nodeB, OutcomeCategory.Uncertain, RouteTarget.TerminalExit(SettlementClass.Uncertain))
        )
      )
      .fold(e => fail(e.toString), identity)

    val steps = Map(
      nodeA -> RuntimeStepBinding(
        nodeA,
        areaA,
        new SimpleStepBehavior,
        decCls,
        inCodecA,
        fbCodec,
        isDecisionPoint = true
      ),
      nodeB -> RuntimeStepBinding(
        nodeB,
        areaB,
        new SimpleStepBehavior,
        ptCls,
        inCodecB,
        fbCodec,
        isDecisionPoint = false,
        passThroughPayload = Some("PT_OK")
      )
    )
    StepRouteRegistry
      .create(woId, nodeA, steps, graph, defaultNeedsPostConditioning = false)
      .fold(e => fail(e.toString), identity)
  }

  "StepRouteRegistry and CustodyDeliveryPlanner foundation" should {

    "enforce fail-closed validation on StepRouteRegistry creation, fromAssembledWorkOrder, and conservation" in {
      val ptInvoked = new AtomicBoolean(false)
      val woId = WorkOrderId("wo-unit-1")
      val origId = OriginalLotId("orig-unit-1")
      val lotId = LotId("lot-unit-1")
      val reg = buildTwoStepRegistry(woId, origId, lotId, ptInvoked)

      StepRouteRegistry.create(WorkOrderId("  "), nodeA, reg.steps, reg.routeFactory, false) shouldBe
        Left(CoreRejectCodes.harmless(StepRouteRejectCodes.InvalidWorkOrderId))
      StepRouteRegistry.create(woId, NodeId("  "), reg.steps, reg.routeFactory, false) shouldBe
        Left(CoreRejectCodes.harmless(StepRouteRejectCodes.InvalidEntryNode))
      StepRouteRegistry.create(woId, nodeA, Map.empty, reg.routeFactory, false) shouldBe
        Left(CoreRejectCodes.harmless(StepRouteRejectCodes.EmptySteps))
      StepRouteRegistry.create(woId, NodeId("node-absent"), reg.steps, reg.routeFactory, false) shouldBe
        Left(CoreRejectCodes.harmless(StepRouteRejectCodes.EntryNodeMissing))
      StepRouteRegistry.create(
        woId,
        nodeA,
        reg.steps.updated(nodeB, reg.steps(nodeB).copy(passThroughPayload = None)),
        reg.routeFactory,
        false
      ) shouldBe Left(CoreRejectCodes.harmless(s"${StepRouteRejectCodes.PassThroughPayloadMissing}:${nodeB.value}"))
      StepRouteRegistry.create(
        woId,
        nodeA,
        reg.steps.updated(nodeB, reg.steps(nodeB).copy(nodeId = NodeId("node-mismatch"))),
        reg.routeFactory,
        false
      ) shouldBe Left(CoreRejectCodes.harmless(StepRouteRejectCodes.StepNodeKeyMismatch))
      StepRouteRegistry.create(
        woId,
        nodeA,
        reg.steps.updated(NodeId("   "), reg.steps(nodeB).copy(nodeId = NodeId("   "))),
        reg.routeFactory,
        false
      ) shouldBe Left(CoreRejectCodes.harmless(StepRouteRejectCodes.StepNodeKeyMismatch))
      StepRouteRegistry.create(
        woId,
        nodeA,
        reg.steps.updated(nodeB, reg.steps(nodeB).copy(areaId = AreaId("   "))),
        reg.routeFactory,
        false
      ) shouldBe Left(CoreRejectCodes.harmless(StepRouteRejectCodes.InvalidAreaId))

      val pbId = ProcessBatchId("pb-cls-1")
      val input = WholeBatchInput("in-1", BatchManifest(pbId, origId, lotId, 10L, 1000L, Vector.empty))
      val fbCodec = new StringPayloadCodec("unit.fb")
      val envMissingRaw = HostFeedbackEnvelope(
        FeedbackId("fb-1"),
        eqA,
        areaA,
        EquipmentAreaBatchId("eab-1"),
        pbId,
        woId,
        lotId,
        nodeA,
        1L,
        HostCompletionKind.TerminalReport,
        rawFeedback = None,
        uncertainReason = None,
        completedAtMillis = baseEpochMs
      )
      // Decision-point happy path + UncertainFault non-blank trim + sumOutcomeTotals edge cases
      val okFb = fbCodec.encode("DECISION_OK").fold(e => fail(e.toString), identity)
      reg.classifyEnvelope(envMissingRaw.copy(rawFeedback = Some(okFb)), input) shouldBe Right(
        ClassifiedFeedback.ConservedOutcomes(
          Vector(GenericOutcome(OutcomeCategory.Succeeded, 10L, 1000L, "DECISION_OK")),
          isDecisionPoint = true
        )
      )
      reg.classifyEnvelope(
        envMissingRaw
          .copy(completionKind = HostCompletionKind.UncertainFault, uncertainReason = Some("  SENSOR_DRIFT  ")),
        input
      ) shouldBe Right(
        ClassifiedFeedback.ConservedOutcomes(
          Vector(GenericOutcome(OutcomeCategory.Uncertain, 10L, 1000L, "SENSOR_DRIFT")),
          isDecisionPoint = true
        )
      )
      reg.classifyEnvelope(envMissingRaw, input) shouldBe Left(
        CoreRejectCodes.harmless(StepRouteRejectCodes.MissingRawFeedback)
      )
      Vector("BAD_SUM", "OVERFLOW_SUM", "OVERFLOW_AMT", "NEG_AMT", "ZERO_ITEMS").foreach { badFb =>
        reg.classifyEnvelope(
          envMissingRaw.copy(rawFeedback = Some(fbCodec.encode(badFb).fold(e => fail(e.toString), identity))),
          input
        ) shouldBe Left(CoreRejectCodes.harmless(StepRouteRejectCodes.OutcomeConservationMismatch))
      }
      reg.classifyEnvelope(
        envMissingRaw.copy(rawFeedback = Some(fbCodec.encode("EMPTY_OUT").fold(e => fail(e.toString), identity))),
        input
      ) shouldBe Left(CoreRejectCodes.harmless(StepRouteRejectCodes.EmptyOutcomes))
      // Envelope identity & manifest single-field perturbation table (including GracefulStopped)
      val envIdPerturbations = Vector(
        (envMissingRaw.copy(workOrderId = WorkOrderId("wo-other")), input),
        (envMissingRaw.copy(areaId = areaB), input),
        (envMissingRaw.copy(feedbackId = FeedbackId("   ")), input),
        (envMissingRaw.copy(equipmentId = EquipmentId("   ")), input),
        (envMissingRaw.copy(equipmentAreaBatchId = EquipmentAreaBatchId("   ")), input),
        (envMissingRaw.copy(taskRunEpoch = 0L), input),
        (envMissingRaw.copy(taskRunEpoch = -1L), input),
        (envMissingRaw.copy(completedAtMillis = -1L), input),
        (envMissingRaw.copy(processBatchId = ProcessBatchId("pb-other")), input),
        (envMissingRaw.copy(lotId = LotId("lot-other")), input),
        (
          envMissingRaw.copy(processBatchId = ProcessBatchId("   ")),
          input.copy(manifest = input.manifest.copy(batchId = ProcessBatchId("   ")))
        ),
        (
          envMissingRaw.copy(lotId = LotId("   ")),
          input.copy(manifest = input.manifest.copy(lotId = LotId("   ")))
        ),
        (envMissingRaw, input.copy(manifest = input.manifest.copy(originalLotId = OriginalLotId("   "))))
      )
      envIdPerturbations.foreach { case (badEnv, badIn) =>
        reg.classifyEnvelope(badEnv.copy(completionKind = HostCompletionKind.GracefulStopped), badIn) shouldBe
          Left(CoreRejectCodes.harmless(StepRouteRejectCodes.EnvelopeIdentityMismatch))
      }
      // Valid boundary completedAtMillis = 0L
      reg.classifyEnvelope(
        envMissingRaw.copy(completionKind = HostCompletionKind.GracefulStopped, completedAtMillis = 0L),
        input
      ) shouldBe Right(ClassifiedFeedback.GracefulStopHold)
      reg.classifyEnvelope(
        envMissingRaw.copy(completionKind = HostCompletionKind.GracefulStopped),
        input.copy(manifest = input.manifest.copy(itemCount = 0L))
      ) shouldBe Left(CoreRejectCodes.harmless(StepRouteRejectCodes.InvalidInputManifest))
      reg.classifyEnvelope(
        envMissingRaw.copy(completionKind = HostCompletionKind.GracefulStopped),
        input.copy(manifest = input.manifest.copy(totalAmountMinor = -1L))
      ) shouldBe Left(CoreRejectCodes.harmless(StepRouteRejectCodes.InvalidInputManifest))
      reg.classifyEnvelope(
        envMissingRaw.copy(completionKind = HostCompletionKind.Aborted, uncertainReason = Some("  ")),
        input
      ) shouldBe Right(
        ClassifiedFeedback.ConservedOutcomes(
          Vector(GenericOutcome(OutcomeCategory.Uncertain, 10L, 1000L, StepRouteRejectCodes.UnspecifiedFaultReason)),
          isDecisionPoint = true
        )
      )
      reg.classifyEnvelope(
        envMissingRaw.copy(completionKind = HostCompletionKind.GracefulStopped),
        input
      ) shouldBe Right(ClassifiedFeedback.GracefulStopHold)
      reg.classifyEnvelope(envMissingRaw.copy(nodeId = nodeB, areaId = areaB), input) shouldBe Right(
        ClassifiedFeedback.ConservedOutcomes(
          Vector(GenericOutcome(OutcomeCategory.DefaultPassThrough, 10L, 1000L, "PT_OK")),
          isDecisionPoint = false
        )
      )
      ptInvoked.get() shouldBe false

      // Assemble directly via PipelineFlowFacade -> StepRouteRegistry.fromAssembledWorkOrder
      val cap = Capacity.create(100L, 4096L, 50L, 4).fold(e => fail(e.toString), identity)
      val conwip = WorkOrderConwipLimit.create(100L, Some(4096L)).fold(e => fail(e.toString), identity)
      val policy = ActivationRetentionPolicy.create(60000L).fold(e => fail(e.toString), identity)
      val sliceStrat = PipelineSlicingStrategy.PreSliceToAreaBatch.create(50L).fold(e => fail(e.toString), identity)
      val pipeBehavior = new PipelineFlowFacade.PipelineStepBehavior[WholeBatchInput[String], String] {
        override def start(
            in: WholeBatchInput[String],
            report: Report
        ): Future[Either[RejectCode, Option[ExternalTicketRef]]] =
          Future.successful(Right(None))
        override def onRecoveryCompleted(
            ctx: RecoveryContext[WholeBatchInput[String]]
        ): Future[Either[RejectCode, Unit]] =
          Future.successful(Right(()))
      }
      val assembled = PipelineFlowFacade
        .assembleWorkOrder(
          PipelineFlowFacade.PipelineWorkOrderSpec(
            workOrderId = woId,
            entryNode = nodeA,
            conwipLimit = conwip,
            areas = Vector(PipelineFlowFacade.PipelineAreaConfig(areaA, cap)),
            steps = Vector(
              PipelineFlowFacade.PipelineStepSpec(
                nodeA,
                areaA,
                Some(pipeBehavior),
                Some(decisionClassifier),
                Some(new WholeBatchPayloadCodec("pipe.in")),
                isDecisionPoint = true
              )
            ),
            edges = Vector(
              StaticRouteGraph.EdgeBinding[String](
                nodeA,
                OutcomeCategory.Succeeded,
                RouteTarget.TerminalExit(SettlementClass.Succeeded)
              ),
              StaticRouteGraph
                .EdgeBinding[String](nodeA, OutcomeCategory.Failed, RouteTarget.TerminalExit(SettlementClass.Failed)),
              StaticRouteGraph.EdgeBinding[String](
                nodeA,
                OutcomeCategory.Uncertain,
                RouteTarget.TerminalExit(SettlementClass.Uncertain)
              )
            ),
            verifier = verifier,
            activationPolicy = policy,
            slicingStrategy = sliceStrat,
            defaultNeedsPostConditioning = false
          )
        )
        .fold(e => fail(e.toString), identity)

      val fromAssembled = StepRouteRegistry
        .fromAssembledWorkOrder(assembled, Map(nodeA -> fbCodec))
        .fold(e => fail(e.toString), identity)
      fromAssembled.areaIds shouldBe Set(areaA)
      fromAssembled.workOrderId shouldBe woId
      StepRouteRegistry.fromAssembledWorkOrder(assembled, Map.empty) shouldBe
        Left(CoreRejectCodes.harmless(s"${StepRouteRejectCodes.UnknownNode}:${nodeA.value}"))
    }

    "enforce overflow-safe planner capacity, token-scope checks, pool slot selection, and ReBatch metadata inheritance" in {
      val maxCap = Capacity.create(Long.MaxValue, Long.MaxValue, Long.MaxValue, 4).fold(e => fail(e.toString), identity)
      val nearFullMgr = EquipmentManagerView(
        areaA,
        maxCap,
        AreaAdmissionMode.Open,
        AreaOccupancyMode.InFlightActive,
        AreaGenSyncPhase.Idle,
        usedItems = Long.MaxValue - 5L,
        usedBytes = 100L,
        queuedItems = 0L,
        inFlightItems = Long.MaxValue - 5L,
        queuedCount = 0,
        inFlightCount = 1,
        heldVerificationCount = 0,
        waitRatePct = 0,
        authoritativeGenerations = AuthoritativeGenerations(),
        pendingFanoutHosts = Set.empty
      )
      CustodyDeliveryPlanner.canDirectAdmit(nearFullMgr, itemCount = 10L, byteSize = 50L) shouldBe false
      CustodyDeliveryPlanner.canDirectAdmit(nearFullMgr, itemCount = 5L, byteSize = 50L) shouldBe true
      CustodyDeliveryPlanner.canDirectAdmit(
        nearFullMgr.copy(maintenanceMode = AreaMaintenanceMode.Draining),
        itemCount = 1L,
        byteSize = 1L
      ) shouldBe false

      val baseCap = Capacity.create(100L, 1024L, 50L, 2).fold(e => fail(e.toString), identity)
      val openView = nearFullMgr.copy(
        capacity = baseCap,
        usedItems = 20L,
        usedBytes = 128L,
        inFlightItems = 0L,
        queuedCount = 1,
        inFlightCount = 0
      )
      CustodyDeliveryPlanner.precheckManagerAdmission(openView, 30L, 256L) shouldBe Right(())
      CustodyDeliveryPlanner.precheckManagerAdmission(
        openView.copy(admissionMode = AreaAdmissionMode.ExcludedAwaitingSync),
        10L,
        64L
      ) shouldBe Left(CoreRejectCodes.harmless(CoreRejectCodes.AreaExcludedAwaitingSync))
      CustodyDeliveryPlanner.precheckManagerAdmission(
        openView.copy(maintenanceMode = AreaMaintenanceMode.Draining),
        10L,
        64L
      ) shouldBe Left(CoreRejectCodes.harmless(EquipmentManagerRejectCodes.AreaMaintenanceDraining))
      CustodyDeliveryPlanner.precheckManagerAdmission(openView, 51L, 64L) shouldBe
        Left(CoreRejectCodes.harmless(CoreRejectCodes.AreaBatchItemLimitExceeded))
      CustodyDeliveryPlanner.precheckManagerAdmission(openView.copy(usedItems = 95L), 10L, 64L) shouldBe
        Left(CoreRejectCodes.harmless(CoreRejectCodes.AreaCapacityExceeded))
      CustodyDeliveryPlanner.precheckManagerAdmission(openView.copy(usedBytes = 1000L), 10L, 64L) shouldBe
        Left(CoreRejectCodes.harmless(CoreRejectCodes.AreaByteCapacityExceeded))
      CustodyDeliveryPlanner.precheckManagerAdmission(openView.copy(inFlightCount = 1), 10L, 64L) shouldBe
        Left(CoreRejectCodes.harmless(CoreRejectCodes.AreaCapacityExceeded))
      // Overflow-safe usedBytes and corrupted over-cap snapshots
      CustodyDeliveryPlanner.precheckManagerAdmission(
        nearFullMgr.copy(usedItems = 0L, usedBytes = Long.MaxValue - 5L),
        1L,
        10L
      ) shouldBe Left(CoreRejectCodes.harmless(CoreRejectCodes.AreaByteCapacityExceeded))
      CustodyDeliveryPlanner.precheckManagerAdmission(
        nearFullMgr.copy(usedItems = 0L, usedBytes = Long.MaxValue - 5L),
        1L,
        5L
      ) shouldBe Right(())
      CustodyDeliveryPlanner.precheckManagerAdmission(openView.copy(usedItems = 101L), 1L, 1L) shouldBe
        Left(CoreRejectCodes.harmless(CoreRejectCodes.AreaCapacityExceeded))
      CustodyDeliveryPlanner.precheckManagerAdmission(openView.copy(usedBytes = 1025L), 1L, 1L) shouldBe
        Left(CoreRejectCodes.harmless(CoreRejectCodes.AreaByteCapacityExceeded))

      // LotTokenScope validation + R-36 compound same-value blank-ID unmasking
      val tok = FencingToken(
        LotTokenScope(WorkOrderId("wo-1"), LotId("lot-1"), None),
        TokenGenerations(1L, 0L, 0L, 0L),
        Instant.ofEpochMilli(baseEpochMs + 60000L),
        IssuerProof("cp-found-unit", "k1", "ECDSA-P256", "sig-unit-test")
      )
      CustodyDeliveryPlanner.validateLotTokenScope(tok, Some(WorkOrderId("wo-1")), LotId("lot-1")) shouldBe Right(())
      CustodyDeliveryPlanner.validateLotTokenScope(tok, None, LotId("lot-1")) shouldBe Right(())
      CustodyDeliveryPlanner.validateLotTokenScope(
        tok.copy(scope = LotTokenScope(WorkOrderId("  "), LotId("lot-1"), None)),
        None,
        LotId("lot-1")
      ) shouldBe Left(CoreRejectCodes.harmless(CoreRejectCodes.TokenScopeWorkOrderMismatch))
      CustodyDeliveryPlanner.validateLotTokenScope(
        tok.copy(scope = LotTokenScope(WorkOrderId("  "), LotId("lot-1"), None)),
        Some(WorkOrderId("  ")),
        LotId("lot-1")
      ) shouldBe Left(CoreRejectCodes.harmless(CoreRejectCodes.TokenScopeWorkOrderMismatch))
      CustodyDeliveryPlanner.validateLotTokenScope(tok, Some(WorkOrderId("  ")), LotId("lot-1")) shouldBe
        Left(CoreRejectCodes.harmless(CoreRejectCodes.TokenScopeWorkOrderMismatch))
      CustodyDeliveryPlanner.validateLotTokenScope(tok, Some(WorkOrderId("wo-other")), LotId("lot-1")) shouldBe
        Left(CoreRejectCodes.harmless(CoreRejectCodes.TokenScopeWorkOrderMismatch))
      CustodyDeliveryPlanner.validateLotTokenScope(
        tok.copy(scope = LotTokenScope(WorkOrderId("wo-1"), LotId("  "), None)),
        Some(WorkOrderId("wo-1")),
        LotId("  ")
      ) shouldBe Left(CoreRejectCodes.harmless(CoreRejectCodes.TokenScopeLotMismatch))
      CustodyDeliveryPlanner.validateLotTokenScope(tok, Some(WorkOrderId("wo-1")), LotId("  ")) shouldBe
        Left(CoreRejectCodes.harmless(CoreRejectCodes.TokenScopeLotMismatch))
      CustodyDeliveryPlanner.validateLotTokenScope(tok, Some(WorkOrderId("wo-1")), LotId("lot-other")) shouldBe
        Left(CoreRejectCodes.harmless(CoreRejectCodes.TokenScopeLotMismatch))
      CustodyDeliveryPlanner.validateLotTokenScope(
        tok.copy(scope = AreaOpsTokenScope(areaA, "ops", Set(LifecycleCommandKind.Pause), 30.seconds)),
        Some(WorkOrderId("wo-1")),
        LotId("lot-1")
      ) shouldBe Left(CoreRejectCodes.harmless(CoreRejectCodes.TokenScopeWorkOrderMismatch))

      // Pool dual-cap overflow-safe slot selection
      val dummyRef = testKit.createTestProbe[CustodyPoolCommand]().ref
      val poolDesc = CustodyPoolDescriptor(
        CustodyPoolId("pool-ovf"),
        CustodyZoneKind.AreaOutput,
        Some(areaA),
        Vector(CustodySlotId("s-1")),
        Vector(CustodyPartitionId("p-1")),
        dummyRef
      )
      val nearFullPoolView = CustodyPoolView(
        poolId = CustodyPoolId("pool-ovf"),
        poolPhase = CustodyPoolPhaseNames.Active,
        zoneKind = Some(CustodyZoneKind.AreaOutput),
        boundAreaId = Some(areaA),
        maxBatchSlots = 2L,
        maxTotalItems = Long.MaxValue,
        occupiedSlots = 0L,
        reservedSlots = 1L,
        occupiedItems = Long.MaxValue - 5L,
        reservedItems = 0L,
        occupiedAmountMinor = 0L,
        reservedAmountMinor = 0L,
        partitions = Map(
          CustodyPartitionId("p-1") -> CustodyPartitionSnapshot(
            CustodyPartitionId("p-1"),
            2L,
            Long.MaxValue,
            0L,
            1L,
            Long.MaxValue - 5L,
            0L,
            0L,
            0L
          )
        ),
        slots = Map.empty,
        lastComparisonOutcome = None,
        audit = None
      )
      CustodyDeliveryPlanner.selectVacantSlotAndPartition(poolDesc, nearFullPoolView, 10L) shouldBe None
      CustodyDeliveryPlanner.selectVacantSlotAndPartition(poolDesc, nearFullPoolView, 5L) shouldBe
        Some((CustodySlotId("s-1"), CustodyPartitionId("p-1")))
      CustodyDeliveryPlanner.selectVacantSlotAndPartition(
        poolDesc,
        nearFullPoolView.copy(poolPhase = CustodyPoolPhaseNames.Draining),
        1L
      ) shouldBe None
      // Dual-cap single-field perturbation table + poolId/slotId/partitionId blank guards
      CustodyDeliveryPlanner.selectVacantSlotAndPartition(
        poolDesc.copy(poolId = CustodyPoolId("pool-other")),
        nearFullPoolView,
        1L
      ) shouldBe None
      CustodyDeliveryPlanner.selectVacantSlotAndPartition(
        poolDesc.copy(poolId = CustodyPoolId("   ")),
        nearFullPoolView.copy(poolId = CustodyPoolId("   ")),
        1L
      ) shouldBe None
      CustodyDeliveryPlanner.selectVacantSlotAndPartition(
        poolDesc.copy(slotIds = Vector(CustodySlotId("   "))),
        nearFullPoolView,
        1L
      ) shouldBe None
      CustodyDeliveryPlanner.selectVacantSlotAndPartition(
        poolDesc.copy(partitionIds = Vector(CustodyPartitionId("   "))),
        nearFullPoolView,
        1L
      ) shouldBe None
      Vector(
        nearFullPoolView.copy(maxBatchSlots = 0L),
        nearFullPoolView.copy(maxTotalItems = 0L),
        nearFullPoolView.copy(reservedSlots = -1L),
        nearFullPoolView.copy(occupiedItems = -1L),
        nearFullPoolView.copy(reservedItems = Long.MaxValue, occupiedItems = 1L),
        nearFullPoolView.copy(occupiedSlots = 2L, reservedSlots = 1L)
      ).foreach { badView =>
        CustodyDeliveryPlanner.selectVacantSlotAndPartition(poolDesc, badView, 1L) shouldBe None
      }

      // resolveReBatchInheritedMetadata uniform vs mixed group/priority + visitedNodes union + earliest deadline
      val sampleIn = WholeBatchInput(
        "m",
        BatchManifest(ProcessBatchId("pb-m1"), OriginalLotId("o-1"), LotId("lot-1"), 5L, 500L, Vector.empty)
      )
      val b1 = ActiveBatchContext(
        WorkOrderId("wo-1"),
        OriginalLotId("o-1"),
        LotId("lot-1"),
        ProcessBatchId("pb-m1"),
        nodeA,
        areaA,
        ExecutionTokenId("et-1"),
        sampleIn,
        64L,
        GroupKey("grp-shared"),
        7L,
        Some(baseEpochMs + 9000L),
        visitedNodes = Set(nodeA)
      )
      val b2 = b1.copy(
        processBatchId = ProcessBatchId("pb-m2"),
        deadlineMillis = Some(baseEpochMs + 3000L),
        visitedNodes = Set(nodeB)
      )
      CustodyDeliveryPlanner.resolveReBatchInheritedMetadata(Vector(b1, b2), GroupKey("def"), 1L) shouldBe
        ((Set(nodeA, nodeB), GroupKey("grp-shared"), 7L, Some(baseEpochMs + 3000L)))
      val bMixed = b2.copy(groupKey = GroupKey("grp-other"), priorityTier = 2L, deadlineMillis = None)
      CustodyDeliveryPlanner.resolveReBatchInheritedMetadata(Vector(b1, bMixed), GroupKey("def"), 1L) shouldBe
        ((Set(nodeA, nodeB), GroupKey("def"), 1L, Some(baseEpochMs + 9000L)))
      CustodyDeliveryPlanner.resolveReBatchInheritedMetadata(Vector.empty, GroupKey("def"), 1L) shouldBe
        ((Set.empty[NodeId], GroupKey("def"), 1L, None))
    }

    "cover planner pool ordering, CONWIP builders, staged ranking, actor-name sanitization, and ID generators" in {
      val ptInvoked = new AtomicBoolean(false)
      val reg = buildTwoStepRegistry(WorkOrderId("wo-pl"), OriginalLotId("o-pl"), LotId("l-pl"), ptInvoked)
      val sampleIn = WholeBatchInput(
        "p",
        BatchManifest(ProcessBatchId("pb-p"), OriginalLotId("o-pl"), LotId("l-pl"), 4L, 400L, Vector.empty)
      )
      reg.classifyProgress(nodeA, "OK", sampleIn) shouldBe Right(ProgressAssessment.Continue)
      reg.classifyProgress(
        nodeA,
        "OK",
        sampleIn.copy(manifest = sampleIn.manifest.copy(itemCount = 1L, totalAmountMinor = 0L))
      ) shouldBe Right(ProgressAssessment.Continue)
      reg.classifyProgress(nodeA, "ANOMALY", sampleIn) shouldBe
        Right(ProgressAssessment.FlagAnomaly(CoreRejectCodes.harmless("PROGRESS_DRIFT")))
      reg.classifyProgress(NodeId("missing-node"), "OK", sampleIn) shouldBe
        Left(CoreRejectCodes.harmless(s"${StepRouteRejectCodes.UnknownNode}:missing-node"))
      Vector(
        sampleIn.copy(manifest = sampleIn.manifest.copy(batchId = ProcessBatchId("   "))),
        sampleIn.copy(manifest = sampleIn.manifest.copy(lotId = LotId("   "))),
        sampleIn.copy(manifest = sampleIn.manifest.copy(originalLotId = OriginalLotId("   "))),
        sampleIn.copy(manifest = sampleIn.manifest.copy(itemCount = 0L)),
        sampleIn.copy(manifest = sampleIn.manifest.copy(totalAmountMinor = -1L))
      ).foreach { badIn =>
        reg.classifyProgress(nodeA, "OK", badIn) shouldBe
          Left(CoreRejectCodes.harmless(StepRouteRejectCodes.InvalidInputManifest))
      }

      // decideRoute happy path + context validation perturbation + materializeDispatch positive & negative parity
      val validCtx = RouteContext[String](
        WorkOrderId("wo-pl"),
        OriginalLotId("o-pl"),
        LotId("l-pl"),
        nodeA,
        ProcessBatchId("pb-p"),
        ExecutionTokenId("et-1"),
        FeedbackId("fb-p"),
        HistorySummary(),
        Vector(GenericOutcome(OutcomeCategory.Succeeded, 4L, 400L, "ok"))
      )
      val decisions = reg.decideRoute(validCtx).fold(e => fail(e.toString), identity)
      decisions.size shouldBe 1
      val nextHopDispatch = decisions.headOption match {
        case Some(RouteDecision.DispatchNext(d)) => d
        case other => fail(s"Expected DispatchNext, got $other")
      }
      val materializedHop = reg.materializeDispatch(nextHopDispatch).fold(e => fail(e.toString), identity)
      materializedHop.targetNode shouldBe nodeB
      materializedHop.targetAreaId shouldBe areaB
      materializedHop.processBatchId shouldBe nextHopDispatch.batch.processBatchId
      materializedHop.input shouldBe WholeBatchInput(
        "ok->B",
        BatchManifest(
          nextHopDispatch.batch.processBatchId,
          OriginalLotId("o-pl"),
          LotId("l-pl"),
          4L,
          400L,
          Vector.empty
        )
      )
      materializedHop.encodedByteSize should be > 0L

      Vector(
        validCtx.copy(workOrderId = WorkOrderId("wo-other")),
        validCtx.copy(originalLotId = OriginalLotId("   ")),
        validCtx.copy(lotId = LotId("   ")),
        validCtx.copy(processBatchId = ProcessBatchId("   ")),
        validCtx.copy(executionTokenId = ExecutionTokenId("   ")),
        validCtx.copy(feedbackId = FeedbackId("   "))
      ).foreach { badCtx =>
        reg.decideRoute(badCtx) shouldBe Left(CoreRejectCodes.harmless(StepRouteRejectCodes.RouteContextMismatch))
      }
      reg.decideRoute(validCtx.copy(currentNode = NodeId("node-absent"))) shouldBe
        Left(CoreRejectCodes.harmless(s"${StepRouteRejectCodes.UnknownNode}:node-absent"))

      val okCodecB = new WholeBatchPayloadCodec("unit.b.in")
      val wrongAreaHandle = TypedNodeHandle[WholeBatchInput[String], String](
        nodeB,
        areaA,
        Set(OutcomeCategory.DefaultPassThrough),
        new WholeBatchPayloadCodec("wrong.area"),
        isDecisionPoint = false
      )
      val wrongAreaDispatch = RouteEdge(
        wrongAreaHandle,
        (o: Outcome[String], nextPb: ProcessBatchId) =>
          WholeBatchInput(
            o.payload,
            BatchManifest(nextPb, OriginalLotId("o-pl"), LotId("l-pl"), o.itemCount, o.amountMinor, Vector.empty)
          )
      ).toSealedDispatch(
        validCtx,
        GenericOutcome(OutcomeCategory.Succeeded, 4L, 400L, "ok"),
        ProcessBatchId("pb-wrong-area")
      )
      reg.materializeDispatch(wrongAreaDispatch) shouldBe
        Left(CoreRejectCodes.harmless(s"${StepRouteRejectCodes.TargetAreaMismatch}:${nodeB.value}"))

      val baseGoodBatch: ProcessBatch[WholeBatchInput[String], String] =
        ProcessBatch[WholeBatchInput[String], String](
          ProcessBatchId("pb-good-hop"),
          WorkOrderId("wo-pl"),
          OriginalLotId("o-pl"),
          LotId("l-pl"),
          areaB,
          WholeBatchInput(
            "hop-body",
            BatchManifest(ProcessBatchId("pb-good-hop"), OriginalLotId("o-pl"), LotId("l-pl"), 4L, 400L, Vector.empty)
          )
        )
      def mkBatch(
          pb: ProcessBatchId = baseGoodBatch.processBatchId,
          wo: WorkOrderId = baseGoodBatch.workOrderId,
          orig: OriginalLotId = baseGoodBatch.originalLotId,
          lot: LotId = baseGoodBatch.lotId,
          area: AreaId = baseGoodBatch.targetAreaId,
          in: WholeBatchInput[String] = baseGoodBatch.input
      ): ProcessBatch[WholeBatchInput[String], String] =
        ProcessBatch[WholeBatchInput[String], String](pb, wo, orig, lot, area, in)

      reg.materializeDispatch(
        SealedDispatch(nodeB, areaB, mkBatch(area = areaA), okCodecB)
      ) shouldBe Left(CoreRejectCodes.harmless(s"${StepRouteRejectCodes.TargetAreaMismatch}:${nodeB.value}"))
      Vector(
        mkBatch(wo = WorkOrderId("wo-other")),
        mkBatch(pb = ProcessBatchId("   ")),
        mkBatch(lot = LotId("   ")),
        mkBatch(orig = OriginalLotId("   ")),
        mkBatch(in =
          baseGoodBatch.input.copy(manifest = baseGoodBatch.input.manifest.copy(batchId = ProcessBatchId("pb-diff")))
        ),
        mkBatch(in = baseGoodBatch.input.copy(manifest = baseGoodBatch.input.manifest.copy(lotId = LotId("lot-diff")))),
        mkBatch(in =
          baseGoodBatch.input
            .copy(manifest = baseGoodBatch.input.manifest.copy(originalLotId = OriginalLotId("orig-diff")))
        ),
        mkBatch(in = baseGoodBatch.input.copy(manifest = baseGoodBatch.input.manifest.copy(itemCount = 0L))),
        mkBatch(in = baseGoodBatch.input.copy(manifest = baseGoodBatch.input.manifest.copy(totalAmountMinor = -1L)))
      ).foreach { badBatch =>
        reg.materializeDispatch(SealedDispatch(nodeB, areaB, badBatch, okCodecB)) shouldBe
          Left(CoreRejectCodes.harmless(StepRouteRejectCodes.DispatchManifestMismatch))
      }
      def mkCorruptCodec(mutate: BatchManifest => BatchManifest): BoundedPayloadCodec[WholeBatchInput[String]] =
        new BoundedPayloadCodec[WholeBatchInput[String]](codecSettings) {
          override val codecTypeId: String = "unit.b.in"
          override val currentSchemaVersion: Int = 1
          override val minReadableSchemaVersion: Int = 1
          override protected def encodePayload(value: WholeBatchInput[String]): Either[RejectCode, Array[Byte]] =
            okCodecB.encode(value.copy(manifest = mutate(value.manifest))).map(_.bytes.toArray)
          override protected def decodePayload(
              schemaVersion: Int,
              bytes: Array[Byte]
          ): Either[RejectCode, WholeBatchInput[String]] =
            okCodecB.decode(
              EncodedPayload(codecTypeId, schemaVersion, scala.collection.immutable.ArraySeq.unsafeWrapArray(bytes))
            )
        }
      reg.materializeDispatch(
        SealedDispatch(nodeB, areaB, baseGoodBatch, mkCorruptCodec(m => m.copy(itemCount = m.itemCount + 1L)))
      ) shouldBe Left(CoreRejectCodes.harmless(StepRouteRejectCodes.DispatchManifestMismatch))
      reg.materializeDispatch(
        SealedDispatch(
          nodeB,
          areaB,
          baseGoodBatch,
          mkCorruptCodec(m => m.copy(totalAmountMinor = m.totalAmountMinor + 1L))
        )
      ) shouldBe Left(CoreRejectCodes.harmless(StepRouteRejectCodes.DispatchManifestMismatch))

      val poolProbe = testKit.createTestProbe[CustodyPoolCommand]().ref
      val pOutA = CustodyPoolDescriptor(
        CustodyPoolId("p-out-a"),
        CustodyZoneKind.AreaOutput,
        Some(areaA),
        Vector(CustodySlotId("s1")),
        Vector(CustodyPartitionId("pt1")),
        poolProbe
      )
      val pStgA = CustodyPoolDescriptor(
        CustodyPoolId("p-stg-a"),
        CustodyZoneKind.AreaStaging,
        Some(areaA),
        Vector(CustodySlotId("s1")),
        Vector(CustodyPartitionId("pt1")),
        poolProbe
      )
      val pOutB = CustodyPoolDescriptor(
        CustodyPoolId("p-out-b"),
        CustodyZoneKind.AreaOutput,
        Some(areaB),
        Vector(CustodySlotId("s1")),
        Vector(CustodyPartitionId("pt1")),
        poolProbe
      )
      val pShared = CustodyPoolDescriptor(
        CustodyPoolId("p-shared"),
        CustodyZoneKind.SharedStaging,
        None,
        Vector(CustodySlotId("s1")),
        Vector(CustodyPartitionId("pt1")),
        poolProbe
      )
      val poolMap = Map(pOutA.poolId -> pOutA, pStgA.poolId -> pStgA, pOutB.poolId -> pOutB, pShared.poolId -> pShared)
      CustodyDeliveryPlanner.selectCandidatePools(poolMap, areaA, preferSharedStaging = false).map(_.poolId) shouldBe
        Vector(pOutA.poolId, pStgA.poolId, pShared.poolId)
      CustodyDeliveryPlanner.selectCandidatePools(poolMap, areaA, preferSharedStaging = true).map(_.poolId) shouldBe
        Vector(pShared.poolId, pStgA.poolId, pOutA.poolId)
      CustodyDeliveryPlanner
        .selectCandidatePools(poolMap, areaA, preferSharedStaging = true, excludePoolIds = Set(pShared.poolId))
        .map(_.poolId) shouldBe Vector(pStgA.poolId, pOutA.poolId)

      CustodyDeliveryPlanner.sourceAreaOf(
        TransferSourceBinding.FromEquipmentHost(
          areaA,
          eqA,
          EquipmentAreaBatchId("eab-1"),
          1L,
          ProcessBatchId("pb-1"),
          false,
          baseEpochMs + 1000L
        ),
        poolMap,
        areaB
      ) shouldBe areaA
      CustodyDeliveryPlanner.sourceAreaOf(
        TransferSourceBinding.FromCustodyPool(
          pOutA.poolId,
          CustodySlotId("s1"),
          CustodyEntryId("e1"),
          CustodyKey("k1"),
          ProcessBatchId("pb-1")
        ),
        poolMap,
        areaB
      ) shouldBe areaA
      CustodyDeliveryPlanner.sourceAreaOf(
        TransferSourceBinding.FromCustodyPool(
          pShared.poolId,
          CustodySlotId("s1"),
          CustodyEntryId("e1"),
          CustodyKey("k1"),
          ProcessBatchId("pb-1")
        ),
        poolMap,
        areaB
      ) shouldBe areaB
      CustodyDeliveryPlanner.sanitizeActorSegment("clean-id_1.0") shouldBe "clean-id_1.0"
      val paddedSeg = CustodyDeliveryPlanner.sanitizeActorSegment("  clean-id_1.0  ")
      paddedSeg should not be "clean-id_1.0"
      val longSeg = CustodyDeliveryPlanner.sanitizeActorSegment("a" * 60)
      longSeg.length should be <= 57
      longSeg should not be ("a" * 60)
      val slashSeg = CustodyDeliveryPlanner.sanitizeActorSegment("lot/a")
      val underSeg = CustodyDeliveryPlanner.sanitizeActorSegment("lot_a")
      slashSeg should not be underSeg
      slashSeg.contains("/") shouldBe false
      val dollarSeg = CustodyDeliveryPlanner.sanitizeActorSegment("$dollar")
      dollarSeg.startsWith("$") shouldBe false
      dollarSeg.contains("$") shouldBe false
      val dotSeg = CustodyDeliveryPlanner.sanitizeActorSegment(".")
      val dotDotSeg = CustodyDeliveryPlanner.sanitizeActorSegment("..")
      dotSeg should not be "."
      dotDotSeg should not be ".."
      dotSeg.startsWith("n_._") shouldBe true
      dotDotSeg.startsWith("n_.._") shouldBe true
      val blankSeg = CustodyDeliveryPlanner.sanitizeActorSegment("   ")
      val emptySeg = CustodyDeliveryPlanner.sanitizeActorSegment("")
      blankSeg.startsWith("n_") shouldBe true
      emptySeg.startsWith("n_") shouldBe true
      blankSeg should not be emptySeg

      // updateHistorySummary covers Succeeded, Failed, and Uncertain
      val hFail1 = CustodyDeliveryPlanner.updateHistorySummary(
        HistorySummary(),
        nodeA,
        SettlementClass.Failed,
        7L,
        baseEpochMs
      )
      hFail1.entries(nodeA) shouldBe NodeSummary(1, OutcomeCategory.Failed, 0L, 7L, 0L, baseEpochMs, baseEpochMs)
      val hFail2 = CustodyDeliveryPlanner.updateHistorySummary(
        hFail1,
        nodeA,
        SettlementClass.Failed,
        3L,
        baseEpochMs + 100L
      )
      hFail2
        .entries(nodeA) shouldBe NodeSummary(2, OutcomeCategory.Failed, 0L, 10L, 0L, baseEpochMs, baseEpochMs + 100L)

      // CONWIP builders: full struct equality (including deltaActiveWipBytes & countsTowardConservation = false)
      val woReplyP = testKit
        .createTestProbe[Either[RejectCode, net.imadz.monarch.persistence.workorder.WorkOrderMutationReply]]()
        .ref
      def mkConwip(
          conserved: Boolean,
          dInFlight: Long,
          dUnc: Long,
          dBp: Long,
          dComp: Long,
          dFail: Long,
          dBytes: Long,
          dInFlightAmt: Long,
          dCompAmt: Long = 0L,
          dFailAmt: Long = 0L,
          dUncAmt: Long = 0L,
          dBpAmt: Long = 0L
      ): net.imadz.monarch.persistence.workorder.WorkOrderCommand.UpdateConwipCommand =
        net.imadz.monarch.persistence.workorder.WorkOrderCommand.UpdateConwipCommand(
          countsTowardConservation = conserved,
          deltaInFlightItems = dInFlight,
          deltaUncertainHeldItems = dUnc,
          deltaPendingBreakpointItems = dBp,
          deltaCompletedItems = dComp,
          deltaFailedItems = dFail,
          deltaActiveWipBytes = dBytes,
          deltaInFlightAmountMinor = dInFlightAmt,
          deltaCompletedAmountMinor = dCompAmt,
          deltaFailedAmountMinor = dFailAmt,
          deltaUncertainHeldAmountMinor = dUncAmt,
          deltaPendingBreakpointAmountMinor = dBpAmt,
          replyTo = woReplyP
        )
      CustodyDeliveryPlanner.buildTerminalConwipUpdate(
        SettlementClass.Succeeded,
        10L,
        1000L,
        true,
        woReplyP,
        512L
      ) shouldBe
        mkConwip(true, -10L, 0L, 0L, 10L, 0L, -512L, -1000L, dCompAmt = 1000L)
      CustodyDeliveryPlanner.buildTerminalConwipUpdate(SettlementClass.Failed, 8L, 800L, false, woReplyP, 256L) shouldBe
        mkConwip(false, -8L, 0L, 0L, 0L, 8L, -256L, -800L, dFailAmt = 800L)
      CustodyDeliveryPlanner.buildTerminalConwipUpdate(
        SettlementClass.Uncertain,
        6L,
        600L,
        true,
        woReplyP,
        128L
      ) shouldBe
        mkConwip(true, -6L, 6L, 0L, 0L, 0L, 0L, -600L, dUncAmt = 600L)
      CustodyDeliveryPlanner.buildBreakpointParkConwipUpdate(5L, 500L, true, woReplyP) shouldBe
        mkConwip(true, -5L, 0L, 5L, 0L, 0L, 0L, -500L, dBpAmt = 500L)
      CustodyDeliveryPlanner.buildBreakpointReleaseConwipUpdate(5L, 500L, false, woReplyP) shouldBe
        mkConwip(false, 5L, 0L, -5L, 0L, 0L, 0L, 500L, dBpAmt = -500L)

      // rankStagedEntriesForArea filters BreakpointParked & UncertainQuarantine and ranks BufferedForArea
      val ctxLow = ActiveBatchContext(
        WorkOrderId("wo-pl"),
        OriginalLotId("o-pl"),
        LotId("l-pl"),
        ProcessBatchId("pb-low"),
        nodeA,
        areaA,
        ExecutionTokenId("et-1"),
        sampleIn.copy(manifest = sampleIn.manifest.copy(batchId = ProcessBatchId("pb-low"))),
        64L,
        GroupKey("g1"),
        1L,
        None
      )
      val ctxHigh = ctxLow.copy(
        processBatchId = ProcessBatchId("pb-high"),
        priorityTier = 9L,
        input = sampleIn.copy(manifest = sampleIn.manifest.copy(batchId = ProcessBatchId("pb-high")))
      )
      val ctxUnc = ctxLow.copy(
        processBatchId = ProcessBatchId("pb-unc"),
        priorityTier = 99L,
        input = sampleIn.copy(manifest = sampleIn.manifest.copy(batchId = ProcessBatchId("pb-unc")))
      )
      val ctxBp = ctxLow.copy(
        processBatchId = ProcessBatchId("pb-bp"),
        priorityTier = 50L,
        input = sampleIn.copy(manifest = sampleIn.manifest.copy(batchId = ProcessBatchId("pb-bp")))
      )
      val staged = Vector(
        StagedCustodyEntry(
          pOutA.poolId,
          CustodySlotId("s1"),
          CustodyPartitionId("pt1"),
          CustodyEntryId("e1"),
          CustodyKey("k1"),
          ctxLow,
          nodeB,
          areaB,
          baseEpochMs,
          StagedCustodyPurpose.BufferedForArea
        ),
        StagedCustodyEntry(
          pOutA.poolId,
          CustodySlotId("s2"),
          CustodyPartitionId("pt1"),
          CustodyEntryId("e2"),
          CustodyKey("k2"),
          ctxHigh,
          nodeB,
          areaB,
          baseEpochMs + 10L,
          StagedCustodyPurpose.BufferedForArea
        ),
        StagedCustodyEntry(
          pShared.poolId,
          CustodySlotId("s3"),
          CustodyPartitionId("pt1"),
          CustodyEntryId("e3"),
          CustodyKey("k3"),
          ctxUnc,
          nodeB,
          areaB,
          baseEpochMs,
          StagedCustodyPurpose.UncertainQuarantine
        ),
        StagedCustodyEntry(
          pShared.poolId,
          CustodySlotId("s4"),
          CustodyPartitionId("pt1"),
          CustodyEntryId("e4"),
          CustodyKey("k4"),
          ctxBp,
          nodeB,
          areaB,
          baseEpochMs,
          StagedCustodyPurpose.BreakpointParked
        )
      )
      CustodyDeliveryPlanner
        .rankStagedEntriesForArea(staged, areaB, Some(GroupKey("g1")), baseEpochMs + 100L)
        .fold(e => fail(e.toString), _.map(_.batch.processBatchId)) shouldBe Vector(
        ProcessBatchId("pb-high"),
        ProcessBatchId("pb-low")
      )
      CustodyDeliveryPlanner.rankStagedEntriesForArea(staged, areaA, None, baseEpochMs + 100L) shouldBe Right(
        Vector.empty
      )
      CustodyDeliveryPlanner.rankStagedEntriesForArea(Vector.empty, AreaId("   "), None, baseEpochMs) shouldBe
        Left(CoreRejectCodes.harmless(CustodyDeliveryRejectCodes.UnknownArea))
      CustodyDeliveryPlanner.rankStagedEntriesForArea(Vector.empty, areaB, None, -1L) shouldBe
        Left(CoreRejectCodes.harmless(CustodyPoolRejectCodes.ComparatorInvalidTimestamp))
      val duplicateStaged = Vector(
        staged.head,
        staged.head.copy(slotId = CustodySlotId("s-dup"), entryId = CustodyEntryId("e-dup"))
      )
      CustodyDeliveryPlanner.rankStagedEntriesForArea(duplicateStaged, areaB, None, baseEpochMs + 100L) shouldBe
        Left(CoreRejectCodes.harmless(CustodyPoolRejectCodes.DuplicateLocation))

      // Deterministic ID builders clamp non-positive seq (0L and -5L) to 1 on ALL 5 generators
      CustodyDeliveryPlanner.nextTransferId(ProcessBatchId("pb-1"), 0L) shouldBe TransferId("xfer-pb-1-1")
      CustodyDeliveryPlanner.nextTransferId(ProcessBatchId("pb-1"), -5L) shouldBe TransferId("xfer-pb-1-1")
      CustodyDeliveryPlanner.nextReservationId(pOutA.poolId, ProcessBatchId("pb-1"), 0L) shouldBe
        CustodyReservationId("res-p-out-a-pb-1-1")
      CustodyDeliveryPlanner.nextReservationId(pOutA.poolId, ProcessBatchId("pb-1"), 2L) shouldBe
        CustodyReservationId("res-p-out-a-pb-1-2")
      CustodyDeliveryPlanner.directReservationId(areaA, ProcessBatchId("pb-1"), 0L) shouldBe
        CustodyReservationId("area-input-area-unit-a-pb-1-1")
      CustodyDeliveryPlanner.directReservationId(areaA, ProcessBatchId("pb-1"), 3L) shouldBe
        CustodyReservationId("area-input-area-unit-a-pb-1-3")
      CustodyDeliveryPlanner.nextEntryId(pOutA.poolId, ProcessBatchId("pb-1"), 0L) shouldBe
        CustodyEntryId("ent-p-out-a-pb-1-1")
      CustodyDeliveryPlanner.nextEntryId(pOutA.poolId, ProcessBatchId("pb-1"), 4L) shouldBe
        CustodyEntryId("ent-p-out-a-pb-1-4")
      CustodyDeliveryPlanner.nextCustodyKey(ProcessBatchId("pb-1"), 0L) shouldBe CustodyKey("ck-pb-1-1")
      CustodyDeliveryPlanner.nextCustodyKey(ProcessBatchId("pb-1"), 5L) shouldBe CustodyKey("ck-pb-1-5")
    }
  }
}

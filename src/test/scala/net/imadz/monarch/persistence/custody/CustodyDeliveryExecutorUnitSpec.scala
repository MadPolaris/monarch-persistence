package net.imadz.monarch.persistence.custody

import akka.actor.testkit.typed.scaladsl.ScalaTestWithActorTestKit
import akka.actor.typed.scaladsl.Behaviors
import akka.persistence.testkit.scaladsl.EventSourcedBehaviorTestKit
import com.typesafe.config.ConfigFactory
import net.imadz.monarch.domain._
import net.imadz.monarch.persistence.custody.CustodyPoolCommand._
import net.imadz.monarch.persistence.equipment.EquipmentHostCommand.ReportMaterialDeparted
import net.imadz.monarch.persistence.equipment.EquipmentManagerCommand.RegisterBatchCommand
import net.imadz.monarch.persistence.equipment._
import org.scalatest.concurrent.ScalaFutures
import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpecLike

import java.nio.charset.StandardCharsets.UTF_8
import java.util.concurrent.atomic.AtomicReference
import scala.concurrent.Future
import scala.concurrent.duration._

/** Direct unit & perturbation tests for `ActorBackedConveyanceExecutor`, `CustodyDeliveryPlanner`, and
  * `StepRouteRegistry.validateReworkTransition` (`R-14`, `R-17`, `R-34`, `R-35`, `R-36`).
  */
final class CustodyDeliveryExecutorUnitSpec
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
    PatienceConfig(timeout = 10.seconds, interval = 40.millis)

  private val baseEpochMs: Long = 1798700000000L
  private val codecSettings: PayloadCodecSettings =
    PayloadCodecSettings.create(4096).fold(e => fail(e.toString), identity)
  private val nodeA: NodeId = NodeId("node-h-a")
  private val nodeB: NodeId = NodeId("node-h-b")
  private val judgeAttr: JudgeAttribution =
    JudgeAttribution(JudgeId("exec-judge"), RuleVersion("v1"), ReasonCode("EXEC_CLS"))

  private final class StringCodec(override val codecTypeId: String) extends BoundedPayloadCodec[String](codecSettings) {
    override val currentSchemaVersion: Int = 1
    override val minReadableSchemaVersion: Int = 1
    override protected def encodePayload(value: String): Either[RejectCode, Array[Byte]] = Right(value.getBytes(UTF_8))
    override protected def decodePayload(schemaVersion: Int, bytes: Array[Byte]): Either[RejectCode, String] =
      Right(new String(bytes, UTF_8))
  }

  private final class BatchCodec(override val codecTypeId: String)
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

  private final class ConfigurableStepBehavior extends EquipmentBehavior[WholeBatchInput[String], String] {
    override val capabilities: Set[LifecycleCommandKind] = LifecycleCommandKind.all
    override def prepare(input: WholeBatchInput[String]): Future[Either[RejectCode, Unit]] =
      Future.successful(Right(()))
    override def start(
        input: WholeBatchInput[String],
        report: Report
    ): Future[Either[RejectCode, Option[ExternalTicketRef]]] = Future.successful(Right(None))
    override def pause(): Future[Either[RejectCode, Unit]] = Future.successful(Right(()))
    override def resume(): Future[Either[RejectCode, Unit]] = Future.successful(Right(()))
    override def gracefulStop(): Future[Either[RejectCode, Unit]] = Future.successful(Right(()))
    override def abort(): Future[Either[RejectCode, Unit]] = Future.successful(Right(()))
    override def onPassivate(): Future[Either[RejectCode, Unit]] = Future.successful(Right(()))
    override def onRecoveryCompleted(ctx: RecoveryContext[WholeBatchInput[String]]): Future[Either[RejectCode, Unit]] =
      Future.successful(Right(()))
  }

  private def stdClassifier: Classifier[String, WholeBatchInput[String], String] =
    new Classifier[String, WholeBatchInput[String], String] {
      override val attribution: JudgeAttribution = judgeAttr
      override val declaredCategories: Set[OutcomeCategory] =
        Set(OutcomeCategory.Succeeded, OutcomeCategory.Failed, OutcomeCategory.Uncertain)
      override def classifyProgress(
          feedback: String,
          input: WholeBatchInput[String]
      ): Either[RejectCode, ProgressAssessment] = Right(ProgressAssessment.Continue)
      override def classifyTerminal(
          feedback: String,
          input: WholeBatchInput[String]
      ): Either[RejectCode, Vector[Outcome[String]]] =
        if (feedback == "EXACT_MAX_ITEMS") {
          Right(
            Vector(
              GenericOutcome(OutcomeCategory.Succeeded, Long.MaxValue - 1L, 500L, feedback),
              GenericOutcome(OutcomeCategory.Succeeded, 1L, 500L, feedback)
            )
          )
        } else if (feedback == "EXACT_MAX_AMT") {
          Right(
            Vector(
              GenericOutcome(OutcomeCategory.Succeeded, 5L, Long.MaxValue - 1L, feedback),
              GenericOutcome(OutcomeCategory.Succeeded, 5L, 1L, feedback)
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

  private val areaA: AreaId = AreaId("area-exec-a")
  private val areaB: AreaId = AreaId("area-exec-b")
  private val eqA: EquipmentId = EquipmentId("eq-exec-a")
  private val eqB: EquipmentId = EquipmentId("eq-exec-b")
  private val poolIdA: CustodyPoolId = CustodyPoolId("pool-exec-a")
  private val poolIdB: CustodyPoolId = CustodyPoolId("pool-exec-b")
  private val slot1: CustodySlotId = CustodySlotId("slot-1")
  private val part1: CustodyPartitionId = CustodyPartitionId("part-1")
  private val woId: WorkOrderId = WorkOrderId("wo-exec-1")
  private val origId: OriginalLotId = OriginalLotId("orig-exec-1")
  private val lotId: LotId = LotId("lot-exec-1")
  private val pb1: ProcessBatchId = ProcessBatchId("pb-exec-1")

  private def sampleInput(pb: ProcessBatchId, items: Long, amt: Long): WholeBatchInput[String] =
    WholeBatchInput("payload", BatchManifest(pb, origId, lotId, items, amt, Vector.empty))

  private def samplePoolView(
      poolId: CustodyPoolId,
      phase: String = CustodyPoolPhaseNames.Active,
      maxSlots: Long = 2L,
      maxItems: Long = 100L,
      occSlots: Long = 0L,
      resSlots: Long = 0L,
      occItems: Long = 0L,
      resItems: Long = 0L,
      partitions: Map[CustodyPartitionId, CustodyPartitionSnapshot] = Map(
        part1 -> CustodyPartitionSnapshot(part1, 2L, 100L, 0L, 0L, 0L, 0L, 0L, 0L)
      ),
      slots: Map[CustodySlotId, CustodySlotSnapshot] = Map.empty
  ): CustodyPoolView =
    CustodyPoolView(
      poolId = poolId,
      poolPhase = phase,
      zoneKind = Some(CustodyZoneKind.SharedStaging),
      boundAreaId = None,
      maxBatchSlots = maxSlots,
      maxTotalItems = maxItems,
      occupiedSlots = occSlots,
      reservedSlots = resSlots,
      occupiedItems = occItems,
      reservedItems = resItems,
      occupiedAmountMinor = 0L,
      reservedAmountMinor = 0L,
      partitions = partitions,
      slots = slots,
      lastComparisonOutcome = None,
      audit = None
    )

  "StepRouteRegistry.validateReworkTransition" should {

    "allow forward edges, reject rework loops on irreversible steps, and compute attempt numbers on reversible steps" in {
      val inA = new BatchCodec("rw.a")
      val inB = new BatchCodec("rw.b")
      val fb = new StringCodec("rw.fb")
      val beh = new ConfigurableStepBehavior()
      val cls = stdClassifier
      val hA = TypedNodeHandle[WholeBatchInput[String], String](nodeA, areaA, cls.declaredCategories, inA, true)
      val hB = TypedNodeHandle[WholeBatchInput[String], String](nodeB, areaB, cls.declaredCategories, inB, true)
      // All 4 (sourceStep.reversible, targetStep.reversible) rework combinations:
      // nodeA (reversible=false), nodeB (reversible=true), nodeC (reversible=true)
      val nodeC = NodeId("node-h-c")
      val hC = TypedNodeHandle[WholeBatchInput[String], String](nodeC, areaB, cls.declaredCategories, inB, true)
      val graph3 = StaticRouteGraph
        .compile[String](
          Vector(
            StaticRouteGraph.NodeSpec.fromHandle(hA),
            StaticRouteGraph.NodeSpec.fromHandle(hB),
            StaticRouteGraph.NodeSpec.fromHandle(hC)
          ),
          Vector(
            StaticRouteGraph
              .EdgeBinding[String](
                nodeA,
                OutcomeCategory.Succeeded,
                RouteTarget.TerminalExit(SettlementClass.Succeeded)
              ),
            StaticRouteGraph
              .EdgeBinding[String](nodeA, OutcomeCategory.Failed, RouteTarget.TerminalExit(SettlementClass.Failed)),
            StaticRouteGraph
              .EdgeBinding[String](
                nodeA,
                OutcomeCategory.Uncertain,
                RouteTarget.TerminalExit(SettlementClass.Uncertain)
              ),
            StaticRouteGraph
              .EdgeBinding[String](
                nodeB,
                OutcomeCategory.Succeeded,
                RouteTarget.TerminalExit(SettlementClass.Succeeded)
              ),
            StaticRouteGraph
              .EdgeBinding[String](nodeB, OutcomeCategory.Failed, RouteTarget.TerminalExit(SettlementClass.Failed)),
            StaticRouteGraph
              .EdgeBinding[String](
                nodeB,
                OutcomeCategory.Uncertain,
                RouteTarget.TerminalExit(SettlementClass.Uncertain)
              ),
            StaticRouteGraph
              .EdgeBinding[String](
                nodeC,
                OutcomeCategory.Succeeded,
                RouteTarget.TerminalExit(SettlementClass.Succeeded)
              ),
            StaticRouteGraph
              .EdgeBinding[String](nodeC, OutcomeCategory.Failed, RouteTarget.TerminalExit(SettlementClass.Failed)),
            StaticRouteGraph
              .EdgeBinding[String](
                nodeC,
                OutcomeCategory.Uncertain,
                RouteTarget.TerminalExit(SettlementClass.Uncertain)
              )
          )
        )
        .fold(e => fail(e.toString), identity)
      val steps = Map(
        nodeA -> RuntimeStepBinding(nodeA, areaA, beh, cls, inA, fb, isDecisionPoint = true, reversible = false),
        nodeB -> RuntimeStepBinding(nodeB, areaB, beh, cls, inB, fb, isDecisionPoint = true, reversible = true),
        nodeC -> RuntimeStepBinding(nodeC, areaB, beh, cls, inB, fb, isDecisionPoint = true, reversible = true)
      )
      val reg = StepRouteRegistry
        .create(woId, nodeA, steps, graph3, defaultNeedsPostConditioning = false)
        .fold(e => fail(e.toString), identity)

      reg.validateReworkTransition(nodeA, nodeB, Set.empty, HistorySummary()) shouldBe Right(None)
      // (false, false): self-loop on irreversible nodeA -> REJECT
      reg.validateReworkTransition(nodeA, nodeA, Set.empty, HistorySummary()) shouldBe
        Left(CoreRejectCodes.harmless(CoreRejectCodes.RouteReworkForbiddenOnIrreversibleNode))
      // (false, true): irreversible nodeA -> visited reversible nodeB -> REJECT
      reg.validateReworkTransition(nodeA, nodeB, Set(nodeB), HistorySummary()) shouldBe
        Left(CoreRejectCodes.harmless(CoreRejectCodes.RouteReworkForbiddenOnIrreversibleNode))
      // (true, false): reversible nodeB -> visited irreversible nodeA -> REJECT (Finding #1!)
      val hA2 =
        HistorySummary(Map(nodeA -> NodeSummary(2, OutcomeCategory.Succeeded, 10L, 0L, 0L, baseEpochMs, baseEpochMs)))
      reg.validateReworkTransition(nodeB, nodeA, Set(nodeA), hA2) shouldBe
        Left(CoreRejectCodes.harmless(CoreRejectCodes.RouteReworkForbiddenOnIrreversibleNode))

      // (true, true): reversible nodeB -> visited reversible nodeC -> ALLOW (incl. first rework prevVisits == 0)
      reg.validateReworkTransition(nodeB, nodeC, Set(nodeC), HistorySummary()) shouldBe Right(Some(1))
      val hC2 =
        HistorySummary(Map(nodeC -> NodeSummary(2, OutcomeCategory.Succeeded, 10L, 0L, 0L, baseEpochMs, baseEpochMs)))
      reg.validateReworkTransition(nodeB, nodeC, Set(nodeC), hC2) shouldBe Right(Some(3))
      val hMax = HistorySummary(
        Map(nodeC -> NodeSummary(Int.MaxValue, OutcomeCategory.Succeeded, 10L, 0L, 0L, baseEpochMs, baseEpochMs))
      )
      reg.validateReworkTransition(nodeB, nodeC, Set(nodeC), hMax) shouldBe Right(Some(Int.MaxValue))
      reg.validateReworkTransition(NodeId("unknown-node"), nodeA, Set.empty, HistorySummary()) shouldBe
        Left(CoreRejectCodes.harmless(s"${StepRouteRejectCodes.UnknownNode}:unknown-node"))
      reg.validateReworkTransition(nodeA, NodeId("   "), Set.empty, HistorySummary()) shouldBe
        Left(CoreRejectCodes.harmless(s"${StepRouteRejectCodes.UnknownNode}:   "))
      reg.validateReworkTransition(nodeB, NodeId("absent"), Set(NodeId("absent")), HistorySummary()) shouldBe
        Left(CoreRejectCodes.harmless(s"${StepRouteRejectCodes.UnknownNode}:absent"))
      val hNeg =
        HistorySummary(Map(nodeC -> NodeSummary(-5, OutcomeCategory.Succeeded, 10L, 0L, 0L, baseEpochMs, baseEpochMs)))
      reg.validateReworkTransition(nodeB, nodeC, Set(nodeC), hNeg) shouldBe
        Left(CoreRejectCodes.harmless(StepRouteRejectCodes.InvalidHistorySummary))

      // Valid lower boundaries (itemCount = 1L, totalAmountMinor = 0L) & exact Long.MaxValue conservation sums
      val minInput = sampleInput(pb1, 1L, 0L)
      val minEnv = HostFeedbackEnvelope(
        FeedbackId("fb-min-1"),
        eqA,
        areaA,
        EquipmentAreaBatchId("eab-min-1"),
        pb1,
        woId,
        lotId,
        nodeA,
        1L,
        HostCompletionKind.TerminalReport,
        rawFeedback = Some(fb.encode("OK_MIN").fold(e => fail(e.toString), identity)),
        uncertainReason = None,
        completedAtMillis = baseEpochMs
      )
      reg.classifyEnvelope(minEnv, minInput) shouldBe Right(
        ClassifiedFeedback.ConservedOutcomes(
          Vector(GenericOutcome(OutcomeCategory.Succeeded, 1L, 0L, "OK_MIN")),
          isDecisionPoint = true
        )
      )
      val maxItemsFb = fb.encode("EXACT_MAX_ITEMS").fold(e => fail(e.toString), identity)
      reg.classifyEnvelope(minEnv.copy(rawFeedback = Some(maxItemsFb)), sampleInput(pb1, Long.MaxValue, 1000L)) shouldBe
        Right(
          ClassifiedFeedback.ConservedOutcomes(
            Vector(
              GenericOutcome(OutcomeCategory.Succeeded, Long.MaxValue - 1L, 500L, "EXACT_MAX_ITEMS"),
              GenericOutcome(OutcomeCategory.Succeeded, 1L, 500L, "EXACT_MAX_ITEMS")
            ),
            isDecisionPoint = true
          )
        )
      val maxAmtFb = fb.encode("EXACT_MAX_AMT").fold(e => fail(e.toString), identity)
      reg.classifyEnvelope(minEnv.copy(rawFeedback = Some(maxAmtFb)), sampleInput(pb1, 10L, Long.MaxValue)) shouldBe
        Right(
          ClassifiedFeedback.ConservedOutcomes(
            Vector(
              GenericOutcome(OutcomeCategory.Succeeded, 5L, Long.MaxValue - 1L, "EXACT_MAX_AMT"),
              GenericOutcome(OutcomeCategory.Succeeded, 5L, 1L, "EXACT_MAX_AMT")
            ),
            isDecisionPoint = true
          )
        )
      val minBatch = ProcessBatch[WholeBatchInput[String], String](pb1, woId, origId, lotId, areaB, minInput)
      val matMin =
        reg.materializeDispatch(SealedDispatch(nodeB, areaB, minBatch, inB)).fold(e => fail(e.toString), identity)
      matMin.input.manifest.itemCount shouldBe 1L
      matMin.input.manifest.totalAmountMinor shouldBe 0L
    }
  }

  "CustodyDeliveryPlanner boundary & perturbation checks" should {

    "enforce every guard on canDirectAdmit, selectVacantSlotAndPartition, and updateHistorySummary" in {
      val cap = Capacity.create(100L, 500L, 50L, 2).fold(e => fail(e.toString), identity)
      val openMgr = EquipmentManagerView(
        areaA,
        cap,
        AreaAdmissionMode.Open,
        AreaOccupancyMode.Empty,
        AreaGenSyncPhase.Idle,
        usedItems = 20L,
        usedBytes = 100L,
        queuedItems = 10L,
        inFlightItems = 10L,
        queuedCount = 1,
        inFlightCount = 0,
        heldVerificationCount = 0,
        waitRatePct = 0,
        authoritativeGenerations = AuthoritativeGenerations(),
        pendingFanoutHosts = Set.empty
      )
      CustodyDeliveryPlanner.canDirectAdmit(openMgr, 30L, 400L) shouldBe true
      // Valid empty area (usedItems = 0, usedBytes = 0) + exact maxBatchItems & exact remaining headroom
      val emptyMgr = openMgr.copy(usedItems = 0L, usedBytes = 0L, queuedItems = 0L, inFlightItems = 0L, queuedCount = 0)
      CustodyDeliveryPlanner.precheckManagerAdmission(emptyMgr, 50L, 500L) shouldBe Right(())
      CustodyDeliveryPlanner.precheckManagerAdmission(openMgr.copy(usedItems = 50L), 50L, 400L) shouldBe Right(())
      CustodyDeliveryPlanner.canDirectAdmit(
        openMgr.copy(admissionMode = AreaAdmissionMode.ExcludedAwaitingSync),
        10L,
        50L
      ) shouldBe false
      CustodyDeliveryPlanner.canDirectAdmit(openMgr, 0L, 50L) shouldBe false
      CustodyDeliveryPlanner.canDirectAdmit(openMgr, 10L, 0L) shouldBe false
      CustodyDeliveryPlanner.canDirectAdmit(openMgr, 51L, 50L) shouldBe false
      CustodyDeliveryPlanner.canDirectAdmit(openMgr, 10L, 401L) shouldBe false
      CustodyDeliveryPlanner.canDirectAdmit(openMgr.copy(inFlightCount = 1), 10L, 50L) shouldBe false
      CustodyDeliveryPlanner.canDirectAdmit(openMgr.copy(usedItems = -1L), 10L, 50L) shouldBe false
      CustodyDeliveryPlanner.canDirectAdmit(openMgr.copy(usedBytes = -1L), 10L, 50L) shouldBe false
      CustodyDeliveryPlanner.canDirectAdmit(openMgr.copy(queuedCount = -1), 10L, 50L) shouldBe false
      CustodyDeliveryPlanner.canDirectAdmit(openMgr.copy(inFlightCount = -1), 10L, 50L) shouldBe false

      val dummyPoolRef = testKit.createTestProbe[CustodyPoolCommand]().ref
      val poolDesc =
        CustodyPoolDescriptor(poolIdA, CustodyZoneKind.SharedStaging, None, Vector(slot1), Vector(part1), dummyPoolRef)
      val basePoolView = samplePoolView(poolIdA)
      CustodyDeliveryPlanner.selectVacantSlotAndPartition(poolDesc, basePoolView, 10L) shouldBe Some((slot1, part1))
      CustodyDeliveryPlanner.selectVacantSlotAndPartition(poolDesc, basePoolView, 0L) shouldBe None
      CustodyDeliveryPlanner.selectVacantSlotAndPartition(
        poolDesc,
        basePoolView.copy(occupiedSlots = 2L),
        10L
      ) shouldBe None
      CustodyDeliveryPlanner.selectVacantSlotAndPartition(
        poolDesc,
        basePoolView.copy(occupiedSlots = -1L),
        10L
      ) shouldBe None
      CustodyDeliveryPlanner.selectVacantSlotAndPartition(
        poolDesc,
        basePoolView.copy(reservedItems = -1L),
        10L
      ) shouldBe None
      CustodyDeliveryPlanner.selectVacantSlotAndPartition(
        poolDesc,
        basePoolView.copy(partitions = Map.empty),
        10L
      ) shouldBe None
      val fullPart = CustodyPartitionSnapshot(part1, 2L, 100L, 1L, 1L, 10L, 10L, 0L, 0L)
      CustodyDeliveryPlanner.selectVacantSlotAndPartition(
        poolDesc,
        basePoolView.copy(partitions = Map(part1 -> fullPart)),
        10L
      ) shouldBe None
      val tightItemPart = CustodyPartitionSnapshot(part1, 2L, 15L, 0L, 0L, 10L, 0L, 0L, 0L)
      CustodyDeliveryPlanner.selectVacantSlotAndPartition(
        poolDesc,
        basePoolView.copy(partitions = Map(part1 -> tightItemPart)),
        6L
      ) shouldBe None

      // updateHistorySummary Uncertain + saturating 64-bit & 32-bit overflow protection
      val hUnc = CustodyDeliveryPlanner.updateHistorySummary(
        HistorySummary(),
        nodeA,
        SettlementClass.Uncertain,
        7L,
        baseEpochMs
      )
      hUnc.entries(nodeA).totalUncertain shouldBe 7L
      hUnc.entries(nodeA).lastCategory shouldBe OutcomeCategory.Uncertain
      val hSatSeed = HistorySummary(
        Map(
          nodeA -> NodeSummary(
            Int.MaxValue,
            OutcomeCategory.Succeeded,
            Long.MaxValue - 2L,
            0L,
            0L,
            baseEpochMs,
            baseEpochMs
          )
        )
      )
      val hSat = CustodyDeliveryPlanner.updateHistorySummary(
        hSatSeed,
        nodeA,
        SettlementClass.Succeeded,
        10L,
        baseEpochMs + 100L
      )
      hSat.entries(nodeA).visitCount shouldBe Int.MaxValue
      hSat.entries(nodeA).totalSucceeded shouldBe Long.MaxValue
      val hZero =
        CustodyDeliveryPlanner.updateHistorySummary(hUnc, nodeA, SettlementClass.Succeeded, -5L, baseEpochMs + 200L)
      hZero.entries(nodeA).totalSucceeded shouldBe 0L

      // I-11 raw-ID locationRef parity and multi-slot exclusion
      CustodyDeliveryPlanner.poolLocationRef(poolIdA) shouldBe CustodyLocationRef(poolIdA.value)
      CustodyDeliveryPlanner.areaInputLocationRef(areaA) shouldBe CustodyLocationRef(areaA.value)
      CustodyDeliveryPlanner.hostLocationRef(areaA, eqA) shouldBe CustodyLocationRef(
        s"host:${areaA.value}:${eqA.value}"
      )
      val slotProbe = testKit.createTestProbe[CustodyPoolCommand]()
      val multiSlotDesc =
        CustodyPoolDescriptor(
          poolIdA,
          CustodyZoneKind.SharedStaging,
          None,
          Vector(slot1, CustodySlotId("slot-2")),
          Vector(part1),
          slotProbe.ref
        )
      CustodyDeliveryPlanner.selectVacantSlotAndPartition(
        multiSlotDesc,
        basePoolView,
        10L,
        excludeSlotIds = Set(slot1)
      ) shouldBe Some((CustodySlotId("slot-2"), part1))

      // rankStagedEntriesForArea: context-affinity tie-breaker (Some vs None) & nowMillis == 0L lower boundary
      val pbAlpha = ProcessBatchId("pb-aff-alpha")
      val pbBeta = ProcessBatchId("pb-aff-beta")
      val ctxAlpha = ActiveBatchContext(
        woId,
        origId,
        lotId,
        pbAlpha,
        nodeA,
        areaA,
        ExecutionTokenId("et-aff-1"),
        sampleInput(pbAlpha, 5L, 0L),
        64L,
        GroupKey("g-alpha"),
        5L,
        None
      )
      val ctxBeta = ctxAlpha.copy(
        processBatchId = pbBeta,
        input = sampleInput(pbBeta, 5L, 0L),
        groupKey = GroupKey("g-beta")
      )
      val affEntries = Vector(
        StagedCustodyEntry(
          poolIdA,
          slot1,
          part1,
          CustodyEntryId("e-aff-a"),
          CustodyKey("k-aff-a"),
          ctxAlpha,
          nodeB,
          areaB,
          0L,
          StagedCustodyPurpose.BufferedForArea
        ),
        StagedCustodyEntry(
          poolIdA,
          CustodySlotId("slot-2"),
          part1,
          CustodyEntryId("e-aff-b"),
          CustodyKey("k-aff-b"),
          ctxBeta,
          nodeB,
          areaB,
          0L,
          StagedCustodyPurpose.BufferedForArea
        )
      )
      CustodyDeliveryPlanner
        .rankStagedEntriesForArea(affEntries, areaB, Some(GroupKey("g-beta")), 0L)
        .fold(e => fail(e.toString), _.map(_.batch.processBatchId)) shouldBe Vector(pbBeta, pbAlpha)
      CustodyDeliveryPlanner
        .rankStagedEntriesForArea(affEntries, areaB, None, 0L)
        .fold(e => fail(e.toString), _.map(_.batch.processBatchId)) shouldBe Vector(pbAlpha, pbBeta)

      // validateReBatchSourceTotals / validateReBatchTargetTotals: 0L amount, -1L expectedAmount, exact Long.MaxValue
      val srcZeroA = ReBatchSourceSpec(poolIdA, slot1, CustodyEntryId("e-z1"), pb1, woId, lotId, 10L, 0L)
      val tgtZeroA = ReBatchTargetSpec(poolIdA, ProcessBatchId("pb-zt1"), woId, lotId, 10L, 0L)
      CustodyDeliveryPlanner.validateReBatchSourceTotals(Vector(srcZeroA), 10L, 0L) shouldBe Right(())
      CustodyDeliveryPlanner.validateReBatchTargetTotals(Vector(tgtZeroA), 10L, 0L) shouldBe Right(())
      CustodyDeliveryPlanner.validateReBatchSourceTotals(Vector(srcZeroA), 10L, -1L) shouldBe
        Left(CoreRejectCodes.harmless(CustodyReBatchRejectCodes.NegativeAmount))
      val srcMaxA = srcZeroA.copy(itemCount = Long.MaxValue - 1L, amountMinor = Long.MaxValue - 1L)
      val srcMaxB = ReBatchSourceSpec(
        poolIdA,
        CustodySlotId("slot-2"),
        CustodyEntryId("e-z2"),
        ProcessBatchId("pb-z2"),
        woId,
        lotId,
        1L,
        1L
      )
      CustodyDeliveryPlanner.validateReBatchSourceTotals(
        Vector(srcMaxA, srcMaxB),
        Long.MaxValue,
        Long.MaxValue
      ) shouldBe Right(())
    }
  }

  "ActorBackedConveyanceExecutor" should {

    "handle success, unknown target, reject Left, and ask timeout across host, pool, and area-input bindings" in {
      val hostSrc = TransferSourceBinding.FromEquipmentHost(
        areaA,
        eqA,
        EquipmentAreaBatchId("eab-1"),
        1L,
        pb1,
        needsPostConditioning = false,
        leaseExpiresAtMillis = baseEpochMs + 10000L
      )
      val poolSrc =
        TransferSourceBinding.FromCustodyPool(poolIdA, slot1, CustodyEntryId("ent-1"), CustodyKey("ck-1"), pb1)
      val poolDst = TransferDestBindingSpec.ToCustodyPool[WholeBatchInput[String]](
        poolIdB,
        slot1,
        part1,
        CustodyEntryId("ent-2"),
        nodeB,
        areaB,
        StagedCustodyPurpose.BufferedForArea
      )
      val reg = AreaBatchRegistration(
        ProcessBatch[WholeBatchInput[String], String](pb1, woId, origId, lotId, areaB, sampleInput(pb1, 10L, 1000L)),
        128L,
        GroupKey("g1")
      )
      val areaDst = TransferDestBindingSpec.ToAreaInput[WholeBatchInput[String]](areaB, eqB, reg, 1L, None)
      val acqReq = ConveyanceAcquireRequest(
        TransferId("xf-1"),
        pb1,
        woId,
        lotId,
        10L,
        1000L,
        CustodyDeliveryPlanner.hostLocationRef(areaA, eqA),
        CustodyDeliveryPlanner.poolLocationRef(poolIdB),
        CustodyReservationId("res-1"),
        attemptEpoch = 1L,
        conveyanceUnitId = None
      )
      val poolAcqReq = acqReq.copy(sourceLocation = CustodyDeliveryPlanner.poolLocationRef(poolIdA))
      val depReq = ConveyanceDepositRequest(
        TransferId("xf-1"),
        pb1,
        woId,
        lotId,
        10L,
        1000L,
        CustodyDeliveryPlanner.hostLocationRef(areaA, eqA),
        CustodyDeliveryPlanner.poolLocationRef(poolIdB),
        CustodyReservationId("res-1"),
        CustodyKey("ck-1"),
        attemptEpoch = 1L,
        divertCount = 0L,
        conveyanceUnitId = None
      )
      val areaDepReq = depReq.copy(destLocation = CustodyDeliveryPlanner.areaInputLocationRef(areaB))

      // 1. Unknown host / pool / area fail closed
      val emptyExec = new ActorBackedConveyanceExecutor[WholeBatchInput[String], String](
        hostSrc,
        new AtomicReference(poolDst),
        Map.empty,
        Map.empty,
        Map.empty,
        200.millis,
        () => baseEpochMs
      )
      emptyExec.acquire(acqReq).futureValue shouldBe
        ConveyanceAcquireResult.AcquireFault(CustodyDeliveryRejectCodes.UnknownHost)
      emptyExec.deposit(depReq).futureValue shouldBe
        ConveyanceDepositResult.DepositFault(CustodyDeliveryRejectCodes.UnknownPool)
      emptyExec.updateDestination(areaDst)
      emptyExec.deposit(areaDepReq).futureValue shouldBe
        ConveyanceDepositResult.DepositFault(CustodyDeliveryRejectCodes.UnknownArea)
      // Binding-parity fail-closed perturbation table across host/pool/area-input (Finding #4, R-36)
      emptyExec.acquire(acqReq.copy(sourceLocation = CustodyLocationRef("host:wrong:eq"))).futureValue shouldBe
        ConveyanceAcquireResult.AcquireFault(CustodyDeliveryRejectCodes.ConveyanceBindingMismatch)
      // Next-hop RouteEdge.convert legitimately mints a new destination ProcessBatchId while FromEquipmentHost
      // carries the completed source batch ID; blank sourceProcessBatchId MUST still fail closed.
      emptyExec.acquire(acqReq.copy(processBatchId = ProcessBatchId("pb-other"))).futureValue shouldBe
        ConveyanceAcquireResult.AcquireFault(CustodyDeliveryRejectCodes.UnknownHost)
      new ActorBackedConveyanceExecutor[WholeBatchInput[String], String](
        hostSrc.copy(sourceProcessBatchId = ProcessBatchId("   ")),
        new AtomicReference(poolDst),
        Map.empty,
        Map.empty,
        Map.empty,
        200.millis,
        () => baseEpochMs
      ).acquire(acqReq).futureValue shouldBe
        ConveyanceAcquireResult.AcquireFault(CustodyDeliveryRejectCodes.ConveyanceBindingMismatch)
      emptyExec
        .deposit(areaDepReq.copy(destLocation = CustodyDeliveryPlanner.areaInputLocationRef(areaA)))
        .futureValue shouldBe ConveyanceDepositResult.DepositFault(CustodyDeliveryRejectCodes.ConveyanceBindingMismatch)
      Vector(
        areaDst.copy(areaId = AreaId("   ")),
        areaDst.copy(
          registration = reg.copy(processBatch = reg.processBatch.copy(targetAreaId = areaA))
        ),
        areaDst.copy(
          registration = reg.copy(processBatch = reg.processBatch.copy(processBatchId = ProcessBatchId("pb-other")))
        ),
        areaDst.copy(
          registration = reg.copy(
            processBatch = reg.processBatch.copy(input = sampleInput(ProcessBatchId("   "), 10L, 1000L))
          )
        ),
        areaDst.copy(
          registration = reg.copy(
            processBatch = reg.processBatch.copy(input = sampleInput(ProcessBatchId("pb-m-diff"), 10L, 1000L))
          )
        ),
        areaDst.copy(
          registration = reg.copy(processBatch = reg.processBatch.copy(workOrderId = WorkOrderId("wo-other")))
        ),
        areaDst.copy(
          registration = reg.copy(processBatch = reg.processBatch.copy(lotId = LotId("lot-other")))
        ),
        areaDst.copy(
          registration = reg.copy(
            processBatch = reg.processBatch.copy(
              input = WholeBatchInput(
                "payload",
                BatchManifest(pb1, origId, LotId("lot-m-diff"), 10L, 1000L, Vector.empty)
              )
            )
          )
        ),
        areaDst.copy(
          registration = reg.copy(processBatch = reg.processBatch.copy(input = sampleInput(pb1, 9L, 1000L)))
        ),
        areaDst.copy(
          registration = reg.copy(processBatch = reg.processBatch.copy(input = sampleInput(pb1, 10L, 999L)))
        )
      ).foreach { badAreaDst =>
        val mismatchExec = new ActorBackedConveyanceExecutor[WholeBatchInput[String], String](
          hostSrc,
          new AtomicReference(badAreaDst),
          Map.empty,
          Map.empty,
          Map.empty,
          200.millis,
          () => baseEpochMs
        )
        mismatchExec.deposit(areaDepReq).futureValue shouldBe
          ConveyanceDepositResult.DepositFault(CustodyDeliveryRejectCodes.ConveyanceBindingMismatch)
      }
      // Same-value invalid quantities (0L items / -1L amount) on ToAreaInput fail closed
      val zeroItemReg = AreaBatchRegistration(
        ProcessBatch[WholeBatchInput[String], String](pb1, woId, origId, lotId, areaB, sampleInput(pb1, 0L, 1000L)),
        128L,
        GroupKey("g1")
      )
      new ActorBackedConveyanceExecutor[WholeBatchInput[String], String](
        hostSrc,
        new AtomicReference(areaDst.copy(registration = zeroItemReg)),
        Map.empty,
        Map.empty,
        Map.empty,
        200.millis,
        () => baseEpochMs
      ).deposit(areaDepReq.copy(itemCount = 0L)).futureValue shouldBe
        ConveyanceDepositResult.DepositFault(CustodyDeliveryRejectCodes.ConveyanceBindingMismatch)
      val negAmtReg = AreaBatchRegistration(
        ProcessBatch[WholeBatchInput[String], String](pb1, woId, origId, lotId, areaB, sampleInput(pb1, 10L, -1L)),
        128L,
        GroupKey("g1")
      )
      new ActorBackedConveyanceExecutor[WholeBatchInput[String], String](
        hostSrc,
        new AtomicReference(areaDst.copy(registration = negAmtReg)),
        Map.empty,
        Map.empty,
        Map.empty,
        200.millis,
        () => baseEpochMs
      ).deposit(areaDepReq.copy(amountMinor = -1L)).futureValue shouldBe
        ConveyanceDepositResult.DepositFault(CustodyDeliveryRejectCodes.ConveyanceBindingMismatch)
      // Symmetric binding perturbations across all 4 bindings (Finding #4)
      Vector(
        hostSrc.copy(equipmentAreaBatchId = EquipmentAreaBatchId("  ")),
        hostSrc.copy(taskRunEpoch = 0L),
        hostSrc.copy(leaseExpiresAtMillis = 0L)
      ).foreach { badHost =>
        new ActorBackedConveyanceExecutor[WholeBatchInput[String], String](
          badHost,
          new AtomicReference(poolDst),
          Map.empty,
          Map.empty,
          Map.empty,
          200.millis,
          () => baseEpochMs
        ).acquire(acqReq).futureValue shouldBe
          ConveyanceAcquireResult.AcquireFault(CustodyDeliveryRejectCodes.ConveyanceBindingMismatch)
      }
      Vector(
        acqReq.copy(transferId = TransferId("  ")),
        acqReq.copy(reservationId = CustodyReservationId("  ")),
        acqReq.copy(destLocation = CustodyLocationRef("  ")),
        acqReq.copy(workOrderId = WorkOrderId("  ")),
        acqReq.copy(lotId = LotId("  ")),
        acqReq.copy(itemCount = 0L),
        acqReq.copy(amountMinor = -1L),
        acqReq.copy(attemptEpoch = 0L),
        acqReq.copy(conveyanceUnitId = Some(ConveyanceUnitId("  ")))
      ).foreach { badReq =>
        emptyExec.acquire(badReq).futureValue shouldBe
          ConveyanceAcquireResult.AcquireFault(CustodyDeliveryRejectCodes.ConveyanceBindingMismatch)
      }
      // Same-value blank-ID unmasking on hostSrc.{areaId, equipmentId} and poolSrc.poolId (R-36)
      new ActorBackedConveyanceExecutor[WholeBatchInput[String], String](
        hostSrc.copy(areaId = AreaId("   ")),
        new AtomicReference(poolDst),
        Map.empty,
        Map.empty,
        Map.empty,
        200.millis,
        () => baseEpochMs
      ).acquire(acqReq.copy(sourceLocation = CustodyDeliveryPlanner.hostLocationRef(AreaId("   "), eqA)))
        .futureValue shouldBe
        ConveyanceAcquireResult.AcquireFault(CustodyDeliveryRejectCodes.ConveyanceBindingMismatch)
      new ActorBackedConveyanceExecutor[WholeBatchInput[String], String](
        hostSrc.copy(equipmentId = EquipmentId("   ")),
        new AtomicReference(poolDst),
        Map.empty,
        Map.empty,
        Map.empty,
        200.millis,
        () => baseEpochMs
      ).acquire(acqReq.copy(sourceLocation = CustodyDeliveryPlanner.hostLocationRef(areaA, EquipmentId("   "))))
        .futureValue shouldBe
        ConveyanceAcquireResult.AcquireFault(CustodyDeliveryRejectCodes.ConveyanceBindingMismatch)
      new ActorBackedConveyanceExecutor[WholeBatchInput[String], String](
        poolSrc.copy(poolId = CustodyPoolId("   ")),
        new AtomicReference(poolDst),
        Map.empty,
        Map.empty,
        Map.empty,
        200.millis,
        () => baseEpochMs
      ).acquire(poolAcqReq.copy(sourceLocation = CustodyDeliveryPlanner.poolLocationRef(CustodyPoolId("   "))))
        .futureValue shouldBe
        ConveyanceAcquireResult.AcquireFault(CustodyDeliveryRejectCodes.ConveyanceBindingMismatch)
      Vector(
        poolSrc.copy(slotId = CustodySlotId("  ")),
        poolSrc.copy(entryId = CustodyEntryId("  ")),
        poolSrc.copy(custodyKey = CustodyKey("  ")),
        poolSrc.copy(sourceProcessBatchId = ProcessBatchId("pb-wrong"))
      ).foreach { badPoolSrc =>
        new ActorBackedConveyanceExecutor[WholeBatchInput[String], String](
          badPoolSrc,
          new AtomicReference(poolDst),
          Map.empty,
          Map.empty,
          Map.empty,
          200.millis,
          () => baseEpochMs
        ).acquire(poolAcqReq).futureValue shouldBe
          ConveyanceAcquireResult.AcquireFault(CustodyDeliveryRejectCodes.ConveyanceBindingMismatch)
      }
      // Full isValidDepositEnvelope single-field perturbation table + same-value blank poolDst.poolId & areaDst.areaId
      emptyExec.updateDestination(poolDst)
      Vector(
        depReq.copy(transferId = TransferId("  ")),
        depReq.copy(processBatchId = ProcessBatchId("  ")),
        depReq.copy(workOrderId = WorkOrderId("  ")),
        depReq.copy(lotId = LotId("  ")),
        depReq.copy(itemCount = 0L),
        depReq.copy(amountMinor = -1L),
        depReq.copy(sourceLocation = CustodyLocationRef("  ")),
        depReq.copy(destLocation = CustodyLocationRef("  ")),
        depReq.copy(reservationId = CustodyReservationId("  ")),
        depReq.copy(custodyKey = CustodyKey("  ")),
        depReq.copy(attemptEpoch = 0L),
        depReq.copy(divertCount = -1L),
        depReq.copy(conveyanceUnitId = Some(ConveyanceUnitId("  ")))
      ).foreach { badDep =>
        emptyExec.deposit(badDep).futureValue shouldBe
          ConveyanceDepositResult.DepositFault(CustodyDeliveryRejectCodes.ConveyanceBindingMismatch)
      }
      new ActorBackedConveyanceExecutor[WholeBatchInput[String], String](
        hostSrc,
        new AtomicReference(poolDst.copy(poolId = CustodyPoolId("   "))),
        Map.empty,
        Map.empty,
        Map.empty,
        200.millis,
        () => baseEpochMs
      ).deposit(depReq.copy(destLocation = CustodyDeliveryPlanner.poolLocationRef(CustodyPoolId("   "))))
        .futureValue shouldBe
        ConveyanceDepositResult.DepositFault(CustodyDeliveryRejectCodes.ConveyanceBindingMismatch)
      new ActorBackedConveyanceExecutor[WholeBatchInput[String], String](
        hostSrc,
        new AtomicReference(areaDst.copy(areaId = AreaId("   "))),
        Map.empty,
        Map.empty,
        Map.empty,
        200.millis,
        () => baseEpochMs
      ).deposit(areaDepReq.copy(destLocation = CustodyDeliveryPlanner.areaInputLocationRef(AreaId("   "))))
        .futureValue shouldBe
        ConveyanceDepositResult.DepositFault(CustodyDeliveryRejectCodes.ConveyanceBindingMismatch)
      Vector[TransferDestBindingSpec[WholeBatchInput[String]]](
        poolDst.copy(slotId = CustodySlotId("  ")),
        poolDst.copy(partitionId = CustodyPartitionId("  ")),
        poolDst.copy(entryId = CustodyEntryId("  ")),
        poolDst.copy(targetNode = NodeId("  ")),
        poolDst.copy(targetAreaId = AreaId("  "))
      ).foreach { badPoolDst =>
        new ActorBackedConveyanceExecutor[WholeBatchInput[String], String](
          hostSrc,
          new AtomicReference(badPoolDst),
          Map.empty,
          Map.empty,
          Map.empty,
          200.millis,
          () => baseEpochMs
        ).deposit(depReq).futureValue shouldBe
          ConveyanceDepositResult.DepositFault(CustodyDeliveryRejectCodes.ConveyanceBindingMismatch)
      }
      Vector(
        areaDst.copy(targetEquipmentId = EquipmentId("  ")),
        areaDst.copy(registration = reg.copy(byteSize = 0L)),
        areaDst.copy(registration = reg.copy(groupKey = GroupKey("  "))),
        areaDst.copy(priorityTier = -1L),
        areaDst.copy(deadlineMillis = Some(-1L)),
        areaDst.copy(
          registration = reg.copy(
            processBatch = reg.processBatch.copy(
              originalLotId = OriginalLotId("  "),
              input = WholeBatchInput(
                "payload",
                BatchManifest(pb1, OriginalLotId("  "), lotId, 10L, 1000L, Vector.empty)
              )
            )
          )
        ),
        areaDst.copy(
          registration = reg.copy(
            processBatch = reg.processBatch.copy(
              input = WholeBatchInput(
                "payload",
                BatchManifest(pb1, OriginalLotId("orig-mismatch"), lotId, 10L, 1000L, Vector.empty)
              )
            )
          )
        )
      ).foreach { badAreaDst =>
        new ActorBackedConveyanceExecutor[WholeBatchInput[String], String](
          hostSrc,
          new AtomicReference(badAreaDst),
          Map.empty,
          Map.empty,
          Map.empty,
          200.millis,
          () => baseEpochMs
        ).deposit(areaDepReq).futureValue shouldBe
          ConveyanceDepositResult.DepositFault(CustodyDeliveryRejectCodes.ConveyanceBindingMismatch)
      }
      emptyExec.updateDestination(poolDst)
      emptyExec
        .deposit(depReq.copy(destLocation = CustodyDeliveryPlanner.poolLocationRef(poolIdA)))
        .futureValue shouldBe
        ConveyanceDepositResult.DepositFault(CustodyDeliveryRejectCodes.ConveyanceBindingMismatch)

      // monitorTransit happy paths (with & without optional fields) + full single-field perturbation table
      val validTransit = ConveyanceTransitRequest(
        TransferId("xf-1"),
        pb1,
        woId,
        lotId,
        10L,
        1000L,
        CustodyLocationRef("a"),
        CustodyLocationRef("b"),
        Some(CustodyReservationId("res-1")),
        attemptEpoch = 1L,
        divertCount = 0L,
        conveyanceUnitId = None
      )
      emptyExec.monitorTransit(validTransit).futureValue shouldBe ConveyanceTransitResult.TransitTrackingActive
      emptyExec
        .monitorTransit(
          validTransit.copy(
            amountMinor = 0L,
            reservationId = None,
            conveyanceUnitId = Some(ConveyanceUnitId("agv-1"))
          )
        )
        .futureValue shouldBe ConveyanceTransitResult.TransitTrackingActive
      Vector(
        validTransit.copy(transferId = TransferId("  ")),
        validTransit.copy(processBatchId = ProcessBatchId("  ")),
        validTransit.copy(workOrderId = WorkOrderId("  ")),
        validTransit.copy(lotId = LotId("  ")),
        validTransit.copy(itemCount = 0L),
        validTransit.copy(amountMinor = -1L),
        validTransit.copy(sourceLocation = CustodyLocationRef("  ")),
        validTransit.copy(destLocation = CustodyLocationRef("  ")),
        validTransit.copy(reservationId = Some(CustodyReservationId("  "))),
        validTransit.copy(attemptEpoch = 0L),
        validTransit.copy(divertCount = -1L),
        validTransit.copy(conveyanceUnitId = Some(ConveyanceUnitId("  ")))
      ).foreach { badTransit =>
        emptyExec.monitorTransit(badTransit).futureValue shouldBe
          ConveyanceTransitResult.InTransitFault(CustodyDeliveryRejectCodes.ConveyanceBindingMismatch)
      }

      val emptyPoolSrcExec = new ActorBackedConveyanceExecutor[WholeBatchInput[String], String](
        poolSrc,
        new AtomicReference(poolDst),
        Map.empty,
        Map.empty,
        Map.empty,
        200.millis,
        () => baseEpochMs
      )
      emptyPoolSrcExec.acquire(poolAcqReq).futureValue shouldBe
        ConveyanceAcquireResult.AcquireFault(CustodyDeliveryRejectCodes.UnknownPool)
      emptyPoolSrcExec
        .acquire(poolAcqReq.copy(sourceLocation = CustodyDeliveryPlanner.poolLocationRef(poolIdB)))
        .futureValue shouldBe ConveyanceAcquireResult.AcquireFault(CustodyDeliveryRejectCodes.ConveyanceBindingMismatch)

      // 2. Actor Left(err), command-payload verification (Finding #6), & ask timeout across all 4 methods
      val mode = new AtomicReference[String]("REJECT")
      val lastDeparted = new AtomicReference[Option[ReportMaterialDeparted[WholeBatchInput[String], String]]](None)
      val lastWithdraw = new AtomicReference[Option[WithdrawEntryCommand]](None)
      val lastDeposit = new AtomicReference[Option[ConfirmDepositCommand]](None)
      val lastReg = new AtomicReference[Option[RegisterBatchCommand[WholeBatchInput[String], String]]](None)
      val stubHost = testKit.spawn(Behaviors.receiveMessage[EquipmentHostCommand[WholeBatchInput[String], String]] {
        case r: ReportMaterialDeparted[WholeBatchInput[String], String] =>
          lastDeparted.set(Some(r))
          mode.get() match {
            case "REJECT" => r.replyTo ! Left(CoreRejectCodes.harmless("HOST_DEP_REJECT"))
            case "TIMEOUT" => ()
            case _ =>
              r.replyTo ! Right(OccupancyTransitionReply.Applied(OccupancyLifecycle(), capacityReleased = true))
          }
          Behaviors.same
        case _ => Behaviors.same
      })
      val stubPool = testKit.spawn(Behaviors.receiveMessage[CustodyPoolCommand] {
        case c: WithdrawEntryCommand =>
          lastWithdraw.set(Some(c))
          mode.get() match {
            case "REJECT" => c.replyTo ! Left(CoreRejectCodes.harmless("POOL_WD_REJECT"))
            case "TIMEOUT" => ()
            case _ => c.replyTo ! Right(samplePoolView(poolIdA))
          }
          Behaviors.same
        case c: ConfirmDepositCommand =>
          lastDeposit.set(Some(c))
          mode.get() match {
            case "REJECT" => c.replyTo ! Left(CoreRejectCodes.harmless("POOL_DEP_REJECT"))
            case "TIMEOUT" => ()
            case _ => c.replyTo ! Right(samplePoolView(poolIdB))
          }
          Behaviors.same
        case _ => Behaviors.same
      })
      val stubMgr = testKit.spawn(Behaviors.receiveMessage[EquipmentManagerCommand[WholeBatchInput[String], String]] {
        case c: RegisterBatchCommand[WholeBatchInput[String], String] =>
          lastReg.set(Some(c))
          mode.get() match {
            case "REJECT" => c.replyTo ! Left(CoreRejectCodes.harmless("AREA_REG_REJECT"))
            case "TIMEOUT" => ()
            case _ =>
              c.replyTo ! Right(
                EquipmentManagerView(
                  areaB,
                  Capacity.create(100L, 1000L, 50L, 4).fold(e => fail(e.toString), identity),
                  AreaAdmissionMode.Open,
                  AreaOccupancyMode.QueuedOnly,
                  AreaGenSyncPhase.Idle,
                  10L,
                  128L,
                  10L,
                  0L,
                  1,
                  0,
                  0,
                  0,
                  AuthoritativeGenerations(),
                  Set.empty
                )
              )
          }
          Behaviors.same
        case _ => Behaviors.same
      })
      val poolsMap = Map(
        poolIdA -> CustodyPoolDescriptor(
          poolIdA,
          CustodyZoneKind.SharedStaging,
          None,
          Vector(slot1),
          Vector(part1),
          stubPool
        ),
        poolIdB -> CustodyPoolDescriptor(
          poolIdB,
          CustodyZoneKind.SharedStaging,
          None,
          Vector(slot1),
          Vector(part1),
          stubPool
        )
      )
      val hostExec = new ActorBackedConveyanceExecutor[WholeBatchInput[String], String](
        hostSrc,
        new AtomicReference(poolDst),
        Map((areaA, eqA) -> stubHost),
        Map(areaB -> stubMgr),
        poolsMap,
        150.millis,
        () => baseEpochMs
      )
      val poolExec = new ActorBackedConveyanceExecutor[WholeBatchInput[String], String](
        poolSrc,
        new AtomicReference(areaDst),
        Map.empty,
        Map(areaB -> stubMgr),
        poolsMap,
        150.millis,
        () => baseEpochMs
      )

      hostExec.acquire(acqReq).futureValue shouldBe ConveyanceAcquireResult.AcquireFault("HOST_DEP_REJECT")
      hostExec.deposit(depReq).futureValue shouldBe ConveyanceDepositResult.DepositFault("POOL_DEP_REJECT")
      poolExec.acquire(poolAcqReq).futureValue shouldBe ConveyanceAcquireResult.AcquireFault("POOL_WD_REJECT")
      poolExec.deposit(areaDepReq).futureValue shouldBe ConveyanceDepositResult.DepositFault("AREA_REG_REJECT")

      mode.set("OK")
      hostExec.acquire(acqReq.copy(conveyanceUnitId = Some(ConveyanceUnitId("agv-1")))).futureValue shouldBe
        ConveyanceAcquireResult.Acquired(sourceDepartureConfirmed = true)
      val capDep = lastDeparted.get().getOrElse(fail("Expected ReportMaterialDeparted"))
      capDep.event shouldBe MaterialDeparted(eqA, EquipmentAreaBatchId("eab-1"), 1L, false, baseEpochMs)
      capDep.custodyHandoff shouldBe Some(
        CustodyHandoffProof.ReservedDestination(
          CustodyReservationId("res-1"),
          CustodyDeliveryPlanner.poolLocationRef(poolIdB),
          pb1,
          EquipmentAreaBatchId("eab-1"),
          baseEpochMs + 10000L
        )
      )
      hostExec.deposit(depReq.copy(conveyanceUnitId = Some(ConveyanceUnitId("agv-1")))).futureValue shouldBe
        ConveyanceDepositResult.DepositConfirmed("ent-2")
      val capConf = lastDeposit.get().getOrElse(fail("Expected ConfirmDepositCommand"))
      capConf.duplicateCustodyElsewhere shouldBe false
      capConf.depositedItemCount shouldBe 10L
      capConf.depositedAmountMinor shouldBe 1000L
      poolExec.acquire(poolAcqReq).futureValue shouldBe ConveyanceAcquireResult.Acquired(sourceDepartureConfirmed =
        true
      )
      val capWd = lastWithdraw.get().getOrElse(fail("Expected WithdrawEntryCommand"))
      capWd.destinationAuthorized shouldBe true
      capWd.withdrawnItemCount shouldBe 10L
      capWd.withdrawnAmountMinor shouldBe 1000L
      poolExec.updateDestination(areaDst.copy(priorityTier = 0L, deadlineMillis = Some(0L)))
      poolExec.deposit(areaDepReq).futureValue shouldBe
        ConveyanceDepositResult.DepositConfirmed(s"area-intake:${areaB.value}:${pb1.value}")
      val capReg = lastReg.get().getOrElse(fail("Expected RegisterBatchCommand"))
      capReg.targetEquipmentId shouldBe eqB
      capReg.priorityTier shouldBe 0L
      capReg.deadlineMillis shouldBe Some(0L)

      // Valid lower boundaries: itemCount = 1L, amountMinor = 0L, byteSize = 1L
      val minReg = AreaBatchRegistration(
        ProcessBatch[WholeBatchInput[String], String](pb1, woId, origId, lotId, areaB, sampleInput(pb1, 1L, 0L)),
        1L,
        GroupKey("g1")
      )
      poolExec.updateDestination(areaDst.copy(registration = minReg))
      poolExec.deposit(areaDepReq.copy(itemCount = 1L, amountMinor = 0L)).futureValue shouldBe
        ConveyanceDepositResult.DepositConfirmed(s"area-intake:${areaB.value}:${pb1.value}")
      poolExec.updateDestination(areaDst)

      mode.set("TIMEOUT")
      val askFailPrefix = s"${CustodyDeliveryRejectCodes.ConveyanceAskFailed}:"
      def assertAskTimeoutDetail(reason: String): Unit = {
        reason.take(askFailPrefix.length) shouldBe askFailPrefix
        val detail = reason.drop(askFailPrefix.length)
        detail.trim.nonEmpty shouldBe true
        detail should not be "TimeoutException"
        detail should not be "AskTimeoutException"
        detail.contains("timed out") shouldBe true
      }
      hostExec.acquire(acqReq).futureValue match {
        case ConveyanceAcquireResult.AcquireFault(r) => assertAskTimeoutDetail(r)
        case other => fail(s"Expected AcquireFault, got $other")
      }
      hostExec.deposit(depReq).futureValue match {
        case ConveyanceDepositResult.DepositFault(r) => assertAskTimeoutDetail(r)
        case other => fail(s"Expected DepositFault, got $other")
      }
      poolExec.acquire(poolAcqReq).futureValue match {
        case ConveyanceAcquireResult.AcquireFault(r) => assertAskTimeoutDetail(r)
        case other => fail(s"Expected AcquireFault, got $other")
      }
      poolExec.deposit(areaDepReq).futureValue match {
        case ConveyanceDepositResult.DepositFault(r) => assertAskTimeoutDetail(r)
        case other => fail(s"Expected DepositFault, got $other")
      }
    }
  }
}

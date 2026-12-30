package net.imadz.monarch.persistence.custody

import akka.actor.testkit.typed.scaladsl.ScalaTestWithActorTestKit
import akka.actor.typed.scaladsl.Behaviors
import akka.persistence.testkit.scaladsl.EventSourcedBehaviorTestKit
import com.typesafe.config.ConfigFactory
import net.imadz.monarch.domain._
import net.imadz.monarch.persistence.custody.CustodyPoolCommand._
import net.imadz.monarch.persistence.lot._
import net.imadz.monarch.persistence.readside.{
  AggregateKind,
  IngestEnvelopeContext,
  InvariantValidator,
  JournalEventPayload,
  ProjectionEnvelope,
  ProjectionOutcome,
  ReadSideFold,
  ReadSideProjectionState
}
import org.scalatest.concurrent.ScalaFutures
import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpecLike

import java.nio.charset.StandardCharsets.UTF_8
import java.time.Instant
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.atomic.{AtomicInteger, AtomicLong, AtomicReference}
import scala.concurrent.duration._
import scala.jdk.CollectionConverters._

/** Hardening tests for `ActorBackedReBatchExecutor` covering ReadSide `I-10` Split->Split & Split->Merge lineage
  * conservation (Finding #1), pre-consume zero-destruction guards (Finding #5), multi-target materialization, and
  * sibling ask-timeout / failure branches (`R-14`, `R-26`, `R-35`, `R-36`).
  */
final class CustodyDeliveryReBatchHardeningSpec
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

  private def assertReBatchTimeoutDetail(reason: String): Unit = {
    val prefix = s"${CustodyDeliveryRejectCodes.ReBatchAskFailed}:"
    reason.take(prefix.length) shouldBe prefix
    val detail = reason.drop(prefix.length)
    detail.trim.nonEmpty shouldBe true
    detail should not be "TimeoutException"
    detail should not be "AskTimeoutException"
    detail.contains("timed out") shouldBe true
  }

  private val baseEpochMs: Long = 1798710000000L
  private val codecSettings: PayloadCodecSettings =
    PayloadCodecSettings.create(4096).fold(e => fail(e.toString), identity)
  private val woId: WorkOrderId = WorkOrderId("wo-rb-hard")
  private val origId: OriginalLotId = OriginalLotId("orig-rb-hard")
  private val lotId: LotId = LotId("lot-rb-hard")
  private val nodeA: NodeId = NodeId("node-rb-a")
  private val nodeB: NodeId = NodeId("node-rb-b")
  private val areaA: AreaId = AreaId("area-rb-a")
  private val areaB: AreaId = AreaId("area-rb-b")
  private val poolIdA: CustodyPoolId = CustodyPoolId("pool-rb-a")
  private val slot1: CustodySlotId = CustodySlotId("slot-1")
  private val slot2: CustodySlotId = CustodySlotId("slot-2")
  private val part1: CustodyPartitionId = CustodyPartitionId("part-1")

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

  private def sampleInput(pb: ProcessBatchId, items: Long, amt: Long): WholeBatchInput[String] =
    WholeBatchInput("rb-payload", BatchManifest(pb, origId, lotId, items, amt, Vector.empty))

  private def sampleLotView(
      phase: String = LotPhase.Active.name,
      activeBranches: Long = 1L,
      waitingJoins: Long = 0L,
      wo: WorkOrderId = woId,
      lot: LotId = lotId
  ): LotView =
    LotView(
      originalLotId = origId,
      lotId = lot,
      workOrderId = wo,
      lotPhase = phase,
      holdKind = "None",
      decisionPending = false,
      decisionTimerActive = false,
      decisionTimedOut = false,
      stepToNextOutcomeArmed = false,
      allItemsSettled = false,
      hasUncertainItems = false,
      totalItems = 20L,
      totalAmountMinor = 2000L,
      completedItems = 0L,
      completedAmountMinor = 0L,
      failedItems = 0L,
      failedAmountMinor = 0L,
      uncertainItems = 0L,
      uncertainAmountMinor = 0L,
      inFlightItems = 20L,
      inFlightAmountMinor = 2000L,
      pendingBreakpointItems = 0L,
      pendingBreakpointAmountMinor = 0L,
      activeHoldsCount = 0L,
      breakpointHoldsCount = 0L,
      awaitingToken = false,
      tokenFresh = true,
      historyVisitCount = 0L,
      tokenGen = 1L,
      activeBranchCount = activeBranches,
      waitingJoinCount = waitingJoins,
      updatedAtMillis = baseEpochMs
    )

  private def samplePoolView(poolId: CustodyPoolId): CustodyPoolView =
    CustodyPoolView(
      poolId = poolId,
      poolPhase = CustodyPoolPhaseNames.Active,
      zoneKind = Some(CustodyZoneKind.SharedStaging),
      boundAreaId = None,
      maxBatchSlots = 4L,
      maxTotalItems = 100L,
      occupiedSlots = 0L,
      reservedSlots = 0L,
      occupiedItems = 0L,
      reservedItems = 0L,
      occupiedAmountMinor = 0L,
      reservedAmountMinor = 0L,
      partitions = Map(part1 -> CustodyPartitionSnapshot(part1, 4L, 100L, 0L, 0L, 0L, 0L, 0L, 0L)),
      slots = Map.empty,
      lastComparisonOutcome = None,
      audit = None
    )

  private def foldLotEvent(
      state: ReadSideProjectionState,
      seq: Long,
      ev: LotEvent
  ): ReadSideProjectionState = {
    val env = ProjectionEnvelope(
      globalSeq = seq,
      persistenceId = s"LotEntity|${origId.value}",
      sequenceNr = seq,
      correlationId = woId.value,
      aggregateKind = AggregateKind.Lot,
      aggregateId = origId.value,
      schemaVersion = 1,
      occurredAtMillis = baseEpochMs + seq * 10L,
      operatorId = None,
      reason = None,
      payload = JournalEventPayload.Lot(woId, origId, ev)
    )
    ReadSideFold.ingestEnvelope(state, env, IngestEnvelopeContext()) match {
      case ProjectionOutcome.SucceededEmpty(next) => next
      case other => fail(s"Expected SucceededEmpty on fold seq=$seq, got $other")
    }
  }

  "ActorBackedReBatchExecutor lineage and ReadSide I-10 conservation" should {

    "preserve ReadSide I-10 branch conservation across Split -> cascaded Split -> Merge with deterministic batch BranchIds" in {
      val recordedEdges = new CopyOnWriteArrayList[TopologyEdgeRequest]()
      val activeBranchesRef = new AtomicLong(1L)
      val waitingJoinsRef = new AtomicLong(0L)
      val stubLot = testKit.spawn(Behaviors.receiveMessage[LotCommand] {
        case c: LotCommand.GetLotSnapshot =>
          c.replyTo ! sampleLotView(activeBranches = activeBranchesRef.get(), waitingJoins = waitingJoinsRef.get())
          Behaviors.same
        case c: LotCommand.RecordTopologyEdgeCommand =>
          val _ = recordedEdges.add(c.edge)
          c.edge match {
            case s: TopologyEdgeRequest.Split =>
              val _ = activeBranchesRef.addAndGet(s.addedBranches)
            case _: TopologyEdgeRequest.JoinWait =>
              val _ = waitingJoinsRef.incrementAndGet()
            case _: TopologyEdgeRequest.Join =>
              activeBranchesRef.set(1L)
              waitingJoinsRef.set(0L)
            case _: TopologyEdgeRequest.ReworkLoop => ()
          }
          c.replyTo ! Right(
            LotMutationReply(
              Vector("Ok"),
              Some("Ok"),
              None,
              sampleLotView(activeBranches = activeBranchesRef.get(), waitingJoins = waitingJoinsRef.get())
            )
          )
          Behaviors.same
        case _ => Behaviors.same
      })

      val exec = new ActorBackedReBatchExecutor[WholeBatchInput[String]](
        ReBatchExecutionContext(
          origId,
          nodeA,
          areaA,
          new BatchCodec("i10.codec"),
          Some(ExecutionTokenId("et-i10")),
          Map.empty,
          Map.empty,
          GroupKey("g1"),
          1L,
          60000L,
          new AtomicLong(0L),
          _ => ()
        ),
        Map.empty,
        Map(lotId -> stubLot),
        2.seconds,
        () => baseEpochMs
      )

      val pbRoot = ProcessBatchId("pb-root")
      val pbLeft = ProcessBatchId("pb-left")
      val pbRight = ProcessBatchId("pb-right")
      val pbLeft1 = ProcessBatchId("pb-left-1")
      val pbLeft2 = ProcessBatchId("pb-left-2")
      val pbMerged = ProcessBatchId("pb-merged")

      val sRoot = ReBatchSourceSpec(poolIdA, slot1, CustodyEntryId("e-r"), pbRoot, woId, lotId, 20L, 2000L)
      val tLeft = ReBatchTargetSpec(poolIdA, pbLeft, woId, lotId, 10L, 1000L)
      val tRight = ReBatchTargetSpec(poolIdA, pbRight, woId, lotId, 10L, 1000L)
      val sLeft = ReBatchSourceSpec(poolIdA, slot1, CustodyEntryId("e-l"), pbLeft, woId, lotId, 10L, 1000L)
      val sRight =
        ReBatchSourceSpec(poolIdA, CustodySlotId("slot-3"), CustodyEntryId("e-ri"), pbRight, woId, lotId, 10L, 1000L)
      val tLeft1 = ReBatchTargetSpec(poolIdA, pbLeft1, woId, lotId, 5L, 500L)
      val tLeft2 = ReBatchTargetSpec(poolIdA, pbLeft2, woId, lotId, 5L, 500L)
      val sLeft1 = ReBatchSourceSpec(poolIdA, slot1, CustodyEntryId("e-l1"), pbLeft1, woId, lotId, 5L, 500L)
      val sLeft2 = ReBatchSourceSpec(poolIdA, slot2, CustodyEntryId("e-l2"), pbLeft2, woId, lotId, 5L, 500L)
      val tMerged = ReBatchTargetSpec(poolIdA, pbMerged, woId, lotId, 20L, 2000L)

      // 1->1 happy path
      exec
        .commitLineage(
          ReBatchCommitLineageRequest(ReBatchId("rb-1to1"), woId, lotId, Vector(sRoot), Vector(tMerged), 20L, 2000L)
        )
        .futureValue shouldBe ReBatchCommitLineageResult.LineageCommitted("rebatch-lineage:rb-1to1")

      // Split 1: root (20) -> left (10) + right (10)
      exec
        .commitLineage(
          ReBatchCommitLineageRequest(
            ReBatchId("rb-split-1"),
            woId,
            lotId,
            Vector(sRoot),
            Vector(tLeft, tRight),
            20L,
            2000L
          )
        )
        .futureValue shouldBe ReBatchCommitLineageResult.LineageCommitted("rebatch-lineage:rb-split-1")

      // Split 2 (cascaded): left (10) -> left1 (5) + left2 (5)
      exec
        .commitLineage(
          ReBatchCommitLineageRequest(
            ReBatchId("rb-split-2"),
            woId,
            lotId,
            Vector(sLeft),
            Vector(tLeft1, tLeft2),
            10L,
            1000L
          )
        )
        .futureValue shouldBe ReBatchCommitLineageResult.LineageCommitted("rebatch-lineage:rb-split-2")

      // Merge 3->1: left1 (5) + left2 (5) + right (10) -> merged (20)
      exec
        .commitLineage(
          ReBatchCommitLineageRequest(
            ReBatchId("rb-merge-1"),
            woId,
            lotId,
            Vector(sLeft1, sLeft2, sRight),
            Vector(tMerged),
            20L,
            2000L
          )
        )
        .futureValue shouldBe ReBatchCommitLineageResult.LineageCommitted("rebatch-lineage:rb-merge-1")

      // Fold LotInitialized + every emitted Split/JoinWait/Join through real ReadSideFold + InvariantValidator (I-10)
      val tok = FencingToken(
        LotTokenScope(woId, lotId, None),
        TokenGenerations(1L, 0L, 0L, 0L),
        Instant.ofEpochMilli(baseEpochMs + 60000L),
        IssuerProof("cp-i10", "k1", "ECDSA-P256", "sig-i10")
      )
      val initEv = LotEvent.LotInitialized(
        origId,
        lotId,
        woId,
        totalItems = 20L,
        totalAmountMinor = 2000L,
        entryNodeId = nodeA,
        rootExecutionTokenId = ExecutionTokenId("et-i10"),
        token = tok,
        envelopeMaxBytes = 4096L,
        idempotencyWindowSize = 32,
        initializedAtMillis = baseEpochMs
      )
      val edges = recordedEdges.asScala.toVector
      edges.size shouldBe 6 // Split1, Split2, 3x JoinWait, Join
      val s0 = foldLotEvent(ReadSideProjectionState(), 1L, initEv)
      InvariantValidator.findFirstBreach(s0) shouldBe None

      val finalReadSide = edges.zipWithIndex.foldLeft(s0) { case (acc, (edge, idx)) =>
        val seq = (idx + 2).toLong
        val ev: LotEvent = edge match {
          case s: TopologyEdgeRequest.Split =>
            s.conservationPreserved shouldBe true
            s.countsTowardConservation shouldBe true
            LotEvent.LotSplit(
              s.parentBranchId,
              s.childBranchIds,
              s.forkId,
              s.itemCount,
              s.amountMinor,
              s.countsTowardConservation,
              s.addedBranches,
              baseEpochMs + seq * 10L
            )
          case w: TopologyEdgeRequest.JoinWait =>
            w.conservationPreserved shouldBe true
            LotEvent.LotJoinWaitRecorded(w.forkId, w.waitingBranchIds, baseEpochMs + seq * 10L)
          case j: TopologyEdgeRequest.Join =>
            j.conservationPreserved shouldBe true
            LotEvent.LotJoined(
              j.sourceBranchIds,
              j.targetBranchId,
              j.conservedItems,
              j.conservedAmountMinor,
              closesLotTerminal = false,
              baseEpochMs + seq * 10L
            )
          case other => fail(s"Unexpected edge: $other")
        }
        val next = foldLotEvent(acc, seq, ev)
        InvariantValidator.findFirstBreach(next) shouldBe None
        next
      }
      finalReadSide.branches.keySet shouldBe Set(BranchId(s"rebatch-br-${pbMerged.value}"))
      finalReadSide.branches(BranchId(s"rebatch-br-${pbMerged.value}")).itemCount shouldBe 20L
      finalReadSide.branches(BranchId(s"rebatch-br-${pbMerged.value}")).amountMinor shouldBe 2000L
    }

    "reject lineage requests on blank/duplicate IDs, LotView identity mismatch, and ask timeouts" in {
      val lotViewRef = new AtomicReference[LotView](sampleLotView())
      val timeoutGet = new AtomicReference[Boolean](false)
      val timeoutTopo = new AtomicReference[Boolean](false)
      val stubLot = testKit.spawn(Behaviors.receiveMessage[LotCommand] {
        case c: LotCommand.GetLotSnapshot =>
          if (!timeoutGet.get()) c.replyTo ! lotViewRef.get()
          Behaviors.same
        case c: LotCommand.RecordTopologyEdgeCommand =>
          if (!timeoutTopo.get())
            c.replyTo ! Right(LotMutationReply(Vector("Ok"), Some("Ok"), None, lotViewRef.get()))
          Behaviors.same
        case _ => Behaviors.same
      })
      val exec = new ActorBackedReBatchExecutor[WholeBatchInput[String]](
        ReBatchExecutionContext(
          origId,
          nodeA,
          areaA,
          new BatchCodec("lin.err"),
          Some(ExecutionTokenId("et-1")),
          Map.empty,
          Map.empty,
          GroupKey("g1"),
          1L,
          60000L,
          new AtomicLong(0L),
          _ => ()
        ),
        Map.empty,
        Map(lotId -> stubLot),
        120.millis,
        () => baseEpochMs
      )
      val s1 = ReBatchSourceSpec(poolIdA, slot1, CustodyEntryId("e1"), ProcessBatchId("pb-1"), woId, lotId, 10L, 1000L)
      val s2 = ReBatchSourceSpec(poolIdA, slot2, CustodyEntryId("e2"), ProcessBatchId("pb-2"), woId, lotId, 10L, 1000L)
      val t1 = ReBatchTargetSpec(poolIdA, ProcessBatchId("pb-t1"), woId, lotId, 10L, 1000L)
      val t2 = ReBatchTargetSpec(poolIdA, ProcessBatchId("pb-t2"), woId, lotId, 10L, 1000L)
      val rbId = ReBatchId("rb-val")

      exec
        .commitLineage(ReBatchCommitLineageRequest(rbId, woId, lotId, Vector.empty, Vector(t1), 10L, 1000L))
        .futureValue shouldBe
        ReBatchCommitLineageResult.LineageFault(CustodyReBatchRejectCodes.EmptySources)
      exec
        .commitLineage(ReBatchCommitLineageRequest(rbId, woId, lotId, Vector(s1), Vector.empty, 10L, 1000L))
        .futureValue shouldBe
        ReBatchCommitLineageResult.LineageFault(CustodyReBatchRejectCodes.EmptyTargets)
      exec
        .commitLineage(ReBatchCommitLineageRequest(ReBatchId("  "), woId, lotId, Vector(s1), Vector(t1), 10L, 1000L))
        .futureValue shouldBe
        ReBatchCommitLineageResult.LineageFault(CustodyReBatchRejectCodes.InvalidId)
      exec
        .commitLineage(ReBatchCommitLineageRequest(rbId, WorkOrderId("  "), lotId, Vector(s1), Vector(t1), 10L, 1000L))
        .futureValue shouldBe
        ReBatchCommitLineageResult.LineageFault(CustodyReBatchRejectCodes.CrossWorkOrderForbidden)
      exec
        .commitLineage(ReBatchCommitLineageRequest(rbId, woId, LotId("  "), Vector(s1), Vector(t1), 10L, 1000L))
        .futureValue shouldBe
        ReBatchCommitLineageResult.LineageFault(CustodyReBatchRejectCodes.LotIdMutationForbidden)
      val s20 = s1.copy(itemCount = 20L, amountMinor = 2000L)
      val t20 = t1.copy(itemCount = 20L, amountMinor = 2000L)
      Vector(
        (
          ReBatchCommitLineageRequest(
            rbId,
            woId,
            lotId,
            Vector(s1.copy(processBatchId = ProcessBatchId("  "))),
            Vector(t1),
            10L,
            1000L
          ),
          CustodyDeliveryRejectCodes.ReBatchManifestMismatch
        ),
        (
          ReBatchCommitLineageRequest(
            rbId,
            woId,
            lotId,
            Vector(s1, s2.copy(processBatchId = s1.processBatchId)),
            Vector(t20),
            20L,
            2000L
          ),
          CustodyPoolRejectCodes.DuplicateLocation
        ),
        (
          ReBatchCommitLineageRequest(
            rbId,
            woId,
            lotId,
            Vector(s1),
            Vector(t1.copy(targetProcessBatchId = ProcessBatchId("  "))),
            10L,
            1000L
          ),
          CustodyDeliveryRejectCodes.ReBatchManifestMismatch
        ),
        (
          ReBatchCommitLineageRequest(
            rbId,
            woId,
            lotId,
            Vector(s20),
            Vector(t1, t2.copy(targetProcessBatchId = t1.targetProcessBatchId)),
            20L,
            2000L
          ),
          CustodyPoolRejectCodes.DuplicateLocation
        )
      ).foreach { case (badReq, expectedCode) =>
        exec.commitLineage(badReq).futureValue shouldBe
          ReBatchCommitLineageResult.LineageFault(expectedCode)
      }

      // LotView workOrderId / lotId parity mismatch across 1->1, 1->2, 2->1
      lotViewRef.set(sampleLotView(wo = WorkOrderId("wo-other")))
      exec
        .commitLineage(ReBatchCommitLineageRequest(rbId, woId, lotId, Vector(s1), Vector(t1), 10L, 1000L))
        .futureValue shouldBe
        ReBatchCommitLineageResult.LineageFault(CustodyReBatchRejectCodes.CrossWorkOrderForbidden)
      exec
        .commitLineage(ReBatchCommitLineageRequest(rbId, woId, lotId, Vector(s20), Vector(t1, t2), 20L, 2000L))
        .futureValue shouldBe
        ReBatchCommitLineageResult.LineageFault(CustodyReBatchRejectCodes.CrossWorkOrderForbidden)
      lotViewRef.set(sampleLotView(lot = LotId("lot-other"), activeBranches = 2L))
      exec
        .commitLineage(ReBatchCommitLineageRequest(rbId, woId, lotId, Vector(s1, s2), Vector(t20), 20L, 2000L))
        .futureValue shouldBe
        ReBatchCommitLineageResult.LineageFault(CustodyReBatchRejectCodes.LotIdMutationForbidden)

      // Ask timeouts on GetLotSnapshot and RecordTopologyEdge
      timeoutGet.set(true)
      exec
        .commitLineage(ReBatchCommitLineageRequest(rbId, woId, lotId, Vector(s1), Vector(t1), 10L, 1000L))
        .futureValue match {
        case ReBatchCommitLineageResult.LineageFault(r) => assertReBatchTimeoutDetail(r)
        case other => fail(s"Expected LineageFault, got $other")
      }
      timeoutGet.set(false)
      lotViewRef.set(sampleLotView(activeBranches = 2L, waitingJoins = 0L))
      timeoutTopo.set(true)
      exec
        .commitLineage(ReBatchCommitLineageRequest(rbId, woId, lotId, Vector(s1, s2), Vector(t20), 20L, 2000L))
        .futureValue match {
        case ReBatchCommitLineageResult.LineageFault(r) => assertReBatchTimeoutDetail(r)
        case other => fail(s"Expected LineageFault, got $other")
      }
      exec
        .commitLineage(ReBatchCommitLineageRequest(rbId, woId, lotId, Vector(s20), Vector(t1, t2), 20L, 2000L))
        .futureValue match {
        case ReBatchCommitLineageResult.LineageFault(r) => assertReBatchTimeoutDetail(r)
        case other => fail(s"Expected LineageFault, got $other")
      }
    }
  }

  "ActorBackedReBatchExecutor pre-consume guards, multi-target deposit, and timeouts" should {

    "fail closed with ZERO source consumption on every invalid materializeTargets precheck and support 1->2 materialization" in {
      val consumeCalls = new AtomicInteger(0)
      val poolMode = new AtomicReference[String]("OK")
      val viewRef = new AtomicReference[CustodyPoolView](samplePoolView(poolIdA))
      val stubPool = testKit.spawn(Behaviors.receiveMessage[CustodyPoolCommand] {
        case c: LockEntryForReBatchCommand =>
          poolMode.get() match {
            case "TIMEOUT_LOCK" => ()
            case _ => c.replyTo ! Right(viewRef.get())
          }
          Behaviors.same
        case c: ReleaseReBatchLockCommand =>
          poolMode.get() match {
            case "TIMEOUT_UNLOCK" => ()
            case _ => c.replyTo ! Right(viewRef.get())
          }
          Behaviors.same
        case c: ConsumeLockedEntryForReBatchCommand =>
          val _ = consumeCalls.incrementAndGet()
          c.lineageCommitted shouldBe true
          poolMode.get() match {
            case "REJECT_CONSUME" => c.replyTo ! Left(CoreRejectCodes.harmless("CONSUME_FAIL"))
            case "TIMEOUT_CONSUME" => ()
            case _ => c.replyTo ! Right(viewRef.get())
          }
          Behaviors.same
        case c: GetPoolSnapshot =>
          poolMode.get() match {
            case "TIMEOUT_SNAP" => ()
            case _ => c.replyTo ! viewRef.get()
          }
          Behaviors.same
        case c: ReserveSlotCommand =>
          c.duplicateCustodyElsewhere shouldBe false
          c.replyTo ! Right(viewRef.get())
          Behaviors.same
        case c: ConfirmDepositCommand =>
          c.duplicateCustodyElsewhere shouldBe false
          poolMode.get() match {
            case "REJECT_DEPOSIT" => c.replyTo ! Left(CoreRejectCodes.harmless("DEPOSIT_FAIL"))
            case "TIMEOUT_DEPOSIT" => ()
            case _ => c.replyTo ! Right(viewRef.get())
          }
          Behaviors.same
        case _ => Behaviors.same
      })
      val poolDesc = CustodyPoolDescriptor(
        poolIdA,
        CustodyZoneKind.SharedStaging,
        None,
        Vector(slot1, slot2),
        Vector(part1),
        stubPool
      )
      val pbSrc = ProcessBatchId("pb-src-mat")
      val pbT1 = ProcessBatchId("pb-t1-mat")
      val pbT2 = ProcessBatchId("pb-t2-mat")
      val src1 = ReBatchSourceSpec(poolIdA, slot1, CustodyEntryId("e-s1"), pbSrc, woId, lotId, 20L, 2000L)
      val tgt1 = ReBatchTargetSpec(poolIdA, pbT1, woId, lotId, 10L, 1000L)
      val tgt2 = ReBatchTargetSpec(poolIdA, pbT2, woId, lotId, 10L, 1000L)
      val inputs2 = Map(pbT1 -> sampleInput(pbT1, 10L, 1000L), pbT2 -> sampleInput(pbT2, 10L, 1000L))
      val materialized = new CopyOnWriteArrayList[StagedCustodyEntry[WholeBatchInput[String]]]()

      def mkExec(
          orig: OriginalLotId = origId,
          node: NodeId = nodeA,
          area: AreaId = areaA,
          ttl: Long = 60000L,
          tInputs: Map[ProcessBatchId, WholeBatchInput[String]] = inputs2,
          groupKey: GroupKey = GroupKey("g-mat"),
          priorityTier: Long = 3L,
          deadlineOpt: Option[Long] = Some(baseEpochMs + 30000L)
      ): ActorBackedReBatchExecutor[WholeBatchInput[String]] =
        new ActorBackedReBatchExecutor[WholeBatchInput[String]](
          ReBatchExecutionContext(
            orig,
            node,
            area,
            new BatchCodec("mat.hard"),
            Some(ExecutionTokenId("et-mat")),
            tInputs,
            Map((poolIdA, slot1, src1.entryId) -> CustodyKey("ck-s1")),
            groupKey,
            priorityTier,
            ttl,
            new AtomicLong(0L),
            entries => entries.foreach(e => { val _ = materialized.add(e) }),
            inheritedVisitedNodes = Set(nodeA),
            inheritedDeadlineMillis = deadlineOpt
          ),
          Map(poolIdA -> poolDesc),
          Map.empty,
          120.millis,
          () => baseEpochMs
        )

      // lockSources: empty sources fail-closed + happy path + timeout
      val rbId = ReBatchId("rb-mat-hard")
      mkExec()
        .lockSources(ReBatchLockSourcesRequest(rbId, woId, lotId, Vector.empty, 0L, 0L))
        .futureValue shouldBe ReBatchLockSourcesResult.SourceLockFailed(
        hasPartialLocks = false,
        reason = CustodyReBatchRejectCodes.EmptySources
      )
      mkExec()
        .lockSources(ReBatchLockSourcesRequest(rbId, woId, lotId, Vector(src1), 20L, 2000L))
        .futureValue shouldBe ReBatchLockSourcesResult.SourcesLocked(20L, 2000L)

      val baseMatReq =
        ReBatchMaterializeTargetsRequest(rbId, woId, lotId, Vector(src1), Vector(tgt1, tgt2), "rcpt", 20L, 2000L)
      val maxTtl = CustodyPoolCommandLogic.maxLeaseTtlMillis(baseEpochMs)
      val missingPoolSrc = src1.copy(poolId = CustodyPoolId("pool-missing"))

      // lockSources upfront validation (Finding #2: zero locks mutated on bad totals/identities)
      Vector(
        (
          ReBatchLockSourcesRequest(rbId, woId, lotId, Vector(src1.copy(itemCount = 10L)), 20L, 2000L),
          CustodyReBatchRejectCodes.ItemConservationMismatch
        ),
        (
          ReBatchLockSourcesRequest(
            rbId,
            woId,
            lotId,
            Vector(src1.copy(workOrderId = WorkOrderId("wo-x"))),
            20L,
            2000L
          ),
          CustodyReBatchRejectCodes.CrossWorkOrderForbidden
        ),
        (
          ReBatchLockSourcesRequest(rbId, woId, lotId, Vector(src1, src1), 40L, 4000L),
          CustodyPoolRejectCodes.DuplicateLocation
        )
      ).foreach { case (badLockReq, expectedCode) =>
        mkExec().lockSources(badLockReq).futureValue shouldBe
          ReBatchLockSourcesResult.SourceLockFailed(hasPartialLocks = false, reason = expectedCode)
      }

      // commitLineage upfront disjointness & source conservation validation (Finding #2)
      mkExec()
        .commitLineage(
          ReBatchCommitLineageRequest(
            rbId,
            woId,
            lotId,
            Vector(src1),
            Vector(tgt1.copy(targetProcessBatchId = pbSrc), tgt2),
            20L,
            2000L
          )
        )
        .futureValue shouldBe ReBatchCommitLineageResult.LineageFault(
        CustodyDeliveryRejectCodes.ReBatchManifestMismatch
      )
      mkExec()
        .commitLineage(
          ReBatchCommitLineageRequest(rbId, woId, lotId, Vector(src1), Vector(tgt1, tgt2), 0L, 0L)
        )
        .futureValue shouldBe ReBatchCommitLineageResult.LineageFault(CustodyReBatchRejectCodes.EmptyProcessBatch)

      // Pre-consume fail-closed matrix (consumeCalls MUST remain 0 across ALL cases!)
      val precheckCases
          : Vector[(ActorBackedReBatchExecutor[WholeBatchInput[String]], ReBatchMaterializeTargetsRequest, String)] =
        Vector(
          (mkExec(), baseMatReq.copy(sources = Vector.empty), CustodyReBatchRejectCodes.EmptySources),
          (mkExec(), baseMatReq.copy(targets = Vector.empty), CustodyReBatchRejectCodes.EmptyTargets),
          (mkExec(), baseMatReq.copy(lineageReceiptId = "   "), CustodyReBatchRejectCodes.InvalidId),
          (
            mkExec(),
            baseMatReq.copy(sources = Vector(src1.copy(itemCount = 10L))),
            CustodyReBatchRejectCodes.ItemConservationMismatch
          ),
          (
            mkExec(),
            baseMatReq.copy(sources = Vector(src1, src1), sourceItemsTotal = 40L, sourceAmountMinorTotal = 4000L),
            CustodyPoolRejectCodes.DuplicateLocation
          ),
          (
            mkExec(),
            baseMatReq.copy(targets = Vector(tgt1.copy(targetProcessBatchId = pbSrc), tgt2)),
            CustodyDeliveryRejectCodes.ReBatchManifestMismatch
          ),
          (mkExec(groupKey = GroupKey("  ")), baseMatReq, CustodyDeliveryRejectCodes.UnknownBatchContext),
          (mkExec(priorityTier = -1L), baseMatReq, CustodyDeliveryRejectCodes.UnknownBatchContext),
          (mkExec(deadlineOpt = Some(-1L)), baseMatReq, CustodyDeliveryRejectCodes.UnknownBatchContext),
          (
            mkExec(),
            baseMatReq.copy(workOrderId = WorkOrderId("  ")),
            CustodyReBatchRejectCodes.CrossWorkOrderForbidden
          ),
          (mkExec(), baseMatReq.copy(lotId = LotId("  ")), CustodyReBatchRejectCodes.LotIdMutationForbidden),
          (mkExec(), baseMatReq.copy(sources = Vector(missingPoolSrc)), CustodyDeliveryRejectCodes.UnknownPool),
          (mkExec(), baseMatReq.copy(targets = Vector(tgt1, tgt1)), CustodyPoolRejectCodes.DuplicateLocation),
          (mkExec(orig = OriginalLotId("  ")), baseMatReq, CustodyDeliveryRejectCodes.UnknownBatchContext),
          (mkExec(node = NodeId("  ")), baseMatReq, CustodyDeliveryRejectCodes.UnknownBatchContext),
          (mkExec(area = AreaId("  ")), baseMatReq, CustodyDeliveryRejectCodes.UnknownBatchContext),
          (mkExec(ttl = 0L), baseMatReq, CustodyPoolRejectCodes.InvalidLeaseTtl),
          (mkExec(ttl = maxTtl + 1L), baseMatReq, CustodyPoolRejectCodes.InvalidLeaseTtl),
          (
            mkExec(),
            baseMatReq.copy(targets = Vector(tgt1.copy(targetProcessBatchId = ProcessBatchId("  ")), tgt2)),
            CustodyDeliveryRejectCodes.ReBatchManifestMismatch
          ),
          (
            mkExec(),
            baseMatReq.copy(targets = Vector(tgt1.copy(workOrderId = WorkOrderId("wo-other")), tgt2)),
            CustodyReBatchRejectCodes.CrossWorkOrderForbidden
          ),
          (
            mkExec(),
            baseMatReq.copy(targets = Vector(tgt1.copy(lotId = LotId("lot-other")), tgt2)),
            CustodyReBatchRejectCodes.LotIdMutationForbidden
          ),
          (
            mkExec(),
            baseMatReq.copy(targets = Vector(tgt1.copy(itemCount = 0L), tgt2)),
            CustodyReBatchRejectCodes.EmptyProcessBatch
          ),
          (
            mkExec(),
            baseMatReq.copy(targets = Vector(tgt1.copy(amountMinor = -1L), tgt2)),
            CustodyReBatchRejectCodes.NegativeAmount
          ),
          (
            mkExec(),
            baseMatReq.copy(targets = Vector(tgt1.copy(itemCount = 9L), tgt2)),
            CustodyReBatchRejectCodes.ItemConservationMismatch
          ),
          (
            mkExec(),
            baseMatReq.copy(targets = Vector(tgt1.copy(amountMinor = 999L), tgt2)),
            CustodyReBatchRejectCodes.AmountConservationMismatch
          ),
          (
            mkExec(),
            baseMatReq.copy(targets = Vector(tgt1.copy(itemCount = Long.MaxValue), tgt2.copy(itemCount = 1L))),
            CustodyReBatchRejectCodes.ItemConservationMismatch
          ),
          (
            mkExec(),
            baseMatReq.copy(targets = Vector(tgt1.copy(amountMinor = Long.MaxValue), tgt2.copy(amountMinor = 1L))),
            CustodyReBatchRejectCodes.AmountConservationMismatch
          )
        )
      precheckCases.foreach { case (ex, req, expectedCode) =>
        ex.materializeTargets(req).futureValue shouldBe ReBatchMaterializeTargetsResult.MaterializeFault(expectedCode)
      }
      consumeCalls.get() shouldBe 0

      // 1->2 multi-target happy path at exact TTL boundaries (1L and maxTtl)
      mkExec(ttl = 1L).materializeTargets(baseMatReq).futureValue shouldBe
        ReBatchMaterializeTargetsResult.TargetsMaterialized(20L, 2000L)
      materialized.asScala.toVector.map(_.batch.processBatchId) shouldBe Vector(pbT1, pbT2)
      materialized.clear()
      mkExec(ttl = maxTtl).materializeTargets(baseMatReq).futureValue shouldBe
        ReBatchMaterializeTargetsResult.TargetsMaterialized(20L, 2000L)
      materialized.asScala.toVector.map(_.batch.processBatchId) shouldBe Vector(pbT1, pbT2)

      // Runtime failure & timeout branches across lock / consume / snapshot / deposit / unlock
      poolMode.set("REJECT_CONSUME")
      mkExec().materializeTargets(baseMatReq).futureValue shouldBe
        ReBatchMaterializeTargetsResult.MaterializeFault("CONSUME_FAIL")
      poolMode.set("REJECT_DEPOSIT")
      mkExec().materializeTargets(baseMatReq).futureValue shouldBe
        ReBatchMaterializeTargetsResult.MaterializeFault("DEPOSIT_FAIL")

      poolMode.set("TIMEOUT_LOCK")
      mkExec().lockSources(ReBatchLockSourcesRequest(rbId, woId, lotId, Vector(src1), 20L, 2000L)).futureValue match {
        case ReBatchLockSourcesResult.SourceLockFailed(false, r) => assertReBatchTimeoutDetail(r)
        case other => fail(s"Expected SourceLockFailed timeout, got $other")
      }
      Vector("TIMEOUT_CONSUME", "TIMEOUT_SNAP", "TIMEOUT_DEPOSIT").foreach { mode =>
        poolMode.set(mode)
        mkExec().materializeTargets(baseMatReq).futureValue match {
          case ReBatchMaterializeTargetsResult.MaterializeFault(r) => assertReBatchTimeoutDetail(r)
          case other => fail(s"Expected MaterializeFault timeout for $mode, got $other")
        }
      }
      poolMode.set("TIMEOUT_UNLOCK")
      mkExec()
        .compensateLocks(ReBatchCompensateLocksRequest(rbId, woId, lotId, Vector(src1), "timeout-test"))
        .futureValue match {
        case ReBatchCompensateLocksResult.CompensationFault(r) => assertReBatchTimeoutDetail(r)
        case other => fail(s"Expected CompensationFault timeout, got $other")
      }
    }

    "execute live end-to-end Reserve -> Deposit -> Lock -> Split Lineage -> Materialize -> Withdraw against real CustodyPool and LotEntity actors" in {
      val adminActor = net.imadz.monarch.persistence.controlplane.ControlActorContext(
        "op-real-exec",
        ControlPlaneRole.ControlAdmin,
        "real-exec-test"
      )
      val realWoId = WorkOrderId("wo-real-exec")
      val realOrigId = OriginalLotId("orig-real-exec")
      val realLotId = LotId("lot-real-exec")
      val realPoolId = CustodyPoolId("pool-real-exec")
      val s1 = CustodySlotId("rs-1")
      val s2 = CustodySlotId("rs-2")
      val s3 = CustodySlotId("rs-3")
      val p1 = CustodyPartitionId("rp-1")
      val poolSettings =
        CustodyPoolSettings.create(60.seconds, 15.minutes, 60.minutes, 50, 2).fold(e => fail(e.toString), identity)
      val realPoolRef = testKit.spawn(
        CustodyPool(
          realPoolId,
          poolSettings,
          clock = () => java.time.Instant.ofEpochMilli(baseEpochMs),
          autoArmTimers = false
        )
      )
      val pReply = testKit.createTestProbe[Either[RejectCode, CustodyPoolView]]()
      realPoolRef ! InitializePoolCommand(
        realPoolId,
        CustodyZoneKind.SharedStaging.name,
        None,
        3L,
        100L,
        Map(p1 -> CustodyPartitionCap(3L, 100L)),
        adminActor,
        pReply.ref
      )
      pReply.receiveMessage().fold(e => fail(e.toString), _.poolPhase) shouldBe CustodyPoolPhaseNames.Active

      val (signer, pub) =
        JcaAsymmetricProof.generateEcdsaP256("cp-real-exec", "k1").fold(e => fail(e.toString), identity)
      val verifier = new KeyRingProofVerifier("cp-real-exec", Vector(pub))
      val now = java.time.Instant.ofEpochMilli(baseEpochMs)
      val tok = ControlPlaneLedger()
        .issueTokenAndTrack(LotTokenScope(realWoId, realLotId, None), now.plusSeconds(3600L), signer, now)
        .fold(e => fail(e.toString), _.issueToken.token)
      val lotSettings = LotSettings
        .create(5.minutes, 64, EnvelopeBudget.create(65536).fold(e => fail(e.toString), identity), 3, 50, 2)
        .fold(e => fail(e.toString), identity)
      val realLotRef = testKit.spawn(
        LotEntity(
          realOrigId,
          realLotId,
          realWoId,
          lotSettings,
          verifier,
          clock = () => java.time.Instant.ofEpochMilli(baseEpochMs)
        )
      )
      val lotReply = testKit.createTestProbe[Either[RejectCode, LotMutationReply]]()
      realLotRef ! LotCommand.InitializeLotCommand(
        realLotId,
        realWoId,
        20L,
        2000L,
        nodeA,
        ExecutionTokenId("et-real"),
        tok,
        replyTo = lotReply.ref
      )
      lotReply.receiveMessage().fold(e => fail(e.toString), _.view.lotPhase) shouldBe LotPhase.Active.name

      // 1. Reserve & deposit initial 20-item batch via ActorBackedConveyanceExecutor
      val pbInit = ProcessBatchId("pb-real-init")
      val resInit = CustodyReservationId("res-real-init")
      val entInit = CustodyEntryId("ent-real-init")
      val ckInit = CustodyKey("ck-real-init")
      realPoolRef ! ReserveSlotCommand(
        realPoolId,
        s1,
        p1,
        resInit,
        pbInit,
        realWoId,
        realLotId,
        realOrigId,
        20L,
        2000L,
        Some(60000L),
        duplicateCustodyElsewhere = false,
        replyTo = pReply.ref
      )
      pReply.receiveMessage().fold(e => fail(e.toString), _.reservedSlots) shouldBe 1L

      val realPoolDesc =
        CustodyPoolDescriptor(
          realPoolId,
          CustodyZoneKind.SharedStaging,
          None,
          Vector(s1, s2, s3),
          Vector(p1),
          realPoolRef
        )
      val convExec = new ActorBackedConveyanceExecutor[WholeBatchInput[String], String](
        TransferSourceBinding.FromCustodyPool(realPoolId, s1, entInit, ckInit, pbInit),
        new java.util.concurrent.atomic.AtomicReference(
          TransferDestBindingSpec.ToCustodyPool[WholeBatchInput[String]](
            realPoolId,
            s1,
            p1,
            entInit,
            nodeA,
            areaA,
            StagedCustodyPurpose.BufferedForArea
          )
        ),
        Map.empty,
        Map.empty,
        Map(realPoolId -> realPoolDesc),
        2.seconds,
        () => baseEpochMs
      )
      convExec
        .deposit(
          ConveyanceDepositRequest(
            TransferId("xf-real-dep"),
            pbInit,
            realWoId,
            realLotId,
            20L,
            2000L,
            CustodyLocationRef("host:a:e"),
            CustodyDeliveryPlanner.poolLocationRef(realPoolId),
            resInit,
            ckInit,
            1L,
            0L,
            None
          )
        )
        .futureValue shouldBe ConveyanceDepositResult.DepositConfirmed(entInit.value)

      // 2. Execute 1->2 Split via ActorBackedReBatchExecutor against LIVE CustodyPool + LIVE LotEntity
      val pbC1 = ProcessBatchId("pb-real-c1")
      val pbC2 = ProcessBatchId("pb-real-c2")
      val rbId = ReBatchId("rb-real-split")
      val srcSpec = ReBatchSourceSpec(realPoolId, s1, entInit, pbInit, realWoId, realLotId, 20L, 2000L)
      val tgt1 = ReBatchTargetSpec(realPoolId, pbC1, realWoId, realLotId, 8L, 800L)
      val tgt2 = ReBatchTargetSpec(realPoolId, pbC2, realWoId, realLotId, 12L, 1200L)
      val inC1 = WholeBatchInput("c1", BatchManifest(pbC1, realOrigId, realLotId, 8L, 800L, Vector.empty))
      val inC2 = WholeBatchInput("c2", BatchManifest(pbC2, realOrigId, realLotId, 12L, 1200L, Vector.empty))
      val stagedOut = new CopyOnWriteArrayList[StagedCustodyEntry[WholeBatchInput[String]]]()
      val rbExec = new ActorBackedReBatchExecutor[WholeBatchInput[String]](
        ReBatchExecutionContext(
          realOrigId,
          nodeB,
          areaB,
          new BatchCodec("real.rb"),
          Some(ExecutionTokenId("et-real")),
          Map(pbC1 -> inC1, pbC2 -> inC2),
          Map((realPoolId, s1, entInit) -> ckInit),
          GroupKey("g-real"),
          2L,
          60000L,
          new AtomicLong(0L),
          entries => entries.foreach(e => { val _ = stagedOut.add(e) }),
          inheritedVisitedNodes = Set(nodeA)
        ),
        Map(realPoolId -> realPoolDesc),
        Map(realLotId -> realLotRef),
        2.seconds,
        () => baseEpochMs
      )
      rbExec
        .lockSources(ReBatchLockSourcesRequest(rbId, realWoId, realLotId, Vector(srcSpec), 20L, 2000L))
        .futureValue shouldBe ReBatchLockSourcesResult.SourcesLocked(20L, 2000L)
      rbExec
        .commitLineage(
          ReBatchCommitLineageRequest(rbId, realWoId, realLotId, Vector(srcSpec), Vector(tgt1, tgt2), 20L, 2000L)
        )
        .futureValue shouldBe ReBatchCommitLineageResult.LineageCommitted(s"rebatch-lineage:${rbId.value}")
      rbExec
        .materializeTargets(
          ReBatchMaterializeTargetsRequest(
            rbId,
            realWoId,
            realLotId,
            Vector(srcSpec),
            Vector(tgt1, tgt2),
            "rcpt",
            20L,
            2000L
          )
        )
        .futureValue shouldBe ReBatchMaterializeTargetsResult.TargetsMaterialized(20L, 2000L)

      val created = stagedOut.asScala.toVector
      created.map(_.batch.processBatchId) shouldBe Vector(pbC1, pbC2)
      created.map(_.batch.visitedNodes) shouldBe Vector(Set(nodeA), Set(nodeA))

      // 3. Withdraw pbC1 via ActorBackedConveyanceExecutor against LIVE CustodyPool -> exact 12 items left!
      val c1Entry = created.head
      val wdExec = new ActorBackedConveyanceExecutor[WholeBatchInput[String], String](
        TransferSourceBinding.FromCustodyPool(realPoolId, c1Entry.slotId, c1Entry.entryId, c1Entry.custodyKey, pbC1),
        new java.util.concurrent.atomic.AtomicReference(
          TransferDestBindingSpec.ToCustodyPool[WholeBatchInput[String]](
            realPoolId,
            s3,
            p1,
            CustodyEntryId("ent-unused"),
            nodeB,
            areaB,
            StagedCustodyPurpose.BufferedForArea
          )
        ),
        Map.empty,
        Map.empty,
        Map(realPoolId -> realPoolDesc),
        2.seconds,
        () => baseEpochMs
      )
      wdExec
        .acquire(
          ConveyanceAcquireRequest(
            TransferId("xf-real-wd"),
            pbC1,
            realWoId,
            realLotId,
            8L,
            800L,
            CustodyDeliveryPlanner.poolLocationRef(realPoolId),
            CustodyDeliveryPlanner.areaInputLocationRef(areaB),
            CustodyReservationId("res-real-wd"),
            1L,
            None
          )
        )
        .futureValue shouldBe ConveyanceAcquireResult.Acquired(sourceDepartureConfirmed = true)

      val snapP = testKit.createTestProbe[CustodyPoolView]()
      realPoolRef ! GetPoolSnapshot(snapP.ref)
      val finalPool = snapP.receiveMessage()
      finalPool.occupiedSlots shouldBe 1L
      finalPool.occupiedItems shouldBe 12L
      finalPool.occupiedAmountMinor shouldBe 1200L
    }

    "retry SlotNotVacant across remaining vacant slots on multi-slot pool during target deposit" in {
      val stubPoolId = CustodyPoolId("pool-rb-slot-retry")
      val slotA = CustodySlotId("sr-1")
      val slotB = CustodySlotId("sr-2")
      val reserveAttempts = new CopyOnWriteArrayList[CustodySlotId]()
      val emptyView = samplePoolView(stubPoolId)
      val stubPoolRef = testKit.spawn(Behaviors.receiveMessage[CustodyPoolCommand] {
        case GetPoolSnapshot(replyTo) =>
          replyTo ! emptyView
          Behaviors.same
        case cmd: ConsumeLockedEntryForReBatchCommand =>
          cmd.lineageCommitted shouldBe true
          cmd.replyTo ! Right(emptyView)
          Behaviors.same
        case cmd: ReserveSlotCommand =>
          cmd.duplicateCustodyElsewhere shouldBe false
          val _ = reserveAttempts.add(cmd.slotId)
          if (cmd.slotId == slotA) cmd.replyTo ! Left(CoreRejectCodes.harmless(CustodyPoolRejectCodes.SlotNotVacant))
          else cmd.replyTo ! Right(emptyView)
          Behaviors.same
        case cmd: ConfirmDepositCommand =>
          cmd.duplicateCustodyElsewhere shouldBe false
          cmd.replyTo ! Right(emptyView)
          Behaviors.same
        case _ => Behaviors.same
      })
      val pbRbTgt = ProcessBatchId("pb-rb-sr-tgt")
      val tgtInput = sampleInput(pbRbTgt, 10L, 1000L)
      val materialized = new CopyOnWriteArrayList[StagedCustodyEntry[WholeBatchInput[String]]]()
      val rbExec = new ActorBackedReBatchExecutor[WholeBatchInput[String]](
        ReBatchExecutionContext(
          origId,
          nodeB,
          areaB,
          new BatchCodec("batch-rb-sr"),
          Some(ExecutionTokenId("et-sr")),
          Map(pbRbTgt -> tgtInput),
          Map.empty,
          GroupKey("g-sr"),
          5L,
          60000L,
          new AtomicLong(0L),
          entries => entries.foreach(e => { val _ = materialized.add(e) }),
          inheritedVisitedNodes = Set(nodeA),
          inheritedDeadlineMillis = Some(baseEpochMs + 120000L)
        ),
        Map(
          stubPoolId -> CustodyPoolDescriptor(
            stubPoolId,
            CustodyZoneKind.SharedStaging,
            None,
            Vector(slotA, slotB),
            Vector(part1),
            stubPoolRef
          )
        ),
        Map.empty,
        2.seconds,
        () => baseEpochMs
      )
      rbExec
        .materializeTargets(
          ReBatchMaterializeTargetsRequest(
            ReBatchId("rb-sr-1"),
            woId,
            lotId,
            Vector(
              ReBatchSourceSpec(
                stubPoolId,
                slotA,
                CustodyEntryId("ent-sr-src"),
                ProcessBatchId("pb-sr-src"),
                woId,
                lotId,
                10L,
                1000L
              )
            ),
            Vector(ReBatchTargetSpec(stubPoolId, pbRbTgt, woId, lotId, 10L, 1000L)),
            "rcpt-sr-1",
            10L,
            1000L
          )
        )
        .futureValue shouldBe ReBatchMaterializeTargetsResult.TargetsMaterialized(10L, 1000L)
      reserveAttempts.asScala.toVector shouldBe Vector(slotA, slotB)
      val expectedByteSize =
        new BatchCodec("batch-rb-sr").encode(tgtInput).fold(e => fail(e.toString), _.bytes.length.toLong)
      materialized.asScala.toVector shouldBe Vector(
        StagedCustodyEntry(
          poolId = stubPoolId,
          slotId = slotB,
          partitionId = part1,
          entryId = CustodyDeliveryPlanner.nextEntryId(stubPoolId, pbRbTgt, 2L),
          custodyKey = CustodyDeliveryPlanner.nextCustodyKey(pbRbTgt, 2L),
          batch = ActiveBatchContext(
            workOrderId = woId,
            originalLotId = origId,
            lotId = lotId,
            processBatchId = pbRbTgt,
            nodeId = nodeB,
            areaId = areaB,
            executionTokenId = ExecutionTokenId("et-sr"),
            input = tgtInput,
            byteSize = expectedByteSize,
            groupKey = GroupKey("g-sr"),
            priorityTier = 5L,
            deadlineMillis = Some(baseEpochMs + 120000L),
            countsTowardConservation = true,
            visitedNodes = Set(nodeA)
          ),
          targetNode = nodeB,
          targetAreaId = areaB,
          stagedAtMillis = baseEpochMs,
          purpose = StagedCustodyPurpose.BufferedForArea
        )
      )
    }
  }
}

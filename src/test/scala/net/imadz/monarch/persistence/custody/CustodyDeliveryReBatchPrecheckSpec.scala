package net.imadz.monarch.persistence.custody

import akka.actor.testkit.typed.scaladsl.ScalaTestWithActorTestKit
import akka.actor.typed.scaladsl.Behaviors
import akka.persistence.testkit.scaladsl.EventSourcedBehaviorTestKit
import com.typesafe.config.ConfigFactory
import net.imadz.monarch.domain._
import net.imadz.monarch.persistence.custody.CustodyPoolCommand._
import net.imadz.monarch.persistence.lot._
import org.scalatest.concurrent.ScalaFutures
import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpecLike

import java.nio.charset.StandardCharsets.UTF_8
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.atomic.{AtomicInteger, AtomicLong, AtomicReference}
import scala.concurrent.duration._
import scala.jdk.CollectionConverters._

/** Focused precheck, single-field perturbation, single-clause isolation (`R-39`), `SlotNotVacant` retry-exhaustion, and
  * `ReserveSlotCommand` timeout tests for `ActorBackedReBatchExecutor` (`R-14`, `R-26`, `R-34`, `R-35`, `R-38`).
  */
final class CustodyDeliveryReBatchPrecheckSpec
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

  private val baseEpochMs: Long = 1798720000000L
  private val codecSettings: PayloadCodecSettings =
    PayloadCodecSettings.create(4096).fold(e => fail(e.toString), identity)
  private val nodeA: NodeId = NodeId("node-pre-a")
  private val areaA: AreaId = AreaId("area-pre-a")
  private val poolIdA: CustodyPoolId = CustodyPoolId("pool-pre-a")
  private val poolIdB: CustodyPoolId = CustodyPoolId("pool-pre-b")
  private val slot1: CustodySlotId = CustodySlotId("slot-1")
  private val slot2: CustodySlotId = CustodySlotId("slot-2")
  private val part1: CustodyPartitionId = CustodyPartitionId("part-1")
  private val woId: WorkOrderId = WorkOrderId("wo-pre-1")
  private val origId: OriginalLotId = OriginalLotId("orig-pre-1")
  private val lotId: LotId = LotId("lot-pre-1")
  private val pb1: ProcessBatchId = ProcessBatchId("pb-pre-1")
  private val pb2: ProcessBatchId = ProcessBatchId("pb-pre-2")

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

  private final class FailingEncodeBatchCodec(override val codecTypeId: String, rejectBusinessCode: String)
      extends BoundedPayloadCodec[WholeBatchInput[String]](codecSettings) {
    override val currentSchemaVersion: Int = 1
    override val minReadableSchemaVersion: Int = 1
    override protected def encodePayload(value: WholeBatchInput[String]): Either[RejectCode, Array[Byte]] =
      Left(CoreRejectCodes.harmless(rejectBusinessCode))
    override protected def decodePayload(
        schemaVersion: Int,
        bytes: Array[Byte]
    ): Either[RejectCode, WholeBatchInput[String]] =
      Left(CoreRejectCodes.harmless(rejectBusinessCode))
  }

  private def sampleInput(pb: ProcessBatchId, items: Long, amt: Long): WholeBatchInput[String] =
    WholeBatchInput("payload", BatchManifest(pb, origId, lotId, items, amt, Vector.empty))

  private def sampleLotView(phase: String, activeBranches: Long = 1L, waitingJoins: Long = 0L): LotView =
    LotView(
      originalLotId = origId,
      lotId = lotId,
      workOrderId = woId,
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

  private def samplePoolView(
      poolId: CustodyPoolId,
      occSlots: Long = 0L
  ): CustodyPoolView =
    CustodyPoolView(
      poolId = poolId,
      poolPhase = CustodyPoolPhaseNames.Active,
      zoneKind = Some(CustodyZoneKind.SharedStaging),
      boundAreaId = None,
      maxBatchSlots = 2L,
      maxTotalItems = 100L,
      occupiedSlots = occSlots,
      reservedSlots = 0L,
      occupiedItems = 0L,
      reservedItems = 0L,
      occupiedAmountMinor = 0L,
      reservedAmountMinor = 0L,
      partitions = Map(part1 -> CustodyPartitionSnapshot(part1, 2L, 100L, 0L, 0L, 0L, 0L, 0L, 0L)),
      slots = Map.empty,
      lastComparisonOutcome = None,
      audit = None
    )

  "ActorBackedReBatchExecutor core prechecks and lineage/unlock faults" should {

    "enforce 5-field manifest perturbation, N->M fail-closed, corrupted waitingJoinCount fail-closed, and lock/unlock faults" in {
      val src1 = ReBatchSourceSpec(poolIdA, slot1, CustodyEntryId("e-s1"), pb1, woId, lotId, 10L, 1000L)
      val src2 = ReBatchSourceSpec(poolIdA, slot2, CustodyEntryId("e-s2"), pb2, woId, lotId, 10L, 1000L)
      val tgt1 = ReBatchTargetSpec(poolIdA, ProcessBatchId("pb-t1"), woId, lotId, 20L, 2000L)
      val tgt2 = ReBatchTargetSpec(poolIdA, ProcessBatchId("pb-t2"), woId, lotId, 10L, 1000L)
      val rbId = ReBatchId("rb-exec-unit")
      val seq = new AtomicLong(0L)
      val batchCodec = new BatchCodec("rb.exec.in")

      val lotViewRef =
        new AtomicReference[LotView](sampleLotView(LotPhase.Active.name, activeBranches = 2L, waitingJoins = 0L))
      val topoEdgeMode = new AtomicReference[String]("OK")
      val recordedEdges = new CopyOnWriteArrayList[TopologyEdgeRequest]()
      val stubLot = testKit.spawn(Behaviors.receiveMessage[LotCommand] {
        case c: LotCommand.GetLotSnapshot =>
          c.replyTo ! lotViewRef.get()
          Behaviors.same
        case c: LotCommand.RecordTopologyEdgeCommand =>
          val _ = recordedEdges.add(c.edge)
          topoEdgeMode.get() match {
            case "REJECT" => c.replyTo ! Left(CoreRejectCodes.harmless("TOPO_EDGE_FAIL"))
            case "TIMEOUT" => ()
            case _ => c.replyTo ! Right(LotMutationReply(Vector("Ok"), Some("Ok"), None, lotViewRef.get()))
          }
          Behaviors.same
        case _ => Behaviors.same
      })

      val unlockResponse = new AtomicReference[Either[RejectCode, CustodyPoolView]](Right(samplePoolView(poolIdA)))
      val poolViewRef = new AtomicReference[CustodyPoolView](samplePoolView(poolIdA))
      val lockCalls = new AtomicInteger(0)
      val releaseCalls = new AtomicInteger(0)
      val lockFailOnCall = new AtomicInteger(0)
      val stubPool = testKit.spawn(Behaviors.receiveMessage[CustodyPoolCommand] {
        case c: LockEntryForReBatchCommand =>
          val n = lockCalls.incrementAndGet()
          if (lockFailOnCall.get() == n) c.replyTo ! Left(CoreRejectCodes.harmless("LOCK_BUSY"))
          else c.replyTo ! Right(poolViewRef.get())
          Behaviors.same
        case c: ReleaseReBatchLockCommand =>
          val _ = releaseCalls.incrementAndGet()
          c.replyTo ! unlockResponse.get()
          Behaviors.same
        case c: GetPoolSnapshot =>
          c.replyTo ! poolViewRef.get()
          Behaviors.same
        case c: ConsumeLockedEntryForReBatchCommand =>
          c.replyTo ! Right(poolViewRef.get())
          Behaviors.same
        case c: ReserveSlotCommand =>
          c.replyTo ! Left(CoreRejectCodes.harmless("RES_DENIED"))
          Behaviors.same
        case _ => Behaviors.same
      })
      val poolDesc =
        CustodyPoolDescriptor(poolIdA, CustodyZoneKind.SharedStaging, None, Vector(slot1), Vector(part1), stubPool)

      def mkExec(
          execToken: Option[ExecutionTokenId] = Some(ExecutionTokenId("et-ok")),
          targetInputs: Map[ProcessBatchId, WholeBatchInput[String]] = Map(
            tgt1.targetProcessBatchId -> sampleInput(tgt1.targetProcessBatchId, 20L, 2000L)
          ),
          poolsMap: Map[CustodyPoolId, CustodyPoolDescriptor] = Map(poolIdA -> poolDesc),
          lotsMap: Map[LotId, akka.actor.typed.ActorRef[LotCommand]] = Map(lotId -> stubLot),
          sourceKeys: Map[(CustodyPoolId, CustodySlotId, CustodyEntryId), CustodyKey] = Map(
            (poolIdA, slot1, src1.entryId) -> CustodyKey("ck-s1"),
            (poolIdA, src2.slotId, src2.entryId) -> CustodyKey("ck-s2")
          )
      ): ActorBackedReBatchExecutor[WholeBatchInput[String]] = {
        val ctx = ReBatchExecutionContext[WholeBatchInput[String]](
          originalLotId = origId,
          targetNode = nodeA,
          targetAreaId = areaA,
          targetInputCodec = batchCodec,
          sourceExecutionTokenId = execToken,
          targetInputs = targetInputs,
          sourceCustodyKeys = sourceKeys,
          defaultGroupKey = GroupKey("g1"),
          defaultPriorityTier = 1L,
          leaseTtlMillis = 60000L,
          seqCounter = seq,
          onTargetsMaterialized = _ => ()
        )
        new ActorBackedReBatchExecutor[WholeBatchInput[String]](ctx, poolsMap, lotsMap, 150.millis, () => baseEpochMs)
      }

      // 1. lockSources: upfront 2-source pool & non-blank key prechecks (zero lock calls), then partial-lock fail
      lockCalls.set(0)
      mkExec(poolsMap = Map.empty)
        .lockSources(ReBatchLockSourcesRequest(rbId, woId, lotId, Vector(src1), 10L, 1000L))
        .futureValue shouldBe ReBatchLockSourcesResult.SourceLockFailed(
        hasPartialLocks = false,
        reason = CustodyDeliveryRejectCodes.UnknownPool
      )
      mkExec()
        .lockSources(
          ReBatchLockSourcesRequest(rbId, woId, lotId, Vector(src1, src2.copy(poolId = poolIdB)), 20L, 2000L)
        )
        .futureValue shouldBe ReBatchLockSourcesResult.SourceLockFailed(
        hasPartialLocks = false,
        reason = CustodyDeliveryRejectCodes.UnknownPool
      )
      mkExec(sourceKeys = Map((poolIdA, slot1, src1.entryId) -> CustodyKey("ck-s1")))
        .lockSources(ReBatchLockSourcesRequest(rbId, woId, lotId, Vector(src1, src2), 20L, 2000L))
        .futureValue shouldBe ReBatchLockSourcesResult.SourceLockFailed(
        hasPartialLocks = false,
        reason = CustodyDeliveryRejectCodes.ReBatchMissingCustodyKey
      )
      mkExec(
        sourceKeys = Map(
          (poolIdA, slot1, src1.entryId) -> CustodyKey("ck-s1"),
          (poolIdA, src2.slotId, src2.entryId) -> CustodyKey("   ")
        )
      ).lockSources(ReBatchLockSourcesRequest(rbId, woId, lotId, Vector(src1, src2), 20L, 2000L))
        .futureValue shouldBe ReBatchLockSourcesResult.SourceLockFailed(
        hasPartialLocks = false,
        reason = CustodyDeliveryRejectCodes.ReBatchMissingCustodyKey
      )
      mkExec(sourceKeys = Map((poolIdA, slot1, src1.entryId) -> CustodyKey("   ")))
        .lockSources(ReBatchLockSourcesRequest(rbId, woId, lotId, Vector(src1), 10L, 1000L))
        .futureValue shouldBe ReBatchLockSourcesResult.SourceLockFailed(
        hasPartialLocks = false,
        reason = CustodyDeliveryRejectCodes.ReBatchMissingCustodyKey
      )
      lockCalls.get() shouldBe 0

      lockFailOnCall.set(2)
      mkExec()
        .lockSources(ReBatchLockSourcesRequest(rbId, woId, lotId, Vector(src1, src2), 20L, 2000L))
        .futureValue shouldBe ReBatchLockSourcesResult.SourceLockFailed(hasPartialLocks = true, reason = "LOCK_BUSY")

      // 2. commitLineage: UnknownLot, N->M fail-closed, 1->1 non-Active, 2->1 corrupted counters & partial merge
      val exec = mkExec()
      val tgt10 = tgt1.copy(itemCount = 10L, amountMinor = 1000L)
      mkExec(lotsMap = Map.empty)
        .commitLineage(ReBatchCommitLineageRequest(rbId, woId, lotId, Vector(src1), Vector(tgt10), 10L, 1000L))
        .futureValue shouldBe ReBatchCommitLineageResult.LineageFault(CustodyDeliveryRejectCodes.UnknownLot)
      exec
        .commitLineage(
          ReBatchCommitLineageRequest(rbId, woId, lotId, Vector(src1, src2), Vector(tgt10, tgt2), 20L, 2000L)
        )
        .futureValue shouldBe ReBatchCommitLineageResult.LineageFault(
        CustodyDeliveryRejectCodes.UnsupportedManyToManyReBatch
      )

      lotViewRef.set(sampleLotView(LotPhase.Terminal.name))
      exec
        .commitLineage(ReBatchCommitLineageRequest(rbId, woId, lotId, Vector(src1), Vector(tgt10), 10L, 1000L))
        .futureValue shouldBe ReBatchCommitLineageResult.LineageFault(CoreRejectCodes.InvalidState)
      exec
        .commitLineage(ReBatchCommitLineageRequest(rbId, woId, lotId, Vector(src1, src2), Vector(tgt1), 20L, 2000L))
        .futureValue shouldBe ReBatchCommitLineageResult.LineageFault(CoreRejectCodes.InvalidState)

      Vector((0L, 0L), (-1L, 0L), (1L, 1L), (1L, -1L), (2L, 3L), (3L, 0L)).foreach { case (ab, wj) =>
        lotViewRef.set(sampleLotView(LotPhase.Active.name, activeBranches = ab, waitingJoins = wj))
        exec
          .commitLineage(ReBatchCommitLineageRequest(rbId, woId, lotId, Vector(src1, src2), Vector(tgt1), 20L, 2000L))
          .futureValue shouldBe ReBatchCommitLineageResult.LineageFault(CoreRejectCodes.InvalidState)
      }

      lotViewRef.set(sampleLotView(LotPhase.Active.name, activeBranches = 1L, waitingJoins = 0L))
      exec
        .commitLineage(ReBatchCommitLineageRequest(rbId, woId, lotId, Vector(src1, src2), Vector(tgt1), 20L, 2000L))
        .futureValue shouldBe ReBatchCommitLineageResult.LineageCommitted(s"rebatch-lineage:${rbId.value}")

      lotViewRef.set(sampleLotView(LotPhase.Active.name, activeBranches = 2L, waitingJoins = 0L))
      topoEdgeMode.set("REJECT")
      exec
        .commitLineage(ReBatchCommitLineageRequest(rbId, woId, lotId, Vector(src1, src2), Vector(tgt1), 20L, 2000L))
        .futureValue shouldBe ReBatchCommitLineageResult.LineageFault("TOPO_EDGE_FAIL")

      // Merge crash-recovery: partial JoinWait (3 active, 1 already waited -> exactly 2 JoinWaits + 1 Join)
      // and already-waited Join (2 active, 2 already waited -> 0 JoinWaits + 1 Join; plus Join REJECT path)
      val src3a = src1.copy(itemCount = 5L, amountMinor = 500L)
      val src3b = src2.copy(itemCount = 5L, amountMinor = 500L)
      val src3c = ReBatchSourceSpec(
        poolIdA,
        CustodySlotId("slot-3"),
        CustodyEntryId("e-s3"),
        ProcessBatchId("pb-exec-3"),
        woId,
        lotId,
        10L,
        1000L
      )
      val forkId = ForkId(s"rebatch-fork-${rbId.value}")
      val br1 = BranchId(s"rebatch-br-${pb1.value}")
      val br2 = BranchId(s"rebatch-br-${pb2.value}")
      val br3 = BranchId("rebatch-br-pb-exec-3")
      val brTgt = BranchId(s"rebatch-br-${tgt1.targetProcessBatchId.value}")

      topoEdgeMode.set("OK")
      recordedEdges.clear()
      lotViewRef.set(sampleLotView(LotPhase.Active.name, activeBranches = 3L, waitingJoins = 1L))
      exec
        .commitLineage(
          ReBatchCommitLineageRequest(rbId, woId, lotId, Vector(src3a, src3b, src3c), Vector(tgt1), 20L, 2000L)
        )
        .futureValue shouldBe ReBatchCommitLineageResult.LineageCommitted(s"rebatch-lineage:${rbId.value}")
      val expectedWait3 = TopologyEdgeRequest.JoinWait(forkId, Vector(br1, br2, br3), conservationPreserved = true)
      val expectedJoin3 =
        TopologyEdgeRequest.Join(Vector(br1, br2, br3), brTgt, 20L, 2000L, conservationPreserved = true)
      recordedEdges.asScala.toVector shouldBe Vector(expectedWait3, expectedWait3, expectedJoin3)

      recordedEdges.clear()
      lotViewRef.set(sampleLotView(LotPhase.Active.name, activeBranches = 2L, waitingJoins = 2L))
      exec
        .commitLineage(ReBatchCommitLineageRequest(rbId, woId, lotId, Vector(src1, src2), Vector(tgt1), 20L, 2000L))
        .futureValue shouldBe ReBatchCommitLineageResult.LineageCommitted(s"rebatch-lineage:${rbId.value}")
      recordedEdges.asScala.toVector shouldBe Vector(
        TopologyEdgeRequest.Join(Vector(br1, br2), brTgt, 20L, 2000L, conservationPreserved = true)
      )

      topoEdgeMode.set("REJECT")
      exec
        .commitLineage(ReBatchCommitLineageRequest(rbId, woId, lotId, Vector(src1, src2), Vector(tgt1), 20L, 2000L))
        .futureValue shouldBe ReBatchCommitLineageResult.LineageFault("TOPO_EDGE_FAIL")
      topoEdgeMode.set("OK")

      // 3. materializeTargets: missing/blank token + 5-field validateTargetManifest perturbation + NoVacantSlotAvailable
      val matReq = ReBatchMaterializeTargetsRequest(
        rbId,
        woId,
        lotId,
        Vector(src1, src2),
        Vector(tgt1),
        "lineage-receipt-1",
        20L,
        2000L
      )
      mkExec(execToken = None).materializeTargets(matReq).futureValue shouldBe
        ReBatchMaterializeTargetsResult.MaterializeFault(CustodyDeliveryRejectCodes.UnknownBatchContext)
      mkExec(execToken = Some(ExecutionTokenId("   "))).materializeTargets(matReq).futureValue shouldBe
        ReBatchMaterializeTargetsResult.MaterializeFault(CustodyDeliveryRejectCodes.UnknownBatchContext)
      mkExec(targetInputs = Map.empty).materializeTargets(matReq).futureValue shouldBe
        ReBatchMaterializeTargetsResult.MaterializeFault(CustodyDeliveryRejectCodes.UnknownBatchContext)

      val okIn = sampleInput(tgt1.targetProcessBatchId, 20L, 2000L)
      Vector(
        okIn.copy(manifest = okIn.manifest.copy(batchId = ProcessBatchId("pb-wrong"))),
        okIn.copy(manifest = okIn.manifest.copy(lotId = LotId("lot-wrong"))),
        okIn.copy(manifest = okIn.manifest.copy(originalLotId = OriginalLotId("orig-wrong"))),
        okIn.copy(manifest = okIn.manifest.copy(itemCount = 19L)),
        okIn.copy(manifest = okIn.manifest.copy(totalAmountMinor = 1999L))
      ).foreach { badIn =>
        mkExec(targetInputs = Map(tgt1.targetProcessBatchId -> badIn)).materializeTargets(matReq).futureValue shouldBe
          ReBatchMaterializeTargetsResult.MaterializeFault(CustodyDeliveryRejectCodes.ReBatchManifestMismatch)
      }

      poolViewRef.set(samplePoolView(poolIdA, occSlots = 2L))
      exec.materializeTargets(matReq).futureValue shouldBe
        ReBatchMaterializeTargetsResult.MaterializeFault(CustodyDeliveryRejectCodes.NoVacantSlotAvailable)

      poolViewRef.set(samplePoolView(poolIdA, occSlots = 0L))
      exec.materializeTargets(matReq).futureValue shouldBe
        ReBatchMaterializeTargetsResult.MaterializeFault("RES_DENIED")

      // 4. compensateLocks: upfront validation matrix (ZERO ReleaseReBatchLockCommand calls!), then idempotent & fault paths
      releaseCalls.set(0)
      val baseComp = ReBatchCompensateLocksRequest(rbId, woId, lotId, Vector(src1), "partial-fail")
      val invalidCompCases: Vector[(ReBatchCompensateLocksRequest, String)] = Vector(
        (baseComp.copy(sources = Vector.empty), CustodyReBatchRejectCodes.EmptySources),
        (baseComp.copy(reBatchId = ReBatchId("   ")), CustodyReBatchRejectCodes.InvalidId),
        (baseComp.copy(workOrderId = WorkOrderId("   ")), CustodyReBatchRejectCodes.CrossWorkOrderForbidden),
        (baseComp.copy(lotId = LotId("   ")), CustodyReBatchRejectCodes.LotIdMutationForbidden),
        (baseComp.copy(lockFailureReason = "   "), CustodyReBatchRejectCodes.ControlAuditRequired),
        (
          baseComp.copy(sources = Vector(src1.copy(poolId = CustodyPoolId("   ")))),
          CustodyDeliveryRejectCodes.ReBatchManifestMismatch
        ),
        (
          baseComp.copy(sources = Vector(src1.copy(slotId = CustodySlotId("   ")))),
          CustodyDeliveryRejectCodes.ReBatchManifestMismatch
        ),
        (
          baseComp.copy(sources = Vector(src1.copy(entryId = CustodyEntryId("   ")))),
          CustodyDeliveryRejectCodes.ReBatchManifestMismatch
        ),
        (
          baseComp.copy(sources = Vector(src1.copy(processBatchId = ProcessBatchId("   ")))),
          CustodyDeliveryRejectCodes.ReBatchManifestMismatch
        ),
        (
          baseComp.copy(sources = Vector(src1.copy(workOrderId = WorkOrderId("wo-other")))),
          CustodyReBatchRejectCodes.CrossWorkOrderForbidden
        ),
        (
          baseComp.copy(sources = Vector(src1.copy(lotId = LotId("lot-other")))),
          CustodyReBatchRejectCodes.LotIdMutationForbidden
        ),
        (
          baseComp.copy(sources = Vector(src1.copy(itemCount = 0L))),
          CustodyReBatchRejectCodes.EmptyProcessBatch
        ),
        (
          baseComp.copy(sources = Vector(src1.copy(amountMinor = -1L))),
          CustodyReBatchRejectCodes.NegativeAmount
        ),
        (
          baseComp.copy(sources = Vector(src1, src2.copy(processBatchId = src1.processBatchId))),
          CustodyPoolRejectCodes.DuplicateLocation
        ),
        (
          baseComp.copy(sources = Vector(src1, src2.copy(entryId = src1.entryId))),
          CustodyPoolRejectCodes.DuplicateLocation
        ),
        (
          baseComp.copy(sources = Vector(src1, src2.copy(slotId = src1.slotId))),
          CustodyPoolRejectCodes.DuplicateLocation
        ),
        (
          baseComp.copy(sources = Vector(src1, src2.copy(poolId = poolIdB))),
          CustodyDeliveryRejectCodes.UnknownPool
        )
      )
      invalidCompCases.foreach { case (badReq, expectedCode) =>
        exec.compensateLocks(badReq).futureValue shouldBe ReBatchCompensateLocksResult.CompensationFault(expectedCode)
      }
      mkExec(poolsMap = Map.empty).compensateLocks(baseComp).futureValue shouldBe
        ReBatchCompensateLocksResult.CompensationFault(CustodyDeliveryRejectCodes.UnknownPool)
      releaseCalls.get() shouldBe 0

      // Valid boundary (itemCount = 1L, amountMinor = 0L) + AlreadyUnlockedCodes idempotency + fatal unlock fault
      exec
        .compensateLocks(baseComp.copy(sources = Vector(src1.copy(itemCount = 1L, amountMinor = 0L))))
        .futureValue shouldBe ReBatchCompensateLocksResult.LocksCompensated(allLocksReleased = true)
      Vector(
        CustodyPoolRejectCodes.EntryNotLocked,
        CustodyPoolRejectCodes.EntryNotFound,
        CustodyPoolRejectCodes.ReBatchLockMismatch
      ).foreach { code =>
        unlockResponse.set(Left(CoreRejectCodes.harmless(code)))
        exec.compensateLocks(baseComp).futureValue shouldBe
          ReBatchCompensateLocksResult.LocksCompensated(allLocksReleased = true)
      }
      unlockResponse.set(Left(CoreRejectCodes.harmless("POOL_HALTED_FATAL")))
      exec.compensateLocks(baseComp).futureValue shouldBe
        ReBatchCompensateLocksResult.CompensationFault("POOL_HALTED_FATAL")
    }

    "enforce single-clause distinctSources isolation, source/target identity, target descriptor/codec prechecks, SlotNotVacant exhaustion, and ReserveSlot timeout" in {
      val consumeCalls = new AtomicInteger(0)
      val reserveAttempts = new CopyOnWriteArrayList[CustodySlotId]()
      val reserveMode = new AtomicReference[String]("OK")
      val viewRef = new AtomicReference[CustodyPoolView](samplePoolView(poolIdA))
      val stubPool = testKit.spawn(Behaviors.receiveMessage[CustodyPoolCommand] {
        case c: ConsumeLockedEntryForReBatchCommand =>
          val _ = consumeCalls.incrementAndGet()
          c.replyTo ! Right(viewRef.get())
          Behaviors.same
        case c: GetPoolSnapshot =>
          c.replyTo ! viewRef.get()
          Behaviors.same
        case c: ReserveSlotCommand =>
          val _ = reserveAttempts.add(c.slotId)
          reserveMode.get() match {
            case "SLOT_NOT_VACANT" =>
              c.replyTo ! Left(CoreRejectCodes.harmless(CustodyPoolRejectCodes.SlotNotVacant))
            case "TIMEOUT_RESERVE" => ()
            case _ => c.replyTo ! Right(viewRef.get())
          }
          Behaviors.same
        case c: ConfirmDepositCommand =>
          c.replyTo ! Right(viewRef.get())
          Behaviors.same
        case _ => Behaviors.same
      })

      val rbId = ReBatchId("rb-iso-1")
      val src1 = ReBatchSourceSpec(poolIdA, slot1, CustodyEntryId("e-iso-1"), pb1, woId, lotId, 10L, 1000L)
      val src2 = ReBatchSourceSpec(poolIdA, slot2, CustodyEntryId("e-iso-2"), pb2, woId, lotId, 10L, 1000L)
      val tgt1 = ReBatchTargetSpec(poolIdA, ProcessBatchId("pb-iso-t1"), woId, lotId, 20L, 2000L)
      val baseMatReq = ReBatchMaterializeTargetsRequest(
        rbId,
        woId,
        lotId,
        Vector(src1, src2),
        Vector(tgt1),
        "rcpt-iso",
        20L,
        2000L
      )
      val validPoolDesc =
        CustodyPoolDescriptor(
          poolIdA,
          CustodyZoneKind.SharedStaging,
          None,
          Vector(slot1, slot2),
          Vector(part1),
          stubPool
        )

      def mkMatExec(
          poolsMap: Map[CustodyPoolId, CustodyPoolDescriptor] = Map(poolIdA -> validPoolDesc),
          codec: PayloadCodec[WholeBatchInput[String]] = new BatchCodec("iso.codec"),
          visited: Set[NodeId] = Set(nodeA),
          priorityTier: Long = 0L,
          deadlineOpt: Option[Long] = Some(0L)
      ): ActorBackedReBatchExecutor[WholeBatchInput[String]] =
        new ActorBackedReBatchExecutor[WholeBatchInput[String]](
          ReBatchExecutionContext(
            originalLotId = origId,
            targetNode = nodeA,
            targetAreaId = areaA,
            targetInputCodec = codec,
            sourceExecutionTokenId = Some(ExecutionTokenId("et-iso")),
            targetInputs = Map(tgt1.targetProcessBatchId -> sampleInput(tgt1.targetProcessBatchId, 20L, 2000L)),
            sourceCustodyKeys = Map.empty,
            defaultGroupKey = GroupKey("g-iso"),
            defaultPriorityTier = priorityTier,
            leaseTtlMillis = 60000L,
            seqCounter = new AtomicLong(0L),
            onTargetsMaterialized = _ => (),
            inheritedVisitedNodes = visited,
            inheritedDeadlineMillis = deadlineOpt
          ),
          poolsMap,
          Map.empty,
          120.millis,
          () => baseEpochMs
        )

      // 1. Self-consistent single-clause validateDistinctSources probes (R-39) + source/target identity probes (consumeCalls == 0)
      val preConsumeMatrix
          : Vector[(ActorBackedReBatchExecutor[WholeBatchInput[String]], ReBatchMaterializeTargetsRequest, String)] =
        Vector(
          // Only distinctEntries = false (distinct processBatchId, distinct (poolId, slotId), duplicate entryId)
          (
            mkMatExec(),
            baseMatReq.copy(sources = Vector(src1, src2.copy(entryId = src1.entryId))),
            CustodyPoolRejectCodes.DuplicateLocation
          ),
          // Only distinctSlots = false (distinct processBatchId, distinct entryId, duplicate (poolId, slotId))
          (
            mkMatExec(),
            baseMatReq.copy(sources = Vector(src1, src2.copy(slotId = src1.slotId))),
            CustodyPoolRejectCodes.DuplicateLocation
          ),
          // Only distinctBatches = false (duplicate processBatchId, distinct entryId, distinct (poolId, slotId))
          (
            mkMatExec(),
            baseMatReq.copy(sources = Vector(src1, src2.copy(processBatchId = src1.processBatchId))),
            CustodyPoolRejectCodes.DuplicateLocation
          ),
          // validateSingleSourceIdentity: blank poolId / slotId / entryId + lotId != lotId
          (
            mkMatExec(),
            baseMatReq.copy(sources = Vector(src1.copy(poolId = CustodyPoolId("   ")), src2)),
            CustodyDeliveryRejectCodes.ReBatchManifestMismatch
          ),
          (
            mkMatExec(),
            baseMatReq.copy(sources = Vector(src1.copy(slotId = CustodySlotId("   ")), src2)),
            CustodyDeliveryRejectCodes.ReBatchManifestMismatch
          ),
          (
            mkMatExec(),
            baseMatReq.copy(sources = Vector(src1.copy(entryId = CustodyEntryId("   ")), src2)),
            CustodyDeliveryRejectCodes.ReBatchManifestMismatch
          ),
          (
            mkMatExec(),
            baseMatReq.copy(sources = Vector(src1.copy(lotId = LotId("lot-other")), src2)),
            CustodyReBatchRejectCodes.LotIdMutationForbidden
          ),
          // validateTargetIdentity: blank targetPoolId
          (
            mkMatExec(),
            baseMatReq.copy(targets = Vector(tgt1.copy(targetPoolId = CustodyPoolId("   ")))),
            CustodyDeliveryRejectCodes.ReBatchManifestMismatch
          ),
          // validateContextFields: blank node inside inheritedVisitedNodes
          (
            mkMatExec(visited = Set(nodeA, NodeId("   "))),
            baseMatReq,
            CustodyDeliveryRejectCodes.UnknownBatchContext
          ),
          // validateSingleTarget: unknown targetPoolId, misconfigured target CustodyPoolDescriptor, codec encode failure
          (
            mkMatExec(),
            baseMatReq.copy(targets = Vector(tgt1.copy(targetPoolId = poolIdB))),
            CustodyDeliveryRejectCodes.UnknownPool
          ),
          (
            mkMatExec(
              poolsMap = Map(poolIdA -> validPoolDesc.copy(poolId = poolIdB))
            ),
            baseMatReq,
            CustodyDeliveryRejectCodes.UnknownPool
          ),
          (
            mkMatExec(poolsMap = Map(poolIdA -> validPoolDesc.copy(slotIds = Vector.empty))),
            baseMatReq,
            CustodyDeliveryRejectCodes.NoVacantSlotAvailable
          ),
          (
            mkMatExec(poolsMap = Map(poolIdA -> validPoolDesc.copy(slotIds = Vector(CustodySlotId("   "))))),
            baseMatReq,
            CustodyDeliveryRejectCodes.NoVacantSlotAvailable
          ),
          (
            mkMatExec(poolsMap = Map(poolIdA -> validPoolDesc.copy(partitionIds = Vector.empty))),
            baseMatReq,
            CustodyDeliveryRejectCodes.NoVacantSlotAvailable
          ),
          (
            mkMatExec(poolsMap = Map(poolIdA -> validPoolDesc.copy(partitionIds = Vector(CustodyPartitionId("   "))))),
            baseMatReq,
            CustodyDeliveryRejectCodes.NoVacantSlotAvailable
          ),
          (
            mkMatExec(codec = new FailingEncodeBatchCodec("fail.enc", "TARGET_ENCODE_REJECTED")),
            baseMatReq,
            "TARGET_ENCODE_REJECTED"
          )
        )
      preConsumeMatrix.foreach { case (ex, req, expectedCode) =>
        ex.materializeTargets(req).futureValue shouldBe ReBatchMaterializeTargetsResult.MaterializeFault(expectedCode)
      }
      consumeCalls.get() shouldBe 0

      // 2. Valid lower boundaries (priorityTier = 0L, inheritedDeadlineMillis = Some(0L)) succeed
      mkMatExec(priorityTier = 0L, deadlineOpt = Some(0L)).materializeTargets(baseMatReq).futureValue shouldBe
        ReBatchMaterializeTargetsResult.TargetsMaterialized(20L, 2000L)

      // 3. SlotNotVacant retry-exhaustion on 2-slot & 1-slot pools (kills remainingAttempts > 1 / - 1 mutants)
      reserveMode.set("SLOT_NOT_VACANT")
      reserveAttempts.clear()
      mkMatExec().materializeTargets(baseMatReq).futureValue shouldBe
        ReBatchMaterializeTargetsResult.MaterializeFault(CustodyPoolRejectCodes.SlotNotVacant)
      reserveAttempts.asScala.toVector shouldBe Vector(slot1, slot2)

      reserveAttempts.clear()
      val singleSlotDesc = validPoolDesc.copy(slotIds = Vector(slot1))
      mkMatExec(poolsMap = Map(poolIdA -> singleSlotDesc)).materializeTargets(baseMatReq).futureValue shouldBe
        ReBatchMaterializeTargetsResult.MaterializeFault(CustodyPoolRejectCodes.SlotNotVacant)
      reserveAttempts.asScala.toVector shouldBe Vector(slot1)

      // 4. ReserveSlotCommand ask timeout maps cleanly to ReBatchAskFailed with non-empty timeout detail
      reserveMode.set("TIMEOUT_RESERVE")
      val askFailPrefix = s"${CustodyDeliveryRejectCodes.ReBatchAskFailed}:"
      mkMatExec().materializeTargets(baseMatReq).futureValue match {
        case ReBatchMaterializeTargetsResult.MaterializeFault(r) =>
          r.take(askFailPrefix.length) shouldBe askFailPrefix
          val detail = r.drop(askFailPrefix.length)
          detail.trim.nonEmpty shouldBe true
          detail should not be "TimeoutException"
          detail should not be "AskTimeoutException"
          detail.contains("timed out") shouldBe true
        case other => fail(s"Expected MaterializeFault timeout on ReserveSlotCommand, got $other")
      }
    }
  }
}

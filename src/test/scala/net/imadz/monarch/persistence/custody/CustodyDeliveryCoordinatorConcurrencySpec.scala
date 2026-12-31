package net.imadz.monarch.persistence.custody

import akka.actor.typed.ActorRef
import net.imadz.monarch.domain._
import net.imadz.monarch.persistence.controlplane.ControlPlaneCommand._
import net.imadz.monarch.persistence.custody.CustodyDeliveryCommand._
import net.imadz.monarch.persistence.custody.CustodyPoolCommand._
import net.imadz.monarch.persistence.equipment.EquipmentHostCommand._
import net.imadz.monarch.persistence.equipment.EquipmentManagerCommand._
import net.imadz.monarch.persistence.equipment._
import net.imadz.monarch.persistence.workorder.WorkOrderCommand

import java.time.Instant
import java.util.concurrent.atomic.AtomicLong
import scala.concurrent.duration._

/** Causal concurrency & adversarial edge-case regression specs for `W2b4-07b1`:
  *   1. Synchronous pre-hook `PrepareCommand` rejection (`TOKEN_EXPIRED`) capacity release + back-to-back duplicate
  *      `SubmitEntryBatchCommand` serialization and failed-submission rollback.
  *   2. Token cache isolation on rejected submission, manager admission precheck before Lot dispatch, and post-register
  *      pull timeout retention.
  *   3. Late `UpdateTransferPlanDestination` pool-reservation cleanup after transfer termination.
  */
final class CustodyDeliveryCoordinatorConcurrencySpec extends CustodyDeliveryHardeningBase {

  private def submitBatch(
      handle: CustodyDeliveryRuntimeHandle[WholeBatchInput[String], String, String],
      woId: WorkOrderId,
      origId: OriginalLotId,
      lotId: LotId,
      pbId: ProcessBatchId,
      items: Long,
      amount: Long,
      tok: FencingToken
  ): Either[RejectCode, EntryBatchSubmissionAck] = {
    val subP = testKit.createTestProbe[Either[RejectCode, EntryBatchSubmissionAck]]()
    val in = WholeBatchInput(s"in-${pbId.value}", BatchManifest(pbId, origId, lotId, items, amount, Vector.empty))
    handle.coordinator ! SubmitEntryBatchCommand(
      woId,
      origId,
      lotId,
      nodeA,
      pbId,
      ExecutionTokenId("et-root"),
      in,
      256L,
      None,
      None,
      None,
      tok,
      subP.ref
    )
    subP.receiveMessage()
  }

  private def reportTerminalOk(
      hostRef: ActorRef[EquipmentHostCommand[WholeBatchInput[String], String]],
      payload: String = "OK"
  ): Unit = {
    val snap = hostSnap(hostRef)
    val eab = snap.activeAreaBatchId.getOrElse(fail("Expected active EAB on host"))
    val repP = testKit.createTestProbe[Either[RejectCode, Unit]]()
    hostRef ! ReportFromEquipment(eab, snap.taskRunEpoch, TerminalReport(payload), repP.ref)
    repP.receiveMessage() shouldBe Right(())
  }

  "CustodyDeliveryCoordinator concurrency hardening" should {

    "release EquipmentManager capacity on sync PrepareCommand reject and serialize duplicate SubmitEntryBatchCommand with rollback" in {
      val clockMs = new AtomicLong(baseEpochMs)
      val woId = WorkOrderId(uid("wo-sync"))
      val origId = OriginalLotId(uid("orig-sync"))
      val lotId = LotId(uid("lot-sync"))
      val aId = AreaId(uid("area-a-sync"))
      val bId = AreaId(uid("area-b-sync"))
      val eqA = EquipmentId(uid("eq-a-sync"))
      val eqB = EquipmentId(uid("eq-b-sync"))
      val registry = buildTwoAreaRegistry(woId, origId, lotId, aId, bId)
      val (handle, _, _) =
        buildRuntime(woId, origId, lotId, clockMs, aId, bId, Vector(eqA), Vector(eqB), registry)
      try {
        val (_, _, validTok) = bootstrapWoAndLot(handle, woId, origId, lotId, 30L, 3000L, clockMs)

        // Issue a short-lived token (5s), advance clock past its expiry, and submit an entry batch with it.
        // Lot accepts DispatchProcessBatchCommand (uses its own valid token), Manager registers it,
        // and EquipmentHost synchronously rejects PrepareCommand with TOKEN_EXPIRED before persisting PrepareRequested!
        val expTokP = testKit.createTestProbe[Either[RejectCode, IssueToken]]()
        handle.controlPlane ! IssueTokenCommand(
          LotTokenScope(woId, lotId, None),
          Instant.ofEpochMilli(clockMs.get()).plusSeconds(5L),
          opsActor,
          expTokP.ref
        )
        val expiredTok = expTokP.receiveMessage().fold(e => fail(e.toString), _.token)
        clockMs.addAndGet(10000L)

        val pbExp = ProcessBatchId("pb-sync-expired")
        val inExp = WholeBatchInput("exp", BatchManifest(pbExp, origId, lotId, 10L, 1000L, Vector.empty))
        val expSubP = testKit.createTestProbe[Either[RejectCode, EntryBatchSubmissionAck]]()
        handle.coordinator ! SubmitEntryBatchCommand(
          woId,
          origId,
          lotId,
          nodeA,
          pbExp,
          ExecutionTokenId("et-root"),
          inExp,
          256L,
          None,
          None,
          None,
          expiredTok,
          expSubP.ref
        )
        expSubP.receiveMessage() match {
          case Left(err) => err.businessCode shouldBe CoreRejectCodes.TokenExpired
          case Right(ack) => fail(s"Expected sync TOKEN_EXPIRED reject, got $ack")
        }

        // Manager capacity MUST be completely released (zero inFlight/usedItems leak) and activeBatchCount == 0!
        eventually {
          mgrSnap(handle.areaManagers(aId)).inFlightCount shouldBe 0
          mgrSnap(handle.areaManagers(aId)).usedItems shouldBe 0L
          hostSnap(handle.hosts((aId, eqA))).occupancyPhase shouldBe OccupancyPhase.Available
          coordSnap(handle.coordinator).activeBatchCount shouldBe 0
        }

        // Back-to-back duplicate SubmitEntryBatchCommand with identical ProcessBatchId MUST reject second synchronously!
        val pbDup = ProcessBatchId("pb-dup-race")
        val inDup = WholeBatchInput("dup", BatchManifest(pbDup, origId, lotId, 10L, 1000L, Vector.empty))
        val dupP1 = testKit.createTestProbe[Either[RejectCode, EntryBatchSubmissionAck]]()
        val dupP2 = testKit.createTestProbe[Either[RejectCode, EntryBatchSubmissionAck]]()
        handle.coordinator ! SubmitEntryBatchCommand(
          woId,
          origId,
          lotId,
          nodeA,
          pbDup,
          ExecutionTokenId("et-root"),
          inDup,
          256L,
          None,
          None,
          None,
          validTok,
          dupP1.ref
        )
        handle.coordinator ! SubmitEntryBatchCommand(
          woId,
          origId,
          lotId,
          nodeA,
          pbDup,
          ExecutionTokenId("et-root"),
          inDup,
          256L,
          None,
          None,
          None,
          validTok,
          dupP2.ref
        )
        dupP2.receiveMessage() match {
          case Left(err) =>
            err.businessCode shouldBe s"${CustodyDeliveryRuntimeRejectCodes.DuplicateProcessBatch}:${pbDup.value}"
          case Right(ack) => fail(s"Expected synchronous DuplicateProcessBatch reject, got $ack")
        }
        dupP1.receiveMessage().fold(e => fail(e.toString), _.equipmentAreaBatchId) should not be None

        // Failed submission MUST roll back submittingBatchIds so immediate retry with the SAME ProcessBatchId succeeds!
        val pbRetry = ProcessBatchId("pb-rollback-retry")
        val inTooBig = WholeBatchInput("big", BatchManifest(pbRetry, origId, lotId, 50L, 5000L, Vector.empty))
        val retryP1 = testKit.createTestProbe[Either[RejectCode, EntryBatchSubmissionAck]]()
        handle.coordinator ! SubmitEntryBatchCommand(
          woId,
          origId,
          lotId,
          nodeA,
          pbRetry,
          ExecutionTokenId("et-root"),
          inTooBig,
          256L,
          None,
          None,
          None,
          validTok,
          retryP1.ref
        )
        retryP1.receiveMessage() match {
          case Left(err) => err.businessCode shouldBe CoreRejectCodes.DispatchExceedsLotTotals
          case Right(ack) => fail(s"Expected Lot capacity rejection for oversized batch, got $ack")
        }

        val inValid = WholeBatchInput("ok", BatchManifest(pbRetry, origId, lotId, 10L, 1000L, Vector.empty))
        val retryP2 = testKit.createTestProbe[Either[RejectCode, EntryBatchSubmissionAck]]()
        handle.coordinator ! SubmitEntryBatchCommand(
          woId,
          origId,
          lotId,
          nodeA,
          pbRetry,
          ExecutionTokenId("et-root"),
          inValid,
          256L,
          None,
          None,
          None,
          validTok,
          retryP2.ref
        )
        retryP2.receiveMessage().fold(e => fail(e.toString), _.processBatchId) shouldBe pbRetry
      } finally handle.stop()
    }

    "never poison lotTokens on rejected SubmitEntryBatchCommand, precheck manager admission before Lot dispatch, and retain activeBatches on post-register pull timeout" in {
      val clockMs = new AtomicLong(baseEpochMs + 1000L)
      val woId = WorkOrderId(uid("wo-f1"))
      val origId = OriginalLotId(uid("orig-f1"))
      val lotId = LotId(uid("lot-f1"))
      val aId = AreaId(uid("area-f1-a"))
      val bId = AreaId(uid("area-f1-b"))
      val eqA = EquipmentId(uid("eq-f1-a"))
      val eqB = EquipmentId(uid("eq-f1-b"))
      val registry = buildTwoAreaRegistry(woId, origId, lotId, aId, bId)
      val (handle, _, _) =
        buildRuntime(woId, origId, lotId, clockMs, aId, bId, Vector(eqA), Vector(eqB), registry)
      try {
        val (_, lotRef, validTok) = bootstrapWoAndLot(handle, woId, origId, lotId, 30L, 3000L, clockMs)

        // 1. Precheck rejects Area Draining BEFORE touching LotEntity (zero orphaned inFlightItems!)
        val drainP = testKit.createTestProbe[Either[RejectCode, EquipmentManagerView]]()
        handle.areaManagers(aId) ! DrainAreaCommand(opsActor.operatorId, opsActor.role, "drain-f1", drainP.ref)
        drainP.receiveMessage().fold(e => fail(e.toString), _.maintenanceMode) shouldBe AreaMaintenanceMode.Draining

        val pbDrain = ProcessBatchId("pb-f1-drain")
        submitBatch(handle, woId, origId, lotId, pbDrain, 10L, 1000L, validTok) shouldBe
          Left(CoreRejectCodes.harmless(EquipmentManagerRejectCodes.AreaMaintenanceDraining))
        lotSnap(lotRef).inFlightItems shouldBe 0L
        coordSnap(handle.coordinator).activeBatchCount shouldBe 0

        val resumeP = testKit.createTestProbe[Either[RejectCode, EquipmentManagerView]]()
        handle.areaManagers(aId) ! ResumeAreaCommand(opsActor.operatorId, opsActor.role, "resume-f1", resumeP.ref)
        resumeP.receiveMessage().fold(e => fail(e.toString), _.maintenanceMode) shouldBe AreaMaintenanceMode.Normal

        // 2. Live batch pb1 starts on Host A; rejected pbBad with expired token MUST NOT poison lotTokens(lotId)!
        val pb1 = ProcessBatchId("pb-f1-live")
        submitBatch(handle, woId, origId, lotId, pb1, 10L, 1000L, validTok).fold(
          e => fail(e.toString),
          _.processBatchId
        ) shouldBe pb1
        eventually {
          hostSnap(handle.hosts((aId, eqA))).executionState shouldBe EquipmentState.Running
        }

        val shortTokP = testKit.createTestProbe[Either[RejectCode, IssueToken]]()
        handle.controlPlane ! IssueTokenCommand(
          LotTokenScope(woId, lotId, None),
          Instant.ofEpochMilli(clockMs.get()).plusSeconds(2L),
          opsActor,
          shortTokP.ref
        )
        val expiredTok = shortTokP.receiveMessage().fold(e => fail(e.toString), _.token)
        clockMs.addAndGet(5000L)

        // Rejected by LotEntity (exceeds remaining 20L -> 50L) carrying expiredTok MUST NOT overwrite cached validTok!
        val pbBad = ProcessBatchId("pb-f1-poison")
        submitBatch(handle, woId, origId, lotId, pbBad, 50L, 5000L, expiredTok) shouldBe
          Left(CoreRejectCodes.harmless(CoreRejectCodes.DispatchExceedsLotTotals))

        // Complete pb1 on Host A -> hops to Host B using untouched cached validTok!
        reportTerminalOk(handle.hosts((aId, eqA)))
        eventually {
          hostSnap(handle.hosts((bId, eqB))).executionState shouldBe EquipmentState.Running
        }
        reportTerminalOk(handle.hosts((bId, eqB)))
        eventually {
          lotSnap(lotRef).completedItems shouldBe 10L
          coordSnap(handle.coordinator).activeBatchCount shouldBe 0
        }

        // 3. Post-registration pull ask timeout MUST NOT erase activeBatches!
        val silentHostProbe = testKit.createTestProbe[EquipmentHostCommand[WholeBatchInput[String], String]]()
        val shortSettings = CustodyDeliverySettings
          .create(
            askTimeout = 250.millis,
            directTransportLeaseTtl = 60.seconds,
            poolReservationLeaseTtl = 60.seconds,
            defaultGroupKey = GroupKey("grp-to"),
            defaultPriorityTier = 1L,
            transferSettings =
              DeliveryTransferSettings.create(30.seconds, 30.seconds, 2L, 50, 2).fold(e => fail(e.toString), identity)
          )
          .fold(e => fail(e.toString), identity)
        val coordTo = testKit.spawn(CustodyDeliveryCoordinator[WholeBatchInput[String], String, String](shortSettings))
        val bindP = testKit.createTestProbe[Either[RejectCode, CoordinatorView]]()
        coordTo ! BindTopologyCommand(
          CoordinatorTopology(
            registry = registry,
            controlPlane = handle.controlPlane,
            workOrders = Map(woId -> testKit.createTestProbe[WorkOrderCommand]().ref),
            lots = Map(lotId -> lotRef),
            areaManagers = handle.areaManagers,
            hostsByArea = Map(aId -> Vector(eqA -> silentHostProbe.ref), bId -> Vector(eqB -> silentHostProbe.ref)),
            hosts = Map((aId, eqA) -> silentHostProbe.ref, (bId, eqB) -> silentHostProbe.ref),
            pools = Map.empty,
            terminalExitActor = Some(opsActor)
          ),
          bindP.ref
        )
        bindP.receiveMessage().fold(e => fail(e.toString), _.topologyBound) shouldBe true
        val pbTo = ProcessBatchId("pb-f1-pull-timeout")
        val inTo = WholeBatchInput("to", BatchManifest(pbTo, origId, lotId, 10L, 1000L, Vector.empty))
        val toP = testKit.createTestProbe[Either[RejectCode, EntryBatchSubmissionAck]]()
        coordTo ! SubmitEntryBatchCommand(
          woId,
          origId,
          lotId,
          nodeA,
          pbTo,
          ExecutionTokenId("et-root"),
          inTo,
          256L,
          None,
          None,
          None,
          validTok,
          toP.ref
        )
        toP.receiveMessage(3.seconds) shouldBe
          Left(CoreRejectCodes.harmless(s"${CustodyDeliveryRuntimeRejectCodes.HostPullFailed}:TimeoutException"))
        coordSnap(coordTo).activeBatchCount shouldBe 1
        mgrSnap(handle.areaManagers(aId)).queuedCount shouldBe 1
        testKit.stop(coordTo)
      } finally handle.stop()
    }

    "cancel late diverted pool reservations arriving after transfer termination" in {
      val clockMs = new AtomicLong(baseEpochMs)
      val woId = WorkOrderId(uid("wo-rb-guard"))
      val origId = OriginalLotId(uid("orig-rb-guard"))
      val lotId = LotId(uid("lot-rb-guard"))
      val aId = AreaId(uid("area-a-rbg"))
      val bId = AreaId(uid("area-b-rbg"))
      val eqA = EquipmentId(uid("eq-a-rbg"))
      val eqB = EquipmentId(uid("eq-b-rbg"))
      val registry = buildTwoAreaRegistry(woId, origId, lotId, aId, bId)
      val (handle, _, sharedId) =
        buildRuntime(woId, origId, lotId, clockMs, aId, bId, Vector(eqA), Vector(eqB), registry)
      try {
        val _ = bootstrapWoAndLot(handle, woId, origId, lotId, 20L, 2000L, clockMs)

        // Late UpdateTransferPlanDestination after transfer termination MUST cancel the orphaned pool reservation!
        val orphanSlot = CustodySlotId("sh-5")
        val orphanResId = CustodyReservationId("res-late-divert")
        val orphanPb = ProcessBatchId("pb-late-divert")
        val resP = testKit.createTestProbe[Either[RejectCode, CustodyPoolView]]()
        handle.custodyPools(sharedId) ! ReserveSlotCommand(
          sharedId,
          orphanSlot,
          CustodyPartitionId("ps"),
          orphanResId,
          orphanPb,
          woId,
          lotId,
          origId,
          5L,
          500L,
          Some(60000L),
          duplicateCustodyElsewhere = false,
          replyTo = resP.ref
        )
        resP.receiveMessage().fold(e => fail(e.toString), _.reservedSlots) shouldBe 1L

        val dummyCtx = ActiveBatchContext(
          woId,
          origId,
          lotId,
          orphanPb,
          nodeA,
          aId,
          ExecutionTokenId("et-root"),
          WholeBatchInput("late", BatchManifest(orphanPb, origId, lotId, 5L, 500L, Vector.empty)),
          128L,
          GroupKey("grp-harden"),
          1L,
          None
        )
        val orphanDest = TransferDestBindingSpec.ToCustodyPool[WholeBatchInput[String]](
          sharedId,
          orphanSlot,
          CustodyPartitionId("ps"),
          CustodyEntryId("ent-late-divert"),
          nodeA,
          aId,
          StagedCustodyPurpose.BufferedForArea
        )
        handle.coordinator ! UpdateTransferPlanDestination(
          TransferId("xfer-already-terminated"),
          CustodyDeliveryPlanner.poolLocationRef(sharedId),
          orphanResId,
          clockMs.get() + 60000L,
          orphanDest,
          dummyCtx
        )

        eventually {
          poolSnap(handle.custodyPools(sharedId)).reservedSlots shouldBe 0L
        }
      } finally handle.stop()
    }

  }
}

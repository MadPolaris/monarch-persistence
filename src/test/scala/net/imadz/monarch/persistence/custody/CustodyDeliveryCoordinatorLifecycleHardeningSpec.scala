package net.imadz.monarch.persistence.custody

import akka.actor.ActorNotFound
import akka.actor.typed.ActorRef
import net.imadz.monarch.domain._
import net.imadz.monarch.persistence.controlplane.ControlPlaneCommand._
import net.imadz.monarch.persistence.custody.CustodyDeliveryCommand._
import net.imadz.monarch.persistence.equipment.EquipmentHostCommand._
import net.imadz.monarch.persistence.equipment._
import net.imadz.monarch.persistence.lot._

import java.time.Instant
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.atomic.{AtomicBoolean, AtomicInteger, AtomicLong}
import scala.concurrent.duration._
import scala.jdk.CollectionConverters._

/** Causal lifecycle & precheck regression suite for `W2b4-07b1` (`R-19`, `R-26`, `R-27`, `R-34`):
  *   1. `DeliveryTransfer` child actor termination across `Delivered`, `AbortedAtSource`, and startup failure
  *   2. Pre-mutation identity & `OriginalLotId` parity guards on Coordinator and Bootstrap external commands
  *   3. `PrepareFailureAction.RedispatchInArea` retention and draining on 1-host / busy-sibling areas
  *   4. `ActiveInArea` context retention across `NotifyHostAvailable` while outbox is un-ACKed
  */
final class CustodyDeliveryCoordinatorLifecycleHardeningSpec extends CustodyDeliveryHardeningBase {

  private def assertZeroLiveTransferChildren(
      coordinatorRef: ActorRef[CustodyDeliveryCommand[WholeBatchInput[String], String, String]]
  ): Unit = {
    eventually {
      coordSnap(coordinatorRef).activeTransferCount shouldBe 0
      coordSnap(coordinatorRef).activeTransferIds shouldBe Vector.empty
    }
    val sel = system.classicSystem.actorSelection(coordinatorRef.path / "custody-xfer-*")
    val resolved = sel.resolveOne(200.millis).failed.futureValue
    resolved match {
      case _: ActorNotFound => ()
      case other => fail(s"Expected ActorNotFound for stopped transfer children, got $other")
    }
  }

  private def makeInput(
      pbId: ProcessBatchId,
      origId: OriginalLotId,
      lotId: LotId,
      items: Long,
      amount: Long
  ): WholeBatchInput[String] =
    WholeBatchInput(s"lc-${pbId.value}", BatchManifest(pbId, origId, lotId, items, amount, Vector.empty))

  "CustodyDeliveryCoordinator lifecycle & precheck hardening" should {

    "stop and watch-terminate DeliveryTransfer child actors across Delivered, AbortedAtSource, and startup failure" in {
      val clockMs = new AtomicLong(baseEpochMs)
      val woId = WorkOrderId(uid("wo-xfer-stop"))
      val origId = OriginalLotId(uid("orig-xfer-stop"))
      val lotId = LotId(uid("lot-xfer-stop"))
      val aId = AreaId(uid("area-xs-a"))
      val bId = AreaId(uid("area-xs-b"))
      val eqA = EquipmentId(uid("eq-xs-a"))
      val eqB = EquipmentId(uid("eq-xs-b"))
      val reg = buildTwoAreaRegistry(woId, origId, lotId, aId, bId)
      val coordErrors = new CopyOnWriteArrayList[(String, RejectCode)]()
      val obs = CustodyDeliveryObservers(onCoordinationError = (k, c) => coordErrors.add((k, c)))
      val (handle, areaOutId, _) =
        buildRuntime(woId, origId, lotId, clockMs, aId, bId, Vector(eqA), Vector(eqB), reg, obs)
      try {
        val (woRef, lotRef, tok) = bootstrapWoAndLot(handle, woId, origId, lotId, 10L, 1000L, clockMs)

        // 1. Delivered path: normal hop Area A -> Area B -> Terminal
        val pb1 = ProcessBatchId("pb-xs-1")
        val subP = testKit.createTestProbe[Either[RejectCode, EntryBatchSubmissionAck]]()
        handle.coordinator ! SubmitEntryBatchCommand(
          woId,
          origId,
          lotId,
          nodeA,
          pb1,
          ExecutionTokenId("et-root"),
          makeInput(pb1, origId, lotId, 10L, 1000L),
          128L,
          None,
          None,
          None,
          tok,
          subP.ref
        )
        val eabA = subP.receiveMessage().fold(e => fail(e.toString), _.equipmentAreaBatchId.getOrElse(fail("eabA")))
        val repP = testKit.createTestProbe[Either[RejectCode, Unit]]()
        clockMs.addAndGet(500L)
        handle.hosts((aId, eqA)) ! ReportFromEquipment(eabA, 1L, TerminalReport("ok-a"), repP.ref)
        repP.receiveMessage() shouldBe Right(())
        eventually {
          hostSnap(handle.hosts((bId, eqB))).executionState shouldBe EquipmentState.Running
        }
        assertZeroLiveTransferChildren(handle.coordinator)

        val bSnap = hostSnap(handle.hosts((bId, eqB)))
        clockMs.addAndGet(500L)
        handle.hosts((bId, eqB)) ! ReportFromEquipment(
          bSnap.activeAreaBatchId.getOrElse(fail("eabB")),
          bSnap.taskRunEpoch,
          TerminalReport("ok-b"),
          repP.ref
        )
        repP.receiveMessage() shouldBe Right(())
        eventually {
          lotSnap(lotRef).lotPhase shouldBe LotPhase.Terminal.name
          woSnap(woRef).completedItems shouldBe 10L
        }

        // 2. Startup failure path: invalid blank reservationId fails PlanTransferCommand -> HandleTransferStartupFailed -> actor stopped!
        val badStartId = TransferId("xfer-startup-fail")
        val pbBad = ProcessBatchId("pb-xs-bad")
        val badCtx = ActiveBatchContext(
          woId,
          origId,
          lotId,
          pbBad,
          nodeB,
          bId,
          ExecutionTokenId("et-root"),
          makeInput(pbBad, origId, lotId, 10L, 1000L),
          128L,
          GroupKey("g"),
          1L,
          None
        )
        handle.coordinator ! LaunchTransferCommand(
          transferId = badStartId,
          reservationId = CustodyReservationId(" "),
          custodyKey = CustodyKey("ck-bad"),
          sourceLocation = CustodyDeliveryPlanner.hostLocationRef(aId, eqA),
          destLocation = CustodyDeliveryPlanner.poolLocationRef(areaOutId),
          leaseExpiresAtMillis = clockMs.get() + 60000L,
          source = TransferSourceBinding.FromEquipmentHost(
            aId,
            eqA,
            EquipmentAreaBatchId("eab-bad"),
            99L,
            pbBad,
            needsPostConditioning = false,
            clockMs.get() + 60000L
          ),
          dest = TransferDestBindingSpec.ToCustodyPool(
            areaOutId,
            CustodySlotId("ao-1"),
            CustodyPartitionId("pa"),
            CustodyEntryId("ent-bad"),
            nodeB,
            bId,
            StagedCustodyPurpose.BufferedForArea
          ),
          batch = badCtx,
          registerBatchContext = false,
          preAcquire = TransferPhase.PreAcquire(None, None, None)
        )
        eventually {
          coordErrors.asScala.exists(_._1 == s"transfer-start:${badStartId.value}") shouldBe true
        }
        assertZeroLiveTransferChildren(handle.coordinator)

        // 3. AbortedAtSource path: HandleTransferTerminal(AbortedAtSource) stops and watch-terminates child transfer actor!
        val abortId = TransferId("xfer-abort-stop")
        val pbAbort = ProcessBatchId("pb-xs-abort")
        val abortCtx = badCtx.copy(processBatchId = pbAbort, input = makeInput(pbAbort, origId, lotId, 10L, 1000L))
        handle.coordinator ! LaunchTransferCommand(
          transferId = abortId,
          reservationId = CustodyReservationId("res-abort-1"),
          custodyKey = CustodyKey("ck-abort-1"),
          sourceLocation = CustodyDeliveryPlanner.hostLocationRef(aId, eqA),
          destLocation = CustodyDeliveryPlanner.poolLocationRef(areaOutId),
          leaseExpiresAtMillis = clockMs.get() + 60000L,
          source = TransferSourceBinding.FromEquipmentHost(
            aId,
            eqA,
            EquipmentAreaBatchId("eab-abort"),
            99L,
            pbAbort,
            needsPostConditioning = false,
            clockMs.get() + 60000L
          ),
          dest = TransferDestBindingSpec.ToCustodyPool(
            areaOutId,
            CustodySlotId("ao-2"),
            CustodyPartitionId("pa"),
            CustodyEntryId("ent-abort"),
            nodeB,
            bId,
            StagedCustodyPurpose.BufferedForArea
          ),
          batch = abortCtx,
          registerBatchContext = false,
          preAcquire = TransferPhase.PreAcquire(None, None, None)
        )
        eventually {
          coordSnap(handle.coordinator).activeTransferIds shouldBe Vector(abortId)
        }
        val abortedView = DeliveryTransferView(
          transferId = abortId,
          processBatchId = Some(pbAbort),
          workOrderId = Some(woId),
          lotId = Some(lotId),
          itemCount = 10L,
          amountMinor = 1000L,
          custodyStage = DeliveryTransferStageNames.AbortedAtSource,
          destBinding = TransferDestBindingNames.Unbound,
          verificationStatus = TransferVerificationStatusNames.Clear,
          driverHookActive = false,
          sourceLocation = Some(CustodyDeliveryPlanner.hostLocationRef(aId, eqA)),
          destLocation = Some(CustodyDeliveryPlanner.poolLocationRef(areaOutId)),
          reservationId = None,
          leaseExpiresAtMillis = None,
          custodyKey = Some(CustodyKey("ck-abort-1")),
          attemptEpoch = 1L,
          divertCount = 0L,
          conveyanceUnitId = None,
          faultDetail = None,
          terminalRecord = None,
          updatedAtMillis = clockMs.get()
        )
        handle.coordinator ! HandleTransferTerminal(abortedView)
        assertZeroLiveTransferChildren(handle.coordinator)
      } finally handle.stop()
    }

    "enforce pre-mutation identity and OriginalLotId parity guards on Coordinator and Bootstrap external commands" in {
      val clockMs = new AtomicLong(baseEpochMs + 3000L)
      val woId = WorkOrderId(uid("wo-guard"))
      val otherWoId = WorkOrderId(uid("wo-other"))
      val origId = OriginalLotId(uid("orig-guard"))
      val spoofedOrigId = OriginalLotId(uid("orig-spoofed"))
      val lotId = LotId(uid("lot-guard"))
      val aId = AreaId(uid("area-g-a"))
      val bId = AreaId(uid("area-g-b"))
      val eqA = EquipmentId(uid("eq-g-a"))
      val eqB = EquipmentId(uid("eq-g-b"))
      val reg = buildTwoAreaRegistry(woId, origId, lotId, aId, bId)
      val (handle, _, _) =
        buildRuntime(woId, origId, lotId, clockMs, aId, bId, Vector(eqA), Vector(eqB), reg)
      try {
        val (woRef, lotRef, tok) = bootstrapWoAndLot(handle, woId, origId, lotId, 10L, 1000L, clockMs)

        // 1. SpawnWorkOrder & RegisterWorkOrderCommand reject blank & cross-WorkOrderId fail-closed
        handle.spawnWorkOrder(otherWoId, woSettings).futureValue shouldBe
          Left(CoreRejectCodes.harmless(s"${CustodyDeliveryRuntimeRejectCodes.UnknownWorkOrder}:${otherWoId.value}"))
        val regWoP = testKit.createTestProbe[Either[RejectCode, CoordinatorView]]()
        handle.coordinator ! RegisterWorkOrderCommand(WorkOrderId(" "), woRef, regWoP.ref)
        regWoP.receiveMessage() shouldBe
          Left(CoreRejectCodes.harmless(s"${CustodyDeliveryRuntimeRejectCodes.InvalidBootstrapConfig}:workOrderId"))
        handle.coordinator ! RegisterWorkOrderCommand(otherWoId, woRef, regWoP.ref)
        regWoP.receiveMessage() shouldBe
          Left(CoreRejectCodes.harmless(s"${CustodyDeliveryRuntimeRejectCodes.UnknownWorkOrder}:${otherWoId.value}"))

        // 2. RegisterLotCommand rejects blank originalLotId and cross-Lot duplicate originalLotId
        val regLotP = testKit.createTestProbe[Either[RejectCode, CoordinatorView]]()
        handle.coordinator ! RegisterLotCommand(lotId, lotRef, tok, regLotP.ref, Some(OriginalLotId(" ")))
        regLotP.receiveMessage() shouldBe
          Left(CoreRejectCodes.harmless(s"${CustodyDeliveryRuntimeRejectCodes.InvalidBootstrapConfig}:originalLotId"))
        handle.coordinator ! RegisterLotCommand(LotId("lot-other"), lotRef, tok, regLotP.ref, Some(origId))
        regLotP.receiveMessage() shouldBe
          Left(CoreRejectCodes.harmless(s"${CustodyDeliveryRuntimeRejectCodes.DuplicateEntityId}:${origId.value}"))
        handle.coordinator ! RegisterLotCommand(lotId, lotRef, tok, regLotP.ref, Some(spoofedOrigId))
        regLotP.receiveMessage() shouldBe
          Left(CoreRejectCodes.harmless(s"${CustodyDeliveryRuntimeRejectCodes.InvalidBootstrapConfig}:originalLotId"))

        // 3. SubmitEntryBatchCommand rejects cross-WorkOrderId AND spoofed OriginalLotId BEFORE mutating LotEntity or EquipmentManager!
        val otherWoTokP = testKit.createTestProbe[Either[RejectCode, IssueToken]]()
        handle.controlPlane ! IssueTokenCommand(
          LotTokenScope(otherWoId, lotId, None),
          Instant.ofEpochMilli(clockMs.get()).plusSeconds(3600L),
          opsActor,
          otherWoTokP.ref
        )
        val otherWoTok = otherWoTokP.receiveMessage().fold(e => fail(e.toString), _.token)
        val subP = testKit.createTestProbe[Either[RejectCode, EntryBatchSubmissionAck]]()
        val pbCross = ProcessBatchId("pb-cross-wo")
        handle.coordinator ! SubmitEntryBatchCommand(
          otherWoId,
          origId,
          lotId,
          nodeA,
          pbCross,
          ExecutionTokenId("et-root"),
          makeInput(pbCross, origId, lotId, 10L, 1000L),
          128L,
          None,
          None,
          None,
          otherWoTok,
          subP.ref
        )
        subP.receiveMessage() shouldBe
          Left(CoreRejectCodes.harmless(s"${CustodyDeliveryRuntimeRejectCodes.UnknownWorkOrder}:${otherWoId.value}"))

        val pbSpoof = ProcessBatchId("pb-spoof-orig")
        handle.coordinator ! SubmitEntryBatchCommand(
          woId,
          spoofedOrigId,
          lotId,
          nodeA,
          pbSpoof,
          ExecutionTokenId("et-root"),
          makeInput(pbSpoof, spoofedOrigId, lotId, 10L, 1000L),
          128L,
          None,
          None,
          None,
          tok,
          subP.ref
        )
        subP.receiveMessage() shouldBe
          Left(
            CoreRejectCodes.harmless(s"${CustodyDeliveryRuntimeRejectCodes.InvalidSubmitBatch}:originalLotIdMismatch")
          )
        lotSnap(lotRef).inFlightItems shouldBe 0L
        mgrSnap(handle.areaManagers(aId)).usedItems shouldBe 0L
        coordSnap(handle.coordinator).activeBatchCount shouldBe 0
      } finally handle.stop()
    }

    "retain and drain Retryable PrepareRejected RedispatchInArea on 1-host area and 2-host area with busy sibling without capacity leak" in {
      val clockMs = new AtomicLong(baseEpochMs + 4000L)
      val woId = WorkOrderId(uid("wo-rd1"))
      val origId = OriginalLotId(uid("orig-rd1"))
      val lotId = LotId(uid("lot-rd1"))
      val aId = AreaId(uid("area-a-rd1"))
      val bId = AreaId(uid("area-b-rd1"))
      val eqA1 = EquipmentId(uid("eq-a1-rd1"))
      val eqB1 = EquipmentId(uid("eq-b1-rd1"))
      val prepAttempts = new AtomicInteger(0)
      val transientPrepBehavior = new ConfigurableStepBehavior(prepareFn =
        _ =>
          if (prepAttempts.incrementAndGet() == 1)
            Left(RejectCode(RejectDisposition.Retryable, "TRANSIENT_SINGLE_HOST_PREP"))
          else Right(())
      )
      val reg1 = buildTwoAreaRegistry(woId, origId, lotId, aId, bId, behaviorA = transientPrepBehavior)
      val (handle1, _, _) =
        buildRuntime(woId, origId, lotId, clockMs, aId, bId, Vector(eqA1), Vector(eqB1), reg1)
      try {
        val (_, lotRef, tok) = bootstrapWoAndLot(handle1, woId, origId, lotId, 10L, 1000L, clockMs)
        val pb1 = ProcessBatchId("pb-rd-single")
        val subP = testKit.createTestProbe[Either[RejectCode, EntryBatchSubmissionAck]]()
        handle1.coordinator ! SubmitEntryBatchCommand(
          woId,
          origId,
          lotId,
          nodeA,
          pb1,
          ExecutionTokenId("et-root"),
          makeInput(pb1, origId, lotId, 10L, 1000L),
          256L,
          None,
          None,
          None,
          tok,
          subP.ref
        )
        subP.receiveMessage() shouldBe Left(RejectCode(RejectDisposition.Retryable, "TRANSIENT_SINGLE_HOST_PREP"))

        // Pending RedispatchInArea MUST auto-drain onto the sole host eqA1 as soon as ReleaseHostPullInFlight fires!
        eventually {
          prepAttempts.get() shouldBe 2
          hostSnap(handle1.hosts((aId, eqA1))).executionState shouldBe EquipmentState.Running
          hostSnap(handle1.hosts((aId, eqA1))).activeItemCount shouldBe Some(10L)
        }
        val snapA = hostSnap(handle1.hosts((aId, eqA1)))
        val repP = testKit.createTestProbe[Either[RejectCode, Unit]]()
        handle1.hosts((aId, eqA1)) ! ReportFromEquipment(
          snapA.activeAreaBatchId.getOrElse(fail("Missing EAB on eqA1")),
          snapA.taskRunEpoch,
          TerminalReport("ok-a"),
          repP.ref
        )
        repP.receiveMessage() shouldBe Right(())
        eventually {
          hostSnap(handle1.hosts((bId, eqB1))).executionState shouldBe EquipmentState.Running
          mgrSnap(handle1.areaManagers(aId)).usedItems shouldBe 0L
        }
        val snapB = hostSnap(handle1.hosts((bId, eqB1)))
        handle1.hosts((bId, eqB1)) ! ReportFromEquipment(
          snapB.activeAreaBatchId.getOrElse(fail("Missing EAB on eqB1")),
          snapB.taskRunEpoch,
          TerminalReport("ok-b"),
          repP.ref
        )
        repP.receiveMessage() shouldBe Right(())
        eventually {
          lotSnap(lotRef).lotPhase shouldBe LotPhase.Terminal.name
          mgrSnap(handle1.areaManagers(aId)).usedItems shouldBe 0L
          mgrSnap(handle1.areaManagers(bId)).usedItems shouldBe 0L
          coordSnap(handle1.coordinator).activeBatchCount shouldBe 0
        }
      } finally handle1.stop()

      // 2-host area where sibling eqA1 is Running while eqA2 hits Retryable PrepareRejected -> recovers cleanly!
      val wo2 = WorkOrderId(uid("wo-rd2"))
      val orig2 = OriginalLotId(uid("orig-rd2"))
      val lot2 = LotId(uid("lot-rd2"))
      val a2 = AreaId(uid("area-a-rd2"))
      val b2 = AreaId(uid("area-b-rd2"))
      val hA1 = EquipmentId(uid("eq-a1-rd2"))
      val hA2 = EquipmentId(uid("eq-a2-rd2"))
      val hB1 = EquipmentId(uid("eq-b1-rd2"))
      val pbBusy = ProcessBatchId("pb-rd2-busy")
      val pbRetry = ProcessBatchId("pb-rd2-retry")
      val retryFailOnce = new AtomicBoolean(true)
      val sibBehavior = new ConfigurableStepBehavior(prepareFn =
        in =>
          if (in.manifest.batchId == pbRetry && retryFailOnce.compareAndSet(true, false))
            Left(RejectCode(RejectDisposition.Retryable, "TRANSIENT_SIBLING_BUSY"))
          else Right(())
      )
      val reg2 = buildTwoAreaRegistry(wo2, orig2, lot2, a2, b2, behaviorA = sibBehavior)
      val (handle2, _, _) =
        buildRuntime(wo2, orig2, lot2, clockMs, a2, b2, Vector(hA1, hA2), Vector(hB1), reg2)
      try {
        val (_, _, tok2) = bootstrapWoAndLot(handle2, wo2, orig2, lot2, 20L, 2000L, clockMs)
        val subP = testKit.createTestProbe[Either[RejectCode, EntryBatchSubmissionAck]]()
        handle2.coordinator ! SubmitEntryBatchCommand(
          wo2,
          orig2,
          lot2,
          nodeA,
          pbBusy,
          ExecutionTokenId("et-root"),
          makeInput(pbBusy, orig2, lot2, 10L, 1000L),
          256L,
          None,
          None,
          None,
          tok2,
          subP.ref
        )
        val busyAck = subP.receiveMessage().fold(e => fail(e.toString), identity)
        handle2.coordinator ! SubmitEntryBatchCommand(
          wo2,
          orig2,
          lot2,
          nodeA,
          pbRetry,
          ExecutionTokenId("et-root"),
          makeInput(pbRetry, orig2, lot2, 10L, 1000L),
          256L,
          None,
          None,
          None,
          tok2,
          subP.ref
        )
        subP.receiveMessage() shouldBe Left(RejectCode(RejectDisposition.Retryable, "TRANSIENT_SIBLING_BUSY"))

        eventually {
          hostSnap(handle2.hosts((a2, hA1))).executionState shouldBe EquipmentState.Running
          hostSnap(handle2.hosts((a2, hA2))).executionState shouldBe EquipmentState.Running
          mgrSnap(handle2.areaManagers(a2)).usedItems shouldBe 20L
        }
        val repP = testKit.createTestProbe[Either[RejectCode, Unit]]()
        Vector(hA1, hA2).foreach { eq =>
          val s = hostSnap(handle2.hosts((a2, eq)))
          handle2.hosts((a2, eq)) ! ReportFromEquipment(
            s.activeAreaBatchId.getOrElse(fail(s"Missing EAB on ${eq.value}")),
            s.taskRunEpoch,
            TerminalReport("FAIL"),
            repP.ref
          )
          repP.receiveMessage() shouldBe Right(())
        }
        eventually {
          mgrSnap(handle2.areaManagers(a2)).usedItems shouldBe 0L
          busyAck.equipmentAreaBatchId should not be None
        }
      } finally handle2.stop()
    }

    "preserve ActiveInArea batch context across NotifyHostAvailable while outbox is un-ACKed (StartFailed ConfirmedNotStarted & ReportMaterialDeparted timeout)" in {
      val clockMs = new AtomicLong(baseEpochMs + 5000L)
      val woId = WorkOrderId(uid("wo-obx-avail"))
      val origId = OriginalLotId(uid("orig-obx-avail"))
      val lotId = LotId(uid("lot-obx-avail"))
      val aId = AreaId(uid("area-a-obx"))
      val bId = AreaId(uid("area-b-obx"))
      val eqA = EquipmentId(uid("eq-a-obx"))
      val eqB = EquipmentId(uid("eq-b-obx"))
      val routeFailuresLeft = new AtomicInteger(1)
      val baseReg = buildTwoAreaRegistry(
        woId,
        origId,
        lotId,
        aId,
        bId,
        behaviorA = new ConfigurableStepBehavior(startFn = _ => Left(CoreRejectCodes.harmless("START_FAULT_OBX")))
      )
      val flakyRouteFactory = new RouteFactory[String] {
        override def decide(ctx: RouteContext[String]): Either[RejectCode, Vector[RouteDecision]] =
          if (routeFailuresLeft.getAndDecrement() > 0)
            Left(RejectCode(RejectDisposition.Retryable, "TEMP_ROUTE_OUTAGE"))
          else baseReg.routeFactory.decide(ctx)
      }
      val flakyReg = StepRouteRegistry
        .create(woId, nodeA, baseReg.steps, flakyRouteFactory, defaultNeedsPostConditioning = false)
        .fold(e => fail(e.toString), identity)
      val coordErrors = new CopyOnWriteArrayList[(String, RejectCode)]()
      val obs = CustodyDeliveryObservers(onCoordinationError = (c, e) => coordErrors.add((c, e)))
      val (handle, _, _) = buildRuntime(
        woId,
        origId,
        lotId,
        clockMs,
        aId,
        bId,
        Vector(eqA),
        Vector(eqB),
        flakyReg,
        observers = obs,
        feedbackAckRetryInterval = 80.millis
      )
      try {
        val (_, lotRef, tok) = bootstrapWoAndLot(handle, woId, origId, lotId, 10L, 1000L, clockMs)
        val pb1 = ProcessBatchId("pb-obx-startfail")
        val subP = testKit.createTestProbe[Either[RejectCode, EntryBatchSubmissionAck]]()
        handle.coordinator ! SubmitEntryBatchCommand(
          woId,
          origId,
          lotId,
          nodeA,
          pb1,
          ExecutionTokenId("et-root"),
          makeInput(pb1, origId, lotId, 10L, 1000L),
          256L,
          None,
          None,
          None,
          tok,
          subP.ref
        )
        subP.receiveMessage() shouldBe Left(CoreRejectCodes.harmless("START_FAULT_OBX"))

        // First outbox delivery fails transiently (TEMP_ROUTE_OUTAGE), leaving fb in state.outbox(inFlight=false)
        eventually {
          coordErrors.asScala.exists(_._2.businessCode == "TEMP_ROUTE_OUTAGE") shouldBe true
        }
        // Now resolve verification as ConfirmedNotStarted -> fires NotifyHostAvailable BEFORE outbox ACK!
        val resP = testKit.createTestProbe[HostCommandReply]()
        handle.hosts((aId, eqA)) ! ResolveVerificationCommand(
          VerificationResolution.ConfirmedNotStarted,
          tok,
          opsActor.operatorId,
          "confirmed-not-started",
          resP.ref
        )
        resP.receiveMessage() shouldBe HostCommandReply.TransitionCompleted(EquipmentState.Idle)

        // Subsequent outbox redelivery MUST still find pb1, settle Lot Uncertain, ACK Host outbox, and prune cleanly!
        eventually {
          lotSnap(lotRef).uncertainItems shouldBe 10L
          lotSnap(lotRef).inFlightItems shouldBe 0L
          hostSnap(handle.hosts((aId, eqA))).pendingOutboxIds shouldBe Vector.empty
          coordSnap(handle.coordinator).activeBatchCount shouldBe 0
        }
        coordErrors.asScala.map(_._2.businessCode).toSet shouldBe Set("TEMP_ROUTE_OUTAGE")
      } finally handle.stop()

      // Scenario B: ReportMaterialDeparted already persisted (firing NotifyHostAvailable) while outbox waits to retry!
      val wo2 = WorkOrderId(uid("wo-obx-dep"))
      val orig2 = OriginalLotId(uid("orig-obx-dep"))
      val lot2 = LotId(uid("lot-obx-dep"))
      val a2 = AreaId(uid("area-a-obx2"))
      val b2 = AreaId(uid("area-b-obx2"))
      val eqA2 = EquipmentId(uid("eq-a-obx2"))
      val eqB2 = EquipmentId(uid("eq-b-obx2"))
      val routeFails2 = new AtomicInteger(1)
      val baseReg2 = buildTwoAreaRegistry(wo2, orig2, lot2, a2, b2)
      val flakyRoute2 = new RouteFactory[String] {
        override def decide(ctx: RouteContext[String]): Either[RejectCode, Vector[RouteDecision]] =
          if (routeFails2.getAndDecrement() > 0) Left(RejectCode(RejectDisposition.Retryable, "TEMP_DEP_TIMEOUT"))
          else baseReg2.routeFactory.decide(ctx)
      }
      val reg2 = StepRouteRegistry
        .create(wo2, nodeA, baseReg2.steps, flakyRoute2, defaultNeedsPostConditioning = false)
        .fold(e => fail(e.toString), identity)
      val errs2 = new CopyOnWriteArrayList[(String, RejectCode)]()
      val obs2 = CustodyDeliveryObservers(onCoordinationError = (c, e) => errs2.add((c, e)))
      val (handle2, _, _) = buildRuntime(
        wo2,
        orig2,
        lot2,
        clockMs,
        a2,
        b2,
        Vector(eqA2),
        Vector(eqB2),
        reg2,
        observers = obs2,
        feedbackAckRetryInterval = 80.millis
      )
      try {
        val (_, lotRef2, tok2) = bootstrapWoAndLot(handle2, wo2, orig2, lot2, 10L, 1000L, clockMs)
        val pb2 = ProcessBatchId("pb-obx-dep")
        val subP = testKit.createTestProbe[Either[RejectCode, EntryBatchSubmissionAck]]()
        handle2.coordinator ! SubmitEntryBatchCommand(
          wo2,
          orig2,
          lot2,
          nodeA,
          pb2,
          ExecutionTokenId("et-root"),
          makeInput(pb2, orig2, lot2, 10L, 1000L),
          256L,
          None,
          None,
          None,
          tok2,
          subP.ref
        )
        val eab2 = subP.receiveMessage().fold(e => fail(e.toString), _.equipmentAreaBatchId.getOrElse(fail("EAB")))
        val repP = testKit.createTestProbe[Either[RejectCode, Unit]]()
        val epoch2 = hostSnap(handle2.hosts((a2, eqA2))).taskRunEpoch
        handle2.hosts((a2, eqA2)) ! ReportFromEquipment(eab2, epoch2, TerminalReport("FAIL"), repP.ref)
        repP.receiveMessage() shouldBe Right(())
        eventually {
          errs2.asScala.exists(_._2.businessCode == "TEMP_DEP_TIMEOUT") shouldBe true
        }
        // Simulate MaterialDeparted succeeding on Host A (triggering NotifyHostAvailable) before outbox retries
        val depP = testKit.createTestProbe[Either[RejectCode, OccupancyTransitionReply]]()
        handle2.hosts((a2, eqA2)) ! ReportMaterialDeparted(
          MaterialDeparted(eqA2, eab2, epoch2, needsPostConditioning = false, clockMs.get() + 100L),
          depP.ref,
          Some(CustodyHandoffProof.TerminalVerifiedExit(opsActor, Some("sim-timeout")))
        )
        depP.receiveMessage().fold(e => fail(e.toString), _.capacityReleased) shouldBe true

        eventually {
          lotSnap(lotRef2).lotPhase shouldBe LotPhase.Terminal.name
          lotSnap(lotRef2).failedItems shouldBe 10L
          hostSnap(handle2.hosts((a2, eqA2))).pendingOutboxIds shouldBe Vector.empty
          coordSnap(handle2.coordinator).activeBatchCount shouldBe 0
        }
        errs2.asScala.map(_._2.businessCode).toSet shouldBe Set("TEMP_DEP_TIMEOUT")
      } finally handle2.stop()
    }

    "reconcile STALE_TASK_RUN_EPOCH in sendTerminalDeparture when Host advances to taskRunEpoch = 2 before FeedbackAck" in {
      val clockMs = new AtomicLong(baseEpochMs + 25000L)
      val woId = WorkOrderId(uid("wo-stale-ep"))
      val origId = OriginalLotId(uid("orig-stale-ep"))
      val lotId = LotId(uid("lot-stale-ep"))
      val aId = AreaId(uid("area-stale-a"))
      val bId = AreaId(uid("area-stale-b"))
      val eqA = EquipmentId(uid("eq-stale-a"))
      val eqB = EquipmentId(uid("eq-stale-b"))
      val routeFails = new AtomicInteger(1)
      val baseReg = buildTwoAreaRegistry(woId, origId, lotId, aId, bId)
      val flakyRoute = new RouteFactory[String] {
        override def decide(ctx: RouteContext[String]): Either[RejectCode, Vector[RouteDecision]] =
          if (ctx.processBatchId == ProcessBatchId("pb-stale-1") && routeFails.getAndDecrement() > 0)
            Left(RejectCode(RejectDisposition.Retryable, "TEMP_STALE_OUTAGE"))
          else baseReg.routeFactory.decide(ctx)
      }
      val reg = StepRouteRegistry
        .create(woId, nodeA, baseReg.steps, flakyRoute, defaultNeedsPostConditioning = false)
        .fold(e => fail(e.toString), identity)
      val errs = new CopyOnWriteArrayList[(String, RejectCode)]()
      val obs = CustodyDeliveryObservers(onCoordinationError = (c, e) => errs.add((c, e)))
      val (handle, _, _) = buildRuntime(
        woId,
        origId,
        lotId,
        clockMs,
        aId,
        bId,
        Vector(eqA),
        Vector(eqB),
        reg,
        observers = obs,
        feedbackAckRetryInterval = 120.millis
      )
      try {
        val (_, lotRef, tok) = bootstrapWoAndLot(handle, woId, origId, lotId, 20L, 2000L, clockMs)
        val pb1 = ProcessBatchId("pb-stale-1")
        val subP = testKit.createTestProbe[Either[RejectCode, EntryBatchSubmissionAck]]()
        handle.coordinator ! SubmitEntryBatchCommand(
          woId,
          origId,
          lotId,
          nodeA,
          pb1,
          ExecutionTokenId("et-root"),
          makeInput(pb1, origId, lotId, 10L, 1000L),
          256L,
          None,
          None,
          None,
          tok,
          subP.ref
        )
        val eab1 = subP.receiveMessage().fold(e => fail(e.toString), _.equipmentAreaBatchId.getOrElse(fail("EAB1")))
        val epoch1 = hostSnap(handle.hosts((aId, eqA))).taskRunEpoch
        val repP = testKit.createTestProbe[Either[RejectCode, Unit]]()
        handle.hosts((aId, eqA)) ! ReportFromEquipment(eab1, epoch1, TerminalReport("FAIL"), repP.ref)
        repP.receiveMessage() shouldBe Right(())
        eventually {
          errs.asScala.exists(_._2.businessCode == "TEMP_STALE_OUTAGE") shouldBe true
        }
        // Depart pb1 on Host A (epoch 1 -> Available) and immediately run pb2 so Host A advances to taskRunEpoch = 2!
        val depP = testKit.createTestProbe[Either[RejectCode, OccupancyTransitionReply]]()
        handle.hosts((aId, eqA)) ! ReportMaterialDeparted(
          MaterialDeparted(eqA, eab1, epoch1, needsPostConditioning = false, clockMs.get() + 50L),
          depP.ref,
          Some(CustodyHandoffProof.TerminalVerifiedExit(opsActor, Some("sim-epoch1-dep")))
        )
        depP.receiveMessage().fold(e => fail(e.toString), _.capacityReleased) shouldBe true

        val pb2 = ProcessBatchId("pb-stale-2")
        handle.coordinator ! SubmitEntryBatchCommand(
          woId,
          origId,
          lotId,
          nodeA,
          pb2,
          ExecutionTokenId("et-root"),
          makeInput(pb2, origId, lotId, 10L, 1000L),
          256L,
          None,
          None,
          None,
          tok,
          subP.ref
        )
        val eab2 = subP.receiveMessage().fold(e => fail(e.toString), _.equipmentAreaBatchId.getOrElse(fail("EAB2")))
        eventually {
          hostSnap(handle.hosts((aId, eqA))).taskRunEpoch shouldBe 2L
        }
        // pb1's outbox redelivery hits STALE_TASK_RUN_EPOCH on Host A (epoch 2 > 1), reconciles via GetHostSnapshot,
        // prunes pb1, and ACKs fb1 cleanly without looping!
        eventually {
          lotSnap(lotRef).failedItems shouldBe 10L
          hostSnap(handle.hosts((aId, eqA))).pendingOutboxIds shouldBe Vector.empty
          coordSnap(handle.coordinator).activeBatchCount shouldBe 1
        }
        // Finish pb2 cleanly to verify zero residual leakage
        handle.hosts((aId, eqA)) ! ReportFromEquipment(eab2, 2L, TerminalReport("FAIL"), repP.ref)
        repP.receiveMessage() shouldBe Right(())
        eventually {
          lotSnap(lotRef).failedItems shouldBe 20L
          lotSnap(lotRef).lotPhase shouldBe LotPhase.Terminal.name
          coordSnap(handle.coordinator).activeBatchCount shouldBe 0
        }
        errs.asScala.map(_._2.businessCode).toSet shouldBe Set("TEMP_STALE_OUTAGE")
      } finally handle.stop()
    }

    "reject SubmitEntryBatchCommand when OriginalLotId is already bound to a different LotId" in {
      val clockMs = new AtomicLong(baseEpochMs + 35000L)
      val woId = WorkOrderId(uid("wo-orig-iso"))
      val orig1 = OriginalLotId(uid("orig-iso-1"))
      val lot1 = LotId(uid("lot-iso-1"))
      val lot2 = LotId(uid("lot-iso-2"))
      val aId = AreaId(uid("area-iso-a"))
      val bId = AreaId(uid("area-iso-b"))
      val eqA = EquipmentId(uid("eq-iso-a"))
      val eqB = EquipmentId(uid("eq-iso-b"))
      val reg = buildTwoAreaRegistry(woId, orig1, lot1, aId, bId)
      val (handle, _, _) = buildRuntime(woId, orig1, lot1, clockMs, aId, bId, Vector(eqA), Vector(eqB), reg)
      try {
        val (_, _, _) = bootstrapWoAndLot(handle, woId, orig1, lot1, 10L, 1000L, clockMs)
        // Register lot2 WITHOUT originalLotId (default None)
        val tok2P = testKit.createTestProbe[Either[RejectCode, IssueToken]]()
        handle.controlPlane ! IssueTokenCommand(
          LotTokenScope(woId, lot2, None),
          Instant.ofEpochMilli(clockMs.get()).plusSeconds(3600L),
          opsActor,
          tok2P.ref
        )
        val tok2 = tok2P.receiveMessage().fold(e => fail(e.toString), _.token)
        val stubLot2 = testKit.createTestProbe[LotCommand]().ref
        val regLotP = testKit.createTestProbe[Either[RejectCode, CoordinatorView]]()
        handle.coordinator ! RegisterLotCommand(lot2, stubLot2, tok2, regLotP.ref)
        regLotP.receiveMessage().fold(e => fail(e.toString), _.topologyBound) shouldBe true

        // Attempt SubmitEntryBatchCommand reusing lot1's orig1 for lot2 -> MUST reject fail-closed!
        val pbClash = ProcessBatchId("pb-orig-clash")
        val subP = testKit.createTestProbe[Either[RejectCode, EntryBatchSubmissionAck]]()
        handle.coordinator ! SubmitEntryBatchCommand(
          woId,
          orig1,
          lot2,
          nodeA,
          pbClash,
          ExecutionTokenId("et-clash"),
          makeInput(pbClash, orig1, lot2, 10L, 1000L),
          256L,
          None,
          None,
          None,
          tok2,
          subP.ref
        )
        subP.receiveMessage() shouldBe Left(
          CoreRejectCodes.harmless(s"${CustodyDeliveryRuntimeRejectCodes.DuplicateEntityId}:${orig1.value}")
        )
        coordSnap(handle.coordinator).activeBatchCount shouldBe 0
      } finally handle.stop()
    }

  }
}

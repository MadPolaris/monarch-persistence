package net.imadz.monarch.persistence.custody

import akka.actor.testkit.typed.scaladsl.ActorTestKit
import akka.actor.typed.ActorRef
import akka.persistence.testkit.scaladsl.{EventSourcedBehaviorTestKit, PersistenceTestKit}
import com.typesafe.config.ConfigFactory
import net.imadz.monarch.domain._
import net.imadz.monarch.persistence.controlplane.ControlActorContext
import net.imadz.monarch.persistence.custody.DeliveryTransferCommand._
import net.imadz.monarch.persistence.custody.DeliveryTransferRejectCodes._
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funsuite.AnyFunSuite

import java.time.Instant
import java.util.concurrent.atomic.{AtomicInteger, AtomicLong}
import scala.collection.mutable.ArrayBuffer
import scala.concurrent.Future
import scala.concurrent.duration._

final class DeliveryTransferSpec extends AnyFunSuite with BeforeAndAfterAll {

  private val testConfig =
    ConfigFactory
      .parseString("akka.actor.allow-java-serialization = off")
      .withFallback(EventSourcedBehaviorTestKit.config)
      .withFallback(ConfigFactory.load("custody-reference.conf"))

  private val testKit = ActorTestKit("DeliveryTransferSpec", testConfig)
  private val idSeq = new AtomicLong(1L)

  override protected def afterAll(): Unit = {
    testKit.shutdownTestKit()
    super.afterAll()
  }

  private val srcLoc = CustodyLocationRef("loc-src-01")
  private val dstLoc = CustodyLocationRef("loc-dst-01")
  private val divLoc = CustodyLocationRef("loc-dst-div-02")
  private val unitId = ConveyanceUnitId("conv-unit-l2-07")
  private val opsActor = ControlActorContext("ops-01", ControlPlaneRole.ControlOperator, "verified-physical-location")
  private val adminActor = ControlActorContext("admin-01", ControlPlaneRole.ControlAdmin, "admin-verified-location")

  private def nextTransferId(): TransferId = TransferId(s"xfer-spec-${idSeq.getAndIncrement()}")

  private def defaultSettings(
      acquireTimeout: FiniteDuration = 5.seconds,
      depositTimeout: FiniteDuration = 5.seconds,
      maxDiverts: Long = 2L,
      snapshotEvery: Int = 50,
      keepNSnapshots: Int = 2
  ): DeliveryTransferSettings =
    DeliveryTransferSettings
      .create(acquireTimeout, depositTimeout, maxDiverts, snapshotEvery, keepNSnapshots)
      .fold(e => fail(s"Invalid settings: $e"), identity)

  private def send(
      ref: ActorRef[DeliveryTransferCommand],
      build: ActorRef[Either[RejectCode, DeliveryTransferView]] => DeliveryTransferCommand
  ): Either[RejectCode, DeliveryTransferView] = {
    val p = testKit.createTestProbe[Either[RejectCode, DeliveryTransferView]]()
    ref ! build(p.ref)
    p.receiveMessage()
  }

  private def query(ref: ActorRef[DeliveryTransferCommand]): DeliveryTransferView = {
    val p = testKit.createTestProbe[DeliveryTransferView]()
    ref ! GetTransferSnapshot(p.ref)
    p.receiveMessage()
  }

  private def expectRight(res: Either[RejectCode, DeliveryTransferView]): DeliveryTransferView =
    res match {
      case Right(v) => v
      case Left(err) => fail(s"Expected Right, got Left($err)")
    }

  private def expectReject(res: Either[RejectCode, DeliveryTransferView], expectedCode: String): Unit =
    assert(res == Left(CoreRejectCodes.harmless(expectedCode)))

  private def assertDerivedParity(state: DeliveryTransferState, view: DeliveryTransferView): Unit = {
    assert(state.holdsCustody == view.holdsCustody)
    assert(state.sourceReleased == view.sourceReleased)
    assert(state.isTerminal == view.isTerminal)
    assert(state.needsReReservation == view.needsReReservation)
    assert(state.canDispatchDeposit == view.canDispatchDeposit)
  }

  private def planCmd(
      tId: TransferId,
      nowMs: Long,
      unit: Option[ConveyanceUnitId] = Some(unitId),
      items: Long = 25L,
      amount: Long = 95000L
  ): ActorRef[Either[RejectCode, DeliveryTransferView]] => PlanTransferCommand =
    r =>
      PlanTransferCommand(
        transferId = tId,
        processBatchId = ProcessBatchId(s"pb-${tId.value}"),
        workOrderId = WorkOrderId("wo-spec-1"),
        lotId = LotId("lot-spec-1"),
        sourceLocation = srcLoc,
        destLocation = dstLoc,
        destinationReservation = Some(DestinationReservationProof(CustodyReservationId("res-init-1"), nowMs + 60000L)),
        itemCount = items,
        amountMinor = amount,
        conveyanceUnitId = unit,
        replyTo = r
      )

  test("DeliveryTransferSettings.create validates all bounds fail-closed (R-34)") {
    assert(
      DeliveryTransferSettings.create(0.millis, 1.second, 1L, 10, 2) ==
        Left(CoreRejectCodes.harmless(s"$InvalidSettings:acquireTimeout"))
    )
    assert(
      DeliveryTransferSettings.create(-1.second, 1.second, 1L, 10, 2) ==
        Left(CoreRejectCodes.harmless(s"$InvalidSettings:acquireTimeout"))
    )
    assert(
      DeliveryTransferSettings.create(999.microseconds, 1.second, 1L, 10, 2) ==
        Left(CoreRejectCodes.harmless(s"$InvalidSettings:acquireTimeout"))
    )
    assert(
      DeliveryTransferSettings.create(1.second, 0.millis, 1L, 10, 2) ==
        Left(CoreRejectCodes.harmless(s"$InvalidSettings:depositTimeout"))
    )
    assert(
      DeliveryTransferSettings.create(1.second, -1.second, 1L, 10, 2) ==
        Left(CoreRejectCodes.harmless(s"$InvalidSettings:depositTimeout"))
    )
    assert(
      DeliveryTransferSettings.create(1.second, 999.microseconds, 1L, 10, 2) ==
        Left(CoreRejectCodes.harmless(s"$InvalidSettings:depositTimeout"))
    )
    assert(
      DeliveryTransferSettings.create(1.second, 1.second, -1L, 10, 2) ==
        Left(CoreRejectCodes.harmless(s"$InvalidSettings:maxDiverts"))
    )
    assert(
      DeliveryTransferSettings.create(1.second, 1.second, 0L, 0, 2) ==
        Left(CoreRejectCodes.harmless(s"$InvalidSettings:snapshotEvery"))
    )
    assert(
      DeliveryTransferSettings.create(1.second, 1.second, 0L, 10, 0) ==
        Left(CoreRejectCodes.harmless(s"$InvalidSettings:keepNSnapshots"))
    )
    assert(
      DeliveryTransferSettings.create(1.millis, 1.millis, 0L, 1, 1) match {
        case Right(s) =>
          s.acquireTimeout == 1.millis && s.depositTimeout == 1.millis &&
          s.maxDiverts == 0L && s.snapshotEvery == 1 && s.keepNSnapshots == 1
        case Left(err) => fail(s"Unexpected reject: $err")
      }
    )
  }

  test("full happy path with divert, State.derived == View.derived parity, and callbacks firing only on live persist") {
    val tId = nextTransferId()
    val clockMs = new AtomicLong(2000000L)
    val eventsFired = ArrayBuffer.empty[String]
    val cbs = DeliveryTransferCallbacks(
      onTransferPlanned = _ => eventsFired += "planned",
      onMaterialAcquired = _ => eventsFired += "acquired",
      onReservationLostInTransit = _ => eventsFired += "lost",
      onDivertedReservationBound = _ => eventsFired += "diverted",
      onVerificationRequired = _ => eventsFired += "verify",
      onTransferTerminal = v => eventsFired += s"terminal:${v.custodyStage}"
    )
    val ref = testKit.spawn(
      DeliveryTransfer(
        tId,
        defaultSettings(maxDiverts = 1L),
        clock = () => Instant.ofEpochMilli(clockMs.get()),
        autoArmTimers = false,
        callbacks = cbs
      )
    )

    val v0 = query(ref)
    val planInfo = TransferPlanInfo(
      tId,
      ProcessBatchId(s"pb-${tId.value}"),
      WorkOrderId("wo-spec-1"),
      LotId("lot-spec-1"),
      25L,
      95000L,
      srcLoc,
      Some(unitId),
      clockMs.get()
    )
    val initRes = DestinationReservation(dstLoc, CustodyReservationId("res-init-1"), clockMs.get() + 60000L)
    assertDerivedParity(DeliveryTransferState.Uninitialized(tId), v0)
    assert(!v0.holdsCustody && !v0.sourceReleased && !v0.isTerminal && !v0.needsReReservation && !v0.canDispatchDeposit)

    val v1 = expectRight(send(ref, planCmd(tId, clockMs.get())))
    assertDerivedParity(DeliveryTransferState.Planned(planInfo, initRes, clockMs.get()), v1)
    assert(
      v1.custodyStage == DeliveryTransferStageNames.Planned && v1.hasConveyanceUnit && v1.itemCount == 25L && v1.amountMinor == 95000L
    )
    assert(!v1.holdsCustody && !v1.sourceReleased && !v1.isTerminal)

    val v2 = expectRight(send(ref, r => BeginAcquireCommand(tId, sourceReadyForUnload = true, r)))
    assertDerivedParity(
      DeliveryTransferState.Acquiring(planInfo, initRes, TransferVerificationState.Clear, 1L, clockMs.get()),
      v2
    )
    assert(v2.custodyStage == DeliveryTransferStageNames.Acquiring && v2.attemptEpoch == 1L && v2.driverHookActive)
    assert(!v2.holdsCustody && !v2.sourceReleased)

    val v3 = expectRight(send(ref, r => RecordMaterialAcquiredCommand(tId, 1L, sourceDepartureConfirmed = true, r)))
    assertDerivedParity(
      DeliveryTransferState.InTransit(
        planInfo,
        TransferDestBinding.Reserved(initRes),
        TransferVerificationState.Clear,
        1L,
        0L,
        clockMs.get()
      ),
      v3
    )
    assert(
      v3.custodyStage == DeliveryTransferStageNames.InTransit && v3.holdsCustody && v3.sourceReleased && v3.canDispatchDeposit && !v3.needsReReservation
    )

    val v4 = expectRight(
      send(ref, r => RecordReservationLostInTransitCommand(tId, CustodyReservationId("res-init-1"), "lease-expired", r))
    )
    assertDerivedParity(
      DeliveryTransferState.InTransit(
        planInfo,
        TransferDestBinding.Unbound(dstLoc, "lease-expired", clockMs.get()),
        TransferVerificationState.Clear,
        1L,
        0L,
        clockMs.get()
      ),
      v4
    )
    assert(
      v4.destBinding == TransferDestBindingNames.Unbound && v4.needsReReservation && !v4.canDispatchDeposit && v4.reservationId.isEmpty
    )

    val divProof = DestinationReservationProof(CustodyReservationId("res-div-1"), clockMs.get() + 60000L)
    val v5 = expectRight(send(ref, r => BindDivertedReservationCommand(tId, divLoc, Some(divProof), r)))
    assert(
      v5.destBinding == TransferDestBindingNames.Reserved && v5.divertCount == 1L && v5.destLocation == Some(
        divLoc
      ) && v5.canDispatchDeposit
    )

    // Anti-discard probe on settings.maxDiverts = 1: second divert rejected with TRANSFER_DIVERT_BUDGET_EXHAUSTED
    val _ = expectRight(
      send(ref, r => RecordReservationLostInTransitCommand(tId, CustodyReservationId("res-div-1"), "second-loss", r))
    )
    val divProof2 = DestinationReservationProof(CustodyReservationId("res-div-2"), clockMs.get() + 60000L)
    expectReject(
      send(ref, r => BindDivertedReservationCommand(tId, CustodyLocationRef("loc-dst-div-03"), Some(divProof2), r)),
      TransferDivertBudgetExhausted
    )
    testKit.stop(ref)

    // Respawn on same transferId: callbacks must NOT fire during RecoveryCompleted replay
    val countBeforeRecovery = eventsFired.size
    val refRecovered = testKit.spawn(
      DeliveryTransfer(
        tId,
        defaultSettings(maxDiverts = 2L),
        clock = () => Instant.ofEpochMilli(clockMs.get()),
        autoArmTimers = false,
        callbacks = cbs
      )
    )
    val vRec = query(refRecovered)
    assert(vRec.custodyStage == DeliveryTransferStageNames.InTransit && vRec.divertCount == 1L && vRec.driverHookActive)
    assert(eventsFired.size == countBeforeRecovery)

    // With maxDiverts = 2, second divert now succeeds, then deposit & deliver
    val finalLoc = CustodyLocationRef("loc-dst-div-03")
    val finalRes = DestinationReservation(finalLoc, divProof2.reservationId, divProof2.leaseExpiresAtMillis)
    val _ = expectRight(
      send(
        refRecovered,
        r => BindDivertedReservationCommand(tId, finalLoc, Some(divProof2), r)
      )
    )
    val vDep = expectRight(send(refRecovered, r => BeginDepositCommand(tId, CustodyKey("ckey-final"), r)))
    assertDerivedParity(
      DeliveryTransferState.Depositing(
        planInfo,
        finalRes,
        CustodyKey("ckey-final"),
        TransferVerificationState.Clear,
        2L,
        2L,
        clockMs.get()
      ),
      vDep
    )
    assert(vDep.custodyStage == DeliveryTransferStageNames.Depositing && vDep.attemptEpoch == 2L && vDep.holdsCustody)

    val vDel = expectRight(send(refRecovered, r => RecordDepositConfirmedCommand(tId, 2L, "rcpt-final-01", r)))
    val delRecord = TransferTerminalRecord.DeliveredByDeposit("rcpt-final-01", clockMs.get())
    assertDerivedParity(
      DeliveryTransferState.Delivered(planInfo, finalLoc, 2L, 2L, delRecord, clockMs.get()),
      vDel
    )
    assert(vDel.terminalRecord == Some(delRecord))
    assert(
      vDel.custodyStage == DeliveryTransferStageNames.Delivered && vDel.isTerminal && !vDel.holdsCustody && vDel.sourceReleased && !vDel.driverHookActive
    )
    assert(
      eventsFired.toVector == Vector(
        "planned",
        "acquired",
        "lost",
        "diverted",
        "lost",
        "diverted",
        "terminal:Delivered"
      )
    )
    testKit.stop(refRecovered)

    // Verify AbortedBeforeUnload terminalRecord ADT and AbortedAtSource derived parity
    val tAb = nextTransferId()
    val abRef = testKit.spawn(
      DeliveryTransfer(
        tAb,
        defaultSettings(),
        clock = () => Instant.ofEpochMilli(clockMs.get()),
        autoArmTimers = false
      )
    )
    val _ = expectRight(send(abRef, planCmd(tAb, clockMs.get())))
    val vAb = expectRight(send(abRef, r => AbortPlannedTransferCommand(tAb, "operator-cancelled", r)))
    val abRecord = TransferTerminalRecord.AbortedBeforeUnload("operator-cancelled", clockMs.get())
    assertDerivedParity(
      DeliveryTransferState.AbortedAtSource(
        planInfo.copy(transferId = tAb, processBatchId = ProcessBatchId(s"pb-${tAb.value}")),
        dstLoc,
        0L,
        0L,
        abRecord,
        clockMs.get()
      ),
      vAb
    )
    assert(vAb.terminalRecord == Some(abRecord) && vAb.isTerminal && !vAb.sourceReleased)
    testKit.stop(abRef)
  }

  test("Single-Field Perturbation Table for PlanTransfer & ResolveTransferVerification parallel guards (R-14)") {
    val tId = nextTransferId()
    val nowMs = 3000000L
    val ref = testKit.spawn(
      DeliveryTransfer(tId, defaultSettings(), clock = () => Instant.ofEpochMilli(nowMs), autoArmTimers = false)
    )
    val validProof = Some(DestinationReservationProof(CustodyReservationId("res-ok"), nowMs + 10000L))
    def mkPlan(
        transferId: TransferId = tId,
        pb: ProcessBatchId = ProcessBatchId("pb-1"),
        wo: WorkOrderId = WorkOrderId("wo-1"),
        lot: LotId = LotId("lot-1"),
        src: CustodyLocationRef = srcLoc,
        dst: CustodyLocationRef = dstLoc,
        res: Option[DestinationReservationProof] = validProof,
        items: Long = 10L,
        amt: Long = 500L,
        unit: Option[ConveyanceUnitId] = Some(unitId)
    ): ActorRef[Either[RejectCode, DeliveryTransferView]] => PlanTransferCommand =
      r => PlanTransferCommand(transferId, pb, wo, lot, src, dst, res, items, amt, unit, r)

    // Flip ONE field at a time on PlanTransfer
    expectReject(send(ref, mkPlan(transferId = TransferId("   "))), TransferInvalidId)
    expectReject(send(ref, mkPlan(transferId = TransferId("xfer-other"))), TransferInvalidId)
    expectReject(send(ref, mkPlan(pb = ProcessBatchId("  "))), TransferInvalidId)
    expectReject(send(ref, mkPlan(wo = WorkOrderId("  "))), TransferInvalidId)
    expectReject(send(ref, mkPlan(lot = LotId("  "))), TransferInvalidId)
    expectReject(send(ref, mkPlan(unit = Some(ConveyanceUnitId("  ")))), TransferInvalidId)
    expectReject(send(ref, mkPlan(src = CustodyLocationRef(" "))), TransferInvalidEndpoints)
    expectReject(send(ref, mkPlan(dst = CustodyLocationRef(" "))), TransferInvalidEndpoints)
    expectReject(send(ref, mkPlan(dst = srcLoc)), TransferInvalidEndpoints)
    expectReject(send(ref, mkPlan(res = None)), UnloadReservationRequired)
    expectReject(
      send(ref, mkPlan(res = Some(DestinationReservationProof(CustodyReservationId(" "), nowMs + 1000L)))),
      UnloadReservationRequired
    )
    expectReject(
      send(ref, mkPlan(res = Some(DestinationReservationProof(CustodyReservationId("r"), nowMs)))),
      UnloadReservationRequired
    )
    expectReject(send(ref, mkPlan(items = 0L)), EmptyProcessBatch)
    expectReject(send(ref, mkPlan(amt = -1L)), TransferInvalidAmount)

    // Valid Plan -> Acquiring -> AcquireFault -> ResolveTransferVerification single-field perturbations
    val _ = expectRight(send(ref, mkPlan()))
    val _ = expectRight(send(ref, r => BeginAcquireCommand(tId, sourceReadyForUnload = true, r)))
    expectReject(
      send(
        ref,
        r =>
          ResolveTransferVerificationCommand(tId, opsActor, TransferVerificationResolution.ConfirmedReturnedToSource, r)
      ),
      TransferNotInVerification
    )
    val _ = expectRight(send(ref, r => RecordAcquireFaultCommand(tId, 1L, "unload-jam", r)))

    expectReject(
      send(
        ref,
        r =>
          ResolveTransferVerificationCommand(
            TransferId("wrong"),
            opsActor,
            TransferVerificationResolution.ConfirmedReturnedToSource,
            r
          )
      ),
      TransferIdMismatch
    )
    expectReject(
      send(
        ref,
        r =>
          ResolveTransferVerificationCommand(
            tId,
            opsActor.copy(role = ControlPlaneRole.MonitorReadOnly),
            TransferVerificationResolution.ConfirmedReturnedToSource,
            r
          )
      ),
      ControlPermissionDenied
    )
    expectReject(
      send(
        ref,
        r =>
          ResolveTransferVerificationCommand(
            tId,
            opsActor.copy(operatorId = " "),
            TransferVerificationResolution.ConfirmedReturnedToSource,
            r
          )
      ),
      ControlAuditRequired
    )
    expectReject(
      send(
        ref,
        r =>
          ResolveTransferVerificationCommand(
            tId,
            opsActor.copy(reason = " "),
            TransferVerificationResolution.ConfirmedReturnedToSource,
            r
          )
      ),
      ControlAuditRequired
    )
    expectReject(
      send(
        ref,
        r => ResolveTransferVerificationCommand(tId, adminActor, TransferVerificationResolution.ConfirmedDelivered, r)
      ),
      TransferCannotConfirmDeliveredFromAcquiring
    )
    val resolved = expectRight(
      send(
        ref,
        r =>
          ResolveTransferVerificationCommand(
            tId,
            adminActor,
            TransferVerificationResolution.ConfirmedReturnedToSource,
            r
          )
      )
    )
    assert(resolved.custodyStage == DeliveryTransferStageNames.AbortedAtSource && resolved.isTerminal)
    assert(
      resolved.terminalRecord == Some(
        TransferTerminalRecord.ResolvedByVerification(
          adminActor.operatorId,
          adminActor.reason,
          TransferVerificationResolution.ConfirmedReturnedToSource,
          nowMs
        )
      )
    )
    testKit.stop(ref)

    // ConfirmedDelivered verification resolution terminalRecord ADT
    val tDelRes = nextTransferId()
    val refDelRes = testKit.spawn(
      DeliveryTransfer(tDelRes, defaultSettings(), clock = () => Instant.ofEpochMilli(nowMs), autoArmTimers = false)
    )
    val _ = expectRight(send(refDelRes, planCmd(tDelRes, nowMs)))
    val _ = expectRight(send(refDelRes, r => BeginAcquireCommand(tDelRes, sourceReadyForUnload = true, r)))
    val _ =
      expectRight(send(refDelRes, r => RecordMaterialAcquiredCommand(tDelRes, 1L, sourceDepartureConfirmed = true, r)))
    val _ = expectRight(send(refDelRes, r => RecordInTransitFaultCommand(tDelRes, 1L, "transit-sensor-drop", r)))
    val resolvedDel = expectRight(
      send(
        refDelRes,
        r => ResolveTransferVerificationCommand(tDelRes, opsActor, TransferVerificationResolution.ConfirmedDelivered, r)
      )
    )
    assert(resolvedDel.custodyStage == DeliveryTransferStageNames.Delivered && resolvedDel.isTerminal)
    assert(
      resolvedDel.terminalRecord == Some(
        TransferTerminalRecord.ResolvedByVerification(
          opsActor.operatorId,
          opsActor.reason,
          TransferVerificationResolution.ConfirmedDelivered,
          nowMs
        )
      )
    )
    testKit.stop(refDelRes)
  }

  test("Single-Field Perturbation Table for BindDivertedReservationCommand (R-14)") {
    val tId = nextTransferId()
    val nowMs = 3100000L
    val ref = testKit.spawn(
      DeliveryTransfer(
        tId,
        defaultSettings(maxDiverts = 1L),
        clock = () => Instant.ofEpochMilli(nowMs),
        autoArmTimers = false
      )
    )
    val _ = expectRight(send(ref, planCmd(tId, nowMs)))
    val _ = expectRight(send(ref, r => BeginAcquireCommand(tId, sourceReadyForUnload = true, r)))
    val _ =
      expectRight(send(ref, r => RecordMaterialAcquiredCommand(tId, 1L, sourceDepartureConfirmed = true, r)))
    val _ = expectRight(
      send(ref, r => RecordReservationLostInTransitCommand(tId, CustodyReservationId("res-init-1"), "lost", r))
    )

    val validProof = Some(DestinationReservationProof(CustodyReservationId("res-div-ok"), nowMs + 15000L))
    def mkBind(
        transferId: TransferId = tId,
        newDest: CustodyLocationRef = divLoc,
        proof: Option[DestinationReservationProof] = validProof
    ): ActorRef[Either[RejectCode, DeliveryTransferView]] => BindDivertedReservationCommand =
      r => BindDivertedReservationCommand(transferId, newDest, proof, r)

    expectReject(send(ref, mkBind(transferId = TransferId("other-xfer"))), TransferIdMismatch)
    expectReject(send(ref, mkBind(newDest = CustodyLocationRef("   "))), UnloadReservationRequired)
    expectReject(send(ref, mkBind(newDest = srcLoc)), UnloadReservationRequired)
    expectReject(send(ref, mkBind(proof = None)), UnloadReservationRequired)
    expectReject(
      send(ref, mkBind(proof = Some(DestinationReservationProof(CustodyReservationId("   "), nowMs + 1000L)))),
      UnloadReservationRequired
    )
    expectReject(
      send(ref, mkBind(proof = Some(DestinationReservationProof(CustodyReservationId("res-exp"), nowMs)))),
      UnloadReservationRequired
    )
    expectReject(
      send(ref, mkBind(proof = Some(DestinationReservationProof(CustodyReservationId("res-exp"), nowMs - 1L)))),
      UnloadReservationRequired
    )

    val bound = expectRight(send(ref, mkBind()))
    assert(bound.divertCount == 1L && bound.destLocation == Some(divLoc))
    testKit.stop(ref)
  }

  test("active ConveyanceExecutor drives acquire/deposit automatically and fences faults/exceptions by attemptEpoch") {
    val tId = nextTransferId()
    val clockMs = new AtomicLong(4000000L)
    val autoExec = new ConveyanceExecutor {
      override def acquire(request: ConveyanceAcquireRequest): Future[ConveyanceAcquireResult] =
        Future.successful(ConveyanceAcquireResult.Acquired(sourceDepartureConfirmed = true))
      override def monitorTransit(request: ConveyanceTransitRequest): Future[ConveyanceTransitResult] =
        Future.successful(ConveyanceTransitResult.TransitTrackingActive)
      override def deposit(request: ConveyanceDepositRequest): Future[ConveyanceDepositResult] =
        Future.successful(ConveyanceDepositResult.DepositConfirmed("rcpt-auto-88"))
    }
    val ref = testKit.spawn(
      DeliveryTransfer(
        tId,
        defaultSettings(),
        executor = autoExec,
        clock = () => Instant.ofEpochMilli(clockMs.get()),
        autoArmTimers = false
      )
    )
    val _ = expectRight(send(ref, planCmd(tId, clockMs.get())))
    val _ = expectRight(send(ref, r => BeginAcquireCommand(tId, sourceReadyForUnload = true, r)))

    val probe = testKit.createTestProbe[DeliveryTransferView]()
    probe.awaitAssert(
      {
        val v = query(ref)
        assert(v.custodyStage == DeliveryTransferStageNames.InTransit && v.driverHookActive)
      },
      3.seconds
    )

    // Stale AcquireHookSettled from old/wrong epoch is ignored without mutating state
    val countBefore = PersistenceTestKit(testKit.system).persistedInStorage(DeliveryTransfer.persistenceIdFor(tId)).size
    ref ! AcquireHookSettled(1L, ConveyanceAcquireResult.AcquireFault("stale-fault"))
    ref ! TransitHookSettled(99L, ConveyanceTransitResult.InTransitFault("wrong-epoch"))
    val vStillClear = query(ref)
    assert(
      vStillClear.custodyStage == DeliveryTransferStageNames.InTransit && vStillClear.verificationStatus == TransferVerificationStatusNames.Clear
    )
    assert(
      PersistenceTestKit(testKit.system).persistedInStorage(DeliveryTransfer.persistenceIdFor(tId)).size == countBefore
    )

    val _ = expectRight(send(ref, r => BeginDepositCommand(tId, CustodyKey("ckey-auto"), r)))
    probe.awaitAssert(
      {
        val v = query(ref)
        assert(v.custodyStage == DeliveryTransferStageNames.Delivered && !v.driverHookActive)
      },
      3.seconds
    )
    testKit.stop(ref)
  }

  test("failed ConveyanceExecutor Futures and blank outcomes enter sticky VerificationRequired fail-closed") {
    def runFaultCase(exec: ConveyanceExecutor, enterStage: String): DeliveryTransferView = {
      val tId = nextTransferId()
      val clockMs = new AtomicLong(4100000L)
      val ref = testKit.spawn(
        DeliveryTransfer(
          tId,
          defaultSettings(),
          executor = exec,
          clock = () => Instant.ofEpochMilli(clockMs.get()),
          autoArmTimers = false
        )
      )
      val _ = expectRight(send(ref, planCmd(tId, clockMs.get())))
      val _ = expectRight(send(ref, r => BeginAcquireCommand(tId, sourceReadyForUnload = true, r)))
      if (enterStage == DeliveryTransferStageNames.InTransit || enterStage == DeliveryTransferStageNames.Depositing) {
        val _ = expectRight(send(ref, r => RecordMaterialAcquiredCommand(tId, 1L, sourceDepartureConfirmed = true, r)))
      }
      if (enterStage == DeliveryTransferStageNames.Depositing) {
        val _ = expectRight(send(ref, r => BeginDepositCommand(tId, CustodyKey("ckey-f"), r)))
      }
      val expectedEpoch = if (enterStage == DeliveryTransferStageNames.Depositing) 3L else 2L
      val probe = testKit.createTestProbe[DeliveryTransferView]()
      var settledView: Option[DeliveryTransferView] = None
      probe.awaitAssert(
        {
          val v = query(ref)
          assert(
            v.verificationStatus == TransferVerificationStatusNames.VerificationRequired &&
              !v.driverHookActive &&
              v.attemptEpoch == expectedEpoch
          )
          settledView = Some(v)
        },
        3.seconds
      )
      testKit.stop(ref)
      settledView.getOrElse(fail("missing settled view"))
    }

    val vUnconf = runFaultCase(
      new ConveyanceExecutor {
        override def acquire(r: ConveyanceAcquireRequest): Future[ConveyanceAcquireResult] =
          Future.successful(ConveyanceAcquireResult.Acquired(sourceDepartureConfirmed = false))
        override def monitorTransit(r: ConveyanceTransitRequest): Future[ConveyanceTransitResult] =
          Future.successful(ConveyanceTransitResult.TransitTrackingActive)
        override def deposit(r: ConveyanceDepositRequest): Future[ConveyanceDepositResult] =
          Future.successful(ConveyanceDepositResult.PendingExternalConfirmation)
      },
      DeliveryTransferStageNames.Acquiring
    )
    assert(vUnconf.faultDetail.map(_.reason) == Some(DeliveryTransfer.UnconfirmedDepartureFaultReason))

    val vAcqEx = runFaultCase(
      new ConveyanceExecutor {
        override def acquire(r: ConveyanceAcquireRequest): Future[ConveyanceAcquireResult] =
          Future.failed(new IllegalStateException(""))
        override def monitorTransit(r: ConveyanceTransitRequest): Future[ConveyanceTransitResult] =
          Future.successful(ConveyanceTransitResult.TransitTrackingActive)
        override def deposit(r: ConveyanceDepositRequest): Future[ConveyanceDepositResult] =
          Future.successful(ConveyanceDepositResult.PendingExternalConfirmation)
      },
      DeliveryTransferStageNames.Acquiring
    )
    assert(vAcqEx.faultDetail.map(_.reason) == Some("conveyance-executor-failed:IllegalStateException"))

    val vAcqBlankFault = runFaultCase(
      new ConveyanceExecutor {
        override def acquire(r: ConveyanceAcquireRequest): Future[ConveyanceAcquireResult] =
          Future.successful(ConveyanceAcquireResult.AcquireFault("   "))
        override def monitorTransit(r: ConveyanceTransitRequest): Future[ConveyanceTransitResult] =
          Future.successful(ConveyanceTransitResult.TransitTrackingActive)
        override def deposit(r: ConveyanceDepositRequest): Future[ConveyanceDepositResult] =
          Future.successful(ConveyanceDepositResult.PendingExternalConfirmation)
      },
      DeliveryTransferStageNames.Acquiring
    )
    assert(vAcqBlankFault.faultDetail.map(_.reason) == Some(DeliveryTransfer.DefaultAcquireFaultReason))

    val vTrFault = runFaultCase(
      new ConveyanceExecutor {
        override def acquire(r: ConveyanceAcquireRequest): Future[ConveyanceAcquireResult] =
          Future.successful(ConveyanceAcquireResult.PendingExternalConfirmation)
        override def monitorTransit(r: ConveyanceTransitRequest): Future[ConveyanceTransitResult] =
          Future.successful(ConveyanceTransitResult.InTransitFault("   "))
        override def deposit(r: ConveyanceDepositRequest): Future[ConveyanceDepositResult] =
          Future.successful(ConveyanceDepositResult.PendingExternalConfirmation)
      },
      DeliveryTransferStageNames.InTransit
    )
    assert(vTrFault.faultDetail.map(_.reason) == Some(DeliveryTransfer.DefaultInTransitFaultReason))

    val vDepBlankFault = runFaultCase(
      new ConveyanceExecutor {
        override def acquire(r: ConveyanceAcquireRequest): Future[ConveyanceAcquireResult] =
          Future.successful(ConveyanceAcquireResult.PendingExternalConfirmation)
        override def monitorTransit(r: ConveyanceTransitRequest): Future[ConveyanceTransitResult] =
          Future.successful(ConveyanceTransitResult.TransitTrackingActive)
        override def deposit(r: ConveyanceDepositRequest): Future[ConveyanceDepositResult] =
          Future.successful(ConveyanceDepositResult.DepositFault("   "))
      },
      DeliveryTransferStageNames.Depositing
    )
    assert(vDepBlankFault.faultDetail.map(_.reason) == Some(DeliveryTransfer.DefaultDepositFaultReason))

    val vDepBlank = runFaultCase(
      new ConveyanceExecutor {
        override def acquire(r: ConveyanceAcquireRequest): Future[ConveyanceAcquireResult] =
          Future.successful(ConveyanceAcquireResult.PendingExternalConfirmation)
        override def monitorTransit(r: ConveyanceTransitRequest): Future[ConveyanceTransitResult] =
          Future.successful(ConveyanceTransitResult.TransitTrackingActive)
        override def deposit(r: ConveyanceDepositRequest): Future[ConveyanceDepositResult] =
          Future.successful(ConveyanceDepositResult.DepositConfirmed("   "))
      },
      DeliveryTransferStageNames.Depositing
    )
    assert(vDepBlank.faultDetail.map(_.reason) == Some(DeliveryTransfer.InvalidDepositReceiptFaultReason))

    val vTrFutureFail = runFaultCase(
      new ConveyanceExecutor {
        override def acquire(r: ConveyanceAcquireRequest): Future[ConveyanceAcquireResult] =
          Future.successful(ConveyanceAcquireResult.PendingExternalConfirmation)
        override def monitorTransit(r: ConveyanceTransitRequest): Future[ConveyanceTransitResult] =
          Future.failed(new RuntimeException("transit-future-err"))
        override def deposit(r: ConveyanceDepositRequest): Future[ConveyanceDepositResult] =
          Future.successful(ConveyanceDepositResult.PendingExternalConfirmation)
      },
      DeliveryTransferStageNames.InTransit
    )
    assert(vTrFutureFail.faultDetail.map(_.reason) == Some("transit-future-err"))

    val vDepFutureFail = runFaultCase(
      new ConveyanceExecutor {
        override def acquire(r: ConveyanceAcquireRequest): Future[ConveyanceAcquireResult] =
          Future.successful(ConveyanceAcquireResult.PendingExternalConfirmation)
        override def monitorTransit(r: ConveyanceTransitRequest): Future[ConveyanceTransitResult] =
          Future.successful(ConveyanceTransitResult.TransitTrackingActive)
        override def deposit(r: ConveyanceDepositRequest): Future[ConveyanceDepositResult] =
          Future.failed(new RuntimeException("deposit-future-err"))
      },
      DeliveryTransferStageNames.Depositing
    )
    assert(vDepFutureFail.faultDetail.map(_.reason) == Some("deposit-future-err"))

    // Synchronous SPI throws must NOT abort thenReply or crash-loop actor
    val vSyncAcq = runFaultCase(
      new ConveyanceExecutor {
        override def acquire(r: ConveyanceAcquireRequest): Future[ConveyanceAcquireResult] =
          throw new IllegalStateException("sync-acquire-boom")
        override def monitorTransit(r: ConveyanceTransitRequest): Future[ConveyanceTransitResult] =
          Future.successful(ConveyanceTransitResult.TransitTrackingActive)
        override def deposit(r: ConveyanceDepositRequest): Future[ConveyanceDepositResult] =
          Future.successful(ConveyanceDepositResult.PendingExternalConfirmation)
      },
      DeliveryTransferStageNames.Acquiring
    )
    assert(vSyncAcq.faultDetail.map(_.reason) == Some("sync-acquire-boom"))

    val vSyncTr = runFaultCase(
      new ConveyanceExecutor {
        override def acquire(r: ConveyanceAcquireRequest): Future[ConveyanceAcquireResult] =
          Future.successful(ConveyanceAcquireResult.PendingExternalConfirmation)
        override def monitorTransit(r: ConveyanceTransitRequest): Future[ConveyanceTransitResult] =
          throw new IllegalStateException("sync-transit-boom")
        override def deposit(r: ConveyanceDepositRequest): Future[ConveyanceDepositResult] =
          Future.successful(ConveyanceDepositResult.PendingExternalConfirmation)
      },
      DeliveryTransferStageNames.InTransit
    )
    assert(vSyncTr.faultDetail.map(_.reason) == Some("sync-transit-boom"))

    val vSyncDep = runFaultCase(
      new ConveyanceExecutor {
        override def acquire(r: ConveyanceAcquireRequest): Future[ConveyanceAcquireResult] =
          Future.successful(ConveyanceAcquireResult.PendingExternalConfirmation)
        override def monitorTransit(r: ConveyanceTransitRequest): Future[ConveyanceTransitResult] =
          Future.successful(ConveyanceTransitResult.TransitTrackingActive)
        override def deposit(r: ConveyanceDepositRequest): Future[ConveyanceDepositResult] =
          throw new IllegalStateException("sync-deposit-boom")
      },
      DeliveryTransferStageNames.Depositing
    )
    assert(vSyncDep.faultDetail.map(_.reason) == Some("sync-deposit-boom"))

    // Synchronous SPI throw during RecoveryCompleted transitions cleanly to VerificationRequired (no crash loop)
    val tSyncRec = nextTransferId()
    val recClockMs = new AtomicLong(4200000L)
    val seedRef = testKit.spawn(
      DeliveryTransfer(
        tSyncRec,
        defaultSettings(),
        executor = ConveyanceExecutor.Passive,
        clock = () => Instant.ofEpochMilli(recClockMs.get()),
        autoArmTimers = false
      )
    )
    val _ = expectRight(send(seedRef, planCmd(tSyncRec, recClockMs.get())))
    val _ = expectRight(send(seedRef, r => BeginAcquireCommand(tSyncRec, sourceReadyForUnload = true, r)))
    testKit.stop(seedRef)

    val syncThrowOnRecExec = new ConveyanceExecutor {
      override def acquire(r: ConveyanceAcquireRequest): Future[ConveyanceAcquireResult] =
        throw new IllegalStateException("sync-recovery-boom")
      override def monitorTransit(r: ConveyanceTransitRequest): Future[ConveyanceTransitResult] =
        Future.successful(ConveyanceTransitResult.TransitTrackingActive)
      override def deposit(r: ConveyanceDepositRequest): Future[ConveyanceDepositResult] =
        Future.successful(ConveyanceDepositResult.PendingExternalConfirmation)
    }
    val recRef = testKit.spawn(
      DeliveryTransfer(
        tSyncRec,
        defaultSettings(),
        executor = syncThrowOnRecExec,
        clock = () => Instant.ofEpochMilli(recClockMs.get()),
        autoArmTimers = false,
        autoArmDriverOnRecovery = true
      )
    )
    val probe = testKit.createTestProbe[DeliveryTransferView]()
    probe.awaitAssert(
      {
        val v = query(recRef)
        assert(v.verificationStatus == TransferVerificationStatusNames.VerificationRequired)
        assert(v.attemptEpoch == 2L && !v.driverHookActive)
        assert(v.faultDetail.map(_.reason) == Some("sync-recovery-boom"))
      },
      3.seconds
    )
    testKit.stop(recRef)
  }

  test(
    "safeDeadlineMillis & safeRemainingDelayMillis guard 64-bit overflow, clock rollback, and max-delay cap (R-34)"
  ) {
    assert(CustodyTimerMath.safeDeadlineMillis(1000L, 500L) == 1500L)
    assert(CustodyTimerMath.safeDeadlineMillis(Long.MaxValue - 10L, 500L) == Long.MaxValue)
    assert(CustodyTimerMath.safeRemainingDelayMillis(1000L, 1500L, 1200L, 500L) == 300L)
    assert(CustodyTimerMath.safeRemainingDelayMillis(1000L, 1500L, 1500L, 500L) == 1L)
    assert(CustodyTimerMath.safeRemainingDelayMillis(1000L, 1500L, 2000L, 500L) == 1L)
    assert(CustodyTimerMath.safeRemainingDelayMillis(1000L, 1500L, 900L, 500L) == 500L)
    assert(
      CustodyTimerMath.safeRemainingDelayMillis(1000L, 1000L + 10.days.toMillis, 1000L, 10.days.toMillis) ==
        CustodyTimerMath.MaxTimerDelayMillis
    )
    assert(
      CustodyTimerMath.safeRemainingDelayMillis(1000L, 1000L + 10.days.toMillis, 500L, 10.days.toMillis) ==
        CustodyTimerMath.MaxTimerDelayMillis
    )
  }

  test("one-shot acquire/deposit timers ignore early wall-clock skew & rollback and auto-rearm until deadline (R-13)") {
    val probe = testKit.createTestProbe[DeliveryTransferView]()

    // 1. Acquiring early-skew & clock-rollback auto-rearm
    val tAcq = nextTransferId()
    val acqClockMs = new AtomicLong(5500000L)
    val acqRef = testKit.spawn(
      DeliveryTransfer(
        tAcq,
        defaultSettings(acquireTimeout = 100.millis),
        executor = ConveyanceExecutor.Passive,
        clock = () => Instant.ofEpochMilli(acqClockMs.get()),
        autoArmTimers = true
      )
    )
    val _ = expectRight(send(acqRef, planCmd(tAcq, acqClockMs.get())))
    val _ = expectRight(send(acqRef, r => BeginAcquireCommand(tAcq, sourceReadyForUnload = true, r)))
    val acqJournalBefore =
      PersistenceTestKit(testKit.system).persistedInStorage(DeliveryTransfer.persistenceIdFor(tAcq)).size

    // Early wall-clock skew (nowMs < deadline) + rollback (nowMs < startedAt) MUST NOT persist fault
    acqClockMs.set(5500020L)
    acqRef ! AcquireTimeoutTimerTick(expectedEpoch = 1L)
    acqClockMs.set(5499500L)
    acqRef ! AcquireTimeoutTimerTick(expectedEpoch = 1L)
    probe.expectNoMessage(160.millis)
    val vAcqStillClear = query(acqRef)
    assert(
      vAcqStillClear.custodyStage == DeliveryTransferStageNames.Acquiring &&
        vAcqStillClear.verificationStatus == TransferVerificationStatusNames.Clear
    )
    assert(
      PersistenceTestKit(testKit.system).persistedInStorage(DeliveryTransfer.persistenceIdFor(tAcq)).size ==
        acqJournalBefore
    )

    // Advance clock to deadline -> auto-rearmed timer fires cleanly
    acqClockMs.set(5500100L)
    probe.awaitAssert(
      {
        val v = query(acqRef)
        assert(v.verificationStatus == TransferVerificationStatusNames.VerificationRequired)
        assert(v.attemptEpoch == 2L && !v.driverHookActive)
        assert(v.faultDetail.map(_.reason) == Some(DeliveryTransfer.AcquireTimeoutFaultReason))
      },
      3.seconds
    )
    testKit.stop(acqRef)

    // 2. Depositing early-skew & clock-rollback auto-rearm
    val tDep = nextTransferId()
    val depClockMs = new AtomicLong(5600000L)
    val depRef = testKit.spawn(
      DeliveryTransfer(
        tDep,
        defaultSettings(depositTimeout = 100.millis),
        executor = ConveyanceExecutor.Passive,
        clock = () => Instant.ofEpochMilli(depClockMs.get()),
        autoArmTimers = true
      )
    )
    val _ = expectRight(send(depRef, planCmd(tDep, depClockMs.get())))
    val _ = expectRight(send(depRef, r => BeginAcquireCommand(tDep, sourceReadyForUnload = true, r)))
    val _ =
      expectRight(send(depRef, r => RecordMaterialAcquiredCommand(tDep, 1L, sourceDepartureConfirmed = true, r)))
    val _ = expectRight(send(depRef, r => BeginDepositCommand(tDep, CustodyKey("ckey-skew"), r)))
    val depJournalBefore =
      PersistenceTestKit(testKit.system).persistedInStorage(DeliveryTransfer.persistenceIdFor(tDep)).size

    depClockMs.set(5600030L)
    depRef ! DepositTimeoutTimerTick(expectedEpoch = 2L)
    depClockMs.set(5599500L)
    depRef ! DepositTimeoutTimerTick(expectedEpoch = 2L)
    probe.expectNoMessage(160.millis)
    val vDepStillClear = query(depRef)
    assert(
      vDepStillClear.custodyStage == DeliveryTransferStageNames.Depositing &&
        vDepStillClear.verificationStatus == TransferVerificationStatusNames.Clear
    )
    assert(
      PersistenceTestKit(testKit.system).persistedInStorage(DeliveryTransfer.persistenceIdFor(tDep)).size ==
        depJournalBefore
    )

    depClockMs.set(5600100L)
    probe.awaitAssert(
      {
        val v = query(depRef)
        assert(v.verificationStatus == TransferVerificationStatusNames.VerificationRequired)
        assert(v.attemptEpoch == 3L && !v.driverHookActive)
        assert(v.faultDetail.map(_.reason) == Some(DeliveryTransfer.DepositTimeoutFaultReason))
      },
      3.seconds
    )
    testKit.stop(depRef)
  }

  test(
    "crash recovery with autoArmTimers=true honors elapsed downtime & re-arms executor, while sticky VerificationRequired survives crash (R-12, R-34)"
  ) {
    val acquireCalls = new AtomicInteger(0)
    val transitCalls = new AtomicInteger(0)
    val depositCalls = new AtomicInteger(0)
    val countingExec = new ConveyanceExecutor {
      override def acquire(r: ConveyanceAcquireRequest): Future[ConveyanceAcquireResult] = {
        acquireCalls.incrementAndGet()
        Future.successful(ConveyanceAcquireResult.PendingExternalConfirmation)
      }
      override def monitorTransit(r: ConveyanceTransitRequest): Future[ConveyanceTransitResult] = {
        transitCalls.incrementAndGet()
        Future.successful(ConveyanceTransitResult.TransitTrackingActive)
      }
      override def deposit(r: ConveyanceDepositRequest): Future[ConveyanceDepositResult] = {
        depositCalls.incrementAndGet()
        Future.successful(ConveyanceDepositResult.PendingExternalConfirmation)
      }
    }

    // 1. Acquiring crash-recovery with autoArmTimers=true: elapsed downtime reaches deadline, stale ABA tick ignored
    val tAcq = nextTransferId()
    val acqClockMs = new AtomicLong(6000000L)
    val acqSeedRef = testKit.spawn(
      DeliveryTransfer(
        tAcq,
        defaultSettings(acquireTimeout = 500.millis, snapshotEvery = 2),
        executor = ConveyanceExecutor.Passive,
        clock = () => Instant.ofEpochMilli(acqClockMs.get()),
        autoArmTimers = false
      )
    )
    val _ = expectRight(send(acqSeedRef, planCmd(tAcq, acqClockMs.get())))
    val _ = expectRight(send(acqSeedRef, r => BeginAcquireCommand(tAcq, sourceReadyForUnload = true, r)))
    testKit.stop(acqSeedRef)

    // Advance wall clock by 420ms during downtime -> recovered remaining delay is only 80ms, then crosses 500ms deadline
    acqClockMs.set(6000420L)
    val verifyCallbacks = new AtomicInteger(0)
    val acqRecRef = testKit.spawn(
      DeliveryTransfer(
        tAcq,
        defaultSettings(acquireTimeout = 500.millis, snapshotEvery = 2),
        executor = countingExec,
        clock = () => Instant.ofEpochMilli(acqClockMs.get()),
        autoArmTimers = true,
        autoArmDriverOnRecovery = true,
        callbacks = DeliveryTransferCallbacks(onVerificationRequired = _ => verifyCallbacks.incrementAndGet())
      )
    )
    // Inject stale ABA tick with wrong epoch — MUST NOT cancel the recovered epoch-1 timer!
    acqRecRef ! AcquireTimeoutTimerTick(expectedEpoch = 99L)
    acqClockMs.set(6000500L)
    val probe = testKit.createTestProbe[DeliveryTransferView]()
    probe.awaitAssert(
      {
        val v = query(acqRecRef)
        assert(v.custodyStage == DeliveryTransferStageNames.Acquiring)
        assert(v.verificationStatus == TransferVerificationStatusNames.VerificationRequired)
        assert(v.attemptEpoch == 2L && !v.driverHookActive)
        assert(v.faultDetail.map(_.reason) == Some(DeliveryTransfer.AcquireTimeoutFaultReason))
        assert(acquireCalls.get() == 1 && verifyCallbacks.get() == 1)
      },
      3.seconds
    )
    testKit.stop(acqRecRef)

    // 2. Sticky VerificationRequired MUST survive another crash & NOT re-invoke executor!
    val acqAfterVerifyCrash = testKit.spawn(
      DeliveryTransfer(
        tAcq,
        defaultSettings(acquireTimeout = 50.millis),
        executor = countingExec,
        clock = () => Instant.ofEpochMilli(acqClockMs.get()),
        autoArmTimers = true
      )
    )
    val vStillVerify = query(acqAfterVerifyCrash)
    assert(
      vStillVerify.verificationStatus == TransferVerificationStatusNames.VerificationRequired && !vStillVerify.driverHookActive
    )
    assert(acquireCalls.get() == 1)
    testKit.stop(acqAfterVerifyCrash)

    // 3. Depositing crash-recovery with autoArmTimers=true: elapsed downtime crosses deadline, stale ABA tick ignored
    val tDep = nextTransferId()
    val depClockMs = new AtomicLong(7000000L)
    val depSeedRef = testKit.spawn(
      DeliveryTransfer(
        tDep,
        defaultSettings(depositTimeout = 500.millis, snapshotEvery = 2),
        executor = ConveyanceExecutor.Passive,
        clock = () => Instant.ofEpochMilli(depClockMs.get()),
        autoArmTimers = false
      )
    )
    val _ = expectRight(send(depSeedRef, planCmd(tDep, depClockMs.get())))
    val _ = expectRight(send(depSeedRef, r => BeginAcquireCommand(tDep, sourceReadyForUnload = true, r)))
    val _ =
      expectRight(send(depSeedRef, r => RecordMaterialAcquiredCommand(tDep, 1L, sourceDepartureConfirmed = true, r)))
    val _ = expectRight(send(depSeedRef, r => BeginDepositCommand(tDep, CustodyKey("ckey-rec"), r)))
    testKit.stop(depSeedRef)

    depClockMs.set(7000420L)
    val depRecRef = testKit.spawn(
      DeliveryTransfer(
        tDep,
        defaultSettings(depositTimeout = 500.millis, snapshotEvery = 2),
        executor = countingExec,
        clock = () => Instant.ofEpochMilli(depClockMs.get()),
        autoArmTimers = true,
        autoArmDriverOnRecovery = true
      )
    )
    depRecRef ! DepositTimeoutTimerTick(expectedEpoch = 99L)
    depClockMs.set(7000500L)
    probe.awaitAssert(
      {
        val v = query(depRecRef)
        assert(v.custodyStage == DeliveryTransferStageNames.Depositing)
        assert(v.verificationStatus == TransferVerificationStatusNames.VerificationRequired)
        assert(v.attemptEpoch == 3L && !v.driverHookActive)
        assert(v.faultDetail.map(_.reason) == Some(DeliveryTransfer.DepositTimeoutFaultReason))
        assert(depositCalls.get() == 1)
      },
      3.seconds
    )
    testKit.stop(depRecRef)

    // 4. InTransit crash-recovery re-arms monitorTransit once when Clear, and NOT after VerificationRequired
    val tTransit = nextTransferId()
    val transitClockMs = new AtomicLong(8000000L)
    val transitSeedRef = testKit.spawn(
      DeliveryTransfer(
        tTransit,
        defaultSettings(snapshotEvery = 2),
        executor = ConveyanceExecutor.Passive,
        clock = () => Instant.ofEpochMilli(transitClockMs.get()),
        autoArmTimers = false
      )
    )
    val _ = expectRight(send(transitSeedRef, planCmd(tTransit, transitClockMs.get())))
    val _ = expectRight(send(transitSeedRef, r => BeginAcquireCommand(tTransit, sourceReadyForUnload = true, r)))
    val _ = expectRight(
      send(transitSeedRef, r => RecordMaterialAcquiredCommand(tTransit, 1L, sourceDepartureConfirmed = true, r))
    )
    testKit.stop(transitSeedRef)

    val transitRecClearRef = testKit.spawn(
      DeliveryTransfer(
        tTransit,
        defaultSettings(snapshotEvery = 2),
        executor = countingExec,
        clock = () => Instant.ofEpochMilli(transitClockMs.get()),
        autoArmTimers = true,
        autoArmDriverOnRecovery = true
      )
    )
    probe.awaitAssert(
      {
        val v = query(transitRecClearRef)
        assert(v.custodyStage == DeliveryTransferStageNames.InTransit)
        assert(v.verificationStatus == TransferVerificationStatusNames.Clear)
        assert(v.driverHookActive && transitCalls.get() == 1)
      },
      3.seconds
    )
    val _ = expectRight(
      send(transitRecClearRef, r => RecordInTransitFaultCommand(tTransit, 1L, "transit-fault-before-crash", r))
    )
    testKit.stop(transitRecClearRef)

    val transitRecVerifyRef = testKit.spawn(
      DeliveryTransfer(
        tTransit,
        defaultSettings(snapshotEvery = 2),
        executor = countingExec,
        clock = () => Instant.ofEpochMilli(transitClockMs.get()),
        autoArmTimers = true,
        autoArmDriverOnRecovery = true
      )
    )
    val vTransitVerify = query(transitRecVerifyRef)
    assert(vTransitVerify.custodyStage == DeliveryTransferStageNames.InTransit)
    assert(vTransitVerify.verificationStatus == TransferVerificationStatusNames.VerificationRequired)
    assert(!vTransitVerify.driverHookActive && transitCalls.get() == 1)
    testKit.stop(transitRecVerifyRef)
  }
}

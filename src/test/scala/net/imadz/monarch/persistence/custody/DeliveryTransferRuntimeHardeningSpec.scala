package net.imadz.monarch.persistence.custody

import akka.actor.testkit.typed.scaladsl.ActorTestKit
import akka.actor.typed.ActorRef
import akka.persistence.testkit.scaladsl.{EventSourcedBehaviorTestKit, PersistenceTestKit}
import com.typesafe.config.ConfigFactory
import net.imadz.monarch.domain._
import net.imadz.monarch.persistence.custody.DeliveryTransferCommand._
import net.imadz.monarch.persistence.custody.DeliveryTransferRejectCodes._
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funsuite.AnyFunSuite

import java.time.Instant
import java.util.concurrent.atomic.{AtomicInteger, AtomicLong}
import scala.concurrent.Future
import scala.concurrent.duration._

/** Companion runtime-hardening spec for `DeliveryTransfer` (`R-27`: keeps `DeliveryTransferSpec` under 1,200 LOC).
  * Covers async `ConveyanceExecutor` epoch-fencing & sticky-verification guards, exact lease-expiry boundaries,
  * production `autoArmTimers` / `autoArmDriverOnRecovery` defaults, and idempotent `ReconcileRecoveryCommand`.
  */
final class DeliveryTransferRuntimeHardeningSpec extends AnyFunSuite with BeforeAndAfterAll {

  private val testConfig =
    ConfigFactory
      .parseString("akka.actor.allow-java-serialization = off")
      .withFallback(EventSourcedBehaviorTestKit.config)
      .withFallback(ConfigFactory.load("custody-reference.conf"))

  private val testKit = ActorTestKit("DeliveryTransferRuntimeHardeningSpec", testConfig)
  private val idSeq = new AtomicLong(1L)

  override protected def afterAll(): Unit = {
    testKit.shutdownTestKit()
    super.afterAll()
  }

  private val srcLoc = CustodyLocationRef("loc-hard-src-01")
  private val dstLoc = CustodyLocationRef("loc-hard-dst-01")
  private val unitId = ConveyanceUnitId("conv-hard-unit-09")

  private def nextTransferId(): TransferId = TransferId(s"xfer-hard-${idSeq.getAndIncrement()}")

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

  private def journalSize(tId: TransferId): Int =
    PersistenceTestKit(testKit.system).persistedInStorage(DeliveryTransfer.persistenceIdFor(tId)).size

  private def planCmd(
      tId: TransferId,
      leaseExpiresAtMillis: Long
  ): ActorRef[Either[RejectCode, DeliveryTransferView]] => PlanTransferCommand =
    r =>
      PlanTransferCommand(
        transferId = tId,
        processBatchId = ProcessBatchId(s"pb-${tId.value}"),
        workOrderId = WorkOrderId("wo-hard-1"),
        lotId = LotId("lot-hard-1"),
        sourceLocation = srcLoc,
        destLocation = dstLoc,
        destinationReservation =
          Some(DestinationReservationProof(CustodyReservationId("res-hard-1"), leaseExpiresAtMillis)),
        itemCount = 12L,
        amountMinor = 45000L,
        conveyanceUnitId = Some(unitId),
        replyTo = r
      )

  test(
    "async AcquireHookSettled fences wrong epoch in Acquiring(Clear) and ignores matching epoch in VerificationRequired"
  ) {
    val tId = nextTransferId()
    val clockMs = new AtomicLong(9000000L)
    val ref = testKit.spawn(
      DeliveryTransfer(
        tId,
        defaultSettings(),
        executor = ConveyanceExecutor.Passive,
        clock = () => Instant.ofEpochMilli(clockMs.get()),
        autoArmTimers = false
      )
    )
    val _ = expectRight(send(ref, planCmd(tId, clockMs.get() + 60000L)))
    val _ = expectRight(send(ref, r => BeginAcquireCommand(tId, sourceReadyForUnload = true, r)))

    // Wrong epoch while Acquiring(Clear) MUST be ignored (kills && -> || on Acquiring guard)
    val countClear = journalSize(tId)
    ref ! AcquireHookSettled(99L, ConveyanceAcquireResult.Acquired(sourceDepartureConfirmed = true))
    ref ! AcquireHookSettled(99L, ConveyanceAcquireResult.AcquireFault("wrong-epoch-acq"))
    ref ! DepositHookSettled(1L, ConveyanceDepositResult.DepositConfirmed("wrong-stage-rcpt"))
    val vStillClear = query(ref)
    assert(vStillClear.custodyStage == DeliveryTransferStageNames.Acquiring)
    assert(vStillClear.verificationStatus == TransferVerificationStatusNames.Clear)
    assert(vStillClear.attemptEpoch == 1L && vStillClear.driverHookActive)
    assert(journalSize(tId) == countClear)

    // Matching epoch while Acquiring(VerificationRequired) MUST be ignored (kills && -> || on Acquiring guard)
    val vFaulted = expectRight(send(ref, r => RecordAcquireFaultCommand(tId, 1L, "initial-acq-fault", r)))
    assert(
      vFaulted.attemptEpoch == 2L && vFaulted.verificationStatus == TransferVerificationStatusNames.VerificationRequired
    )
    val countVerify = journalSize(tId)
    ref ! AcquireHookSettled(2L, ConveyanceAcquireResult.Acquired(sourceDepartureConfirmed = true))
    ref ! AcquireHookSettled(2L, ConveyanceAcquireResult.AcquireFault("second-acq-fault"))
    val vStillVerify = query(ref)
    assert(vStillVerify.custodyStage == DeliveryTransferStageNames.Acquiring)
    assert(vStillVerify.verificationStatus == TransferVerificationStatusNames.VerificationRequired)
    assert(vStillVerify.attemptEpoch == 2L && !vStillVerify.driverHookActive)
    assert(vStillVerify.faultDetail.map(_.reason) == Some("initial-acq-fault"))
    assert(journalSize(tId) == countVerify)
    testKit.stop(ref)
  }

  test(
    "async TransitHookSettled & DepositHookSettled fence wrong epoch in Clear and ignore matching epoch in VerificationRequired"
  ) {
    // 1. InTransit(VerificationRequired) ignores matching-epoch TransitHookSettled
    val tTransit = nextTransferId()
    val clockMs = new AtomicLong(9100000L)
    val transitRef = testKit.spawn(
      DeliveryTransfer(
        tTransit,
        defaultSettings(),
        executor = ConveyanceExecutor.Passive,
        clock = () => Instant.ofEpochMilli(clockMs.get()),
        autoArmTimers = false
      )
    )
    val _ = expectRight(send(transitRef, planCmd(tTransit, clockMs.get() + 60000L)))
    val _ = expectRight(send(transitRef, r => BeginAcquireCommand(tTransit, sourceReadyForUnload = true, r)))
    val _ = expectRight(
      send(transitRef, r => RecordMaterialAcquiredCommand(tTransit, 1L, sourceDepartureConfirmed = true, r))
    )
    val vTrFault = expectRight(send(transitRef, r => RecordInTransitFaultCommand(tTransit, 1L, "initial-tr-fault", r)))
    assert(vTrFault.attemptEpoch == 2L)
    val countTrVerify = journalSize(tTransit)
    transitRef ! TransitHookSettled(2L, ConveyanceTransitResult.InTransitFault("second-tr-fault"))
    val vTrAfter = query(transitRef)
    assert(vTrAfter.custodyStage == DeliveryTransferStageNames.InTransit)
    assert(vTrAfter.verificationStatus == TransferVerificationStatusNames.VerificationRequired)
    assert(vTrAfter.attemptEpoch == 2L && vTrAfter.faultDetail.map(_.reason) == Some("initial-tr-fault"))
    assert(journalSize(tTransit) == countTrVerify)
    testKit.stop(transitRef)

    // 2. Depositing(Clear) ignores wrong-epoch DepositHookSettled; Depositing(VerificationRequired) ignores matching-epoch DepositHookSettled
    val tDep = nextTransferId()
    val depRef = testKit.spawn(
      DeliveryTransfer(
        tDep,
        defaultSettings(),
        executor = ConveyanceExecutor.Passive,
        clock = () => Instant.ofEpochMilli(clockMs.get()),
        autoArmTimers = false
      )
    )
    val _ = expectRight(send(depRef, planCmd(tDep, clockMs.get() + 60000L)))
    val _ = expectRight(send(depRef, r => BeginAcquireCommand(tDep, sourceReadyForUnload = true, r)))
    val _ =
      expectRight(send(depRef, r => RecordMaterialAcquiredCommand(tDep, 1L, sourceDepartureConfirmed = true, r)))
    val _ = expectRight(send(depRef, r => BeginDepositCommand(tDep, CustodyKey("ckey-dep-fence"), r)))

    val countDepClear = journalSize(tDep)
    depRef ! DepositHookSettled(99L, ConveyanceDepositResult.DepositConfirmed("rcpt-wrong-epoch"))
    depRef ! DepositHookSettled(99L, ConveyanceDepositResult.DepositFault("wrong-epoch-dep-fault"))
    val vDepClear = query(depRef)
    assert(vDepClear.custodyStage == DeliveryTransferStageNames.Depositing)
    assert(vDepClear.verificationStatus == TransferVerificationStatusNames.Clear)
    assert(vDepClear.attemptEpoch == 2L && vDepClear.driverHookActive)
    assert(journalSize(tDep) == countDepClear)

    val vDepFault = expectRight(send(depRef, r => RecordDepositFaultCommand(tDep, 2L, "initial-dep-fault", r)))
    assert(
      vDepFault.attemptEpoch == 3L && vDepFault.verificationStatus == TransferVerificationStatusNames.VerificationRequired
    )
    val countDepVerify = journalSize(tDep)
    depRef ! DepositHookSettled(3L, ConveyanceDepositResult.DepositConfirmed("rcpt-after-verify"))
    depRef ! DepositHookSettled(3L, ConveyanceDepositResult.DepositFault("second-dep-fault"))
    val vDepAfter = query(depRef)
    assert(vDepAfter.custodyStage == DeliveryTransferStageNames.Depositing)
    assert(vDepAfter.verificationStatus == TransferVerificationStatusNames.VerificationRequired)
    assert(vDepAfter.attemptEpoch == 3L && !vDepAfter.driverHookActive)
    assert(vDepAfter.faultDetail.map(_.reason) == Some("initial-dep-fault"))
    assert(journalSize(tDep) == countDepVerify)
    testKit.stop(depRef)

    // 3. Delivered stage ignores late DepositHookSettled and timeout ticks
    val tDel = nextTransferId()
    val delRef = testKit.spawn(
      DeliveryTransfer(
        tDel,
        defaultSettings(),
        executor = ConveyanceExecutor.Passive,
        clock = () => Instant.ofEpochMilli(clockMs.get()),
        autoArmTimers = false
      )
    )
    val _ = expectRight(send(delRef, planCmd(tDel, clockMs.get() + 60000L)))
    val _ = expectRight(send(delRef, r => BeginAcquireCommand(tDel, sourceReadyForUnload = true, r)))
    val _ =
      expectRight(send(delRef, r => RecordMaterialAcquiredCommand(tDel, 1L, sourceDepartureConfirmed = true, r)))
    val _ = expectRight(send(delRef, r => BeginDepositCommand(tDel, CustodyKey("ckey-del-late"), r)))
    val _ = expectRight(send(delRef, r => RecordDepositConfirmedCommand(tDel, 2L, "rcpt-del-ok", r)))
    val countDelivered = journalSize(tDel)
    delRef ! DepositHookSettled(2L, ConveyanceDepositResult.DepositFault("late-after-delivered"))
    delRef ! AcquireTimeoutTimerTick(1L)
    delRef ! DepositTimeoutTimerTick(2L)
    val vDel = query(delRef)
    assert(vDel.custodyStage == DeliveryTransferStageNames.Delivered && vDel.isTerminal)
    assert(journalSize(tDel) == countDelivered)
    testKit.stop(delRef)
  }

  test(
    "BeginAcquireCommand & BeginDepositCommand reject exact-expiry boundary (nowMs == leaseExpiresAtMillis) and allow nowMs == leaseExpiresAtMillis - 1"
  ) {
    // 1. BeginAcquire exact boundary
    val tAcq = nextTransferId()
    val acqClockMs = new AtomicLong(9200000L)
    val acqExpiry = 9260000L
    val acqRef = testKit.spawn(
      DeliveryTransfer(
        tAcq,
        defaultSettings(),
        executor = ConveyanceExecutor.Passive,
        clock = () => Instant.ofEpochMilli(acqClockMs.get()),
        autoArmTimers = false
      )
    )
    val _ = expectRight(send(acqRef, planCmd(tAcq, acqExpiry)))
    val acqCountBefore = journalSize(tAcq)
    acqClockMs.set(acqExpiry)
    expectReject(send(acqRef, r => BeginAcquireCommand(tAcq, sourceReadyForUnload = true, r)), ReservationExpired)
    assert(journalSize(tAcq) == acqCountBefore)
    assert(query(acqRef).custodyStage == DeliveryTransferStageNames.Planned)

    acqClockMs.set(acqExpiry - 1L)
    val vAcqOk = expectRight(send(acqRef, r => BeginAcquireCommand(tAcq, sourceReadyForUnload = true, r)))
    assert(vAcqOk.custodyStage == DeliveryTransferStageNames.Acquiring && vAcqOk.attemptEpoch == 1L)
    testKit.stop(acqRef)

    // 2. BeginDeposit exact boundary
    val tDep = nextTransferId()
    val depClockMs = new AtomicLong(9300000L)
    val depExpiry = 9360000L
    val depRef = testKit.spawn(
      DeliveryTransfer(
        tDep,
        defaultSettings(),
        executor = ConveyanceExecutor.Passive,
        clock = () => Instant.ofEpochMilli(depClockMs.get()),
        autoArmTimers = false
      )
    )
    val _ = expectRight(send(depRef, planCmd(tDep, depExpiry)))
    val _ = expectRight(send(depRef, r => BeginAcquireCommand(tDep, sourceReadyForUnload = true, r)))
    val _ =
      expectRight(send(depRef, r => RecordMaterialAcquiredCommand(tDep, 1L, sourceDepartureConfirmed = true, r)))
    val depCountBefore = journalSize(tDep)

    depClockMs.set(depExpiry)
    expectReject(send(depRef, r => BeginDepositCommand(tDep, CustodyKey("ckey-exact-exp"), r)), ReservationExpired)
    assert(journalSize(tDep) == depCountBefore)
    assert(query(depRef).custodyStage == DeliveryTransferStageNames.InTransit)

    depClockMs.set(depExpiry - 1L)
    val vDepOk = expectRight(send(depRef, r => BeginDepositCommand(tDep, CustodyKey("ckey-exact-exp"), r)))
    assert(vDepOk.custodyStage == DeliveryTransferStageNames.Depositing && vDepOk.attemptEpoch == 2L)
    testKit.stop(depRef)
  }

  test(
    "DeliveryTransfer production defaults autoArmTimers=true & autoArmDriverOnRecovery=true fire timeout and re-arm executor"
  ) {
    val probe = testKit.createTestProbe[DeliveryTransferView]()

    // 1. Live spawn omitting autoArmTimers relies on default true
    val tLive = nextTransferId()
    val liveClockMs = new AtomicLong(9400000L)
    val liveRef = testKit.spawn(
      DeliveryTransfer(
        transferId = tLive,
        settings = defaultSettings(acquireTimeout = 80.millis),
        executor = ConveyanceExecutor.Passive,
        clock = () => Instant.ofEpochMilli(liveClockMs.get())
      )
    )
    val _ = expectRight(send(liveRef, planCmd(tLive, liveClockMs.get() + 60000L)))
    val _ = expectRight(send(liveRef, r => BeginAcquireCommand(tLive, sourceReadyForUnload = true, r)))
    liveClockMs.set(9400100L)
    probe.awaitAssert(
      {
        val v = query(liveRef)
        assert(v.verificationStatus == TransferVerificationStatusNames.VerificationRequired)
        assert(v.attemptEpoch == 2L && !v.driverHookActive)
        assert(v.faultDetail.map(_.reason) == Some(DeliveryTransfer.AcquireTimeoutFaultReason))
      },
      3.seconds
    )
    testKit.stop(liveRef)

    // 2. Crash recovery omitting both autoArmTimers & autoArmDriverOnRecovery re-arms executor & timeout timer
    val tRec = nextTransferId()
    val recClockMs = new AtomicLong(9500000L)
    val seedRef = testKit.spawn(
      DeliveryTransfer(
        tRec,
        defaultSettings(acquireTimeout = 80.millis),
        executor = ConveyanceExecutor.Passive,
        clock = () => Instant.ofEpochMilli(recClockMs.get()),
        autoArmTimers = false
      )
    )
    val _ = expectRight(send(seedRef, planCmd(tRec, recClockMs.get() + 60000L)))
    val _ = expectRight(send(seedRef, r => BeginAcquireCommand(tRec, sourceReadyForUnload = true, r)))
    testKit.stop(seedRef)

    val acquireCalls = new AtomicInteger(0)
    val countingExec = new ConveyanceExecutor {
      override def acquire(r: ConveyanceAcquireRequest): Future[ConveyanceAcquireResult] = {
        acquireCalls.incrementAndGet()
        Future.successful(ConveyanceAcquireResult.PendingExternalConfirmation)
      }
      override def monitorTransit(r: ConveyanceTransitRequest): Future[ConveyanceTransitResult] =
        Future.successful(ConveyanceTransitResult.TransitTrackingActive)
      override def deposit(r: ConveyanceDepositRequest): Future[ConveyanceDepositResult] =
        Future.successful(ConveyanceDepositResult.PendingExternalConfirmation)
    }
    recClockMs.set(9500100L)
    val defaultRecRef = testKit.spawn(
      DeliveryTransfer(
        transferId = tRec,
        settings = defaultSettings(acquireTimeout = 80.millis),
        executor = countingExec,
        clock = () => Instant.ofEpochMilli(recClockMs.get())
      )
    )
    probe.awaitAssert(
      {
        val v = query(defaultRecRef)
        assert(v.verificationStatus == TransferVerificationStatusNames.VerificationRequired)
        assert(v.attemptEpoch == 2L && !v.driverHookActive)
        assert(v.faultDetail.map(_.reason) == Some(DeliveryTransfer.AcquireTimeoutFaultReason))
        assert(acquireCalls.get() == 1)
      },
      3.seconds
    )
    testKit.stop(defaultRecRef)

    // 3. Explicit autoArmDriverOnRecovery=false defers hook until ReconcileRecoveryCommand, which is idempotent
    val tManual = nextTransferId()
    val manualClockMs = new AtomicLong(9600000L)
    val manualSeed = testKit.spawn(
      DeliveryTransfer(
        tManual,
        defaultSettings(),
        executor = ConveyanceExecutor.Passive,
        clock = () => Instant.ofEpochMilli(manualClockMs.get()),
        autoArmTimers = false
      )
    )
    val _ = expectRight(send(manualSeed, planCmd(tManual, manualClockMs.get() + 60000L)))
    val _ = expectRight(send(manualSeed, r => BeginAcquireCommand(tManual, sourceReadyForUnload = true, r)))
    testKit.stop(manualSeed)

    val manualAcquireCalls = new AtomicInteger(0)
    val manualExec = new ConveyanceExecutor {
      override def acquire(r: ConveyanceAcquireRequest): Future[ConveyanceAcquireResult] = {
        manualAcquireCalls.incrementAndGet()
        Future.successful(ConveyanceAcquireResult.PendingExternalConfirmation)
      }
      override def monitorTransit(r: ConveyanceTransitRequest): Future[ConveyanceTransitResult] =
        Future.successful(ConveyanceTransitResult.TransitTrackingActive)
      override def deposit(r: ConveyanceDepositRequest): Future[ConveyanceDepositResult] =
        Future.successful(ConveyanceDepositResult.PendingExternalConfirmation)
    }
    val manualRec = testKit.spawn(
      DeliveryTransfer(
        tManual,
        defaultSettings(),
        executor = manualExec,
        clock = () => Instant.ofEpochMilli(manualClockMs.get()),
        autoArmTimers = false,
        autoArmDriverOnRecovery = false
      )
    )
    val vBeforeReconcile = query(manualRec)
    assert(!vBeforeReconcile.driverHookActive && manualAcquireCalls.get() == 0)

    val p1 = testKit.createTestProbe[DeliveryTransferView]()
    manualRec ! ReconcileRecoveryCommand(p1.ref)
    val vAfterFirst = p1.receiveMessage()
    assert(vAfterFirst.driverHookActive && manualAcquireCalls.get() == 1)

    val p2 = testKit.createTestProbe[DeliveryTransferView]()
    manualRec ! ReconcileRecoveryCommand(p2.ref)
    val vAfterSecond = p2.receiveMessage()
    assert(vAfterSecond.driverHookActive && manualAcquireCalls.get() == 1)
    testKit.stop(manualRec)
  }

  test("exact boundaries: safeRemainingDelayMillis overflow at nowMs==startedAt and zero lease on pre-epoch clock") {
    // When deadline clamps to Long.MaxValue and nowMs == startedAtMillis, delay is deadline - nowMs (not timeout)
    assert(
      DeliveryTransfer.safeRemainingDelayMillis(
        startedAtMillis = Long.MaxValue - 100L,
        deadlineMillis = Long.MaxValue,
        nowMs = Long.MaxValue - 100L,
        timeoutMillis = 500L
      ) == 100L
    )

    // Zero leaseExpiresAtMillis must still be rejected even when nowMs < 0 (leaseExpiresAtMillis > 0L guard)
    val tPreEpoch = nextTransferId()
    val preEpochRef = testKit.spawn(
      DeliveryTransfer(
        tPreEpoch,
        defaultSettings(),
        executor = ConveyanceExecutor.Passive,
        clock = () => Instant.ofEpochMilli(-100L),
        autoArmTimers = false
      )
    )
    expectReject(send(preEpochRef, planCmd(tPreEpoch, leaseExpiresAtMillis = 0L)), UnloadReservationRequired)
    testKit.stop(preEpochRef)
  }
}

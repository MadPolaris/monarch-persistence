package net.imadz.monarch.persistence.custody

import akka.actor.testkit.typed.scaladsl.ActorTestKit
import akka.actor.typed.ActorRef
import akka.persistence.testkit.scaladsl.{EventSourcedBehaviorTestKit, PersistenceTestKit}
import com.typesafe.config.ConfigFactory
import net.imadz.monarch.domain._
import net.imadz.monarch.persistence.custody.CustodyReBatchCommand._
import net.imadz.monarch.persistence.custody.CustodyReBatchPhaseNames._
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funsuite.AnyFunSuite

import java.time.Instant
import java.util.concurrent.atomic.{AtomicInteger, AtomicLong}
import scala.concurrent.Future
import scala.concurrent.duration._

/** Companion runtime-hardening spec for `CustodyReBatch` (`R-27`, `R-34`, `R-35`):
  *   - Full `ActivePhase x {Clear, VerificationRequired}` recovery matrix with `autoArmTimers = true`
  *   - All 4 sibling SPI hook branches (`lockSources`, `commitLineage`, `materializeTargets`, `compensateLocks`): happy
  *     path, conservation/receipt failure, blank-reason fallback, synchronous throw, and `Future.failed`
  *   - Stale-epoch hook & timer ABA fencing (no `timers.cancel` on stale epoch mismatch, clock-skew early-tick re-arm)
  *   - `safeDeadlineMillis` & `safeRemainingDelayMillis` overflow/rollback/cap boundaries.
  */
final class CustodyReBatchRuntimeHardeningSpec extends AnyFunSuite with BeforeAndAfterAll {

  private val testConfig =
    ConfigFactory
      .parseString("akka.actor.allow-java-serialization = off")
      .withFallback(EventSourcedBehaviorTestKit.config)
      .withFallback(ConfigFactory.load("custody-reference.conf"))

  private val testKit = ActorTestKit("CustodyReBatchRuntimeHardeningSpec", testConfig)
  private val idSeq = new AtomicLong(1L)

  override protected def afterAll(): Unit = {
    testKit.shutdownTestKit()
    super.afterAll()
  }

  private val srcPool = CustodyPoolId("pool-hard-src-01")
  private val tgtPool = CustodyPoolId("pool-hard-tgt-02")
  private val woId = WorkOrderId("wo-hard-01")
  private val lotId = LotId("lot-hard-01")

  private def nextRbId(): ReBatchId = ReBatchId(s"rb-hard-${idSeq.getAndIncrement()}")

  private def makeSettings(
      lockTimeout: FiniteDuration = 5.seconds,
      compBackoff: FiniteDuration = 5.seconds
  ): CustodyReBatchSettings =
    CustodyReBatchSettings
      .create(lockTimeout, compBackoff, snapshotEvery = 50, keepNSnapshots = 2)
      .fold(e => fail(s"Invalid settings: $e"), identity)

  private def send(
      ref: ActorRef[CustodyReBatchCommand],
      build: ActorRef[Either[RejectCode, CustodyReBatchView]] => CustodyReBatchCommand
  ): Either[RejectCode, CustodyReBatchView] = {
    val p = testKit.createTestProbe[Either[RejectCode, CustodyReBatchView]]()
    ref ! build(p.ref)
    p.receiveMessage()
  }

  private def query(ref: ActorRef[CustodyReBatchCommand]): CustodyReBatchView = {
    val p = testKit.createTestProbe[CustodyReBatchView]()
    ref ! GetReBatchSnapshot(p.ref)
    p.receiveMessage()
  }

  private def expectRight(res: Either[RejectCode, CustodyReBatchView]): CustodyReBatchView =
    res match {
      case Right(v) => v
      case Left(err) => fail(s"Expected Right, got Left($err)")
    }

  private def journalSize(rbId: ReBatchId): Int =
    PersistenceTestKit(testKit.system).persistedInStorage(CustodyReBatch.persistenceIdFor(rbId)).size

  private def initCmd(
      rbId: ReBatchId,
      items: Long = 10L,
      amt: Long = 2000L
  ): ActorRef[Either[RejectCode, CustodyReBatchView]] => InitiateReBatchCommand = {
    val src = ReBatchSourceSpec(
      srcPool,
      CustodySlotId("slot-h-1"),
      CustodyEntryId("ent-h-1"),
      ProcessBatchId("pb-h-s1"),
      woId,
      lotId,
      items,
      amt
    )
    val tgt = ReBatchTargetSpec(tgtPool, ProcessBatchId("pb-h-t1"), woId, lotId, items, amt)
    r => InitiateReBatchCommand(rbId, woId, lotId, Vector(src), Vector(tgt), r)
  }

  private final class RecordingExecutor(
      onLock: ReBatchLockSourcesRequest => Future[ReBatchLockSourcesResult] = _ =>
        Future.successful(ReBatchLockSourcesResult.PendingExternalConfirmation),
      onLineage: ReBatchCommitLineageRequest => Future[ReBatchCommitLineageResult] = _ =>
        Future.successful(ReBatchCommitLineageResult.PendingExternalConfirmation),
      onMaterialize: ReBatchMaterializeTargetsRequest => Future[ReBatchMaterializeTargetsResult] = _ =>
        Future.successful(ReBatchMaterializeTargetsResult.PendingExternalConfirmation),
      onCompensate: ReBatchCompensateLocksRequest => Future[ReBatchCompensateLocksResult] = _ =>
        Future.successful(ReBatchCompensateLocksResult.PendingExternalConfirmation)
  ) extends ReBatchExecutor {
    val lockCount = new AtomicInteger(0)
    val lineageCount = new AtomicInteger(0)
    val materializeCount = new AtomicInteger(0)
    val compensateCount = new AtomicInteger(0)

    override def lockSources(req: ReBatchLockSourcesRequest): Future[ReBatchLockSourcesResult] = {
      lockCount.incrementAndGet()
      onLock(req)
    }
    override def commitLineage(req: ReBatchCommitLineageRequest): Future[ReBatchCommitLineageResult] = {
      lineageCount.incrementAndGet()
      onLineage(req)
    }
    override def materializeTargets(req: ReBatchMaterializeTargetsRequest): Future[ReBatchMaterializeTargetsResult] = {
      materializeCount.incrementAndGet()
      onMaterialize(req)
    }
    override def compensateLocks(req: ReBatchCompensateLocksRequest): Future[ReBatchCompensateLocksResult] = {
      compensateCount.incrementAndGet()
      onCompensate(req)
    }
  }

  test("full ActivePhase x {Clear, VerificationRequired} recovery matrix with autoArmTimers=true (R-34, R-35)") {
    val probe = testKit.createTestProbe[CustodyReBatchView]()

    // 1. LockingSources(Clear): recovery re-arms lockSources (idempotent reconcile) AND default autoArmTimers=true fires at exact deadline
    val rbLock = nextRbId()
    val clockLock = new AtomicLong(1000000L)
    val refLock1 = testKit.spawn(
      CustodyReBatch(
        rbLock,
        makeSettings(lockTimeout = 40.millis),
        clock = () => Instant.ofEpochMilli(clockLock.get()),
        autoArmTimers = false
      )
    )
    val _ = expectRight(send(refLock1, initCmd(rbLock)))
    testKit.stop(refLock1)

    val recLockExec = new RecordingExecutor()
    val refLock2 = testKit.spawn(
      CustodyReBatch(
        rbLock,
        makeSettings(lockTimeout = 40.millis),
        executor = recLockExec,
        clock = () => Instant.ofEpochMilli(clockLock.get()),
        autoArmDriverOnRecovery = true
      )
    )
    val vLockRec = query(refLock2)
    assert(vLockRec.reBatchPhase == LockingSources && vLockRec.driverHookActive && recLockExec.lockCount.get() == 1)
    refLock2 ! ReconcileReBatchRecoveryCommand(probe.ref)
    val vLockReconciled = probe.receiveMessage()
    assert(
      vLockReconciled.reBatchPhase == LockingSources &&
        vLockReconciled.driverHookActive &&
        recLockExec.lockCount.get() == 1
    )
    clockLock.addAndGet(40L)
    probe.awaitAssert(
      {
        assert(recLockExec.lockCount.get() == 1)
        val v = query(refLock2)
        assert(v.reBatchPhase == CompensatingLocks)
        assert(v.lockFailureReason == Some(CustodyReBatch.LockAcquisitionTimeoutReason))
        assert(recLockExec.compensateCount.get() >= 1)
      },
      max = 2.seconds,
      interval = 25.millis
    )
    testKit.stop(refLock2)

    // 2. CommittingLineage(Clear) vs CommittingLineage(VerificationRequired)
    val rbLinClear = nextRbId()
    val refLinClear1 = testKit.spawn(CustodyReBatch(rbLinClear, makeSettings(), autoArmTimers = false))
    val _ = expectRight(send(refLinClear1, initCmd(rbLinClear)))
    val _ = expectRight(send(refLinClear1, r => RecordSourcesLockedCommand(rbLinClear, 10L, 2000L, r)))
    testKit.stop(refLinClear1)

    val recLinClear = new RecordingExecutor()
    val refLinClear2 =
      testKit.spawn(CustodyReBatch(rbLinClear, makeSettings(), executor = recLinClear, autoArmTimers = true))
    val vLinClear = query(refLinClear2)
    assert(
      vLinClear.reBatchPhase == CommittingLineage && vLinClear.driverHookActive && recLinClear.lineageCount.get() == 1
    )
    testKit.stop(refLinClear2)

    val rbLinVer = nextRbId()
    val refLinVer1 = testKit.spawn(CustodyReBatch(rbLinVer, makeSettings(), autoArmTimers = false))
    val _ = expectRight(send(refLinVer1, initCmd(rbLinVer)))
    val _ = expectRight(send(refLinVer1, r => RecordSourcesLockedCommand(rbLinVer, 10L, 2000L, r)))
    val _ = expectRight(send(refLinVer1, r => RecordReBatchFaultCommand(rbLinVer, "lin-crash-fault", r)))
    testKit.stop(refLinVer1)

    val recLinVer = new RecordingExecutor()
    val refLinVer2 = testKit.spawn(CustodyReBatch(rbLinVer, makeSettings(), executor = recLinVer, autoArmTimers = true))
    val vLinVer = query(refLinVer2)
    assert(
      vLinVer.reBatchPhase == CommittingLineage && vLinVer.verificationStatus == ReBatchVerificationStatusNames.VerificationRequired
    )
    assert(!vLinVer.driverHookActive && recLinVer.lineageCount.get() == 0)
    testKit.stop(refLinVer2)

    // 3. MaterializingTargets(Clear) vs MaterializingTargets(VerificationRequired)
    val rbMatClear = nextRbId()
    val refMatClear1 = testKit.spawn(CustodyReBatch(rbMatClear, makeSettings(), autoArmTimers = false))
    val _ = expectRight(send(refMatClear1, initCmd(rbMatClear)))
    val _ = expectRight(send(refMatClear1, r => RecordSourcesLockedCommand(rbMatClear, 10L, 2000L, r)))
    val _ = expectRight(send(refMatClear1, r => RecordLineageCommittedCommand(rbMatClear, "rcpt-mat-clear", r)))
    testKit.stop(refMatClear1)

    val recMatClear = new RecordingExecutor()
    val refMatClear2 =
      testKit.spawn(CustodyReBatch(rbMatClear, makeSettings(), executor = recMatClear, autoArmTimers = true))
    val vMatClear = query(refMatClear2)
    assert(
      vMatClear.reBatchPhase == MaterializingTargets && vMatClear.driverHookActive && recMatClear.materializeCount
        .get() == 1
    )
    testKit.stop(refMatClear2)

    val rbMatVer = nextRbId()
    val refMatVer1 = testKit.spawn(CustodyReBatch(rbMatVer, makeSettings(), autoArmTimers = false))
    val _ = expectRight(send(refMatVer1, initCmd(rbMatVer)))
    val _ = expectRight(send(refMatVer1, r => RecordSourcesLockedCommand(rbMatVer, 10L, 2000L, r)))
    val _ = expectRight(send(refMatVer1, r => RecordLineageCommittedCommand(rbMatVer, "rcpt-mat-ver", r)))
    val _ = expectRight(send(refMatVer1, r => RecordReBatchFaultCommand(rbMatVer, "mat-crash-fault", r)))
    testKit.stop(refMatVer1)

    val recMatVer = new RecordingExecutor()
    val refMatVer2 = testKit.spawn(CustodyReBatch(rbMatVer, makeSettings(), executor = recMatVer, autoArmTimers = true))
    val vMatVer = query(refMatVer2)
    assert(
      vMatVer.reBatchPhase == MaterializingTargets && vMatVer.verificationStatus == ReBatchVerificationStatusNames.VerificationRequired
    )
    assert(!vMatVer.driverHookActive && recMatVer.materializeCount.get() == 0)
    testKit.stop(refMatVer2)

    // 4. CompensatingLocks(Clear) with auto-armed retry timer vs CompensatingLocks(VerificationRequired)
    val rbCompClear = nextRbId()
    val clockComp = new AtomicLong(2000000L)
    val refCompClear1 = testKit.spawn(
      CustodyReBatch(
        rbCompClear,
        makeSettings(compBackoff = 30.millis),
        clock = () => Instant.ofEpochMilli(clockComp.get()),
        autoArmTimers = false
      )
    )
    val _ = expectRight(send(refCompClear1, initCmd(rbCompClear)))
    val _ = expectRight(
      send(refCompClear1, r => RecordSourceLockFailedCommand(rbCompClear, hasPartialLocks = true, "comp-crash", r))
    )
    testKit.stop(refCompClear1)

    val compCalls = new AtomicInteger(0)
    val recCompClear = new RecordingExecutor(
      onCompensate = _ => {
        val n = compCalls.incrementAndGet()
        if (n >= 2) Future.successful(ReBatchCompensateLocksResult.LocksCompensated(allLocksReleased = true))
        else Future.successful(ReBatchCompensateLocksResult.LocksCompensated(allLocksReleased = false))
      }
    )
    val refCompClear2 = testKit.spawn(
      CustodyReBatch(
        rbCompClear,
        makeSettings(compBackoff = 30.millis),
        executor = recCompClear,
        clock = () => Instant.ofEpochMilli(clockComp.get()),
        autoArmTimers = true
      )
    )
    val vCompRecovered = query(refCompClear2)
    assert(vCompRecovered.reBatchPhase == CompensatingLocks && vCompRecovered.driverHookActive)
    assert(recCompClear.compensateCount.get() == 1)
    clockComp.addAndGet(30L)
    probe.awaitAssert(
      {
        assert(recCompClear.compensateCount.get() >= 2)
        val v = query(refCompClear2)
        assert(v.reBatchPhase == Aborted && !v.driverHookActive)
      },
      max = 2.seconds,
      interval = 25.millis
    )
    testKit.stop(refCompClear2)

    val rbCompVer = nextRbId()
    val refCompVer1 = testKit.spawn(CustodyReBatch(rbCompVer, makeSettings(), autoArmTimers = false))
    val _ = expectRight(send(refCompVer1, initCmd(rbCompVer)))
    val _ = expectRight(
      send(refCompVer1, r => RecordSourceLockFailedCommand(rbCompVer, hasPartialLocks = true, "comp-ver", r))
    )
    val _ = expectRight(send(refCompVer1, r => RecordReBatchFaultCommand(rbCompVer, "comp-ver-fault", r)))
    testKit.stop(refCompVer1)

    val recCompVer = new RecordingExecutor()
    val refCompVer2 =
      testKit.spawn(CustodyReBatch(rbCompVer, makeSettings(), executor = recCompVer, autoArmTimers = true))
    val vCompVer = query(refCompVer2)
    assert(
      vCompVer.reBatchPhase == CompensatingLocks && vCompVer.verificationStatus == ReBatchVerificationStatusNames.VerificationRequired
    )
    assert(!vCompVer.driverHookActive && recCompVer.compensateCount.get() == 0)
    testKit.stop(refCompVer2)
  }

  test(
    "active ReBatchExecutor drives full end-to-end LockingSources -> CommittingLineage -> MaterializingTargets -> Completed"
  ) {
    val rbId = nextRbId()
    val exec = new RecordingExecutor(
      onLock =
        r => Future.successful(ReBatchLockSourcesResult.SourcesLocked(r.sourceItemsTotal, r.sourceAmountMinorTotal)),
      onLineage = _ => Future.successful(ReBatchCommitLineageResult.LineageCommitted("rcpt-auto-88")),
      onMaterialize = r =>
        Future.successful(
          ReBatchMaterializeTargetsResult.TargetsMaterialized(r.sourceItemsTotal, r.sourceAmountMinorTotal)
        )
    )
    val ref = testKit.spawn(CustodyReBatch(rbId, makeSettings(), executor = exec, autoArmTimers = false))
    val _ = expectRight(send(ref, initCmd(rbId, items = 25L, amt = 7500L)))

    val probe = testKit.createTestProbe[CustodyReBatchView]()
    probe.awaitAssert(
      {
        val v = query(ref)
        assert(v.reBatchPhase == Completed && !v.driverHookActive)
        assert(v.targetItemsTotal == 25L && v.targetAmountMinorTotal == 7500L)
        assert(v.lineageReceiptId == Some("rcpt-auto-88"))
      },
      max = 2.seconds,
      interval = 25.millis
    )
    assert(exec.lockCount.get() == 1 && exec.lineageCount.get() == 1 && exec.materializeCount.get() == 1)
    testKit.stop(ref)
  }

  test(
    "lockSources SPI fault branches: drift, blank-reason fallback, zero-partial abort, sync throw, Future.failed (R-35)"
  ) {
    val probe = testKit.createTestProbe[CustodyReBatchView]()

    val cases: Vector[(String, ReBatchLockSourcesRequest => Future[ReBatchLockSourcesResult], String, Option[String])] =
      Vector(
        (
          "items-drift",
          r =>
            Future.successful(
              ReBatchLockSourcesResult.SourcesLocked(r.sourceItemsTotal - 1L, r.sourceAmountMinorTotal)
            ),
          CompensatingLocks,
          Some(CustodyReBatch.LockConservationMismatchReason)
        ),
        (
          "amount-drift",
          r =>
            Future.successful(
              ReBatchLockSourcesResult.SourcesLocked(r.sourceItemsTotal, r.sourceAmountMinorTotal + 1L)
            ),
          CompensatingLocks,
          Some(CustodyReBatch.LockConservationMismatchReason)
        ),
        (
          "blank-reason-partial",
          _ => Future.successful(ReBatchLockSourcesResult.SourceLockFailed(hasPartialLocks = true, "   ")),
          CompensatingLocks,
          Some(CustodyReBatch.DefaultLockFailureReason)
        ),
        (
          "explicit-reason-zero-partial",
          _ => Future.successful(ReBatchLockSourcesResult.SourceLockFailed(hasPartialLocks = false, "slot-absent")),
          Aborted,
          None
        ),
        (
          "sync-throw-no-msg",
          _ => throw new IllegalStateException(),
          CompensatingLocks,
          Some("rebatch-executor-failed:IllegalStateException")
        ),
        (
          "future-failed-with-msg",
          _ => Future.failed(new RuntimeException("lock-rpc-down")),
          CompensatingLocks,
          Some("lock-rpc-down")
        )
      )

    cases.foreach { case (label, fn, expectedPhase, expectedLockReason) =>
      val rbId = nextRbId()
      val ref = testKit.spawn(
        CustodyReBatch(rbId, makeSettings(), executor = new RecordingExecutor(onLock = fn), autoArmTimers = false)
      )
      val _ = expectRight(send(ref, initCmd(rbId)))
      probe.awaitAssert(
        {
          val v = query(ref)
          assert(v.reBatchPhase == expectedPhase, s"lockSources case '$label' phase mismatch: $v")
          assert(v.lockFailureReason == expectedLockReason, s"lockSources case '$label' reason mismatch: $v")
        },
        max = 2.seconds,
        interval = 25.millis
      )
      testKit.stop(ref)
    }
  }

  test(
    "commitLineage, materializeTargets & compensateLocks SPI fault branches: blank-reason, sync throw, Future.failed (R-35)"
  ) {
    val probe = testKit.createTestProbe[CustodyReBatchView]()

    // 1. commitLineage fault branches
    val lineageCases: Vector[(String, ReBatchCommitLineageRequest => Future[ReBatchCommitLineageResult], String)] =
      Vector(
        (
          "blank-receipt",
          _ => Future.successful(ReBatchCommitLineageResult.LineageCommitted("   ")),
          CustodyReBatch.InvalidLineageReceiptFaultReason
        ),
        (
          "blank-fault",
          _ => Future.successful(ReBatchCommitLineageResult.LineageFault("   ")),
          CustodyReBatch.DefaultLineageFaultReason
        ),
        (
          "explicit-fault",
          _ => Future.successful(ReBatchCommitLineageResult.LineageFault("lot-rejected")),
          "lot-rejected"
        ),
        ("sync-throw", _ => throw new IllegalStateException("lin-sync-boom"), "lin-sync-boom"),
        (
          "future-failed-null-msg",
          _ => Future.failed(new RuntimeException()),
          "rebatch-executor-failed:RuntimeException"
        )
      )
    lineageCases.foreach { case (label, fn, expectedReason) =>
      val rbId = nextRbId()
      val ref = testKit.spawn(
        CustodyReBatch(rbId, makeSettings(), executor = new RecordingExecutor(onLineage = fn), autoArmTimers = false)
      )
      val _ = expectRight(send(ref, initCmd(rbId)))
      val _ = expectRight(send(ref, r => RecordSourcesLockedCommand(rbId, 10L, 2000L, r)))
      probe.awaitAssert(
        {
          val v = query(ref)
          assert(
            v.reBatchPhase == CommittingLineage && v.verificationStatus == ReBatchVerificationStatusNames.VerificationRequired,
            s"$label: $v"
          )
          assert(v.faultDetail.map(_.reason) == Some(expectedReason), s"$label: $v")
        },
        max = 2.seconds,
        interval = 25.millis
      )
      testKit.stop(ref)
    }

    // 2. materializeTargets fault branches
    val matCases
        : Vector[(String, ReBatchMaterializeTargetsRequest => Future[ReBatchMaterializeTargetsResult], String)] =
      Vector(
        (
          "items-drift",
          r =>
            Future.successful(
              ReBatchMaterializeTargetsResult.TargetsMaterialized(r.sourceItemsTotal - 1L, r.sourceAmountMinorTotal)
            ),
          CustodyReBatch.MaterializeConservationFaultReason
        ),
        (
          "amount-drift",
          r =>
            Future.successful(
              ReBatchMaterializeTargetsResult.TargetsMaterialized(r.sourceItemsTotal, r.sourceAmountMinorTotal + 1L)
            ),
          CustodyReBatch.MaterializeConservationFaultReason
        ),
        (
          "blank-fault",
          _ => Future.successful(ReBatchMaterializeTargetsResult.MaterializeFault("   ")),
          CustodyReBatch.DefaultMaterializeFaultReason
        ),
        ("sync-throw", _ => throw new IllegalStateException("mat-sync-boom"), "mat-sync-boom"),
        ("future-failed", _ => Future.failed(new RuntimeException("mat-async-boom")), "mat-async-boom")
      )
    matCases.foreach { case (label, fn, expectedReason) =>
      val rbId = nextRbId()
      val ref = testKit.spawn(
        CustodyReBatch(
          rbId,
          makeSettings(),
          executor = new RecordingExecutor(onMaterialize = fn),
          autoArmTimers = false
        )
      )
      val _ = expectRight(send(ref, initCmd(rbId)))
      val _ = expectRight(send(ref, r => RecordSourcesLockedCommand(rbId, 10L, 2000L, r)))
      val _ = expectRight(send(ref, r => RecordLineageCommittedCommand(rbId, "rcpt-ok", r)))
      probe.awaitAssert(
        {
          val v = query(ref)
          assert(
            v.reBatchPhase == MaterializingTargets && v.verificationStatus == ReBatchVerificationStatusNames.VerificationRequired,
            s"$label: $v"
          )
          assert(v.faultDetail.map(_.reason) == Some(expectedReason), s"$label: $v")
        },
        max = 2.seconds,
        interval = 25.millis
      )
      testKit.stop(ref)
    }

    // 3. compensateLocks fault branches
    val compCases: Vector[(String, ReBatchCompensateLocksRequest => Future[ReBatchCompensateLocksResult], String)] =
      Vector(
        (
          "blank-fault",
          _ => Future.successful(ReBatchCompensateLocksResult.CompensationFault("   ")),
          CustodyReBatch.DefaultCompensationFaultReason
        ),
        ("sync-throw", _ => throw new IllegalStateException("comp-sync-boom"), "comp-sync-boom"),
        ("future-failed", _ => Future.failed(new RuntimeException("comp-async-boom")), "comp-async-boom")
      )
    compCases.foreach { case (label, fn, expectedReason) =>
      val rbId = nextRbId()
      val ref = testKit.spawn(
        CustodyReBatch(rbId, makeSettings(), executor = new RecordingExecutor(onCompensate = fn), autoArmTimers = false)
      )
      val _ = expectRight(send(ref, initCmd(rbId)))
      val _ = expectRight(send(ref, r => RecordSourceLockFailedCommand(rbId, hasPartialLocks = true, "lock-err", r)))
      probe.awaitAssert(
        {
          val v = query(ref)
          assert(
            v.reBatchPhase == CompensatingLocks && v.verificationStatus == ReBatchVerificationStatusNames.VerificationRequired,
            s"$label: $v"
          )
          assert(v.faultDetail.map(_.reason) == Some(expectedReason), s"$label: $v")
        },
        max = 2.seconds,
        interval = 25.millis
      )
      testKit.stop(ref)
    }
  }

  test(
    "causal stale-epoch ABA & early clock-skew re-arm for LockTimeoutTimerKey and CompensationRetryTimerKey (R-13, R-34)"
  ) {
    val probe = testKit.createTestProbe[CustodyReBatchView]()

    // 1. LockTimeoutTimerKey stale-epoch ABA: stale tick MUST NOT cancel live timer
    val rbLockAba = nextRbId()
    val clockLockAba = new AtomicLong(3100000L)
    val refLockAba = testKit.spawn(
      CustodyReBatch(
        rbLockAba,
        makeSettings(lockTimeout = 40.millis),
        clock = () => Instant.ofEpochMilli(clockLockAba.get()),
        autoArmTimers = true
      )
    )
    val _ = expectRight(send(refLockAba, initCmd(rbLockAba)))
    val cntLockAba = journalSize(rbLockAba)
    refLockAba ! LockAcquisitionTimeoutTick(expectedEpoch = 999L)
    refLockAba ! LockSourcesHookSettled(hookEpoch = 999L, ReBatchLockSourcesResult.SourcesLocked(10L, 2000L))
    assert(query(refLockAba).reBatchPhase == LockingSources && journalSize(rbLockAba) == cntLockAba)
    clockLockAba.addAndGet(100L)
    probe.awaitAssert(
      {
        val v = query(refLockAba)
        assert(v.reBatchPhase == CompensatingLocks)
        assert(v.lockFailureReason == Some(CustodyReBatch.LockAcquisitionTimeoutReason))
      },
      max = 2.seconds,
      interval = 20.millis
    )
    testKit.stop(refLockAba)

    // 2. LockTimeoutTimerKey early clock-skew re-arm: initial single-shot timer fires while nowMs < deadline and MUST re-arm
    val rbLockSkew = nextRbId()
    val clockLockSkew = new AtomicLong(3200000L)
    val refLockSkew = testKit.spawn(
      CustodyReBatch(
        rbLockSkew,
        makeSettings(lockTimeout = 35.millis),
        clock = () => Instant.ofEpochMilli(clockLockSkew.get()),
        autoArmTimers = true
      )
    )
    val _ = expectRight(send(refLockSkew, initCmd(rbLockSkew)))
    probe.expectNoMessage(100.millis)
    assert(query(refLockSkew).reBatchPhase == LockingSources)
    clockLockSkew.addAndGet(100L)
    probe.awaitAssert(
      {
        val v = query(refLockSkew)
        assert(v.reBatchPhase == CompensatingLocks)
        assert(v.lockFailureReason == Some(CustodyReBatch.LockAcquisitionTimeoutReason))
      },
      max = 2.seconds,
      interval = 20.millis
    )
    testKit.stop(refLockSkew)

    // 3. CompensationRetryTimerKey stale-epoch ABA: stale tick MUST NOT cancel live compensation retry timer
    val rbCompAba = nextRbId()
    val clockCompAba = new AtomicLong(3300000L)
    val abaCompCalls = new AtomicInteger(0)
    val execCompAba = new RecordingExecutor(onCompensate = _ => {
      val n = abaCompCalls.incrementAndGet()
      Future.successful(ReBatchCompensateLocksResult.LocksCompensated(allLocksReleased = n >= 2))
    })
    val refCompAba = testKit.spawn(
      CustodyReBatch(
        rbCompAba,
        makeSettings(compBackoff = 40.millis),
        executor = execCompAba,
        clock = () => Instant.ofEpochMilli(clockCompAba.get()),
        autoArmTimers = true
      )
    )
    val _ = expectRight(send(refCompAba, initCmd(rbCompAba)))
    val _ = expectRight(
      send(refCompAba, r => RecordSourceLockFailedCommand(rbCompAba, hasPartialLocks = true, "aba-comp", r))
    )
    val cntCompAba = journalSize(rbCompAba)
    refCompAba ! LockAcquisitionTimeoutTick(expectedEpoch = 1L)
    refCompAba ! CompensationRetryTimerTick(expectedEpoch = 999L, scheduledAtMillis = 3300000L)
    refCompAba ! CompensateLocksHookSettled(
      hookEpoch = 999L,
      ReBatchCompensateLocksResult.LocksCompensated(allLocksReleased = true)
    )
    assert(query(refCompAba).reBatchPhase == CompensatingLocks && journalSize(rbCompAba) == cntCompAba)
    clockCompAba.addAndGet(100L)
    probe.awaitAssert(
      {
        assert(abaCompCalls.get() >= 2)
        val v = query(refCompAba)
        assert(v.reBatchPhase == Aborted && !v.driverHookActive)
      },
      max = 2.seconds,
      interval = 20.millis
    )
    testKit.stop(refCompAba)

    // 4. CompensationRetryTimerKey early clock-skew re-arm: initial single-shot timer fires while nowMs < deadline and MUST re-arm
    val rbCompSkew = nextRbId()
    val clockCompSkew = new AtomicLong(3400000L)
    val skewCompCalls = new AtomicInteger(0)
    val execCompSkew = new RecordingExecutor(onCompensate = _ => {
      val n = skewCompCalls.incrementAndGet()
      Future.successful(ReBatchCompensateLocksResult.LocksCompensated(allLocksReleased = n >= 2))
    })
    val refCompSkew = testKit.spawn(
      CustodyReBatch(
        rbCompSkew,
        makeSettings(compBackoff = 35.millis),
        executor = execCompSkew,
        clock = () => Instant.ofEpochMilli(clockCompSkew.get()),
        autoArmTimers = true
      )
    )
    val _ = expectRight(send(refCompSkew, initCmd(rbCompSkew)))
    val _ = expectRight(
      send(refCompSkew, r => RecordSourceLockFailedCommand(rbCompSkew, hasPartialLocks = true, "skew-comp", r))
    )
    probe.expectNoMessage(100.millis)
    assert(skewCompCalls.get() == 1 && query(refCompSkew).reBatchPhase == CompensatingLocks)
    clockCompSkew.addAndGet(100L)
    probe.awaitAssert(
      {
        assert(skewCompCalls.get() >= 2)
        val v = query(refCompSkew)
        assert(v.reBatchPhase == Aborted && !v.driverHookActive)
      },
      max = 2.seconds,
      interval = 20.millis
    )
    testKit.stop(refCompSkew)
  }

  test(
    "hook-fencing probes for CommittingLineage, MaterializingTargets & CompensatingLocks plus safe timer arithmetic (R-34, R-35)"
  ) {
    // 1. CommittingLineage(Clear) wrong epoch + CommittingLineage(VerificationRequired) matching epoch
    val rbLin = nextRbId()
    val refLin = testKit.spawn(CustodyReBatch(rbLin, makeSettings(), autoArmTimers = false))
    val _ = expectRight(send(refLin, initCmd(rbLin))) // hookEpoch = 1
    val _ = expectRight(send(refLin, r => RecordSourcesLockedCommand(rbLin, 10L, 2000L, r))) // hookEpoch = 2
    val cntLinClear = journalSize(rbLin)
    refLin ! CommitLineageHookSettled(hookEpoch = 999L, ReBatchCommitLineageResult.LineageCommitted("wrong-epoch"))
    assert(query(refLin).reBatchPhase == CommittingLineage && journalSize(rbLin) == cntLinClear)

    val _ = expectRight(send(refLin, r => RecordReBatchFaultCommand(rbLin, "lin-fence-fault", r))) // hookEpoch = 3
    val cntLinVer = journalSize(rbLin)
    refLin ! CommitLineageHookSettled(hookEpoch = 3L, ReBatchCommitLineageResult.LineageCommitted("ver-req-ignored"))
    val vLinVer = query(refLin)
    assert(
      vLinVer.reBatchPhase == CommittingLineage &&
        vLinVer.verificationStatus == ReBatchVerificationStatusNames.VerificationRequired &&
        journalSize(rbLin) == cntLinVer
    )
    testKit.stop(refLin)

    // 2. MaterializingTargets(Clear) wrong epoch + MaterializingTargets(VerificationRequired) matching epoch
    val rbMat = nextRbId()
    val refMat = testKit.spawn(CustodyReBatch(rbMat, makeSettings(), autoArmTimers = false))
    val _ = expectRight(send(refMat, initCmd(rbMat))) // hookEpoch = 1
    val _ = expectRight(send(refMat, r => RecordSourcesLockedCommand(rbMat, 10L, 2000L, r))) // hookEpoch = 2
    val _ = expectRight(send(refMat, r => RecordLineageCommittedCommand(rbMat, "rcpt-fence", r))) // hookEpoch = 3
    val cntMatClear = journalSize(rbMat)
    refMat ! MaterializeTargetsHookSettled(
      hookEpoch = 999L,
      ReBatchMaterializeTargetsResult.TargetsMaterialized(10L, 2000L)
    )
    assert(query(refMat).reBatchPhase == MaterializingTargets && journalSize(rbMat) == cntMatClear)

    val _ = expectRight(send(refMat, r => RecordReBatchFaultCommand(rbMat, "mat-fence-fault", r))) // hookEpoch = 4
    val cntMatVer = journalSize(rbMat)
    refMat ! MaterializeTargetsHookSettled(
      hookEpoch = 4L,
      ReBatchMaterializeTargetsResult.TargetsMaterialized(10L, 2000L)
    )
    val vMatVer = query(refMat)
    assert(
      vMatVer.reBatchPhase == MaterializingTargets &&
        vMatVer.verificationStatus == ReBatchVerificationStatusNames.VerificationRequired &&
        journalSize(rbMat) == cntMatVer
    )
    testKit.stop(refMat)

    // 3. CompensatingLocks(VerificationRequired) ignores matching-epoch hook & cancels compensation timer
    val rbComp = nextRbId()
    val refComp = testKit.spawn(CustodyReBatch(rbComp, makeSettings(), autoArmTimers = true))
    val _ = expectRight(send(refComp, initCmd(rbComp))) // hookEpoch = 1
    val _ = expectRight(
      send(refComp, r => RecordSourceLockFailedCommand(rbComp, hasPartialLocks = true, "partial", r))
    ) // hookEpoch = 2
    val _ = expectRight(send(refComp, r => RecordReBatchFaultCommand(rbComp, "stuck-unlock", r))) // hookEpoch = 3
    val cntCompVer = journalSize(rbComp)
    refComp ! CompensationRetryTimerTick(expectedEpoch = 3L, scheduledAtMillis = 3000000L)
    refComp ! CompensateLocksHookSettled(
      hookEpoch = 3L,
      ReBatchCompensateLocksResult.LocksCompensated(allLocksReleased = true)
    )
    refComp ! CommitLineageHookSettled(hookEpoch = 3L, ReBatchCommitLineageResult.LineageCommitted("ignored"))
    refComp ! MaterializeTargetsHookSettled(
      hookEpoch = 3L,
      ReBatchMaterializeTargetsResult.TargetsMaterialized(10L, 2000L)
    )
    val vCompVer = query(refComp)
    assert(
      vCompVer.reBatchPhase == CompensatingLocks &&
        vCompVer.verificationStatus == ReBatchVerificationStatusNames.VerificationRequired &&
        journalSize(rbComp) == cntCompVer
    )
    testKit.stop(refComp)

    // 4. Pure timer arithmetic boundaries (single-source CustodyTimerMath)
    assert(CustodyTimerMath.safeDeadlineMillis(Long.MaxValue - 5L, 10L) == Long.MaxValue)
    assert(CustodyTimerMath.safeDeadlineMillis(1000L, 500L) == 1500L)
    assert(CustodyTimerMath.safeRemainingDelayMillis(1000L, 1500L, 900L, 500L) == 500L)
    assert(
      CustodyTimerMath.safeRemainingDelayMillis(Long.MaxValue - 10L, Long.MaxValue, Long.MaxValue - 10L, 100L) == 10L
    )
    assert(CustodyTimerMath.safeRemainingDelayMillis(1000L, 1500L, 1500L, 500L) == 1L)
    assert(CustodyTimerMath.safeRemainingDelayMillis(1000L, 1500L, 1200L, 500L) == 300L)
    assert(
      CustodyTimerMath.safeRemainingDelayMillis(1000L, 1000L + 10.days.toMillis, 1000L, 10.days.toMillis) ==
        CustodyTimerMath.MaxTimerDelayMillis
    )
  }
}

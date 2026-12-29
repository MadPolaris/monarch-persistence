package net.imadz.monarch.persistence.custody

import akka.actor.testkit.typed.scaladsl.ActorTestKit
import akka.actor.typed.ActorRef
import akka.persistence.testkit.scaladsl.{EventSourcedBehaviorTestKit, PersistenceTestKit}
import com.typesafe.config.ConfigFactory
import net.imadz.monarch.domain._
import net.imadz.monarch.persistence.controlplane.ControlActorContext
import net.imadz.monarch.persistence.custody.CustodyReBatchCommand._
import net.imadz.monarch.persistence.custody.CustodyReBatchPhaseNames._
import net.imadz.monarch.persistence.custody.CustodyReBatchRejectCodes._
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funsuite.AnyFunSuite

import java.time.Instant
import java.util.concurrent.atomic.{AtomicInteger, AtomicLong}
import scala.collection.mutable.ListBuffer
import scala.concurrent.Future
import scala.concurrent.duration._
import scala.util.Random

/** Comprehensive unit, lifecycle, single-field perturbation (`R-14`), settings anti-discard (`C-05`), callback,
  * `State.derived == View.derived` parity (`R-34`), and deterministic-seed stateful property (`R-17`) tests for
  * `CustodyReBatch`.
  */
final class CustodyReBatchSpec extends AnyFunSuite with BeforeAndAfterAll {

  private val testConfig =
    ConfigFactory
      .parseString("akka.actor.allow-java-serialization = off")
      .withFallback(EventSourcedBehaviorTestKit.config)
      .withFallback(ConfigFactory.load("custody-reference.conf"))

  private val testKit = ActorTestKit("CustodyReBatchSpec", testConfig)
  private val idSeq = new AtomicLong(1L)

  override protected def afterAll(): Unit = {
    testKit.shutdownTestKit()
    super.afterAll()
  }

  private val srcPool = CustodyPoolId("pool-src-spec-01")
  private val tgtPool = CustodyPoolId("pool-tgt-spec-02")
  private val wo1 = WorkOrderId("wo-spec-101")
  private val wo2 = WorkOrderId("wo-spec-202")
  private val lot1 = LotId("lot-spec-301")
  private val lot2 = LotId("lot-spec-402")
  private val opsActor = ControlActorContext("ops-spec-01", ControlPlaneRole.ControlOperator, "verified-rebatch-audit")
  private val adminActor =
    ControlActorContext("admin-spec-01", ControlPlaneRole.ControlAdmin, "admin-rebatch-audit")

  private def nextReBatchId(): ReBatchId = ReBatchId(s"rb-spec-${idSeq.getAndIncrement()}")

  private def defaultSettings(
      lockAcquisitionTimeout: FiniteDuration = 10.seconds,
      compensationRetryBackoff: FiniteDuration = 5.seconds,
      snapshotEvery: Int = 50,
      keepNSnapshots: Int = 2
  ): CustodyReBatchSettings =
    CustodyReBatchSettings
      .create(lockAcquisitionTimeout, compensationRetryBackoff, snapshotEvery, keepNSnapshots)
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

  private def expectReject(res: Either[RejectCode, CustodyReBatchView], code: String): Unit =
    assert(res == Left(CoreRejectCodes.harmless(code)))

  private def journalSize(rbId: ReBatchId): Int =
    PersistenceTestKit(testKit.system).persistedInStorage(CustodyReBatch.persistenceIdFor(rbId)).size

  private def srcSpec(
      idx: Int,
      wo: WorkOrderId = wo1,
      lot: LotId = lot1,
      items: Long = 10L,
      amt: Long = 25000L
  ): ReBatchSourceSpec =
    ReBatchSourceSpec(
      poolId = srcPool,
      slotId = CustodySlotId(s"slot-s-$idx"),
      entryId = CustodyEntryId(s"entry-s-$idx"),
      processBatchId = ProcessBatchId(s"pb-s-$idx"),
      workOrderId = wo,
      lotId = lot,
      itemCount = items,
      amountMinor = amt
    )

  private def tgtSpec(
      idx: Int,
      wo: WorkOrderId = wo1,
      lot: LotId = lot1,
      items: Long = 10L,
      amt: Long = 25000L
  ): ReBatchTargetSpec =
    ReBatchTargetSpec(
      targetPoolId = tgtPool,
      targetProcessBatchId = ProcessBatchId(s"pb-t-$idx"),
      workOrderId = wo,
      lotId = lot,
      itemCount = items,
      amountMinor = amt
    )

  test("CustodyReBatchSettings validates every parameter fail-closed with exact reject codes (C-05, R-35)") {
    assert(
      CustodyReBatchSettings.create(0.millis, 5.seconds, 50, 2) ==
        Left(CoreRejectCodes.harmless(s"$InvalidSettings:lockAcquisitionTimeout"))
    )
    assert(
      CustodyReBatchSettings.create(500.micros, 5.seconds, 50, 2) ==
        Left(CoreRejectCodes.harmless(s"$InvalidSettings:lockAcquisitionTimeout"))
    )
    assert(
      CustodyReBatchSettings.create(-1.millis, 5.seconds, 50, 2) ==
        Left(CoreRejectCodes.harmless(s"$InvalidSettings:lockAcquisitionTimeout"))
    )
    assert(
      CustodyReBatchSettings.create(1.milli, 0.millis, 50, 2) ==
        Left(CoreRejectCodes.harmless(s"$InvalidSettings:compensationRetryBackoff"))
    )
    assert(
      CustodyReBatchSettings.create(1.milli, 500.micros, 50, 2) ==
        Left(CoreRejectCodes.harmless(s"$InvalidSettings:compensationRetryBackoff"))
    )
    assert(
      CustodyReBatchSettings.create(1.milli, 1.milli, 0, 2) ==
        Left(CoreRejectCodes.harmless(s"$InvalidSettings:snapshotEvery"))
    )
    assert(
      CustodyReBatchSettings.create(1.milli, 1.milli, 1, 0) ==
        Left(CoreRejectCodes.harmless(s"$InvalidSettings:keepNSnapshots"))
    )
    val ok = CustodyReBatchSettings.create(1.milli, 1.milli, 1, 1)
    assert(ok == Right(defaultSettings(1.milli, 1.milli, 1, 1)))
  }

  test(
    "settings anti-discard: tightening lockAcquisitionTimeout and compensationRetryBackoff changes runtime behavior"
  ) {
    // 1. lockAcquisitionTimeout anti-discard
    val rbShort = nextReBatchId()
    val rbLong = nextReBatchId()
    val baseNow = 5000000L
    val clockShort = new AtomicLong(baseNow)
    val clockLong = new AtomicLong(baseNow)

    val refShort = testKit.spawn(
      CustodyReBatch(
        rbShort,
        defaultSettings(lockAcquisitionTimeout = 40.millis),
        clock = () => Instant.ofEpochMilli(clockShort.get()),
        autoArmTimers = true
      )
    )
    val refLong = testKit.spawn(
      CustodyReBatch(
        rbLong,
        defaultSettings(lockAcquisitionTimeout = 30.seconds),
        clock = () => Instant.ofEpochMilli(clockLong.get()),
        autoArmTimers = true
      )
    )

    val _ = expectRight(
      send(refShort, r => InitiateReBatchCommand(rbShort, wo1, lot1, Vector(srcSpec(1)), Vector(tgtSpec(1)), r))
    )
    val _ = expectRight(
      send(refLong, r => InitiateReBatchCommand(rbLong, wo1, lot1, Vector(srcSpec(1)), Vector(tgtSpec(1)), r))
    )

    clockShort.addAndGet(100L)
    clockLong.addAndGet(100L)
    val probe = testKit.createTestProbe[CustodyReBatchView]()
    probe.awaitAssert(
      {
        val vShort = query(refShort)
        assert(vShort.reBatchPhase == CompensatingLocks)
        assert(vShort.lockFailureReason == Some(CustodyReBatch.LockAcquisitionTimeoutReason))
      },
      max = 2.seconds,
      interval = 25.millis
    )
    assert(query(refLong).reBatchPhase == LockingSources)
    testKit.stop(refShort)
    testKit.stop(refLong)

    // 2. compensationRetryBackoff anti-discard
    val rbRetryFast = nextReBatchId()
    val rbRetrySlow = nextReBatchId()
    val fastCalls = new AtomicInteger(0)
    val slowCalls = new AtomicInteger(0)
    val fastClock = new AtomicLong(6000000L)
    val slowClock = new AtomicLong(6000000L)

    def retryExec(counter: AtomicInteger): ReBatchExecutor = new ReBatchExecutor {
      override def lockSources(request: ReBatchLockSourcesRequest): Future[ReBatchLockSourcesResult] =
        Future.successful(ReBatchLockSourcesResult.PendingExternalConfirmation)
      override def commitLineage(request: ReBatchCommitLineageRequest): Future[ReBatchCommitLineageResult] =
        Future.successful(ReBatchCommitLineageResult.PendingExternalConfirmation)
      override def materializeTargets(
          request: ReBatchMaterializeTargetsRequest
      ): Future[ReBatchMaterializeTargetsResult] =
        Future.successful(ReBatchMaterializeTargetsResult.PendingExternalConfirmation)
      override def compensateLocks(request: ReBatchCompensateLocksRequest): Future[ReBatchCompensateLocksResult] = {
        val n = counter.incrementAndGet()
        if (n >= 2) Future.successful(ReBatchCompensateLocksResult.LocksCompensated(allLocksReleased = true))
        else Future.successful(ReBatchCompensateLocksResult.LocksCompensated(allLocksReleased = false))
      }
    }

    val refFast = testKit.spawn(
      CustodyReBatch(
        rbRetryFast,
        defaultSettings(compensationRetryBackoff = 30.millis),
        executor = retryExec(fastCalls),
        clock = () => Instant.ofEpochMilli(fastClock.get()),
        autoArmTimers = true
      )
    )
    val refSlow = testKit.spawn(
      CustodyReBatch(
        rbRetrySlow,
        defaultSettings(compensationRetryBackoff = 30.seconds),
        executor = retryExec(slowCalls),
        clock = () => Instant.ofEpochMilli(slowClock.get()),
        autoArmTimers = true
      )
    )

    val _ = expectRight(
      send(refFast, r => InitiateReBatchCommand(rbRetryFast, wo1, lot1, Vector(srcSpec(1)), Vector(tgtSpec(1)), r))
    )
    val _ = expectRight(
      send(refFast, r => RecordSourceLockFailedCommand(rbRetryFast, hasPartialLocks = true, "partial-lock", r))
    )
    val _ = expectRight(
      send(refSlow, r => InitiateReBatchCommand(rbRetrySlow, wo1, lot1, Vector(srcSpec(1)), Vector(tgtSpec(1)), r))
    )
    val _ = expectRight(
      send(refSlow, r => RecordSourceLockFailedCommand(rbRetrySlow, hasPartialLocks = true, "partial-lock", r))
    )

    fastClock.addAndGet(100L)
    slowClock.addAndGet(100L)
    probe.awaitAssert(
      {
        assert(fastCalls.get() >= 2)
        assert(query(refFast).reBatchPhase == Aborted)
      },
      max = 2.seconds,
      interval = 25.millis
    )
    assert(slowCalls.get() == 1)
    assert(query(refSlow).reBatchPhase == CompensatingLocks)
    testKit.stop(refFast)
    testKit.stop(refSlow)
  }

  test("full multi-source to multi-target split/merge Saga lifecycle preserves exact dual conservation and callbacks") {
    val rbId = nextReBatchId()
    val clockMs = new AtomicLong(7000000L)
    val cbLog = ListBuffer.empty[String]
    val callbacks = CustodyReBatchCallbacks(
      onReBatchInitiated = e => cbLog += s"init:${e.sourceItemsTotal}:${e.sourceAmountMinorTotal}",
      onSourcesLocked = e => cbLog += s"locked:${e.lockedItemsTotal}:${e.lockedAmountMinorTotal}",
      onLineageCommitted = e => cbLog += s"lineage:${e.lineageReceiptId}",
      onCompensationStarted = e => cbLog += s"comp:${e.reason}",
      onVerificationRequired = e => cbLog += s"verify:${e.reason}",
      onReBatchTerminal = v => cbLog += s"term:${v.reBatchPhase}:${v.targetItemsTotal}:${v.targetAmountMinorTotal}"
    )

    val ref = testKit.spawn(
      CustodyReBatch(
        rbId,
        defaultSettings(),
        clock = () => Instant.ofEpochMilli(clockMs.get()),
        autoArmTimers = false,
        callbacks = callbacks
      )
    )

    val v0 = query(ref)
    assert(
      v0.reBatchPhase == Uninitialized && !v0.isTerminal && v0.itemsConserved && v0.amountConserved && !v0.lineageCommitted
    )

    val sources = Vector(srcSpec(1, items = 12L, amt = 30000L), srcSpec(2, items = 8L, amt = 20000L))
    val targets = Vector(
      tgtSpec(1, items = 7L, amt = 17500L),
      tgtSpec(2, items = 9L, amt = 22500L),
      tgtSpec(3, items = 4L, amt = 10000L)
    )

    clockMs.set(7000100L)
    val v1 = expectRight(send(ref, r => InitiateReBatchCommand(rbId, wo1, lot1, sources, targets, r)))
    assert(v1.reBatchPhase == LockingSources && v1.verificationStatus == ReBatchVerificationStatusNames.Clear)
    assert(v1.driverHookActive && v1.workOrderId == Some(wo1) && v1.lotId == Some(lot1))
    assert(v1.sourceItemsTotal == 20L && v1.sourceAmountMinorTotal == 50000L)
    assert(v1.targetItemsTotal == 0L && v1.targetAmountMinorTotal == 0L)
    assert(!v1.isTerminal && !v1.itemsConserved && !v1.amountConserved && !v1.lineageCommitted)

    clockMs.set(7000200L)
    val v2 = expectRight(send(ref, r => RecordSourcesLockedCommand(rbId, 20L, 50000L, r)))
    assert(v2.reBatchPhase == CommittingLineage && v2.driverHookActive && !v2.lineageCommitted)

    clockMs.set(7000300L)
    val v3 = expectRight(send(ref, r => RecordLineageCommittedCommand(rbId, "lin-rcpt-split-99", r)))
    assert(v3.reBatchPhase == MaterializingTargets && v3.driverHookActive && v3.lineageCommitted)
    assert(v3.lineageReceiptId == Some("lin-rcpt-split-99"))

    clockMs.set(7000400L)
    val v4 = expectRight(send(ref, r => RecordTargetsMaterializedCommand(rbId, 20L, 50000L, r)))
    assert(v4.reBatchPhase == Completed && !v4.driverHookActive && v4.isTerminal)
    assert(v4.targetItemsTotal == 20L && v4.targetAmountMinorTotal == 50000L)
    assert(v4.itemsConserved && v4.amountConserved && v4.lineageCommitted)
    assert(v4.terminalRecord == Some(ReBatchTerminalRecord.CompletedByMaterialization(7000400L)))

    // Idempotent duplicate RecordTargetsMaterialized on Completed persists 0 events and fires 0 callbacks
    val cntBeforeDup = journalSize(rbId)
    val v4Dup = expectRight(send(ref, r => RecordTargetsMaterializedCommand(rbId, 20L, 50000L, r)))
    assert(v4Dup == v4 && journalSize(rbId) == cntBeforeDup)

    // Drifting duplicate RecordTargetsMaterialized on Completed rejects fail-closed
    expectReject(send(ref, r => RecordTargetsMaterializedCommand(rbId, 19L, 50000L, r)), ItemConservationMismatch)
    expectReject(send(ref, r => RecordTargetsMaterializedCommand(rbId, 20L, 49999L, r)), AmountConservationMismatch)

    assert(
      cbLog.toVector == Vector(
        "init:20:50000",
        "locked:20:50000",
        "lineage:lin-rcpt-split-99",
        "term:Completed:20:50000"
      )
    )
    testKit.stop(ref)
  }

  test("InitiateReBatch single-field perturbation table & 64-bit Long overflow protection (R-14, R-34)") {
    val rbId = nextReBatchId()
    val ref = testKit.spawn(CustodyReBatch(rbId, defaultSettings(), autoArmTimers = false))
    val goodSrc = Vector(srcSpec(1, items = 10L, amt = 1000L))
    val goodTgt = Vector(tgtSpec(1, items = 10L, amt = 1000L))

    val cases: Vector[(String, InitiateReBatchCommand => InitiateReBatchCommand, String)] = Vector(
      ("blank-rebatch-id", _.copy(reBatchId = ReBatchId("   ")), InvalidId),
      ("mismatch-rebatch-id", _.copy(reBatchId = ReBatchId("rb-other")), InvalidId),
      ("blank-work-order-id", _.copy(workOrderId = WorkOrderId("  ")), InvalidId),
      ("blank-lot-id", _.copy(lotId = LotId("  ")), InvalidId),
      ("empty-sources", _.copy(sources = Vector.empty), EmptySources),
      ("empty-targets", _.copy(targets = Vector.empty), EmptyTargets),
      ("cross-wo-source", _.copy(sources = Vector(srcSpec(1, wo = wo2))), CrossWorkOrderForbidden),
      (
        "multi-src-cross-wo",
        _.copy(
          sources = Vector(
            srcSpec(1, items = 5L, amt = 500L),
            srcSpec(2, wo = wo2, items = 5L, amt = 500L)
          )
        ),
        CrossWorkOrderForbidden
      ),
      ("cross-wo-target", _.copy(targets = Vector(tgtSpec(1, wo = wo2))), CrossWorkOrderForbidden),
      (
        "multi-tgt-cross-wo",
        _.copy(
          targets = Vector(
            tgtSpec(1, items = 5L, amt = 500L),
            tgtSpec(2, wo = wo2, items = 5L, amt = 500L)
          )
        ),
        CrossWorkOrderForbidden
      ),
      ("lot-mutated-source", _.copy(sources = Vector(srcSpec(1, lot = lot2))), LotIdMutationForbidden),
      (
        "multi-src-lot-mutated",
        _.copy(
          sources = Vector(
            srcSpec(1, items = 5L, amt = 500L),
            srcSpec(2, lot = lot2, items = 5L, amt = 500L)
          )
        ),
        LotIdMutationForbidden
      ),
      ("lot-mutated-target", _.copy(targets = Vector(tgtSpec(1, lot = lot2))), LotIdMutationForbidden),
      (
        "multi-tgt-lot-mutated",
        _.copy(
          targets = Vector(
            tgtSpec(1, items = 5L, amt = 500L),
            tgtSpec(2, lot = lot2, items = 5L, amt = 500L)
          )
        ),
        LotIdMutationForbidden
      ),
      ("blank-src-pool", _.copy(sources = Vector(srcSpec(1).copy(poolId = CustodyPoolId(" ")))), InvalidId),
      (
        "multi-src-blank-pool",
        _.copy(
          sources = Vector(
            srcSpec(1, items = 5L, amt = 500L),
            srcSpec(2, items = 5L, amt = 500L).copy(poolId = CustodyPoolId(" "))
          )
        ),
        InvalidId
      ),
      ("blank-src-slot", _.copy(sources = Vector(srcSpec(1).copy(slotId = CustodySlotId(" ")))), InvalidId),
      ("blank-src-entry", _.copy(sources = Vector(srcSpec(1).copy(entryId = CustodyEntryId(" ")))), InvalidId),
      ("blank-src-pb", _.copy(sources = Vector(srcSpec(1).copy(processBatchId = ProcessBatchId(" ")))), InvalidId),
      ("blank-tgt-pool", _.copy(targets = Vector(tgtSpec(1).copy(targetPoolId = CustodyPoolId(" ")))), InvalidId),
      (
        "multi-tgt-blank-pool",
        _.copy(
          targets = Vector(
            tgtSpec(1, items = 5L, amt = 500L),
            tgtSpec(2, items = 5L, amt = 500L).copy(targetPoolId = CustodyPoolId(" "))
          )
        ),
        InvalidId
      ),
      (
        "blank-tgt-pb",
        _.copy(targets = Vector(tgtSpec(1).copy(targetProcessBatchId = ProcessBatchId(" ")))),
        InvalidId
      ),
      (
        "dup-src-entry-id",
        _.copy(
          sources = Vector(
            srcSpec(1, items = 5L, amt = 500L),
            srcSpec(2, items = 5L, amt = 500L).copy(entryId = CustodyEntryId("entry-s-1"))
          )
        ),
        InvalidId
      ),
      (
        "dup-src-pool-slot",
        _.copy(
          sources = Vector(
            srcSpec(1, items = 5L, amt = 500L),
            srcSpec(2, items = 5L, amt = 500L).copy(slotId = CustodySlotId("slot-s-1"))
          )
        ),
        InvalidId
      ),
      (
        "dup-src-pb",
        _.copy(
          sources = Vector(
            srcSpec(1, items = 5L, amt = 500L),
            srcSpec(2, items = 5L, amt = 500L).copy(processBatchId = ProcessBatchId("pb-s-1"))
          )
        ),
        InvalidId
      ),
      (
        "dup-tgt-pb",
        _.copy(
          targets = Vector(
            tgtSpec(1, items = 5L, amt = 500L),
            tgtSpec(2, items = 5L, amt = 500L).copy(targetProcessBatchId = ProcessBatchId("pb-t-1"))
          )
        ),
        InvalidId
      ),
      (
        "overlap-src-tgt-pb",
        _.copy(targets =
          Vector(tgtSpec(1, items = 10L, amt = 1000L).copy(targetProcessBatchId = ProcessBatchId("pb-s-1")))
        ),
        InvalidId
      ),
      ("zero-src-items", _.copy(sources = Vector(srcSpec(1, items = 0L, amt = 1000L))), EmptyProcessBatch),
      ("neg-src-items", _.copy(sources = Vector(srcSpec(1, items = -3L, amt = 1000L))), EmptyProcessBatch),
      ("neg-src-amount", _.copy(sources = Vector(srcSpec(1, items = 10L, amt = -1L))), NegativeAmount),
      ("zero-tgt-items", _.copy(targets = Vector(tgtSpec(1, items = 0L, amt = 1000L))), EmptyProcessBatch),
      ("neg-tgt-amount", _.copy(targets = Vector(tgtSpec(1, items = 10L, amt = -1L))), NegativeAmount),
      ("items-drift", _.copy(targets = Vector(tgtSpec(1, items = 9L, amt = 1000L))), ItemConservationMismatch),
      ("amount-drift", _.copy(targets = Vector(tgtSpec(1, items = 10L, amt = 999L))), AmountConservationMismatch),
      (
        "src-items-64bit-overflow",
        _.copy(
          sources = Vector(srcSpec(1, items = Long.MaxValue - 2L, amt = 100L), srcSpec(2, items = 10L, amt = 100L)),
          targets = Vector(tgtSpec(1, items = 10L, amt = 200L))
        ),
        ItemConservationMismatch
      ),
      (
        "src-amount-64bit-overflow",
        _.copy(
          sources = Vector(srcSpec(1, items = 5L, amt = Long.MaxValue - 2L), srcSpec(2, items = 5L, amt = 10L)),
          targets = Vector(tgtSpec(1, items = 10L, amt = 100L))
        ),
        AmountConservationMismatch
      ),
      (
        "tgt-items-64bit-overflow",
        _.copy(
          sources = Vector(srcSpec(1, items = Long.MaxValue, amt = 100L)),
          targets = Vector(tgtSpec(1, items = Long.MaxValue - 1L, amt = 50L), tgtSpec(2, items = 5L, amt = 50L))
        ),
        ItemConservationMismatch
      ),
      (
        "tgt-amount-64bit-overflow",
        _.copy(
          sources = Vector(srcSpec(1, items = 10L, amt = Long.MaxValue)),
          targets = Vector(tgtSpec(1, items = 5L, amt = Long.MaxValue - 1L), tgtSpec(2, items = 5L, amt = 5L))
        ),
        AmountConservationMismatch
      )
    )

    cases.foreach { case (label, mutate, expectedCode) =>
      val res = send(ref, r => mutate(InitiateReBatchCommand(rbId, wo1, lot1, goodSrc, goodTgt, r)))
      assert(res == Left(CoreRejectCodes.harmless(expectedCode)), s"Perturbation '$label' mismatch: $res")
    }
    // Unmasked (false, true) perturbation for `cmd.reBatchId.value.trim.nonEmpty && cmd.reBatchId == entityReBatchId`
    val blankEntityId = ReBatchId("   ")
    val blankProbe = testKit.createTestProbe[Either[RejectCode, CustodyReBatchView]]()
    val blankEntityRes = CustodyReBatchCommandLogic.decideProgression(
      blankEntityId,
      CustodyReBatchState.empty(blankEntityId),
      InitiateReBatchCommand(blankEntityId, wo1, lot1, goodSrc, goodTgt, blankProbe.ref),
      1000L
    )
    assert(blankEntityRes == Left(CoreRejectCodes.harmless(InvalidId)))
    assert(journalSize(rbId) == 0)
    assert(query(ref).reBatchPhase == Uninitialized)

    // Exact Long.MaxValue multi-element sum boundary MUST succeed without false overflow rejection (R-34)
    val maxSources = Vector(
      srcSpec(1, items = Long.MaxValue - 10L, amt = Long.MaxValue - 100L),
      srcSpec(2, items = 10L, amt = 100L)
    )
    val maxTargets = Vector(
      tgtSpec(1, items = Long.MaxValue - 25L, amt = Long.MaxValue - 250L),
      tgtSpec(2, items = 25L, amt = 250L)
    )
    val maxView = expectRight(send(ref, r => InitiateReBatchCommand(rbId, wo1, lot1, maxSources, maxTargets, r)))
    assert(
      maxView.reBatchPhase == LockingSources &&
        maxView.sourceItemsTotal == Long.MaxValue &&
        maxView.sourceAmountMinorTotal == Long.MaxValue &&
        maxView.targetItemsTotal == 0L &&
        maxView.targetAmountMinorTotal == 0L &&
        maxView.sources == maxSources &&
        maxView.targets == maxTargets
    )
    testKit.stop(ref)
  }

  test("partial lock failure -> CompensatingLocks -> Aborted & zero-lock direct Aborted fire exact callbacks") {
    // 1. Partial lock compensation path
    val rbComp = nextReBatchId()
    val clockComp = new AtomicLong(7100000L)
    val logComp = ListBuffer.empty[String]
    val refComp = testKit.spawn(
      CustodyReBatch(
        rbComp,
        defaultSettings(),
        clock = () => Instant.ofEpochMilli(clockComp.get()),
        autoArmTimers = false,
        callbacks = CustodyReBatchCallbacks(
          onCompensationStarted = e => logComp += s"comp:${e.reason}",
          onReBatchTerminal = v => logComp += s"term:${v.reBatchPhase}"
        )
      )
    )
    val _ = expectRight(
      send(refComp, r => InitiateReBatchCommand(rbComp, wo1, lot1, Vector(srcSpec(1)), Vector(tgtSpec(1)), r))
    )
    clockComp.set(7100100L)
    val vComp =
      expectRight(send(refComp, r => RecordSourceLockFailedCommand(rbComp, hasPartialLocks = true, "slot-2-busy", r)))
    assert(
      vComp.reBatchPhase == CompensatingLocks && vComp.driverHookActive && vComp.lockFailureReason == Some(
        "slot-2-busy"
      )
    )

    expectReject(
      send(refComp, r => RecordLocksCompensatedCommand(rbComp, allLocksReleased = false, r)),
      CompensationIncomplete
    )
    clockComp.set(7100200L)
    val vAborted = expectRight(send(refComp, r => RecordLocksCompensatedCommand(rbComp, allLocksReleased = true, r)))
    assert(vAborted.reBatchPhase == Aborted && !vAborted.driverHookActive && vAborted.isTerminal)
    assert(vAborted.terminalRecord == Some(ReBatchTerminalRecord.AbortedAfterCompensation("slot-2-busy", 7100200L)))

    val cntAfterAbort = journalSize(rbComp)
    val vAbortedDup =
      expectRight(send(refComp, r => RecordLocksCompensatedCommand(rbComp, allLocksReleased = false, r)))
    assert(vAbortedDup == vAborted && journalSize(rbComp) == cntAfterAbort)
    assert(logComp.toVector == Vector("comp:slot-2-busy", "term:Aborted"))
    testKit.stop(refComp)

    // 2. Zero partial locks direct Aborted path
    val rbDirect = nextReBatchId()
    val clockDirect = new AtomicLong(7200000L)
    val logDirect = ListBuffer.empty[String]
    val refDirect = testKit.spawn(
      CustodyReBatch(
        rbDirect,
        defaultSettings(),
        clock = () => Instant.ofEpochMilli(clockDirect.get()),
        autoArmTimers = false,
        callbacks = CustodyReBatchCallbacks(
          onCompensationStarted = e => logDirect += s"comp:${e.reason}",
          onReBatchTerminal = v => logDirect += s"term:${v.reBatchPhase}"
        )
      )
    )
    val _ = expectRight(
      send(refDirect, r => InitiateReBatchCommand(rbDirect, wo1, lot1, Vector(srcSpec(1)), Vector(tgtSpec(1)), r))
    )
    clockDirect.set(7200100L)
    val vDir = expectRight(
      send(refDirect, r => RecordSourceLockFailedCommand(rbDirect, hasPartialLocks = false, "slot-1-missing", r))
    )
    assert(vDir.reBatchPhase == Aborted && !vDir.driverHookActive && vDir.isTerminal)
    assert(vDir.terminalRecord == Some(ReBatchTerminalRecord.AbortedOnLockFailure("slot-1-missing", 7200100L)))
    assert(logDirect.toVector == Vector("term:Aborted"))
    testKit.stop(refDirect)
  }

  test("ResolveReBatchVerification single-field perturbation table across all 3 verifiable phases (R-14)") {
    // CommittingLineage -> VerificationRequired -> ConfirmedCompleted (ControlAdmin)
    val rbLin = nextReBatchId()
    val clockLin = new AtomicLong(7300000L)
    val verLog = ListBuffer.empty[String]
    val refLin = testKit.spawn(
      CustodyReBatch(
        rbLin,
        defaultSettings(),
        clock = () => Instant.ofEpochMilli(clockLin.get()),
        autoArmTimers = false,
        callbacks = CustodyReBatchCallbacks(
          onVerificationRequired = e => verLog += s"ver:${e.reason}",
          onReBatchTerminal = v => verLog += s"term:${v.reBatchPhase}"
        )
      )
    )
    val _ = expectRight(
      send(
        refLin,
        r =>
          InitiateReBatchCommand(
            rbLin,
            wo1,
            lot1,
            Vector(srcSpec(1, items = 15L, amt = 4500L)),
            Vector(tgtSpec(1, items = 15L, amt = 4500L)),
            r
          )
      )
    )
    clockLin.set(7300100L)
    val _ = expectRight(send(refLin, r => RecordSourcesLockedCommand(rbLin, 15L, 4500L, r)))

    // Not yet in verification
    expectReject(
      send(
        refLin,
        r =>
          ResolveReBatchVerificationCommand(
            rbLin,
            opsActor,
            ReBatchVerificationResolution.ConfirmedCompleted,
            15L,
            4500L,
            r
          )
      ),
      NotInVerification
    )
    // Enter sticky VerificationRequired + idempotent second fault
    clockLin.set(7300200L)
    val vFault = expectRight(send(refLin, r => RecordReBatchFaultCommand(rbLin, "lot-rpc-timeout", r)))
    assert(vFault.verificationStatus == ReBatchVerificationStatusNames.VerificationRequired && !vFault.driverHookActive)
    assert(vFault.faultDetail == Some(ReBatchFaultDetail("lot-rpc-timeout", 7300200L)))
    val cntAfterFault = journalSize(rbLin)
    val vFaultDup = expectRight(send(refLin, r => RecordReBatchFaultCommand(rbLin, "ignored-second-fault", r)))
    assert(vFaultDup == vFault && journalSize(rbLin) == cntAfterFault)

    // Perturbation table on ResolveReBatchVerification
    val badRole = ControlActorContext("mon-1", ControlPlaneRole.MonitorReadOnly, "read-only-reason")
    val blankOp = ControlActorContext("   ", ControlPlaneRole.ControlOperator, "valid-reason")
    val blankReason = ControlActorContext("ops-1", ControlPlaneRole.ControlOperator, "   ")
    expectReject(
      send(
        refLin,
        r =>
          ResolveReBatchVerificationCommand(
            ReBatchId("rb-wrong"),
            opsActor,
            ReBatchVerificationResolution.ConfirmedCompleted,
            15L,
            4500L,
            r
          )
      ),
      IdMismatch
    )
    expectReject(
      send(
        refLin,
        r =>
          ResolveReBatchVerificationCommand(
            rbLin,
            badRole,
            ReBatchVerificationResolution.ConfirmedCompleted,
            15L,
            4500L,
            r
          )
      ),
      ControlPermissionDenied
    )
    expectReject(
      send(
        refLin,
        r =>
          ResolveReBatchVerificationCommand(
            rbLin,
            blankOp,
            ReBatchVerificationResolution.ConfirmedCompleted,
            15L,
            4500L,
            r
          )
      ),
      ControlAuditRequired
    )
    expectReject(
      send(
        refLin,
        r =>
          ResolveReBatchVerificationCommand(
            rbLin,
            blankReason,
            ReBatchVerificationResolution.ConfirmedCompleted,
            15L,
            4500L,
            r
          )
      ),
      ControlAuditRequired
    )
    expectReject(
      send(
        refLin,
        r =>
          ResolveReBatchVerificationCommand(
            rbLin,
            opsActor,
            ReBatchVerificationResolution.ConfirmedCompleted,
            14L,
            4500L,
            r
          )
      ),
      ItemConservationMismatch
    )
    expectReject(
      send(
        refLin,
        r =>
          ResolveReBatchVerificationCommand(
            rbLin,
            opsActor,
            ReBatchVerificationResolution.ConfirmedCompleted,
            15L,
            4499L,
            r
          )
      ),
      AmountConservationMismatch
    )

    clockLin.set(7300300L)
    val vDone = expectRight(
      send(
        refLin,
        r =>
          ResolveReBatchVerificationCommand(
            rbLin,
            adminActor,
            ReBatchVerificationResolution.ConfirmedCompleted,
            15L,
            4500L,
            r
          )
      )
    )
    assert(vDone.reBatchPhase == Completed && vDone.verificationStatus == ReBatchVerificationStatusNames.Clear)
    assert(vDone.itemsConserved && vDone.amountConserved && vDone.lineageCommitted && vDone.isTerminal)
    assert(vDone.lineageReceiptId.isEmpty)
    assert(
      vDone.terminalRecord == Some(
        ReBatchTerminalRecord.ResolvedByVerification(
          adminActor.operatorId,
          adminActor.reason,
          ReBatchVerificationResolution.ConfirmedCompleted,
          7300300L
        )
      )
    )
    assert(verLog.toVector == Vector("ver:lot-rpc-timeout", "term:Completed"))
    testKit.stop(refLin)

    // CompensatingLocks -> VerificationRequired -> rejects ConfirmedCompleted, accepts ConfirmedAborted
    val rbComp = nextReBatchId()
    val clockCompVer = new AtomicLong(7400000L)
    val refComp = testKit.spawn(
      CustodyReBatch(
        rbComp,
        defaultSettings(),
        clock = () => Instant.ofEpochMilli(clockCompVer.get()),
        autoArmTimers = false
      )
    )
    val _ = expectRight(
      send(
        refComp,
        r =>
          InitiateReBatchCommand(
            rbComp,
            wo1,
            lot1,
            Vector(srcSpec(1, items = 11L, amt = 3300L)),
            Vector(tgtSpec(1, items = 11L, amt = 3300L)),
            r
          )
      )
    )
    clockCompVer.set(7400100L)
    val _ =
      expectRight(send(refComp, r => RecordSourceLockFailedCommand(rbComp, hasPartialLocks = true, "lock-err", r)))
    clockCompVer.set(7400200L)
    val _ = expectRight(send(refComp, r => RecordReBatchFaultCommand(rbComp, "unlock-rpc-timeout", r)))
    expectReject(
      send(
        refComp,
        r =>
          ResolveReBatchVerificationCommand(
            rbComp,
            opsActor,
            ReBatchVerificationResolution.ConfirmedCompleted,
            11L,
            3300L,
            r
          )
      ),
      CannotCompleteFromCompensation
    )
    clockCompVer.set(7400300L)
    val vAborted = expectRight(
      send(
        refComp,
        r =>
          ResolveReBatchVerificationCommand(
            rbComp,
            opsActor,
            ReBatchVerificationResolution.ConfirmedAborted,
            999L,
            999L,
            r
          )
      )
    )
    assert(vAborted.reBatchPhase == Aborted && vAborted.targetItemsTotal == 0L && vAborted.targetAmountMinorTotal == 0L)
    assert(vAborted.lockFailureReason == Some("lock-err") && vAborted.isTerminal)
    assert(
      vAborted.terminalRecord == Some(
        ReBatchTerminalRecord.ResolvedByVerification(
          opsActor.operatorId,
          opsActor.reason,
          ReBatchVerificationResolution.ConfirmedAborted,
          7400300L
        )
      )
    )
    testKit.stop(refComp)

    // MaterializingTargets -> VerificationRequired -> ConfirmedAborted preserves lineageReceiptId
    val rbMat = nextReBatchId()
    val clockMatVer = new AtomicLong(7500000L)
    val refMat = testKit.spawn(
      CustodyReBatch(
        rbMat,
        defaultSettings(),
        clock = () => Instant.ofEpochMilli(clockMatVer.get()),
        autoArmTimers = false
      )
    )
    val _ = expectRight(
      send(
        refMat,
        r =>
          InitiateReBatchCommand(
            rbMat,
            wo1,
            lot1,
            Vector(srcSpec(1, items = 7L, amt = 2100L)),
            Vector(tgtSpec(1, items = 7L, amt = 2100L)),
            r
          )
      )
    )
    clockMatVer.set(7500100L)
    val _ = expectRight(send(refMat, r => RecordSourcesLockedCommand(rbMat, 7L, 2100L, r)))
    clockMatVer.set(7500200L)
    val _ = expectRight(send(refMat, r => RecordLineageCommittedCommand(rbMat, "lin-rcpt-mat-ab", r)))
    clockMatVer.set(7500300L)
    val _ = expectRight(send(refMat, r => RecordReBatchFaultCommand(rbMat, "pool-write-timeout", r)))
    clockMatVer.set(7500400L)
    val vMatAborted = expectRight(
      send(
        refMat,
        r =>
          ResolveReBatchVerificationCommand(rbMat, opsActor, ReBatchVerificationResolution.ConfirmedAborted, 0L, 0L, r)
      )
    )
    assert(vMatAborted.reBatchPhase == Aborted && vMatAborted.lineageReceiptId == Some("lin-rcpt-mat-ab"))
    assert(vMatAborted.targetItemsTotal == 0L && vMatAborted.targetAmountMinorTotal == 0L)
    assert(
      vMatAborted.terminalRecord == Some(
        ReBatchTerminalRecord.ResolvedByVerification(
          opsActor.operatorId,
          opsActor.reason,
          ReBatchVerificationResolution.ConfirmedAborted,
          7500400L
        )
      )
    )
    testKit.stop(refMat)
  }

  test("State.derived == View.derived parity holds across ALL 7 phases and verification states (R-34)") {
    val rbId = ReBatchId("rb-parity-01")
    val info = ReBatchPlanInfo(
      reBatchId = rbId,
      workOrderId = wo1,
      lotId = lot1,
      sources = Vector(srcSpec(1, items = 12L, amt = 3400L)),
      targets = Vector(tgtSpec(1, items = 12L, amt = 3400L)),
      sourceItemsTotal = 12L,
      sourceAmountMinorTotal = 3400L,
      initiatedAtMillis = 1000L
    )
    val fault = ReBatchVerificationState.VerificationRequired(ReBatchFaultDetail("fault-parity", 1500L))
    val allStates: Vector[(CustodyReBatchState, Boolean)] = Vector(
      (CustodyReBatchState.Uninitialized(rbId), false),
      (CustodyReBatchState.LockingSources(info, 1100L), true),
      (CustodyReBatchState.CommittingLineage(info, ReBatchVerificationState.Clear, 1200L), true),
      (CustodyReBatchState.CommittingLineage(info, fault, 1250L), false),
      (CustodyReBatchState.MaterializingTargets(info, "rcpt-1", ReBatchVerificationState.Clear, 1300L), true),
      (CustodyReBatchState.MaterializingTargets(info, "rcpt-1", fault, 1350L), false),
      (CustodyReBatchState.CompensatingLocks(info, "lock-err", ReBatchVerificationState.Clear, 1400L), true),
      (CustodyReBatchState.CompensatingLocks(info, "lock-err", fault, 1450L), false),
      (
        CustodyReBatchState.Completed(
          info,
          Some("rcpt-1"),
          12L,
          3400L,
          ReBatchTerminalRecord.CompletedByMaterialization(1600L),
          1600L
        ),
        false
      ),
      (
        CustodyReBatchState.Aborted(
          info,
          None,
          None,
          ReBatchTerminalRecord.AbortedOnLockFailure("no-lock", 1700L),
          1700L
        ),
        false
      )
    )
    allStates.foreach { case (st, allowsDriverHook) =>
      Vector(false, true).foreach { hook =>
        val v = st.toView(hook)
        assert(v.isTerminal == st.isTerminal, s"isTerminal parity failed on $st")
        assert(v.itemsConserved == st.itemsConserved, s"itemsConserved parity failed on $st")
        assert(v.amountConserved == st.amountConserved, s"amountConserved parity failed on $st")
        assert(v.lineageCommitted == st.lineageCommitted, s"lineageCommitted parity failed on $st")
        assert(
          v.driverHookActive == (allowsDriverHook && hook),
          s"driverHookActive parity failed on $st (hook=$hook)"
        )
      }
    }
    assert(
      ReBatchVerificationResolution.fromName("ConfirmedCompleted") == Some(
        ReBatchVerificationResolution.ConfirmedCompleted
      )
    )
    assert(
      ReBatchVerificationResolution.fromName("ConfirmedAborted") == Some(ReBatchVerificationResolution.ConfirmedAborted)
    )
    assert(ReBatchVerificationResolution.fromName("Unknown") == None)
  }

  test("deterministic-seed stateful axiom property preserves AX-RB-CONSERVATION across 400 randomized steps (R-17)") {
    val rng = new Random(20261229L)
    (1 to 25).foreach { runIdx =>
      val rbId = ReBatchId(s"rb-prop-$runIdx")
      var state: CustodyReBatchState = CustodyReBatchState.empty(rbId)
      val items = rng.nextInt(500).toLong + 1L
      val amt = rng.nextInt(100000).toLong
      val sources = Vector(srcSpec(runIdx, items = items, amt = amt))
      val targets = Vector(tgtSpec(runIdx, items = items, amt = amt))

      def assertAxioms(st: CustodyReBatchState): Unit = {
        assert(st.sourceItemsTotal >= 0L && st.targetItemsTotal >= 0L)
        assert(st.sourceAmountMinorTotal >= 0L && st.targetAmountMinorTotal >= 0L)
        if (st.reBatchPhaseName == Uninitialized) {
          assert(st.sourceItemsTotal == 0L && st.targetItemsTotal == 0L)
          assert(st.sourceAmountMinorTotal == 0L && st.targetAmountMinorTotal == 0L)
        } else {
          assert(st.sourceItemsTotal >= 1L)
        }
        if (st.reBatchPhaseName == Completed) {
          assert(st.sourceItemsTotal == st.targetItemsTotal && st.sourceAmountMinorTotal == st.targetAmountMinorTotal)
          assert(st.itemsConserved && st.amountConserved && st.isTerminal && st.lineageCommitted)
        } else {
          assert(st.targetItemsTotal == 0L && st.targetAmountMinorTotal == 0L)
        }
        val v = st.toView(driverHookActive = true)
        assert(v.isTerminal == st.isTerminal && v.itemsConserved == st.itemsConserved)
        assert(v.amountConserved == st.amountConserved && v.lineageCommitted == st.lineageCommitted)
      }

      val dummyProbe = testKit.createTestProbe[Either[RejectCode, CustodyReBatchView]]()
      assertAxioms(state)
      (1 to 16).foreach { step =>
        val nowMs = 8000000L + step.toLong * 100L
        val decision = rng.nextInt(8) match {
          case 0 =>
            CustodyReBatchCommandLogic.decideProgression(
              rbId,
              state,
              InitiateReBatchCommand(rbId, wo1, lot1, sources, targets, dummyProbe.ref),
              nowMs
            )
          case 1 =>
            CustodyReBatchCommandLogic.decideProgression(
              rbId,
              state,
              RecordSourcesLockedCommand(rbId, items, amt, dummyProbe.ref),
              nowMs
            )
          case 2 =>
            CustodyReBatchCommandLogic.decideFaultOrComp(
              rbId,
              state,
              RecordSourceLockFailedCommand(
                rbId,
                hasPartialLocks = rng.nextBoolean(),
                "prop-lock-fail",
                dummyProbe.ref
              ),
              nowMs
            )
          case 3 =>
            CustodyReBatchCommandLogic.decideProgression(
              rbId,
              state,
              RecordLineageCommittedCommand(rbId, s"lin-$runIdx-$step", dummyProbe.ref),
              nowMs
            )
          case 4 =>
            CustodyReBatchCommandLogic.decideProgression(
              rbId,
              state,
              RecordTargetsMaterializedCommand(rbId, items, amt, dummyProbe.ref),
              nowMs
            )
          case 5 =>
            CustodyReBatchCommandLogic.decideFaultOrComp(
              rbId,
              state,
              RecordLocksCompensatedCommand(rbId, allLocksReleased = rng.nextBoolean(), dummyProbe.ref),
              nowMs
            )
          case 6 =>
            CustodyReBatchCommandLogic.decideFaultOrComp(
              rbId,
              state,
              RecordReBatchFaultCommand(rbId, s"prop-fault-$step", dummyProbe.ref),
              nowMs
            )
          case _ =>
            val res =
              if (rng.nextBoolean()) ReBatchVerificationResolution.ConfirmedCompleted
              else ReBatchVerificationResolution.ConfirmedAborted
            CustodyReBatchCommandLogic.decideFaultOrComp(
              rbId,
              state,
              ResolveReBatchVerificationCommand(rbId, opsActor, res, items, amt, dummyProbe.ref),
              nowMs
            )
        }
        decision match {
          case Right(ReBatchDecision.Emit(ev, _)) => state = state.applyEvent(ev)
          case Right(ReBatchDecision.NoOp) | Left(_) => ()
        }
        assertAxioms(state)
      }
    }
  }
}

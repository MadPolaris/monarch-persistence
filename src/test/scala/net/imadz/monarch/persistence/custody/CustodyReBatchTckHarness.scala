package net.imadz.monarch.persistence.custody

import akka.actor.testkit.typed.scaladsl.ActorTestKit
import akka.actor.typed.ActorRef
import akka.persistence.testkit.scaladsl.{EventSourcedBehaviorTestKit, PersistenceTestKit}
import com.typesafe.config.ConfigFactory
import net.imadz.monarch.domain._
import net.imadz.monarch.persistence.controlplane.ControlActorContext
import net.imadz.monarch.persistence.custody.CustodyReBatchCommand._

import java.time.Instant
import java.util.concurrent.atomic.AtomicLong
import scala.concurrent.duration._

/** Shared live-actor harness wiring ALL 9 locked Wave 2b4 `CustodyReBatch` Contract TCKs to the real `CustodyReBatch`
  * EventSourcedBehavior (zero mocks, zero snapshot shortcuts, R-31 `PersistenceTestKit` journal deltas, zero
  * placeholder strings per R-34).
  */
private[custody] object CustodyReBatchTckHarness {

  final case class ReBatchSeed(
      reBatchPhase: String,
      verificationStatus: String,
      driverHookActive: Boolean,
      sourceItemsTotal: Long,
      sourceAmountMinorTotal: Long,
      targetItemsTotal: Long,
      targetAmountMinorTotal: Long
  )

  final case class SeededReBatch(
      reBatchId: ReBatchId,
      workOrderId: WorkOrderId,
      lotId: LotId,
      ref: ActorRef[CustodyReBatchCommand],
      clockMs: AtomicLong,
      settings: CustodyReBatchSettings
  )

  val SourcePool: CustodyPoolId = CustodyPoolId("pool-src-rebatch-01")
  val TargetPool: CustodyPoolId = CustodyPoolId("pool-tgt-rebatch-02")

  private val idCounter = new AtomicLong(1L)

  private val TestConfig =
    ConfigFactory
      .parseString("akka.actor.allow-java-serialization = off")
      .withFallback(EventSourcedBehaviorTestKit.config)
      .withFallback(ConfigFactory.load("custody-reference.conf"))

  def newTestKit(name: String): ActorTestKit = ActorTestKit(name, TestConfig)

  def makeSettings(): CustodyReBatchSettings =
    CustodyReBatchSettings
      .create(
        lockAcquisitionTimeout = 30.seconds,
        compensationRetryBackoff = 5.seconds,
        snapshotEvery = 200,
        keepNSnapshots = 2
      )
      .fold(e => throw new IllegalStateException(e.toString), identity)

  def actorFor(authorized: Boolean, operatorPresent: Boolean, reasonPresent: Boolean): ControlActorContext =
    ControlActorContext(
      operatorId = if (operatorPresent) "ops-rebatch-tck-01" else "   ",
      role = if (authorized) ControlPlaneRole.ControlOperator else ControlPlaneRole.MonitorReadOnly,
      reason = if (reasonPresent) "rebatch-tck-audit-reason" else "   "
    )

  def sendView(
      testKit: ActorTestKit,
      ref: ActorRef[CustodyReBatchCommand],
      build: ActorRef[Either[RejectCode, CustodyReBatchView]] => CustodyReBatchCommand
  ): Either[RejectCode, CustodyReBatchView] = {
    val probe = testKit.createTestProbe[Either[RejectCode, CustodyReBatchView]]()
    ref ! build(probe.ref)
    probe.receiveMessage()
  }

  def queryView(testKit: ActorTestKit, ref: ActorRef[CustodyReBatchCommand]): CustodyReBatchView = {
    val probe = testKit.createTestProbe[CustodyReBatchView]()
    ref ! GetReBatchSnapshot(probe.ref)
    probe.receiveMessage()
  }

  def persistedCount(testKit: ActorTestKit, reBatchId: ReBatchId): Int =
    PersistenceTestKit(testKit.system).persistedInStorage(CustodyReBatch.persistenceIdFor(reBatchId)).size

  def persistedDeltaNames(testKit: ActorTestKit, reBatchId: ReBatchId, beforeCount: Int): Vector[String] =
    PersistenceTestKit(testKit.system)
      .persistedInStorage(CustodyReBatch.persistenceIdFor(reBatchId))
      .toVector
      .drop(beforeCount)
      .map(_.getClass.getSimpleName)

  def buildSourceSpec(
      seq: Long,
      woId: WorkOrderId,
      lotId: LotId,
      itemCount: Long,
      amountMinor: Long
  ): ReBatchSourceSpec =
    ReBatchSourceSpec(
      poolId = SourcePool,
      slotId = CustodySlotId(s"slot-src-rb-$seq"),
      entryId = CustodyEntryId(s"entry-src-rb-$seq"),
      processBatchId = ProcessBatchId(s"pb-src-rb-$seq"),
      workOrderId = woId,
      lotId = lotId,
      itemCount = itemCount,
      amountMinor = amountMinor
    )

  def buildTargetSpec(
      seq: Long,
      woId: WorkOrderId,
      lotId: LotId,
      itemCount: Long,
      amountMinor: Long
  ): ReBatchTargetSpec =
    ReBatchTargetSpec(
      targetPoolId = TargetPool,
      targetProcessBatchId = ProcessBatchId(s"pb-tgt-rb-$seq"),
      workOrderId = woId,
      lotId = lotId,
      itemCount = itemCount,
      amountMinor = amountMinor
    )

  def seedReBatch(testKit: ActorTestKit, s: ReBatchSeed): SeededReBatch = {
    val seq = idCounter.getAndIncrement()
    val reBatchId = ReBatchId(s"rb-tck-$seq")
    val woId = WorkOrderId(s"wo-rb-tck-$seq")
    val lotId = LotId(s"lot-rb-tck-$seq")
    val clockMs = new AtomicLong(2000000L)
    val settings = makeSettings()
    var ref = spawnActor(testKit, reBatchId, settings, clockMs, autoArmDriverOnRecovery = false)

    def mustRight(res: Either[RejectCode, CustodyReBatchView], step: String): CustodyReBatchView =
      res.fold(e => throw new IllegalStateException(s"Seed step '$step' failed: $e"), identity)

    def doInitiate(): Unit = {
      val src = buildSourceSpec(seq, woId, lotId, s.sourceItemsTotal, s.sourceAmountMinorTotal)
      val tgt = buildTargetSpec(seq, woId, lotId, s.sourceItemsTotal, s.sourceAmountMinorTotal)
      val _ = mustRight(
        sendView(
          testKit,
          ref,
          r => InitiateReBatchCommand(reBatchId, woId, lotId, Vector(src), Vector(tgt), r)
        ),
        "initiate"
      )
    }

    def doLockSources(): Unit = {
      val _ = mustRight(
        sendView(
          testKit,
          ref,
          r => RecordSourcesLockedCommand(reBatchId, s.sourceItemsTotal, s.sourceAmountMinorTotal, r)
        ),
        "sources-locked"
      )
    }

    def doCommitLineage(): Unit = {
      val _ = mustRight(
        sendView(testKit, ref, r => RecordLineageCommittedCommand(reBatchId, s"lin-rcpt-$seq", r)),
        "lineage-committed"
      )
    }

    def doStartCompensation(): Unit = {
      val _ = mustRight(
        sendView(
          testKit,
          ref,
          r => RecordSourceLockFailedCommand(reBatchId, hasPartialLocks = true, "seed-partial-lock-fail", r)
        ),
        "start-compensation"
      )
    }

    def simulatePostCrashIfNeeded(): Unit =
      if (!s.driverHookActive && s.verificationStatus == ReBatchVerificationStatusNames.Clear) {
        testKit.stop(ref)
        ref = spawnActor(testKit, reBatchId, settings, clockMs, autoArmDriverOnRecovery = false)
      }

    s.reBatchPhase match {
      case CustodyReBatchPhaseNames.Uninitialized => ()
      case CustodyReBatchPhaseNames.LockingSources =>
        doInitiate()
        simulatePostCrashIfNeeded()
      case CustodyReBatchPhaseNames.CommittingLineage =>
        doInitiate()
        doLockSources()
        if (s.verificationStatus == ReBatchVerificationStatusNames.VerificationRequired) {
          val _ = mustRight(
            sendView(testKit, ref, r => RecordReBatchFaultCommand(reBatchId, "seed-lineage-fault", r)),
            "seed-lineage-fault"
          )
        } else {
          simulatePostCrashIfNeeded()
        }
      case CustodyReBatchPhaseNames.MaterializingTargets =>
        doInitiate()
        doLockSources()
        doCommitLineage()
        if (s.verificationStatus == ReBatchVerificationStatusNames.VerificationRequired) {
          val _ = mustRight(
            sendView(testKit, ref, r => RecordReBatchFaultCommand(reBatchId, "seed-materialize-fault", r)),
            "seed-materialize-fault"
          )
        } else {
          simulatePostCrashIfNeeded()
        }
      case CustodyReBatchPhaseNames.CompensatingLocks =>
        doInitiate()
        doStartCompensation()
        if (s.verificationStatus == ReBatchVerificationStatusNames.VerificationRequired) {
          val _ = mustRight(
            sendView(testKit, ref, r => RecordReBatchFaultCommand(reBatchId, "seed-compensation-fault", r)),
            "seed-compensation-fault"
          )
        } else {
          simulatePostCrashIfNeeded()
        }
      case CustodyReBatchPhaseNames.Completed =>
        doInitiate()
        doLockSources()
        doCommitLineage()
        val _ = mustRight(
          sendView(
            testKit,
            ref,
            r => RecordTargetsMaterializedCommand(reBatchId, s.targetItemsTotal, s.targetAmountMinorTotal, r)
          ),
          "seed-completed"
        )
      case CustodyReBatchPhaseNames.Aborted =>
        doInitiate()
        val _ = mustRight(
          sendView(
            testKit,
            ref,
            r => RecordSourceLockFailedCommand(reBatchId, hasPartialLocks = false, "seed-zero-lock-abort", r)
          ),
          "seed-aborted"
        )
      case other =>
        throw new IllegalArgumentException(s"Unsupported seed reBatchPhase: $other")
    }

    SeededReBatch(reBatchId, woId, lotId, ref, clockMs, settings)
  }

  private def spawnActor(
      testKit: ActorTestKit,
      reBatchId: ReBatchId,
      settings: CustodyReBatchSettings,
      clockMs: AtomicLong,
      autoArmDriverOnRecovery: Boolean
  ): ActorRef[CustodyReBatchCommand] =
    testKit.spawn(
      CustodyReBatch(
        reBatchId = reBatchId,
        settings = settings,
        executor = ReBatchExecutor.Passive,
        clock = () => Instant.ofEpochMilli(clockMs.get()),
        autoArmTimers = false,
        autoArmDriverOnRecovery = autoArmDriverOnRecovery
      )
    )

  def executeAndClassify[O](
      testKit: ActorTestKit,
      seeded: SeededReBatch,
      build: ActorRef[Either[RejectCode, CustodyReBatchView]] => CustodyReBatchCommand,
      onRejected: String => O,
      onEmitted: String => O,
      onSucceededEmpty: O
  ): O = {
    val beforeCnt = persistedCount(testKit, seeded.reBatchId)
    val reply = sendView(testKit, seeded.ref, build)
    val delta = persistedDeltaNames(testKit, seeded.reBatchId, beforeCnt)
    reply match {
      case Left(err) =>
        assert(delta.isEmpty, s"Rejected command persisted unexpected events: $delta")
        onRejected(err.businessCode)
      case Right(_) =>
        delta match {
          case Vector() => onSucceededEmpty
          case Vector(evCls) => onEmitted(evCls)
          case many => throw new IllegalStateException(s"Expected <= 1 event, got $many")
        }
    }
  }
}

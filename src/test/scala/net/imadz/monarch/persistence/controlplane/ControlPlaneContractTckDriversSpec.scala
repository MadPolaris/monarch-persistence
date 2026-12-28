package net.imadz.monarch.persistence.controlplane

import akka.actor.testkit.typed.scaladsl.ActorTestKit
import akka.actor.typed.ActorRef
import akka.persistence.testkit.SnapshotMeta
import akka.persistence.testkit.scaladsl.{EventSourcedBehaviorTestKit, SnapshotTestKit}
import com.typesafe.config.ConfigFactory
import net.imadz.monarch.domain._
import net.imadz.monarch.persistence.controlplane.ControlPlaneCommand._
import org.scalatest.BeforeAndAfterAll

import java.time.Instant
import java.util.concurrent.atomic.AtomicLong
import scala.concurrent.duration._

private[controlplane] object ControlPlaneContractTckHarness {

  private val idCounter   = new AtomicLong(1L)
  val ParkedAtMillis      = 1000000L
  val RemindThresholdMs   = 15.minutes.toMillis
  val EscalateThresholdMs = 60.minutes.toMillis

  val WoId   = WorkOrderId("wo-cp-tck-1")
  val LotId1 = LotId("lot-cp-tck-1")
  val HoldId1 = HoldId("hold-cp-tck-1")
  val NodeId1 = NodeId("node-cp-tck-1")
  val WaitKey = BreakpointWaitKey(LotId1, HoldId1)

  private val (signer, _) = JcaAsymmetricProof.generateEcdsaP256("cp-tck", "k1").toOption.get

  def newTestKit(): ActorTestKit =
    ActorTestKit(
      ConfigFactory
        .parseString("akka.actor.allow-java-serialization = off")
        .withFallback(EventSourcedBehaviorTestKit.config)
        .withFallback(ConfigFactory.parseResources("controlplane-reference.conf"))
    )

  def makeSettings(maxExcluded: Int = 1): ControlPlaneSettings =
    ControlPlaneSettings
      .create(
        rotationStuckThreshold = 30.seconds,
        rotationEscalateThreshold = 5.minutes,
        rotationResignInterval = 10.seconds,
        genProofTtl = 60.seconds,
        breakpointRemindThreshold = 15.minutes,
        breakpointEscalateThreshold = 60.minutes,
        maxExcludedAreas = math.max(1, maxExcluded),
        maxTokenAuditRetained = 32,
        snapshotEvery = 100,
        keepNSnapshots = 2
      )
      .fold(err => throw new IllegalStateException(s"Invalid TCK settings: $err"), identity)

  def parseLevel(name: String): BreakpointWaitEscalationLevel = name match {
    case "None"         => BreakpointWaitEscalationLevel.None
    case "Remind15m"    => BreakpointWaitEscalationLevel.Remind15m
    case "Escalated60m" => BreakpointWaitEscalationLevel.Escalated60m
    case other          => throw new IllegalArgumentException(s"Unknown bpWaitLevel: $other")
  }

  def clockForElapsedStage(stage: String): Long = stage match {
    case "BeforeRemind"    => ParkedAtMillis + 5.minutes.toMillis
    case "RemindReached"   => ParkedAtMillis + 20.minutes.toMillis
    case "EscalateReached" => ParkedAtMillis + 65.minutes.toMillis
    case other             => throw new IllegalArgumentException(s"Unknown elapsedStage: $other")
  }

  final case class SeededCp(
      controlPlaneId: String,
      ref: ActorRef[ControlPlaneCommand],
      clockMs: AtomicLong
  )

  def barrierPhaseName(view: ControlPlaneView): String =
    view.activeBarrier.map(_.barrier.phase) match {
      case None                                 => "None"
      case Some(RotationPhase.RotationInitiated) => "Initiated"
      case Some(RotationPhase.RotationStuck)     => "Stuck"
      case Some(RotationPhase.RotationEscalated) => "Escalated"
      case Some(RotationPhase.RotationCommitted) => "None"
    }

  def seedTrackBreakpointWaitActor(
      testKit: ActorTestKit,
      w: ControlPlaneTrackBreakpointWaitEarsContract.Witness
  ): SeededCp = {
    val s       = w.state
    val cpId    = s"cp-tck-${idCounter.getAndIncrement()}"
    val clockMs = new AtomicLong(ParkedAtMillis)
    val level   = parseLevel(s.bpWaitLevel)
    val barrierMetaOpt =
      if (!s.barrierActive) None
      else {
        val phase = s.barrierPhase match {
          case "Initiated" => RotationPhase.RotationInitiated
          case "Stuck"     => RotationPhase.RotationStuck
          case "Escalated" => RotationPhase.RotationEscalated
          case other       => throw new IllegalArgumentException(s"Unknown barrierPhase: $other")
        }
        val barrier = RotationBarrier(
          scope = RotationScope.SystemScope,
          targetGeneration = 2L,
          expectedAreas = Set(AreaId("area-pend-1")),
          ackedAreas = Set.empty,
          phase = phase
        )
        Some(ActiveBarrierMetadata(barrier, ParkedAtMillis, None, None, "admin-tck", "seed-track"))
      }
    val bpLevels =
      if (level == BreakpointWaitEscalationLevel.None) Map.empty[BreakpointWaitKey, BreakpointWaitEscalationLevel]
      else Map(WaitKey -> level)
    if (barrierMetaOpt.isDefined || bpLevels.nonEmpty) {
      val snapKit = SnapshotTestKit(testKit.system)
      val persisted = ControlPlaneState(
        controlPlaneId = cpId,
        ledger = ControlPlaneLedger(activeBarrier = barrierMetaOpt.map(_.barrier)),
        barrierMeta = barrierMetaOpt,
        maxTokenAuditRetained = 32,
        breakpointWaitLevels = bpLevels
      )
      snapKit.persistForRecovery(ControlPlaneActor.persistenceIdFor(cpId), (SnapshotMeta(1L, ParkedAtMillis), persisted))
    }
    val autoArm = !(s.barrierActive && !s.barrierDriverActive)
    val ref = testKit.spawn(
      ControlPlaneActor.applyWithRecoveryMode(
        controlPlaneId = cpId,
        signer = signer,
        settings = makeSettings(),
        clock = () => Instant.ofEpochMilli(clockMs.get()),
        autoArmOnRecovery = autoArm
      )
    )
    if (s.bpWaitTracked) {
      val p = testKit.createTestProbe[Either[RejectCode, BreakpointWaitEntryView]]()
      ref ! TrackBreakpointWaitCommand(WoId, LotId1, HoldId1, NodeId1, ParkedAtMillis, p.ref)
      p.receiveMessage() match {
        case Right(_)  => ()
        case Left(err) => throw new IllegalStateException(s"Failed to seed tracked breakpoint wait: $err")
      }
    }
    SeededCp(cpId, ref, clockMs)
  }

  def seedBreakpointWaitActor(
      testKit: ActorTestKit,
      bpWaitLevel: String,
      bpWaitTracked: Boolean
  ): SeededCp = {
    val cpId    = s"cp-tck-${idCounter.getAndIncrement()}"
    val clockMs = new AtomicLong(ParkedAtMillis)
    val level   = parseLevel(bpWaitLevel)
    if (level != BreakpointWaitEscalationLevel.None) {
      val snapKit = SnapshotTestKit(testKit.system)
      val persisted = ControlPlaneState(
        controlPlaneId = cpId,
        maxTokenAuditRetained = 32,
        breakpointWaitLevels = Map(WaitKey -> level)
      )
      snapKit.persistForRecovery(ControlPlaneActor.persistenceIdFor(cpId), (SnapshotMeta(1L, ParkedAtMillis), persisted))
    }
    val ref = testKit.spawn(
      ControlPlaneActor(
        controlPlaneId = cpId,
        signer = signer,
        settings = makeSettings(),
        clock = () => Instant.ofEpochMilli(clockMs.get())
      )
    )
    if (bpWaitTracked) {
      val p = testKit.createTestProbe[Either[RejectCode, BreakpointWaitEntryView]]()
      ref ! TrackBreakpointWaitCommand(WoId, LotId1, HoldId1, NodeId1, ParkedAtMillis, p.ref)
      p.receiveMessage() match {
        case Right(_)  => ()
        case Left(err) => throw new IllegalStateException(s"Failed to seed tracked breakpoint wait: $err")
      }
    }
    SeededCp(cpId, ref, clockMs)
  }

  def viewOf(testKit: ActorTestKit, ref: ActorRef[ControlPlaneCommand]): ControlPlaneView = {
    val p = testKit.createTestProbe[ControlPlaneView]()
    ref ! GetControlPlaneSnapshot(p.ref)
    p.receiveMessage()
  }

  def bpSnapshot(view: ControlPlaneView): (String, Boolean, Boolean) = {
    val entryOpt = view.breakpointWaits.find(e => e.lotId == LotId1 && e.primaryHoldId == HoldId1)
    val level = entryOpt
      .map(_.level.name)
      .getOrElse(view.durableBreakpointWaitLevels.getOrElse(WaitKey, BreakpointWaitEscalationLevel.None).name)
    val tracked     = entryOpt.isDefined
    val timerActive = entryOpt.exists(_.timerActive)
    (level, timerActive, tracked)
  }

  def seedForRecovery(
      testKit: ActorTestKit,
      w: ControlPlaneOnRecoveryCompletedEarsContract.Witness
  ): (String, ControlPlaneState, ControlPlaneSettings) = {
    val cpId     = s"cp-rec-tck-${idCounter.getAndIncrement()}"
    val s        = w.state
    val settings = makeSettings(maxExcluded = s.maxExcludedAreas.toInt)
    val excluded = (1 to s.excludedAreasCount.toInt).map(i => AreaId(s"area-excl-$i")).toSet
    val barrierMetaOpt =
      if (!s.barrierActive) None
      else {
        val pendingAreas = (1 to math.max(1, s.pendingAreasCount.toInt)).map(i => AreaId(s"area-pend-$i")).toSet
        val phase = s.barrierPhase match {
          case "Initiated" => RotationPhase.RotationInitiated
          case "Stuck"     => RotationPhase.RotationStuck
          case "Escalated" => RotationPhase.RotationEscalated
          case other       => throw new IllegalArgumentException(s"Unknown barrierPhase: $other")
        }
        val barrier = RotationBarrier(
          scope = RotationScope.SystemScope,
          targetGeneration = s.targetGen,
          expectedAreas = pendingAreas,
          ackedAreas = Set.empty,
          phase = phase
        )
        Some(ActiveBarrierMetadata(barrier, ParkedAtMillis, None, None, "admin-tck", "seed-recovery"))
      }
    val bpLevels = parseLevel(s.bpWaitLevel) match {
      case BreakpointWaitEscalationLevel.None => Map.empty[BreakpointWaitKey, BreakpointWaitEscalationLevel]
      case lvl                                => Map(WaitKey -> lvl)
    }
    val state = ControlPlaneState(
      controlPlaneId = cpId,
      ledger = ControlPlaneLedger(
        authoritative = AuthoritativeGenerations(system = s.currentGen),
        activeBarrier = barrierMetaOpt.map(_.barrier),
        excludedAreas = excluded
      ),
      barrierMeta = barrierMetaOpt,
      maxTokenAuditRetained = 32,
      breakpointWaitLevels = bpLevels
    )
    val snapKit = SnapshotTestKit(testKit.system)
    snapKit.persistForRecovery(ControlPlaneActor.persistenceIdFor(cpId), (SnapshotMeta(1L, ParkedAtMillis), state))
    (cpId, state, settings)
  }

  def spawnRecovered(testKit: ActorTestKit, cpId: String, settings: ControlPlaneSettings): ActorRef[ControlPlaneCommand] =
    testKit.spawn(
      ControlPlaneActor(
        controlPlaneId = cpId,
        signer = signer,
        settings = settings,
        clock = () => Instant.ofEpochMilli(ParkedAtMillis)
      )
    )
}

class ControlPlaneTrackBreakpointWaitDriverSpec
    extends ControlPlaneTrackBreakpointWaitEarsContractSpec
    with BeforeAndAfterAll {
  import ControlPlaneContractTckHarness._
  import ControlPlaneTrackBreakpointWaitEarsContract._

  private val testKit = newTestKit()

  override protected def afterAll(): Unit = {
    testKit.shutdownTestKit()
    super.afterAll()
  }

  override protected def driveTrackBreakpointWait(w: Witness): ExecutionResult = {
    val seeded = seedTrackBreakpointWaitActor(testKit, w)
    val bView  = viewOf(testKit, seeded.ref)
    val (bLvl, bTimer, bTracked) = bpSnapshot(bView)
    val before = StateSnapshot(
      barrierActive = bView.activeBarrier.isDefined,
      barrierDriverActive = bView.barrierDriverActive,
      barrierPhase = barrierPhaseName(bView),
      bpWaitLevel = bLvl,
      bpWaitTimerActive = bTimer,
      bpWaitTracked = bTracked
    )

    val woId     = if (w.idsValid) WoId else WorkOrderId("")
    val parkedAt = if (w.parkedAtPositive) ParkedAtMillis else 0L
    val probe    = testKit.createTestProbe[Either[RejectCode, BreakpointWaitEntryView]]()
    seeded.ref ! TrackBreakpointWaitCommand(woId, LotId1, HoldId1, NodeId1, parkedAt, probe.ref)
    val reply = probe.receiveMessage()

    val aView = viewOf(testKit, seeded.ref)
    val (aLvl, aTimer, aTracked) = bpSnapshot(aView)
    val after = StateSnapshot(
      barrierActive = aView.activeBarrier.isDefined,
      barrierDriverActive = aView.barrierDriverActive,
      barrierPhase = barrierPhaseName(aView),
      bpWaitLevel = aLvl,
      bpWaitTimerActive = aTimer,
      bpWaitTracked = aTracked
    )

    val outcome: Outcome = reply match {
      case Left(rc) => Outcome.Rejected(rc.businessCode)
      case Right(_) =>
        if (before.bpWaitTracked) Outcome.SucceededEmpty
        else if (!before.bpWaitTimerActive && after.bpWaitTimerActive) Outcome.Transitioned("cp.bpWaitTimerActive", "true")
        else Outcome.Transitioned("cp.bpWaitTracked", "true")
    }
    testKit.stop(seeded.ref)
    ExecutionResult(before, outcome, after)
  }
}

class ControlPlaneClearBreakpointWaitDriverSpec
    extends ControlPlaneClearBreakpointWaitEarsContractSpec
    with BeforeAndAfterAll {
  import ControlPlaneClearBreakpointWaitEarsContract._
  import ControlPlaneContractTckHarness._

  private val testKit = newTestKit()

  override protected def afterAll(): Unit = {
    testKit.shutdownTestKit()
    super.afterAll()
  }

  override protected def driveClearBreakpointWait(w: Witness): ExecutionResult = {
    val seeded = seedBreakpointWaitActor(testKit, w.state.bpWaitLevel, w.state.bpWaitTracked)
    val (bLvl, bTimer, bTracked) = bpSnapshot(viewOf(testKit, seeded.ref))
    val before = StateSnapshot(bLvl, bTimer, bTracked)

    val probe = testKit.createTestProbe[Boolean]()
    seeded.ref ! ClearBreakpointWaitCommand(LotId1, HoldId1, probe.ref)
    val cleared = probe.receiveMessage()

    val (aLvl, aTimer, aTracked) = bpSnapshot(viewOf(testKit, seeded.ref))
    val after = StateSnapshot(aLvl, aTimer, aTracked)

    val outcome: Outcome =
      if (!cleared) Outcome.SucceededEmpty
      else if (before.bpWaitTimerActive && !after.bpWaitTimerActive) Outcome.Transitioned("cp.bpWaitTimerActive", "false")
      else Outcome.Transitioned("cp.bpWaitTracked", "false")
    testKit.stop(seeded.ref)
    ExecutionResult(before, outcome, after)
  }
}

class ControlPlaneEscalateBreakpointWaitDriverSpec
    extends ControlPlaneEscalateBreakpointWaitEarsContractSpec
    with BeforeAndAfterAll {
  import ControlPlaneContractTckHarness._
  import ControlPlaneEscalateBreakpointWaitEarsContract._

  private val testKit = newTestKit()

  override protected def afterAll(): Unit = {
    testKit.shutdownTestKit()
    super.afterAll()
  }

  override protected def driveEscalateBreakpointWait(w: Witness): ExecutionResult = {
    val seeded = seedBreakpointWaitActor(testKit, w.state.bpWaitLevel, w.state.bpWaitTracked)
    val (bLvl, bTimer, bTracked) = bpSnapshot(viewOf(testKit, seeded.ref))
    val before = StateSnapshot(bLvl, bTimer, bTracked)

    seeded.clockMs.set(clockForElapsedStage(w.elapsedStage))
    val probe = testKit.createTestProbe[Either[RejectCode, BreakpointWaitEscalationResult]]()
    seeded.ref ! EscalateBreakpointWaitCommand(LotId1, HoldId1, probe.ref)
    val reply = probe.receiveMessage()

    val (aLvl, aTimer, aTracked) = bpSnapshot(viewOf(testKit, seeded.ref))
    val after = StateSnapshot(aLvl, aTimer, aTracked)

    val outcome: Outcome = reply match {
      case Left(rc)               => Outcome.Rejected(rc.businessCode)
      case Right(r) if r.emitted  => Outcome.Emitted("BreakpointWaitEscalated")
      case Right(_)               => Outcome.SucceededEmpty
    }
    testKit.stop(seeded.ref)
    ExecutionResult(before, outcome, after)
  }
}

class ControlPlaneBreakpointWaitTimerTickDriverSpec
    extends ControlPlaneBreakpointWaitTimerTickEarsContractSpec
    with BeforeAndAfterAll {
  import ControlPlaneBreakpointWaitTimerTickEarsContract._
  import ControlPlaneContractTckHarness._

  private val testKit = newTestKit()

  override protected def afterAll(): Unit = {
    testKit.shutdownTestKit()
    super.afterAll()
  }

  override protected def driveBreakpointWaitTimerTick(w: Witness): ExecutionResult = {
    val seeded = seedBreakpointWaitActor(testKit, w.state.bpWaitLevel, w.state.bpWaitTracked)
    val (bLvl, bTimer, bTracked) = bpSnapshot(viewOf(testKit, seeded.ref))
    val before = StateSnapshot(bLvl, bTimer, bTracked)

    seeded.clockMs.set(clockForElapsedStage(w.elapsedStage))
    seeded.ref ! BreakpointWaitTimerTick(WaitKey)

    val (aLvl, aTimer, aTracked) = bpSnapshot(viewOf(testKit, seeded.ref))
    val after = StateSnapshot(aLvl, aTimer, aTracked)

    val outcome: Outcome =
      if (aLvl != bLvl) Outcome.Emitted("BreakpointWaitEscalated")
      else Outcome.SucceededEmpty
    testKit.stop(seeded.ref)
    ExecutionResult(before, outcome, after)
  }
}

class ControlPlaneOnRecoveryCompletedDriverSpec
    extends ControlPlaneOnRecoveryCompletedEarsContractSpec
    with BeforeAndAfterAll {
  import ControlPlaneContractTckHarness._
  import ControlPlaneOnRecoveryCompletedEarsContract._

  private val testKit = newTestKit()

  override protected def afterAll(): Unit = {
    testKit.shutdownTestKit()
    super.afterAll()
  }

  private def toRecoverySnapshot(view: ControlPlaneView, maxExcluded: Long): StateSnapshot = {
    val (bpLvl, bpTimer, bpTracked) = bpSnapshot(view)
    val (bActive, bPhase, tGen, pendCount) = view.activeBarrier match {
      case None => (false, "None", 0L, 0L)
      case Some(meta) =>
        val phaseName = meta.barrier.phase match {
          case RotationPhase.RotationInitiated => "Initiated"
          case RotationPhase.RotationStuck     => "Stuck"
          case RotationPhase.RotationEscalated => "Escalated"
          case RotationPhase.RotationCommitted => "None"
        }
        (true, phaseName, meta.barrier.targetGeneration, meta.barrier.pendingAreas.size.toLong)
    }
    val exclCount = view.excludedAreas.size.toLong
    val exclState = if (exclCount > 0L) "HasExcluded" else "Healthy"
    StateSnapshot(
      barrierActive = bActive,
      barrierDriverActive = view.barrierDriverActive,
      barrierPhase = bPhase,
      bpWaitLevel = bpLvl,
      bpWaitTimerActive = bpTimer,
      bpWaitTracked = bpTracked,
      currentGen = view.authoritative.system,
      excludedAreasCount = exclCount,
      exclusionState = exclState,
      maxExcludedAreas = maxExcluded,
      pendingAreasCount = pendCount,
      targetGen = tGen
    )
  }

  override protected def driveOnRecoveryCompleted(w: Witness): ExecutionResult = {
    val (cpId, _, settings) = seedForRecovery(testKit, w)
    val ref                 = spawnRecovered(testKit, cpId, settings)
    val afterView           = viewOf(testKit, ref)
    val after               = toRecoverySnapshot(afterView, w.state.maxExcludedAreas)

    val before =
      if (w.state.barrierDriverActive) after
      else after.copy(barrierDriverActive = false, bpWaitTracked = false, bpWaitTimerActive = false)

    val outcome: Outcome =
      if (!before.barrierDriverActive && after.barrierDriverActive)
        Outcome.Transitioned("cp.barrierDriverActive", "true")
      else
        Outcome.SucceededEmpty

    testKit.stop(ref)
    ExecutionResult(before, outcome, after)
  }
}

package net.imadz.monarch.persistence.workorder

import akka.actor.testkit.typed.scaladsl.ActorTestKit
import akka.actor.typed.ActorRef
import akka.persistence.testkit.scaladsl.EventSourcedBehaviorTestKit
import com.typesafe.config.ConfigFactory
import net.imadz.monarch.domain._
import org.scalatest.BeforeAndAfterAll

import java.time.Instant
import java.util.concurrent.atomic.AtomicLong

private[workorder] object WorkOrderContractTckHarness {

  final case class SeedSpec(
      phase: String,
      recordExists: Boolean,
      tombstoned: Boolean,
      tombstoneTimerActive: Boolean,
      feederBlockedBy: String,
      maxInFlightItems: Long = 1L,
      inFlightItems: Long = 0L,
      uncertainHeldItems: Long = 0L,
      pendingBreakpointItems: Long = 0L,
      completedItems: Long = 0L,
      failedItems: Long = 0L,
      scannedItems: Long = 0L,
      dispatchedItems: Long = 0L,
      businessRejectedItems: Long = 0L,
      activeWipItems: Long = 0L
  )

  final case class SeededEntity(
      workOrderId: WorkOrderId,
      ref: ActorRef[WorkOrderCommand],
      clockMs: AtomicLong,
      settings: WorkOrderSettings,
      firstProcessedItemKey: String
  )

  private val idCounter = new AtomicLong(1L)
  val GracePeriodMillis = 60000L
  val OriginalActivationKey = ActivationKey("tck-act-key")
  val OriginalFingerprint   = "tck-fp-v1"
  val ConflictFingerprint   = "tck-fp-conflict"

  def newTestKit(): ActorTestKit =
    ActorTestKit(
      EventSourcedBehaviorTestKit.config
        .withFallback(ConfigFactory.load("workorder-reference.conf"))
        .withFallback(ConfigFactory.load())
    )

  def seedEntity(
      testKit: ActorTestKit,
      seed: SeedSpec,
      finiteTotalCapAtScanned: Boolean = false
  ): SeededEntity = {
    val woId    = WorkOrderId(s"wo-tck-${idCounter.getAndIncrement()}")
    val clockMs = new AtomicLong(1000000L)
    val limit   = WorkOrderConwipLimit.create(math.max(1L, seed.maxInFlightItems)).fold(
      err => throw new IllegalStateException(s"Invalid test limit: $err"),
      identity
    )
    val policy = ActivationRetentionPolicy.create(GracePeriodMillis).fold(
      err => throw new IllegalStateException(s"Invalid retention policy: $err"),
      identity
    )
    val settings = WorkOrderSettings.create(limit, policy, snapshotEvery = 100, keepNSnapshots = 2).fold(
      err => throw new IllegalStateException(s"Invalid settings: $err"),
      identity
    )

    var ref = testKit.spawn(
      WorkOrderEntity(woId, settings, WorkOrderCallbacks(), () => Instant.ofEpochMilli(clockMs.get()))
    )
    var itemSeq = 0L

    def nextKey(): String = {
      val k = s"seed-item-$itemSeq"
      itemSeq += 1L
      k
    }

    def activate(): Unit = {
      val probe = testKit.createTestProbe[Either[RejectCode, WorkOrderActivationReply]]()
      val totalOpt = if (finiteTotalCapAtScanned) Some(seed.scannedItems) else None
      ref ! WorkOrderCommand.ActivateWorkOrderCommand(
        request = ActivationRequest(OriginalActivationKey, woId, OriginalFingerprint, None),
        conwipLimit = Some(limit),
        totalRegisteredItems = totalOpt,
        totalRegisteredAmountMinor = None,
        replyTo = probe.ref
      )
      probe.receiveMessage() match {
        case Right(_)  => ()
        case Left(err) => throw new IllegalStateException(s"Seed activation failed: $err")
      }
    }

    def dispatchBatch(count: Long): Unit = {
      val probe = testKit.createTestProbe[Either[RejectCode, WorkOrderMutationReply]]()
      val k     = nextKey()
      ref ! WorkOrderCommand.AdvanceFeederCursorCommand(
        outcome = FeederAdvanceOutcome.Dispatched(
          batchId = ProcessBatchId(s"seed-batch-$itemSeq"),
          upperBoundItems = count,
          upperBoundBytes = None,
          entry = FeederItemEntry(k, count, count * 10L, count * 16L, FeederCursor(k, itemSeq))
        ),
        replyTo = probe.ref
      )
      probe.receiveMessage() match {
        case Right(_)  => ()
        case Left(err) => throw new IllegalStateException(s"Seed dispatch failed: $err")
      }
    }

    def settleConwip(
        dInFlight: Long,
        dUncertain: Long = 0L,
        dPendingBp: Long = 0L,
        dCompleted: Long = 0L,
        dFailed: Long = 0L
    ): Unit = {
      val probe = testKit.createTestProbe[Either[RejectCode, WorkOrderMutationReply]]()
      ref ! WorkOrderCommand.UpdateConwipCommand(
        countsTowardConservation = true,
        deltaInFlightItems = dInFlight,
        deltaUncertainHeldItems = dUncertain,
        deltaPendingBreakpointItems = dPendingBp,
        deltaCompletedItems = dCompleted,
        deltaFailedItems = dFailed,
        deltaInFlightAmountMinor = dInFlight * 10L,
        deltaUncertainHeldAmountMinor = dUncertain * 10L,
        deltaPendingBreakpointAmountMinor = dPendingBp * 10L,
        deltaCompletedAmountMinor = dCompleted * 10L,
        deltaFailedAmountMinor = dFailed * 10L,
        deltaActiveWipBytes = (dInFlight + dUncertain + dPendingBp) * 16L,
        replyTo = probe.ref
      )
      probe.receiveMessage() match {
        case Right(_)  => ()
        case Left(err) => throw new IllegalStateException(s"Seed conwip update failed: $err")
      }
    }

    def seedTerminalCounters(count: Long, asCompleted: Boolean): Unit = {
      var remaining = count
      val stepCap   = math.max(1L, seed.maxInFlightItems)
      while (remaining > 0L) {
        val chunk = math.min(remaining, stepCap)
        dispatchBatch(chunk)
        if (asCompleted) settleConwip(dInFlight = -chunk, dCompleted = chunk)
        else settleConwip(dInFlight = -chunk, dFailed = chunk)
        remaining -= chunk
      }
    }

    if (seed.phase != "Uninitialized") {
      activate()
      seedTerminalCounters(seed.completedItems, asCompleted = true)
      seedTerminalCounters(seed.failedItems, asCompleted = false)

      val targetActiveWip = seed.inFlightItems + seed.uncertainHeldItems + seed.pendingBreakpointItems
      if (targetActiveWip > 0L) {
        dispatchBatch(targetActiveWip)
        if (seed.uncertainHeldItems > 0L || seed.pendingBreakpointItems > 0L) {
          settleConwip(
            dInFlight = -(seed.uncertainHeldItems + seed.pendingBreakpointItems),
            dUncertain = seed.uncertainHeldItems,
            dPendingBp = seed.pendingBreakpointItems
          )
        }
      }

      if (seed.businessRejectedItems > 0L) {
        val probe = testKit.createTestProbe[Either[RejectCode, WorkOrderMutationReply]]()
        val k     = nextKey()
        ref ! WorkOrderCommand.AdvanceFeederCursorCommand(
          outcome = FeederAdvanceOutcome.BusinessRejected(
            entry = FeederItemEntry(k, seed.businessRejectedItems, seed.businessRejectedItems * 10L, 0L, FeederCursor(k, itemSeq)),
            reason = CoreRejectCodes.harmless("SEED_BIZ_REJECT")
          ),
          replyTo = probe.ref
        )
        probe.receiveMessage() match {
          case Right(_)  => ()
          case Left(err) => throw new IllegalStateException(s"Seed business reject failed: $err")
        }
      }

      seed.feederBlockedBy match {
        case "None" => ()
        case "Conwip" =>
          val probe = testKit.createTestProbe[Either[RejectCode, WorkOrderMutationReply]]()
          ref ! WorkOrderCommand.AdvanceFeederCursorCommand(
            FeederAdvanceOutcome.NotAccepted(FeederBlockedBy.Conwip, CoreRejectCodes.harmless(CoreRejectCodes.WorkOrderConwipLimitReached)),
            probe.ref
          )
          probe.receiveMessage() match {
            case Right(_)  => ()
            case Left(err) => throw new IllegalStateException(s"Seed Conwip block failed: $err")
          }
        case "FirstAreaFull" =>
          val probe = testKit.createTestProbe[Either[RejectCode, WorkOrderMutationReply]]()
          ref ! WorkOrderCommand.AdvanceFeederCursorCommand(
            FeederAdvanceOutcome.NotAccepted(FeederBlockedBy.FirstAreaFull, CoreRejectCodes.harmless(CoreRejectCodes.WorkOrderConwipLimitReached)),
            probe.ref
          )
          probe.receiveMessage() match {
            case Right(_)  => ()
            case Left(err) => throw new IllegalStateException(s"Seed FirstAreaFull block failed: $err")
          }
        case "Starved" =>
          val probe = testKit.createTestProbe[Either[RejectCode, WorkOrderMutationReply]]()
          ref ! WorkOrderCommand.AdvanceFeederCursorCommand(FeederAdvanceOutcome.Starved, probe.ref)
          probe.receiveMessage() match {
            case Right(_)  => ()
            case Left(err) => throw new IllegalStateException(s"Seed Starved failed: $err")
          }
        case other =>
          throw new IllegalStateException(s"Unknown feederBlockedBy: $other")
      }

      seed.phase match {
        case "Active" => ()
        case "Held" =>
          val probe = testKit.createTestProbe[Either[RejectCode, WorkOrderMutationReply]]()
          ref ! WorkOrderCommand.TransitionPhaseCommand(WorkOrderPhaseTarget.ToHeld("seed-hold"), probe.ref)
          probe.receiveMessage() match {
            case Right(_)  => ()
            case Left(err) => throw new IllegalStateException(s"Seed Held failed: $err")
          }
        case "Terminal" =>
          val probe = testKit.createTestProbe[Either[RejectCode, WorkOrderMutationReply]]()
          ref ! WorkOrderCommand.TransitionPhaseCommand(WorkOrderPhaseTarget.ToTerminal("seed-receipt"), probe.ref)
          probe.receiveMessage() match {
            case Right(_)  => ()
            case Left(err) => throw new IllegalStateException(s"Seed Terminal failed: $err")
          }
          if (!seed.tombstoneTimerActive) {
            testKit.stop(ref)
            ref = testKit.spawn(
              WorkOrderEntity.applyWithRecoveryMode(
                workOrderId = woId,
                settings = settings,
                callbacks = WorkOrderCallbacks(),
                clock = () => Instant.ofEpochMilli(clockMs.get()),
                autoArmOnRecovery = false
              )
            )
          }
        case "Tombstoned" =>
          val p1 = testKit.createTestProbe[Either[RejectCode, WorkOrderMutationReply]]()
          ref ! WorkOrderCommand.TransitionPhaseCommand(WorkOrderPhaseTarget.ToTerminal("seed-receipt"), p1.ref)
          p1.receiveMessage() match {
            case Right(_)  => ()
            case Left(err) => throw new IllegalStateException(s"Seed Terminal for Tombstone failed: $err")
          }
          clockMs.addAndGet(GracePeriodMillis)
          val p2 = testKit.createTestProbe[Either[RejectCode, WorkOrderMutationReply]]()
          ref ! WorkOrderCommand.CompactTombstoneCommand(p2.ref)
          p2.receiveMessage() match {
            case Right(_)  => ()
            case Left(err) => throw new IllegalStateException(s"Seed Tombstone failed: $err")
          }
        case other =>
          throw new IllegalStateException(s"Unknown phase: $other")
      }
    }

    SeededEntity(woId, ref, clockMs, settings, firstProcessedItemKey = "seed-item-0")
  }

  def queryView(testKit: ActorTestKit, ref: ActorRef[WorkOrderCommand]): WorkOrderView = {
    val probe = testKit.createTestProbe[WorkOrderView]()
    ref ! WorkOrderCommand.GetWorkOrderSnapshot(probe.ref)
    probe.receiveMessage()
  }
}

final class WorkOrderActivateWorkOrderContractDriverSpec
    extends WorkOrderActivateWorkOrderEarsContractSpec
    with BeforeAndAfterAll {
  import WorkOrderActivateWorkOrderEarsContract._
  import WorkOrderContractTckHarness._

  private val testKit = newTestKit()

  override protected def afterAll(): Unit = {
    testKit.shutdownTestKit()
    super.afterAll()
  }

  private def toSnapshot(v: WorkOrderView): StateSnapshot =
    StateSnapshot(
      activeWipItems = v.activeWipItems,
      businessRejectedItems = v.businessRejectedItems,
      completedItems = v.completedItems,
      dispatchedItems = v.dispatchedItems,
      failedItems = v.failedItems,
      feederBlockedBy = v.feederBlockedBy.name,
      inFlightItems = v.inFlightItems,
      maxInFlightItems = v.conwipLimit.maxInFlightItems,
      pendingBreakpointItems = v.pendingBreakpointItems,
      phase = v.phase,
      recordExists = v.recordExists,
      scannedItems = v.scannedItems,
      tombstoned = v.tombstoned,
      tombstoneTimerActive = v.tombstoneTimerActive,
      uncertainHeldItems = v.uncertainHeldItems
    )

  override protected def driveActivateWorkOrder(w: Witness): ExecutionResult = {
    val s = w.state
    val seeded = seedEntity(
      testKit,
      SeedSpec(
        phase = s.phase,
        recordExists = s.recordExists,
        tombstoned = s.tombstoned,
        tombstoneTimerActive = s.tombstoneTimerActive,
        feederBlockedBy = s.feederBlockedBy,
        maxInFlightItems = s.maxInFlightItems,
        inFlightItems = s.inFlightItems,
        uncertainHeldItems = s.uncertainHeldItems,
        pendingBreakpointItems = s.pendingBreakpointItems,
        completedItems = s.completedItems,
        failedItems = s.failedItems,
        scannedItems = s.scannedItems,
        dispatchedItems = s.dispatchedItems,
        businessRejectedItems = s.businessRejectedItems,
        activeWipItems = s.activeWipItems
      )
    )
    val before = toSnapshot(queryView(testKit, seeded.ref))
    val fp     = if (w.paramMatches) OriginalFingerprint else ConflictFingerprint
    val probe  = testKit.createTestProbe[Either[RejectCode, WorkOrderActivationReply]]()
    seeded.ref ! WorkOrderCommand.ActivateWorkOrderCommand(
      request = ActivationRequest(OriginalActivationKey, seeded.workOrderId, fp, None),
      conwipLimit = Some(seeded.settings.conwipLimit),
      totalRegisteredItems = None,
      totalRegisteredAmountMinor = None,
      replyTo = probe.ref
    )
    val outcome = probe.receiveMessage() match {
      case Left(err) => Outcome.Rejected(err.businessCode)
      case Right(reply) =>
        reply.emittedEvent match {
          case Some(ev) => Outcome.Emitted(ev)
          case None     => Outcome.SucceededEmpty
        }
    }
    val after = toSnapshot(queryView(testKit, seeded.ref))
    testKit.stop(seeded.ref)
    ExecutionResult(before, outcome, after)
  }
}

final class WorkOrderTransitionPhaseContractDriverSpec
    extends WorkOrderTransitionPhaseEarsContractSpec
    with BeforeAndAfterAll {
  import WorkOrderContractTckHarness._
  import WorkOrderTransitionPhaseEarsContract._

  private val testKit = newTestKit()

  override protected def afterAll(): Unit = {
    testKit.shutdownTestKit()
    super.afterAll()
  }

  private def toSnapshot(v: WorkOrderView): StateSnapshot =
    StateSnapshot(
      activeWipItems = v.activeWipItems,
      feederBlockedBy = v.feederBlockedBy.name,
      inFlightItems = v.inFlightItems,
      maxInFlightItems = v.conwipLimit.maxInFlightItems,
      pendingBreakpointItems = v.pendingBreakpointItems,
      phase = v.phase,
      recordExists = v.recordExists,
      tombstoned = v.tombstoned,
      tombstoneTimerActive = v.tombstoneTimerActive,
      uncertainHeldItems = v.uncertainHeldItems
    )

  override protected def driveTransitionPhase(w: Witness): ExecutionResult = {
    val s = w.state
    val seeded = seedEntity(
      testKit,
      SeedSpec(
        phase = s.phase,
        recordExists = s.recordExists,
        tombstoned = s.tombstoned,
        tombstoneTimerActive = s.tombstoneTimerActive,
        feederBlockedBy = s.feederBlockedBy,
        maxInFlightItems = s.maxInFlightItems,
        inFlightItems = s.inFlightItems,
        uncertainHeldItems = s.uncertainHeldItems,
        pendingBreakpointItems = s.pendingBreakpointItems,
        dispatchedItems = s.activeWipItems,
        scannedItems = s.activeWipItems,
        activeWipItems = s.activeWipItems
      )
    )
    val before = toSnapshot(queryView(testKit, seeded.ref))
    val target = w.targetPhase match {
      case "Active"   => WorkOrderPhaseTarget.ToActive("running")
      case "Held"     => WorkOrderPhaseTarget.ToHeld("operator-hold")
      case "Terminal" => WorkOrderPhaseTarget.ToTerminal("final-receipt")
      case other      => WorkOrderPhaseTarget.InvalidTarget(other)
    }
    val probe = testKit.createTestProbe[Either[RejectCode, WorkOrderMutationReply]]()
    seeded.ref ! WorkOrderCommand.TransitionPhaseCommand(target, probe.ref)
    val outcome = probe.receiveMessage() match {
      case Left(err) => Outcome.Rejected(err.businessCode)
      case Right(reply) =>
        reply.emittedEvent match {
          case Some(ev) => Outcome.Emitted(ev)
          case None     => Outcome.SucceededEmpty
        }
    }
    val after = toSnapshot(queryView(testKit, seeded.ref))
    testKit.stop(seeded.ref)
    ExecutionResult(before, outcome, after)
  }
}

final class WorkOrderCompactTombstoneContractDriverSpec
    extends WorkOrderCompactTombstoneEarsContractSpec
    with BeforeAndAfterAll {
  import WorkOrderCompactTombstoneEarsContract._
  import WorkOrderContractTckHarness._

  private val testKit = newTestKit()

  override protected def afterAll(): Unit = {
    testKit.shutdownTestKit()
    super.afterAll()
  }

  private def toSnapshot(v: WorkOrderView): StateSnapshot =
    StateSnapshot(
      activeWipItems = v.activeWipItems,
      feederBlockedBy = v.feederBlockedBy.name,
      phase = v.phase,
      recordExists = v.recordExists,
      tombstoned = v.tombstoned,
      tombstoneTimerActive = v.tombstoneTimerActive
    )

  override protected def driveCompactTombstone(w: Witness): ExecutionResult = {
    val s = w.state
    val seeded = seedEntity(
      testKit,
      SeedSpec(
        phase = s.phase,
        recordExists = s.recordExists,
        tombstoned = s.tombstoned,
        tombstoneTimerActive = s.tombstoneTimerActive,
        feederBlockedBy = s.feederBlockedBy,
        maxInFlightItems = math.max(1L, s.activeWipItems),
        inFlightItems = s.activeWipItems,
        dispatchedItems = s.activeWipItems,
        scannedItems = s.activeWipItems,
        activeWipItems = s.activeWipItems
      )
    )
    val before = toSnapshot(queryView(testKit, seeded.ref))
    if (w.gracePeriodElapsed) {
      seeded.clockMs.addAndGet(GracePeriodMillis)
    }
    val probe = testKit.createTestProbe[Either[RejectCode, WorkOrderMutationReply]]()
    seeded.ref ! WorkOrderCommand.CompactTombstoneCommand(probe.ref)
    val outcome = probe.receiveMessage() match {
      case Left(err) => Outcome.Rejected(err.businessCode)
      case Right(reply) =>
        reply.emittedEvent match {
          case Some(ev) => Outcome.Emitted(ev)
          case None     => Outcome.SucceededEmpty
        }
    }
    val after = toSnapshot(queryView(testKit, seeded.ref))
    testKit.stop(seeded.ref)
    ExecutionResult(before, outcome, after)
  }
}

final class WorkOrderAdvanceFeederCursorContractDriverSpec
    extends WorkOrderAdvanceFeederCursorEarsContractSpec
    with BeforeAndAfterAll {
  import WorkOrderAdvanceFeederCursorEarsContract._
  import WorkOrderContractTckHarness._

  private val testKit = newTestKit()

  override protected def afterAll(): Unit = {
    testKit.shutdownTestKit()
    super.afterAll()
  }

  private def toSnapshot(v: WorkOrderView): StateSnapshot =
    StateSnapshot(
      activeWipItems = v.activeWipItems,
      businessRejectedItems = v.businessRejectedItems,
      completedItems = v.completedItems,
      dispatchedItems = v.dispatchedItems,
      failedItems = v.failedItems,
      feederBlockedBy = v.feederBlockedBy.name,
      inFlightItems = v.inFlightItems,
      maxInFlightItems = v.conwipLimit.maxInFlightItems,
      pendingBreakpointItems = v.pendingBreakpointItems,
      phase = v.phase,
      recordExists = v.recordExists,
      scannedItems = v.scannedItems,
      tombstoned = v.tombstoned,
      tombstoneTimerActive = v.tombstoneTimerActive,
      uncertainHeldItems = v.uncertainHeldItems
    )

  override protected def driveAdvanceFeederCursor(w: Witness): ExecutionResult = {
    val s = w.state
    val seeded = seedEntity(
      testKit,
      SeedSpec(
        phase = s.phase,
        recordExists = s.recordExists,
        tombstoned = s.tombstoned,
        tombstoneTimerActive = s.tombstoneTimerActive,
        feederBlockedBy = s.feederBlockedBy,
        maxInFlightItems = s.maxInFlightItems,
        inFlightItems = s.inFlightItems,
        uncertainHeldItems = s.uncertainHeldItems,
        pendingBreakpointItems = s.pendingBreakpointItems,
        completedItems = s.completedItems,
        failedItems = s.failedItems,
        scannedItems = s.scannedItems,
        dispatchedItems = s.dispatchedItems,
        businessRejectedItems = s.businessRejectedItems,
        activeWipItems = s.activeWipItems
      ),
      finiteTotalCapAtScanned = w.finiteTotalExceeded
    )
    val before  = toSnapshot(queryView(testKit, seeded.ref))
    val itemKey = if (w.itemAlreadyProcessed) seeded.firstProcessedItemKey else "tck-fresh-item"
    val entry   = FeederItemEntry(itemKey, w.actualItems, math.max(0L, w.actualItems) * 10L, math.max(0L, w.actualItems) * 16L, FeederCursor(itemKey, 99L))
    val feederOutcome: FeederAdvanceOutcome = w.outcomeKind match {
      case "Dispatched" =>
        FeederAdvanceOutcome.Dispatched(
          batchId = ProcessBatchId("tck-batch-new"),
          upperBoundItems = w.upperBoundItems,
          upperBoundBytes = None,
          entry = entry
        )
      case "BusinessRejected" =>
        FeederAdvanceOutcome.BusinessRejected(
          entry = entry,
          reason = CoreRejectCodes.harmless("TCK_BIZ_REJECT")
        )
      case "NotAccepted" =>
        val blk = w.blockedReason match {
          case "FirstAreaFull" => FeederBlockedBy.FirstAreaFull
          case _               => FeederBlockedBy.Conwip
        }
        FeederAdvanceOutcome.NotAccepted(blk, CoreRejectCodes.harmless(CoreRejectCodes.WorkOrderConwipLimitReached))
      case "Starved" =>
        FeederAdvanceOutcome.Starved
      case other =>
        throw new IllegalStateException(s"Unsupported outcomeKind: $other")
    }

    val probe = testKit.createTestProbe[Either[RejectCode, WorkOrderMutationReply]]()
    seeded.ref ! WorkOrderCommand.AdvanceFeederCursorCommand(feederOutcome, probe.ref)
    val outcome = probe.receiveMessage() match {
      case Left(err) => Outcome.Rejected(err.businessCode)
      case Right(reply) =>
        reply.emittedEvent match {
          case Some(ev) => Outcome.Emitted(ev)
          case None     => Outcome.SucceededEmpty
        }
    }
    val after = toSnapshot(queryView(testKit, seeded.ref))
    testKit.stop(seeded.ref)
    ExecutionResult(before, outcome, after)
  }
}

final class WorkOrderUpdateConwipContractDriverSpec
    extends WorkOrderUpdateConwipEarsContractSpec
    with BeforeAndAfterAll {
  import WorkOrderContractTckHarness._
  import WorkOrderUpdateConwipEarsContract._

  private val testKit = newTestKit()

  override protected def afterAll(): Unit = {
    testKit.shutdownTestKit()
    super.afterAll()
  }

  private def toSnapshot(v: WorkOrderView): StateSnapshot =
    StateSnapshot(
      activeWipItems = v.activeWipItems,
      businessRejectedItems = v.businessRejectedItems,
      completedItems = v.completedItems,
      dispatchedItems = v.dispatchedItems,
      failedItems = v.failedItems,
      feederBlockedBy = v.feederBlockedBy.name,
      inFlightItems = v.inFlightItems,
      maxInFlightItems = v.conwipLimit.maxInFlightItems,
      pendingBreakpointItems = v.pendingBreakpointItems,
      phase = v.phase,
      recordExists = v.recordExists,
      scannedItems = v.scannedItems,
      tombstoned = v.tombstoned,
      tombstoneTimerActive = v.tombstoneTimerActive,
      uncertainHeldItems = v.uncertainHeldItems
    )

  override protected def driveUpdateConwip(w: Witness): ExecutionResult = {
    val s = w.state
    val seeded = seedEntity(
      testKit,
      SeedSpec(
        phase = s.phase,
        recordExists = s.recordExists,
        tombstoned = s.tombstoned,
        tombstoneTimerActive = s.tombstoneTimerActive,
        feederBlockedBy = s.feederBlockedBy,
        maxInFlightItems = s.maxInFlightItems,
        inFlightItems = s.inFlightItems,
        uncertainHeldItems = s.uncertainHeldItems,
        pendingBreakpointItems = s.pendingBreakpointItems,
        completedItems = s.completedItems,
        failedItems = s.failedItems,
        scannedItems = s.scannedItems,
        dispatchedItems = s.dispatchedItems,
        businessRejectedItems = s.businessRejectedItems,
        activeWipItems = s.activeWipItems
      )
    )
    val before = toSnapshot(queryView(testKit, seeded.ref))
    val probe  = testKit.createTestProbe[Either[RejectCode, WorkOrderMutationReply]]()
    seeded.ref ! WorkOrderCommand.UpdateConwipCommand(
      countsTowardConservation = w.countsTowardConservation,
      deltaInFlightItems = w.deltaInFlight,
      deltaUncertainHeldItems = w.deltaUncertainHeld,
      deltaPendingBreakpointItems = w.deltaPendingBreakpoint,
      deltaCompletedItems = w.deltaCompleted,
      deltaFailedItems = w.deltaFailed,
      deltaInFlightAmountMinor = w.deltaInFlight * 10L,
      deltaUncertainHeldAmountMinor = w.deltaUncertainHeld * 10L,
      deltaPendingBreakpointAmountMinor = w.deltaPendingBreakpoint * 10L,
      deltaCompletedAmountMinor = w.deltaCompleted * 10L,
      deltaFailedAmountMinor = w.deltaFailed * 10L,
      deltaActiveWipBytes = 0L,
      replyTo = probe.ref
    )
    val outcome = probe.receiveMessage() match {
      case Left(err) => Outcome.Rejected(err.businessCode)
      case Right(reply) =>
        reply.emittedEvent match {
          case Some(ev) => Outcome.Emitted(ev)
          case None     => Outcome.SucceededEmpty
        }
    }
    val after = toSnapshot(queryView(testKit, seeded.ref))
    testKit.stop(seeded.ref)
    ExecutionResult(before, outcome, after)
  }
}

final class WorkOrderTombstoneTimerTickContractDriverSpec
    extends WorkOrderTombstoneTimerTickEarsContractSpec
    with BeforeAndAfterAll {
  import WorkOrderContractTckHarness._
  import WorkOrderTombstoneTimerTickEarsContract._

  private val testKit = newTestKit()

  override protected def afterAll(): Unit = {
    testKit.shutdownTestKit()
    super.afterAll()
  }

  private def toSnapshot(v: WorkOrderView): StateSnapshot =
    StateSnapshot(
      activeWipItems = v.activeWipItems,
      feederBlockedBy = v.feederBlockedBy.name,
      phase = v.phase,
      recordExists = v.recordExists,
      tombstoned = v.tombstoned,
      tombstoneTimerActive = v.tombstoneTimerActive
    )

  override protected def driveTombstoneTimerTick(w: Witness): ExecutionResult = {
    val s = w.state
    val seeded = seedEntity(
      testKit,
      SeedSpec(
        phase = s.phase,
        recordExists = s.recordExists,
        tombstoned = s.tombstoned,
        tombstoneTimerActive = s.tombstoneTimerActive,
        feederBlockedBy = s.feederBlockedBy,
        maxInFlightItems = math.max(1L, s.activeWipItems),
        inFlightItems = s.activeWipItems,
        dispatchedItems = s.activeWipItems,
        scannedItems = s.activeWipItems,
        activeWipItems = s.activeWipItems
      )
    )
    val before = toSnapshot(queryView(testKit, seeded.ref))
    if (w.gracePeriodElapsed) {
      seeded.clockMs.addAndGet(GracePeriodMillis)
    }
    seeded.ref ! WorkOrderCommand.TombstoneTimerTick
    val after = toSnapshot(queryView(testKit, seeded.ref))
    val outcome =
      if (!before.tombstoned && after.tombstoned) Outcome.Emitted("WorkOrderTombstoned")
      else Outcome.SucceededEmpty
    testKit.stop(seeded.ref)
    ExecutionResult(before, outcome, after)
  }
}

final class WorkOrderOnRecoveryCompletedContractDriverSpec
    extends WorkOrderOnRecoveryCompletedEarsContractSpec
    with BeforeAndAfterAll {
  import WorkOrderContractTckHarness._
  import WorkOrderOnRecoveryCompletedEarsContract._

  private val testKit = newTestKit()

  override protected def afterAll(): Unit = {
    testKit.shutdownTestKit()
    super.afterAll()
  }

  private def toSnapshot(v: WorkOrderView): StateSnapshot =
    StateSnapshot(
      activeWipItems = v.activeWipItems,
      feederBlockedBy = v.feederBlockedBy.name,
      phase = v.phase,
      recordExists = v.recordExists,
      tombstoned = v.tombstoned,
      tombstoneTimerActive = v.tombstoneTimerActive
    )

  override protected def driveOnRecoveryCompleted(w: Witness): ExecutionResult = {
    val s = w.state
    val seeded = seedEntity(
      testKit,
      SeedSpec(
        phase = s.phase,
        recordExists = s.recordExists,
        tombstoned = s.tombstoned,
        tombstoneTimerActive = s.tombstoneTimerActive,
        feederBlockedBy = s.feederBlockedBy,
        maxInFlightItems = math.max(1L, s.activeWipItems),
        inFlightItems = s.activeWipItems,
        dispatchedItems = s.activeWipItems,
        scannedItems = s.activeWipItems,
        activeWipItems = s.activeWipItems
      )
    )
    val before = toSnapshot(queryView(testKit, seeded.ref))
    testKit.stop(seeded.ref)

    // Real restart with production RecoveryCompleted signal handler
    val recovered = testKit.spawn(
      WorkOrderEntity(
        workOrderId = seeded.workOrderId,
        settings = seeded.settings,
        callbacks = WorkOrderCallbacks(),
        clock = () => Instant.ofEpochMilli(seeded.clockMs.get())
      )
    )
    val after = toSnapshot(queryView(testKit, recovered))
    val outcome =
      if (!before.tombstoneTimerActive && after.tombstoneTimerActive)
        Outcome.Transitioned("wo.tombstoneTimerActive", "true")
      else
        Outcome.SucceededEmpty
    testKit.stop(recovered)
    ExecutionResult(before, outcome, after)
  }
}

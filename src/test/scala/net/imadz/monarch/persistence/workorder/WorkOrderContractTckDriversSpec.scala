package net.imadz.monarch.persistence.workorder

import akka.actor.testkit.typed.scaladsl.ActorTestKit
import akka.actor.typed.ActorRef
import akka.persistence.testkit.SnapshotMeta
import akka.persistence.testkit.scaladsl.{EventSourcedBehaviorTestKit, SnapshotTestKit}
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
      maxInFlightBytes: Option[Long] = None,
      totalRegisteredItems: Option[Long] = None,
      totalRegisteredAmountMinor: Option[Long] = None,
      inFlightItems: Long = 0L,
      inFlightAmountMinor: Long = 0L,
      uncertainHeldItems: Long = 0L,
      uncertainHeldAmountMinor: Long = 0L,
      pendingBreakpointItems: Long = 0L,
      pendingBreakpointAmountMinor: Long = 0L,
      completedItems: Long = 0L,
      completedAmountMinor: Long = 0L,
      failedItems: Long = 0L,
      failedAmountMinor: Long = 0L,
      scannedItems: Long = 0L,
      scannedAmountMinor: Long = 0L,
      dispatchedItems: Long = 0L,
      dispatchedAmountMinor: Long = 0L,
      businessRejectedItems: Long = 0L,
      businessRejectedAmountMinor: Long = 0L,
      activeWipItems: Long = 0L,
      activeWipBytes: Long = 0L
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
  val ConflictActivationKey = ActivationKey("tck-act-key-conflict")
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
      seed: SeedSpec
  ): SeededEntity = {
    val woId    = WorkOrderId(s"wo-tck-${idCounter.getAndIncrement()}")
    val clockMs = new AtomicLong(1000000L)
    val limit   = WorkOrderConwipLimit.create(math.max(1L, seed.maxInFlightItems), seed.maxInFlightBytes).fold(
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

    val hasZeroItemNonZeroWip =
      seed.dispatchedItems == 0L &&
        (seed.activeWipBytes > 0L ||
          seed.inFlightAmountMinor > 0L ||
          seed.uncertainHeldAmountMinor > 0L ||
          seed.pendingBreakpointAmountMinor > 0L)

    if (seed.phase != "Uninitialized" && hasZeroItemNonZeroWip) {
      val nowMs = clockMs.get()
      val (actRecOpt, tombOpt) = seed.phase match {
        case "Active" =>
          (
            Some(
              ActivationRecord(
                activationKey = OriginalActivationKey,
                workOrderId = woId,
                paramFingerprint = OriginalFingerprint,
                phase = WorkOrderPhase.Active("running"),
                parentActivationKey = None
              )
            ),
            None
          )
        case "Held" =>
          (
            Some(
              ActivationRecord(
                activationKey = OriginalActivationKey,
                workOrderId = woId,
                paramFingerprint = OriginalFingerprint,
                phase = WorkOrderPhase.Held("operator-hold"),
                parentActivationKey = None
              )
            ),
            None
          )
        case "Terminal" =>
          (
            Some(
              ActivationRecord(
                activationKey = OriginalActivationKey,
                workOrderId = woId,
                paramFingerprint = OriginalFingerprint,
                phase = WorkOrderPhase.Terminal("seed-receipt", nowMs),
                parentActivationKey = None
              )
            ),
            None
          )
        case "Tombstoned" =>
          (
            None,
            Some(
              ActivationTombstone(
                activationKey = OriginalActivationKey,
                workOrderId = woId,
                paramFingerprint = OriginalFingerprint,
                terminalReceiptRef = "seed-receipt",
                terminalAtMillis = nowMs - GracePeriodMillis
              )
            )
          )
        case other =>
          throw new IllegalStateException(s"Unexpected snapshot-seeded phase: $other")
      }
      val blockedBy = seed.feederBlockedBy match {
        case "Conwip"        => FeederBlockedBy.Conwip
        case "FirstAreaFull" => FeederBlockedBy.FirstAreaFull
        case _               => FeederBlockedBy.None
      }
      val snapshotState = WorkOrderState(
        workOrderId = woId,
        activationRecord = actRecOpt,
        tombstone = tombOpt,
        conwipLimit = limit,
        feederBlockedBy = blockedBy,
        totalRegisteredItems = seed.totalRegisteredItems,
        totalRegisteredAmountMinor = seed.totalRegisteredAmountMinor,
        scannedItems = seed.scannedItems,
        scannedAmountMinor = seed.scannedAmountMinor,
        dispatchedItems = seed.dispatchedItems,
        dispatchedAmountMinor = seed.dispatchedAmountMinor,
        businessRejectedItems = seed.businessRejectedItems,
        businessRejectedAmountMinor = seed.businessRejectedAmountMinor,
        completedItems = seed.completedItems,
        completedAmountMinor = seed.completedAmountMinor,
        failedItems = seed.failedItems,
        failedAmountMinor = seed.failedAmountMinor,
        inFlightItems = seed.inFlightItems,
        inFlightAmountMinor = seed.inFlightAmountMinor,
        uncertainHeldItems = seed.uncertainHeldItems,
        uncertainHeldAmountMinor = seed.uncertainHeldAmountMinor,
        pendingBreakpointItems = seed.pendingBreakpointItems,
        pendingBreakpointAmountMinor = seed.pendingBreakpointAmountMinor,
        activeWipBytes = seed.activeWipBytes,
        updatedAtMillis = nowMs
      )
      SnapshotTestKit(testKit.system).persistForRecovery(
        WorkOrderEntity.persistenceIdFor(woId),
        (SnapshotMeta(1L, nowMs), snapshotState)
      )
      val ref = testKit.spawn(
        WorkOrderEntity.applyWithRecoveryMode(
          workOrderId = woId,
          settings = settings,
          callbacks = WorkOrderCallbacks(),
          clock = () => Instant.ofEpochMilli(clockMs.get()),
          autoArmOnRecovery = seed.tombstoneTimerActive
        )
      )
      return SeededEntity(woId, ref, clockMs, settings, firstProcessedItemKey = "seed-item-0")
    }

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
      ref ! WorkOrderCommand.ActivateWorkOrderCommand(
        request = ActivationRequest(OriginalActivationKey, woId, OriginalFingerprint, None),
        conwipLimit = Some(limit),
        totalRegisteredItems = seed.totalRegisteredItems,
        totalRegisteredAmountMinor = seed.totalRegisteredAmountMinor,
        replyTo = probe.ref
      )
      probe.receiveMessage() match {
        case Right(_)  => ()
        case Left(err) => throw new IllegalStateException(s"Seed activation failed: $err")
      }
    }

    def dispatchBatch(count: Long, amountMinor: Long, byteSize: Long): Unit = {
      val probe = testKit.createTestProbe[Either[RejectCode, WorkOrderMutationReply]]()
      val k     = nextKey()
      val ubBytes =
        if (seed.maxInFlightBytes.isDefined) Some(math.max(1L, byteSize))
        else None
      ref ! WorkOrderCommand.AdvanceFeederCursorCommand(
        outcome = FeederAdvanceOutcome.Dispatched(
          batchId = ProcessBatchId(s"seed-batch-$itemSeq"),
          upperBoundItems = count,
          upperBoundBytes = ubBytes,
          entry = FeederItemEntry(k, count, amountMinor, byteSize, FeederCursor(k, itemSeq))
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
        dFailed: Long = 0L,
        dInFlightAmt: Long,
        dUncertainAmt: Long = 0L,
        dPendingBpAmt: Long = 0L,
        dCompletedAmt: Long = 0L,
        dFailedAmt: Long = 0L,
        dBytes: Long = 0L
    ): Unit = {
      val probe = testKit.createTestProbe[Either[RejectCode, WorkOrderMutationReply]]()
      ref ! WorkOrderCommand.UpdateConwipCommand(
        countsTowardConservation = true,
        deltaInFlightItems = dInFlight,
        deltaUncertainHeldItems = dUncertain,
        deltaPendingBreakpointItems = dPendingBp,
        deltaCompletedItems = dCompleted,
        deltaFailedItems = dFailed,
        deltaInFlightAmountMinor = dInFlightAmt,
        deltaUncertainHeldAmountMinor = dUncertainAmt,
        deltaPendingBreakpointAmountMinor = dPendingBpAmt,
        deltaCompletedAmountMinor = dCompletedAmt,
        deltaFailedAmountMinor = dFailedAmt,
        deltaActiveWipBytes = dBytes,
        replyTo = probe.ref
      )
      probe.receiveMessage() match {
        case Right(_)  => ()
        case Left(err) => throw new IllegalStateException(s"Seed conwip update failed: $err")
      }
    }

    def seedTerminalCounters(count: Long, totalAmt: Long, asCompleted: Boolean): Unit = {
      var remaining    = count
      var remainingAmt = totalAmt
      val stepCap      = math.max(1L, seed.maxInFlightItems)
      while (remaining > 0L) {
        val chunk    = math.min(remaining, stepCap)
        val chunkAmt = remainingAmt
        remainingAmt = 0L
        dispatchBatch(chunk, chunkAmt, byteSize = 0L)
        if (asCompleted) {
          settleConwip(
            dInFlight = -chunk,
            dCompleted = chunk,
            dInFlightAmt = -chunkAmt,
            dCompletedAmt = chunkAmt
          )
        } else {
          settleConwip(
            dInFlight = -chunk,
            dFailed = chunk,
            dInFlightAmt = -chunkAmt,
            dFailedAmt = chunkAmt
          )
        }
        remaining -= chunk
      }
    }

    if (seed.phase != "Uninitialized") {
      activate()
      seedTerminalCounters(seed.completedItems, seed.completedAmountMinor, asCompleted = true)
      seedTerminalCounters(seed.failedItems, seed.failedAmountMinor, asCompleted = false)

      val targetActiveWip = seed.inFlightItems + seed.uncertainHeldItems + seed.pendingBreakpointItems
      if (targetActiveWip > 0L) {
        val activeAmt = seed.inFlightAmountMinor + seed.uncertainHeldAmountMinor + seed.pendingBreakpointAmountMinor
        dispatchBatch(targetActiveWip, activeAmt, seed.activeWipBytes)
        if (
          seed.uncertainHeldItems > 0L ||
          seed.pendingBreakpointItems > 0L ||
          seed.uncertainHeldAmountMinor > 0L ||
          seed.pendingBreakpointAmountMinor > 0L
        ) {
          settleConwip(
            dInFlight = -(seed.uncertainHeldItems + seed.pendingBreakpointItems),
            dUncertain = seed.uncertainHeldItems,
            dPendingBp = seed.pendingBreakpointItems,
            dInFlightAmt = -(seed.uncertainHeldAmountMinor + seed.pendingBreakpointAmountMinor),
            dUncertainAmt = seed.uncertainHeldAmountMinor,
            dPendingBpAmt = seed.pendingBreakpointAmountMinor
          )
        }
      }

      if (seed.businessRejectedItems > 0L) {
        val probe = testKit.createTestProbe[Either[RejectCode, WorkOrderMutationReply]]()
        val k     = nextKey()
        ref ! WorkOrderCommand.AdvanceFeederCursorCommand(
          outcome = FeederAdvanceOutcome.BusinessRejected(
            entry = FeederItemEntry(
              k,
              seed.businessRejectedItems,
              seed.businessRejectedAmountMinor,
              0L,
              FeederCursor(k, itemSeq)
            ),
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
      activeWipBytes = v.activeWipBytes,
      activeWipItems = v.activeWipItems,
      businessRejectedAmountMinor = v.businessRejectedAmountMinor,
      businessRejectedItems = v.businessRejectedItems,
      completedAmountMinor = v.completedAmountMinor,
      completedItems = v.completedItems,
      dispatchedAmountMinor = v.dispatchedAmountMinor,
      dispatchedItems = v.dispatchedItems,
      failedAmountMinor = v.failedAmountMinor,
      failedItems = v.failedItems,
      feederBlockedBy = v.feederBlockedBy.name,
      hasTotalRegisteredAmountMinor = v.totalRegisteredAmountMinor.isDefined,
      hasTotalRegisteredItems = v.totalRegisteredItems.isDefined,
      inFlightAmountMinor = v.inFlightAmountMinor,
      inFlightItems = v.inFlightItems,
      maxInFlightBytes = v.conwipLimit.maxInFlightBytes.getOrElse(1L),
      maxInFlightBytesEnabled = v.conwipLimit.maxInFlightBytes.isDefined,
      maxInFlightItems = v.conwipLimit.maxInFlightItems,
      pendingBreakpointAmountMinor = v.pendingBreakpointAmountMinor,
      pendingBreakpointItems = v.pendingBreakpointItems,
      phase = v.phase,
      recordExists = v.recordExists,
      scannedAmountMinor = v.scannedAmountMinor,
      scannedItems = v.scannedItems,
      tombstoned = v.tombstoned,
      tombstoneTimerActive = v.tombstoneTimerActive,
      totalRegisteredAmountMinor = v.totalRegisteredAmountMinor.getOrElse(0L),
      totalRegisteredItems = v.totalRegisteredItems.getOrElse(0L),
      uncertainHeldAmountMinor = v.uncertainHeldAmountMinor,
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
        maxInFlightBytes = if (s.maxInFlightBytesEnabled) Some(s.maxInFlightBytes) else None,
        totalRegisteredItems = if (s.hasTotalRegisteredItems) Some(s.totalRegisteredItems) else None,
        totalRegisteredAmountMinor = if (s.hasTotalRegisteredAmountMinor) Some(s.totalRegisteredAmountMinor) else None,
        inFlightItems = s.inFlightItems,
        inFlightAmountMinor = s.inFlightAmountMinor,
        uncertainHeldItems = s.uncertainHeldItems,
        uncertainHeldAmountMinor = s.uncertainHeldAmountMinor,
        pendingBreakpointItems = s.pendingBreakpointItems,
        pendingBreakpointAmountMinor = s.pendingBreakpointAmountMinor,
        completedItems = s.completedItems,
        completedAmountMinor = s.completedAmountMinor,
        failedItems = s.failedItems,
        failedAmountMinor = s.failedAmountMinor,
        scannedItems = s.scannedItems,
        scannedAmountMinor = s.scannedAmountMinor,
        dispatchedItems = s.dispatchedItems,
        dispatchedAmountMinor = s.dispatchedAmountMinor,
        businessRejectedItems = s.businessRejectedItems,
        businessRejectedAmountMinor = s.businessRejectedAmountMinor,
        activeWipItems = s.activeWipItems,
        activeWipBytes = s.activeWipBytes
      )
    )
    val before = toSnapshot(queryView(testKit, seeded.ref))
    val reqWoId =
      if (w.workOrderIdMatches) seeded.workOrderId
      else WorkOrderId(s"${seeded.workOrderId.value}-mismatch")
    val reqActKey = if (w.activationKeyMatches) OriginalActivationKey else ConflictActivationKey
    val fp        = if (w.paramMatches) OriginalFingerprint else ConflictFingerprint
    val reqLimitOrErr =
      if (w.reqMaxInFlightBytesEnabled) {
        WorkOrderConwipLimit.create(seeded.settings.conwipLimit.maxInFlightItems, Some(w.reqMaxInFlightBytes))
      } else {
        Right(seeded.settings.conwipLimit)
      }
    val outcome = reqLimitOrErr match {
      case Left(err) =>
        Outcome.Rejected(err.businessCode.takeWhile(_ != ':'))
      case Right(reqLimit) =>
        val probe = testKit.createTestProbe[Either[RejectCode, WorkOrderActivationReply]]()
        seeded.ref ! WorkOrderCommand.ActivateWorkOrderCommand(
          request = ActivationRequest(reqActKey, reqWoId, fp, None),
          conwipLimit = Some(reqLimit),
          totalRegisteredItems = Some(w.reqTotalRegisteredItems),
          totalRegisteredAmountMinor = Some(w.reqTotalRegisteredAmountMinor),
          replyTo = probe.ref
        )
        probe.receiveMessage() match {
          case Left(err) => Outcome.Rejected(err.businessCode)
          case Right(reply) =>
            reply.emittedEvent match {
              case Some(ev) => Outcome.Emitted(ev)
              case None     => Outcome.SucceededEmpty
            }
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
      activeWipBytes = v.activeWipBytes,
      activeWipItems = v.activeWipItems,
      feederBlockedBy = v.feederBlockedBy.name,
      inFlightAmountMinor = v.inFlightAmountMinor,
      inFlightItems = v.inFlightItems,
      maxInFlightItems = v.conwipLimit.maxInFlightItems,
      pendingBreakpointAmountMinor = v.pendingBreakpointAmountMinor,
      pendingBreakpointItems = v.pendingBreakpointItems,
      phase = v.phase,
      recordExists = v.recordExists,
      tombstoned = v.tombstoned,
      tombstoneTimerActive = v.tombstoneTimerActive,
      uncertainHeldAmountMinor = v.uncertainHeldAmountMinor,
      uncertainHeldItems = v.uncertainHeldItems
    )

  override protected def driveTransitionPhase(w: Witness): ExecutionResult = {
    val s         = w.state
    val activeAmt = s.inFlightAmountMinor + s.uncertainHeldAmountMinor + s.pendingBreakpointAmountMinor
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
        inFlightAmountMinor = s.inFlightAmountMinor,
        uncertainHeldItems = s.uncertainHeldItems,
        uncertainHeldAmountMinor = s.uncertainHeldAmountMinor,
        pendingBreakpointItems = s.pendingBreakpointItems,
        pendingBreakpointAmountMinor = s.pendingBreakpointAmountMinor,
        dispatchedItems = s.activeWipItems,
        dispatchedAmountMinor = activeAmt,
        scannedItems = s.activeWipItems,
        scannedAmountMinor = activeAmt,
        activeWipItems = s.activeWipItems,
        activeWipBytes = s.activeWipBytes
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
      activeWipBytes = v.activeWipBytes,
      activeWipItems = v.activeWipItems,
      feederBlockedBy = v.feederBlockedBy.name,
      inFlightAmountMinor = v.inFlightAmountMinor,
      pendingBreakpointAmountMinor = v.pendingBreakpointAmountMinor,
      phase = v.phase,
      recordExists = v.recordExists,
      tombstoned = v.tombstoned,
      tombstoneTimerActive = v.tombstoneTimerActive,
      uncertainHeldAmountMinor = v.uncertainHeldAmountMinor
    )

  override protected def driveCompactTombstone(w: Witness): ExecutionResult = {
    val s         = w.state
    val activeAmt = s.inFlightAmountMinor + s.uncertainHeldAmountMinor + s.pendingBreakpointAmountMinor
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
        inFlightAmountMinor = s.inFlightAmountMinor,
        uncertainHeldAmountMinor = s.uncertainHeldAmountMinor,
        pendingBreakpointAmountMinor = s.pendingBreakpointAmountMinor,
        dispatchedItems = s.activeWipItems,
        dispatchedAmountMinor = activeAmt,
        scannedItems = s.activeWipItems,
        scannedAmountMinor = activeAmt,
        activeWipItems = s.activeWipItems,
        activeWipBytes = s.activeWipBytes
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
      activeWipBytes = v.activeWipBytes,
      activeWipItems = v.activeWipItems,
      businessRejectedAmountMinor = v.businessRejectedAmountMinor,
      businessRejectedItems = v.businessRejectedItems,
      completedAmountMinor = v.completedAmountMinor,
      completedItems = v.completedItems,
      dispatchedAmountMinor = v.dispatchedAmountMinor,
      dispatchedItems = v.dispatchedItems,
      failedAmountMinor = v.failedAmountMinor,
      failedItems = v.failedItems,
      feederBlockedBy = v.feederBlockedBy.name,
      hasTotalRegisteredAmountMinor = v.totalRegisteredAmountMinor.isDefined,
      hasTotalRegisteredItems = v.totalRegisteredItems.isDefined,
      inFlightAmountMinor = v.inFlightAmountMinor,
      inFlightItems = v.inFlightItems,
      maxInFlightBytes = v.conwipLimit.maxInFlightBytes.getOrElse(1L),
      maxInFlightBytesEnabled = v.conwipLimit.maxInFlightBytes.isDefined,
      maxInFlightItems = v.conwipLimit.maxInFlightItems,
      pendingBreakpointAmountMinor = v.pendingBreakpointAmountMinor,
      pendingBreakpointItems = v.pendingBreakpointItems,
      phase = v.phase,
      recordExists = v.recordExists,
      scannedAmountMinor = v.scannedAmountMinor,
      scannedItems = v.scannedItems,
      tombstoned = v.tombstoned,
      tombstoneTimerActive = v.tombstoneTimerActive,
      totalRegisteredAmountMinor = v.totalRegisteredAmountMinor.getOrElse(0L),
      totalRegisteredItems = v.totalRegisteredItems.getOrElse(0L),
      uncertainHeldAmountMinor = v.uncertainHeldAmountMinor,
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
        maxInFlightBytes = if (s.maxInFlightBytesEnabled) Some(s.maxInFlightBytes) else None,
        totalRegisteredItems = if (s.hasTotalRegisteredItems) Some(s.totalRegisteredItems) else None,
        totalRegisteredAmountMinor = if (s.hasTotalRegisteredAmountMinor) Some(s.totalRegisteredAmountMinor) else None,
        inFlightItems = s.inFlightItems,
        inFlightAmountMinor = s.inFlightAmountMinor,
        uncertainHeldItems = s.uncertainHeldItems,
        uncertainHeldAmountMinor = s.uncertainHeldAmountMinor,
        pendingBreakpointItems = s.pendingBreakpointItems,
        pendingBreakpointAmountMinor = s.pendingBreakpointAmountMinor,
        completedItems = s.completedItems,
        completedAmountMinor = s.completedAmountMinor,
        failedItems = s.failedItems,
        failedAmountMinor = s.failedAmountMinor,
        scannedItems = s.scannedItems,
        scannedAmountMinor = s.scannedAmountMinor,
        dispatchedItems = s.dispatchedItems,
        dispatchedAmountMinor = s.dispatchedAmountMinor,
        businessRejectedItems = s.businessRejectedItems,
        businessRejectedAmountMinor = s.businessRejectedAmountMinor,
        activeWipItems = s.activeWipItems,
        activeWipBytes = s.activeWipBytes
      )
    )
    val before  = toSnapshot(queryView(testKit, seeded.ref))
    val itemKey = if (w.itemAlreadyProcessed) seeded.firstProcessedItemKey else "tck-fresh-item"
    val entry = FeederItemEntry(
      itemKey = itemKey,
      itemCount = w.actualItems,
      amountMinor = w.actualAmountMinor,
      byteSize = w.actualBytes,
      nextCursor = FeederCursor(itemKey, 99L)
    )
    val feederOutcome: FeederAdvanceOutcome = w.outcomeKind match {
      case "Dispatched" =>
        FeederAdvanceOutcome.Dispatched(
          batchId = ProcessBatchId("tck-batch-new"),
          upperBoundItems = w.upperBoundItems,
          upperBoundBytes = if (w.upperBoundBytesPresent) Some(w.upperBoundBytes) else None,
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
      activeWipBytes = v.activeWipBytes,
      activeWipItems = v.activeWipItems,
      businessRejectedAmountMinor = v.businessRejectedAmountMinor,
      businessRejectedItems = v.businessRejectedItems,
      completedAmountMinor = v.completedAmountMinor,
      completedItems = v.completedItems,
      dispatchedAmountMinor = v.dispatchedAmountMinor,
      dispatchedItems = v.dispatchedItems,
      failedAmountMinor = v.failedAmountMinor,
      failedItems = v.failedItems,
      feederBlockedBy = v.feederBlockedBy.name,
      hasTotalRegisteredAmountMinor = v.totalRegisteredAmountMinor.isDefined,
      hasTotalRegisteredItems = v.totalRegisteredItems.isDefined,
      inFlightAmountMinor = v.inFlightAmountMinor,
      inFlightItems = v.inFlightItems,
      maxInFlightBytes = v.conwipLimit.maxInFlightBytes.getOrElse(1L),
      maxInFlightBytesEnabled = v.conwipLimit.maxInFlightBytes.isDefined,
      maxInFlightItems = v.conwipLimit.maxInFlightItems,
      pendingBreakpointAmountMinor = v.pendingBreakpointAmountMinor,
      pendingBreakpointItems = v.pendingBreakpointItems,
      phase = v.phase,
      recordExists = v.recordExists,
      scannedAmountMinor = v.scannedAmountMinor,
      scannedItems = v.scannedItems,
      tombstoned = v.tombstoned,
      tombstoneTimerActive = v.tombstoneTimerActive,
      totalRegisteredAmountMinor = v.totalRegisteredAmountMinor.getOrElse(0L),
      totalRegisteredItems = v.totalRegisteredItems.getOrElse(0L),
      uncertainHeldAmountMinor = v.uncertainHeldAmountMinor,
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
        maxInFlightBytes = if (s.maxInFlightBytesEnabled) Some(s.maxInFlightBytes) else None,
        totalRegisteredItems = if (s.hasTotalRegisteredItems) Some(s.totalRegisteredItems) else None,
        totalRegisteredAmountMinor = if (s.hasTotalRegisteredAmountMinor) Some(s.totalRegisteredAmountMinor) else None,
        inFlightItems = s.inFlightItems,
        inFlightAmountMinor = s.inFlightAmountMinor,
        uncertainHeldItems = s.uncertainHeldItems,
        uncertainHeldAmountMinor = s.uncertainHeldAmountMinor,
        pendingBreakpointItems = s.pendingBreakpointItems,
        pendingBreakpointAmountMinor = s.pendingBreakpointAmountMinor,
        completedItems = s.completedItems,
        completedAmountMinor = s.completedAmountMinor,
        failedItems = s.failedItems,
        failedAmountMinor = s.failedAmountMinor,
        scannedItems = s.scannedItems,
        scannedAmountMinor = s.scannedAmountMinor,
        dispatchedItems = s.dispatchedItems,
        dispatchedAmountMinor = s.dispatchedAmountMinor,
        businessRejectedItems = s.businessRejectedItems,
        businessRejectedAmountMinor = s.businessRejectedAmountMinor,
        activeWipItems = s.activeWipItems,
        activeWipBytes = s.activeWipBytes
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
      deltaInFlightAmountMinor = w.deltaInFlightAmountMinor,
      deltaUncertainHeldAmountMinor = w.deltaUncertainHeldAmountMinor,
      deltaPendingBreakpointAmountMinor = w.deltaPendingBreakpointAmountMinor,
      deltaCompletedAmountMinor = w.deltaCompletedAmountMinor,
      deltaFailedAmountMinor = w.deltaFailedAmountMinor,
      deltaActiveWipBytes = w.deltaActiveWipBytes,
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
      activeWipBytes = v.activeWipBytes,
      activeWipItems = v.activeWipItems,
      feederBlockedBy = v.feederBlockedBy.name,
      inFlightAmountMinor = v.inFlightAmountMinor,
      pendingBreakpointAmountMinor = v.pendingBreakpointAmountMinor,
      phase = v.phase,
      recordExists = v.recordExists,
      tombstoned = v.tombstoned,
      tombstoneTimerActive = v.tombstoneTimerActive,
      uncertainHeldAmountMinor = v.uncertainHeldAmountMinor
    )

  override protected def driveTombstoneTimerTick(w: Witness): ExecutionResult = {
    val s         = w.state
    val activeAmt = s.inFlightAmountMinor + s.uncertainHeldAmountMinor + s.pendingBreakpointAmountMinor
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
        inFlightAmountMinor = s.inFlightAmountMinor,
        uncertainHeldAmountMinor = s.uncertainHeldAmountMinor,
        pendingBreakpointAmountMinor = s.pendingBreakpointAmountMinor,
        dispatchedItems = s.activeWipItems,
        dispatchedAmountMinor = activeAmt,
        scannedItems = s.activeWipItems,
        scannedAmountMinor = activeAmt,
        activeWipItems = s.activeWipItems,
        activeWipBytes = s.activeWipBytes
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
      activeWipBytes = v.activeWipBytes,
      activeWipItems = v.activeWipItems,
      feederBlockedBy = v.feederBlockedBy.name,
      inFlightAmountMinor = v.inFlightAmountMinor,
      pendingBreakpointAmountMinor = v.pendingBreakpointAmountMinor,
      phase = v.phase,
      recordExists = v.recordExists,
      tombstoned = v.tombstoned,
      tombstoneTimerActive = v.tombstoneTimerActive,
      uncertainHeldAmountMinor = v.uncertainHeldAmountMinor
    )

  override protected def driveOnRecoveryCompleted(w: Witness): ExecutionResult = {
    val s         = w.state
    val activeAmt = s.inFlightAmountMinor + s.uncertainHeldAmountMinor + s.pendingBreakpointAmountMinor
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
        inFlightAmountMinor = s.inFlightAmountMinor,
        uncertainHeldAmountMinor = s.uncertainHeldAmountMinor,
        pendingBreakpointAmountMinor = s.pendingBreakpointAmountMinor,
        dispatchedItems = s.activeWipItems,
        dispatchedAmountMinor = activeAmt,
        scannedItems = s.activeWipItems,
        scannedAmountMinor = activeAmt,
        activeWipItems = s.activeWipItems,
        activeWipBytes = s.activeWipBytes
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

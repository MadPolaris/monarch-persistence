package net.imadz.monarch.persistence.workorder

import akka.actor.testkit.typed.scaladsl.ActorTestKit
import akka.persistence.testkit.scaladsl.EventSourcedBehaviorTestKit
import com.typesafe.config.ConfigFactory
import net.imadz.monarch.domain._
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funsuite.AnyFunSuite

import java.time.Instant
import java.util.concurrent.atomic.{AtomicLong, AtomicReference}

final class WorkOrderEntitySpec extends AnyFunSuite with BeforeAndAfterAll {

  private val testKit: ActorTestKit = ActorTestKit(
    EventSourcedBehaviorTestKit.config
      .withFallback(ConfigFactory.load("workorder-reference.conf"))
      .withFallback(ConfigFactory.load())
  )

  private val idCounter = new AtomicLong(1L)

  override protected def afterAll(): Unit = {
    testKit.shutdownTestKit()
    super.afterAll()
  }

  private def mkSettings(maxItems: Long, maxBytes: Option[Long], graceMs: Long): WorkOrderSettings = {
    val limit = WorkOrderConwipLimit.create(maxItems, maxBytes).fold(e => fail(s"limit: $e"), identity)
    val policy = ActivationRetentionPolicy.create(graceMs).fold(e => fail(s"policy: $e"), identity)
    WorkOrderSettings.create(limit, policy, snapshotEvery = 50, keepNSnapshots = 2).fold(e => fail(s"settings: $e"), identity)
  }

  test("WorkOrderSettings.create fails closed on non-positive snapshotEvery or keepNSnapshots") {
    val limit  = WorkOrderConwipLimit.create(2L).fold(e => fail(s"$e"), identity)
    val policy = ActivationRetentionPolicy.create(1000L).fold(e => fail(s"$e"), identity)
    assert(
      WorkOrderSettings.create(limit, policy, snapshotEvery = 0, keepNSnapshots = 1) ==
        Left(RejectCode(RejectDisposition.Harmless, s"${WorkOrderRejectCodes.InvalidWorkOrderSettings}:snapshotEvery"))
    )
    assert(
      WorkOrderSettings.create(limit, policy, snapshotEvery = 10, keepNSnapshots = 0) ==
        Left(RejectCode(RejectDisposition.Harmless, s"${WorkOrderRejectCodes.InvalidWorkOrderSettings}:keepNSnapshots"))
    )
  }

  test("P3 5-state activation matrix, Held never auto-resumes, and bytes/items CONWIP with unblock callback") {
    val woId    = WorkOrderId(s"wo-e2e-${idCounter.getAndIncrement()}")
    val clockMs = new AtomicLong(2000000L)
    val unblockSeen = new AtomicReference[Option[(WorkOrderId, Long)]](None)
    val tombSeen    = new AtomicReference[Option[ActivationTombstone]](None)
    val settings    = mkSettings(maxItems = 2L, maxBytes = Some(100L), graceMs = 10000L)
    val callbacks = WorkOrderCallbacks(
      onConwipHeadroomReopened = (id, wip) => unblockSeen.set(Some((id, wip))),
      onTombstoned = t => tombSeen.set(Some(t))
    )

    val ref = testKit.spawn(WorkOrderEntity(woId, settings, callbacks, () => Instant.ofEpochMilli(clockMs.get())))

    // 1. Activate -> Created
    val actProbe = testKit.createTestProbe[Either[RejectCode, WorkOrderActivationReply]]()
    ref ! WorkOrderCommand.ActivateWorkOrderCommand(
      request = ActivationRequest(ActivationKey("k-1"), woId, "fp-1", Some(ActivationKey("parent-k-0"))),
      conwipLimit = None,
      totalRegisteredItems = Some(3L),
      totalRegisteredAmountMinor = Some(300L),
      replyTo = actProbe.ref
    )
    actProbe.receiveMessage() match {
      case Right(reply) =>
        assert(reply.outcome == ActivationOutcome.Created(woId, ActivationKey("k-1"), Some(ActivationKey("parent-k-0"))))
        assert(reply.emittedEvent == Some("WorkOrderActivated"))
        assert(reply.view.phase == "Active")
      case Left(err) => fail(s"Expected Created, got $err")
    }

    // 2. Dispatch 2 items (60 bytes) -> ActiveWip = 2, bytes = 60
    val mutProbe = testKit.createTestProbe[Either[RejectCode, WorkOrderMutationReply]]()
    ref ! WorkOrderCommand.AdvanceFeederCursorCommand(
      FeederAdvanceOutcome.Dispatched(
        batchId = ProcessBatchId("pb-1"),
        upperBoundItems = 2L,
        upperBoundBytes = Some(60L),
        entry = FeederItemEntry("i-1", 2L, 200L, 60L, FeederCursor("i-1", 1L))
      ),
      mutProbe.ref
    )
    mutProbe.receiveMessage() match {
      case Right(r) =>
        assert(r.emittedEvent == Some("FeederCursorAdvanced"))
        assert(r.view.activeWipItems == 2L)
        assert(r.view.activeWipBytes == 60L)
      case Left(err) => fail(s"Expected dispatch success, got $err")
    }

    // 3. Mark Feeder blocked by Conwip (cursor must NOT drift)
    ref ! WorkOrderCommand.AdvanceFeederCursorCommand(
      FeederAdvanceOutcome.NotAccepted(FeederBlockedBy.Conwip, CoreRejectCodes.harmless(CoreRejectCodes.WorkOrderConwipLimitReached)),
      mutProbe.ref
    )
    mutProbe.receiveMessage() match {
      case Right(r) =>
        assert(r.emittedEvent == Some("FeederCursorAdvanced"))
        assert(r.view.feederBlockedBy == FeederBlockedBy.Conwip)
        assert(r.view.feederCursor == FeederCursor("i-1", 1L))
      case Left(err) => fail(s"Expected Conwip block success, got $err")
    }

    // 4. Fork side-branch UpdateConwip (countsTowardConservation = false) -> noop
    ref ! WorkOrderCommand.UpdateConwipCommand(
      countsTowardConservation = false,
      deltaInFlightItems = -2L,
      deltaUncertainHeldItems = 0L,
      deltaPendingBreakpointItems = 0L,
      deltaCompletedItems = 2L,
      deltaFailedItems = 0L,
      replyTo = mutProbe.ref
    )
    mutProbe.receiveMessage() match {
      case Right(r) =>
        assert(r.emittedEvent == None)
        assert(r.view.activeWipItems == 2L)
        assert(r.view.feederBlockedBy == FeederBlockedBy.Conwip)
      case Left(err) => fail(s"Expected fork side-branch noop, got $err")
    }

    // 5. Real UpdateConwip releases 1 item -> unblocks Conwip and fires callback
    ref ! WorkOrderCommand.UpdateConwipCommand(
      countsTowardConservation = true,
      deltaInFlightItems = -1L,
      deltaUncertainHeldItems = 0L,
      deltaPendingBreakpointItems = 0L,
      deltaCompletedItems = 1L,
      deltaFailedItems = 0L,
      deltaInFlightAmountMinor = -100L,
      deltaCompletedAmountMinor = 100L,
      deltaActiveWipBytes = -30L,
      replyTo = mutProbe.ref
    )
    mutProbe.receiveMessage() match {
      case Right(r) =>
        assert(r.emittedEvent == Some("WorkOrderConwipUpdated"))
        assert(r.view.activeWipItems == 1L)
        assert(r.view.activeWipBytes == 30L)
        assert(r.view.feederBlockedBy == FeederBlockedBy.None)
        assert(unblockSeen.get() == Some((woId, 1L)))
      case Left(err) => fail(s"Expected conwip update success, got $err")
    }

    // 6. Byte upper bound overflow rejected with WORKORDER_CONWIP_LIMIT_REACHED
    ref ! WorkOrderCommand.AdvanceFeederCursorCommand(
      FeederAdvanceOutcome.Dispatched(
        batchId = ProcessBatchId("pb-byte-over"),
        upperBoundItems = 1L,
        upperBoundBytes = Some(80L),
        entry = FeederItemEntry("i-2", 1L, 100L, 80L, FeederCursor("i-2", 2L))
      ),
      mutProbe.ref
    )
    assert(mutProbe.receiveMessage() == Left(CoreRejectCodes.harmless(CoreRejectCodes.WorkOrderConwipLimitReached)))

    // 7. Transition to Held -> idempotent ActivateWorkOrder returns AlreadyHeld (never auto-resumes)
    ref ! WorkOrderCommand.TransitionPhaseCommand(WorkOrderPhaseTarget.ToHeld("manual-hold"), mutProbe.ref)
    mutProbe.receiveMessage() match {
      case Right(r) => assert(r.view.phase == "Held")
      case Left(e)  => fail(s"Expected Held, got $e")
    }

    ref ! WorkOrderCommand.ActivateWorkOrderCommand(
      request = ActivationRequest(ActivationKey("k-1"), woId, "fp-1", None),
      conwipLimit = None,
      totalRegisteredItems = None,
      totalRegisteredAmountMinor = None,
      replyTo = actProbe.ref
    )
    actProbe.receiveMessage() match {
      case Right(r) =>
        assert(r.outcome == ActivationOutcome.AlreadyHeld(woId, WorkOrderPhase.Held("manual-hold")))
        assert(r.emittedEvent == None)
        assert(r.view.phase == "Held")
      case Left(e) => fail(s"Expected AlreadyHeld, got $e")
    }

    // 8. Drain final item -> Transition to Terminal -> Tombstone via clock-skew re-arm + expiry (R-13)
    ref ! WorkOrderCommand.UpdateConwipCommand(
      countsTowardConservation = true,
      deltaInFlightItems = -1L,
      deltaUncertainHeldItems = 0L,
      deltaPendingBreakpointItems = 0L,
      deltaCompletedItems = 0L,
      deltaFailedItems = 1L,
      deltaInFlightAmountMinor = -100L,
      deltaFailedAmountMinor = 100L,
      deltaActiveWipBytes = -30L,
      replyTo = mutProbe.ref
    )
    mutProbe.receiveMessage() match {
      case Right(r) => assert(r.view.activeWipItems == 0L)
      case Left(e)  => fail(s"Expected drain success, got $e")
    }

    ref ! WorkOrderCommand.TransitionPhaseCommand(WorkOrderPhaseTarget.ToTerminal("receipt-final"), mutProbe.ref)
    mutProbe.receiveMessage() match {
      case Right(r) =>
        assert(r.view.phase == "Terminal")
        assert(r.view.tombstoneTimerActive)
      case Left(e) => fail(s"Expected Terminal, got $e")
    }

    // Early tick (clock skew: elapsed = 2000 < 10000) re-arms timer, does NOT tombstone
    clockMs.addAndGet(2000L)
    ref ! WorkOrderCommand.TombstoneTimerTick
    val snapProbe = testKit.createTestProbe[WorkOrderView]()
    ref ! WorkOrderCommand.GetWorkOrderSnapshot(snapProbe.ref)
    val midView = snapProbe.receiveMessage()
    assert(midView.phase == "Terminal")
    assert(!midView.tombstoned)
    assert(midView.tombstoneTimerActive)
    assert(tombSeen.get() == None)

    // Crash & restart in Terminal -> RecoveryCompleted re-arms tombstone timer (R-12)
    testKit.stop(ref)
    val recovered = testKit.spawn(WorkOrderEntity(woId, settings, callbacks, () => Instant.ofEpochMilli(clockMs.get())))
    recovered ! WorkOrderCommand.GetWorkOrderSnapshot(snapProbe.ref)
    val recView = snapProbe.receiveMessage()
    assert(recView.phase == "Terminal")
    assert(recView.tombstoneTimerActive)

    // Advance past grace period and deliver tick -> Tombstoned + callback fired
    clockMs.addAndGet(8000L)
    recovered ! WorkOrderCommand.TombstoneTimerTick
    recovered ! WorkOrderCommand.GetWorkOrderSnapshot(snapProbe.ref)
    val finalView = snapProbe.receiveMessage()
    assert(finalView.phase == "Tombstoned")
    assert(finalView.tombstoned)
    assert(!finalView.recordExists)
    assert(!finalView.tombstoneTimerActive)
    assert(
      tombSeen.get() == Some(
        ActivationTombstone(ActivationKey("k-1"), woId, "fp-1", "receipt-final", 2000000L)
      )
    )

    // ActivateWorkOrder after tombstone returns AlreadyTerminal(fromTombstone = true)
    recovered ! WorkOrderCommand.ActivateWorkOrderCommand(
      request = ActivationRequest(ActivationKey("k-1"), woId, "fp-1", None),
      conwipLimit = None,
      totalRegisteredItems = None,
      totalRegisteredAmountMinor = None,
      replyTo = actProbe.ref
    )
    actProbe.receiveMessage() match {
      case Right(r) =>
        assert(r.outcome == ActivationOutcome.AlreadyTerminal(woId, "receipt-final", fromTombstone = true))
        assert(r.emittedEvent == None)
      case Left(e) => fail(s"Expected AlreadyTerminal(fromTombstone=true), got $e")
    }

    testKit.stop(recovered)
  }

  test("Fail-closed on byte CONWIP upperBoundBytes=None, positive deltaActiveWipBytes, byte-blocked unblock, and activation identity mismatches") {
    val woId        = WorkOrderId(s"wo-adv-${idCounter.getAndIncrement()}")
    val clockMs     = new AtomicLong(3000000L)
    val unblockSeen = new AtomicReference[Option[(WorkOrderId, Long)]](None)
    val settings    = mkSettings(maxItems = 3L, maxBytes = Some(100L), graceMs = 5000L)
    val callbacks   = WorkOrderCallbacks(onConwipHeadroomReopened = (id, wip) => unblockSeen.set(Some((id, wip))))
    val ref         = testKit.spawn(WorkOrderEntity(woId, settings, callbacks, () => Instant.ofEpochMilli(clockMs.get())))

    val actProbe = testKit.createTestProbe[Either[RejectCode, WorkOrderActivationReply]]()
    val mutProbe = testKit.createTestProbe[Either[RejectCode, WorkOrderMutationReply]]()

    // 1. Activate with mismatched workOrderId -> fail-closed WORKORDER_ACTIVATION_PARAM_CONFLICT
    ref ! WorkOrderCommand.ActivateWorkOrderCommand(
      request = ActivationRequest(ActivationKey("k-adv"), WorkOrderId("wo-other"), "fp-adv", None),
      conwipLimit = None,
      totalRegisteredItems = None,
      totalRegisteredAmountMinor = None,
      replyTo = actProbe.ref
    )
    assert(actProbe.receiveMessage() == Left(CoreRejectCodes.harmless(CoreRejectCodes.WorkOrderActivationParamConflict)))

    // 1b. Activate with negative totalRegisteredItems or totalRegisteredAmountMinor -> fail-closed WO_COUNT_MISMATCH
    ref ! WorkOrderCommand.ActivateWorkOrderCommand(
      request = ActivationRequest(ActivationKey("k-adv"), woId, "fp-adv", None),
      conwipLimit = None,
      totalRegisteredItems = Some(-5L),
      totalRegisteredAmountMinor = Some(100L),
      replyTo = actProbe.ref
    )
    assert(actProbe.receiveMessage() == Left(CoreRejectCodes.harmless(CoreRejectCodes.WoCountMismatch)))

    ref ! WorkOrderCommand.ActivateWorkOrderCommand(
      request = ActivationRequest(ActivationKey("k-adv"), woId, "fp-adv", None),
      conwipLimit = None,
      totalRegisteredItems = Some(10L),
      totalRegisteredAmountMinor = Some(-1L),
      replyTo = actProbe.ref
    )
    assert(actProbe.receiveMessage() == Left(CoreRejectCodes.harmless(CoreRejectCodes.WoCountMismatch)))

    val snapProbe = testKit.createTestProbe[WorkOrderView]()
    ref ! WorkOrderCommand.GetWorkOrderSnapshot(snapProbe.ref)
    val uninitView = snapProbe.receiveMessage()
    assert(uninitView.phase == "Uninitialized")
    assert(!uninitView.recordExists)

    // Valid activation
    ref ! WorkOrderCommand.ActivateWorkOrderCommand(
      request = ActivationRequest(ActivationKey("k-adv"), woId, "fp-adv", None),
      conwipLimit = None,
      totalRegisteredItems = None,
      totalRegisteredAmountMinor = None,
      replyTo = actProbe.ref
    )
    actProbe.receiveMessage() match {
      case Right(r) => assert(r.outcome == ActivationOutcome.Created(woId, ActivationKey("k-adv"), None))
      case Left(e)  => fail(s"Expected Created, got $e")
    }

    // 2. Duplicate activation with same fingerprint but different activationKey -> fail-closed WORKORDER_ACTIVATION_PARAM_CONFLICT
    ref ! WorkOrderCommand.ActivateWorkOrderCommand(
      request = ActivationRequest(ActivationKey("k-different"), woId, "fp-adv", None),
      conwipLimit = None,
      totalRegisteredItems = None,
      totalRegisteredAmountMinor = None,
      replyTo = actProbe.ref
    )
    assert(actProbe.receiveMessage() == Left(CoreRejectCodes.harmless(CoreRejectCodes.WorkOrderActivationParamConflict)))

    // 3. Dispatched with maxInFlightBytes = Some(100) but upperBoundBytes = None -> fail-closed INVALID_PULL_BUDGET
    ref ! WorkOrderCommand.AdvanceFeederCursorCommand(
      FeederAdvanceOutcome.Dispatched(
        batchId = ProcessBatchId("pb-no-byte-bound"),
        upperBoundItems = 1L,
        upperBoundBytes = None,
        entry = FeederItemEntry("i-no-bound", 1L, 10L, 999L, FeederCursor("i-no-bound", 1L))
      ),
      mutProbe.ref
    )
    assert(mutProbe.receiveMessage() == Left(CoreRejectCodes.harmless(CoreRejectCodes.InvalidPullBudget)))

    // 4. Fill byte ceiling (2 items, 100 bytes == maxInFlightBytes) and mark Conwip blocked
    ref ! WorkOrderCommand.AdvanceFeederCursorCommand(
      FeederAdvanceOutcome.Dispatched(
        batchId = ProcessBatchId("pb-full-bytes"),
        upperBoundItems = 2L,
        upperBoundBytes = Some(100L),
        entry = FeederItemEntry("i-full", 2L, 200L, 100L, FeederCursor("i-full", 1L))
      ),
      mutProbe.ref
    )
    mutProbe.receiveMessage() match {
      case Right(r) =>
        assert(r.view.activeWipItems == 2L)
        assert(r.view.activeWipBytes == 100L)
      case Left(e) => fail(s"Expected dispatch success, got $e")
    }

    ref ! WorkOrderCommand.AdvanceFeederCursorCommand(
      FeederAdvanceOutcome.NotAccepted(FeederBlockedBy.Conwip, CoreRejectCodes.harmless(CoreRejectCodes.WorkOrderConwipLimitReached)),
      mutProbe.ref
    )
    mutProbe.receiveMessage() match {
      case Right(r) => assert(r.view.feederBlockedBy == FeederBlockedBy.Conwip)
      case Left(e)  => fail(s"Expected Conwip block, got $e")
    }

    // 5. Positive deltaActiveWipBytes rejected with OUTCOME_CONSERVATION_BROKEN
    ref ! WorkOrderCommand.UpdateConwipCommand(
      countsTowardConservation = true,
      deltaInFlightItems = 0L,
      deltaUncertainHeldItems = 0L,
      deltaPendingBreakpointItems = 0L,
      deltaCompletedItems = 0L,
      deltaFailedItems = 0L,
      deltaActiveWipBytes = 10L,
      replyTo = mutProbe.ref
    )
    assert(mutProbe.receiveMessage() == Left(CoreRejectCodes.harmless(CoreRejectCodes.OutcomeConservationBroken)))

    // 6. Settling 1 item without freeing bytes (activeWipBytes remains 100 == maxInFlightBytes) must NOT clear Conwip block
    ref ! WorkOrderCommand.UpdateConwipCommand(
      countsTowardConservation = true,
      deltaInFlightItems = -1L,
      deltaUncertainHeldItems = 0L,
      deltaPendingBreakpointItems = 0L,
      deltaCompletedItems = 1L,
      deltaFailedItems = 0L,
      deltaInFlightAmountMinor = -100L,
      deltaCompletedAmountMinor = 100L,
      deltaActiveWipBytes = 0L,
      replyTo = mutProbe.ref
    )
    mutProbe.receiveMessage() match {
      case Right(r) =>
        assert(r.view.activeWipItems == 1L)
        assert(r.view.activeWipBytes == 100L)
        assert(r.view.feederBlockedBy == FeederBlockedBy.Conwip)
        assert(unblockSeen.get() == None)
      case Left(e) => fail(s"Expected byte-blocked conwip update, got $e")
    }

    // 7. Freeing bytes (100 -> 0) clears Conwip block and fires callback
    ref ! WorkOrderCommand.UpdateConwipCommand(
      countsTowardConservation = true,
      deltaInFlightItems = -1L,
      deltaUncertainHeldItems = 0L,
      deltaPendingBreakpointItems = 0L,
      deltaCompletedItems = 1L,
      deltaFailedItems = 0L,
      deltaInFlightAmountMinor = -100L,
      deltaCompletedAmountMinor = 100L,
      deltaActiveWipBytes = -100L,
      replyTo = mutProbe.ref
    )
    mutProbe.receiveMessage() match {
      case Right(r) =>
        assert(r.view.activeWipItems == 0L)
        assert(r.view.activeWipBytes == 0L)
        assert(r.view.feederBlockedBy == FeederBlockedBy.None)
        assert(unblockSeen.get() == Some((woId, 0L)))
      case Left(e) => fail(s"Expected unblock update, got $e")
    }

    // 8. Tombstone and verify mismatched activationKey against tombstone fails closed
    ref ! WorkOrderCommand.TransitionPhaseCommand(WorkOrderPhaseTarget.ToTerminal("rcpt-adv"), mutProbe.ref)
    mutProbe.receiveMessage() match {
      case Right(r) => assert(r.view.phase == "Terminal")
      case Left(e)  => fail(s"Expected Terminal, got $e")
    }
    clockMs.addAndGet(5000L)
    ref ! WorkOrderCommand.CompactTombstoneCommand(mutProbe.ref)
    mutProbe.receiveMessage() match {
      case Right(r) => assert(r.view.phase == "Tombstoned")
      case Left(e)  => fail(s"Expected Tombstoned, got $e")
    }

    ref ! WorkOrderCommand.ActivateWorkOrderCommand(
      request = ActivationRequest(ActivationKey("k-different"), woId, "fp-adv", None),
      conwipLimit = None,
      totalRegisteredItems = None,
      totalRegisteredAmountMinor = None,
      replyTo = actProbe.ref
    )
    assert(actProbe.receiveMessage() == Left(CoreRejectCodes.harmless(CoreRejectCodes.WorkOrderActivationParamConflict)))

    testKit.stop(ref)
  }
}

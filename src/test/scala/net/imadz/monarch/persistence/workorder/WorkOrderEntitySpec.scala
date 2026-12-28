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

  test("Step 3 hardening: boundary totals, Terminal idempotency, Feeder bounds/amounts, and BusinessRejected duplicate/counters") {
    val woZeroId = WorkOrderId(s"wo-zero-${idCounter.getAndIncrement()}")
    val clockMs  = new AtomicLong(4000000L)
    val settings = mkSettings(maxItems = 5L, maxBytes = Some(200L), graceMs = 5000L)
    val actProbe = testKit.createTestProbe[Either[RejectCode, WorkOrderActivationReply]]()
    val mutProbe = testKit.createTestProbe[Either[RejectCode, WorkOrderMutationReply]]()

    // 1. Zero totalRegisteredItems and totalRegisteredAmountMinor are valid boundaries (kills < -> <=)
    val zeroRef = testKit.spawn(WorkOrderEntity(woZeroId, settings, WorkOrderCallbacks(), () => Instant.ofEpochMilli(clockMs.get())))
    zeroRef ! WorkOrderCommand.ActivateWorkOrderCommand(
      request = ActivationRequest(ActivationKey("k-zero"), woZeroId, "fp-zero", None),
      conwipLimit = None,
      totalRegisteredItems = Some(0L),
      totalRegisteredAmountMinor = Some(0L),
      replyTo = actProbe.ref
    )
    actProbe.receiveMessage() match {
      case Right(r) =>
        assert(r.outcome == ActivationOutcome.Created(woZeroId, ActivationKey("k-zero"), None))
        assert(r.view.unscannedItems == Some(0L))
        assert(r.view.unscannedAmountMinor == Some(0L))
      case Left(e) => fail(s"Expected zero-total activation to succeed, got $e")
    }
    testKit.stop(zeroRef)

    // 2. Main entity for exact counters, Feeder boundaries, BusinessRejected duplicates, and Terminal AlreadyTerminal(fromTombstone=false)
    val woId = WorkOrderId(s"wo-harden-feed-${idCounter.getAndIncrement()}")
    val ref  = testKit.spawn(WorkOrderEntity(woId, settings, WorkOrderCallbacks(), () => Instant.ofEpochMilli(clockMs.get())))
    ref ! WorkOrderCommand.ActivateWorkOrderCommand(
      request = ActivationRequest(ActivationKey("k-hf"), woId, "fp-hf", None),
      conwipLimit = None,
      totalRegisteredItems = Some(5L),
      totalRegisteredAmountMinor = Some(300L),
      replyTo = actProbe.ref
    )
    actProbe.receiveMessage() match {
      case Right(r) => assert(r.view.phase == "Active")
      case Left(e)  => fail(s"Expected activation, got $e")
    }

    // 2a. upperBoundItems == 0 with valid upperBoundBytes -> InvalidPullBudget
    ref ! WorkOrderCommand.AdvanceFeederCursorCommand(
      FeederAdvanceOutcome.Dispatched(
        batchId = ProcessBatchId("pb-ub0"),
        upperBoundItems = 0L,
        upperBoundBytes = Some(10L),
        entry = FeederItemEntry("i-ub0", 1L, 10L, 10L, FeederCursor("i-ub0", 1L))
      ),
      mutProbe.ref
    )
    assert(mutProbe.receiveMessage() == Left(CoreRejectCodes.harmless(CoreRejectCodes.InvalidPullBudget)))

    // 2b. upperBoundBytes == Some(0L) with valid upperBoundItems -> InvalidPullBudget
    ref ! WorkOrderCommand.AdvanceFeederCursorCommand(
      FeederAdvanceOutcome.Dispatched(
        batchId = ProcessBatchId("pb-ubb0"),
        upperBoundItems = 1L,
        upperBoundBytes = Some(0L),
        entry = FeederItemEntry("i-ubb0", 1L, 10L, 0L, FeederCursor("i-ubb0", 1L))
      ),
      mutProbe.ref
    )
    assert(mutProbe.receiveMessage() == Left(CoreRejectCodes.harmless(CoreRejectCodes.InvalidPullBudget)))

    // 2c. Dispatched entry with negative amountMinor or negative byteSize -> InvalidPullBudget
    ref ! WorkOrderCommand.AdvanceFeederCursorCommand(
      FeederAdvanceOutcome.Dispatched(
        batchId = ProcessBatchId("pb-neg-amt"),
        upperBoundItems = 1L,
        upperBoundBytes = Some(10L),
        entry = FeederItemEntry("i-neg-amt", 1L, -1L, 0L, FeederCursor("i-neg-amt", 1L))
      ),
      mutProbe.ref
    )
    assert(mutProbe.receiveMessage() == Left(CoreRejectCodes.harmless(CoreRejectCodes.InvalidPullBudget)))

    ref ! WorkOrderCommand.AdvanceFeederCursorCommand(
      FeederAdvanceOutcome.Dispatched(
        batchId = ProcessBatchId("pb-neg-bytes"),
        upperBoundItems = 1L,
        upperBoundBytes = Some(10L),
        entry = FeederItemEntry("i-neg-bytes", 1L, 0L, -1L, FeederCursor("i-neg-bytes", 1L))
      ),
      mutProbe.ref
    )
    assert(mutProbe.receiveMessage() == Left(CoreRejectCodes.harmless(CoreRejectCodes.InvalidPullBudget)))

    // 2d. Dispatched entry with amountMinor == 0L and byteSize == 0L is valid boundary
    ref ! WorkOrderCommand.AdvanceFeederCursorCommand(
      FeederAdvanceOutcome.Dispatched(
        batchId = ProcessBatchId("pb-zero-amt-bytes"),
        upperBoundItems = 1L,
        upperBoundBytes = Some(10L),
        entry = FeederItemEntry("i-zero-ab", 1L, 0L, 0L, FeederCursor("i-zero-ab", 1L))
      ),
      mutProbe.ref
    )
    mutProbe.receiveMessage() match {
      case Right(r) =>
        assert(r.view.scannedItems == 1L)
        assert(r.view.unscannedItems == Some(4L))
        assert(r.view.scannedAmountMinor == 0L)
        assert(r.view.unscannedAmountMinor == Some(300L))
      case Left(e) => fail(s"Expected zero amount/byte dispatch to succeed, got $e")
    }

    // 2e. Dispatched entry with positive amountMinor=200 -> exact scanned/dispatched/inFlight/unscanned amounts
    ref ! WorkOrderCommand.AdvanceFeederCursorCommand(
      FeederAdvanceOutcome.Dispatched(
        batchId = ProcessBatchId("pb-200"),
        upperBoundItems = 1L,
        upperBoundBytes = Some(50L),
        entry = FeederItemEntry("i-200", 1L, 200L, 50L, FeederCursor("i-200", 2L))
      ),
      mutProbe.ref
    )
    mutProbe.receiveMessage() match {
      case Right(r) =>
        assert(r.view.scannedItems == 2L)
        assert(r.view.unscannedItems == Some(3L))
        assert(r.view.scannedAmountMinor == 200L)
        assert(r.view.unscannedAmountMinor == Some(100L))
        assert(r.view.dispatchedAmountMinor == 200L)
        assert(r.view.inFlightAmountMinor == 200L)
      case Left(e) => fail(s"Expected dispatch 200 to succeed, got $e")
    }

    // 2f. Exceeding totalRegisteredAmountMinor (200 + 150 > 300) -> WoCountMismatch
    ref ! WorkOrderCommand.AdvanceFeederCursorCommand(
      FeederAdvanceOutcome.Dispatched(
        batchId = ProcessBatchId("pb-over-amt"),
        upperBoundItems = 1L,
        upperBoundBytes = Some(10L),
        entry = FeederItemEntry("i-over-amt", 1L, 150L, 10L, FeederCursor("i-over-amt", 3L))
      ),
      mutProbe.ref
    )
    assert(mutProbe.receiveMessage() == Left(CoreRejectCodes.harmless(CoreRejectCodes.WoCountMismatch)))

    // 2g. BusinessRejected with negative amountMinor -> InvalidPullBudget
    ref ! WorkOrderCommand.AdvanceFeederCursorCommand(
      FeederAdvanceOutcome.BusinessRejected(
        entry = FeederItemEntry("i-br-neg", 1L, -1L, 0L, FeederCursor("i-br-neg", 3L)),
        reason = CoreRejectCodes.harmless("BIZ_ERR")
      ),
      mutProbe.ref
    )
    assert(mutProbe.receiveMessage() == Left(CoreRejectCodes.harmless(CoreRejectCodes.InvalidPullBudget)))

    // 2h. BusinessRejected with amountMinor == 0L is valid boundary, records itemKey, and rejects duplicate
    ref ! WorkOrderCommand.AdvanceFeederCursorCommand(
      FeederAdvanceOutcome.BusinessRejected(
        entry = FeederItemEntry("i-br-0", 1L, 0L, 0L, FeederCursor("i-br-0", 3L)),
        reason = CoreRejectCodes.harmless("BIZ_ERR")
      ),
      mutProbe.ref
    )
    mutProbe.receiveMessage() match {
      case Right(r) =>
        assert(r.view.businessRejectedItems == 1L)
        assert(r.view.businessRejectedAmountMinor == 0L)
        assert(r.view.scannedItems == 3L)
      case Left(e) => fail(s"Expected zero-amount BusinessRejected to succeed, got $e")
    }

    ref ! WorkOrderCommand.AdvanceFeederCursorCommand(
      FeederAdvanceOutcome.BusinessRejected(
        entry = FeederItemEntry("i-br-0", 1L, 0L, 0L, FeederCursor("i-br-0", 4L)),
        reason = CoreRejectCodes.harmless("BIZ_ERR")
      ),
      mutProbe.ref
    )
    assert(mutProbe.receiveMessage() == Left(CoreRejectCodes.harmless(CoreRejectCodes.FeederItemAlreadyProcessed)))

    // 2i. BusinessRejected reaching exact totalRegisteredAmountMinor boundary (200 + 100 == 300) succeeds & updates counters
    ref ! WorkOrderCommand.AdvanceFeederCursorCommand(
      FeederAdvanceOutcome.BusinessRejected(
        entry = FeederItemEntry("i-br-100", 1L, 100L, 0L, FeederCursor("i-br-100", 4L)),
        reason = CoreRejectCodes.harmless("BIZ_ERR")
      ),
      mutProbe.ref
    )
    mutProbe.receiveMessage() match {
      case Right(r) =>
        assert(r.view.scannedItems == 4L)
        assert(r.view.scannedAmountMinor == 300L)
        assert(r.view.unscannedItems == Some(1L))
        assert(r.view.unscannedAmountMinor == Some(0L))
        assert(r.view.businessRejectedItems == 2L)
        assert(r.view.businessRejectedAmountMinor == 100L)
      case Left(e) => fail(s"Expected exact-boundary BusinessRejected to succeed, got $e")
    }

    // 2j. Settle inFlight items & amounts and verify completed/failed/inFlight amount counters
    ref ! WorkOrderCommand.UpdateConwipCommand(
      countsTowardConservation = true,
      deltaInFlightItems = -2L,
      deltaUncertainHeldItems = 0L,
      deltaPendingBreakpointItems = 0L,
      deltaCompletedItems = 1L,
      deltaFailedItems = 1L,
      deltaInFlightAmountMinor = -200L,
      deltaCompletedAmountMinor = 120L,
      deltaFailedAmountMinor = 80L,
      deltaActiveWipBytes = -50L,
      replyTo = mutProbe.ref
    )
    mutProbe.receiveMessage() match {
      case Right(r) =>
        assert(r.view.activeWipItems == 0L)
        assert(r.view.inFlightAmountMinor == 0L)
        assert(r.view.completedAmountMinor == 120L)
        assert(r.view.failedAmountMinor == 80L)
      case Left(e) => fail(s"Expected settle to succeed, got $e")
    }

    // 2k. Transition to Terminal -> idempotent ActivateWorkOrder returns AlreadyTerminal(fromTombstone = false)
    ref ! WorkOrderCommand.TransitionPhaseCommand(WorkOrderPhaseTarget.ToTerminal("rcpt-hf"), mutProbe.ref)
    mutProbe.receiveMessage() match {
      case Right(r) => assert(r.view.phase == "Terminal")
      case Left(e)  => fail(s"Expected Terminal, got $e")
    }
    ref ! WorkOrderCommand.ActivateWorkOrderCommand(
      request = ActivationRequest(ActivationKey("k-hf"), woId, "fp-hf", None),
      conwipLimit = None,
      totalRegisteredItems = None,
      totalRegisteredAmountMinor = None,
      replyTo = actProbe.ref
    )
    actProbe.receiveMessage() match {
      case Right(r) =>
        assert(r.outcome == ActivationOutcome.AlreadyTerminal(woId, "rcpt-hf", fromTombstone = false))
        assert(r.emittedEvent == None)
      case Left(e) => fail(s"Expected AlreadyTerminal(fromTombstone=false), got $e")
    }

    testKit.stop(ref)
  }

  test("Step 3 hardening: isolated CONWIP item/amount/byte conservation guards, zero-delta checks, and unblock boundaries") {
    val woId     = WorkOrderId(s"wo-harden-conwip-${idCounter.getAndIncrement()}")
    val clockMs  = new AtomicLong(5000000L)
    val settings = mkSettings(maxItems = 3L, maxBytes = Some(100L), graceMs = 5000L)
    val actProbe = testKit.createTestProbe[Either[RejectCode, WorkOrderActivationReply]]()
    val mutProbe = testKit.createTestProbe[Either[RejectCode, WorkOrderMutationReply]]()

    val ref = testKit.spawn(WorkOrderEntity(woId, settings, WorkOrderCallbacks(), () => Instant.ofEpochMilli(clockMs.get())))
    ref ! WorkOrderCommand.ActivateWorkOrderCommand(
      request = ActivationRequest(ActivationKey("k-hc"), woId, "fp-hc", None),
      conwipLimit = None,
      totalRegisteredItems = None,
      totalRegisteredAmountMinor = None,
      replyTo = actProbe.ref
    )
    actProbe.receiveMessage() match {
      case Right(r) => assert(r.view.phase == "Active")
      case Left(e)  => fail(s"Expected activation, got $e")
    }

    // Dispatch 3 items (60 bytes, 300 amount) -> at maxInFlightItems == 3, activeWipBytes == 60
    ref ! WorkOrderCommand.AdvanceFeederCursorCommand(
      FeederAdvanceOutcome.Dispatched(
        batchId = ProcessBatchId("pb-hc-1"),
        upperBoundItems = 3L,
        upperBoundBytes = Some(60L),
        entry = FeederItemEntry("i-hc-1", 3L, 300L, 60L, FeederCursor("i-hc-1", 1L))
      ),
      mutProbe.ref
    )
    mutProbe.receiveMessage() match {
      case Right(r) =>
        assert(r.view.inFlightItems == 3L)
        assert(r.view.inFlightAmountMinor == 300L)
        assert(r.view.activeWipBytes == 60L)
      case Left(e) => fail(s"Expected dispatch, got $e")
    }

    // Mark Conwip blocked
    ref ! WorkOrderCommand.AdvanceFeederCursorCommand(
      FeederAdvanceOutcome.NotAccepted(FeederBlockedBy.Conwip, CoreRejectCodes.harmless(CoreRejectCodes.WorkOrderConwipLimitReached)),
      mutProbe.ref
    )
    mutProbe.receiveMessage() match {
      case Right(r) => assert(r.view.feederBlockedBy == FeederBlockedBy.Conwip)
      case Left(e)  => fail(s"Expected Conwip block, got $e")
    }

    // 1. Internal transfer inFlight -> uncertainHeld (1 item, 0 amount, -10 bytes):
    //    nextActiveWip == 3 == maxInFlightItems, activeWipBytes drops 60 -> 50 (< 100), MUST keep Conwip blocked!
    //    Also tests item-only + byte delta (kills #69, #78)
    ref ! WorkOrderCommand.UpdateConwipCommand(
      countsTowardConservation = true,
      deltaInFlightItems = -1L,
      deltaUncertainHeldItems = 1L,
      deltaPendingBreakpointItems = 0L,
      deltaCompletedItems = 0L,
      deltaFailedItems = 0L,
      deltaActiveWipBytes = -10L,
      replyTo = mutProbe.ref
    )
    mutProbe.receiveMessage() match {
      case Right(r) =>
        assert(r.emittedEvent == Some("WorkOrderConwipUpdated"))
        assert(r.view.activeWipItems == 3L)
        assert(r.view.inFlightItems == 2L)
        assert(r.view.uncertainHeldItems == 1L)
        assert(r.view.activeWipBytes == 50L)
        assert(r.view.feederBlockedBy == FeederBlockedBy.Conwip)
      case Left(e) => fail(s"Expected internal transfer to uncertainHeld, got $e")
    }

    // 2. Internal transfer inFlight -> pendingBreakpoint (item-only, 0 amount, 0 bytes) keeps Conwip blocked (kills #70, #134)
    ref ! WorkOrderCommand.UpdateConwipCommand(
      countsTowardConservation = true,
      deltaInFlightItems = -1L,
      deltaUncertainHeldItems = 0L,
      deltaPendingBreakpointItems = 1L,
      deltaCompletedItems = 0L,
      deltaFailedItems = 0L,
      replyTo = mutProbe.ref
    )
    mutProbe.receiveMessage() match {
      case Right(r) =>
        assert(r.emittedEvent == Some("WorkOrderConwipUpdated"))
        assert(r.view.activeWipItems == 3L)
        assert(r.view.inFlightItems == 1L)
        assert(r.view.pendingBreakpointItems == 1L)
        assert(r.view.feederBlockedBy == FeederBlockedBy.Conwip)
      case Left(e) => fail(s"Expected internal transfer to pendingBreakpoint, got $e")
    }

    // 3. Item-only isolated conservation failures (each with item sum == 0 and all other clauses false)
    //    3a. deltaCompletedItems < 0 only (kills #84)
    ref ! WorkOrderCommand.UpdateConwipCommand(true, 1L, 0L, 0L, -1L, 0L, replyTo = mutProbe.ref)
    assert(mutProbe.receiveMessage() == Left(CoreRejectCodes.harmless(CoreRejectCodes.OutcomeConservationBroken)))
    //    3b. deltaFailedItems < 0 only (kills #86)
    ref ! WorkOrderCommand.UpdateConwipCommand(true, 1L, 0L, 0L, 0L, -1L, replyTo = mutProbe.ref)
    assert(mutProbe.receiveMessage() == Left(CoreRejectCodes.harmless(CoreRejectCodes.OutcomeConservationBroken)))
    //    3c. inFlightItems + delta < 0 only (kills #89)
    ref ! WorkOrderCommand.UpdateConwipCommand(true, -2L, 0L, 0L, 2L, 0L, replyTo = mutProbe.ref)
    assert(mutProbe.receiveMessage() == Left(CoreRejectCodes.harmless(CoreRejectCodes.OutcomeConservationBroken)))
    //    3d. uncertainHeldItems + delta < 0 only (kills #92)
    ref ! WorkOrderCommand.UpdateConwipCommand(true, 0L, -2L, 0L, 2L, 0L, replyTo = mutProbe.ref)
    assert(mutProbe.receiveMessage() == Left(CoreRejectCodes.harmless(CoreRejectCodes.OutcomeConservationBroken)))
    //    3e. pendingBreakpointItems + delta < 0 only (kills #95)
    ref ! WorkOrderCommand.UpdateConwipCommand(true, 0L, 0L, -2L, 2L, 0L, replyTo = mutProbe.ref)
    assert(mutProbe.receiveMessage() == Left(CoreRejectCodes.harmless(CoreRejectCodes.OutcomeConservationBroken)))

    // 4. Amount-only isolated conservation failures (item deltas == 0, amount sum == 0)
    //    4a. deltaCompletedAmountMinor < 0 only (kills #103)
    ref ! WorkOrderCommand.UpdateConwipCommand(
      true, 0L, 0L, 0L, 0L, 0L,
      deltaInFlightAmountMinor = 10L, deltaCompletedAmountMinor = -10L,
      replyTo = mutProbe.ref
    )
    assert(mutProbe.receiveMessage() == Left(CoreRejectCodes.harmless(CoreRejectCodes.OutcomeConservationBroken)))
    //    4b. deltaFailedAmountMinor < 0 only (kills #105)
    ref ! WorkOrderCommand.UpdateConwipCommand(
      true, 0L, 0L, 0L, 0L, 0L,
      deltaInFlightAmountMinor = 10L, deltaFailedAmountMinor = -10L,
      replyTo = mutProbe.ref
    )
    assert(mutProbe.receiveMessage() == Left(CoreRejectCodes.harmless(CoreRejectCodes.OutcomeConservationBroken)))
    //    4c. inFlightAmountMinor + delta < 0 only (kills #108)
    ref ! WorkOrderCommand.UpdateConwipCommand(
      true, 0L, 0L, 0L, 0L, 0L,
      deltaInFlightAmountMinor = -400L, deltaCompletedAmountMinor = 400L,
      replyTo = mutProbe.ref
    )
    assert(mutProbe.receiveMessage() == Left(CoreRejectCodes.harmless(CoreRejectCodes.OutcomeConservationBroken)))
    //    4d. uncertainHeldAmountMinor + delta < 0 only (kills #111)
    ref ! WorkOrderCommand.UpdateConwipCommand(
      true, 0L, 0L, 0L, 0L, 0L,
      deltaUncertainHeldAmountMinor = -10L, deltaCompletedAmountMinor = 10L,
      replyTo = mutProbe.ref
    )
    assert(mutProbe.receiveMessage() == Left(CoreRejectCodes.harmless(CoreRejectCodes.OutcomeConservationBroken)))
    //    4e. pendingBreakpointAmountMinor + delta < 0 only (kills #114)
    ref ! WorkOrderCommand.UpdateConwipCommand(
      true, 0L, 0L, 0L, 0L, 0L,
      deltaPendingBreakpointAmountMinor = -10L, deltaCompletedAmountMinor = 10L,
      replyTo = mutProbe.ref
    )
    assert(mutProbe.receiveMessage() == Left(CoreRejectCodes.harmless(CoreRejectCodes.OutcomeConservationBroken)))

    // 5. Byte-only isolated conservation failures (activeWipBytes == 50, maxInFlightBytes == 100)
    //    5a. deltaActiveWipBytes > 0 only (50 + 10 = 60 <= 100) (kills #121)
    ref ! WorkOrderCommand.UpdateConwipCommand(true, 0L, 0L, 0L, 0L, 0L, deltaActiveWipBytes = 10L, replyTo = mutProbe.ref)
    assert(mutProbe.receiveMessage() == Left(CoreRejectCodes.harmless(CoreRejectCodes.OutcomeConservationBroken)))
    //    5b. activeWipBytes + delta < 0 only (50 - 60 = -10 < 0) (kills #122, #124)
    ref ! WorkOrderCommand.UpdateConwipCommand(true, 0L, 0L, 0L, 0L, 0L, deltaActiveWipBytes = -60L, replyTo = mutProbe.ref)
    assert(mutProbe.receiveMessage() == Left(CoreRejectCodes.harmless(CoreRejectCodes.OutcomeConservationBroken)))

    // 6. Move 1 item from uncertainHeld -> pendingBreakpoint (deltaInFlight == 0, item-only) (kills #130)
    //    Then move 2 items from pendingBreakpoint -> inFlight (inFlight: 1 + 2 = 3, mutated 1 - 2 = -1) (kills #87)
    ref ! WorkOrderCommand.UpdateConwipCommand(true, 0L, -1L, 1L, 0L, 0L, replyTo = mutProbe.ref)
    mutProbe.receiveMessage() match {
      case Right(r) =>
        assert(r.emittedEvent == Some("WorkOrderConwipUpdated"))
        assert(r.view.uncertainHeldItems == 0L)
        assert(r.view.pendingBreakpointItems == 2L)
      case Left(e) => fail(s"Expected uncertainHeld->pendingBp transfer, got $e")
    }

    ref ! WorkOrderCommand.UpdateConwipCommand(true, 2L, 0L, -2L, 0L, 0L, replyTo = mutProbe.ref)
    mutProbe.receiveMessage() match {
      case Right(r) =>
        assert(r.emittedEvent == Some("WorkOrderConwipUpdated"))
        assert(r.view.inFlightItems == 3L)
        assert(r.view.pendingBreakpointItems == 0L)
      case Left(e) => fail(s"Expected pendingBp->inFlight transfer, got $e")
    }

    // 7. Amount-only transfers & zero-delta checks (kills #106, #139, #141, #143, #145, #147)
    //    7a. inFlightAmount -> uncertainHeldAmount (300 -> 100 inFlight, 200 uncertain) (kills #143)
    ref ! WorkOrderCommand.UpdateConwipCommand(
      true, 0L, 0L, 0L, 0L, 0L,
      deltaInFlightAmountMinor = -200L, deltaUncertainHeldAmountMinor = 200L,
      replyTo = mutProbe.ref
    )
    mutProbe.receiveMessage() match {
      case Right(r) =>
        assert(r.emittedEvent == Some("WorkOrderConwipUpdated"))
        assert(r.view.inFlightAmountMinor == 100L)
        assert(r.view.uncertainHeldAmountMinor == 200L)
      case Left(e) => fail(s"Expected amount transfer to uncertain, got $e")
    }

    //    7b. uncertainHeldAmount -> inFlightAmount (100 + 200 = 300; mutated 100 - 200 = -100) (kills #106)
    ref ! WorkOrderCommand.UpdateConwipCommand(
      true, 0L, 0L, 0L, 0L, 0L,
      deltaInFlightAmountMinor = 200L, deltaUncertainHeldAmountMinor = -200L,
      replyTo = mutProbe.ref
    )
    mutProbe.receiveMessage() match {
      case Right(r) =>
        assert(r.emittedEvent == Some("WorkOrderConwipUpdated"))
        assert(r.view.inFlightAmountMinor == 300L)
        assert(r.view.uncertainHeldAmountMinor == 0L)
      case Left(e) => fail(s"Expected amount transfer back to inFlight, got $e")
    }

    //    7c. inFlightAmount -> uncertain -> pendingBp -> failed & completed (kills #139, #141, #145, #147)
    ref ! WorkOrderCommand.UpdateConwipCommand(
      true, 0L, 0L, 0L, 0L, 0L,
      deltaInFlightAmountMinor = -100L, deltaUncertainHeldAmountMinor = 100L,
      replyTo = mutProbe.ref
    )
    mutProbe.receiveMessage() match {
      case Right(r) => assert(r.emittedEvent == Some("WorkOrderConwipUpdated"))
      case Left(e)  => fail(s"Expected amount transfer, got $e")
    }
    ref ! WorkOrderCommand.UpdateConwipCommand(
      true, 0L, 0L, 0L, 0L, 0L,
      deltaUncertainHeldAmountMinor = -100L, deltaPendingBreakpointAmountMinor = 100L,
      replyTo = mutProbe.ref
    )
    mutProbe.receiveMessage() match {
      case Right(r) =>
        assert(r.emittedEvent == Some("WorkOrderConwipUpdated"))
        assert(r.view.pendingBreakpointAmountMinor == 100L)
      case Left(e) => fail(s"Expected uncertain->pendingBp amount transfer, got $e")
    }
    ref ! WorkOrderCommand.UpdateConwipCommand(
      true, 0L, 0L, 0L, 0L, 0L,
      deltaPendingBreakpointAmountMinor = -100L, deltaFailedAmountMinor = 100L,
      replyTo = mutProbe.ref
    )
    mutProbe.receiveMessage() match {
      case Right(r) =>
        assert(r.emittedEvent == Some("WorkOrderConwipUpdated"))
        assert(r.view.failedAmountMinor == 100L)
      case Left(e) => fail(s"Expected pendingBp->failed amount transfer, got $e")
    }
    ref ! WorkOrderCommand.UpdateConwipCommand(
      true, 0L, 0L, 0L, 0L, 0L,
      deltaInFlightAmountMinor = -100L, deltaCompletedAmountMinor = 100L,
      replyTo = mutProbe.ref
    )
    mutProbe.receiveMessage() match {
      case Right(r) =>
        assert(r.emittedEvent == Some("WorkOrderConwipUpdated"))
        assert(r.view.completedAmountMinor == 100L)
      case Left(e) => fail(s"Expected inFlight->completed amount transfer, got $e")
    }

    // 8. Item-only settle: inFlight -1, completed +1 (kills #136) -> activeWip 3 -> 2 (< 3) clears Conwip!
    ref ! WorkOrderCommand.UpdateConwipCommand(true, -1L, 0L, 0L, 1L, 0L, replyTo = mutProbe.ref)
    mutProbe.receiveMessage() match {
      case Right(r) =>
        assert(r.emittedEvent == Some("WorkOrderConwipUpdated"))
        assert(r.view.activeWipItems == 2L)
        assert(r.view.feederBlockedBy == FeederBlockedBy.None)
      case Left(e) => fail(s"Expected item-only settle, got $e")
    }

    // 9. Re-block Conwip while activeWipItems == 2 < 3 and activeWipBytes == 50 < 100, then do internal transfer
    //    with 0 byte change: nextActiveWip == activeWipItems && nextActiveWipBytes == activeWipBytes -> MUST NOT clear Conwip (kills #74, #76)
    ref ! WorkOrderCommand.AdvanceFeederCursorCommand(
      FeederAdvanceOutcome.NotAccepted(FeederBlockedBy.Conwip, CoreRejectCodes.harmless(CoreRejectCodes.WorkOrderConwipLimitReached)),
      mutProbe.ref
    )
    mutProbe.receiveMessage() match {
      case Right(r) => assert(r.view.feederBlockedBy == FeederBlockedBy.Conwip)
      case Left(e)  => fail(s"Expected Conwip re-block, got $e")
    }

    ref ! WorkOrderCommand.UpdateConwipCommand(true, -1L, 0L, 1L, 0L, 0L, replyTo = mutProbe.ref)
    mutProbe.receiveMessage() match {
      case Right(r) =>
        assert(r.emittedEvent == Some("WorkOrderConwipUpdated"))
        assert(r.view.activeWipItems == 2L)
        assert(r.view.activeWipBytes == 50L)
        assert(r.view.feederBlockedBy == FeederBlockedBy.Conwip)
      case Left(e) => fail(s"Expected internal transfer keeping Conwip blocked, got $e")
    }

    // 10. Byte-only update (all item & amount deltas == 0, deltaActiveWipBytes = -10L) emits event & unblocks Conwip (kills #128)
    ref ! WorkOrderCommand.UpdateConwipCommand(true, 0L, 0L, 0L, 0L, 0L, deltaActiveWipBytes = -10L, replyTo = mutProbe.ref)
    mutProbe.receiveMessage() match {
      case Right(r) =>
        assert(r.emittedEvent == Some("WorkOrderConwipUpdated"))
        assert(r.view.activeWipBytes == 40L)
        assert(r.view.feederBlockedBy == FeederBlockedBy.None)
      case Left(e) => fail(s"Expected byte-only update to emit event and unblock, got $e")
    }

    // 11. PendingBreakpoint-only settle to failed (deltaInFlight == 0, deltaUncertain == 0, deltaPendingBp == -1, deltaFailed == +1) (kills #132)
    ref ! WorkOrderCommand.UpdateConwipCommand(true, 0L, 0L, -1L, 0L, 1L, replyTo = mutProbe.ref)
    mutProbe.receiveMessage() match {
      case Right(r) =>
        assert(r.emittedEvent == Some("WorkOrderConwipUpdated"))
        assert(r.view.pendingBreakpointItems == 0L)
        assert(r.view.failedItems == 1L)
      case Left(e) => fail(s"Expected pendingBp->failed settle, got $e")
    }

    testKit.stop(ref)
  }
}

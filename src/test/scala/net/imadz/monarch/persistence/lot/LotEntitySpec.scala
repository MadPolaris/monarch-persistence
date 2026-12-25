package net.imadz.monarch.persistence.lot

import akka.actor.testkit.typed.scaladsl.ActorTestKit
import akka.persistence.testkit.scaladsl.EventSourcedBehaviorTestKit
import com.typesafe.config.ConfigFactory
import net.imadz.monarch.domain._
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funsuite.AnyFunSuite

import java.time.Instant
import java.util.concurrent.atomic.{AtomicInteger, AtomicLong}
import scala.concurrent.duration._

/** Focused unit, perturbation-table (R-14), recovery (R-12/R-13), and anti-regression (C-08..C-11)
  * tests for `LotEntity`. Zero weak assertions.
  */
final class LotEntitySpec extends AnyFunSuite with BeforeAndAfterAll {

  private val testKit = ActorTestKit(
    EventSourcedBehaviorTestKit.config
      .withFallback(ConfigFactory.load("lot-reference.conf"))
      .withFallback(ConfigFactory.load())
  )

  override protected def afterAll(): Unit = testKit.shutdownTestKit()

  private val seq = new AtomicInteger(1)
  private val validSig = "sig-ok"
  private val verifier: TokenProofVerifier = new TokenProofVerifier {
    override def verify(payload: Array[Byte], proof: IssuerProof, now: Instant): Boolean =
      proof.signatureBase64 == validSig
  }

  private val defaultSettings: LotSettings = LotSettings.create(
    decisionTimeout = 30.seconds,
    idempotencyWindowSize = 128,
    envelopeBudget = EnvelopeBudget.Default,
    verificationBudgetMaxRetries = 3,
    snapshotEvery = 50,
    keepNSnapshots = 2
  ).fold(err => throw new IllegalStateException(err.toString), identity)

  private def makeToken(
      woId: WorkOrderId,
      lotId: LotId,
      lotGen: Long = 1L,
      expiresAtMillis: Long = 2000000L,
      sig: String = validSig
  ): FencingToken =
    FencingToken(
      scope = LotTokenScope(woId, lotId, None),
      generations = TokenGenerations(1L, 1L, lotGen, 1L),
      expiresAt = Instant.ofEpochMilli(expiresAtMillis),
      proof = IssuerProof("cp-1", "k-1", "Ed25519", sig)
    )

  private def spawnLot(
      clockMs: AtomicLong = new AtomicLong(1000000L),
      callbacks: LotCallbacks = LotCallbacks(),
      settings: LotSettings = defaultSettings
  ): (OriginalLotId, LotId, WorkOrderId, akka.actor.typed.ActorRef[LotCommand]) = {
    val n      = seq.getAndIncrement()
    val origId = OriginalLotId(s"orig-unit-$n")
    val lotId  = LotId(s"lot-unit-$n")
    val woId   = WorkOrderId(s"wo-unit-$n")
    val ref = testKit.spawn(
      LotEntity(origId, lotId, woId, settings, verifier, callbacks, () => Instant.ofEpochMilli(clockMs.get()))
    )
    (origId, lotId, woId, ref)
  }

  private def ask(
      ref: akka.actor.typed.ActorRef[LotCommand],
      build: akka.actor.typed.ActorRef[Either[RejectCode, LotMutationReply]] => LotCommand
  ): Either[RejectCode, LotMutationReply] = {
    val probe = testKit.createTestProbe[Either[RejectCode, LotMutationReply]]()
    ref ! build(probe.ref)
    probe.receiveMessage()
  }

  test("LotSettings.create fails closed on every invalid parameter (§9.3)") {
    val badBudget = EnvelopeBudget.Default
    assert(
      LotSettings.create(0.seconds, 128, badBudget, 3, 50, 2) ==
        Left(CoreRejectCodes.harmless("LOT_INVALID_SETTINGS:decisionTimeout"))
    )
    assert(
      LotSettings.create(30.seconds, 0, badBudget, 3, 50, 2) ==
        Left(CoreRejectCodes.harmless("LOT_INVALID_SETTINGS:idempotencyWindowSize"))
    )
    assert(
      LotSettings.create(30.seconds, 128, badBudget, 0, 50, 2) ==
        Left(CoreRejectCodes.harmless("LOT_INVALID_SETTINGS:verificationBudgetMaxRetries"))
    )
    assert(
      LotSettings.create(30.seconds, 128, badBudget, 3, 0, 2) ==
        Left(CoreRejectCodes.harmless("LOT_INVALID_SETTINGS:snapshotEvery"))
    )
    assert(
      LotSettings.create(30.seconds, 128, badBudget, 3, 50, 0) ==
        Left(CoreRejectCodes.harmless("LOT_INVALID_SETTINGS:keepNSnapshots"))
    )
  }

  test("LotSerialization.validate fails closed when Lot bindings are missing or misbound") {
    val wrongConfig = ConfigFactory
      .parseString(
        """
          |akka.actor.serialization-bindings {
          |  "net.imadz.monarch.persistence.lot.LotEvent" = none
          |  "net.imadz.monarch.persistence.lot.LotState" = none
          |}
          |""".stripMargin
      )
      .withFallback(ConfigFactory.load("lot-reference.conf"))
    val bareKit = ActorTestKit("lot-ser-invalid", wrongConfig)
    try {
      assert(
        LotSerialization.validate(bareKit.system) ==
          Left(
            RejectCode(
              RejectDisposition.Harmless,
              s"${LotRejectCodes.SerializationBindingMissing}:LotEvent:unbound,LotState:akka.serialization.DisabledJavaSerializer"
            )
          )
      )
    } finally {
      bareKit.shutdownTestKit()
    }
  }

  test("R-14 Single-Field Perturbation Table: InitializeLot flips one guard field at a time") {
    val cases: Vector[(String, (WorkOrderId, LotId) => LotCommand.InitializeLotCommand => LotCommand.InitializeLotCommand, String)] = Vector(
      ("totalItems=0", (_, _) => _.copy(totalItems = 0L), CoreRejectCodes.InvalidLotTotals),
      ("totalAmountMinor=-1", (_, _) => _.copy(totalAmountMinor = -1L), CoreRejectCodes.InvalidLotTotals),
      ("badProof", (wo, lot) => _.copy(token = makeToken(wo, lot, sig = "bad")), CoreRejectCodes.InvalidIssuerProof),
      ("expiredToken", (wo, lot) => _.copy(token = makeToken(wo, lot, expiresAtMillis = 999999L)), CoreRejectCodes.TokenExpired),
      ("woScopeMismatch", (_, lot) => _.copy(token = makeToken(WorkOrderId("wo-other"), lot)), CoreRejectCodes.TokenScopeWorkOrderMismatch),
      ("lotScopeMismatch", (wo, _) => _.copy(token = makeToken(wo, LotId("lot-other"))), CoreRejectCodes.TokenScopeLotMismatch),
      ("lotGen=0", (wo, lot) => _.copy(token = makeToken(wo, lot, lotGen = 0L)), CoreRejectCodes.TokenGenerationRegression),
      ("envelopeExceeded", (_, _) => _.copy(envelopeBudgetOverride = Some(EnvelopeBudget.create(1L).fold(e => throw new IllegalStateException(e.toString), identity))), CoreRejectCodes.EnvelopeBudgetExceeded)
    )

    cases.foreach { case (label, mutate, expectedCode) =>
      val (_, lotId, woId, ref) = spawnLot()
      val res = ask(ref, replyTo => {
        val base = LotCommand.InitializeLotCommand(
          lotId = lotId,
          workOrderId = woId,
          totalItems = 10L,
          totalAmountMinor = 1000L,
          entryNodeId = NodeId("n-entry"),
          rootExecutionTokenId = ExecutionTokenId("exec-root"),
          token = makeToken(woId, lotId),
          replyTo = replyTo
        )
        mutate(woId, lotId)(base)
      })
      assert(res == Left(CoreRejectCodes.harmless(expectedCode)), s"Perturbation $label failed")
    }
  }

  test("R-14 Single-Field Perturbation Table: DispatchProcessBatch flips one guard field at a time") {
    val (_, lotId, woId, ref) = spawnLot()
    val initRes = ask(ref, r => LotCommand.InitializeLotCommand(lotId, woId, 10L, 1000L, NodeId("n1"), ExecutionTokenId("exec-1"), makeToken(woId, lotId), replyTo = r))
    initRes match {
      case Right(ok) => assert(ok.emittedEvents == Vector("LotInitialized"))
      case other     => fail(s"Unexpected init result: $other")
    }
    // Dispatch 4 items / 400 minor first so pb-1 is in-flight
    val firstDisp = ask(ref, r => LotCommand.DispatchProcessBatchCommand(ProcessBatchId("pb-1"), NodeId("n1"), ExecutionTokenId("exec-1"), 4L, 400L, replyTo = r))
    firstDisp match {
      case Right(ok) => assert(ok.view.inFlightItems == 4L && ok.view.inFlightAmountMinor == 400L)
      case other     => fail(s"Unexpected dispatch result: $other")
    }

    assert(
      ask(ref, r => LotCommand.DispatchProcessBatchCommand(ProcessBatchId("pb-2"), NodeId("n1"), ExecutionTokenId("exec-1"), 0L, 100L, replyTo = r)) ==
        Left(CoreRejectCodes.harmless(CoreRejectCodes.EmptyProcessBatch))
    )
    assert(
      ask(ref, r => LotCommand.DispatchProcessBatchCommand(ProcessBatchId("pb-2"), NodeId("n1"), ExecutionTokenId("exec-1"), 2L, -1L, replyTo = r)) ==
        Left(CoreRejectCodes.harmless(CoreRejectCodes.OutcomeConservationBroken))
    )
    assert(
      ask(ref, r => LotCommand.DispatchProcessBatchCommand(ProcessBatchId("pb-1"), NodeId("n1"), ExecutionTokenId("exec-1"), 2L, 100L, replyTo = r)) ==
        Left(CoreRejectCodes.harmless(CoreRejectCodes.DuplicateInFlightBatch))
    )
    assert(
      ask(ref, r => LotCommand.DispatchProcessBatchCommand(ProcessBatchId("pb-2"), NodeId("n1"), ExecutionTokenId("exec-bad"), 2L, 100L, replyTo = r)) ==
        Left(CoreRejectCodes.harmless(CoreRejectCodes.UnknownExecutionToken))
    )
    assert(
      ask(ref, r => LotCommand.DispatchProcessBatchCommand(ProcessBatchId("pb-2"), NodeId("n1"), ExecutionTokenId("exec-1"), 7L, 100L, replyTo = r)) ==
        Left(CoreRejectCodes.harmless(CoreRejectCodes.DispatchExceedsLotTotals))
    )
    assert(
      ask(ref, r => LotCommand.DispatchProcessBatchCommand(ProcessBatchId("pb-2"), NodeId("n1"), ExecutionTokenId("exec-1"), 2L, 601L, replyTo = r)) ==
        Left(CoreRejectCodes.harmless(CoreRejectCodes.DispatchExceedsLotTotals))
    )
  }

  test("R-14 Single-Field Perturbation Table: UpdateToken flips one guard field at a time") {
    val (_, lotId, woId, ref) = spawnLot()
    val _ = ask(ref, r => LotCommand.InitializeLotCommand(lotId, woId, 10L, 1000L, NodeId("n1"), ExecutionTokenId("exec-1"), makeToken(woId, lotId, lotGen = 2L), replyTo = r))

    assert(
      ask(ref, r => LotCommand.UpdateTokenCommand(UpdateToken(makeToken(woId, lotId, lotGen = 3L, sig = "bad")), r)) ==
        Left(CoreRejectCodes.harmless(CoreRejectCodes.InvalidIssuerProof))
    )
    assert(
      ask(ref, r => LotCommand.UpdateTokenCommand(UpdateToken(makeToken(woId, lotId, lotGen = 3L, expiresAtMillis = 999999L)), r)) ==
        Left(CoreRejectCodes.harmless(CoreRejectCodes.TokenExpired))
    )
    assert(
      ask(ref, r => LotCommand.UpdateTokenCommand(UpdateToken(makeToken(WorkOrderId("wo-bad"), lotId, lotGen = 3L)), r)) ==
        Left(CoreRejectCodes.harmless(CoreRejectCodes.TokenScopeWorkOrderMismatch))
    )
    assert(
      ask(ref, r => LotCommand.UpdateTokenCommand(UpdateToken(makeToken(woId, LotId("lot-bad"), lotGen = 3L)), r)) ==
        Left(CoreRejectCodes.harmless(CoreRejectCodes.TokenScopeLotMismatch))
    )
    assert(
      ask(ref, r => LotCommand.UpdateTokenCommand(UpdateToken(makeToken(woId, lotId, lotGen = 1L)), r)) ==
        Left(CoreRejectCodes.harmless(CoreRejectCodes.TokenGenerationRegression))
    )
  }

  test("C-08 / C-09 / C-10 / P0 atomic multi-event lock: entry breakpoint, orthogonal business hold, release & drain") {
    val trackedWaits = new AtomicInteger(0)
    val clearedWaits = new AtomicInteger(0)
    val callbacks = LotCallbacks(
      onTrackBreakpointWait = (_, _, _, _) => trackedWaits.incrementAndGet(),
      onClearBreakpointWait = (_, _, _) => clearedWaits.incrementAndGet()
    )
    val (_, lotId, woId, ref) = spawnLot(callbacks = callbacks)
    val entryHoldId = HoldId("bp-entry-1")

    // Atomic multi-event lock on entry breakpoint: Vector(LotInitialized, BreakpointDispatchParked)
    val initRes = ask(ref, r => LotCommand.InitializeLotCommand(
      lotId = lotId,
      workOrderId = woId,
      totalItems = 10L,
      totalAmountMinor = 5000L,
      entryNodeId = NodeId("n1"),
      rootExecutionTokenId = ExecutionTokenId("exec-1"),
      token = makeToken(woId, lotId),
      entryBreakpointRuleIds = Vector(BreakpointRuleId("r-1")),
      entryBreakpointHoldId = Some(entryHoldId),
      replyTo = r
    ))
    initRes match {
      case Right(ok) =>
        assert(ok.emittedEvents == Vector("LotInitialized", "BreakpointDispatchParked"))
        assert(ok.view.holdKind == "Breakpoint")
        assert(ok.view.pendingBreakpointItems == 10L)
        assert(trackedWaits.get() == 1)
      case other => fail(s"Unexpected initRes: $other")
    }

    // Add orthogonal business hold
    val bizHoldId = HoldId("biz-1")
    val attr = JudgeAttribution(JudgeId("j1"), RuleVersion("v1"), ReasonCode("RISK_REVIEW"))
    val holdRes = ask(ref, r => LotCommand.ApplyHoldCommand(lotId, bizHoldId, ReasonCode("RISK_REVIEW"), attr, r))
    holdRes match {
      case Right(ok) => assert(ok.view.holdKind == "Both" && ok.view.activeHoldsCount == 2L && ok.view.breakpointHoldsCount == 1L)
      case other     => fail(s"Unexpected holdRes: $other")
    }

    // C-08: ReleaseBreakpointHold rejects business hold, lotId mismatch, and amount mismatch; ReleaseHold rejects breakpoint hold
    assert(
      ask(ref, r => LotCommand.ReleaseBreakpointHoldCommand(LotId("lot-wrong"), entryHoldId, replyTo = r)) ==
        Left(CoreRejectCodes.harmless(LotRejectCodes.LotIdMismatch))
    )
    assert(
      ask(ref, r => LotCommand.ReleaseBreakpointHoldCommand(lotId, entryHoldId, expectedPendingAmountMinor = Some(999L), replyTo = r)) ==
        Left(CoreRejectCodes.harmless(CoreRejectCodes.OutcomeConservationBroken))
    )
    assert(
      ask(ref, r => LotCommand.ReleaseBreakpointHoldCommand(lotId, bizHoldId, replyTo = r)) ==
        Left(CoreRejectCodes.harmless(CoreRejectCodes.BreakpointHoldNotFound))
    )
    assert(
      ask(ref, r => LotCommand.ReleaseHoldCommand(lotId, entryHoldId, r)) ==
        Left(CoreRejectCodes.harmless(LotRejectCodes.BreakpointHoldReleaseRequired))
    )

    // Release breakpoint hold while business hold remains -> stays parked (C-10)
    val relBp = ask(ref, r => LotCommand.ReleaseBreakpointHoldCommand(lotId, entryHoldId, expectedPendingItems = Some(10L), expectedPendingAmountMinor = Some(5000L), replyTo = r))
    relBp match {
      case Right(ok) =>
        assert(ok.emittedEvents == Vector("LotHoldReleased"))
        assert(ok.view.holdKind == "Business")
        assert(ok.view.pendingBreakpointItems == 10L)
        assert(ok.view.inFlightItems == 0L)
        assert(clearedWaits.get() == 1)
      case other => fail(s"Unexpected relBp: $other")
    }

    // Release final business hold -> atomic drain Vector(LotHoldReleased, BreakpointDispatchReleased, ProcessBatchDispatched)
    val relBiz = ask(ref, r => LotCommand.ReleaseHoldCommand(lotId, bizHoldId, r))
    relBiz match {
      case Right(ok) =>
        assert(ok.emittedEvents == Vector("LotHoldReleased", "BreakpointDispatchReleased", "ProcessBatchDispatched"))
        assert(ok.view.holdKind == "None")
        assert(ok.view.pendingBreakpointItems == 0L)
        assert(ok.view.inFlightItems == 10L)
        assert(ok.view.historyVisitCount == 0L)
      case other => fail(s"Unexpected relBiz: $other")
    }
  }

  test("R-12 / R-13: DecisionTimeoutTick auto-rearms on clock skew, fires LotHeld on expiry, and recovers after crash") {
    val clockMs   = new AtomicLong(1000000L)
    val timedOutC = new AtomicInteger(0)
    val callbacks = LotCallbacks(onDecisionTimedOut = (_, _) => timedOutC.incrementAndGet())
    val (origId, lotId, woId, ref) = spawnLot(clockMs = clockMs, callbacks = callbacks)

    val _ = ask(ref, r => LotCommand.InitializeLotCommand(lotId, woId, 5L, 500L, NodeId("n-dec"), ExecutionTokenId("exec-1"), makeToken(woId, lotId, expiresAtMillis = 5000000L), replyTo = r))
    val _ = ask(ref, r => LotCommand.DispatchProcessBatchCommand(ProcessBatchId("pb-dec"), NodeId("n-dec"), ExecutionTokenId("exec-1"), 5L, 500L, isDecisionPoint = true, replyTo = r))

    // Arm decision point
    val awaitRes = ask(ref, r => LotCommand.AwaitDecisionPointCommand(ProcessBatchId("pb-dec"), r))
    awaitRes match {
      case Right(ok) =>
        assert(ok.view.decisionPending)
        assert(ok.view.decisionTimerActive)
      case other => fail(s"Unexpected awaitRes: $other")
    }

    // Early tick (clock skew: elapsed = 5s < 30s) -> auto-rearms, zero LotHeld emitted (R-13)
    clockMs.set(1005000L)
    val earlyTick = ask(ref, LotCommand.DecisionTimeoutTickProbe.apply)
    earlyTick match {
      case Right(ok) =>
        assert(ok.emittedEvents == Vector.empty)
        assert(ok.view.decisionPending)
        assert(ok.view.decisionTimerActive)
        assert(!ok.view.decisionTimedOut)
      case other => fail(s"Unexpected earlyTick: $other")
    }

    // Simulate JVM crash & restart on same persistenceId -> RecoveryCompleted re-arms timer & restores tokenFresh (R-12)
    testKit.stop(ref)
    val recovered = testKit.spawn(
      LotEntity(origId, lotId, woId, defaultSettings, verifier, callbacks, () => Instant.ofEpochMilli(clockMs.get()))
    )
    val snapProbe = testKit.createTestProbe[LotView]()
    recovered ! LotCommand.GetLotSnapshot(snapProbe.ref)
    val recView = snapProbe.receiveMessage()
    assert(recView.decisionPending)
    assert(recView.decisionTimerActive)
    assert(recView.tokenFresh)

    // Advance past 30s threshold -> emits LotHeld with decisionTimedOut = true
    clockMs.set(1035000L)
    val expiredTick = ask(recovered, LotCommand.DecisionTimeoutTickProbe.apply)
    expiredTick match {
      case Right(ok) =>
        assert(ok.emittedEvents == Vector("LotHeld"))
        assert(!ok.view.decisionPending)
        assert(!ok.view.decisionTimerActive)
        assert(ok.view.decisionTimedOut)
        assert(ok.view.holdKind == "Business")
        assert(timedOutC.get() == 1)
      case other => fail(s"Unexpected expiredTick: $other")
    }
  }

  test("REQ-3.3 / R-14: SettleFeedback enforces dual-dimension (items + amountMinor) S2 conservation across multiple in-flight batches") {
    val (_, lotId, woId, ref) = spawnLot()
    val _ = ask(ref, r => LotCommand.InitializeLotCommand(lotId, woId, 10L, 1000L, NodeId("n-1"), ExecutionTokenId("exec-1"), makeToken(woId, lotId), replyTo = r))
    val _ = ask(ref, r => LotCommand.DispatchProcessBatchCommand(ProcessBatchId("pb-1"), NodeId("n-1"), ExecutionTokenId("exec-1"), 4L, 400L, replyTo = r))
    val _ = ask(ref, r => LotCommand.DispatchProcessBatchCommand(ProcessBatchId("pb-2"), NodeId("n-1"), ExecutionTokenId("exec-1"), 6L, 600L, replyTo = r))

    val perturbationCases: Vector[(String, Long, Long, Boolean, String)] = Vector(
      ("batchItems > batch.itemCount (10 vs 4)", 10L, 400L, true, CoreRejectCodes.OutcomeConservationBroken),
      ("batchItems < batch.itemCount (2 vs 4)", 2L, 400L, true, CoreRejectCodes.OutcomeConservationBroken),
      ("batchAmountMinor > batch.amountMinor (99999 vs 400)", 4L, 99999L, true, CoreRejectCodes.OutcomeConservationBroken),
      ("batchAmountMinor < 0 (-1)", 4L, -1L, true, CoreRejectCodes.OutcomeConservationBroken),
      ("batchAmountMinor < batch.amountMinor (200 vs 400)", 4L, 200L, true, CoreRejectCodes.OutcomeConservationBroken),
      ("outcomeConserved = false", 4L, 400L, false, CoreRejectCodes.OutcomeConservationBroken)
    )
    perturbationCases.foreach { case (label, items, amt, conserved, expected) =>
      val res = ask(ref, r => LotCommand.SettleFeedbackCommand(
        feedbackId = FeedbackId(s"fb-bad-$label"),
        processBatchId = ProcessBatchId("pb-1"),
        nodeId = NodeId("n-1"),
        batchItems = items,
        batchAmountMinor = amt,
        settlementClass = SettlementClass.Succeeded,
        outcomeConserved = conserved,
        replyTo = r
      ))
      assert(res == Left(CoreRejectCodes.harmless(expected)), s"Perturbation '$label' expected $expected, got $res")
    }

    // Valid dual-dimension settlement of pb-1 (4, 400) preserves exact conservation with pb-2 (6, 600) still in-flight
    val ok1 = ask(ref, r => LotCommand.SettleFeedbackCommand(
      feedbackId = FeedbackId("fb-ok-1"),
      processBatchId = ProcessBatchId("pb-1"),
      nodeId = NodeId("n-1"),
      batchItems = 4L,
      batchAmountMinor = 400L,
      settlementClass = SettlementClass.Succeeded,
      replyTo = r
    ))
    ok1 match {
      case Right(ok) =>
        assert(ok.view.completedItems == 4L)
        assert(ok.view.completedAmountMinor == 400L)
        assert(ok.view.inFlightItems == 6L)
        assert(ok.view.inFlightAmountMinor == 600L)
        assert(ok.view.lotPhase == "Active")
      case other => fail(s"Unexpected ok1: $other")
    }

    // Settling pb-2 (6, 600) closes lot Terminal with full conservation
    val ok2 = ask(ref, r => LotCommand.SettleFeedbackCommand(
      feedbackId = FeedbackId("fb-ok-2"),
      processBatchId = ProcessBatchId("pb-2"),
      nodeId = NodeId("n-1"),
      batchItems = 6L,
      batchAmountMinor = 600L,
      settlementClass = SettlementClass.Succeeded,
      replyTo = r
    ))
    ok2 match {
      case Right(ok) =>
        assert(ok.view.completedItems == 10L)
        assert(ok.view.completedAmountMinor == 1000L)
        assert(ok.view.inFlightItems == 0L)
        assert(ok.view.inFlightAmountMinor == 0L)
        assert(ok.view.lotPhase == "Terminal")
      case other => fail(s"Unexpected ok2: $other")
    }
  }

  test("C-10 / R-12: Recovery re-pushes onTrackBreakpointWait ONLY for active breakpoint holds, never phantom deferred dispatches") {
    val clockMs       = new AtomicLong(1000000L)
    val trackedHolds  = new java.util.concurrent.CopyOnWriteArrayList[HoldId]()
    val callbacks     = LotCallbacks(onTrackBreakpointWait = (_, _, hid, _) => { trackedHolds.add(hid); () })
    val (origId, lotId, woId, ref) = spawnLot(clockMs = clockMs, callbacks = callbacks)

    // Initialize with entry breakpoint hold bp-1, then add orthogonal business hold biz-1
    val _ = ask(ref, r => LotCommand.InitializeLotCommand(
      lotId, woId, 10L, 1000L, NodeId("n-entry"), ExecutionTokenId("exec-1"),
      makeToken(woId, lotId, expiresAtMillis = 5000000L),
      entryBreakpointRuleIds = Vector(BreakpointRuleId("r-entry")),
      entryBreakpointHoldId = Some(HoldId("bp-active")),
      replyTo = r
    ))
    val _ = ask(ref, r => LotCommand.ApplyHoldCommand(lotId, HoldId("biz-1"), ReasonCode("RISK"), JudgeAttribution(JudgeId("j"), RuleVersion("v1"), ReasonCode("RISK")), r))
    assert(trackedHolds.size() == 1 && trackedHolds.get(0) == HoldId("bp-active"))

    // Crash & recover while bp-active is STILL active -> bp-active MUST be re-pushed
    trackedHolds.clear()
    testKit.stop(ref)
    val rec1 = testKit.spawn(LotEntity(origId, lotId, woId, defaultSettings, verifier, callbacks, () => Instant.ofEpochMilli(clockMs.get())))
    val snap1 = testKit.createTestProbe[LotView]()
    rec1 ! LotCommand.GetLotSnapshot(snap1.ref)
    val v1 = snap1.receiveMessage()
    assert(v1.holdKind == "Both")
    assert(trackedHolds.size() == 1 && trackedHolds.get(0) == HoldId("bp-active"))

    // Release bp-active while biz-1 keeps dispatch parked -> pending entry has NO active breakpoint hold now
    val _ = ask(rec1, r => LotCommand.ReleaseBreakpointHoldCommand(lotId, HoldId("bp-active"), replyTo = r))

    // Crash & recover again -> ZERO phantom onTrackBreakpointWait calls
    trackedHolds.clear()
    testKit.stop(rec1)
    val rec2 = testKit.spawn(LotEntity(origId, lotId, woId, defaultSettings, verifier, callbacks, () => Instant.ofEpochMilli(clockMs.get())))
    val snap2 = testKit.createTestProbe[LotView]()
    rec2 ! LotCommand.GetLotSnapshot(snap2.ref)
    val v2 = snap2.receiveMessage()
    assert(v2.holdKind == "Business")
    assert(v2.pendingBreakpointItems == 10L)
    assert(trackedHolds.isEmpty)
  }

  test("C-10 / REQ-3.10: Deferred non-terminal ApplyBreakpointDisposition preserves operator targetNodeId redirection until blocker clears") {
    val dispatchedNodes = new java.util.concurrent.CopyOnWriteArrayList[NodeId]()
    val callbacks       = LotCallbacks(onDispatchProcessBatch = (_, _, nodeId, _, _) => { dispatchedNodes.add(nodeId); () })
    val (_, lotId, woId, ref) = spawnLot(callbacks = callbacks)

    val _ = ask(ref, r => LotCommand.InitializeLotCommand(
      lotId, woId, 8L, 800L, NodeId("n-original"), ExecutionTokenId("exec-1"),
      makeToken(woId, lotId),
      entryBreakpointRuleIds = Vector(BreakpointRuleId("r-entry")),
      entryBreakpointHoldId = Some(HoldId("bp-1")),
      replyTo = r
    ))
    val _ = ask(ref, r => LotCommand.ApplyHoldCommand(lotId, HoldId("biz-1"), ReasonCode("AUDIT"), JudgeAttribution(JudgeId("j"), RuleVersion("v1"), ReasonCode("AUDIT")), r))

    // Non-terminal breakpoint disposition redirects targetNodeId to n-redirected while biz-1 blocks runnability
    val bpDisp = ask(ref, r => LotCommand.ApplyBreakpointDispositionCommand(
      lotId = lotId,
      holdId = HoldId("bp-1"),
      attribution = JudgeAttribution(JudgeId("op-1"), RuleVersion("v1"), ReasonCode("REDIRECT")),
      pendingItems = 8L,
      pendingAmountMinor = 800L,
      countsTowardConservation = true,
      isTerminalOutcome = false,
      targetNodeId = Some(NodeId("n-redirected")),
      replyTo = r
    ))
    bpDisp match {
      case Right(ok) =>
        assert(ok.emittedEvents == Vector("BreakpointDispositionApplied"))
        assert(ok.view.holdKind == "Business")
        assert(ok.view.pendingBreakpointItems == 8L)
        assert(ok.view.inFlightItems == 0L)
        assert(ok.view.historyVisitCount == 0L)
      case other => fail(s"Unexpected bpDisp: $other")
    }
    assert(dispatchedNodes.isEmpty)

    // Release biz-1 -> drains parked dispatch to n-redirected (NOT n-original)
    val relBiz = ask(ref, r => LotCommand.ReleaseHoldCommand(lotId, HoldId("biz-1"), r))
    relBiz match {
      case Right(ok) =>
        assert(ok.emittedEvents == Vector("LotHoldReleased", "BreakpointDispatchReleased", "ProcessBatchDispatched"))
        assert(ok.view.inFlightItems == 8L)
        assert(ok.view.inFlightAmountMinor == 800L)
      case other => fail(s"Unexpected relBiz: $other")
    }
    assert(dispatchedNodes.size() == 1 && dispatchedNodes.get(0) == NodeId("n-redirected"))
  }

  test("C-09 / C-11 / R-14: ApplyBreakpointDisposition validates amountMinor & entry match and isolates Fork side-branches") {
    val (_, lotId, woId, ref) = spawnLot()
    val _ = ask(ref, r => LotCommand.InitializeLotCommand(
      lotId, woId, 10L, 1000L, NodeId("n-1"), ExecutionTokenId("exec-1"),
      makeToken(woId, lotId),
      entryBreakpointRuleIds = Vector(BreakpointRuleId("r-1")),
      entryBreakpointHoldId = Some(HoldId("bp-1")),
      replyTo = r
    ))

    val attr = JudgeAttribution(JudgeId("op-2"), RuleVersion("v1"), ReasonCode("KILL"))
    val badCases: Vector[(String, Long, Long, Boolean, String)] = Vector(
      ("negative amountMinor", 10L, -1L, true, CoreRejectCodes.OutcomeConservationBroken),
      ("amountMinor > pending", 10L, 1001L, true, CoreRejectCodes.OutcomeConservationBroken),
      ("amountMinor mismatch (500 vs 1000)", 10L, 500L, true, CoreRejectCodes.OutcomeConservationBroken),
      ("items mismatch (5 vs 10)", 5L, 1000L, true, CoreRejectCodes.OutcomeConservationBroken),
      ("countsTowardConservation mismatch (false vs true)", 10L, 1000L, false, CoreRejectCodes.OutcomeConservationBroken)
    )
    badCases.foreach { case (label, items, amt, counts, expected) =>
      val res = ask(ref, r => LotCommand.ApplyBreakpointDispositionCommand(
        lotId, HoldId("bp-1"), attr, items, amt, countsTowardConservation = counts, isTerminalOutcome = true, replyTo = r
      ))
      assert(res == Left(CoreRejectCodes.harmless(expected)), s"Case '$label' expected $expected, got $res")
    }

    // Valid terminal disposition closes lot Terminal with zero HistorySummary fabrication (C-09)
    val okTerm = ask(ref, r => LotCommand.ApplyBreakpointDispositionCommand(
      lotId, HoldId("bp-1"), attr, 10L, 1000L, countsTowardConservation = true, isTerminalOutcome = true, replyTo = r
    ))
    okTerm match {
      case Right(ok) =>
        assert(ok.view.lotPhase == "Terminal")
        assert(ok.view.failedItems == 10L)
        assert(ok.view.failedAmountMinor == 1000L)
        assert(ok.view.historyVisitCount == 0L)
      case other => fail(s"Unexpected okTerm: $other")
    }
  }

  test("C-09 / C-10 / R-14: ApplyDisposition validates amountMinor, batchId, execTokenId, envelopeBudget, and supports runnable & deferred Rework") {
    val (_, lotId, woId, ref) = spawnLot()
    val _ = ask(ref, r => LotCommand.InitializeLotCommand(lotId, woId, 10L, 1000L, NodeId("n-1"), ExecutionTokenId("exec-1"), makeToken(woId, lotId), replyTo = r))
    val _ = ask(ref, r => LotCommand.DispatchProcessBatchCommand(ProcessBatchId("pb-1"), NodeId("n-1"), ExecutionTokenId("exec-1"), 4L, 400L, replyTo = r))
    val _ = ask(ref, r => LotCommand.DispatchProcessBatchCommand(ProcessBatchId("pb-2"), NodeId("n-1"), ExecutionTokenId("exec-1"), 6L, 600L, replyTo = r))
    // Settle pb-1 as Uncertain (4 items, 400 minor) with verification hold
    val _ = ask(ref, r => LotCommand.SettleFeedbackCommand(
      FeedbackId("fb-unc-1"), ProcessBatchId("pb-1"), NodeId("n-1"), 4L, 400L,
      SettlementClass.Uncertain, verificationExhausted = true, verificationHoldId = Some(HoldId("vh-1")), replyTo = r
    ))

    val attr = JudgeAttribution(JudgeId("op-disp"), RuleVersion("v1"), ReasonCode("VERIFY"))
    val badDisps: Vector[(String, Long, Long, DispositionResolution, Option[HoldId], String)] = Vector(
      ("negative resolvedAmountMinor", 2L, -1L, DispositionResolution.Succeeded, None, CoreRejectCodes.OutcomeConservationBroken),
      ("resolvedAmountMinor > uncertainAmountMinor", 2L, 401L, DispositionResolution.Succeeded, None, CoreRejectCodes.OutcomeConservationBroken),
      ("all items with partial amountMinor", 4L, 200L, DispositionResolution.Succeeded, None, CoreRejectCodes.OutcomeConservationBroken),
      ("Rework duplicate in-flight batchId (runnable)", 4L, 400L, DispositionResolution.Rework(NodeId("n-rework"), ExecutionTokenId("exec-1"), ProcessBatchId("pb-2")), Some(HoldId("vh-1")), CoreRejectCodes.DuplicateInFlightBatch),
      ("Rework unknown executionTokenId (runnable)", 4L, 400L, DispositionResolution.Rework(NodeId("n-rework"), ExecutionTokenId("exec-unknown"), ProcessBatchId("pb-rw")), Some(HoldId("vh-1")), CoreRejectCodes.UnknownExecutionToken)
    )
    badDisps.foreach { case (label, items, amt, resMode, clearHold, expected) =>
      val res = ask(ref, r => LotCommand.ApplyDispositionCommand(lotId, attr, items, amt, resMode, clearsVerificationHoldId = clearHold, replyTo = r))
      assert(res == Left(CoreRejectCodes.harmless(expected)), s"Case '$label' expected $expected, got $res")
    }

    // Deferred Rework (vh-1 still active -> !runnableAfter -> parks in pendingDispatches without incrementing inFlightItems)
    val deferredRw = ask(ref, r => LotCommand.ApplyDispositionCommand(
      lotId, attr, 2L, 200L,
      DispositionResolution.Rework(NodeId("n-rework"), ExecutionTokenId("exec-1"), ProcessBatchId("pb-rw-1")),
      clearsVerificationHoldId = None,
      replyTo = r
    ))
    deferredRw match {
      case Right(ok) =>
        assert(ok.emittedEvents == Vector("BreakpointDispatchParked"))
        assert(ok.view.uncertainItems == 2L)
        assert(ok.view.uncertainAmountMinor == 200L)
        assert(ok.view.pendingBreakpointItems == 2L)
        assert(ok.view.pendingBreakpointAmountMinor == 200L)
        assert(ok.view.inFlightItems == 6L)
        assert(ok.view.historyVisitCount == 1L) // C-09: unchanged from fb-unc-1
      case other => fail(s"Unexpected deferredRw: $other")
    }

    // Clear vh-1 and resolve remaining 2 uncertain items (200 minor) as Failed -> drains parked rework batch too
    val clearRes = ask(ref, r => LotCommand.ApplyDispositionCommand(
      lotId, attr, 2L, 200L,
      DispositionResolution.Failed,
      clearsVerificationHoldId = Some(HoldId("vh-1")),
      replyTo = r
    ))
    clearRes match {
      case Right(ok) =>
        assert(ok.view.uncertainItems == 0L)
        assert(ok.view.uncertainAmountMinor == 0L)
        assert(ok.view.failedItems == 2L)
        assert(ok.view.failedAmountMinor == 200L)
        assert(ok.view.pendingBreakpointItems == 0L)
        assert(ok.view.inFlightItems == 8L)
        assert(ok.view.inFlightAmountMinor == 800L)
        assert(ok.view.historyVisitCount == 1L) // C-09: manual disposition never fabricates visits
      case other => fail(s"Unexpected clearRes: $other")
    }
  }

  test("RecordTopologyEdge & TimeElapsed enforce Split/JoinWait/Join/ReworkLoop and TTL tokenFresh expiry") {
    val clockMs = new AtomicLong(1000000L)
    val (_, lotId, woId, ref) = spawnLot(clockMs = clockMs)
    val _ = ask(ref, r => LotCommand.InitializeLotCommand(
      lotId, woId, 10L, 1000L, NodeId("n-1"), ExecutionTokenId("exec-1"),
      makeToken(woId, lotId, expiresAtMillis = 1050000L), replyTo = r
    ))

    val splitOk = ask(ref, r => LotCommand.RecordTopologyEdgeCommand(
      TopologyEdgeRequest.Split(BranchId("b-0"), Vector(BranchId("b-1"), BranchId("b-2")), ForkId("f-1"), 10L, 1000L, countsTowardConservation = true, addedBranches = 1L, conservationPreserved = true),
      r
    ))
    splitOk match {
      case Right(ok) => assert(ok.view.activeBranchCount == 2L)
      case other     => fail(s"Unexpected splitOk: $other")
    }

    val jwOk1 = ask(ref, r => LotCommand.RecordTopologyEdgeCommand(
      TopologyEdgeRequest.JoinWait(ForkId("f-1"), Vector(BranchId("b-1")), conservationPreserved = true),
      r
    ))
    jwOk1 match {
      case Right(ok) => assert(ok.view.waitingJoinCount == 1L)
      case other     => fail(s"Unexpected jwOk1: $other")
    }

    val jwOk2 = ask(ref, r => LotCommand.RecordTopologyEdgeCommand(
      TopologyEdgeRequest.JoinWait(ForkId("f-1"), Vector(BranchId("b-2")), conservationPreserved = true),
      r
    ))
    jwOk2 match {
      case Right(ok) => assert(ok.view.waitingJoinCount == 2L)
      case other     => fail(s"Unexpected jwOk2: $other")
    }

    val joinOk = ask(ref, r => LotCommand.RecordTopologyEdgeCommand(
      TopologyEdgeRequest.Join(Vector(BranchId("b-1"), BranchId("b-2")), BranchId("b-merged"), 10L, 1000L, conservationPreserved = true),
      r
    ))
    joinOk match {
      case Right(ok) =>
        assert(ok.view.activeBranchCount == 1L)
        assert(ok.view.waitingJoinCount == 0L)
      case other => fail(s"Unexpected joinOk: $other")
    }

    val negSplitAmt = ask(ref, r => LotCommand.RecordTopologyEdgeCommand(
      TopologyEdgeRequest.Split(BranchId("b-0"), Vector(BranchId("b-1")), ForkId("f-bad"), 1L, -1L, countsTowardConservation = true, addedBranches = 1L, conservationPreserved = true),
      r
    ))
    assert(negSplitAmt == Left(CoreRejectCodes.harmless(CoreRejectCodes.OutcomeConservationBroken)))

    val nonRevRework = ask(ref, r => LotCommand.RecordTopologyEdgeCommand(
      TopologyEdgeRequest.ReworkLoop(NodeId("n-2"), NodeId("n-1"), 1, 10L, 1000L, nodeReversible = false, conservationPreserved = true),
      r
    ))
    assert(nonRevRework == Left(CoreRejectCodes.harmless(CoreRejectCodes.RouteReworkForbiddenOnIrreversibleNode)))

    // Advance clock past token expiresAt (1050000L) and trigger TimeElapsed -> tokenFresh becomes false
    clockMs.set(1060000L)
    val elapsed = ask(ref, LotCommand.TimeElapsedCommand.apply)
    elapsed match {
      case Right(ok) =>
        assert(!ok.view.tokenFresh)
        assert(ok.transitioned == Some("lot.tokenFresh" -> "false"))
      case other => fail(s"Unexpected elapsed: $other")
    }
    val dispAfterExpiry = ask(ref, r => LotCommand.DispatchProcessBatchCommand(ProcessBatchId("pb-late"), NodeId("n-1"), ExecutionTokenId("exec-1"), 1L, 100L, replyTo = r))
    assert(dispAfterExpiry == Left(CoreRejectCodes.harmless(CoreRejectCodes.TokenExpired)))
  }

  test("REQ-3.3 / R-14: InitializeLot rejects mismatched entity lotId or workOrderId fail-closed") {
    val (_, lotId, woId, ref) = spawnLot()
    val wrongLot = LotId("lot-wrong-id")
    val badLotRes = ask(ref, r => LotCommand.InitializeLotCommand(
      wrongLot, woId, 5L, 500L, NodeId("n-1"), ExecutionTokenId("exec-1"),
      makeToken(woId, wrongLot), replyTo = r
    ))
    assert(badLotRes == Left(CoreRejectCodes.harmless(LotRejectCodes.LotIdMismatch)))

    val wrongWo = WorkOrderId("wo-wrong-id")
    val badWoRes = ask(ref, r => LotCommand.InitializeLotCommand(
      lotId, wrongWo, 5L, 500L, NodeId("n-1"), ExecutionTokenId("exec-1"),
      makeToken(wrongWo, lotId), replyTo = r
    ))
    assert(badWoRes == Left(CoreRejectCodes.harmless(CoreRejectCodes.TokenScopeWorkOrderMismatch)))
  }

  test("REQ-4.1 / R-12 / R-13: Settling a durable decision-point batch cancels timer even when cmd.isDecisionPointNode is false") {
    val clockMs   = new AtomicLong(1000000L)
    val timedOutC = new AtomicInteger(0)
    val callbacks = LotCallbacks(onDecisionTimedOut = (_, _) => timedOutC.incrementAndGet())
    val (_, lotId, woId, ref) = spawnLot(clockMs = clockMs, callbacks = callbacks)

    val _ = ask(ref, r => LotCommand.InitializeLotCommand(lotId, woId, 10L, 1000L, NodeId("n-1"), ExecutionTokenId("exec-1"), makeToken(woId, lotId, expiresAtMillis = 5000000L), replyTo = r))
    val _ = ask(ref, r => LotCommand.DispatchProcessBatchCommand(ProcessBatchId("pb-dec"), NodeId("n-1"), ExecutionTokenId("exec-1"), 4L, 400L, isDecisionPoint = true, replyTo = r))
    val _ = ask(ref, r => LotCommand.DispatchProcessBatchCommand(ProcessBatchId("pb-other"), NodeId("n-1"), ExecutionTokenId("exec-1"), 6L, 600L, isDecisionPoint = false, replyTo = r))
    val _ = ask(ref, r => LotCommand.AwaitDecisionPointCommand(ProcessBatchId("pb-dec"), r))

    // Settle pb-dec with default isDecisionPointNode = false while pb-other remains in-flight
    val settled = ask(ref, r => LotCommand.SettleFeedbackCommand(
      feedbackId = FeedbackId("fb-dec-done"),
      processBatchId = ProcessBatchId("pb-dec"),
      nodeId = NodeId("n-1"),
      batchItems = 4L,
      batchAmountMinor = 400L,
      settlementClass = SettlementClass.Succeeded,
      isDecisionPointNode = false,
      replyTo = r
    ))
    settled match {
      case Right(ok) =>
        assert(!ok.view.decisionPending)
        assert(!ok.view.decisionTimerActive)
        assert(ok.view.inFlightItems == 6L)
      case other => fail(s"Unexpected settled: $other")
    }

    // Advancing past timeout MUST NOT fire a ghost DECISION_POINT_TIMEOUT hold
    clockMs.set(1050000L)
    val lateTick = ask(ref, LotCommand.DecisionTimeoutTickProbe.apply)
    lateTick match {
      case Right(ok) =>
        assert(ok.emittedEvents == Vector.empty)
        assert(!ok.view.decisionTimedOut)
        assert(ok.view.holdKind == "None")
        assert(timedOutC.get() == 0)
      case other => fail(s"Unexpected lateTick: $other")
    }
  }

  test("REQ-3.3 / C-09: Non-terminal SettleFeedback preserves real batchItems & settlementClass in HistorySummary without altering terminal counters") {
    val (_, lotId, woId, ref) = spawnLot()
    val _ = ask(ref, r => LotCommand.InitializeLotCommand(lotId, woId, 10L, 1000L, NodeId("n-1"), ExecutionTokenId("exec-1"), makeToken(woId, lotId), replyTo = r))
    val _ = ask(ref, r => LotCommand.DispatchProcessBatchCommand(ProcessBatchId("pb-hop-1"), NodeId("n-1"), ExecutionTokenId("exec-1"), 6L, 600L, replyTo = r))

    val hopRes = ask(ref, r => LotCommand.SettleFeedbackCommand(
      feedbackId = FeedbackId("fb-hop-1"),
      processBatchId = ProcessBatchId("pb-hop-1"),
      nodeId = NodeId("n-1"),
      batchItems = 6L,
      batchAmountMinor = 600L,
      settlementClass = SettlementClass.Failed,
      isTerminalSettlement = false,
      nextHopNodeId = Some(NodeId("n-2")),
      nextHopExecutionTokenId = Some(ExecutionTokenId("exec-1")),
      nextHopProcessBatchId = Some(ProcessBatchId("pb-hop-2")),
      replyTo = r
    ))
    hopRes match {
      case Right(ok) =>
        assert(ok.view.completedItems == 0L)
        assert(ok.view.failedItems == 0L)
        assert(ok.view.inFlightItems == 6L)
        assert(ok.view.inFlightAmountMinor == 600L)
        assert(ok.view.historyVisitCount == 1L)
      case other => fail(s"Unexpected hopRes: $other")
    }

    // Verify exact HistorySummary entry via pure LotState fold of non-terminal FeedbackSettled
    val st0 = LotState.empty(OriginalLotId("o-h"), lotId, woId, defaultSettings)
      .applyEvent(LotEvent.LotInitialized(OriginalLotId("o-h"), lotId, woId, 10L, 1000L, NodeId("n-1"), ExecutionTokenId("exec-1"), makeToken(woId, lotId), EnvelopeBudget.DefaultMaxBytes, 1024, 1000L))
      .applyEvent(LotEvent.ProcessBatchDispatched(ProcessBatchId("pb-hop-1"), NodeId("n-1"), ExecutionTokenId("exec-1"), 6L, 600L, isDecisionPoint = false, countsTowardConservation = true, 1001L))
      .applyEvent(LotEvent.FeedbackSettled(FeedbackId("fb-hop-1"), Some(ProcessBatchId("pb-hop-1")), NodeId("n-1"), SettlementClass.Failed, 6L, 600L, fromManualDisposition = false, clearsDecisionTracking = false, closesLotTerminal = false, 1002L, isTerminalSettlement = false))
    assert(st0.failedItems == 0L && st0.completedItems == 0L)
    assert(st0.historySummary.entries(NodeId("n-1")).visitCount == 1)
    assert(st0.historySummary.entries(NodeId("n-1")).lastCategory == OutcomeCategory.Failed)
    assert(st0.historySummary.entries(NodeId("n-1")).totalFailed == 6L)
  }

  test("REQ-3.10 / C-10 / C-11: ApplyBreakpointDisposition rejects unkeyed breakpoint holdId and drains deferred Fork side-branches without dropping them") {
    val dispatched = new java.util.concurrent.CopyOnWriteArrayList[(NodeId, Long, Long)]()
    val callbacks  = LotCallbacks(onDispatchProcessBatch = (_, _, nodeId, items, amt) => { dispatched.add((nodeId, items, amt)); () })
    val origId     = OriginalLotId("orig-side-drain")
    val lotId      = LotId("lot-side-drain")
    val woId       = WorkOrderId("wo-side-drain")
    val clockMs    = new AtomicLong(1000000L)
    val bpAttr     = JudgeAttribution(JudgeId("bp"), RuleVersion("v1"), ReasonCode.Breakpoint)
    val bizAttr    = JudgeAttribution(JudgeId("biz"), RuleVersion("v1"), ReasonCode("AUDIT"))

    // Seed a snapshot with:
    // - Primary 10 items already terminally settled (completedItems=10, completedAmountMinor=1000)
    // - An active unkeyed breakpoint hold bp-unkeyed (no pendingDispatches entry) -> must reject fail-closed
    // - A keyed Fork side-branch pending dispatch on bp-side (countsTowardConservation = false)
    // - An orthogonal business hold biz-1 keeping the lot non-runnable
    val snapState = LotState(
      originalLotId = origId,
      lotId = lotId,
      workOrderId = woId,
      lotPhase = LotPhase.Active,
      totalItems = 10L,
      totalAmountMinor = 1000L,
      completedItems = 10L,
      completedAmountMinor = 1000L,
      inFlightBatches = Map.empty,
      activeExecutionTokenIds = Set(ExecutionTokenId("exec-1")),
      token = Some(makeToken(woId, lotId, expiresAtMillis = 5000000L)),
      activeHolds = Map(
        HoldId("bp-unkeyed") -> LotHoldEntry(HoldId("bp-unkeyed"), ReasonCode.Breakpoint, bpAttr, 1000000L),
        HoldId("bp-side") -> LotHoldEntry(HoldId("bp-side"), ReasonCode.Breakpoint, bpAttr, 1000000L),
        HoldId("biz-1") -> LotHoldEntry(HoldId("biz-1"), ReasonCode("AUDIT"), bizAttr, 1000000L)
      ),
      pendingDispatches = Map(
        HoldId("bp-side") -> LotPendingDispatch(
          primaryHoldId = HoldId("bp-side"),
          associatedHoldIds = Set(HoldId("bp-side")),
          ruleIds = Vector(BreakpointRuleId("r-side")),
          sourceNode = NodeId("n-1"),
          targetNode = NodeId("n-side-orig"),
          executionTokenId = ExecutionTokenId("exec-1"),
          itemCount = 3L,
          amountMinor = 300L,
          sourceProcessBatchId = None,
          sourceFeedbackId = None,
          countsTowardConservation = false,
          parkedAtMillis = 1000000L
        )
      ),
      activeBranchCount = 1L,
      updatedAtMillis = 1000000L
    )
    val snapKit = akka.persistence.testkit.scaladsl.SnapshotTestKit(testKit.system)
    snapKit.persistForRecovery(LotEntity.persistenceIdFor(origId), (akka.persistence.testkit.SnapshotMeta(1L, 1000000L), snapState))
    val ref = testKit.spawn(LotEntity(origId, lotId, woId, defaultSettings, verifier, callbacks, () => Instant.ofEpochMilli(clockMs.get())))

    // 1. Unkeyed breakpoint holdId MUST fail closed with OUTCOME_CONSERVATION_BROKEN (no conservation double-counting)
    val unkeyedRes = ask(ref, r => LotCommand.ApplyBreakpointDispositionCommand(
      lotId, HoldId("bp-unkeyed"), bpAttr, 1L, 0L, countsTowardConservation = false, isTerminalOutcome = true, replyTo = r
    ))
    assert(unkeyedRes == Left(CoreRejectCodes.harmless(CoreRejectCodes.OutcomeConservationBroken)))

    // Clear bp-unkeyed via ReleaseBreakpointHold
    val _ = ask(ref, r => LotCommand.ReleaseBreakpointHoldCommand(lotId, HoldId("bp-unkeyed"), replyTo = r))

    // 2. Non-terminal ApplyBreakpointDisposition on bp-side while biz-1 blocks runnability -> stays deferred with redirected target
    val sideDeferred = ask(ref, r => LotCommand.ApplyBreakpointDispositionCommand(
      lotId, HoldId("bp-side"), bpAttr, 3L, 300L, countsTowardConservation = false, isTerminalOutcome = false,
      targetNodeId = Some(NodeId("n-side-redirect")), replyTo = r
    ))
    sideDeferred match {
      case Right(ok) =>
        assert(ok.emittedEvents == Vector("BreakpointDispositionApplied"))
        assert(ok.view.holdKind == "Business")
        assert(ok.view.lotPhase == "Active")
      case other => fail(s"Unexpected sideDeferred: $other")
    }

    // 3. Releasing biz-1 MUST drain the deferred side-branch (NOT closeTerminal and silently drop it!)
    val relBiz = ask(ref, r => LotCommand.ReleaseHoldCommand(lotId, HoldId("biz-1"), r))
    relBiz match {
      case Right(ok) =>
        assert(ok.emittedEvents == Vector("LotHoldReleased", "BreakpointDispatchReleased", "ProcessBatchDispatched"))
        assert(ok.view.lotPhase == "Active")
        assert(ok.view.inFlightItems == 0L) // C-11: side branch does not inflate primary inFlightItems
        assert(ok.view.completedItems == 10L)
      case other => fail(s"Unexpected relBiz: $other")
    }
    assert(dispatched.size() == 1 && dispatched.get(0) == (NodeId("n-side-redirect"), 3L, 300L))
  }

  test("REQ-3.3 / R-12: Collision-free ProcessBatchId on post-crash drain/hop and reject duplicate nextHopProcessBatchId") {
    val clockMs       = new AtomicLong(1000000L)
    val dispatchedIds = new java.util.concurrent.CopyOnWriteArrayList[ProcessBatchId]()
    val callbacks     = LotCallbacks(onDispatchProcessBatch = (_, bid, _, _, _) => { dispatchedIds.add(bid); () })
    val (origId, lotId, woId, ref) = spawnLot(clockMs = clockMs, callbacks = callbacks)

    val _ = ask(ref, r => LotCommand.InitializeLotCommand(lotId, woId, 10L, 1000L, NodeId("n-1"), ExecutionTokenId("exec-1"), makeToken(woId, lotId, expiresAtMillis = 5000000L), replyTo = r))
    val _ = ask(ref, r => LotCommand.DispatchProcessBatchCommand(ProcessBatchId("pb-1"), NodeId("n-1"), ExecutionTokenId("exec-1"), 4L, 400L, replyTo = r))
    val _ = ask(ref, r => LotCommand.DispatchProcessBatchCommand(ProcessBatchId("pb-2"), NodeId("n-1"), ExecutionTokenId("exec-1"), 6L, 600L, replyTo = r))

    // (b) Explicit duplicate nextHopProcessBatchId colliding with active pb-2 MUST reject fail-closed
    val dupHop = ask(ref, r => LotCommand.SettleFeedbackCommand(
      feedbackId = FeedbackId("fb-dup-hop"),
      processBatchId = ProcessBatchId("pb-1"),
      nodeId = NodeId("n-1"),
      batchItems = 4L,
      batchAmountMinor = 400L,
      settlementClass = SettlementClass.Succeeded,
      isTerminalSettlement = false,
      nextHopNodeId = Some(NodeId("n-2")),
      nextHopExecutionTokenId = Some(ExecutionTokenId("exec-1")),
      nextHopProcessBatchId = Some(ProcessBatchId("pb-2")),
      replyTo = r
    ))
    assert(dupHop == Left(CoreRejectCodes.harmless(CoreRejectCodes.DuplicateInFlightBatch)))

    // (a) Auto-generated hop batch ID at timestamp T=1000000L gets pb-hop-1000000-1
    dispatchedIds.clear()
    val hop1 = ask(ref, r => LotCommand.SettleFeedbackCommand(
      feedbackId = FeedbackId("fb-hop-a"),
      processBatchId = ProcessBatchId("pb-1"),
      nodeId = NodeId("n-1"),
      batchItems = 4L,
      batchAmountMinor = 400L,
      settlementClass = SettlementClass.Succeeded,
      isTerminalSettlement = false,
      nextHopNodeId = Some(NodeId("n-2")),
      nextHopExecutionTokenId = Some(ExecutionTokenId("exec-1")),
      replyTo = r
    ))
    hop1 match {
      case Right(ok) =>
        assert(ok.view.inFlightItems == 10L)
        assert(ok.view.inFlightAmountMinor == 1000L)
      case other => fail(s"Unexpected hop1: $other")
    }
    assert(dispatchedIds.size() == 1 && dispatchedIds.get(0) == ProcessBatchId("pb-hop-1000000-1"))

    // Crash & recover at the EXACT SAME timestamp T=1000000L -> transient drainSeq resets to 0L
    testKit.stop(ref)
    val recovered = testKit.spawn(LotEntity(origId, lotId, woId, defaultSettings, verifier, callbacks, () => Instant.ofEpochMilli(clockMs.get())))
    dispatchedIds.clear()

    // Hop pb-2 at the exact same millisecond T=1000000L -> MUST skip occupied pb-hop-1000000-1 and allocate pb-hop-1000000-2
    val hop2 = ask(recovered, r => LotCommand.SettleFeedbackCommand(
      feedbackId = FeedbackId("fb-hop-b"),
      processBatchId = ProcessBatchId("pb-2"),
      nodeId = NodeId("n-1"),
      batchItems = 6L,
      batchAmountMinor = 600L,
      settlementClass = SettlementClass.Succeeded,
      isTerminalSettlement = false,
      nextHopNodeId = Some(NodeId("n-2")),
      nextHopExecutionTokenId = Some(ExecutionTokenId("exec-1")),
      replyTo = r
    ))
    hop2 match {
      case Right(ok) =>
        assert(ok.view.inFlightItems == 10L)
        assert(ok.view.inFlightAmountMinor == 1000L)
      case other => fail(s"Unexpected hop2: $other")
    }
    assert(dispatchedIds.size() == 1 && dispatchedIds.get(0) == ProcessBatchId("pb-hop-1000000-2"))
  }

  test("REQ-3.3 / C-10: Two partial deferred Rework ApplyDispositions in the same millisecond with same batchId never collide in pendingDispatches") {
    val clockMs = new AtomicLong(1000000L)
    val (_, lotId, woId, ref) = spawnLot(clockMs = clockMs)
    val _ = ask(ref, r => LotCommand.InitializeLotCommand(lotId, woId, 10L, 1000L, NodeId("n-1"), ExecutionTokenId("exec-1"), makeToken(woId, lotId, expiresAtMillis = 5000000L), replyTo = r))
    val _ = ask(ref, r => LotCommand.DispatchProcessBatchCommand(ProcessBatchId("pb-1"), NodeId("n-1"), ExecutionTokenId("exec-1"), 10L, 1000L, replyTo = r))
    val _ = ask(ref, r => LotCommand.SettleFeedbackCommand(
      FeedbackId("fb-unc"), ProcessBatchId("pb-1"), NodeId("n-1"), 10L, 1000L,
      SettlementClass.Uncertain, verificationExhausted = true, verificationHoldId = Some(HoldId("vh-1")), replyTo = r
    ))

    val attr = JudgeAttribution(JudgeId("op-rw"), RuleVersion("v1"), ReasonCode("REWORK"))
    // First partial deferred rework (4 items, 400 minor) at T=1000000L with batchId pb-rw
    val rw1 = ask(ref, r => LotCommand.ApplyDispositionCommand(
      lotId, attr, 4L, 400L,
      DispositionResolution.Rework(NodeId("n-rw"), ExecutionTokenId("exec-1"), ProcessBatchId("pb-rw")),
      replyTo = r
    ))
    rw1 match {
      case Right(ok) =>
        assert(ok.view.uncertainItems == 6L && ok.view.uncertainAmountMinor == 600L)
        assert(ok.view.pendingBreakpointItems == 4L && ok.view.pendingBreakpointAmountMinor == 400L)
      case other => fail(s"Unexpected rw1: $other")
    }

    // Second partial deferred rework (6 items, 600 minor) at SAME T=1000000L with SAME batchId pb-rw -> MUST NOT overwrite first entry
    val rw2 = ask(ref, r => LotCommand.ApplyDispositionCommand(
      lotId, attr, 6L, 600L,
      DispositionResolution.Rework(NodeId("n-rw"), ExecutionTokenId("exec-1"), ProcessBatchId("pb-rw")),
      replyTo = r
    ))
    rw2 match {
      case Right(ok) =>
        assert(ok.view.uncertainItems == 0L && ok.view.uncertainAmountMinor == 0L)
        assert(ok.view.pendingBreakpointItems == 10L && ok.view.pendingBreakpointAmountMinor == 1000L)
      case other => fail(s"Unexpected rw2: $other")
    }

    // Release vh-1 -> drains BOTH parked rework entries with exact 10 items / 1000 minor conserved
    val rel = ask(ref, r => LotCommand.ReleaseHoldCommand(lotId, HoldId("vh-1"), r))
    rel match {
      case Right(ok) =>
        assert(ok.view.pendingBreakpointItems == 0L)
        assert(ok.view.inFlightItems == 10L)
        assert(ok.view.inFlightAmountMinor == 1000L)
      case other => fail(s"Unexpected rel: $other")
    }
  }

  test("REQ-4.1 / R-12: Runnable non-terminal ApplyBreakpointDisposition preserves isDecisionPoint on dispatched batch") {
    val clockMs = new AtomicLong(1000000L)
    val origId  = OriginalLotId("orig-bp-dec")
    val lotId   = LotId("lot-bp-dec")
    val woId    = WorkOrderId("wo-bp-dec")
    val bpAttr  = JudgeAttribution(JudgeId("bp"), RuleVersion("v1"), ReasonCode.Breakpoint)

    val snapState = LotState(
      originalLotId = origId,
      lotId = lotId,
      workOrderId = woId,
      lotPhase = LotPhase.Active,
      totalItems = 5L,
      totalAmountMinor = 500L,
      activeExecutionTokenIds = Set(ExecutionTokenId("exec-1")),
      token = Some(makeToken(woId, lotId, expiresAtMillis = 5000000L)),
      activeHolds = Map(HoldId("bp-dec") -> LotHoldEntry(HoldId("bp-dec"), ReasonCode.Breakpoint, bpAttr, 1000000L)),
      pendingDispatches = Map(
        HoldId("bp-dec") -> LotPendingDispatch(
          primaryHoldId = HoldId("bp-dec"),
          associatedHoldIds = Set(HoldId("bp-dec")),
          ruleIds = Vector(BreakpointRuleId("r-dec")),
          sourceNode = NodeId("n-1"),
          targetNode = NodeId("n-dec"),
          executionTokenId = ExecutionTokenId("exec-1"),
          itemCount = 5L,
          amountMinor = 500L,
          sourceProcessBatchId = None,
          sourceFeedbackId = None,
          countsTowardConservation = true,
          parkedAtMillis = 1000000L,
          isDecisionPoint = true
        )
      ),
      activeBranchCount = 1L,
      updatedAtMillis = 1000000L
    )
    val snapKit = akka.persistence.testkit.scaladsl.SnapshotTestKit(testKit.system)
    snapKit.persistForRecovery(LotEntity.persistenceIdFor(origId), (akka.persistence.testkit.SnapshotMeta(1L, 1000000L), snapState))
    val ref = testKit.spawn(LotEntity(origId, lotId, woId, defaultSettings, verifier, LotCallbacks(), () => Instant.ofEpochMilli(clockMs.get())))

    val disp = ask(ref, r => LotCommand.ApplyBreakpointDispositionCommand(
      lotId = lotId,
      holdId = HoldId("bp-dec"),
      attribution = bpAttr,
      pendingItems = 5L,
      pendingAmountMinor = 500L,
      countsTowardConservation = true,
      isTerminalOutcome = false,
      targetNodeId = Some(NodeId("n-dec")),
      targetProcessBatchId = Some(ProcessBatchId("pb-bp-dec")),
      replyTo = r
    ))
    disp match {
      case Right(ok) =>
        assert(ok.view.inFlightItems == 5L)
        assert(ok.view.pendingBreakpointItems == 0L)
      case other => fail(s"Unexpected disp: $other")
    }

    // Because isDecisionPoint was preserved, AwaitDecisionPointCommand succeeds and arms the timer
    val awaitRes = ask(ref, r => LotCommand.AwaitDecisionPointCommand(ProcessBatchId("pb-bp-dec"), r))
    awaitRes match {
      case Right(ok) =>
        assert(ok.view.decisionPending)
        assert(ok.view.decisionTimerActive)
      case other => fail(s"Unexpected awaitRes: $other")
    }
  }

  test("LotState direct invariants: accountedTotals, historySummary accumulation, idempotency window eviction, decision batch queries, and manual disposition exclusion") {
    val origId = OriginalLotId("orig-st-direct")
    val lotId  = LotId("lot-st-direct")
    val woId   = WorkOrderId("wo-st-direct")
    val empty  = LotState.empty(origId, lotId, woId, defaultSettings)

    // Kills LotState#44 (.exists -> .forall on None token)
    assert(!empty.isTokenUnexpired(Instant.ofEpochMilli(1000L)))

    val tok = makeToken(woId, lotId, expiresAtMillis = 5000000L)
    val bpAttr = JudgeAttribution(JudgeId("bp"), RuleVersion("v1"), ReasonCode.Breakpoint)
    val s0 = LotState(
      originalLotId = origId,
      lotId = lotId,
      workOrderId = woId,
      lotPhase = LotPhase.Active,
      totalItems = 100L,
      totalAmountMinor = 10000L,
      completedItems = 10L,
      completedAmountMinor = 1000L,
      failedItems = 15L,
      failedAmountMinor = 1500L,
      uncertainItems = 20L,
      uncertainAmountMinor = 2000L,
      inFlightBatches = Map(
        ProcessBatchId("pb-a") -> LotInFlightBatch(ProcessBatchId("pb-a"), NodeId("n-1"), ExecutionTokenId("e-1"), 25L, 2500L, isDecisionPoint = false, dispatchedAtMillis = 500L),
        ProcessBatchId("pb-b") -> LotInFlightBatch(ProcessBatchId("pb-b"), NodeId("n-2"), ExecutionTokenId("e-1"), 10L, 1000L, isDecisionPoint = true, dispatchedAtMillis = 1000L),
        ProcessBatchId("pb-c") -> LotInFlightBatch(ProcessBatchId("pb-c"), NodeId("n-3"), ExecutionTokenId("e-1"), 5L, 500L, isDecisionPoint = true, dispatchedAtMillis = 2000L)
      ),
      activeExecutionTokenIds = Set(ExecutionTokenId("e-1")),
      token = Some(tok),
      activeHolds = Map(HoldId("bp-1") -> LotHoldEntry(HoldId("bp-1"), ReasonCode.Breakpoint, bpAttr, 100L)),
      pendingDispatches = Map(
        HoldId("bp-1") -> LotPendingDispatch(
          HoldId("bp-1"), Set(HoldId("bp-1")), Vector(BreakpointRuleId("r-1")),
          NodeId("n-1"), NodeId("n-2"), ExecutionTokenId("e-1"), 15L, 1500L,
          None, None, countsTowardConservation = true, parkedAtMillis = 100L
        )
      ),
      idempotencyWindowSize = 2,
      activeBranchCount = 1L,
      updatedAtMillis = 100L
    )

    // Kills LotState#18, #22 (accountedItems / accountedAmountMinor + -> -)
    assert(s0.accountedItems == 100L)
    assert(s0.accountedAmountMinor == 10000L)

    // Kills LotState#45 (.exists -> .forall) and #46 (.filter -> .filterNot) + covers math.min
    assert(s0.hasInFlightDecisionBatch)
    assert(s0.earliestDecisionBatchDispatchedAtMillis == Some(1000L))

    // Kills LotState#55, #56 (fromManualDisposition || feedbackId.isEmpty)
    val manualFb = LotEvent.FeedbackSettled(
      feedbackId = FeedbackId("fb-non-empty-manual"),
      processBatchId = None,
      nodeId = NodeId("n-disp"),
      settlementClass = SettlementClass.Succeeded,
      itemCount = 5L,
      amountMinor = 500L,
      fromManualDisposition = true,
      clearsDecisionTracking = false,
      closesLotTerminal = false,
      settledAtMillis = 2500L
    )
    val afterManual = s0.applyEvent(manualFb)
    assert(afterManual.settledFeedbackIds == Vector.empty)

    // Kills LotState#91..#94 (updateHistorySummary Some(prev) accumulation) and #95..#96 (idempotency window eviction)
    val fb1 = LotEvent.FeedbackSettled(FeedbackId("fb-1"), Some(ProcessBatchId("pb-a")), NodeId("n-same"), SettlementClass.Succeeded, 10L, 1000L, fromManualDisposition = false, clearsDecisionTracking = false, closesLotTerminal = false, settledAtMillis = 3000L)
    val fb2 = LotEvent.FeedbackSettled(FeedbackId("fb-2"), Some(ProcessBatchId("pb-b")), NodeId("n-same"), SettlementClass.Failed, 6L, 600L, fromManualDisposition = false, clearsDecisionTracking = false, closesLotTerminal = false, settledAtMillis = 3100L)
    val fb3 = LotEvent.FeedbackSettled(FeedbackId("fb-3"), Some(ProcessBatchId("pb-c")), NodeId("n-same"), SettlementClass.Uncertain, 4L, 400L, fromManualDisposition = false, clearsDecisionTracking = false, closesLotTerminal = false, settledAtMillis = 3200L)

    val s1 = s0.applyEvent(fb1)
    val s2 = s1.applyEvent(fb2)
    // Exact boundary size == maxSize (2): fb-1 MUST still be present (kills > -> >=)
    assert(s2.settledFeedbackIds == Vector(FeedbackId("fb-1"), FeedbackId("fb-2")))
    val s3 = s2.applyEvent(fb3)
    // Overflow size == 3 > maxSize (2): drops exactly 1 (fb-1), retains fb-2, fb-3 (kills - -> +)
    assert(s3.settledFeedbackIds == Vector(FeedbackId("fb-2"), FeedbackId("fb-3")))

    val summary = s3.historySummary.entries.get(NodeId("n-same"))
    assert(
      summary == Some(
        NodeSummary(
          visitCount = 3,
          lastCategory = OutcomeCategory.Uncertain,
          totalSucceeded = 10L,
          totalFailed = 6L,
          totalUncertain = 4L,
          firstEnteredAtMillis = 3000L,
          lastExitedAtMillis = 3200L
        )
      )
    )
  }

  test("LotState#73..#76: decisionTimedOut clears ONLY when the last business hold is released (not breakpoint release or while another business hold remains)") {
    val clockMs = new AtomicLong(1000000L)
    val (_, lotId, woId, ref) = spawnLot(clockMs = clockMs)
    val _ = ask(ref, r => LotCommand.InitializeLotCommand(lotId, woId, 10L, 1000L, NodeId("n-1"), ExecutionTokenId("exec-1"), makeToken(woId, lotId, expiresAtMillis = 5000000L), replyTo = r))
    val _ = ask(ref, r => LotCommand.DispatchProcessBatchCommand(ProcessBatchId("pb-1"), NodeId("n-1"), ExecutionTokenId("exec-1"), 5L, 500L, isDecisionPoint = true, replyTo = r))
    val _ = ask(ref, r => LotCommand.DispatchProcessBatchCommand(ProcessBatchId("pb-2"), NodeId("n-2"), ExecutionTokenId("exec-1"), 5L, 500L, isDecisionPoint = false, replyTo = r))
    val _ = ask(ref, r => LotCommand.AwaitDecisionPointCommand(ProcessBatchId("pb-1"), r))
    // Park pb-2 on a real breakpoint hold bp-1
    val _ = ask(ref, r => LotCommand.SettleFeedbackCommand(
      FeedbackId("fb-bp-park"), ProcessBatchId("pb-2"), NodeId("n-2"), 5L, 500L,
      SettlementClass.Succeeded, isTerminalSettlement = false,
      nextHopNodeId = Some(NodeId("n-3")),
      nextHopBreakpointRuleIds = Vector(BreakpointRuleId("r-bp-1")),
      nextHopBreakpointHoldId = Some(HoldId("bp-1")),
      replyTo = r
    ))

    // Exact boundary elapsed == timeoutMs (30000ms) MUST fire LotHeld (kills LotEntity#72 < -> <=)
    clockMs.set(1030000L)
    val tick = ask(ref, r => LotCommand.DecisionTimeoutTickProbe(r))
    tick match {
      case Right(ok) =>
        assert(ok.emittedEvents == Vector("LotHeld"))
        assert(ok.view.decisionTimedOut)
        assert(ok.view.activeHoldsCount == 2L)
        assert(ok.view.breakpointHoldsCount == 1L)
      case other => fail(s"Unexpected tick: $other")
    }

    // Add a 2nd business hold
    val bizAttr = JudgeAttribution(JudgeId("j-1"), RuleVersion("v1"), ReasonCode("RISK"))
    val _ = ask(ref, r => LotCommand.ApplyHoldCommand(lotId, HoldId("biz-2"), ReasonCode("RISK"), bizAttr, r))

    // Releasing breakpoint hold MUST NOT clear decisionTimedOut (kills LotState#74, #75)
    val relBp = ask(ref, r => LotCommand.ReleaseBreakpointHoldCommand(lotId, HoldId("bp-1"), replyTo = r))
    relBp match {
      case Right(ok) =>
        assert(ok.view.decisionTimedOut)
        assert(ok.view.activeHoldsCount == 2L)
        assert(ok.view.breakpointHoldsCount == 0L)
      case other => fail(s"Unexpected relBp: $other")
    }

    // Releasing biz-2 while decision-timeout hold remains MUST NOT clear decisionTimedOut (kills LotState#73, #76)
    val relBiz2 = ask(ref, r => LotCommand.ReleaseHoldCommand(lotId, HoldId("biz-2"), r))
    relBiz2 match {
      case Right(ok) =>
        assert(ok.view.decisionTimedOut)
        assert(ok.view.activeHoldsCount == 1L)
      case other => fail(s"Unexpected relBiz2: $other")
    }

    // Releasing the last business hold (decision-timeout-...) clears decisionTimedOut
    val relDt = ask(ref, r => LotCommand.ReleaseHoldCommand(lotId, HoldId(s"decision-timeout-${lotId.value}-1030000"), r))
    relDt match {
      case Right(ok) =>
        assert(!ok.view.decisionTimedOut)
        assert(ok.view.activeHoldsCount == 0L)
      case other => fail(s"Unexpected relDt: $other")
    }
  }

  test("R-14 Single-Field Perturbation Tables: Topology edges (Split, JoinWait, Join, ReworkLoop) and blank attribution") {
    val clockMs = new AtomicLong(1000000L)
    val (_, lotId, woId, ref) = spawnLot(clockMs = clockMs)
    val _ = ask(ref, r => LotCommand.InitializeLotCommand(lotId, woId, 10L, 1000L, NodeId("n-1"), ExecutionTokenId("exec-1"), makeToken(woId, lotId, expiresAtMillis = 5000000L), replyTo = r))

    // Split to 2 active branches first
    val splitOk = ask(ref, r => LotCommand.RecordTopologyEdgeCommand(
      TopologyEdgeRequest.Split(BranchId("b0"), Vector(BranchId("b1"), BranchId("b2")), ForkId("f1"), 10L, 1000L, countsTowardConservation = true, addedBranches = 1L, conservationPreserved = true), r
    ))
    assert(splitOk.map(_.emittedEvents) == Right(Vector("LotSplit")))

    // JoinWait perturbation: itemCount < 0, amountMinor < 0, conservationPreserved = false (kills #378)
    assert(
      ask(ref, r => LotCommand.RecordTopologyEdgeCommand(TopologyEdgeRequest.JoinWait(ForkId("f1"), Vector(BranchId("b1")), conservationPreserved = true, itemCount = -1L, amountMinor = 0L), r)) ==
        Left(CoreRejectCodes.harmless(CoreRejectCodes.OutcomeConservationBroken))
    )
    assert(
      ask(ref, r => LotCommand.RecordTopologyEdgeCommand(TopologyEdgeRequest.JoinWait(ForkId("f1"), Vector(BranchId("b1")), conservationPreserved = true, itemCount = 0L, amountMinor = -1L), r)) ==
        Left(CoreRejectCodes.harmless(CoreRejectCodes.OutcomeConservationBroken))
    )
    assert(
      ask(ref, r => LotCommand.RecordTopologyEdgeCommand(TopologyEdgeRequest.JoinWait(ForkId("f1"), Vector(BranchId("b1")), conservationPreserved = false, itemCount = 0L, amountMinor = 0L), r)) ==
        Left(CoreRejectCodes.harmless(CoreRejectCodes.OutcomeConservationBroken))
    )

    // Join perturbation: conservedItems < 0, conservedAmountMinor < 0, conservationPreserved = false (kills #386, #388)
    assert(
      ask(ref, r => LotCommand.RecordTopologyEdgeCommand(TopologyEdgeRequest.Join(Vector(BranchId("b1"), BranchId("b2")), BranchId("b3"), -1L, 0L, conservationPreserved = true), r)) ==
        Left(CoreRejectCodes.harmless(CoreRejectCodes.OutcomeConservationBroken))
    )
    assert(
      ask(ref, r => LotCommand.RecordTopologyEdgeCommand(TopologyEdgeRequest.Join(Vector(BranchId("b1"), BranchId("b2")), BranchId("b3"), 0L, -1L, conservationPreserved = true), r)) ==
        Left(CoreRejectCodes.harmless(CoreRejectCodes.OutcomeConservationBroken))
    )
    assert(
      ask(ref, r => LotCommand.RecordTopologyEdgeCommand(TopologyEdgeRequest.Join(Vector(BranchId("b1"), BranchId("b2")), BranchId("b3"), 0L, 0L, conservationPreserved = false), r)) ==
        Left(CoreRejectCodes.harmless(CoreRejectCodes.OutcomeConservationBroken))
    )

    // ReworkLoop perturbation: itemCount < 0, amountMinor < 0, conservationPreserved = false (kills #401, #403)
    assert(
      ask(ref, r => LotCommand.RecordTopologyEdgeCommand(TopologyEdgeRequest.ReworkLoop(NodeId("n-2"), NodeId("n-1"), 1, -1L, 0L, nodeReversible = true, conservationPreserved = true), r)) ==
        Left(CoreRejectCodes.harmless(CoreRejectCodes.OutcomeConservationBroken))
    )
    assert(
      ask(ref, r => LotCommand.RecordTopologyEdgeCommand(TopologyEdgeRequest.ReworkLoop(NodeId("n-2"), NodeId("n-1"), 1, 0L, -1L, nodeReversible = true, conservationPreserved = true), r)) ==
        Left(CoreRejectCodes.harmless(CoreRejectCodes.OutcomeConservationBroken))
    )
    assert(
      ask(ref, r => LotCommand.RecordTopologyEdgeCommand(TopologyEdgeRequest.ReworkLoop(NodeId("n-2"), NodeId("n-1"), 1, 0L, 0L, nodeReversible = true, conservationPreserved = false), r)) ==
        Left(CoreRejectCodes.harmless(CoreRejectCodes.OutcomeConservationBroken))
    )

    // Blank attribution perturbation on ApplyDisposition (kills #298)
    val _ = ask(ref, r => LotCommand.DispatchProcessBatchCommand(ProcessBatchId("pb-1"), NodeId("n-1"), ExecutionTokenId("exec-1"), 10L, 1000L, replyTo = r))
    val _ = ask(ref, r => LotCommand.SettleFeedbackCommand(FeedbackId("fb-1"), ProcessBatchId("pb-1"), NodeId("n-1"), 10L, 1000L, SettlementClass.Uncertain, replyTo = r))
    val blankCases = Vector(
      JudgeAttribution(JudgeId(" "), RuleVersion("v1"), ReasonCode("R")),
      JudgeAttribution(JudgeId("j1"), RuleVersion(" "), ReasonCode("R")),
      JudgeAttribution(JudgeId("j1"), RuleVersion("v1"), ReasonCode(" "))
    )
    blankCases.foreach { attr =>
      assert(
        ask(ref, r => LotCommand.ApplyDispositionCommand(lotId, attr, 10L, 1000L, DispositionResolution.Succeeded, replyTo = r)) ==
          Left(CoreRejectCodes.harmless(LotRejectCodes.MissingAuditAttribution))
      )
    }
    // Zero resolvedItems perturbation (kills #300, #301)
    val validAttr = JudgeAttribution(JudgeId("j1"), RuleVersion("v1"), ReasonCode("R"))
    assert(
      ask(ref, r => LotCommand.ApplyDispositionCommand(lotId, validAttr, 0L, 0L, DispositionResolution.Succeeded, replyTo = r)) ==
        Left(CoreRejectCodes.harmless(CoreRejectCodes.OutcomeConservationBroken))
    )
  }

  test("Boundary & guard precision: exact token expiry, AreaOpsTokenScope reject, exact envelopeBudget, zero-item guards, and direct DecisionTimeoutTick") {
    val clockMs = new AtomicLong(1000000L)
    val (_, lotId, woId, ref) = spawnLot(clockMs = clockMs)

    // Exact expiresAt == now MUST reject TOKEN_EXPIRED (kills #29 !isAfter -> isBefore)
    assert(
      ask(ref, r => LotCommand.InitializeLotCommand(lotId, woId, 10L, 1000L, NodeId("n-1"), ExecutionTokenId("exec-1"), makeToken(woId, lotId, expiresAtMillis = 1000000L), replyTo = r)) ==
        Left(CoreRejectCodes.harmless(CoreRejectCodes.TokenExpired))
    )

    // AreaOpsTokenScope MUST reject TOKEN_SCOPE_WORK_ORDER_MISMATCH (covers LotEntity.scala validateToken case _)
    val areaScope = AreaOpsTokenScope
      .create(AreaId("a-1"), "maint", Set(LifecycleCommandKind.Abort), 60000.millis)
      .fold(c => fail(c.businessCode), identity)
    val areaToken = FencingToken(areaScope, TokenGenerations(1L, 1L, 1L, 1L), Instant.ofEpochMilli(5000000L), IssuerProof("cp-1", "k-1", "Ed25519", validSig))
    assert(
      ask(ref, r => LotCommand.InitializeLotCommand(lotId, woId, 10L, 1000L, NodeId("n-1"), ExecutionTokenId("exec-1"), areaToken, replyTo = r)) ==
        Left(CoreRejectCodes.harmless(CoreRejectCodes.TokenScopeWorkOrderMismatch))
    )

    // Exact envelopeBudget == projected.estimatedEnvelopeBytes (256L for init) MUST succeed (kills #33 > -> >=)
    val initOk = ask(ref, r => LotCommand.InitializeLotCommand(
      lotId, woId, 10L, 1000L, NodeId("n-1"), ExecutionTokenId("exec-1"),
      makeToken(woId, lotId, expiresAtMillis = 5000000L),
      envelopeBudgetOverride = Some(EnvelopeBudget(256L + 128L)),
      replyTo = r
    ))
    assert(initOk.map(_.emittedEvents) == Right(Vector("LotInitialized")))

    // Direct DecisionTimeoutTick when !decisionPending is a safe no-op (covers probeReplyTo = None branch)
    ref ! LotCommand.DecisionTimeoutTick

    // Exact envelopeBudget == 384L on Dispatch (256 + 128) MUST succeed (kills #53 > -> >=)
    val dispOk = ask(ref, r => LotCommand.DispatchProcessBatchCommand(ProcessBatchId("pb-1"), NodeId("n-1"), ExecutionTokenId("exec-1"), 6L, 600L, isDecisionPoint = true, replyTo = r))
    assert(dispOk.map(_.emittedEvents) == Right(Vector("ProcessBatchDispatched")))

    // SettleFeedback with batchItems == 0 MUST reject OUTCOME_CONSERVATION_BROKEN (kills #80, #81)
    assert(
      ask(ref, r => LotCommand.SettleFeedbackCommand(FeedbackId("fb-zero"), ProcessBatchId("pb-1"), NodeId("n-1"), 0L, 0L, SettlementClass.Succeeded, replyTo = r)) ==
        Left(CoreRejectCodes.harmless(CoreRejectCodes.OutcomeConservationBroken))
    )

    // Arm decision point and send direct DecisionTimeoutTick early (covers early-rearm probeReplyTo = None)
    val _ = ask(ref, r => LotCommand.AwaitDecisionPointCommand(ProcessBatchId("pb-1"), r))
    clockMs.set(1010000L)
    ref ! LotCommand.DecisionTimeoutTick
    val snapProbe = testKit.createTestProbe[LotView]()
    ref ! LotCommand.GetLotSnapshot(snapProbe.ref)
    val snapAfterEarly = snapProbe.receiveMessage()
    assert(snapAfterEarly.decisionPending)
    assert(snapAfterEarly.decisionTimerActive)
    assert(!snapAfterEarly.decisionTimedOut)
  }

  test("Callback & flag hardening: ApplyHold/ReleaseHold/ApplyDisposition/SettleFeedback/BreakpointDisposition non-terminal flags, clearsDecision isolation, and Fork side-branch drain") {
    val clockMs       = new AtomicLong(1000000L)
    val trackedWaits  = new java.util.concurrent.CopyOnWriteArrayList[HoldId]()
    val clearedWaits  = new java.util.concurrent.CopyOnWriteArrayList[HoldId]()
    val callbacks = LotCallbacks(
      onTrackBreakpointWait = (_, _, hid, _) => { val _ = trackedWaits.add(hid) },
      onClearBreakpointWait = (_, _, hid) => { val _ = clearedWaits.add(hid) }
    )
    val (_, lotId, woId, ref) = spawnLot(clockMs = clockMs, callbacks = callbacks)
    val _ = ask(ref, r => LotCommand.InitializeLotCommand(lotId, woId, 20L, 2000L, NodeId("n-1"), ExecutionTokenId("exec-1"), makeToken(woId, lotId, expiresAtMillis = 5000000L), replyTo = r))

    // Apply business hold -> decisionTimedOut MUST remain false (kills #165)
    val bizAttr = JudgeAttribution(JudgeId("j-1"), RuleVersion("v1"), ReasonCode("BIZ"))
    val ah = ask(ref, r => LotCommand.ApplyHoldCommand(lotId, HoldId("biz-1"), ReasonCode("BIZ"), bizAttr, r))
    ah match {
      case Right(ok) => assert(!ok.view.decisionTimedOut)
      case other     => fail(s"Unexpected ah: $other")
    }
    // Release business hold -> MUST NOT call onClearBreakpointWait and MUST NOT arm stepToNextOutcome (kills #179, #180)
    val rh = ask(ref, r => LotCommand.ReleaseHoldCommand(lotId, HoldId("biz-1"), r))
    rh match {
      case Right(ok) =>
        assert(!ok.view.stepToNextOutcomeArmed)
        assert(clearedWaits.isEmpty)
      case other => fail(s"Unexpected rh: $other")
    }

    // Dispatch 2 batches: pb-dec (decision point) and pb-norm (non-decision point)
    val _ = ask(ref, r => LotCommand.DispatchProcessBatchCommand(ProcessBatchId("pb-dec"), NodeId("n-1"), ExecutionTokenId("exec-1"), 10L, 1000L, isDecisionPoint = true, replyTo = r))
    val _ = ask(ref, r => LotCommand.DispatchProcessBatchCommand(ProcessBatchId("pb-norm"), NodeId("n-2"), ExecutionTokenId("exec-1"), 10L, 1000L, isDecisionPoint = false, replyTo = r))
    val _ = ask(ref, r => LotCommand.AwaitDecisionPointCommand(ProcessBatchId("pb-dec"), r))

    // Non-terminal SettleFeedback on pb-norm -> MUST NOT clear decisionPending (kills #94, #95), MUST keep Active & tokenFresh (kills #153), and next-hop MUST have isDecisionPoint = false (kills #151)
    val ntRes = ask(ref, r => LotCommand.SettleFeedbackCommand(
      FeedbackId("fb-nt"), ProcessBatchId("pb-norm"), NodeId("n-2"), 10L, 1000L,
      SettlementClass.Succeeded, isTerminalSettlement = false,
      nextHopNodeId = Some(NodeId("n-3")), nextHopProcessBatchId = Some(ProcessBatchId("pb-hop")),
      replyTo = r
    ))
    ntRes match {
      case Right(ok) =>
        assert(ok.view.lotPhase == "Active")
        assert(ok.view.tokenFresh)
        assert(ok.view.decisionPending)
      case other => fail(s"Unexpected ntRes: $other")
    }
    assert(
      ask(ref, r => LotCommand.AwaitDecisionPointCommand(ProcessBatchId("pb-hop"), r)) ==
        Left(CoreRejectCodes.harmless(CoreRejectCodes.InvalidState))
    )

    // Settle pb-hop as Uncertain with verification hold -> ApplyDisposition clears verification hold without calling onClearBreakpointWait (kills #325) and keeps decisionPending == true (kills #330, #359) and lotPhase == Active (kills #351..#357)
    val _ = ask(ref, r => LotCommand.SettleFeedbackCommand(
      FeedbackId("fb-unc2"), ProcessBatchId("pb-hop"), NodeId("n-3"), 10L, 1000L,
      SettlementClass.Uncertain, verificationExhausted = true, verificationHoldId = Some(HoldId("vh-cb")), replyTo = r
    ))
    val dispUnc = ask(ref, r => LotCommand.ApplyDispositionCommand(
      lotId, bizAttr, 5L, 500L, DispositionResolution.Succeeded, clearsVerificationHoldId = Some(HoldId("vh-cb")), replyTo = r
    ))
    dispUnc match {
      case Right(ok) =>
        assert(ok.view.lotPhase == "Active")
        assert(ok.view.decisionPending)
        assert(ok.view.tokenFresh)
        assert(clearedWaits.isEmpty)
      case other => fail(s"Unexpected dispUnc: $other")
    }

    // Runnable rework ApplyDisposition on remaining 5 uncertain items -> keeps decisionPending == true (kills #359) & tokenFresh == true (kills #365)
    val dispRw = ask(ref, r => LotCommand.ApplyDispositionCommand(
      lotId, bizAttr, 5L, 500L, DispositionResolution.Rework(NodeId("n-rw"), ExecutionTokenId("exec-1"), ProcessBatchId("pb-rw2")), replyTo = r
    ))
    dispRw match {
      case Right(ok) =>
        assert(ok.view.lotPhase == "Active")
        assert(ok.view.decisionPending)
        assert(ok.view.tokenFresh)
      case other => fail(s"Unexpected dispRw: $other")
    }

    // Expire token via TimeElapsed; non-terminal SettleFeedback on pb-rw2 with tokenFresh=false MUST park (kills #142, #157) without calling onTrackBreakpointWait (kills #161)
    clockMs.set(6000000L)
    val _ = ask(ref, r => LotCommand.TimeElapsedCommand(r))
    trackedWaits.clear()
    val parkNoTok = ask(ref, r => LotCommand.SettleFeedbackCommand(
      FeedbackId("fb-park-notok"), ProcessBatchId("pb-rw2"), NodeId("n-rw"), 5L, 500L,
      SettlementClass.Succeeded, isTerminalSettlement = false, nextHopNodeId = Some(NodeId("n-4")), replyTo = r
    ))
    parkNoTok match {
      case Right(ok) =>
        assert(ok.emittedEvents == Vector("FeedbackSettled", "BreakpointDispatchParked"))
        assert(ok.view.lotPhase == "Active")
        assert(trackedWaits.isEmpty)
      case other => fail(s"Unexpected parkNoTok: $other")
    }
  }

  test("Recovery associatedHoldIds rehydration (#7, #8) and Fork side-branch drain conservation (#411, #412) and BreakpointDisposition guards (#223, #224, #232, #234, #269..#279)") {
    val clockMs      = new AtomicLong(1000000L)
    val trackedWaits = new java.util.concurrent.CopyOnWriteArrayList[HoldId]()
    val callbacks    = LotCallbacks(onTrackBreakpointWait = (_, _, hid, _) => { val _ = trackedWaits.add(hid) })
    val origId       = OriginalLotId("orig-assoc-drain")
    val lotId        = LotId("lot-assoc-drain")
    val woId         = WorkOrderId("wo-assoc-drain")
    val bpAttr       = JudgeAttribution(JudgeId("bp"), RuleVersion("v1"), ReasonCode.Breakpoint)
    val bizAttr      = JudgeAttribution(JudgeId("j"), RuleVersion("v1"), ReasonCode("BIZ"))

    // Primary hold is NOT in activeHolds, but associatedHoldIds contains one non-bp hold + one active bp hold (kills #7, #8)
    // Plus a side-branch pending dispatch (countsTowardConservation = false) alongside primary (kills #411, #412)
    val snapState = LotState(
      originalLotId = origId,
      lotId = lotId,
      workOrderId = woId,
      lotPhase = LotPhase.Active,
      totalItems = 15L,
      totalAmountMinor = 1500L,
      inFlightBatches = Map(
        ProcessBatchId("pb-live") -> LotInFlightBatch(ProcessBatchId("pb-live"), NodeId("n-0"), ExecutionTokenId("exec-1"), 5L, 500L, isDecisionPoint = false, dispatchedAtMillis = 900000L)
      ),
      activeExecutionTokenIds = Set(ExecutionTokenId("exec-1")),
      token = Some(makeToken(woId, lotId, expiresAtMillis = 5000000L)),
      activeHolds = Map(
        HoldId("biz-hold") -> LotHoldEntry(HoldId("biz-hold"), ReasonCode("BIZ"), bizAttr, 900000L),
        HoldId("bp-assoc") -> LotHoldEntry(HoldId("bp-assoc"), ReasonCode.Breakpoint, bpAttr, 900000L)
      ),
      pendingDispatches = Map(
        HoldId("bp-primary-gone") -> LotPendingDispatch(
          primaryHoldId = HoldId("bp-primary-gone"),
          associatedHoldIds = Set(HoldId("biz-hold"), HoldId("bp-assoc")),
          ruleIds = Vector(BreakpointRuleId("r-1")),
          sourceNode = NodeId("n-1"), targetNode = NodeId("n-2"), executionTokenId = ExecutionTokenId("exec-1"),
          itemCount = 10L, amountMinor = 1000L, sourceProcessBatchId = None, sourceFeedbackId = None,
          countsTowardConservation = true, parkedAtMillis = 900000L
        ),
        HoldId("bp-side") -> LotPendingDispatch(
          primaryHoldId = HoldId("bp-side"),
          associatedHoldIds = Set(HoldId("bp-assoc")),
          ruleIds = Vector(BreakpointRuleId("r-2")),
          sourceNode = NodeId("n-1"), targetNode = NodeId("n-side"), executionTokenId = ExecutionTokenId("exec-1"),
          itemCount = 7L, amountMinor = 700L, sourceProcessBatchId = None, sourceFeedbackId = None,
          countsTowardConservation = false, parkedAtMillis = 900000L
        )
      ),
      activeBranchCount = 1L,
      updatedAtMillis = 900000L
    )
    val snapKit = akka.persistence.testkit.scaladsl.SnapshotTestKit(testKit.system)
    snapKit.persistForRecovery(LotEntity.persistenceIdFor(origId), (akka.persistence.testkit.SnapshotMeta(1L, 900000L), snapState))
    val ref = testKit.spawn(LotEntity(origId, lotId, woId, defaultSettings, verifier, callbacks, () => Instant.ofEpochMilli(clockMs.get())))

    // Wait for recovery to finish via snapshot query
    val probe = testKit.createTestProbe[LotView]()
    ref ! LotCommand.GetLotSnapshot(probe.ref)
    val v0 = probe.receiveMessage()
    assert(v0.pendingBreakpointItems == 10L)
    assert(trackedWaits.contains(HoldId("bp-primary-gone")))

    // ApplyBreakpointDisposition zero-items and exceeds-primary-totals perturbations (kills #223, #224, #232, #234)
    assert(
      ask(ref, r => LotCommand.ApplyBreakpointDispositionCommand(lotId, HoldId("bp-assoc"), bpAttr, 0L, 0L, countsTowardConservation = true, isTerminalOutcome = true, replyTo = r)) ==
        Left(CoreRejectCodes.harmless(CoreRejectCodes.OutcomeConservationBroken))
    )
    assert(
      ask(ref, r => LotCommand.ApplyBreakpointDispositionCommand(lotId, HoldId("bp-assoc"), bpAttr, 11L, 500L, countsTowardConservation = true, isTerminalOutcome = true, replyTo = r)) ==
        Left(CoreRejectCodes.harmless(CoreRejectCodes.OutcomeConservationBroken))
    )
    assert(
      ask(ref, r => LotCommand.ApplyBreakpointDispositionCommand(lotId, HoldId("bp-assoc"), bpAttr, 5L, 1001L, countsTowardConservation = true, isTerminalOutcome = true, replyTo = r)) ==
        Left(CoreRejectCodes.harmless(CoreRejectCodes.OutcomeConservationBroken))
    )

    // Release bp-assoc then biz-hold -> drains BOTH bp-primary-gone (10/1000) and bp-side (side-branch 7/700, countsTowardConservation=false)
    // Primary pending becomes 0, inFlight becomes 5 + 10 = 15 (NOT 22 or 12!), killing #411, #412
    val _ = ask(ref, r => LotCommand.ReleaseBreakpointHoldCommand(lotId, HoldId("bp-assoc"), replyTo = r))
    val drainRes = ask(ref, r => LotCommand.ReleaseHoldCommand(lotId, HoldId("biz-hold"), r))
    drainRes match {
      case Right(ok) =>
        assert(ok.emittedEvents.head == "LotHoldReleased")
        assert(ok.emittedEvents.contains("BreakpointDispatchReleased"))
        assert(ok.view.pendingBreakpointItems == 0L)
        assert(ok.view.inFlightItems == 15L)
        assert(ok.view.inFlightAmountMinor == 1500L)
      case other => fail(s"Unexpected drainRes: $other")
    }
  }
}

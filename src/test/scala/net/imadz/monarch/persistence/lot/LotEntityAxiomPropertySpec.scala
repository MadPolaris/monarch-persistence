package net.imadz.monarch.persistence.lot

import akka.actor.testkit.typed.scaladsl.ActorTestKit
import akka.actor.typed.ActorRef
import akka.persistence.testkit.scaladsl.EventSourcedBehaviorTestKit
import com.typesafe.config.ConfigFactory
import net.imadz.monarch.domain._
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funsuite.AnyFunSuite

import java.time.Instant
import java.util.concurrent.atomic.{AtomicInteger, AtomicLong}
import scala.collection.mutable
import scala.concurrent.duration._
import scala.util.Random

/** Deterministic-seed stateful Axiom Property & Out-of-Enum Adversarial Spec for `LotEntity`
  * (Ring 5 Hardening — R-17 / R-18).
  *
  * Executes randomized sequences of valid AND out-of-enum adversarial commands (missing target IDs,
  * mismatched entity identities, stored-vs-cmd flag conflicts, non-conservation side branches,
  * forged amounts, early/expired timer ticks, and crash recovery probes) against the REAL
  * `LotEntity` actor, asserting exact global conservation and state axioms after EVERY step.
  *
  * Zero weak assertions.
  */
final class LotEntityAxiomPropertySpec extends AnyFunSuite with BeforeAndAfterAll {

  private val testKit = ActorTestKit(
    EventSourcedBehaviorTestKit.config
      .withFallback(ConfigFactory.load("lot-reference.conf"))
      .withFallback(ConfigFactory.load())
  )

  override protected def afterAll(): Unit = testKit.shutdownTestKit()

  private val seq      = new AtomicInteger(1)
  private val validSig = "sig-axiom-ok"
  private val verifier: TokenProofVerifier = new TokenProofVerifier {
    override def verify(payload: Array[Byte], proof: IssuerProof, now: Instant): Boolean =
      proof.signatureBase64 == validSig
  }

  private val settings: LotSettings = LotSettings
    .create(
      decisionTimeout = 30.seconds,
      idempotencyWindowSize = 256,
      envelopeBudget = EnvelopeBudget.Default,
      verificationBudgetMaxRetries = 3,
      snapshotEvery = 50,
      keepNSnapshots = 2
    )
    .fold(err => throw new IllegalStateException(err.toString), identity)

  private def makeToken(
      woId: WorkOrderId,
      lotId: LotId,
      lotGen: Long = 1L,
      expiresAtMillis: Long = 9000000L,
      sig: String = validSig
  ): FencingToken =
    FencingToken(
      scope = LotTokenScope(woId, lotId, None),
      generations = TokenGenerations(1L, 1L, lotGen, 1L),
      expiresAt = Instant.ofEpochMilli(expiresAtMillis),
      proof = IssuerProof("cp-axiom", "k-axiom", "Ed25519", sig)
    )

  private def ask(
      ref: ActorRef[LotCommand],
      build: ActorRef[Either[RejectCode, LotMutationReply]] => LotCommand
  ): Either[RejectCode, LotMutationReply] = {
    val probe = testKit.createTestProbe[Either[RejectCode, LotMutationReply]]()
    ref ! build(probe.ref)
    probe.receiveMessage()
  }

  private def snapshot(ref: ActorRef[LotCommand]): LotView = {
    val probe = testKit.createTestProbe[LotView]()
    ref ! LotCommand.GetLotSnapshot(probe.ref)
    probe.receiveMessage()
  }

  private def assertGlobalAxioms(
      view: LotView,
      expectedOrigId: OriginalLotId,
      expectedLotId: LotId,
      expectedWoId: WorkOrderId,
      context: String
  ): Unit = {
    assert(view.originalLotId == expectedOrigId, s"[$context] originalLotId drifted")
    assert(view.lotId == expectedLotId, s"[$context] lotId drifted")
    assert(view.workOrderId == expectedWoId, s"[$context] workOrderId drifted")

    assert(view.completedItems >= 0L, s"[$context] completedItems < 0")
    assert(view.failedItems >= 0L, s"[$context] failedItems < 0")
    assert(view.uncertainItems >= 0L, s"[$context] uncertainItems < 0")
    assert(view.inFlightItems >= 0L, s"[$context] inFlightItems < 0")
    assert(view.pendingBreakpointItems >= 0L, s"[$context] pendingBreakpointItems < 0")

    assert(view.completedAmountMinor >= 0L, s"[$context] completedAmountMinor < 0")
    assert(view.failedAmountMinor >= 0L, s"[$context] failedAmountMinor < 0")
    assert(view.uncertainAmountMinor >= 0L, s"[$context] uncertainAmountMinor < 0")
    assert(view.inFlightAmountMinor >= 0L, s"[$context] inFlightAmountMinor < 0")
    assert(view.pendingBreakpointAmountMinor >= 0L, s"[$context] pendingBreakpointAmountMinor < 0")

    assert(view.activeHoldsCount >= 0L, s"[$context] activeHoldsCount < 0")
    assert(view.breakpointHoldsCount >= 0L, s"[$context] breakpointHoldsCount < 0")
    assert(view.activeHoldsCount >= view.breakpointHoldsCount, s"[$context] breakpointHoldsCount > activeHoldsCount")

    if (view.lotPhase != "Uninitialized") {
      val accountedItems =
        view.completedItems + view.failedItems + view.uncertainItems + view.inFlightItems + view.pendingBreakpointItems
      val accountedAmount =
        view.completedAmountMinor + view.failedAmountMinor + view.uncertainAmountMinor + view.inFlightAmountMinor + view.pendingBreakpointAmountMinor

      assert(
        accountedItems == view.totalItems,
        s"[$context] S2 item conservation violated: accounted=$accountedItems != total=${view.totalItems} (view=$view)"
      )
      assert(
        accountedAmount == view.totalAmountMinor,
        s"[$context] S2 amount conservation violated: accounted=$accountedAmount != total=${view.totalAmountMinor} (view=$view)"
      )
    }

    if (view.lotPhase == "Terminal") {
      assert(view.inFlightItems == 0L, s"[$context] Terminal with inFlightItems=${view.inFlightItems}")
      assert(view.pendingBreakpointItems == 0L, s"[$context] Terminal with pendingBreakpointItems=${view.pendingBreakpointItems}")
      assert(view.uncertainItems == 0L, s"[$context] Terminal with uncertainItems=${view.uncertainItems}")
      assert(view.completedItems + view.failedItems == view.totalItems, s"[$context] Terminal items not closed")
      assert(view.completedAmountMinor + view.failedAmountMinor == view.totalAmountMinor, s"[$context] Terminal amount not closed")
      assert(view.allItemsSettled, s"[$context] Terminal with allItemsSettled=false")
    }

    if (view.inFlightItems == 0L) {
      assert(!view.decisionPending, s"[$context] ghost decisionPending=true while inFlightItems=0")
      assert(!view.decisionTimerActive, s"[$context] ghost decisionTimerActive=true while inFlightItems=0")
    }
  }

  private def runDeterministicPropertySeed(seed: Long, steps: Int): Unit = {
    val rng     = new Random(seed)
    val n       = seq.getAndIncrement()
    val origId  = OriginalLotId(s"orig-prop-$seed-$n")
    val lotId   = LotId(s"lot-prop-$seed-$n")
    val woId    = WorkOrderId(s"wo-prop-$seed-$n")
    val clockMs = new AtomicLong(1000000L)
    val ref = testKit.spawn(
      LotEntity(origId, lotId, woId, settings, verifier, LotCallbacks(), () => Instant.ofEpochMilli(clockMs.get()))
    )

    val totalItems  = (rng.nextInt(5) + 2).toLong * 10L
    val totalAmount = totalItems * 25L

    // Step 0: Identity mismatch attack before init must be rejected cleanly
    val badInitRes = ask(
      ref,
      replyTo =>
        LotCommand.InitializeLotCommand(
          lotId = LotId(s"wrong-lot-$seed"),
          workOrderId = woId,
          totalItems = totalItems,
          totalAmountMinor = totalAmount,
          entryNodeId = NodeId("n-entry"),
          rootExecutionTokenId = ExecutionTokenId("exec-root"),
          token = makeToken(woId, LotId(s"wrong-lot-$seed")),
          replyTo = replyTo
        )
    )
    badInitRes match {
      case Left(rc) =>
        assert(rc == CoreRejectCodes.harmless(LotRejectCodes.LotIdMismatch), s"seed=$seed expected LotIdMismatch, got $rc")
      case Right(ok) =>
        fail(s"seed=$seed InitializeLot with mismatched lotId unexpectedly succeeded: $ok")
    }
    assertGlobalAxioms(snapshot(ref), origId, lotId, woId, s"seed=$seed step=0-bad-init")

    // Step 1: Valid InitializeLot (with entry breakpoint on odd seeds)
    val useEntryBp = (seed % 2L) != 0L
    val entryBpHold = HoldId(s"bp-entry-$seed")
    val initRes = ask(
      ref,
      replyTo =>
        LotCommand.InitializeLotCommand(
          lotId = lotId,
          workOrderId = woId,
          totalItems = totalItems,
          totalAmountMinor = totalAmount,
          entryNodeId = NodeId("n-entry"),
          rootExecutionTokenId = ExecutionTokenId("exec-root"),
          token = makeToken(woId, lotId, lotGen = 1L),
          entryBreakpointRuleIds = if (useEntryBp) Vector(BreakpointRuleId("bp-rule-entry")) else Vector.empty,
          entryBreakpointHoldId = if (useEntryBp) Some(entryBpHold) else None,
          replyTo = replyTo
        )
    )
    initRes match {
      case Right(reply) =>
        assert(reply.view.lotPhase == "Active", s"seed=$seed expected Active after init")
        assert(reply.view.lotId == lotId && reply.view.workOrderId == woId, s"seed=$seed identity mismatch after init")
      case Left(err) =>
        fail(s"seed=$seed valid InitializeLot failed: $err")
    }

    val knownBatches = mutable.ArrayBuffer[(ProcessBatchId, Long, Long, Boolean)]()
    val knownBizHolds = mutable.ArrayBuffer[HoldId]()
    val knownBpHolds  = mutable.ArrayBuffer[HoldId]()
    if (useEntryBp) {
      knownBpHolds += entryBpHold
      assertGlobalAxioms(snapshot(ref), origId, lotId, woId, s"seed=$seed step=1-init-bp")
    } else {
      val initPb = ProcessBatchId(s"pb-init-$seed-$n")
      val dispRes = ask(
        ref,
        replyTo =>
          LotCommand.DispatchProcessBatchCommand(
            processBatchId = initPb,
            nodeId = NodeId("n-entry"),
            executionTokenId = ExecutionTokenId("exec-root"),
            itemCount = totalItems,
            amountMinor = totalAmount,
            isDecisionPoint = (seed % 3L == 0L),
            replyTo = replyTo
          )
      )
      dispRes match {
        case Right(reply) =>
          knownBatches += ((initPb, totalItems, totalAmount, seed % 3L == 0L))
          assertGlobalAxioms(reply.view, origId, lotId, woId, s"seed=$seed step=1-initial-dispatch")
        case Left(err) =>
          fail(s"seed=$seed initial DispatchProcessBatch failed: $err")
      }
    }

    var lotGen = 1L
    var step   = 1
    while (step <= steps) {
      clockMs.addAndGet((rng.nextInt(15) + 1).toLong * 1000L)
      val op = rng.nextInt(11)
      val ctx = s"seed=$seed step=$step op=$op"

      op match {
        case 0 =>
          // ApplyHold (business or breakpoint — breakpoint hold without pendingDispatch primes absence attack)
          val isBp   = rng.nextBoolean()
          val holdId = HoldId(s"h-${if (isBp) "bp" else "biz"}-$seed-$step")
          val reason = if (isBp) ReasonCode.Breakpoint else ReasonCode("RISK_REVIEW")
          val res = ask(
            ref,
            replyTo =>
              LotCommand.ApplyHoldCommand(
                lotId = lotId,
                holdId = holdId,
                reasonCode = reason,
                attribution = JudgeAttribution(JudgeId("judge-prop"), RuleVersion(s"v-$step"), reason),
                replyTo = replyTo
              )
          )
          res match {
            case Right(_) =>
              if (isBp) knownBpHolds += holdId else knownBizHolds += holdId
            case Left(_) => ()
          }

        case 1 =>
          // ReleaseHold (known business hold or unknown hold)
          val holdId =
            if (knownBizHolds.nonEmpty && rng.nextInt(4) > 0) knownBizHolds(rng.nextInt(knownBizHolds.size))
            else HoldId(s"missing-hold-$step")
          ask(ref, replyTo => LotCommand.ReleaseHoldCommand(lotId, holdId, replyTo))

        case 2 =>
          // ApplyBreakpointDisposition (mix of real bp hold WITHOUT pendingDispatch [absence attack], real entry bp hold, and unknown hold)
          val holdId =
            if (knownBpHolds.nonEmpty && rng.nextInt(3) > 0) knownBpHolds(rng.nextInt(knownBpHolds.size))
            else HoldId(s"ghost-bp-$step")
          val terminal = rng.nextBoolean()
          val items    = if (rng.nextBoolean()) totalItems else 10L
          val amount   = if (rng.nextInt(4) == 0) items * 99L else items * 25L // occasional forged amount
          ask(
            ref,
            replyTo =>
              LotCommand.ApplyBreakpointDispositionCommand(
                lotId = lotId,
                holdId = holdId,
                attribution = JudgeAttribution(JudgeId("judge-prop"), RuleVersion(s"v-$step"), ReasonCode.Breakpoint),
                pendingItems = items,
                pendingAmountMinor = amount,
                countsTowardConservation = true,
                isTerminalOutcome = terminal,
                targetNodeId = if (terminal) None else Some(NodeId(s"n-redirect-$step")),
                targetProcessBatchId = if (terminal) None else Some(ProcessBatchId(s"pb-bp-$seed-$step")),
                replyTo = replyTo
              )
          )

        case 3 =>
          // ReleaseBreakpointHold
          val holdId =
            if (knownBpHolds.nonEmpty && rng.nextInt(3) > 0) knownBpHolds(rng.nextInt(knownBpHolds.size))
            else HoldId(s"ghost-rel-bp-$step")
          ask(
            ref,
            replyTo =>
              LotCommand.ReleaseBreakpointHoldCommand(
                lotId = lotId,
                holdId = holdId,
                stepToNextOutcome = rng.nextBoolean(),
                replyTo = replyTo
              )
          )

        case 4 =>
          // SettleFeedback (including stored-vs-cmd isDecisionPoint conflict, non-terminal next-hop, uncertain, forged amount)
          val target =
            if (knownBatches.nonEmpty && rng.nextInt(4) > 0) knownBatches(rng.nextInt(knownBatches.size))
            else (ProcessBatchId(s"unknown-pb-$step"), 10L, 250L, false)
          val (pbId, bItems, bAmt, _) = target
          val cls = rng.nextInt(3) match {
            case 0 => SettlementClass.Succeeded
            case 1 => SettlementClass.Failed
            case _ => SettlementClass.Uncertain
          }
          val isTerminal = cls != SettlementClass.Succeeded || rng.nextBoolean()
          val nextPbId   = ProcessBatchId(s"pb-hop-$seed-$step")
          val nextBpHold = HoldId(s"bp-hop-$seed-$step")
          val withNextBp = !isTerminal && rng.nextBoolean()
          val forgedAmt  = if (rng.nextInt(5) == 0) bAmt + 1L else bAmt
          val res = ask(
            ref,
            replyTo =>
              LotCommand.SettleFeedbackCommand(
                feedbackId = FeedbackId(s"fb-$seed-$step"),
                processBatchId = pbId,
                nodeId = NodeId("n-entry"),
                batchItems = bItems,
                batchAmountMinor = forgedAmt,
                settlementClass = cls,
                isTerminalSettlement = isTerminal,
                isDecisionPointNode = false, // intentionally false to attack stored batch.isDecisionPoint=true
                nextHopNodeId = if (isTerminal) None else Some(NodeId(s"n-next-$step")),
                nextHopExecutionTokenId = if (isTerminal) None else Some(ExecutionTokenId(s"exec-$step")),
                nextHopProcessBatchId = if (isTerminal) None else Some(nextPbId),
                nextHopBreakpointRuleIds = if (withNextBp) Vector(BreakpointRuleId("bp-rule-hop")) else Vector.empty,
                nextHopBreakpointHoldId = if (withNextBp) Some(nextBpHold) else None,
                replyTo = replyTo
              )
          )
          res match {
            case Right(_) =>
              if (!isTerminal && !withNextBp) knownBatches += ((nextPbId, bItems, bAmt, false))
              if (withNextBp) knownBpHolds += nextBpHold
            case Left(_) => ()
          }

        case 5 =>
          // ApplyDisposition on uncertain items (Succeeded / Failed / Rework)
          val v = snapshot(ref)
          val resItems = if (v.uncertainItems > 0L) v.uncertainItems else 10L
          val resAmt   = if (v.uncertainAmountMinor > 0L) v.uncertainAmountMinor else 250L
          val reworkPb = ProcessBatchId(s"pb-rework-$seed-$step")
          val resolution: DispositionResolution = rng.nextInt(3) match {
            case 0 => DispositionResolution.Succeeded
            case 1 => DispositionResolution.Failed
            case _ =>
              DispositionResolution.Rework(
                targetNodeId = NodeId(s"n-rework-$step"),
                executionTokenId = ExecutionTokenId(s"exec-rw-$step"),
                processBatchId = reworkPb,
                isDecisionPoint = rng.nextBoolean()
              )
          }
          val res = ask(
            ref,
            replyTo =>
              LotCommand.ApplyDispositionCommand(
                lotId = lotId,
                attribution = JudgeAttribution(JudgeId("judge-prop"), RuleVersion(s"v-$step"), ReasonCode("RISK_REVIEW")),
                resolvedItems = resItems,
                resolvedAmountMinor = resAmt,
                resolution = resolution,
                replyTo = replyTo
              )
          )
          res match {
            case Right(_) =>
              resolution match {
                case DispositionResolution.Rework(_, _, pb, isDp) =>
                  knownBatches += ((pb, resItems, resAmt, isDp))
                case _ => ()
              }
            case Left(_) => ()
          }

        case 6 =>
          // AwaitDecisionPoint
          val pbId =
            if (knownBatches.nonEmpty) knownBatches(rng.nextInt(knownBatches.size))._1
            else ProcessBatchId(s"missing-dp-$step")
          ask(ref, replyTo => LotCommand.AwaitDecisionPointCommand(pbId, replyTo))

        case 7 =>
          // DecisionTimeoutTickProbe (early or late)
          if (rng.nextBoolean()) clockMs.addAndGet(35000L)
          ask(ref, replyTo => LotCommand.DecisionTimeoutTickProbe(replyTo))

        case 8 =>
          // MarkAwaitingToken / UpdateToken
          if (rng.nextBoolean()) {
            ask(ref, replyTo => LotCommand.MarkAwaitingTokenCommand(replyTo))
          } else {
            lotGen += 1L
            val tok = makeToken(woId, lotId, lotGen = lotGen, expiresAtMillis = clockMs.get() + 5000000L)
            ask(ref, replyTo => LotCommand.UpdateTokenCommand(UpdateToken(tok), replyTo))
          }

        case 9 =>
          // TimeElapsed / RecoveryProbe
          if (rng.nextBoolean()) {
            ask(ref, replyTo => LotCommand.TimeElapsedCommand(replyTo))
          } else {
            ask(ref, replyTo => LotCommand.TriggerRecoveryProbe(replyTo))
          }

        case _ =>
          // DispatchProcessBatch (always out-of-budget once lot is conserved; must preserve conservation)
          val pbId = ProcessBatchId(s"pb-extra-$seed-$step")
          ask(
            ref,
            replyTo =>
              LotCommand.DispatchProcessBatchCommand(
                processBatchId = pbId,
                nodeId = NodeId(s"n-extra-$step"),
                executionTokenId = ExecutionTokenId(s"exec-extra-$step"),
                itemCount = 5L,
                amountMinor = 125L,
                isDecisionPoint = true,
                replyTo = replyTo
              )
          )
      }

      assertGlobalAxioms(snapshot(ref), origId, lotId, woId, ctx)
      step += 1
    }
  }

  test("Deterministic stateful Axiom Property: 5 seeds x 45 adversarial steps preserve exact S2 conservation & identity") {
    val seeds = Vector(20261224L, 1337L, 424242L, 9001L, 77777L)
    seeds.foreach(seed => runDeterministicPropertySeed(seed, steps = 45))
  }

  test("Out-of-enum adversarial probe: stored-vs-cmd isDecisionPoint conflict clears decision timer cleanly") {
    val n       = seq.getAndIncrement()
    val origId  = OriginalLotId(s"orig-adv-$n")
    val lotId   = LotId(s"lot-adv-$n")
    val woId    = WorkOrderId(s"wo-adv-$n")
    val clockMs = new AtomicLong(1000000L)
    val ref = testKit.spawn(
      LotEntity(origId, lotId, woId, settings, verifier, LotCallbacks(), () => Instant.ofEpochMilli(clockMs.get()))
    )

    val initRes = ask(
      ref,
      replyTo =>
        LotCommand.InitializeLotCommand(
          lotId = lotId,
          workOrderId = woId,
          totalItems = 100L,
          totalAmountMinor = 5000L,
          entryNodeId = NodeId("n-entry"),
          rootExecutionTokenId = ExecutionTokenId("exec-root"),
          token = makeToken(woId, lotId),
          replyTo = replyTo
        )
    )
    assert(initRes.fold(_ => false, _.view.lotPhase == "Active"))

    val dpBatch = ProcessBatchId(s"pb-dp-$n")
    val dispRes = ask(
      ref,
      replyTo =>
        LotCommand.DispatchProcessBatchCommand(
          processBatchId = dpBatch,
          nodeId = NodeId("n-dp"),
          executionTokenId = ExecutionTokenId("exec-root"),
          itemCount = 100L,
          amountMinor = 5000L,
          isDecisionPoint = true,
          replyTo = replyTo
        )
    )
    assert(dispRes.fold(_ => false, _.view.inFlightItems == 100L))

    val awaitRes = ask(ref, replyTo => LotCommand.AwaitDecisionPointCommand(dpBatch, replyTo))
    assert(awaitRes.fold(_ => false, v => v.view.decisionPending && v.view.decisionTimerActive))

    // Stored batch.isDecisionPoint == true, but caller sends cmd.isDecisionPointNode == false
    val settleRes = ask(
      ref,
      replyTo =>
        LotCommand.SettleFeedbackCommand(
          feedbackId = FeedbackId(s"fb-dp-$n"),
          processBatchId = dpBatch,
          nodeId = NodeId("n-dp"),
          batchItems = 100L,
          batchAmountMinor = 5000L,
          settlementClass = SettlementClass.Succeeded,
          isTerminalSettlement = true,
          isDecisionPointNode = false,
          replyTo = replyTo
        )
    )
    settleRes match {
      case Right(reply) =>
        assert(!reply.view.decisionPending, "stored batch.isDecisionPoint=true must clear decisionPending")
        assert(!reply.view.decisionTimerActive, "stored batch.isDecisionPoint=true must disarm decisionTimerActive")
        assert(reply.view.lotPhase == "Terminal")
        assertGlobalAxioms(reply.view, origId, lotId, woId, "stored-vs-cmd-post")
      case Left(err) =>
        fail(s"SettleFeedback on decision batch failed: $err")
    }
  }
}

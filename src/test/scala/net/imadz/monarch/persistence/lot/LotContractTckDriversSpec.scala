package net.imadz.monarch.persistence.lot

import akka.actor.testkit.typed.scaladsl.ActorTestKit
import akka.actor.typed.ActorRef
import akka.persistence.testkit.SnapshotMeta
import akka.persistence.testkit.scaladsl.{EventSourcedBehaviorTestKit, SnapshotTestKit}
import com.typesafe.config.ConfigFactory
import net.imadz.monarch.domain._
import org.scalatest.BeforeAndAfterAll

import java.time.Instant
import java.util.concurrent.atomic.AtomicLong
import scala.concurrent.duration._

private[lot] object LotContractTckHarness {

  final case class SeedSpec(
      lotPhase: String,
      holdKind: String,
      decisionPending: Boolean,
      decisionTimerActive: Boolean,
      decisionTimedOut: Boolean,
      stepToNextOutcomeArmed: Boolean,
      allItemsSettled: Boolean,
      hasUncertainItems: Boolean,
      totalItems: Long,
      totalAmountMinor: Long = 0L,
      completedItems: Long,
      completedAmountMinor: Long = 0L,
      failedItems: Long,
      failedAmountMinor: Long = 0L,
      uncertainItems: Long,
      uncertainAmountMinor: Long = 0L,
      inFlightItems: Long,
      inFlightAmountMinor: Long = 0L,
      pendingBreakpointItems: Long,
      pendingBreakpointAmountMinor: Long = 0L,
      activeHoldsCount: Long,
      breakpointHoldsCount: Long,
      awaitingToken: Boolean,
      tokenFresh: Boolean,
      historyVisitCount: Long = 0L,
      tokenGen: Long = 1L,
      activeBranchCount: Long,
      waitingJoinCount: Long
  )

  final case class SeededLot(
      originalLotId: OriginalLotId,
      lotId: LotId,
      workOrderId: WorkOrderId,
      ref: ActorRef[LotCommand],
      clockMs: AtomicLong,
      firstBizHoldId: Option[HoldId],
      firstBpHoldId: Option[HoldId],
      targetBatchId: ProcessBatchId,
      settledFeedbackId: FeedbackId,
      rootExecTokenId: ExecutionTokenId
  )

  private val idCounter   = new AtomicLong(1L)
  val BaseTimeMillis      = 1000000L
  val DecisionTimeoutMs   = 30000L
  val ValidSignature      = "valid-sig"
  val InvalidSignature    = "bad-sig"
  val RootExecTokenId     = ExecutionTokenId("exec-root")
  val InvalidExecTokenId  = ExecutionTokenId("exec-unknown")
  val EntryNodeId         = NodeId("node-entry")
  val NextHopNodeId       = NodeId("node-next")
  val SettledFeedbackId   = FeedbackId("fb-already-settled")
  val FreshFeedbackId     = FeedbackId("fb-fresh")
  val DefaultAttr         = JudgeAttribution(JudgeId("judge-tck"), RuleVersion("v1"), ReasonCode("BIZ_HOLD"))
  val BpAttr              = JudgeAttribution(JudgeId("breakpoint-policy"), RuleVersion("v1"), ReasonCode.Breakpoint)

  val StubVerifier: TokenProofVerifier = new TokenProofVerifier {
    override def verify(payload: Array[Byte], proof: IssuerProof, now: Instant): Boolean =
      proof.signatureBase64 == ValidSignature
  }

  def newTestKit(): ActorTestKit =
    ActorTestKit(
      EventSourcedBehaviorTestKit.config
        .withFallback(ConfigFactory.load("lot-reference.conf"))
        .withFallback(ConfigFactory.load())
    )

  def makeToken(
      woId: WorkOrderId,
      lotId: LotId,
      lotGen: Long,
      expiresAtMillis: Long,
      proofValid: Boolean
  ): FencingToken =
    FencingToken(
      scope = LotTokenScope(woId, lotId, None),
      generations = TokenGenerations(1L, 1L, lotGen, 1L),
      expiresAt = Instant.ofEpochMilli(expiresAtMillis),
      proof = IssuerProof("cp-tck", "k1", "Ed25519", if (proofValid) ValidSignature else InvalidSignature)
    )

  def seedLot(
      testKit: ActorTestKit,
      seed: SeedSpec,
      targetBatchItemsOpt: Option[Long] = None,
      targetBatchAmountOpt: Option[Long] = None,
      targetBatchMatchItems: Boolean = true,
      targetBatchMatchAmount: Boolean = true,
      targetBatchIsDecision: Boolean = false,
      targetPendingItemsOpt: Option[Long] = None,
      targetPendingAmountOpt: Option[Long] = None,
      targetPendingCountsTowardConservation: Boolean = true,
      targetPendingMatchesEntry: Boolean = true,
      seedSettledFeedback: Boolean = false,
      cachedTokenUnexpiredOverride: Option[Boolean] = None,
      envelopeMaxBytes: Long = EnvelopeBudget.DefaultMaxBytes,
      decisionArmedAtOffsetMs: Long = 0L
  ): SeededLot = {
    val seq    = idCounter.getAndIncrement()
    val origId = OriginalLotId(s"orig-lot-$seq")
    val lotId  = LotId(s"lot-$seq")
    val woId   = WorkOrderId(s"wo-$seq")
    val clockMs = new AtomicLong(BaseTimeMillis)
    val budget = EnvelopeBudget.create(envelopeMaxBytes).fold(e => throw new IllegalStateException(e.toString), identity)
    val settings = LotSettings.create(
      decisionTimeout = DecisionTimeoutMs.millis,
      idempotencyWindowSize = 1024,
      envelopeBudget = budget,
      verificationBudgetMaxRetries = 3,
      snapshotEvery = 100,
      keepNSnapshots = 2
    ).fold(e => throw new IllegalStateException(e.toString), identity)

    val phase = seed.lotPhase match {
      case "Uninitialized" => LotPhase.Uninitialized
      case "Active"        => LotPhase.Active
      case "Terminal"      => LotPhase.Terminal
      case other           => throw new IllegalStateException(s"Unknown lotPhase: $other")
    }

    val bpCount  = seed.breakpointHoldsCount.toInt
    val bizCount = (seed.activeHoldsCount - seed.breakpointHoldsCount).toInt
    val bpHolds: Vector[(HoldId, LotHoldEntry)] = (1 to bpCount).toVector.map { i =>
      val hid = HoldId(s"bp-hold-$i")
      hid -> LotHoldEntry(hid, ReasonCode.Breakpoint, BpAttr, BaseTimeMillis)
    }
    val bizHolds: Vector[(HoldId, LotHoldEntry)] = (1 to bizCount).toVector.map { i =>
      val hid = HoldId(s"biz-hold-$i")
      hid -> LotHoldEntry(hid, ReasonCode("RISK_REVIEW"), DefaultAttr, BaseTimeMillis, isDecisionTimeoutHold = seed.decisionTimedOut && i == 1)
    }
    val allHolds = (bpHolds ++ bizHolds).toMap

    val targetBatchId = ProcessBatchId(s"pb-target-$seq")
    val inFlightMap: Map[ProcessBatchId, LotInFlightBatch] =
      if (seed.inFlightItems <= 0L) {
        Map.empty
      } else if (!targetBatchMatchItems) {
        targetBatchItemsOpt match {
          case Some(tItems) if tItems > 0L && tItems < seed.inFlightItems =>
            // Put entire in-flight total on targetBatchId so batch.itemCount != tItems
            Map(
              targetBatchId -> LotInFlightBatch(targetBatchId, EntryNodeId, RootExecTokenId, seed.inFlightItems, seed.inFlightAmountMinor, targetBatchIsDecision || seed.decisionPending, BaseTimeMillis)
            )
          case _ if seed.inFlightItems >= 2L =>
            val otherId = ProcessBatchId(s"pb-other-$seq")
            Map(
              targetBatchId -> LotInFlightBatch(targetBatchId, EntryNodeId, RootExecTokenId, seed.inFlightItems - 1L, 0L, targetBatchIsDecision, BaseTimeMillis),
              otherId -> LotInFlightBatch(otherId, EntryNodeId, RootExecTokenId, 1L, seed.inFlightAmountMinor, !targetBatchIsDecision && seed.decisionPending, BaseTimeMillis)
            )
          case _ =>
            Map(
              targetBatchId -> LotInFlightBatch(targetBatchId, EntryNodeId, RootExecTokenId, seed.inFlightItems, seed.inFlightAmountMinor, targetBatchIsDecision || seed.decisionPending, BaseTimeMillis)
            )
        }
      } else if (!targetBatchMatchAmount) {
        val tItems = targetBatchItemsOpt.filter(i => i > 0L && i <= seed.inFlightItems).getOrElse(seed.inFlightItems)
        val tAmt   = targetBatchAmountOpt.getOrElse(seed.inFlightAmountMinor)
        if (tItems < seed.inFlightItems) {
          val altAmt = if (tAmt == 0L) seed.inFlightAmountMinor else 0L
          val rItems = seed.inFlightItems - tItems
          val rAmt   = seed.inFlightAmountMinor - altAmt
          val otherId = ProcessBatchId(s"pb-other-$seq")
          Map(
            targetBatchId -> LotInFlightBatch(targetBatchId, EntryNodeId, RootExecTokenId, tItems, altAmt, targetBatchIsDecision, BaseTimeMillis),
            otherId -> LotInFlightBatch(otherId, EntryNodeId, RootExecTokenId, rItems, rAmt, !targetBatchIsDecision && seed.decisionPending, BaseTimeMillis)
          )
        } else {
          Map(
            targetBatchId -> LotInFlightBatch(targetBatchId, EntryNodeId, RootExecTokenId, seed.inFlightItems, seed.inFlightAmountMinor, targetBatchIsDecision || seed.decisionPending, BaseTimeMillis)
          )
        }
      } else {
        targetBatchItemsOpt match {
          case Some(tItems) if tItems > 0L && tItems < seed.inFlightItems =>
            val tAmt   = targetBatchAmountOpt.filter(a => a >= 0L && a <= seed.inFlightAmountMinor).getOrElse(math.min(seed.inFlightAmountMinor, tItems))
            val rItems = seed.inFlightItems - tItems
            val rAmt   = math.max(0L, seed.inFlightAmountMinor - tAmt)
            val otherId = ProcessBatchId(s"pb-other-$seq")
            Map(
              targetBatchId -> LotInFlightBatch(targetBatchId, EntryNodeId, RootExecTokenId, tItems, tAmt, targetBatchIsDecision, BaseTimeMillis),
              otherId -> LotInFlightBatch(otherId, EntryNodeId, RootExecTokenId, rItems, rAmt, !targetBatchIsDecision && seed.decisionPending, BaseTimeMillis)
            )
          case _ =>
            Map(
              targetBatchId -> LotInFlightBatch(targetBatchId, EntryNodeId, RootExecTokenId, seed.inFlightItems, seed.inFlightAmountMinor, targetBatchIsDecision || seed.decisionPending, BaseTimeMillis)
            )
        }
      }

    val firstBpHoldId = bpHolds.headOption.map(_._1)
    val pendingMap: Map[HoldId, LotPendingDispatch] = {
      val basePrimaryKey = firstBpHoldId.getOrElse(HoldId(s"deferred-park-$seq"))
      if (!targetPendingCountsTowardConservation && firstBpHoldId.isDefined) {
        val sideKey   = firstBpHoldId.get
        val baseItems = targetPendingItemsOpt.filter(_ > 0L).getOrElse(1L)
        val baseAmt   = targetPendingAmountOpt.filter(_ >= 0L).getOrElse(0L)
        val sideEntry = sideKey -> LotPendingDispatch(
          primaryHoldId = sideKey,
          associatedHoldIds = Set(sideKey),
          ruleIds = Vector(BreakpointRuleId("r-side")),
          sourceNode = EntryNodeId,
          targetNode = NextHopNodeId,
          executionTokenId = RootExecTokenId,
          itemCount = if (targetPendingMatchesEntry) baseItems else baseItems + 1L,
          amountMinor = baseAmt,
          sourceProcessBatchId = None,
          sourceFeedbackId = None,
          countsTowardConservation = false,
          parkedAtMillis = BaseTimeMillis
        )
        if (seed.pendingBreakpointItems > 0L) {
          val otherKey = HoldId(s"deferred-primary-$seq")
          Map(
            sideEntry,
            otherKey -> LotPendingDispatch(
              primaryHoldId = otherKey,
              associatedHoldIds = Set.empty,
              ruleIds = Vector.empty,
              sourceNode = EntryNodeId,
              targetNode = NextHopNodeId,
              executionTokenId = RootExecTokenId,
              itemCount = seed.pendingBreakpointItems,
              amountMinor = seed.pendingBreakpointAmountMinor,
              sourceProcessBatchId = None,
              sourceFeedbackId = None,
              countsTowardConservation = true,
              parkedAtMillis = BaseTimeMillis
            )
          )
        } else {
          Map(sideEntry)
        }
      } else if (seed.pendingBreakpointItems <= 0L) {
        Map.empty
      } else if (!targetPendingMatchesEntry) {
        // Put a mismatched non-conservation entry on basePrimaryKey and the exact conservation totals on otherKey
        val otherKey = HoldId(s"deferred-rem-$seq")
        Map(
          basePrimaryKey -> LotPendingDispatch(
            primaryHoldId = basePrimaryKey,
            associatedHoldIds = firstBpHoldId.toSet,
            ruleIds = Vector.empty,
            sourceNode = EntryNodeId,
            targetNode = NextHopNodeId,
            executionTokenId = RootExecTokenId,
            itemCount = targetPendingItemsOpt.filter(_ > 0L).getOrElse(1L) + 1L,
            amountMinor = targetPendingAmountOpt.filter(_ >= 0L).getOrElse(0L) + 1L,
            sourceProcessBatchId = None,
            sourceFeedbackId = None,
            countsTowardConservation = false,
            parkedAtMillis = BaseTimeMillis
          ),
          otherKey -> LotPendingDispatch(
            primaryHoldId = otherKey,
            associatedHoldIds = Set.empty,
            ruleIds = Vector.empty,
            sourceNode = EntryNodeId,
            targetNode = NextHopNodeId,
            executionTokenId = RootExecTokenId,
            itemCount = seed.pendingBreakpointItems,
            amountMinor = seed.pendingBreakpointAmountMinor,
            sourceProcessBatchId = None,
            sourceFeedbackId = None,
            countsTowardConservation = true,
            parkedAtMillis = BaseTimeMillis
          )
        )
      } else {
        targetPendingItemsOpt match {
          case Some(tItems) if tItems > 0L && tItems < seed.pendingBreakpointItems =>
            val tAmt   = targetPendingAmountOpt.filter(a => a >= 0L && a <= seed.pendingBreakpointAmountMinor).getOrElse(math.min(seed.pendingBreakpointAmountMinor, tItems))
            val rItems = seed.pendingBreakpointItems - tItems
            val rAmt   = math.max(0L, seed.pendingBreakpointAmountMinor - tAmt)
            val otherKey = HoldId(s"deferred-rem-$seq")
            Map(
              basePrimaryKey -> LotPendingDispatch(
                primaryHoldId = basePrimaryKey,
                associatedHoldIds = firstBpHoldId.toSet,
                ruleIds = Vector.empty,
                sourceNode = EntryNodeId,
                targetNode = NextHopNodeId,
                executionTokenId = RootExecTokenId,
                itemCount = tItems,
                amountMinor = tAmt,
                sourceProcessBatchId = None,
                sourceFeedbackId = None,
                countsTowardConservation = true,
                parkedAtMillis = BaseTimeMillis
              ),
              otherKey -> LotPendingDispatch(
                primaryHoldId = otherKey,
                associatedHoldIds = Set.empty,
                ruleIds = Vector.empty,
                sourceNode = EntryNodeId,
                targetNode = NextHopNodeId,
                executionTokenId = RootExecTokenId,
                itemCount = rItems,
                amountMinor = rAmt,
                sourceProcessBatchId = None,
                sourceFeedbackId = None,
                countsTowardConservation = true,
                parkedAtMillis = BaseTimeMillis
              )
            )
          case _ =>
            Map(
              basePrimaryKey -> LotPendingDispatch(
                primaryHoldId = basePrimaryKey,
                associatedHoldIds = firstBpHoldId.toSet,
                ruleIds = Vector.empty,
                sourceNode = EntryNodeId,
                targetNode = NextHopNodeId,
                executionTokenId = RootExecTokenId,
                itemCount = seed.pendingBreakpointItems,
                amountMinor = seed.pendingBreakpointAmountMinor,
                sourceProcessBatchId = None,
                sourceFeedbackId = None,
                countsTowardConservation = true,
                parkedAtMillis = BaseTimeMillis
              )
            )
        }
      }
    }

    val history =
      if (seed.historyVisitCount > 0L) {
        HistorySummary(
          Map(
            EntryNodeId -> NodeSummary(
              visitCount = seed.historyVisitCount.toInt,
              lastCategory = OutcomeCategory.Succeeded,
              totalSucceeded = seed.completedItems,
              totalFailed = seed.failedItems,
              totalUncertain = seed.uncertainItems,
              firstEnteredAtMillis = BaseTimeMillis,
              lastExitedAtMillis = BaseTimeMillis
            )
          )
        )
      } else {
        HistorySummary(Map.empty)
      }

    val tokenOpt: Option[FencingToken] =
      if (phase == LotPhase.Uninitialized) None
      else {
        val unexpired = cachedTokenUnexpiredOverride.getOrElse(seed.tokenFresh)
        val expMs     = if (unexpired) BaseTimeMillis + 3600000L else BaseTimeMillis - 1000L
        Some(makeToken(woId, lotId, math.max(1L, seed.tokenGen), expMs, proofValid = true))
      }

    if (phase != LotPhase.Uninitialized) {
      val snapshotState = LotState(
        originalLotId = origId,
        lotId = lotId,
        workOrderId = woId,
        lotPhase = phase,
        totalItems = seed.totalItems,
        totalAmountMinor = seed.totalAmountMinor,
        completedItems = seed.completedItems,
        completedAmountMinor = seed.completedAmountMinor,
        failedItems = seed.failedItems,
        failedAmountMinor = seed.failedAmountMinor,
        uncertainItems = seed.uncertainItems,
        uncertainAmountMinor = seed.uncertainAmountMinor,
        inFlightBatches = inFlightMap,
        activeExecutionTokenIds = Set(RootExecTokenId),
        token = tokenOpt,
        awaitingToken = seed.awaitingToken,
        activeHolds = allHolds,
        pendingDispatches = pendingMap,
        historySummary = history,
        settledFeedbackIds = if (seedSettledFeedback) Vector(SettledFeedbackId) else Vector.empty,
        idempotencyWindowSize = 1024,
        envelopeMaxBytes = envelopeMaxBytes,
        decisionTimedOut = seed.decisionTimedOut,
        stepToNextOutcomeArmed = seed.stepToNextOutcomeArmed,
        activeBranchCount = seed.activeBranchCount,
        waitingJoinCount = seed.waitingJoinCount,
        updatedAtMillis = BaseTimeMillis
      )
      SnapshotTestKit(testKit.system).persistForRecovery(
        LotEntity.persistenceIdFor(origId),
        (SnapshotMeta(1L, BaseTimeMillis), snapshotState)
      )
    }

    val ref = testKit.spawn(
      LotEntity.applyWithRecoveryMode(
        originalLotId = origId,
        lotId = lotId,
        workOrderId = woId,
        settings = settings,
        verifier = StubVerifier,
        callbacks = LotCallbacks(),
        clock = () => Instant.ofEpochMilli(clockMs.get()),
        autoArmOnRecovery = false,
        initialTokenFresh = seed.tokenFresh,
        initialDecisionPending = seed.decisionPending,
        initialDecisionArmedAtMillis = BaseTimeMillis - decisionArmedAtOffsetMs
      )
    )

    SeededLot(
      originalLotId = origId,
      lotId = lotId,
      workOrderId = woId,
      ref = ref,
      clockMs = clockMs,
      firstBizHoldId = bizHolds.headOption.map(_._1),
      firstBpHoldId = firstBpHoldId,
      targetBatchId = targetBatchId,
      settledFeedbackId = SettledFeedbackId,
      rootExecTokenId = RootExecTokenId
    )
  }

  def getSnapshot(testKit: ActorTestKit, ref: ActorRef[LotCommand]): LotView = {
    val probe = testKit.createTestProbe[LotView]()
    ref ! LotCommand.GetLotSnapshot(probe.ref)
    probe.receiveMessage()
  }

  def runCommand(
      testKit: ActorTestKit,
      ref: ActorRef[LotCommand],
      build: ActorRef[Either[RejectCode, LotMutationReply]] => LotCommand
  ): Either[RejectCode, LotMutationReply] = {
    val probe = testKit.createTestProbe[Either[RejectCode, LotMutationReply]]()
    ref ! build(probe.ref)
    probe.receiveMessage()
  }
}

// ============================================================================
// 1. InitializeLot Driver
// ============================================================================
final class LotInitializeLotContractDriverSpec extends LotInitializeLotEarsContractSpec with BeforeAndAfterAll {
  import LotInitializeLotEarsContract._
  private val testKit = LotContractTckHarness.newTestKit()
  override protected def afterAll(): Unit = testKit.shutdownTestKit()

  private def toSnap(v: LotView): StateSnapshot = StateSnapshot(
    activeBranchCount = v.activeBranchCount, activeBranchLe1 = v.activeBranchLe1, activeHoldsCount = v.activeHoldsCount,
    allItemsSettled = v.allItemsSettled, awaitingToken = v.awaitingToken,
    breakpointHoldsCount = v.breakpointHoldsCount, completedAmountMinor = v.completedAmountMinor,
    completedItems = v.completedItems, decisionPending = v.decisionPending,
    decisionTimedOut = v.decisionTimedOut, decisionTimerActive = v.decisionTimerActive,
    failedAmountMinor = v.failedAmountMinor, failedItems = v.failedItems,
    hasUncertainItems = v.hasUncertainItems, historyVisitCount = v.historyVisitCount,
    holdKind = v.holdKind, inFlightAmountMinor = v.inFlightAmountMinor,
    inFlightItems = v.inFlightItems, lotPhase = v.lotPhase,
    pendingBreakpointAmountMinor = v.pendingBreakpointAmountMinor, pendingBreakpointItems = v.pendingBreakpointItems,
    stepToNextOutcomeArmed = v.stepToNextOutcomeArmed, tokenFresh = v.tokenFresh,
    tokenGen = v.tokenGen, totalAmountMinor = v.totalAmountMinor,
    totalItems = v.totalItems, uncertainAmountMinor = v.uncertainAmountMinor,
    uncertainItems = v.uncertainItems, waitingJoinCount = v.waitingJoinCount, waitingJoinZero = v.waitingJoinZero
  )

  override protected def driveInitializeLot(w: Witness): ExecutionResult = {
    val s = w.state
    val seeded = LotContractTckHarness.seedLot(testKit, LotContractTckHarness.SeedSpec(
      lotPhase = s.lotPhase, holdKind = s.holdKind, decisionPending = s.decisionPending,
      decisionTimerActive = s.decisionTimerActive, decisionTimedOut = s.decisionTimedOut,
      stepToNextOutcomeArmed = s.stepToNextOutcomeArmed, allItemsSettled = s.allItemsSettled,
      hasUncertainItems = s.hasUncertainItems, totalItems = s.totalItems, totalAmountMinor = s.totalAmountMinor,
      completedItems = s.completedItems, completedAmountMinor = s.completedAmountMinor,
      failedItems = s.failedItems, failedAmountMinor = s.failedAmountMinor,
      uncertainItems = s.uncertainItems, uncertainAmountMinor = s.uncertainAmountMinor,
      inFlightItems = s.inFlightItems, inFlightAmountMinor = s.inFlightAmountMinor,
      pendingBreakpointItems = s.pendingBreakpointItems, pendingBreakpointAmountMinor = s.pendingBreakpointAmountMinor,
      activeHoldsCount = s.activeHoldsCount, breakpointHoldsCount = s.breakpointHoldsCount,
      awaitingToken = s.awaitingToken, tokenFresh = s.tokenFresh, historyVisitCount = s.historyVisitCount,
      tokenGen = s.tokenGen, activeBranchCount = s.activeBranchCount, waitingJoinCount = s.waitingJoinCount
    ))
    val before = toSnap(LotContractTckHarness.getSnapshot(testKit, seeded.ref))
    val tokWo  = if (w.initScopeMatchesWorkOrder) seeded.workOrderId else WorkOrderId("wo-mismatch")
    val tokLot = if (w.initScopeMatchesLot) seeded.lotId else LotId("lot-mismatch")
    val expMs  = if (w.initTokenNotExpired) seeded.clockMs.get() + 60000L else seeded.clockMs.get() - 1000L
    val tok    = LotContractTckHarness.makeToken(tokWo, tokLot, w.initTokenGen, expMs, w.initProofValid)
    val budgetOverride = if (w.withinEnvelopeBudget) None else Some(EnvelopeBudget.create(1L).fold(e => throw new IllegalStateException(e.toString), identity))
    val res = LotContractTckHarness.runCommand(testKit, seeded.ref, replyTo =>
      LotCommand.InitializeLotCommand(
        lotId = seeded.lotId,
        workOrderId = seeded.workOrderId,
        totalItems = w.initTotalItems,
        totalAmountMinor = w.initTotalAmountMinor,
        entryNodeId = LotContractTckHarness.EntryNodeId,
        rootExecutionTokenId = LotContractTckHarness.RootExecTokenId,
        token = tok,
        entryBreakpointRuleIds = if (w.entryBreakpointHit) Vector(BreakpointRuleId("r-entry")) else Vector.empty,
        envelopeBudgetOverride = budgetOverride,
        replyTo = replyTo
      )
    )
    val outcome = res match {
      case Left(err) => Outcome.Rejected(err.businessCode)
      case Right(ok) => ok.primaryEvent.map(Outcome.Emitted.apply).getOrElse(Outcome.SucceededEmpty)
    }
    val after = toSnap(LotContractTckHarness.getSnapshot(testKit, seeded.ref))
    ExecutionResult(before, outcome, after)
  }
}

// ============================================================================
// 2. DispatchProcessBatch Driver
// ============================================================================
final class LotDispatchProcessBatchContractDriverSpec extends LotDispatchProcessBatchEarsContractSpec with BeforeAndAfterAll {
  import LotDispatchProcessBatchEarsContract._
  private val testKit = LotContractTckHarness.newTestKit()
  override protected def afterAll(): Unit = testKit.shutdownTestKit()

  private def toSnap(v: LotView): StateSnapshot = StateSnapshot(
    activeBranchCount = v.activeBranchCount, activeBranchLe1 = v.activeBranchLe1, activeHoldsCount = v.activeHoldsCount,
    allItemsSettled = v.allItemsSettled, awaitingToken = v.awaitingToken,
    breakpointHoldsCount = v.breakpointHoldsCount, completedAmountMinor = v.completedAmountMinor,
    completedItems = v.completedItems, decisionPending = v.decisionPending,
    decisionTimedOut = v.decisionTimedOut, decisionTimerActive = v.decisionTimerActive,
    failedAmountMinor = v.failedAmountMinor, failedItems = v.failedItems,
    hasUncertainItems = v.hasUncertainItems, holdKind = v.holdKind,
    inFlightAmountMinor = v.inFlightAmountMinor, inFlightItems = v.inFlightItems,
    lotPhase = v.lotPhase, pendingBreakpointAmountMinor = v.pendingBreakpointAmountMinor,
    pendingBreakpointItems = v.pendingBreakpointItems, stepToNextOutcomeArmed = v.stepToNextOutcomeArmed,
    tokenFresh = v.tokenFresh, totalAmountMinor = v.totalAmountMinor,
    totalItems = v.totalItems, uncertainAmountMinor = v.uncertainAmountMinor,
    uncertainItems = v.uncertainItems, waitingJoinCount = v.waitingJoinCount, waitingJoinZero = v.waitingJoinZero
  )

  override protected def driveDispatchProcessBatch(w: Witness): ExecutionResult = {
    val s = w.state
    val maxBytes = if (w.withinEnvelopeBudget) EnvelopeBudget.DefaultMaxBytes else 1L
    val seeded = LotContractTckHarness.seedLot(testKit, LotContractTckHarness.SeedSpec(
      lotPhase = s.lotPhase, holdKind = s.holdKind, decisionPending = s.decisionPending,
      decisionTimerActive = s.decisionTimerActive, decisionTimedOut = s.decisionTimedOut,
      stepToNextOutcomeArmed = s.stepToNextOutcomeArmed, allItemsSettled = s.allItemsSettled,
      hasUncertainItems = s.hasUncertainItems, totalItems = s.totalItems, totalAmountMinor = s.totalAmountMinor,
      completedItems = s.completedItems, completedAmountMinor = s.completedAmountMinor,
      failedItems = s.failedItems, failedAmountMinor = s.failedAmountMinor,
      uncertainItems = s.uncertainItems, uncertainAmountMinor = s.uncertainAmountMinor,
      inFlightItems = s.inFlightItems, inFlightAmountMinor = s.inFlightAmountMinor,
      pendingBreakpointItems = s.pendingBreakpointItems, pendingBreakpointAmountMinor = s.pendingBreakpointAmountMinor,
      activeHoldsCount = s.activeHoldsCount, breakpointHoldsCount = s.breakpointHoldsCount,
      awaitingToken = s.awaitingToken, tokenFresh = s.tokenFresh,
      activeBranchCount = s.activeBranchCount, waitingJoinCount = s.waitingJoinCount
    ), envelopeMaxBytes = maxBytes)
    val before  = toSnap(LotContractTckHarness.getSnapshot(testKit, seeded.ref))
    val batchId = if (w.batchAlreadyInFlight && s.inFlightItems > 0L) seeded.targetBatchId else ProcessBatchId("pb-new-dispatch")
    val execTok = if (w.executionTokenValid) seeded.rootExecTokenId else LotContractTckHarness.InvalidExecTokenId
    val res = LotContractTckHarness.runCommand(testKit, seeded.ref, replyTo =>
      LotCommand.DispatchProcessBatchCommand(batchId, LotContractTckHarness.EntryNodeId, execTok, w.itemCount, w.amountMinor, replyTo = replyTo)
    )
    val outcome = res match {
      case Left(err) => Outcome.Rejected(err.businessCode)
      case Right(ok) => ok.primaryEvent.map(Outcome.Emitted.apply).getOrElse(Outcome.SucceededEmpty)
    }
    val after = toSnap(LotContractTckHarness.getSnapshot(testKit, seeded.ref))
    ExecutionResult(before, outcome, after)
  }
}

// ============================================================================
// 3. ApplyHold Driver
// ============================================================================
final class LotApplyHoldContractDriverSpec extends LotApplyHoldEarsContractSpec with BeforeAndAfterAll {
  import LotApplyHoldEarsContract._
  private val testKit = LotContractTckHarness.newTestKit()
  override protected def afterAll(): Unit = testKit.shutdownTestKit()

  private def toSnap(v: LotView): StateSnapshot = StateSnapshot(
    activeBranchCount = v.activeBranchCount, activeBranchLe1 = v.activeBranchLe1, activeHoldsCount = v.activeHoldsCount,
    allItemsSettled = v.allItemsSettled, awaitingToken = v.awaitingToken,
    breakpointHoldsCount = v.breakpointHoldsCount, completedAmountMinor = v.completedAmountMinor,
    completedItems = v.completedItems, decisionPending = v.decisionPending,
    decisionTimedOut = v.decisionTimedOut, decisionTimerActive = v.decisionTimerActive,
    failedAmountMinor = v.failedAmountMinor, failedItems = v.failedItems,
    hasUncertainItems = v.hasUncertainItems, holdKind = v.holdKind,
    inFlightAmountMinor = v.inFlightAmountMinor, inFlightItems = v.inFlightItems,
    lotPhase = v.lotPhase, pendingBreakpointAmountMinor = v.pendingBreakpointAmountMinor,
    pendingBreakpointItems = v.pendingBreakpointItems, stepToNextOutcomeArmed = v.stepToNextOutcomeArmed,
    tokenFresh = v.tokenFresh, totalAmountMinor = v.totalAmountMinor,
    totalItems = v.totalItems, uncertainAmountMinor = v.uncertainAmountMinor,
    uncertainItems = v.uncertainItems, waitingJoinCount = v.waitingJoinCount, waitingJoinZero = v.waitingJoinZero
  )

  override protected def driveApplyHold(w: Witness): ExecutionResult = {
    val s = w.state
    val seeded = LotContractTckHarness.seedLot(testKit, LotContractTckHarness.SeedSpec(
      lotPhase = s.lotPhase, holdKind = s.holdKind, decisionPending = s.decisionPending,
      decisionTimerActive = s.decisionTimerActive, decisionTimedOut = s.decisionTimedOut,
      stepToNextOutcomeArmed = s.stepToNextOutcomeArmed, allItemsSettled = s.allItemsSettled,
      hasUncertainItems = s.hasUncertainItems, totalItems = s.totalItems, totalAmountMinor = s.totalAmountMinor,
      completedItems = s.completedItems, completedAmountMinor = s.completedAmountMinor,
      failedItems = s.failedItems, failedAmountMinor = s.failedAmountMinor,
      uncertainItems = s.uncertainItems, uncertainAmountMinor = s.uncertainAmountMinor,
      inFlightItems = s.inFlightItems, inFlightAmountMinor = s.inFlightAmountMinor,
      pendingBreakpointItems = s.pendingBreakpointItems, pendingBreakpointAmountMinor = s.pendingBreakpointAmountMinor,
      activeHoldsCount = s.activeHoldsCount, breakpointHoldsCount = s.breakpointHoldsCount,
      awaitingToken = s.awaitingToken, tokenFresh = s.tokenFresh,
      activeBranchCount = s.activeBranchCount, waitingJoinCount = s.waitingJoinCount
    ))
    val before = toSnap(LotContractTckHarness.getSnapshot(testKit, seeded.ref))
    val targetLotId = if (w.lotMatches) seeded.lotId else LotId("lot-wrong")
    val holdId =
      if (!w.holdIdNonEmpty) HoldId("")
      else if (w.holdAlreadyActive) {
        if (s.holdKind == "Breakpoint" || (s.holdKind == "Both" && w.existingHoldIsBreakpoint)) {
          seeded.firstBpHoldId.getOrElse(HoldId("bp-hold-1"))
        } else {
          seeded.firstBizHoldId.getOrElse(HoldId("biz-hold-1"))
        }
      } else {
        HoldId("biz-hold-fresh")
      }
    val reason = if (w.isBreakpointReason) ReasonCode.Breakpoint else ReasonCode("QUALITY_CHECK")
    val res = LotContractTckHarness.runCommand(testKit, seeded.ref, replyTo =>
      LotCommand.ApplyHoldCommand(targetLotId, holdId, reason, LotContractTckHarness.DefaultAttr, replyTo)
    )
    val outcome = res match {
      case Left(err) => Outcome.Rejected(err.businessCode)
      case Right(ok) => ok.primaryEvent.map(Outcome.Emitted.apply).getOrElse(Outcome.SucceededEmpty)
    }
    val after = toSnap(LotContractTckHarness.getSnapshot(testKit, seeded.ref))
    ExecutionResult(before, outcome, after)
  }
}

// ============================================================================
// 4. ReleaseHold Driver
// ============================================================================
final class LotReleaseHoldContractDriverSpec extends LotReleaseHoldEarsContractSpec with BeforeAndAfterAll {
  import LotReleaseHoldEarsContract._
  private val testKit = LotContractTckHarness.newTestKit()
  override protected def afterAll(): Unit = testKit.shutdownTestKit()

  private def toSnap(v: LotView): StateSnapshot = StateSnapshot(
    activeBranchCount = v.activeBranchCount, activeBranchLe1 = v.activeBranchLe1, activeHoldsCount = v.activeHoldsCount,
    allItemsSettled = v.allItemsSettled, awaitingToken = v.awaitingToken,
    breakpointHoldsCount = v.breakpointHoldsCount, completedAmountMinor = v.completedAmountMinor,
    completedItems = v.completedItems, decisionPending = v.decisionPending,
    decisionTimedOut = v.decisionTimedOut, decisionTimerActive = v.decisionTimerActive,
    failedAmountMinor = v.failedAmountMinor, failedItems = v.failedItems,
    hasUncertainItems = v.hasUncertainItems, holdKind = v.holdKind,
    inFlightAmountMinor = v.inFlightAmountMinor, inFlightItems = v.inFlightItems,
    lotPhase = v.lotPhase, pendingBreakpointAmountMinor = v.pendingBreakpointAmountMinor,
    pendingBreakpointItems = v.pendingBreakpointItems, stepToNextOutcomeArmed = v.stepToNextOutcomeArmed,
    tokenFresh = v.tokenFresh, totalAmountMinor = v.totalAmountMinor,
    totalItems = v.totalItems, uncertainAmountMinor = v.uncertainAmountMinor,
    uncertainItems = v.uncertainItems, waitingJoinCount = v.waitingJoinCount, waitingJoinZero = v.waitingJoinZero
  )

  override protected def driveReleaseHold(w: Witness): ExecutionResult = {
    val s = w.state
    val seeded = LotContractTckHarness.seedLot(testKit, LotContractTckHarness.SeedSpec(
      lotPhase = s.lotPhase, holdKind = s.holdKind, decisionPending = s.decisionPending,
      decisionTimerActive = s.decisionTimerActive, decisionTimedOut = s.decisionTimedOut,
      stepToNextOutcomeArmed = s.stepToNextOutcomeArmed, allItemsSettled = s.allItemsSettled,
      hasUncertainItems = s.hasUncertainItems, totalItems = s.totalItems, totalAmountMinor = s.totalAmountMinor,
      completedItems = s.completedItems, completedAmountMinor = s.completedAmountMinor,
      failedItems = s.failedItems, failedAmountMinor = s.failedAmountMinor,
      uncertainItems = s.uncertainItems, uncertainAmountMinor = s.uncertainAmountMinor,
      inFlightItems = s.inFlightItems, inFlightAmountMinor = s.inFlightAmountMinor,
      pendingBreakpointItems = s.pendingBreakpointItems, pendingBreakpointAmountMinor = s.pendingBreakpointAmountMinor,
      activeHoldsCount = s.activeHoldsCount, breakpointHoldsCount = s.breakpointHoldsCount,
      awaitingToken = s.awaitingToken, tokenFresh = s.tokenFresh,
      activeBranchCount = s.activeBranchCount, waitingJoinCount = s.waitingJoinCount
    ))
    val before = toSnap(LotContractTckHarness.getSnapshot(testKit, seeded.ref))
    val targetLotId = if (w.lotMatches) seeded.lotId else LotId("lot-wrong")
    val holdId = w.targetKind match {
      case "BusinessId"   => seeded.firstBizHoldId.getOrElse(HoldId("biz-missing"))
      case "BreakpointId" => seeded.firstBpHoldId.getOrElse(HoldId("bp-missing"))
      case _              => HoldId("hold-unknown")
    }
    val res = LotContractTckHarness.runCommand(testKit, seeded.ref, replyTo =>
      LotCommand.ReleaseHoldCommand(targetLotId, holdId, replyTo)
    )
    val outcome = res match {
      case Left(err) => Outcome.Rejected(err.businessCode)
      case Right(ok) => ok.primaryEvent.map(Outcome.Emitted.apply).getOrElse(Outcome.SucceededEmpty)
    }
    val after = toSnap(LotContractTckHarness.getSnapshot(testKit, seeded.ref))
    ExecutionResult(before, outcome, after)
  }
}

// ============================================================================
// 5. MarkAwaitingToken Driver
// ============================================================================
final class LotMarkAwaitingTokenContractDriverSpec extends LotMarkAwaitingTokenEarsContractSpec with BeforeAndAfterAll {
  import LotMarkAwaitingTokenEarsContract._
  private val testKit = LotContractTckHarness.newTestKit()
  override protected def afterAll(): Unit = testKit.shutdownTestKit()

  private def toSnap(v: LotView): StateSnapshot = StateSnapshot(
    activeBranchCount = v.activeBranchCount, activeBranchLe1 = v.activeBranchLe1, activeHoldsCount = v.activeHoldsCount,
    allItemsSettled = v.allItemsSettled, awaitingToken = v.awaitingToken,
    breakpointHoldsCount = v.breakpointHoldsCount, completedAmountMinor = v.completedAmountMinor,
    completedItems = v.completedItems, decisionPending = v.decisionPending,
    decisionTimedOut = v.decisionTimedOut, decisionTimerActive = v.decisionTimerActive,
    failedAmountMinor = v.failedAmountMinor, failedItems = v.failedItems,
    hasUncertainItems = v.hasUncertainItems, holdKind = v.holdKind,
    inFlightAmountMinor = v.inFlightAmountMinor, inFlightItems = v.inFlightItems,
    lotPhase = v.lotPhase, pendingBreakpointAmountMinor = v.pendingBreakpointAmountMinor,
    pendingBreakpointItems = v.pendingBreakpointItems, stepToNextOutcomeArmed = v.stepToNextOutcomeArmed,
    tokenFresh = v.tokenFresh, totalAmountMinor = v.totalAmountMinor,
    totalItems = v.totalItems, uncertainAmountMinor = v.uncertainAmountMinor,
    uncertainItems = v.uncertainItems, waitingJoinCount = v.waitingJoinCount, waitingJoinZero = v.waitingJoinZero
  )

  override protected def driveMarkAwaitingToken(w: Witness): ExecutionResult = {
    val s = w.state
    val seeded = LotContractTckHarness.seedLot(testKit, LotContractTckHarness.SeedSpec(
      lotPhase = s.lotPhase, holdKind = s.holdKind, decisionPending = s.decisionPending,
      decisionTimerActive = s.decisionTimerActive, decisionTimedOut = s.decisionTimedOut,
      stepToNextOutcomeArmed = s.stepToNextOutcomeArmed, allItemsSettled = s.allItemsSettled,
      hasUncertainItems = s.hasUncertainItems, totalItems = s.totalItems, totalAmountMinor = s.totalAmountMinor,
      completedItems = s.completedItems, completedAmountMinor = s.completedAmountMinor,
      failedItems = s.failedItems, failedAmountMinor = s.failedAmountMinor,
      uncertainItems = s.uncertainItems, uncertainAmountMinor = s.uncertainAmountMinor,
      inFlightItems = s.inFlightItems, inFlightAmountMinor = s.inFlightAmountMinor,
      pendingBreakpointItems = s.pendingBreakpointItems, pendingBreakpointAmountMinor = s.pendingBreakpointAmountMinor,
      activeHoldsCount = s.activeHoldsCount, breakpointHoldsCount = s.breakpointHoldsCount,
      awaitingToken = s.awaitingToken, tokenFresh = s.tokenFresh,
      activeBranchCount = s.activeBranchCount, waitingJoinCount = s.waitingJoinCount
    ))
    val before = toSnap(LotContractTckHarness.getSnapshot(testKit, seeded.ref))
    val res = LotContractTckHarness.runCommand(testKit, seeded.ref, LotCommand.MarkAwaitingTokenCommand.apply)
    val outcome = res match {
      case Left(err) => Outcome.Rejected(err.businessCode)
      case Right(ok) => ok.primaryEvent.map(Outcome.Emitted.apply).getOrElse(Outcome.SucceededEmpty)
    }
    val after = toSnap(LotContractTckHarness.getSnapshot(testKit, seeded.ref))
    ExecutionResult(before, outcome, after)
  }
}

// ============================================================================
// 6. UpdateToken Driver
// ============================================================================
final class LotUpdateTokenContractDriverSpec extends LotUpdateTokenEarsContractSpec with BeforeAndAfterAll {
  import LotUpdateTokenEarsContract._
  private val testKit = LotContractTckHarness.newTestKit()
  override protected def afterAll(): Unit = testKit.shutdownTestKit()

  private def toSnap(v: LotView): StateSnapshot = StateSnapshot(
    activeBranchCount = v.activeBranchCount, activeBranchLe1 = v.activeBranchLe1, activeHoldsCount = v.activeHoldsCount,
    allItemsSettled = v.allItemsSettled, awaitingToken = v.awaitingToken,
    breakpointHoldsCount = v.breakpointHoldsCount, completedAmountMinor = v.completedAmountMinor,
    completedItems = v.completedItems, decisionPending = v.decisionPending,
    decisionTimedOut = v.decisionTimedOut, decisionTimerActive = v.decisionTimerActive,
    failedAmountMinor = v.failedAmountMinor, failedItems = v.failedItems,
    hasUncertainItems = v.hasUncertainItems, holdKind = v.holdKind,
    inFlightAmountMinor = v.inFlightAmountMinor, inFlightItems = v.inFlightItems,
    lotPhase = v.lotPhase, pendingBreakpointAmountMinor = v.pendingBreakpointAmountMinor,
    pendingBreakpointItems = v.pendingBreakpointItems, stepToNextOutcomeArmed = v.stepToNextOutcomeArmed,
    tokenFresh = v.tokenFresh, tokenGen = v.tokenGen,
    totalAmountMinor = v.totalAmountMinor, totalItems = v.totalItems,
    uncertainAmountMinor = v.uncertainAmountMinor, uncertainItems = v.uncertainItems,
    waitingJoinCount = v.waitingJoinCount, waitingJoinZero = v.waitingJoinZero
  )

  override protected def driveUpdateToken(w: Witness): ExecutionResult = {
    val s = w.state
    val seeded = LotContractTckHarness.seedLot(testKit, LotContractTckHarness.SeedSpec(
      lotPhase = s.lotPhase, holdKind = s.holdKind, decisionPending = s.decisionPending,
      decisionTimerActive = s.decisionTimerActive, decisionTimedOut = s.decisionTimedOut,
      stepToNextOutcomeArmed = s.stepToNextOutcomeArmed, allItemsSettled = s.allItemsSettled,
      hasUncertainItems = s.hasUncertainItems, totalItems = s.totalItems, totalAmountMinor = s.totalAmountMinor,
      completedItems = s.completedItems, completedAmountMinor = s.completedAmountMinor,
      failedItems = s.failedItems, failedAmountMinor = s.failedAmountMinor,
      uncertainItems = s.uncertainItems, uncertainAmountMinor = s.uncertainAmountMinor,
      inFlightItems = s.inFlightItems, inFlightAmountMinor = s.inFlightAmountMinor,
      pendingBreakpointItems = s.pendingBreakpointItems, pendingBreakpointAmountMinor = s.pendingBreakpointAmountMinor,
      activeHoldsCount = s.activeHoldsCount, breakpointHoldsCount = s.breakpointHoldsCount,
      awaitingToken = s.awaitingToken, tokenFresh = s.tokenFresh, tokenGen = s.tokenGen,
      activeBranchCount = s.activeBranchCount, waitingJoinCount = s.waitingJoinCount
    ))
    val before = toSnap(LotContractTckHarness.getSnapshot(testKit, seeded.ref))
    val woId   = if (w.scopeMatchesWorkOrder) seeded.workOrderId else WorkOrderId("wo-mismatch")
    val lotId  = if (w.scopeMatchesLot) seeded.lotId else LotId("lot-mismatch")
    val expMs  = if (w.tokenNotExpired) seeded.clockMs.get() + 60000L else seeded.clockMs.get() - 1000L
    val tok    = LotContractTckHarness.makeToken(woId, lotId, w.newTokenGen, expMs, w.proofValid)
    val res = LotContractTckHarness.runCommand(testKit, seeded.ref, replyTo =>
      LotCommand.UpdateTokenCommand(UpdateToken(tok), replyTo)
    )
    val outcome = res match {
      case Left(err) => Outcome.Rejected(err.businessCode)
      case Right(ok) => ok.primaryEvent.map(Outcome.Emitted.apply).getOrElse(Outcome.SucceededEmpty)
    }
    val after = toSnap(LotContractTckHarness.getSnapshot(testKit, seeded.ref))
    ExecutionResult(before, outcome, after)
  }
}

// ============================================================================
// 7. AwaitDecisionPoint Driver
// ============================================================================
final class LotAwaitDecisionPointContractDriverSpec extends LotAwaitDecisionPointEarsContractSpec with BeforeAndAfterAll {
  import LotAwaitDecisionPointEarsContract._
  private val testKit = LotContractTckHarness.newTestKit()
  override protected def afterAll(): Unit = testKit.shutdownTestKit()

  private def toSnap(v: LotView): StateSnapshot = StateSnapshot(
    activeBranchCount = v.activeBranchCount, activeBranchLe1 = v.activeBranchLe1, activeHoldsCount = v.activeHoldsCount,
    allItemsSettled = v.allItemsSettled, awaitingToken = v.awaitingToken,
    breakpointHoldsCount = v.breakpointHoldsCount, completedAmountMinor = v.completedAmountMinor,
    completedItems = v.completedItems, decisionPending = v.decisionPending,
    decisionTimedOut = v.decisionTimedOut, decisionTimerActive = v.decisionTimerActive,
    failedAmountMinor = v.failedAmountMinor, failedItems = v.failedItems,
    hasUncertainItems = v.hasUncertainItems, holdKind = v.holdKind,
    inFlightAmountMinor = v.inFlightAmountMinor, inFlightItems = v.inFlightItems,
    lotPhase = v.lotPhase, pendingBreakpointAmountMinor = v.pendingBreakpointAmountMinor,
    pendingBreakpointItems = v.pendingBreakpointItems, stepToNextOutcomeArmed = v.stepToNextOutcomeArmed,
    tokenFresh = v.tokenFresh, totalAmountMinor = v.totalAmountMinor,
    totalItems = v.totalItems, uncertainAmountMinor = v.uncertainAmountMinor,
    uncertainItems = v.uncertainItems, waitingJoinCount = v.waitingJoinCount, waitingJoinZero = v.waitingJoinZero
  )

  override protected def driveAwaitDecisionPoint(w: Witness): ExecutionResult = {
    val s = w.state
    val seeded = LotContractTckHarness.seedLot(
      testKit,
      LotContractTckHarness.SeedSpec(
        lotPhase = s.lotPhase, holdKind = s.holdKind, decisionPending = s.decisionPending,
        decisionTimerActive = s.decisionTimerActive, decisionTimedOut = s.decisionTimedOut,
        stepToNextOutcomeArmed = s.stepToNextOutcomeArmed, allItemsSettled = s.allItemsSettled,
        hasUncertainItems = s.hasUncertainItems, totalItems = s.totalItems, totalAmountMinor = s.totalAmountMinor,
        completedItems = s.completedItems, completedAmountMinor = s.completedAmountMinor,
        failedItems = s.failedItems, failedAmountMinor = s.failedAmountMinor,
        uncertainItems = s.uncertainItems, uncertainAmountMinor = s.uncertainAmountMinor,
        inFlightItems = s.inFlightItems, inFlightAmountMinor = s.inFlightAmountMinor,
        pendingBreakpointItems = s.pendingBreakpointItems, pendingBreakpointAmountMinor = s.pendingBreakpointAmountMinor,
        activeHoldsCount = s.activeHoldsCount, breakpointHoldsCount = s.breakpointHoldsCount,
        awaitingToken = s.awaitingToken, tokenFresh = s.tokenFresh,
        activeBranchCount = s.activeBranchCount, waitingJoinCount = s.waitingJoinCount
      ),
      targetBatchIsDecision = w.hasInFlightDecisionBatch
    )
    val before = toSnap(LotContractTckHarness.getSnapshot(testKit, seeded.ref))
    val res = LotContractTckHarness.runCommand(testKit, seeded.ref, replyTo =>
      LotCommand.AwaitDecisionPointCommand(seeded.targetBatchId, replyTo)
    )
    val outcome = res match {
      case Left(err) => Outcome.Rejected(err.businessCode)
      case Right(ok) =>
        ok.transitioned match {
          case Some((t, v)) => Outcome.Transitioned(t, v)
          case None         => ok.primaryEvent.map(Outcome.Emitted.apply).getOrElse(Outcome.SucceededEmpty)
        }
    }
    val after = toSnap(LotContractTckHarness.getSnapshot(testKit, seeded.ref))
    ExecutionResult(before, outcome, after)
  }
}

// ============================================================================
// 8. DecisionTimeoutTick Driver
// ============================================================================
final class LotDecisionTimeoutTickContractDriverSpec extends LotDecisionTimeoutTickEarsContractSpec with BeforeAndAfterAll {
  import LotDecisionTimeoutTickEarsContract._
  private val testKit = LotContractTckHarness.newTestKit()
  override protected def afterAll(): Unit = testKit.shutdownTestKit()

  private def toSnap(v: LotView): StateSnapshot = StateSnapshot(
    activeBranchCount = v.activeBranchCount, activeBranchLe1 = v.activeBranchLe1, activeHoldsCount = v.activeHoldsCount,
    allItemsSettled = v.allItemsSettled, awaitingToken = v.awaitingToken,
    breakpointHoldsCount = v.breakpointHoldsCount, completedAmountMinor = v.completedAmountMinor,
    completedItems = v.completedItems, decisionPending = v.decisionPending,
    decisionTimedOut = v.decisionTimedOut, decisionTimerActive = v.decisionTimerActive,
    failedAmountMinor = v.failedAmountMinor, failedItems = v.failedItems,
    hasUncertainItems = v.hasUncertainItems, holdKind = v.holdKind,
    inFlightAmountMinor = v.inFlightAmountMinor, inFlightItems = v.inFlightItems,
    lotPhase = v.lotPhase, pendingBreakpointAmountMinor = v.pendingBreakpointAmountMinor,
    pendingBreakpointItems = v.pendingBreakpointItems, stepToNextOutcomeArmed = v.stepToNextOutcomeArmed,
    tokenFresh = v.tokenFresh, totalAmountMinor = v.totalAmountMinor,
    totalItems = v.totalItems, uncertainAmountMinor = v.uncertainAmountMinor,
    uncertainItems = v.uncertainItems, waitingJoinCount = v.waitingJoinCount, waitingJoinZero = v.waitingJoinZero
  )

  override protected def driveDecisionTimeoutTick(w: Witness): ExecutionResult = {
    val s = w.state
    val armedOffset = if (w.timeoutElapsed) LotContractTckHarness.DecisionTimeoutMs + 1000L else 5000L
    val seeded = LotContractTckHarness.seedLot(
      testKit,
      LotContractTckHarness.SeedSpec(
        lotPhase = s.lotPhase, holdKind = s.holdKind, decisionPending = s.decisionPending,
        decisionTimerActive = s.decisionTimerActive, decisionTimedOut = s.decisionTimedOut,
        stepToNextOutcomeArmed = s.stepToNextOutcomeArmed, allItemsSettled = s.allItemsSettled,
        hasUncertainItems = s.hasUncertainItems, totalItems = s.totalItems, totalAmountMinor = s.totalAmountMinor,
        completedItems = s.completedItems, completedAmountMinor = s.completedAmountMinor,
        failedItems = s.failedItems, failedAmountMinor = s.failedAmountMinor,
        uncertainItems = s.uncertainItems, uncertainAmountMinor = s.uncertainAmountMinor,
        inFlightItems = s.inFlightItems, inFlightAmountMinor = s.inFlightAmountMinor,
        pendingBreakpointItems = s.pendingBreakpointItems, pendingBreakpointAmountMinor = s.pendingBreakpointAmountMinor,
        activeHoldsCount = s.activeHoldsCount, breakpointHoldsCount = s.breakpointHoldsCount,
        awaitingToken = s.awaitingToken, tokenFresh = s.tokenFresh,
        activeBranchCount = s.activeBranchCount, waitingJoinCount = s.waitingJoinCount
      ),
      targetBatchIsDecision = s.decisionPending,
      decisionArmedAtOffsetMs = armedOffset
    )
    val before = toSnap(LotContractTckHarness.getSnapshot(testKit, seeded.ref))
    val res = LotContractTckHarness.runCommand(testKit, seeded.ref, LotCommand.DecisionTimeoutTickProbe.apply)
    val outcome = res match {
      case Left(err) => Outcome.Rejected(err.businessCode)
      case Right(ok) => ok.primaryEvent.map(Outcome.Emitted.apply).getOrElse(Outcome.SucceededEmpty)
    }
    val after = toSnap(LotContractTckHarness.getSnapshot(testKit, seeded.ref))
    ExecutionResult(before, outcome, after)
  }
}

// ============================================================================
// 9. TimeElapsed Driver
// ============================================================================
final class LotTimeElapsedContractDriverSpec extends LotTimeElapsedEarsContractSpec with BeforeAndAfterAll {
  import LotTimeElapsedEarsContract._
  private val testKit = LotContractTckHarness.newTestKit()
  override protected def afterAll(): Unit = testKit.shutdownTestKit()

  private def toSnap(v: LotView): StateSnapshot = StateSnapshot(
    activeBranchCount = v.activeBranchCount, activeBranchLe1 = v.activeBranchLe1, activeHoldsCount = v.activeHoldsCount,
    allItemsSettled = v.allItemsSettled, awaitingToken = v.awaitingToken,
    breakpointHoldsCount = v.breakpointHoldsCount, completedAmountMinor = v.completedAmountMinor,
    completedItems = v.completedItems, decisionPending = v.decisionPending,
    decisionTimedOut = v.decisionTimedOut, decisionTimerActive = v.decisionTimerActive,
    failedAmountMinor = v.failedAmountMinor, failedItems = v.failedItems,
    hasUncertainItems = v.hasUncertainItems, holdKind = v.holdKind,
    inFlightAmountMinor = v.inFlightAmountMinor, inFlightItems = v.inFlightItems,
    lotPhase = v.lotPhase, pendingBreakpointAmountMinor = v.pendingBreakpointAmountMinor,
    pendingBreakpointItems = v.pendingBreakpointItems, stepToNextOutcomeArmed = v.stepToNextOutcomeArmed,
    tokenFresh = v.tokenFresh, totalAmountMinor = v.totalAmountMinor,
    totalItems = v.totalItems, uncertainAmountMinor = v.uncertainAmountMinor,
    uncertainItems = v.uncertainItems, waitingJoinCount = v.waitingJoinCount, waitingJoinZero = v.waitingJoinZero
  )

  override protected def driveTimeElapsed(w: Witness): ExecutionResult = {
    val s = w.state
    val seeded = LotContractTckHarness.seedLot(testKit, LotContractTckHarness.SeedSpec(
      lotPhase = s.lotPhase, holdKind = s.holdKind, decisionPending = s.decisionPending,
      decisionTimerActive = s.decisionTimerActive, decisionTimedOut = s.decisionTimedOut,
      stepToNextOutcomeArmed = s.stepToNextOutcomeArmed, allItemsSettled = s.allItemsSettled,
      hasUncertainItems = s.hasUncertainItems, totalItems = s.totalItems, totalAmountMinor = s.totalAmountMinor,
      completedItems = s.completedItems, completedAmountMinor = s.completedAmountMinor,
      failedItems = s.failedItems, failedAmountMinor = s.failedAmountMinor,
      uncertainItems = s.uncertainItems, uncertainAmountMinor = s.uncertainAmountMinor,
      inFlightItems = s.inFlightItems, inFlightAmountMinor = s.inFlightAmountMinor,
      pendingBreakpointItems = s.pendingBreakpointItems, pendingBreakpointAmountMinor = s.pendingBreakpointAmountMinor,
      activeHoldsCount = s.activeHoldsCount, breakpointHoldsCount = s.breakpointHoldsCount,
      awaitingToken = s.awaitingToken, tokenFresh = s.tokenFresh,
      activeBranchCount = s.activeBranchCount, waitingJoinCount = s.waitingJoinCount
    ))
    val before = toSnap(LotContractTckHarness.getSnapshot(testKit, seeded.ref))
    if (w.tokenExpiredNow) {
      seeded.clockMs.set(LotContractTckHarness.BaseTimeMillis + 7200000L)
    }
    val res = LotContractTckHarness.runCommand(testKit, seeded.ref, LotCommand.TimeElapsedCommand.apply)
    val outcome = res match {
      case Left(err) => Outcome.Rejected(err.businessCode)
      case Right(ok) =>
        ok.transitioned match {
          case Some((t, v)) => Outcome.Transitioned(t, v)
          case None         => Outcome.SucceededEmpty
        }
    }
    val after = toSnap(LotContractTckHarness.getSnapshot(testKit, seeded.ref))
    ExecutionResult(before, outcome, after)
  }
}

// ============================================================================
// 10. OnRecoveryCompleted Driver
// ============================================================================
final class LotOnRecoveryCompletedContractDriverSpec extends LotOnRecoveryCompletedEarsContractSpec with BeforeAndAfterAll {
  import LotOnRecoveryCompletedEarsContract._
  private val testKit = LotContractTckHarness.newTestKit()
  override protected def afterAll(): Unit = testKit.shutdownTestKit()

  private def toSnap(v: LotView): StateSnapshot = StateSnapshot(
    activeBranchCount = v.activeBranchCount, activeBranchLe1 = v.activeBranchLe1, activeHoldsCount = v.activeHoldsCount,
    allItemsSettled = v.allItemsSettled, awaitingToken = v.awaitingToken,
    breakpointHoldsCount = v.breakpointHoldsCount, completedAmountMinor = v.completedAmountMinor,
    completedItems = v.completedItems, decisionPending = v.decisionPending,
    decisionTimedOut = v.decisionTimedOut, decisionTimerActive = v.decisionTimerActive,
    failedAmountMinor = v.failedAmountMinor, failedItems = v.failedItems,
    hasUncertainItems = v.hasUncertainItems, holdKind = v.holdKind,
    inFlightAmountMinor = v.inFlightAmountMinor, inFlightItems = v.inFlightItems,
    lotPhase = v.lotPhase, pendingBreakpointAmountMinor = v.pendingBreakpointAmountMinor,
    pendingBreakpointItems = v.pendingBreakpointItems, stepToNextOutcomeArmed = v.stepToNextOutcomeArmed,
    tokenFresh = v.tokenFresh, totalAmountMinor = v.totalAmountMinor,
    totalItems = v.totalItems, uncertainAmountMinor = v.uncertainAmountMinor,
    uncertainItems = v.uncertainItems, waitingJoinCount = v.waitingJoinCount, waitingJoinZero = v.waitingJoinZero
  )

  override protected def driveOnRecoveryCompleted(w: Witness): ExecutionResult = {
    val s = w.state
    val seeded = LotContractTckHarness.seedLot(
      testKit,
      LotContractTckHarness.SeedSpec(
        lotPhase = s.lotPhase, holdKind = s.holdKind, decisionPending = s.decisionPending,
        decisionTimerActive = s.decisionTimerActive, decisionTimedOut = s.decisionTimedOut,
        stepToNextOutcomeArmed = s.stepToNextOutcomeArmed, allItemsSettled = s.allItemsSettled,
        hasUncertainItems = s.hasUncertainItems, totalItems = s.totalItems, totalAmountMinor = s.totalAmountMinor,
        completedItems = s.completedItems, completedAmountMinor = s.completedAmountMinor,
        failedItems = s.failedItems, failedAmountMinor = s.failedAmountMinor,
        uncertainItems = s.uncertainItems, uncertainAmountMinor = s.uncertainAmountMinor,
        inFlightItems = s.inFlightItems, inFlightAmountMinor = s.inFlightAmountMinor,
        pendingBreakpointItems = s.pendingBreakpointItems, pendingBreakpointAmountMinor = s.pendingBreakpointAmountMinor,
        activeHoldsCount = s.activeHoldsCount, breakpointHoldsCount = s.breakpointHoldsCount,
        awaitingToken = s.awaitingToken, tokenFresh = s.tokenFresh,
        activeBranchCount = s.activeBranchCount, waitingJoinCount = s.waitingJoinCount
      ),
      targetBatchIsDecision = w.hasInFlightDecisionBatch,
      cachedTokenUnexpiredOverride = Some(w.cachedTokenNotExpired)
    )
    val before = toSnap(LotContractTckHarness.getSnapshot(testKit, seeded.ref))
    val res = LotContractTckHarness.runCommand(testKit, seeded.ref, LotCommand.TriggerRecoveryProbe.apply)
    val outcome = res match {
      case Left(err) => Outcome.Rejected(err.businessCode)
      case Right(ok) =>
        ok.transitioned match {
          case Some((t, v)) => Outcome.Transitioned(t, v)
          case None         => Outcome.SucceededEmpty
        }
    }
    val after = toSnap(LotContractTckHarness.getSnapshot(testKit, seeded.ref))
    ExecutionResult(before, outcome, after)
  }
}

// ============================================================================
// 11. ReleaseBreakpointHold Driver
// ============================================================================
final class LotReleaseBreakpointHoldContractDriverSpec extends LotReleaseBreakpointHoldEarsContractSpec with BeforeAndAfterAll {
  import LotReleaseBreakpointHoldEarsContract._
  private val testKit = LotContractTckHarness.newTestKit()
  override protected def afterAll(): Unit = testKit.shutdownTestKit()

  private def toSnap(v: LotView): StateSnapshot = StateSnapshot(
    activeBranchCount = v.activeBranchCount, activeBranchLe1 = v.activeBranchLe1, activeHoldsCount = v.activeHoldsCount,
    allItemsSettled = v.allItemsSettled, awaitingToken = v.awaitingToken,
    breakpointHoldsCount = v.breakpointHoldsCount, completedAmountMinor = v.completedAmountMinor,
    completedItems = v.completedItems, decisionPending = v.decisionPending,
    decisionTimedOut = v.decisionTimedOut, decisionTimerActive = v.decisionTimerActive,
    failedAmountMinor = v.failedAmountMinor, failedItems = v.failedItems,
    hasUncertainItems = v.hasUncertainItems, holdKind = v.holdKind,
    inFlightAmountMinor = v.inFlightAmountMinor, inFlightItems = v.inFlightItems,
    lotPhase = v.lotPhase, pendingBreakpointAmountMinor = v.pendingBreakpointAmountMinor,
    pendingBreakpointItems = v.pendingBreakpointItems, stepToNextOutcomeArmed = v.stepToNextOutcomeArmed,
    tokenFresh = v.tokenFresh, totalAmountMinor = v.totalAmountMinor,
    totalItems = v.totalItems, uncertainAmountMinor = v.uncertainAmountMinor,
    uncertainItems = v.uncertainItems, waitingJoinCount = v.waitingJoinCount, waitingJoinZero = v.waitingJoinZero
  )

  override protected def driveReleaseBreakpointHold(w: Witness): ExecutionResult = {
    val s = w.state
    val seeded = LotContractTckHarness.seedLot(testKit, LotContractTckHarness.SeedSpec(
      lotPhase = s.lotPhase, holdKind = s.holdKind, decisionPending = s.decisionPending,
      decisionTimerActive = s.decisionTimerActive, decisionTimedOut = s.decisionTimedOut,
      stepToNextOutcomeArmed = s.stepToNextOutcomeArmed, allItemsSettled = s.allItemsSettled,
      hasUncertainItems = s.hasUncertainItems, totalItems = s.totalItems, totalAmountMinor = s.totalAmountMinor,
      completedItems = s.completedItems, completedAmountMinor = s.completedAmountMinor,
      failedItems = s.failedItems, failedAmountMinor = s.failedAmountMinor,
      uncertainItems = s.uncertainItems, uncertainAmountMinor = s.uncertainAmountMinor,
      inFlightItems = s.inFlightItems, inFlightAmountMinor = s.inFlightAmountMinor,
      pendingBreakpointItems = s.pendingBreakpointItems, pendingBreakpointAmountMinor = s.pendingBreakpointAmountMinor,
      activeHoldsCount = s.activeHoldsCount, breakpointHoldsCount = s.breakpointHoldsCount,
      awaitingToken = s.awaitingToken, tokenFresh = s.tokenFresh,
      activeBranchCount = s.activeBranchCount, waitingJoinCount = s.waitingJoinCount
    ))
    val before = toSnap(LotContractTckHarness.getSnapshot(testKit, seeded.ref))
    val targetLotId = if (w.lotMatches) seeded.lotId else LotId("lot-wrong")
    val holdId = w.targetKind match {
      case "BreakpointId" => seeded.firstBpHoldId.getOrElse(HoldId("bp-missing"))
      case "BusinessId"   => seeded.firstBizHoldId.getOrElse(HoldId("biz-missing"))
      case _              => HoldId("hold-unknown")
    }
    val res = LotContractTckHarness.runCommand(testKit, seeded.ref, replyTo =>
      LotCommand.ReleaseBreakpointHoldCommand(
        lotId = targetLotId,
        holdId = holdId,
        stepToNextOutcome = w.stepToNextOutcome,
        expectedPendingItems = Some(w.releasedPendingItems),
        expectedPendingAmountMinor = Some(w.releasedPendingAmountMinor),
        replyTo = replyTo
      )
    )
    val outcome = res match {
      case Left(err) => Outcome.Rejected(err.businessCode)
      case Right(ok) => ok.primaryEvent.map(Outcome.Emitted.apply).getOrElse(Outcome.SucceededEmpty)
    }
    val after = toSnap(LotContractTckHarness.getSnapshot(testKit, seeded.ref))
    ExecutionResult(before, outcome, after)
  }
}

// ============================================================================
// 12. RecordTopologyEdge Driver
// ============================================================================
final class LotRecordTopologyEdgeContractDriverSpec extends LotRecordTopologyEdgeEarsContractSpec with BeforeAndAfterAll {
  import LotRecordTopologyEdgeEarsContract._
  private val testKit = LotContractTckHarness.newTestKit()
  override protected def afterAll(): Unit = testKit.shutdownTestKit()

  private def toSnap(v: LotView): StateSnapshot = StateSnapshot(
    activeBranchCount = v.activeBranchCount, activeBranchLe1 = v.activeBranchLe1, activeHoldsCount = v.activeHoldsCount,
    allItemsSettled = v.allItemsSettled, awaitingToken = v.awaitingToken,
    breakpointHoldsCount = v.breakpointHoldsCount, completedAmountMinor = v.completedAmountMinor,
    completedItems = v.completedItems, decisionPending = v.decisionPending,
    decisionTimedOut = v.decisionTimedOut, decisionTimerActive = v.decisionTimerActive,
    failedAmountMinor = v.failedAmountMinor, failedItems = v.failedItems,
    hasUncertainItems = v.hasUncertainItems, holdKind = v.holdKind,
    inFlightAmountMinor = v.inFlightAmountMinor, inFlightItems = v.inFlightItems,
    lotPhase = v.lotPhase, pendingBreakpointAmountMinor = v.pendingBreakpointAmountMinor,
    pendingBreakpointItems = v.pendingBreakpointItems, stepToNextOutcomeArmed = v.stepToNextOutcomeArmed,
    tokenFresh = v.tokenFresh, totalAmountMinor = v.totalAmountMinor,
    totalItems = v.totalItems, uncertainAmountMinor = v.uncertainAmountMinor,
    uncertainItems = v.uncertainItems, waitingJoinCount = v.waitingJoinCount, waitingJoinZero = v.waitingJoinZero
  )

  override protected def driveRecordTopologyEdge(w: Witness): ExecutionResult = {
    val s = w.state
    val seeded = LotContractTckHarness.seedLot(testKit, LotContractTckHarness.SeedSpec(
      lotPhase = s.lotPhase, holdKind = s.holdKind, decisionPending = s.decisionPending,
      decisionTimerActive = s.decisionTimerActive, decisionTimedOut = s.decisionTimedOut,
      stepToNextOutcomeArmed = s.stepToNextOutcomeArmed, allItemsSettled = s.allItemsSettled,
      hasUncertainItems = s.hasUncertainItems, totalItems = s.totalItems, totalAmountMinor = s.totalAmountMinor,
      completedItems = s.completedItems, completedAmountMinor = s.completedAmountMinor,
      failedItems = s.failedItems, failedAmountMinor = s.failedAmountMinor,
      uncertainItems = s.uncertainItems, uncertainAmountMinor = s.uncertainAmountMinor,
      inFlightItems = s.inFlightItems, inFlightAmountMinor = s.inFlightAmountMinor,
      pendingBreakpointItems = s.pendingBreakpointItems, pendingBreakpointAmountMinor = s.pendingBreakpointAmountMinor,
      activeHoldsCount = s.activeHoldsCount, breakpointHoldsCount = s.breakpointHoldsCount,
      awaitingToken = s.awaitingToken, tokenFresh = s.tokenFresh,
      activeBranchCount = s.activeBranchCount, waitingJoinCount = s.waitingJoinCount
    ))
    val before = toSnap(LotContractTckHarness.getSnapshot(testKit, seeded.ref))
    val req: TopologyEdgeRequest = w.edgeKind match {
      case "Split" =>
        TopologyEdgeRequest.Split(
          BranchId("b-root"), Vector(BranchId("b-1"), BranchId("b-2")), ForkId("f-1"),
          w.edgeItems, w.edgeAmountMinor, countsTowardConservation = true, w.addedBranches, w.conservationPreserved
        )
      case "JoinWait" =>
        TopologyEdgeRequest.JoinWait(ForkId("f-1"), Vector(BranchId("b-1")), w.conservationPreserved, w.edgeItems, w.edgeAmountMinor)
      case "Join" =>
        TopologyEdgeRequest.Join(Vector(BranchId("b-1"), BranchId("b-2")), BranchId("b-joined"), w.edgeItems, w.edgeAmountMinor, w.conservationPreserved)
      case _ =>
        TopologyEdgeRequest.ReworkLoop(LotContractTckHarness.NextHopNodeId, LotContractTckHarness.EntryNodeId, 1, w.edgeItems, w.edgeAmountMinor, w.nodeReversible, w.conservationPreserved)
    }
    val res = LotContractTckHarness.runCommand(testKit, seeded.ref, replyTo =>
      LotCommand.RecordTopologyEdgeCommand(req, replyTo)
    )
    val outcome = res match {
      case Left(err) => Outcome.Rejected(err.businessCode)
      case Right(ok) => ok.primaryEvent.map(Outcome.Emitted.apply).getOrElse(Outcome.SucceededEmpty)
    }
    val after = toSnap(LotContractTckHarness.getSnapshot(testKit, seeded.ref))
    ExecutionResult(before, outcome, after)
  }
}

// ============================================================================
// 13. SettleFeedback Driver
// ============================================================================
final class LotSettleFeedbackContractDriverSpec extends LotSettleFeedbackEarsContractSpec with BeforeAndAfterAll {
  import LotSettleFeedbackEarsContract._
  private val testKit = LotContractTckHarness.newTestKit()
  override protected def afterAll(): Unit = testKit.shutdownTestKit()

  private def toSnap(v: LotView): StateSnapshot = StateSnapshot(
    activeBranchCount = v.activeBranchCount, activeBranchLe1 = v.activeBranchLe1, activeHoldsCount = v.activeHoldsCount,
    allItemsSettled = v.allItemsSettled, awaitingToken = v.awaitingToken,
    breakpointHoldsCount = v.breakpointHoldsCount, completedAmountMinor = v.completedAmountMinor,
    completedItems = v.completedItems, decisionPending = v.decisionPending,
    decisionTimedOut = v.decisionTimedOut, decisionTimerActive = v.decisionTimerActive,
    failedAmountMinor = v.failedAmountMinor, failedItems = v.failedItems,
    hasUncertainItems = v.hasUncertainItems, historyVisitCount = v.historyVisitCount,
    holdKind = v.holdKind, inFlightAmountMinor = v.inFlightAmountMinor,
    inFlightItems = v.inFlightItems, lotPhase = v.lotPhase,
    pendingBreakpointAmountMinor = v.pendingBreakpointAmountMinor, pendingBreakpointItems = v.pendingBreakpointItems,
    stepToNextOutcomeArmed = v.stepToNextOutcomeArmed, tokenFresh = v.tokenFresh,
    totalAmountMinor = v.totalAmountMinor, totalItems = v.totalItems,
    uncertainAmountMinor = v.uncertainAmountMinor, uncertainItems = v.uncertainItems,
    waitingJoinCount = v.waitingJoinCount, waitingJoinZero = v.waitingJoinZero
  )

  override protected def driveSettleFeedback(w: Witness): ExecutionResult = {
    val s        = w.state
    val maxBytes = if (w.withinEnvelopeBudget) EnvelopeBudget.DefaultMaxBytes else 1L
    val seeded = LotContractTckHarness.seedLot(
      testKit,
      LotContractTckHarness.SeedSpec(
        lotPhase = s.lotPhase, holdKind = s.holdKind, decisionPending = s.decisionPending,
        decisionTimerActive = s.decisionTimerActive, decisionTimedOut = s.decisionTimedOut,
        stepToNextOutcomeArmed = s.stepToNextOutcomeArmed, allItemsSettled = s.allItemsSettled,
        hasUncertainItems = s.hasUncertainItems, totalItems = s.totalItems, totalAmountMinor = s.totalAmountMinor,
        completedItems = s.completedItems, completedAmountMinor = s.completedAmountMinor,
        failedItems = s.failedItems, failedAmountMinor = s.failedAmountMinor,
        uncertainItems = s.uncertainItems, uncertainAmountMinor = s.uncertainAmountMinor,
        inFlightItems = s.inFlightItems, inFlightAmountMinor = s.inFlightAmountMinor,
        pendingBreakpointItems = s.pendingBreakpointItems, pendingBreakpointAmountMinor = s.pendingBreakpointAmountMinor,
        activeHoldsCount = s.activeHoldsCount, breakpointHoldsCount = s.breakpointHoldsCount,
        awaitingToken = s.awaitingToken, tokenFresh = s.tokenFresh, historyVisitCount = s.historyVisitCount,
        activeBranchCount = s.activeBranchCount, waitingJoinCount = s.waitingJoinCount
      ),
      targetBatchItemsOpt = Some(w.batchItems),
      targetBatchAmountOpt = Some(w.batchAmountMinor),
      targetBatchMatchItems = w.batchItemsMatchesInFlight,
      targetBatchMatchAmount = w.batchAmountMatchesInFlight,
      targetBatchIsDecision = w.isDecisionPointNode,
      seedSettledFeedback = w.feedbackAlreadySettled,
      envelopeMaxBytes = maxBytes
    )
    val before = toSnap(LotContractTckHarness.getSnapshot(testKit, seeded.ref))
    val fbId   = if (w.feedbackAlreadySettled) seeded.settledFeedbackId else LotContractTckHarness.FreshFeedbackId
    val pbId   = if (w.batchInFlight && s.inFlightItems > 0L) seeded.targetBatchId else ProcessBatchId("pb-unknown")
    val sClass = w.settlementClass match {
      case "Succeeded" => SettlementClass.Succeeded
      case "Failed"    => SettlementClass.Failed
      case _           => SettlementClass.Uncertain
    }
    val res = LotContractTckHarness.runCommand(testKit, seeded.ref, replyTo =>
      LotCommand.SettleFeedbackCommand(
        feedbackId = fbId,
        processBatchId = pbId,
        nodeId = LotContractTckHarness.EntryNodeId,
        batchItems = w.batchItems,
        batchAmountMinor = w.batchAmountMinor,
        settlementClass = sClass,
        outcomeConserved = w.outcomeConserved,
        sliceRefsValid = w.sliceRefsValid,
        routeResolved = w.routeResolved,
        isTerminalSettlement = w.isTerminalSettlement,
        isDecisionPointNode = w.isDecisionPointNode,
        nextHopNodeId = Some(LotContractTckHarness.NextHopNodeId),
        nextHopExecutionTokenId = Some(seeded.rootExecTokenId),
        nextHopBreakpointRuleIds = if (w.nextHopBreakpointHit) Vector(BreakpointRuleId("r-next")) else Vector.empty,
        verificationExhausted = w.verificationExhausted,
        replyTo = replyTo
      )
    )
    val outcome = res match {
      case Left(err) => Outcome.Rejected(err.businessCode)
      case Right(ok) => ok.primaryEvent.map(Outcome.Emitted.apply).getOrElse(Outcome.SucceededEmpty)
    }
    val after = toSnap(LotContractTckHarness.getSnapshot(testKit, seeded.ref))
    ExecutionResult(before, outcome, after)
  }
}

// ============================================================================
// 14. ApplyBreakpointDisposition Driver
// ============================================================================
final class LotApplyBreakpointDispositionContractDriverSpec extends LotApplyBreakpointDispositionEarsContractSpec with BeforeAndAfterAll {
  import LotApplyBreakpointDispositionEarsContract._
  private val testKit = LotContractTckHarness.newTestKit()
  override protected def afterAll(): Unit = testKit.shutdownTestKit()

  private def toSnap(v: LotView): StateSnapshot = StateSnapshot(
    activeBranchCount = v.activeBranchCount, activeBranchLe1 = v.activeBranchLe1, activeHoldsCount = v.activeHoldsCount,
    allItemsSettled = v.allItemsSettled, awaitingToken = v.awaitingToken,
    breakpointHoldsCount = v.breakpointHoldsCount, completedAmountMinor = v.completedAmountMinor,
    completedItems = v.completedItems, decisionPending = v.decisionPending,
    decisionTimedOut = v.decisionTimedOut, decisionTimerActive = v.decisionTimerActive,
    failedAmountMinor = v.failedAmountMinor, failedItems = v.failedItems,
    hasUncertainItems = v.hasUncertainItems, historyVisitCount = v.historyVisitCount,
    holdKind = v.holdKind, inFlightAmountMinor = v.inFlightAmountMinor,
    inFlightItems = v.inFlightItems, lotPhase = v.lotPhase,
    pendingBreakpointAmountMinor = v.pendingBreakpointAmountMinor, pendingBreakpointItems = v.pendingBreakpointItems,
    stepToNextOutcomeArmed = v.stepToNextOutcomeArmed, tokenFresh = v.tokenFresh,
    totalAmountMinor = v.totalAmountMinor, totalItems = v.totalItems,
    uncertainAmountMinor = v.uncertainAmountMinor, uncertainItems = v.uncertainItems,
    waitingJoinCount = v.waitingJoinCount, waitingJoinZero = v.waitingJoinZero
  )

  override protected def driveApplyBreakpointDisposition(w: Witness): ExecutionResult = {
    val s        = w.state
    val maxBytes = if (w.withinEnvelopeBudget) EnvelopeBudget.DefaultMaxBytes else 1L
    val seeded = LotContractTckHarness.seedLot(
      testKit,
      LotContractTckHarness.SeedSpec(
        lotPhase = s.lotPhase, holdKind = s.holdKind, decisionPending = s.decisionPending,
        decisionTimerActive = s.decisionTimerActive, decisionTimedOut = s.decisionTimedOut,
        stepToNextOutcomeArmed = s.stepToNextOutcomeArmed, allItemsSettled = s.allItemsSettled,
        hasUncertainItems = s.hasUncertainItems, totalItems = s.totalItems, totalAmountMinor = s.totalAmountMinor,
        completedItems = s.completedItems, completedAmountMinor = s.completedAmountMinor,
        failedItems = s.failedItems, failedAmountMinor = s.failedAmountMinor,
        uncertainItems = s.uncertainItems, uncertainAmountMinor = s.uncertainAmountMinor,
        inFlightItems = s.inFlightItems, inFlightAmountMinor = s.inFlightAmountMinor,
        pendingBreakpointItems = s.pendingBreakpointItems, pendingBreakpointAmountMinor = s.pendingBreakpointAmountMinor,
        activeHoldsCount = s.activeHoldsCount, breakpointHoldsCount = s.breakpointHoldsCount,
        awaitingToken = s.awaitingToken, tokenFresh = s.tokenFresh, historyVisitCount = s.historyVisitCount,
        activeBranchCount = s.activeBranchCount, waitingJoinCount = s.waitingJoinCount
      ),
      targetPendingItemsOpt = Some(w.pendingItems),
      targetPendingAmountOpt = Some(w.pendingAmountMinor),
      targetPendingCountsTowardConservation = w.countsTowardConservation,
      targetPendingMatchesEntry = w.entryMatchesParked,
      envelopeMaxBytes = maxBytes
    )
    val before      = toSnap(LotContractTckHarness.getSnapshot(testKit, seeded.ref))
    val targetLotId = if (w.lotMatches) seeded.lotId else LotId("lot-mismatch")
    val holdId      = if (w.holdFound) seeded.firstBpHoldId.getOrElse(HoldId("bp-missing")) else HoldId("bp-not-found")
    val res = LotContractTckHarness.runCommand(testKit, seeded.ref, replyTo =>
      LotCommand.ApplyBreakpointDispositionCommand(
        lotId = targetLotId,
        holdId = holdId,
        attribution = LotContractTckHarness.BpAttr,
        pendingItems = w.pendingItems,
        pendingAmountMinor = w.pendingAmountMinor,
        countsTowardConservation = w.countsTowardConservation,
        isTerminalOutcome = w.isTerminalOutcome,
        outcomeConserved = w.outcomeConserved,
        sliceRefsValid = w.sliceRefsValid,
        routeResolved = w.routeResolved,
        targetNodeId = Some(LotContractTckHarness.NextHopNodeId),
        replyTo = replyTo
      )
    )
    val outcome = res match {
      case Left(err) => Outcome.Rejected(err.businessCode)
      case Right(ok) => ok.primaryEvent.map(Outcome.Emitted.apply).getOrElse(Outcome.SucceededEmpty)
    }
    val after = toSnap(LotContractTckHarness.getSnapshot(testKit, seeded.ref))
    ExecutionResult(before, outcome, after)
  }
}

// ============================================================================
// 15. ApplyDisposition Driver
// ============================================================================
final class LotApplyDispositionContractDriverSpec extends LotApplyDispositionEarsContractSpec with BeforeAndAfterAll {
  import LotApplyDispositionEarsContract._
  private val testKit = LotContractTckHarness.newTestKit()
  override protected def afterAll(): Unit = testKit.shutdownTestKit()

  private def toSnap(v: LotView): StateSnapshot = StateSnapshot(
    activeBranchCount = v.activeBranchCount, activeBranchLe1 = v.activeBranchLe1, activeHoldsCount = v.activeHoldsCount,
    allItemsSettled = v.allItemsSettled, awaitingToken = v.awaitingToken,
    breakpointHoldsCount = v.breakpointHoldsCount, completedAmountMinor = v.completedAmountMinor,
    completedItems = v.completedItems, decisionPending = v.decisionPending,
    decisionTimedOut = v.decisionTimedOut, decisionTimerActive = v.decisionTimerActive,
    failedAmountMinor = v.failedAmountMinor, failedItems = v.failedItems,
    hasUncertainItems = v.hasUncertainItems, historyVisitCount = v.historyVisitCount,
    holdKind = v.holdKind, inFlightAmountMinor = v.inFlightAmountMinor,
    inFlightItems = v.inFlightItems, lotPhase = v.lotPhase,
    pendingBreakpointAmountMinor = v.pendingBreakpointAmountMinor, pendingBreakpointItems = v.pendingBreakpointItems,
    stepToNextOutcomeArmed = v.stepToNextOutcomeArmed, tokenFresh = v.tokenFresh,
    totalAmountMinor = v.totalAmountMinor, totalItems = v.totalItems,
    uncertainAmountMinor = v.uncertainAmountMinor, uncertainItems = v.uncertainItems,
    waitingJoinCount = v.waitingJoinCount, waitingJoinZero = v.waitingJoinZero
  )

  override protected def driveApplyDisposition(w: Witness): ExecutionResult = {
    val s        = w.state
    val maxBytes = if (w.withinEnvelopeBudget) EnvelopeBudget.DefaultMaxBytes else 1L
    val seeded = LotContractTckHarness.seedLot(
      testKit,
      LotContractTckHarness.SeedSpec(
        lotPhase = s.lotPhase, holdKind = s.holdKind, decisionPending = s.decisionPending,
        decisionTimerActive = s.decisionTimerActive, decisionTimedOut = s.decisionTimedOut,
        stepToNextOutcomeArmed = s.stepToNextOutcomeArmed, allItemsSettled = s.allItemsSettled,
        hasUncertainItems = s.hasUncertainItems, totalItems = s.totalItems, totalAmountMinor = s.totalAmountMinor,
        completedItems = s.completedItems, completedAmountMinor = s.completedAmountMinor,
        failedItems = s.failedItems, failedAmountMinor = s.failedAmountMinor,
        uncertainItems = s.uncertainItems, uncertainAmountMinor = s.uncertainAmountMinor,
        inFlightItems = s.inFlightItems, inFlightAmountMinor = s.inFlightAmountMinor,
        pendingBreakpointItems = s.pendingBreakpointItems, pendingBreakpointAmountMinor = s.pendingBreakpointAmountMinor,
        activeHoldsCount = s.activeHoldsCount, breakpointHoldsCount = s.breakpointHoldsCount,
        awaitingToken = s.awaitingToken, tokenFresh = s.tokenFresh, historyVisitCount = s.historyVisitCount,
        activeBranchCount = s.activeBranchCount, waitingJoinCount = s.waitingJoinCount
      ),
      envelopeMaxBytes = maxBytes
    )
    val before      = toSnap(LotContractTckHarness.getSnapshot(testKit, seeded.ref))
    val targetLotId = if (w.lotMatches) seeded.lotId else LotId("lot-wrong")
    val attr =
      if (w.attributionComplete) LotContractTckHarness.DefaultAttr
      else JudgeAttribution(JudgeId(""), RuleVersion("v1"), ReasonCode("MANUAL"))
    val reworkBatchId =
      if (w.batchAlreadyInFlight && s.inFlightItems > 0L) seeded.targetBatchId
      else ProcessBatchId("pb-rework-disp")
    val reworkExecToken =
      if (w.executionTokenValid) seeded.rootExecTokenId
      else LotContractTckHarness.InvalidExecTokenId
    val resolution: DispositionResolution = w.resolutionClass match {
      case "Succeeded" => DispositionResolution.Succeeded
      case "Failed"    => DispositionResolution.Failed
      case _           => DispositionResolution.Rework(LotContractTckHarness.EntryNodeId, reworkExecToken, reworkBatchId)
    }
    val holdClearOpt =
      if (w.clearsVerificationHold) Some(seeded.firstBizHoldId.getOrElse(HoldId("biz-missing")))
      else None
    val res = LotContractTckHarness.runCommand(testKit, seeded.ref, replyTo =>
      LotCommand.ApplyDispositionCommand(
        lotId = targetLotId,
        attribution = attr,
        resolvedItems = w.resolvedItems,
        resolvedAmountMinor = w.resolvedAmountMinor,
        resolution = resolution,
        clearsVerificationHoldId = holdClearOpt,
        outcomeConserved = w.outcomeConserved,
        replyTo = replyTo
      )
    )
    val outcome = res match {
      case Left(err) => Outcome.Rejected(err.businessCode)
      case Right(ok) => ok.primaryEvent.map(Outcome.Emitted.apply).getOrElse(Outcome.SucceededEmpty)
    }
    val after = toSnap(LotContractTckHarness.getSnapshot(testKit, seeded.ref))
    ExecutionResult(before, outcome, after)
  }
}

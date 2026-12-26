package net.imadz.monarch.persistence.lot

import akka.actor.typed.Behavior
import akka.actor.typed.scaladsl.{Behaviors, TimerScheduler}
import akka.cluster.sharding.typed.scaladsl.EntityTypeKey
import akka.persistence.typed.scaladsl.{Effect, EventSourcedBehavior, RetentionCriteria}
import akka.persistence.typed.{PersistenceId, RecoveryCompleted}
import net.imadz.monarch.domain._

import java.time.Instant
import scala.concurrent.duration._

/** Event-sourced v0.4 `LotEntity` (Cluster Sharding compatible):
  *   - S2 dual-dimension conservation (`items` + `amountMinor`), `EnvelopeBudget`, and bounded `FeedbackId` idempotency
  *   - Orthogonal multi-hold (`None` / `Business` / `Breakpoint` / `Both`), `awaitingToken`, and cached TTL `tokenFresh`
  *   - Breakpoint dispatch gate (`C-08`..`C-12`) with zero `HistorySummary` fabrication on manual disposition (`C-09`),
  *     non-runnable deferred parking (`C-10`), and Fork side-branch conservation isolation (`C-11`)
  *   - Crash-resilient `DecisionTimeoutTick` one-shot timer with clock-skew auto-rearm (`R-12`, `R-13`)
  *   - Topology edges (`Split`, `JoinWait`, `Join`, `ReworkLoop`) enforcing reversible rework & sibling convergence
  */
object LotEntity {

  val TypeKey: EntityTypeKey[LotCommand] =
    EntityTypeKey[LotCommand]("MonarchLot")

  private case object DecisionTimeoutTimerKey

  def apply(
      originalLotId: OriginalLotId,
      lotId: LotId,
      workOrderId: WorkOrderId,
      settings: LotSettings,
      verifier: TokenProofVerifier,
      callbacks: LotCallbacks = LotCallbacks(),
      clock: () => Instant = () => Instant.now()
  ): Behavior[LotCommand] =
    applyWithRecoveryMode(
      originalLotId = originalLotId,
      lotId = lotId,
      workOrderId = workOrderId,
      settings = settings,
      verifier = verifier,
      callbacks = callbacks,
      clock = clock,
      autoArmOnRecovery = true
    )

  private[lot] def applyWithRecoveryMode(
      originalLotId: OriginalLotId,
      lotId: LotId,
      workOrderId: WorkOrderId,
      settings: LotSettings,
      verifier: TokenProofVerifier,
      callbacks: LotCallbacks,
      clock: () => Instant,
      autoArmOnRecovery: Boolean,
      initialTokenFresh: Boolean = false,
      initialDecisionPending: Boolean = false,
      initialDecisionArmedAtMillis: Long = 0L
  ): Behavior[LotCommand] =
    Behaviors.setup { _ =>
      Behaviors.withTimers { timers =>
        val runtime = new LotRuntime(
          originalLotId = originalLotId,
          settings = settings,
          verifier = verifier,
          callbacks = callbacks,
          clock = clock,
          timers = timers,
          initialTokenFresh = initialTokenFresh,
          initialDecisionPending = initialDecisionPending,
          initialDecisionArmedAtMillis = initialDecisionArmedAtMillis
        )
        EventSourcedBehavior[LotCommand, LotEvent, LotState](
          persistenceId = PersistenceId.ofUniqueId(persistenceIdFor(originalLotId)),
          emptyState = LotState.empty(originalLotId, lotId, workOrderId, settings),
          commandHandler = runtime.handleCommand,
          eventHandler = (state, event) => state.applyEvent(event)
        ).receiveSignal {
          case (state, RecoveryCompleted) if autoArmOnRecovery =>
            val _ = runtime.onRecoveryCompleted(state)
        }.withRetention(
          RetentionCriteria.snapshotEvery(settings.snapshotEvery, settings.keepNSnapshots)
        ).withTagger(_ => Set(net.imadz.monarch.persistence.readside.MonarchProjectionTags.ReadSide))
      }
    }

  def persistenceIdFor(originalLotId: OriginalLotId): String =
    s"monarch-lot|${originalLotId.value}"

  private final class LotRuntime(
      originalLotId: OriginalLotId,
      settings: LotSettings,
      verifier: TokenProofVerifier,
      callbacks: LotCallbacks,
      clock: () => Instant,
      timers: TimerScheduler[LotCommand],
      initialTokenFresh: Boolean,
      initialDecisionPending: Boolean,
      initialDecisionArmedAtMillis: Long
  ) {
    import LotCommand._
    import LotEvent._

    type LotEf = Effect[LotEvent, LotState]

    // Transient runtime fields (reset to false on JVM crash/recovery per R-12).
    private var decisionPending: Boolean     = initialDecisionPending
    private var decisionTimerActive: Boolean = initialDecisionPending
    private var decisionArmedAtMillis: Long  = initialDecisionArmedAtMillis
    private var tokenFresh: Boolean          = initialTokenFresh
    private var drainSeq: Long               = 0L

    def onRecoveryCompleted(state: LotState): Option[(String, String)] = {
      val now = clock()
      if (state.lotPhase == LotPhase.Active) {
        rehydrateBreakpointWaits(state)
      }
      val needsDecisionRearm = shouldRearmDecisionTimer(state)
      val needsTokenRestore  = shouldRestoreTokenFresh(state, now)

      if (needsDecisionRearm) {
        val anchor = state.earliestDecisionBatchDispatchedAtMillis.getOrElse(now.toEpochMilli)
        armDecisionTimer(anchor)
      }
      if (needsTokenRestore) {
        tokenFresh = true
      }

      if (needsDecisionRearm) Some("lot.decisionTimerActive" -> "true")
      else if (needsTokenRestore) Some("lot.tokenFresh" -> "true")
      else None
    }

    private def rehydrateBreakpointWaits(state: LotState): Unit =
      state.pendingDispatches.values.foreach { pd =>
        if (hasActiveBreakpointHold(state, pd)) {
          callbacks.onTrackBreakpointWait(state.workOrderId, state.lotId, pd.primaryHoldId, pd.parkedAtMillis)
        }
      }

    private def hasActiveBreakpointHold(state: LotState, pd: LotPendingDispatch): Boolean =
      state.activeHolds.get(pd.primaryHoldId).exists(_.isBreakpoint) ||
        pd.associatedHoldIds.exists(hid => state.activeHolds.get(hid).exists(_.isBreakpoint))

    private def shouldRearmDecisionTimer(state: LotState): Boolean =
      state.lotPhase == LotPhase.Active &&
        state.inFlightItems > 0L &&
        state.hasInFlightDecisionBatch &&
        !decisionTimerActive &&
        !state.decisionTimedOut

    private def shouldRestoreTokenFresh(state: LotState, now: Instant): Boolean =
      state.lotPhase == LotPhase.Active &&
        !tokenFresh &&
        state.isTokenUnexpired(now) &&
        (state.awaitingToken || state.holdKind != "None" || state.pendingBreakpointItems == 0L)

    def handleCommand(state: LotState, cmd: LotCommand): LotEf = cmd match {
      case c: FlowCommand         => handleFlowCommand(state, c)
      case c: GovernanceCommand   => handleGovernanceCommand(state, c)
      case c: RuntimeProbeCommand => handleRuntimeProbeCommand(state, c)
    }

    private def handleFlowCommand(state: LotState, cmd: FlowCommand): LotEf = cmd match {
      case c: InitializeLotCommand        => handleInitialize(state, c)
      case c: DispatchProcessBatchCommand => handleDispatchBatch(state, c)
      case c: AwaitDecisionPointCommand   => handleAwaitDecisionPoint(state, c)
      case c: SettleFeedbackCommand       => handleSettleFeedback(state, c)
      case c: ApplyHoldCommand            => handleApplyHold(state, c)
      case c: ReleaseHoldCommand          => handleReleaseHold(state, c)
    }

    private def handleGovernanceCommand(state: LotState, cmd: GovernanceCommand): LotEf = cmd match {
      case c: MarkAwaitingTokenCommand          => handleMarkAwaitingToken(state, c)
      case c: UpdateTokenCommand                => handleUpdateToken(state, c)
      case c: ReleaseBreakpointHoldCommand      => handleReleaseBreakpointHold(state, c)
      case c: ApplyBreakpointDispositionCommand => handleApplyBreakpointDisposition(state, c)
      case c: ApplyDispositionCommand           => handleApplyDisposition(state, c)
      case c: RecordTopologyEdgeCommand         => handleRecordTopologyEdge(state, c)
    }

    private def handleRuntimeProbeCommand(state: LotState, cmd: RuntimeProbeCommand): LotEf = cmd match {
      case c: TimeElapsedCommand       => handleTimeElapsed(state, c)
      case c: GetLotSnapshot           => Effect.reply(c.replyTo)(viewOf(state))
      case DecisionTimeoutTick         => handleDecisionTimeoutTick(state, None)
      case c: DecisionTimeoutTickProbe => handleDecisionTimeoutTick(state, Some(c.replyTo))
      case c: TriggerRecoveryProbe =>
        val trans = onRecoveryCompleted(state)
        Effect.reply(c.replyTo)(Right(LotMutationReply(Vector.empty, None, trans, viewOf(state))))
    }

    private def viewOf(state: LotState): LotView =
      state.toView(decisionPending = decisionPending, decisionTimerActive = decisionTimerActive, tokenFresh = tokenFresh)

    private def reject(
        replyTo: akka.actor.typed.ActorRef[Either[RejectCode, LotMutationReply]],
        code: String
    ): LotEf =
      Effect.reply(replyTo)(Left(CoreRejectCodes.harmless(code)))

    private def succeedEmpty(
        state: LotState,
        replyTo: akka.actor.typed.ActorRef[Either[RejectCode, LotMutationReply]],
        transitioned: Option[(String, String)] = None
    ): LotEf =
      Effect.reply(replyTo)(Right(LotMutationReply(Vector.empty, None, transitioned, viewOf(state))))

    private def checkActivePhase(state: LotState): Either[String, Unit] =
      state.lotPhase match {
        case LotPhase.Uninitialized => Left(CoreRejectCodes.LotNotFound)
        case LotPhase.Terminal      => Left(CoreRejectCodes.InvalidState)
        case LotPhase.Active        => Right(())
      }

    private def validateToken(
        token: FencingToken,
        expectedWorkOrderId: WorkOrderId,
        expectedLotId: LotId,
        minLotGen: Long,
        now: Instant
    ): Either[String, Unit] = {
      val payload = CanonicalProofPayload.forToken(token)
      if (!verifier.verify(payload, token.proof, now)) {
        Left(CoreRejectCodes.InvalidIssuerProof)
      } else if (!token.expiresAt.isAfter(now)) {
        Left(CoreRejectCodes.TokenExpired)
      } else {
        token.scope match {
          case LotTokenScope(woId, lId, _) =>
            if (woId != expectedWorkOrderId) Left(CoreRejectCodes.TokenScopeWorkOrderMismatch)
            else if (lId != expectedLotId) Left(CoreRejectCodes.TokenScopeLotMismatch)
            else if (token.generations.lot < minLotGen) Left(CoreRejectCodes.TokenGenerationRegression)
            else Right(())
          case _ =>
            Left(CoreRejectCodes.TokenScopeWorkOrderMismatch)
        }
      }
    }

    // -------------------------------------------------------------------------
    // 1. InitializeLot
    // -------------------------------------------------------------------------
    private def handleInitialize(state: LotState, cmd: InitializeLotCommand): LotEf = {
      val now = clock()
      validateInitializeCommand(state, cmd, now) match {
        case Left(err) => reject(cmd.replyTo, err)
        case Right(_) =>
          val effectiveBudget   = cmd.envelopeBudgetOverride.getOrElse(settings.envelopeBudget)
          val nowMs             = now.toEpochMilli
          val (events, entryHit) = buildInitializeEvents(cmd, effectiveBudget, nowMs)
          val projected         = events.foldLeft(state)(_.applyEvent(_))
          if (projected.estimatedEnvelopeBytes > effectiveBudget.maxBytes) {
            reject(cmd.replyTo, CoreRejectCodes.EnvelopeBudgetExceeded)
          } else {
            val primary = if (entryHit) "BreakpointDispatchParked" else "LotInitialized"
            val names   = events.map(eventName)
            Effect.persist(events).thenRun { updated =>
              tokenFresh = true
              decisionPending = false
              decisionTimerActive = false
              if (entryHit) {
                updated.pendingDispatches.values.foreach { pd =>
                  callbacks.onTrackBreakpointWait(updated.workOrderId, updated.lotId, pd.primaryHoldId, pd.parkedAtMillis)
                }
              }
              cmd.replyTo ! Right(LotMutationReply(names, Some(primary), None, viewOf(updated)))
            }
          }
      }
    }

    private def validateInitializeCommand(state: LotState, cmd: InitializeLotCommand, now: Instant): Either[String, Unit] =
      if (state.lotPhase != LotPhase.Uninitialized) Left(CoreRejectCodes.InvalidState)
      else if (cmd.lotId != state.lotId) Left(LotRejectCodes.LotIdMismatch)
      else if (cmd.workOrderId != state.workOrderId) Left(CoreRejectCodes.TokenScopeWorkOrderMismatch)
      else if (cmd.totalItems <= 0L || cmd.totalAmountMinor < 0L) Left(CoreRejectCodes.InvalidLotTotals)
      else validateToken(cmd.token, cmd.workOrderId, cmd.lotId, minLotGen = 1L, now = now)

    private def buildInitializeEvents(
        cmd: InitializeLotCommand,
        effectiveBudget: EnvelopeBudget,
        nowMs: Long
    ): (Vector[LotEvent], Boolean) = {
      val initEv = LotInitialized(
        originalLotId = originalLotId,
        lotId = cmd.lotId,
        workOrderId = cmd.workOrderId,
        totalItems = cmd.totalItems,
        totalAmountMinor = cmd.totalAmountMinor,
        entryNodeId = cmd.entryNodeId,
        rootExecutionTokenId = cmd.rootExecutionTokenId,
        token = cmd.token,
        envelopeMaxBytes = effectiveBudget.maxBytes,
        idempotencyWindowSize = settings.idempotencyWindowSize,
        initializedAtMillis = nowMs
      )
      val entryHit = cmd.entryBreakpointRuleIds.nonEmpty || cmd.entryBreakpointHoldId.isDefined
      if (!entryHit) (Vector(initEv), false)
      else {
        val holdId = cmd.entryBreakpointHoldId.getOrElse(HoldId(s"bp-entry-${cmd.lotId.value}-$nowMs"))
        val attr   = JudgeAttribution(JudgeId("breakpoint-policy"), RuleVersion("v1"), ReasonCode.Breakpoint)
        val hold   = LotHoldEntry(holdId, ReasonCode.Breakpoint, attr, nowMs)
        val pending = LotPendingDispatch(
          primaryHoldId = holdId,
          associatedHoldIds = Set(holdId),
          ruleIds = cmd.entryBreakpointRuleIds,
          sourceNode = cmd.entryNodeId,
          targetNode = cmd.entryNodeId,
          executionTokenId = cmd.rootExecutionTokenId,
          itemCount = cmd.totalItems,
          amountMinor = cmd.totalAmountMinor,
          sourceProcessBatchId = None,
          sourceFeedbackId = None,
          countsTowardConservation = true,
          parkedAtMillis = nowMs
        )
        val parkEv = BreakpointDispatchParked(pending, Vector(hold), disarmsStepToNextOutcome = false, fromUncertainRework = false, parkedAtMillis = nowMs)
        (Vector(initEv, parkEv), true)
      }
    }

    // -------------------------------------------------------------------------
    // 2. DispatchProcessBatch
    // -------------------------------------------------------------------------
    private def handleDispatchBatch(state: LotState, cmd: DispatchProcessBatchCommand): LotEf = {
      val validation = for {
        _ <- checkActivePhase(state)
        _ <- checkRunnableForDispatch(state)
        _ <- validateDispatchBatchPayload(state, cmd)
      } yield ()

      validation match {
        case Left(err) => reject(cmd.replyTo, err)
        case Right(_) =>
          val nowMs = clock().toEpochMilli
          val ev = ProcessBatchDispatched(
            processBatchId = cmd.processBatchId,
            nodeId = cmd.nodeId,
            executionTokenId = cmd.executionTokenId,
            itemCount = cmd.itemCount,
            amountMinor = cmd.amountMinor,
            isDecisionPoint = cmd.isDecisionPoint,
            countsTowardConservation = true,
            dispatchedAtMillis = nowMs
          )
          val projected = state.applyEvent(ev)
          if (projected.estimatedEnvelopeBytes > state.envelopeMaxBytes) {
            reject(cmd.replyTo, CoreRejectCodes.EnvelopeBudgetExceeded)
          } else {
            Effect.persist(ev).thenRun { updated =>
              callbacks.onDispatchProcessBatch(updated.lotId, cmd.processBatchId, cmd.nodeId, cmd.itemCount, cmd.amountMinor)
              cmd.replyTo ! Right(LotMutationReply(Vector("ProcessBatchDispatched"), Some("ProcessBatchDispatched"), None, viewOf(updated)))
            }
          }
      }
    }

    private def checkRunnableForDispatch(state: LotState): Either[String, Unit] =
      if (state.awaitingToken && state.activeHoldsCount > 0L) Left(CoreRejectCodes.LotSuspendedBothTokenAndHeld)
      else if (state.awaitingToken) Left(CoreRejectCodes.LotAwaitingNewToken)
      else if (state.activeHoldsCount > 0L) Left(CoreRejectCodes.LotHeld)
      else if (!tokenFresh) Left(CoreRejectCodes.TokenExpired)
      else Right(())

    private def validateDispatchBatchPayload(state: LotState, cmd: DispatchProcessBatchCommand): Either[String, Unit] =
      if (cmd.itemCount <= 0L) Left(CoreRejectCodes.EmptyProcessBatch)
      else if (cmd.amountMinor < 0L) Left(CoreRejectCodes.OutcomeConservationBroken)
      else if (state.inFlightBatches.contains(cmd.processBatchId)) Left(CoreRejectCodes.DuplicateInFlightBatch)
      else if (!state.activeExecutionTokenIds.contains(cmd.executionTokenId)) Left(CoreRejectCodes.UnknownExecutionToken)
      else if (state.accountedItems + cmd.itemCount > state.totalItems ||
        state.accountedAmountMinor + cmd.amountMinor > state.totalAmountMinor) {
        Left(CoreRejectCodes.DispatchExceedsLotTotals)
      } else Right(())

    // -------------------------------------------------------------------------
    // 3. AwaitDecisionPoint & 4. DecisionTimeoutTick
    // -------------------------------------------------------------------------
    private def handleAwaitDecisionPoint(state: LotState, cmd: AwaitDecisionPointCommand): LotEf =
      checkActivePhase(state) match {
        case Left(err) => reject(cmd.replyTo, err)
        case Right(_) =>
          if (state.inFlightItems == 0L) {
            reject(cmd.replyTo, CoreRejectCodes.UnknownInFlightBatch)
          } else {
            state.inFlightBatches.get(cmd.processBatchId) match {
              case Some(batch) if batch.isDecisionPoint =>
                if (decisionPending || state.decisionTimedOut) {
                  succeedEmpty(state, cmd.replyTo)
                } else {
                  armDecisionTimer(clock().toEpochMilli)
                  succeedEmpty(state, cmd.replyTo, Some("lot.decisionPending" -> "true"))
                }
              case _ =>
                reject(cmd.replyTo, CoreRejectCodes.InvalidState)
            }
          }
      }

    private def handleDecisionTimeoutTick(
        state: LotState,
        probeReplyTo: Option[akka.actor.typed.ActorRef[Either[RejectCode, LotMutationReply]]]
    ): LotEf =
      if (state.lotPhase != LotPhase.Active || !decisionPending) {
        cancelDecisionTimer()
        probeReplyTo match {
          case Some(ref) => succeedEmpty(state, ref)
          case None      => Effect.none
        }
      } else {
        val nowMs     = clock().toEpochMilli
        val timeoutMs = settings.decisionTimeout.toMillis
        val elapsed   = nowMs - decisionArmedAtMillis
        if (elapsed < timeoutMs) {
          // R-13: wall-clock skew early tick MUST auto-rearm instead of silently dropping!
          val remainingMs = math.max(1L, timeoutMs - elapsed)
          decisionPending = true
          decisionTimerActive = true
          timers.startSingleTimer(DecisionTimeoutTimerKey, DecisionTimeoutTick, remainingMs.millis)
          probeReplyTo match {
            case Some(ref) => succeedEmpty(state, ref)
            case None      => Effect.none
          }
        } else {
          val holdId = HoldId(s"decision-timeout-${state.lotId.value}-$nowMs")
          val attr   = JudgeAttribution(JudgeId("decision-timeout-guard"), RuleVersion("v1"), ReasonCode("DECISION_POINT_TIMEOUT"))
          val hold   = LotHoldEntry(holdId, ReasonCode("DECISION_POINT_TIMEOUT"), attr, nowMs, isDecisionTimeoutHold = true)
          val ev     = LotHeld(hold, marksDecisionTimedOut = true, heldAtMillis = nowMs)
          Effect.persist(ev).thenRun { updated =>
            cancelDecisionTimer()
            callbacks.onDecisionTimedOut(updated.lotId, holdId)
            probeReplyTo.foreach { ref =>
              ref ! Right(LotMutationReply(Vector("LotHeld"), Some("LotHeld"), None, viewOf(updated)))
            }
          }
        }
      }

    // -------------------------------------------------------------------------
    // 5. SettleFeedback
    // -------------------------------------------------------------------------
    private def handleSettleFeedback(state: LotState, cmd: SettleFeedbackCommand): LotEf =
      if (state.lotPhase == LotPhase.Uninitialized) {
        reject(cmd.replyTo, CoreRejectCodes.LotNotFound)
      } else if (state.settledFeedbackIds.contains(cmd.feedbackId)) {
        succeedEmpty(state, cmd.replyTo)
      } else if (state.lotPhase == LotPhase.Terminal) {
        reject(cmd.replyTo, CoreRejectCodes.InvalidState)
      } else {
        state.inFlightBatches.get(cmd.processBatchId) match {
          case None => reject(cmd.replyTo, CoreRejectCodes.UnknownInFlightBatch)
          case Some(batch) =>
            validateSettleBatchPayload(state, cmd, batch) match {
              case Left(err) => reject(cmd.replyTo, err)
              case Right(_)  => executeSettleFeedback(state, cmd, batch)
            }
        }
      }

    private def validateSettleBatchPayload(
        state: LotState,
        cmd: SettleFeedbackCommand,
        batch: LotInFlightBatch
    ): Either[String, Unit] =
      if (cmd.batchItems <= 0L ||
        cmd.batchItems > state.inFlightItems ||
        cmd.batchItems != batch.itemCount ||
        cmd.batchAmountMinor < 0L ||
        cmd.batchAmountMinor != batch.amountMinor ||
        !cmd.outcomeConserved) {
        Left(CoreRejectCodes.OutcomeConservationBroken)
      } else if (!cmd.sliceRefsValid) {
        Left(CoreRejectCodes.SliceNotAvailable)
      } else if (!cmd.routeResolved) {
        Left(CoreRejectCodes.RouteNoEdge)
      } else Right(())

    private def executeSettleFeedback(state: LotState, cmd: SettleFeedbackCommand, batch: LotInFlightBatch): LotEf = {
      val nowMs          = clock().toEpochMilli
      val clearsDecision = batch.isDecisionPoint || cmd.isDecisionPointNode || (state.inFlightItems == batch.itemCount)

      if (cmd.isTerminalSettlement) {
        val exactFinalClosed = canCloseTerminalOnFeedback(state, cmd, batch)
        val fbEv = FeedbackSettled(
          feedbackId = cmd.feedbackId,
          processBatchId = Some(cmd.processBatchId),
          nodeId = cmd.nodeId,
          settlementClass = cmd.settlementClass,
          itemCount = cmd.batchItems,
          amountMinor = cmd.batchAmountMinor,
          fromManualDisposition = false,
          clearsDecisionTracking = clearsDecision,
          closesLotTerminal = exactFinalClosed,
          settledAtMillis = nowMs
        )
        val events  = buildTerminalFeedbackEvents(fbEv, cmd, nowMs)
        val primary = if (events.size > 1) "LotHeld" else "FeedbackSettled"
        persistFeedbackEvents(state, events, primary, clearsDecision, exactFinalClosed, cmd.feedbackId, cmd.processBatchId, cmd.replyTo)
      } else {
        executeNonTerminalNextHop(state, cmd, batch, clearsDecision, nowMs)
      }
    }

    private def canCloseTerminalOnFeedback(state: LotState, cmd: SettleFeedbackCommand, batch: LotInFlightBatch): Boolean =
      isFinalSettlementClass(cmd.settlementClass) &&
        hasZeroRemainingWorkAfterBatch(state, batch) &&
        totalsMatchAfterTerminalDelta(state, cmd.batchItems, cmd.batchAmountMinor) &&
        isUnblockedForTerminalClose(state)

    private def isFinalSettlementClass(s: SettlementClass): Boolean =
      s == SettlementClass.Succeeded || s == SettlementClass.Failed

    private def hasZeroRemainingWorkAfterBatch(state: LotState, batch: LotInFlightBatch): Boolean =
      (state.inFlightItems - batch.itemCount == 0L) &&
        (state.inFlightAmountMinor - batch.amountMinor == 0L) &&
        state.pendingBreakpointItems == 0L &&
        state.pendingBreakpointAmountMinor == 0L &&
        state.uncertainItems == 0L &&
        state.uncertainAmountMinor == 0L

    private def totalsMatchAfterTerminalDelta(state: LotState, deltaItems: Long, deltaAmountMinor: Long): Boolean =
      (state.completedItems + state.failedItems + deltaItems == state.totalItems) &&
        (state.completedAmountMinor + state.failedAmountMinor + deltaAmountMinor == state.totalAmountMinor)

    private def isUnblockedForTerminalClose(state: LotState): Boolean =
      state.pendingDispatches.isEmpty &&
        state.waitingJoinCount == 0L &&
        !state.awaitingToken &&
        state.holdKind == "None"

    private def buildTerminalFeedbackEvents(
        fbEv: FeedbackSettled,
        cmd: SettleFeedbackCommand,
        nowMs: Long
    ): Vector[LotEvent] =
      if (cmd.settlementClass == SettlementClass.Uncertain && cmd.verificationExhausted) {
        val holdId = cmd.verificationHoldId.getOrElse(HoldId(s"verify-hold-${cmd.feedbackId.value}"))
        val attr   = JudgeAttribution(JudgeId("verification-budget"), RuleVersion("v1"), ReasonCode("VERIFICATION_BUDGET_EXHAUSTED"))
        val hold   = LotHoldEntry(holdId, ReasonCode("VERIFICATION_BUDGET_EXHAUSTED"), attr, nowMs)
        Vector(fbEv, LotHeld(hold, marksDecisionTimedOut = false, heldAtMillis = nowMs))
      } else {
        Vector(fbEv)
      }

    private def executeNonTerminalNextHop(
        state: LotState,
        cmd: SettleFeedbackCommand,
        batch: LotInFlightBatch,
        clearsDecision: Boolean,
        nowMs: Long
    ): LotEf = {
      val mustParkNextHop    = cmd.nextHopBreakpointRuleIds.nonEmpty || cmd.nextHopBreakpointHoldId.isDefined || (state.stepToNextOutcomeArmed && cmd.isDecisionPointNode)
      val runnableForNextHop = !state.awaitingToken && state.holdKind == "None" && tokenFresh
      val nextNode           = cmd.nextHopNodeId.getOrElse(batch.nodeId)
      val nextExecToken      = cmd.nextHopExecutionTokenId.getOrElse(batch.executionTokenId)

      // HistorySummary records the physical visit of the completed hop with real itemCount & settlementClass;
      // isTerminalSettlement = false shifts conservation from inFlight to next hop or pending without adding to terminal counters.
      val fbEv = FeedbackSettled(
        feedbackId = cmd.feedbackId,
        processBatchId = Some(cmd.processBatchId),
        nodeId = cmd.nodeId,
        settlementClass = cmd.settlementClass,
        itemCount = cmd.batchItems,
        amountMinor = cmd.batchAmountMinor,
        fromManualDisposition = false,
        clearsDecisionTracking = clearsDecision,
        closesLotTerminal = false,
        settledAtMillis = nowMs,
        isTerminalSettlement = false
      )

      if (mustParkNextHop) {
        val holdId = cmd.nextHopBreakpointHoldId.getOrElse(HoldId(s"bp-hop-${cmd.feedbackId.value}-$nowMs"))
        val attr   = JudgeAttribution(JudgeId("breakpoint-policy"), RuleVersion("v1"), ReasonCode.Breakpoint)
        val hold   = LotHoldEntry(holdId, ReasonCode.Breakpoint, attr, nowMs)
        val pending = LotPendingDispatch(
          primaryHoldId = holdId,
          associatedHoldIds = Set(holdId),
          ruleIds = cmd.nextHopBreakpointRuleIds,
          sourceNode = cmd.nodeId,
          targetNode = nextNode,
          executionTokenId = nextExecToken,
          itemCount = cmd.batchItems,
          amountMinor = cmd.batchAmountMinor,
          sourceProcessBatchId = Some(cmd.processBatchId),
          sourceFeedbackId = Some(cmd.feedbackId),
          countsTowardConservation = true,
          parkedAtMillis = nowMs
        )
        val parkEv = BreakpointDispatchParked(pending, Vector(hold), disarmsStepToNextOutcome = true, fromUncertainRework = false, parkedAtMillis = nowMs)
        persistFeedbackEvents(state, Vector(fbEv, parkEv), "BreakpointDispatchParked", clearsDecision, closeTerminal = false, cmd.feedbackId, cmd.processBatchId, cmd.replyTo)
      } else if (runnableForNextHop) {
        val remainingInFlightIds = state.inFlightBatches.keySet - cmd.processBatchId
        val nextBatchId          = cmd.nextHopProcessBatchId.getOrElse(nextDrainBatchId("hop", nowMs, remainingInFlightIds))
        if (remainingInFlightIds.contains(nextBatchId)) {
          reject(cmd.replyTo, CoreRejectCodes.DuplicateInFlightBatch)
        } else {
          val dispEv = ProcessBatchDispatched(
            processBatchId = nextBatchId,
            nodeId = nextNode,
            executionTokenId = nextExecToken,
            itemCount = cmd.batchItems,
            amountMinor = cmd.batchAmountMinor,
            isDecisionPoint = false,
            countsTowardConservation = true,
            dispatchedAtMillis = nowMs
          )
          persistFeedbackEvents(state, Vector(fbEv, dispEv), "FeedbackSettled", clearsDecision, closeTerminal = false, cmd.feedbackId, cmd.processBatchId, cmd.replyTo)
        }
      } else {
        // C-10: non-runnable lot parks derived next-hop dispatch without adding a new breakpoint hold.
        val parkKey = nextUniqueHoldId(s"deferred-${cmd.feedbackId.value}-$nowMs", state.pendingDispatches.keySet)
        val pending = LotPendingDispatch(
          primaryHoldId = parkKey,
          associatedHoldIds = Set.empty,
          ruleIds = Vector.empty,
          sourceNode = cmd.nodeId,
          targetNode = nextNode,
          executionTokenId = nextExecToken,
          itemCount = cmd.batchItems,
          amountMinor = cmd.batchAmountMinor,
          sourceProcessBatchId = Some(cmd.processBatchId),
          sourceFeedbackId = Some(cmd.feedbackId),
          countsTowardConservation = true,
          parkedAtMillis = nowMs
        )
        val parkEv = BreakpointDispatchParked(pending, Vector.empty, disarmsStepToNextOutcome = false, fromUncertainRework = false, parkedAtMillis = nowMs)
        persistFeedbackEvents(state, Vector(fbEv, parkEv), "BreakpointDispatchParked", clearsDecision, closeTerminal = false, cmd.feedbackId, cmd.processBatchId, cmd.replyTo)
      }
    }

    private def persistFeedbackEvents(
        state: LotState,
        events: Vector[LotEvent],
        primaryEvent: String,
        clearsDecision: Boolean,
        closeTerminal: Boolean,
        feedbackId: FeedbackId,
        processBatchId: ProcessBatchId,
        replyTo: akka.actor.typed.ActorRef[Either[RejectCode, LotMutationReply]]
    ): LotEf = {
      val projected = events.foldLeft(state)(_.applyEvent(_))
      if (projected.estimatedEnvelopeBytes > state.envelopeMaxBytes) {
        reject(replyTo, CoreRejectCodes.EnvelopeBudgetExceeded)
      } else {
        val names = events.map(eventName)
        Effect.persist(events).thenRun { updated =>
          if (clearsDecision || closeTerminal) cancelDecisionTimer()
          if (closeTerminal) tokenFresh = false
          callbacks.onFeedbackAck(updated.lotId, feedbackId, processBatchId)
          events.foreach {
            case p: BreakpointDispatchParked if p.breakpointHolds.nonEmpty =>
              callbacks.onTrackBreakpointWait(updated.workOrderId, updated.lotId, p.pending.primaryHoldId, p.parkedAtMillis)
            case d: ProcessBatchDispatched =>
              callbacks.onDispatchProcessBatch(updated.lotId, d.processBatchId, d.nodeId, d.itemCount, d.amountMinor)
            case _ => ()
          }
          replyTo ! Right(LotMutationReply(names, Some(primaryEvent), None, viewOf(updated)))
        }
      }
    }

    // -------------------------------------------------------------------------
    // 6. ApplyHold
    // -------------------------------------------------------------------------
    private def handleApplyHold(state: LotState, cmd: ApplyHoldCommand): LotEf =
      checkActivePhase(state) match {
        case Left(err) => reject(cmd.replyTo, err)
        case Right(_) =>
          if (cmd.lotId != state.lotId) {
            reject(cmd.replyTo, LotRejectCodes.LotIdMismatch)
          } else if (cmd.holdId.value.trim.isEmpty) {
            reject(cmd.replyTo, CoreRejectCodes.InvalidState)
          } else if (cmd.reasonCode == ReasonCode.Breakpoint) {
            reject(cmd.replyTo, LotRejectCodes.BreakpointHoldReserved)
          } else {
            state.activeHolds.get(cmd.holdId) match {
              case Some(existing) if existing.isBreakpoint =>
                reject(cmd.replyTo, LotRejectCodes.BreakpointHoldReserved)
              case Some(_) =>
                succeedEmpty(state, cmd.replyTo)
              case None =>
                val nowMs = clock().toEpochMilli
                val hold  = LotHoldEntry(cmd.holdId, cmd.reasonCode, cmd.attribution, nowMs)
                val ev    = LotHeld(hold, marksDecisionTimedOut = false, heldAtMillis = nowMs)
                Effect.persist(ev).thenReply(cmd.replyTo) { updated =>
                  Right(LotMutationReply(Vector("LotHeld"), Some("LotHeld"), None, viewOf(updated)))
                }
            }
          }
      }

    // -------------------------------------------------------------------------
    // 7. ReleaseHold
    // -------------------------------------------------------------------------
    private def handleReleaseHold(state: LotState, cmd: ReleaseHoldCommand): LotEf =
      checkActivePhase(state) match {
        case Left(err) => reject(cmd.replyTo, err)
        case Right(_) =>
          if (cmd.lotId != state.lotId) {
            reject(cmd.replyTo, LotRejectCodes.LotIdMismatch)
          } else {
            state.activeHolds.get(cmd.holdId) match {
              case None =>
                reject(cmd.replyTo, LotRejectCodes.LotHoldNotFound)
              case Some(existing) if existing.isBreakpoint =>
                reject(cmd.replyTo, LotRejectCodes.BreakpointHoldReleaseRequired)
              case Some(_) =>
                executeReleaseBusinessHold(state, cmd)
            }
          }
      }

    private def executeReleaseBusinessHold(state: LotState, cmd: ReleaseHoldCommand): LotEf = {
      val nowMs            = clock().toEpochMilli
      val clearsToNone     = state.businessHoldsCount == 1L && state.breakpointHoldsCount == 0L && !state.awaitingToken
      val becomesRunnable  = clearsToNone && tokenFresh
      val hasPendingDrain  = state.pendingDispatches.nonEmpty
      val closesToTerminal = clearsToNone && !hasPendingDrain && state.allItemsSettled && state.waitingJoinCount == 0L
      val relEv = LotHoldReleased(
        holdId = cmd.holdId,
        isBreakpointRelease = false,
        armStepToNextOutcome = false,
        closesLotTerminal = closesToTerminal,
        releasedAtMillis = nowMs
      )
      val (events, primary) =
        if (becomesRunnable && hasPendingDrain) {
          (relEv +: buildDrainEvents(state.pendingDispatches, nowMs, state.inFlightBatches.keySet), "BreakpointDispatchReleased")
        } else {
          (Vector(relEv), "LotHoldReleased")
        }
      persistHoldOrTokenTransition(events, primary, closesToTerminal, setTokenFresh = None, cmd.replyTo)
    }

    // -------------------------------------------------------------------------
    // 8. MarkAwaitingToken & 9. UpdateToken
    // -------------------------------------------------------------------------
    private def handleMarkAwaitingToken(state: LotState, cmd: MarkAwaitingTokenCommand): LotEf =
      checkActivePhase(state) match {
        case Left(err) => reject(cmd.replyTo, err)
        case Right(_) =>
          if (state.awaitingToken) {
            succeedEmpty(state, cmd.replyTo)
          } else {
            val ev = LotTokenAwaitingMarked(clock().toEpochMilli)
            Effect.persist(ev).thenReply(cmd.replyTo) { updated =>
              Right(LotMutationReply(Vector("LotTokenAwaitingMarked"), Some("LotTokenAwaitingMarked"), None, viewOf(updated)))
            }
          }
      }

    private def handleUpdateToken(state: LotState, cmd: UpdateTokenCommand): LotEf =
      checkActivePhase(state) match {
        case Left(err) => reject(cmd.replyTo, err)
        case Right(_) =>
          val now = clock()
          validateToken(cmd.update.token, state.workOrderId, state.lotId, minLotGen = state.tokenGen, now = now) match {
            case Left(err) => reject(cmd.replyTo, err)
            case Right(_) =>
              val nowMs            = now.toEpochMilli
              val drainsNow        = state.holdKind == "None" && state.pendingDispatches.nonEmpty
              val closesToTerminal = !drainsNow && state.holdKind == "None" && state.allItemsSettled && state.waitingJoinCount == 0L
              val tokEv            = LotTokenUpdated(cmd.update.token, closesLotTerminal = closesToTerminal, updatedAtMillis = nowMs)
              val (events, primary) =
                if (drainsNow) {
                  val drainEvs = buildDrainEvents(state.pendingDispatches, nowMs, state.inFlightBatches.keySet)
                  (tokEv +: drainEvs, "BreakpointDispatchReleased")
                } else {
                  (Vector(tokEv), "LotTokenUpdated")
                }
              persistHoldOrTokenTransition(
                events = events,
                primary = primary,
                closesToTerminal = closesToTerminal,
                setTokenFresh = Some(!closesToTerminal),
                replyTo = cmd.replyTo
              )
          }
      }

    // -------------------------------------------------------------------------
    // 10. ReleaseBreakpointHold (C-08)
    // -------------------------------------------------------------------------
    private def handleReleaseBreakpointHold(state: LotState, cmd: ReleaseBreakpointHoldCommand): LotEf =
      checkActivePhase(state) match {
        case Left(err) => reject(cmd.replyTo, err)
        case Right(_) =>
          if (cmd.lotId != state.lotId) {
            reject(cmd.replyTo, LotRejectCodes.LotIdMismatch)
          } else if (!state.activeHolds.get(cmd.holdId).exists(_.isBreakpoint)) {
            reject(cmd.replyTo, CoreRejectCodes.BreakpointHoldNotFound)
          } else if (expectedPendingMismatches(state, cmd)) {
            reject(cmd.replyTo, CoreRejectCodes.OutcomeConservationBroken)
          } else {
            executeReleaseBreakpointHold(state, cmd)
          }
      }

    private def expectedPendingMismatches(state: LotState, cmd: ReleaseBreakpointHoldCommand): Boolean =
      cmd.expectedPendingItems.exists(_ != state.pendingBreakpointItems) ||
        cmd.expectedPendingAmountMinor.exists(a => a < 0L || a != state.pendingBreakpointAmountMinor)

    private def executeReleaseBreakpointHold(state: LotState, cmd: ReleaseBreakpointHoldCommand): LotEf = {
      val nowMs            = clock().toEpochMilli
      val clearsToNone     = state.breakpointHoldsCount == 1L && state.businessHoldsCount == 0L && !state.awaitingToken
      val becomesRunnable  = clearsToNone && tokenFresh
      val hasPendingDrain  = state.pendingDispatches.nonEmpty
      val closesToTerminal = clearsToNone && !hasPendingDrain && state.allItemsSettled && state.waitingJoinCount == 0L
      val relEv = LotHoldReleased(
        holdId = cmd.holdId,
        isBreakpointRelease = true,
        armStepToNextOutcome = cmd.stepToNextOutcome,
        closesLotTerminal = closesToTerminal,
        releasedAtMillis = nowMs
      )
      val (events, primary) =
        if (becomesRunnable && hasPendingDrain) {
          (relEv +: buildDrainEvents(state.pendingDispatches, nowMs, state.inFlightBatches.keySet), "BreakpointDispatchReleased")
        } else {
          (Vector(relEv), "LotHoldReleased")
        }
      persistHoldOrTokenTransition(events, primary, closesToTerminal, setTokenFresh = None, cmd.replyTo)
    }

    // -------------------------------------------------------------------------
    // 11. ApplyBreakpointDisposition (C-09, C-10, C-11)
    // -------------------------------------------------------------------------
    private def handleApplyBreakpointDisposition(state: LotState, cmd: ApplyBreakpointDispositionCommand): LotEf = {
      val validation = for {
        _ <- checkActivePhase(state)
        _ <- validateBreakpointDispositionHold(state, cmd)
        _ <- validateBreakpointDispositionConservation(state, cmd)
        _ <- validateBreakpointDispositionRouting(cmd)
      } yield ()

      validation match {
        case Left(err) => reject(cmd.replyTo, err)
        case Right(_)  => executeBreakpointDisposition(state, cmd)
      }
    }

    private def validateBreakpointDispositionHold(
        state: LotState,
        cmd: ApplyBreakpointDispositionCommand
    ): Either[String, Unit] =
      if (cmd.lotId != state.lotId) Left(CoreRejectCodes.BreakpointDispositionLotMismatch)
      else if (state.breakpointHoldsCount == 0L || !state.activeHolds.get(cmd.holdId).exists(_.isBreakpoint)) {
        Left(CoreRejectCodes.BreakpointHoldNotFound)
      } else Right(())

    private def validateBreakpointDispositionRouting(cmd: ApplyBreakpointDispositionCommand): Either[String, Unit] =
      if (!cmd.sliceRefsValid) Left(CoreRejectCodes.SliceNotAvailable)
      else if (!cmd.routeResolved) Left(CoreRejectCodes.RouteNoEdge)
      else Right(())

    private def validateBreakpointDispositionConservation(
        state: LotState,
        cmd: ApplyBreakpointDispositionCommand
    ): Either[String, Unit] =
      if (cmd.pendingItems <= 0L || cmd.pendingAmountMinor < 0L || !cmd.outcomeConserved) {
        Left(CoreRejectCodes.OutcomeConservationBroken)
      } else if (exceedsPrimaryPendingTotals(state, cmd) || !matchesParkedPendingEntry(state, cmd)) {
        Left(CoreRejectCodes.OutcomeConservationBroken)
      } else Right(())

    private def exceedsPrimaryPendingTotals(state: LotState, cmd: ApplyBreakpointDispositionCommand): Boolean =
      cmd.countsTowardConservation &&
        (cmd.pendingItems > state.pendingBreakpointItems ||
          cmd.pendingAmountMinor > state.pendingBreakpointAmountMinor ||
          (cmd.pendingItems == state.pendingBreakpointItems && cmd.pendingAmountMinor != state.pendingBreakpointAmountMinor))

    private def matchesParkedPendingEntry(state: LotState, cmd: ApplyBreakpointDispositionCommand): Boolean =
      state.pendingDispatches.get(cmd.holdId).exists { pd =>
        pd.countsTowardConservation == cmd.countsTowardConservation &&
          pd.itemCount == cmd.pendingItems &&
          pd.amountMinor == cmd.pendingAmountMinor
      }

    private def executeBreakpointDisposition(state: LotState, cmd: ApplyBreakpointDispositionCommand): LotEf = {
      val nowMs            = clock().toEpochMilli
      val clearsToNone     = state.breakpointHoldsCount == 1L && state.businessHoldsCount == 0L && !state.awaitingToken
      val becomesRunnable  = clearsToNone && tokenFresh
      val remainingPending = state.pendingDispatches.removed(cmd.holdId)
      if (cmd.isTerminalOutcome) {
        executeTerminalBreakpointDisposition(state, cmd, nowMs, clearsToNone, becomesRunnable, remainingPending)
      } else {
        executeNonTerminalBreakpointDisposition(state, cmd, nowMs, becomesRunnable, remainingPending)
      }
    }

    private def executeTerminalBreakpointDisposition(
        state: LotState,
        cmd: ApplyBreakpointDispositionCommand,
        nowMs: Long,
        clearsToNone: Boolean,
        becomesRunnable: Boolean,
        remainingPending: Map[HoldId, LotPendingDispatch]
    ): LotEf = {
      val primaryNowSettled    = isPrimaryBreakpointTerminalSettled(state, cmd)
      val sideClosesToTerminal = !cmd.countsTowardConservation && state.allItemsSettled && state.waitingJoinCount == 0L
      val hasRemainingDrain    = remainingPending.nonEmpty
      val closesToTerminal =
        clearsToNone && !hasRemainingDrain && ((primaryNowSettled && state.waitingJoinCount == 0L) || sideClosesToTerminal)
      val dispEv = BreakpointDispositionApplied(
        holdId = cmd.holdId,
        clearedHoldIds = Vector(cmd.holdId),
        countsTowardConservation = cmd.countsTowardConservation,
        isTerminalOutcome = true,
        itemCount = cmd.pendingItems,
        amountMinor = cmd.pendingAmountMinor,
        closesLotTerminal = closesToTerminal,
        attribution = cmd.attribution,
        appliedAtMillis = nowMs
      )
      val (events, primary) =
        if (becomesRunnable && !closesToTerminal && hasRemainingDrain) {
          (dispEv +: buildDrainEvents(remainingPending, nowMs, state.inFlightBatches.keySet), "BreakpointDispatchReleased")
        } else {
          (Vector(dispEv), "BreakpointDispositionApplied")
        }
      persistIfWithinEnvelope(state, events, primary, closesToTerminal, cmd.replyTo)
    }

    private def isPrimaryBreakpointTerminalSettled(state: LotState, cmd: ApplyBreakpointDispositionCommand): Boolean = {
      val remPrimaryItems = state.pendingBreakpointItems - cmd.pendingItems
      val remPrimaryAmt   = state.pendingBreakpointAmountMinor - cmd.pendingAmountMinor
      cmd.countsTowardConservation &&
        state.inFlightItems == 0L &&
        state.inFlightAmountMinor == 0L &&
        state.uncertainItems == 0L &&
        state.uncertainAmountMinor == 0L &&
        remPrimaryItems == 0L &&
        remPrimaryAmt == 0L &&
        totalsMatchAfterTerminalDelta(state, cmd.pendingItems, cmd.pendingAmountMinor)
    }

    private def executeNonTerminalBreakpointDisposition(
        state: LotState,
        cmd: ApplyBreakpointDispositionCommand,
        nowMs: Long,
        becomesRunnable: Boolean,
        remainingPending: Map[HoldId, LotPendingDispatch]
    ): LotEf = {
      val dispEv = BreakpointDispositionApplied(
        holdId = cmd.holdId,
        clearedHoldIds = Vector(cmd.holdId),
        countsTowardConservation = cmd.countsTowardConservation,
        isTerminalOutcome = false,
        itemCount = cmd.pendingItems,
        amountMinor = cmd.pendingAmountMinor,
        closesLotTerminal = false,
        attribution = cmd.attribution,
        appliedAtMillis = nowMs,
        targetNodeId = cmd.targetNodeId
      )
      if (!becomesRunnable) {
        // C-10: !isRunnable keeps derived hop parked without incrementing inFlightItems
        persistIfWithinEnvelope(state, Vector(dispEv), "BreakpointDispositionApplied", closesToTerminal = false, cmd.replyTo)
      } else {
        executeRunnableNonTerminalBreakpoint(state, cmd, dispEv, nowMs, remainingPending)
      }
    }

    private def executeRunnableNonTerminalBreakpoint(
        state: LotState,
        cmd: ApplyBreakpointDispositionCommand,
        dispEv: BreakpointDispositionApplied,
        nowMs: Long,
        remainingPending: Map[HoldId, LotPendingDispatch]
    ): LotEf = {
      val parkedOpt  = state.pendingDispatches.get(cmd.holdId)
      val targetNode = cmd.targetNodeId.getOrElse(parkedOpt.map(_.targetNode).getOrElse(NodeId("bp-hop")))
      val execTok    = parkedOpt.map(_.executionTokenId).orElse(state.activeExecutionTokenIds.headOption).getOrElse(ExecutionTokenId("root"))
      val isDec      = parkedOpt.exists(_.isDecisionPoint)
      val batchId    = cmd.targetProcessBatchId.getOrElse(nextDrainBatchId("bp-disp", nowMs, state.inFlightBatches.keySet))
      if (state.inFlightBatches.contains(batchId)) {
        reject(cmd.replyTo, CoreRejectCodes.DuplicateInFlightBatch)
      } else {
        val clearThisPending = BreakpointDispatchReleased(
          releasedPrimaryHoldIds = Vector(cmd.holdId),
          releasedItems = if (cmd.countsTowardConservation) cmd.pendingItems else 0L,
          releasedAmountMinor = if (cmd.countsTowardConservation) cmd.pendingAmountMinor else 0L,
          releasedAtMillis = nowMs
        )
        val hopBatchEv = ProcessBatchDispatched(
          processBatchId = batchId,
          nodeId = targetNode,
          executionTokenId = execTok,
          itemCount = cmd.pendingItems,
          amountMinor = cmd.pendingAmountMinor,
          isDecisionPoint = isDec,
          countsTowardConservation = cmd.countsTowardConservation,
          dispatchedAtMillis = nowMs
        )
        val (events, primary) =
          if (remainingPending.nonEmpty) {
            val drainEvs = buildDrainEvents(remainingPending, nowMs, state.inFlightBatches.keySet + batchId)
            (Vector(dispEv, clearThisPending, hopBatchEv) ++ drainEvs, "BreakpointDispatchReleased")
          } else {
            (Vector(dispEv, clearThisPending, hopBatchEv), "BreakpointDispositionApplied")
          }
        persistIfWithinEnvelope(state, events, primary, closesToTerminal = false, cmd.replyTo)
      }
    }

    // -------------------------------------------------------------------------
    // 12. ApplyDisposition (General AsyncJudgmentEvent for uncertainItems; C-09, C-10)
    // -------------------------------------------------------------------------
    private def handleApplyDisposition(state: LotState, cmd: ApplyDispositionCommand): LotEf = {
      val validation = for {
        _ <- checkActivePhase(state)
        _ <- validateDispositionPreconditions(state, cmd)
        _ <- validateDispositionConservation(state, cmd)
        _ <- validateDispositionClearHold(state, cmd.clearsVerificationHoldId)
      } yield ()

      validation match {
        case Left(err) => reject(cmd.replyTo, err)
        case Right(_)  => executeApplyDisposition(state, cmd, cmd.clearsVerificationHoldId)
      }
    }

    private def validateDispositionPreconditions(
        state: LotState,
        cmd: ApplyDispositionCommand
    ): Either[String, Unit] =
      if (cmd.lotId != state.lotId) Left(LotRejectCodes.LotIdMismatch)
      else if (isBlankAttribution(cmd.attribution)) Left(LotRejectCodes.MissingAuditAttribution)
      else if (!state.hasUncertainItems) Left(CoreRejectCodes.InvalidState)
      else Right(())

    private def validateDispositionClearHold(state: LotState, holdClearOpt: Option[HoldId]): Either[String, Unit] =
      if (holdClearOpt.forall(hid => state.activeHolds.get(hid).exists(!_.isBreakpoint))) Right(())
      else Left(LotRejectCodes.LotHoldNotFound)

    private def isBlankAttribution(attr: JudgeAttribution): Boolean =
      attr.judgeId.value.trim.isEmpty ||
        attr.ruleVersion.value.trim.isEmpty ||
        attr.reasonCode.value.trim.isEmpty

    private def validateDispositionConservation(
        state: LotState,
        cmd: ApplyDispositionCommand
    ): Either[String, Unit] =
      if (cmd.resolvedItems <= 0L ||
        cmd.resolvedItems > state.uncertainItems ||
        cmd.resolvedAmountMinor < 0L ||
        cmd.resolvedAmountMinor > state.uncertainAmountMinor ||
        (cmd.resolvedItems == state.uncertainItems && cmd.resolvedAmountMinor != state.uncertainAmountMinor) ||
        !cmd.outcomeConserved) {
        Left(CoreRejectCodes.OutcomeConservationBroken)
      } else Right(())

    private def executeApplyDisposition(
        state: LotState,
        cmd: ApplyDispositionCommand,
        holdClearOpt: Option[HoldId]
    ): LotEf = {
      val nowMs         = clock().toEpochMilli
      val clearsLastBiz = holdClearOpt.isDefined && state.businessHoldsCount == 1L
      val holdNoneAfter = (holdClearOpt.isEmpty && state.holdKind == "None") || (clearsLastBiz && state.breakpointHoldsCount == 0L)
      val runnableAfter = holdNoneAfter && !state.awaitingToken && tokenFresh
      val holdRelEvOpt = holdClearOpt.map { hid =>
        LotHoldReleased(
          holdId = hid,
          isBreakpointRelease = false,
          armStepToNextOutcome = false,
          closesLotTerminal = false,
          releasedAtMillis = nowMs
        )
      }
      cmd.resolution match {
        case DispositionResolution.Succeeded =>
          executeTerminalApplyDisposition(state, cmd, SettlementClass.Succeeded, holdRelEvOpt, clearsLastBiz, holdNoneAfter, runnableAfter, nowMs)
        case DispositionResolution.Failed =>
          executeTerminalApplyDisposition(state, cmd, SettlementClass.Failed, holdRelEvOpt, clearsLastBiz, holdNoneAfter, runnableAfter, nowMs)
        case rework: DispositionResolution.Rework =>
          executeReworkApplyDisposition(state, cmd, rework, holdRelEvOpt, runnableAfter, nowMs)
      }
    }

    private def executeTerminalApplyDisposition(
        state: LotState,
        cmd: ApplyDispositionCommand,
        sClass: SettlementClass,
        holdRelEvOpt: Option[LotHoldReleased],
        clearsLastBiz: Boolean,
        holdNoneAfter: Boolean,
        runnableAfter: Boolean,
        nowMs: Long
    ): LotEf = {
      val hasPendingDrain  = state.pendingDispatches.nonEmpty
      val closesToTerminal = canCloseTerminalAfterDisposition(state, cmd, hasPendingDrain, holdNoneAfter)
      val fbEv = FeedbackSettled(
        feedbackId = FeedbackId(""),
        processBatchId = None,
        nodeId = NodeId("disposition"),
        settlementClass = sClass,
        itemCount = cmd.resolvedItems,
        amountMinor = cmd.resolvedAmountMinor,
        fromManualDisposition = true,
        clearsDecisionTracking = false,
        closesLotTerminal = closesToTerminal,
        settledAtMillis = nowMs
      )
      // Emit hold release BEFORE FeedbackSettled so no downstream consumer (including monarch-readside I-1/I-9
      // validation) ever observes activeHolds on a Terminal Lot or a post-Terminal event.
      val baseEvents    = holdRelEvOpt.toVector ++ Vector(fbEv)
      val drainsPending = shouldDrainPendingAfterDisposition(state, closesToTerminal, holdRelEvOpt, clearsLastBiz, runnableAfter, hasPendingDrain)
      val (events, primary) =
        if (drainsPending) {
          (baseEvents ++ buildDrainEvents(state.pendingDispatches, nowMs, state.inFlightBatches.keySet), "BreakpointDispatchReleased")
        } else {
          (baseEvents, "FeedbackSettled")
        }
      persistIfWithinEnvelope(state, events, primary, closesToTerminal, cmd.replyTo)
    }

    private def canCloseTerminalAfterDisposition(
        state: LotState,
        cmd: ApplyDispositionCommand,
        hasPendingDrain: Boolean,
        holdNoneAfter: Boolean
    ): Boolean =
      isDispositionTerminalSettled(state, cmd) &&
        !hasPendingDrain &&
        holdNoneAfter &&
        !state.awaitingToken &&
        state.waitingJoinCount == 0L

    private def shouldDrainPendingAfterDisposition(
        state: LotState,
        closesToTerminal: Boolean,
        holdRelEvOpt: Option[LotHoldReleased],
        clearsLastBiz: Boolean,
        runnableAfter: Boolean,
        hasPendingDrain: Boolean
    ): Boolean =
      !closesToTerminal &&
        holdRelEvOpt.isDefined &&
        clearsLastBiz &&
        state.breakpointHoldsCount == 0L &&
        runnableAfter &&
        hasPendingDrain

    private def isDispositionTerminalSettled(state: LotState, cmd: ApplyDispositionCommand): Boolean =
      cmd.resolvedItems == state.uncertainItems &&
        cmd.resolvedAmountMinor == state.uncertainAmountMinor &&
        state.inFlightItems == 0L &&
        state.inFlightAmountMinor == 0L &&
        state.pendingBreakpointItems == 0L &&
        state.pendingBreakpointAmountMinor == 0L &&
        totalsMatchAfterTerminalDelta(state, cmd.resolvedItems, cmd.resolvedAmountMinor)

    private def executeReworkApplyDisposition(
        state: LotState,
        cmd: ApplyDispositionCommand,
        rework: DispositionResolution.Rework,
        holdRelEvOpt: Option[LotHoldReleased],
        runnableAfter: Boolean,
        nowMs: Long
    ): LotEf =
      if (runnableAfter) {
        executeRunnableReworkDisposition(state, cmd, rework, holdRelEvOpt, nowMs)
      } else {
        executeParkedReworkDisposition(state, cmd, rework, holdRelEvOpt, nowMs)
      }

    private def executeRunnableReworkDisposition(
        state: LotState,
        cmd: ApplyDispositionCommand,
        rework: DispositionResolution.Rework,
        holdRelEvOpt: Option[LotHoldReleased],
        nowMs: Long
    ): LotEf = {
      val clearUncEv = FeedbackSettled(
        feedbackId = FeedbackId(""),
        processBatchId = None,
        nodeId = rework.targetNodeId,
        settlementClass = SettlementClass.Uncertain,
        itemCount = cmd.resolvedItems,
        amountMinor = cmd.resolvedAmountMinor,
        fromManualDisposition = true,
        clearsDecisionTracking = false,
        closesLotTerminal = false,
        settledAtMillis = nowMs
      )
      val reworkDispEv = ProcessBatchDispatched(
        processBatchId = rework.processBatchId,
        nodeId = rework.targetNodeId,
        executionTokenId = rework.executionTokenId,
        itemCount = cmd.resolvedItems,
        amountMinor = cmd.resolvedAmountMinor,
        isDecisionPoint = rework.isDecisionPoint,
        countsTowardConservation = true,
        dispatchedAtMillis = nowMs
      )
      val baseEvents = Vector(clearUncEv) ++ holdRelEvOpt.toVector
      val (events, primary) =
        if (state.pendingDispatches.nonEmpty) {
          val drainEvs = buildDrainEvents(state.pendingDispatches, nowMs, state.inFlightBatches.keySet + rework.processBatchId)
          (baseEvents ++ drainEvs :+ reworkDispEv, "BreakpointDispatchReleased")
        } else {
          (baseEvents :+ reworkDispEv, "ProcessBatchDispatched")
        }
      if (state.inFlightBatches.contains(rework.processBatchId)) {
        reject(cmd.replyTo, CoreRejectCodes.DuplicateInFlightBatch)
      } else if (!state.activeExecutionTokenIds.contains(rework.executionTokenId)) {
        reject(cmd.replyTo, CoreRejectCodes.UnknownExecutionToken)
      } else {
        persistIfWithinEnvelope(state, events, primary, closesToTerminal = false, cmd.replyTo)
      }
    }

    private def executeParkedReworkDisposition(
        state: LotState,
        cmd: ApplyDispositionCommand,
        rework: DispositionResolution.Rework,
        holdRelEvOpt: Option[LotHoldReleased],
        nowMs: Long
    ): LotEf = {
      // C-10: !runnableAfter parks Rework dispatch in pendingDispatches without incrementing inFlightItems
      val parkId = nextUniqueHoldId(s"rework-park-${rework.processBatchId.value}-$nowMs", state.pendingDispatches.keySet)
      val pending = LotPendingDispatch(
        primaryHoldId = parkId,
        associatedHoldIds = Set.empty,
        ruleIds = Vector.empty,
        sourceNode = rework.targetNodeId,
        targetNode = rework.targetNodeId,
        executionTokenId = rework.executionTokenId,
        itemCount = cmd.resolvedItems,
        amountMinor = cmd.resolvedAmountMinor,
        sourceProcessBatchId = Some(rework.processBatchId),
        sourceFeedbackId = None,
        countsTowardConservation = true,
        parkedAtMillis = nowMs,
        isDecisionPoint = rework.isDecisionPoint
      )
      val parkEv = BreakpointDispatchParked(pending, Vector.empty, disarmsStepToNextOutcome = false, fromUncertainRework = true, parkedAtMillis = nowMs)
      val events = holdRelEvOpt.toVector :+ parkEv
      persistIfWithinEnvelope(state, events, "BreakpointDispatchParked", closesToTerminal = false, cmd.replyTo)
    }

    private def persistIfWithinEnvelope(
        state: LotState,
        events: Vector[LotEvent],
        primary: String,
        closesToTerminal: Boolean,
        replyTo: akka.actor.typed.ActorRef[Either[RejectCode, LotMutationReply]]
    ): LotEf = {
      val projected = events.foldLeft(state)(_.applyEvent(_))
      if (projected.estimatedEnvelopeBytes > state.envelopeMaxBytes) {
        reject(replyTo, CoreRejectCodes.EnvelopeBudgetExceeded)
      } else {
        persistHoldOrTokenTransition(events, primary, closesToTerminal, setTokenFresh = None, replyTo)
      }
    }

    // -------------------------------------------------------------------------
    // 13. RecordTopologyEdge (P0 §2 rows 16–19)
    // -------------------------------------------------------------------------
    private def handleRecordTopologyEdge(state: LotState, cmd: RecordTopologyEdgeCommand): LotEf =
      checkActivePhase(state) match {
        case Left(err) => reject(cmd.replyTo, err)
        case Right(_) =>
          val nowMs = clock().toEpochMilli
          cmd.edge match {
            case req: TopologyEdgeRequest.Split      => handleSplitEdge(req, nowMs, cmd.replyTo)
            case req: TopologyEdgeRequest.JoinWait   => handleJoinWaitEdge(state, req, nowMs, cmd.replyTo)
            case req: TopologyEdgeRequest.Join       => handleJoinEdge(state, req, nowMs, cmd.replyTo)
            case req: TopologyEdgeRequest.ReworkLoop => handleReworkLoopEdge(req, nowMs, cmd.replyTo)
          }
      }

    private def handleSplitEdge(
        req: TopologyEdgeRequest.Split,
        nowMs: Long,
        replyTo: akka.actor.typed.ActorRef[Either[RejectCode, LotMutationReply]]
    ): LotEf =
      if (req.itemCount < 0L || req.amountMinor < 0L || !req.conservationPreserved) {
        reject(replyTo, CoreRejectCodes.OutcomeConservationBroken)
      } else if (req.addedBranches <= 0L) {
        reject(replyTo, CoreRejectCodes.InvalidState)
      } else {
        val ev = LotSplit(
          req.parentBranchId, req.childBranchIds, req.forkId,
          req.itemCount, req.amountMinor, req.countsTowardConservation, req.addedBranches, nowMs
        )
        Effect.persist(ev).thenReply(replyTo) { updated =>
          Right(LotMutationReply(Vector("LotSplit"), Some("LotSplit"), None, viewOf(updated)))
        }
      }

    private def handleJoinWaitEdge(
        state: LotState,
        req: TopologyEdgeRequest.JoinWait,
        nowMs: Long,
        replyTo: akka.actor.typed.ActorRef[Either[RejectCode, LotMutationReply]]
    ): LotEf =
      if (req.itemCount < 0L || req.amountMinor < 0L || !req.conservationPreserved) {
        reject(replyTo, CoreRejectCodes.OutcomeConservationBroken)
      } else if (state.activeBranchCount <= 1L || state.waitingJoinCount >= state.activeBranchCount) {
        reject(replyTo, CoreRejectCodes.InvalidState)
      } else {
        val ev = LotJoinWaitRecorded(req.forkId, req.waitingBranchIds, nowMs)
        Effect.persist(ev).thenReply(replyTo) { updated =>
          Right(LotMutationReply(Vector("LotJoinWaitRecorded"), Some("LotJoinWaitRecorded"), None, viewOf(updated)))
        }
      }

    private def handleJoinEdge(
        state: LotState,
        req: TopologyEdgeRequest.Join,
        nowMs: Long,
        replyTo: akka.actor.typed.ActorRef[Either[RejectCode, LotMutationReply]]
    ): LotEf =
      if (req.conservedItems < 0L || req.conservedAmountMinor < 0L || !req.conservationPreserved) {
        reject(replyTo, CoreRejectCodes.OutcomeConservationBroken)
      } else if (state.waitingJoinCount == 0L || state.waitingJoinCount < state.activeBranchCount) {
        reject(replyTo, CoreRejectCodes.InvalidState)
      } else {
        val closes = canCloseTerminalOnJoin(state)
        val ev = LotJoined(
          req.sourceBranchIds, req.targetBranchId,
          req.conservedItems, req.conservedAmountMinor, closes, nowMs
        )
        Effect.persist(ev).thenRun { updated =>
          if (closes) {
            cancelDecisionTimer()
            tokenFresh = false
          }
          replyTo ! Right(LotMutationReply(Vector("LotJoined"), Some("LotJoined"), None, viewOf(updated)))
        }
      }

    private def canCloseTerminalOnJoin(state: LotState): Boolean =
      !state.awaitingToken &&
        state.holdKind == "None" &&
        state.pendingDispatches.isEmpty &&
        state.allItemsSettled

    private def handleReworkLoopEdge(
        req: TopologyEdgeRequest.ReworkLoop,
        nowMs: Long,
        replyTo: akka.actor.typed.ActorRef[Either[RejectCode, LotMutationReply]]
    ): LotEf =
      if (req.itemCount < 0L || req.amountMinor < 0L || !req.conservationPreserved) {
        reject(replyTo, CoreRejectCodes.OutcomeConservationBroken)
      } else if (!req.nodeReversible) {
        reject(replyTo, CoreRejectCodes.RouteReworkForbiddenOnIrreversibleNode)
      } else {
        val ev = LotReworkLooped(req.fromNodeId, req.toNodeId, req.attemptNo, req.itemCount, req.amountMinor, nowMs)
        Effect.persist(ev).thenReply(replyTo) { updated =>
          Right(LotMutationReply(Vector("LotReworkLooped"), Some("LotReworkLooped"), None, viewOf(updated)))
        }
      }

    // -------------------------------------------------------------------------
    // 14. TimeElapsed (Cached TTL FencingToken expiry; R-12)
    // -------------------------------------------------------------------------
    private def handleTimeElapsed(state: LotState, cmd: TimeElapsedCommand): LotEf =
      if (state.lotPhase != LotPhase.Active) {
        tokenFresh = false
        succeedEmpty(state, cmd.replyTo)
      } else if (tokenFresh && !state.isTokenUnexpired(clock())) {
        tokenFresh = false
        succeedEmpty(state, cmd.replyTo, Some("lot.tokenFresh" -> "false"))
      } else {
        succeedEmpty(state, cmd.replyTo)
      }

    // -------------------------------------------------------------------------
    // Helpers
    // -------------------------------------------------------------------------
    private def buildDrainEvents(
        pending: Map[HoldId, LotPendingDispatch],
        nowMs: Long,
        occupiedBatchIds: Set[ProcessBatchId]
    ): Vector[LotEvent] = {
      val ordered      = pending.values.toVector.sortBy(_.primaryHoldId.value)
      val primaryItems = ordered.filter(_.countsTowardConservation).map(_.itemCount).sum
      val primaryAmt   = ordered.filter(_.countsTowardConservation).map(_.amountMinor).sum
      val relEv        = BreakpointDispatchReleased(ordered.map(_.primaryHoldId), primaryItems, primaryAmt, nowMs)
      var usedIds      = occupiedBatchIds
      val dispatches = ordered.map { pd =>
        val bid = nextDrainBatchId("drain", nowMs, usedIds)
        usedIds = usedIds + bid
        ProcessBatchDispatched(
          processBatchId = bid,
          nodeId = pd.targetNode,
          executionTokenId = pd.executionTokenId,
          itemCount = pd.itemCount,
          amountMinor = pd.amountMinor,
          isDecisionPoint = pd.isDecisionPoint,
          countsTowardConservation = pd.countsTowardConservation,
          dispatchedAtMillis = nowMs
        )
      }
      relEv +: dispatches
    }

    private def persistHoldOrTokenTransition(
        events: Vector[LotEvent],
        primary: String,
        closesToTerminal: Boolean,
        setTokenFresh: Option[Boolean],
        replyTo: akka.actor.typed.ActorRef[Either[RejectCode, LotMutationReply]]
    ): LotEf = {
      val names = events.map(eventName)
      Effect.persist(events).thenRun { updated =>
        setTokenFresh.foreach(tokenFresh = _)
        if (closesToTerminal) {
          cancelDecisionTimer()
          tokenFresh = false
        }
        events.foreach {
          case r: LotHoldReleased if r.isBreakpointRelease =>
            callbacks.onClearBreakpointWait(updated.workOrderId, updated.lotId, r.holdId)
          case d: BreakpointDispositionApplied =>
            d.clearedHoldIds.foreach(hid => callbacks.onClearBreakpointWait(updated.workOrderId, updated.lotId, hid))
          case p: ProcessBatchDispatched =>
            callbacks.onDispatchProcessBatch(updated.lotId, p.processBatchId, p.nodeId, p.itemCount, p.amountMinor)
          case _ => ()
        }
        replyTo ! Right(LotMutationReply(names, Some(primary), None, viewOf(updated)))
      }
    }

    private def armDecisionTimer(armedAtMillis: Long): Unit = {
      decisionPending = true
      decisionTimerActive = true
      decisionArmedAtMillis = armedAtMillis
      val nowMs       = clock().toEpochMilli
      val remainingMs = math.max(1L, settings.decisionTimeout.toMillis - math.max(0L, nowMs - armedAtMillis))
      timers.startSingleTimer(DecisionTimeoutTimerKey, DecisionTimeoutTick, remainingMs.millis)
    }

    private def cancelDecisionTimer(): Unit = {
      decisionPending = false
      decisionTimerActive = false
      timers.cancel(DecisionTimeoutTimerKey)
    }

    private def nextDrainBatchId(prefix: String, nowMs: Long, occupied: Set[ProcessBatchId]): ProcessBatchId = {
      var candidate = {
        drainSeq += 1L
        ProcessBatchId(s"pb-$prefix-$nowMs-$drainSeq")
      }
      while (occupied.contains(candidate)) {
        drainSeq += 1L
        candidate = ProcessBatchId(s"pb-$prefix-$nowMs-$drainSeq")
      }
      candidate
    }

    private def nextUniqueHoldId(base: String, occupied: Set[HoldId]): HoldId = {
      var candidate = HoldId(base)
      while (occupied.contains(candidate)) {
        drainSeq += 1L
        candidate = HoldId(s"$base-$drainSeq")
      }
      candidate
    }

    private def eventName(ev: LotEvent): String = ev.getClass.getSimpleName
  }
}

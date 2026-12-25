package net.imadz.monarch.persistence.lot

import net.imadz.monarch.domain._

import java.time.Instant

/** Sealed journal event hierarchy for `LotEntity` (strictly 1:1 with P0 §2 rows 6–19: 14 events). */
sealed trait LotEvent
sealed trait LotFlowEvent     extends LotEvent
sealed trait LotControlEvent  extends LotEvent
sealed trait LotTopologyEvent extends LotEvent

object LotEvent {

  /** Row 6 (`lot.LotInitialized.v1`). */
  final case class LotInitialized(
      originalLotId: OriginalLotId,
      lotId: LotId,
      workOrderId: WorkOrderId,
      totalItems: Long,
      totalAmountMinor: Long,
      entryNodeId: NodeId,
      rootExecutionTokenId: ExecutionTokenId,
      token: FencingToken,
      envelopeMaxBytes: Long,
      idempotencyWindowSize: Int,
      initializedAtMillis: Long
  ) extends LotFlowEvent

  /** Row 7 (`lot.ProcessBatchDispatched.v1`). */
  final case class ProcessBatchDispatched(
      processBatchId: ProcessBatchId,
      nodeId: NodeId,
      executionTokenId: ExecutionTokenId,
      itemCount: Long,
      amountMinor: Long,
      isDecisionPoint: Boolean,
      countsTowardConservation: Boolean,
      dispatchedAtMillis: Long
  ) extends LotFlowEvent

  /** Row 8 (`lot.FeedbackSettled.v1`). */
  final case class FeedbackSettled(
      feedbackId: FeedbackId,
      processBatchId: Option[ProcessBatchId],
      nodeId: NodeId,
      settlementClass: SettlementClass,
      itemCount: Long,
      amountMinor: Long,
      fromManualDisposition: Boolean,
      clearsDecisionTracking: Boolean,
      closesLotTerminal: Boolean,
      settledAtMillis: Long,
      isTerminalSettlement: Boolean = true
  ) extends LotFlowEvent

  /** Row 9 (`lot.LotHeld.v1`). */
  final case class LotHeld(
      hold: LotHoldEntry,
      marksDecisionTimedOut: Boolean,
      heldAtMillis: Long
  ) extends LotFlowEvent

  /** Row 10 (`lot.LotHoldReleased.v1`). */
  final case class LotHoldReleased(
      holdId: HoldId,
      isBreakpointRelease: Boolean,
      armStepToNextOutcome: Boolean,
      closesLotTerminal: Boolean,
      releasedAtMillis: Long
  ) extends LotFlowEvent

  /** Row 11 (`lot.BreakpointDispatchParked.v1`). */
  final case class BreakpointDispatchParked(
      pending: LotPendingDispatch,
      breakpointHolds: Vector[LotHoldEntry],
      disarmsStepToNextOutcome: Boolean,
      fromUncertainRework: Boolean,
      parkedAtMillis: Long
  ) extends LotControlEvent

  /** Row 12 (`lot.BreakpointDispatchReleased.v1`). */
  final case class BreakpointDispatchReleased(
      releasedPrimaryHoldIds: Vector[HoldId],
      releasedItems: Long,
      releasedAmountMinor: Long,
      releasedAtMillis: Long
  ) extends LotControlEvent

  /** Row 13 (`lot.BreakpointDispositionApplied.v1`). */
  final case class BreakpointDispositionApplied(
      holdId: HoldId,
      clearedHoldIds: Vector[HoldId],
      countsTowardConservation: Boolean,
      isTerminalOutcome: Boolean,
      itemCount: Long,
      amountMinor: Long,
      closesLotTerminal: Boolean,
      attribution: JudgeAttribution,
      appliedAtMillis: Long,
      targetNodeId: Option[NodeId] = None
  ) extends LotControlEvent

  /** Row 14 (`lot.LotTokenAwaitingMarked.v1`). */
  final case class LotTokenAwaitingMarked(
      markedAtMillis: Long
  ) extends LotControlEvent

  /** Row 15 (`lot.LotTokenUpdated.v1`). */
  final case class LotTokenUpdated(
      token: FencingToken,
      closesLotTerminal: Boolean,
      updatedAtMillis: Long
  ) extends LotControlEvent

  /** Row 16 (`lot.LotSplit.v1`). */
  final case class LotSplit(
      parentBranchId: BranchId,
      childBranchIds: Vector[BranchId],
      forkId: ForkId,
      itemCount: Long,
      amountMinor: Long,
      countsTowardConservation: Boolean,
      addedBranches: Long,
      occurredAtMillis: Long
  ) extends LotTopologyEvent

  /** Row 17 (`lot.LotJoined.v1`). */
  final case class LotJoined(
      sourceBranchIds: Vector[BranchId],
      targetBranchId: BranchId,
      conservedItems: Long,
      conservedAmountMinor: Long,
      closesLotTerminal: Boolean,
      joinedAtMillis: Long
  ) extends LotTopologyEvent

  /** Row 18 (`lot.LotJoinWaitRecorded.v1`). */
  final case class LotJoinWaitRecorded(
      forkId: ForkId,
      waitingBranchIds: Vector[BranchId],
      enteredWaitAtMillis: Long
  ) extends LotTopologyEvent

  /** Row 19 (`lot.LotReworkLooped.v1`). */
  final case class LotReworkLooped(
      fromNodeId: NodeId,
      toNodeId: NodeId,
      attemptNo: Int,
      itemCount: Long,
      amountMinor: Long,
      occurredAtMillis: Long
  ) extends LotTopologyEvent
}

/** Pure immutable event-sourced state of `LotEntity`.
  * Transient fields (`decisionPending`, `decisionTimerActive`, `tokenFresh`) live strictly in
  * `LotEntity` runtime memory and are reset on recovery (`R-12`).
  */
final case class LotState(
    originalLotId: OriginalLotId,
    lotId: LotId,
    workOrderId: WorkOrderId,
    lotPhase: LotPhase = LotPhase.Uninitialized,
    totalItems: Long = 0L,
    totalAmountMinor: Long = 0L,
    completedItems: Long = 0L,
    completedAmountMinor: Long = 0L,
    failedItems: Long = 0L,
    failedAmountMinor: Long = 0L,
    uncertainItems: Long = 0L,
    uncertainAmountMinor: Long = 0L,
    inFlightBatches: Map[ProcessBatchId, LotInFlightBatch] = Map.empty,
    activeExecutionTokenIds: Set[ExecutionTokenId] = Set.empty,
    token: Option[FencingToken] = None,
    awaitingToken: Boolean = false,
    activeHolds: Map[HoldId, LotHoldEntry] = Map.empty,
    pendingDispatches: Map[HoldId, LotPendingDispatch] = Map.empty,
    historySummary: HistorySummary = HistorySummary(Map.empty),
    settledFeedbackIds: Vector[FeedbackId] = Vector.empty,
    idempotencyWindowSize: Int = 1024,
    envelopeMaxBytes: Long = EnvelopeBudget.DefaultMaxBytes,
    decisionTimedOut: Boolean = false,
    stepToNextOutcomeArmed: Boolean = false,
    activeBranchCount: Long = 0L,
    waitingJoinCount: Long = 0L,
    updatedAtMillis: Long = 0L
) {
  import LotEvent._

  def activeHoldsCount: Long = activeHolds.size.toLong

  def breakpointHoldsCount: Long = activeHolds.values.count(_.isBreakpoint).toLong

  def businessHoldsCount: Long = activeHoldsCount - breakpointHoldsCount

  def holdKind: String =
    if (activeHoldsCount == 0L) "None"
    else if (breakpointHoldsCount == 0L) "Business"
    else if (breakpointHoldsCount == activeHoldsCount) "Breakpoint"
    else "Both"

  def inFlightItems: Long =
    inFlightBatches.values.foldLeft(0L)(_ + _.itemCount)

  def inFlightAmountMinor: Long =
    inFlightBatches.values.foldLeft(0L)(_ + _.amountMinor)

  def pendingBreakpointItems: Long =
    pendingDispatches.values.filter(_.countsTowardConservation).foldLeft(0L)(_ + _.itemCount)

  def pendingBreakpointAmountMinor: Long =
    pendingDispatches.values.filter(_.countsTowardConservation).foldLeft(0L)(_ + _.amountMinor)

  def accountedItems: Long =
    completedItems + failedItems + uncertainItems + inFlightItems + pendingBreakpointItems

  def accountedAmountMinor: Long =
    completedAmountMinor + failedAmountMinor + uncertainAmountMinor + inFlightAmountMinor + pendingBreakpointAmountMinor

  def hasUncertainItems: Boolean = uncertainItems > 0L

  def waitingJoinZero: Boolean = waitingJoinCount == 0L

  def activeBranchLe1: Boolean = activeBranchCount <= 1L

  def allItemsSettled: Boolean =
    lotPhase != LotPhase.Uninitialized &&
      inFlightItems == 0L &&
      inFlightAmountMinor == 0L &&
      pendingBreakpointItems == 0L &&
      pendingBreakpointAmountMinor == 0L &&
      uncertainItems == 0L &&
      uncertainAmountMinor == 0L &&
      (completedItems + failedItems == totalItems) &&
      (completedAmountMinor + failedAmountMinor == totalAmountMinor)

  def historyVisitCount: Long =
    historySummary.entries.values.foldLeft(0L)(_ + _.visitCount.toLong)

  def tokenGen: Long =
    token.map(_.generations.lot).getOrElse(0L)

  def isTokenUnexpired(now: Instant): Boolean =
    token.exists(t => t.expiresAt.isAfter(now))

  def hasInFlightDecisionBatch: Boolean =
    inFlightBatches.values.exists(_.isDecisionPoint)

  def earliestDecisionBatchDispatchedAtMillis: Option[Long] =
    inFlightBatches.values.filter(_.isDecisionPoint).map(_.dispatchedAtMillis).reduceOption((a: Long, b: Long) => math.min(a, b))

  def estimatedEnvelopeBytes: Long =
    256L +
      inFlightBatches.size.toLong * 128L +
      activeHolds.size.toLong * 128L +
      pendingDispatches.size.toLong * 192L +
      historySummary.entries.size.toLong * 96L +
      settledFeedbackIds.size.toLong * 48L

  def toView(
      decisionPending: Boolean,
      decisionTimerActive: Boolean,
      tokenFresh: Boolean
  ): LotView =
    LotView(
      originalLotId = originalLotId,
      lotId = lotId,
      workOrderId = workOrderId,
      lotPhase = lotPhase.name,
      holdKind = holdKind,
      decisionPending = decisionPending,
      decisionTimerActive = decisionTimerActive,
      decisionTimedOut = decisionTimedOut,
      stepToNextOutcomeArmed = stepToNextOutcomeArmed,
      allItemsSettled = allItemsSettled,
      hasUncertainItems = hasUncertainItems,
      totalItems = totalItems,
      totalAmountMinor = totalAmountMinor,
      completedItems = completedItems,
      completedAmountMinor = completedAmountMinor,
      failedItems = failedItems,
      failedAmountMinor = failedAmountMinor,
      uncertainItems = uncertainItems,
      uncertainAmountMinor = uncertainAmountMinor,
      inFlightItems = inFlightItems,
      inFlightAmountMinor = inFlightAmountMinor,
      pendingBreakpointItems = pendingBreakpointItems,
      pendingBreakpointAmountMinor = pendingBreakpointAmountMinor,
      activeHoldsCount = activeHoldsCount,
      breakpointHoldsCount = breakpointHoldsCount,
      awaitingToken = awaitingToken,
      tokenFresh = tokenFresh,
      historyVisitCount = historyVisitCount,
      tokenGen = tokenGen,
      activeBranchCount = activeBranchCount,
      waitingJoinCount = waitingJoinCount,
      updatedAtMillis = updatedAtMillis
    )

  def applyEvent(event: LotEvent): LotState = event match {
    case e: LotFlowEvent     => applyFlowEvent(e)
    case e: LotControlEvent  => applyControlEvent(e)
    case e: LotTopologyEvent => applyTopologyEvent(e)
  }

  private def applyFlowEvent(event: LotFlowEvent): LotState = event match {
    case e: LotInitialized         => applyInitialized(e)
    case e: ProcessBatchDispatched => applyBatchDispatched(e)
    case e: FeedbackSettled        => applyFeedbackSettled(e)
    case e: LotHeld                => applyLotHeld(e)
    case e: LotHoldReleased        => applyLotHoldReleased(e)
  }

  private def applyControlEvent(event: LotControlEvent): LotState = event match {
    case e: BreakpointDispatchParked     => applyBreakpointParked(e)
    case e: BreakpointDispatchReleased   => applyBreakpointReleased(e)
    case e: BreakpointDispositionApplied => applyBreakpointDisposition(e)
    case e: LotTokenAwaitingMarked       => copy(awaitingToken = true, updatedAtMillis = e.markedAtMillis)
    case e: LotTokenUpdated              => applyTokenUpdated(e)
  }

  private def applyTopologyEvent(event: LotTopologyEvent): LotState = event match {
    case e: LotSplit            => copy(activeBranchCount = activeBranchCount + e.addedBranches, updatedAtMillis = e.occurredAtMillis)
    case e: LotJoinWaitRecorded => copy(waitingJoinCount = waitingJoinCount + 1L, updatedAtMillis = e.enteredWaitAtMillis)
    case e: LotJoined           => applyLotJoined(e)
    case e: LotReworkLooped     => copy(updatedAtMillis = e.occurredAtMillis)
  }

  private def applyInitialized(ev: LotInitialized): LotState =
    LotState(
      originalLotId = ev.originalLotId,
      lotId = ev.lotId,
      workOrderId = ev.workOrderId,
      lotPhase = LotPhase.Active,
      totalItems = ev.totalItems,
      totalAmountMinor = ev.totalAmountMinor,
      completedItems = 0L,
      completedAmountMinor = 0L,
      failedItems = 0L,
      failedAmountMinor = 0L,
      uncertainItems = 0L,
      uncertainAmountMinor = 0L,
      inFlightBatches = Map.empty,
      activeExecutionTokenIds = Set(ev.rootExecutionTokenId),
      token = Some(ev.token),
      awaitingToken = false,
      activeHolds = Map.empty,
      pendingDispatches = Map.empty,
      historySummary = HistorySummary(Map.empty),
      settledFeedbackIds = Vector.empty,
      idempotencyWindowSize = ev.idempotencyWindowSize,
      envelopeMaxBytes = ev.envelopeMaxBytes,
      decisionTimedOut = false,
      stepToNextOutcomeArmed = false,
      activeBranchCount = 1L,
      waitingJoinCount = 0L,
      updatedAtMillis = ev.initializedAtMillis
    )

  private def applyBatchDispatched(ev: ProcessBatchDispatched): LotState = {
    val nextBatches =
      if (ev.countsTowardConservation) {
        inFlightBatches.updated(
          ev.processBatchId,
          LotInFlightBatch(
            processBatchId = ev.processBatchId,
            nodeId = ev.nodeId,
            executionTokenId = ev.executionTokenId,
            itemCount = ev.itemCount,
            amountMinor = ev.amountMinor,
            isDecisionPoint = ev.isDecisionPoint,
            dispatchedAtMillis = ev.dispatchedAtMillis
          )
        )
      } else {
        inFlightBatches
      }
    copy(
      inFlightBatches = nextBatches,
      activeExecutionTokenIds = activeExecutionTokenIds + ev.executionTokenId,
      decisionTimedOut = false,
      updatedAtMillis = ev.dispatchedAtMillis
    )
  }

  private def applyFeedbackSettled(ev: FeedbackSettled): LotState = {
    val nextInFlight = ev.processBatchId.fold(inFlightBatches)(inFlightBatches.removed)
    val (nextCompItems, nextCompAmt, nextFailItems, nextFailAmt, nextUncItems, nextUncAmt) =
      computeFeedbackTotals(ev)

    // C-09: manual disposition NEVER fabricates physical HistorySummary visits.
    val nextHistory =
      if (ev.fromManualDisposition) historySummary
      else updateHistorySummary(ev.nodeId, ev.settlementClass, ev.itemCount, ev.settledAtMillis)

    val nextSettledIds =
      if (ev.fromManualDisposition || ev.feedbackId.value.isEmpty) settledFeedbackIds
      else appendIdempotencyId(settledFeedbackIds, ev.feedbackId, idempotencyWindowSize)

    val nextDecisionTimedOut = if (ev.clearsDecisionTracking) false else decisionTimedOut

    val updated = copy(
      completedItems = nextCompItems,
      completedAmountMinor = nextCompAmt,
      failedItems = nextFailItems,
      failedAmountMinor = nextFailAmt,
      uncertainItems = nextUncItems,
      uncertainAmountMinor = nextUncAmt,
      inFlightBatches = nextInFlight,
      historySummary = nextHistory,
      settledFeedbackIds = nextSettledIds,
      decisionTimedOut = nextDecisionTimedOut,
      updatedAtMillis = ev.settledAtMillis
    )
    if (ev.closesLotTerminal) updated.closeTerminal(ev.settledAtMillis) else updated
  }

  private def computeFeedbackTotals(ev: FeedbackSettled): (Long, Long, Long, Long, Long, Long) =
    if (ev.fromManualDisposition) computeManualDispositionTotals(ev)
    else if (!ev.isTerminalSettlement) {
      // Non-terminal hop: physical HistorySummary records real itemCount & settlementClass,
      // while conservation shifts from inFlight to the next hop or pendingDispatches.
      (completedItems, completedAmountMinor, failedItems, failedAmountMinor, uncertainItems, uncertainAmountMinor)
    } else computeTerminalFeedbackTotals(ev)

  private def computeManualDispositionTotals(ev: FeedbackSettled): (Long, Long, Long, Long, Long, Long) = {
    val remUncItems = uncertainItems - ev.itemCount
    val remUncAmt   = uncertainAmountMinor - ev.amountMinor
    ev.settlementClass match {
      case SettlementClass.Succeeded =>
        (completedItems + ev.itemCount, completedAmountMinor + ev.amountMinor, failedItems, failedAmountMinor, remUncItems, remUncAmt)
      case SettlementClass.Failed =>
        (completedItems, completedAmountMinor, failedItems + ev.itemCount, failedAmountMinor + ev.amountMinor, remUncItems, remUncAmt)
      case SettlementClass.Uncertain =>
        (completedItems, completedAmountMinor, failedItems, failedAmountMinor, remUncItems, remUncAmt)
    }
  }

  private def computeTerminalFeedbackTotals(ev: FeedbackSettled): (Long, Long, Long, Long, Long, Long) =
    ev.settlementClass match {
      case SettlementClass.Succeeded =>
        (completedItems + ev.itemCount, completedAmountMinor + ev.amountMinor, failedItems, failedAmountMinor, uncertainItems, uncertainAmountMinor)
      case SettlementClass.Failed =>
        (completedItems, completedAmountMinor, failedItems + ev.itemCount, failedAmountMinor + ev.amountMinor, uncertainItems, uncertainAmountMinor)
      case SettlementClass.Uncertain =>
        (completedItems, completedAmountMinor, failedItems, failedAmountMinor, uncertainItems + ev.itemCount, uncertainAmountMinor + ev.amountMinor)
    }

  private def applyLotHeld(ev: LotHeld): LotState =
    copy(
      activeHolds = activeHolds.updated(ev.hold.holdId, ev.hold),
      decisionTimedOut = if (ev.marksDecisionTimedOut) true else decisionTimedOut,
      updatedAtMillis = ev.heldAtMillis
    )

  private def applyLotHoldReleased(ev: LotHoldReleased): LotState = {
    val nextHolds    = activeHolds.removed(ev.holdId)
    val remainingBiz = nextHolds.values.count(!_.isBreakpoint)
    val nextDecisionTimedOut =
      if (!ev.isBreakpointRelease && remainingBiz == 0) false else decisionTimedOut
    val nextStepArmed =
      if (ev.armStepToNextOutcome) true else stepToNextOutcomeArmed
    val updated = copy(
      activeHolds = nextHolds,
      decisionTimedOut = nextDecisionTimedOut,
      stepToNextOutcomeArmed = nextStepArmed,
      updatedAtMillis = ev.releasedAtMillis
    )
    if (ev.closesLotTerminal) updated.closeTerminal(ev.releasedAtMillis) else updated
  }

  private def applyBreakpointParked(ev: BreakpointDispatchParked): LotState = {
    val mergedHolds = ev.breakpointHolds.foldLeft(activeHolds)((acc, h) => acc.updated(h.holdId, h))
    val nextPending = pendingDispatches.updated(ev.pending.primaryHoldId, ev.pending)
    val (nextUncItems, nextUncAmt) =
      if (ev.fromUncertainRework) {
        (uncertainItems - ev.pending.itemCount, uncertainAmountMinor - ev.pending.amountMinor)
      } else {
        (uncertainItems, uncertainAmountMinor)
      }
    copy(
      activeHolds = mergedHolds,
      pendingDispatches = nextPending,
      uncertainItems = nextUncItems,
      uncertainAmountMinor = nextUncAmt,
      stepToNextOutcomeArmed = if (ev.disarmsStepToNextOutcome) false else stepToNextOutcomeArmed,
      updatedAtMillis = ev.parkedAtMillis
    )
  }

  private def applyBreakpointReleased(ev: BreakpointDispatchReleased): LotState = {
    val nextPending = ev.releasedPrimaryHoldIds.foldLeft(pendingDispatches)((acc, hid) => acc.removed(hid))
    copy(
      pendingDispatches = nextPending,
      updatedAtMillis = ev.releasedAtMillis
    )
  }

  private def applyBreakpointDisposition(ev: BreakpointDispositionApplied): LotState = {
    val nextHolds = ev.clearedHoldIds.foldLeft(activeHolds)((acc, hid) => acc.removed(hid))
    val (nextPending, nextFailItems, nextFailAmt) =
      if (ev.isTerminalOutcome) {
        val pruned = pendingDispatches.removed(ev.holdId)
        if (ev.countsTowardConservation) {
          (pruned, failedItems + ev.itemCount, failedAmountMinor + ev.amountMinor)
        } else {
          // C-11: Fork side-branch terminal disposition NEVER double-adds to primary conservation counters.
          (pruned, failedItems, failedAmountMinor)
        }
      } else {
        // Non-terminal hop: if runnable, follow-up ProcessBatchDispatched or BreakpointDispatchReleased handles it;
        // if deferred (!isRunnable), keep entry parked with cleared hold IDs stripped and operator targetNodeId applied (C-10).
        val updatedPending = pendingDispatches.get(ev.holdId) match {
          case Some(pd) =>
            val nextPd = pd.copy(
              targetNode = ev.targetNodeId.getOrElse(pd.targetNode),
              associatedHoldIds = pd.associatedHoldIds -- ev.clearedHoldIds
            )
            pendingDispatches.updated(ev.holdId, nextPd)
          case None =>
            pendingDispatches
        }
        (updatedPending, failedItems, failedAmountMinor)
      }
    val updated = copy(
      activeHolds = nextHolds,
      pendingDispatches = nextPending,
      failedItems = nextFailItems,
      failedAmountMinor = nextFailAmt,
      updatedAtMillis = ev.appliedAtMillis
    )
    if (ev.closesLotTerminal) updated.closeTerminal(ev.appliedAtMillis) else updated
  }

  private def applyTokenUpdated(ev: LotTokenUpdated): LotState = {
    val updated = copy(
      token = Some(ev.token),
      awaitingToken = false,
      updatedAtMillis = ev.updatedAtMillis
    )
    if (ev.closesLotTerminal) updated.closeTerminal(ev.updatedAtMillis) else updated
  }

  private def applyLotJoined(ev: LotJoined): LotState =
    if (ev.closesLotTerminal) {
      closeTerminal(ev.joinedAtMillis)
    } else {
      copy(
        activeBranchCount = 1L,
        waitingJoinCount = 0L,
        updatedAtMillis = ev.joinedAtMillis
      )
    }

  private def closeTerminal(atMillis: Long): LotState = {
    require(pendingDispatches.isEmpty, "Cannot close lot terminal while pendingDispatches is non-empty")
    copy(
      lotPhase = LotPhase.Terminal,
      activeHolds = Map.empty,
      pendingDispatches = Map.empty,
      activeBranchCount = 0L,
      waitingJoinCount = 0L,
      stepToNextOutcomeArmed = false,
      decisionTimedOut = false,
      updatedAtMillis = atMillis
    )
  }

  private def updateHistorySummary(
      nodeId: NodeId,
      settlementClass: SettlementClass,
      itemCount: Long,
      atMillis: Long
  ): HistorySummary = {
    val (category, addSucc, addFail, addUnc) = settlementHistoryDelta(settlementClass, itemCount)
    val updatedNode = historySummary.entries.get(nodeId) match {
      case None =>
        NodeSummary(
          visitCount = 1,
          lastCategory = category,
          totalSucceeded = addSucc,
          totalFailed = addFail,
          totalUncertain = addUnc,
          firstEnteredAtMillis = atMillis,
          lastExitedAtMillis = atMillis
        )
      case Some(prev) =>
        prev.copy(
          visitCount = prev.visitCount + 1,
          lastCategory = category,
          totalSucceeded = prev.totalSucceeded + addSucc,
          totalFailed = prev.totalFailed + addFail,
          totalUncertain = prev.totalUncertain + addUnc,
          lastExitedAtMillis = atMillis
        )
    }
    HistorySummary(historySummary.entries.updated(nodeId, updatedNode))
  }

  private def settlementHistoryDelta(
      settlementClass: SettlementClass,
      itemCount: Long
  ): (OutcomeCategory, Long, Long, Long) = settlementClass match {
    case SettlementClass.Succeeded => (OutcomeCategory.Succeeded, itemCount, 0L, 0L)
    case SettlementClass.Failed    => (OutcomeCategory.Failed, 0L, itemCount, 0L)
    case SettlementClass.Uncertain => (OutcomeCategory.Uncertain, 0L, 0L, itemCount)
  }

  private def appendIdempotencyId(
      window: Vector[FeedbackId],
      id: FeedbackId,
      maxSize: Int
  ): Vector[FeedbackId] =
    if (window.contains(id)) window
    else {
      val appended = window :+ id
      if (appended.size > maxSize) appended.drop(appended.size - maxSize) else appended
    }
}

object LotState {
  def empty(
      originalLotId: OriginalLotId,
      lotId: LotId,
      workOrderId: WorkOrderId,
      settings: LotSettings
  ): LotState =
    LotState(
      originalLotId = originalLotId,
      lotId = lotId,
      workOrderId = workOrderId,
      idempotencyWindowSize = settings.idempotencyWindowSize,
      envelopeMaxBytes = settings.envelopeBudget.maxBytes
    )
}

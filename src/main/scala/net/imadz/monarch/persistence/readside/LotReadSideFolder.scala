package net.imadz.monarch.persistence.readside

import net.imadz.monarch.domain._
import net.imadz.monarch.persistence.lot.{LotControlEvent, LotEvent, LotFlowEvent, LotTopologyEvent}

/** Pure typed folder consuming canonical `LotEvent` (Protobuf-persisted, 14 variants) directly (`R-21` / `R-22`). */
private[readside] object LotReadSideFolder {

  def fold(
      state: ReadSideProjectionState,
      env: ProjectionEnvelope,
      workOrderId: WorkOrderId,
      originalLotId: OriginalLotId,
      event: LotEvent
  ): ReadSideProjectionState = event match {
    case e: LotFlowEvent => foldFlow(state, env, originalLotId, e)
    case e: LotControlEvent => foldControl(state, env, originalLotId, e)
    case e: LotTopologyEvent => LotTopologyReadSideFolder.fold(state, env, workOrderId, originalLotId, e)
  }

  private def foldFlow(
      state: ReadSideProjectionState,
      env: ProjectionEnvelope,
      origId: OriginalLotId,
      event: LotFlowEvent
  ): ReadSideProjectionState = event match {
    case ev: LotEvent.LotInitialized => foldInitialized(state, env, ev)
    case ev: LotEvent.ProcessBatchDispatched => foldProcessBatchDispatched(state, env, origId, ev)
    case ev: LotEvent.FeedbackSettled => foldFeedbackSettled(state, env, origId, ev)
    case ev: LotEvent.LotHeld => foldHeld(state, env, origId, ev)
    case ev: LotEvent.LotHoldReleased => foldHoldReleased(state, env, origId, ev)
  }

  private def foldControl(
      state: ReadSideProjectionState,
      env: ProjectionEnvelope,
      origId: OriginalLotId,
      event: LotControlEvent
  ): ReadSideProjectionState = event match {
    case ev: LotEvent.BreakpointDispatchParked => foldBreakpointParked(state, env, origId, ev)
    case ev: LotEvent.BreakpointDispatchReleased => foldBreakpointReleased(state, env, origId, ev)
    case ev: LotEvent.BreakpointDispositionApplied => foldBreakpointDisposition(state, env, origId, ev)
    case _: LotEvent.LotTokenAwaitingMarked => foldTokenAwaiting(state, env, origId)
    case ev: LotEvent.LotTokenUpdated => foldTokenUpdated(state, env, origId, ev)
  }

  private def foldInitialized(
      state: ReadSideProjectionState,
      env: ProjectionEnvelope,
      ev: LotEvent.LotInitialized
  ): ReadSideProjectionState = {
    val origId = ev.originalLotId
    if (state.lots.contains(origId) || state.invariantWitness.terminalLotIds.contains(origId.value)) {
      state.copy(invariantWitness = state.invariantWitness.copy(activationOrTombstoneBroken = true))
    } else {
      val rootBranchId = LotBranchReadSideHelper.syntheticRootBranchId(origId)
      val lotView = LotView(
        workOrderId = ev.workOrderId,
        originalLotId = origId,
        lotId = ev.lotId,
        lotPhase = ReadSideConstants.PhaseActive,
        totalItems = ev.totalItems,
        totalAmountMinor = ev.totalAmountMinor,
        completedItems = 0L,
        failedItems = 0L,
        uncertainItems = 0L,
        inFlightItems = 0L,
        pendingBreakpointItems = 0L,
        completedAmountMinor = 0L,
        failedAmountMinor = 0L,
        uncertainAmountMinor = 0L,
        inFlightAmountMinor = 0L,
        pendingBreakpointAmountMinor = 0L,
        awaitingToken = false,
        activeHolds = Vector.empty,
        activeNodes = Set(ev.entryNodeId),
        activeProcessBatches = Vector.empty,
        pendingBreakpoints = Vector.empty,
        historySummary = Map.empty,
        updatedAtMillis = env.occurredAtMillis,
        lastGlobalSeq = env.globalSeq
      )
      val rootBranch = BranchView(
        workOrderId = ev.workOrderId,
        originalLotId = origId,
        branchId = rootBranchId,
        executionTokenId = ev.rootExecutionTokenId,
        parentBranchId = None,
        forkId = None,
        currentNodeId = ev.entryNodeId,
        status = ReadSideConstants.BranchStatusActive,
        itemCount = ev.totalItems,
        amountMinor = ev.totalAmountMinor,
        countsTowardConservation = true,
        updatedAtMillis = env.occurredAtMillis
      )
      state.copy(
        lots = state.lots.updated(origId, lotView),
        branches = state.branches.updated(rootBranchId, rootBranch)
      )
    }
  }

  private def foldProcessBatchDispatched(
      state: ReadSideProjectionState,
      env: ProjectionEnvelope,
      origId: OriginalLotId,
      ev: LotEvent.ProcessBatchDispatched
  ): ReadSideProjectionState =
    state.lots.get(origId) match {
      case None => state
      case Some(lot) =>
        val row = ProcessBatchRow(
          ev.processBatchId,
          ev.nodeId,
          None,
          ev.itemCount,
          ev.amountMinor,
          ev.executionTokenId,
          ev.isDecisionPoint,
          ev.countsTowardConservation
        )
        val nextBatches = if (ev.itemCount > 0L) lot.activeProcessBatches :+ row else lot.activeProcessBatches
        val updatedLot = lot.copy(
          inFlightItems = if (ev.countsTowardConservation) lot.inFlightItems + ev.itemCount else lot.inFlightItems,
          inFlightAmountMinor =
            if (ev.countsTowardConservation) lot.inFlightAmountMinor + ev.amountMinor else lot.inFlightAmountMinor,
          activeNodes = lot.activeNodes + ev.nodeId,
          activeProcessBatches = nextBatches,
          historySummary = recordNodeEntry(lot.historySummary, ev.nodeId, env.occurredAtMillis),
          updatedAtMillis = env.occurredAtMillis,
          lastGlobalSeq = env.globalSeq
        )
        val witness = AreaReadSideFolder.recordPbLotIdWitness(
          state.invariantWitness,
          ev.processBatchId,
          lot.lotId.value,
          extraBreach = ev.itemCount <= 0L
        )
        state.copy(
          lots = state.lots.updated(origId, updatedLot),
          sideBranchCount = if (!ev.countsTowardConservation) state.sideBranchCount + 1L else state.sideBranchCount,
          invariantWitness = witness
        )
    }

  private def recordNodeEntry(
      history: Map[NodeId, NodeSummaryDto],
      nodeId: NodeId,
      atMillis: Long
  ): Map[NodeId, NodeSummaryDto] =
    history.get(nodeId) match {
      case None =>
        history.updated(nodeId, NodeSummaryDto(nodeId, 0L, 0L, 0L, 0L, atMillis, atMillis))
      case Some(existing) =>
        history.updated(nodeId, existing.copy(firstEnteredAtMillis = math.min(existing.firstEnteredAtMillis, atMillis)))
    }

  private def foldFeedbackSettled(
      state: ReadSideProjectionState,
      env: ProjectionEnvelope,
      origId: OriginalLotId,
      ev: LotEvent.FeedbackSettled
  ): ReadSideProjectionState =
    state.lots.get(origId) match {
      case None => state
      case Some(lot) =>
        val matchedRow = ev.processBatchId.flatMap(id => lot.activeProcessBatches.find(_.processBatchId == id))
        val counts =
          if (ev.fromManualDisposition) true
          else matchedRow match { case Some(r) => r.countsTowardConservation; case None => false }
        val fromInFlight = !ev.fromManualDisposition
        val filteredPbs =
          if (ev.fromManualDisposition) lot.activeProcessBatches
          else
            ev.processBatchId match {
              case Some(id) => lot.activeProcessBatches.filterNot(_.processBatchId == id)
              case None => lot.activeProcessBatches
            }
        val nextBatches = LotBranchReadSideHelper.retireSideBranchesOnTerminal(filteredPbs, ev.closesLotTerminal)
        val nextHistory =
          if (ev.fromManualDisposition) lot.historySummary
          else updateNodeSummary(lot.historySummary, ev.nodeId, ev.settlementClass, ev.itemCount, env.occurredAtMillis)
        val i7Breach = detectI7Breach(lot, matchedRow, ev)
        val updatedLot = applySettlementCounters(
          lot.copy(
            activeProcessBatches = nextBatches,
            historySummary = nextHistory,
            lotPhase = if (ev.closesLotTerminal) ReadSideConstants.PhaseTerminal else lot.lotPhase,
            updatedAtMillis = env.occurredAtMillis,
            lastGlobalSeq = env.globalSeq
          ),
          ev.settlementClass,
          ev.itemCount,
          ev.amountMinor,
          counts,
          ev.isTerminalSettlement,
          fromInFlight
        )
        val nextBranches = LotBranchReadSideHelper.updateBranchOnSettlement(
          state.branches,
          origId,
          ev.settlementClass,
          ev.itemCount,
          ev.amountMinor,
          ev.fromManualDisposition || ev.isTerminalSettlement,
          counts,
          env.occurredAtMillis,
          env.globalSeq
        )
        val nextTerminalLots =
          if (ev.closesLotTerminal) state.invariantWitness.terminalLotIds + origId.value
          else state.invariantWitness.terminalLotIds
        state.copy(
          lots = state.lots.updated(origId, updatedLot),
          branches = nextBranches,
          invariantWitness = state.invariantWitness.copy(
            decisionPointDefaultSucceeded = state.invariantWitness.decisionPointDefaultSucceeded || i7Breach,
            terminalLotIds = nextTerminalLots
          )
        )
    }

  private def detectI7Breach(
      lot: LotView,
      matchedRow: Option[ProcessBatchRow],
      ev: LotEvent.FeedbackSettled
  ): Boolean = {
    val isTimeoutHold = lot.activeHolds.exists(h =>
      h.reasonCode == ReadSideConstants.DecisionTimeoutReasonCode ||
        h.reasonCode == ReadSideConstants.DecisionPointTimeoutReasonCode
    )
    val isDecisionBatch = matchedRow match { case Some(r) => r.isDecisionPoint; case None => false }
    val hasExplicitFeedbackId = ev.feedbackId.value.trim.nonEmpty
    !ev.fromManualDisposition &&
    ev.settlementClass == SettlementClass.Succeeded &&
    !hasExplicitFeedbackId &&
    (isDecisionBatch || isTimeoutHold)
  }

  private def updateNodeSummary(
      history: Map[NodeId, NodeSummaryDto],
      nodeId: NodeId,
      cls: SettlementClass,
      items: Long,
      atMillis: Long
  ): Map[NodeId, NodeSummaryDto] = {
    val base = history.get(nodeId) match {
      case Some(existing) => existing
      case None => NodeSummaryDto(nodeId, 0L, 0L, 0L, 0L, atMillis, atMillis)
    }
    val updated = cls match {
      case SettlementClass.Succeeded =>
        base.copy(
          visitCount = base.visitCount + 1L,
          totalSucceededItems = base.totalSucceededItems + items,
          lastExitedAtMillis = atMillis
        )
      case SettlementClass.Failed =>
        base.copy(
          visitCount = base.visitCount + 1L,
          totalFailedItems = base.totalFailedItems + items,
          lastExitedAtMillis = atMillis
        )
      case SettlementClass.Uncertain =>
        base.copy(
          visitCount = base.visitCount + 1L,
          totalUncertainItems = base.totalUncertainItems + items,
          lastExitedAtMillis = atMillis
        )
    }
    history.updated(nodeId, updated)
  }

  private def applySettlementCounters(
      lot: LotView,
      cls: SettlementClass,
      items: Long,
      amount: Long,
      counts: Boolean,
      isTerminalSettle: Boolean,
      fromInFlight: Boolean
  ): LotView =
    if (!counts) lot
    else {
      val debited =
        if (fromInFlight)
          lot.copy(inFlightItems = lot.inFlightItems - items, inFlightAmountMinor = lot.inFlightAmountMinor - amount)
        else
          lot.copy(
            uncertainItems = lot.uncertainItems - items,
            uncertainAmountMinor = lot.uncertainAmountMinor - amount
          )
      if (fromInFlight && !isTerminalSettle) debited
      else
        cls match {
          case SettlementClass.Succeeded =>
            debited.copy(
              completedItems = debited.completedItems + items,
              completedAmountMinor = debited.completedAmountMinor + amount
            )
          case SettlementClass.Failed =>
            debited.copy(
              failedItems = debited.failedItems + items,
              failedAmountMinor = debited.failedAmountMinor + amount
            )
          case SettlementClass.Uncertain if fromInFlight =>
            debited.copy(
              uncertainItems = debited.uncertainItems + items,
              uncertainAmountMinor = debited.uncertainAmountMinor + amount
            )
          case SettlementClass.Uncertain =>
            debited
        }
    }

  private def foldHeld(
      state: ReadSideProjectionState,
      env: ProjectionEnvelope,
      origId: OriginalLotId,
      ev: LotEvent.LotHeld
  ): ReadSideProjectionState =
    state.lots.get(origId) match {
      case None => state
      case Some(lot) =>
        val hold = HoldSummaryDto(
          ev.hold.holdId,
          ev.hold.reasonCode.value,
          ev.hold.attribution.judgeId.value,
          ev.hold.attribution.ruleVersion.value,
          ev.hold.isBreakpoint,
          ev.hold.createdAtMillis
        )
        state.copy(lots =
          state.lots.updated(
            origId,
            lot.copy(
              activeHolds = lot.activeHolds :+ hold,
              updatedAtMillis = env.occurredAtMillis,
              lastGlobalSeq = env.globalSeq
            )
          )
        )
    }

  private def foldHoldReleased(
      state: ReadSideProjectionState,
      env: ProjectionEnvelope,
      origId: OriginalLotId,
      ev: LotEvent.LotHoldReleased
  ): ReadSideProjectionState =
    state.lots.get(origId) match {
      case None => state
      case Some(lot) =>
        val violatedI6 = lot.activeHolds.find(_.holdId == ev.holdId) match {
          case Some(h) => ev.isBreakpointRelease && !h.isBreakpoint
          case None => false
        }
        val updatedLot = lot.copy(
          activeHolds = lot.activeHolds.filterNot(_.holdId == ev.holdId),
          activeProcessBatches =
            LotBranchReadSideHelper.retireSideBranchesOnTerminal(lot.activeProcessBatches, ev.closesLotTerminal),
          lotPhase = if (ev.closesLotTerminal) ReadSideConstants.PhaseTerminal else lot.lotPhase,
          updatedAtMillis = env.occurredAtMillis,
          lastGlobalSeq = env.globalSeq
        )
        val nextTerminalLots =
          if (ev.closesLotTerminal) state.invariantWitness.terminalLotIds + origId.value
          else state.invariantWitness.terminalLotIds
        state.copy(
          lots = state.lots.updated(origId, updatedLot),
          invariantWitness = state.invariantWitness.copy(
            multiHoldOrthogonalityBroken = state.invariantWitness.multiHoldOrthogonalityBroken || violatedI6,
            terminalLotIds = nextTerminalLots
          )
        )
    }

  private def foldBreakpointParked(
      state: ReadSideProjectionState,
      env: ProjectionEnvelope,
      origId: OriginalLotId,
      ev: LotEvent.BreakpointDispatchParked
  ): ReadSideProjectionState =
    state.lots.get(origId) match {
      case None => state
      case Some(lot) =>
        val p = ev.pending
        val row = PendingBreakpointRow(
          p.primaryHoldId,
          p.associatedHoldIds.toVector.sortBy(_.value),
          p.ruleIds.map(_.value),
          p.sourceNode,
          p.targetNode,
          p.itemCount,
          p.amountMinor,
          p.countsTowardConservation,
          p.parkedAtMillis,
          ReadSideConstants.EscalationNormal
        )
        val existingIds = lot.activeHolds.map(_.holdId).toSet
        val freshHolds = ev.breakpointHolds
          .filterNot(h => existingIds.contains(h.holdId))
          .map(h =>
            HoldSummaryDto(
              h.holdId,
              h.reasonCode.value,
              h.attribution.judgeId.value,
              h.attribution.ruleVersion.value,
              h.isBreakpoint,
              h.createdAtMillis
            )
          )
        val deductUncertain = p.countsTowardConservation && ev.fromUncertainRework
        val updatedLot = lot.copy(
          uncertainItems = if (deductUncertain) lot.uncertainItems - p.itemCount else lot.uncertainItems,
          uncertainAmountMinor =
            if (deductUncertain) lot.uncertainAmountMinor - p.amountMinor else lot.uncertainAmountMinor,
          pendingBreakpointItems =
            if (p.countsTowardConservation) lot.pendingBreakpointItems + p.itemCount else lot.pendingBreakpointItems,
          pendingBreakpointAmountMinor =
            if (p.countsTowardConservation) lot.pendingBreakpointAmountMinor + p.amountMinor
            else lot.pendingBreakpointAmountMinor,
          activeHolds = lot.activeHolds ++ freshHolds,
          pendingBreakpoints = lot.pendingBreakpoints :+ row,
          updatedAtMillis = env.occurredAtMillis,
          lastGlobalSeq = env.globalSeq
        )
        state.copy(
          lots = state.lots.updated(origId, updatedLot),
          sideBranchCount = if (!p.countsTowardConservation) state.sideBranchCount + 1L else state.sideBranchCount
        )
    }

  private def foldBreakpointReleased(
      state: ReadSideProjectionState,
      env: ProjectionEnvelope,
      origId: OriginalLotId,
      ev: LotEvent.BreakpointDispatchReleased
  ): ReadSideProjectionState =
    state.lots.get(origId) match {
      case None => state
      case Some(lot) =>
        val releasedSet = ev.releasedPrimaryHoldIds.toSet
        val updatedLot = lot.copy(
          pendingBreakpointItems = lot.pendingBreakpointItems - ev.releasedItems,
          pendingBreakpointAmountMinor = lot.pendingBreakpointAmountMinor - ev.releasedAmountMinor,
          pendingBreakpoints = lot.pendingBreakpoints.filterNot(r => releasedSet.contains(r.primaryHoldId)),
          updatedAtMillis = env.occurredAtMillis,
          lastGlobalSeq = env.globalSeq
        )
        state.copy(lots = state.lots.updated(origId, updatedLot))
    }

  private def foldBreakpointDisposition(
      state: ReadSideProjectionState,
      env: ProjectionEnvelope,
      origId: OriginalLotId,
      ev: LotEvent.BreakpointDispositionApplied
  ): ReadSideProjectionState =
    state.lots.get(origId) match {
      case None => state
      case Some(lot) =>
        val cleared = (ev.clearedHoldIds :+ ev.holdId).toSet
        val violatedI6 = lot.activeHolds.exists(h => cleared.contains(h.holdId) && !h.isBreakpoint)
        val (nextPending, nextBpItems, nextBpAmt, nextFailedItems, nextFailedAmt) =
          applyBreakpointDispositionCounters(lot, ev, cleared)
        val updatedLot = lot.copy(
          pendingBreakpointItems = nextBpItems,
          pendingBreakpointAmountMinor = nextBpAmt,
          failedItems = nextFailedItems,
          failedAmountMinor = nextFailedAmt,
          activeHolds = lot.activeHolds.filterNot(h => cleared.contains(h.holdId)),
          activeProcessBatches =
            LotBranchReadSideHelper.retireSideBranchesOnTerminal(lot.activeProcessBatches, ev.closesLotTerminal),
          pendingBreakpoints = nextPending,
          lotPhase = if (ev.closesLotTerminal) ReadSideConstants.PhaseTerminal else lot.lotPhase,
          updatedAtMillis = env.occurredAtMillis,
          lastGlobalSeq = env.globalSeq
        )
        val nextBranches =
          if (ev.isTerminalOutcome) {
            LotBranchReadSideHelper.updateBranchOnSettlement(
              state.branches,
              origId,
              SettlementClass.Failed,
              ev.itemCount,
              ev.amountMinor,
              isTerminalSettle = true,
              ev.countsTowardConservation,
              env.occurredAtMillis,
              env.globalSeq
            )
          } else state.branches
        val nextTerminalLots =
          if (ev.closesLotTerminal) state.invariantWitness.terminalLotIds + origId.value
          else state.invariantWitness.terminalLotIds
        state.copy(
          lots = state.lots.updated(origId, updatedLot),
          branches = nextBranches,
          invariantWitness = state.invariantWitness.copy(
            multiHoldOrthogonalityBroken = state.invariantWitness.multiHoldOrthogonalityBroken || violatedI6,
            terminalLotIds = nextTerminalLots
          )
        )
    }

  private def applyBreakpointDispositionCounters(
      lot: LotView,
      ev: LotEvent.BreakpointDispositionApplied,
      cleared: Set[HoldId]
  ): (Vector[PendingBreakpointRow], Long, Long, Long, Long) =
    if (ev.isTerminalOutcome) {
      val pruned = lot.pendingBreakpoints.filterNot(_.primaryHoldId == ev.holdId)
      if (ev.countsTowardConservation)
        (
          pruned,
          lot.pendingBreakpointItems - ev.itemCount,
          lot.pendingBreakpointAmountMinor - ev.amountMinor,
          lot.failedItems + ev.itemCount,
          lot.failedAmountMinor + ev.amountMinor
        )
      else
        (pruned, lot.pendingBreakpointItems, lot.pendingBreakpointAmountMinor, lot.failedItems, lot.failedAmountMinor)
    } else {
      val updatedPending = lot.pendingBreakpoints.map { row =>
        if (row.primaryHoldId == ev.holdId) {
          val nextTarget = ev.targetNodeId match { case Some(n) => n; case None => row.targetNode }
          row.copy(targetNode = nextTarget, associatedHoldIds = row.associatedHoldIds.filterNot(cleared.contains))
        } else row
      }
      (
        updatedPending,
        lot.pendingBreakpointItems,
        lot.pendingBreakpointAmountMinor,
        lot.failedItems,
        lot.failedAmountMinor
      )
    }

  private def foldTokenAwaiting(
      state: ReadSideProjectionState,
      env: ProjectionEnvelope,
      origId: OriginalLotId
  ): ReadSideProjectionState =
    state.lots.get(origId) match {
      case None => state
      case Some(lot) =>
        state.copy(lots =
          state.lots.updated(
            origId,
            lot.copy(awaitingToken = true, updatedAtMillis = env.occurredAtMillis, lastGlobalSeq = env.globalSeq)
          )
        )
    }

  private def foldTokenUpdated(
      state: ReadSideProjectionState,
      env: ProjectionEnvelope,
      origId: OriginalLotId,
      ev: LotEvent.LotTokenUpdated
  ): ReadSideProjectionState =
    state.lots.get(origId) match {
      case None => state
      case Some(lot) =>
        val updatedLot = lot.copy(
          awaitingToken = false,
          activeProcessBatches =
            LotBranchReadSideHelper.retireSideBranchesOnTerminal(lot.activeProcessBatches, ev.closesLotTerminal),
          lotPhase = if (ev.closesLotTerminal) ReadSideConstants.PhaseTerminal else lot.lotPhase,
          updatedAtMillis = env.occurredAtMillis,
          lastGlobalSeq = env.globalSeq
        )
        val nextTerminalLots =
          if (ev.closesLotTerminal) state.invariantWitness.terminalLotIds + origId.value
          else state.invariantWitness.terminalLotIds
        state.copy(
          lots = state.lots.updated(origId, updatedLot),
          invariantWitness = state.invariantWitness.copy(terminalLotIds = nextTerminalLots)
        )
    }
}

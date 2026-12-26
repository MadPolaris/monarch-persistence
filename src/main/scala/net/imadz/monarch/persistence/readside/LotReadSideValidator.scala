package net.imadz.monarch.persistence.readside

import net.imadz.monarch.domain._
import net.imadz.monarch.persistence.lot.{LotControlEvent, LotEvent, LotFlowEvent, LotTopologyEvent}

/** Pure fail-closed precondition validator for all 14 canonical `LotEvent` variants (`R-21` / `R-22`). */
private[readside] object LotReadSideValidator {

  def validate(
      state: ReadSideProjectionState,
      envelope: ProjectionEnvelope,
      workOrderId: WorkOrderId,
      originalLotId: OriginalLotId,
      event: LotEvent
  ): Either[RejectCode, Unit] =
    if (!identityMatches(state, envelope, workOrderId, originalLotId, event)) {
      Left(CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionInvalidEnvelopeIdentity))
    } else if (!targetExists(state, originalLotId, event)) {
      Left(CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionTargetEntryNotFound))
    } else if (!storedFlagsConsistent(state, originalLotId, event)) {
      Left(CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionStoredFlagConflict))
    } else if (!validateNoDuplicate(state, originalLotId, event)) {
      Left(CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionDuplicateEntry))
    } else {
      validateQuantities(event)
    }

  def isTerminalMutationViolation(
      state: ReadSideProjectionState,
      originalLotId: OriginalLotId,
      event: LotEvent
  ): Boolean = event match {
    case _: LotEvent.LotInitialized => false
    case _ =>
      val inTermSet = state.invariantWitness.terminalLotIds.contains(originalLotId.value)
      val inTermPhase = state.lots.get(originalLotId) match {
        case Some(lot) => lot.lotPhase == ReadSideConstants.PhaseTerminal
        case None => false
      }
      inTermSet || inTermPhase
  }

  private def identityMatches(
      state: ReadSideProjectionState,
      envelope: ProjectionEnvelope,
      workOrderId: WorkOrderId,
      originalLotId: OriginalLotId,
      event: LotEvent
  ): Boolean = {
    val origMatches = originalLotId.value == envelope.aggregateId
    event match {
      case init: LotEvent.LotInitialized =>
        initIdentityMatches(origMatches, workOrderId, originalLotId, init)
      case _ =>
        val woMatches = state.lots.get(originalLotId) match {
          case None => true
          case Some(lot) => workOrderId.value.trim.nonEmpty && workOrderId == lot.workOrderId
        }
        origMatches && woMatches
    }
  }

  private def initIdentityMatches(
      origMatches: Boolean,
      workOrderId: WorkOrderId,
      originalLotId: OriginalLotId,
      init: LotEvent.LotInitialized
  ): Boolean =
    origMatches &&
      init.originalLotId == originalLotId &&
      init.workOrderId == workOrderId &&
      init.workOrderId.value.trim.nonEmpty &&
      init.lotId.value.trim.nonEmpty

  private def targetExists(state: ReadSideProjectionState, origId: OriginalLotId, event: LotEvent): Boolean =
    event match {
      case _: LotEvent.LotInitialized => true
      case _ =>
        state.lots.get(origId) match {
          case None => false
          case Some(lot) => subEntryExists(state, lot, event)
        }
    }

  private def subEntryExists(state: ReadSideProjectionState, lot: LotView, event: LotEvent): Boolean = event match {
    case e: LotFlowEvent => flowSubEntryExists(lot, e)
    case e: LotControlEvent => controlSubEntryExists(lot, e)
    case e: LotTopologyEvent => topologySubEntryExists(state, lot, e)
  }

  private def flowSubEntryExists(lot: LotView, event: LotFlowEvent): Boolean = event match {
    case ev: LotEvent.FeedbackSettled =>
      ev.fromManualDisposition || (ev.processBatchId match {
        case Some(pb) => lot.activeProcessBatches.exists(_.processBatchId == pb)
        case None => false
      })
    case ev: LotEvent.LotHoldReleased =>
      lot.activeHolds.exists(_.holdId == ev.holdId)
    case _: LotEvent.LotInitialized | _: LotEvent.ProcessBatchDispatched | _: LotEvent.LotHeld =>
      true
  }

  private def controlSubEntryExists(lot: LotView, event: LotControlEvent): Boolean = event match {
    case ev: LotEvent.BreakpointDispositionApplied =>
      lot.pendingBreakpoints.exists(_.primaryHoldId == ev.holdId)
    case ev: LotEvent.BreakpointDispatchReleased =>
      areDistinctNonEmptyAndMatch(ev.releasedPrimaryHoldIds)(h => lot.pendingBreakpoints.exists(_.primaryHoldId == h))
    case _: LotEvent.BreakpointDispatchParked | _: LotEvent.LotTokenAwaitingMarked | _: LotEvent.LotTokenUpdated =>
      true
  }

  private def topologySubEntryExists(state: ReadSideProjectionState, lot: LotView, event: LotTopologyEvent): Boolean =
    event match {
      case ev: LotEvent.LotSplit =>
        LotBranchReadSideHelper.resolveSplitParentBranch(state, lot.originalLotId, ev.parentBranchId).isDefined
      case ev: LotEvent.LotJoined =>
        areDistinctNonEmptyAndMatch(ev.sourceBranchIds)(bid =>
          branchBelongsToLotConserved(state, bid, lot.originalLotId)
        )
      case ev: LotEvent.LotJoinWaitRecorded =>
        areDistinctNonEmptyAndMatch(ev.waitingBranchIds)(bid => branchBelongsToLot(state, bid, lot.originalLotId))
      case _: LotEvent.LotReworkLooped =>
        true
    }

  private def areDistinctNonEmptyAndMatch[A](items: Vector[A])(pred: A => Boolean): Boolean =
    items.nonEmpty && items.distinct.size == items.size && items.forall(pred)

  private def branchBelongsToLot(state: ReadSideProjectionState, bid: BranchId, origId: OriginalLotId): Boolean =
    state.branches.get(bid) match {
      case Some(b) => b.originalLotId == origId
      case None => false
    }

  private def branchBelongsToLotConserved(
      state: ReadSideProjectionState,
      bid: BranchId,
      origId: OriginalLotId
  ): Boolean =
    state.branches.get(bid) match {
      case Some(b) => b.originalLotId == origId && b.countsTowardConservation
      case None => false
    }

  private def storedFlagsConsistent(state: ReadSideProjectionState, origId: OriginalLotId, event: LotEvent): Boolean =
    event match {
      case ev: LotEvent.FeedbackSettled if !ev.fromManualDisposition =>
        feedbackStoredFlagsConsistent(state, origId, ev)
      case ev: LotEvent.BreakpointDispositionApplied =>
        dispositionStoredFlagsConsistent(state, origId, ev)
      case ev: LotEvent.BreakpointDispatchReleased =>
        releaseStoredFlagsConsistent(state, origId, ev)
      case ev: LotEvent.BreakpointDispatchParked =>
        parkStoredFlagsConsistent(state, origId, ev)
      case ev: LotEvent.LotSplit =>
        splitStoredFlagsConsistent(state, origId, ev)
      case _ => true
    }

  private def feedbackStoredFlagsConsistent(
      state: ReadSideProjectionState,
      origId: OriginalLotId,
      ev: LotEvent.FeedbackSettled
  ): Boolean =
    if (ev.itemCount < 0L || ev.amountMinor < 0L) true
    else
      state.lots
        .get(origId)
        .flatMap(lot => ev.processBatchId.flatMap(id => lot.activeProcessBatches.find(_.processBatchId == id))) match {
        case Some(row) => row.itemCount == ev.itemCount && row.amountMinor == ev.amountMinor
        case None => false
      }

  private def dispositionStoredFlagsConsistent(
      state: ReadSideProjectionState,
      origId: OriginalLotId,
      ev: LotEvent.BreakpointDispositionApplied
  ): Boolean =
    if (ev.itemCount < 0L || ev.amountMinor < 0L) true
    else
      state.lots.get(origId).flatMap(_.pendingBreakpoints.find(_.primaryHoldId == ev.holdId)) match {
        case Some(row) =>
          row.countsTowardConservation == ev.countsTowardConservation &&
          row.itemCount == ev.itemCount &&
          row.amountMinor == ev.amountMinor
        case None => false
      }

  private def releaseStoredFlagsConsistent(
      state: ReadSideProjectionState,
      origId: OriginalLotId,
      ev: LotEvent.BreakpointDispatchReleased
  ): Boolean =
    if (ev.releasedItems < 0L || ev.releasedAmountMinor < 0L) true
    else
      state.lots.get(origId) match {
        case None => false
        case Some(lot) =>
          val releasedSet = ev.releasedPrimaryHoldIds.toSet
          val matched = lot.pendingBreakpoints.filter(p => releasedSet.contains(p.primaryHoldId))
          val conservedItems = matched.filter(_.countsTowardConservation).map(_.itemCount).sum
          val conservedAmount = matched.filter(_.countsTowardConservation).map(_.amountMinor).sum
          ev.releasedItems == conservedItems && ev.releasedAmountMinor == conservedAmount
      }

  private def parkStoredFlagsConsistent(
      state: ReadSideProjectionState,
      origId: OriginalLotId,
      ev: LotEvent.BreakpointDispatchParked
  ): Boolean =
    state.lots.get(origId) match {
      case None => false
      case Some(lot) =>
        lot.pendingBreakpoints.find(_.primaryHoldId == ev.pending.primaryHoldId) match {
          case Some(row) => row.countsTowardConservation == ev.pending.countsTowardConservation
          case None => true
        }
    }

  private def splitStoredFlagsConsistent(
      state: ReadSideProjectionState,
      origId: OriginalLotId,
      ev: LotEvent.LotSplit
  ): Boolean =
    LotBranchReadSideHelper.resolveSplitParentBranch(state, origId, ev.parentBranchId) match {
      case Some(parent) => parent.countsTowardConservation || !ev.countsTowardConservation
      case None => true
    }

  private def validateNoDuplicate(state: ReadSideProjectionState, origId: OriginalLotId, event: LotEvent): Boolean =
    event match {
      case _: LotEvent.LotInitialized => validateUniqueLotInit(state, origId)
      case ev: LotEvent.ProcessBatchDispatched => validateUniqueProcessBatch(state, origId, ev)
      case ev: LotEvent.LotHeld => validateUniqueHold(state, origId, ev)
      case ev: LotEvent.BreakpointDispatchParked => validateUniqueBreakpointPark(state, origId, ev)
      case ev: LotEvent.LotSplit => validateUniqueSplit(state, ev)
      case ev: LotEvent.LotJoined => validateUniqueJoin(state, ev)
      case _ => true
    }

  private def validateUniqueLotInit(state: ReadSideProjectionState, origId: OriginalLotId): Boolean =
    if (state.lots.contains(origId) || state.invariantWitness.terminalLotIds.contains(origId.value)) {
      true
    } else {
      val rootBranchId = LotBranchReadSideHelper.syntheticRootBranchId(origId)
      rootBranchId.value.trim.nonEmpty && !state.branches.contains(rootBranchId)
    }

  private def validateUniqueProcessBatch(
      state: ReadSideProjectionState,
      origId: OriginalLotId,
      ev: LotEvent.ProcessBatchDispatched
  ): Boolean =
    ev.processBatchId.value.trim.nonEmpty && (state.lots.get(origId) match {
      case Some(lot) => !lot.activeProcessBatches.exists(_.processBatchId == ev.processBatchId)
      case None => true
    })

  private def validateUniqueHold(
      state: ReadSideProjectionState,
      origId: OriginalLotId,
      ev: LotEvent.LotHeld
  ): Boolean =
    ev.hold.holdId.value.trim.nonEmpty && (state.lots.get(origId) match {
      case Some(lot) => !lot.activeHolds.exists(_.holdId == ev.hold.holdId)
      case None => true
    })

  private def validateUniqueSplit(state: ReadSideProjectionState, ev: LotEvent.LotSplit): Boolean =
    ev.childBranchIds.nonEmpty &&
      ev.childBranchIds.forall(_.value.trim.nonEmpty) &&
      ev.childBranchIds.distinct.size == ev.childBranchIds.size &&
      !ev.childBranchIds.contains(ev.parentBranchId) &&
      ev.childBranchIds.forall(cid => !state.branches.contains(cid))

  private def validateUniqueJoin(state: ReadSideProjectionState, ev: LotEvent.LotJoined): Boolean = {
    val sourceSet = ev.sourceBranchIds.toSet
    ev.targetBranchId.value.trim.nonEmpty &&
    (!state.branches.contains(ev.targetBranchId) || sourceSet.contains(ev.targetBranchId))
  }

  private def validateUniqueBreakpointPark(
      state: ReadSideProjectionState,
      origId: OriginalLotId,
      ev: LotEvent.BreakpointDispatchParked
  ): Boolean = {
    val incomingIds = ev.breakpointHolds.map(_.holdId)
    val incomingValid =
      ev.pending.primaryHoldId.value.trim.nonEmpty &&
        ev.breakpointHolds.forall(_.isBreakpoint) &&
        incomingIds.forall(_.value.trim.nonEmpty) &&
        incomingIds.distinct.size == incomingIds.size
    incomingValid && (state.lots.get(origId) match {
      case None => true
      case Some(lot) =>
        val activeIds = lot.activeHolds.map(_.holdId).toSet
        !lot.pendingBreakpoints.exists(_.primaryHoldId == ev.pending.primaryHoldId) &&
        !activeIds.contains(ev.pending.primaryHoldId) &&
        !incomingIds.exists(activeIds.contains)
    })
  }

  private def validateQuantities(event: LotEvent): Either[RejectCode, Unit] = event match {
    case e: LotFlowEvent => validateFlowQuantities(e)
    case e: LotControlEvent => validateControlQuantities(e)
    case e: LotTopologyEvent => validateTopologyQuantities(e)
  }

  private def validateFlowQuantities(event: LotFlowEvent): Either[RejectCode, Unit] = event match {
    case ev: LotEvent.LotInitialized => checkQty(ev.totalItems, ev.totalAmountMinor)
    case ev: LotEvent.ProcessBatchDispatched => checkQty(ev.itemCount, ev.amountMinor)
    case ev: LotEvent.FeedbackSettled => checkQty(ev.itemCount, ev.amountMinor)
    case _: LotEvent.LotHeld | _: LotEvent.LotHoldReleased => Right(())
  }

  private def validateControlQuantities(event: LotControlEvent): Either[RejectCode, Unit] = event match {
    case ev: LotEvent.BreakpointDispatchParked => checkQty(ev.pending.itemCount, ev.pending.amountMinor)
    case ev: LotEvent.BreakpointDispatchReleased => checkQty(ev.releasedItems, ev.releasedAmountMinor)
    case ev: LotEvent.BreakpointDispositionApplied => checkQty(ev.itemCount, ev.amountMinor)
    case _: LotEvent.LotTokenAwaitingMarked | _: LotEvent.LotTokenUpdated => Right(())
  }

  private def validateTopologyQuantities(event: LotTopologyEvent): Either[RejectCode, Unit] = event match {
    case ev: LotEvent.LotSplit => checkQty(ev.itemCount, ev.amountMinor)
    case ev: LotEvent.LotJoined => checkQty(ev.conservedItems, ev.conservedAmountMinor)
    case ev: LotEvent.LotReworkLooped => checkQty(ev.itemCount, ev.amountMinor)
    case _: LotEvent.LotJoinWaitRecorded => Right(())
  }

  private def checkQty(items: Long, amount: Long): Either[RejectCode, Unit] =
    if (items < 0L) Left(CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionNegativeItems))
    else if (amount < 0L) Left(CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionNegativeAmount))
    else Right(())
}

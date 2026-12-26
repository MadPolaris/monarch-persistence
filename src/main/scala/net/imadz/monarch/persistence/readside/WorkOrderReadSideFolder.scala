package net.imadz.monarch.persistence.readside

import net.imadz.monarch.domain._
import net.imadz.monarch.persistence.workorder.{FeederBlockedBy, WorkOrderEvent}

/** Pure typed folder consuming canonical `WorkOrderEvent` (Protobuf-persisted, 5 variants) directly (`R-21` / `R-22`).
  */
private[readside] object WorkOrderReadSideFolder {

  def validate(
      state: ReadSideProjectionState,
      envelope: ProjectionEnvelope,
      workOrderId: WorkOrderId,
      event: WorkOrderEvent
  ): Either[RejectCode, Unit] = {
    val payloadWoId = event match {
      case ev: WorkOrderEvent.WorkOrderActivated => ev.workOrderId
      case ev: WorkOrderEvent.WorkOrderTombstoned => ev.tombstone.workOrderId
      case _ => workOrderId
    }
    if (workOrderId.value != envelope.aggregateId || payloadWoId.value != envelope.aggregateId) {
      Left(CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionInvalidEnvelopeIdentity))
    } else if (!targetExists(state, workOrderId, event)) {
      Left(CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionTargetEntryNotFound))
    } else {
      validateQuantities(event)
    }
  }

  private def targetExists(state: ReadSideProjectionState, workOrderId: WorkOrderId, event: WorkOrderEvent): Boolean =
    event match {
      case _: WorkOrderEvent.WorkOrderActivated => true
      case _ => state.workOrders.contains(workOrderId)
    }

  private def validateQuantities(event: WorkOrderEvent): Either[RejectCode, Unit] = event match {
    case ev: WorkOrderEvent.WorkOrderActivated => validateActivatedQuantities(ev)
    case ev: WorkOrderEvent.FeederCursorAdvanced => validateFeederQuantities(ev)
    case _: WorkOrderEvent.WorkOrderPhaseChanged | _: WorkOrderEvent.WorkOrderTombstoned |
        _: WorkOrderEvent.WorkOrderConwipUpdated =>
      Right(())
  }

  private def validateActivatedQuantities(ev: WorkOrderEvent.WorkOrderActivated): Either[RejectCode, Unit] =
    if (ev.conwipLimit.maxInFlightItems < 0L || optionNegative(ev.totalRegisteredItems)) {
      Left(CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionNegativeItems))
    } else if (optionNegative(ev.totalRegisteredAmountMinor)) {
      Left(CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionNegativeAmount))
    } else if (optionNegative(ev.conwipLimit.maxInFlightBytes)) {
      Left(CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionNegativeBytes))
    } else {
      Right(())
    }

  private def validateFeederQuantities(ev: WorkOrderEvent.FeederCursorAdvanced): Either[RejectCode, Unit] =
    ev.outcomeKind match {
      case ReadSideConstants.OutcomeNotAccepted | ReadSideConstants.OutcomeStarved =>
        if (ev.itemCount != 0L || ev.amountMinor != 0L || ev.byteSize != 0L)
          Left(CoreRejectCodes.harmless(ReadSideRejectCodes.InvalidPayloadJson))
        else Right(())
      case ReadSideConstants.OutcomeDispatched | ReadSideConstants.OutcomeBusinessRejected =>
        if (ev.itemCount < 0L) Left(CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionNegativeItems))
        else if (ev.amountMinor < 0L) Left(CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionNegativeAmount))
        else if (ev.byteSize < 0L) Left(CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionNegativeBytes))
        else Right(())
      case _ =>
        Left(CoreRejectCodes.harmless(ReadSideRejectCodes.InvalidPayloadJson))
    }

  private def optionNegative(opt: Option[Long]): Boolean = opt match {
    case Some(v) => v < 0L
    case None => false
  }

  private def formatBlockedBy(b: FeederBlockedBy): String = b match {
    case FeederBlockedBy.None => ReadSideConstants.FeederBlockedNone
    case FeederBlockedBy.Conwip => ReadSideConstants.FeederBlockedConwip
    case FeederBlockedBy.FirstAreaFull => ReadSideConstants.FeederBlockedFirstAreaFull
    case FeederBlockedBy.Starved => ReadSideConstants.FeederBlockedStarved
  }

  def isTerminalMutationViolation(
      state: ReadSideProjectionState,
      workOrderId: WorkOrderId,
      event: WorkOrderEvent
  ): Boolean = event match {
    case _: WorkOrderEvent.FeederCursorAdvanced | _: WorkOrderEvent.WorkOrderConwipUpdated =>
      val inTombstoneSet = state.invariantWitness.terminalWorkOrderIds.contains(workOrderId.value)
      val inTerminalPhase = state.workOrders.get(workOrderId) match {
        case Some(wo) => isTerminalPhase(wo.phase)
        case None => false
      }
      inTombstoneSet || inTerminalPhase
    case _: WorkOrderEvent.WorkOrderActivated | _: WorkOrderEvent.WorkOrderPhaseChanged |
        _: WorkOrderEvent.WorkOrderTombstoned =>
      false
  }

  def fold(
      state: ReadSideProjectionState,
      env: ProjectionEnvelope,
      workOrderId: WorkOrderId,
      event: WorkOrderEvent
  ): ReadSideProjectionState = event match {
    case ev: WorkOrderEvent.WorkOrderActivated => foldActivated(state, env, ev)
    case ev: WorkOrderEvent.WorkOrderPhaseChanged => foldPhaseChanged(state, env, workOrderId, ev)
    case ev: WorkOrderEvent.WorkOrderTombstoned => foldTombstoned(state, env, workOrderId, ev)
    case ev: WorkOrderEvent.FeederCursorAdvanced => foldFeederCursorAdvanced(state, env, workOrderId, ev)
    case ev: WorkOrderEvent.WorkOrderConwipUpdated => foldConwipUpdated(state, env, workOrderId, ev)
  }

  private def foldActivated(
      state: ReadSideProjectionState,
      env: ProjectionEnvelope,
      ev: WorkOrderEvent.WorkOrderActivated
  ): ReadSideProjectionState = {
    val woId = ev.workOrderId
    val actKey = ev.activationKey.value
    val fp = ev.paramFingerprint
    val existingOpt = state.workOrders.get(woId)
    val extraBreach = hasActivationStateConflict(state, woId, existingOpt, actKey, fp)
    val witness = updateActivationWitness(state.invariantWitness, woId.value, actKey, fp, extraBreach)
    existingOpt match {
      case Some(existing) =>
        val refreshed = existing.copy(updatedAtMillis = env.occurredAtMillis, lastGlobalSeq = env.globalSeq)
        state.copy(workOrders = state.workOrders.updated(woId, refreshed), invariantWitness = witness)
      case None =>
        val view = buildInitialView(ev, env)
        state.copy(workOrders = state.workOrders.updated(woId, view), invariantWitness = witness)
    }
  }

  private def hasActivationStateConflict(
      state: ReadSideProjectionState,
      woId: WorkOrderId,
      existingOpt: Option[WorkOrderView],
      actKey: String,
      fp: String
  ): Boolean = {
    val existingConflict = existingOpt match {
      case Some(w) => isTerminalPhase(w.phase) || w.activationKey != actKey || w.paramFingerprint != fp
      case None => false
    }
    val otherWoSameKey =
      actKey.nonEmpty && state.workOrders.values.exists(w => w.activationKey == actKey && w.workOrderId != woId)
    existingConflict || otherWoSameKey
  }

  private def buildInitialView(ev: WorkOrderEvent.WorkOrderActivated, env: ProjectionEnvelope): WorkOrderView = {
    val totalItems = ev.totalRegisteredItems match { case Some(v) => v; case None => 0L }
    val totalAmount = ev.totalRegisteredAmountMinor match { case Some(v) => v; case None => 0L }
    WorkOrderView(
      workOrderId = ev.workOrderId,
      activationKey = ev.activationKey.value,
      paramFingerprint = ev.paramFingerprint,
      parentActivationKey = ev.parentActivationKey.map(_.value),
      phase = ReadSideConstants.PhaseActive,
      terminalReceiptRef = None,
      totalRegisteredItems = totalItems,
      scannedItems = 0L,
      unscannedItems = totalItems,
      dispatchedItems = 0L,
      businessRejectedItems = 0L,
      completedItems = 0L,
      failedItems = 0L,
      uncertainHeldItems = 0L,
      inFlightItems = 0L,
      pendingBreakpointItems = 0L,
      totalRegisteredAmountMinor = totalAmount,
      scannedAmountMinor = 0L,
      unscannedAmountMinor = totalAmount,
      dispatchedAmountMinor = 0L,
      businessRejectedAmountMinor = 0L,
      completedAmountMinor = 0L,
      failedAmountMinor = 0L,
      uncertainHeldAmountMinor = 0L,
      inFlightAmountMinor = 0L,
      pendingBreakpointAmountMinor = 0L,
      conwipMaxInFlightItems = ev.conwipLimit.maxInFlightItems,
      conwipMaxInFlightBytes = ev.conwipLimit.maxInFlightBytes,
      conwipActiveWipBytes = 0L,
      feederCursorSortKey = "",
      feederCursorEpoch = 0L,
      feederBlockedBy = ReadSideConstants.FeederBlockedNone,
      updatedAtMillis = env.occurredAtMillis,
      lastGlobalSeq = env.globalSeq,
      totalRegisteredItemsKnown = ev.totalRegisteredItems.isDefined,
      totalRegisteredAmountKnown = ev.totalRegisteredAmountMinor.isDefined
    )
  }

  private def updateActivationWitness(
      w: InvariantWitnessState,
      woId: String,
      actKey: String,
      fp: String,
      extraBreach: Boolean
  ): InvariantWitnessState = {
    val paramConflict = hasActivationKeyConflict(w.activationFingerprints, actKey, fp)
    val woIdCollision = hasActivationKeyConflict(w.activationWorkOrderIds, actKey, woId)
    val breached = paramConflict || woIdCollision || w.terminalWorkOrderIds.contains(woId) || extraBreach
    w.copy(
      activationOrTombstoneBroken = w.activationOrTombstoneBroken || breached,
      activationFingerprints = putIfAbsentNonEmpty(w.activationFingerprints, actKey, fp),
      activationWorkOrderIds = putIfAbsentNonEmpty(w.activationWorkOrderIds, actKey, woId)
    )
  }

  private def hasActivationKeyConflict(entries: Map[String, String], key: String, value: String): Boolean =
    key.nonEmpty && (entries.get(key) match {
      case Some(existing) => existing != value
      case None => false
    })

  private def putIfAbsentNonEmpty(entries: Map[String, String], key: String, value: String): Map[String, String] =
    if (key.nonEmpty && !entries.contains(key)) entries.updated(key, value)
    else entries

  private[readside] def isTerminalPhase(phase: String): Boolean =
    phase == ReadSideConstants.PhaseTerminal || phase == ReadSideConstants.PhaseTombstoned

  private def isPhaseRegression(oldPhase: String, newPhase: String): Boolean =
    (oldPhase == ReadSideConstants.PhaseTerminal &&
      (newPhase == ReadSideConstants.PhaseActive || newPhase == ReadSideConstants.PhaseHeld)) ||
      (oldPhase == ReadSideConstants.PhaseTombstoned && newPhase != ReadSideConstants.PhaseTombstoned)

  private def foldPhaseChanged(
      state: ReadSideProjectionState,
      env: ProjectionEnvelope,
      workOrderId: WorkOrderId,
      ev: WorkOrderEvent.WorkOrderPhaseChanged
  ): ReadSideProjectionState =
    state.workOrders.get(workOrderId) match {
      case None => state
      case Some(wo) =>
        val (newPhase, receiptOpt) = ev.newPhase match {
          case _: WorkOrderPhase.Active => (ReadSideConstants.PhaseActive, None)
          case _: WorkOrderPhase.Held => (ReadSideConstants.PhaseHeld, None)
          case t: WorkOrderPhase.Terminal => (ReadSideConstants.PhaseTerminal, Some(t.receiptRef))
        }
        val revived = isPhaseRegression(wo.phase, newPhase)
        val entersTerminal = isTerminalPhase(newPhase)
        val nextTerminalIds =
          if (entersTerminal) state.invariantWitness.terminalWorkOrderIds + workOrderId.value
          else state.invariantWitness.terminalWorkOrderIds
        val nextBlocked = if (entersTerminal) ReadSideConstants.FeederBlockedNone else wo.feederBlockedBy
        val updated = wo.copy(
          phase = newPhase,
          terminalReceiptRef = receiptOpt.orElse(wo.terminalReceiptRef),
          feederBlockedBy = nextBlocked,
          updatedAtMillis = env.occurredAtMillis,
          lastGlobalSeq = env.globalSeq
        )
        state.copy(
          workOrders = state.workOrders.updated(workOrderId, updated),
          invariantWitness = state.invariantWitness.copy(
            activationOrTombstoneBroken = state.invariantWitness.activationOrTombstoneBroken || revived,
            terminalWorkOrderIds = nextTerminalIds
          )
        )
    }

  private def foldTombstoned(
      state: ReadSideProjectionState,
      env: ProjectionEnvelope,
      workOrderId: WorkOrderId,
      ev: WorkOrderEvent.WorkOrderTombstoned
  ): ReadSideProjectionState =
    state.workOrders.get(workOrderId) match {
      case None => state
      case Some(wo) =>
        val notTerminal = wo.phase != ReadSideConstants.PhaseTerminal
        val keyMismatch = ev.tombstone.activationKey.value != wo.activationKey
        val fpMismatch = ev.tombstone.paramFingerprint != wo.paramFingerprint
        val tombstoneBreached = notTerminal || keyMismatch || fpMismatch
        val ref = ev.tombstone.terminalReceiptRef
        val receipt = if (ref.nonEmpty) Some(ref) else wo.terminalReceiptRef
        val updated = wo.copy(
          phase = ReadSideConstants.PhaseTombstoned,
          terminalReceiptRef = receipt,
          feederBlockedBy = ReadSideConstants.FeederBlockedNone,
          updatedAtMillis = env.occurredAtMillis,
          lastGlobalSeq = env.globalSeq
        )
        val nextWoIds =
          putIfAbsentNonEmpty(state.invariantWitness.activationWorkOrderIds, wo.activationKey, workOrderId.value)
        state.copy(
          workOrders = state.workOrders.updated(workOrderId, updated),
          invariantWitness = state.invariantWitness.copy(
            activationOrTombstoneBroken = state.invariantWitness.activationOrTombstoneBroken || tombstoneBreached,
            terminalWorkOrderIds = state.invariantWitness.terminalWorkOrderIds + workOrderId.value,
            activationWorkOrderIds = nextWoIds
          )
        )
    }

  private def foldFeederCursorAdvanced(
      state: ReadSideProjectionState,
      env: ProjectionEnvelope,
      workOrderId: WorkOrderId,
      ev: WorkOrderEvent.FeederCursorAdvanced
  ): ReadSideProjectionState =
    state.workOrders.get(workOrderId) match {
      case None => state
      case Some(wo) =>
        val updated = applyFeederOutcome(wo, ev, env)
        state.copy(workOrders = state.workOrders.updated(workOrderId, updated))
    }

  private def applyFeederOutcome(
      wo: WorkOrderView,
      ev: WorkOrderEvent.FeederCursorAdvanced,
      env: ProjectionEnvelope
  ): WorkOrderView = {
    val items = ev.itemCount
    val amount = ev.amountMinor
    val bytes = ev.byteSize
    val nextTotalItems = if (wo.totalRegisteredItemsKnown) wo.totalRegisteredItems else wo.totalRegisteredItems + items
    val nextUnscannedItems = if (wo.totalRegisteredItemsKnown) wo.unscannedItems - items else wo.unscannedItems
    val nextTotalAmt =
      if (wo.totalRegisteredAmountKnown) wo.totalRegisteredAmountMinor else wo.totalRegisteredAmountMinor + amount
    val nextUnscannedAmt =
      if (wo.totalRegisteredAmountKnown) wo.unscannedAmountMinor - amount else wo.unscannedAmountMinor
    val base = wo.copy(
      feederCursorSortKey = ev.nextCursor.sortKey,
      feederCursorEpoch = ev.nextCursor.epoch,
      feederBlockedBy = formatBlockedBy(ev.feederBlockedBy),
      updatedAtMillis = env.occurredAtMillis,
      lastGlobalSeq = env.globalSeq
    )
    ev.outcomeKind match {
      case ReadSideConstants.OutcomeDispatched =>
        base.copy(
          totalRegisteredItems = nextTotalItems,
          scannedItems = wo.scannedItems + items,
          unscannedItems = nextUnscannedItems,
          dispatchedItems = wo.dispatchedItems + items,
          inFlightItems = wo.inFlightItems + items,
          totalRegisteredAmountMinor = nextTotalAmt,
          scannedAmountMinor = wo.scannedAmountMinor + amount,
          unscannedAmountMinor = nextUnscannedAmt,
          dispatchedAmountMinor = wo.dispatchedAmountMinor + amount,
          inFlightAmountMinor = wo.inFlightAmountMinor + amount,
          conwipActiveWipBytes = wo.conwipActiveWipBytes + bytes
        )
      case ReadSideConstants.OutcomeBusinessRejected =>
        base.copy(
          totalRegisteredItems = nextTotalItems,
          scannedItems = wo.scannedItems + items,
          unscannedItems = nextUnscannedItems,
          businessRejectedItems = wo.businessRejectedItems + items,
          totalRegisteredAmountMinor = nextTotalAmt,
          scannedAmountMinor = wo.scannedAmountMinor + amount,
          unscannedAmountMinor = nextUnscannedAmt,
          businessRejectedAmountMinor = wo.businessRejectedAmountMinor + amount
        )
      case _ =>
        base
    }
  }

  private def foldConwipUpdated(
      state: ReadSideProjectionState,
      env: ProjectionEnvelope,
      workOrderId: WorkOrderId,
      ev: WorkOrderEvent.WorkOrderConwipUpdated
  ): ReadSideProjectionState =
    state.workOrders.get(workOrderId) match {
      case None => state
      case Some(wo) =>
        val updated = wo.copy(
          inFlightItems = wo.inFlightItems + ev.deltaInFlightItems,
          uncertainHeldItems = wo.uncertainHeldItems + ev.deltaUncertainHeldItems,
          pendingBreakpointItems = wo.pendingBreakpointItems + ev.deltaPendingBreakpointItems,
          completedItems = wo.completedItems + ev.deltaCompletedItems,
          failedItems = wo.failedItems + ev.deltaFailedItems,
          inFlightAmountMinor = wo.inFlightAmountMinor + ev.deltaInFlightAmountMinor,
          uncertainHeldAmountMinor = wo.uncertainHeldAmountMinor + ev.deltaUncertainHeldAmountMinor,
          pendingBreakpointAmountMinor = wo.pendingBreakpointAmountMinor + ev.deltaPendingBreakpointAmountMinor,
          completedAmountMinor = wo.completedAmountMinor + ev.deltaCompletedAmountMinor,
          failedAmountMinor = wo.failedAmountMinor + ev.deltaFailedAmountMinor,
          conwipActiveWipBytes = wo.conwipActiveWipBytes + ev.deltaActiveWipBytes,
          feederBlockedBy = formatBlockedBy(ev.nextFeederBlockedBy),
          updatedAtMillis = env.occurredAtMillis,
          lastGlobalSeq = env.globalSeq
        )
        state.copy(workOrders = state.workOrders.updated(workOrderId, updated))
    }
}

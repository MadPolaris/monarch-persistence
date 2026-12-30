package net.imadz.monarch.persistence.readside

import net.imadz.monarch.domain._
import net.imadz.monarch.persistence.custody.{
  CustodyReBatchEvent,
  CustodyReBatchPhaseNames,
  CustodyReBatchProgressionEvent,
  CustodyReBatchRecoveryEvent,
  DeliveryTransferEvent,
  DeliveryTransferFaultEvent,
  DeliveryTransferLifecycleEvent,
  DeliveryTransferMovementEvent,
  DeliveryTransferStageNames,
  ReBatchId,
  ReBatchVerificationResolution,
  ReBatchVerificationStatusNames,
  TransferDestBindingNames,
  TransferId,
  TransferVerificationResolution,
  TransferVerificationStatusNames
}

/** Pure typed folder consuming canonical `DeliveryTransferEvent` (12 variants) and `CustodyReBatchEvent` (8 variants)
  * directly (`R-21` / `R-22`, `CCN <= 10`, zero mirror events).
  */
private[readside] object TransferReBatchReadSideFolder {

  // --- Envelope Metadata Helpers ---

  def transferTimestamp(event: DeliveryTransferEvent): Long = event match {
    case e: DeliveryTransferLifecycleEvent => transferLifecycleTs(e)
    case e: DeliveryTransferMovementEvent => transferMovementTs(e)
    case e: DeliveryTransferFaultEvent => e.atMillis
  }

  private def transferLifecycleTs(event: DeliveryTransferLifecycleEvent): Long = event match {
    case e: DeliveryTransferEvent.TransferPlanned => e.atMillis
    case e: DeliveryTransferEvent.PlannedTransferAborted => e.atMillis
    case e: DeliveryTransferEvent.TransferVerificationResolved => e.atMillis
  }

  private def transferMovementTs(event: DeliveryTransferMovementEvent): Long = event match {
    case e: DeliveryTransferEvent.TransferAcquireStarted => e.atMillis
    case e: DeliveryTransferEvent.TransferMaterialAcquired => e.atMillis
    case e: DeliveryTransferEvent.TransferReservationLostInTransit => e.atMillis
    case e: DeliveryTransferEvent.TransferDivertedReservationBound => e.atMillis
    case e: DeliveryTransferEvent.TransferDepositStarted => e.atMillis
    case e: DeliveryTransferEvent.TransferDepositConfirmed => e.atMillis
  }

  def transferAuditMeta(event: DeliveryTransferEvent): (Option[String], Option[String]) = event match {
    case e: DeliveryTransferEvent.TransferVerificationResolved => (Some(e.operatorId), Some(e.reason))
    case _: DeliveryTransferLifecycleEvent | _: DeliveryTransferMovementEvent | _: DeliveryTransferFaultEvent =>
      (None, None)
  }

  def resolveTransferCorrelationId(
      state: ReadSideProjectionState,
      transferId: TransferId,
      event: DeliveryTransferEvent
  ): String = event match {
    case e: DeliveryTransferEvent.TransferPlanned if e.workOrderId.value.trim.nonEmpty => e.workOrderId.value
    case _: DeliveryTransferLifecycleEvent | _: DeliveryTransferMovementEvent | _: DeliveryTransferFaultEvent =>
      state.deliveryTransfers.get(transferId) match {
        case Some(t) => if (t.workOrderId.value.trim.nonEmpty) t.workOrderId.value else transferId.value
        case None => transferId.value
      }
  }

  def extractTransferTimelineRefs(
      state: ReadSideProjectionState,
      transferId: TransferId,
      event: DeliveryTransferEvent
  ): (Option[String], Option[String], Option[String], Option[String], Option[String], Option[String]) =
    event match {
      case e: DeliveryTransferEvent.TransferPlanned =>
        (nonEmptyOpt(e.workOrderId.value), None, nonEmptyOpt(e.lotId.value), None, None, None)
      case _: DeliveryTransferLifecycleEvent | _: DeliveryTransferMovementEvent | _: DeliveryTransferFaultEvent =>
        state.deliveryTransfers.get(transferId) match {
          case Some(t) =>
            (nonEmptyOpt(t.workOrderId.value), None, nonEmptyOpt(t.lotId.value), None, None, None)
          case None => (None, None, None, None, None, None)
        }
    }

  def reBatchTimestamp(event: CustodyReBatchEvent): Long = event match {
    case e: CustodyReBatchProgressionEvent => reBatchProgressionTs(e)
    case e: CustodyReBatchRecoveryEvent => reBatchRecoveryTs(e)
  }

  private def reBatchProgressionTs(event: CustodyReBatchProgressionEvent): Long = event match {
    case e: CustodyReBatchEvent.ReBatchInitiated => e.atMillis
    case e: CustodyReBatchEvent.ReBatchSourcesLocked => e.atMillis
    case e: CustodyReBatchEvent.ReBatchLineageCommitted => e.atMillis
    case e: CustodyReBatchEvent.ReBatchTargetsMaterialized => e.atMillis
  }

  private def reBatchRecoveryTs(event: CustodyReBatchRecoveryEvent): Long = event match {
    case e: CustodyReBatchEvent.ReBatchSourceLockFailed => e.atMillis
    case e: CustodyReBatchEvent.ReBatchLocksCompensated => e.atMillis
    case e: CustodyReBatchEvent.ReBatchFaultRecorded => e.atMillis
    case e: CustodyReBatchEvent.ReBatchVerificationResolved => e.atMillis
  }

  def reBatchAuditMeta(event: CustodyReBatchEvent): (Option[String], Option[String]) = event match {
    case e: CustodyReBatchEvent.ReBatchVerificationResolved => (Some(e.operatorId), Some(e.reason))
    case _: CustodyReBatchProgressionEvent | _: CustodyReBatchRecoveryEvent => (None, None)
  }

  def resolveReBatchCorrelationId(
      state: ReadSideProjectionState,
      reBatchId: ReBatchId,
      event: CustodyReBatchEvent
  ): String = event match {
    case e: CustodyReBatchEvent.ReBatchInitiated if e.workOrderId.value.trim.nonEmpty => e.workOrderId.value
    case _: CustodyReBatchProgressionEvent | _: CustodyReBatchRecoveryEvent =>
      state.custodyReBatches.get(reBatchId) match {
        case Some(r) => if (r.workOrderId.value.trim.nonEmpty) r.workOrderId.value else reBatchId.value
        case None => reBatchId.value
      }
  }

  def extractReBatchTimelineRefs(
      state: ReadSideProjectionState,
      reBatchId: ReBatchId,
      event: CustodyReBatchEvent
  ): (Option[String], Option[String], Option[String], Option[String], Option[String], Option[String]) =
    event match {
      case e: CustodyReBatchEvent.ReBatchInitiated =>
        (nonEmptyOpt(e.workOrderId.value), None, nonEmptyOpt(e.lotId.value), None, None, None)
      case _: CustodyReBatchProgressionEvent | _: CustodyReBatchRecoveryEvent =>
        state.custodyReBatches.get(reBatchId) match {
          case Some(r) =>
            (nonEmptyOpt(r.workOrderId.value), None, nonEmptyOpt(r.lotId.value), None, None, None)
          case None => (None, None, None, None, None, None)
        }
    }

  // --- DeliveryTransfer Validation & Folding ---

  def validateTransfer(
      state: ReadSideProjectionState,
      envelope: ProjectionEnvelope,
      transferId: TransferId,
      event: DeliveryTransferEvent
  ): Either[RejectCode, Unit] =
    TransferReBatchReadSideValidator.validateTransfer(state, envelope, transferId, event)

  def foldTransfer(
      state: ReadSideProjectionState,
      env: ProjectionEnvelope,
      transferId: TransferId,
      event: DeliveryTransferEvent
  ): ReadSideProjectionState = event match {
    case e: DeliveryTransferLifecycleEvent => foldTransferLifecycle(state, env, transferId, e)
    case e: DeliveryTransferMovementEvent => foldTransferMovement(state, env, transferId, e)
    case e: DeliveryTransferFaultEvent => foldTransferFault(state, env, transferId, e)
  }

  private def foldTransferLifecycle(
      state: ReadSideProjectionState,
      env: ProjectionEnvelope,
      transferId: TransferId,
      event: DeliveryTransferLifecycleEvent
  ): ReadSideProjectionState = event match {
    case e: DeliveryTransferEvent.TransferPlanned =>
      val view = DeliveryTransferView(
        transferId = e.transferId,
        processBatchId = e.processBatchId,
        workOrderId = e.workOrderId,
        lotId = e.lotId,
        itemCount = e.itemCount,
        amountMinor = e.amountMinor,
        custodyStage = DeliveryTransferStageNames.Planned,
        destBinding = TransferDestBindingNames.Reserved,
        verificationStatus = TransferVerificationStatusNames.Clear,
        sourceLocation = e.sourceLocation,
        destLocation = e.destLocation,
        reservationId = Some(e.reservationId),
        leaseExpiresAtMillis = Some(e.leaseExpiresAtMillis),
        attemptEpoch = 0L,
        divertCount = 0L,
        conveyanceUnitId = e.conveyanceUnitId,
        faultReason = None,
        resolution = None,
        updatedAtMillis = env.occurredAtMillis,
        lastGlobalSeq = env.globalSeq
      )
      state.copy(deliveryTransfers = state.deliveryTransfers.updated(transferId, view))
    case e: DeliveryTransferEvent.PlannedTransferAborted =>
      updateTransfer(state, transferId, env)(
        _.copy(
          custodyStage = DeliveryTransferStageNames.AbortedAtSource,
          destBinding = TransferDestBindingNames.Unbound,
          reservationId = None,
          leaseExpiresAtMillis = None,
          faultReason = Some(e.reason)
        )
      )
    case e: DeliveryTransferEvent.TransferVerificationResolved =>
      val targetStage = e.resolution match {
        case TransferVerificationResolution.ConfirmedDelivered => DeliveryTransferStageNames.Delivered
        case TransferVerificationResolution.ConfirmedReturnedToSource => DeliveryTransferStageNames.AbortedAtSource
      }
      updateTransfer(state, transferId, env)(
        _.copy(
          custodyStage = targetStage,
          destBinding = TransferDestBindingNames.Unbound,
          verificationStatus = TransferVerificationStatusNames.Clear,
          reservationId = None,
          leaseExpiresAtMillis = None,
          resolution = Some(e.resolution.name)
        )
      )
  }

  private def foldTransferMovement(
      state: ReadSideProjectionState,
      env: ProjectionEnvelope,
      transferId: TransferId,
      event: DeliveryTransferMovementEvent
  ): ReadSideProjectionState = event match {
    case e: DeliveryTransferEvent.TransferAcquireStarted =>
      updateTransfer(state, transferId, env)(
        _.copy(custodyStage = DeliveryTransferStageNames.Acquiring, attemptEpoch = e.attemptEpoch)
      )
    case e: DeliveryTransferEvent.TransferMaterialAcquired =>
      updateTransfer(state, transferId, env)(
        _.copy(custodyStage = DeliveryTransferStageNames.InTransit, attemptEpoch = e.attemptEpoch)
      )
    case e: DeliveryTransferEvent.TransferReservationLostInTransit =>
      updateTransfer(state, transferId, env)(
        _.copy(
          destBinding = TransferDestBindingNames.Unbound,
          reservationId = None,
          leaseExpiresAtMillis = None,
          faultReason = Some(e.reason)
        )
      )
    case e: DeliveryTransferEvent.TransferDivertedReservationBound =>
      updateTransfer(state, transferId, env)(
        _.copy(
          destBinding = TransferDestBindingNames.Reserved,
          destLocation = e.newDestLocation,
          reservationId = Some(e.newReservationId),
          leaseExpiresAtMillis = Some(e.newLeaseExpiresAtMillis),
          divertCount = e.divertCount
        )
      )
    case e: DeliveryTransferEvent.TransferDepositStarted =>
      updateTransfer(state, transferId, env)(
        _.copy(custodyStage = DeliveryTransferStageNames.Depositing, attemptEpoch = e.attemptEpoch)
      )
    case e: DeliveryTransferEvent.TransferDepositConfirmed =>
      updateTransfer(state, transferId, env)(
        _.copy(
          custodyStage = DeliveryTransferStageNames.Delivered,
          destBinding = TransferDestBindingNames.Unbound,
          verificationStatus = TransferVerificationStatusNames.Clear,
          reservationId = None,
          leaseExpiresAtMillis = None,
          attemptEpoch = e.attemptEpoch
        )
      )
  }

  private def foldTransferFault(
      state: ReadSideProjectionState,
      env: ProjectionEnvelope,
      transferId: TransferId,
      event: DeliveryTransferFaultEvent
  ): ReadSideProjectionState = {
    val stage = event match {
      case _: DeliveryTransferEvent.TransferAcquireFaultRecorded => DeliveryTransferStageNames.Acquiring
      case _: DeliveryTransferEvent.TransferInTransitFaultRecorded => DeliveryTransferStageNames.InTransit
      case _: DeliveryTransferEvent.TransferDepositFaultRecorded => DeliveryTransferStageNames.Depositing
    }
    updateTransfer(state, transferId, env)(
      _.copy(
        custodyStage = stage,
        verificationStatus = TransferVerificationStatusNames.VerificationRequired,
        attemptEpoch = event.nextAttemptEpoch,
        faultReason = Some(event.reason)
      )
    )
  }

  private def updateTransfer(
      state: ReadSideProjectionState,
      transferId: TransferId,
      env: ProjectionEnvelope
  )(fn: DeliveryTransferView => DeliveryTransferView): ReadSideProjectionState =
    state.deliveryTransfers.get(transferId) match {
      case None => state
      case Some(current) =>
        val updated = fn(current).copy(updatedAtMillis = env.occurredAtMillis, lastGlobalSeq = env.globalSeq)
        state.copy(deliveryTransfers = state.deliveryTransfers.updated(transferId, updated))
    }

  // --- CustodyReBatch Validation & Folding ---

  def validateReBatch(
      state: ReadSideProjectionState,
      envelope: ProjectionEnvelope,
      reBatchId: ReBatchId,
      event: CustodyReBatchEvent
  ): Either[RejectCode, Unit] =
    TransferReBatchReadSideValidator.validateReBatch(state, envelope, reBatchId, event)

  def foldReBatch(
      state: ReadSideProjectionState,
      env: ProjectionEnvelope,
      reBatchId: ReBatchId,
      event: CustodyReBatchEvent
  ): ReadSideProjectionState = event match {
    case e: CustodyReBatchProgressionEvent => foldReBatchProgression(state, env, reBatchId, e)
    case e: CustodyReBatchRecoveryEvent => foldReBatchRecovery(state, env, reBatchId, e)
  }

  private def foldReBatchProgression(
      state: ReadSideProjectionState,
      env: ProjectionEnvelope,
      reBatchId: ReBatchId,
      event: CustodyReBatchProgressionEvent
  ): ReadSideProjectionState = event match {
    case e: CustodyReBatchEvent.ReBatchInitiated =>
      val view = CustodyReBatchView(
        reBatchId = e.reBatchId,
        workOrderId = e.workOrderId,
        lotId = e.lotId,
        reBatchPhase = CustodyReBatchPhaseNames.LockingSources,
        verificationStatus = ReBatchVerificationStatusNames.Clear,
        sourceProcessBatchIds = e.sources.map(_.processBatchId),
        targetProcessBatchIds = e.targets.map(_.targetProcessBatchId),
        sourceItemsTotal = e.sourceItemsTotal,
        targetItemsTotal = 0L,
        sourceAmountMinorTotal = e.sourceAmountMinorTotal,
        targetAmountMinorTotal = 0L,
        lineageReceiptId = None,
        faultReason = None,
        resolution = None,
        updatedAtMillis = env.occurredAtMillis,
        lastGlobalSeq = env.globalSeq
      )
      state.copy(custodyReBatches = state.custodyReBatches.updated(reBatchId, view))
    case _: CustodyReBatchEvent.ReBatchSourcesLocked =>
      updateReBatch(state, reBatchId, env)(_.copy(reBatchPhase = CustodyReBatchPhaseNames.CommittingLineage))
    case e: CustodyReBatchEvent.ReBatchLineageCommitted =>
      updateReBatch(state, reBatchId, env)(
        _.copy(
          reBatchPhase = CustodyReBatchPhaseNames.MaterializingTargets,
          lineageReceiptId = Some(e.lineageReceiptId)
        )
      )
    case e: CustodyReBatchEvent.ReBatchTargetsMaterialized =>
      updateReBatch(state, reBatchId, env)(
        _.copy(
          reBatchPhase = CustodyReBatchPhaseNames.Completed,
          verificationStatus = ReBatchVerificationStatusNames.Clear,
          targetItemsTotal = e.materializedItemsTotal,
          targetAmountMinorTotal = e.materializedAmountMinorTotal
        )
      )
  }

  private def foldReBatchRecovery(
      state: ReadSideProjectionState,
      env: ProjectionEnvelope,
      reBatchId: ReBatchId,
      event: CustodyReBatchRecoveryEvent
  ): ReadSideProjectionState = event match {
    case e: CustodyReBatchEvent.ReBatchSourceLockFailed =>
      val nextPhase =
        if (e.hasPartialLocks) CustodyReBatchPhaseNames.CompensatingLocks
        else CustodyReBatchPhaseNames.Aborted
      updateReBatch(state, reBatchId, env)(_.copy(reBatchPhase = nextPhase, faultReason = Some(e.reason)))
    case _: CustodyReBatchEvent.ReBatchLocksCompensated =>
      updateReBatch(state, reBatchId, env)(
        _.copy(
          reBatchPhase = CustodyReBatchPhaseNames.Aborted,
          verificationStatus = ReBatchVerificationStatusNames.Clear
        )
      )
    case e: CustodyReBatchEvent.ReBatchFaultRecorded =>
      updateReBatch(state, reBatchId, env)(
        _.copy(
          verificationStatus = ReBatchVerificationStatusNames.VerificationRequired,
          faultReason = Some(e.reason)
        )
      )
    case e: CustodyReBatchEvent.ReBatchVerificationResolved =>
      e.resolution match {
        case ReBatchVerificationResolution.ConfirmedCompleted =>
          updateReBatch(state, reBatchId, env)(
            _.copy(
              reBatchPhase = CustodyReBatchPhaseNames.Completed,
              verificationStatus = ReBatchVerificationStatusNames.Clear,
              targetItemsTotal = e.verifiedTargetItemsTotal,
              targetAmountMinorTotal = e.verifiedTargetAmountMinorTotal,
              resolution = Some(e.resolution.name)
            )
          )
        case ReBatchVerificationResolution.ConfirmedAborted =>
          updateReBatch(state, reBatchId, env)(
            _.copy(
              reBatchPhase = CustodyReBatchPhaseNames.Aborted,
              verificationStatus = ReBatchVerificationStatusNames.Clear,
              resolution = Some(e.resolution.name)
            )
          )
      }
  }

  private def updateReBatch(
      state: ReadSideProjectionState,
      reBatchId: ReBatchId,
      env: ProjectionEnvelope
  )(fn: CustodyReBatchView => CustodyReBatchView): ReadSideProjectionState =
    state.custodyReBatches.get(reBatchId) match {
      case None => state
      case Some(current) =>
        val updated = fn(current).copy(updatedAtMillis = env.occurredAtMillis, lastGlobalSeq = env.globalSeq)
        state.copy(custodyReBatches = state.custodyReBatches.updated(reBatchId, updated))
    }

  private def nonEmptyOpt(raw: String): Option[String] =
    if (raw.trim.nonEmpty) Some(raw) else None
}

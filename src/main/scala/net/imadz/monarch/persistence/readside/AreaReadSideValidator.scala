package net.imadz.monarch.persistence.readside

import net.imadz.monarch.domain._
import net.imadz.monarch.persistence.equipment.EquipmentManagerEvent

/** Pure fail-closed precondition validator for all 9 canonical `EquipmentManagerEvent` variants (`R-21` / `R-22`). */
private[readside] object AreaReadSideValidator {

  def validate(
      state: ReadSideProjectionState,
      envelope: ProjectionEnvelope,
      areaId: AreaId,
      event: EquipmentManagerEvent
  ): Either[RejectCode, Unit] =
    if (areaId.value != envelope.aggregateId || !hasValidMaintenanceAudit(envelope, event)) {
      Left(CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionInvalidEnvelopeIdentity))
    } else if (!targetExists(state, areaId, event)) {
      Left(CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionTargetEntryNotFound))
    } else if (!storedFlagsConsistent(state, areaId, event)) {
      Left(CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionStoredFlagConflict))
    } else if (!validateNoDuplicate(state, areaId, event)) {
      Left(CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionDuplicateEntry))
    } else {
      validateQuantities(event)
    }

  private def hasValidMaintenanceAudit(envelope: ProjectionEnvelope, event: EquipmentManagerEvent): Boolean =
    event match {
      case ev: EquipmentManagerEvent.AreaMaintenanceDrainStarted =>
        matchesAudit(envelope, ev.operatorId, ev.reason)
      case ev: EquipmentManagerEvent.AreaMaintenanceResumed =>
        matchesAudit(envelope, ev.operatorId, ev.reason)
      case _ => true
    }

  private def matchesAudit(envelope: ProjectionEnvelope, operatorId: String, reason: String): Boolean =
    operatorId.trim.nonEmpty &&
      reason.trim.nonEmpty &&
      envelope.operatorId.contains(operatorId) &&
      envelope.reason.contains(reason)

  private def targetExists(
      state: ReadSideProjectionState,
      areaId: AreaId,
      event: EquipmentManagerEvent
  ): Boolean = event match {
    case _: EquipmentManagerEvent.AreaBatchRegistered | _: EquipmentManagerEvent.AreaGenerationSynced |
        _: EquipmentManagerEvent.AreaMaintenanceDrainStarted | _: EquipmentManagerEvent.AreaMaintenanceResumed =>
      true
    case other =>
      state.areas.get(areaId) match {
        case None => false
        case Some(area) => subEntryExists(state, area, other)
      }
  }

  private def subEntryExists(
      state: ReadSideProjectionState,
      area: EquipmentAreaView,
      event: EquipmentManagerEvent
  ): Boolean = event match {
    case ev: EquipmentManagerEvent.AreaBatchUnregistered =>
      area.queuedBatches.exists(_.processBatchId == ev.processBatchId)
    case ev: EquipmentManagerEvent.AreaBatchPulled =>
      area.queuedBatches.exists(_.processBatchId == ev.processBatchId)
    case ev: EquipmentManagerEvent.AreaGroupingLoaded =>
      ev.processBatchIds.nonEmpty &&
      ev.processBatchIds.distinct.size == ev.processBatchIds.size &&
      ev.processBatchIds.forall(pb => area.queuedBatches.exists(_.processBatchId == pb))
    case ev: EquipmentManagerEvent.AreaPrepareFailedAccounted =>
      AreaReadSideFolder.getActiveBatch(state, area.areaId, ev.equipmentAreaBatchId).isDefined
    case ev: EquipmentManagerEvent.AreaCapacityReleased =>
      AreaReadSideFolder.getActiveBatch(state, area.areaId, ev.equipmentAreaBatchId).isDefined
    case _: EquipmentManagerEvent.AreaBatchRegistered | _: EquipmentManagerEvent.AreaGenerationSynced |
        _: EquipmentManagerEvent.AreaMaintenanceDrainStarted | _: EquipmentManagerEvent.AreaMaintenanceResumed =>
      true
  }

  private def storedFlagsConsistent(
      state: ReadSideProjectionState,
      areaId: AreaId,
      event: EquipmentManagerEvent
  ): Boolean = event match {
    case ev: EquipmentManagerEvent.AreaBatchUnregistered =>
      checkQueuedBatchOrNegative(state, areaId, ev.processBatchId, ev.refundedItems, ev.refundedBytes)
    case ev: EquipmentManagerEvent.AreaBatchPulled =>
      checkQueuedBatchOrNegative(state, areaId, ev.processBatchId, ev.itemCount, ev.byteSize)
    case ev: EquipmentManagerEvent.AreaPrepareFailedAccounted =>
      checkPrepareFailedConsistency(state, areaId, ev)
    case ev: EquipmentManagerEvent.AreaCapacityReleased =>
      checkActiveBatchOrNegative(state, areaId, ev.equipmentAreaBatchId, ev.releasedItems, ev.releasedBytes)
    case _: EquipmentManagerEvent.AreaBatchRegistered | _: EquipmentManagerEvent.AreaGroupingLoaded |
        _: EquipmentManagerEvent.AreaGenerationSynced | _: EquipmentManagerEvent.AreaMaintenanceDrainStarted |
        _: EquipmentManagerEvent.AreaMaintenanceResumed =>
      true
  }

  private def checkQueuedBatchOrNegative(
      state: ReadSideProjectionState,
      areaId: AreaId,
      pbId: ProcessBatchId,
      items: Long,
      bytes: Long
  ): Boolean =
    if (items < 0L || bytes < 0L) true
    else matchQueuedBatch(state, areaId, pbId, items, bytes)

  private def checkActiveBatchOrNegative(
      state: ReadSideProjectionState,
      areaId: AreaId,
      eabId: EquipmentAreaBatchId,
      items: Long,
      bytes: Long
  ): Boolean =
    if (items < 0L || bytes < 0L) true
    else checkActiveAreaBatch(state, areaId, eabId, items, bytes)

  private def matchQueuedBatch(
      state: ReadSideProjectionState,
      areaId: AreaId,
      pbId: ProcessBatchId,
      items: Long,
      bytes: Long
  ): Boolean =
    state.areas.get(areaId).flatMap(_.queuedBatches.find(_.processBatchId == pbId)) match {
      case None => false
      case Some(row) => row.itemCount == items && row.byteSize == bytes
    }

  private def checkPrepareFailedConsistency(
      state: ReadSideProjectionState,
      areaId: AreaId,
      ev: EquipmentManagerEvent.AreaPrepareFailedAccounted
  ): Boolean =
    AreaReadSideFolder.getActiveBatch(state, areaId, ev.equipmentAreaBatchId) match {
      case None => false
      case Some(batch) => checkPrepareFailedAction(batch, ev.action)
    }

  private def checkPrepareFailedAction(batch: ActiveAreaBatchWitness, action: PrepareFailureAction): Boolean =
    action match {
      case PrepareFailureAction.ReleaseAndReturnSameStep(relItems, relBytes, _) =>
        matchesUnheldBatchOrNegative(batch, relItems, relBytes)
      case PrepareFailureAction.HoldForVerification(_, heldItems, heldBytes) =>
        matchesUnheldBatchOrNegative(batch, heldItems, heldBytes)
      case PrepareFailureAction.RedispatchInArea(_, _) =>
        !batch.heldForVerification
    }

  private def matchesUnheldBatchOrNegative(batch: ActiveAreaBatchWitness, items: Long, bytes: Long): Boolean =
    if (items < 0L || bytes < 0L) true
    else !batch.heldForVerification && items == batch.itemCount && bytes == batch.byteSize

  private def checkActiveAreaBatch(
      state: ReadSideProjectionState,
      areaId: AreaId,
      eabId: EquipmentAreaBatchId,
      items: Long,
      bytes: Long
  ): Boolean =
    AreaReadSideFolder.getActiveBatch(state, areaId, eabId) match {
      case None => false
      case Some(batch) => batch.itemCount == items && batch.byteSize == bytes
    }

  private def isProcessBatchInFlight(state: ReadSideProjectionState, areaId: AreaId, pbId: ProcessBatchId): Boolean =
    state.invariantWitness.activeAreaBatches.get(areaId) match {
      case None => false
      case Some(batches) => batches.values.exists(_.processBatchIds.contains(pbId))
    }

  private def validateNoDuplicate(
      state: ReadSideProjectionState,
      areaId: AreaId,
      event: EquipmentManagerEvent
  ): Boolean = event match {
    case ev: EquipmentManagerEvent.AreaBatchRegistered =>
      validateUniqueRegistered(state, areaId, ev.entry.processBatchId)
    case ev: EquipmentManagerEvent.AreaBatchPulled =>
      validateUniqueActiveEab(state, areaId, ev.equipmentAreaBatchId)
    case ev: EquipmentManagerEvent.AreaGroupingLoaded =>
      validateUniqueActiveEab(state, areaId, ev.equipmentAreaBatchId)
    case _: EquipmentManagerEvent.AreaBatchUnregistered | _: EquipmentManagerEvent.AreaPrepareFailedAccounted |
        _: EquipmentManagerEvent.AreaCapacityReleased | _: EquipmentManagerEvent.AreaGenerationSynced |
        _: EquipmentManagerEvent.AreaMaintenanceDrainStarted | _: EquipmentManagerEvent.AreaMaintenanceResumed =>
      true
  }

  private def validateUniqueRegistered(
      state: ReadSideProjectionState,
      areaId: AreaId,
      pbId: ProcessBatchId
  ): Boolean = {
    val notQueued = state.areas.get(areaId) match {
      case None => true
      case Some(area) => !area.queuedBatches.exists(_.processBatchId == pbId)
    }
    pbId.value.trim.nonEmpty && notQueued && !isProcessBatchInFlight(state, areaId, pbId)
  }

  private def validateUniqueActiveEab(
      state: ReadSideProjectionState,
      areaId: AreaId,
      eabId: EquipmentAreaBatchId
  ): Boolean =
    eabId.value.trim.nonEmpty && AreaReadSideFolder.getActiveBatch(state, areaId, eabId).isEmpty

  private def validateQuantities(event: EquipmentManagerEvent): Either[RejectCode, Unit] = event match {
    case ev: EquipmentManagerEvent.AreaBatchRegistered =>
      checkDims(ev.entry.itemCount < 0L, ev.entry.amountMinor < 0L, ev.entry.byteSize < 0L)
    case ev: EquipmentManagerEvent.AreaBatchUnregistered =>
      checkDims(ev.refundedItems < 0L, negAmt = false, ev.refundedBytes < 0L)
    case ev: EquipmentManagerEvent.AreaGroupingLoaded =>
      checkDims(ev.totalItems < 0L, negAmt = false, ev.totalBytes < 0L)
    case ev: EquipmentManagerEvent.AreaBatchPulled =>
      checkDims(ev.itemCount < 0L, negAmt = false, ev.byteSize < 0L)
    case ev: EquipmentManagerEvent.AreaPrepareFailedAccounted =>
      validatePrepareFailedQuantities(ev.action)
    case ev: EquipmentManagerEvent.AreaCapacityReleased =>
      checkDims(ev.releasedItems < 0L, negAmt = false, ev.releasedBytes < 0L)
    case _: EquipmentManagerEvent.AreaGenerationSynced | _: EquipmentManagerEvent.AreaMaintenanceDrainStarted |
        _: EquipmentManagerEvent.AreaMaintenanceResumed =>
      Right(())
  }

  private def validatePrepareFailedQuantities(action: PrepareFailureAction): Either[RejectCode, Unit] = action match {
    case PrepareFailureAction.ReleaseAndReturnSameStep(ri, rb, _) => checkDims(ri < 0L, negAmt = false, rb < 0L)
    case PrepareFailureAction.HoldForVerification(_, hi, hb) => checkDims(hi < 0L, negAmt = false, hb < 0L)
    case PrepareFailureAction.RedispatchInArea(_, _) => Right(())
  }

  private def checkDims(negItems: Boolean, negAmt: Boolean, negBytes: Boolean): Either[RejectCode, Unit] =
    if (negItems) Left(CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionNegativeItems))
    else if (negAmt) Left(CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionNegativeAmount))
    else if (negBytes) Left(CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionNegativeBytes))
    else Right(())
}

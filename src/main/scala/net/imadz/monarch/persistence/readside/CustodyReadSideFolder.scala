package net.imadz.monarch.persistence.readside

import net.imadz.monarch.domain._
import net.imadz.monarch.persistence.custody.{
  CustodyPartitionCap,
  CustodyPartitionId,
  CustodyPoolEvent,
  CustodyPoolId,
  CustodyPoolLifecycleEvent,
  CustodyPoolMaterialEvent,
  CustodyPoolPhaseNames,
  CustodyPoolReservationEvent,
  CustodyReBatchEvent,
  CustodySlotId,
  CustodySlotStateNames,
  DeliveryTransferEvent,
  DwellAlertLevel,
  ReBatchId,
  TransferId
}

/** Pure typed folder consuming canonical `CustodyPoolEvent` (14 variants, Protobuf-persisted) directly (`R-21` /
  * `R-22`, `CCN <= 10`, zero mirror event layer). Delegates validation to `CustodyReadSideValidator` and
  * transfer/rebatch folding to `TransferReBatchReadSideFolder`.
  */
private[readside] object CustodyReadSideFolder {

  def poolTimestamp(event: CustodyPoolEvent): Long = event match {
    case e: CustodyPoolLifecycleEvent => poolLifecycleTs(e)
    case e: CustodyPoolReservationEvent => poolReservationTs(e)
    case e: CustodyPoolMaterialEvent => poolMaterialTs(e)
  }

  private def poolLifecycleTs(event: CustodyPoolLifecycleEvent): Long = event match {
    case e: CustodyPoolEvent.CustodyPoolInitialized => e.atMillis
    case e: CustodyPoolEvent.CustodyPoolDrainStarted => e.atMillis
    case e: CustodyPoolEvent.CustodyPoolResumed => e.atMillis
    case e: CustodyPoolEvent.CustodyPoolClosed => e.atMillis
  }

  private def poolReservationTs(event: CustodyPoolReservationEvent): Long = event match {
    case e: CustodyPoolEvent.CustodySlotReserved => e.reservation.reservedAtMillis
    case e: CustodyPoolEvent.CustodyReservationRenewed => e.atMillis
    case e: CustodyPoolEvent.CustodyReservationCancelled => e.atMillis
    case e: CustodyPoolEvent.CustodyReservationExpired => e.atMillis
  }

  private def poolMaterialTs(event: CustodyPoolMaterialEvent): Long = event match {
    case e: CustodyPoolEvent.CustodyEntryDeposited => e.storedAtMillis
    case e: CustodyPoolEvent.CustodyEntryWithdrawn => e.atMillis
    case e: CustodyPoolEvent.CustodyEntryLockedForReBatch => e.atMillis
    case e: CustodyPoolEvent.CustodyReBatchLockReleased => e.atMillis
    case e: CustodyPoolEvent.CustodyLockedEntryConsumed => e.atMillis
    case e: CustodyPoolEvent.CustodyDwellAlertEscalated => e.atMillis
  }

  def poolAuditMeta(event: CustodyPoolEvent): (Option[String], Option[String]) = event match {
    case e: CustodyPoolEvent.CustodyPoolInitialized => (Some(e.operatorId), Some(e.reason))
    case e: CustodyPoolEvent.CustodyPoolDrainStarted => (Some(e.operatorId), Some(e.reason))
    case e: CustodyPoolEvent.CustodyPoolResumed => (Some(e.operatorId), Some(e.reason))
    case e: CustodyPoolEvent.CustodyPoolClosed => (Some(e.operatorId), Some(e.reason))
    case _: CustodyPoolReservationEvent | _: CustodyPoolMaterialEvent => (None, None)
  }

  def resolvePoolCorrelationId(poolId: CustodyPoolId, event: CustodyPoolEvent): String = event match {
    case e: CustodyPoolEvent.CustodySlotReserved if e.reservation.workOrderId.value.trim.nonEmpty =>
      e.reservation.workOrderId.value
    case e: CustodyPoolEvent.CustodyEntryDeposited if e.workOrderId.value.trim.nonEmpty =>
      e.workOrderId.value
    case e: CustodyPoolEvent.CustodyEntryLockedForReBatch if e.workOrderId.value.trim.nonEmpty =>
      e.workOrderId.value
    case _: CustodyPoolLifecycleEvent | _: CustodyPoolReservationEvent | _: CustodyPoolMaterialEvent =>
      poolId.value
  }

  def extractPoolTimelineRefs(
      state: ReadSideProjectionState,
      poolId: CustodyPoolId,
      event: CustodyPoolEvent
  ): (Option[String], Option[String], Option[String], Option[String], Option[String], Option[String]) = {
    val areaOpt = state.custodyPools.get(poolId).flatMap(_.boundAreaId).map(_.value).filter(_.trim.nonEmpty)
    event match {
      case e: CustodyPoolEvent.CustodySlotReserved =>
        (
          nonEmptyOpt(e.reservation.workOrderId.value),
          nonEmptyOpt(e.reservation.originalLotId.value),
          nonEmptyOpt(e.reservation.lotId.value),
          None,
          areaOpt,
          None
        )
      case e: CustodyPoolEvent.CustodyEntryDeposited =>
        (
          nonEmptyOpt(e.workOrderId.value),
          nonEmptyOpt(e.originalLotId.value),
          nonEmptyOpt(e.lotId.value),
          None,
          areaOpt,
          None
        )
      case e: CustodyPoolEvent.CustodyEntryLockedForReBatch =>
        (nonEmptyOpt(e.workOrderId.value), None, None, None, areaOpt, None)
      case e: CustodyPoolEvent.CustodyPoolInitialized =>
        (None, None, None, None, e.boundAreaId.map(_.value).filter(_.trim.nonEmpty), None)
      case _: CustodyPoolLifecycleEvent | _: CustodyPoolReservationEvent | _: CustodyPoolMaterialEvent =>
        (None, None, None, None, areaOpt, None)
    }
  }

  def validatePool(
      state: ReadSideProjectionState,
      envelope: ProjectionEnvelope,
      poolId: CustodyPoolId,
      event: CustodyPoolEvent
  ): Either[RejectCode, Unit] =
    CustodyReadSideValidator.validatePool(state, envelope, poolId, event)

  def foldPool(
      state: ReadSideProjectionState,
      env: ProjectionEnvelope,
      poolId: CustodyPoolId,
      event: CustodyPoolEvent
  ): ReadSideProjectionState = event match {
    case e: CustodyPoolLifecycleEvent => foldPoolLifecycle(state, env, poolId, e)
    case e: CustodyPoolReservationEvent => foldPoolReservation(state, env, poolId, e)
    case e: CustodyPoolMaterialEvent => foldPoolMaterial(state, env, poolId, e)
  }

  private def foldPoolLifecycle(
      state: ReadSideProjectionState,
      env: ProjectionEnvelope,
      poolId: CustodyPoolId,
      event: CustodyPoolLifecycleEvent
  ): ReadSideProjectionState = event match {
    case e: CustodyPoolEvent.CustodyPoolInitialized =>
      val partitions = e.partitionCaps.toVector
        .sortBy(_._1.value)
        .map { case (partId, cap: CustodyPartitionCap) =>
          CustodyPartitionRow(partId, cap.maxBatchSlots, cap.maxTotalItems, 0L, 0L, 0L, 0L, 0L, 0L)
        }
      val view = CustodyPoolView(
        poolId = e.poolId,
        zoneKind = e.zoneKind.name,
        boundAreaId = e.boundAreaId,
        poolPhase = CustodyPoolPhaseNames.Active,
        maxBatchSlots = e.maxBatchSlots,
        maxTotalItems = e.maxTotalItems,
        occupiedSlots = 0L,
        reservedSlots = 0L,
        occupiedItems = 0L,
        reservedItems = 0L,
        occupiedAmountMinor = 0L,
        reservedAmountMinor = 0L,
        partitions = partitions,
        entries = Vector.empty,
        updatedAtMillis = env.occurredAtMillis,
        lastGlobalSeq = env.globalSeq,
        auditOperatorId = Some(e.operatorId),
        auditReason = Some(e.reason)
      )
      state.copy(custodyPools = state.custodyPools.updated(poolId, view))
    case e: CustodyPoolEvent.CustodyPoolDrainStarted =>
      updatePoolPhase(state, env, poolId, CustodyPoolPhaseNames.Draining, e.operatorId, e.reason)
    case e: CustodyPoolEvent.CustodyPoolResumed =>
      updatePoolPhase(state, env, poolId, CustodyPoolPhaseNames.Active, e.operatorId, e.reason)
    case e: CustodyPoolEvent.CustodyPoolClosed =>
      updatePoolPhase(state, env, poolId, CustodyPoolPhaseNames.Closed, e.operatorId, e.reason)
  }

  private def updatePoolPhase(
      state: ReadSideProjectionState,
      env: ProjectionEnvelope,
      poolId: CustodyPoolId,
      phase: String,
      operatorId: String,
      reason: String
  ): ReadSideProjectionState =
    state.custodyPools.get(poolId) match {
      case None => state
      case Some(pool) =>
        val updated = pool.copy(
          poolPhase = phase,
          updatedAtMillis = env.occurredAtMillis,
          lastGlobalSeq = env.globalSeq,
          auditOperatorId = Some(operatorId),
          auditReason = Some(reason)
        )
        state.copy(custodyPools = state.custodyPools.updated(poolId, updated))
    }

  private def foldPoolReservation(
      state: ReadSideProjectionState,
      env: ProjectionEnvelope,
      poolId: CustodyPoolId,
      event: CustodyPoolReservationEvent
  ): ReadSideProjectionState =
    state.custodyPools.get(poolId) match {
      case None => state
      case Some(pool) =>
        val updated = event match {
          case e: CustodyPoolEvent.CustodySlotReserved =>
            val r = e.reservation
            val row = CustodyEntryRow(
              slotId = r.slotId,
              partitionId = r.partitionId,
              processBatchId = r.processBatchId,
              workOrderId = r.workOrderId,
              lotId = r.lotId,
              originalLotId = r.originalLotId,
              entryId = None,
              reservationId = r.reservationId,
              itemCount = r.itemCount,
              amountMinor = r.amountMinor,
              slotState = CustodySlotStateNames.Reserved,
              dwellAlertLevel = DwellAlertLevel.NoneName,
              storedAtMillis = None,
              reservationExpiresAtMillis = Some(r.leaseExpiresAtMillis)
            )
            applyPartitionDelta(pool, r.partitionId, 0L, 1L, 0L, r.itemCount, 0L, r.amountMinor)
              .copy(
                entries = pool.entries.filterNot(_.slotId == r.slotId) :+ row,
                updatedAtMillis = env.occurredAtMillis,
                lastGlobalSeq = env.globalSeq
              )
          case e: CustodyPoolEvent.CustodyReservationRenewed =>
            val nextEntries = pool.entries.map { row =>
              if (row.slotId == e.slotId && row.reservationId == e.reservationId)
                row.copy(reservationExpiresAtMillis = Some(e.newLeaseExpiresAtMillis))
              else row
            }
            pool.copy(entries = nextEntries, updatedAtMillis = env.occurredAtMillis, lastGlobalSeq = env.globalSeq)
          case e: CustodyPoolEvent.CustodyReservationCancelled =>
            releaseCancelledReservation(pool, e, env)
          case e: CustodyPoolEvent.CustodyReservationExpired =>
            releaseExpiredReservation(pool, e, env)
        }
        state.copy(custodyPools = state.custodyPools.updated(poolId, updated))
    }

  private def releaseCancelledReservation(
      pool: CustodyPoolView,
      e: CustodyPoolEvent.CustodyReservationCancelled,
      env: ProjectionEnvelope
  ): CustodyPoolView =
    releaseReservedSlot(pool, e.slotId, e.partitionId, e.releasedItemCount, e.releasedAmountMinor, env)

  private def releaseExpiredReservation(
      pool: CustodyPoolView,
      e: CustodyPoolEvent.CustodyReservationExpired,
      env: ProjectionEnvelope
  ): CustodyPoolView =
    releaseReservedSlot(pool, e.slotId, e.partitionId, e.releasedItemCount, e.releasedAmountMinor, env)

  private def releaseReservedSlot(
      pool: CustodyPoolView,
      slotId: CustodySlotId,
      partitionId: CustodyPartitionId,
      items: Long,
      amountMinor: Long,
      env: ProjectionEnvelope
  ): CustodyPoolView =
    applyPartitionDelta(pool, partitionId, 0L, -1L, 0L, -items, 0L, -amountMinor)
      .copy(
        entries = pool.entries.filterNot(_.slotId == slotId),
        updatedAtMillis = env.occurredAtMillis,
        lastGlobalSeq = env.globalSeq
      )

  private def foldPoolMaterial(
      state: ReadSideProjectionState,
      env: ProjectionEnvelope,
      poolId: CustodyPoolId,
      event: CustodyPoolMaterialEvent
  ): ReadSideProjectionState =
    state.custodyPools.get(poolId) match {
      case None => state
      case Some(pool) =>
        val updated = event match {
          case e: CustodyPoolEvent.CustodyEntryDeposited =>
            val priorRes = pool.entries.find(_.slotId == e.slotId)
            val resItems = priorRes.map(_.itemCount).getOrElse(e.itemCount)
            val resAmt = priorRes.map(_.amountMinor).getOrElse(e.amountMinor)
            val depositedRow = CustodyEntryRow(
              slotId = e.slotId,
              partitionId = e.partitionId,
              processBatchId = e.processBatchId,
              workOrderId = e.workOrderId,
              lotId = e.lotId,
              originalLotId = e.originalLotId,
              entryId = Some(e.entryId),
              reservationId = e.reservationId,
              itemCount = e.itemCount,
              amountMinor = e.amountMinor,
              slotState = CustodySlotStateNames.Occupied,
              dwellAlertLevel = DwellAlertLevel.NoneName,
              storedAtMillis = Some(e.storedAtMillis),
              reservationExpiresAtMillis = None
            )
            applyPartitionDelta(
              pool,
              e.partitionId,
              occSlotsD = 1L,
              resSlotsD = -1L,
              occItemsD = e.itemCount,
              resItemsD = -resItems,
              occAmtD = e.amountMinor,
              resAmtD = -resAmt
            ).copy(
              entries = pool.entries.filterNot(_.slotId == e.slotId) :+ depositedRow,
              updatedAtMillis = env.occurredAtMillis,
              lastGlobalSeq = env.globalSeq
            )
          case e: CustodyPoolEvent.CustodyEntryWithdrawn =>
            releaseMaterialEntry(pool, e.slotId, e.partitionId, e.withdrawnItemCount, e.withdrawnAmountMinor, env)
          case e: CustodyPoolEvent.CustodyEntryLockedForReBatch =>
            mapSlotEntry(pool, e.slotId, env)(
              _.copy(slotState = CustodySlotStateNames.LockedForReBatch, reBatchId = Some(e.reBatchId))
            )
          case e: CustodyPoolEvent.CustodyReBatchLockReleased =>
            mapSlotEntry(pool, e.slotId, env)(_.copy(slotState = CustodySlotStateNames.Occupied, reBatchId = None))
          case e: CustodyPoolEvent.CustodyLockedEntryConsumed =>
            releaseMaterialEntry(pool, e.slotId, e.partitionId, e.consumedItemCount, e.consumedAmountMinor, env)
          case e: CustodyPoolEvent.CustodyDwellAlertEscalated =>
            mapSlotEntry(pool, e.slotId, env)(_.copy(dwellAlertLevel = e.newLevel.name))
        }
        state.copy(custodyPools = state.custodyPools.updated(poolId, updated))
    }

  private def releaseMaterialEntry(
      pool: CustodyPoolView,
      slotId: CustodySlotId,
      partitionId: CustodyPartitionId,
      items: Long,
      amountMinor: Long,
      env: ProjectionEnvelope
  ): CustodyPoolView =
    applyPartitionDelta(pool, partitionId, -1L, 0L, -items, 0L, -amountMinor, 0L)
      .copy(
        entries = pool.entries.filterNot(_.slotId == slotId),
        updatedAtMillis = env.occurredAtMillis,
        lastGlobalSeq = env.globalSeq
      )

  private def mapSlotEntry(
      pool: CustodyPoolView,
      slotId: CustodySlotId,
      env: ProjectionEnvelope
  )(fn: CustodyEntryRow => CustodyEntryRow): CustodyPoolView =
    pool.copy(
      entries = pool.entries.map(r => if (r.slotId == slotId) fn(r) else r),
      updatedAtMillis = env.occurredAtMillis,
      lastGlobalSeq = env.globalSeq
    )

  private def applyPartitionDelta(
      pool: CustodyPoolView,
      partitionId: CustodyPartitionId,
      occSlotsD: Long,
      resSlotsD: Long,
      occItemsD: Long,
      resItemsD: Long,
      occAmtD: Long,
      resAmtD: Long
  ): CustodyPoolView = {
    val nextParts = pool.partitions.map { p =>
      if (p.partitionId == partitionId) {
        p.copy(
          occupiedSlots = Math.addExact(p.occupiedSlots, occSlotsD),
          reservedSlots = Math.addExact(p.reservedSlots, resSlotsD),
          occupiedItems = Math.addExact(p.occupiedItems, occItemsD),
          reservedItems = Math.addExact(p.reservedItems, resItemsD),
          occupiedAmountMinor = Math.addExact(p.occupiedAmountMinor, occAmtD),
          reservedAmountMinor = Math.addExact(p.reservedAmountMinor, resAmtD)
        )
      } else p
    }
    pool.copy(
      occupiedSlots = Math.addExact(pool.occupiedSlots, occSlotsD),
      reservedSlots = Math.addExact(pool.reservedSlots, resSlotsD),
      occupiedItems = Math.addExact(pool.occupiedItems, occItemsD),
      reservedItems = Math.addExact(pool.reservedItems, resItemsD),
      occupiedAmountMinor = Math.addExact(pool.occupiedAmountMinor, occAmtD),
      reservedAmountMinor = Math.addExact(pool.reservedAmountMinor, resAmtD),
      partitions = nextParts
    )
  }

  private def nonEmptyOpt(raw: String): Option[String] =
    if (raw.trim.nonEmpty) Some(raw) else None

  def validateTransfer(
      state: ReadSideProjectionState,
      envelope: ProjectionEnvelope,
      transferId: TransferId,
      event: DeliveryTransferEvent
  ): Either[RejectCode, Unit] =
    TransferReBatchReadSideFolder.validateTransfer(state, envelope, transferId, event)

  def foldTransfer(
      state: ReadSideProjectionState,
      env: ProjectionEnvelope,
      transferId: TransferId,
      event: DeliveryTransferEvent
  ): ReadSideProjectionState =
    TransferReBatchReadSideFolder.foldTransfer(state, env, transferId, event)

  def validateReBatch(
      state: ReadSideProjectionState,
      envelope: ProjectionEnvelope,
      reBatchId: ReBatchId,
      event: CustodyReBatchEvent
  ): Either[RejectCode, Unit] =
    TransferReBatchReadSideFolder.validateReBatch(state, envelope, reBatchId, event)

  def foldReBatch(
      state: ReadSideProjectionState,
      env: ProjectionEnvelope,
      reBatchId: ReBatchId,
      event: CustodyReBatchEvent
  ): ReadSideProjectionState =
    TransferReBatchReadSideFolder.foldReBatch(state, env, reBatchId, event)
}

package net.imadz.monarch.persistence.readside

import net.imadz.monarch.domain._
import net.imadz.monarch.persistence.custody.{
  CustodyEntryId,
  CustodyPartitionId,
  CustodyPoolEvent,
  CustodyPoolId,
  CustodyPoolLifecycleEvent,
  CustodyPoolMaterialEvent,
  CustodyPoolPhaseNames,
  CustodyPoolReservationEvent,
  CustodyReservationId,
  CustodySlotId,
  CustodySlotStateNames,
  DwellAlertLevel,
  ReservedSlot
}
import net.imadz.monarch.persistence.readside.SpatialConservationHelper.safeAdd

/** Fail-closed envelope, phase, identity, uniqueness, monotonicity, and stored-field parity validator for
  * `CustodyPoolEvent` (14 variants, `R-14`, `R-17`, `R-21`, `R-32`, `R-34`, `CCN <= 10`).
  */
private[readside] object CustodyReadSideValidator {

  private val InvalidIdentityErr: RejectCode =
    CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionInvalidEnvelopeIdentity)
  private val DuplicateEntryErr: RejectCode =
    CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionDuplicateEntry)
  private val FlagConflictErr: RejectCode =
    CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionStoredFlagConflict)
  private val TargetNotFoundErr: RejectCode =
    CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionTargetEntryNotFound)
  private val ZeroItemsErr: RejectCode =
    CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionZeroItemBatchForbidden)
  private val NegativeAmountErr: RejectCode =
    CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionNegativeAmount)
  private val InvalidTsErr: RejectCode =
    CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionInvalidTimestamp)
  private val EntityMismatchErr: RejectCode =
    CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionEntityIdentityMismatch)

  def validatePool(
      state: ReadSideProjectionState,
      envelope: ProjectionEnvelope,
      poolId: CustodyPoolId,
      event: CustodyPoolEvent
  ): Either[RejectCode, Unit] = {
    val evPoolId = eventPoolId(event)
    if (poolId.value != envelope.aggregateId || poolId.value.trim.isEmpty || evPoolId != poolId) {
      Left(InvalidIdentityErr)
    } else {
      event match {
        case e: CustodyPoolLifecycleEvent => validatePoolLifecycle(state, envelope, poolId, e)
        case e: CustodyPoolReservationEvent => validatePoolReservation(state, poolId, e)
        case e: CustodyPoolMaterialEvent => validatePoolMaterial(state, poolId, e)
      }
    }
  }

  private def eventPoolId(event: CustodyPoolEvent): CustodyPoolId = event match {
    case e: CustodyPoolLifecycleEvent => lifecyclePoolId(e)
    case e: CustodyPoolReservationEvent => reservationPoolId(e)
    case e: CustodyPoolMaterialEvent => materialPoolId(e)
  }

  private def lifecyclePoolId(event: CustodyPoolLifecycleEvent): CustodyPoolId = event match {
    case e: CustodyPoolEvent.CustodyPoolInitialized => e.poolId
    case e: CustodyPoolEvent.CustodyPoolDrainStarted => e.poolId
    case e: CustodyPoolEvent.CustodyPoolResumed => e.poolId
    case e: CustodyPoolEvent.CustodyPoolClosed => e.poolId
  }

  private def reservationPoolId(event: CustodyPoolReservationEvent): CustodyPoolId = event match {
    case e: CustodyPoolEvent.CustodySlotReserved => e.poolId
    case e: CustodyPoolEvent.CustodyReservationRenewed => e.poolId
    case e: CustodyPoolEvent.CustodyReservationCancelled => e.poolId
    case e: CustodyPoolEvent.CustodyReservationExpired => e.poolId
  }

  private def materialPoolId(event: CustodyPoolMaterialEvent): CustodyPoolId = event match {
    case e: CustodyPoolEvent.CustodyEntryDeposited => e.poolId
    case e: CustodyPoolEvent.CustodyEntryWithdrawn => e.poolId
    case e: CustodyPoolEvent.CustodyEntryLockedForReBatch => e.poolId
    case e: CustodyPoolEvent.CustodyReBatchLockReleased => e.poolId
    case e: CustodyPoolEvent.CustodyLockedEntryConsumed => e.poolId
    case e: CustodyPoolEvent.CustodyDwellAlertEscalated => e.poolId
  }

  private def validateAuditEnvelope(
      envelope: ProjectionEnvelope,
      operatorId: String,
      reason: String
  ): Either[RejectCode, Unit] = {
    val opMatches = envelope.operatorId.contains(operatorId)
    val reasonMatches = envelope.reason.contains(reason)
    if (operatorId.trim.nonEmpty && reason.trim.nonEmpty && opMatches && reasonMatches) Right(())
    else Left(InvalidIdentityErr)
  }

  // --- Lifecycle Events (4) ---

  private def validatePoolLifecycle(
      state: ReadSideProjectionState,
      envelope: ProjectionEnvelope,
      poolId: CustodyPoolId,
      event: CustodyPoolLifecycleEvent
  ): Either[RejectCode, Unit] = event match {
    case e: CustodyPoolEvent.CustodyPoolInitialized => validatePoolInitialized(state, envelope, poolId, e)
    case e: CustodyPoolEvent.CustodyPoolDrainStarted =>
      validateLifecyclePhase(state, envelope, poolId, e.operatorId, e.reason, CustodyPoolPhaseNames.Active)
    case e: CustodyPoolEvent.CustodyPoolResumed =>
      validateLifecyclePhase(state, envelope, poolId, e.operatorId, e.reason, CustodyPoolPhaseNames.Draining)
    case e: CustodyPoolEvent.CustodyPoolClosed => validatePoolClosed(state, envelope, poolId, e)
  }

  private def validatePoolInitialized(
      state: ReadSideProjectionState,
      envelope: ProjectionEnvelope,
      poolId: CustodyPoolId,
      e: CustodyPoolEvent.CustodyPoolInitialized
  ): Either[RejectCode, Unit] =
    for {
      _ <- validateAuditEnvelope(envelope, e.operatorId, e.reason)
      _ <- if (state.custodyPools.contains(poolId)) Left(DuplicateEntryErr) else Right(())
      _ <- validateInitAreaBinding(e)
      _ <- validateInitCaps(e)
    } yield ()

  private def validateInitAreaBinding(e: CustodyPoolEvent.CustodyPoolInitialized): Either[RejectCode, Unit] = {
    val areaOk = e.boundAreaId match {
      case Some(a) => e.zoneKind.requiresBoundArea && a.value.trim.nonEmpty
      case None => !e.zoneKind.requiresBoundArea
    }
    if (areaOk) Right(()) else Left(InvalidIdentityErr)
  }

  private def validateInitCaps(e: CustodyPoolEvent.CustodyPoolInitialized): Either[RejectCode, Unit] = {
    val hasBlankPartId = e.partitionCaps.keys.exists(_.value.trim.isEmpty)
    val badGlobal = e.maxBatchSlots < 1L || e.maxTotalItems < 1L || e.partitionCaps.isEmpty
    val badPart = e.partitionCaps.values.exists { cap =>
      cap.maxBatchSlots < 1L || cap.maxTotalItems < 1L ||
      cap.maxBatchSlots > e.maxBatchSlots || cap.maxTotalItems > e.maxTotalItems
    }
    if (hasBlankPartId) Left(InvalidIdentityErr)
    else if (badGlobal || badPart) Left(FlagConflictErr)
    else Right(())
  }

  private def validateLifecyclePhase(
      state: ReadSideProjectionState,
      envelope: ProjectionEnvelope,
      poolId: CustodyPoolId,
      operatorId: String,
      reason: String,
      expectedPhase: String
  ): Either[RejectCode, Unit] =
    for {
      _ <- validateAuditEnvelope(envelope, operatorId, reason)
      pool <- requirePoolExists(state, poolId)
      _ <- if (pool.poolPhase == expectedPhase) Right(()) else Left(FlagConflictErr)
    } yield ()

  private def validatePoolClosed(
      state: ReadSideProjectionState,
      envelope: ProjectionEnvelope,
      poolId: CustodyPoolId,
      e: CustodyPoolEvent.CustodyPoolClosed
  ): Either[RejectCode, Unit] =
    for {
      _ <- validateAuditEnvelope(envelope, e.operatorId, e.reason)
      pool <- requirePoolExists(state, poolId)
      _ <-
        if (
          pool.poolPhase == CustodyPoolPhaseNames.Draining &&
          SpatialPoolStructuralChecks.isPoolClosedClean(pool)
        ) Right(())
        else Left(FlagConflictErr)
    } yield ()

  private def requirePoolExists(
      state: ReadSideProjectionState,
      poolId: CustodyPoolId
  ): Either[RejectCode, CustodyPoolView] =
    state.custodyPools.get(poolId).toRight(TargetNotFoundErr)

  private def requirePoolNotClosed(pool: CustodyPoolView): Either[RejectCode, Unit] =
    if (pool.poolPhase == CustodyPoolPhaseNames.Closed) Left(FlagConflictErr) else Right(())

  // --- Reservation Events (4) ---

  private def validatePoolReservation(
      state: ReadSideProjectionState,
      poolId: CustodyPoolId,
      event: CustodyPoolReservationEvent
  ): Either[RejectCode, Unit] =
    requirePoolExists(state, poolId).flatMap { pool =>
      event match {
        case e: CustodyPoolEvent.CustodySlotReserved => validateSlotReserved(pool, e.reservation)
        case e: CustodyPoolEvent.CustodyReservationRenewed => validateReservationRenewed(pool, e)
        case e: CustodyPoolEvent.CustodyReservationCancelled => validateReservationCancelled(pool, e)
        case e: CustodyPoolEvent.CustodyReservationExpired => validateReservationExpired(pool, e)
      }
    }

  private def validateSlotReserved(pool: CustodyPoolView, r: ReservedSlot): Either[RejectCode, Unit] =
    if (pool.poolPhase != CustodyPoolPhaseNames.Active) Left(FlagConflictErr)
    else if (hasBlankReservationIds(r)) Left(InvalidIdentityErr)
    else if (r.itemCount <= 0L) Left(ZeroItemsErr)
    else if (r.amountMinor < 0L) Left(NegativeAmountErr)
    else if (r.reservedAtMillis <= 0L || r.leaseExpiresAtMillis <= r.reservedAtMillis) Left(InvalidTsErr)
    else if (hasDuplicateReservedIdentity(pool, r)) Left(DuplicateEntryErr)
    else validateReservedPartitionAndOverflow(pool, r)

  private def hasBlankReservationIds(r: ReservedSlot): Boolean =
    r.slotId.value.trim.isEmpty ||
      r.partitionId.value.trim.isEmpty ||
      r.reservationId.value.trim.isEmpty ||
      r.processBatchId.value.trim.isEmpty ||
      r.workOrderId.value.trim.isEmpty ||
      r.lotId.value.trim.isEmpty ||
      r.originalLotId.value.trim.isEmpty

  private def hasDuplicateReservedIdentity(pool: CustodyPoolView, r: ReservedSlot): Boolean =
    pool.entries.exists(e =>
      e.slotId == r.slotId || e.reservationId == r.reservationId || e.processBatchId == r.processBatchId
    )

  private def validateReservedPartitionAndOverflow(pool: CustodyPoolView, r: ReservedSlot): Either[RejectCode, Unit] =
    pool.partitions.find(_.partitionId == r.partitionId) match {
      case None => Left(TargetNotFoundErr)
      case Some(part) =>
        val poolSafe = countersSafeForReservation(
          pool.occupiedSlots,
          pool.reservedSlots,
          pool.occupiedItems,
          pool.reservedItems,
          pool.occupiedAmountMinor,
          pool.reservedAmountMinor,
          r.itemCount,
          r.amountMinor
        )
        val partSafe = countersSafeForReservation(
          part.occupiedSlots,
          part.reservedSlots,
          part.occupiedItems,
          part.reservedItems,
          part.occupiedAmountMinor,
          part.reservedAmountMinor,
          r.itemCount,
          r.amountMinor
        )
        if (poolSafe && partSafe) Right(()) else Left(FlagConflictErr)
    }

  private def countersSafeForReservation(
      occSlots: Long,
      resSlots: Long,
      occItems: Long,
      resItems: Long,
      occAmt: Long,
      resAmt: Long,
      deltaItems: Long,
      deltaAmt: Long
  ): Boolean =
    safeAdd(resSlots, 1L).flatMap(safeAdd(occSlots, _)).isDefined &&
      safeAdd(resItems, deltaItems).flatMap(safeAdd(occItems, _)).isDefined &&
      safeAdd(resAmt, deltaAmt).flatMap(safeAdd(occAmt, _)).isDefined

  private def validateReservationRenewed(
      pool: CustodyPoolView,
      e: CustodyPoolEvent.CustodyReservationRenewed
  ): Either[RejectCode, Unit] =
    for {
      _ <- requirePoolNotClosed(pool)
      row <- findReservedSlot(pool, e.slotId, e.reservationId)
      _ <- if (e.processBatchId == row.processBatchId) Right(()) else Left(EntityMismatchErr)
      _ <-
        if (
          e.atMillis > 0L &&
          e.newLeaseExpiresAtMillis > e.atMillis &&
          row.reservationExpiresAtMillis.exists(cur => cur > 0L && e.newLeaseExpiresAtMillis >= cur)
        ) Right(())
        else Left(InvalidTsErr)
    } yield ()

  private def validateReservationCancelled(
      pool: CustodyPoolView,
      e: CustodyPoolEvent.CustodyReservationCancelled
  ): Either[RejectCode, Unit] =
    if (e.reason.trim.isEmpty) Left(InvalidIdentityErr)
    else
      validateReservationRelease(
        pool,
        e.slotId,
        e.reservationId,
        e.partitionId,
        e.processBatchId,
        e.releasedItemCount,
        e.releasedAmountMinor
      )

  private def validateReservationExpired(
      pool: CustodyPoolView,
      e: CustodyPoolEvent.CustodyReservationExpired
  ): Either[RejectCode, Unit] =
    validateReservationRelease(
      pool,
      e.slotId,
      e.reservationId,
      e.partitionId,
      e.processBatchId,
      e.releasedItemCount,
      e.releasedAmountMinor
    )

  private def validateReservationRelease(
      pool: CustodyPoolView,
      slotId: CustodySlotId,
      reservationId: CustodyReservationId,
      partitionId: CustodyPartitionId,
      processBatchId: ProcessBatchId,
      items: Long,
      amountMinor: Long
  ): Either[RejectCode, Unit] =
    for {
      _ <- requirePoolNotClosed(pool)
      _ <- validatePositiveItemsAndNonNegAmount(items, amountMinor)
      row <- findReservedSlot(pool, slotId, reservationId)
      _ <- requireRowParity(row, partitionId, processBatchId, items, amountMinor)
    } yield ()

  private def findReservedSlot(
      pool: CustodyPoolView,
      slotId: CustodySlotId,
      reservationId: CustodyReservationId
  ): Either[RejectCode, CustodyEntryRow] =
    pool.entries
      .find(e =>
        e.slotId == slotId && e.reservationId == reservationId && e.slotState == CustodySlotStateNames.Reserved
      )
      .toRight(TargetNotFoundErr)

  // --- Material Events (6) ---

  private def validatePoolMaterial(
      state: ReadSideProjectionState,
      poolId: CustodyPoolId,
      event: CustodyPoolMaterialEvent
  ): Either[RejectCode, Unit] =
    requirePoolExists(state, poolId).flatMap { pool =>
      event match {
        case e: CustodyPoolEvent.CustodyEntryDeposited => validateEntryDeposited(pool, e)
        case e: CustodyPoolEvent.CustodyEntryWithdrawn => validateEntryWithdrawn(pool, e)
        case e: CustodyPoolEvent.CustodyEntryLockedForReBatch => validateLockForReBatch(pool, e)
        case e: CustodyPoolEvent.CustodyReBatchLockReleased => validateReleaseReBatchLock(pool, e)
        case e: CustodyPoolEvent.CustodyLockedEntryConsumed => validateLockedEntryConsumed(pool, e)
        case e: CustodyPoolEvent.CustodyDwellAlertEscalated => validateDwellAlertEscalated(pool, e)
      }
    }

  private def validateEntryDeposited(
      pool: CustodyPoolView,
      e: CustodyPoolEvent.CustodyEntryDeposited
  ): Either[RejectCode, Unit] =
    for {
      _ <- requirePoolNotClosed(pool)
      _ <- if (hasBlankDepositIds(e)) Left(InvalidIdentityErr) else Right(())
      _ <- validatePositiveItemsAndNonNegAmount(e.itemCount, e.amountMinor)
      _ <- if (e.storedAtMillis <= 0L) Left(InvalidTsErr) else Right(())
      _ <- if (pool.entries.exists(_.entryId.contains(e.entryId))) Left(DuplicateEntryErr) else Right(())
      row <- findReservedSlot(pool, e.slotId, e.reservationId)
      _ <- requireDepositParity(row, e)
      _ <- validateDepositOverflow(pool, e)
    } yield ()

  private def hasBlankDepositIds(e: CustodyPoolEvent.CustodyEntryDeposited): Boolean =
    e.entryId.value.trim.isEmpty ||
      e.processBatchId.value.trim.isEmpty ||
      e.workOrderId.value.trim.isEmpty ||
      e.lotId.value.trim.isEmpty ||
      e.originalLotId.value.trim.isEmpty ||
      e.custodyKey.value.trim.isEmpty

  private def requireDepositParity(
      row: CustodyEntryRow,
      e: CustodyPoolEvent.CustodyEntryDeposited
  ): Either[RejectCode, Unit] =
    if (
      row.partitionId == e.partitionId &&
      row.processBatchId == e.processBatchId &&
      row.workOrderId == e.workOrderId &&
      row.lotId == e.lotId &&
      row.originalLotId == e.originalLotId &&
      row.itemCount == e.itemCount &&
      row.amountMinor == e.amountMinor
    ) Right(())
    else Left(FlagConflictErr)

  private def validateDepositOverflow(
      pool: CustodyPoolView,
      e: CustodyPoolEvent.CustodyEntryDeposited
  ): Either[RejectCode, Unit] =
    pool.partitions.find(_.partitionId == e.partitionId) match {
      case None => Left(TargetNotFoundErr)
      case Some(part) =>
        val poolSafe =
          safeAdd(pool.occupiedSlots, 1L).isDefined &&
            safeAdd(pool.occupiedItems, e.itemCount).isDefined &&
            safeAdd(pool.occupiedAmountMinor, e.amountMinor).isDefined
        val partSafe =
          safeAdd(part.occupiedSlots, 1L).isDefined &&
            safeAdd(part.occupiedItems, e.itemCount).isDefined &&
            safeAdd(part.occupiedAmountMinor, e.amountMinor).isDefined
        if (poolSafe && partSafe) Right(()) else Left(FlagConflictErr)
    }

  private def validateEntryWithdrawn(
      pool: CustodyPoolView,
      e: CustodyPoolEvent.CustodyEntryWithdrawn
  ): Either[RejectCode, Unit] =
    for {
      _ <- requirePoolNotClosed(pool)
      _ <- validatePositiveItemsAndNonNegAmount(e.withdrawnItemCount, e.withdrawnAmountMinor)
      row <- findEntryBySlotAndId(pool, e.slotId, e.entryId)
      _ <- if (row.slotState == CustodySlotStateNames.Occupied) Right(()) else Left(FlagConflictErr)
      _ <- requireRowParity(row, e.partitionId, e.processBatchId, e.withdrawnItemCount, e.withdrawnAmountMinor)
    } yield ()

  private def validateLockForReBatch(
      pool: CustodyPoolView,
      e: CustodyPoolEvent.CustodyEntryLockedForReBatch
  ): Either[RejectCode, Unit] =
    for {
      _ <- requirePoolNotClosed(pool)
      _ <-
        if (e.reBatchId.value.trim.isEmpty || e.workOrderId.value.trim.isEmpty) Left(InvalidIdentityErr)
        else Right(())
      row <- findEntryBySlotAndId(pool, e.slotId, e.entryId)
      _ <- if (row.slotState == CustodySlotStateNames.Occupied) Right(()) else Left(FlagConflictErr)
      _ <- if (row.workOrderId == e.workOrderId) Right(()) else Left(EntityMismatchErr)
    } yield ()

  private def validateReleaseReBatchLock(
      pool: CustodyPoolView,
      e: CustodyPoolEvent.CustodyReBatchLockReleased
  ): Either[RejectCode, Unit] =
    for {
      _ <- requirePoolNotClosed(pool)
      _ <- if (e.reBatchId.value.trim.isEmpty || e.reason.trim.isEmpty) Left(InvalidIdentityErr) else Right(())
      row <- findEntryBySlotAndId(pool, e.slotId, e.entryId)
      _ <-
        if (row.slotState == CustodySlotStateNames.LockedForReBatch && row.reBatchId.contains(e.reBatchId)) Right(())
        else Left(FlagConflictErr)
    } yield ()

  private def validateLockedEntryConsumed(
      pool: CustodyPoolView,
      e: CustodyPoolEvent.CustodyLockedEntryConsumed
  ): Either[RejectCode, Unit] =
    for {
      _ <- requirePoolNotClosed(pool)
      _ <- if (e.reBatchId.value.trim.isEmpty) Left(InvalidIdentityErr) else Right(())
      _ <- validatePositiveItemsAndNonNegAmount(e.consumedItemCount, e.consumedAmountMinor)
      row <- findEntryBySlotAndId(pool, e.slotId, e.entryId)
      _ <-
        if (row.slotState == CustodySlotStateNames.LockedForReBatch && row.reBatchId.contains(e.reBatchId)) Right(())
        else Left(FlagConflictErr)
      _ <- requireRowParity(row, e.partitionId, e.processBatchId, e.consumedItemCount, e.consumedAmountMinor)
    } yield ()

  private def validateDwellAlertEscalated(
      pool: CustodyPoolView,
      e: CustodyPoolEvent.CustodyDwellAlertEscalated
  ): Either[RejectCode, Unit] =
    for {
      _ <- requirePoolNotClosed(pool)
      row <- findMaterialEntry(pool, e.slotId, e.entryId)
      _ <- validateDwellMonotonic(row.dwellAlertLevel, e.newLevel)
    } yield ()

  private def validateDwellMonotonic(currentLevel: String, nextLevel: DwellAlertLevel): Either[RejectCode, Unit] =
    nextLevel match {
      case DwellAlertLevel.None => Left(FlagConflictErr)
      case DwellAlertLevel.Warning =>
        if (currentLevel == DwellAlertLevel.NoneName) Right(()) else Left(FlagConflictErr)
      case DwellAlertLevel.Escalated =>
        if (currentLevel == DwellAlertLevel.NoneName || currentLevel == DwellAlertLevel.WarningName) Right(())
        else Left(FlagConflictErr)
    }

  private def findEntryBySlotAndId(
      pool: CustodyPoolView,
      slotId: CustodySlotId,
      entryId: CustodyEntryId
  ): Either[RejectCode, CustodyEntryRow] =
    pool.entries.find(e => e.slotId == slotId && e.entryId.contains(entryId)).toRight(TargetNotFoundErr)

  private def findMaterialEntry(
      pool: CustodyPoolView,
      slotId: CustodySlotId,
      entryId: CustodyEntryId
  ): Either[RejectCode, CustodyEntryRow] =
    pool.entries
      .find(e => e.slotId == slotId && e.entryId.contains(entryId) && e.holdsMaterial)
      .toRight(TargetNotFoundErr)

  private def validatePositiveItemsAndNonNegAmount(items: Long, amountMinor: Long): Either[RejectCode, Unit] =
    if (items <= 0L) Left(ZeroItemsErr)
    else if (amountMinor < 0L) Left(NegativeAmountErr)
    else Right(())

  private def requireRowParity(
      row: CustodyEntryRow,
      partitionId: CustodyPartitionId,
      processBatchId: ProcessBatchId,
      items: Long,
      amountMinor: Long
  ): Either[RejectCode, Unit] =
    if (
      row.partitionId == partitionId &&
      row.processBatchId == processBatchId &&
      row.itemCount == items &&
      row.amountMinor == amountMinor
    ) Right(())
    else Left(FlagConflictErr)
}

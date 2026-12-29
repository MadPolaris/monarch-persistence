package net.imadz.monarch.persistence.custody

import net.imadz.monarch.domain._

/** Pure, stateless Statechart decision logic for `CustodyPool` material custody, ReBatch lock, and dwell SLA commands.
  */
private[custody] object CustodyPoolMaterialLogic {
  import CustodyDecision._
  import CustodyPoolCommand._
  import CustodyPoolCommandLogic._
  import CustodyPoolEvent._
  import CustodyPoolRejectCodes._
  import CustodyPoolState._

  def decideMaterial(
      entityPoolId: CustodyPoolId,
      settings: CustodyPoolSettings,
      state: CustodyPoolState,
      cmd: CustodyPoolMaterialCommand,
      nowMs: Long
  ): Either[RejectCode, CustodyDecision] = cmd match {
    case c: ConfirmDepositCommand => decideConfirmDeposit(entityPoolId, state, c, nowMs)
    case c: WithdrawEntryCommand => decideWithdraw(entityPoolId, state, c, nowMs)
    case c: LockEntryForReBatchCommand => decideLockForReBatch(entityPoolId, state, c, nowMs)
    case c: ReleaseReBatchLockCommand => decideReleaseLock(entityPoolId, state, c, nowMs)
    case c: ConsumeLockedEntryForReBatchCommand => decideConsumeLocked(entityPoolId, state, c, nowMs)
    case c: EscalateDwellAlertCommand => decideEscalateDwell(entityPoolId, settings, state, c, nowMs)
  }

  def decideConfirmDeposit(
      entityPoolId: CustodyPoolId,
      state: CustodyPoolState,
      cmd: ConfirmDepositCommand,
      nowMs: Long
  ): Either[RejectCode, CustodyDecision] =
    requireOperational(entityPoolId, state, cmd.poolId).flatMap { op =>
      op.ledger.slotOf(cmd.slotId) match {
        case None => Left(harmless(ReservationNotFound))
        case Some(_: LockedForReBatchEntry) => Left(harmless(DuplicateLocation))
        case Some(occ: OccupiedEntry) => validateIdempotentDeposit(occ, cmd)
        case Some(res: ReservedSlot) => validateFreshDeposit(entityPoolId, op, res, cmd, nowMs)
      }
    }

  def decideWithdraw(
      entityPoolId: CustodyPoolId,
      state: CustodyPoolState,
      cmd: WithdrawEntryCommand,
      nowMs: Long
  ): Either[RejectCode, CustodyDecision] =
    requireOperational(entityPoolId, state, cmd.poolId).flatMap { op =>
      op.ledger.slotOf(cmd.slotId) match {
        case None => Left(harmless(EntryNotFound))
        case Some(_: ReservedSlot) => Left(harmless(SlotNotDeposited))
        case Some(_: LockedForReBatchEntry) => Left(harmless(EntryLockedForReBatch))
        case Some(occ: OccupiedEntry) =>
          for {
            _ <- requireCond(occ.entryId == cmd.entryId, EntryNotFound)
            _ <- requireCond(occ.custodyKey == cmd.custodyKey, KeyMismatch)
            _ <- requireCond(cmd.destinationAuthorized, DestinationUnauthorized)
            _ <- validateReleaseAmounts(
              cmd.withdrawnItemCount,
              cmd.withdrawnAmountMinor,
              occ.itemCount,
              occ.amountMinor,
              InvalidItemCount
            )
          } yield Emit(
            CustodyEntryWithdrawn(
              entityPoolId,
              cmd.slotId,
              occ.entryId,
              occ.partitionId,
              occ.processBatchId,
              occ.itemCount,
              occ.amountMinor,
              nowMs
            ),
            Some(cmd.slotId)
          )
      }
    }

  def decideLockForReBatch(
      entityPoolId: CustodyPoolId,
      state: CustodyPoolState,
      cmd: LockEntryForReBatchCommand,
      nowMs: Long
  ): Either[RejectCode, CustodyDecision] =
    requireOperational(entityPoolId, state, cmd.poolId).flatMap { op =>
      op.ledger.slotOf(cmd.slotId) match {
        case None => Left(harmless(EntryNotFound))
        case Some(_: ReservedSlot) => Left(harmless(SlotNotDeposited))
        case Some(locked: LockedForReBatchEntry) =>
          for {
            _ <- requireCond(cmd.reBatchId.value.trim.nonEmpty, InvalidReBatchId)
            _ <- requireCond(locked.baseEntry.entryId == cmd.entryId, EntryNotFound)
            _ <- requireCond(locked.reBatchId == cmd.reBatchId, EntryAlreadyLocked)
            _ <- requireCond(locked.baseEntry.custodyKey == cmd.custodyKey, KeyMismatch)
            _ <- requireCond(locked.baseEntry.workOrderId == cmd.workOrderId, CrossWorkOrderForbidden)
          } yield NoOp(None)
        case Some(occ: OccupiedEntry) =>
          for {
            _ <- requireCond(cmd.reBatchId.value.trim.nonEmpty, InvalidReBatchId)
            _ <- requireCond(occ.entryId == cmd.entryId, EntryNotFound)
            _ <- requireCond(occ.custodyKey == cmd.custodyKey, KeyMismatch)
            _ <- requireCond(occ.workOrderId == cmd.workOrderId, CrossWorkOrderForbidden)
          } yield Emit(
            CustodyEntryLockedForReBatch(entityPoolId, cmd.slotId, occ.entryId, cmd.reBatchId, occ.workOrderId, nowMs),
            Some(cmd.slotId)
          )
      }
    }

  def decideReleaseLock(
      entityPoolId: CustodyPoolId,
      state: CustodyPoolState,
      cmd: ReleaseReBatchLockCommand,
      nowMs: Long
  ): Either[RejectCode, CustodyDecision] =
    requireOperational(entityPoolId, state, cmd.poolId).flatMap { op =>
      op.ledger.slotOf(cmd.slotId) match {
        case None => Left(harmless(EntryNotFound))
        case Some(_: ReservedSlot | _: OccupiedEntry) => Left(harmless(EntryNotLocked))
        case Some(locked: LockedForReBatchEntry) =>
          for {
            _ <- requireCond(locked.baseEntry.entryId == cmd.entryId, EntryNotFound)
            _ <- requireCond(locked.reBatchId == cmd.reBatchId, ReBatchLockMismatch)
            _ <- requireCond(cmd.reason.trim.nonEmpty, CoreRejectCodes.ControlAuditRequired)
          } yield Emit(
            CustodyReBatchLockReleased(
              entityPoolId,
              cmd.slotId,
              locked.baseEntry.entryId,
              locked.reBatchId,
              cmd.reason.trim,
              nowMs
            ),
            Some(cmd.slotId)
          )
      }
    }

  def decideConsumeLocked(
      entityPoolId: CustodyPoolId,
      state: CustodyPoolState,
      cmd: ConsumeLockedEntryForReBatchCommand,
      nowMs: Long
  ): Either[RejectCode, CustodyDecision] =
    requireOperational(entityPoolId, state, cmd.poolId).flatMap { op =>
      op.ledger.slotOf(cmd.slotId) match {
        case None => Left(harmless(EntryNotFound))
        case Some(_: ReservedSlot | _: OccupiedEntry) => Left(harmless(EntryNotLocked))
        case Some(locked: LockedForReBatchEntry) =>
          val base = locked.baseEntry
          for {
            _ <- requireCond(base.entryId == cmd.entryId, EntryNotFound)
            _ <- requireCond(locked.reBatchId == cmd.reBatchId, ReBatchLockMismatch)
            _ <- requireCond(cmd.lineageCommitted, LineageNotCommitted)
            _ <- validateReleaseAmounts(
              cmd.consumedItemCount,
              cmd.consumedAmountMinor,
              base.itemCount,
              base.amountMinor,
              InvalidItemCount
            )
          } yield Emit(
            CustodyLockedEntryConsumed(
              entityPoolId,
              cmd.slotId,
              base.entryId,
              base.partitionId,
              locked.reBatchId,
              base.processBatchId,
              base.itemCount,
              base.amountMinor,
              nowMs
            ),
            Some(cmd.slotId)
          )
      }
    }

  def decideEscalateDwell(
      entityPoolId: CustodyPoolId,
      settings: CustodyPoolSettings,
      state: CustodyPoolState,
      cmd: EscalateDwellAlertCommand,
      nowMs: Long
  ): Either[RejectCode, CustodyDecision] =
    requireOperational(entityPoolId, state, cmd.poolId).flatMap { op =>
      op.ledger.slotOf(cmd.slotId) match {
        case None => Left(harmless(EntryNotFound))
        case Some(_: ReservedSlot) => Left(harmless(SlotNotDeposited))
        case Some(mat: MaterialCustodyEntry) =>
          decideEscalateDwellForEntry(entityPoolId, settings, mat, cmd, nowMs)
      }
    }

  private def decideEscalateDwellForEntry(
      entityPoolId: CustodyPoolId,
      settings: CustodyPoolSettings,
      mat: MaterialCustodyEntry,
      cmd: EscalateDwellAlertCommand,
      nowMs: Long
  ): Either[RejectCode, CustodyDecision] =
    if (mat.baseEntry.entryId != cmd.entryId) Left(harmless(EntryNotFound))
    else {
      val warnMs = cmd.warningThresholdMillis.getOrElse(settings.dwellWarningThreshold.toMillis)
      val escMs = cmd.escalationThresholdMillis.getOrElse(settings.dwellEscalationThreshold.toMillis)
      if (warnMs < 0L || escMs < 0L || escMs < warnMs) Left(harmless(InvalidDwellThresholds))
      else {
        evaluateDwellNextLevel(mat.dwellAlertLevel, mat.baseEntry.storedAtMillis, nowMs, warnMs, escMs) match {
          case Some(nextLvl) =>
            Right(
              Emit(
                CustodyDwellAlertEscalated(entityPoolId, cmd.slotId, mat.baseEntry.entryId, nextLvl, nowMs),
                Some(cmd.slotId)
              )
            )
          case None =>
            Right(NoOp(Some(cmd.slotId)))
        }
      }
    }

  private def validateIdempotentDeposit(
      occ: OccupiedEntry,
      cmd: ConfirmDepositCommand
  ): Either[RejectCode, CustodyDecision] =
    for {
      _ <- requireCond(occ.reservationId == cmd.reservationId, DuplicateLocation)
      _ <- requireCond(occ.processBatchId == cmd.processBatchId, ReservationMismatch)
      _ <- requireCond(cmd.entryId.value.trim.nonEmpty, InvalidEntryId)
      _ <- requireCond(occ.entryId == cmd.entryId, ReservationMismatch)
      _ <- requireCond(cmd.custodyKey.value.trim.nonEmpty, KeyInvalid)
      _ <- requireCond(occ.custodyKey == cmd.custodyKey, KeyMismatch)
      _ <- validateReleaseAmounts(
        cmd.depositedItemCount,
        cmd.depositedAmountMinor,
        occ.itemCount,
        occ.amountMinor,
        CoreRejectCodes.EmptyProcessBatch
      )
    } yield NoOp(None)

  private def validateFreshDeposit(
      entityPoolId: CustodyPoolId,
      op: Operational,
      res: ReservedSlot,
      cmd: ConfirmDepositCommand,
      nowMs: Long
  ): Either[RejectCode, CustodyDecision] =
    for {
      _ <- requireCond(res.reservationId == cmd.reservationId, ReservationNotFound)
      _ <- requireCond(nowMs < res.leaseExpiresAtMillis, ReservationExpired)
      _ <- requireCond(res.processBatchId == cmd.processBatchId, ReservationMismatch)
      _ <- requireCond(
        !cmd.duplicateCustodyElsewhere && !op.ledger.hasMaterialBatch(cmd.processBatchId),
        DuplicateLocation
      )
      _ <- requireCond(cmd.entryId.value.trim.nonEmpty, InvalidEntryId)
      _ <- requireCond(!op.ledger.hasEntryId(cmd.entryId), EntryAlreadyExists)
      _ <- requireCond(cmd.custodyKey.value.trim.nonEmpty, KeyInvalid)
      _ <- validateReleaseAmounts(
        cmd.depositedItemCount,
        cmd.depositedAmountMinor,
        res.itemCount,
        res.amountMinor,
        CoreRejectCodes.EmptyProcessBatch
      )
    } yield Emit(
      CustodyEntryDeposited(
        poolId = entityPoolId,
        slotId = cmd.slotId,
        entryId = cmd.entryId,
        reservationId = res.reservationId,
        partitionId = res.partitionId,
        processBatchId = res.processBatchId,
        workOrderId = res.workOrderId,
        lotId = res.lotId,
        originalLotId = res.originalLotId,
        custodyKey = cmd.custodyKey,
        itemCount = res.itemCount,
        amountMinor = res.amountMinor,
        storedAtMillis = nowMs
      ),
      Some(cmd.slotId)
    )
}

package net.imadz.monarch.persistence.custody

import net.imadz.monarch.domain._
import net.imadz.monarch.persistence.controlplane.ControlActorContext

/** Pure decision outcome returned by the Statechart Durable Core (`CustodyPoolCommandLogic` /
  * `CustodyPoolMaterialLogic`) and interpreted by the Ephemeral Runtime Shell (`CustodyPool.persistAndReconcile`).
  */
private[custody] sealed trait CustodyDecision

private[custody] object CustodyDecision {
  final case class Emit(event: CustodyPoolEvent, reconcileSlot: Option[CustodySlotId]) extends CustodyDecision
  final case class NoOp(reconcileSlot: Option[CustodySlotId]) extends CustodyDecision
}

/** Pure, stateless Statechart command validation & event decision core for `CustodyPool` lifecycle & reservation
  * commands. Material custody commands delegate to `CustodyPoolMaterialLogic`. Zero `var`, zero `case _` wildcards,
  * `CCN <= 10`.
  */
private[custody] object CustodyPoolCommandLogic {
  import CustodyDecision._
  import CustodyPoolCommand._
  import CustodyPoolEvent._
  import CustodyPoolRejectCodes._
  import CustodyPoolState._

  private val NanosPerMillis: Long = 1000000L
  private[custody] val MaxFiniteDurationMillis: Long = Long.MaxValue / NanosPerMillis

  private[custody] def maxLeaseTtlMillis(nowMs: Long): Long =
    if (nowMs < 0L) MaxFiniteDurationMillis
    else math.min(MaxFiniteDurationMillis, Long.MaxValue - nowMs)

  private[custody] def resolveLeaseTtlMillis(
      requested: Option[Long],
      settings: CustodyPoolSettings,
      nowMs: Long
  ): Either[RejectCode, Long] = {
    val effectiveTtl = requested.getOrElse(settings.defaultReservationLeaseTtl.toMillis)
    if (effectiveTtl >= 1L && effectiveTtl <= maxLeaseTtlMillis(nowMs)) Right(effectiveTtl)
    else Left(harmless(InvalidLeaseTtl))
  }

  def decideLifecycle(
      entityPoolId: CustodyPoolId,
      state: CustodyPoolState,
      cmd: CustodyPoolLifecycleCommand,
      nowMs: Long
  ): Either[RejectCode, CustodyDecision] = cmd match {
    case c: InitializePoolCommand => decideInitialize(entityPoolId, state, c, nowMs)
    case c: BeginDrainCommand => decideBeginDrain(entityPoolId, state, c, nowMs)
    case c: ResumePoolCommand => decideResumePool(entityPoolId, state, c, nowMs)
    case c: ClosePoolCommand => decideClosePool(entityPoolId, state, c, nowMs)
  }

  def decideSlot(
      entityPoolId: CustodyPoolId,
      settings: CustodyPoolSettings,
      state: CustodyPoolState,
      cmd: CustodyPoolSlotCommand,
      nowMs: Long
  ): Either[RejectCode, CustodyDecision] = cmd match {
    case c: CustodyPoolReservationCommand =>
      decideReservation(entityPoolId, settings, state, c, nowMs)
    case c: CustodyPoolMaterialCommand =>
      CustodyPoolMaterialLogic.decideMaterial(entityPoolId, settings, state, c, nowMs)
  }

  private def decideReservation(
      entityPoolId: CustodyPoolId,
      settings: CustodyPoolSettings,
      state: CustodyPoolState,
      cmd: CustodyPoolReservationCommand,
      nowMs: Long
  ): Either[RejectCode, CustodyDecision] = cmd match {
    case c: ReserveSlotCommand => decideReserveSlot(entityPoolId, settings, state, c, nowMs)
    case c: RenewReservationCommand => decideRenew(entityPoolId, settings, state, c, nowMs)
    case c: CancelReservationCommand => decideCancel(entityPoolId, state, c, nowMs)
    case c: ExpireReservationCommand => decideExpire(entityPoolId, state, c, nowMs)
  }

  def evaluateDwellNextLevel(
      current: DwellAlertLevel,
      storedAtMillis: Long,
      nowMillis: Long,
      warnThresholdMillis: Long,
      escThresholdMillis: Long
  ): Option[DwellAlertLevel] = {
    val warnHit = nowMillis >= storedAtMillis && (nowMillis - storedAtMillis) >= warnThresholdMillis
    val escHit = nowMillis >= storedAtMillis && (nowMillis - storedAtMillis) >= escThresholdMillis
    nextDwellLevel(current, warnHit, escHit)
  }

  def nextDwellLevel(current: DwellAlertLevel, warnHit: Boolean, escHit: Boolean): Option[DwellAlertLevel] =
    current match {
      case DwellAlertLevel.None =>
        if (warnHit && escHit) Some(DwellAlertLevel.Escalated)
        else if (warnHit) Some(DwellAlertLevel.Warning)
        else None
      case DwellAlertLevel.Warning =>
        if (escHit) Some(DwellAlertLevel.Escalated) else None
      case DwellAlertLevel.Escalated =>
        None
    }

  private[custody] def requireOperational(
      entityPoolId: CustodyPoolId,
      state: CustodyPoolState,
      cmdPoolId: CustodyPoolId
  ): Either[RejectCode, Operational] =
    if (cmdPoolId != entityPoolId) Left(harmless(PoolIdMismatch))
    else {
      state match {
        case _: Uninitialized => Left(harmless(PoolNotInitialized))
        case _: Closed => Left(harmless(PoolClosed))
        case op: Operational => Right(op)
      }
    }

  private[custody] def validateReleaseAmounts(
      cmdItems: Long,
      cmdAmountMinor: Long,
      actualItems: Long,
      actualAmountMinor: Long,
      badItemsCode: String
  ): Either[RejectCode, Unit] =
    for {
      _ <- requireCond(cmdItems >= 1L, badItemsCode)
      _ <- requireCond(cmdItems == actualItems, LedgerCountMismatch)
      _ <- requireCond(cmdAmountMinor >= 0L, InvalidAmount)
      _ <- requireCond(cmdAmountMinor == actualAmountMinor, LedgerAmountMismatch)
    } yield ()

  private[custody] def requireCond(cond: Boolean, code: String): Either[RejectCode, Unit] =
    if (cond) Right(()) else Left(harmless(code))

  private[custody] def harmless(code: String): RejectCode = CoreRejectCodes.harmless(code)

  private def decideInitialize(
      entityPoolId: CustodyPoolId,
      state: CustodyPoolState,
      cmd: InitializePoolCommand,
      nowMs: Long
  ): Either[RejectCode, CustodyDecision] = state match {
    case _: Active | _: Draining => Left(harmless(PoolAlreadyInitialized))
    case _: Closed => Left(harmless(PoolClosed))
    case _: Uninitialized =>
      for {
        _ <- requireCond(cmd.poolId.value.trim.nonEmpty && cmd.poolId == entityPoolId, InvalidPoolId)
        _ <- validateAudit(cmd.actor)
        kind <- CustodyZoneKind.fromName(cmd.zoneKindName).toRight(harmless(InvalidZoneKind))
        _ <- validateAreaBinding(kind, cmd.boundAreaId)
        _ <- requireCond(cmd.maxBatchSlots >= 1L && cmd.maxTotalItems >= cmd.maxBatchSlots, InvalidCapacityConfig)
        _ <- validatePartitionCaps(cmd.maxBatchSlots, cmd.maxTotalItems, cmd.partitionCaps)
      } yield Emit(
        CustodyPoolInitialized(
          poolId = cmd.poolId,
          zoneKind = kind,
          boundAreaId = cmd.boundAreaId.map(a => AreaId(a.value.trim)),
          maxBatchSlots = cmd.maxBatchSlots,
          maxTotalItems = cmd.maxTotalItems,
          partitionCaps = cmd.partitionCaps,
          operatorId = cmd.actor.operatorId.trim,
          reason = cmd.actor.reason.trim,
          atMillis = nowMs
        ),
        None
      )
  }

  private def decideBeginDrain(
      entityPoolId: CustodyPoolId,
      state: CustodyPoolState,
      cmd: BeginDrainCommand,
      nowMs: Long
  ): Either[RejectCode, CustodyDecision] =
    for {
      _ <- validateLifecycleAudit(entityPoolId, cmd.poolId, cmd.actor)
      dec <- state match {
        case _: Uninitialized => Left(harmless(PoolNotInitialized))
        case _: Closed => Left(harmless(PoolClosed))
        case _: Draining => Right(NoOp(None))
        case _: Active =>
          Right(
            Emit(CustodyPoolDrainStarted(entityPoolId, cmd.actor.operatorId.trim, cmd.actor.reason.trim, nowMs), None)
          )
      }
    } yield dec

  private def decideResumePool(
      entityPoolId: CustodyPoolId,
      state: CustodyPoolState,
      cmd: ResumePoolCommand,
      nowMs: Long
  ): Either[RejectCode, CustodyDecision] =
    for {
      _ <- validateLifecycleAudit(entityPoolId, cmd.poolId, cmd.actor)
      dec <- state match {
        case _: Uninitialized => Left(harmless(PoolNotInitialized))
        case _: Closed => Left(harmless(PoolClosed))
        case _: Active => Right(NoOp(None))
        case _: Draining =>
          Right(Emit(CustodyPoolResumed(entityPoolId, cmd.actor.operatorId.trim, cmd.actor.reason.trim, nowMs), None))
      }
    } yield dec

  private def decideClosePool(
      entityPoolId: CustodyPoolId,
      state: CustodyPoolState,
      cmd: ClosePoolCommand,
      nowMs: Long
  ): Either[RejectCode, CustodyDecision] =
    for {
      _ <- validateLifecycleAudit(entityPoolId, cmd.poolId, cmd.actor)
      dec <- state match {
        case _: Uninitialized => Left(harmless(PoolNotInitialized))
        case _: Active => Left(harmless(PoolNotDraining))
        case _: Closed => Right(NoOp(None))
        case dr: Draining =>
          if (!dr.poolEmpty) Left(harmless(PoolNotEmpty))
          else
            Right(Emit(CustodyPoolClosed(entityPoolId, cmd.actor.operatorId.trim, cmd.actor.reason.trim, nowMs), None))
      }
    } yield dec

  private def decideReserveSlot(
      entityPoolId: CustodyPoolId,
      settings: CustodyPoolSettings,
      state: CustodyPoolState,
      cmd: ReserveSlotCommand,
      nowMs: Long
  ): Either[RejectCode, CustodyDecision] =
    if (cmd.poolId != entityPoolId) Left(harmless(PoolIdMismatch))
    else {
      state match {
        case _: Uninitialized => Left(harmless(PoolNotInitialized))
        case _: Draining => Left(harmless(PoolDraining))
        case _: Closed => Left(harmless(PoolClosed))
        case active: Active =>
          for {
            _ <- requireCond(active.ledger.slotOf(cmd.slotId).isEmpty, SlotNotVacant)
            cap <- active.config.partitionCaps.get(cmd.partitionId).toRight(harmless(PartitionNotFound))
            effectiveTtl <- validateReserveIdentityAndBounds(active, settings, cmd, nowMs)
            _ <- validateReserveCapacity(active, cmd.partitionId, cap, cmd.itemCount)
          } yield {
            val res = ReservedSlot(
              slotId = cmd.slotId,
              reservationId = cmd.reservationId,
              partitionId = cmd.partitionId,
              processBatchId = cmd.processBatchId,
              workOrderId = cmd.workOrderId,
              lotId = cmd.lotId,
              originalLotId = cmd.originalLotId,
              itemCount = cmd.itemCount,
              amountMinor = cmd.amountMinor,
              reservedAtMillis = nowMs,
              leaseExpiresAtMillis = nowMs + effectiveTtl
            )
            Emit(CustodySlotReserved(entityPoolId, res), Some(cmd.slotId))
          }
      }
    }

  private def validateReserveIds(cmd: ReserveSlotCommand): Either[RejectCode, Unit] =
    for {
      _ <- requireCond(cmd.slotId.value.trim.nonEmpty, InvalidSlotId)
      _ <- requireCond(cmd.reservationId.value.trim.nonEmpty, InvalidReservationId)
      _ <- requireCond(
        cmd.processBatchId.value.trim.nonEmpty &&
          cmd.workOrderId.value.trim.nonEmpty &&
          cmd.lotId.value.trim.nonEmpty &&
          cmd.originalLotId.value.trim.nonEmpty,
        InvalidBatchIdentity
      )
    } yield ()

  private def validateReserveIdentityAndBounds(
      active: Active,
      settings: CustodyPoolSettings,
      cmd: ReserveSlotCommand,
      nowMs: Long
  ): Either[RejectCode, Long] = {
    val remainingAmountHeadroom = Long.MaxValue - (active.occupiedAmountMinor + active.reservedAmountMinor)
    for {
      _ <- validateReserveIds(cmd)
      _ <- requireCond(
        !active.ledger.hasReservationId(cmd.reservationId) && !active.ledger.hasReservedBatch(cmd.processBatchId),
        ReservationAlreadyExists
      )
      _ <- requireCond(
        !cmd.duplicateCustodyElsewhere && !active.ledger.hasMaterialBatch(cmd.processBatchId),
        DuplicateLocation
      )
      _ <- requireCond(cmd.itemCount >= 1L, CoreRejectCodes.EmptyProcessBatch)
      _ <- requireCond(cmd.amountMinor >= 0L && cmd.amountMinor <= remainingAmountHeadroom, InvalidAmount)
      effectiveTtl <- resolveLeaseTtlMillis(cmd.leaseTtlMillis, settings, nowMs)
    } yield effectiveTtl
  }

  private def validateReserveCapacity(
      active: Active,
      partitionId: CustodyPartitionId,
      cap: CustodyPartitionCap,
      itemCount: Long
  ): Either[RejectCode, Unit] = {
    val gSlotsFit = active.occupiedSlots < active.config.maxBatchSlots - active.reservedSlots
    val gItemsFit = itemCount <= active.config.maxTotalItems - active.occupiedItems - active.reservedItems
    val pOccSlots = active.ledger.partitionOccupiedSlots(partitionId)
    val pResSlots = active.ledger.partitionReservedSlots(partitionId)
    val pOccItems = active.ledger.partitionOccupiedItems(partitionId)
    val pResItems = active.ledger.partitionReservedItems(partitionId)
    val pSlotsFit = pOccSlots < cap.maxBatchSlots - pResSlots
    val pItemsFit = itemCount <= cap.maxTotalItems - pOccItems - pResItems
    for {
      _ <- requireCond(gSlotsFit && gItemsFit, PoolFull)
      _ <- requireCond(pSlotsFit && pItemsFit, PartitionFull)
    } yield ()
  }

  private def decideRenew(
      entityPoolId: CustodyPoolId,
      settings: CustodyPoolSettings,
      state: CustodyPoolState,
      cmd: RenewReservationCommand,
      nowMs: Long
  ): Either[RejectCode, CustodyDecision] =
    requireOperational(entityPoolId, state, cmd.poolId).flatMap { op =>
      op.ledger.slotOf(cmd.slotId) match {
        case None => Left(harmless(ReservationNotFound))
        case Some(_: MaterialCustodyEntry) => Left(harmless(ReservationAlreadyDeposited))
        case Some(res: ReservedSlot) =>
          for {
            _ <- requireCond(res.reservationId == cmd.reservationId, ReservationNotFound)
            _ <- requireCond(nowMs < res.leaseExpiresAtMillis, ReservationExpired)
            _ <- requireCond(res.processBatchId == cmd.processBatchId, ReservationMismatch)
            effectiveTtl <- resolveLeaseTtlMillis(cmd.newLeaseTtlMillis, settings, nowMs)
          } yield {
            val nextExpiresAt = math.max(res.leaseExpiresAtMillis, nowMs + effectiveTtl)
            Emit(
              CustodyReservationRenewed(
                entityPoolId,
                cmd.slotId,
                cmd.reservationId,
                cmd.processBatchId,
                nextExpiresAt,
                nowMs
              ),
              Some(cmd.slotId)
            )
          }
      }
    }

  private def decideCancel(
      entityPoolId: CustodyPoolId,
      state: CustodyPoolState,
      cmd: CancelReservationCommand,
      nowMs: Long
  ): Either[RejectCode, CustodyDecision] =
    requireOperational(entityPoolId, state, cmd.poolId).flatMap { op =>
      op.ledger.slotOf(cmd.slotId) match {
        case None => Left(harmless(ReservationNotFound))
        case Some(_: MaterialCustodyEntry) => Left(harmless(ReservationAlreadyDeposited))
        case Some(res: ReservedSlot) =>
          for {
            _ <- requireCond(res.reservationId == cmd.reservationId, ReservationNotFound)
            _ <- requireCond(res.processBatchId == cmd.processBatchId, ReservationMismatch)
            _ <- requireCond(cmd.reason.trim.nonEmpty, CoreRejectCodes.ControlAuditRequired)
            _ <- validateReleaseAmounts(
              cmd.reservedItemCount,
              cmd.reservedAmountMinor,
              res.itemCount,
              res.amountMinor,
              InvalidItemCount
            )
          } yield Emit(
            CustodyReservationCancelled(
              entityPoolId,
              cmd.slotId,
              res.reservationId,
              res.partitionId,
              res.processBatchId,
              res.itemCount,
              res.amountMinor,
              cmd.reason.trim,
              nowMs
            ),
            Some(cmd.slotId)
          )
      }
    }

  private def decideExpire(
      entityPoolId: CustodyPoolId,
      state: CustodyPoolState,
      cmd: ExpireReservationCommand,
      nowMs: Long
  ): Either[RejectCode, CustodyDecision] =
    requireOperational(entityPoolId, state, cmd.poolId).flatMap { op =>
      op.ledger.slotOf(cmd.slotId) match {
        case None => Left(harmless(ReservationNotFound))
        case Some(_: MaterialCustodyEntry) => Left(harmless(ReservationAlreadyDeposited))
        case Some(res: ReservedSlot) =>
          if (res.reservationId != cmd.reservationId) Left(harmless(ReservationNotFound))
          else if (nowMs < res.leaseExpiresAtMillis) Right(NoOp(Some(cmd.slotId)))
          else {
            validateReleaseAmounts(
              cmd.reservedItemCount,
              cmd.reservedAmountMinor,
              res.itemCount,
              res.amountMinor,
              InvalidItemCount
            ).map { _ =>
              Emit(
                CustodyReservationExpired(
                  entityPoolId,
                  cmd.slotId,
                  res.reservationId,
                  res.partitionId,
                  res.processBatchId,
                  res.itemCount,
                  res.amountMinor,
                  nowMs
                ),
                Some(cmd.slotId)
              )
            }
          }
      }
    }

  private def validateLifecycleAudit(
      entityPoolId: CustodyPoolId,
      cmdPoolId: CustodyPoolId,
      actor: ControlActorContext
  ): Either[RejectCode, Unit] =
    for {
      _ <- requireCond(cmdPoolId == entityPoolId, PoolIdMismatch)
      _ <- validateAudit(actor)
    } yield ()

  private def validateAudit(actor: ControlActorContext): Either[RejectCode, Unit] =
    for {
      _ <- requireCond(actor.role.canOperate, CoreRejectCodes.ControlPermissionDenied)
      _ <- requireCond(actor.operatorId.trim.nonEmpty, CoreRejectCodes.ControlAuditRequired)
      _ <- requireCond(actor.reason.trim.nonEmpty, CoreRejectCodes.ControlAuditRequired)
    } yield ()

  private def validateAreaBinding(kind: CustodyZoneKind, boundAreaId: Option[AreaId]): Either[RejectCode, Unit] = {
    val areaPresent = boundAreaId match {
      case Some(a) => a.value.trim.nonEmpty
      case None => false
    }
    requireCond(if (kind.requiresBoundArea) areaPresent else boundAreaId.isEmpty, InvalidAreaBinding)
  }

  private def validatePartitionCaps(
      globalSlots: Long,
      globalItems: Long,
      caps: Map[CustodyPartitionId, CustodyPartitionCap]
  ): Either[RejectCode, Unit] =
    if (caps.isEmpty) Left(harmless(InvalidCapacityConfig))
    else {
      val firstErr = caps.view
        .map { case (pId, cap) =>
          for {
            _ <- requireCond(pId.value.trim.nonEmpty && cap.maxBatchSlots >= 1L, InvalidCapacityConfig)
            _ <- requireCond(cap.maxBatchSlots <= globalSlots, PartitionExceedsGlobalCap)
            _ <- requireCond(cap.maxTotalItems >= cap.maxBatchSlots, InvalidCapacityConfig)
            _ <- requireCond(cap.maxTotalItems <= globalItems, PartitionExceedsGlobalCap)
          } yield ()
        }
        .collectFirst { case Left(err) => err }
      firstErr.toLeft(())
    }
}

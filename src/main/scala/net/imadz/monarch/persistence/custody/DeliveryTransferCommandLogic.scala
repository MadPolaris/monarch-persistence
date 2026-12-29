package net.imadz.monarch.persistence.custody

import net.imadz.monarch.domain._
import net.imadz.monarch.persistence.controlplane.ControlActorContext

/** Pure decision outcome returned by the Statechart Durable Core (`DeliveryTransferCommandLogic`) and interpreted by
  * the Ephemeral Runtime Shell (`DeliveryTransfer`).
  */
private[custody] sealed trait TransferDecision

private[custody] object TransferDecision {
  final case class Emit(event: DeliveryTransferEvent, driverHookDirective: DriverHookDirective) extends TransferDecision
  case object NoOp extends TransferDecision
}

/** Explicit ephemeral driver-hook directive paired with every emitted journal event. */
private[custody] sealed trait DriverHookDirective

private[custody] object DriverHookDirective {
  case object ActivateStage extends DriverHookDirective
  case object Deactivate extends DriverHookDirective
  case object Preserve extends DriverHookDirective
}

/** Pure, stateless Statechart command validation & event decision core for `DeliveryTransfer`. Aligned 1:1 with all 13
  * locked Wave 2b4 EARS specs and `monarch_statecharts.json` `commandAllowedStates`. Zero `var`, zero `case _`
  * wildcards, `CCN <= 10`.
  */
private[custody] object DeliveryTransferCommandLogic {
  import DeliveryTransferCommand._
  import DeliveryTransferEvent._
  import DeliveryTransferRejectCodes._
  import DeliveryTransferState._
  import DriverHookDirective._
  import TransferDecision._

  def decidePlanOrAbort(
      entityTransferId: TransferId,
      state: DeliveryTransferState,
      cmd: DeliveryTransferPlanOrAbortCommand,
      nowMs: Long
  ): Either[RejectCode, TransferDecision] = cmd match {
    case c: PlanTransferCommand => decidePlan(entityTransferId, state, c, nowMs)
    case c: AbortPlannedTransferCommand => decideAbortPlanned(entityTransferId, state, c, nowMs)
  }

  def decideMovement(
      entityTransferId: TransferId,
      settings: DeliveryTransferSettings,
      state: DeliveryTransferState,
      cmd: DeliveryTransferMovementCommand,
      nowMs: Long
  ): Either[RejectCode, TransferDecision] = cmd match {
    case c: BeginAcquireCommand => decideBeginAcquire(entityTransferId, state, c, nowMs)
    case c: RecordMaterialAcquiredCommand => decideRecordMaterialAcquired(entityTransferId, state, c, nowMs)
    case c: RecordReservationLostInTransitCommand => decideRecordReservationLost(entityTransferId, state, c, nowMs)
    case c: BindDivertedReservationCommand => decideBindDiverted(entityTransferId, settings, state, c, nowMs)
    case c: BeginDepositCommand => decideBeginDeposit(entityTransferId, state, c, nowMs)
    case c: RecordDepositConfirmedCommand => decideRecordDepositConfirmed(entityTransferId, state, c, nowMs)
  }

  def decideFaultOrVerify(
      entityTransferId: TransferId,
      state: DeliveryTransferState,
      cmd: DeliveryTransferFaultOrVerifyCommand,
      nowMs: Long
  ): Either[RejectCode, TransferDecision] = cmd match {
    case c: RecordAcquireFaultCommand => decideRecordAcquireFault(entityTransferId, state, c, nowMs)
    case c: RecordInTransitFaultCommand => decideRecordInTransitFault(entityTransferId, state, c, nowMs)
    case c: RecordDepositFaultCommand => decideRecordDepositFault(entityTransferId, state, c, nowMs)
    case c: ResolveTransferVerificationCommand => decideResolveVerification(entityTransferId, state, c, nowMs)
  }

  private def decidePlan(
      entityTransferId: TransferId,
      state: DeliveryTransferState,
      cmd: PlanTransferCommand,
      nowMs: Long
  ): Either[RejectCode, TransferDecision] = state match {
    case _: Planned | _: Acquiring | _: InTransit | _: Depositing => Left(harmless(TransferAlreadyExists))
    case _: Delivered | _: AbortedAtSource => Left(harmless(TransferAlreadyTerminal))
    case _: Uninitialized =>
      for {
        _ <- requireCond(isPlanIdentityValid(entityTransferId, cmd), TransferInvalidId)
        _ <- requireCond(areDistinctLocations(cmd.sourceLocation, cmd.destLocation), TransferInvalidEndpoints)
        res <- requireValidReservation(cmd.destinationReservation, nowMs)
        _ <- requireCond(cmd.itemCount >= 1L, EmptyProcessBatch)
        _ <- requireCond(cmd.amountMinor >= 0L, TransferInvalidAmount)
      } yield Emit(
        TransferPlanned(
          transferId = cmd.transferId,
          processBatchId = cmd.processBatchId,
          workOrderId = cmd.workOrderId,
          lotId = cmd.lotId,
          itemCount = cmd.itemCount,
          amountMinor = cmd.amountMinor,
          sourceLocation = cmd.sourceLocation,
          destLocation = cmd.destLocation,
          reservationId = res.reservationId,
          leaseExpiresAtMillis = res.leaseExpiresAtMillis,
          conveyanceUnitId = cmd.conveyanceUnitId,
          atMillis = nowMs
        ),
        Deactivate
      )
  }

  private def decideAbortPlanned(
      entityTransferId: TransferId,
      state: DeliveryTransferState,
      cmd: AbortPlannedTransferCommand,
      nowMs: Long
  ): Either[RejectCode, TransferDecision] =
    if (cmd.transferId != entityTransferId) Left(harmless(TransferIdMismatch))
    else {
      state match {
        case _: Uninitialized => Left(harmless(TransferNotFound))
        case _: Acquiring => Left(harmless(TransferAlreadyAcquiring))
        case _: InTransit => Left(harmless(TransferAlreadyInTransit))
        case _: Depositing => Left(harmless(TransferAlreadyDepositing))
        case _: Delivered => Left(harmless(TransferAlreadyTerminal))
        case _: AbortedAtSource => Right(NoOp)
        case _: Planned =>
          requireNonBlankReason(cmd.reason).map { _ =>
            Emit(PlannedTransferAborted(entityTransferId, cmd.reason, nowMs), Deactivate)
          }
      }
    }

  private def decideBeginAcquire(
      entityTransferId: TransferId,
      state: DeliveryTransferState,
      cmd: BeginAcquireCommand,
      nowMs: Long
  ): Either[RejectCode, TransferDecision] =
    if (cmd.transferId != entityTransferId) Left(harmless(TransferIdMismatch))
    else {
      state match {
        case _: Uninitialized => Left(harmless(TransferNotFound))
        case _: Acquiring | _: InTransit | _: Depositing => Left(harmless(TransferInvalidStage))
        case _: Delivered | _: AbortedAtSource => Left(harmless(TransferAlreadyTerminal))
        case planned: Planned =>
          for {
            _ <- requireCond(cmd.sourceReadyForUnload, TransferSourceNotReady)
            _ <- requireCond(nowMs < planned.destination.leaseExpiresAtMillis, ReservationExpired)
          } yield Emit(TransferAcquireStarted(entityTransferId, planned.attemptEpoch + 1L, nowMs), ActivateStage)
      }
    }

  private def decideRecordMaterialAcquired(
      entityTransferId: TransferId,
      state: DeliveryTransferState,
      cmd: RecordMaterialAcquiredCommand,
      nowMs: Long
  ): Either[RejectCode, TransferDecision] =
    if (cmd.transferId != entityTransferId) Left(harmless(TransferIdMismatch))
    else {
      state match {
        case _: Uninitialized => Left(harmless(TransferNotFound))
        case _: Planned | _: InTransit | _: Depositing => Left(harmless(TransferInvalidStage))
        case _: Delivered | _: AbortedAtSource => Left(harmless(TransferAlreadyTerminal))
        case acq: Acquiring =>
          for {
            _ <- requireCond(acq.verification.isClear, TransferVerificationRequired)
            _ <- requireCond(cmd.attemptEpoch == acq.attemptEpoch, TransferStaleAttemptEpoch)
            _ <- requireCond(cmd.sourceDepartureConfirmed, TransferSourceDepartureUnconfirmed)
          } yield Emit(TransferMaterialAcquired(entityTransferId, acq.attemptEpoch, nowMs), ActivateStage)
      }
    }

  private def decideRecordReservationLost(
      entityTransferId: TransferId,
      state: DeliveryTransferState,
      cmd: RecordReservationLostInTransitCommand,
      nowMs: Long
  ): Either[RejectCode, TransferDecision] =
    if (cmd.transferId != entityTransferId) Left(harmless(TransferIdMismatch))
    else {
      state match {
        case _: Uninitialized => Left(harmless(TransferNotFound))
        case _: Planned | _: Acquiring | _: Depositing => Left(harmless(TransferInvalidStage))
        case _: Delivered | _: AbortedAtSource => Left(harmless(TransferAlreadyTerminal))
        case transit: InTransit =>
          transit.destBinding match {
            case _: TransferDestBinding.Unbound => Right(NoOp)
            case TransferDestBinding.Reserved(res) =>
              for {
                _ <- requireCond(cmd.lostReservationId == res.reservationId, ReservationMismatch)
                _ <- requireNonBlankReason(cmd.reason)
              } yield Emit(
                TransferReservationLostInTransit(entityTransferId, res.reservationId, cmd.reason, nowMs),
                Preserve
              )
          }
      }
    }

  private def decideBindDiverted(
      entityTransferId: TransferId,
      settings: DeliveryTransferSettings,
      state: DeliveryTransferState,
      cmd: BindDivertedReservationCommand,
      nowMs: Long
  ): Either[RejectCode, TransferDecision] =
    if (cmd.transferId != entityTransferId) Left(harmless(TransferIdMismatch))
    else {
      state match {
        case _: Uninitialized => Left(harmless(TransferNotFound))
        case _: Planned | _: Acquiring | _: Depositing => Left(harmless(TransferInvalidStage))
        case _: Delivered | _: AbortedAtSource => Left(harmless(TransferAlreadyTerminal))
        case transit: InTransit =>
          decideBindDivertedInTransit(entityTransferId, settings, transit, cmd, nowMs)
      }
    }

  private def decideBindDivertedInTransit(
      entityTransferId: TransferId,
      settings: DeliveryTransferSettings,
      transit: InTransit,
      cmd: BindDivertedReservationCommand,
      nowMs: Long
  ): Either[RejectCode, TransferDecision] = transit.destBinding match {
    case _: TransferDestBinding.Reserved => Left(harmless(TransferDestinationAlreadyReserved))
    case _: TransferDestBinding.Unbound =>
      for {
        _ <- requireCond(transit.verification.isClear, TransferVerificationRequired)
        _ <- requireCond(
          areDistinctLocations(transit.info.sourceLocation, cmd.newDestLocation),
          UnloadReservationRequired
        )
        res <- requireValidReservation(cmd.newReservation, nowMs)
        _ <- requireCond(
          transit.divertCount < settings.maxDiverts && transit.divertCount < Long.MaxValue,
          TransferDivertBudgetExhausted
        )
      } yield Emit(
        TransferDivertedReservationBound(
          transferId = entityTransferId,
          newDestLocation = cmd.newDestLocation,
          newReservationId = res.reservationId,
          newLeaseExpiresAtMillis = res.leaseExpiresAtMillis,
          divertCount = transit.divertCount + 1L,
          atMillis = nowMs
        ),
        Preserve
      )
  }

  private def decideBeginDeposit(
      entityTransferId: TransferId,
      state: DeliveryTransferState,
      cmd: BeginDepositCommand,
      nowMs: Long
  ): Either[RejectCode, TransferDecision] =
    if (cmd.transferId != entityTransferId) Left(harmless(TransferIdMismatch))
    else {
      state match {
        case _: Uninitialized => Left(harmless(TransferNotFound))
        case _: Planned | _: Acquiring | _: Depositing => Left(harmless(TransferInvalidStage))
        case _: Delivered | _: AbortedAtSource => Left(harmless(TransferAlreadyTerminal))
        case transit: InTransit =>
          transit.destBinding match {
            case _: TransferDestBinding.Unbound => Left(harmless(UnloadReservationRequired))
            case TransferDestBinding.Reserved(res) =>
              for {
                _ <- requireCond(transit.verification.isClear, TransferVerificationRequired)
                _ <- requireCond(nowMs < res.leaseExpiresAtMillis, ReservationExpired)
                _ <- requireCond(cmd.custodyKey.value.trim.nonEmpty, CustodyKeyInvalid)
              } yield Emit(
                TransferDepositStarted(entityTransferId, cmd.custodyKey, transit.attemptEpoch + 1L, nowMs),
                ActivateStage
              )
          }
      }
    }

  private def decideRecordDepositConfirmed(
      entityTransferId: TransferId,
      state: DeliveryTransferState,
      cmd: RecordDepositConfirmedCommand,
      nowMs: Long
  ): Either[RejectCode, TransferDecision] =
    if (cmd.transferId != entityTransferId) Left(harmless(TransferIdMismatch))
    else {
      state match {
        case _: Uninitialized => Left(harmless(TransferNotFound))
        case _: Planned | _: Acquiring | _: InTransit => Left(harmless(TransferInvalidStage))
        case _: Delivered => Right(NoOp)
        case _: AbortedAtSource => Left(harmless(TransferAlreadyTerminal))
        case dep: Depositing =>
          for {
            _ <- requireCond(dep.verification.isClear, TransferVerificationRequired)
            _ <- requireCond(cmd.attemptEpoch == dep.attemptEpoch, TransferStaleAttemptEpoch)
            _ <- requireCond(cmd.depositReceiptId.trim.nonEmpty, TransferDepositReceiptInvalid)
          } yield Emit(
            TransferDepositConfirmed(entityTransferId, dep.attemptEpoch, cmd.depositReceiptId, nowMs),
            Deactivate
          )
      }
    }

  private def decideRecordAcquireFault(
      entityTransferId: TransferId,
      state: DeliveryTransferState,
      cmd: RecordAcquireFaultCommand,
      nowMs: Long
  ): Either[RejectCode, TransferDecision] =
    if (cmd.transferId != entityTransferId) Left(harmless(TransferIdMismatch))
    else {
      state match {
        case _: Uninitialized => Left(harmless(TransferNotFound))
        case _: Planned | _: InTransit | _: Depositing => Left(harmless(TransferInvalidStage))
        case _: Delivered | _: AbortedAtSource => Left(harmless(TransferAlreadyTerminal))
        case acq: Acquiring =>
          if (!acq.verification.isClear) Right(NoOp)
          else {
            for {
              _ <- requireCond(cmd.attemptEpoch == acq.attemptEpoch, TransferStaleAttemptEpoch)
              _ <- requireNonBlankReason(cmd.reason)
            } yield Emit(
              TransferAcquireFaultRecorded(entityTransferId, acq.attemptEpoch + 1L, cmd.reason, nowMs),
              Deactivate
            )
          }
      }
    }

  private def decideRecordInTransitFault(
      entityTransferId: TransferId,
      state: DeliveryTransferState,
      cmd: RecordInTransitFaultCommand,
      nowMs: Long
  ): Either[RejectCode, TransferDecision] =
    if (cmd.transferId != entityTransferId) Left(harmless(TransferIdMismatch))
    else {
      state match {
        case _: Uninitialized => Left(harmless(TransferNotFound))
        case _: Planned | _: Acquiring | _: Depositing => Left(harmless(TransferInvalidStage))
        case _: Delivered | _: AbortedAtSource => Left(harmless(TransferAlreadyTerminal))
        case transit: InTransit =>
          if (!transit.verification.isClear) Right(NoOp)
          else {
            for {
              _ <- requireCond(cmd.attemptEpoch == transit.attemptEpoch, TransferStaleAttemptEpoch)
              _ <- requireNonBlankReason(cmd.reason)
            } yield Emit(
              TransferInTransitFaultRecorded(entityTransferId, transit.attemptEpoch + 1L, cmd.reason, nowMs),
              Deactivate
            )
          }
      }
    }

  private def decideRecordDepositFault(
      entityTransferId: TransferId,
      state: DeliveryTransferState,
      cmd: RecordDepositFaultCommand,
      nowMs: Long
  ): Either[RejectCode, TransferDecision] =
    if (cmd.transferId != entityTransferId) Left(harmless(TransferIdMismatch))
    else {
      state match {
        case _: Uninitialized => Left(harmless(TransferNotFound))
        case _: Planned | _: Acquiring | _: InTransit => Left(harmless(TransferInvalidStage))
        case _: Delivered | _: AbortedAtSource => Left(harmless(TransferAlreadyTerminal))
        case dep: Depositing =>
          if (!dep.verification.isClear) Right(NoOp)
          else {
            for {
              _ <- requireCond(cmd.attemptEpoch == dep.attemptEpoch, TransferStaleAttemptEpoch)
              _ <- requireNonBlankReason(cmd.reason)
            } yield Emit(
              TransferDepositFaultRecorded(entityTransferId, dep.attemptEpoch + 1L, cmd.reason, nowMs),
              Deactivate
            )
          }
      }
    }

  private def decideResolveVerification(
      entityTransferId: TransferId,
      state: DeliveryTransferState,
      cmd: ResolveTransferVerificationCommand,
      nowMs: Long
  ): Either[RejectCode, TransferDecision] =
    for {
      _ <- requireCond(cmd.transferId == entityTransferId, TransferIdMismatch)
      _ <- validateOperatorAudit(cmd.actor)
      ev <- validateResolutionTarget(entityTransferId, state, cmd, nowMs)
    } yield Emit(ev, Deactivate)

  private def validateResolutionTarget(
      entityTransferId: TransferId,
      state: DeliveryTransferState,
      cmd: ResolveTransferVerificationCommand,
      nowMs: Long
  ): Either[RejectCode, TransferVerificationResolved] = state match {
    case _: Uninitialized | _: Planned | _: Delivered | _: AbortedAtSource =>
      Left(harmless(TransferNotInVerification))
    case active: ActiveDriverStage if active.verification.isClear =>
      Left(harmless(TransferNotInVerification))
    case active: ActiveDriverStage =>
      validateActiveStageResolution(active, cmd.resolution).map { _ =>
        buildResolvedEvent(entityTransferId, cmd, nowMs)
      }
  }

  private def validateActiveStageResolution(
      active: ActiveDriverStage,
      resolution: TransferVerificationResolution
  ): Either[RejectCode, Unit] = active match {
    case _: Acquiring =>
      resolution match {
        case TransferVerificationResolution.ConfirmedDelivered =>
          Left(harmless(TransferCannotConfirmDeliveredFromAcquiring))
        case TransferVerificationResolution.ConfirmedReturnedToSource =>
          Right(())
      }
    case transit: InTransit =>
      validateInTransitResolution(transit.destBinding, resolution)
    case _: Depositing =>
      Right(())
  }

  private def validateInTransitResolution(
      destBinding: TransferDestBinding,
      resolution: TransferVerificationResolution
  ): Either[RejectCode, Unit] = (destBinding, resolution) match {
    case (_: TransferDestBinding.Unbound, TransferVerificationResolution.ConfirmedDelivered) =>
      Left(harmless(TransferDestinationUnbound))
    case (_: TransferDestBinding.Reserved, TransferVerificationResolution.ConfirmedDelivered) =>
      Right(())
    case (
          _: TransferDestBinding.Reserved | _: TransferDestBinding.Unbound,
          TransferVerificationResolution.ConfirmedReturnedToSource
        ) =>
      Right(())
  }

  private def buildResolvedEvent(
      entityTransferId: TransferId,
      cmd: ResolveTransferVerificationCommand,
      nowMs: Long
  ): TransferVerificationResolved =
    TransferVerificationResolved(
      transferId = entityTransferId,
      operatorId = cmd.actor.operatorId,
      reason = cmd.actor.reason,
      resolution = cmd.resolution,
      atMillis = nowMs
    )

  private def validateOperatorAudit(actor: ControlActorContext): Either[RejectCode, Unit] = {
    val roleOk = actor.role match {
      case ControlPlaneRole.ControlOperator | ControlPlaneRole.ControlAdmin => true
      case ControlPlaneRole.MonitorReadOnly => false
    }
    for {
      _ <- requireCond(roleOk, ControlPermissionDenied)
      _ <- requireCond(actor.operatorId.trim.nonEmpty, ControlAuditRequired)
      _ <- requireCond(actor.reason.trim.nonEmpty, ControlAuditRequired)
    } yield ()
  }

  private def isPlanIdentityValid(entityTransferId: TransferId, cmd: PlanTransferCommand): Boolean = {
    val unitOk = cmd.conveyanceUnitId match {
      case Some(u) => u.value.trim.nonEmpty
      case None => true
    }
    cmd.transferId.value.trim.nonEmpty &&
    cmd.transferId == entityTransferId &&
    cmd.processBatchId.value.trim.nonEmpty &&
    cmd.workOrderId.value.trim.nonEmpty &&
    cmd.lotId.value.trim.nonEmpty &&
    unitOk
  }

  private def areDistinctLocations(src: CustodyLocationRef, dst: CustodyLocationRef): Boolean = {
    val s = src.value.trim
    val d = dst.value.trim
    s.nonEmpty && d.nonEmpty && s != d
  }

  private def requireValidReservation(
      proofOpt: Option[DestinationReservationProof],
      nowMs: Long
  ): Either[RejectCode, DestinationReservationProof] = proofOpt match {
    case Some(p)
        if p.reservationId.value.trim.nonEmpty && p.leaseExpiresAtMillis > 0L && p.leaseExpiresAtMillis > nowMs =>
      Right(p)
    case Some(_) | None =>
      Left(harmless(UnloadReservationRequired))
  }

  private def requireNonBlankReason(reason: String): Either[RejectCode, Unit] =
    requireCond(reason.trim.nonEmpty, ControlAuditRequired)

  private def requireCond(cond: Boolean, code: String): Either[RejectCode, Unit] =
    if (cond) Right(()) else Left(harmless(code))

  private def harmless(code: String): RejectCode = CoreRejectCodes.harmless(code)
}

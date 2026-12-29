package net.imadz.monarch.persistence.custody

import net.imadz.monarch.domain._
import net.imadz.monarch.persistence.controlplane.ControlActorContext

/** Pure decision outcome returned by the Statechart Durable Core (`CustodyReBatchCommandLogic`) and interpreted by the
  * Ephemeral Runtime Shell (`CustodyReBatch`).
  */
private[custody] sealed trait ReBatchDecision

private[custody] object ReBatchDecision {
  final case class Emit(event: CustodyReBatchEvent, hookDirective: ReBatchHookDirective) extends ReBatchDecision
  case object NoOp extends ReBatchDecision
}

/** Explicit ephemeral driver-hook directive paired with every emitted journal event. */
private[custody] sealed trait ReBatchHookDirective

private[custody] object ReBatchHookDirective {
  case object ActivateStage extends ReBatchHookDirective
  case object Deactivate extends ReBatchHookDirective
}

/** Pure, stateless Statechart command validation & event decision core for `CustodyReBatch`. Aligned 1:1 with all 9
  * locked Wave 2b4 EARS specs and `monarch_statecharts.json` `commandAllowedStates`. Zero `var`, zero `case _`
  * wildcards, overflow-safe conservation sums (`R-34`), `CCN <= 10`.
  */
private[custody] object CustodyReBatchCommandLogic {
  import CustodyReBatchCommand._
  import CustodyReBatchEvent._
  import CustodyReBatchRejectCodes._
  import CustodyReBatchState._
  import ReBatchDecision._
  import ReBatchHookDirective._

  def decideProgression(
      entityReBatchId: ReBatchId,
      state: CustodyReBatchState,
      cmd: CustodyReBatchProgressionCommand,
      nowMs: Long
  ): Either[RejectCode, ReBatchDecision] = cmd match {
    case c: InitiateReBatchCommand => decideInitiate(entityReBatchId, state, c, nowMs)
    case c: RecordSourcesLockedCommand => decideRecordSourcesLocked(entityReBatchId, state, c, nowMs)
    case c: RecordLineageCommittedCommand => decideRecordLineageCommitted(entityReBatchId, state, c, nowMs)
    case c: RecordTargetsMaterializedCommand => decideRecordTargetsMaterialized(entityReBatchId, state, c, nowMs)
  }

  def decideFaultOrComp(
      entityReBatchId: ReBatchId,
      state: CustodyReBatchState,
      cmd: CustodyReBatchFaultOrCompCommand,
      nowMs: Long
  ): Either[RejectCode, ReBatchDecision] = cmd match {
    case c: RecordSourceLockFailedCommand => decideRecordSourceLockFailed(entityReBatchId, state, c, nowMs)
    case c: RecordLocksCompensatedCommand => decideRecordLocksCompensated(entityReBatchId, state, c, nowMs)
    case c: RecordReBatchFaultCommand => decideRecordFault(entityReBatchId, state, c, nowMs)
    case c: ResolveReBatchVerificationCommand => decideResolveVerification(entityReBatchId, state, c, nowMs)
  }

  private def decideInitiate(
      entityReBatchId: ReBatchId,
      state: CustodyReBatchState,
      cmd: InitiateReBatchCommand,
      nowMs: Long
  ): Either[RejectCode, ReBatchDecision] = state match {
    case _: LockingSources | _: CommittingLineage | _: MaterializingTargets | _: CompensatingLocks =>
      Left(harmless(AlreadyExists))
    case _: Completed | _: Aborted =>
      Left(harmless(AlreadyTerminal))
    case _: Uninitialized =>
      validateAndBuildInitiated(entityReBatchId, cmd, nowMs).map(ev => Emit(ev, ActivateStage))
  }

  private def validateAndBuildInitiated(
      entityReBatchId: ReBatchId,
      cmd: InitiateReBatchCommand,
      nowMs: Long
  ): Either[RejectCode, ReBatchInitiated] =
    for {
      _ <- requireCond(isHeaderIdentityValid(entityReBatchId, cmd), InvalidId)
      _ <- requireCond(cmd.sources.nonEmpty, EmptySources)
      _ <- requireCond(cmd.targets.nonEmpty, EmptyTargets)
      _ <- requireCond(isSameWorkOrder(cmd), CrossWorkOrderForbidden)
      _ <- requireCond(isLotIdPreserved(cmd), LotIdMutationForbidden)
      _ <- requireCond(areMemberIdentitiesValid(cmd.sources, cmd.targets), InvalidId)
      totals <- validateConservationTotals(cmd.sources, cmd.targets)
    } yield ReBatchInitiated(
      reBatchId = cmd.reBatchId,
      workOrderId = cmd.workOrderId,
      lotId = cmd.lotId,
      sources = cmd.sources,
      targets = cmd.targets,
      sourceItemsTotal = totals._1,
      sourceAmountMinorTotal = totals._2,
      atMillis = nowMs
    )

  private def validateConservationTotals(
      sources: Vector[ReBatchSourceSpec],
      targets: Vector[ReBatchTargetSpec]
  ): Either[RejectCode, (Long, Long)] =
    for {
      srcItems <- safeSumBounded(sources.map(_.itemCount), 1L, EmptyProcessBatch, ItemConservationMismatch)
      srcAmt <- safeSumBounded(sources.map(_.amountMinor), 0L, NegativeAmount, AmountConservationMismatch)
      tgtItems <- safeSumBounded(targets.map(_.itemCount), 1L, EmptyProcessBatch, ItemConservationMismatch)
      _ <- requireCond(tgtItems == srcItems, ItemConservationMismatch)
      tgtAmt <- safeSumBounded(targets.map(_.amountMinor), 0L, NegativeAmount, AmountConservationMismatch)
      _ <- requireCond(tgtAmt == srcAmt, AmountConservationMismatch)
    } yield (srcItems, srcAmt)

  private def decideRecordSourcesLocked(
      entityReBatchId: ReBatchId,
      state: CustodyReBatchState,
      cmd: RecordSourcesLockedCommand,
      nowMs: Long
  ): Either[RejectCode, ReBatchDecision] =
    if (cmd.reBatchId != entityReBatchId) Left(harmless(IdMismatch))
    else {
      state match {
        case _: Uninitialized => Left(harmless(NotFound))
        case _: CommittingLineage | _: MaterializingTargets | _: CompensatingLocks => Left(harmless(InvalidPhase))
        case _: Completed | _: Aborted => Left(harmless(AlreadyTerminal))
        case locking: LockingSources =>
          for {
            _ <- requireCond(cmd.lockedItemsTotal == locking.info.sourceItemsTotal, ItemConservationMismatch)
            _ <- requireCond(
              cmd.lockedAmountMinorTotal == locking.info.sourceAmountMinorTotal,
              AmountConservationMismatch
            )
          } yield Emit(
            ReBatchSourcesLocked(entityReBatchId, cmd.lockedItemsTotal, cmd.lockedAmountMinorTotal, nowMs),
            ActivateStage
          )
      }
    }

  private def decideRecordSourceLockFailed(
      entityReBatchId: ReBatchId,
      state: CustodyReBatchState,
      cmd: RecordSourceLockFailedCommand,
      nowMs: Long
  ): Either[RejectCode, ReBatchDecision] =
    if (cmd.reBatchId != entityReBatchId) Left(harmless(IdMismatch))
    else {
      state match {
        case _: Uninitialized => Left(harmless(NotFound))
        case _: CommittingLineage | _: MaterializingTargets | _: CompensatingLocks => Left(harmless(InvalidPhase))
        case _: Completed | _: Aborted => Left(harmless(AlreadyTerminal))
        case _: LockingSources =>
          requireNonBlankReason(cmd.reason).map { _ =>
            val directive = if (cmd.hasPartialLocks) ActivateStage else Deactivate
            Emit(ReBatchSourceLockFailed(entityReBatchId, cmd.hasPartialLocks, cmd.reason, nowMs), directive)
          }
      }
    }

  private def decideRecordLineageCommitted(
      entityReBatchId: ReBatchId,
      state: CustodyReBatchState,
      cmd: RecordLineageCommittedCommand,
      nowMs: Long
  ): Either[RejectCode, ReBatchDecision] =
    if (cmd.reBatchId != entityReBatchId) Left(harmless(IdMismatch))
    else {
      state match {
        case _: Uninitialized => Left(harmless(NotFound))
        case _: LockingSources | _: MaterializingTargets | _: CompensatingLocks => Left(harmless(InvalidPhase))
        case _: Completed | _: Aborted => Left(harmless(AlreadyTerminal))
        case lineage: CommittingLineage =>
          for {
            _ <- requireCond(lineage.verification.isClear, VerificationRequired)
            _ <- requireCond(cmd.lineageReceiptId.trim.nonEmpty, LineageReceiptInvalid)
          } yield Emit(ReBatchLineageCommitted(entityReBatchId, cmd.lineageReceiptId, nowMs), ActivateStage)
      }
    }

  private def decideRecordTargetsMaterialized(
      entityReBatchId: ReBatchId,
      state: CustodyReBatchState,
      cmd: RecordTargetsMaterializedCommand,
      nowMs: Long
  ): Either[RejectCode, ReBatchDecision] =
    if (cmd.reBatchId != entityReBatchId) Left(harmless(IdMismatch))
    else {
      state match {
        case _: Uninitialized => Left(harmless(NotFound))
        case _: LockingSources | _: CommittingLineage | _: CompensatingLocks => Left(harmless(InvalidPhase))
        case _: Aborted => Left(harmless(AlreadyTerminal))
        case done: Completed =>
          checkMaterializedConservation(done.info, cmd).map(_ => NoOp)
        case mat: MaterializingTargets =>
          for {
            _ <- requireCond(mat.verification.isClear, VerificationRequired)
            _ <- checkMaterializedConservation(mat.info, cmd)
          } yield Emit(
            ReBatchTargetsMaterialized(
              entityReBatchId,
              cmd.materializedItemsTotal,
              cmd.materializedAmountMinorTotal,
              nowMs
            ),
            Deactivate
          )
      }
    }

  private def checkMaterializedConservation(
      info: ReBatchPlanInfo,
      cmd: RecordTargetsMaterializedCommand
  ): Either[RejectCode, Unit] =
    for {
      _ <- requireCond(cmd.materializedItemsTotal == info.sourceItemsTotal, ItemConservationMismatch)
      _ <- requireCond(cmd.materializedAmountMinorTotal == info.sourceAmountMinorTotal, AmountConservationMismatch)
    } yield ()

  private def decideRecordLocksCompensated(
      entityReBatchId: ReBatchId,
      state: CustodyReBatchState,
      cmd: RecordLocksCompensatedCommand,
      nowMs: Long
  ): Either[RejectCode, ReBatchDecision] =
    if (cmd.reBatchId != entityReBatchId) Left(harmless(IdMismatch))
    else {
      state match {
        case _: Uninitialized => Left(harmless(NotFound))
        case _: LockingSources | _: CommittingLineage | _: MaterializingTargets => Left(harmless(InvalidPhase))
        case _: Completed => Left(harmless(AlreadyTerminal))
        case _: Aborted => Right(NoOp)
        case comp: CompensatingLocks =>
          for {
            _ <- requireCond(comp.verification.isClear, VerificationRequired)
            _ <- requireCond(cmd.allLocksReleased, CompensationIncomplete)
          } yield Emit(ReBatchLocksCompensated(entityReBatchId, nowMs), Deactivate)
      }
    }

  private def decideRecordFault(
      entityReBatchId: ReBatchId,
      state: CustodyReBatchState,
      cmd: RecordReBatchFaultCommand,
      nowMs: Long
  ): Either[RejectCode, ReBatchDecision] =
    if (cmd.reBatchId != entityReBatchId) Left(harmless(IdMismatch))
    else {
      state match {
        case _: Uninitialized => Left(harmless(NotFound))
        case _: LockingSources => Left(harmless(InvalidPhase))
        case _: Completed | _: Aborted => Left(harmless(AlreadyTerminal))
        case stage: VerifiableReBatchStage =>
          if (!stage.verification.isClear) Right(NoOp)
          else {
            requireNonBlankReason(cmd.reason).map { _ =>
              Emit(ReBatchFaultRecorded(entityReBatchId, cmd.reason, nowMs), Deactivate)
            }
          }
      }
    }

  private def decideResolveVerification(
      entityReBatchId: ReBatchId,
      state: CustodyReBatchState,
      cmd: ResolveReBatchVerificationCommand,
      nowMs: Long
  ): Either[RejectCode, ReBatchDecision] =
    for {
      _ <- requireCond(cmd.reBatchId == entityReBatchId, IdMismatch)
      _ <- validateOperatorAudit(cmd.actor)
      ev <- validateResolutionTarget(entityReBatchId, state, cmd, nowMs)
    } yield Emit(ev, Deactivate)

  private def validateResolutionTarget(
      entityReBatchId: ReBatchId,
      state: CustodyReBatchState,
      cmd: ResolveReBatchVerificationCommand,
      nowMs: Long
  ): Either[RejectCode, ReBatchVerificationResolved] = state match {
    case _: Uninitialized | _: LockingSources | _: Completed | _: Aborted =>
      Left(harmless(NotInVerification))
    case stage: VerifiableReBatchStage if stage.verification.isClear =>
      Left(harmless(NotInVerification))
    case stage: VerifiableReBatchStage =>
      validateActiveResolution(stage, cmd).map { case (items, amt) =>
        ReBatchVerificationResolved(
          reBatchId = entityReBatchId,
          operatorId = cmd.actor.operatorId,
          reason = cmd.actor.reason,
          resolution = cmd.resolution,
          verifiedTargetItemsTotal = items,
          verifiedTargetAmountMinorTotal = amt,
          atMillis = nowMs
        )
      }
  }

  private def validateActiveResolution(
      stage: VerifiableReBatchStage,
      cmd: ResolveReBatchVerificationCommand
  ): Either[RejectCode, (Long, Long)] = cmd.resolution match {
    case ReBatchVerificationResolution.ConfirmedAborted =>
      Right((0L, 0L))
    case ReBatchVerificationResolution.ConfirmedCompleted =>
      stage match {
        case _: CompensatingLocks =>
          Left(harmless(CannotCompleteFromCompensation))
        case _: CommittingLineage | _: MaterializingTargets =>
          for {
            _ <- requireCond(cmd.verifiedTargetItemsTotal == stage.info.sourceItemsTotal, ItemConservationMismatch)
            _ <- requireCond(
              cmd.verifiedTargetAmountMinorTotal == stage.info.sourceAmountMinorTotal,
              AmountConservationMismatch
            )
          } yield (cmd.verifiedTargetItemsTotal, cmd.verifiedTargetAmountMinorTotal)
      }
  }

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

  private def isHeaderIdentityValid(entityReBatchId: ReBatchId, cmd: InitiateReBatchCommand): Boolean =
    cmd.reBatchId.value.trim.nonEmpty &&
      cmd.reBatchId == entityReBatchId &&
      cmd.workOrderId.value.trim.nonEmpty &&
      cmd.lotId.value.trim.nonEmpty

  private def isSameWorkOrder(cmd: InitiateReBatchCommand): Boolean =
    cmd.sources.forall(_.workOrderId == cmd.workOrderId) &&
      cmd.targets.forall(_.workOrderId == cmd.workOrderId)

  private def isLotIdPreserved(cmd: InitiateReBatchCommand): Boolean =
    cmd.sources.forall(_.lotId == cmd.lotId) &&
      cmd.targets.forall(_.lotId == cmd.lotId)

  private[custody] def areMemberIdentitiesValid(
      sources: Vector[ReBatchSourceSpec],
      targets: Vector[ReBatchTargetSpec]
  ): Boolean = {
    val srcFieldsOk = sources.forall(s =>
      s.poolId.value.trim.nonEmpty &&
        s.slotId.value.trim.nonEmpty &&
        s.entryId.value.trim.nonEmpty &&
        s.processBatchId.value.trim.nonEmpty
    )
    val tgtFieldsOk = targets.forall(t =>
      t.targetPoolId.value.trim.nonEmpty &&
        t.targetProcessBatchId.value.trim.nonEmpty
    )
    srcFieldsOk && tgtFieldsOk && areMemberIdsUnique(sources, targets)
  }

  private def areMemberIdsUnique(
      sources: Vector[ReBatchSourceSpec],
      targets: Vector[ReBatchTargetSpec]
  ): Boolean = {
    val srcEntries = sources.map(_.entryId).toSet
    val srcSlots = sources.map(s => (s.poolId, s.slotId)).toSet
    val srcBatches = sources.map(_.processBatchId).toSet
    val tgtBatches = targets.map(_.targetProcessBatchId).toSet
    srcEntries.size == sources.size &&
    srcSlots.size == sources.size &&
    srcBatches.size == sources.size &&
    tgtBatches.size == targets.size &&
    srcBatches.intersect(tgtBatches).isEmpty
  }

  private[custody] def safeSumBounded(
      values: Vector[Long],
      minValue: Long,
      belowMinCode: String,
      overflowCode: String
  ): Either[RejectCode, Long] =
    values.foldLeft[Either[RejectCode, Long]](Right(0L)) { (accEither, v) =>
      accEither.flatMap { acc =>
        if (v < minValue) Left(harmless(belowMinCode))
        else if (acc > Long.MaxValue - v) Left(harmless(overflowCode))
        else Right(acc + v)
      }
    }

  private def requireNonBlankReason(reason: String): Either[RejectCode, Unit] =
    requireCond(reason.trim.nonEmpty, ControlAuditRequired)

  private def requireCond(cond: Boolean, code: String): Either[RejectCode, Unit] =
    if (cond) Right(()) else Left(harmless(code))

  private def harmless(code: String): RejectCode = CoreRejectCodes.harmless(code)
}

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
  ReBatchSourceSpec,
  ReBatchTargetSpec,
  ReBatchVerificationResolution,
  ReBatchVerificationStatusNames,
  TransferDestBindingNames,
  TransferId,
  TransferVerificationResolution,
  TransferVerificationStatusNames
}
import net.imadz.monarch.persistence.readside.SpatialConservationHelper.safeSumLongs

/** Fail-closed phase, stage, binding, verification, monotonicity, and conservation validator for
  * `DeliveryTransferEvent` (12 variants) and `CustodyReBatchEvent` (8 variants), extracted from
  * `TransferReBatchReadSideFolder` (`R-14`, `R-17`, `R-21`, `R-32`, `R-34`, `R-37`, `CCN <= 10`, `<= 450` LOC).
  */
private[readside] object TransferReBatchReadSideValidator {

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

  private val VerifiableTransferStages: Set[String] = Set(
    DeliveryTransferStageNames.Acquiring,
    DeliveryTransferStageNames.InTransit,
    DeliveryTransferStageNames.Depositing
  )

  private val VerifiableReBatchPhases: Set[String] = Set(
    CustodyReBatchPhaseNames.CommittingLineage,
    CustodyReBatchPhaseNames.MaterializingTargets,
    CustodyReBatchPhaseNames.CompensatingLocks
  )

  // --- DeliveryTransfer Validation (12 variants) ---

  def validateTransfer(
      state: ReadSideProjectionState,
      envelope: ProjectionEnvelope,
      transferId: TransferId,
      event: DeliveryTransferEvent
  ): Either[RejectCode, Unit] = {
    val evId = eventTransferId(event)
    if (transferId.value != envelope.aggregateId || transferId.value.trim.isEmpty || evId != transferId) {
      Left(InvalidIdentityErr)
    } else {
      event match {
        case e: DeliveryTransferLifecycleEvent => validateTransferLifecycle(state, envelope, transferId, e)
        case e: DeliveryTransferMovementEvent => validateTransferMovement(state, transferId, e)
        case e: DeliveryTransferFaultEvent => validateTransferFault(state, transferId, e)
      }
    }
  }

  private def validateTransferLifecycle(
      state: ReadSideProjectionState,
      envelope: ProjectionEnvelope,
      transferId: TransferId,
      event: DeliveryTransferLifecycleEvent
  ): Either[RejectCode, Unit] = event match {
    case e: DeliveryTransferEvent.TransferPlanned => validateTransferPlanned(state, transferId, e)
    case e: DeliveryTransferEvent.PlannedTransferAborted =>
      for {
        _ <- requireNonBlank(e.reason)
        t <- requireTransfer(state, transferId)
        _ <- requireTransferStageClear(t, DeliveryTransferStageNames.Planned)
      } yield ()
    case e: DeliveryTransferEvent.TransferVerificationResolved =>
      validateTransferVerificationResolved(state, envelope, transferId, e)
  }

  private def validateTransferPlanned(
      state: ReadSideProjectionState,
      transferId: TransferId,
      e: DeliveryTransferEvent.TransferPlanned
  ): Either[RejectCode, Unit] =
    if (state.deliveryTransfers.contains(transferId)) Left(DuplicateEntryErr)
    else if (e.itemCount <= 0L) Left(ZeroItemsErr)
    else if (e.amountMinor < 0L) Left(NegativeAmountErr)
    else if (hasBlankTransferPlanIds(e)) Left(InvalidIdentityErr)
    else if (e.sourceLocation.value.trim == e.destLocation.value.trim) Left(FlagConflictErr)
    else if (e.atMillis <= 0L || e.leaseExpiresAtMillis <= e.atMillis) Left(InvalidTsErr)
    else Right(())

  private def hasBlankTransferPlanIds(e: DeliveryTransferEvent.TransferPlanned): Boolean =
    e.processBatchId.value.trim.isEmpty ||
      e.workOrderId.value.trim.isEmpty ||
      e.lotId.value.trim.isEmpty ||
      e.sourceLocation.value.trim.isEmpty ||
      e.destLocation.value.trim.isEmpty ||
      e.reservationId.value.trim.isEmpty ||
      e.conveyanceUnitId.exists(_.value.trim.isEmpty)

  private def validateTransferVerificationResolved(
      state: ReadSideProjectionState,
      envelope: ProjectionEnvelope,
      transferId: TransferId,
      e: DeliveryTransferEvent.TransferVerificationResolved
  ): Either[RejectCode, Unit] =
    for {
      _ <- validateAuditMatch(envelope, e.operatorId, e.reason)
      t <- requireTransfer(state, transferId)
      _ <-
        if (
          VerifiableTransferStages.contains(t.custodyStage) &&
          t.verificationStatus == TransferVerificationStatusNames.VerificationRequired
        ) Right(())
        else Left(FlagConflictErr)
      _ <- validateTransferResolutionAllowed(t, e.resolution)
    } yield ()

  private def validateTransferResolutionAllowed(
      t: DeliveryTransferView,
      resolution: TransferVerificationResolution
  ): Either[RejectCode, Unit] = {
    val deliveryForbidden =
      t.custodyStage == DeliveryTransferStageNames.Acquiring ||
        (t.custodyStage == DeliveryTransferStageNames.InTransit &&
          t.destBinding == TransferDestBindingNames.Unbound)
    if (resolution == TransferVerificationResolution.ConfirmedDelivered && deliveryForbidden) Left(FlagConflictErr)
    else Right(())
  }

  private def validateTransferMovement(
      state: ReadSideProjectionState,
      transferId: TransferId,
      event: DeliveryTransferMovementEvent
  ): Either[RejectCode, Unit] =
    requireTransfer(state, transferId).flatMap { t =>
      event match {
        case e: DeliveryTransferEvent.TransferAcquireStarted =>
          validateEpochTransition(
            t,
            DeliveryTransferStageNames.Planned,
            TransferDestBindingNames.Reserved,
            e.attemptEpoch > t.attemptEpoch
          )
        case e: DeliveryTransferEvent.TransferMaterialAcquired =>
          validateEpochTransition(
            t,
            DeliveryTransferStageNames.Acquiring,
            TransferDestBindingNames.Reserved,
            e.attemptEpoch == t.attemptEpoch && e.attemptEpoch >= 1L
          )
        case e: DeliveryTransferEvent.TransferReservationLostInTransit =>
          validateReservationLost(t, e)
        case e: DeliveryTransferEvent.TransferDivertedReservationBound =>
          validateDivertedBound(t, e)
        case e: DeliveryTransferEvent.TransferDepositStarted =>
          requireNonBlank(e.custodyKey.value).flatMap(_ =>
            validateEpochTransition(
              t,
              DeliveryTransferStageNames.InTransit,
              TransferDestBindingNames.Reserved,
              e.attemptEpoch > t.attemptEpoch
            )
          )
        case e: DeliveryTransferEvent.TransferDepositConfirmed =>
          requireNonBlank(e.depositReceiptId).flatMap(_ =>
            validateEpochTransition(
              t,
              DeliveryTransferStageNames.Depositing,
              TransferDestBindingNames.Reserved,
              e.attemptEpoch == t.attemptEpoch && e.attemptEpoch >= 1L
            )
          )
      }
    }

  private def validateEpochTransition(
      t: DeliveryTransferView,
      expectedStage: String,
      expectedBinding: String,
      epochOk: Boolean
  ): Either[RejectCode, Unit] =
    if (
      t.custodyStage == expectedStage &&
      t.destBinding == expectedBinding &&
      t.verificationStatus == TransferVerificationStatusNames.Clear &&
      epochOk
    ) Right(())
    else Left(FlagConflictErr)

  private def validateReservationLost(
      t: DeliveryTransferView,
      e: DeliveryTransferEvent.TransferReservationLostInTransit
  ): Either[RejectCode, Unit] =
    for {
      _ <- requireNonBlank(e.reason)
      _ <- requireNonBlank(e.lostReservationId.value)
      _ <-
        if (
          t.custodyStage == DeliveryTransferStageNames.InTransit &&
          t.destBinding == TransferDestBindingNames.Reserved &&
          t.reservationId.contains(e.lostReservationId)
        ) Right(())
        else Left(FlagConflictErr)
    } yield ()

  private def validateDivertedBound(
      t: DeliveryTransferView,
      e: DeliveryTransferEvent.TransferDivertedReservationBound
  ): Either[RejectCode, Unit] =
    for {
      _ <- requireNonBlank(e.newDestLocation.value)
      _ <- requireNonBlank(e.newReservationId.value)
      _ <-
        if (e.atMillis <= 0L || e.newLeaseExpiresAtMillis <= e.atMillis) Left(InvalidTsErr)
        else Right(())
      _ <-
        if (
          t.custodyStage == DeliveryTransferStageNames.InTransit &&
          t.destBinding == TransferDestBindingNames.Unbound &&
          t.verificationStatus == TransferVerificationStatusNames.Clear &&
          e.newDestLocation.value.trim != t.sourceLocation.value.trim &&
          SpatialConservationHelper.safeAdd(t.divertCount, 1L).contains(e.divertCount)
        ) Right(())
        else Left(FlagConflictErr)
    } yield ()

  private def validateTransferFault(
      state: ReadSideProjectionState,
      transferId: TransferId,
      event: DeliveryTransferFaultEvent
  ): Either[RejectCode, Unit] = {
    val expectedStage = event match {
      case _: DeliveryTransferEvent.TransferAcquireFaultRecorded => DeliveryTransferStageNames.Acquiring
      case _: DeliveryTransferEvent.TransferInTransitFaultRecorded => DeliveryTransferStageNames.InTransit
      case _: DeliveryTransferEvent.TransferDepositFaultRecorded => DeliveryTransferStageNames.Depositing
    }
    for {
      _ <- requireNonBlank(event.reason)
      t <- requireTransfer(state, transferId)
      _ <- requireTransferStageClear(t, expectedStage)
      _ <- if (event.nextAttemptEpoch > t.attemptEpoch) Right(()) else Left(FlagConflictErr)
    } yield ()
  }

  private def requireTransfer(
      state: ReadSideProjectionState,
      transferId: TransferId
  ): Either[RejectCode, DeliveryTransferView] =
    state.deliveryTransfers.get(transferId).toRight(TargetNotFoundErr)

  private def requireTransferStageClear(t: DeliveryTransferView, expectedStage: String): Either[RejectCode, Unit] =
    if (t.custodyStage == expectedStage && t.verificationStatus == TransferVerificationStatusNames.Clear) Right(())
    else Left(FlagConflictErr)

  private def eventTransferId(event: DeliveryTransferEvent): TransferId = event match {
    case e: DeliveryTransferLifecycleEvent => lifecycleTransferId(e)
    case e: DeliveryTransferMovementEvent => movementTransferId(e)
    case e: DeliveryTransferFaultEvent => e.transferId
  }

  private def lifecycleTransferId(event: DeliveryTransferLifecycleEvent): TransferId = event match {
    case e: DeliveryTransferEvent.TransferPlanned => e.transferId
    case e: DeliveryTransferEvent.PlannedTransferAborted => e.transferId
    case e: DeliveryTransferEvent.TransferVerificationResolved => e.transferId
  }

  private def movementTransferId(event: DeliveryTransferMovementEvent): TransferId = event match {
    case e: DeliveryTransferEvent.TransferAcquireStarted => e.transferId
    case e: DeliveryTransferEvent.TransferMaterialAcquired => e.transferId
    case e: DeliveryTransferEvent.TransferReservationLostInTransit => e.transferId
    case e: DeliveryTransferEvent.TransferDivertedReservationBound => e.transferId
    case e: DeliveryTransferEvent.TransferDepositStarted => e.transferId
    case e: DeliveryTransferEvent.TransferDepositConfirmed => e.transferId
  }

  // --- CustodyReBatch Validation (8 variants) ---

  def validateReBatch(
      state: ReadSideProjectionState,
      envelope: ProjectionEnvelope,
      reBatchId: ReBatchId,
      event: CustodyReBatchEvent
  ): Either[RejectCode, Unit] = {
    val evId = eventReBatchId(event)
    if (reBatchId.value != envelope.aggregateId || reBatchId.value.trim.isEmpty || evId != reBatchId) {
      Left(InvalidIdentityErr)
    } else {
      event match {
        case e: CustodyReBatchProgressionEvent => validateReBatchProgression(state, reBatchId, e)
        case e: CustodyReBatchRecoveryEvent => validateReBatchRecovery(state, envelope, reBatchId, e)
      }
    }
  }

  private def validateReBatchProgression(
      state: ReadSideProjectionState,
      reBatchId: ReBatchId,
      event: CustodyReBatchProgressionEvent
  ): Either[RejectCode, Unit] = event match {
    case e: CustodyReBatchEvent.ReBatchInitiated => validateReBatchInitiated(state, reBatchId, e)
    case e: CustodyReBatchEvent.ReBatchSourcesLocked =>
      for {
        rb <- requireReBatch(state, reBatchId)
        _ <- requireReBatchPhaseClear(rb, CustodyReBatchPhaseNames.LockingSources)
        _ <-
          if (e.lockedItemsTotal == rb.sourceItemsTotal && e.lockedAmountMinorTotal == rb.sourceAmountMinorTotal)
            Right(())
          else Left(FlagConflictErr)
      } yield ()
    case e: CustodyReBatchEvent.ReBatchLineageCommitted =>
      for {
        _ <- requireNonBlank(e.lineageReceiptId)
        rb <- requireReBatch(state, reBatchId)
        _ <- requireReBatchPhaseClear(rb, CustodyReBatchPhaseNames.CommittingLineage)
      } yield ()
    case e: CustodyReBatchEvent.ReBatchTargetsMaterialized =>
      for {
        rb <- requireReBatch(state, reBatchId)
        _ <- requireReBatchPhaseClear(rb, CustodyReBatchPhaseNames.MaterializingTargets)
        _ <-
          if (
            e.materializedItemsTotal == rb.sourceItemsTotal &&
            e.materializedAmountMinorTotal == rb.sourceAmountMinorTotal
          ) Right(())
          else Left(FlagConflictErr)
      } yield ()
  }

  private def validateReBatchInitiated(
      state: ReadSideProjectionState,
      reBatchId: ReBatchId,
      e: CustodyReBatchEvent.ReBatchInitiated
  ): Either[RejectCode, Unit] =
    for {
      _ <- if (state.custodyReBatches.contains(reBatchId)) Left(DuplicateEntryErr) else Right(())
      _ <-
        if (e.workOrderId.value.trim.isEmpty || e.lotId.value.trim.isEmpty || e.sources.isEmpty || e.targets.isEmpty)
          Left(InvalidIdentityErr)
        else Right(())
      _ <- if (e.sourceItemsTotal <= 0L) Left(ZeroItemsErr) else Right(())
      _ <- if (e.sourceAmountMinorTotal < 0L) Left(NegativeAmountErr) else Right(())
      _ <- validateSources(e.workOrderId, e.lotId, e.sources)
      _ <- validateTargets(e.workOrderId, e.lotId, e.targets)
      _ <- validateReBatchMemberUniqueness(e.sources, e.targets)
      _ <- validateReBatchPlanConservation(e)
    } yield ()

  private def validateReBatchMemberUniqueness(
      sources: Vector[ReBatchSourceSpec],
      targets: Vector[ReBatchTargetSpec]
  ): Either[RejectCode, Unit] = {
    val srcEntryUnique = sources.map(_.entryId).distinct.size == sources.size
    val srcSlotUnique = sources.map(s => (s.poolId, s.slotId)).distinct.size == sources.size
    val srcBatches = sources.map(_.processBatchId)
    val tgtBatches = targets.map(_.targetProcessBatchId)
    val srcBatchUnique = srcBatches.distinct.size == srcBatches.size
    val tgtBatchUnique = tgtBatches.distinct.size == tgtBatches.size
    val disjoint = srcBatches.toSet.intersect(tgtBatches.toSet).isEmpty
    if (srcEntryUnique && srcSlotUnique && srcBatchUnique && tgtBatchUnique && disjoint) Right(())
    else Left(DuplicateEntryErr)
  }

  private def validateSources(
      woId: WorkOrderId,
      lotId: LotId,
      sources: Vector[ReBatchSourceSpec]
  ): Either[RejectCode, Unit] =
    sources.foldLeft[Either[RejectCode, Unit]](Right(())) { (acc, s) =>
      acc.flatMap { _ =>
        if (hasBlankSourceIds(s)) Left(InvalidIdentityErr)
        else if (s.itemCount <= 0L) Left(ZeroItemsErr)
        else if (s.amountMinor < 0L) Left(NegativeAmountErr)
        else if (s.workOrderId != woId || s.lotId != lotId) Left(EntityMismatchErr)
        else Right(())
      }
    }

  private def hasBlankSourceIds(s: ReBatchSourceSpec): Boolean =
    s.poolId.value.trim.isEmpty ||
      s.slotId.value.trim.isEmpty ||
      s.entryId.value.trim.isEmpty ||
      s.processBatchId.value.trim.isEmpty ||
      s.workOrderId.value.trim.isEmpty ||
      s.lotId.value.trim.isEmpty

  private def validateTargets(
      woId: WorkOrderId,
      lotId: LotId,
      targets: Vector[ReBatchTargetSpec]
  ): Either[RejectCode, Unit] =
    targets.foldLeft[Either[RejectCode, Unit]](Right(())) { (acc, t) =>
      acc.flatMap { _ =>
        if (hasBlankTargetIds(t)) Left(InvalidIdentityErr)
        else if (t.itemCount <= 0L) Left(ZeroItemsErr)
        else if (t.amountMinor < 0L) Left(NegativeAmountErr)
        else if (t.workOrderId != woId || t.lotId != lotId) Left(EntityMismatchErr)
        else Right(())
      }
    }

  private def hasBlankTargetIds(t: ReBatchTargetSpec): Boolean =
    t.targetPoolId.value.trim.isEmpty ||
      t.targetProcessBatchId.value.trim.isEmpty ||
      t.workOrderId.value.trim.isEmpty ||
      t.lotId.value.trim.isEmpty

  private def validateReBatchPlanConservation(e: CustodyReBatchEvent.ReBatchInitiated): Either[RejectCode, Unit] = {
    val srcItemsOk = safeSumLongs(e.sources.map(_.itemCount)).contains(e.sourceItemsTotal)
    val srcAmtOk = safeSumLongs(e.sources.map(_.amountMinor)).contains(e.sourceAmountMinorTotal)
    val tgtItemsOk = safeSumLongs(e.targets.map(_.itemCount)).contains(e.sourceItemsTotal)
    val tgtAmtOk = safeSumLongs(e.targets.map(_.amountMinor)).contains(e.sourceAmountMinorTotal)
    if (srcItemsOk && srcAmtOk && tgtItemsOk && tgtAmtOk) Right(()) else Left(FlagConflictErr)
  }

  private def validateReBatchRecovery(
      state: ReadSideProjectionState,
      envelope: ProjectionEnvelope,
      reBatchId: ReBatchId,
      event: CustodyReBatchRecoveryEvent
  ): Either[RejectCode, Unit] = event match {
    case e: CustodyReBatchEvent.ReBatchSourceLockFailed =>
      for {
        _ <- requireNonBlank(e.reason)
        rb <- requireReBatch(state, reBatchId)
        _ <- requireReBatchPhaseClear(rb, CustodyReBatchPhaseNames.LockingSources)
      } yield ()
    case _: CustodyReBatchEvent.ReBatchLocksCompensated =>
      for {
        rb <- requireReBatch(state, reBatchId)
        _ <- requireReBatchPhaseClear(rb, CustodyReBatchPhaseNames.CompensatingLocks)
      } yield ()
    case e: CustodyReBatchEvent.ReBatchFaultRecorded =>
      for {
        _ <- requireNonBlank(e.reason)
        rb <- requireReBatch(state, reBatchId)
        _ <-
          if (
            VerifiableReBatchPhases.contains(rb.reBatchPhase) &&
            rb.verificationStatus == ReBatchVerificationStatusNames.Clear
          ) Right(())
          else Left(FlagConflictErr)
      } yield ()
    case e: CustodyReBatchEvent.ReBatchVerificationResolved =>
      validateReBatchVerificationResolved(state, envelope, reBatchId, e)
  }

  private def validateReBatchVerificationResolved(
      state: ReadSideProjectionState,
      envelope: ProjectionEnvelope,
      reBatchId: ReBatchId,
      e: CustodyReBatchEvent.ReBatchVerificationResolved
  ): Either[RejectCode, Unit] =
    for {
      _ <- validateAuditMatch(envelope, e.operatorId, e.reason)
      rb <- requireReBatch(state, reBatchId)
      _ <-
        if (
          VerifiableReBatchPhases.contains(rb.reBatchPhase) &&
          rb.verificationStatus == ReBatchVerificationStatusNames.VerificationRequired
        ) Right(())
        else Left(FlagConflictErr)
      _ <- validateReBatchResolutionTotals(rb, e)
    } yield ()

  private def validateReBatchResolutionTotals(
      rb: CustodyReBatchView,
      e: CustodyReBatchEvent.ReBatchVerificationResolved
  ): Either[RejectCode, Unit] = e.resolution match {
    case ReBatchVerificationResolution.ConfirmedCompleted =>
      if (
        rb.reBatchPhase != CustodyReBatchPhaseNames.CompensatingLocks &&
        e.verifiedTargetItemsTotal == rb.sourceItemsTotal &&
        e.verifiedTargetAmountMinorTotal == rb.sourceAmountMinorTotal
      ) Right(())
      else Left(FlagConflictErr)
    case ReBatchVerificationResolution.ConfirmedAborted =>
      if (e.verifiedTargetItemsTotal == 0L && e.verifiedTargetAmountMinorTotal == 0L) Right(())
      else Left(FlagConflictErr)
  }

  private def requireReBatch(
      state: ReadSideProjectionState,
      reBatchId: ReBatchId
  ): Either[RejectCode, CustodyReBatchView] =
    state.custodyReBatches.get(reBatchId).toRight(TargetNotFoundErr)

  private def requireReBatchPhaseClear(rb: CustodyReBatchView, expectedPhase: String): Either[RejectCode, Unit] =
    if (rb.reBatchPhase == expectedPhase && rb.verificationStatus == ReBatchVerificationStatusNames.Clear) Right(())
    else Left(FlagConflictErr)

  private def eventReBatchId(event: CustodyReBatchEvent): ReBatchId = event match {
    case e: CustodyReBatchProgressionEvent => progressionReBatchId(e)
    case e: CustodyReBatchRecoveryEvent => recoveryReBatchId(e)
  }

  private def progressionReBatchId(event: CustodyReBatchProgressionEvent): ReBatchId = event match {
    case e: CustodyReBatchEvent.ReBatchInitiated => e.reBatchId
    case e: CustodyReBatchEvent.ReBatchSourcesLocked => e.reBatchId
    case e: CustodyReBatchEvent.ReBatchLineageCommitted => e.reBatchId
    case e: CustodyReBatchEvent.ReBatchTargetsMaterialized => e.reBatchId
  }

  private def recoveryReBatchId(event: CustodyReBatchRecoveryEvent): ReBatchId = event match {
    case e: CustodyReBatchEvent.ReBatchSourceLockFailed => e.reBatchId
    case e: CustodyReBatchEvent.ReBatchLocksCompensated => e.reBatchId
    case e: CustodyReBatchEvent.ReBatchFaultRecorded => e.reBatchId
    case e: CustodyReBatchEvent.ReBatchVerificationResolved => e.reBatchId
  }

  private def requireNonBlank(raw: String): Either[RejectCode, Unit] =
    if (raw.trim.nonEmpty) Right(()) else Left(InvalidIdentityErr)

  private def validateAuditMatch(
      envelope: ProjectionEnvelope,
      operatorId: String,
      reason: String
  ): Either[RejectCode, Unit] = {
    val opOk = envelope.operatorId.contains(operatorId)
    val reasonOk = envelope.reason.contains(reason)
    if (operatorId.trim.nonEmpty && reason.trim.nonEmpty && opOk && reasonOk) Right(())
    else Left(InvalidIdentityErr)
  }
}

package net.imadz.monarch.persistence.custody

import net.imadz.monarch.domain._

/** Sealed journal event hierarchy for `CustodyReBatch` (strictly 1:1 with P0 §2 rows 92-99: 8 events). */
sealed trait CustodyReBatchEvent
sealed trait CustodyReBatchProgressionEvent extends CustodyReBatchEvent
sealed trait CustodyReBatchRecoveryEvent extends CustodyReBatchEvent

object CustodyReBatchEvent {

  final case class ReBatchInitiated(
      reBatchId: ReBatchId,
      workOrderId: WorkOrderId,
      lotId: LotId,
      sources: Vector[ReBatchSourceSpec],
      targets: Vector[ReBatchTargetSpec],
      sourceItemsTotal: Long,
      sourceAmountMinorTotal: Long,
      atMillis: Long
  ) extends CustodyReBatchProgressionEvent

  final case class ReBatchSourcesLocked(
      reBatchId: ReBatchId,
      lockedItemsTotal: Long,
      lockedAmountMinorTotal: Long,
      atMillis: Long
  ) extends CustodyReBatchProgressionEvent

  final case class ReBatchSourceLockFailed(
      reBatchId: ReBatchId,
      hasPartialLocks: Boolean,
      reason: String,
      atMillis: Long
  ) extends CustodyReBatchRecoveryEvent

  final case class ReBatchLineageCommitted(
      reBatchId: ReBatchId,
      lineageReceiptId: String,
      atMillis: Long
  ) extends CustodyReBatchProgressionEvent

  final case class ReBatchTargetsMaterialized(
      reBatchId: ReBatchId,
      materializedItemsTotal: Long,
      materializedAmountMinorTotal: Long,
      atMillis: Long
  ) extends CustodyReBatchProgressionEvent

  final case class ReBatchLocksCompensated(
      reBatchId: ReBatchId,
      atMillis: Long
  ) extends CustodyReBatchRecoveryEvent

  final case class ReBatchFaultRecorded(
      reBatchId: ReBatchId,
      reason: String,
      atMillis: Long
  ) extends CustodyReBatchRecoveryEvent

  final case class ReBatchVerificationResolved(
      reBatchId: ReBatchId,
      operatorId: String,
      reason: String,
      resolution: ReBatchVerificationResolution,
      verifiedTargetItemsTotal: Long,
      verifiedTargetAmountMinorTotal: Long,
      atMillis: Long
  ) extends CustodyReBatchRecoveryEvent
}

/** Statechart-driven hierarchical sum type for `CustodyReBatch` (`monarch_statecharts.json` Regions 1-3). Illegal
  * cross-phase states (`Uninitialized/LockingSources/Completed/Aborted + VerificationRequired`) are unrepresentable at
  * compile time. Every Statechart `derivedFields` entry is implemented strictly as a pure `def`.
  */
sealed trait CustodyReBatchState {
  def reBatchId: ReBatchId
  def reBatchPhaseName: String
  def verificationStatusName: String
  def sourceItemsTotal: Long
  def targetItemsTotal: Long
  def sourceAmountMinorTotal: Long
  def targetAmountMinorTotal: Long

  final def isTerminal: Boolean =
    reBatchPhaseName == CustodyReBatchPhaseNames.Completed ||
      reBatchPhaseName == CustodyReBatchPhaseNames.Aborted

  final def itemsConserved: Boolean = sourceItemsTotal == targetItemsTotal

  final def amountConserved: Boolean = sourceAmountMinorTotal == targetAmountMinorTotal

  final def lineageCommitted: Boolean =
    reBatchPhaseName == CustodyReBatchPhaseNames.MaterializingTargets ||
      reBatchPhaseName == CustodyReBatchPhaseNames.Completed

  def applyEvent(event: CustodyReBatchEvent): CustodyReBatchState
  def toView(driverHookActive: Boolean): CustodyReBatchView
}

object CustodyReBatchState {
  import CustodyReBatchEvent._

  def empty(reBatchId: ReBatchId): CustodyReBatchState = Uninitialized(reBatchId)

  sealed trait ActiveReBatchStage extends CustodyReBatchState {
    def info: ReBatchPlanInfo
    def updatedAtMillis: Long

    override def reBatchId: ReBatchId = info.reBatchId
    override def sourceItemsTotal: Long = info.sourceItemsTotal
    override def targetItemsTotal: Long = 0L
    override def sourceAmountMinorTotal: Long = info.sourceAmountMinorTotal
    override def targetAmountMinorTotal: Long = 0L
  }

  sealed trait VerifiableReBatchStage extends ActiveReBatchStage {
    def verification: ReBatchVerificationState
    def lineageReceiptOpt: Option[String]
    def lockFailureReasonOpt: Option[String]

    override def verificationStatusName: String = verification.statusName

    protected def resolveVerification(ev: ReBatchVerificationResolved): CustodyReBatchState = {
      val record = ReBatchTerminalRecord.ResolvedByVerification(
        operatorId = ev.operatorId,
        reason = ev.reason,
        resolution = ev.resolution,
        completedAtMillis = ev.atMillis
      )
      ev.resolution match {
        case ReBatchVerificationResolution.ConfirmedCompleted =>
          Completed(
            info = info,
            lineageReceiptId = lineageReceiptOpt,
            targetItemsTotal = ev.verifiedTargetItemsTotal,
            targetAmountMinorTotal = ev.verifiedTargetAmountMinorTotal,
            completion = record,
            updatedAtMillis = ev.atMillis
          )
        case ReBatchVerificationResolution.ConfirmedAborted =>
          Aborted(
            info = info,
            lineageReceiptId = lineageReceiptOpt,
            lockFailureReason = lockFailureReasonOpt,
            completion = record,
            updatedAtMillis = ev.atMillis
          )
      }
    }
  }

  sealed trait TerminalReBatchState extends CustodyReBatchState {
    def info: ReBatchPlanInfo
    def lineageReceiptId: Option[String]
    def lockFailureReason: Option[String]
    def completion: ReBatchTerminalRecord
    def updatedAtMillis: Long

    override def reBatchId: ReBatchId = info.reBatchId
    override def verificationStatusName: String = ReBatchVerificationStatusNames.Clear
    override def sourceItemsTotal: Long = info.sourceItemsTotal
    override def sourceAmountMinorTotal: Long = info.sourceAmountMinorTotal

    override def applyEvent(event: CustodyReBatchEvent): CustodyReBatchState = {
      val _ = event
      this
    }

    override def toView(driverHookActive: Boolean): CustodyReBatchView = {
      val _ = driverHookActive
      info.toReBatchView(
        reBatchPhase = reBatchPhaseName,
        verificationStatus = verificationStatusName,
        driverHookActive = false,
        targetItemsTotal = targetItemsTotal,
        targetAmountMinorTotal = targetAmountMinorTotal,
        lineageReceiptId = lineageReceiptId,
        lockFailureReason = lockFailureReason,
        faultDetail = None,
        terminalRecord = Some(completion),
        updatedAtMillis = updatedAtMillis
      )
    }
  }

  final case class Uninitialized(reBatchId: ReBatchId) extends CustodyReBatchState {
    override def reBatchPhaseName: String = CustodyReBatchPhaseNames.Uninitialized
    override def verificationStatusName: String = ReBatchVerificationStatusNames.Clear
    override def sourceItemsTotal: Long = 0L
    override def targetItemsTotal: Long = 0L
    override def sourceAmountMinorTotal: Long = 0L
    override def targetAmountMinorTotal: Long = 0L

    override def applyEvent(event: CustodyReBatchEvent): CustodyReBatchState = event match {
      case ev: ReBatchInitiated =>
        LockingSources(
          info = ReBatchPlanInfo(
            reBatchId = ev.reBatchId,
            workOrderId = ev.workOrderId,
            lotId = ev.lotId,
            sources = ev.sources,
            targets = ev.targets,
            sourceItemsTotal = ev.sourceItemsTotal,
            sourceAmountMinorTotal = ev.sourceAmountMinorTotal,
            initiatedAtMillis = ev.atMillis
          ),
          updatedAtMillis = ev.atMillis
        )
      case _: CustodyReBatchProgressionEvent => this
      case _: CustodyReBatchRecoveryEvent => this
    }

    override def toView(driverHookActive: Boolean): CustodyReBatchView = {
      val _ = driverHookActive
      CustodyReBatchView(
        reBatchId = reBatchId,
        workOrderId = None,
        lotId = None,
        reBatchPhase = reBatchPhaseName,
        verificationStatus = verificationStatusName,
        driverHookActive = false,
        sources = Vector.empty,
        targets = Vector.empty,
        sourceItemsTotal = 0L,
        targetItemsTotal = 0L,
        sourceAmountMinorTotal = 0L,
        targetAmountMinorTotal = 0L,
        lineageReceiptId = None,
        lockFailureReason = None,
        faultDetail = None,
        terminalRecord = None,
        updatedAtMillis = 0L
      )
    }
  }

  final case class LockingSources(
      info: ReBatchPlanInfo,
      updatedAtMillis: Long
  ) extends ActiveReBatchStage {
    override def reBatchPhaseName: String = CustodyReBatchPhaseNames.LockingSources
    override def verificationStatusName: String = ReBatchVerificationStatusNames.Clear

    override def applyEvent(event: CustodyReBatchEvent): CustodyReBatchState = event match {
      case ev: ReBatchSourcesLocked =>
        CommittingLineage(
          info = info,
          verification = ReBatchVerificationState.Clear,
          updatedAtMillis = ev.atMillis
        )
      case ev: ReBatchSourceLockFailed =>
        if (ev.hasPartialLocks) {
          CompensatingLocks(
            info = info,
            lockFailureReason = ev.reason,
            verification = ReBatchVerificationState.Clear,
            updatedAtMillis = ev.atMillis
          )
        } else {
          Aborted(
            info = info,
            lineageReceiptId = None,
            lockFailureReason = None,
            completion = ReBatchTerminalRecord.AbortedOnLockFailure(ev.reason, ev.atMillis),
            updatedAtMillis = ev.atMillis
          )
        }
      case _: CustodyReBatchProgressionEvent => this
      case _: CustodyReBatchRecoveryEvent => this
    }

    override def toView(driverHookActive: Boolean): CustodyReBatchView =
      info.toReBatchView(
        reBatchPhase = reBatchPhaseName,
        verificationStatus = verificationStatusName,
        driverHookActive = driverHookActive,
        targetItemsTotal = 0L,
        targetAmountMinorTotal = 0L,
        lineageReceiptId = None,
        lockFailureReason = None,
        faultDetail = None,
        terminalRecord = None,
        updatedAtMillis = updatedAtMillis
      )
  }

  final case class CommittingLineage(
      info: ReBatchPlanInfo,
      verification: ReBatchVerificationState,
      updatedAtMillis: Long
  ) extends VerifiableReBatchStage {
    override def reBatchPhaseName: String = CustodyReBatchPhaseNames.CommittingLineage
    override def lineageReceiptOpt: Option[String] = None
    override def lockFailureReasonOpt: Option[String] = None

    override def applyEvent(event: CustodyReBatchEvent): CustodyReBatchState = event match {
      case ev: ReBatchLineageCommitted =>
        MaterializingTargets(
          info = info,
          lineageReceiptId = ev.lineageReceiptId,
          verification = ReBatchVerificationState.Clear,
          updatedAtMillis = ev.atMillis
        )
      case ev: ReBatchFaultRecorded =>
        copy(
          verification = ReBatchVerificationState.VerificationRequired(ReBatchFaultDetail(ev.reason, ev.atMillis)),
          updatedAtMillis = ev.atMillis
        )
      case ev: ReBatchVerificationResolved => resolveVerification(ev)
      case _: CustodyReBatchProgressionEvent => this
      case _: CustodyReBatchRecoveryEvent => this
    }

    override def toView(driverHookActive: Boolean): CustodyReBatchView =
      info.toReBatchView(
        reBatchPhase = reBatchPhaseName,
        verificationStatus = verificationStatusName,
        driverHookActive = verification.isClear && driverHookActive,
        targetItemsTotal = 0L,
        targetAmountMinorTotal = 0L,
        lineageReceiptId = None,
        lockFailureReason = None,
        faultDetail = verification.faultDetailOpt,
        terminalRecord = None,
        updatedAtMillis = updatedAtMillis
      )
  }

  final case class MaterializingTargets(
      info: ReBatchPlanInfo,
      lineageReceiptId: String,
      verification: ReBatchVerificationState,
      updatedAtMillis: Long
  ) extends VerifiableReBatchStage {
    override def reBatchPhaseName: String = CustodyReBatchPhaseNames.MaterializingTargets
    override def lineageReceiptOpt: Option[String] = Some(lineageReceiptId)
    override def lockFailureReasonOpt: Option[String] = None

    override def applyEvent(event: CustodyReBatchEvent): CustodyReBatchState = event match {
      case ev: ReBatchTargetsMaterialized =>
        Completed(
          info = info,
          lineageReceiptId = Some(lineageReceiptId),
          targetItemsTotal = ev.materializedItemsTotal,
          targetAmountMinorTotal = ev.materializedAmountMinorTotal,
          completion = ReBatchTerminalRecord.CompletedByMaterialization(ev.atMillis),
          updatedAtMillis = ev.atMillis
        )
      case ev: ReBatchFaultRecorded =>
        copy(
          verification = ReBatchVerificationState.VerificationRequired(ReBatchFaultDetail(ev.reason, ev.atMillis)),
          updatedAtMillis = ev.atMillis
        )
      case ev: ReBatchVerificationResolved => resolveVerification(ev)
      case _: CustodyReBatchProgressionEvent => this
      case _: CustodyReBatchRecoveryEvent => this
    }

    override def toView(driverHookActive: Boolean): CustodyReBatchView =
      info.toReBatchView(
        reBatchPhase = reBatchPhaseName,
        verificationStatus = verificationStatusName,
        driverHookActive = verification.isClear && driverHookActive,
        targetItemsTotal = 0L,
        targetAmountMinorTotal = 0L,
        lineageReceiptId = Some(lineageReceiptId),
        lockFailureReason = None,
        faultDetail = verification.faultDetailOpt,
        terminalRecord = None,
        updatedAtMillis = updatedAtMillis
      )
  }

  final case class CompensatingLocks(
      info: ReBatchPlanInfo,
      lockFailureReason: String,
      verification: ReBatchVerificationState,
      updatedAtMillis: Long
  ) extends VerifiableReBatchStage {
    override def reBatchPhaseName: String = CustodyReBatchPhaseNames.CompensatingLocks
    override def lineageReceiptOpt: Option[String] = None
    override def lockFailureReasonOpt: Option[String] = Some(lockFailureReason)

    override def applyEvent(event: CustodyReBatchEvent): CustodyReBatchState = event match {
      case ev: ReBatchLocksCompensated =>
        Aborted(
          info = info,
          lineageReceiptId = None,
          lockFailureReason = None,
          completion = ReBatchTerminalRecord.AbortedAfterCompensation(lockFailureReason, ev.atMillis),
          updatedAtMillis = ev.atMillis
        )
      case ev: ReBatchFaultRecorded =>
        copy(
          verification = ReBatchVerificationState.VerificationRequired(ReBatchFaultDetail(ev.reason, ev.atMillis)),
          updatedAtMillis = ev.atMillis
        )
      case ev: ReBatchVerificationResolved => resolveVerification(ev)
      case _: CustodyReBatchProgressionEvent => this
      case _: CustodyReBatchRecoveryEvent => this
    }

    override def toView(driverHookActive: Boolean): CustodyReBatchView =
      info.toReBatchView(
        reBatchPhase = reBatchPhaseName,
        verificationStatus = verificationStatusName,
        driverHookActive = verification.isClear && driverHookActive,
        targetItemsTotal = 0L,
        targetAmountMinorTotal = 0L,
        lineageReceiptId = None,
        lockFailureReason = Some(lockFailureReason),
        faultDetail = verification.faultDetailOpt,
        terminalRecord = None,
        updatedAtMillis = updatedAtMillis
      )
  }

  final case class Completed(
      info: ReBatchPlanInfo,
      lineageReceiptId: Option[String],
      targetItemsTotal: Long,
      targetAmountMinorTotal: Long,
      completion: ReBatchTerminalRecord,
      updatedAtMillis: Long
  ) extends TerminalReBatchState {
    override def reBatchPhaseName: String = CustodyReBatchPhaseNames.Completed
    override def lockFailureReason: Option[String] = None
  }

  final case class Aborted(
      info: ReBatchPlanInfo,
      lineageReceiptId: Option[String],
      lockFailureReason: Option[String],
      completion: ReBatchTerminalRecord,
      updatedAtMillis: Long
  ) extends TerminalReBatchState {
    override def reBatchPhaseName: String = CustodyReBatchPhaseNames.Aborted
    override def targetItemsTotal: Long = 0L
    override def targetAmountMinorTotal: Long = 0L
  }
}

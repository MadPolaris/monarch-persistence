package net.imadz.monarch.persistence.custody

import net.imadz.monarch.domain._

/** Source custody entry specification bound atomically when initiating an explicit `CustodyReBatch` Saga. */
final case class ReBatchSourceSpec(
    poolId: CustodyPoolId,
    slotId: CustodySlotId,
    entryId: CustodyEntryId,
    processBatchId: ProcessBatchId,
    workOrderId: WorkOrderId,
    lotId: LotId,
    itemCount: Long,
    amountMinor: Long
)

/** Target custody batch specification preserving original `workOrderId` and `lotId`. */
final case class ReBatchTargetSpec(
    targetPoolId: CustodyPoolId,
    targetProcessBatchId: ProcessBatchId,
    workOrderId: WorkOrderId,
    lotId: LotId,
    itemCount: Long,
    amountMinor: Long
)

/** Immutable Saga plan header captured atomically on `ReBatchInitiated`. */
final case class ReBatchPlanInfo(
    reBatchId: ReBatchId,
    workOrderId: WorkOrderId,
    lotId: LotId,
    sources: Vector[ReBatchSourceSpec],
    targets: Vector[ReBatchTargetSpec],
    sourceItemsTotal: Long,
    sourceAmountMinorTotal: Long,
    initiatedAtMillis: Long
) {
  def toReBatchView(
      reBatchPhase: String,
      verificationStatus: String,
      driverHookActive: Boolean,
      targetItemsTotal: Long,
      targetAmountMinorTotal: Long,
      lineageReceiptId: Option[String],
      lockFailureReason: Option[String],
      faultDetail: Option[ReBatchFaultDetail],
      terminalRecord: Option[ReBatchTerminalRecord],
      updatedAtMillis: Long
  ): CustodyReBatchView =
    CustodyReBatchView(
      reBatchId = reBatchId,
      workOrderId = Some(workOrderId),
      lotId = Some(lotId),
      reBatchPhase = reBatchPhase,
      verificationStatus = verificationStatus,
      driverHookActive = driverHookActive,
      sources = sources,
      targets = targets,
      sourceItemsTotal = sourceItemsTotal,
      targetItemsTotal = targetItemsTotal,
      sourceAmountMinorTotal = sourceAmountMinorTotal,
      targetAmountMinorTotal = targetAmountMinorTotal,
      lineageReceiptId = lineageReceiptId,
      lockFailureReason = lockFailureReason,
      faultDetail = faultDetail,
      terminalRecord = terminalRecord,
      updatedAtMillis = updatedAtMillis
    )
}

/** Immutable audit detail recorded when a post-lock Saga phase enters sticky `VerificationRequired`. */
final case class ReBatchFaultDetail(
    reason: String,
    recordedAtMillis: Long
)

/** Region 2 (`Verification`) orthogonal sub-state for post-lock active phases (`CommittingLineage`,
  * `MaterializingTargets`, `CompensatingLocks`) — `LockingSources`, `Uninitialized`, and terminal phases cannot enter
  * `VerificationRequired`.
  */
sealed trait ReBatchVerificationState {
  def statusName: String
  def isClear: Boolean
  def faultDetailOpt: Option[ReBatchFaultDetail]
}

object ReBatchVerificationState {

  case object Clear extends ReBatchVerificationState {
    override val statusName: String = ReBatchVerificationStatusNames.Clear
    override val isClear: Boolean = true
    override val faultDetailOpt: Option[ReBatchFaultDetail] = None
  }

  final case class VerificationRequired(detail: ReBatchFaultDetail) extends ReBatchVerificationState {
    override val statusName: String = ReBatchVerificationStatusNames.VerificationRequired
    override val isClear: Boolean = false
    override val faultDetailOpt: Option[ReBatchFaultDetail] = Some(detail)
  }
}

/** Audited terminal closure provenance recorded on `Completed` or `Aborted`. */
sealed trait ReBatchTerminalRecord {
  def completedAtMillis: Long
}

object ReBatchTerminalRecord {

  final case class CompletedByMaterialization(
      completedAtMillis: Long
  ) extends ReBatchTerminalRecord

  final case class AbortedOnLockFailure(
      reason: String,
      completedAtMillis: Long
  ) extends ReBatchTerminalRecord

  final case class AbortedAfterCompensation(
      lockFailureReason: String,
      completedAtMillis: Long
  ) extends ReBatchTerminalRecord

  final case class ResolvedByVerification(
      operatorId: String,
      reason: String,
      resolution: ReBatchVerificationResolution,
      completedAtMillis: Long
  ) extends ReBatchTerminalRecord
}

package net.imadz.monarch.persistence.custody

import net.imadz.monarch.domain._

import scala.concurrent.Future

/** Typed, non-blocking request to lock all source custody entries (`LockingSources`). */
final case class ReBatchLockSourcesRequest(
    reBatchId: ReBatchId,
    workOrderId: WorkOrderId,
    lotId: LotId,
    sources: Vector[ReBatchSourceSpec],
    sourceItemsTotal: Long,
    sourceAmountMinorTotal: Long
)

/** Outcome returned asynchronously by `ReBatchExecutor.lockSources`. */
sealed trait ReBatchLockSourcesResult

object ReBatchLockSourcesResult {
  final case class SourcesLocked(lockedItemsTotal: Long, lockedAmountMinorTotal: Long) extends ReBatchLockSourcesResult
  final case class SourceLockFailed(hasPartialLocks: Boolean, reason: String) extends ReBatchLockSourcesResult
  case object PendingExternalConfirmation extends ReBatchLockSourcesResult
}

/** Typed, non-blocking request to commit explicit split/merge lineage on `LotEntity` (`CommittingLineage`). */
final case class ReBatchCommitLineageRequest(
    reBatchId: ReBatchId,
    workOrderId: WorkOrderId,
    lotId: LotId,
    sources: Vector[ReBatchSourceSpec],
    targets: Vector[ReBatchTargetSpec],
    sourceItemsTotal: Long,
    sourceAmountMinorTotal: Long
)

/** Outcome returned asynchronously by `ReBatchExecutor.commitLineage`. */
sealed trait ReBatchCommitLineageResult

object ReBatchCommitLineageResult {
  final case class LineageCommitted(lineageReceiptId: String) extends ReBatchCommitLineageResult
  final case class LineageFault(reason: String) extends ReBatchCommitLineageResult
  case object PendingExternalConfirmation extends ReBatchCommitLineageResult
}

/** Typed, non-blocking request to materialize target custody entries and consume locked sources
  * (`MaterializingTargets`).
  */
final case class ReBatchMaterializeTargetsRequest(
    reBatchId: ReBatchId,
    workOrderId: WorkOrderId,
    lotId: LotId,
    sources: Vector[ReBatchSourceSpec],
    targets: Vector[ReBatchTargetSpec],
    lineageReceiptId: String,
    sourceItemsTotal: Long,
    sourceAmountMinorTotal: Long
)

/** Outcome returned asynchronously by `ReBatchExecutor.materializeTargets`. */
sealed trait ReBatchMaterializeTargetsResult

object ReBatchMaterializeTargetsResult {
  final case class TargetsMaterialized(materializedItemsTotal: Long, materializedAmountMinorTotal: Long)
      extends ReBatchMaterializeTargetsResult
  final case class MaterializeFault(reason: String) extends ReBatchMaterializeTargetsResult
  case object PendingExternalConfirmation extends ReBatchMaterializeTargetsResult
}

/** Typed, non-blocking request to compensate and release partial source locks (`CompensatingLocks`). */
final case class ReBatchCompensateLocksRequest(
    reBatchId: ReBatchId,
    workOrderId: WorkOrderId,
    lotId: LotId,
    sources: Vector[ReBatchSourceSpec],
    lockFailureReason: String
)

/** Outcome returned asynchronously by `ReBatchExecutor.compensateLocks`. */
sealed trait ReBatchCompensateLocksResult

object ReBatchCompensateLocksResult {
  final case class LocksCompensated(allLocksReleased: Boolean) extends ReBatchCompensateLocksResult
  final case class CompensationFault(reason: String) extends ReBatchCompensateLocksResult
  case object PendingExternalConfirmation extends ReBatchCompensateLocksResult
}

/** Non-blocking Saga driver SPI invoked strictly from `CustodyReBatch`'s Ephemeral Runtime Shell (`pipeToSelf`, fenced
  * by active stage & verification status, zero `Await`, zero business vocabulary).
  */
trait ReBatchExecutor {
  def lockSources(request: ReBatchLockSourcesRequest): Future[ReBatchLockSourcesResult]
  def commitLineage(request: ReBatchCommitLineageRequest): Future[ReBatchCommitLineageResult]
  def materializeTargets(request: ReBatchMaterializeTargetsRequest): Future[ReBatchMaterializeTargetsResult]
  def compensateLocks(request: ReBatchCompensateLocksRequest): Future[ReBatchCompensateLocksResult]
}

object ReBatchExecutor {

  /** Passive executor that relies on explicit external command callbacks (`RecordSourcesLocked`,
    * `RecordLineageCommitted`, `RecordTargetsMaterialized`, `RecordLocksCompensated`, fault commands) to drive the
    * Saga.
    */
  val Passive: ReBatchExecutor = new ReBatchExecutor {
    override def lockSources(request: ReBatchLockSourcesRequest): Future[ReBatchLockSourcesResult] =
      Future.successful(ReBatchLockSourcesResult.PendingExternalConfirmation)

    override def commitLineage(request: ReBatchCommitLineageRequest): Future[ReBatchCommitLineageResult] =
      Future.successful(ReBatchCommitLineageResult.PendingExternalConfirmation)

    override def materializeTargets(
        request: ReBatchMaterializeTargetsRequest
    ): Future[ReBatchMaterializeTargetsResult] =
      Future.successful(ReBatchMaterializeTargetsResult.PendingExternalConfirmation)

    override def compensateLocks(request: ReBatchCompensateLocksRequest): Future[ReBatchCompensateLocksResult] =
      Future.successful(ReBatchCompensateLocksResult.PendingExternalConfirmation)
  }
}

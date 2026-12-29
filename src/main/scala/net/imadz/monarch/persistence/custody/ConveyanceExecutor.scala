package net.imadz.monarch.persistence.custody

import net.imadz.monarch.domain._

import scala.concurrent.Future

/** Typed, non-blocking request for source material acquisition driven by `DeliveryTransfer` (`Planned -> Acquiring`).
  */
final case class ConveyanceAcquireRequest(
    transferId: TransferId,
    processBatchId: ProcessBatchId,
    workOrderId: WorkOrderId,
    lotId: LotId,
    itemCount: Long,
    amountMinor: Long,
    sourceLocation: CustodyLocationRef,
    destLocation: CustodyLocationRef,
    reservationId: CustodyReservationId,
    attemptEpoch: Long,
    conveyanceUnitId: Option[ConveyanceUnitId]
)

/** Outcome returned asynchronously by `ConveyanceExecutor.acquire`. */
sealed trait ConveyanceAcquireResult

object ConveyanceAcquireResult {
  final case class Acquired(sourceDepartureConfirmed: Boolean) extends ConveyanceAcquireResult
  final case class AcquireFault(reason: String) extends ConveyanceAcquireResult
  case object PendingExternalConfirmation extends ConveyanceAcquireResult
}

/** Typed, non-blocking request to monitor or advance in-transit custody (`Acquiring -> InTransit`). */
final case class ConveyanceTransitRequest(
    transferId: TransferId,
    processBatchId: ProcessBatchId,
    workOrderId: WorkOrderId,
    lotId: LotId,
    itemCount: Long,
    amountMinor: Long,
    sourceLocation: CustodyLocationRef,
    destLocation: CustodyLocationRef,
    reservationId: Option[CustodyReservationId],
    attemptEpoch: Long,
    divertCount: Long,
    conveyanceUnitId: Option[ConveyanceUnitId]
)

/** Outcome returned asynchronously by `ConveyanceExecutor.monitorTransit`. */
sealed trait ConveyanceTransitResult

object ConveyanceTransitResult {
  case object TransitTrackingActive extends ConveyanceTransitResult
  final case class InTransitFault(reason: String) extends ConveyanceTransitResult
}

/** Typed, non-blocking request for destination deposit confirmation (`InTransit -> Depositing`). */
final case class ConveyanceDepositRequest(
    transferId: TransferId,
    processBatchId: ProcessBatchId,
    workOrderId: WorkOrderId,
    lotId: LotId,
    itemCount: Long,
    amountMinor: Long,
    sourceLocation: CustodyLocationRef,
    destLocation: CustodyLocationRef,
    reservationId: CustodyReservationId,
    custodyKey: CustodyKey,
    attemptEpoch: Long,
    divertCount: Long,
    conveyanceUnitId: Option[ConveyanceUnitId]
)

/** Outcome returned asynchronously by `ConveyanceExecutor.deposit`. */
sealed trait ConveyanceDepositResult

object ConveyanceDepositResult {
  final case class DepositConfirmed(depositReceiptId: String) extends ConveyanceDepositResult
  final case class DepositFault(reason: String) extends ConveyanceDepositResult
  case object PendingExternalConfirmation extends ConveyanceDepositResult
}

/** Non-blocking L1 conveyance SPI invoked strictly from `DeliveryTransfer`'s Ephemeral Runtime Shell (`pipeToSelf`,
  * fenced by `attemptEpoch`, zero `Await`, zero business domain vocabulary).
  */
trait ConveyanceExecutor {
  def acquire(request: ConveyanceAcquireRequest): Future[ConveyanceAcquireResult]
  def monitorTransit(request: ConveyanceTransitRequest): Future[ConveyanceTransitResult]
  def deposit(request: ConveyanceDepositRequest): Future[ConveyanceDepositResult]
}

object ConveyanceExecutor {

  /** Passive executor that accepts handoffs and relies on explicit external command callbacks
    * (`RecordMaterialAcquired`, `RecordDepositConfirmed`, fault commands) to advance custody stages.
    */
  val Passive: ConveyanceExecutor = new ConveyanceExecutor {
    override def acquire(request: ConveyanceAcquireRequest): Future[ConveyanceAcquireResult] =
      Future.successful(ConveyanceAcquireResult.PendingExternalConfirmation)

    override def monitorTransit(request: ConveyanceTransitRequest): Future[ConveyanceTransitResult] =
      Future.successful(ConveyanceTransitResult.TransitTrackingActive)

    override def deposit(request: ConveyanceDepositRequest): Future[ConveyanceDepositResult] =
      Future.successful(ConveyanceDepositResult.PendingExternalConfirmation)
  }
}

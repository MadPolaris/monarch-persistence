package net.imadz.monarch.persistence.custody

import akka.actor.typed.scaladsl.AskPattern._
import akka.actor.typed.{ActorRef, ActorSystem}
import akka.util.Timeout
import net.imadz.monarch.domain._
import net.imadz.monarch.persistence.custody.CustodyPoolCommand._
import net.imadz.monarch.persistence.equipment.EquipmentHostCommand.ReportMaterialDeparted
import net.imadz.monarch.persistence.equipment.EquipmentManagerCommand.RegisterBatchCommand
import net.imadz.monarch.persistence.equipment._

import java.util.concurrent.atomic.AtomicReference
import scala.concurrent.duration.FiniteDuration
import scala.concurrent.{ExecutionContext, Future}
import scala.util.control.NonFatal

/** Production actor-backed `ConveyanceExecutor` bridging `DeliveryTransfer` to real `EquipmentHost`, `CustodyPool`, and
  * `EquipmentManager` actors via non-blocking Akka Typed `ask` (zero `Await`, zero `var`, zero `case _` wildcards).
  */
private[custody] final class ActorBackedConveyanceExecutor[In <: BatchInputShape[_], RawFeedback](
    source: TransferSourceBinding,
    destRef: AtomicReference[TransferDestBindingSpec[In]],
    hosts: Map[(AreaId, EquipmentId), ActorRef[EquipmentHostCommand[In, RawFeedback]]],
    areaManagers: Map[AreaId, ActorRef[EquipmentManagerCommand[In, RawFeedback]]],
    pools: Map[CustodyPoolId, CustodyPoolDescriptor],
    askTimeout: FiniteDuration,
    clockMillis: () => Long
)(implicit system: ActorSystem[_])
    extends ConveyanceExecutor {

  private implicit val timeout: Timeout = Timeout(askTimeout)
  private implicit val ec: ExecutionContext = system.executionContext

  private val AreaIntakeReceiptPrefix: String = "area-intake"

  private def formatAskFailure(code: String, ex: Throwable): String = {
    val detail = Option(ex.getMessage).map(_.trim).filter(_.nonEmpty).getOrElse(ex.getClass.getSimpleName)
    s"$code:$detail"
  }

  def updateDestination(nextDest: TransferDestBindingSpec[In]): Unit =
    destRef.set(nextDest)

  override def acquire(request: ConveyanceAcquireRequest): Future[ConveyanceAcquireResult] =
    source match {
      case src: TransferSourceBinding.FromEquipmentHost =>
        acquireFromHost(request, src)
      case src: TransferSourceBinding.FromCustodyPool =>
        acquireFromPool(request, src)
    }

  override def monitorTransit(request: ConveyanceTransitRequest): Future[ConveyanceTransitResult] =
    if (isValidTransitEnvelope(request)) {
      Future.successful(ConveyanceTransitResult.TransitTrackingActive)
    } else {
      Future.successful(
        ConveyanceTransitResult.InTransitFault(CustodyDeliveryRejectCodes.ConveyanceBindingMismatch)
      )
    }

  override def deposit(request: ConveyanceDepositRequest): Future[ConveyanceDepositResult] =
    destRef.get() match {
      case dst: TransferDestBindingSpec.ToCustodyPool[In] =>
        depositIntoPool(request, dst)
      case dst: TransferDestBindingSpec.ToAreaInput[In] =>
        depositIntoAreaInput(request, dst)
    }

  private def acquireFromHost(
      request: ConveyanceAcquireRequest,
      src: TransferSourceBinding.FromEquipmentHost
  ): Future[ConveyanceAcquireResult] =
    if (!matchesHostSourceRequest(request, src)) {
      Future.successful(ConveyanceAcquireResult.AcquireFault(CustodyDeliveryRejectCodes.ConveyanceBindingMismatch))
    } else {
      hosts.get((src.areaId, src.equipmentId)) match {
        case None =>
          Future.successful(ConveyanceAcquireResult.AcquireFault(CustodyDeliveryRejectCodes.UnknownHost))
        case Some(hostRef) =>
          val departed = MaterialDeparted(
            equipmentId = src.equipmentId,
            areaBatchId = src.equipmentAreaBatchId,
            taskRunEpoch = src.taskRunEpoch,
            needsPostConditioning = src.needsPostConditioning,
            atMillis = clockMillis()
          )
          val proof = CustodyHandoffProof.ReservedDestination(
            reservationId = request.reservationId,
            destinationRef = request.destLocation,
            processBatchId = src.sourceProcessBatchId,
            equipmentAreaBatchId = src.equipmentAreaBatchId,
            leaseExpiresAtMillis = src.leaseExpiresAtMillis
          )
          hostRef
            .ask[Either[RejectCode, OccupancyTransitionReply]](replyTo =>
              ReportMaterialDeparted(departed, replyTo, Some(proof))
            )
            .map {
              case Right(_) => ConveyanceAcquireResult.Acquired(sourceDepartureConfirmed = true)
              case Left(err) => ConveyanceAcquireResult.AcquireFault(err.businessCode)
            }
            .recover { case NonFatal(ex) =>
              ConveyanceAcquireResult.AcquireFault(formatAskFailure(CustodyDeliveryRejectCodes.ConveyanceAskFailed, ex))
            }
      }
    }

  private def acquireFromPool(
      request: ConveyanceAcquireRequest,
      src: TransferSourceBinding.FromCustodyPool
  ): Future[ConveyanceAcquireResult] =
    if (!matchesPoolSourceRequest(request, src)) {
      Future.successful(ConveyanceAcquireResult.AcquireFault(CustodyDeliveryRejectCodes.ConveyanceBindingMismatch))
    } else {
      pools.get(src.poolId) match {
        case None =>
          Future.successful(ConveyanceAcquireResult.AcquireFault(CustodyDeliveryRejectCodes.UnknownPool))
        case Some(pool) =>
          pool.ref
            .ask[Either[RejectCode, CustodyPoolView]](replyTo =>
              WithdrawEntryCommand(
                poolId = src.poolId,
                slotId = src.slotId,
                entryId = src.entryId,
                custodyKey = src.custodyKey,
                destinationAuthorized = true,
                withdrawnItemCount = request.itemCount,
                withdrawnAmountMinor = request.amountMinor,
                replyTo = replyTo
              )
            )
            .map {
              case Right(_) => ConveyanceAcquireResult.Acquired(sourceDepartureConfirmed = true)
              case Left(err) => ConveyanceAcquireResult.AcquireFault(err.businessCode)
            }
            .recover { case NonFatal(ex) =>
              ConveyanceAcquireResult.AcquireFault(formatAskFailure(CustodyDeliveryRejectCodes.ConveyanceAskFailed, ex))
            }
      }
    }

  private def depositIntoPool(
      request: ConveyanceDepositRequest,
      dst: TransferDestBindingSpec.ToCustodyPool[In]
  ): Future[ConveyanceDepositResult] =
    if (!matchesPoolDestRequest(request, dst)) {
      Future.successful(ConveyanceDepositResult.DepositFault(CustodyDeliveryRejectCodes.ConveyanceBindingMismatch))
    } else {
      pools.get(dst.poolId) match {
        case None =>
          Future.successful(ConveyanceDepositResult.DepositFault(CustodyDeliveryRejectCodes.UnknownPool))
        case Some(pool) =>
          pool.ref
            .ask[Either[RejectCode, CustodyPoolView]](replyTo =>
              ConfirmDepositCommand(
                poolId = dst.poolId,
                slotId = dst.slotId,
                entryId = dst.entryId,
                reservationId = request.reservationId,
                processBatchId = request.processBatchId,
                custodyKey = request.custodyKey,
                depositedItemCount = request.itemCount,
                depositedAmountMinor = request.amountMinor,
                duplicateCustodyElsewhere = false,
                replyTo = replyTo
              )
            )
            .map {
              case Right(_) => ConveyanceDepositResult.DepositConfirmed(dst.entryId.value)
              case Left(err) => ConveyanceDepositResult.DepositFault(err.businessCode)
            }
            .recover { case NonFatal(ex) =>
              ConveyanceDepositResult.DepositFault(formatAskFailure(CustodyDeliveryRejectCodes.ConveyanceAskFailed, ex))
            }
      }
    }

  private def depositIntoAreaInput(
      request: ConveyanceDepositRequest,
      dst: TransferDestBindingSpec.ToAreaInput[In]
  ): Future[ConveyanceDepositResult] =
    if (!matchesAreaInputRequest(request, dst)) {
      Future.successful(ConveyanceDepositResult.DepositFault(CustodyDeliveryRejectCodes.ConveyanceBindingMismatch))
    } else {
      areaManagers.get(dst.areaId) match {
        case None =>
          Future.successful(ConveyanceDepositResult.DepositFault(CustodyDeliveryRejectCodes.UnknownArea))
        case Some(mgrRef) =>
          mgrRef
            .ask[Either[RejectCode, EquipmentManagerView]](replyTo =>
              RegisterBatchCommand(
                registration = dst.registration,
                targetEquipmentId = dst.targetEquipmentId,
                replyTo = replyTo,
                priorityTier = dst.priorityTier,
                deadlineMillis = dst.deadlineMillis
              )
            )
            .map {
              case Right(_) =>
                ConveyanceDepositResult.DepositConfirmed(
                  s"$AreaIntakeReceiptPrefix:${dst.areaId.value}:${request.processBatchId.value}"
                )
              case Left(err) => ConveyanceDepositResult.DepositFault(err.businessCode)
            }
            .recover { case NonFatal(ex) =>
              ConveyanceDepositResult.DepositFault(formatAskFailure(CustodyDeliveryRejectCodes.ConveyanceAskFailed, ex))
            }
      }
    }

  private def isValidOptionalConveyanceUnit(unitOpt: Option[ConveyanceUnitId]): Boolean = unitOpt match {
    case Some(unitId) => unitId.value.trim.nonEmpty
    case None => true
  }

  private def isValidOptionalReservationId(resOpt: Option[CustodyReservationId]): Boolean = resOpt match {
    case Some(resId) => resId.value.trim.nonEmpty
    case None => true
  }

  private def isValidOptionalDeadline(deadlineOpt: Option[Long]): Boolean = deadlineOpt match {
    case Some(d) => d >= 0L
    case None => true
  }

  private def isValidCommonTransferHeader(
      transferId: TransferId,
      processBatchId: ProcessBatchId,
      workOrderId: WorkOrderId,
      lotId: LotId,
      itemCount: Long,
      amountMinor: Long,
      attemptEpoch: Long,
      conveyanceUnitId: Option[ConveyanceUnitId]
  ): Boolean =
    transferId.value.trim.nonEmpty &&
      processBatchId.value.trim.nonEmpty &&
      workOrderId.value.trim.nonEmpty &&
      lotId.value.trim.nonEmpty &&
      itemCount >= 1L &&
      amountMinor >= 0L &&
      attemptEpoch > 0L &&
      isValidOptionalConveyanceUnit(conveyanceUnitId)

  private def isValidAcquireEnvelope(request: ConveyanceAcquireRequest): Boolean =
    isValidCommonTransferHeader(
      request.transferId,
      request.processBatchId,
      request.workOrderId,
      request.lotId,
      request.itemCount,
      request.amountMinor,
      request.attemptEpoch,
      request.conveyanceUnitId
    ) &&
      request.reservationId.value.trim.nonEmpty &&
      request.destLocation.value.trim.nonEmpty

  private def isValidTransitEnvelope(request: ConveyanceTransitRequest): Boolean =
    isValidCommonTransferHeader(
      request.transferId,
      request.processBatchId,
      request.workOrderId,
      request.lotId,
      request.itemCount,
      request.amountMinor,
      request.attemptEpoch,
      request.conveyanceUnitId
    ) &&
      request.sourceLocation.value.trim.nonEmpty &&
      request.destLocation.value.trim.nonEmpty &&
      isValidOptionalReservationId(request.reservationId) &&
      request.divertCount >= 0L

  private def isValidDepositEnvelope(request: ConveyanceDepositRequest): Boolean =
    isValidCommonTransferHeader(
      request.transferId,
      request.processBatchId,
      request.workOrderId,
      request.lotId,
      request.itemCount,
      request.amountMinor,
      request.attemptEpoch,
      request.conveyanceUnitId
    ) &&
      request.sourceLocation.value.trim.nonEmpty &&
      request.destLocation.value.trim.nonEmpty &&
      request.reservationId.value.trim.nonEmpty &&
      request.custodyKey.value.trim.nonEmpty &&
      request.divertCount >= 0L

  private def matchesHostSourceRequest(
      request: ConveyanceAcquireRequest,
      src: TransferSourceBinding.FromEquipmentHost
  ): Boolean =
    isValidAcquireEnvelope(request) &&
      src.areaId.value.trim.nonEmpty &&
      src.equipmentId.value.trim.nonEmpty &&
      src.equipmentAreaBatchId.value.trim.nonEmpty &&
      src.taskRunEpoch > 0L &&
      src.leaseExpiresAtMillis > 0L &&
      src.sourceProcessBatchId == request.processBatchId &&
      request.sourceLocation == CustodyDeliveryPlanner.hostLocationRef(src.areaId, src.equipmentId)

  private def matchesPoolSourceRequest(
      request: ConveyanceAcquireRequest,
      src: TransferSourceBinding.FromCustodyPool
  ): Boolean =
    isValidAcquireEnvelope(request) &&
      src.poolId.value.trim.nonEmpty &&
      src.slotId.value.trim.nonEmpty &&
      src.entryId.value.trim.nonEmpty &&
      src.custodyKey.value.trim.nonEmpty &&
      src.sourceProcessBatchId == request.processBatchId &&
      request.sourceLocation == CustodyDeliveryPlanner.poolLocationRef(src.poolId)

  private def matchesPoolDestRequest(
      request: ConveyanceDepositRequest,
      dst: TransferDestBindingSpec.ToCustodyPool[In]
  ): Boolean =
    isValidDepositEnvelope(request) &&
      dst.poolId.value.trim.nonEmpty &&
      dst.slotId.value.trim.nonEmpty &&
      dst.partitionId.value.trim.nonEmpty &&
      dst.entryId.value.trim.nonEmpty &&
      dst.targetNode.value.trim.nonEmpty &&
      dst.targetAreaId.value.trim.nonEmpty &&
      request.destLocation == CustodyDeliveryPlanner.poolLocationRef(dst.poolId)

  private def matchesAreaInputRequest(
      request: ConveyanceDepositRequest,
      dst: TransferDestBindingSpec.ToAreaInput[In]
  ): Boolean = {
    val pb = dst.registration.processBatch
    val m = pb.input.manifest
    isValidDepositEnvelope(request) &&
    isValidAreaDestHeader(request, dst) &&
    pb.targetAreaId == dst.areaId &&
    matchesAreaBatchIdentity(request, pb, m) &&
    matchesAreaBatchQuantities(request, m)
  }

  private def isValidAreaDestHeader(
      request: ConveyanceDepositRequest,
      dst: TransferDestBindingSpec.ToAreaInput[In]
  ): Boolean =
    dst.areaId.value.trim.nonEmpty &&
      dst.targetEquipmentId.value.trim.nonEmpty &&
      dst.registration.byteSize >= 1L &&
      dst.registration.groupKey.value.trim.nonEmpty &&
      dst.priorityTier >= 0L &&
      isValidOptionalDeadline(dst.deadlineMillis) &&
      request.destLocation == CustodyDeliveryPlanner.areaInputLocationRef(dst.areaId)

  private def matchesAreaBatchIdentity(
      request: ConveyanceDepositRequest,
      pb: ProcessBatch[In, _],
      m: BatchManifest
  ): Boolean =
    pb.processBatchId == request.processBatchId &&
      m.batchId == request.processBatchId &&
      pb.workOrderId == request.workOrderId &&
      pb.lotId == request.lotId &&
      m.lotId == request.lotId &&
      pb.originalLotId.value.trim.nonEmpty &&
      m.originalLotId == pb.originalLotId

  private def matchesAreaBatchQuantities(request: ConveyanceDepositRequest, m: BatchManifest): Boolean =
    m.itemCount == request.itemCount && m.totalAmountMinor == request.amountMinor
}

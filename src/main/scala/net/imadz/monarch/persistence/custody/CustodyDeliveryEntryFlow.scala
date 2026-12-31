package net.imadz.monarch.persistence.custody

import akka.actor.typed.scaladsl.ActorContext
import akka.actor.typed.scaladsl.AskPattern._
import akka.actor.typed.{ActorRef, ActorSystem}
import akka.util.Timeout
import net.imadz.monarch.domain._
import net.imadz.monarch.persistence.custody.CustodyDeliveryCommand._
import net.imadz.monarch.persistence.equipment.EquipmentManagerCommand.{GetManagerSnapshot, RegisterBatchCommand}
import net.imadz.monarch.persistence.equipment._
import net.imadz.monarch.persistence.lot.{LotCommand, LotMutationReply}

import scala.concurrent.{ExecutionContext, Future}
import scala.util.control.NonFatal

/** Prechecked entry-batch dispatch helper (`R-21`, `<= 160` LOC, `CCN <= 10`).
  *
  * Validates `preAdmissionValidator` and `EquipmentManager` headroom BEFORE invoking
  * `LotCommand.DispatchProcessBatchCommand`, and NEVER rolls back coordinator tracking once `LotEntity` commits.
  */
private[custody] final class CustodyDeliveryEntryFlow[In <: BatchInputShape[_], RawFeedback, Out](
    settings: CustodyDeliverySettings,
    hostOps: CustodyDeliveryHostOps[In, RawFeedback, Out],
    ctx: ActorContext[CustodyDeliveryCommand[In, RawFeedback, Out]]
) {

  private implicit val system: ActorSystem[Nothing] = ctx.system
  private implicit val ec: ExecutionContext = ctx.system.executionContext
  private implicit val askTimeout: Timeout = Timeout(settings.askTimeout)

  def runEntryDispatchFlow(
      step: RuntimeStepBinding[In, RawFeedback, Out],
      lotRef: ActorRef[LotCommand],
      mgrRef: ActorRef[EquipmentManagerCommand[In, RawFeedback]],
      hosts: Vector[(EquipmentId, ActorRef[EquipmentHostCommand[In, RawFeedback]])],
      batchCtx: ActiveBatchContext[In],
      token: FencingToken,
      replyTo: ActorRef[Either[RejectCode, EntryBatchSubmissionAck]]
  ): Unit = {
    val precheckFuture: Future[Either[RejectCode, Unit]] = hosts.headOption match {
      case None =>
        Future.successful(
          Left(CoreRejectCodes.harmless(s"${CustodyDeliveryRejectCodes.UnknownHost}:${step.areaId.value}"))
        )
      case Some((firstEqId, _)) =>
        validatePreAdmission(step, batchCtx.input, firstEqId) match {
          case Left(err) => Future.successful(Left(err))
          case Right(()) =>
            mgrRef
              .ask[EquipmentManagerView](r => GetManagerSnapshot(r))
              .map(v =>
                CustodyDeliveryPlanner.precheckManagerAdmission(v, batchCtx.input.manifest.itemCount, batchCtx.byteSize)
              )
        }
    }

    val flow: Future[Either[RejectCode, EntryBatchSubmissionAck]] = precheckFuture.flatMap {
      case Left(err) =>
        rollbackSubmittingAndFail(batchCtx.processBatchId, err)
      case Right(()) =>
        dispatchToLotThenRegisterArea(step, lotRef, mgrRef, hosts, batchCtx, token)
    }

    flow.onComplete {
      case scala.util.Success(res) => replyTo ! res
      case scala.util.Failure(ex) =>
        val err =
          CoreRejectCodes.harmless(s"${CustodyDeliveryRejectCodes.ConveyanceAskFailed}:${ex.getClass.getSimpleName}")
        rollbackSubmittingAndFail(batchCtx.processBatchId, err).onComplete(_ => replyTo ! Left(err))
    }
  }

  private def validatePreAdmission(
      step: RuntimeStepBinding[In, RawFeedback, Out],
      input: In,
      equipmentId: EquipmentId
  ): Either[RejectCode, Unit] = step.preAdmissionValidator match {
    case None => Right(())
    case Some(v) => v.validate(input, step.areaId, equipmentId)
  }

  private def rollbackSubmittingAndFail(
      processBatchId: ProcessBatchId,
      err: RejectCode
  ): Future[Either[RejectCode, EntryBatchSubmissionAck]] =
    ctx.self
      .ask[Unit](r => RollbackSubmittedBatch(processBatchId, r))
      .map(_ => Left(err))
      .recover { case NonFatal(_) => Left(err) }

  private def dispatchToLotThenRegisterArea(
      step: RuntimeStepBinding[In, RawFeedback, Out],
      lotRef: ActorRef[LotCommand],
      mgrRef: ActorRef[EquipmentManagerCommand[In, RawFeedback]],
      hosts: Vector[(EquipmentId, ActorRef[EquipmentHostCommand[In, RawFeedback]])],
      batchCtx: ActiveBatchContext[In],
      token: FencingToken
  ): Future[Either[RejectCode, EntryBatchSubmissionAck]] =
    lotRef
      .ask[Either[RejectCode, LotMutationReply]](r =>
        LotCommand.DispatchProcessBatchCommand(
          processBatchId = batchCtx.processBatchId,
          nodeId = batchCtx.nodeId,
          executionTokenId = batchCtx.executionTokenId,
          itemCount = batchCtx.input.manifest.itemCount,
          amountMinor = batchCtx.input.manifest.totalAmountMinor,
          isDecisionPoint = step.isDecisionPoint,
          replyTo = r
        )
      )
      .flatMap {
        case Left(err) => rollbackSubmittingAndFail(batchCtx.processBatchId, err)
        case Right(_) =>
          ctx.self
            .ask[Unit](r => FinalizeSubmittedBatch(batchCtx, token, r))
            .flatMap(_ => registerEntryOnAreaAndPull(step.areaId, mgrRef, hosts, batchCtx))
      }

  private def registerEntryOnAreaAndPull(
      areaId: AreaId,
      mgrRef: ActorRef[EquipmentManagerCommand[In, RawFeedback]],
      hosts: Vector[(EquipmentId, ActorRef[EquipmentHostCommand[In, RawFeedback]])],
      batchCtx: ActiveBatchContext[In]
  ): Future[Either[RejectCode, EntryBatchSubmissionAck]] =
    hosts.headOption match {
      case None =>
        Future.successful(Left(CoreRejectCodes.harmless(s"${CustodyDeliveryRejectCodes.UnknownHost}:${areaId.value}")))
      case Some((firstEqId, _)) =>
        val pb = ProcessBatch[In, Out](
          batchCtx.processBatchId,
          batchCtx.workOrderId,
          batchCtx.originalLotId,
          batchCtx.lotId,
          areaId,
          batchCtx.input
        )
        val reg = AreaBatchRegistration(pb, batchCtx.byteSize, batchCtx.groupKey)
        mgrRef
          .ask[Either[RejectCode, EquipmentManagerView]](r =>
            RegisterBatchCommand(reg, firstEqId, r, batchCtx.priorityTier, batchCtx.deadlineMillis)
          )
          .flatMap {
            case Left(err) => Future.successful(Left(err))
            case Right(_) =>
              hostOps
                .tryPullAcrossAreaHosts(areaId, hosts, mgrRef, firstEqId)
                .map {
                  case Left(err) => Left(err)
                  case Right((usedEq, eabOpt)) =>
                    Right(EntryBatchSubmissionAck(batchCtx.processBatchId, areaId, usedEq, eabOpt))
                }
                .recover { case NonFatal(ex) =>
                  Left(
                    CoreRejectCodes.harmless(
                      s"${CustodyDeliveryRuntimeRejectCodes.HostPullFailed}:${ex.getClass.getSimpleName}"
                    )
                  )
                }
          }
    }
}

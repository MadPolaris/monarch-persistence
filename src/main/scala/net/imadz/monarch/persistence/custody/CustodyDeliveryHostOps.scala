package net.imadz.monarch.persistence.custody

import akka.actor.typed.scaladsl.ActorContext
import akka.actor.typed.scaladsl.AskPattern._
import akka.actor.typed.{ActorRef, ActorSystem}
import akka.util.Timeout
import net.imadz.monarch.domain._
import net.imadz.monarch.persistence.controlplane.ControlPlaneCommand
import net.imadz.monarch.persistence.custody.CustodyDeliveryCommand._
import net.imadz.monarch.persistence.equipment.EquipmentHostCommand._
import net.imadz.monarch.persistence.equipment.EquipmentManagerCommand._
import net.imadz.monarch.persistence.equipment._

import scala.concurrent.{ExecutionContext, Future}
import scala.util.control.NonFatal

/** Stateless host pull/start, fail-closed prepare/start reconciliation, generation broadcast, progress anomaly, and
  * staged drain helper (`R-21`, `R-06`, `<= 550` LOC, `CCN <= 10`).
  */
private[custody] final class CustodyDeliveryHostOps[In <: BatchInputShape[_], RawFeedback, Out](
    settings: CustodyDeliverySettings,
    observers: CustodyDeliveryObservers,
    launcher: CustodyDeliveryTransferLauncher[In, RawFeedback, Out],
    ctx: ActorContext[CustodyDeliveryCommand[In, RawFeedback, Out]]
) {

  private implicit val system: ActorSystem[Nothing] = ctx.system
  private implicit val ec: ExecutionContext = ctx.system.executionContext
  private implicit val askTimeout: Timeout = Timeout(settings.askTimeout)

  private val ignoreAreaAckReply: ActorRef[Either[RejectCode, AreaAckResult]] =
    ctx.system.ignoreRef[Either[RejectCode, AreaAckResult]]
  private val ignoreDrainReply: ActorRef[Either[RejectCode, StagedDrainResult]] =
    ctx.system.ignoreRef[Either[RejectCode, StagedDrainResult]]
  private val ignoreMgrView: ActorRef[Either[RejectCode, EquipmentManagerView]] =
    ctx.system.ignoreRef[Either[RejectCode, EquipmentManagerView]]

  def drainSingleStagedEntry(
      topo: CoordinatorTopology[In, RawFeedback, Out],
      mgrRef: ActorRef[EquipmentManagerCommand[In, RawFeedback]],
      entry: StagedCustodyEntry[In],
      replyToOpt: Option[ActorRef[Either[RejectCode, StagedDrainResult]]]
  ): Unit =
    topo.hostsByArea.get(entry.targetAreaId).flatMap(_.headOption) match {
      case None =>
        ctx.self ! ReleaseDrainInFlight(entry.batch.processBatchId)
        replyToOpt.foreach(
          _ ! Left(CoreRejectCodes.harmless(s"${CustodyDeliveryRejectCodes.UnknownHost}:${entry.targetAreaId.value}"))
        )
      case Some((targetEqId, _)) =>
        mgrRef.ask[EquipmentManagerView](r => GetManagerSnapshot(r)).onComplete {
          case scala.util.Failure(ex) =>
            ctx.self ! ReleaseDrainInFlight(entry.batch.processBatchId)
            replyToOpt.foreach(_ ! Left(askFailCode(ex)))
          case scala.util.Success(mgrView)
              if CustodyDeliveryPlanner
                .canDirectAdmit(mgrView, entry.batch.input.manifest.itemCount, entry.batch.byteSize) =>
            val transferId = launcher.launchPoolToAreaTransfer(entry, targetEqId)
            replyToOpt.foreach(
              _ ! Right(StagedDrainResult(entry.targetAreaId, Some(entry.batch.processBatchId), Some(transferId)))
            )
          case scala.util.Success(_) =>
            ctx.self ! ReleaseDrainInFlight(entry.batch.processBatchId)
            replyToOpt.foreach(_ ! Right(StagedDrainResult(entry.targetAreaId, None, None)))
        }
    }

  def requestHostPull(
      areaId: AreaId,
      equipmentId: EquipmentId,
      mgrRef: ActorRef[EquipmentManagerCommand[In, RawFeedback]],
      hostRef: ActorRef[EquipmentHostCommand[In, RawFeedback]],
      replyToOpt: Option[ActorRef[Either[RejectCode, Option[EquipmentAreaBatchId]]]],
      autoDrainOnEmpty: Boolean = true
  ): Unit =
    pullBatchIfHostAvailable(equipmentId, mgrRef, hostRef).onComplete {
      case scala.util.Failure(ex) =>
        ctx.self ! ReleaseHostPullInFlight(areaId, equipmentId)
        reportPullOutcome(areaId, equipmentId, Left(pullFailCode(ex)), replyToOpt)
      case scala.util.Success(Left(err)) =>
        ctx.self ! ReleaseHostPullInFlight(areaId, equipmentId)
        reportPullOutcome(areaId, equipmentId, Left(err), replyToOpt)
      case scala.util.Success(Right(None)) =>
        ctx.self ! ReleaseHostPullInFlight(areaId, equipmentId)
        replyToOpt match {
          case Some(ref) => ref ! Right(None)
          case None =>
            if (autoDrainOnEmpty) ctx.self ! DrainStagedForAreaCommand(areaId, ignoreDrainReply)
        }
      case scala.util.Success(Right(Some((pulled, beforeEpoch)))) =>
        ctx.self ! CompleteHostPullAndPrepare(areaId, equipmentId, pulled, beforeEpoch, replyToOpt)
    }

  def tryPullAcrossAreaHosts(
      areaId: AreaId,
      hosts: Vector[(EquipmentId, ActorRef[EquipmentHostCommand[In, RawFeedback]])],
      mgrRef: ActorRef[EquipmentManagerCommand[In, RawFeedback]],
      fallbackEqId: EquipmentId
  ): Future[Either[RejectCode, (EquipmentId, Option[EquipmentAreaBatchId])]] =
    hosts.headOption match {
      case None => Future.successful(Right((fallbackEqId, None)))
      case Some((eqId, hostRef)) =>
        ctx.self.ask[Boolean](r => TryAcquireHostPullSlot(areaId, eqId, r)).flatMap {
          case false => tryPullAcrossAreaHosts(areaId, hosts.drop(1), mgrRef, fallbackEqId)
          case true =>
            pullBatchIfHostAvailable(eqId, mgrRef, hostRef)
              .recoverWith { case NonFatal(ex) =>
                ctx.self ! ReleaseHostPullInFlight(areaId, eqId)
                Future.failed(ex)
              }
              .flatMap {
                case Left(err) =>
                  ctx.self ! ReleaseHostPullInFlight(areaId, eqId)
                  Future.successful(Left(err))
                case Right(None) =>
                  ctx.self ! ReleaseHostPullInFlight(areaId, eqId)
                  tryPullAcrossAreaHosts(areaId, hosts.drop(1), mgrRef, fallbackEqId)
                case Right(Some((pulled, beforeEpoch))) =>
                  ctx.self
                    .ask[Either[RejectCode, Option[EquipmentAreaBatchId]]](r =>
                      CompleteHostPullAndPrepare(areaId, eqId, pulled, beforeEpoch, Some(r))
                    )
                    .map(_.map(eabOpt => (eqId, eabOpt)))
              }
        }
    }

  private def pullBatchIfHostAvailable(
      equipmentId: EquipmentId,
      mgrRef: ActorRef[EquipmentManagerCommand[In, RawFeedback]],
      hostRef: ActorRef[EquipmentHostCommand[In, RawFeedback]]
  ): Future[Either[RejectCode, Option[(AreaPullResult, Long)]]] =
    hostRef.ask[EquipmentHostView](r => GetHostSnapshot(r)).flatMap { hostView =>
      if (hostView.executionState != EquipmentState.Idle || hostView.occupancyPhase != OccupancyPhase.Available) {
        Future.successful(Right(None))
      } else {
        mgrRef
          .ask[Either[RejectCode, AreaPullResult]](r =>
            PullBatchCommand(equipmentId, grouped = false, customBuilder = None, replyTo = r)
          )
          .map {
            case Left(err) if err.businessCode == CoreRejectCodes.AreaQueueEmpty => Right(None)
            case Left(err) => Left(err)
            case Right(pulled) => Right(Some((pulled, hostView.taskRunEpoch)))
          }
      }
    }

  def prepareAndStartPulledBatch(
      areaId: AreaId,
      equipmentId: EquipmentId,
      mgrRef: ActorRef[EquipmentManagerCommand[In, RawFeedback]],
      hostRef: ActorRef[EquipmentHostCommand[In, RawFeedback]],
      pulled: AreaPullResult,
      beforeHostEpoch: Long,
      batches: Map[ProcessBatchId, ActiveBatchContext[In]],
      tokens: Map[LotId, FencingToken],
      replyToOpt: Option[ActorRef[Either[RejectCode, Option[EquipmentAreaBatchId]]]]
  ): Unit =
    pulled.batches.headOption match {
      case None =>
        ctx.self ! ReleaseHostPullInFlight(areaId, equipmentId)
        replyToOpt.foreach(_ ! Right(None))
      case Some(desc) =>
        (batches.get(desc.processBatchId), tokens.get(desc.lotId)) match {
          case (None, _) =>
            ctx.self ! ReleaseHostPullInFlight(areaId, equipmentId)
            releaseUnpreparedCapacity(mgrRef, pulled.equipmentAreaBatchId, Vector.empty)
            reportPullOutcome(
              areaId,
              equipmentId,
              Left(CoreRejectCodes.harmless(CustodyDeliveryRejectCodes.UnknownBatchContext)),
              replyToOpt
            )
          case (_, None) =>
            ctx.self ! ReleaseHostPullInFlight(areaId, equipmentId)
            releaseUnpreparedCapacity(mgrRef, pulled.equipmentAreaBatchId, Vector.empty)
            reportPullOutcome(
              areaId,
              equipmentId,
              Left(CoreRejectCodes.harmless(CustodyDeliveryRuntimeRejectCodes.MissingLotToken)),
              replyToOpt
            )
          case (Some(batchCtx), Some(token)) =>
            executePrepareAndStart(
              areaId,
              equipmentId,
              mgrRef,
              hostRef,
              pulled.equipmentAreaBatchId,
              beforeHostEpoch,
              batchCtx,
              token,
              Some(desc.itemCount),
              replyToOpt
            )
        }
    }

  def redispatchOnHost(
      areaId: AreaId,
      equipmentId: EquipmentId,
      mgrRef: ActorRef[EquipmentManagerCommand[In, RawFeedback]],
      hostRef: ActorRef[EquipmentHostCommand[In, RawFeedback]],
      entry: PendingAreaRedispatch,
      batchCtx: ActiveBatchContext[In],
      token: FencingToken,
      triedHosts: Set[EquipmentId],
      replyToOpt: Option[ActorRef[Either[RejectCode, Option[EquipmentAreaBatchId]]]]
  ): Unit =
    hostRef.ask[EquipmentHostView](r => GetHostSnapshot(r)).onComplete {
      case scala.util.Success(view)
          if view.executionState == EquipmentState.Idle && view.occupancyPhase == OccupancyPhase.Available =>
        ctx.self ! TransferActiveHostBatch(areaId, equipmentId, entry.equipmentAreaBatchId)
        executePrepareAndStart(
          areaId,
          equipmentId,
          mgrRef,
          hostRef,
          entry.equipmentAreaBatchId,
          view.taskRunEpoch,
          batchCtx,
          token,
          Some(batchCtx.input.manifest.itemCount),
          replyToOpt
        )
      case scala.util.Success(_) =>
        ctx.self ! RequeuePendingRedispatch(areaId, equipmentId, entry, triedHosts + equipmentId)
        replyToOpt.foreach(_ ! Right(None))
      case scala.util.Failure(ex) =>
        ctx.self ! RequeuePendingRedispatch(areaId, equipmentId, entry, triedHosts + equipmentId)
        reportPullOutcome(areaId, equipmentId, Left(pullFailCode(ex)), replyToOpt)
    }

  private def executePrepareAndStart(
      areaId: AreaId,
      equipmentId: EquipmentId,
      mgrRef: ActorRef[EquipmentManagerCommand[In, RawFeedback]],
      hostRef: ActorRef[EquipmentHostCommand[In, RawFeedback]],
      eabId: EquipmentAreaBatchId,
      beforeHostEpoch: Long,
      batchCtx: ActiveBatchContext[In],
      token: FencingToken,
      itemCountOpt: Option[Long],
      replyToOpt: Option[ActorRef[Either[RejectCode, Option[EquipmentAreaBatchId]]]]
  ): Unit = {
    val flow = hostRef
      .ask[HostCommandReply](r =>
        PrepareCommand[In, RawFeedback](
          batchCtx.workOrderId,
          batchCtx.lotId,
          batchCtx.processBatchId,
          batchCtx.nodeId,
          eabId,
          batchCtx.input,
          token,
          r,
          itemCountOpt
        )
      )
      .flatMap {
        case HostCommandReply.Rejected(code, _) =>
          reconcileSyncPrepareRejectIfNeeded(
            areaId,
            equipmentId,
            mgrRef,
            hostRef,
            eabId,
            beforeHostEpoch,
            batchCtx,
            code
          )
        case HostCommandReply.TransitionCompleted(_) | HostCommandReply.AlreadyApplied(_) =>
          startPreparedHost(areaId, equipmentId, mgrRef, hostRef, eabId, batchCtx, token)
      }
    flow.onComplete {
      case scala.util.Success(res) =>
        ctx.self ! ReleaseHostPullInFlight(areaId, equipmentId)
        reportPullOutcome(areaId, equipmentId, res, replyToOpt)
      case scala.util.Failure(ex) =>
        ctx.self ! ReleaseHostPullInFlight(areaId, equipmentId)
        reportPullOutcome(areaId, equipmentId, Left(pullFailCode(ex)), replyToOpt)
    }
  }

  /** Fail-closed reconciliation for synchronous pre-hook `PrepareCommand` rejects (where `taskRunEpoch` never advanced
    * and `onPrepareRejected` never fired). Snapshot ask failure fails CLOSED (preserves Manager capacity).
    */
  private def reconcileSyncPrepareRejectIfNeeded(
      areaId: AreaId,
      equipmentId: EquipmentId,
      mgrRef: ActorRef[EquipmentManagerCommand[In, RawFeedback]],
      hostRef: ActorRef[EquipmentHostCommand[In, RawFeedback]],
      eabId: EquipmentAreaBatchId,
      beforeHostEpoch: Long,
      batchCtx: ActiveBatchContext[In],
      code: RejectCode
  ): Future[Either[RejectCode, Option[EquipmentAreaBatchId]]] =
    hostRef
      .ask[EquipmentHostView](r => GetHostSnapshot(r))
      .map { afterView =>
        if (afterView.taskRunEpoch == beforeHostEpoch) {
          releaseUnpreparedCapacity(mgrRef, eabId, Vector(batchCtx.processBatchId))
        }
        Left(code)
      }
      .recover { case NonFatal(ex) =>
        observers.onCoordinationError(
          s"prepare-sync-reconcile:${areaId.value}:${equipmentId.value}:${eabId.value}",
          pullFailCode(ex)
        )
        Left(code)
      }

  /** Exhaustive `StartCommand` handling (`R-06`, `R-19`): NEVER releases capacity on `StartFailed` `(Idle, Occupied)`;
    * releases ONLY when snapshot proves `OccupancyPhase.Available && !verificationRequired` (fails closed on ask
    * error).
    */
  private def startPreparedHost(
      areaId: AreaId,
      equipmentId: EquipmentId,
      mgrRef: ActorRef[EquipmentManagerCommand[In, RawFeedback]],
      hostRef: ActorRef[EquipmentHostCommand[In, RawFeedback]],
      eabId: EquipmentAreaBatchId,
      batchCtx: ActiveBatchContext[In],
      token: FencingToken
  ): Future[Either[RejectCode, Option[EquipmentAreaBatchId]]] =
    hostRef.ask[HostCommandReply](r => StartCommand(token, r)).flatMap {
      case HostCommandReply.Rejected(code, EquipmentState.Idle) =>
        reconcileStartRejectedIdle(areaId, equipmentId, mgrRef, hostRef, eabId, batchCtx, code)
      case HostCommandReply.Rejected(code, EquipmentState.Ready) =>
        observers.onCoordinationError(s"start-sync-reject:${areaId.value}:${equipmentId.value}:${eabId.value}", code)
        Future.successful(Left(code))
      case HostCommandReply.Rejected(
            code,
            EquipmentState.Preparing | EquipmentState.Starting | EquipmentState.Running | EquipmentState.Pausing |
            EquipmentState.Paused | EquipmentState.Resuming | EquipmentState.Stopping | EquipmentState.Aborting
          ) =>
        Future.successful(Left(code))
      case HostCommandReply.TransitionCompleted(_) | HostCommandReply.AlreadyApplied(_) =>
        Future.successful(Right(Some(eabId)))
    }

  private def reconcileStartRejectedIdle(
      areaId: AreaId,
      equipmentId: EquipmentId,
      mgrRef: ActorRef[EquipmentManagerCommand[In, RawFeedback]],
      hostRef: ActorRef[EquipmentHostCommand[In, RawFeedback]],
      eabId: EquipmentAreaBatchId,
      batchCtx: ActiveBatchContext[In],
      code: RejectCode
  ): Future[Either[RejectCode, Option[EquipmentAreaBatchId]]] =
    hostRef
      .ask[EquipmentHostView](r => GetHostSnapshot(r))
      .map { view =>
        if (view.occupancyPhase == OccupancyPhase.Available && !view.verificationRequired) {
          releaseUnpreparedCapacity(mgrRef, eabId, Vector(batchCtx.processBatchId))
        }
        Left(code)
      }
      .recover { case NonFatal(ex) =>
        observers.onCoordinationError(
          s"start-idle-reconcile:${areaId.value}:${equipmentId.value}:${eabId.value}",
          pullFailCode(ex)
        )
        Left(code)
      }

  private def releaseUnpreparedCapacity(
      mgrRef: ActorRef[EquipmentManagerCommand[In, RawFeedback]],
      eabId: EquipmentAreaBatchId,
      pruneProcessBatchIds: Vector[ProcessBatchId]
  ): Unit = {
    mgrRef ! ReleaseCapacityCommand(eabId, reconcileUnstarted = false, ignoreMgrView)
    ctx.self ! ClearActiveHostBatch(eabId, pruneProcessBatchIds)
  }

  private def reportPullOutcome(
      areaId: AreaId,
      equipmentId: EquipmentId,
      res: Either[RejectCode, Option[EquipmentAreaBatchId]],
      replyToOpt: Option[ActorRef[Either[RejectCode, Option[EquipmentAreaBatchId]]]]
  ): Unit =
    replyToOpt match {
      case Some(ref) => ref ! res
      case None =>
        res match {
          case Left(err) => observers.onCoordinationError(s"host-pull:${areaId.value}:${equipmentId.value}", err)
          case Right(_) => ()
        }
    }

  def broadcastGeneration(
      topo: CoordinatorTopology[In, RawFeedback, Out],
      targetAreas: Set[AreaId],
      update: UpdateAuthoritativeGeneration
  ): Unit =
    targetAreas.foreach { areaId =>
      topo.areaManagers.get(areaId).foreach { mgrRef =>
        mgrRef.ask[Either[RejectCode, AreaGenerationUpdateAck]](r => SyncAreaGenerationCommand(update, r)).onComplete {
          case scala.util.Success(Right(ack)) =>
            topo.controlPlane ! ControlPlaneCommand.RecordAreaAckCommand(
              ack.areaId,
              ack.newGeneration,
              ignoreAreaAckReply
            )
          case scala.util.Success(Left(err)) => observers.onCoordinationError(s"gen-broadcast:${areaId.value}", err)
          case scala.util.Failure(ex) =>
            observers.onCoordinationError(s"gen-broadcast:${areaId.value}", askFailCode(ex))
        }
      }
    }

  def handlePrepareRejected(
      topo: CoordinatorTopology[In, RawFeedback, Out],
      areaId: AreaId,
      fact: PrepareRejectionFact,
      knownEabOpt: Option[EquipmentAreaBatchId]
  ): Unit =
    for {
      mgrRef <- topo.areaManagers.get(areaId)
      hostRef <- topo.hosts.get((areaId, fact.equipmentId))
    } {
      knownEabOpt match {
        case Some(eabId) => accountPrepareFailureOnManager(mgrRef, areaId, fact, eabId)
        case None =>
          hostRef.ask[EquipmentHostView](r => GetHostSnapshot(r)).onComplete {
            case scala.util.Failure(ex) =>
              observers.onCoordinationError(s"prep-rejected:${areaId.value}", askFailCode(ex))
            case scala.util.Success(hView) =>
              val eabOpt = hView.activeAreaBatchId.orElse(hView.provenanceAnchor.map(_.equipmentAreaBatchId))
              eabOpt.foreach(accountPrepareFailureOnManager(mgrRef, areaId, fact, _))
          }
      }
    }

  private def accountPrepareFailureOnManager(
      mgrRef: ActorRef[EquipmentManagerCommand[In, RawFeedback]],
      areaId: AreaId,
      fact: PrepareRejectionFact,
      eabId: EquipmentAreaBatchId
  ): Unit =
    mgrRef
      .ask[Either[RejectCode, PrepareFailureAction]](r => AccountPrepareFailedCommand(eabId, fact.code, r))
      .onComplete {
        case scala.util.Success(Right(_: PrepareFailureAction.RedispatchInArea)) =>
          ctx.self ! RedispatchPreparedBatch(areaId, fact.equipmentId, eabId)
        case scala.util.Success(Right(rel: PrepareFailureAction.ReleaseAndReturnSameStep)) =>
          ctx.self ! ClearActiveHostBatch(eabId, rel.processBatchIds)
          val pbId = rel.processBatchIds.headOption.getOrElse(ProcessBatchId(eabId.value))
          observers.onBackpressure(areaId, pbId, fact.code)
        case scala.util.Success(Right(_: PrepareFailureAction.HoldForVerification)) =>
          ctx.self ! MarkPrepareVerificationHold(areaId, fact.equipmentId, eabId)
          observers.onDangerousKeepAliveAlert(fact.equipmentId, fact.code)
        case scala.util.Success(Left(err)) => observers.onCoordinationError(s"prep-account:${areaId.value}", err)
        case scala.util.Failure(ex) => observers.onCoordinationError(s"prep-account:${areaId.value}", askFailCode(ex))
      }

  def handleProgressReport(
      topo: CoordinatorTopology[In, RawFeedback, Out],
      activeBatches: Map[ProcessBatchId, ActiveBatchContext[In]],
      knownBatchOpt: Option[ActiveBatchContext[In]],
      areaId: AreaId,
      equipmentId: EquipmentId,
      equipmentAreaBatchId: EquipmentAreaBatchId,
      rawFeedback: RawFeedback
  ): Unit =
    knownBatchOpt match {
      case Some(batchCtx) =>
        evaluateProgressAssessment(topo, batchCtx, equipmentId, equipmentAreaBatchId, rawFeedback)
      case None =>
        topo.hosts.get((areaId, equipmentId)).foreach { hostRef =>
          hostRef.ask[EquipmentHostView](r => GetHostSnapshot(r)).onComplete {
            case scala.util.Failure(ex) =>
              observers.onProgressAnomaly(equipmentId, equipmentAreaBatchId, askFailCode(ex))
            case scala.util.Success(hView) =>
              val activeBatchOpt =
                hView.activeLotId
                  .flatMap(lotId => activeBatches.values.find(b => b.lotId == lotId && b.areaId == areaId))
              activeBatchOpt.foreach(
                evaluateProgressAssessment(topo, _, equipmentId, equipmentAreaBatchId, rawFeedback)
              )
          }
        }
    }

  private def evaluateProgressAssessment(
      topo: CoordinatorTopology[In, RawFeedback, Out],
      batchCtx: ActiveBatchContext[In],
      equipmentId: EquipmentId,
      equipmentAreaBatchId: EquipmentAreaBatchId,
      rawFeedback: RawFeedback
  ): Unit =
    topo.registry.classifyProgress(batchCtx.nodeId, rawFeedback, batchCtx.input) match {
      case Right(ProgressAssessment.FlagAnomaly(code)) =>
        observers.onProgressAnomaly(equipmentId, equipmentAreaBatchId, code)
      case Right(ProgressAssessment.Continue) => ()
      case Left(err) => observers.onProgressAnomaly(equipmentId, equipmentAreaBatchId, err)
    }

  private def askFailCode(ex: Throwable): RejectCode =
    CoreRejectCodes.harmless(s"${CustodyDeliveryRejectCodes.ConveyanceAskFailed}:${ex.getClass.getSimpleName}")

  private def pullFailCode(ex: Throwable): RejectCode =
    CoreRejectCodes.harmless(s"${CustodyDeliveryRuntimeRejectCodes.HostPullFailed}:${ex.getClass.getSimpleName}")
}

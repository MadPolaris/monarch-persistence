package net.imadz.monarch.persistence.custody

import akka.actor.typed.scaladsl.ActorContext
import akka.actor.typed.scaladsl.AskPattern._
import akka.actor.typed.{ActorRef, ActorSystem}
import akka.util.Timeout
import net.imadz.monarch.domain._
import net.imadz.monarch.persistence.custody.CustodyDeliveryCommand._
import net.imadz.monarch.persistence.equipment.EquipmentManagerCommand.GetManagerSnapshot
import net.imadz.monarch.persistence.equipment._
import net.imadz.monarch.persistence.lot.{LotCommand, LotMutationReply, TopologyEdgeRequest}
import net.imadz.monarch.persistence.workorder.{WorkOrderCommand, WorkOrderMutationReply}

import java.time.Instant
import scala.concurrent.ExecutionContext

/** Stateless next-hop routing, rework loop recording, terminal departure, and WorkOrder CONWIP release helper
  * (`W2b4-07b1`, `R-21`, `<= 260` LOC, `CCN <= 10`).
  */
private[custody] final class CustodyDeliveryTerminalOps[In <: BatchInputShape[_], RawFeedback, Out](
    settings: CustodyDeliverySettings,
    observers: CustodyDeliveryObservers,
    clock: () => Instant,
    launcher: CustodyDeliveryTransferLauncher[In, RawFeedback, Out],
    ctx: ActorContext[CustodyDeliveryCommand[In, RawFeedback, Out]]
) {

  private implicit val system: ActorSystem[Nothing] = ctx.system
  private implicit val ec: ExecutionContext = ctx.system.executionContext
  private implicit val askTimeout: Timeout = Timeout(settings.askTimeout)

  private val TerminalExitRefPrefix: String = "terminal"

  def recordReworkLoop(
      lotRef: ActorRef[LotCommand],
      env: HostFeedbackEnvelope,
      toNode: NodeId,
      attemptNo: Int,
      itemCount: Long,
      amountMinor: Long
  ): Unit = {
    val edge = TopologyEdgeRequest.ReworkLoop(
      fromNodeId = env.nodeId,
      toNodeId = toNode,
      attemptNo = attemptNo,
      itemCount = itemCount,
      amountMinor = amountMinor,
      nodeReversible = true,
      conservationPreserved = true
    )
    lotRef.ask[Either[RejectCode, LotMutationReply]](r => LotCommand.RecordTopologyEdgeCommand(edge, r)).onComplete {
      case scala.util.Success(Right(_)) => ()
      case scala.util.Success(Left(err)) =>
        observers.onCoordinationError(s"rework-edge:${env.feedbackId.value}", err)
      case scala.util.Failure(ex) =>
        reportAskError(s"rework-edge:${env.feedbackId.value}", ex)
    }
  }

  def sendTerminalConwipUpdate(
      topo: CoordinatorTopology[In, RawFeedback, Out],
      workOrderId: WorkOrderId,
      settlementClass: SettlementClass,
      itemCount: Long,
      amountMinor: Long,
      countsTowardConservation: Boolean,
      releasedByteSize: Long,
      contextLabel: String
  ): Unit =
    topo.workOrders.get(workOrderId).foreach { woRef =>
      val primaryBytes = if (settlementClass == SettlementClass.Uncertain) 0L else releasedByteSize
      woRef
        .ask[Either[RejectCode, WorkOrderMutationReply]](r =>
          CustodyDeliveryPlanner.buildTerminalConwipUpdate(
            settlementClass,
            itemCount,
            amountMinor,
            countsTowardConservation,
            replyTo = r,
            releasedByteSize = primaryBytes
          )
        )
        .onComplete {
          case scala.util.Success(Right(_)) => ()
          case scala.util.Success(Left(err))
              if primaryBytes > 0L && err.businessCode == CoreRejectCodes.OutcomeConservationBroken =>
            askWorkOrderConwip(
              woRef,
              workOrderId,
              contextLabel,
              r =>
                CustodyDeliveryPlanner.buildTerminalConwipUpdate(
                  settlementClass,
                  itemCount,
                  amountMinor,
                  countsTowardConservation,
                  replyTo = r,
                  releasedByteSize = 0L
                )
            )
          case scala.util.Success(Left(err)) =>
            observers.onCoordinationError(s"$contextLabel:${workOrderId.value}", err)
          case scala.util.Failure(ex) =>
            reportAskError(s"$contextLabel:${workOrderId.value}", ex)
        }
    }

  private def askWorkOrderConwip(
      woRef: ActorRef[WorkOrderCommand],
      workOrderId: WorkOrderId,
      contextLabel: String,
      buildCmd: ActorRef[Either[RejectCode, WorkOrderMutationReply]] => WorkOrderCommand
  ): Unit =
    woRef.ask[Either[RejectCode, WorkOrderMutationReply]](buildCmd).onComplete {
      case scala.util.Success(Right(_)) => ()
      case scala.util.Success(Left(err)) =>
        observers.onCoordinationError(s"$contextLabel:${workOrderId.value}", err)
      case scala.util.Failure(ex) =>
        reportAskError(s"$contextLabel:${workOrderId.value}", ex)
    }

  def routeNextHopDirectOrBuffered(
      topo: CoordinatorTopology[In, RawFeedback, Out],
      env: HostFeedbackEnvelope,
      nextCtx: ActiveBatchContext[In],
      ackHostOutboxAfterAcquire: Boolean
  ): Unit = {
    def bufferToPool(): Unit =
      launcher.unloadHostToPool(
        topo,
        env,
        nextCtx,
        nextCtx.nodeId,
        nextCtx.areaId,
        preferSharedStaging = false,
        StagedCustodyPurpose.BufferedForArea,
        ackHostOutboxAfterAcquire
      )
    topo.areaManagers.get(nextCtx.areaId) match {
      case None => bufferToPool()
      case Some(mgrRef) =>
        mgrRef.ask[EquipmentManagerView](r => GetManagerSnapshot(r)).onComplete {
          case scala.util.Success(mgrView)
              if CustodyDeliveryPlanner.canDirectAdmit(mgrView, nextCtx.input.manifest.itemCount, nextCtx.byteSize) =>
            launcher.launchHostToAreaDirectTransfer(topo, env, nextCtx, ackHostOutboxAfterAcquire)
          case scala.util.Success(_) | scala.util.Failure(_) => bufferToPool()
        }
    }
  }

  def completeHostDepartureForTerminal(
      topo: CoordinatorTopology[In, RawFeedback, Out],
      env: HostFeedbackEnvelope,
      batchCtx: ActiveBatchContext[In],
      settlementClass: SettlementClass,
      ackHostOutbox: Boolean,
      terminalPruneAction: Option[TerminalPruneAction] = None
  ): Unit = settlementClass match {
    case SettlementClass.Uncertain =>
      completeUncertainHostDeparture(topo, env, batchCtx, ackHostOutbox, terminalPruneAction)
    case SettlementClass.Succeeded | SettlementClass.Failed =>
      executeTerminalVerifiedExit(topo, env, ackHostOutbox, terminalPruneAction)
  }

  private def completeUncertainHostDeparture(
      topo: CoordinatorTopology[In, RawFeedback, Out],
      env: HostFeedbackEnvelope,
      batchCtx: ActiveBatchContext[In],
      ackHostOutbox: Boolean,
      terminalPruneAction: Option[TerminalPruneAction]
  ): Unit = {
    def unloadToQuarantine(): Unit =
      launcher.unloadHostToPool(
        topo,
        env,
        batchCtx,
        batchCtx.nodeId,
        batchCtx.areaId,
        preferSharedStaging = true,
        StagedCustodyPurpose.UncertainQuarantine,
        ackHostOutbox,
        terminalPruneAction
      )
    env.completionKind match {
      case HostCompletionKind.UncertainFault =>
        topo.hosts.get((env.areaId, env.equipmentId)) match {
          case None =>
            observers.onCoordinationError(
              s"uncertain-host:${env.processBatchId.value}",
              CoreRejectCodes.harmless(s"${CustodyDeliveryRejectCodes.UnknownHost}:${env.areaId.value}")
            )
            if (ackHostOutbox) ctx.self ! ReleaseOutboxInFlight(env.feedbackId)
          case Some(hostRef) =>
            hostRef
              .ask[EquipmentHostView](r => EquipmentHostCommand.GetHostSnapshot(r))
              .onComplete(
                applyUncertainHostSnapshot(_, env, ackHostOutbox, terminalPruneAction, () => unloadToQuarantine())
              )
        }
      case HostCompletionKind.TerminalReport | HostCompletionKind.Aborted | HostCompletionKind.GracefulStopped =>
        unloadToQuarantine()
    }
  }

  private def applyUncertainHostSnapshot(
      result: scala.util.Try[EquipmentHostView],
      env: HostFeedbackEnvelope,
      ackHostOutbox: Boolean,
      terminalPruneAction: Option[TerminalPruneAction],
      unloadToQuarantine: () => Unit
  ): Unit = result match {
    case scala.util.Success(v) =>
      val hostMovedPast =
        v.taskRunEpoch != env.taskRunEpoch || !v.activeAreaBatchId.contains(env.equipmentAreaBatchId)
      if (hostMovedPast) {
        completeAlreadyClearedHost(env, ackHostOutbox)
      } else {
        v.occupancyPhase match {
          case OccupancyPhase.StoppedAwaitingUnload => unloadToQuarantine()
          case OccupancyPhase.Occupied =>
            ctx.self ! RegisterVerificationHold(
              env.areaId,
              env.equipmentId,
              env.equipmentAreaBatchId,
              env.taskRunEpoch,
              env.processBatchId,
              terminalPruneAction
            )
            if (ackHostOutbox) ctx.self ! CompleteOutboxFeedback(env.feedbackId, env.processBatchId)
          case OccupancyPhase.Available | OccupancyPhase.PostConditioning =>
            completeAlreadyClearedHost(env, ackHostOutbox)
        }
      }
    case scala.util.Failure(ex) =>
      reportAskError(s"uncertain-host:${env.processBatchId.value}", ex)
      if (ackHostOutbox) ctx.self ! ReleaseOutboxInFlight(env.feedbackId)
  }

  private def completeAlreadyClearedHost(
      env: HostFeedbackEnvelope,
      ackHostOutbox: Boolean
  ): Unit = {
    ctx.self ! ApplyTerminalPrune(TerminalPruneAction(pruneBatchId = Some(env.processBatchId)))
    if (ackHostOutbox) ctx.self ! CompleteOutboxFeedback(env.feedbackId, env.processBatchId)
  }

  private def executeTerminalVerifiedExit(
      topo: CoordinatorTopology[In, RawFeedback, Out],
      env: HostFeedbackEnvelope,
      ackHostOutbox: Boolean,
      terminalPruneAction: Option[TerminalPruneAction]
  ): Unit =
    (topo.terminalExitActor, topo.hosts.get((env.areaId, env.equipmentId))) match {
      case (None, _) =>
        observers.onCoordinationError(
          s"terminal-exit:${env.processBatchId.value}",
          CoreRejectCodes.harmless(CustodyDeliveryRuntimeRejectCodes.TerminalExitAuditMissing)
        )
        if (ackHostOutbox) ctx.self ! ReleaseOutboxInFlight(env.feedbackId)
      case (_, None) =>
        observers.onCoordinationError(
          s"terminal-exit:${env.processBatchId.value}",
          CoreRejectCodes.harmless(s"${CustodyDeliveryRejectCodes.UnknownHost}:${env.areaId.value}")
        )
        if (ackHostOutbox) ctx.self ! ReleaseOutboxInFlight(env.feedbackId)
      case (Some(actor), Some(hostRef)) =>
        sendTerminalDeparture(topo, hostRef, actor, env, ackHostOutbox, terminalPruneAction)
    }

  private def sendTerminalDeparture(
      topo: CoordinatorTopology[In, RawFeedback, Out],
      hostRef: ActorRef[EquipmentHostCommand[In, RawFeedback]],
      actor: net.imadz.monarch.persistence.controlplane.ControlActorContext,
      env: HostFeedbackEnvelope,
      ackHostOutbox: Boolean,
      terminalPruneAction: Option[TerminalPruneAction]
  ): Unit = {
    val departed = MaterialDeparted(
      env.equipmentId,
      env.equipmentAreaBatchId,
      env.taskRunEpoch,
      topo.registry.defaultNeedsPostConditioning,
      clock().toEpochMilli
    )
    val proof =
      CustodyHandoffProof.TerminalVerifiedExit(actor, Some(s"$TerminalExitRefPrefix:${env.processBatchId.value}"))
    hostRef
      .ask[Either[RejectCode, OccupancyTransitionReply]](r =>
        EquipmentHostCommand.ReportMaterialDeparted(departed, r, Some(proof))
      )
      .onComplete {
        case scala.util.Success(Right(_)) =>
          terminalPruneAction.foreach(action => ctx.self ! ApplyTerminalPrune(action))
          if (ackHostOutbox) ctx.self ! CompleteOutboxFeedback(env.feedbackId, env.processBatchId)
        case scala.util.Success(Left(err)) if err.businessCode == CoreRejectCodes.StaleTaskRunEpoch =>
          reconcileStaleTerminalDeparture(hostRef, env, ackHostOutbox, terminalPruneAction, err)
        case scala.util.Success(Left(err)) =>
          observers.onCoordinationError(s"terminal-exit:${env.processBatchId.value}", err)
          if (ackHostOutbox) ctx.self ! ReleaseOutboxInFlight(env.feedbackId)
        case scala.util.Failure(ex) =>
          reportAskError(s"terminal-exit:${env.processBatchId.value}", ex)
          if (ackHostOutbox) ctx.self ! ReleaseOutboxInFlight(env.feedbackId)
      }
  }

  private def reconcileStaleTerminalDeparture(
      hostRef: ActorRef[EquipmentHostCommand[In, RawFeedback]],
      env: HostFeedbackEnvelope,
      ackHostOutbox: Boolean,
      terminalPruneAction: Option[TerminalPruneAction],
      staleErr: RejectCode
  ): Unit =
    hostRef.ask[EquipmentHostView](r => EquipmentHostCommand.GetHostSnapshot(r)).onComplete {
      case scala.util.Success(view) if view.taskRunEpoch > env.taskRunEpoch =>
        terminalPruneAction.foreach(action => ctx.self ! ApplyTerminalPrune(action))
        if (ackHostOutbox) ctx.self ! CompleteOutboxFeedback(env.feedbackId, env.processBatchId)
      case scala.util.Success(_) =>
        observers.onCoordinationError(s"terminal-exit:${env.processBatchId.value}", staleErr)
        if (ackHostOutbox) ctx.self ! ReleaseOutboxInFlight(env.feedbackId)
      case scala.util.Failure(ex) =>
        reportAskError(s"terminal-exit:${env.processBatchId.value}", ex)
        if (ackHostOutbox) ctx.self ! ReleaseOutboxInFlight(env.feedbackId)
    }

  private def reportAskError(context: String, ex: Throwable): Unit =
    observers.onCoordinationError(
      context,
      CoreRejectCodes.harmless(s"${CustodyDeliveryRejectCodes.ConveyanceAskFailed}:${ex.getClass.getSimpleName}")
    )
}

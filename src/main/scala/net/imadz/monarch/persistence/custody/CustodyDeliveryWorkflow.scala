package net.imadz.monarch.persistence.custody

import akka.actor.typed.scaladsl.ActorContext
import akka.actor.typed.scaladsl.AskPattern._
import akka.actor.typed.{ActorRef, ActorSystem}
import akka.util.Timeout
import net.imadz.monarch.domain._
import net.imadz.monarch.persistence.controlplane.{ControlPlaneCommand, ControlPlaneView}
import net.imadz.monarch.persistence.custody.CustodyDeliveryCommand._
import net.imadz.monarch.persistence.equipment._
import net.imadz.monarch.persistence.lot.{LotCommand, LotMutationReply}

import scala.concurrent.{ExecutionContext, Future}

/** Stateless core outbox classification and routing workflow (`W2b4-07b1`, `R-21`, `<= 270` LOC, `CCN <= 10`).
  *
  * Handles `GracefulStopHold`, conserved terminal exits, and direct/buffered next-hop + rework transitions. Explicitly
  * fails closed on `ForkDispatch` and Breakpoint-parked staging (enabled in `W2b4-07b2`).
  */
private[custody] final class CustodyDeliveryWorkflow[In <: BatchInputShape[_], RawFeedback, Out](
    settings: CustodyDeliverySettings,
    observers: CustodyDeliveryObservers,
    launcher: CustodyDeliveryTransferLauncher[In, RawFeedback, Out],
    terminalOps: CustodyDeliveryTerminalOps[In, RawFeedback, Out],
    ctx: ActorContext[CustodyDeliveryCommand[In, RawFeedback, Out]]
) {

  private implicit val system: ActorSystem[Nothing] = ctx.system
  private implicit val ec: ExecutionContext = ctx.system.executionContext
  private implicit val askTimeout: Timeout = Timeout(settings.askTimeout)

  private val BreakpointParkedEventName: String = "BreakpointDispatchParked"

  def processOutboxEnvelope(
      topo: CoordinatorTopology[In, RawFeedback, Out],
      env: HostFeedbackEnvelope,
      batchCtx: ActiveBatchContext[In],
      lotHistory: HistorySummary
  ): Unit =
    topo.registry.classifyEnvelope(env, batchCtx.input) match {
      case Left(err) =>
        observers.onCoordinationError(s"classify:${env.feedbackId.value}", err)
        ctx.self ! ReleaseOutboxInFlight(env.feedbackId)
      case Right(ClassifiedFeedback.GracefulStopHold) =>
        launcher.unloadHostToPool(
          topo,
          env,
          batchCtx,
          batchCtx.nodeId,
          batchCtx.areaId,
          preferSharedStaging = true,
          purpose = StagedCustodyPurpose.BufferedForArea,
          ackHostOutboxAfterAcquire = true
        )
      case Right(ClassifiedFeedback.ConservedOutcomes(outcomes, isDecisionPoint)) =>
        val routeCtx = RouteContext[Out](
          env.workOrderId,
          batchCtx.originalLotId,
          env.lotId,
          env.nodeId,
          env.processBatchId,
          batchCtx.executionTokenId,
          env.feedbackId,
          lotHistory,
          outcomes
        )
        topo.registry.decideRoute(routeCtx) match {
          case Left(err) =>
            observers.onCoordinationError(s"route:${env.feedbackId.value}", err)
            ctx.self ! ReleaseOutboxInFlight(env.feedbackId)
          case Right(decisions) =>
            executeRouteDecisions(topo, env, batchCtx, lotHistory, isDecisionPoint, decisions)
        }
    }

  private def executeRouteDecisions(
      topo: CoordinatorTopology[In, RawFeedback, Out],
      env: HostFeedbackEnvelope,
      batchCtx: ActiveBatchContext[In],
      lotHistory: HistorySummary,
      isDecisionPoint: Boolean,
      decisions: Vector[RouteDecision]
  ): Unit =
    if (decisions.size != 1) {
      observers.onCoordinationError(
        s"route-decisions:${env.feedbackId.value}",
        CoreRejectCodes.harmless(CustodyDeliveryRuntimeRejectCodes.UnsupportedSplitOutcomes)
      )
      ctx.self ! ReleaseOutboxInFlight(env.feedbackId)
    } else {
      decisions.headOption.foreach {
        case d: RouteDecision.SettleTerminal =>
          executeTerminalDecision(topo, env, batchCtx, isDecisionPoint, d)
        case d: RouteDecision.DispatchNext =>
          executeNextHopDecision(topo, env, batchCtx, lotHistory, isDecisionPoint, d.dispatch)
        case _: RouteDecision.ForkDispatch =>
          observers.onCoordinationError(
            s"fork-deferred:${env.feedbackId.value}",
            CoreRejectCodes.harmless(s"${CustodyDeliveryRuntimeRejectCodes.UnsupportedRouteFlow}:ForkDispatch")
          )
          ctx.self ! ReleaseOutboxInFlight(env.feedbackId)
      }
    }

  private def executeTerminalDecision(
      topo: CoordinatorTopology[In, RawFeedback, Out],
      env: HostFeedbackEnvelope,
      batchCtx: ActiveBatchContext[In],
      isDecisionPoint: Boolean,
      decision: RouteDecision.SettleTerminal
  ): Unit =
    if (!batchCtx.countsTowardConservation) {
      val pruneAction =
        if (decision.settlementClass != SettlementClass.Uncertain)
          Some(TerminalPruneAction(pruneBatchId = Some(env.processBatchId)))
        else None
      terminalOps.completeHostDepartureForTerminal(
        topo,
        env,
        batchCtx,
        decision.settlementClass,
        ackHostOutbox = true,
        terminalPruneAction = pruneAction
      )
    } else {
      settleConservedTerminalOnLot(topo, env, batchCtx, isDecisionPoint, decision)
    }

  private def settleConservedTerminalOnLot(
      topo: CoordinatorTopology[In, RawFeedback, Out],
      env: HostFeedbackEnvelope,
      batchCtx: ActiveBatchContext[In],
      isDecisionPoint: Boolean,
      decision: RouteDecision.SettleTerminal
  ): Unit =
    topo.lots.get(env.lotId) match {
      case None =>
        observers.onCoordinationError(
          s"terminal-lot:${env.lotId.value}",
          CoreRejectCodes.harmless(CustodyDeliveryRejectCodes.UnknownLot)
        )
        ctx.self ! ReleaseOutboxInFlight(env.feedbackId)
      case Some(lotRef) =>
        lotRef
          .ask[Either[RejectCode, LotMutationReply]](r =>
            LotCommand.SettleFeedbackCommand(
              feedbackId = env.feedbackId,
              processBatchId = env.processBatchId,
              nodeId = env.nodeId,
              batchItems = decision.itemCount,
              batchAmountMinor = decision.amountMinor,
              settlementClass = decision.settlementClass,
              isTerminalSettlement = true,
              isDecisionPointNode = isDecisionPoint,
              replyTo = r
            )
          )
          .onComplete {
            case scala.util.Failure(ex) =>
              observers.onCoordinationError(s"settle-terminal:${env.feedbackId.value}", askFailCode(ex))
              ctx.self ! ReleaseOutboxInFlight(env.feedbackId)
            case scala.util.Success(Left(err)) =>
              observers.onCoordinationError(s"settle-terminal:${env.feedbackId.value}", err)
              ctx.self ! ReleaseOutboxInFlight(env.feedbackId)
            case scala.util.Success(Right(reply)) =>
              if (reply.emittedEvents.nonEmpty) {
                ctx.self ! RecordLotPhysicalHistory(
                  env.lotId,
                  env.nodeId,
                  decision.settlementClass,
                  decision.itemCount,
                  env.completedAtMillis
                )
                notifyWorkOrderTerminalConwip(topo, env.workOrderId, decision, batchCtx)
              }
              val pruneAction =
                if (decision.settlementClass != SettlementClass.Uncertain)
                  Some(TerminalPruneAction(pruneBatchId = Some(env.processBatchId)))
                else None
              terminalOps.completeHostDepartureForTerminal(
                topo,
                env,
                batchCtx,
                decision.settlementClass,
                ackHostOutbox = true,
                terminalPruneAction = pruneAction
              )
          }
    }

  private def executeNextHopDecision(
      topo: CoordinatorTopology[In, RawFeedback, Out],
      env: HostFeedbackEnvelope,
      batchCtx: ActiveBatchContext[In],
      lotHistory: HistorySummary,
      isDecisionPoint: Boolean,
      mainDispatch: SealedDispatch
  ): Unit =
    topo.registry.materializeDispatch(mainDispatch).flatMap { hop =>
      topo.registry
        .validateReworkTransition(env.nodeId, hop.targetNode, batchCtx.visitedNodes, lotHistory)
        .map(att => (hop, att))
    } match {
      case Left(err) =>
        observers.onCoordinationError(s"materialize-hop:${env.feedbackId.value}", err)
        ctx.self ! ReleaseOutboxInFlight(env.feedbackId)
      case Right((hop, reworkAttemptOpt)) =>
        val nextCtx = batchCtx.copy(
          processBatchId = hop.processBatchId,
          nodeId = hop.targetNode,
          areaId = hop.targetAreaId,
          input = hop.input,
          byteSize = hop.encodedByteSize,
          visitedNodes = batchCtx.visitedNodes + env.nodeId
        )
        if (!batchCtx.countsTowardConservation) {
          terminalOps.routeNextHopDirectOrBuffered(topo, env, nextCtx, ackHostOutboxAfterAcquire = true)
        } else {
          settleConservedNextHop(topo, env, batchCtx, isDecisionPoint, nextCtx, reworkAttemptOpt)
        }
    }

  private def settleConservedNextHop(
      topo: CoordinatorTopology[In, RawFeedback, Out],
      env: HostFeedbackEnvelope,
      sourceCtx: ActiveBatchContext[In],
      isDecisionPoint: Boolean,
      nextCtx: ActiveBatchContext[In],
      reworkAttemptOpt: Option[Int]
  ): Unit =
    topo.lots.get(env.lotId) match {
      case None =>
        observers.onCoordinationError(
          s"next-hop-lot:${env.lotId.value}",
          CoreRejectCodes.harmless(CustodyDeliveryRejectCodes.UnknownLot)
        )
        ctx.self ! ReleaseOutboxInFlight(env.feedbackId)
      case Some(lotRef) =>
        topo.controlPlane
          .ask[ControlPlaneView](r => ControlPlaneCommand.GetControlPlaneSnapshot(r))
          .flatMap { cpView =>
            val matchedRules =
              cpView.breakpointPolicy.matchingRules(env.workOrderId, env.lotId, nextCtx.nodeId).map(_.ruleId)
            if (matchedRules.nonEmpty) {
              Future.successful(
                Left(
                  CoreRejectCodes.harmless(
                    s"${CustodyDeliveryRuntimeRejectCodes.UnsupportedRouteFlow}:BreakpointParked"
                  )
                )
              )
            } else {
              askSettleNextHop(lotRef, env, sourceCtx, isDecisionPoint, nextCtx)
            }
          }
          .onComplete {
            case scala.util.Failure(ex) =>
              observers.onCoordinationError(s"settle-hop:${env.feedbackId.value}", askFailCode(ex))
              ctx.self ! ReleaseOutboxInFlight(env.feedbackId)
            case scala.util.Success(Left(err)) =>
              observers.onCoordinationError(s"settle-hop:${env.feedbackId.value}", err)
              ctx.self ! ReleaseOutboxInFlight(env.feedbackId)
            case scala.util.Success(Right(reply)) =>
              handleSettledConservedNextHopReply(topo, lotRef, env, sourceCtx, nextCtx, reworkAttemptOpt, reply)
          }
    }

  private def handleSettledConservedNextHopReply(
      topo: CoordinatorTopology[In, RawFeedback, Out],
      lotRef: ActorRef[LotCommand],
      env: HostFeedbackEnvelope,
      sourceCtx: ActiveBatchContext[In],
      nextCtx: ActiveBatchContext[In],
      reworkAttemptOpt: Option[Int],
      reply: LotMutationReply
  ): Unit = {
    val isParked =
      reply.emittedEvents.contains(BreakpointParkedEventName) ||
        (reply.emittedEvents.isEmpty && reply.view.pendingBreakpointItems > 0L)
    if (isParked) {
      observers.onCoordinationError(
        s"bp-deferred:${env.feedbackId.value}",
        CoreRejectCodes.harmless(s"${CustodyDeliveryRuntimeRejectCodes.UnsupportedRouteFlow}:BreakpointParked")
      )
      ctx.self ! ReleaseOutboxInFlight(env.feedbackId)
    } else {
      if (reply.emittedEvents.nonEmpty) {
        ctx.self ! RecordLotPhysicalHistory(
          env.lotId,
          env.nodeId,
          SettlementClass.Succeeded,
          sourceCtx.input.manifest.itemCount,
          env.completedAtMillis
        )
        reworkAttemptOpt.foreach(att =>
          terminalOps.recordReworkLoop(
            lotRef,
            env,
            nextCtx.nodeId,
            att,
            sourceCtx.input.manifest.itemCount,
            sourceCtx.input.manifest.totalAmountMinor
          )
        )
      }
      terminalOps.routeNextHopDirectOrBuffered(topo, env, nextCtx, ackHostOutboxAfterAcquire = true)
    }
  }

  private def askSettleNextHop(
      lotRef: ActorRef[LotCommand],
      env: HostFeedbackEnvelope,
      sourceCtx: ActiveBatchContext[In],
      isDecisionPoint: Boolean,
      nextCtx: ActiveBatchContext[In]
  ): Future[Either[RejectCode, LotMutationReply]] =
    lotRef.ask[Either[RejectCode, LotMutationReply]](r =>
      LotCommand.SettleFeedbackCommand(
        feedbackId = env.feedbackId,
        processBatchId = env.processBatchId,
        nodeId = env.nodeId,
        batchItems = sourceCtx.input.manifest.itemCount,
        batchAmountMinor = sourceCtx.input.manifest.totalAmountMinor,
        settlementClass = SettlementClass.Succeeded,
        isTerminalSettlement = false,
        isDecisionPointNode = isDecisionPoint,
        nextHopNodeId = Some(nextCtx.nodeId),
        nextHopExecutionTokenId = Some(nextCtx.executionTokenId),
        nextHopProcessBatchId = Some(nextCtx.processBatchId),
        nextHopBreakpointRuleIds = Vector.empty,
        nextHopBreakpointHoldId = None,
        replyTo = r
      )
    )

  private def notifyWorkOrderTerminalConwip(
      topo: CoordinatorTopology[In, RawFeedback, Out],
      workOrderId: WorkOrderId,
      decision: RouteDecision.SettleTerminal,
      batchCtx: ActiveBatchContext[In]
  ): Unit =
    terminalOps.sendTerminalConwipUpdate(
      topo,
      workOrderId,
      decision.settlementClass,
      decision.itemCount,
      decision.amountMinor,
      batchCtx.countsTowardConservation,
      batchCtx.byteSize,
      contextLabel = "wo-conwip"
    )

  private def askFailCode(ex: Throwable): RejectCode =
    CoreRejectCodes.harmless(s"${CustodyDeliveryRejectCodes.ConveyanceAskFailed}:${ex.getClass.getSimpleName}")
}

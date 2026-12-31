package net.imadz.monarch.persistence.custody

import akka.actor.typed.ActorRef
import akka.actor.typed.scaladsl.ActorContext
import net.imadz.monarch.domain._
import net.imadz.monarch.persistence.custody.CustodyDeliveryCommand._
import net.imadz.monarch.persistence.equipment.EquipmentHostCommand.ReceiveFeedbackAck

import java.time.Instant

/** Pure-ADT state transitions for `DeliveryTransfer` lifecycle (`W2b4-07b1`, `R-21`, `<= 270` LOC, `CCN <= 10`, zero
  * `case _`).
  */
private[custody] final class CustodyDeliveryTransferTransitions[In <: BatchInputShape[_], RawFeedback, Out](
    observers: CustodyDeliveryObservers,
    clock: () => Instant,
    launcher: CustodyDeliveryTransferLauncher[In, RawFeedback, Out],
    ctx: ActorContext[CustodyDeliveryCommand[In, RawFeedback, Out]]
) {

  private type CoordState = CoordinatorState[In, RawFeedback, Out]

  private val ignoreAckReply: ActorRef[Either[RejectCode, Unit]] = ctx.system.ignoreRef[Either[RejectCode, Unit]]

  def handleTransferInternal(
      state: CoordinatorState[In, RawFeedback, Out],
      msg: CustodyDeliveryTransferInternal[In, RawFeedback, Out]
  ): CoordinatorState[In, RawFeedback, Out] = msg match {
    case c: LaunchTransferCommand[In, RawFeedback, Out] => handleLaunchTransfer(state, c)
    case c: TransferPlanFailed[In, RawFeedback, Out] => handleTransferPlanFailed(state, c)
    case c: UpdateTransferPlanDestination[In, RawFeedback, Out] => handleUpdateTransferDest(state, c)
    case c: HandleTransferMaterialAcquired[In, RawFeedback, Out] => handleMaterialAcquired(state, c)
    case c: HandleTransferDivertedBound[In, RawFeedback, Out] => handleDivertedBound(state, c)
    case c: HandleTransferStartupFailed[In, RawFeedback, Out] => handleTransferStartupFailed(state, c)
    case c: RecordPendingExpiredReservation[In, RawFeedback, Out] => handleRecordPendingExpired(state, c)
    case c: ReleaseDrainInFlight[In, RawFeedback, Out] => handleReleaseDrainInFlight(state, c)
    case c: TransferActorTerminated[In, RawFeedback, Out] =>
      state.copy(stoppingTransfers = state.stoppingTransfers - c.transferId)
  }

  def handleTransferTerminal(
      state: CoordinatorState[In, RawFeedback, Out],
      view: DeliveryTransferView
  ): CoordinatorState[In, RawFeedback, Out] =
    state.transfers.get(view.transferId) match {
      case None => state
      case Some(plan) =>
        val baseState = state.copy(transfers = state.transfers.removed(view.transferId))
        if (view.custodyStage == DeliveryTransferStageNames.Delivered) {
          handleTransferDeposited(stopTransferActor(baseState, plan), plan)
        } else if (view.custodyStage == DeliveryTransferStageNames.AbortedAtSource) {
          handleTransferAbortedAtSource(stopTransferActor(baseState, plan), plan)
        } else {
          baseState
        }
    }

  private def stopTransferActor(
      state: CoordinatorState[In, RawFeedback, Out],
      plan: ActiveTransferPlan[In]
  ): CoordinatorState[In, RawFeedback, Out] =
    if (state.stoppingTransfers.contains(plan.transferId)) state
    else {
      ctx.watchWith(plan.transferRef, TransferActorTerminated(plan.transferId))
      ctx.stop(plan.transferRef)
      state.copy(stoppingTransfers = state.stoppingTransfers + plan.transferId)
    }

  def handleCompleteOutbox(
      state: CoordinatorState[In, RawFeedback, Out],
      c: CompleteOutboxFeedback[In, RawFeedback, Out],
      preserveTargetBatchId: Option[ProcessBatchId] = None
  ): CoordinatorState[In, RawFeedback, Out] = {
    val flightOpt = state.outbox.get(c.feedbackId)
    for {
      topo <- state.topology
      flight <- flightOpt
      hostRef <- topo.hosts.get(flight.origin)
    } {
      hostRef ! ReceiveFeedbackAck(FeedbackAck(c.processBatchId, c.feedbackId), ignoreAckReply)
    }
    val nextBatches = pruneCompletedOutboxBatch(state.batches, c.processBatchId, flightOpt, preserveTargetBatchId)
    state.copy(batches = nextBatches, outbox = state.outbox.removed(c.feedbackId))
  }

  private def pruneCompletedOutboxBatch(
      batches: Map[ProcessBatchId, TrackedBatch[In]],
      processBatchId: ProcessBatchId,
      flightOpt: Option[OutboxFlight],
      preserveTargetBatchId: Option[ProcessBatchId]
  ): Map[ProcessBatchId, TrackedBatch[In]] =
    if (preserveTargetBatchId.contains(processBatchId)) batches
    else
      batches.get(processBatchId) match {
        case Some(TrackedBatch(_, BatchStage.ActiveInArea(aId, _))) =>
          val sameOriginArea = flightOpt match {
            case Some(flight) => flight.origin._1 == aId
            case None => true
          }
          if (sameOriginArea) batches.removed(processBatchId) else batches
        case Some(_) | None => batches
      }

  private def handleLaunchTransfer(
      state: CoordinatorState[In, RawFeedback, Out],
      c: LaunchTransferCommand[In, RawFeedback, Out]
  ): CoordinatorState[In, RawFeedback, Out] = state.topology match {
    case None => state
    case Some(topo) =>
      val capturedPre = c.preAcquire.copy(previousBatch = state.batches.get(c.batch.processBatchId))
      val plan = launcher.executeLaunchTransferOnActorThread(topo, c.copy(preAcquire = capturedPre))
      state.withTransferLaunched(plan, c.registerBatchContext)
  }

  private def handleTransferPlanFailed(
      state: CoordinatorState[In, RawFeedback, Out],
      c: TransferPlanFailed[In, RawFeedback, Out]
  ): CoordinatorState[In, RawFeedback, Out] = {
    observers.onBackpressure(c.areaId, c.processBatchId, c.reason)
    c.releaseOutboxFeedbackId.fold(state)(state.withOutboxReleased)
  }

  private def handleUpdateTransferDest(
      state: CoordinatorState[In, RawFeedback, Out],
      c: UpdateTransferPlanDestination[In, RawFeedback, Out]
  ): CoordinatorState[In, RawFeedback, Out] =
    (state.topology, state.transfers.get(c.transferId)) match {
      case (Some(topo), Some(plan)) =>
        plan.executor.updateDestination(c.newDest)
        val updated = plan.copy(
          destLocation = c.newDestLocation,
          reservationId = c.newReservationId,
          leaseExpiresAtMillis = c.newLeaseExpiresAtMillis,
          dest = c.newDest,
          pendingExpiredReservation = None
        )
        launcher.bindDivertedReservation(
          topo,
          updated,
          c.newDestLocation,
          c.newReservationId,
          c.newLeaseExpiresAtMillis
        )
        state.copy(transfers = state.transfers.updated(c.transferId, updated))
      case (Some(topo), None) =>
        launcher.cancelPoolReservation(
          topo,
          c.newDest,
          c.newReservationId,
          c.batch,
          "late-divert-transfer-already-ended"
        )
        state
      case (None, _) => state
    }

  private def handleMaterialAcquired(
      state: CoordinatorState[In, RawFeedback, Out],
      c: HandleTransferMaterialAcquired[In, RawFeedback, Out]
  ): CoordinatorState[In, RawFeedback, Out] =
    state.transfers.get(c.transferId) match {
      case None => state
      case Some(plan) =>
        val transitioned = plan.copy(phase = TransferPhase.PostAcquire)
        val stateWithPost = state.copy(transfers = state.transfers.updated(c.transferId, transitioned))
        val afterPreEffects = applyPreAcquireCommitEffects(stateWithPost, plan)
        transitioned.pendingExpiredReservation match {
          case Some(expiredResId) =>
            launcher.handlePoolReservationExpiredOnTransfer(
              transitioned,
              expiredResId,
              CustodyDeliveryCoordinator.DivertReasonLabel
            )
            afterPreEffects
          case None =>
            launcher.requestDeposit(transitioned, c.custodyKey)
            afterPreEffects
        }
    }

  private def applyPreAcquireCommitEffects(
      state: CoordinatorState[In, RawFeedback, Out],
      plan: ActiveTransferPlan[In]
  ): CoordinatorState[In, RawFeedback, Out] = plan.phase match {
    case TransferPhase.PostAcquire => state
    case TransferPhase.PreAcquire(_, outboxAckOpt, pruneOpt, _) =>
      val s1 = pruneOpt.fold(state)(state.withTerminalPruneApplied)
      outboxAckOpt.fold(s1) { case (fbId, srcPbId) =>
        handleCompleteOutbox(
          s1,
          CompleteOutboxFeedback(fbId, srcPbId),
          preserveTargetBatchId = Some(plan.batch.processBatchId)
        )
      }
  }

  private def handleDivertedBound(
      state: CoordinatorState[In, RawFeedback, Out],
      c: HandleTransferDivertedBound[In, RawFeedback, Out]
  ): CoordinatorState[In, RawFeedback, Out] = {
    state.transfers.get(c.transferId).foreach(plan => launcher.requestDeposit(plan, c.custodyKey))
    state
  }

  private def handleTransferStartupFailed(
      state: CoordinatorState[In, RawFeedback, Out],
      c: HandleTransferStartupFailed[In, RawFeedback, Out]
  ): CoordinatorState[In, RawFeedback, Out] =
    state.transfers.get(c.transferId) match {
      case None => state
      case Some(plan) =>
        plan.phase match {
          case TransferPhase.PostAcquire =>
            observers.onCoordinationError(s"transfer-start-late:${c.transferId.value}", c.reason)
            state
          case _: TransferPhase.PreAcquire[In] =>
            observers.onCoordinationError(s"transfer-start:${c.transferId.value}", c.reason)
            state.topology.foreach { topo =>
              launcher.cancelPoolReservation(
                topo,
                plan.dest,
                plan.reservationId,
                plan.batch,
                s"start-failed:${c.reason.businessCode}"
              )
            }
            val stopped = stopTransferActor(state.copy(transfers = state.transfers.removed(c.transferId)), plan)
            rollbackPreAcquirePlan(stopped, plan)
        }
    }

  private def handleRecordPendingExpired(
      state: CoordinatorState[In, RawFeedback, Out],
      c: RecordPendingExpiredReservation[In, RawFeedback, Out]
  ): CoordinatorState[In, RawFeedback, Out] =
    state.transfers.get(c.transferId) match {
      case None => state
      case Some(plan) if plan.reservationId != c.reservationId => state
      case Some(plan) =>
        plan.phase match {
          case TransferPhase.PostAcquire =>
            launcher.handlePoolReservationExpiredOnTransfer(
              plan,
              c.reservationId,
              CustodyDeliveryCoordinator.DivertReasonLabel
            )
            state
          case _: TransferPhase.PreAcquire[In] =>
            state.copy(transfers =
              state.transfers.updated(c.transferId, plan.copy(pendingExpiredReservation = Some(c.reservationId)))
            )
        }
    }

  private def handleReleaseDrainInFlight(
      state: CoordinatorState[In, RawFeedback, Out],
      c: ReleaseDrainInFlight[In, RawFeedback, Out]
  ): CoordinatorState[In, RawFeedback, Out] =
    state.batches.get(c.processBatchId) match {
      case Some(tb @ TrackedBatch(_, BatchStage.DrainingToArea(entry, _))) =>
        state.copy(batches = state.batches.updated(c.processBatchId, tb.copy(stage = BatchStage.StagedInPool(entry))))
      case Some(_) | None => state
    }

  private def handleTransferDeposited(state: CoordState, plan: ActiveTransferPlan[In]): CoordState = plan.dest match {
    case dst: TransferDestBindingSpec.ToCustodyPool[In] =>
      val entry = StagedCustodyEntry(
        dst.poolId,
        dst.slotId,
        dst.partitionId,
        dst.entryId,
        plan.custodyKey,
        plan.batch,
        dst.targetNode,
        dst.targetAreaId,
        clock().toEpochMilli,
        dst.purpose
      )
      state.copy(batches =
        state.batches.updated(plan.batch.processBatchId, TrackedBatch(plan.batch, BatchStage.StagedInPool(entry)))
      )
    case dst: TransferDestBindingSpec.ToAreaInput[In] =>
      val nextBatches =
        state.batches.updated(
          plan.batch.processBatchId,
          TrackedBatch(plan.batch, BatchStage.ActiveInArea(dst.areaId, None))
        )
      ctx.self ! NotifyAreaHostsAvailable(dst.areaId)
      state.copy(batches = nextBatches)
  }

  private def handleTransferAbortedAtSource(state: CoordState, plan: ActiveTransferPlan[In]): CoordState = {
    state.topology.foreach(topo =>
      launcher.cancelPoolReservation(topo, plan.dest, plan.reservationId, plan.batch, "aborted-at-source")
    )
    plan.phase match {
      case TransferPhase.PostAcquire =>
        observers.onCoordinationError(
          s"post-acquire-abort:${plan.transferId.value}",
          CoreRejectCodes.harmless(CustodyDeliveryRejectCodes.ConveyanceAskFailed)
        )
        state
      case _: TransferPhase.PreAcquire[In] => rollbackPreAcquirePlan(state, plan)
    }
  }

  private def rollbackPreAcquirePlan(state: CoordState, plan: ActiveTransferPlan[In]): CoordState = plan.phase match {
    case TransferPhase.PostAcquire => state
    case TransferPhase.PreAcquire(originStagedOpt, outboxAckOpt, _, previousBatchOpt) =>
      val s1 = outboxAckOpt.fold(state) { case (fbId, _) => state.withOutboxReleased(fbId) }
      originStagedOpt match {
        case Some(orig) =>
          s1.copy(batches =
            s1.batches.updated(orig.batch.processBatchId, TrackedBatch(orig.batch, BatchStage.StagedInPool(orig)))
          )
        case None =>
          previousBatchOpt match {
            case Some(prev) =>
              val nextLots = s1.lots.get(prev.ctx.lotId) match {
                case Some(meta) => s1.lots.updated(prev.ctx.lotId, meta.copy(latestNode = Some(prev.ctx.nodeId)))
                case None => s1.lots
              }
              s1.copy(batches = s1.batches.updated(plan.batch.processBatchId, prev), lots = nextLots)
            case None =>
              s1.copy(batches = s1.batches.removed(plan.batch.processBatchId))
          }
      }
  }
}

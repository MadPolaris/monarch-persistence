package net.imadz.monarch.persistence.custody

import akka.actor.typed.ActorRef
import net.imadz.monarch.domain._
import net.imadz.monarch.persistence.custody.CustodyDeliveryCommand._

/** Pure-ADT state transitions for host-pull serialization, redispatch, outbox bookkeeping, and `VerificationHold`
  * resolution (`W2b4-07b1`, `R-21`, `<= 330` LOC, `CCN <= 10`, zero `case _`).
  */
private[custody] final class CustodyDeliveryHostOutboxTransitions[In <: BatchInputShape[_], RawFeedback, Out](
    observers: CustodyDeliveryObservers,
    hostOps: CustodyDeliveryHostOps[In, RawFeedback, Out],
    transferTransitions: CustodyDeliveryTransferTransitions[In, RawFeedback, Out]
) {

  def handleHostInternal(
      state: CoordinatorState[In, RawFeedback, Out],
      msg: CustodyDeliveryHostInternal[In, RawFeedback, Out]
  ): CoordinatorState[In, RawFeedback, Out] = msg match {
    case p: CustodyDeliveryHostPullInternal[In, RawFeedback, Out] => handleHostPullInternal(state, p)
    case l: CustodyDeliveryHostLifecycleInternal[In, RawFeedback, Out] => handleHostLifecycleInternal(state, l)
  }

  private def handleHostPullInternal(
      state: CoordinatorState[In, RawFeedback, Out],
      msg: CustodyDeliveryHostPullInternal[In, RawFeedback, Out]
  ): CoordinatorState[In, RawFeedback, Out] = msg match {
    case c: TryAcquireHostPullSlot[In, RawFeedback, Out] => handleTryAcquireHostPullSlot(state, c)
    case c: CompleteHostPullAndPrepare[In, RawFeedback, Out] => handleCompleteHostPullAndPrepare(state, c)
    case c: RedispatchPreparedBatch[In, RawFeedback, Out] => handleRedispatchPreparedBatch(state, c)
    case c: RequeuePendingRedispatch[In, RawFeedback, Out] => handleRequeuePendingRedispatch(state, c)
    case c: NotifyAreaHostsAvailable[In, RawFeedback, Out] => handleNotifyAreaHostsAvailable(state, c.areaId)
    case c: ReleaseHostPullInFlight[In, RawFeedback, Out] =>
      handleReleaseHostPullInFlight(state, c.areaId, c.equipmentId)
  }

  private def handleHostLifecycleInternal(
      state: CoordinatorState[In, RawFeedback, Out],
      msg: CustodyDeliveryHostLifecycleInternal[In, RawFeedback, Out]
  ): CoordinatorState[In, RawFeedback, Out] = msg match {
    case c: FinalizeSubmittedBatch[In, RawFeedback, Out] =>
      c.replyTo ! ()
      state.withEntryFinalized(c.batchCtx, c.token)
    case c: RollbackSubmittedBatch[In, RawFeedback, Out] =>
      c.replyTo ! ()
      state.withEntryRolledBack(c.processBatchId)
    case c: ClearActiveHostBatch[In, RawFeedback, Out] =>
      state.withHostBatchCleared(c.equipmentAreaBatchId, c.pruneProcessBatchIds)
    case c: TransferActiveHostBatch[In, RawFeedback, Out] =>
      state.withHostTransferred(c.areaId, c.toEquipmentId, c.equipmentAreaBatchId)
    case c: MarkPrepareVerificationHold[In, RawFeedback, Out] =>
      state.withPrepareVerificationHold(c.areaId, c.equipmentId, c.equipmentAreaBatchId)
  }

  def handleOutboxInternal(
      state: CoordinatorState[In, RawFeedback, Out],
      msg: CustodyDeliveryOutboxInternal[In, RawFeedback, Out]
  ): CoordinatorState[In, RawFeedback, Out] = msg match {
    case c: ReleaseOutboxInFlight[In, RawFeedback, Out] => state.withOutboxReleased(c.feedbackId)
    case c: CompleteOutboxFeedback[In, RawFeedback, Out] => transferTransitions.handleCompleteOutbox(state, c)
    case c: RecordLotPhysicalHistory[In, RawFeedback, Out] => handleRecordPhysicalHistory(state, c)
    case c: ApplyTerminalPrune[In, RawFeedback, Out] => state.withTerminalPruneApplied(c.action)
    case c: RegisterVerificationHold[In, RawFeedback, Out] => handleRegisterVerificationHold(state, c)
  }

  def handleNotifyHostAvailable(
      state: CoordinatorState[In, RawFeedback, Out],
      c: NotifyHostAvailable[In, RawFeedback, Out]
  ): CoordinatorState[In, RawFeedback, Out] = {
    val afterHold = resolveVerificationHoldIfAny(state, c.releasedEabId)
    triggerHostPull(afterHold, c.areaId, c.equipmentId, replyToOpt = None)
  }

  def triggerHostPull(
      state: CoordinatorState[In, RawFeedback, Out],
      areaId: AreaId,
      equipmentId: EquipmentId,
      replyToOpt: Option[ActorRef[Either[RejectCode, Option[EquipmentAreaBatchId]]]],
      autoDrainOnEmpty: Boolean = true
  ): CoordinatorState[In, RawFeedback, Out] =
    state.topology match {
      case None =>
        replyToOpt.foreach(_ ! Left(CoreRejectCodes.harmless(CustodyDeliveryRuntimeRejectCodes.TopologyNotBound)))
        state
      case Some(topo) =>
        (topo.areaManagers.get(areaId), topo.hosts.get((areaId, equipmentId))) match {
          case (None, _) =>
            replyToOpt.foreach(
              _ ! Left(CoreRejectCodes.harmless(s"${CustodyDeliveryRejectCodes.UnknownArea}:${areaId.value}"))
            )
            state
          case (_, None) =>
            replyToOpt.foreach(
              _ ! Left(CoreRejectCodes.harmless(s"${CustodyDeliveryRejectCodes.UnknownHost}:${equipmentId.value}"))
            )
            state
          case (Some(mgrRef), Some(hostRef)) =>
            val key = (areaId, equipmentId)
            if (state.hostPulls.contains(key)) {
              replyToOpt.foreach(_ ! Right(None))
              state.copy(hostPulls = state.hostPulls.updated(key, HostPullSlot(repullRequested = true)))
            } else {
              popLivePendingRedispatch(state, areaId) match {
                case Some((entry, batchCtx, token, poppedState)) =>
                  hostOps.redispatchOnHost(
                    areaId,
                    equipmentId,
                    mgrRef,
                    hostRef,
                    entry,
                    batchCtx,
                    token,
                    Set.empty,
                    replyToOpt
                  )
                  poppedState.copy(hostPulls =
                    poppedState.hostPulls.updated(key, HostPullSlot(repullRequested = false))
                  )
                case None =>
                  hostOps.requestHostPull(areaId, equipmentId, mgrRef, hostRef, replyToOpt, autoDrainOnEmpty)
                  state.copy(hostPulls = state.hostPulls.updated(key, HostPullSlot(repullRequested = false)))
              }
            }
        }
    }

  private def handleTryAcquireHostPullSlot(
      state: CoordinatorState[In, RawFeedback, Out],
      c: TryAcquireHostPullSlot[In, RawFeedback, Out]
  ): CoordinatorState[In, RawFeedback, Out] = {
    val key = (c.areaId, c.equipmentId)
    if (state.hostPulls.contains(key)) {
      c.replyTo ! false
      state.copy(hostPulls = state.hostPulls.updated(key, HostPullSlot(repullRequested = true)))
    } else {
      c.replyTo ! true
      state.copy(hostPulls = state.hostPulls.updated(key, HostPullSlot(repullRequested = false)))
    }
  }

  private def handleCompleteHostPullAndPrepare(
      state: CoordinatorState[In, RawFeedback, Out],
      c: CompleteHostPullAndPrepare[In, RawFeedback, Out]
  ): CoordinatorState[In, RawFeedback, Out] = state.topology match {
    case None =>
      c.replyToOpt.foreach(_ ! Left(CoreRejectCodes.harmless(CustodyDeliveryRuntimeRejectCodes.TopologyNotBound)))
      state.copy(hostPulls = state.hostPulls.removed((c.areaId, c.equipmentId)))
    case Some(topo) =>
      (topo.areaManagers.get(c.areaId), topo.hosts.get((c.areaId, c.equipmentId))) match {
        case (Some(mgrRef), Some(hostRef)) =>
          val nextState = c.pulled.batches.headOption.fold(state) { desc =>
            state.withHostAssigned(c.areaId, c.equipmentId, c.pulled.equipmentAreaBatchId, desc.processBatchId)
          }
          hostOps.prepareAndStartPulledBatch(
            c.areaId,
            c.equipmentId,
            mgrRef,
            hostRef,
            c.pulled,
            c.beforeHostEpoch,
            nextState.activeBatchMap,
            nextState.lotTokens,
            c.replyToOpt
          )
          nextState
        case (None, _) | (_, None) =>
          c.replyToOpt.foreach(_ ! Left(CoreRejectCodes.harmless(CustodyDeliveryRejectCodes.UnknownHost)))
          state.copy(hostPulls = state.hostPulls.removed((c.areaId, c.equipmentId)))
      }
  }

  private def handleRedispatchPreparedBatch(
      state: CoordinatorState[In, RawFeedback, Out],
      c: RedispatchPreparedBatch[In, RawFeedback, Out]
  ): CoordinatorState[In, RawFeedback, Out] = {
    val entry = PendingAreaRedispatch(c.equipmentAreaBatchId, c.failedEquipmentId)
    val enqueued = state.enqueuePendingRedispatch(c.areaId, entry)
    dispatchNextPendingRedispatch(enqueued, c.areaId, Set.empty)
  }

  private def handleRequeuePendingRedispatch(
      state: CoordinatorState[In, RawFeedback, Out],
      c: RequeuePendingRedispatch[In, RawFeedback, Out]
  ): CoordinatorState[In, RawFeedback, Out] = {
    val key = (c.areaId, c.attemptedEquipmentId)
    val repull = state.hostPulls.get(key) match {
      case Some(slot) => slot.repullRequested
      case None => false
    }
    val requeued = state
      .copy(hostPulls = state.hostPulls.removed(key))
      .prependPendingRedispatch(c.areaId, c.entry)
    val effectiveTried = if (repull) c.triedHosts - c.attemptedEquipmentId else c.triedHosts
    dispatchNextPendingRedispatch(requeued, c.areaId, effectiveTried)
  }

  private def popLivePendingRedispatch(
      state: CoordinatorState[In, RawFeedback, Out],
      areaId: AreaId
  ): Option[(PendingAreaRedispatch, ActiveBatchContext[In], FencingToken, CoordinatorState[In, RawFeedback, Out])] =
    state.popPendingRedispatch(areaId) match {
      case None => None
      case Some((entry, afterPop)) =>
        (for {
          tb <- afterPop.findBatchByEab(entry.equipmentAreaBatchId)
          tok <- afterPop.tokenFor(tb.ctx.lotId)
        } yield (entry, tb.ctx, tok, afterPop)) match {
          case some @ Some(_) => some
          case None => popLivePendingRedispatch(afterPop, areaId)
        }
    }

  private def dispatchNextPendingRedispatch(
      state: CoordinatorState[In, RawFeedback, Out],
      areaId: AreaId,
      triedHosts: Set[EquipmentId]
  ): CoordinatorState[In, RawFeedback, Out] =
    (for {
      topo <- state.topology
      mgrRef <- topo.areaManagers.get(areaId)
      hosts <- topo.hostsByArea.get(areaId)
    } yield (mgrRef, hosts)) match {
      case None => state
      case Some((mgrRef, hosts)) =>
        popLivePendingRedispatch(state, areaId) match {
          case None => state
          case Some((entry, batchCtx, token, poppedState)) =>
            val ordered =
              hosts.filterNot(_._1 == entry.failedEquipmentId) ++ hosts.filter(_._1 == entry.failedEquipmentId)
            val untried = ordered.filterNot { case (eqId, _) => triedHosts.contains(eqId) }
            untried.find { case (eqId, _) => !poppedState.hostPulls.contains((areaId, eqId)) } match {
              case Some((eqId, hostRef)) =>
                hostOps.redispatchOnHost(areaId, eqId, mgrRef, hostRef, entry, batchCtx, token, triedHosts, None)
                poppedState.copy(hostPulls = poppedState.hostPulls.updated((areaId, eqId), HostPullSlot(false)))
              case None =>
                parkPendingRedispatch(poppedState, areaId, entry, batchCtx.processBatchId, untried)
            }
        }
    }

  private def parkPendingRedispatch(
      poppedState: CoordinatorState[In, RawFeedback, Out],
      areaId: AreaId,
      entry: PendingAreaRedispatch,
      processBatchId: ProcessBatchId,
      untried: Vector[
        (EquipmentId, ActorRef[net.imadz.monarch.persistence.equipment.EquipmentHostCommand[In, RawFeedback]])
      ]
  ): CoordinatorState[In, RawFeedback, Out] = {
    val parked = poppedState.prependPendingRedispatch(areaId, entry)
    val withRepull = untried.foldLeft(parked.hostPulls) { case (acc, (eqId, _)) =>
      if (acc.contains((areaId, eqId))) acc.updated((areaId, eqId), HostPullSlot(repullRequested = true))
      else acc
    }
    if (untried.isEmpty) {
      observers.onBackpressure(
        areaId,
        processBatchId,
        CoreRejectCodes.harmless(s"${CustodyDeliveryRejectCodes.UnknownHost}:${areaId.value}")
      )
    }
    parked.copy(hostPulls = withRepull)
  }

  private def handleNotifyAreaHostsAvailable(
      state: CoordinatorState[In, RawFeedback, Out],
      areaId: AreaId
  ): CoordinatorState[In, RawFeedback, Out] = state.topology match {
    case None => state
    case Some(topo) =>
      val hosts = topo.hostsByArea.getOrElse(areaId, Vector.empty)
      hosts.foldLeft(state) { case (acc, (eqId, _)) =>
        triggerHostPull(acc, areaId, eqId, replyToOpt = None, autoDrainOnEmpty = false)
      }
  }

  private def handleReleaseHostPullInFlight(
      state: CoordinatorState[In, RawFeedback, Out],
      areaId: AreaId,
      equipmentId: EquipmentId
  ): CoordinatorState[In, RawFeedback, Out] = {
    val key = (areaId, equipmentId)
    val repull = state.hostPulls.get(key) match {
      case Some(slot) => slot.repullRequested
      case None => false
    }
    val cleared = state.copy(hostPulls = state.hostPulls.removed(key))
    if (repull || cleared.hasPendingRedispatch(areaId))
      triggerHostPull(cleared, areaId, equipmentId, replyToOpt = None)
    else cleared
  }

  private def handleRecordPhysicalHistory(
      state: CoordinatorState[In, RawFeedback, Out],
      c: RecordLotPhysicalHistory[In, RawFeedback, Out]
  ): CoordinatorState[In, RawFeedback, Out] = {
    val prev = state.lots.getOrElse(c.lotId, LotCoordinationMeta())
    val updated = CustodyDeliveryPlanner.updateHistorySummary(
      prev.history,
      c.nodeId,
      c.settlementClass,
      c.itemCount,
      c.atMillis
    )
    state.copy(lots = state.lots.updated(c.lotId, prev.copy(history = updated)))
  }

  private def handleRegisterVerificationHold(
      state: CoordinatorState[In, RawFeedback, Out],
      c: RegisterVerificationHold[In, RawFeedback, Out]
  ): CoordinatorState[In, RawFeedback, Out] =
    state.batches.get(c.processBatchId) match {
      case None => state
      case Some(tb) =>
        val stage = BatchStage.VerificationHold(
          c.areaId,
          c.equipmentId,
          c.eabId,
          c.taskRunEpoch,
          c.terminalPruneAction
        )
        state.copy(batches = state.batches.updated(c.processBatchId, tb.copy(stage = stage)))
    }

  private def resolveVerificationHoldIfAny(
      state: CoordinatorState[In, RawFeedback, Out],
      releasedEabIdOpt: Option[EquipmentAreaBatchId]
  ): CoordinatorState[In, RawFeedback, Out] =
    releasedEabIdOpt.flatMap(state.findBatchByEab) match {
      case Some(TrackedBatch(batchCtx, hold: BatchStage.VerificationHold)) =>
        val s1 = hold.terminalPruneAction.fold(state)(state.withTerminalPruneApplied)
        pruneOrDetachHostBatch(s1, batchCtx, hold.areaId)
      case Some(TrackedBatch(batchCtx, BatchStage.ActiveInArea(aId, Some((_, eabId)))))
          if releasedEabIdOpt.contains(eabId) =>
        pruneOrDetachHostBatch(state, batchCtx, aId)
      case Some(_) | None => state
    }

  private def pruneOrDetachHostBatch(
      state: CoordinatorState[In, RawFeedback, Out],
      batchCtx: ActiveBatchContext[In],
      areaId: AreaId
  ): CoordinatorState[In, RawFeedback, Out] =
    if (state.hasActiveOutboxForBatch(batchCtx.processBatchId))
      state.copy(batches =
        state.batches.updated(batchCtx.processBatchId, TrackedBatch(batchCtx, BatchStage.ActiveInArea(areaId, None)))
      )
    else state.withBatchPruned(batchCtx.processBatchId)
}

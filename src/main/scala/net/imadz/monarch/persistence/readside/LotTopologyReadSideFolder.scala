package net.imadz.monarch.persistence.readside

import net.imadz.monarch.domain._
import net.imadz.monarch.persistence.lot.{LotEvent, LotTopologyEvent}

/** Pure typed folder consuming canonical `LotTopologyEvent` directly (`R-21` / `R-22`, <= 200 LOC). */
private[readside] object LotTopologyReadSideFolder {

  def fold(
      state: ReadSideProjectionState,
      env: ProjectionEnvelope,
      workOrderId: WorkOrderId,
      originalLotId: OriginalLotId,
      event: LotTopologyEvent
  ): ReadSideProjectionState = event match {
    case ev: LotEvent.LotSplit => foldSplit(state, env, workOrderId, originalLotId, ev)
    case ev: LotEvent.LotJoined => foldJoined(state, env, workOrderId, originalLotId, ev)
    case ev: LotEvent.LotJoinWaitRecorded => foldJoinWait(state, env, workOrderId, originalLotId, ev)
    case ev: LotEvent.LotReworkLooped => foldReworkLooped(state, env, workOrderId, originalLotId, ev)
  }

  private def authoritativeLotWorkOrderId(
      state: ReadSideProjectionState,
      origId: OriginalLotId,
      eventWo: WorkOrderId,
      env: ProjectionEnvelope
  ): WorkOrderId =
    state.lots.get(origId) match {
      case Some(lot) => lot.workOrderId
      case None =>
        if (eventWo.value.trim.nonEmpty) eventWo
        else WorkOrderId(env.correlationId)
    }

  private def foldSplit(
      state: ReadSideProjectionState,
      env: ProjectionEnvelope,
      workOrderId: WorkOrderId,
      origId: OriginalLotId,
      ev: LotEvent.LotSplit
  ): ReadSideProjectionState = {
    val woId = authoritativeLotWorkOrderId(state, origId, workOrderId, env)
    val edge = SplitMergeEdge(
      edgeId = s"${ReadSideMessages.EdgeIdPrefix}${env.globalSeq}",
      workOrderId = woId,
      originalLotId = origId,
      edgeKind = SplitMergeEdgeKind.Split,
      fromIds = Vector(ev.parentBranchId.value),
      toIds = ev.childBranchIds.map(_.value),
      forkId = Some(ev.forkId),
      nodeId = None,
      areaId = None,
      itemCount = ev.itemCount,
      amountMinor = ev.amountMinor,
      countsTowardConservation = ev.countsTowardConservation,
      occurredAtMillis = env.occurredAtMillis,
      globalSeq = env.globalSeq
    )
    val resolvedParentOpt = LotBranchReadSideHelper.resolveSplitParentBranch(state, origId, ev.parentBranchId)
    val nextBranches = LotBranchReadSideHelper.buildSplitBranches(
      state.branches,
      woId,
      origId,
      ev.parentBranchId,
      resolvedParentOpt,
      ev.childBranchIds,
      ev.forkId,
      ev.itemCount,
      ev.amountMinor,
      ev.countsTowardConservation,
      env.occurredAtMillis
    )
    state.copy(
      splitMergeEdges = state.splitMergeEdges :+ edge,
      branches = nextBranches,
      sideBranchCount = if (!ev.countsTowardConservation) state.sideBranchCount + 1L else state.sideBranchCount
    )
  }

  private def foldJoined(
      state: ReadSideProjectionState,
      env: ProjectionEnvelope,
      workOrderId: WorkOrderId,
      origId: OriginalLotId,
      ev: LotEvent.LotJoined
  ): ReadSideProjectionState = {
    val woId = authoritativeLotWorkOrderId(state, origId, workOrderId, env)
    val edge = SplitMergeEdge(
      edgeId = s"${ReadSideMessages.EdgeIdPrefix}${env.globalSeq}",
      workOrderId = woId,
      originalLotId = origId,
      edgeKind = SplitMergeEdgeKind.Join,
      fromIds = ev.sourceBranchIds.map(_.value),
      toIds = Vector(ev.targetBranchId.value),
      forkId = None,
      nodeId = None,
      areaId = None,
      itemCount = ev.conservedItems,
      amountMinor = ev.conservedAmountMinor,
      countsTowardConservation = true,
      occurredAtMillis = env.occurredAtMillis,
      globalSeq = env.globalSeq
    )
    val nextBranches = LotBranchReadSideHelper.buildJoinedBranches(
      state.branches,
      woId,
      origId,
      ev.sourceBranchIds,
      ev.targetBranchId,
      ev.conservedItems,
      ev.conservedAmountMinor,
      ev.closesLotTerminal,
      env.occurredAtMillis,
      env.globalSeq
    )
    val nextLots = state.lots.get(origId) match {
      case None => state.lots
      case Some(lot) =>
        val updatedLot =
          if (ev.closesLotTerminal) {
            lot.copy(
              activeProcessBatches =
                LotBranchReadSideHelper.retireSideBranchesOnTerminal(lot.activeProcessBatches, closesTerminal = true),
              lotPhase = ReadSideConstants.PhaseTerminal,
              updatedAtMillis = env.occurredAtMillis,
              lastGlobalSeq = env.globalSeq
            )
          } else lot.copy(updatedAtMillis = env.occurredAtMillis, lastGlobalSeq = env.globalSeq)
        state.lots.updated(origId, updatedLot)
    }
    val nextTerminalLots =
      if (ev.closesLotTerminal) state.invariantWitness.terminalLotIds + origId.value
      else state.invariantWitness.terminalLotIds
    state.copy(
      lots = nextLots,
      splitMergeEdges = state.splitMergeEdges :+ edge,
      branches = nextBranches,
      invariantWitness = state.invariantWitness.copy(terminalLotIds = nextTerminalLots)
    )
  }

  private def foldJoinWait(
      state: ReadSideProjectionState,
      env: ProjectionEnvelope,
      workOrderId: WorkOrderId,
      origId: OriginalLotId,
      ev: LotEvent.LotJoinWaitRecorded
  ): ReadSideProjectionState = {
    val woId = authoritativeLotWorkOrderId(state, origId, workOrderId, env)
    val edge = SplitMergeEdge(
      edgeId = s"${ReadSideMessages.EdgeIdPrefix}${env.globalSeq}",
      workOrderId = woId,
      originalLotId = origId,
      edgeKind = SplitMergeEdgeKind.JoinWait,
      fromIds = ev.waitingBranchIds.map(_.value),
      toIds = ev.waitingBranchIds.map(_.value),
      forkId = Some(ev.forkId),
      nodeId = None,
      areaId = None,
      itemCount = 0L,
      amountMinor = 0L,
      countsTowardConservation = false,
      occurredAtMillis = env.occurredAtMillis,
      globalSeq = env.globalSeq
    )
    val nextBranches = ev.waitingBranchIds.foldLeft(state.branches) { (acc, bid) =>
      acc.get(bid) match {
        case Some(b) if b.isLiveStatus =>
          acc.updated(
            bid,
            b.copy(status = ReadSideConstants.BranchStatusWaitingJoin, updatedAtMillis = env.occurredAtMillis)
          )
        case _ => acc
      }
    }
    state.copy(splitMergeEdges = state.splitMergeEdges :+ edge, branches = nextBranches)
  }

  private def foldReworkLooped(
      state: ReadSideProjectionState,
      env: ProjectionEnvelope,
      workOrderId: WorkOrderId,
      origId: OriginalLotId,
      ev: LotEvent.LotReworkLooped
  ): ReadSideProjectionState = {
    val woId = authoritativeLotWorkOrderId(state, origId, workOrderId, env)
    val edge = SplitMergeEdge(
      edgeId = s"${ReadSideMessages.EdgeIdPrefix}${env.globalSeq}",
      workOrderId = woId,
      originalLotId = origId,
      edgeKind = SplitMergeEdgeKind.ReworkLoop,
      fromIds = Vector(ev.fromNodeId.value),
      toIds = Vector(ev.toNodeId.value),
      forkId = None,
      nodeId = Some(ev.toNodeId),
      areaId = None,
      itemCount = ev.itemCount,
      amountMinor = ev.amountMinor,
      countsTowardConservation = true,
      occurredAtMillis = env.occurredAtMillis,
      globalSeq = env.globalSeq
    )
    state.copy(splitMergeEdges = state.splitMergeEdges :+ edge)
  }
}

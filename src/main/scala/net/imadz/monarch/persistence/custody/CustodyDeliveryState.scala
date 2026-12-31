package net.imadz.monarch.persistence.custody

import akka.actor.typed.ActorRef
import net.imadz.monarch.domain._

/** ADT #1: Mutually exclusive lifecycle stage of a single live `ProcessBatchId` (`W2b4-07b1`). */
private[custody] sealed trait BatchStage[+In <: BatchInputShape[_]]

private[custody] object BatchStage {
  case object Submitting extends BatchStage[Nothing]

  final case class ActiveInArea(
      areaId: AreaId,
      assignedHost: Option[(EquipmentId, EquipmentAreaBatchId)]
  ) extends BatchStage[Nothing]

  final case class VerificationHold(
      areaId: AreaId,
      equipmentId: EquipmentId,
      eabId: EquipmentAreaBatchId,
      taskRunEpoch: Long,
      terminalPruneAction: Option[TerminalPruneAction]
  ) extends BatchStage[Nothing]

  final case class UnloadingToPool(
      purpose: StagedCustodyPurpose,
      transferId: Option[TransferId]
  ) extends BatchStage[Nothing]

  final case class StagedInPool[In <: BatchInputShape[_]](
      entry: StagedCustodyEntry[In]
  ) extends BatchStage[In]

  final case class DrainingToArea[In <: BatchInputShape[_]](
      entry: StagedCustodyEntry[In],
      transferId: Option[TransferId]
  ) extends BatchStage[In]
}

private[custody] final case class TrackedBatch[In <: BatchInputShape[_]](
    ctx: ActiveBatchContext[In],
    stage: BatchStage[In]
)

/** ADT #2: Compiler-enforced `PreAcquire -> PostAcquire` transfer phase so post-acquire `AbortedAtSource` can NEVER
  * resurrect already-departed host unloads or already-withdrawn pool entries.
  */
private[custody] sealed trait TransferPhase[+In <: BatchInputShape[_]]

private[custody] object TransferPhase {
  final case class PreAcquire[In <: BatchInputShape[_]](
      originStagedEntry: Option[StagedCustodyEntry[In]],
      pendingOutboxAck: Option[(FeedbackId, ProcessBatchId)],
      terminalPruneAction: Option[TerminalPruneAction],
      previousBatch: Option[TrackedBatch[In]] = None
  ) extends TransferPhase[In]

  case object PostAcquire extends TransferPhase[Nothing]
}

/** Complete transfer execution plan pairing source, destination, phase, and executor reference. */
private[custody] final case class ActiveTransferPlan[In <: BatchInputShape[_]](
    transferId: TransferId,
    reservationId: CustodyReservationId,
    custodyKey: CustodyKey,
    sourceLocation: CustodyLocationRef,
    destLocation: CustodyLocationRef,
    leaseExpiresAtMillis: Long,
    source: TransferSourceBinding,
    dest: TransferDestBindingSpec[In],
    batch: ActiveBatchContext[In],
    transferRef: ActorRef[DeliveryTransferCommand],
    executor: ActorBackedConveyanceExecutor[In, _],
    phase: TransferPhase[In],
    pendingExpiredReservation: Option[CustodyReservationId] = None
)

private[custody] final case class HostPullSlot(repullRequested: Boolean = false)

private[custody] final case class PendingAreaRedispatch(
    equipmentAreaBatchId: EquipmentAreaBatchId,
    failedEquipmentId: EquipmentId
)

private[custody] final case class OutboxFlight(
    origin: (AreaId, EquipmentId),
    processBatchId: ProcessBatchId,
    inFlight: Boolean
)

private[custody] final case class LotCoordinationMeta(
    originalLotId: Option[OriginalLotId] = None,
    token: Option[FencingToken] = None,
    latestNode: Option[NodeId] = None,
    history: HistorySummary = HistorySummary()
)

/** Orthogonal immutable state for core `CustodyDeliveryCoordinator` (`W2b4-07b1`, `CCN <= 10`, zero `case _`). */
private[custody] final case class CoordinatorState[In <: BatchInputShape[_], RawFeedback, Out](
    topology: Option[CoordinatorTopology[In, RawFeedback, Out]],
    batches: Map[ProcessBatchId, TrackedBatch[In]],
    transfers: Map[TransferId, ActiveTransferPlan[In]],
    stoppingTransfers: Set[TransferId],
    hostPulls: Map[(AreaId, EquipmentId), HostPullSlot],
    outbox: Map[FeedbackId, OutboxFlight],
    lots: Map[LotId, LotCoordinationMeta],
    pendingRedispatches: Map[AreaId, Vector[PendingAreaRedispatch]] = Map.empty
) {

  def toView: CoordinatorView = {
    val stagedIds = stagedEntries.keys.toVector.sortBy(_.value)
    val allTransferIds = (transfers.keySet ++ stoppingTransfers).toVector.sortBy(_.value)
    CoordinatorView(
      topologyBound = topology.isDefined,
      activeBatchCount = batches.size,
      stagedEntryCount = stagedIds.size,
      activeTransferCount = allTransferIds.size,
      stagedBatchIds = stagedIds,
      activeTransferIds = allTransferIds
    )
  }

  def stagedEntries: Map[ProcessBatchId, StagedCustodyEntry[In]] =
    batches.collect { case (pbId, TrackedBatch(_, BatchStage.StagedInPool(entry))) => pbId -> entry }

  def activeBatchMap: Map[ProcessBatchId, ActiveBatchContext[In]] =
    batches.map { case (pbId, tb) => pbId -> tb.ctx }

  def lotTokens: Map[LotId, FencingToken] =
    lots.collect { case (lotId, LotCoordinationMeta(_, Some(tok), _, _)) => lotId -> tok }

  def tokenFor(lotId: LotId): Option[FencingToken] = lots.get(lotId).flatMap(_.token)

  def historyFor(lotId: LotId): HistorySummary = lots.get(lotId).map(_.history).getOrElse(HistorySummary())

  def boundOriginalLotFor(lotId: LotId): Option[OriginalLotId] = lots.get(lotId).flatMap(_.originalLotId)

  def hasOriginalLotBoundToOther(lotId: LotId, originalLotId: OriginalLotId): Boolean =
    lots.exists { case (existingLotId, meta) =>
      existingLotId != lotId && meta.originalLotId.contains(originalLotId)
    } || batches.values.exists(tb => tb.ctx.lotId != lotId && tb.ctx.originalLotId == originalLotId)

  def findBatchByHost(areaId: AreaId, equipmentId: EquipmentId): Option[(ProcessBatchId, EquipmentAreaBatchId)] =
    batches.collectFirst {
      case (pbId, TrackedBatch(_, BatchStage.ActiveInArea(aId, Some((eqId, eabId)))))
          if aId == areaId && eqId == equipmentId =>
        (pbId, eabId)
      case (pbId, TrackedBatch(_, BatchStage.VerificationHold(aId, eqId, eabId, _, _)))
          if aId == areaId && eqId == equipmentId =>
        (pbId, eabId)
    }

  def findBatchByEab(eabId: EquipmentAreaBatchId): Option[TrackedBatch[In]] =
    batches.values.find { tb =>
      tb.stage match {
        case BatchStage.ActiveInArea(_, Some((_, e))) => e == eabId
        case BatchStage.VerificationHold(_, _, e, _, _) => e == eabId
        case BatchStage.Submitting | BatchStage.ActiveInArea(_, None) | _: BatchStage.UnloadingToPool |
            _: BatchStage.StagedInPool[In] | _: BatchStage.DrainingToArea[In] =>
          false
      }
    }

  def withEntrySubmitting(batchCtx: ActiveBatchContext[In]): CoordinatorState[In, RawFeedback, Out] =
    copy(batches = batches.updated(batchCtx.processBatchId, TrackedBatch(batchCtx, BatchStage.Submitting)))

  def withEntryFinalized(
      batchCtx: ActiveBatchContext[In],
      token: FencingToken
  ): CoordinatorState[In, RawFeedback, Out] = {
    val prev = lots.getOrElse(batchCtx.lotId, LotCoordinationMeta())
    val nextOrig = prev.originalLotId.orElse(Some(batchCtx.originalLotId))
    val nextMeta = prev.copy(originalLotId = nextOrig, token = Some(token), latestNode = Some(batchCtx.nodeId))
    copy(
      batches = batches
        .updated(batchCtx.processBatchId, TrackedBatch(batchCtx, BatchStage.ActiveInArea(batchCtx.areaId, None))),
      lots = lots.updated(batchCtx.lotId, nextMeta)
    )
  }

  def withEntryRolledBack(processBatchId: ProcessBatchId): CoordinatorState[In, RawFeedback, Out] =
    batches.get(processBatchId) match {
      case Some(TrackedBatch(_, BatchStage.Submitting)) => copy(batches = batches.removed(processBatchId))
      case Some(_) | None => this
    }

  def withLotRegistered(
      lotId: LotId,
      token: FencingToken,
      originalLotId: Option[OriginalLotId]
  ): CoordinatorState[In, RawFeedback, Out] = {
    val prev = lots.getOrElse(lotId, LotCoordinationMeta())
    val nextOrig = originalLotId.orElse(prev.originalLotId)
    copy(lots = lots.updated(lotId, prev.copy(originalLotId = nextOrig, token = Some(token))))
  }

  def withLotToken(lotId: LotId, token: FencingToken): CoordinatorState[In, RawFeedback, Out] = {
    val prev = lots.getOrElse(lotId, LotCoordinationMeta())
    copy(lots = lots.updated(lotId, prev.copy(token = Some(token))))
  }

  def withHostAssigned(
      areaId: AreaId,
      equipmentId: EquipmentId,
      eabId: EquipmentAreaBatchId,
      processBatchId: ProcessBatchId
  ): CoordinatorState[In, RawFeedback, Out] =
    batches.get(processBatchId) match {
      case None => this
      case Some(tb) =>
        copy(
          batches = batches.updated(
            processBatchId,
            tb.copy(stage = BatchStage.ActiveInArea(areaId, Some((equipmentId, eabId))))
          ),
          hostPulls =
            hostPulls.updated((areaId, equipmentId), hostPulls.getOrElse((areaId, equipmentId), HostPullSlot()))
        )
    }

  def withHostTransferred(
      areaId: AreaId,
      toEquipmentId: EquipmentId,
      eabId: EquipmentAreaBatchId
  ): CoordinatorState[In, RawFeedback, Out] =
    findBatchByEab(eabId) match {
      case None => this
      case Some(tb) =>
        copy(
          batches = batches.updated(
            tb.ctx.processBatchId,
            tb.copy(stage = BatchStage.ActiveInArea(areaId, Some((toEquipmentId, eabId))))
          )
        )
    }

  def withHostBatchCleared(
      eabId: EquipmentAreaBatchId,
      pruneProcessBatchIds: Vector[ProcessBatchId] = Vector.empty
  ): CoordinatorState[In, RawFeedback, Out] = {
    val afterDetach = findBatchByEab(eabId) match {
      case Some(tb @ TrackedBatch(_, BatchStage.ActiveInArea(aId, Some(_)))) =>
        batches.updated(tb.ctx.processBatchId, tb.copy(stage = BatchStage.ActiveInArea(aId, None)))
      case Some(_) | None => batches
    }
    val cleanedRedispatches = pendingRedispatches.flatMap { case (aId, entries) =>
      val filtered = entries.filterNot(_.equipmentAreaBatchId == eabId)
      if (filtered.isEmpty) None else Some(aId -> filtered)
    }
    copy(batches = afterDetach -- pruneProcessBatchIds, pendingRedispatches = cleanedRedispatches)
  }

  def enqueuePendingRedispatch(
      areaId: AreaId,
      entry: PendingAreaRedispatch
  ): CoordinatorState[In, RawFeedback, Out] = {
    val current = pendingRedispatches.getOrElse(areaId, Vector.empty)
    if (current.exists(_.equipmentAreaBatchId == entry.equipmentAreaBatchId)) this
    else copy(pendingRedispatches = pendingRedispatches.updated(areaId, current :+ entry))
  }

  def prependPendingRedispatch(
      areaId: AreaId,
      entry: PendingAreaRedispatch
  ): CoordinatorState[In, RawFeedback, Out] =
    if (findBatchByEab(entry.equipmentAreaBatchId).isEmpty) this
    else {
      val current = pendingRedispatches.getOrElse(areaId, Vector.empty)
      if (current.exists(_.equipmentAreaBatchId == entry.equipmentAreaBatchId)) this
      else copy(pendingRedispatches = pendingRedispatches.updated(areaId, entry +: current))
    }

  def popPendingRedispatch(
      areaId: AreaId
  ): Option[(PendingAreaRedispatch, CoordinatorState[In, RawFeedback, Out])] =
    pendingRedispatches.get(areaId).flatMap(_.headOption).map { head =>
      val remaining = pendingRedispatches.getOrElse(areaId, Vector.empty).drop(1)
      val nextMap =
        if (remaining.isEmpty) pendingRedispatches.removed(areaId)
        else pendingRedispatches.updated(areaId, remaining)
      (head, copy(pendingRedispatches = nextMap))
    }

  def hasPendingRedispatch(areaId: AreaId): Boolean =
    pendingRedispatches.get(areaId) match {
      case Some(entries) => entries.nonEmpty
      case None => false
    }

  def hasActiveOutboxForBatch(processBatchId: ProcessBatchId): Boolean =
    outbox.values.exists(_.processBatchId == processBatchId)

  def withPrepareVerificationHold(
      areaId: AreaId,
      equipmentId: EquipmentId,
      eabId: EquipmentAreaBatchId
  ): CoordinatorState[In, RawFeedback, Out] =
    findBatchByEab(eabId) match {
      case Some(tb @ TrackedBatch(_, _: BatchStage.ActiveInArea)) =>
        val hold = BatchStage.VerificationHold(areaId, equipmentId, eabId, 0L, None)
        copy(batches = batches.updated(tb.ctx.processBatchId, tb.copy(stage = hold)))
      case Some(_) | None => this
    }

  def withBatchPruned(processBatchId: ProcessBatchId): CoordinatorState[In, RawFeedback, Out] =
    copy(batches = batches.removed(processBatchId))

  def withTerminalPruneApplied(action: TerminalPruneAction): CoordinatorState[In, RawFeedback, Out] =
    action.pruneBatchId.fold(this)(withBatchPruned)

  def withOutboxReleased(feedbackId: FeedbackId): CoordinatorState[In, RawFeedback, Out] =
    outbox.get(feedbackId) match {
      case None => this
      case Some(flight) => copy(outbox = outbox.updated(feedbackId, flight.copy(inFlight = false)))
    }

  def withTransferLaunched(
      plan: ActiveTransferPlan[In],
      registerBatchContext: Boolean
  ): CoordinatorState[In, RawFeedback, Out] = {
    val pbId = plan.batch.processBatchId
    val nextStage = resolveLaunchedStage(plan)
    val nextBatches =
      if (registerBatchContext || batches.contains(pbId))
        batches.updated(pbId, TrackedBatch(plan.batch, nextStage))
      else batches
    val nextLots =
      if (registerBatchContext) {
        val prev = lots.getOrElse(plan.batch.lotId, LotCoordinationMeta())
        lots.updated(plan.batch.lotId, prev.copy(latestNode = Some(plan.batch.nodeId)))
      } else lots
    copy(batches = nextBatches, transfers = transfers.updated(plan.transferId, plan), lots = nextLots)
  }

  private def resolveLaunchedStage(plan: ActiveTransferPlan[In]): BatchStage[In] = plan.dest match {
    case dst: TransferDestBindingSpec.ToCustodyPool[In] =>
      BatchStage.UnloadingToPool(dst.purpose, Some(plan.transferId))
    case dst: TransferDestBindingSpec.ToAreaInput[In] =>
      plan.phase match {
        case TransferPhase.PreAcquire(Some(orig), _, _, _) =>
          BatchStage.DrainingToArea(orig, Some(plan.transferId))
        case TransferPhase.PreAcquire(None, _, _, _) | TransferPhase.PostAcquire =>
          BatchStage.ActiveInArea(dst.areaId, None)
      }
  }
}

private[custody] object CoordinatorState {
  def empty[In <: BatchInputShape[_], RawFeedback, Out]: CoordinatorState[In, RawFeedback, Out] =
    CoordinatorState[In, RawFeedback, Out](
      topology = None,
      batches = Map.empty,
      transfers = Map.empty,
      stoppingTransfers = Set.empty,
      hostPulls = Map.empty,
      outbox = Map.empty,
      lots = Map.empty
    )
}

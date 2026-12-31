package net.imadz.monarch.persistence.custody

import akka.actor.typed.scaladsl.AskPattern._
import akka.actor.typed.scaladsl.ActorContext
import akka.actor.typed.{ActorRef, ActorSystem}
import akka.util.Timeout
import net.imadz.monarch.domain._
import net.imadz.monarch.persistence.custody.CustodyDeliveryCommand._
import net.imadz.monarch.persistence.custody.CustodyPoolCommand._
import net.imadz.monarch.persistence.custody.DeliveryTransferCommand._
import net.imadz.monarch.persistence.equipment._

import java.time.Instant
import java.util.concurrent.atomic.{AtomicLong, AtomicReference}
import scala.concurrent.{ExecutionContext, Future}
import scala.util.control.NonFatal

/** Stateless `DeliveryTransfer` & `CustodyPool` reservation/diversion launcher with multi-slot `SlotNotVacant` retry
  * and `TransferPhase.PreAcquire` packaging (`R-21`, `<= 550` LOC, `CCN <= 10`).
  */
private[custody] final class CustodyDeliveryTransferLauncher[In <: BatchInputShape[_], RawFeedback, Out](
    settings: CustodyDeliverySettings,
    observers: CustodyDeliveryObservers,
    clock: () => Instant,
    seqCounter: AtomicLong,
    ctx: ActorContext[CustodyDeliveryCommand[In, RawFeedback, Out]]
) {

  private implicit val system: ActorSystem[Nothing] = ctx.system
  private implicit val ec: ExecutionContext = ctx.system.executionContext
  private implicit val askTimeout: Timeout = Timeout(settings.askTimeout)

  private val TransferActorPrefix: String = "custody-xfer"
  private val ignorePoolView: ActorRef[Either[RejectCode, CustodyPoolView]] =
    ctx.system.ignoreRef[Either[RejectCode, CustodyPoolView]]

  def cancelPoolReservation(
      topo: CoordinatorTopology[In, RawFeedback, Out],
      dest: TransferDestBindingSpec[In],
      reservationId: CustodyReservationId,
      batch: ActiveBatchContext[In],
      reason: String
  ): Unit = dest match {
    case dst: TransferDestBindingSpec.ToCustodyPool[In] =>
      topo.pools.get(dst.poolId).foreach { pool =>
        pool.ref ! CancelReservationCommand(
          dst.poolId,
          dst.slotId,
          reservationId,
          batch.processBatchId,
          reason,
          batch.input.manifest.itemCount,
          batch.input.manifest.totalAmountMinor,
          ignorePoolView
        )
      }
    case _: TransferDestBindingSpec.ToAreaInput[In] => ()
  }

  def launchHostToAreaDirectTransfer(
      topo: CoordinatorTopology[In, RawFeedback, Out],
      env: HostFeedbackEnvelope,
      nextCtx: ActiveBatchContext[In],
      ackHostOutboxAfterAcquire: Boolean
  ): Unit =
    topo.hostsByArea.get(nextCtx.areaId).flatMap(_.headOption) match {
      case None =>
        observers.onCoordinationError(
          s"direct-host:${nextCtx.areaId.value}",
          CoreRejectCodes.harmless(s"${CustodyDeliveryRejectCodes.UnknownHost}:${nextCtx.areaId.value}")
        )
        if (ackHostOutboxAfterAcquire) ctx.self ! ReleaseOutboxInFlight(env.feedbackId)
      case Some((targetEqId, _)) =>
        val seq = seqCounter.incrementAndGet()
        val leaseExp =
          CustodyTimerMath.safeDeadlineMillis(clock().toEpochMilli, settings.directTransportLeaseTtl.toMillis)
        val transferId = CustodyDeliveryPlanner.nextTransferId(nextCtx.processBatchId, seq)
        val resId = CustodyDeliveryPlanner.directReservationId(nextCtx.areaId, nextCtx.processBatchId, seq)
        val key = CustodyDeliveryPlanner.nextCustodyKey(nextCtx.processBatchId, seq)
        val pb = ProcessBatch[In, Out](
          nextCtx.processBatchId,
          nextCtx.workOrderId,
          nextCtx.originalLotId,
          nextCtx.lotId,
          nextCtx.areaId,
          nextCtx.input
        )
        val reg = AreaBatchRegistration(pb, nextCtx.byteSize, nextCtx.groupKey)
        val src = TransferSourceBinding.FromEquipmentHost(
          env.areaId,
          env.equipmentId,
          env.equipmentAreaBatchId,
          env.taskRunEpoch,
          env.processBatchId,
          topo.registry.defaultNeedsPostConditioning,
          leaseExp
        )
        val dst = TransferDestBindingSpec.ToAreaInput[In](
          nextCtx.areaId,
          targetEqId,
          reg,
          nextCtx.priorityTier,
          nextCtx.deadlineMillis
        )
        val pendingAck = if (ackHostOutboxAfterAcquire) Some((env.feedbackId, env.processBatchId)) else None
        val preAcquire = TransferPhase.PreAcquire[In](
          originStagedEntry = None,
          pendingOutboxAck = pendingAck,
          terminalPruneAction = None
        )
        ctx.self ! LaunchTransferCommand(
          transferId,
          resId,
          key,
          CustodyDeliveryPlanner.hostLocationRef(env.areaId, env.equipmentId),
          CustodyDeliveryPlanner.areaInputLocationRef(nextCtx.areaId),
          leaseExp,
          src,
          dst,
          nextCtx,
          registerBatchContext = true,
          preAcquire = preAcquire
        )
    }

  def unloadHostToPool(
      topo: CoordinatorTopology[In, RawFeedback, Out],
      env: HostFeedbackEnvelope,
      targetBatch: ActiveBatchContext[In],
      targetNode: NodeId,
      targetAreaId: AreaId,
      preferSharedStaging: Boolean,
      purpose: StagedCustodyPurpose,
      ackHostOutboxAfterAcquire: Boolean,
      terminalPruneAction: Option[TerminalPruneAction] = None
  ): Unit = {
    val candidates = CustodyDeliveryPlanner.selectCandidatePools(topo.pools, env.areaId, preferSharedStaging)
    val releaseFbOpt = if (ackHostOutboxAfterAcquire) Some(env.feedbackId) else None
    def reportPlanFail(err: RejectCode): Unit =
      ctx.self ! TransferPlanFailed(env.areaId, targetBatch.processBatchId, err, releaseFbOpt)
    reserveFirstAvailablePool(candidates, targetBatch).onComplete {
      case scala.util.Failure(ex) => reportPlanFail(askFailCode(ex))
      case scala.util.Success(Left(err)) => reportPlanFail(err)
      case scala.util.Success(Right((pool, slotId, partId, resId, leaseExp))) =>
        val seq = seqCounter.incrementAndGet()
        val transferId = CustodyDeliveryPlanner.nextTransferId(targetBatch.processBatchId, seq)
        val entryId = CustodyDeliveryPlanner.nextEntryId(pool.poolId, targetBatch.processBatchId, seq)
        val key = CustodyDeliveryPlanner.nextCustodyKey(targetBatch.processBatchId, seq)
        val src = TransferSourceBinding.FromEquipmentHost(
          env.areaId,
          env.equipmentId,
          env.equipmentAreaBatchId,
          env.taskRunEpoch,
          env.processBatchId,
          topo.registry.defaultNeedsPostConditioning,
          leaseExp
        )
        val dst = TransferDestBindingSpec.ToCustodyPool[In](
          pool.poolId,
          slotId,
          partId,
          entryId,
          targetNode,
          targetAreaId,
          purpose
        )
        val pendingAck = if (ackHostOutboxAfterAcquire) Some((env.feedbackId, env.processBatchId)) else None
        val preAcquire = TransferPhase.PreAcquire[In](
          originStagedEntry = None,
          pendingOutboxAck = pendingAck,
          terminalPruneAction = terminalPruneAction
        )
        ctx.self ! LaunchTransferCommand(
          transferId,
          resId,
          key,
          CustodyDeliveryPlanner.hostLocationRef(env.areaId, env.equipmentId),
          CustodyDeliveryPlanner.poolLocationRef(pool.poolId),
          leaseExp,
          src,
          dst,
          targetBatch,
          registerBatchContext = true,
          preAcquire = preAcquire
        )
    }
  }

  def launchPoolToAreaTransfer(
      entry: StagedCustodyEntry[In],
      targetEqId: EquipmentId
  ): TransferId = {
    val seq = seqCounter.incrementAndGet()
    val leaseExp = CustodyTimerMath.safeDeadlineMillis(clock().toEpochMilli, settings.directTransportLeaseTtl.toMillis)
    val transferId = CustodyDeliveryPlanner.nextTransferId(entry.batch.processBatchId, seq)
    val resId = CustodyDeliveryPlanner.directReservationId(entry.targetAreaId, entry.batch.processBatchId, seq)
    val key = CustodyDeliveryPlanner.nextCustodyKey(entry.batch.processBatchId, seq)
    val pb = ProcessBatch[In, Out](
      entry.batch.processBatchId,
      entry.batch.workOrderId,
      entry.batch.originalLotId,
      entry.batch.lotId,
      entry.targetAreaId,
      entry.batch.input
    )
    val reg = AreaBatchRegistration(pb, entry.batch.byteSize, entry.batch.groupKey)
    val src = TransferSourceBinding.FromCustodyPool(
      entry.poolId,
      entry.slotId,
      entry.entryId,
      entry.custodyKey,
      entry.batch.processBatchId
    )
    val dst = TransferDestBindingSpec.ToAreaInput[In](
      entry.targetAreaId,
      targetEqId,
      reg,
      entry.batch.priorityTier,
      entry.batch.deadlineMillis
    )
    val preAcquire = TransferPhase.PreAcquire[In](
      originStagedEntry = Some(entry),
      pendingOutboxAck = None,
      terminalPruneAction = None
    )
    ctx.self ! LaunchTransferCommand(
      transferId,
      resId,
      key,
      CustodyDeliveryPlanner.poolLocationRef(entry.poolId),
      CustodyDeliveryPlanner.areaInputLocationRef(entry.targetAreaId),
      leaseExp,
      src,
      dst,
      entry.batch,
      registerBatchContext = true,
      preAcquire = preAcquire
    )
    transferId
  }

  def divertTransferToFallbackPool(
      topo: CoordinatorTopology[In, RawFeedback, Out],
      plan: ActiveTransferPlan[In]
  ): Unit = {
    val srcExcluded: Set[CustodyPoolId] = plan.source match {
      case src: TransferSourceBinding.FromCustodyPool => Set(src.poolId)
      case _: TransferSourceBinding.FromEquipmentHost => Set.empty
    }
    val (dstExcluded, tgtNode, tgtAreaId, purpose) = plan.dest match {
      case p: TransferDestBindingSpec.ToCustodyPool[In] =>
        (Set(p.poolId), p.targetNode, p.targetAreaId, p.purpose)
      case _: TransferDestBindingSpec.ToAreaInput[In] =>
        (Set.empty[CustodyPoolId], plan.batch.nodeId, plan.batch.areaId, StagedCustodyPurpose.BufferedForArea)
    }
    val sourceAreaId = CustodyDeliveryPlanner.sourceAreaOf(plan.source, topo.pools, plan.batch.areaId)
    val candidates = CustodyDeliveryPlanner.selectCandidatePools(
      topo.pools,
      sourceAreaId,
      preferSharedStaging = true,
      srcExcluded ++ dstExcluded
    )
    reserveFirstAvailablePool(candidates, plan.batch).onComplete {
      case scala.util.Failure(ex) =>
        observers.onBackpressure(plan.batch.areaId, plan.batch.processBatchId, askFailCode(ex))
      case scala.util.Success(Left(err)) =>
        observers.onBackpressure(plan.batch.areaId, plan.batch.processBatchId, err)
      case scala.util.Success(Right((newPool, slotId, partId, newResId, leaseExp))) =>
        val entryId =
          CustodyDeliveryPlanner.nextEntryId(newPool.poolId, plan.batch.processBatchId, seqCounter.incrementAndGet())
        val newDest = TransferDestBindingSpec.ToCustodyPool[In](
          newPool.poolId,
          slotId,
          partId,
          entryId,
          tgtNode,
          tgtAreaId,
          purpose
        )
        ctx.self ! UpdateTransferPlanDestination(
          plan.transferId,
          CustodyDeliveryPlanner.poolLocationRef(newPool.poolId),
          newResId,
          leaseExp,
          newDest,
          plan.batch
        )
    }
  }

  def executeLaunchTransferOnActorThread(
      topo: CoordinatorTopology[In, RawFeedback, Out],
      cmd: LaunchTransferCommand[In, RawFeedback, Out]
  ): ActiveTransferPlan[In] = {
    val destRef = new AtomicReference[TransferDestBindingSpec[In]](cmd.dest)
    val executor = new ActorBackedConveyanceExecutor[In, RawFeedback](
      cmd.source,
      destRef,
      topo.hosts,
      topo.areaManagers,
      topo.pools,
      settings.askTimeout,
      () => clock().toEpochMilli
    )
    val callbacks = DeliveryTransferCallbacks(
      onMaterialAcquired = ev => ctx.self ! HandleTransferMaterialAcquired(ev.transferId, cmd.custodyKey),
      onReservationLostInTransit = ev => ctx.self ! HandleTransferReservationLost(ev),
      onDivertedReservationBound = ev => ctx.self ! HandleTransferDivertedBound(ev.transferId, cmd.custodyKey),
      onVerificationRequired = ev => observers.onTransferVerificationRequired(ev),
      onTransferTerminal = view => ctx.self ! HandleTransferTerminal(view)
    )
    val safeId = CustodyDeliveryPlanner.sanitizeActorSegment(cmd.transferId.value)
    val actorName = s"$TransferActorPrefix-$safeId-${seqCounter.incrementAndGet()}"
    val xferRef = ctx.spawn(
      DeliveryTransfer(cmd.transferId, settings.transferSettings, executor, clock, callbacks = callbacks),
      actorName
    )
    val plan = ActiveTransferPlan(
      cmd.transferId,
      cmd.reservationId,
      cmd.custodyKey,
      cmd.sourceLocation,
      cmd.destLocation,
      cmd.leaseExpiresAtMillis,
      cmd.source,
      cmd.dest,
      cmd.batch,
      xferRef,
      executor,
      cmd.preAcquire
    )
    planAndBeginAcquire(xferRef, cmd)
    plan
  }

  private def planAndBeginAcquire(
      xferRef: ActorRef[DeliveryTransferCommand],
      cmd: LaunchTransferCommand[In, RawFeedback, Out]
  ): Unit = {
    val startFlow = xferRef
      .ask[Either[RejectCode, DeliveryTransferView]](r =>
        PlanTransferCommand(
          cmd.transferId,
          cmd.batch.processBatchId,
          cmd.batch.workOrderId,
          cmd.batch.lotId,
          cmd.sourceLocation,
          cmd.destLocation,
          Some(DestinationReservationProof(cmd.reservationId, cmd.leaseExpiresAtMillis)),
          cmd.batch.input.manifest.itemCount,
          cmd.batch.input.manifest.totalAmountMinor,
          None,
          r
        )
      )
      .flatMap {
        case Left(err) => Future.successful[Either[RejectCode, DeliveryTransferView]](Left(err))
        case Right(_) =>
          xferRef.ask[Either[RejectCode, DeliveryTransferView]](r =>
            BeginAcquireCommand(cmd.transferId, sourceReadyForUnload = true, r)
          )
      }
    startFlow.onComplete {
      case scala.util.Success(Right(_)) => ()
      case scala.util.Success(Left(err)) => ctx.self ! HandleTransferStartupFailed(cmd.transferId, err)
      case scala.util.Failure(ex) => ctx.self ! HandleTransferStartupFailed(cmd.transferId, askFailCode(ex))
    }
  }

  def requestDeposit(plan: ActiveTransferPlan[In], custodyKey: CustodyKey): Unit =
    plan.transferRef
      .ask[Either[RejectCode, DeliveryTransferView]](r => BeginDepositCommand(plan.transferId, custodyKey, r))
      .onComplete {
        case scala.util.Success(Right(_)) => ()
        case scala.util.Success(Left(err)) if err.businessCode == DeliveryTransferRejectCodes.ReservationExpired =>
          handlePoolReservationExpiredOnTransfer(plan, plan.reservationId, CustodyDeliveryCoordinator.DivertReasonLabel)
        case scala.util.Success(Left(err)) =>
          observers.onCoordinationError(s"transfer-deposit:${plan.transferId.value}", err)
        case scala.util.Failure(ex) =>
          observers.onCoordinationError(s"transfer-deposit:${plan.transferId.value}", askFailCode(ex))
      }

  def bindDivertedReservation(
      topo: CoordinatorTopology[In, RawFeedback, Out],
      plan: ActiveTransferPlan[In],
      newDestLocation: CustodyLocationRef,
      newReservationId: CustodyReservationId,
      newLeaseExpiresAtMillis: Long
  ): Unit =
    plan.transferRef
      .ask[Either[RejectCode, DeliveryTransferView]](r =>
        BindDivertedReservationCommand(
          plan.transferId,
          newDestLocation,
          Some(DestinationReservationProof(newReservationId, newLeaseExpiresAtMillis)),
          r
        )
      )
      .onComplete {
        case scala.util.Success(Right(_)) => ()
        case scala.util.Success(Left(err)) =>
          cancelPoolReservation(
            topo,
            plan.dest,
            newReservationId,
            plan.batch,
            s"divert-bind-failed:${err.businessCode}"
          )
          observers.onCoordinationError(s"transfer-divert-bind:${plan.transferId.value}", err)
        case scala.util.Failure(ex) =>
          cancelPoolReservation(
            topo,
            plan.dest,
            newReservationId,
            plan.batch,
            s"divert-bind-failed:${ex.getClass.getSimpleName}"
          )
          observers.onCoordinationError(s"transfer-divert-bind:${plan.transferId.value}", askFailCode(ex))
      }

  def handlePoolReservationExpiredOnTransfer(
      plan: ActiveTransferPlan[In],
      reservationId: CustodyReservationId,
      divertReason: String
  ): Unit =
    plan.transferRef
      .ask[Either[RejectCode, DeliveryTransferView]](r =>
        RecordReservationLostInTransitCommand(plan.transferId, reservationId, divertReason, r)
      )
      .onComplete {
        case scala.util.Success(Right(_)) => ()
        case scala.util.Success(Left(err)) if err.businessCode == DeliveryTransferRejectCodes.TransferInvalidStage =>
          handlePreInTransitReservationExpiry(plan, reservationId, divertReason)
        case scala.util.Success(Left(err)) =>
          observers.onCoordinationError(s"transfer-res-lost:${plan.transferId.value}", err)
        case scala.util.Failure(ex) =>
          observers.onCoordinationError(s"transfer-res-lost:${plan.transferId.value}", askFailCode(ex))
      }

  private def handlePreInTransitReservationExpiry(
      plan: ActiveTransferPlan[In],
      reservationId: CustodyReservationId,
      divertReason: String
  ): Unit =
    plan.transferRef
      .ask[Either[RejectCode, DeliveryTransferView]](r => AbortPlannedTransferCommand(plan.transferId, divertReason, r))
      .onComplete {
        case scala.util.Success(Right(_)) => ()
        case scala.util.Success(Left(err))
            if err.businessCode == DeliveryTransferRejectCodes.TransferAlreadyAcquiring =>
          ctx.self ! RecordPendingExpiredReservation(plan.transferId, reservationId)
        case scala.util.Success(Left(err))
            if err.businessCode == DeliveryTransferRejectCodes.TransferAlreadyInTransit =>
          retryRecordReservationLost(plan, reservationId, divertReason)
        case scala.util.Success(Left(err)) =>
          observers.onCoordinationError(s"transfer-abort-expired:${plan.transferId.value}", err)
        case scala.util.Failure(ex) =>
          observers.onCoordinationError(s"transfer-abort-expired:${plan.transferId.value}", askFailCode(ex))
      }

  private def retryRecordReservationLost(
      plan: ActiveTransferPlan[In],
      reservationId: CustodyReservationId,
      divertReason: String
  ): Unit =
    plan.transferRef
      .ask[Either[RejectCode, DeliveryTransferView]](r =>
        RecordReservationLostInTransitCommand(plan.transferId, reservationId, divertReason, r)
      )
      .onComplete {
        case scala.util.Success(Right(_)) => ()
        case scala.util.Success(Left(err)) =>
          observers.onCoordinationError(s"transfer-res-lost-retry:${plan.transferId.value}", err)
        case scala.util.Failure(ex) =>
          observers.onCoordinationError(s"transfer-res-lost-retry:${plan.transferId.value}", askFailCode(ex))
      }

  def reserveFirstAvailablePool(
      candidates: Vector[CustodyPoolDescriptor],
      batch: ActiveBatchContext[In]
  ): Future[
    Either[RejectCode, (CustodyPoolDescriptor, CustodySlotId, CustodyPartitionId, CustodyReservationId, Long)]
  ] =
    candidates.headOption match {
      case None =>
        Future.successful(Left(CoreRejectCodes.harmless(CustodyDeliveryRuntimeRejectCodes.NoCustodyPoolAvailable)))
      case Some(pool) =>
        tryReserveOnPool(pool, batch, Set.empty, pool.slotIds.size).flatMap {
          case Right(res) => Future.successful(Right(res))
          case Left(_) => reserveFirstAvailablePool(candidates.drop(1), batch)
        }
    }

  private def tryReserveOnPool(
      pool: CustodyPoolDescriptor,
      batch: ActiveBatchContext[In],
      attemptedSlots: Set[CustodySlotId],
      remainingAttempts: Int
  ): Future[
    Either[RejectCode, (CustodyPoolDescriptor, CustodySlotId, CustodyPartitionId, CustodyReservationId, Long)]
  ] =
    if (remainingAttempts <= 0) {
      Future.successful(Left(CoreRejectCodes.harmless(CustodyPoolRejectCodes.PoolFull)))
    } else {
      pool.ref
        .ask[CustodyPoolView](r => GetPoolSnapshot(r))
        .flatMap { view =>
          CustodyDeliveryPlanner.selectVacantSlotAndPartition(
            pool,
            view,
            batch.input.manifest.itemCount,
            attemptedSlots
          ) match {
            case None => Future.successful(Left(CoreRejectCodes.harmless(CustodyPoolRejectCodes.PoolFull)))
            case Some((slotId, partId)) =>
              sendReserveSlot(pool, slotId, partId, batch, attemptedSlots, remainingAttempts)
          }
        }
        .recover { case NonFatal(ex) => Left(askFailCode(ex)) }
    }

  private def sendReserveSlot(
      pool: CustodyPoolDescriptor,
      slotId: CustodySlotId,
      partId: CustodyPartitionId,
      batch: ActiveBatchContext[In],
      attemptedSlots: Set[CustodySlotId],
      remainingAttempts: Int
  ): Future[
    Either[RejectCode, (CustodyPoolDescriptor, CustodySlotId, CustodyPartitionId, CustodyReservationId, Long)]
  ] = {
    val resId =
      CustodyDeliveryPlanner.nextReservationId(pool.poolId, batch.processBatchId, seqCounter.incrementAndGet())
    pool.ref
      .ask[Either[RejectCode, CustodyPoolView]](r =>
        ReserveSlotCommand(
          pool.poolId,
          slotId,
          partId,
          resId,
          batch.processBatchId,
          batch.workOrderId,
          batch.lotId,
          batch.originalLotId,
          batch.input.manifest.itemCount,
          batch.input.manifest.totalAmountMinor,
          Some(settings.poolReservationLeaseTtl.toMillis),
          duplicateCustodyElsewhere = false,
          replyTo = r
        )
      )
      .flatMap {
        case Left(err) if err.businessCode == CustodyPoolRejectCodes.SlotNotVacant && remainingAttempts > 1 =>
          tryReserveOnPool(pool, batch, attemptedSlots + slotId, remainingAttempts - 1)
        case Left(err) => Future.successful(Left(err))
        case Right(reservedView) =>
          val fallbackExp =
            CustodyTimerMath.safeDeadlineMillis(clock().toEpochMilli, settings.poolReservationLeaseTtl.toMillis)
          val leaseExp = reservedView.slots.get(slotId).flatMap(_.leaseExpiresAtMillis).getOrElse(fallbackExp)
          Future.successful(Right((pool, slotId, partId, resId, leaseExp)))
      }
  }

  private def askFailCode(ex: Throwable): RejectCode =
    CoreRejectCodes.harmless(s"${CustodyDeliveryRejectCodes.ConveyanceAskFailed}:${ex.getClass.getSimpleName}")
}

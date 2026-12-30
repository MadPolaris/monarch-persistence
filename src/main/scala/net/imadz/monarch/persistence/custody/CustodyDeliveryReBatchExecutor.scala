package net.imadz.monarch.persistence.custody

import akka.actor.typed.scaladsl.AskPattern._
import akka.actor.typed.{ActorRef, ActorSystem}
import akka.util.Timeout
import net.imadz.monarch.domain._
import net.imadz.monarch.persistence.custody.CustodyPoolCommand._
import net.imadz.monarch.persistence.lot.{LotCommand, LotMutationReply, LotPhase, LotView, TopologyEdgeRequest}

import scala.concurrent.duration.FiniteDuration
import scala.concurrent.{ExecutionContext, Future}
import scala.util.control.NonFatal

/** Production actor-backed `ReBatchExecutor` orchestrating `CustodyReBatch` Saga phases strictly against real
  * `CustodyPool` and `LotEntity` actors (zero `Await`, zero `var`, zero `case _` wildcards, real `ExecutionTokenId`, P4
  * `PayloadCodec` byte sizes, and `JoinWait` -> `Join` merge lineage closure).
  */
private[custody] final class ActorBackedReBatchExecutor[In <: BatchInputShape[_]](
    execCtx: ReBatchExecutionContext[In],
    pools: Map[CustodyPoolId, CustodyPoolDescriptor],
    lots: Map[LotId, ActorRef[LotCommand]],
    askTimeout: FiniteDuration,
    clockMillis: () => Long
)(implicit system: ActorSystem[_])
    extends ReBatchExecutor {

  private implicit val timeout: Timeout = Timeout(askTimeout)
  private implicit val ec: ExecutionContext = system.executionContext

  private val LineageReceiptPrefix: String = "rebatch-lineage"
  private val ForkPrefix: String = "rebatch-fork"
  private val BranchPrefix: String = "rebatch-br"
  private val AlreadyUnlockedCodes: Set[String] = Set(
    CustodyPoolRejectCodes.EntryNotLocked,
    CustodyPoolRejectCodes.EntryNotFound,
    CustodyPoolRejectCodes.ReBatchLockMismatch
  )

  private def reBatchAskReject(ex: Throwable): RejectCode = {
    val detail = Option(ex.getMessage).map(_.trim).filter(_.nonEmpty).getOrElse(ex.getClass.getSimpleName)
    CoreRejectCodes.harmless(s"${CustodyDeliveryRejectCodes.ReBatchAskFailed}:$detail")
  }

  override def lockSources(request: ReBatchLockSourcesRequest): Future[ReBatchLockSourcesResult] =
    resolveLockSources(request) match {
      case Left(err) =>
        Future.successful(
          ReBatchLockSourcesResult.SourceLockFailed(hasPartialLocks = false, reason = err.businessCode)
        )
      case Right(resolved) =>
        lockSequentially(request, resolved, lockedCount = 0)
    }

  private def resolveLockSources(
      request: ReBatchLockSourcesRequest
  ): Either[RejectCode, Vector[(ReBatchSourceSpec, CustodyPoolDescriptor, CustodyKey)]] =
    CustodyReBatchRequestValidator.validateLockSourcesRequest(request).flatMap { _ =>
      request.sources.foldLeft[Either[RejectCode, Vector[(ReBatchSourceSpec, CustodyPoolDescriptor, CustodyKey)]]](
        Right(Vector.empty)
      ) { (accEither, src) =>
        accEither.flatMap(acc => resolveOneLockSource(src).map(acc :+ _))
      }
    }

  private def resolveOneLockSource(
      src: ReBatchSourceSpec
  ): Either[RejectCode, (ReBatchSourceSpec, CustodyPoolDescriptor, CustodyKey)] =
    pools.get(src.poolId) match {
      case None => Left(CoreRejectCodes.harmless(CustodyDeliveryRejectCodes.UnknownPool))
      case Some(pool) =>
        execCtx.sourceCustodyKeys.get((src.poolId, src.slotId, src.entryId)) match {
          case Some(key) if key.value.trim.nonEmpty => Right((src, pool, key))
          case Some(_) | None => Left(CoreRejectCodes.harmless(CustodyDeliveryRejectCodes.ReBatchMissingCustodyKey))
        }
    }

  private def lockSequentially(
      request: ReBatchLockSourcesRequest,
      remaining: Vector[(ReBatchSourceSpec, CustodyPoolDescriptor, CustodyKey)],
      lockedCount: Int
  ): Future[ReBatchLockSourcesResult] = remaining.headOption match {
    case None =>
      Future.successful(
        ReBatchLockSourcesResult.SourcesLocked(request.sourceItemsTotal, request.sourceAmountMinorTotal)
      )
    case Some((src, pool, key)) =>
      lockOneSource(request, src, pool, key).flatMap {
        case Right(()) => lockSequentially(request, remaining.drop(1), lockedCount + 1)
        case Left(err) =>
          Future.successful(
            ReBatchLockSourcesResult.SourceLockFailed(hasPartialLocks = lockedCount > 0, reason = err.businessCode)
          )
      }
  }

  private def lockOneSource(
      request: ReBatchLockSourcesRequest,
      src: ReBatchSourceSpec,
      pool: CustodyPoolDescriptor,
      key: CustodyKey
  ): Future[Either[RejectCode, Unit]] =
    pool.ref
      .ask[Either[RejectCode, CustodyPoolView]](replyTo =>
        LockEntryForReBatchCommand(
          poolId = src.poolId,
          slotId = src.slotId,
          entryId = src.entryId,
          reBatchId = request.reBatchId,
          custodyKey = key,
          workOrderId = request.workOrderId,
          replyTo = replyTo
        )
      )
      .map(_.map(_ => ()))
      .recover { case NonFatal(ex) => Left(reBatchAskReject(ex)) }

  private def branchIdForBatch(processBatchId: ProcessBatchId): BranchId =
    BranchId(s"$BranchPrefix-${processBatchId.value}")

  override def commitLineage(request: ReBatchCommitLineageRequest): Future[ReBatchCommitLineageResult] =
    CustodyReBatchRequestValidator.validateLineageRequest(request) match {
      case Left(err) =>
        Future.successful(ReBatchCommitLineageResult.LineageFault(err.businessCode))
      case Right(mode) =>
        lots.get(request.lotId) match {
          case None =>
            Future.successful(ReBatchCommitLineageResult.LineageFault(CustodyDeliveryRejectCodes.UnknownLot))
          case Some(lotRef) =>
            dispatchLineageMode(lotRef, request, mode)
        }
    }

  private def dispatchLineageMode(
      lotRef: ActorRef[LotCommand],
      request: ReBatchCommitLineageRequest,
      mode: ReBatchLineageMode
  ): Future[ReBatchCommitLineageResult] = mode match {
    case ReBatchLineageMode.OneToOne =>
      verifyActiveLotLineage(lotRef, request)
    case ReBatchLineageMode.Split(singleSrc) =>
      recordSplitLineage(lotRef, request, singleSrc)
    case ReBatchLineageMode.Merge(singleTgt) =>
      recordMergeLineage(lotRef, request, singleTgt)
  }

  private def verifyActiveLotView(
      lotRef: ActorRef[LotCommand],
      request: ReBatchCommitLineageRequest
  ): Future[Either[RejectCode, LotView]] =
    lotRef
      .ask[LotView](replyTo => LotCommand.GetLotSnapshot(replyTo))
      .map { view =>
        if (view.workOrderId != request.workOrderId)
          Left(CoreRejectCodes.harmless(CustodyReBatchRejectCodes.CrossWorkOrderForbidden))
        else if (view.lotId != request.lotId)
          Left(CoreRejectCodes.harmless(CustodyReBatchRejectCodes.LotIdMutationForbidden))
        else if (view.lotPhase != LotPhase.Active.name)
          Left(CoreRejectCodes.harmless(CoreRejectCodes.InvalidState))
        else Right(view)
      }
      .recover { case NonFatal(ex) => Left(reBatchAskReject(ex)) }

  private def recordSplitLineage(
      lotRef: ActorRef[LotCommand],
      request: ReBatchCommitLineageRequest,
      singleSrc: ReBatchSourceSpec
  ): Future[ReBatchCommitLineageResult] =
    verifyActiveLotView(lotRef, request).flatMap {
      case Left(err) => Future.successful(ReBatchCommitLineageResult.LineageFault(err.businessCode))
      case Right(_) =>
        val parentId = branchIdForBatch(singleSrc.processBatchId)
        val childIds = request.targets.map(t => branchIdForBatch(t.targetProcessBatchId))
        val edge = TopologyEdgeRequest.Split(
          parentBranchId = parentId,
          childBranchIds = childIds,
          forkId = ForkId(s"$ForkPrefix-${request.reBatchId.value}"),
          itemCount = request.sourceItemsTotal,
          amountMinor = request.sourceAmountMinorTotal,
          countsTowardConservation = true,
          addedBranches = (request.targets.size - 1).toLong,
          conservationPreserved = true
        )
        recordTopologyEdge(lotRef, request.reBatchId, edge)
    }

  private def recordMergeLineage(
      lotRef: ActorRef[LotCommand],
      request: ReBatchCommitLineageRequest,
      singleTgt: ReBatchTargetSpec
  ): Future[ReBatchCommitLineageResult] =
    verifyActiveLotView(lotRef, request).flatMap {
      case Left(err) => Future.successful(ReBatchCommitLineageResult.LineageFault(err.businessCode))
      case Right(view) => executeValidatedMergeLineage(lotRef, request, singleTgt, view)
    }

  private def executeValidatedMergeLineage(
      lotRef: ActorRef[LotCommand],
      request: ReBatchCommitLineageRequest,
      singleTgt: ReBatchTargetSpec,
      view: LotView
  ): Future[ReBatchCommitLineageResult] =
    if (!hasConsistentBranchCounters(view)) {
      Future.successful(ReBatchCommitLineageResult.LineageFault(CoreRejectCodes.InvalidState))
    } else if (view.activeBranchCount == 1L) {
      if (view.waitingJoinCount == 0L) {
        Future.successful(
          ReBatchCommitLineageResult.LineageCommitted(s"$LineageReceiptPrefix:${request.reBatchId.value}")
        )
      } else {
        Future.successful(ReBatchCommitLineageResult.LineageFault(CoreRejectCodes.InvalidState))
      }
    } else if (request.sources.size.toLong != view.activeBranchCount) {
      Future.successful(ReBatchCommitLineageResult.LineageFault(CoreRejectCodes.InvalidState))
    } else {
      val srcIds = request.sources.map(s => branchIdForBatch(s.processBatchId))
      val forkId = ForkId(s"$ForkPrefix-${request.reBatchId.value}")
      val missingWaits = view.activeBranchCount - view.waitingJoinCount
      recordJoinWaitsSequentially(lotRef, forkId, srcIds, missingWaits).flatMap {
        case Left(err) => Future.successful(ReBatchCommitLineageResult.LineageFault(err.businessCode))
        case Right(()) =>
          val tgtId = branchIdForBatch(singleTgt.targetProcessBatchId)
          val joinEdge = TopologyEdgeRequest.Join(
            sourceBranchIds = srcIds,
            targetBranchId = tgtId,
            conservedItems = request.sourceItemsTotal,
            conservedAmountMinor = request.sourceAmountMinorTotal,
            conservationPreserved = true
          )
          recordTopologyEdge(lotRef, request.reBatchId, joinEdge)
      }
    }

  private def hasConsistentBranchCounters(view: LotView): Boolean =
    view.activeBranchCount >= 1L && view.waitingJoinCount >= 0L && view.waitingJoinCount <= view.activeBranchCount

  private def recordJoinWaitsSequentially(
      lotRef: ActorRef[LotCommand],
      forkId: ForkId,
      waitingBranches: Vector[BranchId],
      remaining: Long
  ): Future[Either[RejectCode, Unit]] =
    if (remaining <= 0L) {
      Future.successful(Right(()))
    } else {
      val waitEdge = TopologyEdgeRequest.JoinWait(
        forkId = forkId,
        waitingBranchIds = waitingBranches,
        conservationPreserved = true
      )
      lotRef
        .ask[Either[RejectCode, LotMutationReply]](r => LotCommand.RecordTopologyEdgeCommand(waitEdge, r))
        .recover { case NonFatal(ex) => Left(reBatchAskReject(ex)) }
        .flatMap {
          case Left(err) => Future.successful(Left(err))
          case Right(_) => recordJoinWaitsSequentially(lotRef, forkId, waitingBranches, remaining - 1L)
        }
    }

  private def recordTopologyEdge(
      lotRef: ActorRef[LotCommand],
      reBatchId: ReBatchId,
      edge: TopologyEdgeRequest
  ): Future[ReBatchCommitLineageResult] =
    lotRef
      .ask[Either[RejectCode, LotMutationReply]](replyTo => LotCommand.RecordTopologyEdgeCommand(edge, replyTo))
      .map {
        case Right(_) => ReBatchCommitLineageResult.LineageCommitted(s"$LineageReceiptPrefix:${reBatchId.value}")
        case Left(err) => ReBatchCommitLineageResult.LineageFault(err.businessCode)
      }
      .recover { case NonFatal(ex) => ReBatchCommitLineageResult.LineageFault(reBatchAskReject(ex).businessCode) }

  private def verifyActiveLotLineage(
      lotRef: ActorRef[LotCommand],
      request: ReBatchCommitLineageRequest
  ): Future[ReBatchCommitLineageResult] =
    verifyActiveLotView(lotRef, request).map {
      case Left(err) => ReBatchCommitLineageResult.LineageFault(err.businessCode)
      case Right(_) => ReBatchCommitLineageResult.LineageCommitted(s"$LineageReceiptPrefix:${request.reBatchId.value}")
    }

  override def materializeTargets(
      request: ReBatchMaterializeTargetsRequest
  ): Future[ReBatchMaterializeTargetsResult] =
    validateAllTargetsBeforeConsume(request) match {
      case Left(err) =>
        Future.successful(ReBatchMaterializeTargetsResult.MaterializeFault(err.businessCode))
      case Right(validatedTargets) =>
        val resolvedSources = request.sources.flatMap(src => pools.get(src.poolId).map(pool => (src, pool)))
        consumeSourcesSequentially(request.reBatchId, resolvedSources).flatMap {
          case Left(err) => Future.successful(ReBatchMaterializeTargetsResult.MaterializeFault(err.businessCode))
          case Right(()) =>
            depositTargetsSequentially(validatedTargets, Vector.empty).map {
              case Left(err) => ReBatchMaterializeTargetsResult.MaterializeFault(err.businessCode)
              case Right(stagedEntries) =>
                execCtx.onTargetsMaterialized(stagedEntries)
                ReBatchMaterializeTargetsResult.TargetsMaterialized(
                  request.sourceItemsTotal,
                  request.sourceAmountMinorTotal
                )
            }
        }
    }

  private def validateAllTargetsBeforeConsume(
      request: ReBatchMaterializeTargetsRequest
  ): Either[RejectCode, Vector[(ReBatchTargetSpec, CustodyPoolDescriptor, In, ExecutionTokenId, Long)]] =
    for {
      _ <- CustodyReBatchRequestValidator.validateMaterializeRequestShape(request, pools.keySet)
      execToken <- CustodyReBatchRequestValidator.validateExecutionContext(execCtx, clockMillis())
      validated <- validateTargetsList(request, execToken)
    } yield validated

  private def validateTargetsList(
      request: ReBatchMaterializeTargetsRequest,
      execToken: ExecutionTokenId
  ): Either[RejectCode, Vector[(ReBatchTargetSpec, CustodyPoolDescriptor, In, ExecutionTokenId, Long)]] =
    request.targets.foldLeft[
      Either[RejectCode, Vector[(ReBatchTargetSpec, CustodyPoolDescriptor, In, ExecutionTokenId, Long)]]
    ](Right(Vector.empty)) { (accEither, tgt) =>
      accEither.flatMap(acc => validateSingleTarget(request, tgt, execToken).map(acc :+ _))
    }

  private def validateSingleTarget(
      request: ReBatchMaterializeTargetsRequest,
      tgt: ReBatchTargetSpec,
      execToken: ExecutionTokenId
  ): Either[RejectCode, (ReBatchTargetSpec, CustodyPoolDescriptor, In, ExecutionTokenId, Long)] =
    for {
      _ <- CustodyReBatchRequestValidator.validateTargetIdentity(request.workOrderId, request.lotId, tgt)
      pool <- pools.get(tgt.targetPoolId).toRight(CoreRejectCodes.harmless(CustodyDeliveryRejectCodes.UnknownPool))
      _ <- validateTargetPoolDescriptor(tgt, pool)
      input <- execCtx.targetInputs
        .get(tgt.targetProcessBatchId)
        .toRight(CoreRejectCodes.harmless(CustodyDeliveryRejectCodes.UnknownBatchContext))
      _ <- CustodyReBatchRequestValidator.validateTargetManifest(tgt, execCtx.originalLotId, input.manifest)
      encoded <- execCtx.targetInputCodec.encode(input)
    } yield (tgt, pool, input, execToken, math.max(1L, encoded.bytes.length.toLong))

  private def validateTargetPoolDescriptor(
      tgt: ReBatchTargetSpec,
      pool: CustodyPoolDescriptor
  ): Either[RejectCode, Unit] =
    if (pool.poolId != tgt.targetPoolId) {
      Left(CoreRejectCodes.harmless(CustodyDeliveryRejectCodes.UnknownPool))
    } else if (!pool.slotIds.exists(_.value.trim.nonEmpty) || !pool.partitionIds.exists(_.value.trim.nonEmpty)) {
      Left(CoreRejectCodes.harmless(CustodyDeliveryRejectCodes.NoVacantSlotAvailable))
    } else {
      Right(())
    }

  private def consumeSourcesSequentially(
      reBatchId: ReBatchId,
      remaining: Vector[(ReBatchSourceSpec, CustodyPoolDescriptor)]
  ): Future[Either[RejectCode, Unit]] = remaining.headOption match {
    case None => Future.successful(Right(()))
    case Some((src, pool)) =>
      pool.ref
        .ask[Either[RejectCode, CustodyPoolView]](replyTo =>
          ConsumeLockedEntryForReBatchCommand(
            poolId = src.poolId,
            slotId = src.slotId,
            entryId = src.entryId,
            reBatchId = reBatchId,
            lineageCommitted = true,
            consumedItemCount = src.itemCount,
            consumedAmountMinor = src.amountMinor,
            replyTo = replyTo
          )
        )
        .recover { case NonFatal(ex) => Left(reBatchAskReject(ex)) }
        .flatMap {
          case Left(err) => Future.successful(Left(err))
          case Right(_) => consumeSourcesSequentially(reBatchId, remaining.drop(1))
        }
  }

  private def depositTargetsSequentially(
      remaining: Vector[(ReBatchTargetSpec, CustodyPoolDescriptor, In, ExecutionTokenId, Long)],
      acc: Vector[StagedCustodyEntry[In]]
  ): Future[Either[RejectCode, Vector[StagedCustodyEntry[In]]]] = remaining.headOption match {
    case None => Future.successful(Right(acc))
    case Some((tgt, pool, input, execToken, byteSize)) =>
      depositSingleTarget(tgt, pool, input, execToken, byteSize, Set.empty, pool.slotIds.size).flatMap {
        case Left(err) => Future.successful(Left(err))
        case Right(staged) => depositTargetsSequentially(remaining.drop(1), acc :+ staged)
      }
  }

  private def depositSingleTarget(
      tgt: ReBatchTargetSpec,
      pool: CustodyPoolDescriptor,
      input: In,
      execToken: ExecutionTokenId,
      byteSize: Long,
      attemptedSlots: Set[CustodySlotId],
      remainingAttempts: Int
  ): Future[Either[RejectCode, StagedCustodyEntry[In]]] =
    pool.ref
      .ask[CustodyPoolView](replyTo => GetPoolSnapshot(replyTo))
      .flatMap { view =>
        CustodyDeliveryPlanner.selectVacantSlotAndPartition(pool, view, tgt.itemCount, attemptedSlots) match {
          case None =>
            Future.successful(Left(CoreRejectCodes.harmless(CustodyDeliveryRejectCodes.NoVacantSlotAvailable)))
          case Some((slotId, partId)) =>
            reserveAndDepositTarget(
              pool,
              slotId,
              partId,
              tgt,
              input,
              execToken,
              byteSize,
              attemptedSlots,
              remainingAttempts
            )
        }
      }
      .recover { case NonFatal(ex) => Left(reBatchAskReject(ex)) }

  private def reserveAndDepositTarget(
      pool: CustodyPoolDescriptor,
      slotId: CustodySlotId,
      partId: CustodyPartitionId,
      tgt: ReBatchTargetSpec,
      input: In,
      execToken: ExecutionTokenId,
      byteSize: Long,
      attemptedSlots: Set[CustodySlotId],
      remainingAttempts: Int
  ): Future[Either[RejectCode, StagedCustodyEntry[In]]] = {
    val seq = execCtx.seqCounter.incrementAndGet()
    val resId = CustodyDeliveryPlanner.nextReservationId(pool.poolId, tgt.targetProcessBatchId, seq)
    val entryId = CustodyDeliveryPlanner.nextEntryId(pool.poolId, tgt.targetProcessBatchId, seq)
    val key = CustodyDeliveryPlanner.nextCustodyKey(tgt.targetProcessBatchId, seq)
    pool.ref
      .ask[Either[RejectCode, CustodyPoolView]](replyTo =>
        ReserveSlotCommand(
          poolId = pool.poolId,
          slotId = slotId,
          partitionId = partId,
          reservationId = resId,
          processBatchId = tgt.targetProcessBatchId,
          workOrderId = tgt.workOrderId,
          lotId = tgt.lotId,
          originalLotId = execCtx.originalLotId,
          itemCount = tgt.itemCount,
          amountMinor = tgt.amountMinor,
          leaseTtlMillis = Some(execCtx.leaseTtlMillis),
          duplicateCustodyElsewhere = false,
          replyTo = replyTo
        )
      )
      .flatMap {
        case Left(err) if err.businessCode == CustodyPoolRejectCodes.SlotNotVacant && remainingAttempts > 1 =>
          depositSingleTarget(tgt, pool, input, execToken, byteSize, attemptedSlots + slotId, remainingAttempts - 1)
        case Left(err) => Future.successful(Left(err))
        case Right(_) =>
          confirmTargetDeposit(pool, slotId, partId, resId, entryId, key, tgt, input, execToken, byteSize)
      }
  }

  private def confirmTargetDeposit(
      pool: CustodyPoolDescriptor,
      slotId: CustodySlotId,
      partId: CustodyPartitionId,
      resId: CustodyReservationId,
      entryId: CustodyEntryId,
      key: CustodyKey,
      tgt: ReBatchTargetSpec,
      input: In,
      execToken: ExecutionTokenId,
      byteSize: Long
  ): Future[Either[RejectCode, StagedCustodyEntry[In]]] =
    pool.ref
      .ask[Either[RejectCode, CustodyPoolView]](replyTo =>
        ConfirmDepositCommand(
          poolId = pool.poolId,
          slotId = slotId,
          entryId = entryId,
          reservationId = resId,
          processBatchId = tgt.targetProcessBatchId,
          custodyKey = key,
          depositedItemCount = tgt.itemCount,
          depositedAmountMinor = tgt.amountMinor,
          duplicateCustodyElsewhere = false,
          replyTo = replyTo
        )
      )
      .map {
        case Left(err) => Left(err)
        case Right(_) =>
          val batchCtx = ActiveBatchContext(
            workOrderId = tgt.workOrderId,
            originalLotId = execCtx.originalLotId,
            lotId = tgt.lotId,
            processBatchId = tgt.targetProcessBatchId,
            nodeId = execCtx.targetNode,
            areaId = execCtx.targetAreaId,
            executionTokenId = execToken,
            input = input,
            byteSize = byteSize,
            groupKey = execCtx.defaultGroupKey,
            priorityTier = execCtx.defaultPriorityTier,
            deadlineMillis = execCtx.inheritedDeadlineMillis,
            visitedNodes = execCtx.inheritedVisitedNodes
          )
          Right(
            StagedCustodyEntry(
              poolId = pool.poolId,
              slotId = slotId,
              partitionId = partId,
              entryId = entryId,
              custodyKey = key,
              batch = batchCtx,
              targetNode = execCtx.targetNode,
              targetAreaId = execCtx.targetAreaId,
              stagedAtMillis = clockMillis(),
              purpose = StagedCustodyPurpose.BufferedForArea
            )
          )
      }

  override def compensateLocks(request: ReBatchCompensateLocksRequest): Future[ReBatchCompensateLocksResult] =
    CustodyReBatchRequestValidator.validateCompensateLocksRequest(request, pools.keySet) match {
      case Left(err) =>
        Future.successful(ReBatchCompensateLocksResult.CompensationFault(err.businessCode))
      case Right(()) =>
        val resolved = request.sources.flatMap(src => pools.get(src.poolId).map(pool => (src, pool)))
        compensateSequentially(request, resolved)
    }

  private def compensateSequentially(
      request: ReBatchCompensateLocksRequest,
      remaining: Vector[(ReBatchSourceSpec, CustodyPoolDescriptor)]
  ): Future[ReBatchCompensateLocksResult] = remaining.headOption match {
    case None =>
      Future.successful(ReBatchCompensateLocksResult.LocksCompensated(allLocksReleased = true))
    case Some((src, pool)) =>
      releaseOneLock(request, src, pool).flatMap {
        case Right(()) => compensateSequentially(request, remaining.drop(1))
        case Left(err) => Future.successful(ReBatchCompensateLocksResult.CompensationFault(err.businessCode))
      }
  }

  private def releaseOneLock(
      request: ReBatchCompensateLocksRequest,
      src: ReBatchSourceSpec,
      pool: CustodyPoolDescriptor
  ): Future[Either[RejectCode, Unit]] =
    pool.ref
      .ask[Either[RejectCode, CustodyPoolView]](replyTo =>
        ReleaseReBatchLockCommand(
          poolId = src.poolId,
          slotId = src.slotId,
          entryId = src.entryId,
          reBatchId = request.reBatchId,
          reason = request.lockFailureReason,
          replyTo = replyTo
        )
      )
      .map {
        case Right(_) => Right(())
        case Left(err) if AlreadyUnlockedCodes.contains(err.businessCode) => Right(())
        case Left(err) => Left(err)
      }
      .recover { case NonFatal(ex) => Left(reBatchAskReject(ex)) }
}

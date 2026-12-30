package net.imadz.monarch.persistence.custody

import akka.actor.typed.ActorRef
import net.imadz.monarch.domain._

import java.util.concurrent.atomic.AtomicLong

/** Centralized reject business codes for custody delivery executors and planners (`R-21`). */
object CustodyDeliveryRejectCodes {
  val UnknownLot: String = "CUSTODY_DELIVERY_UNKNOWN_LOT"
  val UnknownArea: String = "CUSTODY_DELIVERY_UNKNOWN_AREA"
  val UnknownHost: String = "CUSTODY_DELIVERY_UNKNOWN_HOST"
  val UnknownPool: String = "CUSTODY_DELIVERY_UNKNOWN_POOL"
  val UnknownBatchContext: String = "CUSTODY_DELIVERY_UNKNOWN_BATCH_CONTEXT"
  val NoVacantSlotAvailable: String = "CUSTODY_DELIVERY_NO_VACANT_SLOT"
  val ReBatchMissingCustodyKey: String = "CUSTODY_DELIVERY_REBATCH_MISSING_CUSTODY_KEY"
  val ReBatchManifestMismatch: String = "CUSTODY_DELIVERY_REBATCH_MANIFEST_MISMATCH"
  val UnsupportedManyToManyReBatch: String = "CUSTODY_DELIVERY_UNSUPPORTED_N_TO_M_REBATCH"
  val ConveyanceBindingMismatch: String = "CUSTODY_DELIVERY_CONVEYANCE_BINDING_MISMATCH"
  val ConveyanceAskFailed: String = "CUSTODY_DELIVERY_CONVEYANCE_ASK_FAILED"
  val ReBatchAskFailed: String = "CUSTODY_DELIVERY_REBATCH_ASK_FAILED"
}

/** Descriptor for a live `CustodyPool` actor wired into delivery planners and SPI executors. */
final case class CustodyPoolDescriptor(
    poolId: CustodyPoolId,
    zoneKind: CustodyZoneKind,
    boundAreaId: Option[AreaId],
    slotIds: Vector[CustodySlotId],
    partitionIds: Vector[CustodyPartitionId],
    ref: ActorRef[CustodyPoolCommand]
)

/** Explicit sealed purpose of a batch staged in a `CustodyPool` (prevents conflating quarantined `Uncertain` material
  * with `BreakpointParked` or normal area-ready buffering).
  */
sealed trait StagedCustodyPurpose

object StagedCustodyPurpose {
  case object BufferedForArea extends StagedCustodyPurpose
  case object BreakpointParked extends StagedCustodyPurpose
  case object UncertainQuarantine extends StagedCustodyPurpose
}

/** Active batch metadata carried across a single hop so `Classifier`, `RouteFactory`, and SPI executors receive typed
  * `In` and `ExecutionTokenId` without touching durable journal state.
  */
final case class ActiveBatchContext[In <: BatchInputShape[_]](
    workOrderId: WorkOrderId,
    originalLotId: OriginalLotId,
    lotId: LotId,
    processBatchId: ProcessBatchId,
    nodeId: NodeId,
    areaId: AreaId,
    executionTokenId: ExecutionTokenId,
    input: In,
    byteSize: Long,
    groupKey: GroupKey,
    priorityTier: Long,
    deadlineMillis: Option[Long],
    countsTowardConservation: Boolean = true,
    visitedNodes: Set[NodeId] = Set.empty
)

/** Ephemeral index entry for a batch currently stored in a `CustodyPool`, ranked by `BatchDispatchComparator` on pull.
  */
final case class StagedCustodyEntry[In <: BatchInputShape[_]](
    poolId: CustodyPoolId,
    slotId: CustodySlotId,
    partitionId: CustodyPartitionId,
    entryId: CustodyEntryId,
    custodyKey: CustodyKey,
    batch: ActiveBatchContext[In],
    targetNode: NodeId,
    targetAreaId: AreaId,
    stagedAtMillis: Long,
    purpose: StagedCustodyPurpose
) {
  def isReadyForAreaPull: Boolean = purpose == StagedCustodyPurpose.BufferedForArea
}

/** Sealed source binding consumed by `ActorBackedConveyanceExecutor.acquire` (zero `case _` wildcards). */
sealed trait TransferSourceBinding

object TransferSourceBinding {
  final case class FromEquipmentHost(
      areaId: AreaId,
      equipmentId: EquipmentId,
      equipmentAreaBatchId: EquipmentAreaBatchId,
      taskRunEpoch: Long,
      sourceProcessBatchId: ProcessBatchId,
      needsPostConditioning: Boolean,
      leaseExpiresAtMillis: Long
  ) extends TransferSourceBinding

  final case class FromCustodyPool(
      poolId: CustodyPoolId,
      slotId: CustodySlotId,
      entryId: CustodyEntryId,
      custodyKey: CustodyKey,
      sourceProcessBatchId: ProcessBatchId
  ) extends TransferSourceBinding
}

/** Sealed destination binding consumed by `ActorBackedConveyanceExecutor.deposit` (zero `case _` wildcards). */
sealed trait TransferDestBindingSpec[In <: BatchInputShape[_]]

object TransferDestBindingSpec {
  final case class ToCustodyPool[In <: BatchInputShape[_]](
      poolId: CustodyPoolId,
      slotId: CustodySlotId,
      partitionId: CustodyPartitionId,
      entryId: CustodyEntryId,
      targetNode: NodeId,
      targetAreaId: AreaId,
      purpose: StagedCustodyPurpose
  ) extends TransferDestBindingSpec[In]

  final case class ToAreaInput[In <: BatchInputShape[_]](
      areaId: AreaId,
      targetEquipmentId: EquipmentId,
      registration: AreaBatchRegistration[In],
      priorityTier: Long,
      deadlineMillis: Option[Long]
  ) extends TransferDestBindingSpec[In]
}

/** Configuration bundle passed to `ActorBackedReBatchExecutor` for a single explicit `CustodyReBatch` Saga. */
private[custody] final case class ReBatchExecutionContext[In <: BatchInputShape[_]](
    originalLotId: OriginalLotId,
    targetNode: NodeId,
    targetAreaId: AreaId,
    targetInputCodec: PayloadCodec[In],
    sourceExecutionTokenId: Option[ExecutionTokenId],
    targetInputs: Map[ProcessBatchId, In],
    sourceCustodyKeys: Map[(CustodyPoolId, CustodySlotId, CustodyEntryId), CustodyKey],
    defaultGroupKey: GroupKey,
    defaultPriorityTier: Long,
    leaseTtlMillis: Long,
    seqCounter: AtomicLong,
    onTargetsMaterialized: Vector[StagedCustodyEntry[In]] => Unit,
    inheritedVisitedNodes: Set[NodeId] = Set.empty,
    inheritedDeadlineMillis: Option[Long] = None
)

/** Validated structural cardinality for `ActorBackedReBatchExecutor.commitLineage` (zero `.head`, zero `case _`). */
private[custody] sealed trait ReBatchLineageMode

private[custody] object ReBatchLineageMode {
  case object OneToOne extends ReBatchLineageMode
  final case class Split(source: ReBatchSourceSpec) extends ReBatchLineageMode
  final case class Merge(target: ReBatchTargetSpec) extends ReBatchLineageMode
}

/** Pure stateless pre-checks shared by `ActorBackedReBatchExecutor` (`CCN <= 10`, fail-closed before mutation). */
private[custody] object CustodyReBatchRequestValidator {

  def validateLockSourcesRequest(request: ReBatchLockSourcesRequest): Either[RejectCode, Unit] =
    validateSourceSpecs(
      request.reBatchId,
      request.workOrderId,
      request.lotId,
      request.sources,
      request.sourceItemsTotal,
      request.sourceAmountMinorTotal
    )

  def validateLineageRequest(request: ReBatchCommitLineageRequest): Either[RejectCode, ReBatchLineageMode] =
    for {
      _ <- validateSourceSpecs(
        request.reBatchId,
        request.workOrderId,
        request.lotId,
        request.sources,
        request.sourceItemsTotal,
        request.sourceAmountMinorTotal
      )
      _ <- validateTargetSpecs(
        request.workOrderId,
        request.lotId,
        request.targets,
        request.sourceItemsTotal,
        request.sourceAmountMinorTotal
      )
      _ <- validateDisjointSourceTargets(request.sources, request.targets)
      mode <- resolveLineageMode(request.sources, request.targets)
    } yield mode

  def validateMaterializeRequestShape(
      request: ReBatchMaterializeTargetsRequest,
      knownPools: Set[CustodyPoolId]
  ): Either[RejectCode, Unit] =
    for {
      _ <- requireNonBlankId(request.lineageReceiptId, CustodyReBatchRejectCodes.InvalidId)
      _ <- validateSourceSpecs(
        request.reBatchId,
        request.workOrderId,
        request.lotId,
        request.sources,
        request.sourceItemsTotal,
        request.sourceAmountMinorTotal
      )
      _ <- requireKnownPools(request.sources, knownPools)
      _ <- validateTargetSpecs(
        request.workOrderId,
        request.lotId,
        request.targets,
        request.sourceItemsTotal,
        request.sourceAmountMinorTotal
      )
      _ <- validateDisjointSourceTargets(request.sources, request.targets)
    } yield ()

  def validateCompensateLocksRequest(
      request: ReBatchCompensateLocksRequest,
      knownPools: Set[CustodyPoolId]
  ): Either[RejectCode, Unit] =
    for {
      _ <- validateHeaderIds(request.reBatchId, request.workOrderId, request.lotId, request.sources.nonEmpty)
      _ <- requireNonBlankId(request.lockFailureReason, CustodyReBatchRejectCodes.ControlAuditRequired)
      _ <- validateSourceMembers(request.workOrderId, request.lotId, request.sources)
      _ <- validateSourcePositiveQuantities(request.sources)
      _ <- validateDistinctSources(request.sources)
      _ <- requireKnownPools(request.sources, knownPools)
    } yield ()

  private def validateSourcePositiveQuantities(sources: Vector[ReBatchSourceSpec]): Either[RejectCode, Unit] =
    sources.foldLeft[Either[RejectCode, Unit]](Right(())) { (acc, src) =>
      acc.flatMap { _ =>
        if (src.itemCount <= 0L) Left(CoreRejectCodes.harmless(CustodyReBatchRejectCodes.EmptyProcessBatch))
        else if (src.amountMinor < 0L) Left(CoreRejectCodes.harmless(CustodyReBatchRejectCodes.NegativeAmount))
        else Right(())
      }
    }

  private def validateSourceSpecs(
      reBatchId: ReBatchId,
      workOrderId: WorkOrderId,
      lotId: LotId,
      sources: Vector[ReBatchSourceSpec],
      expectedItemsTotal: Long,
      expectedAmountMinorTotal: Long
  ): Either[RejectCode, Unit] =
    for {
      _ <- validateHeaderIds(reBatchId, workOrderId, lotId, sources.nonEmpty)
      _ <- validateSourceMembers(workOrderId, lotId, sources)
      _ <- validateDistinctSources(sources)
      _ <- CustodyDeliveryPlanner.validateReBatchSourceTotals(sources, expectedItemsTotal, expectedAmountMinorTotal)
    } yield ()

  private def validateHeaderIds(
      reBatchId: ReBatchId,
      workOrderId: WorkOrderId,
      lotId: LotId,
      hasSources: Boolean
  ): Either[RejectCode, Unit] =
    if (!hasSources) Left(CoreRejectCodes.harmless(CustodyReBatchRejectCodes.EmptySources))
    else if (reBatchId.value.trim.isEmpty) Left(CoreRejectCodes.harmless(CustodyReBatchRejectCodes.InvalidId))
    else if (workOrderId.value.trim.isEmpty)
      Left(CoreRejectCodes.harmless(CustodyReBatchRejectCodes.CrossWorkOrderForbidden))
    else if (lotId.value.trim.isEmpty)
      Left(CoreRejectCodes.harmless(CustodyReBatchRejectCodes.LotIdMutationForbidden))
    else Right(())

  private def validateSourceMembers(
      workOrderId: WorkOrderId,
      lotId: LotId,
      sources: Vector[ReBatchSourceSpec]
  ): Either[RejectCode, Unit] =
    sources.foldLeft[Either[RejectCode, Unit]](Right(())) { (acc, src) =>
      acc.flatMap(_ => validateSingleSourceIdentity(workOrderId, lotId, src))
    }

  private def validateSingleSourceIdentity(
      workOrderId: WorkOrderId,
      lotId: LotId,
      src: ReBatchSourceSpec
  ): Either[RejectCode, Unit] =
    if (
      src.poolId.value.trim.isEmpty ||
      src.slotId.value.trim.isEmpty ||
      src.entryId.value.trim.isEmpty ||
      src.processBatchId.value.trim.isEmpty
    ) {
      Left(CoreRejectCodes.harmless(CustodyDeliveryRejectCodes.ReBatchManifestMismatch))
    } else if (src.workOrderId != workOrderId) {
      Left(CoreRejectCodes.harmless(CustodyReBatchRejectCodes.CrossWorkOrderForbidden))
    } else if (src.lotId != lotId) {
      Left(CoreRejectCodes.harmless(CustodyReBatchRejectCodes.LotIdMutationForbidden))
    } else Right(())

  private def validateDistinctSources(sources: Vector[ReBatchSourceSpec]): Either[RejectCode, Unit] = {
    val distinctBatches = sources.map(_.processBatchId).distinct.size == sources.size
    val distinctEntries = sources.map(_.entryId).distinct.size == sources.size
    val distinctSlots = sources.map(s => (s.poolId, s.slotId)).distinct.size == sources.size
    if (distinctBatches && distinctEntries && distinctSlots) Right(())
    else Left(CoreRejectCodes.harmless(CustodyPoolRejectCodes.DuplicateLocation))
  }

  private def validateTargetSpecs(
      workOrderId: WorkOrderId,
      lotId: LotId,
      targets: Vector[ReBatchTargetSpec],
      expectedItemsTotal: Long,
      expectedAmountMinorTotal: Long
  ): Either[RejectCode, Unit] =
    if (targets.isEmpty) Left(CoreRejectCodes.harmless(CustodyReBatchRejectCodes.EmptyTargets))
    else {
      for {
        _ <- targets.foldLeft[Either[RejectCode, Unit]](Right(())) { (acc, tgt) =>
          acc.flatMap(_ => validateTargetIdentity(workOrderId, lotId, tgt))
        }
        _ <- validateDistinctTargetBatches(targets)
        _ <- CustodyDeliveryPlanner.validateReBatchTargetTotals(targets, expectedItemsTotal, expectedAmountMinorTotal)
      } yield ()
    }

  private def validateDistinctTargetBatches(targets: Vector[ReBatchTargetSpec]): Either[RejectCode, Unit] =
    if (targets.map(_.targetProcessBatchId).distinct.size == targets.size) Right(())
    else Left(CoreRejectCodes.harmless(CustodyPoolRejectCodes.DuplicateLocation))

  private def validateDisjointSourceTargets(
      sources: Vector[ReBatchSourceSpec],
      targets: Vector[ReBatchTargetSpec]
  ): Either[RejectCode, Unit] = {
    val srcIds = sources.map(_.processBatchId).toSet
    val tgtIds = targets.map(_.targetProcessBatchId).toSet
    if (srcIds.intersect(tgtIds).isEmpty) Right(())
    else Left(CoreRejectCodes.harmless(CustodyDeliveryRejectCodes.ReBatchManifestMismatch))
  }

  private def requireKnownPools(
      sources: Vector[ReBatchSourceSpec],
      knownPools: Set[CustodyPoolId]
  ): Either[RejectCode, Unit] =
    if (sources.forall(src => knownPools.contains(src.poolId))) Right(())
    else Left(CoreRejectCodes.harmless(CustodyDeliveryRejectCodes.UnknownPool))

  private def requireNonBlankId(raw: String, code: String): Either[RejectCode, Unit] =
    if (raw.trim.nonEmpty) Right(())
    else Left(CoreRejectCodes.harmless(code))

  private def resolveLineageMode(
      sources: Vector[ReBatchSourceSpec],
      targets: Vector[ReBatchTargetSpec]
  ): Either[RejectCode, ReBatchLineageMode] =
    (sources, targets) match {
      case (Vector(_), Vector(_)) => Right(ReBatchLineageMode.OneToOne)
      case (Vector(singleSrc), ts) if ts.size > 1 => Right(ReBatchLineageMode.Split(singleSrc))
      case (ss, Vector(singleTgt)) if ss.size > 1 => Right(ReBatchLineageMode.Merge(singleTgt))
      case (_, _) =>
        Left(CoreRejectCodes.harmless(CustodyDeliveryRejectCodes.UnsupportedManyToManyReBatch))
    }

  def validateExecutionContext[In <: BatchInputShape[_]](
      execCtx: ReBatchExecutionContext[In],
      nowMillis: Long
  ): Either[RejectCode, ExecutionTokenId] =
    for {
      tok <- requireExecutionToken(execCtx)
      _ <- validateContextFields(execCtx)
      _ <- validateContextLease(execCtx, nowMillis)
    } yield tok

  private def requireExecutionToken[In <: BatchInputShape[_]](
      execCtx: ReBatchExecutionContext[In]
  ): Either[RejectCode, ExecutionTokenId] = execCtx.sourceExecutionTokenId match {
    case Some(tok) if tok.value.trim.nonEmpty => Right(tok)
    case Some(_) | None => Left(CoreRejectCodes.harmless(CustodyDeliveryRejectCodes.UnknownBatchContext))
  }

  private def isValidOptionalDeadline(deadlineOpt: Option[Long]): Boolean = deadlineOpt match {
    case Some(d) => d >= 0L
    case None => true
  }

  private def validateContextFields[In <: BatchInputShape[_]](
      execCtx: ReBatchExecutionContext[In]
  ): Either[RejectCode, Unit] = {
    val hasBlankVisitedNode = execCtx.inheritedVisitedNodes.exists(_.value.trim.isEmpty)
    if (
      execCtx.originalLotId.value.trim.isEmpty ||
      execCtx.targetNode.value.trim.isEmpty ||
      execCtx.targetAreaId.value.trim.isEmpty ||
      execCtx.defaultGroupKey.value.trim.isEmpty ||
      execCtx.defaultPriorityTier < 0L ||
      !isValidOptionalDeadline(execCtx.inheritedDeadlineMillis) ||
      hasBlankVisitedNode
    ) {
      Left(CoreRejectCodes.harmless(CustodyDeliveryRejectCodes.UnknownBatchContext))
    } else Right(())
  }

  private def validateContextLease[In <: BatchInputShape[_]](
      execCtx: ReBatchExecutionContext[In],
      nowMillis: Long
  ): Either[RejectCode, Unit] =
    if (execCtx.leaseTtlMillis < 1L || execCtx.leaseTtlMillis > CustodyPoolCommandLogic.maxLeaseTtlMillis(nowMillis))
      Left(CoreRejectCodes.harmless(CustodyPoolRejectCodes.InvalidLeaseTtl))
    else Right(())

  def validateTargetIdentity(
      workOrderId: WorkOrderId,
      lotId: LotId,
      tgt: ReBatchTargetSpec
  ): Either[RejectCode, Unit] =
    if (tgt.targetPoolId.value.trim.isEmpty || tgt.targetProcessBatchId.value.trim.isEmpty)
      Left(CoreRejectCodes.harmless(CustodyDeliveryRejectCodes.ReBatchManifestMismatch))
    else if (tgt.workOrderId != workOrderId)
      Left(CoreRejectCodes.harmless(CustodyReBatchRejectCodes.CrossWorkOrderForbidden))
    else if (tgt.lotId != lotId)
      Left(CoreRejectCodes.harmless(CustodyReBatchRejectCodes.LotIdMutationForbidden))
    else Right(())

  def validateTargetManifest(
      tgt: ReBatchTargetSpec,
      originalLotId: OriginalLotId,
      m: BatchManifest
  ): Either[RejectCode, Unit] =
    if (
      m.batchId == tgt.targetProcessBatchId &&
      m.lotId == tgt.lotId &&
      m.originalLotId == originalLotId &&
      m.itemCount == tgt.itemCount &&
      m.totalAmountMinor == tgt.amountMinor
    ) {
      Right(())
    } else {
      Left(CoreRejectCodes.harmless(CustodyDeliveryRejectCodes.ReBatchManifestMismatch))
    }
}

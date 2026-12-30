package net.imadz.monarch.persistence.custody

import net.imadz.monarch.domain._
import net.imadz.monarch.persistence.equipment.{
  AreaAdmissionMode,
  AreaMaintenanceMode,
  EquipmentManagerRejectCodes,
  EquipmentManagerView
}
import net.imadz.monarch.persistence.workorder.WorkOrderCommand

import java.nio.charset.StandardCharsets.UTF_8
import java.security.MessageDigest

/** Pure stateless planning helpers for custody routing, pool selection, overflow-safe admission checks, CONWIP deltas,
  * and `I-11` raw-ID location refs (`R-21`, `R-34`, `DEC-W2B4-PURE-DISPATCH-COMPARATOR`, `CCN <= 10`).
  */
private[custody] object CustodyDeliveryPlanner {

  private val DefaultSeqFloor: Long = 1L
  private val TransferPrefix: String = "xfer"
  private val ReservationPrefix: String = "res"
  private val DirectReservationPrefix: String = "area-input"
  private val EntryPrefix: String = "ent"
  private val CustodyKeyPrefix: String = "ck"
  private val HostLocationPrefix: String = "host"
  private val MaxActorSegmentLength: Int = 48
  private val AsciiUpperBound: Int = 128
  private val Sha256PrefixBytes: Int = 4

  def hostLocationRef(areaId: AreaId, equipmentId: EquipmentId): CustodyLocationRef =
    CustodyLocationRef(s"$HostLocationPrefix:${areaId.value}:${equipmentId.value}")

  def areaInputLocationRef(areaId: AreaId): CustodyLocationRef =
    CustodyLocationRef(areaId.value)

  def poolLocationRef(poolId: CustodyPoolId): CustodyLocationRef =
    CustodyLocationRef(poolId.value)

  def sourceAreaOf(
      source: TransferSourceBinding,
      pools: Map[CustodyPoolId, CustodyPoolDescriptor],
      fallbackAreaId: AreaId
  ): AreaId = source match {
    case src: TransferSourceBinding.FromEquipmentHost => src.areaId
    case src: TransferSourceBinding.FromCustodyPool =>
      pools.get(src.poolId).flatMap(_.boundAreaId).getOrElse(fallbackAreaId)
  }

  /** Deterministically converts any domain identifier into a valid, collision-resistant Akka actor-name segment. */
  def sanitizeActorSegment(raw: String): String = {
    val trimmed = raw.trim
    val safeChars = trimmed.map(ch => if (isActorSafeChar(ch)) ch else '_')
    val prefixed =
      if (safeChars.isEmpty || safeChars == "." || safeChars == "..") s"n_$safeChars"
      else safeChars
    val clipped =
      if (prefixed.length > MaxActorSegmentLength) prefixed.take(MaxActorSegmentLength)
      else prefixed
    if (clipped == raw) clipped
    else s"${clipped}_${shortSha256Hex(raw)}"
  }

  private def isActorSafeChar(ch: Char): Boolean =
    (ch.toInt < AsciiUpperBound && Character.isLetterOrDigit(ch)) || ch == '-' || ch == '_' || ch == '.'

  private def shortSha256Hex(raw: String): String = {
    val digest = MessageDigest.getInstance("SHA-256").digest(raw.getBytes(UTF_8))
    digest.take(Sha256PrefixBytes).map(b => f"${b & 0xff}%02x").mkString
  }

  /** Updates per-lot physical `HistorySummary` with exact parity to `LotState.updateHistorySummary` (`C-09`/`R-18`)
    * using overflow-safe saturating counters (`R-34`).
    */
  def updateHistorySummary(
      current: HistorySummary,
      nodeId: NodeId,
      settlementClass: SettlementClass,
      itemCount: Long,
      atMillis: Long
  ): HistorySummary = {
    val safeItems = if (itemCount > 0L) itemCount else 0L
    val (category, addSucc, addFail, addUnc) = settlementClass match {
      case SettlementClass.Succeeded => (OutcomeCategory.Succeeded, safeItems, 0L, 0L)
      case SettlementClass.Failed => (OutcomeCategory.Failed, 0L, safeItems, 0L)
      case SettlementClass.Uncertain => (OutcomeCategory.Uncertain, 0L, 0L, safeItems)
    }
    val updated = current.entries.get(nodeId) match {
      case None =>
        NodeSummary(1, category, addSucc, addFail, addUnc, atMillis, atMillis)
      case Some(prev) =>
        prev.copy(
          visitCount = saturatingAddInt(prev.visitCount, 1),
          lastCategory = category,
          totalSucceeded = saturatingAddLong(prev.totalSucceeded, addSucc),
          totalFailed = saturatingAddLong(prev.totalFailed, addFail),
          totalUncertain = saturatingAddLong(prev.totalUncertain, addUnc),
          lastExitedAtMillis = atMillis
        )
    }
    HistorySummary(current.entries.updated(nodeId, updated))
  }

  private def saturatingAddInt(a: Int, b: Int): Int =
    if (a > Int.MaxValue - b) Int.MaxValue else a + b

  private def saturatingAddLong(a: Long, b: Long): Long =
    if (b <= 0L) a
    else if (a > Long.MaxValue - b) Long.MaxValue
    else a + b

  /** Derives inherited `visitedNodes` union and uniform/tightest scheduling metadata across `CustodyReBatch` sources.
    */
  def resolveReBatchInheritedMetadata[In <: BatchInputShape[_]](
      sourceBatches: Vector[ActiveBatchContext[In]],
      defaultGroupKey: GroupKey,
      defaultPriorityTier: Long
  ): (Set[NodeId], GroupKey, Long, Option[Long]) = {
    val visited = sourceBatches.foldLeft(Set.empty[NodeId])((acc, b) => acc ++ b.visitedNodes)
    val groupKey = uniformOrDefault(sourceBatches.map(_.groupKey), defaultGroupKey)
    val priorityTier = uniformOrDefault(sourceBatches.map(_.priorityTier), defaultPriorityTier)
    val deadlineOpt = sourceBatches.flatMap(_.deadlineMillis).minOption
    (visited, groupKey, priorityTier, deadlineOpt)
  }

  private def uniformOrDefault[A](values: Vector[A], defaultValue: A): A = {
    val distinct = values.distinct
    distinct.headOption match {
      case Some(single) if distinct.size == 1 => single
      case Some(_) | None => defaultValue
    }
  }

  /** Overflow-safe check verifying whether a downstream `EquipmentManager` can immediately admit a batch via direct
    * transport (`Open && Normal`, non-negative counters, and fits `maxItems`, `maxBytes`, `maxBatchItems`,
    * `maxConcurrentBatches`).
    */
  def canDirectAdmit(view: EquipmentManagerView, itemCount: Long, byteSize: Long): Boolean =
    precheckManagerAdmission(view, itemCount, byteSize) match {
      case Right(()) => true
      case Left(_) => false
    }

  def precheckManagerAdmission(view: EquipmentManagerView, itemCount: Long, byteSize: Long): Either[RejectCode, Unit] =
    for {
      _ <- precheckManagerModes(view)
      _ <- precheckManagerPositiveCounts(view, itemCount, byteSize)
      _ <- precheckManagerHeadroom(view, itemCount, byteSize)
    } yield ()

  private def precheckManagerModes(view: EquipmentManagerView): Either[RejectCode, Unit] =
    if (view.admissionMode != AreaAdmissionMode.Open)
      Left(CoreRejectCodes.harmless(CoreRejectCodes.AreaExcludedAwaitingSync))
    else if (view.maintenanceMode != AreaMaintenanceMode.Normal)
      Left(CoreRejectCodes.harmless(EquipmentManagerRejectCodes.AreaMaintenanceDraining))
    else Right(())

  private def precheckManagerPositiveCounts(
      view: EquipmentManagerView,
      itemCount: Long,
      byteSize: Long
  ): Either[RejectCode, Unit] =
    if (itemCount <= 0L || byteSize <= 0L) Left(CoreRejectCodes.harmless(CoreRejectCodes.AreaCapacityExceeded))
    else if (view.usedItems < 0L || view.usedBytes < 0L || view.queuedCount < 0 || view.inFlightCount < 0)
      Left(CoreRejectCodes.harmless(CoreRejectCodes.AreaCapacityExceeded))
    else if (itemCount > view.capacity.maxBatchItems)
      Left(CoreRejectCodes.harmless(CoreRejectCodes.AreaBatchItemLimitExceeded))
    else Right(())

  private def precheckManagerHeadroom(
      view: EquipmentManagerView,
      itemCount: Long,
      byteSize: Long
  ): Either[RejectCode, Unit] =
    if (view.usedItems > view.capacity.maxItems || itemCount > view.capacity.maxItems - view.usedItems)
      Left(CoreRejectCodes.harmless(CoreRejectCodes.AreaCapacityExceeded))
    else if (view.usedBytes > view.capacity.maxBytes || byteSize > view.capacity.maxBytes - view.usedBytes)
      Left(CoreRejectCodes.harmless(CoreRejectCodes.AreaByteCapacityExceeded))
    else if (view.queuedCount.toLong + view.inFlightCount.toLong >= view.capacity.maxConcurrentBatches.toLong)
      Left(CoreRejectCodes.harmless(CoreRejectCodes.AreaCapacityExceeded))
    else Right(())

  def validateLotTokenScope(
      token: FencingToken,
      expectedWorkOrderId: Option[WorkOrderId],
      expectedLotId: LotId
  ): Either[RejectCode, Unit] = token.scope match {
    case LotTokenScope(woId, lId, _) =>
      val woValid = expectedWorkOrderId match {
        case Some(expWo) => expWo.value.trim.nonEmpty && woId == expWo
        case None => woId.value.trim.nonEmpty
      }
      if (!woValid) Left(CoreRejectCodes.harmless(CoreRejectCodes.TokenScopeWorkOrderMismatch))
      else if (expectedLotId.value.trim.isEmpty || lId != expectedLotId)
        Left(CoreRejectCodes.harmless(CoreRejectCodes.TokenScopeLotMismatch))
      else Right(())
    case _: AreaOpsTokenScope =>
      Left(CoreRejectCodes.harmless(CoreRejectCodes.TokenScopeWorkOrderMismatch))
  }

  /** Orders candidate `CustodyPool`s for buffering/staging deterministically. */
  def selectCandidatePools(
      pools: Map[CustodyPoolId, CustodyPoolDescriptor],
      sourceAreaId: AreaId,
      preferSharedStaging: Boolean,
      excludePoolIds: Set[CustodyPoolId] = Set.empty
  ): Vector[CustodyPoolDescriptor] = {
    val all = pools.values.toVector.filterNot(p => excludePoolIds.contains(p.poolId)).sortBy(_.poolId.value)
    val areaOutputs = all.filter(p => p.zoneKind == CustodyZoneKind.AreaOutput && p.boundAreaId.contains(sourceAreaId))
    val areaStagings =
      all.filter(p => p.zoneKind == CustodyZoneKind.AreaStaging && p.boundAreaId.contains(sourceAreaId))
    val shared = all.filter(_.zoneKind == CustodyZoneKind.SharedStaging)
    if (preferSharedStaging) shared ++ areaStagings ++ areaOutputs
    else areaOutputs ++ areaStagings ++ shared
  }

  /** Finds the first vacant `(CustodySlotId, CustodyPartitionId)` with overflow-safe dual-cap headroom on an `Active`
    * `CustodyPoolView`.
    */
  def selectVacantSlotAndPartition(
      descriptor: CustodyPoolDescriptor,
      view: CustodyPoolView,
      itemCount: Long,
      excludeSlotIds: Set[CustodySlotId] = Set.empty
  ): Option[(CustodySlotId, CustodyPartitionId)] =
    if (!isPoolViewEligible(descriptor, view, itemCount)) {
      None
    } else {
      for {
        slot <- findVacantSlot(descriptor, view, excludeSlotIds)
        part <- findHeadroomPartition(descriptor, view, itemCount)
      } yield (slot, part)
    }

  private def isPoolViewEligible(
      descriptor: CustodyPoolDescriptor,
      view: CustodyPoolView,
      itemCount: Long
  ): Boolean =
    descriptor.poolId.value.trim.nonEmpty &&
      descriptor.poolId == view.poolId &&
      view.poolPhase == CustodyPoolPhaseNames.Active &&
      itemCount > 0L &&
      hasGlobalHeadroom(view, itemCount)

  private def findVacantSlot(
      descriptor: CustodyPoolDescriptor,
      view: CustodyPoolView,
      excludeSlotIds: Set[CustodySlotId]
  ): Option[CustodySlotId] =
    descriptor.slotIds.find { s =>
      s.value.trim.nonEmpty && !excludeSlotIds.contains(s) && view.slotStateOf(s) == CustodySlotStateNames.Vacant
    }

  private def findHeadroomPartition(
      descriptor: CustodyPoolDescriptor,
      view: CustodyPoolView,
      itemCount: Long
  ): Option[CustodyPartitionId] =
    descriptor.partitionIds.find { pId =>
      pId.value.trim.nonEmpty && (view.partitions.get(pId) match {
        case Some(part) => hasPartitionHeadroom(part, itemCount)
        case None => false
      })
    }

  private def hasGlobalHeadroom(view: CustodyPoolView, itemCount: Long): Boolean =
    hasDualCapHeadroom(
      maxSlots = view.maxBatchSlots,
      maxItems = view.maxTotalItems,
      occupiedSlots = view.occupiedSlots,
      reservedSlots = view.reservedSlots,
      occupiedItems = view.occupiedItems,
      reservedItems = view.reservedItems,
      itemCount = itemCount
    )

  private def hasPartitionHeadroom(part: CustodyPartitionSnapshot, itemCount: Long): Boolean =
    hasDualCapHeadroom(
      maxSlots = part.maxBatchSlots,
      maxItems = part.maxTotalItems,
      occupiedSlots = part.occupiedSlots,
      reservedSlots = part.reservedSlots,
      occupiedItems = part.occupiedItems,
      reservedItems = part.reservedItems,
      itemCount = itemCount
    )

  private def hasDualCapHeadroom(
      maxSlots: Long,
      maxItems: Long,
      occupiedSlots: Long,
      reservedSlots: Long,
      occupiedItems: Long,
      reservedItems: Long,
      itemCount: Long
  ): Boolean =
    hasNonNegativeDualCounters(maxSlots, maxItems, occupiedSlots, reservedSlots, occupiedItems, reservedItems) &&
      fitsDualCap(maxSlots, occupiedSlots, reservedSlots, 1L) &&
      fitsDualCap(maxItems, occupiedItems, reservedItems, itemCount)

  private def hasNonNegativeDualCounters(
      maxSlots: Long,
      maxItems: Long,
      occupiedSlots: Long,
      reservedSlots: Long,
      occupiedItems: Long,
      reservedItems: Long
  ): Boolean =
    maxSlots > 0L && maxItems > 0L &&
      occupiedSlots >= 0L && reservedSlots >= 0L &&
      occupiedItems >= 0L && reservedItems >= 0L

  private def fitsDualCap(maxCap: Long, occupied: Long, reserved: Long, delta: Long): Boolean =
    reserved <= maxCap && occupied <= maxCap - reserved && delta <= maxCap - occupied - reserved

  /** Ranks eligible staged custody entries (`BufferedForArea`) targeting `areaId` using the single-source
    * `BatchDispatchComparator` (`DEC-W2B4-PURE-DISPATCH-COMPARATOR`).
    */
  def rankStagedEntriesForArea[In <: BatchInputShape[_]](
      staged: Vector[StagedCustodyEntry[In]],
      areaId: AreaId,
      preferredGroupKey: Option[GroupKey],
      nowMillis: Long
  ): Either[RejectCode, Vector[StagedCustodyEntry[In]]] =
    if (areaId.value.trim.isEmpty) {
      Left(CoreRejectCodes.harmless(CustodyDeliveryRejectCodes.UnknownArea))
    } else if (nowMillis < 0L) {
      Left(CoreRejectCodes.harmless(CustodyPoolRejectCodes.ComparatorInvalidTimestamp))
    } else {
      val eligible = staged.filter(e => e.targetAreaId == areaId && e.isReadyForAreaPull)
      if (eligible.isEmpty) Right(Vector.empty)
      else rankNonEmptyEligibleEntries(eligible, preferredGroupKey, nowMillis)
    }

  private def rankNonEmptyEligibleEntries[In <: BatchInputShape[_]](
      eligible: Vector[StagedCustodyEntry[In]],
      preferredGroupKey: Option[GroupKey],
      nowMillis: Long
  ): Either[RejectCode, Vector[StagedCustodyEntry[In]]] = {
    val byBatchId = eligible.map(e => e.batch.processBatchId -> e).toMap
    if (byBatchId.size != eligible.size) {
      Left(CoreRejectCodes.harmless(CustodyPoolRejectCodes.DuplicateLocation))
    } else {
      val candidates = eligible.map { e =>
        val affinity = preferredGroupKey match {
          case Some(g) => e.batch.groupKey == g
          case None => false
        }
        BatchDispatchCandidate(
          processBatchId = e.batch.processBatchId,
          itemCount = e.batch.input.manifest.itemCount,
          priorityTier = e.batch.priorityTier,
          deadlineMillis = e.batch.deadlineMillis,
          contextAffinity = affinity,
          registeredAtMillis = e.stagedAtMillis
        )
      }
      BatchDispatchComparator.sortCandidates(candidates, nowMillis).map { ordered =>
        ordered.flatMap(c => byBatchId.get(c.processBatchId))
      }
    }
  }

  /** Overflow-safe sum of `ReBatchSourceSpec` conservation totals checked before any lock/lineage/consume mutation. */
  def validateReBatchSourceTotals(
      sources: Vector[ReBatchSourceSpec],
      expectedItemsTotal: Long,
      expectedAmountMinorTotal: Long
  ): Either[RejectCode, Unit] =
    validateReBatchMemberTotals(
      sources.map(s => (s.itemCount, s.amountMinor)),
      expectedItemsTotal,
      expectedAmountMinorTotal
    )

  /** Overflow-safe sum of `ReBatchTargetSpec` conservation totals checked before destructive source consumption. */
  def validateReBatchTargetTotals(
      targets: Vector[ReBatchTargetSpec],
      expectedItemsTotal: Long,
      expectedAmountMinorTotal: Long
  ): Either[RejectCode, Unit] =
    validateReBatchMemberTotals(
      targets.map(t => (t.itemCount, t.amountMinor)),
      expectedItemsTotal,
      expectedAmountMinorTotal
    )

  private def validateReBatchMemberTotals(
      members: Vector[(Long, Long)],
      expectedItemsTotal: Long,
      expectedAmountMinorTotal: Long
  ): Either[RejectCode, Unit] =
    if (expectedItemsTotal <= 0L)
      Left(CoreRejectCodes.harmless(CustodyReBatchRejectCodes.EmptyProcessBatch))
    else if (expectedAmountMinorTotal < 0L)
      Left(CoreRejectCodes.harmless(CustodyReBatchRejectCodes.NegativeAmount))
    else {
      sumReBatchMemberTotals(members).flatMap { case (itemsSum, amtSum) =>
        if (itemsSum != expectedItemsTotal)
          Left(CoreRejectCodes.harmless(CustodyReBatchRejectCodes.ItemConservationMismatch))
        else if (amtSum != expectedAmountMinorTotal)
          Left(CoreRejectCodes.harmless(CustodyReBatchRejectCodes.AmountConservationMismatch))
        else Right(())
      }
    }

  private def sumReBatchMemberTotals(members: Vector[(Long, Long)]): Either[RejectCode, (Long, Long)] =
    members.foldLeft[Either[RejectCode, (Long, Long)]](Right((0L, 0L))) { case (accEither, (items, amt)) =>
      accEither.flatMap { case (accItems, accAmt) =>
        if (items <= 0L)
          Left(CoreRejectCodes.harmless(CustodyReBatchRejectCodes.EmptyProcessBatch))
        else if (amt < 0L)
          Left(CoreRejectCodes.harmless(CustodyReBatchRejectCodes.NegativeAmount))
        else if (items > Long.MaxValue - accItems)
          Left(CoreRejectCodes.harmless(CustodyReBatchRejectCodes.ItemConservationMismatch))
        else if (amt > Long.MaxValue - accAmt)
          Left(CoreRejectCodes.harmless(CustodyReBatchRejectCodes.AmountConservationMismatch))
        else Right((accItems + items, accAmt + amt))
      }
    }

  /** Builds a `WorkOrderCommand.UpdateConwipCommand` matching terminal settlement semantics (`Succeeded` / `Failed` /
    * `Uncertain`), releasing `releasedByteSize` on terminal completion/failure (`REQ-1.2`, `R-14`).
    */
  def buildTerminalConwipUpdate(
      settlementClass: SettlementClass,
      itemCount: Long,
      amountMinor: Long,
      countsTowardConservation: Boolean,
      replyTo: akka.actor.typed.ActorRef[
        Either[RejectCode, net.imadz.monarch.persistence.workorder.WorkOrderMutationReply]
      ],
      releasedByteSize: Long = 0L
  ): WorkOrderCommand.UpdateConwipCommand = settlementClass match {
    case SettlementClass.Succeeded =>
      WorkOrderCommand.UpdateConwipCommand(
        countsTowardConservation = countsTowardConservation,
        deltaInFlightItems = -itemCount,
        deltaUncertainHeldItems = 0L,
        deltaPendingBreakpointItems = 0L,
        deltaCompletedItems = itemCount,
        deltaFailedItems = 0L,
        deltaActiveWipBytes = -releasedByteSize,
        deltaInFlightAmountMinor = -amountMinor,
        deltaCompletedAmountMinor = amountMinor,
        replyTo = replyTo
      )
    case SettlementClass.Failed =>
      WorkOrderCommand.UpdateConwipCommand(
        countsTowardConservation = countsTowardConservation,
        deltaInFlightItems = -itemCount,
        deltaUncertainHeldItems = 0L,
        deltaPendingBreakpointItems = 0L,
        deltaCompletedItems = 0L,
        deltaFailedItems = itemCount,
        deltaActiveWipBytes = -releasedByteSize,
        deltaInFlightAmountMinor = -amountMinor,
        deltaFailedAmountMinor = amountMinor,
        replyTo = replyTo
      )
    case SettlementClass.Uncertain =>
      WorkOrderCommand.UpdateConwipCommand(
        countsTowardConservation = countsTowardConservation,
        deltaInFlightItems = -itemCount,
        deltaUncertainHeldItems = itemCount,
        deltaPendingBreakpointItems = 0L,
        deltaCompletedItems = 0L,
        deltaFailedItems = 0L,
        deltaActiveWipBytes = 0L,
        deltaInFlightAmountMinor = -amountMinor,
        deltaUncertainHeldAmountMinor = amountMinor,
        replyTo = replyTo
      )
  }

  def buildBreakpointParkConwipUpdate(
      itemCount: Long,
      amountMinor: Long,
      countsTowardConservation: Boolean,
      replyTo: akka.actor.typed.ActorRef[
        Either[RejectCode, net.imadz.monarch.persistence.workorder.WorkOrderMutationReply]
      ]
  ): WorkOrderCommand.UpdateConwipCommand =
    WorkOrderCommand.UpdateConwipCommand(
      countsTowardConservation = countsTowardConservation,
      deltaInFlightItems = -itemCount,
      deltaUncertainHeldItems = 0L,
      deltaPendingBreakpointItems = itemCount,
      deltaCompletedItems = 0L,
      deltaFailedItems = 0L,
      deltaInFlightAmountMinor = -amountMinor,
      deltaPendingBreakpointAmountMinor = amountMinor,
      replyTo = replyTo
    )

  def buildBreakpointReleaseConwipUpdate(
      itemCount: Long,
      amountMinor: Long,
      countsTowardConservation: Boolean,
      replyTo: akka.actor.typed.ActorRef[
        Either[RejectCode, net.imadz.monarch.persistence.workorder.WorkOrderMutationReply]
      ]
  ): WorkOrderCommand.UpdateConwipCommand =
    WorkOrderCommand.UpdateConwipCommand(
      countsTowardConservation = countsTowardConservation,
      deltaInFlightItems = itemCount,
      deltaUncertainHeldItems = 0L,
      deltaPendingBreakpointItems = -itemCount,
      deltaCompletedItems = 0L,
      deltaFailedItems = 0L,
      deltaInFlightAmountMinor = amountMinor,
      deltaPendingBreakpointAmountMinor = -amountMinor,
      replyTo = replyTo
    )

  def nextTransferId(processBatchId: ProcessBatchId, seq: Long): TransferId =
    TransferId(s"$TransferPrefix-${processBatchId.value}-${math.max(DefaultSeqFloor, seq)}")

  def nextReservationId(poolId: CustodyPoolId, processBatchId: ProcessBatchId, seq: Long): CustodyReservationId =
    CustodyReservationId(
      s"$ReservationPrefix-${poolId.value}-${processBatchId.value}-${math.max(DefaultSeqFloor, seq)}"
    )

  def directReservationId(areaId: AreaId, processBatchId: ProcessBatchId, seq: Long): CustodyReservationId =
    CustodyReservationId(
      s"$DirectReservationPrefix-${areaId.value}-${processBatchId.value}-${math.max(DefaultSeqFloor, seq)}"
    )

  def nextEntryId(poolId: CustodyPoolId, processBatchId: ProcessBatchId, seq: Long): CustodyEntryId =
    CustodyEntryId(s"$EntryPrefix-${poolId.value}-${processBatchId.value}-${math.max(DefaultSeqFloor, seq)}")

  def nextCustodyKey(processBatchId: ProcessBatchId, seq: Long): CustodyKey =
    CustodyKey(s"$CustodyKeyPrefix-${processBatchId.value}-${math.max(DefaultSeqFloor, seq)}")
}

package net.imadz.monarch.persistence.readside

import net.imadz.monarch.domain._
import net.imadz.monarch.persistence.custody.{CustodyReBatchPhaseNames, DeliveryTransferStageNames}

/** Pure spatial conservation derivation & real-time structural I-11 checks extracted from
  * `SpatialConservationValidator` (`R-21`, `R-34` overflow-safe arithmetic, `CCN <= 10`, `<= 600` LOC).
  */
private[readside] object SpatialConservationHelper {

  def findStructuralBreach(state: ReadSideProjectionState): Option[InvariantValidator.BreachDetail] =
    SpatialPoolStructuralChecks
      .checkAllPoolsStructural(state)
      .orElse(checkAllTransfersStructural(state))
      .orElse(checkAllReBatchesStructural(state))
      .orElse(checkDuplicateLocations(state))
      .orElse(checkSpatialTotalsOverflow(state))
      .orElse(checkSpatialOverAccounting(state))

  def isHaltedOrHasI11Violation(state: ReadSideProjectionState): Boolean = {
    val lifecycleHalted = state.lifecycle match {
      case ProjectionLifecycle.Halted(_) | ProjectionLifecycle.Rebuilding(Some(_), _, _) => true
      case ProjectionLifecycle.Running | ProjectionLifecycle.Rebuilding(None, _, _) => false
    }
    lifecycleHalted || state.violations.exists(_.invariantCode == ReadSideConstants.InvariantI11)
  }

  def deriveWitnessFromState(state: ReadSideProjectionState): SpatialConservationWitness = {
    val totals = computeSummaryTotalsOpt(state).getOrElse(SpatialConservationSummary.Empty)
    val sideBranches = sideBranchBatchIds(state)
    val locCounts = computeLocationCountsByBatch(state)
    val activeConservedBatches = collectConservedActiveBatches(state, sideBranches)
    val activeLocCount = deriveLocationCountIndicator(activeConservedBatches, locCounts)
    val srcReleasedOk = state.deliveryTransfers.values
      .filter(_.custodyStage == DeliveryTransferStageNames.InTransit)
      .forall(x => !isSourceSlotStillOccupied(state, x))
    val orderedPools = state.custodyPools.values.toVector.sortBy(_.poolId.value)
    val firstPoolOpt = orderedPools.headOption
    val firstPartOpt = firstPoolOpt.flatMap(_.partitions.headOption)
    val pMaxSlots = firstPoolOpt.map(_.maxBatchSlots).getOrElse(1L)
    val pMaxItems = firstPoolOpt.map(_.maxTotalItems).getOrElse(1L)
    val (firstPoolOccItems, firstPoolOccAmt) =
      firstPoolOpt.flatMap(conservedPoolOccupied(_, sideBranches)).getOrElse((0L, 0L))
    val (firstPartOccItems, firstPartOccAmt) = (firstPoolOpt, firstPartOpt) match {
      case (Some(pool), Some(part)) => conservedPartitionOccupied(pool, part, sideBranches).getOrElse((0L, 0L))
      case (None, _) | (_, None) => (0L, 0L)
    }
    val allPoolsConservedPairs = orderedPools.flatMap(conservedPoolOccupied(_, sideBranches))
    val (allPoolsOccItems, allPoolsOccAmt) = safeSumPairs(allPoolsConservedPairs).getOrElse((-1L, -1L))
    SpatialConservationWitness(
      spatialEquipmentQueuedItems = totals.equipmentQueuedItems,
      spatialEquipmentActiveItems = totals.equipmentActiveItems,
      spatialCustodyPoolItems = totals.custodyPoolItems,
      spatialInTransitItems = totals.inTransitItems,
      spatialEquipmentQueuedAmountMinor = totals.equipmentQueuedAmountMinor,
      spatialEquipmentActiveAmountMinor = totals.equipmentActiveAmountMinor,
      spatialCustodyPoolAmountMinor = totals.custodyPoolAmountMinor,
      spatialInTransitAmountMinor = totals.inTransitAmountMinor,
      activeBatchLocationCount = activeLocCount,
      poolMaxBatchSlots = pMaxSlots,
      poolMaxTotalItems = pMaxItems,
      poolOccupiedSlots = firstPoolOpt.map(_.occupiedSlots).getOrElse(0L),
      poolReservedSlots = firstPoolOpt.map(_.reservedSlots).getOrElse(0L),
      poolOccupiedItems = firstPoolOccItems,
      poolReservedItems = firstPoolOpt.map(_.reservedItems).getOrElse(0L),
      poolOccupiedAmountMinor = firstPoolOccAmt,
      poolReservedAmountMinor = firstPoolOpt.map(_.reservedAmountMinor).getOrElse(0L),
      allPoolsOccupiedItems = allPoolsOccItems,
      allPoolsOccupiedAmountMinor = allPoolsOccAmt,
      poolPartitionMaxBatchSlots = firstPartOpt.map(_.maxBatchSlots).getOrElse(pMaxSlots),
      poolPartitionMaxTotalItems = firstPartOpt.map(_.maxTotalItems).getOrElse(pMaxItems),
      poolPartitionOccupiedSlots = firstPartOpt.map(_.occupiedSlots).getOrElse(0L),
      poolPartitionReservedSlots = firstPartOpt.map(_.reservedSlots).getOrElse(0L),
      poolPartitionOccupiedItems = firstPartOccItems,
      poolPartitionReservedItems = firstPartOpt.map(_.reservedItems).getOrElse(0L),
      poolPartitionOccupiedAmountMinor = firstPartOccAmt,
      poolPartitionReservedAmountMinor = firstPartOpt.map(_.reservedAmountMinor).getOrElse(0L),
      inTransitTransferItems = totals.inTransitItems,
      inTransitTransferAmountMinor = totals.inTransitAmountMinor,
      sourceSlotReleasedForInTransit = srcReleasedOk,
      sideBranchExcludedFromSpatial = true
    )
  }

  private def conservedPoolOccupied(
      pool: CustodyPoolView,
      sideBranches: Set[ProcessBatchId]
  ): Option[(Long, Long)] = {
    val entries = pool.entries.filter(e => e.holdsMaterial && !sideBranches.contains(e.processBatchId))
    safeSumPairs(entries.map(e => (e.itemCount, e.amountMinor)))
  }

  private def conservedPartitionOccupied(
      pool: CustodyPoolView,
      part: CustodyPartitionRow,
      sideBranches: Set[ProcessBatchId]
  ): Option[(Long, Long)] = {
    val entries = pool.entries.filter(e =>
      e.partitionId == part.partitionId && e.holdsMaterial && !sideBranches.contains(e.processBatchId)
    )
    safeSumPairs(entries.map(e => (e.itemCount, e.amountMinor)))
  }

  private def checkAllTransfersStructural(state: ReadSideProjectionState): Option[InvariantValidator.BreachDetail] =
    state.deliveryTransfers.values.toVector
      .sortBy(_.transferId.value)
      .iterator
      .flatMap { xfer =>
        if (xfer.itemCount <= 0L || xfer.amountMinor < 0L) {
          Some(
            i11Breach(
              AggregateKind.DeliveryTransferName,
              xfer.transferId.value,
              ReadSideMessages.FormulaI11NonNegativeSpatial,
              s"""{"itemCount":${xfer.itemCount},"amountMinor":${xfer.amountMinor}}"""
            )
          )
        } else if (
          xfer.custodyStage == DeliveryTransferStageNames.InTransit &&
          isSourceSlotStillOccupied(state, xfer)
        ) {
          Some(
            i11Breach(
              AggregateKind.DeliveryTransferName,
              xfer.transferId.value,
              ReadSideMessages.FormulaI11InTransitParity,
              s"""{"transferId":${ReadSideJsonCodecs.jsonEscape(
                  xfer.transferId.value
                )},"processBatchId":${ReadSideJsonCodecs
                  .jsonEscape(xfer.processBatchId.value)},"sourceSlotReleasedForInTransit":false}"""
            )
          )
        } else None
      }
      .nextOption()

  private def checkAllReBatchesStructural(state: ReadSideProjectionState): Option[InvariantValidator.BreachDetail] =
    state.custodyReBatches.values.toVector
      .sortBy(_.reBatchId.value)
      .iterator
      .flatMap { rb =>
        val negOrZero =
          rb.sourceItemsTotal <= 0L || rb.sourceAmountMinorTotal < 0L ||
            rb.targetItemsTotal < 0L || rb.targetAmountMinorTotal < 0L
        val completedMismatch =
          rb.reBatchPhase == CustodyReBatchPhaseNames.Completed &&
            (rb.targetItemsTotal != rb.sourceItemsTotal || rb.targetAmountMinorTotal != rb.sourceAmountMinorTotal)
        if (negOrZero || completedMismatch) {
          Some(
            i11Breach(
              AggregateKind.CustodyReBatchName,
              rb.reBatchId.value,
              ReadSideMessages.FormulaI11ReBatchConservation,
              s"""{"phase":${ReadSideJsonCodecs.jsonEscape(
                  rb.reBatchPhase
                )},"sourceItems":${rb.sourceItemsTotal},"targetItems":${rb.targetItemsTotal},"sourceAmount":${rb.sourceAmountMinorTotal},"targetAmount":${rb.targetAmountMinorTotal}}"""
            )
          )
        } else None
      }
      .nextOption()

  private def checkDuplicateLocations(state: ReadSideProjectionState): Option[InvariantValidator.BreachDetail] = {
    val counts = computeLocationCountsByBatch(state)
    counts.toVector
      .sortBy(_._1.value)
      .find(_._2 > 1L)
      .map { case (pbId, count) =>
        i11Breach(
          AggregateKind.CustodyPoolName,
          pbId.value,
          ReadSideMessages.FormulaI11LocationUnique,
          s"""{"processBatchId":${ReadSideJsonCodecs.jsonEscape(pbId.value)},"activeBatchLocationCount":$count}"""
        )
      }
  }

  private def checkSpatialTotalsOverflow(state: ReadSideProjectionState): Option[InvariantValidator.BreachDetail] =
    computeSummaryTotalsOpt(state) match {
      case Some(s) if s.totalSpatialItemsOpt.isDefined && s.totalSpatialAmountMinorOpt.isDefined => None
      case Some(_) | None =>
        Some(
          i11Breach(
            AggregateKind.WorkOrderName,
            ReadSideMessages.AggregateSpatialLabel,
            ReadSideMessages.FormulaI11WipParity,
            """{"spatialOverflow":true}"""
          )
        )
    }

  private def checkSpatialOverAccounting(state: ReadSideProjectionState): Option[InvariantValidator.BreachDetail] =
    if (state.workOrders.isEmpty || (state.custodyPools.isEmpty && state.deliveryTransfers.isEmpty)) None
    else {
      val summaryOpt = computeSummaryTotalsOpt(state)
      val spatialItemsOpt = summaryOpt.flatMap(_.totalSpatialItemsOpt)
      val spatialAmtOpt = summaryOpt.flatMap(_.totalSpatialAmountMinorOpt)
      val woItemsOpt = safeSumWorkOrderWipItems(state)
      val woAmtOpt = safeSumWorkOrderWipAmount(state)
      val itemsOver = (spatialItemsOpt, woItemsOpt) match {
        case (Some(sp), Some(wo)) => sp > wo
        case (None, _) | (_, None) => true
      }
      val amtOver = (spatialAmtOpt, woAmtOpt) match {
        case (Some(sp), Some(wo)) => sp > wo
        case (None, _) | (_, None) => true
      }
      if (itemsOver || amtOver) {
        Some(
          i11Breach(
            AggregateKind.WorkOrderName,
            ReadSideMessages.AggregateSpatialLabel,
            ReadSideMessages.FormulaI11WipParity,
            s"""{"spatialItems":${spatialItemsOpt.getOrElse(-1L)},"woActiveWipItems":${woItemsOpt.getOrElse(
                -1L
              )},"spatialAmountMinor":${spatialAmtOpt.getOrElse(-1L)},"woActiveWipAmountMinor":${woAmtOpt.getOrElse(
                -1L
              )}}"""
          )
        )
      } else None
    }

  def computeSummaryTotalsOpt(state: ReadSideProjectionState): Option[SpatialConservationSummary] = {
    val sideBranches = sideBranchBatchIds(state)
    for {
      (eqQueuedItems, eqQueuedAmt) <- sumEquipmentQueued(state, sideBranches)
      (eqActiveItems, eqActiveAmt) <- sumEquipmentActive(state, sideBranches)
      (poolItems, poolAmt) <- sumCustodyPools(state, sideBranches)
      (inTransitItems, inTransitAmt) <- sumInTransitTransfers(state, sideBranches)
    } yield SpatialConservationSummary(
      equipmentQueuedItems = eqQueuedItems,
      equipmentActiveItems = eqActiveItems,
      custodyPoolItems = poolItems,
      inTransitItems = inTransitItems,
      equipmentQueuedAmountMinor = eqQueuedAmt,
      equipmentActiveAmountMinor = eqActiveAmt,
      custodyPoolAmountMinor = poolAmt,
      inTransitAmountMinor = inTransitAmt,
      i11Status = ReadSideApiConstants.InvariantStatusPass
    )
  }

  private def collectConservedActiveBatches(
      state: ReadSideProjectionState,
      sideBranches: Set[ProcessBatchId]
  ): Set[ProcessBatchId] = {
    val fromLots =
      state.lots.values.flatMap(_.activeProcessBatches).filter(_.countsTowardConservation).map(_.processBatchId)
    val fromLocations = computeLocationCountsByBatch(state).keySet -- sideBranches
    fromLots.toSet ++ fromLocations
  }

  private def deriveLocationCountIndicator(
      activeBatches: Set[ProcessBatchId],
      locCounts: Map[ProcessBatchId, Long]
  ): Long =
    if (activeBatches.isEmpty) 1L
    else {
      val counts = activeBatches.toVector.map(id => locCounts.getOrElse(id, 0L))
      if (counts.exists(_ > 1L)) counts.foldLeft(1L)(math.max)
      else if (counts.exists(_ < 1L)) 0L
      else 1L
    }

  private def computeLocationCountsByBatch(state: ReadSideProjectionState): Map[ProcessBatchId, Long] = {
    val queuedIds = state.areas.values.toVector.flatMap(_.queuedBatches.map(_.processBatchId))
    val activeEqIds = collectEquipmentActiveBatchIds(state)
    val poolIds = state.custodyPools.values.toVector.flatMap(_.entries.filter(_.holdsMaterial).map(_.processBatchId))
    val xferIds = activeCustodyTransfers(state).map(_.processBatchId)
    (queuedIds ++ activeEqIds ++ poolIds ++ xferIds).groupBy(identity).map { case (k, v) => k -> v.size.toLong }
  }

  private def collectEquipmentActiveBatchIds(state: ReadSideProjectionState): Vector[ProcessBatchId] =
    state.invariantWitness.activeAreaBatches.toVector.flatMap { case (areaId, batchMap) =>
      val departedEabs = physicallyDepartedEabs(state, areaId)
      batchMap.toVector.flatMap { case (eabId, witness) =>
        if (departedEabs.contains(eabId)) Vector.empty else witness.processBatchIds
      }
    }

  private def physicallyDepartedEabs(state: ReadSideProjectionState, areaId: AreaId): Set[EquipmentAreaBatchId] = {
    val postCond = state.areas.get(areaId) match {
      case None => Set.empty[EquipmentAreaBatchId]
      case Some(area) =>
        area.units
          .filter(_.occupancyPhase == ReadSideConstants.OccPostConditioning)
          .flatMap(_.activeAreaBatchId)
          .toSet
    }
    postCond ++ state.invariantWitness.departedAreaBatches.getOrElse(areaId, Set.empty)
  }

  private def activeCustodyTransfers(state: ReadSideProjectionState): Vector[DeliveryTransferView] =
    state.deliveryTransfers.values.toVector.filter { xfer =>
      xfer.custodyStage == DeliveryTransferStageNames.InTransit ||
      (xfer.custodyStage == DeliveryTransferStageNames.Depositing && !isDepositedForTransfer(state, xfer))
    }

  private def isDepositedForTransfer(state: ReadSideProjectionState, xfer: DeliveryTransferView): Boolean = {
    val destNorm = xfer.destLocation.value.trim
    val inPool = xfer.reservationId.exists { resId =>
      state.custodyPools.values.exists { pool =>
        pool.poolId.value == destNorm && pool.entries.exists(matchesPoolDeposit(_, resId, xfer))
      }
    }
    val inDestArea = state.areas.values.exists { area =>
      area.areaId.value == destNorm &&
      (area.queuedBatches.exists(matchesQueuedDeposit(_, xfer)) || isActiveInArea(state, area.areaId, xfer))
    }
    inPool || inDestArea
  }

  private def matchesPoolDeposit(
      e: CustodyEntryRow,
      resId: net.imadz.monarch.persistence.custody.CustodyReservationId,
      xfer: DeliveryTransferView
  ): Boolean =
    e.holdsMaterial && e.reservationId == resId && e.processBatchId == xfer.processBatchId &&
      e.workOrderId == xfer.workOrderId && e.lotId == xfer.lotId &&
      e.itemCount == xfer.itemCount && e.amountMinor == xfer.amountMinor

  private def matchesQueuedDeposit(q: AreaQueuedBatchRow, xfer: DeliveryTransferView): Boolean =
    q.processBatchId == xfer.processBatchId && q.workOrderId == xfer.workOrderId && q.lotId == xfer.lotId &&
      q.itemCount == xfer.itemCount && q.amountMinor == xfer.amountMinor

  private def isActiveInArea(state: ReadSideProjectionState, areaId: AreaId, xfer: DeliveryTransferView): Boolean = {
    val departedEabs = physicallyDepartedEabs(state, areaId)
    state.invariantWitness.activeAreaBatches.get(areaId).exists { batchMap =>
      batchMap.exists { case (eabId, witness) =>
        !departedEabs.contains(eabId) && matchesActiveWitnessDeposit(witness, xfer)
      }
    }
  }

  private def matchesActiveWitnessDeposit(witness: ActiveAreaBatchWitness, xfer: DeliveryTransferView): Boolean =
    witness.batchMembers.exists { m =>
      m.processBatchId == xfer.processBatchId && m.itemCount == xfer.itemCount &&
      m.amountMinor == xfer.amountMinor &&
      m.workOrderId.contains(xfer.workOrderId) && m.lotId.contains(xfer.lotId)
    }

  private def isSourceSlotStillOccupied(state: ReadSideProjectionState, xfer: DeliveryTransferView): Boolean = {
    val inActiveEq = collectEquipmentActiveBatchIds(state).contains(xfer.processBatchId)
    val inQueuedEq = state.areas.values.exists(_.queuedBatches.exists(_.processBatchId == xfer.processBatchId))
    val inAnyPool = state.custodyPools.values.exists { pool =>
      pool.entries.exists(e => e.holdsMaterial && e.processBatchId == xfer.processBatchId)
    }
    inActiveEq || inQueuedEq || inAnyPool
  }

  private def sideBranchBatchIds(state: ReadSideProjectionState): Set[ProcessBatchId] =
    state.lots.values.flatMap(_.activeProcessBatches).filterNot(_.countsTowardConservation).map(_.processBatchId).toSet

  private def sumEquipmentQueued(
      state: ReadSideProjectionState,
      sideBranches: Set[ProcessBatchId]
  ): Option[(Long, Long)] = {
    val rows =
      state.areas.values.toVector.flatMap(_.queuedBatches).filterNot(q => sideBranches.contains(q.processBatchId))
    safeSumPairs(rows.map(r => (r.itemCount, r.amountMinor)))
  }

  private def sumEquipmentActive(
      state: ReadSideProjectionState,
      sideBranches: Set[ProcessBatchId]
  ): Option[(Long, Long)] = {
    val pairs = state.invariantWitness.activeAreaBatches.toVector.flatMap { case (areaId, batchMap) =>
      val departedEabs = physicallyDepartedEabs(state, areaId)
      batchMap.toVector.flatMap { case (eabId, w) =>
        if (departedEabs.contains(eabId)) Vector.empty
        else if (w.batchMembers.nonEmpty)
          w.batchMembers.filterNot(m => sideBranches.contains(m.processBatchId)).map(m => (m.itemCount, m.amountMinor))
        else if (!(w.processBatchIds.nonEmpty && w.processBatchIds.forall(sideBranches.contains)))
          Vector((w.itemCount, w.amountMinor))
        else Vector.empty
      }
    }
    safeSumPairs(pairs)
  }

  private def sumCustodyPools(
      state: ReadSideProjectionState,
      sideBranches: Set[ProcessBatchId]
  ): Option[(Long, Long)] = {
    val entries = state.custodyPools.values.toVector
      .flatMap(_.entries)
      .filter(e => e.holdsMaterial && !sideBranches.contains(e.processBatchId))
    safeSumPairs(entries.map(e => (e.itemCount, e.amountMinor)))
  }

  private def sumInTransitTransfers(
      state: ReadSideProjectionState,
      sideBranches: Set[ProcessBatchId]
  ): Option[(Long, Long)] = {
    val active = activeCustodyTransfers(state).filterNot(x => sideBranches.contains(x.processBatchId))
    safeSumPairs(active.map(x => (x.itemCount, x.amountMinor)))
  }

  def i11Breach(
      aggregateType: String,
      aggregateId: String,
      expectedFormula: String,
      actualValuesJson: String
  ): InvariantValidator.BreachDetail =
    InvariantValidator.BreachDetail(
      invariantCode = ReadSideConstants.InvariantI11,
      aggregateType = aggregateType,
      aggregateId = aggregateId,
      expectedFormula = expectedFormula,
      actualValuesJson = actualValuesJson
    )

  def withinCap(occ: Long, res: Long, max: Long): Boolean =
    max >= 1L && res >= 0L && occ >= 0L && res <= max && occ <= max - res

  def nonNeg6(a: Long, b: Long, c: Long, d: Long, e: Long, f: Long): Boolean =
    a >= 0L && b >= 0L && c >= 0L && d >= 0L && e >= 0L && f >= 0L

  def safeAdd(a: Long, b: Long): Option[Long] =
    try Some(Math.addExact(a, b))
    catch { case _: ArithmeticException => None }

  def safeSumLongs(values: Iterable[Long]): Option[Long] =
    values.foldLeft[Option[Long]](Some(0L)) { (accOpt, v) =>
      accOpt.flatMap(acc => safeAdd(acc, v))
    }

  private def safeSumPairs(pairs: Iterable[(Long, Long)]): Option[(Long, Long)] =
    pairs.foldLeft[Option[(Long, Long)]](Some((0L, 0L))) { (accOpt, pair) =>
      for {
        (accItems, accAmt) <- accOpt
        nextItems <- safeAdd(accItems, pair._1)
        nextAmt <- safeAdd(accAmt, pair._2)
      } yield (nextItems, nextAmt)
    }

  def safeSum4(a: Long, b: Long, c: Long, d: Long): Option[Long] =
    for {
      s1 <- safeAdd(a, b)
      s2 <- safeAdd(s1, c)
      s3 <- safeAdd(s2, d)
    } yield s3

  def safeSumWorkOrderWipItems(state: ReadSideProjectionState): Option[Long] =
    state.workOrders.values.foldLeft[Option[Long]](Some(0L)) { (accOpt, wo) =>
      for {
        acc <- accOpt
        s1 <- safeAdd(wo.inFlightItems, wo.uncertainHeldItems)
        s2 <- safeAdd(s1, wo.pendingBreakpointItems)
        next <- safeAdd(acc, s2)
      } yield next
    }

  def safeSumWorkOrderWipAmount(state: ReadSideProjectionState): Option[Long] =
    state.workOrders.values.foldLeft[Option[Long]](Some(0L)) { (accOpt, wo) =>
      for {
        acc <- accOpt
        s1 <- safeAdd(wo.inFlightAmountMinor, wo.uncertainHeldAmountMinor)
        s2 <- safeAdd(s1, wo.pendingBreakpointAmountMinor)
        next <- safeAdd(acc, s2)
      } yield next
    }
}

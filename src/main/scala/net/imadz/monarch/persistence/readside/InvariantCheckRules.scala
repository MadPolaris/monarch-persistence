package net.imadz.monarch.persistence.readside

/** Pure I-1..I-10 invariant check rules helper (`R-21` / Rule 15, <= 600 LOC, centralized `ReadSideMessages`). */
private[readside] object InvariantCheckRules {

  // --- I-1: WorkOrder & Lot conservation ---

  def checkI1WorkOrderConservation(state: ReadSideProjectionState): Option[InvariantValidator.BreachDetail] = {
    val ordered = state.workOrders.values.toVector.sortBy(_.workOrderId.value)
    ordered.iterator
      .flatMap(checkSingleWoI1Items)
      .nextOption()
      .orElse(ordered.iterator.flatMap(checkSingleWoI1Amount).nextOption())
      .orElse(ordered.iterator.flatMap(checkSingleWoI1Terminal).nextOption())
      .orElse(checkI1LotConservation(state))
  }

  private def checkI1LotConservation(state: ReadSideProjectionState): Option[InvariantValidator.BreachDetail] =
    state.lots.values.toVector.sortBy(_.originalLotId.value).iterator.flatMap(checkSingleLotI1).nextOption()

  def hasNegativeLotCounters(lot: LotView): Boolean =
    Vector(
      lot.totalItems,
      lot.totalAmountMinor,
      lot.completedItems,
      lot.failedItems,
      lot.uncertainItems,
      lot.inFlightItems,
      lot.pendingBreakpointItems,
      lot.completedAmountMinor,
      lot.failedAmountMinor,
      lot.uncertainAmountMinor,
      lot.inFlightAmountMinor,
      lot.pendingBreakpointAmountMinor
    ).exists(_ < 0L)

  private def checkSingleLotI1(lot: LotView): Option[InvariantValidator.BreachDetail] = {
    val conservedPbs = lot.activeProcessBatches.filter(_.countsTowardConservation)
    val pbItemsSum = conservedPbs.map(_.itemCount).sum
    val pbAmtSum = conservedPbs.map(_.amountMinor).sum
    val conservedBps = lot.pendingBreakpoints.filter(_.countsTowardConservation)
    val bpItemsSum = conservedBps.map(_.itemCount).sum
    val bpAmtSum = conservedBps.map(_.amountMinor).sum
    val accountedItems =
      lot.completedItems + lot.failedItems + lot.uncertainItems + lot.inFlightItems + lot.pendingBreakpointItems
    val accountedAmt =
      lot.completedAmountMinor + lot.failedAmountMinor + lot.uncertainAmountMinor + lot.inFlightAmountMinor + lot.pendingBreakpointAmountMinor
    if (hasNegativeLotCounters(lot)) {
      Some(
        InvariantValidator.BreachDetail(
          ReadSideConstants.InvariantI1,
          AggregateKind.LotName,
          lot.originalLotId.value,
          ReadSideMessages.FormulaI1LotNonNegative,
          s"""{"totalItems":${lot.totalItems},"uncertainItems":${lot.uncertainItems},"inFlightItems":${lot.inFlightItems},"completedItems":${lot.completedItems}}"""
        )
      )
    } else if (pbItemsSum != lot.inFlightItems || pbAmtSum != lot.inFlightAmountMinor) {
      Some(
        InvariantValidator.BreachDetail(
          ReadSideConstants.InvariantI1,
          AggregateKind.LotName,
          lot.originalLotId.value,
          ReadSideMessages.FormulaI1LotInFlightSum,
          s"""{"pbItemsSum":$pbItemsSum,"inFlightItems":${lot.inFlightItems},"pbAmtSum":$pbAmtSum,"inFlightAmountMinor":${lot.inFlightAmountMinor}}"""
        )
      )
    } else if (bpItemsSum != lot.pendingBreakpointItems || bpAmtSum != lot.pendingBreakpointAmountMinor) {
      Some(
        InvariantValidator.BreachDetail(
          ReadSideConstants.InvariantI1,
          AggregateKind.LotName,
          lot.originalLotId.value,
          ReadSideMessages.FormulaI1LotPendingBpSum,
          s"""{"bpItemsSum":$bpItemsSum,"pendingBreakpointItems":${lot.pendingBreakpointItems},"bpAmtSum":$bpAmtSum,"pendingBreakpointAmountMinor":${lot.pendingBreakpointAmountMinor}}"""
        )
      )
    } else {
      checkSingleLotI1Totals(lot, accountedItems, accountedAmt)
    }
  }

  private def checkSingleLotI1Totals(
      lot: LotView,
      accountedItems: Long,
      accountedAmt: Long
  ): Option[InvariantValidator.BreachDetail] =
    if (accountedItems > lot.totalItems || accountedAmt > lot.totalAmountMinor) {
      Some(
        InvariantValidator.BreachDetail(
          ReadSideConstants.InvariantI1,
          AggregateKind.LotName,
          lot.originalLotId.value,
          ReadSideMessages.FormulaI1LotTotalBound,
          s"""{"accountedItems":$accountedItems,"totalItems":${lot.totalItems},"accountedAmt":$accountedAmt,"totalAmountMinor":${lot.totalAmountMinor}}"""
        )
      )
    } else {
      checkSingleLotI1Terminal(lot, accountedItems, accountedAmt)
    }

  private def hasTerminalUnsettledWork(lot: LotView): Boolean =
    lot.activeProcessBatches.exists(_.countsTowardConservation) ||
      lot.pendingBreakpoints.nonEmpty ||
      lot.activeHolds.nonEmpty ||
      lot.awaitingToken ||
      Vector(
        lot.inFlightItems,
        lot.inFlightAmountMinor,
        lot.pendingBreakpointItems,
        lot.pendingBreakpointAmountMinor,
        lot.uncertainItems,
        lot.uncertainAmountMinor
      ).exists(_ != 0L)

  private def checkSingleLotI1Terminal(
      lot: LotView,
      accountedItems: Long,
      accountedAmt: Long
  ): Option[InvariantValidator.BreachDetail] =
    if (lot.lotPhase != ReadSideConstants.PhaseTerminal) {
      None
    } else if (
      hasTerminalUnsettledWork(lot) || accountedItems != lot.totalItems || accountedAmt != lot.totalAmountMinor
    ) {
      Some(
        InvariantValidator.BreachDetail(
          ReadSideConstants.InvariantI1,
          AggregateKind.LotName,
          lot.originalLotId.value,
          ReadSideMessages.FormulaI1LotTerminal,
          s"""{"accountedItems":$accountedItems,"totalItems":${lot.totalItems},"accountedAmt":$accountedAmt,"totalAmountMinor":${lot.totalAmountMinor},"inFlightItems":${lot.inFlightItems},"pendingBreakpointItems":${lot.pendingBreakpointItems},"uncertainItems":${lot.uncertainItems},"activeBatches":${lot.activeProcessBatches.size},"pendingBreakpoints":${lot.pendingBreakpoints.size},"activeHolds":${lot.activeHolds.size},"awaitingToken":${lot.awaitingToken}}"""
        )
      )
    } else {
      None
    }

  private def hasNegativeWoItems(wo: WorkOrderView): Boolean =
    Vector(
      wo.totalRegisteredItems,
      wo.scannedItems,
      wo.unscannedItems,
      wo.dispatchedItems,
      wo.businessRejectedItems,
      wo.completedItems,
      wo.failedItems,
      wo.uncertainHeldItems,
      wo.inFlightItems,
      wo.pendingBreakpointItems
    ).exists(_ < 0L)

  private def hasNegativeWoAmount(wo: WorkOrderView): Boolean =
    Vector(
      wo.totalRegisteredAmountMinor,
      wo.scannedAmountMinor,
      wo.unscannedAmountMinor,
      wo.dispatchedAmountMinor,
      wo.businessRejectedAmountMinor,
      wo.completedAmountMinor,
      wo.failedAmountMinor,
      wo.uncertainHeldAmountMinor,
      wo.inFlightAmountMinor,
      wo.pendingBreakpointAmountMinor
    ).exists(_ < 0L)

  private def checkSingleWoI1Items(wo: WorkOrderView): Option[InvariantValidator.BreachDetail] =
    if (hasNegativeWoItems(wo)) {
      Some(
        InvariantValidator.BreachDetail(
          ReadSideConstants.InvariantI1,
          AggregateKind.WorkOrderName,
          wo.workOrderId.value,
          ReadSideMessages.FormulaI1WoNonNegativeItems,
          s"""{"total":${wo.totalRegisteredItems},"unscanned":${wo.unscannedItems},"scanned":${wo.scannedItems},"inFlight":${wo.inFlightItems}}"""
        )
      )
    } else if (wo.totalRegisteredItems != wo.unscannedItems + wo.scannedItems) {
      Some(
        InvariantValidator.BreachDetail(
          ReadSideConstants.InvariantI1,
          AggregateKind.WorkOrderName,
          wo.workOrderId.value,
          ReadSideMessages.FormulaI1WoTotalItems,
          s"""{"total":${wo.totalRegisteredItems},"unscanned":${wo.unscannedItems},"scanned":${wo.scannedItems}}"""
        )
      )
    } else if (wo.scannedItems != wo.dispatchedItems + wo.businessRejectedItems) {
      Some(
        InvariantValidator.BreachDetail(
          ReadSideConstants.InvariantI1,
          AggregateKind.WorkOrderName,
          wo.workOrderId.value,
          ReadSideMessages.FormulaI1WoScannedItems,
          s"""{"scanned":${wo.scannedItems},"dispatched":${wo.dispatchedItems},"businessRejected":${wo.businessRejectedItems}}"""
        )
      )
    } else if (wo.conservationDeltaItems != 0L) {
      Some(
        InvariantValidator.BreachDetail(
          ReadSideConstants.InvariantI1,
          AggregateKind.WorkOrderName,
          wo.workOrderId.value,
          ReadSideMessages.FormulaI1WoDispatchedItems,
          s"""{"dispatched":${wo.dispatchedItems},"deltaItems":${wo.conservationDeltaItems}}"""
        )
      )
    } else {
      None
    }

  private def checkSingleWoI1Amount(wo: WorkOrderView): Option[InvariantValidator.BreachDetail] =
    if (hasNegativeWoAmount(wo)) {
      Some(
        InvariantValidator.BreachDetail(
          ReadSideConstants.InvariantI1,
          AggregateKind.WorkOrderName,
          wo.workOrderId.value,
          ReadSideMessages.FormulaI1WoNonNegativeAmount,
          s"""{"total":${wo.totalRegisteredAmountMinor},"unscanned":${wo.unscannedAmountMinor},"scanned":${wo.scannedAmountMinor},"inFlight":${wo.inFlightAmountMinor}}"""
        )
      )
    } else if (wo.totalRegisteredAmountMinor != wo.unscannedAmountMinor + wo.scannedAmountMinor) {
      Some(
        InvariantValidator.BreachDetail(
          ReadSideConstants.InvariantI1,
          AggregateKind.WorkOrderName,
          wo.workOrderId.value,
          ReadSideMessages.FormulaI1WoTotalAmount,
          s"""{"total":${wo.totalRegisteredAmountMinor},"unscanned":${wo.unscannedAmountMinor},"scanned":${wo.scannedAmountMinor}}"""
        )
      )
    } else if (wo.scannedAmountMinor != wo.dispatchedAmountMinor + wo.businessRejectedAmountMinor) {
      Some(
        InvariantValidator.BreachDetail(
          ReadSideConstants.InvariantI1,
          AggregateKind.WorkOrderName,
          wo.workOrderId.value,
          ReadSideMessages.FormulaI1WoScannedAmount,
          s"""{"scanned":${wo.scannedAmountMinor},"dispatched":${wo.dispatchedAmountMinor},"businessRejected":${wo.businessRejectedAmountMinor}}"""
        )
      )
    } else if (wo.conservationDeltaAmountMinor != 0L) {
      Some(
        InvariantValidator.BreachDetail(
          ReadSideConstants.InvariantI1,
          AggregateKind.WorkOrderName,
          wo.workOrderId.value,
          ReadSideMessages.FormulaI1WoDispatchedAmount,
          s"""{"dispatched":${wo.dispatchedAmountMinor},"deltaAmountMinor":${wo.conservationDeltaAmountMinor}}"""
        )
      )
    } else {
      None
    }

  private def hasOpenWoWip(wo: WorkOrderView): Boolean =
    wo.conwipActiveWipItems != 0L ||
      wo.conwipActiveWipBytes != 0L ||
      wo.inFlightAmountMinor != 0L ||
      wo.uncertainHeldAmountMinor != 0L ||
      wo.pendingBreakpointAmountMinor != 0L

  private def checkSingleWoI1Terminal(wo: WorkOrderView): Option[InvariantValidator.BreachDetail] =
    if (!WorkOrderReadSideFolder.isTerminalPhase(wo.phase) || !hasOpenWoWip(wo)) {
      None
    } else {
      Some(
        InvariantValidator.BreachDetail(
          ReadSideConstants.InvariantI1,
          AggregateKind.WorkOrderName,
          wo.workOrderId.value,
          ReadSideMessages.FormulaI1WoTerminal,
          s"""{"phase":${ReadSideJsonCodecs.jsonEscape(
              wo.phase
            )},"activeWipItems":${wo.conwipActiveWipItems},"activeWipBytes":${wo.conwipActiveWipBytes},"inFlightAmountMinor":${wo.inFlightAmountMinor},"uncertainHeldAmountMinor":${wo.uncertainHeldAmountMinor},"pendingBreakpointAmountMinor":${wo.pendingBreakpointAmountMinor}}"""
        )
      )
    }

  // --- I-2: CONWIP items & optional bytes cap (zero fabricated Long.MaxValue) ---

  def checkI2Conwip(state: ReadSideProjectionState): Option[InvariantValidator.BreachDetail] =
    state.workOrders.values.toVector.sortBy(_.workOrderId.value).iterator.flatMap(checkSingleWoI2).nextOption()

  private def checkSingleWoI2(wo: WorkOrderView): Option[InvariantValidator.BreachDetail] = {
    val bytesCapBroken = wo.conwipMaxInFlightBytes match {
      case Some(maxB) => maxB <= 0L || wo.conwipActiveWipBytes > maxB
      case None => false
    }
    if (wo.conwipMaxInFlightItems <= 0L || wo.conwipActiveWipItems > wo.conwipMaxInFlightItems) {
      Some(
        InvariantValidator.BreachDetail(
          ReadSideConstants.InvariantI2,
          AggregateKind.WorkOrderName,
          wo.workOrderId.value,
          ReadSideMessages.FormulaI2ConwipItems,
          s"""{"activeWipItems":${wo.conwipActiveWipItems},"maxInFlightItems":${wo.conwipMaxInFlightItems}}"""
        )
      )
    } else if (wo.conwipActiveWipBytes < 0L || bytesCapBroken) {
      val maxLabel = wo.conwipMaxInFlightBytes match {
        case Some(b) => b.toString
        case None => "null"
      }
      Some(
        InvariantValidator.BreachDetail(
          ReadSideConstants.InvariantI2,
          AggregateKind.WorkOrderName,
          wo.workOrderId.value,
          ReadSideMessages.FormulaI2ConwipBytes,
          s"""{"activeWipBytes":${wo.conwipActiveWipBytes},"maxInFlightBytes":$maxLabel}"""
        )
      )
    } else {
      None
    }
  }
}

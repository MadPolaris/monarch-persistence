package net.imadz.monarch.persistence.readside

/** Locked Contract TCK driver wiring all 48 Z3 rules of `ReadSideProjectionValidateSpatialConservationEarsContractSpec`
  * directly to `SpatialConservationValidator.validate`.
  */
final class ReadSideProjectionValidateSpatialConservationContractDriverSpec
    extends ReadSideProjectionValidateSpatialConservationEarsContractSpec {
  import ReadSideProjectionContractTckHarness._
  import ReadSideProjectionValidateSpatialConservationEarsContract._

  private def toSnapshot(st: ReadSideProjectionState): StateSnapshot = {
    val m = extractMetrics(st)
    StateSnapshot(
      areaMaxBytes = m.areaMaxBytes,
      areaMaxItems = m.areaMaxItems,
      conwipMaxInFlightBytes = m.conwipMaxInFlightBytes,
      conwipMaxInFlightItems = m.conwipMaxInFlightItems,
      groupingLoadCount = m.groupingLoadCount,
      haltReason = m.haltReason,
      journalCursorCaughtUp = m.journalCursorCaughtUp,
      lastAggregateSeq = m.lastAggregateSeq,
      lastGlobalSeq = m.lastGlobalSeq,
      projectionPhase = m.projectionPhase,
      sideBranchCount = m.sideBranchCount,
      timelineEntryCount = m.timelineEntryCount,
      violationCount = m.violationCount,
      woInFlightAmountMinor = m.woInFlightAmountMinor,
      woInFlightItems = m.woInFlightItems,
      woPendingBreakpointAmountMinor = m.woPendingBreakpointAmountMinor,
      woPendingBreakpointItems = m.woPendingBreakpointItems,
      woUncertainAmountMinor = m.woUncertainAmountMinor,
      woUncertainItems = m.woUncertainItems
    )
  }

  override protected def driveValidateSpatialConservation(w: Witness): ExecutionResult = {
    val s = w.state
    val initial = buildState(
      SeedStateInput(
        projectionPhase = s.projectionPhase,
        haltReason = s.haltReason,
        journalCursorCaughtUp = s.journalCursorCaughtUp,
        lastGlobalSeq = s.lastGlobalSeq,
        lastAggregateSeq = s.lastAggregateSeq,
        violationCount = s.violationCount,
        timelineEntryCount = s.timelineEntryCount,
        sideBranchCount = s.sideBranchCount,
        groupingLoadCount = s.groupingLoadCount,
        conwipMaxInFlightItems = s.conwipMaxInFlightItems,
        conwipMaxInFlightBytes = s.conwipMaxInFlightBytes,
        woInFlightItems = s.woInFlightItems,
        woUncertainItems = s.woUncertainItems,
        woPendingBreakpointItems = s.woPendingBreakpointItems,
        woInFlightAmountMinor = s.woInFlightAmountMinor,
        woUncertainAmountMinor = s.woUncertainAmountMinor,
        woPendingBreakpointAmountMinor = s.woPendingBreakpointAmountMinor,
        areaMaxItems = s.areaMaxItems,
        areaMaxBytes = s.areaMaxBytes
      )
    )
    val witness = SpatialConservationWitness(
      spatialEquipmentQueuedItems = w.spatialEquipmentQueuedItems,
      spatialEquipmentActiveItems = w.spatialEquipmentActiveItems,
      spatialCustodyPoolItems = w.spatialCustodyPoolItems,
      spatialInTransitItems = w.spatialInTransitItems,
      spatialEquipmentQueuedAmountMinor = w.spatialEquipmentQueuedAmountMinor,
      spatialEquipmentActiveAmountMinor = w.spatialEquipmentActiveAmountMinor,
      spatialCustodyPoolAmountMinor = w.spatialCustodyPoolAmountMinor,
      spatialInTransitAmountMinor = w.spatialInTransitAmountMinor,
      activeBatchLocationCount = w.activeBatchLocationCount,
      poolMaxBatchSlots = w.poolMaxBatchSlots,
      poolMaxTotalItems = w.poolMaxTotalItems,
      poolOccupiedSlots = w.poolOccupiedSlots,
      poolReservedSlots = w.poolReservedSlots,
      poolOccupiedItems = w.poolOccupiedItems,
      poolReservedItems = w.poolReservedItems,
      poolOccupiedAmountMinor = w.poolOccupiedAmountMinor,
      poolReservedAmountMinor = w.poolReservedAmountMinor,
      allPoolsOccupiedItems = w.allPoolsOccupiedItems,
      allPoolsOccupiedAmountMinor = w.allPoolsOccupiedAmountMinor,
      poolPartitionMaxBatchSlots = w.poolPartitionMaxBatchSlots,
      poolPartitionMaxTotalItems = w.poolPartitionMaxTotalItems,
      poolPartitionOccupiedSlots = w.poolPartitionOccupiedSlots,
      poolPartitionReservedSlots = w.poolPartitionReservedSlots,
      poolPartitionOccupiedItems = w.poolPartitionOccupiedItems,
      poolPartitionReservedItems = w.poolPartitionReservedItems,
      poolPartitionOccupiedAmountMinor = w.poolPartitionOccupiedAmountMinor,
      poolPartitionReservedAmountMinor = w.poolPartitionReservedAmountMinor,
      inTransitTransferItems = w.inTransitTransferItems,
      inTransitTransferAmountMinor = w.inTransitTransferAmountMinor,
      sourceSlotReleasedForInTransit = w.sourceSlotReleasedForInTransit,
      sideBranchExcludedFromSpatial = w.sideBranchExcludedFromSpatial
    )
    val before = toSnapshot(initial)
    SpatialConservationValidator.validate(initial, witness, SeedOccurredAtMillis + 1L) match {
      case ProjectionOutcome.Rejected(code) =>
        ExecutionResult(before, Outcome.Rejected(code.businessCode), before)
      case ProjectionOutcome.SucceededEmpty(next) =>
        ExecutionResult(before, Outcome.SucceededEmpty, toSnapshot(next))
      case ProjectionOutcome.Transitioned(target, value, next) =>
        ExecutionResult(before, Outcome.Transitioned(target, value), toSnapshot(next))
    }
  }
}

/** Focused fail-closed hardening suite covering all negative probes for W2b4-05 (`CustodyReadSideValidator`,
  * `TransferReBatchReadSideValidator`, 64-bit `Long` overflow, pool structural integrity, codec lower boundaries &
  * negative enum decodes, and UX-1 host edge branches, `R-11`/`R-14`/`R-27`/`R-32`/`R-34`/`R-35`).
  */

package net.imadz.monarch.persistence.readside

/** Centralized invariant formulas, error messages, and diagnostic strings (`R-21` / Scala Quality #9, #11). Zero inline
  * error messages or magic strings are permitted in readside business logic or boundary codecs.
  */
object ReadSideMessages {
  // --- Codec & Validation Messages ---
  val MsgInvalidTimelineLane: String = "invalid TimelineLane"
  val MsgInvalidSplitMergeEdgeKind: String = "invalid SplitMergeEdgeKind"
  val MsgInvalidEscalationState: String = "invalid escalationState"
  val MsgInvalidBarrierPhase: String = "invalid barrier phase"
  val MsgInvalidAreaQueuedBatchRow: String = "invalid area queued batch row"
  val MsgInvalidExecutionState: String = "invalid executionState"
  val MsgInvalidOccupancyPhase: String = "invalid occupancyPhase"
  val MsgInvalidEquipmentActiveFields: String = "invalid equipment active batch fields"
  val MsgInvalidMaintenanceMode: String = "invalid maintenanceMode"
  val MsgInvalidEquipmentCapabilities: String = "invalid equipment capabilities"
  val MsgInvalidWorkOrderPhase: String = "invalid workOrder phase"
  val MsgInvalidFeederBlockedBy: String = "invalid feederBlockedBy"
  val MsgInvalidLotPhase: String = "invalid lotPhase"
  val MsgInvalidViolationSeverity: String = "invalid violation severity"
  val MsgInvalidBranchStatus: String = "invalid branch status"
  val MsgInvalidCustodyPartitionRow: String = "invalid custody partition row"
  val MsgInvalidCustodySlotState: String = "invalid custody slotState"
  val MsgInvalidCustodyEntryOptionPair: String = "invalid custody entry state/option pair"
  val MsgInvalidCustodyEntryFields: String = "invalid custody entry fields"
  val MsgInvalidDwellAlertLevel: String = "invalid dwellAlertLevel"
  val MsgInvalidCustodyZoneKind: String = "invalid custody zoneKind"
  val MsgInvalidCustodyPoolPhase: String = "invalid custody poolPhase"
  val MsgInvalidCustodyPoolPartitions: String = "invalid custody pool partitions"
  val MsgInvalidCustodyPoolFields: String = "invalid custody pool fields"
  val MsgInvalidTransferStage: String = "invalid delivery transfer custodyStage"
  val MsgInvalidTransferDestBinding: String = "invalid delivery transfer destBinding"
  val MsgInvalidTransferVerification: String = "invalid delivery transfer verificationStatus"
  val MsgInvalidTransferResolution: String = "invalid delivery transfer resolution"
  val MsgInvalidTransferFields: String = "invalid delivery transfer fields"
  val MsgInvalidReBatchPhase: String = "invalid custody rebatch phase"
  val MsgInvalidReBatchVerification: String = "invalid custody rebatch verificationStatus"
  val MsgInvalidReBatchResolution: String = "invalid custody rebatch resolution"
  val MsgInvalidReBatchFields: String = "invalid custody rebatch fields"
  val MsgInvalidSpatialI11Status: String = "invalid spatial conservation summary"

  // --- Transport & Projection Halt Formulas ---
  val FormulaSchemaVersionSupported: String =
    s"schemaVersion == ${ReadSideConstants.SupportedSchemaVersion}"
  val FormulaEventRegistered: String =
    "eventType in P0EventRegistry (99 registered events)"

  // --- Invariant Formulas (I-1..I-10) ---
  val FormulaI1WoNonNegativeItems: String = "all WorkOrder item conservation counters >= 0"
  val FormulaI1WoTotalItems: String = "totalRegisteredItems == unscannedItems + scannedItems"
  val FormulaI1WoScannedItems: String = "scannedItems == dispatchedItems + businessRejectedItems"
  val FormulaI1WoDispatchedItems: String =
    "dispatchedItems == completed + failed + uncertainHeld + inFlight + pendingBreakpoint"
  val FormulaI1WoNonNegativeAmount: String = "all WorkOrder amountMinor conservation counters >= 0"
  val FormulaI1WoTotalAmount: String = "totalRegisteredAmountMinor == unscannedAmountMinor + scannedAmountMinor"
  val FormulaI1WoScannedAmount: String = "scannedAmountMinor == dispatchedAmountMinor + businessRejectedAmountMinor"
  val FormulaI1WoDispatchedAmount: String =
    "dispatchedAmountMinor == completed + failed + uncertainHeld + inFlight + pendingBreakpoint"
  val FormulaI1WoTerminal: String =
    "terminal or tombstoned WorkOrder has zero open WIP items, bytes, and amountMinor"
  val FormulaI1LotNonNegative: String = "all Lot conservation counters >= 0"
  val FormulaI1LotInFlightSum: String = "sum(activeProcessBatches where countsTowardConservation) == lot.inFlight"
  val FormulaI1LotPendingBpSum: String =
    "sum(pendingBreakpoints where countsTowardConservation) == lot.pendingBreakpoint"
  val FormulaI1LotTotalBound: String = "completed + failed + uncertain + inFlight + pendingBreakpoint <= lot.total"
  val FormulaI1LotTerminal: String =
    "terminal Lot has zero active/pending/uncertain work, zero activeHolds, !awaitingToken, and completed + failed == total"
  val FormulaI2ConwipItems: String =
    "inFlightItems + uncertainHeldItems + pendingBreakpointItems <= conwipMaxInFlightItems"
  val FormulaI2ConwipBytes: String = "0 <= conwipActiveWipBytes <= conwipMaxInFlightBytes"
  val FormulaI3FeedbackAckNoRelease: String = "FeedbackAck never releases area capacity"
  val FormulaI3AreaNonNegative: String = "areaAllocatedItems, areaQueuedItems, areaInFlightItems, areaUsedBytes >= 0"
  val FormulaI3AreaOccupancyEq: String = "areaAllocatedItems == areaQueuedItems + areaInFlightItems"
  val FormulaI3AreaMaxItems: String = "areaAllocatedItems <= areaMaxItems"
  val FormulaI3AreaMaxBytes: String = "areaUsedBytes <= areaMaxBytes"
  val FormulaI4AreaQueuedSum: String =
    "sum(queuedBatches where itemCount > 0) == areaQueuedItems && queuedBytes + inFlightBytes == areaUsedBytes"
  val FormulaI4LotPositiveBatch: String = "all activeProcessBatches satisfy itemCount > 0 (Must-Fix 4)"
  val FormulaI4GroupingLotId: String = "PB row sum equals queuedItems and GroupingLoad never mutates lotId"
  val FormulaI5AuthGenMonotonic: String =
    "4-layer authGen monotonic, authGen >= startGen, and TOK never mutates authGen"
  val FormulaI6MultiHold: String =
    "isRunnable == (activeHolds.isEmpty && !awaitingToken) and breakpoint release clears breakpoint hold only"
  val FormulaI7DecisionNoDefault: String = "synchronous decision point never default-succeeds on timeout"
  val FormulaI8UnitIdleAvailable: String =
    "non-Idle implies occupancyPhase != Available and departedAtMillis >= enteredAtMillis"
  val FormulaI8ThreeTimestamp: String =
    "three-timestamp order, Idle&&Available precondition, and taskRunEpoch invalidation hold"
  val FormulaI9ActivationTombstone: String = "activation idempotency and terminal/tombstone non-revival hold"
  val FormulaI10NonNegative: String = "all Lot and conserved Branch conservation counters >= 0"
  val FormulaI10ItemsEq: String = "lotLiveBranchItems + lotTerminalBranchItems == lotTotalItems"
  val FormulaI10AmountEq: String = "lotLiveBranchAmountMinor + lotTerminalBranchAmountMinor == lotTotalAmountMinor"
  val FormulaI10TerminalSettledEq: String =
    "lotTerminalBranch totals match lot completed + failed totals (settled items cannot resurrect into live branches)"
  val FormulaI11LocationUnique: String =
    "I-11 every active ProcessBatch has exactly 1 spatial location"
  val FormulaI11SideBranchExcluded: String =
    "I-11 Fork countsTowardConservation=false side branches excluded from spatial items & amountMinor"
  val FormulaI11NonNegativeSpatial: String =
    "I-11 all spatial item and amountMinor totals >= 0"
  val FormulaI11WipParity: String =
    "I-11 spatial items & amountMinor strictly match WorkOrder activeWip"
  val FormulaI11PoolDualCaps: String =
    "I-11 CustodyPool global and partition dual caps (slots & items) and pool/partition parity hold"
  val FormulaI11InTransitParity: String =
    "I-11 DeliveryTransfer InTransit items/amountMinor match spatial totals and source slot is released"
  val FormulaI11ReBatchConservation: String =
    "I-11 CustodyReBatch completed totals strictly conserve source items and amountMinor"

  // --- Aggregate Labels for Witness Breaches ---
  val AggregateAreasLabel: String = "areas"
  val AggregateGroupingLabel: String = "grouping"
  val AggregateLotsLabel: String = "lots"
  val AggregateDecisionPointsLabel: String = "decision-points"
  val AggregateHostsLabel: String = "hosts"
  val AggregateWorkOrdersLabel: String = "work-orders"
  val AggregateSpatialLabel: String = "spatial-custody"

  // --- Synthetic Node / Branch Prefixes ---
  val FoldNodeName: String = "fold"
  val ForkSideNodeName: String = "fork-side"
  val SplitChildNodeName: String = "split-child"
  val JoinTargetNodeName: String = "join-target"
  val FoldEventPrefix: String = "fold."
  val FoldSummaryPrefix: String = "Folded "
  val EdgeIdPrefix: String = "edge-"
  val ViolationIdPrefix: String = "vio-"
  val RootBranchPrefix: String = "br-"
  val RootBranchSuffix: String = "-root"
  val RootExecTokenPrefix: String = "et-"
  val TermBranchInfix: String = "-term-"
  val FoldBranchInfix: String = "-fold-"
  val FoldLotPbPrefix: String = "pb-lot-fold-"
  val FoldAreaPbPrefix: String = "pb-fold-"
  val ScopeSystem: String = "system"
  val ScopeWoPrefix: String = "wo:"
  val ScopeLotPrefix: String = "lot:"
  val ScopeAreaPrefix: String = "area:"
}

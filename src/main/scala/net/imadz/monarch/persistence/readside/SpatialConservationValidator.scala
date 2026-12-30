package net.imadz.monarch.persistence.readside

import net.imadz.monarch.domain._
import net.imadz.monarch.persistence.readside.SpatialConservationHelper._

/** Explicit witness input aligned 1:1 with `wave_2b4/readside_projection_validate_spatial_conservation.ears`. */
final case class SpatialConservationWitness(
    spatialEquipmentQueuedItems: Long,
    spatialEquipmentActiveItems: Long,
    spatialCustodyPoolItems: Long,
    spatialInTransitItems: Long,
    spatialEquipmentQueuedAmountMinor: Long,
    spatialEquipmentActiveAmountMinor: Long,
    spatialCustodyPoolAmountMinor: Long,
    spatialInTransitAmountMinor: Long,
    activeBatchLocationCount: Long,
    poolMaxBatchSlots: Long,
    poolMaxTotalItems: Long,
    poolOccupiedSlots: Long,
    poolReservedSlots: Long,
    poolOccupiedItems: Long,
    poolReservedItems: Long,
    poolOccupiedAmountMinor: Long,
    poolReservedAmountMinor: Long,
    allPoolsOccupiedItems: Long,
    allPoolsOccupiedAmountMinor: Long,
    poolPartitionMaxBatchSlots: Long,
    poolPartitionMaxTotalItems: Long,
    poolPartitionOccupiedSlots: Long,
    poolPartitionReservedSlots: Long,
    poolPartitionOccupiedItems: Long,
    poolPartitionReservedItems: Long,
    poolPartitionOccupiedAmountMinor: Long,
    poolPartitionReservedAmountMinor: Long,
    inTransitTransferItems: Long,
    inTransitTransferAmountMinor: Long,
    sourceSlotReleasedForInTransit: Boolean,
    sideBranchExcludedFromSpatial: Boolean
)

/** Real-time fail-closed I-11 spatial conservation verifier (`ReadSideProjection.ValidateSpatialConservation`, `R-21`,
  * `R-34` overflow-safe arithmetic, `CCN <= 10`). Any breach records `InvariantViolationView(I-11, FATAL_HALT)` and
  * halts projection fail-closed at the offending `globalSeq`.
  */
object SpatialConservationValidator {
  private val ProjectionPhaseTarget: String = "projectionPhase"

  /** Evaluates the exact 48-rule `ReadSideProjection.ValidateSpatialConservation` EARS contract. */
  def validate(
      state: ReadSideProjectionState,
      w: SpatialConservationWitness,
      detectedAtMillis: Long = 0L
  ): ProjectionOutcome =
    state.lifecycle match {
      case ProjectionLifecycle.Halted(_) =>
        ProjectionOutcome.Rejected(CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionAlreadyHalted))
      case ProjectionLifecycle.Running | ProjectionLifecycle.Rebuilding(_, _, _) =>
        findWitnessBreach(state, w) match {
          case None => ProjectionOutcome.SucceededEmpty(state)
          case Some(breach) => haltWithBreach(state, breach, detectedAtMillis)
        }
    }

  /** Derives a full `SpatialConservationWitness` from `state` and runs the complete 48-rule I-11 check (including exact
    * dual-dimension `spatial == WorkOrder.activeWip` parity and `activeBatchLocationCount == 1`).
    */
  def validateDerivedState(
      state: ReadSideProjectionState,
      detectedAtMillis: Long = 0L
  ): ProjectionOutcome =
    state.lifecycle match {
      case ProjectionLifecycle.Halted(_) =>
        ProjectionOutcome.Rejected(CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionAlreadyHalted))
      case ProjectionLifecycle.Running | ProjectionLifecycle.Rebuilding(_, _, _) =>
        findStructuralBreach(state) match {
          case Some(breach) => haltWithBreach(state, breach, detectedAtMillis)
          case None => validate(state, deriveWitnessFromState(state), detectedAtMillis)
        }
    }

  def computeSummary(state: ReadSideProjectionState): SpatialConservationSummary =
    computeSummaryTotalsOpt(state) match {
      case None =>
        SpatialConservationSummary.Empty.copy(i11Status = ReadSideApiConstants.InvariantStatusFailHalted)
      case Some(totals) =>
        val hasHaltOrI11Violation =
          isHaltedOrHasI11Violation(state) || findStructuralBreach(state).isDefined
        val status =
          if (hasHaltOrI11Violation) ReadSideApiConstants.InvariantStatusFailHalted
          else ReadSideApiConstants.InvariantStatusPass
        totals.copy(i11Status = status)
    }

  def findStructuralBreach(state: ReadSideProjectionState): Option[InvariantValidator.BreachDetail] =
    SpatialConservationHelper.findStructuralBreach(state)

  private def findWitnessBreach(
      state: ReadSideProjectionState,
      w: SpatialConservationWitness
  ): Option[InvariantValidator.BreachDetail] =
    checkWitnessLocationAndSideBranch(w)
      .orElse(checkWitnessSpatialNonNeg(w))
      .orElse(checkWitnessWipParity(state, w))
      .orElse(checkWitnessPoolGlobal(w))
      .orElse(checkWitnessPoolPartition(w))
      .orElse(checkWitnessInTransit(w))

  private def checkWitnessLocationAndSideBranch(
      w: SpatialConservationWitness
  ): Option[InvariantValidator.BreachDetail] =
    if (w.activeBatchLocationCount != 1L) {
      Some(
        i11Breach(
          AggregateKind.CustodyPoolName,
          ReadSideMessages.AggregateSpatialLabel,
          ReadSideMessages.FormulaI11LocationUnique,
          s"""{"activeBatchLocationCount":${w.activeBatchLocationCount}}"""
        )
      )
    } else if (!w.sideBranchExcludedFromSpatial) {
      Some(
        i11Breach(
          AggregateKind.LotName,
          ReadSideMessages.AggregateSpatialLabel,
          ReadSideMessages.FormulaI11SideBranchExcluded,
          """{"sideBranchExcludedFromSpatial":false}"""
        )
      )
    } else None

  private def checkWitnessSpatialNonNeg(w: SpatialConservationWitness): Option[InvariantValidator.BreachDetail] = {
    val badItem = Vector(
      w.spatialEquipmentQueuedItems,
      w.spatialEquipmentActiveItems,
      w.spatialCustodyPoolItems,
      w.spatialInTransitItems
    ).exists(_ < 0L)
    val badAmt = Vector(
      w.spatialEquipmentQueuedAmountMinor,
      w.spatialEquipmentActiveAmountMinor,
      w.spatialCustodyPoolAmountMinor,
      w.spatialInTransitAmountMinor
    ).exists(_ < 0L)
    if (badItem || badAmt) {
      Some(
        i11Breach(
          AggregateKind.CustodyPoolName,
          ReadSideMessages.AggregateSpatialLabel,
          ReadSideMessages.FormulaI11NonNegativeSpatial,
          s"""{"eqQueued":${w.spatialEquipmentQueuedItems},"eqActive":${w.spatialEquipmentActiveItems},"pool":${w.spatialCustodyPoolItems},"inTransit":${w.spatialInTransitItems}}"""
        )
      )
    } else None
  }

  private def checkWitnessWipParity(
      state: ReadSideProjectionState,
      w: SpatialConservationWitness
  ): Option[InvariantValidator.BreachDetail] = {
    val spatialItemsOpt = safeSum4(
      w.spatialEquipmentQueuedItems,
      w.spatialEquipmentActiveItems,
      w.spatialCustodyPoolItems,
      w.spatialInTransitItems
    )
    val spatialAmtOpt = safeSum4(
      w.spatialEquipmentQueuedAmountMinor,
      w.spatialEquipmentActiveAmountMinor,
      w.spatialCustodyPoolAmountMinor,
      w.spatialInTransitAmountMinor
    )
    val woItemsOpt = safeSumWorkOrderWipItems(state)
    val woAmtOpt = safeSumWorkOrderWipAmount(state)
    if (spatialItemsOpt.isEmpty || woItemsOpt.isEmpty || spatialItemsOpt != woItemsOpt) {
      Some(
        i11Breach(
          AggregateKind.WorkOrderName,
          ReadSideMessages.AggregateSpatialLabel,
          ReadSideMessages.FormulaI11WipParity,
          s"""{"spatialItems":${spatialItemsOpt.getOrElse(-1L)},"woActiveWipItems":${woItemsOpt.getOrElse(-1L)}}"""
        )
      )
    } else if (spatialAmtOpt.isEmpty || woAmtOpt.isEmpty || spatialAmtOpt != woAmtOpt) {
      Some(
        i11Breach(
          AggregateKind.WorkOrderName,
          ReadSideMessages.AggregateSpatialLabel,
          ReadSideMessages.FormulaI11WipParity,
          s"""{"spatialAmountMinor":${spatialAmtOpt.getOrElse(-1L)},"woActiveWipAmountMinor":${woAmtOpt.getOrElse(
              -1L
            )}}"""
        )
      )
    } else None
  }

  private def checkWitnessPoolGlobal(w: SpatialConservationWitness): Option[InvariantValidator.BreachDetail] = {
    val ok =
      poolGlobalBoundsOk(w) &&
        withinCap(w.poolOccupiedSlots, w.poolReservedSlots, w.poolMaxBatchSlots) &&
        withinCap(w.poolOccupiedItems, w.poolReservedItems, w.poolMaxTotalItems) &&
        poolGlobalParityOk(w)
    if (ok) None
    else
      Some(
        i11Breach(
          AggregateKind.CustodyPoolName,
          ReadSideMessages.AggregateSpatialLabel,
          ReadSideMessages.FormulaI11PoolDualCaps,
          s"""{"occSlots":${w.poolOccupiedSlots},"resSlots":${w.poolReservedSlots},"maxSlots":${w.poolMaxBatchSlots},"occItems":${w.poolOccupiedItems},"resItems":${w.poolReservedItems},"maxItems":${w.poolMaxTotalItems},"allPoolsItems":${w.allPoolsOccupiedItems},"spatialPoolItems":${w.spatialCustodyPoolItems}}"""
        )
      )
  }

  private def poolGlobalBoundsOk(w: SpatialConservationWitness): Boolean =
    w.poolMaxBatchSlots >= 1L &&
      w.poolMaxTotalItems >= 1L &&
      nonNeg6(
        w.poolOccupiedSlots,
        w.poolReservedSlots,
        w.poolOccupiedItems,
        w.poolReservedItems,
        w.poolOccupiedAmountMinor,
        w.poolReservedAmountMinor
      )

  private def poolGlobalParityOk(w: SpatialConservationWitness): Boolean =
    w.poolOccupiedItems <= w.allPoolsOccupiedItems &&
      w.allPoolsOccupiedItems == w.spatialCustodyPoolItems &&
      w.poolOccupiedAmountMinor <= w.allPoolsOccupiedAmountMinor &&
      w.allPoolsOccupiedAmountMinor == w.spatialCustodyPoolAmountMinor

  private def checkWitnessPoolPartition(w: SpatialConservationWitness): Option[InvariantValidator.BreachDetail] = {
    val ok = poolPartBoundsOk(w) && poolPartCapsOk(w) && poolPartLeGlobalOk(w)
    if (ok) None
    else
      Some(
        i11Breach(
          AggregateKind.CustodyPoolName,
          ReadSideMessages.AggregateSpatialLabel,
          ReadSideMessages.FormulaI11PoolDualCaps,
          s"""{"partOccSlots":${w.poolPartitionOccupiedSlots},"partResSlots":${w.poolPartitionReservedSlots},"partMaxSlots":${w.poolPartitionMaxBatchSlots},"partOccItems":${w.poolPartitionOccupiedItems},"partResItems":${w.poolPartitionReservedItems},"partMaxItems":${w.poolPartitionMaxTotalItems}}"""
        )
      )
  }

  private def poolPartBoundsOk(w: SpatialConservationWitness): Boolean =
    w.poolPartitionMaxBatchSlots >= 1L &&
      w.poolPartitionMaxTotalItems >= 1L &&
      nonNeg6(
        w.poolPartitionOccupiedSlots,
        w.poolPartitionReservedSlots,
        w.poolPartitionOccupiedItems,
        w.poolPartitionReservedItems,
        w.poolPartitionOccupiedAmountMinor,
        w.poolPartitionReservedAmountMinor
      )

  private def poolPartCapsOk(w: SpatialConservationWitness): Boolean =
    w.poolPartitionMaxBatchSlots <= w.poolMaxBatchSlots &&
      w.poolPartitionMaxTotalItems <= w.poolMaxTotalItems &&
      withinCap(w.poolPartitionOccupiedSlots, w.poolPartitionReservedSlots, w.poolPartitionMaxBatchSlots) &&
      withinCap(w.poolPartitionOccupiedItems, w.poolPartitionReservedItems, w.poolPartitionMaxTotalItems)

  private def poolPartLeGlobalOk(w: SpatialConservationWitness): Boolean =
    le6(
      w.poolPartitionOccupiedSlots,
      w.poolOccupiedSlots,
      w.poolPartitionReservedSlots,
      w.poolReservedSlots,
      w.poolPartitionOccupiedItems,
      w.poolOccupiedItems
    ) &&
      le6(
        w.poolPartitionReservedItems,
        w.poolReservedItems,
        w.poolPartitionOccupiedAmountMinor,
        w.poolOccupiedAmountMinor,
        w.poolPartitionReservedAmountMinor,
        w.poolReservedAmountMinor
      )

  private def le6(a1: Long, b1: Long, a2: Long, b2: Long, a3: Long, b3: Long): Boolean =
    a1 <= b1 && a2 <= b2 && a3 <= b3

  private def checkWitnessInTransit(w: SpatialConservationWitness): Option[InvariantValidator.BreachDetail] =
    if (
      w.inTransitTransferItems != w.spatialInTransitItems ||
      w.inTransitTransferAmountMinor != w.spatialInTransitAmountMinor ||
      !w.sourceSlotReleasedForInTransit
    ) {
      Some(
        i11Breach(
          AggregateKind.DeliveryTransferName,
          ReadSideMessages.AggregateSpatialLabel,
          ReadSideMessages.FormulaI11InTransitParity,
          s"""{"inTransitTransferItems":${w.inTransitTransferItems},"spatialInTransitItems":${w.spatialInTransitItems},"inTransitTransferAmountMinor":${w.inTransitTransferAmountMinor},"spatialInTransitAmountMinor":${w.spatialInTransitAmountMinor},"sourceSlotReleasedForInTransit":${w.sourceSlotReleasedForInTransit}}"""
        )
      )
    } else None

  private def haltWithBreach(
      state: ReadSideProjectionState,
      breach: InvariantValidator.BreachDetail,
      detectedAtMillis: Long
  ): ProjectionOutcome = {
    val violation = InvariantViolationView(
      violationId = s"${ReadSideMessages.ViolationIdPrefix}${state.lastGlobalSeq}-${state.violationCount + 1L}",
      invariantCode = breach.invariantCode,
      severity = ReadSideConstants.FatalHaltSeverity,
      globalSeq = state.lastGlobalSeq,
      aggregateType = breach.aggregateType,
      aggregateId = breach.aggregateId,
      expectedFormula = breach.expectedFormula,
      actualValuesJson = breach.actualValuesJson,
      detectedAtMillis = detectedAtMillis,
      projectionHalted = true
    )
    val next = state.copy(
      lifecycle = ProjectionLifecycle.Halted(HaltCause.InvariantViolation),
      journalCursor = JournalCursorStatus.Lagging,
      violations = state.violations :+ violation
    )
    ProjectionOutcome.Transitioned(ProjectionPhaseTarget, ProjectionLifecycle.HaltedPhaseName, next)
  }
}

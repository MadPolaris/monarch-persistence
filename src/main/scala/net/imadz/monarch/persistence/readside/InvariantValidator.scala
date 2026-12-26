package net.imadz.monarch.persistence.readside

import net.imadz.monarch.domain._

/** External witness flags supplied by cross-event invariant probes (I-3..I-9). */
final case class InvariantCheckWitness(
    feedbackAckReleasedCapacity: Boolean = false,
    pbSumOrLotIdBroken: Boolean = false,
    authGenIsolationBroken: Boolean = false,
    multiHoldOrthogonalityBroken: Boolean = false,
    decisionPointDefaultSucceeded: Boolean = false,
    threeTimestampOrIdleBroken: Boolean = false,
    activationOrTombstoneBroken: Boolean = false
)

object InvariantCheckWitness {
  val Clean: InvariantCheckWitness = InvariantCheckWitness()
}

/** Independent I-1..I-10 invariant verifier (`ReadSideProjection.ValidateInvariants`, <= 600 LOC, centralized
  * messages). Any single breach writes `InvariantViolationView(FATAL_HALT)` and halts projection fail-closed.
  */
object InvariantValidator {
  private val ProjectionPhaseTarget: String = "projectionPhase"

  final case class BreachDetail(
      invariantCode: String,
      aggregateType: String,
      aggregateId: String,
      expectedFormula: String,
      actualValuesJson: String
  )

  /** Validates all 10 invariants (`I-1..I-10`) in deterministic fail-closed order. */
  def validate(
      state: ReadSideProjectionState,
      external: InvariantCheckWitness = InvariantCheckWitness.Clean,
      detectedAtMillis: Long = 0L
  ): ProjectionOutcome =
    state.lifecycle match {
      case ProjectionLifecycle.Halted(_) =>
        ProjectionOutcome.Rejected(CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionAlreadyHalted))
      case ProjectionLifecycle.Rebuilding(_, _, _, _) =>
        ProjectionOutcome.Rejected(CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionRebuilding))
      case ProjectionLifecycle.Running =>
        findFirstBreach(state, external) match {
          case None =>
            ProjectionOutcome.SucceededEmpty(state)
          case Some(breach) =>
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

  /** Evaluates invariants `I-1` through `I-10` sequentially and returns the first breach, if any. */
  def findFirstBreach(
      state: ReadSideProjectionState,
      external: InvariantCheckWitness = InvariantCheckWitness.Clean
  ): Option[BreachDetail] =
    InvariantCheckRules
      .checkI1WorkOrderConservation(state)
      .orElse(InvariantCheckRules.checkI2Conwip(state))
      .orElse(checkI3AreaOccupancy(state, external))
      .orElse(checkI4PbSumAndGroupingLotId(state, external))
      .orElse(checkI5AuthGenMonotonic(state, external))
      .orElse(checkI6MultiHoldOrthogonality(state, external))
      .orElse(checkI7DecisionPointNoDefaultSuccess(state, external))
      .orElse(checkI8TimestampsAndIdleAvailable(state, external))
      .orElse(checkI9ActivationAndTombstone(state, external))
      .orElse(checkI10SplitMergeConservation(state))

  // --- I-3: Area occupancy equality, items/bytes caps, and FeedbackAck release isolation ---

  private def checkI3AreaOccupancy(
      state: ReadSideProjectionState,
      external: InvariantCheckWitness
  ): Option[BreachDetail] = {
    val ordered = state.areas.values.toVector.sortBy(_.areaId.value)
    ordered.iterator
      .flatMap(checkSingleAreaI3)
      .nextOption()
      .orElse {
        if (external.feedbackAckReleasedCapacity || state.invariantWitness.feedbackAckReleasedCapacity) {
          Some(
            BreachDetail(
              ReadSideConstants.InvariantI3,
              AggregateKind.EquipmentManagerName,
              ReadSideMessages.AggregateAreasLabel,
              ReadSideMessages.FormulaI3FeedbackAckNoRelease,
              """{"feedbackAckReleasedCapacity":true}"""
            )
          )
        } else None
      }
  }

  private def hasNegativeAreaCounter(area: EquipmentAreaView): Boolean =
    Vector(area.allocatedItems, area.queuedItems, area.inFlightItems, area.usedBytes).exists(_ < 0L)

  private def checkSingleAreaI3(area: EquipmentAreaView): Option[BreachDetail] =
    if (hasNegativeAreaCounter(area)) {
      Some(
        BreachDetail(
          ReadSideConstants.InvariantI3,
          AggregateKind.EquipmentManagerName,
          area.areaId.value,
          ReadSideMessages.FormulaI3AreaNonNegative,
          s"""{"allocated":${area.allocatedItems},"queued":${area.queuedItems},"inFlight":${area.inFlightItems},"usedBytes":${area.usedBytes}}"""
        )
      )
    } else if (area.allocatedItems != area.queuedItems + area.inFlightItems) {
      Some(
        BreachDetail(
          ReadSideConstants.InvariantI3,
          AggregateKind.EquipmentManagerName,
          area.areaId.value,
          ReadSideMessages.FormulaI3AreaOccupancyEq,
          s"""{"allocated":${area.allocatedItems},"queued":${area.queuedItems},"inFlight":${area.inFlightItems}}"""
        )
      )
    } else if (area.maxItems <= 0L || area.allocatedItems > area.maxItems) {
      Some(
        BreachDetail(
          ReadSideConstants.InvariantI3,
          AggregateKind.EquipmentManagerName,
          area.areaId.value,
          ReadSideMessages.FormulaI3AreaMaxItems,
          s"""{"allocated":${area.allocatedItems},"maxItems":${area.maxItems}}"""
        )
      )
    } else if (area.maxBytes <= 0L || area.usedBytes > area.maxBytes) {
      Some(
        BreachDetail(
          ReadSideConstants.InvariantI3,
          AggregateKind.EquipmentManagerName,
          area.areaId.value,
          ReadSideMessages.FormulaI3AreaMaxBytes,
          s"""{"usedBytes":${area.usedBytes},"maxBytes":${area.maxBytes}}"""
        )
      )
    } else {
      None
    }

  // --- I-4: PB row sum == queuedItems, Must-Fix 4, & GroupingLoad lotId ---

  private def activeBatchesForArea(state: ReadSideProjectionState, areaId: AreaId): Vector[ActiveAreaBatchWitness] =
    state.invariantWitness.activeAreaBatches.get(areaId) match {
      case Some(batches) => batches.values.toVector
      case None => Vector.empty
    }

  private def isAreaI4Broken(state: ReadSideProjectionState, area: EquipmentAreaView): Boolean = {
    val hasInvalidBatch = area.queuedBatches.exists(q => q.itemCount <= 0L || q.byteSize < 0L)
    val sumMismatch = area.queuedBatches.map(_.itemCount).sum != area.queuedItems
    val queuedBytes = area.queuedBatches.map(_.byteSize).sum
    val trackedInFlight = activeBatchesForArea(state, area.areaId)
    val hasInvalidTracked = trackedInFlight.exists(b => b.itemCount <= 0L || b.byteSize < 0L)
    val inFlightMismatch = trackedInFlight.map(_.itemCount).sum != area.inFlightItems
    val bytesMismatch = queuedBytes + trackedInFlight.map(_.byteSize).sum != area.usedBytes
    hasInvalidBatch || hasInvalidTracked || sumMismatch || inFlightMismatch || bytesMismatch
  }

  private def checkI4PbSumAndGroupingLotId(
      state: ReadSideProjectionState,
      external: InvariantCheckWitness
  ): Option[BreachDetail] = {
    val badArea = state.areas.values.toVector.sortBy(_.areaId.value).find(isAreaI4Broken(state, _))
    val badLotPb =
      state.lots.values.toVector.sortBy(_.originalLotId.value).find(_.activeProcessBatches.exists(_.itemCount <= 0L))
    badArea
      .map { area =>
        BreachDetail(
          ReadSideConstants.InvariantI4,
          AggregateKind.EquipmentManagerName,
          area.areaId.value,
          ReadSideMessages.FormulaI4AreaQueuedSum,
          s"""{"queuedItems":${area.queuedItems},"pbRowSum":${area.queuedBatches
              .map(_.itemCount)
              .sum},"usedBytes":${area.usedBytes},"queuedBytes":${area.queuedBatches.map(_.byteSize).sum}}"""
        )
      }
      .orElse {
        badLotPb.map { lot =>
          BreachDetail(
            ReadSideConstants.InvariantI4,
            AggregateKind.LotName,
            lot.originalLotId.value,
            ReadSideMessages.FormulaI4LotPositiveBatch,
            s"""{"originalLotId":${ReadSideJsonCodecs.jsonEscape(
                lot.originalLotId.value
              )},"activeBatchCount":${lot.activeProcessBatches.size}}"""
          )
        }
      }
      .orElse {
        if (external.pbSumOrLotIdBroken || state.invariantWitness.pbSumOrLotIdBroken) {
          Some(
            BreachDetail(
              ReadSideConstants.InvariantI4,
              AggregateKind.EquipmentManagerName,
              ReadSideMessages.AggregateGroupingLabel,
              ReadSideMessages.FormulaI4GroupingLotId,
              """{"pbSumOrLotIdBroken":true}"""
            )
          )
        } else None
      }
  }

  // --- I-5: 4-layer authGen monotonic & GEN/TOK isolation ---

  private def hasNegativeGeneration(state: ReadSideProjectionState): Boolean = {
    val cp = state.controlPlane
    cp.systemGeneration < 0L ||
    cp.workOrderGenerations.values.exists(_ < 0L) ||
    cp.lotGenerations.values.exists(_ < 0L) ||
    cp.areaGenerations.values.exists(_ < 0L) ||
    state.invariantWitness.hostStartGenByUnit.values.exists(_.values.exists(_ < 0L)) ||
    state.invariantWitness.hostAuthGenByUnit.values.exists(_.values.exists(_ < 0L)) ||
    state.invariantWitness.areaSyncedGenByScope.values.exists(_.values.exists(_ < 0L))
  }

  private def hasStartGenExceedingAuthGen(state: ReadSideProjectionState): Boolean =
    state.invariantWitness.hostStartGenByUnit.exists { case (eqId, startScopes) =>
      val authScopes = state.invariantWitness.hostAuthGenByUnit.get(eqId) match {
        case Some(m) => m
        case None => Map.empty[String, Long]
      }
      startScopes.exists { case (scopeKey, startGen) =>
        val authGen = authScopes.get(scopeKey) match {
          case Some(v) => math.max(1L, v)
          case None => 1L
        }
        authGen < startGen
      }
    }

  private def checkI5AuthGenMonotonic(
      state: ReadSideProjectionState,
      external: InvariantCheckWitness
  ): Option[BreachDetail] = {
    val negGen = hasNegativeGeneration(state)
    val startGenExceedsAuthGen = hasStartGenExceedingAuthGen(state)
    if (
      negGen || startGenExceedsAuthGen ||
      external.authGenIsolationBroken || state.invariantWitness.authGenIsolationBroken
    ) {
      Some(
        BreachDetail(
          ReadSideConstants.InvariantI5,
          AggregateKind.ControlPlaneName,
          state.controlPlane.singletonId,
          ReadSideMessages.FormulaI5AuthGenMonotonic,
          s"""{"authGenIsolationBroken":true,"startGenExceedsAuthGen":$startGenExceedsAuthGen}"""
        )
      )
    } else None
  }

  // --- I-6..I-9 ---

  private def checkI6MultiHoldOrthogonality(
      state: ReadSideProjectionState,
      external: InvariantCheckWitness
  ): Option[BreachDetail] =
    if (external.multiHoldOrthogonalityBroken || state.invariantWitness.multiHoldOrthogonalityBroken) {
      Some(
        BreachDetail(
          ReadSideConstants.InvariantI6,
          AggregateKind.LotName,
          ReadSideMessages.AggregateLotsLabel,
          ReadSideMessages.FormulaI6MultiHold,
          """{"multiHoldOrthogonalityBroken":true}"""
        )
      )
    } else None

  private def checkI7DecisionPointNoDefaultSuccess(
      state: ReadSideProjectionState,
      external: InvariantCheckWitness
  ): Option[BreachDetail] =
    if (external.decisionPointDefaultSucceeded || state.invariantWitness.decisionPointDefaultSucceeded) {
      Some(
        BreachDetail(
          ReadSideConstants.InvariantI7,
          AggregateKind.LotName,
          ReadSideMessages.AggregateDecisionPointsLabel,
          ReadSideMessages.FormulaI7DecisionNoDefault,
          """{"decisionPointDefaultSucceeded":true}"""
        )
      )
    } else None

  private def checkI8TimestampsAndIdleAvailable(
      state: ReadSideProjectionState,
      external: InvariantCheckWitness
  ): Option[BreachDetail] = {
    val badUnit = state.areas.values.flatMap(_.units).find(isHostUnitInvalid)
    badUnit
      .map { u =>
        BreachDetail(
          ReadSideConstants.InvariantI8,
          AggregateKind.EquipmentHostName,
          u.equipmentId.value,
          ReadSideMessages.FormulaI8UnitIdleAvailable,
          s"""{"executionState":${ReadSideJsonCodecs.jsonEscape(u.executionState)},"occupancyPhase":${ReadSideJsonCodecs
              .jsonEscape(u.occupancyPhase)},"pendingOutboxCount":${u.pendingOutboxCount}}"""
        )
      }
      .orElse {
        if (external.threeTimestampOrIdleBroken || state.invariantWitness.threeTimestampOrIdleBroken) {
          Some(
            BreachDetail(
              ReadSideConstants.InvariantI8,
              AggregateKind.EquipmentHostName,
              ReadSideMessages.AggregateHostsLabel,
              ReadSideMessages.FormulaI8ThreeTimestamp,
              """{"threeTimestampOrIdleBroken":true}"""
            )
          )
        } else None
      }
  }

  private def isHostUnitInvalid(u: EquipmentUnitRow): Boolean = {
    val nonIdleAvailable =
      u.executionState != ReadSideConstants.ExecIdle && u.occupancyPhase == ReadSideConstants.OccAvailable
    nonIdleAvailable || isAnchorInvalid(u.lastProvenanceAnchor) || isOccupiedUnitInvalid(u) || u.pendingOutboxCount < 0
  }

  private def isAnchorInvalid(anchorOpt: Option[ProvenanceAnchorDto]): Boolean = anchorOpt match {
    case None => false
    case Some(a) =>
      val departedBeforeEntered = a.departedAtMillis match {
        case Some(d) => d < a.enteredAtMillis
        case None => false
      }
      a.enteredAtMillis <= 0L || a.equipmentAreaBatchId.value.trim.isEmpty || departedBeforeEntered
  }

  private def isOccupiedUnitInvalid(u: EquipmentUnitRow): Boolean =
    u.occupancyPhase != ReadSideConstants.OccAvailable && (u.taskRunEpoch <= 0L || (u.activeAreaBatchId match {
      case Some(eab) => eab.value.trim.isEmpty
      case None => true
    }))

  private def checkI9ActivationAndTombstone(
      state: ReadSideProjectionState,
      external: InvariantCheckWitness
  ): Option[BreachDetail] = {
    val duplicateActivationKey = state.workOrders.values
      .filter(_.activationKey.nonEmpty)
      .groupBy(_.activationKey)
      .exists { case (_, wos) => wos.size > 1 }
    if (
      duplicateActivationKey || external.activationOrTombstoneBroken ||
      state.invariantWitness.activationOrTombstoneBroken
    ) {
      Some(
        BreachDetail(
          ReadSideConstants.InvariantI9,
          AggregateKind.WorkOrderName,
          ReadSideMessages.AggregateWorkOrdersLabel,
          ReadSideMessages.FormulaI9ActivationTombstone,
          s"""{"activationOrTombstoneBroken":true,"duplicateActivationKey":$duplicateActivationKey}"""
        )
      )
    } else None
  }

  // --- I-10: Split-merge branch conservation ---

  private def checkI10SplitMergeConservation(state: ReadSideProjectionState): Option[BreachDetail] = {
    val orderedLots = state.lots.values.toVector.sortBy(_.originalLotId.value)
    val byLot = state.branches.values.filter(_.countsTowardConservation).toVector.groupBy(_.originalLotId)
    orderedLots.iterator
      .flatMap(lot =>
        checkSingleLotI10(lot, byLot.get(lot.originalLotId) match { case Some(v) => v; case None => Vector.empty })
      )
      .nextOption()
  }

  private def checkSingleLotI10(lot: LotView, conservedBranches: Vector[BranchView]): Option[BreachDetail] = {
    val liveItems = conservedBranches.filter(_.isLiveStatus).map(_.itemCount).sum
    val termItems = conservedBranches.filter(_.isTerminalStatus).map(_.itemCount).sum
    val liveAmt = conservedBranches.filter(_.isLiveStatus).map(_.amountMinor).sum
    val termAmt = conservedBranches.filter(_.isTerminalStatus).map(_.amountMinor).sum
    if (
      InvariantCheckRules.hasNegativeLotCounters(lot) || conservedBranches
        .exists(b => b.itemCount < 0L || b.amountMinor < 0L)
    ) {
      Some(
        BreachDetail(
          ReadSideConstants.InvariantI10,
          AggregateKind.LotName,
          lot.originalLotId.value,
          ReadSideMessages.FormulaI10NonNegative,
          s"""{"lotTotalItems":${lot.totalItems},"lotTotalAmountMinor":${lot.totalAmountMinor}}"""
        )
      )
    } else if (liveItems + termItems != lot.totalItems) {
      Some(
        BreachDetail(
          ReadSideConstants.InvariantI10,
          AggregateKind.LotName,
          lot.originalLotId.value,
          ReadSideMessages.FormulaI10ItemsEq,
          s"""{"liveItems":$liveItems,"terminalItems":$termItems,"lotTotalItems":${lot.totalItems}}"""
        )
      )
    } else if (liveAmt + termAmt != lot.totalAmountMinor) {
      Some(
        BreachDetail(
          ReadSideConstants.InvariantI10,
          AggregateKind.LotName,
          lot.originalLotId.value,
          ReadSideMessages.FormulaI10AmountEq,
          s"""{"liveAmountMinor":$liveAmt,"terminalAmountMinor":$termAmt,"lotTotalAmountMinor":${lot.totalAmountMinor}}"""
        )
      )
    } else if (
      termItems != lot.completedItems + lot.failedItems || termAmt != lot.completedAmountMinor + lot.failedAmountMinor
    ) {
      Some(
        BreachDetail(
          ReadSideConstants.InvariantI10,
          AggregateKind.LotName,
          lot.originalLotId.value,
          ReadSideMessages.FormulaI10TerminalSettledEq,
          s"""{"terminalItems":$termItems,"settledItems":${lot.completedItems + lot.failedItems},"terminalAmountMinor":$termAmt,"settledAmountMinor":${lot.completedAmountMinor + lot.failedAmountMinor}}"""
        )
      )
    } else None
  }
}

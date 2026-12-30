package net.imadz.monarch.persistence.readside

import net.imadz.monarch.domain._
import net.imadz.monarch.persistence.custody.{
  ConveyanceUnitId,
  CustodyEntryId,
  CustodyLocationRef,
  CustodyPartitionId,
  CustodyPoolId,
  CustodyPoolPhaseNames,
  CustodyReBatchPhaseNames,
  CustodyReservationId,
  CustodySlotId,
  CustodySlotStateNames,
  CustodyZoneKind,
  DeliveryTransferStageNames,
  DwellAlertLevel,
  ReBatchId,
  ReBatchVerificationStatusNames,
  TransferDestBindingNames,
  TransferId,
  TransferVerificationStatusNames
}
import org.scalatest.funsuite.AnyFunSuite
import scala.concurrent.duration._

/** Companion runtime hardening suite (`R-14` Single-Field Perturbation Tables, `R-27` / `R-38` spec-size split)
  * covering `SpatialConservationValidator`, `SpatialConservationHelper`, `SpatialPoolStructuralChecks`,
  * `ReadSideJsonCodecValidators`, and `ReadSideQueryHandler` rebuilding summary semantics.
  */
final class ReadSideSpatialHelperHardeningSpec extends AnyFunSuite {

  private val BaseTs: Long = 1700004000000L
  private val Wo1: WorkOrderId = WorkOrderId("wo-sh-01")
  private val Wo2: WorkOrderId = WorkOrderId("wo-sh-02")
  private val Orig1: OriginalLotId = OriginalLotId("orig-sh-01")
  private val Lot1: LotId = LotId("lot-sh-01")
  private val Lot2: LotId = LotId("lot-sh-02")
  private val Area1: AreaId = AreaId("area-sh-01")
  private val Eq1: EquipmentId = EquipmentId("eq-sh-01")
  private val Eq2: EquipmentId = EquipmentId("eq-sh-02")
  private val Eab1: EquipmentAreaBatchId = EquipmentAreaBatchId("eab-sh-01")
  private val Eab2: EquipmentAreaBatchId = EquipmentAreaBatchId("eab-sh-02")
  private val Node1: NodeId = NodeId("node-sh-01")
  private val Tok1: ExecutionTokenId = ExecutionTokenId("tok-sh-01")
  private val Pb1: ProcessBatchId = ProcessBatchId("pb-sh-01")
  private val Pb2: ProcessBatchId = ProcessBatchId("pb-sh-02")
  private val PbSide: ProcessBatchId = ProcessBatchId("pb-sh-side")
  private val PbTgt: ProcessBatchId = ProcessBatchId("pb-sh-tgt")
  private val Pool1: CustodyPoolId = CustodyPoolId("pool-sh-01")
  private val Part1: CustodyPartitionId = CustodyPartitionId("part-sh-1")
  private val Part2: CustodyPartitionId = CustodyPartitionId("part-sh-2")
  private val Slot1: CustodySlotId = CustodySlotId("slot-sh-1")
  private val Slot2: CustodySlotId = CustodySlotId("slot-sh-2")
  private val Slot3: CustodySlotId = CustodySlotId("slot-sh-3")
  private val Res1: CustodyReservationId = CustodyReservationId("res-sh-1")
  private val Res2: CustodyReservationId = CustodyReservationId("res-sh-2")
  private val Res3: CustodyReservationId = CustodyReservationId("res-sh-3")
  private val Entry1: CustodyEntryId = CustodyEntryId("ent-sh-1")
  private val Entry2: CustodyEntryId = CustodyEntryId("ent-sh-2")
  private val Xfer1: TransferId = TransferId("xfer-sh-01")
  private val Rb1: ReBatchId = ReBatchId("rb-sh-01")
  private val StoreErr: Either[RejectCode, Nothing] =
    Left(CoreRejectCodes.harmless(ReadSideRejectCodes.StoreFailure))

  private def sampleWorkOrder(woId: WorkOrderId, inFlightItems: Long, inFlightAmt: Long): WorkOrderView =
    WorkOrderView(
      workOrderId = woId,
      activationKey = s"act-${woId.value}",
      paramFingerprint = "fp-1",
      parentActivationKey = None,
      phase = ReadSideConstants.PhaseActive,
      terminalReceiptRef = None,
      totalRegisteredItems = inFlightItems,
      scannedItems = inFlightItems,
      unscannedItems = 0L,
      dispatchedItems = inFlightItems,
      businessRejectedItems = 0L,
      completedItems = 0L,
      failedItems = 0L,
      uncertainHeldItems = 0L,
      inFlightItems = inFlightItems,
      pendingBreakpointItems = 0L,
      totalRegisteredAmountMinor = inFlightAmt,
      scannedAmountMinor = inFlightAmt,
      unscannedAmountMinor = 0L,
      dispatchedAmountMinor = inFlightAmt,
      businessRejectedAmountMinor = 0L,
      completedAmountMinor = 0L,
      failedAmountMinor = 0L,
      uncertainHeldAmountMinor = 0L,
      inFlightAmountMinor = inFlightAmt,
      pendingBreakpointAmountMinor = 0L,
      conwipMaxInFlightItems = 1000L,
      conwipMaxInFlightBytes = Some(10000L),
      conwipActiveWipBytes = 100L,
      feederCursorSortKey = "k-1",
      feederCursorEpoch = 1L,
      feederBlockedBy = ReadSideConstants.FeederBlockedNone,
      updatedAtMillis = BaseTs,
      lastGlobalSeq = 1L
    )

  private def sampleLot(batches: Vector[ProcessBatchRow]): LotView =
    LotView(
      workOrderId = Wo1,
      originalLotId = Orig1,
      lotId = Lot1,
      lotPhase = ReadSideConstants.PhaseActive,
      totalItems = 10L,
      totalAmountMinor = 500L,
      completedItems = 0L,
      failedItems = 0L,
      uncertainItems = 0L,
      inFlightItems = 10L,
      pendingBreakpointItems = 0L,
      completedAmountMinor = 0L,
      failedAmountMinor = 0L,
      uncertainAmountMinor = 0L,
      inFlightAmountMinor = 500L,
      pendingBreakpointAmountMinor = 0L,
      awaitingToken = false,
      activeHolds = Vector.empty,
      activeNodes = Set(Node1),
      activeProcessBatches = batches,
      pendingBreakpoints = Vector.empty,
      historySummary = Map.empty,
      updatedAtMillis = BaseTs,
      lastGlobalSeq = 1L
    )

  private def sampleArea(
      queued: Vector[AreaQueuedBatchRow] = Vector.empty,
      units: Vector[EquipmentUnitRow] = Vector.empty
  ): EquipmentAreaView =
    EquipmentAreaView(
      areaId = Area1,
      maxItems = 100L,
      maxBytes = 10000L,
      maxBatchItems = 50L,
      maxConcurrentBatches = 4,
      allocatedItems = 0L,
      queuedItems = 0L,
      inFlightItems = 0L,
      usedBytes = 0L,
      queuedBatches = queued,
      units = units,
      updatedAtMillis = BaseTs,
      lastGlobalSeq = 1L
    )

  private def sampleUnit(
      eqId: EquipmentId,
      exec: String,
      occ: String,
      eab: Option[EquipmentAreaBatchId]
  ): EquipmentUnitRow =
    EquipmentUnitRow(
      equipmentId = eqId,
      areaId = Area1,
      executionState = exec,
      occupancyPhase = occ,
      activeAreaBatchId = eab,
      taskRunEpoch = 1L,
      transitionEpoch = 0L,
      externalTicketRef = None,
      heartbeatLost = false,
      heartbeatLostReason = None,
      verificationRequired = false,
      verificationReason = None,
      keepAliveAlert = false,
      pendingOutboxCount = 0,
      lastProvenanceAnchor = None
    )

  private def basePoolView(
      maxSlots: Long = 4L,
      maxItems: Long = 100L,
      parts: Vector[CustodyPartitionRow] = Vector(
        CustodyPartitionRow(Part1, 2L, 50L, 0L, 0L, 0L, 0L, 0L, 0L),
        CustodyPartitionRow(Part2, 2L, 50L, 0L, 0L, 0L, 0L, 0L, 0L)
      ),
      entries: Vector[CustodyEntryRow] = Vector.empty
  ): CustodyPoolView =
    CustodyPoolView(
      poolId = Pool1,
      zoneKind = CustodyZoneKind.AreaStaging.name,
      boundAreaId = Some(Area1),
      poolPhase = CustodyPoolPhaseNames.Active,
      maxBatchSlots = maxSlots,
      maxTotalItems = maxItems,
      occupiedSlots = 0L,
      reservedSlots = 0L,
      occupiedItems = 0L,
      reservedItems = 0L,
      occupiedAmountMinor = 0L,
      reservedAmountMinor = 0L,
      partitions = parts,
      entries = entries,
      updatedAtMillis = BaseTs,
      lastGlobalSeq = 1L,
      auditOperatorId = Some("op-1"),
      auditReason = Some("init")
    )

  private def baseTransferView(stage: String = DeliveryTransferStageNames.Planned): DeliveryTransferView =
    DeliveryTransferView(
      transferId = Xfer1,
      processBatchId = Pb1,
      workOrderId = Wo1,
      lotId = Lot1,
      itemCount = 10L,
      amountMinor = 500L,
      custodyStage = stage,
      destBinding = TransferDestBindingNames.Reserved,
      verificationStatus = TransferVerificationStatusNames.Clear,
      sourceLocation = CustodyLocationRef("pool-src"),
      destLocation = CustodyLocationRef(Pool1.value),
      reservationId = Some(Res1),
      leaseExpiresAtMillis = Some(BaseTs + 5000L),
      attemptEpoch = 1L,
      divertCount = 0L,
      conveyanceUnitId = Some(ConveyanceUnitId("conv-1")),
      faultReason = None,
      resolution = None,
      updatedAtMillis = BaseTs,
      lastGlobalSeq = 1L
    )

  private def baseReBatchView(srcAmt: Long = 500L, tgtAmt: Long = 0L): CustodyReBatchView =
    CustodyReBatchView(
      reBatchId = Rb1,
      workOrderId = Wo1,
      lotId = Lot1,
      reBatchPhase = CustodyReBatchPhaseNames.LockingSources,
      verificationStatus = ReBatchVerificationStatusNames.Clear,
      sourceProcessBatchIds = Vector(Pb1),
      targetProcessBatchIds = Vector(PbTgt),
      sourceItemsTotal = 10L,
      targetItemsTotal = 0L,
      sourceAmountMinorTotal = srcAmt,
      targetAmountMinorTotal = tgtAmt,
      lineageReceiptId = None,
      faultReason = None,
      resolution = None,
      updatedAtMillis = BaseTs,
      lastGlobalSeq = 1L
    )

  private def validWitness(): SpatialConservationWitness =
    SpatialConservationWitness(
      spatialEquipmentQueuedItems = 0L,
      spatialEquipmentActiveItems = 0L,
      spatialCustodyPoolItems = 10L,
      spatialInTransitItems = 0L,
      spatialEquipmentQueuedAmountMinor = 0L,
      spatialEquipmentActiveAmountMinor = 0L,
      spatialCustodyPoolAmountMinor = 500L,
      spatialInTransitAmountMinor = 0L,
      activeBatchLocationCount = 1L,
      poolMaxBatchSlots = 4L,
      poolMaxTotalItems = 40L,
      poolOccupiedSlots = 1L,
      poolReservedSlots = 1L,
      poolOccupiedItems = 10L,
      poolReservedItems = 5L,
      poolOccupiedAmountMinor = 500L,
      poolReservedAmountMinor = 100L,
      allPoolsOccupiedItems = 10L,
      allPoolsOccupiedAmountMinor = 500L,
      poolPartitionMaxBatchSlots = 2L,
      poolPartitionMaxTotalItems = 20L,
      poolPartitionOccupiedSlots = 1L,
      poolPartitionReservedSlots = 1L,
      poolPartitionOccupiedItems = 10L,
      poolPartitionReservedItems = 5L,
      poolPartitionOccupiedAmountMinor = 500L,
      poolPartitionReservedAmountMinor = 100L,
      inTransitTransferItems = 0L,
      inTransitTransferAmountMinor = 0L,
      sourceSlotReleasedForInTransit = true,
      sideBranchExcludedFromSpatial = true
    )

  test("SpatialConservationValidator: 31-field R-14 Single-Field Perturbation Table & computeSummary") {
    val stOk = ReadSideProjectionState(workOrders = Map(Wo1 -> sampleWorkOrder(Wo1, 10L, 500L)))
    val baseW = validWitness()
    assert(SpatialConservationValidator.validate(stOk, baseW, BaseTs) == ProjectionOutcome.SucceededEmpty(stOk))

    def assertHaltsI11(st: ReadSideProjectionState, w: SpatialConservationWitness, expectedFormula: String): Unit =
      SpatialConservationValidator.validate(st, w, BaseTs) match {
        case ProjectionOutcome.Transitioned("projectionPhase", "Halted", next) =>
          assert(next.lifecycle == ProjectionLifecycle.Halted(HaltCause.InvariantViolation))
          assert(next.violations.last.invariantCode == ReadSideConstants.InvariantI11)
          assert(next.violations.last.expectedFormula == expectedFormula)
        case other =>
          fail(s"Expected Halted I-11 ($expectedFormula) but got $other")
      }

    val negCases = Vector(
      baseW.copy(spatialEquipmentQueuedItems = -1L),
      baseW.copy(spatialEquipmentActiveItems = -1L),
      baseW.copy(spatialCustodyPoolItems = -1L),
      baseW.copy(spatialInTransitItems = -1L),
      baseW.copy(spatialEquipmentQueuedAmountMinor = -1L),
      baseW.copy(spatialEquipmentActiveAmountMinor = -1L),
      baseW.copy(spatialCustodyPoolAmountMinor = -1L),
      baseW.copy(spatialInTransitAmountMinor = -1L)
    )
    negCases.foreach(w => assertHaltsI11(stOk, w, ReadSideMessages.FormulaI11NonNegativeSpatial))

    assertHaltsI11(stOk, baseW.copy(spatialEquipmentQueuedItems = Long.MaxValue), ReadSideMessages.FormulaI11WipParity)
    assertHaltsI11(
      stOk,
      baseW.copy(spatialEquipmentQueuedAmountMinor = Long.MaxValue),
      ReadSideMessages.FormulaI11WipParity
    )
    assertHaltsI11(stOk, baseW.copy(spatialEquipmentQueuedItems = 1L), ReadSideMessages.FormulaI11WipParity)
    assertHaltsI11(stOk, baseW.copy(spatialEquipmentQueuedAmountMinor = 1L), ReadSideMessages.FormulaI11WipParity)
    val stWoItemsOv = ReadSideProjectionState(
      workOrders = Map(Wo1 -> sampleWorkOrder(Wo1, Long.MaxValue, 250L), Wo2 -> sampleWorkOrder(Wo2, 1L, 250L))
    )
    assertHaltsI11(stWoItemsOv, baseW, ReadSideMessages.FormulaI11WipParity)
    val stWoAmtOv = ReadSideProjectionState(
      workOrders = Map(Wo1 -> sampleWorkOrder(Wo1, 5L, Long.MaxValue), Wo2 -> sampleWorkOrder(Wo2, 5L, 1L))
    )
    assertHaltsI11(stWoAmtOv, baseW, ReadSideMessages.FormulaI11WipParity)

    val poolGlobalBadCases = Vector(
      baseW.copy(poolMaxBatchSlots = 0L),
      baseW.copy(poolMaxTotalItems = 0L),
      baseW.copy(poolOccupiedSlots = -1L),
      baseW.copy(poolOccupiedAmountMinor = -1L),
      baseW.copy(poolReservedAmountMinor = -1L),
      baseW.copy(poolOccupiedSlots = 4L),
      baseW.copy(poolOccupiedItems = 36L),
      baseW.copy(poolOccupiedItems = 11L),
      baseW.copy(allPoolsOccupiedItems = 11L),
      baseW.copy(poolOccupiedAmountMinor = 501L),
      baseW.copy(allPoolsOccupiedAmountMinor = 501L)
    )
    poolGlobalBadCases.foreach(w => assertHaltsI11(stOk, w, ReadSideMessages.FormulaI11PoolDualCaps))

    val poolPartBadCases = Vector(
      baseW.copy(poolPartitionMaxBatchSlots = 0L),
      baseW.copy(poolPartitionMaxTotalItems = 0L),
      baseW.copy(poolPartitionOccupiedSlots = -1L),
      baseW.copy(poolPartitionOccupiedAmountMinor = -1L),
      baseW.copy(poolPartitionReservedAmountMinor = -1L),
      baseW.copy(poolPartitionMaxBatchSlots = 5L),
      baseW.copy(poolPartitionMaxTotalItems = 41L),
      baseW.copy(poolPartitionOccupiedSlots = 2L, poolOccupiedSlots = 2L),
      baseW.copy(poolPartitionOccupiedItems = 10L, poolPartitionReservedItems = 11L, poolReservedItems = 11L),
      baseW.copy(poolPartitionOccupiedSlots = 2L, poolPartitionMaxBatchSlots = 3L),
      baseW.copy(poolPartitionReservedSlots = 2L, poolPartitionMaxBatchSlots = 3L),
      baseW.copy(poolPartitionOccupiedItems = 11L),
      baseW.copy(poolPartitionReservedItems = 6L),
      baseW.copy(poolPartitionOccupiedAmountMinor = 501L),
      baseW.copy(poolPartitionReservedAmountMinor = 101L)
    )
    poolPartBadCases.foreach(w => assertHaltsI11(stOk, w, ReadSideMessages.FormulaI11PoolDualCaps))

    val inTransitBadCases = Vector(
      baseW.copy(inTransitTransferItems = 1L),
      baseW.copy(inTransitTransferAmountMinor = 1L),
      baseW.copy(sourceSlotReleasedForInTransit = false)
    )
    inTransitBadCases.foreach(w => assertHaltsI11(stOk, w, ReadSideMessages.FormulaI11InTransitParity))

    val i1Viol = InvariantViolationView(
      "v1",
      ReadSideConstants.InvariantI1,
      ReadSideConstants.FatalHaltSeverity,
      1L,
      "WorkOrder",
      Wo1.value,
      "f",
      "{}",
      BaseTs,
      projectionHalted = false
    )
    val i11Viol = i1Viol.copy(violationId = "v2", invariantCode = ReadSideConstants.InvariantI11)
    assert(
      SpatialConservationValidator.computeSummary(ReadSideProjectionState(violations = Vector(i1Viol))).i11Status ==
        ReadSideApiConstants.InvariantStatusPass
    )
    assert(
      SpatialConservationValidator.computeSummary(ReadSideProjectionState(violations = Vector(i11Viol))).i11Status ==
        ReadSideApiConstants.InvariantStatusFailHalted
    )
    assert(
      SpatialConservationValidator
        .computeSummary(ReadSideProjectionState(lifecycle = ProjectionLifecycle.Halted(HaltCause.UnknownEventType)))
        .i11Status == ReadSideApiConstants.InvariantStatusFailHalted
    )
    val badXferState =
      ReadSideProjectionState(deliveryTransfers = Map(Xfer1 -> baseTransferView().copy(itemCount = 0L)))
    assert(
      SpatialConservationValidator.computeSummary(badXferState).i11Status ==
        ReadSideApiConstants.InvariantStatusFailHalted
    )
  }

  test("SpatialConservationHelper & SpatialPoolStructuralChecks: side-branch, overflow, deposit & structural checks") {
    assert(SpatialConservationHelper.withinCap(2L, 1L, 3L))
    assert(!SpatialConservationHelper.withinCap(3L, 1L, 3L))
    assert(SpatialConservationHelper.nonNeg6(0L, 0L, 0L, 0L, 0L, 0L))
    val neg6Cases = Vector(
      (-1L, 0L, 0L, 0L, 0L, 0L),
      (0L, -1L, 0L, 0L, 0L, 0L),
      (0L, 0L, -1L, 0L, 0L, 0L),
      (0L, 0L, 0L, -1L, 0L, 0L),
      (0L, 0L, 0L, 0L, -1L, 0L),
      (0L, 0L, 0L, 0L, 0L, -1L)
    )
    neg6Cases.foreach { case (a, b, c, d, e, f) => assert(!SpatialConservationHelper.nonNeg6(a, b, c, d, e, f)) }

    val pbMainRow = ProcessBatchRow(
      Pb1,
      Node1,
      Some(Area1),
      10L,
      500L,
      Tok1,
      isDecisionPoint = false,
      countsTowardConservation = true
    )
    val pbSideRow = ProcessBatchRow(
      PbSide,
      Node1,
      Some(Area1),
      4L,
      200L,
      Tok1,
      isDecisionPoint = false,
      countsTowardConservation = false
    )
    val pb2Row =
      ProcessBatchRow(Pb2, Node1, Some(Area1), 5L, 100L, Tok1, isDecisionPoint = false, countsTowardConservation = true)
    val sideLot = sampleLot(Vector(pbMainRow, pbSideRow))

    val occMainP1 = CustodyEntryRow(
      Slot1,
      Part1,
      Pb1,
      Wo1,
      Lot1,
      Orig1,
      Some(Entry1),
      Res1,
      10L,
      500L,
      CustodySlotStateNames.Occupied,
      DwellAlertLevel.NoneName,
      Some(BaseTs),
      None
    )
    val occSideP1 = CustodyEntryRow(
      Slot2,
      Part1,
      PbSide,
      Wo1,
      Lot1,
      Orig1,
      Some(Entry2),
      Res2,
      4L,
      200L,
      CustodySlotStateNames.Occupied,
      DwellAlertLevel.NoneName,
      Some(BaseTs),
      None
    )
    val resP2 = CustodyEntryRow(
      Slot3,
      Part2,
      Pb2,
      Wo1,
      Lot1,
      Orig1,
      None,
      Res3,
      3L,
      50L,
      CustodySlotStateNames.Reserved,
      DwellAlertLevel.NoneName,
      None,
      Some(BaseTs + 5000L)
    )
    val multiPool = basePoolView(
      maxSlots = 5L,
      maxItems = 50L,
      parts = Vector(
        CustodyPartitionRow(Part1, 3L, 30L, 2L, 0L, 14L, 0L, 700L, 0L),
        CustodyPartitionRow(Part2, 2L, 20L, 0L, 1L, 0L, 3L, 0L, 50L)
      ),
      entries = Vector(occMainP1, occSideP1, resP2)
    ).copy(
      occupiedSlots = 2L,
      reservedSlots = 1L,
      occupiedItems = 14L,
      reservedItems = 3L,
      occupiedAmountMinor = 700L,
      reservedAmountMinor = 50L
    )
    val stMulti = ReadSideProjectionState(
      workOrders = Map(Wo1 -> sampleWorkOrder(Wo1, 10L, 500L)),
      lots = Map(Orig1 -> sideLot),
      custodyPools = Map(Pool1 -> multiPool),
      deliveryTransfers = Map(Xfer1 -> baseTransferView(DeliveryTransferStageNames.Planned))
    )
    val wMulti = SpatialConservationHelper.deriveWitnessFromState(stMulti)
    assert(wMulti.sourceSlotReleasedForInTransit)
    assert(wMulti.poolOccupiedItems == 10L && wMulti.poolOccupiedAmountMinor == 500L)
    assert(wMulti.poolPartitionOccupiedItems == 10L && wMulti.poolPartitionOccupiedAmountMinor == 500L)
    assert(wMulti.allPoolsOccupiedItems == 10L && wMulti.allPoolsOccupiedAmountMinor == 500L)
    assert(wMulti.activeBatchLocationCount == 1L)

    assert(SpatialConservationHelper.deriveWitnessFromState(ReadSideProjectionState()).activeBatchLocationCount == 1L)
    val stMissingOne = stMulti.copy(lots = Map(Orig1 -> sampleLot(Vector(pbMainRow, pb2Row))))
    assert(SpatialConservationHelper.deriveWitnessFromState(stMissingOne).activeBatchLocationCount == 0L)

    val queuedPb2 = AreaQueuedBatchRow(Pb2, Wo1, Lot1, 5L, 10L, Some(Orig1), BaseTs, 100L)
    val queuedSide = AreaQueuedBatchRow(PbSide, Wo1, Lot1, 4L, 10L, Some(Orig1), BaseTs, 200L)
    val stDupOne = stMissingOne.copy(
      areas = Map(Area1 -> sampleArea(queued = Vector(queuedPb2, queuedSide))),
      deliveryTransfers = Map(Xfer1 -> baseTransferView(DeliveryTransferStageNames.InTransit))
    )
    assert(SpatialConservationHelper.deriveWitnessFromState(stDupOne).activeBatchLocationCount == 2L)
    assert(!SpatialConservationHelper.deriveWitnessFromState(stDupOne).sourceSlotReleasedForInTransit)

    val stQueuedMix =
      ReadSideProjectionState(
        lots = Map(Orig1 -> sideLot),
        areas = Map(Area1 -> sampleArea(queued = Vector(queuedPb2, queuedSide)))
      )
    assert(
      SpatialConservationHelper
        .computeSummaryTotalsOpt(stQueuedMix)
        .map(s => (s.equipmentQueuedItems, s.equipmentQueuedAmountMinor)) ==
        Some((5L, 100L))
    )

    val unitOcc = sampleUnit(Eq1, ReadSideConstants.ExecRunning, ReadSideConstants.OccOccupied, Some(Eab1))
    val unitPc = sampleUnit(Eq2, ReadSideConstants.ExecIdle, ReadSideConstants.OccPostConditioning, Some(Eab2))
    val stEqActive = ReadSideProjectionState(
      lots = Map(Orig1 -> sideLot),
      areas = Map(Area1 -> sampleArea(units = Vector(unitOcc, unitPc))),
      invariantWitness = InvariantWitnessState(
        activeAreaBatches = Map(
          Area1 -> Map(
            Eab1 -> ActiveAreaBatchWitness(
              8L,
              10L,
              heldForVerification = false,
              Vector(PbSide, Pb1),
              400L,
              Vector.empty
            ),
            Eab2 -> ActiveAreaBatchWitness(6L, 10L, heldForVerification = false, Vector(Pb2), 300L, Vector.empty)
          )
        )
      )
    )
    assert(SpatialConservationHelper.computeSummaryTotalsOpt(stEqActive).map(_.equipmentActiveItems) == Some(8L))
    val stEqAllSide = stEqActive.copy(
      invariantWitness = InvariantWitnessState(
        activeAreaBatches = Map(
          Area1 -> Map(
            Eab1 -> ActiveAreaBatchWitness(8L, 10L, heldForVerification = false, Vector(PbSide), 400L, Vector.empty)
          )
        )
      )
    )
    assert(SpatialConservationHelper.computeSummaryTotalsOpt(stEqAllSide).map(_.equipmentActiveItems) == Some(0L))
    val stEqEmptyPbs = stEqActive.copy(
      invariantWitness = InvariantWitnessState(
        activeAreaBatches = Map(
          Area1 -> Map(
            Eab1 -> ActiveAreaBatchWitness(8L, 10L, heldForVerification = false, Vector.empty, 400L, Vector.empty)
          )
        )
      )
    )
    assert(SpatialConservationHelper.computeSummaryTotalsOpt(stEqEmptyPbs).map(_.equipmentActiveItems) == Some(8L))

    val depToArea =
      baseTransferView(DeliveryTransferStageNames.Depositing).copy(destLocation = CustodyLocationRef(Area1.value))
    val exactQueued = AreaQueuedBatchRow(Pb1, Wo1, Lot1, 10L, 10L, Some(Orig1), BaseTs, 500L)
    def inTransitWithQueued(q: AreaQueuedBatchRow): Option[Long] =
      SpatialConservationHelper
        .computeSummaryTotalsOpt(
          ReadSideProjectionState(
            areas = Map(Area1 -> sampleArea(queued = Vector(q))),
            deliveryTransfers = Map(Xfer1 -> depToArea)
          )
        )
        .map(_.inTransitItems)
    assert(inTransitWithQueued(exactQueued) == Some(0L))
    val mismatchedQueuedCases = Vector(
      exactQueued.copy(processBatchId = Pb2),
      exactQueued.copy(workOrderId = Wo2),
      exactQueued.copy(lotId = Lot2),
      exactQueued.copy(itemCount = 9L),
      exactQueued.copy(amountMinor = 499L)
    )
    mismatchedQueuedCases.foreach(q => assert(inTransitWithQueued(q) == Some(10L)))

    val xferInTransit = baseTransferView(DeliveryTransferStageNames.InTransit)
    val stOnlyActiveEq = ReadSideProjectionState(
      deliveryTransfers = Map(Xfer1 -> xferInTransit),
      invariantWitness = InvariantWitnessState(
        activeAreaBatches = Map(
          Area1 -> Map(
            Eab1 -> ActiveAreaBatchWitness(10L, 10L, heldForVerification = false, Vector(Pb1), 500L, Vector.empty)
          )
        )
      )
    )
    val stOnlyQueuedEq = ReadSideProjectionState(
      deliveryTransfers = Map(Xfer1 -> xferInTransit),
      areas = Map(Area1 -> sampleArea(queued = Vector(queuedPb2, exactQueued)))
    )
    val stOnlyPoolRes = ReadSideProjectionState(
      deliveryTransfers = Map(Xfer1 -> xferInTransit),
      custodyPools = Map(
        Pool1 -> basePoolView(entries = Vector(resP2.copy(processBatchId = Pb1)))
          .copy(reservedSlots = 1L, reservedItems = 3L, reservedAmountMinor = 50L)
      )
    )
    assert(
      SpatialConservationHelper.findStructuralBreach(stOnlyActiveEq).map(_.expectedFormula) ==
        Some(ReadSideMessages.FormulaI11InTransitParity)
    )
    assert(
      SpatialConservationHelper.findStructuralBreach(stOnlyQueuedEq).map(_.expectedFormula) ==
        Some(ReadSideMessages.FormulaI11InTransitParity)
    )
    assert(
      SpatialConservationHelper.findStructuralBreach(stOnlyPoolRes).map(_.expectedFormula) !=
        Some(ReadSideMessages.FormulaI11InTransitParity)
    )

    assert(
      SpatialConservationHelper
        .findStructuralBreach(
          ReadSideProjectionState(deliveryTransfers =
            Map(Xfer1 -> baseTransferView().copy(itemCount = 0L, amountMinor = 0L))
          )
        )
        .map(_.expectedFormula) == Some(ReadSideMessages.FormulaI11NonNegativeSpatial)
    )
    assert(
      SpatialConservationHelper
        .findStructuralBreach(
          ReadSideProjectionState(deliveryTransfers =
            Map(Xfer1 -> baseTransferView().copy(itemCount = 1L, amountMinor = -1L))
          )
        )
        .map(_.expectedFormula) == Some(ReadSideMessages.FormulaI11NonNegativeSpatial)
    )
    assert(
      SpatialConservationHelper.findStructuralBreach(
        ReadSideProjectionState(deliveryTransfers =
          Map(Xfer1 -> baseTransferView().copy(itemCount = 1L, amountMinor = 0L))
        )
      ) == None
    )

    val validZeroAmtRb = baseReBatchView(srcAmt = 0L, tgtAmt = 0L)
    assert(
      SpatialConservationHelper.findStructuralBreach(
        ReadSideProjectionState(custodyReBatches = Map(Rb1 -> validZeroAmtRb))
      ) ==
        None
    )
    val badRbCases = Vector(
      validZeroAmtRb.copy(sourceItemsTotal = 0L),
      validZeroAmtRb.copy(sourceAmountMinorTotal = -1L),
      validZeroAmtRb.copy(targetItemsTotal = -1L),
      validZeroAmtRb.copy(targetAmountMinorTotal = -1L)
    )
    badRbCases.foreach { rb =>
      assert(
        SpatialConservationHelper
          .findStructuralBreach(ReadSideProjectionState(custodyReBatches = Map(Rb1 -> rb)))
          .map(_.expectedFormula) == Some(ReadSideMessages.FormulaI11ReBatchConservation)
      )
    }

    val xfer2Id = TransferId("xfer-sh-02")
    val xferOne = baseTransferView(DeliveryTransferStageNames.InTransit)
      .copy(transferId = xfer2Id, processBatchId = Pb2, itemCount = 1L, amountMinor = 1L)
    val stSpItemsOv = ReadSideProjectionState(
      deliveryTransfers = Map(
        Xfer1 -> baseTransferView(DeliveryTransferStageNames.InTransit)
          .copy(itemCount = Long.MaxValue, amountMinor = 1L),
        xfer2Id -> xferOne
      )
    )
    val stSpAmtOv = ReadSideProjectionState(
      deliveryTransfers = Map(
        Xfer1 -> baseTransferView(DeliveryTransferStageNames.InTransit)
          .copy(itemCount = 1L, amountMinor = Long.MaxValue),
        xfer2Id -> xferOne
      )
    )
    val stOverItems = ReadSideProjectionState(
      workOrders = Map(Wo1 -> sampleWorkOrder(Wo1, 5L, 500L)),
      deliveryTransfers = Map(
        Xfer1 -> baseTransferView(DeliveryTransferStageNames.InTransit).copy(itemCount = 6L, amountMinor = 500L)
      )
    )
    val stOverAmt = ReadSideProjectionState(
      workOrders = Map(Wo1 -> sampleWorkOrder(Wo1, 5L, 500L)),
      deliveryTransfers = Map(
        Xfer1 -> baseTransferView(DeliveryTransferStageNames.InTransit).copy(itemCount = 5L, amountMinor = 501L)
      )
    )
    val stWoOvItems = ReadSideProjectionState(
      workOrders = Map(Wo1 -> sampleWorkOrder(Wo1, Long.MaxValue, 100L), Wo2 -> sampleWorkOrder(Wo2, 1L, 100L)),
      deliveryTransfers = Map(
        Xfer1 -> baseTransferView(DeliveryTransferStageNames.InTransit).copy(itemCount = 1L, amountMinor = 1L)
      )
    )
    val stWoOvAmt = ReadSideProjectionState(
      workOrders = Map(Wo1 -> sampleWorkOrder(Wo1, 10L, Long.MaxValue), Wo2 -> sampleWorkOrder(Wo2, 10L, 1L)),
      deliveryTransfers = Map(
        Xfer1 -> baseTransferView(DeliveryTransferStageNames.InTransit).copy(itemCount = 1L, amountMinor = 1L)
      )
    )
    val stCrossBucketItemsOv = ReadSideProjectionState(
      areas = Map(
        Area1 -> sampleArea(queued =
          Vector(
            AreaQueuedBatchRow(
              processBatchId = Pb1,
              workOrderId = Wo1,
              lotId = Lot1,
              itemCount = Long.MaxValue,
              byteSize = 100L,
              originalLotId = Some(Orig1),
              registeredAtMillis = BaseTs,
              amountMinor = 1L
            )
          )
        )
      ),
      deliveryTransfers = Map(
        Xfer1 -> baseTransferView(DeliveryTransferStageNames.InTransit)
          .copy(processBatchId = Pb2, itemCount = 1L, amountMinor = 1L)
      )
    )
    val stCrossBucketAmtOv = ReadSideProjectionState(
      areas = Map(
        Area1 -> sampleArea(queued =
          Vector(
            AreaQueuedBatchRow(
              processBatchId = Pb1,
              workOrderId = Wo1,
              lotId = Lot1,
              itemCount = 1L,
              byteSize = 100L,
              originalLotId = Some(Orig1),
              registeredAtMillis = BaseTs,
              amountMinor = Long.MaxValue
            )
          )
        )
      ),
      deliveryTransfers = Map(
        Xfer1 -> baseTransferView(DeliveryTransferStageNames.InTransit)
          .copy(processBatchId = Pb2, itemCount = 1L, amountMinor = 1L)
      )
    )
    Vector(
      stSpItemsOv,
      stSpAmtOv,
      stCrossBucketItemsOv,
      stCrossBucketAmtOv,
      stOverItems,
      stOverAmt,
      stWoOvItems,
      stWoOvAmt
    ).foreach { st =>
      assert(
        SpatialConservationHelper.findStructuralBreach(st).map(_.expectedFormula) ==
          Some(ReadSideMessages.FormulaI11WipParity)
      )
    }

    val minOkPool = basePoolView(
      maxSlots = 1L,
      maxItems = 1L,
      parts = Vector(CustodyPartitionRow(Part1, 1L, 1L, 1L, 0L, 1L, 0L, 0L, 0L)),
      entries = Vector(occMainP1.copy(itemCount = 1L, amountMinor = 0L))
    ).copy(occupiedSlots = 1L, occupiedItems = 1L, occupiedAmountMinor = 0L)
    assert(SpatialPoolStructuralChecks.checkSinglePoolStructural(minOkPool) == None)

    val selfConsistentGlobalSlotsOverflow = basePoolView(
      maxSlots = 1L,
      maxItems = 20L,
      parts = Vector(
        CustodyPartitionRow(Part1, 1L, 10L, 1L, 0L, 10L, 0L, 500L, 0L),
        CustodyPartitionRow(Part2, 1L, 10L, 0L, 1L, 0L, 3L, 0L, 50L)
      ),
      entries = Vector(occMainP1, resP2)
    ).copy(
      occupiedSlots = 1L,
      reservedSlots = 1L,
      occupiedItems = 10L,
      reservedItems = 3L,
      occupiedAmountMinor = 500L,
      reservedAmountMinor = 50L
    )
    val selfConsistentGlobalItemsOverflow = basePoolView(
      maxSlots = 4L,
      maxItems = 12L,
      parts = Vector(
        CustodyPartitionRow(Part1, 2L, 10L, 1L, 0L, 10L, 0L, 500L, 0L),
        CustodyPartitionRow(Part2, 2L, 10L, 0L, 1L, 0L, 3L, 0L, 50L)
      ),
      entries = Vector(occMainP1, resP2)
    ).copy(
      occupiedSlots = 1L,
      reservedSlots = 1L,
      occupiedItems = 10L,
      reservedItems = 3L,
      occupiedAmountMinor = 500L,
      reservedAmountMinor = 50L
    )

    val badPoolBounds = Vector(
      minOkPool.copy(maxBatchSlots = 0L),
      minOkPool.copy(maxTotalItems = 0L),
      minOkPool.copy(occupiedSlots = -1L),
      minOkPool.copy(reservedSlots = 1L),
      selfConsistentGlobalSlotsOverflow,
      selfConsistentGlobalItemsOverflow,
      basePoolView(
        parts = Vector(
          CustodyPartitionRow(Part1, 2L, 50L, 0L, 0L, 0L, 0L, 0L, 0L),
          CustodyPartitionRow(Part2, 2L, 50L, 1L, 0L, 0L, 0L, 0L, 0L)
        )
      ).copy(poolPhase = CustodyPoolPhaseNames.Closed),
      basePoolView(
        parts = Vector(
          CustodyPartitionRow(Part1, 2L, 50L, 0L, 0L, 0L, 0L, 0L, 0L),
          CustodyPartitionRow(CustodyPartitionId(" "), 2L, 50L, 0L, 0L, 0L, 0L, 0L, 0L)
        )
      ),
      basePoolView(
        parts = Vector(
          CustodyPartitionRow(Part1, 2L, 50L, 0L, 0L, 0L, 0L, 0L, 0L),
          CustodyPartitionRow(Part2, 2L, 50L, 1L, 0L, 10L, 0L, 500L, 0L)
        ),
        entries = Vector(occMainP1)
      ).copy(occupiedSlots = 1L, occupiedItems = 10L, occupiedAmountMinor = 500L)
    )
    badPoolBounds.foreach { bp =>
      assert(
        SpatialPoolStructuralChecks.checkSinglePoolStructural(bp).map(_.expectedFormula) ==
          Some(ReadSideMessages.FormulaI11PoolDualCaps)
      )
    }
  }

  test("ReadSideJsonCodecValidators & ReadSideQueryHandler: boundary codecs and Rebuilding spatialSummary") {
    import ReadSideJsonCodecs._

    val zeroQueued = AreaQueuedBatchRow(Pb1, Wo1, Lot1, 1L, 0L, None, 0L, 0L)
    assert(decode[AreaQueuedBatchRow](encode(zeroQueued)) == Right(zeroQueued))

    val cleanAvail = sampleUnit(Eq1, ReadSideConstants.ExecIdle, ReadSideConstants.OccAvailable, None)
    assert(decode[EquipmentUnitRow](encode(cleanAvail)) == Right(cleanAvail))
    val dirtyAvailCases = Vector(
      cleanAvail.copy(activeAreaBatchId = Some(Eab1)),
      cleanAvail.copy(activeWorkOrderId = Some(Wo1)),
      cleanAvail.copy(activeLotId = Some(Lot1)),
      cleanAvail.copy(activeItemCount = Some(1L))
    )
    dirtyAvailCases.foreach(u => assert(decode[EquipmentUnitRow](encode(u)) == StoreErr))

    val zeroAmtOcc = CustodyEntryRow(
      Slot1,
      Part1,
      Pb1,
      Wo1,
      Lot1,
      Orig1,
      Some(Entry1),
      Res1,
      1L,
      0L,
      CustodySlotStateNames.Occupied,
      DwellAlertLevel.NoneName,
      Some(1L),
      None
    )
    assert(decode[CustodyEntryRow](encode(zeroAmtOcc)) == Right(zeroAmtOcc))
    val badEntryCases = Vector(
      zeroAmtOcc.copy(entryId = None),
      zeroAmtOcc.copy(storedAtMillis = None),
      zeroAmtOcc.copy(storedAtMillis = Some(0L)),
      zeroAmtOcc.copy(reservationExpiresAtMillis = Some(10L)),
      zeroAmtOcc.copy(slotState = "BogusState"),
      zeroAmtOcc.copy(
        slotState = CustodySlotStateNames.Reserved,
        entryId = None,
        storedAtMillis = None,
        reservationExpiresAtMillis = Some(0L)
      )
    )
    badEntryCases.foreach(e => assert(decode[CustodyEntryRow](encode(e)) == StoreErr))

    val zeroMetaRb = baseReBatchView().copy(updatedAtMillis = 0L, lastGlobalSeq = 0L)
    assert(decode[CustodyReBatchView](encode(zeroMetaRb)) == Right(zeroMetaRb))
    val badRbViews = Vector(
      zeroMetaRb.copy(targetItemsTotal = 1L, targetAmountMinorTotal = 0L),
      zeroMetaRb.copy(targetItemsTotal = 0L, targetAmountMinorTotal = 1L),
      zeroMetaRb.copy(sourceItemsTotal = 0L),
      zeroMetaRb.copy(sourceProcessBatchIds = Vector(Pb1, ProcessBatchId(" "))),
      zeroMetaRb.copy(targetProcessBatchIds = Vector(PbTgt, ProcessBatchId(" ")))
    )
    badRbViews.foreach(r => assert(decode[CustodyReBatchView](encode(r)) == StoreErr))

    val dbUrl =
      s"jdbc:h2:mem:monarch_rs_sh_${System.nanoTime()};MODE=PostgreSQL;DATABASE_TO_LOWER=TRUE;DB_CLOSE_DELAY=-1"
    val settings = ReadSideProjectionSettings
      .create(30, 50, 5000, 100, jdbcPoolMaxSize = 2, jdbcDialect = JdbcSqlDialect.H2)
      .fold(e => fail(s"$e"), identity)
    val store = JdbcReadSideStore
      .openJdbc(dbUrl, "sa", "", settings, autoCreateTables = true)
      .fold(err => fail(s"Failed to open H2 store: $err"), identity)
    try {
      val cfg = ReadSideApiConfig
        .create(
          "127.0.0.1",
          0,
          4,
          65536,
          16,
          50,
          200,
          256,
          64,
          250.millis,
          2000L,
          "monarch-rh-play-secret-0123456789-abcdef"
        )
        .fold(e => fail(s"$e"), identity)
      val stoppedState = ReadSideApiState.Stopped(
        ProjectionHealthState.Healthy,
        ReadSideApiBounds(cfg.maxWorkers, cfg.maxBodyBytes, cfg.maxSseClients, cfg.maxPageLimit),
        SseSeqWindow(0L, 0L)
      )
      val handler = new ReadSideQueryHandler(
        cfg,
        store,
        () => Right(0L),
        (_, _, _, _, _) => Left(CoreRejectCodes.harmless(ReadSideApiRejectCodes.FdcHighFreqDeferredP2501)),
        () => stoppedState,
        () => BaseTs
      )
      assert(
        store.beginRebuild("op-rb", "clean-rebuild") ==
          Right(
            ReadSideProjectionState(
              lifecycle = ProjectionLifecycle.Rebuilding(None, "op-rb", "clean-rebuild"),
              journalCursor = JournalCursorStatus.Lagging
            )
          )
      )
      handler.loadCustodyPools(None, 10, 0) match {
        case Right(resp) =>
          assert(resp.projectionPhase == ProjectionLifecycle.RebuildingPhaseName)
          assert(resp.spatialSummary.i11Status == ReadSideApiConstants.InvariantStatusPass)
          assert(resp.custodyPools.isEmpty)
        case Left(err) => fail(s"Unexpected error: $err")
      }
      assert(
        store.saveState(
          ReadSideProjectionState(lifecycle = ProjectionLifecycle.Halted(HaltCause.InvariantViolation))
        ) ==
          Right(())
      )
      assert(
        store.beginRebuild("op-rb", "halted-rebuild") ==
          Right(
            ReadSideProjectionState(
              lifecycle = ProjectionLifecycle.Rebuilding(Some(HaltCause.InvariantViolation), "op-rb", "halted-rebuild"),
              journalCursor = JournalCursorStatus.Lagging
            )
          )
      )
      handler.loadCustodyPools(None, 10, 0) match {
        case Right(resp) =>
          assert(resp.projectionPhase == ProjectionLifecycle.RebuildingPhaseName)
          assert(resp.spatialSummary.i11Status == ReadSideApiConstants.InvariantStatusFailHalted)
          assert(resp.custodyPools.isEmpty)
        case Left(err) => fail(s"Unexpected error: $err")
      }
      // Also exercise loadSnapshotLots multi-WO pagination limit accounting (remaining == 0 and remaining > 0)
      val orig2 = OriginalLotId("orig-sh-02")
      val orig3 = OriginalLotId("orig-sh-03")
      val lotWo1A = sampleLot(Vector.empty).copy(workOrderId = Wo1, originalLotId = Orig1, lotId = Lot1)
      val lotWo2A = sampleLot(Vector.empty).copy(workOrderId = Wo2, originalLotId = orig2, lotId = Lot2)
      val lotWo2B = sampleLot(Vector.empty).copy(workOrderId = Wo2, originalLotId = orig3, lotId = LotId("lot-sh-03"))
      val liveState = ReadSideProjectionState(
        lifecycle = ProjectionLifecycle.Running,
        workOrders = Map(Wo1 -> sampleWorkOrder(Wo1, 0L, 0L), Wo2 -> sampleWorkOrder(Wo2, 0L, 0L)),
        lots = Map(Orig1 -> lotWo1A, orig2 -> lotWo2A, orig3 -> lotWo2B)
      )
      assert(store.saveState(liveState) == Right(()))
      handler.loadSnapshot(None, 1, 0) match {
        case Right(resp) => assert(resp.lots.map(_.lotId) == Vector(Lot1))
        case Left(err) => fail(s"Unexpected snapshot limit=1 error: $err")
      }
      handler.loadSnapshot(None, 2, 0) match {
        case Right(resp) => assert(resp.lots.map(_.lotId) == Vector(Lot1, Lot2))
        case Left(err) => fail(s"Unexpected snapshot limit=2 error: $err")
      }
    } finally {
      store.close()
    }
    // Additional exact boundary assertions for ReadSideJsonCodecValidators & SpatialConservationHelper
    val unknownStateEntry = CustodyEntryRow(
      slotId = Slot1,
      partitionId = Part1,
      slotState = "UnknownState",
      entryId = None,
      processBatchId = Pb1,
      workOrderId = Wo1,
      lotId = Lot1,
      originalLotId = Orig1,
      reservationId = Res1,
      itemCount = 10L,
      amountMinor = 500L,
      dispositionTag = None,
      targetNextNode = None,
      reBatchId = None,
      dwellAlertLevel = DwellAlertLevel.NoneName,
      storedAtMillis = None,
      reservationExpiresAtMillis = Some(BaseTs + 5000L)
    )
    assert(!ReadSideJsonCodecValidators.isValidCustodyEntryOptionPair(unknownStateEntry))
    val poolSecondPartBlank = basePoolView(
      parts = Vector(
        CustodyPartitionRow(Part1, 2L, 50L, 0L, 0L, 0L, 0L, 0L, 0L),
        CustodyPartitionRow(CustodyPartitionId("  "), 2L, 50L, 0L, 0L, 0L, 0L, 0L, 0L)
      )
    )
    assert(!ReadSideJsonCodecValidators.isValidPoolPartitions(poolSecondPartBlank))
    val poolSecondPartExceeds = basePoolView(
      parts = Vector(
        CustodyPartitionRow(Part1, 2L, 50L, 0L, 0L, 0L, 0L, 0L, 0L),
        CustodyPartitionRow(Part2, 99L, 50L, 0L, 0L, 0L, 0L, 0L, 0L)
      )
    )
    assert(!ReadSideJsonCodecValidators.isValidPoolPartitions(poolSecondPartExceeds))
    assert(SpatialConservationHelper.withinCap(0L, 1L, 1L))
    // InTransit transfer coexisting with non-matching queued batch, Reserved same-batch slot, and Occupied other-batch slot
    val reservedSamePb = unknownStateEntry.copy(slotState = CustodySlotStateNames.Reserved)
    val occupiedOtherPb = CustodyEntryRow(
      slotId = Slot2,
      partitionId = Part1,
      slotState = CustodySlotStateNames.Occupied,
      entryId = Some(Entry2),
      processBatchId = Pb2,
      workOrderId = Wo1,
      lotId = Lot1,
      originalLotId = Orig1,
      reservationId = Res2,
      itemCount = 5L,
      amountMinor = 200L,
      dispositionTag = None,
      targetNextNode = None,
      reBatchId = None,
      dwellAlertLevel = DwellAlertLevel.NoneName,
      storedAtMillis = Some(BaseTs),
      reservationExpiresAtMillis = None
    )
    val cleanCoexistPool = basePoolView(
      parts = Vector(
        CustodyPartitionRow(Part1, 2L, 50L, 1L, 1L, 5L, 10L, 200L, 500L),
        CustodyPartitionRow(Part2, 2L, 50L, 0L, 0L, 0L, 0L, 0L, 0L)
      ),
      entries = Vector(reservedSamePb, occupiedOtherPb)
    ).copy(
      occupiedSlots = 1L,
      reservedSlots = 1L,
      occupiedItems = 5L,
      reservedItems = 10L,
      occupiedAmountMinor = 200L,
      reservedAmountMinor = 500L
    )
    val nonMatchingQueued =
      AreaQueuedBatchRow(PbTgt, Wo1, Lot1, 3L, 100L, Some(Orig1), registeredAtMillis = BaseTs, amountMinor = 100L)
    val cleanCoexistState = ReadSideProjectionState(
      workOrders = Map(Wo1 -> sampleWorkOrder(Wo1, 18L, 800L)),
      areas = Map(Area1 -> sampleArea(queued = Vector(nonMatchingQueued))),
      custodyPools = Map(Pool1 -> cleanCoexistPool),
      deliveryTransfers = Map(Xfer1 -> baseTransferView(DeliveryTransferStageNames.InTransit))
    )
    assert(
      SpatialConservationValidator.validateDerivedState(cleanCoexistState) ==
        ProjectionOutcome.SucceededEmpty(cleanCoexistState)
    )
  }
}

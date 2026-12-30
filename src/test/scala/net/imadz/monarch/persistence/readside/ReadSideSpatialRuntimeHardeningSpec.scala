package net.imadz.monarch.persistence.readside

import net.imadz.monarch.domain._
import net.imadz.monarch.persistence.custody.{
  ConveyanceUnitId,
  CustodyEntryId,
  CustodyKey,
  CustodyLocationRef,
  CustodyPartitionCap,
  CustodyPartitionId,
  CustodyPool,
  CustodyPoolEvent,
  CustodyPoolId,
  CustodyPoolPhaseNames,
  CustodyReBatch,
  CustodyReBatchEvent,
  CustodyReBatchPhaseNames,
  CustodyReservationId,
  CustodySlotId,
  CustodySlotStateNames,
  CustodyZoneKind,
  DeliveryTransfer,
  DeliveryTransferEvent,
  DeliveryTransferStageNames,
  DwellAlertLevel,
  ReBatchId,
  ReBatchSourceSpec,
  ReBatchTargetSpec,
  ReBatchVerificationResolution,
  ReBatchVerificationStatusNames,
  ReservedSlot,
  TransferDestBindingNames,
  TransferId,
  TransferVerificationStatusNames
}
import org.scalatest.funsuite.AnyFunSuite

/** Companion runtime hardening suite (`R-14` Single-Field Perturbation Tables, `R-27` / `R-38` spec-size split)
  * covering `CustodyReadSideFolder`, `TransferReBatchReadSideFolder`, `CustodyReadSideValidator`,
  * `TransferReBatchReadSideValidator`, and `AreaReadSideFolder` departed-batch tracking.
  */
final class ReadSideSpatialRuntimeHardeningSpec extends AnyFunSuite {

  private val BaseTs: Long = 1700003000000L
  private val Wo1: WorkOrderId = WorkOrderId("wo-rh-01")
  private val Orig1: OriginalLotId = OriginalLotId("orig-rh-01")
  private val Lot1: LotId = LotId("lot-rh-01")
  private val Area1: AreaId = AreaId("area-rh-01")
  private val Eab1: EquipmentAreaBatchId = EquipmentAreaBatchId("eab-rh-01")
  private val Eab2: EquipmentAreaBatchId = EquipmentAreaBatchId("eab-rh-02")
  private val Pb1: ProcessBatchId = ProcessBatchId("pb-rh-01")
  private val Pb2: ProcessBatchId = ProcessBatchId("pb-rh-02")
  private val PbTgt: ProcessBatchId = ProcessBatchId("pb-rh-tgt")
  private val Pool1: CustodyPoolId = CustodyPoolId("pool-rh-01")
  private val Part1: CustodyPartitionId = CustodyPartitionId("part-rh-1")
  private val Part2: CustodyPartitionId = CustodyPartitionId("part-rh-2")
  private val Slot1: CustodySlotId = CustodySlotId("slot-rh-1")
  private val Slot2: CustodySlotId = CustodySlotId("slot-rh-2")
  private val Res1: CustodyReservationId = CustodyReservationId("res-rh-1")
  private val Res2: CustodyReservationId = CustodyReservationId("res-rh-2")
  private val Entry1: CustodyEntryId = CustodyEntryId("ent-rh-1")
  private val Entry2: CustodyEntryId = CustodyEntryId("ent-rh-2")
  private val Xfer1: TransferId = TransferId("xfer-rh-01")
  private val Rb1: ReBatchId = ReBatchId("rb-rh-01")

  private val InvalidIdLeft: Either[RejectCode, Unit] =
    Left(CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionInvalidEnvelopeIdentity))
  private val FlagConflictLeft: Either[RejectCode, Unit] =
    Left(CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionStoredFlagConflict))
  private val DuplicateLeft: Either[RejectCode, Unit] =
    Left(CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionDuplicateEntry))
  private val TargetNotFoundLeft: Either[RejectCode, Unit] =
    Left(CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionTargetEntryNotFound))
  private val ZeroItemsLeft: Either[RejectCode, Unit] =
    Left(CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionZeroItemBatchForbidden))
  private val NegativeAmtLeft: Either[RejectCode, Unit] =
    Left(CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionNegativeAmount))
  private val InvalidTsLeft: Either[RejectCode, Unit] =
    Left(CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionInvalidTimestamp))

  private def poolEnv(seq: Long, aggSeq: Long, ev: CustodyPoolEvent, pid: CustodyPoolId = Pool1): ProjectionEnvelope =
    JournalEnvelopeAdapter.fromCustodyPoolEvent(seq, CustodyPool.persistenceIdFor(pid), aggSeq, pid, Wo1.value, ev)

  private def xferEnv(seq: Long, aggSeq: Long, ev: DeliveryTransferEvent, tid: TransferId = Xfer1): ProjectionEnvelope =
    JournalEnvelopeAdapter.fromDeliveryTransferEvent(
      seq,
      DeliveryTransfer.persistenceIdFor(tid),
      aggSeq,
      tid,
      Wo1.value,
      ev
    )

  private def rbEnv(seq: Long, aggSeq: Long, ev: CustodyReBatchEvent, rid: ReBatchId = Rb1): ProjectionEnvelope =
    JournalEnvelopeAdapter.fromCustodyReBatchEvent(
      seq,
      CustodyReBatch.persistenceIdFor(rid),
      aggSeq,
      rid,
      Wo1.value,
      ev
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

  private def baseTransferView(
      stage: String = DeliveryTransferStageNames.Planned,
      binding: String = TransferDestBindingNames.Reserved,
      verif: String = TransferVerificationStatusNames.Clear,
      epoch: Long = 0L,
      resId: Option[CustodyReservationId] = Some(Res1),
      leaseExp: Option[Long] = Some(BaseTs + 5000L)
  ): DeliveryTransferView =
    DeliveryTransferView(
      transferId = Xfer1,
      processBatchId = Pb1,
      workOrderId = Wo1,
      lotId = Lot1,
      itemCount = 10L,
      amountMinor = 500L,
      custodyStage = stage,
      destBinding = binding,
      verificationStatus = verif,
      sourceLocation = CustodyLocationRef("pool-src"),
      destLocation = CustodyLocationRef(Pool1.value),
      reservationId = resId,
      leaseExpiresAtMillis = leaseExp,
      attemptEpoch = epoch,
      divertCount = 0L,
      conveyanceUnitId = Some(ConveyanceUnitId("conv-1")),
      faultReason = None,
      resolution = None,
      updatedAtMillis = BaseTs,
      lastGlobalSeq = 1L
    )

  private def baseReBatchView(
      phase: String = CustodyReBatchPhaseNames.LockingSources,
      verif: String = ReBatchVerificationStatusNames.Clear
  ): CustodyReBatchView =
    CustodyReBatchView(
      reBatchId = Rb1,
      workOrderId = Wo1,
      lotId = Lot1,
      reBatchPhase = phase,
      verificationStatus = verif,
      sourceProcessBatchIds = Vector(Pb1),
      targetProcessBatchIds = Vector(PbTgt),
      sourceItemsTotal = 10L,
      targetItemsTotal = 0L,
      sourceAmountMinorTotal = 500L,
      targetAmountMinorTotal = 0L,
      lineageReceiptId = None,
      faultReason = None,
      resolution = None,
      updatedAtMillis = BaseTs,
      lastGlobalSeq = 1L
    )

  test("Custody & TransferReBatch folders: correlation, timeline refs, multi-slot fold & recovery") {
    val res1 = ReservedSlot(Slot1, Res1, Part1, Pb1, Wo1, Lot1, Orig1, 5L, 100L, BaseTs, BaseTs + 5000L)
    val res2 = ReservedSlot(Slot2, Res2, Part2, Pb2, Wo1, Lot1, Orig1, 7L, 250L, BaseTs + 1L, BaseTs + 6000L)
    val dep1 = CustodyPoolEvent.CustodyEntryDeposited(
      Pool1,
      Slot1,
      Entry1,
      Res1,
      Part1,
      Pb1,
      Wo1,
      Lot1,
      Orig1,
      CustodyKey("ck-1"),
      5L,
      100L,
      BaseTs + 10L
    )
    val lockEv = CustodyPoolEvent.CustodyEntryLockedForReBatch(Pool1, Slot1, Entry1, Rb1, Wo1, BaseTs + 20L)
    val initEv = CustodyPoolEvent.CustodyPoolInitialized(
      Pool1,
      CustodyZoneKind.AreaStaging,
      Some(Area1),
      4L,
      100L,
      Map(Part1 -> CustodyPartitionCap(2L, 50L), Part2 -> CustodyPartitionCap(2L, 50L)),
      "op-1",
      "init",
      BaseTs
    )

    assert(
      CustodyReadSideFolder.resolvePoolCorrelationId(Pool1, CustodyPoolEvent.CustodySlotReserved(Pool1, res1)) ==
        Wo1.value
    )
    assert(
      CustodyReadSideFolder.resolvePoolCorrelationId(
        Pool1,
        CustodyPoolEvent.CustodySlotReserved(Pool1, res1.copy(workOrderId = WorkOrderId("   ")))
      ) == Pool1.value
    )
    assert(CustodyReadSideFolder.resolvePoolCorrelationId(Pool1, dep1) == Wo1.value)
    assert(
      CustodyReadSideFolder.resolvePoolCorrelationId(Pool1, dep1.copy(workOrderId = WorkOrderId(" "))) == Pool1.value
    )
    assert(CustodyReadSideFolder.resolvePoolCorrelationId(Pool1, lockEv) == Wo1.value)
    assert(
      CustodyReadSideFolder.resolvePoolCorrelationId(Pool1, lockEv.copy(workOrderId = WorkOrderId(""))) == Pool1.value
    )
    assert(CustodyReadSideFolder.resolvePoolCorrelationId(Pool1, initEv) == Pool1.value)

    val emptyState = ReadSideProjectionState()
    val boundState = ReadSideProjectionState(custodyPools = Map(Pool1 -> basePoolView()))
    val blankAreaState =
      ReadSideProjectionState(custodyPools = Map(Pool1 -> basePoolView().copy(boundAreaId = Some(AreaId("   ")))))
    assert(
      CustodyReadSideFolder.extractPoolTimelineRefs(emptyState, Pool1, initEv) ==
        (None, None, None, None, Some(Area1.value), None)
    )
    assert(
      CustodyReadSideFolder.extractPoolTimelineRefs(
        emptyState,
        Pool1,
        initEv.copy(boundAreaId = Some(AreaId("   ")))
      ) ==
        (None, None, None, None, None, None)
    )
    assert(
      CustodyReadSideFolder
        .extractPoolTimelineRefs(boundState, Pool1, CustodyPoolEvent.CustodySlotReserved(Pool1, res1)) ==
        (Some(Wo1.value), Some(Orig1.value), Some(Lot1.value), None, Some(Area1.value), None)
    )
    assert(
      CustodyReadSideFolder.extractPoolTimelineRefs(
        blankAreaState,
        Pool1,
        CustodyPoolEvent.CustodySlotReserved(Pool1, res1.copy(workOrderId = WorkOrderId(" ")))
      ) == (None, Some(Orig1.value), Some(Lot1.value), None, None, None)
    )
    assert(
      CustodyReadSideFolder.extractPoolTimelineRefs(boundState, Pool1, lockEv) ==
        (Some(Wo1.value), None, None, None, Some(Area1.value), None)
    )

    val s0 = CustodyReadSideFolder.foldPool(emptyState, poolEnv(1L, 1L, initEv), Pool1, initEv)
    val s1 = CustodyReadSideFolder.foldPool(
      s0,
      poolEnv(2L, 2L, CustodyPoolEvent.CustodySlotReserved(Pool1, res1)),
      Pool1,
      CustodyPoolEvent.CustodySlotReserved(Pool1, res1)
    )
    val s2 = CustodyReadSideFolder.foldPool(
      s1,
      poolEnv(3L, 3L, CustodyPoolEvent.CustodySlotReserved(Pool1, res2)),
      Pool1,
      CustodyPoolEvent.CustodySlotReserved(Pool1, res2)
    )
    val renew2 = CustodyPoolEvent.CustodyReservationRenewed(Pool1, Slot2, Res2, Pb2, BaseTs + 9000L, BaseTs + 2L)
    val s3 = CustodyReadSideFolder.foldPool(s2, poolEnv(4L, 4L, renew2), Pool1, renew2)
    val renewedPool = s3.custodyPools(Pool1)
    assert(renewedPool.entries.find(_.slotId == Slot1).flatMap(_.reservationExpiresAtMillis) == Some(BaseTs + 5000L))
    assert(renewedPool.entries.find(_.slotId == Slot2).flatMap(_.reservationExpiresAtMillis) == Some(BaseTs + 9000L))

    val dep2 = CustodyPoolEvent.CustodyEntryDeposited(
      Pool1,
      Slot2,
      Entry2,
      Res2,
      Part2,
      Pb2,
      Wo1,
      Lot1,
      Orig1,
      CustodyKey("ck-2"),
      7L,
      250L,
      BaseTs + 15L
    )
    val s4 = CustodyReadSideFolder.foldPool(s3, poolEnv(5L, 5L, dep2), Pool1, dep2)
    val depPool = s4.custodyPools(Pool1)
    assert(depPool.occupiedSlots == 1L && depPool.reservedSlots == 1L)
    assert(depPool.occupiedItems == 7L && depPool.reservedItems == 5L)
    assert(depPool.occupiedAmountMinor == 250L && depPool.reservedAmountMinor == 100L)

    val planEv = DeliveryTransferEvent.TransferPlanned(
      Xfer1,
      Pb1,
      Wo1,
      Lot1,
      10L,
      500L,
      CustodyLocationRef("pool-src"),
      CustodyLocationRef(Pool1.value),
      Res1,
      BaseTs + 5000L,
      Some(ConveyanceUnitId("conv-1")),
      BaseTs
    )
    val acqEv = DeliveryTransferEvent.TransferAcquireStarted(Xfer1, 1L, BaseTs + 5L)
    val stWithXfer = ReadSideProjectionState(deliveryTransfers = Map(Xfer1 -> baseTransferView()))
    val stBlankXfer =
      ReadSideProjectionState(deliveryTransfers = Map(Xfer1 -> baseTransferView().copy(workOrderId = WorkOrderId(" "))))
    assert(TransferReBatchReadSideFolder.resolveTransferCorrelationId(emptyState, Xfer1, planEv) == Wo1.value)
    assert(
      TransferReBatchReadSideFolder
        .resolveTransferCorrelationId(emptyState, Xfer1, planEv.copy(workOrderId = WorkOrderId(" "))) == Xfer1.value
    )
    assert(
      TransferReBatchReadSideFolder
        .resolveTransferCorrelationId(stWithXfer, Xfer1, planEv.copy(workOrderId = WorkOrderId(" "))) == Wo1.value
    )
    assert(TransferReBatchReadSideFolder.resolveTransferCorrelationId(stWithXfer, Xfer1, acqEv) == Wo1.value)
    assert(TransferReBatchReadSideFolder.resolveTransferCorrelationId(stBlankXfer, Xfer1, acqEv) == Xfer1.value)
    assert(TransferReBatchReadSideFolder.resolveTransferCorrelationId(emptyState, Xfer1, acqEv) == Xfer1.value)
    assert(
      TransferReBatchReadSideFolder.extractTransferTimelineRefs(emptyState, Xfer1, planEv) ==
        (Some(Wo1.value), None, Some(Lot1.value), None, None, None)
    )
    assert(
      TransferReBatchReadSideFolder.extractTransferTimelineRefs(
        emptyState,
        Xfer1,
        planEv.copy(workOrderId = WorkOrderId(" "), lotId = LotId(""))
      ) == (None, None, None, None, None, None)
    )
    assert(
      TransferReBatchReadSideFolder.extractTransferTimelineRefs(stWithXfer, Xfer1, acqEv) ==
        (Some(Wo1.value), None, Some(Lot1.value), None, None, None)
    )
    assert(
      TransferReBatchReadSideFolder.extractTransferTimelineRefs(emptyState, Xfer1, acqEv) ==
        (None, None, None, None, None, None)
    )

    val rbInit = CustodyReBatchEvent.ReBatchInitiated(
      Rb1,
      Wo1,
      Lot1,
      Vector(ReBatchSourceSpec(Pool1, Slot1, Entry1, Pb1, Wo1, Lot1, 10L, 500L)),
      Vector(ReBatchTargetSpec(Pool1, PbTgt, Wo1, Lot1, 10L, 500L)),
      10L,
      500L,
      BaseTs
    )
    val rbLock = CustodyReBatchEvent.ReBatchSourcesLocked(Rb1, 10L, 500L, BaseTs + 5L)
    val stWithRb = ReadSideProjectionState(custodyReBatches = Map(Rb1 -> baseReBatchView()))
    val stBlankRb =
      ReadSideProjectionState(custodyReBatches = Map(Rb1 -> baseReBatchView().copy(workOrderId = WorkOrderId(" "))))
    assert(TransferReBatchReadSideFolder.resolveReBatchCorrelationId(emptyState, Rb1, rbInit) == Wo1.value)
    assert(
      TransferReBatchReadSideFolder
        .resolveReBatchCorrelationId(emptyState, Rb1, rbInit.copy(workOrderId = WorkOrderId(" "))) == Rb1.value
    )
    assert(
      TransferReBatchReadSideFolder
        .resolveReBatchCorrelationId(stWithRb, Rb1, rbInit.copy(workOrderId = WorkOrderId(" "))) == Wo1.value
    )
    assert(TransferReBatchReadSideFolder.resolveReBatchCorrelationId(stWithRb, Rb1, rbLock) == Wo1.value)
    assert(TransferReBatchReadSideFolder.resolveReBatchCorrelationId(stBlankRb, Rb1, rbLock) == Rb1.value)
    assert(TransferReBatchReadSideFolder.resolveReBatchCorrelationId(emptyState, Rb1, rbLock) == Rb1.value)
    assert(
      TransferReBatchReadSideFolder.extractReBatchTimelineRefs(emptyState, Rb1, rbInit) ==
        (Some(Wo1.value), None, Some(Lot1.value), None, None, None)
    )
    assert(
      TransferReBatchReadSideFolder.extractReBatchTimelineRefs(
        emptyState,
        Rb1,
        rbInit.copy(workOrderId = WorkOrderId(" "), lotId = LotId(" "))
      ) == (None, None, None, None, None, None)
    )
    assert(
      TransferReBatchReadSideFolder.extractReBatchTimelineRefs(stWithRb, Rb1, rbLock) ==
        (Some(Wo1.value), None, Some(Lot1.value), None, None, None)
    )
    assert(
      TransferReBatchReadSideFolder.extractReBatchTimelineRefs(emptyState, Rb1, rbLock) ==
        (None, None, None, None, None, None)
    )

    val rbFailNoP =
      CustodyReBatchEvent.ReBatchSourceLockFailed(
        Rb1,
        hasPartialLocks = false,
        reason = "no-lock",
        atMillis = BaseTs + 6L
      )
    val stAbortedDirect = TransferReBatchReadSideFolder.foldReBatch(stWithRb, rbEnv(2L, 2L, rbFailNoP), Rb1, rbFailNoP)
    assert(stAbortedDirect.custodyReBatches(Rb1).reBatchPhase == CustodyReBatchPhaseNames.Aborted)

    val rbFailP =
      CustodyReBatchEvent.ReBatchSourceLockFailed(
        Rb1,
        hasPartialLocks = true,
        reason = "partial",
        atMillis = BaseTs + 6L
      )
    val stComp = TransferReBatchReadSideFolder.foldReBatch(stWithRb, rbEnv(2L, 2L, rbFailP), Rb1, rbFailP)
    assert(stComp.custodyReBatches(Rb1).reBatchPhase == CustodyReBatchPhaseNames.CompensatingLocks)
    val rbCompDone = CustodyReBatchEvent.ReBatchLocksCompensated(Rb1, BaseTs + 7L)
    val stAbortedComp = TransferReBatchReadSideFolder.foldReBatch(stComp, rbEnv(3L, 3L, rbCompDone), Rb1, rbCompDone)
    assert(stAbortedComp.custodyReBatches(Rb1).reBatchPhase == CustodyReBatchPhaseNames.Aborted)

    val rbFault = CustodyReBatchEvent.ReBatchFaultRecorded(Rb1, "timeout", BaseTs + 8L)
    val stFaulted = TransferReBatchReadSideFolder.foldReBatch(stComp, rbEnv(4L, 4L, rbFault), Rb1, rbFault)
    assert(stFaulted.custodyReBatches(Rb1).verificationStatus == ReBatchVerificationStatusNames.VerificationRequired)
    val rbResComp = CustodyReBatchEvent.ReBatchVerificationResolved(
      Rb1,
      "op-rb",
      "verified-complete",
      ReBatchVerificationResolution.ConfirmedCompleted,
      10L,
      500L,
      BaseTs + 9L
    )
    val stResComp = TransferReBatchReadSideFolder.foldReBatch(stFaulted, rbEnv(5L, 5L, rbResComp), Rb1, rbResComp)
    assert(stResComp.custodyReBatches(Rb1).reBatchPhase == CustodyReBatchPhaseNames.Completed)
    assert(stResComp.custodyReBatches(Rb1).targetItemsTotal == 10L)
    assert(stResComp.custodyReBatches(Rb1).targetAmountMinorTotal == 500L)
    val rbResAbort = CustodyReBatchEvent.ReBatchVerificationResolved(
      Rb1,
      "op-rb",
      "verified-aborted",
      ReBatchVerificationResolution.ConfirmedAborted,
      0L,
      0L,
      BaseTs + 10L
    )
    val stResAbort = TransferReBatchReadSideFolder.foldReBatch(stFaulted, rbEnv(5L, 5L, rbResAbort), Rb1, rbResAbort)
    assert(stResAbort.custodyReBatches(Rb1).reBatchPhase == CustodyReBatchPhaseNames.Aborted)

    val d1 = AreaReadSideFolder.addDepartedBatch(Map.empty, Area1, Eab1)
    val d2 = AreaReadSideFolder.addDepartedBatch(d1, Area1, Eab2)
    assert(AreaReadSideFolder.removeDepartedBatch(d2, Area1, Eab1) == Map(Area1 -> Set(Eab2)))
    assert(AreaReadSideFolder.removeDepartedBatch(d1, Area1, Eab1) == Map.empty)
    assert(AreaReadSideFolder.removeDepartedBatch(Map.empty, Area1, Eab1) == Map.empty)
  }

  test("TransferReBatchReadSideValidator: R-14 Single-Field Perturbation Tables & exact boundaries") {
    val empty = ReadSideProjectionState()
    val validPlan = DeliveryTransferEvent.TransferPlanned(
      Xfer1,
      Pb1,
      Wo1,
      Lot1,
      10L,
      0L,
      CustodyLocationRef("pool-src"),
      CustodyLocationRef(Pool1.value),
      Res1,
      BaseTs + 5000L,
      Some(ConveyanceUnitId("conv-1")),
      BaseTs
    )
    assert(
      TransferReBatchReadSideValidator.validateTransfer(empty, xferEnv(1L, 1L, validPlan), Xfer1, validPlan) ==
        Right(())
    )

    val blankTid = TransferId("   ")
    val blankPlan = validPlan.copy(transferId = blankTid)
    assert(
      TransferReBatchReadSideValidator
        .validateTransfer(empty, xferEnv(1L, 1L, validPlan).copy(aggregateId = "other"), Xfer1, validPlan) ==
        InvalidIdLeft
    )
    assert(
      TransferReBatchReadSideValidator.validateTransfer(
        empty,
        xferEnv(1L, 1L, blankPlan, blankTid),
        blankTid,
        blankPlan
      ) == InvalidIdLeft
    )
    val mismatchTidPlan = validPlan.copy(transferId = TransferId("xfer-other"))
    assert(
      TransferReBatchReadSideValidator
        .validateTransfer(empty, xferEnv(1L, 1L, mismatchTidPlan), Xfer1, mismatchTidPlan) == InvalidIdLeft
    )

    val planBoundaryChecks = Vector(
      (validPlan.copy(itemCount = 0L), ZeroItemsLeft),
      (validPlan.copy(amountMinor = -1L), NegativeAmtLeft),
      (validPlan.copy(atMillis = 0L), InvalidTsLeft),
      (validPlan.copy(leaseExpiresAtMillis = BaseTs), InvalidTsLeft)
    )
    planBoundaryChecks.foreach { case (ev, expected) =>
      assert(TransferReBatchReadSideValidator.validateTransfer(empty, xferEnv(1L, 1L, ev), Xfer1, ev) == expected)
    }

    val blankPlanCases = Vector(
      validPlan.copy(processBatchId = ProcessBatchId(" ")),
      validPlan.copy(workOrderId = WorkOrderId(" ")),
      validPlan.copy(lotId = LotId(" ")),
      validPlan.copy(sourceLocation = CustodyLocationRef(" ")),
      validPlan.copy(destLocation = CustodyLocationRef(" ")),
      validPlan.copy(reservationId = CustodyReservationId(" ")),
      validPlan.copy(conveyanceUnitId = Some(ConveyanceUnitId(" ")))
    )
    blankPlanCases.foreach { bad =>
      assert(
        TransferReBatchReadSideValidator.validateTransfer(empty, xferEnv(1L, 1L, bad), Xfer1, bad) == InvalidIdLeft
      )
    }

    val stPlanned = ReadSideProjectionState(deliveryTransfers = Map(Xfer1 -> baseTransferView(epoch = 1L)))
    val acqSame = DeliveryTransferEvent.TransferAcquireStarted(Xfer1, 1L, BaseTs + 1L)
    assert(
      TransferReBatchReadSideValidator.validateTransfer(stPlanned, xferEnv(2L, 2L, acqSame), Xfer1, acqSame) ==
        FlagConflictLeft
    )

    val stAcq0 = ReadSideProjectionState(
      deliveryTransfers = Map(Xfer1 -> baseTransferView(stage = DeliveryTransferStageNames.Acquiring, epoch = 0L))
    )
    val mat0 = DeliveryTransferEvent.TransferMaterialAcquired(Xfer1, 0L, BaseTs + 2L)
    assert(
      TransferReBatchReadSideValidator.validateTransfer(stAcq0, xferEnv(2L, 2L, mat0), Xfer1, mat0) == FlagConflictLeft
    )
    val stAcq1 = ReadSideProjectionState(
      deliveryTransfers = Map(Xfer1 -> baseTransferView(stage = DeliveryTransferStageNames.Acquiring, epoch = 1L))
    )
    val mat1 = DeliveryTransferEvent.TransferMaterialAcquired(Xfer1, 1L, BaseTs + 2L)
    assert(TransferReBatchReadSideValidator.validateTransfer(stAcq1, xferEnv(2L, 2L, mat1), Xfer1, mat1) == Right(()))

    val stInTransit = ReadSideProjectionState(
      deliveryTransfers = Map(Xfer1 -> baseTransferView(stage = DeliveryTransferStageNames.InTransit, epoch = 1L))
    )
    val depStartSame = DeliveryTransferEvent.TransferDepositStarted(Xfer1, CustodyKey("ck-1"), 1L, BaseTs + 3L)
    assert(
      TransferReBatchReadSideValidator
        .validateTransfer(stInTransit, xferEnv(2L, 2L, depStartSame), Xfer1, depStartSame) == FlagConflictLeft
    )

    val stInTransitUnbound = ReadSideProjectionState(
      deliveryTransfers = Map(
        Xfer1 -> baseTransferView(
          stage = DeliveryTransferStageNames.InTransit,
          binding = TransferDestBindingNames.Unbound,
          epoch = 1L,
          resId = None,
          leaseExp = None
        )
      )
    )
    val divZeroAt = DeliveryTransferEvent.TransferDivertedReservationBound(
      Xfer1,
      CustodyLocationRef("pool-alt"),
      Res2,
      BaseTs + 9000L,
      1L,
      0L
    )
    assert(
      TransferReBatchReadSideValidator
        .validateTransfer(stInTransitUnbound, xferEnv(2L, 2L, divZeroAt), Xfer1, divZeroAt) == InvalidTsLeft
    )

    val stDep0 = ReadSideProjectionState(
      deliveryTransfers = Map(Xfer1 -> baseTransferView(stage = DeliveryTransferStageNames.Depositing, epoch = 0L))
    )
    val depConf0 = DeliveryTransferEvent.TransferDepositConfirmed(Xfer1, 0L, "rcpt-0", BaseTs + 4L)
    assert(
      TransferReBatchReadSideValidator.validateTransfer(stDep0, xferEnv(2L, 2L, depConf0), Xfer1, depConf0) ==
        FlagConflictLeft
    )
    val stDep1 = ReadSideProjectionState(
      deliveryTransfers = Map(Xfer1 -> baseTransferView(stage = DeliveryTransferStageNames.Depositing, epoch = 1L))
    )
    val depConf1 = DeliveryTransferEvent.TransferDepositConfirmed(Xfer1, 1L, "rcpt-1", BaseTs + 4L)
    assert(
      TransferReBatchReadSideValidator.validateTransfer(stDep1, xferEnv(2L, 2L, depConf1), Xfer1, depConf1) == Right(())
    )

    val faultEq = DeliveryTransferEvent.TransferAcquireFaultRecorded(Xfer1, 1L, "err", BaseTs + 5L)
    assert(
      TransferReBatchReadSideValidator.validateTransfer(stAcq1, xferEnv(2L, 2L, faultEq), Xfer1, faultEq) ==
        FlagConflictLeft
    )
    assert(
      TransferReBatchReadSideValidator.validateTransfer(empty, xferEnv(2L, 2L, faultEq), Xfer1, faultEq) ==
        TargetNotFoundLeft
    )

    val validSrc = ReBatchSourceSpec(Pool1, Slot1, Entry1, Pb1, Wo1, Lot1, 10L, 0L)
    val validTgt = ReBatchTargetSpec(Pool1, PbTgt, Wo1, Lot1, 10L, 0L)
    val validRbInit =
      CustodyReBatchEvent.ReBatchInitiated(Rb1, Wo1, Lot1, Vector(validSrc), Vector(validTgt), 10L, 0L, BaseTs)
    assert(
      TransferReBatchReadSideValidator.validateReBatch(empty, rbEnv(1L, 1L, validRbInit), Rb1, validRbInit) == Right(())
    )

    val blankRid = ReBatchId("   ")
    val blankRbInit = validRbInit.copy(reBatchId = blankRid)
    assert(
      TransferReBatchReadSideValidator
        .validateReBatch(empty, rbEnv(1L, 1L, validRbInit).copy(aggregateId = "rb-other"), Rb1, validRbInit) ==
        InvalidIdLeft
    )
    assert(
      TransferReBatchReadSideValidator.validateReBatch(
        empty,
        rbEnv(1L, 1L, blankRbInit, blankRid),
        blankRid,
        blankRbInit
      ) == InvalidIdLeft
    )
    val mismatchRid = validRbInit.copy(reBatchId = ReBatchId("rb-mismatch"))
    assert(
      TransferReBatchReadSideValidator.validateReBatch(empty, rbEnv(1L, 1L, mismatchRid), Rb1, mismatchRid) ==
        InvalidIdLeft
    )

    val rbTopBlank = Vector(
      validRbInit.copy(workOrderId = WorkOrderId(" ")),
      validRbInit.copy(lotId = LotId(" ")),
      validRbInit.copy(sources = Vector.empty),
      validRbInit.copy(targets = Vector.empty)
    )
    rbTopBlank.foreach { bad =>
      assert(TransferReBatchReadSideValidator.validateReBatch(empty, rbEnv(1L, 1L, bad), Rb1, bad) == InvalidIdLeft)
    }

    val rbQtyChecks = Vector(
      (validRbInit.copy(sourceItemsTotal = 0L), ZeroItemsLeft),
      (validRbInit.copy(sourceAmountMinorTotal = -1L), NegativeAmtLeft),
      (validRbInit.copy(sources = Vector(validSrc.copy(itemCount = 0L))), ZeroItemsLeft),
      (validRbInit.copy(sources = Vector(validSrc.copy(amountMinor = -1L))), NegativeAmtLeft),
      (validRbInit.copy(targets = Vector(validTgt.copy(itemCount = 0L))), ZeroItemsLeft),
      (validRbInit.copy(targets = Vector(validTgt.copy(amountMinor = -1L))), NegativeAmtLeft)
    )
    rbQtyChecks.foreach { case (bad, expected) =>
      assert(TransferReBatchReadSideValidator.validateReBatch(empty, rbEnv(1L, 1L, bad), Rb1, bad) == expected)
    }

    val blankSrcCases = Vector(
      validSrc.copy(poolId = CustodyPoolId(" ")),
      validSrc.copy(slotId = CustodySlotId(" ")),
      validSrc.copy(entryId = CustodyEntryId(" ")),
      validSrc.copy(processBatchId = ProcessBatchId(" ")),
      validSrc.copy(workOrderId = WorkOrderId(" ")),
      validSrc.copy(lotId = LotId(" "))
    )
    blankSrcCases.foreach { s =>
      val bad = validRbInit.copy(sources = Vector(s))
      assert(TransferReBatchReadSideValidator.validateReBatch(empty, rbEnv(1L, 1L, bad), Rb1, bad) == InvalidIdLeft)
    }
    val blankTgtCases = Vector(
      validTgt.copy(targetPoolId = CustodyPoolId(" ")),
      validTgt.copy(targetProcessBatchId = ProcessBatchId(" ")),
      validTgt.copy(workOrderId = WorkOrderId(" ")),
      validTgt.copy(lotId = LotId(" "))
    )
    blankTgtCases.foreach { t =>
      val bad = validRbInit.copy(targets = Vector(t))
      assert(TransferReBatchReadSideValidator.validateReBatch(empty, rbEnv(1L, 1L, bad), Rb1, bad) == InvalidIdLeft)
    }

    val stRbLock = ReadSideProjectionState(custodyReBatches = Map(Rb1 -> baseReBatchView()))
    val stRbLockVerif = ReadSideProjectionState(
      custodyReBatches = Map(Rb1 -> baseReBatchView(verif = ReBatchVerificationStatusNames.VerificationRequired))
    )
    val lockBadItems = CustodyReBatchEvent.ReBatchSourcesLocked(Rb1, 9L, 500L, BaseTs + 2L)
    val lockBadAmt = CustodyReBatchEvent.ReBatchSourcesLocked(Rb1, 10L, 499L, BaseTs + 2L)
    val lockOk = CustodyReBatchEvent.ReBatchSourcesLocked(Rb1, 10L, 500L, BaseTs + 2L)
    assert(
      TransferReBatchReadSideValidator.validateReBatch(stRbLock, rbEnv(2L, 2L, lockBadItems), Rb1, lockBadItems) ==
        FlagConflictLeft
    )
    assert(
      TransferReBatchReadSideValidator.validateReBatch(stRbLock, rbEnv(2L, 2L, lockBadAmt), Rb1, lockBadAmt) ==
        FlagConflictLeft
    )
    assert(
      TransferReBatchReadSideValidator.validateReBatch(stRbLockVerif, rbEnv(2L, 2L, lockOk), Rb1, lockOk) ==
        FlagConflictLeft
    )

    val stRbMat = ReadSideProjectionState(
      custodyReBatches = Map(Rb1 -> baseReBatchView(phase = CustodyReBatchPhaseNames.MaterializingTargets))
    )
    val matBadItems = CustodyReBatchEvent.ReBatchTargetsMaterialized(Rb1, 9L, 500L, BaseTs + 3L)
    val matBadAmt = CustodyReBatchEvent.ReBatchTargetsMaterialized(Rb1, 10L, 499L, BaseTs + 3L)
    assert(
      TransferReBatchReadSideValidator.validateReBatch(stRbMat, rbEnv(3L, 3L, matBadItems), Rb1, matBadItems) ==
        FlagConflictLeft
    )
    assert(
      TransferReBatchReadSideValidator.validateReBatch(stRbMat, rbEnv(3L, 3L, matBadAmt), Rb1, matBadAmt) ==
        FlagConflictLeft
    )
    assert(
      TransferReBatchReadSideValidator.validateReBatch(empty, rbEnv(3L, 3L, matBadAmt), Rb1, matBadAmt) ==
        TargetNotFoundLeft
    )

    val stRbVerif = ReadSideProjectionState(
      custodyReBatches = Map(
        Rb1 -> baseReBatchView(
          phase = CustodyReBatchPhaseNames.CommittingLineage,
          verif = ReBatchVerificationStatusNames.VerificationRequired
        )
      )
    )
    val resCompOk = CustodyReBatchEvent.ReBatchVerificationResolved(
      Rb1,
      "op-rb",
      "ok",
      ReBatchVerificationResolution.ConfirmedCompleted,
      10L,
      500L,
      BaseTs + 4L
    )
    assert(
      TransferReBatchReadSideValidator.validateReBatch(stRbVerif, rbEnv(4L, 4L, resCompOk), Rb1, resCompOk) == Right(())
    )
    assert(
      TransferReBatchReadSideValidator.validateReBatch(stRbLockVerif, rbEnv(4L, 4L, resCompOk), Rb1, resCompOk) ==
        FlagConflictLeft
    )
    val resCompBadItems = resCompOk.copy(verifiedTargetItemsTotal = 9L)
    val resCompBadAmt = resCompOk.copy(verifiedTargetAmountMinorTotal = 499L)
    assert(
      TransferReBatchReadSideValidator.validateReBatch(
        stRbVerif,
        rbEnv(4L, 4L, resCompBadItems),
        Rb1,
        resCompBadItems
      ) ==
        FlagConflictLeft
    )
    assert(
      TransferReBatchReadSideValidator.validateReBatch(stRbVerif, rbEnv(4L, 4L, resCompBadAmt), Rb1, resCompBadAmt) ==
        FlagConflictLeft
    )
  }

  test("CustodyReadSideValidator: R-14 Single-Field Perturbation Tables, lower boundaries & deposit overflow") {
    val empty = ReadSideProjectionState()
    val minInit = CustodyPoolEvent.CustodyPoolInitialized(
      Pool1,
      CustodyZoneKind.AreaStaging,
      Some(Area1),
      1L,
      1L,
      Map(Part1 -> CustodyPartitionCap(1L, 1L)),
      "op-1",
      "init",
      BaseTs
    )
    assert(CustodyReadSideValidator.validatePool(empty, poolEnv(1L, 1L, minInit), Pool1, minInit) == Right(()))

    val blankPid = CustodyPoolId("   ")
    val blankInit = minInit.copy(poolId = blankPid)
    assert(
      CustodyReadSideValidator.validatePool(
        empty,
        poolEnv(1L, 1L, minInit).copy(aggregateId = "other"),
        Pool1,
        minInit
      ) ==
        InvalidIdLeft
    )
    assert(
      CustodyReadSideValidator.validatePool(empty, poolEnv(1L, 1L, blankInit, blankPid), blankPid, blankInit) ==
        InvalidIdLeft
    )
    val mismatchPid = minInit.copy(poolId = CustodyPoolId("p2"))
    assert(
      CustodyReadSideValidator.validatePool(empty, poolEnv(1L, 1L, mismatchPid), Pool1, mismatchPid) == InvalidIdLeft
    )

    val badInitIds = Vector(
      minInit.copy(zoneKind = CustodyZoneKind.SharedStaging, boundAreaId = Some(Area1)),
      minInit.copy(boundAreaId = Some(AreaId("   "))),
      minInit.copy(partitionCaps =
        Map(Part1 -> CustodyPartitionCap(1L, 1L), CustodyPartitionId(" ") -> CustodyPartitionCap(1L, 1L))
      )
    )
    badInitIds.foreach { bad =>
      assert(CustodyReadSideValidator.validatePool(empty, poolEnv(1L, 1L, bad), Pool1, bad) == InvalidIdLeft)
    }

    val badCapInits = Vector(
      minInit.copy(maxBatchSlots = 0L),
      minInit.copy(maxTotalItems = 0L),
      minInit.copy(partitionCaps = Map.empty),
      minInit.copy(partitionCaps = Map(Part1 -> CustodyPartitionCap(0L, 1L))),
      minInit.copy(partitionCaps = Map(Part1 -> CustodyPartitionCap(1L, 0L))),
      minInit.copy(partitionCaps = Map(Part1 -> CustodyPartitionCap(2L, 1L))),
      minInit.copy(partitionCaps = Map(Part1 -> CustodyPartitionCap(1L, 2L)))
    )
    badCapInits.foreach { bad =>
      assert(CustodyReadSideValidator.validatePool(empty, poolEnv(1L, 1L, bad), Pool1, bad) == FlagConflictLeft)
    }

    val stPool = ReadSideProjectionState(custodyPools = Map(Pool1 -> basePoolView()))
    val validRes = ReservedSlot(Slot1, Res1, Part1, Pb1, Wo1, Lot1, Orig1, 5L, 0L, BaseTs, BaseTs + 1000L)
    val resValidEv = CustodyPoolEvent.CustodySlotReserved(Pool1, validRes)
    assert(CustodyReadSideValidator.validatePool(stPool, poolEnv(2L, 2L, resValidEv), Pool1, resValidEv) == Right(()))

    val resBoundaryChecks = Vector(
      (validRes.copy(itemCount = 0L), ZeroItemsLeft),
      (validRes.copy(amountMinor = -1L), NegativeAmtLeft),
      (validRes.copy(reservedAtMillis = 0L), InvalidTsLeft),
      (validRes.copy(leaseExpiresAtMillis = BaseTs), InvalidTsLeft)
    )
    resBoundaryChecks.foreach { case (r, expected) =>
      val ev = CustodyPoolEvent.CustodySlotReserved(Pool1, r)
      assert(CustodyReadSideValidator.validatePool(stPool, poolEnv(2L, 2L, ev), Pool1, ev) == expected)
    }

    val blankResCases = Vector(
      validRes.copy(slotId = CustodySlotId(" ")),
      validRes.copy(partitionId = CustodyPartitionId(" ")),
      validRes.copy(reservationId = CustodyReservationId(" ")),
      validRes.copy(processBatchId = ProcessBatchId(" ")),
      validRes.copy(workOrderId = WorkOrderId(" ")),
      validRes.copy(lotId = LotId(" ")),
      validRes.copy(originalLotId = OriginalLotId(" "))
    )
    blankResCases.foreach { r =>
      val ev = CustodyPoolEvent.CustodySlotReserved(Pool1, r)
      assert(CustodyReadSideValidator.validatePool(stPool, poolEnv(2L, 2L, ev), Pool1, ev) == InvalidIdLeft)
    }

    val resRowZeroExp = CustodyEntryRow(
      Slot1,
      Part1,
      Pb1,
      Wo1,
      Lot1,
      Orig1,
      None,
      Res1,
      5L,
      0L,
      CustodySlotStateNames.Reserved,
      DwellAlertLevel.NoneName,
      None,
      Some(0L)
    )
    val occRow2 = CustodyEntryRow(
      Slot2,
      Part1,
      Pb2,
      Wo1,
      Lot1,
      Orig1,
      Some(Entry2),
      Res2,
      5L,
      100L,
      CustodySlotStateNames.Occupied,
      DwellAlertLevel.WarningName,
      Some(BaseTs),
      None
    )
    val stTwoEntries = ReadSideProjectionState(
      custodyPools = Map(
        Pool1 -> basePoolView(entries = Vector(resRowZeroExp, occRow2))
          .copy(
            occupiedSlots = 1L,
            reservedSlots = 1L,
            occupiedItems = 5L,
            reservedItems = 5L,
            occupiedAmountMinor = 100L
          )
      )
    )
    val renewZeroCur = CustodyPoolEvent.CustodyReservationRenewed(Pool1, Slot1, Res1, Pb1, BaseTs + 5000L, BaseTs + 10L)
    val renewOnOcc = CustodyPoolEvent.CustodyReservationRenewed(Pool1, Slot2, Res2, Pb2, BaseTs + 5000L, BaseTs + 10L)
    assert(
      CustodyReadSideValidator.validatePool(stTwoEntries, poolEnv(3L, 3L, renewZeroCur), Pool1, renewZeroCur) ==
        InvalidTsLeft
    )
    assert(
      CustodyReadSideValidator.validatePool(stTwoEntries, poolEnv(3L, 3L, renewOnOcc), Pool1, renewOnOcc) ==
        TargetNotFoundLeft
    )

    val validDep = CustodyPoolEvent.CustodyEntryDeposited(
      Pool1,
      Slot1,
      Entry1,
      Res1,
      Part1,
      Pb1,
      Wo1,
      Lot1,
      Orig1,
      CustodyKey("ck-1"),
      5L,
      0L,
      BaseTs + 20L
    )
    assert(CustodyReadSideValidator.validatePool(stTwoEntries, poolEnv(4L, 4L, validDep), Pool1, validDep) == Right(()))
    val depChecks = Vector(
      (validDep.copy(storedAtMillis = 0L), InvalidTsLeft),
      (validDep.copy(itemCount = 0L), ZeroItemsLeft),
      (validDep.copy(amountMinor = -1L), NegativeAmtLeft),
      (validDep.copy(entryId = Entry2), DuplicateLeft)
    )
    depChecks.foreach { case (ev, expected) =>
      assert(CustodyReadSideValidator.validatePool(stTwoEntries, poolEnv(4L, 4L, ev), Pool1, ev) == expected)
    }
    val blankDepCases = Vector(
      validDep.copy(entryId = CustodyEntryId(" ")),
      validDep.copy(processBatchId = ProcessBatchId(" ")),
      validDep.copy(workOrderId = WorkOrderId(" ")),
      validDep.copy(lotId = LotId(" ")),
      validDep.copy(originalLotId = OriginalLotId(" ")),
      validDep.copy(custodyKey = CustodyKey(" "))
    )
    blankDepCases.foreach { bad =>
      assert(CustodyReadSideValidator.validatePool(stTwoEntries, poolEnv(4L, 4L, bad), Pool1, bad) == InvalidIdLeft)
    }

    val depAmt10 = validDep.copy(amountMinor = 10L)
    val resRowAmt10 = resRowZeroExp.copy(amountMinor = 10L, reservationExpiresAtMillis = Some(BaseTs + 5000L))
    val baseDepOv = basePoolView(
      maxSlots = Long.MaxValue,
      maxItems = Long.MaxValue,
      parts = Vector(CustodyPartitionRow(Part1, Long.MaxValue, Long.MaxValue, 0L, 1L, 0L, 5L, 0L, 10L)),
      entries = Vector(resRowAmt10)
    )
    val depOverflowPools = Vector(
      baseDepOv.copy(occupiedSlots = Long.MaxValue),
      baseDepOv.copy(occupiedItems = Long.MaxValue - 1L),
      baseDepOv.copy(occupiedAmountMinor = Long.MaxValue - 1L),
      baseDepOv.copy(partitions =
        Vector(CustodyPartitionRow(Part1, Long.MaxValue, Long.MaxValue, Long.MaxValue, 1L, 0L, 5L, 0L, 10L))
      ),
      baseDepOv.copy(partitions =
        Vector(CustodyPartitionRow(Part1, Long.MaxValue, Long.MaxValue, 0L, 1L, Long.MaxValue - 1L, 5L, 0L, 10L))
      ),
      baseDepOv.copy(partitions =
        Vector(CustodyPartitionRow(Part1, Long.MaxValue, Long.MaxValue, 0L, 1L, 0L, 5L, Long.MaxValue - 1L, 10L))
      )
    )
    depOverflowPools.foreach { ovPool =>
      val stOv = ReadSideProjectionState(custodyPools = Map(Pool1 -> ovPool))
      assert(
        CustodyReadSideValidator.validatePool(stOv, poolEnv(5L, 5L, depAmt10), Pool1, depAmt10) == FlagConflictLeft
      )
    }

    val lockBlankRb =
      CustodyPoolEvent.CustodyEntryLockedForReBatch(Pool1, Slot2, Entry2, ReBatchId(" "), Wo1, BaseTs + 30L)
    val lockBlankWo =
      CustodyPoolEvent.CustodyEntryLockedForReBatch(Pool1, Slot2, Entry2, Rb1, WorkOrderId(" "), BaseTs + 30L)
    assert(
      CustodyReadSideValidator.validatePool(
        stTwoEntries,
        poolEnv(6L, 6L, lockBlankRb),
        Pool1,
        lockBlankRb
      ) == InvalidIdLeft
    )
    assert(
      CustodyReadSideValidator.validatePool(
        stTwoEntries,
        poolEnv(6L, 6L, lockBlankWo),
        Pool1,
        lockBlankWo
      ) == InvalidIdLeft
    )

    val relBlankRb =
      CustodyPoolEvent.CustodyReBatchLockReleased(Pool1, Slot2, Entry2, ReBatchId(" "), "ok", BaseTs + 31L)
    val relBlankReason = CustodyPoolEvent.CustodyReBatchLockReleased(Pool1, Slot2, Entry2, Rb1, " ", BaseTs + 31L)
    val relNotLocked = CustodyPoolEvent.CustodyReBatchLockReleased(Pool1, Slot2, Entry2, Rb1, "ok", BaseTs + 31L)
    val relWrongEntry = CustodyPoolEvent.CustodyReBatchLockReleased(Pool1, Slot2, Entry1, Rb1, "ok", BaseTs + 31L)
    assert(
      CustodyReadSideValidator.validatePool(
        stTwoEntries,
        poolEnv(7L, 7L, relBlankRb),
        Pool1,
        relBlankRb
      ) == InvalidIdLeft
    )
    assert(
      CustodyReadSideValidator.validatePool(
        stTwoEntries,
        poolEnv(7L, 7L, relBlankReason),
        Pool1,
        relBlankReason
      ) == InvalidIdLeft
    )
    assert(
      CustodyReadSideValidator.validatePool(
        stTwoEntries,
        poolEnv(7L, 7L, relNotLocked),
        Pool1,
        relNotLocked
      ) == FlagConflictLeft
    )
    assert(
      CustodyReadSideValidator.validatePool(
        stTwoEntries,
        poolEnv(7L, 7L, relWrongEntry),
        Pool1,
        relWrongEntry
      ) == TargetNotFoundLeft
    )

    val lockedWrongRbRow =
      occRow2.copy(slotState = CustodySlotStateNames.LockedForReBatch, reBatchId = Some(ReBatchId("rb-other")))
    val stLockedWrongRb =
      ReadSideProjectionState(custodyPools = Map(Pool1 -> basePoolView(entries = Vector(lockedWrongRbRow))))
    assert(
      CustodyReadSideValidator.validatePool(
        stLockedWrongRb,
        poolEnv(7L, 7L, relNotLocked),
        Pool1,
        relNotLocked
      ) == FlagConflictLeft
    )

    val dwellWarnToEsc =
      CustodyPoolEvent.CustodyDwellAlertEscalated(Pool1, Slot2, Entry2, DwellAlertLevel.Escalated, BaseTs + 40L)
    assert(
      CustodyReadSideValidator.validatePool(
        stTwoEntries,
        poolEnv(8L, 8L, dwellWarnToEsc),
        Pool1,
        dwellWarnToEsc
      ) == Right(())
    )
    val stAlreadyEsc = ReadSideProjectionState(
      custodyPools =
        Map(Pool1 -> basePoolView(entries = Vector(occRow2.copy(dwellAlertLevel = DwellAlertLevel.EscalatedName))))
    )
    assert(
      CustodyReadSideValidator.validatePool(
        stAlreadyEsc,
        poolEnv(8L, 8L, dwellWarnToEsc),
        Pool1,
        dwellWarnToEsc
      ) == FlagConflictLeft
    )
    val dwellWrongSlot =
      CustodyPoolEvent.CustodyDwellAlertEscalated(Pool1, Slot1, Entry2, DwellAlertLevel.Escalated, BaseTs + 40L)
    val dwellWrongEntry =
      CustodyPoolEvent.CustodyDwellAlertEscalated(Pool1, Slot2, Entry1, DwellAlertLevel.Escalated, BaseTs + 40L)
    assert(
      CustodyReadSideValidator.validatePool(
        stTwoEntries,
        poolEnv(8L, 8L, dwellWrongSlot),
        Pool1,
        dwellWrongSlot
      ) == TargetNotFoundLeft
    )
    assert(
      CustodyReadSideValidator.validatePool(
        stTwoEntries,
        poolEnv(8L, 8L, dwellWrongEntry),
        Pool1,
        dwellWrongEntry
      ) == TargetNotFoundLeft
    )
    val stResWithEnt = ReadSideProjectionState(
      custodyPools = Map(Pool1 -> basePoolView(entries = Vector(resRowZeroExp.copy(entryId = Some(Entry1)))))
    )
    val dwellOnRes =
      CustodyPoolEvent.CustodyDwellAlertEscalated(Pool1, Slot1, Entry1, DwellAlertLevel.Warning, BaseTs + 40L)
    assert(
      CustodyReadSideValidator.validatePool(
        stResWithEnt,
        poolEnv(8L, 8L, dwellOnRes),
        Pool1,
        dwellOnRes
      ) == TargetNotFoundLeft
    )
  }
}

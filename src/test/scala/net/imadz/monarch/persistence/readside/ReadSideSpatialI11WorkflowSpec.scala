package net.imadz.monarch.persistence.readside

import net.imadz.monarch.domain._
import net.imadz.monarch.persistence.custody.{
  CustodyEntryId,
  CustodyKey,
  CustodyLocationRef,
  CustodyPartitionCap,
  CustodyPartitionId,
  CustodyPool,
  CustodyPoolEvent,
  CustodyPoolId,
  CustodyPoolPhaseNames,
  CustodyReBatchPhaseNames,
  CustodyReservationId,
  CustodySlotId,
  CustodyZoneKind,
  DeliveryTransfer,
  DeliveryTransferEvent,
  DeliveryTransferStageNames,
  ReBatchId,
  ReBatchVerificationStatusNames,
  ReservedSlot,
  TransferDestBindingNames,
  TransferId,
  TransferVerificationStatusNames
}
import net.imadz.monarch.persistence.equipment._
import net.imadz.monarch.persistence.lot.LotEvent
import net.imadz.monarch.persistence.workorder.{FeederBlockedBy, WorkOrderEvent}
import org.scalatest.funsuite.AnyFunSuite

import java.time.Instant

/** W2b4-05 core projection suite for direct write-ADT folding of all 34 L1 custody/transfer/rebatch events, real-time
  * fail-closed I-11 spatial conservation (including Fork side-branch exclusion & `MaterialDeparted(false) -> InTransit`
  * handoff), and UX-1 (`EquipmentUnitRow` active batch context) & `registeredAtMillis`.
  */
final class ReadSideSpatialI11WorkflowSpec extends AnyFunSuite {

  private val BaseTs: Long = 1700001000000L
  private val WoId: WorkOrderId = WorkOrderId("wo-spatial-01")
  private val OrigLotId: OriginalLotId = OriginalLotId("orig-spatial-01")
  private val LotIdVal: LotId = LotId("lot-spatial-01")
  private val AreaIdVal: AreaId = AreaId("area-spatial-01")
  private val EqId: EquipmentId = EquipmentId("eq-spatial-01")
  private val EabId: EquipmentAreaBatchId = EquipmentAreaBatchId("eab-spatial-01")
  private val PbMain: ProcessBatchId = ProcessBatchId("pb-spatial-main")
  private val PbSide: ProcessBatchId = ProcessBatchId("pb-spatial-side")
  private val PbReBatchTarget: ProcessBatchId = ProcessBatchId("pb-spatial-rebatch-target")
  private val PoolIdVal: CustodyPoolId = CustodyPoolId("pool-spatial-01")
  private val PartIdVal: CustodyPartitionId = CustodyPartitionId("part-a")
  private val Slot1: CustodySlotId = CustodySlotId("slot-01")
  private val Slot2: CustodySlotId = CustodySlotId("slot-02")
  private val Res1: CustodyReservationId = CustodyReservationId("res-01")
  private val Res2: CustodyReservationId = CustodyReservationId("res-02")
  private val Entry1: CustodyEntryId = CustodyEntryId("ent-01")
  private val Entry2: CustodyEntryId = CustodyEntryId("ent-02")
  private val Xfer1: TransferId = TransferId("xfer-spatial-01")
  private val ReBatch1: ReBatchId = ReBatchId("rebatch-spatial-01")
  private val Node1: NodeId = NodeId("node-spatial-01")
  private val SampleCap: Capacity =
    Capacity.create(100L, 16384L, 50L, 4).fold(e => fail(s"$e"), c => c)
  private val ConwipCap: WorkOrderConwipLimit =
    WorkOrderConwipLimit.create(100L, Some(16384L)).fold(e => fail(s"$e"), c => c)

  private def foldMustSucceed(state: ReadSideProjectionState, env: ProjectionEnvelope): ReadSideProjectionState =
    ReadSideFold.ingestEnvelope(state, env) match {
      case ProjectionOutcome.SucceededEmpty(next) => next
      case ProjectionOutcome.Transitioned(_, _, next) => next
      case ProjectionOutcome.Rejected(code) =>
        fail(s"Expected fold success for ${env.eventType} (seq=${env.globalSeq}), got Rejected($code)")
    }

  test(
    "Real-time I-11 spatial conservation: clean end-to-end WIP parity with Fork side-branch exclusion & fail-closed halts"
  ) {
    // 1. Seed WorkOrder (10 items / 5000 minor active WIP), Lot (main + Fork side branch), Area, CustodyPool
    val seeded0 = ReadSideFold.seedAreaCapacity(ReadSideProjectionState(), AreaIdVal, SampleCap, BaseTs)
    val sampleToken = FencingToken(
      scope = LotTokenScope(WoId, LotIdVal, Some(AreaIdVal)),
      generations = TokenGenerations(1L, 1L, 1L, 1L),
      expiresAt = Instant.ofEpochMilli(BaseTs + 60000L),
      proof = IssuerProof("issuer-cp", "kid-v1", "Ed25519", "c2lnbmF0dXJlLXRlc3Q=")
    )
    val stWo = foldMustSucceed(
      seeded0,
      JournalEnvelopeAdapter.fromWorkOrderEvent(
        1L,
        "monarch-work-order|wo-spatial-01",
        1L,
        WoId,
        WorkOrderEvent.WorkOrderActivated(
          ActivationKey("act-sp-1"),
          WoId,
          "fp-sp-1",
          None,
          ConwipCap,
          Some(10L),
          Some(5000L),
          BaseTs + 1L
        )
      )
    )
    val stAdv = foldMustSucceed(
      stWo,
      JournalEnvelopeAdapter.fromWorkOrderEvent(
        2L,
        "monarch-work-order|wo-spatial-01",
        2L,
        WoId,
        WorkOrderEvent.FeederCursorAdvanced(
          outcomeKind = ReadSideConstants.OutcomeDispatched,
          feederBlockedBy = FeederBlockedBy.None,
          nextCursor = FeederCursor("k-1", 1L),
          processBatchId = Some(PbMain),
          itemKey = Some("item-1"),
          itemCount = 10L,
          amountMinor = 5000L,
          byteSize = 512L,
          rejectCode = None,
          atMillis = BaseTs + 2L
        )
      )
    )
    val stLotInit = foldMustSucceed(
      stAdv,
      JournalEnvelopeAdapter.fromLotEvent(
        3L,
        "monarch-lot|orig-spatial-01",
        1L,
        WoId,
        OrigLotId,
        LotEvent.LotInitialized(
          OrigLotId,
          LotIdVal,
          WoId,
          10L,
          5000L,
          Node1,
          ExecutionTokenId("et-1"),
          sampleToken,
          65536L,
          100,
          BaseTs + 3L
        )
      )
    )
    val stLotMain = foldMustSucceed(
      stLotInit,
      JournalEnvelopeAdapter.fromLotEvent(
        4L,
        "monarch-lot|orig-spatial-01",
        2L,
        WoId,
        OrigLotId,
        LotEvent.ProcessBatchDispatched(
          PbMain,
          Node1,
          ExecutionTokenId("et-1"),
          10L,
          5000L,
          isDecisionPoint = false,
          countsTowardConservation = true,
          dispatchedAtMillis = BaseTs + 4L
        )
      )
    )
    // Add Fork side branch (countsTowardConservation = false): MUST be excluded from spatial totals
    val stLotSide = foldMustSucceed(
      stLotMain,
      JournalEnvelopeAdapter.fromLotEvent(
        5L,
        "monarch-lot|orig-spatial-01",
        3L,
        WoId,
        OrigLotId,
        LotEvent.ProcessBatchDispatched(
          PbSide,
          Node1,
          ExecutionTokenId("et-side"),
          10L,
          5000L,
          isDecisionPoint = false,
          countsTowardConservation = false,
          dispatchedAtMillis = BaseTs + 5L
        )
      )
    )
    val stPoolInit = foldMustSucceed(
      stLotSide,
      JournalEnvelopeAdapter.fromCustodyPoolEvent(
        6L,
        CustodyPool.persistenceIdFor(PoolIdVal),
        1L,
        PoolIdVal,
        PoolIdVal.value,
        CustodyPoolEvent.CustodyPoolInitialized(
          PoolIdVal,
          CustodyZoneKind.AreaOutput,
          Some(AreaIdVal),
          4L,
          50L,
          Map(PartIdVal -> CustodyPartitionCap(2L, 30L)),
          "op-init",
          "init",
          BaseTs + 6L
        )
      )
    )
    // Reserve & deposit main batch (10 items / 5000 minor) AND Fork side branch (excluded from conserved totals)
    val stRes = foldMustSucceed(
      stPoolInit,
      JournalEnvelopeAdapter.fromCustodyPoolEvent(
        7L,
        CustodyPool.persistenceIdFor(PoolIdVal),
        2L,
        PoolIdVal,
        WoId.value,
        CustodyPoolEvent.CustodySlotReserved(
          PoolIdVal,
          ReservedSlot(
            Slot1,
            Res1,
            PartIdVal,
            PbMain,
            WoId,
            LotIdVal,
            OrigLotId,
            10L,
            5000L,
            BaseTs + 7L,
            BaseTs + 9000L
          )
        )
      )
    )
    val stDepMain = foldMustSucceed(
      stRes,
      JournalEnvelopeAdapter.fromCustodyPoolEvent(
        8L,
        CustodyPool.persistenceIdFor(PoolIdVal),
        3L,
        PoolIdVal,
        WoId.value,
        CustodyPoolEvent.CustodyEntryDeposited(
          PoolIdVal,
          Slot1,
          Entry1,
          Res1,
          PartIdVal,
          PbMain,
          WoId,
          LotIdVal,
          OrigLotId,
          CustodyKey("ck-main"),
          10L,
          5000L,
          BaseTs + 8L
        )
      )
    )
    val stResSide = foldMustSucceed(
      stDepMain,
      JournalEnvelopeAdapter.fromCustodyPoolEvent(
        9L,
        CustodyPool.persistenceIdFor(PoolIdVal),
        4L,
        PoolIdVal,
        WoId.value,
        CustodyPoolEvent.CustodySlotReserved(
          PoolIdVal,
          ReservedSlot(
            Slot2,
            Res2,
            PartIdVal,
            PbSide,
            WoId,
            LotIdVal,
            OrigLotId,
            10L,
            5000L,
            BaseTs + 9L,
            BaseTs + 9000L
          )
        )
      )
    )
    val stDep = foldMustSucceed(
      stResSide,
      JournalEnvelopeAdapter.fromCustodyPoolEvent(
        10L,
        CustodyPool.persistenceIdFor(PoolIdVal),
        5L,
        PoolIdVal,
        WoId.value,
        CustodyPoolEvent.CustodyEntryDeposited(
          PoolIdVal,
          Slot2,
          Entry2,
          Res2,
          PartIdVal,
          PbSide,
          WoId,
          LotIdVal,
          OrigLotId,
          CustodyKey("ck-side"),
          10L,
          5000L,
          BaseTs + 10L
        )
      )
    )

    // Physical pool holds 20 items (PbMain + PbSide), while conserved I-11 spatial totals count ONLY PbMain (10/5000)!
    assert(stDep.custodyPools(PoolIdVal).occupiedSlots == 2L)
    assert(stDep.custodyPools(PoolIdVal).occupiedItems == 20L)
    assert(
      SpatialConservationValidator.validateDerivedState(stDep, BaseTs + 11L) == ProjectionOutcome.SucceededEmpty(stDep)
    )
    val summary = SpatialConservationValidator.computeSummary(stDep)
    assert(summary.custodyPoolItems == 10L)
    assert(summary.custodyPoolAmountMinor == 5000L)
    assert(summary.i11Status == ReadSideApiConstants.InvariantStatusPass)

    // Fork side branch grouped with main batch in AreaGroupingLoaded -> excludes ONLY PbSide
    val regMain =
      ManagerQueuedEntry(PbMain, WoId, LotIdVal, OrigLotId, 10L, 5000L, 256L, GroupKey("gk-g"), BaseTs + 11L)
    val regSide =
      ManagerQueuedEntry(PbSide, WoId, LotIdVal, OrigLotId, 10L, 5000L, 256L, GroupKey("gk-g"), BaseTs + 12L)
    val stGrp0 = foldMustSucceed(
      stLotSide,
      JournalEnvelopeAdapter.fromEquipmentManagerEvent(
        6L,
        EquipmentManager.persistenceIdFor(AreaIdVal),
        1L,
        AreaIdVal,
        WoId.value,
        EquipmentManagerEvent.AreaBatchRegistered(regMain)
      )
    )
    val stGrp1 = foldMustSucceed(
      stGrp0,
      JournalEnvelopeAdapter.fromEquipmentManagerEvent(
        7L,
        EquipmentManager.persistenceIdFor(AreaIdVal),
        2L,
        AreaIdVal,
        WoId.value,
        EquipmentManagerEvent.AreaBatchRegistered(regSide)
      )
    )
    val stGrpLoaded = foldMustSucceed(
      stGrp1,
      JournalEnvelopeAdapter.fromEquipmentManagerEvent(
        8L,
        EquipmentManager.persistenceIdFor(AreaIdVal),
        3L,
        AreaIdVal,
        WoId.value,
        EquipmentManagerEvent.AreaGroupingLoaded(
          EabId,
          Vector(PbMain, PbSide),
          Vector(WoId),
          Vector(LotIdVal, LotIdVal),
          GroupKey("gk-g"),
          20L,
          512L,
          Some(EqId),
          BaseTs + 13L
        )
      )
    )
    assert(
      SpatialConservationValidator.validateDerivedState(stGrpLoaded, BaseTs + 14L) ==
        ProjectionOutcome.SucceededEmpty(stGrpLoaded)
    )
    val grpSummary = SpatialConservationValidator.computeSummary(stGrpLoaded)
    assert(grpSummary.equipmentActiveItems == 10L)
    assert(grpSummary.equipmentActiveAmountMinor == 5000L)

    // MaterialDeparted(false) -> TransferMaterialAcquired(InTransit) -> AreaCapacityReleased handoff passes I-11!
    val stPrepHandoff = foldMustSucceed(
      stGrpLoaded,
      JournalEnvelopeAdapter.fromEquipmentHostEvent(
        9L,
        EquipmentHost.persistenceIdFor(AreaIdVal, EqId),
        1L,
        AreaIdVal,
        EqId,
        WoId.value,
        EquipmentHostEvent.PrepareRequested(
          EqId,
          AreaIdVal,
          EabId,
          WoId,
          LotIdVal,
          PbMain,
          Node1,
          1L,
          1L,
          TokenGenerations(1L, 1L, 1L, 1L),
          EncodedPayload.fromBytes("str", 1, Array[Byte](1)),
          BaseTs + 15L,
          itemCount = Some(10L)
        )
      )
    )
    val outboxHandoff = HostFeedbackEnvelope(
      FeedbackId("fb-ho"),
      EqId,
      AreaIdVal,
      EabId,
      PbMain,
      WoId,
      LotIdVal,
      Node1,
      1L,
      HostCompletionKind.TerminalReport,
      Some(EncodedPayload.fromBytes("str", 1, Array[Byte](2))),
      None,
      BaseTs + 16L
    )
    val stCompHandoff = foldMustSucceed(
      stPrepHandoff,
      JournalEnvelopeAdapter.fromEquipmentHostEvent(
        10L,
        EquipmentHost.persistenceIdFor(AreaIdVal, EqId),
        2L,
        AreaIdVal,
        EqId,
        WoId.value,
        EquipmentHostEvent.ProcessingCompletedRecorded(EqId, AreaIdVal, EabId, 1L, 2L, outboxHandoff, BaseTs + 16L)
      )
    )
    val stDeparted = foldMustSucceed(
      stCompHandoff,
      JournalEnvelopeAdapter.fromEquipmentHostEvent(
        11L,
        EquipmentHost.persistenceIdFor(AreaIdVal, EqId),
        3L,
        AreaIdVal,
        EqId,
        WoId.value,
        EquipmentHostEvent.MaterialDepartedRecorded(
          EqId,
          AreaIdVal,
          EabId,
          1L,
          needsPostConditioning = false,
          BaseTs + 17L
        )
      )
    )
    val stXferPlanned = foldMustSucceed(
      stDeparted,
      JournalEnvelopeAdapter.fromDeliveryTransferEvent(
        12L,
        DeliveryTransfer.persistenceIdFor(Xfer1),
        1L,
        Xfer1,
        WoId.value,
        DeliveryTransferEvent.TransferPlanned(
          Xfer1,
          PbMain,
          WoId,
          LotIdVal,
          10L,
          5000L,
          CustodyLocationRef(AreaIdVal.value),
          CustodyLocationRef(PoolIdVal.value),
          Res1,
          BaseTs + 9000L,
          None,
          BaseTs + 18L
        )
      )
    )
    val stXferAcq = foldMustSucceed(
      stXferPlanned,
      JournalEnvelopeAdapter.fromDeliveryTransferEvent(
        13L,
        DeliveryTransfer.persistenceIdFor(Xfer1),
        2L,
        Xfer1,
        WoId.value,
        DeliveryTransferEvent.TransferAcquireStarted(Xfer1, 1L, BaseTs + 19L)
      )
    )
    val stXferInTransit = foldMustSucceed(
      stXferAcq,
      JournalEnvelopeAdapter.fromDeliveryTransferEvent(
        14L,
        DeliveryTransfer.persistenceIdFor(Xfer1),
        3L,
        Xfer1,
        WoId.value,
        DeliveryTransferEvent.TransferMaterialAcquired(Xfer1, 1L, BaseTs + 20L)
      )
    )
    assert(
      SpatialConservationValidator.validateDerivedState(stXferInTransit, BaseTs + 21L) ==
        ProjectionOutcome.SucceededEmpty(stXferInTransit)
    )
    val inTransitSummary = SpatialConservationValidator.computeSummary(stXferInTransit)
    assert(inTransitSummary.equipmentActiveItems == 0L)
    assert(inTransitSummary.inTransitItems == 10L)
    val stCapReleased = foldMustSucceed(
      stXferInTransit,
      JournalEnvelopeAdapter.fromEquipmentManagerEvent(
        15L,
        EquipmentManager.persistenceIdFor(AreaIdVal),
        4L,
        AreaIdVal,
        WoId.value,
        EquipmentManagerEvent.AreaCapacityReleased(EabId, 20L, 512L, reconciledUnstarted = false, BaseTs + 22L)
      )
    )
    assert(
      SpatialConservationValidator.validateDerivedState(stCapReleased, BaseTs + 23L) ==
        ProjectionOutcome.SucceededEmpty(stCapReleased)
    )
    assert(stCapReleased.invariantWitness.departedAreaBatches.isEmpty)

    // Verify AreaPrepareFailedAccounted also cleans up departedAreaBatches (prevents removeDepartedBatch mutant)
    val stPrepFailClean = foldMustSucceed(
      stDeparted,
      JournalEnvelopeAdapter.fromEquipmentManagerEvent(
        12L,
        EquipmentManager.persistenceIdFor(AreaIdVal),
        4L,
        AreaIdVal,
        WoId.value,
        EquipmentManagerEvent.AreaPrepareFailedAccounted(
          EabId,
          CoreRejectCodes.harmless("PREP_ERR"),
          PrepareFailureAction.ReleaseAndReturnSameStep(20L, 512L, Vector(PbMain, PbSide)),
          BaseTs + 22L
        )
      )
    )
    assert(stPrepFailClean.lifecycle == ProjectionLifecycle.Running)
    assert(stPrepFailClean.invariantWitness.departedAreaBatches.isEmpty)

    // Deposit handoff window: Transfer(Depositing, Res1) + CustodyPool(Occupied, Res1) does NOT false-halt!
    val depositingXfer = DeliveryTransferView(
      transferId = Xfer1,
      processBatchId = PbMain,
      workOrderId = WoId,
      lotId = LotIdVal,
      itemCount = 10L,
      amountMinor = 5000L,
      custodyStage = DeliveryTransferStageNames.Depositing,
      destBinding = TransferDestBindingNames.Reserved,
      verificationStatus = TransferVerificationStatusNames.Clear,
      sourceLocation = CustodyLocationRef("eq-01"),
      destLocation = CustodyLocationRef(PoolIdVal.value),
      reservationId = Some(Res1),
      leaseExpiresAtMillis = Some(BaseTs + 9000L),
      attemptEpoch = 1L,
      divertCount = 0L,
      conveyanceUnitId = None,
      faultReason = None,
      resolution = None,
      updatedAtMillis = BaseTs + 8L,
      lastGlobalSeq = 8L
    )
    val stHandoff = stDep.copy(deliveryTransfers = Map(Xfer1 -> depositingXfer))
    assert(SpatialConservationValidator.findStructuralBreach(stHandoff) == None)

    // Finding #1a: Whitespace-padded destLocation during pool Depositing handoff does NOT false-halt!
    val paddedPoolXfer = depositingXfer.copy(destLocation = CustodyLocationRef(s"  ${PoolIdVal.value}  "))
    assert(
      SpatialConservationValidator.findStructuralBreach(
        stDep.copy(deliveryTransfers = Map(Xfer1 -> paddedPoolXfer))
      ) == None
    )

    // Finding #1b: Async AreaBatchPulled during Depositing to dest area (incl. whitespace-padded destLocation)
    val destAreaId = AreaId("area-dest-2")
    val destEabId = EquipmentAreaBatchId("eab-dest-2")
    val xferAreaId = TransferId("xfer-area-handoff")
    val seededDestArea =
      ReadSideFold.seedAreaCapacity(ReadSideProjectionState(), destAreaId, SampleCap, BaseTs)
    val stDestPlanned = foldMustSucceed(
      seededDestArea,
      JournalEnvelopeAdapter.fromDeliveryTransferEvent(
        1L,
        DeliveryTransfer.persistenceIdFor(xferAreaId),
        1L,
        xferAreaId,
        WoId.value,
        DeliveryTransferEvent.TransferPlanned(
          xferAreaId,
          PbMain,
          WoId,
          LotIdVal,
          10L,
          5000L,
          CustodyLocationRef(PoolIdVal.value),
          CustodyLocationRef(s" ${destAreaId.value} "),
          Res1,
          BaseTs + 9000L,
          None,
          BaseTs + 1L
        )
      )
    )
    val stDestAcqStart = foldMustSucceed(
      stDestPlanned,
      JournalEnvelopeAdapter.fromDeliveryTransferEvent(
        2L,
        DeliveryTransfer.persistenceIdFor(xferAreaId),
        2L,
        xferAreaId,
        WoId.value,
        DeliveryTransferEvent.TransferAcquireStarted(xferAreaId, 1L, BaseTs + 2L)
      )
    )
    val stDestInTransit = foldMustSucceed(
      stDestAcqStart,
      JournalEnvelopeAdapter.fromDeliveryTransferEvent(
        3L,
        DeliveryTransfer.persistenceIdFor(xferAreaId),
        3L,
        xferAreaId,
        WoId.value,
        DeliveryTransferEvent.TransferMaterialAcquired(xferAreaId, 1L, BaseTs + 3L)
      )
    )
    val stDestDepositing = foldMustSucceed(
      stDestInTransit,
      JournalEnvelopeAdapter.fromDeliveryTransferEvent(
        4L,
        DeliveryTransfer.persistenceIdFor(xferAreaId),
        4L,
        xferAreaId,
        WoId.value,
        DeliveryTransferEvent.TransferDepositStarted(xferAreaId, CustodyKey("ck-dest"), 2L, BaseTs + 4L)
      )
    )
    val stDestReg = foldMustSucceed(
      stDestDepositing,
      JournalEnvelopeAdapter.fromEquipmentManagerEvent(
        5L,
        EquipmentManager.persistenceIdFor(destAreaId),
        1L,
        destAreaId,
        WoId.value,
        EquipmentManagerEvent.AreaBatchRegistered(
          ManagerQueuedEntry(PbMain, WoId, LotIdVal, OrigLotId, 10L, 5000L, 256L, GroupKey("gk-dest"), BaseTs + 5L)
        )
      )
    )
    assert(SpatialConservationValidator.findStructuralBreach(stDestReg) == None)
    val stDestPulled = foldMustSucceed(
      stDestReg,
      JournalEnvelopeAdapter.fromEquipmentManagerEvent(
        6L,
        EquipmentManager.persistenceIdFor(destAreaId),
        2L,
        destAreaId,
        WoId.value,
        EquipmentManagerEvent.AreaBatchPulled(destEabId, PbMain, WoId, LotIdVal, 10L, 256L, Some(EqId), BaseTs + 6L)
      )
    )
    assert(SpatialConservationValidator.findStructuralBreach(stDestPulled) == None)
    assert(SpatialConservationValidator.computeSummary(stDestPulled).inTransitItems == 0L)
    assert(SpatialConservationValidator.computeSummary(stDestPulled).equipmentActiveItems == 10L)
    val stDestConfirmed = foldMustSucceed(
      stDestPulled,
      JournalEnvelopeAdapter.fromDeliveryTransferEvent(
        7L,
        DeliveryTransfer.persistenceIdFor(xferAreaId),
        5L,
        xferAreaId,
        WoId.value,
        DeliveryTransferEvent.TransferDepositConfirmed(xferAreaId, 2L, "rcpt-dest-2", BaseTs + 7L)
      )
    )
    assert(SpatialConservationValidator.findStructuralBreach(stDestConfirmed) == None)
    assert(stDestConfirmed.deliveryTransfers(xferAreaId).custodyStage == DeliveryTransferStageNames.Delivered)

    // Negative Probe 1: InTransit transfer while PbMain is STILL Occupied in CustodyPool -> I-11 HALT!
    val stDupLoc = stDep.copy(deliveryTransfers =
      Map(Xfer1 -> depositingXfer.copy(custodyStage = DeliveryTransferStageNames.InTransit))
    )
    SpatialConservationValidator.validateDerivedState(stDupLoc, BaseTs + 10L) match {
      case ProjectionOutcome.Transitioned("projectionPhase", "Halted", halted) =>
        assert(halted.lifecycle == ProjectionLifecycle.Halted(HaltCause.InvariantViolation))
        assert(halted.violations.last.invariantCode == ReadSideConstants.InvariantI11)
        assert(halted.violations.last.projectionHalted)
      case other => fail(s"Expected I-11 halt on duplicate location/unreleased source, got $other")
    }

    // Negative Probe 2: Pool cap breach (occupiedSlots + reservedSlots > maxBatchSlots) -> I-11 HALT!
    val badPool = stDep.custodyPools(PoolIdVal).copy(reservedSlots = 10L)
    val stCapBreach = stDep.copy(custodyPools = Map(PoolIdVal -> badPool))
    assert(
      SpatialConservationValidator.findStructuralBreach(stCapBreach).map(_.invariantCode) == Some(
        ReadSideConstants.InvariantI11
      )
    )

    // Negative Probe 3: Spatial over-accounting (25 items > 10 WorkOrder activeWip) -> I-11 HALT!
    val overRow = stDepMain.custodyPools(PoolIdVal).entries.head.copy(itemCount = 25L, amountMinor = 12500L)
    val overPart =
      stDepMain.custodyPools(PoolIdVal).partitions.head.copy(occupiedItems = 25L, occupiedAmountMinor = 12500L)
    val overPool = stDepMain
      .custodyPools(PoolIdVal)
      .copy(occupiedItems = 25L, occupiedAmountMinor = 12500L, partitions = Vector(overPart), entries = Vector(overRow))
    val stOver = stDepMain.copy(custodyPools = Map(PoolIdVal -> overPool))
    assert(
      SpatialConservationValidator.findStructuralBreach(stOver).map(_.invariantCode) == Some(
        ReadSideConstants.InvariantI11
      )
    )

    // Negative Probe 4: Completed CustodyReBatch with mismatched targetItems -> I-11 HALT!
    val badReBatch = CustodyReBatchView(
      reBatchId = ReBatch1,
      workOrderId = WoId,
      lotId = LotIdVal,
      reBatchPhase = CustodyReBatchPhaseNames.Completed,
      verificationStatus = ReBatchVerificationStatusNames.Clear,
      sourceProcessBatchIds = Vector(PbMain),
      targetProcessBatchIds = Vector(PbReBatchTarget),
      sourceItemsTotal = 10L,
      targetItemsTotal = 9L,
      sourceAmountMinorTotal = 5000L,
      targetAmountMinorTotal = 5000L,
      lineageReceiptId = Some("lin-1"),
      faultReason = None,
      resolution = None,
      updatedAtMillis = BaseTs + 12L,
      lastGlobalSeq = 9L
    )
    assert(
      SpatialConservationValidator
        .findStructuralBreach(stDep.copy(custodyReBatches = Map(ReBatch1 -> badReBatch)))
        .map(_.invariantCode) ==
        Some(ReadSideConstants.InvariantI11)
    )

    // Negative Probe 5: Cancelling negative/zero pool entries -> I-11 HALT (never masked by sum parity)
    val basePool = stDep.custodyPools(PoolIdVal)
    val baseEntry = basePool.entries.head
    val negPairPool = basePool.copy(
      occupiedSlots = 2L,
      occupiedItems = 5L,
      occupiedAmountMinor = 300L,
      partitions = Vector(
        basePool.partitions.head.copy(occupiedSlots = 2L, occupiedItems = 5L, occupiedAmountMinor = 300L)
      ),
      entries = Vector(
        baseEntry.copy(itemCount = 10L, amountMinor = 500L),
        baseEntry.copy(
          slotId = Slot2,
          reservationId = Res2,
          entryId = Some(Entry2),
          processBatchId = PbSide,
          itemCount = -5L,
          amountMinor = -200L
        )
      )
    )
    assert(
      SpatialConservationValidator
        .findStructuralBreach(stDep.copy(custodyPools = Map(PoolIdVal -> negPairPool)))
        .map(_.invariantCode) == Some(ReadSideConstants.InvariantI11)
    )
    val zeroEntryPool = basePool.copy(
      occupiedSlots = 2L,
      occupiedItems = 10L,
      occupiedAmountMinor = 5000L,
      partitions = Vector(
        basePool.partitions.head.copy(occupiedSlots = 2L, occupiedItems = 10L, occupiedAmountMinor = 5000L)
      ),
      entries = Vector(
        baseEntry,
        baseEntry.copy(
          slotId = Slot2,
          reservationId = Res2,
          entryId = Some(Entry2),
          processBatchId = PbSide,
          itemCount = 0L,
          amountMinor = 0L
        )
      )
    )
    assert(
      SpatialConservationValidator
        .findStructuralBreach(stDep.copy(custodyPools = Map(PoolIdVal -> zeroEntryPool)))
        .map(_.invariantCode) == Some(ReadSideConstants.InvariantI11)
    )

    // Negative Probe 6: Dirty Closed pool retaining entry/counters -> I-11 HALT & validatePoolClosed rejects non-zero items
    val dirtyClosedPool = basePool.copy(poolPhase = CustodyPoolPhaseNames.Closed)
    assert(
      SpatialConservationValidator
        .findStructuralBreach(stDep.copy(custodyPools = Map(PoolIdVal -> dirtyClosedPool)))
        .map(_.invariantCode) == Some(ReadSideConstants.InvariantI11)
    )
    val corruptDrainingPool = basePool.copy(
      poolPhase = CustodyPoolPhaseNames.Draining,
      occupiedSlots = 0L,
      reservedSlots = 0L,
      occupiedItems = 1L,
      entries = Vector.empty
    )
    val closeEv = CustodyPoolEvent.CustodyPoolClosed(PoolIdVal, "op-close", "close-corrupt", BaseTs + 90L)
    val closeEnv =
      JournalEnvelopeAdapter.fromCustodyPoolEvent(
        99L,
        CustodyPool.persistenceIdFor(PoolIdVal),
        99L,
        PoolIdVal,
        WoId.value,
        closeEv
      )
    assert(
      CustodyReadSideValidator.validatePool(
        ReadSideProjectionState(custodyPools = Map(PoolIdVal -> corruptDrainingPool)),
        closeEnv,
        PoolIdVal,
        closeEv
      ) == Left(CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionStoredFlagConflict))
    )

    // Negative Probe 7: Depositing handoff parity — mismatched itemCount/amountMinor/lotId MUST NOT suppress transfer!
    val mismatchedPoolXfer = depositingXfer.copy(itemCount = 7L)
    assert(
      SpatialConservationValidator
        .findStructuralBreach(stDep.copy(deliveryTransfers = Map(Xfer1 -> mismatchedPoolXfer)))
        .map(_.invariantCode) == Some(ReadSideConstants.InvariantI11)
    )
    val mismatchedAmtPoolXfer = depositingXfer.copy(amountMinor = 4000L)
    assert(
      SpatialConservationValidator
        .findStructuralBreach(stDep.copy(deliveryTransfers = Map(Xfer1 -> mismatchedAmtPoolXfer)))
        .map(_.invariantCode) == Some(ReadSideConstants.InvariantI11)
    )
    val mismatchedLotPoolXfer = depositingXfer.copy(lotId = LotId("lot-wrong"))
    assert(
      SpatialConservationValidator
        .findStructuralBreach(stDep.copy(deliveryTransfers = Map(Xfer1 -> mismatchedLotPoolXfer)))
        .map(_.invariantCode) == Some(ReadSideConstants.InvariantI11)
    )
    val destAreaXfer = depositingXfer.copy(
      sourceLocation = CustodyLocationRef(PoolIdVal.value),
      destLocation = CustodyLocationRef(AreaIdVal.value),
      itemCount = 9L
    )
    assert(
      SpatialConservationValidator
        .findStructuralBreach(stGrpLoaded.copy(deliveryTransfers = Map(Xfer1 -> destAreaXfer)))
        .map(_.invariantCode) == Some(ReadSideConstants.InvariantI11)
    )

    // Negative Probe 8: Depositing handoff against ActiveAreaBatchWitness with None workOrderId/lotId or empty batchMembers MUST fail closed with I-11
    val matchingDestAreaXfer = destAreaXfer.copy(itemCount = 10L)
    assert(
      SpatialConservationValidator.findStructuralBreach(
        stGrpLoaded.copy(deliveryTransfers = Map(Xfer1 -> matchingDestAreaXfer))
      ) == None
    )
    val baseAreaWitnessMap = stGrpLoaded.invariantWitness.activeAreaBatches(AreaIdVal)
    val (baseEabId, baseWitness) = baseAreaWitnessMap.head
    val witnessNoWo = baseWitness.copy(batchMembers = baseWitness.batchMembers.map(_.copy(workOrderId = None)))
    val witnessNoLot = baseWitness.copy(batchMembers = baseWitness.batchMembers.map(_.copy(lotId = None)))
    val witnessEmptyMembers = baseWitness.copy(batchMembers = Vector.empty)
    for (badWitness <- Vector(witnessNoWo, witnessNoLot, witnessEmptyMembers)) {
      val stBadWitness = stGrpLoaded.copy(
        deliveryTransfers = Map(Xfer1 -> matchingDestAreaXfer),
        invariantWitness = stGrpLoaded.invariantWitness.copy(
          activeAreaBatches = Map(AreaIdVal -> Map(baseEabId -> badWitness))
        )
      )
      assert(
        SpatialConservationValidator.findStructuralBreach(stBadWitness).map(_.invariantCode) == Some(
          ReadSideConstants.InvariantI11
        )
      )
    }

    // Negative Probe 9: Dirty Closed pool with zero global counters & empty entries but non-zero partition usage -> I-11 HALT
    val zeroGlobalDirtyPartClosed = basePool.copy(
      poolPhase = CustodyPoolPhaseNames.Closed,
      occupiedSlots = 0L,
      reservedSlots = 0L,
      occupiedItems = 0L,
      reservedItems = 0L,
      occupiedAmountMinor = 0L,
      reservedAmountMinor = 0L,
      entries = Vector.empty,
      partitions = Vector(basePool.partitions.head.copy(occupiedItems = 10L))
    )
    assert(
      SpatialConservationValidator
        .findStructuralBreach(stDep.copy(custodyPools = Map(PoolIdVal -> zeroGlobalDirtyPartClosed)))
        .map(_.invariantCode) == Some(ReadSideConstants.InvariantI11)
    )
  }
}

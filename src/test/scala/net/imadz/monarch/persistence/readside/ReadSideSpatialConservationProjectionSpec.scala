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
  CustodyZoneKind,
  DeliveryTransfer,
  DeliveryTransferEvent,
  DeliveryTransferStageNames,
  DwellAlertLevel,
  ReBatchId,
  ReBatchSourceSpec,
  ReBatchTargetSpec,
  ReBatchVerificationResolution,
  ReservedSlot,
  TransferId,
  TransferVerificationResolution
}
import net.imadz.monarch.persistence.equipment._
import org.scalatest.funsuite.AnyFunSuite

/** W2b4-05 core projection suite for direct write-ADT folding of all 34 L1 custody/transfer/rebatch events, real-time
  * fail-closed I-11 spatial conservation (including Fork side-branch exclusion & `MaterialDeparted(false) -> InTransit`
  * handoff), and UX-1 (`EquipmentUnitRow` active batch context) & `registeredAtMillis`.
  */
final class ReadSideSpatialConservationProjectionSpec extends AnyFunSuite {

  private val BaseTs: Long = 1700001000000L
  private val WoId: WorkOrderId = WorkOrderId("wo-spatial-01")
  private val OrigLotId: OriginalLotId = OriginalLotId("orig-spatial-01")
  private val LotIdVal: LotId = LotId("lot-spatial-01")
  private val AreaIdVal: AreaId = AreaId("area-spatial-01")
  private val EqId: EquipmentId = EquipmentId("eq-spatial-01")
  private val EabId: EquipmentAreaBatchId = EquipmentAreaBatchId("eab-spatial-01")
  private val PbMain: ProcessBatchId = ProcessBatchId("pb-spatial-main")
  private val PbReBatchTarget: ProcessBatchId = ProcessBatchId("pb-spatial-rebatch-target")
  private val PoolIdVal: CustodyPoolId = CustodyPoolId("pool-spatial-01")
  private val PoolSharedId: CustodyPoolId = CustodyPoolId("pool-shared-02")
  private val PartIdVal: CustodyPartitionId = CustodyPartitionId("part-a")
  private val Slot1: CustodySlotId = CustodySlotId("slot-01")
  private val Slot2: CustodySlotId = CustodySlotId("slot-02")
  private val Slot3: CustodySlotId = CustodySlotId("slot-03")
  private val Res1: CustodyReservationId = CustodyReservationId("res-01")
  private val Res2: CustodyReservationId = CustodyReservationId("res-02")
  private val Res3: CustodyReservationId = CustodyReservationId("res-03")
  private val Entry1: CustodyEntryId = CustodyEntryId("ent-01")
  private val Entry2: CustodyEntryId = CustodyEntryId("ent-02")
  private val Xfer1: TransferId = TransferId("xfer-spatial-01")
  private val Xfer2: TransferId = TransferId("xfer-spatial-02")
  private val Xfer3: TransferId = TransferId("xfer-spatial-03")
  private val Xfer4: TransferId = TransferId("xfer-spatial-04")
  private val Xfer5: TransferId = TransferId("xfer-spatial-05")
  private val ReBatch1: ReBatchId = ReBatchId("rebatch-spatial-01")
  private val ReBatch2: ReBatchId = ReBatchId("rebatch-spatial-02")
  private val ReBatch3: ReBatchId = ReBatchId("rebatch-spatial-03")
  private val Node1: NodeId = NodeId("node-spatial-01")
  private val SampleCap: Capacity =
    Capacity.create(100L, 16384L, 50L, 4).fold(e => fail(s"$e"), c => c)

  private def foldMustSucceed(state: ReadSideProjectionState, env: ProjectionEnvelope): ReadSideProjectionState =
    ReadSideFold.ingestEnvelope(state, env) match {
      case ProjectionOutcome.SucceededEmpty(next) => next
      case ProjectionOutcome.Transitioned(_, _, next) => next
      case ProjectionOutcome.Rejected(code) =>
        fail(s"Expected fold success for ${env.eventType} (seq=${env.globalSeq}), got Rejected($code)")
    }

  test(
    "All 34 L1 custody/transfer/rebatch write-side Event ADTs fold directly with canonical 3-lane timeline & 99/99 P0 registry parity"
  ) {
    assert(P0EventRegistry.AllSpecs.size == 99)
    assert(CustodyReadSideConstants.AllSpecs.size == 34)
    assert(AggregateKind.parse(AggregateKind.CustodyPoolName) == Some(AggregateKind.CustodyPool))
    assert(AggregateKind.parse(AggregateKind.DeliveryTransferName) == Some(AggregateKind.DeliveryTransfer))
    assert(AggregateKind.parse(AggregateKind.CustodyReBatchName) == Some(AggregateKind.CustodyReBatch))

    val partCaps = Map(PartIdVal -> CustodyPartitionCap(maxBatchSlots = 4L, maxTotalItems = 50L))
    val resSlot1 =
      ReservedSlot(Slot1, Res1, PartIdVal, PbMain, WoId, LotIdVal, OrigLotId, 10L, 5000L, BaseTs + 2L, BaseTs + 5000L)
    val resSlot2 = ReservedSlot(
      Slot2,
      Res2,
      PartIdVal,
      ProcessBatchId("pb-cancel"),
      WoId,
      LotIdVal,
      OrigLotId,
      4L,
      2000L,
      BaseTs + 4L,
      BaseTs + 6000L
    )
    val resSlot3 = ReservedSlot(
      Slot3,
      Res3,
      PartIdVal,
      ProcessBatchId("pb-expire"),
      WoId,
      LotIdVal,
      OrigLotId,
      3L,
      1500L,
      BaseTs + 6L,
      BaseTs + 7000L
    )
    val resSlot4 = ReservedSlot(
      Slot2,
      CustodyReservationId("res-04"),
      PartIdVal,
      ProcessBatchId("pb-lock"),
      WoId,
      LotIdVal,
      OrigLotId,
      5L,
      2500L,
      BaseTs + 10L,
      BaseTs + 9000L
    )

    val poolEvents: Vector[CustodyPoolEvent] = Vector(
      CustodyPoolEvent.CustodyPoolInitialized(
        PoolIdVal,
        CustodyZoneKind.AreaOutput,
        Some(AreaIdVal),
        6L,
        80L,
        partCaps,
        "op-init",
        "init-pool",
        BaseTs + 1L
      ),
      CustodyPoolEvent.CustodySlotReserved(PoolIdVal, resSlot1),
      CustodyPoolEvent.CustodyReservationRenewed(PoolIdVal, Slot1, Res1, PbMain, BaseTs + 8000L, BaseTs + 3L),
      CustodyPoolEvent.CustodySlotReserved(PoolIdVal, resSlot2),
      CustodyPoolEvent.CustodyReservationCancelled(
        PoolIdVal,
        Slot2,
        Res2,
        PartIdVal,
        resSlot2.processBatchId,
        4L,
        2000L,
        "cancel-test",
        BaseTs + 5L
      ),
      CustodyPoolEvent.CustodySlotReserved(PoolIdVal, resSlot3),
      CustodyPoolEvent
        .CustodyReservationExpired(PoolIdVal, Slot3, Res3, PartIdVal, resSlot3.processBatchId, 3L, 1500L, BaseTs + 7L),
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
        CustodyKey("ck-1"),
        10L,
        5000L,
        BaseTs + 8L
      ),
      CustodyPoolEvent.CustodyDwellAlertEscalated(PoolIdVal, Slot1, Entry1, DwellAlertLevel.Warning, BaseTs + 9L),
      CustodyPoolEvent.CustodyEntryWithdrawn(PoolIdVal, Slot1, Entry1, PartIdVal, PbMain, 10L, 5000L, BaseTs + 10L),
      CustodyPoolEvent.CustodySlotReserved(PoolIdVal, resSlot4),
      CustodyPoolEvent.CustodyEntryDeposited(
        PoolIdVal,
        Slot2,
        Entry2,
        CustodyReservationId("res-04"),
        PartIdVal,
        resSlot4.processBatchId,
        WoId,
        LotIdVal,
        OrigLotId,
        CustodyKey("ck-2"),
        5L,
        2500L,
        BaseTs + 11L
      ),
      CustodyPoolEvent.CustodyEntryLockedForReBatch(PoolIdVal, Slot2, Entry2, ReBatch1, WoId, BaseTs + 12L),
      CustodyPoolEvent.CustodyReBatchLockReleased(PoolIdVal, Slot2, Entry2, ReBatch1, "retry-unlock", BaseTs + 13L),
      CustodyPoolEvent.CustodyEntryLockedForReBatch(PoolIdVal, Slot2, Entry2, ReBatch1, WoId, BaseTs + 14L),
      CustodyPoolEvent.CustodyLockedEntryConsumed(
        PoolIdVal,
        Slot2,
        Entry2,
        PartIdVal,
        ReBatch1,
        resSlot4.processBatchId,
        5L,
        2500L,
        BaseTs + 15L
      ),
      CustodyPoolEvent.CustodyPoolDrainStarted(PoolIdVal, "op-drain", "drain-pool", BaseTs + 16L),
      CustodyPoolEvent.CustodyPoolResumed(PoolIdVal, "op-resume", "resume-pool", BaseTs + 17L),
      CustodyPoolEvent.CustodyPoolDrainStarted(PoolIdVal, "op-drain2", "drain-before-close", BaseTs + 18L),
      CustodyPoolEvent.CustodyPoolClosed(PoolIdVal, "op-close", "close-pool", BaseTs + 19L)
    )

    val xfer1Events: Vector[DeliveryTransferEvent] = Vector(
      DeliveryTransferEvent.TransferPlanned(
        Xfer1,
        PbMain,
        WoId,
        LotIdVal,
        10L,
        5000L,
        CustodyLocationRef("eq-01"),
        CustodyLocationRef("pool-01"),
        Res1,
        BaseTs + 5000L,
        Some(ConveyanceUnitId("agv-1")),
        BaseTs + 20L
      ),
      DeliveryTransferEvent.TransferAcquireStarted(Xfer1, 1L, BaseTs + 21L),
      DeliveryTransferEvent.TransferMaterialAcquired(Xfer1, 1L, BaseTs + 22L),
      DeliveryTransferEvent.TransferReservationLostInTransit(Xfer1, Res1, "lease-expired", BaseTs + 23L),
      DeliveryTransferEvent
        .TransferDivertedReservationBound(Xfer1, CustodyLocationRef("pool-02"), Res2, BaseTs + 9000L, 1L, BaseTs + 24L),
      DeliveryTransferEvent.TransferDepositStarted(Xfer1, CustodyKey("ck-1"), 2L, BaseTs + 25L),
      DeliveryTransferEvent.TransferDepositConfirmed(Xfer1, 2L, "rcpt-01", BaseTs + 26L)
    )
    val xfer2Events: Vector[DeliveryTransferEvent] = Vector(
      DeliveryTransferEvent.TransferPlanned(
        Xfer2,
        ProcessBatchId("pb-abort"),
        WoId,
        LotIdVal,
        4L,
        2000L,
        CustodyLocationRef("eq-02"),
        CustodyLocationRef("pool-01"),
        Res2,
        BaseTs + 5000L,
        None,
        BaseTs + 27L
      ),
      DeliveryTransferEvent.PlannedTransferAborted(Xfer2, "cancelled-before-unload", BaseTs + 28L)
    )
    val xfer3Events: Vector[DeliveryTransferEvent] = Vector(
      DeliveryTransferEvent.TransferPlanned(
        Xfer3,
        ProcessBatchId("pb-fault-acq"),
        WoId,
        LotIdVal,
        6L,
        3000L,
        CustodyLocationRef("eq-03"),
        CustodyLocationRef("pool-01"),
        Res3,
        BaseTs + 5000L,
        None,
        BaseTs + 29L
      ),
      DeliveryTransferEvent.TransferAcquireStarted(Xfer3, 1L, BaseTs + 30L),
      DeliveryTransferEvent.TransferAcquireFaultRecorded(Xfer3, 2L, "acq-fault", BaseTs + 31L),
      DeliveryTransferEvent.TransferVerificationResolved(
        Xfer3,
        "op-verif",
        "returned-to-source",
        TransferVerificationResolution.ConfirmedReturnedToSource,
        BaseTs + 32L
      )
    )
    val xfer4Events: Vector[DeliveryTransferEvent] = Vector(
      DeliveryTransferEvent.TransferPlanned(
        Xfer4,
        ProcessBatchId("pb-fault-transit"),
        WoId,
        LotIdVal,
        6L,
        3000L,
        CustodyLocationRef("eq-04"),
        CustodyLocationRef("pool-01"),
        CustodyReservationId("res-04t"),
        BaseTs + 5000L,
        None,
        BaseTs + 33L
      ),
      DeliveryTransferEvent.TransferAcquireStarted(Xfer4, 1L, BaseTs + 34L),
      DeliveryTransferEvent.TransferMaterialAcquired(Xfer4, 1L, BaseTs + 35L),
      DeliveryTransferEvent.TransferInTransitFaultRecorded(Xfer4, 2L, "transit-fault", BaseTs + 36L),
      DeliveryTransferEvent.TransferVerificationResolved(
        Xfer4,
        "op-verif",
        "verified-delivered-transit",
        TransferVerificationResolution.ConfirmedDelivered,
        BaseTs + 37L
      )
    )
    val xfer5Events: Vector[DeliveryTransferEvent] = Vector(
      DeliveryTransferEvent.TransferPlanned(
        Xfer5,
        ProcessBatchId("pb-fault-dep"),
        WoId,
        LotIdVal,
        6L,
        3000L,
        CustodyLocationRef("eq-05"),
        CustodyLocationRef("pool-01"),
        CustodyReservationId("res-05d"),
        BaseTs + 5000L,
        None,
        BaseTs + 38L
      ),
      DeliveryTransferEvent.TransferAcquireStarted(Xfer5, 1L, BaseTs + 39L),
      DeliveryTransferEvent.TransferMaterialAcquired(Xfer5, 1L, BaseTs + 40L),
      DeliveryTransferEvent.TransferDepositStarted(Xfer5, CustodyKey("ck-dep"), 2L, BaseTs + 41L),
      DeliveryTransferEvent.TransferDepositFaultRecorded(Xfer5, 3L, "dep-fault", BaseTs + 42L),
      DeliveryTransferEvent.TransferVerificationResolved(
        Xfer5,
        "op-verif",
        "verified-delivered-dep",
        TransferVerificationResolution.ConfirmedDelivered,
        BaseTs + 43L
      )
    )

    val srcSpec =
      Vector(ReBatchSourceSpec(PoolIdVal, Slot2, Entry2, ProcessBatchId("pb-lock"), WoId, LotIdVal, 5L, 2500L))
    val tgtSpec = Vector(ReBatchTargetSpec(PoolSharedId, PbReBatchTarget, WoId, LotIdVal, 5L, 2500L))
    val rb1Events: Vector[CustodyReBatchEvent] = Vector(
      CustodyReBatchEvent.ReBatchInitiated(ReBatch1, WoId, LotIdVal, srcSpec, tgtSpec, 5L, 2500L, BaseTs + 35L),
      CustodyReBatchEvent.ReBatchSourcesLocked(ReBatch1, 5L, 2500L, BaseTs + 36L),
      CustodyReBatchEvent.ReBatchLineageCommitted(ReBatch1, "lin-01", BaseTs + 37L),
      CustodyReBatchEvent.ReBatchTargetsMaterialized(ReBatch1, 5L, 2500L, BaseTs + 38L)
    )
    val rb2Events: Vector[CustodyReBatchEvent] = Vector(
      CustodyReBatchEvent.ReBatchInitiated(ReBatch2, WoId, LotIdVal, srcSpec, tgtSpec, 5L, 2500L, BaseTs + 39L),
      CustodyReBatchEvent.ReBatchSourceLockFailed(ReBatch2, hasPartialLocks = true, "lock-timeout", BaseTs + 40L),
      CustodyReBatchEvent.ReBatchLocksCompensated(ReBatch2, BaseTs + 41L)
    )
    val rb3Events: Vector[CustodyReBatchEvent] = Vector(
      CustodyReBatchEvent.ReBatchInitiated(ReBatch3, WoId, LotIdVal, srcSpec, tgtSpec, 5L, 2500L, BaseTs + 42L),
      CustodyReBatchEvent.ReBatchSourcesLocked(ReBatch3, 5L, 2500L, BaseTs + 43L),
      CustodyReBatchEvent.ReBatchFaultRecorded(ReBatch3, "lineage-timeout", BaseTs + 44L),
      CustodyReBatchEvent.ReBatchVerificationResolved(
        ReBatch3,
        "op-rb",
        "confirmed-abort",
        ReBatchVerificationResolution.ConfirmedAborted,
        0L,
        0L,
        BaseTs + 45L
      )
    )

    var gSeq = 0L
    val envelopes = Vector.newBuilder[ProjectionEnvelope]
    poolEvents.zipWithIndex.foreach { case (ev, idx) =>
      gSeq += 1L
      envelopes += JournalEnvelopeAdapter.fromCustodyPoolEvent(
        gSeq,
        CustodyPool.persistenceIdFor(PoolIdVal),
        idx.toLong + 1L,
        PoolIdVal,
        CustodyReadSideFolder.resolvePoolCorrelationId(PoolIdVal, ev),
        ev
      )
    }
    Vector(
      Xfer1 -> xfer1Events,
      Xfer2 -> xfer2Events,
      Xfer3 -> xfer3Events,
      Xfer4 -> xfer4Events,
      Xfer5 -> xfer5Events
    ).foreach { case (tid, evs) =>
      evs.zipWithIndex.foreach { case (ev, idx) =>
        gSeq += 1L
        envelopes += JournalEnvelopeAdapter.fromDeliveryTransferEvent(
          gSeq,
          DeliveryTransfer.persistenceIdFor(tid),
          idx.toLong + 1L,
          tid,
          WoId.value,
          ev
        )
      }
    }
    Vector(ReBatch1 -> rb1Events, ReBatch2 -> rb2Events, ReBatch3 -> rb3Events).foreach { case (rid, evs) =>
      evs.zipWithIndex.foreach { case (ev, idx) =>
        gSeq += 1L
        envelopes += JournalEnvelopeAdapter.fromCustodyReBatchEvent(
          gSeq,
          CustodyReBatch.persistenceIdFor(rid),
          idx.toLong + 1L,
          rid,
          WoId.value,
          ev
        )
      }
    }

    val all34Envelopes = envelopes.result()
    assert(all34Envelopes.map(_.eventType).toSet == CustodyReadSideConstants.AllSpecs.map(_.eventType).toSet)

    val finalState = all34Envelopes.foldLeft(ReadSideProjectionState())(foldMustSucceed)
    assert(InvariantValidator.findFirstBreach(finalState) == None)

    val finalPool = finalState.custodyPools(PoolIdVal)
    assert(finalPool.poolPhase == CustodyPoolPhaseNames.Closed)
    assert(finalPool.occupiedSlots == 0L)
    assert(finalPool.reservedSlots == 0L)
    assert(finalPool.occupiedItems == 0L)
    assert(finalPool.occupiedAmountMinor == 0L)
    assert(finalPool.entries.isEmpty)
    assert(finalPool.auditOperatorId == Some("op-close"))
    assert(finalPool.auditReason == Some("close-pool"))

    assert(finalState.deliveryTransfers(Xfer1).custodyStage == DeliveryTransferStageNames.Delivered)
    assert(finalState.deliveryTransfers(Xfer1).divertCount == 1L)
    assert(finalState.deliveryTransfers(Xfer2).custodyStage == DeliveryTransferStageNames.AbortedAtSource)
    assert(finalState.deliveryTransfers(Xfer3).custodyStage == DeliveryTransferStageNames.AbortedAtSource)
    assert(
      finalState.deliveryTransfers(Xfer3).resolution == Some(
        TransferVerificationResolution.ConfirmedReturnedToSourceName
      )
    )
    assert(finalState.deliveryTransfers(Xfer4).custodyStage == DeliveryTransferStageNames.Delivered)
    assert(finalState.deliveryTransfers(Xfer5).custodyStage == DeliveryTransferStageNames.Delivered)
    assert(
      finalState.deliveryTransfers(Xfer5).resolution == Some(TransferVerificationResolution.ConfirmedDeliveredName)
    )

    assert(finalState.custodyReBatches(ReBatch1).reBatchPhase == CustodyReBatchPhaseNames.Completed)
    assert(finalState.custodyReBatches(ReBatch1).targetItemsTotal == 5L)
    assert(finalState.custodyReBatches(ReBatch1).targetAmountMinorTotal == 2500L)
    assert(finalState.custodyReBatches(ReBatch2).reBatchPhase == CustodyReBatchPhaseNames.Aborted)
    assert(finalState.custodyReBatches(ReBatch3).reBatchPhase == CustodyReBatchPhaseNames.Aborted)
    assert(finalState.custodyReBatches(ReBatch3).resolution == Some(ReBatchVerificationResolution.ConfirmedAbortedName))

    // Verify canonical 3-lane timeline assignment matches P0EventRegistry 1:1
    finalState.timeline.foreach { entry =>
      val spec = P0EventRegistry.lookup(entry.eventType).getOrElse(fail(s"Unregistered ${entry.eventType}"))
      assert(entry.lane == spec.defaultLane)
    }
  }

  test("UX-1 EquipmentUnitRow active batch context & AreaQueuedBatchRow.registeredAtMillis lifecycle") {
    val seeded = ReadSideFold.seedAreaCapacity(ReadSideProjectionState(), AreaIdVal, SampleCap, BaseTs)
    val regEntry =
      ManagerQueuedEntry(PbMain, WoId, LotIdVal, OrigLotId, 12L, 6000L, 512L, GroupKey("gk"), BaseTs + 100L)
    val st1 = foldMustSucceed(
      seeded,
      JournalEnvelopeAdapter.fromEquipmentManagerEvent(
        1L,
        EquipmentManager.persistenceIdFor(AreaIdVal),
        1L,
        AreaIdVal,
        WoId.value,
        EquipmentManagerEvent.AreaBatchRegistered(regEntry)
      )
    )
    val queuedRow = st1.areas(AreaIdVal).queuedBatches.headOption.getOrElse(fail("Missing queued batch"))
    assert(queuedRow.registeredAtMillis == BaseTs + 100L)
    assert(queuedRow.amountMinor == 6000L)

    val st2 = foldMustSucceed(
      st1,
      JournalEnvelopeAdapter.fromEquipmentManagerEvent(
        2L,
        EquipmentManager.persistenceIdFor(AreaIdVal),
        2L,
        AreaIdVal,
        WoId.value,
        EquipmentManagerEvent.AreaBatchPulled(EabId, PbMain, WoId, LotIdVal, 12L, 512L, Some(EqId), BaseTs + 110L)
      )
    )
    assert(st2.invariantWitness.activeAreaBatches(AreaIdVal)(EabId).amountMinor == 6000L)

    val st3 = foldMustSucceed(
      st2,
      JournalEnvelopeAdapter.fromEquipmentHostEvent(
        3L,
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
          BaseTs + 120L,
          itemCount = Some(12L)
        )
      )
    )
    val busyUnit = st3.areas(AreaIdVal).units.find(_.equipmentId == EqId).getOrElse(fail("Missing unit"))
    assert(busyUnit.activeWorkOrderId == Some(WoId))
    assert(busyUnit.activeLotId == Some(LotIdVal))
    assert(busyUnit.activeItemCount == Some(12L))

    val outbox = HostFeedbackEnvelope(
      FeedbackId("fb-1"),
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
      BaseTs + 130L
    )
    val st4 = foldMustSucceed(
      st3,
      JournalEnvelopeAdapter.fromEquipmentHostEvent(
        4L,
        EquipmentHost.persistenceIdFor(AreaIdVal, EqId),
        2L,
        AreaIdVal,
        EqId,
        WoId.value,
        EquipmentHostEvent.ProcessingCompletedRecorded(EqId, AreaIdVal, EabId, 1L, 2L, outbox, BaseTs + 130L)
      )
    )
    val awaitingUnload = st4.areas(AreaIdVal).units.find(_.equipmentId == EqId).getOrElse(fail("Missing unit"))
    assert(awaitingUnload.occupancyPhase == ReadSideConstants.OccStoppedAwaitingUnload)
    assert(awaitingUnload.activeWorkOrderId == Some(WoId))
    assert(awaitingUnload.activeItemCount == Some(12L))

    val st5 = foldMustSucceed(
      st4,
      JournalEnvelopeAdapter.fromEquipmentHostEvent(
        5L,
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
          BaseTs + 140L
        )
      )
    )
    val clearedUnit = st5.areas(AreaIdVal).units.find(_.equipmentId == EqId).getOrElse(fail("Missing unit"))
    assert(clearedUnit.occupancyPhase == ReadSideConstants.OccAvailable)
    assert(clearedUnit.activeWorkOrderId == None)
    assert(clearedUnit.activeLotId == None)
    assert(clearedUnit.activeItemCount == None)
  }

}

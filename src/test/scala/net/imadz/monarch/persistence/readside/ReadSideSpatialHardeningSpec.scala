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
  TransferVerificationResolution,
  TransferVerificationStatusNames
}
import net.imadz.monarch.persistence.equipment._
import org.scalatest.funsuite.AnyFunSuite

final class ReadSideSpatialHardeningSpec extends AnyFunSuite {

  private val BaseTs: Long = 1700002000000L
  private val WoId: WorkOrderId = WorkOrderId("wo-hard-01")
  private val OtherWoId: WorkOrderId = WorkOrderId("wo-hard-other")
  private val OrigLotId: OriginalLotId = OriginalLotId("orig-hard-01")
  private val LotIdVal: LotId = LotId("lot-hard-01")
  private val OtherLotId: LotId = LotId("lot-hard-other")
  private val AreaIdVal: AreaId = AreaId("area-hard-01")
  private val EqId: EquipmentId = EquipmentId("eq-hard-01")
  private val EabId: EquipmentAreaBatchId = EquipmentAreaBatchId("eab-hard-01")
  private val Pb1: ProcessBatchId = ProcessBatchId("pb-hard-01")
  private val Pb2: ProcessBatchId = ProcessBatchId("pb-hard-02")
  private val PbTarget: ProcessBatchId = ProcessBatchId("pb-hard-tgt")
  private val Pool1: CustodyPoolId = CustodyPoolId("pool-hard-01")
  private val Pool2: CustodyPoolId = CustodyPoolId("pool-hard-02")
  private val Part1: CustodyPartitionId = CustodyPartitionId("part-1")
  private val Part2: CustodyPartitionId = CustodyPartitionId("part-2")
  private val Slot1: CustodySlotId = CustodySlotId("slot-h1")
  private val Slot2: CustodySlotId = CustodySlotId("slot-h2")
  private val Res1: CustodyReservationId = CustodyReservationId("res-h1")
  private val Res2: CustodyReservationId = CustodyReservationId("res-h2")
  private val Entry1: CustodyEntryId = CustodyEntryId("ent-h1")
  private val Entry2: CustodyEntryId = CustodyEntryId("ent-h2")
  private val Xfer1: TransferId = TransferId("xfer-hard-01")
  private val Rb1: ReBatchId = ReBatchId("rb-hard-01")
  private val Node1: NodeId = NodeId("node-hard-01")
  private val SampleCap: Capacity = Capacity.create(100L, 16384L, 50L, 4).fold(e => fail(s"$e"), identity)

  private def rej(code: String): ProjectionOutcome =
    ProjectionOutcome.Rejected(CoreRejectCodes.harmless(code))

  private def foldOk(state: ReadSideProjectionState, env: ProjectionEnvelope): ReadSideProjectionState =
    ReadSideFold.ingestEnvelope(state, env) match {
      case ProjectionOutcome.SucceededEmpty(next) => next
      case ProjectionOutcome.Transitioned(_, _, next) => next
      case ProjectionOutcome.Rejected(code) => fail(s"Unexpected reject $code on ${env.eventType}")
    }

  private def poolEnv(seq: Long, aggSeq: Long, ev: CustodyPoolEvent): ProjectionEnvelope =
    JournalEnvelopeAdapter.fromCustodyPoolEvent(
      seq,
      CustodyPool.persistenceIdFor(Pool1),
      aggSeq,
      Pool1,
      CustodyReadSideFolder.resolvePoolCorrelationId(Pool1, ev),
      ev
    )

  private def xferEnv(seq: Long, aggSeq: Long, ev: DeliveryTransferEvent): ProjectionEnvelope =
    JournalEnvelopeAdapter.fromDeliveryTransferEvent(
      seq,
      DeliveryTransfer.persistenceIdFor(Xfer1),
      aggSeq,
      Xfer1,
      WoId.value,
      ev
    )

  private def rbEnv(seq: Long, aggSeq: Long, ev: CustodyReBatchEvent): ProjectionEnvelope =
    JournalEnvelopeAdapter.fromCustodyReBatchEvent(
      seq,
      CustodyReBatch.persistenceIdFor(Rb1),
      aggSeq,
      Rb1,
      WoId.value,
      ev
    )

  test("CustodyReadSideValidator fail-closed: blank partition, closed resurrection, duplicate slot, parity & locks") {
    val partCaps = Map(Part1 -> CustodyPartitionCap(2L, 30L), Part2 -> CustodyPartitionCap(2L, 30L))
    // Blank partitionId rejected
    val badInit = CustodyPoolEvent.CustodyPoolInitialized(
      Pool1,
      CustodyZoneKind.SharedStaging,
      None,
      4L,
      60L,
      Map(CustodyPartitionId("   ") -> CustodyPartitionCap(2L, 30L)),
      "op",
      "init",
      BaseTs + 1L
    )
    assert(
      ReadSideFold.ingestEnvelope(ReadSideProjectionState(), poolEnv(1L, 1L, badInit)) ==
        rej(ReadSideRejectCodes.ProjectionInvalidEnvelopeIdentity)
    )

    // Initialize clean pool
    val initEv = CustodyPoolEvent.CustodyPoolInitialized(
      Pool1,
      CustodyZoneKind.SharedStaging,
      None,
      4L,
      60L,
      partCaps,
      "op-init",
      "init-pool",
      BaseTs + 1L
    )
    val stInit = foldOk(ReadSideProjectionState(), poolEnv(1L, 1L, initEv))

    // R-32 audit mismatch on DrainStarted, Resumed, Closed
    val drainEv = CustodyPoolEvent.CustodyPoolDrainStarted(Pool1, "op-drain", "drain-r", BaseTs + 2L)
    assert(
      ReadSideFold.ingestEnvelope(stInit, poolEnv(2L, 2L, drainEv).copy(operatorId = Some("wrong"))) ==
        rej(ReadSideRejectCodes.ProjectionInvalidEnvelopeIdentity)
    )
    val stDraining = foldOk(stInit, poolEnv(2L, 2L, drainEv))
    // Cannot reserve while Draining
    val res1 = ReservedSlot(Slot1, Res1, Part1, Pb1, WoId, LotIdVal, OrigLotId, 10L, 5000L, BaseTs + 3L, BaseTs + 9000L)
    assert(
      ReadSideFold.ingestEnvelope(stDraining, poolEnv(3L, 3L, CustodyPoolEvent.CustodySlotReserved(Pool1, res1))) ==
        rej(ReadSideRejectCodes.ProjectionStoredFlagConflict)
    )
    // R-32 audit mismatch on Resumed
    val resumeEv = CustodyPoolEvent.CustodyPoolResumed(Pool1, "op-res", "resume-r", BaseTs + 3L)
    assert(
      ReadSideFold.ingestEnvelope(stDraining, poolEnv(3L, 3L, resumeEv).copy(reason = Some("wrong"))) ==
        rej(ReadSideRejectCodes.ProjectionInvalidEnvelopeIdentity)
    )
    val stActive = foldOk(stDraining, poolEnv(3L, 3L, resumeEv))

    // Reserve Slot1
    val stRes = foldOk(stActive, poolEnv(4L, 4L, CustodyPoolEvent.CustodySlotReserved(Pool1, res1)))
    // Duplicate slotId / reservationId / processBatchId rejected
    assert(
      ReadSideFold.ingestEnvelope(
        stRes,
        poolEnv(
          5L,
          5L,
          CustodyPoolEvent.CustodySlotReserved(Pool1, res1.copy(reservationId = Res2, processBatchId = Pb2))
        )
      ) == rej(ReadSideRejectCodes.ProjectionDuplicateEntry)
    )
    assert(
      ReadSideFold.ingestEnvelope(
        stRes,
        poolEnv(5L, 5L, CustodyPoolEvent.CustodySlotReserved(Pool1, res1.copy(slotId = Slot2, processBatchId = Pb2)))
      ) == rej(ReadSideRejectCodes.ProjectionDuplicateEntry)
    )
    assert(
      ReadSideFold.ingestEnvelope(
        stRes,
        poolEnv(5L, 5L, CustodyPoolEvent.CustodySlotReserved(Pool1, res1.copy(slotId = Slot2, reservationId = Res2)))
      ) == rej(ReadSideRejectCodes.ProjectionDuplicateEntry)
    )
    // Overflow-safe reservation addition rejected
    val resOverflow = ReservedSlot(
      Slot2,
      Res2,
      Part1,
      Pb2,
      WoId,
      LotIdVal,
      OrigLotId,
      1L,
      Long.MaxValue,
      BaseTs + 5L,
      BaseTs + 9000L
    )
    assert(
      ReadSideFold.ingestEnvelope(stRes, poolEnv(5L, 5L, CustodyPoolEvent.CustodySlotReserved(Pool1, resOverflow))) ==
        rej(ReadSideRejectCodes.ProjectionStoredFlagConflict)
    )
    // Renewal: mismatched processBatchId & non-monotonic lease rejected
    assert(
      ReadSideFold.ingestEnvelope(
        stRes,
        poolEnv(
          5L,
          5L,
          CustodyPoolEvent.CustodyReservationRenewed(Pool1, Slot1, Res1, Pb2, BaseTs + 10000L, BaseTs + 5L)
        )
      ) == rej(ReadSideRejectCodes.ProjectionEntityIdentityMismatch)
    )
    assert(
      ReadSideFold.ingestEnvelope(
        stRes,
        poolEnv(
          5L,
          5L,
          CustodyPoolEvent.CustodyReservationRenewed(Pool1, Slot1, Res1, Pb1, BaseTs + 8000L, BaseTs + 5L)
        )
      ) == rej(ReadSideRejectCodes.ProjectionInvalidTimestamp)
    )
    // Cancel / Expire: blank reason & partition/count mismatch rejected
    assert(
      ReadSideFold.ingestEnvelope(
        stRes,
        poolEnv(
          5L,
          5L,
          CustodyPoolEvent.CustodyReservationCancelled(Pool1, Slot1, Res1, Part1, Pb1, 10L, 5000L, " ", BaseTs + 5L)
        )
      ) == rej(ReadSideRejectCodes.ProjectionInvalidEnvelopeIdentity)
    )
    assert(
      ReadSideFold.ingestEnvelope(
        stRes,
        poolEnv(
          5L,
          5L,
          CustodyPoolEvent.CustodyReservationExpired(Pool1, Slot1, Res1, Part2, Pb1, 10L, 5000L, BaseTs + 5L)
        )
      ) == rej(ReadSideRejectCodes.ProjectionStoredFlagConflict)
    )

    // Deposit: wrong partition / wrong workOrder / blank custodyKey rejected
    val goodDep = CustodyPoolEvent.CustodyEntryDeposited(
      Pool1,
      Slot1,
      Entry1,
      Res1,
      Part1,
      Pb1,
      WoId,
      LotIdVal,
      OrigLotId,
      CustodyKey("ck-1"),
      10L,
      5000L,
      BaseTs + 5L
    )
    assert(
      ReadSideFold.ingestEnvelope(stRes, poolEnv(5L, 5L, goodDep.copy(partitionId = Part2))) ==
        rej(ReadSideRejectCodes.ProjectionStoredFlagConflict)
    )
    assert(
      ReadSideFold.ingestEnvelope(stRes, poolEnv(5L, 5L, goodDep.copy(custodyKey = CustodyKey("  ")))) ==
        rej(ReadSideRejectCodes.ProjectionInvalidEnvelopeIdentity)
    )
    val stDep = foldOk(stRes, poolEnv(5L, 5L, goodDep))

    // Dwell narrow enum & monotonic escalation checks
    assert(
      ReadSideFold.ingestEnvelope(
        stDep,
        poolEnv(
          6L,
          6L,
          CustodyPoolEvent.CustodyDwellAlertEscalated(Pool1, Slot1, Entry1, DwellAlertLevel.None, BaseTs + 6L)
        )
      ) == rej(ReadSideRejectCodes.ProjectionStoredFlagConflict)
    )
    val stEsc = foldOk(
      stDep,
      poolEnv(
        6L,
        6L,
        CustodyPoolEvent.CustodyDwellAlertEscalated(Pool1, Slot1, Entry1, DwellAlertLevel.Escalated, BaseTs + 6L)
      )
    )
    assert(
      ReadSideFold.ingestEnvelope(
        stEsc,
        poolEnv(
          7L,
          7L,
          CustodyPoolEvent.CustodyDwellAlertEscalated(Pool1, Slot1, Entry1, DwellAlertLevel.Warning, BaseTs + 7L)
        )
      ) == rej(ReadSideRejectCodes.ProjectionStoredFlagConflict)
    )

    // Lock-state & cross-WorkOrder checks
    assert(
      ReadSideFold.ingestEnvelope(
        stEsc,
        poolEnv(
          7L,
          7L,
          CustodyPoolEvent.CustodyEntryLockedForReBatch(Pool1, Slot1, Entry1, Rb1, OtherWoId, BaseTs + 7L)
        )
      ) == rej(ReadSideRejectCodes.ProjectionEntityIdentityMismatch)
    )
    assert(
      ReadSideFold.ingestEnvelope(
        stEsc,
        poolEnv(7L, 7L, CustodyPoolEvent.CustodyReBatchLockReleased(Pool1, Slot1, Entry1, Rb1, "r", BaseTs + 7L))
      ) == rej(ReadSideRejectCodes.ProjectionStoredFlagConflict)
    )
    assert(
      ReadSideFold.ingestEnvelope(
        stEsc,
        poolEnv(
          7L,
          7L,
          CustodyPoolEvent.CustodyLockedEntryConsumed(Pool1, Slot1, Entry1, Part1, Rb1, Pb1, 10L, 5000L, BaseTs + 7L)
        )
      ) == rej(ReadSideRejectCodes.ProjectionStoredFlagConflict)
    )
    val stLocked = foldOk(
      stEsc,
      poolEnv(7L, 7L, CustodyPoolEvent.CustodyEntryLockedForReBatch(Pool1, Slot1, Entry1, Rb1, WoId, BaseTs + 7L))
    )
    // Cannot withdraw a LockedForReBatch entry or re-lock it
    assert(
      ReadSideFold.ingestEnvelope(
        stLocked,
        poolEnv(
          8L,
          8L,
          CustodyPoolEvent.CustodyEntryWithdrawn(Pool1, Slot1, Entry1, Part1, Pb1, 10L, 5000L, BaseTs + 8L)
        )
      ) == rej(ReadSideRejectCodes.ProjectionStoredFlagConflict)
    )
    assert(
      ReadSideFold.ingestEnvelope(
        stLocked,
        poolEnv(
          8L,
          8L,
          CustodyPoolEvent.CustodyEntryLockedForReBatch(Pool1, Slot1, Entry1, ReBatchId("rb-2"), WoId, BaseTs + 8L)
        )
      ) == rej(ReadSideRejectCodes.ProjectionStoredFlagConflict)
    )
    // Wrong reBatchId on Consume rejected
    assert(
      ReadSideFold.ingestEnvelope(
        stLocked,
        poolEnv(
          8L,
          8L,
          CustodyPoolEvent.CustodyLockedEntryConsumed(
            Pool1,
            Slot1,
            Entry1,
            Part1,
            ReBatchId("rb-other"),
            Pb1,
            10L,
            5000L,
            BaseTs + 8L
          )
        )
      ) == rej(ReadSideRejectCodes.ProjectionStoredFlagConflict)
    )
    val stConsumed = foldOk(
      stLocked,
      poolEnv(
        8L,
        8L,
        CustodyPoolEvent.CustodyLockedEntryConsumed(Pool1, Slot1, Entry1, Part1, Rb1, Pb1, 10L, 5000L, BaseTs + 8L)
      )
    )
    val stDrain2 =
      foldOk(stConsumed, poolEnv(9L, 9L, CustodyPoolEvent.CustodyPoolDrainStarted(Pool1, "op-d", "d", BaseTs + 9L)))
    val closeEv = CustodyPoolEvent.CustodyPoolClosed(Pool1, "op-c", "c", BaseTs + 10L)
    assert(
      ReadSideFold.ingestEnvelope(stDrain2, poolEnv(10L, 10L, closeEv).copy(operatorId = Some("wrong"))) ==
        rej(ReadSideRejectCodes.ProjectionInvalidEnvelopeIdentity)
    )
    val stClosed = foldOk(stDrain2, poolEnv(10L, 10L, closeEv))
    // Closed pool resurrection rejected
    assert(
      ReadSideFold.ingestEnvelope(
        stClosed,
        poolEnv(11L, 11L, CustodyPoolEvent.CustodyPoolResumed(Pool1, "op-r", "r", BaseTs + 11L))
      ) ==
        rej(ReadSideRejectCodes.ProjectionStoredFlagConflict)
    )
    assert(
      ReadSideFold.ingestEnvelope(
        stClosed,
        poolEnv(11L, 11L, CustodyPoolEvent.CustodyPoolDrainStarted(Pool1, "op-d", "d", BaseTs + 11L))
      ) ==
        rej(ReadSideRejectCodes.ProjectionStoredFlagConflict)
    )
  }

  test(
    "TransferReBatchReadSideValidator fail-closed: terminal resurrection, illegal stage clobbering, blank fields & plan conservation"
  ) {
    val goodPlan = DeliveryTransferEvent.TransferPlanned(
      Xfer1,
      Pb1,
      WoId,
      LotIdVal,
      10L,
      5000L,
      CustodyLocationRef("eq-1"),
      CustodyLocationRef("pool-1"),
      Res1,
      BaseTs + 5000L,
      Some(ConveyanceUnitId("agv-1")),
      BaseTs + 1L
    )
    // Inverted lease & blank conveyanceUnitId rejected
    assert(
      ReadSideFold.ingestEnvelope(
        ReadSideProjectionState(),
        xferEnv(1L, 1L, goodPlan.copy(leaseExpiresAtMillis = BaseTs + 1L))
      ) ==
        rej(ReadSideRejectCodes.ProjectionInvalidTimestamp)
    )
    assert(
      ReadSideFold.ingestEnvelope(
        ReadSideProjectionState(),
        xferEnv(1L, 1L, goodPlan.copy(conveyanceUnitId = Some(ConveyanceUnitId("  "))))
      ) ==
        rej(ReadSideRejectCodes.ProjectionInvalidEnvelopeIdentity)
    )
    val stPlanned = foldOk(ReadSideProjectionState(), xferEnv(1L, 1L, goodPlan))
    val stAcq = foldOk(stPlanned, xferEnv(2L, 2L, DeliveryTransferEvent.TransferAcquireStarted(Xfer1, 1L, BaseTs + 2L)))
    // Illegal stage clobbering: DepositFault / InTransitFault during Acquiring rejected
    assert(
      ReadSideFold.ingestEnvelope(
        stAcq,
        xferEnv(3L, 3L, DeliveryTransferEvent.TransferDepositFaultRecorded(Xfer1, 2L, "bad", BaseTs + 3L))
      ) ==
        rej(ReadSideRejectCodes.ProjectionStoredFlagConflict)
    )
    assert(
      ReadSideFold.ingestEnvelope(
        stAcq,
        xferEnv(3L, 3L, DeliveryTransferEvent.TransferInTransitFaultRecorded(Xfer1, 2L, "bad", BaseTs + 3L))
      ) ==
        rej(ReadSideRejectCodes.ProjectionStoredFlagConflict)
    )
    // Acquiring fault -> ConfirmedDelivered forbidden from Acquiring; R-32 mismatch rejected
    val stAcqFault = foldOk(
      stAcq,
      xferEnv(3L, 3L, DeliveryTransferEvent.TransferAcquireFaultRecorded(Xfer1, 2L, "acq-err", BaseTs + 3L))
    )
    assert(
      ReadSideFold.ingestEnvelope(
        stAcqFault,
        xferEnv(
          4L,
          4L,
          DeliveryTransferEvent.TransferVerificationResolved(
            Xfer1,
            "op",
            "r",
            TransferVerificationResolution.ConfirmedDelivered,
            BaseTs + 4L
          )
        )
      ) == rej(ReadSideRejectCodes.ProjectionStoredFlagConflict)
    )
    val verifAbort = DeliveryTransferEvent.TransferVerificationResolved(
      Xfer1,
      "op",
      "r",
      TransferVerificationResolution.ConfirmedReturnedToSource,
      BaseTs + 4L
    )
    assert(
      ReadSideFold.ingestEnvelope(stAcqFault, xferEnv(4L, 4L, verifAbort).copy(operatorId = Some("other"))) ==
        rej(ReadSideRejectCodes.ProjectionInvalidEnvelopeIdentity)
    )
    val stAborted = foldOk(stAcqFault, xferEnv(4L, 4L, verifAbort))
    // Terminal transfer resurrection rejected
    assert(
      ReadSideFold.ingestEnvelope(
        stAborted,
        xferEnv(5L, 5L, DeliveryTransferEvent.TransferDepositFaultRecorded(Xfer1, 3L, "revive", BaseTs + 5L))
      ) ==
        rej(ReadSideRejectCodes.ProjectionStoredFlagConflict)
    )

    // InTransit unbound DepositStarted & divert monotonicity/lease checks
    val stInTransit =
      foldOk(stAcq, xferEnv(3L, 3L, DeliveryTransferEvent.TransferMaterialAcquired(Xfer1, 1L, BaseTs + 3L)))
    assert(
      ReadSideFold.ingestEnvelope(
        stInTransit,
        xferEnv(4L, 4L, DeliveryTransferEvent.TransferReservationLostInTransit(Xfer1, Res2, "wrong-res", BaseTs + 4L))
      ) == rej(ReadSideRejectCodes.ProjectionStoredFlagConflict)
    )
    val stUnbound = foldOk(
      stInTransit,
      xferEnv(4L, 4L, DeliveryTransferEvent.TransferReservationLostInTransit(Xfer1, Res1, "expired", BaseTs + 4L))
    )
    assert(
      ReadSideFold.ingestEnvelope(
        stUnbound,
        xferEnv(5L, 5L, DeliveryTransferEvent.TransferDepositStarted(Xfer1, CustodyKey("ck"), 2L, BaseTs + 5L))
      ) == rej(ReadSideRejectCodes.ProjectionStoredFlagConflict)
    )
    assert(
      ReadSideFold.ingestEnvelope(
        stUnbound,
        xferEnv(
          5L,
          5L,
          DeliveryTransferEvent.TransferDivertedReservationBound(
            Xfer1,
            CustodyLocationRef("pool-2"),
            Res2,
            BaseTs + 9000L,
            2L,
            BaseTs + 5L
          )
        )
      ) == rej(ReadSideRejectCodes.ProjectionStoredFlagConflict)
    )
    assert(
      ReadSideFold.ingestEnvelope(
        stUnbound,
        xferEnv(
          5L,
          5L,
          DeliveryTransferEvent.TransferDivertedReservationBound(
            Xfer1,
            CustodyLocationRef("pool-2"),
            Res2,
            BaseTs + 5L,
            1L,
            BaseTs + 5L
          )
        )
      ) == rej(ReadSideRejectCodes.ProjectionInvalidTimestamp)
    )

    // CustodyReBatch plan validation, terminal non-resurrection, & R-32 audit parity
    val goodSrc = Vector(ReBatchSourceSpec(Pool1, Slot1, Entry1, Pb1, WoId, LotIdVal, 10L, 5000L))
    val goodTgt = Vector(ReBatchTargetSpec(Pool2, PbTarget, WoId, LotIdVal, 10L, 5000L))
    val goodRbInit =
      CustodyReBatchEvent.ReBatchInitiated(Rb1, WoId, LotIdVal, goodSrc, goodTgt, 10L, 5000L, BaseTs + 10L)
    assert(
      ReadSideFold.ingestEnvelope(
        ReadSideProjectionState(),
        rbEnv(1L, 1L, goodRbInit.copy(sources = Vector(goodSrc.head.copy(workOrderId = OtherWoId))))
      ) == rej(ReadSideRejectCodes.ProjectionEntityIdentityMismatch)
    )
    assert(
      ReadSideFold.ingestEnvelope(
        ReadSideProjectionState(),
        rbEnv(1L, 1L, goodRbInit.copy(targets = Vector(goodTgt.head.copy(lotId = OtherLotId))))
      ) == rej(ReadSideRejectCodes.ProjectionEntityIdentityMismatch)
    )
    assert(
      ReadSideFold.ingestEnvelope(
        ReadSideProjectionState(),
        rbEnv(1L, 1L, goodRbInit.copy(targets = Vector(goodTgt.head.copy(itemCount = 9L))))
      ) == rej(ReadSideRejectCodes.ProjectionStoredFlagConflict)
    )
    val stRbLocking = foldOk(ReadSideProjectionState(), rbEnv(1L, 1L, goodRbInit))
    // Fault in LockingSources forbidden
    assert(
      ReadSideFold.ingestEnvelope(
        stRbLocking,
        rbEnv(2L, 2L, CustodyReBatchEvent.ReBatchFaultRecorded(Rb1, "bad", BaseTs + 2L))
      ) ==
        rej(ReadSideRejectCodes.ProjectionStoredFlagConflict)
    )
    val stRbComp = foldOk(
      stRbLocking,
      rbEnv(2L, 2L, CustodyReBatchEvent.ReBatchSourceLockFailed(Rb1, hasPartialLocks = true, "lock-err", BaseTs + 11L))
    )
    val stRbFault =
      foldOk(stRbComp, rbEnv(3L, 3L, CustodyReBatchEvent.ReBatchFaultRecorded(Rb1, "comp-err", BaseTs + 12L)))
    // Cannot ConfirmedCompleted from CompensatingLocks
    assert(
      ReadSideFold.ingestEnvelope(
        stRbFault,
        rbEnv(
          4L,
          4L,
          CustodyReBatchEvent.ReBatchVerificationResolved(
            Rb1,
            "op",
            "r",
            ReBatchVerificationResolution.ConfirmedCompleted,
            10L,
            5000L,
            BaseTs + 13L
          )
        )
      ) == rej(ReadSideRejectCodes.ProjectionStoredFlagConflict)
    )
    val rbResolve = CustodyReBatchEvent.ReBatchVerificationResolved(
      Rb1,
      "op",
      "r",
      ReBatchVerificationResolution.ConfirmedAborted,
      0L,
      0L,
      BaseTs + 13L
    )
    assert(
      ReadSideFold.ingestEnvelope(stRbFault, rbEnv(4L, 4L, rbResolve).copy(reason = Some("wrong"))) ==
        rej(ReadSideRejectCodes.ProjectionInvalidEnvelopeIdentity)
    )
    val stRbDone = foldOk(stRbFault, rbEnv(4L, 4L, rbResolve))
    // Terminal ReBatch resurrection rejected
    assert(
      ReadSideFold.ingestEnvelope(
        stRbDone,
        rbEnv(5L, 5L, CustodyReBatchEvent.ReBatchFaultRecorded(Rb1, "revive", BaseTs + 14L))
      ) ==
        rej(ReadSideRejectCodes.ProjectionStoredFlagConflict)
    )
  }

  test(
    "64-bit Long overflow, pool structural integrity, wrong-pool deposit, codec lower-bound & negative enum probes"
  ) {
    // 1. Two pools whose occupiedAmountMinor sum overflows Long.MaxValue -> I-11 breach & FAIL_HALTED
    val entryMax = CustodyEntryRow(
      Slot1,
      Part1,
      Pb1,
      WoId,
      LotIdVal,
      OrigLotId,
      Some(Entry1),
      Res1,
      1L,
      Long.MaxValue,
      CustodySlotStateNames.Occupied,
      DwellAlertLevel.NoneName,
      Some(BaseTs + 1L),
      None
    )
    val entryOne = entryMax.copy(
      slotId = Slot2,
      processBatchId = Pb2,
      entryId = Some(Entry2),
      reservationId = Res2,
      amountMinor = 1L
    )
    val poolA = CustodyPoolView(
      Pool1,
      CustodyZoneKind.SharedStagingName,
      None,
      CustodyPoolPhaseNames.Active,
      2L,
      10L,
      1L,
      0L,
      1L,
      0L,
      Long.MaxValue,
      0L,
      Vector(CustodyPartitionRow(Part1, 2L, 10L, 1L, 0L, 1L, 0L, Long.MaxValue, 0L)),
      Vector(entryMax),
      BaseTs + 1L,
      1L
    )
    val poolB = poolA.copy(
      poolId = Pool2,
      occupiedAmountMinor = 1L,
      partitions = Vector(CustodyPartitionRow(Part1, 2L, 10L, 1L, 0L, 1L, 0L, 1L, 0L)),
      entries = Vector(entryOne)
    )
    val overflowState = ReadSideProjectionState(custodyPools = Map(Pool1 -> poolA, Pool2 -> poolB))
    assert(
      SpatialConservationValidator.findStructuralBreach(overflowState).map(_.invariantCode) ==
        Some(ReadSideConstants.InvariantI11)
    )
    assert(
      SpatialConservationValidator.computeSummary(overflowState).i11Status ==
        ReadSideApiConstants.InvariantStatusFailHalted
    )
    assert(
      SpatialConservationSummary.Empty
        .copy(custodyPoolItems = Long.MaxValue, inTransitItems = 1L)
        .totalSpatialItemsOpt ==
        None
    )

    // 2. Orphaned partitionId & duplicate entryId inside a pool -> I-11 breach
    val orphanPool = poolA.copy(
      occupiedAmountMinor = 10L,
      partitions = Vector(CustodyPartitionRow(Part1, 2L, 10L, 1L, 0L, 1L, 0L, 10L, 0L)),
      entries = Vector(entryMax.copy(partitionId = Part2, amountMinor = 10L))
    )
    assert(
      SpatialConservationValidator
        .findStructuralBreach(ReadSideProjectionState(custodyPools = Map(Pool1 -> orphanPool)))
        .map(_.invariantCode) == Some(ReadSideConstants.InvariantI11)
    )
    val dupEntryPool = poolA.copy(
      occupiedSlots = 2L,
      occupiedItems = 2L,
      occupiedAmountMinor = 20L,
      partitions = Vector(CustodyPartitionRow(Part1, 2L, 10L, 2L, 0L, 2L, 0L, 20L, 0L)),
      entries = Vector(
        entryMax.copy(amountMinor = 10L),
        entryOne.copy(entryId = Some(Entry1), amountMinor = 10L)
      )
    )
    assert(
      SpatialConservationValidator
        .findStructuralBreach(ReadSideProjectionState(custodyPools = Map(Pool1 -> dupEntryPool)))
        .map(_.invariantCode) == Some(ReadSideConstants.InvariantI11)
    )

    // 3. Wrong-pool deposit during Depositing -> duplicate location I-11 breach
    val wrongDestXfer = DeliveryTransferView(
      Xfer1,
      Pb2,
      WoId,
      LotIdVal,
      1L,
      1L,
      DeliveryTransferStageNames.Depositing,
      TransferDestBindingNames.Reserved,
      TransferVerificationStatusNames.Clear,
      CustodyLocationRef("eq-1"),
      CustodyLocationRef(Pool1.value),
      Some(Res2),
      Some(BaseTs + 9000L),
      1L,
      0L,
      None,
      None,
      None,
      BaseTs + 2L,
      2L
    )
    val wrongPoolState = ReadSideProjectionState(
      custodyPools = Map(Pool2 -> poolB),
      deliveryTransfers = Map(Xfer1 -> wrongDestXfer)
    )
    assert(
      SpatialConservationValidator.findStructuralBreach(wrongPoolState).map(_.invariantCode) ==
        Some(ReadSideConstants.InvariantI11)
    )

    // 4. Codec valid lower-boundary (1L / 0L) round-trips + negative resolution & i11Status probes
    import ReadSideJsonCodecs._
    val storeErr = Left(CoreRejectCodes.harmless(ReadSideRejectCodes.StoreFailure))
    val minPool = CustodyPoolView(
      Pool1,
      CustodyZoneKind.SharedStagingName,
      None,
      CustodyPoolPhaseNames.Active,
      1L,
      1L,
      0L,
      0L,
      0L,
      0L,
      0L,
      0L,
      Vector(CustodyPartitionRow(Part1, 1L, 1L, 0L, 0L, 0L, 0L, 0L, 0L)),
      Vector.empty,
      1L,
      0L
    )
    assert(ReadSideJsonCodecs.decode[CustodyPoolView](ReadSideJsonCodecs.encode(minPool)) == Right(minPool))

    val minXfer = DeliveryTransferView(
      Xfer1,
      Pb1,
      WoId,
      LotIdVal,
      1L,
      0L,
      DeliveryTransferStageNames.Planned,
      TransferDestBindingNames.Reserved,
      TransferVerificationStatusNames.Clear,
      CustodyLocationRef("eq-1"),
      CustodyLocationRef("pool-1"),
      Some(Res1),
      Some(1L),
      0L,
      0L,
      None,
      None,
      None,
      1L,
      0L
    )
    val minXferJson = ReadSideJsonCodecs.encode(minXfer)
    assert(ReadSideJsonCodecs.decode[DeliveryTransferView](minXferJson) == Right(minXfer))
    val deliveredXfer = minXfer.copy(
      custodyStage = DeliveryTransferStageNames.Delivered,
      destBinding = TransferDestBindingNames.Unbound,
      reservationId = None,
      leaseExpiresAtMillis = None,
      resolution = Some(TransferVerificationResolution.ConfirmedDeliveredName)
    )
    assert(
      ReadSideJsonCodecs.decode[DeliveryTransferView](ReadSideJsonCodecs.encode(deliveredXfer)) == Right(deliveredXfer)
    )
    assert(
      ReadSideJsonCodecs.decode[DeliveryTransferView](
        ReadSideJsonCodecs.encode(deliveredXfer).replace("\"ConfirmedDelivered\"", "\"BogusResolution\"")
      ) == storeErr
    )

    val minRb = CustodyReBatchView(
      Rb1,
      WoId,
      LotIdVal,
      CustodyReBatchPhaseNames.LockingSources,
      ReBatchVerificationStatusNames.Clear,
      Vector(Pb1),
      Vector(PbTarget),
      1L,
      0L,
      0L,
      0L,
      None,
      None,
      None,
      1L,
      0L
    )
    assert(ReadSideJsonCodecs.decode[CustodyReBatchView](ReadSideJsonCodecs.encode(minRb)) == Right(minRb))
    val abortedRb = minRb.copy(
      reBatchPhase = CustodyReBatchPhaseNames.Aborted,
      resolution = Some(ReBatchVerificationResolution.ConfirmedAbortedName)
    )
    assert(ReadSideJsonCodecs.decode[CustodyReBatchView](ReadSideJsonCodecs.encode(abortedRb)) == Right(abortedRb))
    assert(
      ReadSideJsonCodecs.decode[CustodyReBatchView](
        ReadSideJsonCodecs.encode(abortedRb).replace("\"ConfirmedAborted\"", "\"BogusRbResolution\"")
      ) == storeErr
    )

    // Finding #3: Empty partitions or blank partitionId fail closed in SpatialConservationHelper.poolPartitionsConsistent
    assert(
      SpatialConservationValidator
        .findStructuralBreach(
          ReadSideProjectionState(custodyPools = Map(Pool1 -> minPool.copy(partitions = Vector.empty)))
        )
        .map(_.invariantCode) == Some(ReadSideConstants.InvariantI11)
    )
    assert(
      SpatialConservationValidator
        .findStructuralBreach(
          ReadSideProjectionState(custodyPools =
            Map(
              Pool1 -> minPool.copy(partitions =
                Vector(CustodyPartitionRow(CustodyPartitionId("   "), 1L, 1L, 0L, 0L, 0L, 0L, 0L, 0L))
              )
            )
          )
        )
        .map(_.invariantCode) == Some(ReadSideConstants.InvariantI11)
    )

    // Finding #2a: Combined-sum 64-bit overflow (occupied + reserved + delta) on pool and partition
    val nearMaxAmtPool = minPool.copy(
      maxBatchSlots = 10L,
      maxTotalItems = 100L,
      occupiedSlots = 1L,
      occupiedItems = 10L,
      occupiedAmountMinor = Long.MaxValue - 10L,
      partitions = Vector(CustodyPartitionRow(Part1, 10L, 100L, 1L, 0L, 10L, 0L, Long.MaxValue - 10L, 0L))
    )
    val overflowAmtRes = ReservedSlot(
      Slot2,
      Res2,
      Part1,
      Pb2,
      WoId,
      LotIdVal,
      OrigLotId,
      5L,
      20L,
      BaseTs + 1L,
      BaseTs + 9000L
    )
    val flagConflictLeft = Left(CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionStoredFlagConflict))
    val invalidTsLeft = Left(CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionInvalidTimestamp))
    assert(
      CustodyReadSideValidator.validatePool(
        ReadSideProjectionState(custodyPools = Map(Pool1 -> nearMaxAmtPool)),
        poolEnv(10L, 10L, CustodyPoolEvent.CustodySlotReserved(Pool1, overflowAmtRes)),
        Pool1,
        CustodyPoolEvent.CustodySlotReserved(Pool1, overflowAmtRes)
      ) == flagConflictLeft
    )
    // Partition-isolated combined-sum overflow (pool has headroom, partition overflows) -> unmasks partSafe
    val partOnlyOverflowAmtPool = minPool.copy(
      maxBatchSlots = 10L,
      maxTotalItems = 100L,
      partitions = Vector(CustodyPartitionRow(Part1, 10L, 100L, 1L, 0L, 10L, 0L, Long.MaxValue - 10L, 0L))
    )
    assert(
      CustodyReadSideValidator.validatePool(
        ReadSideProjectionState(custodyPools = Map(Pool1 -> partOnlyOverflowAmtPool)),
        poolEnv(10L, 10L, CustodyPoolEvent.CustodySlotReserved(Pool1, overflowAmtRes)),
        Pool1,
        CustodyPoolEvent.CustodySlotReserved(Pool1, overflowAmtRes)
      ) == flagConflictLeft
    )
    val nearMaxItemsPool = minPool.copy(
      maxBatchSlots = 10L,
      maxTotalItems = Long.MaxValue,
      occupiedSlots = 1L,
      occupiedItems = Long.MaxValue - 5L,
      partitions = Vector(CustodyPartitionRow(Part1, 10L, Long.MaxValue, 1L, 0L, Long.MaxValue - 5L, 0L, 0L, 0L))
    )
    val overflowItemsRes = overflowAmtRes.copy(itemCount = 10L, amountMinor = 100L)
    assert(
      CustodyReadSideValidator.validatePool(
        ReadSideProjectionState(custodyPools = Map(Pool1 -> nearMaxItemsPool)),
        poolEnv(11L, 11L, CustodyPoolEvent.CustodySlotReserved(Pool1, overflowItemsRes)),
        Pool1,
        CustodyPoolEvent.CustodySlotReserved(Pool1, overflowItemsRes)
      ) == flagConflictLeft
    )
    val nearMaxSlotsPool = minPool.copy(
      maxBatchSlots = Long.MaxValue,
      maxTotalItems = 100L,
      occupiedSlots = Long.MaxValue,
      partitions = Vector(CustodyPartitionRow(Part1, Long.MaxValue, 100L, Long.MaxValue, 0L, 0L, 0L, 0L, 0L))
    )
    assert(
      CustodyReadSideValidator.validatePool(
        ReadSideProjectionState(custodyPools = Map(Pool1 -> nearMaxSlotsPool)),
        poolEnv(
          12L,
          12L,
          CustodyPoolEvent.CustodySlotReserved(Pool1, overflowAmtRes.copy(itemCount = 1L, amountMinor = 1L))
        ),
        Pool1,
        CustodyPoolEvent.CustodySlotReserved(Pool1, overflowAmtRes.copy(itemCount = 1L, amountMinor = 1L))
      ) == flagConflictLeft
    )

    // Finding #2b: CustodyReservationRenewed rejects atMillis <= 0L and newLeaseExpiresAtMillis <= atMillis
    val resEntry = CustodyEntryRow(
      Slot1,
      Part1,
      Pb1,
      WoId,
      LotIdVal,
      OrigLotId,
      None,
      Res1,
      5L,
      100L,
      CustodySlotStateNames.Reserved,
      DwellAlertLevel.NoneName,
      None,
      Some(BaseTs + 5000L)
    )
    val poolWithRes = minPool.copy(
      maxBatchSlots = 4L,
      maxTotalItems = 40L,
      reservedSlots = 1L,
      reservedItems = 5L,
      reservedAmountMinor = 100L,
      partitions = Vector(CustodyPartitionRow(Part1, 4L, 40L, 0L, 1L, 0L, 5L, 0L, 100L)),
      entries = Vector(resEntry)
    )
    val staleRenewEq =
      CustodyPoolEvent.CustodyReservationRenewed(Pool1, Slot1, Res1, Pb1, BaseTs + 5000L, BaseTs + 5000L)
    val staleRenewPast =
      CustodyPoolEvent.CustodyReservationRenewed(Pool1, Slot1, Res1, Pb1, BaseTs + 5000L, BaseTs + 10000L)
    val zeroAtRenew = CustodyPoolEvent.CustodyReservationRenewed(Pool1, Slot1, Res1, Pb1, BaseTs + 5000L, 0L)
    val validRenew = CustodyPoolEvent.CustodyReservationRenewed(Pool1, Slot1, Res1, Pb1, BaseTs + 5000L, BaseTs + 4999L)
    val stPoolRes = ReadSideProjectionState(custodyPools = Map(Pool1 -> poolWithRes))
    assert(
      CustodyReadSideValidator.validatePool(stPoolRes, poolEnv(13L, 13L, staleRenewEq), Pool1, staleRenewEq) ==
        invalidTsLeft
    )
    assert(
      CustodyReadSideValidator.validatePool(stPoolRes, poolEnv(14L, 14L, staleRenewPast), Pool1, staleRenewPast) ==
        invalidTsLeft
    )
    assert(
      CustodyReadSideValidator.validatePool(stPoolRes, poolEnv(15L, 15L, zeroAtRenew), Pool1, zeroAtRenew) ==
        invalidTsLeft
    )
    assert(
      CustodyReadSideValidator.validatePool(stPoolRes, poolEnv(16L, 16L, validRenew), Pool1, validRenew) == Right(())
    )

    val sumJson = ReadSideJsonCodecs.encode(SpatialConservationSummary.Empty)
    assert(ReadSideJsonCodecs.decode[SpatialConservationSummary](sumJson) == Right(SpatialConservationSummary.Empty))
    assert(
      ReadSideJsonCodecs.decode[SpatialConservationSummary](sumJson.replace("\"PASS\"", "\"BOGUS\"")) == storeErr
    )
  }

  test(
    "UX-1 HostReadSideFolder: non-positive itemCount rejected; PostConditioning, PrepareRejected & VerificationResolved"
  ) {
    val seeded = ReadSideFold.seedAreaCapacity(ReadSideProjectionState(), AreaIdVal, SampleCap, BaseTs)
    val basePrep = EquipmentHostEvent.PrepareRequested(
      EqId,
      AreaIdVal,
      EabId,
      WoId,
      LotIdVal,
      Pb1,
      Node1,
      1L,
      1L,
      TokenGenerations(1L, 1L, 1L, 1L),
      EncodedPayload.fromBytes("str", 1, Array[Byte](1)),
      BaseTs + 10L,
      itemCount = Some(10L)
    )
    def hostEnv(seq: Long, aggSeq: Long, ev: EquipmentHostEvent): ProjectionEnvelope =
      JournalEnvelopeAdapter.fromEquipmentHostEvent(
        seq,
        EquipmentHost.persistenceIdFor(AreaIdVal, EqId),
        aggSeq,
        AreaIdVal,
        EqId,
        WoId.value,
        ev
      )

    // Non-positive itemCount rejected fail-closed
    assert(
      ReadSideFold.ingestEnvelope(seeded, hostEnv(1L, 1L, basePrep.copy(itemCount = Some(0L)))) ==
        rej(ReadSideRejectCodes.ProjectionZeroItemBatchForbidden)
    )
    assert(
      ReadSideFold.ingestEnvelope(seeded, hostEnv(1L, 1L, basePrep.copy(itemCount = Some(-5L)))) ==
        rej(ReadSideRejectCodes.ProjectionZeroItemBatchForbidden)
    )

    // Branch A: PostConditioning retains active context until PostConditioningCompletedRecorded
    val stPrep = foldOk(seeded, hostEnv(1L, 1L, basePrep))
    val outbox = HostFeedbackEnvelope(
      FeedbackId("fb-pc"),
      EqId,
      AreaIdVal,
      EabId,
      Pb1,
      WoId,
      LotIdVal,
      Node1,
      1L,
      HostCompletionKind.TerminalReport,
      Some(EncodedPayload.fromBytes("str", 1, Array[Byte](2))),
      None,
      BaseTs + 20L
    )
    val stComp = foldOk(
      stPrep,
      hostEnv(
        2L,
        2L,
        EquipmentHostEvent.ProcessingCompletedRecorded(EqId, AreaIdVal, EabId, 1L, 2L, outbox, BaseTs + 20L)
      )
    )
    val stPostCond = foldOk(
      stComp,
      hostEnv(
        3L,
        3L,
        EquipmentHostEvent.MaterialDepartedRecorded(
          EqId,
          AreaIdVal,
          EabId,
          1L,
          needsPostConditioning = true,
          BaseTs + 30L
        )
      )
    )
    val unitPc = stPostCond.areas(AreaIdVal).units.head
    assert(unitPc.occupancyPhase == ReadSideConstants.OccPostConditioning)
    assert(unitPc.activeWorkOrderId == Some(WoId))
    assert(unitPc.activeItemCount == Some(10L))
    val stPcDone = foldOk(
      stPostCond,
      hostEnv(4L, 4L, EquipmentHostEvent.PostConditioningCompletedRecorded(EqId, AreaIdVal, EabId, 1L, BaseTs + 40L))
    )
    val unitCleared = stPcDone.areas(AreaIdVal).units.head
    assert(unitCleared.occupancyPhase == ReadSideConstants.OccAvailable)
    assert(unitCleared.activeWorkOrderId == None)
    assert(unitCleared.activeLotId == None)
    assert(unitCleared.activeItemCount == None)

    // Branch B: PrepareRejected(Release -> clears; HoldForVerification -> retains until ConfirmedNotStarted)
    val stRejRel = foldOk(
      stPrep,
      hostEnv(
        2L,
        2L,
        EquipmentHostEvent.PrepareRejected(
          EabId,
          1L,
          2L,
          CoreRejectCodes.harmless("PREP_ERR"),
          PrepareFailureDisposition.RetrySameStep,
          BaseTs + 21L
        )
      )
    )
    assert(stRejRel.areas(AreaIdVal).units.head.activeWorkOrderId == None)
    assert(stRejRel.areas(AreaIdVal).units.head.activeItemCount == None)

    val stRejHold = foldOk(
      stPrep,
      hostEnv(
        2L,
        2L,
        EquipmentHostEvent.PrepareRejected(
          EabId,
          1L,
          2L,
          CoreRejectCodes.harmless("PREP_HOLD"),
          PrepareFailureDisposition.HoldForVerification,
          BaseTs + 21L
        )
      )
    )
    assert(stRejHold.areas(AreaIdVal).units.head.activeWorkOrderId == Some(WoId))
    assert(stRejHold.areas(AreaIdVal).units.head.activeItemCount == Some(10L))

    // VerificationResolved(ConfirmedStoppedAwaitingUnload retains; ConfirmedNotStarted clears)
    val stVerifUnload = foldOk(
      stRejHold,
      hostEnv(
        3L,
        3L,
        EquipmentHostEvent.VerificationResolved(
          EqId,
          AreaIdVal,
          EabId,
          1L,
          3L,
          VerificationResolution.ConfirmedStoppedAwaitingUnload,
          "op-v",
          "need-unload",
          BaseTs + 22L,
          None
        )
      )
    )
    assert(stVerifUnload.areas(AreaIdVal).units.head.occupancyPhase == ReadSideConstants.OccStoppedAwaitingUnload)
    assert(stVerifUnload.areas(AreaIdVal).units.head.activeItemCount == Some(10L))

    val stVerifNotStarted = foldOk(
      stRejHold,
      hostEnv(
        3L,
        3L,
        EquipmentHostEvent.VerificationResolved(
          EqId,
          AreaIdVal,
          EabId,
          1L,
          3L,
          VerificationResolution.ConfirmedNotStarted,
          "op-v",
          "never-started",
          BaseTs + 22L,
          None
        )
      )
    )
    assert(stVerifNotStarted.areas(AreaIdVal).units.head.occupancyPhase == ReadSideConstants.OccAvailable)
    assert(stVerifNotStarted.areas(AreaIdVal).units.head.activeWorkOrderId == None)
    assert(stVerifNotStarted.areas(AreaIdVal).units.head.activeItemCount == None)
  }
}

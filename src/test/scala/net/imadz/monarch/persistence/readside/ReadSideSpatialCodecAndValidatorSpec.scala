package net.imadz.monarch.persistence.readside

import net.imadz.monarch.domain._
import net.imadz.monarch.persistence.custody.{
  ConveyanceUnitId,
  CustodyEntryId,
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
  TransferDestBindingNames,
  TransferId,
  TransferVerificationResolution,
  TransferVerificationStatusNames
}
import org.scalatest.funsuite.AnyFunSuite

/** Fail-closed boundary JSON codec, R-32 audit parity, and W2b4-05 validator hardening suite. */
final class ReadSideSpatialCodecAndValidatorSpec extends AnyFunSuite {

  private val BaseTs: Long = 1700001000000L
  private val WoId: WorkOrderId = WorkOrderId("wo-spatial-01")
  private val OrigLotId: OriginalLotId = OriginalLotId("orig-spatial-01")
  private val LotIdVal: LotId = LotId("lot-spatial-01")
  private val AreaIdVal: AreaId = AreaId("area-spatial-01")
  private val PbMain: ProcessBatchId = ProcessBatchId("pb-spatial-main")
  private val PbReBatchTarget: ProcessBatchId = ProcessBatchId("pb-spatial-rebatch-target")
  private val PoolIdVal: CustodyPoolId = CustodyPoolId("pool-spatial-01")
  private val PartIdVal: CustodyPartitionId = CustodyPartitionId("part-a")
  private val Slot1: CustodySlotId = CustodySlotId("slot-01")
  private val Res1: CustodyReservationId = CustodyReservationId("res-01")
  private val Res2: CustodyReservationId = CustodyReservationId("res-02")
  private val Entry1: CustodyEntryId = CustodyEntryId("ent-01")
  private val Xfer1: TransferId = TransferId("xfer-spatial-01")
  private val ReBatch1: ReBatchId = ReBatchId("rebatch-spatial-01")
  private val Node1: NodeId = NodeId("node-spatial-01")

  test(
    "Fail-closed audit parity (R-32) and JSON boundary codecs for CustodyPoolView, DeliveryTransferView & CustodyReBatchView"
  ) {
    val initEv = CustodyPoolEvent.CustodyPoolInitialized(
      PoolIdVal,
      CustodyZoneKind.SharedStaging,
      None,
      4L,
      40L,
      Map(PartIdVal -> CustodyPartitionCap(2L, 20L)),
      "op-a",
      "init-ok",
      BaseTs + 1L
    )
    val goodEnv = JournalEnvelopeAdapter.fromCustodyPoolEvent(
      1L,
      CustodyPool.persistenceIdFor(PoolIdVal),
      1L,
      PoolIdVal,
      PoolIdVal.value,
      initEv
    )
    assert(
      ReadSideFold.ingestEnvelope(ReadSideProjectionState(), goodEnv.copy(operatorId = Some("op-other"))) ==
        ProjectionOutcome.Rejected(CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionInvalidEnvelopeIdentity))
    )
    assert(
      ReadSideFold.ingestEnvelope(ReadSideProjectionState(), goodEnv.copy(reason = Some("reason-other"))) ==
        ProjectionOutcome.Rejected(CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionInvalidEnvelopeIdentity))
    )

    import ReadSideJsonCodecs._
    val pool = CustodyPoolView(
      poolId = PoolIdVal,
      zoneKind = CustodyZoneKind.AreaOutputName,
      boundAreaId = Some(AreaIdVal),
      poolPhase = CustodyPoolPhaseNames.Draining,
      maxBatchSlots = 6L,
      maxTotalItems = 60L,
      occupiedSlots = 1L,
      reservedSlots = 1L,
      occupiedItems = 10L,
      reservedItems = 5L,
      occupiedAmountMinor = 5000L,
      reservedAmountMinor = 2500L,
      partitions = Vector(CustodyPartitionRow(PartIdVal, 4L, 40L, 1L, 1L, 10L, 5L, 5000L, 2500L)),
      entries = Vector(
        CustodyEntryRow(
          Slot1,
          PartIdVal,
          PbMain,
          WoId,
          LotIdVal,
          OrigLotId,
          Some(Entry1),
          Res1,
          10L,
          5000L,
          CustodySlotStateNames.LockedForReBatch,
          DwellAlertLevel.WarningName,
          Some(BaseTs + 10L),
          None,
          Some(ReBatch1),
          Some("ReadyForNextHop"),
          Some(Node1)
        )
      ),
      updatedAtMillis = BaseTs + 20L,
      lastGlobalSeq = 7L,
      auditOperatorId = Some("op-1"),
      auditReason = Some("drain-1")
    )
    val poolJson = ReadSideJsonCodecs.encode(pool)
    assert(ReadSideJsonCodecs.decode[CustodyPoolView](poolJson) == Right(pool))
    val storeErr = Left(CoreRejectCodes.harmless(ReadSideRejectCodes.StoreFailure))
    assert(ReadSideJsonCodecs.decode[CustodyPoolView](poolJson.replace("\"AreaOutput\"", "\"BogusZone\"")) == storeErr)
    assert(ReadSideJsonCodecs.decode[CustodyPoolView](poolJson.replace("\"Draining\"", "\"BogusPhase\"")) == storeErr)
    assert(
      ReadSideJsonCodecs.decode[CustodyPoolView](poolJson.replace("\"LockedForReBatch\"", "\"BogusSlot\"")) == storeErr
    )
    assert(ReadSideJsonCodecs.decode[CustodyPoolView](poolJson.replace("\"Warning\"", "\"BogusDwell\"")) == storeErr)

    // Finding #3: Pool zoneKind/boundAreaId/partitions and Reserved dwellAlertLevel fail-closed probes
    assert(
      ReadSideJsonCodecs.decode[CustodyPoolView](ReadSideJsonCodecs.encode(pool.copy(boundAreaId = None))) == storeErr
    )
    assert(
      ReadSideJsonCodecs.decode[CustodyPoolView](
        ReadSideJsonCodecs.encode(pool.copy(boundAreaId = Some(AreaId("   "))))
      ) == storeErr
    )
    val stagingPool = pool.copy(zoneKind = CustodyZoneKind.AreaStagingName)
    assert(ReadSideJsonCodecs.decode[CustodyPoolView](ReadSideJsonCodecs.encode(stagingPool)) == Right(stagingPool))
    assert(
      ReadSideJsonCodecs.decode[CustodyPoolView](
        ReadSideJsonCodecs.encode(stagingPool.copy(boundAreaId = None))
      ) == storeErr
    )
    val sharedPool = pool.copy(zoneKind = CustodyZoneKind.SharedStagingName, boundAreaId = None)
    assert(ReadSideJsonCodecs.decode[CustodyPoolView](ReadSideJsonCodecs.encode(sharedPool)) == Right(sharedPool))
    assert(
      ReadSideJsonCodecs.decode[CustodyPoolView](
        ReadSideJsonCodecs.encode(sharedPool.copy(boundAreaId = Some(AreaIdVal)))
      ) == storeErr
    )
    assert(
      ReadSideJsonCodecs.decode[CustodyPoolView](
        ReadSideJsonCodecs.encode(pool.copy(partitions = Vector.empty))
      ) == storeErr
    )
    assert(
      ReadSideJsonCodecs.decode[CustodyPoolView](
        ReadSideJsonCodecs.encode(
          pool.copy(partitions =
            Vector(CustodyPartitionRow(CustodyPartitionId("  "), 4L, 40L, 1L, 1L, 10L, 5L, 5000L, 2500L))
          )
        )
      ) == storeErr
    )
    val validReservedEntry = CustodyEntryRow(
      Slot1,
      PartIdVal,
      PbMain,
      WoId,
      LotIdVal,
      OrigLotId,
      None,
      Res1,
      10L,
      5000L,
      CustodySlotStateNames.Reserved,
      DwellAlertLevel.NoneName,
      None,
      Some(BaseTs + 9000L)
    )
    assert(
      ReadSideJsonCodecs.decode[CustodyEntryRow](ReadSideJsonCodecs.encode(validReservedEntry)) == Right(
        validReservedEntry
      )
    )
    assert(
      ReadSideJsonCodecs.decode[CustodyEntryRow](
        ReadSideJsonCodecs.encode(validReservedEntry.copy(dwellAlertLevel = DwellAlertLevel.WarningName))
      ) == storeErr
    )
    assert(
      ReadSideJsonCodecs.decode[CustodyEntryRow](
        ReadSideJsonCodecs.encode(validReservedEntry.copy(dwellAlertLevel = DwellAlertLevel.EscalatedName))
      ) == storeErr
    )

    // Valid active verification DeliveryTransferView (non-terminal -> resolution = None)
    val xfer = DeliveryTransferView(
      Xfer1,
      PbMain,
      WoId,
      LotIdVal,
      10L,
      5000L,
      DeliveryTransferStageNames.InTransit,
      TransferDestBindingNames.Reserved,
      TransferVerificationStatusNames.VerificationRequired,
      CustodyLocationRef("eq-01"),
      CustodyLocationRef("pool-01"),
      Some(Res1),
      Some(BaseTs + 9000L),
      2L,
      1L,
      Some(ConveyanceUnitId("agv-7")),
      Some("fault-x"),
      None,
      BaseTs + 30L,
      8L
    )
    val xferJson = ReadSideJsonCodecs.encode(xfer)
    assert(ReadSideJsonCodecs.decode[DeliveryTransferView](xferJson) == Right(xfer))
    assert(
      ReadSideJsonCodecs.decode[DeliveryTransferView](xferJson.replace("\"InTransit\"", "\"BadStage\"")) == storeErr
    )
    assert(ReadSideJsonCodecs.decode[DeliveryTransferView](xferJson.replace("\"Reserved\"", "\"BadBind\"")) == storeErr)
    assert(
      ReadSideJsonCodecs.decode[DeliveryTransferView](
        xferJson.replace("\"VerificationRequired\"", "\"BadVerif\"")
      ) == storeErr
    )
    // Branch-unmasked DeliveryTransferView cross-field & paired-Option probes
    val xferUnbound =
      xfer.copy(destBinding = TransferDestBindingNames.Unbound, reservationId = None, leaseExpiresAtMillis = None)
    assert(
      ReadSideJsonCodecs.decode[DeliveryTransferView](ReadSideJsonCodecs.encode(xferUnbound)) == Right(xferUnbound)
    )
    assert(
      ReadSideJsonCodecs.decode[DeliveryTransferView](
        ReadSideJsonCodecs.encode(xfer.copy(custodyStage = DeliveryTransferStageNames.Acquiring))
      ) == Right(xfer.copy(custodyStage = DeliveryTransferStageNames.Acquiring))
    )
    assert(
      ReadSideJsonCodecs.decode[DeliveryTransferView](
        ReadSideJsonCodecs.encode(xfer.copy(custodyStage = DeliveryTransferStageNames.Depositing))
      ) == Right(xfer.copy(custodyStage = DeliveryTransferStageNames.Depositing))
    )
    assert(
      ReadSideJsonCodecs.decode[DeliveryTransferView](
        ReadSideJsonCodecs.encode(xfer.copy(reservationId = None))
      ) == storeErr
    )
    assert(
      ReadSideJsonCodecs.decode[DeliveryTransferView](
        ReadSideJsonCodecs.encode(xfer.copy(reservationId = Some(CustodyReservationId("  "))))
      ) == storeErr
    )
    assert(
      ReadSideJsonCodecs.decode[DeliveryTransferView](
        ReadSideJsonCodecs.encode(xfer.copy(leaseExpiresAtMillis = None))
      ) == storeErr
    )
    assert(
      ReadSideJsonCodecs.decode[DeliveryTransferView](
        ReadSideJsonCodecs.encode(xfer.copy(leaseExpiresAtMillis = Some(0L)))
      ) == storeErr
    )
    assert(
      ReadSideJsonCodecs.decode[DeliveryTransferView](
        ReadSideJsonCodecs.encode(xferUnbound.copy(reservationId = Some(Res1)))
      ) == storeErr
    )
    assert(
      ReadSideJsonCodecs.decode[DeliveryTransferView](
        ReadSideJsonCodecs.encode(xferUnbound.copy(leaseExpiresAtMillis = Some(BaseTs + 10L)))
      ) == storeErr
    )
    Vector(
      DeliveryTransferStageNames.Planned,
      DeliveryTransferStageNames.Acquiring,
      DeliveryTransferStageNames.Depositing
    ).foreach { stage =>
      assert(
        ReadSideJsonCodecs.decode[DeliveryTransferView](
          ReadSideJsonCodecs.encode(
            xferUnbound.copy(custodyStage = stage, verificationStatus = TransferVerificationStatusNames.Clear)
          )
        ) == storeErr
      )
    }
    assert(
      ReadSideJsonCodecs.decode[DeliveryTransferView](
        ReadSideJsonCodecs.encode(xfer.copy(custodyStage = DeliveryTransferStageNames.Planned))
      ) == storeErr
    )
    assert(
      ReadSideJsonCodecs.decode[DeliveryTransferView](
        ReadSideJsonCodecs.encode(xfer.copy(resolution = Some(TransferVerificationResolution.ConfirmedDeliveredName)))
      ) == storeErr
    )
    val xferDelivered = xferUnbound.copy(
      custodyStage = DeliveryTransferStageNames.Delivered,
      verificationStatus = TransferVerificationStatusNames.Clear,
      resolution = Some(TransferVerificationResolution.ConfirmedDeliveredName)
    )
    val xferAborted = xferUnbound.copy(
      custodyStage = DeliveryTransferStageNames.AbortedAtSource,
      verificationStatus = TransferVerificationStatusNames.Clear,
      resolution = Some(TransferVerificationResolution.ConfirmedReturnedToSourceName)
    )
    assert(
      ReadSideJsonCodecs.decode[DeliveryTransferView](ReadSideJsonCodecs.encode(xferDelivered)) == Right(xferDelivered)
    )
    assert(
      ReadSideJsonCodecs.decode[DeliveryTransferView](ReadSideJsonCodecs.encode(xferAborted)) == Right(xferAborted)
    )
    assert(
      ReadSideJsonCodecs.decode[DeliveryTransferView](
        ReadSideJsonCodecs.encode(
          xferDelivered.copy(verificationStatus = TransferVerificationStatusNames.VerificationRequired)
        )
      ) == storeErr
    )
    assert(
      ReadSideJsonCodecs.decode[DeliveryTransferView](
        ReadSideJsonCodecs.encode(
          xferAborted.copy(verificationStatus = TransferVerificationStatusNames.VerificationRequired)
        )
      ) == storeErr
    )
    assert(
      ReadSideJsonCodecs.decode[DeliveryTransferView](
        ReadSideJsonCodecs.encode(
          xferDelivered.copy(
            destBinding = TransferDestBindingNames.Reserved,
            reservationId = Some(Res1),
            leaseExpiresAtMillis = Some(BaseTs + 9000L)
          )
        )
      ) == storeErr
    )
    assert(
      ReadSideJsonCodecs.decode[DeliveryTransferView](
        ReadSideJsonCodecs.encode(
          xferDelivered.copy(resolution = Some(TransferVerificationResolution.ConfirmedReturnedToSourceName))
        )
      ) == storeErr
    )
    assert(
      ReadSideJsonCodecs.decode[DeliveryTransferView](
        ReadSideJsonCodecs.encode(
          xferAborted.copy(resolution = Some(TransferVerificationResolution.ConfirmedDeliveredName))
        )
      ) == storeErr
    )

    // Valid active verification CustodyReBatchView (non-terminal -> resolution = None)
    val rb = CustodyReBatchView(
      ReBatch1,
      WoId,
      LotIdVal,
      CustodyReBatchPhaseNames.MaterializingTargets,
      ReBatchVerificationStatusNames.VerificationRequired,
      Vector(PbMain),
      Vector(PbReBatchTarget),
      10L,
      0L,
      5000L,
      0L,
      Some("lin-99"),
      Some("rb-fault"),
      None,
      BaseTs + 40L,
      9L
    )
    val rbJson = ReadSideJsonCodecs.encode(rb)
    assert(ReadSideJsonCodecs.decode[CustodyReBatchView](rbJson) == Right(rb))
    assert(
      ReadSideJsonCodecs.decode[CustodyReBatchView](rbJson.replace("\"MaterializingTargets\"", "\"BadRb\"")) == storeErr
    )
    assert(
      ReadSideJsonCodecs.decode[CustodyReBatchView](
        rbJson.replace("\"VerificationRequired\"", "\"BadVerif\"")
      ) == storeErr
    )
    // Branch-unmasked CustodyReBatchView phase/verification/resolution probes
    assert(
      ReadSideJsonCodecs.decode[CustodyReBatchView](
        ReadSideJsonCodecs.encode(rb.copy(reBatchPhase = CustodyReBatchPhaseNames.CommittingLineage))
      ) == Right(rb.copy(reBatchPhase = CustodyReBatchPhaseNames.CommittingLineage))
    )
    assert(
      ReadSideJsonCodecs.decode[CustodyReBatchView](
        ReadSideJsonCodecs.encode(rb.copy(reBatchPhase = CustodyReBatchPhaseNames.CompensatingLocks))
      ) == Right(rb.copy(reBatchPhase = CustodyReBatchPhaseNames.CompensatingLocks))
    )
    assert(
      ReadSideJsonCodecs.decode[CustodyReBatchView](
        ReadSideJsonCodecs.encode(rb.copy(reBatchPhase = CustodyReBatchPhaseNames.LockingSources))
      ) == storeErr
    )
    assert(
      ReadSideJsonCodecs.decode[CustodyReBatchView](
        ReadSideJsonCodecs.encode(rb.copy(resolution = Some(ReBatchVerificationResolution.ConfirmedCompletedName)))
      ) == storeErr
    )
    val rbCompleted = rb.copy(
      reBatchPhase = CustodyReBatchPhaseNames.Completed,
      verificationStatus = ReBatchVerificationStatusNames.Clear,
      targetItemsTotal = 10L,
      targetAmountMinorTotal = 5000L,
      resolution = Some(ReBatchVerificationResolution.ConfirmedCompletedName)
    )
    val rbAborted = rb.copy(
      reBatchPhase = CustodyReBatchPhaseNames.Aborted,
      verificationStatus = ReBatchVerificationStatusNames.Clear,
      resolution = Some(ReBatchVerificationResolution.ConfirmedAbortedName)
    )
    assert(ReadSideJsonCodecs.decode[CustodyReBatchView](ReadSideJsonCodecs.encode(rbCompleted)) == Right(rbCompleted))
    assert(ReadSideJsonCodecs.decode[CustodyReBatchView](ReadSideJsonCodecs.encode(rbAborted)) == Right(rbAborted))
    assert(
      ReadSideJsonCodecs.decode[CustodyReBatchView](
        ReadSideJsonCodecs.encode(
          rbCompleted.copy(verificationStatus = ReBatchVerificationStatusNames.VerificationRequired)
        )
      ) == storeErr
    )
    assert(
      ReadSideJsonCodecs.decode[CustodyReBatchView](
        ReadSideJsonCodecs.encode(
          rbAborted.copy(verificationStatus = ReBatchVerificationStatusNames.VerificationRequired)
        )
      ) == storeErr
    )
    assert(
      ReadSideJsonCodecs.decode[CustodyReBatchView](
        ReadSideJsonCodecs.encode(
          rbCompleted.copy(resolution = Some(ReBatchVerificationResolution.ConfirmedAbortedName))
        )
      ) == storeErr
    )
    assert(
      ReadSideJsonCodecs.decode[CustodyReBatchView](
        ReadSideJsonCodecs.encode(
          rbAborted.copy(resolution = Some(ReBatchVerificationResolution.ConfirmedCompletedName))
        )
      ) == storeErr
    )
  }

  test(
    "W2b4-05 review hardening: transfer VerificationRequired+ReservationLost, Unbound resolution, overflow/trim, custody option pairs & ReBatch uniqueness"
  ) {
    import ReadSideJsonCodecs.custodyEntryRowFormat
    val flagErr = Left(CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionStoredFlagConflict))
    val dupErr = Left(CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionDuplicateEntry))
    val tsErr = Left(CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionInvalidTimestamp))
    val storeErr = Left(CoreRejectCodes.harmless(ReadSideRejectCodes.StoreFailure))

    // Finding #1: TransferReservationLostInTransit allowed in VerificationRequired (sticky) & Unbound rejects ConfirmedDelivered
    val baseTransfer = DeliveryTransferView(
      TransferId("xfer-h1"),
      PbMain,
      WoId,
      LotIdVal,
      10L,
      5000L,
      DeliveryTransferStageNames.InTransit,
      TransferDestBindingNames.Reserved,
      TransferVerificationStatusNames.VerificationRequired,
      CustodyLocationRef("eq-01"),
      CustodyLocationRef("pool-01"),
      Some(CustodyReservationId("res-h1")),
      Some(BaseTs + 9000L),
      2L,
      0L,
      None,
      Some("in-transit-fault"),
      None,
      BaseTs + 10L,
      2L
    )
    val stXfer = ReadSideProjectionState(deliveryTransfers = Map(baseTransfer.transferId -> baseTransfer))
    val lostEv = DeliveryTransferEvent.TransferReservationLostInTransit(
      baseTransfer.transferId,
      CustodyReservationId("res-h1"),
      "dest-lease-expired-during-verif",
      BaseTs + 20L
    )
    val envLost = JournalEnvelopeAdapter.fromDeliveryTransferEvent(
      3L,
      DeliveryTransfer.persistenceIdFor(baseTransfer.transferId),
      3L,
      baseTransfer.transferId,
      WoId.value,
      lostEv
    )
    assert(
      TransferReBatchReadSideValidator.validateTransfer(stXfer, envLost, baseTransfer.transferId, lostEv) == Right(())
    )
    val stLost = TransferReBatchReadSideFolder.foldTransfer(stXfer, envLost, baseTransfer.transferId, lostEv)
    assert(stLost.deliveryTransfers(baseTransfer.transferId).destBinding == TransferDestBindingNames.Unbound)
    assert(
      stLost.deliveryTransfers(baseTransfer.transferId).verificationStatus ==
        TransferVerificationStatusNames.VerificationRequired
    )

    val resolveDelivEv = DeliveryTransferEvent.TransferVerificationResolved(
      baseTransfer.transferId,
      "op-h",
      "resolve-deliv",
      TransferVerificationResolution.ConfirmedDelivered,
      BaseTs + 30L
    )
    val envResDeliv = JournalEnvelopeAdapter.fromDeliveryTransferEvent(
      4L,
      DeliveryTransfer.persistenceIdFor(baseTransfer.transferId),
      4L,
      baseTransfer.transferId,
      WoId.value,
      resolveDelivEv
    )
    assert(
      TransferReBatchReadSideValidator.validateTransfer(stLost, envResDeliv, baseTransfer.transferId, resolveDelivEv) ==
        flagErr
    )
    val resolveRetEv = resolveDelivEv.copy(resolution = TransferVerificationResolution.ConfirmedReturnedToSource)
    val envResRet = JournalEnvelopeAdapter.fromDeliveryTransferEvent(
      4L,
      DeliveryTransfer.persistenceIdFor(baseTransfer.transferId),
      4L,
      baseTransfer.transferId,
      WoId.value,
      resolveRetEv
    )
    assert(
      TransferReBatchReadSideValidator.validateTransfer(stLost, envResRet, baseTransfer.transferId, resolveRetEv) ==
        Right(())
    )
    val stPlannedCorrupt = ReadSideProjectionState(
      deliveryTransfers =
        Map(baseTransfer.transferId -> baseTransfer.copy(custodyStage = DeliveryTransferStageNames.Planned))
    )
    assert(
      TransferReBatchReadSideValidator.validateTransfer(
        stPlannedCorrupt,
        envResRet,
        baseTransfer.transferId,
        resolveRetEv
      ) ==
        flagErr
    )

    // Finding #2: Long.MaxValue divertCount wraparound & trimmed location equality
    val unboundView = baseTransfer.copy(
      destBinding = TransferDestBindingNames.Unbound,
      verificationStatus = TransferVerificationStatusNames.Clear,
      reservationId = None,
      leaseExpiresAtMillis = None
    )
    val wrapDivEv = DeliveryTransferEvent.TransferDivertedReservationBound(
      baseTransfer.transferId,
      CustodyLocationRef("pool-02"),
      CustodyReservationId("res-div"),
      BaseTs + 9999L,
      Long.MinValue,
      BaseTs + 40L
    )
    val envWrap = JournalEnvelopeAdapter.fromDeliveryTransferEvent(
      5L,
      DeliveryTransfer.persistenceIdFor(baseTransfer.transferId),
      5L,
      baseTransfer.transferId,
      WoId.value,
      wrapDivEv
    )
    assert(
      TransferReBatchReadSideValidator.validateTransfer(
        ReadSideProjectionState(deliveryTransfers =
          Map(baseTransfer.transferId -> unboundView.copy(divertCount = Long.MaxValue))
        ),
        envWrap,
        baseTransfer.transferId,
        wrapDivEv
      ) == flagErr
    )
    val trimDivEv = wrapDivEv.copy(newDestLocation = CustodyLocationRef(" eq-01 "), divertCount = 1L)
    assert(
      TransferReBatchReadSideValidator.validateTransfer(
        ReadSideProjectionState(deliveryTransfers = Map(baseTransfer.transferId -> unboundView)),
        envWrap,
        baseTransfer.transferId,
        trimDivEv
      ) == flagErr
    )
    val trimPlanEv = DeliveryTransferEvent.TransferPlanned(
      TransferId("xfer-trim"),
      PbMain,
      WoId,
      LotIdVal,
      10L,
      5000L,
      CustodyLocationRef("eq-01"),
      CustodyLocationRef(" eq-01 "),
      CustodyReservationId("res-t"),
      BaseTs + 9000L,
      None,
      BaseTs + 10L
    )
    val envTrimPlan = JournalEnvelopeAdapter.fromDeliveryTransferEvent(
      1L,
      DeliveryTransfer.persistenceIdFor(TransferId("xfer-trim")),
      1L,
      TransferId("xfer-trim"),
      WoId.value,
      trimPlanEv
    )
    assert(
      TransferReBatchReadSideValidator.validateTransfer(
        ReadSideProjectionState(),
        envTrimPlan,
        TransferId("xfer-trim"),
        trimPlanEv
      ) == flagErr
    )

    // Finding #3: Reserved row with reservationExpiresAtMillis=None fails closed in renew & JSON codec
    val pId = CustodyPoolId("pool-h3")
    val partId = CustodyPartitionId("part-h3")
    val slotId = CustodySlotId("slot-h3")
    val resId = CustodyReservationId("res-h3")
    val badReserved = CustodyEntryRow(
      slotId,
      partId,
      PbMain,
      WoId,
      LotIdVal,
      OrigLotId,
      None,
      resId,
      10L,
      5000L,
      CustodySlotStateNames.Reserved,
      DwellAlertLevel.NoneName,
      None,
      None,
      None,
      None,
      None
    )
    val poolBad = CustodyPoolView(
      pId,
      CustodyZoneKind.AreaOutputName,
      Some(AreaIdVal),
      CustodyPoolPhaseNames.Active,
      2L,
      20L,
      0L,
      0L,
      0L,
      1L,
      10L,
      5000L,
      Vector(CustodyPartitionRow(partId, 2L, 20L, 0L, 0L, 0L, 1L, 10L, 5000L)),
      Vector(badReserved),
      BaseTs,
      1L
    )
    val renewEv = CustodyPoolEvent.CustodyReservationRenewed(pId, slotId, resId, PbMain, BaseTs + 5000L, BaseTs + 50L)
    val envRenew =
      JournalEnvelopeAdapter.fromCustodyPoolEvent(2L, CustodyPool.persistenceIdFor(pId), 2L, pId, WoId.value, renewEv)
    assert(
      CustodyReadSideValidator.validatePool(
        ReadSideProjectionState(custodyPools = Map(pId -> poolBad)),
        envRenew,
        pId,
        renewEv
      ) ==
        tsErr
    )
    assert(ReadSideJsonCodecs.decode[CustodyEntryRow](ReadSideJsonCodecs.encode(badReserved)) == storeErr)
    assert(
      ReadSideJsonCodecs.decode[CustodyEntryRow](
        ReadSideJsonCodecs.encode(
          badReserved.copy(reservationExpiresAtMillis = Some(BaseTs + 5000L), entryId = Some(Entry1))
        )
      ) == storeErr
    )
    assert(
      ReadSideJsonCodecs.decode[CustodyEntryRow](
        ReadSideJsonCodecs.encode(
          badReserved.copy(
            slotState = CustodySlotStateNames.Occupied,
            entryId = Some(Entry1),
            storedAtMillis = Some(BaseTs),
            reBatchId = Some(ReBatch1)
          )
        )
      ) == storeErr
    )
    assert(
      ReadSideJsonCodecs.decode[CustodyEntryRow](
        ReadSideJsonCodecs.encode(
          badReserved.copy(
            slotState = CustodySlotStateNames.LockedForReBatch,
            entryId = Some(Entry1),
            storedAtMillis = Some(BaseTs)
          )
        )
      ) == storeErr
    )

    // Finding #4: ReBatchInitiated member uniqueness/disjointness & ConfirmedAborted zero totals
    val rbId = ReBatchId("rb-h4")
    val srcA = ReBatchSourceSpec(
      pId,
      CustodySlotId("s-1"),
      CustodyEntryId("e-1"),
      ProcessBatchId("pb-s1"),
      WoId,
      LotIdVal,
      5L,
      2500L
    )
    val srcB = ReBatchSourceSpec(
      pId,
      CustodySlotId("s-2"),
      CustodyEntryId("e-2"),
      ProcessBatchId("pb-s2"),
      WoId,
      LotIdVal,
      5L,
      2500L
    )
    val tgtA = ReBatchTargetSpec(pId, ProcessBatchId("pb-t1"), WoId, LotIdVal, 5L, 2500L)
    val tgtB = ReBatchTargetSpec(pId, ProcessBatchId("pb-t2"), WoId, LotIdVal, 5L, 2500L)
    def checkInit(srcs: Vector[ReBatchSourceSpec], tgts: Vector[ReBatchTargetSpec]): Either[RejectCode, Unit] = {
      val ev = CustodyReBatchEvent.ReBatchInitiated(rbId, WoId, LotIdVal, srcs, tgts, 10L, 5000L, BaseTs + 10L)
      val env = JournalEnvelopeAdapter.fromCustodyReBatchEvent(
        1L,
        CustodyReBatch.persistenceIdFor(rbId),
        1L,
        rbId,
        WoId.value,
        ev
      )
      TransferReBatchReadSideValidator.validateReBatch(ReadSideProjectionState(), env, rbId, ev)
    }
    assert(checkInit(Vector(srcA, srcB), Vector(tgtA, tgtB)) == Right(()))
    assert(checkInit(Vector(srcA, srcB.copy(entryId = srcA.entryId)), Vector(tgtA, tgtB)) == dupErr)
    assert(checkInit(Vector(srcA, srcB.copy(slotId = srcA.slotId)), Vector(tgtA, tgtB)) == dupErr)
    assert(checkInit(Vector(srcA, srcB.copy(processBatchId = srcA.processBatchId)), Vector(tgtA, tgtB)) == dupErr)
    assert(
      checkInit(Vector(srcA, srcB), Vector(tgtA, tgtB.copy(targetProcessBatchId = tgtA.targetProcessBatchId))) == dupErr
    )
    assert(checkInit(Vector(srcA, srcB), Vector(tgtA, tgtB.copy(targetProcessBatchId = srcA.processBatchId))) == dupErr)

    val rbVerif = CustodyReBatchView(
      rbId,
      WoId,
      LotIdVal,
      CustodyReBatchPhaseNames.MaterializingTargets,
      ReBatchVerificationStatusNames.VerificationRequired,
      Vector(srcA.processBatchId, srcB.processBatchId),
      Vector(tgtA.targetProcessBatchId, tgtB.targetProcessBatchId),
      10L,
      0L,
      5000L,
      0L,
      Some("lin-rb"),
      Some("fault-rb"),
      None,
      BaseTs + 15L,
      2L
    )
    val badAbortEv = CustodyReBatchEvent.ReBatchVerificationResolved(
      rbId,
      "op-rb",
      "abort-nonzero",
      ReBatchVerificationResolution.ConfirmedAborted,
      1L,
      0L,
      BaseTs + 20L
    )
    val envBadAbort = JournalEnvelopeAdapter.fromCustodyReBatchEvent(
      3L,
      CustodyReBatch.persistenceIdFor(rbId),
      3L,
      rbId,
      WoId.value,
      badAbortEv
    )
    assert(
      TransferReBatchReadSideValidator.validateReBatch(
        ReadSideProjectionState(custodyReBatches = Map(rbId -> rbVerif)),
        envBadAbort,
        rbId,
        badAbortEv
      ) == flagErr
    )
    val goodAbortEv = badAbortEv.copy(verifiedTargetItemsTotal = 0L, verifiedTargetAmountMinorTotal = 0L)
    val envGoodAbort = JournalEnvelopeAdapter.fromCustodyReBatchEvent(
      3L,
      CustodyReBatch.persistenceIdFor(rbId),
      3L,
      rbId,
      WoId.value,
      goodAbortEv
    )
    assert(
      TransferReBatchReadSideValidator.validateReBatch(
        ReadSideProjectionState(custodyReBatches = Map(rbId -> rbVerif)),
        envGoodAbort,
        rbId,
        goodAbortEv
      ) == Right(())
    )
  }

  test(
    "Fail-closed boundary JSON codecs reject blank IDs, duplicates, dirty Closed pools, bounds & negative counters"
  ) {
    import ReadSideJsonCodecs._
    val storeErr = Left(CoreRejectCodes.harmless(ReadSideRejectCodes.StoreFailure))

    // 1. AreaQueuedBatchRow
    val goodQueued = AreaQueuedBatchRow(PbMain, WoId, LotIdVal, 10L, 512L, Some(OrigLotId), BaseTs, 5000L)
    assert(ReadSideJsonCodecs.decode[AreaQueuedBatchRow](ReadSideJsonCodecs.encode(goodQueued)) == Right(goodQueued))
    for (
      bad <- Vector(
        goodQueued.copy(processBatchId = ProcessBatchId("  ")),
        goodQueued.copy(workOrderId = WorkOrderId("  ")),
        goodQueued.copy(lotId = LotId("  ")),
        goodQueued.copy(originalLotId = Some(OriginalLotId("  "))),
        goodQueued.copy(itemCount = 0L),
        goodQueued.copy(byteSize = -1L),
        goodQueued.copy(registeredAtMillis = -1L),
        goodQueued.copy(amountMinor = -1L)
      )
    ) assert(ReadSideJsonCodecs.decode[AreaQueuedBatchRow](ReadSideJsonCodecs.encode(bad)) == storeErr)

    // 2. EquipmentUnitRow (occupancyPhase + UX-1 active fields)
    val goodUnit = EquipmentUnitRow(
      EquipmentId("eq-u1"),
      AreaIdVal,
      ReadSideConstants.ExecRunning,
      ReadSideConstants.OccOccupied,
      Some(EquipmentAreaBatchId("eab-u1")),
      1L,
      1L,
      None,
      heartbeatLost = false,
      None,
      verificationRequired = false,
      None,
      keepAliveAlert = false,
      0,
      None,
      Vector(LifecycleCommandKind.Pause.name),
      Some(WoId),
      Some(LotIdVal),
      Some(10L)
    )
    assert(ReadSideJsonCodecs.decode[EquipmentUnitRow](ReadSideJsonCodecs.encode(goodUnit)) == Right(goodUnit))
    for (
      bad <- Vector(
        goodUnit.copy(occupancyPhase = "BogusOcc"),
        goodUnit.copy(activeWorkOrderId = Some(WorkOrderId("  "))),
        goodUnit.copy(activeLotId = Some(LotId("  "))),
        goodUnit.copy(activeItemCount = Some(0L)),
        goodUnit.copy(activeItemCount = Some(-1L)),
        goodUnit.copy(executionState = ReadSideConstants.ExecIdle, occupancyPhase = ReadSideConstants.OccAvailable)
      )
    ) assert(ReadSideJsonCodecs.decode[EquipmentUnitRow](ReadSideJsonCodecs.encode(bad)) == storeErr)

    // 3. CustodyPartitionRow
    val goodPart = CustodyPartitionRow(PartIdVal, 4L, 40L, 1L, 0L, 10L, 0L, 5000L, 0L)
    assert(ReadSideJsonCodecs.decode[CustodyPartitionRow](ReadSideJsonCodecs.encode(goodPart)) == Right(goodPart))
    for (
      bad <- Vector(
        goodPart.copy(partitionId = CustodyPartitionId("  ")),
        goodPart.copy(maxBatchSlots = 0L),
        goodPart.copy(maxTotalItems = 0L),
        goodPart.copy(occupiedItems = -1L),
        goodPart.copy(occupiedSlots = 3L, reservedSlots = 2L)
      )
    ) assert(ReadSideJsonCodecs.decode[CustodyPartitionRow](ReadSideJsonCodecs.encode(bad)) == storeErr)

    // 4. CustodyEntryRow
    val goodEntry = CustodyEntryRow(
      Slot1,
      PartIdVal,
      PbMain,
      WoId,
      LotIdVal,
      OrigLotId,
      Some(Entry1),
      Res1,
      10L,
      5000L,
      CustodySlotStateNames.Occupied,
      DwellAlertLevel.NoneName,
      Some(BaseTs),
      None,
      None,
      Some("Ready"),
      Some(Node1)
    )
    assert(ReadSideJsonCodecs.decode[CustodyEntryRow](ReadSideJsonCodecs.encode(goodEntry)) == Right(goodEntry))
    for (
      bad <- Vector(
        goodEntry.copy(slotId = CustodySlotId("  ")),
        goodEntry.copy(partitionId = CustodyPartitionId("  ")),
        goodEntry.copy(processBatchId = ProcessBatchId("  ")),
        goodEntry.copy(workOrderId = WorkOrderId("  ")),
        goodEntry.copy(lotId = LotId("  ")),
        goodEntry.copy(originalLotId = OriginalLotId("  ")),
        goodEntry.copy(reservationId = CustodyReservationId("  ")),
        goodEntry.copy(itemCount = 0L),
        goodEntry.copy(amountMinor = -1L),
        goodEntry.copy(dispositionTag = Some("  ")),
        goodEntry.copy(targetNextNode = Some(NodeId("  ")))
      )
    ) assert(ReadSideJsonCodecs.decode[CustodyEntryRow](ReadSideJsonCodecs.encode(bad)) == storeErr)

    // 5. CustodyPoolView (dup partitionId, dirty Closed, unpaired/blank audit, unknown entry partition, dup slot/entry)
    val goodPool = CustodyPoolView(
      PoolIdVal,
      CustodyZoneKind.AreaOutputName,
      Some(AreaIdVal),
      CustodyPoolPhaseNames.Active,
      4L,
      40L,
      1L,
      0L,
      10L,
      0L,
      5000L,
      0L,
      Vector(goodPart),
      Vector(goodEntry),
      BaseTs,
      1L,
      Some("op-1"),
      Some("init-1")
    )
    assert(ReadSideJsonCodecs.decode[CustodyPoolView](ReadSideJsonCodecs.encode(goodPool)) == Right(goodPool))
    val zeroPart = CustodyPartitionRow(PartIdVal, 4L, 40L, 0L, 0L, 0L, 0L, 0L, 0L)
    val cleanClosedPool = goodPool.copy(
      poolPhase = CustodyPoolPhaseNames.Closed,
      occupiedSlots = 0L,
      reservedSlots = 0L,
      occupiedItems = 0L,
      reservedItems = 0L,
      occupiedAmountMinor = 0L,
      reservedAmountMinor = 0L,
      partitions = Vector(zeroPart),
      entries = Vector.empty
    )
    assert(
      ReadSideJsonCodecs.decode[CustodyPoolView](ReadSideJsonCodecs.encode(cleanClosedPool)) == Right(cleanClosedPool)
    )
    for (
      bad <- Vector(
        goodPool.copy(poolId = CustodyPoolId("  ")),
        goodPool.copy(partitions = Vector(goodPart, goodPart)),
        goodPool.copy(entries = Vector(goodEntry.copy(partitionId = CustodyPartitionId("unknown-part")))),
        goodPool
          .copy(entries = Vector(goodEntry, goodEntry.copy(reservationId = Res2, processBatchId = PbReBatchTarget))),
        goodPool.copy(auditOperatorId = Some("op-only"), auditReason = None),
        goodPool.copy(auditOperatorId = Some("  "), auditReason = Some("reason")),
        goodPool.copy(poolPhase = CustodyPoolPhaseNames.Closed),
        cleanClosedPool.copy(partitions = Vector(zeroPart.copy(occupiedSlots = 1L))),
        cleanClosedPool.copy(partitions = Vector(zeroPart.copy(reservedSlots = 1L))),
        cleanClosedPool.copy(partitions = Vector(zeroPart.copy(occupiedItems = 1L))),
        cleanClosedPool.copy(partitions = Vector(zeroPart.copy(reservedItems = 1L))),
        cleanClosedPool.copy(partitions = Vector(zeroPart.copy(occupiedAmountMinor = 1L))),
        cleanClosedPool.copy(partitions = Vector(zeroPart.copy(reservedAmountMinor = 1L))),
        goodPool.copy(partitions = Vector(goodPart.copy(maxBatchSlots = 5L))),
        goodPool.copy(partitions = Vector(goodPart.copy(maxTotalItems = 41L))),
        goodPool.copy(partitions = Vector(goodPart.copy(occupiedSlots = 2L))),
        goodPool.copy(partitions = Vector(goodPart.copy(reservedSlots = 1L))),
        goodPool.copy(partitions = Vector(goodPart.copy(occupiedItems = 11L))),
        goodPool.copy(partitions = Vector(goodPart.copy(reservedItems = 1L))),
        goodPool.copy(partitions = Vector(goodPart.copy(occupiedAmountMinor = 5001L))),
        goodPool.copy(partitions = Vector(goodPart.copy(reservedAmountMinor = 1L))),
        goodPool.copy(occupiedAmountMinor = -1L),
        goodPool.copy(updatedAtMillis = -1L),
        goodPool.copy(lastGlobalSeq = -1L)
      )
    ) assert(ReadSideJsonCodecs.decode[CustodyPoolView](ReadSideJsonCodecs.encode(bad)) == storeErr)
    val dirtyDrainingPartPool = cleanClosedPool.copy(
      poolPhase = CustodyPoolPhaseNames.Draining,
      partitions = Vector(zeroPart.copy(occupiedItems = 1L))
    )
    val dirtyMultiPartDrainingPool = cleanClosedPool.copy(
      poolPhase = CustodyPoolPhaseNames.Draining,
      partitions = Vector(
        zeroPart,
        CustodyPartitionRow(CustodyPartitionId("part-dirty-2"), 4L, 40L, 0L, 0L, 1L, 0L, 0L, 0L)
      )
    )
    assert(!SpatialPoolStructuralChecks.isPoolClosedClean(dirtyMultiPartDrainingPool))
    val dirtyCloseEv = CustodyPoolEvent.CustodyPoolClosed(PoolIdVal, "op-close", "close-dirty-part", BaseTs + 2L)
    val dirtyCloseEnv =
      JournalEnvelopeAdapter.fromCustodyPoolEvent(
        20L,
        CustodyPool.persistenceIdFor(PoolIdVal),
        20L,
        PoolIdVal,
        WoId.value,
        dirtyCloseEv
      )
    Vector(dirtyDrainingPartPool, dirtyMultiPartDrainingPool).foreach { dirtyPool =>
      assert(
        CustodyReadSideValidator.validatePool(
          ReadSideProjectionState(custodyPools = Map(PoolIdVal -> dirtyPool)),
          dirtyCloseEnv,
          PoolIdVal,
          dirtyCloseEv
        ) == Left(CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionStoredFlagConflict))
      )
    }

    // 6. DeliveryTransferView (blank IDs, same trimmed endpoints, bounds, VerificationRequired without faultReason)
    val goodXfer = DeliveryTransferView(
      Xfer1,
      PbMain,
      WoId,
      LotIdVal,
      10L,
      5000L,
      DeliveryTransferStageNames.InTransit,
      TransferDestBindingNames.Reserved,
      TransferVerificationStatusNames.VerificationRequired,
      CustodyLocationRef("eq-01"),
      CustodyLocationRef("pool-01"),
      Some(Res1),
      Some(BaseTs + 9000L),
      1L,
      0L,
      Some(ConveyanceUnitId("agv-1")),
      Some("fault-1"),
      None,
      BaseTs,
      1L
    )
    assert(ReadSideJsonCodecs.decode[DeliveryTransferView](ReadSideJsonCodecs.encode(goodXfer)) == Right(goodXfer))
    for (
      bad <- Vector(
        goodXfer.copy(transferId = TransferId("  ")),
        goodXfer.copy(destLocation = CustodyLocationRef(" eq-01 ")),
        goodXfer.copy(itemCount = 0L),
        goodXfer.copy(amountMinor = -1L),
        goodXfer.copy(attemptEpoch = -1L),
        goodXfer.copy(divertCount = -1L),
        goodXfer.copy(conveyanceUnitId = Some(ConveyanceUnitId("  "))),
        goodXfer.copy(faultReason = None),
        goodXfer.copy(faultReason = Some("  ")),
        goodXfer.copy(updatedAtMillis = -1L),
        goodXfer.copy(lastGlobalSeq = -1L)
      )
    ) assert(ReadSideJsonCodecs.decode[DeliveryTransferView](ReadSideJsonCodecs.encode(bad)) == storeErr)

    // 7. CustodyReBatchView (dup/overlap batches, Completed mismatch, non-Completed non-zero, VerificationRequired w/o fault)
    val goodRb = CustodyReBatchView(
      ReBatch1,
      WoId,
      LotIdVal,
      CustodyReBatchPhaseNames.Completed,
      ReBatchVerificationStatusNames.Clear,
      Vector(PbMain),
      Vector(PbReBatchTarget),
      10L,
      10L,
      5000L,
      5000L,
      Some("lin-1"),
      None,
      None,
      BaseTs,
      1L
    )
    assert(ReadSideJsonCodecs.decode[CustodyReBatchView](ReadSideJsonCodecs.encode(goodRb)) == Right(goodRb))
    for (
      bad <- Vector(
        goodRb.copy(reBatchId = ReBatchId("  ")),
        goodRb.copy(sourceProcessBatchIds = Vector.empty),
        goodRb.copy(sourceProcessBatchIds = Vector(PbMain, PbMain)),
        goodRb.copy(targetProcessBatchIds = Vector(PbMain)),
        goodRb.copy(sourceItemsTotal = 0L),
        goodRb.copy(targetItemsTotal = 9L),
        goodRb.copy(reBatchPhase = CustodyReBatchPhaseNames.LockingSources),
        goodRb.copy(lineageReceiptId = Some("  ")),
        goodRb.copy(
          reBatchPhase = CustodyReBatchPhaseNames.MaterializingTargets,
          verificationStatus = ReBatchVerificationStatusNames.VerificationRequired,
          targetItemsTotal = 0L,
          targetAmountMinorTotal = 0L,
          faultReason = None
        ),
        goodRb.copy(updatedAtMillis = -1L),
        goodRb.copy(lastGlobalSeq = -1L)
      )
    ) assert(ReadSideJsonCodecs.decode[CustodyReBatchView](ReadSideJsonCodecs.encode(bad)) == storeErr)

    // 8. SpatialConservationSummary (all 8 counters >= 0)
    val goodSummary = SpatialConservationSummary.Empty
    assert(
      ReadSideJsonCodecs.decode[SpatialConservationSummary](ReadSideJsonCodecs.encode(goodSummary)) == Right(
        goodSummary
      )
    )
    for (
      bad <- Vector(
        goodSummary.copy(equipmentQueuedItems = -1L),
        goodSummary.copy(equipmentActiveItems = -1L),
        goodSummary.copy(custodyPoolItems = -1L),
        goodSummary.copy(inTransitItems = -1L),
        goodSummary.copy(equipmentQueuedAmountMinor = -1L),
        goodSummary.copy(equipmentActiveAmountMinor = -1L),
        goodSummary.copy(custodyPoolAmountMinor = -1L),
        goodSummary.copy(inTransitAmountMinor = -1L)
      )
    ) assert(ReadSideJsonCodecs.decode[SpatialConservationSummary](ReadSideJsonCodecs.encode(bad)) == storeErr)
  }
}

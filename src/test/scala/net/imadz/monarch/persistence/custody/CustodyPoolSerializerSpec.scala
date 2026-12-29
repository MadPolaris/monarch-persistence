package net.imadz.monarch.persistence.custody

import akka.actor.typed.ActorSystem
import akka.actor.typed.scaladsl.Behaviors
import com.typesafe.config.ConfigFactory
import net.imadz.monarch.domain._
import net.imadz.monarch.persistence.custody.CustodyPoolEvent._
import net.imadz.monarch.persistence.custody.CustodyPoolState._
import net.imadz.monarch.persistence.custody.proto._
import org.scalatest.funsuite.AnyFunSuite

final class CustodyPoolSerializerSpec extends AnyFunSuite {

  private val serializer = new CustodyPoolSerializer()

  private val poolId = CustodyPoolId("pool-ser-77")
  private val partA = CustodyPartitionId("part-alpha-11")
  private val partB = CustodyPartitionId("part-beta-22")
  private val slot1 = CustodySlotId("slot-101")
  private val slot2 = CustodySlotId("slot-202")
  private val slot3 = CustodySlotId("slot-303")
  private val slot4 = CustodySlotId("slot-404")
  private val resId1 = CustodyReservationId("res-501")
  private val resId2 = CustodyReservationId("res-502")
  private val resId4 = CustodyReservationId("res-504")
  private val entryId1 = CustodyEntryId("entry-601")
  private val entryId2 = CustodyEntryId("entry-602")
  private val entryId3 = CustodyEntryId("entry-603")
  private val pb1 = ProcessBatchId("pb-701")
  private val pb2 = ProcessBatchId("pb-702")
  private val pb3 = ProcessBatchId("pb-703")
  private val pb4 = ProcessBatchId("pb-704")
  private val wo1 = WorkOrderId("wo-801")
  private val lot1 = LotId("lot-901")
  private val origLot1 = OriginalLotId("orig-lot-901")
  private val key1 = CustodyKey("ckey-alpha-919")
  private val key2 = CustodyKey("ckey-beta-929")
  private val key3 = CustodyKey("ckey-gamma-939")
  private val rb1 = ReBatchId("rb-301")

  private val capsMap: Map[CustodyPartitionId, CustodyPartitionCap] = Map(
    partA -> CustodyPartitionCap(maxBatchSlots = 6L, maxTotalItems = 120L),
    partB -> CustodyPartitionCap(maxBatchSlots = 4L, maxTotalItems = 80L)
  )

  private val sampleReserved = ReservedSlot(
    slotId = slot1,
    reservationId = resId1,
    partitionId = partA,
    processBatchId = pb1,
    workOrderId = wo1,
    lotId = lot1,
    originalLotId = origLot1,
    itemCount = 17L,
    amountMinor = 42500L,
    reservedAtMillis = 1735000100L,
    leaseExpiresAtMillis = 1735060100L
  )

  private val sampleOccupied = OccupiedEntry(
    slotId = slot2,
    entryId = entryId1,
    reservationId = resId2,
    partitionId = partB,
    processBatchId = pb2,
    workOrderId = wo1,
    lotId = lot1,
    originalLotId = origLot1,
    custodyKey = key1,
    itemCount = 23L,
    amountMinor = 67890L,
    storedAtMillis = 1735000200L,
    dwellAlertLevel = DwellAlertLevel.Warning,
    dwellEscalatedAtMillis = Some(1735090200L)
  )

  private val sampleOccupiedNone = OccupiedEntry(
    slotId = slot4,
    entryId = entryId3,
    reservationId = resId4,
    partitionId = partB,
    processBatchId = pb4,
    workOrderId = wo1,
    lotId = lot1,
    originalLotId = origLot1,
    custodyKey = key3,
    itemCount = 19L,
    amountMinor = 54321L,
    storedAtMillis = 1735000400L,
    dwellAlertLevel = DwellAlertLevel.None,
    dwellEscalatedAtMillis = None
  )

  private val sampleLocked = LockedForReBatchEntry(
    baseEntry = OccupiedEntry(
      slotId = slot3,
      entryId = entryId2,
      reservationId = CustodyReservationId("res-503"),
      partitionId = partA,
      processBatchId = pb3,
      workOrderId = wo1,
      lotId = lot1,
      originalLotId = origLot1,
      custodyKey = key2,
      itemCount = 31L,
      amountMinor = 99123L,
      storedAtMillis = 1735000300L,
      dwellAlertLevel = DwellAlertLevel.Escalated,
      dwellEscalatedAtMillis = Some(1735190300L)
    ),
    reBatchId = rb1,
    lockedAtMillis = 1735200300L
  )

  private def roundTripEvent(ev: CustodyPoolEvent): CustodyPoolEvent = {
    val manifest = serializer.manifest(ev)
    assert(manifest == CustodyPoolSerializer.EventManifest)
    val bytes = serializer.toBinary(ev)
    serializer.fromBinary(bytes, manifest) match {
      case decoded: CustodyPoolEvent => decoded
      case other => fail(s"Expected CustodyPoolEvent, got $other")
    }
  }

  private def roundTripState(st: CustodyPoolState): CustodyPoolState = {
    val manifest = serializer.manifest(st)
    assert(manifest == CustodyPoolSerializer.StateManifest)
    val bytes = serializer.toBinary(st)
    serializer.fromBinary(bytes, manifest) match {
      case decoded: CustodyPoolState => decoded
      case other => fail(s"Expected CustodyPoolState, got $other")
    }
  }

  test("CustodyPoolSerialization.validate passes with custody-reference.conf and fails closed on misbinding") {
    val validSys = ActorSystem(Behaviors.empty[Any], "pool-ser-valid", ConfigFactory.load("custody-reference.conf"))
    try {
      assert(CustodyPoolSerialization.validate(validSys) == Right(()))
    } finally {
      validSys.terminate()
    }

    val wrongCfg = ConfigFactory
      .parseString(
        """
          |akka.actor.serialization-bindings {
          |  "net.imadz.monarch.persistence.custody.CustodyPoolEvent" = none
          |  "net.imadz.monarch.persistence.custody.CustodyPoolState" = bytes
          |}
          |""".stripMargin
      )
      .withFallback(ConfigFactory.load("custody-reference.conf"))
    val invalidSys = ActorSystem(Behaviors.empty[Any], "pool-ser-invalid", wrongCfg)
    try {
      assert(
        CustodyPoolSerialization.validate(invalidSys) ==
          Left(
            RejectCode(
              RejectDisposition.Harmless,
              s"${CustodyPoolRejectCodes.SerializationBindingMissing}:CustodyPoolEvent:unbound,CustodyPoolState:akka.serialization.ByteArraySerializer"
            )
          )
      )
    } finally {
      invalidSys.terminate()
    }
  }

  test("R-11 non-zero sentinel round-trip for all 14 CustodyPoolEvent variants") {
    val initAreaOutput = CustodyPoolInitialized(
      poolId = poolId,
      zoneKind = CustodyZoneKind.AreaOutput,
      boundAreaId = Some(AreaId("area-out-11")),
      maxBatchSlots = 12L,
      maxTotalItems = 240L,
      partitionCaps = capsMap,
      operatorId = "ops-init-1",
      reason = "commission-area-output",
      atMillis = 1735000011L
    )
    assert(roundTripEvent(initAreaOutput) == initAreaOutput)

    val initAreaStaging =
      initAreaOutput.copy(zoneKind = CustodyZoneKind.AreaStaging, boundAreaId = Some(AreaId("area-stg-12")))
    assert(roundTripEvent(initAreaStaging) == initAreaStaging)

    val initShared = initAreaOutput.copy(zoneKind = CustodyZoneKind.SharedStaging, boundAreaId = None)
    assert(roundTripEvent(initShared) == initShared)

    val reserved = CustodySlotReserved(poolId, sampleReserved)
    assert(roundTripEvent(reserved) == reserved)

    val renewed = CustodyReservationRenewed(poolId, slot1, resId1, pb1, 1735120100L, 1735050100L)
    assert(roundTripEvent(renewed) == renewed)

    val cancelled =
      CustodyReservationCancelled(poolId, slot1, resId1, partA, pb1, 17L, 42500L, "cancel-upstream-abort", 1735050200L)
    assert(roundTripEvent(cancelled) == cancelled)

    val expired = CustodyReservationExpired(poolId, slot1, resId1, partA, pb1, 17L, 42500L, 1735060200L)
    assert(roundTripEvent(expired) == expired)

    val deposited = CustodyEntryDeposited(
      poolId = poolId,
      slotId = slot2,
      entryId = entryId1,
      reservationId = resId2,
      partitionId = partB,
      processBatchId = pb2,
      workOrderId = wo1,
      lotId = lot1,
      originalLotId = origLot1,
      custodyKey = key1,
      itemCount = 23L,
      amountMinor = 67890L,
      storedAtMillis = 1735000200L
    )
    assert(roundTripEvent(deposited) == deposited)
    assert(
      deposited.toOccupiedEntry == sampleOccupied.copy(
        dwellAlertLevel = DwellAlertLevel.None,
        dwellEscalatedAtMillis = None
      )
    )

    val withdrawn = CustodyEntryWithdrawn(poolId, slot2, entryId1, partB, pb2, 23L, 67890L, 1735070300L)
    assert(roundTripEvent(withdrawn) == withdrawn)

    val locked = CustodyEntryLockedForReBatch(poolId, slot3, entryId2, rb1, wo1, 1735080400L)
    assert(roundTripEvent(locked) == locked)

    val released = CustodyReBatchLockReleased(poolId, slot3, entryId2, rb1, "rebatch-lock-comp", 1735080500L)
    assert(roundTripEvent(released) == released)

    val consumed = CustodyLockedEntryConsumed(poolId, slot3, entryId2, partA, rb1, pb3, 31L, 99123L, 1735080600L)
    assert(roundTripEvent(consumed) == consumed)

    val dwellWarn = CustodyDwellAlertEscalated(poolId, slot2, entryId1, DwellAlertLevel.Warning, 1735090700L)
    val dwellEsc = CustodyDwellAlertEscalated(poolId, slot2, entryId1, DwellAlertLevel.Escalated, 1735190800L)
    assert(roundTripEvent(dwellWarn) == dwellWarn)
    assert(roundTripEvent(dwellEsc) == dwellEsc)

    val drainStarted = CustodyPoolDrainStarted(poolId, "ops-drain-2", "planned-maintenance", 1735200900L)
    assert(roundTripEvent(drainStarted) == drainStarted)

    val resumed = CustodyPoolResumed(poolId, "ops-resume-3", "maintenance-complete", 1735211000L)
    assert(roundTripEvent(resumed) == resumed)

    val closed = CustodyPoolClosed(poolId, "admin-close-4", "decommissioned", 1735221100L)
    assert(roundTripEvent(closed) == closed)
  }

  test("R-11 non-zero sentinel round-trip for all 4 CustodyPoolState variants") {
    val uninit = Uninitialized(poolId)
    assert(roundTripState(uninit) == uninit)

    val cfg = CustodyPoolConfig(poolId, CustodyZoneKind.AreaOutput, Some(AreaId("area-out-11")), 12L, 240L, capsMap)
    val audit = CustodyPoolAudit("ops-audit-9", "steady-state", 1735250000L)
    val sampleReserved2 = sampleReserved.copy(
      slotId = CustodySlotId("slot-105"),
      reservationId = CustodyReservationId("res-505"),
      processBatchId = ProcessBatchId("pb-705"),
      itemCount = 11L,
      amountMinor = 21500L
    )
    val ledger = CustodyPoolLedger(
      reservedBySlot = Map(slot1 -> sampleReserved, sampleReserved2.slotId -> sampleReserved2),
      entriesBySlot = Map(slot2 -> sampleOccupied, slot3 -> sampleLocked, slot4 -> sampleOccupiedNone)
    )

    val active = Active(cfg, ledger, audit)
    assert(roundTripState(active) == active)

    val draining = Draining(cfg, ledger, audit.copy(reason = "draining-mode", updatedAtMillis = 1735260000L))
    assert(roundTripState(draining) == draining)

    val closedShared = Closed(
      cfg.copy(zoneKind = CustodyZoneKind.SharedStaging, boundAreaId = None),
      audit.copy(reason = "closed-ok", updatedAtMillis = 1735270000L)
    )
    assert(roundTripState(closedShared) == closedShared)

    val closedBound = Closed(
      cfg,
      audit.copy(reason = "closed-bound", updatedAtMillis = 1735280000L)
    )
    assert(roundTripState(closedBound) == closedBound)
  }

  test(
    "CustodyPoolSerializer fails closed on unknown manifest, schema version, empty oneof, invalid enums, and duplicate keys"
  ) {
    assert(serializer.identifier == CustodyPoolSerializer.Identifier)

    intercept[IllegalArgumentException](serializer.manifest("unsupported"))
    intercept[IllegalArgumentException](serializer.toBinary("unsupported"))
    intercept[IllegalArgumentException](serializer.fromBinary(Array.emptyByteArray, "pool.v1.bogus"))

    val badEvVer = CustodyPoolEventPO(schemaVersion = 99).toByteArray
    intercept[IllegalArgumentException](serializer.fromBinary(badEvVer, CustodyPoolSerializer.EventManifest))

    val emptyOneof = CustodyPoolEventPO(schemaVersion = 1).toByteArray
    intercept[IllegalArgumentException](serializer.fromBinary(emptyOneof, CustodyPoolSerializer.EventManifest))

    val missingRes = CustodyPoolEventPO(
      schemaVersion = 1,
      event = CustodyPoolEventPO.Event.SlotReserved(CustodySlotReservedPO(poolId = poolId.value, reservation = None))
    ).toByteArray
    intercept[IllegalArgumentException](serializer.fromBinary(missingRes, CustodyPoolSerializer.EventManifest))

    val badZone = CustodyPoolEventPO(
      schemaVersion = 1,
      event = CustodyPoolEventPO.Event.PoolInitialized(
        CustodyPoolInitializedPO(poolId = poolId.value, zoneKind = 99, maxBatchSlots = 1L, maxTotalItems = 1L)
      )
    ).toByteArray
    intercept[IllegalArgumentException](serializer.fromBinary(badZone, CustodyPoolSerializer.EventManifest))

    val dupPart = CustodyPoolEventPO(
      schemaVersion = 1,
      event = CustodyPoolEventPO.Event.PoolInitialized(
        CustodyPoolInitializedPO(
          poolId = poolId.value,
          zoneKind = 1,
          maxBatchSlots = 4L,
          maxTotalItems = 10L,
          partitionCaps = Seq(
            CustodyPartitionCapPO("p1", 2L, 5L),
            CustodyPartitionCapPO("p1", 2L, 5L)
          )
        )
      )
    ).toByteArray
    intercept[IllegalArgumentException](serializer.fromBinary(dupPart, CustodyPoolSerializer.EventManifest))

    val badDwell = CustodyPoolEventPO(
      schemaVersion = 1,
      event = CustodyPoolEventPO.Event.DwellAlertEscalated(
        CustodyDwellAlertEscalatedPO(poolId.value, slot2.value, entryId1.value, newLevel = 99, atMillis = 10L)
      )
    ).toByteArray
    intercept[IllegalArgumentException](serializer.fromBinary(badDwell, CustodyPoolSerializer.EventManifest))

    // Escalation event MUST reject DwellAlertLevel.None (code 1) on both decode and encode
    val dwellNoneDecode = CustodyPoolEventPO(
      schemaVersion = 1,
      event = CustodyPoolEventPO.Event.DwellAlertEscalated(
        CustodyDwellAlertEscalatedPO(poolId.value, slot2.value, entryId1.value, newLevel = 1, atMillis = 10L)
      )
    ).toByteArray
    intercept[IllegalArgumentException](serializer.fromBinary(dwellNoneDecode, CustodyPoolSerializer.EventManifest))
    intercept[IllegalArgumentException](
      serializer.toBinary(CustodyDwellAlertEscalated(poolId, slot2, entryId1, DwellAlertLevel.None, 10L))
    )

    val badStateVer = CustodyPoolStatePO(schemaVersion = 99, poolId = poolId.value, poolPhase = 1).toByteArray
    intercept[IllegalArgumentException](serializer.fromBinary(badStateVer, CustodyPoolSerializer.StateManifest))

    val badPhase = CustodyPoolStatePO(schemaVersion = 1, poolId = poolId.value, poolPhase = 99).toByteArray
    intercept[IllegalArgumentException](serializer.fromBinary(badPhase, CustodyPoolSerializer.StateManifest))

    val missingAudit = CustodyPoolStatePO(
      schemaVersion = 1,
      poolId = poolId.value,
      poolPhase = 2,
      zoneKind = 1,
      maxBatchSlots = 2L,
      maxTotalItems = 4L,
      audit = None
    ).toByteArray
    intercept[IllegalArgumentException](serializer.fromBinary(missingAudit, CustodyPoolSerializer.StateManifest))

    val resPo = CustodyReservedSlotPO(
      slotId = slot1.value,
      reservationId = resId1.value,
      partitionId = partA.value,
      processBatchId = pb1.value,
      workOrderId = wo1.value,
      lotId = lot1.value,
      originalLotId = origLot1.value,
      itemCount = 1L,
      amountMinor = 1L,
      reservedAtMillis = 1L,
      leaseExpiresAtMillis = 2L
    )
    val dupReservedSlot = CustodyPoolStatePO(
      schemaVersion = 1,
      poolId = poolId.value,
      poolPhase = 2,
      zoneKind = 3,
      maxBatchSlots = 4L,
      maxTotalItems = 10L,
      partitionCaps = Seq(CustodyPartitionCapPO(partA.value, 4L, 10L)),
      reservedSlots = Seq(resPo, resPo),
      audit = Some(CustodyPoolAuditPO("op", "r", 1L))
    ).toByteArray
    intercept[IllegalArgumentException](serializer.fromBinary(dupReservedSlot, CustodyPoolSerializer.StateManifest))

    val matPo = CustodyMaterialEntryPO(
      slotId = slot1.value,
      entryId = entryId1.value,
      reservationId = resId2.value,
      partitionId = partA.value,
      processBatchId = pb2.value,
      workOrderId = wo1.value,
      lotId = lot1.value,
      originalLotId = origLot1.value,
      custodyKey = key1.value,
      itemCount = 1L,
      amountMinor = 1L,
      storedAtMillis = 1L,
      dwellAlertLevel = 1
    )
    val dupMatSlot = CustodyPoolStatePO(
      schemaVersion = 1,
      poolId = poolId.value,
      poolPhase = 2,
      zoneKind = 3,
      maxBatchSlots = 4L,
      maxTotalItems = 10L,
      partitionCaps = Seq(CustodyPartitionCapPO(partA.value, 4L, 10L)),
      materialEntries = Seq(matPo, matPo),
      audit = Some(CustodyPoolAuditPO("op", "r", 1L))
    ).toByteArray
    intercept[IllegalArgumentException](serializer.fromBinary(dupMatSlot, CustodyPoolSerializer.StateManifest))

    val overlapSlot = CustodyPoolStatePO(
      schemaVersion = 1,
      poolId = poolId.value,
      poolPhase = 2,
      zoneKind = 3,
      maxBatchSlots = 4L,
      maxTotalItems = 10L,
      partitionCaps = Seq(CustodyPartitionCapPO(partA.value, 4L, 10L)),
      reservedSlots = Seq(resPo),
      materialEntries = Seq(matPo),
      audit = Some(CustodyPoolAuditPO("op", "r", 1L))
    ).toByteArray
    intercept[IllegalArgumentException](serializer.fromBinary(overlapSlot, CustodyPoolSerializer.StateManifest))

    val incompleteLock = CustodyPoolStatePO(
      schemaVersion = 1,
      poolId = poolId.value,
      poolPhase = 2,
      zoneKind = 3,
      maxBatchSlots = 4L,
      maxTotalItems = 10L,
      partitionCaps = Seq(CustodyPartitionCapPO(partA.value, 4L, 10L)),
      materialEntries = Seq(matPo.copy(lockedRebatchId = Some(rb1.value), lockedAtMillis = None)),
      audit = Some(CustodyPoolAuditPO("op", "r", 1L))
    ).toByteArray
    intercept[IllegalArgumentException](serializer.fromBinary(incompleteLock, CustodyPoolSerializer.StateManifest))

    val closedNonEmpty = CustodyPoolStatePO(
      schemaVersion = 1,
      poolId = poolId.value,
      poolPhase = 4,
      zoneKind = 3,
      maxBatchSlots = 4L,
      maxTotalItems = 10L,
      partitionCaps = Seq(CustodyPartitionCapPO(partA.value, 4L, 10L)),
      reservedSlots = Seq(resPo),
      audit = Some(CustodyPoolAuditPO("op", "r", 1L))
    ).toByteArray
    intercept[IllegalArgumentException](serializer.fromBinary(closedNonEmpty, CustodyPoolSerializer.StateManifest))

    val uninitWithReserved = CustodyPoolStatePO(
      schemaVersion = 1,
      poolId = poolId.value,
      poolPhase = 1,
      reservedSlots = Seq(resPo)
    ).toByteArray
    intercept[IllegalArgumentException](serializer.fromBinary(uninitWithReserved, CustodyPoolSerializer.StateManifest))

    val uninitWithMaterial = CustodyPoolStatePO(
      schemaVersion = 1,
      poolId = poolId.value,
      poolPhase = 1,
      materialEntries = Seq(matPo)
    ).toByteArray
    intercept[IllegalArgumentException](serializer.fromBinary(uninitWithMaterial, CustodyPoolSerializer.StateManifest))

    val uninitWithCaps = CustodyPoolStatePO(
      schemaVersion = 1,
      poolId = poolId.value,
      poolPhase = 1,
      partitionCaps = Seq(CustodyPartitionCapPO(partA.value, 2L, 4L))
    ).toByteArray
    intercept[IllegalArgumentException](serializer.fromBinary(uninitWithCaps, CustodyPoolSerializer.StateManifest))

    val uninitWithAudit = CustodyPoolStatePO(
      schemaVersion = 1,
      poolId = poolId.value,
      poolPhase = 1,
      audit = Some(CustodyPoolAuditPO("op", "r", 1L))
    ).toByteArray
    intercept[IllegalArgumentException](serializer.fromBinary(uninitWithAudit, CustodyPoolSerializer.StateManifest))

    val baseActivePo = CustodyPoolStatePO(
      schemaVersion = 1,
      poolId = poolId.value,
      poolPhase = 2,
      zoneKind = 3,
      maxBatchSlots = 4L,
      maxTotalItems = 10L,
      partitionCaps = Seq(CustodyPartitionCapPO(partA.value, 4L, 10L)),
      audit = Some(CustodyPoolAuditPO("op", "r", 1L))
    )

    // F-03: dwellFromCode invalid codes (0 & 99) and (lockedRebatchId = None, lockedAtMillis = Some(_))
    val badMatDwellZero = baseActivePo.copy(materialEntries = Seq(matPo.copy(dwellAlertLevel = 0))).toByteArray
    intercept[IllegalArgumentException](serializer.fromBinary(badMatDwellZero, CustodyPoolSerializer.StateManifest))
    val badMatDwellUnknown = baseActivePo.copy(materialEntries = Seq(matPo.copy(dwellAlertLevel = 99))).toByteArray
    intercept[IllegalArgumentException](serializer.fromBinary(badMatDwellUnknown, CustodyPoolSerializer.StateManifest))
    val incompleteLockReversed = baseActivePo
      .copy(materialEntries = Seq(matPo.copy(lockedRebatchId = None, lockedAtMillis = Some(1735200000L))))
      .toByteArray
    intercept[IllegalArgumentException](
      serializer.fromBinary(incompleteLockReversed, CustodyPoolSerializer.StateManifest)
    )

    // P-03: Dwell metadata consistency & fail-closed config/ledger snapshot validation
    val noneWithEscalatedAt = baseActivePo
      .copy(materialEntries = Seq(matPo.copy(dwellAlertLevel = 1, dwellEscalatedAtMillis = Some(1735000999L))))
      .toByteArray
    intercept[IllegalArgumentException](serializer.fromBinary(noneWithEscalatedAt, CustodyPoolSerializer.StateManifest))
    val warnWithoutEscalatedAt = baseActivePo
      .copy(materialEntries = Seq(matPo.copy(dwellAlertLevel = 2, dwellEscalatedAtMillis = None)))
      .toByteArray
    intercept[IllegalArgumentException](
      serializer.fromBinary(warnWithoutEscalatedAt, CustodyPoolSerializer.StateManifest)
    )
    val blankPoolId = baseActivePo.copy(poolId = "   ").toByteArray
    intercept[IllegalArgumentException](serializer.fromBinary(blankPoolId, CustodyPoolSerializer.StateManifest))
    val sharedWithBoundArea = baseActivePo.copy(boundAreaId = Some("area-illegal")).toByteArray
    intercept[IllegalArgumentException](serializer.fromBinary(sharedWithBoundArea, CustodyPoolSerializer.StateManifest))
    val areaOutputWithoutArea = baseActivePo.copy(zoneKind = 1, boundAreaId = None).toByteArray
    intercept[IllegalArgumentException](
      serializer.fromBinary(areaOutputWithoutArea, CustodyPoolSerializer.StateManifest)
    )
    val partExceedsGlobal =
      baseActivePo.copy(partitionCaps = Seq(CustodyPartitionCapPO(partA.value, 5L, 10L))).toByteArray
    intercept[IllegalArgumentException](serializer.fromBinary(partExceedsGlobal, CustodyPoolSerializer.StateManifest))
    val emptyCaps = baseActivePo.copy(partitionCaps = Seq.empty).toByteArray
    intercept[IllegalArgumentException](serializer.fromBinary(emptyCaps, CustodyPoolSerializer.StateManifest))
    val unknownPartOnSlot = baseActivePo.copy(reservedSlots = Seq(resPo.copy(partitionId = "part-unknown"))).toByteArray
    intercept[IllegalArgumentException](serializer.fromBinary(unknownPartOnSlot, CustodyPoolSerializer.StateManifest))
    val negativeSlotItems = baseActivePo.copy(reservedSlots = Seq(resPo.copy(itemCount = 0L))).toByteArray
    intercept[IllegalArgumentException](serializer.fromBinary(negativeSlotItems, CustodyPoolSerializer.StateManifest))
    val negativeSlotAmt = baseActivePo.copy(reservedSlots = Seq(resPo.copy(amountMinor = -1L))).toByteArray
    intercept[IllegalArgumentException](serializer.fromBinary(negativeSlotAmt, CustodyPoolSerializer.StateManifest))
    val dupResAcrossCollections = baseActivePo
      .copy(
        reservedSlots = Seq(resPo.copy(slotId = slot1.value, reservationId = resId1.value)),
        materialEntries = Seq(matPo.copy(slotId = slot2.value, reservationId = resId1.value))
      )
      .toByteArray
    intercept[IllegalArgumentException](
      serializer.fromBinary(dupResAcrossCollections, CustodyPoolSerializer.StateManifest)
    )
    val dupEntryId = baseActivePo
      .copy(
        materialEntries = Seq(
          matPo.copy(
            slotId = slot1.value,
            entryId = entryId1.value,
            reservationId = resId1.value,
            processBatchId = pb1.value
          ),
          matPo.copy(
            slotId = slot2.value,
            entryId = entryId1.value,
            reservationId = resId2.value,
            processBatchId = pb2.value
          )
        )
      )
      .toByteArray
    intercept[IllegalArgumentException](serializer.fromBinary(dupEntryId, CustodyPoolSerializer.StateManifest))
    val dupBatchAcrossCollections = baseActivePo
      .copy(
        reservedSlots = Seq(resPo.copy(slotId = slot1.value, reservationId = resId1.value, processBatchId = pb1.value)),
        materialEntries =
          Seq(matPo.copy(slotId = slot2.value, reservationId = resId2.value, processBatchId = pb1.value))
      )
      .toByteArray
    intercept[IllegalArgumentException](
      serializer.fromBinary(dupBatchAcrossCollections, CustodyPoolSerializer.StateManifest)
    )
    val exceedsGlobalItems = baseActivePo.copy(reservedSlots = Seq(resPo.copy(itemCount = 11L))).toByteArray
    intercept[IllegalArgumentException](serializer.fromBinary(exceedsGlobalItems, CustodyPoolSerializer.StateManifest))
    val exceedsPartitionItems = baseActivePo
      .copy(
        partitionCaps = Seq(CustodyPartitionCapPO(partA.value, 2L, 5L)),
        reservedSlots = Seq(resPo.copy(itemCount = 6L))
      )
      .toByteArray
    intercept[IllegalArgumentException](
      serializer.fromBinary(exceedsPartitionItems, CustodyPoolSerializer.StateManifest)
    )

    // Blank required IDs, audit fields, lock IDs, and inverted reservation lease spans must fail closed
    val uninitBlankPoolId = CustodyPoolStatePO(schemaVersion = 1, poolId = "   ", poolPhase = 1).toByteArray
    intercept[IllegalArgumentException](serializer.fromBinary(uninitBlankPoolId, CustodyPoolSerializer.StateManifest))

    val invalidReservedPayloads: Vector[CustodyReservedSlotPO] = Vector(
      resPo.copy(slotId = "   "),
      resPo.copy(reservationId = ""),
      resPo.copy(partitionId = " \t "),
      resPo.copy(processBatchId = "  "),
      resPo.copy(workOrderId = ""),
      resPo.copy(lotId = "   "),
      resPo.copy(originalLotId = " "),
      resPo.copy(reservedAtMillis = 2000L, leaseExpiresAtMillis = 2000L),
      resPo.copy(reservedAtMillis = 2000L, leaseExpiresAtMillis = 1000L)
    )
    invalidReservedPayloads.foreach { badRes =>
      val snapshotBytes = baseActivePo.copy(reservedSlots = Seq(badRes)).toByteArray
      intercept[IllegalArgumentException](serializer.fromBinary(snapshotBytes, CustodyPoolSerializer.StateManifest))
      val eventBytes = CustodyPoolEventPO(
        schemaVersion = 1,
        event = CustodyPoolEventPO.Event.SlotReserved(CustodySlotReservedPO(poolId.value, Some(badRes)))
      ).toByteArray
      intercept[IllegalArgumentException](serializer.fromBinary(eventBytes, CustodyPoolSerializer.EventManifest))
    }

    val invalidMaterialPayloads: Vector[CustodyMaterialEntryPO] = Vector(
      matPo.copy(slotId = "   "),
      matPo.copy(entryId = ""),
      matPo.copy(reservationId = "  "),
      matPo.copy(partitionId = " "),
      matPo.copy(processBatchId = ""),
      matPo.copy(workOrderId = "   "),
      matPo.copy(lotId = "\t"),
      matPo.copy(originalLotId = ""),
      matPo.copy(custodyKey = "   "),
      matPo.copy(lockedRebatchId = Some("   "), lockedAtMillis = Some(1735200000L))
    )
    invalidMaterialPayloads.foreach { badMat =>
      val snapshotBytes = baseActivePo.copy(materialEntries = Seq(badMat)).toByteArray
      intercept[IllegalArgumentException](serializer.fromBinary(snapshotBytes, CustodyPoolSerializer.StateManifest))
    }

    val invalidAudits: Vector[CustodyPoolAuditPO] = Vector(
      CustodyPoolAuditPO("   ", "valid-reason", 1L),
      CustodyPoolAuditPO("valid-op", "  ", 1L)
    )
    invalidAudits.foreach { badAudit =>
      val snapshotBytes = baseActivePo.copy(audit = Some(badAudit)).toByteArray
      intercept[IllegalArgumentException](serializer.fromBinary(snapshotBytes, CustodyPoolSerializer.StateManifest))
    }

    // Additional config, partition-cap, and overflow snapshot guards
    val invalidConfigSnapshots: Vector[CustodyPoolStatePO] = Vector(
      baseActivePo.copy(zoneKind = 1, boundAreaId = Some("   ")),
      baseActivePo.copy(maxBatchSlots = 0L),
      baseActivePo.copy(
        maxBatchSlots = 5L,
        maxTotalItems = 4L,
        partitionCaps = Seq(CustodyPartitionCapPO(partA.value, 2L, 4L))
      ),
      baseActivePo.copy(partitionCaps = Seq(CustodyPartitionCapPO("   ", 2L, 4L))),
      baseActivePo.copy(partitionCaps = Seq(CustodyPartitionCapPO(partA.value, 0L, 4L))),
      baseActivePo.copy(partitionCaps = Seq(CustodyPartitionCapPO(partA.value, 3L, 2L))),
      baseActivePo.copy(partitionCaps = Seq(CustodyPartitionCapPO(partA.value, 2L, 11L))),
      baseActivePo.copy(
        maxBatchSlots = 4L,
        maxTotalItems = Long.MaxValue,
        partitionCaps = Seq(CustodyPartitionCapPO(partA.value, 4L, Long.MaxValue)),
        reservedSlots = Seq(
          resPo.copy(
            slotId = slot1.value,
            reservationId = resId1.value,
            processBatchId = pb1.value,
            itemCount = Long.MaxValue
          ),
          resPo.copy(slotId = slot2.value, reservationId = resId2.value, processBatchId = pb2.value, itemCount = 1L)
        )
      ),
      baseActivePo.copy(
        reservedSlots = Seq(
          resPo.copy(
            slotId = slot1.value,
            reservationId = resId1.value,
            processBatchId = pb1.value,
            amountMinor = Long.MaxValue
          ),
          resPo.copy(slotId = slot2.value, reservationId = resId2.value, processBatchId = pb2.value, amountMinor = 1L)
        )
      ),
      baseActivePo.copy(
        maxBatchSlots = 1L,
        maxTotalItems = 10L,
        partitionCaps = Seq(
          CustodyPartitionCapPO(partA.value, 1L, 10L),
          CustodyPartitionCapPO(partB.value, 1L, 10L)
        ),
        reservedSlots = Seq(
          resPo.copy(
            slotId = slot1.value,
            reservationId = resId1.value,
            partitionId = partA.value,
            processBatchId = pb1.value
          )
        ),
        materialEntries = Seq(
          matPo.copy(
            slotId = slot2.value,
            entryId = entryId1.value,
            reservationId = resId2.value,
            partitionId = partB.value,
            processBatchId = pb2.value
          )
        )
      ),
      baseActivePo.copy(
        maxBatchSlots = 4L,
        maxTotalItems = 10L,
        partitionCaps = Seq(CustodyPartitionCapPO(partA.value, 1L, 10L)),
        reservedSlots = Seq(
          resPo.copy(slotId = slot1.value, reservationId = resId1.value, processBatchId = pb1.value),
          resPo.copy(slotId = slot2.value, reservationId = resId2.value, processBatchId = pb2.value)
        )
      )
    )
    invalidConfigSnapshots.foreach { badSnap =>
      intercept[IllegalArgumentException](
        serializer.fromBinary(badSnap.toByteArray, CustodyPoolSerializer.StateManifest)
      )
    }

    // Valid exact-boundary snapshots: min caps (1, 1) with itemCount=1, amountMinor=0, and exact Long.MaxValue sums
    val exactMinSnap = baseActivePo.copy(
      maxBatchSlots = 1L,
      maxTotalItems = 1L,
      partitionCaps = Seq(CustodyPartitionCapPO(partA.value, 1L, 1L)),
      reservedSlots = Seq(resPo.copy(itemCount = 1L, amountMinor = 0L))
    )
    val decodedMin = serializer.fromBinary(exactMinSnap.toByteArray, CustodyPoolSerializer.StateManifest) match {
      case st: CustodyPoolState.Active => st
      case other => fail(s"Expected Active snapshot, got: $other")
    }
    assert(decodedMin.occupiedSlots == 0L && decodedMin.reservedSlots == 1L)
    assert(decodedMin.reservedItems == 1L && decodedMin.reservedAmountMinor == 0L)

    val exactMaxSumSnap = baseActivePo.copy(
      maxBatchSlots = 2L,
      maxTotalItems = Long.MaxValue,
      partitionCaps = Seq(CustodyPartitionCapPO(partA.value, 2L, Long.MaxValue)),
      reservedSlots = Seq(resPo.copy(itemCount = Long.MaxValue, amountMinor = Long.MaxValue))
    )
    val decodedMax = serializer.fromBinary(exactMaxSumSnap.toByteArray, CustodyPoolSerializer.StateManifest) match {
      case st: CustodyPoolState.Active => st
      case other => fail(s"Expected Active snapshot, got: $other")
    }
    assert(decodedMax.reservedItems == Long.MaxValue && decodedMax.reservedAmountMinor == Long.MaxValue)
  }
}

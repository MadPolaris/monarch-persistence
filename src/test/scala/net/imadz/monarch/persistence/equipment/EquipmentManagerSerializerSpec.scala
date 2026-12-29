package net.imadz.monarch.persistence.equipment

import akka.actor.testkit.typed.scaladsl.{ActorTestKit, ScalaTestWithActorTestKit}
import akka.serialization.{SerializationExtension, Serializers}
import com.typesafe.config.ConfigFactory
import net.imadz.monarch.domain._
import net.imadz.monarch.persistence.equipment.proto._
import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpecLike

import java.time.Instant

class EquipmentManagerSerializerSpec
    extends ScalaTestWithActorTestKit(
      ConfigFactory
        .parseString("akka.actor.allow-java-serialization = off")
        .withFallback(ConfigFactory.parseResources("equipment-reference.conf"))
    )
    with AnyWordSpecLike
    with Matchers {

  private val areaId   = AreaId("area-ser-1")
  private val eqId     = EquipmentId("eq-ser-1")
  private val wo1      = WorkOrderId("wo-ser-1")
  private val wo2      = WorkOrderId("wo-ser-2")
  private val lot1     = LotId("lot-ser-1")
  private val lot2     = LotId("lot-ser-2")
  private val origLot1 = OriginalLotId("orig-ser-1")
  private val pb1      = ProcessBatchId("pb-ser-1")
  private val pb2      = ProcessBatchId("pb-ser-2")
  private val eab1     = EquipmentAreaBatchId("eab-ser-1")
  private val now      = Instant.parse("2026-12-23T08:00:00Z")

  private val (signer, _) = JcaAsymmetricProof.generateEcdsaP256("cp-ser", "k1").toOption.get

  private def serializer: EquipmentManagerSerializer =
    SerializationExtension(testKit.system).serializerByIdentity(EquipmentManagerSerializer.Identifier) match {
      case s: EquipmentManagerSerializer => s
      case other                         => fail(s"Expected EquipmentManagerSerializer, got $other")
    }

  private def roundTrip(obj: AnyRef, expectedManifest: String): AnyRef = {
    val ser = SerializationExtension(testKit.system).findSerializerFor(obj)
    ser.identifier shouldBe EquipmentManagerSerializer.Identifier
    Serializers.manifestFor(ser, obj) shouldBe expectedManifest
    val bytes = ser.toBinary(obj)
    serializer.fromBinary(bytes, expectedManifest)
  }

  "EquipmentManagerSerializer (P4 protobuf, migrated ResourceProtoSpec invariants)" should {
    "validate serialization bindings fail-closed" in {
      EquipmentManagerSerialization.validate(testKit.system) shouldBe Right(())

      val brokenConfig = ConfigFactory
        .parseString(
          """akka.actor.serialization-bindings {
            |  "net.imadz.monarch.persistence.equipment.EquipmentManagerEvent" = none
            |}""".stripMargin
        )
        .withFallback(ConfigFactory.load())
      val brokenKit = ActorTestKit("EquipmentManagerSerializerBrokenSpec", brokenConfig)
      try {
        EquipmentManagerSerialization.validate(brokenKit.system) shouldBe Left(
          RejectCode(
            RejectDisposition.Harmless,
            s"${EquipmentManagerRejectCodes.SerializationBindingMissing}:EquipmentManagerEvent:unbound"
          )
        )
      } finally {
        brokenKit.shutdownTestKit()
      }

      val wrongSerConfig = ConfigFactory
        .parseString(
          """akka.actor.serialization-bindings {
            |  "net.imadz.monarch.persistence.equipment.EquipmentManagerState" = jackson-json
            |}""".stripMargin
        )
        .withFallback(ConfigFactory.load())
      val wrongSerKit = ActorTestKit("EquipmentManagerSerializerWrongSpec", wrongSerConfig)
      try {
        EquipmentManagerSerialization.validate(wrongSerKit.system) shouldBe Left(
          RejectCode(
            RejectDisposition.Harmless,
            s"${EquipmentManagerRejectCodes.SerializationBindingMissing}:EquipmentManagerState:akka.serialization.jackson.JacksonJsonSerializer"
          )
        )
      } finally {
        wrongSerKit.shutdownTestKit()
      }
    }

    "round-trip all 9 P0 EquipmentManagerEvent variants and EquipmentManagerState snapshot" in {
      val genAreaCmd = ControlPlaneLedger()
        .initiateRotation(RotationScope.AreaScope(areaId), Set(areaId), signer, now, proofExpiresAt = Some(now.plusSeconds(60)))
        .toOption
        .get
        .command
      val genSysCmd = ControlPlaneLedger()
        .initiateRotation(RotationScope.SystemScope, Set(areaId), signer, now, jumpTo = Some(3L))
        .toOption
        .get
        .command
      val genWoCmd = ControlPlaneLedger()
        .initiateRotation(RotationScope.WorkOrderScope(wo1), Set(areaId), signer, now, jumpTo = Some(4L))
        .toOption
        .get
        .command
      val genLotCmd = ControlPlaneLedger()
        .initiateRotation(RotationScope.LotScope(wo1, lot1), Set(areaId), signer, now, jumpTo = Some(5L))
        .toOption
        .get
        .command
      val queuedEntry = ManagerQueuedEntry(
        processBatchId = pb1,
        workOrderId = wo1,
        lotId = lot1,
        originalLotId = origLot1,
        itemCount = 25L,
        amountMinor = 2500L,
        byteSize = 4096L,
        groupKey = GroupKey("grp-alpha"),
        registeredAtMillis = 1000L,
        priorityTier = 7L,
        deadlineMillis = Some(999999L)
      )
      val lowerBoundEntry = queuedEntry.copy(
        processBatchId = pb2,
        itemCount = 1L,
        byteSize = 1L,
        registeredAtMillis = 0L,
        priorityTier = 0L,
        deadlineMillis = Some(0L)
      )
      val pb3 = ProcessBatchId("pb-ser-3")
      val noDeadlineEntry = queuedEntry.copy(
        processBatchId = pb3,
        priorityTier = 0L,
        deadlineMillis = None
      )
      val events: Vector[EquipmentManagerEvent] = Vector(
        EquipmentManagerEvent.AreaBatchRegistered(queuedEntry),
        EquipmentManagerEvent.AreaBatchRegistered(lowerBoundEntry),
        EquipmentManagerEvent.AreaBatchRegistered(noDeadlineEntry),
        EquipmentManagerEvent.AreaBatchUnregistered(pb1, 25L, 4096L, 1100L),
        EquipmentManagerEvent.AreaGroupingLoaded(
          equipmentAreaBatchId = eab1,
          processBatchIds = Vector(pb1, pb2),
          workOrderIds = Vector(wo1, wo2),
          lotIds = Vector(lot1, lot2),
          groupKey = GroupKey("grp-alpha"),
          totalItems = 50L,
          totalBytes = 8192L,
          assignedEquipmentId = Some(eqId),
          atMillis = 1200L
        ),
        EquipmentManagerEvent.AreaBatchPulled(eab1, pb1, wo1, lot1, 25L, 4096L, Some(eqId), 1300L),
        EquipmentManagerEvent.AreaPrepareFailedAccounted(
          eab1,
          CoreRejectCodes.retryable("UNIT_BUSY"),
          PrepareFailureAction.RedispatchInArea(1, 2),
          1400L
        ),
        EquipmentManagerEvent.AreaPrepareFailedAccounted(
          eab1,
          CoreRejectCodes.harmless("BAD_PARAM"),
          PrepareFailureAction.ReleaseAndReturnSameStep(25L, 4096L, Vector(pb1, pb2)),
          1500L
        ),
        EquipmentManagerEvent.AreaPrepareFailedAccounted(
          eab1,
          CoreRejectCodes.dangerousKeepAlive("UNCERTAIN_PREP"),
          PrepareFailureAction.HoldForVerification(eab1, 25L, 4096L),
          1600L
        ),
        EquipmentManagerEvent.AreaCapacityReleased(eab1, 25L, 4096L, reconciledUnstarted = true, 1700L),
        EquipmentManagerEvent.AreaGenerationSynced(genAreaCmd, Vector(eqId), 1800L),
        EquipmentManagerEvent.AreaGenerationSynced(genSysCmd, Vector(eqId), 1801L),
        EquipmentManagerEvent.AreaGenerationSynced(genWoCmd, Vector(eqId), 1802L),
        EquipmentManagerEvent.AreaGenerationSynced(genLotCmd, Vector(eqId), 1803L),
        EquipmentManagerEvent.AreaMaintenanceDrainStarted("op-maint-7", "planned-patch-window-42", 1900L),
        EquipmentManagerEvent.AreaMaintenanceResumed("op-maint-9", "patch-verified-complete", 1950L)
      )

      events.foreach { ev =>
        roundTrip(ev, EquipmentManagerSerializer.EventManifest) shouldBe ev
      }

      val eab2 = EquipmentAreaBatchId("eab-ser-2")
      val pbQueuedDistinct = ProcessBatchId("pb-ser-queued-distinct")
      val state = EquipmentManagerState(
        areaId = areaId,
        usedItems = 75L,
        usedBytes = 12288L,
        queued = Vector(queuedEntry.copy(processBatchId = pbQueuedDistinct)),
        inFlight = Map(
          eab2 -> ManagerInFlightEntry(
            equipmentAreaBatchId = eab2,
            processBatchIds = Vector(pb1),
            itemCount = 25L,
            byteSize = 4096L,
            redispatchAttempts = 0,
            heldForVerification = false,
            heldSinceMillis = None,
            assignedEquipmentId = Some(eqId)
          ),
          eab1 -> ManagerInFlightEntry(
            equipmentAreaBatchId = eab1,
            processBatchIds = Vector(pb2),
            itemCount = 25L,
            byteSize = 4096L,
            redispatchAttempts = 1,
            heldForVerification = true,
            heldSinceMillis = Some(1600L),
            assignedEquipmentId = Some(eqId)
          )
        ),
        authoritative = AuthoritativeGenerations(
          system = 3L,
          workOrders = Map(wo1 -> 4L),
          lots = Map(lot1 -> 5L),
          areas = Map(areaId -> 2L)
        ),
        cachedGenProofs = Map(
          genLotCmd.scope -> genLotCmd,
          genAreaCmd.scope -> genAreaCmd,
          genSysCmd.scope -> genSysCmd,
          genWoCmd.scope -> genWoCmd
        ),
        pendingFanoutHosts = Set(eqId),
        activeFanoutGeneration = Some(5L),
        activeFanoutScope = Some(RotationScope.LotScope(wo1, lot1)),
        batchSequence = 7L,
        maintenanceMode = AreaMaintenanceMode.Draining,
        maintenanceOperatorId = Some("op-maint-7"),
        maintenanceReason = Some("planned-patch-window-42"),
        maintenanceUpdatedAtMillis = Some(1900L)
      )
      roundTrip(state, EquipmentManagerSerializer.StateManifest) shouldBe state

      val lowerBoundState = EquipmentManagerState(
        areaId = areaId,
        usedItems = 1L,
        usedBytes = 1L,
        queued = Vector(lowerBoundEntry)
      )
      roundTrip(lowerBoundState, EquipmentManagerSerializer.StateManifest) shouldBe lowerBoundState
    }

    "reject unknown manifests, unknown schema versions, empty oneofs, duplicate in-flight IDs, and malformed enum codes fail-closed" in {
      val ser = serializer
      intercept[IllegalArgumentException](ser.fromBinary(Array.emptyByteArray, "UNKNOWN_MANIFEST")).getMessage shouldBe
        "Unknown equipment manager manifest: UNKNOWN_MANIFEST"
      intercept[IllegalArgumentException](
        ser.fromBinary(EquipmentManagerEventPO(schemaVersion = 2).toByteArray, EquipmentManagerSerializer.EventManifest)
      ).getMessage shouldBe "Unsupported equipment manager schema version: 2"
      intercept[IllegalArgumentException](
        ser.fromBinary(EquipmentManagerEventPO(schemaVersion = 1).toByteArray, EquipmentManagerSerializer.EventManifest)
      ).getMessage shouldBe "equipment manager event with empty oneof"
      intercept[IllegalArgumentException](
        ser.fromBinary(EquipmentManagerStatePO(schemaVersion = 9).toByteArray, EquipmentManagerSerializer.StateManifest)
      ).getMessage shouldBe "Unsupported equipment manager schema version: 9"

      val dupAlloc = ManagerInFlightAllocationPO(equipmentAreaBatchId = "eab-dup", itemCount = 5L, byteSize = 100L)
      val dupState = EquipmentManagerStatePO(schemaVersion = 1, areaId = areaId.value, inFlight = Vector(dupAlloc, dupAlloc))
      intercept[IllegalArgumentException](
        ser.fromBinary(dupState.toByteArray, EquipmentManagerSerializer.StateManifest)
      ).getMessage shouldBe "duplicate equipment_area_batch_id in manager snapshot"

      val badMaintState = EquipmentManagerStatePO(schemaVersion = 1, areaId = areaId.value, maintenanceMode = 99)
      intercept[IllegalArgumentException](
        ser.fromBinary(badMaintState.toByteArray, EquipmentManagerSerializer.StateManifest)
      ).getMessage shouldBe "Unknown equipment manager maintenance_mode: 99"

      val badActionEvent = EquipmentManagerEventPO(
        schemaVersion = 1,
        event = EquipmentManagerEventPO.Event.PrepareFailedAccounted(
          AreaPrepareFailedAccountedPO(
            equipmentAreaBatchId = "eab-1",
            code = Some(ManagerRejectCodePO(2, "ERR")),
            actionKind = 99
          )
        )
      )
      intercept[IllegalArgumentException](
        ser.fromBinary(badActionEvent.toByteArray, EquipmentManagerSerializer.EventManifest)
      ).getMessage shouldBe "Unknown prepare failure action_kind: 99"

      val badDispEvent = EquipmentManagerEventPO(
        schemaVersion = 1,
        event = EquipmentManagerEventPO.Event.PrepareFailedAccounted(
          AreaPrepareFailedAccountedPO(
            equipmentAreaBatchId = "eab-1",
            code = Some(ManagerRejectCodePO(99, "ERR")),
            actionKind = 2
          )
        )
      )
      intercept[IllegalArgumentException](
        ser.fromBinary(badDispEvent.toByteArray, EquipmentManagerSerializer.EventManifest)
      ).getMessage shouldBe "Unknown reject disposition: 99"

      val badScopeEvent = EquipmentManagerEventPO(
        schemaVersion = 1,
        event = EquipmentManagerEventPO.Event.GenerationSynced(
          AreaGenerationSyncedPO(
            command = Some(
              ManagerGenUpdateCommandPO(
                scope = Some(ManagerRotationScopePO(kind = 77)),
                newGeneration = 2L,
                proof = Some(ManagerIssuerProofPO("i", "k", "ECDSA", "sig")),
                issuedAtMillis = 100L
              )
            )
          )
        )
      )
      intercept[IllegalArgumentException](
        ser.fromBinary(badScopeEvent.toByteArray, EquipmentManagerSerializer.EventManifest)
      ).getMessage shouldBe "Unknown rotation scope kind: 77"

      val missingRegEvent = EquipmentManagerEventPO(
        schemaVersion = 1,
        event = EquipmentManagerEventPO.Event.BatchRegistered(AreaBatchRegisteredPO(registration = None))
      )
      intercept[IllegalArgumentException](
        ser.fromBinary(missingRegEvent.toByteArray, EquipmentManagerSerializer.EventManifest)
      ).getMessage shouldBe "Missing required protobuf field: registration"

      val validQueuedPo = ManagerQueuedRegistrationPO(
        processBatchId = pb1.value,
        workOrderId = wo1.value,
        lotId = lot1.value,
        originalLotId = origLot1.value,
        itemCount = 1L,
        amountMinor = 10L,
        byteSize = 64L,
        groupKey = "g",
        registeredAtMillis = 100L,
        priorityTier = 0L,
        deadlineMillis = Some(0L)
      )

      val badQueuedCases: Vector[(ManagerQueuedRegistrationPO, String)] = Vector(
        validQueuedPo.copy(processBatchId = "") -> "process_batch_id must be non-blank",
        validQueuedPo.copy(processBatchId = "   ") -> "process_batch_id must be non-blank",
        validQueuedPo.copy(itemCount = 0L) -> "item_count must be > 0, got: 0",
        validQueuedPo.copy(itemCount = -2L) -> "item_count must be > 0, got: -2",
        validQueuedPo.copy(byteSize = 0L) -> "byte_size must be > 0, got: 0",
        validQueuedPo.copy(byteSize = -5L) -> "byte_size must be > 0, got: -5",
        validQueuedPo.copy(registeredAtMillis = -1L) -> "registered_at_millis must be >= 0, got: -1",
        validQueuedPo.copy(priorityTier = -1L) -> "priority_tier must be >= 0, got: -1",
        validQueuedPo.copy(deadlineMillis = Some(-1L)) -> "deadline_millis must be >= 0, got: -1"
      )
      badQueuedCases.foreach { case (badQueued, expectedMsg) =>
        val badEvent = EquipmentManagerEventPO(
          schemaVersion = 1,
          event = EquipmentManagerEventPO.Event.BatchRegistered(AreaBatchRegisteredPO(registration = Some(badQueued)))
        )
        intercept[IllegalArgumentException](
          ser.fromBinary(badEvent.toByteArray, EquipmentManagerSerializer.EventManifest)
        ).getMessage shouldBe expectedMsg

        val badSnap = EquipmentManagerStatePO(
          schemaVersion = 1,
          areaId = areaId.value,
          queued = Vector(badQueued)
        )
        intercept[IllegalArgumentException](
          ser.fromBinary(badSnap.toByteArray, EquipmentManagerSerializer.StateManifest)
        ).getMessage shouldBe expectedMsg
      }

      val dupQueuedState = EquipmentManagerStatePO(
        schemaVersion = 1,
        areaId = areaId.value,
        queued = Vector(validQueuedPo, validQueuedPo.copy(itemCount = 2L))
      )
      intercept[IllegalArgumentException](
        ser.fromBinary(dupQueuedState.toByteArray, EquipmentManagerSerializer.StateManifest)
      ).getMessage shouldBe "duplicate process_batch_id in manager snapshot queued"

      val overlapState = EquipmentManagerStatePO(
        schemaVersion = 1,
        areaId = areaId.value,
        queued = Vector(validQueuedPo),
        inFlight = Vector(
          ManagerInFlightAllocationPO(
            equipmentAreaBatchId = eab1.value,
            processBatchIds = Vector(pb1.value),
            itemCount = 1L,
            byteSize = 64L
          )
        )
      )
      intercept[IllegalArgumentException](
        ser.fromBinary(overlapState.toByteArray, EquipmentManagerSerializer.StateManifest)
      ).getMessage shouldBe s"duplicate process_batch_id across queued and in_flight in manager snapshot: ${pb1.value}"

      intercept[IllegalArgumentException](ser.manifest("not-manager-type")).getMessage shouldBe
        "Unsupported equipment manager type: java.lang.String"
      intercept[IllegalArgumentException](ser.toBinary("not-manager-type")).getMessage shouldBe
        "Unsupported equipment manager type: java.lang.String"
    }
  }
}

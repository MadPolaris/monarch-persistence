package net.imadz.monarch.persistence.equipment

import akka.actor.testkit.typed.scaladsl.ScalaTestWithActorTestKit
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
    }

    "round-trip all 7 P0 EquipmentManagerEvent variants and EquipmentManagerState snapshot" in {
      val genCmd = ControlPlaneLedger()
        .initiateRotation(RotationScope.AreaScope(areaId), Set(areaId), signer, now, proofExpiresAt = Some(now.plusSeconds(60)))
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
        registeredAtMillis = 1000L
      )
      val events: Vector[EquipmentManagerEvent] = Vector(
        EquipmentManagerEvent.AreaBatchRegistered(queuedEntry),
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
          PrepareFailureAction.RedispatchInArea(1, 0),
          1400L
        ),
        EquipmentManagerEvent.AreaPrepareFailedAccounted(
          eab1,
          CoreRejectCodes.harmless("BAD_PARAM"),
          PrepareFailureAction.ReleaseAndReturnSameStep(25L, 4096L, Vector.empty),
          1500L
        ),
        EquipmentManagerEvent.AreaPrepareFailedAccounted(
          eab1,
          CoreRejectCodes.dangerousKeepAlive("UNCERTAIN_PREP"),
          PrepareFailureAction.HoldForVerification(eab1, 25L, 4096L),
          1600L
        ),
        EquipmentManagerEvent.AreaCapacityReleased(eab1, 25L, 4096L, reconciledUnstarted = true, 1700L),
        EquipmentManagerEvent.AreaGenerationSynced(genCmd, Vector(eqId), 1800L)
      )

      events.foreach { ev =>
        roundTrip(ev, EquipmentManagerSerializer.EventManifest) shouldBe ev
      }

      val state = EquipmentManagerState(
        areaId = areaId,
        usedItems = 50L,
        usedBytes = 8192L,
        queued = Vector(queuedEntry),
        inFlight = Map(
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
          system = 2L,
          workOrders = Map(wo1 -> 3L),
          lots = Map(lot1 -> 4L),
          areas = Map(areaId -> 5L)
        ),
        cachedGenProofs = Map(genCmd.scope -> genCmd),
        pendingFanoutHosts = Set(eqId),
        activeFanoutGeneration = Some(2L),
        activeFanoutScope = Some(RotationScope.AreaScope(areaId)),
        batchSequence = 7L
      )
      roundTrip(state, EquipmentManagerSerializer.StateManifest) shouldBe state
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

      intercept[IllegalArgumentException](ser.manifest("not-manager-type")).getMessage shouldBe
        "Unsupported equipment manager type: java.lang.String"
      intercept[IllegalArgumentException](ser.toBinary("not-manager-type")).getMessage shouldBe
        "Unsupported equipment manager type: java.lang.String"
    }
  }
}

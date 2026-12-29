package net.imadz.monarch.persistence.equipment

import akka.actor.testkit.typed.scaladsl.ActorTestKit
import akka.serialization.SerializationExtension
import com.typesafe.config.ConfigFactory
import net.imadz.monarch.domain._
import net.imadz.monarch.persistence.custody.{CustodyLocationRef, CustodyReservationId}
import net.imadz.monarch.persistence.equipment.EquipmentHostEvent._
import net.imadz.monarch.persistence.equipment.proto.{
  EquipmentHostEventPO,
  EquipmentHostStatePO,
  HostActiveTaskPO,
  HostAuthoritativeGenerationUpdatedPO,
  HostMaterialDepartedPO,
  HostPrepareRequestedPO,
  HostRotationScopePO,
  HostTokenGenerationsPO,
  HostEncodedPayloadPO
}
import org.scalatest.BeforeAndAfterAll
import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpec

import java.nio.charset.StandardCharsets.UTF_8

class EquipmentHostSerializerSpec extends AnyWordSpec with Matchers with BeforeAndAfterAll {

  private val testKit = ActorTestKit("EquipmentHostSerializerSpec")

  override protected def afterAll(): Unit = {
    testKit.shutdownTestKit()
    super.afterAll()
  }

  private val eqId    = EquipmentId("eq-host-1")
  private val areaId  = AreaId("area-host-1")
  private val eabId   = EquipmentAreaBatchId("eab-1")
  private val woId    = WorkOrderId("wo-1")
  private val lotId   = LotId("lot-1")
  private val pbId    = ProcessBatchId("pb-1")
  private val nodeId  = NodeId("node-1")
  private val fbId    = FeedbackId("fb-eq-host-1-eab-1-e1-term")
  private val payload = EncodedPayload.fromBytes("unit.input.codec", 1, "payload-data".getBytes(UTF_8))
  private val rawFb   = EncodedPayload.fromBytes("unit.feedback.codec", 2, "raw-result".getBytes(UTF_8))
  private val gens    = TokenGenerations(system = 2L, workOrder = 3L, lot = 4L, area = 5L)

  private val outboxEntry = HostFeedbackEnvelope(
    feedbackId = fbId,
    equipmentId = eqId,
    areaId = areaId,
    equipmentAreaBatchId = eabId,
    processBatchId = pbId,
    workOrderId = woId,
    lotId = lotId,
    nodeId = nodeId,
    taskRunEpoch = 1L,
    completionKind = HostCompletionKind.TerminalReport,
    rawFeedback = Some(rawFb),
    uncertainReason = None,
    completedAtMillis = 2000L
  )

  "EquipmentHostSerializer and EquipmentHostSerialization" should {

    "bind identifier 77102180 with frozen manifests EHE1/EHS1 and validate startup wiring fail-closed" in {
      EquipmentHostSerialization.validate(testKit.system) shouldBe Right(())

      val serialization = SerializationExtension(testKit.system)
      val eventSer      = serialization.serializerFor(classOf[EquipmentHostEvent])
      val stateSer      = serialization.serializerFor(classOf[EquipmentHostState])
      eventSer.identifier shouldBe 77102180
      stateSer.identifier shouldBe 77102180

      val brokenConfig = ConfigFactory.parseString(
        """akka.actor.serialization-bindings {
          |  "net.imadz.monarch.persistence.equipment.EquipmentHostEvent" = none
          |}""".stripMargin
      ).withFallback(ConfigFactory.load())
      val brokenKit = ActorTestKit("EquipmentHostSerializerBrokenSpec", brokenConfig)
      try {
        val result = EquipmentHostSerialization.validate(brokenKit.system)
        result shouldBe Left(
          RejectCode(
            RejectDisposition.Harmless,
            s"${EquipmentHostRejectCodes.SerializationBindingMissing}:EquipmentHostEvent:unbound"
          )
        )
      } finally {
        brokenKit.shutdownTestKit()
      }

      val wrongSerConfig = ConfigFactory.parseString(
        """akka.actor.serialization-bindings {
          |  "net.imadz.monarch.persistence.equipment.EquipmentHostEvent" = jackson-json
          |}""".stripMargin
      ).withFallback(ConfigFactory.load())
      val wrongSerKit = ActorTestKit("EquipmentHostSerializerWrongSpec", wrongSerConfig)
      try {
        val result = EquipmentHostSerialization.validate(wrongSerKit.system)
        result shouldBe Left(
          RejectCode(
            RejectDisposition.Harmless,
            s"${EquipmentHostRejectCodes.SerializationBindingMissing}:EquipmentHostEvent:akka.serialization.jackson.JacksonJsonSerializer"
          )
        )
      } finally {
        wrongSerKit.shutdownTestKit()
      }
    }

    "round-trip every EquipmentHostEvent variant with exact structural equality" in {
      val serialization = SerializationExtension(testKit.system)
      val serializer = serialization.serializerByIdentity(EquipmentHostSerializer.Identifier) match {
        case s: akka.serialization.SerializerWithStringManifest => s
        case other                                              => fail(s"Expected SerializerWithStringManifest, got $other")
      }

      val allEvents: Vector[EquipmentHostEvent] = Vector(
        HostAuthoritativeGenerationUpdated(RotationScope.SystemScope, 2L, 100L),
        HostAuthoritativeGenerationUpdated(RotationScope.WorkOrderScope(woId), 3L, 101L),
        HostAuthoritativeGenerationUpdated(RotationScope.LotScope(woId, lotId), 4L, 102L),
        HostAuthoritativeGenerationUpdated(RotationScope.AreaScope(areaId), 5L, 103L),
        PrepareRequested(eqId, areaId, eabId, woId, lotId, pbId, nodeId, 1L, 1L, gens, payload, 110L, Some(42L)),
        PrepareRequested(eqId, areaId, eabId, woId, lotId, pbId, nodeId, 1L, 1L, gens, payload, 111L, Some(1L)),
        PrepareRequested(eqId, areaId, eabId, woId, lotId, pbId, nodeId, 1L, 1L, gens, payload, 112L, None),
        PrepareSucceeded(eabId, 1L, 1L, 120L),
        PrepareRejected(
          eabId,
          1L,
          1L,
          CoreRejectCodes.retryable("CONN_BUSY"),
          PrepareFailureDisposition.RetrySameStep,
          121L
        ),
        PrepareRejected(
          eabId,
          1L,
          1L,
          CoreRejectCodes.harmless("BAD_PARAM"),
          PrepareFailureDisposition.ConfigFixRequired,
          122L
        ),
        PrepareRejected(
          eabId,
          1L,
          1L,
          CoreRejectCodes.dangerousKeepAlive("HALF_OPEN"),
          PrepareFailureDisposition.HoldForVerification,
          123L
        ),
        StartRequested(eabId, 1L, 2L, 130L),
        Started(eabId, 1L, 2L, Some(ExternalTicketRef("ext-ticket-77")), 135L),
        Started(eabId, 1L, 2L, None, 136L),
        StartFailed(
          eabId,
          1L,
          2L,
          CoreRejectCodes.dangerousKeepAlive("START_ERR"),
          outboxEntry.copy(
            completionKind = HostCompletionKind.UncertainFault,
            rawFeedback = None,
            uncertainReason = Some("START_ERR")
          ),
          137L
        ),
        PauseRequested(eabId, 1L, 3L, 140L),
        Paused(eabId, 1L, 3L, 145L),
        PauseFailed(eabId, 1L, 3L, CoreRejectCodes.retryable("PAUSE_BUSY"), enterVerification = false, 146L),
        ResumeRequested(eabId, 1L, 4L, 150L),
        Resumed(eabId, 1L, 4L, 155L),
        ResumeFailed(eabId, 1L, 4L, CoreRejectCodes.dangerousKeepAlive("RESUME_ERR"), enterVerification = true, 156L),
        GracefulStopRequested(eabId, 1L, 5L, 160L),
        GracefulStopFailed(eabId, 1L, 5L, CoreRejectCodes.dangerousKeepAlive("GSTOP_ERR"), enterVerification = true, 161L),
        AbortRequested(eabId, 1L, 6L, 165L),
        AbortFailed(eabId, 1L, 6L, CoreRejectCodes.dangerousKeepAlive("ABORT_STUCK"), 166L),
        TransitionTimedOutRecorded(
          eqId,
          areaId,
          eabId,
          1L,
          7L,
          EquipmentState.Preparing,
          s"${EquipmentHostRejectCodes.TransitionTimedOut}:Preparing",
          167L
        ),
        VerificationResolved(
          eqId,
          areaId,
          eabId,
          1L,
          8L,
          VerificationResolution.ConfirmedNotStarted,
          "op-1",
          "verified-clean",
          168L
        ),
        VerificationResolved(
          eqId,
          areaId,
          eabId,
          1L,
          9L,
          VerificationResolution.ConfirmedStoppedAwaitingUnload,
          "op-2",
          "verified-stopped",
          169L,
          Some(
            outboxEntry.copy(
              completionKind = HostCompletionKind.UncertainFault,
              rawFeedback = None,
              uncertainReason = Some("VERIFICATION_RESOLVED:verified-stopped")
            )
          )
        ),
        ProcessingCompletedRecorded(eqId, areaId, eabId, 1L, 7L, outboxEntry, 2000L),
        ProcessingCompletedRecorded(
          eqId,
          areaId,
          eabId,
          1L,
          7L,
          outboxEntry.copy(completionKind = HostCompletionKind.GracefulStopped, rawFeedback = None),
          2001L
        ),
        ProcessingCompletedRecorded(
          eqId,
          areaId,
          eabId,
          1L,
          7L,
          outboxEntry.copy(
            completionKind = HostCompletionKind.Aborted,
            rawFeedback = None,
            uncertainReason = Some(EquipmentHostRejectCodes.AbortedOutcomeReason)
          ),
          2002L
        ),
        HeartbeatLostRecorded(eqId, areaId, eabId, 1L, EquipmentHostRejectCodes.HeartbeatTimeout, 2100L),
        MaterialDepartedRecorded(eqId, areaId, eabId, 1L, needsPostConditioning = true, 2200L),
        MaterialDepartedRecorded(
          eqId,
          areaId,
          eabId,
          1L,
          needsPostConditioning = false,
          2201L,
          Some(
            MaterialDepartedHandoffRecord.ReservedDestinationRecord(
              CustodyReservationId("res-ser-1"),
              CustodyLocationRef("custody:pool-1:slot-1")
            )
          )
        ),
        MaterialDepartedRecorded(
          eqId,
          areaId,
          eabId,
          1L,
          needsPostConditioning = true,
          2202L,
          Some(
            MaterialDepartedHandoffRecord.TerminalVerifiedExitRecord(
              operatorId = "op-exit-1",
              reason = "verified-shipment-complete",
              exitRef = Some("ship-doc-7")
            )
          )
        ),
        MaterialDepartedRecorded(
          eqId,
          areaId,
          eabId,
          1L,
          needsPostConditioning = false,
          2203L,
          Some(
            MaterialDepartedHandoffRecord.TerminalVerifiedExitRecord(
              operatorId = "op-exit-2",
              reason = "verified-scrap-exit",
              exitRef = None
            )
          )
        ),
        PostConditioningCompletedRecorded(eqId, areaId, eabId, 1L, 2300L),
        FeedbackAcked(pbId, fbId, 2400L),
        PassivationRecorded(eqId, areaId, RejectDisposition.Harmless, "PASSIVATED", keptAlive = false, 2500L),
        PassivationRecorded(eqId, areaId, RejectDisposition.DangerousKeepAlive, "VALVE_OPEN", keptAlive = true, 2501L)
      )

      allEvents.foreach { ev =>
        serializer.manifest(ev) shouldBe EquipmentHostSerializer.EventManifest
        val bytes   = serializer.toBinary(ev)
        val decoded = serializer.fromBinary(bytes, EquipmentHostSerializer.EventManifest)
        decoded shouldBe ev
      }
    }

    "round-trip EquipmentHostState across all 10 execution states and 4 occupancy phases with provenance and outbox" in {
      val serializer = SerializationExtension(testKit.system).serializerByIdentity(EquipmentHostSerializer.Identifier) match {
        case s: akka.serialization.SerializerWithStringManifest => s
        case other                                              => fail(s"Expected SerializerWithStringManifest, got $other")
      }
      val baseState = EquipmentHostState(
        equipmentId = eqId,
        areaId = areaId,
        executionState = EquipmentState.Running,
        occupancy = OccupancyLifecycle
          .fromPersisted(
            phase = OccupancyPhase.Occupied,
            activeAreaBatchId = Some(eabId),
            taskRunEpoch = 3L,
            epochValid = true,
            departures = Vector((EquipmentAreaBatchId("eab-0"), 2L), (EquipmentAreaBatchId("eab-0"), 1L)),
            conditionings = Vector((EquipmentAreaBatchId("eab-0"), 2L), (EquipmentAreaBatchId("eab-0"), 1L)),
            maxHistorySize = 16
          )
          .toOption
          .get,
        transitionEpoch = 9L,
        authoritative = AuthoritativeGenerations(
          system = 2L,
          workOrders = Map(woId -> 3L),
          lots = Map(lotId -> 4L),
          areas = Map(areaId -> 5L)
        ),
        activeTask = Some(
          HostActiveTaskContext(
            workOrderId = woId,
            lotId = lotId,
            processBatchId = pbId,
            nodeId = nodeId,
            equipmentAreaBatchId = eabId,
            startGen = gens,
            frozenPayload = payload,
            externalTicketRef = Some(ExternalTicketRef("ticket-99")),
            heartbeatLost = true,
            heartbeatLostReason = Some(EquipmentHostRejectCodes.HeartbeatTimeout),
            verificationRequired = true,
            verificationReason = Some("INTERLOCK_OPEN"),
            itemCount = Some(42L)
          )
        ),
        provenanceAnchor = Some(EquipmentProvenanceAnchor(eqId, areaId, eabId, 1000L, Some(2200L))),
        pendingOutbox = Map(fbId -> outboxEntry),
        keepAliveAlert = true
      )

      EquipmentState.all.foreach { execState =>
        OccupancyPhase.all.foreach { occPhase =>
          val s = baseState.copy(executionState = execState, occupancy = baseState.occupancy.copy(phase = occPhase))
          serializer.manifest(s) shouldBe EquipmentHostSerializer.StateManifest
          val decoded = serializer.fromBinary(serializer.toBinary(s), EquipmentHostSerializer.StateManifest)
          decoded shouldBe s
        }
      }

      // Valid lower-boundary (Some(1L)) and absent (None) HostActiveTaskContext.itemCount snapshot round-trips (R-35)
      Vector(Some(1L), None).foreach { countOpt =>
        val variantState = baseState.copy(activeTask = baseState.activeTask.map(_.copy(itemCount = countOpt)))
        serializer.manifest(variantState) shouldBe EquipmentHostSerializer.StateManifest
        val decoded = serializer.fromBinary(serializer.toBinary(variantState), EquipmentHostSerializer.StateManifest)
        decoded shouldBe variantState
      }
    }

    // @spec-sealed: VR_BAD_MODE (sealed trait VerificationResolution; unknown wire code rejected fail-closed in serializer)
    "fail closed on unsupported schema version, unknown manifest, empty oneof, or unsupported value" in {
      val serializer = SerializationExtension(testKit.system).serializerByIdentity(EquipmentHostSerializer.Identifier) match {
        case s: akka.serialization.SerializerWithStringManifest => s
        case other                                              => fail(s"Expected SerializerWithStringManifest, got $other")
      }

      val badManifest = intercept[IllegalArgumentException] {
        serializer.fromBinary(Array.emptyByteArray, "UNKNOWN")
      }
      badManifest.getMessage shouldBe "unsupported equipment host persistence manifest: UNKNOWN"

      val badValueManifest = intercept[IllegalArgumentException] {
        serializer.manifest("not-a-host-value")
      }
      badValueManifest.getMessage shouldBe "unsupported equipment host persistence value"

      val badValueBinary = intercept[IllegalArgumentException] {
        serializer.toBinary("not-a-host-value")
      }
      badValueBinary.getMessage shouldBe "unsupported equipment host persistence value"

      val badEventSchema = intercept[IllegalArgumentException] {
        EquipmentHostProtoConverters.eventFromProto(EquipmentHostEventPO(schemaVersion = 99))
      }
      badEventSchema.getMessage shouldBe "unsupported equipment host schema_version: 99"

      val emptyOneof = intercept[IllegalArgumentException] {
        EquipmentHostProtoConverters.eventFromProto(EquipmentHostEventPO(schemaVersion = 1))
      }
      emptyOneof.getMessage shouldBe "equipment host event with empty oneof"

      val badStateSchema = intercept[IllegalArgumentException] {
        EquipmentHostProtoConverters.stateFromProto(EquipmentHostStatePO(schemaVersion = 2))
      }
      badStateSchema.getMessage shouldBe "unsupported equipment host schema_version: 2"

      val missingRequiredField = intercept[IllegalArgumentException] {
        EquipmentHostProtoConverters.eventFromProto(
          EquipmentHostEventPO(
            schemaVersion = 1,
            event = EquipmentHostEventPO.Event.PrepareRequested(HostPrepareRequestedPO(equipmentId = eqId.value))
          )
        )
      }
      missingRequiredField.getMessage shouldBe "missing required field: start_gen"

      val unknownExecState = intercept[IllegalArgumentException] {
        EquipmentHostProtoConverters.stateFromProto(
          EquipmentHostStatePO(schemaVersion = 1, equipmentId = eqId.value, areaId = areaId.value, executionState = 99, occupancyPhase = 1)
        )
      }
      unknownExecState.getMessage shouldBe "unknown execution_state code: 99"

      val unknownScopeKind = intercept[IllegalArgumentException] {
        EquipmentHostProtoConverters.eventFromProto(
          EquipmentHostEventPO(
            schemaVersion = 1,
            event = EquipmentHostEventPO.Event.AuthGenerationUpdated(
              HostAuthoritativeGenerationUpdatedPO(scope = Some(HostRotationScopePO(kind = 99)), newGeneration = 2L, atMillis = 100L)
            )
          )
        )
      }
      unknownScopeKind.getMessage shouldBe "unknown rotation scope kind: 99"

      // Wave 2b4 negative probes: non-positive itemCount & malformed custody handoff records
      val validGenPo = HostTokenGenerationsPO(1L, 1L, 1L, 1L)
      val validPayPo = HostEncodedPayloadPO("codec", 1, com.google.protobuf.ByteString.copyFromUtf8("x"))
      Vector(0L -> "item_count must be > 0, got: 0", -1L -> "item_count must be > 0, got: -1").foreach {
        case (badCount, expectedMsg) =>
          intercept[IllegalArgumentException] {
            EquipmentHostProtoConverters.eventFromProto(
              EquipmentHostEventPO(
                schemaVersion = 1,
                event = EquipmentHostEventPO.Event.PrepareRequested(
                  HostPrepareRequestedPO(
                    equipmentId = eqId.value,
                    areaId = areaId.value,
                    equipmentAreaBatchId = eabId.value,
                    workOrderId = woId.value,
                    lotId = lotId.value,
                    processBatchId = pbId.value,
                    nodeId = nodeId.value,
                    taskRunEpoch = 1L,
                    transitionEpoch = 1L,
                    startGen = Some(validGenPo),
                    frozenPayload = Some(validPayPo),
                    enteredAtMillis = 100L,
                    itemCount = Some(badCount)
                  )
                )
              )
            )
          }.getMessage shouldBe expectedMsg
      }

      Vector(0L -> "item_count must be > 0, got: 0", -5L -> "item_count must be > 0, got: -5").foreach {
        case (badCount, expectedMsg) =>
          intercept[IllegalArgumentException] {
            EquipmentHostProtoConverters.stateFromProto(
              EquipmentHostStatePO(
                schemaVersion = 1,
                equipmentId = eqId.value,
                areaId = areaId.value,
                executionState = 5,
                occupancyPhase = 2,
                activeAreaBatchId = Some(eabId.value),
                taskRunEpoch = 1L,
                epochValid = true,
                activeTask = Some(
                  HostActiveTaskPO(
                    workOrderId = woId.value,
                    lotId = lotId.value,
                    processBatchId = pbId.value,
                    nodeId = nodeId.value,
                    equipmentAreaBatchId = eabId.value,
                    startGen = Some(validGenPo),
                    frozenPayload = Some(validPayPo),
                    itemCount = Some(badCount)
                  )
                )
              )
            )
          }.getMessage shouldBe expectedMsg
      }

      val baseDepPo = HostMaterialDepartedPO(eqId.value, areaId.value, eabId.value, 1L, needsPostConditioning = false, 200L)
      val badHandoffs: Vector[(HostMaterialDepartedPO, String)] = Vector(
        baseDepPo.copy(custodyHandoffKind = Some("UnknownKind")) -> "unknown custody_handoff_kind: UnknownKind",
        baseDepPo.copy(custodyHandoffKind = Some("None")) -> "unknown custody_handoff_kind: None",
        baseDepPo.copy(custodyReservationId = Some("r1")) -> "unexpected field for custody_handoff_kind: custody_reservation_id",
        baseDepPo.copy(custodyDestinationRef = Some("d1")) -> "unexpected field for custody_handoff_kind: custody_destination_ref",
        baseDepPo.copy(terminalExitOperatorId = Some("op")) -> "unexpected field for custody_handoff_kind: terminal_exit_operator_id",
        baseDepPo.copy(terminalExitReason = Some("rsn")) -> "unexpected field for custody_handoff_kind: terminal_exit_reason",
        baseDepPo.copy(terminalExitRef = Some("ref")) -> "unexpected field for custody_handoff_kind: terminal_exit_ref",
        baseDepPo.copy(custodyHandoffKind = Some(CustodyHandoffProof.ReservedDestinationName), custodyReservationId = None, custodyDestinationRef = Some("d1")) ->
          "missing or blank required field: custody_reservation_id",
        baseDepPo.copy(custodyHandoffKind = Some(CustodyHandoffProof.ReservedDestinationName), custodyReservationId = Some("   "), custodyDestinationRef = Some("d1")) ->
          "missing or blank required field: custody_reservation_id",
        baseDepPo.copy(custodyHandoffKind = Some(CustodyHandoffProof.ReservedDestinationName), custodyReservationId = Some("r1"), custodyDestinationRef = None) ->
          "missing or blank required field: custody_destination_ref",
        baseDepPo.copy(custodyHandoffKind = Some(CustodyHandoffProof.ReservedDestinationName), custodyReservationId = Some("r1"), custodyDestinationRef = Some("   ")) ->
          "missing or blank required field: custody_destination_ref",
        baseDepPo.copy(custodyHandoffKind = Some(CustodyHandoffProof.ReservedDestinationName), custodyReservationId = Some("r1"), custodyDestinationRef = Some("d1"), terminalExitOperatorId = Some("op")) ->
          "unexpected field for custody_handoff_kind: terminal_exit_operator_id",
        baseDepPo.copy(custodyHandoffKind = Some(CustodyHandoffProof.ReservedDestinationName), custodyReservationId = Some("r1"), custodyDestinationRef = Some("d1"), terminalExitReason = Some("rsn")) ->
          "unexpected field for custody_handoff_kind: terminal_exit_reason",
        baseDepPo.copy(custodyHandoffKind = Some(CustodyHandoffProof.ReservedDestinationName), custodyReservationId = Some("r1"), custodyDestinationRef = Some("d1"), terminalExitRef = Some("ref")) ->
          "unexpected field for custody_handoff_kind: terminal_exit_ref",
        baseDepPo.copy(custodyHandoffKind = Some(CustodyHandoffProof.TerminalVerifiedExitName), terminalExitOperatorId = None, terminalExitReason = Some("rsn")) ->
          "missing or blank required field: terminal_exit_operator_id",
        baseDepPo.copy(custodyHandoffKind = Some(CustodyHandoffProof.TerminalVerifiedExitName), terminalExitOperatorId = Some("  "), terminalExitReason = Some("rsn")) ->
          "missing or blank required field: terminal_exit_operator_id",
        baseDepPo.copy(custodyHandoffKind = Some(CustodyHandoffProof.TerminalVerifiedExitName), terminalExitOperatorId = Some("op"), terminalExitReason = None) ->
          "missing or blank required field: terminal_exit_reason",
        baseDepPo.copy(custodyHandoffKind = Some(CustodyHandoffProof.TerminalVerifiedExitName), terminalExitOperatorId = Some("op"), terminalExitReason = Some("   ")) ->
          "missing or blank required field: terminal_exit_reason",
        baseDepPo.copy(custodyHandoffKind = Some(CustodyHandoffProof.TerminalVerifiedExitName), terminalExitOperatorId = Some("op"), terminalExitReason = Some("rsn"), terminalExitRef = Some("   ")) ->
          "blank optional field: terminal_exit_ref",
        baseDepPo.copy(custodyHandoffKind = Some(CustodyHandoffProof.TerminalVerifiedExitName), terminalExitOperatorId = Some("op"), terminalExitReason = Some("rsn"), custodyReservationId = Some("r1")) ->
          "unexpected field for custody_handoff_kind: custody_reservation_id",
        baseDepPo.copy(custodyHandoffKind = Some(CustodyHandoffProof.TerminalVerifiedExitName), terminalExitOperatorId = Some("op"), terminalExitReason = Some("rsn"), custodyDestinationRef = Some("d1")) ->
          "unexpected field for custody_handoff_kind: custody_destination_ref"
      )
      badHandoffs.foreach { case (po, expectedMsg) =>
        intercept[IllegalArgumentException] {
          EquipmentHostProtoConverters.eventFromProto(
            EquipmentHostEventPO(schemaVersion = 1, event = EquipmentHostEventPO.Event.MaterialDeparted(po))
          )
        }.getMessage shouldBe expectedMsg
      }
    }
  }
}

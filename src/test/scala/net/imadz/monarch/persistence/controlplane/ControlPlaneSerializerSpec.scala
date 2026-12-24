package net.imadz.monarch.persistence.controlplane

import akka.actor.testkit.typed.scaladsl.{ActorTestKit, ScalaTestWithActorTestKit}
import akka.serialization.{SerializationExtension, Serializers}
import com.typesafe.config.ConfigFactory
import net.imadz.monarch.domain._
import net.imadz.monarch.persistence.controlplane.proto._
import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpecLike

import java.nio.charset.StandardCharsets.UTF_8
import java.time.Instant
import scala.concurrent.duration._

class ControlPlaneSerializerSpec
    extends ScalaTestWithActorTestKit(
      ConfigFactory
        .parseString("akka.actor.allow-java-serialization = off")
        .withFallback(ConfigFactory.parseResources("controlplane-reference.conf"))
    )
    with AnyWordSpecLike
    with Matchers {

  private val areaA = AreaId("area-cp-A")
  private val areaB = AreaId("area-cp-B")
  private val wo1   = WorkOrderId("wo-cp-1")
  private val lot1  = LotId("lot-cp-1")
  private val node1 = NodeId("node-cp-1")
  private val now   = Instant.parse("2026-12-23T10:00:00Z")

  private val (signer, _) = JcaAsymmetricProof.generateEcdsaP256("cp-ser", "k1").toOption.get

  private def serializer: ControlPlaneSerializer =
    SerializationExtension(testKit.system).serializerByIdentity(ControlPlaneSerializer.Identifier) match {
      case s: ControlPlaneSerializer => s
      case other                     => fail(s"Expected ControlPlaneSerializer, got $other")
    }

  private def roundTrip(obj: AnyRef, expectedManifest: String): AnyRef = {
    val ser = SerializationExtension(testKit.system).findSerializerFor(obj)
    ser.identifier shouldBe ControlPlaneSerializer.Identifier
    Serializers.manifestFor(ser, obj) shouldBe expectedManifest
    val bytes = ser.toBinary(obj)
    serializer.fromBinary(bytes, expectedManifest)
  }

  "ControlPlaneSerializer (P1/P4 zero private-key & raw-token leakage)" should {
    "validate protobuf serialization bindings fail-closed" in {
      ControlPlaneSerialization.validate(testKit.system) shouldBe Right(())

      val brokenConfig = ConfigFactory
        .parseString(
          """akka.actor.serialization-bindings {
            |  "net.imadz.monarch.persistence.controlplane.ControlPlaneEvent" = none
            |}""".stripMargin
        )
        .withFallback(ConfigFactory.load())
      val brokenKit = ActorTestKit("ControlPlaneSerializerBrokenSpec", brokenConfig)
      try {
        ControlPlaneSerialization.validate(brokenKit.system) shouldBe Left(
          RejectCode(
            RejectDisposition.Harmless,
            s"${ControlPlaneRejectCodes.SerializationBindingMissing}:ControlPlaneEvent:unbound"
          )
        )
      } finally {
        brokenKit.shutdownTestKit()
      }

      val wrongSerConfig = ConfigFactory
        .parseString(
          """akka.actor.serialization-bindings {
            |  "net.imadz.monarch.persistence.controlplane.ControlPlaneState" = jackson-json
            |}""".stripMargin
        )
        .withFallback(ConfigFactory.load())
      val wrongSerKit = ActorTestKit("ControlPlaneSerializerWrongSpec", wrongSerConfig)
      try {
        ControlPlaneSerialization.validate(wrongSerKit.system) shouldBe Left(
          RejectCode(
            RejectDisposition.Harmless,
            s"${ControlPlaneRejectCodes.SerializationBindingMissing}:ControlPlaneState:akka.serialization.jackson.JacksonJsonSerializer"
          )
        )
      } finally {
        wrongSerKit.shutdownTestKit()
      }
    }

    "round-trip all 11 Wave 2a2 ControlPlaneEvent variants and ControlPlaneState with zero raw token bytes" in {
      val opsScope = AreaOpsTokenScope.create(areaA, "emergency-pause", Set(LifecycleCommandKind.Pause), 5.minutes).toOption.get
      val lotScope = LotTokenScope(wo1, lot1, Some(areaA))
      val issued   = ControlPlaneLedger().issueToken(opsScope, now.plusSeconds(120), signer, now).toOption.get.token
      val issuedLot = ControlPlaneLedger().issueToken(lotScope, now.plusSeconds(180), signer, now).toOption.get.token
      val fp       = ControlPlaneActor.tokenFingerprintSha256(issued)
      val audit = TokenAuditRecord(
        tokenFingerprintSha256 = fp,
        issuerId = issued.proof.issuerId,
        keyId = issued.proof.keyId,
        scope = opsScope,
        generations = issued.generations,
        expiresAtMillis = issued.expiresAt.toEpochMilli,
        issuedAtMillis = now.toEpochMilli,
        operatorId = "ops-1",
        reason = "planned-maintenance"
      )
      val lotAudit = TokenAuditRecord(
        tokenFingerprintSha256 = ControlPlaneActor.tokenFingerprintSha256(issuedLot),
        issuerId = issuedLot.proof.issuerId,
        keyId = issuedLot.proof.keyId,
        scope = lotScope,
        generations = issuedLot.generations,
        expiresAtMillis = issuedLot.expiresAt.toEpochMilli,
        issuedAtMillis = now.toEpochMilli,
        operatorId = "ops-2",
        reason = "lot-dispatch"
      )
      val bpScope = BreakpointScope.LotNodesScope.create(wo1, Set(lot1), Set(node1)).toOption.get
      val bpRule = BreakpointRule(
        ruleId = BreakpointRuleId("bp-1"),
        scope = bpScope,
        attribution = JudgeAttribution(JudgeId("j-1"), RuleVersion("v1"), ReasonCode("breakpoint")),
        createdAtMillis = 5000L
      )
      val bpRule2 = BreakpointRule(
        ruleId = BreakpointRuleId("bp-2"),
        scope = bpScope,
        attribution = JudgeAttribution(JudgeId("j-2"), RuleVersion("v1"), ReasonCode("breakpoint-2")),
        createdAtMillis = 5100L
      )

      val events: Vector[ControlPlaneEvent] = Vector(
        ControlPlaneEvent.RotationInitiated(RotationScope.SystemScope, 2L, Set(areaA, areaB), 9000L, "admin", "rotate", 1000L),
        ControlPlaneEvent.RotationInitiated(RotationScope.LotScope(wo1, lot1), 3L, Set(areaA), 9500L, "ops-1", "lot-rot", 1050L),
        ControlPlaneEvent.AreaRotationAckRecorded(areaA, 2L, 1100L),
        ControlPlaneEvent.RotationStuckMarked(RotationScope.SystemScope, 2L, Set(areaB), 31000L),
        ControlPlaneEvent.RotationEscalated(RotationScope.SystemScope, 2L, Set(areaB), 301000L),
        ControlPlaneEvent.RotationCommitted(RotationScope.SystemScope, 2L, Set(areaA, areaB), 305000L),
        ControlPlaneEvent.RotationSuperseded(RotationScope.SystemScope, 2L, RotationScope.AreaScope(areaA), 5L, Set(areaA), "admin", "key-compromise", 310000L),
        ControlPlaneEvent.RotationBarrierUnlockedManually(
          RotationScope.AreaScope(areaA),
          5L,
          Set(areaB),
          BarrierFenceConfirmation.OldTokensExpired("verified-ttl"),
          "admin",
          "dead-area",
          320000L
        ),
        ControlPlaneEvent.RotationBarrierUnlockedManually(
          RotationScope.AreaScope(areaA),
          6L,
          Set(areaB),
          BarrierFenceConfirmation.PhysicalIsolation("iso-ticket-1"),
          "admin",
          "dead-area-iso",
          321000L
        ),
        ControlPlaneEvent.RotationBarrierUnlockedManually(
          RotationScope.AreaScope(areaA),
          7L,
          Set(areaB),
          BarrierFenceConfirmation.ConfirmedNoInFlightAcceptedRisk("risk-signoff-1"),
          "admin",
          "dead-area-risk",
          322000L
        ),
        ControlPlaneEvent.ExcludedAreaRejoined(areaB, 2L, 5L, 400000L),
        ControlPlaneEvent.TokenIssuedAudit(audit),
        ControlPlaneEvent.TokenIssuedAudit(lotAudit),
        ControlPlaneEvent.BreakpointPolicyUpserted(bpRule, "ops-1", "debug-lot", 5000L),
        ControlPlaneEvent.BreakpointPolicyRemoved(BreakpointRuleId("bp-1"), "ops-1", "done", 6000L),
        ControlPlaneEvent.BreakpointWaitEscalated(
          workOrderId = wo1,
          lotId = lot1,
          primaryHoldId = HoldId("hold-bp-15m"),
          targetNode = node1,
          level = BreakpointWaitEscalationLevel.Remind15m,
          parkedAtMillis = 123456L,
          escalatedAtMillis = 1023456L
        ),
        ControlPlaneEvent.BreakpointWaitEscalated(
          workOrderId = WorkOrderId("wo-cp-2"),
          lotId = LotId("lot-cp-2"),
          primaryHoldId = HoldId("hold-bp-60m"),
          targetNode = NodeId("node-cp-2"),
          level = BreakpointWaitEscalationLevel.Escalated60m,
          parkedAtMillis = 234567L,
          escalatedAtMillis = 3834567L
        )
      )

      events.foreach { ev =>
        roundTrip(ev, ControlPlaneSerializer.EventManifest) shouldBe ev
      }

      // Raw signatureBase64 MUST NEVER appear in serialized TokenIssuedAudit bytes!
      val auditBytes = serializer.toBinary(ControlPlaneEvent.TokenIssuedAudit(audit))
      new String(auditBytes, UTF_8).contains(issued.proof.signatureBase64) shouldBe false

      val wo2  = WorkOrderId("wo-cp-2")
      val lot2 = LotId("lot-cp-2")
      val phases = Vector(
        RotationPhase.RotationInitiated,
        RotationPhase.RotationStuck,
        RotationPhase.RotationEscalated
      )
      phases.foreach { ph =>
        val barrier = RotationBarrier(RotationScope.WorkOrderScope(wo1), 3L, Set(areaA, areaB), Set(areaA), ph)
        val meta    = ActiveBarrierMetadata(barrier, 1000L, Some(31000L), Some(301000L), "ops-1", "wo-rotate")
        val state = ControlPlaneState(
          controlPlaneId = "cp-main",
          ledger = ControlPlaneLedger(
            authoritative = AuthoritativeGenerations(2L, Map(wo1 -> 2L), Map(lot1 -> 3L), Map(areaA -> 4L)),
            activeBarrier = Some(barrier),
            breakpointPolicy = BreakpointPolicy(Map(bpRule2.ruleId -> bpRule2, bpRule.ruleId -> bpRule)),
            excludedAreas = Set(areaB),
            expiryBounds = TokenExpiryBounds(
              systemMaxMillis = 9000L,
              workOrderMaxMillis = Map(wo1 -> 8000L),
              lotMaxMillis = Map((wo2, lot2) -> 7500L, (wo1, lot1) -> 7000L),
              areaMaxMillis = Map(areaA -> 6000L),
              unscopedLotMaxMillis = 5000L
            )
          ),
          barrierMeta = Some(meta),
          recentTokenAudits = Vector(audit, lotAudit),
          maxTokenAuditRetained = 64,
          breakpointWaitLevels = Map(
            BreakpointWaitKey(lot1, HoldId("hold-bp-15m")) -> BreakpointWaitEscalationLevel.Remind15m,
            BreakpointWaitKey(lot2, HoldId("hold-bp-60m")) -> BreakpointWaitEscalationLevel.Escalated60m
          )
        )
        roundTrip(state, ControlPlaneSerializer.StateManifest) shouldBe state
      }

      // Default maxTokenAuditRetained fallback when proto carries 0
      val zeroRetainedState = ControlPlaneSerializer.stateFromProto(
        ControlPlaneStatePO(schemaVersion = 1, controlPlaneId = "cp-zero", maxTokenAuditRetained = 0)
      )
      zeroRetainedState.maxTokenAuditRetained shouldBe 256
    }

    // @spec-sealed: CP_UNL_BAD_FENCE (sealed trait BarrierFenceConfirmation has 3 variants; invalid proto kind rejected fail-closed)
    "reject unknown manifests, schema versions, empty oneofs, and invalid fence/scope/phase codes fail-closed" in {
      val ser = serializer
      intercept[IllegalArgumentException](ser.fromBinary(Array.emptyByteArray, "BAD")).getMessage shouldBe
        "Unknown control plane manifest: BAD"
      intercept[IllegalArgumentException](
        ser.fromBinary(ControlPlaneEventPO(schemaVersion = 2).toByteArray, ControlPlaneSerializer.EventManifest)
      ).getMessage shouldBe "Unsupported control plane schema version: 2"
      intercept[IllegalArgumentException](
        ser.fromBinary(ControlPlaneEventPO(schemaVersion = 1).toByteArray, ControlPlaneSerializer.EventManifest)
      ).getMessage shouldBe "control plane event with empty oneof"
      intercept[IllegalArgumentException](
        ser.fromBinary(ControlPlaneStatePO(schemaVersion = 3).toByteArray, ControlPlaneSerializer.StateManifest)
      ).getMessage shouldBe "Unsupported control plane schema version: 3"

      val badFence = ControlPlaneEventPO(
        schemaVersion = 1,
        event = ControlPlaneEventPO.Event.RotationBarrierUnlockedManually(
          CpRotationBarrierUnlockedManuallyPO(
            scope = Some(CpRotationScopePO(1)),
            targetGeneration = 2L,
            excludedAreas = Vector(areaB.value),
            fence = Some(CpFenceConfirmationPO(kind = 99, evidenceRef = "bad")),
            operatorId = "admin",
            reason = "bad",
            unlockedAtMillis = 100L
          )
        )
      )
      intercept[IllegalArgumentException](
        ser.fromBinary(badFence.toByteArray, ControlPlaneSerializer.EventManifest)
      ).getMessage shouldBe "Unknown fence confirmation kind: 99"

      val badScope = ControlPlaneEventPO(
        schemaVersion = 1,
        event = ControlPlaneEventPO.Event.RotationStuckMarked(
          CpRotationStuckMarkedPO(scope = Some(CpRotationScopePO(kind = 88)), targetGeneration = 2L)
        )
      )
      intercept[IllegalArgumentException](
        ser.fromBinary(badScope.toByteArray, ControlPlaneSerializer.EventManifest)
      ).getMessage shouldBe "Unknown rotation scope kind: 88"

      val badPhaseState = ControlPlaneStatePO(
        schemaVersion = 1,
        controlPlaneId = "cp-bad-phase",
        activeBarrier = Some(CpActiveBarrierStatePO(scope = Some(CpRotationScopePO(kind = 1)), phase = 99))
      )
      intercept[IllegalArgumentException](
        ser.fromBinary(badPhaseState.toByteArray, ControlPlaneSerializer.StateManifest)
      ).getMessage shouldBe "Unknown barrier phase code: 99"

      val badTokenKind = ControlPlaneEventPO(
        schemaVersion = 1,
        event = ControlPlaneEventPO.Event.TokenIssuedAudit(
          CpTokenIssuedAuditPO(
            audit = Some(
              CpTokenAuditRecordPO(
                tokenFingerprintSha256 = "fp",
                issuerId = "cp",
                keyId = "k1",
                scope = Some(CpTokenScopePO(kind = 99)),
                generations = Some(CpTokenGenerationsPO(1L, 1L, 1L, 1L))
              )
            )
          )
        )
      )
      intercept[IllegalArgumentException](
        ser.fromBinary(badTokenKind.toByteArray, ControlPlaneSerializer.EventManifest)
      ).getMessage shouldBe "Unknown token scope kind: 99"

      val badActionKind = ControlPlaneEventPO(
        schemaVersion = 1,
        event = ControlPlaneEventPO.Event.TokenIssuedAudit(
          CpTokenIssuedAuditPO(
            audit = Some(
              CpTokenAuditRecordPO(
                tokenFingerprintSha256 = "fp",
                issuerId = "cp",
                keyId = "k1",
                scope = Some(CpTokenScopePO(kind = 2, areaId = Some(areaA.value), purpose = "ops", allowedActions = Vector("NonExistentAction"), maxTtlMillis = 1000L)),
                generations = Some(CpTokenGenerationsPO(1L, 1L, 1L, 1L))
              )
            )
          )
        )
      )
      intercept[IllegalArgumentException](
        ser.fromBinary(badActionKind.toByteArray, ControlPlaneSerializer.EventManifest)
      ).getMessage shouldBe "Unknown lifecycle command kind: NonExistentAction"

      val invalidOpsScope = ControlPlaneEventPO(
        schemaVersion = 1,
        event = ControlPlaneEventPO.Event.TokenIssuedAudit(
          CpTokenIssuedAuditPO(
            audit = Some(
              CpTokenAuditRecordPO(
                tokenFingerprintSha256 = "fp",
                issuerId = "cp",
                keyId = "k1",
                scope = Some(CpTokenScopePO(kind = 2, areaId = Some(areaA.value), purpose = " ", allowedActions = Vector("Pause"), maxTtlMillis = 1000L)),
                generations = Some(CpTokenGenerationsPO(1L, 1L, 1L, 1L))
              )
            )
          )
        )
      )
      intercept[IllegalArgumentException](
        ser.fromBinary(invalidOpsScope.toByteArray, ControlPlaneSerializer.EventManifest)
      ).getMessage shouldBe s"${CoreRejectCodes.TokenAreaOpsScopeInvalid}:empty_purpose"

      val invalidBpRule = ControlPlaneEventPO(
        schemaVersion = 1,
        event = ControlPlaneEventPO.Event.BreakpointPolicyUpserted(
          CpBreakpointPolicyUpsertedPO(
            rule = Some(CpBreakpointRulePO(ruleId = "bp-bad", workOrderId = wo1.value, lotIds = Vector.empty, targetNodes = Vector(node1.value)))
          )
        )
      )
      intercept[IllegalArgumentException](
        ser.fromBinary(invalidBpRule.toByteArray, ControlPlaneSerializer.EventManifest)
      ).getMessage shouldBe CoreRejectCodes.BreakpointEmptyLotScope

      val missingAudit = ControlPlaneEventPO(
        schemaVersion = 1,
        event = ControlPlaneEventPO.Event.TokenIssuedAudit(CpTokenIssuedAuditPO(audit = None))
      )
      intercept[IllegalArgumentException](
        ser.fromBinary(missingAudit.toByteArray, ControlPlaneSerializer.EventManifest)
      ).getMessage shouldBe "Missing required protobuf field: audit"

      intercept[IllegalArgumentException](ser.manifest("bad-cp")).getMessage shouldBe
        "Unsupported control plane type: java.lang.String"
      intercept[IllegalArgumentException](ser.toBinary("bad-cp")).getMessage shouldBe
        "Unsupported control plane type: java.lang.String"

      val committedBarrier = RotationBarrier(RotationScope.SystemScope, 2L, Set(areaA), Set(areaA), RotationPhase.RotationCommitted)
      val committedBarrierState = ControlPlaneState.empty("cp-committed-barrier", 16).copy(
        barrierMeta = Some(ActiveBarrierMetadata(committedBarrier, 1000L, None, None, "admin", "bad-phase"))
      )
      intercept[IllegalArgumentException](ser.toBinary(committedBarrierState)).getMessage shouldBe
        "RotationCommitted cannot be serialized as an active barrier phase"

      val badBpLevelEvent = ControlPlaneEventPO(
        schemaVersion = 1,
        event = ControlPlaneEventPO.Event.BreakpointWaitEscalated(
          CpBreakpointWaitEscalatedPO(
            workOrderId = wo1.value,
            lotId = lot1.value,
            primaryHoldId = "hold-bad",
            targetNode = node1.value,
            level = 99,
            parkedAtMillis = 1000L,
            escalatedAtMillis = 2000L
          )
        )
      )
      intercept[IllegalArgumentException](
        ser.fromBinary(badBpLevelEvent.toByteArray, ControlPlaneSerializer.EventManifest)
      ).getMessage shouldBe "Unknown breakpoint wait escalation level code: 99"

      val noneLevelEv = ControlPlaneEvent.BreakpointWaitEscalated(
        wo1,
        lot1,
        HoldId("hold-none"),
        node1,
        BreakpointWaitEscalationLevel.None,
        1000L,
        2000L
      )
      intercept[IllegalArgumentException](ser.toBinary(noneLevelEv)).getMessage shouldBe
        "BreakpointWaitEscalationLevel.None cannot be serialized as an escalation level"
    }
  }
}

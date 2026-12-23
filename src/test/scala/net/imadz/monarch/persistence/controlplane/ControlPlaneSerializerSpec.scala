package net.imadz.monarch.persistence.controlplane

import akka.actor.testkit.typed.scaladsl.ScalaTestWithActorTestKit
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
    }

    "round-trip all 11 Wave 2a2 ControlPlaneEvent variants and ControlPlaneState with zero raw token bytes" in {
      val opsScope = AreaOpsTokenScope.create(areaA, "emergency-pause", Set(LifecycleCommandKind.Pause), 5.minutes).toOption.get
      val issued   = ControlPlaneLedger().issueToken(opsScope, now.plusSeconds(120), signer, now).toOption.get.token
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
      val bpScope = BreakpointScope.LotNodesScope.create(wo1, Set(lot1), Set(node1)).toOption.get
      val bpRule = BreakpointRule(
        ruleId = BreakpointRuleId("bp-1"),
        scope = bpScope,
        attribution = JudgeAttribution(JudgeId("j-1"), RuleVersion("v1"), ReasonCode("breakpoint")),
        createdAtMillis = 5000L
      )

      val events: Vector[ControlPlaneEvent] = Vector(
        ControlPlaneEvent.RotationInitiated(RotationScope.SystemScope, 2L, Set(areaA, areaB), 9000L, "admin", "rotate", 1000L),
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
        ControlPlaneEvent.ExcludedAreaRejoined(areaB, 2L, 5L, 400000L),
        ControlPlaneEvent.TokenIssuedAudit(audit),
        ControlPlaneEvent.BreakpointPolicyUpserted(bpRule, "ops-1", "debug-lot", 5000L),
        ControlPlaneEvent.BreakpointPolicyRemoved(BreakpointRuleId("bp-1"), "ops-1", "done", 6000L)
      )

      events.foreach { ev =>
        roundTrip(ev, ControlPlaneSerializer.EventManifest) shouldBe ev
      }

      // Raw signatureBase64 MUST NEVER appear in serialized TokenIssuedAudit bytes!
      val auditBytes = serializer.toBinary(ControlPlaneEvent.TokenIssuedAudit(audit))
      new String(auditBytes, UTF_8).contains(issued.proof.signatureBase64) shouldBe false

      val barrier = RotationBarrier(RotationScope.WorkOrderScope(wo1), 3L, Set(areaA, areaB), Set(areaA), RotationPhase.RotationStuck)
      val meta    = ActiveBarrierMetadata(barrier, 1000L, Some(31000L), None, "ops-1", "wo-rotate")
      val state = ControlPlaneState(
        controlPlaneId = "cp-main",
        ledger = ControlPlaneLedger(
          authoritative = AuthoritativeGenerations(2L, Map(wo1 -> 2L), Map(lot1 -> 3L), Map(areaA -> 4L)),
          activeBarrier = Some(barrier),
          breakpointPolicy = BreakpointPolicy(Map(bpRule.ruleId -> bpRule)),
          excludedAreas = Set(areaB),
          expiryBounds = TokenExpiryBounds(
            systemMaxMillis = 9000L,
            workOrderMaxMillis = Map(wo1 -> 8000L),
            lotMaxMillis = Map((wo1, lot1) -> 7000L),
            areaMaxMillis = Map(areaA -> 6000L),
            unscopedLotMaxMillis = 5000L
          )
        ),
        barrierMeta = Some(meta),
        recentTokenAudits = Vector(audit),
        maxTokenAuditRetained = 64
      )
      roundTrip(state, ControlPlaneSerializer.StateManifest) shouldBe state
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

      intercept[IllegalArgumentException](ser.manifest("bad-cp")).getMessage shouldBe
        "Unsupported control plane type: java.lang.String"
      intercept[IllegalArgumentException](ser.toBinary("bad-cp")).getMessage shouldBe
        "Unsupported control plane type: java.lang.String"
    }
  }
}

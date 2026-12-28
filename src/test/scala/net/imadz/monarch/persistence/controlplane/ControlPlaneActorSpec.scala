package net.imadz.monarch.persistence.controlplane

import akka.actor.testkit.typed.scaladsl.ScalaTestWithActorTestKit
import akka.actor.typed.ActorRef
import com.typesafe.config.ConfigFactory
import net.imadz.monarch.domain._
import net.imadz.monarch.persistence.controlplane.ControlPlaneCommand._
import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpecLike

import java.time.Instant
import java.util.UUID
import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.atomic.AtomicReference
import scala.concurrent.duration._

class ControlPlaneActorSpec
    extends ScalaTestWithActorTestKit(
      ConfigFactory
        .parseString("akka.actor.allow-java-serialization = off")
        .withFallback(akka.persistence.testkit.scaladsl.EventSourcedBehaviorTestKit.config)
        .withFallback(ConfigFactory.parseResources("controlplane-reference.conf"))
    )
    with AnyWordSpecLike
    with Matchers
    with org.scalatest.concurrent.Eventually {

  implicit override val patienceConfig: PatienceConfig =
    PatienceConfig(timeout = scaled(3.seconds), interval = scaled(20.millis))

  private val baseTime = Instant.parse("2026-12-23T11:00:00Z")
  private val areaA    = AreaId("area-A")
  private val areaB    = AreaId("area-B")
  private val areaC    = AreaId("area-C")
  private val wo1      = WorkOrderId("wo-1")
  private val lot1     = LotId("lot-1")
  private val node1    = NodeId("node-1")

  private val (signer, pubEntry) = JcaAsymmetricProof.generateEcdsaP256("cp-actor", "k1").toOption.get
  private val verifier           = new KeyRingProofVerifier("cp-actor", Vector(pubEntry))

  private val adminCtx  = ControlActorContext("admin-1", ControlPlaneRole.ControlAdmin, "authorized-admin")
  private val opsCtx    = ControlActorContext("ops-1", ControlPlaneRole.ControlOperator, "authorized-ops")
  private val readCtx   = ControlActorContext("reader-1", ControlPlaneRole.MonitorReadOnly, "read-only")
  private val blankCtx  = ControlActorContext("   ", ControlPlaneRole.ControlAdmin, "")

  private def uniqueCpId(prefix: String): String =
    s"$prefix-${UUID.randomUUID().toString.take(8)}"

  private def makeSettings(
      stuck: FiniteDuration = 30.seconds,
      escalate: FiniteDuration = 5.minutes,
      resign: FiniteDuration = 10.seconds,
      proofTtl: FiniteDuration = 60.seconds,
      bpRemind: FiniteDuration = 15.minutes,
      bpEscalate: FiniteDuration = 60.minutes,
      maxExcluded: Int = 1,
      maxAudit: Int = 32
  ): ControlPlaneSettings =
    ControlPlaneSettings
      .create(stuck, escalate, resign, proofTtl, bpRemind, bpEscalate, maxExcluded, maxAudit, snapshotEvery = 10, keepNSnapshots = 2)
      .toOption
      .get

  private def snapshotOf(cp: ActorRef[ControlPlaneCommand]): ControlPlaneView = {
    val p = testKit.createTestProbe[ControlPlaneView]()
    cp ! GetControlPlaneSnapshot(p.ref)
    p.receiveMessage()
  }

  "ControlPlaneSettings (parameterized blanks, zero hardcoded defaults)" should {
    "validate every threshold, TTL, exclusion floor, and retention parameter fail-closed" in {
      ControlPlaneSettings.create(0.millis, 5.minutes, 10.seconds, 60.seconds, 15.minutes, 60.minutes, 1, 10, 10, 2) shouldBe
        Left(RejectCode(RejectDisposition.Harmless, s"${ControlPlaneRejectCodes.InvalidControlPlaneSettings}:rotationStuckThreshold"))
      ControlPlaneSettings.create(30.seconds, 0.millis, 10.seconds, 60.seconds, 15.minutes, 60.minutes, 1, 10, 10, 2) shouldBe
        Left(RejectCode(RejectDisposition.Harmless, s"${ControlPlaneRejectCodes.InvalidControlPlaneSettings}:rotationEscalateThreshold"))
      ControlPlaneSettings.create(30.seconds, 30.seconds, 10.seconds, 60.seconds, 15.minutes, 60.minutes, 1, 10, 10, 2) shouldBe
        Left(RejectCode(RejectDisposition.Harmless, s"${ControlPlaneRejectCodes.InvalidControlPlaneSettings}:escalateMustExceedStuck"))
      ControlPlaneSettings.create(30.seconds, 5.minutes, 0.millis, 60.seconds, 15.minutes, 60.minutes, 1, 10, 10, 2) shouldBe
        Left(RejectCode(RejectDisposition.Harmless, s"${ControlPlaneRejectCodes.InvalidControlPlaneSettings}:rotationResignInterval"))
      ControlPlaneSettings.create(30.seconds, 5.minutes, 10.seconds, 0.millis, 15.minutes, 60.minutes, 1, 10, 10, 2) shouldBe
        Left(RejectCode(RejectDisposition.Harmless, s"${ControlPlaneRejectCodes.InvalidControlPlaneSettings}:genProofTtl"))
      ControlPlaneSettings.create(30.seconds, 5.minutes, 10.seconds, 60.seconds, 0.millis, 60.minutes, 1, 10, 10, 2) shouldBe
        Left(RejectCode(RejectDisposition.Harmless, s"${ControlPlaneRejectCodes.InvalidControlPlaneSettings}:breakpointRemindThreshold"))
      ControlPlaneSettings.create(30.seconds, 5.minutes, 10.seconds, 60.seconds, 15.minutes, 0.millis, 1, 10, 10, 2) shouldBe
        Left(RejectCode(RejectDisposition.Harmless, s"${ControlPlaneRejectCodes.InvalidControlPlaneSettings}:breakpointEscalateThreshold"))
      ControlPlaneSettings.create(30.seconds, 5.minutes, 10.seconds, 60.seconds, 15.minutes, 15.minutes, 1, 10, 10, 2) shouldBe
        Left(RejectCode(RejectDisposition.Harmless, s"${ControlPlaneRejectCodes.InvalidControlPlaneSettings}:breakpointEscalateMustExceedRemind"))
      ControlPlaneSettings.create(30.seconds, 5.minutes, 10.seconds, 60.seconds, 15.minutes, 60.minutes, 0, 10, 10, 2) shouldBe
        Left(RejectCode(RejectDisposition.Harmless, s"${ControlPlaneRejectCodes.InvalidControlPlaneSettings}:maxExcludedAreas"))
      ControlPlaneSettings.create(30.seconds, 5.minutes, 10.seconds, 60.seconds, 15.minutes, 60.minutes, 1, 0, 10, 2) shouldBe
        Left(RejectCode(RejectDisposition.Harmless, s"${ControlPlaneRejectCodes.InvalidControlPlaneSettings}:maxTokenAuditRetained"))
      ControlPlaneSettings.create(30.seconds, 5.minutes, 10.seconds, 60.seconds, 15.minutes, 60.minutes, 1, 10, 0, 2) shouldBe
        Left(RejectCode(RejectDisposition.Harmless, s"${ControlPlaneRejectCodes.InvalidControlPlaneSettings}:snapshotEvery"))
      ControlPlaneSettings.create(30.seconds, 5.minutes, 10.seconds, 60.seconds, 15.minutes, 60.minutes, 1, 10, 10, 0) shouldBe
        Left(RejectCode(RejectDisposition.Harmless, s"${ControlPlaneRejectCodes.InvalidControlPlaneSettings}:keepNSnapshots"))
    }
  }

  "W2a2-T2 ControlPlaneActor P5 3-stage barrier, finalized U-3, AreaOpsTokenScope audit, and LotNodesScope breakpoint policy" should {
    // @spec: CP_ROT_DENIED, CP_ROT_NO_AUDIT, CP_ROT_BARRIER_DUP, CP_ROT_NO_AREAS, CP_ROT_REGRESS, CP_ROT_INITIATED
    // @spec: CP_ACK_NO_BARRIER, CP_ACK_BAD_AREA, CP_ACK_BAD_GEN, CP_ACK_IDEMPOTENT, CP_ACK_PARTIAL, CP_ACK_COMMIT
    "execute 3-stage rotation barrier with role/audit guards, idempotent acks, and desensitized TokenIssuedAudit" in {
      val cpId       = uniqueCpId("cp-3stage")
      val broadcasts = new ConcurrentLinkedQueue[(Set[AreaId], UpdateAuthoritativeGeneration)]()
      val cp = testKit.spawn(
        ControlPlaneActor(
          controlPlaneId = cpId,
          signer = signer,
          settings = makeSettings(),
          callbacks = ControlPlaneCallbacks(onBroadcastGeneration = (areas, cmd) => broadcasts.add((areas, cmd))),
          clock = () => baseTime
        )
      )

      val rotProbe = testKit.createTestProbe[Either[RejectCode, UpdateAuthoritativeGeneration]]()
      val ackProbe = testKit.createTestProbe[Either[RejectCode, AreaAckResult]]()
      val tokProbe = testKit.createTestProbe[Either[RejectCode, IssueToken]]()

      // Ack when no barrier active
      cp ! RecordAreaAckCommand(areaA, 2L, ackProbe.ref)
      ackProbe.receiveMessage() shouldBe Left(RejectCode(RejectDisposition.Harmless, CoreRejectCodes.RotationNotActive))

      // Role & audit checks: SystemScope requires ControlAdmin; MonitorReadOnly denied; partial/full blank audit denied
      cp ! InitiateRotationCommand(RotationScope.SystemScope, Set(areaA), None, opsCtx, rotProbe.ref)
      rotProbe.receiveMessage() shouldBe Left(RejectCode(RejectDisposition.Harmless, CoreRejectCodes.ControlPermissionDenied))
      cp ! InitiateRotationCommand(RotationScope.AreaScope(areaA), Set(areaA), None, readCtx, rotProbe.ref)
      rotProbe.receiveMessage() shouldBe Left(RejectCode(RejectDisposition.Harmless, CoreRejectCodes.ControlPermissionDenied))
      cp ! InitiateRotationCommand(RotationScope.SystemScope, Set(areaA), None, blankCtx, rotProbe.ref)
      rotProbe.receiveMessage() shouldBe Left(RejectCode(RejectDisposition.Harmless, CoreRejectCodes.ControlAuditRequired))
      cp ! InitiateRotationCommand(RotationScope.SystemScope, Set(areaA), None, ControlActorContext("admin-1", ControlPlaneRole.ControlAdmin, "   "), rotProbe.ref)
      rotProbe.receiveMessage() shouldBe Left(RejectCode(RejectDisposition.Harmless, CoreRejectCodes.ControlAuditRequired))
      cp ! InitiateRotationCommand(RotationScope.SystemScope, Set(areaA), None, ControlActorContext("   ", ControlPlaneRole.ControlAdmin, "valid-reason"), rotProbe.ref)
      rotProbe.receiveMessage() shouldBe Left(RejectCode(RejectDisposition.Harmless, CoreRejectCodes.ControlAuditRequired))
      cp ! InitiateRotationCommand(RotationScope.SystemScope, Set.empty, None, adminCtx, rotProbe.ref)
      rotProbe.receiveMessage() shouldBe Left(RejectCode(RejectDisposition.Harmless, CoreRejectCodes.RotationAreasRequired))
      cp ! InitiateRotationCommand(RotationScope.SystemScope, Set(areaA), Some(1L), adminCtx, rotProbe.ref)
      rotProbe.receiveMessage() shouldBe Left(RejectCode(RejectDisposition.Harmless, CoreRejectCodes.GenerationNotMonotonic))

      // Initiate SystemScope rotation across {areaA, areaB} -> gen 2
      cp ! InitiateRotationCommand(RotationScope.SystemScope, Set(areaA, areaB), None, adminCtx, rotProbe.ref)
      val gen2Cmd = rotProbe.receiveMessage().toOption.get
      gen2Cmd.newGeneration shouldBe 2L
      broadcasts.poll() shouldBe (Set(areaA, areaB), gen2Cmd)
      snapshotOf(cp).barrierDriverActive shouldBe true

      // Concurrent initiation blocked; token issuance blocked while barrier open
      cp ! InitiateRotationCommand(RotationScope.AreaScope(areaA), Set(areaA), None, opsCtx, rotProbe.ref)
      rotProbe.receiveMessage() shouldBe Left(RejectCode(RejectDisposition.Harmless, CoreRejectCodes.RotationBarrierActive))
      cp ! IssueTokenCommand(LotTokenScope(wo1, lot1, Some(areaA)), baseTime.plusSeconds(300), opsCtx, tokProbe.ref)
      tokProbe.receiveMessage() shouldBe Left(RejectCode(RejectDisposition.Harmless, CoreRejectCodes.RotationAckBarrierIncomplete))

      // Invalid area / generation acks rejected
      cp ! RecordAreaAckCommand(areaC, 2L, ackProbe.ref)
      ackProbe.receiveMessage() shouldBe Left(RejectCode(RejectDisposition.Harmless, s"${CoreRejectCodes.RotationAreaNotExpected}:area-C"))
      cp ! RecordAreaAckCommand(areaA, 1L, ackProbe.ref)
      ackProbe.receiveMessage() shouldBe Left(RejectCode(RejectDisposition.Harmless, CoreRejectCodes.GenerationNotMonotonic))

      // Partial ack + idempotent duplicate ack + wrong gen on already-acked area + final commit
      cp ! RecordAreaAckCommand(areaA, 2L, ackProbe.ref)
      ackProbe.receiveMessage().toOption.get.committed shouldBe false
      cp ! RecordAreaAckCommand(areaA, 2L, ackProbe.ref)
      ackProbe.receiveMessage().toOption.get.committed shouldBe false
      cp ! RecordAreaAckCommand(areaA, 999L, ackProbe.ref)
      ackProbe.receiveMessage() shouldBe Left(RejectCode(RejectDisposition.Harmless, CoreRejectCodes.GenerationNotMonotonic))
      cp ! RecordAreaAckCommand(areaB, 2L, ackProbe.ref)
      val committed = ackProbe.receiveMessage().toOption.get
      committed.committed shouldBe true
      committed.ledger.authoritative.system shouldBe 2L
      snapshotOf(cp).barrierDriverActive shouldBe false

      // Issue audited AreaOpsTokenScope token -> verifies on public key ring & records SHA-256 fingerprint only
      val opsScope = AreaOpsTokenScope.create(areaA, "shift-pause", Set(LifecycleCommandKind.Pause), 5.minutes).toOption.get
      cp ! IssueTokenCommand(opsScope, baseTime.plusSeconds(120), opsCtx, tokProbe.ref)
      val issued = tokProbe.receiveMessage().toOption.get
      verifier.verify(CanonicalProofPayload.forToken(issued.token), issued.token.proof, baseTime) shouldBe true
      val view = snapshotOf(cp)
      view.recentTokenAudits.size shouldBe 1
      view.recentTokenAudits.head.tokenFingerprintSha256 shouldBe ControlPlaneActor.tokenFingerprintSha256(issued.token)
      view.recentTokenAudits.head.operatorId shouldBe "ops-1"
      view.recentTokenAudits.head.reason shouldBe "authorized-ops"
    }

    // @spec: CP_STUCK_NO_BARRIER, CP_STUCK_TOO_EARLY, CP_STUCK_RESIGN_RETRY, CP_STUCK_MARKED
    // @spec: CP_ESC_NO_BARRIER, CP_ESC_NOT_STUCK, CP_ESC_TOO_EARLY, CP_ESC_IDEMPOTENT, CP_ESC_RECORDED
    // @spec: CP_SUP_NOT_ADMIN, CP_SUP_NO_AUDIT, CP_SUP_NO_BARRIER, CP_SUP_NO_AREAS, CP_SUP_EXCL_AREA, CP_SUP_NO_JUMP, CP_SUP_SUPERSEDED
    // @spec: CP_UNL_NOT_ADMIN, CP_UNL_NO_AUDIT, CP_UNL_NO_BARRIER, CP_UNL_NOT_STUCK, CP_UNL_BAD_SET, CP_UNL_FLOOR_HIT, CP_UNL_TOK_ALIVE, CP_UNL_COMMITTED
    // @spec: CP_REJOIN_BARRIER, CP_REJOIN_NOT_EXCL, CP_REJOIN_BAD_ACK, CP_REJOIN_STALE, CP_REJOIN_PARTIAL, CP_REJOIN_HEALTHY
    // @spec: CP_ROT_EXCL_AREA
    "enforce full U-3 protocol: 30s Stuck re-sign, 5m Escalated non-auto-commit, Road A upward supersede, Road B floor + cross-scope expiry check, and rejoin" in {
      val cpId   = uniqueCpId("cp-u3")
      val nowRef = new AtomicReference[Instant](baseTime)
      val cp = testKit.spawn(
        ControlPlaneActor(
          controlPlaneId = cpId,
          signer = signer,
          settings = makeSettings(stuck = 30.seconds, escalate = 5.minutes, resign = 10.minutes, maxExcluded = 2),
          clock = () => nowRef.get()
        )
      )

      val rotProbe    = testKit.createTestProbe[Either[RejectCode, UpdateAuthoritativeGeneration]]()
      val ackProbe    = testKit.createTestProbe[Either[RejectCode, AreaAckResult]]()
      val viewProbe   = testKit.createTestProbe[Either[RejectCode, ControlPlaneView]]()
      val tokProbe    = testKit.createTestProbe[Either[RejectCode, IssueToken]]()
      val unlockProbe    = testKit.createTestProbe[Either[RejectCode, BarrierExclusionCommitResult]]()
      val rejoinResProbe = testKit.createTestProbe[Either[RejectCode, ExcludedAreaRejoinResult]]()

      // Issue wildcard LotTokenScope expiring at baseTime + 600s to test cross-scope machine check!
      cp ! IssueTokenCommand(LotTokenScope(wo1, lot1, areaId = None), baseTime.plusSeconds(600), opsCtx, tokProbe.ref)
      tokProbe.receiveMessage().toOption.get

      // Inactive barrier rejections
      cp ! MarkRotationStuckCommand(rotProbe.ref)
      rotProbe.receiveMessage() shouldBe Left(RejectCode(RejectDisposition.Harmless, CoreRejectCodes.RotationNotActive))
      cp ! EscalateRotationCommand(viewProbe.ref)
      viewProbe.receiveMessage() shouldBe Left(RejectCode(RejectDisposition.Harmless, CoreRejectCodes.RotationNotActive))
      cp ! SupersedeRotationCommand(RotationScope.SystemScope, Set(areaA), 3L, adminCtx, rotProbe.ref)
      rotProbe.receiveMessage() shouldBe Left(RejectCode(RejectDisposition.Harmless, CoreRejectCodes.RotationNotActive))
      cp ! UnlockBarrierWithExclusionsCommand(Set(areaB), BarrierFenceConfirmation.PhysicalIsolation("ref-1"), adminCtx, unlockProbe.ref)
      unlockProbe.receiveMessage() shouldBe Left(RejectCode(RejectDisposition.Harmless, CoreRejectCodes.RotationNotActive))

      // Initiate AreaScope(areaA) rotation across {areaA, areaB, areaC} -> gen 2
      cp ! InitiateRotationCommand(RotationScope.AreaScope(areaA), Set(areaA, areaB, areaC), None, opsCtx, rotProbe.ref)
      rotProbe.receiveMessage().toOption.get.newGeneration shouldBe 2L
      cp ! RecordAreaAckCommand(areaA, 2L, ackProbe.ref)
      ackProbe.receiveMessage().toOption.get.committed shouldBe false

      // Threshold & phase guards before 30s
      cp ! MarkRotationStuckCommand(rotProbe.ref)
      rotProbe.receiveMessage() shouldBe Left(RejectCode(RejectDisposition.Harmless, CoreRejectCodes.RotationStuckThresholdNotElapsed))
      cp ! EscalateRotationCommand(viewProbe.ref)
      viewProbe.receiveMessage() shouldBe Left(RejectCode(RejectDisposition.Harmless, CoreRejectCodes.RotationNotStuck))
      cp ! UnlockBarrierWithExclusionsCommand(Set(areaB, areaC), BarrierFenceConfirmation.PhysicalIsolation("ref-1"), adminCtx, unlockProbe.ref)
      unlockProbe.receiveMessage() shouldBe Left(RejectCode(RejectDisposition.Harmless, CoreRejectCodes.RotationBarrierNotStuckOrEscalated))

      // Advance +30s -> MarkRotationStuck emits RotationStuckMarked & re-signs gen 2 with fresh proofExpiresAt
      nowRef.set(baseTime.plusSeconds(30))
      cp ! MarkRotationStuckCommand(rotProbe.ref)
      val resigned1 = rotProbe.receiveMessage().toOption.get
      resigned1.newGeneration shouldBe 2L
      resigned1.issuedAt shouldBe baseTime.plusSeconds(30)
      snapshotOf(cp).activeBarrier.get.barrier.phase shouldBe RotationPhase.RotationStuck

      // Re-sign retry while already Stuck succeeds idempotently with newer timestamp
      nowRef.set(baseTime.plusSeconds(60))
      cp ! MarkRotationStuckCommand(rotProbe.ref)
      rotProbe.receiveMessage().toOption.get.issuedAt shouldBe baseTime.plusSeconds(60)

      // Escalate before 5m rejected; at 5m transitions to Escalated (never auto-excludes/commits)
      cp ! EscalateRotationCommand(viewProbe.ref)
      viewProbe.receiveMessage() shouldBe Left(RejectCode(RejectDisposition.Harmless, CoreRejectCodes.RotationEscalateThresholdNotElapsed))
      nowRef.set(baseTime.plusSeconds(300))
      cp ! EscalateRotationCommand(viewProbe.ref)
      val escView = viewProbe.receiveMessage().toOption.get
      escView.activeBarrier.get.barrier.phase shouldBe RotationPhase.RotationEscalated
      escView.excludedAreas shouldBe Set.empty
      escView.authoritative.areaGen(areaA) shouldBe 1L
      // Idempotent second Escalate
      cp ! EscalateRotationCommand(viewProbe.ref)
      viewProbe.receiveMessage().toOption.get.activeBarrier.get.barrier.phase shouldBe RotationPhase.RotationEscalated

      // Road A Supersede guards (including cross-scope GENERATION_SCOPE_MISMATCH)
      cp ! SupersedeRotationCommand(RotationScope.SystemScope, Set(areaA, areaB, areaC), 5L, adminCtx, rotProbe.ref)
      rotProbe.receiveMessage() shouldBe Left(RejectCode(RejectDisposition.Harmless, CoreRejectCodes.GenerationScopeMismatch))
      cp ! SupersedeRotationCommand(RotationScope.AreaScope(areaA), Set(areaA, areaB, areaC), 5L, opsCtx, rotProbe.ref)
      rotProbe.receiveMessage() shouldBe Left(RejectCode(RejectDisposition.Harmless, CoreRejectCodes.ControlAdminRequired))
      cp ! SupersedeRotationCommand(RotationScope.AreaScope(areaA), Set(areaA, areaB, areaC), 5L, blankCtx, rotProbe.ref)
      rotProbe.receiveMessage() shouldBe Left(RejectCode(RejectDisposition.Harmless, CoreRejectCodes.ControlAuditRequired))
      cp ! SupersedeRotationCommand(RotationScope.AreaScope(areaA), Set.empty, 5L, adminCtx, rotProbe.ref)
      rotProbe.receiveMessage() shouldBe Left(RejectCode(RejectDisposition.Harmless, CoreRejectCodes.RotationAreasRequired))
      cp ! SupersedeRotationCommand(RotationScope.AreaScope(areaA), Set(areaA, areaB, areaC), 2L, adminCtx, rotProbe.ref)
      rotProbe.receiveMessage() shouldBe Left(RejectCode(RejectDisposition.Harmless, CoreRejectCodes.GenerationNotMonotonic))

      // Valid Road A upward jump 2 -> 5
      cp ! SupersedeRotationCommand(RotationScope.AreaScope(areaA), Set(areaA, areaB, areaC), 5L, adminCtx, rotProbe.ref)
      rotProbe.receiveMessage().toOption.get.newGeneration shouldBe 5L
      cp ! RecordAreaAckCommand(areaA, 5L, ackProbe.ref)
      ackProbe.receiveMessage().toOption.get.committed shouldBe false
      nowRef.set(baseTime.plusSeconds(340))
      cp ! MarkRotationStuckCommand(rotProbe.ref)
      rotProbe.receiveMessage().toOption.get

      // Road B Unlock guards (role, audit, exclusion set, cross-scope OldTokensExpired machine check)
      cp ! UnlockBarrierWithExclusionsCommand(Set(areaB, areaC), BarrierFenceConfirmation.PhysicalIsolation("r"), opsCtx, unlockProbe.ref)
      unlockProbe.receiveMessage() shouldBe Left(RejectCode(RejectDisposition.Harmless, CoreRejectCodes.ControlAdminRequired))
      cp ! UnlockBarrierWithExclusionsCommand(Set(areaB, areaC), BarrierFenceConfirmation.PhysicalIsolation("r"), blankCtx, unlockProbe.ref)
      unlockProbe.receiveMessage() shouldBe Left(RejectCode(RejectDisposition.Harmless, CoreRejectCodes.ControlAuditRequired))
      cp ! UnlockBarrierWithExclusionsCommand(Set(areaB), BarrierFenceConfirmation.PhysicalIsolation("r"), adminCtx, unlockProbe.ref)
      unlockProbe.receiveMessage() shouldBe Left(RejectCode(RejectDisposition.Harmless, CoreRejectCodes.RotationExclusionSetMismatch))

      // Cross-scope OldTokensExpired blocked at +340s because wildcard LotTokenScope expires at +600s!
      cp ! UnlockBarrierWithExclusionsCommand(Set(areaB, areaC), BarrierFenceConfirmation.OldTokensExpired("ttl-check"), adminCtx, unlockProbe.ref)
      unlockProbe.receiveMessage() shouldBe Left(RejectCode(RejectDisposition.Harmless, CoreRejectCodes.RotationOldTokensNotExpired))

      // Advance past +600s -> Road B succeeds, commits gen 5 and excludes {areaB, areaC} (2 == maxExcluded)
      nowRef.set(baseTime.plusSeconds(601))
      cp ! UnlockBarrierWithExclusionsCommand(Set(areaB, areaC), BarrierFenceConfirmation.OldTokensExpired("ttl-check"), adminCtx, unlockProbe.ref)
      val unlocked = unlockProbe.receiveMessage().toOption.get
      unlocked.newlyExcludedAreas shouldBe Set(areaB, areaC)
      val afterUnlockView = snapshotOf(cp)
      afterUnlockView.excludedAreas shouldBe Set(areaB, areaC)
      afterUnlockView.authoritative.areaGen(areaA) shouldBe 5L
      afterUnlockView.barrierDriverActive shouldBe false

      // Cannot include excluded areaB in new InitiateRotation
      cp ! InitiateRotationCommand(RotationScope.SystemScope, Set(areaA, areaB), None, adminCtx, rotProbe.ref)
      rotProbe.receiveMessage() shouldBe Left(RejectCode(RejectDisposition.Harmless, CoreRejectCodes.RotationExcludedAreaInExpected))

      // Start SystemScope rotation on areaA only -> verify anti-split-brain rejoin block, supersede excluded guard, and cumulative floor
      val areaD = AreaId("area-D")
      cp ! InitiateRotationCommand(RotationScope.SystemScope, Set(areaA, areaD), None, adminCtx, rotProbe.ref)
      rotProbe.receiveMessage().toOption.get.newGeneration shouldBe 2L
      cp ! RecordAreaAckCommand(areaA, 2L, ackProbe.ref)
      ackProbe.receiveMessage()

      // Excluded areaB CANNOT rejoin while barrier is active!
      cp ! RecordExcludedAreaRejoinedCommand(areaB, AuthoritativeGenerations(system = 1L, areas = Map(areaA -> 5L)), proofAckValid = true, rejoinResProbe.ref)
      rejoinResProbe.receiveMessage() shouldBe Left(RejectCode(RejectDisposition.Harmless, CoreRejectCodes.RotationBarrierActive))

      // Supersede also forbids mixing excluded areaB
      cp ! SupersedeRotationCommand(RotationScope.SystemScope, Set(areaA, areaB), 3L, adminCtx, rotProbe.ref)
      rotProbe.receiveMessage() shouldBe Left(RejectCode(RejectDisposition.Harmless, CoreRejectCodes.RotationExcludedAreaInExpected))

      // Cumulative floor blocks excluding areaD because {areaB, areaC, areaD}.size == 3 > maxExcluded(2)
      nowRef.set(baseTime.plusSeconds(640))
      cp ! MarkRotationStuckCommand(rotProbe.ref)
      rotProbe.receiveMessage().toOption.get
      cp ! UnlockBarrierWithExclusionsCommand(Set(areaD), BarrierFenceConfirmation.PhysicalIsolation("iso-d"), adminCtx, unlockProbe.ref)
      unlockProbe.receiveMessage() shouldBe Left(RejectCode(RejectDisposition.Harmless, CoreRejectCodes.RotationExclusionFloorExceeded))

      // Commit rotation via areaD ack -> now barrier closed (system=2, areaA=5)
      cp ! RecordAreaAckCommand(areaD, 2L, ackProbe.ref)
      ackProbe.receiveMessage().toOption.get.committed shouldBe true

      // Rejoin guards: non-excluded, invalid proof ack, stale gen, partial rejoin, final rejoin -> Healthy
      val currentAuth = snapshotOf(cp).authoritative
      cp ! RecordExcludedAreaRejoinedCommand(areaA, currentAuth, proofAckValid = true, rejoinResProbe.ref)
      rejoinResProbe.receiveMessage() shouldBe Left(RejectCode(RejectDisposition.Harmless, s"${CoreRejectCodes.ControlAreaNotExcluded}:area-A"))
      cp ! RecordExcludedAreaRejoinedCommand(areaB, currentAuth, proofAckValid = false, rejoinResProbe.ref)
      rejoinResProbe.receiveMessage() shouldBe Left(RejectCode(RejectDisposition.Harmless, CoreRejectCodes.InvalidIssuerProof))
      cp ! RecordExcludedAreaRejoinedCommand(areaB, AuthoritativeGenerations(system = 1L), proofAckValid = true, rejoinResProbe.ref)
      rejoinResProbe.receiveMessage() shouldBe Left(RejectCode(RejectDisposition.Harmless, CoreRejectCodes.GenerationNotMonotonic))

      cp ! RecordExcludedAreaRejoinedCommand(areaB, currentAuth, proofAckValid = true, rejoinResProbe.ref)
      rejoinResProbe.receiveMessage().toOption.get.remainingExcludedAreas shouldBe Set(areaC)
      cp ! RecordExcludedAreaRejoinedCommand(areaC, currentAuth, proofAckValid = true, rejoinResProbe.ref)
      rejoinResProbe.receiveMessage().toOption.get.remainingExcludedAreas shouldBe Set.empty
      snapshotOf(cp).excludedAreas shouldBe Set.empty
    }

    // @spec: CP_BP_UP_DENIED, CP_BP_UP_NO_AUDIT, CP_BP_UP_GLOBAL, CP_BP_UP_NO_LOTS, CP_BP_UP_NO_NODES, CP_BP_UPSERTED
    // @spec: CP_BP_RM_DENIED, CP_BP_RM_NO_AUDIT, CP_BP_RM_MISSING, CP_BP_REMOVED
    "enforce Wave 1.6 LotNodesScope breakpoint policy management and forbid production global single-step" in {
      val cpId = uniqueCpId("cp-bp")
      val cp   = testKit.spawn(ControlPlaneActor(cpId, signer, makeSettings(), clock = () => baseTime))
      val attr = JudgeAttribution(JudgeId("eng-1"), RuleVersion("v1"), ReasonCode("breakpoint"))
      val r1   = BreakpointRuleId("rule-1")
      val bpProbe = testKit.createTestProbe[Either[RejectCode, BreakpointPolicy]]()

      // Upsert guards
      cp ! UpsertBreakpointPolicyCommand(r1, BreakpointScopeRequest.LotNodes(wo1, Set(lot1), Set(node1)), attr, readCtx, bpProbe.ref)
      bpProbe.receiveMessage() shouldBe Left(RejectCode(RejectDisposition.Harmless, CoreRejectCodes.ControlPermissionDenied))
      cp ! UpsertBreakpointPolicyCommand(r1, BreakpointScopeRequest.LotNodes(wo1, Set(lot1), Set(node1)), attr, blankCtx, bpProbe.ref)
      bpProbe.receiveMessage() shouldBe Left(RejectCode(RejectDisposition.Harmless, CoreRejectCodes.ControlAuditRequired))
      cp ! UpsertBreakpointPolicyCommand(r1, BreakpointScopeRequest.GlobalSingleStepForbidden, attr, adminCtx, bpProbe.ref)
      bpProbe.receiveMessage() shouldBe Left(RejectCode(RejectDisposition.Harmless, CoreRejectCodes.BreakpointGlobalScopeForbidden))
      cp ! UpsertBreakpointPolicyCommand(r1, BreakpointScopeRequest.LotNodes(wo1, Set.empty, Set(node1)), attr, opsCtx, bpProbe.ref)
      bpProbe.receiveMessage() shouldBe Left(RejectCode(RejectDisposition.Harmless, CoreRejectCodes.BreakpointEmptyLotScope))
      cp ! UpsertBreakpointPolicyCommand(r1, BreakpointScopeRequest.LotNodes(wo1, Set(lot1), Set.empty), attr, opsCtx, bpProbe.ref)
      bpProbe.receiveMessage() shouldBe Left(RejectCode(RejectDisposition.Harmless, CoreRejectCodes.BreakpointEmptyNodeScope))

      // Valid LotNodesScope upsert succeeds even while a rotation barrier is active (orthogonal)
      val rotProbe = testKit.createTestProbe[Either[RejectCode, UpdateAuthoritativeGeneration]]()
      cp ! InitiateRotationCommand(RotationScope.AreaScope(areaA), Set(areaA), None, opsCtx, rotProbe.ref)
      rotProbe.receiveMessage().toOption.get

      cp ! UpsertBreakpointPolicyCommand(r1, BreakpointScopeRequest.LotNodes(wo1, Set(lot1), Set(node1)), attr, opsCtx, bpProbe.ref)
      val policyAfterUpsert = bpProbe.receiveMessage().toOption.get
      policyAfterUpsert.matchingRules(wo1, lot1, node1).map(_.ruleId) shouldBe Vector(r1)

      // Remove guards & success
      cp ! RemoveBreakpointPolicyCommand(r1, readCtx, bpProbe.ref)
      bpProbe.receiveMessage() shouldBe Left(RejectCode(RejectDisposition.Harmless, CoreRejectCodes.ControlPermissionDenied))
      cp ! RemoveBreakpointPolicyCommand(r1, blankCtx, bpProbe.ref)
      bpProbe.receiveMessage() shouldBe Left(RejectCode(RejectDisposition.Harmless, CoreRejectCodes.ControlAuditRequired))
      cp ! RemoveBreakpointPolicyCommand(BreakpointRuleId("missing"), opsCtx, bpProbe.ref)
      bpProbe.receiveMessage() shouldBe Left(RejectCode(RejectDisposition.Harmless, s"${CoreRejectCodes.BreakpointRuleNotFound}:missing"))
      cp ! RemoveBreakpointPolicyCommand(r1, opsCtx, bpProbe.ref)
      bpProbe.receiveMessage().toOption.get shouldBe BreakpointPolicy.Empty
    }

    // @spec: CP_REC_NOOP, CP_REC_REDRIVE_BARRIER
    "re-sign and re-drive active rotation barrier on crash-restart recovery without resetting deadlines" in {
      val cpId       = uniqueCpId("cp-recovery")
      val nowRef     = new AtomicReference[Instant](baseTime)
      val broadcasts = new ConcurrentLinkedQueue[(Set[AreaId], UpdateAuthoritativeGeneration)]()
      val callbacks  = ControlPlaneCallbacks(onBroadcastGeneration = (areas, cmd) => broadcasts.add((areas, cmd)))

      // 1) Idle crash-restart -> CP_REC_NOOP
      val cp0 = testKit.spawn(ControlPlaneActor(cpId, signer, makeSettings(), callbacks, () => nowRef.get()))
      snapshotOf(cp0).barrierDriverActive shouldBe false
      testKit.stop(cp0)

      val cp1 = testKit.spawn(ControlPlaneActor(cpId, signer, makeSettings(), callbacks, () => nowRef.get()))
      snapshotOf(cp1).barrierDriverActive shouldBe false
      broadcasts.isEmpty shouldBe true

      // 2) Active barrier crash-restart -> CP_REC_REDRIVE_BARRIER re-signs fresh proofExpiresAt and re-broadcasts!
      val rotProbe = testKit.createTestProbe[Either[RejectCode, UpdateAuthoritativeGeneration]]()
      cp1 ! InitiateRotationCommand(RotationScope.SystemScope, Set(areaA, areaB), None, adminCtx, rotProbe.ref)
      val firstCmd = rotProbe.receiveMessage().toOption.get
      broadcasts.poll() shouldBe (Set(areaA, areaB), firstCmd)

      val ackProbe = testKit.createTestProbe[Either[RejectCode, AreaAckResult]]()
      cp1 ! RecordAreaAckCommand(areaA, 2L, ackProbe.ref)
      ackProbe.receiveMessage().toOption.get.committed shouldBe false
      testKit.stop(cp1)

      nowRef.set(baseTime.plusSeconds(15))
      val cp2 = testKit.spawn(ControlPlaneActor(cpId, signer, makeSettings(), callbacks, () => nowRef.get()))
      val recView = snapshotOf(cp2)
      recView.barrierDriverActive shouldBe true
      recView.activeBarrier.get.barrier.pendingAreas shouldBe Set(areaB)

      val redriven = broadcasts.poll()
      redriven._1 shouldBe Set(areaB)
      redriven._2.newGeneration shouldBe 2L
      redriven._2.issuedAt shouldBe baseTime.plusSeconds(15)
      redriven._2.proofExpiresAt shouldBe Some(baseTime.plusSeconds(75))

      // 3) Long downtime (> 5m escalate threshold) while in RotationInitiated:
      //    armTimersFor MUST arm ONLY StuckTimerKey first, then persist RotationStuckMarked -> arm EscalateTimerKey ->
      //    persist RotationEscalated strictly in order (zero 0ms timer race!).
      val longDownCpId = uniqueCpId("cp-long-down")
      val longNowRef   = new AtomicReference[Instant](baseTime)
      val phaseLog     = new ConcurrentLinkedQueue[String]()
      val longCallbacks = ControlPlaneCallbacks(
        onBarrierStuck = (_, _) => phaseLog.add("STUCK"),
        onBarrierEscalated = (_, _) => phaseLog.add("ESCALATED")
      )
      val longSettings = makeSettings(stuck = 30.seconds, escalate = 5.minutes, resign = 10.minutes)
      val lcp1 = testKit.spawn(
        ControlPlaneActor(longDownCpId, signer, longSettings, longCallbacks, () => longNowRef.get())
      )
      lcp1 ! InitiateRotationCommand(RotationScope.SystemScope, Set(areaA, areaB), None, adminCtx, rotProbe.ref)
      rotProbe.receiveMessage().toOption.get.newGeneration shouldBe 2L
      testKit.stop(lcp1)

      // Restart after 6 minutes (> 5m escalate threshold)
      val restartTime = baseTime.plusSeconds(360)
      longNowRef.set(restartTime)
      val lcp2 = testKit.spawn(
        ControlPlaneActor(longDownCpId, signer, longSettings, longCallbacks, () => longNowRef.get())
      )
      eventually {
        val v = snapshotOf(lcp2)
        val m = v.activeBarrier.getOrElse(fail("expected active barrier"))
        m.barrier.phase shouldBe RotationPhase.RotationEscalated
        m.stuckAtMillis shouldBe Some(restartTime.toEpochMilli)
        m.escalatedAtMillis shouldBe Some(restartTime.toEpochMilli)
      }
      Vector(phaseLog.poll(), phaseLog.poll()) shouldBe Vector("STUCK", "ESCALATED")

      // Stop and restart again to prove both RotationStuckMarked and RotationEscalated were durably persisted
      testKit.stop(lcp2)
      val lcp3 = testKit.spawn(
        ControlPlaneActor(longDownCpId, signer, longSettings, longCallbacks, () => longNowRef.get())
      )
      val replayedMeta = snapshotOf(lcp3).activeBarrier.get
      replayedMeta.barrier.phase shouldBe RotationPhase.RotationEscalated
      replayedMeta.stuckAtMillis shouldBe Some(restartTime.toEpochMilli)
      replayedMeta.escalatedAtMillis shouldBe Some(restartTime.toEpochMilli)
      testKit.stop(lcp3)

      // 4) Restart while in RotationStuck arms EscalateTimerKey directly and escalates once 5m elapses
      val stuckRecCpId = uniqueCpId("cp-stuck-rec")
      val stuckNowRef  = new AtomicReference[Instant](baseTime)
      val scp1 = testKit.spawn(
        ControlPlaneActor(stuckRecCpId, signer, longSettings, ControlPlaneCallbacks(), () => stuckNowRef.get())
      )
      scp1 ! InitiateRotationCommand(RotationScope.SystemScope, Set(areaA), None, adminCtx, rotProbe.ref)
      rotProbe.receiveMessage().toOption.get
      stuckNowRef.set(baseTime.plusSeconds(40))
      scp1 ! MarkRotationStuckCommand(rotProbe.ref)
      rotProbe.receiveMessage().toOption.get
      testKit.stop(scp1)

      stuckNowRef.set(baseTime.plusSeconds(310))
      val scp2 = testKit.spawn(
        ControlPlaneActor(stuckRecCpId, signer, longSettings, ControlPlaneCallbacks(), () => stuckNowRef.get())
      )
      eventually {
        snapshotOf(scp2).activeBarrier.get.barrier.phase shouldBe RotationPhase.RotationEscalated
      }
      testKit.stop(scp2)

      // 5) Periodic ResignTimerTick re-signs and re-broadcasts while Stuck, and TokenIssuedAudit trims to maxTokenAuditRetained
      val resignCpId       = uniqueCpId("cp-resign-tick")
      val resignNowRef     = new AtomicReference[Instant](baseTime)
      val resignBroadcasts = new ConcurrentLinkedQueue[(Set[AreaId], UpdateAuthoritativeGeneration)]()
      val rcp = testKit.spawn(
        ControlPlaneActor(
          controlPlaneId = resignCpId,
          signer = signer,
          settings = makeSettings(stuck = 30.seconds, escalate = 5.minutes, resign = 50.millis, maxAudit = 2),
          callbacks = ControlPlaneCallbacks(onBroadcastGeneration = (areas, cmd) => resignBroadcasts.add((areas, cmd))),
          clock = () => resignNowRef.get()
        )
      )
      val tokProbe = testKit.createTestProbe[Either[RejectCode, IssueToken]]()
      rcp ! IssueTokenCommand(LotTokenScope(wo1, lot1, Some(areaA)), baseTime.plusSeconds(60), opsCtx, tokProbe.ref)
      val t1 = tokProbe.receiveMessage().toOption.get.token
      rcp ! IssueTokenCommand(LotTokenScope(wo1, lot1, Some(areaB)), baseTime.plusSeconds(120), opsCtx, tokProbe.ref)
      val t2 = tokProbe.receiveMessage().toOption.get.token
      rcp ! IssueTokenCommand(LotTokenScope(wo1, lot1, None), baseTime.plusSeconds(180), opsCtx, tokProbe.ref)
      val t3 = tokProbe.receiveMessage().toOption.get.token
      val trimmedAudits = snapshotOf(rcp).recentTokenAudits.map(_.tokenFingerprintSha256)
      trimmedAudits shouldBe Vector(
        ControlPlaneActor.tokenFingerprintSha256(t2),
        ControlPlaneActor.tokenFingerprintSha256(t3)
      )
      trimmedAudits.contains(ControlPlaneActor.tokenFingerprintSha256(t1)) shouldBe false

      rcp ! InitiateRotationCommand(RotationScope.SystemScope, Set(areaA), None, adminCtx, rotProbe.ref)
      rotProbe.receiveMessage().toOption.get
      resignBroadcasts.clear()
      resignNowRef.set(baseTime.plusSeconds(35))
      rcp ! MarkRotationStuckCommand(rotProbe.ref)
      rotProbe.receiveMessage().toOption.get
      resignBroadcasts.clear()
      eventually {
        resignBroadcasts.size should be >= 1
      }
      val periodicCmd = resignBroadcasts.poll()
      periodicCmd._1 shouldBe Set(areaA)
      periodicCmd._2.newGeneration shouldBe 2L

      // 6) Scheduled Stuck & Escalate timers wait for full threshold delay before firing (never fire at 0ms prematurely)
      val delayCpId    = uniqueCpId("cp-timer-delay")
      val delayClockIx = new java.util.concurrent.atomic.AtomicInteger(0)
      val delayNowRef  = new AtomicReference[Instant](baseTime.plusMillis(250L))
      val delayCallbacks = ControlPlaneCallbacks(
        onBarrierStuck = (_, _) => delayNowRef.set(baseTime.plusMillis(450L))
      )
      val delayCp = testKit.spawn(
        ControlPlaneActor(
          controlPlaneId = delayCpId,
          signer = signer,
          settings = makeSettings(stuck = 200.millis, escalate = 400.millis, resign = 10.minutes),
          callbacks = delayCallbacks,
          clock = () => if (delayClockIx.incrementAndGet() <= 2) baseTime else delayNowRef.get()
        )
      )
      delayCp ! InitiateRotationCommand(RotationScope.SystemScope, Set(areaA), None, adminCtx, rotProbe.ref)
      rotProbe.receiveMessage().toOption.get
      // First 2 clock reads (initiate + armTimersFor) saw baseTime; subsequent reads see +250ms,
      // so a buggy 0ms timer would immediately enter RotationStuck, whereas the real 200ms timer stays RotationInitiated!
      Thread.sleep(40L)
      snapshotOf(delayCp).activeBarrier.get.barrier.phase shouldBe RotationPhase.RotationInitiated
      eventually {
        snapshotOf(delayCp).activeBarrier.get.barrier.phase shouldBe RotationPhase.RotationStuck
      }
      // onBarrierStuck advanced virtual clock to +450ms while armEscalateAndResignTimers armed a 150ms timer from +250ms;
      // a buggy 0ms timer would immediately enter RotationEscalated, whereas the real 150ms timer stays RotationStuck!
      Thread.sleep(40L)
      snapshotOf(delayCp).activeBarrier.get.barrier.phase shouldBe RotationPhase.RotationStuck
      eventually {
        snapshotOf(delayCp).activeBarrier.get.barrier.phase shouldBe RotationPhase.RotationEscalated
      }
      testKit.stop(delayCp)

      // 7) Premature StuckTimerTick / EscalateTimerTick (e.g. NTP backward clock skew or early scheduler wake-up)
      //    MUST re-arm single timer instead of silently dropping it, then auto-advance Initiated -> Stuck -> Escalated once clock crosses threshold!
      val skewCpId   = uniqueCpId("cp-clock-skew")
      val skewNowRef = new AtomicReference[Instant](baseTime)
      val skewCp = testKit.spawn(
        ControlPlaneActor(
          controlPlaneId = skewCpId,
          signer = signer,
          settings = makeSettings(stuck = 10.seconds, escalate = 20.seconds, resign = 10.minutes),
          clock = () => skewNowRef.get()
        )
      )
      // Stray ticks when no barrier is active are safe no-ops
      skewCp ! StuckTimerTick
      skewCp ! EscalateTimerTick
      snapshotOf(skewCp).activeBarrier shouldBe None

      skewCp ! InitiateRotationCommand(RotationScope.SystemScope, Set(areaA), None, adminCtx, rotProbe.ref)
      rotProbe.receiveMessage().toOption.get

      // Simulate NTP rollback before initiatedAt -> stays RotationInitiated
      skewNowRef.set(baseTime.minusMillis(50L))
      skewCp ! StuckTimerTick
      snapshotOf(skewCp).activeBarrier.get.barrier.phase shouldBe RotationPhase.RotationInitiated

      // Early tick 40ms before 10s stuck threshold -> stays RotationInitiated and re-arms single timer for 40ms
      skewNowRef.set(baseTime.plusMillis(9960L))
      skewCp ! StuckTimerTick
      snapshotOf(skewCp).activeBarrier.get.barrier.phase shouldBe RotationPhase.RotationInitiated

      // Advance clock to exact stuck threshold (10s) -> re-armed 40ms timer auto-advances Initiated -> Stuck!
      skewNowRef.set(baseTime.plusSeconds(10))
      eventually {
        snapshotOf(skewCp).activeBarrier.get.barrier.phase shouldBe RotationPhase.RotationStuck
      }

      // Early EscalateTimerTick 40ms before 20s escalate threshold -> stays RotationStuck and re-arms single timer for 40ms
      skewNowRef.set(baseTime.plusMillis(19960L))
      skewCp ! EscalateTimerTick
      snapshotOf(skewCp).activeBarrier.get.barrier.phase shouldBe RotationPhase.RotationStuck

      // Advance clock to exact escalate threshold (20s) -> re-armed 40ms timer auto-advances Stuck -> Escalated!
      skewNowRef.set(baseTime.plusSeconds(20))
      eventually {
        snapshotOf(skewCp).activeBarrier.get.barrier.phase shouldBe RotationPhase.RotationEscalated
      }
      testKit.stop(skewCp)

      // 8) Defensive ControlPlaneState replay guards when barrierMeta is None
      val emptyCp = ControlPlaneState.empty("cp-empty", 4)
      emptyCp.applyEvent(ControlPlaneEvent.AreaRotationAckRecorded(areaA, 2L, 1L)) shouldBe emptyCp
      emptyCp.applyEvent(ControlPlaneEvent.RotationStuckMarked(RotationScope.SystemScope, 2L, Set(areaA), 2L)) shouldBe emptyCp
      emptyCp.applyEvent(ControlPlaneEvent.RotationEscalated(RotationScope.SystemScope, 2L, Set(areaA), 3L)) shouldBe emptyCp
    }
  }

  "W2b1-03 ControlPlaneActor 15m/60m BreakpointWait escalation (never auto-release)" should {
    "enforce R-14 single-field perturbation table on TrackBreakpointWaitCommand" in {
      val cpId       = uniqueCpId("cp-bp-perturb")
      val cp         = testKit.spawn(ControlPlaneActor(cpId, signer, makeSettings(), clock = () => baseTime))
      val trackProbe = testKit.createTestProbe[Either[RejectCode, BreakpointWaitEntryView]]()
      val validTs    = baseTime.toEpochMilli
      val h1         = HoldId("hold-bp-1")

      // Flip each of the 5 fields individually to invalid while keeping all other 4 valid
      val invalidCases = Vector(
        (WorkOrderId("  "), lot1, h1, node1, validTs),
        (wo1, LotId(""), h1, node1, validTs),
        (wo1, lot1, HoldId(" "), node1, validTs),
        (wo1, lot1, h1, NodeId(""), validTs),
        (wo1, lot1, h1, node1, 0L),
        (wo1, lot1, h1, node1, -10L)
      )
      invalidCases.foreach { case (w, l, h, n, ts) =>
        cp ! TrackBreakpointWaitCommand(w, l, h, n, ts, trackProbe.ref)
        trackProbe.receiveMessage() shouldBe Left(RejectCode(RejectDisposition.Harmless, CoreRejectCodes.InvalidState))
      }

      // All 5 valid -> succeeds and arms timer
      cp ! TrackBreakpointWaitCommand(wo1, lot1, h1, node1, validTs, trackProbe.ref)
      trackProbe.receiveMessage() shouldBe Right(
        BreakpointWaitEntryView(wo1, lot1, h1, node1, validTs, BreakpointWaitEscalationLevel.None, timerActive = true)
      )
      testKit.stop(cp)
    }

    "auto-rearm early BreakpointWaitTimerTick on clock skew, escalate 15m -> 60m, NEVER auto-release, and rehydrate durably across crash" in {
      val cpId       = uniqueCpId("cp-bp-esc")
      val nowRef     = new AtomicReference[Instant](baseTime)
      val escalated  = new ConcurrentLinkedQueue[(BreakpointWaitEntryView, Long)]()
      val callbacks  = ControlPlaneCallbacks(onBreakpointWaitEscalated = (v, ts) => escalated.add((v, ts)))
      val settings   = makeSettings(bpRemind = 10.seconds, bpEscalate = 20.seconds)
      val cp0        = testKit.spawn(ControlPlaneActor(cpId, signer, settings, callbacks, () => nowRef.get()))
      val trackProbe = testKit.createTestProbe[Either[RejectCode, BreakpointWaitEntryView]]()
      val clearProbe = testKit.createTestProbe[Boolean]()
      val escProbe   = testKit.createTestProbe[Either[RejectCode, BreakpointWaitEscalationResult]]()

      val h1 = HoldId("hold-esc-1")
      val h2 = HoldId("hold-esc-2")
      val k1 = BreakpointWaitKey(lot1, h1)

      // Track h2 (newer) then h1 (older) -> queue MUST be sorted by parkedAtMillis ascending (longest waiting first)
      cp0 ! TrackBreakpointWaitCommand(wo1, lot1, h2, node1, baseTime.toEpochMilli + 500L, trackProbe.ref)
      trackProbe.receiveMessage() shouldBe Right(
        BreakpointWaitEntryView(wo1, lot1, h2, node1, baseTime.toEpochMilli + 500L, BreakpointWaitEscalationLevel.None, timerActive = true)
      )
      cp0 ! TrackBreakpointWaitCommand(wo1, lot1, h1, node1, baseTime.toEpochMilli, trackProbe.ref)
      trackProbe.receiveMessage() shouldBe Right(
        BreakpointWaitEntryView(wo1, lot1, h1, node1, baseTime.toEpochMilli, BreakpointWaitEscalationLevel.None, timerActive = true)
      )
      snapshotOf(cp0).breakpointWaits.map(_.primaryHoldId) shouldBe Vector(h1, h2)

      // Early BreakpointWaitTimerTick 40ms before 10s remind threshold -> stays None and re-arms single timer
      nowRef.set(baseTime.plusMillis(9960L))
      cp0 ! BreakpointWaitTimerTick(k1)
      snapshotOf(cp0).breakpointWaits.head.level shouldBe BreakpointWaitEscalationLevel.None
      snapshotOf(cp0).breakpointWaits.head.timerActive shouldBe true

      // Cross 10s remind threshold -> re-armed timer auto-advances None -> Remind15m
      nowRef.set(baseTime.plusSeconds(10))
      eventually {
        snapshotOf(cp0).breakpointWaits.head.level shouldBe BreakpointWaitEscalationLevel.Remind15m
      }
      snapshotOf(cp0).breakpointWaits.head.timerActive shouldBe true
      escalated.poll()._1.level shouldBe BreakpointWaitEscalationLevel.Remind15m

      // Crash & restart -> transient trackedWaits cleared, durable Remind15m preserved
      testKit.stop(cp0)
      val cp1 = testKit.spawn(ControlPlaneActor(cpId, signer, settings, callbacks, () => nowRef.get()))
      snapshotOf(cp1).breakpointWaits shouldBe Vector.empty
      snapshotOf(cp1).durableBreakpointWaitLevels.get(k1) shouldBe Some(BreakpointWaitEscalationLevel.Remind15m)

      // LotEntity re-pushes TrackBreakpointWait -> rehydrates Remind15m and re-arms 60m timer
      cp1 ! TrackBreakpointWaitCommand(wo1, lot1, h1, node1, baseTime.toEpochMilli, trackProbe.ref)
      trackProbe.receiveMessage() shouldBe Right(
        BreakpointWaitEntryView(wo1, lot1, h1, node1, baseTime.toEpochMilli, BreakpointWaitEscalationLevel.Remind15m, timerActive = true)
      )

      // Early 60m tick 40ms before 20s threshold -> stays Remind15m and re-arms
      nowRef.set(baseTime.plusMillis(19960L))
      cp1 ! BreakpointWaitTimerTick(k1)
      snapshotOf(cp1).breakpointWaits.head.level shouldBe BreakpointWaitEscalationLevel.Remind15m

      // Cross 20s threshold -> auto-advances Remind15m -> Escalated60m, timer stops, entry STAYS PARKED (never auto-released!)
      nowRef.set(baseTime.plusSeconds(20))
      eventually {
        snapshotOf(cp1).breakpointWaits.head.level shouldBe BreakpointWaitEscalationLevel.Escalated60m
      }
      snapshotOf(cp1).breakpointWaits.head.timerActive shouldBe false
      snapshotOf(cp1).breakpointWaits.size shouldBe 1

      // Idempotent EscalateBreakpointWait at Escalated60m
      cp1 ! EscalateBreakpointWaitCommand(lot1, h1, escProbe.ref)
      escProbe.receiveMessage() shouldBe Right(
        BreakpointWaitEscalationResult(
          BreakpointWaitEntryView(wo1, lot1, h1, node1, baseTime.toEpochMilli, BreakpointWaitEscalationLevel.Escalated60m, timerActive = false),
          emitted = false
        )
      )

      // Direct None -> Escalated60m exact boundary (elapsed == bpEscalate = 20s)
      val hDirect = HoldId("hold-esc-direct-60m")
      val directNow = new AtomicReference[Instant](baseTime)
      val directCp = testKit.spawn(ControlPlaneActor(uniqueCpId("cp-bp-direct"), signer, settings, callbacks, () => directNow.get()))
      directCp ! TrackBreakpointWaitCommand(wo1, lot1, hDirect, node1, baseTime.toEpochMilli, trackProbe.ref)
      trackProbe.receiveMessage() shouldBe Right(
        BreakpointWaitEntryView(wo1, lot1, hDirect, node1, baseTime.toEpochMilli, BreakpointWaitEscalationLevel.None, timerActive = true)
      )
      directNow.set(baseTime.plusSeconds(20))
      directCp ! EscalateBreakpointWaitCommand(lot1, hDirect, escProbe.ref)
      escProbe.receiveMessage() shouldBe Right(
        BreakpointWaitEscalationResult(
          BreakpointWaitEntryView(wo1, lot1, hDirect, node1, baseTime.toEpochMilli, BreakpointWaitEscalationLevel.Escalated60m, timerActive = false),
          emitted = true
        )
      )
      testKit.stop(directCp)

      // Explicit ClearBreakpointWait removes transient tracking while preserving durable level
      cp1 ! ClearBreakpointWaitCommand(lot1, h1, clearProbe.ref)
      clearProbe.receiveMessage() shouldBe true
      snapshotOf(cp1).breakpointWaits shouldBe Vector.empty
      snapshotOf(cp1).durableBreakpointWaitLevels.get(k1) shouldBe Some(BreakpointWaitEscalationLevel.Escalated60m)
      testKit.stop(cp1)
    }
  }
}

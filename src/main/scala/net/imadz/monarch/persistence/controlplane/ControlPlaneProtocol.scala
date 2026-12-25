package net.imadz.monarch.persistence.controlplane

import akka.actor.typed.{ActorRef, ActorSystem}
import akka.serialization.SerializationExtension
import net.imadz.monarch.domain._

import java.time.Instant
import scala.concurrent.duration.FiniteDuration

/** Explicit runtime reject codes specific to `ControlPlaneActor`. */
object ControlPlaneRejectCodes {
  val InvalidControlPlaneSettings: String       = "CONTROL_INVALID_SETTINGS"
  val SerializationBindingMissing: String       = "CONTROL_SERIALIZATION_BINDING_MISSING"
  val BreakpointWaitThresholdNotElapsed: String = "BREAKPOINT_WAIT_THRESHOLD_NOT_ELAPSED"
  val UnauthorizedControlToken: String          = "CONTROL_UNAUTHORIZED"
}

/** Durable escalation level for a parked single-step breakpoint wait (never auto-releases). */
sealed trait BreakpointWaitEscalationLevel {
  def name: String
}

object BreakpointWaitEscalationLevel {
  case object None         extends BreakpointWaitEscalationLevel { val name: String = "None"         }
  case object Remind15m    extends BreakpointWaitEscalationLevel { val name: String = "Remind15m"    }
  case object Escalated60m extends BreakpointWaitEscalationLevel { val name: String = "Escalated60m" }
}

/** Composite key identifying a parked breakpoint wait entry owned by `LotEntity` and monitored by `ControlPlaneActor`. */
final case class BreakpointWaitKey(
    lotId: LotId,
    primaryHoldId: HoldId
)

/** Snapshot row for a tracked breakpoint wait in the control-plane pending queue (sorted by wait duration). */
final case class BreakpointWaitEntryView(
    workOrderId: WorkOrderId,
    lotId: LotId,
    primaryHoldId: HoldId,
    targetNode: NodeId,
    parkedAtMillis: Long,
    level: BreakpointWaitEscalationLevel,
    timerActive: Boolean
)

/** Result of an explicit `EscalateBreakpointWaitCommand` evaluation. */
final case class BreakpointWaitEscalationResult(
    entry: BreakpointWaitEntryView,
    emitted: Boolean
)

/** Validated, fully parameterized settings for `ControlPlaneActor` (zero hardcoded defaults per §9.3). */
sealed abstract case class ControlPlaneSettings private (
    rotationStuckThreshold: FiniteDuration,
    rotationEscalateThreshold: FiniteDuration,
    rotationResignInterval: FiniteDuration,
    genProofTtl: FiniteDuration,
    breakpointRemindThreshold: FiniteDuration,
    breakpointEscalateThreshold: FiniteDuration,
    maxExcludedAreas: Int,
    maxTokenAuditRetained: Int,
    snapshotEvery: Int,
    keepNSnapshots: Int
)

object ControlPlaneSettings {

  def create(
      rotationStuckThreshold: FiniteDuration,
      rotationEscalateThreshold: FiniteDuration,
      rotationResignInterval: FiniteDuration,
      genProofTtl: FiniteDuration,
      breakpointRemindThreshold: FiniteDuration,
      breakpointEscalateThreshold: FiniteDuration,
      maxExcludedAreas: Int,
      maxTokenAuditRetained: Int,
      snapshotEvery: Int,
      keepNSnapshots: Int
  ): Either[RejectCode, ControlPlaneSettings] =
    for {
      _ <- requirePositiveDuration("rotationStuckThreshold", rotationStuckThreshold)
      _ <- requirePositiveDuration("rotationEscalateThreshold", rotationEscalateThreshold)
      _ <- requireEscalateAfterStuck(rotationStuckThreshold, rotationEscalateThreshold)
      _ <- requirePositiveDuration("rotationResignInterval", rotationResignInterval)
      _ <- requirePositiveDuration("genProofTtl", genProofTtl)
      _ <- requirePositiveDuration("breakpointRemindThreshold", breakpointRemindThreshold)
      _ <- requirePositiveDuration("breakpointEscalateThreshold", breakpointEscalateThreshold)
      _ <- requireBreakpointEscalateAfterRemind(breakpointRemindThreshold, breakpointEscalateThreshold)
      _ <- requirePositiveInt("maxExcludedAreas", maxExcludedAreas)
      _ <- requirePositiveInt("maxTokenAuditRetained", maxTokenAuditRetained)
      _ <- requirePositiveInt("snapshotEvery", snapshotEvery)
      _ <- requirePositiveInt("keepNSnapshots", keepNSnapshots)
    } yield new ControlPlaneSettings(
      rotationStuckThreshold = rotationStuckThreshold,
      rotationEscalateThreshold = rotationEscalateThreshold,
      rotationResignInterval = rotationResignInterval,
      genProofTtl = genProofTtl,
      breakpointRemindThreshold = breakpointRemindThreshold,
      breakpointEscalateThreshold = breakpointEscalateThreshold,
      maxExcludedAreas = maxExcludedAreas,
      maxTokenAuditRetained = maxTokenAuditRetained,
      snapshotEvery = snapshotEvery,
      keepNSnapshots = keepNSnapshots
    ) {}

  private def requirePositiveDuration(name: String, d: FiniteDuration): Either[RejectCode, Unit] =
    if (d.toNanos > 0L) Right(())
    else Left(CoreRejectCodes.harmless(s"${ControlPlaneRejectCodes.InvalidControlPlaneSettings}:$name"))

  private def requireEscalateAfterStuck(stuck: FiniteDuration, escalate: FiniteDuration): Either[RejectCode, Unit] =
    if (escalate > stuck) Right(())
    else Left(CoreRejectCodes.harmless(s"${ControlPlaneRejectCodes.InvalidControlPlaneSettings}:escalateMustExceedStuck"))

  private def requireBreakpointEscalateAfterRemind(remind: FiniteDuration, escalate: FiniteDuration): Either[RejectCode, Unit] =
    if (escalate > remind) Right(())
    else Left(CoreRejectCodes.harmless(s"${ControlPlaneRejectCodes.InvalidControlPlaneSettings}:breakpointEscalateMustExceedRemind"))

  private def requirePositiveInt(name: String, value: Int): Either[RejectCode, Unit] =
    if (value > 0) Right(())
    else Left(CoreRejectCodes.harmless(s"${ControlPlaneRejectCodes.InvalidControlPlaneSettings}:$name"))
}

/** Audited operator identity and role attached to every control-plane mutation. */
final case class ControlActorContext(
    operatorId: String,
    role: ControlPlaneRole,
    reason: String
) {
  def hasAudit: Boolean = operatorId.trim.nonEmpty && reason.trim.nonEmpty
}

/** Desensitized token issuance audit entry persisted in journal/snapshot (ZERO raw token, ZERO private key). */
final case class TokenAuditRecord(
    tokenFingerprintSha256: String,
    issuerId: String,
    keyId: String,
    scope: TokenScope,
    generations: TokenGenerations,
    expiresAtMillis: Long,
    issuedAtMillis: Long,
    operatorId: String,
    reason: String
)

/** Durable metadata of an active P5 rotation barrier (extending domain `RotationBarrier` with U-3 timestamps & audit). */
final case class ActiveBarrierMetadata(
    barrier: RotationBarrier,
    initiatedAtMillis: Long,
    stuckAtMillis: Option[Long],
    escalatedAtMillis: Option[Long],
    operatorId: String,
    reason: String
)

/** Side-effect callbacks injected into `ControlPlaneActor` to broadcast `GEN|v1` to area managers and alert ops. */
final case class ControlPlaneCallbacks(
    onBroadcastGeneration: (Set[AreaId], UpdateAuthoritativeGeneration) => Unit = (_, _) => (),
    onBarrierStuck: (RotationBarrier, Set[AreaId]) => Unit = (_, _) => (),
    onBarrierEscalated: (RotationBarrier, Set[AreaId]) => Unit = (_, _) => (),
    onBreakpointWaitEscalated: (BreakpointWaitEntryView, Long) => Unit = (_, _) => ()
)

/** Read-only snapshot view of `ControlPlaneActor` aligned with P0 §4.2 `ControlPlaneView`. */
final case class ControlPlaneView(
    controlPlaneId: String,
    authoritative: AuthoritativeGenerations,
    activeBarrier: Option[ActiveBarrierMetadata],
    excludedAreas: Set[AreaId],
    expiryBounds: TokenExpiryBounds,
    breakpointPolicy: BreakpointPolicy,
    recentTokenAudits: Vector[TokenAuditRecord],
    barrierDriverActive: Boolean,
    breakpointWaits: Vector[BreakpointWaitEntryView] = Vector.empty,
    durableBreakpointWaitLevels: Map[BreakpointWaitKey, BreakpointWaitEscalationLevel] = Map.empty
)

/** Requested breakpoint policy scope in command payload (explicitly rejecting `GlobalSingleStep` fail-closed). */
sealed trait BreakpointScopeRequest

object BreakpointScopeRequest {
  final case class LotNodes(
      workOrderId: WorkOrderId,
      lotIds: Set[LotId],
      targetNodes: Set[NodeId]
  ) extends BreakpointScopeRequest

  /** Explicitly rejected fail-closed with `BREAKPOINT_GLOBAL_SCOPE_FORBIDDEN` (REQ-3.10 / F-13). */
  case object GlobalSingleStepForbidden extends BreakpointScopeRequest
}

/** Command protocol for event-sourced `ControlPlaneActor` (partitioned into sealed sub-hierarchies so every
  * handler maintains 100% `-Werror` exhaustiveness without silent `case _` wildcards).
  */
sealed trait ControlPlaneCommand
sealed trait RotationCommand   extends ControlPlaneCommand
sealed trait GovernanceCommand extends ControlPlaneCommand
sealed trait TimerCommand      extends ControlPlaneCommand

object ControlPlaneCommand {

  final case class InitiateRotationCommand(
      scope: RotationScope,
      expectedAreas: Set[AreaId],
      jumpTo: Option[Long],
      actor: ControlActorContext,
      replyTo: ActorRef[Either[RejectCode, UpdateAuthoritativeGeneration]]
  ) extends RotationCommand

  final case class RecordAreaAckCommand(
      areaId: AreaId,
      ackGeneration: Long,
      replyTo: ActorRef[Either[RejectCode, AreaAckResult]]
  ) extends RotationCommand

  final case class MarkRotationStuckCommand(
      replyTo: ActorRef[Either[RejectCode, UpdateAuthoritativeGeneration]]
  ) extends RotationCommand

  final case class EscalateRotationCommand(
      replyTo: ActorRef[Either[RejectCode, ControlPlaneView]]
  ) extends RotationCommand

  final case class SupersedeRotationCommand(
      scope: RotationScope,
      expectedAreas: Set[AreaId],
      jumpTo: Long,
      actor: ControlActorContext,
      replyTo: ActorRef[Either[RejectCode, UpdateAuthoritativeGeneration]]
  ) extends RotationCommand

  final case class UnlockBarrierWithExclusionsCommand(
      areasToExclude: Set[AreaId],
      fenceConfirmation: BarrierFenceConfirmation,
      actor: ControlActorContext,
      replyTo: ActorRef[Either[RejectCode, BarrierExclusionCommitResult]]
  ) extends RotationCommand

  final case class RecordExcludedAreaRejoinedCommand(
      areaId: AreaId,
      syncedGenerations: AuthoritativeGenerations,
      proofAckValid: Boolean,
      replyTo: ActorRef[Either[RejectCode, ExcludedAreaRejoinResult]]
  ) extends RotationCommand

  final case class IssueTokenCommand(
      scope: TokenScope,
      expiresAt: Instant,
      actor: ControlActorContext,
      replyTo: ActorRef[Either[RejectCode, IssueToken]]
  ) extends GovernanceCommand

  final case class UpsertBreakpointPolicyCommand(
      ruleId: BreakpointRuleId,
      scopeRequest: BreakpointScopeRequest,
      attribution: JudgeAttribution,
      actor: ControlActorContext,
      replyTo: ActorRef[Either[RejectCode, BreakpointPolicy]]
  ) extends GovernanceCommand

  final case class RemoveBreakpointPolicyCommand(
      ruleId: BreakpointRuleId,
      actor: ControlActorContext,
      replyTo: ActorRef[Either[RejectCode, BreakpointPolicy]]
  ) extends GovernanceCommand

  final case class TrackBreakpointWaitCommand(
      workOrderId: WorkOrderId,
      lotId: LotId,
      primaryHoldId: HoldId,
      targetNode: NodeId,
      parkedAtMillis: Long,
      replyTo: ActorRef[Either[RejectCode, BreakpointWaitEntryView]]
  ) extends GovernanceCommand

  final case class ClearBreakpointWaitCommand(
      lotId: LotId,
      primaryHoldId: HoldId,
      replyTo: ActorRef[Boolean]
  ) extends GovernanceCommand

  final case class EscalateBreakpointWaitCommand(
      lotId: LotId,
      primaryHoldId: HoldId,
      replyTo: ActorRef[Either[RejectCode, BreakpointWaitEscalationResult]]
  ) extends GovernanceCommand

  final case class GetControlPlaneSnapshot(
      replyTo: ActorRef[ControlPlaneView]
  ) extends GovernanceCommand

  private[controlplane] case object StuckTimerTick                                       extends TimerCommand
  private[controlplane] case object EscalateTimerTick                                    extends TimerCommand
  private[controlplane] case object ResignTimerTick                                      extends TimerCommand
  private[controlplane] final case class BreakpointWaitTimerTick(key: BreakpointWaitKey) extends TimerCommand
  private[controlplane] case object StopControlPlane                                     extends TimerCommand
}

/** Fail-closed startup validation ensuring `ControlPlaneEvent` and `ControlPlaneState` use protobuf (zero Jackson/Java). */
object ControlPlaneSerialization {

  def validate(system: ActorSystem[_]): Either[RejectCode, Unit] = {
    val serialization = SerializationExtension(system)
    val requiredTypes: Vector[(String, Class[_ <: AnyRef])] = Vector(
      "ControlPlaneEvent" -> classOf[ControlPlaneEvent],
      "ControlPlaneState" -> classOf[ControlPlaneState]
    )
    val invalid = requiredTypes.flatMap { case (label, clazz) =>
      try {
        val ser = serialization.serializerFor(clazz)
        if (ser.identifier == ControlPlaneSerializer.Identifier) None
        else Some(s"$label:${ser.getClass.getName}")
      } catch {
        case _: java.io.NotSerializableException =>
          Some(s"$label:unbound")
      }
    }
    if (invalid.isEmpty) {
      Right(())
    } else {
      Left(
        CoreRejectCodes.harmless(
          s"${ControlPlaneRejectCodes.SerializationBindingMissing}:${invalid.mkString(",")}"
        )
      )
    }
  }
}

package net.imadz.monarch.persistence.equipment

import akka.actor.typed.{ActorRef, ActorSystem}
import akka.serialization.SerializationExtension
import net.imadz.monarch.domain._
import net.imadz.monarch.persistence.controlplane.ControlActorContext
import net.imadz.monarch.persistence.custody.{CustodyLocationRef, CustodyReservationId}

import scala.concurrent.duration.FiniteDuration

/** Explicit runtime reject codes specific to `EquipmentHost` persistence and lifecycle enforcement. */
object EquipmentHostRejectCodes {
  val InvalidHostSettings: String            = "HOST_INVALID_SETTINGS"
  val SerializationBindingMissing: String    = "HOST_SERIALIZATION_BINDING_MISSING"
  val HeartbeatTimeout: String               = "HOST_HEARTBEAT_TIMEOUT"
  val PrepareHookException: String           = "HOST_PREPARE_HOOK_EXCEPTION"
  val StartHookException: String             = "HOST_START_HOOK_EXCEPTION"
  val PauseHookException: String             = "HOST_PAUSE_HOOK_EXCEPTION"
  val ResumeHookException: String            = "HOST_RESUME_HOOK_EXCEPTION"
  val GracefulStopHookException: String      = "HOST_GRACEFUL_STOP_HOOK_EXCEPTION"
  val AbortHookException: String             = "HOST_ABORT_HOOK_EXCEPTION"
  val PassivateHookException: String         = "HOST_PASSIVATE_HOOK_EXCEPTION"
  val RecoveryDecodeFailed: String           = "HOST_RECOVERY_DECODE_FAILED"
  val RecoveryHookFailed: String             = "HOST_RECOVERY_HOOK_FAILED"
  val TransitionTimedOut: String             = "HOST_TRANSITION_TIMEOUT"
  val AbortedOutcomeReason: String           = "HOST_ABORTED"
  val StartFailedOutcomeReason: String       = "HOST_START_FAILED"
  val PassivationInProgress: String          = "HOST_PASSIVATION_IN_PROGRESS"
  val InvalidProvenanceTimestamp: String     = "HOST_INVALID_PROVENANCE_TIMESTAMP"
  val FeedbackProcessBatchMismatch: String   = "HOST_FEEDBACK_PROCESS_BATCH_MISMATCH"
  val VerificationAuditRequired: String      = "HOST_VERIFICATION_AUDIT_REQUIRED"
  val HostNotInVerification: String          = "HOST_NOT_IN_VERIFICATION"
  val UnloadReservationRequired: String      = "UNLOAD_RESERVATION_REQUIRED"
  val ReservationExpired: String             = "RESERVATION_EXPIRED"
  val ReservationMismatch: String            = "RESERVATION_MISMATCH"
  val PrepareItemCountMismatch: String       = "HOST_PREPARE_ITEM_COUNT_MISMATCH"
}

/** Validated, fully parameterized settings for `EquipmentHost` (zero hardcoded timeout or backoff defaults). */
sealed abstract case class EquipmentHostSettings private (
    payloadCodecSettings: PayloadCodecSettings,
    heartbeatTimeout: FiniteDuration,
    feedbackAckRetryInterval: FiniteDuration,
    passivateRetryBackoff: FiniteDuration,
    passivateMaxRetries: Int,
    transitionTimeout: Option[FiniteDuration],
    snapshotEvery: Int,
    keepNSnapshots: Int,
    maxOccupancyHistorySize: Int,
    requireCustodyReservation: Boolean
)

object EquipmentHostSettings {

  def create(
      payloadCodecSettings: PayloadCodecSettings,
      heartbeatTimeout: FiniteDuration,
      feedbackAckRetryInterval: FiniteDuration,
      passivateRetryBackoff: FiniteDuration,
      passivateMaxRetries: Int,
      transitionTimeout: Option[FiniteDuration],
      snapshotEvery: Int,
      keepNSnapshots: Int,
      maxOccupancyHistorySize: Int = BoundedIdempotencyWindow.DefaultMaxSize,
      requireCustodyReservation: Boolean = true
  ): Either[RejectCode, EquipmentHostSettings] =
    for {
      _ <- requirePositiveDuration("heartbeatTimeout", heartbeatTimeout)
      _ <- requirePositiveDuration("feedbackAckRetryInterval", feedbackAckRetryInterval)
      _ <- requirePositiveDuration("passivateRetryBackoff", passivateRetryBackoff)
      _ <- requireNonNegativeInt("passivateMaxRetries", passivateMaxRetries)
      _ <- requireOptionalPositiveDuration("transitionTimeout", transitionTimeout)
      _ <- requirePositiveInt("snapshotEvery", snapshotEvery)
      _ <- requirePositiveInt("keepNSnapshots", keepNSnapshots)
      _ <- requirePositiveInt("maxOccupancyHistorySize", maxOccupancyHistorySize)
    } yield new EquipmentHostSettings(
      payloadCodecSettings = payloadCodecSettings,
      heartbeatTimeout = heartbeatTimeout,
      feedbackAckRetryInterval = feedbackAckRetryInterval,
      passivateRetryBackoff = passivateRetryBackoff,
      passivateMaxRetries = passivateMaxRetries,
      transitionTimeout = transitionTimeout,
      snapshotEvery = snapshotEvery,
      keepNSnapshots = keepNSnapshots,
      maxOccupancyHistorySize = maxOccupancyHistorySize,
      requireCustodyReservation = requireCustodyReservation
    ) {}

  private def requirePositiveDuration(name: String, d: FiniteDuration): Either[RejectCode, Unit] =
    if (d.toNanos > 0L) Right(())
    else Left(CoreRejectCodes.harmless(s"${EquipmentHostRejectCodes.InvalidHostSettings}:$name"))

  private def requireOptionalPositiveDuration(name: String, opt: Option[FiniteDuration]): Either[RejectCode, Unit] =
    opt match {
      case Some(d) => requirePositiveDuration(name, d)
      case None    => Right(())
    }

  private def requireNonNegativeInt(name: String, value: Int): Either[RejectCode, Unit] =
    if (value >= 0) Right(())
    else Left(CoreRejectCodes.harmless(s"${EquipmentHostRejectCodes.InvalidHostSettings}:$name"))

  private def requirePositiveInt(name: String, value: Int): Either[RejectCode, Unit] =
    if (value > 0) Right(())
    else Left(CoreRejectCodes.harmless(s"${EquipmentHostRejectCodes.InvalidHostSettings}:$name"))
}

/** Classification of why processing completed on a unit and entered the decoupled feedback outbox. */
sealed trait HostCompletionKind

object HostCompletionKind {
  case object TerminalReport  extends HostCompletionKind
  case object GracefulStopped extends HostCompletionKind
  case object Aborted         extends HostCompletionKind
  case object UncertainFault  extends HostCompletionKind
}

/** Durable store-and-forward feedback envelope held in the independent outbox until `FeedbackAck`.
  * Completely decoupled from physical `OccupancyPhase` and capacity release.
  */
final case class HostFeedbackEnvelope(
    feedbackId: FeedbackId,
    equipmentId: EquipmentId,
    areaId: AreaId,
    equipmentAreaBatchId: EquipmentAreaBatchId,
    processBatchId: ProcessBatchId,
    workOrderId: WorkOrderId,
    lotId: LotId,
    nodeId: NodeId,
    taskRunEpoch: Long,
    completionKind: HostCompletionKind,
    rawFeedback: Option[EncodedPayload],
    uncertainReason: Option[String],
    completedAtMillis: Long
)

/** Injected side-effect ports decoupling `EquipmentHost` from upstream actors and read models. */
final case class EquipmentHostCallbacks[RawFeedback](
    onCapacityReleased: (EquipmentId, EquipmentAreaBatchId, Long) => Unit = (_, _, _) => (),
    onPrepareRejected: PrepareRejectionFact => Unit = _ => (),
    onDeliverFeedback: HostFeedbackEnvelope => Unit = _ => (),
    onProgressReport: (EquipmentId, EquipmentAreaBatchId, RawFeedback) => Unit = (_: EquipmentId, _: EquipmentAreaBatchId, _: RawFeedback) => (),
    onHeartbeatLost: (EquipmentId, EquipmentAreaBatchId, Long, String) => Unit = (_, _, _, _) => (),
    onDangerousKeepAliveAlert: (EquipmentId, RejectCode) => Unit = (_, _) => ()
)

/** Operator-verified resolution path unfreezing a unit held in verification (`(Idle, Occupied)` or failed stop/timeout). */
sealed trait VerificationResolution

object VerificationResolution {

  /** Physical verification confirmed the unit never started processing: releases occupancy directly to `Available`. */
  case object ConfirmedNotStarted extends VerificationResolution

  /** Physical verification confirmed the unit has safely stopped with material present: moves to `StoppedAwaitingUnload`. */
  case object ConfirmedStoppedAwaitingUnload extends VerificationResolution
}

/** Fail-closed proof of destination custody required on `ReportMaterialDeparted` when `requireCustodyReservation` is
  * enabled (Reserve-Before-Unload).
  */
sealed trait CustodyHandoffProof {
  def kindName: String
}

object CustodyHandoffProof {
  val NoneName: String                 = "None"
  val ReservedDestinationName: String  = "ReservedDestination"
  val TerminalVerifiedExitName: String = "TerminalVerifiedExit"

  final case class ReservedDestination(
      reservationId: CustodyReservationId,
      destinationRef: CustodyLocationRef,
      processBatchId: ProcessBatchId,
      equipmentAreaBatchId: EquipmentAreaBatchId,
      leaseExpiresAtMillis: Long
  ) extends CustodyHandoffProof {
    override val kindName: String = ReservedDestinationName
  }

  final case class TerminalVerifiedExit(
      actor: ControlActorContext,
      exitRef: Option[String] = None
  ) extends CustodyHandoffProof {
    override val kindName: String = TerminalVerifiedExitName
  }
}

/** Durable audit record persisted on `MaterialDepartedRecorded` when a custody handoff proof is validated. */
sealed trait MaterialDepartedHandoffRecord {
  def kindName: String
}

object MaterialDepartedHandoffRecord {

  final case class ReservedDestinationRecord(
      reservationId: CustodyReservationId,
      destinationRef: CustodyLocationRef
  ) extends MaterialDepartedHandoffRecord {
    override val kindName: String = CustodyHandoffProof.ReservedDestinationName
  }

  final case class TerminalVerifiedExitRecord(
      operatorId: String,
      reason: String,
      exitRef: Option[String] = None
  ) extends MaterialDepartedHandoffRecord {
    override val kindName: String = CustodyHandoffProof.TerminalVerifiedExitName
  }
}

private[equipment] object EquipmentHostHandoffValidator {

  def validate(
      requireReservation: Boolean,
      proofOpt: Option[CustodyHandoffProof],
      event: MaterialDeparted,
      activeTask: Option[HostActiveTaskContext],
      nowMillis: Long
  ): Either[RejectCode, Option[MaterialDepartedHandoffRecord]] =
    if (!requireReservation) {
      Right(None)
    } else {
      proofOpt match {
        case None =>
          Left(CoreRejectCodes.harmless(EquipmentHostRejectCodes.UnloadReservationRequired))
        case Some(proof) =>
          validateProof(proof, event, activeTask, nowMillis).map(Some.apply)
      }
    }

  private def validateProof(
      proof: CustodyHandoffProof,
      event: MaterialDeparted,
      activeTask: Option[HostActiveTaskContext],
      nowMillis: Long
  ): Either[RejectCode, MaterialDepartedHandoffRecord] = proof match {
    case res: CustodyHandoffProof.ReservedDestination =>
      validateReserved(res, event, activeTask, nowMillis)
    case term: CustodyHandoffProof.TerminalVerifiedExit =>
      validateTerminalExit(term)
  }

  private def validateReserved(
      res: CustodyHandoffProof.ReservedDestination,
      event: MaterialDeparted,
      activeTask: Option[HostActiveTaskContext],
      nowMillis: Long
  ): Either[RejectCode, MaterialDepartedHandoffRecord] = {
    val resId = res.reservationId.value.trim
    val dest  = res.destinationRef.value.trim
    if (resId.isEmpty || dest.isEmpty) {
      Left(CoreRejectCodes.harmless(EquipmentHostRejectCodes.UnloadReservationRequired))
    } else if (nowMillis >= res.leaseExpiresAtMillis || event.atMillis >= res.leaseExpiresAtMillis) {
      Left(CoreRejectCodes.harmless(EquipmentHostRejectCodes.ReservationExpired))
    } else if (!reservedBatchMatches(res, event, activeTask)) {
      Left(CoreRejectCodes.harmless(EquipmentHostRejectCodes.ReservationMismatch))
    } else {
      Right(
        MaterialDepartedHandoffRecord.ReservedDestinationRecord(
          reservationId = CustodyReservationId(resId),
          destinationRef = CustodyLocationRef(dest)
        )
      )
    }
  }

  private def reservedBatchMatches(
      res: CustodyHandoffProof.ReservedDestination,
      event: MaterialDeparted,
      activeTask: Option[HostActiveTaskContext]
  ): Boolean = activeTask match {
    case None => false
    case Some(task) =>
      res.processBatchId.value.trim.nonEmpty &&
      res.equipmentAreaBatchId.value.trim.nonEmpty &&
      res.processBatchId == task.processBatchId &&
      res.equipmentAreaBatchId == event.areaBatchId
  }

  private def validateTerminalExit(
      term: CustodyHandoffProof.TerminalVerifiedExit
  ): Either[RejectCode, MaterialDepartedHandoffRecord] = {
    val op  = term.actor.operatorId.trim
    val rsn = term.actor.reason.trim
    val invalidExitRef = term.exitRef match {
      case Some(raw) => raw.trim.isEmpty
      case None      => false
    }
    if (!term.actor.role.canOperate) {
      Left(CoreRejectCodes.harmless(CoreRejectCodes.ControlPermissionDenied))
    } else if (op.isEmpty || rsn.isEmpty || invalidExitRef) {
      Left(CoreRejectCodes.harmless(CoreRejectCodes.ControlAuditRequired))
    } else {
      Right(MaterialDepartedHandoffRecord.TerminalVerifiedExitRecord(op, rsn, term.exitRef.map(_.trim)))
    }
  }
}

/** Immutable read-only snapshot view returned by `GetHostSnapshot`. */
final case class EquipmentHostView(
    equipmentId: EquipmentId,
    areaId: AreaId,
    executionState: EquipmentState,
    occupancyPhase: OccupancyPhase,
    activeAreaBatchId: Option[EquipmentAreaBatchId],
    taskRunEpoch: Long,
    epochValid: Boolean,
    transitionEpoch: Long,
    authoritativeGenerations: AuthoritativeGenerations,
    activeStartGen: Option[TokenGenerations],
    externalTicketRef: Option[ExternalTicketRef],
    provenanceAnchor: Option[EquipmentProvenanceAnchor],
    heartbeatLost: Boolean,
    heartbeatLostReason: Option[String],
    verificationRequired: Boolean,
    verificationReason: Option[String],
    pendingOutboxIds: Vector[FeedbackId],
    keepAliveAlert: Boolean,
    activeWorkOrderId: Option[WorkOrderId] = None,
    activeLotId: Option[LotId] = None,
    activeItemCount: Option[Long] = None
)

/** Sealed command hierarchy accepted by an `EquipmentHost` entity. */
sealed trait EquipmentHostCommand[In, RawFeedback]

object EquipmentHostCommand {

  /** Channel 1 (`GEN|v1`): sole authoritative path permitted to advance `AuthoritativeGenerations`. */
  final case class ApplyGenerationUpdate[In, RawFeedback](
      cmd: UpdateAuthoritativeGeneration,
      replyTo: ActorRef[Either[RejectCode, GenerationUpdateAck]]
  ) extends EquipmentHostCommand[In, RawFeedback]

  /** Channel 2 (`TOK|v1`): lifecycle advance and control commands (NEVER mutate `authGen`). */
  final case class PrepareCommand[In, RawFeedback](
      workOrderId: WorkOrderId,
      lotId: LotId,
      processBatchId: ProcessBatchId,
      nodeId: NodeId,
      equipmentAreaBatchId: EquipmentAreaBatchId,
      input: In,
      token: FencingToken,
      replyTo: ActorRef[HostCommandReply],
      itemCount: Option[Long] = None
  ) extends EquipmentHostCommand[In, RawFeedback]

  final case class StartCommand[In, RawFeedback](
      token: FencingToken,
      replyTo: ActorRef[HostCommandReply]
  ) extends EquipmentHostCommand[In, RawFeedback]

  final case class PauseCommand[In, RawFeedback](
      token: FencingToken,
      replyTo: ActorRef[HostCommandReply]
  ) extends EquipmentHostCommand[In, RawFeedback]

  final case class ResumeCommand[In, RawFeedback](
      token: FencingToken,
      replyTo: ActorRef[HostCommandReply]
  ) extends EquipmentHostCommand[In, RawFeedback]

  final case class GracefulStopCommand[In, RawFeedback](
      token: FencingToken,
      replyTo: ActorRef[HostCommandReply]
  ) extends EquipmentHostCommand[In, RawFeedback]

  final case class AbortCommand[In, RawFeedback](
      token: FencingToken,
      replyTo: ActorRef[HostCommandReply]
  ) extends EquipmentHostCommand[In, RawFeedback]

  /** Adapter-emitted progress or terminal report bound strictly to `(equipmentAreaBatchId, taskRunEpoch)`. */
  final case class ReportFromEquipment[In, RawFeedback](
      equipmentAreaBatchId: EquipmentAreaBatchId,
      taskRunEpoch: Long,
      report: EquipmentReport[RawFeedback],
      replyTo: ActorRef[Either[RejectCode, Unit]]
  ) extends EquipmentHostCommand[In, RawFeedback]

  /** Physical Moment 2: authoritative departure reported by equipment/adapter (`needsPostConditioning` flag). */
  final case class ReportMaterialDeparted[In, RawFeedback](
      event: MaterialDeparted,
      replyTo: ActorRef[Either[RejectCode, OccupancyTransitionReply]],
      custodyHandoff: Option[CustodyHandoffProof] = None
  ) extends EquipmentHostCommand[In, RawFeedback]

  /** Physical Moment 3: authoritative post-conditioning completion reported by equipment/adapter. */
  final case class ReportPostConditioningCompleted[In, RawFeedback](
      event: PostConditioningCompleted,
      replyTo: ActorRef[Either[RejectCode, OccupancyTransitionReply]]
  ) extends EquipmentHostCommand[In, RawFeedback]

  /** Communication-layer receipt clearing an entry from the independent `FeedbackOutbox`. */
  final case class ReceiveFeedbackAck[In, RawFeedback](
      ack: FeedbackAck,
      replyTo: ActorRef[Either[RejectCode, Unit]]
  ) extends EquipmentHostCommand[In, RawFeedback]

  /** Idle passivation request; legal ONLY when `Idle && Available`. */
  final case class RequestPassivate[In, RawFeedback](
      replyTo: ActorRef[HostCommandReply]
  ) extends EquipmentHostCommand[In, RawFeedback]

  /** Authenticated operator verification resolution unfreezing `(Idle, Occupied)` or failed-stop/timeout holds. */
  final case class ResolveVerificationCommand[In, RawFeedback](
      resolution: VerificationResolution,
      token: FencingToken,
      operatorId: String,
      reason: String,
      replyTo: ActorRef[HostCommandReply]
  ) extends EquipmentHostCommand[In, RawFeedback]

  /** Read-only query returning the current `EquipmentHostView`. */
  final case class GetHostSnapshot[In, RawFeedback](
      replyTo: ActorRef[EquipmentHostView]
  ) extends EquipmentHostCommand[In, RawFeedback]

  // Internal async completion & timer signals (never persisted, never on wire)
  private[equipment] final case class PrepareHookSettled[In, RawFeedback](
      taskRunEpoch: Long,
      transitionEpoch: Long,
      result: Either[RejectCode, Unit],
      replyTo: ActorRef[HostCommandReply]
  ) extends EquipmentHostCommand[In, RawFeedback]

  private[equipment] final case class StartHookSettled[In, RawFeedback](
      taskRunEpoch: Long,
      transitionEpoch: Long,
      result: Either[RejectCode, Option[ExternalTicketRef]],
      replyTo: ActorRef[HostCommandReply]
  ) extends EquipmentHostCommand[In, RawFeedback]

  private[equipment] final case class PauseHookSettled[In, RawFeedback](
      taskRunEpoch: Long,
      transitionEpoch: Long,
      result: Either[RejectCode, Unit],
      replyTo: ActorRef[HostCommandReply]
  ) extends EquipmentHostCommand[In, RawFeedback]

  private[equipment] final case class ResumeHookSettled[In, RawFeedback](
      taskRunEpoch: Long,
      transitionEpoch: Long,
      result: Either[RejectCode, Unit],
      replyTo: ActorRef[HostCommandReply]
  ) extends EquipmentHostCommand[In, RawFeedback]

  private[equipment] final case class GracefulStopHookSettled[In, RawFeedback](
      taskRunEpoch: Long,
      transitionEpoch: Long,
      result: Either[RejectCode, Unit],
      replyTo: ActorRef[HostCommandReply]
  ) extends EquipmentHostCommand[In, RawFeedback]

  private[equipment] final case class AbortHookSettled[In, RawFeedback](
      taskRunEpoch: Long,
      transitionEpoch: Long,
      result: Either[RejectCode, Unit],
      replyTo: Option[ActorRef[HostCommandReply]]
  ) extends EquipmentHostCommand[In, RawFeedback]

  private[equipment] final case class PassivateHookSettled[In, RawFeedback](
      passivateEpoch: Long,
      attempt: Int,
      result: Either[RejectCode, Unit],
      replyTo: ActorRef[HostCommandReply]
  ) extends EquipmentHostCommand[In, RawFeedback]

  private[equipment] final case class PassivateRetryTick[In, RawFeedback](
      passivateEpoch: Long,
      attempt: Int,
      replyTo: ActorRef[HostCommandReply]
  ) extends EquipmentHostCommand[In, RawFeedback]

  private[equipment] final case class HeartbeatCheckTick[In, RawFeedback](
      taskRunEpoch: Long
  ) extends EquipmentHostCommand[In, RawFeedback]

  private[equipment] final case class OutboxRedeliverTick[In, RawFeedback]()
      extends EquipmentHostCommand[In, RawFeedback]

  private[equipment] final case class TransitionTimeoutTick[In, RawFeedback](
      taskRunEpoch: Long,
      transitionEpoch: Long,
      expectedState: EquipmentState,
      replyTo: Option[ActorRef[HostCommandReply]]
  ) extends EquipmentHostCommand[In, RawFeedback]

  private[equipment] final case class RecoveryHookSettled[In, RawFeedback](
      result: Either[RejectCode, Unit]
  ) extends EquipmentHostCommand[In, RawFeedback]
}

/** Fail-closed startup verifier guaranteeing protobuf serialization bindings for `EquipmentHost` journal types. */
object EquipmentHostSerialization {

  def validate(system: ActorSystem[_]): Either[RejectCode, Unit] = {
    val serialization = SerializationExtension(system)
    val requiredTypes: Vector[(String, Class[_ <: AnyRef])] = Vector(
      "EquipmentHostEvent" -> classOf[EquipmentHostEvent],
      "EquipmentHostState" -> classOf[EquipmentHostState]
    )
    val invalid = requiredTypes.flatMap { case (label, clazz) =>
      try {
        val ser = serialization.serializerFor(clazz)
        if (ser.identifier == EquipmentHostSerializer.Identifier) None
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
          s"${EquipmentHostRejectCodes.SerializationBindingMissing}:${invalid.mkString(",")}"
        )
      )
    }
  }
}

package net.imadz.monarch.persistence.equipment

import akka.actor.ExtendedActorSystem
import akka.serialization.SerializerWithStringManifest
import com.google.protobuf.ByteString
import net.imadz.monarch.domain._
import net.imadz.monarch.persistence.custody.{CustodyLocationRef, CustodyReservationId}
import net.imadz.monarch.persistence.equipment.proto._

/** Journal/snapshot Protobuf serializer for `EquipmentHost` (Wave 2a1).
  *
  * Identifier 77102180 and manifests EHE1 / EHS1 are frozen once written to a journal:
  * never change the identifier or reuse it for another type.
  * Zero Java serialization and zero Jackson reflection.
  */
final class EquipmentHostSerializer(system: ExtendedActorSystem) extends SerializerWithStringManifest {
  override val identifier: Int = EquipmentHostSerializer.Identifier

  override def manifest(value: AnyRef): String = value match {
    case _: EquipmentHostEvent => EquipmentHostSerializer.EventManifest
    case _: EquipmentHostState => EquipmentHostSerializer.StateManifest
    case _                     => throw new IllegalArgumentException("unsupported equipment host persistence value")
  }

  override def toBinary(value: AnyRef): Array[Byte] = value match {
    case e: EquipmentHostEvent => EquipmentHostProtoConverters.eventToProto(e).toByteArray
    case s: EquipmentHostState => EquipmentHostProtoConverters.stateToProto(s).toByteArray
    case _                     => throw new IllegalArgumentException("unsupported equipment host persistence value")
  }

  override def fromBinary(bytes: Array[Byte], manifest: String): AnyRef = manifest match {
    case EquipmentHostSerializer.EventManifest =>
      EquipmentHostProtoConverters.eventFromProto(EquipmentHostEventPO.parseFrom(bytes))
    case EquipmentHostSerializer.StateManifest =>
      EquipmentHostProtoConverters.stateFromProto(EquipmentHostStatePO.parseFrom(bytes))
    case _ =>
      throw new IllegalArgumentException(s"unsupported equipment host persistence manifest: $manifest")
  }
}

object EquipmentHostSerializer {
  val Identifier: Int       = 77102180
  val EventManifest: String = "EHE1"
  val StateManifest: String = "EHS1"
}

private[equipment] object EquipmentHostProtoConverters {
  import EquipmentHostEvent._
  import EquipmentHostEventPO.Event

  private val CurrentSchemaVersion: Int = 1

  private val StateToCode: Map[EquipmentState, Int] = Map(
    EquipmentState.Idle      -> 1,
    EquipmentState.Preparing -> 2,
    EquipmentState.Ready     -> 3,
    EquipmentState.Starting  -> 4,
    EquipmentState.Running   -> 5,
    EquipmentState.Pausing   -> 6,
    EquipmentState.Paused    -> 7,
    EquipmentState.Resuming  -> 8,
    EquipmentState.Stopping  -> 9,
    EquipmentState.Aborting  -> 10
  )
  private val CodeToState: Map[Int, EquipmentState] = StateToCode.map(_.swap)

  private val PhaseToCode: Map[OccupancyPhase, Int] = Map(
    OccupancyPhase.Available             -> 1,
    OccupancyPhase.Occupied              -> 2,
    OccupancyPhase.StoppedAwaitingUnload -> 3,
    OccupancyPhase.PostConditioning      -> 4
  )
  private val CodeToPhase: Map[Int, OccupancyPhase] = PhaseToCode.map(_.swap)

  private val DispositionToCode: Map[RejectDisposition, Int] = Map(
    RejectDisposition.Retryable          -> 1,
    RejectDisposition.Harmless           -> 2,
    RejectDisposition.DangerousKeepAlive -> 3
  )
  private val CodeToDisposition: Map[Int, RejectDisposition] = DispositionToCode.map(_.swap)

  private val PrepareDispToCode: Map[PrepareFailureDisposition, Int] = Map(
    PrepareFailureDisposition.RetrySameStep       -> 1,
    PrepareFailureDisposition.ConfigFixRequired   -> 2,
    PrepareFailureDisposition.HoldForVerification -> 3
  )
  private val CodeToPrepareDisp: Map[Int, PrepareFailureDisposition] = PrepareDispToCode.map(_.swap)

  private val CompletionKindToCode: Map[HostCompletionKind, Int] = Map(
    HostCompletionKind.TerminalReport  -> 1,
    HostCompletionKind.GracefulStopped -> 2,
    HostCompletionKind.Aborted         -> 3,
    HostCompletionKind.UncertainFault  -> 4
  )
  private val CodeToCompletionKind: Map[Int, HostCompletionKind] = CompletionKindToCode.map(_.swap)

  private val ResolutionToCode: Map[VerificationResolution, Int] = Map(
    VerificationResolution.ConfirmedNotStarted            -> 1,
    VerificationResolution.ConfirmedStoppedAwaitingUnload -> 2
  )
  private val CodeToResolution: Map[Int, VerificationResolution] = ResolutionToCode.map(_.swap)

  private def requireSchema(version: Int): Unit =
    if (version != CurrentSchemaVersion) {
      throw new IllegalArgumentException(s"unsupported equipment host schema_version: $version")
    }

  private def requirePresent[A](opt: Option[A], fieldName: String): A =
    opt.getOrElse(throw new IllegalArgumentException(s"missing required field: $fieldName"))

  private def lookup[A](table: Map[Int, A], code: Int, label: String): A =
    table.getOrElse(code, throw new IllegalArgumentException(s"unknown $label code: $code"))

  def eventToProto(event: EquipmentHostEvent): EquipmentHostEventPO = {
    val arm = event match {
      case e: HostFencingEvent                => encodeFencingEvent(e)
      case e: HostPrepareStartEvent           => encodePrepareStartEvent(e)
      case e: HostPauseResumeEvent            => encodePauseResumeEvent(e)
      case e: HostStopAndFaultEvent           => encodeStopAndFaultEvent(e)
      case e: HostCompletionAndOccupancyEvent => encodeCompletionAndOccupancyEvent(e)
    }
    EquipmentHostEventPO(schemaVersion = CurrentSchemaVersion, event = arm)
  }

  def eventFromProto(po: EquipmentHostEventPO): EquipmentHostEvent = {
    requireSchema(po.schemaVersion)
    decodePrepareStartEvent(po.event)
      .orElse(decodePauseResumeEvent(po.event))
      .orElse(decodeStopAndFaultEvent(po.event))
      .orElse(decodeCompletionAndFencingEvent(po.event))
      .getOrElse(throw new IllegalArgumentException("equipment host event with empty oneof"))
  }

  def stateToProto(state: EquipmentHostState): EquipmentHostStatePO =
    EquipmentHostStatePO(
      schemaVersion = CurrentSchemaVersion,
      equipmentId = state.equipmentId.value,
      areaId = state.areaId.value,
      executionState = StateToCode(state.executionState),
      occupancyPhase = PhaseToCode(state.occupancy.phase),
      activeAreaBatchId = state.occupancy.activeAreaBatchId.map(_.value),
      taskRunEpoch = state.occupancy.taskRunEpoch,
      epochValid = state.occupancy.epochValid,
      transitionEpoch = state.transitionEpoch,
      systemGen = state.authoritative.system,
      workOrderGens = state.authoritative.workOrders.map { case (k, v) => k.value -> v },
      lotGens = state.authoritative.lots.map { case (k, v) => k.value -> v },
      areaGens = state.authoritative.areas.map { case (k, v) => k.value -> v },
      activeTask = state.activeTask.map(activeTaskToProto),
      provenanceAnchor = state.provenanceAnchor.map(anchorToProto),
      appliedDepartures = state.occupancy.appliedDepartures.order
        .map { case (id, ep) => HostMomentKeyPO(id.value, ep) },
      appliedConditionings = state.occupancy.appliedConditionings.order
        .map { case (id, ep) => HostMomentKeyPO(id.value, ep) },
      pendingOutbox = state.orderedOutboxEntries.map(outboxToProto),
      keepAliveAlert = state.keepAliveAlert,
      occupancyHistoryMaxSize = state.occupancy.appliedDepartures.maxSize
    )

  def stateFromProto(po: EquipmentHostStatePO): EquipmentHostState = {
    requireSchema(po.schemaVersion)
    val maxHistory =
      if (po.occupancyHistoryMaxSize > 0) po.occupancyHistoryMaxSize else BoundedIdempotencyWindow.DefaultMaxSize
    val occupancy = OccupancyLifecycle
      .fromPersisted(
        phase = lookup(CodeToPhase, po.occupancyPhase, "occupancy_phase"),
        activeAreaBatchId = po.activeAreaBatchId.map(EquipmentAreaBatchId.apply),
        taskRunEpoch = po.taskRunEpoch,
        epochValid = po.epochValid,
        departures = po.appliedDepartures.map(k => (EquipmentAreaBatchId(k.equipmentAreaBatchId), k.taskRunEpoch)).toVector,
        conditionings =
          po.appliedConditionings.map(k => (EquipmentAreaBatchId(k.equipmentAreaBatchId), k.taskRunEpoch)).toVector,
        maxHistorySize = maxHistory
      )
      .fold(c => throw new IllegalArgumentException(c.businessCode), identity)
    val auth = AuthoritativeGenerations(
      system = po.systemGen,
      workOrders = po.workOrderGens.map { case (k, v) => WorkOrderId(k) -> v },
      lots = po.lotGens.map { case (k, v) => LotId(k) -> v },
      areas = po.areaGens.map { case (k, v) => AreaId(k) -> v }
    )
    val outbox = po.pendingOutbox.map(outboxFromProto).map(e => e.feedbackId -> e).toMap
    EquipmentHostState(
      equipmentId = EquipmentId(po.equipmentId),
      areaId = AreaId(po.areaId),
      executionState = lookup(CodeToState, po.executionState, "execution_state"),
      occupancy = occupancy,
      transitionEpoch = po.transitionEpoch,
      authoritative = auth,
      activeTask = po.activeTask.map(activeTaskFromProto),
      provenanceAnchor = po.provenanceAnchor.map(anchorFromProto),
      pendingOutbox = outbox,
      keepAliveAlert = po.keepAliveAlert
    )
  }

  private def encodeFencingEvent(event: HostFencingEvent): Event = event match {
    case HostAuthoritativeGenerationUpdated(scope, newGen, at) =>
      Event.AuthGenerationUpdated(HostAuthoritativeGenerationUpdatedPO(Some(scopeToProto(scope)), newGen, at))
  }

  private def encodePrepareStartEvent(event: HostPrepareStartEvent): Event = event match {
    case e: PrepareRequested =>
      Event.PrepareRequested(
        HostPrepareRequestedPO(
          equipmentId = e.equipmentId.value,
          areaId = e.areaId.value,
          equipmentAreaBatchId = e.equipmentAreaBatchId.value,
          workOrderId = e.workOrderId.value,
          lotId = e.lotId.value,
          processBatchId = e.processBatchId.value,
          nodeId = e.nodeId.value,
          taskRunEpoch = e.taskRunEpoch,
          transitionEpoch = e.transitionEpoch,
          startGen = Some(gensToProto(e.startGen)),
          frozenPayload = Some(payloadToProto(e.frozenPayload)),
          enteredAtMillis = e.enteredAtMillis,
          itemCount = e.itemCount
        )
      )
    case e: PrepareSucceeded =>
      Event.PrepareSucceeded(HostPrepareSucceededPO(e.equipmentAreaBatchId.value, e.taskRunEpoch, e.transitionEpoch, e.atMillis))
    case e: PrepareRejected =>
      Event.PrepareRejected(
        HostPrepareRejectedPO(
          e.equipmentAreaBatchId.value,
          e.taskRunEpoch,
          e.transitionEpoch,
          Some(rejectToProto(e.code)),
          PrepareDispToCode(e.failureDisposition),
          e.atMillis
        )
      )
    case e: StartRequested =>
      Event.StartRequested(HostStartRequestedPO(e.equipmentAreaBatchId.value, e.taskRunEpoch, e.transitionEpoch, e.atMillis))
    case e: Started =>
      Event.Started(
        HostStartedPO(e.equipmentAreaBatchId.value, e.taskRunEpoch, e.transitionEpoch, e.externalTicketRef.map(_.value), e.atMillis)
      )
    case e: StartFailed =>
      Event.StartFailed(
        HostStartFailedPO(
          e.equipmentAreaBatchId.value,
          e.taskRunEpoch,
          e.transitionEpoch,
          Some(rejectToProto(e.code)),
          Some(outboxToProto(e.outboxEntry)),
          e.atMillis
        )
      )
  }

  private def encodePauseResumeEvent(event: HostPauseResumeEvent): Event = event match {
    case e: PauseRequested =>
      Event.PauseRequested(HostPauseRequestedPO(e.equipmentAreaBatchId.value, e.taskRunEpoch, e.transitionEpoch, e.atMillis))
    case e: Paused =>
      Event.Paused(HostPausedPO(e.equipmentAreaBatchId.value, e.taskRunEpoch, e.transitionEpoch, e.atMillis))
    case e: PauseFailed =>
      Event.PauseFailed(
        HostPauseFailedPO(e.equipmentAreaBatchId.value, e.taskRunEpoch, e.transitionEpoch, Some(rejectToProto(e.code)), e.enterVerification, e.atMillis)
      )
    case e: ResumeRequested =>
      Event.ResumeRequested(HostResumeRequestedPO(e.equipmentAreaBatchId.value, e.taskRunEpoch, e.transitionEpoch, e.atMillis))
    case e: Resumed =>
      Event.Resumed(HostResumedPO(e.equipmentAreaBatchId.value, e.taskRunEpoch, e.transitionEpoch, e.atMillis))
    case e: ResumeFailed =>
      Event.ResumeFailed(
        HostResumeFailedPO(e.equipmentAreaBatchId.value, e.taskRunEpoch, e.transitionEpoch, Some(rejectToProto(e.code)), e.enterVerification, e.atMillis)
      )
  }

  private def encodeStopAndFaultEvent(event: HostStopAndFaultEvent): Event = event match {
    case e: GracefulStopRequested =>
      Event.GracefulStopRequested(
        HostGracefulStopRequestedPO(e.equipmentAreaBatchId.value, e.taskRunEpoch, e.transitionEpoch, e.atMillis)
      )
    case e: GracefulStopFailed =>
      Event.GracefulStopFailed(
        HostGracefulStopFailedPO(
          e.equipmentAreaBatchId.value,
          e.taskRunEpoch,
          e.transitionEpoch,
          Some(rejectToProto(e.code)),
          e.enterVerification,
          e.atMillis
        )
      )
    case e: AbortRequested =>
      Event.AbortRequested(HostAbortRequestedPO(e.equipmentAreaBatchId.value, e.taskRunEpoch, e.transitionEpoch, e.atMillis))
    case e: AbortFailed =>
      Event.AbortFailed(
        HostAbortFailedPO(e.equipmentAreaBatchId.value, e.taskRunEpoch, e.transitionEpoch, Some(rejectToProto(e.code)), e.atMillis)
      )
    case e: TransitionTimedOutRecorded =>
      Event.TransitionTimedOut(
        HostTransitionTimedOutPO(
          e.equipmentId.value,
          e.areaId.value,
          e.equipmentAreaBatchId.value,
          e.taskRunEpoch,
          e.transitionEpoch,
          StateToCode(e.timedOutState),
          e.detailCode,
          e.atMillis
        )
      )
  }

  private def encodeCompletionAndOccupancyEvent(event: HostCompletionAndOccupancyEvent): Event = event match {
    case e: ProcessingCompletedRecorded =>
      Event.ProcessingCompleted(
        HostProcessingCompletedPO(
          e.equipmentId.value,
          e.areaId.value,
          e.equipmentAreaBatchId.value,
          e.taskRunEpoch,
          e.transitionEpoch,
          Some(outboxToProto(e.outboxEntry)),
          e.completedAtMillis
        )
      )
    case e: HeartbeatLostRecorded =>
      Event.HeartbeatLost(
        HostHeartbeatLostPO(e.equipmentId.value, e.areaId.value, e.equipmentAreaBatchId.value, e.taskRunEpoch, e.reason, e.detectedAtMillis)
      )
    case e: MaterialDepartedRecorded =>
      Event.MaterialDeparted(materialDepartedToProto(e))
    case e: PostConditioningCompletedRecorded =>
      Event.PostConditioningCompleted(
        HostPostConditioningCompletedPO(e.equipmentId.value, e.areaId.value, e.equipmentAreaBatchId.value, e.taskRunEpoch, e.completedAtMillis)
      )
    case e: FeedbackAcked =>
      Event.FeedbackAcked(HostFeedbackAckedPO(e.processBatchId.value, e.feedbackId.value, e.ackedAtMillis))
    case e: PassivationRecorded =>
      Event.PassivationRecorded(
        HostPassivationRecordedPO(
          e.equipmentId.value,
          e.areaId.value,
          DispositionToCode(e.disposition),
          e.detailCode,
          e.keptAlive,
          e.atMillis
        )
      )
    case e: VerificationResolved =>
      Event.VerificationResolved(
        HostVerificationResolvedPO(
          e.equipmentId.value,
          e.areaId.value,
          e.equipmentAreaBatchId.value,
          e.taskRunEpoch,
          e.transitionEpoch,
          ResolutionToCode(e.resolution),
          e.operatorId,
          e.reason,
          e.atMillis,
          e.outboxEntry.map(outboxToProto)
        )
      )
  }

  private def decodePrepareStartEvent(ev: Event): Option[EquipmentHostEvent] = ev match {
    case Event.PrepareRequested(p) =>
      Some(
        PrepareRequested(
          equipmentId = EquipmentId(p.equipmentId),
          areaId = AreaId(p.areaId),
          equipmentAreaBatchId = EquipmentAreaBatchId(p.equipmentAreaBatchId),
          workOrderId = WorkOrderId(p.workOrderId),
          lotId = LotId(p.lotId),
          processBatchId = ProcessBatchId(p.processBatchId),
          nodeId = NodeId(p.nodeId),
          taskRunEpoch = p.taskRunEpoch,
          transitionEpoch = p.transitionEpoch,
          startGen = gensFromProto(requirePresent(p.startGen, "start_gen")),
          frozenPayload = payloadFromProto(requirePresent(p.frozenPayload, "frozen_payload")),
          enteredAtMillis = p.enteredAtMillis,
          itemCount = validateOptionalPositiveLong(p.itemCount, "item_count")
        )
      )
    case Event.PrepareSucceeded(p) =>
      Some(PrepareSucceeded(EquipmentAreaBatchId(p.equipmentAreaBatchId), p.taskRunEpoch, p.transitionEpoch, p.atMillis))
    case Event.PrepareRejected(p) =>
      Some(
        PrepareRejected(
          EquipmentAreaBatchId(p.equipmentAreaBatchId),
          p.taskRunEpoch,
          p.transitionEpoch,
          rejectFromProto(requirePresent(p.code, "code")),
          lookup(CodeToPrepareDisp, p.failureDisposition, "prepare_failure_disposition"),
          p.atMillis
        )
      )
    case Event.StartRequested(p) =>
      Some(StartRequested(EquipmentAreaBatchId(p.equipmentAreaBatchId), p.taskRunEpoch, p.transitionEpoch, p.atMillis))
    case Event.Started(p) =>
      Some(
        Started(
          EquipmentAreaBatchId(p.equipmentAreaBatchId),
          p.taskRunEpoch,
          p.transitionEpoch,
          p.externalTicketRef.map(ExternalTicketRef.apply),
          p.atMillis
        )
      )
    case Event.StartFailed(p) =>
      Some(
        StartFailed(
          EquipmentAreaBatchId(p.equipmentAreaBatchId),
          p.taskRunEpoch,
          p.transitionEpoch,
          rejectFromProto(requirePresent(p.code, "code")),
          outboxFromProto(requirePresent(p.outboxEntry, "outbox_entry")),
          p.atMillis
        )
      )
    case _ => None
  }

  private def decodePauseResumeEvent(ev: Event): Option[EquipmentHostEvent] = ev match {
    case Event.PauseRequested(p) =>
      Some(PauseRequested(EquipmentAreaBatchId(p.equipmentAreaBatchId), p.taskRunEpoch, p.transitionEpoch, p.atMillis))
    case Event.Paused(p) =>
      Some(Paused(EquipmentAreaBatchId(p.equipmentAreaBatchId), p.taskRunEpoch, p.transitionEpoch, p.atMillis))
    case Event.PauseFailed(p) =>
      Some(
        PauseFailed(
          EquipmentAreaBatchId(p.equipmentAreaBatchId),
          p.taskRunEpoch,
          p.transitionEpoch,
          rejectFromProto(requirePresent(p.code, "code")),
          p.enterVerification,
          p.atMillis
        )
      )
    case Event.ResumeRequested(p) =>
      Some(ResumeRequested(EquipmentAreaBatchId(p.equipmentAreaBatchId), p.taskRunEpoch, p.transitionEpoch, p.atMillis))
    case Event.Resumed(p) =>
      Some(Resumed(EquipmentAreaBatchId(p.equipmentAreaBatchId), p.taskRunEpoch, p.transitionEpoch, p.atMillis))
    case Event.ResumeFailed(p) =>
      Some(
        ResumeFailed(
          EquipmentAreaBatchId(p.equipmentAreaBatchId),
          p.taskRunEpoch,
          p.transitionEpoch,
          rejectFromProto(requirePresent(p.code, "code")),
          p.enterVerification,
          p.atMillis
        )
      )
    case _ => None
  }

  private def decodeStopAndFaultEvent(ev: Event): Option[EquipmentHostEvent] = ev match {
    case Event.GracefulStopRequested(p) =>
      Some(GracefulStopRequested(EquipmentAreaBatchId(p.equipmentAreaBatchId), p.taskRunEpoch, p.transitionEpoch, p.atMillis))
    case Event.GracefulStopFailed(p) =>
      Some(
        GracefulStopFailed(
          EquipmentAreaBatchId(p.equipmentAreaBatchId),
          p.taskRunEpoch,
          p.transitionEpoch,
          rejectFromProto(requirePresent(p.code, "code")),
          p.enterVerification,
          p.atMillis
        )
      )
    case Event.AbortRequested(p) =>
      Some(AbortRequested(EquipmentAreaBatchId(p.equipmentAreaBatchId), p.taskRunEpoch, p.transitionEpoch, p.atMillis))
    case Event.AbortFailed(p) =>
      Some(
        AbortFailed(
          EquipmentAreaBatchId(p.equipmentAreaBatchId),
          p.taskRunEpoch,
          p.transitionEpoch,
          rejectFromProto(requirePresent(p.code, "code")),
          p.atMillis
        )
      )
    case Event.TransitionTimedOut(p) =>
      Some(
        TransitionTimedOutRecorded(
          EquipmentId(p.equipmentId),
          AreaId(p.areaId),
          EquipmentAreaBatchId(p.equipmentAreaBatchId),
          p.taskRunEpoch,
          p.transitionEpoch,
          lookup(CodeToState, p.timedOutState, "timed_out_state"),
          p.detailCode,
          p.atMillis
        )
      )
    case _ => None
  }

  private def decodeCompletionAndFencingEvent(ev: Event): Option[EquipmentHostEvent] = ev match {
    case Event.AuthGenerationUpdated(p) =>
      Some(
        HostAuthoritativeGenerationUpdated(
          scopeFromProto(requirePresent(p.scope, "scope")),
          p.newGeneration,
          p.atMillis
        )
      )
    case Event.ProcessingCompleted(p) =>
      Some(
        ProcessingCompletedRecorded(
          EquipmentId(p.equipmentId),
          AreaId(p.areaId),
          EquipmentAreaBatchId(p.equipmentAreaBatchId),
          p.taskRunEpoch,
          p.transitionEpoch,
          outboxFromProto(requirePresent(p.outboxEntry, "outbox_entry")),
          p.completedAtMillis
        )
      )
    case Event.HeartbeatLost(p) =>
      Some(
        HeartbeatLostRecorded(
          EquipmentId(p.equipmentId),
          AreaId(p.areaId),
          EquipmentAreaBatchId(p.equipmentAreaBatchId),
          p.taskRunEpoch,
          p.reason,
          p.detectedAtMillis
        )
      )
    case Event.MaterialDeparted(p) =>
      Some(materialDepartedFromProto(p))
    case Event.PostConditioningCompleted(p) =>
      Some(
        PostConditioningCompletedRecorded(
          EquipmentId(p.equipmentId),
          AreaId(p.areaId),
          EquipmentAreaBatchId(p.equipmentAreaBatchId),
          p.taskRunEpoch,
          p.completedAtMillis
        )
      )
    case Event.FeedbackAcked(p) =>
      Some(FeedbackAcked(ProcessBatchId(p.processBatchId), FeedbackId(p.feedbackId), p.ackedAtMillis))
    case Event.PassivationRecorded(p) =>
      Some(
        PassivationRecorded(
          EquipmentId(p.equipmentId),
          AreaId(p.areaId),
          lookup(CodeToDisposition, p.disposition, "reject_disposition"),
          p.detailCode,
          p.keptAlive,
          p.atMillis
        )
      )
    case Event.VerificationResolved(p) =>
      Some(
        VerificationResolved(
          EquipmentId(p.equipmentId),
          AreaId(p.areaId),
          EquipmentAreaBatchId(p.equipmentAreaBatchId),
          p.taskRunEpoch,
          p.transitionEpoch,
          lookup(CodeToResolution, p.resolution, "verification_resolution"),
          p.operatorId,
          p.reason,
          p.atMillis,
          p.outboxEntry.map(outboxFromProto)
        )
      )
    case _ => None
  }

  private def scopeToProto(scope: RotationScope): HostRotationScopePO = scope match {
    case RotationScope.SystemScope        => HostRotationScopePO(kind = 1)
    case RotationScope.WorkOrderScope(wo) => HostRotationScopePO(kind = 2, workOrderId = wo.value)
    case RotationScope.LotScope(wo, lot)  => HostRotationScopePO(kind = 3, workOrderId = wo.value, lotId = lot.value)
    case RotationScope.AreaScope(area)    => HostRotationScopePO(kind = 4, areaId = area.value)
  }

  private def scopeFromProto(po: HostRotationScopePO): RotationScope = po.kind match {
    case 1 => RotationScope.SystemScope
    case 2 => RotationScope.WorkOrderScope(WorkOrderId(po.workOrderId))
    case 3 => RotationScope.LotScope(WorkOrderId(po.workOrderId), LotId(po.lotId))
    case 4 => RotationScope.AreaScope(AreaId(po.areaId))
    case k => throw new IllegalArgumentException(s"unknown rotation scope kind: $k")
  }

  private def gensToProto(g: TokenGenerations): HostTokenGenerationsPO =
    HostTokenGenerationsPO(g.system, g.workOrder, g.lot, g.area)

  private def gensFromProto(p: HostTokenGenerationsPO): TokenGenerations =
    TokenGenerations(p.system, p.workOrder, p.lot, p.area)

  private def payloadToProto(p: EncodedPayload): HostEncodedPayloadPO =
    HostEncodedPayloadPO(p.codecTypeId, p.schemaVersion, ByteString.copyFrom(p.bytes))

  private def payloadFromProto(p: HostEncodedPayloadPO): EncodedPayload =
    EncodedPayload.fromBytes(p.codecTypeId, p.schemaVersion, p.payload.toByteArray)

  private def rejectToProto(r: RejectCode): HostRejectCodePO =
    HostRejectCodePO(DispositionToCode(r.disposition), r.businessCode)

  private def rejectFromProto(p: HostRejectCodePO): RejectCode =
    RejectCode(lookup(CodeToDisposition, p.disposition, "reject_disposition"), p.businessCode)

  private def anchorToProto(a: EquipmentProvenanceAnchor): HostProvenanceAnchorPO =
    HostProvenanceAnchorPO(a.equipmentId.value, a.areaId.value, a.equipmentAreaBatchId.value, a.enteredAtMillis, a.departedAtMillis)

  private def anchorFromProto(p: HostProvenanceAnchorPO): EquipmentProvenanceAnchor =
    EquipmentProvenanceAnchor(
      EquipmentId(p.equipmentId),
      AreaId(p.areaId),
      EquipmentAreaBatchId(p.equipmentAreaBatchId),
      p.enteredAtMillis,
      p.departedAtMillis
    )

  private def activeTaskToProto(t: HostActiveTaskContext): HostActiveTaskPO =
    HostActiveTaskPO(
      workOrderId = t.workOrderId.value,
      lotId = t.lotId.value,
      processBatchId = t.processBatchId.value,
      nodeId = t.nodeId.value,
      equipmentAreaBatchId = t.equipmentAreaBatchId.value,
      startGen = Some(gensToProto(t.startGen)),
      frozenPayload = Some(payloadToProto(t.frozenPayload)),
      externalTicketRef = t.externalTicketRef.map(_.value),
      heartbeatLost = t.heartbeatLost,
      heartbeatLostReason = t.heartbeatLostReason,
      verificationRequired = t.verificationRequired,
      verificationReason = t.verificationReason,
      itemCount = t.itemCount
    )

  private def activeTaskFromProto(p: HostActiveTaskPO): HostActiveTaskContext =
    HostActiveTaskContext(
      workOrderId = WorkOrderId(p.workOrderId),
      lotId = LotId(p.lotId),
      processBatchId = ProcessBatchId(p.processBatchId),
      nodeId = NodeId(p.nodeId),
      equipmentAreaBatchId = EquipmentAreaBatchId(p.equipmentAreaBatchId),
      startGen = gensFromProto(requirePresent(p.startGen, "start_gen")),
      frozenPayload = payloadFromProto(requirePresent(p.frozenPayload, "frozen_payload")),
      externalTicketRef = p.externalTicketRef.map(ExternalTicketRef.apply),
      heartbeatLost = p.heartbeatLost,
      heartbeatLostReason = p.heartbeatLostReason,
      verificationRequired = p.verificationRequired,
      verificationReason = p.verificationReason,
      itemCount = validateOptionalPositiveLong(p.itemCount, "item_count")
    )

  private def validateOptionalPositiveLong(opt: Option[Long], fieldName: String): Option[Long] =
    opt match {
      case Some(v) if v <= 0L => throw new IllegalArgumentException(s"$fieldName must be > 0, got: $v")
      case other              => other
    }

  private def requireNonBlankOpt(opt: Option[String], fieldName: String): String =
    opt match {
      case Some(raw) if raw.trim.nonEmpty => raw
      case _                              => throw new IllegalArgumentException(s"missing or blank required field: $fieldName")
    }

  private def requireAbsentOpt(opt: Option[String], fieldName: String): Unit =
    if (opt.isDefined) {
      throw new IllegalArgumentException(s"unexpected field for custody_handoff_kind: $fieldName")
    }

  private def validateOptionalNonBlank(opt: Option[String], fieldName: String): Option[String] =
    opt match {
      case Some(raw) if raw.trim.isEmpty => throw new IllegalArgumentException(s"blank optional field: $fieldName")
      case other                         => other
    }

  private def materialDepartedToProto(e: MaterialDepartedRecorded): HostMaterialDepartedPO = {
    val base = HostMaterialDepartedPO(
      equipmentId = e.equipmentId.value,
      areaId = e.areaId.value,
      equipmentAreaBatchId = e.equipmentAreaBatchId.value,
      taskRunEpoch = e.taskRunEpoch,
      needsPostConditioning = e.needsPostConditioning,
      departedAtMillis = e.departedAtMillis
    )
    e.handoffRecord match {
      case None => base
      case Some(r: MaterialDepartedHandoffRecord.ReservedDestinationRecord) =>
        base.copy(
          custodyHandoffKind = Some(r.kindName),
          custodyReservationId = Some(r.reservationId.value),
          custodyDestinationRef = Some(r.destinationRef.value)
        )
      case Some(t: MaterialDepartedHandoffRecord.TerminalVerifiedExitRecord) =>
        base.copy(
          custodyHandoffKind = Some(t.kindName),
          terminalExitOperatorId = Some(t.operatorId),
          terminalExitReason = Some(t.reason),
          terminalExitRef = t.exitRef
        )
    }
  }

  private def materialDepartedFromProto(p: HostMaterialDepartedPO): MaterialDepartedRecorded =
    MaterialDepartedRecorded(
      equipmentId = EquipmentId(p.equipmentId),
      areaId = AreaId(p.areaId),
      equipmentAreaBatchId = EquipmentAreaBatchId(p.equipmentAreaBatchId),
      taskRunEpoch = p.taskRunEpoch,
      needsPostConditioning = p.needsPostConditioning,
      departedAtMillis = p.departedAtMillis,
      handoffRecord = decodeHandoffRecord(p)
    )

  private def decodeHandoffRecord(p: HostMaterialDepartedPO): Option[MaterialDepartedHandoffRecord] =
    p.custodyHandoffKind match {
      case None =>
        requireAbsentOpt(p.custodyReservationId, "custody_reservation_id")
        requireAbsentOpt(p.custodyDestinationRef, "custody_destination_ref")
        requireAbsentOpt(p.terminalExitOperatorId, "terminal_exit_operator_id")
        requireAbsentOpt(p.terminalExitReason, "terminal_exit_reason")
        requireAbsentOpt(p.terminalExitRef, "terminal_exit_ref")
        None
      case Some(CustodyHandoffProof.ReservedDestinationName) =>
        requireAbsentOpt(p.terminalExitOperatorId, "terminal_exit_operator_id")
        requireAbsentOpt(p.terminalExitReason, "terminal_exit_reason")
        requireAbsentOpt(p.terminalExitRef, "terminal_exit_ref")
        Some(
          MaterialDepartedHandoffRecord.ReservedDestinationRecord(
            reservationId = CustodyReservationId(requireNonBlankOpt(p.custodyReservationId, "custody_reservation_id")),
            destinationRef = CustodyLocationRef(requireNonBlankOpt(p.custodyDestinationRef, "custody_destination_ref"))
          )
        )
      case Some(CustodyHandoffProof.TerminalVerifiedExitName) =>
        requireAbsentOpt(p.custodyReservationId, "custody_reservation_id")
        requireAbsentOpt(p.custodyDestinationRef, "custody_destination_ref")
        Some(
          MaterialDepartedHandoffRecord.TerminalVerifiedExitRecord(
            operatorId = requireNonBlankOpt(p.terminalExitOperatorId, "terminal_exit_operator_id"),
            reason = requireNonBlankOpt(p.terminalExitReason, "terminal_exit_reason"),
            exitRef = validateOptionalNonBlank(p.terminalExitRef, "terminal_exit_ref")
          )
        )
      case Some(other) =>
        throw new IllegalArgumentException(s"unknown custody_handoff_kind: $other")
    }

  private def outboxToProto(e: HostFeedbackEnvelope): HostOutboxEntryPO =
    HostOutboxEntryPO(
      feedbackId = e.feedbackId.value,
      equipmentId = e.equipmentId.value,
      areaId = e.areaId.value,
      equipmentAreaBatchId = e.equipmentAreaBatchId.value,
      processBatchId = e.processBatchId.value,
      workOrderId = e.workOrderId.value,
      lotId = e.lotId.value,
      nodeId = e.nodeId.value,
      taskRunEpoch = e.taskRunEpoch,
      completionKind = CompletionKindToCode(e.completionKind),
      rawFeedback = e.rawFeedback.map(payloadToProto),
      uncertainReason = e.uncertainReason,
      completedAtMillis = e.completedAtMillis
    )

  private def outboxFromProto(p: HostOutboxEntryPO): HostFeedbackEnvelope =
    HostFeedbackEnvelope(
      feedbackId = FeedbackId(p.feedbackId),
      equipmentId = EquipmentId(p.equipmentId),
      areaId = AreaId(p.areaId),
      equipmentAreaBatchId = EquipmentAreaBatchId(p.equipmentAreaBatchId),
      processBatchId = ProcessBatchId(p.processBatchId),
      workOrderId = WorkOrderId(p.workOrderId),
      lotId = LotId(p.lotId),
      nodeId = NodeId(p.nodeId),
      taskRunEpoch = p.taskRunEpoch,
      completionKind = lookup(CodeToCompletionKind, p.completionKind, "completion_kind"),
      rawFeedback = p.rawFeedback.map(payloadFromProto),
      uncertainReason = p.uncertainReason,
      completedAtMillis = p.completedAtMillis
    )
}

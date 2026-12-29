package net.imadz.monarch.persistence.equipment

import net.imadz.monarch.domain._

/** Active task context persisted with the host until `MaterialDeparted` invalidates `taskRunEpoch`. */
final case class HostActiveTaskContext(
    workOrderId: WorkOrderId,
    lotId: LotId,
    processBatchId: ProcessBatchId,
    nodeId: NodeId,
    equipmentAreaBatchId: EquipmentAreaBatchId,
    startGen: TokenGenerations,
    frozenPayload: EncodedPayload,
    externalTicketRef: Option[ExternalTicketRef] = None,
    heartbeatLost: Boolean = false,
    heartbeatLostReason: Option[String] = None,
    verificationRequired: Boolean = false,
    verificationReason: Option[String] = None,
    itemCount: Option[Long] = None
)

/** Sealed journal event hierarchy for `EquipmentHost` partitioned into 5 sub-hierarchies for bounded CCN. */
sealed trait EquipmentHostEvent

sealed trait HostFencingEvent                extends EquipmentHostEvent
sealed trait HostPrepareStartEvent           extends EquipmentHostEvent
sealed trait HostPauseResumeEvent            extends EquipmentHostEvent
sealed trait HostStopAndFaultEvent           extends EquipmentHostEvent
sealed trait HostCompletionAndOccupancyEvent extends EquipmentHostEvent

object EquipmentHostEvent {

  final case class HostAuthoritativeGenerationUpdated(
      scope: RotationScope,
      newGeneration: Long,
      atMillis: Long
  ) extends HostFencingEvent

  final case class PrepareRequested(
      equipmentId: EquipmentId,
      areaId: AreaId,
      equipmentAreaBatchId: EquipmentAreaBatchId,
      workOrderId: WorkOrderId,
      lotId: LotId,
      processBatchId: ProcessBatchId,
      nodeId: NodeId,
      taskRunEpoch: Long,
      transitionEpoch: Long,
      startGen: TokenGenerations,
      frozenPayload: EncodedPayload,
      enteredAtMillis: Long,
      itemCount: Option[Long] = None
  ) extends HostPrepareStartEvent

  final case class PrepareSucceeded(
      equipmentAreaBatchId: EquipmentAreaBatchId,
      taskRunEpoch: Long,
      transitionEpoch: Long,
      atMillis: Long
  ) extends HostPrepareStartEvent

  final case class PrepareRejected(
      equipmentAreaBatchId: EquipmentAreaBatchId,
      taskRunEpoch: Long,
      transitionEpoch: Long,
      code: RejectCode,
      failureDisposition: PrepareFailureDisposition,
      atMillis: Long
  ) extends HostPrepareStartEvent

  final case class StartRequested(
      equipmentAreaBatchId: EquipmentAreaBatchId,
      taskRunEpoch: Long,
      transitionEpoch: Long,
      atMillis: Long
  ) extends HostPrepareStartEvent

  final case class Started(
      equipmentAreaBatchId: EquipmentAreaBatchId,
      taskRunEpoch: Long,
      transitionEpoch: Long,
      externalTicketRef: Option[ExternalTicketRef],
      atMillis: Long
  ) extends HostPrepareStartEvent

  final case class StartFailed(
      equipmentAreaBatchId: EquipmentAreaBatchId,
      taskRunEpoch: Long,
      transitionEpoch: Long,
      code: RejectCode,
      outboxEntry: HostFeedbackEnvelope,
      atMillis: Long
  ) extends HostPrepareStartEvent

  final case class PauseRequested(
      equipmentAreaBatchId: EquipmentAreaBatchId,
      taskRunEpoch: Long,
      transitionEpoch: Long,
      atMillis: Long
  ) extends HostPauseResumeEvent

  final case class Paused(
      equipmentAreaBatchId: EquipmentAreaBatchId,
      taskRunEpoch: Long,
      transitionEpoch: Long,
      atMillis: Long
  ) extends HostPauseResumeEvent

  final case class PauseFailed(
      equipmentAreaBatchId: EquipmentAreaBatchId,
      taskRunEpoch: Long,
      transitionEpoch: Long,
      code: RejectCode,
      enterVerification: Boolean,
      atMillis: Long
  ) extends HostPauseResumeEvent

  final case class ResumeRequested(
      equipmentAreaBatchId: EquipmentAreaBatchId,
      taskRunEpoch: Long,
      transitionEpoch: Long,
      atMillis: Long
  ) extends HostPauseResumeEvent

  final case class Resumed(
      equipmentAreaBatchId: EquipmentAreaBatchId,
      taskRunEpoch: Long,
      transitionEpoch: Long,
      atMillis: Long
  ) extends HostPauseResumeEvent

  final case class ResumeFailed(
      equipmentAreaBatchId: EquipmentAreaBatchId,
      taskRunEpoch: Long,
      transitionEpoch: Long,
      code: RejectCode,
      enterVerification: Boolean,
      atMillis: Long
  ) extends HostPauseResumeEvent

  final case class GracefulStopRequested(
      equipmentAreaBatchId: EquipmentAreaBatchId,
      taskRunEpoch: Long,
      transitionEpoch: Long,
      atMillis: Long
  ) extends HostStopAndFaultEvent

  final case class GracefulStopFailed(
      equipmentAreaBatchId: EquipmentAreaBatchId,
      taskRunEpoch: Long,
      transitionEpoch: Long,
      code: RejectCode,
      enterVerification: Boolean,
      atMillis: Long
  ) extends HostStopAndFaultEvent

  final case class AbortRequested(
      equipmentAreaBatchId: EquipmentAreaBatchId,
      taskRunEpoch: Long,
      transitionEpoch: Long,
      atMillis: Long
  ) extends HostStopAndFaultEvent

  final case class AbortFailed(
      equipmentAreaBatchId: EquipmentAreaBatchId,
      taskRunEpoch: Long,
      transitionEpoch: Long,
      code: RejectCode,
      atMillis: Long
  ) extends HostStopAndFaultEvent

  final case class TransitionTimedOutRecorded(
      equipmentId: EquipmentId,
      areaId: AreaId,
      equipmentAreaBatchId: EquipmentAreaBatchId,
      taskRunEpoch: Long,
      transitionEpoch: Long,
      timedOutState: EquipmentState,
      detailCode: String,
      atMillis: Long
  ) extends HostStopAndFaultEvent

  final case class ProcessingCompletedRecorded(
      equipmentId: EquipmentId,
      areaId: AreaId,
      equipmentAreaBatchId: EquipmentAreaBatchId,
      taskRunEpoch: Long,
      transitionEpoch: Long,
      outboxEntry: HostFeedbackEnvelope,
      completedAtMillis: Long
  ) extends HostCompletionAndOccupancyEvent

  final case class HeartbeatLostRecorded(
      equipmentId: EquipmentId,
      areaId: AreaId,
      equipmentAreaBatchId: EquipmentAreaBatchId,
      taskRunEpoch: Long,
      reason: String,
      detectedAtMillis: Long
  ) extends HostCompletionAndOccupancyEvent

  final case class MaterialDepartedRecorded(
      equipmentId: EquipmentId,
      areaId: AreaId,
      equipmentAreaBatchId: EquipmentAreaBatchId,
      taskRunEpoch: Long,
      needsPostConditioning: Boolean,
      departedAtMillis: Long,
      handoffRecord: Option[MaterialDepartedHandoffRecord] = None
  ) extends HostCompletionAndOccupancyEvent

  final case class PostConditioningCompletedRecorded(
      equipmentId: EquipmentId,
      areaId: AreaId,
      equipmentAreaBatchId: EquipmentAreaBatchId,
      taskRunEpoch: Long,
      completedAtMillis: Long
  ) extends HostCompletionAndOccupancyEvent

  final case class FeedbackAcked(
      processBatchId: ProcessBatchId,
      feedbackId: FeedbackId,
      ackedAtMillis: Long
  ) extends HostCompletionAndOccupancyEvent

  final case class PassivationRecorded(
      equipmentId: EquipmentId,
      areaId: AreaId,
      disposition: RejectDisposition,
      detailCode: String,
      keptAlive: Boolean,
      atMillis: Long
  ) extends HostCompletionAndOccupancyEvent

  final case class VerificationResolved(
      equipmentId: EquipmentId,
      areaId: AreaId,
      equipmentAreaBatchId: EquipmentAreaBatchId,
      taskRunEpoch: Long,
      transitionEpoch: Long,
      resolution: VerificationResolution,
      operatorId: String,
      reason: String,
      atMillis: Long,
      outboxEntry: Option[HostFeedbackEnvelope] = None
  ) extends HostCompletionAndOccupancyEvent
}

/** Pure immutable event-sourced state of an `EquipmentHost` maintaining:
  *   - 10-state `EquipmentState` strictly orthogonal to 4-phase `OccupancyLifecycle`
  *   - Dual epochs: `occupancy.taskRunEpoch` (batch lifetime until `MaterialDeparted`) vs `transitionEpoch` (hook preemption)
  *   - Authoritative 4-layer generations updated exclusively via `GEN|v1`
  *   - Independent `pendingOutbox` decoupled from `OccupancyPhase`
  *   - 5-anchor `EquipmentProvenanceAnchor` (`equipmentId`, `areaId`, `eabId`, `enteredAt`, `departedAt`)
  */
final case class EquipmentHostState(
    equipmentId: EquipmentId,
    areaId: AreaId,
    executionState: EquipmentState = EquipmentState.Idle,
    occupancy: OccupancyLifecycle = OccupancyLifecycle(),
    transitionEpoch: Long = 0L,
    authoritative: AuthoritativeGenerations = AuthoritativeGenerations(),
    activeTask: Option[HostActiveTaskContext] = None,
    provenanceAnchor: Option[EquipmentProvenanceAnchor] = None,
    pendingOutbox: Map[FeedbackId, HostFeedbackEnvelope] = Map.empty,
    keepAliveAlert: Boolean = false
) {
  import EquipmentHostEvent._

  def nextTaskRunEpoch: Long = occupancy.taskRunEpoch + 1L

  def nextTransitionEpoch: Long = transitionEpoch + 1L

  def activeFencingTarget: Option[CommandFencingTarget] =
    activeTask.map { task =>
      CommandFencingTarget(
        workOrderId = task.workOrderId,
        lotId = task.lotId,
        areaId = areaId,
        equipmentId = equipmentId,
        activeStartGen = Some(task.startGen)
      )
    }

  def orderedOutboxEntries: Vector[HostFeedbackEnvelope] =
    pendingOutbox.values.toVector.sortBy(_.feedbackId.value)

  def toView: EquipmentHostView =
    EquipmentHostView(
      equipmentId = equipmentId,
      areaId = areaId,
      executionState = executionState,
      occupancyPhase = occupancy.phase,
      activeAreaBatchId = occupancy.activeAreaBatchId,
      taskRunEpoch = occupancy.taskRunEpoch,
      epochValid = occupancy.epochValid,
      transitionEpoch = transitionEpoch,
      authoritativeGenerations = authoritative,
      activeStartGen = activeTask.map(_.startGen),
      externalTicketRef = activeTask.flatMap(_.externalTicketRef),
      provenanceAnchor = provenanceAnchor,
      heartbeatLost = activeTask.exists(_.heartbeatLost),
      heartbeatLostReason = activeTask.flatMap(_.heartbeatLostReason),
      verificationRequired = activeTask.exists(_.verificationRequired),
      verificationReason = activeTask.flatMap(_.verificationReason),
      pendingOutboxIds = orderedOutboxEntries.map(_.feedbackId),
      keepAliveAlert = keepAliveAlert,
      activeWorkOrderId = activeTask.map(_.workOrderId),
      activeLotId = activeTask.map(_.lotId),
      activeItemCount = activeTask.flatMap(_.itemCount)
    )

  def applyEvent(event: EquipmentHostEvent): EquipmentHostState = event match {
    case e: HostFencingEvent                => applyFencingEvent(e)
    case e: HostPrepareStartEvent           => applyPrepareStartEvent(e)
    case e: HostPauseResumeEvent            => applyPauseResumeEvent(e)
    case e: HostStopAndFaultEvent           => applyStopAndFaultEvent(e)
    case e: HostCompletionAndOccupancyEvent => applyCompletionAndOccupancyEvent(e)
  }

  private def applyFencingEvent(event: HostFencingEvent): EquipmentHostState = event match {
    case HostAuthoritativeGenerationUpdated(scope, newGen, _) =>
      copy(authoritative = authoritative.applyUpdated(AuthoritativeGenerationUpdated(scope, newGen)))
  }

  private def applyPrepareStartEvent(event: HostPrepareStartEvent): EquipmentHostState = event match {
    case ev: PrepareRequested => applyPrepareRequested(ev)
    case ev: PrepareSucceeded =>
      copy(executionState = EquipmentState.Ready, transitionEpoch = ev.transitionEpoch)
    case ev: PrepareRejected  => applyPrepareRejected(ev)
    case ev: StartRequested   =>
      copy(executionState = EquipmentState.Starting, transitionEpoch = ev.transitionEpoch)
    case ev: Started          =>
      copy(
        executionState = EquipmentState.Running,
        transitionEpoch = ev.transitionEpoch,
        activeTask = activeTask.map(_.copy(externalTicketRef = ev.externalTicketRef))
      )
    case ev: StartFailed      =>
      copy(
        executionState = EquipmentState.Idle,
        transitionEpoch = ev.transitionEpoch,
        activeTask = activeTask.map(_.copy(verificationRequired = true, verificationReason = Some(ev.code.businessCode))),
        pendingOutbox = pendingOutbox.updated(ev.outboxEntry.feedbackId, ev.outboxEntry),
        keepAliveAlert = keepAliveAlert || ev.code.disposition == RejectDisposition.DangerousKeepAlive
      )
  }

  private def applyPauseResumeEvent(event: HostPauseResumeEvent): EquipmentHostState = event match {
    case ev: PauseRequested  =>
      copy(executionState = EquipmentState.Pausing, transitionEpoch = ev.transitionEpoch)
    case ev: Paused          =>
      copy(executionState = EquipmentState.Paused, transitionEpoch = ev.transitionEpoch)
    case ev: PauseFailed     =>
      applyPauseOrResumeFailed(EquipmentState.Running, ev.transitionEpoch, ev.code, ev.enterVerification)
    case ev: ResumeRequested =>
      copy(executionState = EquipmentState.Resuming, transitionEpoch = ev.transitionEpoch)
    case ev: Resumed         =>
      copy(executionState = EquipmentState.Running, transitionEpoch = ev.transitionEpoch)
    case ev: ResumeFailed    =>
      applyPauseOrResumeFailed(EquipmentState.Paused, ev.transitionEpoch, ev.code, ev.enterVerification)
  }

  private def applyStopAndFaultEvent(event: HostStopAndFaultEvent): EquipmentHostState = event match {
    case ev: GracefulStopRequested      =>
      copy(executionState = EquipmentState.Stopping, transitionEpoch = ev.transitionEpoch)
    case ev: GracefulStopFailed         =>
      copy(
        transitionEpoch = ev.transitionEpoch,
        activeTask = activeTask.map(_.copy(verificationRequired = true, verificationReason = Some(ev.code.businessCode))),
        keepAliveAlert = keepAliveAlert || ev.enterVerification
      )
    case ev: AbortRequested             =>
      copy(executionState = EquipmentState.Aborting, transitionEpoch = ev.transitionEpoch)
    case ev: AbortFailed                =>
      copy(
        transitionEpoch = ev.transitionEpoch,
        activeTask = activeTask.map(_.copy(verificationRequired = true, verificationReason = Some(ev.code.businessCode))),
        keepAliveAlert = keepAliveAlert || ev.code.disposition == RejectDisposition.DangerousKeepAlive
      )
    case ev: TransitionTimedOutRecorded =>
      copy(
        transitionEpoch = ev.transitionEpoch,
        activeTask = activeTask.map(_.copy(verificationRequired = true, verificationReason = Some(ev.detailCode))),
        keepAliveAlert = true
      )
  }

  private def applyCompletionAndOccupancyEvent(event: HostCompletionAndOccupancyEvent): EquipmentHostState =
    event match {
      case ev: ProcessingCompletedRecorded       => applyProcessingCompleted(ev)
      case ev: HeartbeatLostRecorded             =>
        copy(activeTask = activeTask.map(_.copy(heartbeatLost = true, heartbeatLostReason = Some(ev.reason))))
      case ev: MaterialDepartedRecorded          => applyMaterialDeparted(ev)
      case ev: PostConditioningCompletedRecorded => applyPostConditioningCompleted(ev)
      case ev: FeedbackAcked                     =>
        copy(pendingOutbox = pendingOutbox.removed(ev.feedbackId))
      case ev: PassivationRecorded               =>
        copy(keepAliveAlert = keepAliveAlert || ev.keptAlive)
      case ev: VerificationResolved              => applyVerificationResolved(ev)
    }

  private def applyPrepareRequested(ev: PrepareRequested): EquipmentHostState = {
    val nextOccupancy = occupancy.copy(
      phase = OccupancyPhase.Occupied,
      activeAreaBatchId = Some(ev.equipmentAreaBatchId),
      taskRunEpoch = ev.taskRunEpoch,
      epochValid = true
    )
    val nextTask = HostActiveTaskContext(
      workOrderId = ev.workOrderId,
      lotId = ev.lotId,
      processBatchId = ev.processBatchId,
      nodeId = ev.nodeId,
      equipmentAreaBatchId = ev.equipmentAreaBatchId,
      startGen = ev.startGen,
      frozenPayload = ev.frozenPayload,
      itemCount = ev.itemCount
    )
    val anchor = EquipmentProvenanceAnchor(
      equipmentId = ev.equipmentId,
      areaId = ev.areaId,
      equipmentAreaBatchId = ev.equipmentAreaBatchId,
      enteredAtMillis = ev.enteredAtMillis,
      departedAtMillis = None
    )
    copy(
      executionState = EquipmentState.Preparing,
      occupancy = nextOccupancy,
      transitionEpoch = ev.transitionEpoch,
      activeTask = Some(nextTask),
      provenanceAnchor = Some(anchor)
    )
  }

  private def applyPrepareRejected(ev: PrepareRejected): EquipmentHostState =
    if (ev.failureDisposition == PrepareFailureDisposition.HoldForVerification) {
      copy(
        executionState = EquipmentState.Idle,
        transitionEpoch = ev.transitionEpoch,
        activeTask = activeTask.map(_.copy(verificationRequired = true, verificationReason = Some(ev.code.businessCode))),
        keepAliveAlert = true
      )
    } else {
      val releasedOccupancy = occupancy.copy(
        phase = OccupancyPhase.Available,
        activeAreaBatchId = None,
        epochValid = false
      )
      copy(
        executionState = EquipmentState.Idle,
        occupancy = releasedOccupancy,
        transitionEpoch = ev.transitionEpoch,
        activeTask = None
      )
    }

  private def applyPauseOrResumeFailed(
      fallbackState: EquipmentState,
      nextTransitionEpoch: Long,
      code: RejectCode,
      enterVerification: Boolean
  ): EquipmentHostState = {
    val nextTask =
      if (enterVerification) {
        activeTask.map(_.copy(verificationRequired = true, verificationReason = Some(code.businessCode)))
      } else {
        activeTask
      }
    copy(
      executionState = fallbackState,
      transitionEpoch = nextTransitionEpoch,
      activeTask = nextTask,
      keepAliveAlert = keepAliveAlert || enterVerification
    )
  }

  private def applyVerificationResolved(ev: VerificationResolved): EquipmentHostState =
    ev.resolution match {
      case VerificationResolution.ConfirmedNotStarted =>
        val releasedOccupancy = occupancy.copy(
          phase = OccupancyPhase.Available,
          activeAreaBatchId = None,
          epochValid = false
        )
        copy(
          executionState = EquipmentState.Idle,
          occupancy = releasedOccupancy,
          transitionEpoch = ev.transitionEpoch,
          activeTask = None,
          keepAliveAlert = false
        )
      case VerificationResolution.ConfirmedStoppedAwaitingUnload =>
        val stoppedOccupancy = occupancy.copy(phase = OccupancyPhase.StoppedAwaitingUnload)
        val clearedTask = activeTask.map(
          _.copy(
            verificationRequired = false,
            verificationReason = None
          )
        )
        val nextOutbox = ev.outboxEntry.fold(pendingOutbox)(e => pendingOutbox.updated(e.feedbackId, e))
        copy(
          executionState = EquipmentState.Idle,
          occupancy = stoppedOccupancy,
          transitionEpoch = ev.transitionEpoch,
          activeTask = clearedTask,
          pendingOutbox = nextOutbox,
          keepAliveAlert = false
        )
    }

  private def applyProcessingCompleted(ev: ProcessingCompletedRecorded): EquipmentHostState = {
    val nextOccupancy = occupancy.copy(phase = OccupancyPhase.StoppedAwaitingUnload)
    copy(
      executionState = EquipmentState.Idle,
      occupancy = nextOccupancy,
      transitionEpoch = ev.transitionEpoch,
      pendingOutbox = pendingOutbox.updated(ev.outboxEntry.feedbackId, ev.outboxEntry)
    )
  }

  private def applyMaterialDeparted(ev: MaterialDepartedRecorded): EquipmentHostState = {
    val domainEv = MaterialDeparted(
      equipmentId = ev.equipmentId,
      areaBatchId = ev.equipmentAreaBatchId,
      taskRunEpoch = ev.taskRunEpoch,
      needsPostConditioning = ev.needsPostConditioning,
      atMillis = ev.departedAtMillis
    )
    val nextOccupancy = occupancy.onMaterialDeparted(domainEv) match {
      case Right(reply) => reply.lifecycle
      case Left(_)      => occupancy
    }
    val nextAnchor = provenanceAnchor.map(_.withDeparted(ev.departedAtMillis))
    copy(
      occupancy = nextOccupancy,
      activeTask = None,
      provenanceAnchor = nextAnchor
    )
  }

  private def applyPostConditioningCompleted(ev: PostConditioningCompletedRecorded): EquipmentHostState = {
    val domainEv = PostConditioningCompleted(
      equipmentId = ev.equipmentId,
      areaBatchId = ev.equipmentAreaBatchId,
      taskRunEpoch = ev.taskRunEpoch,
      atMillis = ev.completedAtMillis
    )
    val nextOccupancy = occupancy.onPostConditioningCompleted(domainEv) match {
      case Right(reply) => reply.lifecycle
      case Left(_)      => occupancy
    }
    copy(occupancy = nextOccupancy)
  }
}

object EquipmentHostState {

  def empty(
      equipmentId: EquipmentId,
      areaId: AreaId,
      maxOccupancyHistorySize: Int = BoundedIdempotencyWindow.DefaultMaxSize
  ): EquipmentHostState =
    EquipmentHostState(
      equipmentId = equipmentId,
      areaId = areaId,
      occupancy = OccupancyLifecycle
        .create(maxOccupancyHistorySize)
        .fold(c => throw new IllegalArgumentException(c.businessCode), identity)
    )

  /** Maps a Gate-2 `prepare` rejection disposition to its 3-way `PrepareFailureDisposition`. */
  def prepareFailureDispositionFor(code: RejectCode): PrepareFailureDisposition =
    code.disposition match {
      case RejectDisposition.Retryable          => PrepareFailureDisposition.RetrySameStep
      case RejectDisposition.Harmless           => PrepareFailureDisposition.ConfigFixRequired
      case RejectDisposition.DangerousKeepAlive => PrepareFailureDisposition.HoldForVerification
    }

  /** Deterministic feedback identifier bound to `(equipmentId, equipmentAreaBatchId, taskRunEpoch, kind)`. */
  def deterministicFeedbackId(
      equipmentId: EquipmentId,
      areaBatchId: EquipmentAreaBatchId,
      taskRunEpoch: Long,
      kind: HostCompletionKind
  ): FeedbackId = {
    val suffix = kind match {
      case HostCompletionKind.TerminalReport  => "term"
      case HostCompletionKind.GracefulStopped => "gstop"
      case HostCompletionKind.Aborted         => "abort"
      case HostCompletionKind.UncertainFault  => "uncertain"
    }
    FeedbackId(s"fb-${equipmentId.value}-${areaBatchId.value}-e$taskRunEpoch-$suffix")
  }
}

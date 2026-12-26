package net.imadz.monarch.persistence.readside

import net.imadz.monarch.domain._
import net.imadz.monarch.persistence.controlplane.ControlPlaneEvent
import net.imadz.monarch.persistence.equipment.{EquipmentHostEvent, EquipmentManagerEvent}
import net.imadz.monarch.persistence.lot.LotEvent

/** Outcome of a pure `ReadSideProjection` state transition aligned with EARS Contract TCKs. */
sealed trait ProjectionOutcome

object ProjectionOutcome {
  final case class Rejected(code: RejectCode) extends ProjectionOutcome
  final case class SucceededEmpty(nextState: ReadSideProjectionState) extends ProjectionOutcome
  final case class Transitioned(target: String, value: String, nextState: ReadSideProjectionState)
      extends ProjectionOutcome
}

/** Table kind for `FoldReadTables` command (aligned with `readside_projection_fold_read_tables.ears`). */
sealed trait FoldTableKind {
  def name: String
}

object FoldTableKind {
  val WorkOrderViewName: String = "WorkOrderView"
  val LotViewName: String = "LotView"
  val ControlPlaneViewName: String = "ControlPlaneView"
  val EquipmentAreaViewName: String = "EquipmentAreaView"
  val SplitMergeEdgeName: String = "SplitMergeEdge"
  val GroupingLoadName: String = "GroupingLoad"

  case object WorkOrderView extends FoldTableKind { val name: String = WorkOrderViewName }
  case object LotView extends FoldTableKind { val name: String = LotViewName }
  case object ControlPlaneView extends FoldTableKind { val name: String = ControlPlaneViewName }
  case object EquipmentAreaView extends FoldTableKind { val name: String = EquipmentAreaViewName }
  case object SplitMergeEdge extends FoldTableKind { val name: String = SplitMergeEdgeName }
  case object GroupingLoad extends FoldTableKind { val name: String = GroupingLoadName }

  def parse(raw: String): Option[FoldTableKind] = raw match {
    case WorkOrderViewName => Some(WorkOrderView)
    case LotViewName => Some(LotView)
    case ControlPlaneViewName => Some(ControlPlaneView)
    case EquipmentAreaViewName => Some(EquipmentAreaView)
    case SplitMergeEdgeName => Some(SplitMergeEdge)
    case GroupingLoadName => Some(GroupingLoad)
    case _ => None
  }
}

/** Context flags carried alongside a `ProjectionEnvelope` during ingestion. */
final case class IngestEnvelopeContext(
    moreJournalPending: Boolean = false
)

/** Explicit table-level fold request (aligned with `ReadSideProjection.FoldReadTables`). */
final case class FoldReadTableCommand(
    tableKind: FoldTableKind,
    targetId: String,
    expectedIdentity: String,
    targetEntryExists: Boolean,
    storedFlagMatches: Boolean,
    countsTowardConservation: Boolean,
    deltaItems: Long,
    deltaAmountMinor: Long,
    deltaBytes: Long,
    zeroItemProcessBatch: Boolean,
    lotIdMutatedOnGrouping: Boolean,
    occurredAtMillis: Long,
    workOrderId: Option[WorkOrderId] = None,
    lotId: Option[LotId] = None
)

/** Audited actions for JDBC ACID blue-green slot rebuild lifecycle (`ReadSideProjection.RebuildBlueGreen`). */
sealed trait RebuildBlueGreenAction

object RebuildBlueGreenAction {
  final case class Start(operatorId: String, reason: String) extends RebuildBlueGreenAction
  final case class MarkShadowReady(shadowVerified: Boolean) extends RebuildBlueGreenAction
  case object CommitSwap extends RebuildBlueGreenAction
}

/** Pure 63-event projection coordinator & Statechart ADT kernel (`R-21` / `R-22`, <= 600 LOC, zero untyped JSON DOM,
  * zero mirror events). Dispatches exhaustively on `JournalEventPayload` wrapping the 5 canonical Protobuf-persisted
  * write-side Event ADTs (`WorkOrderEvent`, `LotEvent`, `EquipmentManagerEvent`, `EquipmentHostEvent`,
  * `ControlPlaneEvent`) to dedicated per-aggregate folders and halts fail-closed on `JournalEventPayload.Unknown`.
  */
object ReadSideFold {
  private val ProjectionPhaseTarget: String = "projectionPhase"

  /** Canonical 63 P0 §2 event types covered exhaustively by `JournalEventPayload` (compile-time verified). */
  val RegisteredFoldEventTypes: Set[String] = P0EventRegistry.ByEventType.keySet

  /** Registers an explicit configured `Capacity` for an `EquipmentAreaView` (§9.3: zero invented defaults). */
  def seedAreaCapacity(
      state: ReadSideProjectionState,
      areaId: AreaId,
      capacity: Capacity,
      atMillis: Long
  ): ReadSideProjectionState = {
    val updated = state.areas.get(areaId) match {
      case Some(existing) =>
        existing.copy(
          maxItems = capacity.maxItems,
          maxBytes = capacity.maxBytes,
          maxBatchItems = capacity.maxBatchItems,
          maxConcurrentBatches = capacity.maxConcurrentBatches,
          updatedAtMillis = atMillis
        )
      case None =>
        EquipmentAreaView(
          areaId = areaId,
          maxItems = capacity.maxItems,
          maxBytes = capacity.maxBytes,
          maxBatchItems = capacity.maxBatchItems,
          maxConcurrentBatches = capacity.maxConcurrentBatches,
          allocatedItems = 0L,
          queuedItems = 0L,
          inFlightItems = 0L,
          usedBytes = 0L,
          queuedBatches = Vector.empty,
          units = Vector.empty,
          updatedAtMillis = atMillis,
          lastGlobalSeq = state.lastGlobalSeq
        )
    }
    state.copy(areas = state.areas.updated(areaId, updated))
  }

  /** Ingests one typed `ProjectionEnvelope` with strict continuity, idempotency, and fail-closed halt semantics. */
  def ingestEnvelope(
      state: ReadSideProjectionState,
      envelope: ProjectionEnvelope,
      ctx: IngestEnvelopeContext = IngestEnvelopeContext()
  ): ProjectionOutcome =
    state.lifecycle match {
      case ProjectionLifecycle.Halted(_) =>
        ProjectionOutcome.Rejected(CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionHalted))
      case ProjectionLifecycle.Rebuilding(_, _, _, _) =>
        ProjectionOutcome.Rejected(CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionRebuilding))
      case ProjectionLifecycle.Running =>
        ingestWhileRunning(state, envelope, ctx)
    }

  private def ingestWhileRunning(
      state: ReadSideProjectionState,
      envelope: ProjectionEnvelope,
      ctx: IngestEnvelopeContext
  ): ProjectionOutcome = {
    val payloadKindMismatch = envelope.payload match {
      case _: JournalEventPayload.Unknown => false
      case known => envelope.aggregateKind != known.aggregateKind
    }
    if (!envelope.hasValidIdentity || payloadKindMismatch) {
      ProjectionOutcome.Rejected(CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionInvalidEnvelopeIdentity))
    } else if (envelope.occurredAtMillis <= 0L) {
      ProjectionOutcome.Rejected(CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionInvalidTimestamp))
    } else if (!P0EventRegistry.isSchemaSupported(envelope.schemaVersion)) {
      haltOnTransportError(
        state,
        envelope,
        HaltCause.UnknownEventType,
        ReadSideConstants.UnknownEventTypeCode,
        ReadSideMessages.FormulaSchemaVersionSupported,
        s"""{"schemaVersion":${envelope.schemaVersion}}"""
      )
    } else {
      envelope.payload match {
        case u: JournalEventPayload.Unknown =>
          haltOnTransportError(
            state,
            envelope,
            HaltCause.UnknownEventType,
            ReadSideConstants.UnknownEventTypeCode,
            ReadSideMessages.FormulaEventRegistered,
            s"""{"eventType":${ReadSideJsonCodecs.jsonEscape(u.rawEventType)}}"""
          )
        case knownPayload =>
          ingestKnownPayload(state, envelope, knownPayload, ctx)
      }
    }
  }

  private def ingestKnownPayload(
      state: ReadSideProjectionState,
      envelope: ProjectionEnvelope,
      payload: JournalEventPayload,
      ctx: IngestEnvelopeContext
  ): ProjectionOutcome = {
    val lastAgg = state.lastAggregateSeqFor(envelope.persistenceId)
    if (envelope.globalSeq <= 0L) {
      ProjectionOutcome.Rejected(CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionInvalidGlobalSeq))
    } else if (envelope.sequenceNr <= 0L) {
      ProjectionOutcome.Rejected(CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionInvalidAggregateSeq))
    } else if (envelope.globalSeq <= state.lastGlobalSeq && envelope.sequenceNr <= lastAgg) {
      ProjectionOutcome.SucceededEmpty(state)
    } else if (envelope.globalSeq <= state.lastGlobalSeq && envelope.sequenceNr > lastAgg) {
      haltSequenceGap(state, envelope, lastAgg)
    } else if (envelope.globalSeq > state.lastGlobalSeq + 1L) {
      haltSequenceGap(state, envelope, lastAgg)
    } else if (envelope.sequenceNr != lastAgg + 1L) {
      haltSequenceGap(state, envelope, lastAgg)
    } else {
      validateAndFoldPayload(state, envelope, payload, ctx)
    }
  }

  private def validateAndFoldPayload(
      state: ReadSideProjectionState,
      envelope: ProjectionEnvelope,
      payload: JournalEventPayload,
      ctx: IngestEnvelopeContext
  ): ProjectionOutcome =
    validateTypedPayload(state, envelope, payload) match {
      case Left(reject) => ProjectionOutcome.Rejected(reject)
      case Right(()) =>
        val folded = applyTypedPayload(state, envelope, payload)
        if (ctx.moreJournalPending) {
          ProjectionOutcome.SucceededEmpty(folded.copy(journalCursor = JournalCursorStatus.Lagging))
        } else {
          ProjectionOutcome.Transitioned(
            ProjectionPhaseTarget,
            ProjectionLifecycle.RunningPhaseName,
            folded.copy(journalCursor = JournalCursorStatus.CaughtUp)
          )
        }
    }

  private def validateTypedPayload(
      state: ReadSideProjectionState,
      envelope: ProjectionEnvelope,
      payload: JournalEventPayload
  ): Either[RejectCode, Unit] = payload match {
    case JournalEventPayload.WorkOrder(woId, e) =>
      WorkOrderReadSideFolder.validate(state, envelope, woId, e)
    case JournalEventPayload.Lot(woId, origId, e) =>
      LotReadSideValidator.validate(state, envelope, woId, origId, e)
    case JournalEventPayload.Area(areaId, e) =>
      AreaReadSideFolder.validate(state, envelope, areaId, e)
    case JournalEventPayload.Host(areaId, eqId, e) =>
      HostReadSideFolder.validate(state, envelope, areaId, eqId, e)
    case JournalEventPayload.ControlPlane(e) =>
      ControlPlaneReadSideFolder.validate(state, envelope, e)
    case _: JournalEventPayload.Unknown =>
      Left(CoreRejectCodes.harmless(ReadSideRejectCodes.InvalidPayloadJson))
  }

  private def applyTypedPayload(
      state: ReadSideProjectionState,
      envelope: ProjectionEnvelope,
      payload: JournalEventPayload
  ): ReadSideProjectionState = {
    val withSeq = state.copy(
      lastGlobalSeq = envelope.globalSeq,
      aggregateVersions = state.aggregateVersions.updated(envelope.persistenceId, envelope.sequenceNr)
    )
    val afterEvent = payload match {
      case JournalEventPayload.WorkOrder(woId, e) =>
        if (WorkOrderReadSideFolder.isTerminalMutationViolation(withSeq, woId, e)) flagTerminalMutation(withSeq)
        else WorkOrderReadSideFolder.fold(withSeq, envelope, woId, e)
      case JournalEventPayload.Lot(woId, origId, e) =>
        if (LotReadSideValidator.isTerminalMutationViolation(withSeq, origId, e)) flagTerminalMutation(withSeq)
        else LotReadSideFolder.fold(withSeq, envelope, woId, origId, e)
      case JournalEventPayload.Area(areaId, e) =>
        AreaReadSideFolder.fold(withSeq, envelope, areaId, e)
      case JournalEventPayload.Host(areaId, eqId, e) =>
        HostReadSideFolder.fold(withSeq, envelope, areaId, eqId, e)
      case JournalEventPayload.ControlPlane(e) =>
        ControlPlaneReadSideFolder.fold(withSeq, envelope, e)
      case _: JournalEventPayload.Unknown =>
        withSeq.copy(
          lifecycle = ProjectionLifecycle.Halted(HaltCause.UnknownEventType),
          journalCursor = JournalCursorStatus.Lagging
        )
    }
    afterEvent.copy(timeline = afterEvent.timeline :+ buildTimelineEntry(afterEvent, envelope, payload))
  }

  private def flagTerminalMutation(state: ReadSideProjectionState): ReadSideProjectionState =
    state.copy(invariantWitness = state.invariantWitness.copy(activationOrTombstoneBroken = true))

  private def buildTimelineEntry(
      state: ReadSideProjectionState,
      env: ProjectionEnvelope,
      payload: JournalEventPayload
  ): TimelineView = {
    val (woOpt, origLotOpt, lotOpt, eqOpt, areaOpt, eabOpt) = extractTimelineRefs(state, payload)
    TimelineView(
      globalSeq = env.globalSeq,
      occurredAtMillis = env.occurredAtMillis,
      correlationId = env.correlationId,
      lane = payload.defaultLane,
      aggregateType = env.aggregateType,
      aggregateId = env.aggregateId,
      eventType = payload.eventType,
      summary = payload.eventType,
      workOrderId = woOpt,
      originalLotId = origLotOpt,
      lotId = lotOpt,
      equipmentId = eqOpt,
      areaId = areaOpt,
      equipmentAreaBatchId = eabOpt,
      operatorId = env.operatorId,
      reason = env.reason
    )
  }

  private def nonEmptyOpt(raw: String): Option[String] =
    if (raw.trim.nonEmpty) Some(raw) else None

  private def extractTimelineRefs(
      state: ReadSideProjectionState,
      payload: JournalEventPayload
  ): (Option[String], Option[String], Option[String], Option[String], Option[String], Option[String]) = payload match {
    case JournalEventPayload.WorkOrder(woId, _) =>
      (nonEmptyOpt(woId.value), None, None, None, None, None)
    case JournalEventPayload.Lot(woId, origId, e) =>
      extractLotTimelineRefs(state, woId, origId, e)
    case JournalEventPayload.Area(areaId, e) =>
      extractAreaTimelineRefs(areaId, e)
    case JournalEventPayload.Host(areaId, eqId, e) =>
      extractHostTimelineRefs(areaId, eqId, e)
    case JournalEventPayload.ControlPlane(e) =>
      extractCpTimelineRefs(e)
    case _: JournalEventPayload.Unknown =>
      (None, None, None, None, None, None)
  }

  private def extractLotTimelineRefs(
      state: ReadSideProjectionState,
      woId: WorkOrderId,
      origId: OriginalLotId,
      e: LotEvent
  ): (Option[String], Option[String], Option[String], Option[String], Option[String], Option[String]) = {
    val lotViewOpt = state.lots.get(origId)
    val resolvedWo = nonEmptyOpt(woId.value).orElse(lotViewOpt.flatMap(l => nonEmptyOpt(l.workOrderId.value)))
    val eventLot = e match {
      case init: LotEvent.LotInitialized => nonEmptyOpt(init.lotId.value)
      case _ => None
    }
    val resolvedLot = eventLot.orElse(lotViewOpt.flatMap(l => nonEmptyOpt(l.lotId.value)))
    (resolvedWo, nonEmptyOpt(origId.value), resolvedLot, None, None, None)
  }

  private def extractAreaTimelineRefs(
      areaId: AreaId,
      e: EquipmentManagerEvent
  ): (Option[String], Option[String], Option[String], Option[String], Option[String], Option[String]) = {
    val areaOpt = nonEmptyOpt(areaId.value)
    e match {
      case x: EquipmentManagerEvent.AreaBatchRegistered =>
        (
          nonEmptyOpt(x.entry.workOrderId.value),
          nonEmptyOpt(x.entry.originalLotId.value),
          nonEmptyOpt(x.entry.lotId.value),
          None,
          areaOpt,
          None
        )
      case x: EquipmentManagerEvent.AreaBatchPulled =>
        (
          nonEmptyOpt(x.workOrderId.value),
          None,
          nonEmptyOpt(x.lotId.value),
          x.assignedEquipmentId.flatMap(id => nonEmptyOpt(id.value)),
          areaOpt,
          nonEmptyOpt(x.equipmentAreaBatchId.value)
        )
      case x: EquipmentManagerEvent.AreaGroupingLoaded =>
        (
          x.workOrderIds.headOption.flatMap(id => nonEmptyOpt(id.value)),
          None,
          x.lotIds.headOption.flatMap(id => nonEmptyOpt(id.value)),
          x.assignedEquipmentId.flatMap(id => nonEmptyOpt(id.value)),
          areaOpt,
          nonEmptyOpt(x.equipmentAreaBatchId.value)
        )
      case other =>
        val eabOpt = other match {
          case x: EquipmentManagerEvent.AreaPrepareFailedAccounted => nonEmptyOpt(x.equipmentAreaBatchId.value)
          case x: EquipmentManagerEvent.AreaCapacityReleased => nonEmptyOpt(x.equipmentAreaBatchId.value)
          case _ => None
        }
        (None, None, None, None, areaOpt, eabOpt)
    }
  }

  private def extractHostTimelineRefs(
      areaId: AreaId,
      eqId: EquipmentId,
      e: EquipmentHostEvent
  ): (Option[String], Option[String], Option[String], Option[String], Option[String], Option[String]) = {
    val (woOpt, lotOpt) = e match {
      case x: EquipmentHostEvent.PrepareRequested =>
        (nonEmptyOpt(x.workOrderId.value), nonEmptyOpt(x.lotId.value))
      case x: EquipmentHostEvent.StartFailed =>
        (nonEmptyOpt(x.outboxEntry.workOrderId.value), nonEmptyOpt(x.outboxEntry.lotId.value))
      case x: EquipmentHostEvent.ProcessingCompletedRecorded =>
        (nonEmptyOpt(x.outboxEntry.workOrderId.value), nonEmptyOpt(x.outboxEntry.lotId.value))
      case x: EquipmentHostEvent.VerificationResolved =>
        (
          x.outboxEntry.flatMap(o => nonEmptyOpt(o.workOrderId.value)),
          x.outboxEntry.flatMap(o => nonEmptyOpt(o.lotId.value))
        )
      case _ => (None, None)
    }
    (
      woOpt,
      None,
      lotOpt,
      nonEmptyOpt(eqId.value),
      nonEmptyOpt(areaId.value),
      JournalEventMetadata.hostEquipmentAreaBatchId(e).flatMap(id => nonEmptyOpt(id.value))
    )
  }

  private def extractCpTimelineRefs(
      e: ControlPlaneEvent
  ): (Option[String], Option[String], Option[String], Option[String], Option[String], Option[String]) = e match {
    case x: ControlPlaneEvent.BreakpointWaitEscalated =>
      (nonEmptyOpt(x.workOrderId.value), None, nonEmptyOpt(x.lotId.value), None, None, None)
    case x: ControlPlaneEvent.TokenIssuedAudit =>
      x.audit.scope match {
        case s: LotTokenScope =>
          (
            nonEmptyOpt(s.workOrderId.value),
            None,
            nonEmptyOpt(s.lotId.value),
            None,
            s.areaId.flatMap(a => nonEmptyOpt(a.value)),
            None
          )
        case s: AreaOpsTokenScope =>
          (None, None, None, None, nonEmptyOpt(s.areaId.value), None)
      }
    case other =>
      val areaOpt = other match {
        case x: ControlPlaneEvent.AreaRotationAckRecorded => nonEmptyOpt(x.areaId.value)
        case x: ControlPlaneEvent.ExcludedAreaRejoined => nonEmptyOpt(x.areaId.value)
        case _ => None
      }
      (None, None, None, None, areaOpt, None)
  }

  private def haltSequenceGap(
      state: ReadSideProjectionState,
      envelope: ProjectionEnvelope,
      lastAgg: Long
  ): ProjectionOutcome =
    haltOnTransportError(
      state,
      envelope,
      HaltCause.SequenceGap,
      ReadSideConstants.SequenceGapCode,
      s"globalSeq == ${state.lastGlobalSeq + 1L} && sequenceNr == ${lastAgg + 1L}",
      s"""{"globalSeq":${envelope.globalSeq},"expectedGlobalSeq":${state.lastGlobalSeq + 1L},"sequenceNr":${envelope.sequenceNr},"expectedSequenceNr":${lastAgg + 1L}}"""
    )

  private def haltOnTransportError(
      state: ReadSideProjectionState,
      envelope: ProjectionEnvelope,
      cause: HaltCause,
      code: String,
      expectedFormula: String,
      actualValuesJson: String
  ): ProjectionOutcome = {
    val violation = InvariantViolationView(
      violationId = s"${ReadSideMessages.ViolationIdPrefix}${envelope.globalSeq}-${state.violationCount + 1L}",
      invariantCode = code,
      severity = ReadSideConstants.FatalHaltSeverity,
      globalSeq = envelope.globalSeq,
      aggregateType = envelope.aggregateType,
      aggregateId = envelope.aggregateId,
      expectedFormula = expectedFormula,
      actualValuesJson = actualValuesJson,
      detectedAtMillis = envelope.occurredAtMillis,
      projectionHalted = true
    )
    val next = state.copy(
      lifecycle = ProjectionLifecycle.Halted(cause),
      journalCursor = JournalCursorStatus.Lagging,
      violations = state.violations :+ violation
    )
    ProjectionOutcome.Transitioned(ProjectionPhaseTarget, ProjectionLifecycle.HaltedPhaseName, next)
  }

  /** Pure table-level fold operation (`ReadSideProjection.FoldReadTables`). */
  def foldReadTable(state: ReadSideProjectionState, cmd: FoldReadTableCommand): ProjectionOutcome =
    ReadSideTableFoldHelper.foldReadTable(state, cmd)

  /** Audited JDBC ACID blue-green rebuild transition (`ReadSideProjection.RebuildBlueGreen`). */
  def rebuildBlueGreen(
      state: ReadSideProjectionState,
      action: RebuildBlueGreenAction
  ): ProjectionOutcome = action match {
    case RebuildBlueGreenAction.Start(operatorId, reason) => handleRebuildStart(state, operatorId, reason)
    case RebuildBlueGreenAction.MarkShadowReady(verified) => handleRebuildMarkReady(state, verified)
    case RebuildBlueGreenAction.CommitSwap => handleRebuildCommitSwap(state)
  }

  private def handleRebuildStart(
      state: ReadSideProjectionState,
      operatorId: String,
      reason: String
  ): ProjectionOutcome =
    if (operatorId.trim.isEmpty) {
      ProjectionOutcome.Rejected(CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionRebuildOperatorRequired))
    } else if (reason.trim.isEmpty) {
      ProjectionOutcome.Rejected(CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionRebuildReasonRequired))
    } else {
      state.lifecycle match {
        case ProjectionLifecycle.Rebuilding(_, _, _, _) =>
          ProjectionOutcome.Rejected(CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionRebuildAlreadyInProgress))
        case ProjectionLifecycle.Running =>
          val next = state.copy(
            lifecycle = ProjectionLifecycle.Rebuilding(None, ShadowBuildStatus.Building, operatorId, reason),
            journalCursor = JournalCursorStatus.Lagging
          )
          ProjectionOutcome.Transitioned(ProjectionPhaseTarget, ProjectionLifecycle.RebuildingPhaseName, next)
        case ProjectionLifecycle.Halted(cause) =>
          val next = state.copy(
            lifecycle = ProjectionLifecycle.Rebuilding(Some(cause), ShadowBuildStatus.Building, operatorId, reason),
            journalCursor = JournalCursorStatus.Lagging
          )
          ProjectionOutcome.Transitioned(ProjectionPhaseTarget, ProjectionLifecycle.RebuildingPhaseName, next)
      }
    }

  private def handleRebuildMarkReady(
      state: ReadSideProjectionState,
      shadowVerified: Boolean
  ): ProjectionOutcome =
    state.lifecycle match {
      case ProjectionLifecycle.Running | ProjectionLifecycle.Halted(_) =>
        ProjectionOutcome.Rejected(CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionNotRebuilding))
      case r @ ProjectionLifecycle.Rebuilding(_, ShadowBuildStatus.Ready, _, _) =>
        ProjectionOutcome.SucceededEmpty(state.copy(lifecycle = r, journalCursor = JournalCursorStatus.CaughtUp))
      case r @ ProjectionLifecycle.Rebuilding(_, ShadowBuildStatus.Building, _, _) =>
        if (!shadowVerified) {
          ProjectionOutcome.Rejected(CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionShadowVerificationFailed))
        } else {
          val next = state.copy(
            lifecycle = r.copy(shadowStatus = ShadowBuildStatus.Ready),
            journalCursor = JournalCursorStatus.CaughtUp
          )
          ProjectionOutcome.Transitioned(ProjectionPhaseTarget, ProjectionLifecycle.RebuildingPhaseName, next)
        }
    }

  private def handleRebuildCommitSwap(state: ReadSideProjectionState): ProjectionOutcome =
    state.lifecycle match {
      case ProjectionLifecycle.Running | ProjectionLifecycle.Halted(_) =>
        ProjectionOutcome.Rejected(CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionNotRebuilding))
      case ProjectionLifecycle.Rebuilding(_, ShadowBuildStatus.Building, _, _) =>
        ProjectionOutcome.Rejected(CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionShadowNotReady))
      case ProjectionLifecycle.Rebuilding(_, ShadowBuildStatus.Ready, _, _) =>
        val next = state.copy(
          lifecycle = ProjectionLifecycle.Running,
          activeSlot = state.activeSlot.opposite,
          journalCursor = JournalCursorStatus.CaughtUp
        )
        ProjectionOutcome.Transitioned(ProjectionPhaseTarget, ProjectionLifecycle.RunningPhaseName, next)
    }

  /** Process restart & JDBC recovery hook (`ReadSideProjection.OnRecoveryCompleted`). */
  def onRecoveryCompleted(
      state: ReadSideProjectionState,
      journalHasLag: Boolean
  ): ProjectionOutcome =
    state.lifecycle match {
      case ProjectionLifecycle.Running =>
        if (!journalHasLag) {
          ProjectionOutcome.Transitioned(
            ProjectionPhaseTarget,
            ProjectionLifecycle.RunningPhaseName,
            state.copy(journalCursor = JournalCursorStatus.CaughtUp)
          )
        } else {
          ProjectionOutcome.SucceededEmpty(state.copy(journalCursor = JournalCursorStatus.Lagging))
        }
      case halted @ ProjectionLifecycle.Halted(_) =>
        ProjectionOutcome.SucceededEmpty(state.copy(lifecycle = halted, journalCursor = JournalCursorStatus.Lagging))
      case ProjectionLifecycle.Rebuilding(None, _, _, _) =>
        ProjectionOutcome.Transitioned(
          ProjectionPhaseTarget,
          ProjectionLifecycle.RunningPhaseName,
          state.copy(lifecycle = ProjectionLifecycle.Running, journalCursor = JournalCursorStatus.Lagging)
        )
      case ProjectionLifecycle.Rebuilding(Some(cause), _, _, _) =>
        ProjectionOutcome.Transitioned(
          ProjectionPhaseTarget,
          ProjectionLifecycle.HaltedPhaseName,
          state.copy(lifecycle = ProjectionLifecycle.Halted(cause), journalCursor = JournalCursorStatus.Lagging)
        )
    }
}

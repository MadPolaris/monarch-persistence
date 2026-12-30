package net.imadz.monarch.persistence.readside

import net.imadz.monarch.domain._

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

/** Audited actions for single-slot replay rebuild lifecycle (`ReadSideProjection.Rebuild`, Barry 2026-12-27). */
sealed trait RebuildAction

object RebuildAction {
  final case class Start(operatorId: String, reason: String) extends RebuildAction
  final case class Complete(replayVerified: Boolean) extends RebuildAction
}

/** Pure 65-event projection coordinator & Statechart ADT kernel (`R-21` / `R-22`, <= 600 LOC, zero untyped JSON DOM,
  * zero mirror events). Dispatches exhaustively on `JournalEventPayload` wrapping the 5 canonical Protobuf-persisted
  * write-side Event ADTs (`WorkOrderEvent`, `LotEvent`, `EquipmentManagerEvent`, `EquipmentHostEvent`,
  * `ControlPlaneEvent`) to dedicated per-aggregate folders and halts fail-closed on `JournalEventPayload.Unknown`.
  */
object ReadSideFold {
  private val ProjectionPhaseTarget: String = "projectionPhase"

  /** Canonical 65 P0 §2 event types covered exhaustively by `JournalEventPayload` (compile-time verified). */
  val RegisteredFoldEventTypes: Set[String] = P0EventRegistry.ByEventType.keySet

  /** Registers an explicit configured `Capacity` for an `EquipmentAreaView` (§9.3: zero invented defaults). */
  def seedAreaCapacity(
      state: ReadSideProjectionState,
      areaId: AreaId,
      capacity: Capacity,
      atMillis: Long
  ): ReadSideProjectionState =
    state.areas.get(areaId) match {
      case Some(existing)
          if existing.maxItems == capacity.maxItems &&
            existing.maxBytes == capacity.maxBytes &&
            existing.maxBatchItems == capacity.maxBatchItems &&
            existing.maxConcurrentBatches == capacity.maxConcurrentBatches =>
        state
      case Some(existing) =>
        val updated = existing.copy(
          maxItems = capacity.maxItems,
          maxBytes = capacity.maxBytes,
          maxBatchItems = capacity.maxBatchItems,
          maxConcurrentBatches = capacity.maxConcurrentBatches,
          updatedAtMillis = atMillis
        )
        state.copy(areas = state.areas.updated(areaId, updated))
      case None =>
        val created = EquipmentAreaView(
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
        state.copy(areas = state.areas.updated(areaId, created))
    }

  /** Registers configured `LifecycleCommandKind` capabilities for an `EquipmentUnitRow` (§9.3: zero invented defaults).
    * Preserves live execution/occupancy/epoch state when the unit already exists.
    */
  def seedUnitCapabilities(
      state: ReadSideProjectionState,
      areaId: AreaId,
      equipmentId: EquipmentId,
      capabilities: Set[LifecycleCommandKind],
      atMillis: Long
  ): ReadSideProjectionState = {
    val canonical = capabilities.toVector.map(_.toString).sorted
    val area = state.areas.get(areaId) match {
      case Some(existing) => existing
      case None =>
        EquipmentAreaView(
          areaId = areaId,
          maxItems = 0L,
          maxBytes = 0L,
          maxBatchItems = 0L,
          maxConcurrentBatches = 0,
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
    area.units.find(_.equipmentId == equipmentId) match {
      case Some(u) if u.capabilities == canonical => state
      case Some(u) =>
        val updatedUnits =
          area.units.map(row => if (row.equipmentId == equipmentId) u.copy(capabilities = canonical) else row)
        state.copy(areas = state.areas.updated(areaId, area.copy(units = updatedUnits, updatedAtMillis = atMillis)))
      case None =>
        val createdUnit = EquipmentUnitRow(
          equipmentId = equipmentId,
          areaId = areaId,
          executionState = ReadSideConstants.ExecIdle,
          occupancyPhase = ReadSideConstants.OccAvailable,
          activeAreaBatchId = None,
          taskRunEpoch = 0L,
          transitionEpoch = 0L,
          externalTicketRef = None,
          heartbeatLost = false,
          heartbeatLostReason = None,
          verificationRequired = false,
          verificationReason = None,
          keepAliveAlert = false,
          pendingOutboxCount = 0,
          lastProvenanceAnchor = None,
          capabilities = canonical
        )
        state.copy(areas =
          state.areas.updated(areaId, area.copy(units = area.units :+ createdUnit, updatedAtMillis = atMillis))
        )
    }
  }

  /** Ingests one typed `ProjectionEnvelope` with strict contiguous `globalSeq == lastGlobalSeq + 1` semantics (locked
    * EARS contract).
    */
  def ingestEnvelope(
      state: ReadSideProjectionState,
      envelope: ProjectionEnvelope,
      ctx: IngestEnvelopeContext = IngestEnvelopeContext()
  ): ProjectionOutcome =
    ingestEnvelopeInternal(state, envelope, ctx, strictContiguousGlobalSeq = true)

  /** Ingests one typed `ProjectionEnvelope` carrying the real Akka Persistence JDBC `Sequence(ordering)` offset as
    * `globalSeq` (single watermark aligned 1:1 with `akka_projection_offset_store`; enforces strict monotonic journal
    * offset + strict contiguous per-aggregate `sequenceNr == lastAgg + 1`, tolerating sparse PostgreSQL `BIGSERIAL`
    * gaps from rolled-back write transactions or untagged events).
    */
  def ingestJournalOffsetEnvelope(
      state: ReadSideProjectionState,
      envelope: ProjectionEnvelope,
      ctx: IngestEnvelopeContext = IngestEnvelopeContext()
  ): ProjectionOutcome =
    ingestEnvelopeInternal(state, envelope, ctx, strictContiguousGlobalSeq = false)

  private def ingestEnvelopeInternal(
      state: ReadSideProjectionState,
      envelope: ProjectionEnvelope,
      ctx: IngestEnvelopeContext,
      strictContiguousGlobalSeq: Boolean
  ): ProjectionOutcome =
    state.lifecycle match {
      case ProjectionLifecycle.Halted(_) =>
        ProjectionOutcome.Rejected(CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionHalted))
      case ProjectionLifecycle.Running | ProjectionLifecycle.Rebuilding(_, _, _) =>
        ingestWhileActive(state, envelope, ctx, strictContiguousGlobalSeq)
    }

  private def ingestWhileActive(
      state: ReadSideProjectionState,
      envelope: ProjectionEnvelope,
      ctx: IngestEnvelopeContext,
      strictContiguousGlobalSeq: Boolean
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
          ingestKnownPayload(state, envelope, knownPayload, ctx, strictContiguousGlobalSeq)
      }
    }
  }

  private def ingestKnownPayload(
      state: ReadSideProjectionState,
      envelope: ProjectionEnvelope,
      payload: JournalEventPayload,
      ctx: IngestEnvelopeContext,
      strictContiguousGlobalSeq: Boolean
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
    } else if (strictContiguousGlobalSeq && envelope.globalSeq > state.lastGlobalSeq + 1L) {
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
        val cursor = if (ctx.moreJournalPending) JournalCursorStatus.Lagging else JournalCursorStatus.CaughtUp
        ProjectionOutcome.SucceededEmpty(folded.copy(journalCursor = cursor))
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
    case JournalEventPayload.CustodyPool(poolId, e) =>
      CustodyReadSideFolder.validatePool(state, envelope, poolId, e)
    case JournalEventPayload.DeliveryTransfer(transferId, e) =>
      CustodyReadSideFolder.validateTransfer(state, envelope, transferId, e)
    case JournalEventPayload.CustodyReBatch(reBatchId, e) =>
      CustodyReadSideFolder.validateReBatch(state, envelope, reBatchId, e)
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
    val afterEvent = foldKnownPayload(withSeq, envelope, payload)
    afterEvent.copy(timeline =
      afterEvent.timeline :+ JournalEnvelopeAdapter.buildTimelineEntry(afterEvent, envelope, payload)
    )
  }

  private def foldKnownPayload(
      withSeq: ReadSideProjectionState,
      envelope: ProjectionEnvelope,
      payload: JournalEventPayload
  ): ReadSideProjectionState = payload match {
    case JournalEventPayload.WorkOrder(woId, e) =>
      foldWorkOrderPayload(withSeq, envelope, woId, e)
    case JournalEventPayload.Lot(woId, origId, e) =>
      foldLotPayload(withSeq, envelope, woId, origId, e)
    case JournalEventPayload.Area(areaId, e) =>
      AreaReadSideFolder.fold(withSeq, envelope, areaId, e)
    case JournalEventPayload.Host(areaId, eqId, e) =>
      HostReadSideFolder.fold(withSeq, envelope, areaId, eqId, e)
    case JournalEventPayload.ControlPlane(e) =>
      ControlPlaneReadSideFolder.fold(withSeq, envelope, e)
    case JournalEventPayload.CustodyPool(poolId, e) =>
      CustodyReadSideFolder.foldPool(withSeq, envelope, poolId, e)
    case JournalEventPayload.DeliveryTransfer(transferId, e) =>
      CustodyReadSideFolder.foldTransfer(withSeq, envelope, transferId, e)
    case JournalEventPayload.CustodyReBatch(reBatchId, e) =>
      CustodyReadSideFolder.foldReBatch(withSeq, envelope, reBatchId, e)
    case _: JournalEventPayload.Unknown =>
      withSeq.copy(
        lifecycle = ProjectionLifecycle.Halted(HaltCause.UnknownEventType),
        journalCursor = JournalCursorStatus.Lagging
      )
  }

  private def foldWorkOrderPayload(
      withSeq: ReadSideProjectionState,
      envelope: ProjectionEnvelope,
      woId: WorkOrderId,
      e: net.imadz.monarch.persistence.workorder.WorkOrderEvent
  ): ReadSideProjectionState =
    if (WorkOrderReadSideFolder.isTerminalMutationViolation(withSeq, woId, e)) flagTerminalMutation(withSeq)
    else WorkOrderReadSideFolder.fold(withSeq, envelope, woId, e)

  private def foldLotPayload(
      withSeq: ReadSideProjectionState,
      envelope: ProjectionEnvelope,
      woId: WorkOrderId,
      origId: OriginalLotId,
      e: net.imadz.monarch.persistence.lot.LotEvent
  ): ReadSideProjectionState =
    if (LotReadSideValidator.isTerminalMutationViolation(withSeq, origId, e)) flagTerminalMutation(withSeq)
    else LotReadSideFolder.fold(withSeq, envelope, woId, origId, e)

  private def flagTerminalMutation(state: ReadSideProjectionState): ReadSideProjectionState =
    state.copy(invariantWitness = state.invariantWitness.copy(activationOrTombstoneBroken = true))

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

  /** Audited single-slot replay rebuild transition (`ReadSideProjection.Rebuild`, Barry 2026-12-27). */
  def rebuild(
      state: ReadSideProjectionState,
      action: RebuildAction
  ): ProjectionOutcome = action match {
    case RebuildAction.Start(operatorId, reason) => handleRebuildStart(state, operatorId, reason)
    case RebuildAction.Complete(replayVerified) => handleRebuildComplete(state, replayVerified)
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
        case ProjectionLifecycle.Rebuilding(_, _, _) =>
          ProjectionOutcome.Rejected(CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionRebuildAlreadyInProgress))
        case ProjectionLifecycle.Running =>
          val next = state.copy(
            lifecycle = ProjectionLifecycle.Rebuilding(None, operatorId, reason),
            journalCursor = JournalCursorStatus.Lagging
          )
          ProjectionOutcome.Transitioned(ProjectionPhaseTarget, ProjectionLifecycle.RebuildingPhaseName, next)
        case ProjectionLifecycle.Halted(cause) =>
          val next = state.copy(
            lifecycle = ProjectionLifecycle.Rebuilding(Some(cause), operatorId, reason),
            journalCursor = JournalCursorStatus.Lagging
          )
          ProjectionOutcome.Transitioned(ProjectionPhaseTarget, ProjectionLifecycle.RebuildingPhaseName, next)
      }
    }

  private def handleRebuildComplete(
      state: ReadSideProjectionState,
      replayVerified: Boolean
  ): ProjectionOutcome =
    state.lifecycle match {
      case ProjectionLifecycle.Running | ProjectionLifecycle.Halted(_) =>
        ProjectionOutcome.Rejected(CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionNotRebuilding))
      case ProjectionLifecycle.Rebuilding(_, _, _) =>
        if (!replayVerified) {
          ProjectionOutcome.Rejected(CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionReplayVerificationFailed))
        } else {
          val next = state.copy(
            lifecycle = ProjectionLifecycle.Running,
            journalCursor = JournalCursorStatus.CaughtUp
          )
          ProjectionOutcome.Transitioned(ProjectionPhaseTarget, ProjectionLifecycle.RunningPhaseName, next)
        }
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
      case rebuilding @ ProjectionLifecycle.Rebuilding(_, _, _) =>
        ProjectionOutcome.SucceededEmpty(
          state.copy(lifecycle = rebuilding, journalCursor = JournalCursorStatus.Lagging)
        )
    }
}

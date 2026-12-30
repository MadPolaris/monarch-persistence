package net.imadz.monarch.persistence.readside

import net.imadz.monarch.domain._
import net.imadz.monarch.persistence.controlplane.{ControlPlaneEvent, GovernanceEvent, RotationEvent}
import net.imadz.monarch.persistence.custody.{
  CustodyPoolEvent,
  CustodyPoolId,
  CustodyReBatchEvent,
  DeliveryTransferEvent,
  ReBatchId,
  TransferId
}
import net.imadz.monarch.persistence.equipment.{
  EquipmentHostEvent,
  EquipmentManagerEvent,
  HostCompletionAndOccupancyEvent,
  HostFencingEvent,
  HostPauseResumeEvent,
  HostPrepareStartEvent,
  HostStopAndFaultEvent
}
import net.imadz.monarch.persistence.lot.{LotControlEvent, LotEvent, LotFlowEvent, LotTopologyEvent}
import net.imadz.monarch.persistence.workorder.WorkOrderEvent

/** Pluggable journal envelope feed SPI (`wave_2b2.runtime-binding.json#spiSeamBindings`). */
trait JournalEnvelopeSource {
  def pollAfter(lastGlobalSeq: Long, limit: Int): Either[RejectCode, Vector[ProjectionEnvelope]]
  def headGlobalSeq(): Either[RejectCode, Long]
}

/** Zero-copy thin envelope wrapper binding the 5 canonical Protobuf-persisted write-side Event ADTs directly into
  * `ProjectionEnvelope(payload: JournalEventPayload)` (`R-21` / `R-22`). ZERO JSON serialization, ZERO mirror event
  * classes, and ZERO field copying.
  */
final class JournalEnvelopeAdapter(
    readAfter: (Long, Int) => Either[RejectCode, Vector[ProjectionEnvelope]],
    readHead: () => Either[RejectCode, Long]
) extends JournalEnvelopeSource {

  override def pollAfter(lastGlobalSeq: Long, limit: Int): Either[RejectCode, Vector[ProjectionEnvelope]] =
    if (lastGlobalSeq < 0L) {
      Left(CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionInvalidGlobalSeq))
    } else if (limit <= 0) {
      Left(CoreRejectCodes.harmless(ReadSideRejectCodes.InvalidReadSideSettings))
    } else {
      readAfter(lastGlobalSeq, limit)
    }

  override def headGlobalSeq(): Either[RejectCode, Long] =
    readHead()
}

object JournalEnvelopeAdapter {
  private val SchemaV1: Int = ReadSideConstants.SupportedSchemaVersion

  /** Wraps any of the 5 persisted `WorkOrderEvent` variants (P0 §2 rows 1..5). */
  def fromWorkOrderEvent(
      globalSeq: Long,
      persistenceId: String,
      sequenceNr: Long,
      workOrderId: WorkOrderId,
      event: WorkOrderEvent
  ): ProjectionEnvelope =
    ProjectionEnvelope(
      globalSeq = globalSeq,
      persistenceId = persistenceId,
      sequenceNr = sequenceNr,
      correlationId = workOrderId.value,
      aggregateKind = AggregateKind.WorkOrder,
      aggregateId = workOrderId.value,
      schemaVersion = SchemaV1,
      occurredAtMillis = workOrderTimestamp(event),
      operatorId = None,
      reason = None,
      payload = JournalEventPayload.WorkOrder(workOrderId, event)
    )

  /** Wraps any of the 14 persisted `LotEvent` variants (P0 §2 rows 6..19). */
  def fromLotEvent(
      globalSeq: Long,
      persistenceId: String,
      sequenceNr: Long,
      workOrderId: WorkOrderId,
      originalLotId: OriginalLotId,
      event: LotEvent
  ): ProjectionEnvelope =
    ProjectionEnvelope(
      globalSeq = globalSeq,
      persistenceId = persistenceId,
      sequenceNr = sequenceNr,
      correlationId = workOrderId.value,
      aggregateKind = AggregateKind.Lot,
      aggregateId = originalLotId.value,
      schemaVersion = SchemaV1,
      occurredAtMillis = lotTimestamp(event),
      operatorId = None,
      reason = None,
      payload = JournalEventPayload.Lot(workOrderId, originalLotId, event)
    )

  /** Wraps any of the 7 persisted `EquipmentManagerEvent` variants (P0 §2 rows 20..26). */
  def fromEquipmentManagerEvent(
      globalSeq: Long,
      persistenceId: String,
      sequenceNr: Long,
      areaId: AreaId,
      correlationId: String,
      event: EquipmentManagerEvent
  ): ProjectionEnvelope = {
    val (opOpt, reasonOpt) = event match {
      case e: EquipmentManagerEvent.AreaMaintenanceDrainStarted => (Some(e.operatorId), Some(e.reason))
      case e: EquipmentManagerEvent.AreaMaintenanceResumed => (Some(e.operatorId), Some(e.reason))
      case _ => (None, None)
    }
    ProjectionEnvelope(
      globalSeq = globalSeq,
      persistenceId = persistenceId,
      sequenceNr = sequenceNr,
      correlationId = correlationId,
      aggregateKind = AggregateKind.EquipmentManager,
      aggregateId = areaId.value,
      schemaVersion = SchemaV1,
      occurredAtMillis = areaTimestamp(event),
      operatorId = opOpt,
      reason = reasonOpt,
      payload = JournalEventPayload.Area(areaId, event)
    )
  }

  /** Wraps any of the 25 persisted `EquipmentHostEvent` variants (P0 §2 rows 27..51). Preserves caller-supplied
    * `persistenceId`-derived `(areaId, equipmentId)` so `HostReadSideFolder.validate` catches payload identity drift
    * fail-closed (`R-14`).
    */
  def fromEquipmentHostEvent(
      globalSeq: Long,
      persistenceId: String,
      sequenceNr: Long,
      areaId: AreaId,
      equipmentId: EquipmentId,
      correlationId: String,
      event: EquipmentHostEvent
  ): ProjectionEnvelope = {
    val (effCorr, opOpt, reasonOpt) = event match {
      case ev: EquipmentHostEvent.PrepareRequested =>
        val corr = if (ev.workOrderId.value.trim.nonEmpty) ev.workOrderId.value else correlationId
        (corr, None, None)
      case ev: EquipmentHostEvent.VerificationResolved =>
        (correlationId, Some(ev.operatorId), Some(ev.reason))
      case _ =>
        (correlationId, None, None)
    }
    ProjectionEnvelope(
      globalSeq = globalSeq,
      persistenceId = persistenceId,
      sequenceNr = sequenceNr,
      correlationId = effCorr,
      aggregateKind = AggregateKind.EquipmentHost,
      aggregateId = equipmentId.value,
      schemaVersion = SchemaV1,
      occurredAtMillis = hostTimestamp(event),
      operatorId = opOpt,
      reason = reasonOpt,
      payload = JournalEventPayload.Host(areaId, equipmentId, event)
    )
  }

  /** Wraps any of the 12 persisted `ControlPlaneEvent` variants (P0 §2 rows 52..63). */
  def fromControlPlaneEvent(
      globalSeq: Long,
      persistenceId: String,
      sequenceNr: Long,
      controlPlaneId: String,
      event: ControlPlaneEvent
  ): ProjectionEnvelope = {
    val (corrId, opOpt, reasonOpt) = cpAuditMeta(controlPlaneId, event)
    ProjectionEnvelope(
      globalSeq = globalSeq,
      persistenceId = persistenceId,
      sequenceNr = sequenceNr,
      correlationId = corrId,
      aggregateKind = AggregateKind.ControlPlane,
      aggregateId = controlPlaneId,
      schemaVersion = SchemaV1,
      occurredAtMillis = cpTimestamp(event),
      operatorId = opOpt,
      reason = reasonOpt,
      payload = JournalEventPayload.ControlPlane(event)
    )
  }

  /** Wraps any of the 14 persisted `CustodyPoolEvent` variants (P0 §2 rows 66..79). */
  def fromCustodyPoolEvent(
      globalSeq: Long,
      persistenceId: String,
      sequenceNr: Long,
      poolId: CustodyPoolId,
      correlationId: String,
      event: CustodyPoolEvent
  ): ProjectionEnvelope = {
    val (opOpt, reasonOpt) = CustodyReadSideFolder.poolAuditMeta(event)
    ProjectionEnvelope(
      globalSeq = globalSeq,
      persistenceId = persistenceId,
      sequenceNr = sequenceNr,
      correlationId = correlationId,
      aggregateKind = AggregateKind.CustodyPool,
      aggregateId = poolId.value,
      schemaVersion = SchemaV1,
      occurredAtMillis = CustodyReadSideFolder.poolTimestamp(event),
      operatorId = opOpt,
      reason = reasonOpt,
      payload = JournalEventPayload.CustodyPool(poolId, event)
    )
  }

  /** Wraps any of the 12 persisted `DeliveryTransferEvent` variants (P0 §2 rows 80..91). */
  def fromDeliveryTransferEvent(
      globalSeq: Long,
      persistenceId: String,
      sequenceNr: Long,
      transferId: TransferId,
      correlationId: String,
      event: DeliveryTransferEvent
  ): ProjectionEnvelope = {
    val (opOpt, reasonOpt) = TransferReBatchReadSideFolder.transferAuditMeta(event)
    ProjectionEnvelope(
      globalSeq = globalSeq,
      persistenceId = persistenceId,
      sequenceNr = sequenceNr,
      correlationId = correlationId,
      aggregateKind = AggregateKind.DeliveryTransfer,
      aggregateId = transferId.value,
      schemaVersion = SchemaV1,
      occurredAtMillis = TransferReBatchReadSideFolder.transferTimestamp(event),
      operatorId = opOpt,
      reason = reasonOpt,
      payload = JournalEventPayload.DeliveryTransfer(transferId, event)
    )
  }

  /** Wraps any of the 8 persisted `CustodyReBatchEvent` variants (P0 §2 rows 92..99). */
  def fromCustodyReBatchEvent(
      globalSeq: Long,
      persistenceId: String,
      sequenceNr: Long,
      reBatchId: ReBatchId,
      correlationId: String,
      event: CustodyReBatchEvent
  ): ProjectionEnvelope = {
    val (opOpt, reasonOpt) = TransferReBatchReadSideFolder.reBatchAuditMeta(event)
    ProjectionEnvelope(
      globalSeq = globalSeq,
      persistenceId = persistenceId,
      sequenceNr = sequenceNr,
      correlationId = correlationId,
      aggregateKind = AggregateKind.CustodyReBatch,
      aggregateId = reBatchId.value,
      schemaVersion = SchemaV1,
      occurredAtMillis = TransferReBatchReadSideFolder.reBatchTimestamp(event),
      operatorId = opOpt,
      reason = reasonOpt,
      payload = JournalEventPayload.CustodyReBatch(reBatchId, event)
    )
  }

  private def workOrderTimestamp(event: WorkOrderEvent): Long = event match {
    case e: WorkOrderEvent.WorkOrderActivated => e.activatedAtMillis
    case e: WorkOrderEvent.WorkOrderPhaseChanged => e.changedAtMillis
    case e: WorkOrderEvent.WorkOrderTombstoned => e.tombstonedAtMillis
    case e: WorkOrderEvent.FeederCursorAdvanced => e.atMillis
    case e: WorkOrderEvent.WorkOrderConwipUpdated => e.atMillis
  }

  private def lotTimestamp(event: LotEvent): Long = event match {
    case e: LotFlowEvent => lotFlowTimestamp(e)
    case e: LotControlEvent => lotControlTimestamp(e)
    case e: LotTopologyEvent => lotTopologyTimestamp(e)
  }

  private def lotFlowTimestamp(event: LotFlowEvent): Long = event match {
    case e: LotEvent.LotInitialized => e.initializedAtMillis
    case e: LotEvent.ProcessBatchDispatched => e.dispatchedAtMillis
    case e: LotEvent.FeedbackSettled => e.settledAtMillis
    case e: LotEvent.LotHeld => e.heldAtMillis
    case e: LotEvent.LotHoldReleased => e.releasedAtMillis
  }

  private def lotControlTimestamp(event: LotControlEvent): Long = event match {
    case e: LotEvent.BreakpointDispatchParked => e.parkedAtMillis
    case e: LotEvent.BreakpointDispatchReleased => e.releasedAtMillis
    case e: LotEvent.BreakpointDispositionApplied => e.appliedAtMillis
    case e: LotEvent.LotTokenAwaitingMarked => e.markedAtMillis
    case e: LotEvent.LotTokenUpdated => e.updatedAtMillis
  }

  private def lotTopologyTimestamp(event: LotTopologyEvent): Long = event match {
    case e: LotEvent.LotSplit => e.occurredAtMillis
    case e: LotEvent.LotJoined => e.joinedAtMillis
    case e: LotEvent.LotJoinWaitRecorded => e.enteredWaitAtMillis
    case e: LotEvent.LotReworkLooped => e.occurredAtMillis
  }

  private def areaTimestamp(event: EquipmentManagerEvent): Long = event match {
    case e: EquipmentManagerEvent.AreaBatchRegistered => e.entry.registeredAtMillis
    case e: EquipmentManagerEvent.AreaBatchUnregistered => e.atMillis
    case e: EquipmentManagerEvent.AreaGroupingLoaded => e.atMillis
    case e: EquipmentManagerEvent.AreaBatchPulled => e.atMillis
    case e: EquipmentManagerEvent.AreaPrepareFailedAccounted => e.atMillis
    case e: EquipmentManagerEvent.AreaCapacityReleased => e.atMillis
    case e: EquipmentManagerEvent.AreaGenerationSynced => e.atMillis
    case e: EquipmentManagerEvent.AreaMaintenanceDrainStarted => e.atMillis
    case e: EquipmentManagerEvent.AreaMaintenanceResumed => e.atMillis
  }

  private def hostTimestamp(event: EquipmentHostEvent): Long = event match {
    case e: HostFencingEvent => hostFencingTs(e)
    case e: HostPrepareStartEvent => hostPrepareStartTs(e)
    case e: HostPauseResumeEvent => hostPauseResumeTs(e)
    case e: HostStopAndFaultEvent => hostStopFaultTs(e)
    case e: HostCompletionAndOccupancyEvent => hostCompletionTs(e)
  }

  private def hostFencingTs(event: HostFencingEvent): Long = event match {
    case e: EquipmentHostEvent.HostAuthoritativeGenerationUpdated => e.atMillis
  }

  private def hostPrepareStartTs(event: HostPrepareStartEvent): Long = event match {
    case e: EquipmentHostEvent.PrepareRequested => e.enteredAtMillis
    case e: EquipmentHostEvent.PrepareSucceeded => e.atMillis
    case e: EquipmentHostEvent.PrepareRejected => e.atMillis
    case e: EquipmentHostEvent.StartRequested => e.atMillis
    case e: EquipmentHostEvent.Started => e.atMillis
    case e: EquipmentHostEvent.StartFailed => e.atMillis
  }

  private def hostPauseResumeTs(event: HostPauseResumeEvent): Long = event match {
    case e: EquipmentHostEvent.PauseRequested => e.atMillis
    case e: EquipmentHostEvent.Paused => e.atMillis
    case e: EquipmentHostEvent.PauseFailed => e.atMillis
    case e: EquipmentHostEvent.ResumeRequested => e.atMillis
    case e: EquipmentHostEvent.Resumed => e.atMillis
    case e: EquipmentHostEvent.ResumeFailed => e.atMillis
  }

  private def hostStopFaultTs(event: HostStopAndFaultEvent): Long = event match {
    case e: EquipmentHostEvent.GracefulStopRequested => e.atMillis
    case e: EquipmentHostEvent.GracefulStopFailed => e.atMillis
    case e: EquipmentHostEvent.AbortRequested => e.atMillis
    case e: EquipmentHostEvent.AbortFailed => e.atMillis
    case e: EquipmentHostEvent.TransitionTimedOutRecorded => e.atMillis
  }

  private def hostCompletionTs(event: HostCompletionAndOccupancyEvent): Long = event match {
    case e: EquipmentHostEvent.ProcessingCompletedRecorded => e.completedAtMillis
    case e: EquipmentHostEvent.HeartbeatLostRecorded => e.detectedAtMillis
    case e: EquipmentHostEvent.MaterialDepartedRecorded => e.departedAtMillis
    case e: EquipmentHostEvent.PostConditioningCompletedRecorded => e.completedAtMillis
    case e: EquipmentHostEvent.FeedbackAcked => e.ackedAtMillis
    case e: EquipmentHostEvent.PassivationRecorded => e.atMillis
    case e: EquipmentHostEvent.VerificationResolved => e.atMillis
  }

  private def cpTimestamp(event: ControlPlaneEvent): Long = event match {
    case e: RotationEvent => cpRotationTs(e)
    case e: GovernanceEvent => cpGovernanceTs(e)
  }

  private def cpRotationTs(event: RotationEvent): Long = event match {
    case e: ControlPlaneEvent.RotationInitiated => e.initiatedAtMillis
    case e: ControlPlaneEvent.AreaRotationAckRecorded => e.atMillis
    case e: ControlPlaneEvent.RotationStuckMarked => e.stuckAtMillis
    case e: ControlPlaneEvent.RotationEscalated => e.escalatedAtMillis
    case e: ControlPlaneEvent.RotationCommitted => e.committedAtMillis
    case e: ControlPlaneEvent.RotationSuperseded => e.supersededAtMillis
    case e: ControlPlaneEvent.RotationBarrierUnlockedManually => e.unlockedAtMillis
  }

  private def cpGovernanceTs(event: GovernanceEvent): Long = event match {
    case e: ControlPlaneEvent.ExcludedAreaRejoined => e.rejoinedAtMillis
    case e: ControlPlaneEvent.TokenIssuedAudit => e.audit.issuedAtMillis
    case e: ControlPlaneEvent.BreakpointPolicyUpserted => e.atMillis
    case e: ControlPlaneEvent.BreakpointPolicyRemoved => e.atMillis
    case e: ControlPlaneEvent.BreakpointWaitEscalated => e.escalatedAtMillis
  }

  private def cpAuditMeta(
      controlPlaneId: String,
      event: ControlPlaneEvent
  ): (String, Option[String], Option[String]) = event match {
    case e: ControlPlaneEvent.RotationInitiated => (controlPlaneId, Some(e.operatorId), Some(e.reason))
    case e: ControlPlaneEvent.RotationSuperseded => (controlPlaneId, Some(e.operatorId), Some(e.reason))
    case e: ControlPlaneEvent.RotationBarrierUnlockedManually => (controlPlaneId, Some(e.operatorId), Some(e.reason))
    case e: ControlPlaneEvent.TokenIssuedAudit => (controlPlaneId, Some(e.audit.operatorId), Some(e.audit.reason))
    case e: ControlPlaneEvent.BreakpointPolicyUpserted => (controlPlaneId, Some(e.operatorId), Some(e.reason))
    case e: ControlPlaneEvent.BreakpointPolicyRemoved => (controlPlaneId, Some(e.operatorId), Some(e.reason))
    case e: ControlPlaneEvent.BreakpointWaitEscalated => (e.workOrderId.value, None, None)
    case _ => (controlPlaneId, None, None)
  }

  private[readside] def buildTimelineEntry(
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
    case JournalEventPayload.CustodyPool(poolId, e) =>
      CustodyReadSideFolder.extractPoolTimelineRefs(state, poolId, e)
    case JournalEventPayload.DeliveryTransfer(transferId, e) =>
      TransferReBatchReadSideFolder.extractTransferTimelineRefs(state, transferId, e)
    case JournalEventPayload.CustodyReBatch(reBatchId, e) =>
      TransferReBatchReadSideFolder.extractReBatchTimelineRefs(state, reBatchId, e)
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
}

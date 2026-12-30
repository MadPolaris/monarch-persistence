package net.imadz.monarch.persistence.readside

import net.imadz.monarch.domain._
import net.imadz.monarch.persistence.controlplane.{ControlPlaneEvent, GovernanceEvent, RotationEvent}
import net.imadz.monarch.persistence.custody.{
  CustodyPoolEvent,
  CustodyPoolId,
  CustodyPoolLifecycleEvent,
  CustodyPoolMaterialEvent,
  CustodyPoolReservationEvent,
  CustodyReBatchEvent,
  CustodyReBatchProgressionEvent,
  CustodyReBatchRecoveryEvent,
  DeliveryTransferEvent,
  DeliveryTransferFaultEvent,
  DeliveryTransferLifecycleEvent,
  DeliveryTransferMovementEvent,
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

/** Thin union wrapper directly referencing the 5 canonical Protobuf-persisted write-side Event ADTs (`R-22`). ZERO
  * mirror event classes and ZERO field-copying adapters exist in `monarch-readside`: the 63 P0 §2 events have a single
  * source of truth (`WorkOrderEvent`, `LotEvent`, `EquipmentManagerEvent`, `EquipmentHostEvent`, `ControlPlaneEvent`).
  * Only `Unknown` is added for fail-closed transport rejection on unregistered/version-jumped journal records.
  */
sealed trait JournalEventPayload {
  def aggregateKind: AggregateKind
  def eventType: String
  def defaultLane: TimelineLane
}

object JournalEventPayload {

  final case class WorkOrder(workOrderId: WorkOrderId, event: WorkOrderEvent) extends JournalEventPayload {
    override def aggregateKind: AggregateKind = AggregateKind.WorkOrder
    override def eventType: String = JournalEventMetadata.workOrderEventType(event)
    override def defaultLane: TimelineLane = TimelineLane.Judgment
  }

  final case class Lot(workOrderId: WorkOrderId, originalLotId: OriginalLotId, event: LotEvent)
      extends JournalEventPayload {
    override def aggregateKind: AggregateKind = AggregateKind.Lot
    override def eventType: String = JournalEventMetadata.lotEventType(event)
    override def defaultLane: TimelineLane = JournalEventMetadata.lotLane(event)
  }

  final case class Area(areaId: AreaId, event: EquipmentManagerEvent) extends JournalEventPayload {
    override def aggregateKind: AggregateKind = AggregateKind.EquipmentManager
    override def eventType: String = JournalEventMetadata.areaEventType(event)
    override def defaultLane: TimelineLane = JournalEventMetadata.areaLane(event)
  }

  final case class Host(areaId: AreaId, equipmentId: EquipmentId, event: EquipmentHostEvent)
      extends JournalEventPayload {
    override def aggregateKind: AggregateKind = AggregateKind.EquipmentHost
    override def eventType: String = JournalEventMetadata.hostEventType(event)
    override def defaultLane: TimelineLane = JournalEventMetadata.hostLane(event)
  }

  final case class ControlPlane(event: ControlPlaneEvent) extends JournalEventPayload {
    override def aggregateKind: AggregateKind = AggregateKind.ControlPlane
    override def eventType: String = JournalEventMetadata.controlPlaneEventType(event)
    override def defaultLane: TimelineLane = TimelineLane.Control
  }

  final case class CustodyPool(poolId: CustodyPoolId, event: CustodyPoolEvent) extends JournalEventPayload {
    override def aggregateKind: AggregateKind = AggregateKind.CustodyPool
    override def eventType: String = JournalEventMetadata.custodyPoolEventType(event)
    override def defaultLane: TimelineLane = JournalEventMetadata.custodyPoolLane(event)
  }

  final case class DeliveryTransfer(transferId: TransferId, event: DeliveryTransferEvent) extends JournalEventPayload {
    override def aggregateKind: AggregateKind = AggregateKind.DeliveryTransfer
    override def eventType: String = JournalEventMetadata.deliveryTransferEventType(event)
    override def defaultLane: TimelineLane = JournalEventMetadata.deliveryTransferLane(event)
  }

  final case class CustodyReBatch(reBatchId: ReBatchId, event: CustodyReBatchEvent) extends JournalEventPayload {
    override def aggregateKind: AggregateKind = AggregateKind.CustodyReBatch
    override def eventType: String = JournalEventMetadata.custodyReBatchEventType(event)
    override def defaultLane: TimelineLane = JournalEventMetadata.custodyReBatchLane(event)
  }

  /** Fail-closed transport marker for unregistered journal event types or unsupported schema versions. */
  final case class Unknown(rawEventType: String, rawSchemaVersion: Int) extends JournalEventPayload {
    override def aggregateKind: AggregateKind = AggregateKind.ControlPlane
    override def eventType: String = rawEventType
    override def defaultLane: TimelineLane = TimelineLane.Control
  }
}

/** Exhaustive compile-time 1:1 mapping from all 63 persisted write-side events to P0 §2 event names & timeline lanes.
  */
private[readside] object JournalEventMetadata {

  def workOrderEventType(event: WorkOrderEvent): String = event match {
    case _: WorkOrderEvent.WorkOrderActivated => P0EventRegistry.WoWorkOrderActivated
    case _: WorkOrderEvent.WorkOrderPhaseChanged => P0EventRegistry.WoWorkOrderPhaseChanged
    case _: WorkOrderEvent.WorkOrderTombstoned => P0EventRegistry.WoWorkOrderTombstoned
    case _: WorkOrderEvent.FeederCursorAdvanced => P0EventRegistry.WoFeederCursorAdvanced
    case _: WorkOrderEvent.WorkOrderConwipUpdated => P0EventRegistry.WoWorkOrderConwipUpdated
  }

  def lotEventType(event: LotEvent): String = event match {
    case e: LotFlowEvent => lotFlowEventType(e)
    case e: LotControlEvent => lotControlEventType(e)
    case e: LotTopologyEvent => lotTopologyEventType(e)
  }

  private def lotFlowEventType(event: LotFlowEvent): String = event match {
    case _: LotEvent.LotInitialized => P0EventRegistry.LotInitialized
    case _: LotEvent.ProcessBatchDispatched => P0EventRegistry.LotProcessBatchDispatched
    case _: LotEvent.FeedbackSettled => P0EventRegistry.LotFeedbackSettled
    case _: LotEvent.LotHeld => P0EventRegistry.LotHeld
    case _: LotEvent.LotHoldReleased => P0EventRegistry.LotHoldReleased
  }

  private def lotControlEventType(event: LotControlEvent): String = event match {
    case _: LotEvent.BreakpointDispatchParked => P0EventRegistry.LotBreakpointDispatchParked
    case _: LotEvent.BreakpointDispatchReleased => P0EventRegistry.LotBreakpointDispatchReleased
    case _: LotEvent.BreakpointDispositionApplied => P0EventRegistry.LotBreakpointDispositionApplied
    case _: LotEvent.LotTokenAwaitingMarked => P0EventRegistry.LotTokenAwaitingMarked
    case _: LotEvent.LotTokenUpdated => P0EventRegistry.LotTokenUpdated
  }

  private def lotTopologyEventType(event: LotTopologyEvent): String = event match {
    case _: LotEvent.LotSplit => P0EventRegistry.LotSplit
    case _: LotEvent.LotJoined => P0EventRegistry.LotJoined
    case _: LotEvent.LotJoinWaitRecorded => P0EventRegistry.LotJoinWaitRecorded
    case _: LotEvent.LotReworkLooped => P0EventRegistry.LotReworkLooped
  }

  def lotLane(event: LotEvent): TimelineLane = event match {
    case ev: LotEvent.LotHeld => if (ev.hold.isBreakpoint) TimelineLane.Control else TimelineLane.Judgment
    case _: LotEvent.LotHoldReleased => TimelineLane.Control
    case _: LotControlEvent => TimelineLane.Control
    case _: LotFlowEvent | _: LotTopologyEvent => TimelineLane.Judgment
  }

  def areaEventType(event: EquipmentManagerEvent): String = event match {
    case _: EquipmentManagerEvent.AreaBatchRegistered => P0EventRegistry.AreaBatchRegistered
    case _: EquipmentManagerEvent.AreaBatchUnregistered => P0EventRegistry.AreaBatchUnregistered
    case _: EquipmentManagerEvent.AreaGroupingLoaded => P0EventRegistry.AreaGroupingLoaded
    case _: EquipmentManagerEvent.AreaBatchPulled => P0EventRegistry.AreaBatchPulled
    case _: EquipmentManagerEvent.AreaPrepareFailedAccounted => P0EventRegistry.AreaPrepareFailedAccounted
    case _: EquipmentManagerEvent.AreaCapacityReleased => P0EventRegistry.AreaCapacityReleased
    case _: EquipmentManagerEvent.AreaGenerationSynced => P0EventRegistry.AreaGenerationSynced
    case _: EquipmentManagerEvent.AreaMaintenanceDrainStarted => P0EventRegistry.AreaMaintenanceDrainStarted
    case _: EquipmentManagerEvent.AreaMaintenanceResumed => P0EventRegistry.AreaMaintenanceResumed
  }

  def areaLane(event: EquipmentManagerEvent): TimelineLane = event match {
    case _: EquipmentManagerEvent.AreaGenerationSynced | _: EquipmentManagerEvent.AreaMaintenanceDrainStarted |
        _: EquipmentManagerEvent.AreaMaintenanceResumed =>
      TimelineLane.Control
    case _ => TimelineLane.Physical
  }

  def hostEventType(event: EquipmentHostEvent): String = event match {
    case e: HostFencingEvent => hostFencingEventType(e)
    case e: HostPrepareStartEvent => hostPrepareStartEventType(e)
    case e: HostPauseResumeEvent => hostPauseResumeEventType(e)
    case e: HostStopAndFaultEvent => hostStopAndFaultEventType(e)
    case e: HostCompletionAndOccupancyEvent => hostCompletionEventType(e)
  }

  private def hostFencingEventType(event: HostFencingEvent): String = event match {
    case _: EquipmentHostEvent.HostAuthoritativeGenerationUpdated => P0EventRegistry.HostAuthoritativeGenerationUpdated
  }

  private def hostPrepareStartEventType(event: HostPrepareStartEvent): String = event match {
    case _: EquipmentHostEvent.PrepareRequested => P0EventRegistry.HostPrepareRequested
    case _: EquipmentHostEvent.PrepareSucceeded => P0EventRegistry.HostPrepareSucceeded
    case _: EquipmentHostEvent.PrepareRejected => P0EventRegistry.HostPrepareRejected
    case _: EquipmentHostEvent.StartRequested => P0EventRegistry.HostStartRequested
    case _: EquipmentHostEvent.Started => P0EventRegistry.HostStarted
    case _: EquipmentHostEvent.StartFailed => P0EventRegistry.HostStartFailed
  }

  private def hostPauseResumeEventType(event: HostPauseResumeEvent): String = event match {
    case _: EquipmentHostEvent.PauseRequested => P0EventRegistry.HostPauseRequested
    case _: EquipmentHostEvent.Paused => P0EventRegistry.HostPaused
    case _: EquipmentHostEvent.PauseFailed => P0EventRegistry.HostPauseFailed
    case _: EquipmentHostEvent.ResumeRequested => P0EventRegistry.HostResumeRequested
    case _: EquipmentHostEvent.Resumed => P0EventRegistry.HostResumed
    case _: EquipmentHostEvent.ResumeFailed => P0EventRegistry.HostResumeFailed
  }

  private def hostStopAndFaultEventType(event: HostStopAndFaultEvent): String = event match {
    case _: EquipmentHostEvent.GracefulStopRequested => P0EventRegistry.HostGracefulStopRequested
    case _: EquipmentHostEvent.GracefulStopFailed => P0EventRegistry.HostGracefulStopFailed
    case _: EquipmentHostEvent.AbortRequested => P0EventRegistry.HostAbortRequested
    case _: EquipmentHostEvent.AbortFailed => P0EventRegistry.HostAbortFailed
    case _: EquipmentHostEvent.TransitionTimedOutRecorded => P0EventRegistry.HostTransitionTimedOutRecorded
  }

  private def hostCompletionEventType(event: HostCompletionAndOccupancyEvent): String = event match {
    case _: EquipmentHostEvent.ProcessingCompletedRecorded => P0EventRegistry.HostProcessingCompletedRecorded
    case _: EquipmentHostEvent.HeartbeatLostRecorded => P0EventRegistry.HostHeartbeatLostRecorded
    case _: EquipmentHostEvent.MaterialDepartedRecorded => P0EventRegistry.HostMaterialDepartedRecorded
    case _: EquipmentHostEvent.PostConditioningCompletedRecorded =>
      P0EventRegistry.HostPostConditioningCompletedRecorded
    case _: EquipmentHostEvent.FeedbackAcked => P0EventRegistry.HostFeedbackAcked
    case _: EquipmentHostEvent.PassivationRecorded => P0EventRegistry.HostPassivationRecorded
    case _: EquipmentHostEvent.VerificationResolved => P0EventRegistry.HostVerificationResolved
  }

  def hostLane(event: EquipmentHostEvent): TimelineLane = event match {
    case _: HostFencingEvent | _: EquipmentHostEvent.PauseRequested | _: EquipmentHostEvent.ResumeRequested |
        _: EquipmentHostEvent.GracefulStopRequested | _: EquipmentHostEvent.AbortRequested |
        _: EquipmentHostEvent.VerificationResolved =>
      TimelineLane.Control
    case _: EquipmentHostEvent.FeedbackAcked => TimelineLane.Judgment
    case _ => TimelineLane.Physical
  }

  def controlPlaneEventType(event: ControlPlaneEvent): String = event match {
    case e: RotationEvent => cpRotationEventType(e)
    case e: GovernanceEvent => cpGovernanceEventType(e)
  }

  private def cpRotationEventType(event: RotationEvent): String = event match {
    case _: ControlPlaneEvent.RotationInitiated => P0EventRegistry.CpRotationInitiated
    case _: ControlPlaneEvent.AreaRotationAckRecorded => P0EventRegistry.CpAreaRotationAckRecorded
    case _: ControlPlaneEvent.RotationStuckMarked => P0EventRegistry.CpRotationStuckMarked
    case _: ControlPlaneEvent.RotationEscalated => P0EventRegistry.CpRotationEscalated
    case _: ControlPlaneEvent.RotationCommitted => P0EventRegistry.CpRotationCommitted
    case _: ControlPlaneEvent.RotationSuperseded => P0EventRegistry.CpRotationSuperseded
    case _: ControlPlaneEvent.RotationBarrierUnlockedManually => P0EventRegistry.CpRotationBarrierUnlockedManually
  }

  private def cpGovernanceEventType(event: GovernanceEvent): String = event match {
    case _: ControlPlaneEvent.ExcludedAreaRejoined => P0EventRegistry.CpExcludedAreaRejoined
    case _: ControlPlaneEvent.TokenIssuedAudit => P0EventRegistry.CpTokenIssuedAudit
    case _: ControlPlaneEvent.BreakpointPolicyUpserted => P0EventRegistry.CpBreakpointPolicyUpserted
    case _: ControlPlaneEvent.BreakpointPolicyRemoved => P0EventRegistry.CpBreakpointPolicyRemoved
    case _: ControlPlaneEvent.BreakpointWaitEscalated => P0EventRegistry.CpBreakpointWaitEscalated
  }

  def hostEquipmentAreaBatchId(event: EquipmentHostEvent): Option[EquipmentAreaBatchId] = event match {
    case _: HostFencingEvent => None
    case e: HostPrepareStartEvent => hostPrepareStartBatchId(e)
    case e: HostPauseResumeEvent => hostPauseResumeBatchId(e)
    case e: HostStopAndFaultEvent => hostStopAndFaultBatchId(e)
    case e: HostCompletionAndOccupancyEvent => hostCompletionBatchId(e)
  }

  private def hostPrepareStartBatchId(event: HostPrepareStartEvent): Option[EquipmentAreaBatchId] = event match {
    case e: EquipmentHostEvent.PrepareRequested => Some(e.equipmentAreaBatchId)
    case e: EquipmentHostEvent.PrepareSucceeded => Some(e.equipmentAreaBatchId)
    case e: EquipmentHostEvent.PrepareRejected => Some(e.equipmentAreaBatchId)
    case e: EquipmentHostEvent.StartRequested => Some(e.equipmentAreaBatchId)
    case e: EquipmentHostEvent.Started => Some(e.equipmentAreaBatchId)
    case e: EquipmentHostEvent.StartFailed => Some(e.equipmentAreaBatchId)
  }

  private def hostPauseResumeBatchId(event: HostPauseResumeEvent): Option[EquipmentAreaBatchId] = event match {
    case e: EquipmentHostEvent.PauseRequested => Some(e.equipmentAreaBatchId)
    case e: EquipmentHostEvent.Paused => Some(e.equipmentAreaBatchId)
    case e: EquipmentHostEvent.PauseFailed => Some(e.equipmentAreaBatchId)
    case e: EquipmentHostEvent.ResumeRequested => Some(e.equipmentAreaBatchId)
    case e: EquipmentHostEvent.Resumed => Some(e.equipmentAreaBatchId)
    case e: EquipmentHostEvent.ResumeFailed => Some(e.equipmentAreaBatchId)
  }

  private def hostStopAndFaultBatchId(event: HostStopAndFaultEvent): Option[EquipmentAreaBatchId] = event match {
    case e: EquipmentHostEvent.GracefulStopRequested => Some(e.equipmentAreaBatchId)
    case e: EquipmentHostEvent.GracefulStopFailed => Some(e.equipmentAreaBatchId)
    case e: EquipmentHostEvent.AbortRequested => Some(e.equipmentAreaBatchId)
    case e: EquipmentHostEvent.AbortFailed => Some(e.equipmentAreaBatchId)
    case e: EquipmentHostEvent.TransitionTimedOutRecorded => Some(e.equipmentAreaBatchId)
  }

  private def hostCompletionBatchId(event: HostCompletionAndOccupancyEvent): Option[EquipmentAreaBatchId] =
    event match {
      case _: EquipmentHostEvent.FeedbackAcked | _: EquipmentHostEvent.PassivationRecorded => None
      case e: EquipmentHostEvent.ProcessingCompletedRecorded => Some(e.equipmentAreaBatchId)
      case e: EquipmentHostEvent.HeartbeatLostRecorded => Some(e.equipmentAreaBatchId)
      case e: EquipmentHostEvent.MaterialDepartedRecorded => Some(e.equipmentAreaBatchId)
      case e: EquipmentHostEvent.PostConditioningCompletedRecorded => Some(e.equipmentAreaBatchId)
      case e: EquipmentHostEvent.VerificationResolved => Some(e.equipmentAreaBatchId)
    }

  def custodyPoolEventType(event: CustodyPoolEvent): String = event match {
    case e: CustodyPoolLifecycleEvent => poolLifecycleEventType(e)
    case e: CustodyPoolReservationEvent => poolReservationEventType(e)
    case e: CustodyPoolMaterialEvent => poolMaterialEventType(e)
  }

  private def poolLifecycleEventType(event: CustodyPoolLifecycleEvent): String = event match {
    case _: CustodyPoolEvent.CustodyPoolInitialized => CustodyReadSideConstants.PoolInitialized
    case _: CustodyPoolEvent.CustodyPoolDrainStarted => CustodyReadSideConstants.PoolDrainStarted
    case _: CustodyPoolEvent.CustodyPoolResumed => CustodyReadSideConstants.PoolResumed
    case _: CustodyPoolEvent.CustodyPoolClosed => CustodyReadSideConstants.PoolClosed
  }

  private def poolReservationEventType(event: CustodyPoolReservationEvent): String = event match {
    case _: CustodyPoolEvent.CustodySlotReserved => CustodyReadSideConstants.PoolSlotReserved
    case _: CustodyPoolEvent.CustodyReservationRenewed => CustodyReadSideConstants.PoolReservationRenewed
    case _: CustodyPoolEvent.CustodyReservationCancelled => CustodyReadSideConstants.PoolReservationCancelled
    case _: CustodyPoolEvent.CustodyReservationExpired => CustodyReadSideConstants.PoolReservationExpired
  }

  private def poolMaterialEventType(event: CustodyPoolMaterialEvent): String = event match {
    case _: CustodyPoolEvent.CustodyEntryDeposited => CustodyReadSideConstants.PoolEntryDeposited
    case _: CustodyPoolEvent.CustodyEntryWithdrawn => CustodyReadSideConstants.PoolEntryWithdrawn
    case _: CustodyPoolEvent.CustodyEntryLockedForReBatch => CustodyReadSideConstants.PoolEntryLockedForReBatch
    case _: CustodyPoolEvent.CustodyReBatchLockReleased => CustodyReadSideConstants.PoolReBatchLockReleased
    case _: CustodyPoolEvent.CustodyLockedEntryConsumed => CustodyReadSideConstants.PoolLockedEntryConsumed
    case _: CustodyPoolEvent.CustodyDwellAlertEscalated => CustodyReadSideConstants.PoolDwellAlertEscalated
  }

  def custodyPoolLane(event: CustodyPoolEvent): TimelineLane = event match {
    case _: CustodyPoolLifecycleEvent | _: CustodyPoolEvent.CustodyDwellAlertEscalated => TimelineLane.Control
    case _: CustodyPoolEvent.CustodyEntryLockedForReBatch | _: CustodyPoolEvent.CustodyReBatchLockReleased |
        _: CustodyPoolEvent.CustodyLockedEntryConsumed =>
      TimelineLane.Judgment
    case _: CustodyPoolReservationEvent | _: CustodyPoolEvent.CustodyEntryDeposited |
        _: CustodyPoolEvent.CustodyEntryWithdrawn =>
      TimelineLane.Physical
  }

  def deliveryTransferEventType(event: DeliveryTransferEvent): String = event match {
    case e: DeliveryTransferLifecycleEvent => transferLifecycleEventType(e)
    case e: DeliveryTransferMovementEvent => transferMovementEventType(e)
    case e: DeliveryTransferFaultEvent => transferFaultEventType(e)
  }

  private def transferLifecycleEventType(event: DeliveryTransferLifecycleEvent): String = event match {
    case _: DeliveryTransferEvent.TransferPlanned => CustodyReadSideConstants.XferPlanned
    case _: DeliveryTransferEvent.PlannedTransferAborted => CustodyReadSideConstants.XferPlannedAborted
    case _: DeliveryTransferEvent.TransferVerificationResolved => CustodyReadSideConstants.XferVerificationResolved
  }

  private def transferMovementEventType(event: DeliveryTransferMovementEvent): String = event match {
    case _: DeliveryTransferEvent.TransferAcquireStarted => CustodyReadSideConstants.XferAcquireStarted
    case _: DeliveryTransferEvent.TransferMaterialAcquired => CustodyReadSideConstants.XferMaterialAcquired
    case _: DeliveryTransferEvent.TransferReservationLostInTransit =>
      CustodyReadSideConstants.XferReservationLostInTransit
    case _: DeliveryTransferEvent.TransferDivertedReservationBound =>
      CustodyReadSideConstants.XferDivertedReservationBound
    case _: DeliveryTransferEvent.TransferDepositStarted => CustodyReadSideConstants.XferDepositStarted
    case _: DeliveryTransferEvent.TransferDepositConfirmed => CustodyReadSideConstants.XferDepositConfirmed
  }

  private def transferFaultEventType(event: DeliveryTransferFaultEvent): String = event match {
    case _: DeliveryTransferEvent.TransferAcquireFaultRecorded => CustodyReadSideConstants.XferAcquireFaultRecorded
    case _: DeliveryTransferEvent.TransferInTransitFaultRecorded =>
      CustodyReadSideConstants.XferInTransitFaultRecorded
    case _: DeliveryTransferEvent.TransferDepositFaultRecorded => CustodyReadSideConstants.XferDepositFaultRecorded
  }

  def deliveryTransferLane(event: DeliveryTransferEvent): TimelineLane = event match {
    case _: DeliveryTransferEvent.TransferVerificationResolved => TimelineLane.Control
    case _: DeliveryTransferLifecycleEvent | _: DeliveryTransferMovementEvent | _: DeliveryTransferFaultEvent =>
      TimelineLane.Physical
  }

  def custodyReBatchEventType(event: CustodyReBatchEvent): String = event match {
    case e: CustodyReBatchProgressionEvent => reBatchProgressionEventType(e)
    case e: CustodyReBatchRecoveryEvent => reBatchRecoveryEventType(e)
  }

  private def reBatchProgressionEventType(event: CustodyReBatchProgressionEvent): String = event match {
    case _: CustodyReBatchEvent.ReBatchInitiated => CustodyReadSideConstants.ReBatchInitiated
    case _: CustodyReBatchEvent.ReBatchSourcesLocked => CustodyReadSideConstants.ReBatchSourcesLocked
    case _: CustodyReBatchEvent.ReBatchLineageCommitted => CustodyReadSideConstants.ReBatchLineageCommitted
    case _: CustodyReBatchEvent.ReBatchTargetsMaterialized => CustodyReadSideConstants.ReBatchTargetsMaterialized
  }

  private def reBatchRecoveryEventType(event: CustodyReBatchRecoveryEvent): String = event match {
    case _: CustodyReBatchEvent.ReBatchSourceLockFailed => CustodyReadSideConstants.ReBatchSourceLockFailed
    case _: CustodyReBatchEvent.ReBatchLocksCompensated => CustodyReadSideConstants.ReBatchLocksCompensated
    case _: CustodyReBatchEvent.ReBatchFaultRecorded => CustodyReadSideConstants.ReBatchFaultRecorded
    case _: CustodyReBatchEvent.ReBatchVerificationResolved => CustodyReadSideConstants.ReBatchVerificationResolved
  }

  def custodyReBatchLane(event: CustodyReBatchEvent): TimelineLane = event match {
    case _: CustodyReBatchEvent.ReBatchVerificationResolved => TimelineLane.Control
    case _: CustodyReBatchProgressionEvent | _: CustodyReBatchRecoveryEvent => TimelineLane.Judgment
  }
}

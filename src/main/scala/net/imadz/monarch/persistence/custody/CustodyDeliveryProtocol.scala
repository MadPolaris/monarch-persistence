package net.imadz.monarch.persistence.custody

import akka.actor.typed.ActorRef
import net.imadz.monarch.domain._
import net.imadz.monarch.persistence.equipment._
import net.imadz.monarch.persistence.lot.{LotCommand, LotSettings}
import net.imadz.monarch.persistence.workorder.{WorkOrderCommand, WorkOrderSettings}

/** Internal supervisor commands managed exclusively by `CustodyDeliveryBootstrap` (watched rollback per `R-27`). */
private[custody] sealed trait CustodyRuntimeSupervisorCommand[In <: BatchInputShape[_], RawFeedback, Out]

private[custody] object CustodyRuntimeSupervisorCommand {
  final case class SpawnWorkOrder[In <: BatchInputShape[_], RawFeedback, Out](
      workOrderId: WorkOrderId,
      settings: WorkOrderSettings,
      replyTo: ActorRef[Either[RejectCode, ActorRef[WorkOrderCommand]]]
  ) extends CustodyRuntimeSupervisorCommand[In, RawFeedback, Out]

  final case class SpawnLot[In <: BatchInputShape[_], RawFeedback, Out](
      originalLotId: OriginalLotId,
      lotId: LotId,
      workOrderId: WorkOrderId,
      settings: LotSettings,
      initialToken: FencingToken,
      replyTo: ActorRef[Either[RejectCode, ActorRef[LotCommand]]]
  ) extends CustodyRuntimeSupervisorCommand[In, RawFeedback, Out]

  final case class RollbackWorkOrderSpawn[In <: BatchInputShape[_], RawFeedback, Out](
      workOrderId: WorkOrderId,
      ref: ActorRef[WorkOrderCommand],
      replyTo: ActorRef[Either[RejectCode, ActorRef[WorkOrderCommand]]],
      error: RejectCode
  ) extends CustodyRuntimeSupervisorCommand[In, RawFeedback, Out]

  final case class WorkOrderRollbackTerminated[In <: BatchInputShape[_], RawFeedback, Out](
      workOrderId: WorkOrderId,
      replyTo: ActorRef[Either[RejectCode, ActorRef[WorkOrderCommand]]],
      error: RejectCode
  ) extends CustodyRuntimeSupervisorCommand[In, RawFeedback, Out]

  final case class RollbackLotSpawn[In <: BatchInputShape[_], RawFeedback, Out](
      originalLotId: OriginalLotId,
      lotId: LotId,
      ref: ActorRef[LotCommand],
      replyTo: ActorRef[Either[RejectCode, ActorRef[LotCommand]]],
      error: RejectCode
  ) extends CustodyRuntimeSupervisorCommand[In, RawFeedback, Out]

  final case class LotRollbackTerminated[In <: BatchInputShape[_], RawFeedback, Out](
      originalLotId: OriginalLotId,
      lotId: LotId,
      replyTo: ActorRef[Either[RejectCode, ActorRef[LotCommand]]],
      error: RejectCode
  ) extends CustodyRuntimeSupervisorCommand[In, RawFeedback, Out]

  final case class Shutdown[In <: BatchInputShape[_], RawFeedback, Out]()
      extends CustodyRuntimeSupervisorCommand[In, RawFeedback, Out]
}

/** Sealed command hierarchy for `CustodyDeliveryCoordinator`, partitioned cleanly to keep `CCN <= 10` (`R-19`). */
sealed trait CustodyDeliveryCommand[In <: BatchInputShape[_], RawFeedback, Out]

sealed trait CustodyDeliveryExternalCommand[In <: BatchInputShape[_], RawFeedback, Out]
    extends CustodyDeliveryCommand[In, RawFeedback, Out]

sealed trait CustodyDeliveryCallbackCommand[In <: BatchInputShape[_], RawFeedback, Out]
    extends CustodyDeliveryCommand[In, RawFeedback, Out]

private[custody] sealed trait CustodyDeliveryLotControlCallback[In <: BatchInputShape[_], RawFeedback, Out]
    extends CustodyDeliveryCallbackCommand[In, RawFeedback, Out]

private[custody] sealed trait CustodyDeliveryHostCustodyCallback[In <: BatchInputShape[_], RawFeedback, Out]
    extends CustodyDeliveryCallbackCommand[In, RawFeedback, Out]

private[custody] sealed trait CustodyDeliveryInternalCommand[In <: BatchInputShape[_], RawFeedback, Out]
    extends CustodyDeliveryCommand[In, RawFeedback, Out]

private[custody] sealed trait CustodyDeliveryTransferInternal[In <: BatchInputShape[_], RawFeedback, Out]
    extends CustodyDeliveryInternalCommand[In, RawFeedback, Out]

private[custody] sealed trait CustodyDeliveryHostInternal[In <: BatchInputShape[_], RawFeedback, Out]
    extends CustodyDeliveryInternalCommand[In, RawFeedback, Out]

private[custody] sealed trait CustodyDeliveryHostPullInternal[In <: BatchInputShape[_], RawFeedback, Out]
    extends CustodyDeliveryHostInternal[In, RawFeedback, Out]

private[custody] sealed trait CustodyDeliveryHostLifecycleInternal[In <: BatchInputShape[_], RawFeedback, Out]
    extends CustodyDeliveryHostInternal[In, RawFeedback, Out]

private[custody] sealed trait CustodyDeliveryOutboxInternal[In <: BatchInputShape[_], RawFeedback, Out]
    extends CustodyDeliveryInternalCommand[In, RawFeedback, Out]

object CustodyDeliveryCommand {

  // ---- External & Topology Management Commands ----

  final case class BindTopologyCommand[In <: BatchInputShape[_], RawFeedback, Out](
      topology: CoordinatorTopology[In, RawFeedback, Out],
      replyTo: ActorRef[Either[RejectCode, CoordinatorView]]
  ) extends CustodyDeliveryExternalCommand[In, RawFeedback, Out]

  final case class RegisterWorkOrderCommand[In <: BatchInputShape[_], RawFeedback, Out](
      workOrderId: WorkOrderId,
      workOrderRef: ActorRef[WorkOrderCommand],
      replyTo: ActorRef[Either[RejectCode, CoordinatorView]]
  ) extends CustodyDeliveryExternalCommand[In, RawFeedback, Out]

  final case class RegisterLotCommand[In <: BatchInputShape[_], RawFeedback, Out](
      lotId: LotId,
      lotRef: ActorRef[LotCommand],
      initialToken: FencingToken,
      replyTo: ActorRef[Either[RejectCode, CoordinatorView]],
      originalLotId: Option[OriginalLotId] = None
  ) extends CustodyDeliveryExternalCommand[In, RawFeedback, Out]

  final case class UpdateLotTokenCacheCommand[In <: BatchInputShape[_], RawFeedback, Out](
      lotId: LotId,
      token: FencingToken,
      replyTo: ActorRef[Either[RejectCode, CoordinatorView]]
  ) extends CustodyDeliveryExternalCommand[In, RawFeedback, Out]

  final case class SubmitEntryBatchCommand[In <: BatchInputShape[_], RawFeedback, Out](
      workOrderId: WorkOrderId,
      originalLotId: OriginalLotId,
      lotId: LotId,
      nodeId: NodeId,
      processBatchId: ProcessBatchId,
      executionTokenId: ExecutionTokenId,
      input: In,
      byteSize: Long,
      groupKey: Option[GroupKey],
      priorityTier: Option[Long],
      deadlineMillis: Option[Long],
      token: FencingToken,
      replyTo: ActorRef[Either[RejectCode, EntryBatchSubmissionAck]]
  ) extends CustodyDeliveryExternalCommand[In, RawFeedback, Out]

  final case class DrainStagedForAreaCommand[In <: BatchInputShape[_], RawFeedback, Out](
      areaId: AreaId,
      replyTo: ActorRef[Either[RejectCode, StagedDrainResult]]
  ) extends CustodyDeliveryExternalCommand[In, RawFeedback, Out]

  final case class TriggerAreaPullCommand[In <: BatchInputShape[_], RawFeedback, Out](
      areaId: AreaId,
      equipmentId: EquipmentId,
      replyTo: ActorRef[Either[RejectCode, Option[EquipmentAreaBatchId]]]
  ) extends CustodyDeliveryExternalCommand[In, RawFeedback, Out]

  final case class GetCoordinatorSnapshot[In <: BatchInputShape[_], RawFeedback, Out](
      replyTo: ActorRef[CoordinatorView]
  ) extends CustodyDeliveryExternalCommand[In, RawFeedback, Out]

  // ---- Aggregate Callback Signals ----

  final case class BroadcastGenerationCommand[In <: BatchInputShape[_], RawFeedback, Out](
      targetAreas: Set[AreaId],
      update: UpdateAuthoritativeGeneration
  ) extends CustodyDeliveryLotControlCallback[In, RawFeedback, Out]

  final case class HandleHostOutboxFeedback[In <: BatchInputShape[_], RawFeedback, Out](
      envelope: HostFeedbackEnvelope
  ) extends CustodyDeliveryLotControlCallback[In, RawFeedback, Out]

  final case class TrackLotBreakpointWait[In <: BatchInputShape[_], RawFeedback, Out](
      workOrderId: WorkOrderId,
      lotId: LotId,
      holdId: HoldId,
      parkedAtMillis: Long
  ) extends CustodyDeliveryLotControlCallback[In, RawFeedback, Out]

  final case class ClearLotBreakpointWait[In <: BatchInputShape[_], RawFeedback, Out](
      workOrderId: WorkOrderId,
      lotId: LotId,
      holdId: HoldId
  ) extends CustodyDeliveryLotControlCallback[In, RawFeedback, Out]

  final case class NotifyHostAvailable[In <: BatchInputShape[_], RawFeedback, Out](
      areaId: AreaId,
      equipmentId: EquipmentId,
      releasedEabId: Option[EquipmentAreaBatchId]
  ) extends CustodyDeliveryHostCustodyCallback[In, RawFeedback, Out]

  final case class HandleHostPrepareRejected[In <: BatchInputShape[_], RawFeedback, Out](
      areaId: AreaId,
      fact: PrepareRejectionFact
  ) extends CustodyDeliveryHostCustodyCallback[In, RawFeedback, Out]

  final case class HandleHostProgressReport[In <: BatchInputShape[_], RawFeedback, Out](
      areaId: AreaId,
      equipmentId: EquipmentId,
      equipmentAreaBatchId: EquipmentAreaBatchId,
      rawFeedback: RawFeedback
  ) extends CustodyDeliveryHostCustodyCallback[In, RawFeedback, Out]

  final case class HandlePoolReservationExpired[In <: BatchInputShape[_], RawFeedback, Out](
      event: CustodyPoolEvent.CustodyReservationExpired
  ) extends CustodyDeliveryHostCustodyCallback[In, RawFeedback, Out]

  final case class HandleTransferReservationLost[In <: BatchInputShape[_], RawFeedback, Out](
      event: DeliveryTransferEvent.TransferReservationLostInTransit
  ) extends CustodyDeliveryHostCustodyCallback[In, RawFeedback, Out]

  final case class HandleTransferTerminal[In <: BatchInputShape[_], RawFeedback, Out](
      view: DeliveryTransferView
  ) extends CustodyDeliveryHostCustodyCallback[In, RawFeedback, Out]

  final case class NotifyConwipHeadroomReopened[In <: BatchInputShape[_], RawFeedback, Out](
      workOrderId: WorkOrderId,
      activeWipItems: Long
  ) extends CustodyDeliveryHostCustodyCallback[In, RawFeedback, Out]

  // ---- Internal Coordinator Actor Signals ----

  private[custody] final case class LaunchTransferCommand[In <: BatchInputShape[_], RawFeedback, Out](
      transferId: TransferId,
      reservationId: CustodyReservationId,
      custodyKey: CustodyKey,
      sourceLocation: CustodyLocationRef,
      destLocation: CustodyLocationRef,
      leaseExpiresAtMillis: Long,
      source: TransferSourceBinding,
      dest: TransferDestBindingSpec[In],
      batch: ActiveBatchContext[In],
      registerBatchContext: Boolean,
      preAcquire: TransferPhase.PreAcquire[In]
  ) extends CustodyDeliveryTransferInternal[In, RawFeedback, Out]

  private[custody] final case class TransferPlanFailed[In <: BatchInputShape[_], RawFeedback, Out](
      areaId: AreaId,
      processBatchId: ProcessBatchId,
      reason: RejectCode,
      releaseOutboxFeedbackId: Option[FeedbackId] = None
  ) extends CustodyDeliveryTransferInternal[In, RawFeedback, Out]

  private[custody] final case class UpdateTransferPlanDestination[In <: BatchInputShape[_], RawFeedback, Out](
      transferId: TransferId,
      newDestLocation: CustodyLocationRef,
      newReservationId: CustodyReservationId,
      newLeaseExpiresAtMillis: Long,
      newDest: TransferDestBindingSpec[In],
      batch: ActiveBatchContext[In]
  ) extends CustodyDeliveryTransferInternal[In, RawFeedback, Out]

  private[custody] final case class HandleTransferMaterialAcquired[In <: BatchInputShape[_], RawFeedback, Out](
      transferId: TransferId,
      custodyKey: CustodyKey
  ) extends CustodyDeliveryTransferInternal[In, RawFeedback, Out]

  private[custody] final case class HandleTransferDivertedBound[In <: BatchInputShape[_], RawFeedback, Out](
      transferId: TransferId,
      custodyKey: CustodyKey
  ) extends CustodyDeliveryTransferInternal[In, RawFeedback, Out]

  private[custody] final case class HandleTransferStartupFailed[In <: BatchInputShape[_], RawFeedback, Out](
      transferId: TransferId,
      reason: RejectCode
  ) extends CustodyDeliveryTransferInternal[In, RawFeedback, Out]

  private[custody] final case class RecordPendingExpiredReservation[In <: BatchInputShape[_], RawFeedback, Out](
      transferId: TransferId,
      reservationId: CustodyReservationId
  ) extends CustodyDeliveryTransferInternal[In, RawFeedback, Out]

  private[custody] final case class ReleaseDrainInFlight[In <: BatchInputShape[_], RawFeedback, Out](
      processBatchId: ProcessBatchId
  ) extends CustodyDeliveryTransferInternal[In, RawFeedback, Out]

  private[custody] final case class TransferActorTerminated[In <: BatchInputShape[_], RawFeedback, Out](
      transferId: TransferId
  ) extends CustodyDeliveryTransferInternal[In, RawFeedback, Out]

  private[custody] final case class FinalizeSubmittedBatch[In <: BatchInputShape[_], RawFeedback, Out](
      batchCtx: ActiveBatchContext[In],
      token: FencingToken,
      replyTo: ActorRef[Unit]
  ) extends CustodyDeliveryHostLifecycleInternal[In, RawFeedback, Out]

  private[custody] final case class RollbackSubmittedBatch[In <: BatchInputShape[_], RawFeedback, Out](
      processBatchId: ProcessBatchId,
      replyTo: ActorRef[Unit]
  ) extends CustodyDeliveryHostLifecycleInternal[In, RawFeedback, Out]

  private[custody] final case class TryAcquireHostPullSlot[In <: BatchInputShape[_], RawFeedback, Out](
      areaId: AreaId,
      equipmentId: EquipmentId,
      replyTo: ActorRef[Boolean]
  ) extends CustodyDeliveryHostPullInternal[In, RawFeedback, Out]

  private[custody] final case class CompleteHostPullAndPrepare[In <: BatchInputShape[_], RawFeedback, Out](
      areaId: AreaId,
      equipmentId: EquipmentId,
      pulled: AreaPullResult,
      beforeHostEpoch: Long,
      replyToOpt: Option[ActorRef[Either[RejectCode, Option[EquipmentAreaBatchId]]]]
  ) extends CustodyDeliveryHostPullInternal[In, RawFeedback, Out]

  private[custody] final case class RedispatchPreparedBatch[In <: BatchInputShape[_], RawFeedback, Out](
      areaId: AreaId,
      failedEquipmentId: EquipmentId,
      equipmentAreaBatchId: EquipmentAreaBatchId
  ) extends CustodyDeliveryHostPullInternal[In, RawFeedback, Out]

  private[custody] final case class RequeuePendingRedispatch[In <: BatchInputShape[_], RawFeedback, Out](
      areaId: AreaId,
      attemptedEquipmentId: EquipmentId,
      entry: PendingAreaRedispatch,
      triedHosts: Set[EquipmentId]
  ) extends CustodyDeliveryHostPullInternal[In, RawFeedback, Out]

  private[custody] final case class ClearActiveHostBatch[In <: BatchInputShape[_], RawFeedback, Out](
      equipmentAreaBatchId: EquipmentAreaBatchId,
      pruneProcessBatchIds: Vector[ProcessBatchId] = Vector.empty
  ) extends CustodyDeliveryHostLifecycleInternal[In, RawFeedback, Out]

  private[custody] final case class TransferActiveHostBatch[In <: BatchInputShape[_], RawFeedback, Out](
      areaId: AreaId,
      toEquipmentId: EquipmentId,
      equipmentAreaBatchId: EquipmentAreaBatchId
  ) extends CustodyDeliveryHostLifecycleInternal[In, RawFeedback, Out]

  private[custody] final case class MarkPrepareVerificationHold[In <: BatchInputShape[_], RawFeedback, Out](
      areaId: AreaId,
      equipmentId: EquipmentId,
      equipmentAreaBatchId: EquipmentAreaBatchId
  ) extends CustodyDeliveryHostLifecycleInternal[In, RawFeedback, Out]

  private[custody] final case class NotifyAreaHostsAvailable[In <: BatchInputShape[_], RawFeedback, Out](
      areaId: AreaId
  ) extends CustodyDeliveryHostPullInternal[In, RawFeedback, Out]

  private[custody] final case class ReleaseHostPullInFlight[In <: BatchInputShape[_], RawFeedback, Out](
      areaId: AreaId,
      equipmentId: EquipmentId
  ) extends CustodyDeliveryHostPullInternal[In, RawFeedback, Out]

  private[custody] final case class ReleaseOutboxInFlight[In <: BatchInputShape[_], RawFeedback, Out](
      feedbackId: FeedbackId
  ) extends CustodyDeliveryOutboxInternal[In, RawFeedback, Out]

  private[custody] final case class CompleteOutboxFeedback[In <: BatchInputShape[_], RawFeedback, Out](
      feedbackId: FeedbackId,
      processBatchId: ProcessBatchId
  ) extends CustodyDeliveryOutboxInternal[In, RawFeedback, Out]

  private[custody] final case class RecordLotPhysicalHistory[In <: BatchInputShape[_], RawFeedback, Out](
      lotId: LotId,
      nodeId: NodeId,
      settlementClass: SettlementClass,
      itemCount: Long,
      atMillis: Long
  ) extends CustodyDeliveryOutboxInternal[In, RawFeedback, Out]

  private[custody] final case class ApplyTerminalPrune[In <: BatchInputShape[_], RawFeedback, Out](
      action: TerminalPruneAction
  ) extends CustodyDeliveryOutboxInternal[In, RawFeedback, Out]

  private[custody] final case class RegisterVerificationHold[In <: BatchInputShape[_], RawFeedback, Out](
      areaId: AreaId,
      equipmentId: EquipmentId,
      eabId: EquipmentAreaBatchId,
      taskRunEpoch: Long,
      processBatchId: ProcessBatchId,
      terminalPruneAction: Option[TerminalPruneAction]
  ) extends CustodyDeliveryOutboxInternal[In, RawFeedback, Out]
}

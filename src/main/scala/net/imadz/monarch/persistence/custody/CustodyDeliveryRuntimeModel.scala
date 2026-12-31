package net.imadz.monarch.persistence.custody

import akka.actor.typed.ActorRef
import net.imadz.monarch.domain._
import net.imadz.monarch.persistence.controlplane.{ControlActorContext, ControlPlaneCommand}
import net.imadz.monarch.persistence.equipment._
import net.imadz.monarch.persistence.lot.LotCommand
import net.imadz.monarch.persistence.workorder.WorkOrderCommand

import scala.concurrent.duration.FiniteDuration

/** Centralized reject business codes for `CustodyDeliveryCoordinator` and `CustodyDeliveryBootstrap` (`R-21`). */
object CustodyDeliveryRuntimeRejectCodes {
  val InvalidSettings: String = "CUSTODY_DELIVERY_INVALID_SETTINGS"
  val InvalidBootstrapConfig: String = "CUSTODY_DELIVERY_INVALID_BOOTSTRAP_CONFIG"
  val InvalidSubmitBatch: String = "CUSTODY_DELIVERY_INVALID_SUBMIT_BATCH"
  val DuplicateProcessBatch: String = "CUSTODY_DELIVERY_DUPLICATE_PROCESS_BATCH"
  val DuplicateEntityId: String = "CUSTODY_DELIVERY_DUPLICATE_ENTITY_ID"
  val TopologyNotBound: String = "CUSTODY_DELIVERY_TOPOLOGY_NOT_BOUND"
  val UnknownWorkOrder: String = "CUSTODY_DELIVERY_UNKNOWN_WORKORDER"
  val MissingLotToken: String = "CUSTODY_DELIVERY_MISSING_LOT_TOKEN"
  val NoCustodyPoolAvailable: String = "CUSTODY_DELIVERY_NO_POOL_AVAILABLE"
  val TerminalExitAuditMissing: String = "CUSTODY_DELIVERY_TERMINAL_EXIT_AUDIT_MISSING"
  val UnsupportedSplitOutcomes: String = "CUSTODY_DELIVERY_UNSUPPORTED_MULTI_OUTCOME"
  val UnsupportedRouteFlow: String = "CUSTODY_DELIVERY_UNSUPPORTED_ROUTE_FLOW"
  val HostPullFailed: String = "CUSTODY_DELIVERY_HOST_PULL_FAILED"
}

/** Validated, fully parameterized runtime settings for `CustodyDeliveryCoordinator` (zero hardcoded defaults per §9.3,
  * zero dead fields per `C-05`/`R-34`, `d.toMillis >= 1L` only per `R-35`).
  */
sealed abstract case class CustodyDeliverySettings private (
    askTimeout: FiniteDuration,
    directTransportLeaseTtl: FiniteDuration,
    poolReservationLeaseTtl: FiniteDuration,
    defaultGroupKey: GroupKey,
    defaultPriorityTier: Long,
    transferSettings: DeliveryTransferSettings
)

object CustodyDeliverySettings {

  def create(
      askTimeout: FiniteDuration,
      directTransportLeaseTtl: FiniteDuration,
      poolReservationLeaseTtl: FiniteDuration,
      defaultGroupKey: GroupKey,
      defaultPriorityTier: Long,
      transferSettings: DeliveryTransferSettings
  ): Either[RejectCode, CustodyDeliverySettings] =
    for {
      _ <- requirePositiveDuration("askTimeout", askTimeout)
      _ <- requirePositiveDuration("directTransportLeaseTtl", directTransportLeaseTtl)
      _ <- requirePositiveDuration("poolReservationLeaseTtl", poolReservationLeaseTtl)
      _ <- requireNonBlank("defaultGroupKey", defaultGroupKey.value)
      _ <- requireNonNegativeLong("defaultPriorityTier", defaultPriorityTier)
    } yield new CustodyDeliverySettings(
      askTimeout = askTimeout,
      directTransportLeaseTtl = directTransportLeaseTtl,
      poolReservationLeaseTtl = poolReservationLeaseTtl,
      defaultGroupKey = GroupKey(defaultGroupKey.value.trim),
      defaultPriorityTier = defaultPriorityTier,
      transferSettings = transferSettings
    ) {}

  private def requirePositiveDuration(name: String, d: FiniteDuration): Either[RejectCode, Unit] =
    if (d.toMillis >= 1L) Right(())
    else Left(CoreRejectCodes.harmless(s"${CustodyDeliveryRuntimeRejectCodes.InvalidSettings}:$name"))

  private def requireNonBlank(name: String, value: String): Either[RejectCode, Unit] =
    if (value.trim.nonEmpty) Right(())
    else Left(CoreRejectCodes.harmless(s"${CustodyDeliveryRuntimeRejectCodes.InvalidSettings}:$name"))

  private def requireNonNegativeLong(name: String, value: Long): Either[RejectCode, Unit] =
    if (value >= 0L) Right(())
    else Left(CoreRejectCodes.harmless(s"${CustodyDeliveryRuntimeRejectCodes.InvalidSettings}:$name"))
}

/** External observer hooks wired from every aggregate callback & coordinator fault path (zero dead hooks). */
final case class CustodyDeliveryObservers(
    onBackpressure: (AreaId, ProcessBatchId, RejectCode) => Unit = (_, _, _) => (),
    onProgressAnomaly: (EquipmentId, EquipmentAreaBatchId, RejectCode) => Unit = (_, _, _) => (),
    onHeartbeatLost: (EquipmentId, EquipmentAreaBatchId, Long, String) => Unit = (_, _, _, _) => (),
    onDangerousKeepAliveAlert: (EquipmentId, RejectCode) => Unit = (_, _) => (),
    onTransferVerificationRequired: DeliveryTransferFaultEvent => Unit = _ => (),
    onDwellAlertEscalated: CustodyPoolEvent.CustodyDwellAlertEscalated => Unit = _ => (),
    onBarrierStuck: (RotationBarrier, Set[AreaId]) => Unit = (_, _) => (),
    onBarrierEscalated: (RotationBarrier, Set[AreaId]) => Unit = (_, _) => (),
    onBreakpointWaitEscalated: (net.imadz.monarch.persistence.controlplane.BreakpointWaitEntryView, Long) => Unit =
      (_, _) => (),
    onConwipHeadroomReopened: (WorkOrderId, Long) => Unit = (_, _) => (),
    onWorkOrderTombstoned: ActivationTombstone => Unit = _ => (),
    onLotBatchDispatched: (LotId, ProcessBatchId, NodeId, Long, Long) => Unit = (_, _, _, _, _) => (),
    onLotDecisionTimedOut: (LotId, HoldId) => Unit = (_, _) => (),
    onLotFeedbackAck: (LotId, FeedbackId, ProcessBatchId) => Unit = (_, _, _) => (),
    onCoordinationError: (String, RejectCode) => Unit = (_, _) => ()
)

object CustodyDeliveryObservers {
  val NoOp: CustodyDeliveryObservers = CustodyDeliveryObservers()
}

/** Live actor topology bound once by `CustodyDeliveryBootstrap` into `CustodyDeliveryCoordinator`. */
final case class CoordinatorTopology[In <: BatchInputShape[_], RawFeedback, Out](
    registry: StepRouteRegistry[In, RawFeedback, Out],
    controlPlane: ActorRef[ControlPlaneCommand],
    workOrders: Map[WorkOrderId, ActorRef[WorkOrderCommand]],
    lots: Map[LotId, ActorRef[LotCommand]],
    areaManagers: Map[AreaId, ActorRef[EquipmentManagerCommand[In, RawFeedback]]],
    hostsByArea: Map[AreaId, Vector[(EquipmentId, ActorRef[EquipmentHostCommand[In, RawFeedback]])]],
    hosts: Map[(AreaId, EquipmentId), ActorRef[EquipmentHostCommand[In, RawFeedback]]],
    pools: Map[CustodyPoolId, CustodyPoolDescriptor],
    terminalExitActor: Option[ControlActorContext]
)

/** Read-only snapshot of `CustodyDeliveryCoordinator`'s live ephemeral orchestration state. */
final case class CoordinatorView(
    topologyBound: Boolean,
    activeBatchCount: Int,
    stagedEntryCount: Int,
    activeTransferCount: Int,
    stagedBatchIds: Vector[ProcessBatchId],
    activeTransferIds: Vector[TransferId]
)

/** Reply emitted by `SubmitEntryBatchCommand` after dispatching a batch into Lot + AreaInput + Pull/Prepare/Start. */
final case class EntryBatchSubmissionAck(
    processBatchId: ProcessBatchId,
    areaId: AreaId,
    equipmentId: EquipmentId,
    equipmentAreaBatchId: Option[EquipmentAreaBatchId]
)

/** Reply emitted by `DrainStagedForAreaCommand` reporting whether a staged batch was transferred into the area. */
final case class StagedDrainResult(
    areaId: AreaId,
    transferredBatchId: Option[ProcessBatchId],
    transferId: Option[TransferId]
)

/** Pure fail-closed validators for bootstrap config and entry submissions (`R-21`, `R-26`, `R-31`, `R-34`). */
private[custody] object CustodyDeliveryValidators {

  def validateBootstrapConfig[In <: BatchInputShape[_], RawFeedback, Out](
      config: CustodyDeliveryBootstrapConfig[In, RawFeedback, Out]
  ): Either[RejectCode, Unit] =
    for {
      _ <- requireBootstrapCond(config.controlPlaneId.trim.nonEmpty, "controlPlaneId")
      _ <- requireBootstrapCond(
        config.bootstrapOperator.hasAudit && config.bootstrapOperator.role.canOperate,
        "bootstrapOperator"
      )
      _ <- validateOptionalTerminalActor(config.terminalExitActor)
      _ <- requireBootstrapCond(config.areas.nonEmpty, "areas")
      _ <- validateAreas(config.areas, config.registry)
      _ <- validatePools(config.pools, config.areas.map(_.areaId).toSet)
    } yield ()

  def validateSubmitBatch[In <: BatchInputShape[_], RawFeedback, Out](
      cmd: CustodyDeliveryCommand.SubmitEntryBatchCommand[In, RawFeedback, Out]
  ): Either[RejectCode, Unit] =
    for {
      _ <- requireSubmitCond(cmd.byteSize > 0L, "byteSize")
      _ <- validateSubmitOptionalBounds(cmd)
      _ <- validateSubmitIdentities(cmd)
      _ <- validateSubmitManifest(cmd)
      _ <- CustodyDeliveryPlanner.validateLotTokenScope(cmd.token, Some(cmd.workOrderId), cmd.lotId)
    } yield ()

  private def requireBootstrapCond(cond: Boolean, field: String): Either[RejectCode, Unit] =
    if (cond) Right(())
    else Left(CoreRejectCodes.harmless(s"${CustodyDeliveryRuntimeRejectCodes.InvalidBootstrapConfig}:$field"))

  private def validateOptionalTerminalActor(actorOpt: Option[ControlActorContext]): Either[RejectCode, Unit] =
    actorOpt match {
      case None => Right(())
      case Some(actor) => requireBootstrapCond(actor.hasAudit && actor.role.canOperate, "terminalExitActor")
    }

  private def validateAreas[In <: BatchInputShape[_], RawFeedback, Out](
      areas: Vector[AreaBootstrapSpec],
      registry: StepRouteRegistry[In, RawFeedback, Out]
  ): Either[RejectCode, Unit] = {
    val areaIds = areas.map(_.areaId)
    if (areaIds.distinct.size != areaIds.size) {
      Left(CoreRejectCodes.harmless(s"${CustodyDeliveryRuntimeRejectCodes.InvalidBootstrapConfig}:duplicateArea"))
    } else if (!registry.areaIds.subsetOf(areaIds.toSet)) {
      Left(
        CoreRejectCodes.harmless(s"${CustodyDeliveryRuntimeRejectCodes.InvalidBootstrapConfig}:missingRegistryArea")
      )
    } else {
      areas.foldLeft[Either[RejectCode, Unit]](Right(())) { (acc, spec) =>
        acc.flatMap(_ => validateSingleArea(spec, registry))
      }
    }
  }

  private def validateSingleArea[In <: BatchInputShape[_], RawFeedback, Out](
      spec: AreaBootstrapSpec,
      registry: StepRouteRegistry[In, RawFeedback, Out]
  ): Either[RejectCode, Unit] =
    if (spec.areaId.value.trim.isEmpty || spec.equipmentIds.isEmpty) {
      Left(
        CoreRejectCodes.harmless(
          s"${CustodyDeliveryRuntimeRejectCodes.InvalidBootstrapConfig}:area:${spec.areaId.value}"
        )
      )
    } else if (
      spec.equipmentIds.exists(_.value.trim.isEmpty) ||
      spec.equipmentIds.distinct.size != spec.equipmentIds.size
    ) {
      Left(CoreRejectCodes.harmless(s"${CustodyDeliveryRuntimeRejectCodes.InvalidBootstrapConfig}:equipmentId"))
    } else {
      registry.stepFor(spec.nodeId).flatMap { step =>
        if (step.areaId == spec.areaId) Right(())
        else Left(CoreRejectCodes.harmless(s"${CustodyDeliveryRuntimeRejectCodes.InvalidBootstrapConfig}:areaMismatch"))
      }
    }

  private def validatePools(
      pools: Vector[CustodyPoolBootstrapSpec],
      registeredAreaIds: Set[AreaId]
  ): Either[RejectCode, Unit] = {
    val areaNames = registeredAreaIds.map(_.value.trim)
    if (pools.map(_.poolId).distinct.size != pools.size) {
      Left(CoreRejectCodes.harmless(s"${CustodyDeliveryRuntimeRejectCodes.InvalidBootstrapConfig}:duplicatePool"))
    } else if (pools.exists(p => areaNames.contains(p.poolId.value.trim))) {
      Left(
        CoreRejectCodes.harmless(s"${CustodyDeliveryRuntimeRejectCodes.InvalidBootstrapConfig}:poolAreaIdCollision")
      )
    } else {
      pools.foldLeft[Either[RejectCode, Unit]](Right(())) { (acc, spec) =>
        acc.flatMap(_ => validateSinglePool(spec, registeredAreaIds))
      }
    }
  }

  private def validateSinglePool(
      spec: CustodyPoolBootstrapSpec,
      registeredAreaIds: Set[AreaId]
  ): Either[RejectCode, Unit] =
    for {
      _ <- validatePoolCoreShape(spec)
      _ <- validatePoolAreaBinding(spec, registeredAreaIds)
      _ <- validatePoolPartitions(spec)
    } yield ()

  private def validatePoolCoreShape(spec: CustodyPoolBootstrapSpec): Either[RejectCode, Unit] =
    if (
      spec.poolId.value.trim.isEmpty ||
      spec.slotIds.isEmpty ||
      spec.partitionCaps.isEmpty ||
      spec.maxBatchSlots <= 0L ||
      spec.maxTotalItems <= 0L
    ) {
      Left(
        CoreRejectCodes.harmless(
          s"${CustodyDeliveryRuntimeRejectCodes.InvalidBootstrapConfig}:pool:${spec.poolId.value}"
        )
      )
    } else if (spec.slotIds.exists(_.value.trim.isEmpty) || spec.slotIds.distinct.size != spec.slotIds.size) {
      Left(CoreRejectCodes.harmless(s"${CustodyDeliveryRuntimeRejectCodes.InvalidBootstrapConfig}:poolSlots"))
    } else {
      Right(())
    }

  private def validatePoolAreaBinding(
      spec: CustodyPoolBootstrapSpec,
      registeredAreaIds: Set[AreaId]
  ): Either[RejectCode, Unit] = {
    val valid = spec.zoneKind match {
      case CustodyZoneKind.AreaOutput | CustodyZoneKind.AreaStaging =>
        spec.boundAreaId match {
          case Some(a) => a.value.trim.nonEmpty && registeredAreaIds.contains(a)
          case None => false
        }
      case CustodyZoneKind.SharedStaging =>
        spec.boundAreaId.isEmpty
    }
    requireBootstrapCond(valid, "poolAreaBinding")
  }

  private def validatePoolPartitions(spec: CustodyPoolBootstrapSpec): Either[RejectCode, Unit] = {
    val valid = spec.partitionCaps.forall { case (partId, cap) =>
      partId.value.trim.nonEmpty &&
      cap.maxBatchSlots > 0L &&
      cap.maxTotalItems > 0L &&
      cap.maxBatchSlots <= spec.maxBatchSlots &&
      cap.maxTotalItems <= spec.maxTotalItems
    }
    requireBootstrapCond(valid, "poolPartitions")
  }

  private def validateSubmitOptionalBounds[In <: BatchInputShape[_], RawFeedback, Out](
      cmd: CustodyDeliveryCommand.SubmitEntryBatchCommand[In, RawFeedback, Out]
  ): Either[RejectCode, Unit] = {
    val prioOk = cmd.priorityTier match {
      case Some(p) => p >= 0L
      case None => true
    }
    val groupOk = cmd.groupKey match {
      case Some(g) => g.value.trim.nonEmpty
      case None => true
    }
    val deadlineOk = cmd.deadlineMillis match {
      case Some(dl) => dl >= 0L
      case None => true
    }
    for {
      _ <- requireSubmitCond(prioOk, "priorityTier")
      _ <- requireSubmitCond(groupOk, "groupKey")
      _ <- requireSubmitCond(deadlineOk, "deadlineMillis")
    } yield ()
  }

  private def validateSubmitIdentities[In <: BatchInputShape[_], RawFeedback, Out](
      cmd: CustodyDeliveryCommand.SubmitEntryBatchCommand[In, RawFeedback, Out]
  ): Either[RejectCode, Unit] = {
    val allNonBlank =
      cmd.workOrderId.value.trim.nonEmpty && cmd.originalLotId.value.trim.nonEmpty &&
        cmd.lotId.value.trim.nonEmpty && cmd.nodeId.value.trim.nonEmpty &&
        cmd.processBatchId.value.trim.nonEmpty && cmd.executionTokenId.value.trim.nonEmpty
    requireSubmitCond(allNonBlank, "identity")
  }

  private def validateSubmitManifest[In <: BatchInputShape[_], RawFeedback, Out](
      cmd: CustodyDeliveryCommand.SubmitEntryBatchCommand[In, RawFeedback, Out]
  ): Either[RejectCode, Unit] = {
    val m = cmd.input.manifest
    val ok = m.batchId == cmd.processBatchId && m.lotId == cmd.lotId &&
      m.originalLotId == cmd.originalLotId && m.itemCount >= 1L && m.totalAmountMinor >= 0L
    requireSubmitCond(ok, "manifest")
  }

  private def requireSubmitCond(cond: Boolean, field: String): Either[RejectCode, Unit] =
    if (cond) Right(())
    else Left(CoreRejectCodes.harmless(s"${CustodyDeliveryRuntimeRejectCodes.InvalidSubmitBatch}:$field"))
}

/** Area & host blueprint mounted by `CustodyDeliveryBootstrap` (1:1 with `StepRouteRegistry` area bindings). */
final case class AreaBootstrapSpec(
    areaId: AreaId,
    nodeId: NodeId,
    managerSettings: EquipmentManagerSettings,
    hostSettings: EquipmentHostSettings,
    equipmentIds: Vector[EquipmentId]
)

/** Spatial `CustodyPool` blueprint mounted and initialized by `CustodyDeliveryBootstrap`. */
final case class CustodyPoolBootstrapSpec(
    poolId: CustodyPoolId,
    zoneKind: CustodyZoneKind,
    boundAreaId: Option[AreaId],
    maxBatchSlots: Long,
    maxTotalItems: Long,
    partitionCaps: Map[CustodyPartitionId, CustodyPartitionCap],
    slotIds: Vector[CustodySlotId],
    poolSettings: CustodyPoolSettings
)

/** Deferred terminal cleanup applied strictly AFTER host departure / material acquisition succeeds. */
private[custody] final case class TerminalPruneAction(
    pruneBatchId: Option[ProcessBatchId] = None
)

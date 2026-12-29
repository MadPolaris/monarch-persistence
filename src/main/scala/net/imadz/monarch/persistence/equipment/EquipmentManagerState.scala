package net.imadz.monarch.persistence.equipment

import net.imadz.monarch.domain._
import net.imadz.monarch.persistence.custody.{BatchDispatchCandidate, BatchDispatchComparator}

/** Sealed journal event hierarchy for `EquipmentManager` (strictly 1:1 with P0 §2 rows 20-26, 64-65: 9 events). */
sealed trait EquipmentManagerEvent

object EquipmentManagerEvent {

  final case class AreaBatchRegistered(
      entry: ManagerQueuedEntry
  ) extends EquipmentManagerEvent

  final case class AreaBatchUnregistered(
      processBatchId: ProcessBatchId,
      refundedItems: Long,
      refundedBytes: Long,
      atMillis: Long
  ) extends EquipmentManagerEvent

  final case class AreaGroupingLoaded(
      equipmentAreaBatchId: EquipmentAreaBatchId,
      processBatchIds: Vector[ProcessBatchId],
      workOrderIds: Vector[WorkOrderId],
      lotIds: Vector[LotId],
      groupKey: GroupKey,
      totalItems: Long,
      totalBytes: Long,
      assignedEquipmentId: Option[EquipmentId],
      atMillis: Long
  ) extends EquipmentManagerEvent

  final case class AreaBatchPulled(
      equipmentAreaBatchId: EquipmentAreaBatchId,
      processBatchId: ProcessBatchId,
      workOrderId: WorkOrderId,
      lotId: LotId,
      itemCount: Long,
      byteSize: Long,
      assignedEquipmentId: Option[EquipmentId],
      atMillis: Long
  ) extends EquipmentManagerEvent

  final case class AreaPrepareFailedAccounted(
      equipmentAreaBatchId: EquipmentAreaBatchId,
      code: RejectCode,
      action: PrepareFailureAction,
      atMillis: Long
  ) extends EquipmentManagerEvent

  final case class AreaCapacityReleased(
      equipmentAreaBatchId: EquipmentAreaBatchId,
      releasedItems: Long,
      releasedBytes: Long,
      reconciledUnstarted: Boolean,
      atMillis: Long
  ) extends EquipmentManagerEvent

  final case class AreaGenerationSynced(
      command: UpdateAuthoritativeGeneration,
      snappedHostIds: Vector[EquipmentId],
      atMillis: Long
  ) extends EquipmentManagerEvent

  final case class AreaMaintenanceDrainStarted(
      operatorId: String,
      reason: String,
      atMillis: Long
  ) extends EquipmentManagerEvent

  final case class AreaMaintenanceResumed(
      operatorId: String,
      reason: String,
      atMillis: Long
  ) extends EquipmentManagerEvent
}

/** Pure immutable event-sourced state of `EquipmentManager`. */
final case class EquipmentManagerState(
    areaId: AreaId,
    usedItems: Long = 0L,
    usedBytes: Long = 0L,
    queued: Vector[ManagerQueuedEntry] = Vector.empty,
    inFlight: Map[EquipmentAreaBatchId, ManagerInFlightEntry] = Map.empty,
    authoritative: AuthoritativeGenerations = AuthoritativeGenerations(),
    cachedGenProofs: Map[RotationScope, UpdateAuthoritativeGeneration] = Map.empty,
    pendingFanoutHosts: Set[EquipmentId] = Set.empty,
    activeFanoutGeneration: Option[Long] = None,
    activeFanoutScope: Option[RotationScope] = None,
    batchSequence: Long = 0L,
    maintenanceMode: AreaMaintenanceMode = AreaMaintenanceMode.Normal,
    maintenanceOperatorId: Option[String] = None,
    maintenanceReason: Option[String] = None,
    maintenanceUpdatedAtMillis: Option[Long] = None
) {
  import EquipmentManagerEvent._

  def queuedItems: Long = queued.map(_.itemCount).sum

  def inFlightItems: Long = inFlight.values.map(_.itemCount).sum

  def heldVerificationCount: Int = inFlight.values.count(_.heldForVerification)

  def occupancyMode: AreaOccupancyMode =
    if (heldVerificationCount > 0) AreaOccupancyMode.HeldForVerification
    else if (inFlight.nonEmpty) AreaOccupancyMode.InFlightActive
    else if (queued.nonEmpty) AreaOccupancyMode.QueuedOnly
    else AreaOccupancyMode.Empty

  def genSyncPhase: AreaGenSyncPhase =
    if (pendingFanoutHosts.nonEmpty) AreaGenSyncPhase.FanoutInProgress
    else AreaGenSyncPhase.Idle

  def waitRatePct: Int =
    if (usedItems == 0L) 0
    else math.round(queuedItems.toDouble * 100.0 / usedItems.toDouble).toInt

  def isAlreadyRegistered(pbId: ProcessBatchId): Boolean =
    queued.exists(_.processBatchId == pbId) ||
      inFlight.values.exists(_.processBatchIds.contains(pbId))

  def nextAreaBatchId: EquipmentAreaBatchId =
    EquipmentAreaBatchId(s"eab-${areaId.value}-${batchSequence + 1L}")

  /** Deterministic dispatch ranking delegated to the single-source stateless `BatchDispatchComparator` SPI. */
  def rankedQueued(
      preferredGroupKey: Option[GroupKey],
      nowMillis: Long
  ): Either[RejectCode, Vector[ManagerQueuedEntry]] = {
    val byId = queued.map(e => e.processBatchId -> e).toMap
    val candidates = queued.map { entry =>
      BatchDispatchCandidate(
        processBatchId = entry.processBatchId,
        itemCount = entry.itemCount,
        priorityTier = entry.priorityTier,
        deadlineMillis = entry.deadlineMillis,
        contextAffinity = preferredGroupKey.contains(entry.groupKey),
        registeredAtMillis = entry.registeredAtMillis
      )
    }
    BatchDispatchComparator.sortCandidates(candidates, nowMillis).map { sorted =>
      sorted.flatMap(c => byId.get(c.processBatchId))
    }
  }

  def toView(
      capacity: Capacity,
      admissionMode: AreaAdmissionMode,
      fanoutHookActive: Boolean = false
  ): EquipmentManagerView =
    EquipmentManagerView(
      areaId = areaId,
      capacity = capacity,
      admissionMode = admissionMode,
      occupancyMode = occupancyMode,
      genSyncPhase = genSyncPhase,
      usedItems = usedItems,
      usedBytes = usedBytes,
      queuedItems = queuedItems,
      inFlightItems = inFlightItems,
      queuedCount = queued.size,
      inFlightCount = inFlight.size,
      heldVerificationCount = heldVerificationCount,
      waitRatePct = waitRatePct,
      authoritativeGenerations = authoritative,
      pendingFanoutHosts = pendingFanoutHosts,
      maintenanceMode = maintenanceMode,
      maintenanceOperatorId = maintenanceOperatorId,
      maintenanceReason = maintenanceReason,
      maintenanceUpdatedAtMillis = maintenanceUpdatedAtMillis,
      fanoutHookActive = fanoutHookActive
    )

  def applyEvent(event: EquipmentManagerEvent): EquipmentManagerState = event match {
    case e: AreaBatchRegistered         => applyRegistered(e)
    case e: AreaBatchUnregistered       => applyUnregistered(e)
    case e: AreaGroupingLoaded          => applyGroupingLoaded(e)
    case e: AreaBatchPulled             => applyBatchPulled(e)
    case e: AreaPrepareFailedAccounted  => applyPrepareFailed(e)
    case e: AreaCapacityReleased        => applyCapacityReleased(e)
    case e: AreaGenerationSynced        => applyGenerationSynced(e)
    case e: AreaMaintenanceDrainStarted => applyMaintenanceDrainStarted(e)
    case e: AreaMaintenanceResumed      => applyMaintenanceResumed(e)
  }

  private def applyRegistered(ev: AreaBatchRegistered): EquipmentManagerState =
    copy(
      usedItems = usedItems + ev.entry.itemCount,
      usedBytes = usedBytes + ev.entry.byteSize,
      queued = queued :+ ev.entry
    )

  private def applyUnregistered(ev: AreaBatchUnregistered): EquipmentManagerState =
    copy(
      usedItems = usedItems - ev.refundedItems,
      usedBytes = usedBytes - ev.refundedBytes,
      queued = queued.filterNot(_.processBatchId == ev.processBatchId)
    )

  private def applyGroupingLoaded(ev: AreaGroupingLoaded): EquipmentManagerState = {
    val pulledSet = ev.processBatchIds.toSet
    val entry = ManagerInFlightEntry(
      equipmentAreaBatchId = ev.equipmentAreaBatchId,
      processBatchIds = ev.processBatchIds,
      itemCount = ev.totalItems,
      byteSize = ev.totalBytes,
      assignedEquipmentId = ev.assignedEquipmentId
    )
    copy(
      queued = queued.filterNot(q => pulledSet.contains(q.processBatchId)),
      inFlight = inFlight.updated(ev.equipmentAreaBatchId, entry),
      batchSequence = batchSequence + 1L
    )
  }

  private def applyBatchPulled(ev: AreaBatchPulled): EquipmentManagerState = {
    val entry = ManagerInFlightEntry(
      equipmentAreaBatchId = ev.equipmentAreaBatchId,
      processBatchIds = Vector(ev.processBatchId),
      itemCount = ev.itemCount,
      byteSize = ev.byteSize,
      assignedEquipmentId = ev.assignedEquipmentId
    )
    copy(
      queued = queued.filterNot(_.processBatchId == ev.processBatchId),
      inFlight = inFlight.updated(ev.equipmentAreaBatchId, entry),
      batchSequence = batchSequence + 1L
    )
  }

  private def applyPrepareFailed(ev: AreaPrepareFailedAccounted): EquipmentManagerState =
    inFlight.get(ev.equipmentAreaBatchId) match {
      case None => this
      case Some(alloc) =>
        ev.action match {
          case PrepareFailureAction.RedispatchInArea(attempt, _) =>
            copy(inFlight = inFlight.updated(ev.equipmentAreaBatchId, alloc.copy(redispatchAttempts = attempt)))
          case PrepareFailureAction.HoldForVerification(_, _, _) =>
            val updated = alloc.copy(heldForVerification = true, heldSinceMillis = Some(ev.atMillis))
            copy(inFlight = inFlight.updated(ev.equipmentAreaBatchId, updated))
          case PrepareFailureAction.ReleaseAndReturnSameStep(_, _, _) =>
            copy(
              usedItems = usedItems - alloc.itemCount,
              usedBytes = usedBytes - alloc.byteSize,
              inFlight = inFlight.removed(ev.equipmentAreaBatchId)
            )
        }
    }

  private def applyCapacityReleased(ev: AreaCapacityReleased): EquipmentManagerState =
    inFlight.get(ev.equipmentAreaBatchId) match {
      case None => this
      case Some(alloc) =>
        copy(
          usedItems = usedItems - alloc.itemCount,
          usedBytes = usedBytes - alloc.byteSize,
          inFlight = inFlight.removed(ev.equipmentAreaBatchId)
        )
    }

  private def applyGenerationSynced(ev: AreaGenerationSynced): EquipmentManagerState = {
    val cmd      = ev.command
    val current  = authoritative.currentFor(cmd.scope)
    val nextAuth =
      if (cmd.newGeneration > current) {
        authoritative.applyUpdated(AuthoritativeGenerationUpdated(cmd.scope, cmd.newGeneration))
      } else {
        authoritative
      }
    val snapped = ev.snappedHostIds.toSet
    copy(
      authoritative = nextAuth,
      cachedGenProofs = cachedGenProofs.updated(cmd.scope, cmd),
      pendingFanoutHosts = snapped,
      activeFanoutGeneration = if (snapped.nonEmpty) Some(cmd.newGeneration) else None,
      activeFanoutScope = if (snapped.nonEmpty) Some(cmd.scope) else None
    )
  }

  private def applyMaintenanceDrainStarted(ev: AreaMaintenanceDrainStarted): EquipmentManagerState =
    copy(
      maintenanceMode = AreaMaintenanceMode.Draining,
      maintenanceOperatorId = Some(ev.operatorId),
      maintenanceReason = Some(ev.reason),
      maintenanceUpdatedAtMillis = Some(ev.atMillis)
    )

  private def applyMaintenanceResumed(ev: AreaMaintenanceResumed): EquipmentManagerState =
    copy(
      maintenanceMode = AreaMaintenanceMode.Normal,
      maintenanceOperatorId = Some(ev.operatorId),
      maintenanceReason = Some(ev.reason),
      maintenanceUpdatedAtMillis = Some(ev.atMillis)
    )
}

object EquipmentManagerState {
  def empty(areaId: AreaId): EquipmentManagerState =
    EquipmentManagerState(areaId = areaId)
}

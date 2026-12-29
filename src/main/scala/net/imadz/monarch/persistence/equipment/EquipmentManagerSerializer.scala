package net.imadz.monarch.persistence.equipment

import akka.actor.ExtendedActorSystem
import akka.serialization.SerializerWithStringManifest
import net.imadz.monarch.domain._
import net.imadz.monarch.persistence.equipment.proto._

import java.time.Instant

/** Pure protobuf serializer for `EquipmentManagerEvent` and `EquipmentManagerState` (zero Java/Jackson serialization).
  * Rejects unknown manifests, unknown schema versions, empty oneofs, and duplicate keys fail-closed.
  */
final class EquipmentManagerSerializer(system: ExtendedActorSystem) extends SerializerWithStringManifest {
  import EquipmentManagerSerializer._

  override def identifier: Int = Identifier

  override def manifest(o: AnyRef): String = o match {
    case _: EquipmentManagerEvent => EventManifest
    case _: EquipmentManagerState => StateManifest
    case other                    => throw new IllegalArgumentException(s"Unsupported equipment manager type: ${other.getClass.getName}")
  }

  override def toBinary(o: AnyRef): Array[Byte] = o match {
    case ev: EquipmentManagerEvent => eventToProto(ev).toByteArray
    case st: EquipmentManagerState => stateToProto(st).toByteArray
    case other                     => throw new IllegalArgumentException(s"Unsupported equipment manager type: ${other.getClass.getName}")
  }

  override def fromBinary(bytes: Array[Byte], manifest: String): AnyRef = manifest match {
    case EventManifest => eventFromProto(EquipmentManagerEventPO.parseFrom(bytes))
    case StateManifest => stateFromProto(EquipmentManagerStatePO.parseFrom(bytes))
    case other         => throw new IllegalArgumentException(s"Unknown equipment manager manifest: $other")
  }
}

object EquipmentManagerSerializer {
  val Identifier: Int         = 77102170
  val EventManifest: String   = "EME1"
  val StateManifest: String   = "EMS1"
  val CurrentSchemaVersion    = 1

  private val DispRetryable: Int = 1
  private val DispHarmless: Int  = 2
  private val DispDangerous: Int = 3

  private val ScopeSystem: Int    = 1
  private val ScopeWorkOrder: Int = 2
  private val ScopeLot: Int       = 3
  private val ScopeArea: Int      = 4

  private val ActionRedispatch: Int = 1
  private val ActionRelease: Int    = 2
  private val ActionHold: Int       = 3

  private val MaintNormal: Int   = 0
  private val MaintDraining: Int = 1

  def eventToProto(event: EquipmentManagerEvent): EquipmentManagerEventPO = {
    import EquipmentManagerEvent._
    import EquipmentManagerEventPO.Event
    val arm: Event = event match {
      case AreaBatchRegistered(entry) =>
        Event.BatchRegistered(AreaBatchRegisteredPO(Some(queuedToProto(entry))))
      case AreaBatchUnregistered(pbId, items, bytes, at) =>
        Event.BatchUnregistered(AreaBatchUnregisteredPO(pbId.value, items, bytes, at))
      case e: AreaGroupingLoaded =>
        Event.GroupingLoaded(
          AreaGroupingLoadedPO(
            equipmentAreaBatchId = e.equipmentAreaBatchId.value,
            processBatchIds = e.processBatchIds.map(_.value),
            workOrderIds = e.workOrderIds.map(_.value),
            lotIds = e.lotIds.map(_.value),
            groupKey = e.groupKey.value,
            totalItems = e.totalItems,
            totalBytes = e.totalBytes,
            assignedEquipmentId = e.assignedEquipmentId.map(_.value),
            atMillis = e.atMillis
          )
        )
      case e: AreaBatchPulled =>
        Event.BatchPulled(
          AreaBatchPulledPO(
            equipmentAreaBatchId = e.equipmentAreaBatchId.value,
            processBatchId = e.processBatchId.value,
            workOrderId = e.workOrderId.value,
            lotId = e.lotId.value,
            itemCount = e.itemCount,
            byteSize = e.byteSize,
            assignedEquipmentId = e.assignedEquipmentId.map(_.value),
            atMillis = e.atMillis
          )
        )
      case e: AreaPrepareFailedAccounted =>
        Event.PrepareFailedAccounted(prepareFailedToProto(e))
      case e: AreaCapacityReleased =>
        Event.CapacityReleased(
          AreaCapacityReleasedPO(
            equipmentAreaBatchId = e.equipmentAreaBatchId.value,
            releasedItems = e.releasedItems,
            releasedBytes = e.releasedBytes,
            reconciledUnstarted = e.reconciledUnstarted,
            atMillis = e.atMillis
          )
        )
      case e: AreaGenerationSynced =>
        Event.GenerationSynced(
          AreaGenerationSyncedPO(
            command = Some(genCmdToProto(e.command)),
            snappedHostIds = e.snappedHostIds.map(_.value),
            atMillis = e.atMillis
          )
        )
      case e: AreaMaintenanceDrainStarted =>
        Event.MaintenanceDrainStarted(AreaMaintenanceDrainStartedPO(e.operatorId, e.reason, e.atMillis))
      case e: AreaMaintenanceResumed =>
        Event.MaintenanceResumed(AreaMaintenanceResumedPO(e.operatorId, e.reason, e.atMillis))
    }
    EquipmentManagerEventPO(schemaVersion = CurrentSchemaVersion, event = arm)
  }

  def eventFromProto(po: EquipmentManagerEventPO): EquipmentManagerEvent = {
    import EquipmentManagerEvent._
    import EquipmentManagerEventPO.Event
    requireSchema(po.schemaVersion)
    po.event match {
      case Event.BatchRegistered(p) =>
        AreaBatchRegistered(queuedFromProto(requireOpt(p.registration, "registration")))
      case Event.BatchUnregistered(p) =>
        AreaBatchUnregistered(ProcessBatchId(p.processBatchId), p.refundedItems, p.refundedBytes, p.atMillis)
      case Event.GroupingLoaded(p) =>
        AreaGroupingLoaded(
          equipmentAreaBatchId = EquipmentAreaBatchId(p.equipmentAreaBatchId),
          processBatchIds = p.processBatchIds.map(ProcessBatchId.apply).toVector,
          workOrderIds = p.workOrderIds.map(WorkOrderId.apply).toVector,
          lotIds = p.lotIds.map(LotId.apply).toVector,
          groupKey = GroupKey(p.groupKey),
          totalItems = p.totalItems,
          totalBytes = p.totalBytes,
          assignedEquipmentId = p.assignedEquipmentId.map(EquipmentId.apply),
          atMillis = p.atMillis
        )
      case Event.BatchPulled(p) =>
        AreaBatchPulled(
          equipmentAreaBatchId = EquipmentAreaBatchId(p.equipmentAreaBatchId),
          processBatchId = ProcessBatchId(p.processBatchId),
          workOrderId = WorkOrderId(p.workOrderId),
          lotId = LotId(p.lotId),
          itemCount = p.itemCount,
          byteSize = p.byteSize,
          assignedEquipmentId = p.assignedEquipmentId.map(EquipmentId.apply),
          atMillis = p.atMillis
        )
      case Event.PrepareFailedAccounted(p) =>
        prepareFailedFromProto(p)
      case Event.CapacityReleased(p) =>
        AreaCapacityReleased(
          equipmentAreaBatchId = EquipmentAreaBatchId(p.equipmentAreaBatchId),
          releasedItems = p.releasedItems,
          releasedBytes = p.releasedBytes,
          reconciledUnstarted = p.reconciledUnstarted,
          atMillis = p.atMillis
        )
      case other =>
        decodeControlEvent(other)
    }
  }

  private def decodeControlEvent(ev: EquipmentManagerEventPO.Event): EquipmentManagerEvent = {
    import EquipmentManagerEvent._
    import EquipmentManagerEventPO.Event
    ev match {
      case Event.GenerationSynced(p) =>
        AreaGenerationSynced(
          command = genCmdFromProto(requireOpt(p.command, "command")),
          snappedHostIds = p.snappedHostIds.map(EquipmentId.apply).toVector,
          atMillis = p.atMillis
        )
      case Event.MaintenanceDrainStarted(p) =>
        AreaMaintenanceDrainStarted(p.operatorId, p.reason, p.atMillis)
      case Event.MaintenanceResumed(p) =>
        AreaMaintenanceResumed(p.operatorId, p.reason, p.atMillis)
      case _ =>
        throw new IllegalArgumentException("equipment manager event with empty oneof")
    }
  }

  def stateToProto(state: EquipmentManagerState): EquipmentManagerStatePO =
    EquipmentManagerStatePO(
      schemaVersion = CurrentSchemaVersion,
      areaId = state.areaId.value,
      usedItems = state.usedItems,
      usedBytes = state.usedBytes,
      queued = state.queued.map(queuedToProto),
      inFlight = state.inFlight.values.toVector.sortBy(_.equipmentAreaBatchId.value).map(inFlightToProto),
      systemGen = state.authoritative.system,
      workOrderGens = state.authoritative.workOrders.map { case (k, v) => k.value -> v },
      lotGens = state.authoritative.lots.map { case (k, v) => k.value -> v },
      areaGens = state.authoritative.areas.map { case (k, v) => k.value -> v },
      cachedGenProofs = state.cachedGenProofs.values.toVector.sortBy(_.newGeneration).map(genCmdToProto),
      pendingFanoutHosts = state.pendingFanoutHosts.map(_.value).toVector.sorted,
      activeFanoutGeneration = state.activeFanoutGeneration,
      activeFanoutScope = state.activeFanoutScope.map(scopeToProto),
      batchSequence = state.batchSequence,
      maintenanceMode = state.maintenanceMode match {
        case AreaMaintenanceMode.Normal   => MaintNormal
        case AreaMaintenanceMode.Draining => MaintDraining
      },
      maintenanceOperatorId = state.maintenanceOperatorId,
      maintenanceReason = state.maintenanceReason,
      maintenanceUpdatedAtMillis = state.maintenanceUpdatedAtMillis
    )

  def stateFromProto(po: EquipmentManagerStatePO): EquipmentManagerState = {
    requireSchema(po.schemaVersion)
    val queued   = decodeUniqueQueued(po.queued)
    val inFlight = decodeUniqueInFlight(po.inFlight)
    validateNoQueuedInFlightOverlap(queued, inFlight)
    val auth = AuthoritativeGenerations(
      system = po.systemGen,
      workOrders = po.workOrderGens.map { case (k, v) => WorkOrderId(k) -> v },
      lots = po.lotGens.map { case (k, v) => LotId(k) -> v },
      areas = po.areaGens.map { case (k, v) => AreaId(k) -> v }
    )
    val proofs = po.cachedGenProofs.map(genCmdFromProto).map(c => c.scope -> c).toMap
    EquipmentManagerState(
      areaId = AreaId(po.areaId),
      usedItems = po.usedItems,
      usedBytes = po.usedBytes,
      queued = queued,
      inFlight = inFlight,
      authoritative = auth,
      cachedGenProofs = proofs,
      pendingFanoutHosts = po.pendingFanoutHosts.map(EquipmentId.apply).toSet,
      activeFanoutGeneration = po.activeFanoutGeneration,
      activeFanoutScope = po.activeFanoutScope.map(scopeFromProto),
      batchSequence = po.batchSequence,
      maintenanceMode = po.maintenanceMode match {
        case MaintNormal   => AreaMaintenanceMode.Normal
        case MaintDraining => AreaMaintenanceMode.Draining
        case other         => throw new IllegalArgumentException(s"Unknown equipment manager maintenance_mode: $other")
      },
      maintenanceOperatorId = po.maintenanceOperatorId,
      maintenanceReason = po.maintenanceReason,
      maintenanceUpdatedAtMillis = po.maintenanceUpdatedAtMillis
    )
  }

  private def decodeUniqueQueued(
      raw: Seq[ManagerQueuedRegistrationPO]
  ): Vector[ManagerQueuedEntry] = {
    val entries   = raw.map(queuedFromProto).toVector
    val uniqueIds = entries.map(_.processBatchId).toSet
    if (uniqueIds.size != entries.size) {
      throw new IllegalArgumentException("duplicate process_batch_id in manager snapshot queued")
    }
    entries
  }

  private def decodeUniqueInFlight(
      raw: Seq[ManagerInFlightAllocationPO]
  ): Map[EquipmentAreaBatchId, ManagerInFlightEntry] = {
    val entries = raw.map(inFlightFromProto)
    val asMap   = entries.map(e => e.equipmentAreaBatchId -> e).toMap
    if (asMap.size != entries.size) {
      throw new IllegalArgumentException("duplicate equipment_area_batch_id in manager snapshot")
    }
    asMap
  }

  private def validateNoQueuedInFlightOverlap(
      queued: Vector[ManagerQueuedEntry],
      inFlight: Map[EquipmentAreaBatchId, ManagerInFlightEntry]
  ): Unit = {
    val queuedIds   = queued.map(_.processBatchId).toSet
    val inFlightIds = inFlight.values.flatMap(_.processBatchIds).toSet
    val overlap     = queuedIds.intersect(inFlightIds)
    if (overlap.nonEmpty) {
      val ids = overlap.map(_.value).toVector.sorted.mkString(",")
      throw new IllegalArgumentException(s"duplicate process_batch_id across queued and in_flight in manager snapshot: $ids")
    }
  }

  private def prepareFailedToProto(e: EquipmentManagerEvent.AreaPrepareFailedAccounted): AreaPrepareFailedAccountedPO = {
    val (kind, attempt, remaining, relItems, relBytes, pbIds) = e.action match {
      case PrepareFailureAction.RedispatchInArea(a, rem) =>
        (ActionRedispatch, a, rem, 0L, 0L, Vector.empty[String])
      case PrepareFailureAction.ReleaseAndReturnSameStep(i, b, pbs) =>
        (ActionRelease, 0, 0, i, b, pbs.map(_.value))
      case PrepareFailureAction.HoldForVerification(_, heldI, heldB) =>
        (ActionHold, 0, 0, heldI, heldB, Vector.empty[String])
    }
    AreaPrepareFailedAccountedPO(
      equipmentAreaBatchId = e.equipmentAreaBatchId.value,
      code = Some(rejectToProto(e.code)),
      actionKind = kind,
      redispatchAttempt = attempt,
      releasedItems = relItems,
      releasedBytes = relBytes,
      atMillis = e.atMillis,
      remainingAttempts = remaining,
      processBatchIds = pbIds
    )
  }

  private def prepareFailedFromProto(p: AreaPrepareFailedAccountedPO): EquipmentManagerEvent.AreaPrepareFailedAccounted = {
    val eabId = EquipmentAreaBatchId(p.equipmentAreaBatchId)
    val action: PrepareFailureAction = p.actionKind match {
      case ActionRedispatch =>
        PrepareFailureAction.RedispatchInArea(p.redispatchAttempt, p.remainingAttempts)
      case ActionRelease =>
        PrepareFailureAction.ReleaseAndReturnSameStep(
          p.releasedItems,
          p.releasedBytes,
          p.processBatchIds.map(ProcessBatchId.apply).toVector
        )
      case ActionHold =>
        PrepareFailureAction.HoldForVerification(eabId, p.releasedItems, p.releasedBytes)
      case other =>
        throw new IllegalArgumentException(s"Unknown prepare failure action_kind: $other")
    }
    EquipmentManagerEvent.AreaPrepareFailedAccounted(
      equipmentAreaBatchId = eabId,
      code = rejectFromProto(requireOpt(p.code, "code")),
      action = action,
      atMillis = p.atMillis
    )
  }

  private def queuedToProto(q: ManagerQueuedEntry): ManagerQueuedRegistrationPO =
    ManagerQueuedRegistrationPO(
      processBatchId = q.processBatchId.value,
      workOrderId = q.workOrderId.value,
      lotId = q.lotId.value,
      originalLotId = q.originalLotId.value,
      itemCount = q.itemCount,
      amountMinor = q.amountMinor,
      byteSize = q.byteSize,
      groupKey = q.groupKey.value,
      registeredAtMillis = q.registeredAtMillis,
      priorityTier = q.priorityTier,
      deadlineMillis = q.deadlineMillis
    )

  private def validateQueuedProto(p: ManagerQueuedRegistrationPO): Unit = {
    if (p.processBatchId.trim.isEmpty) {
      throw new IllegalArgumentException("process_batch_id must be non-blank")
    }
    if (p.itemCount <= 0L) {
      throw new IllegalArgumentException(s"item_count must be > 0, got: ${p.itemCount}")
    }
    if (p.byteSize <= 0L) {
      throw new IllegalArgumentException(s"byte_size must be > 0, got: ${p.byteSize}")
    }
    if (p.registeredAtMillis < 0L) {
      throw new IllegalArgumentException(s"registered_at_millis must be >= 0, got: ${p.registeredAtMillis}")
    }
    if (p.priorityTier < 0L) {
      throw new IllegalArgumentException(s"priority_tier must be >= 0, got: ${p.priorityTier}")
    }
    p.deadlineMillis.foreach { d =>
      if (d < 0L) throw new IllegalArgumentException(s"deadline_millis must be >= 0, got: $d")
    }
  }

  private def queuedFromProto(p: ManagerQueuedRegistrationPO): ManagerQueuedEntry = {
    validateQueuedProto(p)
    ManagerQueuedEntry(
      processBatchId = ProcessBatchId(p.processBatchId),
      workOrderId = WorkOrderId(p.workOrderId),
      lotId = LotId(p.lotId),
      originalLotId = OriginalLotId(p.originalLotId),
      itemCount = p.itemCount,
      amountMinor = p.amountMinor,
      byteSize = p.byteSize,
      groupKey = GroupKey(p.groupKey),
      registeredAtMillis = p.registeredAtMillis,
      priorityTier = p.priorityTier,
      deadlineMillis = p.deadlineMillis
    )
  }

  private def inFlightToProto(f: ManagerInFlightEntry): ManagerInFlightAllocationPO =
    ManagerInFlightAllocationPO(
      equipmentAreaBatchId = f.equipmentAreaBatchId.value,
      processBatchIds = f.processBatchIds.map(_.value),
      itemCount = f.itemCount,
      byteSize = f.byteSize,
      redispatchAttempts = f.redispatchAttempts,
      heldForVerification = f.heldForVerification,
      heldSinceMillis = f.heldSinceMillis,
      assignedEquipmentId = f.assignedEquipmentId.map(_.value)
    )

  private def inFlightFromProto(p: ManagerInFlightAllocationPO): ManagerInFlightEntry =
    ManagerInFlightEntry(
      equipmentAreaBatchId = EquipmentAreaBatchId(p.equipmentAreaBatchId),
      processBatchIds = p.processBatchIds.map(ProcessBatchId.apply).toVector,
      itemCount = p.itemCount,
      byteSize = p.byteSize,
      redispatchAttempts = p.redispatchAttempts,
      heldForVerification = p.heldForVerification,
      heldSinceMillis = p.heldSinceMillis,
      assignedEquipmentId = p.assignedEquipmentId.map(EquipmentId.apply)
    )

  private def genCmdToProto(cmd: UpdateAuthoritativeGeneration): ManagerGenUpdateCommandPO =
    ManagerGenUpdateCommandPO(
      scope = Some(scopeToProto(cmd.scope)),
      newGeneration = cmd.newGeneration,
      proof = Some(
        ManagerIssuerProofPO(
          issuerId = cmd.proof.issuerId,
          keyId = cmd.proof.keyId,
          algorithm = cmd.proof.algorithm,
          signatureBase64 = cmd.proof.signatureBase64
        )
      ),
      issuedAtMillis = cmd.issuedAt.toEpochMilli,
      proofExpiresAtMillis = cmd.proofExpiresAt.map(_.toEpochMilli)
    )

  private def genCmdFromProto(p: ManagerGenUpdateCommandPO): UpdateAuthoritativeGeneration = {
    val proofPo = requireOpt(p.proof, "proof")
    UpdateAuthoritativeGeneration(
      scope = scopeFromProto(requireOpt(p.scope, "scope")),
      newGeneration = p.newGeneration,
      proof = IssuerProof(proofPo.issuerId, proofPo.keyId, proofPo.algorithm, proofPo.signatureBase64),
      issuedAt = Instant.ofEpochMilli(p.issuedAtMillis),
      proofExpiresAt = p.proofExpiresAtMillis.map(Instant.ofEpochMilli)
    )
  }

  private def scopeToProto(scope: RotationScope): ManagerRotationScopePO = scope match {
    case RotationScope.SystemScope          => ManagerRotationScopePO(kind = ScopeSystem)
    case RotationScope.WorkOrderScope(wo)   => ManagerRotationScopePO(kind = ScopeWorkOrder, workOrderId = wo.value)
    case RotationScope.LotScope(wo, lot)    => ManagerRotationScopePO(kind = ScopeLot, workOrderId = wo.value, lotId = lot.value)
    case RotationScope.AreaScope(area)      => ManagerRotationScopePO(kind = ScopeArea, areaId = area.value)
  }

  private def scopeFromProto(po: ManagerRotationScopePO): RotationScope = po.kind match {
    case ScopeSystem    => RotationScope.SystemScope
    case ScopeWorkOrder => RotationScope.WorkOrderScope(WorkOrderId(po.workOrderId))
    case ScopeLot       => RotationScope.LotScope(WorkOrderId(po.workOrderId), LotId(po.lotId))
    case ScopeArea      => RotationScope.AreaScope(AreaId(po.areaId))
    case other          => throw new IllegalArgumentException(s"Unknown rotation scope kind: $other")
  }

  private def rejectToProto(code: RejectCode): ManagerRejectCodePO = {
    val disp = code.disposition match {
      case RejectDisposition.Retryable          => DispRetryable
      case RejectDisposition.Harmless           => DispHarmless
      case RejectDisposition.DangerousKeepAlive => DispDangerous
    }
    ManagerRejectCodePO(disp, code.businessCode)
  }

  private def rejectFromProto(po: ManagerRejectCodePO): RejectCode = {
    val disp = po.disposition match {
      case DispRetryable => RejectDisposition.Retryable
      case DispHarmless  => RejectDisposition.Harmless
      case DispDangerous => RejectDisposition.DangerousKeepAlive
      case other         => throw new IllegalArgumentException(s"Unknown reject disposition: $other")
    }
    RejectCode(disp, po.businessCode)
  }

  private def requireSchema(version: Int): Unit =
    if (version != CurrentSchemaVersion) {
      throw new IllegalArgumentException(s"Unsupported equipment manager schema version: $version")
    }

  private def requireOpt[A](opt: Option[A], field: String): A =
    opt.getOrElse(throw new IllegalArgumentException(s"Missing required protobuf field: $field"))
}

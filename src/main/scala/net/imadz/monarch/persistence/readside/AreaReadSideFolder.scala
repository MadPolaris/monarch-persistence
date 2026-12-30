package net.imadz.monarch.persistence.readside

import net.imadz.monarch.domain._
import net.imadz.monarch.persistence.equipment.EquipmentManagerEvent

/** Pure typed folder consuming canonical `EquipmentManagerEvent` (Protobuf-persisted, 7 variants) directly (`R-21` /
  * `R-22`).
  */
private[readside] object AreaReadSideFolder {

  private[readside] def getActiveBatch(
      state: ReadSideProjectionState,
      areaId: AreaId,
      eabId: EquipmentAreaBatchId
  ): Option[ActiveAreaBatchWitness] =
    state.invariantWitness.activeAreaBatches.get(areaId).flatMap(_.get(eabId))

  private def putActiveBatch(
      current: Map[AreaId, Map[EquipmentAreaBatchId, ActiveAreaBatchWitness]],
      areaId: AreaId,
      eabId: EquipmentAreaBatchId,
      witness: ActiveAreaBatchWitness
  ): Map[AreaId, Map[EquipmentAreaBatchId, ActiveAreaBatchWitness]] = {
    val areaMap = current.get(areaId) match {
      case Some(m) => m
      case None => Map.empty[EquipmentAreaBatchId, ActiveAreaBatchWitness]
    }
    current.updated(areaId, areaMap.updated(eabId, witness))
  }

  private def removeActiveBatch(
      current: Map[AreaId, Map[EquipmentAreaBatchId, ActiveAreaBatchWitness]],
      areaId: AreaId,
      eabId: EquipmentAreaBatchId
  ): Map[AreaId, Map[EquipmentAreaBatchId, ActiveAreaBatchWitness]] =
    current.get(areaId) match {
      case None => current
      case Some(areaMap) =>
        val nextAreaMap = areaMap.removed(eabId)
        if (nextAreaMap.isEmpty) current.removed(areaId)
        else current.updated(areaId, nextAreaMap)
    }

  private[readside] def clearBatchVerificationHold(
      current: Map[AreaId, Map[EquipmentAreaBatchId, ActiveAreaBatchWitness]],
      areaId: AreaId,
      eabId: EquipmentAreaBatchId
  ): Map[AreaId, Map[EquipmentAreaBatchId, ActiveAreaBatchWitness]] =
    current.get(areaId).flatMap(_.get(eabId)) match {
      case Some(batch) if batch.heldForVerification =>
        putActiveBatch(current, areaId, eabId, batch.copy(heldForVerification = false))
      case _ => current
    }

  private[readside] def addDepartedBatch(
      current: Map[AreaId, Set[EquipmentAreaBatchId]],
      areaId: AreaId,
      eabId: EquipmentAreaBatchId
  ): Map[AreaId, Set[EquipmentAreaBatchId]] = {
    val existing = current.getOrElse(areaId, Set.empty)
    current.updated(areaId, existing + eabId)
  }

  private[readside] def removeDepartedBatch(
      current: Map[AreaId, Set[EquipmentAreaBatchId]],
      areaId: AreaId,
      eabId: EquipmentAreaBatchId
  ): Map[AreaId, Set[EquipmentAreaBatchId]] =
    current.get(areaId) match {
      case None => current
      case Some(eabs) =>
        val next = eabs - eabId
        if (next.isEmpty) current.removed(areaId) else current.updated(areaId, next)
    }

  def formatScope(scope: RotationScope): String = scope match {
    case RotationScope.SystemScope => ReadSideMessages.ScopeSystem
    case RotationScope.WorkOrderScope(id) => s"${ReadSideMessages.ScopeWoPrefix}${id.value}"
    case RotationScope.LotScope(_, id) => s"${ReadSideMessages.ScopeLotPrefix}${id.value}"
    case RotationScope.AreaScope(id) => s"${ReadSideMessages.ScopeAreaPrefix}${id.value}"
  }

  def recordPbLotIdWitness(
      w: InvariantWitnessState,
      pbId: ProcessBatchId,
      lotIdRaw: String,
      extraBreach: Boolean
  ): InvariantWitnessState = {
    val hasLot = lotIdRaw.trim.nonEmpty
    val lotMismatch = pbId.value.nonEmpty && (w.pbLotIdMap.get(pbId.value) match {
      case Some(existing) => existing != lotIdRaw
      case None => false
    })
    val nextMap =
      if (hasLot && pbId.value.nonEmpty && !w.pbLotIdMap.contains(pbId.value))
        w.pbLotIdMap.updated(pbId.value, lotIdRaw)
      else w.pbLotIdMap
    w.copy(
      pbLotIdMap = nextMap,
      pbSumOrLotIdBroken = w.pbSumOrLotIdBroken || lotMismatch || extraBreach
    )
  }

  def validate(
      state: ReadSideProjectionState,
      envelope: ProjectionEnvelope,
      areaId: AreaId,
      event: EquipmentManagerEvent
  ): Either[RejectCode, Unit] =
    AreaReadSideValidator.validate(state, envelope, areaId, event)

  def fold(
      state: ReadSideProjectionState,
      env: ProjectionEnvelope,
      areaId: AreaId,
      event: EquipmentManagerEvent
  ): ReadSideProjectionState = event match {
    case ev: EquipmentManagerEvent.AreaBatchRegistered => foldRegistered(state, env, areaId, ev)
    case ev: EquipmentManagerEvent.AreaBatchUnregistered => foldUnregistered(state, env, areaId, ev)
    case ev: EquipmentManagerEvent.AreaGroupingLoaded => foldGroupingLoaded(state, env, areaId, ev)
    case ev: EquipmentManagerEvent.AreaBatchPulled => foldBatchPulled(state, env, areaId, ev)
    case ev: EquipmentManagerEvent.AreaPrepareFailedAccounted => foldPrepareFailed(state, env, areaId, ev)
    case ev: EquipmentManagerEvent.AreaCapacityReleased => foldCapacityReleased(state, env, areaId, ev)
    case ev: EquipmentManagerEvent.AreaGenerationSynced => foldGenerationSynced(state, areaId, ev)
    case ev: EquipmentManagerEvent.AreaMaintenanceDrainStarted =>
      foldMaintenance(state, env, areaId, ReadSideConstants.MaintenanceDraining, ev.operatorId, ev.reason)
    case ev: EquipmentManagerEvent.AreaMaintenanceResumed =>
      foldMaintenance(state, env, areaId, ReadSideConstants.MaintenanceNormal, ev.operatorId, ev.reason)
  }

  private def foldMaintenance(
      state: ReadSideProjectionState,
      env: ProjectionEnvelope,
      areaId: AreaId,
      mode: String,
      operatorId: String,
      reason: String
  ): ReadSideProjectionState = {
    val area = getOrUnseededArea(state, areaId, env)
    val updated = area.copy(
      maintenanceMode = mode,
      maintenanceOperatorId = Some(operatorId),
      maintenanceReason = Some(reason),
      maintenanceUpdatedAtMillis = Some(env.occurredAtMillis),
      updatedAtMillis = env.occurredAtMillis,
      lastGlobalSeq = env.globalSeq
    )
    state.copy(areas = state.areas.updated(areaId, updated))
  }

  private def getOrUnseededArea(
      state: ReadSideProjectionState,
      areaId: AreaId,
      env: ProjectionEnvelope
  ): EquipmentAreaView =
    state.areas.get(areaId) match {
      case Some(existing) => existing
      case None =>
        // Unseeded capacity stays 0 so InvariantValidator I-3 fails closed unless explicitly configured via seedAreaCapacity.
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
          updatedAtMillis = env.occurredAtMillis,
          lastGlobalSeq = env.globalSeq
        )
    }

  private def foldRegistered(
      state: ReadSideProjectionState,
      env: ProjectionEnvelope,
      areaId: AreaId,
      ev: EquipmentManagerEvent.AreaBatchRegistered
  ): ReadSideProjectionState = {
    val e = ev.entry
    val area = getOrUnseededArea(state, areaId, env)
    val row = AreaQueuedBatchRow(
      e.processBatchId,
      e.workOrderId,
      e.lotId,
      e.itemCount,
      e.byteSize,
      originalLotId = Some(e.originalLotId),
      registeredAtMillis = e.registeredAtMillis,
      amountMinor = e.amountMinor
    )
    val nextQueued = if (e.itemCount > 0L) area.queuedBatches :+ row else area.queuedBatches
    val updated = area.copy(
      allocatedItems = area.allocatedItems + e.itemCount,
      queuedItems = area.queuedItems + e.itemCount,
      usedBytes = area.usedBytes + e.byteSize,
      queuedBatches = nextQueued,
      updatedAtMillis = env.occurredAtMillis,
      lastGlobalSeq = env.globalSeq
    )
    val witness =
      recordPbLotIdWitness(state.invariantWitness, e.processBatchId, e.lotId.value, extraBreach = e.itemCount <= 0L)
    state.copy(areas = state.areas.updated(areaId, updated), invariantWitness = witness)
  }

  private def foldUnregistered(
      state: ReadSideProjectionState,
      env: ProjectionEnvelope,
      areaId: AreaId,
      ev: EquipmentManagerEvent.AreaBatchUnregistered
  ): ReadSideProjectionState =
    state.areas.get(areaId) match {
      case None => state
      case Some(area) =>
        val updated = area.copy(
          allocatedItems = area.allocatedItems - ev.refundedItems,
          queuedItems = area.queuedItems - ev.refundedItems,
          usedBytes = area.usedBytes - ev.refundedBytes,
          queuedBatches = area.queuedBatches.filterNot(_.processBatchId == ev.processBatchId),
          updatedAtMillis = env.occurredAtMillis,
          lastGlobalSeq = env.globalSeq
        )
        state.copy(areas = state.areas.updated(areaId, updated))
    }

  private def foldGroupingLoaded(
      state: ReadSideProjectionState,
      env: ProjectionEnvelope,
      areaId: AreaId,
      ev: EquipmentManagerEvent.AreaGroupingLoaded
  ): ReadSideProjectionState = {
    val area = getOrUnseededArea(state, areaId, env)
    val pbSet = ev.processBatchIds.toSet
    val identityBroken = hasGroupingIdentityBreach(area, state.invariantWitness, ev)
    val updatedArea = area.copy(
      queuedItems = area.queuedItems - ev.totalItems,
      inFlightItems = area.inFlightItems + ev.totalItems,
      queuedBatches = area.queuedBatches.filterNot(q => pbSet.contains(q.processBatchId)),
      updatedAtMillis = env.occurredAtMillis,
      lastGlobalSeq = env.globalSeq
    )
    val (woId, origLotId) = resolveGroupingOrigin(state, area, pbSet, env, ev)
    val edge = SplitMergeEdge(
      edgeId = s"${ReadSideMessages.EdgeIdPrefix}${env.globalSeq}",
      workOrderId = woId,
      originalLotId = origLotId,
      edgeKind = SplitMergeEdgeKind.GroupingLoad,
      fromIds = ev.processBatchIds.map(_.value),
      toIds = Vector(ev.equipmentAreaBatchId.value),
      forkId = None,
      nodeId = None,
      areaId = Some(areaId),
      itemCount = ev.totalItems,
      amountMinor = 0L,
      countsTowardConservation = false,
      occurredAtMillis = env.occurredAtMillis,
      globalSeq = env.globalSeq
    )
    val matchedQueued = area.queuedBatches.filter(q => pbSet.contains(q.processBatchId))
    val matchedMembers =
      matchedQueued.map(q =>
        ActiveAreaBatchMember(q.processBatchId, q.itemCount, q.amountMinor, Some(q.workOrderId), Some(q.lotId))
      )
    val matchedAmountOpt = SpatialConservationHelper.safeSumLongs(matchedQueued.map(_.amountMinor))
    val amountOverflow = matchedAmountOpt.isEmpty
    val nextActive = putActiveBatch(
      state.invariantWitness.activeAreaBatches,
      areaId,
      ev.equipmentAreaBatchId,
      ActiveAreaBatchWitness(
        ev.totalItems,
        ev.totalBytes,
        heldForVerification = false,
        ev.processBatchIds,
        matchedAmountOpt.getOrElse(0L),
        matchedMembers
      )
    )
    state.copy(
      areas = state.areas.updated(areaId, updatedArea),
      splitMergeEdges = state.splitMergeEdges :+ edge,
      groupingLoadCount = state.groupingLoadCount + 1L,
      invariantWitness = state.invariantWitness.copy(
        pbSumOrLotIdBroken = state.invariantWitness.pbSumOrLotIdBroken || identityBroken || amountOverflow,
        activeAreaBatches = nextActive,
        departedAreaBatches =
          removeDepartedBatch(state.invariantWitness.departedAreaBatches, areaId, ev.equipmentAreaBatchId)
      )
    )
  }

  private def hasGroupingIdentityBreach(
      area: EquipmentAreaView,
      witness: InvariantWitnessState,
      ev: EquipmentManagerEvent.AreaGroupingLoaded
  ): Boolean = {
    val queuedLotByPb = area.queuedBatches.map(q => q.processBatchId.value -> q.lotId.value).toMap
    val queuedWoByPb = area.queuedBatches.map(q => q.processBatchId.value -> q.workOrderId.value).toMap
    val lotIdMutated = ev.processBatchIds.isEmpty || ev.lotIds.size != ev.processBatchIds.size ||
      ev.processBatchIds.zip(ev.lotIds).exists { case (pb, lid) =>
        isGroupingLotIdMismatch(pb.value, lid.value, queuedLotByPb, witness.pbLotIdMap)
      }
    val expectedQueuedWos = ev.processBatchIds.flatMap(pb => queuedWoByPb.get(pb.value)).filter(_.trim.nonEmpty)
    val incomingWos = ev.workOrderIds.map(_.value)
    val woIdMutated =
      expectedQueuedWos.size != ev.processBatchIds.size ||
        incomingWos.isEmpty ||
        incomingWos.exists(_.trim.isEmpty) ||
        incomingWos.distinct.size != incomingWos.size ||
        incomingWos.toSet != expectedQueuedWos.toSet
    lotIdMutated || woIdMutated
  }

  private def resolveGroupingOrigin(
      state: ReadSideProjectionState,
      area: EquipmentAreaView,
      pbSet: Set[ProcessBatchId],
      env: ProjectionEnvelope,
      ev: EquipmentManagerEvent.AreaGroupingLoaded
  ): (WorkOrderId, OriginalLotId) = {
    val woId = ev.workOrderIds.headOption.getOrElse(WorkOrderId(env.correlationId))
    val matchedQueued = area.queuedBatches.filter(q => pbSet.contains(q.processBatchId))
    val origLotId = matchedQueued
      .flatMap(_.originalLotId)
      .headOption
      .orElse(ev.lotIds.headOption.flatMap(l => state.lots.values.find(_.lotId == l).map(_.originalLotId)))
      .getOrElse(ev.lotIds.headOption.fold(OriginalLotId(env.correlationId))(l => OriginalLotId(l.value)))
    (woId, origLotId)
  }

  private def isGroupingLotIdMismatch(
      pb: String,
      lid: String,
      queuedLotByPb: Map[String, String],
      witnessPbLotMap: Map[String, String]
  ): Boolean = {
    val queuedMismatch = queuedLotByPb.get(pb) match {
      case Some(qLot) => qLot.trim.isEmpty || qLot != lid
      case None => true
    }
    val witnessMismatch = witnessPbLotMap.get(pb) match {
      case Some(wLot) => wLot != lid
      case None => false
    }
    lid.trim.isEmpty || queuedMismatch || witnessMismatch
  }

  private def foldBatchPulled(
      state: ReadSideProjectionState,
      env: ProjectionEnvelope,
      areaId: AreaId,
      ev: EquipmentManagerEvent.AreaBatchPulled
  ): ReadSideProjectionState =
    state.areas.get(areaId) match {
      case None => state
      case Some(area) =>
        val queuedRowOpt = area.queuedBatches.find(_.processBatchId == ev.processBatchId)
        val queuedDiff = queuedRowOpt match {
          case Some(q) =>
            (q.lotId.value.nonEmpty && q.lotId != ev.lotId) ||
            (q.workOrderId.value.nonEmpty && q.workOrderId != ev.workOrderId)
          case None => false
        }
        val updatedWitness = recordPbLotIdWitness(
          state.invariantWitness,
          ev.processBatchId,
          ev.lotId.value,
          extraBreach = ev.lotId.value.trim.isEmpty || ev.workOrderId.value.trim.isEmpty || queuedDiff
        )
        val updated = area.copy(
          queuedItems = area.queuedItems - ev.itemCount,
          inFlightItems = area.inFlightItems + ev.itemCount,
          queuedBatches = area.queuedBatches.filterNot(_.processBatchId == ev.processBatchId),
          updatedAtMillis = env.occurredAtMillis,
          lastGlobalSeq = env.globalSeq
        )
        val pulledAmountMinor = queuedRowOpt.map(_.amountMinor).getOrElse(0L)
        val pulledMembers =
          Vector(
            ActiveAreaBatchMember(
              ev.processBatchId,
              ev.itemCount,
              pulledAmountMinor,
              Some(ev.workOrderId),
              Some(ev.lotId)
            )
          )
        val nextActive = putActiveBatch(
          updatedWitness.activeAreaBatches,
          areaId,
          ev.equipmentAreaBatchId,
          ActiveAreaBatchWitness(
            ev.itemCount,
            ev.byteSize,
            heldForVerification = false,
            Vector(ev.processBatchId),
            pulledAmountMinor,
            pulledMembers
          )
        )
        state.copy(
          areas = state.areas.updated(areaId, updated),
          invariantWitness = updatedWitness.copy(
            activeAreaBatches = nextActive,
            departedAreaBatches =
              removeDepartedBatch(updatedWitness.departedAreaBatches, areaId, ev.equipmentAreaBatchId)
          )
        )
    }

  private def foldPrepareFailed(
      state: ReadSideProjectionState,
      env: ProjectionEnvelope,
      areaId: AreaId,
      ev: EquipmentManagerEvent.AreaPrepareFailedAccounted
  ): ReadSideProjectionState =
    state.areas.get(areaId) match {
      case None => state
      case Some(area) =>
        ev.action match {
          case PrepareFailureAction.ReleaseAndReturnSameStep(relItems, relBytes, _) =>
            val updated = area.copy(
              allocatedItems = area.allocatedItems - relItems,
              inFlightItems = area.inFlightItems - relItems,
              usedBytes = area.usedBytes - relBytes,
              updatedAtMillis = env.occurredAtMillis,
              lastGlobalSeq = env.globalSeq
            )
            state.copy(
              areas = state.areas.updated(areaId, updated),
              invariantWitness = state.invariantWitness.copy(
                activeAreaBatches =
                  removeActiveBatch(state.invariantWitness.activeAreaBatches, areaId, ev.equipmentAreaBatchId),
                departedAreaBatches =
                  removeDepartedBatch(state.invariantWitness.departedAreaBatches, areaId, ev.equipmentAreaBatchId)
              )
            )
          case PrepareFailureAction.HoldForVerification(_, _, _) =>
            val nextActive = getActiveBatch(state, areaId, ev.equipmentAreaBatchId) match {
              case Some(b) =>
                putActiveBatch(
                  state.invariantWitness.activeAreaBatches,
                  areaId,
                  ev.equipmentAreaBatchId,
                  b.copy(heldForVerification = true)
                )
              case None => state.invariantWitness.activeAreaBatches
            }
            state.copy(
              areas = state.areas
                .updated(areaId, area.copy(updatedAtMillis = env.occurredAtMillis, lastGlobalSeq = env.globalSeq)),
              invariantWitness = state.invariantWitness.copy(activeAreaBatches = nextActive)
            )
          case PrepareFailureAction.RedispatchInArea(_, _) =>
            state.copy(areas =
              state.areas
                .updated(areaId, area.copy(updatedAtMillis = env.occurredAtMillis, lastGlobalSeq = env.globalSeq))
            )
        }
    }

  private def foldCapacityReleased(
      state: ReadSideProjectionState,
      env: ProjectionEnvelope,
      areaId: AreaId,
      ev: EquipmentManagerEvent.AreaCapacityReleased
  ): ReadSideProjectionState =
    state.areas.get(areaId) match {
      case None => state
      case Some(area) =>
        val prematureRelease =
          isUnitHoldingBatch(area, ev.equipmentAreaBatchId) ||
            isHeldBypassed(state, areaId, ev.equipmentAreaBatchId, ev.reconciledUnstarted)
        val updated = area.copy(
          allocatedItems = area.allocatedItems - ev.releasedItems,
          inFlightItems = area.inFlightItems - ev.releasedItems,
          usedBytes = area.usedBytes - ev.releasedBytes,
          updatedAtMillis = env.occurredAtMillis,
          lastGlobalSeq = env.globalSeq
        )
        state.copy(
          areas = state.areas.updated(areaId, updated),
          invariantWitness = state.invariantWitness.copy(
            feedbackAckReleasedCapacity = state.invariantWitness.feedbackAckReleasedCapacity || prematureRelease,
            activeAreaBatches =
              removeActiveBatch(state.invariantWitness.activeAreaBatches, areaId, ev.equipmentAreaBatchId),
            departedAreaBatches =
              removeDepartedBatch(state.invariantWitness.departedAreaBatches, areaId, ev.equipmentAreaBatchId)
          )
        )
    }

  private def isUnitHoldingBatch(area: EquipmentAreaView, eabId: EquipmentAreaBatchId): Boolean =
    area.units.exists { u =>
      u.occupancyPhase != ReadSideConstants.OccAvailable && u.activeAreaBatchId.contains(eabId)
    }

  private def isHeldBypassed(
      state: ReadSideProjectionState,
      areaId: AreaId,
      eabId: EquipmentAreaBatchId,
      reconciledUnstarted: Boolean
  ): Boolean =
    getActiveBatch(state, areaId, eabId) match {
      case Some(batch) => batch.heldForVerification && !reconciledUnstarted
      case None => false
    }

  private def foldGenerationSynced(
      state: ReadSideProjectionState,
      areaId: AreaId,
      ev: EquipmentManagerEvent.AreaGenerationSynced
  ): ReadSideProjectionState = {
    val scopeKey = formatScope(ev.command.scope)
    val areaScopes = state.invariantWitness.areaSyncedGenByScope.get(areaId) match {
      case Some(m) => m
      case None => Map.empty[String, Long]
    }
    val prev = areaScopes.get(scopeKey) match {
      case Some(v) => v
      case None => 0L
    }
    val regressed = ev.command.newGeneration < prev
    val nextScopes = areaScopes.updated(scopeKey, math.max(prev, ev.command.newGeneration))
    state.copy(
      invariantWitness = state.invariantWitness.copy(
        authGenIsolationBroken = state.invariantWitness.authGenIsolationBroken || regressed,
        areaSyncedGenByScope = state.invariantWitness.areaSyncedGenByScope.updated(areaId, nextScopes)
      )
    )
  }
}

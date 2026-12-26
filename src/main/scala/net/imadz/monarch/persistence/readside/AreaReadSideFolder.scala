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
    if (areaId.value != envelope.aggregateId) {
      Left(CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionInvalidEnvelopeIdentity))
    } else if (!targetExists(state, areaId, event)) {
      Left(CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionTargetEntryNotFound))
    } else if (!storedFlagsConsistent(state, areaId, event)) {
      Left(CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionStoredFlagConflict))
    } else if (!validateNoDuplicate(state, areaId, event)) {
      Left(CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionDuplicateEntry))
    } else {
      validateQuantities(event)
    }

  private def targetExists(
      state: ReadSideProjectionState,
      areaId: AreaId,
      event: EquipmentManagerEvent
  ): Boolean = event match {
    case _: EquipmentManagerEvent.AreaBatchRegistered | _: EquipmentManagerEvent.AreaGenerationSynced =>
      true
    case other =>
      state.areas.get(areaId) match {
        case None => false
        case Some(area) => subEntryExists(state, area, other)
      }
  }

  private def subEntryExists(
      state: ReadSideProjectionState,
      area: EquipmentAreaView,
      event: EquipmentManagerEvent
  ): Boolean = event match {
    case ev: EquipmentManagerEvent.AreaBatchUnregistered =>
      area.queuedBatches.exists(_.processBatchId == ev.processBatchId)
    case ev: EquipmentManagerEvent.AreaBatchPulled =>
      area.queuedBatches.exists(_.processBatchId == ev.processBatchId)
    case ev: EquipmentManagerEvent.AreaGroupingLoaded =>
      ev.processBatchIds.nonEmpty &&
      ev.processBatchIds.distinct.size == ev.processBatchIds.size &&
      ev.processBatchIds.forall(pb => area.queuedBatches.exists(_.processBatchId == pb))
    case ev: EquipmentManagerEvent.AreaPrepareFailedAccounted =>
      getActiveBatch(state, area.areaId, ev.equipmentAreaBatchId).isDefined
    case ev: EquipmentManagerEvent.AreaCapacityReleased =>
      getActiveBatch(state, area.areaId, ev.equipmentAreaBatchId).isDefined
    case _: EquipmentManagerEvent.AreaBatchRegistered | _: EquipmentManagerEvent.AreaGenerationSynced =>
      true
  }

  private def storedFlagsConsistent(
      state: ReadSideProjectionState,
      areaId: AreaId,
      event: EquipmentManagerEvent
  ): Boolean = event match {
    case ev: EquipmentManagerEvent.AreaBatchUnregistered =>
      if (ev.refundedItems < 0L || ev.refundedBytes < 0L) true
      else matchQueuedBatch(state, areaId, ev.processBatchId, ev.refundedItems, ev.refundedBytes)
    case ev: EquipmentManagerEvent.AreaBatchPulled =>
      if (ev.itemCount < 0L || ev.byteSize < 0L) true
      else matchQueuedBatch(state, areaId, ev.processBatchId, ev.itemCount, ev.byteSize)
    case ev: EquipmentManagerEvent.AreaPrepareFailedAccounted =>
      checkPrepareFailedConsistency(state, areaId, ev)
    case ev: EquipmentManagerEvent.AreaCapacityReleased =>
      if (ev.releasedItems < 0L || ev.releasedBytes < 0L) true
      else checkActiveAreaBatch(state, areaId, ev.equipmentAreaBatchId, ev.releasedItems, ev.releasedBytes)
    case _: EquipmentManagerEvent.AreaBatchRegistered | _: EquipmentManagerEvent.AreaGroupingLoaded |
        _: EquipmentManagerEvent.AreaGenerationSynced =>
      true
  }

  private def matchQueuedBatch(
      state: ReadSideProjectionState,
      areaId: AreaId,
      pbId: ProcessBatchId,
      items: Long,
      bytes: Long
  ): Boolean =
    state.areas.get(areaId).flatMap(_.queuedBatches.find(_.processBatchId == pbId)) match {
      case None => false
      case Some(row) => row.itemCount == items && row.byteSize == bytes
    }

  private def checkPrepareFailedConsistency(
      state: ReadSideProjectionState,
      areaId: AreaId,
      ev: EquipmentManagerEvent.AreaPrepareFailedAccounted
  ): Boolean =
    getActiveBatch(state, areaId, ev.equipmentAreaBatchId) match {
      case None => false
      case Some(batch) =>
        ev.action match {
          case PrepareFailureAction.ReleaseAndReturnSameStep(relItems, relBytes, _) =>
            if (relItems < 0L || relBytes < 0L) true
            else !batch.heldForVerification && relItems == batch.itemCount && relBytes == batch.byteSize
          case PrepareFailureAction.HoldForVerification(_, heldItems, heldBytes) =>
            if (heldItems < 0L || heldBytes < 0L) true
            else !batch.heldForVerification && heldItems == batch.itemCount && heldBytes == batch.byteSize
          case PrepareFailureAction.RedispatchInArea(_, _) =>
            !batch.heldForVerification
        }
    }

  private def checkActiveAreaBatch(
      state: ReadSideProjectionState,
      areaId: AreaId,
      eabId: EquipmentAreaBatchId,
      items: Long,
      bytes: Long
  ): Boolean =
    getActiveBatch(state, areaId, eabId) match {
      case None => false
      case Some(batch) => batch.itemCount == items && batch.byteSize == bytes
    }

  private def isProcessBatchInFlight(state: ReadSideProjectionState, areaId: AreaId, pbId: ProcessBatchId): Boolean =
    state.invariantWitness.activeAreaBatches.get(areaId) match {
      case None => false
      case Some(batches) => batches.values.exists(_.processBatchIds.contains(pbId))
    }

  private def validateNoDuplicate(
      state: ReadSideProjectionState,
      areaId: AreaId,
      event: EquipmentManagerEvent
  ): Boolean = event match {
    case ev: EquipmentManagerEvent.AreaBatchRegistered =>
      val pbId = ev.entry.processBatchId
      val notQueued = state.areas.get(areaId) match {
        case None => true
        case Some(area) => !area.queuedBatches.exists(_.processBatchId == pbId)
      }
      pbId.value.trim.nonEmpty && notQueued && !isProcessBatchInFlight(state, areaId, pbId)
    case ev: EquipmentManagerEvent.AreaBatchPulled =>
      ev.equipmentAreaBatchId.value.trim.nonEmpty &&
      getActiveBatch(state, areaId, ev.equipmentAreaBatchId).isEmpty
    case ev: EquipmentManagerEvent.AreaGroupingLoaded =>
      ev.equipmentAreaBatchId.value.trim.nonEmpty &&
      getActiveBatch(state, areaId, ev.equipmentAreaBatchId).isEmpty
    case _: EquipmentManagerEvent.AreaBatchUnregistered | _: EquipmentManagerEvent.AreaPrepareFailedAccounted |
        _: EquipmentManagerEvent.AreaCapacityReleased | _: EquipmentManagerEvent.AreaGenerationSynced =>
      true
  }

  private def validateQuantities(event: EquipmentManagerEvent): Either[RejectCode, Unit] = event match {
    case ev: EquipmentManagerEvent.AreaBatchRegistered =>
      checkDims(ev.entry.itemCount < 0L, ev.entry.amountMinor < 0L, ev.entry.byteSize < 0L)
    case ev: EquipmentManagerEvent.AreaBatchUnregistered =>
      checkDims(ev.refundedItems < 0L, negAmt = false, ev.refundedBytes < 0L)
    case ev: EquipmentManagerEvent.AreaGroupingLoaded =>
      checkDims(ev.totalItems < 0L, negAmt = false, ev.totalBytes < 0L)
    case ev: EquipmentManagerEvent.AreaBatchPulled =>
      checkDims(ev.itemCount < 0L, negAmt = false, ev.byteSize < 0L)
    case ev: EquipmentManagerEvent.AreaPrepareFailedAccounted =>
      ev.action match {
        case PrepareFailureAction.ReleaseAndReturnSameStep(ri, rb, _) => checkDims(ri < 0L, negAmt = false, rb < 0L)
        case PrepareFailureAction.HoldForVerification(_, hi, hb) => checkDims(hi < 0L, negAmt = false, hb < 0L)
        case PrepareFailureAction.RedispatchInArea(_, _) => Right(())
      }
    case ev: EquipmentManagerEvent.AreaCapacityReleased =>
      checkDims(ev.releasedItems < 0L, negAmt = false, ev.releasedBytes < 0L)
    case _: EquipmentManagerEvent.AreaGenerationSynced =>
      Right(())
  }

  private def checkDims(negItems: Boolean, negAmt: Boolean, negBytes: Boolean): Either[RejectCode, Unit] =
    if (negItems) Left(CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionNegativeItems))
    else if (negAmt) Left(CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionNegativeAmount))
    else if (negBytes) Left(CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionNegativeBytes))
    else Right(())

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
      originalLotId = Some(e.originalLotId)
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
    val queuedLotByPb = area.queuedBatches.map(q => q.processBatchId.value -> q.lotId.value).toMap
    val queuedWoByPb = area.queuedBatches.map(q => q.processBatchId.value -> q.workOrderId.value).toMap
    val lotIdMutated = ev.processBatchIds.isEmpty || ev.lotIds.size != ev.processBatchIds.size ||
      ev.processBatchIds.zip(ev.lotIds).exists { case (pb, lid) =>
        isGroupingLotIdMismatch(pb.value, lid.value, queuedLotByPb, state.invariantWitness.pbLotIdMap)
      }
    val expectedQueuedWos = ev.processBatchIds.flatMap(pb => queuedWoByPb.get(pb.value)).filter(_.trim.nonEmpty)
    val allPbsHaveWo = expectedQueuedWos.size == ev.processBatchIds.size
    val incomingWos = ev.workOrderIds.map(_.value)
    val woIdMutated =
      !allPbsHaveWo ||
        incomingWos.isEmpty ||
        incomingWos.exists(_.trim.isEmpty) ||
        incomingWos.distinct.size != incomingWos.size ||
        incomingWos.toSet != expectedQueuedWos.toSet
    val updatedArea = area.copy(
      queuedItems = area.queuedItems - ev.totalItems,
      inFlightItems = area.inFlightItems + ev.totalItems,
      queuedBatches = area.queuedBatches.filterNot(q => pbSet.contains(q.processBatchId)),
      updatedAtMillis = env.occurredAtMillis,
      lastGlobalSeq = env.globalSeq
    )
    val woId = ev.workOrderIds.headOption match {
      case Some(w) => w
      case None => WorkOrderId(env.correlationId)
    }
    val matchedQueued = area.queuedBatches.filter(q => pbSet.contains(q.processBatchId))
    val origLotId = matchedQueued
      .flatMap(_.originalLotId)
      .headOption
      .orElse(ev.lotIds.headOption.flatMap(l => state.lots.values.find(_.lotId == l).map(_.originalLotId)))
      .getOrElse(
        ev.lotIds.headOption match {
          case Some(l) => OriginalLotId(l.value)
          case None => OriginalLotId(env.correlationId)
        }
      )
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
    val nextActive = putActiveBatch(
      state.invariantWitness.activeAreaBatches,
      areaId,
      ev.equipmentAreaBatchId,
      ActiveAreaBatchWitness(ev.totalItems, ev.totalBytes, heldForVerification = false, ev.processBatchIds)
    )
    state.copy(
      areas = state.areas.updated(areaId, updatedArea),
      splitMergeEdges = state.splitMergeEdges :+ edge,
      groupingLoadCount = state.groupingLoadCount + 1L,
      invariantWitness = state.invariantWitness.copy(
        pbSumOrLotIdBroken = state.invariantWitness.pbSumOrLotIdBroken || lotIdMutated || woIdMutated,
        activeAreaBatches = nextActive
      )
    )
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
        val nextActive = putActiveBatch(
          updatedWitness.activeAreaBatches,
          areaId,
          ev.equipmentAreaBatchId,
          ActiveAreaBatchWitness(ev.itemCount, ev.byteSize, heldForVerification = false, Vector(ev.processBatchId))
        )
        state.copy(
          areas = state.areas.updated(areaId, updated),
          invariantWitness = updatedWitness.copy(activeAreaBatches = nextActive)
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
                  removeActiveBatch(state.invariantWitness.activeAreaBatches, areaId, ev.equipmentAreaBatchId)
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
        val unitStillHoldingBatch = area.units.exists { u =>
          u.occupancyPhase != ReadSideConstants.OccAvailable && (u.activeAreaBatchId match {
            case Some(activeEab) => activeEab == ev.equipmentAreaBatchId
            case None => false
          })
        }
        val heldBypassedWithoutReconcile = getActiveBatch(state, areaId, ev.equipmentAreaBatchId) match {
          case Some(batch) => batch.heldForVerification && !ev.reconciledUnstarted
          case None => false
        }
        val prematureRelease = unitStillHoldingBatch || heldBypassedWithoutReconcile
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
              removeActiveBatch(state.invariantWitness.activeAreaBatches, areaId, ev.equipmentAreaBatchId)
          )
        )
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

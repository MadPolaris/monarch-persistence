package net.imadz.monarch.persistence.readside

import net.imadz.monarch.domain._
import net.imadz.monarch.persistence.equipment.{
  EquipmentHostEvent,
  HostCompletionAndOccupancyEvent,
  HostFencingEvent,
  HostPauseResumeEvent,
  HostPrepareStartEvent,
  HostStopAndFaultEvent
}

/** Pure typed folder consuming canonical `EquipmentHostEvent` (Protobuf-persisted, 25 variants) directly (`R-21` /
  * `R-22`).
  */
private[readside] object HostReadSideFolder {

  def validate(
      state: ReadSideProjectionState,
      envelope: ProjectionEnvelope,
      areaId: AreaId,
      equipmentId: EquipmentId,
      event: EquipmentHostEvent
  ): Either[RejectCode, Unit] = {
    val (evArea, evEq) = eventAreaAndEquipment(areaId, equipmentId, event)
    if (
      equipmentId.value != envelope.aggregateId || evEq != equipmentId || evArea != areaId || areaId.value.trim.isEmpty
    ) {
      Left(CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionInvalidEnvelopeIdentity))
    } else if (!targetExists(state, areaId, equipmentId, event)) {
      Left(CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionTargetEntryNotFound))
    } else if (hasNonPositivePrepareItems(event)) {
      Left(CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionZeroItemBatchForbidden))
    } else {
      Right(())
    }
  }

  private def hasNonPositivePrepareItems(event: EquipmentHostEvent): Boolean = event match {
    case e: EquipmentHostEvent.PrepareRequested => e.itemCount.exists(_ <= 0L)
    case _: EquipmentHostEvent.PrepareSucceeded | _: EquipmentHostEvent.PrepareRejected |
        _: EquipmentHostEvent.StartRequested | _: EquipmentHostEvent.Started | _: EquipmentHostEvent.StartFailed |
        _: HostFencingEvent | _: HostPauseResumeEvent | _: HostStopAndFaultEvent | _: HostCompletionAndOccupancyEvent =>
      false
  }

  private def eventAreaAndEquipment(
      defaultArea: AreaId,
      defaultEq: EquipmentId,
      event: EquipmentHostEvent
  ): (AreaId, EquipmentId) = event match {
    case e: EquipmentHostEvent.PrepareRequested => (e.areaId, e.equipmentId)
    case e: EquipmentHostEvent.TransitionTimedOutRecorded => (e.areaId, e.equipmentId)
    case e: EquipmentHostEvent.ProcessingCompletedRecorded => (e.areaId, e.equipmentId)
    case e: EquipmentHostEvent.HeartbeatLostRecorded => (e.areaId, e.equipmentId)
    case e: EquipmentHostEvent.MaterialDepartedRecorded => (e.areaId, e.equipmentId)
    case e: EquipmentHostEvent.PostConditioningCompletedRecorded => (e.areaId, e.equipmentId)
    case e: EquipmentHostEvent.PassivationRecorded => (e.areaId, e.equipmentId)
    case e: EquipmentHostEvent.VerificationResolved => (e.areaId, e.equipmentId)
    case _ => (defaultArea, defaultEq)
  }

  private def targetExists(
      state: ReadSideProjectionState,
      areaId: AreaId,
      equipmentId: EquipmentId,
      event: EquipmentHostEvent
  ): Boolean = event match {
    case _: HostFencingEvent | _: EquipmentHostEvent.PrepareRequested | _: EquipmentHostEvent.PassivationRecorded =>
      true
    case _ =>
      state.areas.get(areaId) match {
        case Some(area) => area.units.exists(_.equipmentId == equipmentId)
        case None => false
      }
  }

  def fold(
      state: ReadSideProjectionState,
      env: ProjectionEnvelope,
      areaId: AreaId,
      eqId: EquipmentId,
      event: EquipmentHostEvent
  ): ReadSideProjectionState = event match {
    case e: HostFencingEvent => foldFencing(state, eqId, e)
    case e: HostPrepareStartEvent => foldPrepareStart(state, env, areaId, eqId, e)
    case e: HostPauseResumeEvent => foldPauseResume(state, env, areaId, eqId, e)
    case e: HostStopAndFaultEvent => HostCompletionReadSideFolder.foldStopAndFault(state, env, areaId, eqId, e)
    case e: HostCompletionAndOccupancyEvent => HostCompletionReadSideFolder.fold(state, env, areaId, eqId, e)
  }

  private def foldFencing(
      state: ReadSideProjectionState,
      eqId: EquipmentId,
      event: HostFencingEvent
  ): ReadSideProjectionState = event match {
    case ev: EquipmentHostEvent.HostAuthoritativeGenerationUpdated =>
      val scopeKey = AreaReadSideFolder.formatScope(ev.scope)
      val unitScopes = state.invariantWitness.hostAuthGenByUnit.get(eqId) match {
        case Some(m) => m
        case None => Map.empty[String, Long]
      }
      val prev = unitScopes.get(scopeKey) match { case Some(v) => v; case None => 0L }
      val regressed = ev.newGeneration < prev
      val nextScopes = unitScopes.updated(scopeKey, math.max(prev, ev.newGeneration))
      state.copy(
        invariantWitness = state.invariantWitness.copy(
          authGenIsolationBroken = state.invariantWitness.authGenIsolationBroken || regressed,
          hostAuthGenByUnit = state.invariantWitness.hostAuthGenByUnit.updated(eqId, nextScopes)
        )
      )
  }

  private def foldPrepareStart(
      state: ReadSideProjectionState,
      env: ProjectionEnvelope,
      areaId: AreaId,
      eqId: EquipmentId,
      event: HostPrepareStartEvent
  ): ReadSideProjectionState = event match {
    case ev: EquipmentHostEvent.PrepareRequested => foldPrepareRequested(state, env, ev)
    case ev: EquipmentHostEvent.PrepareSucceeded =>
      foldSimpleExec(
        state,
        env,
        areaId,
        eqId,
        ev.equipmentAreaBatchId,
        ev.taskRunEpoch,
        ev.transitionEpoch,
        ReadSideConstants.ExecReady
      )
    case ev: EquipmentHostEvent.PrepareRejected => foldPrepareRejected(state, env, areaId, eqId, ev)
    case ev: EquipmentHostEvent.StartRequested =>
      foldSimpleExec(
        state,
        env,
        areaId,
        eqId,
        ev.equipmentAreaBatchId,
        ev.taskRunEpoch,
        ev.transitionEpoch,
        ReadSideConstants.ExecStarting
      )
    case ev: EquipmentHostEvent.Started => foldStarted(state, env, areaId, eqId, ev)
    case ev: EquipmentHostEvent.StartFailed => foldStartFailed(state, env, areaId, eqId, ev)
  }

  private def foldPauseResume(
      state: ReadSideProjectionState,
      env: ProjectionEnvelope,
      areaId: AreaId,
      eqId: EquipmentId,
      event: HostPauseResumeEvent
  ): ReadSideProjectionState = event match {
    case ev: EquipmentHostEvent.PauseRequested =>
      foldSimpleExec(
        state,
        env,
        areaId,
        eqId,
        ev.equipmentAreaBatchId,
        ev.taskRunEpoch,
        ev.transitionEpoch,
        ReadSideConstants.ExecPausing
      )
    case ev: EquipmentHostEvent.Paused =>
      foldSimpleExec(
        state,
        env,
        areaId,
        eqId,
        ev.equipmentAreaBatchId,
        ev.taskRunEpoch,
        ev.transitionEpoch,
        ReadSideConstants.ExecPaused
      )
    case ev: EquipmentHostEvent.PauseFailed =>
      foldPauseOrResumeFailed(
        state,
        env,
        areaId,
        eqId,
        ev.equipmentAreaBatchId,
        ev.taskRunEpoch,
        ev.transitionEpoch,
        Some(ev.code.businessCode),
        ev.enterVerification,
        ReadSideConstants.ExecRunning
      )
    case ev: EquipmentHostEvent.ResumeRequested =>
      foldSimpleExec(
        state,
        env,
        areaId,
        eqId,
        ev.equipmentAreaBatchId,
        ev.taskRunEpoch,
        ev.transitionEpoch,
        ReadSideConstants.ExecResuming
      )
    case ev: EquipmentHostEvent.Resumed =>
      foldSimpleExec(
        state,
        env,
        areaId,
        eqId,
        ev.equipmentAreaBatchId,
        ev.taskRunEpoch,
        ev.transitionEpoch,
        ReadSideConstants.ExecRunning
      )
    case ev: EquipmentHostEvent.ResumeFailed =>
      foldPauseOrResumeFailed(
        state,
        env,
        areaId,
        eqId,
        ev.equipmentAreaBatchId,
        ev.taskRunEpoch,
        ev.transitionEpoch,
        Some(ev.code.businessCode),
        ev.enterVerification,
        ReadSideConstants.ExecPaused
      )
  }

  private[readside] def upsertUnit(
      state: ReadSideProjectionState,
      areaId: AreaId,
      equipmentId: EquipmentId,
      env: ProjectionEnvelope
  )(fn: EquipmentUnitRow => EquipmentUnitRow): ReadSideProjectionState = {
    val area = state.areas.get(areaId) match {
      case Some(a) => a
      case None =>
        EquipmentAreaView(
          areaId,
          0L,
          0L,
          0L,
          0,
          0L,
          0L,
          0L,
          0L,
          Vector.empty,
          Vector.empty,
          env.occurredAtMillis,
          env.globalSeq
        )
    }
    val existing = area.units.find(_.equipmentId == equipmentId) match {
      case Some(u) => u
      case None =>
        EquipmentUnitRow(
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
          lastProvenanceAnchor = None
        )
    }
    val updatedUnit = fn(existing)
    val nextUnits = area.units.filterNot(_.equipmentId == equipmentId) :+ updatedUnit
    val nextArea = area.copy(units = nextUnits, updatedAtMillis = env.occurredAtMillis, lastGlobalSeq = env.globalSeq)
    state.copy(areas = state.areas.updated(areaId, nextArea))
  }

  private def foldPrepareRequested(
      state: ReadSideProjectionState,
      env: ProjectionEnvelope,
      ev: EquipmentHostEvent.PrepareRequested
  ): ReadSideProjectionState = {
    val anchor = ProvenanceAnchorDto(ev.equipmentId, ev.areaId, ev.equipmentAreaBatchId, ev.enteredAtMillis, None)
    val existingUnit = state.areas.get(ev.areaId).flatMap(_.units.find(_.equipmentId == ev.equipmentId))
    val precondBroken = isPreparePrecondBroken(state, existingUnit, ev)
    val negStartGen = hasNegativeStartGen(ev.startGen)
    val resolvedItemCount =
      ev.itemCount.orElse(AreaReadSideFolder.getActiveBatch(state, ev.areaId, ev.equipmentAreaBatchId).map(_.itemCount))
    val activeWoOpt = if (ev.workOrderId.value.trim.nonEmpty) Some(ev.workOrderId) else None
    val activeLotOpt = if (ev.lotId.value.trim.nonEmpty) Some(ev.lotId) else None
    val next = upsertUnit(state, ev.areaId, ev.equipmentId, env) { row =>
      row.copy(
        executionState = ReadSideConstants.ExecPreparing,
        occupancyPhase = ReadSideConstants.OccOccupied,
        activeAreaBatchId = Some(ev.equipmentAreaBatchId),
        taskRunEpoch = ev.taskRunEpoch,
        transitionEpoch = ev.transitionEpoch,
        externalTicketRef = None,
        heartbeatLost = false,
        heartbeatLostReason = None,
        verificationRequired = false,
        verificationReason = None,
        lastProvenanceAnchor = Some(anchor),
        activeWorkOrderId = activeWoOpt,
        activeLotId = activeLotOpt,
        activeItemCount = resolvedItemCount
      )
    }
    val nextStartGenMap = recordHostStartGens(next.invariantWitness.hostStartGenByUnit, ev)
    next.copy(
      invariantWitness = next.invariantWitness.copy(
        authGenIsolationBroken = next.invariantWitness.authGenIsolationBroken || negStartGen,
        threeTimestampOrIdleBroken = next.invariantWitness.threeTimestampOrIdleBroken || precondBroken,
        hostStartGenByUnit = nextStartGenMap,
        hostCompletedAtByUnit = next.invariantWitness.hostCompletedAtByUnit.removed(ev.equipmentId)
      )
    )
  }

  private def isPreparePrecondBroken(
      state: ReadSideProjectionState,
      existingUnit: Option[EquipmentUnitRow],
      ev: EquipmentHostEvent.PrepareRequested
  ): Boolean =
    isPrepareEpochBroken(state, existingUnit, ev) ||
      isPrepareFieldsInvalid(ev) ||
      isUnitNotIdleAvailable(existingUnit)

  private def isPrepareEpochBroken(
      state: ReadSideProjectionState,
      existingUnit: Option[EquipmentUnitRow],
      ev: EquipmentHostEvent.PrepareRequested
  ): Boolean = {
    val staleEpoch =
      isTaskEpochInvalidated(state.invariantWitness.invalidatedTaskEpochs, ev.equipmentId, ev.taskRunEpoch)
    val maxInvalidatedEpoch =
      state.invariantWitness.invalidatedTaskEpochs.getOrElse(ev.equipmentId, Set.empty).foldLeft(0L)(math.max)
    val belowCurrentUnit = existingUnit match {
      case Some(u) => ev.taskRunEpoch <= u.taskRunEpoch
      case None => false
    }
    staleEpoch || ev.taskRunEpoch <= maxInvalidatedEpoch || belowCurrentUnit
  }

  private def isPrepareFieldsInvalid(ev: EquipmentHostEvent.PrepareRequested): Boolean =
    ev.enteredAtMillis <= 0L || ev.taskRunEpoch <= 0L || ev.transitionEpoch < 0L ||
      ev.equipmentAreaBatchId.value.trim.isEmpty

  private def isUnitNotIdleAvailable(existingUnit: Option[EquipmentUnitRow]): Boolean = existingUnit match {
    case Some(u) =>
      u.executionState != ReadSideConstants.ExecIdle || u.occupancyPhase != ReadSideConstants.OccAvailable
    case None => false
  }

  private def hasNegativeStartGen(g: TokenGenerations): Boolean =
    g.system < 0L || g.workOrder < 0L || g.lot < 0L || g.area < 0L

  private def recordHostStartGens(
      current: Map[EquipmentId, Map[String, Long]],
      ev: EquipmentHostEvent.PrepareRequested
  ): Map[EquipmentId, Map[String, Long]] = {
    val entries = Vector(
      Some(ReadSideMessages.ScopeSystem -> ev.startGen.system),
      Some(ev.workOrderId)
        .filter(_.value.trim.nonEmpty)
        .map(w => s"${ReadSideMessages.ScopeWoPrefix}${w.value}" -> ev.startGen.workOrder),
      Some(ev.lotId)
        .filter(_.value.trim.nonEmpty)
        .map(l => s"${ReadSideMessages.ScopeLotPrefix}${l.value}" -> ev.startGen.lot),
      Some(s"${ReadSideMessages.ScopeAreaPrefix}${ev.areaId.value}" -> ev.startGen.area)
    ).flatten.toMap
    current.updated(ev.equipmentId, entries)
  }

  private[readside] def clearHostStartGens(
      current: Map[EquipmentId, Map[String, Long]],
      eqId: EquipmentId
  ): Map[EquipmentId, Map[String, Long]] =
    current.removed(eqId)

  private[readside] def isTaskEpochInvalidated(
      invalidated: Map[EquipmentId, Set[Long]],
      eqId: EquipmentId,
      epoch: Long
  ): Boolean =
    invalidated.get(eqId) match {
      case Some(epochs) => epochs.contains(epoch)
      case None => false
    }

  private[readside] def invalidateTaskEpoch(
      invalidated: Map[EquipmentId, Set[Long]],
      eqId: EquipmentId,
      epoch: Long
  ): Map[EquipmentId, Set[Long]] = {
    val epochs = invalidated.get(eqId) match {
      case Some(s) => s
      case None => Set.empty[Long]
    }
    invalidated.updated(eqId, epochs + epoch)
  }

  private[readside] def withActiveOccupiedUnit(
      state: ReadSideProjectionState,
      areaId: AreaId,
      eqId: EquipmentId,
      eabId: EquipmentAreaBatchId,
      taskRunEpoch: Long,
      transitionEpochOpt: Option[Long]
  )(onValid: EquipmentUnitRow => ReadSideProjectionState): ReadSideProjectionState = {
    val staleEpoch = isTaskEpochInvalidated(state.invariantWitness.invalidatedTaskEpochs, eqId, taskRunEpoch)
    val existingUnit = state.areas.get(areaId).flatMap(_.units.find(_.equipmentId == eqId))
    existingUnit match {
      case Some(u)
          if !staleEpoch &&
            u.occupancyPhase == ReadSideConstants.OccOccupied &&
            batchAndEpochMatch(u, eabId, taskRunEpoch, transitionEpochOpt) =>
        onValid(u)
      case _ =>
        state.copy(invariantWitness = state.invariantWitness.copy(threeTimestampOrIdleBroken = true))
    }
  }

  private[readside] def batchAndEpochMatch(
      u: EquipmentUnitRow,
      eabId: EquipmentAreaBatchId,
      taskRunEpoch: Long,
      transitionEpochOpt: Option[Long]
  ): Boolean = {
    val eabOk = u.activeAreaBatchId match {
      case Some(active) => active == eabId
      case None => false
    }
    val epochOk = taskRunEpoch > 0L && u.taskRunEpoch == taskRunEpoch
    val transOk = transitionEpochOpt match {
      case Some(te) => te >= 0L && te >= u.transitionEpoch
      case None => true
    }
    eabOk && epochOk && transOk
  }

  private[readside] def updateActiveOccupiedUnit(
      state: ReadSideProjectionState,
      areaId: AreaId,
      eqId: EquipmentId,
      eabId: EquipmentAreaBatchId,
      taskRunEpoch: Long,
      transitionEpochOpt: Option[Long],
      env: ProjectionEnvelope
  )(fn: EquipmentUnitRow => EquipmentUnitRow): ReadSideProjectionState =
    withActiveOccupiedUnit(state, areaId, eqId, eabId, taskRunEpoch, transitionEpochOpt) { _ =>
      upsertUnit(state, areaId, eqId, env)(fn)
    }

  private[readside] def foldSimpleExec(
      state: ReadSideProjectionState,
      env: ProjectionEnvelope,
      areaId: AreaId,
      eqId: EquipmentId,
      eabId: EquipmentAreaBatchId,
      taskEpoch: Long,
      transEpoch: Long,
      execState: String
  ): ReadSideProjectionState =
    updateActiveOccupiedUnit(state, areaId, eqId, eabId, taskEpoch, Some(transEpoch), env)(row =>
      row.copy(executionState = execState, transitionEpoch = transEpoch)
    )

  private def foldPrepareRejected(
      state: ReadSideProjectionState,
      env: ProjectionEnvelope,
      areaId: AreaId,
      eqId: EquipmentId,
      ev: EquipmentHostEvent.PrepareRejected
  ): ReadSideProjectionState =
    withActiveOccupiedUnit(state, areaId, eqId, ev.equipmentAreaBatchId, ev.taskRunEpoch, Some(ev.transitionEpoch)) {
      u =>
        val holdForVerif = ev.failureDisposition == PrepareFailureDisposition.HoldForVerification
        val next = upsertUnit(state, areaId, eqId, env) { row =>
          if (holdForVerif) {
            row.copy(
              executionState = ReadSideConstants.ExecIdle,
              occupancyPhase = ReadSideConstants.OccOccupied,
              transitionEpoch = ev.transitionEpoch,
              verificationRequired = true,
              verificationReason = Some(ev.code.businessCode),
              keepAliveAlert = true
            )
          } else {
            row.copy(
              executionState = ReadSideConstants.ExecIdle,
              occupancyPhase = ReadSideConstants.OccAvailable,
              activeAreaBatchId = None,
              transitionEpoch = ev.transitionEpoch,
              externalTicketRef = None,
              activeWorkOrderId = None,
              activeLotId = None,
              activeItemCount = None
            )
          }
        }
        if (holdForVerif) next
        else
          next.copy(
            invariantWitness = next.invariantWitness.copy(
              invalidatedTaskEpochs =
                invalidateTaskEpoch(next.invariantWitness.invalidatedTaskEpochs, eqId, u.taskRunEpoch),
              hostStartGenByUnit = clearHostStartGens(next.invariantWitness.hostStartGenByUnit, eqId),
              hostCompletedAtByUnit = next.invariantWitness.hostCompletedAtByUnit.removed(eqId)
            )
          )
    }

  private def foldStarted(
      state: ReadSideProjectionState,
      env: ProjectionEnvelope,
      areaId: AreaId,
      eqId: EquipmentId,
      ev: EquipmentHostEvent.Started
  ): ReadSideProjectionState =
    updateActiveOccupiedUnit(
      state,
      areaId,
      eqId,
      ev.equipmentAreaBatchId,
      ev.taskRunEpoch,
      Some(ev.transitionEpoch),
      env
    ) { row =>
      row.copy(
        executionState = ReadSideConstants.ExecRunning,
        transitionEpoch = ev.transitionEpoch,
        externalTicketRef = ev.externalTicketRef.map(_.value)
      )
    }

  private def foldStartFailed(
      state: ReadSideProjectionState,
      env: ProjectionEnvelope,
      areaId: AreaId,
      eqId: EquipmentId,
      ev: EquipmentHostEvent.StartFailed
  ): ReadSideProjectionState =
    updateActiveOccupiedUnit(
      state,
      areaId,
      eqId,
      ev.equipmentAreaBatchId,
      ev.taskRunEpoch,
      Some(ev.transitionEpoch),
      env
    ) { row =>
      row.copy(
        executionState = ReadSideConstants.ExecIdle,
        occupancyPhase = ReadSideConstants.OccOccupied,
        transitionEpoch = ev.transitionEpoch,
        verificationRequired = true,
        verificationReason = Some(ev.code.businessCode),
        keepAliveAlert = row.keepAliveAlert || ev.code.disposition == RejectDisposition.DangerousKeepAlive,
        pendingOutboxCount = row.pendingOutboxCount + 1
      )
    }

  private def foldPauseOrResumeFailed(
      state: ReadSideProjectionState,
      env: ProjectionEnvelope,
      areaId: AreaId,
      eqId: EquipmentId,
      eabId: EquipmentAreaBatchId,
      taskEpoch: Long,
      transEpoch: Long,
      bizCode: Option[String],
      enterVerif: Boolean,
      fallbackState: String
  ): ReadSideProjectionState =
    updateActiveOccupiedUnit(state, areaId, eqId, eabId, taskEpoch, Some(transEpoch), env) { row =>
      row.copy(
        executionState = fallbackState,
        transitionEpoch = transEpoch,
        verificationRequired = row.verificationRequired || enterVerif,
        verificationReason = if (enterVerif) bizCode else row.verificationReason,
        keepAliveAlert = row.keepAliveAlert || enterVerif
      )
    }
}

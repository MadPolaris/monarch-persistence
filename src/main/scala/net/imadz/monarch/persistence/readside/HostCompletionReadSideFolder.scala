package net.imadz.monarch.persistence.readside

import net.imadz.monarch.domain._
import net.imadz.monarch.persistence.equipment.{
  EquipmentHostEvent,
  HostCompletionAndOccupancyEvent,
  HostStopAndFaultEvent,
  VerificationResolution
}

/** Pure typed folder for `HostCompletionAndOccupancyEvent` (7 variants, <= 240 LOC, `R-21` / `R-22`). */
private[readside] object HostCompletionReadSideFolder {

  def foldStopAndFault(
      state: ReadSideProjectionState,
      env: ProjectionEnvelope,
      areaId: AreaId,
      eqId: EquipmentId,
      event: HostStopAndFaultEvent
  ): ReadSideProjectionState = event match {
    case ev: EquipmentHostEvent.GracefulStopRequested =>
      HostReadSideFolder.foldSimpleExec(
        state,
        env,
        areaId,
        eqId,
        ev.equipmentAreaBatchId,
        ev.taskRunEpoch,
        ev.transitionEpoch,
        ReadSideConstants.ExecStopping
      )
    case ev: EquipmentHostEvent.GracefulStopFailed =>
      foldStopOrAbortFailed(
        state,
        env,
        areaId,
        eqId,
        ev.equipmentAreaBatchId,
        ev.taskRunEpoch,
        ev.transitionEpoch,
        Some(ev.code.businessCode),
        ev.enterVerification,
        ReadSideConstants.ExecStopping
      )
    case ev: EquipmentHostEvent.AbortRequested =>
      HostReadSideFolder.foldSimpleExec(
        state,
        env,
        areaId,
        eqId,
        ev.equipmentAreaBatchId,
        ev.taskRunEpoch,
        ev.transitionEpoch,
        ReadSideConstants.ExecAborting
      )
    case ev: EquipmentHostEvent.AbortFailed =>
      foldStopOrAbortFailed(
        state,
        env,
        areaId,
        eqId,
        ev.equipmentAreaBatchId,
        ev.taskRunEpoch,
        ev.transitionEpoch,
        Some(ev.code.businessCode),
        ev.code.disposition == RejectDisposition.DangerousKeepAlive,
        ReadSideConstants.ExecAborting
      )
    case ev: EquipmentHostEvent.TransitionTimedOutRecorded => foldTransitionTimedOut(state, env, ev)
  }

  private def foldStopOrAbortFailed(
      state: ReadSideProjectionState,
      env: ProjectionEnvelope,
      areaId: AreaId,
      eqId: EquipmentId,
      eabId: EquipmentAreaBatchId,
      taskEpoch: Long,
      transEpoch: Long,
      bizCode: Option[String],
      keepAlive: Boolean,
      stuckState: String
  ): ReadSideProjectionState =
    HostReadSideFolder.updateActiveOccupiedUnit(state, areaId, eqId, eabId, taskEpoch, Some(transEpoch), env) { row =>
      row.copy(
        executionState = stuckState,
        occupancyPhase = ReadSideConstants.OccOccupied,
        transitionEpoch = transEpoch,
        verificationRequired = true,
        verificationReason = bizCode,
        keepAliveAlert = row.keepAliveAlert || keepAlive
      )
    }

  private def foldTransitionTimedOut(
      state: ReadSideProjectionState,
      env: ProjectionEnvelope,
      ev: EquipmentHostEvent.TransitionTimedOutRecorded
  ): ReadSideProjectionState =
    HostReadSideFolder.updateActiveOccupiedUnit(
      state,
      ev.areaId,
      ev.equipmentId,
      ev.equipmentAreaBatchId,
      ev.taskRunEpoch,
      Some(ev.transitionEpoch),
      env
    ) { row =>
      row.copy(
        transitionEpoch = ev.transitionEpoch,
        verificationRequired = true,
        verificationReason = Some(ev.detailCode),
        keepAliveAlert = true
      )
    }

  def fold(
      state: ReadSideProjectionState,
      env: ProjectionEnvelope,
      areaId: AreaId,
      eqId: EquipmentId,
      event: HostCompletionAndOccupancyEvent
  ): ReadSideProjectionState = event match {
    case ev: EquipmentHostEvent.ProcessingCompletedRecorded => foldProcessingCompleted(state, env, ev)
    case ev: EquipmentHostEvent.HeartbeatLostRecorded => foldHeartbeatLost(state, env, ev)
    case ev: EquipmentHostEvent.MaterialDepartedRecorded => foldMaterialDeparted(state, env, ev)
    case ev: EquipmentHostEvent.PostConditioningCompletedRecorded => foldPostConditioningCompleted(state, env, ev)
    case _: EquipmentHostEvent.FeedbackAcked => foldFeedbackAcked(state, env, areaId, eqId)
    case ev: EquipmentHostEvent.PassivationRecorded => foldPassivationRecorded(state, env, ev)
    case ev: EquipmentHostEvent.VerificationResolved => foldVerificationResolved(state, env, ev)
  }

  private def foldProcessingCompleted(
      state: ReadSideProjectionState,
      env: ProjectionEnvelope,
      ev: EquipmentHostEvent.ProcessingCompletedRecorded
  ): ReadSideProjectionState =
    HostReadSideFolder.withActiveOccupiedUnit(
      state,
      ev.areaId,
      ev.equipmentId,
      ev.equipmentAreaBatchId,
      ev.taskRunEpoch,
      Some(ev.transitionEpoch)
    ) { u =>
      val badTimestampOrder = u.lastProvenanceAnchor match {
        case None => true
        case Some(anchor) => ev.completedAtMillis < anchor.enteredAtMillis
      }
      if (badTimestampOrder) {
        state.copy(invariantWitness = state.invariantWitness.copy(threeTimestampOrIdleBroken = true))
      } else {
        val next = HostReadSideFolder.upsertUnit(state, ev.areaId, ev.equipmentId, env) { row =>
          row.copy(
            executionState = ReadSideConstants.ExecIdle,
            occupancyPhase = ReadSideConstants.OccStoppedAwaitingUnload,
            transitionEpoch = ev.transitionEpoch,
            pendingOutboxCount = row.pendingOutboxCount + 1
          )
        }
        next.copy(
          invariantWitness = next.invariantWitness.copy(
            hostCompletedAtByUnit =
              next.invariantWitness.hostCompletedAtByUnit.updated(ev.equipmentId, ev.completedAtMillis)
          )
        )
      }
    }

  private def foldHeartbeatLost(
      state: ReadSideProjectionState,
      env: ProjectionEnvelope,
      ev: EquipmentHostEvent.HeartbeatLostRecorded
  ): ReadSideProjectionState =
    HostReadSideFolder.updateActiveOccupiedUnit(
      state,
      ev.areaId,
      ev.equipmentId,
      ev.equipmentAreaBatchId,
      ev.taskRunEpoch,
      None,
      env
    ) { row =>
      row.copy(heartbeatLost = true, heartbeatLostReason = Some(ev.reason))
    }

  private def foldMaterialDeparted(
      state: ReadSideProjectionState,
      env: ProjectionEnvelope,
      ev: EquipmentHostEvent.MaterialDepartedRecorded
  ): ReadSideProjectionState = {
    val existingUnit = state.areas.get(ev.areaId).flatMap(_.units.find(_.equipmentId == ev.equipmentId))
    if (isMaterialDepartedOrderBroken(state, existingUnit, ev)) {
      state.copy(invariantWitness = state.invariantWitness.copy(threeTimestampOrIdleBroken = true))
    } else {
      val next = HostReadSideFolder.upsertUnit(state, ev.areaId, ev.equipmentId, env) { row =>
        val closedAnchor = row.lastProvenanceAnchor.map(_.copy(departedAtMillis = Some(ev.departedAtMillis)))
        row.copy(
          executionState = ReadSideConstants.ExecIdle,
          occupancyPhase =
            if (ev.needsPostConditioning) ReadSideConstants.OccPostConditioning else ReadSideConstants.OccAvailable,
          activeAreaBatchId = if (ev.needsPostConditioning) row.activeAreaBatchId else None,
          activeWorkOrderId = if (ev.needsPostConditioning) row.activeWorkOrderId else None,
          activeLotId = if (ev.needsPostConditioning) row.activeLotId else None,
          activeItemCount = if (ev.needsPostConditioning) row.activeItemCount else None,
          externalTicketRef = None,
          heartbeatLost = false,
          heartbeatLostReason = None,
          verificationRequired = false,
          verificationReason = None,
          lastProvenanceAnchor = closedAnchor
        )
      }
      val nextActiveBatches =
        if (ev.needsPostConditioning) next.invariantWitness.activeAreaBatches
        else
          AreaReadSideFolder.clearBatchVerificationHold(
            next.invariantWitness.activeAreaBatches,
            ev.areaId,
            ev.equipmentAreaBatchId
          )
      next.copy(
        invariantWitness = next.invariantWitness.copy(
          activeAreaBatches = nextActiveBatches,
          departedAreaBatches = AreaReadSideFolder
            .addDepartedBatch(next.invariantWitness.departedAreaBatches, ev.areaId, ev.equipmentAreaBatchId),
          invalidatedTaskEpochs = HostReadSideFolder
            .invalidateTaskEpoch(next.invariantWitness.invalidatedTaskEpochs, ev.equipmentId, ev.taskRunEpoch),
          hostStartGenByUnit =
            HostReadSideFolder.clearHostStartGens(next.invariantWitness.hostStartGenByUnit, ev.equipmentId),
          hostCompletedAtByUnit = next.invariantWitness.hostCompletedAtByUnit.removed(ev.equipmentId)
        )
      )
    }
  }

  private def isMaterialDepartedOrderBroken(
      state: ReadSideProjectionState,
      existingUnit: Option[EquipmentUnitRow],
      ev: EquipmentHostEvent.MaterialDepartedRecorded
  ): Boolean = existingUnit match {
    case None => true
    case Some(u) =>
      u.executionState != ReadSideConstants.ExecIdle ||
      u.occupancyPhase != ReadSideConstants.OccStoppedAwaitingUnload ||
      !HostReadSideFolder.batchAndEpochMatch(u, ev.equipmentAreaBatchId, ev.taskRunEpoch, None) ||
      isDepartedAnchorOrderBroken(state, ev, u.lastProvenanceAnchor)
  }

  private def isDepartedAnchorOrderBroken(
      state: ReadSideProjectionState,
      ev: EquipmentHostEvent.MaterialDepartedRecorded,
      anchorOpt: Option[ProvenanceAnchorDto]
  ): Boolean = anchorOpt match {
    case None => true
    case Some(anchor) =>
      val completedOrderBroken = state.invariantWitness.hostCompletedAtByUnit.get(ev.equipmentId) match {
        case Some(completedAt) => ev.departedAtMillis < completedAt
        case None => false
      }
      ev.departedAtMillis < anchor.enteredAtMillis || completedOrderBroken
  }

  private def foldPostConditioningCompleted(
      state: ReadSideProjectionState,
      env: ProjectionEnvelope,
      ev: EquipmentHostEvent.PostConditioningCompletedRecorded
  ): ReadSideProjectionState = {
    val existingUnit = state.areas.get(ev.areaId).flatMap(_.units.find(_.equipmentId == ev.equipmentId))
    val precondBroken = existingUnit match {
      case None => true
      case Some(u) =>
        val postOrderBroken = u.lastProvenanceAnchor.flatMap(_.departedAtMillis) match {
          case None => true
          case Some(departedAt) => ev.completedAtMillis < departedAt
        }
        u.executionState != ReadSideConstants.ExecIdle ||
        u.occupancyPhase != ReadSideConstants.OccPostConditioning ||
        !HostReadSideFolder.batchAndEpochMatch(u, ev.equipmentAreaBatchId, ev.taskRunEpoch, None) ||
        postOrderBroken
    }
    if (precondBroken) {
      state.copy(invariantWitness = state.invariantWitness.copy(threeTimestampOrIdleBroken = true))
    } else {
      val next = HostReadSideFolder.upsertUnit(state, ev.areaId, ev.equipmentId, env) { row =>
        row.copy(
          executionState = ReadSideConstants.ExecIdle,
          occupancyPhase = ReadSideConstants.OccAvailable,
          activeAreaBatchId = None,
          activeWorkOrderId = None,
          activeLotId = None,
          activeItemCount = None
        )
      }
      next.copy(
        invariantWitness = next.invariantWitness.copy(
          activeAreaBatches = AreaReadSideFolder.clearBatchVerificationHold(
            next.invariantWitness.activeAreaBatches,
            ev.areaId,
            ev.equipmentAreaBatchId
          )
        )
      )
    }
  }

  private def foldFeedbackAcked(
      state: ReadSideProjectionState,
      env: ProjectionEnvelope,
      areaId: AreaId,
      eqId: EquipmentId
  ): ReadSideProjectionState =
    // R-01 / I-3 / R-17: FeedbackAck ONLY decrements pendingOutboxCount (no underflow clamp; < 0 trips I-8);
    // NEVER changes occupancyPhase or releases capacity!
    HostReadSideFolder.upsertUnit(state, areaId, eqId, env) { row =>
      row.copy(pendingOutboxCount = row.pendingOutboxCount - 1)
    }

  private def foldPassivationRecorded(
      state: ReadSideProjectionState,
      env: ProjectionEnvelope,
      ev: EquipmentHostEvent.PassivationRecorded
  ): ReadSideProjectionState = {
    val existingUnit = state.areas.get(ev.areaId).flatMap(_.units.find(_.equipmentId == ev.equipmentId))
    val precondBroken = existingUnit match {
      case Some(u) =>
        u.executionState != ReadSideConstants.ExecIdle || u.occupancyPhase != ReadSideConstants.OccAvailable
      case None => false
    }
    val next = HostReadSideFolder.upsertUnit(state, ev.areaId, ev.equipmentId, env)(row =>
      row.copy(keepAliveAlert = row.keepAliveAlert || ev.keptAlive)
    )
    next.copy(
      invariantWitness = next.invariantWitness.copy(
        threeTimestampOrIdleBroken = next.invariantWitness.threeTimestampOrIdleBroken || precondBroken
      )
    )
  }

  private def foldVerificationResolved(
      state: ReadSideProjectionState,
      env: ProjectionEnvelope,
      ev: EquipmentHostEvent.VerificationResolved
  ): ReadSideProjectionState =
    HostReadSideFolder.withActiveOccupiedUnit(
      state,
      ev.areaId,
      ev.equipmentId,
      ev.equipmentAreaBatchId,
      ev.taskRunEpoch,
      Some(ev.transitionEpoch)
    ) { u =>
      val confirmedNotStarted = ev.resolution match {
        case VerificationResolution.ConfirmedNotStarted => true
        case VerificationResolution.ConfirmedStoppedAwaitingUnload => false
      }
      val next = HostReadSideFolder.upsertUnit(state, ev.areaId, ev.equipmentId, env) { row =>
        applyVerificationResolvedRow(row, ev, confirmedNotStarted)
      }
      if (confirmedNotStarted) {
        next.copy(
          invariantWitness = next.invariantWitness.copy(
            invalidatedTaskEpochs = HostReadSideFolder
              .invalidateTaskEpoch(next.invariantWitness.invalidatedTaskEpochs, ev.equipmentId, u.taskRunEpoch),
            hostStartGenByUnit =
              HostReadSideFolder.clearHostStartGens(next.invariantWitness.hostStartGenByUnit, ev.equipmentId),
            hostCompletedAtByUnit = next.invariantWitness.hostCompletedAtByUnit.removed(ev.equipmentId)
          )
        )
      } else {
        next
      }
    }

  private def applyVerificationResolvedRow(
      row: EquipmentUnitRow,
      ev: EquipmentHostEvent.VerificationResolved,
      confirmedNotStarted: Boolean
  ): EquipmentUnitRow = {
    val cleared = row.copy(
      executionState = ReadSideConstants.ExecIdle,
      transitionEpoch = ev.transitionEpoch,
      verificationRequired = false,
      verificationReason = None,
      keepAliveAlert = false,
      pendingOutboxCount = if (ev.outboxEntry.isDefined) row.pendingOutboxCount + 1 else row.pendingOutboxCount
    )
    if (confirmedNotStarted) {
      cleared.copy(
        occupancyPhase = ReadSideConstants.OccAvailable,
        activeAreaBatchId = None,
        activeWorkOrderId = None,
        activeLotId = None,
        activeItemCount = None,
        externalTicketRef = None,
        heartbeatLost = false,
        heartbeatLostReason = None
      )
    } else {
      cleared.copy(occupancyPhase = ReadSideConstants.OccStoppedAwaitingUnload)
    }
  }
}

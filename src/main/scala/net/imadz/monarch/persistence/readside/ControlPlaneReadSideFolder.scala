package net.imadz.monarch.persistence.readside

import net.imadz.monarch.domain._
import net.imadz.monarch.persistence.controlplane.{ControlPlaneEvent, GovernanceEvent, RotationEvent}

/** Pure typed folder consuming canonical `ControlPlaneEvent` (Protobuf-persisted, 12 variants) directly (`R-21` /
  * `R-22`).
  */
private[readside] object ControlPlaneReadSideFolder {

  def validate(
      state: ReadSideProjectionState,
      envelope: ProjectionEnvelope,
      event: ControlPlaneEvent
  ): Either[RejectCode, Unit] =
    if (envelope.aggregateId != state.controlPlane.singletonId) {
      Left(CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionInvalidEnvelopeIdentity))
    } else {
      event match {
        case e: RotationEvent => validateRotation(e)
        case _: GovernanceEvent => Right(())
      }
    }

  private def validateRotation(event: RotationEvent): Either[RejectCode, Unit] = event match {
    case ev: ControlPlaneEvent.RotationInitiated => checkScope(ev.scope)
    case ev: ControlPlaneEvent.RotationCommitted => checkScope(ev.scope)
    case ev: ControlPlaneEvent.RotationSuperseded => checkScope(ev.newScope)
    case ev: ControlPlaneEvent.RotationBarrierUnlockedManually => checkScope(ev.scope)
    case ev: ControlPlaneEvent.RotationStuckMarked => checkScope(ev.scope)
    case ev: ControlPlaneEvent.RotationEscalated => checkScope(ev.scope)
    case _: ControlPlaneEvent.AreaRotationAckRecorded => Right(())
  }

  private def checkScope(scope: RotationScope): Either[RejectCode, Unit] =
    if (isValidScope(scope)) Right(())
    else Left(CoreRejectCodes.harmless(ReadSideRejectCodes.InvalidPayloadJson))

  private def isValidScope(scope: RotationScope): Boolean = scope match {
    case RotationScope.SystemScope => true
    case RotationScope.WorkOrderScope(id) => id.value.trim.nonEmpty
    case RotationScope.LotScope(_, id) => id.value.trim.nonEmpty
    case RotationScope.AreaScope(id) => id.value.trim.nonEmpty
  }

  def fold(
      state: ReadSideProjectionState,
      env: ProjectionEnvelope,
      event: ControlPlaneEvent
  ): ReadSideProjectionState = event match {
    case e: RotationEvent => foldRotation(state, env, e)
    case e: GovernanceEvent => foldGovernance(state, env, e)
  }

  private def foldRotation(
      state: ReadSideProjectionState,
      env: ProjectionEnvelope,
      event: RotationEvent
  ): ReadSideProjectionState = event match {
    case ev: ControlPlaneEvent.RotationInitiated => foldRotationInitiated(state, env, ev)
    case ev: ControlPlaneEvent.AreaRotationAckRecorded => foldAreaRotationAck(state, env, ev)
    case ev: ControlPlaneEvent.RotationStuckMarked => foldRotationStuck(state, env, ev)
    case ev: ControlPlaneEvent.RotationEscalated => foldRotationEscalated(state, env, ev)
    case ev: ControlPlaneEvent.RotationCommitted => foldRotationCommitted(state, env, ev)
    case ev: ControlPlaneEvent.RotationSuperseded => foldRotationSuperseded(state, env, ev)
    case ev: ControlPlaneEvent.RotationBarrierUnlockedManually => foldRotationUnlocked(state, env, ev)
  }

  private def foldGovernance(
      state: ReadSideProjectionState,
      env: ProjectionEnvelope,
      event: GovernanceEvent
  ): ReadSideProjectionState = event match {
    case ev: ControlPlaneEvent.ExcludedAreaRejoined => foldExcludedAreaRejoined(state, env, ev)
    case ev: ControlPlaneEvent.TokenIssuedAudit => foldTokenIssuedAudit(state, env, ev)
    case ev: ControlPlaneEvent.BreakpointPolicyUpserted => foldBreakpointPolicyUpserted(state, env, ev)
    case ev: ControlPlaneEvent.BreakpointPolicyRemoved => foldBreakpointPolicyRemoved(state, env, ev)
    case ev: ControlPlaneEvent.BreakpointWaitEscalated => foldBreakpointWaitEscalated(state, env, ev)
  }

  private def resolveAuditText(envOpt: Option[String], payloadText: String): String = envOpt match {
    case Some(v) => v
    case None => payloadText
  }

  private def currentGenerationForScope(cp: ControlPlaneView, scope: RotationScope): Long = scope match {
    case RotationScope.SystemScope => cp.systemGeneration
    case RotationScope.WorkOrderScope(id) => cp.workOrderGenerations.getOrElse(id, 0L)
    case RotationScope.LotScope(_, id) => cp.lotGenerations.getOrElse(id, 0L)
    case RotationScope.AreaScope(id) => cp.areaGenerations.getOrElse(id, 0L)
  }

  private def foldRotationInitiated(
      state: ReadSideProjectionState,
      env: ProjectionEnvelope,
      ev: ControlPlaneEvent.RotationInitiated
  ): ReadSideProjectionState = {
    val barrier = RotationBarrierDto(
      scope = AreaReadSideFolder.formatScope(ev.scope),
      targetGeneration = ev.targetGeneration,
      expectedAreas = ev.expectedAreas,
      ackedAreas = Set.empty,
      phase = ReadSideConstants.BarrierPhaseActive,
      initiatedAtMillis = env.occurredAtMillis,
      stuckAtMillis = None,
      escalatedAtMillis = None,
      operatorId = resolveAuditText(env.operatorId, ev.operatorId),
      reason = resolveAuditText(env.reason, ev.reason)
    )
    val currentGen = currentGenerationForScope(state.controlPlane, ev.scope)
    val targetInvalid =
      state.controlPlane.activeBarrier.isDefined ||
        ev.expectedAreas.isEmpty ||
        ev.targetGeneration < 0L ||
        ev.targetGeneration <= currentGen
    state.copy(
      controlPlane = state.controlPlane
        .copy(activeBarrier = Some(barrier), updatedAtMillis = env.occurredAtMillis, lastGlobalSeq = env.globalSeq),
      invariantWitness = state.invariantWitness.copy(
        authGenIsolationBroken = state.invariantWitness.authGenIsolationBroken || targetInvalid
      )
    )
  }

  private def foldAreaRotationAck(
      state: ReadSideProjectionState,
      env: ProjectionEnvelope,
      ev: ControlPlaneEvent.AreaRotationAckRecorded
  ): ReadSideProjectionState =
    state.controlPlane.activeBarrier match {
      case Some(b) if ev.ackGeneration == b.targetGeneration && b.expectedAreas.contains(ev.areaId) =>
        val nextBarrier = Some(b.copy(ackedAreas = b.ackedAreas + ev.areaId))
        state.copy(controlPlane =
          state.controlPlane
            .copy(activeBarrier = nextBarrier, updatedAtMillis = env.occurredAtMillis, lastGlobalSeq = env.globalSeq)
        )
      case _ =>
        state.copy(invariantWitness = state.invariantWitness.copy(authGenIsolationBroken = true))
    }

  private def foldRotationStuck(
      state: ReadSideProjectionState,
      env: ProjectionEnvelope,
      ev: ControlPlaneEvent.RotationStuckMarked
  ): ReadSideProjectionState =
    state.controlPlane.activeBarrier match {
      case Some(b)
          if b.scope == AreaReadSideFolder.formatScope(ev.scope) && b.targetGeneration == ev.targetGeneration =>
        val nextBarrier = Some(
          b.copy(phase = ReadSideConstants.BarrierPhaseStuck, stuckAtMillis = Some(env.occurredAtMillis))
        )
        state.copy(controlPlane =
          state.controlPlane
            .copy(activeBarrier = nextBarrier, updatedAtMillis = env.occurredAtMillis, lastGlobalSeq = env.globalSeq)
        )
      case _ =>
        state.copy(invariantWitness = state.invariantWitness.copy(authGenIsolationBroken = true))
    }

  private def foldRotationEscalated(
      state: ReadSideProjectionState,
      env: ProjectionEnvelope,
      ev: ControlPlaneEvent.RotationEscalated
  ): ReadSideProjectionState =
    state.controlPlane.activeBarrier match {
      case Some(b)
          if b.scope == AreaReadSideFolder.formatScope(ev.scope) && b.targetGeneration == ev.targetGeneration =>
        val nextBarrier = Some(
          b.copy(phase = ReadSideConstants.BarrierPhaseEscalated, escalatedAtMillis = Some(env.occurredAtMillis))
        )
        state.copy(controlPlane =
          state.controlPlane
            .copy(activeBarrier = nextBarrier, updatedAtMillis = env.occurredAtMillis, lastGlobalSeq = env.globalSeq)
        )
      case _ =>
        state.copy(invariantWitness = state.invariantWitness.copy(authGenIsolationBroken = true))
    }

  private def isCommitBarrierInvalid(
      barrierOpt: Option[RotationBarrierDto],
      ev: ControlPlaneEvent.RotationCommitted
  ): Boolean =
    barrierOpt match {
      case None => true
      case Some(b) =>
        val scopeMatches = b.scope == AreaReadSideFolder.formatScope(ev.scope)
        val genMatches = b.targetGeneration == ev.targetGeneration
        val allAcked =
          b.expectedAreas.subsetOf(ev.ackedAreas) && (b.expectedAreas -- b.ackedAreas).size <= 1
        !(scopeMatches && genMatches && allAcked)
    }

  private def foldRotationCommitted(
      state: ReadSideProjectionState,
      env: ProjectionEnvelope,
      ev: ControlPlaneEvent.RotationCommitted
  ): ReadSideProjectionState = {
    val barrierInvalid = isCommitBarrierInvalid(state.controlPlane.activeBarrier, ev)
    val (nextCp, regressed) = applyScopeGeneration(state.controlPlane, ev.scope, ev.targetGeneration, env)
    state.copy(
      controlPlane = nextCp.copy(activeBarrier = None),
      invariantWitness = state.invariantWitness.copy(
        authGenIsolationBroken = state.invariantWitness.authGenIsolationBroken || regressed || barrierInvalid
      )
    )
  }

  private def foldRotationSuperseded(
      state: ReadSideProjectionState,
      env: ProjectionEnvelope,
      ev: ControlPlaneEvent.RotationSuperseded
  ): ReadSideProjectionState = {
    val barrier = RotationBarrierDto(
      scope = AreaReadSideFolder.formatScope(ev.newScope),
      targetGeneration = ev.newTargetGeneration,
      expectedAreas = ev.expectedAreas,
      ackedAreas = Set.empty,
      phase = ReadSideConstants.BarrierPhaseActive,
      initiatedAtMillis = env.occurredAtMillis,
      stuckAtMillis = None,
      escalatedAtMillis = None,
      operatorId = resolveAuditText(env.operatorId, ev.operatorId),
      reason = resolveAuditText(env.reason, ev.reason)
    )
    val targetInvalid = isSupersedeInvalid(state.controlPlane, ev, barrier.scope)
    state.copy(
      controlPlane = state.controlPlane
        .copy(activeBarrier = Some(barrier), updatedAtMillis = env.occurredAtMillis, lastGlobalSeq = env.globalSeq),
      invariantWitness = state.invariantWitness.copy(
        authGenIsolationBroken = state.invariantWitness.authGenIsolationBroken || targetInvalid
      )
    )
  }

  private def isSupersedeInvalid(
      cp: ControlPlaneView,
      ev: ControlPlaneEvent.RotationSuperseded,
      newScopeLabel: String
  ): Boolean = {
    val currentGen = currentGenerationForScope(cp, ev.newScope)
    val prevSameScopeRegressed =
      ev.previousScope == ev.newScope && ev.newTargetGeneration <= ev.previousTargetGeneration
    ev.newTargetGeneration < 0L ||
    ev.newTargetGeneration <= currentGen ||
    prevSameScopeRegressed ||
    isSupersedeBarrierInvalid(cp.activeBarrier, ev, newScopeLabel) ||
    ev.expectedAreas.isEmpty
  }

  private def isSupersedeBarrierInvalid(
      barrierOpt: Option[RotationBarrierDto],
      ev: ControlPlaneEvent.RotationSuperseded,
      newScopeLabel: String
  ): Boolean = barrierOpt match {
    case None => true
    case Some(b) =>
      val prevMatches =
        b.scope == AreaReadSideFolder.formatScope(ev.previousScope) &&
          b.targetGeneration == ev.previousTargetGeneration
      val sameScopeRegressed = b.scope == newScopeLabel && ev.newTargetGeneration <= b.targetGeneration
      !prevMatches || sameScopeRegressed
  }

  private def isUnlockBarrierInvalid(
      barrierOpt: Option[RotationBarrierDto],
      ev: ControlPlaneEvent.RotationBarrierUnlockedManually
  ): Boolean =
    barrierOpt match {
      case None => true
      case Some(b) =>
        val scopeMatches = b.scope == AreaReadSideFolder.formatScope(ev.scope)
        val genMatches = b.targetGeneration == ev.targetGeneration
        val allCovered = b.expectedAreas.subsetOf(b.ackedAreas ++ ev.excludedAreas)
        !(scopeMatches && genMatches && allCovered)
    }

  private def foldRotationUnlocked(
      state: ReadSideProjectionState,
      env: ProjectionEnvelope,
      ev: ControlPlaneEvent.RotationBarrierUnlockedManually
  ): ReadSideProjectionState = {
    val barrierInvalid = isUnlockBarrierInvalid(state.controlPlane.activeBarrier, ev)
    val (nextCp, regressed) = applyScopeGeneration(state.controlPlane, ev.scope, ev.targetGeneration, env)
    state.copy(
      controlPlane = nextCp.copy(activeBarrier = None, excludedAreas = nextCp.excludedAreas ++ ev.excludedAreas),
      invariantWitness = state.invariantWitness.copy(
        authGenIsolationBroken = state.invariantWitness.authGenIsolationBroken || regressed || barrierInvalid
      )
    )
  }

  private def applyScopeGeneration(
      cp: ControlPlaneView,
      scope: RotationScope,
      targetGen: Long,
      env: ProjectionEnvelope
  ): (ControlPlaneView, Boolean) = scope match {
    case RotationScope.WorkOrderScope(id) =>
      val prev = cp.workOrderGenerations.getOrElse(id, 0L)
      (
        cp.copy(
          workOrderGenerations = cp.workOrderGenerations.updated(id, math.max(prev, targetGen)),
          updatedAtMillis = env.occurredAtMillis,
          lastGlobalSeq = env.globalSeq
        ),
        targetGen < prev
      )
    case RotationScope.LotScope(_, id) =>
      val prev = cp.lotGenerations.getOrElse(id, 0L)
      (
        cp.copy(
          lotGenerations = cp.lotGenerations.updated(id, math.max(prev, targetGen)),
          updatedAtMillis = env.occurredAtMillis,
          lastGlobalSeq = env.globalSeq
        ),
        targetGen < prev
      )
    case RotationScope.AreaScope(id) =>
      val prev = cp.areaGenerations.getOrElse(id, 0L)
      (
        cp.copy(
          areaGenerations = cp.areaGenerations.updated(id, math.max(prev, targetGen)),
          updatedAtMillis = env.occurredAtMillis,
          lastGlobalSeq = env.globalSeq
        ),
        targetGen < prev
      )
    case RotationScope.SystemScope =>
      val prev = cp.systemGeneration
      (
        cp.copy(
          systemGeneration = math.max(prev, targetGen),
          updatedAtMillis = env.occurredAtMillis,
          lastGlobalSeq = env.globalSeq
        ),
        targetGen < prev
      )
  }

  private def foldExcludedAreaRejoined(
      state: ReadSideProjectionState,
      env: ProjectionEnvelope,
      ev: ControlPlaneEvent.ExcludedAreaRejoined
  ): ReadSideProjectionState = {
    val prevAreaGen = state.controlPlane.areaGenerations.get(ev.areaId) match { case Some(g) => g; case None => 0L }
    val prevSysGen = state.controlPlane.systemGeneration
    val areaRegressed = ev.syncedAreaGen < prevAreaGen
    val sysRegressed = ev.syncedSystemGen < prevSysGen
    val notExcluded = !state.controlPlane.excludedAreas.contains(ev.areaId)
    val barrierActive = state.controlPlane.activeBarrier.isDefined
    val nextCp = state.controlPlane.copy(
      systemGeneration = math.max(prevSysGen, ev.syncedSystemGen),
      excludedAreas = state.controlPlane.excludedAreas - ev.areaId,
      areaGenerations = state.controlPlane.areaGenerations.updated(ev.areaId, math.max(prevAreaGen, ev.syncedAreaGen)),
      updatedAtMillis = env.occurredAtMillis,
      lastGlobalSeq = env.globalSeq
    )
    state.copy(
      controlPlane = nextCp,
      invariantWitness = state.invariantWitness.copy(
        authGenIsolationBroken =
          state.invariantWitness.authGenIsolationBroken || areaRegressed || sysRegressed || notExcluded || barrierActive
      )
    )
  }

  private def effectiveAuthGen(storedOpt: Option[Long]): Long = storedOpt match {
    case Some(v) => math.max(1L, v)
    case None => 1L
  }

  private def isNegativeTokenGen(g: TokenGenerations): Boolean =
    g.system < 0L || g.workOrder < 0L || g.lot < 0L || g.area < 0L

  private def isLotTokenScopeGenInvalid(cp: ControlPlaneView, s: LotTokenScope, g: TokenGenerations): Boolean = {
    val woAuth = effectiveAuthGen(cp.workOrderGenerations.get(s.workOrderId))
    val lotAuth = effectiveAuthGen(cp.lotGenerations.get(s.lotId))
    val areaExceeds = s.areaId match {
      case Some(aId) => g.area > effectiveAuthGen(cp.areaGenerations.get(aId))
      case None => g.area > 1L
    }
    g.workOrder > woAuth || g.lot > lotAuth || areaExceeds
  }

  private def isTokenAuditGenerationInvalid(cp: ControlPlaneView, scope: TokenScope, g: TokenGenerations): Boolean = {
    val sysExceeds = g.system > math.max(1L, cp.systemGeneration)
    val scopeExceeds = scope match {
      case s: LotTokenScope => isLotTokenScopeGenInvalid(cp, s, g)
      case s: AreaOpsTokenScope =>
        val areaAuth = effectiveAuthGen(cp.areaGenerations.get(s.areaId))
        g.workOrder > 1L || g.lot > 1L || g.area > areaAuth
    }
    isNegativeTokenGen(g) || sysExceeds || scopeExceeds
  }

  private def foldTokenIssuedAudit(
      state: ReadSideProjectionState,
      env: ProjectionEnvelope,
      ev: ControlPlaneEvent.TokenIssuedAudit
  ): ReadSideProjectionState = {
    val a = ev.audit
    val genInvalid = isTokenAuditGenerationInvalid(state.controlPlane, a.scope, a.generations)
    val scopeSummary = formatTokenScope(a.scope)
    val genSummary =
      s"sys=${a.generations.system},wo=${a.generations.workOrder},lot=${a.generations.lot},area=${a.generations.area}"
    val audit = TokenAuditDto(
      tokenFingerprintSha256 = a.tokenFingerprintSha256,
      issuerId = a.issuerId,
      keyId = a.keyId,
      scopeSummary = scopeSummary,
      generationsSummary = genSummary,
      expiresAtMillis = a.expiresAtMillis,
      issuedAtMillis = a.issuedAtMillis,
      operatorId = resolveAuditText(env.operatorId, a.operatorId),
      reason = resolveAuditText(env.reason, a.reason)
    )
    val prevExp = state.controlPlane.maxIssuedExpiresAtMillis.get(scopeSummary) match {
      case Some(v) => v
      case None => 0L
    }
    val nextBounds =
      if (scopeSummary.nonEmpty)
        state.controlPlane.maxIssuedExpiresAtMillis.updated(scopeSummary, math.max(prevExp, a.expiresAtMillis))
      else state.controlPlane.maxIssuedExpiresAtMillis
    state.copy(
      controlPlane = state.controlPlane.copy(
        maxIssuedExpiresAtMillis = nextBounds,
        issuedTokenAudits = state.controlPlane.issuedTokenAudits :+ audit,
        updatedAtMillis = env.occurredAtMillis,
        lastGlobalSeq = env.globalSeq
      ),
      invariantWitness = state.invariantWitness.copy(
        authGenIsolationBroken = state.invariantWitness.authGenIsolationBroken || genInvalid
      )
    )
  }

  private def formatTokenScope(scope: TokenScope): String = scope match {
    case s: LotTokenScope =>
      val areaSuffix = s.areaId match { case Some(a) => s":${a.value}"; case None => "" }
      s"lot:${s.workOrderId.value}:${s.lotId.value}$areaSuffix"
    case s: AreaOpsTokenScope =>
      s"area:${s.areaId.value}:${s.purpose}"
  }

  private def foldBreakpointPolicyUpserted(
      state: ReadSideProjectionState,
      env: ProjectionEnvelope,
      ev: ControlPlaneEvent.BreakpointPolicyUpserted
  ): ReadSideProjectionState = {
    val r = ev.rule
    val (woId, lotIds, targetNodes) = r.scope match {
      case s: BreakpointScope.LotNodesScope => (s.workOrderId, s.lotIds, s.targetNodes)
    }
    val rule = BreakpointRuleDto(
      ruleId = r.ruleId,
      workOrderId = woId,
      lotIds = lotIds,
      targetNodes = targetNodes,
      judgeId = r.attribution.judgeId.value,
      ruleVersion = r.attribution.ruleVersion.value,
      createdAtMillis = env.occurredAtMillis
    )
    val nextRules = state.controlPlane.breakpointRules.filterNot(_.ruleId == rule.ruleId) :+ rule
    state.copy(controlPlane =
      state.controlPlane
        .copy(breakpointRules = nextRules, updatedAtMillis = env.occurredAtMillis, lastGlobalSeq = env.globalSeq)
    )
  }

  private def foldBreakpointPolicyRemoved(
      state: ReadSideProjectionState,
      env: ProjectionEnvelope,
      ev: ControlPlaneEvent.BreakpointPolicyRemoved
  ): ReadSideProjectionState = {
    val nextRules = state.controlPlane.breakpointRules.filterNot(_.ruleId == ev.ruleId)
    state.copy(controlPlane =
      state.controlPlane
        .copy(breakpointRules = nextRules, updatedAtMillis = env.occurredAtMillis, lastGlobalSeq = env.globalSeq)
    )
  }

  private def foldBreakpointWaitEscalated(
      state: ReadSideProjectionState,
      env: ProjectionEnvelope,
      ev: ControlPlaneEvent.BreakpointWaitEscalated
  ): ReadSideProjectionState = {
    val nextEscState = ev.level match {
      case net.imadz.monarch.persistence.controlplane.BreakpointWaitEscalationLevel.None =>
        ReadSideConstants.EscalationNormal
      case net.imadz.monarch.persistence.controlplane.BreakpointWaitEscalationLevel.Remind15m =>
        ReadSideConstants.EscalationRemind15m
      case net.imadz.monarch.persistence.controlplane.BreakpointWaitEscalationLevel.Escalated60m =>
        ReadSideConstants.EscalationEscalated60m
    }
    val nextLots = state.lots.map { case (origId, lot) =>
      val matched =
        ev.workOrderId == lot.workOrderId &&
          ev.lotId == lot.lotId &&
          lot.pendingBreakpoints.exists(_.primaryHoldId == ev.primaryHoldId)
      if (!matched) {
        origId -> lot
      } else {
        val updatedPending = lot.pendingBreakpoints.map { row =>
          if (row.primaryHoldId == ev.primaryHoldId) row.copy(escalationState = nextEscState) else row
        }
        origId -> lot.copy(
          pendingBreakpoints = updatedPending,
          updatedAtMillis = env.occurredAtMillis,
          lastGlobalSeq = env.globalSeq
        )
      }
    }
    state.copy(lots = nextLots)
  }
}

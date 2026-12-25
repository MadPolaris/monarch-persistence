package net.imadz.monarch.persistence.controlplane

import akka.actor.ExtendedActorSystem
import akka.serialization.SerializerWithStringManifest
import net.imadz.monarch.domain._
import net.imadz.monarch.persistence.controlplane.proto._

import scala.concurrent.duration._

/** Pure protobuf serializer for `ControlPlaneEvent` and `ControlPlaneState` (zero Java/Jackson, zero private keys).
  * Rejects unknown manifests, unknown schema versions, empty oneofs, and malformed scopes fail-closed.
  */
final class ControlPlaneSerializer(system: ExtendedActorSystem) extends SerializerWithStringManifest {
  import ControlPlaneSerializer._

  override def identifier: Int = Identifier

  override def manifest(o: AnyRef): String = o match {
    case _: ControlPlaneEvent => EventManifest
    case _: ControlPlaneState => StateManifest
    case other                => throw new IllegalArgumentException(s"Unsupported control plane type: ${other.getClass.getName}")
  }

  override def toBinary(o: AnyRef): Array[Byte] = o match {
    case ev: ControlPlaneEvent => eventToProto(ev).toByteArray
    case st: ControlPlaneState => stateToProto(st).toByteArray
    case other                 => throw new IllegalArgumentException(s"Unsupported control plane type: ${other.getClass.getName}")
  }

  override def fromBinary(bytes: Array[Byte], manifest: String): AnyRef = manifest match {
    case EventManifest => eventFromProto(ControlPlaneEventPO.parseFrom(bytes))
    case StateManifest => stateFromProto(ControlPlaneStatePO.parseFrom(bytes))
    case other         => throw new IllegalArgumentException(s"Unknown control plane manifest: $other")
  }
}

object ControlPlaneSerializer {
  val Identifier: Int      = 77102172
  val EventManifest: String = "CPE1"
  val StateManifest: String = "CPS1"
  val CurrentSchemaVersion  = 1

  private val ScopeSystem: Int    = 1
  private val ScopeWorkOrder: Int = 2
  private val ScopeLot: Int       = 3
  private val ScopeArea: Int      = 4

  private val TokenLot: Int     = 1
  private val TokenAreaOps: Int = 2

  private val FencePhysical: Int  = 1
  private val FenceExpired: Int   = 2
  private val FenceNoInFlight: Int = 3

  private val PhaseInitiated: Int = 1
  private val PhaseStuck: Int     = 2
  private val PhaseEscalated: Int = 3

  private val BpLevelRemind15m: Int    = 1
  private val BpLevelEscalated60m: Int = 2

  private val KindByName: Map[String, LifecycleCommandKind] =
    LifecycleCommandKind.all.map(k => k.name -> k).toMap

  def eventToProto(event: ControlPlaneEvent): ControlPlaneEventPO = {
    val arm = encodeRotationEvent(event).getOrElse(encodeGovernanceEvent(event))
    ControlPlaneEventPO(schemaVersion = CurrentSchemaVersion, event = arm)
  }

  private def encodeRotationEvent(event: ControlPlaneEvent): Option[ControlPlaneEventPO.Event] = {
    import ControlPlaneEvent._
    import ControlPlaneEventPO.Event
    event match {
      case e: RotationInitiated               => Some(Event.RotationInitiated(rotationInitiatedToProto(e)))
      case e: AreaRotationAckRecorded         => Some(Event.AreaRotationAckRecorded(CpAreaRotationAckRecordedPO(e.areaId.value, e.ackGeneration, e.atMillis)))
      case e: RotationStuckMarked             => Some(Event.RotationStuckMarked(CpRotationStuckMarkedPO(Some(scopeToProto(e.scope)), e.targetGeneration, e.pendingAreas.map(_.value).toVector.sorted, e.stuckAtMillis)))
      case e: RotationEscalated               => Some(Event.RotationEscalated(CpRotationEscalatedPO(Some(scopeToProto(e.scope)), e.targetGeneration, e.pendingAreas.map(_.value).toVector.sorted, e.escalatedAtMillis)))
      case e: RotationCommitted               => Some(Event.RotationCommitted(CpRotationCommittedPO(Some(scopeToProto(e.scope)), e.targetGeneration, e.ackedAreas.map(_.value).toVector.sorted, e.committedAtMillis)))
      case e: RotationSuperseded              => Some(Event.RotationSuperseded(rotationSupersededToProto(e)))
      case e: RotationBarrierUnlockedManually => Some(Event.RotationBarrierUnlockedManually(unlockedToProto(e)))
      case _                                  => None
    }
  }

  private def encodeGovernanceEvent(event: ControlPlaneEvent): ControlPlaneEventPO.Event = {
    import ControlPlaneEvent._
    import ControlPlaneEventPO.Event
    event match {
      case e: ExcludedAreaRejoined     => Event.ExcludedAreaRejoined(CpExcludedAreaRejoinedPO(e.areaId.value, e.syncedSystemGen, e.syncedAreaGen, e.rejoinedAtMillis))
      case e: TokenIssuedAudit         => Event.TokenIssuedAudit(CpTokenIssuedAuditPO(Some(auditToProto(e.audit))))
      case e: BreakpointPolicyUpserted => Event.BreakpointPolicyUpserted(CpBreakpointPolicyUpsertedPO(Some(ruleToProto(e.rule)), e.operatorId, e.reason, e.atMillis))
      case e: BreakpointPolicyRemoved  => Event.BreakpointPolicyRemoved(CpBreakpointPolicyRemovedPO(e.ruleId.value, e.operatorId, e.reason, e.atMillis))
      case e: BreakpointWaitEscalated =>
        Event.BreakpointWaitEscalated(
          CpBreakpointWaitEscalatedPO(
            workOrderId = e.workOrderId.value,
            lotId = e.lotId.value,
            primaryHoldId = e.primaryHoldId.value,
            targetNode = e.targetNode.value,
            level = bpLevelToProto(e.level),
            parkedAtMillis = e.parkedAtMillis,
            escalatedAtMillis = e.escalatedAtMillis
          )
        )
      case other => throw new IllegalArgumentException(s"Unexpected control plane event: $other")
    }
  }

  def eventFromProto(po: ControlPlaneEventPO): ControlPlaneEvent = {
    requireSchema(po.schemaVersion)
    decodeRotationEvent(po.event)
      .orElse(decodeAuditAndBreakpointEvent(po.event))
      .getOrElse(throw new IllegalArgumentException("control plane event with empty oneof"))
  }

  private def decodeRotationEvent(arm: ControlPlaneEventPO.Event): Option[ControlPlaneEvent] = {
    import ControlPlaneEvent._
    import ControlPlaneEventPO.Event
    arm match {
      case Event.RotationInitiated(p) =>
        Some(
          RotationInitiated(
            scope = scopeFromProto(requireOpt(p.scope, "scope")),
            targetGeneration = p.targetGeneration,
            expectedAreas = p.expectedAreas.map(AreaId.apply).toSet,
            maxIssuedExpiresAtMillis = p.maxIssuedExpiresAtMillis,
            operatorId = p.operatorId,
            reason = p.reason,
            initiatedAtMillis = p.initiatedAtMillis
          )
        )
      case Event.AreaRotationAckRecorded(p) =>
        Some(AreaRotationAckRecorded(AreaId(p.areaId), p.ackGeneration, p.atMillis))
      case Event.RotationStuckMarked(p) =>
        Some(
          RotationStuckMarked(
            scope = scopeFromProto(requireOpt(p.scope, "scope")),
            targetGeneration = p.targetGeneration,
            pendingAreas = p.pendingAreas.map(AreaId.apply).toSet,
            stuckAtMillis = p.stuckAtMillis
          )
        )
      case Event.RotationEscalated(p) =>
        Some(
          RotationEscalated(
            scope = scopeFromProto(requireOpt(p.scope, "scope")),
            targetGeneration = p.targetGeneration,
            pendingAreas = p.pendingAreas.map(AreaId.apply).toSet,
            escalatedAtMillis = p.escalatedAtMillis
          )
        )
      case Event.RotationCommitted(p) =>
        Some(
          RotationCommitted(
            scope = scopeFromProto(requireOpt(p.scope, "scope")),
            targetGeneration = p.targetGeneration,
            ackedAreas = p.ackedAreas.map(AreaId.apply).toSet,
            committedAtMillis = p.committedAtMillis
          )
        )
      case Event.RotationSuperseded(p) =>
        Some(
          RotationSuperseded(
            previousScope = scopeFromProto(requireOpt(p.previousScope, "previous_scope")),
            previousTargetGeneration = p.previousTargetGeneration,
            newScope = scopeFromProto(requireOpt(p.newScope, "new_scope")),
            newTargetGeneration = p.newTargetGeneration,
            expectedAreas = p.expectedAreas.map(AreaId.apply).toSet,
            operatorId = p.operatorId,
            reason = p.reason,
            supersededAtMillis = p.supersededAtMillis
          )
        )
      case Event.RotationBarrierUnlockedManually(p) =>
        Some(
          RotationBarrierUnlockedManually(
            scope = scopeFromProto(requireOpt(p.scope, "scope")),
            targetGeneration = p.targetGeneration,
            excludedAreas = p.excludedAreas.map(AreaId.apply).toSet,
            fenceConfirmation = fenceFromProto(requireOpt(p.fence, "fence")),
            operatorId = p.operatorId,
            reason = p.reason,
            unlockedAtMillis = p.unlockedAtMillis
          )
        )
      case _ => None
    }
  }

  private def decodeAuditAndBreakpointEvent(arm: ControlPlaneEventPO.Event): Option[ControlPlaneEvent] = {
    import ControlPlaneEvent._
    import ControlPlaneEventPO.Event
    arm match {
      case Event.ExcludedAreaRejoined(p) =>
        Some(ExcludedAreaRejoined(AreaId(p.areaId), p.syncedSystemGen, p.syncedAreaGen, p.rejoinedAtMillis))
      case Event.TokenIssuedAudit(p) =>
        Some(TokenIssuedAudit(auditFromProto(requireOpt(p.audit, "audit"))))
      case Event.BreakpointPolicyUpserted(p) =>
        Some(BreakpointPolicyUpserted(ruleFromProto(requireOpt(p.rule, "rule")), p.operatorId, p.reason, p.atMillis))
      case Event.BreakpointPolicyRemoved(p) =>
        Some(BreakpointPolicyRemoved(BreakpointRuleId(p.ruleId), p.operatorId, p.reason, p.atMillis))
      case Event.BreakpointWaitEscalated(p) =>
        Some(
          BreakpointWaitEscalated(
            workOrderId = WorkOrderId(p.workOrderId),
            lotId = LotId(p.lotId),
            primaryHoldId = HoldId(p.primaryHoldId),
            targetNode = NodeId(p.targetNode),
            level = bpLevelFromProto(p.level),
            parkedAtMillis = p.parkedAtMillis,
            escalatedAtMillis = p.escalatedAtMillis
          )
        )
      case _ => None
    }
  }

  def stateToProto(state: ControlPlaneState): ControlPlaneStatePO = {
    val auth   = state.ledger.authoritative
    val bounds = state.ledger.expiryBounds
    ControlPlaneStatePO(
      schemaVersion = CurrentSchemaVersion,
      controlPlaneId = state.controlPlaneId,
      systemGen = auth.system,
      workOrderGens = auth.workOrders.map { case (k, v) => k.value -> v },
      lotGens = auth.lots.map { case (k, v) => k.value -> v },
      areaGens = auth.areas.map { case (k, v) => k.value -> v },
      activeBarrier = state.barrierMeta.map(barrierMetaToProto),
      excludedAreas = state.ledger.excludedAreas.map(_.value).toVector.sorted,
      systemMaxExpiryMillis = bounds.systemMaxMillis,
      workOrderMaxExpiryMillis = bounds.workOrderMaxMillis.map { case (k, v) => k.value -> v },
      lotMaxExpiryEntries = bounds.lotMaxMillis.toVector
        .sortBy { case ((wo, lot), _) => (wo.value, lot.value) }
        .map { case ((wo, lot), ms) => CpLotExpiryEntryPO(wo.value, lot.value, ms) },
      areaMaxExpiryMillis = bounds.areaMaxMillis.map { case (k, v) => k.value -> v },
      unscopedLotMaxExpiryMillis = bounds.unscopedLotMaxMillis,
      breakpointRules = state.ledger.breakpointPolicy.rules.values.toVector.sortBy(_.ruleId.value).map(ruleToProto),
      recentTokenAudits = state.recentTokenAudits.map(auditToProto),
      maxTokenAuditRetained = state.maxTokenAuditRetained,
      breakpointWaitLevels = state.breakpointWaitLevels.toVector
        .sortBy { case (k, _) => (k.lotId.value, k.primaryHoldId.value) }
        .map { case (k, lvl) => CpBreakpointWaitLevelEntryPO(k.lotId.value, k.primaryHoldId.value, bpLevelToProto(lvl)) }
    )
  }

  def stateFromProto(po: ControlPlaneStatePO): ControlPlaneState = {
    requireSchema(po.schemaVersion)
    val auth = AuthoritativeGenerations(
      system = po.systemGen,
      workOrders = po.workOrderGens.map { case (k, v) => WorkOrderId(k) -> v },
      lots = po.lotGens.map { case (k, v) => LotId(k) -> v },
      areas = po.areaGens.map { case (k, v) => AreaId(k) -> v }
    )
    val barrierMeta = po.activeBarrier.map(barrierMetaFromProto)
    val bounds = TokenExpiryBounds(
      systemMaxMillis = po.systemMaxExpiryMillis,
      workOrderMaxMillis = po.workOrderMaxExpiryMillis.map { case (k, v) => WorkOrderId(k) -> v },
      lotMaxMillis = po.lotMaxExpiryEntries.map(e => (WorkOrderId(e.workOrderId), LotId(e.lotId)) -> e.maxExpiresAtMillis).toMap,
      areaMaxMillis = po.areaMaxExpiryMillis.map { case (k, v) => AreaId(k) -> v },
      unscopedLotMaxMillis = po.unscopedLotMaxExpiryMillis
    )
    val rules = po.breakpointRules.map(ruleFromProto).map(r => r.ruleId -> r).toMap
    val ledger = ControlPlaneLedger(
      authoritative = auth,
      activeBarrier = barrierMeta.map(_.barrier),
      breakpointPolicy = BreakpointPolicy(rules),
      excludedAreas = po.excludedAreas.map(AreaId.apply).toSet,
      expiryBounds = bounds
    )
    val retained = if (po.maxTokenAuditRetained > 0) po.maxTokenAuditRetained else 256
    val bpLevels = po.breakpointWaitLevels
      .map(e => BreakpointWaitKey(LotId(e.lotId), HoldId(e.primaryHoldId)) -> bpLevelFromProto(e.level))
      .toMap
    ControlPlaneState(
      controlPlaneId = po.controlPlaneId,
      ledger = ledger,
      barrierMeta = barrierMeta,
      recentTokenAudits = po.recentTokenAudits.map(auditFromProto).toVector,
      maxTokenAuditRetained = retained,
      breakpointWaitLevels = bpLevels
    )
  }

  private def rotationInitiatedToProto(e: ControlPlaneEvent.RotationInitiated): CpRotationInitiatedPO =
    CpRotationInitiatedPO(
      scope = Some(scopeToProto(e.scope)),
      targetGeneration = e.targetGeneration,
      expectedAreas = e.expectedAreas.map(_.value).toVector.sorted,
      maxIssuedExpiresAtMillis = e.maxIssuedExpiresAtMillis,
      operatorId = e.operatorId,
      reason = e.reason,
      initiatedAtMillis = e.initiatedAtMillis
    )

  private def rotationSupersededToProto(e: ControlPlaneEvent.RotationSuperseded): CpRotationSupersededPO =
    CpRotationSupersededPO(
      previousScope = Some(scopeToProto(e.previousScope)),
      previousTargetGeneration = e.previousTargetGeneration,
      newScope = Some(scopeToProto(e.newScope)),
      newTargetGeneration = e.newTargetGeneration,
      expectedAreas = e.expectedAreas.map(_.value).toVector.sorted,
      operatorId = e.operatorId,
      reason = e.reason,
      supersededAtMillis = e.supersededAtMillis
    )

  private def unlockedToProto(e: ControlPlaneEvent.RotationBarrierUnlockedManually): CpRotationBarrierUnlockedManuallyPO =
    CpRotationBarrierUnlockedManuallyPO(
      scope = Some(scopeToProto(e.scope)),
      targetGeneration = e.targetGeneration,
      excludedAreas = e.excludedAreas.map(_.value).toVector.sorted,
      fence = Some(fenceToProto(e.fenceConfirmation)),
      operatorId = e.operatorId,
      reason = e.reason,
      unlockedAtMillis = e.unlockedAtMillis
    )

  private def barrierMetaToProto(m: ActiveBarrierMetadata): CpActiveBarrierStatePO = {
    val phaseCode = m.barrier.phase match {
      case RotationPhase.RotationInitiated => PhaseInitiated
      case RotationPhase.RotationStuck     => PhaseStuck
      case RotationPhase.RotationEscalated => PhaseEscalated
      case RotationPhase.RotationCommitted =>
        throw new IllegalArgumentException("RotationCommitted cannot be serialized as an active barrier phase")
    }
    CpActiveBarrierStatePO(
      scope = Some(scopeToProto(m.barrier.scope)),
      targetGeneration = m.barrier.targetGeneration,
      expectedAreas = m.barrier.expectedAreas.map(_.value).toVector.sorted,
      ackedAreas = m.barrier.ackedAreas.map(_.value).toVector.sorted,
      phase = phaseCode,
      initiatedAtMillis = m.initiatedAtMillis,
      stuckAtMillis = m.stuckAtMillis,
      escalatedAtMillis = m.escalatedAtMillis,
      operatorId = m.operatorId,
      reason = m.reason
    )
  }

  private def barrierMetaFromProto(p: CpActiveBarrierStatePO): ActiveBarrierMetadata = {
    val phase = p.phase match {
      case PhaseInitiated => RotationPhase.RotationInitiated
      case PhaseStuck     => RotationPhase.RotationStuck
      case PhaseEscalated => RotationPhase.RotationEscalated
      case other          => throw new IllegalArgumentException(s"Unknown barrier phase code: $other")
    }
    val barrier = RotationBarrier(
      scope = scopeFromProto(requireOpt(p.scope, "scope")),
      targetGeneration = p.targetGeneration,
      expectedAreas = p.expectedAreas.map(AreaId.apply).toSet,
      ackedAreas = p.ackedAreas.map(AreaId.apply).toSet,
      phase = phase
    )
    ActiveBarrierMetadata(
      barrier = barrier,
      initiatedAtMillis = p.initiatedAtMillis,
      stuckAtMillis = p.stuckAtMillis,
      escalatedAtMillis = p.escalatedAtMillis,
      operatorId = p.operatorId,
      reason = p.reason
    )
  }

  private def scopeToProto(scope: RotationScope): CpRotationScopePO = scope match {
    case RotationScope.SystemScope        => CpRotationScopePO(kind = ScopeSystem)
    case RotationScope.WorkOrderScope(wo) => CpRotationScopePO(kind = ScopeWorkOrder, workOrderId = wo.value)
    case RotationScope.LotScope(wo, lot)  => CpRotationScopePO(kind = ScopeLot, workOrderId = wo.value, lotId = lot.value)
    case RotationScope.AreaScope(area)    => CpRotationScopePO(kind = ScopeArea, areaId = area.value)
  }

  private def scopeFromProto(po: CpRotationScopePO): RotationScope = po.kind match {
    case ScopeSystem    => RotationScope.SystemScope
    case ScopeWorkOrder => RotationScope.WorkOrderScope(WorkOrderId(po.workOrderId))
    case ScopeLot       => RotationScope.LotScope(WorkOrderId(po.workOrderId), LotId(po.lotId))
    case ScopeArea      => RotationScope.AreaScope(AreaId(po.areaId))
    case other          => throw new IllegalArgumentException(s"Unknown rotation scope kind: $other")
  }

  private def tokenScopeToProto(scope: TokenScope): CpTokenScopePO = scope match {
    case LotTokenScope(wo, lot, areaOpt) =>
      CpTokenScopePO(kind = TokenLot, workOrderId = wo.value, lotId = lot.value, areaId = areaOpt.map(_.value))
    case ops: AreaOpsTokenScope =>
      CpTokenScopePO(
        kind = TokenAreaOps,
        areaId = Some(ops.areaId.value),
        purpose = ops.purpose,
        allowedActions = ops.allowedActions.map(_.name).toVector.sorted,
        maxTtlMillis = ops.maxTtl.toMillis
      )
  }

  private def tokenScopeFromProto(po: CpTokenScopePO): TokenScope = po.kind match {
    case TokenLot =>
      LotTokenScope(WorkOrderId(po.workOrderId), LotId(po.lotId), po.areaId.map(AreaId.apply))
    case TokenAreaOps =>
      val actions = po.allowedActions.map { name =>
        KindByName.getOrElse(name, throw new IllegalArgumentException(s"Unknown lifecycle command kind: $name"))
      }.toSet
      AreaOpsTokenScope
        .create(AreaId(requireOpt(po.areaId, "area_id")), po.purpose, actions, po.maxTtlMillis.millis)
        .fold(c => throw new IllegalArgumentException(c.businessCode), identity)
    case other =>
      throw new IllegalArgumentException(s"Unknown token scope kind: $other")
  }

  private def auditToProto(a: TokenAuditRecord): CpTokenAuditRecordPO =
    CpTokenAuditRecordPO(
      tokenFingerprintSha256 = a.tokenFingerprintSha256,
      issuerId = a.issuerId,
      keyId = a.keyId,
      scope = Some(tokenScopeToProto(a.scope)),
      generations = Some(CpTokenGenerationsPO(a.generations.system, a.generations.workOrder, a.generations.lot, a.generations.area)),
      expiresAtMillis = a.expiresAtMillis,
      issuedAtMillis = a.issuedAtMillis,
      operatorId = a.operatorId,
      reason = a.reason
    )

  private def auditFromProto(po: CpTokenAuditRecordPO): TokenAuditRecord = {
    val g = requireOpt(po.generations, "generations")
    TokenAuditRecord(
      tokenFingerprintSha256 = po.tokenFingerprintSha256,
      issuerId = po.issuerId,
      keyId = po.keyId,
      scope = tokenScopeFromProto(requireOpt(po.scope, "scope")),
      generations = TokenGenerations(g.system, g.workOrder, g.lot, g.area),
      expiresAtMillis = po.expiresAtMillis,
      issuedAtMillis = po.issuedAtMillis,
      operatorId = po.operatorId,
      reason = po.reason
    )
  }

  private def fenceToProto(f: BarrierFenceConfirmation): CpFenceConfirmationPO = f match {
    case BarrierFenceConfirmation.PhysicalIsolation(ref)               => CpFenceConfirmationPO(FencePhysical, ref)
    case BarrierFenceConfirmation.OldTokensExpired(ref)                => CpFenceConfirmationPO(FenceExpired, ref)
    case BarrierFenceConfirmation.ConfirmedNoInFlightAcceptedRisk(ref) => CpFenceConfirmationPO(FenceNoInFlight, ref)
  }

  private def fenceFromProto(po: CpFenceConfirmationPO): BarrierFenceConfirmation = po.kind match {
    case FencePhysical   => BarrierFenceConfirmation.PhysicalIsolation(po.evidenceRef)
    case FenceExpired    => BarrierFenceConfirmation.OldTokensExpired(po.evidenceRef)
    case FenceNoInFlight => BarrierFenceConfirmation.ConfirmedNoInFlightAcceptedRisk(po.evidenceRef)
    case other           => throw new IllegalArgumentException(s"Unknown fence confirmation kind: $other")
  }

  private def ruleToProto(rule: BreakpointRule): CpBreakpointRulePO = rule.scope match {
    case s: BreakpointScope.LotNodesScope =>
      CpBreakpointRulePO(
        ruleId = rule.ruleId.value,
        workOrderId = s.workOrderId.value,
        lotIds = s.lotIds.map(_.value).toVector.sorted,
        targetNodes = s.targetNodes.map(_.value).toVector.sorted,
        attribution = Some(
          CpJudgeAttributionPO(
            judgeId = rule.attribution.judgeId.value,
            ruleVersion = rule.attribution.ruleVersion.value,
            reasonCode = rule.attribution.reasonCode.value
          )
        ),
        createdAtMillis = rule.createdAtMillis
      )
  }

  private def ruleFromProto(po: CpBreakpointRulePO): BreakpointRule = {
    val scope = BreakpointScope.LotNodesScope
      .create(
        WorkOrderId(po.workOrderId),
        po.lotIds.map(LotId.apply).toSet,
        po.targetNodes.map(NodeId.apply).toSet
      )
      .fold(c => throw new IllegalArgumentException(c.businessCode), identity)
    val attrPo = requireOpt(po.attribution, "attribution")
    BreakpointRule(
      ruleId = BreakpointRuleId(po.ruleId),
      scope = scope,
      attribution = JudgeAttribution(JudgeId(attrPo.judgeId), RuleVersion(attrPo.ruleVersion), ReasonCode(attrPo.reasonCode)),
      createdAtMillis = po.createdAtMillis
    )
  }

  private def bpLevelToProto(level: BreakpointWaitEscalationLevel): Int = level match {
    case BreakpointWaitEscalationLevel.Remind15m    => BpLevelRemind15m
    case BreakpointWaitEscalationLevel.Escalated60m => BpLevelEscalated60m
    case BreakpointWaitEscalationLevel.None =>
      throw new IllegalArgumentException("BreakpointWaitEscalationLevel.None cannot be serialized as an escalation level")
  }

  private def bpLevelFromProto(code: Int): BreakpointWaitEscalationLevel = code match {
    case BpLevelRemind15m    => BreakpointWaitEscalationLevel.Remind15m
    case BpLevelEscalated60m => BreakpointWaitEscalationLevel.Escalated60m
    case other               => throw new IllegalArgumentException(s"Unknown breakpoint wait escalation level code: $other")
  }

  private def requireSchema(version: Int): Unit =
    if (version != CurrentSchemaVersion) {
      throw new IllegalArgumentException(s"Unsupported control plane schema version: $version")
    }

  private def requireOpt[A](opt: Option[A], field: String): A =
    opt.getOrElse(throw new IllegalArgumentException(s"Missing required protobuf field: $field"))
}

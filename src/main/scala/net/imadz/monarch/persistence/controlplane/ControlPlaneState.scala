package net.imadz.monarch.persistence.controlplane

import net.imadz.monarch.domain._

import java.time.Instant

/** Sealed journal event hierarchy for `ControlPlaneActor` (strictly 1:1 with P0 §2 rows 52-63: all 12 ControlPlane events
  * including Wave 2b1 `cp.BreakpointWaitEscalated.v1`).
  * ZERO private keys and ZERO raw token strings ever enter any event.
  */
sealed trait ControlPlaneEvent

object ControlPlaneEvent {

  final case class RotationInitiated(
      scope: RotationScope,
      targetGeneration: Long,
      expectedAreas: Set[AreaId],
      maxIssuedExpiresAtMillis: Long,
      operatorId: String,
      reason: String,
      initiatedAtMillis: Long
  ) extends ControlPlaneEvent

  final case class AreaRotationAckRecorded(
      areaId: AreaId,
      ackGeneration: Long,
      atMillis: Long
  ) extends ControlPlaneEvent

  final case class RotationStuckMarked(
      scope: RotationScope,
      targetGeneration: Long,
      pendingAreas: Set[AreaId],
      stuckAtMillis: Long
  ) extends ControlPlaneEvent

  final case class RotationEscalated(
      scope: RotationScope,
      targetGeneration: Long,
      pendingAreas: Set[AreaId],
      escalatedAtMillis: Long
  ) extends ControlPlaneEvent

  final case class RotationCommitted(
      scope: RotationScope,
      targetGeneration: Long,
      ackedAreas: Set[AreaId],
      committedAtMillis: Long
  ) extends ControlPlaneEvent

  final case class RotationSuperseded(
      previousScope: RotationScope,
      previousTargetGeneration: Long,
      newScope: RotationScope,
      newTargetGeneration: Long,
      expectedAreas: Set[AreaId],
      operatorId: String,
      reason: String,
      supersededAtMillis: Long
  ) extends ControlPlaneEvent

  final case class RotationBarrierUnlockedManually(
      scope: RotationScope,
      targetGeneration: Long,
      excludedAreas: Set[AreaId],
      fenceConfirmation: BarrierFenceConfirmation,
      operatorId: String,
      reason: String,
      unlockedAtMillis: Long
  ) extends ControlPlaneEvent

  final case class ExcludedAreaRejoined(
      areaId: AreaId,
      syncedSystemGen: Long,
      syncedAreaGen: Long,
      rejoinedAtMillis: Long
  ) extends ControlPlaneEvent

  final case class TokenIssuedAudit(
      audit: TokenAuditRecord
  ) extends ControlPlaneEvent

  final case class BreakpointPolicyUpserted(
      rule: BreakpointRule,
      operatorId: String,
      reason: String,
      atMillis: Long
  ) extends ControlPlaneEvent

  final case class BreakpointPolicyRemoved(
      ruleId: BreakpointRuleId,
      operatorId: String,
      reason: String,
      atMillis: Long
  ) extends ControlPlaneEvent

  final case class BreakpointWaitEscalated(
      workOrderId: WorkOrderId,
      lotId: LotId,
      primaryHoldId: HoldId,
      targetNode: NodeId,
      level: BreakpointWaitEscalationLevel,
      parkedAtMillis: Long,
      escalatedAtMillis: Long
  ) extends ControlPlaneEvent
}

/** Pure immutable event-sourced state wrapping `monarch-core` `ControlPlaneLedger`. */
final case class ControlPlaneState(
    controlPlaneId: String,
    ledger: ControlPlaneLedger = ControlPlaneLedger(),
    barrierMeta: Option[ActiveBarrierMetadata] = None,
    recentTokenAudits: Vector[TokenAuditRecord] = Vector.empty,
    maxTokenAuditRetained: Int = 256,
    breakpointWaitLevels: Map[BreakpointWaitKey, BreakpointWaitEscalationLevel] = Map.empty
) {
  import ControlPlaneEvent._

  def toView(
      barrierDriverActive: Boolean,
      breakpointWaits: Vector[BreakpointWaitEntryView] = Vector.empty
  ): ControlPlaneView =
    ControlPlaneView(
      controlPlaneId = controlPlaneId,
      authoritative = ledger.authoritative,
      activeBarrier = barrierMeta,
      excludedAreas = ledger.excludedAreas,
      expiryBounds = ledger.expiryBounds,
      breakpointPolicy = ledger.breakpointPolicy,
      recentTokenAudits = recentTokenAudits,
      barrierDriverActive = barrierDriverActive,
      breakpointWaits = breakpointWaits,
      durableBreakpointWaitLevels = breakpointWaitLevels
    )

  def applyEvent(event: ControlPlaneEvent): ControlPlaneState =
    applyRotationEvent(event).getOrElse(applyGovernanceEvent(event))

  private def applyRotationEvent(event: ControlPlaneEvent): Option[ControlPlaneState] = event match {
    case e: RotationInitiated               => Some(applyRotationInitiated(e))
    case e: AreaRotationAckRecorded         => Some(applyAreaAck(e))
    case e: RotationStuckMarked             => Some(applyRotationStuck(e))
    case e: RotationEscalated               => Some(applyRotationEscalated(e))
    case e: RotationCommitted               => Some(applyRotationCommitted(e))
    case e: RotationSuperseded              => Some(applyRotationSuperseded(e))
    case e: RotationBarrierUnlockedManually => Some(applyBarrierUnlocked(e))
    case _                                  => None
  }

  private def applyGovernanceEvent(event: ControlPlaneEvent): ControlPlaneState = event match {
    case e: ExcludedAreaRejoined     => applyExcludedRejoined(e)
    case e: TokenIssuedAudit         => applyTokenIssuedAudit(e)
    case e: BreakpointPolicyUpserted => applyBreakpointUpserted(e)
    case e: BreakpointPolicyRemoved  => applyBreakpointRemoved(e)
    case e: BreakpointWaitEscalated  => applyBreakpointWaitEscalated(e)
    case _                           => this
  }

  private def applyRotationInitiated(ev: RotationInitiated): ControlPlaneState = {
    val barrier = RotationBarrier(
      scope = ev.scope,
      targetGeneration = ev.targetGeneration,
      expectedAreas = ev.expectedAreas,
      ackedAreas = Set.empty,
      phase = RotationPhase.RotationInitiated
    )
    val meta = ActiveBarrierMetadata(
      barrier = barrier,
      initiatedAtMillis = ev.initiatedAtMillis,
      stuckAtMillis = None,
      escalatedAtMillis = None,
      operatorId = ev.operatorId,
      reason = ev.reason
    )
    copy(ledger = ledger.copy(activeBarrier = Some(barrier)), barrierMeta = Some(meta))
  }

  private def applyAreaAck(ev: AreaRotationAckRecorded): ControlPlaneState =
    barrierMeta match {
      case None => this
      case Some(meta) =>
        val nextBarrier = meta.barrier.copy(ackedAreas = meta.barrier.ackedAreas + ev.areaId)
        copy(
          ledger = ledger.copy(activeBarrier = Some(nextBarrier)),
          barrierMeta = Some(meta.copy(barrier = nextBarrier))
        )
    }

  private def applyRotationStuck(ev: RotationStuckMarked): ControlPlaneState =
    barrierMeta match {
      case None => this
      case Some(meta) =>
        val nextBarrier = meta.barrier.copy(phase = RotationPhase.RotationStuck)
        val nextMeta    = meta.copy(barrier = nextBarrier, stuckAtMillis = Some(ev.stuckAtMillis))
        copy(ledger = ledger.copy(activeBarrier = Some(nextBarrier)), barrierMeta = Some(nextMeta))
    }

  private def applyRotationEscalated(ev: RotationEscalated): ControlPlaneState =
    barrierMeta match {
      case None => this
      case Some(meta) =>
        val nextBarrier = meta.barrier.copy(phase = RotationPhase.RotationEscalated)
        val nextMeta    = meta.copy(barrier = nextBarrier, escalatedAtMillis = Some(ev.escalatedAtMillis))
        copy(ledger = ledger.copy(activeBarrier = Some(nextBarrier)), barrierMeta = Some(nextMeta))
    }

  private def applyRotationCommitted(ev: RotationCommitted): ControlPlaneState = {
    val nextAuth = ledger.authoritative.applyUpdated(AuthoritativeGenerationUpdated(ev.scope, ev.targetGeneration))
    copy(
      ledger = ledger.copy(authoritative = nextAuth, activeBarrier = None),
      barrierMeta = None
    )
  }

  private def applyRotationSuperseded(ev: RotationSuperseded): ControlPlaneState = {
    val nextBarrier = RotationBarrier(
      scope = ev.newScope,
      targetGeneration = ev.newTargetGeneration,
      expectedAreas = ev.expectedAreas,
      ackedAreas = Set.empty,
      phase = RotationPhase.RotationInitiated
    )
    val nextMeta = ActiveBarrierMetadata(
      barrier = nextBarrier,
      initiatedAtMillis = ev.supersededAtMillis,
      stuckAtMillis = None,
      escalatedAtMillis = None,
      operatorId = ev.operatorId,
      reason = ev.reason
    )
    copy(ledger = ledger.copy(activeBarrier = Some(nextBarrier)), barrierMeta = Some(nextMeta))
  }

  private def applyBarrierUnlocked(ev: RotationBarrierUnlockedManually): ControlPlaneState = {
    val nextAuth = ledger.authoritative.applyUpdated(AuthoritativeGenerationUpdated(ev.scope, ev.targetGeneration))
    val nextExcl = ledger.excludedAreas ++ ev.excludedAreas
    copy(
      ledger = ledger.copy(authoritative = nextAuth, activeBarrier = None, excludedAreas = nextExcl),
      barrierMeta = None
    )
  }

  private def applyExcludedRejoined(ev: ExcludedAreaRejoined): ControlPlaneState =
    copy(ledger = ledger.copy(excludedAreas = ledger.excludedAreas - ev.areaId))

  private def applyTokenIssuedAudit(ev: TokenIssuedAudit): ControlPlaneState = {
    val nextBounds = ledger.expiryBounds.record(ev.audit.scope, Instant.ofEpochMilli(ev.audit.expiresAtMillis))
    val trimmed    = (recentTokenAudits :+ ev.audit).takeRight(maxTokenAuditRetained)
    copy(ledger = ledger.copy(expiryBounds = nextBounds), recentTokenAudits = trimmed)
  }

  private def applyBreakpointUpserted(ev: BreakpointPolicyUpserted): ControlPlaneState =
    copy(ledger = ledger.upsertBreakpointRule(ev.rule))

  private def applyBreakpointRemoved(ev: BreakpointPolicyRemoved): ControlPlaneState =
    copy(ledger = ledger.removeBreakpointRule(ev.ruleId))

  private def applyBreakpointWaitEscalated(ev: BreakpointWaitEscalated): ControlPlaneState =
    copy(breakpointWaitLevels = breakpointWaitLevels.updated(BreakpointWaitKey(ev.lotId, ev.primaryHoldId), ev.level))
}

object ControlPlaneState {
  def empty(controlPlaneId: String, maxTokenAuditRetained: Int): ControlPlaneState =
    ControlPlaneState(controlPlaneId = controlPlaneId, maxTokenAuditRetained = maxTokenAuditRetained)
}

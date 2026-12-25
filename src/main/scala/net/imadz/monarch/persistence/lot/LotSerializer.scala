package net.imadz.monarch.persistence.lot

import akka.actor.ExtendedActorSystem
import akka.serialization.SerializerWithStringManifest
import net.imadz.monarch.domain._
import net.imadz.monarch.persistence.lot.proto._

import java.time.Instant
import scala.concurrent.duration._

/** Pure protobuf serializer for `LotEvent` and `LotState` (zero Java/Jackson serialization).
  * Rejects unknown manifests, unknown schema versions, empty oneofs, and invalid enum codes fail-closed.
  */
final class LotSerializer(system: ExtendedActorSystem) extends SerializerWithStringManifest {
  import LotSerializer._

  override def identifier: Int = Identifier

  override def manifest(o: AnyRef): String = o match {
    case _: LotEvent => EventManifest
    case _: LotState => StateManifest
    case other       => throw new IllegalArgumentException(s"Unsupported lot type: ${other.getClass.getName}")
  }

  override def toBinary(o: AnyRef): Array[Byte] = o match {
    case ev: LotEvent => eventToProto(ev).toByteArray
    case st: LotState => stateToProto(st).toByteArray
    case other        => throw new IllegalArgumentException(s"Unsupported lot type: ${other.getClass.getName}")
  }

  override def fromBinary(bytes: Array[Byte], manifest: String): AnyRef = manifest match {
    case EventManifest => eventFromProto(LotEventPO.parseFrom(bytes))
    case StateManifest => stateFromProto(LotStatePO.parseFrom(bytes))
    case other         => throw new IllegalArgumentException(s"Unknown lot manifest: $other")
  }
}

object LotSerializer {
  val Identifier: Int       = 77102176
  val EventManifest: String = "LE1"
  val StateManifest: String = "LS1"
  val CurrentSchemaVersion  = 1

  private val PhaseUninitialized: Int = 1
  private val PhaseActive: Int        = 2
  private val PhaseTerminal: Int      = 3

  private val ScopeLot: Int     = 1
  private val ScopeAreaOps: Int = 2

  private val SettlementSucceeded: Int = 1
  private val SettlementFailed: Int    = 2
  private val SettlementUncertain: Int = 3

  private val KindByName: Map[String, LifecycleCommandKind] =
    LifecycleCommandKind.all.map(k => k.name -> k).toMap

  def eventToProto(event: LotEvent): LotEventPO = {
    val arm = encodeFlowEvent(event)
      .orElse(encodeControlEvent(event))
      .getOrElse(encodeTopologyEvent(event))
    LotEventPO(schemaVersion = CurrentSchemaVersion, event = arm)
  }

  private def encodeFlowEvent(event: LotEvent): Option[LotEventPO.Event] = {
    import LotEvent._
    import LotEventPO.Event
    event match {
      case e: LotInitialized =>
        Some(
          Event.LotInitialized(
            LotInitializedPO(
              originalLotId = e.originalLotId.value,
              lotId = e.lotId.value,
              workOrderId = e.workOrderId.value,
              totalItems = e.totalItems,
              totalAmountMinor = e.totalAmountMinor,
              entryNodeId = e.entryNodeId.value,
              rootExecutionTokenId = e.rootExecutionTokenId.value,
              token = Some(tokenToProto(e.token)),
              envelopeMaxBytes = e.envelopeMaxBytes,
              idempotencyWindowSize = e.idempotencyWindowSize,
              initializedAtMillis = e.initializedAtMillis
            )
          )
        )
      case e: ProcessBatchDispatched =>
        Some(
          Event.ProcessBatchDispatched(
            LotProcessBatchDispatchedPO(
              processBatchId = e.processBatchId.value,
              nodeId = e.nodeId.value,
              executionTokenId = e.executionTokenId.value,
              itemCount = e.itemCount,
              amountMinor = e.amountMinor,
              isDecisionPoint = e.isDecisionPoint,
              countsTowardConservation = e.countsTowardConservation,
              dispatchedAtMillis = e.dispatchedAtMillis
            )
          )
        )
      case e: FeedbackSettled =>
        Some(
          Event.FeedbackSettled(
            LotFeedbackSettledPO(
              feedbackId = e.feedbackId.value,
              processBatchId = e.processBatchId.map(_.value),
              nodeId = e.nodeId.value,
              settlementClass = settlementToProto(e.settlementClass),
              itemCount = e.itemCount,
              amountMinor = e.amountMinor,
              fromManualDisposition = e.fromManualDisposition,
              clearsDecisionTracking = e.clearsDecisionTracking,
              closesLotTerminal = e.closesLotTerminal,
              settledAtMillis = e.settledAtMillis,
              isTerminalSettlement = e.isTerminalSettlement
            )
          )
        )
      case e: LotHeld =>
        Some(
          Event.LotHeld(
            LotHeldPO(
              hold = Some(holdToProto(e.hold)),
              marksDecisionTimedOut = e.marksDecisionTimedOut,
              heldAtMillis = e.heldAtMillis
            )
          )
        )
      case e: LotHoldReleased =>
        Some(
          Event.LotHoldReleased(
            LotHoldReleasedPO(
              holdId = e.holdId.value,
              isBreakpointRelease = e.isBreakpointRelease,
              armStepToNextOutcome = e.armStepToNextOutcome,
              closesLotTerminal = e.closesLotTerminal,
              releasedAtMillis = e.releasedAtMillis
            )
          )
        )
      case _ => None
    }
  }

  private def encodeControlEvent(event: LotEvent): Option[LotEventPO.Event] = {
    import LotEvent._
    import LotEventPO.Event
    event match {
      case e: BreakpointDispatchParked =>
        Some(
          Event.BreakpointDispatchParked(
            LotBreakpointDispatchParkedPO(
              pending = Some(pendingToProto(e.pending)),
              breakpointHolds = e.breakpointHolds.map(holdToProto),
              disarmsStepToNextOutcome = e.disarmsStepToNextOutcome,
              fromUncertainRework = e.fromUncertainRework,
              parkedAtMillis = e.parkedAtMillis
            )
          )
        )
      case e: BreakpointDispatchReleased =>
        Some(
          Event.BreakpointDispatchReleased(
            LotBreakpointDispatchReleasedPO(
              releasedPrimaryHoldIds = e.releasedPrimaryHoldIds.map(_.value),
              releasedItems = e.releasedItems,
              releasedAmountMinor = e.releasedAmountMinor,
              releasedAtMillis = e.releasedAtMillis
            )
          )
        )
      case e: BreakpointDispositionApplied =>
        Some(
          Event.BreakpointDispositionApplied(
            LotBreakpointDispositionAppliedPO(
              holdId = e.holdId.value,
              clearedHoldIds = e.clearedHoldIds.map(_.value),
              countsTowardConservation = e.countsTowardConservation,
              isTerminalOutcome = e.isTerminalOutcome,
              itemCount = e.itemCount,
              amountMinor = e.amountMinor,
              closesLotTerminal = e.closesLotTerminal,
              attribution = Some(attributionToProto(e.attribution)),
              appliedAtMillis = e.appliedAtMillis,
              targetNodeId = e.targetNodeId.map(_.value)
            )
          )
        )
      case e: LotTokenAwaitingMarked =>
        Some(Event.LotTokenAwaitingMarked(LotTokenAwaitingMarkedPO(markedAtMillis = e.markedAtMillis)))
      case e: LotTokenUpdated =>
        Some(
          Event.LotTokenUpdated(
            LotTokenUpdatedPO(
              token = Some(tokenToProto(e.token)),
              closesLotTerminal = e.closesLotTerminal,
              updatedAtMillis = e.updatedAtMillis
            )
          )
        )
      case _ => None
    }
  }

  private def encodeTopologyEvent(event: LotEvent): LotEventPO.Event = {
    import LotEvent._
    import LotEventPO.Event
    event match {
      case e: LotSplit =>
        Event.LotSplit(
          LotSplitPO(
            parentBranchId = e.parentBranchId.value,
            childBranchIds = e.childBranchIds.map(_.value),
            forkId = e.forkId.value,
            itemCount = e.itemCount,
            amountMinor = e.amountMinor,
            countsTowardConservation = e.countsTowardConservation,
            addedBranches = e.addedBranches,
            occurredAtMillis = e.occurredAtMillis
          )
        )
      case e: LotJoined =>
        Event.LotJoined(
          LotJoinedPO(
            sourceBranchIds = e.sourceBranchIds.map(_.value),
            targetBranchId = e.targetBranchId.value,
            conservedItems = e.conservedItems,
            conservedAmountMinor = e.conservedAmountMinor,
            closesLotTerminal = e.closesLotTerminal,
            joinedAtMillis = e.joinedAtMillis
          )
        )
      case e: LotJoinWaitRecorded =>
        Event.LotJoinWaitRecorded(
          LotJoinWaitRecordedPO(
            forkId = e.forkId.value,
            waitingBranchIds = e.waitingBranchIds.map(_.value),
            enteredWaitAtMillis = e.enteredWaitAtMillis
          )
        )
      case e: LotReworkLooped =>
        Event.LotReworkLooped(
          LotReworkLoopedPO(
            fromNodeId = e.fromNodeId.value,
            toNodeId = e.toNodeId.value,
            attemptNo = e.attemptNo,
            itemCount = e.itemCount,
            amountMinor = e.amountMinor,
            occurredAtMillis = e.occurredAtMillis
          )
        )
      case other =>
        throw new IllegalArgumentException(s"Unsupported lot event: ${other.getClass.getName}")
    }
  }

  def eventFromProto(po: LotEventPO): LotEvent = {
    requireSchema(po.schemaVersion)
    decodeFlowEvent(po.event)
      .orElse(decodeControlEvent(po.event))
      .getOrElse(decodeTopologyEvent(po.event))
  }

  private def decodeFlowEvent(event: LotEventPO.Event): Option[LotEvent] = {
    import LotEvent._
    import LotEventPO.Event
    event match {
      case Event.LotInitialized(p) =>
        Some(
          LotInitialized(
            originalLotId = OriginalLotId(p.originalLotId),
            lotId = LotId(p.lotId),
            workOrderId = WorkOrderId(p.workOrderId),
            totalItems = p.totalItems,
            totalAmountMinor = p.totalAmountMinor,
            entryNodeId = NodeId(p.entryNodeId),
            rootExecutionTokenId = ExecutionTokenId(p.rootExecutionTokenId),
            token = tokenFromProto(requireOpt(p.token, "token")),
            envelopeMaxBytes = p.envelopeMaxBytes,
            idempotencyWindowSize = p.idempotencyWindowSize,
            initializedAtMillis = p.initializedAtMillis
          )
        )
      case Event.ProcessBatchDispatched(p) =>
        Some(
          ProcessBatchDispatched(
            processBatchId = ProcessBatchId(p.processBatchId),
            nodeId = NodeId(p.nodeId),
            executionTokenId = ExecutionTokenId(p.executionTokenId),
            itemCount = p.itemCount,
            amountMinor = p.amountMinor,
            isDecisionPoint = p.isDecisionPoint,
            countsTowardConservation = p.countsTowardConservation,
            dispatchedAtMillis = p.dispatchedAtMillis
          )
        )
      case Event.FeedbackSettled(p) =>
        Some(
          FeedbackSettled(
            feedbackId = FeedbackId(p.feedbackId),
            processBatchId = p.processBatchId.map(ProcessBatchId.apply),
            nodeId = NodeId(p.nodeId),
            settlementClass = settlementFromProto(p.settlementClass),
            itemCount = p.itemCount,
            amountMinor = p.amountMinor,
            fromManualDisposition = p.fromManualDisposition,
            clearsDecisionTracking = p.clearsDecisionTracking,
            closesLotTerminal = p.closesLotTerminal,
            settledAtMillis = p.settledAtMillis,
            isTerminalSettlement = p.isTerminalSettlement
          )
        )
      case Event.LotHeld(p) =>
        Some(
          LotHeld(
            hold = holdFromProto(requireOpt(p.hold, "hold")),
            marksDecisionTimedOut = p.marksDecisionTimedOut,
            heldAtMillis = p.heldAtMillis
          )
        )
      case Event.LotHoldReleased(p) =>
        Some(
          LotHoldReleased(
            holdId = HoldId(p.holdId),
            isBreakpointRelease = p.isBreakpointRelease,
            armStepToNextOutcome = p.armStepToNextOutcome,
            closesLotTerminal = p.closesLotTerminal,
            releasedAtMillis = p.releasedAtMillis
          )
        )
      case _ => None
    }
  }

  private def decodeControlEvent(event: LotEventPO.Event): Option[LotEvent] = {
    import LotEvent._
    import LotEventPO.Event
    event match {
      case Event.BreakpointDispatchParked(p) =>
        Some(
          BreakpointDispatchParked(
            pending = pendingFromProto(requireOpt(p.pending, "pending")),
            breakpointHolds = p.breakpointHolds.map(holdFromProto).toVector,
            disarmsStepToNextOutcome = p.disarmsStepToNextOutcome,
            fromUncertainRework = p.fromUncertainRework,
            parkedAtMillis = p.parkedAtMillis
          )
        )
      case Event.BreakpointDispatchReleased(p) =>
        Some(
          BreakpointDispatchReleased(
            releasedPrimaryHoldIds = p.releasedPrimaryHoldIds.map(HoldId.apply).toVector,
            releasedItems = p.releasedItems,
            releasedAmountMinor = p.releasedAmountMinor,
            releasedAtMillis = p.releasedAtMillis
          )
        )
      case Event.BreakpointDispositionApplied(p) =>
        Some(
          BreakpointDispositionApplied(
            holdId = HoldId(p.holdId),
            clearedHoldIds = p.clearedHoldIds.map(HoldId.apply).toVector,
            countsTowardConservation = p.countsTowardConservation,
            isTerminalOutcome = p.isTerminalOutcome,
            itemCount = p.itemCount,
            amountMinor = p.amountMinor,
            closesLotTerminal = p.closesLotTerminal,
            attribution = attributionFromProto(requireOpt(p.attribution, "attribution")),
            appliedAtMillis = p.appliedAtMillis,
            targetNodeId = p.targetNodeId.map(NodeId.apply)
          )
        )
      case Event.LotTokenAwaitingMarked(p) =>
        Some(LotTokenAwaitingMarked(markedAtMillis = p.markedAtMillis))
      case Event.LotTokenUpdated(p) =>
        Some(
          LotTokenUpdated(
            token = tokenFromProto(requireOpt(p.token, "token")),
            closesLotTerminal = p.closesLotTerminal,
            updatedAtMillis = p.updatedAtMillis
          )
        )
      case _ => None
    }
  }

  private def decodeTopologyEvent(event: LotEventPO.Event): LotEvent = {
    import LotEvent._
    import LotEventPO.Event
    event match {
      case Event.LotSplit(p) =>
        LotSplit(
          parentBranchId = BranchId(p.parentBranchId),
          childBranchIds = p.childBranchIds.map(BranchId.apply).toVector,
          forkId = ForkId(p.forkId),
          itemCount = p.itemCount,
          amountMinor = p.amountMinor,
          countsTowardConservation = p.countsTowardConservation,
          addedBranches = p.addedBranches,
          occurredAtMillis = p.occurredAtMillis
        )
      case Event.LotJoined(p) =>
        LotJoined(
          sourceBranchIds = p.sourceBranchIds.map(BranchId.apply).toVector,
          targetBranchId = BranchId(p.targetBranchId),
          conservedItems = p.conservedItems,
          conservedAmountMinor = p.conservedAmountMinor,
          closesLotTerminal = p.closesLotTerminal,
          joinedAtMillis = p.joinedAtMillis
        )
      case Event.LotJoinWaitRecorded(p) =>
        LotJoinWaitRecorded(
          forkId = ForkId(p.forkId),
          waitingBranchIds = p.waitingBranchIds.map(BranchId.apply).toVector,
          enteredWaitAtMillis = p.enteredWaitAtMillis
        )
      case Event.LotReworkLooped(p) =>
        LotReworkLooped(
          fromNodeId = NodeId(p.fromNodeId),
          toNodeId = NodeId(p.toNodeId),
          attemptNo = p.attemptNo,
          itemCount = p.itemCount,
          amountMinor = p.amountMinor,
          occurredAtMillis = p.occurredAtMillis
        )
      case _ =>
        throw new IllegalArgumentException("lot event with empty oneof")
    }
  }

  def stateToProto(state: LotState): LotStatePO =
    LotStatePO(
      schemaVersion = CurrentSchemaVersion,
      originalLotId = state.originalLotId.value,
      lotId = state.lotId.value,
      workOrderId = state.workOrderId.value,
      lotPhase = phaseToProto(state.lotPhase),
      totalItems = state.totalItems,
      totalAmountMinor = state.totalAmountMinor,
      completedItems = state.completedItems,
      completedAmountMinor = state.completedAmountMinor,
      failedItems = state.failedItems,
      failedAmountMinor = state.failedAmountMinor,
      uncertainItems = state.uncertainItems,
      uncertainAmountMinor = state.uncertainAmountMinor,
      inFlightBatches = state.inFlightBatches.values.toVector.sortBy(_.processBatchId.value).map(inFlightToProto),
      activeExecutionTokenIds = state.activeExecutionTokenIds.map(_.value).toVector.sorted,
      token = state.token.map(tokenToProto),
      awaitingToken = state.awaitingToken,
      activeHolds = state.activeHolds.values.toVector.sortBy(_.holdId.value).map(holdToProto),
      pendingDispatches = state.pendingDispatches.values.toVector.sortBy(_.primaryHoldId.value).map(pendingToProto),
      historyEntries = state.historySummary.entries.toVector.sortBy(_._1.value).map { case (nid, ns) => nodeSummaryToProto(nid, ns) },
      settledFeedbackIds = state.settledFeedbackIds.map(_.value),
      idempotencyWindowSize = state.idempotencyWindowSize,
      envelopeMaxBytes = state.envelopeMaxBytes,
      decisionTimedOut = state.decisionTimedOut,
      stepToNextOutcomeArmed = state.stepToNextOutcomeArmed,
      activeBranchCount = state.activeBranchCount,
      waitingJoinCount = state.waitingJoinCount,
      updatedAtMillis = state.updatedAtMillis
    )

  def stateFromProto(po: LotStatePO): LotState = {
    requireSchema(po.schemaVersion)
    LotState(
      originalLotId = OriginalLotId(po.originalLotId),
      lotId = LotId(po.lotId),
      workOrderId = WorkOrderId(po.workOrderId),
      lotPhase = phaseFromProto(po.lotPhase),
      totalItems = po.totalItems,
      totalAmountMinor = po.totalAmountMinor,
      completedItems = po.completedItems,
      completedAmountMinor = po.completedAmountMinor,
      failedItems = po.failedItems,
      failedAmountMinor = po.failedAmountMinor,
      uncertainItems = po.uncertainItems,
      uncertainAmountMinor = po.uncertainAmountMinor,
      inFlightBatches = po.inFlightBatches.map(b => ProcessBatchId(b.processBatchId) -> inFlightFromProto(b)).toMap,
      activeExecutionTokenIds = po.activeExecutionTokenIds.map(ExecutionTokenId.apply).toSet,
      token = po.token.map(tokenFromProto),
      awaitingToken = po.awaitingToken,
      activeHolds = po.activeHolds.map(h => HoldId(h.holdId) -> holdFromProto(h)).toMap,
      pendingDispatches = po.pendingDispatches.map(p => HoldId(p.primaryHoldId) -> pendingFromProto(p)).toMap,
      historySummary = HistorySummary(po.historyEntries.map(nodeSummaryFromProto).toMap),
      settledFeedbackIds = po.settledFeedbackIds.map(FeedbackId.apply).toVector,
      idempotencyWindowSize = po.idempotencyWindowSize,
      envelopeMaxBytes = po.envelopeMaxBytes,
      decisionTimedOut = po.decisionTimedOut,
      stepToNextOutcomeArmed = po.stepToNextOutcomeArmed,
      activeBranchCount = po.activeBranchCount,
      waitingJoinCount = po.waitingJoinCount,
      updatedAtMillis = po.updatedAtMillis
    )
  }

  private def requireSchema(version: Int): Unit =
    if (version != CurrentSchemaVersion) {
      throw new IllegalArgumentException(s"Unsupported lot schema_version: $version")
    }

  private def requireOpt[A](opt: Option[A], field: String): A =
    opt.getOrElse(throw new IllegalArgumentException(s"Missing required protobuf field: $field"))

  private def phaseToProto(phase: LotPhase): Int = phase match {
    case LotPhase.Uninitialized => PhaseUninitialized
    case LotPhase.Active        => PhaseActive
    case LotPhase.Terminal      => PhaseTerminal
  }

  private def phaseFromProto(code: Int): LotPhase = code match {
    case PhaseUninitialized => LotPhase.Uninitialized
    case PhaseActive        => LotPhase.Active
    case PhaseTerminal      => LotPhase.Terminal
    case other              => throw new IllegalArgumentException(s"Invalid lot_phase code: $other")
  }

  private def settlementToProto(s: SettlementClass): Int = s match {
    case SettlementClass.Succeeded => SettlementSucceeded
    case SettlementClass.Failed    => SettlementFailed
    case SettlementClass.Uncertain => SettlementUncertain
  }

  private def settlementFromProto(code: Int): SettlementClass = code match {
    case SettlementSucceeded => SettlementClass.Succeeded
    case SettlementFailed    => SettlementClass.Failed
    case SettlementUncertain => SettlementClass.Uncertain
    case other               => throw new IllegalArgumentException(s"Invalid settlement_class code: $other")
  }

  private def tokenToProto(t: FencingToken): LotFencingTokenPO =
    LotFencingTokenPO(
      scope = Some(scopeToProto(t.scope)),
      generations = Some(LotTokenGenerationsPO(t.generations.system, t.generations.workOrder, t.generations.lot, t.generations.area)),
      expiresAtMillis = t.expiresAt.toEpochMilli,
      proof = Some(LotIssuerProofPO(t.proof.issuerId, t.proof.keyId, t.proof.algorithm, t.proof.signatureBase64))
    )

  private def tokenFromProto(p: LotFencingTokenPO): FencingToken = {
    val g = requireOpt(p.generations, "generations")
    val pr = requireOpt(p.proof, "proof")
    FencingToken(
      scope = scopeFromProto(requireOpt(p.scope, "scope")),
      generations = TokenGenerations(g.system, g.workOrder, g.lot, g.area),
      expiresAt = Instant.ofEpochMilli(p.expiresAtMillis),
      proof = IssuerProof(pr.issuerId, pr.keyId, pr.algorithm, pr.signatureBase64)
    )
  }

  private def scopeToProto(scope: TokenScope): LotTokenScopePO = scope match {
    case LotTokenScope(woId, lotId, areaId) =>
      LotTokenScopePO(kind = ScopeLot, workOrderId = woId.value, lotId = lotId.value, areaId = areaId.map(_.value))
    case ops: AreaOpsTokenScope =>
      LotTokenScopePO(
        kind = ScopeAreaOps,
        areaId = Some(ops.areaId.value),
        purpose = ops.purpose,
        allowedActions = ops.allowedActions.map(_.name).toVector.sorted,
        maxTtlMillis = ops.maxTtl.toMillis
      )
  }

  private def scopeFromProto(p: LotTokenScopePO): TokenScope = p.kind match {
    case ScopeLot =>
      LotTokenScope(WorkOrderId(p.workOrderId), LotId(p.lotId), p.areaId.map(AreaId.apply))
    case ScopeAreaOps =>
      val actions = p.allowedActions.map { name =>
        KindByName.getOrElse(name, throw new IllegalArgumentException(s"Unknown lifecycle command kind: $name"))
      }.toSet
      AreaOpsTokenScope
        .create(AreaId(requireOpt(p.areaId, "area_id")), p.purpose, actions, p.maxTtlMillis.millis)
        .fold(c => throw new IllegalArgumentException(c.businessCode), identity)
    case other =>
      throw new IllegalArgumentException(s"Invalid token_scope kind: $other")
  }

  private def attributionToProto(a: JudgeAttribution): LotJudgeAttributionPO =
    LotJudgeAttributionPO(a.judgeId.value, a.ruleVersion.value, a.reasonCode.value)

  private def attributionFromProto(p: LotJudgeAttributionPO): JudgeAttribution =
    JudgeAttribution(JudgeId(p.judgeId), RuleVersion(p.ruleVersion), ReasonCode(p.reasonCode))

  private def holdToProto(h: LotHoldEntry): LotHoldRecordPO =
    LotHoldRecordPO(
      holdId = h.holdId.value,
      reasonCode = h.reasonCode.value,
      attribution = Some(attributionToProto(h.attribution)),
      createdAtMillis = h.createdAtMillis,
      isDecisionTimeoutHold = h.isDecisionTimeoutHold
    )

  private def holdFromProto(p: LotHoldRecordPO): LotHoldEntry =
    LotHoldEntry(
      holdId = HoldId(p.holdId),
      reasonCode = ReasonCode(p.reasonCode),
      attribution = attributionFromProto(requireOpt(p.attribution, "attribution")),
      createdAtMillis = p.createdAtMillis,
      isDecisionTimeoutHold = p.isDecisionTimeoutHold
    )

  private def inFlightToProto(b: LotInFlightBatch): LotInFlightBatchPO =
    LotInFlightBatchPO(
      processBatchId = b.processBatchId.value,
      nodeId = b.nodeId.value,
      executionTokenId = b.executionTokenId.value,
      itemCount = b.itemCount,
      amountMinor = b.amountMinor,
      isDecisionPoint = b.isDecisionPoint,
      dispatchedAtMillis = b.dispatchedAtMillis
    )

  private def inFlightFromProto(p: LotInFlightBatchPO): LotInFlightBatch =
    LotInFlightBatch(
      processBatchId = ProcessBatchId(p.processBatchId),
      nodeId = NodeId(p.nodeId),
      executionTokenId = ExecutionTokenId(p.executionTokenId),
      itemCount = p.itemCount,
      amountMinor = p.amountMinor,
      isDecisionPoint = p.isDecisionPoint,
      dispatchedAtMillis = p.dispatchedAtMillis
    )

  private def pendingToProto(pd: LotPendingDispatch): LotPendingDispatchPO =
    LotPendingDispatchPO(
      primaryHoldId = pd.primaryHoldId.value,
      associatedHoldIds = pd.associatedHoldIds.map(_.value).toVector.sorted,
      ruleIds = pd.ruleIds.map(_.value),
      sourceNode = pd.sourceNode.value,
      targetNode = pd.targetNode.value,
      executionTokenId = pd.executionTokenId.value,
      itemCount = pd.itemCount,
      amountMinor = pd.amountMinor,
      sourceProcessBatchId = pd.sourceProcessBatchId.map(_.value),
      sourceFeedbackId = pd.sourceFeedbackId.map(_.value),
      countsTowardConservation = pd.countsTowardConservation,
      parkedAtMillis = pd.parkedAtMillis,
      isDecisionPoint = pd.isDecisionPoint
    )

  private def pendingFromProto(p: LotPendingDispatchPO): LotPendingDispatch =
    LotPendingDispatch(
      primaryHoldId = HoldId(p.primaryHoldId),
      associatedHoldIds = p.associatedHoldIds.map(HoldId.apply).toSet,
      ruleIds = p.ruleIds.map(BreakpointRuleId.apply).toVector,
      sourceNode = NodeId(p.sourceNode),
      targetNode = NodeId(p.targetNode),
      executionTokenId = ExecutionTokenId(p.executionTokenId),
      itemCount = p.itemCount,
      amountMinor = p.amountMinor,
      sourceProcessBatchId = p.sourceProcessBatchId.map(ProcessBatchId.apply),
      sourceFeedbackId = p.sourceFeedbackId.map(FeedbackId.apply),
      countsTowardConservation = p.countsTowardConservation,
      parkedAtMillis = p.parkedAtMillis,
      isDecisionPoint = p.isDecisionPoint
    )

  private def nodeSummaryToProto(nodeId: NodeId, ns: NodeSummary): LotNodeSummaryPO =
    LotNodeSummaryPO(
      nodeId = nodeId.value,
      visitCount = ns.visitCount,
      lastCategoryName = ns.lastCategory.name,
      lastSettlementClass = settlementToProto(ns.lastCategory.settlementClass),
      totalSucceeded = ns.totalSucceeded,
      totalFailed = ns.totalFailed,
      totalUncertain = ns.totalUncertain,
      firstEnteredAtMillis = ns.firstEnteredAtMillis,
      lastExitedAtMillis = ns.lastExitedAtMillis
    )

  private def nodeSummaryFromProto(p: LotNodeSummaryPO): (NodeId, NodeSummary) =
    NodeId(p.nodeId) -> NodeSummary(
      visitCount = p.visitCount,
      lastCategory = OutcomeCategory(p.lastCategoryName, settlementFromProto(p.lastSettlementClass)),
      totalSucceeded = p.totalSucceeded,
      totalFailed = p.totalFailed,
      totalUncertain = p.totalUncertain,
      firstEnteredAtMillis = p.firstEnteredAtMillis,
      lastExitedAtMillis = p.lastExitedAtMillis
    )
}

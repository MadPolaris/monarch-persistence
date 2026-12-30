package net.imadz.monarch.persistence.readside

import net.imadz.monarch.domain._
import net.imadz.monarch.persistence.custody.{CustodyPoolId, ReBatchId, TransferId}

/** Concrete fail-closed halt cause (`None` is unrepresentable on `ProjectionLifecycle.Halted`). */
sealed trait HaltCause {
  def name: String
}

object HaltCause {
  val UnknownEventTypeName: String = "UnknownEventType"
  val SequenceGapName: String = "SequenceGap"
  val InvariantViolationName: String = "InvariantViolation"
  val NoneName: String = "None"

  case object UnknownEventType extends HaltCause { val name: String = UnknownEventTypeName }
  case object SequenceGap extends HaltCause { val name: String = SequenceGapName }
  case object InvariantViolation extends HaltCause { val name: String = InvariantViolationName }

  def parseOptional(raw: String): Option[Option[HaltCause]] = raw match {
    case NoneName => Some(None)
    case UnknownEventTypeName => Some(Some(UnknownEventType))
    case SequenceGapName => Some(Some(SequenceGap))
    case InvariantViolationName => Some(Some(InvariantViolation))
    case _ => None
  }
}

/** Statechart-driven Sum Type encoding `Phase x FaultReason` (`monarch_statecharts.json`, single-slot per Barry
  * 2026-12-27 decision):
  *   - `Running`: guarantees `haltReason == "None"`.
  *   - `Halted(cause)`: guarantees non-None `HaltCause` (`HALTED_REQUIRES_FAULT_REASON`).
  *   - `Rebuilding(preservedCause, operatorId, reason)`: preserves sticky `haltReason` across single-slot replay
  *     rebuild until verified completion (`HALT_REASON_STICKY_ACROSS_REBUILD` / R-20).
  */
sealed trait ProjectionLifecycle {
  def phaseName: String
  def haltReasonName: String
}

object ProjectionLifecycle {
  val RunningPhaseName: String = "Running"
  val HaltedPhaseName: String = "Halted"
  val RebuildingPhaseName: String = "Rebuilding"

  case object Running extends ProjectionLifecycle {
    val phaseName: String = RunningPhaseName
    val haltReasonName: String = HaltCause.NoneName
  }

  final case class Halted(cause: HaltCause) extends ProjectionLifecycle {
    val phaseName: String = HaltedPhaseName
    def haltReasonName: String = cause.name
  }

  final case class Rebuilding(
      preservedCause: Option[HaltCause],
      operatorId: String,
      reason: String
  ) extends ProjectionLifecycle {
    val phaseName: String = RebuildingPhaseName
    def haltReasonName: String = preservedCause.fold(HaltCause.NoneName)(_.name)
  }
}

/** Orthogonal Region 3: transient journal cursor catch-up status (resets to `Lagging` on crash). */
sealed trait JournalCursorStatus {
  def isCaughtUp: Boolean
}

object JournalCursorStatus {
  case object Lagging extends JournalCursorStatus { val isCaughtUp: Boolean = false }
  case object CaughtUp extends JournalCursorStatus { val isCaughtUp: Boolean = true }
}

/** Read table 1 (`WorkOrderView`, P0 §4.2.1 + Must-Fix 1 & 5). */
final case class WorkOrderView(
    workOrderId: WorkOrderId,
    activationKey: String,
    paramFingerprint: String,
    parentActivationKey: Option[String],
    phase: String,
    terminalReceiptRef: Option[String],
    totalRegisteredItems: Long,
    scannedItems: Long,
    unscannedItems: Long,
    dispatchedItems: Long,
    businessRejectedItems: Long,
    completedItems: Long,
    failedItems: Long,
    uncertainHeldItems: Long,
    inFlightItems: Long,
    pendingBreakpointItems: Long,
    totalRegisteredAmountMinor: Long,
    scannedAmountMinor: Long,
    unscannedAmountMinor: Long,
    dispatchedAmountMinor: Long,
    businessRejectedAmountMinor: Long,
    completedAmountMinor: Long,
    failedAmountMinor: Long,
    uncertainHeldAmountMinor: Long,
    inFlightAmountMinor: Long,
    pendingBreakpointAmountMinor: Long,
    conwipMaxInFlightItems: Long,
    conwipMaxInFlightBytes: Option[Long],
    conwipActiveWipBytes: Long,
    feederCursorSortKey: String,
    feederCursorEpoch: Long,
    feederBlockedBy: String,
    updatedAtMillis: Long,
    lastGlobalSeq: Long,
    totalRegisteredItemsKnown: Boolean = true,
    totalRegisteredAmountKnown: Boolean = true
) {
  def conwipActiveWipItems: Long =
    inFlightItems + uncertainHeldItems + pendingBreakpointItems

  def conwipUtilizationPct: Int =
    if (conwipMaxInFlightItems <= 0L) 0
    else
      math.round(conwipActiveWipItems.toDouble * ReadSideConstants.PercentScale / conwipMaxInFlightItems.toDouble).toInt

  def conservationDeltaItems: Long =
    dispatchedItems - (completedItems + failedItems + uncertainHeldItems + inFlightItems + pendingBreakpointItems)

  def conservationDeltaAmountMinor: Long =
    dispatchedAmountMinor - (completedAmountMinor + failedAmountMinor + uncertainHeldAmountMinor + inFlightAmountMinor + pendingBreakpointAmountMinor)
}

/** Hold summary row inside `LotView` (P0 §4.2.2). */
final case class HoldSummaryDto(
    holdId: HoldId,
    reasonCode: String,
    judgeId: String,
    ruleVersion: String,
    isBreakpoint: Boolean,
    createdAtMillis: Long
)

/** Active process batch row inside `LotView` (Must-Fix 4: strictly `itemCount > 0`). */
final case class ProcessBatchRow(
    processBatchId: ProcessBatchId,
    nodeId: NodeId,
    areaId: Option[AreaId],
    itemCount: Long,
    amountMinor: Long,
    executionTokenId: ExecutionTokenId,
    isDecisionPoint: Boolean,
    countsTowardConservation: Boolean
)

/** Parked single-step breakpoint row inside `LotView` (P0 §4.2.2). */
final case class PendingBreakpointRow(
    primaryHoldId: HoldId,
    associatedHoldIds: Vector[HoldId],
    ruleIds: Vector[String],
    sourceNode: NodeId,
    targetNode: NodeId,
    itemCount: Long,
    amountMinor: Long,
    countsTowardConservation: Boolean,
    parkedAtMillis: Long,
    escalationState: String
)

/** Node history summary DTO inside `LotView` (Must-Fix 6: timestamps derived strictly from `occurredAtMillis`). */
final case class NodeSummaryDto(
    nodeId: NodeId,
    visitCount: Long,
    totalSucceededItems: Long,
    totalFailedItems: Long,
    totalUncertainItems: Long,
    firstEnteredAtMillis: Long,
    lastExitedAtMillis: Long
)

/** Read table 2 (`LotView`, P0 §4.2.2 + Must-Fix 4 & 6 + I-6). */
final case class LotView(
    workOrderId: WorkOrderId,
    originalLotId: OriginalLotId,
    lotId: LotId,
    lotPhase: String,
    totalItems: Long,
    totalAmountMinor: Long,
    completedItems: Long,
    failedItems: Long,
    uncertainItems: Long,
    inFlightItems: Long,
    pendingBreakpointItems: Long,
    completedAmountMinor: Long,
    failedAmountMinor: Long,
    uncertainAmountMinor: Long,
    inFlightAmountMinor: Long,
    pendingBreakpointAmountMinor: Long,
    awaitingToken: Boolean,
    activeHolds: Vector[HoldSummaryDto],
    activeNodes: Set[NodeId],
    activeProcessBatches: Vector[ProcessBatchRow],
    pendingBreakpoints: Vector[PendingBreakpointRow],
    historySummary: Map[NodeId, NodeSummaryDto],
    updatedAtMillis: Long,
    lastGlobalSeq: Long
) {
  def isRunnable: Boolean =
    activeHolds.isEmpty && !awaitingToken
}

/** Active rotation barrier DTO inside `ControlPlaneView` (P0 §4.2.3). */
final case class RotationBarrierDto(
    scope: String,
    targetGeneration: Long,
    expectedAreas: Set[AreaId],
    ackedAreas: Set[AreaId],
    phase: String,
    initiatedAtMillis: Long,
    stuckAtMillis: Option[Long],
    escalatedAtMillis: Option[Long],
    operatorId: String,
    reason: String
) {
  def pendingAreas: Set[AreaId] = expectedAreas -- ackedAreas
}

/** Strictly sanitized token issuance audit DTO (ZERO private keys, ZERO raw token strings). */
final case class TokenAuditDto(
    tokenFingerprintSha256: String,
    issuerId: String,
    keyId: String,
    scopeSummary: String,
    generationsSummary: String,
    expiresAtMillis: Long,
    issuedAtMillis: Long,
    operatorId: String,
    reason: String
)

/** Breakpoint rule summary DTO inside `ControlPlaneView` (P0 §4.2.3). */
final case class BreakpointRuleDto(
    ruleId: BreakpointRuleId,
    workOrderId: WorkOrderId,
    lotIds: Set[LotId],
    targetNodes: Set[NodeId],
    judgeId: String,
    ruleVersion: String,
    createdAtMillis: Long
)

/** Read table 3 (`ControlPlaneView`, P0 §4.2.3). */
final case class ControlPlaneView(
    singletonId: String,
    systemGeneration: Long,
    workOrderGenerations: Map[WorkOrderId, Long],
    lotGenerations: Map[LotId, Long],
    areaGenerations: Map[AreaId, Long],
    activeBarrier: Option[RotationBarrierDto],
    excludedAreas: Set[AreaId],
    maxIssuedExpiresAtMillis: Map[String, Long],
    issuedTokenAudits: Vector[TokenAuditDto],
    breakpointRules: Vector[BreakpointRuleDto],
    updatedAtMillis: Long,
    lastGlobalSeq: Long
)

object ControlPlaneView {
  val Empty: ControlPlaneView = ControlPlaneView(
    singletonId = ReadSideConstants.ControlPlaneSingletonId,
    systemGeneration = 0L,
    workOrderGenerations = Map.empty,
    lotGenerations = Map.empty,
    areaGenerations = Map.empty,
    activeBarrier = None,
    excludedAreas = Set.empty,
    maxIssuedExpiresAtMillis = Map.empty,
    issuedTokenAudits = Vector.empty,
    breakpointRules = Vector.empty,
    updatedAtMillis = 0L,
    lastGlobalSeq = 0L
  )
}

/** Five equipment provenance anchor fields (P0 §3). */
final case class ProvenanceAnchorDto(
    equipmentId: EquipmentId,
    areaId: AreaId,
    equipmentAreaBatchId: EquipmentAreaBatchId,
    enteredAtMillis: Long,
    departedAtMillis: Option[Long]
)

/** Queued ProcessBatch entry in an area (`itemCount > 0` per Must-Fix 4 & I-4; `registeredAtMillis` repays
  * queued-time).
  */
final case class AreaQueuedBatchRow(
    processBatchId: ProcessBatchId,
    workOrderId: WorkOrderId,
    lotId: LotId,
    itemCount: Long,
    byteSize: Long,
    originalLotId: Option[OriginalLotId] = None,
    registeredAtMillis: Long = 0L,
    amountMinor: Long = 0L
)

/** Single equipment unit row inside `EquipmentAreaView` (P0 §4.2.4 + Must-Fix 3 + UX-1 active batch context). */
final case class EquipmentUnitRow(
    equipmentId: EquipmentId,
    areaId: AreaId,
    executionState: String,
    occupancyPhase: String,
    activeAreaBatchId: Option[EquipmentAreaBatchId],
    taskRunEpoch: Long,
    transitionEpoch: Long,
    externalTicketRef: Option[String],
    heartbeatLost: Boolean,
    heartbeatLostReason: Option[String],
    verificationRequired: Boolean,
    verificationReason: Option[String],
    keepAliveAlert: Boolean,
    pendingOutboxCount: Int,
    lastProvenanceAnchor: Option[ProvenanceAnchorDto],
    capabilities: Vector[String] = Vector.empty,
    activeWorkOrderId: Option[WorkOrderId] = None,
    activeLotId: Option[LotId] = None,
    activeItemCount: Option[Long] = None
)

/** Read table 4 (`EquipmentAreaView`, P0 §4.2.4 + Must-Fix 3 & WAIT RATE formula). */
final case class EquipmentAreaView(
    areaId: AreaId,
    maxItems: Long,
    maxBytes: Long,
    maxBatchItems: Long,
    maxConcurrentBatches: Int,
    allocatedItems: Long,
    queuedItems: Long,
    inFlightItems: Long,
    usedBytes: Long,
    queuedBatches: Vector[AreaQueuedBatchRow],
    units: Vector[EquipmentUnitRow],
    updatedAtMillis: Long,
    lastGlobalSeq: Long,
    maintenanceMode: String = ReadSideConstants.MaintenanceNormal,
    maintenanceOperatorId: Option[String] = None,
    maintenanceReason: Option[String] = None,
    maintenanceUpdatedAtMillis: Option[Long] = None
) {
  def waitRatePct: Int =
    if (allocatedItems == 0L) 0
    else math.round(queuedItems.toDouble * ReadSideConstants.PercentScale / allocatedItems.toDouble).toInt

  def totalUnits: Int = units.size

  def availableUnits: Int =
    units.count(u =>
      u.executionState == ReadSideConstants.ExecIdle && u.occupancyPhase == ReadSideConstants.OccAvailable
    )

  def busyUnits: Int = totalUnits - availableUnits

  def alertUnits: Int =
    units.count(u => u.heartbeatLost || u.verificationRequired || u.keepAliveAlert)

  def safeForPatch: Boolean =
    maintenanceMode == ReadSideConstants.MaintenanceDraining && allocatedItems == 0L && busyUnits == 0
}

/** Read table 5 (`TimelineView`, P0 §4.3.5). */
final case class TimelineView(
    globalSeq: Long,
    occurredAtMillis: Long,
    correlationId: String,
    lane: TimelineLane,
    aggregateType: String,
    aggregateId: String,
    eventType: String,
    summary: String,
    workOrderId: Option[String],
    originalLotId: Option[String],
    lotId: Option[String],
    equipmentId: Option[String],
    areaId: Option[String],
    equipmentAreaBatchId: Option[String],
    operatorId: Option[String],
    reason: Option[String]
)

/** Read table 6 (`InvariantViolationView`, P0 §4.3.6). */
final case class InvariantViolationView(
    violationId: String,
    invariantCode: String,
    severity: String,
    globalSeq: Long,
    aggregateType: String,
    aggregateId: String,
    expectedFormula: String,
    actualValuesJson: String,
    detectedAtMillis: Long,
    projectionHalted: Boolean
)

/** Edge kind for `SplitMergeEdge` (P0 §4.4.7). */
sealed trait SplitMergeEdgeKind {
  def name: String
}

object SplitMergeEdgeKind {
  val SplitName: String = "Split"
  val JoinName: String = "Join"
  val JoinWaitName: String = "JoinWait"
  val ReworkLoopName: String = "ReworkLoop"
  val GroupingLoadName: String = "GroupingLoad"

  case object Split extends SplitMergeEdgeKind { val name: String = SplitName }
  case object Join extends SplitMergeEdgeKind { val name: String = JoinName }
  case object JoinWait extends SplitMergeEdgeKind { val name: String = JoinWaitName }
  case object ReworkLoop extends SplitMergeEdgeKind { val name: String = ReworkLoopName }
  case object GroupingLoad extends SplitMergeEdgeKind { val name: String = GroupingLoadName }

  def parse(raw: String): Option[SplitMergeEdgeKind] = raw match {
    case SplitName => Some(Split)
    case JoinName => Some(Join)
    case JoinWaitName => Some(JoinWait)
    case ReworkLoopName => Some(ReworkLoop)
    case GroupingLoadName => Some(GroupingLoad)
    case _ => None
  }
}

/** Read table 7a (`SplitMergeEdge`, P0 §4.4.7). */
final case class SplitMergeEdge(
    edgeId: String,
    workOrderId: WorkOrderId,
    originalLotId: OriginalLotId,
    edgeKind: SplitMergeEdgeKind,
    fromIds: Vector[String],
    toIds: Vector[String],
    forkId: Option[ForkId],
    nodeId: Option[NodeId],
    areaId: Option[AreaId],
    itemCount: Long,
    amountMinor: Long,
    countsTowardConservation: Boolean,
    occurredAtMillis: Long,
    globalSeq: Long
)

/** Read table 7b (`BranchView`, P0 §4.4.7). */
final case class BranchView(
    workOrderId: WorkOrderId,
    originalLotId: OriginalLotId,
    branchId: BranchId,
    executionTokenId: ExecutionTokenId,
    parentBranchId: Option[BranchId],
    forkId: Option[ForkId],
    currentNodeId: NodeId,
    status: String,
    itemCount: Long,
    amountMinor: Long,
    countsTowardConservation: Boolean,
    updatedAtMillis: Long
) {
  def isTerminalStatus: Boolean =
    status == ReadSideConstants.BranchStatusCompleted || status == ReadSideConstants.BranchStatusFailed

  def isLiveStatus: Boolean = !isTerminalStatus
}

/** Per-`ProcessBatchId` member breakdown inside an in-flight `EquipmentAreaBatchId` (`I-11` grouped side-branch
  * exclusion).
  */
final case class ActiveAreaBatchMember(
    processBatchId: ProcessBatchId,
    itemCount: Long,
    amountMinor: Long,
    workOrderId: Option[WorkOrderId] = None,
    lotId: Option[LotId] = None
)

/** Per-batch in-flight area capacity & verification-freeze witness (`I-3`, `I-4`, `I-11`, `R-13`, `R-17`). */
final case class ActiveAreaBatchWitness(
    itemCount: Long,
    byteSize: Long,
    heldForVerification: Boolean,
    processBatchIds: Vector[ProcessBatchId] = Vector.empty,
    amountMinor: Long = 0L,
    batchMembers: Vector[ActiveAreaBatchMember] = Vector.empty
)

/** Independent cross-event witness state for I-3..I-9 & I-11 invariant checking. */
final case class InvariantWitnessState(
    feedbackAckReleasedCapacity: Boolean = false,
    pbSumOrLotIdBroken: Boolean = false,
    authGenIsolationBroken: Boolean = false,
    multiHoldOrthogonalityBroken: Boolean = false,
    decisionPointDefaultSucceeded: Boolean = false,
    threeTimestampOrIdleBroken: Boolean = false,
    activationOrTombstoneBroken: Boolean = false,
    pbLotIdMap: Map[String, String] = Map.empty,
    activationFingerprints: Map[String, String] = Map.empty,
    activationWorkOrderIds: Map[String, String] = Map.empty,
    terminalWorkOrderIds: Set[String] = Set.empty,
    terminalLotIds: Set[String] = Set.empty,
    activeAreaBatches: Map[AreaId, Map[EquipmentAreaBatchId, ActiveAreaBatchWitness]] = Map.empty,
    invalidatedTaskEpochs: Map[EquipmentId, Set[Long]] = Map.empty,
    hostAuthGenByUnit: Map[EquipmentId, Map[String, Long]] = Map.empty,
    hostStartGenByUnit: Map[EquipmentId, Map[String, Long]] = Map.empty,
    areaSyncedGenByScope: Map[AreaId, Map[String, Long]] = Map.empty,
    hostCompletedAtByUnit: Map[EquipmentId, Long] = Map.empty,
    departedAreaBatches: Map[AreaId, Set[EquipmentAreaBatchId]] = Map.empty
)

/** Complete pure state of the single-slot `monarch-readside` projection engine. */
final case class ReadSideProjectionState(
    lifecycle: ProjectionLifecycle = ProjectionLifecycle.Running,
    journalCursor: JournalCursorStatus = JournalCursorStatus.CaughtUp,
    lastGlobalSeq: Long = 0L,
    aggregateVersions: Map[String, Long] = Map.empty,
    workOrders: Map[WorkOrderId, WorkOrderView] = Map.empty,
    lots: Map[OriginalLotId, LotView] = Map.empty,
    controlPlane: ControlPlaneView = ControlPlaneView.Empty,
    areas: Map[AreaId, EquipmentAreaView] = Map.empty,
    timeline: Vector[TimelineView] = Vector.empty,
    violations: Vector[InvariantViolationView] = Vector.empty,
    splitMergeEdges: Vector[SplitMergeEdge] = Vector.empty,
    branches: Map[BranchId, BranchView] = Map.empty,
    sideBranchCount: Long = 0L,
    groupingLoadCount: Long = 0L,
    invariantWitness: InvariantWitnessState = InvariantWitnessState(),
    custodyPools: Map[CustodyPoolId, CustodyPoolView] = Map.empty,
    deliveryTransfers: Map[TransferId, DeliveryTransferView] = Map.empty,
    custodyReBatches: Map[ReBatchId, CustodyReBatchView] = Map.empty
) {
  def lastAggregateSeqFor(persistenceId: String): Long =
    aggregateVersions.getOrElse(persistenceId, 0L)

  def maxAggregateSeq: Long =
    aggregateVersions.values.maxOption.getOrElse(0L)

  def violationCount: Long = violations.size.toLong

  def timelineEntryCount: Long = timeline.size.toLong
}

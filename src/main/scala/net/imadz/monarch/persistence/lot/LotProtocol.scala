package net.imadz.monarch.persistence.lot

import akka.actor.typed.{ActorRef, ActorSystem}
import akka.serialization.SerializationExtension
import net.imadz.monarch.domain._

import scala.concurrent.duration.FiniteDuration

/** Explicit runtime reject codes specific to `LotEntity`. */
object LotRejectCodes {
  val InvalidLotSettings: String              = "LOT_INVALID_SETTINGS"
  val SerializationBindingMissing: String     = "LOT_SERIALIZATION_BINDING_MISSING"
  val LotIdMismatch: String                   = "LOT_ID_MISMATCH"
  val LotHoldNotFound: String                 = "LOT_HOLD_NOT_FOUND"
  val BreakpointHoldReserved: String          = "BREAKPOINT_HOLD_RESERVED"
  val BreakpointHoldReleaseRequired: String   = "BREAKPOINT_HOLD_RELEASE_REQUIRED"
  val MissingAuditAttribution: String         = "MISSING_AUDIT_ATTRIBUTION"
}

/** Validated, fully parameterized settings for `LotEntity` (zero hardcoded defaults per §9.3). */
sealed abstract case class LotSettings private (
    decisionTimeout: FiniteDuration,
    idempotencyWindowSize: Int,
    envelopeBudget: EnvelopeBudget,
    verificationBudgetMaxRetries: Int,
    snapshotEvery: Int,
    keepNSnapshots: Int
)

object LotSettings {

  def create(
      decisionTimeout: FiniteDuration,
      idempotencyWindowSize: Int,
      envelopeBudget: EnvelopeBudget,
      verificationBudgetMaxRetries: Int,
      snapshotEvery: Int,
      keepNSnapshots: Int
  ): Either[RejectCode, LotSettings] =
    for {
      _ <- requirePositiveDuration("decisionTimeout", decisionTimeout)
      _ <- requirePositiveInt("idempotencyWindowSize", idempotencyWindowSize)
      _ <- EnvelopeBudget.create(envelopeBudget.maxBytes)
      _ <- requirePositiveInt("verificationBudgetMaxRetries", verificationBudgetMaxRetries)
      _ <- requirePositiveInt("snapshotEvery", snapshotEvery)
      _ <- requirePositiveInt("keepNSnapshots", keepNSnapshots)
    } yield new LotSettings(
      decisionTimeout = decisionTimeout,
      idempotencyWindowSize = idempotencyWindowSize,
      envelopeBudget = envelopeBudget,
      verificationBudgetMaxRetries = verificationBudgetMaxRetries,
      snapshotEvery = snapshotEvery,
      keepNSnapshots = keepNSnapshots
    ) {}

  private def requirePositiveDuration(name: String, d: FiniteDuration): Either[RejectCode, Unit] =
    if (d.toNanos > 0L) Right(())
    else Left(CoreRejectCodes.harmless(s"${LotRejectCodes.InvalidLotSettings}:$name"))

  private def requirePositiveInt(name: String, value: Int): Either[RejectCode, Unit] =
    if (value > 0) Right(())
    else Left(CoreRejectCodes.harmless(s"${LotRejectCodes.InvalidLotSettings}:$name"))
}

/** Durable lifecycle phase of `LotEntity`. */
sealed trait LotPhase {
  def name: String
}

object LotPhase {
  case object Uninitialized extends LotPhase { val name: String = "Uninitialized" }
  case object Active        extends LotPhase { val name: String = "Active"        }
  case object Terminal      extends LotPhase { val name: String = "Terminal"      }
}

/** Resolution target for `ApplyDispositionCommand` (F-03 / REQ-4.3). */
sealed trait DispositionResolution

object DispositionResolution {
  case object Succeeded extends DispositionResolution
  case object Failed    extends DispositionResolution
  final case class Rework(
      targetNodeId: NodeId,
      executionTokenId: ExecutionTokenId,
      processBatchId: ProcessBatchId,
      isDecisionPoint: Boolean = false
  ) extends DispositionResolution
}

/** Topology edge payload for `RecordTopologyEdgeCommand` (P0 §2 rows 16–19). */
sealed trait TopologyEdgeRequest

object TopologyEdgeRequest {
  final case class Split(
      parentBranchId: BranchId,
      childBranchIds: Vector[BranchId],
      forkId: ForkId,
      itemCount: Long,
      amountMinor: Long,
      countsTowardConservation: Boolean,
      addedBranches: Long,
      conservationPreserved: Boolean
  ) extends TopologyEdgeRequest

  final case class JoinWait(
      forkId: ForkId,
      waitingBranchIds: Vector[BranchId],
      conservationPreserved: Boolean,
      itemCount: Long = 0L,
      amountMinor: Long = 0L
  ) extends TopologyEdgeRequest

  final case class Join(
      sourceBranchIds: Vector[BranchId],
      targetBranchId: BranchId,
      conservedItems: Long,
      conservedAmountMinor: Long,
      conservationPreserved: Boolean
  ) extends TopologyEdgeRequest

  final case class ReworkLoop(
      fromNodeId: NodeId,
      toNodeId: NodeId,
      attemptNo: Int,
      itemCount: Long,
      amountMinor: Long,
      nodeReversible: Boolean,
      conservationPreserved: Boolean
  ) extends TopologyEdgeRequest
}

/** Durable in-flight batch entry tracked by `LotEntity`. */
final case class LotInFlightBatch(
    processBatchId: ProcessBatchId,
    nodeId: NodeId,
    executionTokenId: ExecutionTokenId,
    itemCount: Long,
    amountMinor: Long,
    isDecisionPoint: Boolean,
    dispatchedAtMillis: Long
)

/** Durable parked dispatch entry (breakpoint park or non-runnable deferred dispatch per C-10). */
final case class LotPendingDispatch(
    primaryHoldId: HoldId,
    associatedHoldIds: Set[HoldId],
    ruleIds: Vector[BreakpointRuleId],
    sourceNode: NodeId,
    targetNode: NodeId,
    executionTokenId: ExecutionTokenId,
    itemCount: Long,
    amountMinor: Long,
    sourceProcessBatchId: Option[ProcessBatchId],
    sourceFeedbackId: Option[FeedbackId],
    countsTowardConservation: Boolean,
    parkedAtMillis: Long,
    isDecisionPoint: Boolean = false
)

/** Durable hold entry tracked by `LotEntity`. */
final case class LotHoldEntry(
    holdId: HoldId,
    reasonCode: ReasonCode,
    attribution: JudgeAttribution,
    createdAtMillis: Long,
    isDecisionTimeoutHold: Boolean = false
) {
  def isBreakpoint: Boolean = reasonCode == ReasonCode.Breakpoint
}

/** Side-effect callbacks injected into `LotEntity` for ControlPlane breakpoint-wait tracking,
  * EquipmentManager dispatch, FeedbackAck emission, and WorkOrder CONWIP delta reporting.
  */
final case class LotCallbacks(
    onTrackBreakpointWait: (WorkOrderId, LotId, HoldId, Long) => Unit = (_, _, _, _) => (),
    onClearBreakpointWait: (WorkOrderId, LotId, HoldId) => Unit = (_, _, _) => (),
    onDispatchProcessBatch: (LotId, ProcessBatchId, NodeId, Long, Long) => Unit = (_, _, _, _, _) => (),
    onFeedbackAck: (LotId, FeedbackId, ProcessBatchId) => Unit = (_, _, _) => (),
    onDecisionTimedOut: (LotId, HoldId) => Unit = (_, _) => ()
)

/** Read-only snapshot view aligned with P0 §4.2 `LotView` and EARS Contract TCK state fields. */
final case class LotView(
    originalLotId: OriginalLotId,
    lotId: LotId,
    workOrderId: WorkOrderId,
    lotPhase: String,
    holdKind: String,
    decisionPending: Boolean,
    decisionTimerActive: Boolean,
    decisionTimedOut: Boolean,
    stepToNextOutcomeArmed: Boolean,
    allItemsSettled: Boolean,
    hasUncertainItems: Boolean,
    totalItems: Long,
    totalAmountMinor: Long,
    completedItems: Long,
    completedAmountMinor: Long,
    failedItems: Long,
    failedAmountMinor: Long,
    uncertainItems: Long,
    uncertainAmountMinor: Long,
    inFlightItems: Long,
    inFlightAmountMinor: Long,
    pendingBreakpointItems: Long,
    pendingBreakpointAmountMinor: Long,
    activeHoldsCount: Long,
    breakpointHoldsCount: Long,
    awaitingToken: Boolean,
    tokenFresh: Boolean,
    historyVisitCount: Long,
    tokenGen: Long,
    activeBranchCount: Long,
    waitingJoinCount: Long,
    updatedAtMillis: Long
) {
  def waitingJoinZero: Boolean = waitingJoinCount == 0L
  def activeBranchLe1: Boolean = activeBranchCount <= 1L
}

/** Reply returned by `LotEntity` mutation commands. */
final case class LotMutationReply(
    emittedEvents: Vector[String],
    primaryEvent: Option[String],
    transitioned: Option[(String, String)] = None,
    view: LotView
)

/** Command protocol for event-sourced `LotEntity`. */
sealed trait LotCommand
sealed trait FlowCommand      extends LotCommand
sealed trait GovernanceCommand extends LotCommand
sealed trait RuntimeProbeCommand extends LotCommand

object LotCommand {
  final case class InitializeLotCommand(
      lotId: LotId,
      workOrderId: WorkOrderId,
      totalItems: Long,
      totalAmountMinor: Long,
      entryNodeId: NodeId,
      rootExecutionTokenId: ExecutionTokenId,
      token: FencingToken,
      entryBreakpointRuleIds: Vector[BreakpointRuleId] = Vector.empty,
      entryBreakpointHoldId: Option[HoldId] = None,
      envelopeBudgetOverride: Option[EnvelopeBudget] = None,
      replyTo: ActorRef[Either[RejectCode, LotMutationReply]]
  ) extends FlowCommand

  final case class DispatchProcessBatchCommand(
      processBatchId: ProcessBatchId,
      nodeId: NodeId,
      executionTokenId: ExecutionTokenId,
      itemCount: Long,
      amountMinor: Long,
      isDecisionPoint: Boolean = false,
      replyTo: ActorRef[Either[RejectCode, LotMutationReply]]
  ) extends FlowCommand

  final case class AwaitDecisionPointCommand(
      processBatchId: ProcessBatchId,
      replyTo: ActorRef[Either[RejectCode, LotMutationReply]]
  ) extends FlowCommand

  final case class SettleFeedbackCommand(
      feedbackId: FeedbackId,
      processBatchId: ProcessBatchId,
      nodeId: NodeId,
      batchItems: Long,
      batchAmountMinor: Long,
      settlementClass: SettlementClass,
      outcomeConserved: Boolean = true,
      sliceRefsValid: Boolean = true,
      routeResolved: Boolean = true,
      isTerminalSettlement: Boolean = true,
      isDecisionPointNode: Boolean = false,
      nextHopNodeId: Option[NodeId] = None,
      nextHopExecutionTokenId: Option[ExecutionTokenId] = None,
      nextHopProcessBatchId: Option[ProcessBatchId] = None,
      nextHopBreakpointRuleIds: Vector[BreakpointRuleId] = Vector.empty,
      nextHopBreakpointHoldId: Option[HoldId] = None,
      verificationExhausted: Boolean = false,
      verificationHoldId: Option[HoldId] = None,
      replyTo: ActorRef[Either[RejectCode, LotMutationReply]]
  ) extends FlowCommand

  final case class ApplyHoldCommand(
      lotId: LotId,
      holdId: HoldId,
      reasonCode: ReasonCode,
      attribution: JudgeAttribution,
      replyTo: ActorRef[Either[RejectCode, LotMutationReply]]
  ) extends FlowCommand

  final case class ReleaseHoldCommand(
      lotId: LotId,
      holdId: HoldId,
      replyTo: ActorRef[Either[RejectCode, LotMutationReply]]
  ) extends FlowCommand

  final case class MarkAwaitingTokenCommand(
      replyTo: ActorRef[Either[RejectCode, LotMutationReply]]
  ) extends GovernanceCommand

  final case class UpdateTokenCommand(
      update: UpdateToken,
      replyTo: ActorRef[Either[RejectCode, LotMutationReply]]
  ) extends GovernanceCommand

  final case class ReleaseBreakpointHoldCommand(
      lotId: LotId,
      holdId: HoldId,
      stepToNextOutcome: Boolean = false,
      expectedPendingItems: Option[Long] = None,
      expectedPendingAmountMinor: Option[Long] = None,
      replyTo: ActorRef[Either[RejectCode, LotMutationReply]]
  ) extends GovernanceCommand

  final case class ApplyBreakpointDispositionCommand(
      lotId: LotId,
      holdId: HoldId,
      attribution: JudgeAttribution,
      pendingItems: Long,
      pendingAmountMinor: Long,
      countsTowardConservation: Boolean,
      isTerminalOutcome: Boolean,
      outcomeConserved: Boolean = true,
      sliceRefsValid: Boolean = true,
      routeResolved: Boolean = true,
      targetNodeId: Option[NodeId] = None,
      targetProcessBatchId: Option[ProcessBatchId] = None,
      replyTo: ActorRef[Either[RejectCode, LotMutationReply]]
  ) extends GovernanceCommand

  final case class ApplyDispositionCommand(
      lotId: LotId,
      attribution: JudgeAttribution,
      resolvedItems: Long,
      resolvedAmountMinor: Long,
      resolution: DispositionResolution,
      clearsVerificationHoldId: Option[HoldId] = None,
      outcomeConserved: Boolean = true,
      replyTo: ActorRef[Either[RejectCode, LotMutationReply]]
  ) extends GovernanceCommand

  final case class RecordTopologyEdgeCommand(
      edge: TopologyEdgeRequest,
      replyTo: ActorRef[Either[RejectCode, LotMutationReply]]
  ) extends GovernanceCommand

  final case class TimeElapsedCommand(
      replyTo: ActorRef[Either[RejectCode, LotMutationReply]]
  ) extends RuntimeProbeCommand

  final case class GetLotSnapshot(
      replyTo: ActorRef[LotView]
  ) extends RuntimeProbeCommand

  private[lot] case object DecisionTimeoutTick extends RuntimeProbeCommand
  private[lot] final case class DecisionTimeoutTickProbe(
      replyTo: ActorRef[Either[RejectCode, LotMutationReply]]
  ) extends RuntimeProbeCommand
  private[lot] final case class TriggerRecoveryProbe(
      replyTo: ActorRef[Either[RejectCode, LotMutationReply]]
  ) extends RuntimeProbeCommand
}

/** Fail-closed startup validation ensuring `LotEvent` and `LotState` use protobuf (zero Jackson/Java). */
object LotSerialization {

  def validate(system: ActorSystem[_]): Either[RejectCode, Unit] = {
    val serialization = SerializationExtension(system)
    val requiredTypes: Vector[(String, Class[_ <: AnyRef])] = Vector(
      "LotEvent" -> classOf[LotEvent],
      "LotState" -> classOf[LotState]
    )
    val invalid = requiredTypes.flatMap { case (label, clazz) =>
      try {
        val ser = serialization.serializerFor(clazz)
        if (ser.identifier == LotSerializer.Identifier) None
        else Some(s"$label:${ser.getClass.getName}")
      } catch {
        case _: java.io.NotSerializableException =>
          Some(s"$label:unbound")
      }
    }
    if (invalid.isEmpty) {
      Right(())
    } else {
      Left(
        CoreRejectCodes.harmless(
          s"${LotRejectCodes.SerializationBindingMissing}:${invalid.mkString(",")}"
        )
      )
    }
  }
}

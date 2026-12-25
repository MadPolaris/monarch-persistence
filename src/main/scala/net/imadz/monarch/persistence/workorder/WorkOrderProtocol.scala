package net.imadz.monarch.persistence.workorder

import akka.actor.typed.{ActorRef, ActorSystem}
import akka.serialization.SerializationExtension
import net.imadz.monarch.domain._

/** Explicit runtime reject codes specific to `WorkOrderEntity`. */
object WorkOrderRejectCodes {
  val InvalidWorkOrderSettings: String    = "WORKORDER_INVALID_SETTINGS"
  val SerializationBindingMissing: String = "WORKORDER_SERIALIZATION_BINDING_MISSING"
  val ActiveWipNonZero: String            = "WORKORDER_ACTIVE_WIP_NONZERO"
  val GracePeriodNotElapsed: String       = "WORKORDER_GRACE_PERIOD_NOT_ELAPSED"
}

/** Validated, fully parameterized settings for `WorkOrderEntity` (zero hardcoded defaults per §9.3). */
sealed abstract case class WorkOrderSettings private (
    conwipLimit: WorkOrderConwipLimit,
    retentionPolicy: ActivationRetentionPolicy,
    snapshotEvery: Int,
    keepNSnapshots: Int
)

object WorkOrderSettings {

  def create(
      conwipLimit: WorkOrderConwipLimit,
      retentionPolicy: ActivationRetentionPolicy,
      snapshotEvery: Int,
      keepNSnapshots: Int
  ): Either[RejectCode, WorkOrderSettings] =
    for {
      _ <- WorkOrderConwipLimit.create(conwipLimit.maxInFlightItems, conwipLimit.maxInFlightBytes)
      _ <- ActivationRetentionPolicy.create(retentionPolicy.terminalGracePeriodMillis)
      _ <- requirePositiveInt("snapshotEvery", snapshotEvery)
      _ <- requirePositiveInt("keepNSnapshots", keepNSnapshots)
    } yield new WorkOrderSettings(
      conwipLimit = conwipLimit,
      retentionPolicy = retentionPolicy,
      snapshotEvery = snapshotEvery,
      keepNSnapshots = keepNSnapshots
    ) {}

  private def requirePositiveInt(name: String, value: Int): Either[RejectCode, Unit] =
    if (value > 0) Right(())
    else Left(CoreRejectCodes.harmless(s"${WorkOrderRejectCodes.InvalidWorkOrderSettings}:$name"))
}

/** Backpressure / starvation status exposed in P0 §4.2 `WorkOrderView.feederBlockedBy`. */
sealed trait FeederBlockedBy {
  def name: String
}

object FeederBlockedBy {
  sealed trait BackpressureReason extends FeederBlockedBy

  case object None          extends FeederBlockedBy    { val name: String = "None"          }
  case object Conwip        extends BackpressureReason { val name: String = "Conwip"        }
  case object FirstAreaFull extends BackpressureReason { val name: String = "FirstAreaFull" }
  case object Starved       extends FeederBlockedBy    { val name: String = "Starved"       }
}

/** Requested target phase for `TransitionPhaseCommand`. */
sealed trait WorkOrderPhaseTarget

object WorkOrderPhaseTarget {
  final case class ToActive(stage: String)      extends WorkOrderPhaseTarget
  final case class ToHeld(reasonCode: String)   extends WorkOrderPhaseTarget
  final case class ToTerminal(receiptRef: String) extends WorkOrderPhaseTarget
  final case class InvalidTarget(raw: String)   extends WorkOrderPhaseTarget
}

/** Outcome payload for `AdvanceFeederCursorCommand`. */
sealed trait FeederAdvanceOutcome

object FeederAdvanceOutcome {
  final case class Dispatched(
      batchId: ProcessBatchId,
      entry: FeederItemEntry,
      upperBoundItems: Long,
      upperBoundBytes: Option[Long] = None
  ) extends FeederAdvanceOutcome

  final case class BusinessRejected(
      entry: FeederItemEntry,
      reason: RejectCode
  ) extends FeederAdvanceOutcome

  final case class NotAccepted(
      blockedBy: FeederBlockedBy.BackpressureReason,
      reason: RejectCode
  ) extends FeederAdvanceOutcome

  case object Starved extends FeederAdvanceOutcome
}

/** Side-effect callbacks injected into `WorkOrderEntity` for Feeder wakeup & tombstone notifications. */
final case class WorkOrderCallbacks(
    onConwipHeadroomReopened: (WorkOrderId, Long) => Unit = (_, _) => (),
    onTombstoned: ActivationTombstone => Unit = _ => ()
)

/** Read-only snapshot view aligned with P0 §4.2 `WorkOrderView`. */
final case class WorkOrderView(
    workOrderId: WorkOrderId,
    activationKey: Option[ActivationKey],
    parentActivationKey: Option[ActivationKey],
    phase: String,
    recordExists: Boolean,
    tombstoned: Boolean,
    terminalReceiptRef: Option[String],
    tombstoneTimerActive: Boolean,
    conwipLimit: WorkOrderConwipLimit,
    activeWipItems: Long,
    activeWipBytes: Long,
    conwipUtilizationPct: Int,
    totalRegisteredItems: Option[Long],
    totalRegisteredAmountMinor: Option[Long],
    scannedItems: Long,
    scannedAmountMinor: Long,
    unscannedItems: Option[Long],
    unscannedAmountMinor: Option[Long],
    dispatchedItems: Long,
    dispatchedAmountMinor: Long,
    businessRejectedItems: Long,
    businessRejectedAmountMinor: Long,
    completedItems: Long,
    completedAmountMinor: Long,
    failedItems: Long,
    failedAmountMinor: Long,
    inFlightItems: Long,
    inFlightAmountMinor: Long,
    uncertainHeldItems: Long,
    uncertainHeldAmountMinor: Long,
    pendingBreakpointItems: Long,
    pendingBreakpointAmountMinor: Long,
    feederCursor: FeederCursor,
    feederBlockedBy: FeederBlockedBy,
    updatedAtMillis: Long
)

/** Reply returned by `ActivateWorkOrderCommand`. */
final case class WorkOrderActivationReply(
    outcome: ActivationOutcome,
    emittedEvent: Option[String],
    view: WorkOrderView
)

/** Reply returned by phase, tombstone, feeder cursor, and CONWIP mutation commands. */
final case class WorkOrderMutationReply(
    emittedEvent: Option[String],
    view: WorkOrderView
)

/** Command protocol for event-sourced `WorkOrderEntity`. */
sealed trait WorkOrderCommand

object WorkOrderCommand {

  final case class ActivateWorkOrderCommand(
      request: ActivationRequest,
      conwipLimit: Option[WorkOrderConwipLimit] = None,
      totalRegisteredItems: Option[Long] = None,
      totalRegisteredAmountMinor: Option[Long] = None,
      replyTo: ActorRef[Either[RejectCode, WorkOrderActivationReply]]
  ) extends WorkOrderCommand

  final case class TransitionPhaseCommand(
      target: WorkOrderPhaseTarget,
      replyTo: ActorRef[Either[RejectCode, WorkOrderMutationReply]]
  ) extends WorkOrderCommand

  final case class CompactTombstoneCommand(
      replyTo: ActorRef[Either[RejectCode, WorkOrderMutationReply]]
  ) extends WorkOrderCommand

  final case class AdvanceFeederCursorCommand(
      outcome: FeederAdvanceOutcome,
      replyTo: ActorRef[Either[RejectCode, WorkOrderMutationReply]]
  ) extends WorkOrderCommand

  final case class UpdateConwipCommand(
      countsTowardConservation: Boolean,
      deltaInFlightItems: Long,
      deltaUncertainHeldItems: Long,
      deltaPendingBreakpointItems: Long,
      deltaCompletedItems: Long,
      deltaFailedItems: Long,
      deltaInFlightAmountMinor: Long = 0L,
      deltaUncertainHeldAmountMinor: Long = 0L,
      deltaPendingBreakpointAmountMinor: Long = 0L,
      deltaCompletedAmountMinor: Long = 0L,
      deltaFailedAmountMinor: Long = 0L,
      deltaActiveWipBytes: Long = 0L,
      replyTo: ActorRef[Either[RejectCode, WorkOrderMutationReply]]
  ) extends WorkOrderCommand

  final case class GetWorkOrderSnapshot(
      replyTo: ActorRef[WorkOrderView]
  ) extends WorkOrderCommand

  private[workorder] case object TombstoneTimerTick extends WorkOrderCommand
}

/** Fail-closed startup validation ensuring `WorkOrderEvent` and `WorkOrderState` use protobuf (zero Jackson/Java). */
object WorkOrderSerialization {

  def validate(system: ActorSystem[_]): Either[RejectCode, Unit] = {
    val serialization = SerializationExtension(system)
    val requiredTypes: Vector[(String, Class[_ <: AnyRef])] = Vector(
      "WorkOrderEvent" -> classOf[WorkOrderEvent],
      "WorkOrderState" -> classOf[WorkOrderState]
    )
    val invalid = requiredTypes.flatMap { case (label, clazz) =>
      try {
        val ser = serialization.serializerFor(clazz)
        if (ser.identifier == WorkOrderSerializer.Identifier) None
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
          s"${WorkOrderRejectCodes.SerializationBindingMissing}:${invalid.mkString(",")}"
        )
      )
    }
  }
}

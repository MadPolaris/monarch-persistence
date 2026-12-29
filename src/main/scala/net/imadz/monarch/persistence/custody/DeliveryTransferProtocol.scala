package net.imadz.monarch.persistence.custody

import akka.actor.typed.{ActorRef, ActorSystem}
import akka.serialization.SerializationExtension
import net.imadz.monarch.domain._
import net.imadz.monarch.persistence.controlplane.ControlActorContext

import scala.concurrent.duration.FiniteDuration

/** Strong domain identifiers for L1 in-transit custody transfers (`DeliveryTransfer`). */
final case class TransferId(value: String) extends AnyVal
final case class CustodyLocationRef(value: String) extends AnyVal
final case class ConveyanceUnitId(value: String) extends AnyVal

/** Proof of an active destination custody reservation bound before unload or deposit. */
final case class DestinationReservationProof(
    reservationId: CustodyReservationId,
    leaseExpiresAtMillis: Long
)

/** Centralized reject business codes for `DeliveryTransfer` (zero scattered string literals). */
object DeliveryTransferRejectCodes {
  val TransferAlreadyExists: String = "TRANSFER_ALREADY_EXISTS"
  val TransferAlreadyTerminal: String = "TRANSFER_ALREADY_TERMINAL"
  val TransferInvalidId: String = "TRANSFER_INVALID_ID"
  val TransferInvalidEndpoints: String = "TRANSFER_INVALID_ENDPOINTS"
  val UnloadReservationRequired: String = "UNLOAD_RESERVATION_REQUIRED"
  val EmptyProcessBatch: String = "EMPTY_PROCESS_BATCH"
  val TransferInvalidAmount: String = "TRANSFER_INVALID_AMOUNT"
  val TransferIdMismatch: String = "TRANSFER_ID_MISMATCH"
  val TransferNotFound: String = "TRANSFER_NOT_FOUND"
  val TransferAlreadyAcquiring: String = "TRANSFER_ALREADY_ACQUIRING"
  val TransferAlreadyInTransit: String = "TRANSFER_ALREADY_IN_TRANSIT"
  val TransferAlreadyDepositing: String = "TRANSFER_ALREADY_DEPOSITING"
  val TransferInvalidStage: String = "TRANSFER_INVALID_STAGE"
  val TransferSourceNotReady: String = "TRANSFER_SOURCE_NOT_READY"
  val ReservationExpired: String = "RESERVATION_EXPIRED"
  val TransferVerificationRequired: String = "TRANSFER_VERIFICATION_REQUIRED"
  val TransferStaleAttemptEpoch: String = "TRANSFER_STALE_ATTEMPT_EPOCH"
  val TransferSourceDepartureUnconfirmed: String = "TRANSFER_SOURCE_DEPARTURE_UNCONFIRMED"
  val ReservationMismatch: String = "RESERVATION_MISMATCH"
  val TransferDestinationAlreadyReserved: String = "TRANSFER_DESTINATION_ALREADY_RESERVED"
  val TransferDivertBudgetExhausted: String = "TRANSFER_DIVERT_BUDGET_EXHAUSTED"
  val CustodyKeyInvalid: String = "CUSTODY_KEY_INVALID"
  val TransferDepositReceiptInvalid: String = "TRANSFER_DEPOSIT_RECEIPT_INVALID"
  val ControlPermissionDenied: String = "CONTROL_PERMISSION_DENIED"
  val ControlAuditRequired: String = "CONTROL_AUDIT_REQUIRED"
  val TransferNotInVerification: String = "TRANSFER_NOT_IN_VERIFICATION"
  val TransferCannotConfirmDeliveredFromAcquiring: String = "TRANSFER_CANNOT_CONFIRM_DELIVERED_FROM_ACQUIRING"
  val TransferDestinationUnbound: String = "TRANSFER_DESTINATION_UNBOUND"
  val InvalidSettings: String = "TRANSFER_INVALID_SETTINGS"
  val SerializationBindingMissing: String = "TRANSFER_SERIALIZATION_BINDING_MISSING"
}

/** Canonical custody stage names aligned 1:1 with `monarch_statecharts.json` Region 1 (`CustodyStage`). */
object DeliveryTransferStageNames {
  val Uninitialized: String = "Uninitialized"
  val Planned: String = "Planned"
  val Acquiring: String = "Acquiring"
  val InTransit: String = "InTransit"
  val Depositing: String = "Depositing"
  val Delivered: String = "Delivered"
  val AbortedAtSource: String = "AbortedAtSource"
}

/** Canonical destination binding names aligned 1:1 with `monarch_statecharts.json` Region 2 (`DestBinding`). */
object TransferDestBindingNames {
  val Unbound: String = "Unbound"
  val Reserved: String = "Reserved"
}

/** Canonical verification status names aligned 1:1 with `monarch_statecharts.json` Region 3 (`Verification`). */
object TransferVerificationStatusNames {
  val Clear: String = "Clear"
  val VerificationRequired: String = "VerificationRequired"
}

/** Audited terminal resolution closing sticky `VerificationRequired` cleanly to `Delivered` or `AbortedAtSource`. */
sealed trait TransferVerificationResolution {
  def name: String
}

object TransferVerificationResolution {
  val ConfirmedDeliveredName: String = "ConfirmedDelivered"
  val ConfirmedReturnedToSourceName: String = "ConfirmedReturnedToSource"

  case object ConfirmedDelivered extends TransferVerificationResolution {
    override val name: String = ConfirmedDeliveredName
  }

  case object ConfirmedReturnedToSource extends TransferVerificationResolution {
    override val name: String = ConfirmedReturnedToSourceName
  }

  def fromName(raw: String): Option[TransferVerificationResolution] = raw match {
    case ConfirmedDeliveredName => Some(ConfirmedDelivered)
    case ConfirmedReturnedToSourceName => Some(ConfirmedReturnedToSource)
    case _ => None
  }
}

/** Validated, fully parameterized runtime settings for `DeliveryTransfer` (zero hardcoded defaults per §9.3, zero dead
  * fields per `C-05` / `R-34`).
  */
sealed abstract case class DeliveryTransferSettings private (
    acquireTimeout: FiniteDuration,
    depositTimeout: FiniteDuration,
    maxDiverts: Long,
    snapshotEvery: Int,
    keepNSnapshots: Int
)

object DeliveryTransferSettings {

  def create(
      acquireTimeout: FiniteDuration,
      depositTimeout: FiniteDuration,
      maxDiverts: Long,
      snapshotEvery: Int,
      keepNSnapshots: Int
  ): Either[RejectCode, DeliveryTransferSettings] =
    for {
      _ <- requirePositiveDuration("acquireTimeout", acquireTimeout)
      _ <- requirePositiveDuration("depositTimeout", depositTimeout)
      _ <- requireNonNegativeLong("maxDiverts", maxDiverts)
      _ <- requirePositiveInt("snapshotEvery", snapshotEvery)
      _ <- requirePositiveInt("keepNSnapshots", keepNSnapshots)
    } yield new DeliveryTransferSettings(
      acquireTimeout = acquireTimeout,
      depositTimeout = depositTimeout,
      maxDiverts = maxDiverts,
      snapshotEvery = snapshotEvery,
      keepNSnapshots = keepNSnapshots
    ) {}

  private def requirePositiveDuration(name: String, d: FiniteDuration): Either[RejectCode, Unit] =
    if (d.toMillis >= 1L) Right(())
    else Left(CoreRejectCodes.harmless(s"${DeliveryTransferRejectCodes.InvalidSettings}:$name"))

  private def requireNonNegativeLong(name: String, value: Long): Either[RejectCode, Unit] =
    if (value >= 0L) Right(())
    else Left(CoreRejectCodes.harmless(s"${DeliveryTransferRejectCodes.InvalidSettings}:$name"))

  private def requirePositiveInt(name: String, value: Int): Either[RejectCode, Unit] =
    if (value > 0) Right(())
    else Left(CoreRejectCodes.harmless(s"${DeliveryTransferRejectCodes.InvalidSettings}:$name"))
}

/** Read-only snapshot view of `DeliveryTransfer` aligned with P0 §4.3 `DeliveryTransferView` and exposing all 5 pure
  * Statechart `derivedFields` with 100% `State.derived == View.derived` parity across all stages.
  */
final case class DeliveryTransferView(
    transferId: TransferId,
    processBatchId: Option[ProcessBatchId],
    workOrderId: Option[WorkOrderId],
    lotId: Option[LotId],
    itemCount: Long,
    amountMinor: Long,
    custodyStage: String,
    destBinding: String,
    verificationStatus: String,
    driverHookActive: Boolean,
    sourceLocation: Option[CustodyLocationRef],
    destLocation: Option[CustodyLocationRef],
    reservationId: Option[CustodyReservationId],
    leaseExpiresAtMillis: Option[Long],
    custodyKey: Option[CustodyKey],
    attemptEpoch: Long,
    divertCount: Long,
    conveyanceUnitId: Option[ConveyanceUnitId],
    faultDetail: Option[TransferFaultDetail],
    terminalRecord: Option[TransferTerminalRecord],
    updatedAtMillis: Long
) {
  def hasConveyanceUnit: Boolean = conveyanceUnitId.isDefined

  def holdsCustody: Boolean =
    custodyStage == DeliveryTransferStageNames.InTransit ||
      custodyStage == DeliveryTransferStageNames.Depositing

  def sourceReleased: Boolean =
    custodyStage == DeliveryTransferStageNames.InTransit ||
      custodyStage == DeliveryTransferStageNames.Depositing ||
      custodyStage == DeliveryTransferStageNames.Delivered

  def isTerminal: Boolean =
    custodyStage == DeliveryTransferStageNames.Delivered ||
      custodyStage == DeliveryTransferStageNames.AbortedAtSource

  def needsReReservation: Boolean =
    custodyStage == DeliveryTransferStageNames.InTransit &&
      destBinding == TransferDestBindingNames.Unbound &&
      verificationStatus == TransferVerificationStatusNames.Clear

  def canDispatchDeposit: Boolean =
    custodyStage == DeliveryTransferStageNames.InTransit &&
      destBinding == TransferDestBindingNames.Reserved &&
      verificationStatus == TransferVerificationStatusNames.Clear
}

/** Side-effect callbacks invoked ONLY inside `thenRun`/`thenReply` after durable journal persistence in
  * `DeliveryTransfer`'s Runtime Shell (never during `eventHandler`/`RecoveryCompleted`).
  */
final case class DeliveryTransferCallbacks(
    onTransferPlanned: DeliveryTransferEvent.TransferPlanned => Unit = _ => (),
    onMaterialAcquired: DeliveryTransferEvent.TransferMaterialAcquired => Unit = _ => (),
    onReservationLostInTransit: DeliveryTransferEvent.TransferReservationLostInTransit => Unit = _ => (),
    onDivertedReservationBound: DeliveryTransferEvent.TransferDivertedReservationBound => Unit = _ => (),
    onVerificationRequired: DeliveryTransferFaultEvent => Unit = _ => (),
    onTransferTerminal: DeliveryTransferView => Unit = _ => ()
)

object DeliveryTransferCallbacks {
  val NoOp: DeliveryTransferCallbacks = DeliveryTransferCallbacks()
}

/** Partitioned sealed command protocol for `DeliveryTransfer` (zero `case _` wildcards, `CCN <= 10`). */
sealed trait DeliveryTransferCommand

sealed trait DeliveryTransferPlanOrAbortCommand extends DeliveryTransferCommand {
  def replyTo: ActorRef[Either[RejectCode, DeliveryTransferView]]
}

sealed trait DeliveryTransferMovementCommand extends DeliveryTransferCommand {
  def replyTo: ActorRef[Either[RejectCode, DeliveryTransferView]]
}

sealed trait DeliveryTransferFaultOrVerifyCommand extends DeliveryTransferCommand {
  def replyTo: ActorRef[Either[RejectCode, DeliveryTransferView]]
}

sealed trait DeliveryTransferQueryOrInternalCommand extends DeliveryTransferCommand

object DeliveryTransferCommand {

  final case class PlanTransferCommand(
      transferId: TransferId,
      processBatchId: ProcessBatchId,
      workOrderId: WorkOrderId,
      lotId: LotId,
      sourceLocation: CustodyLocationRef,
      destLocation: CustodyLocationRef,
      destinationReservation: Option[DestinationReservationProof],
      itemCount: Long,
      amountMinor: Long,
      conveyanceUnitId: Option[ConveyanceUnitId],
      replyTo: ActorRef[Either[RejectCode, DeliveryTransferView]]
  ) extends DeliveryTransferPlanOrAbortCommand

  final case class AbortPlannedTransferCommand(
      transferId: TransferId,
      reason: String,
      replyTo: ActorRef[Either[RejectCode, DeliveryTransferView]]
  ) extends DeliveryTransferPlanOrAbortCommand

  final case class BeginAcquireCommand(
      transferId: TransferId,
      sourceReadyForUnload: Boolean,
      replyTo: ActorRef[Either[RejectCode, DeliveryTransferView]]
  ) extends DeliveryTransferMovementCommand

  final case class RecordMaterialAcquiredCommand(
      transferId: TransferId,
      attemptEpoch: Long,
      sourceDepartureConfirmed: Boolean,
      replyTo: ActorRef[Either[RejectCode, DeliveryTransferView]]
  ) extends DeliveryTransferMovementCommand

  final case class RecordReservationLostInTransitCommand(
      transferId: TransferId,
      lostReservationId: CustodyReservationId,
      reason: String,
      replyTo: ActorRef[Either[RejectCode, DeliveryTransferView]]
  ) extends DeliveryTransferMovementCommand

  final case class BindDivertedReservationCommand(
      transferId: TransferId,
      newDestLocation: CustodyLocationRef,
      newReservation: Option[DestinationReservationProof],
      replyTo: ActorRef[Either[RejectCode, DeliveryTransferView]]
  ) extends DeliveryTransferMovementCommand

  final case class BeginDepositCommand(
      transferId: TransferId,
      custodyKey: CustodyKey,
      replyTo: ActorRef[Either[RejectCode, DeliveryTransferView]]
  ) extends DeliveryTransferMovementCommand

  final case class RecordDepositConfirmedCommand(
      transferId: TransferId,
      attemptEpoch: Long,
      depositReceiptId: String,
      replyTo: ActorRef[Either[RejectCode, DeliveryTransferView]]
  ) extends DeliveryTransferMovementCommand

  final case class RecordAcquireFaultCommand(
      transferId: TransferId,
      attemptEpoch: Long,
      reason: String,
      replyTo: ActorRef[Either[RejectCode, DeliveryTransferView]]
  ) extends DeliveryTransferFaultOrVerifyCommand

  final case class RecordInTransitFaultCommand(
      transferId: TransferId,
      attemptEpoch: Long,
      reason: String,
      replyTo: ActorRef[Either[RejectCode, DeliveryTransferView]]
  ) extends DeliveryTransferFaultOrVerifyCommand

  final case class RecordDepositFaultCommand(
      transferId: TransferId,
      attemptEpoch: Long,
      reason: String,
      replyTo: ActorRef[Either[RejectCode, DeliveryTransferView]]
  ) extends DeliveryTransferFaultOrVerifyCommand

  final case class ResolveTransferVerificationCommand(
      transferId: TransferId,
      actor: ControlActorContext,
      resolution: TransferVerificationResolution,
      replyTo: ActorRef[Either[RejectCode, DeliveryTransferView]]
  ) extends DeliveryTransferFaultOrVerifyCommand

  final case class GetTransferSnapshot(
      replyTo: ActorRef[DeliveryTransferView]
  ) extends DeliveryTransferQueryOrInternalCommand

  private[custody] final case class ReconcileRecoveryCommand(
      replyTo: ActorRef[DeliveryTransferView]
  ) extends DeliveryTransferQueryOrInternalCommand

  private[custody] final case class AcquireTimeoutTimerTick(
      expectedEpoch: Long
  ) extends DeliveryTransferQueryOrInternalCommand

  private[custody] final case class DepositTimeoutTimerTick(
      expectedEpoch: Long
  ) extends DeliveryTransferQueryOrInternalCommand

  private[custody] final case class AcquireHookSettled(
      attemptEpoch: Long,
      result: ConveyanceAcquireResult
  ) extends DeliveryTransferQueryOrInternalCommand

  private[custody] final case class TransitHookSettled(
      attemptEpoch: Long,
      result: ConveyanceTransitResult
  ) extends DeliveryTransferQueryOrInternalCommand

  private[custody] final case class DepositHookSettled(
      attemptEpoch: Long,
      result: ConveyanceDepositResult
  ) extends DeliveryTransferQueryOrInternalCommand
}

/** Fail-closed startup verification that `DeliveryTransferEvent` and `DeliveryTransferState` bind exclusively to
  * Protobuf (`R-22`).
  */
object DeliveryTransferSerialization {

  def validate(system: ActorSystem[_]): Either[RejectCode, Unit] = {
    val serialization = SerializationExtension(system)
    val requiredTypes: Vector[(String, Class[_ <: AnyRef])] = Vector(
      "DeliveryTransferEvent" -> classOf[DeliveryTransferEvent],
      "DeliveryTransferState" -> classOf[DeliveryTransferState]
    )
    val invalid = requiredTypes.flatMap { case (label, clazz) =>
      try {
        val ser = serialization.serializerFor(clazz)
        if (ser.identifier == DeliveryTransferSerializer.Identifier) None
        else Some(s"$label:${ser.getClass.getName}")
      } catch {
        case _: java.io.NotSerializableException =>
          Some(s"$label:unbound")
      }
    }
    if (invalid.isEmpty) Right(())
    else {
      Left(
        CoreRejectCodes.harmless(
          s"${DeliveryTransferRejectCodes.SerializationBindingMissing}:${invalid.mkString(",")}"
        )
      )
    }
  }
}

package net.imadz.monarch.persistence.custody

import akka.actor.typed.{ActorRef, ActorSystem}
import akka.serialization.SerializationExtension
import net.imadz.monarch.domain._
import net.imadz.monarch.persistence.controlplane.ControlActorContext

import scala.concurrent.duration.FiniteDuration

/** Centralized reject business codes for `CustodyReBatch` (zero scattered string literals). */
object CustodyReBatchRejectCodes {
  val AlreadyExists: String = "REBATCH_ALREADY_EXISTS"
  val AlreadyTerminal: String = "REBATCH_ALREADY_TERMINAL"
  val InvalidId: String = "REBATCH_INVALID_ID"
  val EmptySources: String = "REBATCH_EMPTY_SOURCES"
  val EmptyTargets: String = "REBATCH_EMPTY_TARGETS"
  val CrossWorkOrderForbidden: String = "REBATCH_CROSS_WORKORDER_FORBIDDEN"
  val LotIdMutationForbidden: String = "REBATCH_LOT_ID_MUTATION_FORBIDDEN"
  val EmptyProcessBatch: String = "EMPTY_PROCESS_BATCH"
  val NegativeAmount: String = "REBATCH_NEGATIVE_AMOUNT"
  val ItemConservationMismatch: String = "REBATCH_ITEM_CONSERVATION_MISMATCH"
  val AmountConservationMismatch: String = "REBATCH_AMOUNT_CONSERVATION_MISMATCH"
  val IdMismatch: String = "REBATCH_ID_MISMATCH"
  val NotFound: String = "REBATCH_NOT_FOUND"
  val InvalidPhase: String = "REBATCH_INVALID_PHASE"
  val VerificationRequired: String = "REBATCH_VERIFICATION_REQUIRED"
  val LineageReceiptInvalid: String = "REBATCH_LINEAGE_RECEIPT_INVALID"
  val CompensationIncomplete: String = "REBATCH_COMPENSATION_INCOMPLETE"
  val NotInVerification: String = "REBATCH_NOT_IN_VERIFICATION"
  val CannotCompleteFromCompensation: String = "REBATCH_CANNOT_COMPLETE_FROM_COMPENSATION"
  val ControlPermissionDenied: String = "CONTROL_PERMISSION_DENIED"
  val ControlAuditRequired: String = "CONTROL_AUDIT_REQUIRED"
  val InvalidSettings: String = "REBATCH_INVALID_SETTINGS"
  val SerializationBindingMissing: String = "REBATCH_SERIALIZATION_BINDING_MISSING"
}

/** Canonical Saga phase names aligned 1:1 with `monarch_statecharts.json` Region 1 (`SagaPhase`). */
object CustodyReBatchPhaseNames {
  val Uninitialized: String = "Uninitialized"
  val LockingSources: String = "LockingSources"
  val CommittingLineage: String = "CommittingLineage"
  val MaterializingTargets: String = "MaterializingTargets"
  val CompensatingLocks: String = "CompensatingLocks"
  val Completed: String = "Completed"
  val Aborted: String = "Aborted"
}

/** Canonical verification status names aligned 1:1 with `monarch_statecharts.json` Region 2 (`Verification`). */
object ReBatchVerificationStatusNames {
  val Clear: String = "Clear"
  val VerificationRequired: String = "VerificationRequired"
}

/** Audited terminal resolution closing sticky `VerificationRequired` cleanly to `Completed` or `Aborted`. */
sealed trait ReBatchVerificationResolution {
  def name: String
}

object ReBatchVerificationResolution {
  val ConfirmedCompletedName: String = "ConfirmedCompleted"
  val ConfirmedAbortedName: String = "ConfirmedAborted"

  case object ConfirmedCompleted extends ReBatchVerificationResolution {
    override val name: String = ConfirmedCompletedName
  }

  case object ConfirmedAborted extends ReBatchVerificationResolution {
    override val name: String = ConfirmedAbortedName
  }

  def fromName(raw: String): Option[ReBatchVerificationResolution] = raw match {
    case ConfirmedCompletedName => Some(ConfirmedCompleted)
    case ConfirmedAbortedName => Some(ConfirmedAborted)
    case _ => None
  }
}

/** Validated, fully parameterized runtime settings for `CustodyReBatch` (zero hardcoded defaults per §9.3, zero dead
  * fields per `C-05` / `R-34`, no tautological `FiniteDuration` upper bounds per `R-35`).
  */
sealed abstract case class CustodyReBatchSettings private (
    lockAcquisitionTimeout: FiniteDuration,
    compensationRetryBackoff: FiniteDuration,
    snapshotEvery: Int,
    keepNSnapshots: Int
)

object CustodyReBatchSettings {

  def create(
      lockAcquisitionTimeout: FiniteDuration,
      compensationRetryBackoff: FiniteDuration,
      snapshotEvery: Int,
      keepNSnapshots: Int
  ): Either[RejectCode, CustodyReBatchSettings] =
    for {
      _ <- requirePositiveDuration("lockAcquisitionTimeout", lockAcquisitionTimeout)
      _ <- requirePositiveDuration("compensationRetryBackoff", compensationRetryBackoff)
      _ <- requirePositiveInt("snapshotEvery", snapshotEvery)
      _ <- requirePositiveInt("keepNSnapshots", keepNSnapshots)
    } yield new CustodyReBatchSettings(
      lockAcquisitionTimeout = lockAcquisitionTimeout,
      compensationRetryBackoff = compensationRetryBackoff,
      snapshotEvery = snapshotEvery,
      keepNSnapshots = keepNSnapshots
    ) {}

  private def requirePositiveDuration(name: String, d: FiniteDuration): Either[RejectCode, Unit] =
    if (d.toMillis >= 1L) Right(())
    else Left(CoreRejectCodes.harmless(s"${CustodyReBatchRejectCodes.InvalidSettings}:$name"))

  private def requirePositiveInt(name: String, value: Int): Either[RejectCode, Unit] =
    if (value > 0) Right(())
    else Left(CoreRejectCodes.harmless(s"${CustodyReBatchRejectCodes.InvalidSettings}:$name"))
}

/** Read-only snapshot view of `CustodyReBatch` aligned with P0 §4.3 `CustodyReBatchView` and exposing all 4 pure
  * Statechart `derivedFields` with 100% `State.derived == View.derived` parity across all phases.
  */
final case class CustodyReBatchView(
    reBatchId: ReBatchId,
    workOrderId: Option[WorkOrderId],
    lotId: Option[LotId],
    reBatchPhase: String,
    verificationStatus: String,
    driverHookActive: Boolean,
    sources: Vector[ReBatchSourceSpec],
    targets: Vector[ReBatchTargetSpec],
    sourceItemsTotal: Long,
    targetItemsTotal: Long,
    sourceAmountMinorTotal: Long,
    targetAmountMinorTotal: Long,
    lineageReceiptId: Option[String],
    lockFailureReason: Option[String],
    faultDetail: Option[ReBatchFaultDetail],
    terminalRecord: Option[ReBatchTerminalRecord],
    updatedAtMillis: Long
) {
  def isTerminal: Boolean =
    reBatchPhase == CustodyReBatchPhaseNames.Completed ||
      reBatchPhase == CustodyReBatchPhaseNames.Aborted

  def itemsConserved: Boolean = sourceItemsTotal == targetItemsTotal

  def amountConserved: Boolean = sourceAmountMinorTotal == targetAmountMinorTotal

  def lineageCommitted: Boolean =
    reBatchPhase == CustodyReBatchPhaseNames.MaterializingTargets ||
      reBatchPhase == CustodyReBatchPhaseNames.Completed
}

/** Side-effect callbacks invoked ONLY inside `thenRun`/`thenReply` after durable journal persistence in
  * `CustodyReBatch`'s Runtime Shell (never during `eventHandler`/`RecoveryCompleted`).
  */
final case class CustodyReBatchCallbacks(
    onReBatchInitiated: CustodyReBatchEvent.ReBatchInitiated => Unit = _ => (),
    onSourcesLocked: CustodyReBatchEvent.ReBatchSourcesLocked => Unit = _ => (),
    onLineageCommitted: CustodyReBatchEvent.ReBatchLineageCommitted => Unit = _ => (),
    onCompensationStarted: CustodyReBatchEvent.ReBatchSourceLockFailed => Unit = _ => (),
    onVerificationRequired: CustodyReBatchEvent.ReBatchFaultRecorded => Unit = _ => (),
    onReBatchTerminal: CustodyReBatchView => Unit = _ => ()
)

object CustodyReBatchCallbacks {
  val NoOp: CustodyReBatchCallbacks = CustodyReBatchCallbacks()
}

/** Partitioned sealed command protocol for `CustodyReBatch` (zero `case _` wildcards, `CCN <= 10`). */
sealed trait CustodyReBatchCommand

sealed trait CustodyReBatchProgressionCommand extends CustodyReBatchCommand {
  def replyTo: ActorRef[Either[RejectCode, CustodyReBatchView]]
}

sealed trait CustodyReBatchFaultOrCompCommand extends CustodyReBatchCommand {
  def replyTo: ActorRef[Either[RejectCode, CustodyReBatchView]]
}

sealed trait CustodyReBatchQueryOrInternalCommand extends CustodyReBatchCommand

object CustodyReBatchCommand {

  final case class InitiateReBatchCommand(
      reBatchId: ReBatchId,
      workOrderId: WorkOrderId,
      lotId: LotId,
      sources: Vector[ReBatchSourceSpec],
      targets: Vector[ReBatchTargetSpec],
      replyTo: ActorRef[Either[RejectCode, CustodyReBatchView]]
  ) extends CustodyReBatchProgressionCommand

  final case class RecordSourcesLockedCommand(
      reBatchId: ReBatchId,
      lockedItemsTotal: Long,
      lockedAmountMinorTotal: Long,
      replyTo: ActorRef[Either[RejectCode, CustodyReBatchView]]
  ) extends CustodyReBatchProgressionCommand

  final case class RecordLineageCommittedCommand(
      reBatchId: ReBatchId,
      lineageReceiptId: String,
      replyTo: ActorRef[Either[RejectCode, CustodyReBatchView]]
  ) extends CustodyReBatchProgressionCommand

  final case class RecordTargetsMaterializedCommand(
      reBatchId: ReBatchId,
      materializedItemsTotal: Long,
      materializedAmountMinorTotal: Long,
      replyTo: ActorRef[Either[RejectCode, CustodyReBatchView]]
  ) extends CustodyReBatchProgressionCommand

  final case class RecordSourceLockFailedCommand(
      reBatchId: ReBatchId,
      hasPartialLocks: Boolean,
      reason: String,
      replyTo: ActorRef[Either[RejectCode, CustodyReBatchView]]
  ) extends CustodyReBatchFaultOrCompCommand

  final case class RecordLocksCompensatedCommand(
      reBatchId: ReBatchId,
      allLocksReleased: Boolean,
      replyTo: ActorRef[Either[RejectCode, CustodyReBatchView]]
  ) extends CustodyReBatchFaultOrCompCommand

  final case class RecordReBatchFaultCommand(
      reBatchId: ReBatchId,
      reason: String,
      replyTo: ActorRef[Either[RejectCode, CustodyReBatchView]]
  ) extends CustodyReBatchFaultOrCompCommand

  final case class ResolveReBatchVerificationCommand(
      reBatchId: ReBatchId,
      actor: ControlActorContext,
      resolution: ReBatchVerificationResolution,
      verifiedTargetItemsTotal: Long,
      verifiedTargetAmountMinorTotal: Long,
      replyTo: ActorRef[Either[RejectCode, CustodyReBatchView]]
  ) extends CustodyReBatchFaultOrCompCommand

  final case class GetReBatchSnapshot(
      replyTo: ActorRef[CustodyReBatchView]
  ) extends CustodyReBatchQueryOrInternalCommand

  private[custody] final case class ReconcileReBatchRecoveryCommand(
      replyTo: ActorRef[CustodyReBatchView]
  ) extends CustodyReBatchQueryOrInternalCommand

  private[custody] final case class LockAcquisitionTimeoutTick(
      expectedEpoch: Long
  ) extends CustodyReBatchQueryOrInternalCommand

  private[custody] final case class CompensationRetryTimerTick(
      expectedEpoch: Long,
      scheduledAtMillis: Long
  ) extends CustodyReBatchQueryOrInternalCommand

  private[custody] final case class LockSourcesHookSettled(
      hookEpoch: Long,
      result: ReBatchLockSourcesResult
  ) extends CustodyReBatchQueryOrInternalCommand

  private[custody] final case class CommitLineageHookSettled(
      hookEpoch: Long,
      result: ReBatchCommitLineageResult
  ) extends CustodyReBatchQueryOrInternalCommand

  private[custody] final case class MaterializeTargetsHookSettled(
      hookEpoch: Long,
      result: ReBatchMaterializeTargetsResult
  ) extends CustodyReBatchQueryOrInternalCommand

  private[custody] final case class CompensateLocksHookSettled(
      hookEpoch: Long,
      result: ReBatchCompensateLocksResult
  ) extends CustodyReBatchQueryOrInternalCommand
}

/** Fail-closed startup verification that `CustodyReBatchEvent` and `CustodyReBatchState` bind exclusively to Protobuf
  * (`R-22`).
  */
object CustodyReBatchSerialization {

  def validate(system: ActorSystem[_]): Either[RejectCode, Unit] = {
    val serialization = SerializationExtension(system)
    val requiredTypes: Vector[(String, Class[_ <: AnyRef])] = Vector(
      "CustodyReBatchEvent" -> classOf[CustodyReBatchEvent],
      "CustodyReBatchState" -> classOf[CustodyReBatchState]
    )
    val invalid = requiredTypes.flatMap { case (label, clazz) =>
      try {
        val ser = serialization.serializerFor(clazz)
        if (ser.identifier == CustodyReBatchSerializer.Identifier) None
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
          s"${CustodyReBatchRejectCodes.SerializationBindingMissing}:${invalid.mkString(",")}"
        )
      )
    }
  }
}

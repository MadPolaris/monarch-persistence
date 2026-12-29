package net.imadz.monarch.persistence.custody

import akka.actor.typed.{ActorRef, ActorSystem}
import akka.serialization.SerializationExtension
import net.imadz.monarch.domain._
import net.imadz.monarch.persistence.controlplane.ControlActorContext

import scala.concurrent.duration.FiniteDuration

/** Strong domain identifiers for L1 spatial custody pools. */
final case class CustodyPoolId(value: String) extends AnyVal
final case class CustodyPartitionId(value: String) extends AnyVal
final case class CustodySlotId(value: String) extends AnyVal
final case class CustodyReservationId(value: String) extends AnyVal
final case class CustodyEntryId(value: String) extends AnyVal
final case class CustodyKey(value: String) extends AnyVal
final case class ReBatchId(value: String) extends AnyVal

/** Centralized reject business codes for `CustodyPool` and `BatchDispatchComparator` (zero scattered literals). */
object CustodyPoolRejectCodes {
  val PoolAlreadyInitialized: String = "CUSTODY_POOL_ALREADY_INITIALIZED"
  val PoolClosed: String = "CUSTODY_POOL_CLOSED"
  val InvalidPoolId: String = "CUSTODY_INVALID_POOL_ID"
  val InvalidSlotId: String = "CUSTODY_INVALID_SLOT_ID"
  val InvalidReservationId: String = "CUSTODY_INVALID_RESERVATION_ID"
  val InvalidEntryId: String = "CUSTODY_INVALID_ENTRY_ID"
  val InvalidBatchIdentity: String = "CUSTODY_INVALID_BATCH_IDENTITY"
  val EntryAlreadyExists: String = "CUSTODY_ENTRY_ALREADY_EXISTS"
  val InvalidZoneKind: String = "CUSTODY_INVALID_ZONE_KIND"
  val InvalidAreaBinding: String = "CUSTODY_INVALID_AREA_BINDING"
  val InvalidCapacityConfig: String = "CUSTODY_INVALID_CAPACITY_CONFIG"
  val PartitionExceedsGlobalCap: String = "CUSTODY_PARTITION_EXCEEDS_GLOBAL_CAP"
  val PoolIdMismatch: String = "CUSTODY_POOL_ID_MISMATCH"
  val PoolNotInitialized: String = "CUSTODY_POOL_NOT_INITIALIZED"
  val PoolDraining: String = "CUSTODY_POOL_DRAINING"
  val SlotNotVacant: String = "CUSTODY_SLOT_NOT_VACANT"
  val PartitionNotFound: String = "CUSTODY_PARTITION_NOT_FOUND"
  val ReservationAlreadyExists: String = "CUSTODY_RESERVATION_ALREADY_EXISTS"
  val DuplicateLocation: String = "CUSTODY_DUPLICATE_LOCATION"
  val InvalidAmount: String = "CUSTODY_INVALID_AMOUNT"
  val InvalidLeaseTtl: String = "CUSTODY_INVALID_LEASE_TTL"
  val PoolFull: String = "CUSTODY_POOL_FULL"
  val PartitionFull: String = "CUSTODY_PARTITION_FULL"
  val ReservationNotFound: String = "CUSTODY_RESERVATION_NOT_FOUND"
  val ReservationAlreadyDeposited: String = "CUSTODY_RESERVATION_ALREADY_DEPOSITED"
  val ReservationExpired: String = "RESERVATION_EXPIRED"
  val ReservationMismatch: String = "RESERVATION_MISMATCH"
  val InvalidItemCount: String = "CUSTODY_INVALID_ITEM_COUNT"
  val LedgerCountMismatch: String = "CUSTODY_LEDGER_COUNT_MISMATCH"
  val LedgerAmountMismatch: String = "CUSTODY_LEDGER_AMOUNT_MISMATCH"
  val KeyInvalid: String = "CUSTODY_KEY_INVALID"
  val EntryNotFound: String = "CUSTODY_ENTRY_NOT_FOUND"
  val SlotNotDeposited: String = "CUSTODY_SLOT_NOT_DEPOSITED"
  val EntryLockedForReBatch: String = "CUSTODY_ENTRY_LOCKED_FOR_REBATCH"
  val KeyMismatch: String = "CUSTODY_KEY_MISMATCH"
  val DestinationUnauthorized: String = "CUSTODY_DESTINATION_UNAUTHORIZED"
  val InvalidReBatchId: String = "CUSTODY_INVALID_REBATCH_ID"
  val CrossWorkOrderForbidden: String = "CUSTODY_REBATCH_CROSS_WORKORDER_FORBIDDEN"
  val EntryAlreadyLocked: String = "CUSTODY_ENTRY_ALREADY_LOCKED"
  val EntryNotLocked: String = "CUSTODY_ENTRY_NOT_LOCKED"
  val ReBatchLockMismatch: String = "CUSTODY_REBATCH_LOCK_MISMATCH"
  val LineageNotCommitted: String = "CUSTODY_REBATCH_LINEAGE_NOT_COMMITTED"
  val InvalidDwellThresholds: String = "CUSTODY_INVALID_DWELL_THRESHOLDS"
  val PoolNotDraining: String = "CUSTODY_POOL_NOT_DRAINING"
  val PoolNotEmpty: String = "CUSTODY_POOL_NOT_EMPTY"
  val InvalidSettings: String = "CUSTODY_INVALID_SETTINGS"
  val SerializationBindingMissing: String = "CUSTODY_SERIALIZATION_BINDING_MISSING"

  val ComparatorInvalidBatch: String = "DISPATCH_COMPARATOR_INVALID_BATCH"
  val ComparatorInvalidPriority: String = "DISPATCH_COMPARATOR_INVALID_PRIORITY"
  val ComparatorInvalidTimestamp: String = "DISPATCH_COMPARATOR_INVALID_TIMESTAMP"
  val ComparatorClockSkew: String = "DISPATCH_COMPARATOR_CLOCK_SKEW"
}

/** Spatial custody zone classification (`AreaOutput` and `AreaStaging` require `boundAreaId`; `SharedStaging` forbids
  * it).
  */
sealed trait CustodyZoneKind {
  def name: String
  def requiresBoundArea: Boolean
}

object CustodyZoneKind {
  val AreaOutputName: String = "AreaOutput"
  val AreaStagingName: String = "AreaStaging"
  val SharedStagingName: String = "SharedStaging"

  case object AreaOutput extends CustodyZoneKind {
    override val name: String = AreaOutputName
    override val requiresBoundArea: Boolean = true
  }

  case object AreaStaging extends CustodyZoneKind {
    override val name: String = AreaStagingName
    override val requiresBoundArea: Boolean = true
  }

  case object SharedStaging extends CustodyZoneKind {
    override val name: String = SharedStagingName
    override val requiresBoundArea: Boolean = false
  }

  def fromName(raw: String): Option[CustodyZoneKind] = raw match {
    case AreaOutputName => Some(AreaOutput)
    case AreaStagingName => Some(AreaStaging)
    case SharedStagingName => Some(SharedStaging)
    case _ => None
  }
}

/** Canonical phase names aligned 1:1 with `monarch_statecharts.json` Region 1 (`PoolLifecycle`). */
object CustodyPoolPhaseNames {
  val Uninitialized: String = "Uninitialized"
  val Active: String = "Active"
  val Draining: String = "Draining"
  val Closed: String = "Closed"
}

/** Canonical slot state names aligned 1:1 with `monarch_statecharts.json` Region 2 (`TrackedSlot`). */
object CustodySlotStateNames {
  val Vacant: String = "Vacant"
  val Reserved: String = "Reserved"
  val Occupied: String = "Occupied"
  val LockedForReBatch: String = "LockedForReBatch"
}

/** Monotonic dwell SLA alert level aligned 1:1 with `monarch_statecharts.json` Region 3 (`DwellAlert`). */
sealed trait DwellAlertLevel {
  def name: String
}

object DwellAlertLevel {
  val NoneName: String = "None"
  val WarningName: String = "Warning"
  val EscalatedName: String = "Escalated"

  case object None extends DwellAlertLevel {
    override val name: String = NoneName
  }

  case object Warning extends DwellAlertLevel {
    override val name: String = WarningName
  }

  case object Escalated extends DwellAlertLevel {
    override val name: String = EscalatedName
  }
}

/** Pure comparator ordering outcome aligned 1:1 with `CustodyPool.EvaluateDispatchPriority`. */
sealed trait DispatchComparisonOutcome {
  def name: String
}

object DispatchComparisonOutcome {
  val NoneName: String = "None"
  val LhsFirstName: String = "LhsFirst"
  val RhsFirstName: String = "RhsFirst"
  val EqualName: String = "Equal"

  case object LhsFirst extends DispatchComparisonOutcome {
    override val name: String = LhsFirstName
  }

  case object RhsFirst extends DispatchComparisonOutcome {
    override val name: String = RhsFirstName
  }

  case object Equal extends DispatchComparisonOutcome {
    override val name: String = EqualName
  }
}

/** Logical partition dual-cap configuration (`maxBatchSlots` + `maxTotalItems`). */
final case class CustodyPartitionCap(
    maxBatchSlots: Long,
    maxTotalItems: Long
)

/** Validated, fully parameterized runtime settings for `CustodyPool` (zero hardcoded defaults per §9.3). */
sealed abstract case class CustodyPoolSettings private (
    defaultReservationLeaseTtl: FiniteDuration,
    dwellWarningThreshold: FiniteDuration,
    dwellEscalationThreshold: FiniteDuration,
    snapshotEvery: Int,
    keepNSnapshots: Int
)

object CustodyPoolSettings {

  def create(
      defaultReservationLeaseTtl: FiniteDuration,
      dwellWarningThreshold: FiniteDuration,
      dwellEscalationThreshold: FiniteDuration,
      snapshotEvery: Int,
      keepNSnapshots: Int
  ): Either[RejectCode, CustodyPoolSettings] =
    for {
      _ <- requirePositiveDuration("defaultReservationLeaseTtl", defaultReservationLeaseTtl)
      _ <- requirePositiveDuration("dwellWarningThreshold", dwellWarningThreshold)
      _ <- requirePositiveDuration("dwellEscalationThreshold", dwellEscalationThreshold)
      _ <- requireEscalationNotBeforeWarning(dwellWarningThreshold, dwellEscalationThreshold)
      _ <- requirePositiveInt("snapshotEvery", snapshotEvery)
      _ <- requirePositiveInt("keepNSnapshots", keepNSnapshots)
    } yield new CustodyPoolSettings(
      defaultReservationLeaseTtl = defaultReservationLeaseTtl,
      dwellWarningThreshold = dwellWarningThreshold,
      dwellEscalationThreshold = dwellEscalationThreshold,
      snapshotEvery = snapshotEvery,
      keepNSnapshots = keepNSnapshots
    ) {}

  private def requirePositiveDuration(name: String, d: FiniteDuration): Either[RejectCode, Unit] =
    if (d.toMillis > 0L) Right(())
    else Left(CoreRejectCodes.harmless(s"${CustodyPoolRejectCodes.InvalidSettings}:$name"))

  private def requireEscalationNotBeforeWarning(
      warn: FiniteDuration,
      esc: FiniteDuration
  ): Either[RejectCode, Unit] =
    if (esc.toMillis >= warn.toMillis) Right(())
    else Left(CoreRejectCodes.harmless(CustodyPoolRejectCodes.InvalidDwellThresholds))

  private def requirePositiveInt(name: String, value: Int): Either[RejectCode, Unit] =
    if (value > 0) Right(())
    else Left(CoreRejectCodes.harmless(s"${CustodyPoolRejectCodes.InvalidSettings}:$name"))
}

/** Per-partition capacity & dual-dimension ledger counters projected into `CustodyPoolView`. */
final case class CustodyPartitionSnapshot(
    partitionId: CustodyPartitionId,
    maxBatchSlots: Long,
    maxTotalItems: Long,
    occupiedSlots: Long,
    reservedSlots: Long,
    occupiedItems: Long,
    reservedItems: Long,
    occupiedAmountMinor: Long,
    reservedAmountMinor: Long
) {
  def partitionFull: Boolean =
    CustodyPoolLedger.isCapacityFull(
      occupiedSlots = occupiedSlots,
      reservedSlots = reservedSlots,
      maxBatchSlots = maxBatchSlots,
      occupiedItems = occupiedItems,
      reservedItems = reservedItems,
      maxTotalItems = maxTotalItems
    )
}

/** Projected slot status for a single `CustodySlotId` including pure Statechart derived predicates. */
final case class CustodySlotSnapshot(
    slotId: CustodySlotId,
    slotState: String,
    dwellAlertLevel: DwellAlertLevel,
    partitionId: Option[CustodyPartitionId],
    reservationId: Option[CustodyReservationId],
    entryId: Option[CustodyEntryId],
    processBatchId: Option[ProcessBatchId],
    reBatchId: Option[ReBatchId],
    itemCount: Long,
    amountMinor: Long,
    leaseExpiresAtMillis: Option[Long],
    storedAtMillis: Option[Long]
) {
  def slotHoldsMaterial: Boolean =
    slotState == CustodySlotStateNames.Occupied || slotState == CustodySlotStateNames.LockedForReBatch

  def leaseTimerArmed: Boolean =
    slotState == CustodySlotStateNames.Reserved

  def dwellTimerArmed: Boolean =
    slotHoldsMaterial && dwellAlertLevel != DwellAlertLevel.Escalated
}

/** Read-only snapshot view of `CustodyPool` exposing all durable ledgers and pure Statechart derived fields. */
final case class CustodyPoolView(
    poolId: CustodyPoolId,
    poolPhase: String,
    zoneKind: Option[CustodyZoneKind],
    boundAreaId: Option[AreaId],
    maxBatchSlots: Long,
    maxTotalItems: Long,
    occupiedSlots: Long,
    reservedSlots: Long,
    occupiedItems: Long,
    reservedItems: Long,
    occupiedAmountMinor: Long,
    reservedAmountMinor: Long,
    partitions: Map[CustodyPartitionId, CustodyPartitionSnapshot],
    slots: Map[CustodySlotId, CustodySlotSnapshot],
    lastComparisonOutcome: Option[DispatchComparisonOutcome],
    audit: Option[CustodyPoolAudit]
) {
  def poolEmpty: Boolean = occupiedSlots == 0L && reservedSlots == 0L
  def hasActiveReservations: Boolean = reservedSlots > 0L
  def hasOccupiedEntries: Boolean = occupiedSlots > 0L
  def globalFull: Boolean =
    (poolPhase == CustodyPoolPhaseNames.Active || poolPhase == CustodyPoolPhaseNames.Draining) &&
      CustodyPoolLedger.isCapacityFull(
        occupiedSlots = occupiedSlots,
        reservedSlots = reservedSlots,
        maxBatchSlots = maxBatchSlots,
        occupiedItems = occupiedItems,
        reservedItems = reservedItems,
        maxTotalItems = maxTotalItems
      )

  def slotStateOf(slotId: CustodySlotId): String =
    slots.get(slotId).map(_.slotState).getOrElse(CustodySlotStateNames.Vacant)

  def dwellAlertLevelOf(slotId: CustodySlotId): DwellAlertLevel =
    slots.get(slotId).map(_.dwellAlertLevel).getOrElse(DwellAlertLevel.None)

  def canWithdrawForDelivery(slotId: CustodySlotId): Boolean =
    (poolPhase == CustodyPoolPhaseNames.Active || poolPhase == CustodyPoolPhaseNames.Draining) &&
      slotStateOf(slotId) == CustodySlotStateNames.Occupied

  def lastComparisonOutcomeName: String =
    lastComparisonOutcome.map(_.name).getOrElse(DispatchComparisonOutcome.NoneName)
}

/** Side-effect callbacks invoked ONLY after durable journal persistence in `CustodyPool` Runtime Shell (never during
  * `eventHandler` replay), aligning with `EquipmentHostCallbacks` / `LotCallbacks` for W2b4-07 coordinator wiring.
  */
final case class CustodyPoolCallbacks(
    onReservationExpired: CustodyPoolEvent.CustodyReservationExpired => Unit = _ => (),
    onDwellAlertEscalated: CustodyPoolEvent.CustodyDwellAlertEscalated => Unit = _ => ()
)

object CustodyPoolCallbacks {
  val NoOp: CustodyPoolCallbacks = CustodyPoolCallbacks()
}

/** Partitioned sealed command protocol for `CustodyPool` (zero `case _` wildcards, `CCN <= 10`). */
sealed trait CustodyPoolCommand
sealed trait CustodyPoolLifecycleCommand extends CustodyPoolCommand {
  def replyTo: ActorRef[Either[RejectCode, CustodyPoolView]]
}
sealed trait CustodyPoolSlotCommand extends CustodyPoolCommand {
  def replyTo: ActorRef[Either[RejectCode, CustodyPoolView]]
}
sealed trait CustodyPoolReservationCommand extends CustodyPoolSlotCommand
sealed trait CustodyPoolMaterialCommand extends CustodyPoolSlotCommand
sealed trait CustodyPoolQueryOrTimerCommand extends CustodyPoolCommand

object CustodyPoolCommand {

  final case class InitializePoolCommand(
      poolId: CustodyPoolId,
      zoneKindName: String,
      boundAreaId: Option[AreaId],
      maxBatchSlots: Long,
      maxTotalItems: Long,
      partitionCaps: Map[CustodyPartitionId, CustodyPartitionCap],
      actor: ControlActorContext,
      replyTo: ActorRef[Either[RejectCode, CustodyPoolView]]
  ) extends CustodyPoolLifecycleCommand

  final case class BeginDrainCommand(
      poolId: CustodyPoolId,
      actor: ControlActorContext,
      replyTo: ActorRef[Either[RejectCode, CustodyPoolView]]
  ) extends CustodyPoolLifecycleCommand

  final case class ResumePoolCommand(
      poolId: CustodyPoolId,
      actor: ControlActorContext,
      replyTo: ActorRef[Either[RejectCode, CustodyPoolView]]
  ) extends CustodyPoolLifecycleCommand

  final case class ClosePoolCommand(
      poolId: CustodyPoolId,
      actor: ControlActorContext,
      replyTo: ActorRef[Either[RejectCode, CustodyPoolView]]
  ) extends CustodyPoolLifecycleCommand

  final case class ReserveSlotCommand(
      poolId: CustodyPoolId,
      slotId: CustodySlotId,
      partitionId: CustodyPartitionId,
      reservationId: CustodyReservationId,
      processBatchId: ProcessBatchId,
      workOrderId: WorkOrderId,
      lotId: LotId,
      originalLotId: OriginalLotId,
      itemCount: Long,
      amountMinor: Long,
      leaseTtlMillis: Option[Long],
      duplicateCustodyElsewhere: Boolean,
      replyTo: ActorRef[Either[RejectCode, CustodyPoolView]]
  ) extends CustodyPoolReservationCommand

  final case class RenewReservationCommand(
      poolId: CustodyPoolId,
      slotId: CustodySlotId,
      reservationId: CustodyReservationId,
      processBatchId: ProcessBatchId,
      newLeaseTtlMillis: Option[Long],
      replyTo: ActorRef[Either[RejectCode, CustodyPoolView]]
  ) extends CustodyPoolReservationCommand

  final case class CancelReservationCommand(
      poolId: CustodyPoolId,
      slotId: CustodySlotId,
      reservationId: CustodyReservationId,
      processBatchId: ProcessBatchId,
      reason: String,
      reservedItemCount: Long,
      reservedAmountMinor: Long,
      replyTo: ActorRef[Either[RejectCode, CustodyPoolView]]
  ) extends CustodyPoolReservationCommand

  final case class ExpireReservationCommand(
      poolId: CustodyPoolId,
      slotId: CustodySlotId,
      reservationId: CustodyReservationId,
      reservedItemCount: Long,
      reservedAmountMinor: Long,
      replyTo: ActorRef[Either[RejectCode, CustodyPoolView]]
  ) extends CustodyPoolReservationCommand

  final case class ConfirmDepositCommand(
      poolId: CustodyPoolId,
      slotId: CustodySlotId,
      entryId: CustodyEntryId,
      reservationId: CustodyReservationId,
      processBatchId: ProcessBatchId,
      custodyKey: CustodyKey,
      depositedItemCount: Long,
      depositedAmountMinor: Long,
      duplicateCustodyElsewhere: Boolean,
      replyTo: ActorRef[Either[RejectCode, CustodyPoolView]]
  ) extends CustodyPoolMaterialCommand

  final case class WithdrawEntryCommand(
      poolId: CustodyPoolId,
      slotId: CustodySlotId,
      entryId: CustodyEntryId,
      custodyKey: CustodyKey,
      destinationAuthorized: Boolean,
      withdrawnItemCount: Long,
      withdrawnAmountMinor: Long,
      replyTo: ActorRef[Either[RejectCode, CustodyPoolView]]
  ) extends CustodyPoolMaterialCommand

  final case class LockEntryForReBatchCommand(
      poolId: CustodyPoolId,
      slotId: CustodySlotId,
      entryId: CustodyEntryId,
      reBatchId: ReBatchId,
      custodyKey: CustodyKey,
      workOrderId: WorkOrderId,
      replyTo: ActorRef[Either[RejectCode, CustodyPoolView]]
  ) extends CustodyPoolMaterialCommand

  final case class ReleaseReBatchLockCommand(
      poolId: CustodyPoolId,
      slotId: CustodySlotId,
      entryId: CustodyEntryId,
      reBatchId: ReBatchId,
      reason: String,
      replyTo: ActorRef[Either[RejectCode, CustodyPoolView]]
  ) extends CustodyPoolMaterialCommand

  final case class ConsumeLockedEntryForReBatchCommand(
      poolId: CustodyPoolId,
      slotId: CustodySlotId,
      entryId: CustodyEntryId,
      reBatchId: ReBatchId,
      lineageCommitted: Boolean,
      consumedItemCount: Long,
      consumedAmountMinor: Long,
      replyTo: ActorRef[Either[RejectCode, CustodyPoolView]]
  ) extends CustodyPoolMaterialCommand

  final case class EscalateDwellAlertCommand(
      poolId: CustodyPoolId,
      slotId: CustodySlotId,
      entryId: CustodyEntryId,
      warningThresholdMillis: Option[Long],
      escalationThresholdMillis: Option[Long],
      replyTo: ActorRef[Either[RejectCode, CustodyPoolView]]
  ) extends CustodyPoolMaterialCommand

  final case class EvaluateDispatchPriorityCommand(
      lhs: BatchDispatchCandidate,
      rhs: BatchDispatchCandidate,
      nowMillis: Long,
      replyTo: ActorRef[Either[RejectCode, DispatchComparisonOutcome]]
  ) extends CustodyPoolQueryOrTimerCommand

  final case class GetPoolSnapshot(
      replyTo: ActorRef[CustodyPoolView]
  ) extends CustodyPoolQueryOrTimerCommand

  private[custody] final case class LeaseExpiryTimerTick(
      slotId: CustodySlotId,
      reservationId: CustodyReservationId
  ) extends CustodyPoolQueryOrTimerCommand

  private[custody] final case class DwellAlertTimerTick(
      slotId: CustodySlotId,
      entryId: CustodyEntryId
  ) extends CustodyPoolQueryOrTimerCommand
}

/** Fail-closed startup verification that `CustodyPoolEvent` and `CustodyPoolState` bind exclusively to Protobuf
  * (`R-22`).
  */
object CustodyPoolSerialization {

  def validate(system: ActorSystem[_]): Either[RejectCode, Unit] = {
    val serialization = SerializationExtension(system)
    val requiredTypes: Vector[(String, Class[_ <: AnyRef])] = Vector(
      "CustodyPoolEvent" -> classOf[CustodyPoolEvent],
      "CustodyPoolState" -> classOf[CustodyPoolState]
    )
    val invalid = requiredTypes.flatMap { case (label, clazz) =>
      try {
        val ser = serialization.serializerFor(clazz)
        if (ser.identifier == CustodyPoolSerializer.Identifier) None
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
          s"${CustodyPoolRejectCodes.SerializationBindingMissing}:${invalid.mkString(",")}"
        )
      )
    }
  }
}

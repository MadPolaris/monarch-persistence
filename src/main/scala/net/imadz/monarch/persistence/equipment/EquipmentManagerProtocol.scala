package net.imadz.monarch.persistence.equipment

import akka.actor.typed.{ActorRef, ActorSystem}
import akka.serialization.SerializationExtension
import net.imadz.monarch.domain._

import scala.concurrent.duration.FiniteDuration

/** Explicit runtime reject codes specific to `EquipmentManager` persistence and coordination. */
object EquipmentManagerRejectCodes {
  val InvalidManagerSettings: String      = "AREA_INVALID_SETTINGS"
  val SerializationBindingMissing: String = "AREA_SERIALIZATION_BINDING_MISSING"
  val UnknownEquipmentHost: String        = "AREA_UNKNOWN_EQUIPMENT_HOST"
  val AreaMaintenanceDraining: String     = "AREA_MAINTENANCE_DRAINING"
}

/** Validated, fully parameterized settings for `EquipmentManager` (zero hardcoded defaults per §9.3). */
sealed abstract case class EquipmentManagerSettings private (
    capacity: Capacity,
    groupingPolicy: GroupingPolicy,
    maxInAreaRedispatches: Int,
    hostGenAckTimeout: FiniteDuration,
    hostGenRetryInterval: FiniteDuration,
    snapshotEvery: Int,
    keepNSnapshots: Int
)

object EquipmentManagerSettings {

  def create(
      capacity: Capacity,
      groupingPolicy: GroupingPolicy,
      maxInAreaRedispatches: Int,
      hostGenAckTimeout: FiniteDuration,
      hostGenRetryInterval: FiniteDuration,
      snapshotEvery: Int,
      keepNSnapshots: Int
  ): Either[RejectCode, EquipmentManagerSettings] =
    for {
      _ <- requireGroupingConsistent(capacity, groupingPolicy)
      _ <- requireNonNegativeInt("maxInAreaRedispatches", maxInAreaRedispatches)
      _ <- requirePositiveDuration("hostGenAckTimeout", hostGenAckTimeout)
      _ <- requirePositiveDuration("hostGenRetryInterval", hostGenRetryInterval)
      _ <- requirePositiveInt("snapshotEvery", snapshotEvery)
      _ <- requirePositiveInt("keepNSnapshots", keepNSnapshots)
    } yield new EquipmentManagerSettings(
      capacity = capacity,
      groupingPolicy = groupingPolicy,
      maxInAreaRedispatches = maxInAreaRedispatches,
      hostGenAckTimeout = hostGenAckTimeout,
      hostGenRetryInterval = hostGenRetryInterval,
      snapshotEvery = snapshotEvery,
      keepNSnapshots = keepNSnapshots
    ) {}

  private def requireGroupingConsistent(capacity: Capacity, policy: GroupingPolicy): Either[RejectCode, Unit] =
    if (policy.minGroupItems <= 0L || policy.minGroupItems > capacity.maxBatchItems) {
      Left(CoreRejectCodes.harmless(s"${CoreRejectCodes.InvalidGroupingPolicy}:minGroupItems=${policy.minGroupItems}"))
    } else {
      Right(())
    }

  private def requirePositiveDuration(name: String, d: FiniteDuration): Either[RejectCode, Unit] =
    if (d.toNanos > 0L) Right(())
    else Left(CoreRejectCodes.harmless(s"${EquipmentManagerRejectCodes.InvalidManagerSettings}:$name"))

  private def requireNonNegativeInt(name: String, value: Int): Either[RejectCode, Unit] =
    if (value >= 0) Right(())
    else Left(CoreRejectCodes.harmless(s"${EquipmentManagerRejectCodes.InvalidManagerSettings}:$name"))

  private def requirePositiveInt(name: String, value: Int): Either[RejectCode, Unit] =
    if (value > 0) Right(())
    else Left(CoreRejectCodes.harmless(s"${EquipmentManagerRejectCodes.InvalidManagerSettings}:$name"))
}

/** Discrete admission gate mode for `EquipmentManager` (non-event runtime sync gate for U-3 excluded areas). */
sealed trait AreaAdmissionMode

object AreaAdmissionMode {
  case object Open                 extends AreaAdmissionMode
  case object ExcludedAwaitingSync extends AreaAdmissionMode
}

/** Orthogonal durable planned maintenance gate for `EquipmentManager` (decoupled from rotation `AreaAdmissionMode`). */
sealed trait AreaMaintenanceMode {
  def name: String
}

object AreaMaintenanceMode {
  val NormalName: String   = "Normal"
  val DrainingName: String = "Draining"

  case object Normal   extends AreaMaintenanceMode { val name: String = NormalName }
  case object Draining extends AreaMaintenanceMode { val name: String = DrainingName }
}

/** Discrete occupancy mode projected from `EquipmentManagerState` for `A x B` verification. */
sealed trait AreaOccupancyMode

object AreaOccupancyMode {
  case object Empty               extends AreaOccupancyMode
  case object QueuedOnly          extends AreaOccupancyMode
  case object InFlightActive      extends AreaOccupancyMode
  case object HeldForVerification extends AreaOccupancyMode
}

/** Discrete P5 host generation fanout status for `EquipmentManager`. */
sealed trait AreaGenSyncPhase

object AreaGenSyncPhase {
  case object Idle             extends AreaGenSyncPhase
  case object FanoutInProgress extends AreaGenSyncPhase
}

/** Queued batch registration persisted in `EquipmentManagerState` (lightweight metadata; names live in `SliceRef`). */
final case class ManagerQueuedEntry(
    processBatchId: ProcessBatchId,
    workOrderId: WorkOrderId,
    lotId: LotId,
    originalLotId: OriginalLotId,
    itemCount: Long,
    amountMinor: Long,
    byteSize: Long,
    groupKey: GroupKey,
    registeredAtMillis: Long,
    priorityTier: Long = 0L,
    deadlineMillis: Option[Long] = None
)

/** In-flight batch allocation persisted in `EquipmentManagerState` including `heldSinceMillis` for verification visibility. */
final case class ManagerInFlightEntry(
    equipmentAreaBatchId: EquipmentAreaBatchId,
    processBatchIds: Vector[ProcessBatchId],
    itemCount: Long,
    byteSize: Long,
    redispatchAttempts: Int = 0,
    heldForVerification: Boolean = false,
    heldSinceMillis: Option[Long] = None,
    assignedEquipmentId: Option[EquipmentId] = None
)

/** Pulled batch descriptors emitted by `EquipmentManager` (preserving every source `lotId`). */
final case class PulledBatchDescriptor(
    equipmentAreaBatchId: EquipmentAreaBatchId,
    processBatchId: ProcessBatchId,
    workOrderId: WorkOrderId,
    lotId: LotId,
    originalLotId: OriginalLotId,
    itemCount: Long,
    amountMinor: Long
)

/** Result of pulling a single or grouped cohort from `EquipmentManager`. */
final case class AreaPullResult(
    equipmentAreaBatchId: EquipmentAreaBatchId,
    grouped: Boolean,
    batches: Vector[PulledBatchDescriptor]
)

/** Acknowledgement returned from `EquipmentManager` to `ControlPlaneActor` after area ledger persist + host fanout. */
final case class AreaGenerationUpdateAck(
    areaId: AreaId,
    scope: RotationScope,
    newGeneration: Long,
    authoritative: AuthoritativeGenerations
)

/** Read-only snapshot view of `EquipmentManager` aligned with P0 §4.2 `EquipmentAreaView`. */
final case class EquipmentManagerView(
    areaId: AreaId,
    capacity: Capacity,
    admissionMode: AreaAdmissionMode,
    occupancyMode: AreaOccupancyMode,
    genSyncPhase: AreaGenSyncPhase,
    usedItems: Long,
    usedBytes: Long,
    queuedItems: Long,
    inFlightItems: Long,
    queuedCount: Int,
    inFlightCount: Int,
    heldVerificationCount: Int,
    waitRatePct: Int,
    authoritativeGenerations: AuthoritativeGenerations,
    pendingFanoutHosts: Set[EquipmentId],
    maintenanceMode: AreaMaintenanceMode = AreaMaintenanceMode.Normal,
    maintenanceOperatorId: Option[String] = None,
    maintenanceReason: Option[String] = None,
    maintenanceUpdatedAtMillis: Option[Long] = None,
    fanoutHookActive: Boolean = false
) {
  def safeForPatch: Boolean =
    maintenanceMode == AreaMaintenanceMode.Draining && usedItems == 0L
}

/** Command protocol for event-sourced `EquipmentManager[In, RawFeedback]`.
  * Enforces Reading B delegate isolation: clients NEVER receive or hold raw host/delegate `ActorRef`s.
  */
sealed trait EquipmentManagerCommand[In <: BatchInputShape[_], RawFeedback]

object EquipmentManagerCommand {

  /** Gate-1 pre-check strictly BEFORE atomic deduction + enqueue. */
  final case class RegisterBatchCommand[In <: BatchInputShape[_], RawFeedback](
      registration: AreaBatchRegistration[In],
      targetEquipmentId: EquipmentId,
      replyTo: ActorRef[Either[RejectCode, EquipmentManagerView]],
      priorityTier: Long = 0L,
      deadlineMillis: Option[Long] = None
  ) extends EquipmentManagerCommand[In, RawFeedback]

  /** Cancels a queued (not yet pulled) registration and refunds its exact items and bytes immediately. */
  final case class UnregisterBatchCommand[In <: BatchInputShape[_], RawFeedback](
      processBatchId: ProcessBatchId,
      replyTo: ActorRef[Either[RejectCode, EquipmentManagerView]]
  ) extends EquipmentManagerCommand[In, RawFeedback]

  /** Reverse-pull next single or grouped cohort under `GroupingPolicy` without mutating any `lotId`. */
  final case class PullBatchCommand[In <: BatchInputShape[_], RawFeedback](
      requestingEquipmentId: EquipmentId,
      grouped: Boolean,
      customBuilder: Option[Vector[ManagerQueuedEntry] => Either[RejectCode, Vector[PulledBatchDescriptor]]] = None,
      replyTo: ActorRef[Either[RejectCode, AreaPullResult]],
      preferredGroupKey: Option[GroupKey] = None
  ) extends EquipmentManagerCommand[In, RawFeedback]

  /** Gate-2 3-way `prepare` failure capacity accounting (`Retryable` / `Harmless` / `DangerousKeepAlive`). */
  final case class AccountPrepareFailedCommand[In <: BatchInputShape[_], RawFeedback](
      equipmentAreaBatchId: EquipmentAreaBatchId,
      code: RejectCode,
      replyTo: ActorRef[Either[RejectCode, PrepareFailureAction]]
  ) extends EquipmentManagerCommand[In, RawFeedback]

  /** Releases deducted capacity on physical `MaterialDeparted(false)` / `PostConditioningCompleted`
    * OR via `reconcileUnstarted = true` after `VerificationResolved(ConfirmedNotStarted)`.
    */
  final case class ReleaseCapacityCommand[In <: BatchInputShape[_], RawFeedback](
      equipmentAreaBatchId: EquipmentAreaBatchId,
      reconcileUnstarted: Boolean,
      replyTo: ActorRef[Either[RejectCode, EquipmentManagerView]]
  ) extends EquipmentManagerCommand[In, RawFeedback]

  /** P5 `GEN|v1` channel: verifies signature, persists area ledger + cached proof, snapshots active hosts, and fans out. */
  final case class SyncAreaGenerationCommand[In <: BatchInputShape[_], RawFeedback](
      command: UpdateAuthoritativeGeneration,
      replyTo: ActorRef[Either[RejectCode, AreaGenerationUpdateAck]]
  ) extends EquipmentManagerCommand[In, RawFeedback]

  /** Records a host `GenerationUpdateAck` (or host passivation) advancing active-host fanout. */
  final case class RecordHostGenerationAckCommand[In <: BatchInputShape[_], RawFeedback](
      equipmentId: EquipmentId,
      scope: RotationScope,
      ackGeneration: Long,
      replyTo: Option[ActorRef[EquipmentManagerView]] = None
  ) extends EquipmentManagerCommand[In, RawFeedback]

  /** Stage-1 Manager pre-check on `TOK|v1` commands (verify-only, NEVER mutates `authGen`); forwards to host delegate on pass. */
  final case class PreCheckAndForwardCommand[In <: BatchInputShape[_], RawFeedback](
      equipmentId: EquipmentId,
      token: FencingToken,
      kind: LifecycleCommandKind,
      hostCommand: Option[EquipmentHostCommand[In, RawFeedback]],
      replyTo: ActorRef[Either[RejectCode, Unit]]
  ) extends EquipmentManagerCommand[In, RawFeedback]

  /** Registers an active host delegate inside the manager (Reading B) and immediately syncs cached `GEN|v1` proofs. */
  final case class RegisterActiveHostCommand[In <: BatchInputShape[_], RawFeedback](
      equipmentId: EquipmentId,
      hostRef: ActorRef[EquipmentHostCommand[In, RawFeedback]],
      replyTo: ActorRef[EquipmentManagerView]
  ) extends EquipmentManagerCommand[In, RawFeedback]

  /** Removes a passivated host from the active host map (and unblocks any pending fanout waiting on it). */
  final case class UnregisterActiveHostCommand[In <: BatchInputShape[_], RawFeedback](
      equipmentId: EquipmentId,
      replyTo: ActorRef[EquipmentManagerView]
  ) extends EquipmentManagerCommand[In, RawFeedback]

  /** Marks this area as `ExcludedAwaitingSync` in runtime memory (non-event gate, zero extra P0 event) until catch-up `GEN|v1` sync. */
  final case class MarkExcludedAwaitingSyncCommand[In <: BatchInputShape[_], RawFeedback](
      replyTo: ActorRef[EquipmentManagerView]
  ) extends EquipmentManagerCommand[In, RawFeedback]

  /** Starts orthogonal durable planned maintenance draining (`Normal -> Draining`, rejects new `RegisterBatch`). */
  final case class DrainAreaCommand[In <: BatchInputShape[_], RawFeedback](
      operatorId: String,
      role: ControlPlaneRole,
      reason: String,
      replyTo: ActorRef[Either[RejectCode, EquipmentManagerView]]
  ) extends EquipmentManagerCommand[In, RawFeedback]

  /** Ends orthogonal durable planned maintenance draining (`Draining -> Normal`, never mutates rotation `admissionMode`). */
  final case class ResumeAreaCommand[In <: BatchInputShape[_], RawFeedback](
      operatorId: String,
      role: ControlPlaneRole,
      reason: String,
      replyTo: ActorRef[Either[RejectCode, EquipmentManagerView]]
  ) extends EquipmentManagerCommand[In, RawFeedback]

  /** Read-only query returning current `EquipmentManagerView`. */
  final case class GetManagerSnapshot[In <: BatchInputShape[_], RawFeedback](
      replyTo: ActorRef[EquipmentManagerView]
  ) extends EquipmentManagerCommand[In, RawFeedback]

  private[equipment] final case class HostFanoutRetryTick[In <: BatchInputShape[_], RawFeedback]()
      extends EquipmentManagerCommand[In, RawFeedback]

  private[equipment] final case class HostGenReplyAdapted[In <: BatchInputShape[_], RawFeedback](
      equipmentId: EquipmentId,
      scope: RotationScope,
      targetGeneration: Long,
      reply: Either[RejectCode, GenerationUpdateAck]
  ) extends EquipmentManagerCommand[In, RawFeedback]
}

/** Fail-closed startup validation ensuring `EquipmentManagerEvent` and `EquipmentManagerState` use protobuf (zero Jackson/Java). */
object EquipmentManagerSerialization {

  def validate(system: ActorSystem[_]): Either[RejectCode, Unit] = {
    val serialization = SerializationExtension(system)
    val requiredTypes: Vector[(String, Class[_ <: AnyRef])] = Vector(
      "EquipmentManagerEvent" -> classOf[EquipmentManagerEvent],
      "EquipmentManagerState" -> classOf[EquipmentManagerState]
    )
    val invalid = requiredTypes.flatMap { case (label, clazz) =>
      try {
        val ser = serialization.serializerFor(clazz)
        if (ser.identifier == EquipmentManagerSerializer.Identifier) None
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
          s"${EquipmentManagerRejectCodes.SerializationBindingMissing}:${invalid.mkString(",")}"
        )
      )
    }
  }
}

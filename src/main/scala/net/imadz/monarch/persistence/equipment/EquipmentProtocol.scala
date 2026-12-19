package net.imadz.monarch.persistence.equipment

import akka.actor.typed.ActorRef
import com.typesafe.config.Config

import scala.concurrent.duration._
import scala.jdk.CollectionConverters._
import scala.util.Try

/** Equipment manager protocol (monarch-persistence issue #6).
  *
  * The manager is the control plane: registration, the reservation ledger,
  * quota grants and accounting. Work itself never flows through it. Every
  * grant creates a fresh [[EquipmentDelegate]] and hands its actorRef to the
  * client (the coordinator: a job today, a work order later; a feeder is
  * only a data source and never registers). The client submits directly to
  * the delegate; the delegate reports what it actually received, so the
  * ledger is settled by equipment reports, never by client self-reports.
  *
  * Completion order is a hard happens-before chain: feedback to the client,
  * FeedbackAck back to the delegate, only then EquipmentDelegateCompleted
  * to the manager. Quota is released and supply callbacks are issued solely
  * on completed, so a client that receives a SupplyRequest already holds
  * the results of the previous grant.
  *
  * The ledger is event-sourced (see EquipmentLedger): registration,
  * reservation, acceptance, completion, expiry and deregistration are
  * persisted before any reply or callback. After a crash the journal
  * rebuilds the book; delegate/client refs do not survive and are
  * re-issued on rebind, lock deadlines are absolute, and in-flight
  * occupancy is retained until the coordinator reconciles it.
  */
object EquipmentProtocol {

  /** Marker for types that may cross nodes / land in a journal. Every such
    * type must have a paired serializer + serialization-binding; see
    * [[EquipmentSerialization.validate]].
    */
  trait Wire

  object Codes {
    val LockTooShort = "EQUIPMENT_LOCK_TOO_SHORT"
    val CapacityInvalid = "EQUIPMENT_CAPACITY_INVALID"
    val ReservationExpired = "RESERVATION_EXPIRED"
    val QuotaExceeded = "EQUIPMENT_QUOTA_EXCEEDED"
    val UnknownClient = "EQUIPMENT_UNKNOWN_CLIENT"
    val TotalWorkImmutable = "EQUIPMENT_TOTAL_WORK_IMMUTABLE"
    val DeregisterInFlight = "EQUIPMENT_DEREGISTER_IN_FLIGHT"
    val SerializationBindingMissing = "EQUIPMENT_SERIALIZATION_BINDING_MISSING"
    val NoCapacity = "EQUIPMENT_NO_CAPACITY"
    val UnknownReservation = "EQUIPMENT_UNKNOWN_RESERVATION"
    val ReservationNotInFlight = "EQUIPMENT_RESERVATION_NOT_IN_FLIGHT"
    val ClientNotBound = "EQUIPMENT_CLIENT_NOT_BOUND"
  }

  /** Defaults are explicit in equipment-reference.conf and pinned equal to
    * EquipmentSettings() by test. Quota lock defaults to 3 minutes and must
    * exceed the configured network-timeout floor; idle auto-deregistration
    * defaults to 3 days. Both are configuration, never buried constants.
    */
  final case class EquipmentSettings(
      capacityItems: Int = 1000,
      capacityBytes: Long = 4L * 1024 * 1024,
      maxItemBytes: Int = 4096,
      quotaLock: FiniteDuration = 3.minutes,
      minQuotaLock: FiniteDuration = 30.seconds,
      feedbackAckTimeout: FiniteDuration = 30.seconds,
      supplyCallbackTimeout: FiniteDuration = 3.minutes,
      idleDeregisterAfter: FiniteDuration = 3.days,
      batchSize: Int = 1000,
      delegateConcurrency: Int = 10) {
    require(capacityItems > 0 && capacityBytes > 0 && maxItemBytes > 0 && batchSize > 0 && delegateConcurrency > 0,
      s"${Codes.CapacityInvalid}: capacityItems/capacityBytes/maxItemBytes must be positive")
    require(quotaLock >= minQuotaLock,
      s"${Codes.LockTooShort}: quotaLock $quotaLock is below the network-timeout floor $minQuotaLock")
    require(feedbackAckTimeout > Duration.Zero && idleDeregisterAfter > Duration.Zero,
      s"${Codes.CapacityInvalid}: feedbackAckTimeout/idleDeregisterAfter must be positive")
  }

  object EquipmentSettings {
    val ConfigPath = "monarch.equipment"
    def fromConfig(config: Config): EquipmentSettings = {
      val c = config.getConfig(ConfigPath)
      def dur(path: String): FiniteDuration =
        FiniteDuration(c.getDuration(path, java.util.concurrent.TimeUnit.MILLISECONDS), MILLISECONDS)
      EquipmentSettings(
        capacityItems = c.getInt("capacity-items"),
        capacityBytes = c.getLong("capacity-bytes"),
        maxItemBytes = c.getInt("max-item-bytes"),
        quotaLock = dur("quota-lock"),
        minQuotaLock = dur("min-quota-lock"),
        feedbackAckTimeout = dur("feedback-ack-timeout"),
        supplyCallbackTimeout = dur("supply-callback-timeout"),
        idleDeregisterAfter = dur("idle-deregister-after"),
        batchSize = c.getInt("batch-size"),
        delegateConcurrency = c.getInt("delegate-concurrency"))
    }
  }

  /** Delegate-side configuration, loaded from monarch.equipment.delegate. */
  final case class EquipmentDelegateSettings(
      feedbackAckTimeout: FiniteDuration = 30.seconds,
      maxChunkItems: Int = 1000) {
    require(feedbackAckTimeout > Duration.Zero && maxChunkItems > 0,
      s"${Codes.CapacityInvalid}: delegate feedbackAckTimeout/maxChunkItems must be positive")
  }
  object EquipmentDelegateSettings {
    val ConfigPath = "monarch.equipment.delegate"
    def fromConfig(config: Config): EquipmentDelegateSettings = {
      val c = config.getConfig(ConfigPath)
      EquipmentDelegateSettings(
        feedbackAckTimeout = FiniteDuration(
          c.getDuration("feedback-ack-timeout", java.util.concurrent.TimeUnit.MILLISECONDS),
          MILLISECONDS),
        maxChunkItems = c.getInt("max-chunk-items"))
    }
  }

  // ---- client-facing messages (coordinator) ----
  sealed trait ClientCommand[T, R]
  /** Manager callback: fresh delegate created for this grant; submit within
    * the lock window or the reservation expires and quota returns to pool.
    */
  final case class SupplyRequest[T, R](clientId: String, reservationId: String, quota: Int,
      lockDeadlineMillis: Long, equipmentDelegateRef: ActorRef[DelegateCommand[T, R]])
      extends ClientCommand[T, R]
  /** Business results, delivered before quota release. Ack via ackTo. */
  final case class Feedback[T, R](feedbackId: String, clientId: String, results: Seq[R],
      ackTo: ActorRef[DelegateCommand[T, R]]) extends ClientCommand[T, R]
  final case class ReservationExpired[T, R](clientId: String, reservationId: String)
      extends ClientCommand[T, R]
  final case class ClientAutoDeregistered[T, R](clientId: String, abandonedRemaining: Int)
      extends ClientCommand[T, R]

  // ---- manager commands ----
  sealed trait ManagerCommand[T, R]

  /** Registration declares totalWork once (never adjusted in place) and
    * immediately reserves the first quota slice, so Registered carries the
    * first reservation and delegate ref in one round trip. registrationId
    * is the idempotency key: a resend returns the same client and grant.
    */
  final case class RegisterClient[T, R](areaId: String, registrationId: String, totalWork: Int,
      clientRef: ActorRef[ClientCommand[T, R]], replyTo: ActorRef[Registered[T, R]])
      extends ManagerCommand[T, R]
  final case class Registered[T, R](clientId: String, reservationId: Option[String], quota: Int,
      lockDeadlineMillis: Long, equipmentDelegateRef: Option[ActorRef[DelegateCommand[T, R]]])

  final case class ReserveCapacity[T, R](clientId: String, requestId: String, wantItems: Int,
      replyTo: ActorRef[ReserveReply[T, R]]) extends ManagerCommand[T, R]
  sealed trait ReserveReply[T, R]
  final case class Reserved[T, R](requestId: String, reservationId: String, quota: Int,
      lockDeadlineMillis: Long, equipmentDelegateRef: ActorRef[DelegateCommand[T, R]])
      extends ReserveReply[T, R]
  final case class ReserveRejected[T, R](requestId: String, code: String) extends ReserveReply[T, R]

  final case class AdjustTotalWork[T, R](clientId: String, newTotalWork: Int,
      replyTo: ActorRef[AdjustReply]) extends ManagerCommand[T, R]
  final case class AdjustReply(code: String)

  final case class DeregisterClient[T, R](clientId: String, replyTo: ActorRef[DeregisterReply])
      extends ManagerCommand[T, R]
  final case class DeregisterReply(clientId: String, code: Option[String])

  /** Coordinator reconciliation for an accepted reservation whose
    * delegate died with the manager (crash): outcome was unknown and
    * occupancy was retained. Persists TasksCompleted(reconciled=true);
    * idempotent - a repeat after completion is a no-op success.
    */
  final case class ReconcileCompleted[T, R](clientId: String, reservationId: String,
      replyTo: ActorRef[ReconcileReply]) extends ManagerCommand[T, R]
  final case class ReconcileReply(clientId: String, reservationId: String, code: Option[String])

  final case class GetClientState[T, R](clientId: String, replyTo: ActorRef[Option[ClientState]])
      extends ManagerCommand[T, R]
  /** Ledger view. Invariants: remaining = total - completed;
    * sum(locked quota) + sum(inFlight) <= capacity at all times.
    */
  final case class ClientState(clientId: String, totalWork: Int, completed: Int,
      reserved: Int, inFlight: Int) {
    def remaining: Int = totalWork - completed
  }

  // ---- delegate commands (data plane) ----
  sealed trait DelegateCommand[T, R]
  final case class SubmitTasks[T, R](clientId: String, reservationId: String, chunk: Seq[T],
      byteCount: Long, replyTo: ActorRef[SubmitReply]) extends DelegateCommand[T, R]
  sealed trait SubmitReply
  final case class SubmitAccepted(items: Int, bytes: Long) extends SubmitReply
  final case class SubmitRejected(code: String) extends SubmitReply
  final case class FeedbackAck[T, R](clientId: String, feedbackId: String)
      extends DelegateCommand[T, R]

  // internal wiring (same file: sealed hierarchies)
  private[equipment] sealed trait Internal[T, R] extends ManagerCommand[T, R]
  private[equipment] final case class DelegateReceived[T, R](clientId: String,
      reservationId: String, actualItems: Int, actualBytes: Long) extends Internal[T, R]
  private[equipment] final case class DelegateCompleted[T, R](clientId: String,
      reservationId: String, items: Int, bytes: Long) extends Internal[T, R]
  private[equipment] final case class LockExpired[T, R](reservationId: String)
      extends Internal[T, R]
  private[equipment] final case class IdleSweep[T, R]() extends Internal[T, R]
  private[equipment] final case class AckTimeout[T, R](feedbackId: String)
      extends DelegateCommand[T, R]
}

/** Paired serialization validation: a codec/binding registered in code
  * without config, or config binding a type whose serializer is absent,
  * fails startup closed with the missing types named. Persistence
  * serializer ids, once in a journal, are frozen; shape evolution goes
  * through manifest versions / event adapters, never id reuse.
  */
object EquipmentSerialization {
  val RequiredWireTypes: Seq[String] = Seq(
    "net.imadz.monarch.persistence.equipment.EquipmentProtocol$Wire",
    "net.imadz.monarch.persistence.equipment.EquipmentEvent",
    "net.imadz.monarch.persistence.equipment.EquipmentLedgerState")

  def validate(config: Config, requiredTypes: Seq[String] = RequiredWireTypes): Unit = {
    val bindings = Try(config.getConfig("akka.actor.serialization-bindings")).toOption
    val serializers = Try(config.getConfig("akka.actor.serializers")).toOption
    val missing = requiredTypes.filter { t =>
      val bound = bindings.flatMap(b => Try(b.getString(s""""$t"""")).toOption)
      bound.isEmpty || serializers.forall(s => !s.hasPath(bound.get))
    }
    require(missing.isEmpty,
      s"${EquipmentProtocol.Codes.SerializationBindingMissing}: missing paired " +
        s"serializer/serialization-binding for: ${missing.mkString(", ")}")
    val _ = config.root().keySet().asScala // config must be resolved/readable
  }
}

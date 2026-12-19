package net.imadz.monarch.persistence.equipment

import akka.actor.typed.scaladsl.{ActorContext, Behaviors, TimerScheduler}
import akka.actor.typed.{ActorRef, Behavior, PostStop, Terminated}
import akka.persistence.typed.{PersistenceId, RecoveryCompleted}
import akka.persistence.typed.scaladsl.{Effect, EventSourcedBehavior}
import net.imadz.monarch.persistence.equipment.EquipmentProtocol._

import scala.concurrent.duration._

/** Equipment area supervisor, event-sourced (issue #6 merge baseline).
  *
  * Single-writer ledger: first-come-first-served grants (no preemption),
  * sum of locked quota plus in-flight occupancy never exceeds capacity,
  * in items and in bytes. Every accounting transition is persisted as an
  * [[EquipmentEvent]] before the reply/callback that exposes it, so a
  * crash never acknowledges a grant the journal does not hold, and
  * recovery replays the book exactly.
  *
  * Crash semantics (declared, not implicit):
  *  - delegate and client actorRefs are runtime wiring, never persisted.
  *    Old delegate refs are void after recovery; a still-locked
  *    reservation keeps quota + absolute lock deadline and gets a fresh
  *    delegate when the client rebinds (RegisterClient resend with the
  *    same registrationId, or ReserveCapacity resend with the same
  *    requestId). Deadlines that passed while down expire on recovery
  *    by absolute time; the lock window never restarts.
  *  - supply callbacks go only to rebound clients. Re-registering is
  *    idempotent: same clientId, totalWork never double-declared.
  *  - accepted in-flight work whose delegate died keeps its occupancy;
  *    the outcome is unknown, so nothing is silently released or
  *    fabricated complete. The coordinator reconciles explicitly via
  *    ReconcileCompleted. Feedback result delivery is guaranteed only
  *    within a delegate's lifetime; the ledger guarantees accounting.
  *  - round-robin pull order resets to registration order on recovery.
  */
object EquipmentManager {

  def fromConfig[T, R](persistenceId: PersistenceId, areaId: String,
      config: com.typesafe.config.Config, process: Seq[T] => Seq[R]): Behavior[ManagerCommand[T, R]] = {
    val _ = EquipmentDelegateSettings.fromConfig(config)
    EquipmentSerialization.validate(config)
    apply(persistenceId, areaId, EquipmentSettings.fromConfig(config), process)
  }

  def apply[T, R](persistenceId: PersistenceId, areaId: String, settings: EquipmentSettings,
      process: Seq[T] => Seq[R]): Behavior[ManagerCommand[T, R]] =
    Behaviors.setup { context =>
      Behaviors.withTimers { timers =>
        timers.startTimerWithFixedDelay("idle-sweep", IdleSweep[T, R](),
          math.min(settings.idleDeregisterAfter.toMillis, 60000L).millis)
        new Manager(context, timers, areaId, settings, process).behavior(persistenceId)
      }
    }

  private final class Manager[T, R](context: ActorContext[ManagerCommand[T, R]],
      timers: TimerScheduler[ManagerCommand[T, R]], areaId: String,
      settings: EquipmentSettings, process: Seq[T] => Seq[R]) {
    import EquipmentEvent._

    // Runtime wiring only; rebuilt after recovery, never persisted.
    private var clientRefs = Map.empty[String, ActorRef[ClientCommand[T, R]]]
    private var delegates = Map.empty[String, ActorRef[DelegateCommand[T, R]]]
    private var supplyCursor = Vector.empty[String]
    private var incarnation = 0L

    private def now: Long = System.currentTimeMillis()

    /** Pure grant planning against a (possibly simulated) ledger state.
      * Zero grant plans no reservation and creates no delegate.
      */
    private def planGrant(state: EquipmentLedgerState, client: LedgerClient, wantItems: Int,
        requestId: Option[String]): Option[QuotaReserved] = {
      val availableItems = math.max(0, settings.capacityItems - state.occupiedItems)
      val availableBytes = math.max(0L, settings.capacityBytes - state.occupiedBytes)
      val byBytes = (availableBytes / settings.maxItemBytes).toInt
      val quota = if (state.liveDelegates >= settings.delegateConcurrency) 0
        else Seq(wantItems, state.remaining(client), availableItems, byBytes, settings.batchSize).min
      if (quota <= 0) None
      else Some(QuotaReserved(s"reservation-${state.sequence + 1}", client.clientId, requestId,
        quota, quota.toLong * settings.maxItemBytes, now + settings.quotaLock.toMillis, now))
    }

    /** Round-robin pull: next rebound client with remaining work. */
    private def planSupply(state: EquipmentLedgerState,
        exclude: Option[String]): Option[QuotaReserved] = {
      val eligible = supplyCursor.filter(id => !exclude.contains(id) && clientRefs.contains(id))
        .filter(id => state.clients.get(id).exists(c => state.remaining(c) > 0))
      eligible.view.flatMap(id => planGrant(state, state.clients(id),
        state.clients(id).totalWork, None).map(g => (id, g))).headOption.map { case (id, grant) =>
        supplyCursor = supplyCursor.filterNot(_ == id) :+ id
        grant
      }
    }

    private def spawnDelegate(reservation: LedgerReservation,
        clientRef: ActorRef[ClientCommand[T, R]]): ActorRef[DelegateCommand[T, R]] = {
      incarnation += 1
      val delegate = context.spawn(
        EquipmentDelegate[T, R](reservation.clientId, reservation.reservationId, reservation.quota,
          reservation.quotaBytes, reservation.lockDeadlineMillis, settings,
          clientRef, context.self, process),
        s"equipment-delegate-${reservation.reservationId}-$incarnation")
      context.watch(delegate)
      delegates += reservation.reservationId -> delegate
      val remaining = reservation.lockDeadlineMillis - now
      if (remaining > 0) timers.startSingleTimer(s"lock-${reservation.reservationId}",
        LockExpired[T, R](reservation.reservationId), remaining.millis)
      delegate
    }

    /** Fresh delegate for a surviving reservation whose old ref is void. */
    private def ensureDelegate(reservation: LedgerReservation,
        clientRef: ActorRef[ClientCommand[T, R]]): ActorRef[DelegateCommand[T, R]] =
      delegates.getOrElse(reservation.reservationId, spawnDelegate(reservation, clientRef))

    private def reservationOf(grant: QuotaReserved): LedgerReservation =
      LedgerReservation(grant.reservationId, grant.clientId, grant.requestId, grant.quota,
        grant.quotaBytes, grant.lockDeadlineMillis, ReservationPhase.Locked)

    /** Persist, then expose: spawn supply delegate + callback after commit. */
    private def persistWithSupply(events: Seq[EquipmentEvent],
        supply: Option[QuotaReserved],
        extra: () => Unit = () => ()): Effect[EquipmentEvent, EquipmentLedgerState] =
      Effect.persist(events).thenRun { (_: EquipmentLedgerState) =>
        extra()
        supply.foreach { grant =>
          clientRefs.get(grant.clientId).foreach { ref =>
            val delegate = spawnDelegate(reservationOf(grant), ref)
            ref ! SupplyRequest[T, R](grant.clientId, grant.reservationId, grant.quota,
              grant.lockDeadlineMillis, delegate)
          }
        }
      }

    private def simulate(state: EquipmentLedgerState,
        events: Seq[EquipmentEvent]): EquipmentLedgerState =
      events.foldLeft(state)(EquipmentLedgerState.evolve)

    def behavior(persistenceId: PersistenceId): Behavior[ManagerCommand[T, R]] =
      EventSourcedBehavior[ManagerCommand[T, R], EquipmentEvent, EquipmentLedgerState](
        persistenceId, EquipmentLedgerState(), handle, EquipmentLedgerState.evolve)
        .receiveSignal {
          case (state, RecoveryCompleted) =>
            supplyCursor = state.supplyCursor
            state.reservations.values.filter(_.phase == ReservationPhase.Locked).foreach { r =>
              val remaining = r.lockDeadlineMillis - now
              if (remaining <= 0) context.self ! LockExpired[T, R](r.reservationId)
              else timers.startSingleTimer(s"lock-${r.reservationId}",
                LockExpired[T, R](r.reservationId), remaining.millis)
            }
          case (_, Terminated(ref)) =>
            delegates = delegates.filterNot { case (_, d) => d == ref }
        }
        .snapshotWhen((_, _, sequenceNr) => sequenceNr % 100L == 0L)

    private def handle(state: EquipmentLedgerState,
        command: ManagerCommand[T, R]): Effect[EquipmentEvent, EquipmentLedgerState] =
      command match {
        case RegisterClient(_, registrationId, totalWork, clientRef, replyTo) =>
          state.byRegistration(registrationId) match {
            case Some(existing) => // idempotent resend / rebind after recovery
              clientRefs += existing.clientId -> clientRef
              if (!supplyCursor.contains(existing.clientId)) supplyCursor :+= existing.clientId
              val locked = state.reservations.values
                .filter(r => r.clientId == existing.clientId && r.phase == ReservationPhase.Locked)
                .toSeq.sortBy(_.lockDeadlineMillis).headOption
              locked match {
                case Some(r) if r.lockDeadlineMillis > now =>
                  replyTo ! Registered(existing.clientId, Some(r.reservationId), r.quota,
                    r.lockDeadlineMillis, Some(ensureDelegate(r, clientRef)))
                  Effect.none
                case Some(r) => // deadline passed (e.g. while manager was down): expire, re-grant
                  val expired = ReservationExpired(r.reservationId, existing.clientId, now)
                  val after = simulate(state, Seq(expired))
                  val grant = planGrant(after, after.clients(existing.clientId), totalWork, None)
                  Effect.persist(expired +: grant.toSeq).thenRun { (_: EquipmentLedgerState) =>
                    delegates.get(r.reservationId).foreach(context.stop)
                    delegates -= r.reservationId
                    replyTo ! Registered(existing.clientId, grant.map(_.reservationId),
                      grant.map(_.quota).getOrElse(0), grant.map(_.lockDeadlineMillis).getOrElse(0L),
                      grant.map(g => spawnDelegate(reservationOf(g), clientRef)))
                  }
                case None =>
                  planGrant(state, existing, totalWork, None) match {
                    case Some(grant) =>
                      Effect.persist(grant).thenRun { (_: EquipmentLedgerState) =>
                        replyTo ! Registered(existing.clientId, Some(grant.reservationId),
                          grant.quota, grant.lockDeadlineMillis,
                          Some(spawnDelegate(reservationOf(grant), clientRef)))
                      }
                    case None =>
                      replyTo ! Registered(existing.clientId, None, 0, 0L, None)
                      Effect.none
                  }
              }
            case None =>
              val clientId = s"client-${state.sequence + 1}"
              val registered = ClientRegistered(clientId, registrationId, areaId,
                math.max(0, totalWork), now)
              val after = simulate(state, Seq(registered))
              val grant = planGrant(after, after.clients(clientId), totalWork, None)
              Effect.persist(registered +: grant.toSeq).thenRun { (_: EquipmentLedgerState) =>
                clientRefs += clientId -> clientRef
                supplyCursor :+= clientId
                replyTo ! Registered(clientId, grant.map(_.reservationId),
                  grant.map(_.quota).getOrElse(0), grant.map(_.lockDeadlineMillis).getOrElse(0L),
                  grant.map(g => spawnDelegate(reservationOf(g), clientRef)))
              }
          }

        case ReserveCapacity(clientId, requestId, wantItems, replyTo) =>
          state.byRequest(requestId).filter(_.phase == ReservationPhase.Locked) match {
            case Some(r) if r.clientId != clientId =>
              replyTo ! ReserveRejected(requestId, Codes.UnknownReservation)
              Effect.none
            case Some(r) if r.lockDeadlineMillis <= now =>
              val expired = ReservationExpired(r.reservationId, clientId, now)
              val supply = planSupply(simulate(state, Seq(expired)), exclude = Some(clientId))
              persistWithSupply(expired +: supply.toSeq, supply, () => {
                  delegates.get(r.reservationId).foreach(context.stop)
                  delegates -= r.reservationId
                  replyTo ! ReserveRejected(requestId, Codes.ReservationExpired)
              })
            case Some(r) => // requestId idempotent: same reservation, fresh delegate if void
              clientRefs.get(clientId) match {
                case Some(ref) =>
                  replyTo ! Reserved(requestId, r.reservationId, r.quota, r.lockDeadlineMillis,
                    ensureDelegate(r, ref))
                case None => replyTo ! ReserveRejected(requestId, Codes.ClientNotBound)
              }
              Effect.none
            case None =>
              (state.clients.get(clientId), clientRefs.get(clientId)) match {
                case (None, _) =>
                  replyTo ! ReserveRejected(requestId, Codes.UnknownClient); Effect.none
                case (_, None) =>
                  replyTo ! ReserveRejected(requestId, Codes.ClientNotBound); Effect.none
                case (Some(client), Some(ref)) =>
                  planGrant(state, client, wantItems, Some(requestId)) match {
                    case Some(grant) =>
                      Effect.persist(grant).thenRun { (_: EquipmentLedgerState) =>
                        replyTo ! Reserved(requestId, grant.reservationId, grant.quota,
                          grant.lockDeadlineMillis, spawnDelegate(reservationOf(grant), ref))
                      }
                    case None =>
                      replyTo ! ReserveRejected(requestId, Codes.NoCapacity); Effect.none
                  }
              }
          }

        case AdjustTotalWork(_, _, replyTo) =>
          replyTo ! AdjustReply(Codes.TotalWorkImmutable)
          Effect.none

        case DeregisterClient(clientId, replyTo) =>
          state.clients.get(clientId) match {
            case None =>
              replyTo ! DeregisterReply(clientId, Some(Codes.UnknownClient)); Effect.none
            case Some(client) if client.inFlight > 0 || state.clientReserved(clientId) > 0 =>
              replyTo ! DeregisterReply(clientId, Some(Codes.DeregisterInFlight)); Effect.none
            case Some(client) =>
              val event = ClientDeregistered(clientId, client.totalWork - client.completed,
                auto = false, now)
              Effect.persist(event).thenRun { (_: EquipmentLedgerState) =>
                clientRefs -= clientId
                supplyCursor = supplyCursor.filterNot(_ == clientId)
                replyTo ! DeregisterReply(clientId, None)
              }
          }

        case ReconcileCompleted(clientId, reservationId, replyTo) =>
          state.reservations.get(reservationId).filter(_.clientId == clientId) match {
            case None =>
              replyTo ! ReconcileReply(clientId, reservationId, Some(Codes.UnknownReservation))
              Effect.none
            case Some(r) if r.phase == ReservationPhase.Accepted =>
              val completed = TasksCompleted(reservationId, clientId, r.acceptedItems,
                r.acceptedBytes, reconciled = true, now)
              val supply = planSupply(simulate(state, Seq(completed)), exclude = None)
              persistWithSupply(completed +: supply.toSeq, supply, () => {
                  replyTo ! ReconcileReply(clientId, reservationId, None)
              })
            case Some(r) if r.phase == ReservationPhase.Finished && r.acceptedItems > 0 =>
              replyTo ! ReconcileReply(clientId, reservationId, None) // idempotent replay
              Effect.none
            case Some(_) =>
              replyTo ! ReconcileReply(clientId, reservationId, Some(Codes.ReservationNotInFlight))
              Effect.none
          }

        case GetClientState(clientId, replyTo) =>
          replyTo ! state.clients.get(clientId).map(c =>
            ClientState(c.clientId, c.totalWork, c.completed, state.clientReserved(clientId),
              c.inFlight))
          Effect.none

        case DelegateReceived(clientId, reservationId, items, bytes) =>
          state.reservations.get(reservationId)
            .filter(r => r.phase == ReservationPhase.Locked && r.clientId == clientId) match {
            case Some(_) => Effect.persist(TasksAccepted(reservationId, clientId, items, bytes, now))
            case None => Effect.none
          }

        case DelegateCompleted(clientId, reservationId, items, bytes) =>
          state.reservations.get(reservationId)
            .filter(r => r.phase == ReservationPhase.Accepted && r.clientId == clientId) match {
            case Some(_) =>
              val completed = TasksCompleted(reservationId, clientId, items, bytes,
                reconciled = false, now)
              val supply = planSupply(simulate(state, Seq(completed)), exclude = None)
              persistWithSupply(completed +: supply.toSeq, supply, () => {
                  timers.cancel(s"lock-$reservationId")
                  delegates -= reservationId
              })
            case None => Effect.none
          }

        case LockExpired(reservationId) =>
          state.reservations.get(reservationId)
            .filter(_.phase == ReservationPhase.Locked) match {
            case Some(r) =>
              val expired = ReservationExpired(reservationId, r.clientId, now)
              val supply = planSupply(simulate(state, Seq(expired)), exclude = Some(r.clientId))
              persistWithSupply(expired +: supply.toSeq, supply, () => {
                  delegates.get(reservationId).foreach(context.stop)
                  delegates -= reservationId
                  clientRefs.get(r.clientId).foreach(_ !
                    EquipmentProtocol.ReservationExpired[T, R](r.clientId, reservationId))
              })
            case None => Effect.none
          }

        case IdleSweep() =>
          val cutoff = now - settings.idleDeregisterAfter.toMillis
          val idle = state.clients.values.filter(c => c.lastActivityMillis <= cutoff &&
            c.inFlight == 0 && state.clientReserved(c.clientId) == 0).toSeq
          if (idle.isEmpty) Effect.none
          else Effect.persist(idle.map(c => ClientDeregistered(c.clientId,
            c.totalWork - c.completed, auto = true, now))).thenRun { (_: EquipmentLedgerState) =>
            idle.foreach { c =>
              clientRefs.get(c.clientId).foreach(_ !
                ClientAutoDeregistered[T, R](c.clientId, c.totalWork - c.completed))
              clientRefs -= c.clientId
              supplyCursor = supplyCursor.filterNot(_ == c.clientId)
            }
          }
      }
  }
}

/** Data-plane delegate for exactly one reservation. Created by the manager
  * at grant time, destroyed after completion or expiry; behind it sits the
  * real equipment (the process function here). Feedback precedes quota
  * release: results go to the client, the delegate waits for FeedbackAck
  * (resending the same feedbackId on timeout), and only then reports
  * completed to the manager and stops.
  */
object EquipmentDelegate {


  def apply[T, R](clientId: String, reservationId: String, quota: Int, quotaBytes: Long,
      lockDeadlineMillis: Long, settings: EquipmentSettings,
      clientRef: ActorRef[ClientCommand[T, R]],
      managerRef: ActorRef[ManagerCommand[T, R]],
      process: Seq[T] => Seq[R]): Behavior[DelegateCommand[T, R]] =
    Behaviors.setup { _ =>
      Behaviors.withTimers { timers =>
        var pendingFeedback: Option[(String, Seq[R], Int, Long)] = None
        var submitted = false

        def sendFeedback(feedbackId: String, results: Seq[R]): Unit = {
          // ackTo is filled by the manager-facing ref below via context.self
          timers.startSingleTimer(s"ack-$feedbackId", AckTimeout[T, R](feedbackId),
            settings.feedbackAckTimeout)
        }

        Behaviors.receive[DelegateCommand[T, R]] { (context, message) =>
          message match {
            case SubmitTasks(cid, rid, chunk, byteCount, replyTo) =>
              if (submitted || cid != clientId || rid != reservationId) {
                replyTo ! SubmitRejected(Codes.QuotaExceeded)
                Behaviors.same
              } else if (System.currentTimeMillis() > lockDeadlineMillis) {
                replyTo ! SubmitRejected(Codes.ReservationExpired)
                Behaviors.stopped
              } else if (chunk.size > quota || byteCount > quotaBytes) {
                replyTo ! SubmitRejected(Codes.QuotaExceeded)
                Behaviors.same
              } else {
                submitted = true
                replyTo ! SubmitAccepted(chunk.size, byteCount)
                managerRef ! DelegateReceived[T, R](clientId, reservationId,
                  chunk.size, byteCount)
                val results = process(chunk)
                val feedbackId = s"feedback-$reservationId"
                pendingFeedback = Some((feedbackId, results, chunk.size, byteCount))
                clientRef ! Feedback[T, R](feedbackId, clientId, results, context.self)
                sendFeedback(feedbackId, results)
                Behaviors.same
              }
            case FeedbackAck(_, feedbackId) =>
              pendingFeedback.filter(_._1 == feedbackId) match {
                case Some((_, _, items, bytes)) =>
                  timers.cancel(s"ack-$feedbackId")
                  managerRef ! DelegateCompleted[T, R](clientId, reservationId, items, bytes)
                  Behaviors.stopped
                case None => Behaviors.same
              }
            case AckTimeout(feedbackId) =>
              pendingFeedback.filter(_._1 == feedbackId).foreach { case (_, results, _, _) =>
                clientRef ! Feedback[T, R](feedbackId, clientId, results, context.self)
                timers.startSingleTimer(s"ack-$feedbackId", AckTimeout[T, R](feedbackId),
                  settings.feedbackAckTimeout)
              }
              Behaviors.same
          }
        }.receiveSignal { case (_, PostStop) => Behaviors.same
                         case (_, Terminated(_)) => Behaviors.same }
      }
    }
}

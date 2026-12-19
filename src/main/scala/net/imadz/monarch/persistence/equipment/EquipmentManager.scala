package net.imadz.monarch.persistence.equipment

import akka.actor.typed.scaladsl.{ActorContext, Behaviors, TimerScheduler}
import akka.actor.typed.{ActorRef, Behavior, PostStop, Terminated}
import net.imadz.monarch.persistence.equipment.EquipmentProtocol._

import scala.concurrent.duration._

/** Equipment area supervisor. Single-threaded ledger: first-come-first-served
  * grants (no preemption of allocated quota), sum of locked quota plus
  * in-flight occupancy never exceeds capacity, in items and in bytes.
  * Every grant spawns a fresh EquipmentDelegate; the delegate is destroyed
  * when its grant completes or expires, and its ref is never reused across
  * reservations.
  */
object EquipmentManager {


  private final case class Client[T, R](clientId: String, registrationId: String, totalWork: Int,
      completed: Int, inFlight: Int, ref: ActorRef[ClientCommand[T, R]], lastActivityMillis: Long)
  private sealed trait ReservationState
  private case object Locked extends ReservationState
  private case object Accepted extends ReservationState
  private case object Finished extends ReservationState
  private final case class Reservation[T, R](id: String, clientId: String, quota: Int,
      quotaBytes: Long, deadlineMillis: Long, delegate: ActorRef[DelegateCommand[T, R]],
      state: ReservationState, acceptedItems: Int = 0, acceptedBytes: Long = 0)

  /** Load manager + delegate configuration from reference.conf shape;
    * bad values fail closed with EQUIPMENT_* codes at construction.
    */
  def fromConfig[T, R](areaId: String, config: com.typesafe.config.Config,
      process: Seq[T] => Seq[R]): Behavior[ManagerCommand[T, R]] = {
    val _ = EquipmentDelegateSettings.fromConfig(config)
    EquipmentSerialization.validate(config)
    apply(areaId, EquipmentSettings.fromConfig(config), process)
  }

  def apply[T, R](areaId: String, settings: EquipmentSettings,
      process: Seq[T] => Seq[R]): Behavior[ManagerCommand[T, R]] =
    Behaviors.setup { context =>
      Behaviors.withTimers { timers =>
        timers.startTimerWithFixedDelay("idle-sweep", IdleSweep[T, R](),
          math.min(settings.idleDeregisterAfter.toMillis, 60000L).millis)
        new Manager(context, timers, areaId, settings, process).behavior
      }
    }

  private final class Manager[T, R](context: ActorContext[ManagerCommand[T, R]],
      timers: TimerScheduler[ManagerCommand[T, R]], areaId: String,
      settings: EquipmentSettings, process: Seq[T] => Seq[R]) {

    private var clients = Map.empty[String, Client[T, R]]
    private var byRegistration = Map.empty[String, String]
    private var reservations = Map.empty[String, Reservation[T, R]]
    private var byRequest = Map.empty[String, String] // requestId -> reservationId
    private var sequence = 0L
    private var supplyCursor = Vector.empty[String] // round-robin pull order

    private def nextId(prefix: String): String = { sequence += 1; s"$prefix-$sequence" }
    private def now: Long = System.currentTimeMillis()

    private def occupiedItems: Int =
      reservations.values.filter(_.state != Finished).map { r =>
        if (r.state == Locked) r.quota else r.acceptedItems }.sum
    private def occupiedBytes: Long =
      reservations.values.filter(_.state != Finished).map { r =>
        if (r.state == Locked) r.quotaBytes else r.acceptedBytes }.sum
    private def availableItems: Int = math.max(0, settings.capacityItems - occupiedItems)
    private def availableBytes: Long = math.max(0L, settings.capacityBytes - occupiedBytes)

    private def clientReserved(clientId: String): Int =
      reservations.values.filter(r => r.clientId == clientId && r.state == Locked).map(_.quota).sum

    /** Grant min(want, remaining, available) under both dimensions; spawn a
      * fresh delegate for exactly this reservation. Zero grant creates no
      * delegate and no reservation.
      */
    private def grant(client: Client[T, R], wantItems: Int): Option[Reservation[T, R]] = {
      val remaining = client.totalWork - client.completed - client.inFlight - clientReserved(client.clientId)
      val byBytes = (availableBytes / settings.maxItemBytes).toInt
      val liveDelegates = reservations.values.count(_.state != Finished)
      val quota = if (liveDelegates >= settings.delegateConcurrency) 0
        else Seq(wantItems, remaining, availableItems, byBytes, settings.batchSize).min
      if (quota <= 0) None
      else {
        val reservationId = nextId("reservation")
        val deadline = now + settings.quotaLock.toMillis
        val delegate = context.spawn(
          EquipmentDelegate[T, R](client.clientId, reservationId, quota,
            quota.toLong * settings.maxItemBytes, deadline, settings,
            client.ref, context.self, process),
          nextId("equipment-delegate"))
        context.watch(delegate)
        val reservation = Reservation(reservationId, client.clientId, quota,
          quota.toLong * settings.maxItemBytes, deadline, delegate, Locked)
        reservations += reservationId -> reservation
        timers.startSingleTimer(s"lock-$reservationId", LockExpired[T, R](reservationId),
          settings.quotaLock)
        Some(reservation)
      }
    }

    private def touch(clientId: String): Unit =
      clients.get(clientId).foreach(c => clients += clientId -> c.copy(lastActivityMillis = now))

    /** After a completion frees capacity, pull the next client round-robin
      * and callback with a fresh grant. Supply is manager-initiated demand;
      * the client pushes work inside the granted quota.
      */
    private def supplyNext(exclude: Option[String] = None): Unit = {
      val eligible = supplyCursor.filter(id => !exclude.contains(id)).filter { id =>
        clients.get(id).exists(c =>
          c.totalWork - c.completed - c.inFlight - clientReserved(id) > 0)
      }
      eligible.headOption.foreach { id =>
        supplyCursor = supplyCursor.filterNot(_ == id) :+ id
        val client = clients(id)
        grant(client, client.totalWork).foreach { r =>
          client.ref ! SupplyRequest[T, R](id, r.id, r.quota, r.deadlineMillis, r.delegate)
        }
      }
    }

    val behavior: Behavior[ManagerCommand[T, R]] =
      Behaviors.receiveMessage[ManagerCommand[T, R]] {
      case RegisterClient(_, registrationId, totalWork, clientRef, replyTo) =>
        byRegistration.get(registrationId).flatMap(clients.get) match {
          case Some(existing) => // idempotent resend: same client, same first grant
            val first = reservations.values.find(r =>
              r.clientId == existing.clientId && r.state == Locked)
            replyTo ! Registered(existing.clientId, first.map(_.id),
              first.map(_.quota).getOrElse(0), first.map(_.deadlineMillis).getOrElse(0L),
              first.map(_.delegate))
          case None =>
            val clientId = nextId("client")
            val client = Client(clientId, registrationId, math.max(0, totalWork), 0, 0, clientRef, now)
            clients += clientId -> client
            byRegistration += registrationId -> clientId
            supplyCursor :+= clientId
            val first = grant(client, totalWork)
            replyTo ! Registered(clientId, first.map(_.id), first.map(_.quota).getOrElse(0),
              first.map(_.deadlineMillis).getOrElse(0L), first.map(_.delegate))
        }
        Behaviors.same

      case ReserveCapacity(clientId, requestId, wantItems, replyTo) =>
        byRequest.get(requestId).flatMap(reservations.get).filter(_.state == Locked) match {
          case Some(existing) => // requestId idempotent: same reservation, no double debit
            replyTo ! Reserved(requestId, existing.id, existing.quota,
              existing.deadlineMillis, existing.delegate)
          case None =>
            clients.get(clientId) match {
              case None => replyTo ! ReserveRejected(requestId, Codes.UnknownClient)
              case Some(client) =>
                grant(client, wantItems) match {
                  case Some(r) =>
                    byRequest += requestId -> r.id
                    touch(clientId)
                    replyTo ! Reserved(requestId, r.id, r.quota, r.deadlineMillis, r.delegate)
                  case None => replyTo ! ReserveRejected(requestId, Codes.NoCapacity)
                }
            }
        }
        Behaviors.same

      case AdjustTotalWork(_, _, replyTo) =>
        replyTo ! AdjustReply(Codes.TotalWorkImmutable)
        Behaviors.same

      case DeregisterClient(clientId, replyTo) =>
        clients.get(clientId) match {
          case None => replyTo ! DeregisterReply(clientId, Some(Codes.UnknownClient))
          case Some(client) if client.inFlight > 0 || clientReserved(clientId) > 0 =>
            replyTo ! DeregisterReply(clientId, Some(Codes.DeregisterInFlight))
          case Some(client) =>
            clients -= clientId
            byRegistration -= client.registrationId
            supplyCursor = supplyCursor.filterNot(_ == clientId)
            replyTo ! DeregisterReply(clientId, None)
        }
        Behaviors.same

      case GetClientState(clientId, replyTo) =>
        replyTo ! clients.get(clientId).map(c =>
          ClientState(c.clientId, c.totalWork, c.completed, clientReserved(clientId), c.inFlight))
        Behaviors.same

      case DelegateReceived(clientId, reservationId, items, bytes) =>
        reservations.get(reservationId).filter(_.state == Locked).foreach { r =>
          reservations += reservationId -> r.copy(state = Accepted,
            acceptedItems = items, acceptedBytes = bytes)
          clients.get(clientId).foreach(c =>
            clients += clientId -> c.copy(inFlight = c.inFlight + items, lastActivityMillis = now))
        }
        Behaviors.same

      case DelegateCompleted(clientId, reservationId, items, _) =>
        reservations.get(reservationId).filter(_.state == Accepted).foreach { r =>
          reservations += reservationId -> r.copy(state = Finished)
          timers.cancel(s"lock-$reservationId")
          clients.get(clientId).foreach(c => clients += clientId -> c.copy(
            completed = c.completed + items, inFlight = c.inFlight - items,
            lastActivityMillis = now))
          supplyNext()
        }
        Behaviors.same

      case LockExpired(reservationId) =>
        reservations.get(reservationId).filter(_.state == Locked).foreach { r =>
          reservations += reservationId -> r.copy(state = Finished)
          context.stop(r.delegate)
          clients.get(r.clientId).foreach(_.ref !
            ReservationExpired[T, R](r.clientId, reservationId))
          supplyNext(exclude = Some(r.clientId))
        }
        Behaviors.same

      case IdleSweep() =>
        val cutoff = now - settings.idleDeregisterAfter.toMillis
        clients.values.filter(c => c.lastActivityMillis <= cutoff && c.inFlight == 0 &&
          clientReserved(c.clientId) == 0).foreach { c =>
          clients -= c.clientId
          byRegistration -= c.registrationId
          supplyCursor = supplyCursor.filterNot(_ == c.clientId)
          c.ref ! ClientAutoDeregistered[T, R](c.clientId, c.totalWork - c.completed)
        }
        Behaviors.same
    }.receiveSignal { case (_, Terminated(_)) => Behaviors.same }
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

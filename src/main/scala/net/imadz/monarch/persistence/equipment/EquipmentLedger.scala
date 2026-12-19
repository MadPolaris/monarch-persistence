package net.imadz.monarch.persistence.equipment

/** Durable ledger of one equipment area (issue #6, merge baseline).
  *
  * The manager is event-sourced: every accounting transition is an
  * [[EquipmentEvent]] persisted before its reply/callback is issued, and
  * recovery replays the journal to rebuild exactly this state. ActorRefs
  * are not ledger facts and never enter events or snapshots:
  *
  *  - delegate refs die with the manager. A locked reservation that
  *    survives recovery keeps its quota and its absolute lock deadline,
  *    but its old delegate ref is void; the client rebinds (resend
  *    RegisterClient with the same registrationId, or ReserveCapacity
  *    with the same requestId) and receives a freshly created delegate
  *    for the same reservation. A deadline that passed while the
  *    manager was down expires on recovery by absolute time, never by
  *    restarting the lock window.
  *  - client refs die too. Supply callbacks go only to rebound clients;
  *    re-registering is idempotent and never double-declares totalWork.
  *  - an accepted (in-flight) reservation whose delegate died has an
  *    unknown business outcome. Occupancy is retained - never silently
  *    released (capacity double-spend) and never fabricated complete.
  *    The coordinator reconciles it explicitly via ReconcileCompleted,
  *    which persists TasksCompleted(reconciled = true).
  *  - feedback result delivery is guaranteed only within a delegate's
  *    lifetime; the ledger guarantees accounting, not result transport
  *    across a crash. Results are the coordinator's to re-derive.
  */
private[persistence] sealed trait EquipmentEvent
private[persistence] object EquipmentEvent {
  final case class ClientRegistered(clientId: String, registrationId: String, areaId: String,
      totalWork: Int, atMillis: Long) extends EquipmentEvent
  final case class QuotaReserved(reservationId: String, clientId: String,
      requestId: Option[String], quota: Int, quotaBytes: Long, lockDeadlineMillis: Long,
      atMillis: Long) extends EquipmentEvent
  final case class TasksAccepted(reservationId: String, clientId: String, items: Int,
      bytes: Long, atMillis: Long) extends EquipmentEvent
  final case class TasksCompleted(reservationId: String, clientId: String, items: Int,
      bytes: Long, reconciled: Boolean, atMillis: Long) extends EquipmentEvent
  final case class ReservationExpired(reservationId: String, clientId: String, atMillis: Long)
      extends EquipmentEvent
  final case class ClientDeregistered(clientId: String, abandonedRemaining: Int, auto: Boolean,
      atMillis: Long) extends EquipmentEvent
}

private[persistence] sealed trait ReservationPhase
private[persistence] object ReservationPhase {
  case object Locked extends ReservationPhase
  case object Accepted extends ReservationPhase
  case object Finished extends ReservationPhase
}

private[persistence] final case class LedgerClient(clientId: String, registrationId: String,
    areaId: String, totalWork: Int, completed: Int, inFlight: Int, lastActivityMillis: Long)

private[persistence] final case class LedgerReservation(reservationId: String, clientId: String,
    requestId: Option[String], quota: Int, quotaBytes: Long, lockDeadlineMillis: Long,
    phase: ReservationPhase, acceptedItems: Int = 0, acceptedBytes: Long = 0)

/** Pure ledger state; evolve is replay. Invariants at all times:
  * sum(locked quota) + sum(accepted items) <= capacityItems (and bytes),
  * remaining(client) = totalWork - completed.
  */
private[persistence] final case class EquipmentLedgerState(
    clients: Map[String, LedgerClient] = Map.empty,
    reservations: Map[String, LedgerReservation] = Map.empty,
    supplyCursor: Vector[String] = Vector.empty,
    sequence: Long = 0L) {

  def byRegistration(registrationId: String): Option[LedgerClient] =
    clients.values.find(_.registrationId == registrationId)
  def byRequest(requestId: String): Option[LedgerReservation] =
    reservations.values.find(_.requestId.contains(requestId))
  def occupiedItems: Int = reservations.values.filter(_.phase != ReservationPhase.Finished).map { r =>
    if (r.phase == ReservationPhase.Locked) r.quota else r.acceptedItems }.sum
  def occupiedBytes: Long = reservations.values.filter(_.phase != ReservationPhase.Finished).map { r =>
    if (r.phase == ReservationPhase.Locked) r.quotaBytes else r.acceptedBytes }.sum
  def liveDelegates: Int = reservations.values.count(_.phase != ReservationPhase.Finished)
  def clientReserved(clientId: String): Int =
    reservations.values.filter(r => r.clientId == clientId && r.phase == ReservationPhase.Locked)
      .map(_.quota).sum
  def remaining(client: LedgerClient): Int =
    client.totalWork - client.completed - client.inFlight - clientReserved(client.clientId)
}

private[persistence] object EquipmentLedgerState {
  import EquipmentEvent._

  private def seqOf(id: String): Long =
    id.lastIndexOf('-') match {
      case i if i >= 0 => scala.util.Try(id.substring(i + 1).toLong).getOrElse(0L)
      case _ => 0L
    }

  def evolve(state: EquipmentLedgerState, event: EquipmentEvent): EquipmentLedgerState =
    event match {
      case ClientRegistered(clientId, registrationId, areaId, totalWork, at) =>
        state.copy(
          clients = state.clients + (clientId ->
            LedgerClient(clientId, registrationId, areaId, totalWork, 0, 0, at)),
          supplyCursor = state.supplyCursor :+ clientId,
          sequence = math.max(state.sequence, seqOf(clientId)))
      case QuotaReserved(reservationId, clientId, requestId, quota, quotaBytes, deadline, at) =>
        state.copy(
          reservations = state.reservations + (reservationId ->
            LedgerReservation(reservationId, clientId, requestId, quota, quotaBytes, deadline,
              ReservationPhase.Locked)),
          clients = state.clients.get(clientId).fold(state.clients)(c =>
            state.clients + (clientId -> c.copy(lastActivityMillis = at))),
          sequence = math.max(state.sequence, seqOf(reservationId)))
      case TasksAccepted(reservationId, clientId, items, bytes, at) =>
        state.copy(
          reservations = state.reservations.get(reservationId).fold(state.reservations)(r =>
            state.reservations + (reservationId -> r.copy(phase = ReservationPhase.Accepted,
              acceptedItems = items, acceptedBytes = bytes))),
          clients = state.clients.get(clientId).fold(state.clients)(c =>
            state.clients + (clientId -> c.copy(inFlight = c.inFlight + items,
              lastActivityMillis = at))))
      case TasksCompleted(reservationId, clientId, items, _, _, at) =>
        state.copy(
          reservations = state.reservations.get(reservationId).fold(state.reservations)(r =>
            state.reservations + (reservationId -> r.copy(phase = ReservationPhase.Finished))),
          clients = state.clients.get(clientId).fold(state.clients)(c =>
            state.clients + (clientId -> c.copy(completed = c.completed + items,
              inFlight = c.inFlight - items, lastActivityMillis = at))))
      case ReservationExpired(reservationId, _, _) =>
        state.copy(reservations = state.reservations.get(reservationId)
          .fold(state.reservations)(r =>
            state.reservations + (reservationId -> r.copy(phase = ReservationPhase.Finished))))
      case ClientDeregistered(clientId, _, _, _) =>
        state.copy(clients = state.clients - clientId,
          supplyCursor = state.supplyCursor.filterNot(_ == clientId))
    }
}

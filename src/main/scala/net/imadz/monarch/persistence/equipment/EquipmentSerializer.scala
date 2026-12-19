package net.imadz.monarch.persistence.equipment

import akka.actor.ExtendedActorSystem
import akka.serialization.SerializerWithStringManifest
import net.imadz.monarch.persistence.equipment.proto._

/** Journal/snapshot serializer for the equipment ledger.
  *
  * Identifier 77102170 and manifests EE1/ES1 are frozen once written to a
  * journal: never change the id, never reuse it for another type. Shape
  * evolution goes through schema_version + new oneof arms / event
  * adapters; old events stay readable forever.
  */
final class EquipmentSerializer(system: ExtendedActorSystem) extends SerializerWithStringManifest {
  override val identifier: Int = EquipmentSerializer.Identifier
  override def manifest(value: AnyRef): String = value match {
    case _: EquipmentEvent => "EE1"
    case _: EquipmentLedgerState => "ES1"
    case _ => throw new IllegalArgumentException("unsupported equipment persistence value")
  }
  override def toBinary(value: AnyRef): Array[Byte] = value match {
    case e: EquipmentEvent => EquipmentProtoConverters.eventToProto(e).toByteArray
    case s: EquipmentLedgerState => EquipmentProtoConverters.stateToProto(s).toByteArray
    case _ => throw new IllegalArgumentException("unsupported equipment persistence value")
  }
  override def fromBinary(bytes: Array[Byte], manifest: String): AnyRef = manifest match {
    case "EE1" => EquipmentProtoConverters.eventFromProto(EquipmentEventPO.parseFrom(bytes))
    case "ES1" => EquipmentProtoConverters.stateFromProto(EquipmentLedgerStatePO.parseFrom(bytes))
    case _ => throw new IllegalArgumentException(
      s"unsupported equipment persistence manifest: $manifest")
  }
}

object EquipmentSerializer {
  val Identifier: Int = 77102170
}

private[persistence] object EquipmentProtoConverters {
  import EquipmentEvent._

  private def requireSchema(version: Int): Unit =
    require(version == 1, s"unsupported equipment schema_version: $version")

  def eventToProto(event: EquipmentEvent): EquipmentEventPO = event match {
    case ClientRegistered(clientId, registrationId, areaId, totalWork, at) =>
      EquipmentEventPO(schemaVersion = 1, event = EquipmentEventPO.Event.ClientRegistered(
        EquipmentClientRegisteredPO(clientId, registrationId, areaId, totalWork, at)))
    case QuotaReserved(reservationId, clientId, requestId, quota, quotaBytes, deadline, at) =>
      EquipmentEventPO(schemaVersion = 1, event = EquipmentEventPO.Event.QuotaReserved(
        EquipmentQuotaReservedPO(reservationId, clientId, requestId, quota, quotaBytes, deadline, at)))
    case TasksAccepted(reservationId, clientId, items, bytes, at) =>
      EquipmentEventPO(schemaVersion = 1, event = EquipmentEventPO.Event.TasksAccepted(
        EquipmentTasksAcceptedPO(reservationId, clientId, items, bytes, at)))
    case TasksCompleted(reservationId, clientId, items, bytes, reconciled, at) =>
      EquipmentEventPO(schemaVersion = 1, event = EquipmentEventPO.Event.TasksCompleted(
        EquipmentTasksCompletedPO(reservationId, clientId, items, bytes, reconciled, at)))
    case ReservationExpired(reservationId, clientId, at) =>
      EquipmentEventPO(schemaVersion = 1, event = EquipmentEventPO.Event.ReservationExpired(
        EquipmentReservationExpiredPO(reservationId, clientId, at)))
    case ClientDeregistered(clientId, abandoned, auto, at) =>
      EquipmentEventPO(schemaVersion = 1, event = EquipmentEventPO.Event.ClientDeregistered(
        EquipmentClientDeregisteredPO(clientId, abandoned, auto, at)))
  }

  def eventFromProto(po: EquipmentEventPO): EquipmentEvent = {
    requireSchema(po.schemaVersion)
    po.event match {
      case EquipmentEventPO.Event.ClientRegistered(p) =>
        ClientRegistered(p.clientId, p.registrationId, p.areaId, p.totalWork, p.atMillis)
      case EquipmentEventPO.Event.QuotaReserved(p) =>
        QuotaReserved(p.reservationId, p.clientId, p.requestId, p.quota, p.quotaBytes,
          p.lockDeadlineMillis, p.atMillis)
      case EquipmentEventPO.Event.TasksAccepted(p) =>
        TasksAccepted(p.reservationId, p.clientId, p.items, p.bytes, p.atMillis)
      case EquipmentEventPO.Event.TasksCompleted(p) =>
        TasksCompleted(p.reservationId, p.clientId, p.items, p.bytes, p.reconciled, p.atMillis)
      case EquipmentEventPO.Event.ReservationExpired(p) =>
        ReservationExpired(p.reservationId, p.clientId, p.atMillis)
      case EquipmentEventPO.Event.ClientDeregistered(p) =>
        ClientDeregistered(p.clientId, p.abandonedRemaining, p.auto, p.atMillis)
      case EquipmentEventPO.Event.Empty =>
        throw new IllegalArgumentException("equipment event with empty oneof")
    }
  }

  private def phaseToInt(phase: ReservationPhase): Int = phase match {
    case ReservationPhase.Locked => 1
    case ReservationPhase.Accepted => 2
    case ReservationPhase.Finished => 3
  }
  private def phaseFromInt(value: Int): ReservationPhase = value match {
    case 1 => ReservationPhase.Locked
    case 2 => ReservationPhase.Accepted
    case 3 => ReservationPhase.Finished
    case other => throw new IllegalArgumentException(s"unknown reservation phase: $other")
  }

  def stateToProto(state: EquipmentLedgerState): EquipmentLedgerStatePO =
    EquipmentLedgerStatePO(
      schemaVersion = 1,
      clients = state.clients.values.toSeq.sortBy(_.clientId).map(c =>
        EquipmentClientPO(c.clientId, c.registrationId, c.areaId, c.totalWork, c.completed,
          c.inFlight, c.lastActivityMillis)),
      reservations = state.reservations.values.toSeq.sortBy(_.reservationId).map(r =>
        EquipmentReservationPO(r.reservationId, r.clientId, r.requestId, r.quota, r.quotaBytes,
          r.lockDeadlineMillis, phaseToInt(r.phase), r.acceptedItems, r.acceptedBytes)),
      supplyCursor = state.supplyCursor,
      sequence = state.sequence)

  def stateFromProto(po: EquipmentLedgerStatePO): EquipmentLedgerState = {
    requireSchema(po.schemaVersion)
    EquipmentLedgerState(
      clients = po.clients.map(c => c.clientId -> LedgerClient(c.clientId, c.registrationId,
        c.areaId, c.totalWork, c.completed, c.inFlight, c.lastActivityMillis)).toMap,
      reservations = po.reservations.map(r => r.reservationId -> LedgerReservation(
        r.reservationId, r.clientId, r.requestId, r.quota, r.quotaBytes, r.lockDeadlineMillis,
        phaseFromInt(r.state), r.acceptedItems, r.acceptedBytes)).toMap,
      supplyCursor = po.supplyCursor.toVector,
      sequence = po.sequence)
  }
}

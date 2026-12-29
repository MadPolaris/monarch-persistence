package net.imadz.monarch.persistence.custody

import akka.serialization.SerializerWithStringManifest
import net.imadz.monarch.domain._
import net.imadz.monarch.persistence.custody.proto._

/** Pure Protobuf serializer for `DeliveryTransferEvent` and `DeliveryTransferState` (`R-22`, zero Java/Jackson
  * serialization). Rejects unknown manifests, unknown schema versions, empty oneofs, unknown enum codes, blank IDs, and
  * violated bounds fail-closed.
  */
final class DeliveryTransferSerializer extends SerializerWithStringManifest {
  import DeliveryTransferSerializer._
  import DeliveryTransferStateSerializer.failProto

  override def identifier: Int = Identifier

  override def manifest(o: AnyRef): String = o match {
    case _: DeliveryTransferEvent => EventManifest
    case _: DeliveryTransferState => StateManifest
    case other => failProto(s"Unsupported delivery transfer type: ${other.getClass.getName}")
  }

  override def toBinary(o: AnyRef): Array[Byte] = o match {
    case ev: DeliveryTransferEvent => eventToProto(ev).toByteArray
    case st: DeliveryTransferState => stateToProto(st).toByteArray
    case other => failProto(s"Unsupported delivery transfer type: ${other.getClass.getName}")
  }

  override def fromBinary(bytes: Array[Byte], manifest: String): AnyRef = manifest match {
    case EventManifest => eventFromProto(DeliveryTransferEventPO.parseFrom(bytes))
    case StateManifest => stateFromProto(DeliveryTransferStatePO.parseFrom(bytes))
    case other => failProto(s"Unknown delivery transfer manifest: $other")
  }
}

object DeliveryTransferSerializer {
  import DeliveryTransferStateSerializer._

  val Identifier: Int = 77102184
  val ManifestPrefix: String = "xfer.v1."
  val EventManifest: String = s"${ManifestPrefix}event"
  val StateManifest: String = s"${ManifestPrefix}state"
  val CurrentSchemaVersion: Int = DeliveryTransferStateSerializer.CurrentSchemaVersion

  def stateToProto(state: DeliveryTransferState): DeliveryTransferStatePO =
    DeliveryTransferStateSerializer.stateToProto(state)

  def stateFromProto(po: DeliveryTransferStatePO): DeliveryTransferState =
    DeliveryTransferStateSerializer.stateFromProto(po)

  def eventToProto(event: DeliveryTransferEvent): DeliveryTransferEventPO = {
    val arm = event match {
      case e: DeliveryTransferLifecycleEvent => lifecycleToProto(e)
      case e: DeliveryTransferMovementEvent => movementToProto(e)
      case e: DeliveryTransferFaultEvent => faultToProto(e)
    }
    DeliveryTransferEventPO(schemaVersion = CurrentSchemaVersion, event = arm)
  }

  private def lifecycleToProto(event: DeliveryTransferLifecycleEvent): DeliveryTransferEventPO.Event = {
    import DeliveryTransferEvent._
    import DeliveryTransferEventPO.Event
    event match {
      case e: TransferPlanned =>
        Event.TransferPlanned(
          TransferPlannedPO(
            transferId = e.transferId.value,
            processBatchId = e.processBatchId.value,
            workOrderId = e.workOrderId.value,
            lotId = e.lotId.value,
            itemCount = e.itemCount,
            amountMinor = e.amountMinor,
            sourceLocation = e.sourceLocation.value,
            destLocation = e.destLocation.value,
            reservationId = e.reservationId.value,
            leaseExpiresAtMillis = e.leaseExpiresAtMillis,
            conveyanceUnitId = e.conveyanceUnitId.map(_.value),
            atMillis = e.atMillis
          )
        )
      case e: PlannedTransferAborted =>
        Event.PlannedTransferAborted(PlannedTransferAbortedPO(e.transferId.value, e.reason, e.atMillis))
      case e: TransferVerificationResolved =>
        Event.TransferVerificationResolved(
          TransferVerificationResolvedPO(
            transferId = e.transferId.value,
            operatorId = e.operatorId,
            reason = e.reason,
            resolution = resolutionToCode(e.resolution),
            atMillis = e.atMillis
          )
        )
    }
  }

  private def movementToProto(event: DeliveryTransferMovementEvent): DeliveryTransferEventPO.Event = {
    import DeliveryTransferEvent._
    import DeliveryTransferEventPO.Event
    event match {
      case e: TransferAcquireStarted =>
        Event.TransferAcquireStarted(TransferAcquireStartedPO(e.transferId.value, e.attemptEpoch, e.atMillis))
      case e: TransferMaterialAcquired =>
        Event.TransferMaterialAcquired(TransferMaterialAcquiredPO(e.transferId.value, e.attemptEpoch, e.atMillis))
      case e: TransferReservationLostInTransit =>
        Event.TransferReservationLostInTransit(
          TransferReservationLostInTransitPO(e.transferId.value, e.lostReservationId.value, e.reason, e.atMillis)
        )
      case e: TransferDivertedReservationBound =>
        Event.TransferDivertedReservationBound(
          TransferDivertedReservationBoundPO(
            transferId = e.transferId.value,
            newDestLocation = e.newDestLocation.value,
            newReservationId = e.newReservationId.value,
            newLeaseExpiresAtMillis = e.newLeaseExpiresAtMillis,
            divertCount = e.divertCount,
            atMillis = e.atMillis
          )
        )
      case e: TransferDepositStarted =>
        Event.TransferDepositStarted(
          TransferDepositStartedPO(e.transferId.value, e.custodyKey.value, e.attemptEpoch, e.atMillis)
        )
      case e: TransferDepositConfirmed =>
        Event.TransferDepositConfirmed(
          TransferDepositConfirmedPO(e.transferId.value, e.attemptEpoch, e.depositReceiptId, e.atMillis)
        )
    }
  }

  private def faultToProto(event: DeliveryTransferFaultEvent): DeliveryTransferEventPO.Event = {
    import DeliveryTransferEvent._
    import DeliveryTransferEventPO.Event
    event match {
      case e: TransferAcquireFaultRecorded =>
        Event.TransferAcquireFaultRecorded(
          TransferAcquireFaultRecordedPO(e.transferId.value, e.nextAttemptEpoch, e.reason, e.atMillis)
        )
      case e: TransferInTransitFaultRecorded =>
        Event.TransferInTransitFaultRecorded(
          TransferInTransitFaultRecordedPO(e.transferId.value, e.nextAttemptEpoch, e.reason, e.atMillis)
        )
      case e: TransferDepositFaultRecorded =>
        Event.TransferDepositFaultRecorded(
          TransferDepositFaultRecordedPO(e.transferId.value, e.nextAttemptEpoch, e.reason, e.atMillis)
        )
    }
  }

  def eventFromProto(po: DeliveryTransferEventPO): DeliveryTransferEvent = {
    import DeliveryTransferEvent._
    import DeliveryTransferEventPO.Event
    requireSchema(po.schemaVersion)
    po.event match {
      case Event.TransferPlanned(p) => decodePlannedEvent(p)
      case Event.PlannedTransferAborted(p) =>
        PlannedTransferAborted(
          TransferId(requireNonBlank(p.transferId, "transfer_id")),
          requireNonBlank(p.reason, "reason"),
          p.atMillis
        )
      case Event.TransferAcquireStarted(p) =>
        requireEqualLong(
          p.attemptEpoch,
          EpochClearAcquireOrTransit,
          "TransferAcquireStarted.attempt_epoch mismatch"
        )
        TransferAcquireStarted(TransferId(requireNonBlank(p.transferId, "transfer_id")), p.attemptEpoch, p.atMillis)
      case Event.TransferMaterialAcquired(p) =>
        requireEqualLong(
          p.attemptEpoch,
          EpochClearAcquireOrTransit,
          "TransferMaterialAcquired.attempt_epoch mismatch"
        )
        TransferMaterialAcquired(TransferId(requireNonBlank(p.transferId, "transfer_id")), p.attemptEpoch, p.atMillis)
      case Event.TransferAcquireFaultRecorded(p) =>
        requireEqualLong(
          p.nextAttemptEpoch,
          EpochFaultAcquireOrClearDeposit,
          "TransferAcquireFaultRecorded.next_attempt_epoch mismatch"
        )
        TransferAcquireFaultRecorded(
          TransferId(requireNonBlank(p.transferId, "transfer_id")),
          p.nextAttemptEpoch,
          requireNonBlank(p.reason, "reason"),
          p.atMillis
        )
      case Event.TransferInTransitFaultRecorded(p) =>
        requireEqualLong(
          p.nextAttemptEpoch,
          EpochFaultAcquireOrClearDeposit,
          "TransferInTransitFaultRecorded.next_attempt_epoch mismatch"
        )
        TransferInTransitFaultRecorded(
          TransferId(requireNonBlank(p.transferId, "transfer_id")),
          p.nextAttemptEpoch,
          requireNonBlank(p.reason, "reason"),
          p.atMillis
        )
      case other => decodeTailEvent(other)
    }
  }

  private def decodePlannedEvent(p: TransferPlannedPO): DeliveryTransferEvent.TransferPlanned = {
    if (p.itemCount < 1L) failProto("TransferPlanned.item_count must be >= 1")
    if (p.amountMinor < 0L) failProto("TransferPlanned.amount_minor must be >= 0")
    requirePositiveLong(p.leaseExpiresAtMillis, "lease_expires_at_millis")
    if (p.leaseExpiresAtMillis <= p.atMillis) {
      failProto("TransferPlanned.lease_expires_at_millis must be > at_millis")
    }
    val src = CustodyLocationRef(requireNonBlank(p.sourceLocation, "source_location"))
    val dst = CustodyLocationRef(requireNonBlank(p.destLocation, "dest_location"))
    requireDistinctLocations(src, dst)
    DeliveryTransferEvent.TransferPlanned(
      transferId = TransferId(requireNonBlank(p.transferId, "transfer_id")),
      processBatchId = ProcessBatchId(requireNonBlank(p.processBatchId, "process_batch_id")),
      workOrderId = WorkOrderId(requireNonBlank(p.workOrderId, "work_order_id")),
      lotId = LotId(requireNonBlank(p.lotId, "lot_id")),
      itemCount = p.itemCount,
      amountMinor = p.amountMinor,
      sourceLocation = src,
      destLocation = dst,
      reservationId = CustodyReservationId(requireNonBlank(p.reservationId, "reservation_id")),
      leaseExpiresAtMillis = p.leaseExpiresAtMillis,
      conveyanceUnitId = p.conveyanceUnitId.map(u => ConveyanceUnitId(requireNonBlank(u, "conveyance_unit_id"))),
      atMillis = p.atMillis
    )
  }

  private def decodeTailEvent(ev: DeliveryTransferEventPO.Event): DeliveryTransferEvent = {
    import DeliveryTransferEvent._
    import DeliveryTransferEventPO.Event
    ev match {
      case Event.TransferReservationLostInTransit(p) =>
        TransferReservationLostInTransit(
          TransferId(requireNonBlank(p.transferId, "transfer_id")),
          CustodyReservationId(requireNonBlank(p.lostReservationId, "lost_reservation_id")),
          requireNonBlank(p.reason, "reason"),
          p.atMillis
        )
      case Event.TransferDivertedReservationBound(p) =>
        requirePositiveLong(p.newLeaseExpiresAtMillis, "new_lease_expires_at_millis")
        if (p.newLeaseExpiresAtMillis <= p.atMillis) {
          failProto("TransferDivertedReservationBound.new_lease_expires_at_millis must be > at_millis")
        }
        requirePositiveLong(p.divertCount, "divert_count")
        TransferDivertedReservationBound(
          transferId = TransferId(requireNonBlank(p.transferId, "transfer_id")),
          newDestLocation = CustodyLocationRef(requireNonBlank(p.newDestLocation, "new_dest_location")),
          newReservationId = CustodyReservationId(requireNonBlank(p.newReservationId, "new_reservation_id")),
          newLeaseExpiresAtMillis = p.newLeaseExpiresAtMillis,
          divertCount = p.divertCount,
          atMillis = p.atMillis
        )
      case Event.TransferDepositStarted(p) =>
        requireEqualLong(
          p.attemptEpoch,
          EpochFaultAcquireOrClearDeposit,
          "TransferDepositStarted.attempt_epoch mismatch"
        )
        TransferDepositStarted(
          TransferId(requireNonBlank(p.transferId, "transfer_id")),
          CustodyKey(requireNonBlank(p.custodyKey, "custody_key")),
          p.attemptEpoch,
          p.atMillis
        )
      case Event.TransferDepositConfirmed(p) =>
        requireEqualLong(
          p.attemptEpoch,
          EpochFaultAcquireOrClearDeposit,
          "TransferDepositConfirmed.attempt_epoch mismatch"
        )
        TransferDepositConfirmed(
          TransferId(requireNonBlank(p.transferId, "transfer_id")),
          p.attemptEpoch,
          requireNonBlank(p.depositReceiptId, "deposit_receipt_id"),
          p.atMillis
        )
      case Event.TransferDepositFaultRecorded(p) =>
        requireEqualLong(
          p.nextAttemptEpoch,
          EpochFaultDeposit,
          "TransferDepositFaultRecorded.next_attempt_epoch mismatch"
        )
        TransferDepositFaultRecorded(
          TransferId(requireNonBlank(p.transferId, "transfer_id")),
          p.nextAttemptEpoch,
          requireNonBlank(p.reason, "reason"),
          p.atMillis
        )
      case Event.TransferVerificationResolved(p) =>
        TransferVerificationResolved(
          TransferId(requireNonBlank(p.transferId, "transfer_id")),
          requireNonBlank(p.operatorId, "operator_id"),
          requireNonBlank(p.reason, "reason"),
          resolutionFromCode(p.resolution),
          p.atMillis
        )
      case _ =>
        failProto("delivery transfer event with empty oneof")
    }
  }

  private def requirePositiveLong(value: Long, field: String): Unit =
    if (value < 1L) failProto(s"$field must be >= 1")
}

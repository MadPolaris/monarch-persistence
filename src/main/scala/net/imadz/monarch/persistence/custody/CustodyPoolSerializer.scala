package net.imadz.monarch.persistence.custody

import akka.serialization.SerializerWithStringManifest
import net.imadz.monarch.domain._
import net.imadz.monarch.persistence.custody.proto._

/** Pure Protobuf serializer for `CustodyPoolEvent` and `CustodyPoolState` (`R-22`, zero Java/Jackson serialization).
  * Rejects unknown manifests, unknown schema versions, empty oneofs, unknown enum codes, and duplicate keys
  * fail-closed.
  */
final class CustodyPoolSerializer extends SerializerWithStringManifest {
  import CustodyPoolSerializer._
  import CustodyPoolStateSerializer.failProto

  override def identifier: Int = Identifier

  override def manifest(o: AnyRef): String = o match {
    case _: CustodyPoolEvent => EventManifest
    case _: CustodyPoolState => StateManifest
    case other => failProto(s"Unsupported custody pool type: ${other.getClass.getName}")
  }

  override def toBinary(o: AnyRef): Array[Byte] = o match {
    case ev: CustodyPoolEvent => eventToProto(ev).toByteArray
    case st: CustodyPoolState => stateToProto(st).toByteArray
    case other => failProto(s"Unsupported custody pool type: ${other.getClass.getName}")
  }

  override def fromBinary(bytes: Array[Byte], manifest: String): AnyRef = manifest match {
    case EventManifest => eventFromProto(CustodyPoolEventPO.parseFrom(bytes))
    case StateManifest => stateFromProto(CustodyPoolStatePO.parseFrom(bytes))
    case other => failProto(s"Unknown custody pool manifest: $other")
  }
}

object CustodyPoolSerializer {
  import CustodyPoolStateSerializer._

  val Identifier: Int = 77102182
  val ManifestPrefix: String = "pool.v1."
  val EventManifest: String = s"${ManifestPrefix}event"
  val StateManifest: String = s"${ManifestPrefix}state"
  val CurrentSchemaVersion: Int = CustodyPoolStateSerializer.CurrentSchemaVersion

  def stateToProto(state: CustodyPoolState): CustodyPoolStatePO =
    CustodyPoolStateSerializer.stateToProto(state)

  def stateFromProto(po: CustodyPoolStatePO): CustodyPoolState =
    CustodyPoolStateSerializer.stateFromProto(po)

  def eventToProto(event: CustodyPoolEvent): CustodyPoolEventPO = {
    val arm = event match {
      case e: CustodyPoolLifecycleEvent => lifecycleEventToProto(e)
      case e: CustodyPoolReservationEvent => reservationEventToProto(e)
      case e: CustodyPoolMaterialEvent => materialEventToProto(e)
    }
    CustodyPoolEventPO(schemaVersion = CurrentSchemaVersion, event = arm)
  }

  private def lifecycleEventToProto(event: CustodyPoolLifecycleEvent): CustodyPoolEventPO.Event = {
    import CustodyPoolEvent._
    import CustodyPoolEventPO.Event
    event match {
      case e: CustodyPoolInitialized =>
        Event.PoolInitialized(
          CustodyPoolInitializedPO(
            poolId = e.poolId.value,
            zoneKind = zoneKindToCode(e.zoneKind),
            boundAreaId = e.boundAreaId.map(_.value),
            maxBatchSlots = e.maxBatchSlots,
            maxTotalItems = e.maxTotalItems,
            partitionCaps = encodePartitionCaps(e.partitionCaps),
            operatorId = e.operatorId,
            reason = e.reason,
            atMillis = e.atMillis
          )
        )
      case e: CustodyPoolDrainStarted =>
        Event.DrainStarted(CustodyPoolDrainStartedPO(e.poolId.value, e.operatorId, e.reason, e.atMillis))
      case e: CustodyPoolResumed =>
        Event.PoolResumed(CustodyPoolResumedPO(e.poolId.value, e.operatorId, e.reason, e.atMillis))
      case e: CustodyPoolClosed =>
        Event.PoolClosed(CustodyPoolClosedPO(e.poolId.value, e.operatorId, e.reason, e.atMillis))
    }
  }

  private def reservationEventToProto(event: CustodyPoolReservationEvent): CustodyPoolEventPO.Event = {
    import CustodyPoolEvent._
    import CustodyPoolEventPO.Event
    event match {
      case e: CustodySlotReserved =>
        Event.SlotReserved(CustodySlotReservedPO(e.poolId.value, Some(reservedToProto(e.reservation))))
      case e: CustodyReservationRenewed =>
        Event.ReservationRenewed(
          CustodyReservationRenewedPO(
            poolId = e.poolId.value,
            slotId = e.slotId.value,
            reservationId = e.reservationId.value,
            processBatchId = e.processBatchId.value,
            newLeaseExpiresAtMillis = e.newLeaseExpiresAtMillis,
            atMillis = e.atMillis
          )
        )
      case e: CustodyReservationCancelled =>
        Event.ReservationCancelled(
          CustodyReservationCancelledPO(
            poolId = e.poolId.value,
            slotId = e.slotId.value,
            reservationId = e.reservationId.value,
            partitionId = e.partitionId.value,
            processBatchId = e.processBatchId.value,
            releasedItemCount = e.releasedItemCount,
            releasedAmountMinor = e.releasedAmountMinor,
            reason = e.reason,
            atMillis = e.atMillis
          )
        )
      case e: CustodyReservationExpired =>
        Event.ReservationExpired(
          CustodyReservationExpiredPO(
            poolId = e.poolId.value,
            slotId = e.slotId.value,
            reservationId = e.reservationId.value,
            partitionId = e.partitionId.value,
            processBatchId = e.processBatchId.value,
            releasedItemCount = e.releasedItemCount,
            releasedAmountMinor = e.releasedAmountMinor,
            atMillis = e.atMillis
          )
        )
    }
  }

  private def materialEventToProto(event: CustodyPoolMaterialEvent): CustodyPoolEventPO.Event = {
    import CustodyPoolEvent._
    import CustodyPoolEventPO.Event
    event match {
      case e: CustodyEntryDeposited =>
        Event.EntryDeposited(
          CustodyEntryDepositedPO(
            poolId = e.poolId.value,
            slotId = e.slotId.value,
            entryId = e.entryId.value,
            reservationId = e.reservationId.value,
            partitionId = e.partitionId.value,
            processBatchId = e.processBatchId.value,
            workOrderId = e.workOrderId.value,
            lotId = e.lotId.value,
            originalLotId = e.originalLotId.value,
            custodyKey = e.custodyKey.value,
            itemCount = e.itemCount,
            amountMinor = e.amountMinor,
            storedAtMillis = e.storedAtMillis
          )
        )
      case e: CustodyEntryWithdrawn =>
        Event.EntryWithdrawn(
          CustodyEntryWithdrawnPO(
            poolId = e.poolId.value,
            slotId = e.slotId.value,
            entryId = e.entryId.value,
            partitionId = e.partitionId.value,
            processBatchId = e.processBatchId.value,
            withdrawnItemCount = e.withdrawnItemCount,
            withdrawnAmountMinor = e.withdrawnAmountMinor,
            atMillis = e.atMillis
          )
        )
      case e: CustodyEntryLockedForReBatch =>
        Event.EntryLockedForRebatch(
          CustodyEntryLockedForReBatchPO(
            e.poolId.value,
            e.slotId.value,
            e.entryId.value,
            e.reBatchId.value,
            e.workOrderId.value,
            e.atMillis
          )
        )
      case e: CustodyReBatchLockReleased =>
        Event.RebatchLockReleased(
          CustodyReBatchLockReleasedPO(
            e.poolId.value,
            e.slotId.value,
            e.entryId.value,
            e.reBatchId.value,
            e.reason,
            e.atMillis
          )
        )
      case e: CustodyLockedEntryConsumed =>
        Event.LockedEntryConsumed(
          CustodyLockedEntryConsumedPO(
            poolId = e.poolId.value,
            slotId = e.slotId.value,
            entryId = e.entryId.value,
            partitionId = e.partitionId.value,
            rebatchId = e.reBatchId.value,
            processBatchId = e.processBatchId.value,
            consumedItemCount = e.consumedItemCount,
            consumedAmountMinor = e.consumedAmountMinor,
            atMillis = e.atMillis
          )
        )
      case e: CustodyDwellAlertEscalated =>
        Event.DwellAlertEscalated(
          CustodyDwellAlertEscalatedPO(
            e.poolId.value,
            e.slotId.value,
            e.entryId.value,
            escalatedDwellToCode(e.newLevel),
            e.atMillis
          )
        )
    }
  }

  def eventFromProto(po: CustodyPoolEventPO): CustodyPoolEvent = {
    import CustodyPoolEvent._
    import CustodyPoolEventPO.Event
    requireSchema(po.schemaVersion)
    po.event match {
      case Event.PoolInitialized(p) =>
        CustodyPoolInitialized(
          poolId = CustodyPoolId(p.poolId),
          zoneKind = zoneKindFromCode(p.zoneKind),
          boundAreaId = p.boundAreaId.map(AreaId.apply),
          maxBatchSlots = p.maxBatchSlots,
          maxTotalItems = p.maxTotalItems,
          partitionCaps = decodeUniquePartitionCaps(p.partitionCaps),
          operatorId = p.operatorId,
          reason = p.reason,
          atMillis = p.atMillis
        )
      case Event.SlotReserved(p) =>
        CustodySlotReserved(CustodyPoolId(p.poolId), reservedFromProto(requireOpt(p.reservation, "reservation")))
      case Event.ReservationRenewed(p) =>
        CustodyReservationRenewed(
          CustodyPoolId(p.poolId),
          CustodySlotId(p.slotId),
          CustodyReservationId(p.reservationId),
          ProcessBatchId(p.processBatchId),
          p.newLeaseExpiresAtMillis,
          p.atMillis
        )
      case Event.ReservationCancelled(p) =>
        CustodyReservationCancelled(
          CustodyPoolId(p.poolId),
          CustodySlotId(p.slotId),
          CustodyReservationId(p.reservationId),
          CustodyPartitionId(p.partitionId),
          ProcessBatchId(p.processBatchId),
          p.releasedItemCount,
          p.releasedAmountMinor,
          p.reason,
          p.atMillis
        )
      case Event.ReservationExpired(p) =>
        CustodyReservationExpired(
          CustodyPoolId(p.poolId),
          CustodySlotId(p.slotId),
          CustodyReservationId(p.reservationId),
          CustodyPartitionId(p.partitionId),
          ProcessBatchId(p.processBatchId),
          p.releasedItemCount,
          p.releasedAmountMinor,
          p.atMillis
        )
      case other => decodeMaterialOrLifecycleEvent(other)
    }
  }

  private def decodeMaterialOrLifecycleEvent(ev: CustodyPoolEventPO.Event): CustodyPoolEvent = {
    import CustodyPoolEvent._
    import CustodyPoolEventPO.Event
    ev match {
      case Event.EntryDeposited(p) =>
        CustodyEntryDeposited(
          poolId = CustodyPoolId(p.poolId),
          slotId = CustodySlotId(p.slotId),
          entryId = CustodyEntryId(p.entryId),
          reservationId = CustodyReservationId(p.reservationId),
          partitionId = CustodyPartitionId(p.partitionId),
          processBatchId = ProcessBatchId(p.processBatchId),
          workOrderId = WorkOrderId(p.workOrderId),
          lotId = LotId(p.lotId),
          originalLotId = OriginalLotId(p.originalLotId),
          custodyKey = CustodyKey(p.custodyKey),
          itemCount = p.itemCount,
          amountMinor = p.amountMinor,
          storedAtMillis = p.storedAtMillis
        )
      case Event.EntryWithdrawn(p) =>
        CustodyEntryWithdrawn(
          CustodyPoolId(p.poolId),
          CustodySlotId(p.slotId),
          CustodyEntryId(p.entryId),
          CustodyPartitionId(p.partitionId),
          ProcessBatchId(p.processBatchId),
          p.withdrawnItemCount,
          p.withdrawnAmountMinor,
          p.atMillis
        )
      case Event.EntryLockedForRebatch(p) =>
        CustodyEntryLockedForReBatch(
          CustodyPoolId(p.poolId),
          CustodySlotId(p.slotId),
          CustodyEntryId(p.entryId),
          ReBatchId(p.rebatchId),
          WorkOrderId(p.workOrderId),
          p.atMillis
        )
      case Event.RebatchLockReleased(p) =>
        CustodyReBatchLockReleased(
          CustodyPoolId(p.poolId),
          CustodySlotId(p.slotId),
          CustodyEntryId(p.entryId),
          ReBatchId(p.rebatchId),
          p.reason,
          p.atMillis
        )
      case Event.LockedEntryConsumed(p) =>
        CustodyLockedEntryConsumed(
          CustodyPoolId(p.poolId),
          CustodySlotId(p.slotId),
          CustodyEntryId(p.entryId),
          CustodyPartitionId(p.partitionId),
          ReBatchId(p.rebatchId),
          ProcessBatchId(p.processBatchId),
          p.consumedItemCount,
          p.consumedAmountMinor,
          p.atMillis
        )
      case other => decodeTailEvent(other)
    }
  }

  private def decodeTailEvent(ev: CustodyPoolEventPO.Event): CustodyPoolEvent = {
    import CustodyPoolEvent._
    import CustodyPoolEventPO.Event
    ev match {
      case Event.DwellAlertEscalated(p) =>
        CustodyDwellAlertEscalated(
          CustodyPoolId(p.poolId),
          CustodySlotId(p.slotId),
          CustodyEntryId(p.entryId),
          escalatedDwellFromCode(p.newLevel),
          p.atMillis
        )
      case Event.DrainStarted(p) =>
        CustodyPoolDrainStarted(CustodyPoolId(p.poolId), p.operatorId, p.reason, p.atMillis)
      case Event.PoolResumed(p) =>
        CustodyPoolResumed(CustodyPoolId(p.poolId), p.operatorId, p.reason, p.atMillis)
      case Event.PoolClosed(p) =>
        CustodyPoolClosed(CustodyPoolId(p.poolId), p.operatorId, p.reason, p.atMillis)
      case _ =>
        failProto("custody pool event with empty oneof")
    }
  }
}

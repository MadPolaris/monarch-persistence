package net.imadz.monarch.persistence.custody

import net.imadz.monarch.domain._

/** Orthogonal slot-state ADT aligned with `monarch_statecharts.json` Regions 2 & 3 (`TrackedSlot` x `DwellAlert`). */
sealed trait CustodySlotRecord {
  def slotId: CustodySlotId
  def partitionId: CustodyPartitionId
  def processBatchId: ProcessBatchId
  def itemCount: Long
  def amountMinor: Long
  def slotStateName: String
  def dwellAlertLevel: DwellAlertLevel
  def slotHoldsMaterial: Boolean
  def leaseTimerArmed: Boolean
  def dwellTimerArmed: Boolean
  def toSnapshot: CustodySlotSnapshot
}

final case class ReservedSlot(
    slotId: CustodySlotId,
    reservationId: CustodyReservationId,
    partitionId: CustodyPartitionId,
    processBatchId: ProcessBatchId,
    workOrderId: WorkOrderId,
    lotId: LotId,
    originalLotId: OriginalLotId,
    itemCount: Long,
    amountMinor: Long,
    reservedAtMillis: Long,
    leaseExpiresAtMillis: Long
) extends CustodySlotRecord {
  override def slotStateName: String = CustodySlotStateNames.Reserved
  override def dwellAlertLevel: DwellAlertLevel = DwellAlertLevel.None
  override def slotHoldsMaterial: Boolean = false
  override def leaseTimerArmed: Boolean = true
  override def dwellTimerArmed: Boolean = false

  override def toSnapshot: CustodySlotSnapshot =
    CustodySlotSnapshot(
      slotId = slotId,
      slotState = slotStateName,
      dwellAlertLevel = dwellAlertLevel,
      partitionId = Some(partitionId),
      reservationId = Some(reservationId),
      entryId = None,
      processBatchId = Some(processBatchId),
      reBatchId = None,
      itemCount = itemCount,
      amountMinor = amountMinor,
      leaseExpiresAtMillis = Some(leaseExpiresAtMillis),
      storedAtMillis = None
    )
}

sealed trait MaterialCustodyEntry extends CustodySlotRecord {
  def baseEntry: OccupiedEntry
  override def slotHoldsMaterial: Boolean = true
  override def leaseTimerArmed: Boolean = false
  override def dwellTimerArmed: Boolean = dwellAlertLevel != DwellAlertLevel.Escalated
  def withDwellAlert(level: DwellAlertLevel, escalatedAtMillis: Long): MaterialCustodyEntry
}

final case class OccupiedEntry(
    slotId: CustodySlotId,
    entryId: CustodyEntryId,
    reservationId: CustodyReservationId,
    partitionId: CustodyPartitionId,
    processBatchId: ProcessBatchId,
    workOrderId: WorkOrderId,
    lotId: LotId,
    originalLotId: OriginalLotId,
    custodyKey: CustodyKey,
    itemCount: Long,
    amountMinor: Long,
    storedAtMillis: Long,
    dwellAlertLevel: DwellAlertLevel,
    dwellEscalatedAtMillis: Option[Long]
) extends MaterialCustodyEntry {
  override def baseEntry: OccupiedEntry = this
  override def slotStateName: String = CustodySlotStateNames.Occupied

  override def withDwellAlert(level: DwellAlertLevel, escalatedAtMillis: Long): OccupiedEntry =
    copy(dwellAlertLevel = level, dwellEscalatedAtMillis = Some(escalatedAtMillis))

  override def toSnapshot: CustodySlotSnapshot =
    CustodySlotSnapshot(
      slotId = slotId,
      slotState = slotStateName,
      dwellAlertLevel = dwellAlertLevel,
      partitionId = Some(partitionId),
      reservationId = Some(reservationId),
      entryId = Some(entryId),
      processBatchId = Some(processBatchId),
      reBatchId = None,
      itemCount = itemCount,
      amountMinor = amountMinor,
      leaseExpiresAtMillis = None,
      storedAtMillis = Some(storedAtMillis)
    )
}

final case class LockedForReBatchEntry(
    baseEntry: OccupiedEntry,
    reBatchId: ReBatchId,
    lockedAtMillis: Long
) extends MaterialCustodyEntry {
  override def slotId: CustodySlotId = baseEntry.slotId
  override def partitionId: CustodyPartitionId = baseEntry.partitionId
  override def processBatchId: ProcessBatchId = baseEntry.processBatchId
  override def itemCount: Long = baseEntry.itemCount
  override def amountMinor: Long = baseEntry.amountMinor
  override def dwellAlertLevel: DwellAlertLevel = baseEntry.dwellAlertLevel
  override def slotStateName: String = CustodySlotStateNames.LockedForReBatch

  override def withDwellAlert(level: DwellAlertLevel, escalatedAtMillis: Long): LockedForReBatchEntry =
    copy(baseEntry = baseEntry.withDwellAlert(level, escalatedAtMillis))

  override def toSnapshot: CustodySlotSnapshot =
    baseEntry.toSnapshot.copy(slotState = slotStateName, reBatchId = Some(reBatchId))
}

/** Pure immutable operational ledger deriving all capacity & dual-dimension (`items` + `amountMinor`) totals. */
final case class CustodyPoolLedger(
    reservedBySlot: Map[CustodySlotId, ReservedSlot],
    entriesBySlot: Map[CustodySlotId, MaterialCustodyEntry]
) {
  def occupiedSlots: Long = entriesBySlot.size.toLong
  def reservedSlots: Long = reservedBySlot.size.toLong
  def occupiedItems: Long = entriesBySlot.values.foldLeft(0L)(_ + _.itemCount)
  def reservedItems: Long = reservedBySlot.values.foldLeft(0L)(_ + _.itemCount)
  def occupiedAmountMinor: Long = entriesBySlot.values.foldLeft(0L)(_ + _.amountMinor)
  def reservedAmountMinor: Long = reservedBySlot.values.foldLeft(0L)(_ + _.amountMinor)

  def slotOf(slotId: CustodySlotId): Option[CustodySlotRecord] =
    reservedBySlot.get(slotId).orElse(entriesBySlot.get(slotId))

  def hasReservationId(reservationId: CustodyReservationId): Boolean =
    reservedBySlot.values.exists(_.reservationId == reservationId) ||
      entriesBySlot.values.exists(_.baseEntry.reservationId == reservationId)

  def hasEntryId(entryId: CustodyEntryId): Boolean =
    entriesBySlot.values.exists(_.baseEntry.entryId == entryId)

  def hasReservedBatch(processBatchId: ProcessBatchId): Boolean =
    reservedBySlot.values.exists(_.processBatchId == processBatchId)

  def hasMaterialBatch(processBatchId: ProcessBatchId): Boolean =
    entriesBySlot.values.exists(_.processBatchId == processBatchId)

  def partitionOccupiedSlots(partitionId: CustodyPartitionId): Long =
    entriesBySlot.values.count(_.partitionId == partitionId).toLong

  def partitionReservedSlots(partitionId: CustodyPartitionId): Long =
    reservedBySlot.values.count(_.partitionId == partitionId).toLong

  def partitionOccupiedItems(partitionId: CustodyPartitionId): Long =
    entriesBySlot.values.filter(_.partitionId == partitionId).foldLeft(0L)(_ + _.itemCount)

  def partitionReservedItems(partitionId: CustodyPartitionId): Long =
    reservedBySlot.values.filter(_.partitionId == partitionId).foldLeft(0L)(_ + _.itemCount)

  def partitionOccupiedAmountMinor(partitionId: CustodyPartitionId): Long =
    entriesBySlot.values.filter(_.partitionId == partitionId).foldLeft(0L)(_ + _.amountMinor)

  def partitionReservedAmountMinor(partitionId: CustodyPartitionId): Long =
    reservedBySlot.values.filter(_.partitionId == partitionId).foldLeft(0L)(_ + _.amountMinor)

  def partitionSnapshot(partitionId: CustodyPartitionId, cap: CustodyPartitionCap): CustodyPartitionSnapshot =
    CustodyPartitionSnapshot(
      partitionId = partitionId,
      maxBatchSlots = cap.maxBatchSlots,
      maxTotalItems = cap.maxTotalItems,
      occupiedSlots = partitionOccupiedSlots(partitionId),
      reservedSlots = partitionReservedSlots(partitionId),
      occupiedItems = partitionOccupiedItems(partitionId),
      reservedItems = partitionReservedItems(partitionId),
      occupiedAmountMinor = partitionOccupiedAmountMinor(partitionId),
      reservedAmountMinor = partitionReservedAmountMinor(partitionId)
    )

  def allSlotSnapshots: Map[CustodySlotId, CustodySlotSnapshot] =
    reservedBySlot.map { case (k, v) => k -> v.toSnapshot } ++
      entriesBySlot.map { case (k, v) => k -> v.toSnapshot }
}

object CustodyPoolLedger {
  val Empty: CustodyPoolLedger = CustodyPoolLedger(Map.empty, Map.empty)

  private[custody] def isCapacityFull(
      occupiedSlots: Long,
      reservedSlots: Long,
      maxBatchSlots: Long,
      occupiedItems: Long,
      reservedItems: Long,
      maxTotalItems: Long
  ): Boolean =
    maxBatchSlots > 0L &&
      (reservedSlots >= maxBatchSlots ||
        occupiedSlots >= maxBatchSlots - reservedSlots ||
        reservedItems >= maxTotalItems ||
        occupiedItems >= maxTotalItems - reservedItems)
}

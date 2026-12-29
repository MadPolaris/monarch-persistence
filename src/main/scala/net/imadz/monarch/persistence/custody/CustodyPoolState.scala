package net.imadz.monarch.persistence.custody

import net.imadz.monarch.domain._

/** Immutable operator audit metadata persisted on `CustodyPool` lifecycle transitions. */
final case class CustodyPoolAudit(operatorId: String, reason: String, updatedAtMillis: Long)

/** Immutable global and per-partition dual-cap configuration captured atomically on `CustodyPoolInitialized`. */
final case class CustodyPoolConfig(
    poolId: CustodyPoolId,
    zoneKind: CustodyZoneKind,
    boundAreaId: Option[AreaId],
    maxBatchSlots: Long,
    maxTotalItems: Long,
    partitionCaps: Map[CustodyPartitionId, CustodyPartitionCap]
)

/** Sealed journal event hierarchy for `CustodyPool` (strictly 1:1 with P0 §2 rows 66-79: 14 events). */
sealed trait CustodyPoolEvent
sealed trait CustodyPoolLifecycleEvent extends CustodyPoolEvent
sealed trait CustodyPoolReservationEvent extends CustodyPoolEvent
sealed trait CustodyPoolMaterialEvent extends CustodyPoolEvent

object CustodyPoolEvent {

  final case class CustodyPoolInitialized(
      poolId: CustodyPoolId,
      zoneKind: CustodyZoneKind,
      boundAreaId: Option[AreaId],
      maxBatchSlots: Long,
      maxTotalItems: Long,
      partitionCaps: Map[CustodyPartitionId, CustodyPartitionCap],
      operatorId: String,
      reason: String,
      atMillis: Long
  ) extends CustodyPoolLifecycleEvent

  final case class CustodySlotReserved(
      poolId: CustodyPoolId,
      reservation: ReservedSlot
  ) extends CustodyPoolReservationEvent

  final case class CustodyReservationRenewed(
      poolId: CustodyPoolId,
      slotId: CustodySlotId,
      reservationId: CustodyReservationId,
      processBatchId: ProcessBatchId,
      newLeaseExpiresAtMillis: Long,
      atMillis: Long
  ) extends CustodyPoolReservationEvent

  final case class CustodyReservationCancelled(
      poolId: CustodyPoolId,
      slotId: CustodySlotId,
      reservationId: CustodyReservationId,
      partitionId: CustodyPartitionId,
      processBatchId: ProcessBatchId,
      releasedItemCount: Long,
      releasedAmountMinor: Long,
      reason: String,
      atMillis: Long
  ) extends CustodyPoolReservationEvent

  final case class CustodyReservationExpired(
      poolId: CustodyPoolId,
      slotId: CustodySlotId,
      reservationId: CustodyReservationId,
      partitionId: CustodyPartitionId,
      processBatchId: ProcessBatchId,
      releasedItemCount: Long,
      releasedAmountMinor: Long,
      atMillis: Long
  ) extends CustodyPoolReservationEvent

  final case class CustodyEntryDeposited(
      poolId: CustodyPoolId,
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
      storedAtMillis: Long
  ) extends CustodyPoolMaterialEvent {
    def toOccupiedEntry: OccupiedEntry =
      OccupiedEntry(
        slotId = slotId,
        entryId = entryId,
        reservationId = reservationId,
        partitionId = partitionId,
        processBatchId = processBatchId,
        workOrderId = workOrderId,
        lotId = lotId,
        originalLotId = originalLotId,
        custodyKey = custodyKey,
        itemCount = itemCount,
        amountMinor = amountMinor,
        storedAtMillis = storedAtMillis,
        dwellAlertLevel = DwellAlertLevel.None,
        dwellEscalatedAtMillis = None
      )
  }

  final case class CustodyEntryWithdrawn(
      poolId: CustodyPoolId,
      slotId: CustodySlotId,
      entryId: CustodyEntryId,
      partitionId: CustodyPartitionId,
      processBatchId: ProcessBatchId,
      withdrawnItemCount: Long,
      withdrawnAmountMinor: Long,
      atMillis: Long
  ) extends CustodyPoolMaterialEvent

  final case class CustodyEntryLockedForReBatch(
      poolId: CustodyPoolId,
      slotId: CustodySlotId,
      entryId: CustodyEntryId,
      reBatchId: ReBatchId,
      workOrderId: WorkOrderId,
      atMillis: Long
  ) extends CustodyPoolMaterialEvent

  final case class CustodyReBatchLockReleased(
      poolId: CustodyPoolId,
      slotId: CustodySlotId,
      entryId: CustodyEntryId,
      reBatchId: ReBatchId,
      reason: String,
      atMillis: Long
  ) extends CustodyPoolMaterialEvent

  final case class CustodyLockedEntryConsumed(
      poolId: CustodyPoolId,
      slotId: CustodySlotId,
      entryId: CustodyEntryId,
      partitionId: CustodyPartitionId,
      reBatchId: ReBatchId,
      processBatchId: ProcessBatchId,
      consumedItemCount: Long,
      consumedAmountMinor: Long,
      atMillis: Long
  ) extends CustodyPoolMaterialEvent

  final case class CustodyDwellAlertEscalated(
      poolId: CustodyPoolId,
      slotId: CustodySlotId,
      entryId: CustodyEntryId,
      newLevel: DwellAlertLevel,
      atMillis: Long
  ) extends CustodyPoolMaterialEvent

  final case class CustodyPoolDrainStarted(
      poolId: CustodyPoolId,
      operatorId: String,
      reason: String,
      atMillis: Long
  ) extends CustodyPoolLifecycleEvent

  final case class CustodyPoolResumed(
      poolId: CustodyPoolId,
      operatorId: String,
      reason: String,
      atMillis: Long
  ) extends CustodyPoolLifecycleEvent

  final case class CustodyPoolClosed(
      poolId: CustodyPoolId,
      operatorId: String,
      reason: String,
      atMillis: Long
  ) extends CustodyPoolLifecycleEvent
}

/** Statechart-driven hierarchical sum type for `CustodyPool` (`monarch_statecharts.json` Region 1 `PoolLifecycle`).
  * Every Statechart `derivedFields` entry is implemented strictly as a pure computed `def`.
  */
sealed trait CustodyPoolState {
  def poolId: CustodyPoolId
  def poolPhaseName: String
  def occupiedSlots: Long
  def reservedSlots: Long
  def occupiedItems: Long
  def reservedItems: Long
  def occupiedAmountMinor: Long
  def reservedAmountMinor: Long

  final def poolEmpty: Boolean = occupiedSlots == 0L && reservedSlots == 0L
  final def hasActiveReservations: Boolean = reservedSlots > 0L
  final def hasOccupiedEntries: Boolean = occupiedSlots > 0L

  def globalFull: Boolean
  def partitionFull(partitionId: CustodyPartitionId): Boolean
  def slotHoldsMaterial(slotId: CustodySlotId): Boolean
  def leaseTimerArmed(slotId: CustodySlotId): Boolean
  def dwellTimerArmed(slotId: CustodySlotId): Boolean
  def canWithdrawForDelivery(slotId: CustodySlotId): Boolean

  def applyEvent(event: CustodyPoolEvent): CustodyPoolState
  def toView(lastComparisonOutcome: Option[DispatchComparisonOutcome]): CustodyPoolView
}

object CustodyPoolState {
  import CustodyPoolEvent._

  def empty(poolId: CustodyPoolId): CustodyPoolState = Uninitialized(poolId)

  sealed trait VacantLifecycleState extends CustodyPoolState {
    override def occupiedSlots: Long = 0L
    override def reservedSlots: Long = 0L
    override def occupiedItems: Long = 0L
    override def reservedItems: Long = 0L
    override def occupiedAmountMinor: Long = 0L
    override def reservedAmountMinor: Long = 0L
    override def globalFull: Boolean = false
    override def partitionFull(partitionId: CustodyPartitionId): Boolean = false
    override def slotHoldsMaterial(slotId: CustodySlotId): Boolean = false
    override def leaseTimerArmed(slotId: CustodySlotId): Boolean = false
    override def dwellTimerArmed(slotId: CustodySlotId): Boolean = false
    override def canWithdrawForDelivery(slotId: CustodySlotId): Boolean = false
  }

  final case class Uninitialized(poolId: CustodyPoolId) extends VacantLifecycleState {
    override def poolPhaseName: String = CustodyPoolPhaseNames.Uninitialized

    override def applyEvent(event: CustodyPoolEvent): CustodyPoolState = event match {
      case ev: CustodyPoolInitialized =>
        Active(
          config = CustodyPoolConfig(
            poolId = ev.poolId,
            zoneKind = ev.zoneKind,
            boundAreaId = ev.boundAreaId,
            maxBatchSlots = ev.maxBatchSlots,
            maxTotalItems = ev.maxTotalItems,
            partitionCaps = ev.partitionCaps
          ),
          ledger = CustodyPoolLedger.Empty,
          audit = CustodyPoolAudit(ev.operatorId, ev.reason, ev.atMillis)
        )
      case _: CustodyPoolLifecycleEvent => this
      case _: CustodyPoolReservationEvent => this
      case _: CustodyPoolMaterialEvent => this
    }

    override def toView(lastComparisonOutcome: Option[DispatchComparisonOutcome]): CustodyPoolView =
      CustodyPoolView(
        poolId = poolId,
        poolPhase = poolPhaseName,
        zoneKind = None,
        boundAreaId = None,
        maxBatchSlots = 0L,
        maxTotalItems = 0L,
        occupiedSlots = 0L,
        reservedSlots = 0L,
        occupiedItems = 0L,
        reservedItems = 0L,
        occupiedAmountMinor = 0L,
        reservedAmountMinor = 0L,
        partitions = Map.empty,
        slots = Map.empty,
        lastComparisonOutcome = lastComparisonOutcome,
        audit = None
      )
  }

  sealed trait Operational extends CustodyPoolState {
    def config: CustodyPoolConfig
    def ledger: CustodyPoolLedger
    def audit: CustodyPoolAudit

    override def poolId: CustodyPoolId = config.poolId
    override def occupiedSlots: Long = ledger.occupiedSlots
    override def reservedSlots: Long = ledger.reservedSlots
    override def occupiedItems: Long = ledger.occupiedItems
    override def reservedItems: Long = ledger.reservedItems
    override def occupiedAmountMinor: Long = ledger.occupiedAmountMinor
    override def reservedAmountMinor: Long = ledger.reservedAmountMinor

    override def globalFull: Boolean =
      CustodyPoolLedger.isCapacityFull(
        occupiedSlots = occupiedSlots,
        reservedSlots = reservedSlots,
        maxBatchSlots = config.maxBatchSlots,
        occupiedItems = occupiedItems,
        reservedItems = reservedItems,
        maxTotalItems = config.maxTotalItems
      )

    override def partitionFull(partitionId: CustodyPartitionId): Boolean =
      config.partitionCaps.get(partitionId) match {
        case None => false
        case Some(cap) =>
          CustodyPoolLedger.isCapacityFull(
            occupiedSlots = ledger.partitionOccupiedSlots(partitionId),
            reservedSlots = ledger.partitionReservedSlots(partitionId),
            maxBatchSlots = cap.maxBatchSlots,
            occupiedItems = ledger.partitionOccupiedItems(partitionId),
            reservedItems = ledger.partitionReservedItems(partitionId),
            maxTotalItems = cap.maxTotalItems
          )
      }

    override def slotHoldsMaterial(slotId: CustodySlotId): Boolean =
      ledger.entriesBySlot.contains(slotId)

    override def leaseTimerArmed(slotId: CustodySlotId): Boolean =
      ledger.reservedBySlot.contains(slotId)

    override def dwellTimerArmed(slotId: CustodySlotId): Boolean =
      ledger.entriesBySlot.get(slotId) match {
        case Some(entry) => entry.dwellTimerArmed
        case None => false
      }

    override def canWithdrawForDelivery(slotId: CustodySlotId): Boolean =
      ledger.entriesBySlot.get(slotId) match {
        case Some(_: OccupiedEntry) => true
        case Some(_: LockedForReBatchEntry) | None => false
      }

    protected def withLedger(nextLedger: CustodyPoolLedger): Operational

    override def applyEvent(event: CustodyPoolEvent): CustodyPoolState = event match {
      case e: CustodyPoolLifecycleEvent => applyLifecycleEvent(e)
      case e: CustodyPoolReservationEvent => withLedger(applyReservationEvent(e))
      case e: CustodyPoolMaterialEvent => withLedger(applyMaterialEvent(e))
    }

    private def applyLifecycleEvent(ev: CustodyPoolLifecycleEvent): CustodyPoolState = ev match {
      case _: CustodyPoolInitialized => this
      case e: CustodyPoolDrainStarted =>
        Draining(config, ledger, CustodyPoolAudit(e.operatorId, e.reason, e.atMillis))
      case e: CustodyPoolResumed =>
        Active(config, ledger, CustodyPoolAudit(e.operatorId, e.reason, e.atMillis))
      case e: CustodyPoolClosed =>
        Closed(config, CustodyPoolAudit(e.operatorId, e.reason, e.atMillis))
    }

    private def applyReservationEvent(ev: CustodyPoolReservationEvent): CustodyPoolLedger = ev match {
      case e: CustodySlotReserved =>
        ledger.copy(reservedBySlot = ledger.reservedBySlot.updated(e.reservation.slotId, e.reservation))
      case e: CustodyReservationRenewed =>
        ledger.reservedBySlot.get(e.slotId) match {
          case Some(res) =>
            val updated = res.copy(leaseExpiresAtMillis = e.newLeaseExpiresAtMillis)
            ledger.copy(reservedBySlot = ledger.reservedBySlot.updated(e.slotId, updated))
          case None => ledger
        }
      case e: CustodyReservationCancelled =>
        ledger.copy(reservedBySlot = ledger.reservedBySlot.removed(e.slotId))
      case e: CustodyReservationExpired =>
        ledger.copy(reservedBySlot = ledger.reservedBySlot.removed(e.slotId))
    }

    private def applyMaterialEvent(ev: CustodyPoolMaterialEvent): CustodyPoolLedger = ev match {
      case e: CustodyEntryDeposited =>
        ledger.copy(
          reservedBySlot = ledger.reservedBySlot.removed(e.slotId),
          entriesBySlot = ledger.entriesBySlot.updated(e.slotId, e.toOccupiedEntry)
        )
      case e: CustodyEntryWithdrawn =>
        ledger.copy(entriesBySlot = ledger.entriesBySlot.removed(e.slotId))
      case e: CustodyEntryLockedForReBatch =>
        applyEntryLocked(e)
      case e: CustodyReBatchLockReleased =>
        applyLockReleased(e)
      case e: CustodyLockedEntryConsumed =>
        ledger.copy(entriesBySlot = ledger.entriesBySlot.removed(e.slotId))
      case e: CustodyDwellAlertEscalated =>
        applyDwellEscalated(e)
    }

    private def applyEntryLocked(e: CustodyEntryLockedForReBatch): CustodyPoolLedger =
      ledger.entriesBySlot.get(e.slotId) match {
        case Some(occ: OccupiedEntry) =>
          val locked = LockedForReBatchEntry(occ, e.reBatchId, e.atMillis)
          ledger.copy(entriesBySlot = ledger.entriesBySlot.updated(e.slotId, locked))
        case Some(_: LockedForReBatchEntry) | None => ledger
      }

    private def applyLockReleased(e: CustodyReBatchLockReleased): CustodyPoolLedger =
      ledger.entriesBySlot.get(e.slotId) match {
        case Some(locked: LockedForReBatchEntry) =>
          ledger.copy(entriesBySlot = ledger.entriesBySlot.updated(e.slotId, locked.baseEntry))
        case Some(_: OccupiedEntry) | None => ledger
      }

    private def applyDwellEscalated(e: CustodyDwellAlertEscalated): CustodyPoolLedger =
      ledger.entriesBySlot.get(e.slotId) match {
        case Some(mat) =>
          ledger.copy(entriesBySlot =
            ledger.entriesBySlot.updated(e.slotId, mat.withDwellAlert(e.newLevel, e.atMillis))
          )
        case None => ledger
      }

    override def toView(lastComparisonOutcome: Option[DispatchComparisonOutcome]): CustodyPoolView =
      CustodyPoolView(
        poolId = config.poolId,
        poolPhase = poolPhaseName,
        zoneKind = Some(config.zoneKind),
        boundAreaId = config.boundAreaId,
        maxBatchSlots = config.maxBatchSlots,
        maxTotalItems = config.maxTotalItems,
        occupiedSlots = occupiedSlots,
        reservedSlots = reservedSlots,
        occupiedItems = occupiedItems,
        reservedItems = reservedItems,
        occupiedAmountMinor = occupiedAmountMinor,
        reservedAmountMinor = reservedAmountMinor,
        partitions = config.partitionCaps.map { case (pId, cap) => pId -> ledger.partitionSnapshot(pId, cap) },
        slots = ledger.allSlotSnapshots,
        lastComparisonOutcome = lastComparisonOutcome,
        audit = Some(audit)
      )
  }

  final case class Active(
      config: CustodyPoolConfig,
      ledger: CustodyPoolLedger,
      audit: CustodyPoolAudit
  ) extends Operational {
    override def poolPhaseName: String = CustodyPoolPhaseNames.Active
    override protected def withLedger(nextLedger: CustodyPoolLedger): Operational = copy(ledger = nextLedger)
  }

  final case class Draining(
      config: CustodyPoolConfig,
      ledger: CustodyPoolLedger,
      audit: CustodyPoolAudit
  ) extends Operational {
    override def poolPhaseName: String = CustodyPoolPhaseNames.Draining
    override protected def withLedger(nextLedger: CustodyPoolLedger): Operational = copy(ledger = nextLedger)
  }

  final case class Closed(
      config: CustodyPoolConfig,
      audit: CustodyPoolAudit
  ) extends VacantLifecycleState {
    override def poolId: CustodyPoolId = config.poolId
    override def poolPhaseName: String = CustodyPoolPhaseNames.Closed

    override def applyEvent(event: CustodyPoolEvent): CustodyPoolState = {
      val _ = event
      this
    }

    override def toView(lastComparisonOutcome: Option[DispatchComparisonOutcome]): CustodyPoolView =
      CustodyPoolView(
        poolId = config.poolId,
        poolPhase = poolPhaseName,
        zoneKind = Some(config.zoneKind),
        boundAreaId = config.boundAreaId,
        maxBatchSlots = config.maxBatchSlots,
        maxTotalItems = config.maxTotalItems,
        occupiedSlots = 0L,
        reservedSlots = 0L,
        occupiedItems = 0L,
        reservedItems = 0L,
        occupiedAmountMinor = 0L,
        reservedAmountMinor = 0L,
        partitions = config.partitionCaps.map { case (pId, cap) =>
          pId -> CustodyPoolLedger.Empty.partitionSnapshot(pId, cap)
        },
        slots = Map.empty,
        lastComparisonOutcome = lastComparisonOutcome,
        audit = Some(audit)
      )
  }
}

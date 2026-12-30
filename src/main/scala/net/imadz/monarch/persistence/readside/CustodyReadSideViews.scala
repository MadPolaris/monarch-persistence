package net.imadz.monarch.persistence.readside

import net.imadz.monarch.domain._
import net.imadz.monarch.persistence.custody.{
  ConveyanceUnitId,
  CustodyEntryId,
  CustodyLocationRef,
  CustodyPartitionId,
  CustodyPoolId,
  CustodyReservationId,
  CustodySlotId,
  CustodySlotStateNames,
  DeliveryTransferStageNames,
  ReBatchId,
  TransferId
}

/** Logical partition dual-cap & dual-dimension (`items` + `amountMinor`) row inside read-side `CustodyPoolView`. */
final case class CustodyPartitionRow(
    partitionId: CustodyPartitionId,
    maxBatchSlots: Long,
    maxTotalItems: Long,
    occupiedSlots: Long,
    reservedSlots: Long,
    occupiedItems: Long,
    reservedItems: Long,
    occupiedAmountMinor: Long,
    reservedAmountMinor: Long
)

/** Per-slot entry row inside read-side `CustodyPoolView` (P0 §4.5). */
final case class CustodyEntryRow(
    slotId: CustodySlotId,
    partitionId: CustodyPartitionId,
    processBatchId: ProcessBatchId,
    workOrderId: WorkOrderId,
    lotId: LotId,
    originalLotId: OriginalLotId,
    entryId: Option[CustodyEntryId],
    reservationId: CustodyReservationId,
    itemCount: Long,
    amountMinor: Long,
    slotState: String,
    dwellAlertLevel: String,
    storedAtMillis: Option[Long],
    reservationExpiresAtMillis: Option[Long],
    reBatchId: Option[ReBatchId] = None,
    dispositionTag: Option[String] = None,
    targetNextNode: Option[NodeId] = None
) {
  def holdsMaterial: Boolean =
    slotState == CustodySlotStateNames.Occupied || slotState == CustodySlotStateNames.LockedForReBatch
}

/** Read table 8 (`CustodyPoolView`, P0 §4.5 — independent from `EquipmentAreaView`, zero equipment masquerading). */
final case class CustodyPoolView(
    poolId: CustodyPoolId,
    zoneKind: String,
    boundAreaId: Option[AreaId],
    poolPhase: String,
    maxBatchSlots: Long,
    maxTotalItems: Long,
    occupiedSlots: Long,
    reservedSlots: Long,
    occupiedItems: Long,
    reservedItems: Long,
    occupiedAmountMinor: Long,
    reservedAmountMinor: Long,
    partitions: Vector[CustodyPartitionRow],
    entries: Vector[CustodyEntryRow],
    updatedAtMillis: Long,
    lastGlobalSeq: Long,
    auditOperatorId: Option[String] = None,
    auditReason: Option[String] = None
)

/** Read table 9a (`DeliveryTransferView`, P0 §4.5 — first-class L1 in-transit custody holder). */
final case class DeliveryTransferView(
    transferId: TransferId,
    processBatchId: ProcessBatchId,
    workOrderId: WorkOrderId,
    lotId: LotId,
    itemCount: Long,
    amountMinor: Long,
    custodyStage: String,
    destBinding: String,
    verificationStatus: String,
    sourceLocation: CustodyLocationRef,
    destLocation: CustodyLocationRef,
    reservationId: Option[CustodyReservationId],
    leaseExpiresAtMillis: Option[Long],
    attemptEpoch: Long,
    divertCount: Long,
    conveyanceUnitId: Option[ConveyanceUnitId],
    faultReason: Option[String],
    resolution: Option[String],
    updatedAtMillis: Long,
    lastGlobalSeq: Long
) {
  def isTerminal: Boolean =
    custodyStage == DeliveryTransferStageNames.Delivered ||
      custodyStage == DeliveryTransferStageNames.AbortedAtSource
}

/** Read table 9b (`CustodyReBatchView`, P0 §4.5 — explicit lineage-preserving re-batching Saga). */
final case class CustodyReBatchView(
    reBatchId: ReBatchId,
    workOrderId: WorkOrderId,
    lotId: LotId,
    reBatchPhase: String,
    verificationStatus: String,
    sourceProcessBatchIds: Vector[ProcessBatchId],
    targetProcessBatchIds: Vector[ProcessBatchId],
    sourceItemsTotal: Long,
    targetItemsTotal: Long,
    sourceAmountMinorTotal: Long,
    targetAmountMinorTotal: Long,
    lineageReceiptId: Option[String],
    faultReason: Option[String],
    resolution: Option[String],
    updatedAtMillis: Long,
    lastGlobalSeq: Long
)

/** Aggregated I-11 spatial conservation telemetry exposed on `/monitor/snapshot` and `/monitor/custody`. */
final case class SpatialConservationSummary(
    equipmentQueuedItems: Long,
    equipmentActiveItems: Long,
    custodyPoolItems: Long,
    inTransitItems: Long,
    equipmentQueuedAmountMinor: Long,
    equipmentActiveAmountMinor: Long,
    custodyPoolAmountMinor: Long,
    inTransitAmountMinor: Long,
    i11Status: String
) {
  def totalSpatialItemsOpt: Option[Long] =
    SpatialConservationHelper.safeSum4(
      equipmentQueuedItems,
      equipmentActiveItems,
      custodyPoolItems,
      inTransitItems
    )

  def totalSpatialAmountMinorOpt: Option[Long] =
    SpatialConservationHelper.safeSum4(
      equipmentQueuedAmountMinor,
      equipmentActiveAmountMinor,
      custodyPoolAmountMinor,
      inTransitAmountMinor
    )
}

object SpatialConservationSummary {
  val Empty: SpatialConservationSummary = SpatialConservationSummary(
    equipmentQueuedItems = 0L,
    equipmentActiveItems = 0L,
    custodyPoolItems = 0L,
    inTransitItems = 0L,
    equipmentQueuedAmountMinor = 0L,
    equipmentActiveAmountMinor = 0L,
    custodyPoolAmountMinor = 0L,
    inTransitAmountMinor = 0L,
    i11Status = ReadSideApiConstants.InvariantStatusPass
  )
}

/** Typed GET response for `/monitor/custody` (paginated global collection). */
final case class CustodyPoolsQueryResponse(
    snapshotSeq: Long,
    projectionPhase: String,
    dataSourceMode: String,
    boundAreaFilter: Option[AreaId],
    custodyPools: Vector[CustodyPoolView],
    spatialSummary: SpatialConservationSummary,
    limit: Int,
    offset: Int
)

/** Typed GET response for `/monitor/transfers` (paginated global collection). */
final case class DeliveryTransfersQueryResponse(
    snapshotSeq: Long,
    projectionPhase: String,
    dataSourceMode: String,
    workOrderFilter: Option[WorkOrderId],
    stageFilter: Option[String],
    transfers: Vector[DeliveryTransferView],
    reBatches: Vector[CustodyReBatchView],
    limit: Int,
    offset: Int
)

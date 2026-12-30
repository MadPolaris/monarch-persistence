package net.imadz.monarch.persistence.readside

import net.imadz.monarch.domain._
import net.imadz.monarch.persistence.custody.{CustodyPoolId, ReBatchId, TransferId}

/** Honest single-slot read-serving & rebuild status snapshot (`R-20` / `R-23`, Barry 2026-12-27 single-slot decision).
  */
final case class ReadSideServingStatus(
    lifecycle: ProjectionLifecycle,
    lastGlobalSeq: Long
)

/** Pluggable Read-Side Store SPI (single-slot `JdbcReadSideStore` over PostgreSQL / H2 PostgreSQL-mode via HikariCP,
  * transactional with `akka-projection-jdbc` `exactlyOnce`, `R-23`). Production event ingestion runs exclusively
  * through `MonarchJdbcProjection.exactlyOnce` (single production path).
  */
trait ReadSideStoreSpi extends AutoCloseable {
  def dialect: JdbcSqlDialect

  def servingStatus(): Either[RejectCode, ReadSideServingStatus]

  def loadState(): Either[RejectCode, ReadSideProjectionState]

  def loadStateWithoutTimeline(): Either[RejectCode, ReadSideProjectionState]

  def saveState(state: ReadSideProjectionState): Either[RejectCode, Unit]

  def getWorkOrder(workOrderId: WorkOrderId): Either[RejectCode, Option[WorkOrderView]]

  def listWorkOrders(limit: Int, offset: Int): Either[RejectCode, Vector[WorkOrderView]]

  def getLot(originalLotId: OriginalLotId): Either[RejectCode, Option[LotView]]

  def listLotsByWorkOrder(workOrderId: WorkOrderId, limit: Int, offset: Int): Either[RejectCode, Vector[LotView]]

  def getControlPlane(): Either[RejectCode, ControlPlaneView]

  def getEquipmentArea(areaId: AreaId): Either[RejectCode, Option[EquipmentAreaView]]

  def listEquipmentAreas(): Either[RejectCode, Vector[EquipmentAreaView]]

  def queryTimelineByCorrelation(
      correlationId: String,
      fromSeq: Long,
      limit: Int
  ): Either[RejectCode, Vector[TimelineView]]

  def queryTimelineByAggregate(aggregateId: String, fromSeq: Long, limit: Int): Either[RejectCode, Vector[TimelineView]]

  def pruneTimelineOlderThan(cutoffMillis: Long): Either[RejectCode, Int]

  def listViolations(limit: Int, offset: Int): Either[RejectCode, Vector[InvariantViolationView]]

  def listBranchesByLot(
      originalLotId: OriginalLotId,
      limit: Int,
      offset: Int
  ): Either[RejectCode, (Vector[SplitMergeEdge], Vector[BranchView])]

  def getCustodyPool(poolId: CustodyPoolId): Either[RejectCode, Option[CustodyPoolView]]

  def listCustodyPools(
      boundAreaId: Option[AreaId],
      limit: Int,
      offset: Int
  ): Either[RejectCode, Vector[CustodyPoolView]]

  def getDeliveryTransfer(transferId: TransferId): Either[RejectCode, Option[DeliveryTransferView]]

  def listDeliveryTransfers(
      workOrderId: Option[WorkOrderId],
      stageFilter: Option[String],
      limit: Int,
      offset: Int
  ): Either[RejectCode, Vector[DeliveryTransferView]]

  def getCustodyReBatch(reBatchId: ReBatchId): Either[RejectCode, Option[CustodyReBatchView]]

  def listCustodyReBatches(
      workOrderId: Option[WorkOrderId],
      limit: Int,
      offset: Int
  ): Either[RejectCode, Vector[CustodyReBatchView]]

  def beginRebuild(operatorId: String, reason: String): Either[RejectCode, ReadSideProjectionState]

  def verifyRebuildState(): Either[RejectCode, Boolean]

  def completeRebuild(replayVerified: Boolean): Either[RejectCode, ReadSideProjectionState]
}

package net.imadz.monarch.persistence.readside

import net.imadz.monarch.domain._

/** Honest read-serving & rebuild status snapshot (`R-20` / `R-23`). Explicitly identifies which slot live readers are
  * currently reading (`servingSlot`) and, during `Rebuilding`, which shadow slot is being rebuilt
  * (`rebuildTargetSlot`).
  */
final case class ReadSideServingStatus(
    servingSlot: BlueGreenSlot,
    lifecycle: ProjectionLifecycle,
    lastGlobalSeq: Long,
    rebuildTargetSlot: Option[BlueGreenSlot]
)

/** Pluggable Read-Side Store SPI (default `JdbcReadSideStore` over PostgreSQL / H2 PostgreSQL-mode via HikariCP,
  * transactional with `akka-projection-jdbc` `exactlyOnce`, `R-23`). Production event ingestion runs exclusively
  * through `MonarchJdbcProjection.exactlyOnce` (single production path).
  */
trait ReadSideStoreSpi extends AutoCloseable {
  def activeSlot(): Either[RejectCode, BlueGreenSlot]

  def dialect: JdbcSqlDialect

  def servingStatus(): Either[RejectCode, ReadSideServingStatus]

  def loadState(): Either[RejectCode, ReadSideProjectionState]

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

  def prepareShadowSlot(): Either[RejectCode, BlueGreenSlot]

  def writeShadowState(state: ReadSideProjectionState): Either[RejectCode, Unit]

  def verifyShadowSlot(): Either[RejectCode, Boolean]

  def commitBlueGreenSwap(): Either[RejectCode, BlueGreenSlot]

  def discardShadowSlot(): Either[RejectCode, Unit]
}

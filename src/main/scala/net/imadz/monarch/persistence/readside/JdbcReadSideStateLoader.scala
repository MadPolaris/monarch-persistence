package net.imadz.monarch.persistence.readside

import net.imadz.monarch.domain._
import net.imadz.monarch.persistence.readside.JdbcReadSideSchema._
import net.imadz.monarch.persistence.readside.ReadSideJsonCodecs._

import java.sql.Connection

/** Single-slot JDBC read-model state loader & invariant verifier extracted from `JdbcReadSideStore` (`R-21` Rule 15,
  * Barry 2026-12-27 single-slot decision).
  */
private[readside] object JdbcReadSideStateLoader {

  def loadServingStatus(conn: Connection): Either[RejectCode, ReadSideServingStatus] =
    loadMetaRow(conn).map {
      case Some(meta) => ReadSideServingStatus(meta.lifecycle, meta.lastGlobalSeq)
      case None => ReadSideServingStatus(ProjectionLifecycle.Running, 0L)
    }

  def loadFoldStateForUpdate(conn: Connection): Either[RejectCode, ReadSideProjectionState] =
    loadMetaRowForUpdate(conn).flatMap(metaOpt => loadTablesWithMeta(conn, metaOpt, includeTimeline = false))

  def loadFullState(conn: Connection, includeTimeline: Boolean): Either[RejectCode, ReadSideProjectionState] =
    loadMetaRow(conn).flatMap(metaOpt => loadTablesWithMeta(conn, metaOpt, includeTimeline))

  private def loadTablesWithMeta(
      conn: Connection,
      metaOpt: Option[ReadSideProjectionState],
      includeTimeline: Boolean
  ): Either[RejectCode, ReadSideProjectionState] =
    for {
      wos <- queryJsonList[WorkOrderView](
        conn,
        "SELECT payload_json FROM monarch_rs_work_order_view ORDER BY work_order_id ASC",
        Vector.empty
      )
      lots <- queryJsonList[LotView](
        conn,
        "SELECT payload_json FROM monarch_rs_lot_view ORDER BY original_lot_id ASC",
        Vector.empty
      )
      cpOpt <- queryOptionalJson[ControlPlaneView](
        conn,
        "SELECT payload_json FROM monarch_rs_control_plane_view WHERE singleton_id = ?",
        Vector(SqlParam.Str(ReadSideConstants.ControlPlaneSingletonId))
      )
      areas <- queryJsonList[EquipmentAreaView](
        conn,
        "SELECT payload_json FROM monarch_rs_equipment_area_view ORDER BY area_id ASC",
        Vector.empty
      )
      timeline <-
        if (includeTimeline)
          queryJsonList[TimelineView](
            conn,
            "SELECT payload_json FROM monarch_rs_timeline_view ORDER BY global_seq ASC, entry_idx ASC",
            Vector.empty
          )
        else Right(Vector.empty)
      violations <- queryJsonList[InvariantViolationView](
        conn,
        "SELECT payload_json FROM monarch_rs_invariant_violation_view ORDER BY global_seq ASC, violation_id ASC",
        Vector.empty
      )
      edges <- queryJsonList[SplitMergeEdge](
        conn,
        "SELECT payload_json FROM monarch_rs_split_merge_edge ORDER BY global_seq ASC, edge_id ASC",
        Vector.empty
      )
      branches <- queryJsonList[BranchView](
        conn,
        "SELECT payload_json FROM monarch_rs_branch_view ORDER BY branch_id ASC",
        Vector.empty
      )
      custodyPools <- JdbcCustodyReadSideSchema.loadAllCustodyPools(conn)
      deliveryTransfers <- JdbcCustodyReadSideSchema.loadAllDeliveryTransfers(conn)
      custodyReBatches <- JdbcCustodyReadSideSchema.loadAllCustodyReBatches(conn)
    } yield metaOpt
      .getOrElse(ReadSideProjectionState())
      .copy(
        workOrders = wos.map(w => w.workOrderId -> w).toMap,
        lots = lots.map(l => l.originalLotId -> l).toMap,
        controlPlane = cpOpt.getOrElse(ControlPlaneView.Empty),
        areas = areas.map(a => a.areaId -> a).toMap,
        timeline = timeline,
        violations = violations,
        splitMergeEdges = edges,
        branches = branches.map(b => b.branchId -> b).toMap,
        custodyPools = custodyPools.map(p => p.poolId -> p).toMap,
        deliveryTransfers = deliveryTransfers.map(t => t.transferId -> t).toMap,
        custodyReBatches = custodyReBatches.map(r => r.reBatchId -> r).toMap
      )

  def verifyRebuildStateInConnection(conn: Connection): Either[RejectCode, Boolean] =
    loadFullState(conn, includeTimeline = false).map { loaded =>
      val phaseOk = loaded.lifecycle match {
        case ProjectionLifecycle.Rebuilding(_, _, _) => true
        case ProjectionLifecycle.Running | ProjectionLifecycle.Halted(_) => false
      }
      val invariantsOk = InvariantValidator.findFirstBreach(loaded).isEmpty
      phaseOk && invariantsOk
    }
}

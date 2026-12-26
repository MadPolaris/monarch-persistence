package net.imadz.monarch.persistence.readside

import net.imadz.monarch.domain._
import net.imadz.monarch.persistence.readside.JdbcReadSideSchema._
import net.imadz.monarch.persistence.readside.ReadSideJsonCodecs._

import java.sql.Connection

/** Slot-scoped JDBC read-model loader extracted from `JdbcReadSideStore` to keep every file well below the 600 LOC
  * limit (`R-21` Rule 15).
  */
private[readside] object JdbcReadSideSlotLoader {

  def loadStateForSlot(
      conn: Connection,
      slot: BlueGreenSlot,
      includeTimeline: Boolean
  ): Either[RejectCode, ReadSideProjectionState] = {
    val sp = Vector(SqlParam.Str(slot.name))
    for {
      metaOpt <- loadMetaRow(conn, slot)
      wos <- queryJsonList[WorkOrderView](
        conn,
        "SELECT payload_json FROM monarch_rs_work_order_view WHERE slot_name = ? ORDER BY work_order_id ASC",
        sp
      )
      lots <- queryJsonList[LotView](
        conn,
        "SELECT payload_json FROM monarch_rs_lot_view WHERE slot_name = ? ORDER BY original_lot_id ASC",
        sp
      )
      cpOpt <- queryOptionalJson[ControlPlaneView](
        conn,
        "SELECT payload_json FROM monarch_rs_control_plane_view WHERE slot_name = ? AND singleton_id = ?",
        Vector(SqlParam.Str(slot.name), SqlParam.Str(ReadSideConstants.ControlPlaneSingletonId))
      )
      areas <- queryJsonList[EquipmentAreaView](
        conn,
        "SELECT payload_json FROM monarch_rs_equipment_area_view WHERE slot_name = ? ORDER BY area_id ASC",
        sp
      )
      timeline <-
        if (includeTimeline)
          queryJsonList[TimelineView](
            conn,
            "SELECT payload_json FROM monarch_rs_timeline_view WHERE slot_name = ? ORDER BY global_seq ASC, entry_idx ASC",
            sp
          )
        else Right(Vector.empty)
      violations <- queryJsonList[InvariantViolationView](
        conn,
        "SELECT payload_json FROM monarch_rs_invariant_violation_view WHERE slot_name = ? ORDER BY global_seq ASC, violation_id ASC",
        sp
      )
      edges <- queryJsonList[SplitMergeEdge](
        conn,
        "SELECT payload_json FROM monarch_rs_split_merge_edge WHERE slot_name = ? ORDER BY global_seq ASC, edge_id ASC",
        sp
      )
      branches <- queryJsonList[BranchView](
        conn,
        "SELECT payload_json FROM monarch_rs_branch_view WHERE slot_name = ? ORDER BY branch_id ASC",
        sp
      )
    } yield metaOpt
      .getOrElse(ReadSideProjectionState(activeSlot = slot))
      .copy(
        workOrders = wos.map(w => w.workOrderId -> w).toMap,
        lots = lots.map(l => l.originalLotId -> l).toMap,
        controlPlane = cpOpt.getOrElse(ControlPlaneView.Empty),
        areas = areas.map(a => a.areaId -> a).toMap,
        timeline = timeline,
        violations = violations,
        splitMergeEdges = edges,
        branches = branches.map(b => b.branchId -> b).toMap
      )
  }
}

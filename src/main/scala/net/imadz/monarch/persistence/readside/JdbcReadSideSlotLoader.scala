package net.imadz.monarch.persistence.readside

import net.imadz.monarch.domain._
import net.imadz.monarch.persistence.readside.JdbcReadSideSchema._
import net.imadz.monarch.persistence.readside.ReadSideJsonCodecs._

import java.sql.Connection

/** Slot-scoped JDBC read-model loader & shadow verification extracted from `JdbcReadSideStore` to keep every file well
  * below the 600 LOC limit (`R-21` Rule 15).
  */
private[readside] object JdbcReadSideSlotLoader {

  def loadServingStatus(conn: Connection): Either[RejectCode, ReadSideServingStatus] =
    for {
      slot <- loadActiveSlotReadOnly(conn)
      metaOpt <- loadMetaRow(conn, slot)
    } yield {
      val (lifecycle, lastSeq) = metaOpt match {
        case Some(meta) => (meta.lifecycle, meta.lastGlobalSeq)
        case None => (ProjectionLifecycle.Running, 0L)
      }
      val target = lifecycle match {
        case ProjectionLifecycle.Rebuilding(_, _, _, _) => Some(slot.opposite)
        case ProjectionLifecycle.Running | ProjectionLifecycle.Halted(_) => None
      }
      ReadSideServingStatus(
        servingSlot = slot,
        lifecycle = lifecycle,
        lastGlobalSeq = lastSeq,
        rebuildTargetSlot = target
      )
    }

  def loadFoldStateForSlot(
      conn: Connection,
      slot: BlueGreenSlot
  ): Either[RejectCode, ReadSideProjectionState] =
    loadActiveSlotForUpdate(conn).flatMap { currentActive =>
      if (slot == currentActive) {
        loadStateForSlot(conn, slot, includeTimeline = false)
      } else {
        isActiveSlotRebuilding(conn, currentActive).flatMap {
          case true => loadStateForSlot(conn, slot, includeTimeline = false)
          case false => Left(CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionNotRebuilding))
        }
      }
    }

  def isSlotWritableForHaltAudit(
      conn: Connection,
      slot: BlueGreenSlot
  ): Either[RejectCode, Boolean] =
    loadActiveSlotForUpdate(conn).flatMap { currentActive =>
      if (slot == currentActive) Right(true)
      else isActiveSlotRebuilding(conn, currentActive)
    }

  private def isActiveSlotRebuilding(
      conn: Connection,
      activeSlot: BlueGreenSlot
  ): Either[RejectCode, Boolean] =
    loadMetaRow(conn, activeSlot).map {
      case Some(meta) =>
        meta.lifecycle match {
          case ProjectionLifecycle.Rebuilding(_, _, _, _) => true
          case ProjectionLifecycle.Running | ProjectionLifecycle.Halted(_) => false
        }
      case None => false
    }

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

  def verifyShadowInConnection(
      conn: Connection,
      currentState: ReadSideProjectionState,
      shadow: BlueGreenSlot
  ): Either[RejectCode, Boolean] =
    loadMetaRow(conn, shadow).flatMap {
      case None => Right(false)
      case Some(_) =>
        loadStateForSlot(conn, shadow, includeTimeline = false).map { loaded =>
          val invariantsOk = InvariantValidator.findFirstBreach(loaded).isEmpty
          val phaseOk = loaded.lifecycle == ProjectionLifecycle.Running
          val watermarkOk = loaded.lastGlobalSeq >= requiredShadowWatermark(currentState)
          invariantsOk && phaseOk && watermarkOk
        }
    }

  def requiredShadowWatermark(currentState: ReadSideProjectionState): Long = {
    val maxNonGapViolationSeq = currentState.violations.foldLeft(0L) { (acc, v) =>
      if (v.invariantCode == ReadSideConstants.SequenceGapCode) acc
      else math.max(acc, v.globalSeq)
    }
    val gapRequiredSeq =
      if (currentState.violations.exists(_.invariantCode == ReadSideConstants.SequenceGapCode))
        currentState.lastGlobalSeq + 1L
      else 0L
    math.max(currentState.lastGlobalSeq, math.max(maxNonGapViolationSeq, gapRequiredSeq))
  }
}

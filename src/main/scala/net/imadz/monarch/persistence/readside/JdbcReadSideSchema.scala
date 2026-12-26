package net.imadz.monarch.persistence.readside

import net.imadz.monarch.domain._
import net.imadz.monarch.persistence.readside.ReadSideJsonCodecs._
import play.api.libs.json.Reads

import java.sql.{Connection, PreparedStatement, ResultSet}
import scala.util.{Try, Using}

/** Portable ANSI/PostgreSQL-compatible JDBC DDL and parameterized query/upsert helpers for H2 (`MODE=PostgreSQL`) and
  * PostgreSQL (`R-21` / `R-23`, <= 600 LOC, zero SQL string concatenation).
  */
object JdbcReadSideSchema {
  private val StoreErr: RejectCode = CoreRejectCodes.harmless(ReadSideRejectCodes.StoreFailure)
  private val ActiveSlotPointerKey: String = "active-slot"
  private val TrueInt: Int = 1
  private val FalseInt: Int = 0

  sealed trait SqlParam
  object SqlParam {
    final case class Str(value: String) extends SqlParam
    final case class Lng(value: Long) extends SqlParam
    final case class IntVal(value: Int) extends SqlParam
    final case class Bool(value: Boolean) extends SqlParam
  }

  /** Idempotently creates all `monarch_rs_*` read-side tables and indexes on H2 (`MODE=PostgreSQL`) or PostgreSQL. */
  def createReadSideTablesIfNotExists(conn: Connection): Either[RejectCode, Unit] =
    JdbcReadSideDdl.readSideStatements().flatMap(executeDdlBatch(conn, _))

  /** Idempotently creates `akka-persistence-jdbc` 5.1.0 journal/tag/snapshot tables for the configured dialect. */
  def createAkkaPersistenceJdbcTablesIfNotExists(
      conn: Connection,
      dialect: JdbcSqlDialect
  ): Either[RejectCode, Unit] =
    JdbcReadSideDdl.akkaPersistenceStatements(dialect).flatMap(executeDdlBatch(conn, _))

  /** Idempotently creates `akka-projection-jdbc` 1.2.5 offset & management tables on H2 or PostgreSQL. */
  def createAkkaProjectionJdbcTablesIfNotExists(conn: Connection): Either[RejectCode, Unit] =
    JdbcReadSideDdl.akkaProjectionOffsetStatements().flatMap(executeDdlBatch(conn, _))

  private def executeDdlBatch(conn: Connection, statements: Vector[String]): Either[RejectCode, Unit] =
    statements.foldLeft[Either[RejectCode, Unit]](Right(())) { (acc, ddl) =>
      acc.flatMap(_ => execStatement(conn, ddl))
    }

  private[readside] def loadActiveSlotReadOnly(conn: Connection): Either[RejectCode, BlueGreenSlot] =
    querySingleString(
      conn,
      "SELECT active_slot FROM monarch_rs_active_slot WHERE pointer_id = ?",
      Vector(SqlParam.Str(ActiveSlotPointerKey))
    ).flatMap {
      case Some(raw) => BlueGreenSlot.parse(raw).toRight(StoreErr)
      case None => Left(StoreErr)
    }

  private[readside] def loadActiveSlotForUpdate(conn: Connection): Either[RejectCode, BlueGreenSlot] =
    querySingleString(
      conn,
      "SELECT active_slot FROM monarch_rs_active_slot WHERE pointer_id = ? FOR UPDATE",
      Vector(SqlParam.Str(ActiveSlotPointerKey))
    ).flatMap {
      case Some(raw) => BlueGreenSlot.parse(raw).toRight(StoreErr)
      case None => Left(StoreErr)
    }

  private[readside] def ensureActiveSlotInitialized(conn: Connection): Either[RejectCode, BlueGreenSlot] =
    execUpdate(
      conn,
      "INSERT INTO monarch_rs_active_slot (pointer_id, active_slot) VALUES (?, ?) ON CONFLICT DO NOTHING",
      Vector(SqlParam.Str(ActiveSlotPointerKey), SqlParam.Str(BlueGreenSlot.Blue.name))
    ).flatMap(_ => loadActiveSlotReadOnly(conn))

  private[readside] def compareAndSwapActiveSlotInConnection(
      conn: Connection,
      expectedSlot: BlueGreenSlot,
      nextSlot: BlueGreenSlot
  ): Either[RejectCode, Unit] =
    execUpdate(
      conn,
      "UPDATE monarch_rs_active_slot SET active_slot = ? WHERE pointer_id = ? AND active_slot = ?",
      Vector(SqlParam.Str(nextSlot.name), SqlParam.Str(ActiveSlotPointerKey), SqlParam.Str(expectedSlot.name))
    ).flatMap { updated =>
      if (updated == 1) Right(()) else Left(StoreErr)
    }

  private[readside] def clearSlotTables(conn: Connection, slot: BlueGreenSlot): Either[RejectCode, Unit] =
    clearTablesForSlot(conn, slot, ReadSideTable.All)

  private def clearTablesForSlot(
      conn: Connection,
      slot: BlueGreenSlot,
      tables: Vector[ReadSideTable]
  ): Either[RejectCode, Unit] =
    tables.foldLeft[Either[RejectCode, Unit]](Right(())) { (acc, table) =>
      acc.flatMap(_ => execUpdate(conn, table.deleteBySlotSql, Vector(SqlParam.Str(slot.name))).map(_ => ()))
    }

  private[readside] def persistStateForSlot(
      conn: Connection,
      slot: BlueGreenSlot,
      state: ReadSideProjectionState,
      maxTokenAudits: Int
  ): Either[RejectCode, Unit] =
    for {
      _ <- clearSlotTables(conn, slot)
      _ <- writeNonTimelineTables(conn, slot, state, maxTokenAudits)
      _ <- writeTimeline(conn, slot, state.timeline, startIdx = 0L)
    } yield ()

  /** Updates non-timeline read tables for `slot` and appends ONLY newly folded timeline entries with monotonic
    * `entry_idx`, never deleting or resurrecting rows pruned concurrently by `pruneTimelineOlderThan`.
    */
  private[readside] def persistFoldedEventForSlot(
      conn: Connection,
      slot: BlueGreenSlot,
      state: ReadSideProjectionState,
      appendedTimeline: Vector[TimelineView],
      maxTokenAudits: Int
  ): Either[RejectCode, Unit] =
    for {
      _ <- clearTablesForSlot(conn, slot, ReadSideTable.NonTimeline)
      _ <- writeNonTimelineTables(conn, slot, state, maxTokenAudits)
      _ <-
        if (appendedTimeline.isEmpty) Right(())
        else
          nextTimelineEntryIdx(conn, slot).flatMap(startIdx => writeTimeline(conn, slot, appendedTimeline, startIdx))
    } yield ()

  private def writeNonTimelineTables(
      conn: Connection,
      slot: BlueGreenSlot,
      state: ReadSideProjectionState,
      maxTokenAudits: Int
  ): Either[RejectCode, Unit] = {
    val normalized = state.copy(activeSlot = slot)
    val cappedCp = normalized.controlPlane.copy(
      issuedTokenAudits = normalized.controlPlane.issuedTokenAudits.takeRight(maxTokenAudits)
    )
    for {
      _ <- writeMetaRow(conn, slot, normalized)
      _ <- writeWorkOrders(conn, slot, normalized.workOrders.values.toVector)
      _ <- writeLots(conn, slot, normalized.lots.values.toVector)
      _ <- writeControlPlane(conn, slot, cappedCp)
      _ <- writeAreas(conn, slot, normalized.areas.values.toVector)
      _ <- writeViolations(conn, slot, normalized.violations)
      _ <- writeSplitMergeEdges(conn, slot, normalized.splitMergeEdges)
      _ <- writeBranches(conn, slot, normalized.branches.values.toVector)
    } yield ()
  }

  private def nextTimelineEntryIdx(conn: Connection, slot: BlueGreenSlot): Either[RejectCode, Long] =
    Try {
      Using.resource(
        conn.prepareStatement(
          "SELECT COALESCE(MAX(entry_idx), -1) + 1 FROM monarch_rs_timeline_view WHERE slot_name = ?"
        )
      ) { ps =>
        bindParams(ps, Vector(SqlParam.Str(slot.name)))
        Using.resource(ps.executeQuery()) { rs =>
          if (rs.next()) Right(rs.getLong(1)) else Left(StoreErr)
        }
      }
    }.toEither.left.map(_ => StoreErr).flatMap(identity)

  private[readside] def bindParams(ps: PreparedStatement, params: Vector[SqlParam]): Unit =
    params.zipWithIndex.foreach { case (param, idx) =>
      val position = idx + 1
      param match {
        case SqlParam.Str(v) => ps.setString(position, v)
        case SqlParam.Lng(v) => ps.setLong(position, v)
        case SqlParam.IntVal(v) => ps.setInt(position, v)
        case SqlParam.Bool(v) => ps.setBoolean(position, v)
      }
    }

  private[readside] def execStatement(conn: Connection, sql: String): Either[RejectCode, Unit] =
    Try {
      Using.resource(conn.createStatement()) { st =>
        val _ = st.execute(sql)
      }
    }.toEither.left.map(_ => StoreErr)

  private[readside] def execUpdate(
      conn: Connection,
      sql: String,
      params: Vector[SqlParam]
  ): Either[RejectCode, Int] =
    Try {
      Using.resource(conn.prepareStatement(sql)) { ps =>
        bindParams(ps, params)
        ps.executeUpdate()
      }
    }.toEither.left.map(_ => StoreErr)

  private[readside] def querySingleString(
      conn: Connection,
      sql: String,
      params: Vector[SqlParam]
  ): Either[RejectCode, Option[String]] =
    Try {
      Using.resource(conn.prepareStatement(sql)) { ps =>
        bindParams(ps, params)
        Using.resource(ps.executeQuery()) { rs =>
          if (rs.next()) Option(rs.getString(1)) else None
        }
      }
    }.toEither.left.map(_ => StoreErr)

  private[readside] def queryOptionalJson[A: Reads](
      conn: Connection,
      sql: String,
      params: Vector[SqlParam]
  ): Either[RejectCode, Option[A]] =
    querySingleString(conn, sql, params).flatMap {
      case None => Right(None)
      case Some(raw) => ReadSideJsonCodecs.decode[A](raw).map(Some.apply)
    }

  private[readside] def queryJsonList[A: Reads](
      conn: Connection,
      sql: String,
      params: Vector[SqlParam]
  ): Either[RejectCode, Vector[A]] =
    Try {
      Using.resource(conn.prepareStatement(sql)) { ps =>
        bindParams(ps, params)
        Using.resource(ps.executeQuery()) { rs =>
          collectRows(rs, Vector.empty) { rowRs =>
            Option(rowRs.getString("payload_json")) match {
              case Some(raw) => ReadSideJsonCodecs.decode[A](raw)
              case None => Left(StoreErr)
            }
          }
        }
      }
    }.toEither.left.map(_ => StoreErr).flatMap(identity)

  @annotation.tailrec
  private def collectRows[A](
      rs: ResultSet,
      acc: Vector[A]
  )(decode: ResultSet => Either[RejectCode, A]): Either[RejectCode, Vector[A]] =
    if (!rs.next()) Right(acc)
    else
      decode(rs) match {
        case Left(err) => Left(err)
        case Right(item) => collectRows(rs, acc :+ item)(decode)
      }

  private def writeMetaRow(
      conn: Connection,
      slot: BlueGreenSlot,
      state: ReadSideProjectionState
  ): Either[RejectCode, Unit] = {
    val (opId, reason) = state.lifecycle match {
      case ProjectionLifecycle.Rebuilding(_, _, op, r) => (op, r)
      case _ => ("", "")
    }
    execUpdate(
      conn,
      """INSERT INTO monarch_rs_projection_meta (
        |  slot_name, singleton_id, projection_phase, halt_reason, rebuild_shadow_ready,
        |  rebuild_operator_id, rebuild_reason, active_slot, journal_cursor_caught_up,
        |  last_global_seq, side_branch_count, grouping_load_count,
        |  aggregate_versions_json, invariant_witness_json
        |) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""".stripMargin,
      Vector(
        SqlParam.Str(slot.name),
        SqlParam.Str(ReadSideConstants.ControlPlaneSingletonId),
        SqlParam.Str(state.lifecycle.phaseName),
        SqlParam.Str(state.lifecycle.haltReasonName),
        SqlParam.IntVal(if (state.lifecycle.rebuildShadowReady) TrueInt else FalseInt),
        SqlParam.Str(opId),
        SqlParam.Str(reason),
        SqlParam.Str(slot.name),
        SqlParam.IntVal(if (state.journalCursor.isCaughtUp) TrueInt else FalseInt),
        SqlParam.Lng(state.lastGlobalSeq),
        SqlParam.Lng(state.sideBranchCount),
        SqlParam.Lng(state.groupingLoadCount),
        SqlParam.Str(ReadSideJsonCodecs.encode(state.aggregateVersions)),
        SqlParam.Str(ReadSideJsonCodecs.encode(state.invariantWitness))
      )
    ).map(_ => ())
  }

  private def writeWorkOrders(
      conn: Connection,
      slot: BlueGreenSlot,
      rows: Vector[WorkOrderView]
  ): Either[RejectCode, Unit] =
    rows.foldLeft[Either[RejectCode, Unit]](Right(())) { (acc, wo) =>
      acc.flatMap { _ =>
        execUpdate(
          conn,
          """INSERT INTO monarch_rs_work_order_view (
            |  slot_name, work_order_id, phase, activation_key, updated_at_millis, last_global_seq, payload_json
            |) VALUES (?, ?, ?, ?, ?, ?, ?)""".stripMargin,
          Vector(
            SqlParam.Str(slot.name),
            SqlParam.Str(wo.workOrderId.value),
            SqlParam.Str(wo.phase),
            SqlParam.Str(wo.activationKey),
            SqlParam.Lng(wo.updatedAtMillis),
            SqlParam.Lng(wo.lastGlobalSeq),
            SqlParam.Str(ReadSideJsonCodecs.encode(wo))
          )
        ).map(_ => ())
      }
    }

  private def writeLots(
      conn: Connection,
      slot: BlueGreenSlot,
      rows: Vector[LotView]
  ): Either[RejectCode, Unit] =
    rows.foldLeft[Either[RejectCode, Unit]](Right(())) { (acc, lot) =>
      acc.flatMap { _ =>
        execUpdate(
          conn,
          """INSERT INTO monarch_rs_lot_view (
            |  slot_name, original_lot_id, work_order_id, is_runnable, updated_at_millis, last_global_seq, payload_json
            |) VALUES (?, ?, ?, ?, ?, ?, ?)""".stripMargin,
          Vector(
            SqlParam.Str(slot.name),
            SqlParam.Str(lot.originalLotId.value),
            SqlParam.Str(lot.workOrderId.value),
            SqlParam.IntVal(if (lot.isRunnable) TrueInt else FalseInt),
            SqlParam.Lng(lot.updatedAtMillis),
            SqlParam.Lng(lot.lastGlobalSeq),
            SqlParam.Str(ReadSideJsonCodecs.encode(lot))
          )
        ).map(_ => ())
      }
    }

  private def writeControlPlane(
      conn: Connection,
      slot: BlueGreenSlot,
      cp: ControlPlaneView
  ): Either[RejectCode, Unit] =
    execUpdate(
      conn,
      """INSERT INTO monarch_rs_control_plane_view (
        |  slot_name, singleton_id, updated_at_millis, last_global_seq, payload_json
        |) VALUES (?, ?, ?, ?, ?)""".stripMargin,
      Vector(
        SqlParam.Str(slot.name),
        SqlParam.Str(cp.singletonId),
        SqlParam.Lng(cp.updatedAtMillis),
        SqlParam.Lng(cp.lastGlobalSeq),
        SqlParam.Str(ReadSideJsonCodecs.encode(cp))
      )
    ).map(_ => ())

  private def writeAreas(
      conn: Connection,
      slot: BlueGreenSlot,
      rows: Vector[EquipmentAreaView]
  ): Either[RejectCode, Unit] =
    rows.foldLeft[Either[RejectCode, Unit]](Right(())) { (acc, area) =>
      acc.flatMap { _ =>
        execUpdate(
          conn,
          """INSERT INTO monarch_rs_equipment_area_view (
            |  slot_name, area_id, updated_at_millis, last_global_seq, payload_json
            |) VALUES (?, ?, ?, ?, ?)""".stripMargin,
          Vector(
            SqlParam.Str(slot.name),
            SqlParam.Str(area.areaId.value),
            SqlParam.Lng(area.updatedAtMillis),
            SqlParam.Lng(area.lastGlobalSeq),
            SqlParam.Str(ReadSideJsonCodecs.encode(area))
          )
        ).map(_ => ())
      }
    }

  private def writeTimeline(
      conn: Connection,
      slot: BlueGreenSlot,
      rows: Vector[TimelineView],
      startIdx: Long
  ): Either[RejectCode, Unit] =
    rows.zipWithIndex.foldLeft[Either[RejectCode, Unit]](Right(())) { case (acc, (tl, idx)) =>
      acc.flatMap { _ =>
        execUpdate(
          conn,
          """INSERT INTO monarch_rs_timeline_view (
            |  slot_name, entry_idx, global_seq, occurred_at_millis, correlation_id, lane, aggregate_type, aggregate_id, event_type, payload_json
            |) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""".stripMargin,
          Vector(
            SqlParam.Str(slot.name),
            SqlParam.Lng(startIdx + idx.toLong),
            SqlParam.Lng(tl.globalSeq),
            SqlParam.Lng(tl.occurredAtMillis),
            SqlParam.Str(tl.correlationId),
            SqlParam.Str(tl.lane.name),
            SqlParam.Str(tl.aggregateType),
            SqlParam.Str(tl.aggregateId),
            SqlParam.Str(tl.eventType),
            SqlParam.Str(ReadSideJsonCodecs.encode(tl))
          )
        ).map(_ => ())
      }
    }

  private def writeViolations(
      conn: Connection,
      slot: BlueGreenSlot,
      rows: Vector[InvariantViolationView]
  ): Either[RejectCode, Unit] =
    rows.foldLeft[Either[RejectCode, Unit]](Right(())) { (acc, vio) =>
      acc.flatMap { _ =>
        execUpdate(
          conn,
          """INSERT INTO monarch_rs_invariant_violation_view (
            |  slot_name, violation_id, global_seq, invariant_code, payload_json
            |) VALUES (?, ?, ?, ?, ?)""".stripMargin,
          Vector(
            SqlParam.Str(slot.name),
            SqlParam.Str(vio.violationId),
            SqlParam.Lng(vio.globalSeq),
            SqlParam.Str(vio.invariantCode),
            SqlParam.Str(ReadSideJsonCodecs.encode(vio))
          )
        ).map(_ => ())
      }
    }

  private def writeSplitMergeEdges(
      conn: Connection,
      slot: BlueGreenSlot,
      rows: Vector[SplitMergeEdge]
  ): Either[RejectCode, Unit] =
    rows.foldLeft[Either[RejectCode, Unit]](Right(())) { (acc, edge) =>
      acc.flatMap { _ =>
        execUpdate(
          conn,
          """INSERT INTO monarch_rs_split_merge_edge (
            |  slot_name, edge_id, work_order_id, original_lot_id, global_seq, payload_json
            |) VALUES (?, ?, ?, ?, ?, ?)""".stripMargin,
          Vector(
            SqlParam.Str(slot.name),
            SqlParam.Str(edge.edgeId),
            SqlParam.Str(edge.workOrderId.value),
            SqlParam.Str(edge.originalLotId.value),
            SqlParam.Lng(edge.globalSeq),
            SqlParam.Str(ReadSideJsonCodecs.encode(edge))
          )
        ).map(_ => ())
      }
    }

  private def writeBranches(
      conn: Connection,
      slot: BlueGreenSlot,
      rows: Vector[BranchView]
  ): Either[RejectCode, Unit] =
    rows.foldLeft[Either[RejectCode, Unit]](Right(())) { (acc, branch) =>
      acc.flatMap { _ =>
        execUpdate(
          conn,
          """INSERT INTO monarch_rs_branch_view (
            |  slot_name, branch_id, work_order_id, original_lot_id, counts_toward_conservation, payload_json
            |) VALUES (?, ?, ?, ?, ?, ?)""".stripMargin,
          Vector(
            SqlParam.Str(slot.name),
            SqlParam.Str(branch.branchId.value),
            SqlParam.Str(branch.workOrderId.value),
            SqlParam.Str(branch.originalLotId.value),
            SqlParam.IntVal(if (branch.countsTowardConservation) TrueInt else FalseInt),
            SqlParam.Str(ReadSideJsonCodecs.encode(branch))
          )
        ).map(_ => ())
      }
    }

  private[readside] def loadMetaRow(
      conn: Connection,
      expectedSlot: BlueGreenSlot
  ): Either[RejectCode, Option[ReadSideProjectionState]] =
    Try {
      Using.resource(
        conn.prepareStatement(
          """SELECT projection_phase, halt_reason, rebuild_shadow_ready, rebuild_operator_id, rebuild_reason,
            |  active_slot, journal_cursor_caught_up, last_global_seq, side_branch_count, grouping_load_count,
            |  aggregate_versions_json, invariant_witness_json
            |FROM monarch_rs_projection_meta WHERE slot_name = ? AND singleton_id = ?""".stripMargin
        )
      ) { ps =>
        bindParams(ps, Vector(SqlParam.Str(expectedSlot.name), SqlParam.Str(ReadSideConstants.ControlPlaneSingletonId)))
        Using.resource(ps.executeQuery()) { rs =>
          if (!rs.next()) Right(None)
          else decodeMetaResultSet(rs, expectedSlot).map(Some.apply)
        }
      }
    }.toEither.left.map(_ => StoreErr).flatMap(identity)

  private def decodeMetaResultSet(
      rs: ResultSet,
      expectedSlot: BlueGreenSlot
  ): Either[RejectCode, ReadSideProjectionState] = {
    val phaseName = Option(rs.getString("projection_phase")).getOrElse("")
    val haltReasonName = Option(rs.getString("halt_reason")).getOrElse("")
    val shadowReady = rs.getInt("rebuild_shadow_ready") == TrueInt
    val opId = Option(rs.getString("rebuild_operator_id")).getOrElse("")
    val reason = Option(rs.getString("rebuild_reason")).getOrElse("")
    val slotName = Option(rs.getString("active_slot")).getOrElse("")
    val caughtUp = rs.getInt("journal_cursor_caught_up") == TrueInt
    val lastGlobalSeq = rs.getLong("last_global_seq")
    val sideBranchCount = rs.getLong("side_branch_count")
    val groupingLoadCount = rs.getLong("grouping_load_count")
    for {
      lifecycle <- decodeLifecycle(phaseName, haltReasonName, shadowReady, opId, reason)
      parsedSlot <- BlueGreenSlot.parse(slotName).filter(_ == expectedSlot).toRight(StoreErr)
      aggVersionsJson <- Option(rs.getString("aggregate_versions_json")).toRight(StoreErr)
      witnessJson <- Option(rs.getString("invariant_witness_json")).toRight(StoreErr)
      aggVersions <- ReadSideJsonCodecs.decode[Map[String, Long]](aggVersionsJson)
      witness <- ReadSideJsonCodecs.decode[InvariantWitnessState](witnessJson)
    } yield ReadSideProjectionState(
      lifecycle = lifecycle,
      activeSlot = parsedSlot,
      journalCursor = if (caughtUp) JournalCursorStatus.CaughtUp else JournalCursorStatus.Lagging,
      lastGlobalSeq = lastGlobalSeq,
      aggregateVersions = aggVersions,
      sideBranchCount = sideBranchCount,
      groupingLoadCount = groupingLoadCount,
      invariantWitness = witness
    )
  }

  private def decodeLifecycle(
      phaseName: String,
      haltReasonName: String,
      shadowReady: Boolean,
      opId: String,
      reason: String
  ): Either[RejectCode, ProjectionLifecycle] =
    HaltCause
      .parseOptional(haltReasonName)
      .toRight(StoreErr)
      .flatMap(decodeLifecyclePhase(phaseName, _, shadowReady, opId, reason))

  private def decodeLifecyclePhase(
      phaseName: String,
      causeOpt: Option[HaltCause],
      shadowReady: Boolean,
      opId: String,
      reason: String
  ): Either[RejectCode, ProjectionLifecycle] = phaseName match {
    case ProjectionLifecycle.RunningPhaseName =>
      if (causeOpt.isEmpty && !shadowReady) Right(ProjectionLifecycle.Running) else Left(StoreErr)
    case ProjectionLifecycle.HaltedPhaseName =>
      if (shadowReady) Left(StoreErr) else causeOpt.toRight(StoreErr).map(ProjectionLifecycle.Halted.apply)
    case ProjectionLifecycle.RebuildingPhaseName =>
      decodeRebuildingLifecycle(causeOpt, shadowReady, opId, reason)
    case _ => Left(StoreErr)
  }

  private def decodeRebuildingLifecycle(
      causeOpt: Option[HaltCause],
      shadowReady: Boolean,
      opId: String,
      reason: String
  ): Either[RejectCode, ProjectionLifecycle] =
    if (opId.trim.nonEmpty && reason.trim.nonEmpty) {
      val status = if (shadowReady) ShadowBuildStatus.Ready else ShadowBuildStatus.Building
      Right(ProjectionLifecycle.Rebuilding(causeOpt, status, opId, reason))
    } else Left(StoreErr)
}

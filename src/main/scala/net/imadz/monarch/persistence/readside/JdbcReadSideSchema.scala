package net.imadz.monarch.persistence.readside

import net.imadz.monarch.domain._
import net.imadz.monarch.persistence.readside.ReadSideJsonCodecs._
import play.api.libs.json.Reads

import java.sql.{Connection, PreparedStatement, ResultSet}
import scala.util.{Try, Using}

/** Portable ANSI/PostgreSQL-compatible single-slot JDBC DDL and parameterized query/upsert helpers for H2
  * (`MODE=PostgreSQL`) and PostgreSQL (`R-21` / `R-23`, <= 600 LOC, zero SQL string concatenation, Barry 2026-12-27
  * single-slot decision).
  */
object JdbcReadSideSchema {
  private val StoreErr: RejectCode = CoreRejectCodes.harmless(ReadSideRejectCodes.StoreFailure)
  private val TrueInt: Int = 1
  private val FalseInt: Int = 0

  sealed trait SqlParam
  object SqlParam {
    final case class Str(value: String) extends SqlParam
    final case class OptStr(value: Option[String]) extends SqlParam
    final case class Lng(value: Long) extends SqlParam
    final case class IntVal(value: Int) extends SqlParam
    final case class Bool(value: Boolean) extends SqlParam
  }

  /** Idempotently creates all single-slot `monarch_rs_*` read-side tables and indexes on H2 or PostgreSQL. */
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

  /** Verifies pre-provisioned single-slot `monarch_rs_projection_meta` table is accessible without mutating it. */
  private[readside] def verifyReadSideSchemaReady(conn: Connection): Either[RejectCode, Unit] =
    loadMetaRow(conn).map(_ => ())

  private[readside] def clearAllTables(conn: Connection): Either[RejectCode, Unit] =
    clearTables(conn, ReadSideTable.All)

  private def clearTables(
      conn: Connection,
      tables: Vector[ReadSideTable]
  ): Either[RejectCode, Unit] =
    tables.foldLeft[Either[RejectCode, Unit]](Right(())) { (acc, table) =>
      acc.flatMap(_ => execUpdate(conn, table.deleteAllSql, Vector.empty).map(_ => ()))
    }

  private[readside] def persistFullState(
      conn: Connection,
      state: ReadSideProjectionState,
      maxTokenAudits: Int
  ): Either[RejectCode, Unit] =
    for {
      _ <- clearAllTables(conn)
      _ <- writeNonTimelineTables(conn, state, maxTokenAudits)
      _ <- writeTimeline(conn, state.timeline, startIdx = 0L)
    } yield ()

  /** Updates non-timeline read tables and appends ONLY newly folded timeline entries with monotonic `entry_idx`, never
    * deleting or resurrecting rows pruned concurrently by `pruneTimelineOlderThan`.
    */
  private[readside] def persistFoldedEvent(
      conn: Connection,
      state: ReadSideProjectionState,
      appendedTimeline: Vector[TimelineView],
      maxTokenAudits: Int
  ): Either[RejectCode, Unit] =
    for {
      _ <- clearTables(conn, ReadSideTable.NonTimeline)
      _ <- writeNonTimelineTables(conn, state, maxTokenAudits)
      _ <-
        if (appendedTimeline.isEmpty) Right(())
        else nextTimelineEntryIdx(conn).flatMap(startIdx => writeTimeline(conn, appendedTimeline, startIdx))
    } yield ()

  private def writeNonTimelineTables(
      conn: Connection,
      state: ReadSideProjectionState,
      maxTokenAudits: Int
  ): Either[RejectCode, Unit] = {
    val cappedCp = state.controlPlane.copy(
      issuedTokenAudits = state.controlPlane.issuedTokenAudits.takeRight(maxTokenAudits)
    )
    for {
      _ <- writeMetaRow(conn, state)
      _ <- writeWorkOrders(conn, state.workOrders.values.toVector)
      _ <- writeLots(conn, state.lots.values.toVector)
      _ <- writeControlPlane(conn, cappedCp)
      _ <- writeAreas(conn, state.areas.values.toVector)
      _ <- writeViolations(conn, state.violations)
      _ <- writeSplitMergeEdges(conn, state.splitMergeEdges)
      _ <- writeBranches(conn, state.branches.values.toVector)
      _ <- JdbcCustodyReadSideSchema.writeCustodyTables(conn, state)
    } yield ()
  }

  private def nextTimelineEntryIdx(conn: Connection): Either[RejectCode, Long] =
    Try {
      Using.resource(
        conn.prepareStatement("SELECT COALESCE(MAX(entry_idx), -1) + 1 FROM monarch_rs_timeline_view")
      ) { ps =>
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
        case SqlParam.OptStr(Some(v)) => ps.setString(position, v)
        case SqlParam.OptStr(None) => ps.setNull(position, java.sql.Types.VARCHAR)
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

  private[readside] def ensureMetaRowExists(conn: Connection): Either[RejectCode, Unit] = {
    val init = ReadSideProjectionState()
    execUpdate(
      conn,
      """INSERT INTO monarch_rs_projection_meta (
        |  singleton_id, projection_phase, halt_reason, rebuild_operator_id, rebuild_reason,
        |  journal_cursor_caught_up, last_global_seq, side_branch_count, grouping_load_count,
        |  aggregate_versions_json, invariant_witness_json
        |) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        |ON CONFLICT DO NOTHING""".stripMargin,
      Vector(
        SqlParam.Str(ReadSideConstants.ControlPlaneSingletonId),
        SqlParam.Str(init.lifecycle.phaseName),
        SqlParam.Str(init.lifecycle.haltReasonName),
        SqlParam.Str(""),
        SqlParam.Str(""),
        SqlParam.IntVal(FalseInt),
        SqlParam.Lng(0L),
        SqlParam.Lng(0L),
        SqlParam.Lng(0L),
        SqlParam.Str(ReadSideJsonCodecs.encode(init.aggregateVersions)),
        SqlParam.Str(ReadSideJsonCodecs.encode(init.invariantWitness))
      )
    ).map(_ => ())
  }

  private def writeMetaRow(conn: Connection, state: ReadSideProjectionState): Either[RejectCode, Unit] = {
    val (opId, reason) = state.lifecycle match {
      case ProjectionLifecycle.Rebuilding(_, op, r) => (op, r)
      case _ => ("", "")
    }
    ensureMetaRowExists(conn).flatMap { _ =>
      execUpdate(
        conn,
        """UPDATE monarch_rs_projection_meta
          |SET projection_phase = ?, halt_reason = ?, rebuild_operator_id = ?, rebuild_reason = ?,
          |  journal_cursor_caught_up = ?, last_global_seq = ?, side_branch_count = ?, grouping_load_count = ?,
          |  aggregate_versions_json = ?, invariant_witness_json = ?
          |WHERE singleton_id = ?""".stripMargin,
        Vector(
          SqlParam.Str(state.lifecycle.phaseName),
          SqlParam.Str(state.lifecycle.haltReasonName),
          SqlParam.Str(opId),
          SqlParam.Str(reason),
          SqlParam.IntVal(if (state.journalCursor.isCaughtUp) TrueInt else FalseInt),
          SqlParam.Lng(state.lastGlobalSeq),
          SqlParam.Lng(state.sideBranchCount),
          SqlParam.Lng(state.groupingLoadCount),
          SqlParam.Str(ReadSideJsonCodecs.encode(state.aggregateVersions)),
          SqlParam.Str(ReadSideJsonCodecs.encode(state.invariantWitness)),
          SqlParam.Str(ReadSideConstants.ControlPlaneSingletonId)
        )
      ).flatMap { updated =>
        if (updated == 1) Right(()) else Left(StoreErr)
      }
    }
  }

  private def writeWorkOrders(conn: Connection, rows: Vector[WorkOrderView]): Either[RejectCode, Unit] =
    rows.foldLeft[Either[RejectCode, Unit]](Right(())) { (acc, wo) =>
      acc.flatMap { _ =>
        execUpdate(
          conn,
          """INSERT INTO monarch_rs_work_order_view (
            |  work_order_id, phase, activation_key, updated_at_millis, last_global_seq, payload_json
            |) VALUES (?, ?, ?, ?, ?, ?)""".stripMargin,
          Vector(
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

  private def writeLots(conn: Connection, rows: Vector[LotView]): Either[RejectCode, Unit] =
    rows.foldLeft[Either[RejectCode, Unit]](Right(())) { (acc, lot) =>
      acc.flatMap { _ =>
        execUpdate(
          conn,
          """INSERT INTO monarch_rs_lot_view (
            |  original_lot_id, work_order_id, is_runnable, updated_at_millis, last_global_seq, payload_json
            |) VALUES (?, ?, ?, ?, ?, ?)""".stripMargin,
          Vector(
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

  private def writeControlPlane(conn: Connection, cp: ControlPlaneView): Either[RejectCode, Unit] =
    execUpdate(
      conn,
      """INSERT INTO monarch_rs_control_plane_view (
        |  singleton_id, updated_at_millis, last_global_seq, payload_json
        |) VALUES (?, ?, ?, ?)""".stripMargin,
      Vector(
        SqlParam.Str(cp.singletonId),
        SqlParam.Lng(cp.updatedAtMillis),
        SqlParam.Lng(cp.lastGlobalSeq),
        SqlParam.Str(ReadSideJsonCodecs.encode(cp))
      )
    ).map(_ => ())

  private def writeAreas(conn: Connection, rows: Vector[EquipmentAreaView]): Either[RejectCode, Unit] =
    rows.foldLeft[Either[RejectCode, Unit]](Right(())) { (acc, area) =>
      acc.flatMap { _ =>
        execUpdate(
          conn,
          """INSERT INTO monarch_rs_equipment_area_view (
            |  area_id, updated_at_millis, last_global_seq, payload_json
            |) VALUES (?, ?, ?, ?)""".stripMargin,
          Vector(
            SqlParam.Str(area.areaId.value),
            SqlParam.Lng(area.updatedAtMillis),
            SqlParam.Lng(area.lastGlobalSeq),
            SqlParam.Str(ReadSideJsonCodecs.encode(area))
          )
        ).map(_ => ())
      }
    }

  private def writeTimeline(conn: Connection, rows: Vector[TimelineView], startIdx: Long): Either[RejectCode, Unit] =
    rows.zipWithIndex.foldLeft[Either[RejectCode, Unit]](Right(())) { case (acc, (tl, idx)) =>
      acc.flatMap { _ =>
        execUpdate(
          conn,
          """INSERT INTO monarch_rs_timeline_view (
            |  entry_idx, global_seq, occurred_at_millis, correlation_id, lane, aggregate_type, aggregate_id, event_type, payload_json
            |) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)""".stripMargin,
          Vector(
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

  private def writeViolations(conn: Connection, rows: Vector[InvariantViolationView]): Either[RejectCode, Unit] =
    rows.foldLeft[Either[RejectCode, Unit]](Right(())) { (acc, vio) =>
      acc.flatMap { _ =>
        execUpdate(
          conn,
          """INSERT INTO monarch_rs_invariant_violation_view (
            |  violation_id, global_seq, invariant_code, payload_json
            |) VALUES (?, ?, ?, ?)""".stripMargin,
          Vector(
            SqlParam.Str(vio.violationId),
            SqlParam.Lng(vio.globalSeq),
            SqlParam.Str(vio.invariantCode),
            SqlParam.Str(ReadSideJsonCodecs.encode(vio))
          )
        ).map(_ => ())
      }
    }

  private def writeSplitMergeEdges(conn: Connection, rows: Vector[SplitMergeEdge]): Either[RejectCode, Unit] =
    rows.foldLeft[Either[RejectCode, Unit]](Right(())) { (acc, edge) =>
      acc.flatMap { _ =>
        execUpdate(
          conn,
          """INSERT INTO monarch_rs_split_merge_edge (
            |  edge_id, work_order_id, original_lot_id, global_seq, payload_json
            |) VALUES (?, ?, ?, ?, ?)""".stripMargin,
          Vector(
            SqlParam.Str(edge.edgeId),
            SqlParam.Str(edge.workOrderId.value),
            SqlParam.Str(edge.originalLotId.value),
            SqlParam.Lng(edge.globalSeq),
            SqlParam.Str(ReadSideJsonCodecs.encode(edge))
          )
        ).map(_ => ())
      }
    }

  private def writeBranches(conn: Connection, rows: Vector[BranchView]): Either[RejectCode, Unit] =
    rows.foldLeft[Either[RejectCode, Unit]](Right(())) { (acc, branch) =>
      acc.flatMap { _ =>
        execUpdate(
          conn,
          """INSERT INTO monarch_rs_branch_view (
            |  branch_id, work_order_id, original_lot_id, counts_toward_conservation, payload_json
            |) VALUES (?, ?, ?, ?, ?)""".stripMargin,
          Vector(
            SqlParam.Str(branch.branchId.value),
            SqlParam.Str(branch.workOrderId.value),
            SqlParam.Str(branch.originalLotId.value),
            SqlParam.IntVal(if (branch.countsTowardConservation) TrueInt else FalseInt),
            SqlParam.Str(ReadSideJsonCodecs.encode(branch))
          )
        ).map(_ => ())
      }
    }

  private[readside] def loadMetaRow(conn: Connection): Either[RejectCode, Option[ReadSideProjectionState]] =
    loadMetaRowInternal(
      conn,
      """SELECT projection_phase, halt_reason, rebuild_operator_id, rebuild_reason,
        |  journal_cursor_caught_up, last_global_seq, side_branch_count, grouping_load_count,
        |  aggregate_versions_json, invariant_witness_json
        |FROM monarch_rs_projection_meta WHERE singleton_id = ?""".stripMargin
    )

  /** Row-locked single-slot metadata read (`SELECT ... FOR UPDATE`, `R-27`) serializing concurrent projection commits,
    * rebuild lifecycle transitions, and post-rollback halt audits under PostgreSQL `READ COMMITTED`.
    */
  private[readside] def lockMetaRowForUpdate(conn: Connection): Either[RejectCode, Unit] =
    ensureMetaRowExists(conn).flatMap { _ =>
      Try {
        Using.resource(
          conn.prepareStatement("SELECT singleton_id FROM monarch_rs_projection_meta WHERE singleton_id = ? FOR UPDATE")
        ) { ps =>
          bindParams(ps, Vector(SqlParam.Str(ReadSideConstants.ControlPlaneSingletonId)))
          Using.resource(ps.executeQuery()) { rs =>
            val _ = rs.next()
          }
        }
      }.toEither.left.map(_ => StoreErr)
    }

  private[readside] def loadMetaRowForUpdate(conn: Connection): Either[RejectCode, Option[ReadSideProjectionState]] =
    ensureMetaRowExists(conn).flatMap { _ =>
      loadMetaRowInternal(
        conn,
        """SELECT projection_phase, halt_reason, rebuild_operator_id, rebuild_reason,
          |  journal_cursor_caught_up, last_global_seq, side_branch_count, grouping_load_count,
          |  aggregate_versions_json, invariant_witness_json
          |FROM monarch_rs_projection_meta WHERE singleton_id = ? FOR UPDATE""".stripMargin
      )
    }

  private def loadMetaRowInternal(
      conn: Connection,
      sql: String
  ): Either[RejectCode, Option[ReadSideProjectionState]] =
    Try {
      Using.resource(conn.prepareStatement(sql)) { ps =>
        bindParams(ps, Vector(SqlParam.Str(ReadSideConstants.ControlPlaneSingletonId)))
        Using.resource(ps.executeQuery()) { rs =>
          if (!rs.next()) Right(None)
          else decodeMetaResultSet(rs).map(Some.apply)
        }
      }
    }.toEither.left.map(_ => StoreErr).flatMap(identity)

  private def decodeMetaResultSet(rs: ResultSet): Either[RejectCode, ReadSideProjectionState] = {
    val phaseName = Option(rs.getString("projection_phase")).getOrElse("")
    val haltReasonName = Option(rs.getString("halt_reason")).getOrElse("")
    val opId = Option(rs.getString("rebuild_operator_id")).getOrElse("")
    val reason = Option(rs.getString("rebuild_reason")).getOrElse("")
    val caughtUp = rs.getInt("journal_cursor_caught_up") == TrueInt
    val lastGlobalSeq = rs.getLong("last_global_seq")
    val sideBranchCount = rs.getLong("side_branch_count")
    val groupingLoadCount = rs.getLong("grouping_load_count")
    for {
      lifecycle <- decodeLifecycle(phaseName, haltReasonName, opId, reason)
      aggVersionsJson <- Option(rs.getString("aggregate_versions_json")).toRight(StoreErr)
      witnessJson <- Option(rs.getString("invariant_witness_json")).toRight(StoreErr)
      aggVersions <- ReadSideJsonCodecs.decode[Map[String, Long]](aggVersionsJson)
      witness <- ReadSideJsonCodecs.decode[InvariantWitnessState](witnessJson)
    } yield ReadSideProjectionState(
      lifecycle = lifecycle,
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
      opId: String,
      reason: String
  ): Either[RejectCode, ProjectionLifecycle] =
    HaltCause
      .parseOptional(haltReasonName)
      .toRight(StoreErr)
      .flatMap(decodeLifecyclePhase(phaseName, _, opId, reason))

  private def decodeLifecyclePhase(
      phaseName: String,
      causeOpt: Option[HaltCause],
      opId: String,
      reason: String
  ): Either[RejectCode, ProjectionLifecycle] = phaseName match {
    case ProjectionLifecycle.RunningPhaseName =>
      if (causeOpt.isEmpty) Right(ProjectionLifecycle.Running) else Left(StoreErr)
    case ProjectionLifecycle.HaltedPhaseName =>
      causeOpt.toRight(StoreErr).map(ProjectionLifecycle.Halted.apply)
    case ProjectionLifecycle.RebuildingPhaseName =>
      if (opId.trim.nonEmpty && reason.trim.nonEmpty)
        Right(ProjectionLifecycle.Rebuilding(causeOpt, opId, reason))
      else Left(StoreErr)
    case _ => Left(StoreErr)
  }
}

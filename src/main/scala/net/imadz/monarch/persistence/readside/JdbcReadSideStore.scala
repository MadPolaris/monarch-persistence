package net.imadz.monarch.persistence.readside

import com.zaxxer.hikari.{HikariConfig, HikariDataSource}
import net.imadz.monarch.domain._
import net.imadz.monarch.persistence.readside.JdbcReadSideSchema._
import net.imadz.monarch.persistence.readside.ReadSideJsonCodecs._

import java.sql.{Connection, ResultSet}
import java.util.concurrent.atomic.{AtomicBoolean, AtomicReference}
import java.util.concurrent.locks.ReentrantLock
import javax.sql.DataSource
import scala.util.{Try, Using}

/** Production JDBC implementation of `ReadSideStoreSpi` for H2 (`MODE=PostgreSQL` embedded default) and PostgreSQL via
  * HikariCP (`wave_2b2.runtime-binding.json#readside-store-spi`, `R-21` / `R-23`, <= 600 LOC). Supports both standalone
  * pooled operations and participating inside an `akka-projection-jdbc` `JdbcSession` ACID transaction (`exactlyOnce`).
  */
final class JdbcReadSideStore private (
    val dataSource: DataSource,
    ownedPool: Option[HikariDataSource],
    settings: ReadSideProjectionSettings,
    initialSlot: BlueGreenSlot
) extends ReadSideStoreSpi {

  private val StoreErr: RejectCode = CoreRejectCodes.harmless(ReadSideRejectCodes.StoreFailure)
  private val activeSlotRef = new AtomicReference[BlueGreenSlot](initialSlot)
  private val closedFlag = new AtomicBoolean(false)
  private val writeLock = new ReentrantLock()

  override def activeSlot: BlueGreenSlot = activeSlotRef.get()

  override def dialect: JdbcSqlDialect = settings.jdbcDialect

  override def servingStatus(): Either[RejectCode, ReadSideServingStatus] =
    loadState().map { st =>
      val target = st.lifecycle match {
        case ProjectionLifecycle.Rebuilding(_, _, _, _) => Some(st.activeSlot.opposite)
        case _ => None
      }
      ReadSideServingStatus(
        servingSlot = st.activeSlot,
        lifecycle = st.lifecycle,
        lastGlobalSeq = st.lastGlobalSeq,
        rebuildTargetSlot = target
      )
    }

  override def loadState(): Either[RejectCode, ReadSideProjectionState] =
    withReadConnection { conn =>
      loadStateInConnection(conn)
    }

  override def saveState(state: ReadSideProjectionState): Either[RejectCode, Unit] =
    withWriteTransaction { conn =>
      saveStateInConnection(conn, state)
    }

  /** Loads the active slot's full `ReadSideProjectionState` using a caller-owned `JdbcSession` connection. */
  private[readside] def loadStateInConnection(conn: Connection): Either[RejectCode, ReadSideProjectionState] =
    loadOrInitializeActiveSlot(conn).flatMap { slot =>
      activeSlotRef.set(slot)
      loadStateForSlot(conn, slot)
    }

  /** Persists the active slot's full `ReadSideProjectionState` inside a caller-owned `JdbcSession` transaction (atomic
    * with `akka_projection_offset_store`).
    */
  private[readside] def saveStateInConnection(
      conn: Connection,
      state: ReadSideProjectionState
  ): Either[RejectCode, Unit] =
    loadOrInitializeActiveSlot(conn).flatMap { slot =>
      activeSlotRef.set(slot)
      persistStateForSlot(conn, slot, state, settings.maxTokenAuditRetained)
    }

  override def getWorkOrder(workOrderId: WorkOrderId): Either[RejectCode, Option[WorkOrderView]] =
    withActiveSlotRead { (conn, slot) =>
      queryOptionalJson[WorkOrderView](
        conn,
        "SELECT payload_json FROM monarch_rs_work_order_view WHERE slot_name = ? AND work_order_id = ?",
        Vector(SqlParam.Str(slot.name), SqlParam.Str(workOrderId.value))
      )
    }

  override def listWorkOrders(limit: Int, offset: Int): Either[RejectCode, Vector[WorkOrderView]] =
    validatePageParams(limit, offset).flatMap { _ =>
      withActiveSlotRead { (conn, slot) =>
        queryJsonList[WorkOrderView](
          conn,
          "SELECT payload_json FROM monarch_rs_work_order_view WHERE slot_name = ? ORDER BY work_order_id ASC LIMIT ? OFFSET ?",
          Vector(SqlParam.Str(slot.name), SqlParam.IntVal(limit), SqlParam.IntVal(offset))
        )
      }
    }

  override def getLot(originalLotId: OriginalLotId): Either[RejectCode, Option[LotView]] =
    withActiveSlotRead { (conn, slot) =>
      queryOptionalJson[LotView](
        conn,
        "SELECT payload_json FROM monarch_rs_lot_view WHERE slot_name = ? AND original_lot_id = ?",
        Vector(SqlParam.Str(slot.name), SqlParam.Str(originalLotId.value))
      )
    }

  override def listLotsByWorkOrder(
      workOrderId: WorkOrderId,
      limit: Int,
      offset: Int
  ): Either[RejectCode, Vector[LotView]] =
    validatePageParams(limit, offset).flatMap { _ =>
      withActiveSlotRead { (conn, slot) =>
        queryJsonList[LotView](
          conn,
          "SELECT payload_json FROM monarch_rs_lot_view WHERE slot_name = ? AND work_order_id = ? ORDER BY original_lot_id ASC LIMIT ? OFFSET ?",
          Vector(
            SqlParam.Str(slot.name),
            SqlParam.Str(workOrderId.value),
            SqlParam.IntVal(limit),
            SqlParam.IntVal(offset)
          )
        )
      }
    }

  override def getControlPlane(): Either[RejectCode, ControlPlaneView] =
    withActiveSlotRead { (conn, slot) =>
      queryOptionalJson[ControlPlaneView](
        conn,
        "SELECT payload_json FROM monarch_rs_control_plane_view WHERE slot_name = ? AND singleton_id = ?",
        Vector(SqlParam.Str(slot.name), SqlParam.Str(ReadSideConstants.ControlPlaneSingletonId))
      ).map {
        case Some(cp) => cp
        case None => ControlPlaneView.Empty
      }
    }

  override def getEquipmentArea(areaId: AreaId): Either[RejectCode, Option[EquipmentAreaView]] =
    withActiveSlotRead { (conn, slot) =>
      queryOptionalJson[EquipmentAreaView](
        conn,
        "SELECT payload_json FROM monarch_rs_equipment_area_view WHERE slot_name = ? AND area_id = ?",
        Vector(SqlParam.Str(slot.name), SqlParam.Str(areaId.value))
      )
    }

  override def listEquipmentAreas(): Either[RejectCode, Vector[EquipmentAreaView]] =
    withActiveSlotRead { (conn, slot) =>
      queryJsonList[EquipmentAreaView](
        conn,
        "SELECT payload_json FROM monarch_rs_equipment_area_view WHERE slot_name = ? ORDER BY area_id ASC",
        Vector(SqlParam.Str(slot.name))
      )
    }

  override def queryTimelineByCorrelation(
      correlationId: String,
      fromSeq: Long,
      limit: Int
  ): Either[RejectCode, Vector[TimelineView]] =
    validateTimelineParams(fromSeq, limit).flatMap { _ =>
      withActiveSlotRead { (conn, slot) =>
        queryJsonList[TimelineView](
          conn,
          "SELECT payload_json FROM monarch_rs_timeline_view WHERE slot_name = ? AND correlation_id = ? AND global_seq >= ? ORDER BY global_seq ASC, entry_idx ASC LIMIT ?",
          Vector(SqlParam.Str(slot.name), SqlParam.Str(correlationId), SqlParam.Lng(fromSeq), SqlParam.IntVal(limit))
        )
      }
    }

  override def queryTimelineByAggregate(
      aggregateId: String,
      fromSeq: Long,
      limit: Int
  ): Either[RejectCode, Vector[TimelineView]] =
    validateTimelineParams(fromSeq, limit).flatMap { _ =>
      withActiveSlotRead { (conn, slot) =>
        queryJsonList[TimelineView](
          conn,
          "SELECT payload_json FROM monarch_rs_timeline_view WHERE slot_name = ? AND aggregate_id = ? AND global_seq >= ? ORDER BY global_seq ASC, entry_idx ASC LIMIT ?",
          Vector(SqlParam.Str(slot.name), SqlParam.Str(aggregateId), SqlParam.Lng(fromSeq), SqlParam.IntVal(limit))
        )
      }
    }

  override def pruneTimelineOlderThan(cutoffMillis: Long): Either[RejectCode, Int] =
    withWriteTransaction { conn =>
      loadOrInitializeActiveSlot(conn).flatMap { slot =>
        activeSlotRef.set(slot)
        execUpdate(
          conn,
          "DELETE FROM monarch_rs_timeline_view WHERE slot_name = ? AND occurred_at_millis < ?",
          Vector(SqlParam.Str(slot.name), SqlParam.Lng(cutoffMillis))
        )
      }
    }

  override def listViolations(limit: Int, offset: Int): Either[RejectCode, Vector[InvariantViolationView]] =
    validatePageParams(limit, offset).flatMap { _ =>
      withActiveSlotRead { (conn, slot) =>
        queryJsonList[InvariantViolationView](
          conn,
          "SELECT payload_json FROM monarch_rs_invariant_violation_view WHERE slot_name = ? ORDER BY global_seq DESC, violation_id DESC LIMIT ? OFFSET ?",
          Vector(SqlParam.Str(slot.name), SqlParam.IntVal(limit), SqlParam.IntVal(offset))
        )
      }
    }

  override def listBranchesByLot(
      originalLotId: OriginalLotId,
      limit: Int,
      offset: Int
  ): Either[RejectCode, (Vector[SplitMergeEdge], Vector[BranchView])] =
    validatePageParams(limit, offset).flatMap { _ =>
      withActiveSlotRead { (conn, slot) =>
        for {
          edges <- queryJsonList[SplitMergeEdge](
            conn,
            "SELECT payload_json FROM monarch_rs_split_merge_edge WHERE slot_name = ? AND original_lot_id = ? ORDER BY global_seq ASC LIMIT ? OFFSET ?",
            Vector(
              SqlParam.Str(slot.name),
              SqlParam.Str(originalLotId.value),
              SqlParam.IntVal(limit),
              SqlParam.IntVal(offset)
            )
          )
          branches <- queryJsonList[BranchView](
            conn,
            "SELECT payload_json FROM monarch_rs_branch_view WHERE slot_name = ? AND original_lot_id = ? ORDER BY branch_id ASC LIMIT ? OFFSET ?",
            Vector(
              SqlParam.Str(slot.name),
              SqlParam.Str(originalLotId.value),
              SqlParam.IntVal(limit),
              SqlParam.IntVal(offset)
            )
          )
        } yield (edges, branches)
      }
    }

  override def prepareShadowSlot(): Either[RejectCode, BlueGreenSlot] =
    withWriteTransaction { conn =>
      val shadow = activeSlotRef.get().opposite
      clearSlotTables(conn, shadow).map(_ => shadow)
    }

  override def writeShadowState(state: ReadSideProjectionState): Either[RejectCode, Unit] =
    withWriteTransaction { conn =>
      val shadow = activeSlotRef.get().opposite
      persistStateForSlot(conn, shadow, state, settings.maxTokenAuditRetained)
    }

  override def verifyShadowSlot(): Either[RejectCode, Boolean] =
    withReadConnection { conn =>
      val shadow = activeSlotRef.get().opposite
      loadMetaRow(conn, shadow).flatMap {
        case None => Right(false)
        case Some(_) =>
          loadStateForSlot(conn, shadow).map { loaded =>
            val invariantsOk = InvariantValidator.findFirstBreach(loaded).isEmpty
            val phaseOk = loaded.lifecycle == ProjectionLifecycle.Running
            invariantsOk && phaseOk
          }
      }
    }

  override def commitBlueGreenSwap(): Either[RejectCode, BlueGreenSlot] =
    withWriteTransaction { conn =>
      val nextSlot = activeSlotRef.get().opposite
      loadMetaRow(conn, nextSlot).flatMap {
        case None => Left(StoreErr)
        case Some(_) =>
          updateActiveSlotInConnection(conn, nextSlot).map { _ =>
            activeSlotRef.set(nextSlot)
            nextSlot
          }
      }
    }

  /** Atomically commits a Blue-Green slot swap AND synchronizes `akka_projection_offset_store` to the shadow slot's
    * exact replayed Akka `Sequence` offset in ONE ACID JDBC transaction (`R-23`).
    */
  def commitBlueGreenSwapWithOffset(
      projectionName: String,
      projectionKey: String,
      replayedOffset: Long,
      updatedAtMillis: Long
  ): Either[RejectCode, BlueGreenSlot] =
    withWriteTransaction { conn =>
      val nextSlot = activeSlotRef.get().opposite
      for {
        _ <- loadMetaRow(conn, nextSlot).flatMap {
          case Some(_) => Right(())
          case None => Left(StoreErr)
        }
        _ <- updateActiveSlotInConnection(conn, nextSlot)
        _ <- upsertProjectionSequenceOffset(conn, projectionName, projectionKey, replayedOffset, updatedAtMillis)
      } yield {
        activeSlotRef.set(nextSlot)
        nextSlot
      }
    }

  override def discardShadowSlot(): Either[RejectCode, Unit] =
    withWriteTransaction { conn =>
      val shadow = activeSlotRef.get().opposite
      clearSlotTables(conn, shadow)
    }

  override def close(): Unit =
    if (closedFlag.compareAndSet(false, true)) {
      ownedPool.foreach(_.close())
    }

  // --- Internal JDBC connection & decoding helpers ---

  private def withActiveSlotRead[A](fn: (Connection, BlueGreenSlot) => Either[RejectCode, A]): Either[RejectCode, A] =
    withReadConnection { conn =>
      loadOrInitializeActiveSlot(conn).flatMap { slot =>
        activeSlotRef.set(slot)
        fn(conn, slot)
      }
    }

  private def withReadConnection[A](fn: Connection => Either[RejectCode, A]): Either[RejectCode, A] =
    if (closedFlag.get()) Left(StoreErr)
    else
      Try {
        Using.resource(dataSource.getConnection()) { conn =>
          val prevAutoCommit = conn.getAutoCommit
          conn.setAutoCommit(false)
          conn.setReadOnly(true)
          try fn(conn)
          finally {
            Try(conn.rollback())
            Try(conn.setReadOnly(false))
            Try(conn.setAutoCommit(prevAutoCommit))
          }
        }
      }.toEither.left.map(_ => StoreErr).flatMap(identity)

  private def withWriteTransaction[A](fn: Connection => Either[RejectCode, A]): Either[RejectCode, A] =
    if (closedFlag.get()) Left(StoreErr)
    else {
      writeLock.lock()
      try
        Try {
          Using.resource(dataSource.getConnection()) { conn =>
            val prevAutoCommit = conn.getAutoCommit
            conn.setAutoCommit(false)
            try {
              fn(conn) match {
                case ok @ Right(_) =>
                  conn.commit()
                  ok
                case err @ Left(_) =>
                  conn.rollback()
                  err
              }
            } finally {
              Try(conn.setAutoCommit(prevAutoCommit))
            }
          }
        }.toEither.left.map(_ => StoreErr).flatMap(identity)
      finally writeLock.unlock()
    }

  private def validatePageParams(limit: Int, offset: Int): Either[RejectCode, Unit] =
    if (limit > 0 && offset >= 0) Right(())
    else Left(CoreRejectCodes.harmless(ReadSideRejectCodes.InvalidReadSideSettings))

  private def validateTimelineParams(fromSeq: Long, limit: Int): Either[RejectCode, Unit] =
    if (fromSeq >= 0L && limit > 0) Right(())
    else Left(CoreRejectCodes.harmless(ReadSideRejectCodes.InvalidReadSideSettings))

  private def loadStateForSlot(
      conn: Connection,
      slot: BlueGreenSlot
  ): Either[RejectCode, ReadSideProjectionState] = {
    val slotParam = Vector(SqlParam.Str(slot.name))
    for {
      metaOpt <- loadMetaRow(conn, slot)
      wos <- queryJsonList[WorkOrderView](
        conn,
        "SELECT payload_json FROM monarch_rs_work_order_view WHERE slot_name = ? ORDER BY work_order_id ASC",
        slotParam
      )
      lots <- queryJsonList[LotView](
        conn,
        "SELECT payload_json FROM monarch_rs_lot_view WHERE slot_name = ? ORDER BY original_lot_id ASC",
        slotParam
      )
      cpOpt <- queryOptionalJson[ControlPlaneView](
        conn,
        "SELECT payload_json FROM monarch_rs_control_plane_view WHERE slot_name = ? AND singleton_id = ?",
        Vector(SqlParam.Str(slot.name), SqlParam.Str(ReadSideConstants.ControlPlaneSingletonId))
      )
      areas <- queryJsonList[EquipmentAreaView](
        conn,
        "SELECT payload_json FROM monarch_rs_equipment_area_view WHERE slot_name = ? ORDER BY area_id ASC",
        slotParam
      )
      timeline <- queryJsonList[TimelineView](
        conn,
        "SELECT payload_json FROM monarch_rs_timeline_view WHERE slot_name = ? ORDER BY global_seq ASC, entry_idx ASC",
        slotParam
      )
      violations <- queryJsonList[InvariantViolationView](
        conn,
        "SELECT payload_json FROM monarch_rs_invariant_violation_view WHERE slot_name = ? ORDER BY global_seq ASC, violation_id ASC",
        slotParam
      )
      edges <- queryJsonList[SplitMergeEdge](
        conn,
        "SELECT payload_json FROM monarch_rs_split_merge_edge WHERE slot_name = ? ORDER BY global_seq ASC, edge_id ASC",
        slotParam
      )
      branches <- queryJsonList[BranchView](
        conn,
        "SELECT payload_json FROM monarch_rs_branch_view WHERE slot_name = ? ORDER BY branch_id ASC",
        slotParam
      )
    } yield {
      val base = metaOpt match {
        case Some(m) => m
        case None => ReadSideProjectionState(activeSlot = slot)
      }
      val cp = cpOpt match {
        case Some(v) => v
        case None => ControlPlaneView.Empty
      }
      base.copy(
        workOrders = wos.map(w => w.workOrderId -> w).toMap,
        lots = lots.map(l => l.originalLotId -> l).toMap,
        controlPlane = cp,
        areas = areas.map(a => a.areaId -> a).toMap,
        timeline = timeline,
        violations = violations,
        splitMergeEdges = edges,
        branches = branches.map(b => b.branchId -> b).toMap
      )
    }
  }

  private def loadMetaRow(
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
    val shadowReady = rs.getInt("rebuild_shadow_ready") == 1
    val opId = Option(rs.getString("rebuild_operator_id")).getOrElse("")
    val reason = Option(rs.getString("rebuild_reason")).getOrElse("")
    val slotName = Option(rs.getString("active_slot")).getOrElse("")
    val caughtUp = rs.getInt("journal_cursor_caught_up") == 1
    val lastGlobalSeq = rs.getLong("last_global_seq")
    val sideBranchCount = rs.getLong("side_branch_count")
    val groupingLoadCount = rs.getLong("grouping_load_count")
    val aggVersionsRawOpt = Option(rs.getString("aggregate_versions_json"))
    val witnessRawOpt = Option(rs.getString("invariant_witness_json"))
    for {
      lifecycle <- decodeLifecycle(phaseName, haltReasonName, shadowReady, opId, reason)
      parsedSlot <- BlueGreenSlot.parse(slotName).filter(_ == expectedSlot).toRight(StoreErr)
      aggVersionsJson <- aggVersionsRawOpt.toRight(StoreErr)
      witnessJson <- witnessRawOpt.toRight(StoreErr)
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
    HaltCause.parseOptional(haltReasonName) match {
      case None => Left(StoreErr)
      case Some(causeOpt) =>
        phaseName match {
          case ProjectionLifecycle.RunningPhaseName if causeOpt.isEmpty && !shadowReady =>
            Right(ProjectionLifecycle.Running)
          case ProjectionLifecycle.HaltedPhaseName if !shadowReady =>
            causeOpt match {
              case Some(cause) => Right(ProjectionLifecycle.Halted(cause))
              case None => Left(StoreErr)
            }
          case ProjectionLifecycle.RebuildingPhaseName if opId.trim.nonEmpty && reason.trim.nonEmpty =>
            val status = if (shadowReady) ShadowBuildStatus.Ready else ShadowBuildStatus.Building
            Right(ProjectionLifecycle.Rebuilding(causeOpt, status, opId, reason))
          case _ =>
            Left(StoreErr)
        }
    }
}

object JdbcReadSideStore {
  private val StoreErr: RejectCode = CoreRejectCodes.harmless(ReadSideRejectCodes.StoreFailure)

  /** Opens a HikariCP-backed `JdbcReadSideStore` against an H2 (`MODE=PostgreSQL`) or PostgreSQL JDBC URL and
    * idempotently initializes all `monarch_rs_*` tables.
    */
  def openJdbc(
      jdbcUrl: String,
      username: String,
      password: String,
      settings: ReadSideProjectionSettings,
      schema: Option[String] = None,
      autoCreateTables: Boolean = true
  ): Either[RejectCode, JdbcReadSideStore] =
    if (jdbcUrl.trim.isEmpty) {
      Left(CoreRejectCodes.harmless(s"${ReadSideRejectCodes.InvalidReadSideSettings}:jdbcUrl"))
    } else {
      Try {
        val cfg = new HikariConfig()
        cfg.setJdbcUrl(jdbcUrl)
        cfg.setUsername(username)
        cfg.setPassword(password)
        cfg.setDriverClassName(settings.jdbcDialect.jdbcDriverClass)
        cfg.setMaximumPoolSize(settings.jdbcPoolMaxSize)
        cfg.setConnectionTimeout(settings.jdbcConnectionTimeoutMillis.toLong)
        schema.map(_.trim).filter(_.nonEmpty).foreach(cfg.setSchema)
        new HikariDataSource(cfg)
      }.toEither.left
        .map(_ => StoreErr)
        .flatMap { pool =>
          openDataSource(pool, Some(pool), settings, autoCreateTables) match {
            case ok @ Right(_) => ok
            case Left(err) =>
              pool.close()
              Left(err)
          }
        }
    }

  /** Opens a `JdbcReadSideStore` on a caller-managed `DataSource` (e.g. shared with `akka-projection-jdbc`). */
  def open(
      dataSource: DataSource,
      settings: ReadSideProjectionSettings,
      autoCreateTables: Boolean = true
  ): Either[RejectCode, JdbcReadSideStore] =
    openDataSource(dataSource, None, settings, autoCreateTables)

  private def openDataSource(
      dataSource: DataSource,
      ownedPool: Option[HikariDataSource],
      settings: ReadSideProjectionSettings,
      autoCreateTables: Boolean
  ): Either[RejectCode, JdbcReadSideStore] =
    Try {
      Using.resource(dataSource.getConnection()) { conn =>
        val prevAutoCommit = conn.getAutoCommit
        conn.setAutoCommit(false)
        try {
          val init = for {
            _ <- if (autoCreateTables) createReadSideTablesIfNotExists(conn) else Right(())
            slot <- loadOrInitializeActiveSlot(conn)
          } yield slot
          init match {
            case Right(slot) => conn.commit(); Right(slot)
            case Left(err) => conn.rollback(); Left(err)
          }
        } finally Try(conn.setAutoCommit(prevAutoCommit))
      }
    }.toEither.left.map(_ => StoreErr).flatMap(identity).map(new JdbcReadSideStore(dataSource, ownedPool, settings, _))
}

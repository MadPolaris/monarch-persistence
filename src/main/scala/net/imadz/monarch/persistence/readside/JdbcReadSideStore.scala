package net.imadz.monarch.persistence.readside

import com.zaxxer.hikari.{HikariConfig, HikariDataSource}
import net.imadz.monarch.domain._
import net.imadz.monarch.persistence.readside.JdbcReadSideSchema._
import net.imadz.monarch.persistence.readside.ReadSideJsonCodecs._

import java.sql.Connection
import java.util.concurrent.atomic.AtomicBoolean
import javax.sql.DataSource
import scala.util.{Try, Using}

/** Production JDBC implementation of `ReadSideStoreSpi` for PostgreSQL (production default) and H2 (`MODE=PostgreSQL`
  * local/fast profile) via HikariCP (`wave_2b2.runtime-binding.json#readside-store-spi`, `R-21` / `R-23`, <= 600 LOC).
  *
  * Delegates transaction lifecycle and offset storage 100% to `akka-projection-jdbc` (`JdbcProjection.exactlyOnce`):
  * zero JVM write locks, zero manual `akka_projection_offset_store` SQL, and zero JVM-cached active slot trust (every
  * read and Blue-Green operation resolves `monarch_rs_active_slot` directly from the database inside its transaction).
  */
final class JdbcReadSideStore private (
    val dataSource: DataSource,
    ownedPool: Option[HikariDataSource],
    settings: ReadSideProjectionSettings
) extends ReadSideStoreSpi {

  private val StoreErr: RejectCode = CoreRejectCodes.harmless(ReadSideRejectCodes.StoreFailure)
  private val closedFlag = new AtomicBoolean(false)

  override def activeSlot(): Either[RejectCode, BlueGreenSlot] =
    withReadConnection(loadActiveSlotReadOnly)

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
    withReadConnection(conn => loadActiveSlotReadOnly(conn).flatMap(loadStateForSlot(conn, _, includeTimeline = true)))

  override def saveState(state: ReadSideProjectionState): Either[RejectCode, Unit] =
    withWriteTransaction { conn =>
      loadActiveSlotForUpdate(conn).flatMap(persistStateForSlot(conn, _, state, settings.maxTokenAuditRetained))
    }

  private[readside] def loadFoldStateForSlotInConnection(
      conn: Connection,
      slot: BlueGreenSlot
  ): Either[RejectCode, ReadSideProjectionState] =
    loadStateForSlot(conn, slot, includeTimeline = false)

  private[readside] def saveFoldedEventForSlotInConnection(
      conn: Connection,
      slot: BlueGreenSlot,
      state: ReadSideProjectionState,
      appendedTimeline: Vector[TimelineView]
  ): Either[RejectCode, Unit] =
    persistFoldedEventForSlot(conn, slot, state, appendedTimeline, settings.maxTokenAuditRetained)

  def loadStateForSlot(slot: BlueGreenSlot): Either[RejectCode, ReadSideProjectionState] =
    withReadConnection(conn => loadStateForSlot(conn, slot, includeTimeline = true))

  private[readside] def saveHaltAuditForSlot(
      slot: BlueGreenSlot,
      haltedState: ReadSideProjectionState
  ): Either[RejectCode, Unit] =
    withWriteTransaction(conn =>
      persistFoldedEventForSlot(conn, slot, haltedState, Vector.empty, settings.maxTokenAuditRetained)
    )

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
      loadActiveSlotReadOnly(conn).flatMap { slot =>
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
      for {
        current <- loadActiveSlotForUpdate(conn)
        shadow = current.opposite
        _ <- clearSlotTables(conn, shadow)
      } yield shadow
    }

  /** Marks the authoritative DB active slot as `Rebuilding` (exposing honest `ReadSideServingStatus` to live readers
    * without interrupting them) and clears the opposite shadow slot in ONE ACID transaction before clearing the shadow
    * slot's Akka offset via `MonarchJdbcProjection.clearSlotOffset` and starting `JdbcProjection.exactlyOnce`.
    */
  def startShadowRebuild(
      operatorId: String,
      reason: String
  ): Either[RejectCode, (BlueGreenSlot, BlueGreenSlot, ReadSideServingStatus)] =
    withWriteTransaction { conn =>
      for {
        current <- loadActiveSlotForUpdate(conn)
        currentState <- loadStateForSlot(conn, current, includeTimeline = false)
        started <- ReadSideFold.rebuildBlueGreen(currentState, RebuildBlueGreenAction.Start(operatorId, reason)) match {
          case ProjectionOutcome.Transitioned(_, _, next) => Right(next)
          case ProjectionOutcome.SucceededEmpty(next) => Right(next)
          case ProjectionOutcome.Rejected(code) => Left(code)
        }
        shadow = current.opposite
        _ <- persistFoldedEventForSlot(conn, current, started, Vector.empty, settings.maxTokenAuditRetained)
        _ <- clearSlotTables(conn, shadow)
      } yield {
        val status = ReadSideServingStatus(current, started.lifecycle, started.lastGlobalSeq, Some(shadow))
        (current, shadow, status)
      }
    }

  /** Aborts an in-progress shadow rebuild fail-closed (only when `expectedActiveSlot` is still active and in
    * `Rebuilding`), deriving the restored lifecycle strictly from `ReadSideFold.onRecoveryCompleted` (so `Halted`
    * causes remain sticky per `R-20`) and clearing the shadow slot in ONE ACID transaction.
    */
  def abortShadowRebuild(expectedActiveSlot: BlueGreenSlot): Either[RejectCode, ReadSideProjectionState] =
    withWriteTransaction { conn =>
      for {
        current <- loadActiveSlotForUpdate(conn)
        _ <- if (current == expectedActiveSlot) Right(()) else Left(StoreErr)
        currentState <- loadStateForSlot(conn, current, includeTimeline = false)
        _ <- currentState.lifecycle match {
          case ProjectionLifecycle.Rebuilding(_, _, _, _) => Right(())
          case _ => Left(CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionNotRebuilding))
        }
        recovered <- applyRecoveryTransition(currentState, journalHasLag = true)
        _ <- persistFoldedEventForSlot(conn, current, recovered, Vector.empty, settings.maxTokenAuditRetained)
        _ <- clearSlotTables(conn, current.opposite)
      } yield recovered
    }

  /** Production startup `WatermarkRecovery` (`wave_2b2.runtime-binding.json#process.startupOrder` step 2): runs
    * `ReadSideFold.onRecoveryCompleted` inside ONE ACID transaction, discarding any incomplete shadow slot on
    * crash-mid-rebuild and restoring `Running` or sticky `Halted(cause)` fail-closed.
    */
  def recoverOnStartup(journalHasLag: Boolean): Either[RejectCode, ReadSideProjectionState] =
    withWriteTransaction { conn =>
      for {
        current <- loadActiveSlotForUpdate(conn)
        currentState <- loadStateForSlot(conn, current, includeTimeline = false)
        wasRebuilding = currentState.lifecycle match {
          case ProjectionLifecycle.Rebuilding(_, _, _, _) => true
          case _ => false
        }
        recovered <- applyRecoveryTransition(currentState, journalHasLag)
        _ <-
          if (wasRebuilding || recovered != currentState)
            persistFoldedEventForSlot(conn, current, recovered, Vector.empty, settings.maxTokenAuditRetained)
          else Right(())
        _ <- if (wasRebuilding) clearSlotTables(conn, current.opposite) else Right(())
      } yield recovered
    }

  private def applyRecoveryTransition(
      currentState: ReadSideProjectionState,
      journalHasLag: Boolean
  ): Either[RejectCode, ReadSideProjectionState] =
    ReadSideFold.onRecoveryCompleted(currentState, journalHasLag) match {
      case ProjectionOutcome.Transitioned(_, _, next) => Right(next)
      case ProjectionOutcome.SucceededEmpty(next) => Right(next)
      case ProjectionOutcome.Rejected(code) => Left(code)
    }

  override def writeShadowState(state: ReadSideProjectionState): Either[RejectCode, Unit] =
    withWriteTransaction { conn =>
      loadActiveSlotForUpdate(conn).flatMap { current =>
        persistStateForSlot(conn, current.opposite, state, settings.maxTokenAuditRetained)
      }
    }

  override def verifyShadowSlot(): Either[RejectCode, Boolean] =
    withReadConnection { conn =>
      for {
        current <- loadActiveSlotReadOnly(conn)
        currentState <- loadStateForSlot(conn, current, includeTimeline = false)
        ok <- verifyShadowInConnection(conn, currentState, current.opposite)
      } yield ok
    }

  private def verifyShadowInConnection(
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
          val watermarkOk = loaded.lastGlobalSeq >= currentState.lastGlobalSeq
          invariantsOk && phaseOk && watermarkOk
        }
    }

  override def commitBlueGreenSwap(): Either[RejectCode, BlueGreenSlot] =
    withWriteTransaction { conn =>
      loadActiveSlotForUpdate(conn).flatMap(current => commitSwapInConnection(conn, current))
    }

  /** Compare-and-swap atomic Blue-Green pointer cutover (`WHERE pointer_id = 'active-slot' AND active_slot = ?`).
    * Enforces inside the same ACID transaction that the current slot is `Rebuilding` and the shadow slot is `Running`
    * with clean `I-1..I-10` invariants and `shadow.lastGlobalSeq >= current.lastGlobalSeq`.
    */
  def commitBlueGreenSwap(expectedActiveSlot: BlueGreenSlot): Either[RejectCode, BlueGreenSlot] =
    withWriteTransaction { conn =>
      commitSwapInConnection(conn, expectedActiveSlot)
    }

  private def commitSwapInConnection(
      conn: Connection,
      expectedCurrent: BlueGreenSlot
  ): Either[RejectCode, BlueGreenSlot] = {
    val nextSlot = expectedCurrent.opposite
    for {
      current <- loadActiveSlotForUpdate(conn)
      _ <- if (current == expectedCurrent) Right(()) else Left(StoreErr)
      currentState <- loadStateForSlot(conn, current, includeTimeline = false)
      _ <- currentState.lifecycle match {
        case ProjectionLifecycle.Rebuilding(_, _, _, _) => Right(())
        case _ => Left(StoreErr)
      }
      shadowOk <- verifyShadowInConnection(conn, currentState, nextSlot)
      _ <- if (shadowOk) Right(()) else Left(StoreErr)
      _ <- compareAndSwapActiveSlotInConnection(conn, expectedCurrent, nextSlot)
    } yield nextSlot
  }

  override def discardShadowSlot(): Either[RejectCode, Unit] =
    withWriteTransaction { conn =>
      loadActiveSlotForUpdate(conn).flatMap { current =>
        clearSlotTables(conn, current.opposite)
      }
    }

  override def close(): Unit =
    if (closedFlag.compareAndSet(false, true)) {
      ownedPool.foreach(_.close())
    }

  // --- Internal JDBC connection & decoding helpers ---

  private def withActiveSlotRead[A](fn: (Connection, BlueGreenSlot) => Either[RejectCode, A]): Either[RejectCode, A] =
    withReadConnection { conn =>
      loadActiveSlotReadOnly(conn).flatMap(slot => fn(conn, slot))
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
            val _ = Try(conn.rollback())
            val _ = Try(conn.setReadOnly(false))
            val _ = Try(conn.setAutoCommit(prevAutoCommit))
          }
        }
      }.toEither.left.map(_ => StoreErr).flatMap(identity)

  private def withWriteTransaction[A](fn: Connection => Either[RejectCode, A]): Either[RejectCode, A] =
    if (closedFlag.get()) Left(StoreErr)
    else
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
            val _ = Try(conn.setAutoCommit(prevAutoCommit))
          }
        }
      }.toEither.left.map(_ => StoreErr).flatMap(identity)

  private def validatePageParams(limit: Int, offset: Int): Either[RejectCode, Unit] =
    if (limit > 0 && offset >= 0) Right(())
    else Left(CoreRejectCodes.harmless(ReadSideRejectCodes.InvalidReadSideSettings))

  private def validateTimelineParams(fromSeq: Long, limit: Int): Either[RejectCode, Unit] =
    if (fromSeq >= 0L && limit > 0) Right(())
    else Left(CoreRejectCodes.harmless(ReadSideRejectCodes.InvalidReadSideSettings))

  private def loadStateForSlot(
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

object JdbcReadSideStore {
  private val StoreErr: RejectCode = CoreRejectCodes.harmless(ReadSideRejectCodes.StoreFailure)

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
        if (!autoCreateTables) conn.setReadOnly(true)
        try {
          val init =
            if (autoCreateTables)
              createReadSideTablesIfNotExists(conn).flatMap(_ => ensureActiveSlotInitialized(conn)).map(_ => ())
            else
              loadActiveSlotReadOnly(conn).map(_ => ())
          init match {
            case Right(()) =>
              if (autoCreateTables) conn.commit() else conn.rollback()
              Right(())
            case Left(err) =>
              conn.rollback()
              Left(err)
          }
        } finally {
          if (!autoCreateTables) {
            val _ = Try(conn.setReadOnly(false))
          }
          val _ = Try(conn.setAutoCommit(prevAutoCommit))
        }
      }
    }.toEither.left
      .map(_ => StoreErr)
      .flatMap(identity)
      .map(_ => new JdbcReadSideStore(dataSource, ownedPool, settings))
}

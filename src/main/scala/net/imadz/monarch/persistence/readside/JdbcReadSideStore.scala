package net.imadz.monarch.persistence.readside

import com.zaxxer.hikari.{HikariConfig, HikariDataSource}
import net.imadz.monarch.domain._
import net.imadz.monarch.persistence.custody.{CustodyPoolId, ReBatchId, TransferId}
import net.imadz.monarch.persistence.readside.JdbcReadSideSchema._
import net.imadz.monarch.persistence.readside.ReadSideJsonCodecs._

import java.sql.Connection
import java.util.concurrent.atomic.AtomicBoolean
import javax.sql.DataSource
import scala.util.{Try, Using}

/** Production single-slot JDBC implementation of `ReadSideStoreSpi` for PostgreSQL (production default) and H2
  * (`MODE=PostgreSQL` local/fast profile) via HikariCP (`wave_2b2.runtime-binding.json#readside-store-spi`, `R-21` /
  * `R-23` / `R-24`, Barry 2026-12-27 single-slot decision).
  *
  * Delegates transaction lifecycle and offset storage 100% to `akka-projection-jdbc` (`JdbcProjection.exactlyOnce`):
  * zero JVM write locks, zero manual `akka_projection_offset_store` SQL, and row-level `FOR UPDATE` serialization on
  * `monarch_rs_projection_meta`.
  */
final class JdbcReadSideStore private (
    val dataSource: DataSource,
    ownedPool: Option[HikariDataSource],
    settings: ReadSideProjectionSettings
) extends ReadSideStoreSpi {

  private val StoreErr: RejectCode = CoreRejectCodes.harmless(ReadSideRejectCodes.StoreFailure)
  private val closedFlag = new AtomicBoolean(false)

  override def dialect: JdbcSqlDialect = settings.jdbcDialect

  override def servingStatus(): Either[RejectCode, ReadSideServingStatus] =
    withReadConnection(JdbcReadSideStateLoader.loadServingStatus)

  override def loadState(): Either[RejectCode, ReadSideProjectionState] =
    withReadConnection(conn => JdbcReadSideStateLoader.loadFullState(conn, includeTimeline = true))

  override def loadStateWithoutTimeline(): Either[RejectCode, ReadSideProjectionState] =
    withReadConnection(conn => JdbcReadSideStateLoader.loadFullState(conn, includeTimeline = false))

  override def saveState(state: ReadSideProjectionState): Either[RejectCode, Unit] =
    withWriteTransaction { conn =>
      lockMetaRowForUpdate(conn).flatMap(_ => persistFullState(conn, state, settings.maxTokenAuditRetained))
    }

  private[readside] def loadFoldStateInConnection(conn: Connection): Either[RejectCode, ReadSideProjectionState] =
    JdbcReadSideStateLoader.loadFoldStateForUpdate(conn)

  private[readside] def saveFoldedEventInConnection(
      conn: Connection,
      state: ReadSideProjectionState,
      appendedTimeline: Vector[TimelineView]
  ): Either[RejectCode, Unit] =
    persistFoldedEvent(conn, state, appendedTimeline, settings.maxTokenAuditRetained)

  private[readside] def saveHaltAudit(haltedState: ReadSideProjectionState): Either[RejectCode, Unit] =
    withWriteTransaction { conn =>
      loadMetaRowForUpdate(conn).flatMap { metaOpt =>
        metaOpt.map(_.lifecycle) match {
          case None | Some(ProjectionLifecycle.Running) | Some(ProjectionLifecycle.Rebuilding(_, _, _)) =>
            persistFoldedEvent(conn, haltedState, Vector.empty, settings.maxTokenAuditRetained)
          case Some(ProjectionLifecycle.Halted(_)) =>
            Right(())
        }
      }
    }

  override def getWorkOrder(workOrderId: WorkOrderId): Either[RejectCode, Option[WorkOrderView]] =
    withReadConnection { conn =>
      queryOptionalJson[WorkOrderView](
        conn,
        "SELECT payload_json FROM monarch_rs_work_order_view WHERE work_order_id = ?",
        Vector(SqlParam.Str(workOrderId.value))
      )
    }

  override def listWorkOrders(limit: Int, offset: Int): Either[RejectCode, Vector[WorkOrderView]] =
    validatePageParams(limit, offset).flatMap { _ =>
      withReadConnection { conn =>
        queryJsonList[WorkOrderView](
          conn,
          "SELECT payload_json FROM monarch_rs_work_order_view ORDER BY work_order_id ASC LIMIT ? OFFSET ?",
          Vector(SqlParam.IntVal(limit), SqlParam.IntVal(offset))
        )
      }
    }

  override def getLot(originalLotId: OriginalLotId): Either[RejectCode, Option[LotView]] =
    withReadConnection { conn =>
      queryOptionalJson[LotView](
        conn,
        "SELECT payload_json FROM monarch_rs_lot_view WHERE original_lot_id = ?",
        Vector(SqlParam.Str(originalLotId.value))
      )
    }

  override def listLotsByWorkOrder(
      workOrderId: WorkOrderId,
      limit: Int,
      offset: Int
  ): Either[RejectCode, Vector[LotView]] =
    validatePageParams(limit, offset).flatMap { _ =>
      withReadConnection { conn =>
        queryJsonList[LotView](
          conn,
          "SELECT payload_json FROM monarch_rs_lot_view WHERE work_order_id = ? ORDER BY original_lot_id ASC LIMIT ? OFFSET ?",
          Vector(SqlParam.Str(workOrderId.value), SqlParam.IntVal(limit), SqlParam.IntVal(offset))
        )
      }
    }

  override def getControlPlane(): Either[RejectCode, ControlPlaneView] =
    withReadConnection { conn =>
      queryOptionalJson[ControlPlaneView](
        conn,
        "SELECT payload_json FROM monarch_rs_control_plane_view WHERE singleton_id = ?",
        Vector(SqlParam.Str(ReadSideConstants.ControlPlaneSingletonId))
      ).map {
        case Some(cp) => cp
        case None => ControlPlaneView.Empty
      }
    }

  override def getEquipmentArea(areaId: AreaId): Either[RejectCode, Option[EquipmentAreaView]] =
    withReadConnection { conn =>
      queryOptionalJson[EquipmentAreaView](
        conn,
        "SELECT payload_json FROM monarch_rs_equipment_area_view WHERE area_id = ?",
        Vector(SqlParam.Str(areaId.value))
      )
    }

  override def listEquipmentAreas(): Either[RejectCode, Vector[EquipmentAreaView]] =
    withReadConnection { conn =>
      queryJsonList[EquipmentAreaView](
        conn,
        "SELECT payload_json FROM monarch_rs_equipment_area_view ORDER BY area_id ASC",
        Vector.empty
      )
    }

  override def queryTimelineByCorrelation(
      correlationId: String,
      fromSeq: Long,
      limit: Int
  ): Either[RejectCode, Vector[TimelineView]] =
    validateTimelineParams(fromSeq, limit).flatMap { _ =>
      withReadConnection { conn =>
        queryJsonList[TimelineView](
          conn,
          "SELECT payload_json FROM monarch_rs_timeline_view WHERE correlation_id = ? AND global_seq >= ? ORDER BY global_seq ASC, entry_idx ASC LIMIT ?",
          Vector(SqlParam.Str(correlationId), SqlParam.Lng(fromSeq), SqlParam.IntVal(limit))
        )
      }
    }

  override def queryTimelineByAggregate(
      aggregateId: String,
      fromSeq: Long,
      limit: Int
  ): Either[RejectCode, Vector[TimelineView]] =
    validateTimelineParams(fromSeq, limit).flatMap { _ =>
      withReadConnection { conn =>
        queryJsonList[TimelineView](
          conn,
          "SELECT payload_json FROM monarch_rs_timeline_view WHERE aggregate_id = ? AND global_seq >= ? ORDER BY global_seq ASC, entry_idx ASC LIMIT ?",
          Vector(SqlParam.Str(aggregateId), SqlParam.Lng(fromSeq), SqlParam.IntVal(limit))
        )
      }
    }

  override def pruneTimelineOlderThan(cutoffMillis: Long): Either[RejectCode, Int] =
    withWriteTransaction { conn =>
      execUpdate(
        conn,
        "DELETE FROM monarch_rs_timeline_view WHERE occurred_at_millis < ?",
        Vector(SqlParam.Lng(cutoffMillis))
      )
    }

  override def listViolations(limit: Int, offset: Int): Either[RejectCode, Vector[InvariantViolationView]] =
    validatePageParams(limit, offset).flatMap { _ =>
      withReadConnection { conn =>
        queryJsonList[InvariantViolationView](
          conn,
          "SELECT payload_json FROM monarch_rs_invariant_violation_view ORDER BY global_seq DESC, violation_id DESC LIMIT ? OFFSET ?",
          Vector(SqlParam.IntVal(limit), SqlParam.IntVal(offset))
        )
      }
    }

  override def listBranchesByLot(
      originalLotId: OriginalLotId,
      limit: Int,
      offset: Int
  ): Either[RejectCode, (Vector[SplitMergeEdge], Vector[BranchView])] =
    validatePageParams(limit, offset).flatMap { _ =>
      withReadConnection { conn =>
        for {
          edges <- queryJsonList[SplitMergeEdge](
            conn,
            "SELECT payload_json FROM monarch_rs_split_merge_edge WHERE original_lot_id = ? ORDER BY global_seq ASC LIMIT ? OFFSET ?",
            Vector(SqlParam.Str(originalLotId.value), SqlParam.IntVal(limit), SqlParam.IntVal(offset))
          )
          branches <- queryJsonList[BranchView](
            conn,
            "SELECT payload_json FROM monarch_rs_branch_view WHERE original_lot_id = ? ORDER BY branch_id ASC LIMIT ? OFFSET ?",
            Vector(SqlParam.Str(originalLotId.value), SqlParam.IntVal(limit), SqlParam.IntVal(offset))
          )
        } yield (edges, branches)
      }
    }

  override def getCustodyPool(poolId: CustodyPoolId): Either[RejectCode, Option[CustodyPoolView]] =
    withReadConnection(conn => JdbcCustodyReadSideSchema.getCustodyPool(conn, poolId))

  override def listCustodyPools(
      boundAreaId: Option[AreaId],
      limit: Int,
      offset: Int
  ): Either[RejectCode, Vector[CustodyPoolView]] =
    for {
      _ <- validatePageParams(limit, offset)
      _ <- validateOptionalNonBlank(boundAreaId.map(_.value))
      res <- withReadConnection(conn => JdbcCustodyReadSideSchema.listCustodyPools(conn, boundAreaId, limit, offset))
    } yield res

  override def getDeliveryTransfer(transferId: TransferId): Either[RejectCode, Option[DeliveryTransferView]] =
    withReadConnection(conn => JdbcCustodyReadSideSchema.getDeliveryTransfer(conn, transferId))

  override def listDeliveryTransfers(
      workOrderId: Option[WorkOrderId],
      stageFilter: Option[String],
      limit: Int,
      offset: Int
  ): Either[RejectCode, Vector[DeliveryTransferView]] =
    for {
      _ <- validatePageParams(limit, offset)
      _ <- validateOptionalNonBlank(workOrderId.map(_.value))
      _ <- validateOptionalStage(stageFilter)
      res <- withReadConnection(conn =>
        JdbcCustodyReadSideSchema.listDeliveryTransfers(conn, workOrderId, stageFilter, limit, offset)
      )
    } yield res

  override def getCustodyReBatch(reBatchId: ReBatchId): Either[RejectCode, Option[CustodyReBatchView]] =
    withReadConnection(conn => JdbcCustodyReadSideSchema.getCustodyReBatch(conn, reBatchId))

  override def listCustodyReBatches(
      workOrderId: Option[WorkOrderId],
      limit: Int,
      offset: Int
  ): Either[RejectCode, Vector[CustodyReBatchView]] =
    for {
      _ <- validatePageParams(limit, offset)
      _ <- validateOptionalNonBlank(workOrderId.map(_.value))
      res <- withReadConnection(conn =>
        JdbcCustodyReadSideSchema.listCustodyReBatches(conn, workOrderId, limit, offset)
      )
    } yield res

  /** Atomically transitions the single-slot read model into `Rebuilding` (preserving any sticky `haltReason` per R-12),
    * clears all read-model & timeline tables, and resets watermarks to `0` so official
    * `ProjectionManagement.clearOffset` can replay cleanly from event `1`.
    */
  override def beginRebuild(operatorId: String, reason: String): Either[RejectCode, ReadSideProjectionState] =
    withWriteTransaction { conn =>
      for {
        currentState <- JdbcReadSideStateLoader.loadFoldStateForUpdate(conn)
        started <- ReadSideFold.rebuild(currentState, RebuildAction.Start(operatorId, reason)) match {
          case ProjectionOutcome.Transitioned(_, _, next) => Right(next)
          case ProjectionOutcome.SucceededEmpty(next) => Right(next)
          case ProjectionOutcome.Rejected(code) => Left(code)
        }
        resetState = ReadSideProjectionState(
          lifecycle = started.lifecycle,
          journalCursor = JournalCursorStatus.Lagging,
          lastGlobalSeq = 0L
        )
        _ <- persistFullState(conn, resetState, settings.maxTokenAuditRetained)
      } yield resetState
    }

  override def verifyRebuildState(): Either[RejectCode, Boolean] =
    withReadConnection(JdbcReadSideStateLoader.verifyRebuildStateInConnection)

  /** Atomically validates I-1..I-10 invariants on the replayed single-slot read tables and transitions `Rebuilding` ->
    * `Running` (clearing sticky `haltReason`), failing closed if not rebuilding or if verification fails.
    */
  override def completeRebuild(replayVerified: Boolean): Either[RejectCode, ReadSideProjectionState] =
    withWriteTransaction { conn =>
      for {
        currentState <- JdbcReadSideStateLoader.loadFoldStateForUpdate(conn)
        invariantsOk = replayVerified && InvariantValidator.findFirstBreach(currentState).isEmpty
        completed <- ReadSideFold.rebuild(currentState, RebuildAction.Complete(invariantsOk)) match {
          case ProjectionOutcome.Transitioned(_, _, next) => Right(next)
          case ProjectionOutcome.SucceededEmpty(next) => Right(next)
          case ProjectionOutcome.Rejected(code) => Left(code)
        }
        _ <- persistFoldedEvent(conn, completed, Vector.empty, settings.maxTokenAuditRetained)
      } yield completed
    }

  /** Production startup `WatermarkRecovery` (`wave_2b2.runtime-binding.json#process.startupOrder` step 2): runs
    * `ReadSideFold.onRecoveryCompleted` inside ONE ACID transaction, preserving `Halted` fail-closed and preserving
    * `Rebuilding` (with sticky `haltReason`) so replay resumes cleanly without losing progress.
    */
  def recoverOnStartup(journalHasLag: Boolean): Either[RejectCode, ReadSideProjectionState] =
    withWriteTransaction { conn =>
      for {
        currentState <- JdbcReadSideStateLoader.loadFoldStateForUpdate(conn)
        recovered <- applyRecoveryTransition(currentState, journalHasLag)
        _ <-
          if (recovered != currentState)
            persistFoldedEvent(conn, recovered, Vector.empty, settings.maxTokenAuditRetained)
          else Right(())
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

  override def close(): Unit =
    if (closedFlag.compareAndSet(false, true)) {
      ownedPool.foreach(_.close())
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

  private def validateOptionalNonBlank(opt: Option[String]): Either[RejectCode, Unit] =
    if (opt.forall(_.trim.nonEmpty)) Right(())
    else Left(CoreRejectCodes.harmless(ReadSideRejectCodes.InvalidReadSideSettings))

  private def validateOptionalStage(stageFilter: Option[String]): Either[RejectCode, Unit] =
    if (stageFilter.forall(s => s.trim.nonEmpty && CustodyReadSideConstants.ValidTransferStages.contains(s))) Right(())
    else Left(CoreRejectCodes.harmless(ReadSideRejectCodes.InvalidReadSideSettings))
}

object JdbcReadSideStore {
  private val StoreErr: RejectCode = CoreRejectCodes.harmless(ReadSideRejectCodes.StoreFailure)

  def openJdbc(
      jdbcUrl: String,
      username: String,
      password: String,
      settings: ReadSideProjectionSettings,
      schema: Option[String] = None,
      autoCreateTables: Boolean = false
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
      autoCreateTables: Boolean = false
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
            if (autoCreateTables) createReadSideTablesIfNotExists(conn)
            else verifyReadSideSchemaReady(conn)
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

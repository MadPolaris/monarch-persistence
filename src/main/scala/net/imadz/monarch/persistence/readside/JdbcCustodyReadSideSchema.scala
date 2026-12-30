package net.imadz.monarch.persistence.readside

import net.imadz.monarch.domain._
import net.imadz.monarch.persistence.custody.{CustodyPoolId, ReBatchId, TransferId}
import net.imadz.monarch.persistence.readside.JdbcReadSideSchema._
import net.imadz.monarch.persistence.readside.ReadSideJsonCodecs._

import java.sql.Connection

/** Parameterized JDBC read/write helpers for Wave 2b4 L1 custody tables (`monarch_rs_custody_pool_view`,
  * `monarch_rs_delivery_transfer_view`, `monarch_rs_custody_rebatch_view`), extracted from `JdbcReadSideSchema` to keep
  * every readside module well under 600 LOC (`R-21` / `R-37`).
  */
private[readside] object JdbcCustodyReadSideSchema {

  def writeCustodyTables(conn: Connection, state: ReadSideProjectionState): Either[RejectCode, Unit] =
    for {
      _ <- writeCustodyPools(conn, state.custodyPools.values.toVector)
      _ <- writeDeliveryTransfers(conn, state.deliveryTransfers.values.toVector)
      _ <- writeCustodyReBatches(conn, state.custodyReBatches.values.toVector)
    } yield ()

  private def writeCustodyPools(conn: Connection, rows: Vector[CustodyPoolView]): Either[RejectCode, Unit] =
    rows.foldLeft[Either[RejectCode, Unit]](Right(())) { (acc, pool) =>
      acc.flatMap { _ =>
        execUpdate(
          conn,
          """INSERT INTO monarch_rs_custody_pool_view (
            |  pool_id, zone_kind, bound_area_id, pool_phase, updated_at_millis, last_global_seq, payload_json
            |) VALUES (?, ?, ?, ?, ?, ?, ?)""".stripMargin,
          Vector(
            SqlParam.Str(pool.poolId.value),
            SqlParam.Str(pool.zoneKind),
            SqlParam.OptStr(pool.boundAreaId.map(_.value)),
            SqlParam.Str(pool.poolPhase),
            SqlParam.Lng(pool.updatedAtMillis),
            SqlParam.Lng(pool.lastGlobalSeq),
            SqlParam.Str(ReadSideJsonCodecs.encode(pool))
          )
        ).map(_ => ())
      }
    }

  private def writeDeliveryTransfers(conn: Connection, rows: Vector[DeliveryTransferView]): Either[RejectCode, Unit] =
    rows.foldLeft[Either[RejectCode, Unit]](Right(())) { (acc, xfer) =>
      acc.flatMap { _ =>
        execUpdate(
          conn,
          """INSERT INTO monarch_rs_delivery_transfer_view (
            |  transfer_id, process_batch_id, work_order_id, custody_stage, verification_status,
            |  updated_at_millis, last_global_seq, payload_json
            |) VALUES (?, ?, ?, ?, ?, ?, ?, ?)""".stripMargin,
          Vector(
            SqlParam.Str(xfer.transferId.value),
            SqlParam.Str(xfer.processBatchId.value),
            SqlParam.Str(xfer.workOrderId.value),
            SqlParam.Str(xfer.custodyStage),
            SqlParam.Str(xfer.verificationStatus),
            SqlParam.Lng(xfer.updatedAtMillis),
            SqlParam.Lng(xfer.lastGlobalSeq),
            SqlParam.Str(ReadSideJsonCodecs.encode(xfer))
          )
        ).map(_ => ())
      }
    }

  private def writeCustodyReBatches(conn: Connection, rows: Vector[CustodyReBatchView]): Either[RejectCode, Unit] =
    rows.foldLeft[Either[RejectCode, Unit]](Right(())) { (acc, rb) =>
      acc.flatMap { _ =>
        execUpdate(
          conn,
          """INSERT INTO monarch_rs_custody_rebatch_view (
            |  rebatch_id, work_order_id, rebatch_phase, verification_status,
            |  updated_at_millis, last_global_seq, payload_json
            |) VALUES (?, ?, ?, ?, ?, ?, ?)""".stripMargin,
          Vector(
            SqlParam.Str(rb.reBatchId.value),
            SqlParam.Str(rb.workOrderId.value),
            SqlParam.Str(rb.reBatchPhase),
            SqlParam.Str(rb.verificationStatus),
            SqlParam.Lng(rb.updatedAtMillis),
            SqlParam.Lng(rb.lastGlobalSeq),
            SqlParam.Str(ReadSideJsonCodecs.encode(rb))
          )
        ).map(_ => ())
      }
    }

  def loadAllCustodyPools(conn: Connection): Either[RejectCode, Vector[CustodyPoolView]] =
    queryJsonList[CustodyPoolView](
      conn,
      "SELECT payload_json FROM monarch_rs_custody_pool_view ORDER BY pool_id ASC",
      Vector.empty
    )

  def loadAllDeliveryTransfers(conn: Connection): Either[RejectCode, Vector[DeliveryTransferView]] =
    queryJsonList[DeliveryTransferView](
      conn,
      "SELECT payload_json FROM monarch_rs_delivery_transfer_view ORDER BY transfer_id ASC",
      Vector.empty
    )

  def loadAllCustodyReBatches(conn: Connection): Either[RejectCode, Vector[CustodyReBatchView]] =
    queryJsonList[CustodyReBatchView](
      conn,
      "SELECT payload_json FROM monarch_rs_custody_rebatch_view ORDER BY rebatch_id ASC",
      Vector.empty
    )

  def getCustodyPool(conn: Connection, poolId: CustodyPoolId): Either[RejectCode, Option[CustodyPoolView]] =
    queryOptionalJson[CustodyPoolView](
      conn,
      "SELECT payload_json FROM monarch_rs_custody_pool_view WHERE pool_id = ?",
      Vector(SqlParam.Str(poolId.value))
    )

  def listCustodyPools(
      conn: Connection,
      boundAreaId: Option[AreaId],
      limit: Int,
      offset: Int
  ): Either[RejectCode, Vector[CustodyPoolView]] = boundAreaId match {
    case Some(areaId) =>
      queryJsonList[CustodyPoolView](
        conn,
        "SELECT payload_json FROM monarch_rs_custody_pool_view WHERE bound_area_id = ? ORDER BY pool_id ASC LIMIT ? OFFSET ?",
        Vector(SqlParam.Str(areaId.value), SqlParam.IntVal(limit), SqlParam.IntVal(offset))
      )
    case None =>
      queryJsonList[CustodyPoolView](
        conn,
        "SELECT payload_json FROM monarch_rs_custody_pool_view ORDER BY pool_id ASC LIMIT ? OFFSET ?",
        Vector(SqlParam.IntVal(limit), SqlParam.IntVal(offset))
      )
  }

  def getDeliveryTransfer(conn: Connection, transferId: TransferId): Either[RejectCode, Option[DeliveryTransferView]] =
    queryOptionalJson[DeliveryTransferView](
      conn,
      "SELECT payload_json FROM monarch_rs_delivery_transfer_view WHERE transfer_id = ?",
      Vector(SqlParam.Str(transferId.value))
    )

  def listDeliveryTransfers(
      conn: Connection,
      workOrderId: Option[WorkOrderId],
      stageFilter: Option[String],
      limit: Int,
      offset: Int
  ): Either[RejectCode, Vector[DeliveryTransferView]] = (workOrderId, stageFilter) match {
    case (Some(woId), Some(stage)) =>
      queryJsonList[DeliveryTransferView](
        conn,
        "SELECT payload_json FROM monarch_rs_delivery_transfer_view WHERE work_order_id = ? AND custody_stage = ? ORDER BY transfer_id ASC LIMIT ? OFFSET ?",
        Vector(SqlParam.Str(woId.value), SqlParam.Str(stage), SqlParam.IntVal(limit), SqlParam.IntVal(offset))
      )
    case (Some(woId), None) =>
      queryJsonList[DeliveryTransferView](
        conn,
        "SELECT payload_json FROM monarch_rs_delivery_transfer_view WHERE work_order_id = ? ORDER BY transfer_id ASC LIMIT ? OFFSET ?",
        Vector(SqlParam.Str(woId.value), SqlParam.IntVal(limit), SqlParam.IntVal(offset))
      )
    case (None, Some(stage)) =>
      queryJsonList[DeliveryTransferView](
        conn,
        "SELECT payload_json FROM monarch_rs_delivery_transfer_view WHERE custody_stage = ? ORDER BY transfer_id ASC LIMIT ? OFFSET ?",
        Vector(SqlParam.Str(stage), SqlParam.IntVal(limit), SqlParam.IntVal(offset))
      )
    case (None, None) =>
      queryJsonList[DeliveryTransferView](
        conn,
        "SELECT payload_json FROM monarch_rs_delivery_transfer_view ORDER BY transfer_id ASC LIMIT ? OFFSET ?",
        Vector(SqlParam.IntVal(limit), SqlParam.IntVal(offset))
      )
  }

  def getCustodyReBatch(conn: Connection, reBatchId: ReBatchId): Either[RejectCode, Option[CustodyReBatchView]] =
    queryOptionalJson[CustodyReBatchView](
      conn,
      "SELECT payload_json FROM monarch_rs_custody_rebatch_view WHERE rebatch_id = ?",
      Vector(SqlParam.Str(reBatchId.value))
    )

  def listCustodyReBatches(
      conn: Connection,
      workOrderId: Option[WorkOrderId],
      limit: Int,
      offset: Int
  ): Either[RejectCode, Vector[CustodyReBatchView]] = workOrderId match {
    case Some(woId) =>
      queryJsonList[CustodyReBatchView](
        conn,
        "SELECT payload_json FROM monarch_rs_custody_rebatch_view WHERE work_order_id = ? ORDER BY rebatch_id ASC LIMIT ? OFFSET ?",
        Vector(SqlParam.Str(woId.value), SqlParam.IntVal(limit), SqlParam.IntVal(offset))
      )
    case None =>
      queryJsonList[CustodyReBatchView](
        conn,
        "SELECT payload_json FROM monarch_rs_custody_rebatch_view ORDER BY rebatch_id ASC LIMIT ? OFFSET ?",
        Vector(SqlParam.IntVal(limit), SqlParam.IntVal(offset))
      )
  }

  def resolveCustodyPatch(queryStore: JdbcReadSideStore, env: ProjectionEnvelope): Option[SsePatchEnvelope] =
    env.aggregateKind match {
      case AggregateKind.CustodyPool =>
        queryStore.getCustodyPool(CustodyPoolId(env.aggregateId)).toOption.flatten.map { pool =>
          SsePatchEnvelope(
            env.globalSeq,
            ReadSideApiConstants.TableCustodyPool,
            pool.poolId.value,
            ReadSideApiConstants.SseOpUpsert,
            SseViewRow.CustodyPoolRow(pool)
          )
        }
      case AggregateKind.DeliveryTransfer =>
        queryStore.getDeliveryTransfer(TransferId(env.aggregateId)).toOption.flatten.map { xfer =>
          SsePatchEnvelope(
            env.globalSeq,
            ReadSideApiConstants.TableDeliveryTransfer,
            xfer.transferId.value,
            ReadSideApiConstants.SseOpUpsert,
            SseViewRow.DeliveryTransferRow(xfer)
          )
        }
      case AggregateKind.CustodyReBatch =>
        queryStore.getCustodyReBatch(ReBatchId(env.aggregateId)).toOption.flatten.map { rb =>
          SsePatchEnvelope(
            env.globalSeq,
            ReadSideApiConstants.TableCustodyReBatch,
            rb.reBatchId.value,
            ReadSideApiConstants.SseOpUpsert,
            SseViewRow.CustodyReBatchRow(rb)
          )
        }
      case AggregateKind.WorkOrder | AggregateKind.Lot | AggregateKind.EquipmentManager | AggregateKind.EquipmentHost |
          AggregateKind.ControlPlane =>
        None
    }
}

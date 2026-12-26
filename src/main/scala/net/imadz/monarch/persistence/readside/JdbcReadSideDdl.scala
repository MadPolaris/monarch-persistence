package net.imadz.monarch.persistence.readside

import net.imadz.monarch.domain.{CoreRejectCodes, RejectCode}

import java.nio.charset.StandardCharsets
import scala.util.{Try, Using}

private[readside] sealed trait ReadSideTable {
  def deleteBySlotSql: String
}

private[readside] object ReadSideTable {
  case object ProjectionMeta extends ReadSideTable {
    val deleteBySlotSql: String = "DELETE FROM monarch_rs_projection_meta WHERE slot_name = ?"
  }
  case object WorkOrderViewTable extends ReadSideTable {
    val deleteBySlotSql: String = "DELETE FROM monarch_rs_work_order_view WHERE slot_name = ?"
  }
  case object LotViewTable extends ReadSideTable {
    val deleteBySlotSql: String = "DELETE FROM monarch_rs_lot_view WHERE slot_name = ?"
  }
  case object ControlPlaneViewTable extends ReadSideTable {
    val deleteBySlotSql: String = "DELETE FROM monarch_rs_control_plane_view WHERE slot_name = ?"
  }
  case object EquipmentAreaViewTable extends ReadSideTable {
    val deleteBySlotSql: String = "DELETE FROM monarch_rs_equipment_area_view WHERE slot_name = ?"
  }
  case object TimelineViewTable extends ReadSideTable {
    val deleteBySlotSql: String = "DELETE FROM monarch_rs_timeline_view WHERE slot_name = ?"
  }
  case object InvariantViolationViewTable extends ReadSideTable {
    val deleteBySlotSql: String = "DELETE FROM monarch_rs_invariant_violation_view WHERE slot_name = ?"
  }
  case object SplitMergeEdgeTable extends ReadSideTable {
    val deleteBySlotSql: String = "DELETE FROM monarch_rs_split_merge_edge WHERE slot_name = ?"
  }
  case object BranchViewTable extends ReadSideTable {
    val deleteBySlotSql: String = "DELETE FROM monarch_rs_branch_view WHERE slot_name = ?"
  }

  val NonTimeline: Vector[ReadSideTable] = Vector(
    ProjectionMeta,
    WorkOrderViewTable,
    LotViewTable,
    ControlPlaneViewTable,
    EquipmentAreaViewTable,
    InvariantViolationViewTable,
    SplitMergeEdgeTable,
    BranchViewTable
  )

  val All: Vector[ReadSideTable] = NonTimeline :+ TimelineViewTable
}

/** Classpath SQL DDL loader for `monarch_rs_*` read tables, `akka-persistence-jdbc` 5.1.0, and `akka-projection-jdbc`
  * 1.2.5 (`R-21` / `R-23`). Keeps raw SQL schema files under `src/main/resources/sql/` with zero embedded DDL magic
  * numbers in Scala code.
  */
private[readside] object JdbcReadSideDdl {
  private val StoreErr: RejectCode = CoreRejectCodes.harmless(ReadSideRejectCodes.StoreFailure)
  private val ReadSideResource: String = "/sql/monarch_readside_schema.sql"
  private val AkkaPersistenceH2Resource: String = "/sql/akka_persistence_h2.sql"
  private val AkkaPersistencePostgresResource: String = "/sql/akka_persistence_postgres.sql"
  private val AkkaProjectionOffsetResource: String = "/sql/akka_projection_offset.sql"

  def readSideStatements(): Either[RejectCode, Vector[String]] =
    loadStatements(ReadSideResource)

  def akkaPersistenceStatements(dialect: JdbcSqlDialect): Either[RejectCode, Vector[String]] = dialect match {
    case JdbcSqlDialect.H2 => loadStatements(AkkaPersistenceH2Resource)
    case JdbcSqlDialect.Postgres => loadStatements(AkkaPersistencePostgresResource)
  }

  def akkaProjectionOffsetStatements(): Either[RejectCode, Vector[String]] =
    loadStatements(AkkaProjectionOffsetResource)

  private def loadStatements(resourcePath: String): Either[RejectCode, Vector[String]] =
    Option(getClass.getResourceAsStream(resourcePath)) match {
      case None => Left(StoreErr)
      case Some(stream) =>
        Try {
          Using.resource(stream) { in =>
            val raw = new String(in.readAllBytes(), StandardCharsets.UTF_8)
            raw.split(";").toVector.map(_.trim).filter(_.nonEmpty)
          }
        }.toEither.left.map(_ => StoreErr)
    }
}

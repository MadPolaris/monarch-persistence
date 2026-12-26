package net.imadz.monarch.persistence.readside

import akka.actor.typed.ActorSystem
import akka.japi.function
import akka.persistence.jdbc.query.scaladsl.JdbcReadJournal
import akka.persistence.query.Offset
import akka.projection.ProjectionId
import akka.projection.eventsourced.EventEnvelope
import akka.projection.eventsourced.scaladsl.EventSourcedProvider
import akka.projection.jdbc.JdbcSession
import akka.projection.jdbc.scaladsl.{JdbcHandler, JdbcProjection}
import akka.projection.scaladsl.{ExactlyOnceProjection, SourceProvider}
import net.imadz.monarch.domain._
import net.imadz.monarch.persistence.controlplane.ControlPlaneEvent
import net.imadz.monarch.persistence.equipment.{EquipmentHostEvent, EquipmentManagerEvent}
import net.imadz.monarch.persistence.lot.LotEvent
import net.imadz.monarch.persistence.workorder.WorkOrderEvent

import java.sql.Connection
import javax.sql.DataSource

/** Standard `akka.projection.jdbc.JdbcSession` backed by a HikariCP / JDBC `DataSource` (H2 PostgreSQL-mode or
  * PostgreSQL, `R-23`). Offset commits (`akka_projection_offset_store`) and `monarch_rs_*` read-table updates execute
  * on the SAME JDBC connection and commit/rollback in ONE ACID transaction.
  */
final class MonarchJdbcSession(dataSource: DataSource) extends JdbcSession {
  private val connection: Connection = {
    val c = dataSource.getConnection()
    c.setAutoCommit(false)
    c
  }

  override def withConnection[Result](func: function.Function[Connection, Result]): Result =
    func.apply(connection)

  override def commit(): Unit =
    connection.commit()

  override def rollback(): Unit =
    connection.rollback()

  override def close(): Unit =
    connection.close()
}

/** Exactly-once `akka-projection-jdbc` `JdbcHandler` consuming real Protobuf-deserialized write-side Event ADTs from
  * `akka-persistence-jdbc` (`JdbcReadJournal`) directly (`R-22` / `R-23`).
  */
final class MonarchJdbcProjectionHandler(
    store: JdbcReadSideStore,
    configuredAreaCapacities: Map[AreaId, Capacity] = Map.empty
) extends JdbcHandler[EventEnvelope[AnyRef], MonarchJdbcSession] {

  override def process(session: MonarchJdbcSession, envelope: EventEnvelope[AnyRef]): Unit = {
    val result: Either[RejectCode, Unit] = session.withConnection { conn =>
      store.loadStateInConnection(conn).flatMap { current =>
        current.lifecycle match {
          case ProjectionLifecycle.Halted(_) | ProjectionLifecycle.Rebuilding(_, _, _, _) =>
            Right(())
          case ProjectionLifecycle.Running =>
            val seeded = seedAreaCapacities(current, envelope.timestamp)
            val adapted = MonarchJdbcProjection.adaptEventEnvelope(seeded, envelope)
            ReadSideFold.ingestEnvelope(seeded, adapted) match {
              case ProjectionOutcome.Rejected(code) =>
                val halted = haltOnProjectionReject(seeded, adapted, code)
                store.saveStateInConnection(conn, halted)
              case ProjectionOutcome.SucceededEmpty(folded) =>
                validateAndSave(conn, folded, envelope.timestamp)
              case ProjectionOutcome.Transitioned(_, _, folded) =>
                validateAndSave(conn, folded, envelope.timestamp)
            }
        }
      }
    }
    result match {
      case Right(()) => ()
      case Left(_) =>
        // Roll back and close the session connection so Akka Projection cannot commit the offset on a failed DB write.
        session.rollback()
        session.close()
    }
  }

  private def haltOnProjectionReject(
      state: ReadSideProjectionState,
      envelope: ProjectionEnvelope,
      code: RejectCode
  ): ReadSideProjectionState = {
    val violation = InvariantViolationView(
      violationId = s"${ReadSideMessages.ViolationIdPrefix}${envelope.globalSeq}-${state.violationCount + 1L}",
      invariantCode = code.businessCode,
      severity = ReadSideConstants.FatalHaltSeverity,
      globalSeq = envelope.globalSeq,
      aggregateType = envelope.aggregateType,
      aggregateId = envelope.aggregateId,
      expectedFormula = ReadSideMessages.FormulaEventRegistered,
      actualValuesJson = s"""{"rejectCode":${ReadSideJsonCodecs.jsonEscape(code.businessCode)}}""",
      detectedAtMillis = envelope.occurredAtMillis,
      projectionHalted = true
    )
    state.copy(
      lifecycle = ProjectionLifecycle.Halted(HaltCause.InvariantViolation),
      journalCursor = JournalCursorStatus.Lagging,
      violations = state.violations :+ violation
    )
  }

  private def seedAreaCapacities(
      state: ReadSideProjectionState,
      atMillis: Long
  ): ReadSideProjectionState =
    configuredAreaCapacities.foldLeft(state) { case (acc, (areaId, cap)) =>
      ReadSideFold.seedAreaCapacity(acc, areaId, cap, atMillis)
    }

  private def validateAndSave(
      conn: Connection,
      folded: ReadSideProjectionState,
      detectedAtMillis: Long
  ): Either[RejectCode, Unit] =
    folded.lifecycle match {
      case ProjectionLifecycle.Running =>
        InvariantValidator.validate(folded, InvariantCheckWitness.Clean, detectedAtMillis) match {
          case ProjectionOutcome.SucceededEmpty(next) => store.saveStateInConnection(conn, next)
          case ProjectionOutcome.Transitioned(_, _, next) => store.saveStateInConnection(conn, next)
          case ProjectionOutcome.Rejected(code) => Left(code)
        }
      case ProjectionLifecycle.Halted(_) | ProjectionLifecycle.Rebuilding(_, _, _, _) =>
        store.saveStateInConnection(conn, folded)
    }
}

/** Factory wiring real `akka-persistence-jdbc` (`JdbcReadJournal`) → `akka-projection-eventsourced`
  * (`EventSourcedProvider.eventsByTag`) → `akka-projection-jdbc` (`JdbcProjection.exactlyOnce`) → `JdbcReadSideStore`
  * (`R-22` / `R-23`).
  */
object MonarchJdbcProjection {
  val DefaultProjectionName: String = "monarch-readside-projection"

  /** Builds an official `JdbcProjection.exactlyOnce` streaming tagged Protobuf events from `JdbcReadJournal`. */
  def exactlyOnce(
      system: ActorSystem[_],
      dataSource: DataSource,
      store: JdbcReadSideStore,
      tag: String = MonarchProjectionTags.ReadSide,
      projectionName: String = DefaultProjectionName,
      configuredAreaCapacities: Map[AreaId, Capacity] = Map.empty
  ): ExactlyOnceProjection[Offset, EventEnvelope[AnyRef]] = {
    val sourceProvider: SourceProvider[Offset, EventEnvelope[AnyRef]] =
      EventSourcedProvider.eventsByTag[AnyRef](
        system = system,
        readJournalPluginId = JdbcReadJournal.Identifier,
        tag = tag
      )
    JdbcProjection.exactlyOnce(
      projectionId = ProjectionId(projectionName, tag),
      sourceProvider = sourceProvider,
      sessionFactory = () => new MonarchJdbcSession(dataSource),
      handler = () => new MonarchJdbcProjectionHandler(store, configuredAreaCapacities)
    )(system)
  }

  /** Adapts a real `akka.projection.eventsourced.EventEnvelope[AnyRef]` into a typed `ProjectionEnvelope` wrapping the
    * canonical Protobuf write-side Event ADT directly (zero mirror event layer, fail-closed `Unknown` on unrecognized
    * events).
    */
  def adaptEventEnvelope(
      state: ReadSideProjectionState,
      envelope: EventEnvelope[AnyRef]
  ): ProjectionEnvelope = {
    val nextGlobalSeq = state.lastGlobalSeq + 1L
    val pid = envelope.persistenceId
    val seqNr = envelope.sequenceNr
    envelope.event match {
      case woEv: WorkOrderEvent =>
        val woId = WorkOrderId(stripPrefix(pid, MonarchProjectionTags.WorkOrderPrefix))
        JournalEnvelopeAdapter.fromWorkOrderEvent(nextGlobalSeq, pid, seqNr, woId, woEv)
      case lotEv: LotEvent =>
        val origId = OriginalLotId(stripPrefix(pid, MonarchProjectionTags.LotPrefix))
        val woId = resolveLotWorkOrderId(state, origId, lotEv)
        JournalEnvelopeAdapter.fromLotEvent(nextGlobalSeq, pid, seqNr, woId, origId, lotEv)
      case areaEv: EquipmentManagerEvent =>
        val areaId = AreaId(stripPrefix(pid, MonarchProjectionTags.EquipmentManagerPrefix))
        val corrId = resolveAreaCorrelationId(areaId, areaEv)
        JournalEnvelopeAdapter.fromEquipmentManagerEvent(nextGlobalSeq, pid, seqNr, areaId, corrId, areaEv)
      case hostEv: EquipmentHostEvent =>
        val (areaId, eqId) = parseHostIds(pid)
        val corrId = resolveHostCorrelationId(eqId, hostEv)
        JournalEnvelopeAdapter.fromEquipmentHostEvent(nextGlobalSeq, pid, seqNr, areaId, eqId, corrId, hostEv)
      case cpEv: ControlPlaneEvent =>
        val cpId = stripPrefix(pid, MonarchProjectionTags.ControlPlanePrefix)
        JournalEnvelopeAdapter.fromControlPlaneEvent(nextGlobalSeq, pid, seqNr, cpId, cpEv)
      case other =>
        ProjectionEnvelope(
          globalSeq = nextGlobalSeq,
          persistenceId = pid,
          sequenceNr = seqNr,
          correlationId = pid,
          aggregateKind = AggregateKind.ControlPlane,
          aggregateId = pid,
          schemaVersion = ReadSideConstants.SupportedSchemaVersion,
          occurredAtMillis = if (envelope.timestamp > 0L) envelope.timestamp else 1L,
          operatorId = None,
          reason = None,
          payload = JournalEventPayload.Unknown(other.getClass.getName, ReadSideConstants.SupportedSchemaVersion)
        )
    }
  }

  private def stripPrefix(persistenceId: String, prefix: String): String =
    if (persistenceId.startsWith(prefix)) persistenceId.substring(prefix.length)
    else persistenceId

  private def parseHostIds(persistenceId: String): (AreaId, EquipmentId) = {
    val raw = stripPrefix(persistenceId, MonarchProjectionTags.EquipmentHostPrefix)
    val sep = raw.indexOf('|')
    if (sep >= 0) (AreaId(raw.substring(0, sep)), EquipmentId(raw.substring(sep + 1)))
    else (AreaId(""), EquipmentId(raw))
  }

  private def resolveLotWorkOrderId(
      state: ReadSideProjectionState,
      origId: OriginalLotId,
      event: LotEvent
  ): WorkOrderId = event match {
    case init: LotEvent.LotInitialized => init.workOrderId
    case _ =>
      state.lots.get(origId) match {
        case Some(lot) => lot.workOrderId
        case None => WorkOrderId("")
      }
  }

  private def resolveAreaCorrelationId(areaId: AreaId, event: EquipmentManagerEvent): String = event match {
    case ev: EquipmentManagerEvent.AreaBatchRegistered => ev.entry.workOrderId.value
    case ev: EquipmentManagerEvent.AreaBatchPulled => ev.workOrderId.value
    case ev: EquipmentManagerEvent.AreaGroupingLoaded =>
      ev.workOrderIds.headOption match {
        case Some(w) => w.value
        case None => areaId.value
      }
    case _ => areaId.value
  }

  private def resolveHostCorrelationId(eqId: EquipmentId, event: EquipmentHostEvent): String = event match {
    case ev: EquipmentHostEvent.PrepareRequested if ev.workOrderId.value.trim.nonEmpty => ev.workOrderId.value
    case _ => eqId.value
  }
}

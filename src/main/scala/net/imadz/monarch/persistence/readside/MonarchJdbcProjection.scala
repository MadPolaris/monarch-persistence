package net.imadz.monarch.persistence.readside

import akka.actor.typed.ActorSystem
import akka.japi.function
import akka.persistence.jdbc.query.scaladsl.JdbcReadJournal
import akka.persistence.query.{Offset, Sequence}
import akka.projection.{HandlerRecoveryStrategy, ProjectionId}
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
import scala.util.control.NoStackTrace

/** Typed framework-boundary abort exception passed to `akka-projection-jdbc`'s `JdbcSessionUtil` so the framework
  * itself executes `session.rollback()` + `session.close()` and stops via `HandlerRecoveryStrategy.fail` without
  * advancing `akka_projection_offset_store`.
  */
final case class MonarchProjectionAbortException(code: RejectCode)
    extends RuntimeException(code.businessCode)
    with NoStackTrace

/** Standard `akka.projection.jdbc.JdbcSession` backed by a dedicated projection HikariCP `DataSource` (PostgreSQL
  * production / H2 PostgreSQL-mode fast local, `R-23`). Transaction commit, rollback, close, and
  * `akka_projection_offset_store` updates are owned 100% by `akka-projection-jdbc`.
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

private[readside] sealed trait HandlerFailure
private[readside] object HandlerFailure {
  final case class RollbackOnly(code: RejectCode) extends HandlerFailure
  final case class HaltAndRollback(code: RejectCode, haltedState: ReadSideProjectionState) extends HandlerFailure
}

/** Pure Akka Projection JDBC `JdbcHandler` (`R-22` / `R-23`):
  *   - Sole responsibility: pure event fold (`ReadSideFold` + `InvariantValidator`) + slot-scoped read-table CRUD
  *     inside Akka's `JdbcSession` transaction.
  *   - Offset management, commit, rollback, and fail-closed recovery stop are owned 100% by `akka-projection-jdbc`
  *     (`JdbcProjection.exactlyOnce` + `HandlerRecoveryStrategy.fail`).
  *   - Never advances `akka_projection_offset_store` while `Halted` or `Rebuilding`, or on any
  *     invariant/unknown-event/storage failure.
  */
final class MonarchJdbcProjectionHandler(
    store: JdbcReadSideStore,
    targetSlot: BlueGreenSlot = BlueGreenSlot.Blue,
    configuredAreaCapacities: Map[AreaId, Capacity] = Map.empty,
    afterSaveInTx: Option[(Connection, ProjectionEnvelope) => Either[RejectCode, Unit]] = None
) extends JdbcHandler[EventEnvelope[AnyRef], MonarchJdbcSession] {

  private val AlreadyHaltedErr: RejectCode = CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionHalted)
  private val RebuildingErr: RejectCode = CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionRebuilding)
  private val InvariantHaltErr: RejectCode = CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionHalted)

  override def process(session: MonarchJdbcSession, envelope: EventEnvelope[AnyRef]): Unit = {
    val outcome: Either[HandlerFailure, Unit] = session.withConnection { conn =>
      store.loadStateForSlotInConnection(conn, targetSlot).left.map(HandlerFailure.RollbackOnly.apply).flatMap {
        current =>
          current.lifecycle match {
            case ProjectionLifecycle.Halted(_) =>
              Left(HandlerFailure.RollbackOnly(AlreadyHaltedErr))
            case ProjectionLifecycle.Rebuilding(_, _, _, _) =>
              Left(HandlerFailure.RollbackOnly(RebuildingErr))
            case ProjectionLifecycle.Running =>
              processRunningEvent(conn, current, envelope)
          }
      }
    }
    outcome match {
      case Right(()) => ()
      case Left(HandlerFailure.HaltAndRollback(code, haltedState)) =>
        // Persist Halted + InvariantViolationView audit on its own connection BEFORE aborting Akka's TX so
        // /monitor/violations sees the breach while akka_projection_offset_store rolls back cleanly to prior offset.
        val _ = store.saveStateForSlot(targetSlot, haltedState)
        abortTransactionForAkka(code)
      case Left(HandlerFailure.RollbackOnly(code)) =>
        abortTransactionForAkka(code)
    }
  }

  private def processRunningEvent(
      conn: Connection,
      current: ReadSideProjectionState,
      envelope: EventEnvelope[AnyRef]
  ): Either[HandlerFailure, Unit] = {
    val seeded = seedAreaCapacities(current, envelope.timestamp)
    MonarchJdbcProjection
      .adaptEventEnvelope(seeded, envelope)
      .left
      .map(HandlerFailure.RollbackOnly.apply)
      .flatMap { adapted =>
        foldAndValidate(seeded, adapted, envelope.timestamp).flatMap { nextState =>
          store
            .saveStateForSlotInConnection(conn, targetSlot, nextState)
            .flatMap { _ =>
              afterSaveInTx match {
                case Some(hook) => hook(conn, adapted)
                case None => Right(())
              }
            }
            .left
            .map(HandlerFailure.RollbackOnly.apply)
        }
      }
  }

  private def foldAndValidate(
      seeded: ReadSideProjectionState,
      adapted: ProjectionEnvelope,
      detectedAtMillis: Long
  ): Either[HandlerFailure, ReadSideProjectionState] =
    ReadSideFold.ingestJournalOffsetEnvelope(seeded, adapted) match {
      case ProjectionOutcome.Rejected(code) =>
        Left(HandlerFailure.HaltAndRollback(code, buildHaltedAuditState(seeded, adapted, code)))
      case ProjectionOutcome.SucceededEmpty(folded) =>
        checkInvariantsOrHalt(seeded, folded, detectedAtMillis)
      case ProjectionOutcome.Transitioned(_, _, folded) =>
        checkInvariantsOrHalt(seeded, folded, detectedAtMillis)
    }

  private def checkInvariantsOrHalt(
      prior: ReadSideProjectionState,
      folded: ReadSideProjectionState,
      detectedAtMillis: Long
  ): Either[HandlerFailure, ReadSideProjectionState] =
    folded.lifecycle match {
      case ProjectionLifecycle.Halted(_) =>
        val audit = prior.copy(
          lifecycle = folded.lifecycle,
          journalCursor = JournalCursorStatus.Lagging,
          violations = folded.violations
        )
        Left(HandlerFailure.HaltAndRollback(InvariantHaltErr, audit))
      case ProjectionLifecycle.Rebuilding(_, _, _, _) =>
        Left(HandlerFailure.RollbackOnly(RebuildingErr))
      case ProjectionLifecycle.Running =>
        InvariantValidator.validate(folded, InvariantCheckWitness.Clean, detectedAtMillis) match {
          case ProjectionOutcome.SucceededEmpty(next) => Right(next)
          case ProjectionOutcome.Transitioned(_, _, next) =>
            next.lifecycle match {
              case ProjectionLifecycle.Halted(_) =>
                val audit = prior.copy(
                  lifecycle = next.lifecycle,
                  journalCursor = JournalCursorStatus.Lagging,
                  violations = next.violations
                )
                Left(HandlerFailure.HaltAndRollback(InvariantHaltErr, audit))
              case _ => Right(next)
            }
          case ProjectionOutcome.Rejected(code) => Left(HandlerFailure.RollbackOnly(code))
        }
    }

  private def seedAreaCapacities(
      state: ReadSideProjectionState,
      atMillis: Long
  ): ReadSideProjectionState =
    configuredAreaCapacities.foldLeft(state) { case (acc, (areaId, cap)) =>
      ReadSideFold.seedAreaCapacity(acc, areaId, cap, atMillis)
    }

  private def buildHaltedAuditState(
      prior: ReadSideProjectionState,
      envelope: ProjectionEnvelope,
      code: RejectCode
  ): ReadSideProjectionState = {
    val violation = InvariantViolationView(
      violationId = s"${ReadSideMessages.ViolationIdPrefix}${envelope.globalSeq}-${prior.violationCount + 1L}",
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
    prior.copy(
      lifecycle = ProjectionLifecycle.Halted(HaltCause.InvariantViolation),
      journalCursor = JournalCursorStatus.Lagging,
      violations = prior.violations :+ violation
    )
  }

  // Akka Projection JDBC `JdbcHandler.process: Unit` requires throwing to trigger `JdbcSessionUtil` rollback + `HandlerRecoveryStrategy.fail`.
  // scalafix:off DisableSyntax.throw
  private def abortTransactionForAkka(code: RejectCode): Unit =
    throw MonarchProjectionAbortException(code)
  // scalafix:on DisableSyntax.throw
}

/** Sole production projection factory wiring real `akka-persistence-jdbc` (`JdbcReadJournal`) →
  * `akka-projection-eventsourced` (`EventSourcedProvider.eventsByTag`) → `akka-projection-jdbc`
  * (`JdbcProjection.exactlyOnce`) → `JdbcReadSideStore` (`R-22` / `R-23`).
  *
  * Each Blue/Green slot runs as an independent standard Akka Projection identified by
  * `projectionId(slot, tag, projectionName)` so Akka owns 100% of offset persistence, replay, and ACID transactions.
  */
object MonarchJdbcProjection {
  val DefaultProjectionName: String = "monarch-readside-projection"

  /** Slot-isolated `ProjectionId` so Blue and Green slots never share or race on `akka_projection_offset_store`. */
  def projectionId(
      slot: BlueGreenSlot,
      tag: String = MonarchProjectionTags.ReadSide,
      projectionName: String = DefaultProjectionName
  ): ProjectionId =
    ProjectionId(projectionName, s"$tag:${slot.name}")

  /** Builds the sole production `JdbcProjection.exactlyOnce` targeting `targetSlot` with fail-closed recovery. */
  def exactlyOnce(
      system: ActorSystem[_],
      dataSource: DataSource,
      store: JdbcReadSideStore,
      targetSlot: BlueGreenSlot = BlueGreenSlot.Blue,
      tag: String = MonarchProjectionTags.ReadSide,
      projectionName: String = DefaultProjectionName,
      configuredAreaCapacities: Map[AreaId, Capacity] = Map.empty,
      afterSaveInTx: Option[(Connection, ProjectionEnvelope) => Either[RejectCode, Unit]] = None
  ): ExactlyOnceProjection[Offset, EventEnvelope[AnyRef]] = {
    val sourceProvider: SourceProvider[Offset, EventEnvelope[AnyRef]] =
      EventSourcedProvider.eventsByTag[AnyRef](
        system = system,
        readJournalPluginId = JdbcReadJournal.Identifier,
        tag = tag
      )
    JdbcProjection
      .exactlyOnce(
        projectionId = projectionId(targetSlot, tag, projectionName),
        sourceProvider = sourceProvider,
        sessionFactory = () => new MonarchJdbcSession(dataSource),
        handler = () => new MonarchJdbcProjectionHandler(store, targetSlot, configuredAreaCapacities, afterSaveInTx)
      )(system)
      .withRecoveryStrategy(HandlerRecoveryStrategy.fail)
  }

  /** Extracts the real Akka Persistence JDBC `Sequence(ordering)` offset (zero synthetic sequence counter). */
  def extractSequenceOffset(offset: Offset): Either[RejectCode, Long] = offset match {
    case Sequence(value) if value > 0L => Right(value)
    case _ => Left(CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionInvalidGlobalSeq))
  }

  /** Adapts a real `akka.projection.eventsourced.EventEnvelope[AnyRef]` into a typed `ProjectionEnvelope` using Akka's
    * real `Sequence(ordering)` offset as `globalSeq` (zero mirror event layer, zero synthetic watermark).
    */
  def adaptEventEnvelope(
      state: ReadSideProjectionState,
      envelope: EventEnvelope[AnyRef]
  ): Either[RejectCode, ProjectionEnvelope] =
    extractSequenceOffset(envelope.offset).map { ordering =>
      adaptWithOrdering(
        state,
        ordering,
        envelope.persistenceId,
        envelope.sequenceNr,
        envelope.timestamp,
        envelope.event
      )
    }

  private def adaptWithOrdering(
      state: ReadSideProjectionState,
      ordering: Long,
      pid: String,
      seqNr: Long,
      timestamp: Long,
      event: AnyRef
  ): ProjectionEnvelope = event match {
    case woEv: WorkOrderEvent =>
      val woId = WorkOrderId(stripPrefix(pid, MonarchProjectionTags.WorkOrderPrefix))
      JournalEnvelopeAdapter.fromWorkOrderEvent(ordering, pid, seqNr, woId, woEv)
    case lotEv: LotEvent =>
      val origId = OriginalLotId(stripPrefix(pid, MonarchProjectionTags.LotPrefix))
      val woId = resolveLotWorkOrderId(state, origId, lotEv)
      JournalEnvelopeAdapter.fromLotEvent(ordering, pid, seqNr, woId, origId, lotEv)
    case areaEv: EquipmentManagerEvent =>
      val areaId = AreaId(stripPrefix(pid, MonarchProjectionTags.EquipmentManagerPrefix))
      val corrId = resolveAreaCorrelationId(areaId, areaEv)
      JournalEnvelopeAdapter.fromEquipmentManagerEvent(ordering, pid, seqNr, areaId, corrId, areaEv)
    case hostEv: EquipmentHostEvent =>
      val (areaId, eqId) = parseHostIds(pid)
      val corrId = resolveHostCorrelationId(eqId, hostEv)
      JournalEnvelopeAdapter.fromEquipmentHostEvent(ordering, pid, seqNr, areaId, eqId, corrId, hostEv)
    case cpEv: ControlPlaneEvent =>
      val cpId = stripPrefix(pid, MonarchProjectionTags.ControlPlanePrefix)
      JournalEnvelopeAdapter.fromControlPlaneEvent(ordering, pid, seqNr, cpId, cpEv)
    case other =>
      ProjectionEnvelope(
        globalSeq = ordering,
        persistenceId = pid,
        sequenceNr = seqNr,
        correlationId = pid,
        aggregateKind = AggregateKind.ControlPlane,
        aggregateId = pid,
        schemaVersion = ReadSideConstants.SupportedSchemaVersion,
        occurredAtMillis = if (timestamp > 0L) timestamp else 1L,
        operatorId = None,
        reason = None,
        payload = JournalEventPayload.Unknown(other.getClass.getName, ReadSideConstants.SupportedSchemaVersion)
      )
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

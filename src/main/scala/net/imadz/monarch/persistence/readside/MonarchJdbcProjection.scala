package net.imadz.monarch.persistence.readside

import akka.actor.typed.ActorSystem
import akka.japi.function
import akka.persistence.jdbc.query.scaladsl.JdbcReadJournal
import akka.persistence.query.{NoOffset, Offset, PersistenceQuery, Sequence}
import akka.projection.ProjectionId
import akka.projection.eventsourced.EventEnvelope
import akka.projection.eventsourced.scaladsl.EventSourcedProvider
import akka.projection.jdbc.JdbcSession
import akka.projection.jdbc.scaladsl.{JdbcHandler, JdbcProjection}
import akka.projection.scaladsl.{ExactlyOnceProjection, SourceProvider}
import akka.stream.scaladsl.Sink
import net.imadz.monarch.domain._
import net.imadz.monarch.persistence.controlplane.ControlPlaneEvent
import net.imadz.monarch.persistence.equipment.{EquipmentHostEvent, EquipmentManagerEvent}
import net.imadz.monarch.persistence.lot.LotEvent
import net.imadz.monarch.persistence.workorder.WorkOrderEvent

import java.sql.Connection
import javax.sql.DataSource
import scala.concurrent.{ExecutionContext, Future}

/** Standard `akka.projection.jdbc.JdbcSession` backed by a dedicated projection HikariCP `DataSource` (PostgreSQL
  * production / H2 PostgreSQL-mode fast local, `R-23`). Offset commits (`akka_projection_offset_store`) and
  * `monarch_rs_*` read-table updates execute on the SAME JDBC connection and commit/rollback in ONE ACID transaction.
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

/** Sole production `akka-projection-jdbc` `JdbcHandler` consuming real Protobuf-deserialized write-side Event ADTs from
  * `akka-persistence-jdbc` (`JdbcReadJournal`) directly (`R-22` / `R-23`). Uses Akka's real `Sequence(ordering)` offset
  * as the single watermark (zero synthetic `lastGlobalSeq + 1` counter).
  */
final class MonarchJdbcProjectionHandler(
    store: JdbcReadSideStore,
    configuredAreaCapacities: Map[AreaId, Capacity] = Map.empty,
    afterSaveInTx: Option[(Connection, ProjectionEnvelope) => Either[RejectCode, Unit]] = None
) extends JdbcHandler[EventEnvelope[AnyRef], MonarchJdbcSession] {

  override def process(session: MonarchJdbcSession, envelope: EventEnvelope[AnyRef]): Unit = {
    val result: Either[RejectCode, Unit] = session.withConnection { conn =>
      store.loadStateInConnection(conn).flatMap { current =>
        current.lifecycle match {
          case ProjectionLifecycle.Halted(_) | ProjectionLifecycle.Rebuilding(_, _, _, _) =>
            Right(())
          case ProjectionLifecycle.Running =>
            val seeded = seedAreaCapacities(current, envelope.timestamp)
            MonarchJdbcProjection.adaptEventEnvelope(seeded, envelope).flatMap { adapted =>
              val persisted = ReadSideFold.ingestJournalOffsetEnvelope(seeded, adapted) match {
                case ProjectionOutcome.Rejected(code) =>
                  val halted = haltOnProjectionReject(seeded, adapted, code)
                  store.saveStateInConnection(conn, halted)
                case ProjectionOutcome.SucceededEmpty(folded) =>
                  validateAndSave(conn, folded, envelope.timestamp)
                case ProjectionOutcome.Transitioned(_, _, folded) =>
                  validateAndSave(conn, folded, envelope.timestamp)
              }
              persisted.flatMap { _ =>
                afterSaveInTx match {
                  case Some(hook) => hook(conn, adapted)
                  case None => Right(())
                }
              }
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
}

/** Sole production projection factory & Blue-Green journal rebuilder wiring real `akka-persistence-jdbc`
  * (`JdbcReadJournal`) → `akka-projection-eventsourced` (`EventSourcedProvider.eventsByTag`) → `akka-projection-jdbc`
  * (`JdbcProjection.exactlyOnce`) → `JdbcReadSideStore` (`R-22` / `R-23`).
  */
object MonarchJdbcProjection {
  val DefaultProjectionName: String = "monarch-readside-projection"

  /** Builds the sole production `JdbcProjection.exactlyOnce` streaming tagged Protobuf events from `JdbcReadJournal`.
    */
  def exactlyOnce(
      system: ActorSystem[_],
      dataSource: DataSource,
      store: JdbcReadSideStore,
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
    JdbcProjection.exactlyOnce(
      projectionId = ProjectionId(projectionName, tag),
      sourceProvider = sourceProvider,
      sessionFactory = () => new MonarchJdbcSession(dataSource),
      handler = () => new MonarchJdbcProjectionHandler(store, configuredAreaCapacities, afterSaveInTx)
    )(system)
  }

  /** Audited Blue-Green rebuild directly from real `JdbcReadJournal.currentEventsByTag`:
    *   1. Marks active slot `Rebuilding` (live readers continue reading the active slot uninterrupted with honest
    *      `ReadSideServingStatus(servingSlot = oldSlot, rebuildTargetSlot = Some(shadowSlot))`),
    *   2. Clears shadow slot tables BEFORE replay (`prepareShadowSlot`),
    *   3. Streams all committed tagged events from `NoOffset` into shadow state using real Akka `Sequence(ordering)`
    *      offsets and validates `I-1..I-10` on every event,
    *   4. Persists & verifies shadow slot, then atomically flips `monarch_rs_active_slot` AND updates
    *      `akka_projection_offset_store` in ONE ACID JDBC transaction.
    */
  def rebuildBlueGreenFromJournal(
      system: ActorSystem[_],
      store: JdbcReadSideStore,
      operatorId: String,
      reason: String,
      nowMillis: Long,
      tag: String = MonarchProjectionTags.ReadSide,
      projectionName: String = DefaultProjectionName,
      configuredAreaCapacities: Map[AreaId, Capacity] = Map.empty,
      onShadowPrepared: Option[ReadSideServingStatus => Unit] = None
  ): Future[Either[RejectCode, ReadSideProjectionState]] = {
    implicit val ec: ExecutionContext = system.executionContext
    val startAttempt = for {
      current <- store.loadState()
      started <- extractOutcome(
        ReadSideFold.rebuildBlueGreen(current, RebuildBlueGreenAction.Start(operatorId, reason))
      )
      _ <- store.saveState(started)
      shadowSlot <- store.prepareShadowSlot()
      status <- store.servingStatus()
    } yield (current, started, shadowSlot, status)

    startAttempt match {
      case Left(err) => Future.successful(Left(err))
      case Right((previous, started, shadowSlot, statusDuringRebuild)) =>
        onShadowPrepared.foreach(_.apply(statusDuringRebuild))
        val readJournal = PersistenceQuery(system).readJournalFor[JdbcReadJournal](JdbcReadJournal.Identifier)
        val initialShadow = seedShadowBase(shadowSlot, previous.areas, configuredAreaCapacities, nowMillis)
        readJournal
          .currentEventsByTag(tag, NoOffset)
          .runWith(Sink.seq)(akka.stream.SystemMaterializer(system).materializer)
          .map { rawEnvelopes =>
            val replayedEither = replayJournalEnvelopes(initialShadow, rawEnvelopes, nowMillis)
            finishBlueGreenSwap(
              store = store,
              previous = previous,
              started = started,
              replayedEither = replayedEither,
              projectionName = projectionName,
              projectionKey = tag,
              nowMillis = nowMillis
            )
          }
    }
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

  private def replayJournalEnvelopes(
      initial: ReadSideProjectionState,
      rawEnvelopes: Seq[akka.persistence.query.EventEnvelope],
      nowMillis: Long
  ): Either[RejectCode, ReadSideProjectionState] =
    rawEnvelopes.foldLeft[Either[RejectCode, ReadSideProjectionState]](Right(initial)) { (accEither, qEnv) =>
      accEither.flatMap { st =>
        st.lifecycle match {
          case ProjectionLifecycle.Running =>
            extractSequenceOffset(qEnv.offset).flatMap { ordering =>
              val eventRef: AnyRef = qEnv.event match {
                case r: AnyRef => r
                case primitive => primitive.toString
              }
              val adapted =
                adaptWithOrdering(st, ordering, qEnv.persistenceId, qEnv.sequenceNr, qEnv.timestamp, eventRef)
              extractOutcome(ReadSideFold.ingestJournalOffsetEnvelope(st, adapted)).flatMap { folded =>
                if (folded.lifecycle == ProjectionLifecycle.Running)
                  extractOutcome(InvariantValidator.validate(folded, InvariantCheckWitness.Clean, nowMillis))
                else Right(folded)
              }
            }
          case ProjectionLifecycle.Halted(_) | ProjectionLifecycle.Rebuilding(_, _, _, _) =>
            Right(st)
        }
      }
    }

  private def finishBlueGreenSwap(
      store: JdbcReadSideStore,
      previous: ReadSideProjectionState,
      started: ReadSideProjectionState,
      replayedEither: Either[RejectCode, ReadSideProjectionState],
      projectionName: String,
      projectionKey: String,
      nowMillis: Long
  ): Either[RejectCode, ReadSideProjectionState] = {
    val swapAttempt = for {
      replayed <- replayedEither
      _ <- store.writeShadowState(replayed)
      spiOk <- store.verifyShadowSlot()
      healthy = spiOk && replayed.lifecycle == ProjectionLifecycle.Running && InvariantValidator
        .findFirstBreach(replayed)
        .isEmpty
      marked <- extractOutcome(ReadSideFold.rebuildBlueGreen(started, RebuildBlueGreenAction.MarkShadowReady(healthy)))
      _ <- store.commitBlueGreenSwapWithOffset(projectionName, projectionKey, replayed.lastGlobalSeq, nowMillis)
      swapped <- extractOutcome(ReadSideFold.rebuildBlueGreen(marked, RebuildBlueGreenAction.CommitSwap))
      finalState = replayed.copy(
        lifecycle = swapped.lifecycle,
        activeSlot = swapped.activeSlot,
        journalCursor = swapped.journalCursor
      )
      _ <- store.saveState(finalState)
    } yield finalState

    swapAttempt match {
      case ok @ Right(_) => ok
      case Left(err) =>
        if (store.activeSlot == previous.activeSlot) {
          val _ = store.discardShadowSlot()
          val _ = store.saveState(previous)
        }
        Left(err)
    }
  }

  private def seedShadowBase(
      shadowSlot: BlueGreenSlot,
      previousAreas: Map[AreaId, EquipmentAreaView],
      configuredAreaCapacities: Map[AreaId, Capacity],
      nowMillis: Long
  ): ReadSideProjectionState = {
    val preserved = previousAreas.collect {
      case (areaId, prev) if prev.maxItems > 0L && prev.maxBytes > 0L =>
        areaId -> EquipmentAreaView(
          areaId = areaId,
          maxItems = prev.maxItems,
          maxBytes = prev.maxBytes,
          maxBatchItems = prev.maxBatchItems,
          maxConcurrentBatches = prev.maxConcurrentBatches,
          allocatedItems = 0L,
          queuedItems = 0L,
          inFlightItems = 0L,
          usedBytes = 0L,
          queuedBatches = Vector.empty,
          units = Vector.empty,
          updatedAtMillis = nowMillis,
          lastGlobalSeq = 0L
        )
    }
    configuredAreaCapacities.foldLeft(
      ReadSideProjectionState(activeSlot = shadowSlot, journalCursor = JournalCursorStatus.Lagging, areas = preserved)
    ) { case (acc, (areaId, cap)) =>
      ReadSideFold.seedAreaCapacity(acc, areaId, cap, nowMillis)
    }
  }

  private def extractOutcome(outcome: ProjectionOutcome): Either[RejectCode, ReadSideProjectionState] = outcome match {
    case ProjectionOutcome.SucceededEmpty(next) => Right(next)
    case ProjectionOutcome.Transitioned(_, _, next) => Right(next)
    case ProjectionOutcome.Rejected(code) => Left(code)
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

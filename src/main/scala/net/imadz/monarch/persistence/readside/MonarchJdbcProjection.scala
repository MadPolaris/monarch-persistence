package net.imadz.monarch.persistence.readside

import akka.{Done, NotUsed}
import akka.actor.typed.{ActorSystem, Behavior, Terminated}
import akka.actor.typed.scaladsl.Behaviors
import akka.japi.function
import akka.persistence.jdbc.query.scaladsl.JdbcReadJournal
import akka.persistence.query.{NoOffset, Offset, Sequence}
import akka.projection.{HandlerRecoveryStrategy, ProjectionBehavior, ProjectionId}
import akka.projection.eventsourced.EventEnvelope
import akka.projection.eventsourced.scaladsl.EventSourcedProvider
import akka.projection.jdbc.JdbcSession
import akka.projection.jdbc.scaladsl.{JdbcHandler, JdbcProjection}
import akka.projection.scaladsl.{ExactlyOnceProjection, ProjectionManagement, SourceProvider}
import akka.stream.scaladsl.Source
import net.imadz.monarch.domain._
import net.imadz.monarch.persistence.controlplane.ControlPlaneEvent
import net.imadz.monarch.persistence.custody.{
  CustodyPoolEvent,
  CustodyPoolId,
  CustodyReBatchEvent,
  DeliveryTransferEvent,
  ReBatchId,
  TransferId
}
import net.imadz.monarch.persistence.equipment.{EquipmentHostEvent, EquipmentManagerEvent}
import net.imadz.monarch.persistence.lot.LotEvent
import net.imadz.monarch.persistence.workorder.WorkOrderEvent
import org.slf4j.LoggerFactory

import java.sql.Connection
import java.util.UUID
import java.util.concurrent.atomic.{AtomicBoolean, AtomicReference}
import javax.sql.DataSource
import scala.concurrent.{Future, Promise}
import scala.util.Try
import scala.util.control.{NonFatal, NoStackTrace}

/** Typed framework-boundary abort exception passed to `akka-projection-jdbc`'s `JdbcSessionUtil` so the framework
  * itself executes `session.rollback()` + `session.close()` and stops via `HandlerRecoveryStrategy.fail` without
  * advancing `akka_projection_offset_store`.
  */
final case class MonarchProjectionAbortException(code: RejectCode)
    extends RuntimeException(code.businessCode)
    with NoStackTrace

private[readside] object MonarchProjectionAbortException {
  // Akka Projection JDBC `JdbcHandler.process: Unit` / `JdbcSession.close: Unit` require throwing to trigger
  // `JdbcSessionUtil` rollback + `HandlerRecoveryStrategy.fail` without swallowing errors.
  // scalafix:off DisableSyntax.throw
  def raise(code: RejectCode): Unit =
    throw MonarchProjectionAbortException(code)
  // scalafix:on DisableSyntax.throw
}

/** Standard `akka.projection.jdbc.JdbcSession` backed by a dedicated projection HikariCP `DataSource` (PostgreSQL
  * production / H2 PostgreSQL-mode fast local, `R-23`). Transaction commit, rollback, close, and
  * `akka_projection_offset_store` updates are owned 100% by `akka-projection-jdbc`.
  *
  * Deferred post-rollback halt audits run strictly inside `close()` AFTER `connection.close()` has released the
  * HikariCP connection back to the pool, preventing self-deadlock even when `jdbcPoolMaxSize == 1`.
  */
final class MonarchJdbcSession(dataSource: DataSource) extends JdbcSession {
  private val connection: Connection = {
    val c = dataSource.getConnection()
    val configured = new AtomicBoolean(false)
    try {
      c.setAutoCommit(false)
      configured.set(true)
      c
    } finally {
      if (!configured.get()) {
        val _ = Try(c.close())
      }
    }
  }
  private val logger = LoggerFactory.getLogger(classOf[MonarchJdbcSession])
  private val committed = new AtomicBoolean(false)
  private val rolledBack = new AtomicBoolean(false)
  private val postCommitAction = new AtomicReference[Option[() => Unit]](None)
  private val postRollbackAction = new AtomicReference[Option[() => Either[RejectCode, Unit]]](None)

  private[readside] def registerPostCommitAction(action: () => Unit): Unit =
    postCommitAction.set(Some(action))

  private[readside] def registerPostRollbackAction(action: () => Either[RejectCode, Unit]): Unit =
    postRollbackAction.set(Some(action))

  override def withConnection[Result](func: function.Function[Connection, Result]): Result =
    func.apply(connection)

  override def commit(): Unit = {
    connection.commit()
    committed.set(true)
  }

  override def rollback(): Unit = {
    rolledBack.set(true)
    connection.rollback()
  }

  override def close(): Unit = {
    connection.close()
    if (rolledBack.get()) {
      postRollbackAction.getAndSet(None).foreach { action =>
        action() match {
          case Right(()) => ()
          case Left(err) => MonarchProjectionAbortException.raise(err)
        }
      }
    } else if (committed.get()) {
      postCommitAction.getAndSet(None).foreach { action =>
        try action()
        catch {
          case NonFatal(ex) =>
            logger.warn("Post-commit readside notification failed after durable JDBC commit", ex)
        }
      }
    }
  }
}

private[readside] sealed trait HandlerFailure
private[readside] object HandlerFailure {
  final case class RollbackOnly(code: RejectCode) extends HandlerFailure
  final case class HaltAndRollback(code: RejectCode, haltedState: ReadSideProjectionState) extends HandlerFailure
}

/** Pure single-slot Akka Projection JDBC `JdbcHandler` (`R-22` / `R-23` / `R-24`, Barry 2026-12-27):
  *   - Sole responsibility: pure event fold (`ReadSideFold` + `InvariantValidator`) + single-slot read-table CRUD
  *     inside Akka's `JdbcSession` transaction (both live `Running` and single-slot replay `Rebuilding`).
  *   - Offset management, commit, rollback, and fail-closed recovery stop are owned 100% by `akka-projection-jdbc`
  *     (`JdbcProjection.exactlyOnce` + `HandlerRecoveryStrategy.fail`).
  *   - Never advances `akka_projection_offset_store` while `Halted` or on any invariant/unknown-event/storage failure.
  */
final class MonarchJdbcProjectionHandler(
    store: JdbcReadSideStore,
    configuredAreaCapacities: Map[AreaId, Capacity] = Map.empty,
    afterSaveInTx: Option[(Connection, ProjectionEnvelope) => Either[RejectCode, Unit]] = None,
    afterCommit: Option[ProjectionEnvelope => Unit] = None,
    onHalted: Option[RejectCode => Unit] = None,
    configuredUnitCapabilities: Map[(AreaId, EquipmentId), Set[LifecycleCommandKind]] = Map.empty
) extends JdbcHandler[EventEnvelope[AnyRef], MonarchJdbcSession] {

  private val AlreadyHaltedErr: RejectCode = CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionHalted)
  private val InvariantHaltErr: RejectCode = CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionHalted)

  override def process(session: MonarchJdbcSession, envelope: EventEnvelope[AnyRef]): Unit = {
    val outcome: Either[HandlerFailure, ProjectionEnvelope] = session.withConnection { conn =>
      store.loadFoldStateInConnection(conn).left.map(HandlerFailure.RollbackOnly.apply).flatMap { current =>
        current.lifecycle match {
          case ProjectionLifecycle.Halted(_) =>
            Left(HandlerFailure.RollbackOnly(AlreadyHaltedErr))
          case ProjectionLifecycle.Running | ProjectionLifecycle.Rebuilding(_, _, _) =>
            processActiveEvent(conn, current, envelope)
        }
      }
    }
    outcome match {
      case Right(adapted) =>
        afterCommit.foreach(cb => session.registerPostCommitAction(() => cb(adapted)))
      case Left(HandlerFailure.HaltAndRollback(code, haltedState)) =>
        // Schedule Halted + InvariantViolationView audit AFTER Akka rolls back & closes `session`'s connection
        // (avoids HikariCP pool self-deadlock even at poolMaxSize == 1 and never swallows audit write failures).
        session.registerPostRollbackAction { () =>
          store.saveHaltAudit(haltedState).map { _ =>
            onHalted.foreach(cb => cb(code))
          }
        }
        MonarchProjectionAbortException.raise(code)
      case Left(HandlerFailure.RollbackOnly(code)) =>
        if (code == AlreadyHaltedErr) {
          onHalted.foreach(cb => cb(code))
        }
        MonarchProjectionAbortException.raise(code)
    }
  }

  private def processActiveEvent(
      conn: Connection,
      current: ReadSideProjectionState,
      envelope: EventEnvelope[AnyRef]
  ): Either[HandlerFailure, ProjectionEnvelope] =
    MonarchJdbcProjection
      .adaptEventEnvelope(current, envelope)
      .left
      .map(HandlerFailure.RollbackOnly.apply)
      .flatMap { adapted =>
        val seeded = seedAreaCapacities(current, adapted.occurredAtMillis)
        foldAndValidate(seeded, adapted, adapted.occurredAtMillis).flatMap { nextState =>
          val appendedTimeline = nextState.timeline.drop(seeded.timeline.size)
          store
            .saveFoldedEventInConnection(conn, nextState, appendedTimeline)
            .flatMap { _ =>
              afterSaveInTx match {
                case Some(hook) => hook(conn, adapted).map(_ => adapted)
                case None => Right(adapted)
              }
            }
            .left
            .map(HandlerFailure.RollbackOnly.apply)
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
      case ProjectionLifecycle.Running | ProjectionLifecycle.Rebuilding(_, _, _) =>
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
  ): ReadSideProjectionState = {
    val withAreas = configuredAreaCapacities.foldLeft(state) { case (acc, (areaId, cap)) =>
      ReadSideFold.seedAreaCapacity(acc, areaId, cap, atMillis)
    }
    configuredUnitCapabilities.foldLeft(withAreas) { case (acc, ((areaId, eqId), caps)) =>
      ReadSideFold.seedUnitCapabilities(acc, areaId, eqId, caps, atMillis)
    }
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
}

/** Sole production single-slot projection factory wiring real `akka-persistence-jdbc` (`JdbcReadJournal`) →
  * `akka-projection-eventsourced` (`EventSourcedProvider.eventsByTag`) → `akka-projection-jdbc`
  * (`JdbcProjection.exactlyOnce`) → `JdbcReadSideStore` (`R-22` / `R-23` / `R-24`, Barry 2026-12-27).
  */
object MonarchJdbcProjection {
  val DefaultProjectionName: String = "monarch-readside-projection"

  /** Production startup `WatermarkRecovery` step wired directly to `ReadSideFold.onRecoveryCompleted` (`R-20` /
    * `R-24`): preserves `Halted` fail-closed and preserves `Rebuilding` (with sticky `haltReason`).
    */
  def recoverOnStartup(
      store: JdbcReadSideStore,
      journalHasLag: Boolean = true
  ): Either[RejectCode, ReadSideProjectionState] =
    store.recoverOnStartup(journalHasLag)

  /** Single authoritative `ProjectionId` owning `akka_projection_offset_store` for `tag`. */
  def projectionId(
      tag: String = MonarchProjectionTags.ReadSide,
      projectionName: String = DefaultProjectionName
  ): ProjectionId =
    ProjectionId(projectionName, tag)

  /** Builds the sole production single-slot `JdbcProjection.exactlyOnce` with fail-closed recovery. */
  def exactlyOnce(
      system: ActorSystem[_],
      dataSource: DataSource,
      store: JdbcReadSideStore,
      tag: String = MonarchProjectionTags.ReadSide,
      projectionName: String = DefaultProjectionName,
      configuredAreaCapacities: Map[AreaId, Capacity] = Map.empty,
      afterSaveInTx: Option[(Connection, ProjectionEnvelope) => Either[RejectCode, Unit]] = None,
      afterCommit: Option[ProjectionEnvelope => Unit] = None,
      onHalted: Option[RejectCode => Unit] = None,
      configuredUnitCapabilities: Map[(AreaId, EquipmentId), Set[LifecycleCommandKind]] = Map.empty
  ): ExactlyOnceProjection[Offset, EventEnvelope[AnyRef]] = {
    val sourceProvider: SourceProvider[Offset, EventEnvelope[AnyRef]] =
      EventSourcedProvider.eventsByTag[AnyRef](
        system = system,
        readJournalPluginId = JdbcReadJournal.Identifier,
        tag = tag
      )
    JdbcProjection
      .exactlyOnce(
        projectionId = projectionId(tag, projectionName),
        sourceProvider = sourceProvider,
        sessionFactory = () => new MonarchJdbcSession(dataSource),
        handler = () =>
          new MonarchJdbcProjectionHandler(
            store,
            configuredAreaCapacities,
            afterSaveInTx,
            afterCommit,
            onHalted,
            configuredUnitCapabilities
          )
      )(system)
      .withRecoveryStrategy(HandlerRecoveryStrategy.fail)
  }

  /** Official Akka Projection offset reset (`ProjectionManagement.clearOffset`, `R-24`) for single-slot replay. */
  def clearOffset(
      system: ActorSystem[_],
      tag: String = MonarchProjectionTags.ReadSide,
      projectionName: String = DefaultProjectionName
  ): Future[Done] =
    ProjectionManagement(system).clearOffset(projectionId(tag, projectionName))

  /** Official Akka Projection offset reset (`ProjectionManagement.clearOffset`, `R-24`) for a stopped projection during
    * single-slot rebuild (`Running | Halted -> Rebuilding -> replay from seq 1`), ensuring repeatable rebuilds with
    * zero manual offset DML.
    */
  def clearStoppedOffset(
      system: ActorSystem[_],
      dataSource: DataSource,
      tag: String = MonarchProjectionTags.ReadSide,
      projectionName: String = DefaultProjectionName
  ): Future[Done] = {
    val pid = projectionId(tag, projectionName)
    val idleSource = new SourceProvider[Offset, EventEnvelope[AnyRef]] {
      override def source(offset: () => Future[Option[Offset]]): Future[Source[EventEnvelope[AnyRef], NotUsed]] =
        Future.successful(Source.never[EventEnvelope[AnyRef]])
      override def extractOffset(envelope: EventEnvelope[AnyRef]): Offset = NoOffset
      override def extractCreationTime(envelope: EventEnvelope[AnyRef]): Long = 0L
    }
    val noopHandler = new JdbcHandler[EventEnvelope[AnyRef], MonarchJdbcSession] {
      override def process(session: MonarchJdbcSession, envelope: EventEnvelope[AnyRef]): Unit = ()
    }
    val mgmtProj = JdbcProjection.exactlyOnce(
      projectionId = pid,
      sourceProvider = idleSource,
      sessionFactory = () => new MonarchJdbcSession(dataSource),
      handler = () => noopHandler
    )(system)
    val donePromise = Promise[Done]()
    val actorName = s"monarch-offset-clear-${UUID.randomUUID().toString}"
    val clearBehavior: Behavior[Try[Done]] = Behaviors.setup[Try[Done]] { ctx =>
      val child = ctx.spawn(ProjectionBehavior(mgmtProj), "mgmt-projection")
      ctx.watch(child)
      ctx.pipeToSelf(ProjectionManagement(system).clearOffset(pid))(identity)
      Behaviors
        .receiveMessage[Try[Done]] { result =>
          child ! ProjectionBehavior.Stop
          Behaviors.receiveSignal[Try[Done]] {
            case (_, Terminated(ref)) if ref == child =>
              val _ = donePromise.tryComplete(result)
              Behaviors.stopped
          }
        }
        .receiveSignal {
          case (_, Terminated(ref)) if ref == child =>
            val _ = donePromise.tryFailure(
              MonarchProjectionAbortException(CoreRejectCodes.harmless(ReadSideRejectCodes.StoreFailure))
            )
            Behaviors.stopped
        }
    }
    val _ = system.systemActorOf(clearBehavior, actorName)
    donePromise.future
  }

  /** Official Akka Projection pause (`ProjectionManagement.pause`, `R-24`). */
  def pause(
      system: ActorSystem[_],
      tag: String = MonarchProjectionTags.ReadSide,
      projectionName: String = DefaultProjectionName
  ): Future[Done] =
    ProjectionManagement(system).pause(projectionId(tag, projectionName))

  /** Official Akka Projection resume (`ProjectionManagement.resume`, `R-24`). */
  def resume(
      system: ActorSystem[_],
      tag: String = MonarchProjectionTags.ReadSide,
      projectionName: String = DefaultProjectionName
  ): Future[Done] =
    ProjectionManagement(system).resume(projectionId(tag, projectionName))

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

  private[readside] def adaptWithOrdering(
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
      adaptCustodyOrUnknown(state, ordering, pid, seqNr, timestamp, other)
  }

  private def adaptCustodyOrUnknown(
      state: ReadSideProjectionState,
      ordering: Long,
      pid: String,
      seqNr: Long,
      timestamp: Long,
      event: AnyRef
  ): ProjectionEnvelope = event match {
    case poolEv: CustodyPoolEvent =>
      val poolId = CustodyPoolId(stripPrefix(pid, MonarchProjectionTags.CustodyPoolPrefix))
      val corrId = CustodyReadSideFolder.resolvePoolCorrelationId(poolId, poolEv)
      JournalEnvelopeAdapter.fromCustodyPoolEvent(ordering, pid, seqNr, poolId, corrId, poolEv)
    case xferEv: DeliveryTransferEvent =>
      val transferId = TransferId(stripPrefix(pid, MonarchProjectionTags.DeliveryTransferPrefix))
      val corrId = TransferReBatchReadSideFolder.resolveTransferCorrelationId(state, transferId, xferEv)
      JournalEnvelopeAdapter.fromDeliveryTransferEvent(ordering, pid, seqNr, transferId, corrId, xferEv)
    case rbEv: CustodyReBatchEvent =>
      val reBatchId = ReBatchId(stripPrefix(pid, MonarchProjectionTags.CustodyReBatchPrefix))
      val corrId = TransferReBatchReadSideFolder.resolveReBatchCorrelationId(state, reBatchId, rbEv)
      JournalEnvelopeAdapter.fromCustodyReBatchEvent(ordering, pid, seqNr, reBatchId, corrId, rbEv)
    case unknown =>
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
        payload = JournalEventPayload.Unknown(unknown.getClass.getName, ReadSideConstants.SupportedSchemaVersion)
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

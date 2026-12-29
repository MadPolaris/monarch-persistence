package net.imadz.monarch.persistence.custody

import akka.actor.typed.{ActorRef, Behavior, PostStop}
import akka.actor.typed.scaladsl.{Behaviors, TimerScheduler}
import akka.cluster.sharding.typed.scaladsl.EntityTypeKey
import akka.persistence.typed.scaladsl.{Effect, EventSourcedBehavior, RetentionCriteria}
import akka.persistence.typed.{PersistenceId, RecoveryCompleted}
import net.imadz.monarch.domain._
import net.imadz.monarch.persistence.readside.MonarchProjectionTags

import java.time.Instant
import java.util.concurrent.atomic.AtomicReference
import scala.concurrent.duration._

/** Event-sourced v0.4 `CustodyPool` Ephemeral Runtime Shell (`persistAndReconcile`): delegates all domain validation &
  * event decisions to pure `CustodyPoolCommandLogic`, persists events to the Protobuf journal tagged for single-slot
  * ReadSide projection, and reconciles one-shot lease & dwell timers purely from `CustodyPoolState` derived predicates
  * (`leaseTimerArmed`, `dwellTimerArmed`).
  *
  * Zero `var`, zero `case _` silent wildcards, zero business terms, 100% breakpoint-unaware (`F-13`).
  */
object CustodyPool {

  val TypeKey: EntityTypeKey[CustodyPoolCommand] =
    EntityTypeKey[CustodyPoolCommand]("MonarchCustodyPool")

  private final case class LeaseTimerKey(slotId: CustodySlotId)
  private final case class DwellTimerKey(slotId: CustodySlotId)

  private val MaxTimerDelayMillis: Long = CustodyPoolCommandLogic.MaxFiniteDurationMillis

  private def safeDelayMillis(targetAtMs: Long, nowMs: Long): Long =
    if (targetAtMs <= nowMs) 1L
    else {
      val diff = targetAtMs - nowMs
      if (diff <= 0L || diff > MaxTimerDelayMillis) MaxTimerDelayMillis else diff
    }

  def apply(
      poolId: CustodyPoolId,
      settings: CustodyPoolSettings,
      clock: () => Instant = () => Instant.now(),
      autoArmTimers: Boolean = true,
      callbacks: CustodyPoolCallbacks = CustodyPoolCallbacks.NoOp
  ): Behavior[CustodyPoolCommand] =
    Behaviors.setup { _ =>
      Behaviors.withTimers { timers =>
        val runtime = new CustodyPoolRuntime(
          entityPoolId = poolId,
          settings = settings,
          clock = clock,
          autoArmTimers = autoArmTimers,
          callbacks = callbacks,
          timers = timers
        )
        EventSourcedBehavior[CustodyPoolCommand, CustodyPoolEvent, CustodyPoolState](
          persistenceId = PersistenceId.ofUniqueId(persistenceIdFor(poolId)),
          emptyState = CustodyPoolState.empty(poolId),
          commandHandler = runtime.handleCommand,
          eventHandler = (state, event) => state.applyEvent(event)
        ).receiveSignal {
          case (state, RecoveryCompleted) =>
            runtime.onRecoveryCompleted(state)
          case (_, PostStop) =>
            timers.cancelAll()
        }.withRetention(
          RetentionCriteria.snapshotEvery(settings.snapshotEvery, settings.keepNSnapshots)
        ).withTagger(_ => Set(MonarchProjectionTags.ReadSide))
      }
    }

  def persistenceIdFor(poolId: CustodyPoolId): String =
    s"monarch-custody-pool|${poolId.value}"

  private final class CustodyPoolRuntime(
      entityPoolId: CustodyPoolId,
      settings: CustodyPoolSettings,
      clock: () => Instant,
      autoArmTimers: Boolean,
      callbacks: CustodyPoolCallbacks,
      timers: TimerScheduler[CustodyPoolCommand]
  ) {
    import CustodyDecision._
    import CustodyPoolCommand._
    import CustodyPoolEvent._
    import CustodyPoolState._

    type PoolEffect = Effect[CustodyPoolEvent, CustodyPoolState]

    private val lastComparisonRef: AtomicReference[Option[DispatchComparisonOutcome]] =
      new AtomicReference[Option[DispatchComparisonOutcome]](None)

    def onRecoveryCompleted(state: CustodyPoolState): Unit = {
      lastComparisonRef.set(None)
      reconcileAllTimers(state)
    }

    def handleCommand(state: CustodyPoolState, cmd: CustodyPoolCommand): PoolEffect = cmd match {
      case c: CustodyPoolLifecycleCommand =>
        val decision = CustodyPoolCommandLogic.decideLifecycle(entityPoolId, state, c, clock().toEpochMilli)
        applyDecision(state, decision, lifecycleReplyTo(c))
      case c: CustodyPoolSlotCommand =>
        val decision = CustodyPoolCommandLogic.decideSlot(entityPoolId, settings, state, c, clock().toEpochMilli)
        applyDecision(state, decision, slotReplyTo(c))
      case c: CustodyPoolQueryOrTimerCommand =>
        handleQueryOrTimer(state, c)
    }

    private def applyDecision(
        state: CustodyPoolState,
        decision: Either[RejectCode, CustodyDecision],
        replyTo: ActorRef[Either[RejectCode, CustodyPoolView]]
    ): PoolEffect = decision match {
      case Left(err) =>
        Effect.reply(replyTo)(Left(err))
      case Right(NoOp(slotOpt)) =>
        slotOpt.foreach(sId => reconcileSlotTimer(state, sId))
        Effect.reply(replyTo)(Right(viewOf(state)))
      case Right(Emit(event, slotOpt)) =>
        persistAndReconcile(event, slotOpt, replyTo)
    }

    private def persistAndReconcile(
        event: CustodyPoolEvent,
        slotToReconcile: Option[CustodySlotId],
        replyTo: ActorRef[Either[RejectCode, CustodyPoolView]]
    ): PoolEffect =
      Effect.persist(event).thenReply(replyTo) { updated =>
        slotToReconcile match {
          case Some(sId) => reconcileSlotTimer(updated, sId)
          case None => reconcileAllTimers(updated)
        }
        notifyCallbacks(event)
        Right(viewOf(updated))
      }

    private def notifyCallbacks(event: CustodyPoolEvent): Unit = event match {
      case e: CustodyReservationExpired => callbacks.onReservationExpired(e)
      case e: CustodyDwellAlertEscalated => callbacks.onDwellAlertEscalated(e)
      case _: CustodyPoolLifecycleEvent => ()
      case _: CustodyPoolReservationEvent => ()
      case _: CustodyPoolMaterialEvent => ()
    }

    private def handleQueryOrTimer(state: CustodyPoolState, cmd: CustodyPoolQueryOrTimerCommand): PoolEffect =
      cmd match {
        case c: EvaluateDispatchPriorityCommand =>
          BatchDispatchComparator.compare(c.lhs, c.rhs, c.nowMillis) match {
            case Left(err) => Effect.reply(c.replyTo)(Left(err))
            case Right(outcome) =>
              lastComparisonRef.set(Some(outcome))
              Effect.reply(c.replyTo)(Right(outcome))
          }
        case c: GetPoolSnapshot => Effect.reply(c.replyTo)(viewOf(state))
        case c: LeaseExpiryTimerTick => handleLeaseExpiryTick(state, c)
        case c: DwellAlertTimerTick => handleDwellAlertTick(state, c)
      }

    private def handleLeaseExpiryTick(state: CustodyPoolState, tick: LeaseExpiryTimerTick): PoolEffect =
      state match {
        case op: Operational =>
          op.ledger.reservedBySlot.get(tick.slotId) match {
            case Some(res) if res.reservationId == tick.reservationId =>
              val nowMs = clock().toEpochMilli
              if (nowMs < res.leaseExpiresAtMillis) {
                reconcileSlotTimer(op, tick.slotId)
                Effect.none
              } else {
                val ev = CustodyReservationExpired(
                  entityPoolId,
                  res.slotId,
                  res.reservationId,
                  res.partitionId,
                  res.processBatchId,
                  res.itemCount,
                  res.amountMinor,
                  nowMs
                )
                Effect.persist(ev).thenRun { updated =>
                  reconcileSlotTimer(updated, tick.slotId)
                  callbacks.onReservationExpired(ev)
                }
              }
            case Some(_) =>
              Effect.none
            case None =>
              timers.cancel(LeaseTimerKey(tick.slotId))
              Effect.none
          }
        case _: Uninitialized | _: Closed =>
          timers.cancel(LeaseTimerKey(tick.slotId))
          Effect.none
      }

    private def handleDwellAlertTick(state: CustodyPoolState, tick: DwellAlertTimerTick): PoolEffect =
      state match {
        case op: Operational =>
          op.ledger.entriesBySlot.get(tick.slotId) match {
            case Some(mat) if mat.baseEntry.entryId == tick.entryId =>
              val nowMs = clock().toEpochMilli
              val storedAt = mat.baseEntry.storedAtMillis
              val warnHit = nowMs >= storedAt && (nowMs - storedAt) >= settings.dwellWarningThreshold.toMillis
              val escHit = nowMs >= storedAt && (nowMs - storedAt) >= settings.dwellEscalationThreshold.toMillis
              CustodyPoolCommandLogic.nextDwellLevel(mat.dwellAlertLevel, warnHit, escHit) match {
                case Some(nextLvl) =>
                  val ev = CustodyDwellAlertEscalated(entityPoolId, tick.slotId, mat.baseEntry.entryId, nextLvl, nowMs)
                  Effect.persist(ev).thenRun { updated =>
                    reconcileSlotTimer(updated, tick.slotId)
                    callbacks.onDwellAlertEscalated(ev)
                  }
                case None =>
                  reconcileSlotTimer(op, tick.slotId)
                  Effect.none
              }
            case Some(_) =>
              Effect.none
            case None =>
              timers.cancel(DwellTimerKey(tick.slotId))
              Effect.none
          }
        case _: Uninitialized | _: Closed =>
          timers.cancel(DwellTimerKey(tick.slotId))
          Effect.none
      }

    private def reconcileAllTimers(state: CustodyPoolState): Unit = {
      timers.cancelAll()
      if (autoArmTimers) {
        state match {
          case op: Operational =>
            op.ledger.reservedBySlot.keys.foreach(sId => reconcileSlotTimer(op, sId))
            op.ledger.entriesBySlot.keys.foreach(sId => reconcileSlotTimer(op, sId))
          case _: Uninitialized | _: Closed => ()
        }
      }
    }

    private def reconcileSlotTimer(state: CustodyPoolState, slotId: CustodySlotId): Unit = {
      timers.cancel(LeaseTimerKey(slotId))
      timers.cancel(DwellTimerKey(slotId))
      if (autoArmTimers) {
        state match {
          case op: Operational =>
            val nowMs = clock().toEpochMilli
            op.ledger.slotOf(slotId) match {
              case Some(res: ReservedSlot) =>
                val delayMs = safeDelayMillis(res.leaseExpiresAtMillis, nowMs)
                timers.startSingleTimer(
                  LeaseTimerKey(slotId),
                  LeaseExpiryTimerTick(slotId, res.reservationId),
                  delayMs.millis
                )
              case Some(mat: MaterialCustodyEntry) =>
                if (mat.dwellTimerArmed) armDwellTimer(slotId, mat, nowMs)
              case None => ()
            }
          case _: Uninitialized | _: Closed => ()
        }
      }
    }

    private def armDwellTimer(slotId: CustodySlotId, mat: MaterialCustodyEntry, nowMs: Long): Unit = {
      val targetMs =
        if (mat.dwellAlertLevel == DwellAlertLevel.None) settings.dwellWarningThreshold.toMillis
        else settings.dwellEscalationThreshold.toMillis
      val targetAtMs =
        if (mat.baseEntry.storedAtMillis > Long.MaxValue - targetMs) Long.MaxValue
        else mat.baseEntry.storedAtMillis + targetMs
      val delayMs = safeDelayMillis(targetAtMs, nowMs)
      timers.startSingleTimer(
        DwellTimerKey(slotId),
        DwellAlertTimerTick(slotId, mat.baseEntry.entryId),
        delayMs.millis
      )
    }

    private def lifecycleReplyTo(cmd: CustodyPoolLifecycleCommand): ActorRef[Either[RejectCode, CustodyPoolView]] =
      cmd match {
        case c: InitializePoolCommand => c.replyTo
        case c: BeginDrainCommand => c.replyTo
        case c: ResumePoolCommand => c.replyTo
        case c: ClosePoolCommand => c.replyTo
      }

    private def slotReplyTo(cmd: CustodyPoolSlotCommand): ActorRef[Either[RejectCode, CustodyPoolView]] =
      cmd match {
        case c: ReserveSlotCommand => c.replyTo
        case c: RenewReservationCommand => c.replyTo
        case c: CancelReservationCommand => c.replyTo
        case c: ExpireReservationCommand => c.replyTo
        case c: ConfirmDepositCommand => c.replyTo
        case c: WithdrawEntryCommand => c.replyTo
        case c: LockEntryForReBatchCommand => c.replyTo
        case c: ReleaseReBatchLockCommand => c.replyTo
        case c: ConsumeLockedEntryForReBatchCommand => c.replyTo
        case c: EscalateDwellAlertCommand => c.replyTo
      }

    private def viewOf(state: CustodyPoolState): CustodyPoolView =
      state.toView(lastComparisonRef.get())
  }
}

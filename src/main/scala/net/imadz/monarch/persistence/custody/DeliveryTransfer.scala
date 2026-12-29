package net.imadz.monarch.persistence.custody

import akka.actor.typed.{ActorRef, Behavior, PostStop}
import akka.actor.typed.scaladsl.{ActorContext, Behaviors, TimerScheduler}
import akka.cluster.sharding.typed.scaladsl.EntityTypeKey
import akka.persistence.typed.scaladsl.{Effect, EventSourcedBehavior, RetentionCriteria}
import akka.persistence.typed.{PersistenceId, RecoveryCompleted}
import net.imadz.monarch.domain._
import net.imadz.monarch.persistence.readside.MonarchProjectionTags

import java.time.Instant
import java.util.concurrent.atomic.AtomicBoolean
import scala.concurrent.Future
import scala.concurrent.duration._
import scala.util.{Failure, Success, Try}

/** Event-sourced v0.4 `DeliveryTransfer` Ephemeral Runtime Shell (`persistAndReconcile`): delegates all domain
  * validation & event decisions to pure `DeliveryTransferCommandLogic`, persists events to the Protobuf journal tagged
  * for single-slot ReadSide projection, drives non-blocking `ConveyanceExecutor` hooks fenced by `attemptEpoch`, and
  * reconciles one-shot acquire/deposit timeout timers with `PostStop => timers.cancelAll()` (`R-34`).
  *
  * Zero `var`, zero `case _` silent wildcards, zero business terms, 100% breakpoint-unaware (`F-13`).
  */
object DeliveryTransfer {

  val TypeKey: EntityTypeKey[DeliveryTransferCommand] =
    EntityTypeKey[DeliveryTransferCommand]("MonarchDeliveryTransfer")

  private case object AcquireTimerKey
  private case object DepositTimerKey

  private[custody] val AcquireTimeoutFaultReason: String = "acquire-timeout-elapsed"
  private[custody] val DepositTimeoutFaultReason: String = "deposit-timeout-elapsed"
  private[custody] val DefaultAcquireFaultReason: String = "conveyance-acquire-fault"
  private[custody] val DefaultInTransitFaultReason: String = "conveyance-in-transit-fault"
  private[custody] val DefaultDepositFaultReason: String = "conveyance-deposit-fault"
  private[custody] val UnconfirmedDepartureFaultReason: String = "conveyance-source-departure-unconfirmed"
  private[custody] val InvalidDepositReceiptFaultReason: String = "conveyance-deposit-receipt-invalid"
  private[custody] val MaxTimerDelayMillis: Long = 1.day.toMillis

  private[custody] def safeDeadlineMillis(startedAtMillis: Long, timeoutMillis: Long): Long =
    if (startedAtMillis > Long.MaxValue - timeoutMillis) Long.MaxValue
    else startedAtMillis + timeoutMillis

  private[custody] def safeRemainingDelayMillis(
      startedAtMillis: Long,
      deadlineMillis: Long,
      nowMs: Long,
      timeoutMillis: Long
  ): Long = {
    val rawDelay =
      if (nowMs < startedAtMillis) timeoutMillis
      else if (nowMs >= deadlineMillis) 1L
      else deadlineMillis - nowMs
    if (rawDelay > MaxTimerDelayMillis) MaxTimerDelayMillis else rawDelay
  }

  def apply(
      transferId: TransferId,
      settings: DeliveryTransferSettings,
      executor: ConveyanceExecutor = ConveyanceExecutor.Passive,
      clock: () => Instant = () => Instant.now(),
      autoArmTimers: Boolean = true,
      autoArmDriverOnRecovery: Boolean = true,
      callbacks: DeliveryTransferCallbacks = DeliveryTransferCallbacks.NoOp
  ): Behavior[DeliveryTransferCommand] =
    Behaviors.setup { ctx =>
      Behaviors.withTimers { timers =>
        val runtime = new DeliveryTransferRuntime(
          entityTransferId = transferId,
          settings = settings,
          executor = executor,
          clock = clock,
          autoArmTimers = autoArmTimers,
          autoArmDriverOnRecovery = autoArmDriverOnRecovery,
          callbacks = callbacks,
          ctx = ctx,
          timers = timers
        )
        EventSourcedBehavior[DeliveryTransferCommand, DeliveryTransferEvent, DeliveryTransferState](
          persistenceId = PersistenceId.ofUniqueId(persistenceIdFor(transferId)),
          emptyState = DeliveryTransferState.empty(transferId),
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

  def persistenceIdFor(transferId: TransferId): String =
    s"monarch-delivery-transfer|${transferId.value}"

  private final class DeliveryTransferRuntime(
      entityTransferId: TransferId,
      settings: DeliveryTransferSettings,
      executor: ConveyanceExecutor,
      clock: () => Instant,
      autoArmTimers: Boolean,
      autoArmDriverOnRecovery: Boolean,
      callbacks: DeliveryTransferCallbacks,
      ctx: ActorContext[DeliveryTransferCommand],
      timers: TimerScheduler[DeliveryTransferCommand]
  ) {
    import DeliveryTransferCommand._
    import DeliveryTransferEvent._
    import DeliveryTransferState._
    import DriverHookDirective._
    import TransferDecision._

    type TransferEffect = Effect[DeliveryTransferEvent, DeliveryTransferState]

    private val driverHookActiveRef: AtomicBoolean = new AtomicBoolean(false)

    def onRecoveryCompleted(state: DeliveryTransferState): Unit =
      if (autoArmDriverOnRecovery) {
        reconcileRecovery(state)
      } else {
        driverHookActiveRef.set(false)
        timers.cancelAll()
      }

    private def reconcileRecovery(state: DeliveryTransferState): Unit = state match {
      case active: ActiveDriverStage if active.verification.isClear =>
        if (driverHookActiveRef.compareAndSet(false, true)) {
          rearmActiveStageDriver(active)
        }
      case _: ActiveDriverStage =>
        driverHookActiveRef.set(false)
        timers.cancelAll()
      case _: Uninitialized | _: Planned | _: Delivered | _: AbortedAtSource =>
        driverHookActiveRef.set(false)
        timers.cancelAll()
    }

    private def rearmActiveStageDriver(active: ActiveDriverStage): Unit = active match {
      case acq: Acquiring =>
        armAcquireDriver(acq)
      case transit: InTransit =>
        timers.cancelAll()
        invokeTransitHook(transit)
      case dep: Depositing =>
        armDepositDriver(dep)
    }

    def handleCommand(state: DeliveryTransferState, cmd: DeliveryTransferCommand): TransferEffect = cmd match {
      case c: DeliveryTransferPlanOrAbortCommand =>
        val decision = DeliveryTransferCommandLogic.decidePlanOrAbort(entityTransferId, state, c, clock().toEpochMilli)
        applyDecision(state, decision, c.replyTo)
      case c: DeliveryTransferMovementCommand =>
        val decision =
          DeliveryTransferCommandLogic.decideMovement(entityTransferId, settings, state, c, clock().toEpochMilli)
        applyDecision(state, decision, c.replyTo)
      case c: DeliveryTransferFaultOrVerifyCommand =>
        val decision =
          DeliveryTransferCommandLogic.decideFaultOrVerify(entityTransferId, state, c, clock().toEpochMilli)
        applyDecision(state, decision, c.replyTo)
      case c: DeliveryTransferQueryOrInternalCommand =>
        handleQueryOrInternal(state, c)
    }

    private def applyDecision(
        state: DeliveryTransferState,
        decision: Either[RejectCode, TransferDecision],
        replyTo: ActorRef[Either[RejectCode, DeliveryTransferView]]
    ): TransferEffect = decision match {
      case Left(err) =>
        Effect.reply(replyTo)(Left(err))
      case Right(NoOp) =>
        Effect.reply(replyTo)(Right(viewOf(state)))
      case Right(Emit(event, directive)) =>
        Effect.persist(event).thenReply(replyTo) { updated =>
          reconcileAfterPersist(updated, directive)
          val view = viewOf(updated)
          notifyCallbacks(event, view)
          Right(view)
        }
    }

    private def reconcileAfterPersist(updated: DeliveryTransferState, directive: DriverHookDirective): Unit =
      directive match {
        case ActivateStage => activateActiveDriverStage(updated)
        case Deactivate =>
          driverHookActiveRef.set(false)
          timers.cancelAll()
        case Preserve => ()
      }

    private def activateActiveDriverStage(state: DeliveryTransferState): Unit = state match {
      case active: ActiveDriverStage =>
        driverHookActiveRef.set(true)
        rearmActiveStageDriver(active)
      case _: Uninitialized | _: Planned | _: Delivered | _: AbortedAtSource => ()
    }

    private def notifyCallbacks(event: DeliveryTransferEvent, view: DeliveryTransferView): Unit = event match {
      case e: TransferPlanned => callbacks.onTransferPlanned(e)
      case e: TransferMaterialAcquired => callbacks.onMaterialAcquired(e)
      case e: TransferReservationLostInTransit => callbacks.onReservationLostInTransit(e)
      case e: TransferDivertedReservationBound => callbacks.onDivertedReservationBound(e)
      case e: DeliveryTransferFaultEvent => callbacks.onVerificationRequired(e)
      case _: PlannedTransferAborted | _: TransferDepositConfirmed | _: TransferVerificationResolved =>
        callbacks.onTransferTerminal(view)
      case _: TransferAcquireStarted | _: TransferDepositStarted => ()
    }

    private def handleQueryOrInternal(
        state: DeliveryTransferState,
        cmd: DeliveryTransferQueryOrInternalCommand
    ): TransferEffect = cmd match {
      case c: GetTransferSnapshot =>
        Effect.reply(c.replyTo)(viewOf(state))
      case c: ReconcileRecoveryCommand =>
        reconcileRecovery(state)
        Effect.reply(c.replyTo)(viewOf(state))
      case t: AcquireTimeoutTimerTick =>
        handleAcquireTimeoutTick(state, t)
      case t: DepositTimeoutTimerTick =>
        handleDepositTimeoutTick(state, t)
      case s: AcquireHookSettled =>
        handleAcquireHookSettled(state, s)
      case s: TransitHookSettled =>
        handleTransitHookSettled(state, s)
      case s: DepositHookSettled =>
        handleDepositHookSettled(state, s)
    }

    private def handleAcquireTimeoutTick(state: DeliveryTransferState, tick: AcquireTimeoutTimerTick): TransferEffect =
      state match {
        case acq: Acquiring if acq.verification.isClear =>
          if (acq.attemptEpoch == tick.expectedEpoch) evaluateAcquireTimeout(acq)
          else Effect.none
        case _: Acquiring | _: Uninitialized | _: Planned | _: InTransit | _: Depositing | _: Delivered |
            _: AbortedAtSource =>
          timers.cancel(AcquireTimerKey)
          Effect.none
      }

    private def evaluateAcquireTimeout(acq: Acquiring): TransferEffect = {
      val nowMs = clock().toEpochMilli
      val deadline = safeDeadlineMillis(acq.updatedAtMillis, settings.acquireTimeout.toMillis)
      if (nowMs < deadline) {
        armAcquireTimeoutTimer(acq, nowMs)
        Effect.none
      } else {
        val ev = TransferAcquireFaultRecorded(
          transferId = entityTransferId,
          nextAttemptEpoch = acq.attemptEpoch + 1L,
          reason = AcquireTimeoutFaultReason,
          atMillis = nowMs
        )
        persistInternalEvent(ev, Deactivate)
      }
    }

    private def handleDepositTimeoutTick(state: DeliveryTransferState, tick: DepositTimeoutTimerTick): TransferEffect =
      state match {
        case dep: Depositing if dep.verification.isClear =>
          if (dep.attemptEpoch == tick.expectedEpoch) evaluateDepositTimeout(dep)
          else Effect.none
        case _: Depositing | _: Uninitialized | _: Planned | _: Acquiring | _: InTransit | _: Delivered |
            _: AbortedAtSource =>
          timers.cancel(DepositTimerKey)
          Effect.none
      }

    private def evaluateDepositTimeout(dep: Depositing): TransferEffect = {
      val nowMs = clock().toEpochMilli
      val deadline = safeDeadlineMillis(dep.updatedAtMillis, settings.depositTimeout.toMillis)
      if (nowMs < deadline) {
        armDepositTimeoutTimer(dep, nowMs)
        Effect.none
      } else {
        val ev = TransferDepositFaultRecorded(
          transferId = entityTransferId,
          nextAttemptEpoch = dep.attemptEpoch + 1L,
          reason = DepositTimeoutFaultReason,
          atMillis = nowMs
        )
        persistInternalEvent(ev, Deactivate)
      }
    }

    private def handleAcquireHookSettled(state: DeliveryTransferState, settled: AcquireHookSettled): TransferEffect =
      state match {
        case acq: Acquiring if acq.verification.isClear && acq.attemptEpoch == settled.attemptEpoch =>
          settled.result match {
            case ConveyanceAcquireResult.PendingExternalConfirmation =>
              Effect.none
            case ConveyanceAcquireResult.Acquired(true) =>
              val ev = TransferMaterialAcquired(entityTransferId, acq.attemptEpoch, clock().toEpochMilli)
              persistInternalEvent(ev, ActivateStage)
            case ConveyanceAcquireResult.Acquired(false) =>
              val ev = TransferAcquireFaultRecorded(
                entityTransferId,
                acq.attemptEpoch + 1L,
                UnconfirmedDepartureFaultReason,
                clock().toEpochMilli
              )
              persistInternalEvent(ev, Deactivate)
            case ConveyanceAcquireResult.AcquireFault(rawReason) =>
              val ev = TransferAcquireFaultRecorded(
                entityTransferId,
                acq.attemptEpoch + 1L,
                nonBlankOrDefault(rawReason, DefaultAcquireFaultReason),
                clock().toEpochMilli
              )
              persistInternalEvent(ev, Deactivate)
          }
        case _: Acquiring | _: Uninitialized | _: Planned | _: InTransit | _: Depositing | _: Delivered |
            _: AbortedAtSource =>
          Effect.none
      }

    private def handleTransitHookSettled(state: DeliveryTransferState, settled: TransitHookSettled): TransferEffect =
      state match {
        case transit: InTransit if transit.verification.isClear && transit.attemptEpoch == settled.attemptEpoch =>
          settled.result match {
            case ConveyanceTransitResult.TransitTrackingActive =>
              Effect.none
            case ConveyanceTransitResult.InTransitFault(rawReason) =>
              val ev = TransferInTransitFaultRecorded(
                entityTransferId,
                transit.attemptEpoch + 1L,
                nonBlankOrDefault(rawReason, DefaultInTransitFaultReason),
                clock().toEpochMilli
              )
              persistInternalEvent(ev, Deactivate)
          }
        case _: InTransit | _: Uninitialized | _: Planned | _: Acquiring | _: Depositing | _: Delivered |
            _: AbortedAtSource =>
          Effect.none
      }

    private def handleDepositHookSettled(state: DeliveryTransferState, settled: DepositHookSettled): TransferEffect =
      state match {
        case dep: Depositing if dep.verification.isClear && dep.attemptEpoch == settled.attemptEpoch =>
          settled.result match {
            case ConveyanceDepositResult.PendingExternalConfirmation =>
              Effect.none
            case ConveyanceDepositResult.DepositConfirmed(receipt) if receipt.trim.nonEmpty =>
              val ev = TransferDepositConfirmed(entityTransferId, dep.attemptEpoch, receipt, clock().toEpochMilli)
              persistInternalEvent(ev, Deactivate)
            case ConveyanceDepositResult.DepositConfirmed(_) =>
              val ev = TransferDepositFaultRecorded(
                entityTransferId,
                dep.attemptEpoch + 1L,
                InvalidDepositReceiptFaultReason,
                clock().toEpochMilli
              )
              persistInternalEvent(ev, Deactivate)
            case ConveyanceDepositResult.DepositFault(rawReason) =>
              val ev = TransferDepositFaultRecorded(
                entityTransferId,
                dep.attemptEpoch + 1L,
                nonBlankOrDefault(rawReason, DefaultDepositFaultReason),
                clock().toEpochMilli
              )
              persistInternalEvent(ev, Deactivate)
          }
        case _: Depositing | _: Uninitialized | _: Planned | _: Acquiring | _: InTransit | _: Delivered |
            _: AbortedAtSource =>
          Effect.none
      }

    private def persistInternalEvent(event: DeliveryTransferEvent, directive: DriverHookDirective): TransferEffect =
      Effect.persist(event).thenRun { updated =>
        reconcileAfterPersist(updated, directive)
        notifyCallbacks(event, viewOf(updated))
      }

    private def armAcquireTimeoutTimer(acq: Acquiring, nowMs: Long): Unit =
      if (autoArmTimers) {
        val timeoutMs = settings.acquireTimeout.toMillis
        val deadline = safeDeadlineMillis(acq.updatedAtMillis, timeoutMs)
        val delayMs = safeRemainingDelayMillis(acq.updatedAtMillis, deadline, nowMs, timeoutMs)
        timers.startSingleTimer(AcquireTimerKey, AcquireTimeoutTimerTick(acq.attemptEpoch), delayMs.millis)
      }

    private def armDepositTimeoutTimer(dep: Depositing, nowMs: Long): Unit =
      if (autoArmTimers) {
        val timeoutMs = settings.depositTimeout.toMillis
        val deadline = safeDeadlineMillis(dep.updatedAtMillis, timeoutMs)
        val delayMs = safeRemainingDelayMillis(dep.updatedAtMillis, deadline, nowMs, timeoutMs)
        timers.startSingleTimer(DepositTimerKey, DepositTimeoutTimerTick(dep.attemptEpoch), delayMs.millis)
      }

    private def safePipe[A](fut: => Future[A])(adapt: Try[A] => DeliveryTransferCommand): Unit = {
      val safeFuture: Future[A] = Try(fut).fold(Future.failed, identity)
      ctx.pipeToSelf(safeFuture)(adapt)
    }

    private def armAcquireDriver(acq: Acquiring): Unit = {
      timers.cancel(DepositTimerKey)
      armAcquireTimeoutTimer(acq, clock().toEpochMilli)
      val req = ConveyanceAcquireRequest(
        transferId = acq.info.transferId,
        processBatchId = acq.info.processBatchId,
        workOrderId = acq.info.workOrderId,
        lotId = acq.info.lotId,
        itemCount = acq.info.itemCount,
        amountMinor = acq.info.amountMinor,
        sourceLocation = acq.info.sourceLocation,
        destLocation = acq.destination.destLocation,
        reservationId = acq.destination.reservationId,
        attemptEpoch = acq.attemptEpoch,
        conveyanceUnitId = acq.info.conveyanceUnitId
      )
      safePipe(executor.acquire(req)) {
        case Success(res) => AcquireHookSettled(acq.attemptEpoch, res)
        case Failure(ex) =>
          AcquireHookSettled(acq.attemptEpoch, ConveyanceAcquireResult.AcquireFault(formatFailure(ex)))
      }
    }

    private def invokeTransitHook(transit: InTransit): Unit = {
      val req = ConveyanceTransitRequest(
        transferId = transit.info.transferId,
        processBatchId = transit.info.processBatchId,
        workOrderId = transit.info.workOrderId,
        lotId = transit.info.lotId,
        itemCount = transit.info.itemCount,
        amountMinor = transit.info.amountMinor,
        sourceLocation = transit.info.sourceLocation,
        destLocation = transit.destBinding.destLocation,
        reservationId = transit.destBinding.reservationOpt.map(_.reservationId),
        attemptEpoch = transit.attemptEpoch,
        divertCount = transit.divertCount,
        conveyanceUnitId = transit.info.conveyanceUnitId
      )
      safePipe(executor.monitorTransit(req)) {
        case Success(res) => TransitHookSettled(transit.attemptEpoch, res)
        case Failure(ex) =>
          TransitHookSettled(transit.attemptEpoch, ConveyanceTransitResult.InTransitFault(formatFailure(ex)))
      }
    }

    private def armDepositDriver(dep: Depositing): Unit = {
      timers.cancel(AcquireTimerKey)
      armDepositTimeoutTimer(dep, clock().toEpochMilli)
      val req = ConveyanceDepositRequest(
        transferId = dep.info.transferId,
        processBatchId = dep.info.processBatchId,
        workOrderId = dep.info.workOrderId,
        lotId = dep.info.lotId,
        itemCount = dep.info.itemCount,
        amountMinor = dep.info.amountMinor,
        sourceLocation = dep.info.sourceLocation,
        destLocation = dep.destination.destLocation,
        reservationId = dep.destination.reservationId,
        custodyKey = dep.custodyKey,
        attemptEpoch = dep.attemptEpoch,
        divertCount = dep.divertCount,
        conveyanceUnitId = dep.info.conveyanceUnitId
      )
      safePipe(executor.deposit(req)) {
        case Success(res) => DepositHookSettled(dep.attemptEpoch, res)
        case Failure(ex) =>
          DepositHookSettled(dep.attemptEpoch, ConveyanceDepositResult.DepositFault(formatFailure(ex)))
      }
    }

    private def nonBlankOrDefault(raw: String, fallback: String): String =
      if (raw.trim.nonEmpty) raw else fallback

    private def formatFailure(ex: Throwable): String = {
      val msg = Option(ex.getMessage).map(_.trim).filter(_.nonEmpty)
      msg.getOrElse(s"conveyance-executor-failed:${ex.getClass.getSimpleName}")
    }

    private def viewOf(state: DeliveryTransferState): DeliveryTransferView =
      state.toView(driverHookActiveRef.get())
  }
}

package net.imadz.monarch.persistence.custody

import akka.actor.typed.{ActorRef, Behavior, PostStop}
import akka.actor.typed.scaladsl.{ActorContext, Behaviors, TimerScheduler}
import akka.cluster.sharding.typed.scaladsl.EntityTypeKey
import akka.persistence.typed.scaladsl.{Effect, EventSourcedBehavior, RetentionCriteria}
import akka.persistence.typed.{PersistenceId, RecoveryCompleted}
import net.imadz.monarch.domain._
import net.imadz.monarch.persistence.readside.MonarchProjectionTags

import java.time.Instant
import java.util.concurrent.atomic.{AtomicBoolean, AtomicLong}
import scala.concurrent.Future
import scala.concurrent.duration._
import scala.util.{Failure, Success, Try}

/** Event-sourced v0.4 `CustodyReBatch` Ephemeral Runtime Shell (`persistAndReconcile`): delegates all domain validation
  * & event decisions to pure `CustodyReBatchCommandLogic`, persists events to the Protobuf journal tagged for
  * single-slot ReadSide projection, drives non-blocking `ReBatchExecutor` hooks across all 4 active Saga phases fenced
  * by `hookEpoch`, and reconciles one-shot `lockAcquisitionTimeout` and `compensationRetryBackoff` timers with
  * `PostStop => timers.cancelAll()` (`R-34`).
  *
  * Zero `var`, zero `case _` silent wildcards, zero business terms, 100% breakpoint-unaware (`F-13`).
  */
object CustodyReBatch {

  val TypeKey: EntityTypeKey[CustodyReBatchCommand] =
    EntityTypeKey[CustodyReBatchCommand]("MonarchCustodyReBatch")

  private case object LockTimeoutTimerKey
  private case object CompensationRetryTimerKey

  private[custody] val LockAcquisitionTimeoutReason: String = "rebatch-lock-acquisition-timeout"
  private[custody] val LockConservationMismatchReason: String = "rebatch-lock-conservation-mismatch"
  private[custody] val DefaultLockFailureReason: String = "rebatch-source-lock-failed"
  private[custody] val InvalidLineageReceiptFaultReason: String = "rebatch-lineage-receipt-invalid"
  private[custody] val DefaultLineageFaultReason: String = "rebatch-lineage-commit-fault"
  private[custody] val MaterializeConservationFaultReason: String = "rebatch-materialize-conservation-mismatch"
  private[custody] val DefaultMaterializeFaultReason: String = "rebatch-materialize-targets-fault"
  private[custody] val DefaultCompensationFaultReason: String = "rebatch-compensation-fault"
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
      reBatchId: ReBatchId,
      settings: CustodyReBatchSettings,
      executor: ReBatchExecutor = ReBatchExecutor.Passive,
      clock: () => Instant = () => Instant.now(),
      autoArmTimers: Boolean = true,
      autoArmDriverOnRecovery: Boolean = true,
      callbacks: CustodyReBatchCallbacks = CustodyReBatchCallbacks.NoOp
  ): Behavior[CustodyReBatchCommand] =
    Behaviors.setup { ctx =>
      Behaviors.withTimers { timers =>
        val runtime = new CustodyReBatchRuntime(
          entityReBatchId = reBatchId,
          settings = settings,
          executor = executor,
          clock = clock,
          autoArmTimers = autoArmTimers,
          autoArmDriverOnRecovery = autoArmDriverOnRecovery,
          callbacks = callbacks,
          ctx = ctx,
          timers = timers
        )
        EventSourcedBehavior[CustodyReBatchCommand, CustodyReBatchEvent, CustodyReBatchState](
          persistenceId = PersistenceId.ofUniqueId(persistenceIdFor(reBatchId)),
          emptyState = CustodyReBatchState.empty(reBatchId),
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

  def persistenceIdFor(reBatchId: ReBatchId): String =
    s"monarch-custody-rebatch|${reBatchId.value}"

  private final class CustodyReBatchRuntime(
      entityReBatchId: ReBatchId,
      settings: CustodyReBatchSettings,
      executor: ReBatchExecutor,
      clock: () => Instant,
      autoArmTimers: Boolean,
      autoArmDriverOnRecovery: Boolean,
      callbacks: CustodyReBatchCallbacks,
      ctx: ActorContext[CustodyReBatchCommand],
      timers: TimerScheduler[CustodyReBatchCommand]
  ) {
    import CustodyReBatchCommand._
    import CustodyReBatchEvent._
    import CustodyReBatchState._
    import ReBatchDecision._
    import ReBatchHookDirective._

    type ReBatchEffect = Effect[CustodyReBatchEvent, CustodyReBatchState]

    private val driverHookActiveRef: AtomicBoolean = new AtomicBoolean(false)
    private val hookEpochRef: AtomicLong = new AtomicLong(0L)

    def onRecoveryCompleted(state: CustodyReBatchState): Unit =
      if (autoArmDriverOnRecovery) {
        reconcileRecovery(state)
      } else {
        deactivateRuntime()
      }

    private def reconcileRecovery(state: CustodyReBatchState): Unit = state match {
      case locking: LockingSources =>
        if (driverHookActiveRef.compareAndSet(false, true)) {
          armLockingDriver(locking)
        }
      case verifiable: VerifiableReBatchStage if verifiable.verification.isClear =>
        if (driverHookActiveRef.compareAndSet(false, true)) {
          armVerifiableStageDriver(verifiable)
        }
      case _: VerifiableReBatchStage | _: Uninitialized | _: Completed | _: Aborted =>
        deactivateRuntime()
    }

    private def armActiveStageDriver(state: CustodyReBatchState): Unit = state match {
      case locking: LockingSources =>
        driverHookActiveRef.set(true)
        armLockingDriver(locking)
      case verifiable: VerifiableReBatchStage =>
        driverHookActiveRef.set(true)
        armVerifiableStageDriver(verifiable)
      case _: Uninitialized | _: Completed | _: Aborted => ()
    }

    private def armVerifiableStageDriver(stage: VerifiableReBatchStage): Unit = stage match {
      case lineage: CommittingLineage =>
        timers.cancelAll()
        invokeCommitLineageHook(lineage)
      case mat: MaterializingTargets =>
        timers.cancelAll()
        invokeMaterializeTargetsHook(mat)
      case comp: CompensatingLocks =>
        armCompensationDriver(comp)
    }

    private def deactivateRuntime(): Unit = {
      driverHookActiveRef.set(false)
      val _ = hookEpochRef.incrementAndGet()
      timers.cancelAll()
    }

    def handleCommand(state: CustodyReBatchState, cmd: CustodyReBatchCommand): ReBatchEffect = cmd match {
      case c: CustodyReBatchProgressionCommand =>
        val decision = CustodyReBatchCommandLogic.decideProgression(entityReBatchId, state, c, clock().toEpochMilli)
        applyDecision(state, decision, c.replyTo)
      case c: CustodyReBatchFaultOrCompCommand =>
        val decision = CustodyReBatchCommandLogic.decideFaultOrComp(entityReBatchId, state, c, clock().toEpochMilli)
        applyDecision(state, decision, c.replyTo)
      case c: CustodyReBatchQueryOrInternalCommand =>
        handleQueryOrInternal(state, c)
    }

    private def applyDecision(
        state: CustodyReBatchState,
        decision: Either[RejectCode, ReBatchDecision],
        replyTo: ActorRef[Either[RejectCode, CustodyReBatchView]]
    ): ReBatchEffect = decision match {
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

    private def reconcileAfterPersist(updated: CustodyReBatchState, directive: ReBatchHookDirective): Unit =
      directive match {
        case ActivateStage => armActiveStageDriver(updated)
        case Deactivate => deactivateRuntime()
      }

    private def notifyCallbacks(event: CustodyReBatchEvent, view: CustodyReBatchView): Unit = event match {
      case e: ReBatchInitiated => callbacks.onReBatchInitiated(e)
      case e: ReBatchSourcesLocked => callbacks.onSourcesLocked(e)
      case e: ReBatchLineageCommitted => callbacks.onLineageCommitted(e)
      case e: ReBatchSourceLockFailed =>
        if (e.hasPartialLocks) callbacks.onCompensationStarted(e)
        else callbacks.onReBatchTerminal(view)
      case e: ReBatchFaultRecorded => callbacks.onVerificationRequired(e)
      case _: ReBatchTargetsMaterialized | _: ReBatchLocksCompensated | _: ReBatchVerificationResolved =>
        callbacks.onReBatchTerminal(view)
    }

    private def handleQueryOrInternal(
        state: CustodyReBatchState,
        cmd: CustodyReBatchQueryOrInternalCommand
    ): ReBatchEffect = cmd match {
      case c: GetReBatchSnapshot =>
        Effect.reply(c.replyTo)(viewOf(state))
      case c: ReconcileReBatchRecoveryCommand =>
        reconcileRecovery(state)
        Effect.reply(c.replyTo)(viewOf(state))
      case t: LockAcquisitionTimeoutTick =>
        handleLockTimeoutTick(state, t)
      case t: CompensationRetryTimerTick =>
        handleCompensationRetryTick(state, t)
      case s: LockSourcesHookSettled =>
        handleLockSourcesHookSettled(state, s)
      case s: CommitLineageHookSettled =>
        handleCommitLineageHookSettled(state, s)
      case s: MaterializeTargetsHookSettled =>
        handleMaterializeTargetsHookSettled(state, s)
      case s: CompensateLocksHookSettled =>
        handleCompensateLocksHookSettled(state, s)
    }

    private def handleLockTimeoutTick(state: CustodyReBatchState, tick: LockAcquisitionTimeoutTick): ReBatchEffect =
      state match {
        case locking: LockingSources =>
          if (hookEpochRef.get() == tick.expectedEpoch) evaluateLockTimeout(locking, tick.expectedEpoch)
          else Effect.none
        case _: Uninitialized | _: CommittingLineage | _: MaterializingTargets | _: CompensatingLocks | _: Completed |
            _: Aborted =>
          timers.cancel(LockTimeoutTimerKey)
          Effect.none
      }

    private def evaluateLockTimeout(locking: LockingSources, expectedEpoch: Long): ReBatchEffect = {
      val nowMs = clock().toEpochMilli
      val deadline = safeDeadlineMillis(locking.updatedAtMillis, settings.lockAcquisitionTimeout.toMillis)
      if (nowMs < deadline) {
        armLockTimeoutTimer(locking.updatedAtMillis, expectedEpoch, nowMs)
        Effect.none
      } else {
        val ev = ReBatchSourceLockFailed(
          reBatchId = entityReBatchId,
          hasPartialLocks = true,
          reason = LockAcquisitionTimeoutReason,
          atMillis = nowMs
        )
        persistInternalEvent(ev, ActivateStage)
      }
    }

    private def handleCompensationRetryTick(
        state: CustodyReBatchState,
        tick: CompensationRetryTimerTick
    ): ReBatchEffect = state match {
      case comp: CompensatingLocks if comp.verification.isClear =>
        if (hookEpochRef.get() == tick.expectedEpoch) evaluateCompensationRetry(comp, tick)
        else Effect.none
      case _: CompensatingLocks | _: Uninitialized | _: LockingSources | _: CommittingLineage |
          _: MaterializingTargets | _: Completed | _: Aborted =>
        timers.cancel(CompensationRetryTimerKey)
        Effect.none
    }

    private def evaluateCompensationRetry(
        comp: CompensatingLocks,
        tick: CompensationRetryTimerTick
    ): ReBatchEffect = {
      val nowMs = clock().toEpochMilli
      val deadline = safeDeadlineMillis(tick.scheduledAtMillis, settings.compensationRetryBackoff.toMillis)
      if (nowMs < deadline) {
        armCompensationRetryTimer(tick.scheduledAtMillis, tick.expectedEpoch, nowMs)
        Effect.none
      } else {
        armCompensationDriver(comp)
        Effect.none
      }
    }

    private def handleLockSourcesHookSettled(
        state: CustodyReBatchState,
        settled: LockSourcesHookSettled
    ): ReBatchEffect = state match {
      case locking: LockingSources if hookEpochRef.get() == settled.hookEpoch =>
        settled.result match {
          case ReBatchLockSourcesResult.PendingExternalConfirmation =>
            Effect.none
          case ReBatchLockSourcesResult.SourcesLocked(items, amt) =>
            if (items == locking.info.sourceItemsTotal && amt == locking.info.sourceAmountMinorTotal) {
              persistInternalEvent(
                ReBatchSourcesLocked(entityReBatchId, items, amt, clock().toEpochMilli),
                ActivateStage
              )
            } else {
              persistInternalEvent(
                ReBatchSourceLockFailed(
                  entityReBatchId,
                  hasPartialLocks = true,
                  reason = LockConservationMismatchReason,
                  atMillis = clock().toEpochMilli
                ),
                ActivateStage
              )
            }
          case ReBatchLockSourcesResult.SourceLockFailed(hasPartial, rawReason) =>
            val directive = if (hasPartial) ActivateStage else Deactivate
            persistInternalEvent(
              ReBatchSourceLockFailed(
                entityReBatchId,
                hasPartialLocks = hasPartial,
                reason = nonBlankOrDefault(rawReason, DefaultLockFailureReason),
                atMillis = clock().toEpochMilli
              ),
              directive
            )
        }
      case _: LockingSources | _: Uninitialized | _: CommittingLineage | _: MaterializingTargets |
          _: CompensatingLocks | _: Completed | _: Aborted =>
        Effect.none
    }

    private def handleCommitLineageHookSettled(
        state: CustodyReBatchState,
        settled: CommitLineageHookSettled
    ): ReBatchEffect = state match {
      case lineage: CommittingLineage if lineage.verification.isClear && hookEpochRef.get() == settled.hookEpoch =>
        settled.result match {
          case ReBatchCommitLineageResult.PendingExternalConfirmation =>
            Effect.none
          case ReBatchCommitLineageResult.LineageCommitted(receipt) if receipt.trim.nonEmpty =>
            persistInternalEvent(
              ReBatchLineageCommitted(entityReBatchId, receipt, clock().toEpochMilli),
              ActivateStage
            )
          case ReBatchCommitLineageResult.LineageCommitted(_) =>
            persistInternalEvent(
              ReBatchFaultRecorded(entityReBatchId, InvalidLineageReceiptFaultReason, clock().toEpochMilli),
              Deactivate
            )
          case ReBatchCommitLineageResult.LineageFault(rawReason) =>
            persistInternalEvent(
              ReBatchFaultRecorded(
                entityReBatchId,
                nonBlankOrDefault(rawReason, DefaultLineageFaultReason),
                clock().toEpochMilli
              ),
              Deactivate
            )
        }
      case _: CommittingLineage | _: Uninitialized | _: LockingSources | _: MaterializingTargets |
          _: CompensatingLocks | _: Completed | _: Aborted =>
        Effect.none
    }

    private def handleMaterializeTargetsHookSettled(
        state: CustodyReBatchState,
        settled: MaterializeTargetsHookSettled
    ): ReBatchEffect = state match {
      case mat: MaterializingTargets if mat.verification.isClear && hookEpochRef.get() == settled.hookEpoch =>
        settled.result match {
          case ReBatchMaterializeTargetsResult.PendingExternalConfirmation =>
            Effect.none
          case ReBatchMaterializeTargetsResult.TargetsMaterialized(items, amt) =>
            if (items == mat.info.sourceItemsTotal && amt == mat.info.sourceAmountMinorTotal) {
              persistInternalEvent(
                ReBatchTargetsMaterialized(entityReBatchId, items, amt, clock().toEpochMilli),
                Deactivate
              )
            } else {
              persistInternalEvent(
                ReBatchFaultRecorded(entityReBatchId, MaterializeConservationFaultReason, clock().toEpochMilli),
                Deactivate
              )
            }
          case ReBatchMaterializeTargetsResult.MaterializeFault(rawReason) =>
            persistInternalEvent(
              ReBatchFaultRecorded(
                entityReBatchId,
                nonBlankOrDefault(rawReason, DefaultMaterializeFaultReason),
                clock().toEpochMilli
              ),
              Deactivate
            )
        }
      case _: MaterializingTargets | _: Uninitialized | _: LockingSources | _: CommittingLineage |
          _: CompensatingLocks | _: Completed | _: Aborted =>
        Effect.none
    }

    private def handleCompensateLocksHookSettled(
        state: CustodyReBatchState,
        settled: CompensateLocksHookSettled
    ): ReBatchEffect = state match {
      case comp: CompensatingLocks if comp.verification.isClear && hookEpochRef.get() == settled.hookEpoch =>
        settled.result match {
          case ReBatchCompensateLocksResult.PendingExternalConfirmation =>
            Effect.none
          case ReBatchCompensateLocksResult.LocksCompensated(true) =>
            persistInternalEvent(ReBatchLocksCompensated(entityReBatchId, clock().toEpochMilli), Deactivate)
          case ReBatchCompensateLocksResult.LocksCompensated(false) =>
            Effect.none
          case ReBatchCompensateLocksResult.CompensationFault(rawReason) =>
            persistInternalEvent(
              ReBatchFaultRecorded(
                entityReBatchId,
                nonBlankOrDefault(rawReason, DefaultCompensationFaultReason),
                clock().toEpochMilli
              ),
              Deactivate
            )
        }
      case _: CompensatingLocks | _: Uninitialized | _: LockingSources | _: CommittingLineage |
          _: MaterializingTargets | _: Completed | _: Aborted =>
        Effect.none
    }

    private def persistInternalEvent(event: CustodyReBatchEvent, directive: ReBatchHookDirective): ReBatchEffect =
      Effect.persist(event).thenRun { updated =>
        reconcileAfterPersist(updated, directive)
        notifyCallbacks(event, viewOf(updated))
      }

    private def armLockTimeoutTimer(startedAtMillis: Long, epoch: Long, nowMs: Long): Unit =
      if (autoArmTimers) {
        val timeoutMs = settings.lockAcquisitionTimeout.toMillis
        val deadline = safeDeadlineMillis(startedAtMillis, timeoutMs)
        val delayMs = safeRemainingDelayMillis(startedAtMillis, deadline, nowMs, timeoutMs)
        timers.startSingleTimer(LockTimeoutTimerKey, LockAcquisitionTimeoutTick(epoch), delayMs.millis)
      }

    private def armCompensationRetryTimer(scheduledAtMillis: Long, epoch: Long, nowMs: Long): Unit =
      if (autoArmTimers) {
        val backoffMs = settings.compensationRetryBackoff.toMillis
        val deadline = safeDeadlineMillis(scheduledAtMillis, backoffMs)
        val delayMs = safeRemainingDelayMillis(scheduledAtMillis, deadline, nowMs, backoffMs)
        timers.startSingleTimer(
          CompensationRetryTimerKey,
          CompensationRetryTimerTick(epoch, scheduledAtMillis),
          delayMs.millis
        )
      }

    private def safePipe[A](fut: => Future[A])(adapt: Try[A] => CustodyReBatchCommand): Unit = {
      val safeFuture: Future[A] = Try(fut).fold(Future.failed, identity)
      ctx.pipeToSelf(safeFuture)(adapt)
    }

    private def armLockingDriver(locking: LockingSources): Unit = {
      timers.cancel(CompensationRetryTimerKey)
      val epoch = hookEpochRef.incrementAndGet()
      armLockTimeoutTimer(locking.updatedAtMillis, epoch, clock().toEpochMilli)
      val req = ReBatchLockSourcesRequest(
        reBatchId = locking.info.reBatchId,
        workOrderId = locking.info.workOrderId,
        lotId = locking.info.lotId,
        sources = locking.info.sources,
        sourceItemsTotal = locking.info.sourceItemsTotal,
        sourceAmountMinorTotal = locking.info.sourceAmountMinorTotal
      )
      safePipe(executor.lockSources(req)) {
        case Success(res) => LockSourcesHookSettled(epoch, res)
        case Failure(ex) =>
          LockSourcesHookSettled(
            epoch,
            ReBatchLockSourcesResult.SourceLockFailed(hasPartialLocks = true, formatFailure(ex))
          )
      }
    }

    private def invokeCommitLineageHook(lineage: CommittingLineage): Unit = {
      val epoch = hookEpochRef.incrementAndGet()
      val req = ReBatchCommitLineageRequest(
        reBatchId = lineage.info.reBatchId,
        workOrderId = lineage.info.workOrderId,
        lotId = lineage.info.lotId,
        sources = lineage.info.sources,
        targets = lineage.info.targets,
        sourceItemsTotal = lineage.info.sourceItemsTotal,
        sourceAmountMinorTotal = lineage.info.sourceAmountMinorTotal
      )
      safePipe(executor.commitLineage(req)) {
        case Success(res) => CommitLineageHookSettled(epoch, res)
        case Failure(ex) =>
          CommitLineageHookSettled(epoch, ReBatchCommitLineageResult.LineageFault(formatFailure(ex)))
      }
    }

    private def invokeMaterializeTargetsHook(mat: MaterializingTargets): Unit = {
      val epoch = hookEpochRef.incrementAndGet()
      val req = ReBatchMaterializeTargetsRequest(
        reBatchId = mat.info.reBatchId,
        workOrderId = mat.info.workOrderId,
        lotId = mat.info.lotId,
        sources = mat.info.sources,
        targets = mat.info.targets,
        lineageReceiptId = mat.lineageReceiptId,
        sourceItemsTotal = mat.info.sourceItemsTotal,
        sourceAmountMinorTotal = mat.info.sourceAmountMinorTotal
      )
      safePipe(executor.materializeTargets(req)) {
        case Success(res) => MaterializeTargetsHookSettled(epoch, res)
        case Failure(ex) =>
          MaterializeTargetsHookSettled(epoch, ReBatchMaterializeTargetsResult.MaterializeFault(formatFailure(ex)))
      }
    }

    private def armCompensationDriver(comp: CompensatingLocks): Unit = {
      timers.cancel(LockTimeoutTimerKey)
      val epoch = hookEpochRef.incrementAndGet()
      val nowMs = clock().toEpochMilli
      armCompensationRetryTimer(nowMs, epoch, nowMs)
      val req = ReBatchCompensateLocksRequest(
        reBatchId = comp.info.reBatchId,
        workOrderId = comp.info.workOrderId,
        lotId = comp.info.lotId,
        sources = comp.info.sources,
        lockFailureReason = comp.lockFailureReason
      )
      safePipe(executor.compensateLocks(req)) {
        case Success(res) => CompensateLocksHookSettled(epoch, res)
        case Failure(ex) =>
          CompensateLocksHookSettled(epoch, ReBatchCompensateLocksResult.CompensationFault(formatFailure(ex)))
      }
    }

    private def nonBlankOrDefault(raw: String, fallback: String): String =
      if (raw.trim.nonEmpty) raw else fallback

    private def formatFailure(ex: Throwable): String = {
      val msg = Option(ex.getMessage).map(_.trim).filter(_.nonEmpty)
      msg.getOrElse(s"rebatch-executor-failed:${ex.getClass.getSimpleName}")
    }

    private def viewOf(state: CustodyReBatchState): CustodyReBatchView =
      state.toView(driverHookActiveRef.get())
  }
}

package net.imadz.monarch.persistence.equipment

import akka.actor.typed.scaladsl.AskPattern._
import akka.actor.typed.scaladsl.{ActorContext, Behaviors, TimerScheduler}
import akka.actor.typed.{ActorRef, Behavior, PostStop, Scheduler}
import akka.persistence.typed.scaladsl.{Effect, EventSourcedBehavior, RetentionCriteria}
import akka.persistence.typed.{PersistenceId, RecoveryCompleted}
import akka.util.Timeout
import net.imadz.monarch.domain._

import java.time.Instant
import scala.concurrent.Future
import scala.util.{Failure, Success, Try}

/** Event-sourced runtime host for a single physical or external execution unit (`EquipmentHost[In]`).
  *
  * Enforces:
  *   - Strictly orthogonal 10-state `EquipmentState` x 4-phase `OccupancyPhase`
  *   - Hard `Idle && Available` precondition for `Prepare` and `onPassivate`
  *   - Three physical moments (`ProcessingCompleted`, `MaterialDeparted`, `PostConditioningCompleted`)
  *     keyed idempotently by `(equipmentAreaBatchId, taskRunEpoch)`
  *   - Decoupled `FeedbackAck` store-and-forward outbox (never blocks physical availability)
  *   - `GEN|v1` vs `TOK|v1` channel isolation and host-authoritative 4-layer fencing with `startGen`
  *   - `transitionEpoch` preemption so late callbacks from preempted hooks never corrupt `Aborting`
  *   - Explicit P4 `PayloadCodec` envelopes, `ExternalTicketRef` recovery, 5 provenance anchors, and heartbeat loss
  */
object EquipmentHost {

  private case object HeartbeatTimerKey
  private case object OutboxTimerKey
  private case object PassivateRetryTimerKey
  private case object TransitionTimeoutTimerKey

  def apply[In, RawFeedback](
      equipmentId: EquipmentId,
      areaId: AreaId,
      behavior: EquipmentBehavior[In, RawFeedback],
      inputCodec: PayloadCodec[In],
      rawFeedbackCodec: PayloadCodec[RawFeedback],
      proofVerifier: TokenProofVerifier,
      settings: EquipmentHostSettings,
      callbacks: EquipmentHostCallbacks[RawFeedback] = EquipmentHostCallbacks[RawFeedback](),
      clock: () => Instant = () => Instant.now()
  ): Behavior[EquipmentHostCommand[In, RawFeedback]] =
    Behaviors.setup { ctx =>
      Behaviors.withTimers { timers =>
        val runtime = new HostRuntime[In, RawFeedback](
          equipmentId = equipmentId,
          areaId = areaId,
          behavior = behavior,
          inputCodec = inputCodec,
          rawFeedbackCodec = rawFeedbackCodec,
          proofVerifier = proofVerifier,
          settings = settings,
          callbacks = callbacks,
          clock = clock,
          ctx = ctx,
          timers = timers
        )
        EventSourcedBehavior[EquipmentHostCommand[In, RawFeedback], EquipmentHostEvent, EquipmentHostState](
          persistenceId = PersistenceId.ofUniqueId(persistenceIdFor(areaId, equipmentId)),
          emptyState = EquipmentHostState.empty(equipmentId, areaId, settings.maxOccupancyHistorySize),
          commandHandler = runtime.handleCommand,
          eventHandler = (state, event) => state.applyEvent(event)
        ).receiveSignal {
          case (state, RecoveryCompleted) => runtime.onRecoveryCompleted(state)
          case (_, PostStop)              => timers.cancelAll()
        }.withRetention(
          RetentionCriteria.snapshotEvery(settings.snapshotEvery, settings.keepNSnapshots)
        ).withTagger(_ => Set(net.imadz.monarch.persistence.readside.MonarchProjectionTags.ReadSide))
      }
    }

  def persistenceIdFor(areaId: AreaId, equipmentId: EquipmentId): String =
    s"monarch-equipment-host|${areaId.value}|${equipmentId.value}"

  private final class HostRuntime[In, RawFeedback](
      equipmentId: EquipmentId,
      areaId: AreaId,
      behavior: EquipmentBehavior[In, RawFeedback],
      inputCodec: PayloadCodec[In],
      rawFeedbackCodec: PayloadCodec[RawFeedback],
      proofVerifier: TokenProofVerifier,
      settings: EquipmentHostSettings,
      callbacks: EquipmentHostCallbacks[RawFeedback],
      clock: () => Instant,
      ctx: ActorContext[EquipmentHostCommand[In, RawFeedback]],
      timers: TimerScheduler[EquipmentHostCommand[In, RawFeedback]]
  ) {
    import EquipmentHostCommand._
    import EquipmentHostEvent._

    type Cmd    = EquipmentHostCommand[In, RawFeedback]
    type HostEf = Effect[EquipmentHostEvent, EquipmentHostState]

    private var activeHookTransitionEpoch: Long  = -1L
    private var activePassivateEpoch: Option[Long] = None
    private var passivateEpochCounter: Long      = 0L

    private def hasActiveHookFor(state: EquipmentHostState): Boolean =
      activeHookTransitionEpoch == state.transitionEpoch

    def onRecoveryCompleted(state: EquipmentHostState): Unit = {
      if (state.pendingOutbox.nonEmpty) {
        ensureOutboxTimer()
      }
      if (state.executionState == EquipmentState.Running) {
        scheduleHeartbeatTimer(state.occupancy.taskRunEpoch)
      }
      invokeRecoveryHook(state)
    }

    def handleCommand(state: EquipmentHostState, cmd: Cmd): HostEf = cmd match {
      case c: ApplyGenerationUpdate[In, RawFeedback] => handleGenerationUpdate(state, c)
      case c: PrepareCommand[In, RawFeedback]        => handlePrepare(state, c)
      case c: StartCommand[In, RawFeedback]          => handleStart(state, c)
      case c: PauseCommand[In, RawFeedback]          => handlePause(state, c)
      case c: ResumeCommand[In, RawFeedback]         => handleResume(state, c)
      case c: GracefulStopCommand[In, RawFeedback]   => handleGracefulStop(state, c)
      case c: AbortCommand[In, RawFeedback]          => handleAbort(state, c)
      case other                                     => handleNonLifecycleCommand(state, other)
    }

    private def handleNonLifecycleCommand(state: EquipmentHostState, cmd: Cmd): HostEf = cmd match {
      case c: ReportFromEquipment[In, RawFeedback]             => handleEquipmentReport(state, c)
      case c: ReportMaterialDeparted[In, RawFeedback]          => handleMaterialDeparted(state, c)
      case c: ReportPostConditioningCompleted[In, RawFeedback] => handlePostConditioningCompleted(state, c)
      case c: ReceiveFeedbackAck[In, RawFeedback]              => handleFeedbackAck(state, c)
      case c: RequestPassivate[In, RawFeedback]                => handleRequestPassivate(state, c)
      case c: ResolveVerificationCommand[In, RawFeedback]      => handleResolveVerification(state, c)
      case c: GetHostSnapshot[In, RawFeedback]                 => Effect.reply(c.replyTo)(state.toView)
      case internal                                            => handleInternalSignal(state, internal)
    }

    private def handleInternalSignal(state: EquipmentHostState, cmd: Cmd): HostEf = cmd match {
      case s: PrepareHookSettled[In, RawFeedback]      => handlePrepareSettled(state, s)
      case s: StartHookSettled[In, RawFeedback]        => handleStartSettled(state, s)
      case s: PauseHookSettled[In, RawFeedback]        => handlePauseSettled(state, s)
      case s: ResumeHookSettled[In, RawFeedback]       => handleResumeSettled(state, s)
      case s: GracefulStopHookSettled[In, RawFeedback] => handleGracefulStopSettled(state, s)
      case s: AbortHookSettled[In, RawFeedback]        => handleAbortSettled(state, s)
      case other                                       => handleTimerAndAuxSignal(state, other)
    }

    private def handleTimerAndAuxSignal(state: EquipmentHostState, cmd: Cmd): HostEf = cmd match {
      case s: PassivateHookSettled[In, RawFeedback]  => handlePassivateSettled(state, s)
      case t: PassivateRetryTick[In, RawFeedback]    => handlePassivateRetryTick(state, t)
      case t: HeartbeatCheckTick[In, RawFeedback]    => handleHeartbeatTick(state, t)
      case _: OutboxRedeliverTick[In, RawFeedback]   => handleOutboxTick(state)
      case t: TransitionTimeoutTick[In, RawFeedback] => handleTransitionTimeout(state, t)
      case s: RecoveryHookSettled[In, RawFeedback]   => handleRecoverySettled(state, s)
      case _                                         => Effect.none
    }

    // ---- Channel 1: GEN|v1 authoritative generation update ----

    private def handleGenerationUpdate(
        state: EquipmentHostState,
        msg: ApplyGenerationUpdate[In, RawFeedback]
    ): HostEf = {
      val now = clock()
      FencingValidator.validateGenerationUpdate(msg.cmd, areaId, equipmentId, state.authoritative, proofVerifier, now) match {
        case Left(reject) =>
          Effect.reply(msg.replyTo)(Left(reject))
        case Right(GenerationUpdateDecision.IdempotentAck(ack)) =>
          Effect.reply(msg.replyTo)(Right(ack))
        case Right(GenerationUpdateDecision.ApplyNew(ev, ack, _)) =>
          val persisted = HostAuthoritativeGenerationUpdated(ev.scope, ev.newGeneration, now.toEpochMilli)
          Effect.persist(persisted).thenReply(msg.replyTo)(_ => Right(ack))
      }
    }

    // ---- Channel 2: TOK|v1 lifecycle commands ----

    private def handlePrepare(state: EquipmentHostState, cmd: PrepareCommand[In, RawFeedback]): HostEf = {
      val now = clock()
      val target = CommandFencingTarget(cmd.workOrderId, cmd.lotId, areaId, equipmentId, activeStartGen = None)
      val validation = for {
        _         <- requireCapability(LifecycleCommandKind.Prepare)
        _         <- requireNotPassivating()
        _         <- state.occupancy.requireAvailableFor(state.executionState)
        _         <- FencingValidator.validateAtHostFinal(
                       cmd.token,
                       LifecycleCommandKind.Prepare,
                       target,
                       state.authoritative,
                       proofVerifier,
                       now
                     )
        itemCount <- resolvePrepareItemCount(cmd)
        encoded   <- inputCodec.encode(cmd.input)
      } yield (encoded, itemCount)

      validation match {
        case Left(reject) =>
          Effect.reply(cmd.replyTo)(HostCommandReply.Rejected(reject, state.executionState))
        case Right((encoded, itemCount)) =>
          val taskEpoch  = state.nextTaskRunEpoch
          val transEpoch = state.nextTransitionEpoch
          val startGen   = state.authoritative.vectorFor(cmd.workOrderId, cmd.lotId, areaId)
          val ev = PrepareRequested(
            equipmentId = equipmentId,
            areaId = areaId,
            equipmentAreaBatchId = cmd.equipmentAreaBatchId,
            workOrderId = cmd.workOrderId,
            lotId = cmd.lotId,
            processBatchId = cmd.processBatchId,
            nodeId = cmd.nodeId,
            taskRunEpoch = taskEpoch,
            transitionEpoch = transEpoch,
            startGen = startGen,
            frozenPayload = encoded,
            enteredAtMillis = now.toEpochMilli,
            itemCount = itemCount
          )
          Effect.persist(ev).thenRun { _ =>
            activeHookTransitionEpoch = transEpoch
            scheduleTransitionTimeout(taskEpoch, transEpoch, EquipmentState.Preparing, Some(cmd.replyTo))
            pipeHook(behavior.prepare(cmd.input), EquipmentHostRejectCodes.PrepareHookException) { res =>
              PrepareHookSettled(taskEpoch, transEpoch, res, cmd.replyTo)
            }
          }
      }
    }

    private def handleStart(state: EquipmentHostState, cmd: StartCommand[In, RawFeedback]): HostEf = {
      val now = clock()
      val validation = for {
        _        <- requireCapability(LifecycleCommandKind.Start)
        _        <- requireState(state.executionState, Set(EquipmentState.Ready))
        task     <- requireActiveTask(state)
        _        <- validateActiveToken(state, cmd.token, LifecycleCommandKind.Start, now)
        decoded  <- inputCodec.decode(task.frozenPayload)
      } yield (task, decoded)

      validation match {
        case Left(reject) =>
          Effect.reply(cmd.replyTo)(HostCommandReply.Rejected(reject, state.executionState))
        case Right((task, decoded)) =>
          val taskEpoch  = state.occupancy.taskRunEpoch
          val transEpoch = state.nextTransitionEpoch
          val ev         = StartRequested(task.equipmentAreaBatchId, taskEpoch, transEpoch, now.toEpochMilli)
          val reportFn   = buildReportCallback(task.equipmentAreaBatchId, taskEpoch)
          Effect.persist(ev).thenRun { _ =>
            activeHookTransitionEpoch = transEpoch
            scheduleTransitionTimeout(taskEpoch, transEpoch, EquipmentState.Starting, Some(cmd.replyTo))
            pipeHook(behavior.start(decoded, reportFn), EquipmentHostRejectCodes.StartHookException) { res =>
              StartHookSettled(taskEpoch, transEpoch, res, cmd.replyTo)
            }
          }
      }
    }

    private def handlePause(state: EquipmentHostState, cmd: PauseCommand[In, RawFeedback]): HostEf = {
      val now = clock()
      val validation = for {
        _    <- requireCapability(LifecycleCommandKind.Pause)
        _    <- requireState(state.executionState, Set(EquipmentState.Running))
        task <- requireActiveTask(state)
        _    <- validateActiveToken(state, cmd.token, LifecycleCommandKind.Pause, now)
      } yield task

      validation match {
        case Left(reject) =>
          Effect.reply(cmd.replyTo)(HostCommandReply.Rejected(reject, state.executionState))
        case Right(task) =>
          val taskEpoch  = state.occupancy.taskRunEpoch
          val transEpoch = state.nextTransitionEpoch
          val ev         = PauseRequested(task.equipmentAreaBatchId, taskEpoch, transEpoch, now.toEpochMilli)
          Effect.persist(ev).thenRun { _ =>
            activeHookTransitionEpoch = transEpoch
            cancelHeartbeatTimer()
            scheduleTransitionTimeout(taskEpoch, transEpoch, EquipmentState.Pausing, Some(cmd.replyTo))
            pipeHook(behavior.pause(), EquipmentHostRejectCodes.PauseHookException) { res =>
              PauseHookSettled(taskEpoch, transEpoch, res, cmd.replyTo)
            }
          }
      }
    }

    private def handleResume(state: EquipmentHostState, cmd: ResumeCommand[In, RawFeedback]): HostEf = {
      val now = clock()
      val validation = for {
        _    <- requireCapability(LifecycleCommandKind.Resume)
        _    <- requireState(state.executionState, Set(EquipmentState.Paused))
        task <- requireActiveTask(state)
        _    <- validateActiveToken(state, cmd.token, LifecycleCommandKind.Resume, now)
      } yield task

      validation match {
        case Left(reject) =>
          Effect.reply(cmd.replyTo)(HostCommandReply.Rejected(reject, state.executionState))
        case Right(task) =>
          val taskEpoch  = state.occupancy.taskRunEpoch
          val transEpoch = state.nextTransitionEpoch
          val ev         = ResumeRequested(task.equipmentAreaBatchId, taskEpoch, transEpoch, now.toEpochMilli)
          Effect.persist(ev).thenRun { _ =>
            activeHookTransitionEpoch = transEpoch
            scheduleTransitionTimeout(taskEpoch, transEpoch, EquipmentState.Resuming, Some(cmd.replyTo))
            pipeHook(behavior.resume(), EquipmentHostRejectCodes.ResumeHookException) { res =>
              ResumeHookSettled(taskEpoch, transEpoch, res, cmd.replyTo)
            }
          }
      }
    }

    private def handleGracefulStop(state: EquipmentHostState, cmd: GracefulStopCommand[In, RawFeedback]): HostEf = {
      val now = clock()
      val validation = for {
        _    <- requireCapability(LifecycleCommandKind.GracefulStop)
        _    <- requireState(state.executionState, Set(EquipmentState.Running, EquipmentState.Paused))
        task <- requireActiveTask(state)
        _    <- validateActiveToken(state, cmd.token, LifecycleCommandKind.GracefulStop, now)
      } yield task

      validation match {
        case Left(reject) =>
          Effect.reply(cmd.replyTo)(HostCommandReply.Rejected(reject, state.executionState))
        case Right(task) =>
          val taskEpoch  = state.occupancy.taskRunEpoch
          val transEpoch = state.nextTransitionEpoch
          val ev         = GracefulStopRequested(task.equipmentAreaBatchId, taskEpoch, transEpoch, now.toEpochMilli)
          Effect.persist(ev).thenRun { _ =>
            activeHookTransitionEpoch = transEpoch
            cancelHeartbeatTimer()
            scheduleTransitionTimeout(taskEpoch, transEpoch, EquipmentState.Stopping, Some(cmd.replyTo))
            pipeHook(behavior.gracefulStop(), EquipmentHostRejectCodes.GracefulStopHookException) { res =>
              GracefulStopHookSettled(taskEpoch, transEpoch, res, cmd.replyTo)
            }
          }
      }
    }

    private def handleAbort(state: EquipmentHostState, cmd: AbortCommand[In, RawFeedback]): HostEf = {
      val now = clock()
      if (state.executionState == EquipmentState.Idle) {
        Effect.reply(cmd.replyTo)(
          HostCommandReply.Rejected(
            CoreRejectCodes.harmless(s"${CoreRejectCodes.InvalidState}:${EquipmentState.Idle}"),
            state.executionState
          )
        )
      } else {
        val validation = for {
          _    <- requireCapability(LifecycleCommandKind.Abort)
          task <- requireActiveTask(state)
          _    <- validateActiveToken(state, cmd.token, LifecycleCommandKind.Abort, now)
        } yield task
        handleValidatedAbort(state, validation, cmd.replyTo, now)
      }
    }

    private def handleValidatedAbort(
        state: EquipmentHostState,
        validation: Either[RejectCode, HostActiveTaskContext],
        replyTo: ActorRef[HostCommandReply],
        now: Instant
    ): HostEf = validation match {
      case Left(reject) =>
        Effect.reply(replyTo)(HostCommandReply.Rejected(reject, state.executionState))
      case Right(_) if state.executionState == EquipmentState.Aborting && hasActiveHookFor(state) =>
        Effect.reply(replyTo)(HostCommandReply.AlreadyApplied(EquipmentState.Aborting))
      case Right(task) =>
        dispatchAbort(state, task, Some(replyTo), now)
    }

    private def dispatchAbort(
        state: EquipmentHostState,
        task: HostActiveTaskContext,
        replyTo: Option[ActorRef[HostCommandReply]],
        now: Instant
    ): HostEf = {
      val taskEpoch  = state.occupancy.taskRunEpoch
      val transEpoch = state.nextTransitionEpoch
      val ev         = AbortRequested(task.equipmentAreaBatchId, taskEpoch, transEpoch, now.toEpochMilli)
      Effect.persist(ev).thenRun { _ =>
        activeHookTransitionEpoch = transEpoch
        cancelHeartbeatTimer()
        cancelTransitionTimeout()
        scheduleTransitionTimeout(taskEpoch, transEpoch, EquipmentState.Aborting, replyTo)
        pipeHook(behavior.abort(), EquipmentHostRejectCodes.AbortHookException) { res =>
          AbortHookSettled(taskEpoch, transEpoch, res, replyTo)
        }
      }
    }

    // ---- Async Hook Settlement Handlers (guarded by transitionEpoch) ----

    private def handlePrepareSettled(
        state: EquipmentHostState,
        settled: PrepareHookSettled[In, RawFeedback]
    ): HostEf =
      if (!isCurrentTransition(state, EquipmentState.Preparing, settled.taskRunEpoch, settled.transitionEpoch)) {
        Effect.none
      } else {
        cancelTransitionTimeout()
        val task = state.activeTask.get
        val now  = clock().toEpochMilli
        settled.result match {
          case Right(()) =>
            val ev = PrepareSucceeded(task.equipmentAreaBatchId, settled.taskRunEpoch, settled.transitionEpoch, now)
            Effect.persist(ev).thenReply(settled.replyTo)(s => HostCommandReply.TransitionCompleted(s.executionState))
          case Left(code) =>
            val disp = EquipmentHostState.prepareFailureDispositionFor(code)
            val ev   = PrepareRejected(task.equipmentAreaBatchId, settled.taskRunEpoch, settled.transitionEpoch, code, disp, now)
            val fact = PrepareRejectionFact(task.processBatchId, task.nodeId, equipmentId, code, disp)
            Effect.persist(ev).thenRun { s =>
              callbacks.onPrepareRejected(fact)
              if (disp == PrepareFailureDisposition.HoldForVerification) {
                callbacks.onDangerousKeepAliveAlert(equipmentId, code)
              }
              settled.replyTo ! HostCommandReply.Rejected(code, s.executionState)
            }
        }
      }

    private def handleStartSettled(
        state: EquipmentHostState,
        settled: StartHookSettled[In, RawFeedback]
    ): HostEf =
      if (!isCurrentTransition(state, EquipmentState.Starting, settled.taskRunEpoch, settled.transitionEpoch)) {
        Effect.none
      } else {
        cancelTransitionTimeout()
        val task = state.activeTask.get
        val now  = clock().toEpochMilli
        settled.result match {
          case Right(ticketOpt) =>
            val ev = Started(task.equipmentAreaBatchId, settled.taskRunEpoch, settled.transitionEpoch, ticketOpt, now)
            Effect.persist(ev).thenRun { s =>
              scheduleHeartbeatTimer(settled.taskRunEpoch)
              settled.replyTo ! HostCommandReply.TransitionCompleted(s.executionState)
            }
          case Left(code) =>
            val outboxEntry = buildOutboxEntry(
              task = task,
              taskRunEpoch = settled.taskRunEpoch,
              kind = HostCompletionKind.UncertainFault,
              rawFeedback = None,
              uncertainReason = Some(s"${EquipmentHostRejectCodes.StartFailedOutcomeReason}:${code.businessCode}"),
              completedAtMillis = now
            )
            val ev = StartFailed(task.equipmentAreaBatchId, settled.taskRunEpoch, settled.transitionEpoch, code, outboxEntry, now)
            Effect.persist(ev).thenRun { s =>
              if (code.disposition == RejectDisposition.DangerousKeepAlive) {
                callbacks.onDangerousKeepAliveAlert(equipmentId, code)
              }
              deliverOutboxAndEnsureTimer(outboxEntry)
              settled.replyTo ! HostCommandReply.Rejected(code, s.executionState)
            }
        }
      }

    private def handlePauseSettled(
        state: EquipmentHostState,
        settled: PauseHookSettled[In, RawFeedback]
    ): HostEf =
      if (!isCurrentTransition(state, EquipmentState.Pausing, settled.taskRunEpoch, settled.transitionEpoch)) {
        Effect.none
      } else {
        cancelTransitionTimeout()
        val task = state.activeTask.get
        val now  = clock().toEpochMilli
        settled.result match {
          case Right(()) =>
            val ev = Paused(task.equipmentAreaBatchId, settled.taskRunEpoch, settled.transitionEpoch, now)
            Effect.persist(ev).thenReply(settled.replyTo)(s => HostCommandReply.TransitionCompleted(s.executionState))
          case Left(code) =>
            val verify = code.disposition == RejectDisposition.DangerousKeepAlive
            val ev     = PauseFailed(task.equipmentAreaBatchId, settled.taskRunEpoch, settled.transitionEpoch, code, verify, now)
            Effect.persist(ev).thenRun { s =>
              scheduleHeartbeatTimer(settled.taskRunEpoch)
              if (verify) callbacks.onDangerousKeepAliveAlert(equipmentId, code)
              settled.replyTo ! HostCommandReply.Rejected(code, s.executionState)
            }
        }
      }

    private def handleResumeSettled(
        state: EquipmentHostState,
        settled: ResumeHookSettled[In, RawFeedback]
    ): HostEf =
      if (!isCurrentTransition(state, EquipmentState.Resuming, settled.taskRunEpoch, settled.transitionEpoch)) {
        Effect.none
      } else {
        cancelTransitionTimeout()
        val task = state.activeTask.get
        val now  = clock().toEpochMilli
        settled.result match {
          case Right(()) =>
            val ev = Resumed(task.equipmentAreaBatchId, settled.taskRunEpoch, settled.transitionEpoch, now)
            Effect.persist(ev).thenRun { s =>
              scheduleHeartbeatTimer(settled.taskRunEpoch)
              settled.replyTo ! HostCommandReply.TransitionCompleted(s.executionState)
            }
          case Left(code) =>
            val verify = code.disposition == RejectDisposition.DangerousKeepAlive
            val ev     = ResumeFailed(task.equipmentAreaBatchId, settled.taskRunEpoch, settled.transitionEpoch, code, verify, now)
            Effect.persist(ev).thenRun { s =>
              if (verify) callbacks.onDangerousKeepAliveAlert(equipmentId, code)
              settled.replyTo ! HostCommandReply.Rejected(code, s.executionState)
            }
        }
      }

    private def handleGracefulStopSettled(
        state: EquipmentHostState,
        settled: GracefulStopHookSettled[In, RawFeedback]
    ): HostEf =
      if (!isCurrentTransition(state, EquipmentState.Stopping, settled.taskRunEpoch, settled.transitionEpoch)) {
        Effect.none
      } else {
        cancelTransitionTimeout()
        val task = state.activeTask.get
        val now  = clock().toEpochMilli
        settled.result match {
          case Right(()) =>
            persistProcessingCompleted(
              task = task,
              taskRunEpoch = settled.taskRunEpoch,
              transitionEpoch = settled.transitionEpoch,
              kind = HostCompletionKind.GracefulStopped,
              rawFeedback = None,
              uncertainReason = None,
              nowMillis = now
            ) { s =>
              settled.replyTo ! HostCommandReply.TransitionCompleted(s.executionState)
            }
          case Left(code) =>
            val verify = code.disposition == RejectDisposition.DangerousKeepAlive
            val ev     = GracefulStopFailed(task.equipmentAreaBatchId, settled.taskRunEpoch, state.nextTransitionEpoch, code, verify, now)
            Effect.persist(ev).thenRun { s =>
              if (verify) callbacks.onDangerousKeepAliveAlert(equipmentId, code)
              settled.replyTo ! HostCommandReply.Rejected(code, s.executionState)
            }
        }
      }

    private def handleAbortSettled(
        state: EquipmentHostState,
        settled: AbortHookSettled[In, RawFeedback]
    ): HostEf =
      if (!isCurrentTransition(state, EquipmentState.Aborting, settled.taskRunEpoch, settled.transitionEpoch)) {
        Effect.none
      } else {
        cancelTransitionTimeout()
        val task = state.activeTask.get
        val now  = clock().toEpochMilli
        settled.result match {
          case Right(()) =>
            persistProcessingCompleted(
              task = task,
              taskRunEpoch = settled.taskRunEpoch,
              transitionEpoch = settled.transitionEpoch,
              kind = HostCompletionKind.Aborted,
              rawFeedback = None,
              uncertainReason = Some(EquipmentHostRejectCodes.AbortedOutcomeReason),
              nowMillis = now
            ) { s =>
              settled.replyTo.foreach(_ ! HostCommandReply.TransitionCompleted(s.executionState))
            }
          case Left(code) =>
            val ev = AbortFailed(task.equipmentAreaBatchId, settled.taskRunEpoch, state.nextTransitionEpoch, code, now)
            Effect.persist(ev).thenRun { s =>
              if (code.disposition == RejectDisposition.DangerousKeepAlive) {
                callbacks.onDangerousKeepAliveAlert(equipmentId, code)
              }
              settled.replyTo.foreach(_ ! HostCommandReply.Rejected(code, s.executionState))
            }
        }
      }

    // ---- Equipment Reports, Physical Moments 2 & 3, and Independent Outbox ----

    private def handleEquipmentReport(
        state: EquipmentHostState,
        msg: ReportFromEquipment[In, RawFeedback]
    ): HostEf =
      if (
        !state.occupancy.epochValid ||
        msg.taskRunEpoch != state.occupancy.taskRunEpoch ||
        !state.occupancy.activeAreaBatchId.contains(msg.equipmentAreaBatchId)
      ) {
        val code = CoreRejectCodes.harmless(
          s"${CoreRejectCodes.StaleTaskRunEpoch}:expected=${state.occupancy.taskRunEpoch}:actual=${msg.taskRunEpoch}"
        )
        Effect.reply(msg.replyTo)(Left(code))
      } else if (state.executionState != EquipmentState.Running) {
        val code = CoreRejectCodes.harmless(s"${CoreRejectCodes.InvalidState}:${state.executionState}")
        Effect.reply(msg.replyTo)(Left(code))
      } else {
        applyValidRunningReport(state, msg)
      }

    private def applyValidRunningReport(
        state: EquipmentHostState,
        msg: ReportFromEquipment[In, RawFeedback]
    ): HostEf = msg.report match {
      case ProgressReport(raw) =>
        scheduleHeartbeatTimer(msg.taskRunEpoch)
        callbacks.onProgressReport(equipmentId, msg.equipmentAreaBatchId, raw)
        Effect.reply(msg.replyTo)(Right(()))
      case TerminalReport(raw) =>
        rawFeedbackCodec.encode(raw) match {
          case Left(reject) =>
            Effect.reply(msg.replyTo)(Left(reject))
          case Right(encodedRaw) =>
            cancelHeartbeatTimer()
            val task = state.activeTask.get
            persistProcessingCompleted(
              task = task,
              taskRunEpoch = msg.taskRunEpoch,
              transitionEpoch = state.nextTransitionEpoch,
              kind = HostCompletionKind.TerminalReport,
              rawFeedback = Some(encodedRaw),
              uncertainReason = None,
              nowMillis = clock().toEpochMilli
            ) { _ =>
              msg.replyTo ! Right(())
            }
        }
    }

    private def handleMaterialDeparted(
        state: EquipmentHostState,
        msg: ReportMaterialDeparted[In, RawFeedback]
    ): HostEf = {
      val nowMillis = clock().toEpochMilli
      val validated = for {
        _     <- requireEquipmentMatch(msg.event.equipmentId)
        reply <- state.occupancy.onMaterialDeparted(msg.event)
        handoffOpt <- reply match {
                        case _: OccupancyTransitionReply.Applied =>
                          validateAppliedDeparture(state, msg, nowMillis)
                        case _: OccupancyTransitionReply.AlreadyApplied =>
                          Right(None)
                      }
      } yield (reply, handoffOpt)

      validated match {
        case Left(reject) =>
          Effect.reply(msg.replyTo)(Left(reject))
        case Right((reply: OccupancyTransitionReply.AlreadyApplied, _)) =>
          Effect.reply(msg.replyTo)(Right(reply))
        case Right((reply: OccupancyTransitionReply.Applied, handoffOpt)) =>
          val ev = MaterialDepartedRecorded(
            equipmentId = equipmentId,
            areaId = areaId,
            equipmentAreaBatchId = msg.event.areaBatchId,
            taskRunEpoch = msg.event.taskRunEpoch,
            needsPostConditioning = msg.event.needsPostConditioning,
            departedAtMillis = msg.event.atMillis,
            handoffRecord = handoffOpt
          )
          Effect.persist(ev).thenRun { _ =>
            if (reply.capacityReleased) {
              callbacks.onCapacityReleased(equipmentId, msg.event.areaBatchId, msg.event.taskRunEpoch)
            }
            msg.replyTo ! Right(reply)
          }
      }
    }

    private def validateAppliedDeparture(
        state: EquipmentHostState,
        msg: ReportMaterialDeparted[In, RawFeedback],
        nowMillis: Long
    ): Either[RejectCode, Option[MaterialDepartedHandoffRecord]] =
      for {
        _ <- validateDepartedTimestamp(state, msg.event.atMillis)
        h <- EquipmentHostHandoffValidator.validate(
               requireReservation = settings.requireCustodyReservation,
               proofOpt = msg.custodyHandoff,
               event = msg.event,
               activeTask = state.activeTask,
               nowMillis = nowMillis
             )
      } yield h

    private def resolvePrepareItemCount(cmd: PrepareCommand[In, RawFeedback]): Either[RejectCode, Option[Long]] =
      (cmd.itemCount, extractManifestItemCount(cmd.input)) match {
        case (Some(n), _) if n <= 0L =>
          Left(CoreRejectCodes.harmless(CoreRejectCodes.EmptyProcessBatch))
        case (Some(n), Some(m)) if m != n =>
          Left(CoreRejectCodes.harmless(EquipmentHostRejectCodes.PrepareItemCountMismatch))
        case (Some(n), _) =>
          Right(Some(n))
        case (None, Some(m)) if m <= 0L =>
          Left(CoreRejectCodes.harmless(CoreRejectCodes.EmptyProcessBatch))
        case (None, manifestOpt) =>
          Right(manifestOpt)
      }

    private def extractManifestItemCount(input: In): Option[Long] = input match {
      case shape: BatchInputShape[_] => Some(shape.manifest.itemCount)
      case _                         => None
    }

    private def handlePostConditioningCompleted(
        state: EquipmentHostState,
        msg: ReportPostConditioningCompleted[In, RawFeedback]
    ): HostEf = {
      val validated = for {
        _     <- requireEquipmentMatch(msg.event.equipmentId)
        reply <- state.occupancy.onPostConditioningCompleted(msg.event)
      } yield reply

      validated match {
        case Left(reject) =>
          Effect.reply(msg.replyTo)(Left(reject))
        case Right(reply: OccupancyTransitionReply.AlreadyApplied) =>
          Effect.reply(msg.replyTo)(Right(reply))
        case Right(reply: OccupancyTransitionReply.Applied) =>
          val ev = PostConditioningCompletedRecorded(
            equipmentId = equipmentId,
            areaId = areaId,
            equipmentAreaBatchId = msg.event.areaBatchId,
            taskRunEpoch = msg.event.taskRunEpoch,
            completedAtMillis = msg.event.atMillis
          )
          Effect.persist(ev).thenRun { _ =>
            callbacks.onCapacityReleased(equipmentId, msg.event.areaBatchId, msg.event.taskRunEpoch)
            msg.replyTo ! Right(reply)
          }
      }
    }

    private def handleFeedbackAck(
        state: EquipmentHostState,
        msg: ReceiveFeedbackAck[In, RawFeedback]
    ): HostEf = state.pendingOutbox.get(msg.ack.feedbackId) match {
      case None =>
        Effect.reply(msg.replyTo)(Right(()))
      case Some(entry) if entry.processBatchId != msg.ack.processBatchId =>
        val code = CoreRejectCodes.harmless(
          s"${EquipmentHostRejectCodes.FeedbackProcessBatchMismatch}:expected=${entry.processBatchId.value}:actual=${msg.ack.processBatchId.value}"
        )
        Effect.reply(msg.replyTo)(Left(code))
      case Some(_) =>
        val ev = FeedbackAcked(msg.ack.processBatchId, msg.ack.feedbackId, clock().toEpochMilli)
        Effect.persist(ev).thenRun { nextState =>
          if (nextState.pendingOutbox.isEmpty) {
            timers.cancel(OutboxTimerKey)
          }
          msg.replyTo ! Right(())
        }
    }

    // ---- Verification Resolution (Unfreeze `(Idle, Occupied)` / failed stop / timeout) ----

    private def handleResolveVerification(
        state: EquipmentHostState,
        cmd: ResolveVerificationCommand[In, RawFeedback]
    ): HostEf = {
      val now = clock()
      val validation = for {
        _    <- requireVerificationAudit(cmd.operatorId, cmd.reason)
        task <- requireActiveTask(state)
        _    <- requireVerificationEligible(state, task, cmd.resolution)
        _    <- validateActiveToken(state, cmd.token, LifecycleCommandKind.Abort, now)
      } yield task

      validation match {
        case Left(reject) =>
          Effect.reply(cmd.replyTo)(HostCommandReply.Rejected(reject, state.executionState))
        case Right(task) =>
          val taskEpoch  = state.occupancy.taskRunEpoch
          val transEpoch = state.nextTransitionEpoch
          val nowMillis  = now.toEpochMilli
          val outboxOpt  = buildVerificationOutboxIfNeeded(state, task, taskEpoch, cmd.resolution, cmd.reason.trim, nowMillis)
          val ev = VerificationResolved(
            equipmentId = equipmentId,
            areaId = areaId,
            equipmentAreaBatchId = task.equipmentAreaBatchId,
            taskRunEpoch = taskEpoch,
            transitionEpoch = transEpoch,
            resolution = cmd.resolution,
            operatorId = cmd.operatorId.trim,
            reason = cmd.reason.trim,
            atMillis = nowMillis,
            outboxEntry = outboxOpt
          )
          Effect.persist(ev).thenRun { s =>
            cancelHeartbeatTimer()
            cancelTransitionTimeout()
            outboxOpt.foreach(deliverOutboxAndEnsureTimer)
            if (cmd.resolution == VerificationResolution.ConfirmedNotStarted) {
              callbacks.onCapacityReleased(equipmentId, task.equipmentAreaBatchId, taskEpoch)
            }
            cmd.replyTo ! HostCommandReply.TransitionCompleted(s.executionState)
          }
      }
    }

    private def buildVerificationOutboxIfNeeded(
        state: EquipmentHostState,
        task: HostActiveTaskContext,
        taskEpoch: Long,
        resolution: VerificationResolution,
        reason: String,
        nowMillis: Long
    ): Option[HostFeedbackEnvelope] =
      if (resolution != VerificationResolution.ConfirmedStoppedAwaitingUnload) {
        None
      } else {
        val fbId = EquipmentHostState.deterministicFeedbackId(
          equipmentId,
          task.equipmentAreaBatchId,
          taskEpoch,
          HostCompletionKind.UncertainFault
        )
        if (state.pendingOutbox.contains(fbId)) {
          None
        } else {
          Some(
            buildOutboxEntry(
              task = task,
              taskRunEpoch = taskEpoch,
              kind = HostCompletionKind.UncertainFault,
              rawFeedback = None,
              uncertainReason = Some(s"VERIFICATION_RESOLVED:$reason"),
              completedAtMillis = nowMillis
            )
          )
        }
      }

    // ---- Passivation (Idle && Available + epoch guard + 3-way disposition) ----

    private def handleRequestPassivate(
        state: EquipmentHostState,
        cmd: RequestPassivate[In, RawFeedback]
    ): HostEf = {
      val validation = for {
        _ <- state.occupancy.requireAvailableFor(state.executionState)
        _ <- requireNotPassivating()
      } yield ()

      validation match {
        case Left(reject) =>
          Effect.reply(cmd.replyTo)(HostCommandReply.Rejected(reject, state.executionState))
        case Right(()) =>
          passivateEpochCounter += 1L
          val epoch = passivateEpochCounter
          activePassivateEpoch = Some(epoch)
          invokePassivate(epoch, attempt = 0, cmd.replyTo)
      }
    }

    private def handlePassivateRetryTick(
        state: EquipmentHostState,
        tick: PassivateRetryTick[In, RawFeedback]
    ): HostEf =
      if (!isCurrentPassivation(state, tick.passivateEpoch)) {
        Effect.none
      } else {
        invokePassivate(tick.passivateEpoch, tick.attempt, tick.replyTo)
      }

    private def invokePassivate(epoch: Long, attempt: Int, replyTo: ActorRef[HostCommandReply]): HostEf = {
      pipeHook(behavior.onPassivate(), EquipmentHostRejectCodes.PassivateHookException) { res =>
        PassivateHookSettled(epoch, attempt, res, replyTo)
      }
      Effect.none
    }

    private def handlePassivateSettled(
        state: EquipmentHostState,
        settled: PassivateHookSettled[In, RawFeedback]
    ): HostEf =
      if (!isCurrentPassivation(state, settled.passivateEpoch)) {
        Effect.none
      } else {
        settled.result match {
          case Right(()) =>
            val ev = PassivationRecorded(equipmentId, areaId, RejectDisposition.Harmless, "PASSIVATED", keptAlive = false, clock().toEpochMilli)
            Effect.persist(ev).thenRun((_: EquipmentHostState) =>
              settled.replyTo ! HostCommandReply.TransitionCompleted(EquipmentState.Idle)
            ).thenStop()
          case Left(code) =>
            handlePassivateFailure(settled.passivateEpoch, settled.attempt, code, settled.replyTo)
        }
      }

    private def handlePassivateFailure(
        epoch: Long,
        attempt: Int,
        code: RejectCode,
        replyTo: ActorRef[HostCommandReply]
    ): HostEf = code.disposition match {
      case RejectDisposition.Retryable if attempt < settings.passivateMaxRetries =>
        timers.startSingleTimer(
          PassivateRetryTimerKey,
          PassivateRetryTick(epoch, attempt + 1, replyTo),
          settings.passivateRetryBackoff
        )
        Effect.none
      case RejectDisposition.Retryable | RejectDisposition.Harmless =>
        val ev = PassivationRecorded(equipmentId, areaId, code.disposition, code.businessCode, keptAlive = false, clock().toEpochMilli)
        Effect.persist(ev).thenRun((_: EquipmentHostState) =>
          replyTo ! HostCommandReply.TransitionCompleted(EquipmentState.Idle)
        ).thenStop()
      case RejectDisposition.DangerousKeepAlive =>
        activePassivateEpoch = None
        val ev = PassivationRecorded(equipmentId, areaId, code.disposition, code.businessCode, keptAlive = true, clock().toEpochMilli)
        Effect.persist(ev).thenRun { s =>
          callbacks.onDangerousKeepAliveAlert(equipmentId, code)
          replyTo ! HostCommandReply.Rejected(code, s.executionState)
        }
    }

    // ---- Timers & Recovery ----

    private def handleHeartbeatTick(
        state: EquipmentHostState,
        tick: HeartbeatCheckTick[In, RawFeedback]
    ): HostEf =
      if (state.executionState != EquipmentState.Running || state.occupancy.taskRunEpoch != tick.taskRunEpoch) {
        Effect.none
      } else {
        state.activeTask match {
          case None => Effect.none
          case Some(task) =>
            val reason = EquipmentHostRejectCodes.HeartbeatTimeout
            val ev = HeartbeatLostRecorded(
              equipmentId = equipmentId,
              areaId = areaId,
              equipmentAreaBatchId = task.equipmentAreaBatchId,
              taskRunEpoch = tick.taskRunEpoch,
              reason = reason,
              detectedAtMillis = clock().toEpochMilli
            )
            Effect.persist(ev).thenRun { _ =>
              callbacks.onHeartbeatLost(equipmentId, task.equipmentAreaBatchId, tick.taskRunEpoch, reason)
            }
        }
      }

    private def handleOutboxTick(state: EquipmentHostState): HostEf = {
      if (state.pendingOutbox.isEmpty) {
        timers.cancel(OutboxTimerKey)
      } else {
        state.orderedOutboxEntries.foreach(callbacks.onDeliverFeedback)
      }
      Effect.none
    }

    private def handleTransitionTimeout(
        state: EquipmentHostState,
        tick: TransitionTimeoutTick[In, RawFeedback]
    ): HostEf =
      if (!isCurrentTransition(state, tick.expectedState, tick.taskRunEpoch, tick.transitionEpoch)) {
        Effect.none
      } else {
        val task       = state.activeTask.get
        val transEpoch = state.nextTransitionEpoch
        val code       = CoreRejectCodes.dangerousKeepAlive(s"${EquipmentHostRejectCodes.TransitionTimedOut}:${tick.expectedState}")
        val ev = TransitionTimedOutRecorded(
          equipmentId = equipmentId,
          areaId = areaId,
          equipmentAreaBatchId = task.equipmentAreaBatchId,
          taskRunEpoch = tick.taskRunEpoch,
          transitionEpoch = transEpoch,
          timedOutState = tick.expectedState,
          detailCode = code.businessCode,
          atMillis = clock().toEpochMilli
        )
        Effect.persist(ev).thenRun { s =>
          callbacks.onDangerousKeepAliveAlert(equipmentId, code)
          tick.replyTo.foreach(_ ! HostCommandReply.Rejected(code, s.executionState))
        }
      }

    private def invokeRecoveryHook(state: EquipmentHostState): Unit =
      if (state.executionState == EquipmentState.Idle && state.occupancy.phase != OccupancyPhase.Occupied) {
        val recoveryCtx = RecoveryContext[In](EquipmentState.Idle, None, None)
        pipeHook(behavior.onRecoveryCompleted(recoveryCtx), EquipmentHostRejectCodes.RecoveryHookFailed) { res =>
          RecoveryHookSettled(res)
        }
      } else {
        state.activeTask.foreach { task =>
          inputCodec.decode(task.frozenPayload) match {
            case Left(reject) =>
              val alert = CoreRejectCodes.dangerousKeepAlive(
                s"${EquipmentHostRejectCodes.RecoveryDecodeFailed}:${reject.businessCode}"
              )
              callbacks.onDangerousKeepAliveAlert(equipmentId, alert)
            case Right(decoded) =>
              val recoveryCtx = RecoveryContext(state.executionState, Some(decoded), task.externalTicketRef)
              pipeHook(behavior.onRecoveryCompleted(recoveryCtx), EquipmentHostRejectCodes.RecoveryHookFailed) { res =>
                RecoveryHookSettled(res)
              }
          }
        }
      }

    private def handleRecoverySettled(
        state: EquipmentHostState,
        settled: RecoveryHookSettled[In, RawFeedback]
    ): HostEf = settled.result match {
      case Left(code) =>
        callbacks.onDangerousKeepAliveAlert(equipmentId, code)
        Effect.none
      case Right(()) if state.executionState == EquipmentState.Aborting && !hasActiveHookFor(state) =>
        state.activeTask match {
          case None       => Effect.none
          case Some(task) => dispatchAbort(state, task, replyTo = None, clock())
        }
      case Right(()) =>
        Effect.none
    }

    // ---- Shared Pure Helpers ----

    private def persistProcessingCompleted(
        task: HostActiveTaskContext,
        taskRunEpoch: Long,
        transitionEpoch: Long,
        kind: HostCompletionKind,
        rawFeedback: Option[EncodedPayload],
        uncertainReason: Option[String],
        nowMillis: Long
    )(afterPersist: EquipmentHostState => Unit): HostEf = {
      val entry = buildOutboxEntry(task, taskRunEpoch, kind, rawFeedback, uncertainReason, nowMillis)
      val ev = ProcessingCompletedRecorded(
        equipmentId = equipmentId,
        areaId = areaId,
        equipmentAreaBatchId = task.equipmentAreaBatchId,
        taskRunEpoch = taskRunEpoch,
        transitionEpoch = transitionEpoch,
        outboxEntry = entry,
        completedAtMillis = nowMillis
      )
      Effect.persist(ev).thenRun { nextState =>
        deliverOutboxAndEnsureTimer(entry)
        afterPersist(nextState)
      }
    }

    private def buildOutboxEntry(
        task: HostActiveTaskContext,
        taskRunEpoch: Long,
        kind: HostCompletionKind,
        rawFeedback: Option[EncodedPayload],
        uncertainReason: Option[String],
        completedAtMillis: Long
    ): HostFeedbackEnvelope =
      HostFeedbackEnvelope(
        feedbackId = EquipmentHostState.deterministicFeedbackId(equipmentId, task.equipmentAreaBatchId, taskRunEpoch, kind),
        equipmentId = equipmentId,
        areaId = areaId,
        equipmentAreaBatchId = task.equipmentAreaBatchId,
        processBatchId = task.processBatchId,
        workOrderId = task.workOrderId,
        lotId = task.lotId,
        nodeId = task.nodeId,
        taskRunEpoch = taskRunEpoch,
        completionKind = kind,
        rawFeedback = rawFeedback,
        uncertainReason = uncertainReason,
        completedAtMillis = completedAtMillis
      )

    private def deliverOutboxAndEnsureTimer(entry: HostFeedbackEnvelope): Unit = {
      callbacks.onDeliverFeedback(entry)
      ensureOutboxTimer()
    }

    private def ensureOutboxTimer(): Unit =
      if (!timers.isTimerActive(OutboxTimerKey)) {
        timers.startTimerAtFixedRate(
          OutboxTimerKey,
          OutboxRedeliverTick[In, RawFeedback](),
          settings.feedbackAckRetryInterval
        )
      }

    private def scheduleHeartbeatTimer(taskRunEpoch: Long): Unit =
      timers.startSingleTimer(
        HeartbeatTimerKey,
        HeartbeatCheckTick[In, RawFeedback](taskRunEpoch),
        settings.heartbeatTimeout
      )

    private def cancelHeartbeatTimer(): Unit =
      timers.cancel(HeartbeatTimerKey)

    private def scheduleTransitionTimeout(
        taskRunEpoch: Long,
        transitionEpoch: Long,
        expectedState: EquipmentState,
        replyTo: Option[ActorRef[HostCommandReply]]
    ): Unit =
      settings.transitionTimeout.foreach { d =>
        timers.startSingleTimer(
          TransitionTimeoutTimerKey,
          TransitionTimeoutTick[In, RawFeedback](taskRunEpoch, transitionEpoch, expectedState, replyTo),
          d
        )
      }

    private def cancelTransitionTimeout(): Unit =
      timers.cancel(TransitionTimeoutTimerKey)

    private def requireNotPassivating(): Either[RejectCode, Unit] =
      if (activePassivateEpoch.isDefined) Left(CoreRejectCodes.retryable(EquipmentHostRejectCodes.PassivationInProgress))
      else Right(())

    private def isCurrentPassivation(state: EquipmentHostState, epoch: Long): Boolean =
      activePassivateEpoch.contains(epoch) &&
        state.occupancy.requireAvailableFor(state.executionState) == Right(())

    private def requireEquipmentMatch(evEquipmentId: EquipmentId): Either[RejectCode, Unit] =
      if (evEquipmentId == equipmentId) Right(())
      else Left(CoreRejectCodes.harmless(s"${CoreRejectCodes.InvalidOccupancyTransition}:equipment_mismatch:${evEquipmentId.value}"))

    private def validateDepartedTimestamp(state: EquipmentHostState, departedAtMillis: Long): Either[RejectCode, Unit] =
      state.provenanceAnchor match {
        case Some(anchor) if departedAtMillis < anchor.enteredAtMillis =>
          Left(
            CoreRejectCodes.harmless(
              s"${EquipmentHostRejectCodes.InvalidProvenanceTimestamp}:departed=$departedAtMillis:entered=${anchor.enteredAtMillis}"
            )
          )
        case _ =>
          Right(())
      }

    private def requireVerificationAudit(operatorId: String, reason: String): Either[RejectCode, Unit] =
      if (operatorId.trim.nonEmpty && reason.trim.nonEmpty) Right(())
      else Left(CoreRejectCodes.harmless(EquipmentHostRejectCodes.VerificationAuditRequired))

    private def requireVerificationEligible(
        state: EquipmentHostState,
        task: HostActiveTaskContext,
        resolution: VerificationResolution
    ): Either[RejectCode, Unit] = {
      val eligible = resolution match {
        case VerificationResolution.ConfirmedNotStarted =>
          state.executionState == EquipmentState.Idle && state.occupancy.phase == OccupancyPhase.Occupied
        case VerificationResolution.ConfirmedStoppedAwaitingUnload =>
          state.occupancy.phase == OccupancyPhase.Occupied && (
            state.executionState == EquipmentState.Idle ||
            task.verificationRequired ||
            task.heartbeatLost ||
            (state.executionState.isTransitional && !hasActiveHookFor(state))
          )
      }
      if (eligible) Right(())
      else
        Left(
          CoreRejectCodes.harmless(
            s"${EquipmentHostRejectCodes.HostNotInVerification}:${state.executionState}:${state.occupancy.phase}"
          )
        )
    }

    private def requireCapability(kind: LifecycleCommandKind): Either[RejectCode, Unit] =
      if (behavior.capabilities.contains(kind)) Right(())
      else Left(CoreRejectCodes.harmless(s"${CoreRejectCodes.CapabilityNotSupported}:${kind.name}"))

    private def requireState(current: EquipmentState, allowed: Set[EquipmentState]): Either[RejectCode, Unit] =
      if (allowed.contains(current)) Right(())
      else Left(CoreRejectCodes.harmless(s"${CoreRejectCodes.InvalidState}:$current"))

    private def requireActiveTask(state: EquipmentHostState): Either[RejectCode, HostActiveTaskContext] =
      state.activeTask.toRight(CoreRejectCodes.harmless(s"${CoreRejectCodes.InvalidState}:${state.executionState}"))

    private def validateActiveToken(
        state: EquipmentHostState,
        token: FencingToken,
        kind: LifecycleCommandKind,
        now: Instant
    ): Either[RejectCode, Unit] =
      state.activeFencingTarget match {
        case None => Left(CoreRejectCodes.harmless(s"${CoreRejectCodes.InvalidState}:${state.executionState}"))
        case Some(target) =>
          FencingValidator.validateAtHostFinal(token, kind, target, state.authoritative, proofVerifier, now)
      }

    private def isCurrentTransition(
        state: EquipmentHostState,
        expectedState: EquipmentState,
        taskRunEpoch: Long,
        transitionEpoch: Long
    ): Boolean =
      state.executionState == expectedState &&
        state.occupancy.taskRunEpoch == taskRunEpoch &&
        state.transitionEpoch == transitionEpoch &&
        state.activeTask.isDefined

    private def buildReportCallback(
        areaBatchId: EquipmentAreaBatchId,
        taskRunEpoch: Long
    ): EquipmentBehavior[In, RawFeedback]#Report = {
      val selfRef: ActorRef[Cmd]        = ctx.self
      implicit val scheduler: Scheduler = ctx.system.scheduler
      implicit val timeout: Timeout     = Timeout(settings.heartbeatTimeout)
      (report: EquipmentReport[RawFeedback]) =>
        selfRef.ask[Either[RejectCode, Unit]](replyTo => ReportFromEquipment(areaBatchId, taskRunEpoch, report, replyTo))
    }

    private def pipeHook[A](
        fut: => Future[Either[RejectCode, A]],
        exceptionCode: String
    )(wrap: Either[RejectCode, A] => Cmd): Unit = {
      val safeFuture: Future[Either[RejectCode, A]] =
        try fut
        catch {
          case ex: Throwable =>
            Future.successful(Left(CoreRejectCodes.dangerousKeepAlive(s"$exceptionCode:${ex.getClass.getSimpleName}")))
        }
      ctx.pipeToSelf(safeFuture) { (res: Try[Either[RejectCode, A]]) =>
        val normalized = res match {
          case Success(v)  => v
          case Failure(ex) => Left(CoreRejectCodes.dangerousKeepAlive(s"$exceptionCode:${ex.getClass.getSimpleName}"))
        }
        wrap(normalized)
      }
    }
  }
}

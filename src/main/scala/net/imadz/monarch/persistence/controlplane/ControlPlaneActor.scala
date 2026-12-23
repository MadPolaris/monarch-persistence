package net.imadz.monarch.persistence.controlplane

import akka.actor.typed.Behavior
import akka.actor.typed.scaladsl.{ActorContext, Behaviors, TimerScheduler}
import akka.persistence.typed.scaladsl.{Effect, EventSourcedBehavior, RetentionCriteria}
import akka.persistence.typed.{PersistenceId, RecoveryCompleted}
import net.imadz.monarch.domain._

import java.nio.charset.StandardCharsets.UTF_8
import java.security.MessageDigest
import java.time.Instant
import scala.concurrent.duration._

/** Event-sourced v0.4 `ControlPlaneActor` wrapping `monarch-core` `ControlPlaneLedger`:
  *   - P1 private-key isolation: `TokenProofSigner` lives ONLY in actor memory (zero journal/snapshot/log leakage)
  *   - P5 3-stage rotation barrier (`RotationInitiated` -> `AreaRotationAckRecorded` -> `RotationCommitted`)
  *   - Finalized U-3 (`30s` Stuck re-sign retry, `5m` Escalated alert with zero auto-exclude/auto-commit,
  *     Road A emergency upward `SupersedeRotation`, Road B `ControlAdmin` exclusion with cumulative floor +
  *     conservative cross-scope `now > maxIssuedExpiresAt` machine check + strong audit + `ExcludedAreaRejoined`)
  *   - Desensitized `TokenIssuedAudit` (SHA-256 fingerprint only, zero raw token) & `AreaOpsTokenScope` enforcement
  *   - Wave 1.6 `LotNodesScope` breakpoint policy management (forbids production global single-step)
  */
object ControlPlaneActor {

  private case object StuckTimerKey
  private case object EscalateTimerKey
  private case object ResignTimerKey

  def apply(
      controlPlaneId: String,
      signer: TokenProofSigner,
      settings: ControlPlaneSettings,
      callbacks: ControlPlaneCallbacks = ControlPlaneCallbacks(),
      clock: () => Instant = () => Instant.now()
  ): Behavior[ControlPlaneCommand] =
    Behaviors.setup { ctx =>
      Behaviors.withTimers { timers =>
        val runtime = new ControlPlaneRuntime(
          controlPlaneId = controlPlaneId,
          signer = signer,
          settings = settings,
          callbacks = callbacks,
          clock = clock,
          ctx = ctx,
          timers = timers
        )
        EventSourcedBehavior[ControlPlaneCommand, ControlPlaneEvent, ControlPlaneState](
          persistenceId = PersistenceId.ofUniqueId(persistenceIdFor(controlPlaneId)),
          emptyState = ControlPlaneState.empty(controlPlaneId, settings.maxTokenAuditRetained),
          commandHandler = runtime.handleCommand,
          eventHandler = (state, event) => state.applyEvent(event)
        ).receiveSignal {
          case (state, RecoveryCompleted) => runtime.onRecoveryCompleted(state)
        }.withRetention(
          RetentionCriteria.snapshotEvery(settings.snapshotEvery, settings.keepNSnapshots)
        )
      }
    }

  def persistenceIdFor(controlPlaneId: String): String =
    s"monarch-control-plane|$controlPlaneId"

  /** Computes deterministic SHA-256 fingerprint of an issued token without ever exposing raw signature/token bytes. */
  def tokenFingerprintSha256(token: FencingToken): String = {
    val md = MessageDigest.getInstance("SHA-256")
    md.update(CanonicalProofPayload.forToken(token))
    md.update(token.proof.signatureBase64.getBytes(UTF_8))
    md.digest().map("%02x".format(_)).mkString
  }

  private final class ControlPlaneRuntime(
      controlPlaneId: String,
      signer: TokenProofSigner,
      settings: ControlPlaneSettings,
      callbacks: ControlPlaneCallbacks,
      clock: () => Instant,
      ctx: ActorContext[ControlPlaneCommand],
      timers: TimerScheduler[ControlPlaneCommand]
  ) {
    import ControlPlaneCommand._
    import ControlPlaneEvent._

    type CpEf = Effect[ControlPlaneEvent, ControlPlaneState]

    private var barrierDriverActive: Boolean = false

    def onRecoveryCompleted(state: ControlPlaneState): Unit =
      state.barrierMeta match {
        case None =>
          barrierDriverActive = false
          cancelBarrierTimers()
        case Some(meta) =>
          barrierDriverActive = true
          resignAndBroadcast(state.ledger, meta.barrier.pendingAreas)
          armTimersFor(meta)
      }

    def handleCommand(state: ControlPlaneState, cmd: ControlPlaneCommand): CpEf = cmd match {
      case c: InitiateRotationCommand            => handleInitiateRotation(state, c)
      case c: RecordAreaAckCommand               => handleRecordAreaAck(state, c)
      case c: MarkRotationStuckCommand           => handleMarkStuck(state, c)
      case c: EscalateRotationCommand            => handleEscalate(state, c)
      case c: SupersedeRotationCommand           => handleSupersede(state, c)
      case c: UnlockBarrierWithExclusionsCommand => handleUnlockWithExclusions(state, c)
      case c: RecordExcludedAreaRejoinedCommand  => handleExcludedRejoined(state, c)
      case other                                 => handleGovernanceAndTimerCommand(state, other)
    }

    private def handleGovernanceAndTimerCommand(state: ControlPlaneState, cmd: ControlPlaneCommand): CpEf = cmd match {
      case c: IssueTokenCommand             => handleIssueToken(state, c)
      case c: UpsertBreakpointPolicyCommand => handleUpsertBreakpoint(state, c)
      case c: RemoveBreakpointPolicyCommand => handleRemoveBreakpoint(state, c)
      case c: GetControlPlaneSnapshot       => Effect.reply(c.replyTo)(state.toView(barrierDriverActive))
      case StuckTimerTick                   => handleStuckTimerTick(state)
      case EscalateTimerTick                => handleEscalateTimerTick(state)
      case ResignTimerTick                  => handleResignTimerTick(state)
      case _                                => Effect.none
    }

    private def handleInitiateRotation(state: ControlPlaneState, cmd: InitiateRotationCommand): CpEf = {
      val now      = clock()
      val proofExp = Some(now.plusMillis(settings.genProofTtl.toMillis))
      val res = for {
        _      <- requireInitiateRole(cmd.scope, cmd.actor.role)
        _      <- requireAudit(cmd.actor)
        result <- state.ledger.initiateRotation(cmd.scope, cmd.expectedAreas, signer, now, cmd.jumpTo, proofExp)
      } yield result

      res match {
        case Left(err) =>
          Effect.reply(cmd.replyTo)(Left(err))
        case Right(init) =>
          val ev = RotationInitiated(
            scope = init.barrier.scope,
            targetGeneration = init.barrier.targetGeneration,
            expectedAreas = init.barrier.expectedAreas,
            maxIssuedExpiresAtMillis = state.ledger.maxIssuedExpiresAtMillisFor(init.barrier.scope),
            operatorId = cmd.actor.operatorId.trim,
            reason = cmd.actor.reason.trim,
            initiatedAtMillis = now.toEpochMilli
          )
          Effect.persist(ev).thenRun { updated =>
            barrierDriverActive = true
            callbacks.onBroadcastGeneration(init.barrier.expectedAreas, init.command)
            updated.barrierMeta.foreach(armTimersFor)
            cmd.replyTo ! Right(init.command)
          }
      }
    }

    private def handleRecordAreaAck(state: ControlPlaneState, cmd: RecordAreaAckCommand): CpEf =
      state.ledger.activeBarrier match {
        case None =>
          Effect.reply(cmd.replyTo)(Left(CoreRejectCodes.harmless(CoreRejectCodes.RotationNotActive)))
        case Some(barrier) if barrier.ackedAreas.contains(cmd.areaId) && cmd.ackGeneration == barrier.targetGeneration =>
          Effect.reply(cmd.replyTo)(Right(AreaAckResult(state.ledger, barrier, committed = false)))
        case Some(_) =>
          state.ledger.recordAreaAck(cmd.areaId, cmd.ackGeneration) match {
            case Left(err) =>
              Effect.reply(cmd.replyTo)(Left(err))
            case Right(res) if res.committed =>
              val ev = RotationCommitted(res.barrier.scope, res.barrier.targetGeneration, res.barrier.ackedAreas, clock().toEpochMilli)
              Effect.persist(ev).thenRun { _ =>
                barrierDriverActive = false
                cancelBarrierTimers()
                cmd.replyTo ! Right(res)
              }
            case Right(res) =>
              val ev = AreaRotationAckRecorded(cmd.areaId, cmd.ackGeneration, clock().toEpochMilli)
              Effect.persist(ev).thenReply(cmd.replyTo)(_ => Right(res))
          }
      }

    private def handleMarkStuck(state: ControlPlaneState, cmd: MarkRotationStuckCommand): CpEf =
      state.barrierMeta match {
        case None =>
          Effect.reply(cmd.replyTo)(Left(CoreRejectCodes.harmless(CoreRejectCodes.RotationNotActive)))
        case Some(meta) if meta.barrier.phase == RotationPhase.RotationInitiated =>
          val now     = clock()
          val elapsed = now.toEpochMilli - meta.initiatedAtMillis
          if (elapsed < settings.rotationStuckThreshold.toMillis) {
            Effect.reply(cmd.replyTo)(Left(CoreRejectCodes.harmless(CoreRejectCodes.RotationStuckThresholdNotElapsed)))
          } else {
            signForActiveBarrier(state.ledger, now) match {
              case Left(err) => Effect.reply(cmd.replyTo)(Left(err))
              case Right(resigned) =>
                val ev = RotationStuckMarked(meta.barrier.scope, meta.barrier.targetGeneration, meta.barrier.pendingAreas, now.toEpochMilli)
                Effect.persist(ev).thenRun { updated =>
                  callbacks.onBroadcastGeneration(meta.barrier.pendingAreas, resigned)
                  updated.barrierMeta.foreach { m =>
                    callbacks.onBarrierStuck(m.barrier, m.barrier.pendingAreas)
                    armEscalateAndResignTimers(m, now.toEpochMilli)
                  }
                  cmd.replyTo ! Right(resigned)
                }
            }
          }
        case Some(meta) =>
          val now = clock()
          signForActiveBarrier(state.ledger, now) match {
            case Left(err) => Effect.reply(cmd.replyTo)(Left(err))
            case Right(resigned) =>
              callbacks.onBroadcastGeneration(meta.barrier.pendingAreas, resigned)
              Effect.reply(cmd.replyTo)(Right(resigned))
          }
      }

    private def handleEscalate(state: ControlPlaneState, cmd: EscalateRotationCommand): CpEf =
      state.barrierMeta match {
        case None =>
          Effect.reply(cmd.replyTo)(Left(CoreRejectCodes.harmless(CoreRejectCodes.RotationNotActive)))
        case Some(meta) if meta.barrier.phase == RotationPhase.RotationInitiated =>
          Effect.reply(cmd.replyTo)(Left(CoreRejectCodes.harmless(CoreRejectCodes.RotationNotStuck)))
        case Some(meta) if meta.barrier.phase == RotationPhase.RotationEscalated =>
          Effect.reply(cmd.replyTo)(Right(state.toView(barrierDriverActive)))
        case Some(meta) =>
          val now     = clock()
          val elapsed = now.toEpochMilli - meta.initiatedAtMillis
          if (elapsed < settings.rotationEscalateThreshold.toMillis) {
            Effect.reply(cmd.replyTo)(Left(CoreRejectCodes.harmless(CoreRejectCodes.RotationEscalateThresholdNotElapsed)))
          } else {
            val ev = RotationEscalated(meta.barrier.scope, meta.barrier.targetGeneration, meta.barrier.pendingAreas, now.toEpochMilli)
            Effect.persist(ev).thenRun { updated =>
              updated.barrierMeta.foreach(m => callbacks.onBarrierEscalated(m.barrier, m.barrier.pendingAreas))
              cmd.replyTo ! Right(updated.toView(barrierDriverActive))
            }
          }
      }

    private def handleSupersede(state: ControlPlaneState, cmd: SupersedeRotationCommand): CpEf = {
      val now      = clock()
      val proofExp = Some(now.plusMillis(settings.genProofTtl.toMillis))
      val res = for {
        _       <- requireAdmin(cmd.actor.role)
        _       <- requireAudit(cmd.actor)
        prev    <- state.ledger.activeBarrier.toRight(CoreRejectCodes.harmless(CoreRejectCodes.RotationNotActive))
        supRes  <- state.ledger.supersedeActiveBarrier(cmd.scope, cmd.expectedAreas, cmd.jumpTo, signer, now, proofExp)
      } yield (prev, supRes)

      res match {
        case Left(err) =>
          Effect.reply(cmd.replyTo)(Left(err))
        case Right((prev, supRes)) =>
          val ev = RotationSuperseded(
            previousScope = prev.scope,
            previousTargetGeneration = prev.targetGeneration,
            newScope = supRes.barrier.scope,
            newTargetGeneration = supRes.barrier.targetGeneration,
            expectedAreas = supRes.barrier.expectedAreas,
            operatorId = cmd.actor.operatorId.trim,
            reason = cmd.actor.reason.trim,
            supersededAtMillis = now.toEpochMilli
          )
          Effect.persist(ev).thenRun { updated =>
            cancelBarrierTimers()
            callbacks.onBroadcastGeneration(supRes.barrier.expectedAreas, supRes.command)
            updated.barrierMeta.foreach(armTimersFor)
            cmd.replyTo ! Right(supRes.command)
          }
      }
    }

    private def handleUnlockWithExclusions(state: ControlPlaneState, cmd: UnlockBarrierWithExclusionsCommand): CpEf = {
      val now = clock()
      val res = for {
        _   <- requireAdmin(cmd.actor.role)
        _   <- requireAudit(cmd.actor)
        out <- state.ledger.commitBarrierWithExclusions(cmd.areasToExclude, cmd.fenceConfirmation, settings.maxExcludedAreas, now)
      } yield out

      res match {
        case Left(err) =>
          Effect.reply(cmd.replyTo)(Left(err))
        case Right(unlocked) =>
          val ev = RotationBarrierUnlockedManually(
            scope = unlocked.barrier.scope,
            targetGeneration = unlocked.barrier.targetGeneration,
            excludedAreas = unlocked.newlyExcludedAreas,
            fenceConfirmation = cmd.fenceConfirmation,
            operatorId = cmd.actor.operatorId.trim,
            reason = cmd.actor.reason.trim,
            unlockedAtMillis = now.toEpochMilli
          )
          Effect.persist(ev).thenRun { _ =>
            barrierDriverActive = false
            cancelBarrierTimers()
            cmd.replyTo ! Right(unlocked)
          }
      }
    }

    private def handleExcludedRejoined(state: ControlPlaneState, cmd: RecordExcludedAreaRejoinedCommand): CpEf = {
      val res = for {
        _   <- if (state.ledger.activeBarrier.isDefined) Left(CoreRejectCodes.harmless(CoreRejectCodes.RotationBarrierActive)) else Right(())
        _   <- if (!state.ledger.excludedAreas.contains(cmd.areaId)) Left(CoreRejectCodes.harmless(s"${CoreRejectCodes.ControlAreaNotExcluded}:${cmd.areaId.value}")) else Right(())
        _   <- if (!cmd.proofAckValid) Left(CoreRejectCodes.harmless(CoreRejectCodes.InvalidIssuerProof)) else Right(())
        out <- state.ledger.recordExcludedAreaRejoined(cmd.areaId, cmd.syncedGenerations)
      } yield out

      res match {
        case Left(err) =>
          Effect.reply(cmd.replyTo)(Left(err))
        case Right(rejoined) =>
          val ev = ExcludedAreaRejoined(
            areaId = cmd.areaId,
            syncedSystemGen = cmd.syncedGenerations.system,
            syncedAreaGen = cmd.syncedGenerations.areaGen(cmd.areaId),
            rejoinedAtMillis = clock().toEpochMilli
          )
          Effect.persist(ev).thenReply(cmd.replyTo)(_ => Right(rejoined))
      }
    }

    private def handleIssueToken(state: ControlPlaneState, cmd: IssueTokenCommand): CpEf = {
      val now = clock()
      val res = for {
        _      <- requireOperateRole(cmd.actor.role)
        _      <- requireAudit(cmd.actor)
        issued <- state.ledger.issueTokenAndTrack(cmd.scope, cmd.expiresAt, signer, now)
      } yield issued

      res match {
        case Left(err) =>
          Effect.reply(cmd.replyTo)(Left(err))
        case Right(issued) =>
          val tok = issued.issueToken.token
          val audit = TokenAuditRecord(
            tokenFingerprintSha256 = tokenFingerprintSha256(tok),
            issuerId = tok.proof.issuerId,
            keyId = tok.proof.keyId,
            scope = tok.scope,
            generations = tok.generations,
            expiresAtMillis = tok.expiresAt.toEpochMilli,
            issuedAtMillis = now.toEpochMilli,
            operatorId = cmd.actor.operatorId.trim,
            reason = cmd.actor.reason.trim
          )
          Effect.persist(TokenIssuedAudit(audit)).thenReply(cmd.replyTo)(_ => Right(issued.issueToken))
      }
    }

    private def handleUpsertBreakpoint(state: ControlPlaneState, cmd: UpsertBreakpointPolicyCommand): CpEf = {
      val res = for {
        _     <- requireOperateRole(cmd.actor.role)
        _     <- requireAudit(cmd.actor)
        scope <- validateBreakpointScope(cmd.scopeRequest)
      } yield BreakpointRule(cmd.ruleId, scope, cmd.attribution, clock().toEpochMilli)

      res match {
        case Left(err) =>
          Effect.reply(cmd.replyTo)(Left(err))
        case Right(rule) =>
          val ev = BreakpointPolicyUpserted(rule, cmd.actor.operatorId.trim, cmd.actor.reason.trim, rule.createdAtMillis)
          Effect.persist(ev).thenReply(cmd.replyTo)(updated => Right(updated.ledger.breakpointPolicy))
      }
    }

    private def handleRemoveBreakpoint(state: ControlPlaneState, cmd: RemoveBreakpointPolicyCommand): CpEf = {
      val res = for {
        _ <- requireOperateRole(cmd.actor.role)
        _ <- requireAudit(cmd.actor)
        _ <- if (state.ledger.breakpointPolicy.rules.contains(cmd.ruleId)) Right(())
             else Left(CoreRejectCodes.harmless(s"${CoreRejectCodes.BreakpointRuleNotFound}:${cmd.ruleId.value}"))
      } yield ()

      res match {
        case Left(err) =>
          Effect.reply(cmd.replyTo)(Left(err))
        case Right(_) =>
          val ev = BreakpointPolicyRemoved(cmd.ruleId, cmd.actor.operatorId.trim, cmd.actor.reason.trim, clock().toEpochMilli)
          Effect.persist(ev).thenReply(cmd.replyTo)(updated => Right(updated.ledger.breakpointPolicy))
      }
    }

    private def handleStuckTimerTick(state: ControlPlaneState): CpEf =
      onThresholdOrRearm(state, RotationPhase.RotationInitiated, settings.rotationStuckThreshold, StuckTimerKey, StuckTimerTick) {
        val ignore = ctx.system.ignoreRef[Either[RejectCode, UpdateAuthoritativeGeneration]]
        handleMarkStuck(state, MarkRotationStuckCommand(ignore))
      }

    private def handleEscalateTimerTick(state: ControlPlaneState): CpEf =
      onThresholdOrRearm(state, RotationPhase.RotationStuck, settings.rotationEscalateThreshold, EscalateTimerKey, EscalateTimerTick) {
        val ignore = ctx.system.ignoreRef[Either[RejectCode, ControlPlaneView]]
        handleEscalate(state, EscalateRotationCommand(ignore))
      }

    private def onThresholdOrRearm(
        state: ControlPlaneState,
        expectedPhase: RotationPhase,
        threshold: FiniteDuration,
        key: Any,
        tick: ControlPlaneCommand
    )(onElapsed: => CpEf): CpEf =
      state.barrierMeta match {
        case Some(meta) if meta.barrier.phase == expectedPhase =>
          val elapsed = clock().toEpochMilli - meta.initiatedAtMillis
          if (elapsed < threshold.toMillis) {
            timers.startSingleTimer(key, tick, math.max(1L, threshold.toMillis - elapsed).millis)
            Effect.none
          } else {
            onElapsed
          }
        case _ =>
          Effect.none
      }

    private def handleResignTimerTick(state: ControlPlaneState): CpEf = {
      state.barrierMeta.foreach(meta => resignAndBroadcast(state.ledger, meta.barrier.pendingAreas))
      Effect.none
    }

    private def resignAndBroadcast(ledger: ControlPlaneLedger, pendingAreas: Set[AreaId]): Unit =
      if (pendingAreas.nonEmpty) {
        signForActiveBarrier(ledger, clock()).foreach(cmd => callbacks.onBroadcastGeneration(pendingAreas, cmd))
      }

    private def signForActiveBarrier(ledger: ControlPlaneLedger, now: Instant): Either[RejectCode, UpdateAuthoritativeGeneration] =
      ledger.resignActiveBarrierCommand(signer, now, proofExpiresAt = Some(now.plusMillis(settings.genProofTtl.toMillis)))

    private def armTimersFor(meta: ActiveBarrierMetadata): Unit = {
      val nowMs = clock().toEpochMilli
      if (meta.barrier.phase == RotationPhase.RotationInitiated) {
        val remStuck = math.max(0L, (meta.initiatedAtMillis + settings.rotationStuckThreshold.toMillis) - nowMs)
        timers.startSingleTimer(StuckTimerKey, StuckTimerTick, remStuck.millis)
      } else if (meta.barrier.phase == RotationPhase.RotationStuck) {
        armEscalateAndResignTimers(meta, nowMs)
      } else {
        scheduleResignTimer()
      }
    }

    private def armEscalateAndResignTimers(meta: ActiveBarrierMetadata, nowMs: Long): Unit = {
      val remEsc = math.max(0L, (meta.initiatedAtMillis + settings.rotationEscalateThreshold.toMillis) - nowMs)
      timers.startSingleTimer(EscalateTimerKey, EscalateTimerTick, remEsc.millis)
      scheduleResignTimer()
    }

    private def scheduleResignTimer(): Unit =
      timers.startTimerWithFixedDelay(ResignTimerKey, ResignTimerTick, settings.rotationResignInterval)

    private def cancelBarrierTimers(): Unit = {
      timers.cancel(StuckTimerKey)
      timers.cancel(EscalateTimerKey)
      timers.cancel(ResignTimerKey)
    }

    private def requireInitiateRole(scope: RotationScope, role: ControlPlaneRole): Either[RejectCode, Unit] =
      scope match {
        case RotationScope.SystemScope =>
          if (role.isAdmin) Right(()) else Left(CoreRejectCodes.harmless(CoreRejectCodes.ControlPermissionDenied))
        case _ =>
          requireOperateRole(role)
      }

    private def requireOperateRole(role: ControlPlaneRole): Either[RejectCode, Unit] =
      if (role.canOperate) Right(()) else Left(CoreRejectCodes.harmless(CoreRejectCodes.ControlPermissionDenied))

    private def requireAdmin(role: ControlPlaneRole): Either[RejectCode, Unit] =
      if (role.isAdmin) Right(()) else Left(CoreRejectCodes.harmless(CoreRejectCodes.ControlAdminRequired))

    private def requireAudit(actor: ControlActorContext): Either[RejectCode, Unit] =
      if (actor.hasAudit) Right(()) else Left(CoreRejectCodes.harmless(CoreRejectCodes.ControlAuditRequired))

    private def validateBreakpointScope(req: BreakpointScopeRequest): Either[RejectCode, BreakpointScope.LotNodesScope] =
      req match {
        case BreakpointScopeRequest.GlobalSingleStepForbidden =>
          Left(CoreRejectCodes.harmless(CoreRejectCodes.BreakpointGlobalScopeForbidden))
        case BreakpointScopeRequest.LotNodes(wo, lots, nodes) =>
          BreakpointScope.LotNodesScope.create(wo, lots, nodes)
      }
  }
}

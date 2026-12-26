package net.imadz.monarch.persistence.workorder

import akka.actor.typed.Behavior
import akka.actor.typed.scaladsl.{Behaviors, TimerScheduler}
import akka.cluster.sharding.typed.scaladsl.EntityTypeKey
import akka.persistence.typed.scaladsl.{Effect, EventSourcedBehavior, RetentionCriteria}
import akka.persistence.typed.{PersistenceId, RecoveryCompleted}
import net.imadz.monarch.domain._

import java.time.Instant
import scala.concurrent.duration._

/** Event-sourced v0.4 `WorkOrderEntity` (Cluster Sharding compatible):
  *   - P3 5-state activation idempotency matrix (`Uninitialized` / `Active` / `Held` / `Terminal` / `Tombstoned`)
  *   - Hot retention grace period with crash-resilient one-shot `TombstoneTimerTick` & clock-skew auto-rearm (`R-13`)
  *   - Passive cursor `Feeder` backpressure (`Conwip` / `FirstAreaFull` / `Starved`) without cursor drift
  *   - Unified conservation & CONWIP ledger (`activeWip = inFlight + uncertainHeld + pendingBreakpoint`)
  *     excluding Fork side-branches (`countsTowardConservation = false`, `C-11`)
  */
object WorkOrderEntity {

  val TypeKey: EntityTypeKey[WorkOrderCommand] =
    EntityTypeKey[WorkOrderCommand]("MonarchWorkOrder")

  private case object TombstoneTimerKey

  def apply(
      workOrderId: WorkOrderId,
      settings: WorkOrderSettings,
      callbacks: WorkOrderCallbacks = WorkOrderCallbacks(),
      clock: () => Instant = () => Instant.now()
  ): Behavior[WorkOrderCommand] =
    applyWithRecoveryMode(workOrderId, settings, callbacks, clock, autoArmOnRecovery = true)

  private[workorder] def applyWithRecoveryMode(
      workOrderId: WorkOrderId,
      settings: WorkOrderSettings,
      callbacks: WorkOrderCallbacks,
      clock: () => Instant,
      autoArmOnRecovery: Boolean
  ): Behavior[WorkOrderCommand] =
    Behaviors.setup { _ =>
      Behaviors.withTimers { timers =>
        val runtime = new WorkOrderRuntime(
          workOrderId = workOrderId,
          settings = settings,
          callbacks = callbacks,
          clock = clock,
          timers = timers
        )
        EventSourcedBehavior[WorkOrderCommand, WorkOrderEvent, WorkOrderState](
          persistenceId = PersistenceId.ofUniqueId(persistenceIdFor(workOrderId)),
          emptyState = WorkOrderState.empty(workOrderId, settings.conwipLimit),
          commandHandler = runtime.handleCommand,
          eventHandler = (state, event) => state.applyEvent(event)
        ).receiveSignal {
          case (state, RecoveryCompleted) if autoArmOnRecovery =>
            runtime.onRecoveryCompleted(state)
        }.withRetention(
          RetentionCriteria.snapshotEvery(settings.snapshotEvery, settings.keepNSnapshots)
        ).withTagger(_ => Set(net.imadz.monarch.persistence.readside.MonarchProjectionTags.ReadSide))
      }
    }

  def persistenceIdFor(workOrderId: WorkOrderId): String =
    s"monarch-work-order|${workOrderId.value}"

  private final class WorkOrderRuntime(
      workOrderId: WorkOrderId,
      settings: WorkOrderSettings,
      callbacks: WorkOrderCallbacks,
      clock: () => Instant,
      timers: TimerScheduler[WorkOrderCommand]
  ) {
    import WorkOrderCommand._
    import WorkOrderEvent._

    type WoEf = Effect[WorkOrderEvent, WorkOrderState]

    private var tombstoneTimerActive: Boolean = false

    def onRecoveryCompleted(state: WorkOrderState): Unit =
      state.terminalPhase match {
        case Some(term) =>
          armTombstoneTimer(term.terminalAtMillis)
        case None =>
          tombstoneTimerActive = false
          timers.cancel(TombstoneTimerKey)
      }

    def handleCommand(state: WorkOrderState, cmd: WorkOrderCommand): WoEf = cmd match {
      case c: ActivateWorkOrderCommand   => handleActivate(state, c)
      case c: TransitionPhaseCommand     => handleTransitionPhase(state, c)
      case c: CompactTombstoneCommand    => handleCompactTombstone(state, c)
      case c: AdvanceFeederCursorCommand => handleAdvanceFeederCursor(state, c)
      case c: UpdateConwipCommand        => handleUpdateConwip(state, c)
      case c: GetWorkOrderSnapshot       => Effect.reply(c.replyTo)(state.toView(tombstoneTimerActive))
      case TombstoneTimerTick            => handleTombstoneTimerTick(state)
    }

    private def handleActivate(state: WorkOrderState, cmd: ActivateWorkOrderCommand): WoEf =
      if (cmd.request.workOrderId != workOrderId) {
        Effect.reply(cmd.replyTo)(Left(CoreRejectCodes.harmless(CoreRejectCodes.WorkOrderActivationParamConflict)))
      } else {
        (state.activationRecord, state.tombstone) match {
          case (None, None)       => activateFresh(cmd)
          case (Some(rec), _)     => replyExistingRecord(state, rec, cmd)
          case (None, Some(tomb)) => replyExistingTombstone(state, tomb, cmd)
        }
      }

    private def activateFresh(cmd: ActivateWorkOrderCommand): WoEf =
      if (cmd.totalRegisteredItems.exists(_ < 0L) || cmd.totalRegisteredAmountMinor.exists(_ < 0L)) {
        Effect.reply(cmd.replyTo)(Left(CoreRejectCodes.harmless(CoreRejectCodes.WoCountMismatch)))
      } else {
        val effectiveConwip = cmd.conwipLimit.getOrElse(settings.conwipLimit)
        val ev = WorkOrderActivated(
          activationKey = cmd.request.activationKey,
          workOrderId = workOrderId,
          paramFingerprint = cmd.request.paramFingerprint,
          parentActivationKey = cmd.request.parentActivationKey,
          conwipLimit = effectiveConwip,
          totalRegisteredItems = cmd.totalRegisteredItems,
          totalRegisteredAmountMinor = cmd.totalRegisteredAmountMinor,
          activatedAtMillis = clock().toEpochMilli
        )
        Effect.persist(ev).thenReply(cmd.replyTo) { updated =>
          tombstoneTimerActive = false
          Right(
            WorkOrderActivationReply(
              outcome = ActivationOutcome.Created(workOrderId, ev.activationKey, ev.parentActivationKey),
              emittedEvent = Some("WorkOrderActivated"),
              view = updated.toView(tombstoneTimerActive)
            )
          )
        }
      }

    private def replyExistingRecord(
        state: WorkOrderState,
        rec: ActivationRecord,
        cmd: ActivateWorkOrderCommand
    ): WoEf =
      if (rec.activationKey != cmd.request.activationKey || rec.paramFingerprint != cmd.request.paramFingerprint) {
        Effect.reply(cmd.replyTo)(Left(CoreRejectCodes.harmless(CoreRejectCodes.WorkOrderActivationParamConflict)))
      } else {
        val outcome = rec.phase match {
          case a: WorkOrderPhase.Active   => ActivationOutcome.AlreadyActive(rec.workOrderId, a)
          case h: WorkOrderPhase.Held     => ActivationOutcome.AlreadyHeld(rec.workOrderId, h)
          case t: WorkOrderPhase.Terminal => ActivationOutcome.AlreadyTerminal(rec.workOrderId, t.receiptRef, fromTombstone = false)
        }
        Effect.reply(cmd.replyTo)(Right(WorkOrderActivationReply(outcome, None, state.toView(tombstoneTimerActive))))
      }

    private def replyExistingTombstone(
        state: WorkOrderState,
        tomb: ActivationTombstone,
        cmd: ActivateWorkOrderCommand
    ): WoEf =
      if (tomb.activationKey != cmd.request.activationKey || tomb.paramFingerprint != cmd.request.paramFingerprint) {
        Effect.reply(cmd.replyTo)(Left(CoreRejectCodes.harmless(CoreRejectCodes.WorkOrderActivationParamConflict)))
      } else {
        val outcome = ActivationOutcome.AlreadyTerminal(tomb.workOrderId, tomb.terminalReceiptRef, fromTombstone = true)
        Effect.reply(cmd.replyTo)(Right(WorkOrderActivationReply(outcome, None, state.toView(tombstoneTimerActive))))
      }

    private def handleTransitionPhase(state: WorkOrderState, cmd: TransitionPhaseCommand): WoEf =
      state.activationRecord match {
        case None if state.tombstoned =>
          Effect.reply(cmd.replyTo)(Left(CoreRejectCodes.harmless(CoreRejectCodes.InvalidState)))
        case None =>
          Effect.reply(cmd.replyTo)(Left(CoreRejectCodes.harmless(CoreRejectCodes.WorkOrderNotActive)))
        case Some(rec) =>
          transitionFromRecord(state, rec, cmd)
      }

    private def transitionFromRecord(
        state: WorkOrderState,
        rec: ActivationRecord,
        cmd: TransitionPhaseCommand
    ): WoEf =
      (rec.phase, cmd.target) match {
        case (_: WorkOrderPhase.Terminal, _) =>
          Effect.reply(cmd.replyTo)(Left(CoreRejectCodes.harmless(CoreRejectCodes.InvalidState)))
        case (_, _: WorkOrderPhaseTarget.InvalidTarget) =>
          Effect.reply(cmd.replyTo)(Left(CoreRejectCodes.harmless(CoreRejectCodes.InvalidState)))
        case (_: WorkOrderPhase.Active, _: WorkOrderPhaseTarget.ToActive) =>
          Effect.reply(cmd.replyTo)(Right(WorkOrderMutationReply(None, state.toView(tombstoneTimerActive))))
        case (_: WorkOrderPhase.Held, _: WorkOrderPhaseTarget.ToHeld) =>
          Effect.reply(cmd.replyTo)(Right(WorkOrderMutationReply(None, state.toView(tombstoneTimerActive))))
        case (_, _: WorkOrderPhaseTarget.ToTerminal) if hasOpenWorkInProgress(state) =>
          Effect.reply(cmd.replyTo)(Left(CoreRejectCodes.harmless(WorkOrderRejectCodes.ActiveWipNonZero)))
        case (_, WorkOrderPhaseTarget.ToActive(stage)) =>
          persistPhaseChange(WorkOrderPhase.Active(stage), cmd.replyTo)
        case (_, WorkOrderPhaseTarget.ToHeld(reason)) =>
          persistPhaseChange(WorkOrderPhase.Held(reason), cmd.replyTo)
        case (_, WorkOrderPhaseTarget.ToTerminal(receiptRef)) =>
          val nowMs = clock().toEpochMilli
          val term  = WorkOrderPhase.Terminal(receiptRef, nowMs)
          Effect.persist(WorkOrderPhaseChanged(term, nowMs)).thenRun { updated =>
            armTombstoneTimer(nowMs)
            cmd.replyTo ! Right(WorkOrderMutationReply(Some("WorkOrderPhaseChanged"), updated.toView(tombstoneTimerActive)))
          }
      }

    private def hasOpenWorkInProgress(state: WorkOrderState): Boolean =
      state.activeWipItems != 0L ||
        state.activeWipBytes != 0L ||
        state.inFlightAmountMinor != 0L ||
        state.uncertainHeldAmountMinor != 0L ||
        state.pendingBreakpointAmountMinor != 0L

    private def persistPhaseChange(
        nextPhase: WorkOrderPhase,
        replyTo: akka.actor.typed.ActorRef[Either[RejectCode, WorkOrderMutationReply]]
    ): WoEf =
      Effect.persist(WorkOrderPhaseChanged(nextPhase, clock().toEpochMilli)).thenReply(replyTo) { updated =>
        Right(WorkOrderMutationReply(Some("WorkOrderPhaseChanged"), updated.toView(tombstoneTimerActive)))
      }

    private def handleCompactTombstone(state: WorkOrderState, cmd: CompactTombstoneCommand): WoEf =
      if (state.tombstoned) {
        Effect.reply(cmd.replyTo)(Right(WorkOrderMutationReply(None, state.toView(tombstoneTimerActive))))
      } else {
        state.activationRecord match {
          case None =>
            Effect.reply(cmd.replyTo)(Left(CoreRejectCodes.harmless(CoreRejectCodes.WorkOrderNotActive)))
          case Some(rec) =>
            rec.phase match {
              case WorkOrderPhase.Terminal(receiptRef, terminalAtMillis) =>
                val nowMs   = clock().toEpochMilli
                val elapsed = nowMs - terminalAtMillis
                if (elapsed < settings.retentionPolicy.terminalGracePeriodMillis) {
                  Effect.reply(cmd.replyTo)(Left(CoreRejectCodes.harmless(WorkOrderRejectCodes.GracePeriodNotElapsed)))
                } else {
                  val tomb = ActivationTombstone(
                    activationKey = rec.activationKey,
                    workOrderId = rec.workOrderId,
                    paramFingerprint = rec.paramFingerprint,
                    terminalReceiptRef = receiptRef,
                    terminalAtMillis = terminalAtMillis
                  )
                  Effect.persist(WorkOrderTombstoned(tomb, nowMs)).thenRun { updated =>
                    cancelTombstoneTimer()
                    callbacks.onTombstoned(tomb)
                    cmd.replyTo ! Right(WorkOrderMutationReply(Some("WorkOrderTombstoned"), updated.toView(tombstoneTimerActive)))
                  }
                }
              case _ =>
                Effect.reply(cmd.replyTo)(Left(CoreRejectCodes.harmless(CoreRejectCodes.InvalidState)))
            }
        }
      }

    private def handleTombstoneTimerTick(state: WorkOrderState): WoEf =
      state.activationRecord.flatMap(rec => state.terminalPhase.map(term => (rec, term))) match {
        case None =>
          cancelTombstoneTimer()
          Effect.none
        case Some(_) if !tombstoneTimerActive =>
          Effect.none
        case Some((rec, term)) =>
          val nowMs   = clock().toEpochMilli
          val elapsed = nowMs - term.terminalAtMillis
          val grace   = settings.retentionPolicy.terminalGracePeriodMillis
          if (elapsed < grace) {
            timers.startSingleTimer(TombstoneTimerKey, TombstoneTimerTick, math.max(1L, grace - elapsed).millis)
            tombstoneTimerActive = true
            Effect.none
          } else {
            val tomb = ActivationTombstone(
              activationKey = rec.activationKey,
              workOrderId = rec.workOrderId,
              paramFingerprint = rec.paramFingerprint,
              terminalReceiptRef = term.receiptRef,
              terminalAtMillis = term.terminalAtMillis
            )
            Effect.persist(WorkOrderTombstoned(tomb, nowMs)).thenRun { _ =>
              cancelTombstoneTimer()
              callbacks.onTombstoned(tomb)
            }
          }
      }

    private def handleAdvanceFeederCursor(state: WorkOrderState, cmd: AdvanceFeederCursorCommand): WoEf =
      if (state.phaseName != "Active") {
        Effect.reply(cmd.replyTo)(Left(CoreRejectCodes.harmless(CoreRejectCodes.WorkOrderNotActive)))
      } else {
        cmd.outcome match {
          case d: FeederAdvanceOutcome.Dispatched       => handleFeederDispatched(state, d, cmd.replyTo)
          case b: FeederAdvanceOutcome.BusinessRejected => handleFeederBusinessRejected(state, b, cmd.replyTo)
          case n: FeederAdvanceOutcome.NotAccepted      => handleFeederBlocked(state, "NotAccepted", n.blockedBy, Some(n.reason), cmd.replyTo)
          case FeederAdvanceOutcome.Starved             => handleFeederBlocked(state, "Starved", FeederBlockedBy.Starved, None, cmd.replyTo)
        }
      }

    private def handleFeederDispatched(
        state: WorkOrderState,
        d: FeederAdvanceOutcome.Dispatched,
        replyTo: akka.actor.typed.ActorRef[Either[RejectCode, WorkOrderMutationReply]]
    ): WoEf =
      validateDispatched(state, d) match {
        case Left(err) =>
          Effect.reply(replyTo)(Left(err))
        case Right(()) =>
          val ev = FeederCursorAdvanced(
            outcomeKind = "Dispatched",
            feederBlockedBy = FeederBlockedBy.None,
            nextCursor = d.entry.nextCursor,
            processBatchId = Some(d.batchId),
            itemKey = Some(d.entry.itemKey),
            itemCount = d.entry.itemCount,
            amountMinor = d.entry.amountMinor,
            byteSize = d.entry.byteSize,
            rejectCode = None,
            atMillis = clock().toEpochMilli
          )
          Effect.persist(ev).thenReply(replyTo) { updated =>
            Right(WorkOrderMutationReply(Some("FeederCursorAdvanced"), updated.toView(tombstoneTimerActive)))
          }
      }

    private def validateDispatched(state: WorkOrderState, d: FeederAdvanceOutcome.Dispatched): Either[RejectCode, Unit] =
      if (hasInvalidPullUpperBounds(state, d)) {
        Left(CoreRejectCodes.harmless(CoreRejectCodes.InvalidPullBudget))
      } else if (exceedsConwipCeiling(state, d)) {
        Left(CoreRejectCodes.harmless(CoreRejectCodes.WorkOrderConwipLimitReached))
      } else {
        validateDispatchedEntry(state, d)
      }

    private def hasInvalidPullUpperBounds(state: WorkOrderState, d: FeederAdvanceOutcome.Dispatched): Boolean =
      d.upperBoundItems <= 0L ||
        d.upperBoundBytes.exists(_ <= 0L) ||
        (state.conwipLimit.maxInFlightBytes.isDefined && d.upperBoundBytes.isEmpty)

    private def exceedsConwipCeiling(state: WorkOrderState, d: FeederAdvanceOutcome.Dispatched): Boolean =
      state.activeWipItems + d.upperBoundItems > state.conwipLimit.maxInFlightItems ||
        ((state.conwipLimit.maxInFlightBytes, d.upperBoundBytes) match {
          case (Some(lim), Some(ub)) => state.activeWipBytes + ub > lim
          case _                     => false
        })

    private def validateDispatchedEntry(state: WorkOrderState, d: FeederAdvanceOutcome.Dispatched): Either[RejectCode, Unit] = {
      val e = d.entry
      if (e.itemCount <= 0L || e.amountMinor < 0L || e.byteSize < 0L) {
        Left(CoreRejectCodes.harmless(CoreRejectCodes.InvalidPullBudget))
      } else if (e.itemCount > d.upperBoundItems || d.upperBoundBytes.exists(e.byteSize > _)) {
        Left(CoreRejectCodes.harmless(CoreRejectCodes.FeederSliceExceedsBound))
      } else {
        validateItemUniquenessAndTotals(state, e)
      }
    }

    private def handleFeederBusinessRejected(
        state: WorkOrderState,
        b: FeederAdvanceOutcome.BusinessRejected,
        replyTo: akka.actor.typed.ActorRef[Either[RejectCode, WorkOrderMutationReply]]
    ): WoEf = {
      val check =
        if (b.entry.itemCount <= 0L || b.entry.amountMinor < 0L) Left(CoreRejectCodes.harmless(CoreRejectCodes.InvalidPullBudget))
        else validateItemUniquenessAndTotals(state, b.entry)

      check match {
        case Left(err) =>
          Effect.reply(replyTo)(Left(err))
        case Right(()) =>
          val ev = FeederCursorAdvanced(
            outcomeKind = "BusinessRejected",
            feederBlockedBy = FeederBlockedBy.None,
            nextCursor = b.entry.nextCursor,
            processBatchId = None,
            itemKey = Some(b.entry.itemKey),
            itemCount = b.entry.itemCount,
            amountMinor = b.entry.amountMinor,
            byteSize = 0L,
            rejectCode = Some(b.reason),
            atMillis = clock().toEpochMilli
          )
          Effect.persist(ev).thenReply(replyTo) { updated =>
            Right(WorkOrderMutationReply(Some("FeederCursorAdvanced"), updated.toView(tombstoneTimerActive)))
          }
      }
    }

    private def validateItemUniquenessAndTotals(state: WorkOrderState, e: FeederItemEntry): Either[RejectCode, Unit] =
      if (state.processedItemKeys.contains(e.itemKey)) {
        Left(CoreRejectCodes.harmless(CoreRejectCodes.FeederItemAlreadyProcessed))
      } else if (
        state.totalRegisteredItems.exists(total => state.scannedItems + e.itemCount > total) ||
        state.totalRegisteredAmountMinor.exists(total => state.scannedAmountMinor + e.amountMinor > total)
      ) {
        Left(CoreRejectCodes.harmless(CoreRejectCodes.WoCountMismatch))
      } else {
        Right(())
      }

    private def handleFeederBlocked(
        state: WorkOrderState,
        outcomeKind: String,
        targetBlockedBy: FeederBlockedBy,
        reasonOpt: Option[RejectCode],
        replyTo: akka.actor.typed.ActorRef[Either[RejectCode, WorkOrderMutationReply]]
    ): WoEf =
      if (state.feederBlockedBy == targetBlockedBy) {
        Effect.reply(replyTo)(Right(WorkOrderMutationReply(None, state.toView(tombstoneTimerActive))))
      } else {
        val ev = FeederCursorAdvanced(
          outcomeKind = outcomeKind,
          feederBlockedBy = targetBlockedBy,
          nextCursor = state.feederCursor,
          processBatchId = None,
          itemKey = None,
          itemCount = 0L,
          amountMinor = 0L,
          byteSize = 0L,
          rejectCode = reasonOpt,
          atMillis = clock().toEpochMilli
        )
        Effect.persist(ev).thenReply(replyTo) { updated =>
          Right(WorkOrderMutationReply(Some("FeederCursorAdvanced"), updated.toView(tombstoneTimerActive)))
        }
      }

    private def handleUpdateConwip(state: WorkOrderState, cmd: UpdateConwipCommand): WoEf =
      if (state.phaseName == "Uninitialized") {
        Effect.reply(cmd.replyTo)(Left(CoreRejectCodes.harmless(CoreRejectCodes.WorkOrderNotActive)))
      } else if (state.phaseName == "Terminal" || state.phaseName == "Tombstoned") {
        Effect.reply(cmd.replyTo)(Left(CoreRejectCodes.harmless(CoreRejectCodes.InvalidState)))
      } else if (!cmd.countsTowardConservation) {
        Effect.reply(cmd.replyTo)(Right(WorkOrderMutationReply(None, state.toView(tombstoneTimerActive))))
      } else {
        applyConwipDelta(state, cmd)
      }

    private def applyConwipDelta(state: WorkOrderState, cmd: UpdateConwipCommand): WoEf =
      validateConwipConservation(state, cmd) match {
        case Left(err) =>
          Effect.reply(cmd.replyTo)(Left(err))
        case Right(isZeroDelta) if isZeroDelta =>
          Effect.reply(cmd.replyTo)(Right(WorkOrderMutationReply(None, state.toView(tombstoneTimerActive))))
        case Right(_) =>
          val nextActiveWip =
            (state.inFlightItems + cmd.deltaInFlightItems) +
              (state.uncertainHeldItems + cmd.deltaUncertainHeldItems) +
              (state.pendingBreakpointItems + cmd.deltaPendingBreakpointItems)
          val nextActiveWipBytes = state.activeWipBytes + cmd.deltaActiveWipBytes
          val clearsConwip = shouldClearConwipBlock(state, nextActiveWip, nextActiveWipBytes)
          val nextBlocked  = if (clearsConwip) FeederBlockedBy.None else state.feederBlockedBy
          val ev = WorkOrderConwipUpdated(
            deltaInFlightItems = cmd.deltaInFlightItems,
            deltaUncertainHeldItems = cmd.deltaUncertainHeldItems,
            deltaPendingBreakpointItems = cmd.deltaPendingBreakpointItems,
            deltaCompletedItems = cmd.deltaCompletedItems,
            deltaFailedItems = cmd.deltaFailedItems,
            deltaInFlightAmountMinor = cmd.deltaInFlightAmountMinor,
            deltaUncertainHeldAmountMinor = cmd.deltaUncertainHeldAmountMinor,
            deltaPendingBreakpointAmountMinor = cmd.deltaPendingBreakpointAmountMinor,
            deltaCompletedAmountMinor = cmd.deltaCompletedAmountMinor,
            deltaFailedAmountMinor = cmd.deltaFailedAmountMinor,
            deltaActiveWipBytes = cmd.deltaActiveWipBytes,
            nextFeederBlockedBy = nextBlocked,
            atMillis = clock().toEpochMilli
          )
          Effect.persist(ev).thenRun { updated =>
            if (clearsConwip) {
              callbacks.onConwipHeadroomReopened(workOrderId, updated.activeWipItems)
            }
            cmd.replyTo ! Right(WorkOrderMutationReply(Some("WorkOrderConwipUpdated"), updated.toView(tombstoneTimerActive)))
          }
      }

    private def shouldClearConwipBlock(state: WorkOrderState, nextActiveWip: Long, nextActiveWipBytes: Long): Boolean =
      state.feederBlockedBy == FeederBlockedBy.Conwip &&
        (nextActiveWip < state.activeWipItems || nextActiveWipBytes < state.activeWipBytes) &&
        nextActiveWip < state.conwipLimit.maxInFlightItems &&
        state.conwipLimit.maxInFlightBytes.forall(lim => nextActiveWipBytes < lim)

    private def validateConwipConservation(state: WorkOrderState, cmd: UpdateConwipCommand): Either[RejectCode, Boolean] =
      if (isItemConservationBroken(state, cmd) || isAmountOrByteConservationBroken(state, cmd)) {
        Left(CoreRejectCodes.harmless(CoreRejectCodes.OutcomeConservationBroken))
      } else {
        Right(isZeroConwipDelta(cmd))
      }

    private def isItemConservationBroken(state: WorkOrderState, cmd: UpdateConwipCommand): Boolean =
      cmd.deltaCompletedItems < 0L ||
        cmd.deltaFailedItems < 0L ||
        state.inFlightItems + cmd.deltaInFlightItems < 0L ||
        state.uncertainHeldItems + cmd.deltaUncertainHeldItems < 0L ||
        state.pendingBreakpointItems + cmd.deltaPendingBreakpointItems < 0L ||
        (cmd.deltaInFlightItems + cmd.deltaUncertainHeldItems + cmd.deltaPendingBreakpointItems + cmd.deltaCompletedItems + cmd.deltaFailedItems != 0L)

    private def isAmountOrByteConservationBroken(state: WorkOrderState, cmd: UpdateConwipCommand): Boolean =
      isAmountConservationBroken(state, cmd) || isByteConservationBroken(state, cmd)

    private def isAmountConservationBroken(state: WorkOrderState, cmd: UpdateConwipCommand): Boolean =
      cmd.deltaCompletedAmountMinor < 0L ||
        cmd.deltaFailedAmountMinor < 0L ||
        state.inFlightAmountMinor + cmd.deltaInFlightAmountMinor < 0L ||
        state.uncertainHeldAmountMinor + cmd.deltaUncertainHeldAmountMinor < 0L ||
        state.pendingBreakpointAmountMinor + cmd.deltaPendingBreakpointAmountMinor < 0L ||
        (cmd.deltaInFlightAmountMinor + cmd.deltaUncertainHeldAmountMinor + cmd.deltaPendingBreakpointAmountMinor + cmd.deltaCompletedAmountMinor + cmd.deltaFailedAmountMinor != 0L)

    private def isByteConservationBroken(state: WorkOrderState, cmd: UpdateConwipCommand): Boolean =
      cmd.deltaActiveWipBytes > 0L || state.activeWipBytes + cmd.deltaActiveWipBytes < 0L

    private def isZeroConwipDelta(cmd: UpdateConwipCommand): Boolean =
      Seq(
        cmd.deltaInFlightItems,
        cmd.deltaUncertainHeldItems,
        cmd.deltaPendingBreakpointItems,
        cmd.deltaCompletedItems,
        cmd.deltaFailedItems,
        cmd.deltaInFlightAmountMinor,
        cmd.deltaUncertainHeldAmountMinor,
        cmd.deltaPendingBreakpointAmountMinor,
        cmd.deltaCompletedAmountMinor,
        cmd.deltaFailedAmountMinor,
        cmd.deltaActiveWipBytes
      ).forall(_ == 0L)

    private def armTombstoneTimer(terminalAtMillis: Long): Unit = {
      val nowMs = clock().toEpochMilli
      val rem   = math.max(0L, (terminalAtMillis + settings.retentionPolicy.terminalGracePeriodMillis) - nowMs)
      timers.startSingleTimer(TombstoneTimerKey, TombstoneTimerTick, rem.millis)
      tombstoneTimerActive = true
    }

    private def cancelTombstoneTimer(): Unit = {
      timers.cancel(TombstoneTimerKey)
      tombstoneTimerActive = false
    }
  }
}

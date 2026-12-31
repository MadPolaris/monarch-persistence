package net.imadz.monarch.persistence.custody

import akka.actor.typed.scaladsl.Behaviors
import akka.actor.typed.{ActorRef, Behavior}
import net.imadz.monarch.domain._
import net.imadz.monarch.persistence.controlplane.{BreakpointWaitEntryView, ControlPlaneCommand}
import net.imadz.monarch.persistence.custody.CustodyDeliveryCommand._
import net.imadz.monarch.persistence.equipment.HostFeedbackEnvelope

import java.time.Instant
import java.util.concurrent.atomic.AtomicLong

/** Thin, ephemeral, problem-space core `CustodyDeliveryCoordinator` actor (`W2b4-07b1`, `<= 390` LOC, `CCN <= 10`, zero
  * `var`, zero `case _`, zero business words).
  *
  * Delegates durable facts to the event-sourced aggregates while enforcing mutually exclusive lifecycle transitions via
  * `BatchStage` and `TransferPhase`.
  */
object CustodyDeliveryCoordinator {

  private[custody] val DivertReasonLabel: String = "reservation-expired"

  def apply[In <: BatchInputShape[_], RawFeedback, Out](
      settings: CustodyDeliverySettings,
      observers: CustodyDeliveryObservers = CustodyDeliveryObservers.NoOp,
      clock: () => Instant = () => Instant.now()
  ): Behavior[CustodyDeliveryCommand[In, RawFeedback, Out]] =
    Behaviors.setup { ctx =>
      val seqCounter = new AtomicLong(0L)
      val launcher =
        new CustodyDeliveryTransferLauncher[In, RawFeedback, Out](settings, observers, clock, seqCounter, ctx)
      val hostOps = new CustodyDeliveryHostOps[In, RawFeedback, Out](settings, observers, launcher, ctx)
      val entryFlow = new CustodyDeliveryEntryFlow[In, RawFeedback, Out](settings, hostOps, ctx)
      val terminalOps =
        new CustodyDeliveryTerminalOps[In, RawFeedback, Out](settings, observers, clock, launcher, ctx)
      val workflow =
        new CustodyDeliveryWorkflow[In, RawFeedback, Out](settings, observers, launcher, terminalOps, ctx)
      val transferTransitions =
        new CustodyDeliveryTransferTransitions[In, RawFeedback, Out](observers, clock, launcher, ctx)
      val hostOutboxTransitions =
        new CustodyDeliveryHostOutboxTransitions[In, RawFeedback, Out](observers, hostOps, transferTransitions)
      val runner = new CoordinatorRunner[In, RawFeedback, Out](
        settings,
        observers,
        clock,
        launcher,
        hostOps,
        entryFlow,
        workflow,
        transferTransitions,
        hostOutboxTransitions,
        ctx
      )
      runner.running(CoordinatorState.empty[In, RawFeedback, Out])
    }

  private final class CoordinatorRunner[In <: BatchInputShape[_], RawFeedback, Out](
      settings: CustodyDeliverySettings,
      observers: CustodyDeliveryObservers,
      clock: () => Instant,
      launcher: CustodyDeliveryTransferLauncher[In, RawFeedback, Out],
      hostOps: CustodyDeliveryHostOps[In, RawFeedback, Out],
      entryFlow: CustodyDeliveryEntryFlow[In, RawFeedback, Out],
      workflow: CustodyDeliveryWorkflow[In, RawFeedback, Out],
      transferTransitions: CustodyDeliveryTransferTransitions[In, RawFeedback, Out],
      hostOutboxTransitions: CustodyDeliveryHostOutboxTransitions[In, RawFeedback, Out],
      ctx: akka.actor.typed.scaladsl.ActorContext[CustodyDeliveryCommand[In, RawFeedback, Out]]
  ) {

    private val ignoreBpWaitReply: ActorRef[Either[RejectCode, BreakpointWaitEntryView]] =
      ctx.system.ignoreRef[Either[RejectCode, BreakpointWaitEntryView]]
    private val ignoreBoolReply: ActorRef[Boolean] =
      ctx.system.ignoreRef[Boolean]

    def running(
        state: CoordinatorState[In, RawFeedback, Out]
    ): Behavior[CustodyDeliveryCommand[In, RawFeedback, Out]] =
      Behaviors.receiveMessage {
        case ext: CustodyDeliveryExternalCommand[In, RawFeedback, Out] => running(handleExternal(state, ext))
        case cb: CustodyDeliveryCallbackCommand[In, RawFeedback, Out] => running(handleCallback(state, cb))
        case int: CustodyDeliveryInternalCommand[In, RawFeedback, Out] => running(handleInternal(state, int))
      }

    private def handleExternal(
        state: CoordinatorState[In, RawFeedback, Out],
        msg: CustodyDeliveryExternalCommand[In, RawFeedback, Out]
    ): CoordinatorState[In, RawFeedback, Out] = msg match {
      case c: BindTopologyCommand[In, RawFeedback, Out] =>
        val next = state.copy(topology = Some(c.topology))
        c.replyTo ! Right(next.toView)
        next
      case c: RegisterWorkOrderCommand[In, RawFeedback, Out] => handleRegisterWorkOrder(state, c)
      case c: RegisterLotCommand[In, RawFeedback, Out] => handleRegisterLot(state, c)
      case c: UpdateLotTokenCacheCommand[In, RawFeedback, Out] => handleUpdateLotToken(state, c)
      case c: SubmitEntryBatchCommand[In, RawFeedback, Out] => handleSubmitEntry(state, c)
      case c: DrainStagedForAreaCommand[In, RawFeedback, Out] => handleDrainStaged(state, c)
      case c: TriggerAreaPullCommand[In, RawFeedback, Out] =>
        hostOutboxTransitions.triggerHostPull(state, c.areaId, c.equipmentId, Some(c.replyTo))
      case c: GetCoordinatorSnapshot[In, RawFeedback, Out] =>
        c.replyTo ! state.toView
        state
    }

    private def handleCallback(
        state: CoordinatorState[In, RawFeedback, Out],
        msg: CustodyDeliveryCallbackCommand[In, RawFeedback, Out]
    ): CoordinatorState[In, RawFeedback, Out] = msg match {
      case cb: CustodyDeliveryLotControlCallback[In, RawFeedback, Out] => handleLotControlCallback(state, cb)
      case cb: CustodyDeliveryHostCustodyCallback[In, RawFeedback, Out] => handleHostCustodyCallback(state, cb)
    }

    private def handleLotControlCallback(
        state: CoordinatorState[In, RawFeedback, Out],
        msg: CustodyDeliveryLotControlCallback[In, RawFeedback, Out]
    ): CoordinatorState[In, RawFeedback, Out] = msg match {
      case c: BroadcastGenerationCommand[In, RawFeedback, Out] =>
        state.topology.foreach(topo => hostOps.broadcastGeneration(topo, c.targetAreas, c.update))
        state
      case c: HandleHostOutboxFeedback[In, RawFeedback, Out] => handleOutboxFeedback(state, c.envelope)
      case c: TrackLotBreakpointWait[In, RawFeedback, Out] => handleTrackBreakpointWait(state, c)
      case c: ClearLotBreakpointWait[In, RawFeedback, Out] => handleClearBreakpointWait(state, c)
    }

    private def handleHostCustodyCallback(
        state: CoordinatorState[In, RawFeedback, Out],
        msg: CustodyDeliveryHostCustodyCallback[In, RawFeedback, Out]
    ): CoordinatorState[In, RawFeedback, Out] = msg match {
      case c: NotifyHostAvailable[In, RawFeedback, Out] => hostOutboxTransitions.handleNotifyHostAvailable(state, c)
      case c: HandleHostPrepareRejected[In, RawFeedback, Out] =>
        val knownEab = state.findBatchByHost(c.areaId, c.fact.equipmentId).map(_._2)
        state.topology.foreach(topo => hostOps.handlePrepareRejected(topo, c.areaId, c.fact, knownEab))
        state
      case c: HandleHostProgressReport[In, RawFeedback, Out] =>
        val knownBatch = state.findBatchByEab(c.equipmentAreaBatchId).map(_.ctx)
        state.topology.foreach(topo =>
          hostOps.handleProgressReport(
            topo,
            state.activeBatchMap,
            knownBatch,
            c.areaId,
            c.equipmentId,
            c.equipmentAreaBatchId,
            c.rawFeedback
          )
        )
        state
      case c: HandlePoolReservationExpired[In, RawFeedback, Out] => handlePoolReservationExpired(state, c)
      case c: HandleTransferReservationLost[In, RawFeedback, Out] => handleTransferReservationLost(state, c)
      case c: HandleTransferTerminal[In, RawFeedback, Out] => transferTransitions.handleTransferTerminal(state, c.view)
      case c: NotifyConwipHeadroomReopened[In, RawFeedback, Out] =>
        observers.onConwipHeadroomReopened(c.workOrderId, c.activeWipItems)
        state
    }

    private def handleInternal(
        state: CoordinatorState[In, RawFeedback, Out],
        msg: CustodyDeliveryInternalCommand[In, RawFeedback, Out]
    ): CoordinatorState[In, RawFeedback, Out] = msg match {
      case t: CustodyDeliveryTransferInternal[In, RawFeedback, Out] =>
        transferTransitions.handleTransferInternal(state, t)
      case h: CustodyDeliveryHostInternal[In, RawFeedback, Out] =>
        hostOutboxTransitions.handleHostInternal(state, h)
      case o: CustodyDeliveryOutboxInternal[In, RawFeedback, Out] =>
        hostOutboxTransitions.handleOutboxInternal(state, o)
    }

    // ---- External Command Handlers ----

    private def handleRegisterWorkOrder(
        state: CoordinatorState[In, RawFeedback, Out],
        c: RegisterWorkOrderCommand[In, RawFeedback, Out]
    ): CoordinatorState[In, RawFeedback, Out] = state.topology match {
      case None =>
        c.replyTo ! Left(CoreRejectCodes.harmless(CustodyDeliveryRuntimeRejectCodes.TopologyNotBound))
        state
      case Some(topo) =>
        if (c.workOrderId.value.trim.isEmpty) {
          c.replyTo ! Left(
            CoreRejectCodes.harmless(s"${CustodyDeliveryRuntimeRejectCodes.InvalidBootstrapConfig}:workOrderId")
          )
          state
        } else if (c.workOrderId != topo.registry.workOrderId) {
          c.replyTo ! Left(
            CoreRejectCodes.harmless(s"${CustodyDeliveryRuntimeRejectCodes.UnknownWorkOrder}:${c.workOrderId.value}")
          )
          state
        } else {
          val updated = topo.copy(workOrders = topo.workOrders.updated(c.workOrderId, c.workOrderRef))
          val next = state.copy(topology = Some(updated))
          c.replyTo ! Right(next.toView)
          next
        }
    }

    private def handleRegisterLot(
        state: CoordinatorState[In, RawFeedback, Out],
        c: RegisterLotCommand[In, RawFeedback, Out]
    ): CoordinatorState[In, RawFeedback, Out] =
      validateRegisterLot(state, c) match {
        case Left(err) =>
          c.replyTo ! Left(err)
          state
        case Right(topo) =>
          val updated = topo.copy(lots = topo.lots.updated(c.lotId, c.lotRef))
          val next = state.copy(topology = Some(updated)).withLotRegistered(c.lotId, c.initialToken, c.originalLotId)
          c.replyTo ! Right(next.toView)
          next
      }

    private def validateRegisterLot(
        state: CoordinatorState[In, RawFeedback, Out],
        c: RegisterLotCommand[In, RawFeedback, Out]
    ): Either[RejectCode, CoordinatorTopology[In, RawFeedback, Out]] =
      for {
        topo <- state.topology.toRight(CoreRejectCodes.harmless(CustodyDeliveryRuntimeRejectCodes.TopologyNotBound))
        _ <- validateOptionalOriginalLotId(state, c.lotId, c.originalLotId)
        _ <- CustodyDeliveryPlanner.validateLotTokenScope(c.initialToken, Some(topo.registry.workOrderId), c.lotId)
      } yield topo

    private def validateOptionalOriginalLotId(
        state: CoordinatorState[In, RawFeedback, Out],
        lotId: LotId,
        originalLotIdOpt: Option[OriginalLotId]
    ): Either[RejectCode, Unit] = originalLotIdOpt match {
      case None => Right(())
      case Some(orig) if orig.value.trim.isEmpty =>
        Left(CoreRejectCodes.harmless(s"${CustodyDeliveryRuntimeRejectCodes.InvalidBootstrapConfig}:originalLotId"))
      case Some(orig) if state.hasOriginalLotBoundToOther(lotId, orig) =>
        Left(CoreRejectCodes.harmless(s"${CustodyDeliveryRuntimeRejectCodes.DuplicateEntityId}:${orig.value}"))
      case Some(orig) =>
        state.boundOriginalLotFor(lotId) match {
          case Some(existing) if existing != orig =>
            Left(CoreRejectCodes.harmless(s"${CustodyDeliveryRuntimeRejectCodes.InvalidBootstrapConfig}:originalLotId"))
          case Some(_) | None => Right(())
        }
    }

    private def handleUpdateLotToken(
        state: CoordinatorState[In, RawFeedback, Out],
        c: UpdateLotTokenCacheCommand[In, RawFeedback, Out]
    ): CoordinatorState[In, RawFeedback, Out] = state.topology match {
      case None =>
        c.replyTo ! Left(CoreRejectCodes.harmless(CustodyDeliveryRuntimeRejectCodes.TopologyNotBound))
        state
      case Some(topo) =>
        if (!topo.lots.contains(c.lotId)) {
          c.replyTo ! Left(CoreRejectCodes.harmless(s"${CustodyDeliveryRejectCodes.UnknownLot}:${c.lotId.value}"))
          state
        } else {
          CustodyDeliveryPlanner.validateLotTokenScope(c.token, Some(topo.registry.workOrderId), c.lotId) match {
            case Left(err) =>
              c.replyTo ! Left(err)
              state
            case Right(()) =>
              val next = state.withLotToken(c.lotId, c.token)
              c.replyTo ! Right(next.toView)
              next
          }
        }
    }

    private def handleSubmitEntry(
        state: CoordinatorState[In, RawFeedback, Out],
        c: SubmitEntryBatchCommand[In, RawFeedback, Out]
    ): CoordinatorState[In, RawFeedback, Out] =
      validateEntrySubmission(state, c) match {
        case Left(err) =>
          c.replyTo ! Left(err)
          state
        case Right((step, lotRef, mgrRef, hosts, batchCtx)) =>
          entryFlow.runEntryDispatchFlow(step, lotRef, mgrRef, hosts, batchCtx, c.token, c.replyTo)
          state.withEntrySubmitting(batchCtx)
      }

    private def validateEntrySubmission(
        state: CoordinatorState[In, RawFeedback, Out],
        c: SubmitEntryBatchCommand[In, RawFeedback, Out]
    ): Either[
      RejectCode,
      (
          RuntimeStepBinding[In, RawFeedback, Out],
          ActorRef[net.imadz.monarch.persistence.lot.LotCommand],
          ActorRef[net.imadz.monarch.persistence.equipment.EquipmentManagerCommand[In, RawFeedback]],
          Vector[
            (EquipmentId, ActorRef[net.imadz.monarch.persistence.equipment.EquipmentHostCommand[In, RawFeedback]])
          ],
          ActiveBatchContext[In]
      )
    ] =
      for {
        topo <- state.topology.toRight(CoreRejectCodes.harmless(CustodyDeliveryRuntimeRejectCodes.TopologyNotBound))
        _ <- CustodyDeliveryValidators.validateSubmitBatch(c)
        _ <- validateEntryWorkOrderAndOriginalLot(state, topo, c)
        _ <-
          if (state.batches.contains(c.processBatchId))
            Left(
              CoreRejectCodes
                .harmless(s"${CustodyDeliveryRuntimeRejectCodes.DuplicateProcessBatch}:${c.processBatchId.value}")
            )
          else Right(())
        step <- topo.registry.stepFor(c.nodeId)
        lotRef <- topo.lots
          .get(c.lotId)
          .toRight(CoreRejectCodes.harmless(s"${CustodyDeliveryRejectCodes.UnknownLot}:${c.lotId.value}"))
        mgrRef <- topo.areaManagers
          .get(step.areaId)
          .toRight(CoreRejectCodes.harmless(s"${CustodyDeliveryRejectCodes.UnknownArea}:${step.areaId.value}"))
        hosts <- topo.hostsByArea
          .get(step.areaId)
          .filter(_.nonEmpty)
          .toRight(CoreRejectCodes.harmless(s"${CustodyDeliveryRejectCodes.UnknownHost}:${step.areaId.value}"))
      } yield {
        val batchCtx = ActiveBatchContext[In](
          workOrderId = c.workOrderId,
          originalLotId = c.originalLotId,
          lotId = c.lotId,
          processBatchId = c.processBatchId,
          nodeId = c.nodeId,
          areaId = step.areaId,
          executionTokenId = c.executionTokenId,
          input = c.input,
          byteSize = c.byteSize,
          groupKey = c.groupKey.getOrElse(settings.defaultGroupKey),
          priorityTier = c.priorityTier.getOrElse(settings.defaultPriorityTier),
          deadlineMillis = c.deadlineMillis
        )
        (step, lotRef, mgrRef, hosts, batchCtx)
      }

    private def validateEntryWorkOrderAndOriginalLot(
        state: CoordinatorState[In, RawFeedback, Out],
        topo: CoordinatorTopology[In, RawFeedback, Out],
        c: SubmitEntryBatchCommand[In, RawFeedback, Out]
    ): Either[RejectCode, Unit] =
      if (c.workOrderId != topo.registry.workOrderId) {
        Left(CoreRejectCodes.harmless(s"${CustodyDeliveryRuntimeRejectCodes.UnknownWorkOrder}:${c.workOrderId.value}"))
      } else if (state.hasOriginalLotBoundToOther(c.lotId, c.originalLotId)) {
        Left(
          CoreRejectCodes.harmless(s"${CustodyDeliveryRuntimeRejectCodes.DuplicateEntityId}:${c.originalLotId.value}")
        )
      } else {
        state.boundOriginalLotFor(c.lotId) match {
          case Some(boundOrig) if boundOrig != c.originalLotId =>
            Left(
              CoreRejectCodes.harmless(s"${CustodyDeliveryRuntimeRejectCodes.InvalidSubmitBatch}:originalLotIdMismatch")
            )
          case Some(_) | None => Right(())
        }
      }

    private def handleDrainStaged(
        state: CoordinatorState[In, RawFeedback, Out],
        c: DrainStagedForAreaCommand[In, RawFeedback, Out]
    ): CoordinatorState[In, RawFeedback, Out] = state.topology match {
      case None =>
        c.replyTo ! Left(CoreRejectCodes.harmless(CustodyDeliveryRuntimeRejectCodes.TopologyNotBound))
        state
      case Some(topo) =>
        topo.areaManagers.get(c.areaId) match {
          case None =>
            c.replyTo ! Left(CoreRejectCodes.harmless(s"${CustodyDeliveryRejectCodes.UnknownArea}:${c.areaId.value}"))
            state
          case Some(mgrRef) =>
            CustodyDeliveryPlanner.rankStagedEntriesForArea(
              state.stagedEntries.values.toVector,
              c.areaId,
              preferredGroupKey = None,
              nowMillis = clock().toEpochMilli
            ) match {
              case Left(err) =>
                c.replyTo ! Left(err)
                state
              case Right(ranked) =>
                ranked.headOption match {
                  case None =>
                    c.replyTo ! Right(StagedDrainResult(c.areaId, None, None))
                    state
                  case Some(entry) =>
                    val pbId = entry.batch.processBatchId
                    hostOps.drainSingleStagedEntry(topo, mgrRef, entry, Some(c.replyTo))
                    state.copy(batches =
                      state.batches.updated(pbId, TrackedBatch(entry.batch, BatchStage.DrainingToArea(entry, None)))
                    )
                }
            }
        }
    }

    // ---- Callback Handlers ----

    private def handleOutboxFeedback(
        state: CoordinatorState[In, RawFeedback, Out],
        env: HostFeedbackEnvelope
    ): CoordinatorState[In, RawFeedback, Out] = state.topology match {
      case None => state
      case Some(topo) =>
        state.outbox.get(env.feedbackId) match {
          case Some(flight) if flight.inFlight => state
          case Some(_) | None =>
            state.batches.get(env.processBatchId) match {
              case None =>
                observers.onCoordinationError(
                  s"outbox-unknown:${env.feedbackId.value}",
                  CoreRejectCodes.harmless(
                    s"${CustodyDeliveryRejectCodes.UnknownBatchContext}:${env.processBatchId.value}"
                  )
                )
                state
              case Some(tb) =>
                val flight = OutboxFlight((env.areaId, env.equipmentId), env.processBatchId, inFlight = true)
                workflow.processOutboxEnvelope(topo, env, tb.ctx, state.historyFor(env.lotId))
                state.copy(outbox = state.outbox.updated(env.feedbackId, flight))
            }
        }
    }

    private def handleTrackBreakpointWait(
        state: CoordinatorState[In, RawFeedback, Out],
        c: TrackLotBreakpointWait[In, RawFeedback, Out]
    ): CoordinatorState[In, RawFeedback, Out] = {
      state.topology.foreach { topo =>
        val meta = state.lots.getOrElse(c.lotId, LotCoordinationMeta())
        val nodeId = meta.latestNode.getOrElse(topo.registry.entryNode)
        topo.controlPlane ! ControlPlaneCommand.TrackBreakpointWaitCommand(
          c.workOrderId,
          c.lotId,
          c.holdId,
          nodeId,
          c.parkedAtMillis,
          ignoreBpWaitReply
        )
      }
      state
    }

    private def handleClearBreakpointWait(
        state: CoordinatorState[In, RawFeedback, Out],
        c: ClearLotBreakpointWait[In, RawFeedback, Out]
    ): CoordinatorState[In, RawFeedback, Out] = {
      state.topology.foreach { topo =>
        topo.controlPlane ! ControlPlaneCommand.ClearBreakpointWaitCommand(c.lotId, c.holdId, ignoreBoolReply)
      }
      state
    }

    private def handlePoolReservationExpired(
        state: CoordinatorState[In, RawFeedback, Out],
        c: HandlePoolReservationExpired[In, RawFeedback, Out]
    ): CoordinatorState[In, RawFeedback, Out] = {
      state.transfers.values
        .find(_.reservationId == c.event.reservationId)
        .foreach(plan =>
          launcher.handlePoolReservationExpiredOnTransfer(plan, c.event.reservationId, DivertReasonLabel)
        )
      state
    }

    private def handleTransferReservationLost(
        state: CoordinatorState[In, RawFeedback, Out],
        c: HandleTransferReservationLost[In, RawFeedback, Out]
    ): CoordinatorState[In, RawFeedback, Out] = {
      for {
        topo <- state.topology
        plan <- state.transfers.get(c.event.transferId)
      } {
        launcher.divertTransferToFallbackPool(topo, plan)
      }
      state
    }
  }
}

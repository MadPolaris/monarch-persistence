package net.imadz.monarch.persistence.equipment

import akka.actor.typed.scaladsl.AskPattern._
import akka.actor.typed.scaladsl.{ActorContext, Behaviors, TimerScheduler}
import akka.actor.typed.{ActorRef, Behavior, PostStop, Scheduler}
import akka.persistence.typed.scaladsl.{Effect, EventSourcedBehavior, RetentionCriteria}
import akka.persistence.typed.{PersistenceId, RecoveryCompleted}
import akka.util.Timeout
import net.imadz.monarch.domain._
import net.imadz.monarch.persistence.custody.CustodyPoolRejectCodes

import java.time.Instant
import scala.util.{Failure, Success}

/** Event-sourced v0.4 `EquipmentManager[In, RawFeedback]` enforcing:
  *   - Gate-1 `PreAdmissionValidator[In]` strictly BEFORE atomic capacity deduction & enqueue
  *   - Reverse-pull under `GroupingPolicy` (`WithinWorkOrder` & `AcrossWorkOrdersByGroupKey` without mutating `lotId`)
  *   - Reading B delegate isolation: clients NEVER receive or hold raw host/delegate `ActorRef`s
  *   - Gate-2 3-way `prepare` failure capacity accounting (`Retryable` / `Harmless` / `DangerousKeepAlive`)
  *   - Physical capacity release on `MaterialDeparted(false)` / `PostConditioningCompleted` AND `ConfirmedNotStarted` reconcile
  *   - P5 area generation ledger (`GEN|v1` cached raw proof + active-host snapshot fanout + U-3 re-sign refresh)
  *   - Stage-1 Manager `TOK|v1` pre-check (verify-only, NEVER mutates `authGen`)
  *   - Zero single-step / pause-gate awareness (strict F-13 isolation)
  */
object EquipmentManager {

  private case object FanoutRetryTimerKey

  def apply[In <: BatchInputShape[_], RawFeedback](
      areaId: AreaId,
      settings: EquipmentManagerSettings,
      proofVerifier: TokenProofVerifier,
      preAdmissionValidator: Option[PreAdmissionValidator[In]] = None,
      initialExcludedAwaitingSync: Boolean = false,
      clock: () => Instant = () => Instant.now(),
      initialActiveHosts: Map[EquipmentId, ActorRef[EquipmentHostCommand[In, RawFeedback]]] =
        Map.empty[EquipmentId, ActorRef[EquipmentHostCommand[In, RawFeedback]]],
      autoArmOnRecovery: Boolean = true
  ): Behavior[EquipmentManagerCommand[In, RawFeedback]] =
    Behaviors.setup { ctx =>
      Behaviors.withTimers { timers =>
        val runtime = new ManagerRuntime[In, RawFeedback](
          areaId = areaId,
          settings = settings,
          proofVerifier = proofVerifier,
          preAdmissionValidator = preAdmissionValidator,
          initialExcludedAwaitingSync = initialExcludedAwaitingSync,
          initialActiveHosts = initialActiveHosts,
          autoArmOnRecovery = autoArmOnRecovery,
          clock = clock,
          ctx = ctx,
          timers = timers
        )
        EventSourcedBehavior[EquipmentManagerCommand[In, RawFeedback], EquipmentManagerEvent, EquipmentManagerState](
          persistenceId = PersistenceId.ofUniqueId(persistenceIdFor(areaId)),
          emptyState = EquipmentManagerState.empty(areaId),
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

  def persistenceIdFor(areaId: AreaId): String =
    s"monarch-equipment-manager|${areaId.value}"

  /** Wires an `EquipmentHost`'s `onCapacityReleased` callback directly to `EquipmentManager.ReleaseCapacityCommand`
    * so physical `MaterialDeparted(false)`, `PostConditioningCompleted`, and `VerificationResolved(ConfirmedNotStarted)`
    * all release area capacity end-to-end (P0 #25/#51).
    *
    * Note: releasing capacity through the host's generic `onCapacityReleased` callback always records
    * `reconciledUnstarted = false`. When the `reconciledUnstarted = true` audit distinction is required,
    * the orchestration layer must issue `ReleaseCapacityCommand(reconcileUnstarted = true)` explicitly.
    */
  def hostCapacityReleaseCallback[In <: BatchInputShape[_], RawFeedback](
      managerRef: ActorRef[EquipmentManagerCommand[In, RawFeedback]],
      replyIgnore: ActorRef[Either[RejectCode, EquipmentManagerView]]
  ): (EquipmentId, EquipmentAreaBatchId, Long) => Unit =
    (_, areaBatchId, _) =>
      managerRef ! EquipmentManagerCommand.ReleaseCapacityCommand(
        equipmentAreaBatchId = areaBatchId,
        reconcileUnstarted = false,
        replyTo = replyIgnore
      )

  private final class ManagerRuntime[In <: BatchInputShape[_], RawFeedback](
      areaId: AreaId,
      settings: EquipmentManagerSettings,
      proofVerifier: TokenProofVerifier,
      preAdmissionValidator: Option[PreAdmissionValidator[In]],
      initialExcludedAwaitingSync: Boolean,
      initialActiveHosts: Map[EquipmentId, ActorRef[EquipmentHostCommand[In, RawFeedback]]],
      autoArmOnRecovery: Boolean,
      clock: () => Instant,
      ctx: ActorContext[EquipmentManagerCommand[In, RawFeedback]],
      timers: TimerScheduler[EquipmentManagerCommand[In, RawFeedback]]
  ) {
    import EquipmentManagerCommand._
    import EquipmentManagerEvent._

    type Cmd    = EquipmentManagerCommand[In, RawFeedback]
    type HostRef = ActorRef[EquipmentHostCommand[In, RawFeedback]]
    type MgrEf  = Effect[EquipmentManagerEvent, EquipmentManagerState]

    private implicit val scheduler: Scheduler = ctx.system.scheduler

    private var admissionMode: AreaAdmissionMode =
      if (initialExcludedAwaitingSync) AreaAdmissionMode.ExcludedAwaitingSync else AreaAdmissionMode.Open
    private var activeHosts: Map[EquipmentId, HostRef]                              = initialActiveHosts
    private var livePendingFanoutHosts: Set[EquipmentId]                            = Set.empty
    private var liveActiveFanout: Option[UpdateAuthoritativeGeneration]             = None
    private var liveCachedProofs: Map[RotationScope, UpdateAuthoritativeGeneration] = Map.empty
    private var fanoutWaiters: Vector[ActorRef[Either[RejectCode, AreaGenerationUpdateAck]]] = Vector.empty

    def onRecoveryCompleted(state: EquipmentManagerState): Unit = {
      liveCachedProofs = state.cachedGenProofs
      val persistedPending = state.pendingFanoutHosts
      if (persistedPending.nonEmpty) {
        val stillLive = persistedPending.intersect(activeHosts.keySet)
        if (stillLive.isEmpty) {
          livePendingFanoutHosts = Set.empty
          liveActiveFanout = None
          admissionMode = AreaAdmissionMode.Open
        } else {
          resumeRecoveredFanout(state, stillLive)
        }
      }
    }

    private def resumeRecoveredFanout(state: EquipmentManagerState, stillLive: Set[EquipmentId]): Unit =
      state.activeFanoutScope.flatMap(liveCachedProofs.get).filter(isProofUnexpired) match {
        case Some(activeCmd) =>
          livePendingFanoutHosts = stillLive
          if (autoArmOnRecovery) {
            liveActiveFanout = Some(activeCmd)
            dispatchFanoutToPending()
            scheduleFanoutRetry()
          } else {
            liveActiveFanout = None
          }
        case None =>
          livePendingFanoutHosts = Set.empty
          liveActiveFanout = None
      }

    private def isProofUnexpired(cmd: UpdateAuthoritativeGeneration): Boolean =
      cmd.proofExpiresAt.forall(clock().isBefore)

    def handleCommand(state: EquipmentManagerState, cmd: Cmd): MgrEf = cmd match {
      case c: RegisterBatchCommand[In, RawFeedback]           => handleRegister(state, c)
      case c: UnregisterBatchCommand[In, RawFeedback]         => handleUnregister(state, c)
      case c: PullBatchCommand[In, RawFeedback]               => handlePull(state, c)
      case c: AccountPrepareFailedCommand[In, RawFeedback]    => handlePrepareFailed(state, c)
      case c: ReleaseCapacityCommand[In, RawFeedback]         => handleReleaseCapacity(state, c)
      case c: SyncAreaGenerationCommand[In, RawFeedback]      => handleSyncGeneration(state, c)
      case c: RecordHostGenerationAckCommand[In, RawFeedback] => handleHostGenAck(state, c)
      case other                                              => handleFencingAndHostCommand(state, other)
    }

    private def handleFencingAndHostCommand(state: EquipmentManagerState, cmd: Cmd): MgrEf = cmd match {
      case c: PreCheckAndForwardCommand[In, RawFeedback]       => handlePreCheckAndForward(state, c)
      case c: RegisterActiveHostCommand[In, RawFeedback]       => handleRegisterActiveHost(state, c)
      case c: UnregisterActiveHostCommand[In, RawFeedback]     => handleUnregisterActiveHost(state, c)
      case c: MarkExcludedAwaitingSyncCommand[In, RawFeedback] => handleMarkExcluded(state, c)
      case c: DrainAreaCommand[In, RawFeedback]                => handleDrainArea(state, c)
      case c: ResumeAreaCommand[In, RawFeedback]               => handleResumeArea(state, c)
      case other                                               => handleInternalCommand(state, other)
    }

    private def handleInternalCommand(state: EquipmentManagerState, cmd: Cmd): MgrEf = cmd match {
      case c: GetManagerSnapshot[In, RawFeedback]  => Effect.reply(c.replyTo)(viewOf(state))
      case _: HostFanoutRetryTick[In, RawFeedback] => handleFanoutRetryTick()
      case c: HostGenReplyAdapted[In, RawFeedback] => handleHostGenReplyAdapted(state, c)
      case _                                       => Effect.none
    }

    private def handleRegister(state: EquipmentManagerState, cmd: RegisterBatchCommand[In, RawFeedback]): MgrEf =
      validateRegistration(state, cmd) match {
        case Left(err) =>
          Effect.reply(cmd.replyTo)(Left(err))
        case Right(entry) =>
          Effect
            .persist(AreaBatchRegistered(entry))
            .thenReply(cmd.replyTo)(updated => Right(viewOf(updated)))
      }

    private def validateRegistration(
        state: EquipmentManagerState,
        cmd: RegisterBatchCommand[In, RawFeedback]
    ): Either[RejectCode, ManagerQueuedEntry] = {
      val reg       = cmd.registration
      val nowMillis = clock().toEpochMilli
      for {
        _ <- requireAreaOpen()
        _ <- requireAreaNotDraining(state)
        _ <- runGate1(reg, cmd.targetEquipmentId)
        _ <- checkRegIdentityAndQty(state, reg)
        _ <- checkRegDispatchMetadata(cmd.priorityTier, cmd.deadlineMillis, nowMillis)
        _ <- checkRegCapacity(state, reg)
      } yield {
        val pb = reg.processBatch
        ManagerQueuedEntry(
          processBatchId = pb.processBatchId,
          workOrderId = pb.workOrderId,
          lotId = pb.lotId,
          originalLotId = pb.originalLotId,
          itemCount = reg.itemCount,
          amountMinor = pb.input.manifest.totalAmountMinor,
          byteSize = reg.byteSize,
          groupKey = reg.groupKey,
          registeredAtMillis = nowMillis,
          priorityTier = cmd.priorityTier,
          deadlineMillis = cmd.deadlineMillis
        )
      }
    }

    private def checkRegDispatchMetadata(
        priorityTier: Long,
        deadlineMillis: Option[Long],
        registeredAtMillis: Long
    ): Either[RejectCode, Unit] =
      if (priorityTier < 0L) {
        Left(CoreRejectCodes.harmless(CustodyPoolRejectCodes.ComparatorInvalidPriority))
      } else if (registeredAtMillis < 0L) {
        Left(CoreRejectCodes.harmless(CustodyPoolRejectCodes.ComparatorInvalidTimestamp))
      } else {
        deadlineMillis match {
          case Some(d) if d < 0L => Left(CoreRejectCodes.harmless(CustodyPoolRejectCodes.ComparatorInvalidTimestamp))
          case _                 => Right(())
        }
      }

    private def requireAreaOpen(): Either[RejectCode, Unit] =
      if (admissionMode == AreaAdmissionMode.Open) Right(())
      else Left(CoreRejectCodes.harmless(CoreRejectCodes.AreaExcludedAwaitingSync))

    private def requireAreaNotDraining(state: EquipmentManagerState): Either[RejectCode, Unit] =
      if (state.maintenanceMode == AreaMaintenanceMode.Normal) Right(())
      else Left(CoreRejectCodes.harmless(EquipmentManagerRejectCodes.AreaMaintenanceDraining))

    private def runGate1(reg: AreaBatchRegistration[In], equipmentId: EquipmentId): Either[RejectCode, Unit] =
      preAdmissionValidator.fold[Either[RejectCode, Unit]](Right(()))(_.validate(reg.processBatch.input, areaId, equipmentId))

    private def checkRegIdentityAndQty(state: EquipmentManagerState, reg: AreaBatchRegistration[In]): Either[RejectCode, Unit] =
      if (reg.processBatch.targetAreaId != areaId) {
        Left(CoreRejectCodes.harmless(CoreRejectCodes.TokenScopeAreaMismatch))
      } else if (reg.processBatch.processBatchId.value.trim.isEmpty) {
        Left(CoreRejectCodes.harmless(CustodyPoolRejectCodes.ComparatorInvalidBatch))
      } else if (state.isAlreadyRegistered(reg.processBatch.processBatchId)) {
        Left(CoreRejectCodes.harmless(s"${CoreRejectCodes.AreaRegistrationAlreadyExists}:${reg.processBatch.processBatchId.value}"))
      } else if (reg.itemCount <= 0L) {
        Left(CoreRejectCodes.harmless(CoreRejectCodes.EmptyProcessBatch))
      } else if (reg.byteSize <= 0L) {
        Left(CoreRejectCodes.harmless(s"${CoreRejectCodes.InvalidCapacity}:byteSize=${reg.byteSize}"))
      } else {
        Right(())
      }

    private def checkRegCapacity(state: EquipmentManagerState, reg: AreaBatchRegistration[In]): Either[RejectCode, Unit] = {
      val cap = settings.capacity
      if (reg.itemCount > cap.maxBatchItems) {
        Left(CoreRejectCodes.harmless(CoreRejectCodes.AreaBatchItemLimitExceeded))
      } else if (reg.itemCount > cap.maxItems - state.usedItems) {
        Left(CoreRejectCodes.harmless(CoreRejectCodes.AreaCapacityExceeded))
      } else if (reg.byteSize > cap.maxBytes - state.usedBytes) {
        Left(CoreRejectCodes.harmless(CoreRejectCodes.AreaByteCapacityExceeded))
      } else {
        Right(())
      }
    }

    private def handleUnregister(state: EquipmentManagerState, cmd: UnregisterBatchCommand[In, RawFeedback]): MgrEf =
      state.queued.find(_.processBatchId == cmd.processBatchId) match {
        case None =>
          Effect.reply(cmd.replyTo)(
            Left(CoreRejectCodes.harmless(s"${CoreRejectCodes.AreaRegistrationNotFound}:${cmd.processBatchId.value}"))
          )
        case Some(entry) =>
          val ev = AreaBatchUnregistered(entry.processBatchId, entry.itemCount, entry.byteSize, clock().toEpochMilli)
          Effect.persist(ev).thenReply(cmd.replyTo)(updated => Right(viewOf(updated)))
      }

    private def handlePull(state: EquipmentManagerState, cmd: PullBatchCommand[In, RawFeedback]): MgrEf =
      planPull(state, cmd) match {
        case Left(err) =>
          Effect.reply(cmd.replyTo)(Left(err))
        case Right((ev, result)) =>
          Effect.persist(ev).thenReply(cmd.replyTo)(_ => Right(result))
      }

    private def planPull(
        state: EquipmentManagerState,
        cmd: PullBatchCommand[In, RawFeedback]
    ): Either[RejectCode, (EquipmentManagerEvent, AreaPullResult)] = {
      val nowMs = clock().toEpochMilli
      for {
        _      <- requireAreaOpen()
        _      <- checkConcurrencyAndQueue(state)
        ranked <- state.rankedQueued(cmd.preferredGroupKey, nowMs)
        eabId   = state.nextAreaBatchId
        cohort  = if (cmd.grouped) selectCompatibleCohort(ranked) else Vector(ranked.head)
        descs  <- buildCohortDescriptors(eabId, cohort, cmd.customBuilder)
        _      <- verifyCrossWorkOrderLotIntegrity(cohort, descs)
      } yield {
        if (cmd.grouped && cohort.size > 1) {
          val ev = AreaGroupingLoaded(
            equipmentAreaBatchId = eabId,
            processBatchIds = cohort.map(_.processBatchId),
            workOrderIds = cohort.map(_.workOrderId).distinct,
            lotIds = cohort.map(_.lotId),
            groupKey = cohort.head.groupKey,
            totalItems = cohort.map(_.itemCount).sum,
            totalBytes = cohort.map(_.byteSize).sum,
            assignedEquipmentId = Some(cmd.requestingEquipmentId),
            atMillis = nowMs
          )
          (ev, AreaPullResult(eabId, grouped = true, batches = descs))
        } else {
          val head = cohort.head
          val ev = AreaBatchPulled(
            equipmentAreaBatchId = eabId,
            processBatchId = head.processBatchId,
            workOrderId = head.workOrderId,
            lotId = head.lotId,
            itemCount = head.itemCount,
            byteSize = head.byteSize,
            assignedEquipmentId = Some(cmd.requestingEquipmentId),
            atMillis = nowMs
          )
          (ev, AreaPullResult(eabId, grouped = false, batches = descs))
        }
      }
    }

    private def checkConcurrencyAndQueue(state: EquipmentManagerState): Either[RejectCode, Unit] =
      if (state.inFlight.size >= settings.capacity.maxConcurrentBatches) {
        Left(CoreRejectCodes.harmless(CoreRejectCodes.AreaConcurrentBatchesExceeded))
      } else if (state.queued.isEmpty) {
        Left(CoreRejectCodes.harmless(CoreRejectCodes.AreaQueueEmpty))
      } else {
        Right(())
      }

    private def selectCompatibleCohort(ranked: Vector[ManagerQueuedEntry]): Vector[ManagerQueuedEntry] = {
      val anchor = ranked.head
      val (selected, _) = ranked.tail.foldLeft((Vector(anchor), anchor.itemCount)) { case ((sel, accItems), candidate) =>
        if (isPolicyCompatible(anchor, candidate) && candidate.itemCount <= settings.capacity.maxBatchItems - accItems) {
          (sel :+ candidate, accItems + candidate.itemCount)
        } else {
          (sel, accItems)
        }
      }
      selected
    }

    private def isPolicyCompatible(anchor: ManagerQueuedEntry, candidate: ManagerQueuedEntry): Boolean =
      settings.groupingPolicy match {
        case GroupingPolicy.WithinWorkOrder(_, _)          => candidate.workOrderId == anchor.workOrderId
        case GroupingPolicy.AcrossWorkOrdersByGroupKey(_)  => candidate.groupKey == anchor.groupKey
      }

    private def buildCohortDescriptors(
        eabId: EquipmentAreaBatchId,
        cohort: Vector[ManagerQueuedEntry],
        customBuilder: Option[Vector[ManagerQueuedEntry] => Either[RejectCode, Vector[PulledBatchDescriptor]]]
    ): Either[RejectCode, Vector[PulledBatchDescriptor]] =
      customBuilder match {
        case Some(fn) => fn(cohort)
        case None =>
          Right(cohort.zipWithIndex.map { case (entry, idx) =>
            val descBatchId = if (cohort.size == 1) eabId else EquipmentAreaBatchId(s"${eabId.value}-${idx + 1}")
            PulledBatchDescriptor(
              equipmentAreaBatchId = descBatchId,
              processBatchId = entry.processBatchId,
              workOrderId = entry.workOrderId,
              lotId = entry.lotId,
              originalLotId = entry.originalLotId,
              itemCount = entry.itemCount,
              amountMinor = entry.amountMinor
            )
          })
      }

    private def verifyCrossWorkOrderLotIntegrity(
        cohort: Vector[ManagerQueuedEntry],
        descs: Vector[PulledBatchDescriptor]
    ): Either[RejectCode, Unit] = {
      val byPb = cohort.map(e => e.processBatchId -> e).toMap
      if (
        descs.size != cohort.size ||
        descs.map(_.processBatchId).distinct.size != cohort.size ||
        descs.exists(d => isDescriptorMutated(byPb, d))
      ) {
        Left(CoreRejectCodes.harmless(CoreRejectCodes.CrossWorkOrderLotMergeForbidden))
      } else {
        Right(())
      }
    }

    private def isDescriptorMutated(
        byPb: Map[ProcessBatchId, ManagerQueuedEntry],
        desc: PulledBatchDescriptor
    ): Boolean =
      byPb.get(desc.processBatchId) match {
        case None      => true
        case Some(src) => desc.workOrderId != src.workOrderId || desc.lotId != src.lotId || desc.originalLotId != src.originalLotId
      }

    private def handlePrepareFailed(state: EquipmentManagerState, cmd: AccountPrepareFailedCommand[In, RawFeedback]): MgrEf =
      state.inFlight.get(cmd.equipmentAreaBatchId) match {
        case Some(alloc) if !alloc.heldForVerification =>
          val action = classifyPrepareFailure(alloc, cmd.code)
          val ev     = AreaPrepareFailedAccounted(cmd.equipmentAreaBatchId, cmd.code, action, clock().toEpochMilli)
          Effect.persist(ev).thenReply(cmd.replyTo)(_ => Right(action))
        case _ =>
          Effect.reply(cmd.replyTo)(
            Left(CoreRejectCodes.harmless(s"${CoreRejectCodes.AreaBatchNotInFlight}:${cmd.equipmentAreaBatchId.value}"))
          )
      }

    private def classifyPrepareFailure(alloc: ManagerInFlightEntry, code: RejectCode): PrepareFailureAction =
      code.disposition match {
        case RejectDisposition.Retryable if alloc.redispatchAttempts < settings.maxInAreaRedispatches =>
          val attempt = alloc.redispatchAttempts + 1
          PrepareFailureAction.RedispatchInArea(attempt, settings.maxInAreaRedispatches - attempt)
        case RejectDisposition.DangerousKeepAlive =>
          PrepareFailureAction.HoldForVerification(alloc.equipmentAreaBatchId, alloc.itemCount, alloc.byteSize)
        case _ =>
          PrepareFailureAction.ReleaseAndReturnSameStep(alloc.itemCount, alloc.byteSize, alloc.processBatchIds)
      }

    private def handleReleaseCapacity(state: EquipmentManagerState, cmd: ReleaseCapacityCommand[In, RawFeedback]): MgrEf =
      state.inFlight.get(cmd.equipmentAreaBatchId) match {
        case None =>
          Effect.reply(cmd.replyTo)(
            Left(CoreRejectCodes.harmless(s"${CoreRejectCodes.AreaBatchNotInFlight}:${cmd.equipmentAreaBatchId.value}"))
          )
        case Some(alloc) if cmd.reconcileUnstarted && !alloc.heldForVerification =>
          Effect.reply(cmd.replyTo)(
            Left(CoreRejectCodes.harmless(s"${CoreRejectCodes.AreaBatchNotHeld}:${cmd.equipmentAreaBatchId.value}"))
          )
        case Some(alloc) =>
          val ev = AreaCapacityReleased(
            equipmentAreaBatchId = alloc.equipmentAreaBatchId,
            releasedItems = alloc.itemCount,
            releasedBytes = alloc.byteSize,
            reconciledUnstarted = cmd.reconcileUnstarted,
            atMillis = clock().toEpochMilli
          )
          Effect.persist(ev).thenReply(cmd.replyTo)(updated => Right(viewOf(updated)))
      }

    private def handleSyncGeneration(state: EquipmentManagerState, cmd: SyncAreaGenerationCommand[In, RawFeedback]): MgrEf = {
      val genCmd = cmd.command
      FencingValidator.validateGenerationUpdate(
        cmd = genCmd,
        targetAreaId = areaId,
        targetEquipmentId = EquipmentId(s"manager-${areaId.value}"),
        authoritative = state.authoritative,
        verifier = proofVerifier,
        now = clock()
      ) match {
        case Left(err) =>
          Effect.reply(cmd.replyTo)(Left(err))
        case Right(GenerationUpdateDecision.IdempotentAck(_)) if admissionMode == AreaAdmissionMode.Open =>
          handleIdempotentOpenGenSync(state, genCmd, cmd.replyTo)
        case Right(_) =>
          persistAndFanoutGenSync(genCmd, cmd.replyTo)
      }
    }

    /** U-3 30s STUCK re-sign refresh: if fanout is still running for the same generation, refresh cached
      * proof (fresh `proofExpiresAt`) and re-drive pending unacked hosts WITHOUT persisting a duplicate event.
      */
    private def handleIdempotentOpenGenSync(
        state: EquipmentManagerState,
        genCmd: UpdateAuthoritativeGeneration,
        replyTo: ActorRef[Either[RejectCode, AreaGenerationUpdateAck]]
    ): MgrEf = {
      liveCachedProofs = liveCachedProofs.updated(genCmd.scope, genCmd)
      liveActiveFanout match {
        case Some(active) if active.scope == genCmd.scope && active.newGeneration == genCmd.newGeneration =>
          liveActiveFanout = Some(genCmd)
          fanoutWaiters = fanoutWaiters :+ replyTo
          dispatchFanoutToPending()
          scheduleFanoutRetry()
          Effect.none
        case _ =>
          Effect.reply(replyTo)(Right(AreaGenerationUpdateAck(areaId, genCmd.scope, genCmd.newGeneration, state.authoritative)))
      }
    }

    private def persistAndFanoutGenSync(
        genCmd: UpdateAuthoritativeGeneration,
        replyTo: ActorRef[Either[RejectCode, AreaGenerationUpdateAck]]
    ): MgrEf = {
      val snapped = activeHosts.keySet.toVector.sortBy(_.value)
      val ev      = AreaGenerationSynced(genCmd, snapped, clock().toEpochMilli)
      Effect.persist(ev).thenRun { updated =>
        liveCachedProofs = liveCachedProofs.updated(genCmd.scope, genCmd)
        if (snapped.isEmpty) {
          completeFanoutNow(updated, genCmd, Vector(replyTo))
        } else {
          livePendingFanoutHosts = snapped.toSet
          liveActiveFanout = Some(genCmd)
          fanoutWaiters = Vector(replyTo)
          dispatchFanoutToPending()
          scheduleFanoutRetry()
        }
      }
    }

    private def handleHostGenAck(
        state: EquipmentManagerState,
        cmd: RecordHostGenerationAckCommand[In, RawFeedback]
    ): MgrEf = {
      liveActiveFanout match {
        case Some(active) if active.scope == cmd.scope && active.newGeneration == cmd.ackGeneration && livePendingFanoutHosts.contains(cmd.equipmentId) =>
          livePendingFanoutHosts = livePendingFanoutHosts - cmd.equipmentId
          if (livePendingFanoutHosts.isEmpty) {
            completeFanoutNow(state, active, fanoutWaiters)
          }
        case _ => ()
      }
      cmd.replyTo.foreach(_ ! viewOf(state))
      Effect.none
    }

    private def handleHostGenReplyAdapted(
        state: EquipmentManagerState,
        adapted: HostGenReplyAdapted[In, RawFeedback]
    ): MgrEf = adapted.reply match {
      case Right(ack) =>
        handleHostGenAck(state, RecordHostGenerationAckCommand(ack.hostId, ack.scope, ack.newGeneration))
      case Left(err) if err.businessCode == CoreRejectCodes.TokenExpired =>
        timers.cancel(FanoutRetryTimerKey)
        Effect.none
      case Left(_) =>
        Effect.none
    }

    private def handleFanoutRetryTick(): MgrEf = {
      if (livePendingFanoutHosts.nonEmpty) {
        dispatchFanoutToPending()
      } else {
        timers.cancel(FanoutRetryTimerKey)
      }
      Effect.none
    }

    private def completeFanoutNow(
        state: EquipmentManagerState,
        genCmd: UpdateAuthoritativeGeneration,
        waiters: Vector[ActorRef[Either[RejectCode, AreaGenerationUpdateAck]]]
    ): Unit = {
      livePendingFanoutHosts = Set.empty
      liveActiveFanout = None
      fanoutWaiters = Vector.empty
      admissionMode = AreaAdmissionMode.Open
      timers.cancel(FanoutRetryTimerKey)
      val ack = AreaGenerationUpdateAck(areaId, genCmd.scope, genCmd.newGeneration, state.authoritative)
      waiters.foreach(_ ! Right(ack))
    }

    private def dispatchFanoutToPending(): Unit =
      liveActiveFanout.foreach { genCmd =>
        livePendingFanoutHosts.foreach { eqId =>
          activeHosts.get(eqId).foreach { hostRef =>
            sendGenUpdateToHostWithAck(eqId, hostRef, genCmd)
          }
        }
      }

    private def sendGenUpdateToHostWithAck(
        eqId: EquipmentId,
        hostRef: HostRef,
        genCmd: UpdateAuthoritativeGeneration
    ): Unit = {
      implicit val askTimeout: Timeout = Timeout(settings.hostGenAckTimeout)
      ctx.pipeToSelf(
        hostRef.ask[Either[RejectCode, GenerationUpdateAck]](replyTo =>
          EquipmentHostCommand.ApplyGenerationUpdate[In, RawFeedback](genCmd, replyTo)
        )
      ) {
        case Success(res) => HostGenReplyAdapted(eqId, genCmd.scope, genCmd.newGeneration, res)
        case Failure(_) =>
          HostGenReplyAdapted(
            eqId,
            genCmd.scope,
            genCmd.newGeneration,
            Left(CoreRejectCodes.retryable("HOST_GEN_SYNC_TIMEOUT"))
          )
      }
    }

    private def scheduleFanoutRetry(): Unit =
      timers.startTimerWithFixedDelay(
        FanoutRetryTimerKey,
        HostFanoutRetryTick[In, RawFeedback](),
        settings.hostGenRetryInterval
      )

    private def handlePreCheckAndForward(
        state: EquipmentManagerState,
        cmd: PreCheckAndForwardCommand[In, RawFeedback]
    ): MgrEf = {
      val check = for {
        _ <- if (cmd.kind.isAdvance) requireAreaOpen() else Right(())
        _ <- FencingValidator.validateAtManagerPreCheck(
               token = cmd.token,
               kind = cmd.kind,
               areaId = areaId,
               areaKnownAuth = state.authoritative,
               verifier = proofVerifier,
               now = clock()
             )
        _ <- forwardIfRequested(cmd.equipmentId, cmd.hostCommand)
      } yield ()
      Effect.reply(cmd.replyTo)(check)
    }

    private def forwardIfRequested(
        equipmentId: EquipmentId,
        hostCommand: Option[EquipmentHostCommand[In, RawFeedback]]
    ): Either[RejectCode, Unit] = hostCommand match {
      case None => Right(())
      case Some(hc) =>
        activeHosts.get(equipmentId) match {
          case None =>
            Left(CoreRejectCodes.harmless(s"${EquipmentManagerRejectCodes.UnknownEquipmentHost}:${equipmentId.value}"))
          case Some(ref) =>
            ref ! hc
            Right(())
        }
    }

    private def handleRegisterActiveHost(
        state: EquipmentManagerState,
        cmd: RegisterActiveHostCommand[In, RawFeedback]
    ): MgrEf = {
      activeHosts = activeHosts.updated(cmd.equipmentId, cmd.hostRef)
      // Wakeup catch-up: forward unexpired cached raw GEN|v1 proofs to the waking host (zero trust dilution!).
      // If the host is currently pending in an active fanout, use ask so its GenerationUpdateAck closes the barrier.
      // Wave 2b2 wiring point: when a waking host in cluster mode finds local cached GEN|v1 proofs expired,
      // the cluster coordinator must request fresh re-signed GEN|v1 proofs from ControlPlaneActor.
      val ignoreReply = ctx.system.ignoreRef[Either[RejectCode, GenerationUpdateAck]]
      val activePending =
        if (livePendingFanoutHosts.contains(cmd.equipmentId)) liveActiveFanout else None
      liveCachedProofs.values.toVector.sortBy(_.newGeneration).foreach { genCmd =>
        if (activePending.contains(genCmd)) {
          sendGenUpdateToHostWithAck(cmd.equipmentId, cmd.hostRef, genCmd)
        } else if (isProofUnexpired(genCmd)) {
          cmd.hostRef ! EquipmentHostCommand.ApplyGenerationUpdate[In, RawFeedback](genCmd, ignoreReply)
        }
      }
      Effect.reply(cmd.replyTo)(viewOf(state))
    }

    private def handleUnregisterActiveHost(
        state: EquipmentManagerState,
        cmd: UnregisterActiveHostCommand[In, RawFeedback]
    ): MgrEf = {
      activeHosts = activeHosts.removed(cmd.equipmentId)
      if (livePendingFanoutHosts.contains(cmd.equipmentId)) {
        livePendingFanoutHosts = livePendingFanoutHosts - cmd.equipmentId
        if (livePendingFanoutHosts.isEmpty) {
          liveActiveFanout.foreach(active => completeFanoutNow(state, active, fanoutWaiters))
        }
      }
      Effect.reply(cmd.replyTo)(viewOf(state))
    }

    private def handleMarkExcluded(
        state: EquipmentManagerState,
        cmd: MarkExcludedAwaitingSyncCommand[In, RawFeedback]
    ): MgrEf = {
      admissionMode = AreaAdmissionMode.ExcludedAwaitingSync
      Effect.reply(cmd.replyTo)(viewOf(state))
    }

    private def validateMaintenanceControl(
        operatorId: String,
        role: ControlPlaneRole,
        reason: String
    ): Either[RejectCode, (String, String)] = {
      val trimmedOp     = Option(operatorId).map(_.trim).getOrElse("")
      val trimmedReason = Option(reason).map(_.trim).getOrElse("")
      if (!role.canOperate) Left(CoreRejectCodes.harmless(CoreRejectCodes.ControlPermissionDenied))
      else if (trimmedOp.isEmpty || trimmedReason.isEmpty) Left(CoreRejectCodes.harmless(CoreRejectCodes.ControlAuditRequired))
      else Right((trimmedOp, trimmedReason))
    }

    private def handleDrainArea(
        state: EquipmentManagerState,
        cmd: DrainAreaCommand[In, RawFeedback]
    ): MgrEf =
      validateMaintenanceControl(cmd.operatorId, cmd.role, cmd.reason) match {
        case Left(err) =>
          Effect.reply(cmd.replyTo)(Left(err))
        case Right(_) if state.maintenanceMode == AreaMaintenanceMode.Draining =>
          Effect.reply(cmd.replyTo)(Right(viewOf(state)))
        case Right((opId, reason)) =>
          val ev = AreaMaintenanceDrainStarted(opId, reason, clock().toEpochMilli)
          Effect.persist(ev).thenReply(cmd.replyTo)(updated => Right(viewOf(updated)))
      }

    private def handleResumeArea(
        state: EquipmentManagerState,
        cmd: ResumeAreaCommand[In, RawFeedback]
    ): MgrEf =
      validateMaintenanceControl(cmd.operatorId, cmd.role, cmd.reason) match {
        case Left(err) =>
          Effect.reply(cmd.replyTo)(Left(err))
        case Right(_) if state.maintenanceMode == AreaMaintenanceMode.Normal =>
          Effect.reply(cmd.replyTo)(Right(viewOf(state)))
        case Right((opId, reason)) =>
          val ev = AreaMaintenanceResumed(opId, reason, clock().toEpochMilli)
          Effect.persist(ev).thenReply(cmd.replyTo)(updated => Right(viewOf(updated)))
      }

    private def viewOf(state: EquipmentManagerState): EquipmentManagerView =
      state
        .copy(pendingFanoutHosts = livePendingFanoutHosts)
        .toView(settings.capacity, admissionMode, fanoutHookActive = liveActiveFanout.isDefined)
  }
}

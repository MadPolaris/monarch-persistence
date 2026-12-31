package net.imadz.monarch.persistence.custody

import akka.actor.typed.scaladsl.AskPattern._
import akka.actor.typed.scaladsl.Behaviors
import akka.actor.typed.{ActorRef, ActorSystem, Behavior, PostStop}
import akka.util.Timeout
import net.imadz.monarch.domain._
import net.imadz.monarch.persistence.controlplane._
import net.imadz.monarch.persistence.custody.CustodyDeliveryCommand._
import net.imadz.monarch.persistence.custody.CustodyPoolCommand.InitializePoolCommand
import net.imadz.monarch.persistence.custody.CustodyRuntimeSupervisorCommand._
import net.imadz.monarch.persistence.equipment.EquipmentManagerCommand.RegisterActiveHostCommand
import net.imadz.monarch.persistence.equipment._
import net.imadz.monarch.persistence.lot.{LotCallbacks, LotCommand, LotEntity, LotSerialization, LotSettings}
import net.imadz.monarch.persistence.workorder.{
  WorkOrderCallbacks,
  WorkOrderCommand,
  WorkOrderEntity,
  WorkOrderSerialization,
  WorkOrderSettings
}

import java.time.Instant
import java.util.UUID
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.{CountDownLatch, TimeUnit}
import scala.concurrent.{ExecutionContext, Future, Promise}
import scala.util.control.NonFatal

/** Complete, fail-closed assembly specification for `CustodyDeliveryBootstrap.start`. */
final case class CustodyDeliveryBootstrapConfig[In <: BatchInputShape[_], RawFeedback, Out](
    controlPlaneId: String,
    tokenSigner: TokenProofSigner,
    proofVerifier: TokenProofVerifier,
    controlPlaneSettings: ControlPlaneSettings,
    registry: StepRouteRegistry[In, RawFeedback, Out],
    areas: Vector[AreaBootstrapSpec],
    pools: Vector[CustodyPoolBootstrapSpec],
    deliverySettings: CustodyDeliverySettings,
    bootstrapOperator: ControlActorContext,
    terminalExitActor: Option[ControlActorContext] = None,
    observers: CustodyDeliveryObservers = CustodyDeliveryObservers.NoOp,
    autoArmPoolTimers: Boolean = true,
    clock: () => Instant = () => Instant.now()
)

/** Running end-to-end production handle returned by `CustodyDeliveryBootstrap.start` (zero no-op callbacks). */
final class CustodyDeliveryRuntimeHandle[In <: BatchInputShape[_], RawFeedback, Out](
    val coordinator: ActorRef[CustodyDeliveryCommand[In, RawFeedback, Out]],
    val controlPlane: ActorRef[ControlPlaneCommand],
    val areaManagers: Map[AreaId, ActorRef[EquipmentManagerCommand[In, RawFeedback]]],
    val hosts: Map[(AreaId, EquipmentId), ActorRef[EquipmentHostCommand[In, RawFeedback]]],
    val custodyPools: Map[CustodyPoolId, ActorRef[CustodyPoolCommand]],
    val equipmentControlGateway: EquipmentControlGateway,
    private val supervisor: ActorRef[CustodyRuntimeSupervisorCommand[In, RawFeedback, Out]],
    private val askTimeout: Timeout,
    private val stopLatch: CountDownLatch,
    private val stopTimeoutMillis: Long
)(implicit system: ActorSystem[_])
    extends AutoCloseable {

  private implicit val timeout: Timeout = askTimeout
  private val stoppedFlag: AtomicBoolean = new AtomicBoolean(false)

  /** Spawns a live `WorkOrderEntity` wired with real `WorkOrderCallbacks` and registers it with the coordinator. */
  def spawnWorkOrder(
      workOrderId: WorkOrderId,
      settings: WorkOrderSettings
  ): Future[Either[RejectCode, ActorRef[WorkOrderCommand]]] =
    supervisor.ask[Either[RejectCode, ActorRef[WorkOrderCommand]]](replyTo =>
      CustodyRuntimeSupervisorCommand.SpawnWorkOrder(workOrderId, settings, replyTo)
    )

  /** Spawns a live `LotEntity` wired with real `LotCallbacks` and registers it with the coordinator. */
  def spawnLot(
      originalLotId: OriginalLotId,
      lotId: LotId,
      workOrderId: WorkOrderId,
      settings: LotSettings,
      initialToken: FencingToken
  ): Future[Either[RejectCode, ActorRef[LotCommand]]] =
    supervisor.ask[Either[RejectCode, ActorRef[LotCommand]]](replyTo =>
      CustodyRuntimeSupervisorCommand.SpawnLot(originalLotId, lotId, workOrderId, settings, initialToken, replyTo)
    )

  def stop(): Unit =
    if (stoppedFlag.compareAndSet(false, true)) {
      supervisor ! CustodyRuntimeSupervisorCommand.Shutdown()
      val _ = stopLatch.await(stopTimeoutMillis, TimeUnit.MILLISECONDS)
    }

  override def close(): Unit = stop()
}

/** Sole production assembly entrypoint for Wave 2b4 runtime orchestration (`W2b4-07b`, `R-22`, `R-27`). */
object CustodyDeliveryBootstrap {

  private final case class StopSignal(latch: CountDownLatch, promise: Promise[Unit]) {
    def complete(): Unit = { latch.countDown(); val _ = promise.trySuccess(()) }
  }

  private final case class SpawnedEntities(
      workOrders: Set[WorkOrderId] = Set.empty,
      lots: Set[LotId] = Set.empty,
      originalLots: Set[OriginalLotId] = Set.empty
  )

  private final case class SpawnedRuntime[In <: BatchInputShape[_], RawFeedback, Out](
      coordinator: ActorRef[CustodyDeliveryCommand[In, RawFeedback, Out]],
      controlPlane: ActorRef[ControlPlaneCommand],
      areaManagers: Map[AreaId, ActorRef[EquipmentManagerCommand[In, RawFeedback]]],
      hostsByArea: Map[AreaId, Vector[(EquipmentId, ActorRef[EquipmentHostCommand[In, RawFeedback]])]],
      hosts: Map[(AreaId, EquipmentId), ActorRef[EquipmentHostCommand[In, RawFeedback]]],
      poolDescriptors: Map[CustodyPoolId, CustodyPoolDescriptor]
  )

  /** Validates all 8 Protobuf journal bindings and topology invariants, then asynchronously starts and wires the full
    * runtime. Fails closed on any missing serialization binding, invalid pool/area config, or initialization rejection.
    */
  def start[In <: BatchInputShape[_], RawFeedback, Out](
      system: ActorSystem[_],
      config: CustodyDeliveryBootstrapConfig[In, RawFeedback, Out]
  ): Future[Either[RejectCode, CustodyDeliveryRuntimeHandle[In, RawFeedback, Out]]] = {
    implicit val ec: ExecutionContext = system.executionContext
    val preflight = for {
      _ <- validateAllProtobufBindings(system)
      _ <- CustodyDeliveryValidators.validateBootstrapConfig(config)
    } yield ()

    preflight match {
      case Left(err) => Future.successful(Left(err))
      case Right(()) => spawnAndWireRuntime(system, config)
    }
  }

  /** Verifies Protobuf `SerializerWithStringManifest` registration for all 8 Monarch 0.4.0 aggregates (`R-22`). */
  def validateAllProtobufBindings(system: ActorSystem[_]): Either[RejectCode, Unit] =
    for {
      _ <- ControlPlaneSerialization.validate(system)
      _ <- WorkOrderSerialization.validate(system)
      _ <- LotSerialization.validate(system)
      _ <- EquipmentManagerSerialization.validate(system)
      _ <- EquipmentHostSerialization.validate(system)
      _ <- CustodyPoolSerialization.validate(system)
      _ <- DeliveryTransferSerialization.validate(system)
      _ <- CustodyReBatchSerialization.validate(system)
    } yield ()

  private def spawnAndWireRuntime[In <: BatchInputShape[_], RawFeedback, Out](
      system: ActorSystem[_],
      config: CustodyDeliveryBootstrapConfig[In, RawFeedback, Out]
  )(implicit ec: ExecutionContext): Future[Either[RejectCode, CustodyDeliveryRuntimeHandle[In, RawFeedback, Out]]] = {
    val spawnedPromise = Promise[SpawnedRuntime[In, RawFeedback, Out]]()
    val stopSignal = StopSignal(new CountDownLatch(1), Promise[Unit]())
    val supName = s"monarch-custody-runtime-${UUID.randomUUID().toString.take(8)}"
    val supRef = system.systemActorOf(supervisorBehavior(config, spawnedPromise, stopSignal), supName)
    spawnedPromise.future
      .flatMap(spawned => wireSpawnedActors(system, config, spawned, supRef, stopSignal))
      .recoverWith { case NonFatal(_) =>
        shutdownSupervisorAndFail(
          supRef,
          stopSignal,
          CoreRejectCodes.harmless(s"${CustodyDeliveryRuntimeRejectCodes.InvalidBootstrapConfig}:spawn")
        )
      }
  }

  private def shutdownSupervisorAndFail[In <: BatchInputShape[_], RawFeedback, Out](
      supRef: ActorRef[CustodyRuntimeSupervisorCommand[In, RawFeedback, Out]],
      stopSignal: StopSignal,
      err: RejectCode
  )(implicit ec: ExecutionContext): Future[Either[RejectCode, CustodyDeliveryRuntimeHandle[In, RawFeedback, Out]]] = {
    supRef ! CustodyRuntimeSupervisorCommand.Shutdown()
    stopSignal.promise.future.map(_ => Left(err))
  }

  private def wireSpawnedActors[In <: BatchInputShape[_], RawFeedback, Out](
      system: ActorSystem[_],
      config: CustodyDeliveryBootstrapConfig[In, RawFeedback, Out],
      spawned: SpawnedRuntime[In, RawFeedback, Out],
      supRef: ActorRef[CustodyRuntimeSupervisorCommand[In, RawFeedback, Out]],
      stopSignal: StopSignal
  )(implicit ec: ExecutionContext): Future[Either[RejectCode, CustodyDeliveryRuntimeHandle[In, RawFeedback, Out]]] = {
    implicit val sys: ActorSystem[_] = system
    implicit val askTimeout: Timeout = Timeout(config.deliverySettings.askTimeout)
    val topo = CoordinatorTopology[In, RawFeedback, Out](
      config.registry,
      spawned.controlPlane,
      Map.empty,
      Map.empty,
      spawned.areaManagers,
      spawned.hostsByArea,
      spawned.hosts,
      spawned.poolDescriptors,
      config.terminalExitActor
    )
    val wired = for {
      _ <- registerAllActiveHosts(spawned)
      poolInitRes <- initializeAllPools(config, spawned.poolDescriptors)
      bindRes <- poolInitRes match {
        case Left(err) => Future.successful[Either[RejectCode, CoordinatorView]](Left(err))
        case Right(()) =>
          spawned.coordinator.ask[Either[RejectCode, CoordinatorView]](r => BindTopologyCommand(topo, r))
      }
    } yield bindRes
    wired.flatMap {
      case Left(err) => shutdownSupervisorAndFail(supRef, stopSignal, err)
      case Right(_) =>
        val gateway = EquipmentControlGateway.actorBacked[In, RawFeedback](
          spawned.areaManagers,
          spawned.hosts,
          config.deliverySettings.askTimeout
        )
        Future.successful(
          Right(
            new CustodyDeliveryRuntimeHandle[In, RawFeedback, Out](
              spawned.coordinator,
              spawned.controlPlane,
              spawned.areaManagers,
              spawned.hosts,
              spawned.poolDescriptors.map { case (k, d) => k -> d.ref },
              gateway,
              supRef,
              askTimeout,
              stopSignal.latch,
              config.deliverySettings.askTimeout.toMillis
            )
          )
        )
    }
  }

  private def registerAllActiveHosts[In <: BatchInputShape[_], RawFeedback, Out](
      spawned: SpawnedRuntime[In, RawFeedback, Out]
  )(implicit sys: ActorSystem[_], askTimeout: Timeout, ec: ExecutionContext): Future[Unit] = {
    val registrations = spawned.hostsByArea.toVector.flatMap { case (areaId, hostPairs) =>
      spawned.areaManagers.get(areaId).toVector.flatMap { mgrRef =>
        hostPairs.map { case (eqId, hostRef) =>
          mgrRef.ask[EquipmentManagerView](r => RegisterActiveHostCommand(eqId, hostRef, r))
        }
      }
    }
    Future.sequence(registrations).map(_ => ())
  }

  private def initializeAllPools[In <: BatchInputShape[_], RawFeedback, Out](
      config: CustodyDeliveryBootstrapConfig[In, RawFeedback, Out],
      poolDescriptors: Map[CustodyPoolId, CustodyPoolDescriptor]
  )(implicit sys: ActorSystem[_], askTimeout: Timeout, ec: ExecutionContext): Future[Either[RejectCode, Unit]] =
    config.pools.foldLeft[Future[Either[RejectCode, Unit]]](Future.successful(Right(()))) { (accFut, spec) =>
      accFut.flatMap {
        case Left(err) => Future.successful(Left(err))
        case Right(()) =>
          poolDescriptors.get(spec.poolId) match {
            case None => Future.successful(Left(CoreRejectCodes.harmless(CustodyDeliveryRejectCodes.UnknownPool)))
            case Some(desc) =>
              desc.ref
                .ask[Either[RejectCode, CustodyPoolView]](r =>
                  InitializePoolCommand(
                    poolId = spec.poolId,
                    zoneKindName = spec.zoneKind.name,
                    boundAreaId = spec.boundAreaId,
                    maxBatchSlots = spec.maxBatchSlots,
                    maxTotalItems = spec.maxTotalItems,
                    partitionCaps = spec.partitionCaps,
                    actor = config.bootstrapOperator,
                    replyTo = r
                  )
                )
                .map {
                  case Right(_) => Right(())
                  case Left(err) if err.businessCode == CustodyPoolRejectCodes.PoolAlreadyInitialized => Right(())
                  case Left(err) => Left(err)
                }
          }
      }
    }

  private def supervisorBehavior[In <: BatchInputShape[_], RawFeedback, Out](
      config: CustodyDeliveryBootstrapConfig[In, RawFeedback, Out],
      spawnedPromise: Promise[SpawnedRuntime[In, RawFeedback, Out]],
      stopSignal: StopSignal
  ): Behavior[CustodyRuntimeSupervisorCommand[In, RawFeedback, Out]] =
    Behaviors.setup { ctx =>
      try {
        val coordinatorRef = ctx.spawn(
          CustodyDeliveryCoordinator[In, RawFeedback, Out](
            settings = config.deliverySettings,
            observers = config.observers,
            clock = config.clock
          ),
          "custody-delivery-coordinator"
        )
        val cpCallbacks = ControlPlaneCallbacks(
          onBroadcastGeneration = (areas, update) => coordinatorRef ! BroadcastGenerationCommand(areas, update),
          onBarrierStuck = config.observers.onBarrierStuck,
          onBarrierEscalated = config.observers.onBarrierEscalated,
          onBreakpointWaitEscalated = config.observers.onBreakpointWaitEscalated
        )
        val cpRef = ctx.spawn(
          ControlPlaneActor(
            controlPlaneId = config.controlPlaneId,
            signer = config.tokenSigner,
            settings = config.controlPlaneSettings,
            callbacks = cpCallbacks,
            clock = config.clock
          ),
          "control-plane"
        )

        val (areaManagers, hostsByArea, hosts) = spawnAreasAndHosts(ctx, config, coordinatorRef)
        val poolDescriptors = spawnPools(ctx, config, coordinatorRef)
        val _ = spawnedPromise.trySuccess(
          SpawnedRuntime(coordinatorRef, cpRef, areaManagers, hostsByArea, hosts, poolDescriptors)
        )
        activeSupervisor(config, coordinatorRef, stopSignal, SpawnedEntities())
      } catch {
        case NonFatal(ex) =>
          val _ = spawnedPromise.tryFailure(ex)
          stopSignal.complete()
          Behaviors.stopped
      }
    }

  private def spawnAreasAndHosts[In <: BatchInputShape[_], RawFeedback, Out](
      ctx: akka.actor.typed.scaladsl.ActorContext[CustodyRuntimeSupervisorCommand[In, RawFeedback, Out]],
      config: CustodyDeliveryBootstrapConfig[In, RawFeedback, Out],
      coordinatorRef: ActorRef[CustodyDeliveryCommand[In, RawFeedback, Out]]
  ): (
      Map[AreaId, ActorRef[EquipmentManagerCommand[In, RawFeedback]]],
      Map[AreaId, Vector[(EquipmentId, ActorRef[EquipmentHostCommand[In, RawFeedback]])]],
      Map[(AreaId, EquipmentId), ActorRef[EquipmentHostCommand[In, RawFeedback]]]
  ) = {
    val ignoreMgrView = ctx.system.ignoreRef[Either[RejectCode, EquipmentManagerView]]
    val areaPairs = config.areas.map { areaSpec =>
      val stepOpt = config.registry.steps.get(areaSpec.nodeId)
      val safeArea = CustodyDeliveryPlanner.sanitizeActorSegment(areaSpec.areaId.value)
      val mgrRef = ctx.spawn(
        EquipmentManager[In, RawFeedback](
          areaId = areaSpec.areaId,
          settings = areaSpec.managerSettings,
          proofVerifier = config.proofVerifier,
          preAdmissionValidator = stepOpt.flatMap(_.preAdmissionValidator),
          clock = config.clock
        ),
        s"mgr-$safeArea"
      )
      val hostPairs = areaSpec.equipmentIds.flatMap { eqId =>
        stepOpt.map { step =>
          val releaseCb = EquipmentManager.hostCapacityReleaseCallback(mgrRef, ignoreMgrView)
          val hostCallbacks = EquipmentHostCallbacks[RawFeedback](
            onCapacityReleased = (releasedEq, eabId, epoch) => {
              releaseCb(releasedEq, eabId, epoch)
              coordinatorRef ! NotifyHostAvailable(areaSpec.areaId, releasedEq, Some(eabId))
            },
            onPrepareRejected = fact => coordinatorRef ! HandleHostPrepareRejected(areaSpec.areaId, fact),
            onDeliverFeedback = env => coordinatorRef ! HandleHostOutboxFeedback(env),
            onProgressReport = (reportedEq, eabId, rawFb) =>
              coordinatorRef ! HandleHostProgressReport(areaSpec.areaId, reportedEq, eabId, rawFb),
            onHeartbeatLost = config.observers.onHeartbeatLost,
            onDangerousKeepAliveAlert = config.observers.onDangerousKeepAliveAlert
          )
          val safeEq = CustodyDeliveryPlanner.sanitizeActorSegment(eqId.value)
          val hostRef = ctx.spawn(
            EquipmentHost[In, RawFeedback](
              equipmentId = eqId,
              areaId = areaSpec.areaId,
              behavior = step.behavior,
              inputCodec = step.inputCodec,
              rawFeedbackCodec = step.rawFeedbackCodec,
              proofVerifier = config.proofVerifier,
              settings = areaSpec.hostSettings,
              callbacks = hostCallbacks,
              clock = config.clock
            ),
            s"host-$safeArea-$safeEq"
          )
          eqId -> hostRef
        }
      }
      (areaSpec.areaId -> mgrRef, areaSpec.areaId -> hostPairs)
    }
    val areaManagers = areaPairs.map(_._1).toMap
    val hostsByArea = areaPairs.map(_._2).toMap
    val hosts = hostsByArea.toVector.flatMap { case (areaId, list) =>
      list.map { case (eqId, ref) => (areaId, eqId) -> ref }
    }.toMap
    (areaManagers, hostsByArea, hosts)
  }

  private def spawnPools[In <: BatchInputShape[_], RawFeedback, Out](
      ctx: akka.actor.typed.scaladsl.ActorContext[CustodyRuntimeSupervisorCommand[In, RawFeedback, Out]],
      config: CustodyDeliveryBootstrapConfig[In, RawFeedback, Out],
      coordinatorRef: ActorRef[CustodyDeliveryCommand[In, RawFeedback, Out]]
  ): Map[CustodyPoolId, CustodyPoolDescriptor] =
    config.pools.map { pSpec =>
      val poolCallbacks = CustodyPoolCallbacks(
        onReservationExpired = ev => coordinatorRef ! HandlePoolReservationExpired(ev),
        onDwellAlertEscalated = ev => config.observers.onDwellAlertEscalated(ev)
      )
      val safePool = CustodyDeliveryPlanner.sanitizeActorSegment(pSpec.poolId.value)
      val poolRef = ctx.spawn(
        CustodyPool(
          poolId = pSpec.poolId,
          settings = pSpec.poolSettings,
          clock = config.clock,
          autoArmTimers = config.autoArmPoolTimers,
          callbacks = poolCallbacks
        ),
        s"pool-$safePool"
      )
      pSpec.poolId -> CustodyPoolDescriptor(
        poolId = pSpec.poolId,
        zoneKind = pSpec.zoneKind,
        boundAreaId = pSpec.boundAreaId,
        slotIds = pSpec.slotIds,
        partitionIds = pSpec.partitionCaps.keys.toVector.sortBy(_.value),
        ref = poolRef
      )
    }.toMap

  private def activeSupervisor[In <: BatchInputShape[_], RawFeedback, Out](
      config: CustodyDeliveryBootstrapConfig[In, RawFeedback, Out],
      coordinatorRef: ActorRef[CustodyDeliveryCommand[In, RawFeedback, Out]],
      stopSignal: StopSignal,
      spawned: SpawnedEntities
  ): Behavior[CustodyRuntimeSupervisorCommand[In, RawFeedback, Out]] =
    Behaviors
      .receive[CustodyRuntimeSupervisorCommand[In, RawFeedback, Out]] { (ctx, msg) =>
        msg match {
          case c: SpawnWorkOrder[In, RawFeedback, Out] =>
            handleSpawnWorkOrder(ctx, config, coordinatorRef, stopSignal, spawned, c)
          case c: SpawnLot[In, RawFeedback, Out] =>
            handleSpawnLot(ctx, config, coordinatorRef, stopSignal, spawned, c)
          case c: RollbackWorkOrderSpawn[In, RawFeedback, Out] =>
            ctx.watchWith(c.ref, WorkOrderRollbackTerminated(c.workOrderId, c.replyTo, c.error))
            ctx.stop(c.ref)
            Behaviors.same
          case c: WorkOrderRollbackTerminated[In, RawFeedback, Out] =>
            c.replyTo ! Left(c.error)
            activeSupervisor(
              config,
              coordinatorRef,
              stopSignal,
              spawned.copy(workOrders = spawned.workOrders - c.workOrderId)
            )
          case c: RollbackLotSpawn[In, RawFeedback, Out] =>
            ctx.watchWith(c.ref, LotRollbackTerminated(c.originalLotId, c.lotId, c.replyTo, c.error))
            ctx.stop(c.ref)
            Behaviors.same
          case c: LotRollbackTerminated[In, RawFeedback, Out] =>
            c.replyTo ! Left(c.error)
            activeSupervisor(
              config,
              coordinatorRef,
              stopSignal,
              spawned.copy(lots = spawned.lots - c.lotId, originalLots = spawned.originalLots - c.originalLotId)
            )
          case _: Shutdown[In, RawFeedback, Out] =>
            Behaviors.stopped
        }
      }
      .receiveSignal { case (_, PostStop) =>
        stopSignal.complete()
        Behaviors.same
      }

  private def handleSpawnWorkOrder[In <: BatchInputShape[_], RawFeedback, Out](
      ctx: akka.actor.typed.scaladsl.ActorContext[CustodyRuntimeSupervisorCommand[In, RawFeedback, Out]],
      config: CustodyDeliveryBootstrapConfig[In, RawFeedback, Out],
      coordinatorRef: ActorRef[CustodyDeliveryCommand[In, RawFeedback, Out]],
      stopSignal: StopSignal,
      spawned: SpawnedEntities,
      c: CustodyRuntimeSupervisorCommand.SpawnWorkOrder[In, RawFeedback, Out]
  ): Behavior[CustodyRuntimeSupervisorCommand[In, RawFeedback, Out]] =
    if (c.workOrderId.value.trim.isEmpty) {
      c.replyTo ! Left(
        CoreRejectCodes.harmless(s"${CustodyDeliveryRuntimeRejectCodes.InvalidBootstrapConfig}:workOrderId")
      )
      Behaviors.same
    } else if (c.workOrderId != config.registry.workOrderId) {
      c.replyTo ! Left(
        CoreRejectCodes.harmless(s"${CustodyDeliveryRuntimeRejectCodes.UnknownWorkOrder}:${c.workOrderId.value}")
      )
      Behaviors.same
    } else if (spawned.workOrders.contains(c.workOrderId)) {
      c.replyTo ! Left(
        CoreRejectCodes.harmless(s"${CustodyDeliveryRuntimeRejectCodes.DuplicateEntityId}:${c.workOrderId.value}")
      )
      Behaviors.same
    } else {
      implicit val sys: ActorSystem[Nothing] = ctx.system
      implicit val ec: ExecutionContext = ctx.system.executionContext
      implicit val askTimeout: Timeout = Timeout(config.deliverySettings.askTimeout)
      val woCallbacks = WorkOrderCallbacks(
        onConwipHeadroomReopened = (woId, wip) => coordinatorRef ! NotifyConwipHeadroomReopened(woId, wip),
        onTombstoned = config.observers.onWorkOrderTombstoned
      )
      val safeWo = CustodyDeliveryPlanner.sanitizeActorSegment(c.workOrderId.value)
      val woRef = ctx.spawn(
        WorkOrderEntity(c.workOrderId, c.settings, woCallbacks, config.clock),
        s"wo-$safeWo-${UUID.randomUUID().toString.take(6)}"
      )
      coordinatorRef
        .ask[Either[RejectCode, CoordinatorView]](r => RegisterWorkOrderCommand(c.workOrderId, woRef, r))
        .onComplete {
          case scala.util.Success(Right(_)) => c.replyTo ! Right(woRef)
          case scala.util.Success(Left(err)) =>
            ctx.self ! RollbackWorkOrderSpawn(c.workOrderId, woRef, c.replyTo, err)
          case scala.util.Failure(ex) =>
            val err = CoreRejectCodes.harmless(
              s"${CustodyDeliveryRuntimeRejectCodes.InvalidBootstrapConfig}:${ex.getClass.getSimpleName}"
            )
            ctx.self ! RollbackWorkOrderSpawn(c.workOrderId, woRef, c.replyTo, err)
        }
      activeSupervisor(
        config,
        coordinatorRef,
        stopSignal,
        spawned.copy(workOrders = spawned.workOrders + c.workOrderId)
      )
    }

  private def validateSpawnLot[In <: BatchInputShape[_], RawFeedback, Out](
      config: CustodyDeliveryBootstrapConfig[In, RawFeedback, Out],
      spawned: SpawnedEntities,
      c: CustodyRuntimeSupervisorCommand.SpawnLot[In, RawFeedback, Out]
  ): Either[RejectCode, Unit] =
    if (c.lotId.value.trim.isEmpty || c.originalLotId.value.trim.isEmpty || c.workOrderId.value.trim.isEmpty)
      Left(CoreRejectCodes.harmless(s"${CustodyDeliveryRuntimeRejectCodes.InvalidBootstrapConfig}:lotId"))
    else if (c.workOrderId != config.registry.workOrderId || !spawned.workOrders.contains(c.workOrderId))
      Left(CoreRejectCodes.harmless(s"${CustodyDeliveryRuntimeRejectCodes.UnknownWorkOrder}:${c.workOrderId.value}"))
    else if (spawned.lots.contains(c.lotId))
      Left(CoreRejectCodes.harmless(s"${CustodyDeliveryRuntimeRejectCodes.DuplicateEntityId}:${c.lotId.value}"))
    else if (spawned.originalLots.contains(c.originalLotId))
      Left(CoreRejectCodes.harmless(s"${CustodyDeliveryRuntimeRejectCodes.DuplicateEntityId}:${c.originalLotId.value}"))
    else Right(())

  private def handleSpawnLot[In <: BatchInputShape[_], RawFeedback, Out](
      ctx: akka.actor.typed.scaladsl.ActorContext[CustodyRuntimeSupervisorCommand[In, RawFeedback, Out]],
      config: CustodyDeliveryBootstrapConfig[In, RawFeedback, Out],
      coordinatorRef: ActorRef[CustodyDeliveryCommand[In, RawFeedback, Out]],
      stopSignal: StopSignal,
      spawned: SpawnedEntities,
      c: CustodyRuntimeSupervisorCommand.SpawnLot[In, RawFeedback, Out]
  ): Behavior[CustodyRuntimeSupervisorCommand[In, RawFeedback, Out]] =
    validateSpawnLot(config, spawned, c) match {
      case Left(err) =>
        c.replyTo ! Left(err)
        Behaviors.same
      case Right(()) =>
        implicit val sys: ActorSystem[Nothing] = ctx.system
        implicit val ec: ExecutionContext = ctx.system.executionContext
        implicit val askTimeout: Timeout = Timeout(config.deliverySettings.askTimeout)
        val lotCallbacks = LotCallbacks(
          onTrackBreakpointWait =
            (woId, lotId, holdId, atMs) => coordinatorRef ! TrackLotBreakpointWait(woId, lotId, holdId, atMs),
          onClearBreakpointWait = (woId, lotId, holdId) => coordinatorRef ! ClearLotBreakpointWait(woId, lotId, holdId),
          onDispatchProcessBatch = config.observers.onLotBatchDispatched,
          onFeedbackAck = config.observers.onLotFeedbackAck,
          onDecisionTimedOut = config.observers.onLotDecisionTimedOut
        )
        val safeLot = CustodyDeliveryPlanner.sanitizeActorSegment(c.lotId.value)
        val lotRef = ctx.spawn(
          LotEntity(
            c.originalLotId,
            c.lotId,
            c.workOrderId,
            c.settings,
            config.proofVerifier,
            lotCallbacks,
            config.clock
          ),
          s"lot-$safeLot-${UUID.randomUUID().toString.take(6)}"
        )
        coordinatorRef
          .ask[Either[RejectCode, CoordinatorView]](r =>
            RegisterLotCommand(c.lotId, lotRef, c.initialToken, r, Some(c.originalLotId))
          )
          .onComplete {
            case scala.util.Success(Right(_)) => c.replyTo ! Right(lotRef)
            case scala.util.Success(Left(err)) =>
              ctx.self ! RollbackLotSpawn(c.originalLotId, c.lotId, lotRef, c.replyTo, err)
            case scala.util.Failure(ex) =>
              val err = CoreRejectCodes.harmless(
                s"${CustodyDeliveryRuntimeRejectCodes.InvalidBootstrapConfig}:${ex.getClass.getSimpleName}"
              )
              ctx.self ! RollbackLotSpawn(c.originalLotId, c.lotId, lotRef, c.replyTo, err)
          }
        val nextSpawned =
          spawned.copy(lots = spawned.lots + c.lotId, originalLots = spawned.originalLots + c.originalLotId)
        activeSupervisor(config, coordinatorRef, stopSignal, nextSpawned)
    }
}

package net.imadz.monarch.persistence.readside

import akka.actor.typed.{ActorRef, ActorSystem, Behavior, DispatcherSelector, PostStop, Terminated}
import akka.actor.typed.scaladsl.Behaviors
import akka.projection.ProjectionBehavior
import com.zaxxer.hikari.{HikariConfig, HikariDataSource}
import net.imadz.monarch.domain._
import play.core.server.AkkaHttpServer

import java.net.InetSocketAddress
import java.util.UUID
import java.util.concurrent.{CountDownLatch, TimeUnit}
import java.util.concurrent.atomic.AtomicBoolean
import javax.sql.DataSource
import scala.util.Try

private[readside] sealed trait ReadSideSupervisorCommand
private[readside] object ReadSideSupervisorCommand {
  final case class PublishCommitted(env: ProjectionEnvelope) extends ReadSideSupervisorCommand
  case object ProjectionHalted extends ReadSideSupervisorCommand
  case object Shutdown extends ReadSideSupervisorCommand
}

/** Running production handle assembled by `MonarchReadSideBootstrap` (`wave_2b2.runtime-binding.json#process`).
  * Implements the exact 4-step shutdown order (`R-27` `Terminated` drain barrier, zero `Await`):
  *   1. Stop `ReadSideServer` (`AkkaHttpServer` + disconnect all SSE subscribers).
  *   2. Signal `ReadSideProjectionSupervisor` to stop `ProjectionBehavior` and wait for `Terminated`.
  *   3. Close isolated query & projection `JdbcReadSideStore`s and owned HikariCP pools strictly AFTER `Terminated`.
  */
final class MonarchReadSideHandle(
    val recoveredState: ReadSideProjectionState,
    val projectionStore: JdbcReadSideStore,
    val queryStore: JdbcReadSideStore,
    val sseHub: ReadSideSseHub,
    val httpServer: ReadSideServer,
    val projectionActor: Option[ActorRef[ReadSideSupervisorCommand]],
    private val closeResourcesNow: () => Unit,
    private val drainLatch: CountDownLatch,
    private val closeTimeoutMillis: Long
) extends AutoCloseable {

  private val stoppedFlag = new AtomicBoolean(false)

  def boundPort: Option[Int] = httpServer.boundPort

  def boundAddress: Option[InetSocketAddress] = httpServer.boundAddress

  def stop(): Unit =
    if (stoppedFlag.compareAndSet(false, true)) {
      val _ = httpServer.stop()
      projectionActor match {
        case Some(supervisor) =>
          supervisor ! ReadSideSupervisorCommand.Shutdown
          try {
            val _ = drainLatch.await(closeTimeoutMillis, TimeUnit.MILLISECONDS)
          } finally closeResourcesNow()
        case None =>
          closeResourcesNow()
      }
    }

  override def close(): Unit = stop()
}

/** Sole production assembly wiring `MonarchJdbcProjection.recoverOnStartup` -> `MonarchJdbcProjection.exactlyOnce`
  * (`ProjectionBehavior` under `ReadSideProjectionSupervisor`) -> Play Framework 2.8.19 `ReadSideServer`
  * (`AkkaHttpServer`) + `ReadSideSseHub` (`DEC-PRODUCTION-BOOTSTRAP-W2B2-02`, zero `com.sun.net.httpserver`, zero
  * write-actor coupling).
  */
object MonarchReadSideBootstrap {

  private final case class TopologySeed(
      areaCapacities: Map[AreaId, Capacity],
      unitCapabilities: Map[(AreaId, EquipmentId), Set[LifecycleCommandKind]]
  )

  private val StoreErr: RejectCode = CoreRejectCodes.harmless(ReadSideRejectCodes.StoreFailure)
  private val DefaultQueryPoolMaxSize: Int = 8
  private val DefaultCloseTimeoutMillis: Long = 10000L
  private val BlockingJdbcDispatcherConfig: String = "akka.projection.jdbc.blocking-jdbc-dispatcher"

  /** Reference marker confirming Play `AkkaHttpServer` backend selection for `DEC-PRODUCTION-BOOTSTRAP-W2B2-02`. */
  private[readside] val playServerProvider = AkkaHttpServer.provider

  /** Starts the full read-side projection + Play HTTP/SSE server from isolated projection and query `DataSource`s.
    * Production default `autoCreateTables = false` enforces pre-provisioned migrations (`R-23`).
    */
  def startFromDataSources(
      system: ActorSystem[_],
      projectionDataSource: DataSource,
      queryDataSource: DataSource,
      projectionSettings: ReadSideProjectionSettings,
      apiConfig: ReadSideApiConfig,
      authenticator: ReadSideAuthenticator,
      tag: String = MonarchProjectionTags.ReadSide,
      projectionName: String = MonarchJdbcProjection.DefaultProjectionName,
      configuredAreaCapacities: Map[AreaId, Capacity] = Map.empty,
      fdcSampler: FdcProgressSampler = HeartbeatOnlyFdcSampler,
      journalHeadProvider: Option[JournalHeadSeqProvider] = None,
      autoCreateTables: Boolean = false,
      clockMillis: () => Long = () => System.currentTimeMillis(),
      configuredUnitCapabilities: Map[(AreaId, EquipmentId), Set[LifecycleCommandKind]] = Map.empty
  ): Either[RejectCode, MonarchReadSideHandle] =
    assembleAndStart(
      system = system,
      projectionDataSource = projectionDataSource,
      queryDataSource = queryDataSource,
      projectionSettings = projectionSettings,
      apiConfig = apiConfig,
      authenticator = authenticator,
      tag = tag,
      projectionName = projectionName,
      topologySeed = TopologySeed(configuredAreaCapacities, configuredUnitCapabilities),
      fdcSampler = fdcSampler,
      journalHeadProvider = journalHeadProvider,
      autoCreateTables = autoCreateTables,
      closeOwnedPools = () => (),
      clockMillis = clockMillis
    )

  /** Production standalone/co-located entrypoint opening two isolated HikariCP pools (projection writes vs read-only
    * monitor queries) against PostgreSQL (or H2 local profile) with fail-closed `autoCreateTables = false` (`R-23`).
    */
  def startFromJdbc(
      system: ActorSystem[_],
      jdbcUrl: String,
      username: String,
      password: String,
      projectionSettings: ReadSideProjectionSettings,
      apiConfig: ReadSideApiConfig,
      authenticator: ReadSideAuthenticator,
      queryPoolMaxSize: Int = DefaultQueryPoolMaxSize,
      schema: Option[String] = None,
      tag: String = MonarchProjectionTags.ReadSide,
      projectionName: String = MonarchJdbcProjection.DefaultProjectionName,
      configuredAreaCapacities: Map[AreaId, Capacity] = Map.empty,
      fdcSampler: FdcProgressSampler = HeartbeatOnlyFdcSampler,
      journalHeadProvider: Option[JournalHeadSeqProvider] = None,
      autoCreateTables: Boolean = false,
      clockMillis: () => Long = () => System.currentTimeMillis(),
      configuredUnitCapabilities: Map[(AreaId, EquipmentId), Set[LifecycleCommandKind]] = Map.empty
  ): Either[RejectCode, MonarchReadSideHandle] =
    for {
      _ <- validatePoolSize(queryPoolMaxSize)
      projPool <- openHikariPool(
        jdbcUrl,
        username,
        password,
        projectionSettings,
        projectionSettings.jdbcPoolMaxSize,
        schema
      )
      queryPool <- openHikariPool(jdbcUrl, username, password, projectionSettings, queryPoolMaxSize, schema).left.map {
        err =>
          projPool.close()
          err
      }
      handle <- assembleAndStart(
        system = system,
        projectionDataSource = projPool,
        queryDataSource = queryPool,
        projectionSettings = projectionSettings,
        apiConfig = apiConfig,
        authenticator = authenticator,
        tag = tag,
        projectionName = projectionName,
        topologySeed = TopologySeed(configuredAreaCapacities, configuredUnitCapabilities),
        fdcSampler = fdcSampler,
        journalHeadProvider = journalHeadProvider,
        autoCreateTables = autoCreateTables,
        closeOwnedPools = () => {
          queryPool.close()
          projPool.close()
        },
        clockMillis = clockMillis
      ).left.map { err =>
        queryPool.close()
        projPool.close()
        err
      }
    } yield handle

  private def assembleAndStart(
      system: ActorSystem[_],
      projectionDataSource: DataSource,
      queryDataSource: DataSource,
      projectionSettings: ReadSideProjectionSettings,
      apiConfig: ReadSideApiConfig,
      authenticator: ReadSideAuthenticator,
      tag: String,
      projectionName: String,
      topologySeed: TopologySeed,
      fdcSampler: FdcProgressSampler,
      journalHeadProvider: Option[JournalHeadSeqProvider],
      autoCreateTables: Boolean,
      closeOwnedPools: () => Unit,
      clockMillis: () => Long
  ): Either[RejectCode, MonarchReadSideHandle] =
    for {
      projectionStore <- JdbcReadSideStore.open(projectionDataSource, projectionSettings, autoCreateTables)
      queryStore <- JdbcReadSideStore.open(queryDataSource, projectionSettings, autoCreateTables).left.map { err =>
        projectionStore.close()
        err
      }
      recovered <- MonarchJdbcProjection.recoverOnStartup(projectionStore, journalHasLag = true).left.map { err =>
        queryStore.close()
        projectionStore.close()
        err
      }
      handle <- startRuntimeComponents(
        system = system,
        projectionDataSource = projectionDataSource,
        projectionStore = projectionStore,
        queryStore = queryStore,
        recovered = recovered,
        apiConfig = apiConfig,
        authenticator = authenticator,
        tag = tag,
        projectionName = projectionName,
        topologySeed = topologySeed,
        fdcSampler = fdcSampler,
        journalHeadProvider = journalHeadProvider,
        closeOwnedPools = closeOwnedPools,
        clockMillis = clockMillis
      )
    } yield handle

  private def startRuntimeComponents(
      system: ActorSystem[_],
      projectionDataSource: DataSource,
      projectionStore: JdbcReadSideStore,
      queryStore: JdbcReadSideStore,
      recovered: ReadSideProjectionState,
      apiConfig: ReadSideApiConfig,
      authenticator: ReadSideAuthenticator,
      tag: String,
      projectionName: String,
      topologySeed: TopologySeed,
      fdcSampler: FdcProgressSampler,
      journalHeadProvider: Option[JournalHeadSeqProvider],
      closeOwnedPools: () => Unit,
      clockMillis: () => Long
  ): Either[RejectCode, MonarchReadSideHandle] = {
    val sseHub = new ReadSideSseHub(apiConfig, recovered.lastGlobalSeq, clockMillis)
    val initialHealth = deriveHealthState(recovered)
    val server = ReadSideServer.create(
      config = apiConfig,
      store = queryStore,
      authenticator = authenticator,
      sseHub = sseHub,
      fdcSampler = fdcSampler,
      journalHeadProvider = journalHeadProvider,
      clockMillis = clockMillis,
      initialHealth = initialHealth
    )
    server.start() match {
      case Left(err) =>
        queryStore.close()
        projectionStore.close()
        Left(err)
      case Right(startedServer) =>
        val drainLatch = new CountDownLatch(1)
        val cleanupOnce = buildCleanupOnce(queryStore, projectionStore, closeOwnedPools, drainLatch)
        val supervisorOpt = spawnSupervisorIfRunnable(
          system = system,
          projectionDataSource = projectionDataSource,
          projectionStore = projectionStore,
          queryStore = queryStore,
          recovered = recovered,
          sseHub = sseHub,
          server = startedServer,
          tag = tag,
          projectionName = projectionName,
          topologySeed = topologySeed,
          cleanupOnce = cleanupOnce
        )
        Right(
          new MonarchReadSideHandle(
            recoveredState = recovered,
            projectionStore = projectionStore,
            queryStore = queryStore,
            sseHub = sseHub,
            httpServer = startedServer,
            projectionActor = supervisorOpt,
            closeResourcesNow = cleanupOnce,
            drainLatch = drainLatch,
            closeTimeoutMillis = DefaultCloseTimeoutMillis
          )
        )
    }
  }

  private[readside] def buildCleanupOnce(
      queryStore: JdbcReadSideStore,
      projectionStore: JdbcReadSideStore,
      closeOwnedPools: () => Unit,
      drainLatch: CountDownLatch
  ): () => Unit = {
    val closed = new AtomicBoolean(false)
    () =>
      if (closed.compareAndSet(false, true)) {
        try {
          queryStore.close()
          projectionStore.close()
          closeOwnedPools()
        } finally drainLatch.countDown()
      }
  }

  private def spawnSupervisorIfRunnable(
      system: ActorSystem[_],
      projectionDataSource: DataSource,
      projectionStore: JdbcReadSideStore,
      queryStore: JdbcReadSideStore,
      recovered: ReadSideProjectionState,
      sseHub: ReadSideSseHub,
      server: ReadSideServer,
      tag: String,
      projectionName: String,
      topologySeed: TopologySeed,
      cleanupOnce: () => Unit
  ): Option[ActorRef[ReadSideSupervisorCommand]] =
    recovered.lifecycle match {
      case ProjectionLifecycle.Halted(_) => None
      case _ =>
        val behavior = supervisorBehavior(
          system = system,
          projectionDataSource = projectionDataSource,
          projectionStore = projectionStore,
          queryStore = queryStore,
          recovered = recovered,
          sseHub = sseHub,
          server = server,
          tag = tag,
          projectionName = projectionName,
          topologySeed = topologySeed,
          cleanupOnce = cleanupOnce
        )
        val actorName = s"monarch-readside-sup-${UUID.randomUUID().toString}"
        val props = DispatcherSelector.fromConfig(BlockingJdbcDispatcherConfig)
        Some(system.systemActorOf(behavior, actorName, props))
    }

  private def supervisorBehavior(
      system: ActorSystem[_],
      projectionDataSource: DataSource,
      projectionStore: JdbcReadSideStore,
      queryStore: JdbcReadSideStore,
      recovered: ReadSideProjectionState,
      sseHub: ReadSideSseHub,
      server: ReadSideServer,
      tag: String,
      projectionName: String,
      topologySeed: TopologySeed,
      cleanupOnce: () => Unit
  ): Behavior[ReadSideSupervisorCommand] =
    Behaviors.setup { ctx =>
      val _ = recovered
      val postCommitHook: ProjectionEnvelope => Unit = env => ctx.self ! ReadSideSupervisorCommand.PublishCommitted(env)
      val haltHook: RejectCode => Unit = _ => ctx.self ! ReadSideSupervisorCommand.ProjectionHalted
      val projection = MonarchJdbcProjection.exactlyOnce(
        system = system,
        dataSource = projectionDataSource,
        store = projectionStore,
        tag = tag,
        projectionName = projectionName,
        configuredAreaCapacities = topologySeed.areaCapacities,
        afterCommit = Some(postCommitHook),
        onHalted = Some(haltHook),
        configuredUnitCapabilities = topologySeed.unitCapabilities
      )
      val child = ctx.spawn(ProjectionBehavior(projection), "monarch-readside-projection")
      ctx.watch(child)
      runningSupervisor(child, queryStore, sseHub, server, cleanupOnce)
    }

  private[readside] def runningSupervisor(
      child: ActorRef[ProjectionBehavior.Command],
      queryStore: JdbcReadSideStore,
      sseHub: ReadSideSseHub,
      server: ReadSideServer,
      cleanupOnce: () => Unit
  ): Behavior[ReadSideSupervisorCommand] =
    Behaviors
      .receiveMessage[ReadSideSupervisorCommand] {
        case ReadSideSupervisorCommand.PublishCommitted(env) =>
          publishCommittedPatch(queryStore, sseHub, server, env)
          Behaviors.same
        case ReadSideSupervisorCommand.ProjectionHalted =>
          val _ = server.syncProjectionHealth(ProjectionHealthState.Halted)
          child ! ProjectionBehavior.Stop
          haltingSupervisor(cleanupOnce, shutdownRequested = false)
        case ReadSideSupervisorCommand.Shutdown =>
          child ! ProjectionBehavior.Stop
          stoppingSupervisor(cleanupOnce)
      }
      .receiveSignal {
        case (_, Terminated(_)) =>
          // Unexpected stop from HandlerRecoveryStrategy.fail -> sync Halted
          val _ = server.syncProjectionHealth(ProjectionHealthState.Halted)
          idleAfterHaltSupervisor(cleanupOnce)
        case (_, PostStop) =>
          cleanupOnce()
          Behaviors.same
      }

  private[readside] def haltingSupervisor(
      cleanupOnce: () => Unit,
      shutdownRequested: Boolean
  ): Behavior[ReadSideSupervisorCommand] =
    Behaviors
      .receiveMessage[ReadSideSupervisorCommand] {
        case ReadSideSupervisorCommand.Shutdown =>
          haltingSupervisor(cleanupOnce, shutdownRequested = true)
        case _ =>
          Behaviors.same
      }
      .receiveSignal {
        case (_, Terminated(_)) =>
          if (shutdownRequested) {
            cleanupOnce()
            Behaviors.stopped
          } else {
            idleAfterHaltSupervisor(cleanupOnce)
          }
        case (_, PostStop) =>
          cleanupOnce()
          Behaviors.same
      }

  private[readside] def stoppingSupervisor(cleanupOnce: () => Unit): Behavior[ReadSideSupervisorCommand] =
    Behaviors
      .receiveMessage[ReadSideSupervisorCommand] { _ =>
        Behaviors.same
      }
      .receiveSignal {
        case (_, Terminated(_)) =>
          cleanupOnce()
          Behaviors.stopped
        case (_, PostStop) =>
          cleanupOnce()
          Behaviors.same
      }

  private[readside] def idleAfterHaltSupervisor(cleanupOnce: () => Unit): Behavior[ReadSideSupervisorCommand] =
    Behaviors
      .receiveMessage[ReadSideSupervisorCommand] {
        case ReadSideSupervisorCommand.PublishCommitted(_) => Behaviors.same
        case ReadSideSupervisorCommand.ProjectionHalted => Behaviors.same
        case ReadSideSupervisorCommand.Shutdown =>
          cleanupOnce()
          Behaviors.stopped
      }
      .receiveSignal { case (_, PostStop) =>
        cleanupOnce()
        Behaviors.same
      }

  private def syncLifecycleHealth(
      queryStore: JdbcReadSideStore,
      server: ReadSideServer
  ): Boolean =
    queryStore.servingStatus() match {
      case Right(status) =>
        val (health, rebuilding) = status.lifecycle match {
          case ProjectionLifecycle.Halted(_) => (ProjectionHealthState.Halted, false)
          case ProjectionLifecycle.Rebuilding(_, _, _) => (ProjectionHealthState.Lagging, true)
          case ProjectionLifecycle.Running => (ProjectionHealthState.Healthy, false)
        }
        val _ = server.syncProjectionHealth(health)
        rebuilding
      case Left(_) => false
    }

  private[readside] def publishCommittedPatch(
      queryStore: JdbcReadSideStore,
      sseHub: ReadSideSseHub,
      server: ReadSideServer,
      env: ProjectionEnvelope
  ): Unit =
    if (syncLifecycleHealth(queryStore, server)) {
      sseHub.recordUnbufferedSeq(env.globalSeq)
    } else {
      resolveRowPatch(queryStore, env) match {
        case Some(patch) => sseHub.publish(patch)
        case None => sseHub.recordUnbufferedSeq(env.globalSeq)
      }
    }

  private[readside] def resolveRowPatch(
      queryStore: JdbcReadSideStore,
      env: ProjectionEnvelope
  ): Option[SsePatchEnvelope] =
    env.aggregateKind match {
      case AggregateKind.WorkOrder =>
        queryStore.getWorkOrder(WorkOrderId(env.aggregateId)).toOption.flatten.map { wo =>
          SsePatchEnvelope(
            env.globalSeq,
            ReadSideApiConstants.TableWorkOrder,
            wo.workOrderId.value,
            ReadSideApiConstants.SseOpUpsert,
            SseViewRow.WorkOrderRow(wo)
          )
        }
      case AggregateKind.Lot =>
        queryStore.getLot(OriginalLotId(env.aggregateId)).toOption.flatten.map { lot =>
          SsePatchEnvelope(
            env.globalSeq,
            ReadSideApiConstants.TableLot,
            lot.originalLotId.value,
            ReadSideApiConstants.SseOpUpsert,
            SseViewRow.LotRow(lot)
          )
        }
      case AggregateKind.EquipmentManager | AggregateKind.EquipmentHost =>
        val areaId = extractAreaId(env)
        queryStore.getEquipmentArea(areaId).toOption.flatten.map { area =>
          SsePatchEnvelope(
            env.globalSeq,
            ReadSideApiConstants.TableEquipmentArea,
            area.areaId.value,
            ReadSideApiConstants.SseOpUpsert,
            SseViewRow.EquipmentAreaRow(area)
          )
        }
      case AggregateKind.ControlPlane =>
        queryStore.getControlPlane().toOption.map { cp =>
          SsePatchEnvelope(
            env.globalSeq,
            ReadSideApiConstants.TableControlPlane,
            cp.singletonId,
            ReadSideApiConstants.SseOpUpsert,
            SseViewRow.ControlPlaneRow(cp)
          )
        }
      case AggregateKind.CustodyPool | AggregateKind.DeliveryTransfer | AggregateKind.CustodyReBatch =>
        JdbcCustodyReadSideSchema.resolveCustodyPatch(queryStore, env)
    }

  private[readside] def extractAreaId(env: ProjectionEnvelope): AreaId =
    env.payload match {
      case JournalEventPayload.Host(areaId, _, _) => areaId
      case JournalEventPayload.Area(areaId, _) => areaId
      case _ => AreaId(env.aggregateId)
    }

  private[readside] def deriveHealthState(state: ReadSideProjectionState): ProjectionHealthState =
    state.lifecycle match {
      case ProjectionLifecycle.Halted(_) => ProjectionHealthState.Halted
      case _ =>
        state.journalCursor match {
          case JournalCursorStatus.CaughtUp => ProjectionHealthState.Healthy
          case JournalCursorStatus.Lagging => ProjectionHealthState.Lagging
        }
    }

  private def validatePoolSize(queryPoolMaxSize: Int): Either[RejectCode, Unit] =
    if (queryPoolMaxSize > 0) Right(())
    else Left(CoreRejectCodes.harmless(s"${ReadSideRejectCodes.InvalidReadSideSettings}:queryPoolMaxSize"))

  private def openHikariPool(
      jdbcUrl: String,
      username: String,
      password: String,
      settings: ReadSideProjectionSettings,
      maxPoolSize: Int,
      schema: Option[String]
  ): Either[RejectCode, HikariDataSource] =
    if (jdbcUrl.trim.isEmpty) {
      Left(CoreRejectCodes.harmless(s"${ReadSideRejectCodes.InvalidReadSideSettings}:jdbcUrl"))
    } else {
      Try {
        val cfg = new HikariConfig()
        cfg.setJdbcUrl(jdbcUrl)
        cfg.setUsername(username)
        cfg.setPassword(password)
        cfg.setDriverClassName(settings.jdbcDialect.jdbcDriverClass)
        cfg.setMaximumPoolSize(maxPoolSize)
        cfg.setConnectionTimeout(settings.jdbcConnectionTimeoutMillis.toLong)
        schema.map(_.trim).filter(_.nonEmpty).foreach(cfg.setSchema)
        new HikariDataSource(cfg)
      }.toEither.left.map(_ => StoreErr)
    }
}

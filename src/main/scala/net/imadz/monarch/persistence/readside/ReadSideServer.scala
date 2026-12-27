package net.imadz.monarch.persistence.readside

import com.typesafe.config.{ConfigFactory, ConfigValueFactory}
import net.imadz.monarch.domain._
import org.slf4j.LoggerFactory
import play.api.{ApplicationLoader, BuiltInComponentsFromContext, Configuration, Environment, Mode}
import play.api.inject.DefaultApplicationLifecycle
import play.api.mvc.EssentialFilter
import play.api.routing.Router
import play.core.server.{AkkaHttpServer, Server, ServerConfig}

import java.io.File
import java.net.InetSocketAddress
import java.util.concurrent.atomic.AtomicReference
import scala.util.Try

/** Embeddable Play Framework 2.8.19 (`play-akka-http-server`) server hosting `ReadSideHttpRoutes` + `ReadSideSseHub`
  * (`wave_2b2/readside_api_lifecycle.ears`, `DEC-PRODUCTION-BOOTSTRAP-W2B2-02`, zero `com.sun.net.httpserver`).
  *
  * Owns the `ReadSideApiState` lifecycle (`Stopped <-> Running`, `Healthy | Lagging | Halted`), enforcing R-19 bounded
  * workers/body/SSE/pagination limits and deterministic SSE + server handle closure on `stop()`.
  */
final class ReadSideServer private (
    val config: ReadSideApiConfig,
    val sseHub: ReadSideSseHub,
    routesFactory: (() => ReadSideApiState) => ReadSideHttpRoutes,
    initialState: ReadSideApiState
) {

  private val logger = LoggerFactory.getLogger(classOf[ReadSideServer])
  private val lifecycleMonitor = new Object
  private val stateRef = new AtomicReference[ReadSideApiState](initialState)
  private val runningServerRef = new AtomicReference[Option[Server]](None)
  private val routesInstance: ReadSideHttpRoutes = routesFactory(() => currentState)

  /** Current statechart snapshot with live SSE sequence window & active subscriber count from `sseHub`. */
  def currentState: ReadSideApiState = {
    val window = sseHub.seqWindow
    stateRef.get() match {
      case stopped: ReadSideApiState.Stopped =>
        stopped.copy(seqWindow = window)
      case running: ReadSideApiState.Running =>
        val active = sseHub.activeClientCount
        val session =
          if (active == 0L) SseSessionRegion.Disconnected(0L)
          else SseSessionRegion.Streaming(active)
        running.copy(seqWindow = window, sseSession = session)
    }
  }

  /** Bound HTTP port when running (resolves actual ephemeral port when configured with `port = 0`). */
  def boundPort: Option[Int] =
    runningServerRef.get().flatMap(_.httpPort)

  /** Bound socket address when running. */
  def boundAddress: Option[InetSocketAddress] =
    runningServerRef.get().map(_.mainAddress)

  /** Starts the Play Framework 2.8.19 `AkkaHttpServer` (idempotent when already `Running`). */
  def start(): Either[RejectCode, ReadSideServer] =
    lifecycleMonitor.synchronized {
      val cur = currentState
      val startOp = ApiLifecycleOp.Start(
        reqMaxWorkers = config.maxWorkers.toLong,
        reqMaxBodyBytes = config.maxBodyBytes.toLong,
        reqMaxSseClients = config.maxSseClients.toLong,
        reqMaxPageLimit = config.maxPageLimit.toLong
      )
      ReadSideApiStateMachine.manageLifecycle(cur, startOp) match {
        case ReadSideApiOutcome.Rejected(code) => Left(code)
        case ReadSideApiOutcome.SucceededEmpty(_) => Right(this)
        case ReadSideApiOutcome.Transitioned(_, _, nextState) =>
          bindPlayServer(nextState)
      }
    }

  /** Stops the Play `AkkaHttpServer` and closes all open SSE streams cleanly (idempotent when `Stopped`). */
  def stop(): Either[RejectCode, ReadSideApiState] =
    lifecycleMonitor.synchronized {
      val cur = currentState
      ReadSideApiStateMachine.manageLifecycle(cur, ApiLifecycleOp.Stop) match {
        case ReadSideApiOutcome.Rejected(code) => Left(code)
        case ReadSideApiOutcome.SucceededEmpty(nextState) =>
          sseHub.disconnectAll()
          Right(nextState)
        case ReadSideApiOutcome.Transitioned(_, _, nextState) =>
          stateRef.set(nextState)
          sseHub.disconnectAll()
          runningServerRef.getAndSet(None).foreach(_.stop())
          Right(nextState)
      }
    }

  /** Synchronizes projection health (`Healthy | Lagging | Halted`) onto the running API statechart. */
  def syncProjectionHealth(health: ProjectionHealthState): Either[RejectCode, ReadSideApiState] =
    lifecycleMonitor.synchronized {
      val op: ApiLifecycleOp = health match {
        case ProjectionHealthState.Healthy => ApiLifecycleOp.SyncHealthy
        case ProjectionHealthState.Lagging => ApiLifecycleOp.SyncLagging
        case ProjectionHealthState.Halted => ApiLifecycleOp.SyncHalted
      }
      val cur = currentState
      ReadSideApiStateMachine.manageLifecycle(cur, op) match {
        case ReadSideApiOutcome.Rejected(code) => Left(code)
        case ReadSideApiOutcome.SucceededEmpty(nextState) =>
          stateRef.set(nextState)
          Right(nextState)
        case ReadSideApiOutcome.Transitioned(_, _, nextState) =>
          stateRef.set(nextState)
          Right(nextState)
      }
    }

  private def bindPlayServer(nextState: ReadSideApiState): Either[RejectCode, ReadSideServer] = {
    val appClassLoader = this.getClass.getClassLoader
    val playHocon = ConfigFactory
      .parseString(
        s"""
           |play.server.pidfile.path = "/dev/null"
           |play.filters.enabled = []
           |play.server.max-content-length = infinite
           |akka.actor.default-dispatcher.fork-join-executor.parallelism-min = 1
           |akka.actor.default-dispatcher.fork-join-executor.parallelism-max = ${config.maxWorkers}
           |""".stripMargin
      )
      .withValue("play.http.secret.key", ConfigValueFactory.fromAnyRef(config.playSecretKey))
      .withFallback(ConfigFactory.load(appClassLoader))
      .resolve()
    val srvCfg = new ServerConfig(
      rootDir = new File("."),
      port = Some(config.port),
      sslPort = None,
      address = config.host,
      mode = Mode.Prod,
      properties = System.getProperties,
      configuration = Configuration(playHocon)
    )
    Try {
      val env = Environment(rootPath = new File("."), classLoader = appClassLoader, mode = Mode.Prod)
      val ctx = ApplicationLoader.Context(
        environment = env,
        initialConfiguration = Configuration(playHocon),
        lifecycle = new DefaultApplicationLifecycle(),
        devContext = None
      )
      val components = new BuiltInComponentsFromContext(ctx) {
        override lazy val router: Router =
          routesInstance.router(defaultActionBuilder, playBodyParsers)(executionContext)
        override def httpFilters: Seq[EssentialFilter] = Nil
      }
      components.application
    }.toEither.left
      .map { ex =>
        logger.error("Failed to initialize Play Application on {}:{}", config.host, Int.box(config.port), ex)
        sseHub.disconnectAll()
        CoreRejectCodes.harmless(ReadSideApiRejectCodes.ApiServerStopped)
      }
      .flatMap { app =>
        Try(AkkaHttpServer.fromApplication(app, srvCfg)).toEither match {
          case Right(server) =>
            stateRef.set(nextState)
            runningServerRef.set(Some(server))
            Right(this)
          case Left(bindEx) =>
            val _ = Try(app.stop())
            logger.error("Failed to bind Play ReadSideServer on {}:{}", config.host, Int.box(config.port), bindEx)
            sseHub.disconnectAll()
            Left(CoreRejectCodes.harmless(ReadSideApiRejectCodes.ApiServerStopped))
        }
      }
  }
}

object ReadSideServer {

  /** Creates a stopped `ReadSideServer` wired to `store`, `authenticator`, `sseHub`, and optional `fdcSampler`. */
  def create(
      config: ReadSideApiConfig,
      store: ReadSideStoreSpi,
      authenticator: ReadSideAuthenticator,
      sseHub: ReadSideSseHub,
      fdcSampler: FdcProgressSampler = HeartbeatOnlyFdcSampler,
      journalHeadProvider: Option[JournalHeadSeqProvider] = None,
      clockMillis: () => Long = () => System.currentTimeMillis(),
      initialHealth: ProjectionHealthState = ProjectionHealthState.Healthy
  ): ReadSideServer = {
    val initialState = ReadSideApiState.Stopped(
      projectionHealth = initialHealth,
      bounds = config.toBounds,
      seqWindow = sseHub.seqWindow
    )
    val factory: (() => ReadSideApiState) => ReadSideHttpRoutes = stateProvider =>
      new ReadSideHttpRoutes(
        config = config,
        store = store,
        authenticator = authenticator,
        sseHub = sseHub,
        stateProvider = stateProvider,
        fdcSampler = fdcSampler,
        journalHeadProvider = journalHeadProvider,
        clockMillis = clockMillis
      )
    new ReadSideServer(config, sseHub, factory, initialState)
  }

  /** Creates and immediately starts a Play Framework 2.8.19 `ReadSideServer`. */
  def start(
      config: ReadSideApiConfig,
      store: ReadSideStoreSpi,
      authenticator: ReadSideAuthenticator,
      sseHub: ReadSideSseHub,
      fdcSampler: FdcProgressSampler = HeartbeatOnlyFdcSampler,
      journalHeadProvider: Option[JournalHeadSeqProvider] = None,
      clockMillis: () => Long = () => System.currentTimeMillis()
  ): Either[RejectCode, ReadSideServer] =
    create(config, store, authenticator, sseHub, fdcSampler, journalHeadProvider, clockMillis).start()
}

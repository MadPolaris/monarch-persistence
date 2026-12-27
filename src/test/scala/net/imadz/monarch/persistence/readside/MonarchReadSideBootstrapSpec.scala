package net.imadz.monarch.persistence.readside

import akka.actor.testkit.typed.scaladsl.ActorTestKit
import com.typesafe.config.ConfigFactory
import com.zaxxer.hikari.{HikariConfig, HikariDataSource}
import net.imadz.monarch.domain._
import net.imadz.monarch.persistence.readside.ReadSideApiJsonCodecs._
import net.imadz.monarch.persistence.workorder._
import org.scalatest.funsuite.AnyFunSuite

import java.net.URI
import java.net.http.{HttpClient, HttpRequest, HttpResponse}
import java.nio.file.Files
import java.time.{Duration, Instant}
import java.util.UUID
import scala.concurrent.duration._
import scala.util.Using

/** End-to-end production assembly test for `MonarchReadSideBootstrap` (`DEC-PRODUCTION-BOOTSTRAP-W2B2-02`):
  *   - Real write-side `WorkOrderEntity` persists Protobuf event via `akka-persistence-jdbc`.
  *   - `MonarchReadSideBootstrap` executes `recoverOnStartup` -> spawns `MonarchJdbcProjection.exactlyOnce` -> starts
  *     Play Framework 2.8.19 `AkkaHttpServer` (`ReadSideServer`).
  *   - Real HTTP client queries `/monitor/health` and `/monitor/work-orders/{id}` and receives projected read views.
  *   - Verifies fail-closed `Halted` preservation on startup and clean idempotent shutdown.
  */
final class MonarchReadSideBootstrapSpec extends AnyFunSuite {

  private val BaseTs: Long = 1700000200000L
  private val ReadToken: String = "boot-read-token-01"
  private val TestPlaySecret: String = "monarch-bootstrap-play-secret-0123456789-abcdef"
  private val authenticator: ReadSideAuthenticator = ReadSideAuthenticator.bearer {
    case `ReadToken` => Some(AuthenticatedMonitorCaller("boot-viewer", ReadSideTokenRole.MonitorReadOnly))
    case _ => None
  }
  private val httpClient: HttpClient = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build()

  private def buildH2Config(jdbcUrl: String): com.typesafe.config.Config =
    ConfigFactory
      .parseString(
        s"""
           |akka.persistence {
           |  journal.plugin = "jdbc-journal"
           |  snapshot-store.plugin = "jdbc-snapshot-store"
           |}
           |jdbc-journal {
           |  use-shared-db = "slick"
           |  tables.event_journal.schemaName = ""
           |  tables.event_tag.schemaName = ""
           |}
           |jdbc-snapshot-store {
           |  use-shared-db = "slick"
           |  tables.snapshot.schemaName = ""
           |}
           |jdbc-read-journal {
           |  use-shared-db = "slick"
           |  refresh-interval = 30ms
           |  max-buffer-size = 100
           |  tables.event_journal.schemaName = ""
           |  tables.event_tag.schemaName = ""
           |}
           |akka-persistence-jdbc.shared-databases.slick {
           |  profile = "slick.jdbc.H2Profile$$"
           |  db {
           |    url = "$jdbcUrl"
           |    user = "sa"
           |    password = ""
           |    driver = "org.h2.Driver"
           |    numThreads = 4
           |    maxConnections = 4
           |    minConnections = 1
           |    connectionPool = "HikariCP"
           |  }
           |}
           |akka.projection.jdbc {
           |  dialect = "h2-dialect"
           |  blocking-jdbc-dispatcher.thread-pool-executor.fixed-pool-size = 4
           |  offset-store {
           |    schema = ""
           |    table = "akka_projection_offset_store"
           |    management-table = "akka_projection_management"
           |    use-lowercase-schema = true
           |  }
           |}
           |""".stripMargin
      )
      .withFallback(ConfigFactory.load())

  private def makeSettings(): ReadSideProjectionSettings =
    ReadSideProjectionSettings
      .create(30, 50, 5000, 50, jdbcPoolMaxSize = 4, jdbcDialect = JdbcSqlDialect.H2)
      .fold(e => fail(s"$e"), identity)

  private def makeApiConfig(): ReadSideApiConfig =
    ReadSideApiConfig
      .create(
        host = "127.0.0.1",
        port = 0,
        maxWorkers = 2,
        maxBodyBytes = 4096,
        maxSseClients = 8,
        defaultPageLimit = 50,
        maxPageLimit = 200,
        ssePatchBufferSize = 64,
        sseClientQueueCapacity = 16,
        sseHeartbeatInterval = 10.seconds,
        lagDegradedThresholdMillis = 5000L,
        playSecretKey = TestPlaySecret
      )
      .fold(e => fail(s"$e"), identity)

  private def initAllTables(jdbcUrl: String): Unit = {
    val hc = new HikariConfig()
    hc.setJdbcUrl(jdbcUrl)
    hc.setUsername("sa")
    hc.setPassword("")
    hc.setDriverClassName(JdbcSqlDialect.H2.jdbcDriverClass)
    hc.setMaximumPoolSize(2)
    val ds = new HikariDataSource(hc)
    try
      Using.resource(ds.getConnection()) { conn =>
        assert(JdbcReadSideSchema.createAkkaPersistenceJdbcTablesIfNotExists(conn, JdbcSqlDialect.H2) == Right(()))
        assert(JdbcReadSideSchema.createAkkaProjectionJdbcTablesIfNotExists(conn) == Right(()))
        assert(JdbcReadSideSchema.createReadSideTablesIfNotExists(conn) == Right(()))
      }
    finally ds.close()
  }

  private def getHttp(port: Int, path: String): HttpResponse[String] = {
    val req = HttpRequest
      .newBuilder(URI.create(s"http://127.0.0.1:$port$path"))
      .header("Authorization", s"Bearer $ReadToken")
      .timeout(Duration.ofSeconds(5))
      .GET()
      .build()
    httpClient.send(req, HttpResponse.BodyHandlers.ofString())
  }

  @annotation.tailrec
  private def pollUntil(deadlineNanos: Long)(cond: => Boolean): Boolean =
    if (cond) true
    else if (System.nanoTime() >= deadlineNanos) false
    else {
      Thread.sleep(50L)
      pollUntil(deadlineNanos)(cond)
    }

  test("MonarchReadSideBootstrap wires WorkOrderEntity -> MonarchJdbcProjection.exactlyOnce -> Play AkkaHttpServer") {
    val tmpDir = Files.createTempDirectory("monarch-rs-boot-")
    val jdbcUrl =
      s"jdbc:h2:file:${tmpDir.resolve("boot_db").toAbsolutePath.toString};MODE=PostgreSQL;DATABASE_TO_LOWER=TRUE;DEFAULT_NULL_ORDERING=HIGH;DB_CLOSE_DELAY=-1"
    initAllTables(jdbcUrl)

    val testKit = ActorTestKit(s"monarch-rs-boot-${UUID.randomUUID().toString}", buildH2Config(jdbcUrl))
    try {
      val woId = WorkOrderId("wo-boot-1")
      val conwip = WorkOrderConwipLimit.create(100L, Some(4096L)).fold(e => fail(s"$e"), identity)
      val retPolicy = ActivationRetentionPolicy.create(60000L).fold(e => fail(s"$e"), identity)
      val woSettings = WorkOrderSettings.create(conwip, retPolicy, 50, 2).fold(e => fail(s"$e"), identity)
      val woActor = testKit.spawn(
        WorkOrderEntity(woId, woSettings, WorkOrderCallbacks(), () => Instant.ofEpochMilli(BaseTs)),
        "wo-boot-1"
      )
      val replyProbe = testKit.createTestProbe[Either[RejectCode, WorkOrderActivationReply]]()
      woActor ! WorkOrderCommand.ActivateWorkOrderCommand(
        request = ActivationRequest(ActivationKey("act-boot-1"), woId, "fp-boot-1", None),
        totalRegisteredItems = Some(100L),
        totalRegisteredAmountMinor = Some(10000L),
        replyTo = replyProbe.ref
      )
      val activated = replyProbe.receiveMessage(10.seconds)
      assert(activated.map(_.view.workOrderId) == Right(woId))

      val handle = MonarchReadSideBootstrap
        .startFromJdbc(
          system = testKit.system,
          jdbcUrl = jdbcUrl,
          username = "sa",
          password = "",
          projectionSettings = makeSettings(),
          apiConfig = makeApiConfig(),
          authenticator = authenticator,
          queryPoolMaxSize = 4
        )
        .fold(e => fail(s"$e"), identity)
      try {
        val port = handle.boundPort.getOrElse(fail("Expected Play AkkaHttpServer bound port"))
        assert(handle.projectionActor.nonEmpty)
        assert(MonarchReadSideBootstrap.playServerProvider != null)

        val projected = pollUntil(System.nanoTime() + 15.seconds.toNanos) {
          getHttp(port, "/monitor/work-orders/wo-boot-1").statusCode() == 200
        }
        assert(projected, "Expected projected WorkOrderView to be served over Play AkkaHttpServer")

        val woResp = getHttp(port, "/monitor/work-orders/wo-boot-1")
        val detail = decode[WorkOrderDetailResponse](woResp.body()).fold(e => fail(s"$e"), identity)
        assert(detail.workOrder.workOrderId == woId)
        assert(detail.workOrder.totalRegisteredItems == 100L)

        val healthResp = getHttp(port, "/monitor/health")
        assert(healthResp.statusCode() == 200)
        val health = decode[MonitorHealthResponse](healthResp.body()).fold(e => fail(s"$e"), identity)
        assert(health.projectedSeq >= 1L)
        assert(health.projectionPhase == ProjectionLifecycle.RunningPhaseName)
        assert(health.invariantStatus == ReadSideApiConstants.InvariantStatusPass)
        // Fresh DB first-event SSE watermark must keep retentionFloorSeq == 0 so lastSeenSeq=0 catches up cleanly
        val hubCaughtUp = pollUntil(System.nanoTime() + 5.seconds.toNanos) {
          handle.sseHub.seqWindow.lastServedSeq >= 1L
        }
        assert(hubCaughtUp)
        assert(handle.sseHub.seqWindow.retentionFloorSeq == 0L)

        // Trigger a live projection halt (by flipping DB state to Halted and persisting a new WO event) ->
        // ProjectionBehavior terminates via HandlerRecoveryStrategy.fail -> supervisor syncs /monitor/health to Halted
        val cur = handle.projectionStore.loadState().fold(e => fail(s"$e"), identity)
        assert(
          handle.projectionStore
            .saveState(cur.copy(lifecycle = ProjectionLifecycle.Halted(HaltCause.InvariantViolation))) == Right(())
        )
        val wo2Id = WorkOrderId("wo-boot-halt-trigger")
        val wo2Actor = testKit.spawn(
          WorkOrderEntity(wo2Id, woSettings, WorkOrderCallbacks(), () => Instant.ofEpochMilli(BaseTs + 1000L)),
          "wo-boot-halt-trigger"
        )
        wo2Actor ! WorkOrderCommand.ActivateWorkOrderCommand(
          request = ActivationRequest(ActivationKey("act-boot-2"), wo2Id, "fp-boot-2", None),
          totalRegisteredItems = Some(10L),
          totalRegisteredAmountMinor = Some(1000L),
          replyTo = replyProbe.ref
        )
        assert(replyProbe.receiveMessage(10.seconds).map(_.view.workOrderId) == Right(wo2Id))
        val syncedHalted = pollUntil(System.nanoTime() + 15.seconds.toNanos) {
          val h = decode[MonitorHealthResponse](getHttp(port, "/monitor/health").body())
          h.map(_.projectionHealth) == Right(ReadSideApiConstants.HealthHalted)
        }
        assert(syncedHalted, "Expected live projection halt to sync /monitor/health projectionHealth == Halted")
      } finally {
        handle.stop()
        // Bounded Terminated drain barrier must complete & close stores/pools BEFORE stop() returns
        assert(handle.queryStore.servingStatus() == Left(CoreRejectCodes.harmless(ReadSideRejectCodes.StoreFailure)))
        assert(
          handle.projectionStore.servingStatus() == Left(CoreRejectCodes.harmless(ReadSideRejectCodes.StoreFailure))
        )
        handle.close()
      }
    } finally testKit.shutdownTestKit()
  }

  test("MonarchJdbcSession isolates post-commit callback exceptions without aborting committed TX") {
    val tmpDir = Files.createTempDirectory("monarch-rs-postcommit-")
    val jdbcUrl =
      s"jdbc:h2:file:${tmpDir.resolve("pc_db").toAbsolutePath.toString};MODE=PostgreSQL;DATABASE_TO_LOWER=TRUE;DEFAULT_NULL_ORDERING=HIGH;DB_CLOSE_DELAY=-1"
    initAllTables(jdbcUrl)
    val hc = new HikariConfig()
    hc.setJdbcUrl(jdbcUrl)
    hc.setUsername("sa")
    hc.setPassword("")
    hc.setDriverClassName(JdbcSqlDialect.H2.jdbcDriverClass)
    hc.setMaximumPoolSize(2)
    val ds = new HikariDataSource(hc)
    try {
      val session = new MonarchJdbcSession(ds)
      session.registerPostCommitAction(() => throw new IllegalStateException("simulated-sse-failure"))
      session.commit()
      // Must NOT throw out of close() after durable commit
      session.close()
    } finally ds.close()
  }

  test(
    "MonarchReadSideBootstrap preserves Halted fail-closed on startup and rejects invalid pool or uninitialized DB"
  ) {
    val tmpDir = Files.createTempDirectory("monarch-rs-boot-halted-")
    val jdbcUrl =
      s"jdbc:h2:file:${tmpDir.resolve("halted_db").toAbsolutePath.toString};MODE=PostgreSQL;DATABASE_TO_LOWER=TRUE;DEFAULT_NULL_ORDERING=HIGH;DB_CLOSE_DELAY=-1"
    val testKit = ActorTestKit(s"monarch-rs-boot-halt-${UUID.randomUUID().toString}", buildH2Config(jdbcUrl))
    try {
      // Fail-closed on bad pool size & blank URL & uninitialized DB (autoCreateTables=false default)
      assert(
        MonarchReadSideBootstrap
          .startFromJdbc(
            testKit.system,
            jdbcUrl,
            "sa",
            "",
            makeSettings(),
            makeApiConfig(),
            authenticator,
            queryPoolMaxSize = 0
          ) ==
          Left(CoreRejectCodes.harmless(s"${ReadSideRejectCodes.InvalidReadSideSettings}:queryPoolMaxSize"))
      )
      assert(
        MonarchReadSideBootstrap
          .startFromJdbc(testKit.system, "  ", "sa", "", makeSettings(), makeApiConfig(), authenticator) ==
          Left(CoreRejectCodes.harmless(s"${ReadSideRejectCodes.InvalidReadSideSettings}:jdbcUrl"))
      )
      assert(
        MonarchReadSideBootstrap
          .startFromJdbc(testKit.system, jdbcUrl, "sa", "", makeSettings(), makeApiConfig(), authenticator) ==
          Left(CoreRejectCodes.harmless(ReadSideRejectCodes.StoreFailure))
      )

      // Seed Halted state in DB and verify bootstrap preserves Halted without spawning projection
      initAllTables(jdbcUrl)
      val seedStore = JdbcReadSideStore.openJdbc(jdbcUrl, "sa", "", makeSettings()).fold(e => fail(s"$e"), identity)
      try {
        val halted = ReadSideProjectionState(
          lifecycle = ProjectionLifecycle.Halted(HaltCause.InvariantViolation),
          journalCursor = JournalCursorStatus.Lagging,
          lastGlobalSeq = 7L,
          violations = Vector(
            InvariantViolationView(
              "vio-7-1",
              ReadSideConstants.InvariantI1,
              ReadSideConstants.FatalHaltSeverity,
              7L,
              "WorkOrder",
              "wo-1",
              "f",
              "{}",
              BaseTs,
              projectionHalted = true
            )
          )
        )
        assert(seedStore.saveState(halted) == Right(()))
      } finally seedStore.close()

      val handle = MonarchReadSideBootstrap
        .startFromJdbc(testKit.system, jdbcUrl, "sa", "", makeSettings(), makeApiConfig(), authenticator)
        .fold(e => fail(s"$e"), identity)
      try {
        assert(handle.projectionActor.isEmpty)
        assert(handle.recoveredState.lifecycle == ProjectionLifecycle.Halted(HaltCause.InvariantViolation))
        val port = handle.boundPort.getOrElse(fail("Expected bound port"))
        val health =
          decode[MonitorHealthResponse](getHttp(port, "/monitor/health").body()).fold(e => fail(s"$e"), identity)
        assert(health.projectionPhase == ProjectionLifecycle.HaltedPhaseName)
        assert(health.projectionHealth == ReadSideApiConstants.HealthHalted)
        assert(health.invariantStatus == ReadSideApiConstants.InvariantStatusFailHalted)
      } finally handle.stop()
    } finally testKit.shutdownTestKit()
  }

  test("MonarchReadSideHandle.stop drains running projection synchronously and ActorSystem PostStop cleans up pools") {
    val tmpDir1 = Files.createTempDirectory("monarch-rs-drain-")
    val jdbcUrl1 =
      s"jdbc:h2:file:${tmpDir1.resolve("drain_db").toAbsolutePath.toString};MODE=PostgreSQL;DATABASE_TO_LOWER=TRUE;DEFAULT_NULL_ORDERING=HIGH;DB_CLOSE_DELAY=-1"
    initAllTables(jdbcUrl1)
    val tk1 = ActorTestKit(s"monarch-rs-drain-${UUID.randomUUID().toString}", buildH2Config(jdbcUrl1))
    try {
      val handle1 = MonarchReadSideBootstrap
        .startFromJdbc(tk1.system, jdbcUrl1, "sa", "", makeSettings(), makeApiConfig(), authenticator)
        .fold(e => fail(s"$e"), identity)
      assert(handle1.projectionActor.nonEmpty)
      // Stopping a RUNNING handle must drain ProjectionBehavior & close stores BEFORE stop() returns
      handle1.stop()
      assert(handle1.queryStore.servingStatus() == Left(CoreRejectCodes.harmless(ReadSideRejectCodes.StoreFailure)))
      assert(
        handle1.projectionStore.servingStatus() == Left(CoreRejectCodes.harmless(ReadSideRejectCodes.StoreFailure))
      )
    } finally tk1.shutdownTestKit()

    val tmpDir2 = Files.createTempDirectory("monarch-rs-poststop-")
    val jdbcUrl2 =
      s"jdbc:h2:file:${tmpDir2.resolve("poststop_db").toAbsolutePath.toString};MODE=PostgreSQL;DATABASE_TO_LOWER=TRUE;DEFAULT_NULL_ORDERING=HIGH;DB_CLOSE_DELAY=-1"
    initAllTables(jdbcUrl2)
    val tk2 = ActorTestKit(s"monarch-rs-poststop-${UUID.randomUUID().toString}", buildH2Config(jdbcUrl2))
    val handle2 = MonarchReadSideBootstrap
      .startFromJdbc(tk2.system, jdbcUrl2, "sa", "", makeSettings(), makeApiConfig(), authenticator)
      .fold(e => fail(s"$e"), identity)
    try {
      assert(handle2.projectionActor.nonEmpty)
      val _ = handle2.httpServer.stop()
    } finally tk2.shutdownTestKit()
    // ActorSystem teardown without handle.stop() must still run PostStop cleanup and close both stores/pools
    assert(handle2.queryStore.servingStatus() == Left(CoreRejectCodes.harmless(ReadSideRejectCodes.StoreFailure)))
    assert(handle2.projectionStore.servingStatus() == Left(CoreRejectCodes.harmless(ReadSideRejectCodes.StoreFailure)))
  }

  test(
    "Single-slot rebuild E2E probes: honest Rebuilding/Replay API, exact journal parity & idempotent repeat rebuild"
  ) {
    val tmpDir = Files.createTempDirectory("monarch-rs-single-rebuild-")
    val jdbcUrl =
      s"jdbc:h2:file:${tmpDir.resolve("rebuild_db").toAbsolutePath.toString};MODE=PostgreSQL;DATABASE_TO_LOWER=TRUE;DEFAULT_NULL_ORDERING=HIGH;DB_CLOSE_DELAY=-1"
    initAllTables(jdbcUrl)
    val testKit = ActorTestKit(s"monarch-rs-reb-${UUID.randomUUID().toString}", buildH2Config(jdbcUrl))
    try {
      val woId = WorkOrderId("wo-reb-01")
      val conwip = WorkOrderConwipLimit.create(100L, Some(4096L)).fold(e => fail(s"$e"), identity)
      val retPolicy = ActivationRetentionPolicy.create(60000L).fold(e => fail(s"$e"), identity)
      val woSettings = WorkOrderSettings.create(conwip, retPolicy, 50, 2).fold(e => fail(s"$e"), identity)
      val woActor = testKit.spawn(
        WorkOrderEntity(woId, woSettings, WorkOrderCallbacks(), () => Instant.ofEpochMilli(BaseTs)),
        "wo-reb-01"
      )
      val replyProbe = testKit.createTestProbe[Either[RejectCode, WorkOrderActivationReply]]()
      woActor ! WorkOrderCommand.ActivateWorkOrderCommand(
        request = ActivationRequest(ActivationKey("act-reb-1"), woId, "fp-reb-1", None),
        totalRegisteredItems = Some(80L),
        totalRegisteredAmountMinor = Some(8000L),
        replyTo = replyProbe.ref
      )
      assert(replyProbe.receiveMessage(10.seconds).map(_.view.workOrderId) == Right(woId))

      // Run initial bootstrap to project event 1 and capture baseline authoritative full WorkOrderView
      val h0 = MonarchReadSideBootstrap
        .startFromJdbc(testKit.system, jdbcUrl, "sa", "", makeSettings(), makeApiConfig(), authenticator)
        .fold(e => fail(s"$e"), identity)
      val baselineWo: net.imadz.monarch.persistence.readside.WorkOrderView =
        try {
          val port = h0.boundPort.getOrElse(fail("Expected port"))
          assert(
            pollUntil(System.nanoTime() + 15.seconds.toNanos)(
              getHttp(port, s"/monitor/work-orders/${woId.value}").statusCode() == 200
            )
          )
          decode[WorkOrderDetailResponse](getHttp(port, s"/monitor/work-orders/${woId.value}").body())
            .fold(e => fail(s"$e"), _.workOrder)
        } finally h0.stop()

      // Execute TWO CONSECUTIVE single-slot rebuild cycles (repeat rebuild idempotency probe!)
      val rebuiltSnapshots = (1 to 2).map { cycle =>
        val store = JdbcReadSideStore.openJdbc(jdbcUrl, "sa", "", makeSettings()).fold(e => fail(s"$e"), identity)
        val server = ReadSideServer
          .create(
            makeApiConfig(),
            store,
            authenticator,
            new ReadSideSseHub(makeApiConfig(), 0L, () => BaseTs),
            clockMillis = () => BaseTs
          )
          .start()
          .fold(e => fail(s"$e"), identity)
        try {
          // Step 1: beginRebuild clears single-slot tables and sets Rebuilding
          assert(
            store.beginRebuild(s"op-cycle-$cycle", s"single-slot-rebuild-$cycle").map(_.lifecycle) ==
              Right(ProjectionLifecycle.Rebuilding(None, s"op-cycle-$cycle", s"single-slot-rebuild-$cycle"))
          )
          val port = server.boundPort.getOrElse(fail("Expected port"))
          // Probe 1: During Rebuilding, BOTH /monitor/health & /monitor/snapshot report Rebuilding/Replay & empty views
          val hReb =
            decode[MonitorHealthResponse](getHttp(port, "/monitor/health").body()).fold(e => fail(s"$e"), identity)
          assert(hReb.projectionPhase == ProjectionLifecycle.RebuildingPhaseName)
          assert(hReb.dataSourceMode == ReadSideApiConstants.DataSourceModeReplay)
          assert(hReb.projectedSeq == 0L)
          val sReb =
            decode[MonitorSnapshotResponse](getHttp(port, "/monitor/snapshot").body()).fold(e => fail(s"$e"), identity)
          assert(sReb.projectionPhase == ProjectionLifecycle.RebuildingPhaseName)
          assert(sReb.dataSourceMode == ReadSideApiConstants.DataSourceModeReplay)
          assert(sReb.workOrders == Vector.empty)
          assert(sReb.lots == Vector.empty)
          assert(sReb.areas == Vector.empty)
          assert(sReb.controlPlane == ControlPlaneView.Empty)
          assert(sReb.violations == Vector.empty)

          // Step 2: Official Akka ProjectionManagement.clearOffset resets offset cleanly with zero manual SQL
          val cleared = scala.concurrent.Await.result(
            MonarchJdbcProjection.clearStoppedOffset(testKit.system, store.dataSource),
            10.seconds
          )
          assert(cleared == akka.Done)
        } finally {
          val _ = server.stop()
          store.close()
        }

        // Step 3: Restart projection -> replays from seq 1 while in Rebuilding -> completeRebuild -> exact parity
        val hReb = MonarchReadSideBootstrap
          .startFromJdbc(testKit.system, jdbcUrl, "sa", "", makeSettings(), makeApiConfig(), authenticator)
          .fold(e => fail(s"$e"), identity)
        try {
          assert(
            pollUntil(System.nanoTime() + 15.seconds.toNanos)(
              hReb.queryStore.servingStatus().map(_.lastGlobalSeq) == Right(baselineWo.lastGlobalSeq)
            )
          )
          assert(hReb.projectionStore.verifyRebuildState() == Right(true))
          assert(
            hReb.projectionStore.completeRebuild(replayVerified = true).map(_.lifecycle) ==
              Right(ProjectionLifecycle.Running)
          )
          val port = hReb.boundPort.getOrElse(fail("Expected port"))
          val snap =
            decode[MonitorSnapshotResponse](getHttp(port, "/monitor/snapshot").body()).fold(e => fail(s"$e"), identity)
          assert(snap.projectionPhase == ProjectionLifecycle.RunningPhaseName)
          assert(snap.dataSourceMode == ReadSideApiConstants.DataSourceModeLive)
          assert(snap.workOrders == Vector(baselineWo))
          snap
        } finally hReb.stop()
      }
      // Probe 3: Cycle 1 and Cycle 2 full snapshots are 100% identical (no skipped events, no halt)
      assert(rebuiltSnapshots(0) == rebuiltSnapshots(1))
    } finally testKit.shutdownTestKit()
  }
}

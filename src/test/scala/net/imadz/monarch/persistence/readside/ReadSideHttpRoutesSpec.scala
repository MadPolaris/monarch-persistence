package net.imadz.monarch.persistence.readside

import akka.actor.testkit.typed.scaladsl.ActorTestKit
import akka.stream.testkit.scaladsl.TestSink
import com.typesafe.config.ConfigFactory
import com.zaxxer.hikari.{HikariConfig, HikariDataSource}
import net.imadz.monarch.domain._
import net.imadz.monarch.persistence.readside.ReadSideApiJsonCodecs._
import net.imadz.monarch.persistence.readside.ReadSideJsonCodecs.{decode => _, encode => _, _}
import org.scalatest.funsuite.AnyFunSuite

import java.net.URI
import java.net.http.{HttpClient, HttpRequest, HttpResponse}
import java.nio.file.Files
import java.time.Duration
import java.util.UUID
import scala.concurrent.duration._
import scala.util.Using

/** Live Play Framework 2.8.19 (`AkkaHttpServer` + `sird` + `EventSource` + `play-json`) end-to-end test suite for all
  * 10+1 read-only endpoints, `MonitorReadOnly` token isolation, `405` non-GET rejection, `413` bounded body check, SSE
  * catch-up / gap / slow-client fallback, FDC P2 placeholder, and `R-14` single-field config perturbation table.
  */
final class ReadSideHttpRoutesSpec extends AnyFunSuite {

  private val BaseTs: Long = 1700000100000L
  private val ReadToken: String = "mon-read-token-01"
  private val ControlToken: String = "ctrl-write-token-01"
  private val TestPlaySecret: String = "monarch-test-play-secret-key-0123456789-abcdef"

  private val authenticator: ReadSideAuthenticator = ReadSideAuthenticator.bearer {
    case `ReadToken` => Some(AuthenticatedMonitorCaller("viewer-01", ReadSideTokenRole.MonitorReadOnly))
    case `ControlToken` => Some(AuthenticatedMonitorCaller("ctrl-op-01", ReadSideTokenRole.ControlPlaneOnly))
    case _ => None
  }

  private val httpClient: HttpClient = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build()

  private def openSeededStore(): (HikariDataSource, JdbcReadSideStore, ReadSideProjectionState) = {
    val tmpDir = Files.createTempDirectory("monarch-readside-http-")
    val jdbcUrl =
      s"jdbc:h2:file:${tmpDir.resolve("rs_http").toAbsolutePath.toString};MODE=PostgreSQL;DATABASE_TO_LOWER=TRUE;DEFAULT_NULL_ORDERING=HIGH;DB_CLOSE_DELAY=-1"
    val hc = new HikariConfig()
    hc.setJdbcUrl(jdbcUrl)
    hc.setUsername("sa")
    hc.setPassword("")
    hc.setDriverClassName(JdbcSqlDialect.H2.jdbcDriverClass)
    hc.setMaximumPoolSize(4)
    val ds = new HikariDataSource(hc)
    Using.resource(ds.getConnection()) { conn =>
      assert(JdbcReadSideSchema.createReadSideTablesIfNotExists(conn) == Right(()))
    }
    val settings = ReadSideProjectionSettings
      .create(30, 50, 5000, 50, jdbcPoolMaxSize = 4, jdbcDialect = JdbcSqlDialect.H2)
      .fold(e => fail(s"$e"), identity)
    val store = JdbcReadSideStore.open(ds, settings).fold(e => fail(s"$e"), identity)
    val seeded = buildSeededState()
    assert(store.saveState(seeded) == Right(()))
    (ds, store, seeded)
  }

  private def buildSeededState(): ReadSideProjectionState = {
    val woId = WorkOrderId("wo-http-1")
    val origLotId = OriginalLotId("lot-http-1")
    val lotId = LotId("lot-http-1")
    val areaId = AreaId("area-http-1")
    val eq1 = EquipmentId("eq-http-1")
    val eq2 = EquipmentId("eq-http-2")
    val eq3 = EquipmentId("eq-http-3")
    val eab1 = EquipmentAreaBatchId("eab-http-1")

    val wo = WorkOrderView(
      workOrderId = woId,
      activationKey = "act-http-1",
      paramFingerprint = "fp-http-1",
      parentActivationKey = None,
      phase = ReadSideConstants.PhaseActive,
      terminalReceiptRef = None,
      totalRegisteredItems = 100L,
      scannedItems = 60L,
      unscannedItems = 40L,
      dispatchedItems = 50L,
      businessRejectedItems = 10L,
      completedItems = 20L,
      failedItems = 5L,
      uncertainHeldItems = 5L,
      inFlightItems = 15L,
      pendingBreakpointItems = 5L,
      totalRegisteredAmountMinor = 10000L,
      scannedAmountMinor = 6000L,
      unscannedAmountMinor = 4000L,
      dispatchedAmountMinor = 5000L,
      businessRejectedAmountMinor = 1000L,
      completedAmountMinor = 2000L,
      failedAmountMinor = 500L,
      uncertainHeldAmountMinor = 500L,
      inFlightAmountMinor = 1500L,
      pendingBreakpointAmountMinor = 500L,
      conwipMaxInFlightItems = 50L,
      conwipMaxInFlightBytes = Some(4096L),
      conwipActiveWipBytes = 1024L,
      feederCursorSortKey = "k-10",
      feederCursorEpoch = 2L,
      feederBlockedBy = ReadSideConstants.FeederBlockedNone,
      updatedAtMillis = BaseTs,
      lastGlobalSeq = 12L
    )
    val activePb = ProcessBatchRow(
      processBatchId = ProcessBatchId("pb-active-1"),
      nodeId = NodeId("step-1"),
      areaId = Some(areaId),
      itemCount = 15L,
      amountMinor = 1500L,
      executionTokenId = ExecutionTokenId("et-1"),
      isDecisionPoint = false,
      countsTowardConservation = true
    )
    val zeroPb = activePb.copy(processBatchId = ProcessBatchId("pb-zero-filtered"), itemCount = 0L)
    val lot = LotView(
      workOrderId = woId,
      originalLotId = origLotId,
      lotId = lotId,
      lotPhase = ReadSideConstants.PhaseActive,
      totalItems = 50L,
      totalAmountMinor = 5000L,
      completedItems = 20L,
      failedItems = 5L,
      uncertainItems = 5L,
      inFlightItems = 15L,
      pendingBreakpointItems = 5L,
      completedAmountMinor = 2000L,
      failedAmountMinor = 500L,
      uncertainAmountMinor = 500L,
      inFlightAmountMinor = 1500L,
      pendingBreakpointAmountMinor = 500L,
      awaitingToken = false,
      activeHolds = Vector.empty,
      activeNodes = Set(NodeId("step-1")),
      activeProcessBatches = Vector(activePb, zeroPb),
      pendingBreakpoints = Vector.empty,
      historySummary = Map(
        NodeId("step-1") -> NodeSummaryDto(NodeId("step-1"), 1L, 20L, 5L, 5L, BaseTs - 1000L, BaseTs)
      ),
      updatedAtMillis = BaseTs,
      lastGlobalSeq = 12L
    )
    val anchor = ProvenanceAnchorDto(eq2, areaId, eab1, BaseTs - 500L, None)
    val area = EquipmentAreaView(
      areaId = areaId,
      maxItems = 200L,
      maxBytes = 8192L,
      maxBatchItems = 50L,
      maxConcurrentBatches = 4,
      allocatedItems = 40L,
      queuedItems = 10L,
      inFlightItems = 30L,
      usedBytes = 2048L,
      queuedBatches = Vector(AreaQueuedBatchRow(ProcessBatchId("pb-q-1"), woId, lotId, 10L, 512L, Some(origLotId))),
      units = Vector(
        EquipmentUnitRow(
          eq1,
          areaId,
          ReadSideConstants.ExecIdle,
          ReadSideConstants.OccAvailable,
          None,
          0L,
          0L,
          None,
          heartbeatLost = false,
          None,
          verificationRequired = false,
          None,
          keepAliveAlert = false,
          0,
          None
        ),
        EquipmentUnitRow(
          eq2,
          areaId,
          ReadSideConstants.ExecRunning,
          ReadSideConstants.OccOccupied,
          Some(eab1),
          3L,
          2L,
          Some("tkt-2"),
          heartbeatLost = false,
          None,
          verificationRequired = false,
          None,
          keepAliveAlert = false,
          0,
          Some(anchor)
        ),
        EquipmentUnitRow(
          eq3,
          areaId,
          ReadSideConstants.ExecRunning,
          ReadSideConstants.OccOccupied,
          Some(eab1),
          4L,
          3L,
          None,
          heartbeatLost = true,
          Some("HB_TIMEOUT"),
          verificationRequired = false,
          None,
          keepAliveAlert = false,
          1,
          None
        )
      ),
      updatedAtMillis = BaseTs,
      lastGlobalSeq = 12L
    )
    val cp = ControlPlaneView.Empty.copy(
      systemGeneration = 3L,
      excludedAreas = Set(AreaId("area-excl-1")),
      issuedTokenAudits = Vector(
        TokenAuditDto(
          "sha256-fp-01",
          "cp-1",
          "key-1",
          "lot:lot-http-1",
          "sys=3",
          BaseTs + 60000L,
          BaseTs,
          "admin-1",
          "audit"
        )
      ),
      updatedAtMillis = BaseTs,
      lastGlobalSeq = 12L
    )
    val edge = SplitMergeEdge(
      edgeId = "edge-http-1",
      workOrderId = woId,
      originalLotId = origLotId,
      edgeKind = SplitMergeEdgeKind.Split,
      fromIds = Vector("br-root"),
      toIds = Vector("br-child-1", "br-child-2"),
      forkId = Some(ForkId("fork-1")),
      nodeId = Some(NodeId("step-1")),
      areaId = Some(areaId),
      itemCount = 50L,
      amountMinor = 5000L,
      countsTowardConservation = true,
      occurredAtMillis = BaseTs,
      globalSeq = 11L
    )
    val branch = BranchView(
      workOrderId = woId,
      originalLotId = origLotId,
      branchId = BranchId("br-child-1"),
      executionTokenId = ExecutionTokenId("et-1"),
      parentBranchId = Some(BranchId("br-root")),
      forkId = Some(ForkId("fork-1")),
      currentNodeId = NodeId("step-1"),
      status = ReadSideConstants.BranchStatusActive,
      itemCount = 25L,
      amountMinor = 2500L,
      countsTowardConservation = true,
      updatedAtMillis = BaseTs
    )
    val timeline = Vector(
      TimelineView(
        10L,
        BaseTs - 200L,
        woId.value,
        TimelineLane.Judgment,
        "WorkOrder",
        woId.value,
        P0EventRegistry.WoWorkOrderActivated,
        "WO activated",
        Some(woId.value),
        None,
        None,
        None,
        None,
        None,
        None,
        None
      ),
      TimelineView(
        12L,
        BaseTs,
        woId.value,
        TimelineLane.Physical,
        "EquipmentHost",
        eq2.value,
        P0EventRegistry.HostStarted,
        "Host started",
        Some(woId.value),
        Some(origLotId.value),
        Some(lotId.value),
        Some(eq2.value),
        Some(areaId.value),
        Some(eab1.value),
        None,
        None
      )
    )
    val violation = InvariantViolationView(
      violationId = "vio-12-1",
      invariantCode = ReadSideConstants.InvariantI1,
      severity = ReadSideConstants.FatalHaltSeverity,
      globalSeq = 12L,
      aggregateType = "WorkOrder",
      aggregateId = woId.value,
      expectedFormula = ReadSideMessages.FormulaI1WoDispatchedItems,
      actualValuesJson = """{"delta":0}""",
      detectedAtMillis = BaseTs,
      projectionHalted = false
    )
    ReadSideProjectionState(
      lifecycle = ProjectionLifecycle.Running,
      journalCursor = JournalCursorStatus.CaughtUp,
      lastGlobalSeq = 12L,
      workOrders = Map(woId -> wo),
      lots = Map(origLotId -> lot),
      controlPlane = cp,
      areas = Map(areaId -> area),
      timeline = timeline,
      violations = Vector(violation),
      splitMergeEdges = Vector(edge),
      branches = Map(branch.branchId -> branch)
    )
  }

  private def makeConfig(
      maxBodyBytes: Int = 256,
      maxSseClients: Int = 2,
      maxPageLimit: Int = 50,
      patchBufferSize: Int = 4,
      clientQueueCap: Int = 2,
      port: Int = 0,
      playSecretKey: String = TestPlaySecret
  ): ReadSideApiConfig =
    ReadSideApiConfig
      .create(
        host = "127.0.0.1",
        port = port,
        maxWorkers = 2,
        maxBodyBytes = maxBodyBytes,
        maxSseClients = maxSseClients,
        defaultPageLimit = math.min(20, maxPageLimit),
        maxPageLimit = maxPageLimit,
        ssePatchBufferSize = patchBufferSize,
        sseClientQueueCapacity = clientQueueCap,
        sseHeartbeatInterval = 5.seconds,
        lagDegradedThresholdMillis = 5000L,
        playSecretKey = playSecretKey
      )
      .fold(e => fail(s"$e"), identity)

  private def send(
      port: Int,
      method: String,
      path: String,
      tokenOpt: Option[String] = Some(ReadToken),
      body: String = "",
      headers: Map[String, String] = Map.empty
  ): HttpResponse[String] = {
    val builder = HttpRequest.newBuilder(URI.create(s"http://127.0.0.1:$port$path")).timeout(Duration.ofSeconds(10))
    tokenOpt.foreach(t => builder.header("Authorization", s"Bearer $t"))
    headers.foreach { case (k, v) => builder.header(k, v) }
    method match {
      case "GET" if body.isEmpty => builder.GET()
      case other => builder.method(other, HttpRequest.BodyPublishers.ofString(body))
    }
    httpClient.send(builder.build(), HttpResponse.BodyHandlers.ofString())
  }

  private def decodeOrFail[A: play.api.libs.json.Reads](raw: String): A =
    decode[A](raw).fold(e => fail(s"JSON decode failed ($e): $raw"), identity)

  test("ReadSideApiConfig single-field perturbation table (R-14) and Typesafe Config loader") {
    val valid =
      ReadSideApiConfig.create(
        "127.0.0.1",
        8082,
        4,
        65536,
        64,
        100,
        1000,
        10000,
        256,
        15.seconds,
        5000L,
        TestPlaySecret
      )
    assert(valid.map(_.port) == Right(8082))

    val cases: Vector[(String, Either[RejectCode, ReadSideApiConfig], String)] = Vector(
      (
        "blank-host",
        ReadSideApiConfig.create("  ", 8082, 4, 65536, 64, 100, 1000, 10000, 256, 15.seconds, 5000L, TestPlaySecret),
        s"${ReadSideApiRejectCodes.InvalidApiConfig}:host"
      ),
      (
        "neg-port",
        ReadSideApiConfig
          .create("127.0.0.1", -1, 4, 65536, 64, 100, 1000, 10000, 256, 15.seconds, 5000L, TestPlaySecret),
        s"${ReadSideApiRejectCodes.InvalidApiConfig}:port"
      ),
      (
        "high-port",
        ReadSideApiConfig.create(
          "127.0.0.1",
          65536,
          4,
          65536,
          64,
          100,
          1000,
          10000,
          256,
          15.seconds,
          5000L,
          TestPlaySecret
        ),
        s"${ReadSideApiRejectCodes.InvalidApiConfig}:port"
      ),
      (
        "zero-workers",
        ReadSideApiConfig
          .create("127.0.0.1", 8082, 0, 65536, 64, 100, 1000, 10000, 256, 15.seconds, 5000L, TestPlaySecret),
        ReadSideApiRejectCodes.ApiInvalidMaxWorkers
      ),
      (
        "zero-body",
        ReadSideApiConfig.create("127.0.0.1", 8082, 4, 0, 64, 100, 1000, 10000, 256, 15.seconds, 5000L, TestPlaySecret),
        ReadSideApiRejectCodes.ApiInvalidMaxBodyBytes
      ),
      (
        "zero-sse",
        ReadSideApiConfig
          .create("127.0.0.1", 8082, 4, 65536, 0, 100, 1000, 10000, 256, 15.seconds, 5000L, TestPlaySecret),
        ReadSideApiRejectCodes.ApiInvalidMaxSseClients
      ),
      (
        "zero-max-page",
        ReadSideApiConfig
          .create("127.0.0.1", 8082, 4, 65536, 64, 100, 0, 10000, 256, 15.seconds, 5000L, TestPlaySecret),
        ReadSideApiRejectCodes.ApiInvalidMaxPageLimit
      ),
      (
        "default-gt-max",
        ReadSideApiConfig.create(
          "127.0.0.1",
          8082,
          4,
          65536,
          64,
          1001,
          1000,
          10000,
          256,
          15.seconds,
          5000L,
          TestPlaySecret
        ),
        s"${ReadSideApiRejectCodes.InvalidApiConfig}:defaultPageLimit"
      ),
      (
        "zero-patch-buf",
        ReadSideApiConfig.create("127.0.0.1", 8082, 4, 65536, 64, 100, 1000, 0, 256, 15.seconds, 5000L, TestPlaySecret),
        s"${ReadSideApiRejectCodes.InvalidApiConfig}:ssePatchBufferSize"
      ),
      (
        "zero-queue-cap",
        ReadSideApiConfig
          .create("127.0.0.1", 8082, 4, 65536, 64, 100, 1000, 10000, 0, 15.seconds, 5000L, TestPlaySecret),
        s"${ReadSideApiRejectCodes.InvalidApiConfig}:sseClientQueueCapacity"
      ),
      (
        "low-heartbeat",
        ReadSideApiConfig
          .create("127.0.0.1", 8082, 4, 65536, 64, 100, 1000, 10000, 256, 50.millis, 5000L, TestPlaySecret),
        s"${ReadSideApiRejectCodes.InvalidApiConfig}:sseHeartbeatInterval"
      ),
      (
        "zero-lag",
        ReadSideApiConfig
          .create("127.0.0.1", 8082, 4, 65536, 64, 100, 1000, 10000, 256, 15.seconds, 0L, TestPlaySecret),
        s"${ReadSideApiRejectCodes.InvalidApiConfig}:lagDegradedThresholdMillis"
      ),
      (
        "short-secret",
        ReadSideApiConfig.create("127.0.0.1", 8082, 4, 65536, 64, 100, 1000, 10000, 256, 15.seconds, 5000L, "short"),
        s"${ReadSideApiRejectCodes.InvalidApiConfig}:playSecretKey"
      ),
      (
        "changeme-secret",
        ReadSideApiConfig.create("127.0.0.1", 8082, 4, 65536, 64, 100, 1000, 10000, 256, 15.seconds, 5000L, "changeme"),
        s"${ReadSideApiRejectCodes.InvalidApiConfig}:playSecretKey"
      )
    )
    cases.foreach { case (label, actual, expectedCode) =>
      assert(actual == Left(CoreRejectCodes.harmless(expectedCode)), s"perturbation $label mismatch: $actual")
    }

    val cfg = ConfigFactory.parseString(
      s"""
         |monarch.readside.http {
         |  bindHost = "127.0.0.1"
         |  bindPort = 8082
         |  blockingThreads = 4
         |  maxBodyBytes = 65536
         |  defaultPageLimit = 100
         |  maxPageLimit = 1000
         |  playSecretKey = "$TestPlaySecret"
         |}
         |monarch.readside.sse {
         |  maxClients = 64
         |  patchBufferSize = 10000
         |  clientQueueCapacity = 256
         |  heartbeatMillis = 15000
         |}
         |monarch.monitor.lagDegradedThresholdMillis = 5000
         |""".stripMargin
    )
    val loaded = ReadSideApiConfig.fromTypesafeConfig(cfg).fold(e => fail(s"$e"), identity)
    assert(loaded.host == "127.0.0.1")
    assert(loaded.port == 8082)
    assert(loaded.maxPageLimit == 1000)
    assert(loaded.sseHeartbeatInterval == 15.seconds)
    assert(loaded.playSecretKey == TestPlaySecret)
    // Missing secret fails closed
    val missingSecretCfg = cfg.withoutPath("monarch.readside.http.playSecretKey")
    assert(
      ReadSideApiConfig.fromTypesafeConfig(missingSecretCfg) ==
        Left(CoreRejectCodes.harmless(ReadSideApiRejectCodes.InvalidApiConfig))
    )
    assert(
      ReadSideApiConfig.fromTypesafeConfig(ConfigFactory.empty()) ==
        Left(CoreRejectCodes.harmless(ReadSideApiRejectCodes.InvalidApiConfig))
    )
  }

  test(
    "Play 2.8.19 AkkaHttpServer serves all 10+1 GET-only routes with strict authz, 405, 413, pagination, and FDC P2"
  ) {
    val (ds, store, _) = openSeededStore()
    val cfg = makeConfig(maxBodyBytes = 32, maxPageLimit = 25)
    val hub = new ReadSideSseHub(cfg, initialLastServedSeq = 12L, clockMillis = () => BaseTs)
    val headProvider = new JournalHeadSeqProvider {
      override def currentHeadSeq(): Either[RejectCode, Long] = Right(15L)
    }
    val server =
      ReadSideServer.create(cfg, store, authenticator, hub, HeartbeatOnlyFdcSampler, Some(headProvider), () => BaseTs)
    assert(
      server.syncProjectionHealth(ProjectionHealthState.Lagging) == Left(
        CoreRejectCodes.harmless(ReadSideApiRejectCodes.ApiServerStopped)
      )
    )
    assert(server.stop().map(_.serverStateName) == Right(ReadSideApiConstants.ServerStopped))
    val started = server.start().fold(e => fail(s"$e"), identity)
    assert(started.start() == Right(started))
    val port = started.boundPort.getOrElse(fail("Expected bound ephemeral port"))
    assert(started.boundAddress.map(_.getPort) == Some(port))
    try {
      // 1. Non-GET 405 enforcement (zero write routes)
      Vector("POST", "PUT", "DELETE", "PATCH").foreach { m =>
        val resp = send(port, m, "/monitor/health", body = """{"mut":"no"}""")
        assert(resp.statusCode() == 405)
        assert(decodeOrFail[ApiErrorResponse](resp.body()).code == ReadSideApiRejectCodes.HttpMethodNotAllowed405)
      }

      // 2. Authz 401 (missing / invalid) & 403 (ControlPlaneOnly token isolation)
      val r401Missing = send(port, "GET", "/monitor/health", tokenOpt = None)
      assert(r401Missing.statusCode() == 401)
      assert(decodeOrFail[ApiErrorResponse](r401Missing.body()).code == ReadSideApiRejectCodes.HttpUnauthorized401)

      val r401Bad = send(port, "GET", "/monitor/health", tokenOpt = Some("bad-token"))
      assert(r401Bad.statusCode() == 401)
      assert(decodeOrFail[ApiErrorResponse](r401Bad.body()).code == ReadSideApiRejectCodes.HttpUnauthorized401)

      val r403 = send(port, "GET", "/monitor/health", tokenOpt = Some(ControlToken))
      assert(r403.statusCode() == 403)
      assert(decodeOrFail[ApiErrorResponse](r403.body()).code == ReadSideApiRejectCodes.HttpForbiddenTokenIsolation403)

      // 3. R-19 bounded body 413
      val r413 = send(port, "GET", "/monitor/health", body = "x" * 64)
      assert(r413.statusCode() == 413)
      assert(decodeOrFail[ApiErrorResponse](r413.body()).code == ReadSideApiRejectCodes.HttpPayloadTooLarge413)

      // 4. Unknown route 404
      val r404 = send(port, "GET", "/monitor/nonexistent")
      assert(r404.statusCode() == 404)
      assert(decodeOrFail[ApiErrorResponse](r404.body()).code == ReadSideApiRejectCodes.HttpNotFound404)

      // 5. GET /monitor/health + projection health sync
      assert(
        started.syncProjectionHealth(ProjectionHealthState.Lagging).map(_.projectionHealth) == Right(
          ProjectionHealthState.Lagging
        )
      )
      val healthResp = send(port, "GET", "/monitor/health")
      assert(healthResp.statusCode() == 200)
      val health = decodeOrFail[MonitorHealthResponse](healthResp.body())
      assert(health.projectedSeq == 12L)
      assert(health.journalHeadSeq == 15L)
      assert(health.lag == 3L)
      assert(health.lagMillis == 5000L)
      assert(health.projectionHealth == ReadSideApiConstants.HealthLagging)
      assert(health.violationCount == 1)

      // 6. GET /monitor/snapshot + pagination boundaries
      val snapResp = send(port, "GET", "/monitor/snapshot?workOrderId=wo-http-1&limit=10&offset=0")
      assert(snapResp.statusCode() == 200)
      val snap = decodeOrFail[MonitorSnapshotResponse](snapResp.body())
      assert(snap.snapshotSeq == 12L)
      assert(snap.workOrders.map(_.workOrderId) == Vector(WorkOrderId("wo-http-1")))
      assert(snap.lots.map(_.originalLotId) == Vector(OriginalLotId("lot-http-1")))
      assert(snap.areas.map(_.areaId) == Vector(AreaId("area-http-1")))
      assert(snap.violations.size == 1)

      assert(send(port, "GET", "/monitor/snapshot?limit=0").statusCode() == 400)
      assert(
        decodeOrFail[ApiErrorResponse](
          send(port, "GET", "/monitor/snapshot?limit=0").body()
        ).code == ReadSideApiRejectCodes.HttpInvalidPagination400
      )
      assert(
        decodeOrFail[ApiErrorResponse](
          send(port, "GET", "/monitor/snapshot?limit=26").body()
        ).code == ReadSideApiRejectCodes.HttpPageLimitExceeded400
      )

      // 7. GET /monitor/work-orders/{id}
      val woResp = send(port, "GET", "/monitor/work-orders/wo-http-1?limit=5&offset=0")
      assert(woResp.statusCode() == 200)
      val woDetail = decodeOrFail[WorkOrderDetailResponse](woResp.body())
      assert(woDetail.workOrder.workOrderId == WorkOrderId("wo-http-1"))
      assert(woDetail.workOrder.conwipActiveWipItems == 25L)
      assert(woDetail.lots.size == 1)
      assert(send(port, "GET", "/monitor/work-orders/wo-missing").statusCode() == 404)
      assert(
        decodeOrFail[ApiErrorResponse](
          send(port, "GET", "/monitor/work-orders/wo-http-1?workOrderId=wo-other").body()
        ).code == ReadSideApiRejectCodes.HttpIdentityMismatch400
      )

      // 8. GET /monitor/lots/{id} (Must-Fix 4 filters out zero-item ProcessBatch)
      val lotResp = send(port, "GET", "/monitor/lots/lot-http-1")
      assert(lotResp.statusCode() == 200)
      val lotDetail = decodeOrFail[LotDetailResponse](lotResp.body())
      assert(lotDetail.lot.activeProcessBatches.map(_.processBatchId) == Vector(ProcessBatchId("pb-active-1")))
      assert(send(port, "GET", "/monitor/lots/lot-missing").statusCode() == 404)

      // 9. GET /monitor/lots/{id}/branches
      val brResp = send(port, "GET", "/monitor/lots/lot-http-1/branches?limit=10&offset=0")
      assert(brResp.statusCode() == 200)
      val brDetail = decodeOrFail[LotBranchesResponse](brResp.body())
      assert(brDetail.edges.map(_.edgeId) == Vector("edge-http-1"))
      assert(brDetail.branches.map(_.branchId) == Vector(BranchId("br-child-1")))
      assert(send(port, "GET", "/monitor/lots/lot-missing/branches").statusCode() == 404)

      // 10. GET /monitor/areas/{id} (single-source DEV counts + WAIT RATE)
      val areaResp = send(port, "GET", "/monitor/areas/area-http-1?limit=10&offset=0")
      assert(areaResp.statusCode() == 200)
      val areaDetail = decodeOrFail[AreaDetailResponse](areaResp.body())
      assert(areaDetail.totalUnits == 3)
      assert(areaDetail.availableUnits == 1)
      assert(areaDetail.busyUnits == 2)
      assert(areaDetail.alertUnits == 1)
      assert(areaDetail.waitRatePct == 25)

      // 11. GET /monitor/control-plane
      val cpResp = send(port, "GET", "/monitor/control-plane?scope=system")
      assert(cpResp.statusCode() == 200)
      val cpDetail = decodeOrFail[ControlPlaneDetailResponse](cpResp.body())
      assert(cpDetail.scope == Some("system"))
      assert(cpDetail.controlPlane.systemGeneration == 3L)
      assert(cpDetail.controlPlane.issuedTokenAudits.map(_.tokenFingerprintSha256) == Vector("sha256-fp-01"))

      // 12. GET /monitor/timeline (mandatory filter + correlationId / aggregateId drilldown)
      val tlNoFilter = send(port, "GET", "/monitor/timeline")
      assert(tlNoFilter.statusCode() == 400)
      assert(decodeOrFail[ApiErrorResponse](tlNoFilter.body()).code == ReadSideApiRejectCodes.TimelineFilterRequired400)

      val tlCorr = decodeOrFail[TimelineQueryResponse](
        send(port, "GET", "/monitor/timeline?correlationId=wo-http-1&fromSeq=10&limit=10").body()
      )
      assert(tlCorr.entries.map(_.globalSeq) == Vector(10L, 12L))

      val tlAgg = decodeOrFail[TimelineQueryResponse](
        send(port, "GET", "/monitor/timeline?aggregateId=eq-http-2&fromSeq=11&limit=10").body()
      )
      assert(tlAgg.entries.map(_.globalSeq) == Vector(12L))

      // 13. GET /monitor/violations
      val vioResp =
        decodeOrFail[ViolationsQueryResponse](send(port, "GET", "/monitor/violations?limit=5&offset=0").body())
      assert(vioResp.violations.map(_.violationId) == Vector("vio-12-1"))

      // 14. GET /monitor/equipment/{id}/progress (low-freq OK vs P2 high-freq 501 vs 404 vs 400)
      val fdcOk = send(port, "GET", "/monitor/equipment/eq-http-2/progress?window=5m")
      assert(fdcOk.statusCode() == 200)
      val fdcDto = decodeOrFail[EquipmentProgressResponse](fdcOk.body())
      assert(fdcDto.equipmentId == EquipmentId("eq-http-2"))
      assert(fdcDto.areaId == AreaId("area-http-1"))
      assert(!fdcDto.highFreqFdcAvailable)
      assert(fdcDto.samplingChannel == ReadSideApiConstants.SamplingChannelHeartbeatOnly)
      assert(fdcDto.window == Some("5m"))

      val fdc501 = send(port, "GET", "/monitor/equipment/eq-http-2/progress?mode=high-freq")
      assert(fdc501.statusCode() == 501)
      assert(decodeOrFail[ApiErrorResponse](fdc501.body()).code == ReadSideApiRejectCodes.FdcHighFreqDeferredP2501)

      val fdc404 = send(port, "GET", "/monitor/equipment/eq-unknown/progress")
      assert(fdc404.statusCode() == 404)
      assert(decodeOrFail[ApiErrorResponse](fdc404.body()).code == ReadSideApiRejectCodes.HttpEquipmentNotFound404)

      val fdc400 = send(port, "GET", "/monitor/equipment/eq-http-2/progress?equipmentId=eq-other")
      assert(fdc400.statusCode() == 400)
      assert(decodeOrFail[ApiErrorResponse](fdc400.body()).code == ReadSideApiRejectCodes.HttpIdentityMismatch400)
    } finally {
      val _ = started.stop()
      store.close()
      ds.close()
    }
  }

  test(
    "ReadSideSseHub & GET /monitor/stream enforce Last-Event-ID catch-up, retention gap snapshot-required, capacity 503, and slow-client fallback without stalling"
  ) {
    val testKit = ActorTestKit(s"readside-sse-${UUID.randomUUID().toString}")
    implicit val system: akka.actor.typed.ActorSystem[Nothing] = testKit.system
    val (ds, store, seeded) = openSeededStore()
    val cfg = makeConfig(maxSseClients = 1, patchBufferSize = 2, clientQueueCap = 1)
    val hub = new ReadSideSseHub(cfg, initialLastServedSeq = 0L, clockMillis = () => BaseTs)
    val woView = seeded.workOrders(WorkOrderId("wo-http-1"))
    val server = ReadSideServer.create(cfg, store, authenticator, hub, clockMillis = () => BaseTs)
    val started = server.start().fold(e => fail(s"$e"), identity)
    val port = started.boundPort.getOrElse(fail("Expected bound port"))
    try {
      // Publish 4 patches into ring buffer of size 2 -> retentionFloorSeq = 3, lastServedSeq = 4
      (1L to 4L).foreach { seq =>
        hub.publish(
          SsePatchEnvelope(
            seq = seq,
            table = ReadSideApiConstants.TableWorkOrder,
            key = woView.workOrderId.value,
            op = ReadSideApiConstants.SseOpUpsert,
            view = SseViewRow.WorkOrderRow(woView.copy(lastGlobalSeq = seq))
          )
        )
      }
      assert(hub.seqWindow == SseSeqWindow(3L, 4L))

      // 1. Live HTTP GET /monitor/stream with retention gap -> emits snapshot-required and closes
      val gapResp = send(port, "GET", "/monitor/stream?lastSeenSeq=1")
      assert(gapResp.statusCode() == 200)
      val ct = gapResp.headers().firstValue("Content-Type").orElse("")
      assert(ct.toLowerCase.startsWith("text/event-stream"))
      val gapLines = gapResp.body().linesIterator.map(_.trim).filter(_.nonEmpty).toVector
      assert(gapLines.contains(s"event: ${ReadSideApiConstants.SseEventSnapshotRequired}"))
      val gapDataJson = gapLines
        .collectFirst { case l if l.startsWith("data:") => l.stripPrefix("data:").trim }
        .getOrElse(fail(s"Missing SSE data line in: ${gapResp.body()}"))
      assert(
        decodeOrFail[SseSnapshotRequiredPayload](gapDataJson) == SseSnapshotRequiredPayload(
          reason = ReadSideApiConstants.SseReasonGap,
          lastSeenSeq = 1L,
          retentionFloorSeq = 3L,
          lastServedSeq = 4L,
          snapshotPath = ReadSideApiConstants.SnapshotPath
        )
      )

      // 2. HTTP negative & future lastSeenSeq -> 400
      val negResp = send(port, "GET", "/monitor/stream?lastSeenSeq=-1")
      assert(negResp.statusCode() == 400)
      assert(decodeOrFail[ApiErrorResponse](negResp.body()).code == ReadSideApiRejectCodes.SseInvalidLastSeenSeq400)

      val futResp = send(port, "GET", "/monitor/stream?lastSeenSeq=99")
      assert(futResp.statusCode() == 400)
      assert(decodeOrFail[ApiErrorResponse](futResp.body()).code == ReadSideApiRejectCodes.SseFutureSeq400)

      // 3. Direct Akka Streams catch-up (Last-Event-ID = 3) + capacity 503 + slow-client SlowFallback without stalling
      val parsedResume = hub.parseLastSeenSeq(None, Some("3"))
      assert(parsedResume == Right(Some(3L)))
      val sub = hub.openStream(started.currentState, Some(3L), Some("client-slow")).fold(e => fail(s"$e"), identity)
      assert(sub.phase == SseClientPhase.Streaming)
      assert(hub.activeClientCount == 1L)

      // Second client rejected with 503 when maxSseClients == 1
      val capResp = send(port, "GET", "/monitor/stream?lastSeenSeq=4")
      assert(capResp.statusCode() == 503)
      assert(decodeOrFail[ApiErrorResponse](capResp.body()).code == ReadSideApiRejectCodes.SseClientCapacityExceeded503)

      // Materialize stream with deterministic TestSink probe (inputBuffer=1): catch-up seq=4 occupies the 1-slot
      // downstream buffer without demand, so live queue (cap=1) deterministically accepts seq=5 (still Streaming)
      // and overflows on seq=6 -> SlowFallback + exact snapshot-required (zero AsyncCallback timing race)
      val probe = sub.source.runWith(
        TestSink
          .probe[play.api.libs.EventSource.Event](testKit.system.classicSystem)
          .withAttributes(akka.stream.Attributes.inputBuffer(1, 1))
      )
      probe.ensureSubscription()

      // Push seq=5 -> fits in live queue (cap=1), remains Streaming
      hub.publish(
        SsePatchEnvelope(
          seq = 5L,
          table = ReadSideApiConstants.TableWorkOrder,
          key = woView.workOrderId.value,
          op = ReadSideApiConstants.SseOpUpsert,
          view = SseViewRow.WorkOrderRow(woView.copy(lastGlobalSeq = 5L))
        )
      )
      assert(hub.subscriberPhase("client-slow") == Some(SseClientPhase.Streaming))

      // Push seq=6 -> overflows live queue (cap=1), transitions deterministically to SlowFallback
      hub.publish(
        SsePatchEnvelope(
          seq = 6L,
          table = ReadSideApiConstants.TableWorkOrder,
          key = woView.workOrderId.value,
          op = ReadSideApiConstants.SseOpUpsert,
          view = SseViewRow.WorkOrderRow(woView.copy(lastGlobalSeq = 6L))
        )
      )
      assert(hub.subscriberPhase("client-slow") == Some(SseClientPhase.SlowFallback))

      // Drain catch-up patch (seq=4) first, then exact terminal snapshot-required, then stream completion
      val catchUpEv = probe.requestNext(5.seconds)
      assert(catchUpEv.id == Some("4"))
      assert(catchUpEv.name == Some(ReadSideApiConstants.SseEventPatch))
      val catchUpJson = play.api.libs.json.Json.parse(catchUpEv.data)
      assert((catchUpJson \ "seq").as[Long] == 4L)
      assert((catchUpJson \ "table").as[String] == ReadSideApiConstants.TableWorkOrder)
      assert((catchUpJson \ "key").as[String] == woView.workOrderId.value)
      assert((catchUpJson \ "op").as[String] == ReadSideApiConstants.SseOpUpsert)
      assert((catchUpJson \ "view").as[WorkOrderView] == woView.copy(lastGlobalSeq = 4L))

      val fallbackEv = probe.requestNext(5.seconds)
      assert(fallbackEv.name == Some(ReadSideApiConstants.SseEventSnapshotRequired))
      assert(
        decodeOrFail[SseSnapshotRequiredPayload](fallbackEv.data) == SseSnapshotRequiredPayload(
          reason = ReadSideApiConstants.SseReasonSlowClient,
          lastSeenSeq = 6L,
          retentionFloorSeq = 5L,
          lastServedSeq = 6L,
          snapshotPath = ReadSideApiConstants.SnapshotPath
        )
      )
      probe.expectComplete()
      assert(hub.activeClientCount == 0L)
    } finally {
      val _ = started.stop()
      store.close()
      ds.close()
      testKit.shutdownTestKit()
    }
  }

  test(
    "Adversarial Review Closure: Replay dataSourceMode, combined timeline filter, POST unknown 405, R-11 all 9 SseViewRow codecs, duplicate clientId isolation, special secret & bind failure cleanup"
  ) {
    val testKit = ActorTestKit(s"readside-adv-${UUID.randomUUID().toString}")
    implicit val system: akka.actor.typed.ActorSystem[Nothing] = testKit.system
    val (ds, store, seeded) = openSeededStore()
    val specialSecret = """prod-secret-"quoted"-\$dollar-0123456789-abcdef"""
    val cfg = makeConfig(maxBodyBytes = 32, maxPageLimit = 25, playSecretKey = specialSecret)
    val hub = new ReadSideSseHub(cfg, initialLastServedSeq = 12L, clockMillis = () => BaseTs)
    val server = ReadSideServer.create(cfg, store, authenticator, hub, clockMillis = () => BaseTs)
    val started = server.start().fold(e => fail(s"$e"), identity)
    val port = started.boundPort.getOrElse(fail("Expected bound port"))
    try {
      // 1. Bind conflict on occupied port fails closed cleanly without leaking Play ActorSystem
      val conflictCfg = makeConfig(port = port)
      val conflictServer = ReadSideServer.create(conflictCfg, store, authenticator, hub, clockMillis = () => BaseTs)
      assert(conflictServer.start() == Left(CoreRejectCodes.harmless(ReadSideApiRejectCodes.ApiServerStopped)))
      assert(conflictServer.boundPort.isEmpty)

      // 2. POST to unknown path returns 405 (not 404) without draining body
      val postUnknown = send(port, "POST", "/monitor/nonexistent", body = "x" * 128)
      assert(postUnknown.statusCode() == 405)
      assert(decodeOrFail[ApiErrorResponse](postUnknown.body()).code == ReadSideApiRejectCodes.HttpMethodNotAllowed405)

      // 3. Invalid pagination params (offset=-1, limit=abc, fromSeq=-1) -> 400
      assert(send(port, "GET", "/monitor/snapshot?offset=-1").statusCode() == 400)
      assert(send(port, "GET", "/monitor/snapshot?limit=abc").statusCode() == 400)
      assert(send(port, "GET", "/monitor/timeline?correlationId=wo-http-1&fromSeq=-1").statusCode() == 400)

      // 3b. Chunked GET body > maxBodyBytes -> 413 fail-fast cancellation
      val chunkedReq = HttpRequest
        .newBuilder(URI.create(s"http://127.0.0.1:$port/monitor/health"))
        .header("Authorization", s"Bearer $ReadToken")
        .timeout(Duration.ofSeconds(10))
        .method(
          "GET",
          HttpRequest.BodyPublishers
            .ofInputStream(() => new java.io.ByteArrayInputStream(("z" * 128).getBytes("UTF-8")))
        )
        .build()
      val chunkedResp = httpClient.send(chunkedReq, HttpResponse.BodyHandlers.ofString())
      assert(chunkedResp.statusCode() == 413)
      assert(decodeOrFail[ApiErrorResponse](chunkedResp.body()).code == ReadSideApiRejectCodes.HttpPayloadTooLarge413)

      // 4. Combined correlationId + aggregateId timeline filter returns exact intersection only
      val tlBoth =
        send(port, "GET", "/monitor/timeline?correlationId=wo-http-1&aggregateId=eq-http-2&fromSeq=10&limit=10")
      assert(tlBoth.statusCode() == 200)
      val tlBothDto = decodeOrFail[TimelineQueryResponse](tlBoth.body())
      assert(tlBothDto.correlationId == Some("wo-http-1"))
      assert(tlBothDto.aggregateId == Some("eq-http-2"))
      assert(tlBothDto.entries.map(_.globalSeq) == Vector(12L))

      // 5. Single-Slot Rebuilding Probe: BOTH /monitor/health AND /monitor/snapshot honestly report
      //    projectionPhase == "Rebuilding" & dataSourceMode == "Replay", and /monitor/snapshot returns EMPTY views
      //    (never serving stale or partial data pretending to be live)
      assert(
        store.beginRebuild("op-r1", "verify replay mode").map(_.lifecycle) ==
          Right(ProjectionLifecycle.Rebuilding(None, "op-r1", "verify replay mode"))
      )
      val hReplay = decodeOrFail[MonitorHealthResponse](send(port, "GET", "/monitor/health").body())
      assert(hReplay.projectionPhase == ProjectionLifecycle.RebuildingPhaseName)
      assert(hReplay.dataSourceMode == ReadSideApiConstants.DataSourceModeReplay)
      assert(hReplay.projectedSeq == 0L)
      val sReplay = decodeOrFail[MonitorSnapshotResponse](send(port, "GET", "/monitor/snapshot").body())
      assert(sReplay.projectionPhase == ProjectionLifecycle.RebuildingPhaseName)
      assert(sReplay.dataSourceMode == ReadSideApiConstants.DataSourceModeReplay)
      assert(sReplay.snapshotSeq == 0L)
      assert(sReplay.workOrders == Vector.empty)
      assert(sReplay.lots == Vector.empty)
      assert(sReplay.controlPlane == ControlPlaneView.Empty)
      assert(sReplay.areas == Vector.empty)
      assert(sReplay.violations == Vector.empty)
      // Completing verified rebuild restores Running + Live mode cleanly
      assert(store.completeRebuild(replayVerified = true).map(_.lifecycle) == Right(ProjectionLifecycle.Running))
      val hDone = decodeOrFail[MonitorHealthResponse](send(port, "GET", "/monitor/health").body())
      assert(hDone.projectionPhase == ProjectionLifecycle.RunningPhaseName)
      assert(hDone.dataSourceMode == ReadSideApiConstants.DataSourceModeLive)

      // 6. Duplicate clientId SSE re-registration closes old channel; old postStop AND stale deliverToSubscriber
      //    outcomes (Closed / Overflowed) NEVER evict or degrade the replacement subscriber
      val sub1 = hub.openStream(started.currentState, Some(12L), Some("dup-c1")).fold(e => fail(s"$e"), identity)
      val sub2 = hub.openStream(started.currentState, Some(12L), Some("dup-c1")).fold(e => fail(s"$e"), identity)
      val p1 = sub1.source.runWith(TestSink.probe[play.api.libs.EventSource.Event](testKit.system.classicSystem))
      p1.request(1).expectComplete()
      // Simulate concurrent publish delivering to stale closed/overflowed channel of replaced subscriber
      val staleClosedChan =
        new SseSubscriberChannel(1, SseChannelBuffer(Vector.empty, Vector.empty, None, closed = true))
      hub.deliverToSubscriber(
        ActiveSseSubscriber("dup-c1", SseClientPhase.Streaming, staleClosedChan),
        play.api.libs.EventSource.Event("stale", Some("99"), Some(ReadSideApiConstants.SseEventPatch)),
        hub.seqWindow
      )
      val staleFullChan = new SseSubscriberChannel(
        1,
        SseChannelBuffer(
          Vector.empty,
          Vector(play.api.libs.EventSource.Event("fill", Some("98"), Some(ReadSideApiConstants.SseEventPatch))),
          None,
          closed = false
        )
      )
      hub.deliverToSubscriber(
        ActiveSseSubscriber("dup-c1", SseClientPhase.Streaming, staleFullChan),
        play.api.libs.EventSource.Event("overflow", Some("99"), Some(ReadSideApiConstants.SseEventPatch)),
        hub.seqWindow
      )
      assert(hub.activeClientCount == 1L)
      assert(hub.subscriberPhase("dup-c1") == Some(SseClientPhase.Streaming))
      val p2 = sub2.source.runWith(TestSink.probe[play.api.libs.EventSource.Event](testKit.system.classicSystem))
      hub.publish(
        SsePatchEnvelope(
          13L,
          ReadSideApiConstants.TableWorkOrder,
          "wo-http-1",
          ReadSideApiConstants.SseOpUpsert,
          SseViewRow.WorkOrderRow(seeded.workOrders(WorkOrderId("wo-http-1")))
        )
      )
      assert(p2.requestNext(5.seconds).id == Some("13"))
      p2.cancel()

      // 7. R-11 non-zero sentinel encode + typed decode for ALL 9 SseViewRow variants + SseHeartbeatPayload + SseSnapshotRequiredPayload
      val wo = seeded.workOrders(WorkOrderId("wo-http-1"))
      val lot = seeded.lots(OriginalLotId("lot-http-1"))
      val area = seeded.areas(AreaId("area-http-1"))
      val tl = seeded.timeline.head
      val vio = seeded.violations.head
      val edge = seeded.splitMergeEdges.head
      val br = seeded.branches(BranchId("br-child-1"))
      def viewJson(row: SseViewRow, seq: Long): play.api.libs.json.JsValue = {
        val env = SsePatchEnvelope(seq, "tbl", s"k-$seq", ReadSideApiConstants.SseOpUpsert, row)
        val parsed = play.api.libs.json.Json.parse(encode(env))
        assert((parsed \ "seq").as[Long] == seq)
        assert((parsed \ "key").as[String] == s"k-$seq")
        assert((parsed \ "op").as[String] == ReadSideApiConstants.SseOpUpsert)
        (parsed \ "view").get
      }
      assert(viewJson(SseViewRow.WorkOrderRow(wo), 101L).as[WorkOrderView] == wo)
      assert(viewJson(SseViewRow.LotRow(lot), 102L).as[LotView] == lot)
      assert(
        viewJson(SseViewRow.ControlPlaneRow(seeded.controlPlane), 103L).as[ControlPlaneView] == seeded.controlPlane
      )
      assert(viewJson(SseViewRow.EquipmentAreaRow(area), 104L).as[EquipmentAreaView] == area)
      assert(viewJson(SseViewRow.TimelineRow(tl), 105L).as[TimelineView] == tl)
      assert(viewJson(SseViewRow.ViolationRow(vio), 106L).as[InvariantViolationView] == vio)
      assert(viewJson(SseViewRow.SplitMergeEdgeRow(edge), 107L).as[SplitMergeEdge] == edge)
      assert(viewJson(SseViewRow.BranchRow(br), 108L).as[BranchView] == br)
      assert(viewJson(SseViewRow.DeletedRow("LotView"), 109L) == play.api.libs.json.JsNull)

      val hb = SseHeartbeatPayload(42L, BaseTs + 99L)
      assert(decode[SseHeartbeatPayload](encode(hb)) == Right(hb))
      val sr =
        SseSnapshotRequiredPayload(ReadSideApiConstants.SseReasonGap, 5L, 10L, 15L, ReadSideApiConstants.SnapshotPath)
      assert(decode[SseSnapshotRequiredPayload](encode(sr)) == Right(sr))
    } finally {
      val _ = started.stop()
      store.close()
      ds.close()
      testKit.shutdownTestKit()
    }
  }
}

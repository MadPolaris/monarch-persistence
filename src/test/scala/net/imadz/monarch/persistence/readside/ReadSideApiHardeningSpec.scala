package net.imadz.monarch.persistence.readside

import akka.actor.testkit.typed.scaladsl.ActorTestKit
import akka.actor.typed.scaladsl.Behaviors
import akka.projection.ProjectionBehavior
import com.typesafe.config.ConfigFactory
import com.zaxxer.hikari.{HikariConfig, HikariDataSource}
import net.imadz.monarch.domain._
import net.imadz.monarch.persistence.controlplane.ControlPlaneEvent
import net.imadz.monarch.persistence.equipment.{EquipmentHostEvent, EquipmentManagerEvent}
import net.imadz.monarch.persistence.lot.LotEvent
import net.imadz.monarch.persistence.readside.ReadSideApiJsonCodecs._
import net.imadz.monarch.persistence.workorder.WorkOrderEvent
import org.scalatest.funsuite.AnyFunSuite

import java.net.URI
import java.net.http.{HttpClient, HttpRequest, HttpResponse}
import java.nio.file.Files
import java.time.Duration
import java.util.UUID
import java.util.concurrent.{CountDownLatch, TimeUnit}
import java.util.concurrent.atomic.AtomicInteger
import scala.concurrent.duration._
import scala.util.Using

/** Targeted hardening & mutation-killer suite for W2b2-02 (`ReadSideApiProtocol`, `ReadSideApiStateMachine`,
  * `ReadSideApiJsonCodecs`, `ReadSideQueryHandler`, `ReadSideSseHub`, `ReadSideServer`, `ReadSideHttpRoutes`,
  * `MonarchReadSideBootstrap`). Enforces exact full-value assertions (zero weak assertions) and keeps every spec
  * strictly under `1,500` LOC (`R-27`).
  */
final class ReadSideApiHardeningSpec extends AnyFunSuite {

  private val BaseTs: Long = 1700000300000L
  private val ReadToken: String = "hardening-read-token-01"
  private val ControlToken: String = "hardening-ctrl-token-01"
  private val TestPlaySecret: String = "monarch-hardening-play-secret-0123456789-abcdef"

  private val authenticator: ReadSideAuthenticator = ReadSideAuthenticator.bearer {
    case `ReadToken` => Some(AuthenticatedMonitorCaller("h-viewer", ReadSideTokenRole.MonitorReadOnly))
    case `ControlToken` => Some(AuthenticatedMonitorCaller("h-ctrl", ReadSideTokenRole.ControlPlaneOnly))
    case _ => None
  }

  private val httpClient: HttpClient = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build()

  private def makeConfig(
      port: Int = 0,
      maxBodyBytes: Int = 64,
      maxSseClients: Int = 2,
      maxPageLimit: Int = 20,
      ssePatchBufferSize: Int = 2,
      sseClientQueueCapacity: Int = 2,
      heartbeat: FiniteDuration = 5.seconds
  ): ReadSideApiConfig =
    ReadSideApiConfig
      .create(
        host = "127.0.0.1",
        port = port,
        maxWorkers = 4,
        maxBodyBytes = maxBodyBytes,
        maxSseClients = maxSseClients,
        defaultPageLimit = 5,
        maxPageLimit = maxPageLimit,
        ssePatchBufferSize = ssePatchBufferSize,
        sseClientQueueCapacity = sseClientQueueCapacity,
        sseHeartbeatInterval = heartbeat,
        lagDegradedThresholdMillis = 5000L,
        playSecretKey = TestPlaySecret
      )
      .fold(e => fail(s"$e"), identity)

  private def send(
      port: Int,
      method: String,
      path: String,
      tokenOpt: Option[String] = Some(ReadToken)
  ): HttpResponse[String] = {
    val b = HttpRequest
      .newBuilder(URI.create(s"http://127.0.0.1:$port$path"))
      .timeout(Duration.ofSeconds(10))
      .method(method, HttpRequest.BodyPublishers.noBody())
    tokenOpt.foreach(t => b.header("Authorization", s"Bearer $t"))
    httpClient.send(b.build(), HttpResponse.BodyHandlers.ofString())
  }

  private def openSeededH2(): (HikariDataSource, JdbcReadSideStore, ReadSideProjectionState) = {
    val tmpDir = Files.createTempDirectory("monarch-rs-harden-")
    val jdbcUrl =
      s"jdbc:h2:file:${tmpDir.resolve("harden_db").toAbsolutePath.toString};MODE=PostgreSQL;DATABASE_TO_LOWER=TRUE;DEFAULT_NULL_ORDERING=HIGH;DB_CLOSE_DELAY=-1"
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
    val woId = WorkOrderId("wo-h-1")
    val lotId = OriginalLotId("lot-h-1")
    val areaId = AreaId("area-h-1")
    val eqId = EquipmentId("eq-h-1")
    val wo = WorkOrderView(
      woId,
      "act-h-1",
      "fp-h-1",
      None,
      ReadSideConstants.PhaseActive,
      None,
      10L,
      10L,
      0L,
      10L,
      0L,
      5L,
      0L,
      0L,
      5L,
      0L,
      1000L,
      1000L,
      0L,
      1000L,
      0L,
      500L,
      0L,
      0L,
      500L,
      0L,
      20L,
      Some(2048L),
      512L,
      "k-1",
      1L,
      ReadSideConstants.FeederBlockedNone,
      BaseTs,
      5L
    )
    val lot = LotView(
      workOrderId = woId,
      originalLotId = lotId,
      lotId = LotId(lotId.value),
      lotPhase = ReadSideConstants.PhaseActive,
      totalItems = 10L,
      totalAmountMinor = 1000L,
      completedItems = 5L,
      failedItems = 0L,
      uncertainItems = 0L,
      inFlightItems = 5L,
      pendingBreakpointItems = 0L,
      completedAmountMinor = 500L,
      failedAmountMinor = 0L,
      uncertainAmountMinor = 0L,
      inFlightAmountMinor = 500L,
      pendingBreakpointAmountMinor = 0L,
      awaitingToken = false,
      activeHolds = Vector.empty,
      activeNodes = Set.empty,
      activeProcessBatches = Vector.empty,
      pendingBreakpoints = Vector.empty,
      historySummary = Map.empty,
      updatedAtMillis = BaseTs,
      lastGlobalSeq = 5L
    )
    val unit = EquipmentUnitRow(
      equipmentId = eqId,
      areaId = areaId,
      executionState = ReadSideConstants.ExecRunning,
      occupancyPhase = ReadSideConstants.OccOccupied,
      activeAreaBatchId = Some(EquipmentAreaBatchId("eab-h-1")),
      taskRunEpoch = 1L,
      transitionEpoch = 1L,
      externalTicketRef = None,
      heartbeatLost = false,
      heartbeatLostReason = None,
      verificationRequired = false,
      verificationReason = None,
      keepAliveAlert = false,
      pendingOutboxCount = 0,
      lastProvenanceAnchor = None
    )
    val area = EquipmentAreaView(
      areaId = areaId,
      maxItems = 100L,
      maxBytes = 10000L,
      maxBatchItems = 50L,
      maxConcurrentBatches = 4,
      allocatedItems = 10L,
      queuedItems = 0L,
      inFlightItems = 10L,
      usedBytes = 512L,
      queuedBatches = Vector.empty,
      units = Vector(unit),
      updatedAtMillis = BaseTs,
      lastGlobalSeq = 5L
    )
    val cp = ControlPlaneView.Empty.copy(systemGeneration = 2L, updatedAtMillis = BaseTs, lastGlobalSeq = 5L)
    val tl = TimelineView(
      5L,
      BaseTs,
      woId.value,
      TimelineLane.Physical,
      "EquipmentHost",
      eqId.value,
      P0EventRegistry.HostStarted,
      "started",
      Some(woId.value),
      Some(lotId.value),
      Some(lotId.value),
      Some(eqId.value),
      Some(areaId.value),
      Some("eab-h-1"),
      None,
      None
    )
    val state = ReadSideProjectionState(
      lifecycle = ProjectionLifecycle.Running,
      journalCursor = JournalCursorStatus.CaughtUp,
      lastGlobalSeq = 5L,
      workOrders = Map(woId -> wo),
      lots = Map(lotId -> lot),
      areas = Map(areaId -> area),
      controlPlane = cp,
      timeline = Vector(tl)
    )
    assert(store.saveState(state) == Right(()))
    (ds, store, state)
  }

  test("Protocol parsers, SseViewRow tableNames, codec error paths, authenticator, FDC sampler & status mapper") {
    // ApiRouteKind.parse all 10 valid + unknown
    val routePairs = Vector(
      "Health" -> ApiRouteKind.Health,
      "Snapshot" -> ApiRouteKind.Snapshot,
      "WorkOrderById" -> ApiRouteKind.WorkOrderById,
      "LotById" -> ApiRouteKind.LotById,
      "LotBranches" -> ApiRouteKind.LotBranches,
      "AreaById" -> ApiRouteKind.AreaById,
      "ControlPlane" -> ApiRouteKind.ControlPlane,
      "Timeline" -> ApiRouteKind.Timeline,
      "Violations" -> ApiRouteKind.Violations,
      "Unknown" -> ApiRouteKind.Unknown
    )
    routePairs.foreach { case (k, v) =>
      assert(ApiRouteKind.parse(k) == Some(v))
      assert(v.name == k)
    }
    assert(ApiRouteKind.parse("NonExistent") == None)

    // ApiSseOp.parse all 3 + unknown
    assert(ApiSseOp.parse("Connect") == Some(ApiSseOp.Connect))
    assert(ApiSseOp.parse("DeliverPatch") == Some(ApiSseOp.DeliverPatch))
    assert(ApiSseOp.parse("Disconnect") == Some(ApiSseOp.Disconnect))
    assert(ApiSseOp.parse("Bogus") == None)

    // ProjectionHealthState.parse all 3 + unknown
    assert(ProjectionHealthState.parse(ReadSideApiConstants.HealthHealthy) == Some(ProjectionHealthState.Healthy))
    assert(ProjectionHealthState.parse(ReadSideApiConstants.HealthLagging) == Some(ProjectionHealthState.Lagging))
    assert(ProjectionHealthState.parse(ReadSideApiConstants.HealthHalted) == Some(ProjectionHealthState.Halted))
    assert(ProjectionHealthState.parse("Bogus") == None)

    // SseClientPhase.parse all 4 + unknown
    assert(SseClientPhase.parse(ReadSideApiConstants.SseDisconnected) == Some(SseClientPhase.Disconnected))
    assert(SseClientPhase.parse(ReadSideApiConstants.SseStreaming) == Some(SseClientPhase.Streaming))
    assert(SseClientPhase.parse(ReadSideApiConstants.SseSnapshotRequired) == Some(SseClientPhase.SnapshotRequired))
    assert(SseClientPhase.parse(ReadSideApiConstants.SseSlowFallback) == Some(SseClientPhase.SlowFallback))
    assert(SseClientPhase.parse("Bogus") == None)

    // ReadSideTokenRole.parse all 2 + unknown
    assert(ReadSideTokenRole.parse(ReadSideApiConstants.RoleMonitorReadOnly) == Some(ReadSideTokenRole.MonitorReadOnly))
    assert(
      ReadSideTokenRole.parse(ReadSideApiConstants.RoleControlPlaneOnly) == Some(ReadSideTokenRole.ControlPlaneOnly)
    )
    assert(ReadSideTokenRole.parse("Admin") == None)

    // All 9 SseViewRow.tableName values
    val (ds, store, seeded) = openSeededH2()
    try {
      val wo = seeded.workOrders(WorkOrderId("wo-h-1"))
      val lot = seeded.lots(OriginalLotId("lot-h-1"))
      val area = seeded.areas(AreaId("area-h-1"))
      val tl = seeded.timeline.head
      val vio = InvariantViolationView("v1", "I-1", "FATAL_HALT", 5L, "WorkOrder", "wo-h-1", "f", "{}", BaseTs, true)
      val edge = SplitMergeEdge(
        "e1",
        wo.workOrderId,
        lot.originalLotId,
        SplitMergeEdgeKind.Split,
        Vector("a"),
        Vector("b"),
        None,
        None,
        None,
        1L,
        10L,
        true,
        BaseTs,
        5L
      )
      val br = BranchView(
        wo.workOrderId,
        lot.originalLotId,
        BranchId("b1"),
        ExecutionTokenId("et1"),
        None,
        None,
        NodeId("n1"),
        ReadSideConstants.BranchStatusActive,
        1L,
        10L,
        true,
        BaseTs
      )
      assert(SseViewRow.WorkOrderRow(wo).tableName == ReadSideApiConstants.TableWorkOrder)
      assert(SseViewRow.LotRow(lot).tableName == ReadSideApiConstants.TableLot)
      assert(SseViewRow.ControlPlaneRow(seeded.controlPlane).tableName == ReadSideApiConstants.TableControlPlane)
      assert(SseViewRow.EquipmentAreaRow(area).tableName == ReadSideApiConstants.TableEquipmentArea)
      assert(SseViewRow.TimelineRow(tl).tableName == ReadSideApiConstants.TableTimeline)
      assert(SseViewRow.ViolationRow(vio).tableName == ReadSideApiConstants.TableViolation)
      assert(SseViewRow.SplitMergeEdgeRow(edge).tableName == ReadSideApiConstants.TableSplitMergeEdge)
      assert(SseViewRow.BranchRow(br).tableName == ReadSideApiConstants.TableBranch)
      assert(SseViewRow.DeletedRow("CustomTable").tableName == "CustomTable")

      // ReadSideApiJsonCodecs.decode error paths (malformed JSON + schema mismatch)
      val badJsonErr = CoreRejectCodes.harmless(ReadSideRejectCodes.InvalidPayloadJson)
      assert(decode[MonitorHealthResponse]("{not-valid-json") == Left(badJsonErr))
      assert(decode[MonitorHealthResponse]("{}") == Left(badJsonErr))

      // ReadSideAuthenticator edge paths
      val unauth = CoreRejectCodes.harmless(ReadSideApiRejectCodes.HttpUnauthorized401)
      assert(authenticator.authenticate(None) == Left(unauth))
      assert(authenticator.authenticate(Some("Basic abc")) == Left(unauth))
      assert(authenticator.authenticate(Some("Bearer   ")) == Left(unauth))
      assert(authenticator.authenticate(Some("Bearer unknown")) == Left(unauth))
      assert(
        authenticator.authenticate(Some(s"bearer $ReadToken")) ==
          Right(AuthenticatedMonitorCaller("h-viewer", ReadSideTokenRole.MonitorReadOnly))
      )

      // HeartbeatOnlyFdcSampler high-freq 501 vs heartbeat OK
      val unit = area.units.head
      assert(
        HeartbeatOnlyFdcSampler.sample(unit.equipmentId, unit, Some("5m"), highFreqRequested = true, BaseTs) ==
          Left(CoreRejectCodes.harmless(ReadSideApiRejectCodes.FdcHighFreqDeferredP2501))
      )
      val hbResp = HeartbeatOnlyFdcSampler
        .sample(unit.equipmentId, unit, Some("5m"), highFreqRequested = false, BaseTs)
        .fold(e => fail(s"$e"), identity)
      assert(hbResp.samplingChannel == ReadSideApiConstants.SamplingChannelHeartbeatOnly)
      assert(!hbResp.highFreqFdcAvailable)
      assert(hbResp.window == Some("5m"))
      assert(hbResp.observedAtMillis == BaseTs)

      // ReadSideQueryHandler.statusForRejectCode across all status buckets including 500 fallback
      assert(ReadSideQueryHandler.statusForRejectCode(ReadSideApiRejectCodes.HttpBadRequest400) == 400)
      assert(ReadSideQueryHandler.statusForRejectCode(ReadSideApiRejectCodes.HttpUnauthorized401) == 401)
      assert(ReadSideQueryHandler.statusForRejectCode(ReadSideApiRejectCodes.HttpForbiddenTokenIsolation403) == 403)
      assert(ReadSideQueryHandler.statusForRejectCode(ReadSideApiRejectCodes.HttpNotFound404) == 404)
      assert(ReadSideQueryHandler.statusForRejectCode(ReadSideApiRejectCodes.HttpMethodNotAllowed405) == 405)
      assert(ReadSideQueryHandler.statusForRejectCode(ReadSideApiRejectCodes.HttpPayloadTooLarge413) == 413)
      assert(ReadSideQueryHandler.statusForRejectCode(ReadSideApiRejectCodes.FdcHighFreqDeferredP2501) == 501)
      assert(ReadSideQueryHandler.statusForRejectCode(ReadSideApiRejectCodes.ApiServerStopped) == 503)
      assert(ReadSideQueryHandler.statusForRejectCode("UNMAPPED_INTERNAL_ERR") == 500)
    } finally {
      store.close()
      ds.close()
    }
  }

  test(
    "ReadSideSseHub watermark, unbuffered seq, disconnect/disconnectAll, parseLastSeenSeq, heartbeat & channel edges"
  ) {
    val (ds, store, seeded) = openSeededH2()
    try {
      val cfg = makeConfig(ssePatchBufferSize = 2, sseClientQueueCapacity = 1)
      val hub = new ReadSideSseHub(cfg, initialLastServedSeq = 0L, clockMillis = () => BaseTs + 77L)
      val wo = seeded.workOrders(WorkOrderId("wo-h-1"))

      // syncWatermark: <=0 no-op, empty ring bumps both floor & last, lower no-op
      hub.syncWatermark(0L)
      assert(hub.seqWindow == SseSeqWindow(0L, 0L))
      hub.syncWatermark(3L)
      assert(hub.seqWindow == SseSeqWindow(3L, 3L))
      hub.syncWatermark(2L)
      assert(hub.seqWindow == SseSeqWindow(3L, 3L))

      // recordUnbufferedSeq on empty ring bumps both; after publish (non-empty ring), syncWatermark & recordUnbufferedSeq preserve floor
      hub.recordUnbufferedSeq(0L)
      assert(hub.seqWindow == SseSeqWindow(3L, 3L))
      hub.recordUnbufferedSeq(4L)
      assert(hub.seqWindow == SseSeqWindow(4L, 4L))
      hub.recordUnbufferedSeq(3L)
      assert(hub.seqWindow == SseSeqWindow(4L, 4L))

      hub.publish(
        SsePatchEnvelope(
          5L,
          ReadSideApiConstants.TableWorkOrder,
          wo.workOrderId.value,
          ReadSideApiConstants.SseOpUpsert,
          SseViewRow.WorkOrderRow(wo)
        )
      )
      assert(hub.seqWindow == SseSeqWindow(4L, 5L))
      hub.syncWatermark(6L)
      assert(hub.seqWindow == SseSeqWindow(4L, 6L))
      hub.recordUnbufferedSeq(7L)
      assert(hub.seqWindow == SseSeqWindow(7L, 7L))

      // parseLastSeenSeq all branches
      assert(hub.parseLastSeenSeq(None, None) == Right(None))
      assert(hub.parseLastSeenSeq(Some("  "), Some("  ")) == Right(None))
      assert(hub.parseLastSeenSeq(Some("5"), Some("9")) == Right(Some(5L)))
      assert(hub.parseLastSeenSeq(None, Some("7")) == Right(Some(7L)))
      assert(
        hub.parseLastSeenSeq(Some("not-a-num"), None) ==
          Left(CoreRejectCodes.harmless(ReadSideApiRejectCodes.SseInvalidLastSeenSeq400))
      )

      // toHeartbeatEvent exact payload
      val hbEv = hub.toHeartbeatEvent()
      assert(hbEv.id == None)
      assert(hbEv.name == Some(ReadSideApiConstants.SseEventHeartbeat))
      assert(decode[SseHeartbeatPayload](hbEv.data) == Right(SseHeartbeatPayload(7L, BaseTs + 77L)))

      // openStream when server is Stopped -> Left(API_SERVER_STOPPED)
      val stoppedState = ReadSideApiState.Stopped(
        projectionHealth = ProjectionHealthState.Healthy,
        bounds = cfg.toBounds,
        seqWindow = SseSeqWindow(0L, 0L)
      )
      assert(
        hub.openStream(stoppedState, Some(7L), Some("c-stopped")) ==
          Left(CoreRejectCodes.harmless(ReadSideApiRejectCodes.ApiServerStopped))
      )

      // Running state: openStream with None attaches at lastServedSeq; disconnect & disconnectAll remove cleanly
      val runningState = ReadSideApiState.Running(
        bounds = cfg.toBounds,
        projectionHealth = ProjectionHealthState.Healthy,
        sseSession = SseSessionRegion.Disconnected(0L),
        seqWindow = hub.seqWindow
      )
      val subA = hub.openStream(runningState, None, Some("c-a")).fold(e => fail(s"$e"), identity)
      assert(subA.phase == SseClientPhase.Streaming)
      assert(hub.activeClientCount == 1L)
      // Re-registering existing client in SnapshotRequired -> transitions cleanly
      val subGap = hub.openStream(runningState, Some(1L), Some("c-gap")).fold(e => fail(s"$e"), identity)
      assert(subGap.phase == SseClientPhase.SnapshotRequired)
      assert(hub.activeClientCount == 2L)
      val subGapResume = hub.openStream(runningState, Some(7L), Some("c-gap")).fold(e => fail(s"$e"), identity)
      assert(subGapResume.phase == SseClientPhase.Streaming)

      hub.disconnect("c-nonexistent")
      assert(hub.activeClientCount == 2L)
      hub.disconnect("c-a")
      assert(hub.activeClientCount == 1L)
      assert(hub.subscriberPhase("c-a") == None)
      hub.disconnectAll()
      assert(hub.activeClientCount == 0L)

      // SseSubscriberChannel direct pollNext / enqueueLive / close edge transitions
      val ev1 = play.api.libs.EventSource.Event("d1", Some("1"), Some("patch"))
      val ev2 = play.api.libs.EventSource.Event("d2", Some("2"), Some("patch"))
      val term = play.api.libs.EventSource.Event("t", None, Some("snapshot-required"))
      val ch = new SseSubscriberChannel(1, SseChannelBuffer(Vector.empty, Vector.empty, None, closed = false))
      val sigCount = new AtomicInteger(0)
      ch.attachSignal(() => { val _ = sigCount.incrementAndGet() })
      assert(ch.pollNext() == SsePollResult.Empty)
      assert(ch.enqueueLive(ev1, term) == SseEnqueueOutcome.Enqueued)
      assert(sigCount.get() == 1)
      assert(ch.enqueueLive(ev2, term) == SseEnqueueOutcome.Overflowed)
      assert(ch.enqueueLive(ev2, term) == SseEnqueueOutcome.Closed)
      assert(ch.pollNext() == SsePollResult.Emit(term))
      assert(ch.pollNext() == SsePollResult.Complete)
    } finally {
      store.close()
      ds.close()
    }
  }

  test(
    "ReadSideServer idempotent start/stop, syncProjectionHealth & HTTP entity 404/400/501/snapshot filter/aggregateId timeline"
  ) {
    val (ds, store, seeded) = openSeededH2()
    val cfg = makeConfig()
    val hub = new ReadSideSseHub(cfg, initialLastServedSeq = 5L, clockMillis = () => BaseTs)
    val server = ReadSideServer.create(cfg, store, authenticator, hub, clockMillis = () => BaseTs)
    try {
      // Stopped state checks
      assert(server.boundPort == None)
      assert(server.boundAddress == None)
      assert(
        server.syncProjectionHealth(ProjectionHealthState.Lagging) ==
          Left(CoreRejectCodes.harmless(ReadSideApiRejectCodes.ApiServerStopped))
      )
      val expectedStopped =
        ReadSideApiState.Stopped(ProjectionHealthState.Healthy, cfg.toBounds, SseSeqWindow(5L, 5L))
      assert(server.stop() == Right(expectedStopped))

      // Start & idempotent double start
      assert(server.start() == Right(server))
      assert(server.start() == Right(server))
      assert(server.boundAddress.nonEmpty)
      val port = server.boundPort.getOrElse(fail("Expected bound port"))

      // syncProjectionHealth transitions on running server
      assert(
        server.syncProjectionHealth(ProjectionHealthState.Lagging).map(_.projectionHealth) ==
          Right(ProjectionHealthState.Lagging)
      )
      assert(
        server.syncProjectionHealth(ProjectionHealthState.Halted).map(_.projectionHealth) ==
          Right(ProjectionHealthState.Halted)
      )
      assert(
        server.syncProjectionHealth(ProjectionHealthState.Healthy).map(_.projectionHealth) ==
          Right(ProjectionHealthState.Healthy)
      )

      // Snapshot with workOrderId filter & timeline with aggregateId-only filter
      val snapWo = send(port, "GET", "/monitor/snapshot?workOrderId=wo-h-1&limit=5&offset=0")
      assert(snapWo.statusCode() == 200)
      val snapDto = decode[MonitorSnapshotResponse](snapWo.body()).fold(e => fail(s"$e"), identity)
      assert(snapDto.lots.map(_.originalLotId) == Vector(OriginalLotId("lot-h-1")))

      val tlAgg = send(port, "GET", "/monitor/timeline?aggregateId=eq-h-1&fromSeq=0&limit=5")
      assert(tlAgg.statusCode() == 200)
      val tlDto = decode[TimelineQueryResponse](tlAgg.body()).fold(e => fail(s"$e"), identity)
      assert(tlDto.entries.map(_.globalSeq) == Vector(5L))

      // Entity 404 & identity mismatch 400 & FDC 501 & bad SSE lastSeenSeq & unknown route 404
      assert(send(port, "GET", "/monitor/work-orders/wo-h-1?workOrderId=other").statusCode() == 400)
      assert(send(port, "GET", "/monitor/lots/missing-lot").statusCode() == 404)
      assert(send(port, "GET", "/monitor/lots/lot-h-1?originalLotId=other").statusCode() == 400)
      assert(send(port, "GET", "/monitor/lots/missing-lot/branches").statusCode() == 404)
      assert(send(port, "GET", "/monitor/lots/lot-h-1/branches?originalLotId=other").statusCode() == 400)
      assert(send(port, "GET", "/monitor/lots/lot-h-1/branches?limit=0").statusCode() == 400)
      assert(send(port, "GET", "/monitor/areas/missing-area").statusCode() == 404)
      assert(send(port, "GET", "/monitor/areas/area-h-1?areaId=other").statusCode() == 400)
      assert(send(port, "GET", "/monitor/equipment/missing-eq/progress").statusCode() == 404)
      assert(send(port, "GET", "/monitor/equipment/eq-h-1/progress?equipmentId=other").statusCode() == 400)
      assert(send(port, "GET", "/monitor/equipment/eq-h-1/progress?mode=high-freq").statusCode() == 501)
      assert(send(port, "GET", "/monitor/stream?lastSeenSeq=bad").statusCode() == 400)
      assert(send(port, "GET", "/monitor/not-a-real-route").statusCode() == 404)

      // Stop & idempotent double stop
      assert(server.stop() == Right(expectedStopped))
      assert(server.stop() == Right(expectedStopped))
      assert(server.boundPort == None)
      assert(server.boundAddress == None)
    } finally {
      val _ = server.stop()
      store.close()
      ds.close()
    }
  }

  test(
    "MonarchReadSideBootstrap startFromDataSources, resolveRowPatch (all 5 kinds), deriveHealthState & supervisor states"
  ) {
    val (ds, store, seeded) = openSeededH2()
    val tmpDir = Files.createTempDirectory("monarch-rs-boot-harden-")
    val jdbcUrl =
      s"jdbc:h2:file:${tmpDir.resolve("boot_h_db").toAbsolutePath.toString};MODE=PostgreSQL;DATABASE_TO_LOWER=TRUE;DEFAULT_NULL_ORDERING=HIGH;DB_CLOSE_DELAY=-1"
    val h2Conf = ConfigFactory
      .parseString(
        s"""
           |akka.persistence.journal.plugin = "jdbc-journal"
           |akka.persistence.snapshot-store.plugin = "jdbc-snapshot-store"
           |jdbc-journal.use-shared-db = "slick"
           |jdbc-journal.tables.event_journal.schemaName = ""
           |jdbc-journal.tables.event_tag.schemaName = ""
           |jdbc-snapshot-store.use-shared-db = "slick"
           |jdbc-snapshot-store.tables.snapshot.schemaName = ""
           |jdbc-read-journal.use-shared-db = "slick"
           |jdbc-read-journal.refresh-interval = 50ms
           |jdbc-read-journal.tables.event_journal.schemaName = ""
           |jdbc-read-journal.tables.event_tag.schemaName = ""
           |akka-persistence-jdbc.shared-databases.slick {
           |  profile = "slick.jdbc.H2Profile$$"
           |  db { url = "$jdbcUrl", user = "sa", password = "", driver = "org.h2.Driver", numThreads = 2, maxConnections = 2, minConnections = 1, connectionPool = "HikariCP" }
           |}
           |akka.projection.jdbc {
           |  dialect = "h2-dialect"
           |  blocking-jdbc-dispatcher.thread-pool-executor.fixed-pool-size = 2
           |  offset-store { schema = "", table = "akka_projection_offset_store", management-table = "akka_projection_management", use-lowercase-schema = true }
           |}
           |""".stripMargin
      )
      .withFallback(ConfigFactory.load())
    val testKit = ActorTestKit(s"rs-boot-harden-${UUID.randomUUID().toString}", h2Conf)
    try {
      // 1. deriveHealthState across all lifecycle x cursor combinations
      assert(MonarchReadSideBootstrap.deriveHealthState(seeded) == ProjectionHealthState.Healthy)
      assert(
        MonarchReadSideBootstrap.deriveHealthState(seeded.copy(journalCursor = JournalCursorStatus.Lagging)) ==
          ProjectionHealthState.Lagging
      )
      assert(
        MonarchReadSideBootstrap.deriveHealthState(
          seeded.copy(lifecycle = ProjectionLifecycle.Halted(HaltCause.SequenceGap))
        ) == ProjectionHealthState.Halted
      )

      // 2. extractAreaId & resolveRowPatch across all 5 AggregateKinds + missing entity fallback -> recordUnbufferedSeq
      val woEnv = ProjectionEnvelope(
        6L,
        "wo|wo-h-1",
        1L,
        "wo-h-1",
        AggregateKind.WorkOrder,
        "wo-h-1",
        1,
        BaseTs,
        None,
        None,
        JournalEventPayload.WorkOrder(
          WorkOrderId("wo-h-1"),
          WorkOrderEvent.WorkOrderPhaseChanged(WorkOrderPhase.Active("stage-alpha"), BaseTs)
        )
      )
      val lotEnv = ProjectionEnvelope(
        7L,
        "lot|lot-h-1",
        1L,
        "wo-h-1",
        AggregateKind.Lot,
        "lot-h-1",
        1,
        BaseTs,
        None,
        None,
        JournalEventPayload.Lot(
          WorkOrderId("wo-h-1"),
          OriginalLotId("lot-h-1"),
          LotEvent.LotTokenAwaitingMarked(BaseTs)
        )
      )
      val areaEnv = ProjectionEnvelope(
        8L,
        "area|area-h-1",
        1L,
        "wo-h-1",
        AggregateKind.EquipmentManager,
        "area-h-1",
        1,
        BaseTs,
        None,
        None,
        JournalEventPayload.Area(
          AreaId("area-h-1"),
          EquipmentManagerEvent.AreaCapacityReleased(
            EquipmentAreaBatchId("eab-1"),
            10L,
            100L,
            reconciledUnstarted = false,
            BaseTs
          )
        )
      )
      val hostEnv = ProjectionEnvelope(
        9L,
        "host|eq-h-1",
        1L,
        "wo-h-1",
        AggregateKind.EquipmentHost,
        "eq-h-1",
        1,
        BaseTs,
        None,
        None,
        JournalEventPayload.Host(
          AreaId("area-h-1"),
          EquipmentId("eq-h-1"),
          EquipmentHostEvent.PassivationRecorded(
            EquipmentId("eq-h-1"),
            AreaId("area-h-1"),
            RejectDisposition.Harmless,
            "ok",
            keptAlive = false,
            BaseTs
          )
        )
      )
      val cpEnv = ProjectionEnvelope(
        10L,
        "cp|control-plane",
        1L,
        "cp",
        AggregateKind.ControlPlane,
        "control-plane",
        1,
        BaseTs,
        None,
        None,
        JournalEventPayload.ControlPlane(
          ControlPlaneEvent.ExcludedAreaRejoined(AreaId("area-h-1"), 1L, 1L, BaseTs)
        )
      )
      val missingWoEnv = woEnv.copy(globalSeq = 11L, aggregateId = "wo-missing")

      assert(MonarchReadSideBootstrap.extractAreaId(hostEnv) == AreaId("area-h-1"))
      assert(MonarchReadSideBootstrap.extractAreaId(areaEnv) == AreaId("area-h-1"))
      assert(MonarchReadSideBootstrap.extractAreaId(woEnv) == AreaId("wo-h-1"))

      assert(
        MonarchReadSideBootstrap.resolveRowPatch(store, woEnv).map(_.table) == Some(ReadSideApiConstants.TableWorkOrder)
      )
      assert(
        MonarchReadSideBootstrap.resolveRowPatch(store, lotEnv).map(_.table) == Some(ReadSideApiConstants.TableLot)
      )
      assert(
        MonarchReadSideBootstrap.resolveRowPatch(store, areaEnv).map(_.table) == Some(
          ReadSideApiConstants.TableEquipmentArea
        )
      )
      assert(
        MonarchReadSideBootstrap.resolveRowPatch(store, hostEnv).map(_.table) == Some(
          ReadSideApiConstants.TableEquipmentArea
        )
      )
      assert(
        MonarchReadSideBootstrap.resolveRowPatch(store, cpEnv).map(_.table) == Some(
          ReadSideApiConstants.TableControlPlane
        )
      )
      assert(MonarchReadSideBootstrap.resolveRowPatch(store, missingWoEnv) == None)

      val cfg = makeConfig()
      val hub = new ReadSideSseHub(cfg, initialLastServedSeq = 5L, clockMillis = () => BaseTs)
      val srv = ReadSideServer.create(cfg, store, authenticator, hub, clockMillis = () => BaseTs)
      assert(srv.start() == Right(srv))
      try {
        MonarchReadSideBootstrap.publishCommittedPatch(store, hub, srv, woEnv)
        assert(hub.seqWindow == SseSeqWindow(5L, 6L))
        MonarchReadSideBootstrap.publishCommittedPatch(store, hub, srv, missingWoEnv)
        assert(hub.seqWindow == SseSeqWindow(11L, 11L))

        // Final Review Findings 2 & 3 regression:
        // 1) During Rebuilding(Some(InvariantViolation), ...), /monitor/health MUST report invariantStatus=FAIL_HALTED
        //    (sticky fault preserved even though violations table was cleared by beginRebuild).
        // 2) Connected Streaming SSE subscriber receives ZERO live patches and receives terminal snapshot-required!
        val subDuringRebuild = hub
          .openStream(
            ReadSideApiState.Running(
              bounds = cfg.toBounds,
              projectionHealth = ProjectionHealthState.Healthy,
              sseSession = SseSessionRegion.Disconnected(0L),
              seqWindow = hub.seqWindow
            ),
            lastSeenSeqOpt = Some(11L),
            clientIdOpt = Some("c-rebuild-live")
          )
          .fold(e => fail(s"$e"), identity)
        assert(subDuringRebuild.phase == SseClientPhase.Streaming)
        implicit val mat: akka.stream.Materializer = akka.stream.SystemMaterializer(testKit.system).materializer
        val eventsFut = subDuringRebuild.source.runWith(akka.stream.scaladsl.Sink.seq)

        val haltedSeed = seeded.copy(lifecycle = ProjectionLifecycle.Halted(HaltCause.InvariantViolation))
        assert(store.saveState(haltedSeed) == Right(()))
        assert(
          store.beginRebuild("op-reb-health", "fault-recovery").map(_.lifecycle) ==
            Right(ProjectionLifecycle.Rebuilding(Some(HaltCause.InvariantViolation), "op-reb-health", "fault-recovery"))
        )
        val port = srv.boundPort.getOrElse(fail("Expected port"))
        val healthReb =
          decode[MonitorHealthResponse](send(port, "GET", "/monitor/health").body()).fold(e => fail(s"$e"), identity)
        assert(healthReb.projectionPhase == ProjectionLifecycle.RebuildingPhaseName)
        assert(healthReb.dataSourceMode == ReadSideApiConstants.DataSourceModeReplay)
        assert(healthReb.invariantStatus == ReadSideApiConstants.InvariantStatusFailHalted)

        // Publish committed event during Rebuilding -> suppressed patch -> terminal snapshot-required on Streaming client
        MonarchReadSideBootstrap.publishCommittedPatch(store, hub, srv, woEnv.copy(globalSeq = 12L))
        assert(hub.seqWindow == SseSeqWindow(12L, 12L))
        val emittedEvents = scala.concurrent.Await.result(eventsFut, 5.seconds)
        assert(emittedEvents.map(_.name) == Seq(Some(ReadSideApiConstants.SseEventSnapshotRequired)))
        val gapPayload = decode[SseSnapshotRequiredPayload](emittedEvents.head.data).fold(e => fail(s"$e"), identity)
        assert(gapPayload.reason == ReadSideApiConstants.SseReasonGap)
        assert(gapPayload.snapshotPath == ReadSideApiConstants.SnapshotPath)

        // Once completeRebuild(true) succeeds, /monitor/health returns Running / Live / PASS
        assert(store.completeRebuild(replayVerified = true).map(_.lifecycle) == Right(ProjectionLifecycle.Running))
        val healthLive =
          decode[MonitorHealthResponse](send(port, "GET", "/monitor/health").body()).fold(e => fail(s"$e"), identity)
        assert(healthLive.projectionPhase == ProjectionLifecycle.RunningPhaseName)
        assert(healthLive.dataSourceMode == ReadSideApiConstants.DataSourceModeLive)
        assert(healthLive.invariantStatus == ReadSideApiConstants.InvariantStatusPass)
      } finally {
        val _ = srv.stop()
      }

      // 3. Supervisor behaviors: idleAfterHaltSupervisor (Shutdown + PostStop), haltingSupervisor & stoppingSupervisor
      val idleLatch1 = new CountDownLatch(1)
      val idleRef1 = testKit.spawn(MonarchReadSideBootstrap.idleAfterHaltSupervisor(() => idleLatch1.countDown()))
      idleRef1 ! ReadSideSupervisorCommand.PublishCommitted(woEnv)
      idleRef1 ! ReadSideSupervisorCommand.ProjectionHalted
      idleRef1 ! ReadSideSupervisorCommand.Shutdown
      assert(idleLatch1.await(5L, TimeUnit.SECONDS))

      val idleLatch2 = new CountDownLatch(1)
      val idleRef2 = testKit.spawn(MonarchReadSideBootstrap.idleAfterHaltSupervisor(() => idleLatch2.countDown()))
      testKit.stop(idleRef2)
      assert(idleLatch2.await(5L, TimeUnit.SECONDS))

      val haltLatch = new CountDownLatch(1)
      val haltRef = testKit.spawn(Behaviors.setup[ReadSideSupervisorCommand] { ctx =>
        val dummyChild =
          ctx.spawn(Behaviors.receiveMessage[ProjectionBehavior.Command] { _ => Behaviors.stopped }, "h-child")
        ctx.watch(dummyChild)
        dummyChild ! ProjectionBehavior.Stop
        MonarchReadSideBootstrap.haltingSupervisor(() => haltLatch.countDown(), shutdownRequested = false)
      })
      haltRef ! ReadSideSupervisorCommand.PublishCommitted(woEnv)
      haltRef ! ReadSideSupervisorCommand.Shutdown
      assert(haltLatch.await(5L, TimeUnit.SECONDS))

      val stopLatch = new CountDownLatch(1)
      val stopRef = testKit.spawn(Behaviors.setup[ReadSideSupervisorCommand] { ctx =>
        val dummyChild =
          ctx.spawn(Behaviors.receiveMessage[ProjectionBehavior.Command] { _ => Behaviors.stopped }, "s-child")
        ctx.watch(dummyChild)
        dummyChild ! ProjectionBehavior.Stop
        MonarchReadSideBootstrap.stoppingSupervisor(() => stopLatch.countDown())
      })
      stopRef ! ReadSideSupervisorCommand.PublishCommitted(woEnv)
      assert(stopLatch.await(5L, TimeUnit.SECONDS))

      // 4. startFromDataSources happy path + boundAddress + synchronous stop
      val hc2 = new HikariConfig()
      hc2.setJdbcUrl(jdbcUrl)
      hc2.setUsername("sa")
      hc2.setPassword("")
      hc2.setDriverClassName(JdbcSqlDialect.H2.jdbcDriverClass)
      hc2.setMaximumPoolSize(4)
      val ds2 = new HikariDataSource(hc2)
      try {
        Using.resource(ds2.getConnection()) { conn =>
          assert(JdbcReadSideSchema.createReadSideTablesIfNotExists(conn) == Right(()))
          Using.resource(conn.createStatement()) { st =>
            st.execute("""CREATE TABLE IF NOT EXISTS event_journal (
              ordering BIGINT GENERATED BY DEFAULT AS IDENTITY NOT NULL,
              persistence_id VARCHAR(255) NOT NULL, sequence_number BIGINT NOT NULL,
              deleted BOOLEAN DEFAULT FALSE NOT NULL, writer VARCHAR(255) NOT NULL,
              write_timestamp BIGINT, adapter_manifest VARCHAR(255), event_ser_id INTEGER NOT NULL,
              event_ser_manifest VARCHAR(255) NOT NULL, event_payload BYTEA NOT NULL,
              meta_ser_id INTEGER, meta_ser_manifest VARCHAR(255), meta_payload BYTEA,
              PRIMARY KEY(persistence_id, sequence_number))""")
            st.execute("""CREATE TABLE IF NOT EXISTS event_tag (
              event_id BIGINT NOT NULL, tag VARCHAR(256) NOT NULL, PRIMARY KEY(event_id, tag))""")
            st.execute("""CREATE TABLE IF NOT EXISTS akka_projection_offset_store (
              projection_name VARCHAR(255) NOT NULL, projection_key VARCHAR(255) NOT NULL,
              current_offset VARCHAR(255) NOT NULL, manifest VARCHAR(4) NOT NULL,
              mergeable BOOLEAN NOT NULL, last_updated BIGINT NOT NULL,
              PRIMARY KEY(projection_name, projection_key))""")
            st.execute("""CREATE TABLE IF NOT EXISTS akka_projection_management (
              projection_name VARCHAR(255) NOT NULL, projection_key VARCHAR(255) NOT NULL,
              paused BOOLEAN NOT NULL, last_updated BIGINT NOT NULL,
              PRIMARY KEY(projection_name, projection_key))""")
          }
        }
        val settings = ReadSideProjectionSettings
          .create(30, 50, 5000, 50, jdbcPoolMaxSize = 4, jdbcDialect = JdbcSqlDialect.H2)
          .fold(e => fail(s"$e"), identity)
        val handle = MonarchReadSideBootstrap
          .startFromDataSources(testKit.system, ds2, ds2, settings, makeConfig(), authenticator)
          .fold(e => fail(s"$e"), identity)
        try {
          assert(handle.boundPort.nonEmpty)
          assert(handle.boundAddress.nonEmpty)
          val resp = send(handle.boundPort.getOrElse(fail("port")), "GET", "/monitor/health")
          assert(resp.statusCode() == 200)
        } finally {
          handle.stop()
          handle.stop()
        }

        // Schema trim/blank branch coverage on startFromJdbc
        val handlePublic = MonarchReadSideBootstrap
          .startFromJdbc(
            testKit.system,
            jdbcUrl,
            "sa",
            "",
            settings,
            makeConfig(),
            authenticator,
            schema = Some(" public ")
          )
          .fold(e => fail(s"$e"), identity)
        try assert(handlePublic.boundPort.nonEmpty)
        finally handlePublic.stop()

        val handleBlank = MonarchReadSideBootstrap
          .startFromJdbc(
            testKit.system,
            jdbcUrl,
            "sa",
            "",
            settings,
            makeConfig(),
            authenticator,
            schema = Some("   ")
          )
          .fold(e => fail(s"$e"), identity)
        try assert(handleBlank.boundPort.nonEmpty)
        finally handleBlank.stop()
      } finally ds2.close()
    } finally {
      testKit.shutdownTestKit()
      store.close()
      ds.close()
    }
  }

  test("Mutation Killer Pack: exact boundary probes across API, Routes, QueryHandler, Server, SSE, Bootstrap & Fold") {
    // 1. ReadSideApiProtocol & ReadSideApiStateMachine exact boundaries
    assert(
      ReadSideApiConfig.create(
        "127.0.0.1",
        0,
        2,
        64,
        4,
        defaultPageLimit = 0,
        maxPageLimit = 20,
        8,
        4,
        10.seconds,
        5000L,
        TestPlaySecret
      ) == Left(CoreRejectCodes.harmless(s"${ReadSideApiRejectCodes.InvalidApiConfig}:defaultPageLimit"))
    )
    val exactSecret = "a" * ReadSideApiConstants.MinPlaySecretLength
    val cfgExact = ReadSideApiConfig
      .create("127.0.0.1", 0, 2, 64, 4, 5, 20, 2, 2, 10.seconds, 5000L, exactSecret)
      .fold(e => fail(s"$e"), identity)
    assert(cfgExact.playSecretKey == exactSecret)
    val runState = ReadSideApiState.Running(
      bounds = cfgExact.toBounds,
      projectionHealth = ProjectionHealthState.Healthy,
      sseSession = SseSessionRegion.Disconnected(0L),
      seqWindow = SseSeqWindow(0L, 5L)
    )
    assert(
      ReadSideApiStateMachine.evaluateReadQuery(
        runState,
        ApiQueryEvaluationRequest(
          httpMethod = ReadSideApiConstants.MethodGet,
          requestBodyBytes = cfgExact.maxBodyBytes.toLong,
          tokenValid = true,
          tokenRole = ReadSideTokenRole.MonitorReadOnly,
          routeKind = ApiRouteKind.Health,
          timelineFilterPresent = false,
          identityMatches = true,
          targetEntryExists = true,
          pageLimit = 1L
        )
      ) == ReadSideApiOutcome.SucceededEmpty(runState)
    )

    // 2. ReadSideViews availableUnits & alertUnits exact single-flag truth table
    val baseUnit = EquipmentUnitRow(
      EquipmentId("eq-u1"),
      AreaId("a-u"),
      ReadSideConstants.ExecIdle,
      ReadSideConstants.OccAvailable,
      None,
      1L,
      1L,
      None,
      heartbeatLost = false,
      None,
      verificationRequired = false,
      None,
      keepAliveAlert = false,
      0,
      None
    )
    val unitIdleOccupied =
      baseUnit.copy(equipmentId = EquipmentId("eq-u2"), occupancyPhase = ReadSideConstants.OccOccupied)
    val unitRunAvailable = baseUnit.copy(
      equipmentId = EquipmentId("eq-u3"),
      executionState = ReadSideConstants.ExecRunning,
      heartbeatLost = true
    )
    val areaMetrics = EquipmentAreaView(
      AreaId("a-u"),
      100L,
      10000L,
      50L,
      4,
      10L,
      0L,
      10L,
      512L,
      Vector.empty,
      Vector(baseUnit, unitIdleOccupied, unitRunAvailable),
      BaseTs,
      5L
    )
    assert(areaMetrics.availableUnits == 1)
    assert(areaMetrics.alertUnits == 1)

    // 3. ReadSideSseHub exact boundaries (terminateWith true/false, recordUnbufferedSeq == lastServedSeq, ring cap <=)
    val termEv = play.api.libs.EventSource.Event("t", None, Some(ReadSideApiConstants.SseEventSnapshotRequired))
    val chTerm = new SseSubscriberChannel(2, SseChannelBuffer(Vector.empty, Vector.empty, None, closed = false))
    assert(chTerm.terminateWith(termEv))
    assert(!chTerm.terminateWith(termEv))

    val hub = new ReadSideSseHub(cfgExact, initialLastServedSeq = 4L, clockMillis = () => BaseTs)
    val subLive = hub
      .openStream(runState.copy(seqWindow = hub.seqWindow), Some(4L), Some("c-boundary"))
      .fold(e => fail(s"$e"), identity)
    assert(subLive.phase == SseClientPhase.Streaming)
    // seq == 0 and seq == lastServedSeq (4L) MUST be no-ops and MUST NOT terminate active Streaming subscriber!
    hub.syncWatermark(0L)
    hub.syncWatermark(4L)
    hub.recordUnbufferedSeq(0L)
    hub.recordUnbufferedSeq(4L)
    assert(hub.seqWindow == SseSeqWindow(4L, 4L))
    assert(hub.subscriberPhase("c-boundary") == Some(SseClientPhase.Streaming))

    val (ds, store, seeded) = openSeededH2()
    try {
      val wo1 = seeded.workOrders(WorkOrderId("wo-h-1"))
      // Ring buffer cap == 2: 2 patches fit without advancing retentionFloorSeq; 3rd advances retentionFloorSeq to 5L
      hub.publish(
        SsePatchEnvelope(
          5L,
          ReadSideApiConstants.TableWorkOrder,
          wo1.workOrderId.value,
          ReadSideApiConstants.SseOpUpsert,
          SseViewRow.WorkOrderRow(wo1)
        )
      )
      hub.publish(
        SsePatchEnvelope(
          6L,
          ReadSideApiConstants.TableWorkOrder,
          wo1.workOrderId.value,
          ReadSideApiConstants.SseOpUpsert,
          SseViewRow.WorkOrderRow(wo1)
        )
      )
      assert(hub.seqWindow == SseSeqWindow(4L, 6L))
      hub.publish(
        SsePatchEnvelope(
          7L,
          ReadSideApiConstants.TableWorkOrder,
          wo1.workOrderId.value,
          ReadSideApiConstants.SseOpUpsert,
          SseViewRow.WorkOrderRow(wo1)
        )
      )
      assert(hub.seqWindow == SseSeqWindow(6L, 7L))

      // 4. ReadSideServer syncProjectionHealth preserves active SSE Streaming session count (active == 0L vs > 0L)
      val wo2Id = WorkOrderId("wo-h-2")
      val lot2Id = OriginalLotId("lot-h-2")
      val wo2 = wo1.copy(workOrderId = wo2Id, activationKey = "act-h-2")
      val lot2 = seeded
        .lots(OriginalLotId("lot-h-1"))
        .copy(workOrderId = wo2Id, originalLotId = lot2Id, lotId = LotId(lot2Id.value))
      val area2 = seeded
        .areas(AreaId("area-h-1"))
        .copy(
          units = Vector(baseUnit, unitIdleOccupied),
          queuedBatches = Vector(
            AreaQueuedBatchRow(ProcessBatchId("pb-1"), wo1.workOrderId, LotId("lot-h-1"), 5L, 64L),
            AreaQueuedBatchRow(ProcessBatchId("pb-2"), wo2Id, LotId("lot-h-2"), 5L, 64L)
          )
        )
      val richState = seeded.copy(
        workOrders = seeded.workOrders.updated(wo2Id, wo2),
        lots = seeded.lots.updated(lot2Id, lot2),
        areas = seeded.areas.updated(AreaId("area-h-1"), area2)
      )
      assert(store.saveState(richState) == Right(()))

      val srv = ReadSideServer.create(
        cfgExact,
        store,
        authenticator,
        hub,
        journalHeadProvider = Some(() => Right(5L)),
        clockMillis = () => BaseTs
      )
      assert(srv.start() == Right(srv))
      try {
        val synced = srv.syncProjectionHealth(ProjectionHealthState.Lagging).fold(e => fail(s"$e"), identity)
        assert(synced.sseClientPhase == SseClientPhase.Streaming)
        assert(synced.activeSseClients == 1L)

        val port = srv.boundPort.getOrElse(fail("Expected port"))
        // Health lag == 0 -> lagMillis == 0 (kills lag > 0 -> >=)
        val health0 =
          decode[MonitorHealthResponse](send(port, "GET", "/monitor/health").body()).fold(e => fail(s"$e"), identity)
        assert(health0.lag == 0L)
        assert(health0.lagMillis == 0L)

        // Exact maxBodyBytes (64 bytes) GET body succeeds 200 (kills cl < 0 -> <=, cl > max -> >=, total > max -> >=)
        val reqExact64 = HttpRequest
          .newBuilder(URI.create(s"http://127.0.0.1:$port/monitor/health"))
          .header("Authorization", s"Bearer $ReadToken")
          .timeout(Duration.ofSeconds(5))
          .method("GET", HttpRequest.BodyPublishers.ofString("a" * cfgExact.maxBodyBytes))
          .build()
        assert(httpClient.send(reqExact64, HttpResponse.BodyHandlers.ofString()).statusCode() == 200)

        // Mixed whitespace entity id rejected 400 (kills clean.exists(_.isWhitespace) -> forall)
        assert(send(port, "GET", "/monitor/work-orders/wo%201").statusCode() == 400)

        // Area slice pagination offset=0&limit=1 returns 1 unit + 1 queuedBatch (kills offset + limit -> offset - limit)
        val areaResp =
          decode[AreaDetailResponse](send(port, "GET", "/monitor/areas/area-h-1?offset=0&limit=1").body())
            .fold(e => fail(s"$e"), identity)
        assert(areaResp.units.size == 1)
        assert(areaResp.queuedBatches.size == 1)

        // Snapshot lot limit across multiple work orders (kills remaining = limit - collected.size & remaining <= 0)
        val snap1 = decode[MonitorSnapshotResponse](send(port, "GET", "/monitor/snapshot?limit=1&offset=0").body())
          .fold(e => fail(s"$e"), identity)
        assert(snap1.lots.size == 1)
        val snap2 = decode[MonitorSnapshotResponse](send(port, "GET", "/monitor/snapshot?limit=2&offset=0").body())
          .fold(e => fail(s"$e"), identity)
        assert(snap2.lots.size == 2)

        // Bootstrap publishCommittedPatch: Rebuilding WITH existing WO row suppresses patch (kills rebuilding=true->false);
        // Halted WITH existing WO row still syncs Halted & publishes (kills Halted rebuilding=false->true).
        val woPatchEnv = ProjectionEnvelope(
          13L,
          "wo|wo-h-1",
          1L,
          "wo-h-1",
          AggregateKind.WorkOrder,
          "wo-h-1",
          1,
          BaseTs,
          None,
          None,
          JournalEventPayload.WorkOrder(
            WorkOrderId("wo-h-1"),
            WorkOrderEvent.WorkOrderPhaseChanged(WorkOrderPhase.Active("stage-alpha"), BaseTs)
          )
        )
        assert(
          store.saveState(richState.copy(lifecycle = ProjectionLifecycle.Rebuilding(None, "op", "reb"))) == Right(())
        )
        MonarchReadSideBootstrap.publishCommittedPatch(store, hub, srv, woPatchEnv)
        assert(hub.seqWindow == SseSeqWindow(13L, 13L))
        assert(srv.currentState.projectionHealth == ProjectionHealthState.Lagging)

        assert(
          store.saveState(richState.copy(lifecycle = ProjectionLifecycle.Halted(HaltCause.SequenceGap))) == Right(())
        )
        MonarchReadSideBootstrap.publishCommittedPatch(store, hub, srv, woPatchEnv.copy(globalSeq = 14L))
        assert(hub.seqWindow == SseSeqWindow(13L, 14L))
        assert(srv.currentState.projectionHealth == ProjectionHealthState.Halted)

        // Closed store (Left(_)) falls back to non-rebuilding path and records unbuffered seq
        store.close()
        MonarchReadSideBootstrap.publishCommittedPatch(store, hub, srv, woPatchEnv.copy(globalSeq = 15L))
        assert(hub.seqWindow == SseSeqWindow(15L, 15L))
      } finally {
        val _ = srv.stop()
      }
    } finally {
      store.close()
      ds.close()
    }

    // 5. MonarchJdbcProjection & ReadSideFold exact boundaries
    val cap = Capacity.create(100L, 1000L, 50L, 4).fold(e => fail(s"$e"), identity)
    val sWithArea = ReadSideFold.seedAreaCapacity(ReadSideProjectionState(), AreaId("a-1"), cap, BaseTs)
    assert(ReadSideFold.seedAreaCapacity(sWithArea, AreaId("a-1"), cap, BaseTs + 10L) == sWithArea)
    val capItems = Capacity.create(200L, 1000L, 50L, 4).fold(e => fail(s"$e"), identity)
    assert(
      ReadSideFold
        .seedAreaCapacity(sWithArea, AreaId("a-1"), capItems, BaseTs + 10L)
        .areas(AreaId("a-1"))
        .maxItems == 200L
    )
    val capBytes = Capacity.create(100L, 2000L, 50L, 4).fold(e => fail(s"$e"), identity)
    assert(
      ReadSideFold
        .seedAreaCapacity(sWithArea, AreaId("a-1"), capBytes, BaseTs + 10L)
        .areas(AreaId("a-1"))
        .maxBytes == 2000L
    )
    val capBatch = Capacity.create(100L, 1000L, 60L, 4).fold(e => fail(s"$e"), identity)
    assert(
      ReadSideFold
        .seedAreaCapacity(sWithArea, AreaId("a-1"), capBatch, BaseTs + 10L)
        .areas(AreaId("a-1"))
        .maxBatchItems == 60L
    )
    // Sparse globalSeq (1 -> 3) allowed by default strictContiguousGlobalSeq = false
    val env1 = ProjectionEnvelope(
      1L,
      "cp|control-plane",
      1L,
      "control-plane",
      AggregateKind.ControlPlane,
      "control-plane",
      1,
      BaseTs,
      None,
      None,
      JournalEventPayload.ControlPlane(ControlPlaneEvent.ExcludedAreaRejoined(AreaId("a-1"), 1L, 1L, BaseTs))
    )
    val after1 = ReadSideFold.ingestEnvelope(ReadSideProjectionState(), env1) match {
      case ProjectionOutcome.SucceededEmpty(next) => next
      case other => fail(s"Unexpected $other")
    }
    val afterSparse =
      ReadSideFold.ingestJournalOffsetEnvelope(after1, env1.copy(globalSeq = 3L, sequenceNr = 2L)) match {
        case ProjectionOutcome.SucceededEmpty(next) => next
        case other => fail(s"Unexpected sparse $other")
      }
    assert(afterSparse.lastGlobalSeq == 3L)
    // Exact duplicate (globalSeq == 3L, sequenceNr == 2L) -> idempotent SucceededEmpty
    assert(
      ReadSideFold.ingestEnvelope(afterSparse, env1.copy(globalSeq = 3L, sequenceNr = 2L)) == ProjectionOutcome
        .SucceededEmpty(afterSparse)
    )
    // Unknown event halt violation marks projectionHalted == true
    val badUnknown = env1.copy(globalSeq = 4L, sequenceNr = 3L, payload = JournalEventPayload.Unknown("bad", 1))
    val haltedFromUnknown = ReadSideFold.ingestEnvelope(afterSparse, badUnknown) match {
      case ProjectionOutcome.Transitioned(_, ProjectionLifecycle.HaltedPhaseName, next) => next
      case other => fail(s"Unexpected halt $other")
    }
    assert(haltedFromUnknown.violations.headOption.map(_.projectionHalted) == Some(true))

    // MonarchJdbcProjection.adaptEventEnvelope: leading pipe sep == 0 & PrepareRequested blank vs non-blank workOrderId
    val leadingPipeEnv = akka.projection.eventsourced.EventEnvelope[AnyRef](
      akka.persistence.query.Sequence(1L),
      s"${MonarchProjectionTags.EquipmentHostPrefix}|eq-lead",
      1L,
      EquipmentHostEvent.PassivationRecorded(
        EquipmentId("eq-lead"),
        AreaId(""),
        RejectDisposition.Harmless,
        "ok",
        keptAlive = false,
        BaseTs
      ),
      BaseTs
    )
    val adaptedLead = MonarchJdbcProjection
      .adaptEventEnvelope(ReadSideProjectionState(), leadingPipeEnv)
      .fold(e => fail(s"$e"), identity)
    assert(adaptedLead.aggregateId == "eq-lead")

    val samplePayload = EncodedPayload.fromBytes("test.codec", 1, Array[Byte](1, 2, 3))
    val prepEvNonBlank = EquipmentHostEvent.PrepareRequested(
      EquipmentId("eq-1"),
      AreaId("area-1"),
      EquipmentAreaBatchId("eab-p1"),
      WorkOrderId("wo-corr-1"),
      LotId("lot-p1"),
      ProcessBatchId("pb-p1"),
      NodeId("n-1"),
      1L,
      1L,
      TokenGenerations(1L, 1L, 1L, 1L),
      samplePayload,
      BaseTs
    )
    val prepEnvNonBlank = akka.projection.eventsourced.EventEnvelope[AnyRef](
      akka.persistence.query.Sequence(2L),
      s"${MonarchProjectionTags.EquipmentHostPrefix}area-1|eq-1",
      1L,
      prepEvNonBlank,
      BaseTs
    )
    assert(
      MonarchJdbcProjection.adaptEventEnvelope(ReadSideProjectionState(), prepEnvNonBlank).map(_.correlationId) ==
        Right("wo-corr-1")
    )
    val prepEnvBlank = akka.projection.eventsourced.EventEnvelope[AnyRef](
      akka.persistence.query.Sequence(2L),
      s"${MonarchProjectionTags.EquipmentHostPrefix}area-1|eq-1",
      1L,
      prepEvNonBlank.copy(workOrderId = WorkOrderId("  ")),
      BaseTs
    )
    assert(
      MonarchJdbcProjection.adaptEventEnvelope(ReadSideProjectionState(), prepEnvBlank).map(_.correlationId) ==
        Right("eq-1")
    )
  }
}

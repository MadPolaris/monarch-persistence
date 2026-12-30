package net.imadz.monarch.persistence.readside

import akka.actor.testkit.typed.scaladsl.ActorTestKit
import com.typesafe.config.ConfigFactory
import com.zaxxer.hikari.{HikariConfig, HikariDataSource}
import net.imadz.monarch.domain._
import net.imadz.monarch.persistence.controlplane.ControlActorContext
import net.imadz.monarch.persistence.custody.{
  ConveyanceUnitId,
  CustodyEntryId,
  CustodyKey,
  CustodyLocationRef,
  CustodyPartitionCap,
  CustodyPartitionId,
  CustodyPool,
  CustodyPoolCommand,
  CustodyPoolId,
  CustodyPoolPhaseNames,
  CustodyPoolSettings,
  CustodyReBatch,
  CustodyReBatchCommand,
  CustodyReBatchPhaseNames,
  CustodyReBatchSettings,
  CustodyReservationId,
  CustodySlotId,
  CustodyZoneKind,
  DeliveryTransfer,
  DeliveryTransferCommand,
  DeliveryTransferSettings,
  DeliveryTransferStageNames,
  DestinationReservationProof,
  ReBatchId,
  ReBatchSourceSpec,
  ReBatchTargetSpec,
  TransferId,
  CustodyPoolView => WriteCustodyPoolView,
  CustodyReBatchView => WriteCustodyReBatchView,
  DeliveryTransferView => WriteDeliveryTransferView
}
import net.imadz.monarch.persistence.readside.ReadSideApiJsonCodecs._
import org.scalatest.funsuite.AnyFunSuite

import java.io.{BufferedReader, InputStreamReader}
import java.net.URI
import java.net.http.{HttpClient, HttpRequest, HttpResponse}
import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.Files
import java.time.{Duration, Instant}
import java.util.UUID
import java.util.concurrent.CopyOnWriteArrayList
import scala.concurrent.duration._
import scala.jdk.CollectionConverters._
import scala.util.Using

/** End-to-end H2 JDBC + `MonarchReadSideBootstrap` + Play REST (`/monitor/snapshot`, `/monitor/custody`,
  * `/monitor/transfers`, sticky-halt `Rebuilding`, SQL `NULL` `bound_area_id`, SSE patches) and JSON boundary codec
  * suite split from `ReadSideSpatialConservationProjectionSpec` (`R-27` <= 1,500 LOC cap).
  */
final class ReadSideSpatialHttpE2ESpec extends AnyFunSuite {

  private val BaseTs: Long = 1700001000000L
  private val ReadToken: String = "w2b4-05-read-token"
  private val TestPlaySecret: String = "monarch-w2b4-05-play-secret-0123456789-abcdef"
  private val WoId: WorkOrderId = WorkOrderId("wo-spatial-01")
  private val OrigLotId: OriginalLotId = OriginalLotId("orig-spatial-01")
  private val LotIdVal: LotId = LotId("lot-spatial-01")
  private val AreaIdVal: AreaId = AreaId("area-spatial-01")
  private val PbMain: ProcessBatchId = ProcessBatchId("pb-spatial-main")
  private val PbReBatchTarget: ProcessBatchId = ProcessBatchId("pb-spatial-rebatch-target")
  private val PoolIdVal: CustodyPoolId = CustodyPoolId("pool-spatial-01")
  private val PoolSharedId: CustodyPoolId = CustodyPoolId("pool-shared-02")
  private val PartIdVal: CustodyPartitionId = CustodyPartitionId("part-a")
  private val Slot1: CustodySlotId = CustodySlotId("slot-01")
  private val Res1: CustodyReservationId = CustodyReservationId("res-01")
  private val Res2: CustodyReservationId = CustodyReservationId("res-02")
  private val Entry1: CustodyEntryId = CustodyEntryId("ent-01")
  private val Xfer1: TransferId = TransferId("xfer-spatial-01")
  private val ReBatch1: ReBatchId = ReBatchId("rebatch-spatial-01")
  private val OperatorCtx: ControlActorContext =
    ControlActorContext("op-spatial-admin", ControlPlaneRole.ControlOperator, "spatial-audit")

  private val authenticator: ReadSideAuthenticator = ReadSideAuthenticator.bearer {
    case `ReadToken` => Some(AuthenticatedMonitorCaller("spatial-viewer", ReadSideTokenRole.MonitorReadOnly))
    case _ => None
  }
  private val httpClient: HttpClient = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build()

  private def makeH2Config(jdbcUrl: String): com.typesafe.config.Config =
    ConfigFactory
      .parseString(
        s"""
           |akka.actor.allow-java-serialization = off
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

  private def initH2Tables(jdbcUrl: String): Unit = {
    val hc = new HikariConfig()
    hc.setJdbcUrl(jdbcUrl)
    hc.setUsername("sa")
    hc.setPassword("")
    hc.setDriverClassName(JdbcSqlDialect.H2.jdbcDriverClass)
    hc.setMaximumPoolSize(2)
    val ds = new HikariDataSource(hc)
    try
      Using.resource(ds.getConnection()) { conn =>
        assert(JdbcReadSideSchema.createReadSideTablesIfNotExists(conn) == Right(()))
        assert(JdbcReadSideSchema.createAkkaPersistenceJdbcTablesIfNotExists(conn, JdbcSqlDialect.H2) == Right(()))
        assert(JdbcReadSideSchema.createAkkaProjectionJdbcTablesIfNotExists(conn) == Right(()))
      }
    finally ds.close()
  }

  private def httpGet(port: Int, path: String): HttpResponse[String] = {
    val req = HttpRequest
      .newBuilder(URI.create(s"http://127.0.0.1:$port$path"))
      .header("Authorization", s"Bearer $ReadToken")
      .GET()
      .build()
    httpClient.send(req, HttpResponse.BodyHandlers.ofString())
  }

  private def pollUntil(deadlineNanos: Long)(cond: => Boolean): Boolean = {
    var ok = cond
    while (!ok && System.nanoTime() < deadlineNanos) {
      Thread.sleep(40L)
      ok = cond
    }
    ok
  }

  test(
    "End-to-end H2 JDBC + MonarchReadSideBootstrap + Play REST (/monitor/snapshot, /monitor/custody, /monitor/transfers) & SSE patches"
  ) {
    val dbName = s"spatial_h2_${UUID.randomUUID().toString.replace("-", "")}"
    val tmpDir = Files.createTempDirectory("monarch-w2b4-05-h2-")
    val jdbcUrl =
      s"jdbc:h2:file:${tmpDir.resolve(dbName).toAbsolutePath};MODE=PostgreSQL;DATABASE_TO_LOWER=TRUE;DB_CLOSE_DELAY=-1"
    initH2Tables(jdbcUrl)

    val testKit = ActorTestKit("w2b4-05-h2-e2e", makeH2Config(jdbcUrl))
    val projSettings = ReadSideProjectionSettings
      .create(30, 50, 5000, 100, jdbcPoolMaxSize = 2, jdbcDialect = JdbcSqlDialect.H2)
      .fold(e => fail(s"$e"), identity)
    val apiConfig = ReadSideApiConfig
      .create("127.0.0.1", 0, 4, 65536, 16, 50, 200, 256, 64, 250.millis, 2000L, TestPlaySecret)
      .fold(e => fail(s"$e"), identity)

    val handle = MonarchReadSideBootstrap
      .startFromJdbc(
        system = testKit.system,
        jdbcUrl = jdbcUrl,
        username = "sa",
        password = "",
        projectionSettings = projSettings,
        apiConfig = apiConfig,
        authenticator = authenticator,
        queryPoolMaxSize = 4,
        autoCreateTables = false,
        clockMillis = () => BaseTs + 5000L
      )
      .fold(e => fail(s"Bootstrap failed: $e"), identity)

    val port = handle.boundPort.getOrElse(fail("Missing bound port"))
    val sseLines = new CopyOnWriteArrayList[String]()
    val sseThread = new Thread(
      () => {
        val req = HttpRequest
          .newBuilder(URI.create(s"http://127.0.0.1:$port/monitor/stream?lastSeenSeq=0"))
          .header("Authorization", s"Bearer $ReadToken")
          .GET()
          .build()
        val resp = httpClient.send(req, HttpResponse.BodyHandlers.ofInputStream())
        Using.resource(new BufferedReader(new InputStreamReader(resp.body(), UTF_8))) { reader =>
          var line = reader.readLine()
          while (line != null && !Thread.currentThread().isInterrupted) {
            if (line.startsWith("data:")) sseLines.add(line)
            line = reader.readLine()
          }
        }
      },
      "w2b4-05-sse-reader"
    )
    sseThread.setDaemon(true)
    sseThread.start()

    try {
      val poolSettings =
        CustodyPoolSettings.create(30.seconds, 5.minutes, 15.minutes, 50, 2).fold(e => fail(s"$e"), identity)
      val xferSettings =
        DeliveryTransferSettings.create(10.seconds, 10.seconds, 2L, 50, 2).fold(e => fail(s"$e"), identity)
      val rbSettings = CustodyReBatchSettings.create(10.seconds, 5.seconds, 50, 2).fold(e => fail(s"$e"), identity)

      val poolActor = testKit.spawn(
        CustodyPool(PoolIdVal, poolSettings, () => Instant.ofEpochMilli(BaseTs + 10L), autoArmTimers = false)
      )
      val xferActor = testKit.spawn(
        DeliveryTransfer(Xfer1, xferSettings, clock = () => Instant.ofEpochMilli(BaseTs + 20L), autoArmTimers = false)
      )
      val rbActor = testKit.spawn(
        CustodyReBatch(ReBatch1, rbSettings, clock = () => Instant.ofEpochMilli(BaseTs + 30L), autoArmTimers = false)
      )

      val poolProbe = testKit.createTestProbe[Either[RejectCode, WriteCustodyPoolView]]()
      poolActor ! CustodyPoolCommand.InitializePoolCommand(
        PoolIdVal,
        CustodyZoneKind.AreaOutputName,
        Some(AreaIdVal),
        4L,
        40L,
        Map(PartIdVal -> CustodyPartitionCap(2L, 20L)),
        OperatorCtx,
        poolProbe.ref
      )
      assert(poolProbe.receiveMessage(5.seconds).map(_.poolPhase) == Right(CustodyPoolPhaseNames.Active))

      poolActor ! CustodyPoolCommand.ReserveSlotCommand(
        PoolIdVal,
        Slot1,
        PartIdVal,
        Res1,
        PbMain,
        WoId,
        LotIdVal,
        OrigLotId,
        10L,
        5000L,
        Some(60000L),
        duplicateCustodyElsewhere = false,
        poolProbe.ref
      )
      assert(poolProbe.receiveMessage(5.seconds).map(_.reservedItems) == Right(10L))

      poolActor ! CustodyPoolCommand.ConfirmDepositCommand(
        PoolIdVal,
        Slot1,
        Entry1,
        Res1,
        PbMain,
        CustodyKey("ck-h2"),
        10L,
        5000L,
        duplicateCustodyElsewhere = false,
        poolProbe.ref
      )
      assert(poolProbe.receiveMessage(5.seconds).map(_.occupiedItems) == Right(10L))

      val xferProbe = testKit.createTestProbe[Either[RejectCode, WriteDeliveryTransferView]]()
      xferActor ! DeliveryTransferCommand.PlanTransferCommand(
        Xfer1,
        ProcessBatchId("pb-xfer-h2"),
        WoId,
        LotIdVal,
        CustodyLocationRef("eq-h2"),
        CustodyLocationRef(PoolSharedId.value),
        Some(DestinationReservationProof(Res2, BaseTs + 60000L)),
        8L,
        4000L,
        Some(ConveyanceUnitId("agv-h2")),
        xferProbe.ref
      )
      assert(xferProbe.receiveMessage(5.seconds).map(_.custodyStage) == Right(DeliveryTransferStageNames.Planned))

      val rbProbe = testKit.createTestProbe[Either[RejectCode, WriteCustodyReBatchView]]()
      rbActor ! CustodyReBatchCommand.InitiateReBatchCommand(
        ReBatch1,
        WoId,
        LotIdVal,
        Vector(ReBatchSourceSpec(PoolIdVal, Slot1, Entry1, PbMain, WoId, LotIdVal, 10L, 5000L)),
        Vector(ReBatchTargetSpec(PoolSharedId, PbReBatchTarget, WoId, LotIdVal, 10L, 5000L)),
        rbProbe.ref
      )
      assert(rbProbe.receiveMessage(5.seconds).map(_.reBatchPhase) == Right(CustodyReBatchPhaseNames.LockingSources))

      assert(
        pollUntil(System.nanoTime() + 15.seconds.toNanos) {
          val snapResp = httpGet(port, "/monitor/snapshot?limit=50")
          if (snapResp.statusCode() != 200) false
          else
            ReadSideApiJsonCodecs
              .decode[MonitorSnapshotResponse](snapResp.body())
              .fold(
                e => fail(s"Unexpected store/codec error during poll: $e"),
                s => s.custodyPools.size == 1 && s.deliveryTransfers.size == 1 && s.custodyReBatches.size == 1
              )
        }
      )

      val snap = ReadSideApiJsonCodecs
        .decode[MonitorSnapshotResponse](httpGet(port, "/monitor/snapshot?limit=50").body())
        .fold(e => fail(s"$e"), identity)
      assert(snap.custodyPools.map(_.poolId) == Vector(PoolIdVal))
      assert(snap.custodyPools.head.occupiedItems == 10L)
      assert(snap.deliveryTransfers.map(_.transferId) == Vector(Xfer1))
      assert(snap.custodyReBatches.map(_.reBatchId) == Vector(ReBatch1))
      assert(snap.spatialSummary.custodyPoolItems == 10L)
      assert(snap.spatialSummary.custodyPoolAmountMinor == 5000L)
      assert(snap.spatialSummary.i11Status == ReadSideApiConstants.InvariantStatusPass)

      val custodyResp = httpGet(port, s"/monitor/custody?boundAreaId=${AreaIdVal.value}&limit=20&offset=0")
      assert(custodyResp.statusCode() == 200)
      val custodyDto = ReadSideApiJsonCodecs
        .decode[CustodyPoolsQueryResponse](custodyResp.body())
        .fold(e => fail(s"$e"), identity)
      assert(custodyDto.boundAreaFilter == Some(AreaIdVal))
      assert(custodyDto.custodyPools.size == 1)
      assert(custodyDto.spatialSummary.custodyPoolItems == 10L)

      val transfersResp = httpGet(port, s"/monitor/transfers?workOrderId=${WoId.value}&stage=Planned&limit=20&offset=0")
      assert(transfersResp.statusCode() == 200)
      val transfersDto = ReadSideApiJsonCodecs
        .decode[DeliveryTransfersQueryResponse](transfersResp.body())
        .fold(e => fail(s"$e"), identity)
      assert(transfersDto.transfers.map(_.transferId) == Vector(Xfer1))
      assert(transfersDto.reBatches.map(_.reBatchId) == Vector(ReBatch1))

      // GET /monitor/transfers with invalid stage enum -> 400 HTTP_BAD_REQUEST_400
      val badStageResp = httpGet(port, "/monitor/transfers?stage=InvalidStage&limit=20&offset=0")
      assert(badStageResp.statusCode() == 400)
      assert(
        ReadSideApiJsonCodecs
          .decode[ApiErrorResponse](badStageResp.body())
          .map(_.code) == Right(ReadSideApiRejectCodes.HttpBadRequest400)
      )

      // Explicitly provided blank/whitespace query params MUST fail closed with 400 (never silently drop filter)
      for (
        blankPath <- Vector(
          "/monitor/custody?boundAreaId=%20%20&limit=20&offset=0",
          "/monitor/transfers?workOrderId=%20%20&limit=20&offset=0",
          "/monitor/transfers?stage=%20%20&limit=20&offset=0",
          "/monitor/snapshot?workOrderId=%20%20&limit=20&offset=0"
        )
      ) {
        val r = httpGet(port, blankPath)
        assert(r.statusCode() == 400, s"Expected 400 for $blankPath, got ${r.statusCode()}")
        assert(
          ReadSideApiJsonCodecs.decode[ApiErrorResponse](r.body()).map(_.code) ==
            Right(ReadSideApiRejectCodes.HttpBadRequest400)
        )
      }

      // Store SPI rejects blank filters & invalid stage, and loadStateWithoutTimeline omits timeline rows
      assert(
        handle.projectionStore.listCustodyPools(Some(AreaId("  ")), 10, 0) ==
          Left(CoreRejectCodes.harmless(ReadSideRejectCodes.InvalidReadSideSettings))
      )
      assert(
        handle.projectionStore.listDeliveryTransfers(None, Some("Bogus"), 10, 0) ==
          Left(CoreRejectCodes.harmless(ReadSideRejectCodes.InvalidReadSideSettings))
      )
      assert(
        handle.projectionStore.listCustodyReBatches(Some(WorkOrderId("  ")), 10, 0) ==
          Left(CoreRejectCodes.harmless(ReadSideRejectCodes.InvalidReadSideSettings))
      )
      val withoutTimeline = handle.projectionStore.loadStateWithoutTimeline().fold(e => fail(s"$e"), identity)
      assert(withoutTimeline.timeline.isEmpty)
      assert(withoutTimeline.custodyPools.contains(PoolIdVal))

      // SharedStaging pool writes SQL NULL into bound_area_id (never empty string)
      val sharedActor = testKit.spawn(
        CustodyPool(PoolSharedId, poolSettings, () => Instant.ofEpochMilli(BaseTs + 35L), autoArmTimers = false)
      )
      sharedActor ! CustodyPoolCommand.InitializePoolCommand(
        PoolSharedId,
        CustodyZoneKind.SharedStagingName,
        None,
        4L,
        40L,
        Map(PartIdVal -> CustodyPartitionCap(2L, 20L)),
        OperatorCtx,
        poolProbe.ref
      )
      assert(poolProbe.receiveMessage(5.seconds).map(_.poolPhase) == Right(CustodyPoolPhaseNames.Active))
      assert(
        pollUntil(System.nanoTime() + 10.seconds.toNanos) {
          handle.projectionStore
            .getCustodyPool(PoolSharedId)
            .fold(e => fail(s"Unexpected store/codec error during poll: $e"), _.isDefined)
        }
      )
      Using.resource(handle.projectionStore.dataSource.getConnection()) { conn =>
        val rawBoundArea = JdbcReadSideSchema.querySingleString(
          conn,
          "SELECT bound_area_id FROM monarch_rs_custody_pool_view WHERE pool_id = ?",
          Vector(JdbcReadSideSchema.SqlParam.Str(PoolSharedId.value))
        )
        assert(rawBoundArea == Right(None))
      }
      assert(
        handle.projectionStore.listCustodyPools(Some(AreaIdVal), 20, 0).map(_.map(_.poolId)) == Right(Vector(PoolIdVal))
      )
      assert(
        handle.projectionStore.listCustodyPools(None, 20, 0).map(_.map(_.poolId).toSet) ==
          Right(Set(PoolIdVal, PoolSharedId))
      )

      assert(
        pollUntil(System.nanoTime() + 5.seconds.toNanos) {
          val lines = sseLines.asScala.toVector
          lines.exists(_.contains(ReadSideApiConstants.TableCustodyPool)) &&
          lines.exists(_.contains(ReadSideApiConstants.TableDeliveryTransfer)) &&
          lines.exists(_.contains(ReadSideApiConstants.TableCustodyReBatch))
        }
      )

      // Honest Rebuilding visibility: sticky halt preserves i11Status = FAIL_HALTED on /monitor/snapshot & /monitor/custody
      val haltedState = handle.projectionStore
        .loadStateWithoutTimeline()
        .fold(e => fail(s"$e"), identity)
        .copy(lifecycle = ProjectionLifecycle.Halted(HaltCause.InvariantViolation))
      assert(handle.projectionStore.saveState(haltedState) == Right(()))
      assert(
        handle.projectionStore.beginRebuild("op-reb", "rebuild-custody").map(_.lifecycle) ==
          Right(ProjectionLifecycle.Rebuilding(Some(HaltCause.InvariantViolation), "op-reb", "rebuild-custody"))
      )
      val rebSnap = ReadSideApiJsonCodecs
        .decode[MonitorSnapshotResponse](httpGet(port, "/monitor/snapshot?limit=20").body())
        .fold(e => fail(s"$e"), identity)
      assert(rebSnap.projectionPhase == "Rebuilding")
      assert(rebSnap.spatialSummary.i11Status == ReadSideApiConstants.InvariantStatusFailHalted)
      val rebCustody = ReadSideApiJsonCodecs
        .decode[CustodyPoolsQueryResponse](httpGet(port, "/monitor/custody?limit=20").body())
        .fold(e => fail(s"$e"), identity)
      assert(rebCustody.projectionPhase == "Rebuilding")
      assert(rebCustody.dataSourceMode == "Replay")
      assert(rebCustody.custodyPools.isEmpty)
      assert(rebCustody.spatialSummary.i11Status == ReadSideApiConstants.InvariantStatusFailHalted)
      val rebTransfers = ReadSideApiJsonCodecs
        .decode[DeliveryTransfersQueryResponse](httpGet(port, "/monitor/transfers?limit=20").body())
        .fold(e => fail(s"$e"), identity)
      assert(rebTransfers.projectionPhase == "Rebuilding")
      assert(rebTransfers.transfers.isEmpty)
      assert(rebTransfers.reBatches.isEmpty)
    } finally {
      sseThread.interrupt()
      handle.stop()
      testKit.shutdownTestKit()
    }
  }

  test(
    "Real-time I-11 spatial conservation halt end-to-end via MonarchReadSideBootstrap + MonarchJdbcProjection.exactlyOnce"
  ) {
    val dbName = s"spatial_i11_halt_${UUID.randomUUID().toString.replace("-", "")}"
    val tmpDir = Files.createTempDirectory("monarch-w2b4-05-i11-halt-")
    val jdbcUrl =
      s"jdbc:h2:file:${tmpDir.resolve(dbName).toAbsolutePath};MODE=PostgreSQL;DATABASE_TO_LOWER=TRUE;DB_CLOSE_DELAY=-1"
    initH2Tables(jdbcUrl)

    val testKit = ActorTestKit("w2b4-05-i11-halt", makeH2Config(jdbcUrl))
    val projSettings = ReadSideProjectionSettings
      .create(30, 50, 5000, 100, jdbcPoolMaxSize = 2, jdbcDialect = JdbcSqlDialect.H2)
      .fold(e => fail(s"$e"), identity)
    val apiConfig = ReadSideApiConfig
      .create("127.0.0.1", 0, 4, 65536, 16, 50, 200, 256, 64, 250.millis, 2000L, TestPlaySecret)
      .fold(e => fail(s"$e"), identity)

    val handle = MonarchReadSideBootstrap
      .startFromJdbc(
        system = testKit.system,
        jdbcUrl = jdbcUrl,
        username = "sa",
        password = "",
        projectionSettings = projSettings,
        apiConfig = apiConfig,
        authenticator = authenticator,
        queryPoolMaxSize = 4,
        autoCreateTables = false,
        clockMillis = () => BaseTs + 6000L
      )
      .fold(e => fail(s"Bootstrap failed: $e"), identity)

    val port = handle.boundPort.getOrElse(fail("Missing bound port"))
    try {
      val poolSettings =
        CustodyPoolSettings.create(30.seconds, 5.minutes, 15.minutes, 50, 2).fold(e => fail(s"$e"), identity)
      val xferSettings =
        DeliveryTransferSettings.create(10.seconds, 10.seconds, 2L, 50, 2).fold(e => fail(s"$e"), identity)

      val poolActor = testKit.spawn(
        CustodyPool(PoolIdVal, poolSettings, () => Instant.ofEpochMilli(BaseTs + 10L), autoArmTimers = false)
      )
      val xferActor = testKit.spawn(
        DeliveryTransfer(Xfer1, xferSettings, clock = () => Instant.ofEpochMilli(BaseTs + 20L), autoArmTimers = false)
      )
      val poolProbe = testKit.createTestProbe[Either[RejectCode, WriteCustodyPoolView]]()
      val xferProbe = testKit.createTestProbe[Either[RejectCode, WriteDeliveryTransferView]]()

      // 1. Deposit PbMain into CustodyPool (1 spatial location -> healthy Running)
      poolActor ! CustodyPoolCommand.InitializePoolCommand(
        PoolIdVal,
        CustodyZoneKind.AreaOutputName,
        Some(AreaIdVal),
        4L,
        40L,
        Map(PartIdVal -> CustodyPartitionCap(2L, 20L)),
        OperatorCtx,
        poolProbe.ref
      )
      assert(poolProbe.receiveMessage(5.seconds).map(_.poolPhase) == Right(CustodyPoolPhaseNames.Active))

      poolActor ! CustodyPoolCommand.ReserveSlotCommand(
        PoolIdVal,
        Slot1,
        PartIdVal,
        Res1,
        PbMain,
        WoId,
        LotIdVal,
        OrigLotId,
        10L,
        5000L,
        Some(60000L),
        duplicateCustodyElsewhere = false,
        poolProbe.ref
      )
      assert(poolProbe.receiveMessage(5.seconds).map(_.reservedSlots) == Right(1L))

      poolActor ! CustodyPoolCommand.ConfirmDepositCommand(
        PoolIdVal,
        Slot1,
        Entry1,
        Res1,
        PbMain,
        CustodyKey("ck-i11-halt"),
        10L,
        5000L,
        duplicateCustodyElsewhere = false,
        poolProbe.ref
      )
      assert(poolProbe.receiveMessage(5.seconds).map(_.occupiedSlots) == Right(1L))
      assert(
        pollUntil(System.nanoTime() + 10.seconds.toNanos) {
          handle.projectionStore
            .getCustodyPool(PoolIdVal)
            .fold(e => fail(s"Unexpected store/codec error during poll: $e"), _.exists(_.occupiedSlots == 1L))
        }
      )

      // 2. Simultaneously acquire PbMain into InTransit WITHOUT withdrawing from CustodyPool -> real-time I-11 HALT!
      xferActor ! DeliveryTransferCommand.PlanTransferCommand(
        Xfer1,
        PbMain,
        WoId,
        LotIdVal,
        CustodyLocationRef(PoolIdVal.value),
        CustodyLocationRef("area-dst-02"),
        Some(DestinationReservationProof(Res2, BaseTs + 60000L)),
        10L,
        5000L,
        None,
        xferProbe.ref
      )
      assert(xferProbe.receiveMessage(5.seconds).map(_.custodyStage) == Right(DeliveryTransferStageNames.Planned))

      xferActor ! DeliveryTransferCommand.BeginAcquireCommand(Xfer1, sourceReadyForUnload = true, xferProbe.ref)
      assert(xferProbe.receiveMessage(5.seconds).map(_.custodyStage) == Right(DeliveryTransferStageNames.Acquiring))

      xferActor ! DeliveryTransferCommand.RecordMaterialAcquiredCommand(
        Xfer1,
        1L,
        sourceDepartureConfirmed = true,
        xferProbe.ref
      )
      assert(xferProbe.receiveMessage(5.seconds).map(_.custodyStage) == Right(DeliveryTransferStageNames.InTransit))

      assert(
        pollUntil(System.nanoTime() + 15.seconds.toNanos) {
          handle.projectionStore
            .loadStateWithoutTimeline()
            .fold(
              e => fail(s"Unexpected store/codec error during poll: $e"),
              st =>
                st.lifecycle == ProjectionLifecycle.Halted(HaltCause.InvariantViolation) &&
                  st.violations.exists(v => v.invariantCode == ReadSideConstants.InvariantI11 && v.projectionHalted)
            )
        }
      )

      val haltedSt = handle.projectionStore.loadStateWithoutTimeline().fold(e => fail(s"$e"), identity)
      assert(haltedSt.lifecycle == ProjectionLifecycle.Halted(HaltCause.InvariantViolation))
      assert(haltedSt.violations.exists(v => v.invariantCode == ReadSideConstants.InvariantI11 && v.projectionHalted))
      // Offset MUST NOT advance onto the violating TransferMaterialAcquired event (still at Acquiring, seq <= 5)
      val haltedSeq = haltedSt.lastGlobalSeq
      assert(!haltedSt.deliveryTransfers.get(Xfer1).exists(_.custodyStage == DeliveryTransferStageNames.InTransit))

      // Subsequent journal event MUST NOT advance the halted projection
      val pool2Actor = testKit.spawn(
        CustodyPool(PoolSharedId, poolSettings, () => Instant.ofEpochMilli(BaseTs + 40L), autoArmTimers = false)
      )
      pool2Actor ! CustodyPoolCommand.InitializePoolCommand(
        PoolSharedId,
        CustodyZoneKind.SharedStagingName,
        None,
        2L,
        20L,
        Map(PartIdVal -> CustodyPartitionCap(2L, 20L)),
        OperatorCtx,
        poolProbe.ref
      )
      assert(poolProbe.receiveMessage(5.seconds).map(_.poolPhase) == Right(CustodyPoolPhaseNames.Active))
      Thread.sleep(300L)
      val afterSt = handle.projectionStore.loadStateWithoutTimeline().fold(e => fail(s"$e"), identity)
      assert(afterSt.lastGlobalSeq == haltedSeq)
      assert(!afterSt.custodyPools.contains(PoolSharedId))

      // HTTP /monitor/snapshot and /monitor/custody honestly surface Halted + FAIL_HALTED
      val snapDto = ReadSideApiJsonCodecs
        .decode[MonitorSnapshotResponse](httpGet(port, "/monitor/snapshot?limit=20").body())
        .fold(e => fail(s"$e"), identity)
      assert(snapDto.projectionPhase == "Halted")
      assert(snapDto.spatialSummary.i11Status == ReadSideApiConstants.InvariantStatusFailHalted)
      assert(snapDto.violations.exists(_.invariantCode == ReadSideConstants.InvariantI11))

      val custodyDto = ReadSideApiJsonCodecs
        .decode[CustodyPoolsQueryResponse](httpGet(port, "/monitor/custody?limit=20").body())
        .fold(e => fail(s"$e"), identity)
      assert(custodyDto.projectionPhase == "Halted")
      assert(custodyDto.spatialSummary.i11Status == ReadSideApiConstants.InvariantStatusFailHalted)
    } finally {
      handle.stop()
      testKit.shutdownTestKit()
    }
  }

}

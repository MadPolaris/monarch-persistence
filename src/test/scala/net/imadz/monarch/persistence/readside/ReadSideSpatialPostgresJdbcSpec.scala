package net.imadz.monarch.persistence.readside

import akka.actor.testkit.typed.scaladsl.ActorTestKit
import akka.projection.ProjectionBehavior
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
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funsuite.AnyFunSuite
import org.testcontainers.containers.PostgreSQLContainer
import org.testcontainers.utility.DockerImageName

import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Paths}
import java.sql.DriverManager
import java.time.Instant
import scala.concurrent.Await
import scala.concurrent.duration._
import scala.util.Using

/** Real PostgreSQL 16 Testcontainers E2E for Wave 2b4 CustodyPool + DeliveryTransfer + CustodyReBatch single-slot
  * projection & repeatable rebuild (split from `PostgresJdbcProjectionSpec` to stay well under `R-27` 1,200 LOC).
  */
final class ReadSideSpatialPostgresJdbcSpec extends AnyFunSuite with BeforeAndAfterAll {

  private val BaseTs: Long = 1700000000000L
  private val ReadSideSchema: String = "monarch_readside"

  private lazy val pgContainer: PostgreSQLContainer[_] = {
    val c = new PostgreSQLContainer(DockerImageName.parse("postgres:16-alpine"))
    c.withDatabaseName("postgres")
    c.withUsername("monarch_admin")
    c.withPassword("monarch_test_secret")
    c
  }

  override protected def beforeAll(): Unit = {
    super.beforeAll()
    pgContainer.start()
  }

  override protected def afterAll(): Unit =
    try super.afterAll()
    finally pgContainer.stop()

  private def createIsolatedDatabase(dbName: String): String = {
    Using.resource(
      DriverManager.getConnection(pgContainer.getJdbcUrl, pgContainer.getUsername, pgContainer.getPassword)
    ) { conn =>
      Using.resource(conn.createStatement()) { st =>
        st.execute(s"CREATE DATABASE $dbName")
      }
    }
    s"jdbc:postgresql://${pgContainer.getHost}:${pgContainer.getMappedPort(PostgreSQLContainer.POSTGRESQL_PORT)}/$dbName"
  }

  private def runPreProvisionMigrations(jdbcUrl: String): Unit = {
    val migrationFiles = Vector(
      "001_create_schemas.sql",
      "002_akka_persistence_jdbc_5_1_0_pg.sql",
      "003_akka_projection_jdbc_1_2_5_pg.sql",
      "004_monarch_readside_tables_pg.sql",
      "005_custody_readside_tables_pg.sql"
    )
    Using.resource(DriverManager.getConnection(jdbcUrl, pgContainer.getUsername, pgContainer.getPassword)) { conn =>
      conn.setAutoCommit(false)
      try {
        migrationFiles.foreach { fileName =>
          val sqlText = new String(
            Files.readAllBytes(Paths.get("db", "migrations", fileName)),
            StandardCharsets.UTF_8
          )
          val statements = sqlText.linesIterator
            .map(line => line.replaceFirst("--.*$", ""))
            .mkString("\n")
            .split(";")
            .toVector
            .map(_.trim)
            .filter(_.nonEmpty)
          Using.resource(conn.createStatement()) { st =>
            statements.foreach(st.execute)
          }
        }
        conn.commit()
      } catch {
        case ex: Throwable =>
          conn.rollback()
          throw ex
      }
    }
  }

  private def buildPgAkkaConfig(jdbcUrl: String): com.typesafe.config.Config =
    ConfigFactory
      .parseString(
        s"""
           |akka.persistence {
           |  journal.plugin = "jdbc-journal"
           |  snapshot-store.plugin = "jdbc-snapshot-store"
           |}
           |jdbc-read-journal.refresh-interval = 40ms
           |akka-persistence-jdbc.shared-databases.slick {
           |  profile = "slick.jdbc.PostgresProfile$$"
           |  db {
           |    url = "$jdbcUrl"
           |    user = "${pgContainer.getUsername}"
           |    password = "${pgContainer.getPassword}"
           |    driver = "org.postgresql.Driver"
           |    numThreads = 4
           |    maxConnections = 4
           |    minConnections = 1
           |    connectionPool = "HikariCP"
           |  }
           |}
           |monarch.readside.jdbc {
           |  dialect = "postgresql"
           |  schema = "$ReadSideSchema"
           |  url = "$jdbcUrl"
           |  user = "${pgContainer.getUsername}"
           |  password = "${pgContainer.getPassword}"
           |  projectionPoolMaxSize = 4
           |  queryPoolMaxSize = 8
           |}
           |akka.projection.jdbc {
           |  dialect = "postgres-dialect"
           |  blocking-jdbc-dispatcher.thread-pool-executor.fixed-pool-size = 4
           |  offset-store {
           |    schema = "$ReadSideSchema"
           |    table = "akka_projection_offset_store"
           |    management-table = "akka_projection_management"
           |    use-lowercase-schema = true
           |  }
           |}
           |""".stripMargin
      )
      .withFallback(ConfigFactory.load("jdbc-persistence-reference.conf"))
      .withFallback(ConfigFactory.load())

  private def openPgPool(jdbcUrl: String, maxSize: Int, poolName: String): HikariDataSource = {
    val hc = new HikariConfig()
    hc.setJdbcUrl(jdbcUrl)
    hc.setUsername(pgContainer.getUsername)
    hc.setPassword(pgContainer.getPassword)
    hc.setDriverClassName("org.postgresql.Driver")
    hc.setMaximumPoolSize(maxSize)
    hc.setMinimumIdle(1)
    hc.setPoolName(poolName)
    hc.setConnectionInitSql(s"SET search_path TO $ReadSideSchema, public")
    new HikariDataSource(hc)
  }

  private def pollUntil(deadlineNanos: Long)(cond: => Boolean): Boolean = {
    var ok = cond
    while (!ok && System.nanoTime() < deadlineNanos) {
      Thread.sleep(50L)
      ok = cond
    }
    ok
  }

  test(
    "PG 16 W2b4-05: real CustodyPool + DeliveryTransfer + CustodyReBatch Protobuf journal -> single-slot projection & repeatable rebuild"
  ) {
    val dbName = "monarch_pg_custody_readside"
    val jdbcUrl = createIsolatedDatabase(dbName)
    runPreProvisionMigrations(jdbcUrl)

    val settings = ReadSideProjectionSettings
      .create(30, 50, 5000, 100, jdbcPoolMaxSize = 2, jdbcDialect = JdbcSqlDialect.Postgres)
      .fold(e => fail(s"$e"), identity)
    val projectionDs = openPgPool(jdbcUrl, maxSize = 2, poolName = "pg-custody-proj")
    val queryDs = openPgPool(jdbcUrl, maxSize = 4, poolName = "pg-custody-query")
    val projStore =
      JdbcReadSideStore.open(projectionDs, settings, autoCreateTables = false).fold(e => fail(s"$e"), identity)
    val queryStore =
      JdbcReadSideStore.open(queryDs, settings, autoCreateTables = false).fold(e => fail(s"$e"), identity)
    val testKit = ActorTestKit("pg-custody-readside-kit", buildPgAkkaConfig(jdbcUrl))

    try {
      val areaId = AreaId("area-pg-custody")
      val woId = WorkOrderId("wo-pg-custody")
      val origLotId = OriginalLotId("orig-pg-custody")
      val lotId = LotId("lot-pg-custody")
      val pb1 = ProcessBatchId("pb-pg-custody-1")
      val pb2 = ProcessBatchId("pb-pg-custody-2")
      val pbTarget = ProcessBatchId("pb-pg-custody-target")
      val poolId = CustodyPoolId("pool-pg-01")
      val partId = CustodyPartitionId("part-pg-a")
      val slotId = CustodySlotId("slot-pg-01")
      val resId = CustodyReservationId("res-pg-01")
      val entryId = CustodyEntryId("ent-pg-01")
      val xferId = TransferId("xfer-pg-01")
      val rbId = ReBatchId("rebatch-pg-01")
      val actorCtx = ControlActorContext("op-pg-custody", ControlPlaneRole.ControlOperator, "pg-custody-init")

      val poolSettings =
        CustodyPoolSettings.create(30.seconds, 5.minutes, 15.minutes, 50, 2).fold(e => fail(s"$e"), identity)
      val xferSettings =
        DeliveryTransferSettings.create(10.seconds, 10.seconds, 2L, 50, 2).fold(e => fail(s"$e"), identity)
      val rbSettings = CustodyReBatchSettings.create(10.seconds, 5.seconds, 50, 2).fold(e => fail(s"$e"), identity)

      val poolActor = testKit.spawn(
        CustodyPool(poolId, poolSettings, () => Instant.ofEpochMilli(BaseTs + 10L), autoArmTimers = false)
      )
      val xferActor = testKit.spawn(
        DeliveryTransfer(xferId, xferSettings, clock = () => Instant.ofEpochMilli(BaseTs + 20L), autoArmTimers = false)
      )
      val rbActor = testKit.spawn(
        CustodyReBatch(rbId, rbSettings, clock = () => Instant.ofEpochMilli(BaseTs + 30L), autoArmTimers = false)
      )

      val poolProbe = testKit.createTestProbe[Either[RejectCode, WriteCustodyPoolView]]()
      poolActor ! CustodyPoolCommand.InitializePoolCommand(
        poolId,
        CustodyZoneKind.AreaOutputName,
        Some(areaId),
        4L,
        40L,
        Map(partId -> CustodyPartitionCap(2L, 20L)),
        actorCtx,
        poolProbe.ref
      )
      assert(poolProbe.receiveMessage(10.seconds).map(_.poolPhase) == Right(CustodyPoolPhaseNames.Active))

      poolActor ! CustodyPoolCommand.ReserveSlotCommand(
        poolId,
        slotId,
        partId,
        resId,
        pb1,
        woId,
        lotId,
        origLotId,
        10L,
        5000L,
        Some(60000L),
        duplicateCustodyElsewhere = false,
        poolProbe.ref
      )
      assert(poolProbe.receiveMessage(10.seconds).map(_.reservedItems) == Right(10L))

      poolActor ! CustodyPoolCommand.ConfirmDepositCommand(
        poolId,
        slotId,
        entryId,
        resId,
        pb1,
        CustodyKey("ck-pg"),
        10L,
        5000L,
        duplicateCustodyElsewhere = false,
        poolProbe.ref
      )
      assert(poolProbe.receiveMessage(10.seconds).map(_.occupiedItems) == Right(10L))

      val xferProbe = testKit.createTestProbe[Either[RejectCode, WriteDeliveryTransferView]]()
      xferActor ! DeliveryTransferCommand.PlanTransferCommand(
        xferId,
        pb2,
        woId,
        lotId,
        CustodyLocationRef("eq-pg-1"),
        CustodyLocationRef("pool-pg-02"),
        Some(DestinationReservationProof(CustodyReservationId("res-pg-02"), BaseTs + 60000L)),
        6L,
        3000L,
        Some(ConveyanceUnitId("agv-pg-1")),
        xferProbe.ref
      )
      assert(xferProbe.receiveMessage(10.seconds).map(_.custodyStage) == Right(DeliveryTransferStageNames.Planned))

      val rbProbe = testKit.createTestProbe[Either[RejectCode, WriteCustodyReBatchView]]()
      rbActor ! CustodyReBatchCommand.InitiateReBatchCommand(
        rbId,
        woId,
        lotId,
        Vector(ReBatchSourceSpec(poolId, slotId, entryId, pb1, woId, lotId, 10L, 5000L)),
        Vector(ReBatchTargetSpec(CustodyPoolId("pool-pg-02"), pbTarget, woId, lotId, 10L, 5000L)),
        rbProbe.ref
      )
      assert(rbProbe.receiveMessage(10.seconds).map(_.reBatchPhase) == Right(CustodyReBatchPhaseNames.LockingSources))

      val projection = MonarchJdbcProjection.exactlyOnce(testKit.system, projectionDs, projStore)
      val liveActor = testKit.spawn(ProjectionBehavior(projection), "pg-custody-live")
      assert(
        pollUntil(System.nanoTime() + 15.seconds.toNanos) {
          queryStore.loadState().fold(e => fail(s"Unexpected PG store error during poll: $e"), _.lastGlobalSeq == 5L)
        }
      )

      val beforeRebuild = queryStore.loadState().fold(e => fail(s"$e"), s => s)
      assert(beforeRebuild.custodyPools(poolId).occupiedItems == 10L)
      assert(beforeRebuild.custodyPools(poolId).occupiedAmountMinor == 5000L)
      assert(beforeRebuild.deliveryTransfers(xferId).custodyStage == DeliveryTransferStageNames.Planned)
      assert(beforeRebuild.custodyReBatches(rbId).reBatchPhase == CustodyReBatchPhaseNames.LockingSources)
      assert(SpatialConservationValidator.computeSummary(beforeRebuild).custodyPoolItems == 10L)
      testKit.stop(liveActor)

      // Repeatable single-slot rebuild on PG 16 produces 100% identical custody/transfer/rebatch views
      val _ = projStore.beginRebuild("op-pg-sre", "pg-custody-rebuild").fold(e => fail(s"$e"), s => s)
      assert(
        Await.result(MonarchJdbcProjection.clearStoppedOffset(testKit.system, projectionDs), 10.seconds) == akka.Done
      )
      val rebActor = testKit.spawn(ProjectionBehavior(projection), "pg-custody-rebuild")
      try {
        assert(
          pollUntil(System.nanoTime() + 15.seconds.toNanos) {
            queryStore.loadState().fold(e => fail(s"Unexpected PG store error during poll: $e"), _.lastGlobalSeq == 5L)
          }
        )
        assert(projStore.verifyRebuildState() == Right(true))
        assert(projStore.completeRebuild(replayVerified = true).map(_.lifecycle) == Right(ProjectionLifecycle.Running))
        val afterRebuild = queryStore.loadState().fold(e => fail(s"$e"), s => s)
        assert(afterRebuild.custodyPools == beforeRebuild.custodyPools)
        assert(afterRebuild.deliveryTransfers == beforeRebuild.deliveryTransfers)
        assert(afterRebuild.custodyReBatches == beforeRebuild.custodyReBatches)
      } finally testKit.stop(rebActor)
    } finally {
      testKit.shutdownTestKit()
      queryStore.close()
      projStore.close()
      queryDs.close()
      projectionDs.close()
    }
  }
}

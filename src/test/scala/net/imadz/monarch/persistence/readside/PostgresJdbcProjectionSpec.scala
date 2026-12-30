package net.imadz.monarch.persistence.readside

import akka.actor.testkit.typed.scaladsl.ActorTestKit
import akka.projection.ProjectionBehavior
import com.typesafe.config.ConfigFactory
import com.zaxxer.hikari.{HikariConfig, HikariDataSource}
import net.imadz.monarch.domain._
import net.imadz.monarch.persistence.controlplane._
import net.imadz.monarch.persistence.controlplane.ControlPlaneCommand._
import net.imadz.monarch.persistence.equipment._
import net.imadz.monarch.persistence.equipment.EquipmentHostCommand._
import net.imadz.monarch.persistence.equipment.EquipmentManagerCommand._
import net.imadz.monarch.persistence.lot._
import net.imadz.monarch.persistence.workorder._
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funsuite.AnyFunSuite
import org.testcontainers.containers.PostgreSQLContainer
import org.testcontainers.utility.DockerImageName

import java.nio.charset.StandardCharsets
import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Paths}
import java.sql.DriverManager
import java.time.Instant
import java.util.concurrent.{CountDownLatch, TimeUnit}
import java.util.concurrent.atomic.AtomicBoolean
import scala.concurrent.{Await, ExecutionContext, Future}
import scala.concurrent.duration._
import scala.util.Using

/** Real PostgreSQL 16 (Testcontainers) end-to-end & negative-probe suite (`postgres-journal-prompt` Step 4):
  *   - All 5 write-side actors (`ControlPlaneActor`, `WorkOrderEntity`, `LotEntity`, `EquipmentManager`,
  *     `EquipmentHost`) persist Protobuf events into `monarch_journal`.
  *   - Pre-provisions schemas via `db/migrations/001..004` (ZERO startup auto-DDL, `autoCreateTables = false`).
  *   - Isolated PostgreSQL database per test case with dual schemas (`monarch_journal` vs `monarch_readside`) and
  *     separate Slick journal pool / projection HikariCP pool / read-query HikariCP pool.
  *   - Negative Probe 1: Mid-TX handler failure rolls back BOTH `monarch_rs_*` and `akka_projection_offset_store`
  *     atomically via Akka `JdbcSessionUtil` + `HandlerRecoveryStrategy.fail`; `Halted` projection NEVER advances
  *     offset.
  *   - Acceptance Probe 2: Repeatable single-slot rebuild via `beginRebuild` + official
  *     `ProjectionManagement.clearOffset` + replay + `completeRebuild` produces 100% identical full state across 2
  *     consecutive cycles (Barry 2026-12-27).
  */
private object PostgresJdbcProjectionSpec {
  final case class CanonicalFixture(
      woId: WorkOrderId,
      origLotId: OriginalLotId,
      lotId: LotId,
      areaId: AreaId,
      eqId: EquipmentId,
      eabId: EquipmentAreaBatchId,
      areaCap: Capacity,
      pb1: ProcessBatchId,
      pb2: ProcessBatchId,
      cpRef: akka.actor.typed.ActorRef[ControlPlaneCommand]
  )
}

final class PostgresJdbcProjectionSpec extends AnyFunSuite with BeforeAndAfterAll {
  import PostgresJdbcProjectionSpec.CanonicalFixture

  private val BaseTs: Long = 1700000000000L
  private val JournalSchema: String = "monarch_journal"
  private val ReadSideSchema: String = "monarch_readside"

  private val codecSettings: PayloadCodecSettings =
    PayloadCodecSettings.create(4096).fold(e => fail(s"$e"), identity)

  private final class StringPayloadCodec(override val codecTypeId: String)
      extends BoundedPayloadCodec[String](codecSettings) {
    override val currentSchemaVersion: Int = 1
    override val minReadableSchemaVersion: Int = 1
    override protected def encodePayload(value: String): Either[RejectCode, Array[Byte]] =
      Right(value.getBytes(UTF_8))
    override protected def decodePayload(schemaVersion: Int, bytes: Array[Byte]): Either[RejectCode, String] =
      Right(new String(bytes, UTF_8))
  }

  private val noopBehavior: EquipmentBehavior[String, String] = new EquipmentBehavior[String, String] {
    override val capabilities: Set[LifecycleCommandKind] = LifecycleCommandKind.all
    override def prepare(in: String): Future[Either[RejectCode, Unit]] = Future.successful(Right(()))
    override def start(in: String, report: Report): Future[Either[RejectCode, Option[ExternalTicketRef]]] =
      Future.successful(Right(Some(ExternalTicketRef("tkt-pg-1"))))
    override def pause(): Future[Either[RejectCode, Unit]] = Future.successful(Right(()))
    override def resume(): Future[Either[RejectCode, Unit]] = Future.successful(Right(()))
    override def gracefulStop(): Future[Either[RejectCode, Unit]] = Future.successful(Right(()))
    override def abort(): Future[Either[RejectCode, Unit]] = Future.successful(Right(()))
    override def onPassivate(): Future[Either[RejectCode, Unit]] = Future.successful(Right(()))
    override def onRecoveryCompleted(ctx: RecoveryContext[String]): Future[Either[RejectCode, Unit]] =
      Future.successful(Right(()))
  }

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
      .withFallback(ConfigFactory.load())

  private def openPgPool(jdbcUrl: String, maxSize: Int, poolName: String): HikariDataSource = {
    val cfg = new HikariConfig()
    cfg.setPoolName(poolName)
    cfg.setJdbcUrl(jdbcUrl)
    cfg.setUsername(pgContainer.getUsername)
    cfg.setPassword(pgContainer.getPassword)
    cfg.setDriverClassName(JdbcSqlDialect.Postgres.jdbcDriverClass)
    cfg.setSchema(ReadSideSchema)
    cfg.setMaximumPoolSize(maxSize)
    cfg.setConnectionTimeout(5000L)
    new HikariDataSource(cfg)
  }

  private def queryPgOffset(ds: HikariDataSource): Option[Long] = {
    val projKey = MonarchJdbcProjection.projectionId().key
    Using.resource(ds.getConnection()) { conn =>
      Using.resource(
        conn.prepareStatement(
          s"SELECT current_offset FROM $ReadSideSchema.akka_projection_offset_store WHERE projection_name = ? AND projection_key = ?"
        )
      ) { ps =>
        ps.setString(1, MonarchJdbcProjection.DefaultProjectionName)
        ps.setString(2, projKey)
        Using.resource(ps.executeQuery()) { rs =>
          if (rs.next()) Some(rs.getString(1).toLong) else None
        }
      }
    }
  }

  private def queryPgTaggedCount(jdbcUrl: String): Int =
    Using.resource(DriverManager.getConnection(jdbcUrl, pgContainer.getUsername, pgContainer.getPassword)) { conn =>
      Using.resource(conn.createStatement()) { st =>
        Using.resource(
          st.executeQuery(s"SELECT COUNT(*) FROM $JournalSchema.event_tag WHERE tag = 'monarch-readside'")
        ) { rs =>
          if (rs.next()) rs.getInt(1) else 0
        }
      }
    }

  @annotation.tailrec
  private def pollUntil(deadlineNanos: Long)(cond: => Boolean): Boolean =
    if (cond) true
    else if (System.nanoTime() >= deadlineNanos) false
    else {
      Thread.sleep(50L)
      pollUntil(deadlineNanos)(cond)
    }

  /** Persists 15 real Protobuf events across ALL 5 write-side actors (ControlPlane, WorkOrder, Lot, EquipmentManager,
    * EquipmentHost with GenSync + Prepare + Start).
    */
  private def emitCanonical15Events(testKit: ActorTestKit, suffix: String): CanonicalFixture = {
    val woId = WorkOrderId(s"wo-pg-$suffix")
    val origLotId = OriginalLotId(s"lot-orig-pg-$suffix")
    val lotId = LotId(s"lot-pg-$suffix")
    val areaId = AreaId(s"area-pg-$suffix")
    val eqId = EquipmentId(s"eq-pg-$suffix")
    val nodeA = NodeId("node-a")
    val pb1 = ProcessBatchId(s"pb-pg-1-$suffix")
    val pb2 = ProcessBatchId(s"pb-pg-2-$suffix")
    val execTok = ExecutionTokenId(s"et-pg-$suffix")
    val cpId = ReadSideConstants.ControlPlaneSingletonId
    val baseInstant = Instant.ofEpochMilli(BaseTs)
    val fixedClock: () => Instant = () => baseInstant

    val (signer, pubEntry) = JcaAsymmetricProof.generateEcdsaP256("cp-pg", "k1").fold(e => fail(s"$e"), identity)
    val verifier = new KeyRingProofVerifier("cp-pg", Vector(pubEntry))

    val cpSettings = ControlPlaneSettings
      .create(30.seconds, 5.minutes, 10.seconds, 60.seconds, 15.minutes, 60.minutes, 4, 50, 100, 2)
      .fold(e => fail(s"$e"), identity)
    val cpRef = testKit.spawn(
      ControlPlaneActor(cpId, signer, cpSettings, ControlPlaneCallbacks(), fixedClock),
      s"cp-$suffix"
    )
    val cpAdmin = ControlActorContext("op-pg-admin", ControlPlaneRole.ControlAdmin, "pg-e2e-rotation")
    val rotProbe = testKit.createTestProbe[Either[RejectCode, UpdateAuthoritativeGeneration]]()
    cpRef ! InitiateRotationCommand(RotationScope.SystemScope, Set(areaId), None, cpAdmin, rotProbe.ref)
    val rotCmd = rotProbe.receiveMessage(10.seconds).fold(e => fail(s"$e"), identity)
    assert(rotCmd.newGeneration == 2L)

    val ackProbe = testKit.createTestProbe[Either[RejectCode, AreaAckResult]]()
    cpRef ! RecordAreaAckCommand(areaId, 2L, ackProbe.ref)
    assert(ackProbe.receiveMessage(10.seconds).fold(e => fail(s"$e"), _.committed))

    val conwip = WorkOrderConwipLimit.create(100L, Some(65536L)).fold(e => fail(s"$e"), identity)
    val retPolicy = ActivationRetentionPolicy.create(60000L).fold(e => fail(s"$e"), identity)
    val woSettings = WorkOrderSettings.create(conwip, retPolicy, 100, 2).fold(e => fail(s"$e"), identity)
    val woRef = testKit.spawn(WorkOrderEntity(woId, woSettings, WorkOrderCallbacks(), fixedClock), s"wo-$suffix")
    val woProbe = testKit.createTestProbe[Either[RejectCode, WorkOrderActivationReply]]()
    woRef ! WorkOrderCommand.ActivateWorkOrderCommand(
      ActivationRequest(ActivationKey(s"ak-pg-$suffix"), woId, s"fp-pg-$suffix", None),
      None,
      Some(20L),
      Some(2000L),
      woProbe.ref
    )
    assert(woProbe.receiveMessage(10.seconds).fold(e => fail(s"$e"), _.view.phase) == ReadSideConstants.PhaseActive)

    val lotSettings =
      LotSettings.create(30.seconds, 128, EnvelopeBudget.Default, 3, 100, 2).fold(e => fail(s"$e"), identity)
    val tokProbe = testKit.createTestProbe[Either[RejectCode, IssueToken]]()
    cpRef ! IssueTokenCommand(
      LotTokenScope(woId, lotId, Some(areaId)),
      baseInstant.plusSeconds(300),
      ControlActorContext("op-pg-tok", ControlPlaneRole.ControlOperator, "issue-lot-token"),
      tokProbe.ref
    )
    val issuedToken = tokProbe.receiveMessage(10.seconds).fold(e => fail(s"$e"), _.token)
    val lotRef =
      testKit.spawn(
        LotEntity(origLotId, lotId, woId, lotSettings, verifier, LotCallbacks(), fixedClock),
        s"lot-$suffix"
      )
    val lotProbe = testKit.createTestProbe[Either[RejectCode, LotMutationReply]]()
    lotRef ! LotCommand.InitializeLotCommand(
      lotId,
      woId,
      20L,
      2000L,
      nodeA,
      execTok,
      issuedToken,
      replyTo = lotProbe.ref
    )
    assert(lotProbe.receiveMessage(10.seconds).fold(e => fail(s"$e"), _.emittedEvents) == Vector("LotInitialized"))
    lotRef ! LotCommand.DispatchProcessBatchCommand(pb1, nodeA, execTok, 10L, 1000L, replyTo = lotProbe.ref)
    assert(lotProbe.receiveMessage(10.seconds).fold(e => fail(s"$e"), _.view.inFlightItems) == 10L)
    lotRef ! LotCommand.DispatchProcessBatchCommand(pb2, nodeA, execTok, 10L, 1000L, replyTo = lotProbe.ref)
    assert(lotProbe.receiveMessage(10.seconds).fold(e => fail(s"$e"), _.view.inFlightItems) == 20L)

    val areaCap = Capacity.create(100L, 16384L, 50L, 4).fold(e => fail(s"$e"), identity)
    val mgrSettings = EquipmentManagerSettings
      .create(areaCap, GroupingPolicy.WithinWorkOrder(), 1, 2.seconds, 200.millis, 100, 2)
      .fold(e => fail(s"$e"), identity)
    val mgrRef = testKit.spawn(
      EquipmentManager[WholeBatchInput[String], String](areaId, mgrSettings, verifier, clock = fixedClock),
      s"area-$suffix"
    )
    def mkReg(pb: ProcessBatchId): AreaBatchRegistration[WholeBatchInput[String]] = {
      val manifest = BatchManifest(pb, origLotId, lotId, 10L, 1000L, Vector.empty)
      val batch = ProcessBatch[WholeBatchInput[String], String](
        pb,
        woId,
        origLotId,
        lotId,
        areaId,
        WholeBatchInput(pb.value, manifest)
      )
      AreaBatchRegistration(batch, 256L, GroupKey("g-pg-same-wo"))
    }
    val regProbe = testKit.createTestProbe[Either[RejectCode, EquipmentManagerView]]()
    mgrRef ! RegisterBatchCommand(mkReg(pb1), eqId, regProbe.ref)
    assert(regProbe.receiveMessage(10.seconds).fold(e => fail(s"$e"), _.usedItems) == 10L)
    mgrRef ! RegisterBatchCommand(mkReg(pb2), eqId, regProbe.ref)
    assert(regProbe.receiveMessage(10.seconds).fold(e => fail(s"$e"), _.usedItems) == 20L)
    val pullProbe = testKit.createTestProbe[Either[RejectCode, AreaPullResult]]()
    mgrRef ! PullBatchCommand(eqId, true, None, pullProbe.ref)
    val pulled = pullProbe.receiveMessage(10.seconds).fold(e => fail(s"$e"), identity)
    assert(pulled.grouped && pulled.batches.map(_.processBatchId) == Vector(pb1, pb2))

    // 5th write-side aggregate: EquipmentHost (GenSync + Prepare + Start = 5 real Protobuf events!)
    val hostSettings = EquipmentHostSettings
      .create(codecSettings, 5.minutes, 5.minutes, 50.millis, 2, None, 100, 2)
      .fold(e => fail(s"$e"), identity)
    val hostRef = testKit.spawn(
      EquipmentHost[String, String](
        eqId,
        areaId,
        noopBehavior,
        new StringPayloadCodec("pg.host.in"),
        new StringPayloadCodec("pg.host.fb"),
        verifier,
        hostSettings,
        clock = fixedClock
      ),
      s"host-$suffix"
    )
    val hostGenProbe = testKit.createTestProbe[Either[RejectCode, GenerationUpdateAck]]()
    hostRef ! ApplyGenerationUpdate(rotCmd, hostGenProbe.ref)
    assert(hostGenProbe.receiveMessage(10.seconds) == Right(GenerationUpdateAck(eqId, RotationScope.SystemScope, 2L)))

    val hostCmdProbe = testKit.createTestProbe[HostCommandReply]()
    hostRef ! PrepareCommand(
      woId,
      lotId,
      pb1,
      nodeA,
      pulled.equipmentAreaBatchId,
      "pg-batch-in",
      issuedToken,
      hostCmdProbe.ref
    )
    assert(hostCmdProbe.receiveMessage(10.seconds) == HostCommandReply.TransitionCompleted(EquipmentState.Ready))
    hostRef ! StartCommand(issuedToken, hostCmdProbe.ref)
    assert(hostCmdProbe.receiveMessage(10.seconds) == HostCommandReply.TransitionCompleted(EquipmentState.Running))

    CanonicalFixture(woId, origLotId, lotId, areaId, eqId, pulled.equipmentAreaBatchId, areaCap, pb1, pb2, cpRef)
  }

  test(
    "PostgreSQL 16 dual-schema (monarch_journal / monarch_readside) pre-provisioned migrations E2E across all 5 aggregates + watermark parity + restart idempotency"
  ) {
    val jdbcUrl = createIsolatedDatabase("monarch_pg_e2e_1")
    runPreProvisionMigrations(jdbcUrl)

    val pgSettings = ReadSideProjectionSettings
      .create(30, 50, 5000, 50, jdbcPoolMaxSize = 4, jdbcDialect = JdbcSqlDialect.Postgres)
      .fold(e => fail(s"$e"), identity)
    val projectionDs = openPgPool(jdbcUrl, 4, "pg-proj-pool-1")
    val queryDs = openPgPool(jdbcUrl, 8, "pg-query-pool-1")
    val projStore =
      JdbcReadSideStore.open(projectionDs, pgSettings, autoCreateTables = false).fold(e => fail(s"$e"), identity)
    val queryStore =
      JdbcReadSideStore.open(queryDs, pgSettings, autoCreateTables = false).fold(e => fail(s"$e"), identity)
    val testKit = ActorTestKit("monarch-pg-e2e-1", buildPgAkkaConfig(jdbcUrl))
    try {
      val fx = emitCanonical15Events(testKit, "e1")
      assert(queryPgTaggedCount(jdbcUrl) == 15)

      val projection = MonarchJdbcProjection.exactlyOnce(
        system = testKit.system,
        dataSource = projectionDs,
        store = projStore,
        configuredAreaCapacities = Map(fx.areaId -> fx.areaCap)
      )
      val projActor = testKit.spawn(ProjectionBehavior(projection), "pg-proj-1")

      assert(
        pollUntil(System.nanoTime() + 15.seconds.toNanos) {
          queryStore.loadState().fold(_ => false, _.lastGlobalSeq == 15L)
        },
        s"PostgreSQL projection did not reach offset 15, state=${queryStore.loadState()}"
      )

      val st = queryStore.loadState().fold(e => fail(s"$e"), identity)
      assert(st.lifecycle == ProjectionLifecycle.Running)
      assert(st.lastGlobalSeq == 15L)
      assert(queryPgOffset(queryDs) == Some(15L))
      assert(
        queryStore.getWorkOrder(fx.woId).fold(e => fail(s"$e"), _.map(_.phase)) == Some(ReadSideConstants.PhaseActive)
      )
      assert(queryStore.getLot(fx.origLotId).fold(e => fail(s"$e"), _.map(_.inFlightItems)) == Some(20L))
      assert(st.controlPlane.systemGeneration == 2L)
      assert(st.areas(fx.areaId).inFlightItems == 20L)
      val pgUnit = st
        .areas(fx.areaId)
        .units
        .find(_.equipmentId == fx.eqId)
        .getOrElse(fail("Expected EquipmentHost unit row in PostgreSQL"))
      assert(pgUnit.executionState == ReadSideConstants.ExecRunning)
      assert(pgUnit.occupancyPhase == ReadSideConstants.OccOccupied)
      assert(pgUnit.activeAreaBatchId == Some(fx.eabId))
      assert(pgUnit.externalTicketRef == Some("tkt-pg-1"))
      assert(st.groupingLoadCount == 1L)
      assert(st.splitMergeEdges.head.fromIds == Vector(fx.pb1.value, fx.pb2.value))
      assert(st.splitMergeEdges.head.originalLotId == fx.origLotId)
      val (lotEdges, _) = queryStore.listBranchesByLot(fx.origLotId, 50, 0).fold(e => fail(s"$e"), identity)
      assert(lotEdges.exists(e => e.edgeKind == SplitMergeEdgeKind.GroupingLoad && e.originalLotId == fx.origLotId))
      assert(InvariantValidator.findFirstBreach(st).isEmpty)

      // Restart idempotency on real PostgreSQL
      testKit.stop(projActor)
      val restarted = testKit.spawn(ProjectionBehavior(projection), "pg-proj-1-restarted")
      Thread.sleep(300L)
      val afterRestart = queryStore.loadState().fold(e => fail(s"$e"), identity)
      assert(afterRestart.lastGlobalSeq == 15L)
      assert(queryPgOffset(queryDs) == Some(15L))
      assert(afterRestart.timeline.size == st.timeline.size)
      testKit.stop(restarted)
    } finally {
      testKit.shutdownTestKit()
      queryStore.close()
      projStore.close()
      queryDs.close()
      projectionDs.close()
    }
  }

  test(
    "Negative Probe (exactlyOnce atomic rollback + Halted non-advancement): mid-TX failure rolls back BOTH read tables & offset cleanly; Halted projection never advances offset"
  ) {
    val jdbcUrl = createIsolatedDatabase("monarch_pg_rollback_2")
    runPreProvisionMigrations(jdbcUrl)

    val pgSettings = ReadSideProjectionSettings
      .create(30, 50, 5000, 50, jdbcPoolMaxSize = 4, jdbcDialect = JdbcSqlDialect.Postgres)
      .fold(e => fail(s"$e"), identity)
    val projectionDs = openPgPool(jdbcUrl, 4, "pg-proj-pool-2")
    val queryDs = openPgPool(jdbcUrl, 8, "pg-query-pool-2")
    val projStore =
      JdbcReadSideStore.open(projectionDs, pgSettings, autoCreateTables = false).fold(e => fail(s"$e"), identity)
    val queryStore =
      JdbcReadSideStore.open(queryDs, pgSettings, autoCreateTables = false).fold(e => fail(s"$e"), identity)
    val testKit = ActorTestKit("monarch-pg-rollback-2", buildPgAkkaConfig(jdbcUrl))
    try {
      val fx = emitCanonical15Events(testKit, "e2")
      assert(queryPgTaggedCount(jdbcUrl) == 15)

      val faultTriggered = new AtomicBoolean(false)
      val failAtSeq6: (java.sql.Connection, ProjectionEnvelope) => Either[RejectCode, Unit] = { (_, env) =>
        if (env.globalSeq == 6L) {
          faultTriggered.set(true)
          Left(CoreRejectCodes.harmless(ReadSideRejectCodes.StoreFailure))
        } else Right(())
      }

      // 1. Mid-TX failure on event #6 AFTER read tables are written in Akka's JDBC connection
      val faultyProjection = MonarchJdbcProjection.exactlyOnce(
        system = testKit.system,
        dataSource = projectionDs,
        store = projStore,
        configuredAreaCapacities = Map(fx.areaId -> fx.areaCap),
        afterSaveInTx = Some(failAtSeq6)
      )
      val faultyActor = testKit.spawn(ProjectionBehavior(faultyProjection), "pg-proj-faulty")
      assert(pollUntil(System.nanoTime() + 15.seconds.toNanos)(faultTriggered.get()))
      Thread.sleep(400L)
      testKit.stop(faultyActor)

      // 2. BOTH read tables AND akka_projection_offset_store rolled back cleanly to offset 5!
      val rolledBack = queryStore.loadState().fold(e => fail(s"$e"), identity)
      assert(rolledBack.lastGlobalSeq == 5L)
      assert(queryPgOffset(queryDs) == Some(5L))
      assert(rolledBack.lots(fx.origLotId).inFlightItems == 0L)
      assert(rolledBack.lots(fx.origLotId).activeProcessBatches.isEmpty)
      assert(rolledBack.groupingLoadCount == 0L)
      assert(InvariantValidator.findFirstBreach(rolledBack).isEmpty)

      // 3. Clean restart converges #6..#15 atomically
      val cleanProjection = MonarchJdbcProjection.exactlyOnce(
        system = testKit.system,
        dataSource = projectionDs,
        store = projStore,
        configuredAreaCapacities = Map(fx.areaId -> fx.areaCap)
      )
      val cleanActor = testKit.spawn(ProjectionBehavior(cleanProjection), "pg-proj-clean-resume")
      assert(
        pollUntil(System.nanoTime() + 15.seconds.toNanos) {
          queryStore.loadState().fold(_ => false, _.lastGlobalSeq == 15L)
        }
      )
      assert(queryPgOffset(queryDs) == Some(15L))
      testKit.stop(cleanActor)

      // 4. Halted non-advancement probe on PG 16: freeze in Halted, append event #16, restart projection -> offset MUST stay at 15!
      val cur = queryStore.loadState().fold(e => fail(s"$e"), identity)
      assert(
        projStore.saveState(cur.copy(lifecycle = ProjectionLifecycle.Halted(HaltCause.InvariantViolation))) == Right(())
      )
      val tokProbe2 = testKit.createTestProbe[Either[RejectCode, IssueToken]]()
      fx.cpRef ! IssueTokenCommand(
        LotTokenScope(fx.woId, fx.lotId, Some(fx.areaId)),
        Instant.ofEpochMilli(BaseTs).plusSeconds(600),
        ControlActorContext("op-pg-tok-2", ControlPlaneRole.ControlOperator, "pg-event-16-while-halted"),
        tokProbe2.ref
      )
      val issuedPg16 = tokProbe2.receiveMessage(10.seconds).fold(e => fail(s"PG IssueToken #16 failed: $e"), identity)
      assert(issuedPg16.token.scope == LotTokenScope(fx.woId, fx.lotId, Some(fx.areaId)))
      assert(issuedPg16.token.generations.system == 2L)
      assert(queryPgTaggedCount(jdbcUrl) == 16)

      val haltedActor = testKit.spawn(ProjectionBehavior(cleanProjection), "pg-proj-halted-check")
      Thread.sleep(500L)
      assert(queryPgOffset(queryDs) == Some(15L))
      assert(queryStore.loadState().map(_.lastGlobalSeq) == Right(15L))
      assert(queryStore.loadState().map(_.lifecycle) == Right(ProjectionLifecycle.Halted(HaltCause.InvariantViolation)))
      testKit.stop(haltedActor)
    } finally {
      testKit.shutdownTestKit()
      queryStore.close()
      projStore.close()
      queryDs.close()
      projectionDs.close()
    }
  }

  test(
    "Acceptance Probe (PG 16 Single-Slot Repeatable Rebuild): 2 consecutive clearOffset rebuilds produce 100% identical full state without skipped events or halt"
  ) {
    val jdbcUrl = createIsolatedDatabase("monarch_pg_rebuild_3")
    runPreProvisionMigrations(jdbcUrl)

    val pgSettings = ReadSideProjectionSettings
      .create(30, 50, 5000, 50, jdbcPoolMaxSize = 4, jdbcDialect = JdbcSqlDialect.Postgres)
      .fold(e => fail(s"$e"), identity)
    val projectionDs = openPgPool(jdbcUrl, 4, "pg-proj-pool-3")
    val queryDs = openPgPool(jdbcUrl, 8, "pg-query-pool-3")
    val projStore =
      JdbcReadSideStore.open(projectionDs, pgSettings, autoCreateTables = false).fold(e => fail(s"$e"), identity)
    val queryStore =
      JdbcReadSideStore.open(queryDs, pgSettings, autoCreateTables = false).fold(e => fail(s"$e"), identity)
    val testKit = ActorTestKit("monarch-pg-rebuild-3", buildPgAkkaConfig(jdbcUrl))
    try {
      val fx = emitCanonical15Events(testKit, "e3")
      val projection = MonarchJdbcProjection.exactlyOnce(
        system = testKit.system,
        dataSource = projectionDs,
        store = projStore,
        configuredAreaCapacities = Map(fx.areaId -> fx.areaCap)
      )
      val liveActor = testKit.spawn(ProjectionBehavior(projection), "pg-proj-3-live")
      assert(
        pollUntil(System.nanoTime() + 15.seconds.toNanos) {
          queryStore.loadState().fold(_ => false, _.lastGlobalSeq == 15L)
        }
      )
      // Emit event #16 before stopping for 2 consecutive single-slot rebuild cycles
      val tokProbe2 = testKit.createTestProbe[Either[RejectCode, IssueToken]]()
      fx.cpRef ! IssueTokenCommand(
        LotTokenScope(fx.woId, fx.lotId, Some(fx.areaId)),
        Instant.ofEpochMilli(BaseTs).plusSeconds(600),
        ControlActorContext("op-pg-c2", ControlPlaneRole.ControlOperator, "pg-event-16"),
        tokProbe2.ref
      )
      val issuedPgC2 =
        tokProbe2.receiveMessage(10.seconds).fold(e => fail(s"PG IssueToken #16 failed: $e"), identity)
      assert(issuedPgC2.token.scope == LotTokenScope(fx.woId, fx.lotId, Some(fx.areaId)))
      assert(issuedPgC2.token.generations.system == 2L)
      assert(
        pollUntil(System.nanoTime() + 15.seconds.toNanos) {
          queryStore.loadState().fold(_ => false, _.lastGlobalSeq == 16L)
        }
      )
      val baselineState = queryStore.loadState().fold(e => fail(s"$e"), identity)
      testKit.stop(liveActor)

      // Execute TWO CONSECUTIVE single-slot rebuilds on real PostgreSQL 16 (zero skipped events, zero halt)
      val rebuiltStates = (1 to 2).map { cycle =>
        val started = projStore.beginRebuild("op-pg-sre", s"pg-single-rebuild-c$cycle").fold(e => fail(s"$e"), identity)
        assert(started.lifecycle == ProjectionLifecycle.Rebuilding(None, "op-pg-sre", s"pg-single-rebuild-c$cycle"))
        assert(queryStore.servingStatus() == Right(ReadSideServingStatus(started.lifecycle, 0L)))
        assert(queryStore.listWorkOrders(10, 0) == Right(Vector.empty))

        val cleared = Await.result(MonarchJdbcProjection.clearStoppedOffset(testKit.system, projectionDs), 10.seconds)
        assert(cleared == akka.Done)
        assert(queryPgOffset(queryDs) == None)

        val rebActor = testKit.spawn(ProjectionBehavior(projection), s"pg-proj-3-rebuild-c$cycle")
        try {
          assert(
            pollUntil(System.nanoTime() + 15.seconds.toNanos) {
              queryStore.loadState().fold(_ => false, _.lastGlobalSeq == 16L)
            },
            s"PG Cycle $cycle rebuild did not reach 16, state=${queryStore.loadState()}"
          )
          assert(projStore.verifyRebuildState() == Right(true))
          val done = projStore.completeRebuild(replayVerified = true).fold(e => fail(s"$e"), identity)
          assert(done.lifecycle == ProjectionLifecycle.Running)
          val full = queryStore.loadState().fold(e => fail(s"$e"), identity)
          assert(full.lastGlobalSeq == 16L)
          assert(queryPgOffset(queryDs) == Some(16L))
          assert(InvariantValidator.findFirstBreach(full).isEmpty)
          full
        } finally testKit.stop(rebActor)
      }
      assert(rebuiltStates(0) == baselineState.copy(journalCursor = rebuiltStates(0).journalCursor))
      assert(rebuiltStates(0) == rebuiltStates(1))
    } finally {
      testKit.shutdownTestKit()
      queryStore.close()
      projStore.close()
      queryDs.close()
      projectionDs.close()
    }
  }

  test(
    "Negative Probe (Defect 3, 5 & 6 on PG 16): poolMaxSize=1 HaltAndRollback avoids deadlock & persists I-3 violation without advancing offset; concurrent pruneTimelineOlderThan never resurrects rows"
  ) {
    val jdbcUrl = createIsolatedDatabase("monarch_pg_pool1_4")
    runPreProvisionMigrations(jdbcUrl)

    val pgSettings1 = ReadSideProjectionSettings
      .create(30, 50, 2000, 50, jdbcPoolMaxSize = 1, jdbcDialect = JdbcSqlDialect.Postgres)
      .fold(e => fail(s"$e"), identity)
    // Strictly 1 connection in PostgreSQL projection pool (Defect 3 counterexample!)
    val projectionDs1 = openPgPool(jdbcUrl, 1, "pg-proj-pool1-4")
    val queryDs = openPgPool(jdbcUrl, 4, "pg-query-pool-4")
    val projStore1 =
      JdbcReadSideStore.open(projectionDs1, pgSettings1, autoCreateTables = false).fold(e => fail(s"$e"), identity)
    val queryStore =
      JdbcReadSideStore.open(queryDs, pgSettings1, autoCreateTables = false).fold(e => fail(s"$e"), identity)
    val testKit = ActorTestKit(
      "monarch-pg-pool1-4",
      ConfigFactory
        .parseString("akka.projection.jdbc.blocking-jdbc-dispatcher.thread-pool-executor.fixed-pool-size = 1")
        .withFallback(buildPgAkkaConfig(jdbcUrl))
    )
    try {
      val woId = WorkOrderId("wo-pg-p1")
      val origLotId = OriginalLotId("lot-orig-pg-p1")
      val lotId = LotId("lot-pg-p1")
      val areaId = AreaId("area-unseeded-pg-p1")
      val eqId = EquipmentId("eq-pg-p1")
      val pb1 = ProcessBatchId("pb-pg-p1")
      val baseInstant = Instant.ofEpochMilli(BaseTs)
      val (signer, pubEntry) = JcaAsymmetricProof.generateEcdsaP256("cp-pg-p1", "k1").fold(e => fail(s"$e"), identity)
      val verifier = new KeyRingProofVerifier("cp-pg-p1", Vector(pubEntry))

      val cpSettings = ControlPlaneSettings
        .create(30.seconds, 5.minutes, 10.seconds, 60.seconds, 15.minutes, 60.minutes, 4, 50, 100, 2)
        .fold(e => fail(s"$e"), identity)
      val cpRef = testKit.spawn(
        ControlPlaneActor(
          ReadSideConstants.ControlPlaneSingletonId,
          signer,
          cpSettings,
          ControlPlaneCallbacks(),
          () => baseInstant
        ),
        "cp-pg-p1"
      )
      val tokProbe = testKit.createTestProbe[Either[RejectCode, IssueToken]]()
      cpRef ! IssueTokenCommand(
        LotTokenScope(woId, lotId, Some(areaId)),
        baseInstant.plusSeconds(300),
        ControlActorContext("op-pg-p1", ControlPlaneRole.ControlOperator, "pg-p1-ok"),
        tokProbe.ref
      )
      val issuedPgP1 = tokProbe.receiveMessage(10.seconds).fold(e => fail(s"PG pool1 IssueToken failed: $e"), identity)
      assert(issuedPgP1.token.scope == LotTokenScope(woId, lotId, Some(areaId)))
      assert(issuedPgP1.token.generations == TokenGenerations(1L, 1L, 1L, 1L))

      val areaCap = Capacity.create(100L, 16384L, 50L, 4).fold(e => fail(s"$e"), identity)
      val mgrSettings = EquipmentManagerSettings
        .create(areaCap, GroupingPolicy.WithinWorkOrder(), 1, 2.seconds, 200.millis, 100, 2)
        .fold(e => fail(s"$e"), identity)
      val mgrRef = testKit.spawn(
        EquipmentManager[WholeBatchInput[String], String](areaId, mgrSettings, verifier, clock = () => baseInstant),
        "area-pg-p1"
      )
      val regProbe = testKit.createTestProbe[Either[RejectCode, EquipmentManagerView]]()
      val manifest = BatchManifest(pb1, origLotId, lotId, 10L, 1000L, Vector.empty)
      val batch = ProcessBatch[WholeBatchInput[String], String](
        pb1,
        woId,
        origLotId,
        lotId,
        areaId,
        WholeBatchInput("pg-p1", manifest)
      )
      mgrRef ! RegisterBatchCommand(AreaBatchRegistration(batch, 256L, GroupKey("g1")), eqId, regProbe.ref)
      val regViewPg =
        regProbe.receiveMessage(10.seconds).fold(e => fail(s"PG pool1 RegisterBatch failed: $e"), identity)
      assert(regViewPg.queuedCount == 1 && regViewPg.usedItems == 10L)

      val proj1 = MonarchJdbcProjection.exactlyOnce(
        system = testKit.system,
        dataSource = projectionDs1,
        store = projStore1,
        configuredAreaCapacities = Map.empty
      )
      val actor1 = testKit.spawn(ProjectionBehavior(proj1), "pg-proj-pool1-halt")
      assert(
        pollUntil(System.nanoTime() + 15.seconds.toNanos) {
          queryStore
            .loadState()
            .fold(_ => false, st => st.lifecycle == ProjectionLifecycle.Halted(HaltCause.InvariantViolation))
        },
        s"PG poolMaxSize=1 HaltAndRollback did not persist Halted(I-3), state=${queryStore.loadState()}"
      )
      val halted = queryStore.loadState().fold(e => fail(s"$e"), identity)
      assert(halted.lastGlobalSeq == 1L)
      assert(queryPgOffset(queryDs) == Some(1L))
      assert(halted.violations.size == 1)
      assert(halted.violations.head.invariantCode == ReadSideConstants.InvariantI3)
      assert(halted.violations.head.globalSeq == 2L)
      assert(halted.timeline.size == 1)
      testKit.stop(actor1)

      // Concurrent pruneTimelineOlderThan race on PostgreSQL 16 (Defect 6)
      val oldTs = BaseTs - (40L * ReadSideConstants.MillisPerDay)
      val freshTs = BaseTs - (2L * ReadSideConstants.MillisPerDay)
      val tl1 = TimelineView(
        1L,
        oldTs,
        "corr-pg",
        TimelineLane.Control,
        AggregateKind.ControlPlaneName,
        ReadSideConstants.ControlPlaneSingletonId,
        P0EventRegistry.CpTokenIssuedAudit,
        "old",
        None,
        None,
        None,
        None,
        None,
        None,
        None,
        None
      )
      val tl2 = tl1.copy(globalSeq = 2L, occurredAtMillis = freshTs, summary = "fresh")
      assert(
        projStore1.saveState(ReadSideProjectionState(lastGlobalSeq = 2L, timeline = Vector(tl1, tl2))) == Right(())
      )
      Using.resource(projectionDs1.getConnection()) { connA =>
        connA.setAutoCommit(false)
        val loadedFold = projStore1.loadFoldStateInConnection(connA).fold(e => fail(s"$e"), identity)
        assert(queryStore.pruneTimelineOlderThan(BaseTs - (10L * ReadSideConstants.MillisPerDay)) == Right(1))
        val tl3 = tl1.copy(globalSeq = 3L, occurredAtMillis = BaseTs, summary = "new-3")
        assert(
          projStore1.saveFoldedEventInConnection(connA, loadedFold.copy(lastGlobalSeq = 3L), Vector(tl3)) == Right(())
        )
        connA.commit()
      }
      assert(queryStore.loadState().fold(e => fail(s"$e"), _.timeline.map(_.globalSeq)) == Vector(2L, 3L))
    } finally {
      testKit.shutdownTestKit()
      queryStore.close()
      projStore1.close()
      queryDs.close()
      projectionDs1.close()
    }
  }

  test(
    "Negative Probe (PG 16 READ COMMITTED): loadFoldStateInConnection FOR UPDATE serializes against beginRebuild without lost update"
  ) {
    val jdbcUrl = createIsolatedDatabase("monarch_pg_rc_race_5")
    runPreProvisionMigrations(jdbcUrl)

    val pgSettings = ReadSideProjectionSettings
      .create(30, 50, 5000, 50, jdbcPoolMaxSize = 4, jdbcDialect = JdbcSqlDialect.Postgres)
      .fold(e => fail(s"$e"), identity)
    val projectionDs = openPgPool(jdbcUrl, 4, "pg-proj-pool-5")
    val opsDs = openPgPool(jdbcUrl, 4, "pg-ops-pool-5")
    val projStore =
      JdbcReadSideStore.open(projectionDs, pgSettings, autoCreateTables = false).fold(e => fail(s"$e"), identity)
    val opsStore =
      JdbcReadSideStore.open(opsDs, pgSettings, autoCreateTables = false).fold(e => fail(s"$e"), identity)
    val testKit = ActorTestKit("monarch-pg-rc-race-5", buildPgAkkaConfig(jdbcUrl))
    try {
      val fx = emitCanonical15Events(testKit, "e5")
      val projection = MonarchJdbcProjection.exactlyOnce(
        system = testKit.system,
        dataSource = projectionDs,
        store = projStore,
        configuredAreaCapacities = Map(fx.areaId -> fx.areaCap)
      )
      val projActor = testKit.spawn(ProjectionBehavior(projection), "pg-proj-5-live")
      assert(
        pollUntil(System.nanoTime() + 15.seconds.toNanos) {
          opsStore.loadState().fold(_ => false, _.lastGlobalSeq == 15L)
        }
      )
      testKit.stop(projActor)

      // Sub-probe A (PG 16 READ COMMITTED EPQ proof): TX1 holds FOR UPDATE and commits Halted(InvariantViolation)
      // while TX2 concurrently runs beginRebuild -> in-place UPDATE preserves ctid chain so TX2 MUST observe Halted
      // and produce Rebuilding(Some(InvariantViolation), ...) without erasing sticky haltReason!
      val tx2Started = new CountDownLatch(1)
      val tx2Finished = new CountDownLatch(1)
      implicit val ec: ExecutionContext = ExecutionContext.global
      val rebuildFuture = Using.resource(projectionDs.getConnection()) { tx1Conn =>
        tx1Conn.setAutoCommit(false)
        val loaded = projStore
          .loadFoldStateInConnection(tx1Conn)
          .fold(e => fail(s"TX1 load failed: $e"), identity)
        assert(loaded.lifecycle == ProjectionLifecycle.Running && loaded.lastGlobalSeq == 15L)

        val fut = Future {
          tx2Started.countDown()
          val res = opsStore.beginRebuild("op-rc-race", "pg-rc-serialization")
          tx2Finished.countDown()
          res
        }
        assert(tx2Started.await(5L, TimeUnit.SECONDS))
        assert(!tx2Finished.await(250L, TimeUnit.MILLISECONDS))

        val haltedByTx1 = loaded.copy(
          lifecycle = ProjectionLifecycle.Halted(HaltCause.InvariantViolation),
          lastGlobalSeq = 16L
        )
        assert(projStore.saveFoldedEventInConnection(tx1Conn, haltedByTx1, Vector.empty) == Right(()))
        tx1Conn.commit()
        fut
      }

      val startedAfterRace =
        Await.result(rebuildFuture, 10.seconds).fold(e => fail(s"TX2 beginRebuild failed: $e"), identity)
      assert(
        startedAfterRace.lifecycle ==
          ProjectionLifecycle.Rebuilding(Some(HaltCause.InvariantViolation), "op-rc-race", "pg-rc-serialization")
      )
      assert(startedAfterRace.lastGlobalSeq == 0L)
      assert(opsStore.servingStatus() == Right(ReadSideServingStatus(startedAfterRace.lifecycle, 0L)))

      // Sub-probe B (PG 16 READ COMMITTED EPQ proof): TX1 holds FOR UPDATE and updates meta to Running(lastGlobalSeq=17)
      // while TX2 blocks on loadFoldStateInConnection -> TX2 MUST observe TX1's exact committed Running(17), never None!
      val tx2bStarted = new CountDownLatch(1)
      val tx2bFinished = new CountDownLatch(1)
      val readAfterUpdateFuture = Using.resource(projectionDs.getConnection()) { tx1Conn =>
        tx1Conn.setAutoCommit(false)
        val loadedReb = projStore
          .loadFoldStateInConnection(tx1Conn)
          .fold(e => fail(s"TX1b load failed: $e"), identity)
        assert(loadedReb.lifecycle == startedAfterRace.lifecycle)

        val fut = Future {
          tx2bStarted.countDown()
          val res = Using.resource(opsDs.getConnection()) { tx2Conn =>
            tx2Conn.setAutoCommit(false)
            val r = opsStore.loadFoldStateInConnection(tx2Conn)
            tx2Conn.commit()
            r
          }
          tx2bFinished.countDown()
          res
        }
        assert(tx2bStarted.await(5L, TimeUnit.SECONDS))
        assert(!tx2bFinished.await(250L, TimeUnit.MILLISECONDS))

        val updatedReb = loadedReb.copy(lastGlobalSeq = 17L)
        assert(projStore.saveFoldedEventInConnection(tx1Conn, updatedReb, Vector.empty) == Right(()))
        tx1Conn.commit()
        fut
      }

      val observedByTx2b =
        Await.result(readAfterUpdateFuture, 10.seconds).fold(e => fail(s"TX2b load failed: $e"), identity)
      assert(observedByTx2b.lifecycle == startedAfterRace.lifecycle)
      assert(observedByTx2b.lastGlobalSeq == 17L)
    } finally {
      testKit.shutdownTestKit()
      opsStore.close()
      projStore.close()
      opsDs.close()
      projectionDs.close()
    }
  }

  test(
    "W2b3-02 PG 16 Area Maintenance & Unit Capabilities Projection: DrainArea -> safeForPatch -> ResumeArea + single-slot rebuild fidelity"
  ) {
    val jdbcUrl = createIsolatedDatabase("monarch_pg_maint_w2b3_02")
    runPreProvisionMigrations(jdbcUrl)

    val pgSettings = ReadSideProjectionSettings
      .create(30, 50, 5000, 50, jdbcPoolMaxSize = 4, jdbcDialect = JdbcSqlDialect.Postgres)
      .fold(e => fail(s"$e"), s => s)
    val projectionDs = openPgPool(jdbcUrl, 4, "pg-maint-proj")
    val queryDs = openPgPool(jdbcUrl, 4, "pg-maint-query")
    val projStore =
      JdbcReadSideStore.open(projectionDs, pgSettings, autoCreateTables = false).fold(e => fail(s"$e"), s => s)
    val queryStore =
      JdbcReadSideStore.open(queryDs, pgSettings, autoCreateTables = false).fold(e => fail(s"$e"), s => s)
    val testKit = ActorTestKit("monarch-pg-maint-w2b3-02", buildPgAkkaConfig(jdbcUrl))
    try {
      val areaId = AreaId("area-pg-maint-1")
      val eqId = EquipmentId("eq-pg-maint-1")
      val woId = WorkOrderId("wo-pg-maint-1")
      val lotId = LotId("lot-pg-maint-1")
      val origLot = OriginalLotId("orig-pg-maint-1")
      val pbId = ProcessBatchId("pb-pg-maint-1")
      val cap = Capacity.create(100L, 16384L, 50L, 2).fold(e => fail(s"$e"), c => c)
      val (_, pubEntry) = JcaAsymmetricProof.generateEcdsaP256("cp-pg-m", "k1").fold(e => fail(s"$e"), kp => kp)
      val verifier = new KeyRingProofVerifier("cp-pg-m", Vector(pubEntry))
      val mgrSettings = EquipmentManagerSettings
        .create(cap, GroupingPolicy.WithinWorkOrder(), 0, 5.seconds, 5.seconds, 50, 2)
        .fold(e => fail(s"$e"), s => s)
      val mgr = testKit.spawn(
        EquipmentManager[WholeBatchInput[String], String](
          areaId,
          mgrSettings,
          verifier,
          clock = () => Instant.ofEpochMilli(BaseTs + 200L)
        )
      )

      val unitCaps: Map[(AreaId, EquipmentId), Set[LifecycleCommandKind]] = Map(
        (areaId, eqId) -> Set[LifecycleCommandKind](
          LifecycleCommandKind.Prepare,
          LifecycleCommandKind.Start,
          LifecycleCommandKind.Pause,
          LifecycleCommandKind.Resume,
          LifecycleCommandKind.Abort
        )
      )
      val projection = MonarchJdbcProjection.exactlyOnce(
        system = testKit.system,
        dataSource = projectionDs,
        store = projStore,
        configuredAreaCapacities = Map(areaId -> cap),
        configuredUnitCapabilities = unitCaps
      )
      val liveActor = testKit.spawn(ProjectionBehavior(projection), "pg-maint-live")

      val regProbe = testKit.createTestProbe[Either[RejectCode, EquipmentManagerView]]()
      val manifest = BatchManifest(pbId, origLot, lotId, 12L, 1200L, Vector.empty)
      val pb = ProcessBatch[WholeBatchInput[String], String](
        pbId,
        woId,
        origLot,
        lotId,
        areaId,
        WholeBatchInput("pg", manifest)
      )
      mgr ! EquipmentManagerCommand.RegisterBatchCommand(
        AreaBatchRegistration(pb, 512L, GroupKey("gk")),
        eqId,
        regProbe.ref
      )
      assert(regProbe.receiveMessage(10.seconds).map(_.usedItems) == Right(12L))

      mgr ! EquipmentManagerCommand.DrainAreaCommand(
        "op-pg-maint",
        ControlPlaneRole.ControlOperator,
        "pg-patch-start",
        regProbe.ref
      )
      assert(regProbe.receiveMessage(10.seconds).map(_.maintenanceMode) == Right(AreaMaintenanceMode.Draining))

      assert(
        pollUntil(System.nanoTime() + 15.seconds.toNanos) {
          queryStore
            .getEquipmentArea(areaId)
            .fold(_ => false, _.exists(_.maintenanceMode == ReadSideConstants.MaintenanceDraining))
        }
      )
      val drainingArea = queryStore.getEquipmentArea(areaId).fold(e => fail(s"$e"), _.getOrElse(fail("Missing area")))
      assert(!drainingArea.safeForPatch)
      assert(drainingArea.maintenanceOperatorId == Some("op-pg-maint"))
      assert(drainingArea.maintenanceReason == Some("pg-patch-start"))
      assert(
        drainingArea.units.find(_.equipmentId == eqId).map(_.capabilities) == Some(
          Vector("Abort", "Pause", "Prepare", "Resume", "Start")
        )
      )

      // Drain remaining work -> safeForPatch becomes true on PG 16
      val pullProbe = testKit.createTestProbe[Either[RejectCode, AreaPullResult]]()
      mgr ! EquipmentManagerCommand.PullBatchCommand(eqId, grouped = false, customBuilder = None, pullProbe.ref)
      val pulled = pullProbe.receiveMessage(10.seconds).fold(e => fail(s"$e"), p => p)
      mgr ! EquipmentManagerCommand.ReleaseCapacityCommand(
        pulled.equipmentAreaBatchId,
        reconcileUnstarted = false,
        regProbe.ref
      )
      assert(regProbe.receiveMessage(10.seconds).map(_.safeForPatch) == Right(true))

      assert(
        pollUntil(System.nanoTime() + 15.seconds.toNanos) {
          queryStore.getEquipmentArea(areaId).fold(_ => false, _.exists(_.safeForPatch))
        }
      )

      // ResumeArea -> maintenanceMode returns to Normal on PG 16
      mgr ! EquipmentManagerCommand.ResumeAreaCommand(
        "op-pg-maint",
        ControlPlaneRole.ControlOperator,
        "pg-patch-done",
        regProbe.ref
      )
      assert(regProbe.receiveMessage(10.seconds).map(_.maintenanceMode) == Right(AreaMaintenanceMode.Normal))

      assert(
        pollUntil(System.nanoTime() + 15.seconds.toNanos) {
          queryStore.loadState().fold(_ => false, _.lastGlobalSeq == 5L)
        }
      )
      val beforeRebuild = queryStore.loadState().fold(e => fail(s"$e"), s => s)
      val resumedPg = beforeRebuild.areas(areaId)
      assert(resumedPg.maintenanceMode == ReadSideConstants.MaintenanceNormal)
      assert(resumedPg.maintenanceReason == Some("pg-patch-done"))
      assert(!resumedPg.safeForPatch)
      val pgMaintTimeline = beforeRebuild.timeline.filter(_.lane == TimelineLane.Control)
      assert(
        pgMaintTimeline.map(_.eventType) == Vector(
          P0EventRegistry.AreaMaintenanceDrainStarted,
          P0EventRegistry.AreaMaintenanceResumed
        )
      )
      testKit.stop(liveActor)

      // Single-slot rebuild on PG 16 reproduces identical maintenance state & capabilities
      val _ = projStore.beginRebuild("op-pg-sre", "pg-maint-rebuild").fold(e => fail(s"$e"), s => s)
      assert(
        Await.result(MonarchJdbcProjection.clearStoppedOffset(testKit.system, projectionDs), 10.seconds) == akka.Done
      )
      val rebActor = testKit.spawn(ProjectionBehavior(projection), "pg-maint-rebuild")
      try {
        assert(
          pollUntil(System.nanoTime() + 15.seconds.toNanos) {
            queryStore.loadState().fold(_ => false, _.lastGlobalSeq == 5L)
          }
        )
        assert(projStore.verifyRebuildState() == Right(true))
        assert(projStore.completeRebuild(replayVerified = true).map(_.lifecycle) == Right(ProjectionLifecycle.Running))
        val afterRebuild = queryStore.loadState().fold(e => fail(s"$e"), s => s)
        assert(afterRebuild.areas(areaId) == resumedPg)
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

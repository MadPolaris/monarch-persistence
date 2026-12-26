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
import java.util.concurrent.atomic.{AtomicBoolean, AtomicInteger, AtomicReference}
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
  *     atomically via Akka `JdbcSessionUtil` + `HandlerRecoveryStrategy.fail`; `Halted` slot NEVER advances offset.
  *   - Negative Probe 2: Native Akka Projection Blue-Green rebuild clears poisoned shadow BEFORE replay, keeps
  *     concurrent live `queryStore` readers uninterrupted with honest `servingSlot`/`rebuildTargetSlot`, and commits
  *     via 1-row atomic CAS `commitBlueGreenSwap` (stale second CAS fails closed).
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
      "004_monarch_readside_tables_pg.sql"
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

  private def queryPgOffset(ds: HikariDataSource, slot: BlueGreenSlot): Option[Long] = {
    val projKey = MonarchJdbcProjection.projectionId(slot).key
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
        targetSlot = BlueGreenSlot.Blue,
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
      assert(queryPgOffset(queryDs, BlueGreenSlot.Blue) == Some(15L))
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
      assert(queryPgOffset(queryDs, BlueGreenSlot.Blue) == Some(15L))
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
    "Negative Probe (exactlyOnce atomic rollback + Halted non-advancement): mid-TX failure rolls back BOTH read tables & offset cleanly; Halted slot never advances offset"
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
        targetSlot = BlueGreenSlot.Blue,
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
      assert(queryPgOffset(queryDs, BlueGreenSlot.Blue) == Some(5L))
      assert(rolledBack.lots(fx.origLotId).inFlightItems == 0L)
      assert(rolledBack.lots(fx.origLotId).activeProcessBatches.isEmpty)
      assert(rolledBack.groupingLoadCount == 0L)
      assert(InvariantValidator.findFirstBreach(rolledBack).isEmpty)

      // 3. Clean restart converges #6..#11 atomically
      val cleanProjection = MonarchJdbcProjection.exactlyOnce(
        system = testKit.system,
        dataSource = projectionDs,
        store = projStore,
        targetSlot = BlueGreenSlot.Blue,
        configuredAreaCapacities = Map(fx.areaId -> fx.areaCap)
      )
      val cleanActor = testKit.spawn(ProjectionBehavior(cleanProjection), "pg-proj-clean-resume")
      assert(
        pollUntil(System.nanoTime() + 15.seconds.toNanos) {
          queryStore.loadState().fold(_ => false, _.lastGlobalSeq == 15L)
        }
      )
      assert(queryPgOffset(queryDs, BlueGreenSlot.Blue) == Some(15L))
      testKit.stop(cleanActor)

      // 4. Halted non-advancement probe on PG 16: freeze Blue in Halted, append event #16, restart projection -> offset MUST stay at 15!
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
      assert(queryPgOffset(queryDs, BlueGreenSlot.Blue) == Some(15L))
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
    "Negative Probe (Native Akka Projection Blue-Green rebuild on PG 16): clears poisoned shadow, keeps live queryStore readers uninterrupted with honest REPLAY slot, and enforces CAS swap"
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
      val blueProjection = MonarchJdbcProjection.exactlyOnce(
        system = testKit.system,
        dataSource = projectionDs,
        store = projStore,
        targetSlot = BlueGreenSlot.Blue,
        configuredAreaCapacities = Map(fx.areaId -> fx.areaCap)
      )
      val blueActor = testKit.spawn(ProjectionBehavior(blueProjection), "pg-proj-3-blue")
      assert(
        pollUntil(System.nanoTime() + 15.seconds.toNanos) {
          queryStore.loadState().fold(_ => false, _.lastGlobalSeq == 15L)
        }
      )
      testKit.stop(blueActor)

      // 1. Plant poison row in shadow slot Green before rebuild
      val poisonWoId = WorkOrderId("wo-stale-poison-in-green")
      val existingWo = queryStore
        .getWorkOrder(fx.woId)
        .fold(e => fail(s"$e"), _.getOrElse(fail(s"Missing live WorkOrderView for ${fx.woId}")))
      val poisonState = ReadSideProjectionState(
        activeSlot = BlueGreenSlot.Green,
        lastGlobalSeq = 999L,
        workOrders = Map(
          poisonWoId -> existingWo.copy(
            workOrderId = poisonWoId,
            activationKey = "ak-poison",
            lastGlobalSeq = 999L
          )
        )
      )
      assert(projStore.writeShadowState(poisonState) == Right(()))

      // 2. Start continuous live reader thread on separate queryStore throughout rebuild
      val keepReading = new AtomicBoolean(true)
      val readSuccessCount = new AtomicInteger(0)
      val observedRebuildingHonesty = new AtomicBoolean(false)
      val readErrorRef = new AtomicReference[Option[String]](None)
      val readerThread = new Thread(
        () => {
          while (keepReading.get()) {
            val check = for {
              status <- queryStore.servingStatus()
              woOpt <- queryStore.getWorkOrder(fx.woId)
              lotOpt <- queryStore.getLot(fx.origLotId)
            } yield (status, woOpt, lotOpt)
            check match {
              case Right((st, Some(wo), Some(lot)))
                  if wo.phase == ReadSideConstants.PhaseActive && lot.inFlightItems == 20L =>
                readSuccessCount.incrementAndGet()
                if (st.servingSlot == BlueGreenSlot.Blue && st.rebuildTargetSlot == Some(BlueGreenSlot.Green)) {
                  observedRebuildingHonesty.set(true)
                }
              case other =>
                readErrorRef.compareAndSet(None, Some(s"Unexpected live read result during rebuild: $other"))
            }
            Thread.sleep(10L)
          }
        },
        "pg-concurrent-live-reader"
      )
      readerThread.setDaemon(true)
      readerThread.start()

      val greenActorRef = new AtomicReference[Option[akka.actor.typed.ActorRef[ProjectionBehavior.Command]]](None)
      try {
        // 3. Start shadow rebuild (marks Blue Rebuilding & clears poison Green atomically)
        val (oldSlot, shadowSlot, midStatus) = projStore
          .startShadowRebuild("op-pg-sre", "pg-native-akka-bg-probe")
          .fold(e => fail(s"$e"), identity)
        assert(oldSlot == BlueGreenSlot.Blue && shadowSlot == BlueGreenSlot.Green)
        assert(midStatus.servingSlot == BlueGreenSlot.Blue && midStatus.rebuildTargetSlot == Some(BlueGreenSlot.Green))
        Thread.sleep(120L)

        // 4. Launch standard Akka Projection JDBC targeting Green (framework manages Green's offset & TXs!)
        val greenProjection = MonarchJdbcProjection.exactlyOnce(
          system = testKit.system,
          dataSource = projectionDs,
          store = projStore,
          targetSlot = BlueGreenSlot.Green,
          configuredAreaCapacities = Map(fx.areaId -> fx.areaCap)
        )
        val greenActor = testKit.spawn(ProjectionBehavior(greenProjection), "pg-proj-3-green")
        greenActorRef.set(Some(greenActor))

        assert(
          pollUntil(System.nanoTime() + 15.seconds.toNanos) {
            projStore.loadStateForSlot(BlueGreenSlot.Green).fold(_ => false, _.lastGlobalSeq == 15L)
          }
        )
        assert(projStore.verifyShadowSlot() == Right(true))

        // 5. Swap before markShadowReady MUST fail closed; then markShadowReady + 1-row atomic CAS Blue -> Green cutover; second stale CAS from Blue MUST fail closed!
        assert(
          projStore.commitBlueGreenSwap(BlueGreenSlot.Blue) ==
            Left(CoreRejectCodes.harmless(ReadSideRejectCodes.StoreFailure))
        )
        val readyPgC1 = projStore.markShadowReady(BlueGreenSlot.Blue).fold(e => fail(s"$e"), identity)
        assert(
          readyPgC1.lifecycle == ProjectionLifecycle.Rebuilding(
            None,
            ShadowBuildStatus.Ready,
            "op-pg-sre",
            "pg-native-akka-bg-probe"
          )
        )
        assert(projStore.commitBlueGreenSwap(BlueGreenSlot.Blue) == Right(BlueGreenSlot.Green))
        assert(
          projStore.commitBlueGreenSwap(BlueGreenSlot.Blue) ==
            Left(CoreRejectCodes.harmless(ReadSideRejectCodes.StoreFailure))
        )
      } finally {
        keepReading.set(false)
        readerThread.join(3000L)
        greenActorRef.get().foreach(testKit.stop(_))
      }

      // 6. Verify uninterrupted reads, honest mid-rebuild status, cleared poison row, and Akka-managed offset parity!
      assert(readErrorRef.get().isEmpty, s"Live reader failed during rebuild: ${readErrorRef.get()}")
      assert(readSuccessCount.get() >= 5)
      assert(
        observedRebuildingHonesty.get(),
        "Live reader MUST observe honest (servingSlot=Blue, rebuildTargetSlot=Some(Green)) during rebuild"
      )

      val afterSwapStatus = queryStore.servingStatus().fold(e => fail(s"$e"), identity)
      assert(afterSwapStatus.servingSlot == BlueGreenSlot.Green)
      assert(afterSwapStatus.rebuildTargetSlot.isEmpty)
      assert(afterSwapStatus.lifecycle == ProjectionLifecycle.Running)
      assert(afterSwapStatus.lastGlobalSeq == 15L)
      assert(queryStore.getWorkOrder(poisonWoId) == Right(None))
      assert(
        queryStore.getWorkOrder(fx.woId).fold(e => fail(s"$e"), _.map(_.phase)) == Some(ReadSideConstants.PhaseActive)
      )
      assert(queryPgOffset(queryDs, BlueGreenSlot.Green) == Some(15L))
      assert(InvariantValidator.findFirstBreach(queryStore.loadState().fold(e => fail(s"$e"), identity)).isEmpty)

      // 7. Cycle 2 Rebuild (Green -> Blue) on PG 16: emit #16 on Green, clear stale Blue offset via ProjectionManagement.clearOffset, replay Blue 1..16!
      val greenLive2 = testKit.spawn(
        ProjectionBehavior(
          MonarchJdbcProjection.exactlyOnce(
            system = testKit.system,
            dataSource = projectionDs,
            store = projStore,
            targetSlot = BlueGreenSlot.Green,
            configuredAreaCapacities = Map(fx.areaId -> fx.areaCap)
          )
        ),
        "pg-proj-3-green-live2"
      )
      val tokProbe2 = testKit.createTestProbe[Either[RejectCode, IssueToken]]()
      fx.cpRef ! IssueTokenCommand(
        LotTokenScope(fx.woId, fx.lotId, Some(fx.areaId)),
        Instant.ofEpochMilli(BaseTs).plusSeconds(600),
        ControlActorContext("op-pg-c2", ControlPlaneRole.ControlOperator, "pg-event-16-on-green"),
        tokProbe2.ref
      )
      val issuedPgC2 =
        tokProbe2.receiveMessage(10.seconds).fold(e => fail(s"PG Cycle 2 IssueToken #16 failed: $e"), identity)
      assert(issuedPgC2.token.scope == LotTokenScope(fx.woId, fx.lotId, Some(fx.areaId)))
      assert(issuedPgC2.token.generations.system == 2L)
      assert(
        pollUntil(System.nanoTime() + 15.seconds.toNanos) {
          queryStore.loadState().fold(_ => false, _.lastGlobalSeq == 16L)
        }
      )
      testKit.stop(greenLive2)

      val (oldC2, shadowC2, _) = projStore
        .startShadowRebuild("op-pg-sre", "pg-cycle2-green-to-blue")
        .fold(e => fail(s"$e"), identity)
      assert(oldC2 == BlueGreenSlot.Green && shadowC2 == BlueGreenSlot.Blue)
      val _ = Await.result(
        MonarchJdbcProjection.clearSlotOffset(testKit.system, projectionDs, BlueGreenSlot.Blue),
        10.seconds
      )
      assert(queryPgOffset(queryDs, BlueGreenSlot.Blue) == None)

      val blueC2Actor = testKit.spawn(ProjectionBehavior(blueProjection), "pg-proj-3-blue-cycle2")
      assert(
        pollUntil(System.nanoTime() + 15.seconds.toNanos) {
          projStore.loadStateForSlot(BlueGreenSlot.Blue).fold(_ => false, _.lastGlobalSeq == 16L)
        },
        s"PG Cycle 2 Blue rebuild did not reach 16, state=${projStore.loadStateForSlot(BlueGreenSlot.Blue)}"
      )
      assert(projStore.verifyShadowSlot() == Right(true))
      val readyPgC2 = projStore.markShadowReady(BlueGreenSlot.Green).fold(e => fail(s"$e"), identity)
      assert(
        readyPgC2.lifecycle == ProjectionLifecycle.Rebuilding(
          None,
          ShadowBuildStatus.Ready,
          "op-pg-sre",
          "pg-cycle2-green-to-blue"
        )
      )
      assert(projStore.commitBlueGreenSwap(BlueGreenSlot.Green) == Right(BlueGreenSlot.Blue))
      assert(queryStore.activeSlot() == Right(BlueGreenSlot.Blue))
      assert(queryStore.loadState().map(_.lastGlobalSeq) == Right(16L))
      assert(queryPgOffset(queryDs, BlueGreenSlot.Blue) == Some(16L))
      testKit.stop(blueC2Actor)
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
        targetSlot = BlueGreenSlot.Blue,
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
      assert(queryPgOffset(queryDs, BlueGreenSlot.Blue) == Some(1L))
      assert(halted.violations.size == 1)
      assert(halted.violations.head.invariantCode == ReadSideConstants.InvariantI3)
      assert(halted.violations.head.globalSeq == 2L)
      assert(halted.timeline.size == 1)
      testKit.stop(actor1)

      // Defect 2 on PG 16 (R-20 sticky Halted): shadow stopping at seq=1 (< offending violation seq=2) MUST NOT swap!
      val (pgHCur, pgHShadow, _) =
        projStore1.startShadowRebuild("op-pg-halt", "verify-offending-2").fold(e => fail(s"$e"), identity)
      assert(pgHCur == BlueGreenSlot.Blue && pgHShadow == BlueGreenSlot.Green)
      val pgShadowAt1 = halted.copy(
        activeSlot = BlueGreenSlot.Green,
        lifecycle = ProjectionLifecycle.Running,
        lastGlobalSeq = 1L,
        violations = Vector.empty
      )
      assert(projStore1.writeShadowState(pgShadowAt1) == Right(()))
      assert(projStore1.verifyShadowSlot() == Right(false))
      assert(
        projStore1.markShadowReady(BlueGreenSlot.Blue) ==
          Left(CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionShadowVerificationFailed))
      )
      assert(
        projStore1.commitBlueGreenSwap(BlueGreenSlot.Blue) ==
          Left(CoreRejectCodes.harmless(ReadSideRejectCodes.StoreFailure))
      )
      val abortedPgHalt = projStore1.abortShadowRebuild(BlueGreenSlot.Blue).fold(e => fail(s"$e"), identity)
      assert(abortedPgHalt.lifecycle == ProjectionLifecycle.Halted(HaltCause.InvariantViolation))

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
        projStore1.saveState(
          ReadSideProjectionState(activeSlot = BlueGreenSlot.Blue, lastGlobalSeq = 2L, timeline = Vector(tl1, tl2))
        ) == Right(())
      )
      Using.resource(projectionDs1.getConnection()) { connA =>
        connA.setAutoCommit(false)
        val loadedFold = projStore1
          .loadFoldStateForSlotInConnection(connA, BlueGreenSlot.Blue)
          .fold(e => fail(s"$e"), identity)
        assert(queryStore.pruneTimelineOlderThan(BaseTs - (10L * ReadSideConstants.MillisPerDay)) == Right(1))
        val tl3 = tl1.copy(globalSeq = 3L, occurredAtMillis = BaseTs, summary = "new-3")
        assert(
          projStore1.saveFoldedEventForSlotInConnection(
            connA,
            BlueGreenSlot.Blue,
            loadedFold.copy(lastGlobalSeq = 3L),
            Vector(tl3)
          ) == Right(())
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
    "Negative Probe (Defect 1 on PG 16 READ COMMITTED): loadFoldStateForSlotInConnection serializes against startShadowRebuild without clobbering Rebuilding"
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
      val blueProjection = MonarchJdbcProjection.exactlyOnce(
        system = testKit.system,
        dataSource = projectionDs,
        store = projStore,
        targetSlot = BlueGreenSlot.Blue,
        configuredAreaCapacities = Map(fx.areaId -> fx.areaCap)
      )
      val blueActor = testKit.spawn(ProjectionBehavior(blueProjection), "pg-proj-5-blue-live")
      assert(
        pollUntil(System.nanoTime() + 15.seconds.toNanos) {
          opsStore.loadState().fold(_ => false, _.lastGlobalSeq == 15L)
        }
      )

      // 1. Direct PostgreSQL READ COMMITTED serialization check:
      // TX1 holds loadFoldStateForSlotInConnection (FOR UPDATE on monarch_rs_active_slot), TX2 calls startShadowRebuild concurrently.
      // TX2 MUST block until TX1 commits seq=16, then observe seq=16 and persist Rebuilding (zero lost update!).
      val tx2Started = new CountDownLatch(1)
      val tx2Finished = new CountDownLatch(1)
      implicit val ec: ExecutionContext = ExecutionContext.global
      val rebuildFuture = Using.resource(projectionDs.getConnection()) { tx1Conn =>
        tx1Conn.setAutoCommit(false)
        val loaded = projStore
          .loadFoldStateForSlotInConnection(tx1Conn, BlueGreenSlot.Blue)
          .fold(e => fail(s"TX1 load failed: $e"), identity)
        assert(loaded.lifecycle == ProjectionLifecycle.Running && loaded.lastGlobalSeq == 15L)

        val fut = Future {
          tx2Started.countDown()
          val res = opsStore.startShadowRebuild("op-rc-race", "pg-rc-serialization")
          tx2Finished.countDown()
          res
        }
        assert(tx2Started.await(5L, TimeUnit.SECONDS))
        // TX2 MUST stay blocked waiting on TX1's row lock (cannot commit while TX1 holds lock!)
        assert(!tx2Finished.await(250L, TimeUnit.MILLISECONDS))

        assert(
          projStore.saveFoldedEventForSlotInConnection(
            tx1Conn,
            BlueGreenSlot.Blue,
            loaded.copy(lastGlobalSeq = 16L),
            Vector.empty
          ) == Right(())
        )
        tx1Conn.commit()
        fut
      }

      val (curSlot, shadowSlot, statusAfterRace) =
        Await.result(rebuildFuture, 10.seconds).fold(e => fail(s"TX2 startShadowRebuild failed: $e"), identity)
      assert(curSlot == BlueGreenSlot.Blue && shadowSlot == BlueGreenSlot.Green)
      assert(statusAfterRace.lastGlobalSeq == 16L)
      assert(statusAfterRace.rebuildTargetSlot == Some(BlueGreenSlot.Green))
      assert(
        statusAfterRace.lifecycle == ProjectionLifecycle.Rebuilding(
          None,
          ShadowBuildStatus.Building,
          "op-rc-race",
          "pg-rc-serialization"
        )
      )

      // 2. While blueActor is STILL LIVE and Blue is Rebuilding, emit real event #16 into PG journal:
      // blueActor MUST observe Rebuilding fail-closed, NEVER overwrite Rebuilding -> Running, and NEVER advance Blue's offset past 15!
      val tokProbe = testKit.createTestProbe[Either[RejectCode, IssueToken]]()
      fx.cpRef ! IssueTokenCommand(
        LotTokenScope(fx.woId, fx.lotId, Some(fx.areaId)),
        Instant.ofEpochMilli(BaseTs).plusSeconds(600),
        ControlActorContext("op-rc-tok", ControlPlaneRole.ControlOperator, "event-while-blue-rebuilding"),
        tokProbe.ref
      )
      val issuedWhileRebuilding =
        tokProbe.receiveMessage(10.seconds).fold(e => fail(s"IssueToken during rebuild failed: $e"), identity)
      assert(issuedWhileRebuilding.token.scope == LotTokenScope(fx.woId, fx.lotId, Some(fx.areaId)))
      assert(issuedWhileRebuilding.token.generations.system == 2L)

      Thread.sleep(500L)
      val statusStillRebuilding = opsStore.servingStatus().fold(e => fail(s"$e"), identity)
      assert(
        statusStillRebuilding.lifecycle == ProjectionLifecycle.Rebuilding(
          None,
          ShadowBuildStatus.Building,
          "op-rc-race",
          "pg-rc-serialization"
        )
      )
      assert(statusStillRebuilding.rebuildTargetSlot == Some(BlueGreenSlot.Green))
      assert(queryPgOffset(opsDs, BlueGreenSlot.Blue) == Some(15L))
      testKit.stop(blueActor)
    } finally {
      testKit.shutdownTestKit()
      opsStore.close()
      projStore.close()
      opsDs.close()
      projectionDs.close()
    }
  }
}

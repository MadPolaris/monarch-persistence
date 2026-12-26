package net.imadz.monarch.persistence.readside

import akka.actor.testkit.typed.scaladsl.ActorTestKit
import akka.projection.ProjectionBehavior
import com.typesafe.config.ConfigFactory
import com.zaxxer.hikari.{HikariConfig, HikariDataSource}
import net.imadz.monarch.domain._
import net.imadz.monarch.persistence.controlplane._
import net.imadz.monarch.persistence.controlplane.ControlPlaneCommand._
import net.imadz.monarch.persistence.equipment._
import net.imadz.monarch.persistence.equipment.EquipmentManagerCommand._
import net.imadz.monarch.persistence.lot._
import net.imadz.monarch.persistence.workorder._
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funsuite.AnyFunSuite
import org.testcontainers.containers.PostgreSQLContainer
import org.testcontainers.utility.DockerImageName

import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Paths}
import java.sql.DriverManager
import java.time.Instant
import java.util.concurrent.atomic.{AtomicBoolean, AtomicInteger, AtomicReference}
import scala.concurrent.Await
import scala.concurrent.duration._
import scala.util.Using

/** Real PostgreSQL 16 (Testcontainers) end-to-end & negative-probe suite (`postgres-journal-prompt` Step 4):
  *   - Pre-provisions schemas via `db/migrations/001..004` (ZERO startup auto-DDL, `autoCreateTables = false`).
  *   - Isolated PostgreSQL database per test case with dual schemas (`monarch_journal` vs `monarch_readside`).
  *   - Shared Slick HikariCP pool for journal/snapshot/read-journal + dedicated projection HikariCP pool (aligned with
  *     `blocking-jdbc-dispatcher`) + separate read-query HikariCP pool (`queryStore`).
  *   - Negative Probe 1: Mid-TX handler failure rolls back BOTH `monarch_rs_*` and `akka_projection_offset_store`
  *     atomically, then cleanly converges upon restart.
  *   - Negative Probe 2: Blue-Green rebuild clears poisoned shadow slot BEFORE replay, keeps concurrent live readers on
  *     separate `queryStore` uninterrupted with honest `servingSlot`/`rebuildTargetSlot`, and atomically commits slot
  *     swap + exact `akka_projection_offset_store` watermark parity.
  */
final class PostgresJdbcProjectionSpec extends AnyFunSuite with BeforeAndAfterAll {

  private val BaseTs: Long = 1700000000000L
  private val JournalSchema: String = "monarch_journal"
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

  private def queryPgOffset(ds: HikariDataSource): Option[Long] =
    Using.resource(ds.getConnection()) { conn =>
      Using.resource(conn.createStatement()) { st =>
        Using.resource(
          st.executeQuery(s"SELECT current_offset FROM $ReadSideSchema.akka_projection_offset_store")
        ) { rs =>
          if (rs.next()) Some(rs.getString(1).toLong) else None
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

  /** Persists 10 real Protobuf events across ControlPlaneActor, WorkOrderEntity, LotEntity, and EquipmentManager. */
  private def emitCanonical10Events(
      testKit: ActorTestKit,
      suffix: String
  ): (WorkOrderId, OriginalLotId, AreaId, Capacity, ProcessBatchId, ProcessBatchId) = {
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
    assert(rotProbe.receiveMessage(10.seconds).fold(e => fail(s"$e"), _.newGeneration) == 2L)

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
      val batch =
        ProcessBatch[WholeBatchInput[String], String](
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
    (woId, origLotId, areaId, areaCap, pb1, pb2)
  }

  test(
    "PostgreSQL 16 dual-schema (monarch_journal / monarch_readside) pre-provisioned migrations E2E + watermark parity + restart idempotency"
  ) {
    val jdbcUrl = createIsolatedDatabase("monarch_pg_e2e_1")
    runPreProvisionMigrations(jdbcUrl)

    val pgSettings = ReadSideProjectionSettings
      .create(30, 50, 5000, 50, jdbcPoolMaxSize = 4, jdbcDialect = JdbcSqlDialect.Postgres)
      .fold(e => fail(s"$e"), identity)
    val projectionDs = openPgPool(jdbcUrl, 4, "pg-proj-pool-1")
    val queryDs = openPgPool(jdbcUrl, 8, "pg-query-pool-1")
    // autoCreateTables = false proves pre-provisioned migrations 001..004 are strictly sufficient with ZERO startup DDL
    val projStore =
      JdbcReadSideStore.open(projectionDs, pgSettings, autoCreateTables = false).fold(e => fail(s"$e"), identity)
    val queryStore =
      JdbcReadSideStore.open(queryDs, pgSettings, autoCreateTables = false).fold(e => fail(s"$e"), identity)
    val testKit = ActorTestKit("monarch-pg-e2e-1", buildPgAkkaConfig(jdbcUrl))
    try {
      val (woId, origLotId, areaId, areaCap, pb1, pb2) = emitCanonical10Events(testKit, "e1")
      assert(queryPgTaggedCount(jdbcUrl) == 10)

      val projection = MonarchJdbcProjection.exactlyOnce(
        system = testKit.system,
        dataSource = projectionDs,
        store = projStore,
        configuredAreaCapacities = Map(areaId -> areaCap)
      )
      val projActor = testKit.spawn(ProjectionBehavior(projection), "pg-proj-1")

      assert(
        pollUntil(System.nanoTime() + 15.seconds.toNanos) {
          queryStore.loadState().fold(_ => false, _.lastGlobalSeq == 10L)
        },
        s"PostgreSQL projection did not reach offset 10, state=${queryStore.loadState()}"
      )

      val st = queryStore.loadState().fold(e => fail(s"$e"), identity)
      assert(st.lifecycle == ProjectionLifecycle.Running)
      assert(st.lastGlobalSeq == 10L)
      assert(queryPgOffset(queryDs) == Some(10L))
      assert(
        queryStore.getWorkOrder(woId).fold(e => fail(s"$e"), _.map(_.phase)) == Some(ReadSideConstants.PhaseActive)
      )
      assert(queryStore.getLot(origLotId).fold(e => fail(s"$e"), _.map(_.inFlightItems)) == Some(20L))
      assert(st.controlPlane.systemGeneration == 2L)
      assert(st.areas(areaId).inFlightItems == 20L)
      assert(st.groupingLoadCount == 1L)
      assert(st.splitMergeEdges.head.fromIds == Vector(pb1.value, pb2.value))
      assert(InvariantValidator.findFirstBreach(st).isEmpty)

      // Restart idempotency on real PostgreSQL
      testKit.stop(projActor)
      val restarted = testKit.spawn(ProjectionBehavior(projection), "pg-proj-1-restarted")
      Thread.sleep(300L)
      val afterRestart = queryStore.loadState().fold(e => fail(s"$e"), identity)
      assert(afterRestart.lastGlobalSeq == 10L)
      assert(queryPgOffset(queryDs) == Some(10L))
      assert(afterRestart.timeline.size == st.timeline.size)
      assert(afterRestart.groupingLoadCount == 1L)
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
    "Negative Probe (exactlyOnce atomic rollback): mid-TX handler failure rolls back BOTH monarch_rs_* AND akka_projection_offset_store in PostgreSQL"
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
      val (_, origLotId, areaId, areaCap, _, _) = emitCanonical10Events(testKit, "e2")
      assert(queryPgTaggedCount(jdbcUrl) == 10)

      val faultTriggered = new AtomicBoolean(false)
      val failAtSeq6: (java.sql.Connection, ProjectionEnvelope) => Either[RejectCode, Unit] = { (_, env) =>
        if (env.globalSeq == 6L) {
          faultTriggered.set(true)
          Left(CoreRejectCodes.harmless(ReadSideRejectCodes.StoreFailure))
        } else Right(())
      }

      // 1. Run with fault injection on event #6 AFTER read tables are written in the same JDBC connection
      val faultyProjection = MonarchJdbcProjection.exactlyOnce(
        system = testKit.system,
        dataSource = projectionDs,
        store = projStore,
        configuredAreaCapacities = Map(areaId -> areaCap),
        afterSaveInTx = Some(failAtSeq6)
      )
      val faultyActor = testKit.spawn(ProjectionBehavior(faultyProjection), "pg-proj-faulty")
      assert(
        pollUntil(System.nanoTime() + 15.seconds.toNanos)(faultTriggered.get()),
        "Expected fault hook to fire on event #6"
      )
      Thread.sleep(400L)
      testKit.stop(faultyActor)

      // 2. Verify BOTH read model AND akka_projection_offset_store rolled back cleanly to offset 5!
      val rolledBackState = queryStore.loadState().fold(e => fail(s"$e"), identity)
      assert(
        rolledBackState.lastGlobalSeq == 5L,
        s"Expected rolled-back lastGlobalSeq=5, got ${rolledBackState.lastGlobalSeq}"
      )
      assert(queryPgOffset(queryDs) == Some(5L), s"Expected rolled-back PG offset=5, got ${queryPgOffset(queryDs)}")
      // Event #5 is LotInitialized (inFlightItems=0); Event #6 is DispatchProcessBatch(pb1, 10 items) and MUST be rolled back!
      assert(rolledBackState.lots(origLotId).inFlightItems == 0L)
      assert(rolledBackState.lots(origLotId).activeProcessBatches.isEmpty)
      assert(rolledBackState.groupingLoadCount == 0L)
      assert(InvariantValidator.findFirstBreach(rolledBackState).isEmpty)

      // 3. Restart clean projection without fault hook -> replays #6..#10 cleanly to exact parity!
      val cleanProjection = MonarchJdbcProjection.exactlyOnce(
        system = testKit.system,
        dataSource = projectionDs,
        store = projStore,
        configuredAreaCapacities = Map(areaId -> areaCap)
      )
      val cleanActor = testKit.spawn(ProjectionBehavior(cleanProjection), "pg-proj-clean-resume")
      assert(
        pollUntil(System.nanoTime() + 15.seconds.toNanos) {
          queryStore.loadState().fold(_ => false, _.lastGlobalSeq == 10L)
        },
        s"Expected clean resume to reach offset 10, state=${queryStore.loadState()}"
      )
      val recovered = queryStore.loadState().fold(e => fail(s"$e"), identity)
      assert(recovered.lastGlobalSeq == 10L)
      assert(queryPgOffset(queryDs) == Some(10L))
      assert(recovered.lots(origLotId).inFlightItems == 20L)
      assert(recovered.groupingLoadCount == 1L)
      assert(InvariantValidator.findFirstBreach(recovered).isEmpty)
      testKit.stop(cleanActor)
    } finally {
      testKit.shutdownTestKit()
      queryStore.close()
      projStore.close()
      queryDs.close()
      projectionDs.close()
    }
  }

  test(
    "Negative Probe (Blue-Green rebuild on PostgreSQL): clears poisoned shadow before replay, keeps live queryStore readers uninterrupted with honest REPLAY slot, and commits atomic offset parity"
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
      val (woId, origLotId, areaId, areaCap, _, _) = emitCanonical10Events(testKit, "e3")
      val projection = MonarchJdbcProjection.exactlyOnce(
        system = testKit.system,
        dataSource = projectionDs,
        store = projStore,
        configuredAreaCapacities = Map(areaId -> areaCap)
      )
      val projActor = testKit.spawn(ProjectionBehavior(projection), "pg-proj-3")
      assert(
        pollUntil(System.nanoTime() + 15.seconds.toNanos) {
          queryStore.loadState().fold(_ => false, _.lastGlobalSeq == 10L)
        }
      )
      testKit.stop(projActor)

      // 1. Intentionally plant stale poison rows into shadow slot Green BEFORE rebuild to prove shadow-clear safety!
      val poisonWoId = WorkOrderId("wo-stale-poison-in-green")
      val existingWo = queryStore
        .getWorkOrder(woId)
        .fold(e => fail(s"$e"), _.getOrElse(fail(s"Missing live WorkOrderView for $woId")))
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

      // 2. Continuously read from separate queryStore (queryPool) throughout rebuild to prove zero reader interruption!
      val keepReading = new AtomicBoolean(true)
      val readSuccessCount = new AtomicInteger(0)
      val readErrorRef = new AtomicReference[Option[String]](None)
      val readerThread = new Thread(
        () => {
          while (keepReading.get()) {
            val check = for {
              status <- queryStore.servingStatus()
              woOpt <- queryStore.getWorkOrder(woId)
              lotOpt <- queryStore.getLot(origLotId)
            } yield (status, woOpt, lotOpt)
            check match {
              case Right((_, Some(wo), Some(lot)))
                  if wo.phase == ReadSideConstants.PhaseActive && lot.inFlightItems == 20L =>
                readSuccessCount.incrementAndGet()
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

      val midRebuildStatusRef = new AtomicReference[Option[ReadSideServingStatus]](None)
      val rebuilt =
        try {
          val fut = MonarchJdbcProjection.rebuildBlueGreenFromJournal(
            system = testKit.system,
            store = projStore,
            operatorId = "op-pg-sre",
            reason = "pg-blue-green-probe",
            nowMillis = BaseTs + 500L,
            configuredAreaCapacities = Map(areaId -> areaCap),
            onShadowPrepared = Some { st =>
              midRebuildStatusRef.set(Some(st))
              // Give the concurrent live reader thread time to observe Blue while Green is rebuilding
              Thread.sleep(120L)
            }
          )
          Await.result(fut, 20.seconds).fold(e => fail(s"PG Blue-Green rebuild failed: $e"), identity)
        } finally {
          keepReading.set(false)
          readerThread.join(3000L)
        }

      // 3. Assert zero reader errors, honest REPLAY slot metadata, cleared poison rows, and exact offset parity!
      assert(readErrorRef.get().isEmpty, s"Live reader failed during rebuild: ${readErrorRef.get()}")
      assert(readSuccessCount.get() >= 5, s"Expected >= 5 uninterrupted live reads, got ${readSuccessCount.get()}")

      val midStatus = midRebuildStatusRef.get().getOrElse(fail("Expected honest servingStatus during rebuild"))
      assert(midStatus.servingSlot == BlueGreenSlot.Blue)
      assert(midStatus.rebuildTargetSlot == Some(BlueGreenSlot.Green))
      assert(
        midStatus.lifecycle == ProjectionLifecycle.Rebuilding(
          None,
          ShadowBuildStatus.Building,
          "op-pg-sre",
          "pg-blue-green-probe"
        )
      )

      // Separate queryStore immediately observes the atomic Blue -> Green swap with zero poison rows!
      val afterSwapStatus = queryStore.servingStatus().fold(e => fail(s"$e"), identity)
      assert(afterSwapStatus.servingSlot == BlueGreenSlot.Green)
      assert(afterSwapStatus.rebuildTargetSlot.isEmpty)
      assert(afterSwapStatus.lifecycle == ProjectionLifecycle.Running)
      assert(afterSwapStatus.lastGlobalSeq == 10L)
      assert(rebuilt.activeSlot == BlueGreenSlot.Green)
      assert(
        queryStore.getWorkOrder(poisonWoId) == Right(None),
        "Stale poison row in Green MUST have been cleared before replay"
      )
      assert(
        queryStore.getWorkOrder(woId).fold(e => fail(s"$e"), _.map(_.phase)) == Some(ReadSideConstants.PhaseActive)
      )
      assert(queryPgOffset(queryDs) == Some(10L))
      assert(InvariantValidator.findFirstBreach(queryStore.loadState().fold(e => fail(s"$e"), identity)).isEmpty)
    } finally {
      testKit.shutdownTestKit()
      queryStore.close()
      projStore.close()
      queryDs.close()
      projectionDs.close()
    }
  }
}

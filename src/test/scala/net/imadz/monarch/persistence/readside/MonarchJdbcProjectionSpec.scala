package net.imadz.monarch.persistence.readside

import akka.actor.testkit.typed.scaladsl.ActorTestKit
import akka.projection.ProjectionBehavior
import akka.projection.eventsourced.EventEnvelope
import com.typesafe.config.ConfigFactory
import com.zaxxer.hikari.{HikariConfig, HikariDataSource}
import net.imadz.monarch.domain._
import net.imadz.monarch.persistence.controlplane._
import net.imadz.monarch.persistence.controlplane.ControlPlaneCommand._
import net.imadz.monarch.persistence.equipment._
import net.imadz.monarch.persistence.equipment.EquipmentManagerCommand._
import net.imadz.monarch.persistence.lot._
import net.imadz.monarch.persistence.workorder._
import org.scalatest.funsuite.AnyFunSuite

import java.nio.file.Files
import java.time.Instant
import scala.concurrent.duration._
import scala.util.Using

/** Real end-to-end integration test proving `R-22` & `R-23`: Real write-side `EventSourcedBehavior` actors
  * (`WorkOrderEntity`, `LotEntity`, `EquipmentManager`, `ControlPlaneActor`) persist Protobuf events into H2 via
  * `akka-persistence-jdbc 5.1.0` (`jdbc-journal` + `event_tag`), and `MonarchJdbcProjection.exactlyOnce`
  * (`akka-projection-jdbc 1.2.5` + `JdbcReadJournal`) projects them into `JdbcReadSideStore` in the SAME ACID
  * transaction as `akka_projection_offset_store` with zero `InvariantValidator` breaches.
  */
final class MonarchJdbcProjectionSpec extends AnyFunSuite {

  private val BaseTs: Long = 1700000000000L

  private def buildJdbcConfig(jdbcUrl: String): com.typesafe.config.Config =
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
           |  max-buffer-size = 200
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

  private def openDataSource(jdbcUrl: String): HikariDataSource = {
    val cfg = new HikariConfig()
    cfg.setJdbcUrl(jdbcUrl)
    cfg.setUsername("sa")
    cfg.setPassword("")
    cfg.setDriverClassName(JdbcSqlDialect.H2.jdbcDriverClass)
    cfg.setMaximumPoolSize(4)
    new HikariDataSource(cfg)
  }

  private def initAllTables(ds: HikariDataSource): Unit =
    Using.resource(ds.getConnection()) { conn =>
      assert(JdbcReadSideSchema.createAkkaPersistenceJdbcTablesIfNotExists(conn, JdbcSqlDialect.H2) == Right(()))
      assert(JdbcReadSideSchema.createAkkaProjectionJdbcTablesIfNotExists(conn) == Right(()))
      assert(JdbcReadSideSchema.createReadSideTablesIfNotExists(conn) == Right(()))
    }

  private def queryStoredOffset(ds: HikariDataSource): Option[Long] =
    Using.resource(ds.getConnection()) { conn =>
      Using.resource(conn.createStatement()) { st =>
        Using.resource(st.executeQuery("SELECT current_offset FROM akka_projection_offset_store")) { rs =>
          if (rs.next()) Some(rs.getString(1).toLong) else None
        }
      }
    }

  private def queryTaggedJournalCount(ds: HikariDataSource): Int =
    Using.resource(ds.getConnection()) { conn =>
      Using.resource(conn.createStatement()) { st =>
        Using.resource(st.executeQuery("""SELECT COUNT(*) FROM "event_tag" WHERE "tag" = 'monarch-readside'""")) { rs =>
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

  test("jdbc-persistence-reference.conf is included by reference.conf with PostgreSQL schema isolation defaults") {
    val refCfg = ConfigFactory.load()
    assert(refCfg.getString("jdbc-journal.use-shared-db") == "slick")
    assert(refCfg.getString("jdbc-journal.tables.event_journal.schemaName") == "monarch_journal")
    assert(refCfg.getString("jdbc-journal.tables.event_tag.schemaName") == "monarch_journal")
    assert(refCfg.getString("jdbc-snapshot-store.tables.snapshot.schemaName") == "monarch_journal")
    assert(refCfg.getString("jdbc-read-journal.tables.event_journal.schemaName") == "monarch_journal")
    assert(refCfg.getString("akka-persistence-jdbc.shared-databases.slick.profile") == "slick.jdbc.PostgresProfile$")
    assert(refCfg.getString("akka.projection.jdbc.dialect") == "postgres-dialect")
    assert(refCfg.getString("akka.projection.jdbc.offset-store.schema") == "monarch_readside")
    assert(
      refCfg.getInt("akka.projection.jdbc.blocking-jdbc-dispatcher.thread-pool-executor.fixed-pool-size") ==
        refCfg.getInt("monarch.readside.jdbc.projectionPoolMaxSize")
    )
  }

  test(
    "Real write-side EventSourcedBehaviors -> Protobuf akka-persistence-jdbc -> akka-projection-jdbc (exactlyOnce) -> H2 JdbcReadSideStore with atomic offsets & clean I-1..I-10"
  ) {
    val tmpDir = Files.createTempDirectory("monarch-akka-jdbc-e2e-")
    val jdbcUrl =
      s"jdbc:h2:file:${tmpDir.resolve("monarch_e2e").toAbsolutePath.toString};MODE=PostgreSQL;DATABASE_TO_LOWER=TRUE;DEFAULT_NULL_ORDERING=HIGH;DB_CLOSE_DELAY=-1"
    val ds = openDataSource(jdbcUrl)
    initAllTables(ds)

    val settings = ReadSideProjectionSettings
      .create(30, 50, 5000, 50, jdbcPoolMaxSize = 4, jdbcDialect = JdbcSqlDialect.H2)
      .fold(e => fail(s"$e"), identity)
    val store = JdbcReadSideStore.open(ds, settings).fold(e => fail(s"$e"), identity)
    val testKit = ActorTestKit("monarch-jdbc-e2e", buildJdbcConfig(jdbcUrl))
    try {
      val woId = WorkOrderId("wo-jdbc-1")
      val origLotId = OriginalLotId("lot-orig-jdbc-1")
      val lotId = LotId("lot-jdbc-1")
      val areaId = AreaId("area-jdbc-1")
      val eqId = EquipmentId("eq-jdbc-1")
      val nodeA = NodeId("node-a")
      val pb1 = ProcessBatchId("pb-jdbc-1")
      val pb2 = ProcessBatchId("pb-jdbc-2")
      val execTok = ExecutionTokenId("et-jdbc-1")
      val cpId = ReadSideConstants.ControlPlaneSingletonId
      val baseInstant = Instant.ofEpochMilli(BaseTs)
      val fixedClock: () => Instant = () => baseInstant

      val (signer, pubEntry) = JcaAsymmetricProof.generateEcdsaP256("cp-jdbc", "k1").fold(e => fail(s"$e"), identity)
      val verifier = new KeyRingProofVerifier("cp-jdbc", Vector(pubEntry))

      // 1. Spawn real ControlPlaneActor and execute a full rotation barrier (Initiated -> Ack -> Committed)
      val cpSettings = ControlPlaneSettings
        .create(
          rotationStuckThreshold = 30.seconds,
          rotationEscalateThreshold = 5.minutes,
          rotationResignInterval = 10.seconds,
          genProofTtl = 60.seconds,
          breakpointRemindThreshold = 15.minutes,
          breakpointEscalateThreshold = 60.minutes,
          maxExcludedAreas = 4,
          maxTokenAuditRetained = 50,
          snapshotEvery = 100,
          keepNSnapshots = 2
        )
        .fold(e => fail(s"$e"), identity)
      val cpRef = testKit.spawn(
        ControlPlaneActor(cpId, signer, cpSettings, ControlPlaneCallbacks(), fixedClock),
        "cp-jdbc"
      )
      val cpAdmin = ControlActorContext("op-admin", ControlPlaneRole.ControlAdmin, "jdbc-e2e-rotation")
      val rotProbe = testKit.createTestProbe[Either[RejectCode, UpdateAuthoritativeGeneration]]()
      cpRef ! InitiateRotationCommand(RotationScope.SystemScope, Set(areaId), None, cpAdmin, rotProbe.ref)
      val rotCmd = rotProbe.receiveMessage(10.seconds).fold(e => fail(s"CP init failed: $e"), identity)
      assert(rotCmd.newGeneration == 2L)

      val ackProbe = testKit.createTestProbe[Either[RejectCode, AreaAckResult]]()
      cpRef ! RecordAreaAckCommand(areaId, 2L, ackProbe.ref)
      val ackRes = ackProbe.receiveMessage(10.seconds).fold(e => fail(s"CP ack failed: $e"), identity)
      assert(ackRes.committed)

      // 2. Spawn real WorkOrderEntity and activate WorkOrder
      val conwip = WorkOrderConwipLimit.create(100L, Some(65536L)).fold(e => fail(s"$e"), identity)
      val retPolicy = ActivationRetentionPolicy.create(60000L).fold(e => fail(s"$e"), identity)
      val woSettings = WorkOrderSettings.create(conwip, retPolicy, 100, 2).fold(e => fail(s"$e"), identity)
      val woRef = testKit.spawn(
        WorkOrderEntity(woId, woSettings, WorkOrderCallbacks(), fixedClock),
        "wo-jdbc"
      )
      val woProbe = testKit.createTestProbe[Either[RejectCode, WorkOrderActivationReply]]()
      woRef ! WorkOrderCommand.ActivateWorkOrderCommand(
        request = ActivationRequest(ActivationKey("ak-jdbc-1"), woId, "fp-jdbc-1", None),
        conwipLimit = None,
        totalRegisteredItems = Some(20L),
        totalRegisteredAmountMinor = Some(2000L),
        replyTo = woProbe.ref
      )
      val woAct = woProbe.receiveMessage(10.seconds).fold(e => fail(s"WO activate failed: $e"), identity)
      assert(woAct.view.phase == ReadSideConstants.PhaseActive)

      // 3. Spawn real LotEntity, initialize Lot with real ECDSA-signed token, and dispatch 2 ProcessBatches
      val lotSettings =
        LotSettings.create(30.seconds, 128, EnvelopeBudget.Default, 3, 100, 2).fold(e => fail(s"$e"), identity)
      val issuedTokProbe = testKit.createTestProbe[Either[RejectCode, IssueToken]]()
      cpRef ! IssueTokenCommand(
        LotTokenScope(woId, lotId, Some(areaId)),
        baseInstant.plusSeconds(300),
        ControlActorContext("op-tok", ControlPlaneRole.ControlOperator, "issue-lot-token"),
        issuedTokProbe.ref
      )
      val issuedToken = issuedTokProbe.receiveMessage(10.seconds).fold(e => fail(s"Token issue failed: $e"), _.token)
      val lotRef = testKit.spawn(
        LotEntity(origLotId, lotId, woId, lotSettings, verifier, LotCallbacks(), fixedClock),
        "lot-jdbc"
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
      val lotInit = lotProbe.receiveMessage(10.seconds).fold(e => fail(s"Lot init failed: $e"), identity)
      assert(lotInit.emittedEvents == Vector("LotInitialized"))

      lotRef ! LotCommand.DispatchProcessBatchCommand(pb1, nodeA, execTok, 10L, 1000L, replyTo = lotProbe.ref)
      val d1 = lotProbe.receiveMessage(10.seconds).fold(e => fail(s"Dispatch 1 failed: $e"), identity)
      assert(d1.view.inFlightItems == 10L)

      lotRef ! LotCommand.DispatchProcessBatchCommand(pb2, nodeA, execTok, 10L, 1000L, replyTo = lotProbe.ref)
      val d2 = lotProbe.receiveMessage(10.seconds).fold(e => fail(s"Dispatch 2 failed: $e"), identity)
      assert(d2.view.inFlightItems == 20L)

      // 4. Spawn real EquipmentManager with WithinWorkOrder grouping policy, register 2 batches from SAME WO, pull grouped!
      val areaCap = Capacity.create(100L, 16384L, 50L, 4).fold(e => fail(s"$e"), identity)
      val mgrSettings = EquipmentManagerSettings
        .create(
          capacity = areaCap,
          groupingPolicy = GroupingPolicy.WithinWorkOrder(),
          maxInAreaRedispatches = 1,
          hostGenAckTimeout = 2.seconds,
          hostGenRetryInterval = 200.millis,
          snapshotEvery = 100,
          keepNSnapshots = 2
        )
        .fold(e => fail(s"$e"), identity)
      val mgrRef = testKit.spawn(
        EquipmentManager[WholeBatchInput[String], String](
          areaId = areaId,
          settings = mgrSettings,
          proofVerifier = verifier,
          clock = fixedClock
        ),
        "area-jdbc"
      )
      def mkReg(pb: ProcessBatchId): AreaBatchRegistration[WholeBatchInput[String]] = {
        val manifest = BatchManifest(pb, origLotId, lotId, 10L, 1000L, Vector.empty)
        val input = WholeBatchInput(s"payload-${pb.value}", manifest)
        val batch = ProcessBatch[WholeBatchInput[String], String](pb, woId, origLotId, lotId, areaId, input)
        AreaBatchRegistration(batch, 256L, GroupKey("g-same-wo"))
      }
      val regProbe = testKit.createTestProbe[Either[RejectCode, EquipmentManagerView]]()
      mgrRef ! RegisterBatchCommand(mkReg(pb1), eqId, regProbe.ref)
      val r1 = regProbe.receiveMessage(10.seconds).fold(e => fail(s"Reg 1 failed: $e"), identity)
      assert(r1.usedItems == 10L)

      mgrRef ! RegisterBatchCommand(mkReg(pb2), eqId, regProbe.ref)
      val r2 = regProbe.receiveMessage(10.seconds).fold(e => fail(s"Reg 2 failed: $e"), identity)
      assert(r2.usedItems == 20L)

      val pullProbe = testKit.createTestProbe[Either[RejectCode, AreaPullResult]]()
      mgrRef ! PullBatchCommand(eqId, true, None, pullProbe.ref)
      val pullRes = pullProbe.receiveMessage(10.seconds).fold(e => fail(s"Pull failed: $e"), identity)
      assert(pullRes.grouped)
      assert(pullRes.batches.map(_.processBatchId) == Vector(pb1, pb2))
      assert(pullRes.batches.map(_.workOrderId).distinct == Vector(woId))

      // Verify events actually landed in H2 event_tag table under 'monarch-readside'
      // 2 CP rotation (Initiated + Committed) + 1 CP TokenIssuedAudit + 1 WO + 3 Lot + 3 Area = 10 persisted Protobuf events
      val taggedCount = queryTaggedJournalCount(ds)
      assert(taggedCount == 10)

      // 5. Start REAL Akka Projection JDBC (JdbcProjection.exactlyOnce) consuming from JdbcReadJournal
      val projection = MonarchJdbcProjection.exactlyOnce(
        system = testKit.system,
        dataSource = ds,
        store = store,
        configuredAreaCapacities = Map(areaId -> areaCap)
      )
      val projActor = testKit.spawn(ProjectionBehavior(projection), "monarch-jdbc-projection")

      val caughtUp = pollUntil(System.nanoTime() + 15.seconds.toNanos) {
        store.loadState().fold(_ => false, st => st.lastGlobalSeq == taggedCount.toLong)
      }
      assert(caughtUp, s"Expected projection to catch up to $taggedCount events, state=${store.loadState()}")

      // Verify exact projected read tables, atomic offset store, and ZERO invariant breaches (including same-WO grouping!)
      val projected = store.loadState().fold(e => fail(s"$e"), identity)
      assert(projected.lifecycle == ProjectionLifecycle.Running)
      assert(projected.lastGlobalSeq == taggedCount.toLong)
      assert(projected.controlPlane.systemGeneration == 2L)
      assert(projected.controlPlane.activeBarrier.isEmpty)
      assert(projected.controlPlane.issuedTokenAudits.size == 1)
      assert(projected.workOrders(woId).phase == ReadSideConstants.PhaseActive)
      assert(projected.workOrders(woId).totalRegisteredItems == 20L)
      assert(projected.lots(origLotId).inFlightItems == 20L)
      assert(projected.areas(areaId).allocatedItems == 20L)
      assert(projected.areas(areaId).inFlightItems == 20L)
      assert(projected.areas(areaId).queuedItems == 0L)
      assert(projected.areas(areaId).usedBytes == 512L)
      assert(projected.groupingLoadCount == 1L)
      assert(projected.splitMergeEdges.size == 1)
      assert(projected.splitMergeEdges.head.edgeKind == SplitMergeEdgeKind.GroupingLoad)
      assert(projected.splitMergeEdges.head.fromIds == Vector(pb1.value, pb2.value))
      assert(InvariantValidator.findFirstBreach(projected).isEmpty)
      // Step 2 single watermark parity: monarch_rs_projection_meta.last_global_seq == akka_projection_offset_store.current_offset
      assert(queryStoredOffset(ds) == Some(projected.lastGlobalSeq))
      assert(
        store.servingStatus() == Right(
          ReadSideServingStatus(BlueGreenSlot.Blue, ProjectionLifecycle.Running, projected.lastGlobalSeq, None)
        )
      )

      // 6. Stop and restart projection -> resumes idempotently from akka_projection_offset_store without duplicating rows
      testKit.stop(projActor)
      val restartedActor = testKit.spawn(ProjectionBehavior(projection), "monarch-jdbc-projection-restarted")
      Thread.sleep(300L)
      val afterRestart = store.loadState().fold(e => fail(s"$e"), identity)
      assert(afterRestart.lastGlobalSeq == projected.lastGlobalSeq)
      assert(queryStoredOffset(ds) == Some(afterRestart.lastGlobalSeq))
      assert(afterRestart.timeline.size == projected.timeline.size)
      assert(afterRestart.groupingLoadCount == 1L)
      assert(InvariantValidator.findFirstBreach(afterRestart).isEmpty)
      testKit.stop(restartedActor)

      // 7. Audited Blue-Green rebuild directly from JdbcReadJournal with honest servingStatus & exact offset parity
      val observedStatusDuringRebuild =
        new java.util.concurrent.atomic.AtomicReference[Option[ReadSideServingStatus]](None)
      val rebuildFut = MonarchJdbcProjection.rebuildBlueGreenFromJournal(
        system = testKit.system,
        store = store,
        operatorId = "op-sre",
        reason = "blue-green-parity-check",
        nowMillis = BaseTs + 500L,
        configuredAreaCapacities = Map(areaId -> areaCap),
        onShadowPrepared = Some(st => observedStatusDuringRebuild.set(Some(st)))
      )
      val rebuilt =
        scala.concurrent.Await.result(rebuildFut, 15.seconds).fold(e => fail(s"Rebuild failed: $e"), identity)
      // During rebuild, live readers were honestly told they were reading old slot Blue while Green was rebuilding!
      val midStatus = observedStatusDuringRebuild.get().getOrElse(fail("Expected onShadowPrepared status"))
      assert(midStatus.servingSlot == BlueGreenSlot.Blue)
      assert(midStatus.rebuildTargetSlot == Some(BlueGreenSlot.Green))
      assert(
        midStatus.lifecycle == ProjectionLifecycle.Rebuilding(
          None,
          ShadowBuildStatus.Building,
          "op-sre",
          "blue-green-parity-check"
        )
      )
      // After atomic swap, active slot is Green and lastGlobalSeq == akka_projection_offset_store.current_offset!
      assert(rebuilt.activeSlot == BlueGreenSlot.Green)
      assert(rebuilt.lastGlobalSeq == projected.lastGlobalSeq)
      assert(queryStoredOffset(ds) == Some(rebuilt.lastGlobalSeq))
      assert(rebuilt.groupingLoadCount == 1L)
      assert(InvariantValidator.findFirstBreach(rebuilt).isEmpty)

      // 8. Non-Sequence offset rejected fail-closed; unknown event halts UnknownEventType
      assert(
        MonarchJdbcProjection.extractSequenceOffset(akka.persistence.query.NoOffset) ==
          Left(CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionInvalidGlobalSeq))
      )
      val unknownAdapted = MonarchJdbcProjection
        .adaptEventEnvelope(
          rebuilt,
          EventEnvelope(
            offset = akka.persistence.query.Sequence(99L),
            persistenceId = "unknown-1",
            sequenceNr = 1L,
            event = "unexpected-unregistered-event",
            timestamp = BaseTs + 999L
          )
        )
        .fold(e => fail(s"$e"), identity)
      ReadSideFold.ingestJournalOffsetEnvelope(rebuilt, unknownAdapted) match {
        case ProjectionOutcome.Transitioned("projectionPhase", ProjectionLifecycle.HaltedPhaseName, halted) =>
          assert(halted.lifecycle == ProjectionLifecycle.Halted(HaltCause.UnknownEventType))
        case other =>
          fail(s"Expected Halted(UnknownEventType) on unknown event, got $other")
      }
    } finally {
      testKit.shutdownTestKit()
      store.close()
      ds.close()
    }
  }
}

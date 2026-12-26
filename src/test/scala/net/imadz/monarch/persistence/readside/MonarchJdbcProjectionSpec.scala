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
import net.imadz.monarch.persistence.equipment.EquipmentHostCommand._
import net.imadz.monarch.persistence.equipment.EquipmentManagerCommand._
import net.imadz.monarch.persistence.lot._
import net.imadz.monarch.persistence.workorder._
import org.scalatest.funsuite.AnyFunSuite

import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.Files
import java.time.Instant
import scala.concurrent.{Await, Future}
import scala.concurrent.duration._
import scala.util.Using

/** Real end-to-end integration test on H2 (`MODE=PostgreSQL` local/fast profile) proving `R-22` & `R-23`:
  *   - All 5 write-side `EventSourcedBehavior` actors (`ControlPlaneActor`, `WorkOrderEntity`, `LotEntity`,
  *     `EquipmentManager`, `EquipmentHost`) persist Protobuf events into H2 via `akka-persistence-jdbc 5.1.0`.
  *   - Sole production `MonarchJdbcProjection.exactlyOnce` (`akka-projection-jdbc 1.2.5`) owns 100% of TX lifecycle and
  *     slot-scoped `akka_projection_offset_store` updates (`HandlerRecoveryStrategy.fail`).
  *   - Blue-Green rebuild runs a standard `MonarchJdbcProjection.exactlyOnce(..., targetSlot = Green)` and commits via
  *     1-row atomic CAS `store.commitBlueGreenSwap(Blue)` with zero manual offset SQL.
  *   - Negative probe: `Halted` / `Rebuilding` slot fails closed and NEVER advances `akka_projection_offset_store`.
  */
final class MonarchJdbcProjectionSpec extends AnyFunSuite {

  private val BaseTs: Long = 1700000000000L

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
      Future.successful(Right(Some(ExternalTicketRef("tkt-1"))))
    override def pause(): Future[Either[RejectCode, Unit]] = Future.successful(Right(()))
    override def resume(): Future[Either[RejectCode, Unit]] = Future.successful(Right(()))
    override def gracefulStop(): Future[Either[RejectCode, Unit]] = Future.successful(Right(()))
    override def abort(): Future[Either[RejectCode, Unit]] = Future.successful(Right(()))
    override def onPassivate(): Future[Either[RejectCode, Unit]] = Future.successful(Right(()))
    override def onRecoveryCompleted(ctx: RecoveryContext[String]): Future[Either[RejectCode, Unit]] =
      Future.successful(Right(()))
  }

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

  private def queryStoredOffset(ds: HikariDataSource, slot: BlueGreenSlot): Option[Long] = {
    val projKey = MonarchJdbcProjection.projectionId(slot).key
    Using.resource(ds.getConnection()) { conn =>
      Using.resource(
        conn.prepareStatement(
          "SELECT current_offset FROM akka_projection_offset_store WHERE projection_name = ? AND projection_key = ?"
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
    "All 5 real EventSourcedBehaviors -> Protobuf akka-persistence-jdbc -> native akka-projection-jdbc (exactlyOnce) -> H2 JdbcReadSideStore + native Blue-Green swap & Halted non-advancement"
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

      // 1. ControlPlaneActor (2 rotation events + 1 TokenIssuedAudit)
      val cpSettings = ControlPlaneSettings
        .create(30.seconds, 5.minutes, 10.seconds, 60.seconds, 15.minutes, 60.minutes, 4, 50, 100, 2)
        .fold(e => fail(s"$e"), identity)
      val cpRef =
        testKit.spawn(ControlPlaneActor(cpId, signer, cpSettings, ControlPlaneCallbacks(), fixedClock), "cp-jdbc")
      val cpAdmin = ControlActorContext("op-admin", ControlPlaneRole.ControlAdmin, "jdbc-e2e-rotation")
      val rotProbe = testKit.createTestProbe[Either[RejectCode, UpdateAuthoritativeGeneration]]()
      cpRef ! InitiateRotationCommand(RotationScope.SystemScope, Set(areaId), None, cpAdmin, rotProbe.ref)
      val rotCmd = rotProbe.receiveMessage(10.seconds).fold(e => fail(s"$e"), identity)
      assert(rotCmd.newGeneration == 2L)

      val ackProbe = testKit.createTestProbe[Either[RejectCode, AreaAckResult]]()
      cpRef ! RecordAreaAckCommand(areaId, 2L, ackProbe.ref)
      assert(ackProbe.receiveMessage(10.seconds).fold(e => fail(s"$e"), _.committed))

      // 2. WorkOrderEntity (1 event)
      val conwip = WorkOrderConwipLimit.create(100L, Some(65536L)).fold(e => fail(s"$e"), identity)
      val retPolicy = ActivationRetentionPolicy.create(60000L).fold(e => fail(s"$e"), identity)
      val woSettings = WorkOrderSettings.create(conwip, retPolicy, 100, 2).fold(e => fail(s"$e"), identity)
      val woRef = testKit.spawn(WorkOrderEntity(woId, woSettings, WorkOrderCallbacks(), fixedClock), "wo-jdbc")
      val woProbe = testKit.createTestProbe[Either[RejectCode, WorkOrderActivationReply]]()
      woRef ! WorkOrderCommand.ActivateWorkOrderCommand(
        ActivationRequest(ActivationKey("ak-jdbc-1"), woId, "fp-jdbc-1", None),
        None,
        Some(20L),
        Some(2000L),
        woProbe.ref
      )
      assert(woProbe.receiveMessage(10.seconds).fold(e => fail(s"$e"), _.view.phase) == ReadSideConstants.PhaseActive)

      // 3. LotEntity (3 events)
      val lotSettings =
        LotSettings.create(30.seconds, 128, EnvelopeBudget.Default, 3, 100, 2).fold(e => fail(s"$e"), identity)
      val issuedTokProbe = testKit.createTestProbe[Either[RejectCode, IssueToken]]()
      cpRef ! IssueTokenCommand(
        LotTokenScope(woId, lotId, Some(areaId)),
        baseInstant.plusSeconds(300),
        ControlActorContext("op-tok", ControlPlaneRole.ControlOperator, "issue-lot-token"),
        issuedTokProbe.ref
      )
      val issuedToken = issuedTokProbe.receiveMessage(10.seconds).fold(e => fail(s"$e"), _.token)
      val lotRef =
        testKit.spawn(LotEntity(origLotId, lotId, woId, lotSettings, verifier, LotCallbacks(), fixedClock), "lot-jdbc")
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

      // 4. EquipmentManager (3 events)
      val areaCap = Capacity.create(100L, 16384L, 50L, 4).fold(e => fail(s"$e"), identity)
      val mgrSettings = EquipmentManagerSettings
        .create(areaCap, GroupingPolicy.WithinWorkOrder(), 1, 2.seconds, 200.millis, 100, 2)
        .fold(e => fail(s"$e"), identity)
      val mgrRef = testKit.spawn(
        EquipmentManager[WholeBatchInput[String], String](areaId, mgrSettings, verifier, clock = fixedClock),
        "area-jdbc"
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
        AreaBatchRegistration(batch, 256L, GroupKey("g-same-wo"))
      }
      val regProbe = testKit.createTestProbe[Either[RejectCode, EquipmentManagerView]]()
      mgrRef ! RegisterBatchCommand(mkReg(pb1), eqId, regProbe.ref)
      assert(regProbe.receiveMessage(10.seconds).fold(e => fail(s"$e"), _.usedItems) == 10L)
      mgrRef ! RegisterBatchCommand(mkReg(pb2), eqId, regProbe.ref)
      assert(regProbe.receiveMessage(10.seconds).fold(e => fail(s"$e"), _.usedItems) == 20L)
      val pullProbe = testKit.createTestProbe[Either[RejectCode, AreaPullResult]]()
      mgrRef ! PullBatchCommand(eqId, true, None, pullProbe.ref)
      val pullRes = pullProbe.receiveMessage(10.seconds).fold(e => fail(s"$e"), identity)
      assert(pullRes.grouped)

      // 5. EquipmentHost (5th write-side aggregate: GenSync + Prepare + Start = 5 real Protobuf events, testing baseline startGen=(2,1,1,1)!)
      val hostSettings = EquipmentHostSettings
        .create(codecSettings, 5.minutes, 5.minutes, 50.millis, 2, None, 100, 2)
        .fold(e => fail(s"$e"), identity)
      val hostRef = testKit.spawn(
        EquipmentHost[String, String](
          eqId,
          areaId,
          noopBehavior,
          new StringPayloadCodec("h2.host.in"),
          new StringPayloadCodec("h2.host.fb"),
          verifier,
          hostSettings,
          clock = fixedClock
        ),
        "host-jdbc"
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
        pullRes.equipmentAreaBatchId,
        "h2-batch-in",
        issuedToken,
        hostCmdProbe.ref
      )
      assert(hostCmdProbe.receiveMessage(10.seconds) == HostCommandReply.TransitionCompleted(EquipmentState.Ready))
      hostRef ! StartCommand(issuedToken, hostCmdProbe.ref)
      assert(hostCmdProbe.receiveMessage(10.seconds) == HostCommandReply.TransitionCompleted(EquipmentState.Running))

      val taggedCount = queryTaggedJournalCount(ds)
      assert(taggedCount == 15)

      // 6. Standard Akka Projection JDBC (exactlyOnce) targeting slot Blue
      val blueProjection = MonarchJdbcProjection.exactlyOnce(
        system = testKit.system,
        dataSource = ds,
        store = store,
        targetSlot = BlueGreenSlot.Blue,
        configuredAreaCapacities = Map(areaId -> areaCap)
      )
      val blueActor = testKit.spawn(ProjectionBehavior(blueProjection), "monarch-jdbc-blue")

      assert(
        pollUntil(System.nanoTime() + 15.seconds.toNanos) {
          store.loadState().fold(_ => false, _.lastGlobalSeq == 15L)
        },
        s"Expected Blue projection to catch up to 15 events, state=${store.loadState()}"
      )

      val projected = store.loadState().fold(e => fail(s"$e"), identity)
      assert(projected.lifecycle == ProjectionLifecycle.Running)
      assert(projected.lastGlobalSeq == 15L)
      assert(queryStoredOffset(ds, BlueGreenSlot.Blue) == Some(15L))
      assert(
        projected.invariantWitness.hostAuthGenByUnit.get(eqId).flatMap(_.get(ReadSideMessages.ScopeSystem)) == Some(2L)
      )
      val projectedUnit = projected
        .areas(areaId)
        .units
        .find(_.equipmentId == eqId)
        .getOrElse(fail("Expected EquipmentHost unit row after Prepare + Start"))
      assert(projectedUnit.executionState == ReadSideConstants.ExecRunning)
      assert(projectedUnit.occupancyPhase == ReadSideConstants.OccOccupied)
      assert(projectedUnit.activeAreaBatchId == Some(pullRes.equipmentAreaBatchId))
      assert(projectedUnit.externalTicketRef == Some("tkt-1"))
      assert(projectedUnit.lastProvenanceAnchor.map(_.enteredAtMillis) == Some(BaseTs))
      assert(projected.groupingLoadCount == 1L)
      assert(InvariantValidator.findFirstBreach(projected).isEmpty)

      // Restart idempotency on Blue
      testKit.stop(blueActor)
      val blueRestarted = testKit.spawn(ProjectionBehavior(blueProjection), "monarch-jdbc-blue-restarted")
      Thread.sleep(250L)
      assert(store.loadState().map(_.lastGlobalSeq) == Right(15L))
      assert(queryStoredOffset(ds, BlueGreenSlot.Blue) == Some(15L))
      testKit.stop(blueRestarted)

      // 7. Native Akka Projection Blue-Green Rebuild Cycle 1 (Blue -> Green)
      val (oldSlot, shadowSlot, midStatus) = store
        .startShadowRebuild("op-sre", "native-akka-projection-rebuild-c1")
        .fold(e => fail(s"$e"), identity)
      assert(oldSlot == BlueGreenSlot.Blue && shadowSlot == BlueGreenSlot.Green)
      assert(midStatus.servingSlot == BlueGreenSlot.Blue && midStatus.rebuildTargetSlot == Some(BlueGreenSlot.Green))

      val greenProjection = MonarchJdbcProjection.exactlyOnce(
        system = testKit.system,
        dataSource = ds,
        store = store,
        targetSlot = BlueGreenSlot.Green,
        configuredAreaCapacities = Map(areaId -> areaCap)
      )
      val greenActor = testKit.spawn(ProjectionBehavior(greenProjection), "monarch-jdbc-green")
      assert(
        pollUntil(System.nanoTime() + 15.seconds.toNanos) {
          store.loadStateForSlot(BlueGreenSlot.Green).fold(_ => false, _.lastGlobalSeq == 15L)
        }
      )
      assert(store.verifyShadowSlot() == Right(true))
      // Swap before markShadowReady MUST fail closed while ShadowBuildStatus.Building
      assert(
        store.commitBlueGreenSwap(BlueGreenSlot.Blue) ==
          Left(CoreRejectCodes.harmless(ReadSideRejectCodes.StoreFailure))
      )
      val readyC1 = store.markShadowReady(BlueGreenSlot.Blue).fold(e => fail(s"$e"), identity)
      assert(
        readyC1.lifecycle == ProjectionLifecycle.Rebuilding(
          None,
          ShadowBuildStatus.Ready,
          "op-sre",
          "native-akka-projection-rebuild-c1"
        )
      )
      assert(store.commitBlueGreenSwap(BlueGreenSlot.Blue) == Right(BlueGreenSlot.Green))

      // Emit new event #16 while Green is live -> Green advances to 16 while Blue still holds stale Akka offset 15!
      val tokProbe2 = testKit.createTestProbe[Either[RejectCode, IssueToken]]()
      cpRef ! IssueTokenCommand(
        LotTokenScope(woId, lotId, Some(areaId)),
        baseInstant.plusSeconds(600),
        ControlActorContext("op-tok-2", ControlPlaneRole.ControlOperator, "event-16-on-green"),
        tokProbe2.ref
      )
      val issued2 = tokProbe2.receiveMessage(10.seconds).fold(e => fail(s"IssueToken #16 failed: $e"), identity)
      assert(issued2.token.scope == LotTokenScope(woId, lotId, Some(areaId)))
      assert(issued2.token.generations.system == 2L)
      assert(queryTaggedJournalCount(ds) == 16)
      assert(
        pollUntil(System.nanoTime() + 15.seconds.toNanos) {
          store.loadState().fold(_ => false, _.lastGlobalSeq == 16L)
        }
      )
      assert(queryStoredOffset(ds, BlueGreenSlot.Green) == Some(16L))
      assert(queryStoredOffset(ds, BlueGreenSlot.Blue) == Some(15L))
      testKit.stop(greenActor)

      // 8. Cycle 2 Rebuild (Green -> Blue): clear stale Blue offset via official ProjectionManagement.clearOffset!
      val (oldSlot2, shadowSlot2, _) = store
        .startShadowRebuild("op-sre", "native-akka-projection-rebuild-c2")
        .fold(e => fail(s"$e"), identity)
      assert(oldSlot2 == BlueGreenSlot.Green && shadowSlot2 == BlueGreenSlot.Blue)
      val _ = Await.result(
        MonarchJdbcProjection.clearSlotOffset(testKit.system, ds, BlueGreenSlot.Blue),
        10.seconds
      )
      assert(queryStoredOffset(ds, BlueGreenSlot.Blue) == None)

      val blueCycle2Actor = testKit.spawn(ProjectionBehavior(blueProjection), "monarch-jdbc-blue-cycle2")
      assert(
        pollUntil(System.nanoTime() + 15.seconds.toNanos) {
          store.loadStateForSlot(BlueGreenSlot.Blue).fold(_ => false, _.lastGlobalSeq == 16L)
        },
        s"Cycle 2 Blue rebuild did not replay 1..16 cleanly, state=${store.loadStateForSlot(BlueGreenSlot.Blue)}"
      )
      assert(store.verifyShadowSlot() == Right(true))
      val readyC2 = store.markShadowReady(BlueGreenSlot.Green).fold(e => fail(s"$e"), identity)
      assert(
        readyC2.lifecycle == ProjectionLifecycle.Rebuilding(
          None,
          ShadowBuildStatus.Ready,
          "op-sre",
          "native-akka-projection-rebuild-c2"
        )
      )
      assert(store.commitBlueGreenSwap(BlueGreenSlot.Green) == Right(BlueGreenSlot.Blue))
      val afterCycle2 = store.loadState().fold(e => fail(s"$e"), identity)
      assert(afterCycle2.activeSlot == BlueGreenSlot.Blue)
      assert(afterCycle2.lastGlobalSeq == 16L)
      assert(afterCycle2.controlPlane.issuedTokenAudits.size == 2)
      assert(queryStoredOffset(ds, BlueGreenSlot.Blue) == Some(16L))
      assert(InvariantValidator.findFirstBreach(afterCycle2).isEmpty)
      testKit.stop(blueCycle2Actor)

      // 9. Negative Probe: Halted slot MUST NOT advance akka_projection_offset_store when new journal event #17 arrives!
      assert(
        store.saveState(afterCycle2.copy(lifecycle = ProjectionLifecycle.Halted(HaltCause.InvariantViolation))) ==
          Right(())
      )
      cpRef ! IssueTokenCommand(
        LotTokenScope(woId, lotId, Some(areaId)),
        baseInstant.plusSeconds(900),
        ControlActorContext("op-tok-3", ControlPlaneRole.ControlOperator, "event-17-while-halted"),
        tokProbe2.ref
      )
      val issued3 = tokProbe2.receiveMessage(10.seconds).fold(e => fail(s"IssueToken #17 failed: $e"), identity)
      assert(issued3.token.scope == LotTokenScope(woId, lotId, Some(areaId)))
      assert(issued3.token.generations.system == 2L)
      assert(queryTaggedJournalCount(ds) == 17)

      val haltedActor = testKit.spawn(ProjectionBehavior(blueProjection), "monarch-jdbc-blue-halted")
      Thread.sleep(500L)
      assert(queryStoredOffset(ds, BlueGreenSlot.Blue) == Some(16L))
      assert(store.loadState().map(_.lastGlobalSeq) == Right(16L))
      assert(store.loadState().map(_.lifecycle) == Right(ProjectionLifecycle.Halted(HaltCause.InvariantViolation)))
      testKit.stop(haltedActor)

      // 10. Non-Sequence offset rejected fail-closed
      assert(
        MonarchJdbcProjection.extractSequenceOffset(akka.persistence.query.NoOffset) ==
          Left(CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionInvalidGlobalSeq))
      )
      val unknownAdapted = MonarchJdbcProjection
        .adaptEventEnvelope(
          afterCycle2,
          EventEnvelope(
            offset = akka.persistence.query.Sequence(99L),
            persistenceId = "unknown-1",
            sequenceNr = 1L,
            event = "unexpected-unregistered-event",
            timestamp = BaseTs + 999L
          )
        )
        .fold(e => fail(s"$e"), identity)
      ReadSideFold.ingestJournalOffsetEnvelope(afterCycle2, unknownAdapted) match {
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

  test(
    "Negative Probes (Defect 3 & 6 on H2): poolMaxSize=1 HaltAndRollback avoids deadlock & persists I-3 violation without advancing offset; concurrent pruneTimelineOlderThan never resurrects pruned rows"
  ) {
    val tmpDir = Files.createTempDirectory("monarch-h2-pool1-prune-")
    val jdbcUrl =
      s"jdbc:h2:file:${tmpDir.resolve("monarch_pool1").toAbsolutePath.toString};MODE=PostgreSQL;DATABASE_TO_LOWER=TRUE;DEFAULT_NULL_ORDERING=HIGH;DB_CLOSE_DELAY=-1"
    // Strictly 1 connection in projection HikariCP pool (Defect 3 counterexample!)
    val cfg = new HikariConfig()
    cfg.setJdbcUrl(jdbcUrl)
    cfg.setUsername("sa")
    cfg.setPassword("")
    cfg.setDriverClassName(JdbcSqlDialect.H2.jdbcDriverClass)
    cfg.setMaximumPoolSize(1)
    cfg.setConnectionTimeout(2000L)
    val ds1 = new HikariDataSource(cfg)
    initAllTables(ds1)

    val settings1 = ReadSideProjectionSettings
      .create(30, 50, 2000, 50, jdbcPoolMaxSize = 1, jdbcDialect = JdbcSqlDialect.H2)
      .fold(e => fail(s"$e"), identity)
    val store1 = JdbcReadSideStore.open(ds1, settings1).fold(e => fail(s"$e"), identity)
    val testKit = ActorTestKit(
      "monarch-h2-pool1",
      ConfigFactory
        .parseString("akka.projection.jdbc.blocking-jdbc-dispatcher.thread-pool-executor.fixed-pool-size = 1")
        .withFallback(buildJdbcConfig(jdbcUrl))
    )
    try {
      val woId = WorkOrderId("wo-pool1")
      val origLotId = OriginalLotId("lot-orig-pool1")
      val lotId = LotId("lot-pool1")
      val areaId = AreaId("area-unseeded-pool1")
      val eqId = EquipmentId("eq-pool1")
      val pb1 = ProcessBatchId("pb-pool1")
      val baseInstant = Instant.ofEpochMilli(BaseTs)
      val (signer, pubEntry) = JcaAsymmetricProof.generateEcdsaP256("cp-p1", "k1").fold(e => fail(s"$e"), identity)
      val verifier = new KeyRingProofVerifier("cp-p1", Vector(pubEntry))

      // 1. Emit event #1 (valid ControlPlane TokenIssuedAudit) and event #2 (EquipmentManager AreaBatchRegistered with UNSEEDED area -> I-3 HaltAndRollback!)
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
        "cp-pool1"
      )
      val tokProbe = testKit.createTestProbe[Either[RejectCode, IssueToken]]()
      cpRef ! IssueTokenCommand(
        LotTokenScope(woId, lotId, Some(areaId)),
        baseInstant.plusSeconds(300),
        ControlActorContext("op-p1", ControlPlaneRole.ControlOperator, "pool1-ok"),
        tokProbe.ref
      )
      val issuedPool1 = tokProbe.receiveMessage(10.seconds).fold(e => fail(s"IssueToken pool1 failed: $e"), identity)
      assert(issuedPool1.token.scope == LotTokenScope(woId, lotId, Some(areaId)))
      assert(issuedPool1.token.generations == TokenGenerations(1L, 1L, 1L, 1L))

      val areaCap = Capacity.create(100L, 16384L, 50L, 4).fold(e => fail(s"$e"), identity)
      val mgrSettings = EquipmentManagerSettings
        .create(areaCap, GroupingPolicy.WithinWorkOrder(), 1, 2.seconds, 200.millis, 100, 2)
        .fold(e => fail(s"$e"), identity)
      val mgrRef = testKit.spawn(
        EquipmentManager[WholeBatchInput[String], String](areaId, mgrSettings, verifier, clock = () => baseInstant),
        "area-pool1"
      )
      val regProbe = testKit.createTestProbe[Either[RejectCode, EquipmentManagerView]]()
      val manifest = BatchManifest(pb1, origLotId, lotId, 10L, 1000L, Vector.empty)
      val batch = ProcessBatch[WholeBatchInput[String], String](
        pb1,
        woId,
        origLotId,
        lotId,
        areaId,
        WholeBatchInput("p1", manifest)
      )
      mgrRef ! RegisterBatchCommand(AreaBatchRegistration(batch, 256L, GroupKey("g1")), eqId, regProbe.ref)
      val regView = regProbe.receiveMessage(10.seconds).fold(e => fail(s"RegisterBatch pool1 failed: $e"), identity)
      assert(regView.queuedCount == 1 && regView.usedItems == 10L)

      // Run REAL MonarchJdbcProjection.exactlyOnce on the 1-connection pool with configuredAreaCapacities = Map.empty!
      val projPool1 = MonarchJdbcProjection.exactlyOnce(
        system = testKit.system,
        dataSource = ds1,
        store = store1,
        targetSlot = BlueGreenSlot.Blue,
        configuredAreaCapacities = Map.empty
      )
      val actor1 = testKit.spawn(ProjectionBehavior(projPool1), "proj-pool1-halt")

      // MUST persist Halted(InvariantViolation) + I-3 violation WITHOUT pool self-deadlock AND keep offset at 1!
      assert(
        pollUntil(System.nanoTime() + 10.seconds.toNanos) {
          store1
            .loadState()
            .fold(_ => false, st => st.lifecycle == ProjectionLifecycle.Halted(HaltCause.InvariantViolation))
        },
        s"Expected poolMaxSize=1 HaltAndRollback to persist Halted(I-3) cleanly, state=${store1.loadState()}"
      )
      val halted = store1.loadState().fold(e => fail(s"$e"), identity)
      assert(halted.lastGlobalSeq == 1L)
      assert(queryStoredOffset(ds1, BlueGreenSlot.Blue) == Some(1L))
      assert(halted.violations.size == 1)
      assert(halted.violations.head.invariantCode == ReadSideConstants.InvariantI3)
      assert(halted.violations.head.globalSeq == 2L)
      assert(halted.timeline.size == 1)
      testKit.stop(actor1)

      // 1b. Defect 2 (R-20 sticky Halted): shadow stopping at lastGlobalSeq=1 (< violation.globalSeq=2) MUST NOT swap!
      val (hCur, hShadow, _) = store1.startShadowRebuild("op-h2", "verify-offending-2").fold(e => fail(s"$e"), identity)
      assert(hCur == BlueGreenSlot.Blue && hShadow == BlueGreenSlot.Green)
      val shadowOnlySeq1 = halted.copy(
        activeSlot = BlueGreenSlot.Green,
        lifecycle = ProjectionLifecycle.Running,
        lastGlobalSeq = 1L,
        violations = Vector.empty
      )
      assert(store1.writeShadowState(shadowOnlySeq1) == Right(()))
      assert(store1.verifyShadowSlot() == Right(false))
      assert(
        store1.markShadowReady(BlueGreenSlot.Blue) ==
          Left(CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionShadowVerificationFailed))
      )
      assert(
        store1.commitBlueGreenSwap(BlueGreenSlot.Blue) ==
          Left(CoreRejectCodes.harmless(ReadSideRejectCodes.StoreFailure))
      )
      val abortedHalt = store1.abortShadowRebuild(BlueGreenSlot.Blue).fold(e => fail(s"$e"), identity)
      assert(abortedHalt.lifecycle == ProjectionLifecycle.Halted(HaltCause.InvariantViolation))

      // 2. Concurrent pruneTimelineOlderThan race probe (Defect 6): prune committed between loadFoldState and saveFoldedEvent NEVER resurrects pruned rows!
      val ds2 = openDataSource(jdbcUrl)
      val store2 = JdbcReadSideStore.open(ds2, settings1).fold(e => fail(s"$e"), identity)
      try {
        val oldTs = BaseTs - (40L * ReadSideConstants.MillisPerDay)
        val freshTs = BaseTs - (2L * ReadSideConstants.MillisPerDay)
        val seedTl1 = TimelineView(
          1L,
          oldTs,
          "corr-1",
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
        val seedTl2 = seedTl1.copy(globalSeq = 2L, occurredAtMillis = freshTs, summary = "fresh")
        assert(
          store2.saveState(
            ReadSideProjectionState(
              activeSlot = BlueGreenSlot.Blue,
              lastGlobalSeq = 2L,
              timeline = Vector(seedTl1, seedTl2)
            )
          ) == Right(())
        )

        Using.resource(ds2.getConnection()) { connA =>
          connA.setAutoCommit(false)
          val loadedFold = store2
            .loadFoldStateForSlotInConnection(connA, BlueGreenSlot.Blue)
            .fold(e => fail(s"$e"), identity)
          assert(loadedFold.timeline.isEmpty)

          // Concurrently prune expired row #1 on another connection and commit BEFORE connA saves event #3!
          assert(store2.pruneTimelineOlderThan(BaseTs - (10L * ReadSideConstants.MillisPerDay)) == Right(1))

          val newTl3 = seedTl1.copy(globalSeq = 3L, occurredAtMillis = BaseTs, summary = "new-3")
          assert(
            store2.saveFoldedEventForSlotInConnection(
              connA,
              BlueGreenSlot.Blue,
              loadedFold.copy(lastGlobalSeq = 3L),
              Vector(newTl3)
            ) == Right(())
          )
          connA.commit()
        }

        val afterRace = store2.loadState().fold(e => fail(s"$e"), identity)
        assert(afterRace.timeline.map(_.globalSeq) == Vector(2L, 3L))
      } finally {
        store2.close()
        ds2.close()
      }
    } finally {
      testKit.shutdownTestKit()
      store1.close()
      ds1.close()
    }
  }

  test(
    "Negative Probe (Defect 2): inactive/zombie slot projection fails closed without mutating inactive slot or advancing akka_projection_offset_store when active slot is Running or Halted"
  ) {
    val tmpDir = Files.createTempDirectory("monarch-h2-zombie-slot-")
    val jdbcUrl =
      s"jdbc:h2:file:${tmpDir.resolve("monarch_zombie").toAbsolutePath.toString};MODE=PostgreSQL;DATABASE_TO_LOWER=TRUE;DEFAULT_NULL_ORDERING=HIGH;DB_CLOSE_DELAY=-1"
    val ds = openDataSource(jdbcUrl)
    initAllTables(ds)

    val settings = ReadSideProjectionSettings
      .create(30, 50, 5000, 50, jdbcPoolMaxSize = 4, jdbcDialect = JdbcSqlDialect.H2)
      .fold(e => fail(s"$e"), identity)
    val store = JdbcReadSideStore.open(ds, settings).fold(e => fail(s"$e"), identity)
    val testKit = ActorTestKit("monarch-h2-zombie", buildJdbcConfig(jdbcUrl))
    try {
      val woId = WorkOrderId("wo-zombie-1")
      val lotId = LotId("lot-zombie-1")
      val areaId = AreaId("area-zombie-1")
      val baseInstant = Instant.ofEpochMilli(BaseTs)
      val (signer, _) = JcaAsymmetricProof.generateEcdsaP256("cp-zombie", "k1").fold(e => fail(s"$e"), identity)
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
        "cp-zombie"
      )
      val tokProbe = testKit.createTestProbe[Either[RejectCode, IssueToken]]()
      cpRef ! IssueTokenCommand(
        LotTokenScope(woId, lotId, Some(areaId)),
        baseInstant.plusSeconds(300),
        ControlActorContext("op-z", ControlPlaneRole.ControlOperator, "zombie-seed"),
        tokProbe.ref
      )
      val issued = tokProbe.receiveMessage(10.seconds).fold(e => fail(s"$e"), identity)
      assert(issued.token.generations == TokenGenerations(1L, 1L, 1L, 1L))
      assert(queryTaggedJournalCount(ds) == 1)

      // 1. Active slot Blue is Running (not Rebuilding): a zombie Green projection MUST fail closed!
      val zombieGreenProj = MonarchJdbcProjection.exactlyOnce(
        system = testKit.system,
        dataSource = ds,
        store = store,
        targetSlot = BlueGreenSlot.Green
      )
      val zombieRunningActor = testKit.spawn(ProjectionBehavior(zombieGreenProj), "zombie-green-when-blue-running")
      Thread.sleep(400L)
      assert(queryStoredOffset(ds, BlueGreenSlot.Green) == None)
      assert(store.loadStateForSlot(BlueGreenSlot.Green).map(_.lastGlobalSeq) == Right(0L))
      assert(store.activeSlot() == Right(BlueGreenSlot.Blue))
      testKit.stop(zombieRunningActor)

      // Direct connection-level check returns exact PROJECTION_NOT_REBUILDING
      Using.resource(ds.getConnection()) { conn =>
        conn.setAutoCommit(false)
        assert(
          store.loadFoldStateForSlotInConnection(conn, BlueGreenSlot.Green) ==
            Left(CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionNotRebuilding))
        )
        conn.rollback()
      }

      // 2. Active slot Blue is Halted(InvariantViolation) (not Rebuilding): zombie Green projection MUST still fail closed!
      assert(
        store.saveState(
          ReadSideProjectionState(
            activeSlot = BlueGreenSlot.Blue,
            lifecycle = ProjectionLifecycle.Halted(HaltCause.InvariantViolation),
            lastGlobalSeq = 0L
          )
        ) == Right(())
      )
      val zombieHaltedActor = testKit.spawn(ProjectionBehavior(zombieGreenProj), "zombie-green-when-blue-halted")
      Thread.sleep(400L)
      assert(queryStoredOffset(ds, BlueGreenSlot.Green) == None)
      assert(store.loadStateForSlot(BlueGreenSlot.Green).map(_.lastGlobalSeq) == Right(0L))
      assert(store.servingStatus().map(_.lifecycle) == Right(ProjectionLifecycle.Halted(HaltCause.InvariantViolation)))
      testKit.stop(zombieHaltedActor)

      // 3. Once startShadowRebuild transitions Blue -> Rebuilding, Green projection IS permitted and catches up to seq=1!
      val (curSlot, shadowSlot, _) =
        store.startShadowRebuild("op-z", "authorized-rebuild").fold(e => fail(s"$e"), identity)
      assert(curSlot == BlueGreenSlot.Blue && shadowSlot == BlueGreenSlot.Green)
      val authorizedGreenActor = testKit.spawn(ProjectionBehavior(zombieGreenProj), "authorized-green-rebuild")
      assert(
        pollUntil(System.nanoTime() + 10.seconds.toNanos) {
          store.loadStateForSlot(BlueGreenSlot.Green).fold(_ => false, _.lastGlobalSeq == 1L)
        },
        s"Authorized Green rebuild did not advance to seq=1, state=${store.loadStateForSlot(BlueGreenSlot.Green)}"
      )
      assert(queryStoredOffset(ds, BlueGreenSlot.Green) == Some(1L))
      testKit.stop(authorizedGreenActor)
    } finally {
      testKit.shutdownTestKit()
      store.close()
      ds.close()
    }
  }
}

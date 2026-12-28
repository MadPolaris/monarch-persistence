package net.imadz.monarch.persistence.readside

import akka.actor.testkit.typed.scaladsl.ActorTestKit
import com.typesafe.config.ConfigFactory
import com.zaxxer.hikari.{HikariConfig, HikariDataSource}
import net.imadz.monarch.domain._
import net.imadz.monarch.persistence.equipment._
import net.imadz.monarch.persistence.readside.ReadSideApiJsonCodecs._
import org.scalatest.funsuite.AnyFunSuite
import play.api.libs.json.Json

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

/** W2b3-02 verification suite for `EquipmentAreaView` maintenance fields (`maintenanceMode`, `maintenanceOperatorId`,
  * `maintenanceReason`, `maintenanceUpdatedAtMillis`, `safeForPatch`), `EquipmentUnitRow.capabilities`, fail-closed
  * validation/codecs, and real H2 JDBC + `MonarchReadSideBootstrap` + Play REST/SSE projection.
  */
final class ReadSideAreaMaintenanceProjectionSpec extends AnyFunSuite {

  private val BaseTs: Long = 1700000500000L
  private val ReadToken: String = "w2b3-02-read-token"
  private val TestPlaySecret: String = "monarch-w2b3-02-play-secret-0123456789-abcdef"
  private val AreaIdVal: AreaId = AreaId("area-maint-01")
  private val EqId1: EquipmentId = EquipmentId("eq-maint-01")
  private val EqId2: EquipmentId = EquipmentId("eq-maint-02")
  private val WoId: WorkOrderId = WorkOrderId("wo-maint-01")
  private val LotIdVal: LotId = LotId("lot-maint-01")
  private val OrigLotId: OriginalLotId = OriginalLotId("orig-maint-01")
  private val PbId1: ProcessBatchId = ProcessBatchId("pb-maint-01")
  private val EabId1: EquipmentAreaBatchId = EquipmentAreaBatchId("eab-maint-01")
  private val NodeIdVal: NodeId = NodeId("node-maint-01")
  private val SampleCap: Capacity =
    Capacity.create(100L, 16384L, 50L, 4).fold(e => fail(s"$e"), c => c)

  private val authenticator: ReadSideAuthenticator = ReadSideAuthenticator.bearer {
    case `ReadToken` => Some(AuthenticatedMonitorCaller("maint-viewer", ReadSideTokenRole.MonitorReadOnly))
    case _ => None
  }
  private val httpClient: HttpClient = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build()

  private def foldMustSucceed(state: ReadSideProjectionState, env: ProjectionEnvelope): ReadSideProjectionState =
    ReadSideFold.ingestEnvelope(state, env) match {
      case ProjectionOutcome.SucceededEmpty(next) => next
      case ProjectionOutcome.Transitioned(_, _, next) => next
      case ProjectionOutcome.Rejected(code) => fail(s"Expected fold success for ${env.eventType}, got Rejected($code)")
    }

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
    "Pure fold + safeForPatch truth table: maintenanceMode, audit metadata, CONTROL timeline, and busyUnits/allocatedItems gating"
  ) {
    val seeded0 = ReadSideFold.seedAreaCapacity(ReadSideProjectionState(), AreaIdVal, SampleCap, BaseTs)
    val seeded1 = ReadSideFold.seedUnitCapabilities(
      seeded0,
      AreaIdVal,
      EqId1,
      Set(
        LifecycleCommandKind.Prepare,
        LifecycleCommandKind.Start,
        LifecycleCommandKind.Pause,
        LifecycleCommandKind.Abort
      ),
      BaseTs
    )
    // Calling seedUnitCapabilities again with same capabilities is a strict no-op
    assert(
      ReadSideFold.seedUnitCapabilities(
        seeded1,
        AreaIdVal,
        EqId1,
        Set(
          LifecycleCommandKind.Prepare,
          LifecycleCommandKind.Start,
          LifecycleCommandKind.Pause,
          LifecycleCommandKind.Abort
        ),
        BaseTs + 1L
      ) == seeded1
    )

    val initialArea = seeded1.areas.getOrElse(AreaIdVal, fail("Missing seeded area"))
    assert(initialArea.maintenanceMode == ReadSideConstants.MaintenanceNormal)
    assert(initialArea.maintenanceOperatorId == None)
    assert(initialArea.maintenanceReason == None)
    assert(initialArea.maintenanceUpdatedAtMillis == None)
    assert(!initialArea.safeForPatch)
    assert(initialArea.alertUnits == 0)
    assert(initialArea.units.map(_.capabilities) == Vector(Vector("Abort", "Pause", "Prepare", "Start")))
    val seededUnit = initialArea.units.headOption.getOrElse(fail("Missing seeded unit"))
    assert(!seededUnit.heartbeatLost)
    assert(!seededUnit.verificationRequired)
    assert(!seededUnit.keepAliveAlert)
    // Verify alertUnits OR-disjunction across all 3 individual alert flags
    assert(initialArea.copy(units = Vector(seededUnit.copy(heartbeatLost = true))).alertUnits == 1)
    assert(initialArea.copy(units = Vector(seededUnit.copy(verificationRequired = true))).alertUnits == 1)
    assert(initialArea.copy(units = Vector(seededUnit.copy(keepAliveAlert = true))).alertUnits == 1)

    // 1. Register batch (allocatedItems = 10)
    val regEntry = ManagerQueuedEntry(PbId1, WoId, LotIdVal, OrigLotId, 10L, 1000L, 500L, GroupKey("gk"), BaseTs + 10L)
    val env1 = JournalEnvelopeAdapter.fromEquipmentManagerEvent(
      1L,
      s"area-${AreaIdVal.value}",
      1L,
      AreaIdVal,
      WoId.value,
      EquipmentManagerEvent.AreaBatchRegistered(regEntry)
    )
    val st1 = foldMustSucceed(seeded1, env1)

    // 2. DrainArea while allocatedItems == 10 -> Draining, safeForPatch == false
    val env2 = JournalEnvelopeAdapter.fromEquipmentManagerEvent(
      2L,
      s"area-${AreaIdVal.value}",
      2L,
      AreaIdVal,
      AreaIdVal.value,
      EquipmentManagerEvent.AreaMaintenanceDrainStarted("op-maint", "planned-patch-01", BaseTs + 20L)
    )
    val st2 = foldMustSucceed(st1, env2)
    val drainingWithWork = st2.areas.getOrElse(AreaIdVal, fail("Missing area after drain"))
    assert(drainingWithWork.maintenanceMode == ReadSideConstants.MaintenanceDraining)
    assert(drainingWithWork.maintenanceOperatorId == Some("op-maint"))
    assert(drainingWithWork.maintenanceReason == Some("planned-patch-01"))
    assert(drainingWithWork.maintenanceUpdatedAtMillis == Some(BaseTs + 20L))
    assert(!drainingWithWork.safeForPatch)
    assert(st2.timeline.last.lane == TimelineLane.Control)
    assert(st2.timeline.last.operatorId == Some("op-maint"))
    assert(st2.timeline.last.reason == Some("planned-patch-01"))

    // 3. Pull batch + PrepareRequested on EqId1 -> EqId1 becomes busy AND preserves seeded capabilities!
    val env3 = JournalEnvelopeAdapter.fromEquipmentManagerEvent(
      3L,
      s"area-${AreaIdVal.value}",
      3L,
      AreaIdVal,
      WoId.value,
      EquipmentManagerEvent.AreaBatchPulled(EabId1, PbId1, WoId, LotIdVal, 10L, 500L, Some(EqId1), BaseTs + 30L)
    )
    val st3 = foldMustSucceed(st2, env3)

    val env4 = JournalEnvelopeAdapter.fromEquipmentHostEvent(
      4L,
      s"host-${EqId1.value}",
      1L,
      AreaIdVal,
      EqId1,
      WoId.value,
      EquipmentHostEvent.PrepareRequested(
        EqId1,
        AreaIdVal,
        EabId1,
        WoId,
        LotIdVal,
        PbId1,
        NodeIdVal,
        1L,
        1L,
        TokenGenerations(0L, 0L, 0L, 0L),
        EncodedPayload("codec", 1, scala.collection.immutable.ArraySeq.unsafeWrapArray(Array[Byte](1, 2))),
        BaseTs + 35L
      )
    )
    val st4 = foldMustSucceed(st3, env4)
    val busyUnit = st4.areas(AreaIdVal).units.find(_.equipmentId == EqId1).getOrElse(fail("Missing unit"))
    assert(busyUnit.capabilities == Vector("Abort", "Pause", "Prepare", "Start"))
    assert(st4.areas(AreaIdVal).busyUnits == 1)
    assert(!st4.areas(AreaIdVal).safeForPatch)

    // Even if unit capabilities are updated while unit is busy (with a second sibling unit present), live state and sibling row are preserved
    val st4WithSibling = ReadSideFold.seedUnitCapabilities(
      st4,
      AreaIdVal,
      EqId2,
      Set[LifecycleCommandKind](LifecycleCommandKind.Prepare, LifecycleCommandKind.Start),
      BaseTs + 35L
    )
    val st4UpdatedCaps = ReadSideFold.seedUnitCapabilities(
      st4WithSibling,
      AreaIdVal,
      EqId1,
      LifecycleCommandKind.all,
      BaseTs + 36L
    )
    val updatedUnit = st4UpdatedCaps.areas(AreaIdVal).units.find(_.equipmentId == EqId1).getOrElse(fail("Missing unit"))
    assert(updatedUnit.executionState == ReadSideConstants.ExecPreparing)
    assert(updatedUnit.occupancyPhase == ReadSideConstants.OccOccupied)
    assert(updatedUnit.capabilities == Vector("Abort", "GracefulStop", "Pause", "Prepare", "Resume", "Start"))
    val siblingUnit =
      st4UpdatedCaps.areas(AreaIdVal).units.find(_.equipmentId == EqId2).getOrElse(fail("Missing sibling unit"))
    assert(siblingUnit.capabilities == Vector("Prepare", "Start"))

    // 4. Release area capacity AFTER MaterialDeparted -> allocatedItems == 0 AND busyUnits == 0 -> safeForPatch == true
    val env5 = JournalEnvelopeAdapter.fromEquipmentHostEvent(
      5L,
      s"host-${EqId1.value}",
      2L,
      AreaIdVal,
      EqId1,
      WoId.value,
      EquipmentHostEvent.PrepareSucceeded(EabId1, 1L, 1L, BaseTs + 40L)
    )
    val env6 = JournalEnvelopeAdapter.fromEquipmentHostEvent(
      6L,
      s"host-${EqId1.value}",
      3L,
      AreaIdVal,
      EqId1,
      WoId.value,
      EquipmentHostEvent.StartRequested(EabId1, 1L, 2L, BaseTs + 41L)
    )
    val env7 = JournalEnvelopeAdapter.fromEquipmentHostEvent(
      7L,
      s"host-${EqId1.value}",
      4L,
      AreaIdVal,
      EqId1,
      WoId.value,
      EquipmentHostEvent.Started(EabId1, 1L, 2L, None, BaseTs + 42L)
    )
    val env8 = JournalEnvelopeAdapter.fromEquipmentHostEvent(
      8L,
      s"host-${EqId1.value}",
      5L,
      AreaIdVal,
      EqId1,
      WoId.value,
      EquipmentHostEvent.ProcessingCompletedRecorded(
        EqId1,
        AreaIdVal,
        EabId1,
        1L,
        2L,
        HostFeedbackEnvelope(
          FeedbackId("fb-m-1"),
          EqId1,
          AreaIdVal,
          EabId1,
          PbId1,
          WoId,
          LotIdVal,
          NodeIdVal,
          1L,
          HostCompletionKind.TerminalReport,
          Some(EncodedPayload("fb", 1, scala.collection.immutable.ArraySeq.unsafeWrapArray(Array[Byte](3)))),
          None,
          BaseTs + 43L
        ),
        BaseTs + 43L
      )
    )
    val env9 = JournalEnvelopeAdapter.fromEquipmentHostEvent(
      9L,
      s"host-${EqId1.value}",
      6L,
      AreaIdVal,
      EqId1,
      WoId.value,
      EquipmentHostEvent.MaterialDepartedRecorded(
        EqId1,
        AreaIdVal,
        EabId1,
        1L,
        needsPostConditioning = false,
        BaseTs + 44L
      )
    )
    val st9 = Vector(env5, env6, env7, env8, env9).foldLeft(st4UpdatedCaps)(foldMustSucceed)
    // Still allocatedItems == 10 until AreaCapacityReleased -> safeForPatch still false
    assert(st9.areas(AreaIdVal).busyUnits == 0)
    assert(st9.areas(AreaIdVal).allocatedItems == 10L)
    assert(!st9.areas(AreaIdVal).safeForPatch)

    val env10 = JournalEnvelopeAdapter.fromEquipmentManagerEvent(
      10L,
      s"area-${AreaIdVal.value}",
      4L,
      AreaIdVal,
      AreaIdVal.value,
      EquipmentManagerEvent.AreaCapacityReleased(EabId1, 10L, 500L, reconciledUnstarted = false, BaseTs + 45L)
    )
    val st10 = foldMustSucceed(st9, env10)
    assert(st10.areas(AreaIdVal).allocatedItems == 0L)
    assert(st10.areas(AreaIdVal).busyUnits == 0)
    assert(st10.areas(AreaIdVal).safeForPatch)
    assert(InvariantValidator.findFirstBreach(st10) == None)

    // Verify busyUnits > 0 alone keeps safeForPatch == false even when allocatedItems == 0
    val busyAreaCheck = st10
      .areas(AreaIdVal)
      .copy(
        units = st10.areas(AreaIdVal).units.map { u =>
          if (u.equipmentId == EqId1) u.copy(occupancyPhase = ReadSideConstants.OccOccupied) else u
        }
      )
    assert(busyAreaCheck.allocatedItems == 0L)
    assert(busyAreaCheck.busyUnits == 1)
    assert(!busyAreaCheck.safeForPatch)

    // 5. ResumeArea -> Normal, safeForPatch == false, updated audit fields & CONTROL timeline
    val env11 = JournalEnvelopeAdapter.fromEquipmentManagerEvent(
      11L,
      s"area-${AreaIdVal.value}",
      5L,
      AreaIdVal,
      AreaIdVal.value,
      EquipmentManagerEvent.AreaMaintenanceResumed("op-maint-2", "patch-verified", BaseTs + 50L)
    )
    val st11 = foldMustSucceed(st10, env11)
    val resumed = st11.areas(AreaIdVal)
    assert(resumed.maintenanceMode == ReadSideConstants.MaintenanceNormal)
    assert(resumed.maintenanceOperatorId == Some("op-maint-2"))
    assert(resumed.maintenanceReason == Some("patch-verified"))
    assert(resumed.maintenanceUpdatedAtMillis == Some(BaseTs + 50L))
    assert(!resumed.safeForPatch)
    assert(st11.timeline.last.lane == TimelineLane.Control)
    assert(st11.timeline.last.operatorId == Some("op-maint-2"))
    assert(st11.timeline.last.reason == Some("patch-verified"))
  }

  test(
    "Fail-closed validation & JSON codecs: blank audit, unseeded drain/capabilities, invalid maintenanceMode & capabilities"
  ) {
    val unseededState = ReadSideProjectionState()

    // Blank operatorId or blank reason rejected fail-closed by AreaReadSideValidator
    val badDrainOp = JournalEnvelopeAdapter.fromEquipmentManagerEvent(
      1L,
      s"area-${AreaIdVal.value}",
      1L,
      AreaIdVal,
      AreaIdVal.value,
      EquipmentManagerEvent.AreaMaintenanceDrainStarted("   ", "valid-reason", BaseTs + 1L)
    )
    assert(
      ReadSideFold.ingestEnvelope(unseededState, badDrainOp) ==
        ProjectionOutcome.Rejected(CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionInvalidEnvelopeIdentity))
    )

    val badDrainReason = JournalEnvelopeAdapter.fromEquipmentManagerEvent(
      1L,
      s"area-${AreaIdVal.value}",
      1L,
      AreaIdVal,
      AreaIdVal.value,
      EquipmentManagerEvent.AreaMaintenanceDrainStarted("op-1", "   ", BaseTs + 1L)
    )
    assert(
      ReadSideFold.ingestEnvelope(unseededState, badDrainReason) ==
        ProjectionOutcome.Rejected(CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionInvalidEnvelopeIdentity))
    )

    val badResumeOp = JournalEnvelopeAdapter.fromEquipmentManagerEvent(
      1L,
      s"area-${AreaIdVal.value}",
      1L,
      AreaIdVal,
      AreaIdVal.value,
      EquipmentManagerEvent.AreaMaintenanceResumed("", "resumed", BaseTs + 1L)
    )
    assert(
      ReadSideFold.ingestEnvelope(unseededState, badResumeOp) ==
        ProjectionOutcome.Rejected(CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionInvalidEnvelopeIdentity))
    )

    val badResumeReason = JournalEnvelopeAdapter.fromEquipmentManagerEvent(
      1L,
      s"area-${AreaIdVal.value}",
      1L,
      AreaIdVal,
      AreaIdVal.value,
      EquipmentManagerEvent.AreaMaintenanceResumed("op-1", "   ", BaseTs + 1L)
    )
    assert(
      ReadSideFold.ingestEnvelope(unseededState, badResumeReason) ==
        ProjectionOutcome.Rejected(CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionInvalidEnvelopeIdentity))
    )

    // Envelope operatorId / reason mismatch against maintenance event payload fails closed (no split-brain audit)
    val validDrainEnv = JournalEnvelopeAdapter.fromEquipmentManagerEvent(
      1L,
      s"area-${AreaIdVal.value}",
      1L,
      AreaIdVal,
      AreaIdVal.value,
      EquipmentManagerEvent.AreaMaintenanceDrainStarted("op-1", "planned-patch", BaseTs + 1L)
    )
    assert(
      ReadSideFold.ingestEnvelope(unseededState, validDrainEnv.copy(operatorId = Some("op-spoof"))) ==
        ProjectionOutcome.Rejected(CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionInvalidEnvelopeIdentity))
    )
    assert(
      ReadSideFold.ingestEnvelope(unseededState, validDrainEnv.copy(reason = Some("reason-spoof"))) ==
        ProjectionOutcome.Rejected(CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionInvalidEnvelopeIdentity))
    )
    assert(
      ReadSideFold.ingestEnvelope(unseededState, validDrainEnv.copy(operatorId = None)) ==
        ProjectionOutcome.Rejected(CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionInvalidEnvelopeIdentity))
    )

    val validResumeEnv = JournalEnvelopeAdapter.fromEquipmentManagerEvent(
      1L,
      s"area-${AreaIdVal.value}",
      1L,
      AreaIdVal,
      AreaIdVal.value,
      EquipmentManagerEvent.AreaMaintenanceResumed("op-1", "patch-done", BaseTs + 1L)
    )
    assert(
      ReadSideFold.ingestEnvelope(unseededState, validResumeEnv.copy(reason = None)) ==
        ProjectionOutcome.Rejected(CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionInvalidEnvelopeIdentity))
    )

    // Draining an unseeded area creates the EquipmentAreaView row cleanly
    val unseededDrain = JournalEnvelopeAdapter.fromEquipmentManagerEvent(
      1L,
      s"area-${AreaIdVal.value}",
      1L,
      AreaIdVal,
      AreaIdVal.value,
      EquipmentManagerEvent.AreaMaintenanceDrainStarted("op-unseeded", "pre-drain", BaseTs + 5L)
    )
    val drainedUnseeded = foldMustSucceed(unseededState, unseededDrain)
    assert(drainedUnseeded.areas(AreaIdVal).maintenanceMode == ReadSideConstants.MaintenanceDraining)
    assert(drainedUnseeded.areas(AreaIdVal).safeForPatch)

    // Seeding unit capabilities on an unseeded area creates the area + unit row cleanly
    val unseededCap = ReadSideFold.seedUnitCapabilities(
      unseededState,
      AreaId("area-new"),
      EqId2,
      Set(LifecycleCommandKind.Prepare, LifecycleCommandKind.Start),
      BaseTs + 6L
    )
    assert(unseededCap.areas(AreaId("area-new")).units.map(_.capabilities) == Vector(Vector("Prepare", "Start")))

    // JSON codec round-trip + fail-closed invalid maintenanceMode & invalid capabilities
    import ReadSideJsonCodecs._
    val validUnit = EquipmentUnitRow(
      equipmentId = EqId1,
      areaId = AreaIdVal,
      executionState = ReadSideConstants.ExecIdle,
      occupancyPhase = ReadSideConstants.OccAvailable,
      activeAreaBatchId = None,
      taskRunEpoch = 1L,
      transitionEpoch = 2L,
      externalTicketRef = None,
      heartbeatLost = false,
      heartbeatLostReason = None,
      verificationRequired = false,
      verificationReason = None,
      keepAliveAlert = false,
      pendingOutboxCount = 0,
      lastProvenanceAnchor = None,
      capabilities = Vector("Abort", "Pause", "Prepare", "Resume", "Start")
    )
    val validArea = EquipmentAreaView(
      areaId = AreaIdVal,
      maxItems = 100L,
      maxBytes = 10000L,
      maxBatchItems = 50L,
      maxConcurrentBatches = 2,
      allocatedItems = 0L,
      queuedItems = 0L,
      inFlightItems = 0L,
      usedBytes = 0L,
      queuedBatches = Vector.empty,
      units = Vector(validUnit),
      updatedAtMillis = BaseTs + 10L,
      lastGlobalSeq = 3L,
      maintenanceMode = ReadSideConstants.MaintenanceDraining,
      maintenanceOperatorId = Some("op-codec"),
      maintenanceReason = Some("codec-test"),
      maintenanceUpdatedAtMillis = Some(BaseTs + 10L)
    )
    val encodedArea = ReadSideJsonCodecs.encode(validArea)
    assert(ReadSideJsonCodecs.decode[EquipmentAreaView](encodedArea) == Right(validArea))

    val badModeJson = encodedArea.replace(""""Draining"""", """"BogusMode"""")
    assert(
      ReadSideJsonCodecs.decode[EquipmentAreaView](badModeJson) ==
        Left(CoreRejectCodes.harmless(ReadSideRejectCodes.StoreFailure))
    )

    val badCapJson = ReadSideJsonCodecs.encode(validUnit).replace(""""Pause"""", """"SelfDestruct"""")
    assert(
      ReadSideJsonCodecs.decode[EquipmentUnitRow](badCapJson) ==
        Left(CoreRejectCodes.harmless(ReadSideRejectCodes.StoreFailure))
    )

    val dupCapJson = ReadSideJsonCodecs.encode(validUnit).replace(""""Abort","Pause"""", """"Pause","Pause"""")
    assert(
      ReadSideJsonCodecs.decode[EquipmentUnitRow](dupCapJson) ==
        Left(CoreRejectCodes.harmless(ReadSideRejectCodes.StoreFailure))
    )

    // Individual fail-closed enum guards for EquipmentUnitRow (executionState vs occupancyPhase)
    val badExecJson = ReadSideJsonCodecs.encode(validUnit).replace(""""Idle"""", """"UnknownExec"""")
    assert(
      ReadSideJsonCodecs.decode[EquipmentUnitRow](badExecJson) ==
        Left(CoreRejectCodes.harmless(ReadSideRejectCodes.StoreFailure))
    )
    val badOccJson = ReadSideJsonCodecs.encode(validUnit).replace(""""Available"""", """"UnknownOcc"""")
    assert(
      ReadSideJsonCodecs.decode[EquipmentUnitRow](badOccJson) ==
        Left(CoreRejectCodes.harmless(ReadSideRejectCodes.StoreFailure))
    )

    // Individual fail-closed enum guards for WorkOrderView (phase vs feederBlockedBy) & default known flags
    val defaultWo = WorkOrderView(
      workOrderId = WoId,
      activationKey = "ak-codec-1",
      paramFingerprint = "fp-codec-1",
      parentActivationKey = None,
      phase = ReadSideConstants.PhaseActive,
      terminalReceiptRef = None,
      totalRegisteredItems = 10L,
      scannedItems = 0L,
      unscannedItems = 10L,
      dispatchedItems = 0L,
      businessRejectedItems = 0L,
      completedItems = 0L,
      failedItems = 0L,
      uncertainHeldItems = 0L,
      inFlightItems = 0L,
      pendingBreakpointItems = 0L,
      totalRegisteredAmountMinor = 100L,
      scannedAmountMinor = 0L,
      unscannedAmountMinor = 100L,
      dispatchedAmountMinor = 0L,
      businessRejectedAmountMinor = 0L,
      completedAmountMinor = 0L,
      failedAmountMinor = 0L,
      uncertainHeldAmountMinor = 0L,
      inFlightAmountMinor = 0L,
      pendingBreakpointAmountMinor = 0L,
      conwipMaxInFlightItems = 10L,
      conwipMaxInFlightBytes = None,
      conwipActiveWipBytes = 0L,
      feederCursorSortKey = "",
      feederCursorEpoch = 0L,
      feederBlockedBy = ReadSideConstants.FeederBlockedNone,
      updatedAtMillis = BaseTs,
      lastGlobalSeq = 1L
    )
    assert(defaultWo.totalRegisteredItemsKnown)
    assert(defaultWo.totalRegisteredAmountKnown)
    val encodedWo = ReadSideJsonCodecs.encode(defaultWo)
    assert(ReadSideJsonCodecs.decode[WorkOrderView](encodedWo) == Right(defaultWo))
    assert(
      ReadSideJsonCodecs.decode[WorkOrderView](encodedWo.replace(""""Active"""", """"BadPhase"""")) ==
        Left(CoreRejectCodes.harmless(ReadSideRejectCodes.StoreFailure))
    )
    assert(
      ReadSideJsonCodecs.decode[WorkOrderView](encodedWo.replace(""""None"""", """"BadBlocker"""")) ==
        Left(CoreRejectCodes.harmless(ReadSideRejectCodes.StoreFailure))
    )

    // Exact boundary values in ReadSideApiConfig.create (max port 65535, defaultPageLimit == maxPageLimit, min 100ms heartbeat)
    val boundaryCfg = ReadSideApiConfig.create(
      host = "127.0.0.1",
      port = ReadSideApiConstants.MaxPort,
      maxWorkers = 1,
      maxBodyBytes = 1024,
      maxSseClients = 1,
      defaultPageLimit = 50,
      maxPageLimit = 50,
      ssePatchBufferSize = 8,
      sseClientQueueCapacity = 4,
      sseHeartbeatInterval = ReadSideApiConstants.MinHeartbeatMillis.millis,
      lagDegradedThresholdMillis = 1000L,
      playSecretKey = TestPlaySecret
    )
    assert(boundaryCfg.map(_.port) == Right(ReadSideApiConstants.MaxPort))
    assert(boundaryCfg.map(_.defaultPageLimit) == Right(50))
    assert(boundaryCfg.map(_.sseHeartbeatInterval) == Right(ReadSideApiConstants.MinHeartbeatMillis.millis))

    // ProjectionEnvelope.hasValidIdentity rejects blank correlationId while persistenceId/aggregateId are valid
    assert(!validDrainEnv.copy(correlationId = "   ").hasValidIdentity)

    // Idempotent same-generation AreaGenerationSynced (newGeneration == prev) does NOT flag I-5 regression
    val genCmd = UpdateAuthoritativeGeneration(
      scope = RotationScope.AreaScope(AreaIdVal),
      newGeneration = 2L,
      proof = IssuerProof("cp-1", "k1", "ECDSA", "sig"),
      issuedAt = Instant.ofEpochMilli(BaseTs),
      proofExpiresAt = Some(Instant.ofEpochMilli(BaseTs + 60000L))
    )
    val sync1 = JournalEnvelopeAdapter.fromEquipmentManagerEvent(
      1L,
      s"area-${AreaIdVal.value}",
      1L,
      AreaIdVal,
      AreaIdVal.value,
      EquipmentManagerEvent.AreaGenerationSynced(genCmd, Vector(EqId1), BaseTs + 1L)
    )
    val sync2 = JournalEnvelopeAdapter.fromEquipmentManagerEvent(
      2L,
      s"area-${AreaIdVal.value}",
      2L,
      AreaIdVal,
      AreaIdVal.value,
      EquipmentManagerEvent.AreaGenerationSynced(genCmd, Vector(EqId1), BaseTs + 2L)
    )
    val afterSameGen = foldMustSucceed(foldMustSucceed(unseededState, sync1), sync2)
    assert(!afterSameGen.invariantWitness.authGenIsolationBroken)
  }

  test(
    "End-to-end H2 JDBC + MonarchReadSideBootstrap + Play REST (/monitor/areas/{id}, /monitor/snapshot, /monitor/timeline) + live SSE patches for DrainArea -> safeForPatch -> ResumeArea"
  ) {
    val dbDir = Files.createTempDirectory("monarch-w2b3-02-h2-")
    val dbPath = dbDir.resolve(s"db_${UUID.randomUUID().toString.take(8)}").toAbsolutePath.toString
    val jdbcUrl = s"jdbc:h2:file:$dbPath;MODE=PostgreSQL;DATABASE_TO_LOWER=TRUE;AUTO_SERVER=FALSE"
    initH2Tables(jdbcUrl)

    val settings = ReadSideProjectionSettings
      .create(30, 50, 5000, 50, jdbcPoolMaxSize = 4, jdbcDialect = JdbcSqlDialect.H2)
      .fold(e => fail(s"$e"), s => s)
    val apiConfig = ReadSideApiConfig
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
      .fold(e => fail(s"$e"), c => c)

    val testKit = ActorTestKit("w2b3-02-e2e-h2", makeH2Config(jdbcUrl))
    val areaCaps = Map(AreaIdVal -> SampleCap)
    val unitCaps: Map[(AreaId, EquipmentId), Set[LifecycleCommandKind]] = Map(
      (AreaIdVal, EqId1) -> Set[LifecycleCommandKind](
        LifecycleCommandKind.Prepare,
        LifecycleCommandKind.Start,
        LifecycleCommandKind.Pause,
        LifecycleCommandKind.Resume,
        LifecycleCommandKind.GracefulStop,
        LifecycleCommandKind.Abort
      ),
      (AreaIdVal, EqId2) -> Set[LifecycleCommandKind](
        LifecycleCommandKind.Prepare,
        LifecycleCommandKind.Start,
        LifecycleCommandKind.Abort
      )
    )
    val handle = MonarchReadSideBootstrap
      .startFromJdbc(
        system = testKit.system,
        jdbcUrl = jdbcUrl,
        username = "sa",
        password = "",
        projectionSettings = settings,
        apiConfig = apiConfig,
        authenticator = authenticator,
        configuredAreaCapacities = areaCaps,
        configuredUnitCapabilities = unitCaps,
        autoCreateTables = false,
        clockMillis = () => BaseTs
      )
      .fold(e => fail(s"Bootstrap failed: $e"), h => h)

    val sseFrames = new CopyOnWriteArrayList[String]()
    val sseClient = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build()
    var sseThread: Thread = null
    var sseStream: java.io.InputStream = null
    try {
      val port = handle.boundPort.getOrElse(fail("Missing boundPort"))

      // Open live SSE stream BEFORE write-side events arrive
      val sseReq = HttpRequest
        .newBuilder(URI.create(s"http://127.0.0.1:$port/monitor/stream"))
        .header("Authorization", s"Bearer $ReadToken")
        .GET()
        .build()
      val sseResp = sseClient.send(sseReq, HttpResponse.BodyHandlers.ofInputStream())
      assert(sseResp.statusCode() == 200)
      sseStream = sseResp.body()
      sseThread = new Thread(
        () => {
          val _ = scala.util.Try {
            val reader = new BufferedReader(new InputStreamReader(sseStream, UTF_8))
            var line = reader.readLine()
            while (line != null) {
              if (line.startsWith("data:")) {
                val _ = sseFrames.add(line.stripPrefix("data:").trim)
              }
              line = reader.readLine()
            }
          }
        },
        "w2b3-02-sse-reader"
      )
      sseThread.setDaemon(true)
      sseThread.start()

      // Spawn real EquipmentManager writing tagged Protobuf events to H2 journal
      val (_, pubEntry) = JcaAsymmetricProof.generateEcdsaP256("cp-w2b3-02", "k1").fold(e => fail(s"$e"), kp => kp)
      val verifier = new KeyRingProofVerifier("cp-w2b3-02", Vector(pubEntry))
      val mgrSettings = EquipmentManagerSettings
        .create(SampleCap, GroupingPolicy.WithinWorkOrder(), 0, 5.seconds, 5.seconds, 50, 2)
        .fold(e => fail(s"$e"), s => s)
      val mgr = testKit.spawn(
        EquipmentManager[WholeBatchInput[String], String](
          AreaIdVal,
          mgrSettings,
          verifier,
          clock = () => Instant.ofEpochMilli(BaseTs + 100L)
        )
      )

      val regProbe = testKit.createTestProbe[Either[RejectCode, EquipmentManagerView]]()
      val manifest = BatchManifest(PbId1, OrigLotId, LotIdVal, 10L, 1000L, Vector.empty)
      val pb = ProcessBatch[WholeBatchInput[String], String](
        PbId1,
        WoId,
        OrigLotId,
        LotIdVal,
        AreaIdVal,
        WholeBatchInput("live-w2b3-02", manifest)
      )
      mgr ! EquipmentManagerCommand.RegisterBatchCommand(
        AreaBatchRegistration(pb, 640L, GroupKey("g-1")),
        EqId1,
        regProbe.ref
      )
      regProbe.receiveMessage(5.seconds) match {
        case Right(v) => assert(v.usedItems == 10L)
        case Left(err) => fail(s"RegisterBatch failed: $err")
      }

      // Drain area while 10 items queued -> REST shows Draining + safeForPatch == false + unit capabilities
      mgr ! EquipmentManagerCommand.DrainAreaCommand(
        "op-h2-maint",
        ControlPlaneRole.ControlOperator,
        "patch-window",
        regProbe.ref
      )
      regProbe.receiveMessage(5.seconds) match {
        case Right(v) => assert(v.maintenanceMode == AreaMaintenanceMode.Draining)
        case Left(err) => fail(s"DrainArea failed: $err")
      }

      assert(
        pollUntil(System.nanoTime() + 10.seconds.toNanos) {
          val resp = httpGet(port, s"/monitor/areas/${AreaIdVal.value}")
          resp.statusCode() == 200 &&
          decode[AreaDetailResponse](resp.body())
            .fold(_ => false, d => d.area.maintenanceMode == ReadSideConstants.MaintenanceDraining)
        }
      )
      val drainedDetail =
        decode[AreaDetailResponse](httpGet(port, s"/monitor/areas/${AreaIdVal.value}").body())
          .fold(e => fail(s"$e"), d => d)
      assert(drainedDetail.area.maintenanceMode == ReadSideConstants.MaintenanceDraining)
      assert(drainedDetail.area.maintenanceOperatorId == Some("op-h2-maint"))
      assert(drainedDetail.area.maintenanceReason == Some("patch-window"))
      assert(drainedDetail.area.maintenanceUpdatedAtMillis == Some(BaseTs + 100L))
      assert(!drainedDetail.safeForPatch)
      assert(drainedDetail.area.allocatedItems == 10L)
      assert(
        drainedDetail.units.find(_.equipmentId == EqId1).map(_.capabilities) ==
          Some(Vector("Abort", "GracefulStop", "Pause", "Prepare", "Resume", "Start"))
      )
      assert(
        drainedDetail.units.find(_.equipmentId == EqId2).map(_.capabilities) ==
          Some(Vector("Abort", "Prepare", "Start"))
      )

      // Drain queued batch completely -> safeForPatch flips to true!
      val pullProbe = testKit.createTestProbe[Either[RejectCode, AreaPullResult]]()
      mgr ! EquipmentManagerCommand.PullBatchCommand(EqId1, grouped = false, customBuilder = None, pullProbe.ref)
      val pulled = pullProbe.receiveMessage(5.seconds).fold(e => fail(s"$e"), p => p)
      mgr ! EquipmentManagerCommand.ReleaseCapacityCommand(
        pulled.equipmentAreaBatchId,
        reconcileUnstarted = false,
        regProbe.ref
      )
      regProbe.receiveMessage(5.seconds) match {
        case Right(v) => assert(v.safeForPatch)
        case Left(err) => fail(s"ReleaseCapacity failed: $err")
      }

      assert(
        pollUntil(System.nanoTime() + 10.seconds.toNanos) {
          val resp = httpGet(port, s"/monitor/areas/${AreaIdVal.value}")
          resp.statusCode() == 200 &&
          decode[AreaDetailResponse](resp.body()).fold(_ => false, _.safeForPatch)
        }
      )
      val safeSnap =
        decode[MonitorSnapshotResponse](httpGet(port, "/monitor/snapshot").body()).fold(e => fail(s"$e"), s => s)
      val snapArea = safeSnap.areas.find(_.areaId == AreaIdVal).getOrElse(fail("Missing area in snapshot"))
      assert(snapArea.maintenanceMode == ReadSideConstants.MaintenanceDraining)
      assert(snapArea.maintenanceOperatorId == Some("op-h2-maint"))
      assert(snapArea.maintenanceReason == Some("patch-window"))
      assert(snapArea.maintenanceUpdatedAtMillis == Some(BaseTs + 100L))
      assert(snapArea.safeForPatch)
      assert(
        snapArea.units.find(_.equipmentId == EqId1).map(_.capabilities) ==
          Some(Vector("Abort", "GracefulStop", "Pause", "Prepare", "Resume", "Start"))
      )
      assert(
        snapArea.units.find(_.equipmentId == EqId2).map(_.capabilities) ==
          Some(Vector("Abort", "Prepare", "Start"))
      )

      // ResumeArea -> maintenanceMode returns to Normal, safeForPatch == false, timeline records both CONTROL events
      mgr ! EquipmentManagerCommand.ResumeAreaCommand(
        "op-h2-maint",
        ControlPlaneRole.ControlOperator,
        "patch-complete",
        regProbe.ref
      )
      regProbe.receiveMessage(5.seconds) match {
        case Right(v) => assert(v.maintenanceMode == AreaMaintenanceMode.Normal)
        case Left(err) => fail(s"ResumeArea failed: $err")
      }

      assert(
        pollUntil(System.nanoTime() + 10.seconds.toNanos) {
          val resp = httpGet(port, s"/monitor/areas/${AreaIdVal.value}")
          resp.statusCode() == 200 &&
          decode[AreaDetailResponse](resp.body()).fold(
            _ => false,
            d =>
              d.area.maintenanceMode == ReadSideConstants.MaintenanceNormal && d.area.maintenanceReason == Some(
                "patch-complete"
              )
          )
        }
      )
      val resumedDetail =
        decode[AreaDetailResponse](httpGet(port, s"/monitor/areas/${AreaIdVal.value}").body())
          .fold(e => fail(s"$e"), d => d)
      assert(!resumedDetail.safeForPatch)
      assert(resumedDetail.area.maintenanceMode == ReadSideConstants.MaintenanceNormal)
      assert(resumedDetail.area.maintenanceReason == Some("patch-complete"))

      val timelineResp =
        decode[TimelineQueryResponse](httpGet(port, s"/monitor/timeline?aggregateId=${AreaIdVal.value}").body())
          .fold(e => fail(s"$e"), t => t)
      val maintEvents = timelineResp.entries.filter(_.lane == TimelineLane.Control)
      assert(
        maintEvents.map(_.eventType) == Vector(
          P0EventRegistry.AreaMaintenanceDrainStarted,
          P0EventRegistry.AreaMaintenanceResumed
        )
      )
      assert(maintEvents.map(_.operatorId) == Vector(Some("op-h2-maint"), Some("op-h2-maint")))
      assert(maintEvents.map(_.reason) == Vector(Some("patch-window"), Some("patch-complete")))

      // Verify live SSE stream received EquipmentAreaView upsert frames for both Draining and Normal!
      assert(
        pollUntil(System.nanoTime() + 5.seconds.toNanos) {
          val parsed = sseFrames.asScala.toVector
          parsed.exists(s =>
            s.contains(""""table":"EquipmentAreaView"""") && s.contains(""""maintenanceMode":"Draining"""")
          ) &&
          parsed.exists(s =>
            s.contains(""""table":"EquipmentAreaView"""") && s.contains(""""maintenanceMode":"Normal"""") && s.contains(
              """"patch-complete""""
            )
          )
        }
      )
      val areaPatchFrame = sseFrames.asScala.toVector
        .find(s => s.contains(""""table":"EquipmentAreaView"""") && s.contains(""""maintenanceMode":"Draining""""))
        .getOrElse(fail("Missing Draining SSE patch frame"))
      val patchJs = Json.parse(areaPatchFrame)
      assert((patchJs \ "view" \ "maintenanceMode").as[String] == ReadSideConstants.MaintenanceDraining)
      assert((patchJs \ "view" \ "maintenanceOperatorId").as[String] == "op-h2-maint")
      assert((patchJs \ "view" \ "maintenanceReason").as[String] == "patch-window")
    } finally {
      Option(sseStream).foreach(s => scala.util.Try(s.close()))
      handle.stop()
      testKit.shutdownTestKit()
    }
  }
}

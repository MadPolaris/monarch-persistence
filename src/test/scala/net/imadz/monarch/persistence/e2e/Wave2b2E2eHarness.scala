package net.imadz.monarch.persistence.e2e

import akka.actor.typed.ActorSystem
import akka.persistence.jdbc.query.scaladsl.JdbcReadJournal
import akka.persistence.query.{NoOffset, PersistenceQuery}
import akka.stream.Materializer
import akka.stream.scaladsl.Sink
import com.typesafe.config.{Config, ConfigFactory}
import com.zaxxer.hikari.{HikariConfig, HikariDataSource}
import net.imadz.monarch.domain._
import net.imadz.monarch.persistence.controlplane._
import net.imadz.monarch.persistence.equipment._
import net.imadz.monarch.persistence.lot._
import net.imadz.monarch.persistence.readside._
import net.imadz.monarch.persistence.readside.ReadSideApiJsonCodecs._
import net.imadz.monarch.persistence.workorder._
import play.api.libs.json.{Json, OFormat}

import java.io.{BufferedReader, InputStream, InputStreamReader}
import java.net.URI
import java.net.http.{HttpClient, HttpRequest, HttpResponse}
import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Path}
import java.time.{Duration, Instant}
import java.util.Comparator
import java.util.concurrent.{Executors, ThreadFactory, TimeUnit}
import java.util.concurrent.atomic.AtomicLong
import scala.concurrent.{Await, ExecutionContext, Future}
import scala.concurrent.duration._
import scala.jdk.CollectionConverters._
import scala.util.{Try, Using}

/** Parsed Server-Sent Event frame emitted by Play `ReadSideServer` (`/monitor/stream`). */
final case class ParsedSseFrame(
    id: Option[String],
    event: Option[String],
    data: String
)

/** Result of auditing every persisted `akka-persistence-jdbc` row against P0 §2 & §3. */
final case class JournalP0AuditResult(
    totalTaggedRows: Int,
    distinctEventTypes: Set[String],
    distinctPersistenceIds: Set[String],
    serializerIds: Set[Int],
    closedProvenanceCycles: Int
)

/** Isomorphic REPLAY fixture bundle exported directly from live Play `/monitor/...` responses for `W2b2-04`. */
final case class MonarchReplayFixture(
    scenarioId: String,
    exportedAtMillis: Long,
    health: MonitorHealthResponse,
    snapshot: MonitorSnapshotResponse,
    controlPlane: ControlPlaneDetailResponse,
    branchesByLot: Vector[LotBranchesResponse],
    timelinesByCorrelation: Vector[TimelineQueryResponse],
    violations: ViolationsQueryResponse
)

object MonarchReplayFixture {
  implicit val format: OFormat[MonarchReplayFixture] = Json.format[MonarchReplayFixture]
}

/** Shared deterministic test harness for Wave 2b2 dual-scenario real Akka Persistence E2E & Backend T4 probes. */
object Wave2b2E2eHarness {

  val BaseTs: Long = 1700001000000L
  val ReadToken: String = "w2b2-e2e-read-token-01"
  val ControlToken: String = "w2b2-e2e-control-token-99"
  val TestPlaySecret: String = "monarch-w2b2-e2e-play-secret-key-0123456789-abcdef"

  val RegisteredProtobufSerializerIds: Set[Int] = Set(
    WorkOrderSerializer.Identifier,
    LotSerializer.Identifier,
    EquipmentManagerSerializer.Identifier,
    EquipmentHostSerializer.Identifier,
    ControlPlaneSerializer.Identifier
  )

  val codecSettings: PayloadCodecSettings =
    PayloadCodecSettings.create(4096).fold(e => throw new IllegalStateException(e.toString), identity)

  val activationPolicy: ActivationRetentionPolicy =
    ActivationRetentionPolicy.create(60000L).fold(e => throw new IllegalStateException(e.toString), identity)

  val authenticator: ReadSideAuthenticator = ReadSideAuthenticator.bearer {
    case `ReadToken` => Some(AuthenticatedMonitorCaller("e2e-viewer", ReadSideTokenRole.MonitorReadOnly))
    case `ControlToken` => Some(AuthenticatedMonitorCaller("e2e-ctrl", ReadSideTokenRole.ControlPlaneOnly))
    case _ => None
  }

  val httpClient: HttpClient = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build()

  final class SteppingClock(initialMillis: Long) {
    private val current = new AtomicLong(initialMillis)
    def nowMillis(): Long = current.get()
    def nowInstant(): Instant = Instant.ofEpochMilli(current.get())
    def advanceBy(deltaMillis: Long): Long = current.addAndGet(deltaMillis)
    def setMillis(value: Long): Unit = current.set(value)
  }

  final class E2eWholeBatchCodec(override val codecTypeId: String)
      extends BoundedPayloadCodec[WholeBatchInput[String]](codecSettings) {
    override val currentSchemaVersion: Int = 1
    override val minReadableSchemaVersion: Int = 1

    override protected def encodePayload(value: WholeBatchInput[String]): Either[RejectCode, Array[Byte]] =
      Right(
        s"${value.whole}|${value.manifest.batchId.value}|${value.manifest.originalLotId.value}|${value.manifest.lotId.value}|${value.manifest.itemCount}|${value.manifest.totalAmountMinor}"
          .getBytes(UTF_8)
      )

    override protected def decodePayload(
        schemaVersion: Int,
        bytes: Array[Byte]
    ): Either[RejectCode, WholeBatchInput[String]] = {
      val parts = new String(bytes, UTF_8).split("\\|", -1)
      Right(
        WholeBatchInput(
          parts(0),
          BatchManifest(
            ProcessBatchId(parts(1)),
            OriginalLotId(parts(2)),
            LotId(parts(3)),
            parts(4).toLong,
            parts(5).toLong,
            Vector.empty
          )
        )
      )
    }
  }

  final class E2eStringCodec(override val codecTypeId: String) extends BoundedPayloadCodec[String](codecSettings) {
    override val currentSchemaVersion: Int = 1
    override val minReadableSchemaVersion: Int = 1

    override protected def encodePayload(value: String): Either[RejectCode, Array[Byte]] =
      Right(value.getBytes(UTF_8))

    override protected def decodePayload(schemaVersion: Int, bytes: Array[Byte]): Either[RejectCode, String] =
      Right(new String(bytes, UTF_8))
  }

  def newTempH2JdbcUrl(prefix: String): (Path, String) = {
    val dir = Files.createTempDirectory(prefix)
    val dbPath = dir.resolve("monarch_w2b2").toAbsolutePath.toString
    val url =
      s"jdbc:h2:file:$dbPath;MODE=PostgreSQL;DATABASE_TO_LOWER=TRUE;DEFAULT_NULL_ORDERING=HIGH"
    (dir, url)
  }

  def deleteTempDir(dir: Path): Unit =
    if (Files.exists(dir)) {
      val _ = Try {
        val stream = Files.walk(dir)
        try
          stream
            .sorted(Comparator.reverseOrder())
            .iterator()
            .asScala
            .foreach(p => Files.deleteIfExists(p))
        finally stream.close()
      }
    }

  def buildH2JdbcConfig(jdbcUrl: String): Config =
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
           |  refresh-interval = 25ms
           |  max-buffer-size = 500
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

  def openH2DataSource(jdbcUrl: String, maxPoolSize: Int = 4): HikariDataSource = {
    val cfg = new HikariConfig()
    cfg.setJdbcUrl(jdbcUrl)
    cfg.setUsername("sa")
    cfg.setPassword("")
    cfg.setDriverClassName(JdbcSqlDialect.H2.jdbcDriverClass)
    cfg.setMaximumPoolSize(maxPoolSize)
    new HikariDataSource(cfg)
  }

  def initAllH2Tables(jdbcUrl: String): Either[RejectCode, Unit] = {
    val ds = openH2DataSource(jdbcUrl, maxPoolSize = 2)
    try
      Using.resource(ds.getConnection()) { conn =>
        for {
          _ <- JdbcReadSideSchema.createAkkaPersistenceJdbcTablesIfNotExists(conn, JdbcSqlDialect.H2)
          _ <- JdbcReadSideSchema.createAkkaProjectionJdbcTablesIfNotExists(conn)
          _ <- JdbcReadSideSchema.createReadSideTablesIfNotExists(conn)
        } yield ()
      }
    finally ds.close()
  }

  def makeProjectionSettings(
      retentionDays: Int = 30,
      batchCommitSize: Int = 50,
      maxTimelineRows: Int = 5000
  ): ReadSideProjectionSettings =
    ReadSideProjectionSettings
      .create(
        retentionDays,
        batchCommitSize,
        maxTimelineRows,
        50,
        jdbcPoolMaxSize = 4,
        jdbcDialect = JdbcSqlDialect.H2
      )
      .fold(e => throw new IllegalStateException(e.toString), identity)

  def makeApiConfig(
      ssePatchBufferSize: Int = 128,
      sseClientQueueCapacity: Int = 32,
      maxSseClients: Int = 8,
      sseHeartbeatInterval: FiniteDuration = 10.seconds
  ): ReadSideApiConfig =
    ReadSideApiConfig
      .create(
        host = "127.0.0.1",
        port = 0,
        maxWorkers = 2,
        maxBodyBytes = 4096,
        maxSseClients = maxSseClients,
        defaultPageLimit = 100,
        maxPageLimit = 500,
        ssePatchBufferSize = ssePatchBufferSize,
        sseClientQueueCapacity = sseClientQueueCapacity,
        sseHeartbeatInterval = sseHeartbeatInterval,
        lagDegradedThresholdMillis = 5000L,
        playSecretKey = TestPlaySecret
      )
      .fold(e => throw new IllegalStateException(e.toString), identity)

  def makeControlPlaneSettings(): ControlPlaneSettings =
    ControlPlaneSettings
      .create(
        rotationStuckThreshold = 30.seconds,
        rotationEscalateThreshold = 5.minutes,
        rotationResignInterval = 10.seconds,
        genProofTtl = 5.minutes,
        breakpointRemindThreshold = 15.minutes,
        breakpointEscalateThreshold = 60.minutes,
        maxExcludedAreas = 4,
        maxTokenAuditRetained = 64,
        snapshotEvery = 100,
        keepNSnapshots = 2
      )
      .fold(e => throw new IllegalStateException(e.toString), identity)

  def makeLotSettings(): LotSettings =
    LotSettings
      .create(
        decisionTimeout = 30.seconds,
        idempotencyWindowSize = 128,
        envelopeBudget = EnvelopeBudget.Default,
        verificationBudgetMaxRetries = 3,
        snapshotEvery = 100,
        keepNSnapshots = 2
      )
      .fold(e => throw new IllegalStateException(e.toString), identity)

  def makeHostSettings(
      heartbeatTimeout: FiniteDuration = 5.minutes,
      transitionTimeout: Option[FiniteDuration] = None,
      requireCustodyReservation: Boolean = false
  ): EquipmentHostSettings =
    EquipmentHostSettings
      .create(
        payloadCodecSettings = codecSettings,
        heartbeatTimeout = heartbeatTimeout,
        feedbackAckRetryInterval = 5.minutes,
        passivateRetryBackoff = 50.millis,
        passivateMaxRetries = 2,
        transitionTimeout = transitionTimeout,
        snapshotEvery = 100,
        keepNSnapshots = 2,
        requireCustodyReservation = requireCustodyReservation
      )
      .fold(e => throw new IllegalStateException(e.toString), identity)

  def httpGet(port: Int, path: String, token: String = ReadToken): HttpResponse[String] = {
    val req = HttpRequest
      .newBuilder(URI.create(s"http://127.0.0.1:$port$path"))
      .header("Authorization", s"Bearer $token")
      .timeout(Duration.ofSeconds(10))
      .GET()
      .build()
    httpClient.send(req, HttpResponse.BodyHandlers.ofString())
  }

  def openRawSseStream(
      port: Int,
      path: String,
      lastEventIdOpt: Option[String] = None,
      timeoutSeconds: Long = 10L
  ): HttpResponse[InputStream] = {
    val builder = HttpRequest
      .newBuilder(URI.create(s"http://127.0.0.1:$port$path"))
      .header("Authorization", s"Bearer $ReadToken")
      .timeout(Duration.ofSeconds(timeoutSeconds))
      .GET()
    lastEventIdOpt.foreach(id => builder.header("Last-Event-ID", id))
    httpClient.send(builder.build(), HttpResponse.BodyHandlers.ofInputStream())
  }

  def readSseFramesFromStream(
      stream: InputStream,
      expectedFrames: Int,
      timeoutSeconds: Long = 10L
  ): Vector[ParsedSseFrame] = {
    val exec = Executors.newSingleThreadExecutor(new ThreadFactory {
      override def newThread(r: Runnable): Thread = {
        val t = new Thread(r, "w2b2-sse-reader")
        t.setDaemon(true)
        t
      }
    })
    val ec = ExecutionContext.fromExecutor(exec)
    val fut = Future {
      Using.resource(new BufferedReader(new InputStreamReader(stream, UTF_8))) { reader =>
        readFramesLoop(reader, expectedFrames, Vector.empty, None, None, Vector.empty)
      }
    }(ec)
    try Await.result(fut, timeoutSeconds.seconds)
    finally {
      val _ = Try(stream.close())
      val _ = exec.shutdownNow()
      val _ = exec.awaitTermination(1L, TimeUnit.SECONDS)
    }
  }

  def readSseFrames(
      port: Int,
      path: String,
      expectedFrames: Int,
      lastEventIdOpt: Option[String] = None,
      timeoutSeconds: Long = 10L
  ): (Int, Vector[ParsedSseFrame]) = {
    val resp = openRawSseStream(port, path, lastEventIdOpt, timeoutSeconds)
    val status = resp.statusCode()
    val frames =
      if (status != 200) {
        Using.resource(resp.body())(_ => Vector.empty[ParsedSseFrame])
      } else {
        readSseFramesFromStream(resp.body(), expectedFrames, timeoutSeconds)
      }
    (status, frames)
  }

  @annotation.tailrec
  private def readFramesLoop(
      reader: BufferedReader,
      expectedFrames: Int,
      acc: Vector[ParsedSseFrame],
      curId: Option[String],
      curEvent: Option[String],
      curData: Vector[String]
  ): Vector[ParsedSseFrame] =
    if (acc.size >= expectedFrames) {
      acc
    } else {
      val line = reader.readLine()
      if (line == null) {
        if (curData.nonEmpty) acc :+ ParsedSseFrame(curId, curEvent, curData.mkString("\n"))
        else acc
      } else if (line.isEmpty) {
        val nextAcc =
          if (curData.nonEmpty) acc :+ ParsedSseFrame(curId, curEvent, curData.mkString("\n"))
          else acc
        readFramesLoop(reader, expectedFrames, nextAcc, None, None, Vector.empty)
      } else if (line.take(3) == "id:") {
        readFramesLoop(reader, expectedFrames, acc, Some(line.drop(3).trim), curEvent, curData)
      } else if (line.take(6) == "event:") {
        readFramesLoop(reader, expectedFrames, acc, curId, Some(line.drop(6).trim), curData)
      } else if (line.take(5) == "data:") {
        readFramesLoop(reader, expectedFrames, acc, curId, curEvent, curData :+ line.drop(5).trim)
      } else {
        readFramesLoop(reader, expectedFrames, acc, curId, curEvent, curData)
      }
    }

  def queryTotalJournalRowCount(ds: HikariDataSource): Int =
    Using.resource(ds.getConnection()) { conn =>
      Using.resource(conn.createStatement()) { st =>
        Using.resource(st.executeQuery("""SELECT COUNT(*) FROM "event_journal"""")) { rs =>
          if (rs.next()) rs.getInt(1) else 0
        }
      }
    }

  def queryStoredProjectionOffset(ds: HikariDataSource): Option[Long] = {
    val projKey = MonarchJdbcProjection.projectionId().key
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

  def queryTaggedJournalRowCount(ds: HikariDataSource): Int =
    Using.resource(ds.getConnection()) { conn =>
      Using.resource(conn.createStatement()) { st =>
        Using.resource(st.executeQuery("""SELECT COUNT(*) FROM "event_tag" WHERE "tag" = 'monarch-readside'""")) { rs =>
          if (rs.next()) rs.getInt(1) else 0
        }
      }
    }

  def queryJournalSerializerIds(ds: HikariDataSource): Set[Int] =
    Using.resource(ds.getConnection()) { conn =>
      Using.resource(conn.createStatement()) { st =>
        Using.resource(
          st.executeQuery(
            """SELECT DISTINCT j."event_ser_id" FROM "event_journal" j INNER JOIN "event_tag" t ON j."ordering" = t."event_id" WHERE t."tag" = 'monarch-readside'"""
          )
        ) { rs =>
          val b = Vector.newBuilder[Int]
          while (rs.next()) {
            b += rs.getInt(1)
          }
          b.result().toSet
        }
      }
    }

  /** Audits EVERY tagged event persisted in `akka-persistence-jdbc` against:
    *   1. Registered Protobuf serializer IDs (`R-22`, zero Jackson/Java serialization)
    *   2. Canonical 63-event `P0EventRegistry` (`eventType`, `schemaVersion == 1`, valid 3-lane `TimelineLane`)
    *   3. All 5 equipment provenance anchors (`equipmentId`, `areaId`, `equipmentAreaBatchId`, `enteredAtMillis > 0`,
    *      and `departedAtMillis >= enteredAtMillis` on `MaterialDepartedRecorded`)
    */
  def auditPersistedJournal(
      system: ActorSystem[_],
      ds: HikariDataSource
  ): Either[String, JournalP0AuditResult] = {
    val totalJournalRows = queryTotalJournalRowCount(ds)
    val taggedCount = queryTaggedJournalRowCount(ds)
    if (totalJournalRows != taggedCount) {
      return Left(s"Untagged journal rows detected: event_journal=$totalJournalRows vs event_tag=$taggedCount")
    }
    val serIds = queryJournalSerializerIds(ds)
    val unknownSers = serIds -- RegisteredProtobufSerializerIds
    if (unknownSers.nonEmpty) {
      return Left(s"Non-Protobuf serializer IDs detected in journal: $unknownSers")
    }

    val readJournal = PersistenceQuery(system).readJournalFor[JdbcReadJournal](JdbcReadJournal.Identifier)
    val rawEnvelopes = Await.result(
      readJournal
        .currentEventsByTag(MonarchProjectionTags.ReadSide, NoOffset)
        .runWith(Sink.seq)(Materializer(system)),
      15.seconds
    )

    val initialAcc: Either[
      String,
      (ReadSideProjectionState, Set[String], Set[String], Map[(EquipmentId, AreaId, EquipmentAreaBatchId), Long], Int)
    ] = Right((ReadSideProjectionState(), Set.empty, Set.empty, Map.empty, 0))

    rawEnvelopes
      .foldLeft(initialAcc) { (accEither, raw) =>
        accEither.flatMap { case (projState, types, pids, openAnchors, closedCount) =>
          val eventRef: AnyRef = raw.event match {
            case ref: AnyRef => ref
            case other => other.toString
          }
          val adaptedEither = MonarchJdbcProjection.adaptEventEnvelope(
            projState,
            akka.projection.eventsourced.EventEnvelope(
              offset = raw.offset,
              persistenceId = raw.persistenceId,
              sequenceNr = raw.sequenceNr,
              event = eventRef,
              timestamp = raw.timestamp
            )
          )
          adaptedEither match {
            case Left(err) => Left(s"Failed to adapt envelope ${raw.persistenceId}#${raw.sequenceNr}: $err")
            case Right(env) =>
              verifyEnvelopeAndAnchors(projState, env, types, pids, openAnchors, closedCount)
          }
        }
      }
      .map { case (_, types, pids, _, closedCount) =>
        JournalP0AuditResult(
          totalTaggedRows = rawEnvelopes.size,
          distinctEventTypes = types,
          distinctPersistenceIds = pids,
          serializerIds = serIds,
          closedProvenanceCycles = closedCount
        )
      }
  }

  private def verifyEnvelopeAndAnchors(
      projState: ReadSideProjectionState,
      env: ProjectionEnvelope,
      types: Set[String],
      pids: Set[String],
      openAnchors: Map[(EquipmentId, AreaId, EquipmentAreaBatchId), Long],
      closedCount: Int
  ): Either[
    String,
    (ReadSideProjectionState, Set[String], Set[String], Map[(EquipmentId, AreaId, EquipmentAreaBatchId), Long], Int)
  ] =
    P0EventRegistry.ByEventType.get(env.eventType) match {
      case None =>
        Left(s"Unregistered P0 eventType in journal: ${env.eventType} (pid=${env.persistenceId})")
      case Some(spec) =>
        val validLanes: Set[TimelineLane] = Set(TimelineLane.Physical, TimelineLane.Judgment, TimelineLane.Control)
        val lotWoMissing = env.payload match {
          case JournalEventPayload.Lot(woId, _, _) => woId.value.trim.isEmpty
          case _ => false
        }
        if (env.schemaVersion != spec.schemaVersion) {
          Left(s"Schema version mismatch for ${env.eventType}: ${env.schemaVersion} != ${spec.schemaVersion}")
        } else if (env.aggregateKind != spec.aggregateKind) {
          Left(s"Aggregate kind mismatch for ${env.eventType}: ${env.aggregateKind} != ${spec.aggregateKind}")
        } else if (!validLanes.contains(spec.defaultLane)) {
          Left(s"Invalid timeline lane for ${env.eventType}: ${spec.defaultLane}")
        } else if (env.occurredAtMillis <= 0L) {
          Left(s"Invalid occurredAtMillis=${env.occurredAtMillis} for ${env.eventType}")
        } else if (lotWoMissing) {
          Left(s"Unresolved empty workOrderId on LotEvent ${env.eventType} (pid=${env.persistenceId})")
        } else {
          val anchorCheck = checkProvenanceAnchor(env.payload, openAnchors, closedCount)
          anchorCheck.map { case (nextOpen, nextClosed) =>
            val nextProjState = env.payload match {
              case JournalEventPayload.Lot(woId, origId, init: LotEvent.LotInitialized) =>
                val stub = net.imadz.monarch.persistence.readside.LotView(
                  workOrderId = woId,
                  originalLotId = origId,
                  lotId = init.lotId,
                  lotPhase = ReadSideConstants.PhaseActive,
                  totalItems = init.totalItems,
                  totalAmountMinor = init.totalAmountMinor,
                  completedItems = 0L,
                  failedItems = 0L,
                  uncertainItems = 0L,
                  inFlightItems = 0L,
                  pendingBreakpointItems = 0L,
                  completedAmountMinor = 0L,
                  failedAmountMinor = 0L,
                  uncertainAmountMinor = 0L,
                  inFlightAmountMinor = 0L,
                  pendingBreakpointAmountMinor = 0L,
                  awaitingToken = false,
                  activeHolds = Vector.empty,
                  activeNodes = Set(init.entryNodeId),
                  activeProcessBatches = Vector.empty,
                  pendingBreakpoints = Vector.empty,
                  historySummary = Map.empty,
                  updatedAtMillis = init.initializedAtMillis,
                  lastGlobalSeq = env.globalSeq
                )
                projState.copy(lots = projState.lots.updated(origId, stub))
              case _ => projState
            }
            (nextProjState, types + env.eventType, pids + env.persistenceId, nextOpen, nextClosed)
          }
        }
    }

  private def verifyHostPayloadAnchorIds(
      label: String,
      envAreaId: AreaId,
      envEqId: EquipmentId,
      evAreaId: AreaId,
      evEqId: EquipmentId,
      eabId: EquipmentAreaBatchId
  ): Either[String, Unit] =
    if (evEqId.value.trim.isEmpty || evAreaId.value.trim.isEmpty || eabId.value.trim.isEmpty) {
      Left(s"Missing Protobuf provenance anchor field on $label: eq=$evEqId area=$evAreaId eab=$eabId")
    } else if (evEqId != envEqId || evAreaId != envAreaId) {
      Left(s"Protobuf provenance anchor drift on $label: payload=($evAreaId,$evEqId) vs pid=($envAreaId,$envEqId)")
    } else {
      Right(())
    }

  private def checkProvenanceAnchor(
      payload: JournalEventPayload,
      openAnchors: Map[(EquipmentId, AreaId, EquipmentAreaBatchId), Long],
      closedCount: Int
  ): Either[String, (Map[(EquipmentId, AreaId, EquipmentAreaBatchId), Long], Int)] =
    payload match {
      case JournalEventPayload.Host(areaId, eqId, ev: EquipmentHostEvent.PrepareRequested) =>
        verifyHostPayloadAnchorIds("PrepareRequested", areaId, eqId, ev.areaId, ev.equipmentId, ev.equipmentAreaBatchId)
          .flatMap { _ =>
            if (ev.enteredAtMillis <= 0L) Left(s"Invalid enteredAtMillis=${ev.enteredAtMillis} on PrepareRequested")
            else
              Right(
                (
                  openAnchors.updated((ev.equipmentId, ev.areaId, ev.equipmentAreaBatchId), ev.enteredAtMillis),
                  closedCount
                )
              )
          }
      case JournalEventPayload.Host(areaId, eqId, ev: EquipmentHostEvent.ProcessingCompletedRecorded) =>
        verifyHostPayloadAnchorIds(
          "ProcessingCompletedRecorded",
          areaId,
          eqId,
          ev.areaId,
          ev.equipmentId,
          ev.equipmentAreaBatchId
        ).map(_ => (openAnchors, closedCount))
      case JournalEventPayload.Host(areaId, eqId, ev: EquipmentHostEvent.HeartbeatLostRecorded) =>
        verifyHostPayloadAnchorIds(
          "HeartbeatLostRecorded",
          areaId,
          eqId,
          ev.areaId,
          ev.equipmentId,
          ev.equipmentAreaBatchId
        ).map(_ => (openAnchors, closedCount))
      case JournalEventPayload.Host(areaId, eqId, ev: EquipmentHostEvent.MaterialDepartedRecorded) =>
        verifyHostPayloadAnchorIds(
          "MaterialDepartedRecorded",
          areaId,
          eqId,
          ev.areaId,
          ev.equipmentId,
          ev.equipmentAreaBatchId
        ).flatMap { _ =>
          openAnchors.get((ev.equipmentId, ev.areaId, ev.equipmentAreaBatchId)) match {
            case None =>
              Left(
                s"MaterialDepartedRecorded without prior PrepareRequested anchor: (${ev.equipmentId}, ${ev.areaId}, ${ev.equipmentAreaBatchId})"
              )
            case Some(enteredAt) if ev.departedAtMillis < enteredAt =>
              Left(s"Provenance ordering violation: departedAt=${ev.departedAtMillis} < enteredAt=$enteredAt")
            case Some(_) =>
              Right((openAnchors.removed((ev.equipmentId, ev.areaId, ev.equipmentAreaBatchId)), closedCount + 1))
          }
        }
      case JournalEventPayload.Host(areaId, eqId, ev: EquipmentHostEvent.PostConditioningCompletedRecorded) =>
        verifyHostPayloadAnchorIds(
          "PostConditioningCompletedRecorded",
          areaId,
          eqId,
          ev.areaId,
          ev.equipmentId,
          ev.equipmentAreaBatchId
        ).map(_ => (openAnchors, closedCount))
      case JournalEventPayload.Area(_, ev: EquipmentManagerEvent.AreaGroupingLoaded) =>
        if (ev.equipmentAreaBatchId.value.trim.isEmpty || ev.processBatchIds.isEmpty || ev.lotIds.isEmpty) {
          Left(s"Missing provenance anchor fields on AreaGroupingLoaded: eab=${ev.equipmentAreaBatchId}")
        } else {
          Right((openAnchors, closedCount))
        }
      case _ =>
        Right((openAnchors, closedCount))
    }

  /** Exports an isomorphic REPLAY fixture bundle from live Play `/monitor/...` endpoints using `ReadSideApiJsonCodecs`.
    */
  def exportReplayFixture(
      scenarioId: String,
      port: Int,
      lotIds: Vector[OriginalLotId],
      correlationIds: Vector[String],
      exportedAtMillis: Long
  ): Either[String, MonarchReplayFixture] = {
    def fetch[A](path: String)(implicit reads: play.api.libs.json.Reads[A]): Either[String, A] = {
      val resp = httpGet(port, path)
      if (resp.statusCode() != 200) Left(s"GET $path returned ${resp.statusCode()}: ${resp.body()}")
      else decode[A](resp.body()).left.map(err => s"Decode failed for $path: $err")
    }

    for {
      health <- fetch[MonitorHealthResponse]("/monitor/health")
      snapshot <- fetch[MonitorSnapshotResponse]("/monitor/snapshot?limit=200&offset=0")
      cp <- fetch[ControlPlaneDetailResponse]("/monitor/control-plane")
      violations <- fetch[ViolationsQueryResponse]("/monitor/violations?limit=200&offset=0")
      branches <- lotIds.foldLeft[Either[String, Vector[LotBranchesResponse]]](Right(Vector.empty)) { (acc, lotId) =>
        acc.flatMap(vec => fetch[LotBranchesResponse](s"/monitor/lots/${lotId.value}/branches").map(vec :+ _))
      }
      timelines <- correlationIds.foldLeft[Either[String, Vector[TimelineQueryResponse]]](Right(Vector.empty)) {
        (acc, corrId) =>
          acc.flatMap(vec =>
            fetch[TimelineQueryResponse](s"/monitor/timeline?correlationId=$corrId&limit=500").map(vec :+ _)
          )
      }
    } yield MonarchReplayFixture(
      scenarioId = scenarioId,
      exportedAtMillis = exportedAtMillis,
      health = health,
      snapshot = snapshot,
      controlPlane = cp,
      branchesByLot = branches,
      timelinesByCorrelation = timelines,
      violations = violations
    )
  }

  @annotation.tailrec
  def pollUntil(deadlineNanos: Long)(cond: => Boolean): Boolean =
    if (cond) true
    else if (System.nanoTime() >= deadlineNanos) false
    else {
      Thread.sleep(40L)
      pollUntil(deadlineNanos)(cond)
    }
}

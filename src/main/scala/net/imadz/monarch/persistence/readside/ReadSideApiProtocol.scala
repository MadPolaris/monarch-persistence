package net.imadz.monarch.persistence.readside

import com.typesafe.config.Config
import net.imadz.monarch.domain._

import scala.concurrent.duration._
import scala.util.Try

/** Centralized fail-closed reject codes for `monarch-readside` 10+1 REST/SSE API (`wave_2b2/readside_api_*.ears`). */
object ReadSideApiRejectCodes {
  val ApiServerStopped: String = "API_SERVER_STOPPED"
  val ApiInvalidMaxWorkers: String = "API_INVALID_MAX_WORKERS"
  val ApiInvalidMaxBodyBytes: String = "API_INVALID_MAX_BODY_BYTES"
  val ApiInvalidMaxSseClients: String = "API_INVALID_MAX_SSE_CLIENTS"
  val ApiInvalidMaxPageLimit: String = "API_INVALID_MAX_PAGE_LIMIT"

  val HttpMethodNotAllowed405: String = "HTTP_METHOD_NOT_ALLOWED_405"
  val HttpBadRequest400: String = "HTTP_BAD_REQUEST_400"
  val HttpPayloadTooLarge413: String = "HTTP_PAYLOAD_TOO_LARGE_413"
  val HttpUnauthorized401: String = "HTTP_UNAUTHORIZED_401"
  val HttpForbiddenTokenIsolation403: String = "HTTP_FORBIDDEN_TOKEN_ISOLATION_403"
  val HttpNotFound404: String = "HTTP_NOT_FOUND_404"
  val TimelineFilterRequired400: String = "TIMELINE_FILTER_REQUIRED_400"
  val HttpIdentityMismatch400: String = "HTTP_IDENTITY_MISMATCH_400"
  val HttpEntityNotFound404: String = "HTTP_ENTITY_NOT_FOUND_404"
  val HttpEquipmentNotFound404: String = "HTTP_EQUIPMENT_NOT_FOUND_404"
  val HttpInvalidPagination400: String = "HTTP_INVALID_PAGINATION_400"
  val HttpPageLimitExceeded400: String = "HTTP_PAGE_LIMIT_EXCEEDED_400"

  val SseInvalidLastSeenSeq400: String = "SSE_INVALID_LAST_SEEN_SEQ_400"
  val SseFutureSeq400: String = "SSE_FUTURE_SEQ_400"
  val SseClientCapacityExceeded503: String = "SSE_CLIENT_CAPACITY_EXCEEDED_503"
  val SseClientNotStreaming: String = "SSE_CLIENT_NOT_STREAMING"

  val FdcHighFreqDeferredP2501: String = "FDC_HIGH_FREQ_DEFERRED_P2_501"
  val InvalidApiConfig: String = "READSIDE_API_INVALID_CONFIG"
}

/** Centralized HTTP, SSE, and statechart constants for `monarch-readside` API (`R-21` zero magic numbers/strings). */
object ReadSideApiConstants {
  val StatusOk: Int = 200
  val StatusBadRequest: Int = 400
  val StatusUnauthorized: Int = 401
  val StatusForbidden: Int = 403
  val StatusNotFound: Int = 404
  val StatusMethodNotAllowed: Int = 405
  val StatusPayloadTooLarge: Int = 413
  val StatusInternalServerError: Int = 500
  val StatusNotImplemented: Int = 501
  val StatusServiceUnavailable: Int = 503

  val MinPort: Int = 0
  val MaxPort: Int = 65535
  val MinHeartbeatMillis: Long = 100L
  val MinPlaySecretLength: Int = 32
  val ForbiddenDefaultSecret: String = "changeme"
  val BearerPrefix: String = "Bearer "
  val BearerPrefixLen: Int = 7

  val MethodGet: String = "GET"
  val HeaderAuthorization: String = "Authorization"
  val HeaderLastEventId: String = "Last-Event-ID"
  val HeaderContentLength: String = "Content-Length"
  val JsonContentType: String = "application/json; charset=utf-8"
  val SseContentType: String = "text/event-stream; charset=utf-8"

  val SseEventPatch: String = "patch"
  val SseEventSnapshotRequired: String = "snapshot-required"
  val SseEventHeartbeat: String = "heartbeat"
  val SseOpUpsert: String = "upsert"
  val SseOpDelete: String = "delete"
  val SnapshotPath: String = "/monitor/snapshot"

  val SseReasonGap: String = "RETENTION_GAP"
  val SseReasonSlowClient: String = "SLOW_CLIENT_FALLBACK"

  val ServerStopped: String = "Stopped"
  val ServerRunning: String = "Running"
  val HealthHealthy: String = "Healthy"
  val HealthLagging: String = "Lagging"
  val HealthHalted: String = "Halted"
  val SseDisconnected: String = "Disconnected"
  val SseStreaming: String = "Streaming"
  val SseSnapshotRequired: String = "SnapshotRequired"
  val SseSlowFallback: String = "SlowFallback"

  val InvariantStatusPass: String = "PASS"
  val InvariantStatusFailHalted: String = "FAIL_HALTED"
  val DataSourceModeLive: String = "Live"
  val DataSourceModeReplay: String = "Replay"
  val SamplingChannelHeartbeatOnly: String = "HEARTBEAT_ONLY_P1"
  val FdcHighFreqNotice: String =
    "High-frequency FDC time-series sampling is deferred to P2; low-frequency heartbeat aggregation is active."
  val FdcModeHighFreq: String = "high-freq"
  val RoleMonitorReadOnly: String = "MonitorReadOnly"
  val RoleControlPlaneOnly: String = "ControlPlaneOnly"

  val TableWorkOrder: String = "WorkOrderView"
  val TableLot: String = "LotView"
  val TableControlPlane: String = "ControlPlaneView"
  val TableEquipmentArea: String = "EquipmentAreaView"
  val TableTimeline: String = "TimelineView"
  val TableViolation: String = "InvariantViolationView"
  val TableSplitMergeEdge: String = "SplitMergeEdge"
  val TableBranch: String = "BranchView"
  val TableCustodyPool: String = "CustodyPoolView"
  val TableDeliveryTransfer: String = "DeliveryTransferView"
  val TableCustodyReBatch: String = "CustodyReBatchView"

  val TargetServerState: String = "serverState"
  val TargetProjectionState: String = "projectionState"
  val TargetSseClientState: String = "sseClientState"
}

/** Orthogonal Region 2 (`ProjectionHealth`) of `ReadSideApi` statechart (`monarch_statecharts.json`). */
sealed trait ProjectionHealthState {
  def name: String
}

object ProjectionHealthState {
  case object Healthy extends ProjectionHealthState { val name: String = ReadSideApiConstants.HealthHealthy }
  case object Lagging extends ProjectionHealthState { val name: String = ReadSideApiConstants.HealthLagging }
  case object Halted extends ProjectionHealthState { val name: String = ReadSideApiConstants.HealthHalted }

  def parse(raw: String): Option[ProjectionHealthState] = raw match {
    case ReadSideApiConstants.HealthHealthy => Some(Healthy)
    case ReadSideApiConstants.HealthLagging => Some(Lagging)
    case ReadSideApiConstants.HealthHalted => Some(Halted)
    case _ => None
  }
}

/** Orthogonal Region 3 (`SseClient`) phase vocabulary (`monarch_statecharts.json`). */
sealed trait SseClientPhase {
  def name: String
}

object SseClientPhase {
  case object Disconnected extends SseClientPhase { val name: String = ReadSideApiConstants.SseDisconnected }
  case object Streaming extends SseClientPhase { val name: String = ReadSideApiConstants.SseStreaming }
  case object SnapshotRequired extends SseClientPhase { val name: String = ReadSideApiConstants.SseSnapshotRequired }
  case object SlowFallback extends SseClientPhase { val name: String = ReadSideApiConstants.SseSlowFallback }

  def parse(raw: String): Option[SseClientPhase] = raw match {
    case ReadSideApiConstants.SseDisconnected => Some(Disconnected)
    case ReadSideApiConstants.SseStreaming => Some(Streaming)
    case ReadSideApiConstants.SseSnapshotRequired => Some(SnapshotRequired)
    case ReadSideApiConstants.SseSlowFallback => Some(SlowFallback)
    case _ => None
  }
}

/** Active SSE session sub-state scoped strictly inside `ReadSideApiState.Running` (`[AX-API-STATE]`). */
sealed trait SseSessionRegion {
  def phase: SseClientPhase
  def activeSseClients: Long
}

object SseSessionRegion {
  final case class Disconnected(activeSseClients: Long) extends SseSessionRegion {
    def phase: SseClientPhase = SseClientPhase.Disconnected
  }

  final case class Streaming(activeSseClients: Long) extends SseSessionRegion {
    def phase: SseClientPhase = SseClientPhase.Streaming
  }

  final case class SnapshotRequired(activeSseClients: Long) extends SseSessionRegion {
    def phase: SseClientPhase = SseClientPhase.SnapshotRequired
  }

  final case class SlowFallback(activeSseClients: Long) extends SseSessionRegion {
    def phase: SseClientPhase = SseClientPhase.SlowFallback
  }
}

/** Parameterized R-19 capacity and pagination bounds held by `ReadSideApiState` (`[AX-API-BOUNDS]`). */
final case class ReadSideApiBounds(
    maxWorkers: Long,
    maxBodyBytes: Long,
    maxSseClients: Long,
    maxPageLimit: Long
)

/** Monotonic SSE catch-up sequence window (`0 <= retentionFloorSeq <= lastServedSeq`). */
final case class SseSeqWindow(
    retentionFloorSeq: Long,
    lastServedSeq: Long
)

/** Statechart-driven Sum Type for `ReadSideApi` (`monarch_statecharts.json`):
  *   - `Stopped`: structurally guarantees `sseClientPhase == Disconnected` and `activeSseClients == 0L`.
  *   - `Running`: carries active `SseSessionRegion`, making `Stopped + Streaming` unrepresentable.
  */
sealed trait ReadSideApiState {
  def serverStateName: String
  def projectionHealth: ProjectionHealthState
  def bounds: ReadSideApiBounds
  def seqWindow: SseSeqWindow
  def sseClientPhase: SseClientPhase
  def activeSseClients: Long
}

object ReadSideApiState {
  final case class Stopped(
      projectionHealth: ProjectionHealthState,
      bounds: ReadSideApiBounds,
      seqWindow: SseSeqWindow
  ) extends ReadSideApiState {
    val serverStateName: String = ReadSideApiConstants.ServerStopped
    val sseClientPhase: SseClientPhase = SseClientPhase.Disconnected
    val activeSseClients: Long = 0L
  }

  final case class Running(
      projectionHealth: ProjectionHealthState,
      bounds: ReadSideApiBounds,
      seqWindow: SseSeqWindow,
      sseSession: SseSessionRegion
  ) extends ReadSideApiState {
    val serverStateName: String = ReadSideApiConstants.ServerRunning
    def sseClientPhase: SseClientPhase = sseSession.phase
    def activeSseClients: Long = sseSession.activeSseClients
  }
}

/** Outcome of evaluating a `ReadSideApi` statechart transition. */
sealed trait ReadSideApiOutcome

object ReadSideApiOutcome {
  final case class Rejected(code: RejectCode) extends ReadSideApiOutcome
  final case class Transitioned(target: String, value: String, nextState: ReadSideApiState) extends ReadSideApiOutcome
  final case class SucceededEmpty(nextState: ReadSideApiState) extends ReadSideApiOutcome
}

/** Token role isolation enum (`MonitorReadOnly` vs `ControlPlaneOnly`). */
sealed trait ReadSideTokenRole {
  def name: String
}

object ReadSideTokenRole {
  case object MonitorReadOnly extends ReadSideTokenRole { val name: String = ReadSideApiConstants.RoleMonitorReadOnly }
  case object ControlPlaneOnly extends ReadSideTokenRole {
    val name: String = ReadSideApiConstants.RoleControlPlaneOnly
  }

  def parse(raw: String): Option[ReadSideTokenRole] = raw match {
    case ReadSideApiConstants.RoleMonitorReadOnly => Some(MonitorReadOnly)
    case ReadSideApiConstants.RoleControlPlaneOnly => Some(ControlPlaneOnly)
    case _ => None
  }
}

/** Validated, fully parameterized configuration for `monarch-readside` HTTP/SSE server (§9.3 / R-19). */
sealed abstract case class ReadSideApiConfig private (
    host: String,
    port: Int,
    maxWorkers: Int,
    maxBodyBytes: Int,
    maxSseClients: Int,
    defaultPageLimit: Int,
    maxPageLimit: Int,
    ssePatchBufferSize: Int,
    sseClientQueueCapacity: Int,
    sseHeartbeatInterval: FiniteDuration,
    lagDegradedThresholdMillis: Long,
    playSecretKey: String
) {
  def toBounds: ReadSideApiBounds =
    ReadSideApiBounds(
      maxWorkers = maxWorkers.toLong,
      maxBodyBytes = maxBodyBytes.toLong,
      maxSseClients = maxSseClients.toLong,
      maxPageLimit = maxPageLimit.toLong
    )
}

object ReadSideApiConfig {
  def create(
      host: String,
      port: Int,
      maxWorkers: Int,
      maxBodyBytes: Int,
      maxSseClients: Int,
      defaultPageLimit: Int,
      maxPageLimit: Int,
      ssePatchBufferSize: Int,
      sseClientQueueCapacity: Int,
      sseHeartbeatInterval: FiniteDuration,
      lagDegradedThresholdMillis: Long,
      playSecretKey: String
  ): Either[RejectCode, ReadSideApiConfig] =
    for {
      cleanHost <- requireNonBlank("host", host)
      _ <- requirePort(port)
      _ <- requirePositive(maxWorkers, ReadSideApiRejectCodes.ApiInvalidMaxWorkers)
      _ <- requirePositive(maxBodyBytes, ReadSideApiRejectCodes.ApiInvalidMaxBodyBytes)
      _ <- requirePositive(maxSseClients, ReadSideApiRejectCodes.ApiInvalidMaxSseClients)
      _ <- requirePositive(maxPageLimit, ReadSideApiRejectCodes.ApiInvalidMaxPageLimit)
      _ <- requirePageDefault(defaultPageLimit, maxPageLimit)
      _ <- requirePositiveConfig("ssePatchBufferSize", ssePatchBufferSize)
      _ <- requirePositiveConfig("sseClientQueueCapacity", sseClientQueueCapacity)
      _ <- requireHeartbeat(sseHeartbeatInterval)
      _ <- requirePositiveLong("lagDegradedThresholdMillis", lagDegradedThresholdMillis)
      cleanSecret <- requireSecret(playSecretKey)
    } yield new ReadSideApiConfig(
      host = cleanHost,
      port = port,
      maxWorkers = maxWorkers,
      maxBodyBytes = maxBodyBytes,
      maxSseClients = maxSseClients,
      defaultPageLimit = defaultPageLimit,
      maxPageLimit = maxPageLimit,
      ssePatchBufferSize = ssePatchBufferSize,
      sseClientQueueCapacity = sseClientQueueCapacity,
      sseHeartbeatInterval = sseHeartbeatInterval,
      lagDegradedThresholdMillis = lagDegradedThresholdMillis,
      playSecretKey = cleanSecret
    ) {}

  def fromTypesafeConfig(cfg: Config): Either[RejectCode, ReadSideApiConfig] =
    Try {
      val host = cfg.getString("monarch.readside.http.bindHost")
      val port = cfg.getInt("monarch.readside.http.bindPort")
      val maxWorkers = cfg.getInt("monarch.readside.http.blockingThreads")
      val maxBodyBytes = cfg.getInt("monarch.readside.http.maxBodyBytes")
      val maxSseClients = cfg.getInt("monarch.readside.sse.maxClients")
      val defaultPageLimit = cfg.getInt("monarch.readside.http.defaultPageLimit")
      val maxPageLimit = cfg.getInt("monarch.readside.http.maxPageLimit")
      val patchBufferSize = cfg.getInt("monarch.readside.sse.patchBufferSize")
      val clientQueueCap = cfg.getInt("monarch.readside.sse.clientQueueCapacity")
      val heartbeatMs = cfg.getLong("monarch.readside.sse.heartbeatMillis")
      val lagThresholdMs = cfg.getLong("monarch.monitor.lagDegradedThresholdMillis")
      val secretKey =
        if (cfg.hasPath("monarch.readside.http.playSecretKey"))
          cfg.getString("monarch.readside.http.playSecretKey")
        else cfg.getString("play.http.secret.key")
      (
        host,
        port,
        maxWorkers,
        maxBodyBytes,
        maxSseClients,
        defaultPageLimit,
        maxPageLimit,
        patchBufferSize,
        clientQueueCap,
        heartbeatMs.millis,
        lagThresholdMs,
        secretKey
      )
    }.toEither.left
      .map(_ => CoreRejectCodes.harmless(ReadSideApiRejectCodes.InvalidApiConfig))
      .flatMap { case (h, p, w, b, s, dpl, mpl, buf, q, hb, lag, secret) =>
        create(h, p, w, b, s, dpl, mpl, buf, q, hb, lag, secret)
      }

  private def requireNonBlank(name: String, raw: String): Either[RejectCode, String] =
    Option(raw).map(_.trim).filter(_.nonEmpty) match {
      case Some(v) => Right(v)
      case None => Left(CoreRejectCodes.harmless(s"${ReadSideApiRejectCodes.InvalidApiConfig}:$name"))
    }

  private def requirePort(port: Int): Either[RejectCode, Unit] =
    if (port >= ReadSideApiConstants.MinPort && port <= ReadSideApiConstants.MaxPort) Right(())
    else Left(CoreRejectCodes.harmless(s"${ReadSideApiRejectCodes.InvalidApiConfig}:port"))

  private def requirePositive(value: Int, code: String): Either[RejectCode, Unit] =
    if (value > 0) Right(()) else Left(CoreRejectCodes.harmless(code))

  private def requirePositiveConfig(name: String, value: Int): Either[RejectCode, Unit] =
    if (value > 0) Right(())
    else Left(CoreRejectCodes.harmless(s"${ReadSideApiRejectCodes.InvalidApiConfig}:$name"))

  private def requirePageDefault(defaultLimit: Int, maxLimit: Int): Either[RejectCode, Unit] =
    if (defaultLimit > 0 && defaultLimit <= maxLimit) Right(())
    else Left(CoreRejectCodes.harmless(s"${ReadSideApiRejectCodes.InvalidApiConfig}:defaultPageLimit"))

  private def requireHeartbeat(d: FiniteDuration): Either[RejectCode, Unit] =
    if (d.toMillis >= ReadSideApiConstants.MinHeartbeatMillis) Right(())
    else Left(CoreRejectCodes.harmless(s"${ReadSideApiRejectCodes.InvalidApiConfig}:sseHeartbeatInterval"))

  private def requirePositiveLong(name: String, value: Long): Either[RejectCode, Unit] =
    if (value > 0L) Right(())
    else Left(CoreRejectCodes.harmless(s"${ReadSideApiRejectCodes.InvalidApiConfig}:$name"))

  private def requireSecret(raw: String): Either[RejectCode, String] =
    Option(raw)
      .map(_.trim)
      .filter(v =>
        v.length >= ReadSideApiConstants.MinPlaySecretLength &&
          !v.equalsIgnoreCase(ReadSideApiConstants.ForbiddenDefaultSecret)
      ) match {
      case Some(v) => Right(v)
      case None => Left(CoreRejectCodes.harmless(s"${ReadSideApiRejectCodes.InvalidApiConfig}:playSecretKey"))
    }
}

// --- Typed REST & SSE Wire DTOs (derived via play-json Json.format in ReadSideApiJsonCodecs) ---

final case class ApiErrorResponse(code: String, message: String, status: Int)

final case class MonitorHealthResponse(
    projectedSeq: Long,
    journalHeadSeq: Long,
    lag: Long,
    lagMillis: Long,
    invariantStatus: String,
    projectionPhase: String,
    projectionHealth: String,
    dataSourceMode: String,
    violationCount: Int
)

final case class MonitorSnapshotResponse(
    snapshotSeq: Long,
    projectionPhase: String,
    dataSourceMode: String,
    workOrders: Vector[WorkOrderView],
    lots: Vector[LotView],
    controlPlane: ControlPlaneView,
    areas: Vector[EquipmentAreaView],
    violations: Vector[InvariantViolationView],
    limit: Int,
    offset: Int,
    custodyPools: Vector[CustodyPoolView] = Vector.empty,
    deliveryTransfers: Vector[DeliveryTransferView] = Vector.empty,
    custodyReBatches: Vector[CustodyReBatchView] = Vector.empty,
    spatialSummary: SpatialConservationSummary = SpatialConservationSummary.Empty
)

final case class WorkOrderDetailResponse(
    workOrder: WorkOrderView,
    lots: Vector[LotView],
    limit: Int,
    offset: Int
)

final case class LotDetailResponse(lot: LotView)

final case class LotBranchesResponse(
    originalLotId: OriginalLotId,
    edges: Vector[SplitMergeEdge],
    branches: Vector[BranchView],
    limit: Int,
    offset: Int
)

final case class AreaDetailResponse(
    area: EquipmentAreaView,
    totalUnits: Int,
    availableUnits: Int,
    busyUnits: Int,
    alertUnits: Int,
    waitRatePct: Int,
    safeForPatch: Boolean,
    units: Vector[EquipmentUnitRow],
    queuedBatches: Vector[AreaQueuedBatchRow],
    limit: Int,
    offset: Int
)

final case class ControlPlaneDetailResponse(scope: Option[String], controlPlane: ControlPlaneView)

final case class TimelineQueryResponse(
    correlationId: Option[String],
    aggregateId: Option[String],
    fromSeq: Long,
    limit: Int,
    entries: Vector[TimelineView]
)

final case class ViolationsQueryResponse(limit: Int, offset: Int, violations: Vector[InvariantViolationView])

final case class EquipmentProgressResponse(
    equipmentId: EquipmentId,
    areaId: AreaId,
    samplingChannel: String,
    highFreqFdcAvailable: Boolean,
    fdcNotice: String,
    window: Option[String],
    executionState: String,
    occupancyPhase: String,
    heartbeatLost: Boolean,
    heartbeatLostReason: Option[String],
    verificationRequired: Boolean,
    keepAliveAlert: Boolean,
    lastProvenanceAnchor: Option[ProvenanceAnchorDto],
    observedAtMillis: Long
)

/** Typed full-row SSE view payload union (`{seq, table, key, op, view}`). */
sealed trait SseViewRow {
  def tableName: String
}

object SseViewRow {
  final case class WorkOrderRow(value: WorkOrderView) extends SseViewRow {
    def tableName: String = ReadSideApiConstants.TableWorkOrder
  }
  final case class LotRow(value: LotView) extends SseViewRow {
    def tableName: String = ReadSideApiConstants.TableLot
  }
  final case class ControlPlaneRow(value: ControlPlaneView) extends SseViewRow {
    def tableName: String = ReadSideApiConstants.TableControlPlane
  }
  final case class EquipmentAreaRow(value: EquipmentAreaView) extends SseViewRow {
    def tableName: String = ReadSideApiConstants.TableEquipmentArea
  }
  final case class TimelineRow(value: TimelineView) extends SseViewRow {
    def tableName: String = ReadSideApiConstants.TableTimeline
  }
  final case class ViolationRow(value: InvariantViolationView) extends SseViewRow {
    def tableName: String = ReadSideApiConstants.TableViolation
  }
  final case class SplitMergeEdgeRow(value: SplitMergeEdge) extends SseViewRow {
    def tableName: String = ReadSideApiConstants.TableSplitMergeEdge
  }
  final case class BranchRow(value: BranchView) extends SseViewRow {
    def tableName: String = ReadSideApiConstants.TableBranch
  }
  final case class CustodyPoolRow(value: CustodyPoolView) extends SseViewRow {
    def tableName: String = ReadSideApiConstants.TableCustodyPool
  }
  final case class DeliveryTransferRow(value: DeliveryTransferView) extends SseViewRow {
    def tableName: String = ReadSideApiConstants.TableDeliveryTransfer
  }
  final case class CustodyReBatchRow(value: CustodyReBatchView) extends SseViewRow {
    def tableName: String = ReadSideApiConstants.TableCustodyReBatch
  }
  final case class DeletedRow(tableName: String) extends SseViewRow
}

final case class SsePatchEnvelope(
    seq: Long,
    table: String,
    key: String,
    op: String,
    view: SseViewRow
)

final case class SseSnapshotRequiredPayload(
    reason: String,
    lastSeenSeq: Long,
    retentionFloorSeq: Long,
    lastServedSeq: Long,
    snapshotPath: String
)

final case class SseHeartbeatPayload(lastServedSeq: Long, observedAtMillis: Long)

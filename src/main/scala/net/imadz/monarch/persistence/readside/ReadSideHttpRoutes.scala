package net.imadz.monarch.persistence.readside

import akka.stream.scaladsl.{Flow, Keep, Sink}
import akka.util.ByteString
import net.imadz.monarch.domain._
import net.imadz.monarch.persistence.readside.ReadSideApiJsonCodecs._
import play.api.libs.streams.Accumulator
import play.api.mvc._
import play.api.routing.Router
import play.api.routing.sird._

import scala.concurrent.{ExecutionContext, Future}
import scala.util.Try

/** Authenticated monitor caller resolved from `Authorization: Bearer <token>`. */
final case class AuthenticatedMonitorCaller(
    callerId: String,
    role: ReadSideTokenRole
)

/** Pluggable bearer-token authenticator SPI (`wave_2b2.runtime-binding.json#readside-authenticator-spi`). */
trait ReadSideAuthenticator {
  def authenticate(authorizationHeader: Option[String]): Either[RejectCode, AuthenticatedMonitorCaller]
}

object ReadSideAuthenticator {

  /** Standard `Bearer <token>` authenticator enforcing fail-closed 401 on missing/invalid tokens. */
  def bearer(resolve: String => Option[AuthenticatedMonitorCaller]): ReadSideAuthenticator =
    new ReadSideAuthenticator {
      private val UnauthErr: RejectCode = CoreRejectCodes.harmless(ReadSideApiRejectCodes.HttpUnauthorized401)

      override def authenticate(authorizationHeader: Option[String]): Either[RejectCode, AuthenticatedMonitorCaller] =
        authorizationHeader.map(_.trim) match {
          case Some(hdr)
              if hdr.regionMatches(
                true,
                0,
                ReadSideApiConstants.BearerPrefix,
                0,
                ReadSideApiConstants.BearerPrefixLen
              ) =>
            val token = hdr.substring(ReadSideApiConstants.BearerPrefixLen).trim
            if (token.isEmpty) Left(UnauthErr)
            else resolve(token).toRight(UnauthErr)
          case _ => Left(UnauthErr)
        }
    }
}

/** Pluggable FDC equipment progress sampler SPI (`wave_2b2.runtime-binding.json#fdc-progress-sampler-spi`). */
trait FdcProgressSampler {
  def sample(
      equipmentId: EquipmentId,
      unit: EquipmentUnitRow,
      window: Option[String],
      highFreqRequested: Boolean,
      nowMillis: Long
  ): Either[RejectCode, EquipmentProgressResponse]
}

/** Honest P1 default sampler: returns low-frequency heartbeat aggregation and rejects high-frequency FDC with 501. */
object HeartbeatOnlyFdcSampler extends FdcProgressSampler {
  private val HighFreqDeferredErr: RejectCode =
    CoreRejectCodes.harmless(ReadSideApiRejectCodes.FdcHighFreqDeferredP2501)

  override def sample(
      equipmentId: EquipmentId,
      unit: EquipmentUnitRow,
      window: Option[String],
      highFreqRequested: Boolean,
      nowMillis: Long
  ): Either[RejectCode, EquipmentProgressResponse] =
    if (highFreqRequested) Left(HighFreqDeferredErr)
    else
      Right(
        EquipmentProgressResponse(
          equipmentId = equipmentId,
          areaId = unit.areaId,
          samplingChannel = ReadSideApiConstants.SamplingChannelHeartbeatOnly,
          highFreqFdcAvailable = false,
          fdcNotice = ReadSideApiConstants.FdcHighFreqNotice,
          window = window,
          executionState = unit.executionState,
          occupancyPhase = unit.occupancyPhase,
          heartbeatLost = unit.heartbeatLost,
          heartbeatLostReason = unit.heartbeatLostReason,
          verificationRequired = unit.verificationRequired,
          keepAliveAlert = unit.keepAliveAlert,
          lastProvenanceAnchor = unit.lastProvenanceAnchor,
          observedAtMillis = nowMillis
        )
      )
}

/** Pluggable journal head sequence provider for honest `/monitor/health` lag computation. */
trait JournalHeadSeqProvider {
  def currentHeadSeq(): Either[RejectCode, Long]
}

object JournalHeadSeqProvider {
  def fromStore(store: ReadSideStoreSpi): JournalHeadSeqProvider = new JournalHeadSeqProvider {
    override def currentHeadSeq(): Either[RejectCode, Long] =
      store.servingStatus().map(_.lastGlobalSeq)
  }
}

/** Play Framework 2.8.19 GET-only observable REST & SSE Router (`wave_2b2/readside_api_*.ears`, `R-19`, `R-25`):
  *   - Strictly GET-only: any non-GET request returns `405 HTTP_METHOD_NOT_ALLOWED_405`.
  *   - Strict `MonitorReadOnly` bearer token isolation (`401` invalid/missing, `403` non-read-only token).
  *   - Streaming bounded request body check (`413` over `config.maxBodyBytes`, `400` negative `Content-Length`).
  *   - Serves all 10+1 endpoints + native Play `EventSource` SSE (`text/event-stream`, `snapshot-required`).
  */
final class ReadSideHttpRoutes(
    val config: ReadSideApiConfig,
    store: ReadSideStoreSpi,
    authenticator: ReadSideAuthenticator,
    sseHub: ReadSideSseHub,
    stateProvider: () => ReadSideApiState,
    fdcSampler: FdcProgressSampler = HeartbeatOnlyFdcSampler,
    journalHeadProvider: Option[JournalHeadSeqProvider] = None,
    clockMillis: () => Long = () => System.currentTimeMillis()
) {

  private val headProvider: JournalHeadSeqProvider =
    journalHeadProvider.getOrElse(JournalHeadSeqProvider.fromStore(store))
  private val queryHandler =
    new ReadSideQueryHandler(config, store, headProvider, fdcSampler, stateProvider, clockMillis)

  /** Builds the composable Play Framework 2.8.19 `Router` backed by `play.api.routing.sird`. */
  def router(
      actionBuilder: DefaultActionBuilder,
      bodyParsers: PlayBodyParsers
  )(implicit ec: ExecutionContext): Router = {
    val _ = bodyParsers
    val bounded = boundedBodyParser(config.maxBodyBytes)
    val rejectNoBody = BodyParser("monarch-reject-no-body")(_ => Accumulator.done(Right(())))
    Router.from(
      globalRoutes(actionBuilder, bounded, rejectNoBody)
        .orElse(custodyRoutes(actionBuilder, bounded))
        .orElse(entityRoutes(actionBuilder, bounded))
    )
  }

  private def globalRoutes(
      ab: DefaultActionBuilder,
      bounded: BodyParser[Either[RejectCode, Long]],
      rejectNoBody: BodyParser[Unit]
  )(implicit ec: ExecutionContext): Router.Routes = {
    case rh if rh.method.toUpperCase != ReadSideApiConstants.MethodGet => ab(rejectNoBody)(_ => handleNonGet())
    case GET(p"/monitor/health") => ab.async(bounded)(req => Future(handleHealth(req)))
    case GET(p"/monitor/snapshot") => ab.async(bounded)(req => Future(handleSnapshot(req)))
    case GET(p"/monitor/stream") => ab.async(bounded)(req => Future(handleSseStream(req)))
    case GET(p"/monitor/control-plane") => ab.async(bounded)(req => Future(handleControlPlane(req)))
    case GET(p"/monitor/timeline") => ab.async(bounded)(req => Future(handleTimeline(req)))
    case GET(p"/monitor/violations") => ab.async(bounded)(req => Future(handleViolations(req)))
  }

  private def custodyRoutes(
      ab: DefaultActionBuilder,
      bounded: BodyParser[Either[RejectCode, Long]]
  )(implicit ec: ExecutionContext): Router.Routes = {
    case GET(p"/monitor/custody") => ab.async(bounded)(req => Future(handleCustodyPools(req)))
    case GET(p"/monitor/transfers") => ab.async(bounded)(req => Future(handleDeliveryTransfers(req)))
  }

  private def entityRoutes(
      ab: DefaultActionBuilder,
      bounded: BodyParser[Either[RejectCode, Long]]
  )(implicit ec: ExecutionContext): Router.Routes = {
    case GET(p"/monitor/work-orders/$id") => ab.async(bounded)(req => Future(handleWorkOrderById(req, id)))
    case GET(p"/monitor/lots/$id/branches") => ab.async(bounded)(req => Future(handleLotBranches(req, id)))
    case GET(p"/monitor/lots/$id") => ab.async(bounded)(req => Future(handleLotById(req, id)))
    case GET(p"/monitor/areas/$id") => ab.async(bounded)(req => Future(handleAreaById(req, id)))
    case GET(p"/monitor/equipment/$id/progress") => ab.async(bounded)(req => Future(handleEquipmentProgress(req, id)))
    case GET(_) => ab.async(bounded)(req => Future(handleUnknownRoute(req)))
  }

  private def handleNonGet(): Result =
    stateProvider() match {
      case _: ReadSideApiState.Stopped =>
        rejectResult(CoreRejectCodes.harmless(ReadSideApiRejectCodes.ApiServerStopped))
      case _: ReadSideApiState.Running =>
        rejectResult(CoreRejectCodes.harmless(ReadSideApiRejectCodes.HttpMethodNotAllowed405))
    }

  private def handleHealth(req: Request[Either[RejectCode, Long]]): Result =
    guardGlobalQuery(req, ApiRouteKind.Health, pageLimit = 1L) {
      toJsonResult(queryHandler.loadHealth())
    }

  private def handleSnapshot(req: Request[Either[RejectCode, Long]]): Result =
    withPagination(req) { (limit, offset) =>
      guardGlobalQuery(req, ApiRouteKind.Snapshot, pageLimit = limit.toLong) {
        parseOptionalStrictQuery(req, "workOrderId").fold(
          rejectResult,
          woOpt => toJsonResult(queryHandler.loadSnapshot(woOpt.map(WorkOrderId.apply), limit, offset))
        )
      }
    }

  private def handleSseStream(req: Request[Either[RejectCode, Long]]): Result =
    guardPreRouteOnly(req) match {
      case Left(err) => rejectResult(err)
      case Right(_) =>
        sseHub
          .parseLastSeenSeq(req.getQueryString("lastSeenSeq"), req.headers.get(ReadSideApiConstants.HeaderLastEventId))
          .flatMap(lastSeenOpt => sseHub.openStream(stateProvider(), lastSeenOpt)) match {
          case Left(err) => rejectResult(err)
          case Right(subscription) =>
            Results.Ok
              .chunked(subscription.source)
              .as(ReadSideApiConstants.SseContentType)
              .withHeaders(
                "Cache-Control" -> "no-cache",
                "X-Monarch-Sse-Gap-Event" -> ReadSideApiConstants.SseEventSnapshotRequired
              )
        }
    }

  private def handleWorkOrderById(req: Request[Either[RejectCode, Long]], rawId: String): Result =
    guardPreRouteOnly(req).fold(
      rejectResult,
      _ => {
        val idOk = isValidEntityId(rawId, nonBlankQuery(req, "workOrderId"))
        if (!idOk) rejectResult(CoreRejectCodes.harmless(ReadSideApiRejectCodes.HttpIdentityMismatch400))
        else
          store
            .getWorkOrder(WorkOrderId(rawId.trim))
            .fold(
              rejectResult,
              {
                case None => rejectResult(CoreRejectCodes.harmless(ReadSideApiRejectCodes.HttpEntityNotFound404))
                case Some(wo) =>
                  withPagination(req) { (limit, offset) =>
                    guardGlobalQuery(req, ApiRouteKind.WorkOrderById, pageLimit = limit.toLong) {
                      toJsonResult(queryHandler.loadWorkOrderDetail(wo, limit, offset))
                    }
                  }
              }
            )
      }
    )

  private def handleLotById(req: Request[Either[RejectCode, Long]], rawId: String): Result =
    guardPreRouteOnly(req).fold(
      rejectResult,
      _ => {
        val idOk = isValidEntityId(rawId, nonBlankQuery(req, "originalLotId"))
        if (!idOk) rejectResult(CoreRejectCodes.harmless(ReadSideApiRejectCodes.HttpIdentityMismatch400))
        else
          store
            .getLot(OriginalLotId(rawId.trim))
            .fold(
              rejectResult,
              lotOpt =>
                guardEntityQuery(req, ApiRouteKind.LotById, targetExists = lotOpt.isDefined, pageLimit = 1L) {
                  lotOpt match {
                    case None => rejectResult(CoreRejectCodes.harmless(ReadSideApiRejectCodes.HttpEntityNotFound404))
                    case Some(lot) => toJsonResult(Right(queryHandler.buildLotDetail(lot)))
                  }
                }
            )
      }
    )

  private def handleLotBranches(req: Request[Either[RejectCode, Long]], rawId: String): Result =
    guardPreRouteOnly(req).fold(
      rejectResult,
      _ => {
        val idOk = isValidEntityId(rawId, nonBlankQuery(req, "originalLotId"))
        if (!idOk) rejectResult(CoreRejectCodes.harmless(ReadSideApiRejectCodes.HttpIdentityMismatch400))
        else {
          val origId = OriginalLotId(rawId.trim)
          store
            .getLot(origId)
            .fold(
              rejectResult,
              {
                case None => rejectResult(CoreRejectCodes.harmless(ReadSideApiRejectCodes.HttpEntityNotFound404))
                case Some(_) =>
                  withPagination(req) { (limit, offset) =>
                    guardGlobalQuery(req, ApiRouteKind.LotBranches, pageLimit = limit.toLong) {
                      toJsonResult(queryHandler.loadLotBranches(origId, limit, offset))
                    }
                  }
              }
            )
        }
      }
    )

  private def handleAreaById(req: Request[Either[RejectCode, Long]], rawId: String): Result =
    guardPreRouteOnly(req).fold(
      rejectResult,
      _ => {
        val idOk = isValidEntityId(rawId, nonBlankQuery(req, "areaId"))
        if (!idOk) rejectResult(CoreRejectCodes.harmless(ReadSideApiRejectCodes.HttpIdentityMismatch400))
        else
          store
            .getEquipmentArea(AreaId(rawId.trim))
            .fold(
              rejectResult,
              {
                case None => rejectResult(CoreRejectCodes.harmless(ReadSideApiRejectCodes.HttpEntityNotFound404))
                case Some(area) =>
                  withPagination(req) { (limit, offset) =>
                    guardGlobalQuery(req, ApiRouteKind.AreaById, pageLimit = limit.toLong) {
                      toJsonResult(Right(queryHandler.buildAreaDetail(area, limit, offset)))
                    }
                  }
              }
            )
      }
    )

  private def handleControlPlane(req: Request[Either[RejectCode, Long]]): Result =
    guardGlobalQuery(req, ApiRouteKind.ControlPlane, pageLimit = 1L) {
      toJsonResult(queryHandler.loadControlPlane(nonBlankQuery(req, "scope")))
    }

  private def handleTimeline(req: Request[Either[RejectCode, Long]]): Result =
    guardPreRouteOnly(req).fold(
      rejectResult,
      _ => {
        val corrOpt = nonBlankQuery(req, "correlationId")
        val aggOpt = nonBlankQuery(req, "aggregateId")
        if (corrOpt.isEmpty && aggOpt.isEmpty)
          rejectResult(CoreRejectCodes.harmless(ReadSideApiRejectCodes.TimelineFilterRequired400))
        else {
          val parsedParams = for {
            fromSeq <- parseOptionalNonNegLong(req, "fromSeq", ReadSideApiRejectCodes.HttpInvalidPagination400)
            limit <- parseLimitOnly(req)
          } yield (fromSeq.getOrElse(0L), limit)
          parsedParams.fold(
            rejectResult,
            { case (fromSeq, limit) =>
              guardTimelineQuery(req, pageLimit = limit.toLong) {
                toJsonResult(queryHandler.loadTimeline(corrOpt, aggOpt, fromSeq, limit))
              }
            }
          )
        }
      }
    )

  private def handleViolations(req: Request[Either[RejectCode, Long]]): Result =
    withPagination(req) { (limit, offset) =>
      guardGlobalQuery(req, ApiRouteKind.Violations, pageLimit = limit.toLong) {
        toJsonResult(queryHandler.loadViolations(limit, offset))
      }
    }

  private def handleCustodyPools(req: Request[Either[RejectCode, Long]]): Result =
    withPagination(req) { (limit, offset) =>
      guardGlobalQuery(req, ApiRouteKind.Snapshot, pageLimit = limit.toLong) {
        parseOptionalStrictQuery(req, "boundAreaId").fold(
          rejectResult,
          areaOpt => toJsonResult(queryHandler.loadCustodyPools(areaOpt.map(AreaId.apply), limit, offset))
        )
      }
    }

  private def handleDeliveryTransfers(req: Request[Either[RejectCode, Long]]): Result =
    withPagination(req) { (limit, offset) =>
      guardGlobalQuery(req, ApiRouteKind.Snapshot, pageLimit = limit.toLong) {
        val badReq = CoreRejectCodes.harmless(ReadSideApiRejectCodes.HttpBadRequest400)
        val parsed = for {
          woOpt <- parseOptionalStrictQuery(req, "workOrderId")
          stageOpt <- parseOptionalStrictQuery(req, "stage")
          _ <-
            if (stageOpt.exists(!CustodyReadSideConstants.ValidTransferStages.contains(_))) Left(badReq) else Right(())
        } yield (woOpt.map(WorkOrderId.apply), stageOpt)
        parsed.fold(rejectResult, p => toJsonResult(queryHandler.loadDeliveryTransfers(p._1, p._2, limit, offset)))
      }
    }

  private def handleEquipmentProgress(req: Request[Either[RejectCode, Long]], rawId: String): Result =
    guardPreRouteOnly(req).fold(
      rejectResult,
      _ => {
        val idOk = isValidEntityId(rawId, nonBlankQuery(req, "equipmentId"))
        val eqId = EquipmentId(rawId.trim)
        val highFreq = isHighFreqRequested(req)
        val unitLookup = if (idOk) queryHandler.findEquipmentUnit(eqId) else Right(None)
        unitLookup.fold(
          rejectResult,
          unitOpt => {
            val (tokenValid, tokenRole) = resolveAuth(req)
            val evalReq = ApiFdcEvaluationRequest(
              httpMethod = req.method.toUpperCase,
              requestBodyBytes = resolveBodyBytes(req),
              tokenValid = tokenValid,
              tokenRole = tokenRole,
              equipmentIdMatches = idOk,
              targetEntryExists = unitOpt.isDefined,
              fdcHighFreqRequested = highFreq
            )
            ReadSideApiStateMachine.evaluateEquipmentProgress(stateProvider(), evalReq) match {
              case ReadSideApiOutcome.Rejected(code) => rejectResult(code)
              case _ =>
                unitOpt match {
                  case None => rejectResult(CoreRejectCodes.harmless(ReadSideApiRejectCodes.HttpEquipmentNotFound404))
                  case Some(unit) =>
                    toJsonResult(
                      queryHandler.sampleEquipmentProgress(eqId, unit, nonBlankQuery(req, "window"), highFreq)
                    )
                }
            }
          }
        )
      }
    )

  private def handleUnknownRoute(req: Request[Either[RejectCode, Long]]): Result =
    guardGlobalQuery(req, ApiRouteKind.Unknown, pageLimit = 1L) {
      rejectResult(CoreRejectCodes.harmless(ReadSideApiRejectCodes.HttpNotFound404))
    }

  private def withPagination(req: Request[Either[RejectCode, Long]])(fn: (Int, Int) => Result): Result =
    parseLimitAndOffset(req) match {
      case Left(err) => guardPreRouteOnly(req).fold(rejectResult, _ => rejectResult(err))
      case Right((limit, offset)) => fn(limit, offset)
    }

  private def guardPreRouteOnly(req: Request[Either[RejectCode, Long]]): Either[RejectCode, Unit] =
    evaluateRoute(req, ApiRouteKind.Health, timelineFilterPresent = false, targetExists = true, pageLimit = 1L)

  private def guardGlobalQuery(req: Request[Either[RejectCode, Long]], routeKind: ApiRouteKind, pageLimit: Long)(
      onAllowed: => Result
  ): Result =
    evaluateRoute(req, routeKind, timelineFilterPresent = false, targetExists = true, pageLimit = pageLimit)
      .fold(rejectResult, _ => onAllowed)

  private def guardEntityQuery(
      req: Request[Either[RejectCode, Long]],
      routeKind: ApiRouteKind,
      targetExists: Boolean,
      pageLimit: Long
  )(onAllowed: => Result): Result =
    evaluateRoute(req, routeKind, timelineFilterPresent = false, targetExists = targetExists, pageLimit = pageLimit)
      .fold(rejectResult, _ => onAllowed)

  private def guardTimelineQuery(req: Request[Either[RejectCode, Long]], pageLimit: Long)(
      onAllowed: => Result
  ): Result =
    evaluateRoute(req, ApiRouteKind.Timeline, timelineFilterPresent = true, targetExists = true, pageLimit = pageLimit)
      .fold(rejectResult, _ => onAllowed)

  private def evaluateRoute(
      req: Request[Either[RejectCode, Long]],
      routeKind: ApiRouteKind,
      timelineFilterPresent: Boolean,
      targetExists: Boolean,
      pageLimit: Long
  ): Either[RejectCode, Unit] = {
    val (tokenValid, tokenRole) = resolveAuth(req)
    val evalReq = ApiQueryEvaluationRequest(
      httpMethod = req.method.toUpperCase,
      requestBodyBytes = resolveBodyBytes(req),
      tokenValid = tokenValid,
      tokenRole = tokenRole,
      routeKind = routeKind,
      timelineFilterPresent = timelineFilterPresent,
      identityMatches = true,
      targetEntryExists = targetExists,
      pageLimit = pageLimit
    )
    ReadSideApiStateMachine.evaluateReadQuery(stateProvider(), evalReq) match {
      case ReadSideApiOutcome.Rejected(code) => Left(code)
      case _ => Right(())
    }
  }

  private def resolveAuth(req: RequestHeader): (Boolean, ReadSideTokenRole) =
    authenticator.authenticate(req.headers.get(ReadSideApiConstants.HeaderAuthorization)) match {
      case Left(_) => (false, ReadSideTokenRole.MonitorReadOnly)
      case Right(caller) => (true, caller.role)
    }

  private def resolveBodyBytes(req: Request[Either[RejectCode, Long]]): Long =
    req.body match {
      case Right(len) => len
      case Left(err) if err.businessCode == ReadSideApiRejectCodes.HttpBadRequest400 => -1L
      case Left(_) => config.maxBodyBytes.toLong + 1L
    }

  private def boundedBodyParser(
      maxBodyBytes: Int
  )(implicit ec: ExecutionContext): BodyParser[Either[RejectCode, Long]] =
    BodyParser("monarch-bounded-body") { rh =>
      val headerCheck = rh.headers.get(ReadSideApiConstants.HeaderContentLength).map(_.trim) match {
        case None => Right(None)
        case Some(raw) =>
          Try(raw.toLong).toEither.left
            .map(_ => CoreRejectCodes.harmless(ReadSideApiRejectCodes.HttpBadRequest400))
            .flatMap { cl =>
              if (cl < 0L) Left(CoreRejectCodes.harmless(ReadSideApiRejectCodes.HttpBadRequest400))
              else if (cl > maxBodyBytes.toLong)
                Left(CoreRejectCodes.harmless(ReadSideApiRejectCodes.HttpPayloadTooLarge413))
              else Right(Some(cl))
            }
      }
      headerCheck match {
        case Left(err) => Accumulator.done(Right(Left(err)))
        case Right(_) =>
          val boundedSink = Flow[ByteString]
            .scan(0L)((acc, chunk) => acc + chunk.size.toLong)
            .takeWhile(_ <= maxBodyBytes.toLong, inclusive = true)
            .toMat(Sink.lastOption[Long])(Keep.right[akka.NotUsed, Future[Option[Long]]])
          Accumulator(boundedSink).map { totalOpt =>
            val total = totalOpt.getOrElse(0L)
            if (total > maxBodyBytes.toLong)
              Right(Left(CoreRejectCodes.harmless(ReadSideApiRejectCodes.HttpPayloadTooLarge413)))
            else Right(Right(total))
          }
      }
    }

  private def parseLimitAndOffset(req: RequestHeader): Either[RejectCode, (Int, Int)] =
    for {
      limit <- parseLimitOnly(req)
      offset <- parseOptionalNonNegInt(req, "offset", ReadSideApiRejectCodes.HttpInvalidPagination400)
    } yield (limit, offset.getOrElse(0))

  private def parseLimitOnly(req: RequestHeader): Either[RejectCode, Int] =
    req.getQueryString("limit").map(_.trim).filter(_.nonEmpty) match {
      case None => Right(config.defaultPageLimit)
      case Some(raw) =>
        Try(raw.toInt).toEither.left
          .map(_ => CoreRejectCodes.harmless(ReadSideApiRejectCodes.HttpInvalidPagination400))
    }

  private def parseOptionalNonNegInt(
      req: RequestHeader,
      key: String,
      errCode: String
  ): Either[RejectCode, Option[Int]] =
    req.getQueryString(key).map(_.trim).filter(_.nonEmpty) match {
      case None => Right(None)
      case Some(raw) =>
        Try(raw.toInt).toEither.left
          .map(_ => CoreRejectCodes.harmless(errCode))
          .flatMap(v => if (v >= 0) Right(Some(v)) else Left(CoreRejectCodes.harmless(errCode)))
    }

  private def parseOptionalNonNegLong(
      req: RequestHeader,
      key: String,
      errCode: String
  ): Either[RejectCode, Option[Long]] =
    req.getQueryString(key).map(_.trim).filter(_.nonEmpty) match {
      case None => Right(None)
      case Some(raw) =>
        Try(raw.toLong).toEither.left
          .map(_ => CoreRejectCodes.harmless(errCode))
          .flatMap(v => if (v >= 0L) Right(Some(v)) else Left(CoreRejectCodes.harmless(errCode)))
    }

  private def parseOptionalStrictQuery(req: RequestHeader, key: String): Either[RejectCode, Option[String]] =
    req.getQueryString(key) match {
      case None => Right(None)
      case Some(raw) =>
        val trimmed = raw.trim
        if (trimmed.isEmpty) Left(CoreRejectCodes.harmless(ReadSideApiRejectCodes.HttpBadRequest400))
        else Right(Some(trimmed))
    }

  private def nonBlankQuery(req: RequestHeader, key: String): Option[String] =
    req.getQueryString(key).map(_.trim).filter(_.nonEmpty)

  private def isValidEntityId(pathId: String, queryMirrorOpt: Option[String]): Boolean = {
    val clean = pathId.trim
    clean.nonEmpty && !clean.exists(_.isWhitespace) && queryMirrorOpt.forall(_ == clean)
  }

  private def isHighFreqRequested(req: RequestHeader): Boolean =
    nonBlankQuery(req, "mode").exists(_.equalsIgnoreCase(ReadSideApiConstants.FdcModeHighFreq)) ||
      nonBlankQuery(req, "highFreq").exists(_.equalsIgnoreCase("true"))

  private def toJsonResult[A](res: Either[RejectCode, A])(implicit writes: play.api.libs.json.Writes[A]): Result =
    res match {
      case Left(err) => rejectResult(err)
      case Right(payload) => Results.Ok(encode(payload)).as(ReadSideApiConstants.JsonContentType)
    }

  private def rejectResult(code: RejectCode): Result = {
    val status = ReadSideQueryHandler.statusForRejectCode(code.businessCode)
    val body = encode(ApiErrorResponse(code.businessCode, code.businessCode, status))
    Results.Status(status)(body).as(ReadSideApiConstants.JsonContentType)
  }
}

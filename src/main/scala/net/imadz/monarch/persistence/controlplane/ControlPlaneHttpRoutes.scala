package net.imadz.monarch.persistence.controlplane

import akka.actor.typed.scaladsl.AskPattern._
import akka.actor.typed.{ActorRef, ActorSystem}
import akka.util.Timeout
import com.sun.net.httpserver.{HttpExchange, HttpServer}
import net.imadz.monarch.domain._
import net.imadz.monarch.persistence.controlplane.ControlPlaneCommand._
import net.imadz.monarch.persistence.controlplane.ControlPlaneHttpJsonCodecs._
import play.api.libs.json.Writes

import java.io.InputStream
import java.net.InetSocketAddress
import java.nio.charset.StandardCharsets.UTF_8
import java.time.Instant
import java.util.concurrent.{ArrayBlockingQueue, Executor, ThreadFactory, ThreadPoolExecutor, TimeUnit}
import scala.concurrent.duration._
import scala.concurrent.{ExecutionContext, Future}
import scala.jdk.CollectionConverters._
import scala.util.{Failure, Success}

/** Authenticated control-plane caller resolved from an HTTP `Authorization` header. */
final case class AuthenticatedOperator(
    operatorId: String,
    role: ControlPlaneRole
)

/** Pluggable bearer-token authenticator for `monarch-control-plane` HTTP routes. */
trait ControlPlaneAuthenticator {
  def authenticate(authorizationHeader: Option[String]): Either[RejectCode, AuthenticatedOperator]
}

object ControlPlaneAuthenticator {

  /** Standard `Bearer <token>` authenticator delegating token verification to an injected resolver. */
  def bearer(resolve: String => Option[AuthenticatedOperator]): ControlPlaneAuthenticator =
    new ControlPlaneAuthenticator {
      override def authenticate(authorizationHeader: Option[String]): Either[RejectCode, AuthenticatedOperator] =
        authorizationHeader.map(_.trim) match {
          case Some(hdr) if hdr.regionMatches(true, 0, "Bearer ", 0, 7) =>
            val token = hdr.substring(7).trim
            if (token.isEmpty) Left(CoreRejectCodes.harmless(ControlPlaneRejectCodes.UnauthorizedControlToken))
            else resolve(token).toRight(CoreRejectCodes.harmless(ControlPlaneRejectCodes.UnauthorizedControlToken))
          case _ =>
            Left(CoreRejectCodes.harmless(ControlPlaneRejectCodes.UnauthorizedControlToken))
        }
    }
}

/** Acknowledgement returned by single-step lot control actions forwarded from `monarch-control-plane`. */
final case class LotBreakpointActionAck(
    workOrderId: WorkOrderId,
    lotId: LotId,
    holdId: HoldId,
    action: String,
    operatorId: String,
    reason: String
)

/** Async outbound gateway from `monarch-control-plane` to `LotEntity` for single-step control actions. */
trait LotControlGateway {
  def releaseBreakpoint(
      workOrderId: WorkOrderId,
      lotId: LotId,
      holdId: HoldId,
      stepToNextOutcome: Boolean,
      actor: ControlActorContext
  ): Future[Either[RejectCode, LotBreakpointActionAck]]

  def applyBreakpointDisposition(
      workOrderId: WorkOrderId,
      lotId: LotId,
      holdId: HoldId,
      dispositionSummary: String,
      actor: ControlActorContext
  ): Future[Either[RejectCode, LotBreakpointActionAck]]
}

object LotControlGateway {
  val Unavailable: LotControlGateway = new LotControlGateway {
    override def releaseBreakpoint(
        workOrderId: WorkOrderId,
        lotId: LotId,
        holdId: HoldId,
        stepToNextOutcome: Boolean,
        actor: ControlActorContext
    ): Future[Either[RejectCode, LotBreakpointActionAck]] =
      Future.successful(Left(CoreRejectCodes.harmless(CoreRejectCodes.InvalidState)))

    override def applyBreakpointDisposition(
        workOrderId: WorkOrderId,
        lotId: LotId,
        holdId: HoldId,
        dispositionSummary: String,
        actor: ControlActorContext
    ): Future[Either[RejectCode, LotBreakpointActionAck]] =
      Future.successful(Left(CoreRejectCodes.harmless(CoreRejectCodes.InvalidState)))
  }
}

/** Framework-agnostic HTTP request/response types for `ControlPlaneHttpRoutes`. */
final case class ControlHttpRequest(
    method: String,
    path: String,
    headers: Map[String, String] = Map.empty,
    body: String = ""
) {
  def header(name: String): Option[String] =
    headers.collectFirst { case (k, v) if k.equalsIgnoreCase(name) => v }
}

final case class ControlHttpResponse(
    status: Int,
    body: String,
    contentType: String = "application/json; charset=utf-8"
)

/** Validated configuration for `monarch-control-plane` HTTP server (zero hardcoded defaults per §9.3). */
sealed abstract case class ControlPlaneHttpConfig private (
    host: String,
    port: Int,
    askTimeout: FiniteDuration,
    maxBodyBytes: Int,
    maxWorkers: Int,
    maxQueueSize: Int
)

object ControlPlaneHttpConfig {
  def create(
      host: String,
      port: Int,
      askTimeout: FiniteDuration,
      maxBodyBytes: Int,
      maxWorkers: Int,
      maxQueueSize: Int
  ): Either[RejectCode, ControlPlaneHttpConfig] =
    for {
      _ <- requireNonBlankHost(host)
      _ <- requireValidPort(port)
      _ <- requirePositiveDuration("httpAskTimeout", askTimeout)
      _ <- requirePositiveInt("httpMaxBodyBytes", maxBodyBytes)
      _ <- requirePositiveInt("httpMaxWorkers", maxWorkers)
      _ <- requirePositiveInt("httpMaxQueueSize", maxQueueSize)
    } yield new ControlPlaneHttpConfig(host.trim, port, askTimeout, maxBodyBytes, maxWorkers, maxQueueSize) {}

  private def requireNonBlankHost(host: String): Either[RejectCode, Unit] =
    Option(host).map(_.trim).filter(_.nonEmpty) match {
      case Some(_) => Right(())
      case None    => Left(CoreRejectCodes.harmless(s"${ControlPlaneRejectCodes.InvalidControlPlaneSettings}:httpHost"))
    }

  private def requireValidPort(port: Int): Either[RejectCode, Unit] =
    if (port >= 0 && port <= 65535) Right(())
    else Left(CoreRejectCodes.harmless(s"${ControlPlaneRejectCodes.InvalidControlPlaneSettings}:httpPort"))

  private def requirePositiveDuration(name: String, d: FiniteDuration): Either[RejectCode, Unit] =
    if (d.toNanos > 0L) Right(())
    else Left(CoreRejectCodes.harmless(s"${ControlPlaneRejectCodes.InvalidControlPlaneSettings}:$name"))

  private def requirePositiveInt(name: String, value: Int): Either[RejectCode, Unit] =
    if (value > 0) Right(())
    else Left(CoreRejectCodes.harmless(s"${ControlPlaneRejectCodes.InvalidControlPlaneSettings}:$name"))
}

/** Non-blocking HTTP route handler for standalone `monarch-control-plane` (Plan §4.3 W2b1-T3).
  *   - Physically isolated from read-only monitor routes (rejects `MonitorReadOnly` on every mutation endpoint).
  *   - Enforces 3-tier RBAC (`MonitorReadOnly` / `ControlOperator` / `ControlAdmin`) and mandatory `operatorId + reason`.
  *   - Never exposes private keys or raw signing material; token audit endpoints return SHA-256 fingerprints only.
  *   - Exposes pending breakpoint wait queue sorted by wait duration (`parkedAtMillis` ascending) with 15m/60m levels.
  */
final class ControlPlaneHttpRoutes(
    controlPlaneId: String,
    controlPlane: ActorRef[ControlPlaneCommand],
    authenticator: ControlPlaneAuthenticator,
    askTimeout: FiniteDuration,
    lotGateway: LotControlGateway = LotControlGateway.Unavailable
)(implicit system: ActorSystem[_]) {

  private implicit val timeout: Timeout     = Timeout(askTimeout)
  private implicit val ec: ExecutionContext = system.executionContext

  private val ExactRoutes: Map[(String, String), ControlHttpRequest => Future[ControlHttpResponse]] = Map(
    ("GET", "/control/health") -> (_ => Future.successful(okJson(HealthResponse("ok", controlPlaneId)))),
    ("GET", "/control/state") -> (req => withAuth(req)(_ => handleGetState())),
    ("GET", "/control/breakpoint-waits") -> (req => withAuth(req)(_ => handleGetBreakpointWaits())),
    ("GET", "/control/tokens/audits") -> (req => withAuth(req)(_ => handleGetTokenAudits())),
    ("POST", "/control/tokens/issue") -> (req => withAuth(req)(op => handleIssueToken(op, req))),
    ("POST", "/control/rotations/initiate") -> (req => withAuth(req)(op => handleInitiateRotation(op, req))),
    ("POST", "/control/rotations/supersede") -> (req => withAuth(req)(op => handleSupersedeRotation(op, req))),
    ("POST", "/control/rotations/unlock-with-exclusions") -> (req => withAuth(req)(op => handleUnlockWithExclusions(op, req))),
    ("POST", "/control/breakpoints/policies") -> (req => withAuth(req)(op => handleUpsertBreakpointPolicy(op, req)))
  )

  private val KnownControlPaths: Set[String] = ExactRoutes.keySet.map(_._2)

  def handle(req: ControlHttpRequest): Future[ControlHttpResponse] = {
    val method = req.method.trim.toUpperCase
    val path   = req.path.trim
    ExactRoutes
      .get((method, path))
      .map(_(req))
      .orElse(routeDynamic(method, path, req))
      .getOrElse {
        if (KnownControlPaths.contains(path)) {
          Future.successful(errorResponse(405, "METHOD_NOT_ALLOWED", s"Method $method not allowed for $path"))
        } else {
          Future.successful(errorResponse(404, "NOT_FOUND", s"Unknown control-plane route: $method $path"))
        }
      }
  }

  private def routeDynamic(method: String, path: String, req: ControlHttpRequest): Option[Future[ControlHttpResponse]] =
    if (method == "DELETE" && path.startsWith("/control/breakpoints/policies/")) {
      val ruleId = path.stripPrefix("/control/breakpoints/policies/").trim
      Some(withAuth(req)(op => handleRemoveBreakpointPolicy(op, ruleId, req)))
    } else if (method == "POST" && path.startsWith("/control/lots/")) {
      routeLotBreakpoint(path, req)
    } else {
      None
    }

  private def routeLotBreakpoint(path: String, req: ControlHttpRequest): Option[Future[ControlHttpResponse]] =
    if (path.endsWith("/breakpoints/release")) {
      val lotId = extractLotId(path, "/breakpoints/release")
      Some(withAuth(req)(op => handleLotBreakpointRelease(op, lotId, stepToNext = false, req)))
    } else if (path.endsWith("/breakpoints/step-next")) {
      val lotId = extractLotId(path, "/breakpoints/step-next")
      Some(withAuth(req)(op => handleLotBreakpointRelease(op, lotId, stepToNext = true, req)))
    } else if (path.endsWith("/breakpoints/disposition")) {
      val lotId = extractLotId(path, "/breakpoints/disposition")
      Some(withAuth(req)(op => handleLotBreakpointDisposition(op, lotId, req)))
    } else {
      None
    }

  private def withAuth(req: ControlHttpRequest)(fn: AuthenticatedOperator => Future[ControlHttpResponse]): Future[ControlHttpResponse] =
    authenticator.authenticate(req.header("Authorization")) match {
      case Left(err) => Future.successful(rejectResponse(err))
      case Right(op) => fn(op)
    }

  private def handleGetState(): Future[ControlHttpResponse] =
    controlPlane.ask[ControlPlaneView](GetControlPlaneSnapshot.apply).map(okJson(_))

  private def handleGetBreakpointWaits(): Future[ControlHttpResponse] =
    controlPlane.ask[ControlPlaneView](GetControlPlaneSnapshot.apply).map { v =>
      okJson(BreakpointWaitsResponse(v.controlPlaneId, neverAutoRelease = true, v.breakpointWaits))
    }

  private def handleGetTokenAudits(): Future[ControlHttpResponse] =
    controlPlane.ask[ControlPlaneView](GetControlPlaneSnapshot.apply).map { v =>
      okJson(TokenAuditsResponse(v.controlPlaneId, v.recentTokenAudits))
    }

  private def handleIssueToken(op: AuthenticatedOperator, req: ControlHttpRequest): Future[ControlHttpResponse] =
    decodeRequest[IssueTokenRequest](req.body) match {
      case Left(err) => Future.successful(rejectResponse(err))
      case Right(dto) =>
        val actor = buildActorContext(op, dto.reason)
        controlPlane
          .ask[Either[RejectCode, IssueToken]](IssueTokenCommand(dto.scope, Instant.ofEpochMilli(dto.expiresAtMillis), actor, _))
          .map {
            case Left(err) => rejectResponse(err)
            case Right(issued) =>
              val tok = issued.token
              okJson(
                IssuedTokenResponse(
                  tokenFingerprintSha256 = ControlPlaneActor.tokenFingerprintSha256(tok),
                  issuerId = tok.proof.issuerId,
                  keyId = tok.proof.keyId,
                  expiresAtMillis = tok.expiresAt.toEpochMilli,
                  generations = tok.generations
                )
              )
          }
    }

  private def handleInitiateRotation(op: AuthenticatedOperator, req: ControlHttpRequest): Future[ControlHttpResponse] =
    decodeRequest[InitiateRotationRequest](req.body) match {
      case Left(err) => Future.successful(rejectResponse(err))
      case Right(dto) =>
        val actor = buildActorContext(op, dto.reason)
        controlPlane
          .ask[Either[RejectCode, UpdateAuthoritativeGeneration]](
            InitiateRotationCommand(dto.scope, dto.expectedAreas, dto.jumpTo, actor, _)
          )
          .map {
            case Left(err) => rejectResponse(err)
            case Right(cmd) =>
              okJson(
                RotationInitiatedResponse(
                  scope = scopeLabel(cmd.scope),
                  newGeneration = cmd.newGeneration,
                  issuerId = cmd.proof.issuerId,
                  keyId = cmd.proof.keyId
                )
              )
          }
    }

  private def handleSupersedeRotation(op: AuthenticatedOperator, req: ControlHttpRequest): Future[ControlHttpResponse] =
    decodeRequest[SupersedeRotationRequest](req.body) match {
      case Left(err) => Future.successful(rejectResponse(err))
      case Right(dto) =>
        val actor = buildActorContext(op, dto.reason)
        controlPlane
          .ask[Either[RejectCode, UpdateAuthoritativeGeneration]](
            SupersedeRotationCommand(dto.scope, dto.expectedAreas, dto.jumpTo, actor, _)
          )
          .map {
            case Left(err)  => rejectResponse(err)
            case Right(cmd) => okJson(RotationSupersededResponse(scopeLabel(cmd.scope), cmd.newGeneration))
          }
    }

  private def handleUnlockWithExclusions(op: AuthenticatedOperator, req: ControlHttpRequest): Future[ControlHttpResponse] =
    decodeRequest[UnlockWithExclusionsRequest](req.body) match {
      case Left(err) => Future.successful(rejectResponse(err))
      case Right(dto) =>
        val actor = buildActorContext(op, dto.reason)
        controlPlane
          .ask[Either[RejectCode, BarrierExclusionCommitResult]](
            UnlockBarrierWithExclusionsCommand(dto.areasToExclude, dto.fence, actor, _)
          )
          .map {
            case Left(err) => rejectResponse(err)
            case Right(res) =>
              okJson(
                UnlockExclusionResponse(
                  targetGeneration = res.barrier.targetGeneration,
                  newlyExcludedAreas = res.newlyExcludedAreas.map(_.value).toVector.sorted
                )
              )
          }
    }

  private def handleUpsertBreakpointPolicy(op: AuthenticatedOperator, req: ControlHttpRequest): Future[ControlHttpResponse] =
    decodeRequest[UpsertBreakpointPolicyRequest](req.body) match {
      case Left(err) => Future.successful(rejectResponse(err))
      case Right(dto) =>
        val actor = buildActorContext(op, dto.reason)
        controlPlane
          .ask[Either[RejectCode, BreakpointPolicy]](
            UpsertBreakpointPolicyCommand(dto.ruleId, dto.scope, dto.attribution, actor, _)
          )
          .map {
            case Left(err) => rejectResponse(err)
            case Right(policy) =>
              okJson(UpsertPolicyResponse(policy.rules.size, policy.rules.keys.map(_.value).toVector.sorted))
          }
    }

  private def handleRemoveBreakpointPolicy(op: AuthenticatedOperator, ruleId: String, req: ControlHttpRequest): Future[ControlHttpResponse] = {
    val reasonFromBody =
      if (req.body.trim.isEmpty) None
      else decodeRequest[ReasonOnlyRequest](req.body).toOption.flatMap(_.reason)
    val reason = reasonFromBody.orElse(req.header("X-Audit-Reason"))
    if (ruleId.isEmpty) {
      Future.successful(rejectResponse(CoreRejectCodes.harmless(CoreRejectCodes.InvalidState)))
    } else {
      val actor = ControlActorContext(op.operatorId, op.role, reason.getOrElse(""))
      controlPlane
        .ask[Either[RejectCode, BreakpointPolicy]](RemoveBreakpointPolicyCommand(BreakpointRuleId(ruleId), actor, _))
        .map {
          case Left(err)     => rejectResponse(err)
          case Right(policy) => okJson(RemovePolicyResponse(policy.rules.size, ruleId))
        }
    }
  }

  private def handleLotBreakpointRelease(
      op: AuthenticatedOperator,
      lotIdRaw: String,
      stepToNext: Boolean,
      req: ControlHttpRequest
  ): Future[ControlHttpResponse] =
    decodeRequest[LotBreakpointReleaseRequest](req.body) match {
      case Left(err) => Future.successful(rejectResponse(err))
      case Right(dto) =>
        val parsed = for {
          _     <- requireOperateRole(op.role)
          actor <- requireAudit(ControlActorContext(op.operatorId, op.role, dto.reason.getOrElse("")))
          _     <- if (lotIdRaw.nonEmpty) Right(()) else Left(CoreRejectCodes.harmless(CoreRejectCodes.InvalidState))
        } yield (actor, dto.workOrderId, LotId(lotIdRaw), dto.holdId)
        parsed match {
          case Left(err) => Future.successful(rejectResponse(err))
          case Right((actor, woId, lotId, holdId)) =>
            lotGateway.releaseBreakpoint(woId, lotId, holdId, stepToNext, actor).map {
              case Left(err)  => rejectResponse(err)
              case Right(ack) => okJson(ack)
            }
        }
    }

  private def handleLotBreakpointDisposition(
      op: AuthenticatedOperator,
      lotIdRaw: String,
      req: ControlHttpRequest
  ): Future[ControlHttpResponse] =
    decodeRequest[LotBreakpointDispositionRequest](req.body) match {
      case Left(err) => Future.successful(rejectResponse(err))
      case Right(dto) =>
        val parsed = for {
          _     <- requireOperateRole(op.role)
          actor <- requireAudit(ControlActorContext(op.operatorId, op.role, dto.reason.getOrElse("")))
          _     <- if (lotIdRaw.nonEmpty) Right(()) else Left(CoreRejectCodes.harmless(CoreRejectCodes.InvalidState))
        } yield (actor, dto.workOrderId, LotId(lotIdRaw), dto.holdId, dto.disposition)
        parsed match {
          case Left(err) => Future.successful(rejectResponse(err))
          case Right((actor, woId, lotId, holdId, summary)) =>
            lotGateway.applyBreakpointDisposition(woId, lotId, holdId, summary, actor).map {
              case Left(err)  => rejectResponse(err)
              case Right(ack) => okJson(ack)
            }
        }
    }

  private def extractLotId(path: String, suffix: String): String =
    path.stripPrefix("/control/lots/").stripSuffix(suffix).trim

  private def requireOperateRole(role: ControlPlaneRole): Either[RejectCode, Unit] =
    if (role.canOperate) Right(()) else Left(CoreRejectCodes.harmless(CoreRejectCodes.ControlPermissionDenied))

  private def requireAudit(actor: ControlActorContext): Either[RejectCode, ControlActorContext] =
    if (actor.hasAudit) Right(actor) else Left(CoreRejectCodes.harmless(CoreRejectCodes.ControlAuditRequired))

  private def buildActorContext(op: AuthenticatedOperator, reasonOpt: Option[String]): ControlActorContext =
    ControlActorContext(op.operatorId, op.role, reasonOpt.getOrElse(""))

  private def rejectResponse(code: RejectCode): ControlHttpResponse = {
    val status = statusForReject(code.businessCode)
    errorResponse(status, code.businessCode, code.businessCode)
  }

  private val ForbiddenRejectCodes: Set[String] = Set(
    CoreRejectCodes.ControlPermissionDenied,
    CoreRejectCodes.ControlAdminRequired
  )

  private val BadRequestRejectCodes: Set[String] = Set(
    CoreRejectCodes.ControlAuditRequired,
    CoreRejectCodes.InvalidState,
    CoreRejectCodes.BreakpointGlobalScopeForbidden,
    CoreRejectCodes.BreakpointEmptyLotScope,
    CoreRejectCodes.BreakpointEmptyNodeScope
  )

  private def statusForReject(businessCode: String): Int =
    if (businessCode == ControlPlaneRejectCodes.UnauthorizedControlToken) 401
    else if (ForbiddenRejectCodes.contains(businessCode)) 403
    else if (BadRequestRejectCodes.contains(businessCode) || businessCode.startsWith("TOKEN_")) 400
    else if (businessCode == CoreRejectCodes.BreakpointHoldNotFound ||
      businessCode.startsWith(CoreRejectCodes.BreakpointRuleNotFound)) 404
    else 409

  private def okJson[A: Writes](payload: A): ControlHttpResponse =
    ControlHttpResponse(200, encodeResponse(payload))

  private def errorResponse(status: Int, code: String, message: String): ControlHttpResponse =
    ControlHttpResponse(status, encodeResponse(ErrorResponse(code, message)))
}

/** Running JDK 11 `HttpServer` handle for standalone `monarch-control-plane` (strictly non-blocking). */
final class ControlPlaneHttpServerHandle(
    val boundAddress: InetSocketAddress,
    private val server: HttpServer,
    private val shutdownExecutor: () => Unit
) {
  def stop(delaySeconds: Int = 0): Unit = {
    server.stop(delaySeconds)
    shutdownExecutor()
  }
}

object ControlPlaneHttpServer {

  /** Starts a non-blocking JDK 11 `HttpServer` serving `ControlPlaneHttpRoutes` on `/control`. */
  def start(
      config: ControlPlaneHttpConfig,
      routes: ControlPlaneHttpRoutes
  )(implicit ec: ExecutionContext): ControlPlaneHttpServerHandle = {
    val server = HttpServer.create(new InetSocketAddress(config.host, config.port), 0)
    val daemonFactory: ThreadFactory = (r: Runnable) => {
      val t = new Thread(r, "monarch-control-plane-http")
      t.setDaemon(true)
      t
    }
    val executor = new ThreadPoolExecutor(
      1,
      config.maxWorkers,
      60L,
      TimeUnit.SECONDS,
      new ArrayBlockingQueue[Runnable](config.maxQueueSize),
      daemonFactory,
      new ThreadPoolExecutor.AbortPolicy()
    )
    server.setExecutor(executor: Executor)
    server.createContext(
      "/control",
      (exchange: HttpExchange) => {
        val headers = exchange.getRequestHeaders.asScala.map { case (k, v) =>
          k -> v.asScala.headOption.getOrElse("")
        }.toMap
        readBoundedBody(exchange.getRequestBody, config.maxBodyBytes) match {
          case Left(_) =>
            writeExchange(exchange, ControlHttpResponse(413, """{"error":"PAYLOAD_TOO_LARGE"}"""))
          case Right(bodyBytes) =>
            val req = ControlHttpRequest(
              method = exchange.getRequestMethod,
              path = exchange.getRequestURI.getPath,
              headers = headers,
              body = new String(bodyBytes, UTF_8)
            )
            routes.handle(req).onComplete {
              case Success(resp) => writeExchange(exchange, resp)
              case Failure(_)    => writeExchange(exchange, ControlHttpResponse(500, """{"error":"INTERNAL_ERROR"}"""))
            }
        }
      }
    )
    server.start()
    new ControlPlaneHttpServerHandle(server.getAddress, server, () => executor.shutdown())
  }

  private def readBoundedBody(in: InputStream, maxBodyBytes: Int): Either[Unit, Array[Byte]] = {
    val bytes = in.readNBytes(maxBodyBytes + 1)
    if (bytes.length > maxBodyBytes) Left(()) else Right(bytes)
  }

  private def writeExchange(exchange: HttpExchange, resp: ControlHttpResponse): Unit = {
    val bytes = resp.body.getBytes(UTF_8)
    exchange.getResponseHeaders.set("Content-Type", resp.contentType)
    exchange.sendResponseHeaders(resp.status, bytes.length.toLong)
    val os = exchange.getResponseBody
    try os.write(bytes)
    finally os.close()
  }
}

/** Standalone / embedded assembly handle for `monarch-control-plane`.
  * Private signing key stays strictly inside `ControlPlaneActor`; ONLY `publicKeyVerifier` is exposed to consumers.
  */
final class ControlPlaneStandaloneHandle(
    val controlPlaneId: String,
    val controlPlane: ActorRef[ControlPlaneCommand],
    val publicKeyVerifier: TokenProofVerifier,
    val httpServer: ControlPlaneHttpServerHandle
) {
  def stop(): Unit = {
    httpServer.stop(0)
    controlPlane ! ControlPlaneCommand.StopControlPlane
  }
}

object ControlPlaneStandaloneRuntime {

  /** Validates protobuf serialization fail-closed, spawns `ControlPlaneActor` with private `signer` isolated in memory,
    * and starts the isolated `/control` HTTP server. Exposes ONLY `publicKeyVerifier` (REQ-5.1 / REQ-5.3 / P1).
    */
  def start(
      controlPlaneId: String,
      signer: TokenProofSigner,
      publicKeyVerifier: TokenProofVerifier,
      settings: ControlPlaneSettings,
      httpConfig: ControlPlaneHttpConfig,
      authenticator: ControlPlaneAuthenticator,
      callbacks: ControlPlaneCallbacks = ControlPlaneCallbacks(),
      lotGateway: LotControlGateway = LotControlGateway.Unavailable,
      clock: () => Instant = () => Instant.now()
  )(implicit system: ActorSystem[_]): Either[RejectCode, ControlPlaneStandaloneHandle] =
    ControlPlaneSerialization.validate(system).map { _ =>
      val actor = system.systemActorOf(
        ControlPlaneActor(controlPlaneId, signer, settings, callbacks, clock),
        s"monarch-control-plane-${controlPlaneId.replaceAll("[^a-zA-Z0-9_-]", "-")}"
      )
      val routes = new ControlPlaneHttpRoutes(controlPlaneId, actor, authenticator, httpConfig.askTimeout, lotGateway)
      val server = ControlPlaneHttpServer.start(httpConfig, routes)(system.executionContext)
      new ControlPlaneStandaloneHandle(controlPlaneId, actor, publicKeyVerifier, server)
    }
}

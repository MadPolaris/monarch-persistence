package net.imadz.monarch.persistence.controlplane

import akka.actor.typed.scaladsl.AskPattern._
import akka.actor.typed.{ActorRef, ActorSystem}
import akka.util.Timeout
import net.imadz.monarch.domain._
import net.imadz.monarch.persistence.controlplane.ControlPlaneCommand.IssueTokenCommand
import net.imadz.monarch.persistence.controlplane.ControlPlaneHttpJsonCodecs._
import net.imadz.monarch.persistence.equipment.VerificationResolution
import play.api.libs.json.Writes

import java.time.Instant
import scala.concurrent.duration.FiniteDuration
import scala.concurrent.{ExecutionContext, Future}

/** Sub-router handling `/control/areas/{areaId}/...` maintenance and single-equipment lifecycle control routes.
  * Enforces:
  *   - RBAC (`ControlOperator` / `ControlAdmin`; `MonitorReadOnly` rejected with 403 `CONTROL_PERMISSION_DENIED`)
  *   - Mandatory `operatorId + reason` audit (`CONTROL_AUDIT_REQUIRED`)
  *   - Zero raw token exposure: internally issues short-TTL `AreaOpsTokenScope` (for `Pause`/`GracefulStop`/`Abort`/
  *     `ResolveVerification`) or task-scoped `LotTokenScope` (for `Resume`, since `Resume.isAdvance == true`),
  *     returning ONLY `tokenFingerprintSha256`
  *   - Explicit fail-closed rejection of `/start` (`UI_EQUIPMENT_START_FORBIDDEN`)
  */
private[controlplane] final class ControlPlaneEquipmentRoutes(
    controlPlane: ActorRef[ControlPlaneCommand],
    equipmentGateway: EquipmentControlGateway,
    askTimeout: FiniteDuration,
    opsTokenTtl: Option[FiniteDuration],
    clock: () => Instant,
    respondReject: RejectCode => ControlHttpResponse,
    respondOk: (ControlHttpResponse => ControlHttpResponse) = identity
)(implicit system: ActorSystem[_]) {

  private implicit val timeout: Timeout = Timeout(askTimeout)
  private implicit val ec: ExecutionContext = system.executionContext

  private val HttpOk: Int = 200
  private val AreasPrefix: String = "/control/areas/"
  private val DrainSuffix: String = "/drain"
  private val ResumeSuffix: String = "/resume"
  private val EquipmentSegment: String = "/equipment/"
  private val StartActionSegment: String = "start"
  private val PauseActionSegment: String = "pause"
  private val ResumeActionSegment: String = "resume"
  private val GracefulStopSegment: String = "graceful-stop"
  private val AbortActionSegment: String = "abort"
  private val ResolveVerifSegment: String = "resolve-verification"
  private val ConfirmedNotStartedName: String = "ConfirmedNotStarted"
  private val ConfirmedStoppedName: String = "ConfirmedStoppedAwaitingUnload"
  private val AreaOpsPurposePrefix: String = "control-plane:"

  def route(
      method: String,
      path: String,
      req: ControlHttpRequest,
      authFn: (AuthenticatedOperator => Future[ControlHttpResponse]) => Future[ControlHttpResponse]
  ): Option[Future[ControlHttpResponse]] =
    if (method != "POST" || !path.startsWith(AreasPrefix)) {
      None
    } else {
      val tail = path.stripPrefix(AreasPrefix)
      if (tail.contains(EquipmentSegment)) {
        routeEquipment(tail, req, authFn)
      } else if (tail.endsWith(DrainSuffix)) {
        val areaRaw = tail.stripSuffix(DrainSuffix).trim
        if (isValidSegment(areaRaw)) Some(authFn(op => handleAreaMaintenance(op, areaRaw, drain = true, req)))
        else None
      } else if (tail.endsWith(ResumeSuffix)) {
        val areaRaw = tail.stripSuffix(ResumeSuffix).trim
        if (isValidSegment(areaRaw)) Some(authFn(op => handleAreaMaintenance(op, areaRaw, drain = false, req)))
        else None
      } else {
        None
      }
    }

  private def isValidSegment(raw: String): Boolean =
    raw.nonEmpty && !raw.contains('/')

  private def routeEquipment(
      tail: String,
      req: ControlHttpRequest,
      authFn: (AuthenticatedOperator => Future[ControlHttpResponse]) => Future[ControlHttpResponse]
  ): Option[Future[ControlHttpResponse]] = {
    val segIdx = tail.indexOf(EquipmentSegment)
    val areaRaw = tail.substring(0, segIdx).trim
    val rest = tail.substring(segIdx + EquipmentSegment.length)
    val slashIdx = rest.indexOf('/')
    if (!isValidSegment(areaRaw) || slashIdx <= 0) {
      None
    } else {
      val eqRaw = rest.substring(0, slashIdx).trim
      val actionSeg = rest.substring(slashIdx + 1).trim
      if (!isValidSegment(eqRaw)) None
      else
        parseActionSegment(actionSeg).map { parsed =>
          authFn(op => dispatchParsedEquipmentAction(op, AreaId(areaRaw), EquipmentId(eqRaw), parsed, req))
        }
    }
  }

  private def parseActionSegment(seg: String): Option[Either[RejectCode, EquipmentControlAction]] = seg match {
    case StartActionSegment => Some(Left(CoreRejectCodes.harmless(EquipmentControlRejectCodes.EquipmentStartForbidden)))
    case PauseActionSegment => Some(Right(EquipmentControlAction.Pause))
    case ResumeActionSegment => Some(Right(EquipmentControlAction.Resume))
    case GracefulStopSegment => Some(Right(EquipmentControlAction.GracefulStop))
    case AbortActionSegment => Some(Right(EquipmentControlAction.Abort))
    case ResolveVerifSegment => Some(Right(EquipmentControlAction.ResolveVerification))
    case _ => None
  }

  private def handleAreaMaintenance(
      op: AuthenticatedOperator,
      areaRaw: String,
      drain: Boolean,
      req: ControlHttpRequest
  ): Future[ControlHttpResponse] =
    decodeRequest[ReasonOnlyRequest](req.body) match {
      case Left(err) => Future.successful(respondReject(err))
      case Right(dto) =>
        val validated = for {
          _ <- requireOperateRole(op.role)
          actor <- requireAudit(ControlActorContext(op.operatorId, op.role, dto.reason.getOrElse("")))
        } yield (actor, AreaId(areaRaw))
        validated match {
          case Left(err) => Future.successful(respondReject(err))
          case Right((actor, areaId)) =>
            val fut =
              if (drain) equipmentGateway.drainArea(areaId, actor)
              else equipmentGateway.resumeArea(areaId, actor)
            fut.map {
              case Left(err) => respondReject(err)
              case Right(ack) => okResponse(ack)
            }
        }
    }

  private def dispatchParsedEquipmentAction(
      op: AuthenticatedOperator,
      areaId: AreaId,
      equipmentId: EquipmentId,
      parsedAction: Either[RejectCode, EquipmentControlAction],
      req: ControlHttpRequest
  ): Future[ControlHttpResponse] =
    requireOperateRole(op.role) match {
      case Left(err) => Future.successful(respondReject(err))
      case Right(()) =>
        parsedAction match {
          case Left(forbidden) => Future.successful(respondReject(forbidden))
          case Right(action) => handleEquipmentControl(op, areaId, equipmentId, action, req)
        }
    }

  private def handleEquipmentControl(
      op: AuthenticatedOperator,
      areaId: AreaId,
      equipmentId: EquipmentId,
      action: EquipmentControlAction,
      req: ControlHttpRequest
  ): Future[ControlHttpResponse] =
    decodeRequest[EquipmentActionRequest](req.body) match {
      case Left(err) => Future.successful(respondReject(err))
      case Right(dto) =>
        val validated = for {
          actor <- requireAudit(ControlActorContext(op.operatorId, op.role, dto.reason.getOrElse("")))
          ttl <- requireConfiguredOpsTtl()
          resOpt <- parseVerificationResolution(action, dto.resolution)
        } yield (actor, ttl, resOpt)
        validated match {
          case Left(err) => Future.successful(respondReject(err))
          case Right((actor, ttl, resOpt)) =>
            issueScopeAndExecute(areaId, equipmentId, action, ttl, resOpt, actor)
        }
    }

  private def issueScopeAndExecute(
      areaId: AreaId,
      equipmentId: EquipmentId,
      action: EquipmentControlAction,
      ttl: FiniteDuration,
      resOpt: Option[VerificationResolution],
      actor: ControlActorContext
  ): Future[ControlHttpResponse] =
    resolveScope(areaId, equipmentId, action, ttl).flatMap {
      case Left(err) => Future.successful(respondReject(err))
      case Right(scope) =>
        val expiresAt = clock().plusMillis(ttl.toMillis)
        controlPlane
          .ask[Either[RejectCode, IssueToken]](IssueTokenCommand(scope, expiresAt, actor, _))
          .flatMap {
            case Left(err) => Future.successful(respondReject(err))
            case Right(issued) =>
              equipmentGateway
                .executeEquipmentAction(areaId, equipmentId, action, issued.token, resOpt, actor)
                .map {
                  case Left(err) => respondReject(err)
                  case Right(ack) => okResponse(ack)
                }
          }
    }

  private def resolveScope(
      areaId: AreaId,
      equipmentId: EquipmentId,
      action: EquipmentControlAction,
      ttl: FiniteDuration
  ): Future[Either[RejectCode, TokenScope]] =
    if (action.usesLotScope) {
      equipmentGateway.resolveActiveTaskScope(areaId, equipmentId).map {
        case Left(err) => Left(err)
        case Right((woId, lotId)) => Right(LotTokenScope(woId, lotId, Some(areaId)))
      }
    } else {
      equipmentGateway.verifyTargetExists(areaId, equipmentId).map {
        case Left(err) => Left(err)
        case Right(()) =>
          val purpose = s"$AreaOpsPurposePrefix${action.name}"
          AreaOpsTokenScope.create(areaId, purpose, Set(action.lifecycleKind), ttl)
      }
    }

  private def parseVerificationResolution(
      action: EquipmentControlAction,
      rawOpt: Option[String]
  ): Either[RejectCode, Option[VerificationResolution]] =
    if (action != EquipmentControlAction.ResolveVerification) {
      Right(None)
    } else {
      rawOpt.map(_.trim) match {
        case Some(ConfirmedNotStartedName) => Right(Some(VerificationResolution.ConfirmedNotStarted))
        case Some(ConfirmedStoppedName) => Right(Some(VerificationResolution.ConfirmedStoppedAwaitingUnload))
        case _ => Left(CoreRejectCodes.harmless(EquipmentControlRejectCodes.InvalidVerificationResolution))
      }
    }

  private def requireConfiguredOpsTtl(): Either[RejectCode, FiniteDuration] =
    opsTokenTtl
      .filter(d => d.toMillis > 0L && d <= AreaOpsTokenScope.HardMaxTtl)
      .toRight(
        CoreRejectCodes.harmless(EquipmentControlRejectCodes.OpsTokenTtlNotConfigured)
      )

  private def requireOperateRole(role: ControlPlaneRole): Either[RejectCode, Unit] =
    if (role.canOperate) Right(()) else Left(CoreRejectCodes.harmless(CoreRejectCodes.ControlPermissionDenied))

  private def requireAudit(actor: ControlActorContext): Either[RejectCode, ControlActorContext] =
    if (actor.hasAudit) Right(actor) else Left(CoreRejectCodes.harmless(CoreRejectCodes.ControlAuditRequired))

  private def okResponse[A: Writes](payload: A): ControlHttpResponse =
    respondOk(ControlHttpResponse(HttpOk, encodeResponse(payload)))
}

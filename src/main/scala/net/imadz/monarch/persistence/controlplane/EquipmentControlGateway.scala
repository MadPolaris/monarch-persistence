package net.imadz.monarch.persistence.controlplane

import akka.actor.typed.scaladsl.AskPattern._
import akka.actor.typed.{ActorRef, ActorSystem}
import akka.util.Timeout
import net.imadz.monarch.domain._
import net.imadz.monarch.persistence.equipment._

import scala.concurrent.duration.FiniteDuration
import scala.concurrent.{ExecutionContext, Future}

/** Explicit reject codes for control-plane area maintenance and equipment lifecycle gateway routing. */
object EquipmentControlRejectCodes {
  val AreaNotFound: String = "AREA_NOT_FOUND"
  val EquipmentStartForbidden: String = "UI_EQUIPMENT_START_FORBIDDEN"
  val InvalidVerificationResolution: String = "HOST_INVALID_VERIFICATION_RESOLUTION"
  val OpsTokenTtlNotConfigured: String = "CONTROL_OPS_TOKEN_TTL_NOT_CONFIGURED"
}

/** Sealed set of single-equipment control actions permitted via `monarch-control-plane` HTTP gateway. `Start` is
  * intentionally unrepresentable (advance command owned strictly by workflow orchestration).
  */
sealed trait EquipmentControlAction {
  def name: String
  def lifecycleKind: LifecycleCommandKind
  def usesLotScope: Boolean
}

object EquipmentControlAction {
  case object Pause extends EquipmentControlAction {
    val name: String = "Pause"
    val lifecycleKind: LifecycleCommandKind = LifecycleCommandKind.Pause
    val usesLotScope: Boolean = false
  }
  case object Resume extends EquipmentControlAction {
    val name: String = "Resume"
    val lifecycleKind: LifecycleCommandKind = LifecycleCommandKind.Resume
    val usesLotScope: Boolean = true
  }
  case object GracefulStop extends EquipmentControlAction {
    val name: String = "GracefulStop"
    val lifecycleKind: LifecycleCommandKind = LifecycleCommandKind.GracefulStop
    val usesLotScope: Boolean = false
  }
  case object Abort extends EquipmentControlAction {
    val name: String = "Abort"
    val lifecycleKind: LifecycleCommandKind = LifecycleCommandKind.Abort
    val usesLotScope: Boolean = false
  }
  case object ResolveVerification extends EquipmentControlAction {
    val name: String = "ResolveVerification"
    val lifecycleKind: LifecycleCommandKind = LifecycleCommandKind.Abort
    val usesLotScope: Boolean = false
  }
}

/** Acknowledgement returned for audited area planned maintenance drain/resume operations. */
final case class AreaMaintenanceActionAck(
    areaId: AreaId,
    action: String,
    maintenanceMode: String,
    safeForPatch: Boolean,
    usedItems: Long,
    operatorId: String,
    reason: String
)

/** Acknowledgement returned for audited single-equipment lifecycle operations. Carries ONLY `tokenFingerprintSha256`
  * (ZERO raw token bytes or signing material).
  */
final case class EquipmentLifecycleActionAck(
    areaId: AreaId,
    equipmentId: EquipmentId,
    action: String,
    executionState: String,
    tokenFingerprintSha256: String,
    operatorId: String,
    reason: String
)

/** Async outbound gateway from `monarch-control-plane` to `EquipmentManager` and `EquipmentHost`. */
trait EquipmentControlGateway {
  def drainArea(areaId: AreaId, actor: ControlActorContext): Future[Either[RejectCode, AreaMaintenanceActionAck]]

  def resumeArea(areaId: AreaId, actor: ControlActorContext): Future[Either[RejectCode, AreaMaintenanceActionAck]]

  def verifyTargetExists(
      areaId: AreaId,
      equipmentId: EquipmentId
  ): Future[Either[RejectCode, Unit]]

  def resolveActiveTaskScope(
      areaId: AreaId,
      equipmentId: EquipmentId
  ): Future[Either[RejectCode, (WorkOrderId, LotId)]]

  def executeEquipmentAction(
      areaId: AreaId,
      equipmentId: EquipmentId,
      action: EquipmentControlAction,
      token: FencingToken,
      resolution: Option[VerificationResolution],
      actor: ControlActorContext
  ): Future[Either[RejectCode, EquipmentLifecycleActionAck]]
}

object EquipmentControlGateway {
  private val DrainActionName: String = "DrainArea"
  private val ResumeActionName: String = "ResumeArea"

  val Unavailable: EquipmentControlGateway = new EquipmentControlGateway {
    private val unavailableErr: Either[RejectCode, Nothing] =
      Left(CoreRejectCodes.harmless(CoreRejectCodes.InvalidState))

    override def drainArea(
        areaId: AreaId,
        actor: ControlActorContext
    ): Future[Either[RejectCode, AreaMaintenanceActionAck]] =
      Future.successful(unavailableErr)

    override def resumeArea(
        areaId: AreaId,
        actor: ControlActorContext
    ): Future[Either[RejectCode, AreaMaintenanceActionAck]] =
      Future.successful(unavailableErr)

    override def verifyTargetExists(
        areaId: AreaId,
        equipmentId: EquipmentId
    ): Future[Either[RejectCode, Unit]] =
      Future.successful(unavailableErr)

    override def resolveActiveTaskScope(
        areaId: AreaId,
        equipmentId: EquipmentId
    ): Future[Either[RejectCode, (WorkOrderId, LotId)]] =
      Future.successful(unavailableErr)

    override def executeEquipmentAction(
        areaId: AreaId,
        equipmentId: EquipmentId,
        action: EquipmentControlAction,
        token: FencingToken,
        resolution: Option[VerificationResolution],
        actor: ControlActorContext
    ): Future[Either[RejectCode, EquipmentLifecycleActionAck]] =
      Future.successful(unavailableErr)
  }

  /** Production actor-backed gateway wiring `ControlPlaneHttpRoutes` directly to live `EquipmentManager` (Stage-1
    * pre-check + maintenance drain/resume) and `EquipmentHost` (Stage-2 final verification + execution).
    */
  def actorBacked[In <: BatchInputShape[_], RawFeedback](
      areaManagers: Map[AreaId, ActorRef[EquipmentManagerCommand[In, RawFeedback]]],
      hosts: Map[(AreaId, EquipmentId), ActorRef[EquipmentHostCommand[In, RawFeedback]]],
      askTimeout: FiniteDuration
  )(implicit system: ActorSystem[_]): EquipmentControlGateway =
    new ActorBackedEquipmentControlGateway(areaManagers, hosts, askTimeout)

  private final class ActorBackedEquipmentControlGateway[In <: BatchInputShape[_], RawFeedback](
      areaManagers: Map[AreaId, ActorRef[EquipmentManagerCommand[In, RawFeedback]]],
      hosts: Map[(AreaId, EquipmentId), ActorRef[EquipmentHostCommand[In, RawFeedback]]],
      askTimeout: FiniteDuration
  )(implicit system: ActorSystem[_])
      extends EquipmentControlGateway {

    private implicit val timeout: Timeout = Timeout(askTimeout)
    private implicit val ec: ExecutionContext = system.executionContext

    override def drainArea(
        areaId: AreaId,
        actor: ControlActorContext
    ): Future[Either[RejectCode, AreaMaintenanceActionAck]] =
      lookupManager(areaId) match {
        case Left(err) => Future.successful(Left(err))
        case Right(mgr) =>
          mgr
            .ask[Either[RejectCode, EquipmentManagerView]](replyTo =>
              EquipmentManagerCommand.DrainAreaCommand(actor.operatorId, actor.role, actor.reason, replyTo)
            )
            .map {
              case Left(err) => Left(err)
              case Right(v) => Right(toAreaAck(areaId, DrainActionName, v, actor))
            }
      }

    override def resumeArea(
        areaId: AreaId,
        actor: ControlActorContext
    ): Future[Either[RejectCode, AreaMaintenanceActionAck]] =
      lookupManager(areaId) match {
        case Left(err) => Future.successful(Left(err))
        case Right(mgr) =>
          mgr
            .ask[Either[RejectCode, EquipmentManagerView]](replyTo =>
              EquipmentManagerCommand.ResumeAreaCommand(actor.operatorId, actor.role, actor.reason, replyTo)
            )
            .map {
              case Left(err) => Left(err)
              case Right(v) => Right(toAreaAck(areaId, ResumeActionName, v, actor))
            }
      }

    override def verifyTargetExists(
        areaId: AreaId,
        equipmentId: EquipmentId
    ): Future[Either[RejectCode, Unit]] =
      Future.successful(for {
        _ <- lookupManager(areaId)
        _ <- lookupHost(areaId, equipmentId)
      } yield ())

    override def resolveActiveTaskScope(
        areaId: AreaId,
        equipmentId: EquipmentId
    ): Future[Either[RejectCode, (WorkOrderId, LotId)]] = {
      val hostEither = for {
        _ <- lookupManager(areaId)
        hostRef <- lookupHost(areaId, equipmentId)
      } yield hostRef
      hostEither match {
        case Left(err) => Future.successful(Left(err))
        case Right(hostRef) =>
          hostRef.ask[EquipmentHostView](replyTo => EquipmentHostCommand.GetHostSnapshot(replyTo)).map { view =>
            (view.activeWorkOrderId, view.activeLotId) match {
              case (Some(woId), Some(lotId)) => Right((woId, lotId))
              case _ => Left(CoreRejectCodes.harmless(CoreRejectCodes.InvalidState))
            }
          }
      }
    }

    override def executeEquipmentAction(
        areaId: AreaId,
        equipmentId: EquipmentId,
        action: EquipmentControlAction,
        token: FencingToken,
        resolution: Option[VerificationResolution],
        actor: ControlActorContext
    ): Future[Either[RejectCode, EquipmentLifecycleActionAck]] =
      for {
        refs <- Future.successful(for {
          mgr <- lookupManager(areaId)
          host <- lookupHost(areaId, equipmentId)
        } yield (mgr, host))
        res <- refs match {
          case Left(err) => Future.successful(Left(err))
          case Right((mgr, host)) =>
            preCheckAndDispatch(areaId, equipmentId, mgr, host, action, token, resolution, actor)
        }
      } yield res

    private def preCheckAndDispatch(
        areaId: AreaId,
        equipmentId: EquipmentId,
        mgr: ActorRef[EquipmentManagerCommand[In, RawFeedback]],
        host: ActorRef[EquipmentHostCommand[In, RawFeedback]],
        action: EquipmentControlAction,
        token: FencingToken,
        resolution: Option[VerificationResolution],
        actor: ControlActorContext
    ): Future[Either[RejectCode, EquipmentLifecycleActionAck]] =
      mgr
        .ask[Either[RejectCode, Unit]](replyTo =>
          EquipmentManagerCommand.PreCheckAndForwardCommand(equipmentId, token, action.lifecycleKind, None, replyTo)
        )
        .flatMap {
          case Left(err) => Future.successful(Left(err))
          case Right(()) => dispatchToHost(areaId, equipmentId, host, action, token, resolution, actor)
        }

    private def dispatchToHost(
        areaId: AreaId,
        equipmentId: EquipmentId,
        host: ActorRef[EquipmentHostCommand[In, RawFeedback]],
        action: EquipmentControlAction,
        token: FencingToken,
        resolution: Option[VerificationResolution],
        actor: ControlActorContext
    ): Future[Either[RejectCode, EquipmentLifecycleActionAck]] =
      buildHostCommand(action, token, resolution, actor) match {
        case Left(err) => Future.successful(Left(err))
        case Right(cmdBuilder) =>
          host.ask[HostCommandReply](cmdBuilder).map {
            case HostCommandReply.Rejected(code, _) => Left(code)
            case HostCommandReply.TransitionCompleted(st) =>
              Right(toEquipAck(areaId, equipmentId, action, st, token, actor))
            case HostCommandReply.AlreadyApplied(st) =>
              Right(toEquipAck(areaId, equipmentId, action, st, token, actor))
          }
      }

    private def buildHostCommand(
        action: EquipmentControlAction,
        token: FencingToken,
        resolution: Option[VerificationResolution],
        actor: ControlActorContext
    ): Either[RejectCode, ActorRef[HostCommandReply] => EquipmentHostCommand[In, RawFeedback]] = action match {
      case EquipmentControlAction.Pause =>
        Right(replyTo => EquipmentHostCommand.PauseCommand(token, replyTo))
      case EquipmentControlAction.Resume =>
        Right(replyTo => EquipmentHostCommand.ResumeCommand(token, replyTo))
      case EquipmentControlAction.GracefulStop =>
        Right(replyTo => EquipmentHostCommand.GracefulStopCommand(token, replyTo))
      case EquipmentControlAction.Abort =>
        Right(replyTo => EquipmentHostCommand.AbortCommand(token, replyTo))
      case EquipmentControlAction.ResolveVerification =>
        resolution match {
          case Some(r) =>
            Right(replyTo =>
              EquipmentHostCommand.ResolveVerificationCommand(
                r,
                token,
                actor.operatorId.trim,
                actor.reason.trim,
                replyTo
              )
            )
          case None =>
            Left(CoreRejectCodes.harmless(EquipmentControlRejectCodes.InvalidVerificationResolution))
        }
    }

    private def lookupManager(areaId: AreaId): Either[RejectCode, ActorRef[EquipmentManagerCommand[In, RawFeedback]]] =
      areaManagers.get(areaId).toRight(CoreRejectCodes.harmless(EquipmentControlRejectCodes.AreaNotFound))

    private def lookupHost(
        areaId: AreaId,
        equipmentId: EquipmentId
    ): Either[RejectCode, ActorRef[EquipmentHostCommand[In, RawFeedback]]] =
      hosts
        .get((areaId, equipmentId))
        .toRight(CoreRejectCodes.harmless(EquipmentManagerRejectCodes.UnknownEquipmentHost))

    private def toAreaAck(
        areaId: AreaId,
        action: String,
        view: EquipmentManagerView,
        actor: ControlActorContext
    ): AreaMaintenanceActionAck =
      AreaMaintenanceActionAck(
        areaId = areaId,
        action = action,
        maintenanceMode = view.maintenanceMode.name,
        safeForPatch = view.safeForPatch,
        usedItems = view.usedItems,
        operatorId = actor.operatorId.trim,
        reason = actor.reason.trim
      )

    private def toEquipAck(
        areaId: AreaId,
        equipmentId: EquipmentId,
        action: EquipmentControlAction,
        state: EquipmentState,
        token: FencingToken,
        actor: ControlActorContext
    ): EquipmentLifecycleActionAck =
      EquipmentLifecycleActionAck(
        areaId = areaId,
        equipmentId = equipmentId,
        action = action.name,
        executionState = state.toString,
        tokenFingerprintSha256 = ControlPlaneActor.tokenFingerprintSha256(token),
        operatorId = actor.operatorId.trim,
        reason = actor.reason.trim
      )
  }
}

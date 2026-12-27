package net.imadz.monarch.persistence.readside

import net.imadz.monarch.domain._

/** Lifecycle operations for `ReadSideApi.ManageLifecycle`. */
sealed trait ApiLifecycleOp

object ApiLifecycleOp {
  final case class Start(
      reqMaxWorkers: Long,
      reqMaxBodyBytes: Long,
      reqMaxSseClients: Long,
      reqMaxPageLimit: Long
  ) extends ApiLifecycleOp
  case object Stop extends ApiLifecycleOp
  case object SyncHealthy extends ApiLifecycleOp
  case object SyncLagging extends ApiLifecycleOp
  case object SyncHalted extends ApiLifecycleOp
}

/** Route classification matching `readside_api_query_endpoint.ears`. */
sealed trait ApiRouteKind {
  def name: String
}

object ApiRouteKind {
  case object Health extends ApiRouteKind { val name: String = "Health" }
  case object Snapshot extends ApiRouteKind { val name: String = "Snapshot" }
  case object WorkOrderById extends ApiRouteKind { val name: String = "WorkOrderById" }
  case object LotById extends ApiRouteKind { val name: String = "LotById" }
  case object LotBranches extends ApiRouteKind { val name: String = "LotBranches" }
  case object AreaById extends ApiRouteKind { val name: String = "AreaById" }
  case object ControlPlane extends ApiRouteKind { val name: String = "ControlPlane" }
  case object Timeline extends ApiRouteKind { val name: String = "Timeline" }
  case object Violations extends ApiRouteKind { val name: String = "Violations" }
  case object Unknown extends ApiRouteKind { val name: String = "Unknown" }

  def parse(raw: String): Option[ApiRouteKind] = raw match {
    case "Health" => Some(Health)
    case "Snapshot" => Some(Snapshot)
    case "WorkOrderById" => Some(WorkOrderById)
    case "LotById" => Some(LotById)
    case "LotBranches" => Some(LotBranches)
    case "AreaById" => Some(AreaById)
    case "ControlPlane" => Some(ControlPlane)
    case "Timeline" => Some(Timeline)
    case "Violations" => Some(Violations)
    case "Unknown" => Some(Unknown)
    case _ => None
  }
}

/** SSE operation vocabulary for `ReadSideApi.HandleSseStream`. */
sealed trait ApiSseOp

object ApiSseOp {
  case object Connect extends ApiSseOp
  case object DeliverPatch extends ApiSseOp
  case object Disconnect extends ApiSseOp

  def parse(raw: String): Option[ApiSseOp] = raw match {
    case "Connect" => Some(Connect)
    case "DeliverPatch" => Some(DeliverPatch)
    case "Disconnect" => Some(Disconnect)
    case _ => None
  }
}

final case class ApiQueryEvaluationRequest(
    httpMethod: String,
    requestBodyBytes: Long,
    tokenValid: Boolean,
    tokenRole: ReadSideTokenRole,
    routeKind: ApiRouteKind,
    timelineFilterPresent: Boolean,
    identityMatches: Boolean,
    targetEntryExists: Boolean,
    pageLimit: Long
)

final case class ApiSseEvaluationRequest(
    httpMethod: String,
    requestBodyBytes: Long,
    tokenValid: Boolean,
    tokenRole: ReadSideTokenRole,
    sseOp: ApiSseOp,
    lastSeenSeq: Long,
    clientQueueFull: Boolean
)

final case class ApiFdcEvaluationRequest(
    httpMethod: String,
    requestBodyBytes: Long,
    tokenValid: Boolean,
    tokenRole: ReadSideTokenRole,
    equipmentIdMatches: Boolean,
    targetEntryExists: Boolean,
    fdcHighFreqRequested: Boolean
)

/** Pure, deterministic statechart evaluator shared by `ReadSideServer`, `ReadSideHttpRoutes`, and `ReadSideSseHub`. */
object ReadSideApiStateMachine {

  def manageLifecycle(state: ReadSideApiState, op: ApiLifecycleOp): ReadSideApiOutcome =
    state match {
      case stopped: ReadSideApiState.Stopped => manageWhenStopped(stopped, op)
      case running: ReadSideApiState.Running => manageWhenRunning(running, op)
    }

  def evaluateReadQuery(state: ReadSideApiState, req: ApiQueryEvaluationRequest): ReadSideApiOutcome =
    state match {
      case _: ReadSideApiState.Stopped =>
        reject(ReadSideApiRejectCodes.ApiServerStopped)
      case running: ReadSideApiState.Running =>
        validateHttpAndAuth(
          running.bounds.maxBodyBytes,
          req.httpMethod,
          req.requestBodyBytes,
          req.tokenValid,
          req.tokenRole
        ).fold(ReadSideApiOutcome.Rejected.apply, _ => evaluateQueryRoute(running, req))
    }

  def evaluateSseStream(state: ReadSideApiState, req: ApiSseEvaluationRequest): ReadSideApiOutcome =
    state match {
      case _: ReadSideApiState.Stopped =>
        reject(ReadSideApiRejectCodes.ApiServerStopped)
      case running: ReadSideApiState.Running =>
        validateHttpAndAuth(
          running.bounds.maxBodyBytes,
          req.httpMethod,
          req.requestBodyBytes,
          req.tokenValid,
          req.tokenRole
        ).fold(ReadSideApiOutcome.Rejected.apply, _ => evaluateSseOp(running, req))
    }

  def evaluateEquipmentProgress(state: ReadSideApiState, req: ApiFdcEvaluationRequest): ReadSideApiOutcome =
    state match {
      case _: ReadSideApiState.Stopped =>
        reject(ReadSideApiRejectCodes.ApiServerStopped)
      case running: ReadSideApiState.Running =>
        validateHttpAndAuth(
          running.bounds.maxBodyBytes,
          req.httpMethod,
          req.requestBodyBytes,
          req.tokenValid,
          req.tokenRole
        ).fold(ReadSideApiOutcome.Rejected.apply, _ => evaluateFdcChecks(running, req))
    }

  private def manageWhenStopped(stopped: ReadSideApiState.Stopped, op: ApiLifecycleOp): ReadSideApiOutcome =
    op match {
      case ApiLifecycleOp.Start(w, b, s, p) => startFromStopped(stopped, w, b, s, p)
      case ApiLifecycleOp.Stop => ReadSideApiOutcome.SucceededEmpty(stopped)
      case ApiLifecycleOp.SyncHealthy | ApiLifecycleOp.SyncLagging | ApiLifecycleOp.SyncHalted =>
        reject(ReadSideApiRejectCodes.ApiServerStopped)
    }

  private def startFromStopped(
      stopped: ReadSideApiState.Stopped,
      w: Long,
      b: Long,
      s: Long,
      p: Long
  ): ReadSideApiOutcome =
    if (w <= 0L) reject(ReadSideApiRejectCodes.ApiInvalidMaxWorkers)
    else if (b <= 0L) reject(ReadSideApiRejectCodes.ApiInvalidMaxBodyBytes)
    else if (s <= 0L) reject(ReadSideApiRejectCodes.ApiInvalidMaxSseClients)
    else if (p <= 0L) reject(ReadSideApiRejectCodes.ApiInvalidMaxPageLimit)
    else {
      val next = ReadSideApiState.Running(
        projectionHealth = stopped.projectionHealth,
        bounds = ReadSideApiBounds(w, b, s, p),
        seqWindow = stopped.seqWindow,
        sseSession = SseSessionRegion.Disconnected(0L)
      )
      ReadSideApiOutcome.Transitioned(ReadSideApiConstants.TargetServerState, ReadSideApiConstants.ServerRunning, next)
    }

  private def manageWhenRunning(running: ReadSideApiState.Running, op: ApiLifecycleOp): ReadSideApiOutcome =
    op match {
      case ApiLifecycleOp.Start(_, _, _, _) =>
        ReadSideApiOutcome.SucceededEmpty(running)
      case ApiLifecycleOp.Stop =>
        val next = ReadSideApiState.Stopped(running.projectionHealth, running.bounds, running.seqWindow)
        ReadSideApiOutcome.Transitioned(
          ReadSideApiConstants.TargetServerState,
          ReadSideApiConstants.ServerStopped,
          next
        )
      case ApiLifecycleOp.SyncHealthy =>
        transitionHealth(running, ProjectionHealthState.Healthy)
      case ApiLifecycleOp.SyncLagging =>
        transitionHealth(running, ProjectionHealthState.Lagging)
      case ApiLifecycleOp.SyncHalted =>
        transitionHealth(running, ProjectionHealthState.Halted)
    }

  private def transitionHealth(
      running: ReadSideApiState.Running,
      target: ProjectionHealthState
  ): ReadSideApiOutcome =
    ReadSideApiOutcome.Transitioned(
      ReadSideApiConstants.TargetProjectionState,
      target.name,
      running.copy(projectionHealth = target)
    )

  private def validateHttpAndAuth(
      maxBodyBytes: Long,
      httpMethod: String,
      requestBodyBytes: Long,
      tokenValid: Boolean,
      tokenRole: ReadSideTokenRole
  ): Either[RejectCode, Unit] =
    if (httpMethod != ReadSideApiConstants.MethodGet) Left(harmless(ReadSideApiRejectCodes.HttpMethodNotAllowed405))
    else if (requestBodyBytes < 0L) Left(harmless(ReadSideApiRejectCodes.HttpBadRequest400))
    else if (requestBodyBytes > maxBodyBytes) Left(harmless(ReadSideApiRejectCodes.HttpPayloadTooLarge413))
    else if (!tokenValid) Left(harmless(ReadSideApiRejectCodes.HttpUnauthorized401))
    else if (tokenRole != ReadSideTokenRole.MonitorReadOnly)
      Left(harmless(ReadSideApiRejectCodes.HttpForbiddenTokenIsolation403))
    else Right(())

  private def evaluateQueryRoute(
      running: ReadSideApiState.Running,
      req: ApiQueryEvaluationRequest
  ): ReadSideApiOutcome =
    req.routeKind match {
      case ApiRouteKind.Unknown =>
        reject(ReadSideApiRejectCodes.HttpNotFound404)
      case ApiRouteKind.Health | ApiRouteKind.ControlPlane =>
        ReadSideApiOutcome.SucceededEmpty(running)
      case ApiRouteKind.Snapshot | ApiRouteKind.Violations =>
        evaluatePagination(running, req.pageLimit)
      case ApiRouteKind.Timeline =>
        if (!req.timelineFilterPresent) reject(ReadSideApiRejectCodes.TimelineFilterRequired400)
        else evaluatePagination(running, req.pageLimit)
      case ApiRouteKind.LotById =>
        evaluateEntityPresence(req.identityMatches, req.targetEntryExists)
          .fold(ReadSideApiOutcome.Rejected.apply, _ => ReadSideApiOutcome.SucceededEmpty(running))
      case ApiRouteKind.WorkOrderById | ApiRouteKind.AreaById | ApiRouteKind.LotBranches =>
        evaluateEntityPresence(req.identityMatches, req.targetEntryExists)
          .fold(ReadSideApiOutcome.Rejected.apply, _ => evaluatePagination(running, req.pageLimit))
    }

  private def evaluateEntityPresence(identityMatches: Boolean, targetEntryExists: Boolean): Either[RejectCode, Unit] =
    if (!identityMatches) Left(harmless(ReadSideApiRejectCodes.HttpIdentityMismatch400))
    else if (!targetEntryExists) Left(harmless(ReadSideApiRejectCodes.HttpEntityNotFound404))
    else Right(())

  private def evaluatePagination(running: ReadSideApiState.Running, pageLimit: Long): ReadSideApiOutcome =
    if (pageLimit <= 0L) reject(ReadSideApiRejectCodes.HttpInvalidPagination400)
    else if (pageLimit > running.bounds.maxPageLimit) reject(ReadSideApiRejectCodes.HttpPageLimitExceeded400)
    else ReadSideApiOutcome.SucceededEmpty(running)

  private def evaluateSseOp(running: ReadSideApiState.Running, req: ApiSseEvaluationRequest): ReadSideApiOutcome =
    req.sseOp match {
      case ApiSseOp.Connect => evaluateSseConnect(running, req.lastSeenSeq)
      case ApiSseOp.DeliverPatch => evaluateSseDeliver(running, req.clientQueueFull)
      case ApiSseOp.Disconnect => evaluateSseDisconnect(running)
    }

  private def evaluateSseConnect(running: ReadSideApiState.Running, lastSeenSeq: Long): ReadSideApiOutcome =
    if (lastSeenSeq < 0L) reject(ReadSideApiRejectCodes.SseInvalidLastSeenSeq400)
    else if (lastSeenSeq > running.seqWindow.lastServedSeq) reject(ReadSideApiRejectCodes.SseFutureSeq400)
    else {
      val needsSnapshot = lastSeenSeq < running.seqWindow.retentionFloorSeq
      running.sseSession match {
        case SseSessionRegion.Disconnected(active) =>
          if (active >= running.bounds.maxSseClients) reject(ReadSideApiRejectCodes.SseClientCapacityExceeded503)
          else if (needsSnapshot)
            transitionSse(running, SseSessionRegion.SnapshotRequired(active + 1L))
          else
            transitionSse(running, SseSessionRegion.Streaming(active + 1L))
        case other =>
          if (needsSnapshot)
            transitionSse(running, SseSessionRegion.SnapshotRequired(other.activeSseClients))
          else
            transitionSse(running, SseSessionRegion.Streaming(other.activeSseClients))
      }
    }

  private def evaluateSseDeliver(running: ReadSideApiState.Running, clientQueueFull: Boolean): ReadSideApiOutcome =
    running.sseSession match {
      case SseSessionRegion.Streaming(active) =>
        if (clientQueueFull) transitionSse(running, SseSessionRegion.SlowFallback(active))
        else ReadSideApiOutcome.SucceededEmpty(running)
      case _ =>
        reject(ReadSideApiRejectCodes.SseClientNotStreaming)
    }

  private def evaluateSseDisconnect(running: ReadSideApiState.Running): ReadSideApiOutcome =
    running.sseSession match {
      case SseSessionRegion.Disconnected(active) =>
        transitionSse(running, SseSessionRegion.Disconnected(active))
      case other =>
        transitionSse(running, SseSessionRegion.Disconnected(other.activeSseClients - 1L))
    }

  private def transitionSse(running: ReadSideApiState.Running, nextSession: SseSessionRegion): ReadSideApiOutcome =
    ReadSideApiOutcome.Transitioned(
      ReadSideApiConstants.TargetSseClientState,
      nextSession.phase.name,
      running.copy(sseSession = nextSession)
    )

  private def evaluateFdcChecks(running: ReadSideApiState.Running, req: ApiFdcEvaluationRequest): ReadSideApiOutcome =
    if (!req.equipmentIdMatches) reject(ReadSideApiRejectCodes.HttpIdentityMismatch400)
    else if (!req.targetEntryExists) reject(ReadSideApiRejectCodes.HttpEquipmentNotFound404)
    else if (req.fdcHighFreqRequested) reject(ReadSideApiRejectCodes.FdcHighFreqDeferredP2501)
    else ReadSideApiOutcome.SucceededEmpty(running)

  private def harmless(code: String): RejectCode = CoreRejectCodes.harmless(code)
  private def reject(code: String): ReadSideApiOutcome = ReadSideApiOutcome.Rejected(harmless(code))
}

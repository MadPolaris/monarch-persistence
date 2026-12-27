package net.imadz.monarch.persistence.readside

/** Shared statechart driver harness wiring all 4 locked `ReadSideApi*EarsContractSpec` traits directly to the real
  * `ReadSideApiState` Sum Type and `ReadSideApiStateMachine` used by `ReadSideServer`, `ReadSideHttpRoutes`, and
  * `ReadSideSseHub`.
  */
private[readside] object ReadSideApiContractTckHarness {

  final case class RawSnapshot(
      activeSseClients: Long,
      lastServedSeq: Long,
      maxBodyBytes: Long,
      maxPageLimit: Long,
      maxSseClients: Long,
      maxWorkers: Long,
      projectionState: String,
      retentionFloorSeq: Long,
      serverState: String,
      sseClientState: String
  )

  def buildState(raw: RawSnapshot): ReadSideApiState = {
    val health = ProjectionHealthState
      .parse(raw.projectionState)
      .getOrElse(throw new IllegalArgumentException(s"Unsupported projectionState: ${raw.projectionState}"))
    val bounds = ReadSideApiBounds(
      maxWorkers = raw.maxWorkers,
      maxBodyBytes = raw.maxBodyBytes,
      maxSseClients = raw.maxSseClients,
      maxPageLimit = raw.maxPageLimit
    )
    val window = SseSeqWindow(
      retentionFloorSeq = raw.retentionFloorSeq,
      lastServedSeq = raw.lastServedSeq
    )
    raw.serverState match {
      case ReadSideApiConstants.ServerStopped =>
        ReadSideApiState.Stopped(health, bounds, window)
      case ReadSideApiConstants.ServerRunning =>
        val ssePhase = SseClientPhase
          .parse(raw.sseClientState)
          .getOrElse(throw new IllegalArgumentException(s"Unsupported sseClientState: ${raw.sseClientState}"))
        val session = ssePhase match {
          case SseClientPhase.Disconnected => SseSessionRegion.Disconnected(raw.activeSseClients)
          case SseClientPhase.Streaming => SseSessionRegion.Streaming(raw.activeSseClients)
          case SseClientPhase.SnapshotRequired => SseSessionRegion.SnapshotRequired(raw.activeSseClients)
          case SseClientPhase.SlowFallback => SseSessionRegion.SlowFallback(raw.activeSseClients)
        }
        ReadSideApiState.Running(health, bounds, window, session)
      case other =>
        throw new IllegalArgumentException(s"Unsupported serverState: $other")
    }
  }

  def extractRaw(state: ReadSideApiState): RawSnapshot =
    RawSnapshot(
      activeSseClients = state.activeSseClients,
      lastServedSeq = state.seqWindow.lastServedSeq,
      maxBodyBytes = state.bounds.maxBodyBytes,
      maxPageLimit = state.bounds.maxPageLimit,
      maxSseClients = state.bounds.maxSseClients,
      maxWorkers = state.bounds.maxWorkers,
      projectionState = state.projectionHealth.name,
      retentionFloorSeq = state.seqWindow.retentionFloorSeq,
      serverState = state.serverStateName,
      sseClientState = state.sseClientPhase.name
    )
}

final class ReadSideApiManageLifecycleContractDriverSpec extends ReadSideApiManageLifecycleEarsContractSpec {
  import ReadSideApiContractTckHarness._
  import ReadSideApiManageLifecycleEarsContract._

  private def toSnapshot(st: ReadSideApiState): StateSnapshot = {
    val r = extractRaw(st)
    StateSnapshot(
      activeSseClients = r.activeSseClients,
      lastServedSeq = r.lastServedSeq,
      maxBodyBytes = r.maxBodyBytes,
      maxPageLimit = r.maxPageLimit,
      maxSseClients = r.maxSseClients,
      maxWorkers = r.maxWorkers,
      projectionState = r.projectionState,
      retentionFloorSeq = r.retentionFloorSeq,
      serverState = r.serverState,
      sseClientState = r.sseClientState
    )
  }

  override protected def driveManageLifecycle(w: Witness): ExecutionResult = {
    val s = w.state
    val initial = buildState(
      RawSnapshot(
        s.activeSseClients,
        s.lastServedSeq,
        s.maxBodyBytes,
        s.maxPageLimit,
        s.maxSseClients,
        s.maxWorkers,
        s.projectionState,
        s.retentionFloorSeq,
        s.serverState,
        s.sseClientState
      )
    )
    val op: ApiLifecycleOp = w.lifecycleOp match {
      case "Start" =>
        ApiLifecycleOp.Start(w.reqMaxWorkers, w.reqMaxBodyBytes, w.reqMaxSseClients, w.reqMaxPageLimit)
      case "Stop" => ApiLifecycleOp.Stop
      case "SyncHealthy" => ApiLifecycleOp.SyncHealthy
      case "SyncLagging" => ApiLifecycleOp.SyncLagging
      case "SyncHalted" => ApiLifecycleOp.SyncHalted
      case other => throw new IllegalArgumentException(s"Unsupported lifecycleOp: $other")
    }
    val before = toSnapshot(initial)
    ReadSideApiStateMachine.manageLifecycle(initial, op) match {
      case ReadSideApiOutcome.Rejected(code) =>
        ExecutionResult(before, Outcome.Rejected(code.businessCode), before)
      case ReadSideApiOutcome.SucceededEmpty(next) =>
        ExecutionResult(before, Outcome.SucceededEmpty, toSnapshot(next))
      case ReadSideApiOutcome.Transitioned(target, value, next) =>
        ExecutionResult(before, Outcome.Transitioned(target, value), toSnapshot(next))
    }
  }
}

final class ReadSideApiHandleReadQueryContractDriverSpec extends ReadSideApiHandleReadQueryEarsContractSpec {
  import ReadSideApiContractTckHarness._
  import ReadSideApiHandleReadQueryEarsContract._

  private def toSnapshot(st: ReadSideApiState): StateSnapshot = {
    val r = extractRaw(st)
    StateSnapshot(
      activeSseClients = r.activeSseClients,
      lastServedSeq = r.lastServedSeq,
      maxBodyBytes = r.maxBodyBytes,
      maxPageLimit = r.maxPageLimit,
      maxSseClients = r.maxSseClients,
      maxWorkers = r.maxWorkers,
      projectionState = r.projectionState,
      retentionFloorSeq = r.retentionFloorSeq,
      serverState = r.serverState,
      sseClientState = r.sseClientState
    )
  }

  override protected def driveHandleReadQuery(w: Witness): ExecutionResult = {
    val s = w.state
    val initial = buildState(
      RawSnapshot(
        s.activeSseClients,
        s.lastServedSeq,
        s.maxBodyBytes,
        s.maxPageLimit,
        s.maxSseClients,
        s.maxWorkers,
        s.projectionState,
        s.retentionFloorSeq,
        s.serverState,
        s.sseClientState
      )
    )
    val routeKind = ApiRouteKind
      .parse(w.routeKind)
      .getOrElse(throw new IllegalArgumentException(s"Unsupported routeKind: ${w.routeKind}"))
    val tokenRole = ReadSideTokenRole
      .parse(w.tokenRole)
      .getOrElse(throw new IllegalArgumentException(s"Unsupported tokenRole: ${w.tokenRole}"))
    val req = ApiQueryEvaluationRequest(
      httpMethod = w.httpMethod,
      requestBodyBytes = w.requestBodyBytes,
      tokenValid = w.tokenValid,
      tokenRole = tokenRole,
      routeKind = routeKind,
      timelineFilterPresent = w.timelineFilterPresent,
      identityMatches = w.identityMatches,
      targetEntryExists = w.targetEntryExists,
      pageLimit = w.pageLimit
    )
    val before = toSnapshot(initial)
    ReadSideApiStateMachine.evaluateReadQuery(initial, req) match {
      case ReadSideApiOutcome.Rejected(code) =>
        ExecutionResult(before, Outcome.Rejected(code.businessCode), before)
      case ReadSideApiOutcome.SucceededEmpty(next) =>
        ExecutionResult(before, Outcome.SucceededEmpty, toSnapshot(next))
      case ReadSideApiOutcome.Transitioned(target, value, next) =>
        ExecutionResult(before, Outcome.Transitioned(target, value), toSnapshot(next))
    }
  }
}

final class ReadSideApiHandleSseStreamContractDriverSpec extends ReadSideApiHandleSseStreamEarsContractSpec {
  import ReadSideApiContractTckHarness._
  import ReadSideApiHandleSseStreamEarsContract._

  private def toSnapshot(st: ReadSideApiState): StateSnapshot = {
    val r = extractRaw(st)
    StateSnapshot(
      activeSseClients = r.activeSseClients,
      lastServedSeq = r.lastServedSeq,
      maxBodyBytes = r.maxBodyBytes,
      maxPageLimit = r.maxPageLimit,
      maxSseClients = r.maxSseClients,
      maxWorkers = r.maxWorkers,
      projectionState = r.projectionState,
      retentionFloorSeq = r.retentionFloorSeq,
      serverState = r.serverState,
      sseClientState = r.sseClientState
    )
  }

  override protected def driveHandleSseStream(w: Witness): ExecutionResult = {
    val s = w.state
    val initial = buildState(
      RawSnapshot(
        s.activeSseClients,
        s.lastServedSeq,
        s.maxBodyBytes,
        s.maxPageLimit,
        s.maxSseClients,
        s.maxWorkers,
        s.projectionState,
        s.retentionFloorSeq,
        s.serverState,
        s.sseClientState
      )
    )
    val sseOp = ApiSseOp
      .parse(w.sseOp)
      .getOrElse(throw new IllegalArgumentException(s"Unsupported sseOp: ${w.sseOp}"))
    val tokenRole = ReadSideTokenRole
      .parse(w.tokenRole)
      .getOrElse(throw new IllegalArgumentException(s"Unsupported tokenRole: ${w.tokenRole}"))
    val req = ApiSseEvaluationRequest(
      httpMethod = w.httpMethod,
      requestBodyBytes = w.requestBodyBytes,
      tokenValid = w.tokenValid,
      tokenRole = tokenRole,
      sseOp = sseOp,
      lastSeenSeq = w.lastSeenSeq,
      clientQueueFull = w.clientQueueFull
    )
    val before = toSnapshot(initial)
    ReadSideApiStateMachine.evaluateSseStream(initial, req) match {
      case ReadSideApiOutcome.Rejected(code) =>
        ExecutionResult(before, Outcome.Rejected(code.businessCode), before)
      case ReadSideApiOutcome.SucceededEmpty(next) =>
        ExecutionResult(before, Outcome.SucceededEmpty, toSnapshot(next))
      case ReadSideApiOutcome.Transitioned(target, value, next) =>
        ExecutionResult(before, Outcome.Transitioned(target, value), toSnapshot(next))
    }
  }
}

final class ReadSideApiQueryEquipmentProgressContractDriverSpec
    extends ReadSideApiQueryEquipmentProgressEarsContractSpec {
  import ReadSideApiContractTckHarness._
  import ReadSideApiQueryEquipmentProgressEarsContract._

  private def toSnapshot(st: ReadSideApiState): StateSnapshot = {
    val r = extractRaw(st)
    StateSnapshot(
      activeSseClients = r.activeSseClients,
      lastServedSeq = r.lastServedSeq,
      maxBodyBytes = r.maxBodyBytes,
      maxPageLimit = r.maxPageLimit,
      maxSseClients = r.maxSseClients,
      maxWorkers = r.maxWorkers,
      projectionState = r.projectionState,
      retentionFloorSeq = r.retentionFloorSeq,
      serverState = r.serverState,
      sseClientState = r.sseClientState
    )
  }

  override protected def driveQueryEquipmentProgress(w: Witness): ExecutionResult = {
    val s = w.state
    val initial = buildState(
      RawSnapshot(
        s.activeSseClients,
        s.lastServedSeq,
        s.maxBodyBytes,
        s.maxPageLimit,
        s.maxSseClients,
        s.maxWorkers,
        s.projectionState,
        s.retentionFloorSeq,
        s.serverState,
        s.sseClientState
      )
    )
    val tokenRole = ReadSideTokenRole
      .parse(w.tokenRole)
      .getOrElse(throw new IllegalArgumentException(s"Unsupported tokenRole: ${w.tokenRole}"))
    val req = ApiFdcEvaluationRequest(
      httpMethod = w.httpMethod,
      requestBodyBytes = w.requestBodyBytes,
      tokenValid = w.tokenValid,
      tokenRole = tokenRole,
      equipmentIdMatches = w.equipmentIdMatches,
      targetEntryExists = w.targetEntryExists,
      fdcHighFreqRequested = w.fdcHighFreqRequested
    )
    val before = toSnapshot(initial)
    ReadSideApiStateMachine.evaluateEquipmentProgress(initial, req) match {
      case ReadSideApiOutcome.Rejected(code) =>
        ExecutionResult(before, Outcome.Rejected(code.businessCode), before)
      case ReadSideApiOutcome.SucceededEmpty(next) =>
        ExecutionResult(before, Outcome.SucceededEmpty, toSnapshot(next))
      case ReadSideApiOutcome.Transitioned(target, value, next) =>
        ExecutionResult(before, Outcome.Transitioned(target, value), toSnapshot(next))
    }
  }
}

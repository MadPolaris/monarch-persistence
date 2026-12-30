package net.imadz.monarch.persistence.custody

import net.imadz.monarch.domain._
import net.imadz.monarch.facade.{AssembledWorkOrder, RegisteredStep}
import net.imadz.monarch.persistence.equipment.{HostCompletionKind, HostFeedbackEnvelope}

/** Centralized reject business codes for `StepRouteRegistry` (zero scattered string literals per `R-21`). */
object StepRouteRejectCodes {
  val InvalidWorkOrderId: String = "STEP_ROUTE_INVALID_WORKORDER_ID"
  val InvalidEntryNode: String = "STEP_ROUTE_INVALID_ENTRY_NODE"
  val EmptySteps: String = "STEP_ROUTE_EMPTY_STEPS"
  val EntryNodeMissing: String = "STEP_ROUTE_ENTRY_NODE_MISSING"
  val StepNodeKeyMismatch: String = "STEP_ROUTE_NODE_KEY_MISMATCH"
  val InvalidAreaId: String = "STEP_ROUTE_INVALID_AREA_ID"
  val TargetAreaMismatch: String = "STEP_ROUTE_TARGET_AREA_MISMATCH"
  val PassThroughPayloadMissing: String = "STEP_ROUTE_PASSTHROUGH_PAYLOAD_MISSING"
  val UnknownNode: String = "STEP_ROUTE_UNKNOWN_NODE"
  val MissingRawFeedback: String = "STEP_ROUTE_MISSING_RAW_FEEDBACK"
  val EmptyOutcomes: String = "STEP_ROUTE_EMPTY_OUTCOMES"
  val OutcomeConservationMismatch: String = "STEP_ROUTE_OUTCOME_CONSERVATION_MISMATCH"
  val EnvelopeIdentityMismatch: String = "STEP_ROUTE_ENVELOPE_IDENTITY_MISMATCH"
  val InvalidInputManifest: String = "STEP_ROUTE_INVALID_INPUT_MANIFEST"
  val RouteContextMismatch: String = "STEP_ROUTE_CONTEXT_MISMATCH"
  val InvalidHistorySummary: String = "STEP_ROUTE_INVALID_HISTORY_SUMMARY"
  val DispatchManifestMismatch: String = "STEP_ROUTE_DISPATCH_MANIFEST_MISMATCH"
  val UnspecifiedFaultReason: String = "HOST_UNCERTAIN_FAULT"
}

/** Validated runtime binding for a single step node, reusing `monarch-core`'s `EquipmentBehavior`, `Classifier`, and
  * `PayloadCodec` without duplicating domain contracts (`F-01`).
  */
final case class RuntimeStepBinding[In <: BatchInputShape[_], RawFeedback, Out](
    nodeId: NodeId,
    areaId: AreaId,
    behavior: EquipmentBehavior[In, RawFeedback],
    classifier: Classifier[RawFeedback, In, Out],
    inputCodec: PayloadCodec[In],
    rawFeedbackCodec: PayloadCodec[RawFeedback],
    preAdmissionValidator: Option[PreAdmissionValidator[In]] = None,
    isDecisionPoint: Boolean = false,
    reversible: Boolean = true,
    passThroughPayload: Option[Out] = None
)

/** Exhaustive classification result emitted by `StepRouteRegistry.classifyEnvelope` (zero `case _` wildcards). */
sealed trait ClassifiedFeedback[+Out]

object ClassifiedFeedback {

  /** Conserved classified outcomes ready for `RouteFactory.decide` (`RouteEdge.convert`) and `Lot.SettleFeedback`. */
  final case class ConservedOutcomes[Out](
      outcomes: Vector[Outcome[Out]],
      isDecisionPoint: Boolean
  ) extends ClassifiedFeedback[Out]

  /** `GracefulStopped` leaves `Lot` disposition untouched and triggers unload into `SharedStaging` `CustodyPool`. */
  case object GracefulStopHold extends ClassifiedFeedback[Nothing]
}

/** Materialized next-hop batch produced exclusively through `RouteEdge.convert` (`F-01` single source) and verified
  * through P4 `PayloadCodec` round-trip encoding/decoding (zero `asInstanceOf`).
  */
final case class MaterializedNextHop[In <: BatchInputShape[_]](
    targetNode: NodeId,
    targetAreaId: AreaId,
    processBatchId: ProcessBatchId,
    input: In,
    encodedByteSize: Long
)

/** Pure, immutable, single-source F-01 runtime step & route registry.
  *
  * Bridges `monarch-core`'s `AssembledWorkOrder` / `RouteFactory` / `RouteEdge.convert` / `Classifier` / `PayloadCodec`
  * into `CustodyDeliveryCoordinator` so zero manual orchestration or second conversion tracks exist.
  */
sealed abstract case class StepRouteRegistry[In <: BatchInputShape[_], RawFeedback, Out] private (
    workOrderId: WorkOrderId,
    entryNode: NodeId,
    steps: Map[NodeId, RuntimeStepBinding[In, RawFeedback, Out]],
    routeFactory: RouteFactory[Out],
    defaultNeedsPostConditioning: Boolean
) {

  def stepFor(nodeId: NodeId): Either[RejectCode, RuntimeStepBinding[In, RawFeedback, Out]] =
    steps.get(nodeId) match {
      case Some(binding) => Right(binding)
      case None => Left(CoreRejectCodes.harmless(s"${StepRouteRejectCodes.UnknownNode}:${nodeId.value}"))
    }

  def areaIds: Set[AreaId] = steps.values.map(_.areaId).toSet

  /** Evaluates an interim progress report purely through the step's `Classifier.classifyProgress`. */
  def classifyProgress(
      nodeId: NodeId,
      rawFeedback: RawFeedback,
      input: In
  ): Either[RejectCode, ProgressAssessment] =
    for {
      step <- stepFor(nodeId)
      _ <- validateProgressManifest(input.manifest)
      assessment <- step.classifier.classifyProgress(rawFeedback, input)
    } yield assessment

  /** Classifies a durable `HostFeedbackEnvelope` from `EquipmentHost`'s outbox:
    *   - `TerminalReport` on pass-through nodes emits `Outcome.defaultPassThroughOutcome` without calling
    *     `Classifier.classifyTerminal`
    *   - `TerminalReport` on decision-point nodes decodes `rawFeedback` and runs `Classifier.classifyTerminal`
    *   - `GracefulStopped` returns `ClassifiedFeedback.GracefulStopHold` (preserves `Lot` disposition)
    *   - `Aborted` / `UncertainFault` invokes `Classifier.onUncertain`
    *
    * Every non-hold outcome vector is checked fail-closed for overflow-safe dual-dimension (`items` + `amountMinor`)
    * conservation against `input.manifest`.
    */
  def classifyEnvelope(
      envelope: HostFeedbackEnvelope,
      input: In
  ): Either[RejectCode, ClassifiedFeedback[Out]] =
    for {
      step <- stepFor(envelope.nodeId)
      _ <- validateEnvelopeIdentity(step, envelope, input.manifest)
      _ <- validateInputManifest(input.manifest)
      result <- classifyValidatedEnvelope(step, envelope, input)
    } yield result

  /** Evaluates `RouteFactory.decide` (`RouteEdge.convert`, F-01 single source) for classified outcomes. */
  def decideRoute(ctx: RouteContext[Out]): Either[RejectCode, Vector[RouteDecision]] =
    for {
      _ <- validateRouteContext(ctx)
      _ <- stepFor(ctx.currentNode)
      decisions <- routeFactory.decide(ctx)
    } yield decisions

  /** Checks whether a transition `fromNode -> toNode` is a rework loop along this batch's visited path and enforces
    * `RuntimeStepBinding.reversible` fail-closed (`CoreRejectCodes.RouteReworkForbiddenOnIrreversibleNode`). Returns
    * `Right(None)` for forward transitions and `Right(Some(attemptNo))` for reversible rework loops.
    */
  def validateReworkTransition(
      fromNode: NodeId,
      toNode: NodeId,
      visitedNodes: Set[NodeId],
      history: HistorySummary
  ): Either[RejectCode, Option[Int]] =
    for {
      sourceStep <- stepFor(fromNode)
      targetStep <- stepFor(toNode)
      attempt <- evaluateReworkAttempt(sourceStep, targetStep, fromNode, toNode, visitedNodes, history)
    } yield attempt

  /** Materializes a `SealedDispatch` produced by `RouteEdge.toSealedDispatch` via P4 `PayloadCodec` round-trip
    * (`encodePayload -> targetStep.inputCodec.decode`), keeping 100% static type safety with zero `asInstanceOf`.
    */
  def materializeDispatch(dispatch: SealedDispatch): Either[RejectCode, MaterializedNextHop[In]] =
    for {
      targetStep <- stepFor(dispatch.targetNode)
      _ <- validateDispatchTargetArea(dispatch, targetStep)
      _ <- validateDispatchBatchIdentity(dispatch)
      encoded <- dispatch.encodePayload
      decoded <- targetStep.inputCodec.decode(encoded)
      _ <- validateDecodedManifestParity(dispatch, decoded.manifest)
    } yield MaterializedNextHop(
      targetNode = dispatch.targetNode,
      targetAreaId = dispatch.targetAreaId,
      processBatchId = dispatch.batch.processBatchId,
      input = decoded,
      encodedByteSize = math.max(1L, encoded.bytes.length.toLong)
    )

  private def validateEnvelopeIdentity(
      step: RuntimeStepBinding[In, RawFeedback, Out],
      envelope: HostFeedbackEnvelope,
      manifest: BatchManifest
  ): Either[RejectCode, Unit] =
    if (
      envelope.workOrderId == workOrderId &&
      envelope.areaId == step.areaId &&
      hasValidEnvelopeMetadata(envelope) &&
      hasValidBatchIdentity(envelope.processBatchId, envelope.lotId, manifest)
    ) {
      Right(())
    } else {
      Left(CoreRejectCodes.harmless(StepRouteRejectCodes.EnvelopeIdentityMismatch))
    }

  private def hasValidEnvelopeMetadata(envelope: HostFeedbackEnvelope): Boolean =
    envelope.feedbackId.value.trim.nonEmpty &&
      envelope.equipmentId.value.trim.nonEmpty &&
      envelope.equipmentAreaBatchId.value.trim.nonEmpty &&
      envelope.taskRunEpoch > 0L &&
      envelope.completedAtMillis >= 0L

  private def hasValidBatchIdentity(
      processBatchId: ProcessBatchId,
      lotId: LotId,
      manifest: BatchManifest
  ): Boolean =
    processBatchId.value.trim.nonEmpty &&
      processBatchId == manifest.batchId &&
      lotId.value.trim.nonEmpty &&
      lotId == manifest.lotId &&
      manifest.originalLotId.value.trim.nonEmpty

  private def validateProgressManifest(manifest: BatchManifest): Either[RejectCode, Unit] =
    if (
      manifest.batchId.value.trim.nonEmpty &&
      manifest.lotId.value.trim.nonEmpty &&
      manifest.originalLotId.value.trim.nonEmpty &&
      manifest.itemCount >= 1L &&
      manifest.totalAmountMinor >= 0L
    ) {
      Right(())
    } else {
      Left(CoreRejectCodes.harmless(StepRouteRejectCodes.InvalidInputManifest))
    }

  private def validateInputManifest(manifest: BatchManifest): Either[RejectCode, Unit] =
    if (manifest.itemCount >= 1L && manifest.totalAmountMinor >= 0L) Right(())
    else Left(CoreRejectCodes.harmless(StepRouteRejectCodes.InvalidInputManifest))

  private def classifyValidatedEnvelope(
      step: RuntimeStepBinding[In, RawFeedback, Out],
      envelope: HostFeedbackEnvelope,
      input: In
  ): Either[RejectCode, ClassifiedFeedback[Out]] =
    envelope.completionKind match {
      case HostCompletionKind.GracefulStopped =>
        Right(ClassifiedFeedback.GracefulStopHold)
      case HostCompletionKind.TerminalReport =>
        classifyTerminalReport(step, envelope, input)
      case HostCompletionKind.Aborted | HostCompletionKind.UncertainFault =>
        val reason = resolveUncertainReason(envelope.uncertainReason)
        val outcome = step.classifier.onUncertain(reason, input)
        verifyConservedOutcomes(Vector(outcome), input.manifest, step.isDecisionPoint)
    }

  private def validateRouteContext(ctx: RouteContext[Out]): Either[RejectCode, Unit] =
    if (
      ctx.workOrderId == workOrderId &&
      ctx.originalLotId.value.trim.nonEmpty &&
      ctx.lotId.value.trim.nonEmpty &&
      ctx.processBatchId.value.trim.nonEmpty &&
      ctx.executionTokenId.value.trim.nonEmpty &&
      ctx.feedbackId.value.trim.nonEmpty
    ) {
      Right(())
    } else {
      Left(CoreRejectCodes.harmless(StepRouteRejectCodes.RouteContextMismatch))
    }

  private def evaluateReworkAttempt(
      sourceStep: RuntimeStepBinding[In, RawFeedback, Out],
      targetStep: RuntimeStepBinding[In, RawFeedback, Out],
      fromNode: NodeId,
      toNode: NodeId,
      visitedNodes: Set[NodeId],
      history: HistorySummary
  ): Either[RejectCode, Option[Int]] = {
    val isReworkLoop = toNode == fromNode || visitedNodes.contains(toNode)
    if (!isReworkLoop) {
      Right(None)
    } else if (!sourceStep.reversible || !targetStep.reversible) {
      Left(CoreRejectCodes.harmless(CoreRejectCodes.RouteReworkForbiddenOnIrreversibleNode))
    } else {
      val prevVisits = history.entries.get(toNode).map(_.visitCount).getOrElse(0)
      if (prevVisits < 0) Left(CoreRejectCodes.harmless(StepRouteRejectCodes.InvalidHistorySummary))
      else Right(Some(if (prevVisits < Int.MaxValue) prevVisits + 1 else Int.MaxValue))
    }
  }

  private def validateDispatchTargetArea(
      dispatch: SealedDispatch,
      targetStep: RuntimeStepBinding[In, RawFeedback, Out]
  ): Either[RejectCode, Unit] =
    if (dispatch.targetAreaId == targetStep.areaId && dispatch.batch.targetAreaId == targetStep.areaId) Right(())
    else Left(CoreRejectCodes.harmless(s"${StepRouteRejectCodes.TargetAreaMismatch}:${dispatch.targetNode.value}"))

  private def validateDispatchBatchIdentity(dispatch: SealedDispatch): Either[RejectCode, Unit] = {
    val batch = dispatch.batch
    if (
      batch.workOrderId == workOrderId &&
      batch.processBatchId.value.trim.nonEmpty &&
      batch.lotId.value.trim.nonEmpty &&
      batch.originalLotId.value.trim.nonEmpty
    ) {
      Right(())
    } else {
      Left(CoreRejectCodes.harmless(StepRouteRejectCodes.DispatchManifestMismatch))
    }
  }

  private def validateDecodedManifestParity(
      dispatch: SealedDispatch,
      decoded: BatchManifest
  ): Either[RejectCode, Unit] = {
    val batch = dispatch.batch
    val expected = batch.input.manifest
    if (
      decoded.batchId == batch.processBatchId &&
      decoded.lotId == batch.lotId &&
      decoded.originalLotId == batch.originalLotId &&
      decoded.itemCount >= 1L &&
      decoded.totalAmountMinor >= 0L &&
      decoded.itemCount == expected.itemCount &&
      decoded.totalAmountMinor == expected.totalAmountMinor
    ) {
      Right(())
    } else {
      Left(CoreRejectCodes.harmless(StepRouteRejectCodes.DispatchManifestMismatch))
    }
  }

  private def classifyTerminalReport(
      step: RuntimeStepBinding[In, RawFeedback, Out],
      envelope: HostFeedbackEnvelope,
      input: In
  ): Either[RejectCode, ClassifiedFeedback[Out]] =
    if (!step.isDecisionPoint) {
      step.passThroughPayload match {
        case Some(outVal) =>
          val outcome = Outcome.defaultPassThroughOutcome[In, Out](input.manifest, outVal)
          verifyConservedOutcomes(Vector(outcome), input.manifest, isDecisionPoint = false)
        case None =>
          Left(CoreRejectCodes.harmless(s"${StepRouteRejectCodes.PassThroughPayloadMissing}:${step.nodeId.value}"))
      }
    } else {
      for {
        encoded <- envelope.rawFeedback.toRight(CoreRejectCodes.harmless(StepRouteRejectCodes.MissingRawFeedback))
        raw <- step.rawFeedbackCodec.decode(encoded)
        outcomes <- step.classifier.classifyTerminal(raw, input)
        verified <- verifyConservedOutcomes(outcomes, input.manifest, isDecisionPoint = true)
      } yield verified
    }

  private def resolveUncertainReason(reasonOpt: Option[String]): String =
    reasonOpt match {
      case Some(raw) if raw.trim.nonEmpty => raw.trim
      case Some(_) | None => StepRouteRejectCodes.UnspecifiedFaultReason
    }

  private def verifyConservedOutcomes(
      outcomes: Vector[Outcome[Out]],
      manifest: BatchManifest,
      isDecisionPoint: Boolean
  ): Either[RejectCode, ClassifiedFeedback[Out]] =
    if (outcomes.isEmpty) {
      Left(CoreRejectCodes.harmless(StepRouteRejectCodes.EmptyOutcomes))
    } else {
      sumOutcomeTotals(outcomes).flatMap { case (itemsSum, amtSum) =>
        if (itemsSum == manifest.itemCount && amtSum == manifest.totalAmountMinor) {
          Right(ClassifiedFeedback.ConservedOutcomes(outcomes, isDecisionPoint))
        } else {
          Left(CoreRejectCodes.harmless(StepRouteRejectCodes.OutcomeConservationMismatch))
        }
      }
    }

  private def sumOutcomeTotals(outcomes: Vector[Outcome[Out]]): Either[RejectCode, (Long, Long)] =
    outcomes.foldLeft[Either[RejectCode, (Long, Long)]](Right((0L, 0L))) { (accEither, out) =>
      accEither.flatMap { case (accItems, accAmt) =>
        if (out.itemCount <= 0L || out.amountMinor < 0L) {
          Left(CoreRejectCodes.harmless(StepRouteRejectCodes.OutcomeConservationMismatch))
        } else if (out.itemCount > Long.MaxValue - accItems || out.amountMinor > Long.MaxValue - accAmt) {
          Left(CoreRejectCodes.harmless(StepRouteRejectCodes.OutcomeConservationMismatch))
        } else {
          Right((accItems + out.itemCount, accAmt + out.amountMinor))
        }
      }
    }
}

object StepRouteRegistry {

  def create[In <: BatchInputShape[_], RawFeedback, Out](
      workOrderId: WorkOrderId,
      entryNode: NodeId,
      steps: Map[NodeId, RuntimeStepBinding[In, RawFeedback, Out]],
      routeFactory: RouteFactory[Out],
      defaultNeedsPostConditioning: Boolean
  ): Either[RejectCode, StepRouteRegistry[In, RawFeedback, Out]] =
    for {
      _ <- requireNonBlank(workOrderId.value, StepRouteRejectCodes.InvalidWorkOrderId)
      _ <- requireNonBlank(entryNode.value, StepRouteRejectCodes.InvalidEntryNode)
      _ <- requireNonEmptySteps(steps, entryNode)
      _ <- validateAllSteps(steps)
    } yield new StepRouteRegistry[In, RawFeedback, Out](
      workOrderId = workOrderId,
      entryNode = entryNode,
      steps = steps,
      routeFactory = routeFactory,
      defaultNeedsPostConditioning = defaultNeedsPostConditioning
    ) {}

  /** Builds a validated `StepRouteRegistry` directly from a `monarch-core` `AssembledWorkOrder` so `PipelineFlowFacade`
    * and `ConstrainedFlowFacade` definitions flow straight into `CustodyDeliveryBootstrap` with zero duplication.
    */
  def fromAssembledWorkOrder[In <: BatchInputShape[_], RawFeedback, Out](
      assembled: AssembledWorkOrder[In, RawFeedback, Out],
      rawFeedbackCodecs: Map[NodeId, PayloadCodec[RawFeedback]],
      passThroughPayloads: Map[NodeId, Out] = Map.empty[NodeId, Out]
  ): Either[RejectCode, StepRouteRegistry[In, RawFeedback, Out]] = {
    val bindingsEither =
      assembled.steps.toVector.foldLeft[Either[RejectCode, Map[NodeId, RuntimeStepBinding[In, RawFeedback, Out]]]](
        Right(Map.empty)
      ) { case (accEither, (nodeId, regStep)) =>
        accEither.flatMap { acc =>
          rawFeedbackCodecs.get(nodeId) match {
            case None =>
              Left(CoreRejectCodes.harmless(s"${StepRouteRejectCodes.UnknownNode}:${nodeId.value}"))
            case Some(fbCodec) =>
              val binding = toRuntimeBinding(regStep, fbCodec, passThroughPayloads.get(nodeId))
              Right(acc.updated(nodeId, binding))
          }
        }
      }
    bindingsEither.flatMap { bindings =>
      create(
        workOrderId = assembled.workOrderId,
        entryNode = assembled.entryNode,
        steps = bindings,
        routeFactory = assembled.routeFactory,
        defaultNeedsPostConditioning = assembled.defaultNeedsPostConditioning
      )
    }
  }

  private def toRuntimeBinding[In <: BatchInputShape[_], RawFeedback, Out](
      step: RegisteredStep[In, RawFeedback, Out],
      fbCodec: PayloadCodec[RawFeedback],
      passThroughPayload: Option[Out]
  ): RuntimeStepBinding[In, RawFeedback, Out] =
    RuntimeStepBinding(
      nodeId = step.nodeId,
      areaId = step.areaId,
      behavior = step.behavior,
      classifier = step.classifier,
      inputCodec = step.payloadCodec,
      rawFeedbackCodec = fbCodec,
      preAdmissionValidator = step.preAdmissionValidator,
      isDecisionPoint = step.isDecisionPoint,
      reversible = step.reversible,
      passThroughPayload = passThroughPayload
    )

  private def requireNonBlank(raw: String, code: String): Either[RejectCode, Unit] =
    if (raw.trim.nonEmpty) Right(())
    else Left(CoreRejectCodes.harmless(code))

  private def requireNonEmptySteps[In <: BatchInputShape[_], RawFeedback, Out](
      steps: Map[NodeId, RuntimeStepBinding[In, RawFeedback, Out]],
      entryNode: NodeId
  ): Either[RejectCode, Unit] =
    if (steps.isEmpty) Left(CoreRejectCodes.harmless(StepRouteRejectCodes.EmptySteps))
    else if (!steps.contains(entryNode)) Left(CoreRejectCodes.harmless(StepRouteRejectCodes.EntryNodeMissing))
    else Right(())

  private def validateAllSteps[In <: BatchInputShape[_], RawFeedback, Out](
      steps: Map[NodeId, RuntimeStepBinding[In, RawFeedback, Out]]
  ): Either[RejectCode, Unit] =
    steps.toVector.foldLeft[Either[RejectCode, Unit]](Right(())) { case (acc, (key, step)) =>
      acc.flatMap(_ => validateSingleStep(key, step))
    }

  private def validateSingleStep[In <: BatchInputShape[_], RawFeedback, Out](
      key: NodeId,
      step: RuntimeStepBinding[In, RawFeedback, Out]
  ): Either[RejectCode, Unit] =
    if (key != step.nodeId || key.value.trim.isEmpty) {
      Left(CoreRejectCodes.harmless(StepRouteRejectCodes.StepNodeKeyMismatch))
    } else if (step.areaId.value.trim.isEmpty) {
      Left(CoreRejectCodes.harmless(StepRouteRejectCodes.InvalidAreaId))
    } else if (!step.isDecisionPoint && step.passThroughPayload.isEmpty) {
      Left(CoreRejectCodes.harmless(s"${StepRouteRejectCodes.PassThroughPayloadMissing}:${key.value}"))
    } else {
      Right(())
    }
}

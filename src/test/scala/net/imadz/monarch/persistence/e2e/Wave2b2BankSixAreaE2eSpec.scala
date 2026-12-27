package net.imadz.monarch.persistence.e2e

import akka.actor.testkit.typed.scaladsl.ActorTestKit
import akka.actor.typed.ActorRef
import net.imadz.monarch.domain._
import net.imadz.monarch.facade.{PipelineFlowFacade, PipelineSlicingStrategy, StepExecutionOutcome}
import net.imadz.monarch.persistence.controlplane._
import net.imadz.monarch.persistence.controlplane.ControlPlaneCommand._
import net.imadz.monarch.persistence.e2e.Wave2b2E2eHarness._
import net.imadz.monarch.persistence.equipment._
import net.imadz.monarch.persistence.equipment.EquipmentHostCommand._
import net.imadz.monarch.persistence.equipment.EquipmentManagerCommand._
import net.imadz.monarch.persistence.lot._
import net.imadz.monarch.persistence.readside._
import net.imadz.monarch.persistence.readside.ReadSideApiJsonCodecs._
import net.imadz.monarch.persistence.workorder._
import org.scalatest.funsuite.AnyFunSuite

import java.util.UUID
import java.util.concurrent.atomic.AtomicBoolean
import scala.concurrent.{Await, ExecutionContext, Future}
import scala.concurrent.duration._

/** Wave 2b2-T1 Scenario 1: Bank 6-Area Salary Deposit real Akka Persistence E2E strictly via `PipelineFlowFacade`.
  *   - 6 independent areas (`reserve -> sftp-upload [pass-through] -> response-poll-parse -> reconfirm -> fund-release
  *     [irreversible] -> notify`) assembled fail-closed through `PipelineFlowFacade.assembleWorkOrder`.
  *   - All 5 real `EventSourcedBehavior`s persist Protobuf events into `akka-persistence-jdbc`, consumed by
  *     `MonarchReadSideBootstrap` (`MonarchJdbcProjection.exactlyOnce` + Play 2.8.19 `ReadSideServer`).
  *   - Exercises pass-through vs decision-point, `needsPostConditioning=false` direct capacity release decoupled from
  *     `FeedbackAck` (`R-01`), Fork non-conserved side-branch (`I-10`), Multi-Hold + Single-Step Breakpoint park (0
  *     area capacity, preserved CONWIP) + release + manual disposition, 63-event P0 registry & 5 provenance anchors
  *     audit, exact Play `/monitor/...` assertions, and isomorphic REPLAY fixture export.
  *   - Zero semiconductor domain vocabulary anywhere in this suite.
  */
final class Wave2b2BankSixAreaE2eSpec extends AnyFunSuite {

  private implicit val ec: ExecutionContext = ExecutionContext.global

  private val StageNames: Vector[String] = Vector(
    "step-1-reserve",
    "step-2-sftp-upload",
    "step-3-response-poll-parse",
    "step-4-reconfirm",
    "step-5-fund-release",
    "step-6-notify"
  )

  private val DefaultJudgeAttr: JudgeAttribution =
    JudgeAttribution(JudgeId("bank-salary-judge"), RuleVersion("v1"), ReasonCode("SALARY_CLASSIFY"))

  private def makeDecisionClassifier: Classifier[String, WholeBatchInput[String], String] =
    new Classifier[String, WholeBatchInput[String], String] {
      override val attribution: JudgeAttribution = DefaultJudgeAttr
      override val declaredCategories: Set[OutcomeCategory] = Set(OutcomeCategory.Succeeded, OutcomeCategory.Uncertain)
      override def classifyProgress(
          feedback: String,
          input: WholeBatchInput[String]
      ): Either[RejectCode, ProgressAssessment] =
        Right(ProgressAssessment.Continue)
      override def classifyTerminal(
          feedback: String,
          input: WholeBatchInput[String]
      ): Either[RejectCode, Vector[Outcome[String]]] =
        Right(
          Vector(
            GenericOutcome(
              OutcomeCategory.Succeeded,
              input.manifest.itemCount,
              input.manifest.totalAmountMinor,
              feedback
            )
          )
        )
      override def onUncertain(reasonCode: String, input: WholeBatchInput[String]): Outcome[String] =
        GenericOutcome(OutcomeCategory.Uncertain, input.manifest.itemCount, input.manifest.totalAmountMinor, reasonCode)
    }

  private def makePassThroughClassifier(
      invokedFlag: AtomicBoolean
  ): Classifier[String, WholeBatchInput[String], String] =
    new Classifier[String, WholeBatchInput[String], String] {
      override val attribution: JudgeAttribution = DefaultJudgeAttr
      override val declaredCategories: Set[OutcomeCategory] =
        Set(OutcomeCategory.DefaultPassThrough, OutcomeCategory.Uncertain)
      override def classifyProgress(
          feedback: String,
          input: WholeBatchInput[String]
      ): Either[RejectCode, ProgressAssessment] =
        Right(ProgressAssessment.Continue)
      override def classifyTerminal(
          feedback: String,
          input: WholeBatchInput[String]
      ): Either[RejectCode, Vector[Outcome[String]]] = {
        invokedFlag.set(true)
        Left(CoreRejectCodes.harmless("PASS_THROUGH_CLASSIFY_TERMINAL_FORBIDDEN"))
      }
      override def onUncertain(reasonCode: String, input: WholeBatchInput[String]): Outcome[String] =
        GenericOutcome(OutcomeCategory.Uncertain, input.manifest.itemCount, input.manifest.totalAmountMinor, reasonCode)
    }

  private def makeBankBehavior(
      stageTag: String
  ): PipelineFlowFacade.PipelineStepBehavior[WholeBatchInput[String], String] =
    new PipelineFlowFacade.PipelineStepBehavior[WholeBatchInput[String], String] {
      override def start(
          in: WholeBatchInput[String],
          report: Report
      ): Future[Either[RejectCode, Option[ExternalTicketRef]]] =
        Future.successful(Right(Some(ExternalTicketRef(s"bank-$stageTag-${in.manifest.batchId.value}"))))

      override def onRecoveryCompleted(
          ctx: RecoveryContext[WholeBatchInput[String]]
      ): Future[Either[RejectCode, Unit]] =
        Future.successful(Right(()))
    }

  private def runHopThroughAreaAndHost(
      testKit: ActorTestKit,
      clock: SteppingClock,
      woId: WorkOrderId,
      origLotId: OriginalLotId,
      lotId: LotId,
      nodeId: NodeId,
      areaId: AreaId,
      eqId: EquipmentId,
      pbId: ProcessBatchId,
      items: Long,
      amountMinor: Long,
      byteSize: Long,
      token: FencingToken,
      mgrRef: ActorRef[EquipmentManagerCommand[WholeBatchInput[String], String]],
      hostRef: ActorRef[EquipmentHostCommand[WholeBatchInput[String], String]],
      rawResult: String
  ): (EquipmentAreaBatchId, Long) = {
    val manifest = BatchManifest(pbId, origLotId, lotId, items, amountMinor, Vector.empty)
    val input = WholeBatchInput(s"payload-${nodeId.value}-${pbId.value}", manifest)
    val batch = ProcessBatch[WholeBatchInput[String], String](pbId, woId, origLotId, lotId, areaId, input)
    val reg = AreaBatchRegistration(batch, byteSize, GroupKey(s"grp-${woId.value}"))

    val regProbe = testKit.createTestProbe[Either[RejectCode, EquipmentManagerView]]()
    mgrRef ! RegisterBatchCommand(reg, eqId, regProbe.ref)
    val afterReg = regProbe.receiveMessage(10.seconds).fold(e => fail(s"RegisterBatch failed: $e"), identity)
    assert(afterReg.usedItems == items)
    assert(afterReg.queuedItems == items)
    assert(afterReg.waitRatePct == 100)

    val pullProbe = testKit.createTestProbe[Either[RejectCode, AreaPullResult]]()
    mgrRef ! PullBatchCommand(eqId, grouped = false, None, pullProbe.ref)
    val pullRes = pullProbe.receiveMessage(10.seconds).fold(e => fail(s"PullBatch failed: $e"), identity)
    val eabId = pullRes.equipmentAreaBatchId

    val hostCmdProbe = testKit.createTestProbe[HostCommandReply]()
    clock.advanceBy(1000L)
    hostRef ! PrepareCommand(woId, lotId, pbId, nodeId, eabId, input, token, hostCmdProbe.ref)
    assert(hostCmdProbe.receiveMessage(10.seconds) == HostCommandReply.TransitionCompleted(EquipmentState.Ready))

    clock.advanceBy(1000L)
    hostRef ! StartCommand(token, hostCmdProbe.ref)
    assert(hostCmdProbe.receiveMessage(10.seconds) == HostCommandReply.TransitionCompleted(EquipmentState.Running))

    val hostSnapProbe = testKit.createTestProbe[EquipmentHostView]()
    hostRef ! GetHostSnapshot(hostSnapProbe.ref)
    val runningSnap = hostSnapProbe.receiveMessage(10.seconds)
    assert(runningSnap.executionState == EquipmentState.Running)
    assert(runningSnap.occupancyPhase == OccupancyPhase.Occupied)
    val epoch = runningSnap.taskRunEpoch
    val enteredAt = runningSnap.provenanceAnchor.getOrElse(fail("Missing provenance anchor on Running")).enteredAtMillis
    assert(enteredAt > 0L)

    // Physical Moment 1: ProcessingCompleted -> Idle + StoppedAwaitingUnload + independent Outbox
    clock.advanceBy(2000L)
    val repProbe = testKit.createTestProbe[Either[RejectCode, Unit]]()
    hostRef ! ReportFromEquipment(eabId, epoch, TerminalReport(rawResult), repProbe.ref)
    assert(repProbe.receiveMessage(10.seconds) == Right(()))

    // Physical Moment 2: MaterialDeparted(needsPostConditioning = false) -> direct Available release BEFORE FeedbackAck (R-01)
    clock.advanceBy(1500L)
    val depAt = clock.nowMillis()
    assert(depAt >= enteredAt)
    val depProbe = testKit.createTestProbe[Either[RejectCode, OccupancyTransitionReply]]()
    hostRef ! ReportMaterialDeparted(
      MaterialDeparted(eqId, eabId, epoch, needsPostConditioning = false, depAt),
      depProbe.ref
    )
    val depReply = depProbe.receiveMessage(10.seconds).fold(e => fail(s"MaterialDeparted failed: $e"), identity)
    assert(depReply.capacityReleased)
    assert(depReply.lifecycle.phase == OccupancyPhase.Available)

    // Release area capacity strictly from MaterialDeparted(false), independent of FeedbackAck
    val relProbe = testKit.createTestProbe[Either[RejectCode, EquipmentManagerView]]()
    mgrRef ! ReleaseCapacityCommand(eabId, reconcileUnstarted = false, relProbe.ref)
    val afterRel = relProbe.receiveMessage(10.seconds).fold(e => fail(s"ReleaseCapacity failed: $e"), identity)
    assert(afterRel.usedItems == 0L)
    assert(afterRel.inFlightItems == 0L)
    assert(afterRel.queuedItems == 0L)
    assert(afterRel.waitRatePct == 0)

    // Communication-layer FeedbackAck arrives AFTER physical release and NEVER alters OccupancyPhase
    hostRef ! GetHostSnapshot(hostSnapProbe.ref)
    val snapBeforeAck = hostSnapProbe.receiveMessage(10.seconds)
    assert(snapBeforeAck.pendingOutboxIds.size == 1)
    val fbId = snapBeforeAck.pendingOutboxIds.head
    val ackProbe = testKit.createTestProbe[Either[RejectCode, Unit]]()
    hostRef ! ReceiveFeedbackAck(FeedbackAck(pbId, fbId), ackProbe.ref)
    assert(ackProbe.receiveMessage(10.seconds) == Right(()))

    hostRef ! GetHostSnapshot(hostSnapProbe.ref)
    val snapAfterAck = hostSnapProbe.receiveMessage(10.seconds)
    assert(snapAfterAck.pendingOutboxIds.isEmpty)
    assert(snapAfterAck.occupancyPhase == OccupancyPhase.Available)
    assert(snapAfterAck.provenanceAnchor.flatMap(_.departedAtMillis) == Some(depAt))
    (eabId, depAt)
  }

  test(
    "Bank 6-Area Salary Deposit E2E via PipelineFlowFacade -> 5 real Akka Persistence actors -> MonarchReadSideBootstrap Play HTTP/SSE + P0/5-anchor audit + REPLAY fixture"
  ) {
    val (tmpDir, jdbcUrl) = newTempH2JdbcUrl("monarch-w2b2-bank6-")
    assert(initAllH2Tables(jdbcUrl) == Right(()))

    val clock = new SteppingClock(BaseTs)
    val (signer, pubEntry) =
      JcaAsymmetricProof.generateEcdsaP256("cp-bank-6area", "k-bank-1").fold(e => fail(s"$e"), identity)
    val verifier = new KeyRingProofVerifier("cp-bank-6area", Vector(pubEntry))

    val woId = WorkOrderId("wo-bank-salary-202612")
    val origLotId = OriginalLotId("lot-salary-orig-01")
    val lotId = LotId("lot-salary-01")
    val nodeIds = StageNames.map(NodeId.apply)
    val areaIds = StageNames.map(s => AreaId(s"area-$s"))
    val eqIds = StageNames.zipWithIndex.map { case (s, idx) => EquipmentId(s"unit-$idx-$s") }

    val areaCap =
      Capacity
        .create(maxItems = 5000L, maxBytes = 1024L * 1024L, maxBatchItems = 200L, maxConcurrentBatches = 20)
        .fold(e => fail(s"$e"), identity)
    val bankConwip =
      WorkOrderConwipLimit
        .create(maxInFlightItems = 2000L, maxInFlightBytes = Some(1024L * 1024L))
        .fold(e => fail(s"$e"), identity)
    val preSlice = PipelineSlicingStrategy.PreSliceToAreaBatch.create(200L).fold(e => fail(s"$e"), identity)

    // --- Part 1: Assemble strictly via PipelineFlowFacade & verify pass-through + capability bounds ---
    val passThroughClassifierCalled = new AtomicBoolean(false)
    val decisionClassifier = makeDecisionClassifier
    val ptClassifier = makePassThroughClassifier(passThroughClassifierCalled)
    val behaviors = StageNames.map(makeBankBehavior)
    val codecs = StageNames.map(s => new E2eWholeBatchCodec(s"bank.salary.$s"))

    assert(behaviors.head.capabilities == Set(LifecycleCommandKind.Prepare, LifecycleCommandKind.Start))
    assert(
      Await.result(behaviors.head.pause(), 2.seconds) ==
        Left(RejectCode(RejectDisposition.Harmless, "CAPABILITY_NOT_SUPPORTED:Pause"))
    )
    assert(
      Await.result(behaviors.head.abort(), 2.seconds) ==
        Left(RejectCode(RejectDisposition.Harmless, "CAPABILITY_NOT_SUPPORTED:Abort"))
    )

    val handles = nodeIds.indices.map { i =>
      val isDecision = i != 1 // step-2-sftp-upload is pass-through
      val reversible = i != 4 // step-5-fund-release is irreversible
      val cats =
        if (isDecision) decisionClassifier.declaredCategories
        else ptClassifier.declaredCategories
      TypedNodeHandle[WholeBatchInput[String], String](nodeIds(i), areaIds(i), cats, codecs(i), isDecision, reversible)
    }.toVector

    val stepSpecs = nodeIds.indices.map { i =>
      val isDecision = i != 1
      val reversible = i != 4
      PipelineFlowFacade.PipelineStepSpec(
        nodeId = nodeIds(i),
        areaId = areaIds(i),
        behavior = Some(behaviors(i)),
        classifier = Some(if (isDecision) decisionClassifier else ptClassifier),
        payloadCodec = Some(codecs(i)),
        isDecisionPoint = isDecision,
        reversible = reversible
      )
    }.toVector

    val forwardEdges: Vector[StaticRouteGraph.EdgeBinding[String]] = (0 until 5).flatMap { i =>
      val nextHandle = handles(i + 1)
      val cat = if (i == 1) OutcomeCategory.DefaultPassThrough else OutcomeCategory.Succeeded
      Vector(
        StaticRouteGraph.EdgeBinding[String](
          nodeIds(i),
          cat,
          RouteTarget.NextHop(
            RouteEdge(
              nextHandle,
              (o, pbId) =>
                WholeBatchInput(
                  s"${o.payload}->${nextHandle.nodeId.value}",
                  BatchManifest(pbId, origLotId, lotId, o.itemCount, o.amountMinor, Vector.empty)
                )
            )
          )
        ),
        StaticRouteGraph.EdgeBinding[String](
          nodeIds(i),
          OutcomeCategory.Uncertain,
          RouteTarget.TerminalExit(SettlementClass.Uncertain)
        )
      )
    }.toVector

    val terminalEdges = Vector(
      StaticRouteGraph.EdgeBinding[String](
        nodeIds(5),
        OutcomeCategory.Succeeded,
        RouteTarget.TerminalExit(SettlementClass.Succeeded)
      ),
      StaticRouteGraph.EdgeBinding[String](
        nodeIds(5),
        OutcomeCategory.Uncertain,
        RouteTarget.TerminalExit(SettlementClass.Uncertain)
      )
    )

    val assembled0 = PipelineFlowFacade
      .assembleWorkOrder(
        PipelineFlowFacade.PipelineWorkOrderSpec(
          workOrderId = woId,
          entryNode = nodeIds(0),
          conwipLimit = bankConwip,
          areas = areaIds.map(a => PipelineFlowFacade.PipelineAreaConfig(a, areaCap)),
          steps = stepSpecs,
          edges = forwardEdges ++ terminalEdges,
          verifier = verifier,
          activationPolicy = activationPolicy,
          slicingStrategy = preSlice,
          defaultNeedsPostConditioning = false
        )
      )
      .fold(e => fail(s"PipelineFlowFacade assembly failed: $e"), identity)

    assert(!assembled0.defaultNeedsPostConditioning)
    assert(assembled0.steps.size == 6)
    assert(!assembled0.steps(nodeIds(1)).isDecisionPoint)
    assert(!assembled0.steps(nodeIds(4)).reversible)

    // Verify Hop 0 -> Hop 1 (pass-through) execution via assembled facade does NOT call classifyTerminal
    val (assembledAct, actOut) =
      assembled0.activate(ActivationRequest(ActivationKey("ak-facade-smoke"), woId, "fp-bank-v1", None))
    assert(actOut == ActivationOutcome.Created(woId, ActivationKey("ak-facade-smoke"), None))
    val facadeTok = ControlPlaneLedger()
      .issueToken(
        LotTokenScope(woId, lotId, None),
        clock.nowInstant().plusSeconds(600),
        signer,
        clock.nowInstant()
      )
      .fold(e => fail(s"$e"), _.token)
    val facadeRootTok = ExecutionTokenId("et-facade-root")
    val assembledWithLot = assembledAct
      .registerLot(lotId, origLotId, 180L, 180000L, facadeTok, facadeRootTok)
      .fold(e => fail(s"$e"), identity)
    val h0PbId = ProcessBatchId("pb-facade-hop0")
    val h0Batch = ProcessBatch[WholeBatchInput[String], String](
      h0PbId,
      woId,
      origLotId,
      lotId,
      areaIds(0),
      WholeBatchInput("reserve-wave", BatchManifest(h0PbId, origLotId, lotId, 180L, 180000L, Vector.empty))
    )
    val (afterAdmit0, eab0) = assembledWithLot
      .admitBatch(nodeIds(0), eqIds(0), h0Batch, 512L, GroupKey("grp-pt"), facadeTok, clock.nowInstant(), facadeRootTok)
      .fold(e => fail(s"$e"), identity)
    val (afterExec0, out0) = Await
      .result(
        afterAdmit0.executeStep(nodeIds(0), eqIds(0), eab0, facadeTok, clock.nowInstant(), _ => "RES_OK"),
        5.seconds
      )
      .fold(e => fail(s"$e"), identity)
    val fb0 = out0 match {
      case StepExecutionOutcome.Executed(msg, _, _) => msg
      case other => fail(s"Expected Executed at hop 0, got $other")
    }
    val (afterDep0, _) = afterExec0
      .recordMaterialDeparted(
        areaIds(0),
        eqIds(0),
        MaterialDeparted(
          eqIds(0),
          eab0.equipmentAreaBatchId,
          afterExec0.occupancyOf(eqIds(0)).taskRunEpoch,
          false,
          clock.nowMillis() + 10L
        )
      )
      .fold(e => fail(s"$e"), identity)
    val (afterSettle0, settled0) =
      afterDep0
        .settleFeedback(lotId, fb0, _ => Right(()), clock.nowInstant().plusSeconds(1))
        .fold(e => fail(s"$e"), identity)
    assert(settled0.derivedDispatches.size == 1)
    val nextHop1 = settled0.derivedDispatches.head
    assert(nextHop1.targetNode == nodeIds(1))
    val hop1Decoded = handles(1).codec
      .decode(nextHop1.dispatch.encodePayload.fold(e => fail(s"$e"), identity))
      .fold(e => fail(s"$e"), identity)
    val ptBatch = ProcessBatch[WholeBatchInput[String], String](
      nextHop1.dispatch.batch.processBatchId,
      woId,
      origLotId,
      lotId,
      nextHop1.targetAreaId,
      hop1Decoded
    )
    val (assembledAdmitted, ptEab) = afterSettle0
      .admitBatch(
        nodeIds(1),
        eqIds(1),
        ptBatch,
        512L,
        GroupKey("grp-pt"),
        facadeTok,
        clock.nowInstant().plusSeconds(2),
        nextHop1.executionTokenId
      )
      .fold(e => fail(s"$e"), identity)
    val (_, ptOutcome) = Await
      .result(
        assembledAdmitted.executeStep(
          nodeIds(1),
          eqIds(1),
          ptEab,
          facadeTok,
          clock.nowInstant().plusSeconds(2),
          _ => "SFTP_OK",
          passThroughPayload = Some("SFTP_UPLOADED")
        ),
        5.seconds
      )
      .fold(e => fail(s"$e"), identity)
    ptOutcome match {
      case StepExecutionOutcome.Executed(fb, _, _) =>
        assert(fb.outcomes.map(_.category) == Vector(OutcomeCategory.DefaultPassThrough))
      case other =>
        fail(s"Expected Executed on pass-through step, got $other")
    }
    assert(!passThroughClassifierCalled.get(), "classifyTerminal must NEVER execute on pass-through step")

    // --- Part 2: Real 5-aggregate Akka Persistence JDBC + MonarchReadSideBootstrap (Play HTTP/SSE) ---
    val testKit = ActorTestKit(s"monarch-bank6-e2e-${UUID.randomUUID().toString}", buildH2JdbcConfig(jdbcUrl))
    val areaCapsMap = areaIds.map(_ -> areaCap).toMap
    val ds = openH2DataSource(jdbcUrl, maxPoolSize = 4)
    try {
      // Spawn ControlPlaneActor
      val cpRef = testKit.spawn(
        ControlPlaneActor(
          ReadSideConstants.ControlPlaneSingletonId,
          signer,
          makeControlPlaneSettings(),
          ControlPlaneCallbacks(),
          () => clock.nowInstant()
        ),
        "cp-bank6"
      )
      val adminCtx = ControlActorContext("op-bank-admin", ControlPlaneRole.ControlAdmin, "bank-6area-shift-init")
      val opsCtx = ControlActorContext("op-bank-ops", ControlPlaneRole.ControlOperator, "bank-6area-governance")

      // Spawn all 6 EquipmentManagers & 6 EquipmentHosts from the PipelineFlowFacade registered steps
      val mgrRefs = areaIds.indices.map { i =>
        val mgrSettings = EquipmentManagerSettings
          .create(areaCap, GroupingPolicy.WithinWorkOrder(), 1, 2.seconds, 200.millis, 100, 2)
          .fold(e => fail(s"$e"), identity)
        testKit.spawn(
          EquipmentManager[WholeBatchInput[String], String](
            areaIds(i),
            mgrSettings,
            verifier,
            clock = () => clock.nowInstant()
          ),
          s"mgr-bank6-$i"
        )
      }.toVector

      val hostRefs = nodeIds.indices.map { i =>
        val step = assembled0.steps(nodeIds(i))
        testKit.spawn(
          EquipmentHost[WholeBatchInput[String], String](
            eqIds(i),
            areaIds(i),
            step.behavior,
            step.payloadCodec,
            new E2eStringCodec(s"bank.fb.$i"),
            verifier,
            makeHostSettings(),
            clock = () => clock.nowInstant()
          ),
          s"host-bank6-$i"
        )
      }.toVector

      // Register active hosts inside each manager (Reading B)
      areaIds.indices.foreach { i =>
        val p = testKit.createTestProbe[EquipmentManagerView]()
        mgrRefs(i) ! RegisterActiveHostCommand(eqIds(i), hostRefs(i), p.ref)
        assert(p.receiveMessage(10.seconds).areaId == areaIds(i))
      }

      // 1. ControlPlane rotation across all 6 areas -> Area sync + Host sync -> RotationCommitted
      val rotProbe = testKit.createTestProbe[Either[RejectCode, UpdateAuthoritativeGeneration]]()
      cpRef ! InitiateRotationCommand(RotationScope.SystemScope, areaIds.toSet, None, adminCtx, rotProbe.ref)
      val rotCmd = rotProbe.receiveMessage(10.seconds).fold(e => fail(s"$e"), identity)
      assert(rotCmd.newGeneration == 2L)

      areaIds.indices.foreach { i =>
        val syncProbe = testKit.createTestProbe[Either[RejectCode, AreaGenerationUpdateAck]]()
        mgrRefs(i) ! SyncAreaGenerationCommand(rotCmd, syncProbe.ref)
        val mgrAck = syncProbe.receiveMessage(10.seconds).fold(e => fail(s"$e"), identity)
        assert(mgrAck.newGeneration == 2L)

        val cpAckProbe = testKit.createTestProbe[Either[RejectCode, AreaAckResult]]()
        cpRef ! RecordAreaAckCommand(areaIds(i), 2L, cpAckProbe.ref)
        val cpAck = cpAckProbe.receiveMessage(10.seconds).fold(e => fail(s"$e"), identity)
        assert(cpAck.committed == (i == areaIds.size - 1))
      }

      // Issue Lot FencingToken at committed System gen=2
      val tokProbe = testKit.createTestProbe[Either[RejectCode, IssueToken]]()
      cpRef ! IssueTokenCommand(
        LotTokenScope(woId, lotId, None),
        clock.nowInstant().plusSeconds(3600),
        opsCtx,
        tokProbe.ref
      )
      val lotToken = tokProbe.receiveMessage(10.seconds).fold(e => fail(s"$e"), _.token)
      assert(lotToken.generations.system == 2L)

      // Upsert Lot+Node scoped Breakpoint policy covering step-4-reconfirm & step-5-fund-release (never global!)
      val bpRuleId = BreakpointRuleId("bp-bank-reconfirm")
      val bpProbe = testKit.createTestProbe[Either[RejectCode, BreakpointPolicy]]()
      cpRef ! UpsertBreakpointPolicyCommand(
        bpRuleId,
        BreakpointScopeRequest.LotNodes(woId, Set(lotId), Set(nodeIds(3), nodeIds(4))),
        JudgeAttribution(JudgeId("ops-bp"), RuleVersion("v1"), ReasonCode.Breakpoint),
        opsCtx,
        bpProbe.ref
      )
      assert(bpProbe.receiveMessage(10.seconds).fold(e => fail(s"$e"), _.rules.size) == 1)

      // Start MonarchReadSideBootstrap live BEFORE write traffic (full production wiring!)
      val readSideHandle = MonarchReadSideBootstrap
        .startFromJdbc(
          system = testKit.system,
          jdbcUrl = jdbcUrl,
          username = "sa",
          password = "",
          projectionSettings = makeProjectionSettings(),
          apiConfig = makeApiConfig(),
          authenticator = authenticator,
          configuredAreaCapacities = areaCapsMap,
          clockMillis = () => clock.nowMillis()
        )
        .fold(e => fail(s"MonarchReadSideBootstrap start failed: $e"), identity)

      try {
        val port = readSideHandle.boundPort.getOrElse(fail("Expected Play AkkaHttpServer bound port"))

        // 2. WorkOrderEntity activation (T = 200 items, 200000 minor) + passive Feeder cursor advance
        val woSettings = WorkOrderSettings.create(bankConwip, activationPolicy, 100, 2).fold(e => fail(s"$e"), identity)
        val woRef = testKit.spawn(
          WorkOrderEntity(woId, woSettings, WorkOrderCallbacks(), () => clock.nowInstant()),
          "wo-bank6"
        )
        val woActProbe = testKit.createTestProbe[Either[RejectCode, WorkOrderActivationReply]]()
        woRef ! WorkOrderCommand.ActivateWorkOrderCommand(
          ActivationRequest(ActivationKey("ak-bank-202612"), woId, "fp-bank-202612", None),
          Some(bankConwip),
          Some(200L),
          Some(200000L),
          woActProbe.ref
        )
        assert(
          woActProbe.receiveMessage(10.seconds).fold(e => fail(s"$e"), _.view.phase) == ReadSideConstants.PhaseActive
        )

        val woMutProbe = testKit.createTestProbe[Either[RejectCode, WorkOrderMutationReply]]()
        val pbHop1 = ProcessBatchId("pb-bank-hop1")
        clock.advanceBy(1000L)
        woRef ! WorkOrderCommand.AdvanceFeederCursorCommand(
          FeederAdvanceOutcome.Dispatched(
            pbHop1,
            FeederItemEntry("emp-batch-1", 180L, 180000L, 4096L, FeederCursor("0001", 1L)),
            upperBoundItems = 180L,
            upperBoundBytes = Some(4096L)
          ),
          woMutProbe.ref
        )
        assert(woMutProbe.receiveMessage(10.seconds).fold(e => fail(s"$e"), _.view.dispatchedItems) == 180L)

        clock.advanceBy(500L)
        woRef ! WorkOrderCommand.AdvanceFeederCursorCommand(
          FeederAdvanceOutcome.BusinessRejected(
            FeederItemEntry("emp-invalid-acct", 20L, 20000L, 512L, FeederCursor("0002", 1L)),
            CoreRejectCodes.harmless("BANK_ACCOUNT_FROZEN")
          ),
          woMutProbe.ref
        )
        assert(woMutProbe.receiveMessage(10.seconds).fold(e => fail(s"$e"), _.view.businessRejectedItems) == 20L)

        // 3. LotEntity init (180 items / 180000 minor) & execute Hops 1 -> 2 (pass-through) -> 3 (decision point)
        val rootExecTok = ExecutionTokenId("et-bank-root")
        val lotRef = testKit.spawn(
          LotEntity(origLotId, lotId, woId, makeLotSettings(), verifier, LotCallbacks(), () => clock.nowInstant()),
          "lot-bank6"
        )
        val lotProbe = testKit.createTestProbe[Either[RejectCode, LotMutationReply]]()
        lotRef ! LotCommand.InitializeLotCommand(
          lotId,
          woId,
          180L,
          180000L,
          nodeIds(0),
          rootExecTok,
          lotToken,
          replyTo = lotProbe.ref
        )
        assert(lotProbe.receiveMessage(10.seconds).fold(e => fail(s"$e"), _.emittedEvents) == Vector("LotInitialized"))

        // Hop 1: step-1-reserve (decision point)
        lotRef ! LotCommand.DispatchProcessBatchCommand(
          pbHop1,
          nodeIds(0),
          rootExecTok,
          180L,
          180000L,
          isDecisionPoint = true,
          replyTo = lotProbe.ref
        )
        assert(lotProbe.receiveMessage(10.seconds).fold(e => fail(s"$e"), _.view.inFlightItems) == 180L)

        val (_, _) = runHopThroughAreaAndHost(
          testKit,
          clock,
          woId,
          origLotId,
          lotId,
          nodeIds(0),
          areaIds(0),
          eqIds(0),
          pbHop1,
          180L,
          180000L,
          4096L,
          lotToken,
          mgrRefs(0),
          hostRefs(0),
          "RESERVED_OK"
        )

        // Settle Hop 1 -> forward to Hop 2 (step-2-sftp-upload, pass-through)
        val pbHop2 = ProcessBatchId("pb-bank-hop2")
        clock.advanceBy(1000L)
        val hop1SettledAt = clock.nowMillis()
        lotRef ! LotCommand.SettleFeedbackCommand(
          FeedbackId("fb-bank-hop1"),
          pbHop1,
          nodeIds(0),
          180L,
          180000L,
          SettlementClass.Succeeded,
          isTerminalSettlement = false,
          isDecisionPointNode = true,
          nextHopNodeId = Some(nodeIds(1)),
          nextHopExecutionTokenId = Some(rootExecTok),
          nextHopProcessBatchId = Some(pbHop2),
          replyTo = lotProbe.ref
        )
        assert(lotProbe.receiveMessage(10.seconds).fold(e => fail(s"$e"), _.view.inFlightItems) == 180L)

        // Hop 2: step-2-sftp-upload (pass-through)
        val (_, _) = runHopThroughAreaAndHost(
          testKit,
          clock,
          woId,
          origLotId,
          lotId,
          nodeIds(1),
          areaIds(1),
          eqIds(1),
          pbHop2,
          180L,
          180000L,
          4096L,
          lotToken,
          mgrRefs(1),
          hostRefs(1),
          "UPLOADED_OK"
        )

        // Settle Hop 2 -> forward to Hop 3 (step-3-response-poll-parse, decision point)
        val pbHop3 = ProcessBatchId("pb-bank-hop3")
        clock.advanceBy(1000L)
        lotRef ! LotCommand.SettleFeedbackCommand(
          FeedbackId("fb-bank-hop2"),
          pbHop2,
          nodeIds(1),
          180L,
          180000L,
          SettlementClass.Succeeded,
          isTerminalSettlement = false,
          isDecisionPointNode = false,
          nextHopNodeId = Some(nodeIds(2)),
          nextHopExecutionTokenId = Some(rootExecTok),
          nextHopProcessBatchId = Some(pbHop3),
          replyTo = lotProbe.ref
        )
        assert(lotProbe.receiveMessage(10.seconds).fold(e => fail(s"$e"), _.view.inFlightItems) == 180L)

        // Conserved Split (2 sibling branches: 90 + 90 = 180) + non-conserved Fork side-branch (countsTowardConservation = false)
        val forkId = ForkId("fork-bank-split")
        val splitBranchA = BranchId("br-bank-split-a")
        val splitBranchB = BranchId("br-bank-split-b")
        val rootBranchId = BranchId(s"br-${origLotId.value}-root")
        clock.advanceBy(500L)
        lotRef ! LotCommand.RecordTopologyEdgeCommand(
          TopologyEdgeRequest.Split(
            parentBranchId = rootBranchId,
            childBranchIds = Vector(splitBranchA, splitBranchB),
            forkId = forkId,
            itemCount = 180L,
            amountMinor = 180000L,
            countsTowardConservation = true,
            addedBranches = 1L,
            conservationPreserved = true
          ),
          lotProbe.ref
        )
        assert(lotProbe.receiveMessage(10.seconds).fold(e => fail(s"$e"), _.emittedEvents) == Vector("LotSplit"))

        clock.advanceBy(500L)
        lotRef ! LotCommand.RecordTopologyEdgeCommand(
          TopologyEdgeRequest.JoinWait(forkId, Vector(splitBranchA), conservationPreserved = true),
          lotProbe.ref
        )
        assert(
          lotProbe.receiveMessage(10.seconds).fold(e => fail(s"$e"), _.emittedEvents) == Vector("LotJoinWaitRecorded")
        )

        // Hop 3: step-3-response-poll-parse (decision point)
        val (_, _) = runHopThroughAreaAndHost(
          testKit,
          clock,
          woId,
          origLotId,
          lotId,
          nodeIds(2),
          areaIds(2),
          eqIds(2),
          pbHop3,
          180L,
          180000L,
          4096L,
          lotToken,
          mgrRefs(2),
          hostRefs(2),
          "POLL_PARSED_OK"
        )

        // Settle Hop 3 -> hits single-step breakpoint at step-4-reconfirm!
        // Zero ProcessBatch created, zero area capacity in area-step-4-reconfirm, CONWIP shifts 180 inFlight -> 180 pendingBreakpoint
        val bpHoldId = HoldId("hold-bp-step4")
        clock.advanceBy(1000L)
        lotRef ! LotCommand.SettleFeedbackCommand(
          FeedbackId("fb-bank-hop3"),
          pbHop3,
          nodeIds(2),
          180L,
          180000L,
          SettlementClass.Succeeded,
          isTerminalSettlement = false,
          isDecisionPointNode = true,
          nextHopNodeId = Some(nodeIds(3)),
          nextHopExecutionTokenId = Some(rootExecTok),
          nextHopProcessBatchId = None,
          nextHopBreakpointRuleIds = Vector(bpRuleId),
          nextHopBreakpointHoldId = Some(bpHoldId),
          replyTo = lotProbe.ref
        )
        val parkedView = lotProbe.receiveMessage(10.seconds).fold(e => fail(s"$e"), _.view)
        assert(parkedView.inFlightItems == 0L)
        assert(parkedView.pendingBreakpointItems == 180L)
        assert(parkedView.breakpointHoldsCount == 1L)

        // Sync WorkOrder CONWIP: inFlight -180, pendingBreakpoint +180 (activeWip stays 180!)
        woRef ! WorkOrderCommand.UpdateConwipCommand(
          countsTowardConservation = true,
          deltaInFlightItems = -180L,
          deltaUncertainHeldItems = 0L,
          deltaPendingBreakpointItems = 180L,
          deltaCompletedItems = 0L,
          deltaFailedItems = 0L,
          deltaInFlightAmountMinor = -180000L,
          deltaPendingBreakpointAmountMinor = 180000L,
          replyTo = woMutProbe.ref
        )
        val woParked = woMutProbe.receiveMessage(10.seconds).fold(e => fail(s"$e"), _.view)
        assert(woParked.inFlightItems == 0L)
        assert(woParked.pendingBreakpointItems == 180L)
        assert(woParked.activeWipItems == 180L)

        // Verify via live Play HTTP WHILE PARKED that area-step-4-reconfirm has 0 occupancy & WO CONWIP = 180!
        val parkedProjected = pollUntil(System.nanoTime() + 15.seconds.toNanos) {
          val resp = httpGet(port, s"/monitor/lots/${origLotId.value}")
          if (resp.statusCode() != 200) false
          else
            decode[LotDetailResponse](resp.body()) match {
              case Right(d) => d.lot.pendingBreakpointItems == 180L && d.lot.activeProcessBatches.isEmpty
              case Left(_) => false
            }
        }
        assert(parkedProjected, "Expected parked breakpoint state to project to Play HTTP API")

        val area4Parked =
          decode[AreaDetailResponse](httpGet(port, s"/monitor/areas/${areaIds(3).value}").body())
            .fold(e => fail(s"$e"), identity)
        assert(area4Parked.area.allocatedItems == 0L)
        assert(area4Parked.area.queuedItems == 0L)
        assert(area4Parked.area.inFlightItems == 0L)
        assert(area4Parked.waitRatePct == 0)

        // Multi-Hold orthogonal check: add business hold alongside breakpoint hold
        val bizHoldId = HoldId("hold-biz-compliance")
        clock.advanceBy(1000L)
        lotRef ! LotCommand.ApplyHoldCommand(
          lotId,
          bizHoldId,
          ReasonCode("COMPLIANCE_CHECK"),
          JudgeAttribution(JudgeId("compliance"), RuleVersion("v2"), ReasonCode("COMPLIANCE_CHECK")),
          lotProbe.ref
        )
        assert(lotProbe.receiveMessage(10.seconds).fold(e => fail(s"$e"), _.view.activeHoldsCount) == 2L)

        // Release breakpoint hold -> ONLY breakpoint hold clears, business hold stays & Lot stays non-runnable!
        clock.advanceBy(1000L)
        lotRef ! LotCommand.ReleaseBreakpointHoldCommand(
          lotId,
          bpHoldId,
          stepToNextOutcome = false,
          expectedPendingItems = Some(180L),
          expectedPendingAmountMinor = Some(180000L),
          replyTo = lotProbe.ref
        )
        val afterBpRelease = lotProbe.receiveMessage(10.seconds).fold(e => fail(s"$e"), _.view)
        assert(afterBpRelease.breakpointHoldsCount == 0L)
        assert(afterBpRelease.activeHoldsCount == 1L)
        assert(afterBpRelease.pendingBreakpointItems == 180L)

        // Release business hold -> Lot becomes runnable & automatically drains parked step-4-reconfirm dispatch!
        clock.advanceBy(1000L)
        lotRef ! LotCommand.ReleaseHoldCommand(lotId, bizHoldId, lotProbe.ref)
        val afterBizRelease = lotProbe.receiveMessage(10.seconds).fold(e => fail(s"$e"), _.view)
        assert(afterBizRelease.activeHoldsCount == 0L)
        assert(afterBizRelease.pendingBreakpointItems == 0L)
        assert(afterBizRelease.inFlightItems == 180L)

        // Sync WorkOrder CONWIP: pendingBreakpoint -180, inFlight +180
        woRef ! WorkOrderCommand.UpdateConwipCommand(
          countsTowardConservation = true,
          deltaInFlightItems = 180L,
          deltaUncertainHeldItems = 0L,
          deltaPendingBreakpointItems = -180L,
          deltaCompletedItems = 0L,
          deltaFailedItems = 0L,
          deltaInFlightAmountMinor = 180000L,
          deltaPendingBreakpointAmountMinor = -180000L,
          replyTo = woMutProbe.ref
        )
        assert(woMutProbe.receiveMessage(10.seconds).fold(e => fail(s"$e"), _.view.inFlightItems) == 180L)

        // Discover drained ProcessBatchId for Hop 4 via Play read-side (or deterministic Lot state)
        val drainedLotProjected = pollUntil(System.nanoTime() + 15.seconds.toNanos) {
          val resp = httpGet(port, s"/monitor/lots/${origLotId.value}")
          if (resp.statusCode() != 200) false
          else
            decode[LotDetailResponse](resp.body()) match {
              case Right(d) =>
                d.lot.activeProcessBatches.size == 1 && d.lot.activeProcessBatches.head.nodeId == nodeIds(3)
              case Left(_) => false
            }
        }
        assert(drainedLotProjected, "Expected drained Hop 4 ProcessBatch to project after Multi-Hold release")
        val pbHop4 = decode[LotDetailResponse](httpGet(port, s"/monitor/lots/${origLotId.value}").body())
          .fold(e => fail(s"$e"), _.lot.activeProcessBatches.head.processBatchId)

        // Hop 4: step-4-reconfirm runs on area-step-4-reconfirm
        val (_, _) = runHopThroughAreaAndHost(
          testKit,
          clock,
          woId,
          origLotId,
          lotId,
          nodeIds(3),
          areaIds(3),
          eqIds(3),
          pbHop4,
          180L,
          180000L,
          4096L,
          lotToken,
          mgrRefs(3),
          hostRefs(3),
          "RECONFIRMED_OK"
        )

        // Settle Hop 4 -> park at step-5-fund-release breakpoint for audited manual disposition test!
        val bpHoldId2 = HoldId("hold-bp-step5")
        clock.advanceBy(1000L)
        lotRef ! LotCommand.SettleFeedbackCommand(
          FeedbackId("fb-bank-hop4"),
          pbHop4,
          nodeIds(3),
          180L,
          180000L,
          SettlementClass.Succeeded,
          isTerminalSettlement = false,
          isDecisionPointNode = true,
          nextHopNodeId = Some(nodeIds(4)),
          nextHopExecutionTokenId = Some(rootExecTok),
          nextHopProcessBatchId = None,
          nextHopBreakpointRuleIds = Vector(bpRuleId),
          nextHopBreakpointHoldId = Some(bpHoldId2),
          replyTo = lotProbe.ref
        )
        val parkedHop5 = lotProbe.receiveMessage(10.seconds).fold(e => fail(s"$e"), _.view)
        assert(parkedHop5.pendingBreakpointItems == 180L)
        assert(parkedHop5.breakpointHoldsCount == 1L)

        woRef ! WorkOrderCommand.UpdateConwipCommand(
          countsTowardConservation = true,
          deltaInFlightItems = -180L,
          deltaUncertainHeldItems = 0L,
          deltaPendingBreakpointItems = 180L,
          deltaCompletedItems = 0L,
          deltaFailedItems = 0L,
          deltaInFlightAmountMinor = -180000L,
          deltaPendingBreakpointAmountMinor = 180000L,
          replyTo = woMutProbe.ref
        )
        assert(woMutProbe.receiveMessage(10.seconds).fold(e => fail(s"$e"), _.view.pendingBreakpointItems) == 180L)

        // Manual Breakpoint Disposition: audited confirmation into irreversible step-5-fund-release without inflating historyVisitCount
        val pbHop5 = ProcessBatchId("pb-bank-hop5")
        val visitsBeforeDisposition = parkedHop5.historyVisitCount
        clock.advanceBy(1000L)
        lotRef ! LotCommand.ApplyBreakpointDispositionCommand(
          lotId = lotId,
          holdId = bpHoldId2,
          attribution = JudgeAttribution(JudgeId("op-bank-ops"), RuleVersion("manual-v1"), ReasonCode("MANUAL_ROUTE")),
          pendingItems = 180L,
          pendingAmountMinor = 180000L,
          countsTowardConservation = true,
          isTerminalOutcome = false,
          targetNodeId = Some(nodeIds(4)),
          targetProcessBatchId = Some(pbHop5),
          replyTo = lotProbe.ref
        )
        val afterDisp = lotProbe.receiveMessage(10.seconds).fold(e => fail(s"$e"), _.view)
        assert(afterDisp.pendingBreakpointItems == 0L)
        assert(afterDisp.inFlightItems == 180L)
        assert(afterDisp.historyVisitCount == visitsBeforeDisposition)

        // Sync WorkOrder CONWIP: pendingBreakpoint -180, inFlight +180
        woRef ! WorkOrderCommand.UpdateConwipCommand(
          countsTowardConservation = true,
          deltaInFlightItems = 180L,
          deltaUncertainHeldItems = 0L,
          deltaPendingBreakpointItems = -180L,
          deltaCompletedItems = 0L,
          deltaFailedItems = 0L,
          deltaInFlightAmountMinor = 180000L,
          deltaPendingBreakpointAmountMinor = -180000L,
          replyTo = woMutProbe.ref
        )
        assert(woMutProbe.receiveMessage(10.seconds).fold(e => fail(s"$e"), _.view.inFlightItems) == 180L)

        // Hop 5: step-5-fund-release (irreversible area!)
        val (_, _) = runHopThroughAreaAndHost(
          testKit,
          clock,
          woId,
          origLotId,
          lotId,
          nodeIds(4),
          areaIds(4),
          eqIds(4),
          pbHop5,
          180L,
          180000L,
          4096L,
          lotToken,
          mgrRefs(4),
          hostRefs(4),
          "FUND_RELEASED_OK"
        )

        // Settle Hop 5 -> forward to Hop 6 (step-6-notify)
        val pbHop6 = ProcessBatchId("pb-bank-hop6")
        clock.advanceBy(1000L)
        lotRef ! LotCommand.SettleFeedbackCommand(
          FeedbackId("fb-bank-hop5"),
          pbHop5,
          nodeIds(4),
          180L,
          180000L,
          SettlementClass.Succeeded,
          isTerminalSettlement = false,
          isDecisionPointNode = true,
          nextHopNodeId = Some(nodeIds(5)),
          nextHopExecutionTokenId = Some(rootExecTok),
          nextHopProcessBatchId = Some(pbHop6),
          replyTo = lotProbe.ref
        )
        assert(lotProbe.receiveMessage(10.seconds).fold(e => fail(s"$e"), _.view.inFlightItems) == 180L)

        // Hop 6: step-6-notify
        val (_, _) = runHopThroughAreaAndHost(
          testKit,
          clock,
          woId,
          origLotId,
          lotId,
          nodeIds(5),
          areaIds(5),
          eqIds(5),
          pbHop6,
          180L,
          180000L,
          4096L,
          lotToken,
          mgrRefs(5),
          hostRefs(5),
          "NOTIFY_SENT_OK"
        )

        // Second sibling arrives at join barrier (waitingJoinCount == activeBranchCount == 2, F-11)
        val joinedBranchId = BranchId("br-bank-joined")
        clock.advanceBy(500L)
        lotRef ! LotCommand.RecordTopologyEdgeCommand(
          TopologyEdgeRequest.JoinWait(forkId, Vector(splitBranchB), conservationPreserved = true),
          lotProbe.ref
        )
        assert(
          lotProbe.receiveMessage(10.seconds).fold(e => fail(s"$e"), _.emittedEvents) == Vector("LotJoinWaitRecorded")
        )

        // Conserved Join merges both sibling branches back into joinedBranchId (180 items)
        clock.advanceBy(500L)
        lotRef ! LotCommand.RecordTopologyEdgeCommand(
          TopologyEdgeRequest.Join(
            sourceBranchIds = Vector(splitBranchA, splitBranchB),
            targetBranchId = joinedBranchId,
            conservedItems = 180L,
            conservedAmountMinor = 180000L,
            conservationPreserved = true
          ),
          lotProbe.ref
        )
        assert(lotProbe.receiveMessage(10.seconds).fold(e => fail(s"$e"), _.emittedEvents) == Vector("LotJoined"))

        // Parallel non-conserved Fork side-branch (countsTowardConservation = false) + live CONWIP exclusion check!
        val sideBranchId = BranchId("br-bank-audit-side")
        clock.advanceBy(500L)
        lotRef ! LotCommand.RecordTopologyEdgeCommand(
          TopologyEdgeRequest.Split(
            parentBranchId = joinedBranchId,
            childBranchIds = Vector(sideBranchId),
            forkId = ForkId("fork-bank-audit-side"),
            itemCount = 180L,
            amountMinor = 180000L,
            countsTowardConservation = false,
            addedBranches = 1L,
            conservationPreserved = true
          ),
          lotProbe.ref
        )
        assert(lotProbe.receiveMessage(10.seconds).fold(e => fail(s"$e"), _.emittedEvents) == Vector("LotSplit"))

        // Exercise live WorkOrderEntity UpdateConwipCommand(countsTowardConservation = false): MUST NOT double-count!
        woRef ! WorkOrderCommand.UpdateConwipCommand(
          countsTowardConservation = false,
          deltaInFlightItems = 180L,
          deltaUncertainHeldItems = 0L,
          deltaPendingBreakpointItems = 0L,
          deltaCompletedItems = 0L,
          deltaFailedItems = 0L,
          deltaInFlightAmountMinor = 180000L,
          replyTo = woMutProbe.ref
        )
        val woAfterSideBranch = woMutProbe.receiveMessage(10.seconds).fold(e => fail(s"$e"), _.view)
        assert(woAfterSideBranch.inFlightItems == 180L)
        assert(woAfterSideBranch.activeWipItems == 180L)

        // Final terminal settlement of Hop 6 -> Lot Terminal (completed=180, inFlight=0)
        clock.advanceBy(1000L)
        lotRef ! LotCommand.SettleFeedbackCommand(
          FeedbackId("fb-bank-hop6"),
          pbHop6,
          nodeIds(5),
          180L,
          180000L,
          SettlementClass.Succeeded,
          isTerminalSettlement = true,
          isDecisionPointNode = true,
          replyTo = lotProbe.ref
        )
        val terminalLot = lotProbe.receiveMessage(10.seconds).fold(e => fail(s"$e"), _.view)
        assert(terminalLot.lotPhase == ReadSideConstants.PhaseTerminal)
        assert(terminalLot.completedItems == 180L)
        assert(terminalLot.inFlightItems == 0L)

        // Sync WorkOrder final completion & transition to Terminal
        woRef ! WorkOrderCommand.UpdateConwipCommand(
          countsTowardConservation = true,
          deltaInFlightItems = -180L,
          deltaUncertainHeldItems = 0L,
          deltaPendingBreakpointItems = 0L,
          deltaCompletedItems = 180L,
          deltaFailedItems = 0L,
          deltaInFlightAmountMinor = -180000L,
          deltaCompletedAmountMinor = 180000L,
          deltaActiveWipBytes = -4096L,
          replyTo = woMutProbe.ref
        )
        assert(woMutProbe.receiveMessage(10.seconds).fold(e => fail(s"$e"), _.view.completedItems) == 180L)

        woRef ! WorkOrderCommand.TransitionPhaseCommand(
          WorkOrderPhaseTarget.ToTerminal("receipt-bank-202612"),
          woMutProbe.ref
        )
        assert(
          woMutProbe.receiveMessage(10.seconds).fold(e => fail(s"$e"), _.view.phase) == ReadSideConstants.PhaseTerminal
        )

        // --- Part 3: Wait for projection catch-up & assert exact full values across ALL Play /monitor/* APIs ---
        val expectedTaggedRows = queryTaggedJournalRowCount(ds)
        assert(expectedTaggedRows >= 40)
        val caughtUp = pollUntil(System.nanoTime() + 20.seconds.toNanos) {
          val hResp = httpGet(port, "/monitor/health")
          if (hResp.statusCode() != 200) false
          else
            decode[MonitorHealthResponse](hResp.body()) match {
              case Right(h) =>
                val woResp = httpGet(port, s"/monitor/work-orders/${woId.value}")
                if (woResp.statusCode() != 200) false
                else
                  decode[WorkOrderDetailResponse](woResp.body()) match {
                    case Right(w) =>
                      h.projectedSeq >= expectedTaggedRows.toLong &&
                      w.workOrder.phase == ReadSideConstants.PhaseTerminal &&
                      w.workOrder.completedItems == 180L
                    case Left(_) => false
                  }
              case Left(_) => false
            }
        }
        assert(caughtUp, "Expected MonarchReadSideBootstrap projection to catch up to terminal Bank 6-Area state")

        // /monitor/health exact full assertions
        val health =
          decode[MonitorHealthResponse](httpGet(port, "/monitor/health").body()).fold(e => fail(s"$e"), identity)
        assert(health.projectionPhase == ProjectionLifecycle.RunningPhaseName)
        assert(health.projectionHealth == ReadSideApiConstants.HealthHealthy)
        assert(health.invariantStatus == ReadSideApiConstants.InvariantStatusPass)
        assert(health.dataSourceMode == ReadSideApiConstants.DataSourceModeLive)
        assert(health.violationCount == 0)

        // /monitor/work-orders/{id} exact I-1 conservation & I-2 CONWIP assertions
        val woDetail = decode[WorkOrderDetailResponse](httpGet(port, s"/monitor/work-orders/${woId.value}").body())
          .fold(e => fail(s"$e"), identity)
        val wov = woDetail.workOrder
        assert(wov.totalRegisteredItems == 200L)
        assert(wov.scannedItems == 200L)
        assert(wov.unscannedItems == 0L)
        assert(wov.dispatchedItems == 180L)
        assert(wov.businessRejectedItems == 20L)
        assert(wov.completedItems == 180L)
        assert(wov.failedItems == 0L)
        assert(wov.uncertainHeldItems == 0L)
        assert(wov.inFlightItems == 0L)
        assert(wov.pendingBreakpointItems == 0L)
        assert(wov.conservationDeltaItems == 0L)
        assert(wov.conservationDeltaAmountMinor == 0L)
        assert(wov.conwipActiveWipItems == 0L)
        assert(wov.conwipActiveWipBytes == 0L)
        assert(wov.phase == ReadSideConstants.PhaseTerminal)

        // /monitor/lots/{id} exact Lot 3-number conservation + Must-Fix 4 & Must-Fix 6 assertions
        val lotDetail = decode[LotDetailResponse](httpGet(port, s"/monitor/lots/${origLotId.value}").body())
          .fold(e => fail(s"$e"), identity)
        val lv = lotDetail.lot
        assert(lv.totalItems == 180L)
        assert(lv.totalAmountMinor == 180000L)
        assert(lv.completedItems == 180L)
        assert(lv.completedAmountMinor == 180000L)
        assert(lv.inFlightItems == 0L)
        assert(lv.pendingBreakpointItems == 0L)
        assert(lv.activeProcessBatches.isEmpty)
        assert(lv.pendingBreakpoints.isEmpty)
        assert(lv.isRunnable)
        assert(lv.historySummary(nodeIds(0)).lastExitedAtMillis == hop1SettledAt)
        assert(lv.historySummary(nodeIds(0)).visitCount == 1L)

        // Must-Fix 6: HistorySummary timestamps strictly match TimelineView occurredAtMillis!
        val tlResp = decode[TimelineQueryResponse](
          httpGet(port, s"/monitor/timeline?correlationId=${woId.value}&limit=500").body()
        ).fold(e => fail(s"$e"), identity)
        val hop1TimelineMatches = tlResp.entries.filter(e =>
          e.eventType == P0EventRegistry.LotFeedbackSettled && e.occurredAtMillis == hop1SettledAt
        )
        assert(hop1TimelineMatches.size == 1)

        // /monitor/lots/{id}/branches exact I-10 split/join assertions
        val brResp = decode[LotBranchesResponse](httpGet(port, s"/monitor/lots/${origLotId.value}/branches").body())
          .fold(e => fail(s"$e"), identity)
        assert(
          brResp.edges.map(_.edgeKind) == Vector(
            SplitMergeEdgeKind.Split,
            SplitMergeEdgeKind.JoinWait,
            SplitMergeEdgeKind.JoinWait,
            SplitMergeEdgeKind.Join,
            SplitMergeEdgeKind.Split
          )
        )
        assert(brResp.branches.exists(b => b.branchId == sideBranchId && !b.countsTowardConservation))
        val conservedBranches = brResp.branches.filter(_.countsTowardConservation)
        val liveSum = conservedBranches.filter(_.isLiveStatus).map(_.itemCount).sum
        val termSum = conservedBranches.filter(_.isTerminalStatus).map(_.itemCount).sum
        assert(liveSum + termSum == 180L)

        // All 6 /monitor/areas/{id} exact capacity, WAIT RATE, BATCH QTY & non-vacuous DEV single-source assertions
        areaIds.indices.foreach { i =>
          val areaDetail = decode[AreaDetailResponse](httpGet(port, s"/monitor/areas/${areaIds(i).value}").body())
            .fold(e => fail(s"$e"), identity)
          assert(areaDetail.area.allocatedItems == areaDetail.area.inFlightItems + areaDetail.area.queuedItems)
          assert(areaDetail.area.allocatedItems == 0L)
          assert(areaDetail.waitRatePct == 0)
          assert(areaDetail.queuedBatches.map(_.itemCount).sum == areaDetail.area.queuedItems)
          assert(areaDetail.totalUnits == 1)
          assert(areaDetail.availableUnits == 1)
          assert(areaDetail.busyUnits == 0)
          assert(areaDetail.totalUnits == areaDetail.availableUnits + areaDetail.busyUnits)
          assert(areaDetail.alertUnits == 0)
        }

        // /monitor/control-plane exact generation & breakpoint rule assertions
        val cpDetail = decode[ControlPlaneDetailResponse](httpGet(port, "/monitor/control-plane").body())
          .fold(e => fail(s"$e"), identity)
        assert(cpDetail.controlPlane.systemGeneration == 2L)
        assert(cpDetail.controlPlane.activeBarrier.isEmpty)
        assert(cpDetail.controlPlane.breakpointRules.map(_.ruleId) == Vector(bpRuleId))
        assert(cpDetail.controlPlane.issuedTokenAudits.size == 1)

        // /monitor/violations == 0
        val vioResp = decode[ViolationsQueryResponse](httpGet(port, "/monitor/violations").body())
          .fold(e => fail(s"$e"), identity)
        assert(vioResp.violations.isEmpty)

        // --- Part 4: Full P0 63-event registry + Protobuf serializer + 5 provenance anchors audit ---
        val audit = auditPersistedJournal(testKit.system, ds).fold(err => fail(err), identity)
        assert(audit.totalTaggedRows == expectedTaggedRows)
        assert(audit.closedProvenanceCycles == 6) // ALL 6 areas executed real host cycles & closed departure anchors!
        assert(audit.serializerIds == RegisteredProtobufSerializerIds)
        assert(audit.distinctEventTypes.contains(P0EventRegistry.WoWorkOrderActivated))
        assert(audit.distinctEventTypes.contains(P0EventRegistry.WoFeederCursorAdvanced))
        assert(audit.distinctEventTypes.contains(P0EventRegistry.WoWorkOrderConwipUpdated))
        assert(audit.distinctEventTypes.contains(P0EventRegistry.LotBreakpointDispatchParked))
        assert(audit.distinctEventTypes.contains(P0EventRegistry.LotBreakpointDispositionApplied))
        assert(audit.distinctEventTypes.contains(P0EventRegistry.LotSplit))
        assert(audit.distinctEventTypes.contains(P0EventRegistry.LotJoined))
        assert(audit.distinctEventTypes.contains(P0EventRegistry.HostMaterialDepartedRecorded))
        assert(audit.distinctEventTypes.contains(P0EventRegistry.CpRotationCommitted))

        // --- Part 5: Export isomorphic REPLAY fixture JSON & verify lossless round-trip ---
        val fixture = exportReplayFixture(
          scenarioId = "bank-6area-salary-deposit",
          port = port,
          lotIds = Vector(origLotId),
          correlationIds = Vector(woId.value),
          exportedAtMillis = clock.nowMillis()
        ).fold(err => fail(err), identity)
        val encodedJson = encode(fixture)
        val decodedFixture = decode[MonarchReplayFixture](encodedJson).fold(e => fail(s"$e"), identity)
        assert(decodedFixture == fixture)
        assert(decodedFixture.snapshot.areas.size == 6)
        assert(decodedFixture.snapshot.workOrders.map(_.conservationDeltaItems) == Vector(0L))
        assert(decodedFixture.violations.violations.isEmpty)
      } finally readSideHandle.stop()
    } finally {
      ds.close()
      testKit.shutdownTestKit()
      deleteTempDir(tmpDir)
    }
  }
}

package net.imadz.monarch.persistence.e2e

import akka.actor.testkit.typed.scaladsl.ActorTestKit
import net.imadz.monarch.domain._
import net.imadz.monarch.facade.ConstrainedFlowFacade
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
import java.util.concurrent.atomic.AtomicReference
import scala.concurrent.Future
import scala.concurrent.duration._

/** Wave 2b2-T1 Scenario 2: Fab Etch real Akka Persistence E2E strictly via `ConstrainedFlowFacade`.
  *   - Assembles constrained Fab Etch line (`etch-chamber -> metrology-inspect`) with explicit
  *     `SpatioTemporalConstraints`, `defaultNeedsPostConditioning = true`, full lifecycle capabilities, Gate-1
  *     `PreAdmissionValidator`, and `GroupingPolicy.AcrossWorkOrdersByGroupKey`.
  *   - All 5 real `EventSourcedBehavior`s persist Protobuf events into `akka-persistence-jdbc`, consumed by
  *     `MonarchReadSideBootstrap` (`MonarchJdbcProjection.exactlyOnce` + Play 2.8.19 `ReadSideServer`).
  *   - Exercises:
  *     1. Gate-1 pre-admission rejection (0 area capacity occupied)
  *     2. Gate-2 3-way `prepare` failure capacity accounting (`Retryable -> RedispatchInArea`, `Harmless ->
  *        ReleaseAndReturnSameStep`, `DangerousKeepAlive -> HoldForVerification` + `(Idle, Occupied)` +
  *        `ResolveVerificationCommand(ConfirmedNotStarted)` without polluting `heartbeatLost`)
  *     3. Cross-WorkOrder `GroupingLoad` (`I-4` / `I-10`: preserves every source `lotId`, never draws merge edge)
  *     4. Shift-handover Lock Rotation (`AreaScope`) + `LotEntity` token takeover (`I-5`)
  *     5. `Abort -> MaterialDeparted(needsPostConditioning = true) -> PostConditioningCompleted` 3-moment release +
  *        decoupled `FeedbackAck` (`R-01`)
  *     6. Single-step breakpoint (0 area occupancy, preserved CONWIP) + audited manual disposition
  *     7. Full P0 63-event registry + Protobuf serializer + 5 provenance anchors audit + isomorphic REPLAY fixture
  */
final class Wave2b2FabEtchE2eSpec extends AnyFunSuite {

  private val EtchJudgeAttr: JudgeAttribution =
    JudgeAttribution(JudgeId("fab-etch-judge"), RuleVersion("v1"), ReasonCode("ETCH_METROLOGY"))

  private val etchClassifier: Classifier[String, WholeBatchInput[String], String] =
    new Classifier[String, WholeBatchInput[String], String] {
      override val attribution: JudgeAttribution = EtchJudgeAttr
      override val declaredCategories: Set[OutcomeCategory] =
        Set(OutcomeCategory.Succeeded, OutcomeCategory.Failed, OutcomeCategory.Uncertain)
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

  private val gate1Validator: PreAdmissionValidator[WholeBatchInput[String]] =
    new PreAdmissionValidator[WholeBatchInput[String]] {
      override def validate(
          in: WholeBatchInput[String],
          areaId: AreaId,
          equipmentId: EquipmentId
      ): Either[RejectCode, Unit] =
        if (in.whole.contains("BAD_FOUP")) {
          Left(CoreRejectCodes.harmless("GATE1_FOUP_CARRIER_INVALID"))
        } else {
          Right(())
        }
    }

  private final class ProgrammableEtchBehavior(
      prepareMode: AtomicReference[Either[RejectCode, Unit]]
  ) extends ConstrainedFlowFacade.ConstrainedStepBehavior[WholeBatchInput[String], String] {

    override def prepare(in: WholeBatchInput[String]): Future[Either[RejectCode, Unit]] =
      Future.successful(prepareMode.get())

    override def start(
        in: WholeBatchInput[String],
        report: Report
    ): Future[Either[RejectCode, Option[ExternalTicketRef]]] =
      Future.successful(Right(Some(ExternalTicketRef(s"etch-run-${in.manifest.batchId.value}"))))

    override def pause(): Future[Either[RejectCode, Unit]] = Future.successful(Right(()))
    override def resume(): Future[Either[RejectCode, Unit]] = Future.successful(Right(()))
    override def gracefulStop(): Future[Either[RejectCode, Unit]] = Future.successful(Right(()))
    override def abort(): Future[Either[RejectCode, Unit]] = Future.successful(Right(()))
    override def onPassivate(): Future[Either[RejectCode, Unit]] = Future.successful(Right(()))
    override def onRecoveryCompleted(ctx: RecoveryContext[WholeBatchInput[String]]): Future[Either[RejectCode, Unit]] =
      Future.successful(Right(()))
  }

  test(
    "Fab Etch E2E via ConstrainedFlowFacade -> Gate-1/Gate-2 3-way, Shift Rotation, Abort->Unload->PostConditioning, DangerousKeepAlive, Breakpoint & Play HTTP/SSE + P0 audit"
  ) {
    val (tmpDir, jdbcUrl) = newTempH2JdbcUrl("monarch-w2b2-fab-etch-")
    assert(initAllH2Tables(jdbcUrl) == Right(()))

    val clock = new SteppingClock(BaseTs)
    val (signer, pubEntry) =
      JcaAsymmetricProof.generateEcdsaP256("cp-fab-etch", "k-fab-1").fold(e => fail(s"$e"), identity)
    val verifier = new KeyRingProofVerifier("cp-fab-etch", Vector(pubEntry))

    val woId = WorkOrderId("wo-fab-etch-line01")
    val woId2 = WorkOrderId("wo-fab-etch-line02")
    val origLotId = OriginalLotId("lot-wafer-orig-01")
    val lotId = LotId("lot-wafer-01")
    val origLotId2 = OriginalLotId("lot-wafer-orig-02")
    val lotId2 = LotId("lot-wafer-02")

    val etchNode = NodeId("node-etch-chamber")
    val inspectNode = NodeId("node-metrology-inspect")
    val etchAreaId = AreaId("area-fab-etch")
    val inspectAreaId = AreaId("area-fab-metrology")
    val etchChamber1 = EquipmentId("eq-etch-ch1")
    val etchChamber2 = EquipmentId("eq-etch-ch2")
    val inspectTool1 = EquipmentId("eq-metro-01")

    val etchCap = Capacity
      .create(maxItems = 100L, maxBytes = 65536L, maxBatchItems = 50L, maxConcurrentBatches = 4)
      .fold(e => fail(s"$e"), identity)
    val inspectCap = Capacity
      .create(maxItems = 100L, maxBytes = 65536L, maxBatchItems = 50L, maxConcurrentBatches = 4)
      .fold(e => fail(s"$e"), identity)
    val fabConwip = WorkOrderConwipLimit
      .create(maxInFlightItems = 75L, maxInFlightBytes = Some(32768L))
      .fold(e => fail(s"$e"), identity)

    val etchConstraints = ConstrainedFlowFacade.SpatioTemporalConstraints
      .create(
        capacity = etchCap,
        maxQueueTime = Some(10.minutes),
        maxDwellTime = Some(30.minutes),
        minDwellTime = Some(2.minutes)
      )
      .fold(e => fail(s"$e"), identity)
    val inspectConstraints = ConstrainedFlowFacade.SpatioTemporalConstraints
      .create(capacity = inspectCap, maxQueueTime = Some(15.minutes))
      .fold(e => fail(s"$e"), identity)

    val prepareModeRef = new AtomicReference[Either[RejectCode, Unit]](Right(()))
    val etchBehavior = new ProgrammableEtchBehavior(prepareModeRef)
    val inspectBehavior = new ProgrammableEtchBehavior(new AtomicReference[Either[RejectCode, Unit]](Right(())))
    val etchCodec = new E2eWholeBatchCodec("fab.etch.in")
    val inspectCodec = new E2eWholeBatchCodec("fab.metrology.in")

    val inspectHandle = TypedNodeHandle[WholeBatchInput[String], String](
      inspectNode,
      inspectAreaId,
      etchClassifier.declaredCategories,
      inspectCodec,
      isDecisionPoint = true,
      reversible = true
    )

    val edges = Vector(
      StaticRouteGraph.EdgeBinding[String](
        etchNode,
        OutcomeCategory.Succeeded,
        RouteTarget.NextHop(
          RouteEdge(
            inspectHandle,
            (o, pbId) =>
              WholeBatchInput(
                s"${o.payload}->metrology",
                BatchManifest(pbId, origLotId, lotId, o.itemCount, o.amountMinor, Vector.empty)
              )
          )
        )
      ),
      StaticRouteGraph.EdgeBinding[String](
        etchNode,
        OutcomeCategory.Failed,
        RouteTarget.TerminalExit(SettlementClass.Failed)
      ),
      StaticRouteGraph.EdgeBinding[String](
        etchNode,
        OutcomeCategory.Uncertain,
        RouteTarget.TerminalExit(SettlementClass.Uncertain)
      ),
      StaticRouteGraph.EdgeBinding[String](
        inspectNode,
        OutcomeCategory.Succeeded,
        RouteTarget.TerminalExit(SettlementClass.Succeeded)
      ),
      StaticRouteGraph.EdgeBinding[String](
        inspectNode,
        OutcomeCategory.Failed,
        RouteTarget.TerminalExit(SettlementClass.Failed)
      ),
      StaticRouteGraph.EdgeBinding[String](
        inspectNode,
        OutcomeCategory.Uncertain,
        RouteTarget.TerminalExit(SettlementClass.Uncertain)
      )
    )

    // --- Part 1: Assemble strictly via ConstrainedFlowFacade ---
    val assembled = ConstrainedFlowFacade
      .assembleWorkOrder(
        ConstrainedFlowFacade.ConstrainedWorkOrderSpec(
          workOrderId = woId,
          entryNode = etchNode,
          conwipLimit = fabConwip,
          areaProfiles = Vector(
            ConstrainedFlowFacade.ConstrainedAreaProfile(
              etchAreaId,
              etchConstraints,
              GroupingPolicy.AcrossWorkOrdersByGroupKey(minGroupItems = 1L)
            ),
            ConstrainedFlowFacade.ConstrainedAreaProfile(
              inspectAreaId,
              inspectConstraints,
              GroupingPolicy.WithinWorkOrder(minGroupItems = 1L)
            )
          ),
          steps = Vector(
            ConstrainedFlowFacade.ConstrainedStepSpec(
              nodeId = etchNode,
              areaId = etchAreaId,
              behavior = Some(etchBehavior),
              classifier = Some(etchClassifier),
              payloadCodec = Some(etchCodec),
              preAdmissionValidator = Some(gate1Validator),
              isDecisionPoint = true,
              reversible = true
            ),
            ConstrainedFlowFacade.ConstrainedStepSpec(
              nodeId = inspectNode,
              areaId = inspectAreaId,
              behavior = Some(inspectBehavior),
              classifier = Some(etchClassifier),
              payloadCodec = Some(inspectCodec),
              isDecisionPoint = true,
              reversible = true
            )
          ),
          edges = edges,
          verifier = verifier,
          activationPolicy = activationPolicy,
          defaultNeedsPostConditioning = true
        )
      )
      .fold(e => fail(s"ConstrainedFlowFacade assembly failed: $e"), identity)

    assert(assembled.defaultNeedsPostConditioning)
    assert(assembled.areaConstraints.keySet == Set(etchAreaId, inspectAreaId))
    assert(assembled.steps(etchNode).behavior.capabilities == ConstrainedFlowFacade.FullLifecycleCapabilities)

    // --- Part 2: Real 5-aggregate Akka Persistence JDBC + MonarchReadSideBootstrap ---
    val testKit = ActorTestKit(s"monarch-fab-etch-e2e-${UUID.randomUUID().toString}", buildH2JdbcConfig(jdbcUrl))
    val ds = openH2DataSource(jdbcUrl, maxPoolSize = 4)
    val areaCaps = Map(etchAreaId -> etchCap, inspectAreaId -> inspectCap)
    try {
      val cpRef = testKit.spawn(
        ControlPlaneActor(
          ReadSideConstants.ControlPlaneSingletonId,
          signer,
          makeControlPlaneSettings(),
          ControlPlaneCallbacks(),
          () => clock.nowInstant()
        ),
        "cp-fab"
      )
      val adminCtx = ControlActorContext("op-fab-shift-lead", ControlPlaneRole.ControlAdmin, "fab-shift-handover")
      val opsCtx = ControlActorContext("op-fab-eng", ControlPlaneRole.ControlOperator, "fab-etch-governance")

      val etchMgrSettings = EquipmentManagerSettings
        .create(etchCap, GroupingPolicy.AcrossWorkOrdersByGroupKey(1L), 1, 2.seconds, 200.millis, 100, 2)
        .fold(e => fail(s"$e"), identity)
      val inspectMgrSettings = EquipmentManagerSettings
        .create(inspectCap, GroupingPolicy.WithinWorkOrder(minGroupItems = 1L), 1, 2.seconds, 200.millis, 100, 2)
        .fold(e => fail(s"$e"), identity)

      val etchMgrRef = testKit.spawn(
        EquipmentManager[WholeBatchInput[String], String](
          etchAreaId,
          etchMgrSettings,
          verifier,
          preAdmissionValidator = assembled.steps(etchNode).preAdmissionValidator,
          clock = () => clock.nowInstant()
        ),
        "mgr-fab-etch"
      )
      val inspectMgrRef = testKit.spawn(
        EquipmentManager[WholeBatchInput[String], String](
          inspectAreaId,
          inspectMgrSettings,
          verifier,
          clock = () => clock.nowInstant()
        ),
        "mgr-fab-metrology"
      )

      val ch1HostRef = testKit.spawn(
        EquipmentHost[WholeBatchInput[String], String](
          etchChamber1,
          etchAreaId,
          assembled.steps(etchNode).behavior,
          assembled.steps(etchNode).payloadCodec,
          new E2eStringCodec("fab.etch.fb"),
          verifier,
          makeHostSettings(),
          clock = () => clock.nowInstant()
        ),
        "host-fab-ch1"
      )
      val ch2HostRef = testKit.spawn(
        EquipmentHost[WholeBatchInput[String], String](
          etchChamber2,
          etchAreaId,
          assembled.steps(etchNode).behavior,
          assembled.steps(etchNode).payloadCodec,
          new E2eStringCodec("fab.etch.fb2"),
          verifier,
          makeHostSettings(),
          clock = () => clock.nowInstant()
        ),
        "host-fab-ch2"
      )
      val metroHostRef = testKit.spawn(
        EquipmentHost[WholeBatchInput[String], String](
          inspectTool1,
          inspectAreaId,
          assembled.steps(inspectNode).behavior,
          assembled.steps(inspectNode).payloadCodec,
          new E2eStringCodec("fab.metro.fb"),
          verifier,
          makeHostSettings(),
          clock = () => clock.nowInstant()
        ),
        "host-fab-metro"
      )

      val regHostProbe = testKit.createTestProbe[EquipmentManagerView]()
      etchMgrRef ! RegisterActiveHostCommand(etchChamber1, ch1HostRef, regHostProbe.ref)
      assert(regHostProbe.receiveMessage(10.seconds).areaId == etchAreaId)
      etchMgrRef ! RegisterActiveHostCommand(etchChamber2, ch2HostRef, regHostProbe.ref)
      assert(regHostProbe.receiveMessage(10.seconds).areaId == etchAreaId)
      inspectMgrRef ! RegisterActiveHostCommand(inspectTool1, metroHostRef, regHostProbe.ref)
      assert(regHostProbe.receiveMessage(10.seconds).areaId == inspectAreaId)

      // Start MonarchReadSideBootstrap (MonarchJdbcProjection.exactlyOnce + Play ReadSideServer)
      val readSideHandle = MonarchReadSideBootstrap
        .startFromJdbc(
          system = testKit.system,
          jdbcUrl = jdbcUrl,
          username = "sa",
          password = "",
          projectionSettings = makeProjectionSettings(),
          apiConfig = makeApiConfig(),
          authenticator = authenticator,
          configuredAreaCapacities = areaCaps,
          clockMillis = () => clock.nowMillis()
        )
        .fold(e => fail(s"MonarchReadSideBootstrap start failed: $e"), identity)

      try {
        val port = readSideHandle.boundPort.getOrElse(fail("Expected bound Play port"))

        // Initial token at gen=1
        val tokProbe = testKit.createTestProbe[Either[RejectCode, IssueToken]]()
        cpRef ! IssueTokenCommand(
          LotTokenScope(woId, lotId, None),
          clock.nowInstant().plusSeconds(3600),
          opsCtx,
          tokProbe.ref
        )
        val initialToken = tokProbe.receiveMessage(10.seconds).fold(e => fail(s"$e"), _.token)
        assert(initialToken.generations.area == 1L)

        // Breakpoint policies at metrology inspect node scoped per WorkOrder (woId->lotId release, woId2->lotId2 manual disposition)
        val bpRuleId = BreakpointRuleId("bp-fab-metrology-hold")
        val bpRuleId2 = BreakpointRuleId("bp-fab-metrology-hold-wo2")
        val bpProbe = testKit.createTestProbe[Either[RejectCode, BreakpointPolicy]]()
        cpRef ! UpsertBreakpointPolicyCommand(
          bpRuleId,
          BreakpointScopeRequest.LotNodes(woId, Set(lotId), Set(inspectNode)),
          JudgeAttribution(JudgeId("fab-qa"), RuleVersion("v1"), ReasonCode.Breakpoint),
          opsCtx,
          bpProbe.ref
        )
        assert(bpProbe.receiveMessage(10.seconds).fold(e => fail(s"$e"), _.rules.size) == 1)
        cpRef ! UpsertBreakpointPolicyCommand(
          bpRuleId2,
          BreakpointScopeRequest.LotNodes(woId2, Set(lotId2), Set(inspectNode)),
          JudgeAttribution(JudgeId("fab-qa"), RuleVersion("v1"), ReasonCode.Breakpoint),
          opsCtx,
          bpProbe.ref
        )
        val bpPolicy = bpProbe.receiveMessage(10.seconds).fold(e => fail(s"$e"), identity)
        assert(bpPolicy.rules.size == 2)
        assert(bpPolicy.matchingRules(woId, lotId, inspectNode).map(_.ruleId) == Vector(bpRuleId))
        assert(bpPolicy.matchingRules(woId2, lotId2, inspectNode).map(_.ruleId) == Vector(bpRuleId2))

        // Activate WO1 (25 wafers) & WO2 (25 wafers, for cross-WO GroupingLoad test)
        val woSettings = WorkOrderSettings.create(fabConwip, activationPolicy, 100, 2).fold(e => fail(s"$e"), identity)
        val wo1Ref =
          testKit.spawn(WorkOrderEntity(woId, woSettings, WorkOrderCallbacks(), () => clock.nowInstant()), "wo-fab-1")
        val wo2Ref =
          testKit.spawn(WorkOrderEntity(woId2, woSettings, WorkOrderCallbacks(), () => clock.nowInstant()), "wo-fab-2")
        val woActProbe = testKit.createTestProbe[Either[RejectCode, WorkOrderActivationReply]]()
        wo1Ref ! WorkOrderCommand.ActivateWorkOrderCommand(
          ActivationRequest(ActivationKey("ak-fab-1"), woId, "fp-fab-1", None),
          Some(fabConwip),
          Some(25L),
          Some(2500L),
          woActProbe.ref
        )
        assert(
          woActProbe.receiveMessage(10.seconds).fold(e => fail(s"$e"), _.view.phase) == ReadSideConstants.PhaseActive
        )
        wo2Ref ! WorkOrderCommand.ActivateWorkOrderCommand(
          ActivationRequest(ActivationKey("ak-fab-2"), woId2, "fp-fab-2", None),
          Some(fabConwip),
          Some(25L),
          Some(2500L),
          woActProbe.ref
        )
        assert(
          woActProbe.receiveMessage(10.seconds).fold(e => fail(s"$e"), _.view.phase) == ReadSideConstants.PhaseActive
        )

        val woMutProbe = testKit.createTestProbe[Either[RejectCode, WorkOrderMutationReply]]()
        val pbEtch1 = ProcessBatchId("pb-fab-etch-1")
        val pbEtch2 = ProcessBatchId("pb-fab-etch-2")
        wo1Ref ! WorkOrderCommand.AdvanceFeederCursorCommand(
          FeederAdvanceOutcome.Dispatched(
            pbEtch1,
            FeederItemEntry("wafer-cassette-01", 25L, 2500L, 1024L, FeederCursor("foup-01", 1L)),
            25L,
            Some(1024L)
          ),
          woMutProbe.ref
        )
        assert(woMutProbe.receiveMessage(10.seconds).fold(e => fail(s"$e"), _.view.dispatchedItems) == 25L)

        wo2Ref ! WorkOrderCommand.AdvanceFeederCursorCommand(
          FeederAdvanceOutcome.Dispatched(
            pbEtch2,
            FeederItemEntry("wafer-cassette-02", 25L, 2500L, 1024L, FeederCursor("foup-02", 1L)),
            25L,
            Some(1024L)
          ),
          woMutProbe.ref
        )
        assert(woMutProbe.receiveMessage(10.seconds).fold(e => fail(s"$e"), _.view.dispatchedItems) == 25L)

        // Initialize Lot 1 & Lot 2
        val lot1Ref = testKit.spawn(
          LotEntity(origLotId, lotId, woId, makeLotSettings(), verifier, LotCallbacks(), () => clock.nowInstant()),
          "lot-fab-1"
        )
        val lot2Ref = testKit.spawn(
          LotEntity(origLotId2, lotId2, woId2, makeLotSettings(), verifier, LotCallbacks(), () => clock.nowInstant()),
          "lot-fab-2"
        )
        val lotProbe = testKit.createTestProbe[Either[RejectCode, LotMutationReply]]()
        val rootTok1 = ExecutionTokenId("et-fab-1")
        val rootTok2 = ExecutionTokenId("et-fab-2")

        lot1Ref ! LotCommand.InitializeLotCommand(
          lotId,
          woId,
          25L,
          2500L,
          etchNode,
          rootTok1,
          initialToken,
          replyTo = lotProbe.ref
        )
        assert(lotProbe.receiveMessage(10.seconds).fold(e => fail(s"$e"), _.emittedEvents) == Vector("LotInitialized"))
        lot1Ref ! LotCommand.DispatchProcessBatchCommand(
          pbEtch1,
          etchNode,
          rootTok1,
          25L,
          2500L,
          isDecisionPoint = true,
          replyTo = lotProbe.ref
        )
        assert(lotProbe.receiveMessage(10.seconds).fold(e => fail(s"$e"), _.view.inFlightItems) == 25L)

        cpRef ! IssueTokenCommand(
          LotTokenScope(woId2, lotId2, None),
          clock.nowInstant().plusSeconds(3600),
          opsCtx,
          tokProbe.ref
        )
        val lot2Token = tokProbe.receiveMessage(10.seconds).fold(e => fail(s"$e"), _.token)
        lot2Ref ! LotCommand.InitializeLotCommand(
          lotId2,
          woId2,
          25L,
          2500L,
          etchNode,
          rootTok2,
          lot2Token,
          replyTo = lotProbe.ref
        )
        assert(lotProbe.receiveMessage(10.seconds).fold(e => fail(s"$e"), _.emittedEvents) == Vector("LotInitialized"))
        lot2Ref ! LotCommand.DispatchProcessBatchCommand(
          pbEtch2,
          etchNode,
          rootTok2,
          25L,
          2500L,
          isDecisionPoint = true,
          replyTo = lotProbe.ref
        )
        assert(lotProbe.receiveMessage(10.seconds).fold(e => fail(s"$e"), _.view.inFlightItems) == 25L)

        // --- 1. Gate-1 Pre-Admission Rejection: zero area capacity deducted! ---
        val badPbId = ProcessBatchId("pb-fab-bad-foup")
        val badReg = AreaBatchRegistration(
          ProcessBatch[WholeBatchInput[String], String](
            badPbId,
            woId,
            origLotId,
            lotId,
            etchAreaId,
            WholeBatchInput("BAD_FOUP_CARRIER", BatchManifest(badPbId, origLotId, lotId, 25L, 2500L, Vector.empty))
          ),
          512L,
          GroupKey("etch-recipe-A")
        )
        val regProbe = testKit.createTestProbe[Either[RejectCode, EquipmentManagerView]]()
        etchMgrRef ! RegisterBatchCommand(badReg, etchChamber1, regProbe.ref)
        assert(regProbe.receiveMessage(10.seconds) == Left(CoreRejectCodes.harmless("GATE1_FOUP_CARRIER_INVALID")))

        // --- 2. Gate-2 3-Way Prepare Failure Accounting (Retryable -> Harmless -> DangerousKeepAlive) ---
        val pbGate2 = ProcessBatchId("pb-fab-gate2-probe")
        val g2Input =
          WholeBatchInput("etch-recipe-probe", BatchManifest(pbGate2, origLotId, lotId, 10L, 1000L, Vector.empty))
        val g2Reg = AreaBatchRegistration(
          ProcessBatch[WholeBatchInput[String], String](pbGate2, woId, origLotId, lotId, etchAreaId, g2Input),
          256L,
          GroupKey("etch-g2")
        )
        etchMgrRef ! RegisterBatchCommand(g2Reg, etchChamber1, regProbe.ref)
        assert(regProbe.receiveMessage(10.seconds).fold(e => fail(s"$e"), _.usedItems) == 10L)

        val pullProbe = testKit.createTestProbe[Either[RejectCode, AreaPullResult]]()
        etchMgrRef ! PullBatchCommand(etchChamber1, grouped = false, None, pullProbe.ref)
        val g2Pull = pullProbe.receiveMessage(10.seconds).fold(e => fail(s"$e"), identity)
        val g2Eab = g2Pull.equipmentAreaBatchId

        // 2a. Retryable through REAL ch1HostRef -> Host back to Idle+Available + Manager RedispatchInArea (keeps area capacity = 10!)
        val hostCmdProbe = testKit.createTestProbe[HostCommandReply]()
        val acctProbe = testKit.createTestProbe[Either[RejectCode, PrepareFailureAction]]()
        prepareModeRef.set(Left(RejectCode(RejectDisposition.Retryable, "CHAMBER_PRESSURE_TRANSIENT")))
        clock.advanceBy(1000L)
        ch1HostRef ! PrepareCommand(woId, lotId, pbGate2, etchNode, g2Eab, g2Input, initialToken, hostCmdProbe.ref)
        assert(
          hostCmdProbe.receiveMessage(10.seconds) ==
            HostCommandReply.Rejected(
              RejectCode(RejectDisposition.Retryable, "CHAMBER_PRESSURE_TRANSIENT"),
              EquipmentState.Idle
            )
        )
        etchMgrRef ! AccountPrepareFailedCommand(
          g2Eab,
          RejectCode(RejectDisposition.Retryable, "CHAMBER_PRESSURE_TRANSIENT"),
          acctProbe.ref
        )
        assert(acctProbe.receiveMessage(10.seconds) == Right(PrepareFailureAction.RedispatchInArea(1, 0)))

        // 2b. DangerousKeepAlive through REAL ch1HostRef + Manager HoldForVerification -> verify live Play /monitor/areas alertUnits == 1!
        prepareModeRef.set(Left(RejectCode(RejectDisposition.DangerousKeepAlive, "RF_PLASMA_INTERLOCK_UNKNOWN")))
        clock.advanceBy(1000L)
        ch1HostRef ! PrepareCommand(woId, lotId, pbGate2, etchNode, g2Eab, g2Input, initialToken, hostCmdProbe.ref)
        assert(
          hostCmdProbe.receiveMessage(10.seconds) ==
            HostCommandReply.Rejected(
              RejectCode(RejectDisposition.DangerousKeepAlive, "RF_PLASMA_INTERLOCK_UNKNOWN"),
              EquipmentState.Idle
            )
        )
        etchMgrRef ! AccountPrepareFailedCommand(
          g2Eab,
          RejectCode(RejectDisposition.DangerousKeepAlive, "RF_PLASMA_INTERLOCK_UNKNOWN"),
          acctProbe.ref
        )
        assert(
          acctProbe.receiveMessage(10.seconds) == Right(PrepareFailureAction.HoldForVerification(g2Eab, 10L, 256L))
        )

        val hostSnapProbe = testKit.createTestProbe[EquipmentHostView]()
        ch1HostRef ! GetHostSnapshot(hostSnapProbe.ref)
        val dangerSnap = hostSnapProbe.receiveMessage(10.seconds)
        assert(dangerSnap.executionState == EquipmentState.Idle)
        assert(dangerSnap.occupancyPhase == OccupancyPhase.Occupied)
        assert(dangerSnap.verificationRequired)
        assert(dangerSnap.keepAliveAlert)
        assert(!dangerSnap.heartbeatLost)

        // Verify DangerousKeepAlive projects honestly onto live Play /monitor/areas/area-fab-etch BEFORE unfreezing!
        val dangerProjected = pollUntil(System.nanoTime() + 15.seconds.toNanos) {
          val r = httpGet(port, s"/monitor/areas/${etchAreaId.value}")
          if (r.statusCode() != 200) false
          else
            decode[AreaDetailResponse](r.body()) match {
              case Right(ad) =>
                ad.alertUnits == 1 &&
                ad.units.exists(u =>
                  u.equipmentId == etchChamber1 &&
                    u.executionState == ReadSideConstants.ExecIdle &&
                    u.occupancyPhase == ReadSideConstants.OccOccupied &&
                    u.verificationRequired &&
                    u.keepAliveAlert &&
                    !u.heartbeatLost
                )
              case Left(_) => false
            }
        }
        assert(
          dangerProjected,
          "Expected DangerousKeepAlive (Idle, Occupied, alertUnits=1, heartbeatLost=false) on Play API"
        )

        // Audited operator verification unfreezes ch1 (ConfirmedNotStarted -> Idle + Available) + area reconcileUnstarted
        clock.advanceBy(1000L)
        ch1HostRef ! ResolveVerificationCommand(
          VerificationResolution.ConfirmedNotStarted,
          initialToken,
          "op-fab-eng",
          "verified-rf-power-off-no-plasma",
          hostCmdProbe.ref
        )
        assert(hostCmdProbe.receiveMessage(10.seconds) == HostCommandReply.TransitionCompleted(EquipmentState.Idle))

        val relProbe = testKit.createTestProbe[Either[RejectCode, EquipmentManagerView]]()
        etchMgrRef ! ReleaseCapacityCommand(g2Eab, reconcileUnstarted = true, relProbe.ref)
        assert(relProbe.receiveMessage(10.seconds).fold(e => fail(s"$e"), _.usedItems) == 0L)

        // 2c. Harmless through REAL ch1HostRef -> Host Idle+Available + Manager ReleaseAndReturnSameStep
        prepareModeRef.set(Left(CoreRejectCodes.harmless("RECIPE_PARAM_RANGE_ERROR")))
        val pbGate2Harmless = ProcessBatchId("pb-fab-gate2-harmless")
        val g2hInput = WholeBatchInput(
          "etch-recipe-bad-param",
          BatchManifest(pbGate2Harmless, origLotId, lotId, 10L, 1000L, Vector.empty)
        )
        etchMgrRef ! RegisterBatchCommand(
          AreaBatchRegistration(
            ProcessBatch[WholeBatchInput[String], String](
              pbGate2Harmless,
              woId,
              origLotId,
              lotId,
              etchAreaId,
              g2hInput
            ),
            256L,
            GroupKey("etch-g2h")
          ),
          etchChamber1,
          regProbe.ref
        )
        assert(regProbe.receiveMessage(10.seconds).fold(e => fail(s"$e"), _.usedItems) == 10L)
        etchMgrRef ! PullBatchCommand(etchChamber1, grouped = false, None, pullProbe.ref)
        val g2hEab = pullProbe.receiveMessage(10.seconds).fold(e => fail(s"$e"), _.equipmentAreaBatchId)
        clock.advanceBy(1000L)
        ch1HostRef ! PrepareCommand(
          woId,
          lotId,
          pbGate2Harmless,
          etchNode,
          g2hEab,
          g2hInput,
          initialToken,
          hostCmdProbe.ref
        )
        assert(
          hostCmdProbe.receiveMessage(10.seconds) ==
            HostCommandReply.Rejected(CoreRejectCodes.harmless("RECIPE_PARAM_RANGE_ERROR"), EquipmentState.Idle)
        )
        etchMgrRef ! AccountPrepareFailedCommand(
          g2hEab,
          CoreRejectCodes.harmless("RECIPE_PARAM_RANGE_ERROR"),
          acctProbe.ref
        )
        assert(
          acctProbe.receiveMessage(10.seconds) ==
            Right(PrepareFailureAction.ReleaseAndReturnSameStep(10L, 256L, Vector(pbGate2Harmless)))
        )

        // Restore healthy chamber prepare
        prepareModeRef.set(Right(()))

        // --- 3. Shift-Handover Lock Rotation (AreaScope(etchAreaId) -> gen=2) & Lot Token Takeover ---
        val rotProbe = testKit.createTestProbe[Either[RejectCode, UpdateAuthoritativeGeneration]]()
        clock.advanceBy(1000L)
        cpRef ! InitiateRotationCommand(
          RotationScope.AreaScope(etchAreaId),
          Set(etchAreaId),
          None,
          adminCtx,
          rotProbe.ref
        )
        val areaRotCmd = rotProbe.receiveMessage(10.seconds).fold(e => fail(s"$e"), identity)
        assert(areaRotCmd.newGeneration == 2L)

        val syncProbe = testKit.createTestProbe[Either[RejectCode, AreaGenerationUpdateAck]]()
        etchMgrRef ! SyncAreaGenerationCommand(areaRotCmd, syncProbe.ref)
        assert(syncProbe.receiveMessage(10.seconds).fold(e => fail(s"$e"), _.newGeneration) == 2L)

        val cpAckProbe = testKit.createTestProbe[Either[RejectCode, AreaAckResult]]()
        cpRef ! RecordAreaAckCommand(etchAreaId, 2L, cpAckProbe.ref)
        assert(cpAckProbe.receiveMessage(10.seconds).fold(e => fail(s"$e"), _.committed))

        // Issue new shift token at Area gen=2 & update Lot1 token (I-5 monotonic!)
        cpRef ! IssueTokenCommand(
          LotTokenScope(woId, lotId, Some(etchAreaId)),
          clock.nowInstant().plusSeconds(3600),
          opsCtx,
          tokProbe.ref
        )
        val shiftToken = tokProbe.receiveMessage(10.seconds).fold(e => fail(s"$e"), _.token)
        assert(shiftToken.generations.area == 2L)

        lot1Ref ! LotCommand.MarkAwaitingTokenCommand(lotProbe.ref)
        assert(lotProbe.receiveMessage(10.seconds).fold(e => fail(s"$e"), _.view.awaitingToken))
        lot1Ref ! LotCommand.UpdateTokenCommand(UpdateToken(shiftToken), lotProbe.ref)
        assert(!lotProbe.receiveMessage(10.seconds).fold(e => fail(s"$e"), _.view.awaitingToken))

        // --- 4. Cross-WorkOrder GroupingLoad (WO1 + WO2 grouped into 1 furnace/chamber load WITHOUT mutating lotId!) ---
        val in1 = WholeBatchInput("wafer-load-wo1", BatchManifest(pbEtch1, origLotId, lotId, 25L, 2500L, Vector.empty))
        val in2 =
          WholeBatchInput("wafer-load-wo2", BatchManifest(pbEtch2, origLotId2, lotId2, 25L, 2500L, Vector.empty))
        etchMgrRef ! RegisterBatchCommand(
          AreaBatchRegistration(
            ProcessBatch(pbEtch1, woId, origLotId, lotId, etchAreaId, in1),
            1024L,
            GroupKey("etch-group-X")
          ),
          etchChamber2,
          regProbe.ref
        )
        assert(regProbe.receiveMessage(10.seconds).fold(e => fail(s"$e"), _.usedItems) == 25L)
        etchMgrRef ! RegisterBatchCommand(
          AreaBatchRegistration(
            ProcessBatch(pbEtch2, woId2, origLotId2, lotId2, etchAreaId, in2),
            1024L,
            GroupKey("etch-group-X")
          ),
          etchChamber2,
          regProbe.ref
        )
        assert(regProbe.receiveMessage(10.seconds).fold(e => fail(s"$e"), _.usedItems) == 50L)

        etchMgrRef ! PullBatchCommand(etchChamber2, grouped = true, None, pullProbe.ref)
        val groupedPull = pullProbe.receiveMessage(10.seconds).fold(e => fail(s"$e"), identity)
        assert(groupedPull.grouped)
        assert(groupedPull.batches.map(_.lotId) == Vector(lotId, lotId2))
        val etchEabId = groupedPull.equipmentAreaBatchId

        // --- 5. Stale pre-shift token rejection + Abort -> Unload (needsPostConditioning=true) -> PostConditioningCompleted ---
        clock.advanceBy(1000L)
        ch2HostRef ! PrepareCommand(woId, lotId, pbEtch1, etchNode, etchEabId, in1, initialToken, hostCmdProbe.ref)
        assert(
          hostCmdProbe.receiveMessage(10.seconds) ==
            HostCommandReply.Rejected(
              CoreRejectCodes.harmless(CoreRejectCodes.TokenStaleGeneration),
              EquipmentState.Idle
            )
        )

        clock.advanceBy(1000L)
        ch2HostRef ! PrepareCommand(woId, lotId, pbEtch1, etchNode, etchEabId, in1, shiftToken, hostCmdProbe.ref)
        assert(hostCmdProbe.receiveMessage(10.seconds) == HostCommandReply.TransitionCompleted(EquipmentState.Ready))
        clock.advanceBy(1000L)
        ch2HostRef ! StartCommand(shiftToken, hostCmdProbe.ref)
        assert(hostCmdProbe.receiveMessage(10.seconds) == HostCommandReply.TransitionCompleted(EquipmentState.Running))

        ch2HostRef ! GetHostSnapshot(hostSnapProbe.ref)
        val runningCh2 = hostSnapProbe.receiveMessage(10.seconds)
        val ch2Epoch = runningCh2.taskRunEpoch
        val ch2EnteredAt = runningCh2.provenanceAnchor.getOrElse(fail("Missing provenance anchor")).enteredAtMillis

        // Emergency Abort during etching -> Idle + StoppedAwaitingUnload (capacity NOT yet released!)
        clock.advanceBy(2000L)
        ch2HostRef ! AbortCommand(shiftToken, hostCmdProbe.ref)
        assert(hostCmdProbe.receiveMessage(10.seconds) == HostCommandReply.TransitionCompleted(EquipmentState.Idle))
        ch2HostRef ! GetHostSnapshot(hostSnapProbe.ref)
        val afterAbortSnap = hostSnapProbe.receiveMessage(10.seconds)
        assert(afterAbortSnap.occupancyPhase == OccupancyPhase.StoppedAwaitingUnload)
        assert(afterAbortSnap.pendingOutboxIds.size == 1)

        // Physical Moment 2: MaterialDeparted(needsPostConditioning = true) -> PostConditioning (capacity STILL held!)
        clock.advanceBy(1500L)
        val ch2DepAt = clock.nowMillis()
        assert(ch2DepAt >= ch2EnteredAt)
        val depProbe = testKit.createTestProbe[Either[RejectCode, OccupancyTransitionReply]]()
        ch2HostRef ! ReportMaterialDeparted(
          MaterialDeparted(etchChamber2, etchEabId, ch2Epoch, needsPostConditioning = true, ch2DepAt),
          depProbe.ref
        )
        val depReply = depProbe.receiveMessage(10.seconds).fold(e => fail(s"$e"), identity)
        assert(!depReply.capacityReleased)
        assert(depReply.lifecycle.phase == OccupancyPhase.PostConditioning)

        // Physical Moment 3: PostConditioningCompleted -> Available & capacityReleased = true (BEFORE FeedbackAck!)
        clock.advanceBy(2000L)
        val pcProbe = testKit.createTestProbe[Either[RejectCode, OccupancyTransitionReply]]()
        ch2HostRef ! ReportPostConditioningCompleted(
          PostConditioningCompleted(etchChamber2, etchEabId, ch2Epoch, clock.nowMillis()),
          pcProbe.ref
        )
        val pcReply = pcProbe.receiveMessage(10.seconds).fold(e => fail(s"$e"), identity)
        assert(pcReply.capacityReleased)
        assert(pcReply.lifecycle.phase == OccupancyPhase.Available)

        // Release area capacity from PostConditioningCompleted
        etchMgrRef ! ReleaseCapacityCommand(etchEabId, reconcileUnstarted = false, relProbe.ref)
        assert(relProbe.receiveMessage(10.seconds).fold(e => fail(s"$e"), _.usedItems) == 0L)

        // Decoupled FeedbackAck arrives AFTER PostConditioningCompleted
        val ackProbe = testKit.createTestProbe[Either[RejectCode, Unit]]()
        ch2HostRef ! ReceiveFeedbackAck(
          FeedbackAck(pbEtch1, afterAbortSnap.pendingOutboxIds.head),
          ackProbe.ref
        )
        assert(ackProbe.receiveMessage(10.seconds) == Right(()))

        // --- 6. Honest Aborted -> Uncertain -> Rework on real etch chamber -> Breakpoint Park (0 area cap) -> Release + Real Metrology Area Execution + Lot2 Manual Disposition ---
        // Settle aborted pbEtch1 honestly as Uncertain (NEVER settling an aborted run as Succeeded!)
        clock.advanceBy(1000L)
        lot1Ref ! LotCommand.SettleFeedbackCommand(
          FeedbackId("fb-fab-abort-1"),
          pbEtch1,
          etchNode,
          25L,
          2500L,
          SettlementClass.Uncertain,
          isTerminalSettlement = true,
          isDecisionPointNode = true,
          replyTo = lotProbe.ref
        )
        assert(lotProbe.receiveMessage(10.seconds).fold(e => fail(s"$e"), _.view.uncertainItems) == 25L)
        wo1Ref ! WorkOrderCommand.UpdateConwipCommand(
          countsTowardConservation = true,
          deltaInFlightItems = -25L,
          deltaUncertainHeldItems = 25L,
          deltaPendingBreakpointItems = 0L,
          deltaCompletedItems = 0L,
          deltaFailedItems = 0L,
          deltaInFlightAmountMinor = -2500L,
          deltaUncertainHeldAmountMinor = 2500L,
          replyTo = woMutProbe.ref
        )
        assert(woMutProbe.receiveMessage(10.seconds).fold(e => fail(s"$e"), _.view.uncertainHeldItems) == 25L)

        // Audited Rework disposition for Lot 1 -> ReworkLoop edge + pbEtch1Rework executed cleanly on ch1HostRef!
        val pbEtch1Rework = ProcessBatchId("pb-fab-etch-1-rework")
        clock.advanceBy(1000L)
        lot1Ref ! LotCommand.RecordTopologyEdgeCommand(
          TopologyEdgeRequest
            .ReworkLoop(etchNode, etchNode, 1, 25L, 2500L, nodeReversible = true, conservationPreserved = true),
          lotProbe.ref
        )
        assert(lotProbe.receiveMessage(10.seconds).fold(e => fail(s"$e"), _.emittedEvents) == Vector("LotReworkLooped"))
        lot1Ref ! LotCommand.ApplyDispositionCommand(
          lotId = lotId,
          attribution = JudgeAttribution(JudgeId("op-fab-eng"), RuleVersion("v1"), ReasonCode("REWORK_AFTER_ABORT")),
          resolvedItems = 25L,
          resolvedAmountMinor = 2500L,
          resolution = DispositionResolution.Rework(etchNode, rootTok1, pbEtch1Rework, isDecisionPoint = true),
          replyTo = lotProbe.ref
        )
        assert(lotProbe.receiveMessage(10.seconds).fold(e => fail(s"$e"), _.view.inFlightItems) == 25L)
        wo1Ref ! WorkOrderCommand.UpdateConwipCommand(
          countsTowardConservation = true,
          deltaInFlightItems = 25L,
          deltaUncertainHeldItems = -25L,
          deltaPendingBreakpointItems = 0L,
          deltaCompletedItems = 0L,
          deltaFailedItems = 0L,
          deltaInFlightAmountMinor = 2500L,
          deltaUncertainHeldAmountMinor = -2500L,
          replyTo = woMutProbe.ref
        )
        assert(woMutProbe.receiveMessage(10.seconds).fold(e => fail(s"$e"), _.view.inFlightItems) == 25L)

        val reworkIn1 =
          WholeBatchInput("wafer-rework-wo1", BatchManifest(pbEtch1Rework, origLotId, lotId, 25L, 2500L, Vector.empty))
        etchMgrRef ! RegisterBatchCommand(
          AreaBatchRegistration(
            ProcessBatch(pbEtch1Rework, woId, origLotId, lotId, etchAreaId, reworkIn1),
            1024L,
            GroupKey("etch-rw1")
          ),
          etchChamber1,
          regProbe.ref
        )
        assert(regProbe.receiveMessage(10.seconds).fold(e => fail(s"$e"), _.usedItems) == 25L)
        etchMgrRef ! PullBatchCommand(etchChamber1, grouped = false, None, pullProbe.ref)
        val rw1Eab = pullProbe.receiveMessage(10.seconds).fold(e => fail(s"$e"), _.equipmentAreaBatchId)
        clock.advanceBy(1000L)
        ch1HostRef ! PrepareCommand(
          woId,
          lotId,
          pbEtch1Rework,
          etchNode,
          rw1Eab,
          reworkIn1,
          shiftToken,
          hostCmdProbe.ref
        )
        assert(hostCmdProbe.receiveMessage(10.seconds) == HostCommandReply.TransitionCompleted(EquipmentState.Ready))
        clock.advanceBy(1000L)
        ch1HostRef ! StartCommand(shiftToken, hostCmdProbe.ref)
        assert(hostCmdProbe.receiveMessage(10.seconds) == HostCommandReply.TransitionCompleted(EquipmentState.Running))
        ch1HostRef ! GetHostSnapshot(hostSnapProbe.ref)
        val rw1Snap = hostSnapProbe.receiveMessage(10.seconds)
        val rw1Epoch = rw1Snap.taskRunEpoch
        val repProbe = testKit.createTestProbe[Either[RejectCode, Unit]]()
        clock.advanceBy(2000L)
        ch1HostRef ! ReportFromEquipment(rw1Eab, rw1Epoch, TerminalReport("ETCH_REWORK_OK"), repProbe.ref)
        assert(repProbe.receiveMessage(10.seconds) == Right(()))
        clock.advanceBy(1500L)
        ch1HostRef ! ReportMaterialDeparted(
          MaterialDeparted(etchChamber1, rw1Eab, rw1Epoch, needsPostConditioning = true, clock.nowMillis()),
          depProbe.ref
        )
        assert(
          depProbe
            .receiveMessage(10.seconds)
            .fold(e => fail(s"$e"), _.lifecycle.phase) == OccupancyPhase.PostConditioning
        )
        clock.advanceBy(1500L)
        ch1HostRef ! ReportPostConditioningCompleted(
          PostConditioningCompleted(etchChamber1, rw1Eab, rw1Epoch, clock.nowMillis()),
          pcProbe.ref
        )
        assert(pcProbe.receiveMessage(10.seconds).fold(e => fail(s"$e"), _.capacityReleased))
        etchMgrRef ! ReleaseCapacityCommand(rw1Eab, reconcileUnstarted = false, relProbe.ref)
        assert(relProbe.receiveMessage(10.seconds).fold(e => fail(s"$e"), _.usedItems) == 0L)
        ch1HostRef ! GetHostSnapshot(hostSnapProbe.ref)
        val rw1Outbox = hostSnapProbe.receiveMessage(10.seconds).pendingOutboxIds.head
        ch1HostRef ! ReceiveFeedbackAck(FeedbackAck(pbEtch1Rework, rw1Outbox), ackProbe.ref)
        assert(ackProbe.receiveMessage(10.seconds) == Right(()))

        // Settle clean rework -> parks at metrology inspect node (0 area capacity in area-fab-metrology!)
        val bpHoldId = HoldId("hold-bp-metro-01")
        clock.advanceBy(1000L)
        lot1Ref ! LotCommand.SettleFeedbackCommand(
          FeedbackId("fb-fab-etch-1-rw"),
          pbEtch1Rework,
          etchNode,
          25L,
          2500L,
          SettlementClass.Succeeded,
          isTerminalSettlement = false,
          isDecisionPointNode = true,
          nextHopNodeId = Some(inspectNode),
          nextHopExecutionTokenId = Some(rootTok1),
          nextHopProcessBatchId = None,
          nextHopBreakpointRuleIds = Vector(bpRuleId),
          nextHopBreakpointHoldId = Some(bpHoldId),
          replyTo = lotProbe.ref
        )
        assert(lotProbe.receiveMessage(10.seconds).fold(e => fail(s"$e"), _.view.pendingBreakpointItems) == 25L)

        wo1Ref ! WorkOrderCommand.UpdateConwipCommand(
          countsTowardConservation = true,
          deltaInFlightItems = -25L,
          deltaUncertainHeldItems = 0L,
          deltaPendingBreakpointItems = 25L,
          deltaCompletedItems = 0L,
          deltaFailedItems = 0L,
          deltaInFlightAmountMinor = -2500L,
          deltaPendingBreakpointAmountMinor = 2500L,
          replyTo = woMutProbe.ref
        )
        assert(woMutProbe.receiveMessage(10.seconds).fold(e => fail(s"$e"), _.view.pendingBreakpointItems) == 25L)

        // Verify zero area capacity on metrology area while parked!
        val metroParked = pollUntil(System.nanoTime() + 15.seconds.toNanos) {
          val r = httpGet(port, s"/monitor/lots/${origLotId.value}")
          if (r.statusCode() != 200) false
          else
            decode[LotDetailResponse](r.body()) match {
              case Right(d) => d.lot.pendingBreakpointItems == 25L
              case Left(_) => false
            }
        }
        assert(metroParked)
        val metroAreaParked = decode[AreaDetailResponse](httpGet(port, s"/monitor/areas/${inspectAreaId.value}").body())
          .fold(e => fail(s"$e"), identity)
        assert(metroAreaParked.area.allocatedItems == 0L)

        // Release single-step breakpoint -> drains parked dispatch -> execute REAL metrology area (inspectMgrRef + metroHostRef)!
        clock.advanceBy(1000L)
        lot1Ref ! LotCommand.ReleaseBreakpointHoldCommand(
          lotId,
          bpHoldId,
          stepToNextOutcome = false,
          expectedPendingItems = Some(25L),
          expectedPendingAmountMinor = Some(2500L),
          replyTo = lotProbe.ref
        )
        val lot1AfterBpRel = lotProbe.receiveMessage(10.seconds).fold(e => fail(s"$e"), _.view)
        assert(lot1AfterBpRel.pendingBreakpointItems == 0L)
        assert(lot1AfterBpRel.inFlightItems == 25L)

        wo1Ref ! WorkOrderCommand.UpdateConwipCommand(
          countsTowardConservation = true,
          deltaInFlightItems = 25L,
          deltaUncertainHeldItems = 0L,
          deltaPendingBreakpointItems = -25L,
          deltaCompletedItems = 0L,
          deltaFailedItems = 0L,
          deltaInFlightAmountMinor = 2500L,
          deltaPendingBreakpointAmountMinor = -2500L,
          replyTo = woMutProbe.ref
        )
        assert(woMutProbe.receiveMessage(10.seconds).fold(e => fail(s"$e"), _.view.inFlightItems) == 25L)

        val metroDrained = pollUntil(System.nanoTime() + 15.seconds.toNanos) {
          val r = httpGet(port, s"/monitor/lots/${origLotId.value}")
          if (r.statusCode() != 200) false
          else
            decode[LotDetailResponse](r.body()) match {
              case Right(d) => d.lot.activeProcessBatches.exists(_.nodeId == inspectNode)
              case Left(_) => false
            }
        }
        assert(metroDrained)
        val pbMetro1 = decode[LotDetailResponse](httpGet(port, s"/monitor/lots/${origLotId.value}").body())
          .fold(e => fail(s"$e"), _.lot.activeProcessBatches.head.processBatchId)

        // Execute REAL metrology tool (inspectMgrRef + metroHostRef eq-metro-01)!
        cpRef ! IssueTokenCommand(
          LotTokenScope(woId, lotId, Some(inspectAreaId)),
          clock.nowInstant().plusSeconds(3600),
          opsCtx,
          tokProbe.ref
        )
        val metroToken = tokProbe.receiveMessage(10.seconds).fold(e => fail(s"$e"), _.token)
        val metroIn1 =
          WholeBatchInput("metro-scan-wo1", BatchManifest(pbMetro1, origLotId, lotId, 25L, 2500L, Vector.empty))
        inspectMgrRef ! RegisterBatchCommand(
          AreaBatchRegistration(
            ProcessBatch(pbMetro1, woId, origLotId, lotId, inspectAreaId, metroIn1),
            1024L,
            GroupKey("metro-1")
          ),
          inspectTool1,
          regProbe.ref
        )
        assert(regProbe.receiveMessage(10.seconds).fold(e => fail(s"$e"), _.usedItems) == 25L)
        inspectMgrRef ! PullBatchCommand(inspectTool1, grouped = false, None, pullProbe.ref)
        val metroEab = pullProbe.receiveMessage(10.seconds).fold(e => fail(s"$e"), _.equipmentAreaBatchId)
        clock.advanceBy(1000L)
        metroHostRef ! PrepareCommand(
          woId,
          lotId,
          pbMetro1,
          inspectNode,
          metroEab,
          metroIn1,
          metroToken,
          hostCmdProbe.ref
        )
        assert(hostCmdProbe.receiveMessage(10.seconds) == HostCommandReply.TransitionCompleted(EquipmentState.Ready))
        clock.advanceBy(1000L)
        metroHostRef ! StartCommand(metroToken, hostCmdProbe.ref)
        assert(hostCmdProbe.receiveMessage(10.seconds) == HostCommandReply.TransitionCompleted(EquipmentState.Running))
        metroHostRef ! GetHostSnapshot(hostSnapProbe.ref)
        val metroEpoch = hostSnapProbe.receiveMessage(10.seconds).taskRunEpoch
        clock.advanceBy(2000L)
        metroHostRef ! ReportFromEquipment(metroEab, metroEpoch, TerminalReport("METROLOGY_PASS"), repProbe.ref)
        assert(repProbe.receiveMessage(10.seconds) == Right(()))
        clock.advanceBy(1500L)
        metroHostRef ! ReportMaterialDeparted(
          MaterialDeparted(inspectTool1, metroEab, metroEpoch, needsPostConditioning = true, clock.nowMillis()),
          depProbe.ref
        )
        assert(
          depProbe
            .receiveMessage(10.seconds)
            .fold(e => fail(s"$e"), _.lifecycle.phase) == OccupancyPhase.PostConditioning
        )
        clock.advanceBy(1500L)
        metroHostRef ! ReportPostConditioningCompleted(
          PostConditioningCompleted(inspectTool1, metroEab, metroEpoch, clock.nowMillis()),
          pcProbe.ref
        )
        assert(pcProbe.receiveMessage(10.seconds).fold(e => fail(s"$e"), _.capacityReleased))
        inspectMgrRef ! ReleaseCapacityCommand(metroEab, reconcileUnstarted = false, relProbe.ref)
        assert(relProbe.receiveMessage(10.seconds).fold(e => fail(s"$e"), _.usedItems) == 0L)
        metroHostRef ! GetHostSnapshot(hostSnapProbe.ref)
        val metroOutbox = hostSnapProbe.receiveMessage(10.seconds).pendingOutboxIds.head
        metroHostRef ! ReceiveFeedbackAck(FeedbackAck(pbMetro1, metroOutbox), ackProbe.ref)
        assert(ackProbe.receiveMessage(10.seconds) == Right(()))

        // Settle Lot1 terminal after real metrology pass
        clock.advanceBy(1000L)
        lot1Ref ! LotCommand.SettleFeedbackCommand(
          FeedbackId("fb-fab-metro-1"),
          pbMetro1,
          inspectNode,
          25L,
          2500L,
          SettlementClass.Succeeded,
          isTerminalSettlement = true,
          isDecisionPointNode = true,
          replyTo = lotProbe.ref
        )
        assert(
          lotProbe.receiveMessage(10.seconds).fold(e => fail(s"$e"), _.view.lotPhase) == ReadSideConstants.PhaseTerminal
        )

        wo1Ref ! WorkOrderCommand.UpdateConwipCommand(
          countsTowardConservation = true,
          deltaInFlightItems = -25L,
          deltaUncertainHeldItems = 0L,
          deltaPendingBreakpointItems = 0L,
          deltaCompletedItems = 25L,
          deltaFailedItems = 0L,
          deltaInFlightAmountMinor = -2500L,
          deltaCompletedAmountMinor = 2500L,
          deltaActiveWipBytes = -1024L,
          replyTo = woMutProbe.ref
        )
        assert(woMutProbe.receiveMessage(10.seconds).fold(e => fail(s"$e"), _.view.completedItems) == 25L)
        wo1Ref ! WorkOrderCommand.TransitionPhaseCommand(
          WorkOrderPhaseTarget.ToTerminal("receipt-fab-1"),
          woMutProbe.ref
        )
        assert(
          woMutProbe.receiveMessage(10.seconds).fold(e => fail(s"$e"), _.view.phase) == ReadSideConstants.PhaseTerminal
        )

        // Lot2: settle aborted pbEtch2 honestly as Uncertain -> Rework -> run cleanly -> park at inspectNode -> manual ApplyBreakpointDisposition!
        val bpHoldId2 = HoldId("hold-bp-metro-02")
        clock.advanceBy(1000L)
        lot2Ref ! LotCommand.SettleFeedbackCommand(
          FeedbackId("fb-fab-abort-2"),
          pbEtch2,
          etchNode,
          25L,
          2500L,
          SettlementClass.Uncertain,
          isTerminalSettlement = true,
          isDecisionPointNode = true,
          replyTo = lotProbe.ref
        )
        assert(lotProbe.receiveMessage(10.seconds).fold(e => fail(s"$e"), _.view.uncertainItems) == 25L)
        wo2Ref ! WorkOrderCommand.UpdateConwipCommand(
          countsTowardConservation = true,
          deltaInFlightItems = -25L,
          deltaUncertainHeldItems = 25L,
          deltaPendingBreakpointItems = 0L,
          deltaCompletedItems = 0L,
          deltaFailedItems = 0L,
          deltaInFlightAmountMinor = -2500L,
          deltaUncertainHeldAmountMinor = 2500L,
          replyTo = woMutProbe.ref
        )
        assert(woMutProbe.receiveMessage(10.seconds).fold(e => fail(s"$e"), _.view.uncertainHeldItems) == 25L)

        val pbEtch2Rework = ProcessBatchId("pb-fab-etch-2-rework")
        lot2Ref ! LotCommand.ApplyDispositionCommand(
          lotId = lotId2,
          attribution = JudgeAttribution(JudgeId("op-fab-eng"), RuleVersion("v1"), ReasonCode("REWORK_AFTER_ABORT")),
          resolvedItems = 25L,
          resolvedAmountMinor = 2500L,
          resolution = DispositionResolution.Rework(etchNode, rootTok2, pbEtch2Rework, isDecisionPoint = true),
          replyTo = lotProbe.ref
        )
        assert(lotProbe.receiveMessage(10.seconds).fold(e => fail(s"$e"), _.view.inFlightItems) == 25L)
        wo2Ref ! WorkOrderCommand.UpdateConwipCommand(
          countsTowardConservation = true,
          deltaInFlightItems = 25L,
          deltaUncertainHeldItems = -25L,
          deltaPendingBreakpointItems = 0L,
          deltaCompletedItems = 0L,
          deltaFailedItems = 0L,
          deltaInFlightAmountMinor = 2500L,
          deltaUncertainHeldAmountMinor = -2500L,
          replyTo = woMutProbe.ref
        )
        assert(woMutProbe.receiveMessage(10.seconds).fold(e => fail(s"$e"), _.view.inFlightItems) == 25L)

        // Park Lot2 at inspectNode after rework completion -> exercise manual ApplyBreakpointDispositionCommand (waiver)!
        lot2Ref ! LotCommand.SettleFeedbackCommand(
          FeedbackId("fb-fab-etch-2-rw"),
          pbEtch2Rework,
          etchNode,
          25L,
          2500L,
          SettlementClass.Succeeded,
          isTerminalSettlement = false,
          isDecisionPointNode = true,
          nextHopNodeId = Some(inspectNode),
          nextHopExecutionTokenId = Some(rootTok2),
          nextHopProcessBatchId = None,
          nextHopBreakpointRuleIds = Vector(bpRuleId2),
          nextHopBreakpointHoldId = Some(bpHoldId2),
          replyTo = lotProbe.ref
        )
        assert(lotProbe.receiveMessage(10.seconds).fold(e => fail(s"$e"), _.view.pendingBreakpointItems) == 25L)
        wo2Ref ! WorkOrderCommand.UpdateConwipCommand(
          countsTowardConservation = true,
          deltaInFlightItems = -25L,
          deltaUncertainHeldItems = 0L,
          deltaPendingBreakpointItems = 25L,
          deltaCompletedItems = 0L,
          deltaFailedItems = 0L,
          deltaInFlightAmountMinor = -2500L,
          deltaPendingBreakpointAmountMinor = 2500L,
          replyTo = woMutProbe.ref
        )
        assert(woMutProbe.receiveMessage(10.seconds).fold(e => fail(s"$e"), _.view.pendingBreakpointItems) == 25L)

        lot2Ref ! LotCommand.ApplyBreakpointDispositionCommand(
          lotId = lotId2,
          holdId = bpHoldId2,
          attribution = JudgeAttribution(JudgeId("op-fab-eng"), RuleVersion("v1"), ReasonCode("METROLOGY_WAIVER")),
          pendingItems = 25L,
          pendingAmountMinor = 2500L,
          countsTowardConservation = true,
          isTerminalOutcome = true,
          replyTo = lotProbe.ref
        )
        assert(
          lotProbe.receiveMessage(10.seconds).fold(e => fail(s"$e"), _.view.lotPhase) == ReadSideConstants.PhaseTerminal
        )
        wo2Ref ! WorkOrderCommand.UpdateConwipCommand(
          countsTowardConservation = true,
          deltaInFlightItems = 0L,
          deltaUncertainHeldItems = 0L,
          deltaPendingBreakpointItems = -25L,
          deltaCompletedItems = 25L,
          deltaFailedItems = 0L,
          deltaPendingBreakpointAmountMinor = -2500L,
          deltaCompletedAmountMinor = 2500L,
          deltaActiveWipBytes = -1024L,
          replyTo = woMutProbe.ref
        )
        assert(woMutProbe.receiveMessage(10.seconds).fold(e => fail(s"$e"), _.view.completedItems) == 25L)
        wo2Ref ! WorkOrderCommand.TransitionPhaseCommand(
          WorkOrderPhaseTarget.ToTerminal("receipt-fab-2"),
          woMutProbe.ref
        )
        assert(
          woMutProbe.receiveMessage(10.seconds).fold(e => fail(s"$e"), _.view.phase) == ReadSideConstants.PhaseTerminal
        )

        // --- Part 3: Full Read-Side Play HTTP assertions + P0/5-anchor audit + REPLAY fixture ---
        val expectedRows = queryTaggedJournalRowCount(ds)
        val caughtUp = pollUntil(System.nanoTime() + 20.seconds.toNanos) {
          val hR = httpGet(port, "/monitor/health")
          val w1R = httpGet(port, s"/monitor/work-orders/${woId.value}")
          val w2R = httpGet(port, s"/monitor/work-orders/${woId2.value}")
          if (hR.statusCode() != 200 || w1R.statusCode() != 200 || w2R.statusCode() != 200) false
          else {
            (
              decode[MonitorHealthResponse](hR.body()),
              decode[WorkOrderDetailResponse](w1R.body()),
              decode[WorkOrderDetailResponse](w2R.body())
            ) match {
              case (Right(h), Right(w1), Right(w2)) =>
                h.projectedSeq >= expectedRows.toLong &&
                w1.workOrder.phase == ReadSideConstants.PhaseTerminal &&
                w2.workOrder.phase == ReadSideConstants.PhaseTerminal
              case _ => false
            }
          }
        }
        assert(caughtUp, "Expected Fab Etch E2E projection to catch up to terminal state")

        val health =
          decode[MonitorHealthResponse](httpGet(port, "/monitor/health").body()).fold(e => fail(s"$e"), identity)
        assert(health.projectionPhase == ProjectionLifecycle.RunningPhaseName)
        assert(health.invariantStatus == ReadSideApiConstants.InvariantStatusPass)
        assert(health.violationCount == 0)

        val snap = decode[MonitorSnapshotResponse](httpGet(port, "/monitor/snapshot?limit=100").body())
          .fold(e => fail(s"$e"), identity)
        assert(snap.workOrders.size == 2)
        assert(snap.workOrders.forall(w => w.conservationDeltaItems == 0L && w.conservationDeltaAmountMinor == 0L))
        assert(snap.controlPlane.areaGenerations.get(etchAreaId) == Some(2L))
        assert(snap.controlPlane.breakpointRules.map(_.ruleId).toSet == Set(bpRuleId, bpRuleId2))

        val etchAreaDetail = decode[AreaDetailResponse](httpGet(port, s"/monitor/areas/${etchAreaId.value}").body())
          .fold(e => fail(s"$e"), identity)
        assert(etchAreaDetail.area.allocatedItems == 0L)
        assert(etchAreaDetail.waitRatePct == 0)
        assert(etchAreaDetail.totalUnits == 2)
        assert(etchAreaDetail.availableUnits == 2)
        assert(etchAreaDetail.alertUnits == 0)

        // Cross-WorkOrder GroupingLoad edge exists and NEVER draws a fake Join merge edge across WOs!
        val br1 = decode[LotBranchesResponse](httpGet(port, s"/monitor/lots/${origLotId.value}/branches").body())
          .fold(e => fail(s"$e"), identity)
        assert(!br1.edges.exists(_.edgeKind == SplitMergeEdgeKind.Join))
        assert(
          readSideHandle.queryStore
            .loadState()
            .fold(e => fail(s"$e"), _.splitMergeEdges.exists(_.edgeKind == SplitMergeEdgeKind.GroupingLoad))
        )

        val metroAreaDetail = decode[AreaDetailResponse](httpGet(port, s"/monitor/areas/${inspectAreaId.value}").body())
          .fold(e => fail(s"$e"), identity)
        assert(metroAreaDetail.area.allocatedItems == 0L)
        assert(metroAreaDetail.waitRatePct == 0)
        assert(metroAreaDetail.totalUnits == 1)
        assert(metroAreaDetail.availableUnits == 1)
        assert(metroAreaDetail.alertUnits == 0)

        // Audit all persisted journal rows against Protobuf + 63-event P0 registry + 5 provenance anchors
        val audit = auditPersistedJournal(testKit.system, ds).fold(err => fail(err), identity)
        assert(audit.totalTaggedRows == expectedRows)
        assert(audit.serializerIds == RegisteredProtobufSerializerIds)
        assert(audit.closedProvenanceCycles == 3) // ch2 abort + ch1 rework + eq-metro-01 inspect!
        assert(audit.distinctEventTypes.contains(P0EventRegistry.LotReworkLooped))
        assert(audit.distinctEventTypes.contains(P0EventRegistry.LotBreakpointDispatchReleased))
        assert(audit.distinctEventTypes.contains(P0EventRegistry.LotBreakpointDispositionApplied))
        assert(audit.distinctEventTypes.contains(P0EventRegistry.AreaGroupingLoaded))
        assert(audit.distinctEventTypes.contains(P0EventRegistry.AreaPrepareFailedAccounted))
        assert(audit.distinctEventTypes.contains(P0EventRegistry.HostPrepareRejected))
        assert(audit.distinctEventTypes.contains(P0EventRegistry.HostVerificationResolved))
        assert(audit.distinctEventTypes.contains(P0EventRegistry.HostAbortRequested))
        assert(audit.distinctEventTypes.contains(P0EventRegistry.HostMaterialDepartedRecorded))
        assert(audit.distinctEventTypes.contains(P0EventRegistry.HostPostConditioningCompletedRecorded))
        assert(audit.distinctEventTypes.contains(P0EventRegistry.CpRotationCommitted))

        // Export & verify isomorphic REPLAY fixture JSON
        val fixture = exportReplayFixture(
          scenarioId = "fab-etch-constrained",
          port = port,
          lotIds = Vector(origLotId, origLotId2),
          correlationIds = Vector(woId.value, woId2.value),
          exportedAtMillis = clock.nowMillis()
        ).fold(err => fail(err), identity)
        val decoded = decode[MonarchReplayFixture](encode(fixture)).fold(e => fail(s"$e"), identity)
        assert(decoded == fixture)
        assert(decoded.snapshot.areas.size == 2)
        assert(decoded.violations.violations.isEmpty)
      } finally readSideHandle.stop()
    } finally {
      ds.close()
      testKit.shutdownTestKit()
      deleteTempDir(tmpDir)
    }
  }
}

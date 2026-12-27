package net.imadz.monarch.persistence.e2e

import akka.actor.typed.{ActorSystem, Behavior}
import akka.actor.typed.scaladsl.AskPattern._
import akka.actor.typed.scaladsl.Behaviors
import akka.util.Timeout
import net.imadz.monarch.domain._
import net.imadz.monarch.persistence.controlplane._
import net.imadz.monarch.persistence.controlplane.ControlPlaneCommand._
import net.imadz.monarch.persistence.e2e.Wave2b2E2eHarness._
import net.imadz.monarch.persistence.equipment._
import net.imadz.monarch.persistence.equipment.EquipmentHostCommand._
import net.imadz.monarch.persistence.equipment.EquipmentManagerCommand._
import net.imadz.monarch.persistence.lot._
import net.imadz.monarch.persistence.readside._
import net.imadz.monarch.persistence.workorder._
import org.slf4j.LoggerFactory

import java.time.Instant
import java.util.UUID
import scala.concurrent.Future
import scala.concurrent.duration._

/** Live interactive end-to-end demo runner for `W2b2-04` (`monitor-ui` <-> Play `ReadSideServer` SSE).
  *
  * Launches a real Akka Persistence JDBC + Akka Projection JDBC `MonarchReadSideBootstrap` on port `8082` with Bearer
  * token `w2b2-e2e-read-token-01`, seeds realistic multi-area / multi-WO / multi-lot state (including BreakpointHold,
  * BusinessHold, Split/JoinWait topology, and Rotation Generation 2), and runs a 3-second Akka Typed timer emitting
  * live Protobuf journal events projected in real time over `/monitor/stream`.
  */
object Wave2b2LiveDemoMain {

  private val log = LoggerFactory.getLogger(getClass)
  private val DemoPort: Int = 8082
  private val ControlDemoPort: Int = 8081
  private val TickInterval: FiniteDuration = 3.seconds
  private val MaxLiveBatches: Int = 40
  private val BatchItems: Long = 4L
  private val BatchAmountMinor: Long = 400L
  private val BatchBytes: Long = 256L

  private val Wo1Id: WorkOrderId = WorkOrderId("WO-LIVE-01")
  private val Wo2Id: WorkOrderId = WorkOrderId("WO-LIVE-02")
  private val OrigLot1Id: OriginalLotId = OriginalLotId("LOT-LIVE-01")
  private val Lot1Id: LotId = LotId("LOT-LIVE-01")
  private val OrigLot2Id: OriginalLotId = OriginalLotId("LOT-LIVE-02")
  private val Lot2Id: LotId = LotId("LOT-LIVE-02")
  private val Area1Id: AreaId = AreaId("AREA-01")
  private val Area2Id: AreaId = AreaId("AREA-02")
  private val Area3Id: AreaId = AreaId("AREA-03")
  private val Eq1Id: EquipmentId = EquipmentId("DEV-01")
  private val Eq2Id: EquipmentId = EquipmentId("DEV-02")
  private val Eq3Id: EquipmentId = EquipmentId("DEV-03")
  private val NodeEntry: NodeId = NodeId("NODE-ENTRY")
  private val NodeProc: NodeId = NodeId("NODE-PROC")

  private sealed trait DemoCommand
  private case object SeedDone extends DemoCommand
  private final case class Lot1TokenReady(tok1: FencingToken) extends DemoCommand
  private final case class Tick(step: Int, activeBatch: Option[ActiveDemoBatch], token: FencingToken)
      extends DemoCommand
  private final case class PullCaptured(
      step: Int,
      pbId: ProcessBatchId,
      eabId: EquipmentAreaBatchId,
      token: FencingToken
  ) extends DemoCommand
  private final case class PreparedReady(
      step: Int,
      pbId: ProcessBatchId,
      eabId: EquipmentAreaBatchId,
      token: FencingToken
  ) extends DemoCommand
  private final case class StartedRunning(
      step: Int,
      pbId: ProcessBatchId,
      eabId: EquipmentAreaBatchId,
      token: FencingToken
  ) extends DemoCommand
  private final case class HostSnapCaptured(
      step: Int,
      batch: ActiveDemoBatch,
      view: EquipmentHostView,
      token: FencingToken
  ) extends DemoCommand
  private final case class ReportedTerminal(
      step: Int,
      batch: ActiveDemoBatch,
      view: EquipmentHostView,
      token: FencingToken
  ) extends DemoCommand
  private final case class DepartedAcked(
      step: Int,
      batch: ActiveDemoBatch,
      view: EquipmentHostView,
      token: FencingToken
  ) extends DemoCommand
  private final case class OutboxSnapCaptured(
      step: Int,
      batch: ActiveDemoBatch,
      outboxIdOpt: Option[FeedbackId],
      token: FencingToken
  ) extends DemoCommand
  private final case class ScheduleNextTick(step: Int, token: FencingToken) extends DemoCommand
  private final case class TokenRefreshed(step: Int, activeBatch: Option[ActiveDemoBatch], token: FencingToken)
      extends DemoCommand

  private final case class ActiveDemoBatch(
      pbId: ProcessBatchId,
      eabId: EquipmentAreaBatchId,
      seqNo: Int
  )

  private val demoHostBehavior: EquipmentBehavior[String, String] = new EquipmentBehavior[String, String] {
    override val capabilities: Set[LifecycleCommandKind] = LifecycleCommandKind.all
    override def prepare(in: String): Future[Either[RejectCode, Unit]] = Future.successful(Right(()))
    override def start(in: String, report: Report): Future[Either[RejectCode, Option[ExternalTicketRef]]] =
      Future.successful(Right(Some(ExternalTicketRef("tkt-live-demo"))))
    override def pause(): Future[Either[RejectCode, Unit]] = Future.successful(Right(()))
    override def resume(): Future[Either[RejectCode, Unit]] = Future.successful(Right(()))
    override def gracefulStop(): Future[Either[RejectCode, Unit]] = Future.successful(Right(()))
    override def abort(): Future[Either[RejectCode, Unit]] = Future.successful(Right(()))
    override def onPassivate(): Future[Either[RejectCode, Unit]] = Future.successful(Right(()))
    override def onRecoveryCompleted(ctx: RecoveryContext[String]): Future[Either[RejectCode, Unit]] =
      Future.successful(Right(()))
  }

  private def demoApiConfig(port: Int): ReadSideApiConfig =
    ReadSideApiConfig
      .create(
        host = "127.0.0.1",
        port = port,
        maxWorkers = 4,
        maxBodyBytes = 4096,
        maxSseClients = 16,
        defaultPageLimit = 100,
        maxPageLimit = 500,
        ssePatchBufferSize = 256,
        sseClientQueueCapacity = 64,
        sseHeartbeatInterval = 5.seconds,
        lagDegradedThresholdMillis = 5000L,
        playSecretKey = TestPlaySecret
      )
      .fold(e => throw new IllegalStateException(e.toString), identity)

  def main(args: Array[String]): Unit = {
    val port = sys.env.get("MONARCH_DEMO_PORT").flatMap(s => scala.util.Try(s.toInt).toOption).getOrElse(DemoPort)
    val (tmpDir, jdbcUrl) = newTempH2JdbcUrl("monarch-w2b2-live-demo-")
    initAllH2Tables(jdbcUrl).fold(e => throw new IllegalStateException(e.toString), identity)

    val (signer, pubEntry) =
      JcaAsymmetricProof
        .generateEcdsaP256("cp-live-demo", "k1")
        .fold(e => throw new IllegalStateException(e.toString), identity)
    val verifier = new KeyRingProofVerifier("cp-live-demo", Vector(pubEntry))
    val areaCap = Capacity.create(200L, 65536L, 60L, 8).fold(e => throw new IllegalStateException(e.toString), identity)
    val conwip =
      WorkOrderConwipLimit.create(200L, Some(65536L)).fold(e => throw new IllegalStateException(e.toString), identity)

    val keepAlive = new java.util.concurrent.CountDownLatch(1)
    val rootBehavior: Behavior[DemoCommand] = Behaviors.setup { ctx =>
      Behaviors.withTimers { timers =>
        val nowFn: () => Instant = () => Instant.now()
        val nowMsFn: () => Long = () => System.currentTimeMillis()
        val ignoreAny = ctx.system.ignoreRef[Any]

        val cpRef = ctx.spawn(
          ControlPlaneActor(
            ReadSideConstants.ControlPlaneSingletonId,
            signer,
            makeControlPlaneSettings(),
            ControlPlaneCallbacks(),
            nowFn
          ),
          "demo-cp"
        )
        val woSettings =
          WorkOrderSettings
            .create(conwip, activationPolicy, 100, 2)
            .fold(e => throw new IllegalStateException(e.toString), identity)
        val wo1Ref = ctx.spawn(WorkOrderEntity(Wo1Id, woSettings, WorkOrderCallbacks(), nowFn), "demo-wo-1")
        val wo2Ref = ctx.spawn(WorkOrderEntity(Wo2Id, woSettings, WorkOrderCallbacks(), nowFn), "demo-wo-2")
        val lot1Ref = ctx.spawn(
          LotEntity(OrigLot1Id, Lot1Id, Wo1Id, makeLotSettings(), verifier, LotCallbacks(), nowFn),
          "demo-lot-1"
        )
        val lot2Ref = ctx.spawn(
          LotEntity(OrigLot2Id, Lot2Id, Wo2Id, makeLotSettings(), verifier, LotCallbacks(), nowFn),
          "demo-lot-2"
        )
        val mgrSettings = EquipmentManagerSettings
          .create(areaCap, GroupingPolicy.WithinWorkOrder(), 1, 2.seconds, 200.millis, 100, 2)
          .fold(e => throw new IllegalStateException(e.toString), identity)
        val mgr1Ref = ctx.spawn(
          EquipmentManager[WholeBatchInput[String], String](Area1Id, mgrSettings, verifier, clock = nowFn),
          "demo-mgr-1"
        )
        val mgr2Ref = ctx.spawn(
          EquipmentManager[WholeBatchInput[String], String](Area2Id, mgrSettings, verifier, clock = nowFn),
          "demo-mgr-2"
        )
        val mgr3Ref = ctx.spawn(
          EquipmentManager[WholeBatchInput[String], String](Area3Id, mgrSettings, verifier, clock = nowFn),
          "demo-mgr-3"
        )
        val host1Ref = ctx.spawn(
          EquipmentHost[String, String](
            Eq1Id,
            Area1Id,
            demoHostBehavior,
            new E2eStringCodec("p.in"),
            new E2eStringCodec("p.fb"),
            verifier,
            makeHostSettings(),
            clock = nowFn
          ),
          "demo-host-1"
        )
        val host2Ref = ctx.spawn(
          EquipmentHost[String, String](
            Eq2Id,
            Area2Id,
            demoHostBehavior,
            new E2eStringCodec("p.in"),
            new E2eStringCodec("p.fb"),
            verifier,
            makeHostSettings(),
            clock = nowFn
          ),
          "demo-host-2"
        )
        val host3Ref = ctx.spawn(
          EquipmentHost[String, String](
            Eq3Id,
            Area3Id,
            demoHostBehavior,
            new E2eStringCodec("p.in"),
            new E2eStringCodec("p.fb"),
            verifier,
            makeHostSettings(),
            clock = nowFn
          ),
          "demo-host-3"
        )

        implicit val askTimeout: Timeout = 10.seconds
        val adminCtx = ControlActorContext("op-admin", ControlPlaneRole.ControlAdmin, "live-demo-init")
        val opsCtx = ControlActorContext("op-demo", ControlPlaneRole.ControlOperator, "live-demo-tok")

        // Step 1: Rotate generation to 2 and ack all 3 areas via ctx.ask (no Either type-erasure collision)
        ctx.ask(
          cpRef,
          (replyTo: akka.actor.typed.ActorRef[Either[RejectCode, UpdateAuthoritativeGeneration]]) =>
            InitiateRotationCommand(RotationScope.SystemScope, Set(Area1Id, Area2Id, Area3Id), None, adminCtx, replyTo)
        ) {
          case scala.util.Success(Right(rotCmd)) =>
            cpRef ! RecordAreaAckCommand(Area1Id, rotCmd.newGeneration, ignoreAny)
            cpRef ! RecordAreaAckCommand(Area2Id, rotCmd.newGeneration, ignoreAny)
            cpRef ! RecordAreaAckCommand(Area3Id, rotCmd.newGeneration, ignoreAny)
            host1Ref ! ApplyGenerationUpdate(rotCmd, ignoreAny)
            host2Ref ! ApplyGenerationUpdate(rotCmd, ignoreAny)
            host3Ref ! ApplyGenerationUpdate(rotCmd, ignoreAny)
            SeedDone
          case other =>
            throw new IllegalStateException(s"Demo rotation failed: $other")
        }

        // Start Play ReadSideServer + Akka Projection JDBC immediately
        val handle = MonarchReadSideBootstrap
          .startFromJdbc(
            ctx.system,
            jdbcUrl,
            "sa",
            "",
            makeProjectionSettings(),
            demoApiConfig(port),
            authenticator,
            configuredAreaCapacities = Map(Area1Id -> areaCap, Area2Id -> areaCap, Area3Id -> areaCap),
            clockMillis = nowMsFn
          )
          .fold(e => throw new IllegalStateException(e.toString), identity)

        val boundPort = handle.boundPort.getOrElse(port)

        // Start real Control-Plane HTTP server on :8081 wired to real ControlPlaneActor + LotEntity/WorkOrderEntity!
        implicit val sysForAsk: ActorSystem[Nothing] = ctx.system
        implicit val ecForHttp: scala.concurrent.ExecutionContext = ctx.system.executionContext
        val lotGateway: LotControlGateway = new LotControlGateway {
          override def releaseBreakpoint(
              workOrderId: WorkOrderId,
              lotId: LotId,
              holdId: HoldId,
              stepToNextOutcome: Boolean,
              actor: ControlActorContext
          ): Future[Either[RejectCode, LotBreakpointActionAck]] = {
            val targetLotRef = if (lotId == Lot1Id) Some(lot1Ref) else if (lotId == Lot2Id) Some(lot2Ref) else None
            val targetWoRef =
              if (workOrderId == Wo1Id) Some(wo1Ref) else if (workOrderId == Wo2Id) Some(wo2Ref) else None
            (targetLotRef, targetWoRef) match {
              case (Some(lRef), Some(wRef)) =>
                lRef
                  .ask[Either[RejectCode, LotMutationReply]](replyTo =>
                    LotCommand.ReleaseBreakpointHoldCommand(lotId, holdId, stepToNextOutcome, replyTo = replyTo)
                  )
                  .flatMap {
                    case Left(err) => Future.successful(Left(err))
                    case Right(reply) =>
                      val drained = reply.primaryEvent.contains("BreakpointDispatchReleased")
                      val woUpdateFut: Future[Unit] =
                        if (drained) {
                          wRef
                            .ask[Either[RejectCode, WorkOrderMutationReply]](replyTo =>
                              WorkOrderCommand.UpdateConwipCommand(
                                countsTowardConservation = true,
                                deltaInFlightItems = 20L,
                                deltaUncertainHeldItems = 0L,
                                deltaPendingBreakpointItems = -20L,
                                deltaCompletedItems = 0L,
                                deltaFailedItems = 0L,
                                deltaInFlightAmountMinor = 2000L,
                                deltaPendingBreakpointAmountMinor = -2000L,
                                deltaActiveWipBytes = 0L,
                                replyTo = replyTo
                              )
                            )
                            .map(_ => ())
                        } else Future.successful(())
                      woUpdateFut.map { _ =>
                        Right(
                          LotBreakpointActionAck(
                            workOrderId = workOrderId,
                            lotId = lotId,
                            holdId = holdId,
                            action = if (stepToNextOutcome) "step-next" else "release",
                            operatorId = actor.operatorId,
                            reason = actor.reason
                          )
                        )
                      }
                  }
              case _ =>
                Future.successful(Left(CoreRejectCodes.harmless(CoreRejectCodes.BreakpointHoldNotFound)))
            }
          }

          override def applyBreakpointDisposition(
              workOrderId: WorkOrderId,
              lotId: LotId,
              holdId: HoldId,
              dispositionSummary: String,
              actor: ControlActorContext
          ): Future[Either[RejectCode, LotBreakpointActionAck]] =
            if (lotId != Lot1Id || workOrderId != Wo1Id) {
              Future.successful(Left(CoreRejectCodes.harmless(CoreRejectCodes.BreakpointHoldNotFound)))
            } else {
              lot1Ref
                .ask[Either[RejectCode, LotMutationReply]](replyTo =>
                  LotCommand.ApplyBreakpointDispositionCommand(
                    lotId = lotId,
                    holdId = holdId,
                    attribution = JudgeAttribution(
                      JudgeId(actor.operatorId),
                      RuleVersion("v1"),
                      ReasonCode("OPERATOR_DISPOSITION")
                    ),
                    pendingItems = 20L,
                    pendingAmountMinor = 2000L,
                    countsTowardConservation = true,
                    isTerminalOutcome = true,
                    replyTo = replyTo
                  )
                )
                .flatMap {
                  case Left(err) => Future.successful(Left(err))
                  case Right(_) =>
                    wo1Ref
                      .ask[Either[RejectCode, WorkOrderMutationReply]](replyTo =>
                        WorkOrderCommand.UpdateConwipCommand(
                          countsTowardConservation = true,
                          deltaInFlightItems = 0L,
                          deltaUncertainHeldItems = 0L,
                          deltaPendingBreakpointItems = -20L,
                          deltaCompletedItems = 20L,
                          deltaFailedItems = 0L,
                          deltaPendingBreakpointAmountMinor = -2000L,
                          deltaCompletedAmountMinor = 2000L,
                          deltaActiveWipBytes = -512L,
                          replyTo = replyTo
                        )
                      )
                      .map { _ =>
                        Right(
                          LotBreakpointActionAck(
                            workOrderId = workOrderId,
                            lotId = lotId,
                            holdId = holdId,
                            action = s"disposition:$dispositionSummary",
                            operatorId = actor.operatorId,
                            reason = actor.reason
                          )
                        )
                      }
                }
            }
        }
        val cpAuth = ControlPlaneAuthenticator.bearer {
          case `ControlToken` => Some(AuthenticatedOperator("op-admin", ControlPlaneRole.ControlAdmin))
          case _ => None
        }
        val cpHttpCfg = ControlPlaneHttpConfig
          .create("127.0.0.1", ControlDemoPort, 10.seconds, 8192, 4, 32)
          .fold(e => throw new IllegalStateException(e.toString), identity)
        val cpRoutes = new ControlPlaneHttpRoutes(
          ReadSideConstants.ControlPlaneSingletonId,
          cpRef,
          cpAuth,
          cpHttpCfg.askTimeout,
          lotGateway
        )
        val cpHttpServer = ControlPlaneHttpServer.start(cpHttpCfg, cpRoutes)

        log.info(
          s"MONARCH_LIVE_DEMO_READY readPort=$boundPort ctrlPort=$ControlDemoPort url=http://127.0.0.1:5173/?token=$ReadToken&ctrlToken=$ControlToken"
        )

        Runtime.getRuntime.addShutdownHook(new Thread(() => {
          cpHttpServer.stop(0)
          handle.stop()
          deleteTempDir(tmpDir)
          keepAlive.countDown()
        }))

        def seedAfterRotation(tok1: FencingToken, tok2: FencingToken): Unit = {
          // 0. Register BP-RULE-GATE on ControlPlaneActor FIRST so BP POLICIES & CONTROL timeline have full audit provenance!
          cpRef ! UpsertBreakpointPolicyCommand(
            BreakpointRuleId("BP-RULE-GATE"),
            BreakpointScopeRequest.LotNodes(Wo1Id, Set(Lot1Id), Set(NodeProc)),
            JudgeAttribution(JudgeId("op-admin"), RuleVersion("v1"), ReasonCode.Breakpoint),
            adminCtx,
            ignoreAny
          )

          // Activate WO-LIVE-01 (with BreakpointHold + Split/JoinWait on LOT-LIVE-01, strictly conserved d=0)
          wo1Ref ! WorkOrderCommand.ActivateWorkOrderCommand(
            ActivationRequest(ActivationKey("ak-live-1"), Wo1Id, "fp-live-1", None),
            Some(conwip),
            Some(20L),
            Some(2000L),
            ignoreAny
          )
          val pb1 = ProcessBatchId("PB-SEED-01")
          wo1Ref ! WorkOrderCommand.AdvanceFeederCursorCommand(
            FeederAdvanceOutcome.Dispatched(
              pb1,
              FeederItemEntry("u-seed-1", 20L, 2000L, 512L, FeederCursor("01", 1L)),
              20L,
              Some(512L)
            ),
            ignoreAny
          )
          lot1Ref ! LotCommand.InitializeLotCommand(
            Lot1Id,
            Wo1Id,
            20L,
            2000L,
            NodeEntry,
            ExecutionTokenId("et-live-1"),
            tok1,
            replyTo = ignoreAny
          )
          lot1Ref ! LotCommand.DispatchProcessBatchCommand(
            pb1,
            NodeEntry,
            ExecutionTokenId("et-live-1"),
            20L,
            2000L,
            isDecisionPoint = true,
            replyTo = ignoreAny
          )
          lot1Ref ! LotCommand.SettleFeedbackCommand(
            feedbackId = FeedbackId("fb-seed-01"),
            processBatchId = pb1,
            nodeId = NodeEntry,
            batchItems = 20L,
            batchAmountMinor = 2000L,
            settlementClass = SettlementClass.Succeeded,
            isTerminalSettlement = false,
            nextHopNodeId = Some(NodeProc),
            nextHopExecutionTokenId = Some(ExecutionTokenId("et-live-1-next")),
            nextHopProcessBatchId = Some(ProcessBatchId("PB-SEED-01-NEXT")),
            nextHopBreakpointRuleIds = Vector(BreakpointRuleId("BP-RULE-GATE")),
            nextHopBreakpointHoldId = Some(HoldId("HOLD-BP-LIVE-01")),
            replyTo = ignoreAny
          )
          wo1Ref ! WorkOrderCommand.UpdateConwipCommand(
            countsTowardConservation = true,
            deltaInFlightItems = -20L,
            deltaUncertainHeldItems = 0L,
            deltaPendingBreakpointItems = 20L,
            deltaCompletedItems = 0L,
            deltaFailedItems = 0L,
            deltaInFlightAmountMinor = -2000L,
            deltaPendingBreakpointAmountMinor = 2000L,
            deltaActiveWipBytes = 0L,
            replyTo = ignoreAny
          )
          lot1Ref ! LotCommand.RecordTopologyEdgeCommand(
            TopologyEdgeRequest.Split(
              parentBranchId = BranchId("br-LOT-LIVE-01-root"),
              childBranchIds = Vector(BranchId("br-LOT-LIVE-01-a"), BranchId("br-LOT-LIVE-01-b")),
              forkId = ForkId("fork-live-1"),
              itemCount = 20L,
              amountMinor = 2000L,
              countsTowardConservation = true,
              addedBranches = 1L,
              conservationPreserved = true
            ),
            ignoreAny
          )
          lot1Ref ! LotCommand.ApplyHoldCommand(
            Lot1Id,
            HoldId("HOLD-QA-LIVE-01"),
            ReasonCode("QUALITY_WATCH"),
            JudgeAttribution(JudgeId("judge-demo-qa"), RuleVersion("v1"), ReasonCode("QUALITY_WATCH")),
            ignoreAny
          )
          lot1Ref ! LotCommand.RecordTopologyEdgeCommand(
            TopologyEdgeRequest.JoinWait(
              forkId = ForkId("fork-live-1"),
              waitingBranchIds = Vector(BranchId("br-LOT-LIVE-01-b")),
              conservationPreserved = true,
              itemCount = 10L,
              amountMinor = 1000L
            ),
            ignoreAny
          )

          // Seed AREA-02 & AREA-03 initial registrations so all 3 areas show realistic occupancy
          val pbArea2 = ProcessBatchId("PB-AREA2-01")
          val manifest2 = BatchManifest(pbArea2, OrigLot1Id, Lot1Id, 12L, 1200L, Vector.empty)
          mgr2Ref ! RegisterBatchCommand(
            AreaBatchRegistration(
              ProcessBatch(pbArea2, Wo1Id, OrigLot1Id, Lot1Id, Area2Id, WholeBatchInput("in-a2", manifest2)),
              512L,
              GroupKey("g-a2")
            ),
            Eq2Id,
            ignoreAny
          )
          val pbArea3 = ProcessBatchId("PB-AREA3-01")
          val manifest3 = BatchManifest(pbArea3, OrigLot1Id, Lot1Id, 8L, 800L, Vector.empty)
          mgr3Ref ! RegisterBatchCommand(
            AreaBatchRegistration(
              ProcessBatch(pbArea3, Wo1Id, OrigLot1Id, Lot1Id, Area3Id, WholeBatchInput("in-a3", manifest3)),
              512L,
              GroupKey("g-a3")
            ),
            Eq3Id,
            ignoreAny
          )

          // Activate WO-LIVE-02 & LOT-LIVE-02 (continuous live ticking flow)
          wo2Ref ! WorkOrderCommand.ActivateWorkOrderCommand(
            ActivationRequest(ActivationKey("ak-live-2"), Wo2Id, "fp-live-2", None),
            Some(conwip),
            Some(MaxLiveBatches.toLong * BatchItems),
            Some(MaxLiveBatches.toLong * BatchAmountMinor),
            ignoreAny
          )
          lot2Ref ! LotCommand.InitializeLotCommand(
            Lot2Id,
            Wo2Id,
            MaxLiveBatches.toLong * BatchItems,
            MaxLiveBatches.toLong * BatchAmountMinor,
            NodeProc,
            ExecutionTokenId("et-live-2"),
            tok2,
            replyTo = ignoreAny
          )
        }

        Behaviors.receiveMessage {
          case SeedDone =>
            ctx.ask(
              cpRef,
              (replyTo: akka.actor.typed.ActorRef[Either[RejectCode, IssueToken]]) =>
                IssueTokenCommand(LotTokenScope(Wo1Id, Lot1Id, None), nowFn().plusSeconds(3600), opsCtx, replyTo)
            ) {
              case scala.util.Success(Right(issued)) => Lot1TokenReady(issued.token)
              case other => throw new IllegalStateException(s"Demo lot1 token failed: $other")
            }
            Behaviors.same

          case Lot1TokenReady(tok1) =>
            ctx.ask(
              cpRef,
              (replyTo: akka.actor.typed.ActorRef[Either[RejectCode, IssueToken]]) =>
                IssueTokenCommand(
                  LotTokenScope(Wo2Id, Lot2Id, Some(Area1Id)),
                  nowFn().plusSeconds(3600),
                  opsCtx,
                  replyTo
                )
            ) {
              case scala.util.Success(Right(issued)) =>
                seedAfterRotation(tok1, issued.token)
                Tick(1, None, issued.token)
              case other =>
                throw new IllegalStateException(s"Demo lot2 token failed: $other")
            }
            Behaviors.same

          case Tick(step, None, tok) if step <= MaxLiveBatches =>
            val pbId = ProcessBatchId(f"PB-LIVE-$step%03d")
            val cursor = FeederCursor("02", step.toLong)
            wo2Ref ! WorkOrderCommand.AdvanceFeederCursorCommand(
              FeederAdvanceOutcome.Dispatched(
                pbId,
                FeederItemEntry(f"u-live-$step%03d", BatchItems, BatchAmountMinor, BatchBytes, cursor),
                BatchItems,
                Some(BatchBytes)
              ),
              ignoreAny
            )
            lot2Ref ! LotCommand.DispatchProcessBatchCommand(
              pbId,
              NodeProc,
              ExecutionTokenId(f"et-live-2-$step%03d"),
              BatchItems,
              BatchAmountMinor,
              isDecisionPoint = false,
              replyTo = ignoreAny
            )
            val manifest = BatchManifest(pbId, OrigLot2Id, Lot2Id, BatchItems, BatchAmountMinor, Vector.empty)
            mgr1Ref ! RegisterBatchCommand(
              AreaBatchRegistration(
                ProcessBatch(pbId, Wo2Id, OrigLot2Id, Lot2Id, Area1Id, WholeBatchInput(s"live-in-$step", manifest)),
                BatchBytes,
                GroupKey("g-live-1")
              ),
              Eq1Id,
              ignoreAny
            )
            ctx.ask[EquipmentManagerCommand[WholeBatchInput[String], String], Either[RejectCode, AreaPullResult]](
              mgr1Ref,
              replyTo => PullBatchCommand[WholeBatchInput[String], String](Eq1Id, grouped = false, None, replyTo)
            ) {
              case scala.util.Success(Right(res)) => PullCaptured(step, pbId, res.equipmentAreaBatchId, tok)
              case _ => ScheduleNextTick(step + 1, tok)
            }
            Behaviors.same

          case PullCaptured(step, pbId, eabId, tok) =>
            ctx.ask[EquipmentHostCommand[String, String], HostCommandReply](
              host1Ref,
              replyTo =>
                PrepareCommand[String, String](Wo2Id, Lot2Id, pbId, NodeProc, eabId, s"live-in-$step", tok, replyTo)
            ) {
              case scala.util.Success(HostCommandReply.TransitionCompleted(EquipmentState.Ready)) =>
                PreparedReady(step, pbId, eabId, tok)
              case other =>
                log.warn(s"Demo PrepareCommand unexpected reply at step=$step: $other")
                ScheduleNextTick(step + 1, tok)
            }
            Behaviors.same

          case PreparedReady(step, pbId, eabId, tok) =>
            ctx.ask[EquipmentHostCommand[String, String], HostCommandReply](
              host1Ref,
              replyTo => StartCommand[String, String](tok, replyTo)
            ) {
              case scala.util.Success(HostCommandReply.TransitionCompleted(EquipmentState.Running)) =>
                StartedRunning(step, pbId, eabId, tok)
              case other =>
                log.warn(s"Demo StartCommand unexpected reply at step=$step: $other")
                ScheduleNextTick(step + 1, tok)
            }
            Behaviors.same

          case StartedRunning(step, pbId, eabId, tok) =>
            timers.startSingleTimer(
              s"settle-$step",
              Tick(step, Some(ActiveDemoBatch(pbId, eabId, step)), tok),
              TickInterval
            )
            Behaviors.same

          case Tick(step, Some(batch), tok) =>
            ctx.ask[EquipmentHostCommand[String, String], EquipmentHostView](
              host1Ref,
              replyTo => GetHostSnapshot[String, String](replyTo)
            ) {
              case scala.util.Success(v) => HostSnapCaptured(step, batch, v, tok)
              case _ => ScheduleNextTick(step + 1, tok)
            }
            Behaviors.same

          case HostSnapCaptured(step, batch, view, tok) =>
            val epoch = view.taskRunEpoch
            ctx.ask[EquipmentHostCommand[String, String], Either[RejectCode, Unit]](
              host1Ref,
              replyTo =>
                ReportFromEquipment[String, String](batch.eabId, epoch, TerminalReport("LIVE_BATCH_OK"), replyTo)
            ) {
              case scala.util.Success(Right(_)) => ReportedTerminal(step, batch, view, tok)
              case other =>
                log.warn(s"Demo ReportFromEquipment unexpected reply at step=$step: $other")
                ScheduleNextTick(step + 1, tok)
            }
            Behaviors.same

          case ReportedTerminal(step, batch, view, tok) =>
            val epoch = view.taskRunEpoch
            ctx.ask[EquipmentHostCommand[String, String], Either[RejectCode, OccupancyTransitionReply]](
              host1Ref,
              replyTo =>
                ReportMaterialDeparted[String, String](
                  MaterialDeparted(Eq1Id, batch.eabId, epoch, needsPostConditioning = false, nowMsFn()),
                  replyTo
                )
            ) {
              case scala.util.Success(Right(_)) => DepartedAcked(step, batch, view, tok)
              case other =>
                log.warn(s"Demo ReportMaterialDeparted unexpected reply at step=$step: $other")
                ScheduleNextTick(step + 1, tok)
            }
            Behaviors.same

          case DepartedAcked(step, batch, _, tok) =>
            mgr1Ref ! ReleaseCapacityCommand(batch.eabId, reconcileUnstarted = false, ignoreAny)
            val fbId = FeedbackId(f"fb-live-$step%03d")
            lot2Ref ! LotCommand.SettleFeedbackCommand(
              feedbackId = fbId,
              processBatchId = batch.pbId,
              nodeId = NodeProc,
              batchItems = BatchItems,
              batchAmountMinor = BatchAmountMinor,
              settlementClass = SettlementClass.Succeeded,
              isTerminalSettlement = true,
              replyTo = ignoreAny
            )
            wo2Ref ! WorkOrderCommand.UpdateConwipCommand(
              countsTowardConservation = true,
              deltaInFlightItems = -BatchItems,
              deltaUncertainHeldItems = 0L,
              deltaPendingBreakpointItems = 0L,
              deltaCompletedItems = BatchItems,
              deltaFailedItems = 0L,
              deltaInFlightAmountMinor = -BatchAmountMinor,
              deltaCompletedAmountMinor = BatchAmountMinor,
              deltaActiveWipBytes = -BatchBytes,
              replyTo = ignoreAny
            )
            ctx.ask[EquipmentHostCommand[String, String], EquipmentHostView](
              host1Ref,
              replyTo => GetHostSnapshot[String, String](replyTo)
            ) {
              case scala.util.Success(freshView) =>
                OutboxSnapCaptured(step, batch, freshView.pendingOutboxIds.lastOption, tok)
              case _ =>
                OutboxSnapCaptured(step, batch, None, tok)
            }
            Behaviors.same

          case OutboxSnapCaptured(step, batch, outboxIdOpt, tok) =>
            outboxIdOpt.foreach { outboxFb =>
              host1Ref ! ReceiveFeedbackAck(FeedbackAck(batch.pbId, outboxFb), ignoreAny)
            }
            if (step % 3 == 0) {
              ctx.ask(
                cpRef,
                (replyTo: akka.actor.typed.ActorRef[Either[RejectCode, IssueToken]]) =>
                  IssueTokenCommand(
                    LotTokenScope(Wo2Id, Lot2Id, Some(Area1Id)),
                    nowFn().plusSeconds(3600),
                    opsCtx,
                    replyTo
                  )
              ) {
                case scala.util.Success(Right(issued)) => TokenRefreshed(step + 1, None, issued.token)
                case _ => ScheduleNextTick(step + 1, tok)
              }
            } else {
              timers.startSingleTimer(s"next-$step", Tick(step + 1, None, tok), TickInterval)
            }
            Behaviors.same

          case ScheduleNextTick(nextStep, tok) =>
            timers.startSingleTimer(s"retry-$nextStep", Tick(nextStep, None, tok), TickInterval)
            Behaviors.same

          case TokenRefreshed(nextStep, active, freshTok) =>
            timers.startSingleTimer(s"next-tok-$nextStep", Tick(nextStep, active, freshTok), TickInterval)
            Behaviors.same

          case Tick(step, None, tok) =>
            ctx.ask(
              cpRef,
              (replyTo: akka.actor.typed.ActorRef[Either[RejectCode, IssueToken]]) =>
                IssueTokenCommand(
                  LotTokenScope(Wo1Id, Lot1Id, Some(Area1Id)),
                  nowFn().plusSeconds(3600),
                  opsCtx,
                  replyTo
                )
            ) {
              case scala.util.Success(Right(issued)) => TokenRefreshed(step + 1, None, issued.token)
              case _ => ScheduleNextTick(step + 1, tok)
            }
            Behaviors.same
        }
      }
    }

    val system =
      ActorSystem(rootBehavior, s"monarch-live-demo-${UUID.randomUUID().toString}", buildH2JdbcConfig(jdbcUrl))
    try keepAlive.await()
    finally system.terminate()
  }
}

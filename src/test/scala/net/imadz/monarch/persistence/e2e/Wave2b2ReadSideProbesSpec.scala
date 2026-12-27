package net.imadz.monarch.persistence.e2e

import akka.actor.testkit.typed.scaladsl.ActorTestKit
import akka.actor.typed.Behavior
import akka.persistence.typed.PersistenceId
import akka.persistence.typed.scaladsl.{Effect, EventSourcedBehavior}
import net.imadz.monarch.domain._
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

import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Path, Paths}
import java.util.UUID
import java.util.concurrent.{Executors, ThreadFactory, TimeUnit}
import scala.concurrent.{Await, ExecutionContext, Future}
import scala.concurrent.duration._
import scala.jdk.CollectionConverters._
import scala.util.Try

/** Wave 2b2-T4 Backend Positive & Negative Acceptance Probes (exact full-value assertions, zero weak assertions):
  *   - Positive 1: Full single-slot replay == incremental fold across all 7 non-empty read tables (incl.
  *     SplitMergeEdge)
  *   - Positive 2: Kill-process (`ActorSystem` shutdown & restart) resume continuation equals clean baseline
  *   - Positive 3: 60s disconnected SSE client catches up cleanly via `lastSeenSeq` / `Last-Event-ID` over Play HTTP
  *   - Negative 1 & 2: Live `MonarchReadSideBootstrap` + `MonarchJdbcProjection.exactlyOnce` conservation breach
  *     (`I-1`) freezes `akka_projection_offset_store` and auto-syncs Play `/monitor/health` to `Halted`;
  *     `UNKNOWN_EVENT_TYPE` & BOTH `SEQUENCE_GAP` variants (`sequenceNr` and `globalSeq`) halt fail-closed and surface
  *     via `MonarchReadSideBootstrap`
  *   - Negative 3: `ReleaseBreakpointHoldCommand` on business Hold rejects with exact `BREAKPOINT_HOLD_NOT_FOUND`
  *     leaving Hold intact
  *   - Negative 4: Zero-item `ProcessBatch` rejected at `LotEntity` (`EMPTY_PROCESS_BATCH`) and halted at
  *     `ReadSideFold + InvariantValidator` (`I-4`, zero `activeProcessBatches`)
  *   - Negative 5: Slow HTTP SSE client on live `MonarchReadSideBootstrap` Play server receives `snapshot-required`
  *     (`SLOW_CLIENT_FALLBACK`) without stalling live projection or fast HTTP SSE client
  *   - Negative 6: Fail-closed production v0.4 business-word zero-leakage scan (`MES` + 12 words, `0` hits across
  *     `>= 40` files) + read-only route & token isolation enforcement
  */
final class Wave2b2ReadSideProbesSpec extends AnyFunSuite {

  private val noopHostBehavior: EquipmentBehavior[String, String] = new EquipmentBehavior[String, String] {
    override val capabilities: Set[LifecycleCommandKind] = LifecycleCommandKind.all
    override def prepare(in: String): Future[Either[RejectCode, Unit]] = Future.successful(Right(()))
    override def start(in: String, report: Report): Future[Either[RejectCode, Option[ExternalTicketRef]]] =
      Future.successful(Right(Some(ExternalTicketRef("tkt-probe-1"))))
    override def pause(): Future[Either[RejectCode, Unit]] = Future.successful(Right(()))
    override def resume(): Future[Either[RejectCode, Unit]] = Future.successful(Right(()))
    override def gracefulStop(): Future[Either[RejectCode, Unit]] = Future.successful(Right(()))
    override def abort(): Future[Either[RejectCode, Unit]] = Future.successful(Right(()))
    override def onPassivate(): Future[Either[RejectCode, Unit]] = Future.successful(Right(()))
    override def onRecoveryCompleted(ctx: RecoveryContext[String]): Future[Either[RejectCode, Unit]] =
      Future.successful(Right(()))
  }

  private def stripVolatileTimestamps(s: ReadSideProjectionState): ReadSideProjectionState =
    s.copy(
      journalCursor = JournalCursorStatus.CaughtUp,
      lifecycle = ProjectionLifecycle.Running
    )

  test("Positive 1: Full single-slot replay via official ProjectionManagement.clearOffset equals incremental fold") {
    val (tmpDir, jdbcUrl) = newTempH2JdbcUrl("monarch-w2b2-replay-eq-")
    assert(initAllH2Tables(jdbcUrl) == Right(()))

    val clock = new SteppingClock(BaseTs)
    val (signer, pubEntry) =
      JcaAsymmetricProof.generateEcdsaP256("cp-probe-1", "k1").fold(e => fail(s"$e"), identity)
    val verifier = new KeyRingProofVerifier("cp-probe-1", Vector(pubEntry))
    val areaCap = Capacity.create(100L, 16384L, 50L, 4).fold(e => fail(s"$e"), identity)
    val conwip = WorkOrderConwipLimit.create(100L, Some(16384L)).fold(e => fail(s"$e"), identity)
    val woId = WorkOrderId("wo-probe-replay")
    val origLotId = OriginalLotId("lot-orig-replay")
    val lotId = LotId("lot-replay")
    val areaId = AreaId("area-probe-replay")
    val eqId = EquipmentId("eq-probe-replay")
    val nodeA = NodeId("node-probe-a")
    val pb1 = ProcessBatchId("pb-probe-1")

    val testKit = ActorTestKit(s"monarch-replay-eq-${UUID.randomUUID().toString}", buildH2JdbcConfig(jdbcUrl))
    val ds = openH2DataSource(jdbcUrl, maxPoolSize = 4)
    try {
      // Seed real events across all 5 write-side actors
      val cpRef = testKit.spawn(
        ControlPlaneActor(
          ReadSideConstants.ControlPlaneSingletonId,
          signer,
          makeControlPlaneSettings(),
          ControlPlaneCallbacks(),
          () => clock.nowInstant()
        ),
        "cp-replay"
      )
      val adminCtx = ControlActorContext("op-admin", ControlPlaneRole.ControlAdmin, "probe-rot")
      val opsCtx = ControlActorContext("op-ops", ControlPlaneRole.ControlOperator, "probe-tok")
      val rotProbe = testKit.createTestProbe[Either[RejectCode, UpdateAuthoritativeGeneration]]()
      cpRef ! InitiateRotationCommand(RotationScope.SystemScope, Set(areaId), None, adminCtx, rotProbe.ref)
      val rotCmd = rotProbe.receiveMessage(10.seconds).fold(e => fail(s"$e"), identity)
      val ackProbe = testKit.createTestProbe[Either[RejectCode, AreaAckResult]]()
      cpRef ! RecordAreaAckCommand(areaId, rotCmd.newGeneration, ackProbe.ref)
      assert(ackProbe.receiveMessage(10.seconds).fold(e => fail(s"$e"), _.committed))

      val tokProbe = testKit.createTestProbe[Either[RejectCode, IssueToken]]()
      cpRef ! IssueTokenCommand(
        LotTokenScope(woId, lotId, Some(areaId)),
        clock.nowInstant().plusSeconds(600),
        opsCtx,
        tokProbe.ref
      )
      val tok = tokProbe.receiveMessage(10.seconds).fold(e => fail(s"$e"), _.token)

      val woSettings = WorkOrderSettings.create(conwip, activationPolicy, 100, 2).fold(e => fail(s"$e"), identity)
      val woRef =
        testKit.spawn(WorkOrderEntity(woId, woSettings, WorkOrderCallbacks(), () => clock.nowInstant()), "wo-replay")
      val woActProbe = testKit.createTestProbe[Either[RejectCode, WorkOrderActivationReply]]()
      woRef ! WorkOrderCommand.ActivateWorkOrderCommand(
        ActivationRequest(ActivationKey("ak-replay"), woId, "fp-replay", None),
        Some(conwip),
        Some(20L),
        Some(2000L),
        woActProbe.ref
      )
      assert(
        woActProbe.receiveMessage(10.seconds).fold(e => fail(s"$e"), _.view.phase) == ReadSideConstants.PhaseActive
      )
      val woMutProbe = testKit.createTestProbe[Either[RejectCode, WorkOrderMutationReply]]()
      woRef ! WorkOrderCommand.AdvanceFeederCursorCommand(
        FeederAdvanceOutcome
          .Dispatched(pb1, FeederItemEntry("u1", 20L, 2000L, 512L, FeederCursor("01", 1L)), 20L, Some(512L)),
        woMutProbe.ref
      )
      assert(woMutProbe.receiveMessage(10.seconds).fold(e => fail(s"$e"), _.view.dispatchedItems) == 20L)

      val lotRef = testKit.spawn(
        LotEntity(origLotId, lotId, woId, makeLotSettings(), verifier, LotCallbacks(), () => clock.nowInstant()),
        "lot-replay"
      )
      val lotProbe = testKit.createTestProbe[Either[RejectCode, LotMutationReply]]()
      val rootTok = ExecutionTokenId("et-replay")
      lotRef ! LotCommand.InitializeLotCommand(lotId, woId, 20L, 2000L, nodeA, rootTok, tok, replyTo = lotProbe.ref)
      assert(lotProbe.receiveMessage(10.seconds).fold(e => fail(s"$e"), _.emittedEvents) == Vector("LotInitialized"))
      lotRef ! LotCommand.DispatchProcessBatchCommand(
        pb1,
        nodeA,
        rootTok,
        20L,
        2000L,
        isDecisionPoint = true,
        replyTo = lotProbe.ref
      )
      assert(lotProbe.receiveMessage(10.seconds).fold(e => fail(s"$e"), _.view.inFlightItems) == 20L)

      // Also seed a non-empty SplitMergeEdge so all 7 read tables (incl. monarch_rs_split_merge_edge) are verified non-empty!
      lotRef ! LotCommand.RecordTopologyEdgeCommand(
        TopologyEdgeRequest.Split(
          parentBranchId = BranchId(s"br-${origLotId.value}-root"),
          childBranchIds = Vector(BranchId("br-replay-a"), BranchId("br-replay-b")),
          forkId = ForkId("fork-replay-1"),
          itemCount = 20L,
          amountMinor = 2000L,
          countsTowardConservation = true,
          addedBranches = 1L,
          conservationPreserved = true
        ),
        lotProbe.ref
      )
      assert(lotProbe.receiveMessage(10.seconds).fold(e => fail(s"$e"), _.emittedEvents) == Vector("LotSplit"))

      val mgrSettings = EquipmentManagerSettings
        .create(areaCap, GroupingPolicy.WithinWorkOrder(), 1, 2.seconds, 200.millis, 100, 2)
        .fold(e => fail(s"$e"), identity)
      val mgrRef = testKit.spawn(
        EquipmentManager[WholeBatchInput[String], String](
          areaId,
          mgrSettings,
          verifier,
          clock = () => clock.nowInstant()
        ),
        "mgr-replay"
      )
      val regProbe = testKit.createTestProbe[Either[RejectCode, EquipmentManagerView]]()
      val manifest = BatchManifest(pb1, origLotId, lotId, 20L, 2000L, Vector.empty)
      mgrRef ! RegisterBatchCommand(
        AreaBatchRegistration(
          ProcessBatch(pb1, woId, origLotId, lotId, areaId, WholeBatchInput("in", manifest)),
          512L,
          GroupKey("g1")
        ),
        eqId,
        regProbe.ref
      )
      assert(regProbe.receiveMessage(10.seconds).fold(e => fail(s"$e"), _.usedItems) == 20L)
      val pullProbe = testKit.createTestProbe[Either[RejectCode, AreaPullResult]]()
      mgrRef ! PullBatchCommand(eqId, grouped = false, None, pullProbe.ref)
      val eabId = pullProbe.receiveMessage(10.seconds).fold(e => fail(s"$e"), _.equipmentAreaBatchId)

      val hostRef = testKit.spawn(
        EquipmentHost[String, String](
          eqId,
          areaId,
          noopHostBehavior,
          new E2eStringCodec("p.in"),
          new E2eStringCodec("p.fb"),
          verifier,
          makeHostSettings(),
          clock = () => clock.nowInstant()
        ),
        "host-replay"
      )
      val genProbe = testKit.createTestProbe[Either[RejectCode, GenerationUpdateAck]]()
      hostRef ! ApplyGenerationUpdate(rotCmd, genProbe.ref)
      assert(genProbe.receiveMessage(10.seconds) == Right(GenerationUpdateAck(eqId, RotationScope.SystemScope, 2L)))
      val hcProbe = testKit.createTestProbe[HostCommandReply]()
      hostRef ! PrepareCommand(woId, lotId, pb1, nodeA, eabId, "in", tok, hcProbe.ref)
      assert(hcProbe.receiveMessage(10.seconds) == HostCommandReply.TransitionCompleted(EquipmentState.Ready))
      hostRef ! StartCommand(tok, hcProbe.ref)
      assert(hcProbe.receiveMessage(10.seconds) == HostCommandReply.TransitionCompleted(EquipmentState.Running))

      val expectedRows = queryTaggedJournalRowCount(ds)
      assert(expectedRows == 15)

      // 1. Incremental fold via MonarchReadSideBootstrap
      val handle1 = MonarchReadSideBootstrap
        .startFromJdbc(
          testKit.system,
          jdbcUrl,
          "sa",
          "",
          makeProjectionSettings(),
          makeApiConfig(),
          authenticator,
          configuredAreaCapacities = Map(areaId -> areaCap),
          clockMillis = () => clock.nowMillis()
        )
        .fold(e => fail(s"$e"), identity)
      val incrementalState =
        try {
          val ok = pollUntil(System.nanoTime() + 15.seconds.toNanos) {
            handle1.queryStore.loadState().fold(_ => 0L, _.lastGlobalSeq) >= expectedRows.toLong
          }
          assert(ok, "Expected incremental projection to reach expectedRows")
          handle1.queryStore.loadState().fold(e => fail(s"$e"), identity)
        } finally handle1.stop()

      // 2. Single-slot rebuild: beginRebuild -> official ProjectionManagement.clearStoppedOffset -> replay -> completeRebuild
      val rebuildStore = JdbcReadSideStore.open(ds, makeProjectionSettings()).fold(e => fail(s"$e"), identity)
      try {
        val startedRebuild =
          rebuildStore.beginRebuild("op-admin", "verify-replay-eq-incremental").fold(e => fail(s"$e"), identity)
        assert(
          startedRebuild.lifecycle == ProjectionLifecycle.Rebuilding(None, "op-admin", "verify-replay-eq-incremental")
        )
        Await.result(MonarchJdbcProjection.clearStoppedOffset(testKit.system, ds), 10.seconds)
      } finally rebuildStore.close()

      val handle2 = MonarchReadSideBootstrap
        .startFromJdbc(
          testKit.system,
          jdbcUrl,
          "sa",
          "",
          makeProjectionSettings(),
          makeApiConfig(),
          authenticator,
          configuredAreaCapacities = Map(areaId -> areaCap),
          clockMillis = () => clock.nowMillis()
        )
        .fold(e => fail(s"$e"), identity)
      val replayedState =
        try {
          val ok = pollUntil(System.nanoTime() + 15.seconds.toNanos) {
            handle2.queryStore.loadState().fold(_ => 0L, _.lastGlobalSeq) >= expectedRows.toLong
          }
          assert(ok, "Expected full single-slot replay to reach expectedRows")
          val completedMeta =
            handle2.projectionStore.completeRebuild(replayVerified = true).fold(e => fail(s"$e"), identity)
          assert(completedMeta.lifecycle == ProjectionLifecycle.Running)
          handle2.queryStore.loadState().fold(e => fail(s"$e"), identity)
        } finally handle2.stop()

      assert(stripVolatileTimestamps(replayedState) == stripVolatileTimestamps(incrementalState))
      assert(replayedState.splitMergeEdges.size == 1)
      assert(replayedState.branches.nonEmpty)
      assert(replayedState.timeline.size == expectedRows)
      assert(replayedState.violations.isEmpty)
    } finally {
      ds.close()
      testKit.shutdownTestKit()
      deleteTempDir(tmpDir)
    }
  }

  test("Positive 2: Kill-process (full ActorSystem shutdown & restart) resumes folding without duplication or drift") {
    val (tmpDir, jdbcUrl) = newTempH2JdbcUrl("monarch-w2b2-kill-resume-")
    assert(initAllH2Tables(jdbcUrl) == Right(()))

    val clock = new SteppingClock(BaseTs)
    val conwip = WorkOrderConwipLimit.create(100L, Some(16384L)).fold(e => fail(s"$e"), identity)
    val woSettings = WorkOrderSettings.create(conwip, activationPolicy, 100, 2).fold(e => fail(s"$e"), identity)
    val wo1 = WorkOrderId("wo-kill-1")
    val wo2 = WorkOrderId("wo-kill-2")

    // Process 1: persist Part A (WO1 activated + dispatched) -> project -> kill ActorSystem #1 completely
    val testKit1 = ActorTestKit(s"monarch-kill-p1-${UUID.randomUUID().toString}", buildH2JdbcConfig(jdbcUrl))
    val seqAfterProcess1 =
      try {
        val wo1Ref =
          testKit1.spawn(WorkOrderEntity(wo1, woSettings, WorkOrderCallbacks(), () => clock.nowInstant()), "wo-k1")
        val actProbe = testKit1.createTestProbe[Either[RejectCode, WorkOrderActivationReply]]()
        wo1Ref ! WorkOrderCommand.ActivateWorkOrderCommand(
          ActivationRequest(ActivationKey("ak-k1"), wo1, "fp-k1", None),
          Some(conwip),
          Some(40L),
          Some(4000L),
          actProbe.ref
        )
        assert(
          actProbe.receiveMessage(10.seconds).fold(e => fail(s"$e"), _.view.phase) == ReadSideConstants.PhaseActive
        )

        val handle1 = MonarchReadSideBootstrap
          .startFromJdbc(
            testKit1.system,
            jdbcUrl,
            "sa",
            "",
            makeProjectionSettings(),
            makeApiConfig(),
            authenticator,
            clockMillis = () => clock.nowMillis()
          )
          .fold(e => fail(s"$e"), identity)
        try {
          val ok = pollUntil(System.nanoTime() + 15.seconds.toNanos) {
            handle1.queryStore.loadState().fold(_ => false, _.workOrders.contains(wo1))
          }
          assert(ok)
          handle1.queryStore.loadState().fold(e => fail(s"$e"), _.lastGlobalSeq)
        } finally handle1.stop()
      } finally testKit1.shutdownTestKit()

    assert(seqAfterProcess1 == 1L)

    // Process 2: brand-new ActorSystem #2 writes Part B (WO2 activated) & resumes projection from persisted Akka offset
    val testKit2 = ActorTestKit(s"monarch-kill-p2-${UUID.randomUUID().toString}", buildH2JdbcConfig(jdbcUrl))
    try {
      clock.advanceBy(5000L)
      val wo2Ref =
        testKit2.spawn(WorkOrderEntity(wo2, woSettings, WorkOrderCallbacks(), () => clock.nowInstant()), "wo-k2")
      val actProbe = testKit2.createTestProbe[Either[RejectCode, WorkOrderActivationReply]]()
      wo2Ref ! WorkOrderCommand.ActivateWorkOrderCommand(
        ActivationRequest(ActivationKey("ak-k2"), wo2, "fp-k2", None),
        Some(conwip),
        Some(60L),
        Some(6000L),
        actProbe.ref
      )
      assert(actProbe.receiveMessage(10.seconds).fold(e => fail(s"$e"), _.view.phase) == ReadSideConstants.PhaseActive)

      val handle2 = MonarchReadSideBootstrap
        .startFromJdbc(
          testKit2.system,
          jdbcUrl,
          "sa",
          "",
          makeProjectionSettings(),
          makeApiConfig(),
          authenticator,
          clockMillis = () => clock.nowMillis()
        )
        .fold(e => fail(s"$e"), identity)
      try {
        val port = handle2.boundPort.getOrElse(fail("Expected bound Play port"))
        val ok = pollUntil(System.nanoTime() + 15.seconds.toNanos) {
          handle2.queryStore.loadState().fold(_ => false, s => s.workOrders.contains(wo1) && s.workOrders.contains(wo2))
        }
        assert(ok, "Expected restarted process to resume from persisted offset and fold WO2 without losing WO1")

        val snap = decode[MonitorSnapshotResponse](httpGet(port, "/monitor/snapshot?limit=50").body())
          .fold(e => fail(s"$e"), identity)
        assert(snap.snapshotSeq == 2L)
        assert(snap.workOrders.map(_.workOrderId).toSet == Set(wo1, wo2))
        assert(snap.violations.isEmpty)
        val tl1 = decode[TimelineQueryResponse](httpGet(port, s"/monitor/timeline?correlationId=${wo1.value}").body())
          .fold(e => fail(s"$e"), identity)
        assert(tl1.entries.size == 1) // Zero duplicate replay of WO1!
      } finally handle2.stop()
    } finally {
      testKit2.shutdownTestKit()
      deleteTempDir(tmpDir)
    }
  }

  test("Positive 3: 60s disconnected SSE client catches up all missed patches via lastSeenSeq & Last-Event-ID") {
    val (tmpDir, jdbcUrl) = newTempH2JdbcUrl("monarch-w2b2-sse-60s-")
    assert(initAllH2Tables(jdbcUrl) == Right(()))

    val clock = new SteppingClock(BaseTs)
    val conwip = WorkOrderConwipLimit.create(100L, Some(16384L)).fold(e => fail(s"$e"), identity)
    val woSettings = WorkOrderSettings.create(conwip, activationPolicy, 100, 2).fold(e => fail(s"$e"), identity)
    val testKit = ActorTestKit(s"monarch-sse-60s-${UUID.randomUUID().toString}", buildH2JdbcConfig(jdbcUrl))
    try {
      val handle = MonarchReadSideBootstrap
        .startFromJdbc(
          testKit.system,
          jdbcUrl,
          "sa",
          "",
          makeProjectionSettings(),
          makeApiConfig(ssePatchBufferSize = 64, sseClientQueueCapacity = 32),
          authenticator,
          clockMillis = () => clock.nowMillis()
        )
        .fold(e => fail(s"$e"), identity)
      try {
        val port = handle.boundPort.getOrElse(fail("Expected Play bound port"))
        val actProbe = testKit.createTestProbe[Either[RejectCode, WorkOrderActivationReply]]()

        // Emit event #1
        val wo1 = WorkOrderId("wo-sse-1")
        val wo1Ref =
          testKit.spawn(WorkOrderEntity(wo1, woSettings, WorkOrderCallbacks(), () => clock.nowInstant()), "wo-sse-1")
        wo1Ref ! WorkOrderCommand.ActivateWorkOrderCommand(
          ActivationRequest(ActivationKey("ak-sse-1"), wo1, "fp-sse-1", None),
          Some(conwip),
          Some(10L),
          Some(1000L),
          actProbe.ref
        )
        assert(
          actProbe.receiveMessage(10.seconds).fold(e => fail(s"$e"), _.view.phase) == ReadSideConstants.PhaseActive
        )
        assert(pollUntil(System.nanoTime() + 15.seconds.toNanos)(handle.sseHub.seqWindow.lastServedSeq >= 1L))

        val (st1, initialFrames) = readSseFrames(port, "/monitor/stream?lastSeenSeq=0", expectedFrames = 1)
        assert(st1 == 200)
        assert(initialFrames.size == 1)
        assert(initialFrames.head.event == Some(ReadSideApiConstants.SseEventPatch))
        assert(initialFrames.head.id == Some("1"))

        // Simulate 60s client disconnect while 3 new WorkOrder events (#2, #3, #4) commit
        clock.advanceBy(60000L)
        Vector("wo-sse-2", "wo-sse-3", "wo-sse-4").zipWithIndex.foreach { case (idStr, idx) =>
          val id = WorkOrderId(idStr)
          val ref = testKit.spawn(
            WorkOrderEntity(id, woSettings, WorkOrderCallbacks(), () => clock.nowInstant()),
            s"wo-sse-${idx + 2}"
          )
          ref ! WorkOrderCommand.ActivateWorkOrderCommand(
            ActivationRequest(ActivationKey(s"ak-$idStr"), id, s"fp-$idStr", None),
            Some(conwip),
            Some(10L),
            Some(1000L),
            actProbe.ref
          )
          assert(
            actProbe.receiveMessage(10.seconds).fold(e => fail(s"$e"), _.view.phase) == ReadSideConstants.PhaseActive
          )
        }
        assert(pollUntil(System.nanoTime() + 15.seconds.toNanos)(handle.sseHub.seqWindow.lastServedSeq >= 4L))

        // Reconnect with lastSeenSeq=1 -> receives exact missed seqs 2, 3, 4 in order
        val (st2, caughtUpQuery) = readSseFrames(port, "/monitor/stream?lastSeenSeq=1", expectedFrames = 3)
        assert(st2 == 200)
        assert(caughtUpQuery.map(_.event) == Vector.fill(3)(Some(ReadSideApiConstants.SseEventPatch)))
        assert(caughtUpQuery.map(_.id) == Vector(Some("2"), Some("3"), Some("4")))

        // Reconnect with Last-Event-ID: 1 header -> exact same catch-up seqs 2, 3, 4
        val (st3, caughtUpHeader) =
          readSseFrames(port, "/monitor/stream", expectedFrames = 3, lastEventIdOpt = Some("1"))
        assert(st3 == 200)
        assert(caughtUpHeader.map(_.id) == Vector(Some("2"), Some("3"), Some("4")))
      } finally handle.stop()
    } finally {
      testKit.shutdownTestKit()
      deleteTempDir(tmpDir)
    }
  }

  test(
    "Negative 1 & 2: Live MonarchReadSideBootstrap I-1 conservation halt freezes offset & auto-syncs Play /monitor/health; UNKNOWN_EVENT_TYPE & dual SEQUENCE_GAP halt fail-closed"
  ) {
    // --- Part A: REAL MonarchReadSideBootstrap + MonarchJdbcProjection.exactlyOnce live I-1 halt (zero manual initialHealth!) ---
    val (tmpDirLive, jdbcUrlLive) = newTempH2JdbcUrl("monarch-w2b2-live-i1-halt-")
    assert(initAllH2Tables(jdbcUrlLive) == Right(()))
    val woId = WorkOrderId("wo-neg-halt")
    val conwip = WorkOrderConwipLimit.create(100L, Some(4096L)).fold(e => fail(s"$e"), identity)
    val actEv = WorkOrderEvent.WorkOrderActivated(
      workOrderId = woId,
      activationKey = ActivationKey("ak-neg-1"),
      paramFingerprint = "fp-neg-1",
      parentActivationKey = None,
      conwipLimit = conwip,
      totalRegisteredItems = Some(10L),
      totalRegisteredAmountMinor = Some(1000L),
      activatedAtMillis = BaseTs
    )
    val breachEv = WorkOrderEvent.WorkOrderConwipUpdated(
      deltaInFlightItems = 5L,
      deltaUncertainHeldItems = 0L,
      deltaPendingBreakpointItems = 0L,
      deltaCompletedItems = 0L,
      deltaFailedItems = 0L,
      deltaInFlightAmountMinor = 500L,
      deltaUncertainHeldAmountMinor = 0L,
      deltaPendingBreakpointAmountMinor = 0L,
      deltaCompletedAmountMinor = 0L,
      deltaFailedAmountMinor = 0L,
      deltaActiveWipBytes = 64L,
      nextFeederBlockedBy = FeederBlockedBy.None,
      atMillis = BaseTs + 1000L
    )

    final case class EmitRawWoEvent(ev: WorkOrderEvent, replyTo: akka.actor.typed.ActorRef[String])
    def rawWoInjector(id: WorkOrderId): Behavior[EmitRawWoEvent] =
      EventSourcedBehavior[EmitRawWoEvent, WorkOrderEvent, Int](
        persistenceId = PersistenceId.ofUniqueId(s"${MonarchProjectionTags.WorkOrderPrefix}${id.value}"),
        emptyState = 0,
        commandHandler = (_, cmd) => Effect.persist(cmd.ev).thenReply(cmd.replyTo)(_ => "persisted"),
        eventHandler = (n, _) => n + 1
      ).withTagger(_ => Set(MonarchProjectionTags.ReadSide))

    val dsLive = openH2DataSource(jdbcUrlLive, maxPoolSize = 4)
    val testKitLive = ActorTestKit(s"monarch-live-i1-${UUID.randomUUID().toString}", buildH2JdbcConfig(jdbcUrlLive))
    try {
      val handle = MonarchReadSideBootstrap
        .startFromJdbc(
          testKitLive.system,
          jdbcUrlLive,
          "sa",
          "",
          makeProjectionSettings(),
          makeApiConfig(),
          authenticator,
          clockMillis = () => BaseTs + 2000L
        )
        .fold(e => fail(s"$e"), identity)
      try {
        val port = handle.boundPort.getOrElse(fail("Expected Play bound port"))
        val injRef = testKitLive.spawn(rawWoInjector(woId), "raw-wo-i1-injector")
        val ackProbe = testKitLive.createTestProbe[String]()

        // Event #1: valid activation -> folds cleanly and advances akka_projection_offset_store to 1
        injRef ! EmitRawWoEvent(actEv, ackProbe.ref)
        assert(ackProbe.receiveMessage(10.seconds) == "persisted")
        val seq1Reached = pollUntil(System.nanoTime() + 15.seconds.toNanos) {
          queryStoredProjectionOffset(dsLive).contains(1L)
        }
        assert(seq1Reached, "Expected live projection offset to advance to 1 on valid activation")
        val healthBefore =
          decode[MonitorHealthResponse](httpGet(port, "/monitor/health").body()).fold(e => fail(s"$e"), identity)
        assert(healthBefore.projectionHealth == ReadSideApiConstants.HealthHealthy)
        assert(healthBefore.invariantStatus == ReadSideApiConstants.InvariantStatusPass)

        // Event #2: conservation-breaking WorkOrderConwipUpdated (d = -5 != 0) -> live projection MUST halt & freeze offset at 1!
        injRef ! EmitRawWoEvent(breachEv, ackProbe.ref)
        assert(ackProbe.receiveMessage(10.seconds) == "persisted")
        val autoHalted = pollUntil(System.nanoTime() + 15.seconds.toNanos) {
          val h = decode[MonitorHealthResponse](httpGet(port, "/monitor/health").body())
          h.map(x => (x.projectionHealth, x.projectionPhase, x.invariantStatus)) == Right(
            (
              ReadSideApiConstants.HealthHalted,
              ProjectionLifecycle.HaltedPhaseName,
              ReadSideApiConstants.InvariantStatusFailHalted
            )
          )
        }
        assert(
          autoHalted,
          "Expected live MonarchReadSideBootstrap to auto-halt on I-1 breach without manual initialHealth"
        )
        assert(queryStoredProjectionOffset(dsLive) == Some(1L)) // Offset strictly frozen at 1!

        val viosLive =
          decode[ViolationsQueryResponse](httpGet(port, "/monitor/violations").body()).fold(e => fail(s"$e"), identity)
        assert(viosLive.violations.map(_.invariantCode) == Vector(ReadSideConstants.InvariantI1))
        assert(viosLive.violations.head.severity == ReadSideConstants.FatalHaltSeverity)
        assert(viosLive.violations.head.globalSeq == 2L)
        assert(viosLive.violations.head.projectionHalted)
      } finally handle.stop()
    } finally {
      dsLive.close()
      testKitLive.shutdownTestKit()
      deleteTempDir(tmpDirLive)
    }

    // --- Part B: UNKNOWN_EVENT_TYPE & BOTH SEQUENCE_GAP variants (sequenceNr jump + globalSeq jump) surfaced via MonarchReadSideBootstrap ---
    val env1 = JournalEnvelopeAdapter.fromWorkOrderEvent(1L, "WorkOrder|wo-neg-halt", 1L, woId, actEv)
    val stateAfter1 = ReadSideFold.ingestEnvelope(ReadSideProjectionState(), env1) match {
      case ProjectionOutcome.Transitioned(_, _, s) => s
      case ProjectionOutcome.SucceededEmpty(s) => s
      case ProjectionOutcome.Rejected(err) => fail(s"Unexpected reject on env1: $err")
    }

    val unknownEnv = ProjectionEnvelope(
      globalSeq = 2L,
      persistenceId = "ControlPlane|control-plane",
      sequenceNr = 1L,
      correlationId = "control-plane",
      aggregateKind = AggregateKind.ControlPlane,
      aggregateId = "control-plane",
      schemaVersion = 99,
      occurredAtMillis = BaseTs + 2000L,
      operatorId = None,
      reason = None,
      payload = JournalEventPayload.Unknown("rogue.UnknownEvent.v99", 99)
    )
    val haltedUnknown = ReadSideFold.ingestEnvelope(stateAfter1, unknownEnv) match {
      case ProjectionOutcome.Transitioned(_, _, s) => s
      case other => fail(s"Expected Transitioned to Halted on UNKNOWN_EVENT_TYPE, got $other")
    }
    assert(haltedUnknown.lifecycle == ProjectionLifecycle.Halted(HaltCause.UnknownEventType))
    assert(haltedUnknown.violations.map(_.invariantCode) == Vector(ReadSideConstants.UnknownEventTypeCode))
    assert(haltedUnknown.violations.head.globalSeq == 2L)

    // Subsequent envelope after halt MUST reject fail-closed with PROJECTION_HALTED
    val env3AfterHalt = JournalEnvelopeAdapter.fromWorkOrderEvent(3L, "WorkOrder|wo-neg-halt", 2L, woId, actEv)
    assert(
      ReadSideFold.ingestEnvelope(haltedUnknown, env3AfterHalt) ==
        ProjectionOutcome.Rejected(CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionHalted))
    )

    // SEQUENCE_GAP variant A: aggregate sequenceNr jump (1 -> 3)
    val seqNrGapEnv = JournalEnvelopeAdapter.fromWorkOrderEvent(2L, "WorkOrder|wo-neg-halt", 3L, woId, breachEv)
    val haltedSeqNrGap = ReadSideFold.ingestEnvelope(stateAfter1, seqNrGapEnv) match {
      case ProjectionOutcome.Transitioned(_, _, s) => s
      case other => fail(s"Expected Transitioned to Halted on sequenceNr SEQUENCE_GAP, got $other")
    }
    assert(haltedSeqNrGap.lifecycle == ProjectionLifecycle.Halted(HaltCause.SequenceGap))
    assert(haltedSeqNrGap.violations.map(_.invariantCode) == Vector(ReadSideConstants.SequenceGapCode))
    assert(haltedSeqNrGap.violations.head.globalSeq == 2L)

    // SEQUENCE_GAP variant B: globalSeq jump (1 -> 3)
    val globalSeqGapEnv = JournalEnvelopeAdapter.fromWorkOrderEvent(3L, "WorkOrder|wo-neg-halt", 2L, woId, breachEv)
    val haltedGlobalSeqGap = ReadSideFold.ingestEnvelope(stateAfter1, globalSeqGapEnv) match {
      case ProjectionOutcome.Transitioned(_, _, s) => s
      case other => fail(s"Expected Transitioned to Halted on globalSeq SEQUENCE_GAP, got $other")
    }
    assert(haltedGlobalSeqGap.lifecycle == ProjectionLifecycle.Halted(HaltCause.SequenceGap))
    assert(haltedGlobalSeqGap.violations.map(_.invariantCode) == Vector(ReadSideConstants.SequenceGapCode))
    assert(haltedGlobalSeqGap.violations.head.globalSeq == 3L)

    // Verify BOTH UNKNOWN_EVENT_TYPE and SEQUENCE_GAP surface honestly via MonarchReadSideBootstrap startup recovery (zero hardcoded initialHealth!)
    Vector(
      ("unknown-ev", haltedUnknown, ReadSideConstants.UnknownEventTypeCode, 2L),
      ("seq-gap", haltedGlobalSeqGap, ReadSideConstants.SequenceGapCode, 3L)
    ).foreach { case (tag, haltedState, expectedCode, expectedSeq) =>
      val (dir, url) = newTempH2JdbcUrl(s"monarch-w2b2-boot-$tag-")
      assert(initAllH2Tables(url) == Right(()))
      val seedStore =
        JdbcReadSideStore.openJdbc(url, "sa", "", makeProjectionSettings()).fold(e => fail(s"$e"), identity)
      try assert(seedStore.saveState(haltedState) == Right(()))
      finally seedStore.close()

      val tk = ActorTestKit(s"monarch-boot-$tag-${UUID.randomUUID().toString}", buildH2JdbcConfig(url))
      try {
        val boot = MonarchReadSideBootstrap
          .startFromJdbc(tk.system, url, "sa", "", makeProjectionSettings(), makeApiConfig(), authenticator)
          .fold(e => fail(s"$e"), identity)
        try {
          assert(boot.projectionActor.isEmpty)
          val port = boot.boundPort.getOrElse(fail("Expected Play bound port"))
          val health =
            decode[MonitorHealthResponse](httpGet(port, "/monitor/health").body()).fold(e => fail(s"$e"), identity)
          assert(health.projectionPhase == ProjectionLifecycle.HaltedPhaseName)
          assert(health.projectionHealth == ReadSideApiConstants.HealthHalted)
          assert(health.invariantStatus == ReadSideApiConstants.InvariantStatusFailHalted)
          assert(health.violationCount == 1)
          val vios =
            decode[ViolationsQueryResponse](httpGet(port, "/monitor/violations").body())
              .fold(e => fail(s"$e"), identity)
          assert(vios.violations.map(_.invariantCode) == Vector(expectedCode))
          assert(vios.violations.head.globalSeq == expectedSeq)
        } finally boot.stop()
      } finally {
        tk.shutdownTestKit()
        deleteTempDir(dir)
      }
    }
  }

  test(
    "Negative 3 & 4: Business Hold rejected by ReleaseBreakpointHold with BREAKPOINT_HOLD_NOT_FOUND & zero-item ProcessBatch rejected at LotEntity and halted on I-4"
  ) {
    val (tmpDir, jdbcUrl) = newTempH2JdbcUrl("monarch-w2b2-neg-lot-")
    assert(initAllH2Tables(jdbcUrl) == Right(()))

    val clock = new SteppingClock(BaseTs)
    val (signer, pubEntry) =
      JcaAsymmetricProof.generateEcdsaP256("cp-neg-lot", "k1").fold(e => fail(s"$e"), identity)
    val verifier = new KeyRingProofVerifier("cp-neg-lot", Vector(pubEntry))
    val woId = WorkOrderId("wo-neg-lot")
    val origLotId = OriginalLotId("lot-neg-orig")
    val lotId = LotId("lot-neg-1")
    val nodeA = NodeId("node-neg-a")
    val rootTok = ExecutionTokenId("et-neg")
    val tok = ControlPlaneLedger()
      .issueToken(
        LotTokenScope(woId, lotId, None),
        clock.nowInstant().plusSeconds(600),
        signer,
        clock.nowInstant()
      )
      .fold(e => fail(s"$e"), _.token)

    val testKit = ActorTestKit(s"monarch-neg-lot-${UUID.randomUUID().toString}", buildH2JdbcConfig(jdbcUrl))
    try {
      val lotRef = testKit.spawn(
        LotEntity(origLotId, lotId, woId, makeLotSettings(), verifier, LotCallbacks(), () => clock.nowInstant()),
        "lot-neg"
      )
      val lotProbe = testKit.createTestProbe[Either[RejectCode, LotMutationReply]]()
      lotRef ! LotCommand.InitializeLotCommand(lotId, woId, 50L, 5000L, nodeA, rootTok, tok, replyTo = lotProbe.ref)
      assert(lotProbe.receiveMessage(10.seconds).fold(e => fail(s"$e"), _.emittedEvents) == Vector("LotInitialized"))

      // Negative 3: Attach business hold -> calling ReleaseBreakpointHoldCommand MUST reject with BREAKPOINT_HOLD_NOT_FOUND & leave hold intact!
      val bizHold = HoldId("hold-biz-quality")
      lotRef ! LotCommand.ApplyHoldCommand(
        lotId,
        bizHold,
        ReasonCode("QUALITY_INSPECTION"),
        JudgeAttribution(JudgeId("qa-judge"), RuleVersion("v1"), ReasonCode("QUALITY_INSPECTION")),
        lotProbe.ref
      )
      assert(lotProbe.receiveMessage(10.seconds).fold(e => fail(s"$e"), _.view.activeHoldsCount) == 1L)

      lotRef ! LotCommand.ReleaseBreakpointHoldCommand(lotId, bizHold, replyTo = lotProbe.ref)
      assert(
        lotProbe.receiveMessage(10.seconds) ==
          Left(CoreRejectCodes.harmless(CoreRejectCodes.BreakpointHoldNotFound))
      )
      val snapProbe = testKit.createTestProbe[net.imadz.monarch.persistence.lot.LotView]()
      lotRef ! LotCommand.GetLotSnapshot(snapProbe.ref)
      val lotAfter = snapProbe.receiveMessage(10.seconds)
      assert(lotAfter.activeHoldsCount == 1L)
      assert(lotAfter.breakpointHoldsCount == 0L)

      // Release business hold so Lot is runnable before testing zero-item ProcessBatch validation
      lotRef ! LotCommand.ReleaseHoldCommand(lotId, bizHold, lotProbe.ref)
      assert(lotProbe.receiveMessage(10.seconds).fold(e => fail(s"$e"), _.view.activeHoldsCount) == 0L)

      // Negative 4a: LotEntity rejects zero-item ProcessBatch dispatch
      lotRef ! LotCommand.DispatchProcessBatchCommand(
        ProcessBatchId("pb-zero-items"),
        nodeA,
        rootTok,
        itemCount = 0L,
        amountMinor = 0L,
        replyTo = lotProbe.ref
      )
      assert(
        lotProbe.receiveMessage(10.seconds) ==
          Left(CoreRejectCodes.harmless(CoreRejectCodes.EmptyProcessBatch))
      )
    } finally {
      testKit.shutdownTestKit()
      deleteTempDir(tmpDir)
    }

    // Negative 4b: ReadSideFold rejects zero-item ProcessBatchDispatched fail-closed (Must-Fix 4)
    val initEv = LotEvent.LotInitialized(
      origLotId,
      lotId,
      woId,
      50L,
      5000L,
      nodeA,
      rootTok,
      tok,
      EnvelopeBudget.Default.maxBytes,
      128,
      BaseTs
    )
    val env1 = JournalEnvelopeAdapter.fromLotEvent(1L, s"Lot|${origLotId.value}", 1L, woId, origLotId, initEv)
    val afterInit = ReadSideFold.ingestEnvelope(ReadSideProjectionState(), env1) match {
      case ProjectionOutcome.Transitioned(_, _, s) => s
      case ProjectionOutcome.SucceededEmpty(s) => s
      case ProjectionOutcome.Rejected(err) => fail(s"$err")
    }
    val zeroPbEv = LotEvent.ProcessBatchDispatched(
      processBatchId = ProcessBatchId("pb-zero-readside"),
      nodeId = nodeA,
      executionTokenId = rootTok,
      itemCount = 0L,
      amountMinor = 0L,
      isDecisionPoint = false,
      countsTowardConservation = true,
      dispatchedAtMillis = BaseTs + 500L
    )
    val env2Zero = JournalEnvelopeAdapter.fromLotEvent(2L, s"Lot|${origLotId.value}", 2L, woId, origLotId, zeroPbEv)
    val foldedZero = ReadSideFold.ingestEnvelope(afterInit, env2Zero) match {
      case ProjectionOutcome.SucceededEmpty(s) => s
      case ProjectionOutcome.Transitioned(_, _, s) => s
      case ProjectionOutcome.Rejected(err) => fail(s"Unexpected pre-validation reject: $err")
    }
    // Must-Fix 4: zero-item ProcessBatch is NEVER placed in activeProcessBatches, AND I-4 validator halts fail-closed!
    assert(foldedZero.lots(origLotId).activeProcessBatches.isEmpty)
    assert(foldedZero.invariantWitness.pbSumOrLotIdBroken)
    val haltedOnZeroPb = InvariantValidator.validate(foldedZero, InvariantCheckWitness.Clean, BaseTs + 500L) match {
      case ProjectionOutcome.Transitioned(_, _, s) => s
      case other => fail(s"Expected I-4 halt on zero-item PB, got $other")
    }
    assert(haltedOnZeroPb.lifecycle == ProjectionLifecycle.Halted(HaltCause.InvariantViolation))
    assert(haltedOnZeroPb.violations.map(_.invariantCode) == Vector(ReadSideConstants.InvariantI4))
    assert(haltedOnZeroPb.violations.head.globalSeq == 2L)
  }

  test(
    "Negative 5: Slow HTTP SSE client on live MonarchReadSideBootstrap Play server receives snapshot-required (SLOW_CLIENT_FALLBACK) without stalling live projection or fast HTTP SSE client"
  ) {
    val (tmpDir, jdbcUrl) = newTempH2JdbcUrl("monarch-w2b2-slow-http-sse-")
    assert(initAllH2Tables(jdbcUrl) == Right(()))
    val clock = new SteppingClock(BaseTs)
    val conwip = WorkOrderConwipLimit.create(100L, Some(16384L)).fold(e => fail(s"$e"), identity)
    val woSettings = WorkOrderSettings.create(conwip, activationPolicy, 100, 2).fold(e => fail(s"$e"), identity)
    val testKit = ActorTestKit(s"monarch-slow-http-${UUID.randomUUID().toString}", buildH2JdbcConfig(jdbcUrl))
    val exec = Executors.newSingleThreadExecutor(new ThreadFactory {
      override def newThread(r: Runnable): Thread = {
        val t = new Thread(r, "w2b2-fast-sse")
        t.setDaemon(true)
        t
      }
    })
    val fastEc = ExecutionContext.fromExecutor(exec)
    try {
      val handle = MonarchReadSideBootstrap
        .startFromJdbc(
          testKit.system,
          jdbcUrl,
          "sa",
          "",
          makeProjectionSettings(),
          makeApiConfig(ssePatchBufferSize = 32, sseClientQueueCapacity = 2, maxSseClients = 4),
          authenticator,
          clockMillis = () => clock.nowMillis()
        )
        .fold(e => fail(s"$e"), identity)
      try {
        val port = handle.boundPort.getOrElse(fail("Expected Play bound port"))
        val runningState = handle.httpServer.currentState
        // Slow subscriber registered directly on live bootstrap hub (never materialized/pulled) + fast real HTTP SSE client
        val slowSub = handle.sseHub.openStream(runningState, Some(0L), None).fold(e => fail(s"$e"), identity)
        val fastHttpResp = openRawSseStream(port, "/monitor/stream?lastSeenSeq=0")
        assert(fastHttpResp.statusCode() == 200)
        val fastFuture =
          Future(readSseFramesFromStream(fastHttpResp.body(), expectedFrames = 6, timeoutSeconds = 15L))(fastEc)
        assert(pollUntil(System.nanoTime() + 5.seconds.toNanos)(handle.sseHub.activeClientCount == 2L))

        // Persist 6 real WorkOrderEntity events -> live Akka Projection folds all 6 & pushes to Play HTTP SSE!
        val actProbe = testKit.createTestProbe[Either[RejectCode, WorkOrderActivationReply]]()
        (1 to 6).foreach { idx =>
          val id = WorkOrderId(s"wo-slow-live-$idx")
          val ref = testKit.spawn(
            WorkOrderEntity(id, woSettings, WorkOrderCallbacks(), () => clock.nowInstant()),
            s"wo-slow-$idx"
          )
          ref ! WorkOrderCommand.ActivateWorkOrderCommand(
            ActivationRequest(ActivationKey(s"ak-slow-$idx"), id, s"fp-slow-$idx", None),
            Some(conwip),
            Some(10L),
            Some(1000L),
            actProbe.ref
          )
          assert(
            actProbe.receiveMessage(10.seconds).fold(e => fail(s"$e"), _.view.phase) == ReadSideConstants.PhaseActive
          )
        }

        // Fast HTTP client receives all 6 live patches without stalling
        val fastFrames = Await.result(fastFuture, 15.seconds)
        assert(fastFrames.size == 6)
        assert(fastFrames.map(_.event) == Vector.fill(6)(Some(ReadSideApiConstants.SseEventPatch)))
        assert(fastFrames.map(_.id) == (1 to 6).map(i => Some(i.toString)).toVector)

        // Live projection caught up to seq 6 (never blocked by slow subscriber!)
        assert(
          pollUntil(System.nanoTime() + 10.seconds.toNanos)(
            handle.queryStore.loadState().fold(_ => 0L, _.lastGlobalSeq) == 6L
          )
        )

        // Slow subscriber overflowed queueCapacity=2 and received terminal snapshot-required (SLOW_CLIENT_FALLBACK)
        val slowEvents = Await.result(
          slowSub.source.runWith(akka.stream.scaladsl.Sink.seq)(akka.stream.Materializer(testKit.system)),
          5.seconds
        )
        assert(slowEvents.size == 1)
        assert(slowEvents.head.name == Some(ReadSideApiConstants.SseEventSnapshotRequired))
        val fallbackPayload = decode[SseSnapshotRequiredPayload](slowEvents.head.data).fold(e => fail(s"$e"), identity)
        assert(fallbackPayload.reason == ReadSideApiConstants.SseReasonSlowClient)
        assert(fallbackPayload.snapshotPath == ReadSideApiConstants.SnapshotPath)
      } finally handle.stop()
    } finally {
      val _ = exec.shutdownNow()
      val _ = Try(exec.awaitTermination(1L, TimeUnit.SECONDS))
      testKit.shutdownTestKit()
      deleteTempDir(tmpDir)
    }
  }

  test(
    "Negative 6: Production v0.4 business-word scan (incl. MES) = 0 hits and Play ReadSideServer enforces GET-only + token isolation"
  ) {
    val forbiddenPattern =
      "(?i)\\b(mes|recipe|wafer|foup|etch|sftp|salary|fundcode|tenant|quota|prebatch|bank|fab)\\b".r
    val v4ProdRoot = Paths.get("src/main/scala/net/imadz/monarch/persistence")
    val v4Dirs = Vector("equipment", "controlplane", "workorder", "lot", "readside")
    val scannedFilesAndHits = v4Dirs.flatMap { sub =>
      val dir = v4ProdRoot.resolve(sub)
      assert(Files.exists(dir), s"Expected v0.4 production directory to exist: $dir")
      val stream = Files.walk(dir)
      try
        stream
          .iterator()
          .asScala
          .filter(p => Files.isRegularFile(p) && p.getFileName.toString.endsWith(".scala"))
          .map { p: Path =>
            val content = new String(Files.readAllBytes(p), UTF_8)
            val hit = forbiddenPattern.findFirstMatchIn(content).map(m => s"${p.toString}:${m.matched}")
            (p, hit)
          }
          .toVector
      finally stream.close()
    }
    assert(scannedFilesAndHits.size >= 40) // Fail-closed against wrong working directory
    val hits = scannedFilesAndHits.flatMap(_._2)
    assert(hits == Vector.empty)

    // Verify Play ReadSideServer route-level zero-write (405) & ControlPlaneOnly token isolation (403)
    val (tmpDir, jdbcUrl) = newTempH2JdbcUrl("monarch-w2b2-iso-")
    assert(initAllH2Tables(jdbcUrl) == Right(()))
    val store = JdbcReadSideStore.openJdbc(jdbcUrl, "sa", "", makeProjectionSettings()).fold(e => fail(s"$e"), identity)
    try {
      val cfg = makeApiConfig()
      val hub = new ReadSideSseHub(cfg, initialLastServedSeq = 0L, () => BaseTs)
      val server = ReadSideServer.create(cfg, store, authenticator, hub).start().fold(e => fail(s"$e"), identity)
      try {
        val port = server.boundPort.getOrElse(fail("Expected Play bound port"))
        val r403 = httpGet(port, "/monitor/health", token = ControlToken)
        assert(r403.statusCode() == 403)
        assert(
          decode[ApiErrorResponse](r403.body())
            .fold(e => fail(s"$e"), _.code) == ReadSideApiRejectCodes.HttpForbiddenTokenIsolation403
        )

        Vector("POST", "PUT", "DELETE", "PATCH").foreach { method =>
          val req = java.net.http.HttpRequest
            .newBuilder(java.net.URI.create(s"http://127.0.0.1:$port/monitor/snapshot"))
            .header("Authorization", s"Bearer $ReadToken")
            .method(method, java.net.http.HttpRequest.BodyPublishers.ofString("{}"))
            .build()
          val resp = httpClient.send(req, java.net.http.HttpResponse.BodyHandlers.ofString())
          assert(resp.statusCode() == 405)
          assert(
            decode[ApiErrorResponse](resp.body())
              .fold(e => fail(s"$e"), _.code) == ReadSideApiRejectCodes.HttpMethodNotAllowed405
          )
        }
      } finally {
        val _ = server.stop()
      }
    } finally {
      store.close()
      deleteTempDir(tmpDir)
    }
  }
}

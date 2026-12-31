package net.imadz.monarch.persistence.custody

import akka.persistence.testkit.scaladsl.PersistenceTestKit
import net.imadz.monarch.domain._
import net.imadz.monarch.persistence.controlplane.ControlPlaneCommand._
import net.imadz.monarch.persistence.controlplane._
import net.imadz.monarch.persistence.custody.CustodyDeliveryCommand._
import net.imadz.monarch.persistence.custody.CustodyPoolCommand._
import net.imadz.monarch.persistence.equipment.EquipmentHostCommand._
import net.imadz.monarch.persistence.equipment.EquipmentManagerCommand._
import net.imadz.monarch.persistence.equipment._
import net.imadz.monarch.persistence.lot.LotCommand._
import net.imadz.monarch.persistence.lot._

import java.time.Instant
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.atomic.{AtomicBoolean, AtomicLong}
import scala.concurrent.duration._
import scala.jdk.CollectionConverters._

/** Causal edge-case regression suite covering post-acquire `AbortedAtSource` cleanup and watched
  * `CustodyDeliveryBootstrap` rollback termination (`W2b4-07b1`, `R-01`, `R-04`, `R-06`, `R-27`, `R-34`).
  */
final class CustodyDeliveryCoordinatorEdgeHardeningSpec extends CustodyDeliveryHardeningBase {

  private def submitBatch(
      handle: CustodyDeliveryRuntimeHandle[WholeBatchInput[String], String, String],
      woId: WorkOrderId,
      origId: OriginalLotId,
      lotId: LotId,
      pbId: ProcessBatchId,
      items: Long,
      amount: Long,
      token: FencingToken
  ): Either[RejectCode, EntryBatchSubmissionAck] = {
    val in = WholeBatchInput(s"edge-${pbId.value}", BatchManifest(pbId, origId, lotId, items, amount, Vector.empty))
    val p = testKit.createTestProbe[Either[RejectCode, EntryBatchSubmissionAck]]()
    handle.coordinator ! SubmitEntryBatchCommand(
      woId,
      origId,
      lotId,
      nodeA,
      pbId,
      ExecutionTokenId("et-root"),
      in,
      256L,
      Some(GroupKey("grp-edge")),
      Some(2L),
      Some(baseEpochMs + 120000L),
      token,
      p.ref
    )
    p.receiveMessage(5.seconds)
  }

  private def buildEdgeRuntime(
      woId: WorkOrderId,
      clockMs: AtomicLong,
      aId: AreaId,
      bId: AreaId,
      eqAs: Vector[EquipmentId],
      eqBs: Vector[EquipmentId],
      registry: StepRouteRegistry[WholeBatchInput[String], String, String],
      observers: CustodyDeliveryObservers = CustodyDeliveryObservers.NoOp,
      extraAreas: Vector[AreaBootstrapSpec] = Vector.empty
  ): (CustodyDeliveryRuntimeHandle[WholeBatchInput[String], String, String], CustodyPoolId, CustodyPoolId) = {
    val areaOutId = CustodyPoolId(uid("pool-e-out"))
    val sharedId = CustodyPoolId(uid("pool-e-sh"))
    val cfg = CustodyDeliveryBootstrapConfig(
      controlPlaneId = s"cp-edge-${woId.value}",
      tokenSigner = signer,
      proofVerifier = verifier,
      controlPlaneSettings = cpSettings,
      registry = registry,
      areas = Vector(
        AreaBootstrapSpec(aId, nodeA, mgrSettings(), hostSettings, eqAs),
        AreaBootstrapSpec(bId, nodeB, mgrSettings(), hostSettings, eqBs)
      ) ++ extraAreas,
      pools = Vector(
        CustodyPoolBootstrapSpec(
          areaOutId,
          CustodyZoneKind.AreaOutput,
          Some(aId),
          4L,
          200L,
          Map(CustodyPartitionId("p-out") -> CustodyPartitionCap(4L, 200L)),
          Vector(CustodySlotId("s-o1"), CustodySlotId("s-o2"), CustodySlotId("s-o3"), CustodySlotId("s-o4")),
          poolSettings()
        ),
        CustodyPoolBootstrapSpec(
          sharedId,
          CustodyZoneKind.SharedStaging,
          None,
          4L,
          200L,
          Map(CustodyPartitionId("p-sh") -> CustodyPartitionCap(4L, 200L)),
          Vector(CustodySlotId("s-s1"), CustodySlotId("s-s2"), CustodySlotId("s-s3"), CustodySlotId("s-s4")),
          poolSettings()
        )
      ),
      deliverySettings = deliverySettings(),
      bootstrapOperator = adminActor,
      terminalExitActor = Some(opsActor),
      observers = observers,
      autoArmPoolTimers = false,
      clock = () => Instant.ofEpochMilli(clockMs.get())
    )
    val handle = CustodyDeliveryBootstrap.start(system, cfg).futureValue.fold(e => fail(e.toString), identity)
    (handle, areaOutId, sharedId)
  }

  private def makeBatchInput(
      pbId: ProcessBatchId,
      origId: OriginalLotId,
      lotId: LotId,
      items: Long,
      amount: Long
  ): WholeBatchInput[String] =
    WholeBatchInput(s"rb-${pbId.value}", BatchManifest(pbId, origId, lotId, items, amount, Vector.empty))

  "CustodyDeliveryCoordinator edge hardening" should {

    "clear pre-acquire rollback payloads on MaterialAcquired so post-acquire AbortedAtSource never resurrects withdrawn pool entries or departed host unloads" in {
      val clockMs = new AtomicLong(baseEpochMs)
      val woId = WorkOrderId(uid("wo-f2"))
      val origId = OriginalLotId(uid("orig-f2"))
      val lotId = LotId(uid("lot-f2"))
      val aId = AreaId(uid("area-f2-a"))
      val bId = AreaId(uid("area-f2-b"))
      val eqA = EquipmentId(uid("eq-f2-a"))
      val eqB = EquipmentId(uid("eq-f2-b"))
      val reg = buildTwoAreaRegistry(woId, origId, lotId, aId, bId)
      val transferFaults = new CopyOnWriteArrayList[DeliveryTransferFaultEvent]()
      val coordErrors = new CopyOnWriteArrayList[(String, RejectCode)]()
      val obs = CustodyDeliveryObservers(
        onTransferVerificationRequired = ev => transferFaults.add(ev),
        onCoordinationError = (k, c) => coordErrors.add((k, c))
      )
      val (handle, areaOutId, _) = buildEdgeRuntime(woId, clockMs, aId, bId, Vector(eqA), Vector(eqB), reg, obs)
      try {
        val (_, _, tok) = bootstrapWoAndLot(handle, woId, origId, lotId, 20L, 2000L, clockMs)

        // 1. Drain Area B and directly deposit stagedNextId into AreaOutput with a known CustodyKey
        val drainB = testKit.createTestProbe[Either[RejectCode, EquipmentManagerView]]()
        handle.areaManagers(bId) ! DrainAreaCommand(opsActor.operatorId, opsActor.role, "drain-f2", drainB.ref)
        drainB.receiveMessage().fold(e => fail(e.toString), _.maintenanceMode) shouldBe AreaMaintenanceMode.Draining

        val stagedNextId = ProcessBatchId("pb-f2-1-next")
        val knownSlot = CustodySlotId("s-o1")
        val knownPart = CustodyPartitionId("p-out")
        val knownRes = CustodyReservationId("res-f2-seed")
        val knownEntry = CustodyEntryId("ent-f2-seed")
        val knownKey = CustodyKey("ck-f2-seed")
        val resP = testKit.createTestProbe[Either[RejectCode, CustodyPoolView]]()
        handle.custodyPools(areaOutId) ! ReserveSlotCommand(
          areaOutId,
          knownSlot,
          knownPart,
          knownRes,
          stagedNextId,
          woId,
          lotId,
          origId,
          10L,
          1000L,
          Some(60000L),
          duplicateCustodyElsewhere = false,
          resP.ref
        )
        resP.receiveMessage().fold(e => fail(e.toString), _.reservedSlots) shouldBe 1L
        val depP = testKit.createTestProbe[Either[RejectCode, CustodyPoolView]]()
        handle.custodyPools(areaOutId) ! ConfirmDepositCommand(
          areaOutId,
          knownSlot,
          knownEntry,
          knownRes,
          stagedNextId,
          knownKey,
          10L,
          1000L,
          duplicateCustodyElsewhere = false,
          depP.ref
        )
        depP.receiveMessage().fold(e => fail(e.toString), _.occupiedItems) shouldBe 10L

        // 2. Launch a FromCustodyPool -> ToAreaInput transfer while Area B is Draining:
        // Acquire (WithdrawEntryCommand) succeeds -> MaterialAcquired transitions PreAcquire -> PostAcquire ->
        // Deposit (RegisterBatchCommand on Draining Area B) faults -> VerificationRequired!
        val xferId = TransferId("xfer-f2-post-acquire")
        val custKey = CustodyKey("ck-f2-post-acquire")
        val resId = CustodyReservationId("area-input-f2-1")
        val stagedCtx = ActiveBatchContext(
          woId,
          origId,
          lotId,
          stagedNextId,
          nodeB,
          bId,
          ExecutionTokenId("et-root"),
          makeBatchInput(stagedNextId, origId, lotId, 10L, 1000L),
          256L,
          GroupKey("grp-edge"),
          1L,
          None
        )
        val originStaged = StagedCustodyEntry(
          areaOutId,
          knownSlot,
          knownPart,
          knownEntry,
          knownKey,
          stagedCtx,
          nodeB,
          bId,
          clockMs.get(),
          StagedCustodyPurpose.BufferedForArea
        )
        val pbObj =
          ProcessBatch[WholeBatchInput[String], String](stagedNextId, woId, origId, lotId, bId, stagedCtx.input)
        handle.coordinator ! LaunchTransferCommand(
          transferId = xferId,
          reservationId = resId,
          custodyKey = custKey,
          sourceLocation = CustodyDeliveryPlanner.poolLocationRef(areaOutId),
          destLocation = CustodyDeliveryPlanner.areaInputLocationRef(bId),
          leaseExpiresAtMillis = clockMs.get() + 60000L,
          source = TransferSourceBinding.FromCustodyPool(areaOutId, knownSlot, knownEntry, knownKey, stagedNextId),
          dest = TransferDestBindingSpec
            .ToAreaInput(bId, eqB, AreaBatchRegistration(pbObj, 256L, GroupKey("grp-edge")), 1L, None),
          batch = stagedCtx,
          registerBatchContext = false,
          preAcquire = TransferPhase.PreAcquire(
            originStagedEntry = Some(originStaged),
            pendingOutboxAck = None,
            terminalPruneAction = None
          )
        )
        eventually {
          poolSnap(handle.custodyPools(areaOutId)).occupiedItems shouldBe 0L
          transferFaults.asScala.exists(_.transferId == xferId) shouldBe true
        }
        // 3. Simulate ResolveTransferVerification -> AbortedAtSource terminal callback on the coordinator:
        // Post-acquire cleanup MUST NOT resurrect originStagedEntry into stagedEntries or retryableUnload!
        val abortedView = DeliveryTransferView(
          transferId = xferId,
          processBatchId = Some(stagedNextId),
          workOrderId = Some(woId),
          lotId = Some(lotId),
          itemCount = 10L,
          amountMinor = 1000L,
          custodyStage = DeliveryTransferStageNames.AbortedAtSource,
          destBinding = TransferDestBindingNames.Unbound,
          verificationStatus = TransferVerificationStatusNames.Clear,
          driverHookActive = false,
          sourceLocation = Some(CustodyDeliveryPlanner.poolLocationRef(areaOutId)),
          destLocation = Some(CustodyDeliveryPlanner.areaInputLocationRef(bId)),
          reservationId = None,
          leaseExpiresAtMillis = None,
          custodyKey = Some(custKey),
          attemptEpoch = 1L,
          divertCount = 0L,
          conveyanceUnitId = None,
          faultDetail = None,
          terminalRecord = None,
          updatedAtMillis = clockMs.get()
        )
        handle.coordinator ! HandleTransferTerminal(abortedView)
        eventually {
          coordSnap(handle.coordinator).activeTransferCount shouldBe 0
          coordSnap(handle.coordinator).stagedEntryCount shouldBe 0
          coordSnap(handle.coordinator).stagedBatchIds shouldBe Vector.empty
        }
        // Running a subsequent batch on Host A MUST succeed cleanly with zero ghost unload interference
        val pb2 = ProcessBatchId("pb-f2-2")
        submitBatch(handle, woId, origId, lotId, pb2, 10L, 1000L, tok).fold(
          e => fail(e.toString),
          _.processBatchId
        ) shouldBe pb2
        eventually {
          hostSnap(handle.hosts((aId, eqA))).executionState shouldBe EquipmentState.Running
        }
        coordErrors.asScala.map(_._1).toVector shouldBe Vector(s"post-acquire-abort:${xferId.value}")
      } finally handle.stop()
    }

    "await Terminated during CustodyDeliveryBootstrap rollback so immediate spawnLot retry with identical LotId never races" in {
      val clockMs = new AtomicLong(baseEpochMs + 20000L)
      val woId = WorkOrderId(uid("wo-f7"))
      val origId = OriginalLotId(uid("orig-f7"))
      val lotId = LotId(uid("lot-f7"))
      val aId = AreaId(uid("area-f7-a"))
      val bId = AreaId(uid("area-f7-b"))
      val eqA = EquipmentId(uid("eq-f7-a"))
      val eqB = EquipmentId(uid("eq-f7-b"))
      val reg = buildTwoAreaRegistry(woId, origId, lotId, aId, bId)
      val (handle, _, _) = buildEdgeRuntime(woId, clockMs, aId, bId, Vector(eqA), Vector(eqB), reg)
      try {
        val woRef = handle.spawnWorkOrder(woId, woSettings).futureValue.fold(e => fail(e.toString), identity)
        val wrongTok = FencingToken(
          LotTokenScope(woId, LotId("lot-wrong-scope"), None),
          TokenGenerations(1L, 0L, 0L, 0L),
          Instant.ofEpochMilli(clockMs.get() + 60000L),
          IssuerProof("cp-coord-harden", "k1", "ECDSA-P256", "sig-wrong")
        )
        // RegisterLotCommand rejects wrongTok -> RollbackLotSpawn watches + stops LotEntity -> replies ONLY after Terminated!
        handle.spawnLot(origId, lotId, woId, lotSettings, wrongTok).futureValue shouldBe
          Left(CoreRejectCodes.harmless(CoreRejectCodes.TokenScopeLotMismatch))

        // Immediate retry with the EXACT same lotId and valid token MUST succeed without DuplicateEntityId or PersistenceId clash!
        val tokP = testKit.createTestProbe[Either[RejectCode, IssueToken]]()
        handle.controlPlane ! IssueTokenCommand(
          LotTokenScope(woId, lotId, None),
          Instant.ofEpochMilli(clockMs.get()).plusSeconds(3600L),
          opsActor,
          tokP.ref
        )
        val validTok = tokP.receiveMessage().fold(e => fail(e.toString), _.token)
        val lotRef =
          handle.spawnLot(origId, lotId, woId, lotSettings, validTok).futureValue.fold(e => fail(e.toString), identity)
        val initP = testKit.createTestProbe[Either[RejectCode, LotMutationReply]]()
        lotRef ! InitializeLotCommand(
          lotId,
          woId,
          10L,
          1000L,
          nodeA,
          ExecutionTokenId("et-f7"),
          validTok,
          replyTo = initP.ref
        )
        initP.receiveMessage().fold(e => fail(e.toString), _.view.lotPhase) shouldBe LotPhase.Active.name
        // Duplicate OriginalLotId with a DIFFERENT LotId MUST reject fail-closed to prevent PersistenceId split-brain!
        val dupOrigLotId = LotId(uid("lot-f7-dup-orig"))
        handle.spawnLot(origId, dupOrigLotId, woId, lotSettings, validTok).futureValue shouldBe
          Left(CoreRejectCodes.harmless(s"${CustodyDeliveryRuntimeRejectCodes.DuplicateEntityId}:${origId.value}"))
        woSnap(woRef).phase shouldBe "Uninitialized"
      } finally handle.stop()
    }

    "persist LotReworkLooped on reversible rework loop (nodeA -> nodeB -> nodeA -> Terminal)" in {
      val clockMs = new AtomicLong(baseEpochMs + 40000L)
      val woId = WorkOrderId(uid("wo-rework"))
      val origId = OriginalLotId(uid("orig-rework"))
      val lotId = LotId(uid("lot-rework"))
      val aId = AreaId(uid("area-rw-a"))
      val bId = AreaId(uid("area-rw-b"))
      val eqA = EquipmentId(uid("eq-rw-a"))
      val eqB = EquipmentId(uid("eq-rw-b"))
      val inA = new BatchCodec("rw.a.in")
      val inB = new BatchCodec("rw.b.in")
      val fb = new StringCodec("rw.fb")
      val cls = stdClassifier
      val hA = TypedNodeHandle[WholeBatchInput[String], String](
        nodeA,
        aId,
        cls.declaredCategories,
        inA,
        isDecisionPoint = true,
        reversible = true
      )
      val hB = TypedNodeHandle[WholeBatchInput[String], String](
        nodeB,
        bId,
        cls.declaredCategories,
        inB,
        isDecisionPoint = true,
        reversible = true
      )
      val edgeAB = RouteEdge(
        hB,
        (o: Outcome[String], nextPb: ProcessBatchId) =>
          WholeBatchInput(
            s"${o.payload}->B",
            BatchManifest(nextPb, origId, lotId, o.itemCount, o.amountMinor, Vector.empty)
          )
      )
      val edgeBA = RouteEdge(
        hA,
        (o: Outcome[String], nextPb: ProcessBatchId) =>
          WholeBatchInput(
            s"${o.payload}->A",
            BatchManifest(nextPb, origId, lotId, o.itemCount, o.amountMinor, Vector.empty)
          )
      )
      val reworkedOnce = new AtomicBoolean(false)
      val reworkFactory = new RouteFactory[String] {
        override def decide(ctx: RouteContext[String]): Either[RejectCode, Vector[RouteDecision]] =
          ctx.outcomes.headOption match {
            case None => Left(CoreRejectCodes.harmless("EMPTY_OUTCOMES"))
            case Some(o) if ctx.currentNode == nodeA && !reworkedOnce.get() =>
              val nextPb = ProcessBatchId(s"${ctx.processBatchId.value}-b1")
              Right(Vector(RouteDecision.DispatchNext(edgeAB.toSealedDispatch(ctx, o, nextPb))))
            case Some(o) if ctx.currentNode == nodeB && reworkedOnce.compareAndSet(false, true) =>
              val nextPb = ProcessBatchId(s"${ctx.processBatchId.value}-a2")
              Right(Vector(RouteDecision.DispatchNext(edgeBA.toSealedDispatch(ctx, o, nextPb))))
            case Some(o) =>
              Right(Vector(RouteDecision.SettleTerminal(SettlementClass.Succeeded, o.itemCount, o.amountMinor)))
          }
      }
      val steps = Map(
        nodeA -> RuntimeStepBinding(
          nodeA,
          aId,
          new ConfigurableStepBehavior(),
          cls,
          inA,
          fb,
          isDecisionPoint = true,
          reversible = true
        ),
        nodeB -> RuntimeStepBinding(
          nodeB,
          bId,
          new ConfigurableStepBehavior(),
          cls,
          inB,
          fb,
          isDecisionPoint = true,
          reversible = true
        )
      )
      val reg = StepRouteRegistry
        .create(woId, nodeA, steps, reworkFactory, defaultNeedsPostConditioning = false)
        .fold(e => fail(e.toString), identity)
      val (handle, _, _) = buildEdgeRuntime(woId, clockMs, aId, bId, Vector(eqA), Vector(eqB), reg)
      try {
        val (_, lotRef, tok) = bootstrapWoAndLot(handle, woId, origId, lotId, 10L, 1000L, clockMs)
        val pb1 = ProcessBatchId("pb-rw-1")
        submitBatch(handle, woId, origId, lotId, pb1, 10L, 1000L, tok).fold(
          e => fail(e.toString),
          _.processBatchId
        ) shouldBe pb1
        val eabA1 = hostSnap(handle.hosts((aId, eqA))).activeAreaBatchId.getOrElse(fail("Expected eqA active"))
        val repP = testKit.createTestProbe[Either[RejectCode, Unit]]()
        handle.hosts((aId, eqA)) ! ReportFromEquipment(eabA1, 1L, TerminalReport("ok-a1"), repP.ref)
        repP.receiveMessage() shouldBe Right(())

        eventually {
          hostSnap(handle.hosts((bId, eqB))).executionState shouldBe EquipmentState.Running
        }
        val eabB1 = hostSnap(handle.hosts((bId, eqB))).activeAreaBatchId.getOrElse(fail("Expected eqB active"))
        handle.hosts((bId, eqB)) ! ReportFromEquipment(eabB1, 1L, TerminalReport("rework-back"), repP.ref)
        repP.receiveMessage() shouldBe Right(())

        // Rework loops back to nodeA -> LotReworkLooped persisted in Lot journal!
        eventually {
          hostSnap(handle.hosts((aId, eqA))).executionState shouldBe EquipmentState.Running
          hostSnap(handle.hosts((aId, eqA))).taskRunEpoch shouldBe 2L
        }
        val eabA2 = hostSnap(handle.hosts((aId, eqA))).activeAreaBatchId.getOrElse(fail("Expected eqA rework active"))
        handle.hosts((aId, eqA)) ! ReportFromEquipment(eabA2, 2L, TerminalReport("ok-a2"), repP.ref)
        repP.receiveMessage() shouldBe Right(())

        eventually {
          lotSnap(lotRef).lotPhase shouldBe LotPhase.Terminal.name
          lotSnap(lotRef).completedItems shouldBe 10L
        }
        val reworkEvents = PersistenceTestKit(system)
          .persistedInStorage(LotEntity.persistenceIdFor(origId))
          .toVector
          .collect { case e: LotEvent.LotReworkLooped => e }
        reworkEvents.map(e => (e.fromNodeId, e.toNodeId, e.attemptNo, e.itemCount, e.amountMinor)) shouldBe Vector(
          (nodeB, nodeA, 2, 10L, 1000L)
        )
      } finally handle.stop()
    }

    "fail closed on deferred ForkDispatch and multi-decision UnsupportedSplitOutcomes" in {
      val clockMs = new AtomicLong(baseEpochMs + 60000L)
      val woId = WorkOrderId(uid("wo-defer"))
      val origId = OriginalLotId(uid("orig-defer"))
      val lotId = LotId(uid("lot-defer"))
      val aId = AreaId(uid("area-df-a"))
      val bId = AreaId(uid("area-df-b"))
      val eqA = EquipmentId(uid("eq-df-a"))
      val eqB = EquipmentId(uid("eq-df-b"))
      val inA = new BatchCodec("df.a.in")
      val inB = new BatchCodec("df.b.in")
      val fb = new StringCodec("df.fb")
      val cls = stdClassifier
      val hB = TypedNodeHandle[WholeBatchInput[String], String](
        nodeB,
        bId,
        cls.declaredCategories,
        inB,
        isDecisionPoint = true
      )
      val edgeB = RouteEdge(
        hB,
        (o: Outcome[String], nextPb: ProcessBatchId) =>
          WholeBatchInput(
            s"${o.payload}->B",
            BatchManifest(nextPb, origId, lotId, o.itemCount, o.amountMinor, Vector.empty)
          )
      )
      val deferredFactory = new RouteFactory[String] {
        override def decide(ctx: RouteContext[String]): Either[RejectCode, Vector[RouteDecision]] =
          ctx.outcomes.headOption match {
            case None => Left(CoreRejectCodes.harmless("EMPTY_OUTCOMES"))
            case Some(o) if o.payload == "TRIGGER_FORK" =>
              val mainD = edgeB.toSealedDispatch(ctx, o, ProcessBatchId(s"${ctx.processBatchId.value}-main"))
              val sideD = edgeB.toSealedDispatch(ctx, o, ProcessBatchId(s"${ctx.processBatchId.value}-side"))
              Right(
                Vector(
                  RouteDecision.ForkDispatch(
                    ForkId("fork-1"),
                    ForkBranch(BranchId("main"), mainD),
                    Vector(ForkBranch(BranchId("side"), sideD))
                  )
                )
              )
            case Some(o) if o.payload == "TRIGGER_MULTI" =>
              Right(
                Vector(
                  RouteDecision.SettleTerminal(SettlementClass.Succeeded, 5L, 500L),
                  RouteDecision.SettleTerminal(SettlementClass.Failed, 5L, 500L)
                )
              )
            case Some(o) =>
              Right(Vector(RouteDecision.SettleTerminal(SettlementClass.Succeeded, o.itemCount, o.amountMinor)))
          }
      }
      val steps = Map(
        nodeA -> RuntimeStepBinding(nodeA, aId, new ConfigurableStepBehavior(), cls, inA, fb, isDecisionPoint = true),
        nodeB -> RuntimeStepBinding(nodeB, bId, new ConfigurableStepBehavior(), cls, inB, fb, isDecisionPoint = true)
      )
      val reg = StepRouteRegistry
        .create(woId, nodeA, steps, deferredFactory, defaultNeedsPostConditioning = false)
        .fold(e => fail(e.toString), identity)
      val coordErrors = new CopyOnWriteArrayList[(String, RejectCode)]()
      val obs = CustodyDeliveryObservers(onCoordinationError = (k, c) => coordErrors.add((k, c)))
      val (handle, _, _) = buildEdgeRuntime(woId, clockMs, aId, bId, Vector(eqA), Vector(eqB), reg, obs)
      try {
        val (_, _, tok) = bootstrapWoAndLot(handle, woId, origId, lotId, 20L, 2000L, clockMs)
        val pbFork = ProcessBatchId("pb-df-fork")
        submitBatch(handle, woId, origId, lotId, pbFork, 10L, 1000L, tok).fold(
          e => fail(e.toString),
          _.processBatchId
        ) shouldBe pbFork
        val eab1 = hostSnap(handle.hosts((aId, eqA))).activeAreaBatchId.getOrElse(fail("Expected eqA active"))
        val repP = testKit.createTestProbe[Either[RejectCode, Unit]]()
        handle.hosts((aId, eqA)) ! ReportFromEquipment(eab1, 1L, TerminalReport("TRIGGER_FORK"), repP.ref)
        repP.receiveMessage() shouldBe Right(())

        eventually {
          coordErrors.asScala.exists(
            _._2.businessCode == s"${CustodyDeliveryRuntimeRejectCodes.UnsupportedRouteFlow}:ForkDispatch"
          ) shouldBe true
        }
        // Also test multi-decision UnsupportedSplitOutcomes on a second batch via Host B
        val pbMulti = ProcessBatchId("pb-df-multi")
        val subB = testKit.createTestProbe[Either[RejectCode, EntryBatchSubmissionAck]]()
        handle.coordinator ! SubmitEntryBatchCommand(
          woId,
          origId,
          lotId,
          nodeB,
          pbMulti,
          ExecutionTokenId("et-root"),
          makeBatchInput(pbMulti, origId, lotId, 10L, 1000L),
          256L,
          Some(GroupKey("grp-edge")),
          Some(2L),
          None,
          tok,
          subB.ref
        )
        val eabB = subB.receiveMessage().fold(e => fail(e.toString), _.equipmentAreaBatchId.getOrElse(fail("EAB B")))
        handle.hosts((bId, eqB)) ! ReportFromEquipment(eabB, 1L, TerminalReport("TRIGGER_MULTI"), repP.ref)
        repP.receiveMessage() shouldBe Right(())

        eventually {
          coordErrors.asScala.exists(
            _._2.businessCode == CustodyDeliveryRuntimeRejectCodes.UnsupportedSplitOutcomes
          ) shouldBe true
        }
      } finally handle.stop()
    }

    "quarantine HostCompletionKind.Aborted into SharedStaging via EquipmentControlAction.Abort" in {
      val clockMs = new AtomicLong(baseEpochMs + 80000L)
      val woId = WorkOrderId(uid("wo-abort"))
      val origId = OriginalLotId(uid("orig-abort"))
      val lotId = LotId(uid("lot-abort"))
      val aId = AreaId(uid("area-ab-a"))
      val bId = AreaId(uid("area-ab-b"))
      val eqA = EquipmentId(uid("eq-ab-a"))
      val eqB = EquipmentId(uid("eq-ab-b"))
      val reg = buildTwoAreaRegistry(woId, origId, lotId, aId, bId)
      val (handle, _, sharedId) = buildEdgeRuntime(woId, clockMs, aId, bId, Vector(eqA), Vector(eqB), reg)
      try {
        val (_, lotRef, tok) = bootstrapWoAndLot(handle, woId, origId, lotId, 10L, 1000L, clockMs)
        val pb = ProcessBatchId("pb-abort-1")
        submitBatch(handle, woId, origId, lotId, pb, 10L, 1000L, tok).fold(
          e => fail(e.toString),
          _.processBatchId
        ) shouldBe pb
        eventually {
          hostSnap(handle.hosts((aId, eqA))).executionState shouldBe EquipmentState.Running
        }
        val areaTokP = testKit.createTestProbe[Either[RejectCode, IssueToken]]()
        handle.controlPlane ! IssueTokenCommand(
          AreaOpsTokenScope(aId, "abort-test", Set(LifecycleCommandKind.Abort), 1.hour),
          Instant.ofEpochMilli(clockMs.get()).plusSeconds(3600L),
          opsActor,
          areaTokP.ref
        )
        val areaTok = areaTokP.receiveMessage().fold(e => fail(e.toString), _.token)
        handle.equipmentControlGateway
          .executeEquipmentAction(aId, eqA, EquipmentControlAction.Abort, areaTok, None, opsActor)
          .futureValue
          .fold(e => fail(e.toString), _.executionState) shouldBe EquipmentState.Idle.toString

        eventually {
          lotSnap(lotRef).uncertainItems shouldBe 10L
          poolSnap(handle.custodyPools(sharedId)).occupiedItems shouldBe 10L
          hostSnap(handle.hosts((aId, eqA))).occupancyPhase shouldBe OccupancyPhase.Available
          coordSnap(handle.coordinator).stagedBatchIds shouldBe Vector(pb)
        }
      } finally handle.stop()
    }

  }
}

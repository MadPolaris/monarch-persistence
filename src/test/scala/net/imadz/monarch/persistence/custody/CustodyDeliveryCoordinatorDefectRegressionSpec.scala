package net.imadz.monarch.persistence.custody

import akka.actor.typed.scaladsl.Behaviors
import net.imadz.monarch.domain._
import net.imadz.monarch.persistence.custody.CustodyDeliveryCommand._
import net.imadz.monarch.persistence.custody.CustodyPoolCommand._
import net.imadz.monarch.persistence.equipment.EquipmentHostCommand._
import net.imadz.monarch.persistence.lot._
import net.imadz.monarch.persistence.workorder.WorkOrderCommand
import net.imadz.monarch.persistence.workorder.WorkOrderCommand.UpdateConwipCommand

import java.time.Instant
import java.util.concurrent.{CopyOnWriteArrayList, CountDownLatch, TimeUnit}
import java.util.concurrent.atomic.{AtomicInteger, AtomicLong}
import scala.concurrent.{Future, Promise}
import scala.concurrent.duration._
import scala.jdk.CollectionConverters._

/** Causal end-to-end regression suite for `W2b4-07b1`:
  *   1. `CustodyDeliveryBootstrap.start` rollback awaits supervisor `PostStop` termination so immediate retry with the
  *      same persistent entity IDs succeeds without split-brain
  *   2. Same-`ProcessBatchId` next-hop direct transfer preserves `state.batches(pb)` across
  *      `HandleTransferMaterialAcquired` (`handleCompleteOutbox`)
  *   3. `tryPullAcrossAreaHosts` scopes `.recoverWith` to `pullBatchIfHostAvailable` so slow `Prepare`/`Start` does not
  *      prematurely release `hostPulls` mutex
  *   4. `WorkOrderCommand.UpdateConwipCommand` terminal fallback reports rejections to `observers.onCoordinationError`
  */
final class CustodyDeliveryCoordinatorDefectRegressionSpec extends CustodyDeliveryHardeningBase {

  private def buildSameBatchIdTwoAreaRegistry(
      woId: WorkOrderId,
      origId: OriginalLotId,
      lotId: LotId,
      aId: AreaId,
      bId: AreaId
  ): StepRouteRegistry[WholeBatchInput[String], String, String] = {
    val inA = new BatchCodec("same.a.in")
    val inB = new BatchCodec("same.b.in")
    val fb = new StringCodec("same.fb")
    val cls = stdClassifier
    val hB =
      TypedNodeHandle[WholeBatchInput[String], String](nodeB, bId, cls.declaredCategories, inB, isDecisionPoint = true)
    val edgeToB = RouteEdge(
      hB,
      (o: Outcome[String], nextPb: ProcessBatchId) =>
        WholeBatchInput(
          s"${o.payload}->B",
          BatchManifest(nextPb, origId, lotId, o.itemCount, o.amountMinor, Vector.empty)
        )
    )
    val sameIdFactory = new RouteFactory[String] {
      override def decide(ctx: RouteContext[String]): Either[RejectCode, Vector[RouteDecision]] =
        ctx.outcomes.headOption match {
          case None => Left(CoreRejectCodes.harmless("EMPTY_OUTCOMES"))
          case Some(o) if ctx.currentNode == nodeA && o.category == OutcomeCategory.Succeeded =>
            val sealedDispatch = edgeToB.toSealedDispatch(ctx, o, ctx.processBatchId)
            Right(Vector(RouteDecision.DispatchNext(sealedDispatch)))
          case Some(o) if o.category == OutcomeCategory.Succeeded =>
            Right(Vector(RouteDecision.SettleTerminal(SettlementClass.Succeeded, o.itemCount, o.amountMinor)))
          case Some(o) if o.category == OutcomeCategory.Failed =>
            Right(Vector(RouteDecision.SettleTerminal(SettlementClass.Failed, o.itemCount, o.amountMinor)))
          case Some(o) =>
            Right(Vector(RouteDecision.SettleTerminal(SettlementClass.Uncertain, o.itemCount, o.amountMinor)))
        }
    }
    val steps = Map(
      nodeA -> RuntimeStepBinding(nodeA, aId, new ConfigurableStepBehavior(), cls, inA, fb, isDecisionPoint = true),
      nodeB -> RuntimeStepBinding(nodeB, bId, new ConfigurableStepBehavior(), cls, inB, fb, isDecisionPoint = true)
    )
    StepRouteRegistry
      .create(woId, nodeA, steps, sameIdFactory, defaultNeedsPostConditioning = false)
      .fold(e => fail(e.toString), identity)
  }

  private def submitBatch(
      handle: CustodyDeliveryRuntimeHandle[WholeBatchInput[String], String, String],
      woId: WorkOrderId,
      origId: OriginalLotId,
      lotId: LotId,
      pbId: ProcessBatchId,
      execTok: ExecutionTokenId,
      items: Long,
      amount: Long,
      tok: FencingToken
  ): Either[RejectCode, EntryBatchSubmissionAck] = {
    val subP = testKit.createTestProbe[Either[RejectCode, EntryBatchSubmissionAck]]()
    handle.coordinator ! SubmitEntryBatchCommand(
      woId,
      origId,
      lotId,
      nodeA,
      pbId,
      execTok,
      WholeBatchInput(pbId.value, BatchManifest(pbId, origId, lotId, items, amount, Vector.empty)),
      256L,
      None,
      None,
      None,
      tok,
      subP.ref
    )
    subP.receiveMessage()
  }

  "CustodyDeliveryCoordinator Review #2 defect regressions" should {

    "await supervisor PostStop termination on wireSpawnedActors rollback so immediate retry with identical IDs succeeds" in {
      val clockMs = new AtomicLong(baseEpochMs + 400000L)
      val woId = WorkOrderId(uid("wo-rb"))
      val origId = OriginalLotId(uid("orig-rb"))
      val lotId = LotId(uid("lot-rb"))
      val cpId = uid("cp-rb-retry")
      val aId = AreaId(uid("area-rb-a"))
      val bId = AreaId(uid("area-rb-b"))
      val eqA = EquipmentId(uid("eq-rb-a"))
      val eqB = EquipmentId(uid("eq-rb-b"))
      val goodPoolId = CustodyPoolId(uid("pool-rb-good"))
      val closedPoolId = CustodyPoolId(uid("pool-rb-closed"))
      val reg = buildTwoAreaRegistry(woId, origId, lotId, aId, bId)

      // Pre-seed closedPoolId as Closed in the journal so initializeAllPools fails with CUSTODY_POOL_CLOSED
      val tmpPoolRef = testKit.spawn(
        CustodyPool(closedPoolId, poolSettings(), () => Instant.ofEpochMilli(clockMs.get()), autoArmTimers = false),
        uid("seed-closed-pool")
      )
      val poolP = testKit.createTestProbe[Either[RejectCode, CustodyPoolView]]()
      tmpPoolRef ! InitializePoolCommand(
        closedPoolId,
        CustodyZoneKind.SharedStaging.name,
        None,
        2L,
        50L,
        Map(CustodyPartitionId("ps") -> CustodyPartitionCap(2L, 50L)),
        adminActor,
        poolP.ref
      )
      poolP.receiveMessage().fold(e => fail(e.toString), _.poolPhase) shouldBe CustodyPoolPhaseNames.Active
      tmpPoolRef ! BeginDrainCommand(closedPoolId, adminActor, poolP.ref)
      poolP.receiveMessage().fold(e => fail(e.toString), _.poolPhase) shouldBe CustodyPoolPhaseNames.Draining
      tmpPoolRef ! ClosePoolCommand(closedPoolId, adminActor, poolP.ref)
      poolP.receiveMessage().fold(e => fail(e.toString), _.poolPhase) shouldBe CustodyPoolPhaseNames.Closed
      testKit.stop(tmpPoolRef)

      val goodPoolSpec = CustodyPoolBootstrapSpec(
        goodPoolId,
        CustodyZoneKind.SharedStaging,
        None,
        4L,
        100L,
        Map(CustodyPartitionId("ps") -> CustodyPartitionCap(4L, 100L)),
        Vector(CustodySlotId("s-1"), CustodySlotId("s-2")),
        poolSettings()
      )
      val closedPoolSpec = CustodyPoolBootstrapSpec(
        closedPoolId,
        CustodyZoneKind.SharedStaging,
        None,
        2L,
        50L,
        Map(CustodyPartitionId("ps") -> CustodyPartitionCap(2L, 50L)),
        Vector(CustodySlotId("c-1")),
        poolSettings()
      )
      val baseConfig = CustodyDeliveryBootstrapConfig(
        controlPlaneId = cpId,
        tokenSigner = signer,
        proofVerifier = verifier,
        controlPlaneSettings = cpSettings,
        registry = reg,
        areas = Vector(
          AreaBootstrapSpec(aId, nodeA, mgrSettings(), hostSettings, Vector(eqA)),
          AreaBootstrapSpec(bId, nodeB, mgrSettings(), hostSettings, Vector(eqB))
        ),
        pools = Vector(goodPoolSpec, closedPoolSpec),
        deliverySettings = deliverySettings(),
        bootstrapOperator = adminActor,
        terminalExitActor = Some(opsActor),
        autoArmPoolTimers = false,
        clock = () => Instant.ofEpochMilli(clockMs.get())
      )

      // First start fails during initializeAllPools -> MUST await supervisor PostStop before returning Left!
      val failedStart = CustodyDeliveryBootstrap.start(system, baseConfig).futureValue
      failedStart shouldBe Left(CoreRejectCodes.harmless(CustodyPoolRejectCodes.PoolClosed))

      // Immediate retry (zero sleep!) reusing the EXACT SAME cpId, aId, bId, eqA, eqB, goodPoolId MUST succeed cleanly!
      val retryHandle = CustodyDeliveryBootstrap
        .start(system, baseConfig.copy(pools = Vector(goodPoolSpec)))
        .futureValue
        .fold(e => fail(s"Immediate retry after rollback failed: $e"), identity)
      try {
        val (_, lotRef, tok) = bootstrapWoAndLot(retryHandle, woId, origId, lotId, 10L, 1000L, clockMs)
        val pb = ProcessBatchId("pb-rb-retry-1")
        submitBatch(retryHandle, woId, origId, lotId, pb, ExecutionTokenId("et-root"), 10L, 1000L, tok)
          .fold(e => fail(e.toString), _.equipmentAreaBatchId) should not be None
        eventually {
          hostSnap(retryHandle.hosts((aId, eqA))).executionState shouldBe EquipmentState.Running
        }
        val eabA = hostSnap(retryHandle.hosts((aId, eqA))).activeAreaBatchId.getOrElse(fail("eqA"))
        val repP = testKit.createTestProbe[Either[RejectCode, Unit]]()
        retryHandle.hosts((aId, eqA)) ! ReportFromEquipment(eabA, 1L, TerminalReport("ok-a"), repP.ref)
        repP.receiveMessage() shouldBe Right(())
        eventually {
          hostSnap(retryHandle.hosts((bId, eqB))).executionState shouldBe EquipmentState.Running
        }
        val eabB = hostSnap(retryHandle.hosts((bId, eqB))).activeAreaBatchId.getOrElse(fail("eqB"))
        retryHandle.hosts((bId, eqB)) ! ReportFromEquipment(eabB, 1L, TerminalReport("ok-b"), repP.ref)
        repP.receiveMessage() shouldBe Right(())
        eventually {
          lotSnap(lotRef).lotPhase shouldBe LotPhase.Terminal.name
          lotSnap(lotRef).completedItems shouldBe 10L
        }
      } finally {
        retryHandle.stop()
      }
    }

    "preserve state.batches(pb) across HandleTransferMaterialAcquired when next-hop reuses the same ProcessBatchId" in {
      val clockMs = new AtomicLong(baseEpochMs + 500000L)
      val woId = WorkOrderId(uid("wo-samepb"))
      val origId = OriginalLotId(uid("orig-samepb"))
      val lotId = LotId(uid("lot-samepb"))
      val aId = AreaId(uid("area-same-a"))
      val bId = AreaId(uid("area-same-b"))
      val eqA = EquipmentId(uid("eq-same-a"))
      val eqB = EquipmentId(uid("eq-same-b"))
      val errors = new CopyOnWriteArrayList[(String, RejectCode)]()
      val obs = CustodyDeliveryObservers(onCoordinationError = (ctx, err) => { val _ = errors.add((ctx, err)) })
      val reg = buildSameBatchIdTwoAreaRegistry(woId, origId, lotId, aId, bId)
      val (handle, _, _) =
        buildRuntime(woId, origId, lotId, clockMs, aId, bId, Vector(eqA), Vector(eqB), reg, observers = obs)
      try {
        val (woRef, lotRef, tok) = bootstrapWoAndLot(handle, woId, origId, lotId, 10L, 1000L, clockMs)
        val samePb = ProcessBatchId("pb-reused-hop")
        submitBatch(handle, woId, origId, lotId, samePb, ExecutionTokenId("et-root"), 10L, 1000L, tok)
          .fold(e => fail(e.toString), _.equipmentAreaBatchId) should not be None
        eventually {
          hostSnap(handle.hosts((aId, eqA))).executionState shouldBe EquipmentState.Running
        }
        val eabA = hostSnap(handle.hosts((aId, eqA))).activeAreaBatchId.getOrElse(fail("Expected eqA active"))
        val repP = testKit.createTestProbe[Either[RejectCode, Unit]]()
        clockMs.addAndGet(200L)
        handle.hosts((aId, eqA)) ! ReportFromEquipment(eabA, 1L, TerminalReport("ok-a"), repP.ref)
        repP.receiveMessage() shouldBe Right(())

        // Direct transfer Host A -> Area B with SAME ProcessBatchId MUST keep state.batches(samePb) alive!
        eventually {
          hostSnap(handle.hosts((bId, eqB))).executionState shouldBe EquipmentState.Running
          hostSnap(handle.hosts((bId, eqB))).externalTicketRef shouldBe Some(ExternalTicketRef(s"tkt-${samePb.value}"))
        }
        val eabB = hostSnap(handle.hosts((bId, eqB))).activeAreaBatchId.getOrElse(fail("Expected eqB active"))
        clockMs.addAndGet(200L)
        handle.hosts((bId, eqB)) ! ReportFromEquipment(eabB, 1L, TerminalReport("ok-b"), repP.ref)
        repP.receiveMessage() shouldBe Right(())

        eventually {
          lotSnap(lotRef).lotPhase shouldBe LotPhase.Terminal.name
          lotSnap(lotRef).completedItems shouldBe 10L
          woSnap(woRef).inFlightItems shouldBe 0L
          mgrSnap(handle.areaManagers(aId)).usedItems shouldBe 0L
          mgrSnap(handle.areaManagers(bId)).usedItems shouldBe 0L
        }
        errors.asScala.toVector shouldBe Vector.empty
      } finally {
        handle.stop()
      }
    }

    "preserve hostPulls mutex when Prepare+Start exceeds outer askTimeout in tryPullAcrossAreaHosts" in {
      val clockMs = new AtomicLong(baseEpochMs + 600000L)
      val woId = WorkOrderId(uid("wo-slow"))
      val origId = OriginalLotId(uid("orig-slow"))
      val lotId = LotId(uid("lot-slow"))
      val aId = AreaId(uid("area-slow-a"))
      val bId = AreaId(uid("area-slow-b"))
      val eqA = EquipmentId(uid("eq-slow-a"))
      val eqB = EquipmentId(uid("eq-slow-b"))

      val prepareCount = new AtomicInteger(0)
      val releaseStart = Promise[Unit]()
      val enteredStart = new CountDownLatch(1)
      val slowBehA = new EquipmentBehavior[WholeBatchInput[String], String] {
        override val capabilities: Set[LifecycleCommandKind] = LifecycleCommandKind.all
        override def prepare(input: WholeBatchInput[String]): Future[Either[RejectCode, Unit]] = {
          val _ = prepareCount.incrementAndGet()
          val p = Promise[Either[RejectCode, Unit]]()
          system.scheduler.scheduleOnce(250.millis, () => { val _ = p.trySuccess(Right(())) })(system.executionContext)
          p.future
        }
        override def start(
            input: WholeBatchInput[String],
            report: Report
        ): Future[Either[RejectCode, Option[ExternalTicketRef]]] =
          if (input.manifest.batchId == ProcessBatchId("pb-slow-1")) {
            enteredStart.countDown()
            releaseStart.future.map(_ => Right(Some(ExternalTicketRef("tkt-slow-1"))))(system.executionContext)
          } else {
            Future.successful(Right(Some(ExternalTicketRef(s"tkt-${input.manifest.batchId.value}"))))
          }
        override def pause(): Future[Either[RejectCode, Unit]] = Future.successful(Right(()))
        override def resume(): Future[Either[RejectCode, Unit]] = Future.successful(Right(()))
        override def gracefulStop(): Future[Either[RejectCode, Unit]] = Future.successful(Right(()))
        override def abort(): Future[Either[RejectCode, Unit]] = Future.successful(Right(()))
        override def onPassivate(): Future[Either[RejectCode, Unit]] = Future.successful(Right(()))
        override def onRecoveryCompleted(
            ctx: RecoveryContext[WholeBatchInput[String]]
        ): Future[Either[RejectCode, Unit]] =
          Future.successful(Right(()))
      }
      val reg = buildTwoAreaRegistry(woId, origId, lotId, aId, bId, behaviorA = slowBehA)
      val shortDeliverySettings = CustodyDeliverySettings
        .create(
          askTimeout = 400.millis,
          directTransportLeaseTtl = 60.seconds,
          poolReservationLeaseTtl = 60.seconds,
          defaultGroupKey = GroupKey("grp-slow"),
          defaultPriorityTier = 1L,
          transferSettings =
            DeliveryTransferSettings.create(30.seconds, 30.seconds, 2L, 50, 2).fold(e => fail(e.toString), identity)
        )
        .fold(e => fail(e.toString), identity)
      val config = CustodyDeliveryBootstrapConfig(
        controlPlaneId = uid("cp-slow"),
        tokenSigner = signer,
        proofVerifier = verifier,
        controlPlaneSettings = cpSettings,
        registry = reg,
        areas = Vector(
          AreaBootstrapSpec(aId, nodeA, mgrSettings(), hostSettings, Vector(eqA)),
          AreaBootstrapSpec(bId, nodeB, mgrSettings(), hostSettings, Vector(eqB))
        ),
        pools = Vector.empty,
        deliverySettings = shortDeliverySettings,
        bootstrapOperator = adminActor,
        terminalExitActor = Some(opsActor),
        autoArmPoolTimers = false,
        clock = () => Instant.ofEpochMilli(clockMs.get())
      )
      val handle = CustodyDeliveryBootstrap.start(system, config).futureValue.fold(e => fail(e.toString), identity)
      try {
        val (_, _, tok) = bootstrapWoAndLot(handle, woId, origId, lotId, 20L, 2000L, clockMs)
        val pb1 = ProcessBatchId("pb-slow-1")
        val sub1P = testKit.createTestProbe[Either[RejectCode, EntryBatchSubmissionAck]]()
        handle.coordinator ! SubmitEntryBatchCommand(
          woId,
          origId,
          lotId,
          nodeA,
          pb1,
          ExecutionTokenId("et-root"),
          WholeBatchInput("s1", BatchManifest(pb1, origId, lotId, 10L, 1000L, Vector.empty)),
          128L,
          None,
          None,
          None,
          tok,
          sub1P.ref
        )
        enteredStart.await(5, TimeUnit.SECONDS) shouldBe true
        // Wait for the outer ask(CompleteHostPullAndPrepare) to time out at 400ms while inner StartCommand (budget 250+400=650ms) is STILL active!
        val sub1Res = sub1P.receiveMessage(5.seconds)
        sub1Res shouldBe Left(
          CoreRejectCodes.harmless(s"${CustodyDeliveryRuntimeRejectCodes.HostPullFailed}:TimeoutException")
        )

        // While start() is STILL executing, a concurrent TriggerAreaPullCommand MUST see hostPulls STILL locked (Right(None))
        val pullP = testKit.createTestProbe[Either[RejectCode, Option[EquipmentAreaBatchId]]]()
        handle.coordinator ! TriggerAreaPullCommand(aId, eqA, pullP.ref)
        pullP.receiveMessage() shouldBe Right(None)
        prepareCount.get() shouldBe 1

        // Unblock start() before its own 400ms ask timeout expires -> eqA transitions to Running cleanly!
        val _ = releaseStart.trySuccess(())
        eventually {
          hostSnap(handle.hosts((aId, eqA))).executionState shouldBe EquipmentState.Running
          hostSnap(handle.hosts((aId, eqA))).externalTicketRef shouldBe Some(ExternalTicketRef("tkt-slow-1"))
        }
      } finally {
        val _ = releaseStart.trySuccess(())
        handle.stop()
      }
    }

    "report WorkOrder UpdateConwipCommand rejections on terminal fallback to observers" in {
      val clockMs = new AtomicLong(baseEpochMs + 700000L)
      val woId = WorkOrderId(uid("wo-conwip-err"))
      val origId = OriginalLotId(uid("orig-conwip-err"))
      val lotId = LotId(uid("lot-conwip-err"))
      val aId = AreaId(uid("area-cw-a"))
      val bId = AreaId(uid("area-cw-b"))
      val eqA = EquipmentId(uid("eq-cw-a"))
      val eqB = EquipmentId(uid("eq-cw-b"))
      val errors = new CopyOnWriteArrayList[(String, RejectCode)]()
      val obs = CustodyDeliveryObservers(onCoordinationError = (ctx, err) => { val _ = errors.add((ctx, err)) })
      val reg = buildTwoAreaRegistry(woId, origId, lotId, aId, bId)
      val (handle, _, _) =
        buildRuntime(woId, origId, lotId, clockMs, aId, bId, Vector(eqA), Vector(eqB), reg, observers = obs)
      try {
        val (_, lotRef, tok) = bootstrapWoAndLot(handle, woId, origId, lotId, 10L, 1000L, clockMs)

        val conwipReject = CoreRejectCodes.harmless(CoreRejectCodes.OutcomeConservationBroken)
        val rejectingWoRef = testKit.spawn(
          Behaviors.receiveMessage[WorkOrderCommand] {
            case u: UpdateConwipCommand =>
              u.replyTo ! Left(conwipReject)
              Behaviors.same
            case _ => Behaviors.same
          },
          uid("rejecting-wo")
        )
        val regWoP = testKit.createTestProbe[Either[RejectCode, CoordinatorView]]()
        handle.coordinator ! RegisterWorkOrderCommand(woId, rejectingWoRef, regWoP.ref)
        regWoP.receiveMessage().fold(e => fail(e.toString), _.topologyBound) shouldBe true

        val pb = ProcessBatchId("pb-cw-1")
        submitBatch(handle, woId, origId, lotId, pb, ExecutionTokenId("et-root"), 10L, 1000L, tok)
          .fold(e => fail(e.toString), _.equipmentAreaBatchId) should not be None
        val eabA = hostSnap(handle.hosts((aId, eqA))).activeAreaBatchId.getOrElse(fail("Expected eqA active"))
        val repP = testKit.createTestProbe[Either[RejectCode, Unit]]()
        clockMs.addAndGet(200L)
        handle.hosts((aId, eqA)) ! ReportFromEquipment(eabA, 1L, TerminalReport("ok-a"), repP.ref)
        repP.receiveMessage() shouldBe Right(())

        eventually {
          hostSnap(handle.hosts((bId, eqB))).executionState shouldBe EquipmentState.Running
        }

        val eabB = hostSnap(handle.hosts((bId, eqB))).activeAreaBatchId.getOrElse(fail("Expected eqB active"))
        clockMs.addAndGet(200L)
        handle.hosts((bId, eqB)) ! ReportFromEquipment(eabB, 1L, TerminalReport("ok-b"), repP.ref)
        repP.receiveMessage() shouldBe Right(())

        eventually {
          lotSnap(lotRef).lotPhase shouldBe LotPhase.Terminal.name
          errors.asScala.toVector.contains((s"wo-conwip:${woId.value}", conwipReject)) shouldBe true
        }
      } finally {
        handle.stop()
      }
    }

    "preserve original sourceCtx on same-ProcessBatchId next-hop backpressure retry without double-converting input" in {
      val clockMs = new AtomicLong(baseEpochMs + 800000L)
      val woId = WorkOrderId(uid("wo-same-retry"))
      val origId = OriginalLotId(uid("orig-same-retry"))
      val lotId = LotId(uid("lot-same-retry"))
      val aId = AreaId(uid("area-sr-a"))
      val bId = AreaId(uid("area-sr-b"))
      val eqA = EquipmentId(uid("eq-sr-a"))
      val eqB = EquipmentId(uid("eq-sr-b"))
      val observedPayloadsB = new CopyOnWriteArrayList[String]()
      val backpressureErrs = new CopyOnWriteArrayList[(AreaId, ProcessBatchId, RejectCode)]()
      val baseReg = buildSameBatchIdTwoAreaRegistry(woId, origId, lotId, aId, bId)
      val behB = new ConfigurableStepBehavior(prepareFn = in => {
        val _ = observedPayloadsB.add(in.whole)
        Right(())
      })
      val stepB = baseReg.steps(nodeB).copy(behavior = behB)
      val reg = StepRouteRegistry
        .create(
          woId,
          nodeA,
          baseReg.steps.updated(nodeB, stepB),
          baseReg.routeFactory,
          defaultNeedsPostConditioning = false
        )
        .fold(e => fail(e.toString), identity)
      val obs = CustodyDeliveryObservers(onBackpressure = (a, pb, r) => { val _ = backpressureErrs.add((a, pb, r)) })
      // Zero pools so while Area B is Draining, routeNextHopDirectOrBuffered fails with NoCustodyPoolAvailable
      val cfg = CustodyDeliveryBootstrapConfig(
        controlPlaneId = uid("cp-same-retry"),
        tokenSigner = signer,
        proofVerifier = verifier,
        controlPlaneSettings = cpSettings,
        registry = reg,
        areas = Vector(
          AreaBootstrapSpec(aId, nodeA, mgrSettings(), hostSettingsWithRetry(100.millis), Vector(eqA)),
          AreaBootstrapSpec(bId, nodeB, mgrSettings(), hostSettingsWithRetry(100.millis), Vector(eqB))
        ),
        pools = Vector.empty,
        deliverySettings = deliverySettings(),
        bootstrapOperator = adminActor,
        terminalExitActor = Some(opsActor),
        observers = obs,
        autoArmPoolTimers = false,
        clock = () => Instant.ofEpochMilli(clockMs.get())
      )
      val handle = CustodyDeliveryBootstrap.start(system, cfg).futureValue.fold(e => fail(e.toString), identity)
      try {
        val (_, lotRef, tok) = bootstrapWoAndLot(handle, woId, origId, lotId, 10L, 1000L, clockMs)
        // Drain Area B so direct admission fails and pool fallback hits NoCustodyPoolAvailable
        handle.equipmentControlGateway
          .drainArea(bId, opsActor)
          .futureValue
          .fold(e => fail(e.toString), _.maintenanceMode) shouldBe
          net.imadz.monarch.persistence.equipment.AreaMaintenanceMode.DrainingName

        val samePb = ProcessBatchId("pb-same-bp")
        submitBatch(handle, woId, origId, lotId, samePb, ExecutionTokenId("et-root"), 10L, 1000L, tok)
          .fold(e => fail(e.toString), _.equipmentAreaBatchId) should not be None
        val eabA = hostSnap(handle.hosts((aId, eqA))).activeAreaBatchId.getOrElse(fail("Expected eqA active"))
        val repP = testKit.createTestProbe[Either[RejectCode, Unit]]()
        handle.hosts((aId, eqA)) ! ReportFromEquipment(eabA, 1L, TerminalReport("ok-a"), repP.ref)
        repP.receiveMessage() shouldBe Right(())

        // Backpressure fires and releases outbox without overwriting state.batches(samePb) with nextCtx
        eventually {
          backpressureErrs.asScala.exists(
            _._3.businessCode == CustodyDeliveryRuntimeRejectCodes.NoCustodyPoolAvailable
          ) shouldBe true
        }

        // Resume Area B -> Host A outbox redelivery MUST see original sourceCtx and convert once to "ok-a->B"
        handle.equipmentControlGateway
          .resumeArea(bId, opsActor)
          .futureValue
          .fold(e => fail(e.toString), _.maintenanceMode) shouldBe
          net.imadz.monarch.persistence.equipment.AreaMaintenanceMode.NormalName

        eventually {
          hostSnap(handle.hosts((bId, eqB))).executionState shouldBe EquipmentState.Running
        }
        observedPayloadsB.asScala.toVector shouldBe Vector("ok-a->B")

        val eabB = hostSnap(handle.hosts((bId, eqB))).activeAreaBatchId.getOrElse(fail("Expected eqB active"))
        handle.hosts((bId, eqB)) ! ReportFromEquipment(eabB, 1L, TerminalReport("ok-b"), repP.ref)
        repP.receiveMessage() shouldBe Right(())
        eventually {
          lotSnap(lotRef).lotPhase shouldBe LotPhase.Terminal.name
          lotSnap(lotRef).completedItems shouldBe 10L
        }
      } finally handle.stop()
    }

    "guard PostAcquire HandleTransferStartupFailed, stale RecordPendingExpiredReservation, and PreAcquire Host->Pool/Area rollback" in {
      val clockMs = new AtomicLong(baseEpochMs + 900000L)
      val woId = WorkOrderId(uid("wo-phase-guard"))
      val origId = OriginalLotId(uid("orig-phase-guard"))
      val lotId = LotId(uid("lot-phase-guard"))
      val aId = AreaId(uid("area-pg-a"))
      val bId = AreaId(uid("area-pg-b"))
      val eqA = EquipmentId(uid("eq-pg-a"))
      val eqB = EquipmentId(uid("eq-pg-b"))
      val errors = new CopyOnWriteArrayList[(String, RejectCode)]()
      val transferFaults = new CopyOnWriteArrayList[DeliveryTransferFaultEvent]()
      val obs = CustodyDeliveryObservers(
        onCoordinationError = (ctx, err) => { val _ = errors.add((ctx, err)) },
        onTransferVerificationRequired = ev => { val _ = transferFaults.add(ev) }
      )
      val reg = buildTwoAreaRegistry(woId, origId, lotId, aId, bId)
      val (handle, areaOutId, _) =
        buildRuntime(woId, origId, lotId, clockMs, aId, bId, Vector(eqA), Vector(eqB), reg, observers = obs)
      try {
        val (_, _, tok) = bootstrapWoAndLot(handle, woId, origId, lotId, 20L, 2000L, clockMs)

        // Part A1: PreAcquire startup failure on Host -> Area (newly minted pbNext) MUST remove leaked pbNext cleanly
        val pbPhantom = ProcessBatchId("pb-pg-phantom")
        val phantomCtx = ActiveBatchContext(
          woId,
          origId,
          lotId,
          pbPhantom,
          nodeB,
          bId,
          ExecutionTokenId("et-root"),
          WholeBatchInput("ph", BatchManifest(pbPhantom, origId, lotId, 10L, 1000L, Vector.empty)),
          256L,
          GroupKey("grp-pg"),
          1L,
          None
        )
        val phantomPb =
          ProcessBatch[WholeBatchInput[String], String](pbPhantom, woId, origId, lotId, bId, phantomCtx.input)
        val badXferId = TransferId("xfer-pg-preacquire-fail")
        handle.coordinator ! LaunchTransferCommand(
          transferId = badXferId,
          reservationId = CustodyReservationId("res-pg-pre-1"),
          custodyKey = CustodyKey("ck-pg-pre-1"),
          sourceLocation = CustodyDeliveryPlanner.hostLocationRef(aId, eqA),
          destLocation = CustodyDeliveryPlanner.areaInputLocationRef(bId),
          leaseExpiresAtMillis = clockMs.get() + 60000L,
          source = TransferSourceBinding.FromEquipmentHost(
            aId,
            EquipmentId("eq-nonexistent"),
            EquipmentAreaBatchId("eab-ghost"),
            1L,
            pbPhantom,
            needsPostConditioning = false,
            clockMs.get() + 60000L
          ),
          dest = TransferDestBindingSpec.ToAreaInput(
            bId,
            eqB,
            AreaBatchRegistration(phantomPb, 256L, GroupKey("grp-pg")),
            1L,
            None
          ),
          batch = phantomCtx,
          registerBatchContext = true,
          preAcquire =
            TransferPhase.PreAcquire(originStagedEntry = None, pendingOutboxAck = None, terminalPruneAction = None)
        )
        // Trigger immediate startup failure while still in PreAcquire -> pbPhantom MUST be removed from state.batches!
        handle.coordinator ! HandleTransferStartupFailed(badXferId, CoreRejectCodes.harmless("SIM_PRE_START_FAIL"))
        eventually {
          coordSnap(handle.coordinator).activeTransferCount shouldBe 0
          coordSnap(handle.coordinator).activeBatchCount shouldBe 0
        }

        // Part A2: PreAcquire startup failure on Host -> Pool (existing pbHost) MUST cancel pool reservation and restore previous ActiveInArea!
        val pbHost = ProcessBatchId("pb-pg-host-rb")
        submitBatch(handle, woId, origId, lotId, pbHost, ExecutionTokenId("et-root"), 10L, 1000L, tok)
          .fold(e => fail(e.toString), _.equipmentAreaBatchId) should not be None
        val eabHost = hostSnap(handle.hosts((aId, eqA))).activeAreaBatchId.getOrElse(fail("Expected eqA active"))
        val rbResId = CustodyReservationId("res-pg-host-rb")
        val rbSlot = CustodySlotId("ao-2")
        val rbPart = CustodyPartitionId("pa")
        val rbResP = testKit.createTestProbe[Either[RejectCode, CustodyPoolView]]()
        handle.custodyPools(areaOutId) ! ReserveSlotCommand(
          areaOutId,
          rbSlot,
          rbPart,
          rbResId,
          pbHost,
          woId,
          lotId,
          origId,
          10L,
          1000L,
          Some(60000L),
          duplicateCustodyElsewhere = false,
          rbResP.ref
        )
        rbResP.receiveMessage().fold(e => fail(e.toString), _.reservedSlots) shouldBe 1L
        val rbXferId = TransferId("xfer-pg-host-pool-fail")
        val rbCtx = ActiveBatchContext(
          woId,
          origId,
          lotId,
          pbHost,
          nodeA,
          aId,
          ExecutionTokenId("et-root"),
          WholeBatchInput(pbHost.value, BatchManifest(pbHost, origId, lotId, 10L, 1000L, Vector.empty)),
          256L,
          GroupKey("grp-pg"),
          1L,
          None
        )
        handle.coordinator ! LaunchTransferCommand(
          transferId = rbXferId,
          reservationId = rbResId,
          custodyKey = CustodyKey("ck-pg-host-rb"),
          sourceLocation = CustodyDeliveryPlanner.hostLocationRef(aId, eqA),
          destLocation = CustodyDeliveryPlanner.poolLocationRef(areaOutId),
          leaseExpiresAtMillis = clockMs.get() + 60000L,
          source = TransferSourceBinding.FromEquipmentHost(
            aId,
            EquipmentId("eq-nonexistent"),
            eabHost,
            1L,
            pbHost,
            needsPostConditioning = false,
            clockMs.get() + 60000L
          ),
          dest = TransferDestBindingSpec.ToCustodyPool(
            areaOutId,
            rbSlot,
            rbPart,
            CustodyEntryId("ent-pg-host-rb"),
            nodeA,
            aId,
            StagedCustodyPurpose.BufferedForArea
          ),
          batch = rbCtx,
          registerBatchContext = true,
          preAcquire =
            TransferPhase.PreAcquire(originStagedEntry = None, pendingOutboxAck = None, terminalPruneAction = None)
        )
        handle.coordinator ! HandleTransferStartupFailed(rbXferId, CoreRejectCodes.harmless("SIM_HOST_POOL_PRE_FAIL"))
        eventually {
          coordSnap(handle.coordinator).activeTransferCount shouldBe 0
          coordSnap(handle.coordinator).activeBatchCount shouldBe 1
          poolSnap(handle.custodyPools(areaOutId)).reservedSlots shouldBe 0L
        }
        // Restored ActiveInArea(aId, Some((eqA, eabHost))) allows normal terminal exit & pruning of pbHost!
        val repHostP = testKit.createTestProbe[Either[RejectCode, Unit]]()
        handle.hosts((aId, eqA)) ! ReportFromEquipment(eabHost, 1L, TerminalReport("FAIL"), repHostP.ref)
        repHostP.receiveMessage() shouldBe Right(())
        eventually {
          coordSnap(handle.coordinator).activeBatchCount shouldBe 0
          hostSnap(handle.hosts((aId, eqA))).occupancyPhase shouldBe OccupancyPhase.Available
        }

        // Part B: PostAcquire late HandleTransferStartupFailed & stale RecordPendingExpiredReservation MUST NOT kill live transfer!
        handle.equipmentControlGateway
          .drainArea(bId, opsActor)
          .futureValue
          .fold(e => fail(e.toString), _.maintenanceMode) shouldBe
          net.imadz.monarch.persistence.equipment.AreaMaintenanceMode.DrainingName

        val pbLive = ProcessBatchId("pb-pg-live")
        val slotId = CustodySlotId("ao-1")
        val partId = CustodyPartitionId("pa")
        val seedResId = CustodyReservationId("res-pg-seed")
        val seedEntryId = CustodyEntryId("ent-pg-seed")
        val seedKey = CustodyKey("ck-pg-seed")
        val resP = testKit.createTestProbe[Either[RejectCode, CustodyPoolView]]()
        handle.custodyPools(areaOutId) ! ReserveSlotCommand(
          areaOutId,
          slotId,
          partId,
          seedResId,
          pbLive,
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
          slotId,
          seedEntryId,
          seedResId,
          pbLive,
          seedKey,
          10L,
          1000L,
          duplicateCustodyElsewhere = false,
          depP.ref
        )
        depP.receiveMessage().fold(e => fail(e.toString), _.occupiedItems) shouldBe 10L

        val liveXferId = TransferId("xfer-pg-post-live")
        val liveResId = CustodyReservationId("res-pg-post-live")
        val liveKey = CustodyKey("ck-pg-post-live")
        val liveCtx = ActiveBatchContext(
          woId,
          origId,
          lotId,
          pbLive,
          nodeB,
          bId,
          ExecutionTokenId("et-root"),
          WholeBatchInput("live", BatchManifest(pbLive, origId, lotId, 10L, 1000L, Vector.empty)),
          256L,
          GroupKey("grp-pg"),
          1L,
          None
        )
        val livePbObj = ProcessBatch[WholeBatchInput[String], String](pbLive, woId, origId, lotId, bId, liveCtx.input)
        handle.coordinator ! LaunchTransferCommand(
          transferId = liveXferId,
          reservationId = liveResId,
          custodyKey = liveKey,
          sourceLocation = CustodyDeliveryPlanner.poolLocationRef(areaOutId),
          destLocation = CustodyDeliveryPlanner.areaInputLocationRef(bId),
          leaseExpiresAtMillis = clockMs.get() + 60000L,
          source = TransferSourceBinding.FromCustodyPool(areaOutId, slotId, seedEntryId, seedKey, pbLive),
          dest = TransferDestBindingSpec.ToAreaInput(
            bId,
            eqB,
            AreaBatchRegistration(livePbObj, 256L, GroupKey("grp-pg")),
            1L,
            None
          ),
          batch = liveCtx,
          registerBatchContext = true,
          preAcquire =
            TransferPhase.PreAcquire(originStagedEntry = None, pendingOutboxAck = None, terminalPruneAction = None)
        )
        eventually {
          poolSnap(handle.custodyPools(areaOutId)).occupiedItems shouldBe 0L
          transferFaults.asScala.exists(_.transferId == liveXferId) shouldBe true
        }
        handle.coordinator ! RecordPendingExpiredReservation(liveXferId, CustodyReservationId("res-stale-wrong"))
        handle.coordinator ! HandleTransferStartupFailed(liveXferId, CoreRejectCodes.harmless("SIM_LATE_ASK_TIMEOUT"))

        eventually {
          errors.asScala.exists(_._1 == s"transfer-start-late:${liveXferId.value}") shouldBe true
        }
        coordSnap(handle.coordinator).activeTransferIds shouldBe Vector(liveXferId)
      } finally handle.stop()
    }
  }
}

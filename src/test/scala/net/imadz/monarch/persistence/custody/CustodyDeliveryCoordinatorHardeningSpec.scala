package net.imadz.monarch.persistence.custody

import akka.actor.typed.scaladsl.Behaviors
import net.imadz.monarch.domain._
import net.imadz.monarch.persistence.controlplane.ControlPlaneCommand._
import net.imadz.monarch.persistence.controlplane._
import net.imadz.monarch.persistence.custody.CustodyDeliveryCommand._
import net.imadz.monarch.persistence.equipment.EquipmentHostCommand._
import net.imadz.monarch.persistence.equipment._

import java.time.Instant
import java.util.concurrent.atomic.{AtomicInteger, AtomicLong, AtomicReference}
import scala.concurrent.duration._

/** Adversarial hardening end-to-end tests for Wave 2b4 Glue 4b1 (`W2b4-07b1`):
  *   1. 3-way `HandleHostPrepareRejected` (`Retryable -> RedispatchInArea`, `Harmless -> ReleaseAndReturnSameStep`,
  *      `DangerousKeepAlive -> HoldForVerification`)
  *   2. Real `autoArmPoolTimers = true` reservation expiry (incl. pre-`InTransit` `Acquiring` deferral) -> fallback
  *      `SharedStaging` diversion -> `Delivered`
  *   3. `SettlementClass.Uncertain` quarantine isolation under concurrent `SubmitEntryBatchCommand` & multi-host
  *      concurrency without head-host starvation
  */
final class CustodyDeliveryCoordinatorHardeningSpec extends CustodyDeliveryHardeningBase {

  "CustodyDeliveryCoordinator hardening & failure-mode coverage" should {

    "handle all 3 HandleHostPrepareRejected dispositions (RedispatchInArea, ReleaseAndReturnSameStep, HoldForVerification)" in {
      val clockMs = new AtomicLong(baseEpochMs)
      val woId = WorkOrderId(uid("wo-prep"))
      val origId = OriginalLotId(uid("orig-prep"))
      val lotId = LotId(uid("lot-prep"))
      val aId = AreaId(uid("area-prep-a"))
      val bId = AreaId(uid("area-prep-b"))
      val eq1 = EquipmentId(uid("eq-prep-1"))
      val eq2 = EquipmentId(uid("eq-prep-2"))
      val eqB = EquipmentId(uid("eq-prep-b"))

      val callCounter = new AtomicInteger(0)
      val modeRef = new AtomicReference[String]("RETRY_ONCE")
      val backpressureRef = new AtomicReference[Option[RejectCode]](None)
      val dangerRef = new AtomicReference[Option[RejectCode]](None)
      val behA = new ConfigurableStepBehavior(prepareFn = _ => {
        val n = callCounter.incrementAndGet()
        modeRef.get() match {
          case "RETRY_ONCE" if n == 1 => Left(RejectCode(RejectDisposition.Retryable, "TRANSIENT_PREP"))
          case "HARMLESS" => Left(CoreRejectCodes.harmless("BAD_INPUT_PREP"))
          case "DANGEROUS" => Left(RejectCode(RejectDisposition.DangerousKeepAlive, "INTERLOCK_UNKNOWN"))
          case _ => Right(())
        }
      })
      val observers = CustodyDeliveryObservers(
        onBackpressure = (_, _, code) => backpressureRef.set(Some(code)),
        onDangerousKeepAliveAlert = (_, code) => dangerRef.set(Some(code))
      )
      val reg = buildTwoAreaRegistry(woId, origId, lotId, aId, bId, behaviorA = behA)
      val (handle, _, _) =
        buildRuntime(woId, origId, lotId, clockMs, aId, bId, Vector(eq1, eq2), Vector(eqB), reg, observers)
      try {
        val (_, _, tok) = bootstrapWoAndLot(handle, woId, origId, lotId, 40L, 4000L, clockMs)

        // 1. Retryable -> RedispatchInArea onto sibling eq2 with capacity preserved, then starts Running on eq2!
        val pb1 = ProcessBatchId("pb-prep-retry")
        val in1 = WholeBatchInput("r1", BatchManifest(pb1, origId, lotId, 10L, 1000L, Vector.empty))
        val subP = testKit.createTestProbe[Either[RejectCode, EntryBatchSubmissionAck]]()
        handle.coordinator ! SubmitEntryBatchCommand(
          woId,
          origId,
          lotId,
          nodeA,
          pb1,
          ExecutionTokenId("et-root"),
          in1,
          128L,
          None,
          None,
          None,
          tok,
          subP.ref
        )
        subP.receiveMessage() shouldBe Left(RejectCode(RejectDisposition.Retryable, "TRANSIENT_PREP"))
        eventually {
          hostSnap(handle.hosts((aId, eq1))).occupancyPhase shouldBe OccupancyPhase.Available
          hostSnap(handle.hosts((aId, eq2))).executionState shouldBe EquipmentState.Running
          mgrSnap(handle.areaManagers(aId)).usedItems shouldBe 10L
        }
        val eabRetry = hostSnap(handle.hosts((aId, eq2))).activeAreaBatchId.getOrElse(fail("Expected eq2 active EAB"))
        val repP = testKit.createTestProbe[Either[RejectCode, Unit]]()
        clockMs.addAndGet(500L)
        handle.hosts((aId, eq2)) ! ReportFromEquipment(eabRetry, 1L, TerminalReport("ok-retry"), repP.ref)
        repP.receiveMessage() shouldBe Right(())
        eventually {
          mgrSnap(handle.areaManagers(aId)).usedItems shouldBe 0L
          hostSnap(handle.hosts((bId, eqB))).executionState shouldBe EquipmentState.Running
        }

        // 2. Harmless -> ReleaseAndReturnSameStep releases EquipmentManager capacity cleanly, prunes pb2 from activeBatches, and fires onBackpressure!
        val beforePb2Count = coordSnap(handle.coordinator).activeBatchCount
        modeRef.set("HARMLESS")
        val pb2 = ProcessBatchId("pb-prep-harm")
        val in2 = WholeBatchInput("r2", BatchManifest(pb2, origId, lotId, 10L, 1000L, Vector.empty))
        handle.coordinator ! SubmitEntryBatchCommand(
          woId,
          origId,
          lotId,
          nodeA,
          pb2,
          ExecutionTokenId("et-root"),
          in2,
          128L,
          None,
          None,
          None,
          tok,
          subP.ref
        )
        subP.receiveMessage() shouldBe Left(CoreRejectCodes.harmless("BAD_INPUT_PREP"))
        eventually {
          mgrSnap(handle.areaManagers(aId)).usedItems shouldBe 0L
          mgrSnap(handle.areaManagers(aId)).inFlightCount shouldBe 0
          backpressureRef.get() shouldBe Some(CoreRejectCodes.harmless("BAD_INPUT_PREP"))
          // Finding #5: ReleaseAndReturnSameStep MUST prune pb2 from activeBatches (not leak +1)
          coordSnap(handle.coordinator).activeBatchCount shouldBe beforePb2Count
        }

        // 3. DangerousKeepAlive -> HoldForVerification holds manager capacity & keeps host in (Idle, Occupied) + alert!
        modeRef.set("DANGEROUS")
        val pb3 = ProcessBatchId("pb-prep-danger")
        val in3 = WholeBatchInput("r3", BatchManifest(pb3, origId, lotId, 10L, 1000L, Vector.empty))
        handle.coordinator ! SubmitEntryBatchCommand(
          woId,
          origId,
          lotId,
          nodeA,
          pb3,
          ExecutionTokenId("et-root"),
          in3,
          128L,
          None,
          None,
          None,
          tok,
          subP.ref
        )
        subP.receiveMessage() shouldBe Left(RejectCode(RejectDisposition.DangerousKeepAlive, "INTERLOCK_UNKNOWN"))
        eventually {
          hostSnap(handle.hosts((aId, eq1))).occupancyPhase shouldBe OccupancyPhase.Occupied
          hostSnap(handle.hosts((aId, eq1))).verificationRequired shouldBe true
          mgrSnap(handle.areaManagers(aId)).heldVerificationCount shouldBe 1
          dangerRef.get() shouldBe Some(RejectCode(RejectDisposition.DangerousKeepAlive, "INTERLOCK_UNKNOWN"))
        }

        // Finding #3: Resolving DangerousKeepAlive with ConfirmedNotStarted MUST prune pb3 from batches so
        // activeBatchCount drops cleanly and a subsequent batch on eq1 gets accurate PrepareRejected accounting!
        val resP = testKit.createTestProbe[HostCommandReply]()
        handle.hosts((aId, eq1)) ! ResolveVerificationCommand(
          VerificationResolution.ConfirmedNotStarted,
          tok,
          opsActor.operatorId,
          "not-started-prep-danger",
          resP.ref
        )
        resP.receiveMessage() shouldBe HostCommandReply.TransitionCompleted(EquipmentState.Idle)
        eventually {
          hostSnap(handle.hosts((aId, eq1))).occupancyPhase shouldBe OccupancyPhase.Available
          mgrSnap(handle.areaManagers(aId)).heldVerificationCount shouldBe 0
          coordSnap(handle.coordinator).activeBatchCount shouldBe beforePb2Count
        }
        modeRef.set("HARMLESS")
        backpressureRef.set(None)
        val pb4 = ProcessBatchId("pb-prep-after-danger")
        val in4 = WholeBatchInput("r4", BatchManifest(pb4, origId, lotId, 10L, 1000L, Vector.empty))
        handle.coordinator ! SubmitEntryBatchCommand(
          woId,
          origId,
          lotId,
          nodeA,
          pb4,
          ExecutionTokenId("et-root"),
          in4,
          128L,
          None,
          None,
          None,
          tok,
          subP.ref
        )
        subP.receiveMessage() shouldBe Left(CoreRejectCodes.harmless("BAD_INPUT_PREP"))
        eventually {
          mgrSnap(handle.areaManagers(aId)).usedItems shouldBe 0L
          mgrSnap(handle.areaManagers(aId)).inFlightCount shouldBe 0
          backpressureRef.get() shouldBe Some(CoreRejectCodes.harmless("BAD_INPUT_PREP"))
          coordSnap(handle.coordinator).activeBatchCount shouldBe beforePb2Count
        }
      } finally handle.stop()
    }

    "divert transfer to SharedStaging fallback when real autoArmPoolTimers expires AreaOutput reservation in transit" in {
      val woId = WorkOrderId(uid("wo-divert"))
      val origId = OriginalLotId(uid("orig-divert"))
      val lotId = LotId(uid("lot-divert"))
      val aId = AreaId(uid("area-div-a"))
      val bId = AreaId(uid("area-div-b"))
      val eqA = EquipmentId(uid("eq-div-a"))
      val eqB = EquipmentId(uid("eq-div-b"))

      val reg = buildTwoAreaRegistry(woId, origId, lotId, aId, bId)
      val clockOffsetMs = new AtomicLong(0L)
      val shiftableClock: () => Instant = () => Instant.ofEpochMilli(Instant.now().toEpochMilli + clockOffsetMs.get())
      val areaOutId = CustodyPoolId(uid("p-div-out"))
      val sharedId = CustodyPoolId(uid("p-div-shared"))
      val shortPoolTtl = 180.millis
      val longPoolTtl = 60.seconds
      val config = CustodyDeliveryBootstrapConfig(
        controlPlaneId = uid("cp-div"),
        tokenSigner = signer,
        proofVerifier = verifier,
        controlPlaneSettings = cpSettings,
        registry = reg,
        areas = Vector(
          AreaBootstrapSpec(aId, nodeA, mgrSettings(), hostSettings, Vector(eqA)),
          AreaBootstrapSpec(bId, nodeB, mgrSettings(), hostSettings, Vector(eqB))
        ),
        pools = Vector(
          CustodyPoolBootstrapSpec(
            areaOutId,
            CustodyZoneKind.AreaOutput,
            Some(aId),
            2L,
            100L,
            Map(CustodyPartitionId("pa") -> CustodyPartitionCap(2L, 100L)),
            Vector(CustodySlotId("ao-1"), CustodySlotId("ao-2")),
            poolSettings(shortPoolTtl)
          ),
          CustodyPoolBootstrapSpec(
            sharedId,
            CustodyZoneKind.SharedStaging,
            None,
            4L,
            200L,
            Map(CustodyPartitionId("ps") -> CustodyPartitionCap(4L, 200L)),
            Vector(CustodySlotId("sh-1"), CustodySlotId("sh-2"), CustodySlotId("sh-3"), CustodySlotId("sh-4")),
            poolSettings(longPoolTtl)
          )
        ),
        deliverySettings = deliverySettings(shortPoolTtl),
        bootstrapOperator = adminActor,
        terminalExitActor = Some(opsActor),
        autoArmPoolTimers = true,
        clock = shiftableClock
      )
      val handle = CustodyDeliveryBootstrap.start(system, config).futureValue.fold(e => fail(e.toString), identity)
      try {
        val realHostA = handle.hosts((aId, eqA))
        // After real Host A confirms ReportMaterialDeparted (< 180ms), advance logical clock by +250ms so AreaOutput's reservation expires right as DeliveryTransfer enters InTransit!
        val shiftOnDepartHostA = testKit.spawn(
          Behaviors.receive[EquipmentHostCommand[WholeBatchInput[String], String]] { (ctx, msg) =>
            msg match {
              case dep: ReportMaterialDeparted[WholeBatchInput[String], String] =>
                val interceptor =
                  ctx.spawnAnonymous(Behaviors.receiveMessage[Either[RejectCode, OccupancyTransitionReply]] {
                    case res @ Right(_) =>
                      clockOffsetMs.addAndGet(250L)
                      dep.replyTo ! res
                      Behaviors.stopped
                    case res @ Left(_) =>
                      dep.replyTo ! res
                      Behaviors.stopped
                  })
                realHostA ! dep.copy(replyTo = interceptor)
                Behaviors.same
              case other =>
                realHostA ! other
                Behaviors.same
            }
          },
          s"shift-host-${uid("d")}"
        )
        val rebindTopo = CoordinatorTopology[WholeBatchInput[String], String, String](
          registry = reg,
          controlPlane = handle.controlPlane,
          workOrders = Map.empty,
          lots = Map.empty,
          areaManagers = handle.areaManagers,
          hostsByArea = Map(aId -> Vector(eqA -> shiftOnDepartHostA), bId -> Vector(eqB -> handle.hosts((bId, eqB)))),
          hosts = handle.hosts.updated((aId, eqA), shiftOnDepartHostA),
          pools = Map(
            areaOutId -> CustodyPoolDescriptor(
              areaOutId,
              CustodyZoneKind.AreaOutput,
              Some(aId),
              Vector(CustodySlotId("ao-1"), CustodySlotId("ao-2")),
              Vector(CustodyPartitionId("pa")),
              handle.custodyPools(areaOutId)
            ),
            sharedId -> CustodyPoolDescriptor(
              sharedId,
              CustodyZoneKind.SharedStaging,
              None,
              Vector(CustodySlotId("sh-1"), CustodySlotId("sh-2"), CustodySlotId("sh-3"), CustodySlotId("sh-4")),
              Vector(CustodyPartitionId("ps")),
              handle.custodyPools(sharedId)
            )
          ),
          terminalExitActor = Some(opsActor)
        )
        val bindP = testKit.createTestProbe[Either[RejectCode, CoordinatorView]]()
        handle.coordinator ! BindTopologyCommand(rebindTopo, bindP.ref)
        bindP.receiveMessage().fold(e => fail(e.toString), _.topologyBound) shouldBe true

        val nowAtom = new AtomicLong(shiftableClock().toEpochMilli)
        val (_, _, tok) = bootstrapWoAndLot(handle, woId, origId, lotId, 15L, 1500L, nowAtom)
        handle.equipmentControlGateway
          .drainArea(bId, opsActor)
          .futureValue
          .fold(e => fail(e.toString), _.maintenanceMode) shouldBe AreaMaintenanceMode.DrainingName

        val pb1 = ProcessBatchId("pb-divert-1")
        val in1 = WholeBatchInput("div", BatchManifest(pb1, origId, lotId, 15L, 1500L, Vector.empty))
        val subP = testKit.createTestProbe[Either[RejectCode, EntryBatchSubmissionAck]]()
        handle.coordinator ! SubmitEntryBatchCommand(
          woId,
          origId,
          lotId,
          nodeA,
          pb1,
          ExecutionTokenId("et-root"),
          in1,
          128L,
          None,
          None,
          None,
          tok,
          subP.ref
        )
        val eab1 =
          subP.receiveMessage().fold(e => fail(e.toString), _.equipmentAreaBatchId.getOrElse(fail("Expected EAB")))

        val repP = testKit.createTestProbe[Either[RejectCode, Unit]]()
        realHostA ! ReportFromEquipment(eab1, 1L, TerminalReport("ok-divert"), repP.ref)
        repP.receiveMessage() shouldBe Right(())

        // Real CustodyPool autoArmPoolTimers expires AreaOutput AND InTransit transfer diverts cleanly to SharedStaging!
        eventually {
          poolSnap(handle.custodyPools(areaOutId)).occupiedItems shouldBe 0L
          poolSnap(handle.custodyPools(areaOutId)).reservedItems shouldBe 0L
          poolSnap(handle.custodyPools(sharedId)).occupiedItems shouldBe 15L
          hostSnap(realHostA).occupancyPhase shouldBe OccupancyPhase.Available
          coordSnap(handle.coordinator).activeTransferCount shouldBe 0
        }
      } finally handle.stop()
    }

    "isolate Uncertain quarantined material from concurrent SubmitEntryBatchCommand and multi-host dispatch without head-host starvation" in {
      val clockMs = new AtomicLong(baseEpochMs)
      val woId = WorkOrderId(uid("wo-unc-mh"))
      val origId = OriginalLotId(uid("orig-unc-mh"))
      val lotId = LotId(uid("lot-unc-mh"))
      val aId = AreaId(uid("area-umh-a"))
      val bId = AreaId(uid("area-umh-b"))
      val eqA1 = EquipmentId(uid("eq-umh-a1"))
      val eqA2 = EquipmentId(uid("eq-umh-a2"))
      val eqB1 = EquipmentId(uid("eq-umh-b1"))
      val eqB2 = EquipmentId(uid("eq-umh-b2"))

      val reg = buildTwoAreaRegistry(woId, origId, lotId, aId, bId)
      val (handle, _, sharedId) =
        buildRuntime(woId, origId, lotId, clockMs, aId, bId, Vector(eqA1, eqA2), Vector(eqB1, eqB2), reg)
      try {
        val (woRef, lotRef, tok) = bootstrapWoAndLot(handle, woId, origId, lotId, 30L, 3000L, clockMs)
        val subP = testKit.createTestProbe[Either[RejectCode, EntryBatchSubmissionAck]]()

        // 1. Submit Batch 1 -> settles Uncertain -> quarantined in SharedStaging with UncertainQuarantine
        val pbUnc = ProcessBatchId("pb-unc-1")
        val inUnc = WholeBatchInput("unc", BatchManifest(pbUnc, origId, lotId, 10L, 1000L, Vector.empty))
        handle.coordinator ! SubmitEntryBatchCommand(
          woId,
          origId,
          lotId,
          nodeA,
          pbUnc,
          ExecutionTokenId("et-root"),
          inUnc,
          128L,
          None,
          None,
          None,
          tok,
          subP.ref
        )
        val ack1 = subP.receiveMessage().fold(e => fail(e.toString), identity)
        val eab1 = ack1.equipmentAreaBatchId.getOrElse(fail("Expected EAB 1"))
        val repP = testKit.createTestProbe[Either[RejectCode, Unit]]()
        clockMs.addAndGet(500L)
        handle.hosts((aId, ack1.equipmentId)) ! ReportFromEquipment(eab1, 1L, TerminalReport("UNCERTAIN"), repP.ref)
        repP.receiveMessage() shouldBe Right(())

        eventually {
          lotSnap(lotRef).uncertainItems shouldBe 10L
          woSnap(woRef).uncertainHeldItems shouldBe 10L
          poolSnap(handle.custodyPools(sharedId)).occupiedItems shouldBe 10L
          hostSnap(handle.hosts((aId, ack1.equipmentId))).occupancyPhase shouldBe OccupancyPhase.Available
        }

        // 2. Submit Batch 2 & Batch 3 concurrently at nodeA -> MUST NOT hijack pbUnc AND Batch 3 MUST run on eqA2 while eqA1 is Running!
        val pb2 = ProcessBatchId("pb-mh-2")
        val in2 = WholeBatchInput("m2", BatchManifest(pb2, origId, lotId, 10L, 1000L, Vector.empty))
        handle.coordinator ! SubmitEntryBatchCommand(
          woId,
          origId,
          lotId,
          nodeA,
          pb2,
          ExecutionTokenId("et-root"),
          in2,
          128L,
          None,
          None,
          None,
          tok,
          subP.ref
        )
        val ack2 = subP.receiveMessage().fold(e => fail(e.toString), identity)
        ack2.equipmentId shouldBe eqA1

        val pb3 = ProcessBatchId("pb-mh-3")
        val in3 = WholeBatchInput("m3", BatchManifest(pb3, origId, lotId, 10L, 1000L, Vector.empty))
        handle.coordinator ! SubmitEntryBatchCommand(
          woId,
          origId,
          lotId,
          nodeA,
          pb3,
          ExecutionTokenId("et-root"),
          in3,
          128L,
          None,
          None,
          None,
          tok,
          subP.ref
        )
        val ack3 = subP.receiveMessage().fold(e => fail(e.toString), identity)
        ack3.equipmentId shouldBe eqA2
        ack3.equipmentAreaBatchId.isDefined shouldBe true

        // Quarantined pbUnc MUST remain untouched in SharedStaging and DrainStagedForAreaCommand MUST NOT pull it!
        poolSnap(handle.custodyPools(sharedId)).occupiedItems shouldBe 10L
        woSnap(woRef).uncertainHeldItems shouldBe 10L
        val drainP = testKit.createTestProbe[Either[RejectCode, StagedDrainResult]]()
        handle.coordinator ! DrainStagedForAreaCommand(aId, drainP.ref)
        drainP.receiveMessage() shouldBe Right(StagedDrainResult(aId, None, None))

        // Complete both eqA1 & eqA2 -> Area B pulls BOTH onto eqB1 and eqB2 concurrently!
        clockMs.addAndGet(500L)
        handle.hosts((aId, eqA1)) ! ReportFromEquipment(
          ack2.equipmentAreaBatchId.getOrElse(fail("eab2")),
          2L,
          TerminalReport("ok-2"),
          repP.ref
        )
        repP.receiveMessage() shouldBe Right(())
        handle.hosts((aId, eqA2)) ! ReportFromEquipment(
          ack3.equipmentAreaBatchId.getOrElse(fail("eab3")),
          1L,
          TerminalReport("ok-3"),
          repP.ref
        )
        repP.receiveMessage() shouldBe Right(())

        eventually {
          hostSnap(handle.hosts((bId, eqB1))).executionState shouldBe EquipmentState.Running
          hostSnap(handle.hosts((bId, eqB2))).executionState shouldBe EquipmentState.Running
        }
      } finally handle.stop()
    }

    "reject irreversible rework back-edges fail-closed at runtime and exclude FromCustodyPool source pool during diversion" in {
      // 1. Irreversible rework back-edge nodeB (reversible=false) -> nodeA fails closed with RouteReworkForbiddenOnIrreversibleNode
      val clockMs = new AtomicLong(baseEpochMs)
      val woId = WorkOrderId(uid("wo-irrev"))
      val origId = OriginalLotId(uid("orig-irrev"))
      val lotId = LotId(uid("lot-irrev"))
      val aId = AreaId(uid("area-ir-a"))
      val bId = AreaId(uid("area-ir-b"))
      val eqA = EquipmentId(uid("eq-ir-a"))
      val eqB = EquipmentId(uid("eq-ir-b"))
      val errCodeRef = new AtomicReference[Option[RejectCode]](None)
      val inA = new BatchCodec("ir.a")
      val inB = new BatchCodec("ir.b")
      val fb = new StringCodec("ir.fb")
      val cls = stdClassifier
      val hA = TypedNodeHandle[WholeBatchInput[String], String](nodeA, aId, cls.declaredCategories, inA, true)
      val hB = TypedNodeHandle[WholeBatchInput[String], String](nodeB, bId, cls.declaredCategories, inB, true)
      val backEdgeRoute = new RouteFactory[String] {
        override def decide(ctx: RouteContext[String]): Either[RejectCode, Vector[RouteDecision]] = {
          val out = ctx.outcomes.headOption.getOrElse(fail("Expected outcome"))
          if (ctx.currentNode == nodeA) {
            val d = RouteEdge(
              hB,
              (o: Outcome[String], pb: ProcessBatchId) =>
                WholeBatchInput("->B", BatchManifest(pb, origId, lotId, o.itemCount, o.amountMinor, Vector.empty))
            ).toSealedDispatch(ctx, out, ProcessBatchId("pb-ir-b"))
            Right(Vector(RouteDecision.DispatchNext(d)))
          } else {
            val d = RouteEdge(
              hA,
              (o: Outcome[String], pb: ProcessBatchId) =>
                WholeBatchInput("->A", BatchManifest(pb, origId, lotId, o.itemCount, o.amountMinor, Vector.empty))
            ).toSealedDispatch(ctx, out, ProcessBatchId("pb-ir-rework-a"))
            Right(Vector(RouteDecision.DispatchNext(d)))
          }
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
          reversible = false
        )
      )
      val reg = StepRouteRegistry
        .create(woId, nodeA, steps, backEdgeRoute, defaultNeedsPostConditioning = false)
        .fold(e => fail(e.toString), identity)
      val obs = CustodyDeliveryObservers(onCoordinationError = (_, code) => errCodeRef.set(Some(code)))
      val (handle, _, _) = buildRuntime(woId, origId, lotId, clockMs, aId, bId, Vector(eqA), Vector(eqB), reg, obs)
      try {
        val (_, _, tok) = bootstrapWoAndLot(handle, woId, origId, lotId, 10L, 1000L, clockMs)
        val pbA = ProcessBatchId("pb-ir-a")
        val subP = testKit.createTestProbe[Either[RejectCode, EntryBatchSubmissionAck]]()
        handle.coordinator ! SubmitEntryBatchCommand(
          woId,
          origId,
          lotId,
          nodeA,
          pbA,
          ExecutionTokenId("et-root"),
          WholeBatchInput("s", BatchManifest(pbA, origId, lotId, 10L, 1000L, Vector.empty)),
          128L,
          None,
          None,
          None,
          tok,
          subP.ref
        )
        val eabA = subP.receiveMessage().fold(e => fail(e.toString), _.equipmentAreaBatchId.getOrElse(fail("eabA")))
        val repP = testKit.createTestProbe[Either[RejectCode, Unit]]()
        clockMs.addAndGet(500L)
        handle.hosts((aId, eqA)) ! ReportFromEquipment(eabA, 1L, TerminalReport("ok-a"), repP.ref)
        repP.receiveMessage() shouldBe Right(())
        eventually { hostSnap(handle.hosts((bId, eqB))).executionState shouldBe EquipmentState.Running }

        val viewB = hostSnap(handle.hosts((bId, eqB)))
        clockMs.addAndGet(500L)
        handle.hosts((bId, eqB)) ! ReportFromEquipment(
          viewB.activeAreaBatchId.getOrElse(fail("eabB")),
          viewB.taskRunEpoch,
          TerminalReport("back-to-a"),
          repP.ref
        )
        repP.receiveMessage() shouldBe Right(())
        eventually {
          errCodeRef.get() shouldBe Some(
            CoreRejectCodes.harmless(CoreRejectCodes.RouteReworkForbiddenOnIrreversibleNode)
          )
        }
      } finally handle.stop()

      // 2. FromCustodyPool diversion excludes source pool (pool1) and diverts strictly to pool2!
      val woId2 = WorkOrderId(uid("wo-pool-div"))
      val origId2 = OriginalLotId(uid("orig-pool-div"))
      val lotId2 = LotId(uid("lot-pool-div"))
      val aId2 = AreaId(uid("area-pdiv-a"))
      val bId2 = AreaId(uid("area-pdiv-b"))
      val eqA2 = EquipmentId(uid("eq-pdiv-a"))
      val eqB2 = EquipmentId(uid("eq-pdiv-b"))
      val pool1 = CustodyPoolId(uid("p-shared-1"))
      val pool2 = CustodyPoolId(uid("p-shared-2"))
      val reg2 = buildTwoAreaRegistry(woId2, origId2, lotId2, aId2, bId2)
      val cfg2 = CustodyDeliveryBootstrapConfig(
        controlPlaneId = uid("cp-pdiv"),
        tokenSigner = signer,
        proofVerifier = verifier,
        controlPlaneSettings = cpSettings,
        registry = reg2,
        areas = Vector(
          AreaBootstrapSpec(aId2, nodeA, mgrSettings(), hostSettings, Vector(eqA2)),
          AreaBootstrapSpec(bId2, nodeB, mgrSettings(), hostSettings, Vector(eqB2))
        ),
        pools = Vector(
          CustodyPoolBootstrapSpec(
            pool1,
            CustodyZoneKind.SharedStaging,
            None,
            2L,
            100L,
            Map(CustodyPartitionId("p1") -> CustodyPartitionCap(2L, 100L)),
            Vector(CustodySlotId("s1-1"), CustodySlotId("s1-2")),
            poolSettings()
          ),
          CustodyPoolBootstrapSpec(
            pool2,
            CustodyZoneKind.SharedStaging,
            None,
            2L,
            100L,
            Map(CustodyPartitionId("p2") -> CustodyPartitionCap(2L, 100L)),
            Vector(CustodySlotId("s2-1"), CustodySlotId("s2-2")),
            poolSettings()
          )
        ),
        deliverySettings = deliverySettings(),
        bootstrapOperator = adminActor,
        terminalExitActor = Some(opsActor),
        autoArmPoolTimers = false,
        clock = () => Instant.ofEpochMilli(clockMs.get())
      )
      val handle2 = CustodyDeliveryBootstrap.start(system, cfg2).futureValue.fold(e => fail(e.toString), identity)
      try {
        val (_, _, tok2) = bootstrapWoAndLot(handle2, woId2, origId2, lotId2, 10L, 1000L, clockMs)
        val pbDiv = ProcessBatchId("pb-pdiv-1")
        val subP = testKit.createTestProbe[Either[RejectCode, EntryBatchSubmissionAck]]()
        handle2.coordinator ! SubmitEntryBatchCommand(
          woId2,
          origId2,
          lotId2,
          nodeA,
          pbDiv,
          ExecutionTokenId("et-root"),
          WholeBatchInput("d", BatchManifest(pbDiv, origId2, lotId2, 10L, 1000L, Vector.empty)),
          128L,
          None,
          None,
          None,
          tok2,
          subP.ref
        )
        subP.receiveMessage().fold(e => fail(e.toString), _.equipmentAreaBatchId.isDefined) shouldBe true

        // GracefulStop -> lands in pool1 (alphabetically first SharedStaging)
        val opsTokP = testKit.createTestProbe[Either[RejectCode, IssueToken]]()
        handle2.controlPlane ! IssueTokenCommand(
          AreaOpsTokenScope(aId2, "ops-gs-div", Set(LifecycleCommandKind.GracefulStop), 600.seconds),
          Instant.ofEpochMilli(clockMs.get()).plusSeconds(600L),
          opsActor,
          opsTokP.ref
        )
        val opsTok = opsTokP.receiveMessage().fold(e => fail(e.toString), _.token)
        handle2.equipmentControlGateway
          .executeEquipmentAction(aId2, eqA2, EquipmentControlAction.GracefulStop, opsTok, None, opsActor)
          .futureValue
          .fold(e => fail(e.toString), _.action) shouldBe EquipmentControlAction.GracefulStop.name
        eventually { poolSnap(handle2.custodyPools(pool1)).occupiedItems shouldBe 10L }

        // Wrap pool1 so when WithdrawEntryCommand succeeds, logical clock jumps past directTransportLeaseTtl ->
        // BeginDeposit hits ReservationExpired -> divertTransferToFallbackPool MUST exclude source pool1 and land in pool2!
        val realPool1 = handle2.custodyPools(pool1)
        val shiftOnWithdrawPool1 = testKit.spawn(
          Behaviors.receive[CustodyPoolCommand] { (ctx, msg) =>
            msg match {
              case wd: CustodyPoolCommand.WithdrawEntryCommand =>
                val interceptor = ctx.spawnAnonymous(Behaviors.receiveMessage[Either[RejectCode, CustodyPoolView]] {
                  case res @ Right(_) =>
                    clockMs.addAndGet(120000L)
                    wd.replyTo ! res
                    Behaviors.stopped
                  case res @ Left(_) =>
                    wd.replyTo ! res
                    Behaviors.stopped
                })
                realPool1 ! wd.copy(replyTo = interceptor)
                Behaviors.same
              case other =>
                realPool1 ! other
                Behaviors.same
            }
          },
          s"shift-pool1-${uid("d")}"
        )
        val rebindP = testKit.createTestProbe[Either[RejectCode, CoordinatorView]]()
        val p1Desc = CustodyPoolDescriptor(
          pool1,
          CustodyZoneKind.SharedStaging,
          None,
          Vector(CustodySlotId("s1-1"), CustodySlotId("s1-2")),
          Vector(CustodyPartitionId("p1")),
          shiftOnWithdrawPool1
        )
        val p2Desc = CustodyPoolDescriptor(
          pool2,
          CustodyZoneKind.SharedStaging,
          None,
          Vector(CustodySlotId("s2-1"), CustodySlotId("s2-2")),
          Vector(CustodyPartitionId("p2")),
          handle2.custodyPools(pool2)
        )
        handle2.coordinator ! BindTopologyCommand(
          CoordinatorTopology(
            reg2,
            handle2.controlPlane,
            Map.empty,
            Map.empty,
            handle2.areaManagers,
            Map(
              aId2 -> Vector(eqA2 -> handle2.hosts((aId2, eqA2))),
              bId2 -> Vector(eqB2 -> handle2.hosts((bId2, eqB2)))
            ),
            handle2.hosts,
            Map(pool1 -> p1Desc, pool2 -> p2Desc),
            Some(opsActor)
          ),
          rebindP.ref
        )
        rebindP.receiveMessage().fold(e => fail(e.toString), _.topologyBound) shouldBe true

        val drainP = testKit.createTestProbe[Either[RejectCode, StagedDrainResult]]()
        handle2.coordinator ! DrainStagedForAreaCommand(aId2, drainP.ref)
        val xferId = drainP.receiveMessage().fold(e => fail(e.toString), _.transferId.getOrElse(fail("xferId")))
        eventually {
          coordSnap(handle2.coordinator).activeTransferIds.contains(xferId) shouldBe false
          poolSnap(handle2.custodyPools(pool1)).occupiedItems shouldBe 0L
          poolSnap(handle2.custodyPools(pool1)).reservedSlots shouldBe 0L
          poolSnap(handle2.custodyPools(pool2)).occupiedItems shouldBe 10L
        }
      } finally handle2.stop()
    }
  }
}

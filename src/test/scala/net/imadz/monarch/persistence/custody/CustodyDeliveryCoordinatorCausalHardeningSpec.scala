package net.imadz.monarch.persistence.custody

import akka.actor.typed.ActorRef
import akka.actor.typed.scaladsl.Behaviors
import akka.persistence.testkit.scaladsl.PersistenceTestKit
import net.imadz.monarch.domain._
import net.imadz.monarch.persistence.controlplane.ControlPlaneCommand._
import net.imadz.monarch.persistence.controlplane._
import net.imadz.monarch.persistence.custody.CustodyDeliveryCommand._
import net.imadz.monarch.persistence.equipment.EquipmentHostCommand._
import net.imadz.monarch.persistence.equipment.EquipmentManagerCommand._
import net.imadz.monarch.persistence.equipment._
import net.imadz.monarch.persistence.lot.LotCommand._
import net.imadz.monarch.persistence.lot._
import net.imadz.monarch.persistence.readside.{
  JournalEnvelopeAdapter,
  ProjectionEnvelope,
  ProjectionOutcome,
  ReadSideApiConstants,
  ReadSideFold,
  ReadSideProjectionState,
  SpatialConservationValidator
}
import net.imadz.monarch.persistence.workorder.WorkOrderCommand._
import net.imadz.monarch.persistence.workorder._

import java.time.Instant
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.atomic.{AtomicBoolean, AtomicInteger, AtomicLong}
import scala.concurrent.duration._
import scala.jdk.CollectionConverters._

/** Causal end-to-end hardening suite covering Review #1 findings (`StartFailed` `(Idle, Occupied)` + verification
  * closure, `Prepare` reconcile fail-closed on snapshot timeout, real `ReadSideFold` `I-11` projection across
  * coordinator transfers, idempotent outbox redelivery CONWIP/history invariance & deferred `ReBatch` hop advancement,
  * ReBatch-vs-drain & overlapping ReBatch isolation, and multi-host/ReBatch `SlotNotVacant` pool contention).
  */
final class CustodyDeliveryCoordinatorCausalHardeningSpec extends CustodyDeliveryHardeningBase {

  private def foldMustSucceed(state: ReadSideProjectionState, env: ProjectionEnvelope): ReadSideProjectionState =
    ReadSideFold.ingestEnvelope(state, env) match {
      case ProjectionOutcome.SucceededEmpty(next) => next
      case ProjectionOutcome.Transitioned(_, _, next) => next
      case ProjectionOutcome.Rejected(code) =>
        fail(s"Expected ReadSideFold success for ${env.eventType} (seq=${env.globalSeq}), got Rejected($code)")
    }

  private def verifyI11Pass(state: ReadSideProjectionState, ts: Long, expectedItems: Long): Unit = {
    SpatialConservationValidator.validateDerivedState(state, ts) shouldBe ProjectionOutcome.SucceededEmpty(state)
    val summary = SpatialConservationValidator.computeSummary(state)
    summary.i11Status shouldBe ReadSideApiConstants.InvariantStatusPass
    summary.totalSpatialItemsOpt shouldBe Some(expectedItems)
  }

  private def persistedOf[E](pid: String)(pf: PartialFunction[Any, E]): Vector[E] =
    PersistenceTestKit(system).persistedInStorage(pid).toVector.collect(pf)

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

  private def spawnSiblingLot(
      handle: CustodyDeliveryRuntimeHandle[WholeBatchInput[String], String, String],
      woRef: ActorRef[WorkOrderCommand],
      woId: WorkOrderId,
      origId: OriginalLotId,
      lotId: LotId,
      execTok: ExecutionTokenId,
      items: Long,
      amount: Long,
      cursorSeq: Long,
      clockMs: AtomicLong
  ): (ActorRef[LotCommand], FencingToken) = {
    val tokP = testKit.createTestProbe[Either[RejectCode, IssueToken]]()
    handle.controlPlane ! IssueTokenCommand(
      LotTokenScope(woId, lotId, None),
      Instant.ofEpochMilli(clockMs.get()).plusSeconds(3600L),
      opsActor,
      tokP.ref
    )
    val tok = tokP.receiveMessage().fold(e => fail(e.toString), _.token)
    val lotRef =
      handle.spawnLot(origId, lotId, woId, lotSettings, tok).futureValue.fold(e => fail(e.toString), identity)
    val initP = testKit.createTestProbe[Either[RejectCode, LotMutationReply]]()
    lotRef ! InitializeLotCommand(lotId, woId, items, amount, nodeA, execTok, tok, replyTo = initP.ref)
    initP.receiveMessage().fold(e => fail(e.toString), _.view.lotPhase) shouldBe LotPhase.Active.name
    val advP = testKit.createTestProbe[Either[RejectCode, WorkOrderMutationReply]]()
    woRef ! AdvanceFeederCursorCommand(
      FeederAdvanceOutcome.Dispatched(
        ProcessBatchId(uid("pb-f")),
        FeederItemEntry(s"e-$cursorSeq", items, amount, 256L, FeederCursor(s"c-$cursorSeq", cursorSeq)),
        items,
        Some(256L)
      ),
      advP.ref
    )
    advP.receiveMessage().fold(e => fail(e.toString), _.view.phase) shouldBe "Active"
    (lotRef, tok)
  }

  private def bootstrapWoWithTwoLots(
      handle: CustodyDeliveryRuntimeHandle[WholeBatchInput[String], String, String],
      woId: WorkOrderId,
      orig1: OriginalLotId,
      lot1: LotId,
      orig2: OriginalLotId,
      lot2: LotId,
      itemsEach: Long,
      amountEach: Long,
      clockMs: AtomicLong
  ): (ActorRef[WorkOrderCommand], ActorRef[LotCommand], FencingToken, ActorRef[LotCommand], FencingToken) = {
    val woRef = handle.spawnWorkOrder(woId, woSettings).futureValue.fold(e => fail(e.toString), identity)
    val woActP = testKit.createTestProbe[Either[RejectCode, WorkOrderActivationReply]]()
    woRef ! ActivateWorkOrderCommand(
      ActivationRequest(ActivationKey(uid("ak")), woId, "fp-h", None),
      totalRegisteredItems = Some(itemsEach * 2L),
      totalRegisteredAmountMinor = Some(amountEach * 2L),
      replyTo = woActP.ref
    )
    woActP.receiveMessage().fold(e => fail(e.toString), _.view.phase) shouldBe "Active"
    val (lot1Ref, tok1) =
      spawnSiblingLot(
        handle,
        woRef,
        woId,
        orig1,
        lot1,
        ExecutionTokenId("et-root-1"),
        itemsEach,
        amountEach,
        1L,
        clockMs
      )
    val (lot2Ref, tok2) =
      spawnSiblingLot(
        handle,
        woRef,
        woId,
        orig2,
        lot2,
        ExecutionTokenId("et-root-2"),
        itemsEach,
        amountEach,
        2L,
        clockMs
      )
    (woRef, lot1Ref, tok1, lot2Ref, tok2)
  }

  private def reportTerminal(
      hostRef: ActorRef[EquipmentHostCommand[WholeBatchInput[String], String]],
      raw: String
  ): Unit = {
    val snap = hostSnap(hostRef)
    val repP = testKit.createTestProbe[Either[RejectCode, Unit]]()
    hostRef ! ReportFromEquipment(
      snap.activeAreaBatchId.getOrElse(fail("Expected active EAB")),
      snap.taskRunEpoch,
      TerminalReport(raw),
      repP.ref
    )
    repP.receiveMessage() shouldBe Right(())
  }

  private def singleSlotPools(areaOutId: CustodyPoolId, aId: AreaId, sharedId: CustodyPoolId) = Vector(
    CustodyPoolBootstrapSpec(
      areaOutId,
      CustodyZoneKind.AreaOutput,
      Some(aId),
      1L,
      100L,
      Map(CustodyPartitionId("pa") -> CustodyPartitionCap(1L, 100L)),
      Vector(CustodySlotId("ao-1")),
      poolSettings()
    ),
    CustodyPoolBootstrapSpec(
      sharedId,
      CustodyZoneKind.SharedStaging,
      None,
      1L,
      100L,
      Map(CustodyPartitionId("ps") -> CustodyPartitionCap(1L, 100L)),
      Vector(CustodySlotId("sh-1")),
      poolSettings()
    )
  )

  "CustodyDeliveryCoordinator causal hardening (Findings #1-#5)" should {

    "keep capacity held and settle Uncertain on StartFailed (Left and Exception), then close cleanly on ResolveVerification" in {
      val clockMs = new AtomicLong(baseEpochMs + 1000L)
      val woId = WorkOrderId(uid("wo-startf"))
      val orig1 = OriginalLotId(uid("orig-sf1"))
      val lot1 = LotId(uid("lot-sf1"))
      val orig2 = OriginalLotId(uid("orig-sf2"))
      val lot2 = LotId(uid("lot-sf2"))
      val aId = AreaId(uid("area-sf-a"))
      val bId = AreaId(uid("area-sf-b"))
      val eqA1 = EquipmentId("eq-sf-a1")
      val eqB1 = EquipmentId("eq-sf-b1")
      val startMode = new AtomicInteger(0)
      val failingStart = new ConfigurableStepBehavior(startFn =
        _ =>
          if (startMode.get() == 0) Left(RejectCode(RejectDisposition.DangerousKeepAlive, "START_FAULT_DANGEROUS"))
          else throw new IllegalStateException("start-hook-boom")
      )
      val coordErrors = new CopyOnWriteArrayList[(String, RejectCode)]()
      val transferFaults = new CopyOnWriteArrayList[DeliveryTransferFaultEvent]()
      val observers = CustodyDeliveryObservers(
        onCoordinationError = (c, err) => { val _ = coordErrors.add((c, err)) },
        onTransferVerificationRequired = ev => { val _ = transferFaults.add(ev) }
      )
      val reg = buildTwoAreaRegistry(woId, orig1, lot1, aId, bId, behaviorA = failingStart)
      val (handle, _, sharedId) = buildRuntime(
        woId,
        orig1,
        lot1,
        clockMs,
        aId,
        bId,
        Vector(eqA1),
        Vector(eqB1),
        reg,
        observers = observers,
        feedbackAckRetryInterval = 100.millis
      )
      try {
        val (woRef, lot1Ref, tok1, lot2Ref, tok2) =
          bootstrapWoWithTwoLots(handle, woId, orig1, lot1, orig2, lot2, 10L, 1000L, clockMs)

        // 1. Submit pb1 -> Prepare succeeds -> Start returns Left(DangerousKeepAlive)
        val pb1 = ProcessBatchId("pb-startf-1")
        submitBatch(handle, woId, orig1, lot1, pb1, ExecutionTokenId("et-root-1"), 10L, 1000L, tok1) shouldBe
          Left(RejectCode(RejectDisposition.DangerousKeepAlive, "START_FAULT_DANGEROUS"))

        eventually {
          val h = hostSnap(handle.hosts((aId, eqA1)))
          h.executionState shouldBe EquipmentState.Idle
          h.occupancyPhase shouldBe OccupancyPhase.Occupied
          h.verificationRequired shouldBe true
          h.pendingOutboxIds shouldBe Vector.empty
          mgrSnap(handle.areaManagers(aId)).inFlightCount shouldBe 1
          mgrSnap(handle.areaManagers(aId)).usedItems shouldBe 10L
          lotSnap(lot1Ref).uncertainItems shouldBe 10L
          lotSnap(lot1Ref).inFlightItems shouldBe 0L
          woSnap(woRef).inFlightItems shouldBe 10L
          woSnap(woRef).uncertainHeldItems shouldBe 10L
          coordSnap(handle.coordinator).activeBatchCount shouldBe 1
        }
        transferFaults.asScala.toVector shouldBe Vector.empty
        coordErrors.asScala.toVector.filter(
          _._2.businessCode == CustodyDeliveryRejectCodes.UnknownBatchContext
        ) shouldBe
          Vector.empty

        // 2. Resolve ConfirmedStoppedAwaitingUnload -> unloads to SharedStaging without double-counting Lot/WO
        val resP = testKit.createTestProbe[HostCommandReply]()
        handle.hosts((aId, eqA1)) ! ResolveVerificationCommand(
          VerificationResolution.ConfirmedStoppedAwaitingUnload,
          tok1,
          opsActor.operatorId,
          "confirmed-stopped",
          resP.ref
        )
        resP.receiveMessage() shouldBe HostCommandReply.TransitionCompleted(EquipmentState.Idle)
        eventually {
          hostSnap(handle.hosts((aId, eqA1))).occupancyPhase shouldBe OccupancyPhase.Available
          hostSnap(handle.hosts((aId, eqA1))).pendingOutboxIds shouldBe Vector.empty
          mgrSnap(handle.areaManagers(aId)).usedItems shouldBe 0L
          poolSnap(handle.custodyPools(sharedId)).occupiedItems shouldBe 10L
          lotSnap(lot1Ref).uncertainItems shouldBe 10L
          woSnap(woRef).uncertainHeldItems shouldBe 10L
          woSnap(woRef).inFlightItems shouldBe 10L
        }

        // 3. Start throws exception -> capacity held -> Resolve ConfirmedNotStarted -> Available & released cleanly
        startMode.set(1)
        val pb2 = ProcessBatchId("pb-startf-2")
        submitBatch(handle, woId, orig2, lot2, pb2, ExecutionTokenId("et-root-2"), 10L, 1000L, tok2) shouldBe
          Left(
            RejectCode(
              RejectDisposition.DangerousKeepAlive,
              s"${EquipmentHostRejectCodes.StartHookException}:IllegalStateException"
            )
          )
        eventually {
          hostSnap(handle.hosts((aId, eqA1))).occupancyPhase shouldBe OccupancyPhase.Occupied
          hostSnap(handle.hosts((aId, eqA1))).verificationRequired shouldBe true
          mgrSnap(handle.areaManagers(aId)).usedItems shouldBe 10L
          lotSnap(lot2Ref).uncertainItems shouldBe 10L
          woSnap(woRef).uncertainHeldItems shouldBe 20L
          woSnap(woRef).inFlightItems shouldBe 0L
        }
        val resNotStarted = testKit.createTestProbe[HostCommandReply]()
        handle.hosts((aId, eqA1)) ! ResolveVerificationCommand(
          VerificationResolution.ConfirmedNotStarted,
          tok2,
          opsActor.operatorId,
          "confirmed-not-started",
          resNotStarted.ref
        )
        resNotStarted.receiveMessage() shouldBe HostCommandReply.TransitionCompleted(EquipmentState.Idle)
        eventually {
          hostSnap(handle.hosts((aId, eqA1))).occupancyPhase shouldBe OccupancyPhase.Available
          mgrSnap(handle.areaManagers(aId)).usedItems shouldBe 0L
          coordSnap(handle.coordinator).activeBatchCount shouldBe 1
        }
        transferFaults.asScala.toVector shouldBe Vector.empty
      } finally handle.stop()
    }

    "fail closed without releasing EquipmentManager capacity when GetHostSnapshot times out after Prepare reject" in {
      val clockMs = new AtomicLong(baseEpochMs + 2000L)
      val woId = WorkOrderId(uid("wo-prepto"))
      val origId = OriginalLotId(uid("orig-prepto"))
      val lotId = LotId(uid("lot-prepto"))
      val aId = AreaId(uid("area-pto-a"))
      val bId = AreaId(uid("area-pto-b"))
      val eqA1 = EquipmentId("eq-pto-a1")
      val reg = buildTwoAreaRegistry(woId, origId, lotId, aId, bId)
      val coordErrors = new CopyOnWriteArrayList[(String, RejectCode)]()
      val releaseCount = new AtomicInteger(0)
      val tSettings =
        DeliveryTransferSettings.create(30.seconds, 30.seconds, 2L, 50, 2).fold(e => fail(e.toString), identity)
      val dSettings = CustodyDeliverySettings
        .create(120.millis, 10.seconds, 10.seconds, GroupKey("g-pto"), 1L, tSettings)
        .fold(e => fail(e.toString), identity)
      val coordRef = testKit.spawn(
        CustodyDeliveryCoordinator[WholeBatchInput[String], String, String](
          dSettings,
          CustodyDeliveryObservers(onCoordinationError = (c, e) => { val _ = coordErrors.add((c, e)) }),
          () => Instant.ofEpochMilli(clockMs.get())
        )
      )
      val dropSnapshot = new AtomicBoolean(false)
      val stubHost = testKit.spawn(Behaviors.receiveMessage[EquipmentHostCommand[WholeBatchInput[String], String]] {
        case GetHostSnapshot(replyTo) =>
          if (!dropSnapshot.get()) {
            replyTo ! EquipmentHostView(
              eqA1,
              aId,
              EquipmentState.Idle,
              OccupancyPhase.Available,
              None,
              1L,
              epochValid = true,
              1L,
              AuthoritativeGenerations(1L, Map.empty, Map.empty, Map.empty),
              None,
              None,
              None,
              heartbeatLost = false,
              None,
              verificationRequired = false,
              None,
              Vector.empty,
              keepAliveAlert = false
            )
          }
          Behaviors.same
        case cmd: PrepareCommand[WholeBatchInput[String], String] =>
          dropSnapshot.set(true)
          cmd.replyTo ! HostCommandReply.Rejected(
            RejectCode(RejectDisposition.DangerousKeepAlive, "PREP_DANGEROUS_HOLD"),
            EquipmentState.Idle
          )
          Behaviors.same
        case _ => Behaviors.same
      })
      val stubMgr = testKit.spawn(Behaviors.receiveMessage[EquipmentManagerCommand[WholeBatchInput[String], String]] {
        case cmd: PullBatchCommand[WholeBatchInput[String], String] =>
          val eab = EquipmentAreaBatchId("eab-pto-1")
          val desc = PulledBatchDescriptor(eab, ProcessBatchId("pb-pto-1"), woId, lotId, origId, 10L, 1000L)
          cmd.replyTo ! Right(AreaPullResult(eab, grouped = false, Vector(desc)))
          Behaviors.same
        case _: ReleaseCapacityCommand[WholeBatchInput[String], String] =>
          val _ = releaseCount.incrementAndGet()
          Behaviors.same
        case _ => Behaviors.same
      })
      val tok = FencingToken(
        LotTokenScope(woId, lotId, Some(aId)),
        TokenGenerations(1L, 1L, 1L, 1L),
        Instant.ofEpochMilli(clockMs.get() + 60000L),
        IssuerProof("cp-pto", "k1", "ECDSA-P256", "sig")
      )
      val stubLot = testKit.createTestProbe[LotCommand]().ref
      val topo = CoordinatorTopology(
        reg,
        testKit.createTestProbe[ControlPlaneCommand]().ref,
        Map(woId -> testKit.createTestProbe[WorkOrderCommand]().ref),
        Map(lotId -> stubLot),
        Map(aId -> stubMgr),
        Map(aId -> Vector(eqA1 -> stubHost)),
        Map((aId, eqA1) -> stubHost),
        Map.empty,
        Some(opsActor)
      )
      val bindP = testKit.createTestProbe[Either[RejectCode, CoordinatorView]]()
      coordRef ! BindTopologyCommand(topo, bindP.ref)
      bindP.receiveMessage().fold(e => fail(e.toString), _.topologyBound) shouldBe true
      val regLotP = testKit.createTestProbe[Either[RejectCode, CoordinatorView]]()
      coordRef ! RegisterLotCommand(lotId, stubLot, tok, regLotP.ref)
      regLotP.receiveMessage().fold(e => fail(e.toString), _.topologyBound) shouldBe true
      val pb = ProcessBatchId("pb-pto-1")
      val finP = testKit.createTestProbe[Unit]()
      coordRef ! FinalizeSubmittedBatch(
        ActiveBatchContext(
          woId,
          origId,
          lotId,
          pb,
          nodeA,
          aId,
          ExecutionTokenId("et-pto"),
          WholeBatchInput("pto", BatchManifest(pb, origId, lotId, 10L, 1000L, Vector.empty)),
          256L,
          GroupKey("g-pto"),
          1L,
          None
        ),
        tok,
        finP.ref
      )
      finP.receiveMessage() shouldBe (())
      val pullP = testKit.createTestProbe[Either[RejectCode, Option[EquipmentAreaBatchId]]]()
      coordRef ! TriggerAreaPullCommand(aId, eqA1, pullP.ref)
      pullP.receiveMessage(3.seconds) shouldBe Left(
        RejectCode(RejectDisposition.DangerousKeepAlive, "PREP_DANGEROUS_HOLD")
      )
      eventually {
        coordErrors.asScala.toVector.exists(
          _._1 == s"prepare-sync-reconcile:${aId.value}:${eqA1.value}:eab-pto-1"
        ) shouldBe true
      }
      releaseCount.get() shouldBe 0
    }

    "preserve real-time ReadSideFold I-11 spatial conservation across Host->Pool and Pool->Area coordinator transfers" in {
      val clockMs = new AtomicLong(baseEpochMs + 3000L)
      val woId = WorkOrderId(uid("wo-i11"))
      val origId = OriginalLotId(uid("orig-i11"))
      val lotId = LotId(uid("lot-i11"))
      val aId = AreaId(uid("area-i11-a"))
      val bId = AreaId(uid("area-i11-b"))
      val eqA1 = EquipmentId("eq-i11-a1")
      val eqB1 = EquipmentId("eq-i11-b1")
      val reg = buildTwoAreaRegistry(woId, origId, lotId, aId, bId)
      val (handle, areaOutId, _) =
        buildRuntime(woId, origId, lotId, clockMs, aId, bId, Vector(eqA1), Vector(eqB1), reg)
      try {
        val (_, _, tok) = bootstrapWoAndLot(handle, woId, origId, lotId, 10L, 1000L, clockMs)
        val drainModeP = testKit.createTestProbe[Either[RejectCode, EquipmentManagerView]]()
        handle.areaManagers(bId) ! DrainAreaCommand(opsActor.operatorId, opsActor.role, "i11-buf", drainModeP.ref)
        drainModeP.receiveMessage().fold(e => fail(e.toString), _.maintenanceMode) shouldBe AreaMaintenanceMode.Draining

        val pb1 = ProcessBatchId("pb-i11-1")
        submitBatch(handle, woId, origId, lotId, pb1, ExecutionTokenId("et-root"), 10L, 1000L, tok)
          .fold(e => fail(e.toString), _.equipmentAreaBatchId) should not be None
        reportTerminal(handle.hosts((aId, eqA1)), "ok-a")
        eventually {
          coordSnap(handle.coordinator).stagedEntryCount shouldBe 1
          poolSnap(handle.custodyPools(areaOutId)).occupiedItems shouldBe 10L
        }
        val pbNext = coordSnap(handle.coordinator).stagedBatchIds.headOption.getOrElse(fail("Expected staged pbNext"))

        val resB = testKit.createTestProbe[Either[RejectCode, EquipmentManagerView]]()
        handle.areaManagers(bId) ! ResumeAreaCommand(opsActor.operatorId, opsActor.role, "i11-res", resB.ref)
        resB.receiveMessage().fold(e => fail(e.toString), _.maintenanceMode) shouldBe AreaMaintenanceMode.Normal
        val drainP = testKit.createTestProbe[Either[RejectCode, StagedDrainResult]]()
        handle.coordinator ! DrainStagedForAreaCommand(bId, drainP.ref)
        val paXferId =
          drainP.receiveMessage().fold(e => fail(e.toString), _.transferId).getOrElse(fail("Expected transferId"))
        eventually {
          hostSnap(handle.hosts((bId, eqB1))).executionState shouldBe EquipmentState.Running
          poolSnap(handle.custodyPools(areaOutId)).occupiedItems shouldBe 0L
        }

        // Extract REAL persisted journal events emitted by the coordinator & aggregates!
        val woEvents = persistedOf(WorkOrderEntity.persistenceIdFor(woId)) { case e: WorkOrderEvent => e }
        val lotEvents = persistedOf(LotEntity.persistenceIdFor(origId)) { case e: LotEvent => e }
        val mgrAEvents = persistedOf(EquipmentManager.persistenceIdFor(aId)) { case e: EquipmentManagerEvent => e }
        val mgrBEvents = persistedOf(EquipmentManager.persistenceIdFor(bId)) { case e: EquipmentManagerEvent => e }
        val hostAEvents = persistedOf(EquipmentHost.persistenceIdFor(aId, eqA1)) { case e: EquipmentHostEvent => e }
        val poolEvents = persistedOf(CustodyPool.persistenceIdFor(areaOutId)) { case e: CustodyPoolEvent => e }
        val resSeq = poolEvents
          .collectFirst { case e: CustodyPoolEvent.CustodySlotReserved => e.reservation.reservationId.value }
          .getOrElse(fail("Expected CustodySlotReserved"))
          .split("-")
          .last
          .toLong
        val hpXferId = TransferId(s"xfer-${pbNext.value}-${resSeq + 1L}")
        val hpXferEvents = persistedOf(DeliveryTransfer.persistenceIdFor(hpXferId)) { case e: DeliveryTransferEvent =>
          e
        }
        val paXferEvents = persistedOf(DeliveryTransfer.persistenceIdFor(paXferId)) { case e: DeliveryTransferEvent =>
          e
        }
        hpXferEvents.nonEmpty shouldBe true
        paXferEvents.nonEmpty shouldBe true

        val seq = new AtomicLong(0L)
        def foldSeq[E](st: ReadSideProjectionState, evs: Vector[E], startNr: Long)(
            mk: (Long, Long, E) => ProjectionEnvelope
        ): ReadSideProjectionState =
          evs.zipWithIndex.foldLeft(st) { case (acc, (e, i)) =>
            foldMustSucceed(acc, mk(seq.incrementAndGet(), startNr + i.toLong, e))
          }
        val cap = mgrSettings().capacity
        val rs0 = ReadSideFold.seedAreaCapacity(
          ReadSideFold.seedAreaCapacity(ReadSideProjectionState(), aId, cap, baseEpochMs),
          bId,
          cap,
          baseEpochMs
        )
        val rsWo = foldSeq(rs0, woEvents, 1L)((g, s, e) =>
          JournalEnvelopeAdapter.fromWorkOrderEvent(g, WorkOrderEntity.persistenceIdFor(woId), s, woId, e)
        )
        val rsLot = foldSeq(rsWo, lotEvents, 1L)((g, s, e) =>
          JournalEnvelopeAdapter.fromLotEvent(g, LotEntity.persistenceIdFor(origId), s, woId, origId, e)
        )
        val rsMgrA = foldSeq(rsLot, mgrAEvents, 1L)((g, s, e) =>
          JournalEnvelopeAdapter.fromEquipmentManagerEvent(
            g,
            EquipmentManager.persistenceIdFor(aId),
            s,
            aId,
            woId.value,
            e
          )
        )
        val rsHostA = foldSeq(rsMgrA, hostAEvents, 1L)((g, s, e) =>
          JournalEnvelopeAdapter.fromEquipmentHostEvent(
            g,
            EquipmentHost.persistenceIdFor(aId, eqA1),
            s,
            aId,
            eqA1,
            woId.value,
            e
          )
        )

        // Interleave #1: Host->Pool TransferDepositStarted THEN CustodyEntryDeposited BEFORE TransferDepositConfirmed!
        val poolInitAndRes = poolEvents.takeWhile {
          case _: CustodyPoolEvent.CustodyEntryDeposited => false
          case _ => true
        }
        val poolDepositEv = poolEvents
          .collectFirst { case e: CustodyPoolEvent.CustodyEntryDeposited => e }
          .getOrElse(fail("Expected CustodyEntryDeposited"))
        val poolAfterDeposit = poolEvents.drop(poolInitAndRes.size + 1)
        val hpBeforeConfirm = hpXferEvents.takeWhile {
          case _: DeliveryTransferEvent.TransferDepositConfirmed => false
          case _ => true
        }
        val rsPoolRes = foldSeq(rsHostA, poolInitAndRes, 1L)((g, s, e) =>
          JournalEnvelopeAdapter.fromCustodyPoolEvent(
            g,
            CustodyPool.persistenceIdFor(areaOutId),
            s,
            areaOutId,
            woId.value,
            e
          )
        )
        val rsHpDepositing = foldSeq(rsPoolRes, hpBeforeConfirm, 1L)((g, s, e) =>
          JournalEnvelopeAdapter.fromDeliveryTransferEvent(
            g,
            DeliveryTransfer.persistenceIdFor(hpXferId),
            s,
            hpXferId,
            woId.value,
            e
          )
        )
        val rsPoolDeposited = foldMustSucceed(
          rsHpDepositing,
          JournalEnvelopeAdapter.fromCustodyPoolEvent(
            seq.incrementAndGet(),
            CustodyPool.persistenceIdFor(areaOutId),
            poolInitAndRes.size.toLong + 1L,
            areaOutId,
            woId.value,
            poolDepositEv
          )
        )
        verifyI11Pass(rsPoolDeposited, clockMs.get(), expectedItems = 10L)

        val rsHpDone =
          foldSeq(rsPoolDeposited, hpXferEvents.drop(hpBeforeConfirm.size), hpBeforeConfirm.size.toLong + 1L)(
            (g, s, e) =>
              JournalEnvelopeAdapter.fromDeliveryTransferEvent(
                g,
                DeliveryTransfer.persistenceIdFor(hpXferId),
                s,
                hpXferId,
                woId.value,
                e
              )
          )
        verifyI11Pass(rsHpDone, clockMs.get(), expectedItems = 10L)

        // Interleave #2: Pool->Area TransferDepositStarted THEN AreaBatchRegistered BEFORE TransferDepositConfirmed!
        val rsPoolWithdrawn = foldSeq(rsHpDone, poolAfterDeposit, poolInitAndRes.size.toLong + 2L)((g, s, e) =>
          JournalEnvelopeAdapter.fromCustodyPoolEvent(
            g,
            CustodyPool.persistenceIdFor(areaOutId),
            s,
            areaOutId,
            woId.value,
            e
          )
        )
        val paBeforeConfirm = paXferEvents.takeWhile {
          case _: DeliveryTransferEvent.TransferDepositConfirmed => false
          case _ => true
        }
        val rsPaDepositing = foldSeq(rsPoolWithdrawn, paBeforeConfirm, 1L)((g, s, e) =>
          JournalEnvelopeAdapter.fromDeliveryTransferEvent(
            g,
            DeliveryTransfer.persistenceIdFor(paXferId),
            s,
            paXferId,
            woId.value,
            e
          )
        )
        val mgrBUpToReg = mgrBEvents.takeWhile {
          case _: EquipmentManagerEvent.AreaBatchPulled => false
          case _ => true
        }
        val rsAreaRegistered = foldSeq(rsPaDepositing, mgrBUpToReg, 1L)((g, s, e) =>
          JournalEnvelopeAdapter.fromEquipmentManagerEvent(
            g,
            EquipmentManager.persistenceIdFor(bId),
            s,
            bId,
            woId.value,
            e
          )
        )
        verifyI11Pass(rsAreaRegistered, clockMs.get(), expectedItems = 10L)
      } finally handle.stop()
    }

    "preserve WorkOrder CONWIP invariance across outbox redeliveries with sibling active Lot" in {
      val clockMs = new AtomicLong(baseEpochMs + 4000L)
      val woId = WorkOrderId(uid("wo-idem"))
      val orig1 = OriginalLotId(uid("orig-idem1"))
      val lot1 = LotId(uid("lot-idem1"))
      val orig2 = OriginalLotId(uid("orig-idem2"))
      val lot2 = LotId(uid("lot-idem2"))
      val aId = AreaId(uid("area-idem-a"))
      val bId = AreaId(uid("area-idem-b"))
      val eqA1 = EquipmentId("eq-idem-a1")
      val eqB1 = EquipmentId("eq-idem-b1")
      val reg = buildTwoAreaRegistry(woId, orig1, lot1, aId, bId)
      val areaOutId = CustodyPoolId(uid("p-idem-out"))
      val sharedId = CustodyPoolId(uid("p-idem-sh"))
      val coordErrors = new CopyOnWriteArrayList[(String, RejectCode)]()

      val cfgNoExit = CustodyDeliveryBootstrapConfig(
        uid("cp-idem"),
        signer,
        verifier,
        cpSettings,
        reg,
        Vector(
          AreaBootstrapSpec(aId, nodeA, mgrSettings(), hostSettingsWithRetry(80.millis), Vector(eqA1)),
          AreaBootstrapSpec(bId, nodeB, mgrSettings(), hostSettingsWithRetry(80.millis), Vector(eqB1))
        ),
        singleSlotPools(areaOutId, aId, sharedId),
        deliverySettings(),
        adminActor,
        terminalExitActor = None,
        observers = CustodyDeliveryObservers(onCoordinationError = (c, e) => { val _ = coordErrors.add((c, e)) }),
        autoArmPoolTimers = false,
        clock = () => Instant.ofEpochMilli(clockMs.get())
      )
      val handle = CustodyDeliveryBootstrap.start(system, cfgNoExit).futureValue.fold(e => fail(e.toString), identity)
      try {
        val (woRef, lot1Ref, tok1, lot2Ref, _) =
          bootstrapWoWithTwoLots(handle, woId, orig1, lot1, orig2, lot2, 10L, 1000L, clockMs)
        woSnap(woRef).inFlightItems shouldBe 20L

        submitBatch(
          handle,
          woId,
          orig1,
          lot1,
          ProcessBatchId("pb-idem-1"),
          ExecutionTokenId("et-root-1"),
          10L,
          1000L,
          tok1
        )
          .fold(e => fail(e.toString), _.equipmentAreaBatchId) should not be None
        reportTerminal(handle.hosts((aId, eqA1)), "ok-a")
        eventually {
          hostSnap(handle.hosts((bId, eqB1))).executionState shouldBe EquipmentState.Running
        }
        reportTerminal(handle.hosts((bId, eqB1)), "ok-b")

        // >= 3 outbox redeliveries hit TerminalExitAuditMissing: host stays StoppedAwaitingUnload, CONWIP stays 10/10!
        eventually {
          coordErrors.asScala.count(
            _._2.businessCode == CustodyDeliveryRuntimeRejectCodes.TerminalExitAuditMissing
          ) >= 3 shouldBe true
        }
        lotSnap(lot1Ref).lotPhase shouldBe LotPhase.Terminal.name
        hostSnap(handle.hosts((bId, eqB1))).occupancyPhase shouldBe OccupancyPhase.StoppedAwaitingUnload
        hostSnap(handle.hosts((bId, eqB1))).pendingOutboxIds.size shouldBe 1
        woSnap(woRef).inFlightItems shouldBe 10L
        woSnap(woRef).completedItems shouldBe 10L
        woSnap(woRef).inFlightAmountMinor shouldBe 1000L
        woSnap(woRef).completedAmountMinor shouldBe 1000L

        // Repair topology with terminalExitActor -> next 80ms redelivery finishes departure & ACKs outbox cleanly!
        val repairedTopo = CoordinatorTopology[WholeBatchInput[String], String, String](
          reg,
          handle.controlPlane,
          Map(woId -> woRef),
          Map(lot1 -> lot1Ref, lot2 -> lot2Ref),
          handle.areaManagers,
          Map(aId -> Vector(eqA1 -> handle.hosts((aId, eqA1))), bId -> Vector(eqB1 -> handle.hosts((bId, eqB1)))),
          handle.hosts,
          Map(
            areaOutId -> CustodyPoolDescriptor(
              areaOutId,
              CustodyZoneKind.AreaOutput,
              Some(aId),
              Vector(CustodySlotId("ao-1")),
              Vector(CustodyPartitionId("pa")),
              handle.custodyPools(areaOutId)
            ),
            sharedId -> CustodyPoolDescriptor(
              sharedId,
              CustodyZoneKind.SharedStaging,
              None,
              Vector(CustodySlotId("sh-1")),
              Vector(CustodyPartitionId("ps")),
              handle.custodyPools(sharedId)
            )
          ),
          Some(opsActor)
        )
        val rebindP = testKit.createTestProbe[Either[RejectCode, CoordinatorView]]()
        handle.coordinator ! BindTopologyCommand(repairedTopo, rebindP.ref)
        rebindP.receiveMessage().fold(e => fail(e.toString), _.topologyBound) shouldBe true
        eventually {
          hostSnap(handle.hosts((bId, eqB1))).occupancyPhase shouldBe OccupancyPhase.Available
          hostSnap(handle.hosts((bId, eqB1))).pendingOutboxIds shouldBe Vector.empty
          mgrSnap(handle.areaManagers(bId)).usedItems shouldBe 0L
        }
        woSnap(woRef).inFlightItems shouldBe 10L
        woSnap(woRef).completedItems shouldBe 10L
      } finally handle.stop()

    }

    "retry SlotNotVacant across remaining vacant slots on concurrent multi-host unload" in {
      val clockMs = new AtomicLong(baseEpochMs + 6000L)
      val woId = WorkOrderId(uid("wo-slotrace"))
      val origId = OriginalLotId(uid("orig-slotrace"))
      val lotId = LotId(uid("lot-slotrace"))
      val aId = AreaId(uid("area-sr-a"))
      val bId = AreaId(uid("area-sr-b"))
      val eqsA = Vector(EquipmentId("eq-sr-a1"), EquipmentId("eq-sr-a2"), EquipmentId("eq-sr-a3"))
      val eqB1 = EquipmentId("eq-sr-b1")
      val sharedId = CustodyPoolId(uid("p-sr-sh"))
      val reg = buildTwoAreaRegistry(woId, origId, lotId, aId, bId)
      val backpressures = new CopyOnWriteArrayList[(AreaId, ProcessBatchId, RejectCode)]()
      val coordErrors = new CopyOnWriteArrayList[(String, RejectCode)]()
      val cfg = CustodyDeliveryBootstrapConfig(
        uid("cp-sr"),
        signer,
        verifier,
        cpSettings,
        reg,
        Vector(
          AreaBootstrapSpec(aId, nodeA, mgrSettings(), hostSettings, eqsA),
          AreaBootstrapSpec(bId, nodeB, mgrSettings(), hostSettings, Vector(eqB1))
        ),
        Vector(
          CustodyPoolBootstrapSpec(
            sharedId,
            CustodyZoneKind.SharedStaging,
            None,
            6L,
            200L,
            Map(CustodyPartitionId("ps") -> CustodyPartitionCap(6L, 200L)),
            (1 to 6).map(i => CustodySlotId(s"sh-$i")).toVector,
            poolSettings()
          )
        ),
        deliverySettings(),
        adminActor,
        Some(opsActor),
        CustodyDeliveryObservers(
          onBackpressure = (a, pb, c) => { val _ = backpressures.add((a, pb, c)) },
          onCoordinationError = (ctx, err) => { val _ = coordErrors.add((ctx, err)) }
        ),
        autoArmPoolTimers = false,
        clock = () => Instant.ofEpochMilli(clockMs.get())
      )
      val handle = CustodyDeliveryBootstrap.start(system, cfg).futureValue.fold(e => fail(e.toString), identity)
      try {
        val (_, _, tok) = bootstrapWoAndLot(handle, woId, origId, lotId, 30L, 3000L, clockMs)
        val drainB = testKit.createTestProbe[Either[RejectCode, EquipmentManagerView]]()
        handle.areaManagers(bId) ! DrainAreaCommand(opsActor.operatorId, opsActor.role, "sr-drain", drainB.ref)
        drainB.receiveMessage().fold(e => fail(e.toString), _.maintenanceMode) shouldBe AreaMaintenanceMode.Draining

        val acks = Vector("pb-sr-1", "pb-sr-2", "pb-sr-3").map { id =>
          submitBatch(handle, woId, origId, lotId, ProcessBatchId(id), ExecutionTokenId("et-root"), 10L, 1000L, tok)
            .fold(e => fail(e.toString), identity)
        }
        acks.map(_.equipmentId).distinct.size shouldBe 3
        val repProbes = acks.map { ack =>
          val p = testKit.createTestProbe[Either[RejectCode, Unit]]()
          val hRef = handle.hosts((aId, ack.equipmentId))
          hRef ! ReportFromEquipment(
            ack.equipmentAreaBatchId.getOrElse(fail("No EAB")),
            hostSnap(hRef).taskRunEpoch,
            TerminalReport("ok-sr"),
            p.ref
          )
          p
        }
        repProbes.foreach(_.receiveMessage() shouldBe Right(()))
        eventually {
          poolSnap(handle.custodyPools(sharedId)).occupiedSlots shouldBe 3L
          poolSnap(handle.custodyPools(sharedId)).occupiedItems shouldBe 30L
          coordSnap(handle.coordinator).stagedEntryCount shouldBe 3
          eqsA.foreach(eq => hostSnap(handle.hosts((aId, eq))).occupancyPhase shouldBe OccupancyPhase.Available)
        }
        backpressures.asScala.toVector shouldBe Vector.empty
        coordErrors.asScala.toVector shouldBe Vector.empty
      } finally handle.stop()
    }
  }
}

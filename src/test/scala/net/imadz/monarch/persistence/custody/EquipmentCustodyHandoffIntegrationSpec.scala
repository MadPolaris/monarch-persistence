package net.imadz.monarch.persistence.custody

import akka.actor.testkit.typed.scaladsl.ScalaTestWithActorTestKit
import akka.actor.typed.ActorRef
import akka.persistence.testkit.scaladsl.{EventSourcedBehaviorTestKit, PersistenceTestKit}
import com.typesafe.config.ConfigFactory
import net.imadz.monarch.domain._
import net.imadz.monarch.persistence.controlplane.ControlActorContext
import net.imadz.monarch.persistence.custody.CustodyPoolCommand._
import net.imadz.monarch.persistence.custody.DeliveryTransferCommand._
import net.imadz.monarch.persistence.equipment._
import net.imadz.monarch.persistence.equipment.EquipmentHostCommand._
import net.imadz.monarch.persistence.equipment.EquipmentManagerCommand._
import org.scalatest.concurrent.Eventually
import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpecLike

import java.nio.charset.StandardCharsets.UTF_8
import java.time.Instant
import java.util.UUID
import java.util.concurrent.atomic.AtomicLong
import scala.concurrent.Future
import scala.concurrent.duration._

/** End-to-end write-side integration tests proving Wave 2b4 Glue 1 (`W2b4-04`):
  *   - `EquipmentHost.ReportMaterialDeparted` fail-closed `CustodyHandoffProof` (`ReservedDestination` vs RBAC/audited
  *     `TerminalVerifiedExit`, `requireCustodyReservation = true` production default)
  *   - `HostActiveTaskContext.itemCount` propagation & validation for UX-1 (explicit + `BatchInputShape` auto-derive)
  *   - `EquipmentManager.PullBatch` deterministic `BatchDispatchComparator` ranking across all 5 tie-breaker levels
  *   - Real multi-actor write-side loops:
  *     1. GracefulStop unload -> `SharedStaging` `CustodyPool` via `DeliveryTransfer`
  *     2. Normal completion -> `AreaOutput` `CustodyPool` (with `PostConditioning` & decoupled `FeedbackAck`)
  *     3. Direct transport loop: Area A `EquipmentHost` -> `DeliveryTransfer` -> Area B `EquipmentManager` -> Area B
  *        `EquipmentHost`
  */
final class EquipmentCustodyHandoffIntegrationSpec
    extends ScalaTestWithActorTestKit(
      ConfigFactory
        .parseString("akka.actor.allow-java-serialization = off")
        .withFallback(EventSourcedBehaviorTestKit.config)
        .withFallback(ConfigFactory.parseResources("equipment-reference.conf"))
        .withFallback(ConfigFactory.load())
    )
    with AnyWordSpecLike
    with Matchers
    with Eventually {

  private val baseEpochMs: Long = 1798500000000L
  private val codecSettings: PayloadCodecSettings =
    PayloadCodecSettings.create(4096).fold(e => fail(s"Invalid codecSettings: $e"), identity)

  private val (signer, pubEntry) =
    JcaAsymmetricProof.generateEcdsaP256("cp-glue1", "k1").fold(e => fail(s"Keygen failed: $e"), identity)
  private val verifier = new KeyRingProofVerifier("cp-glue1", Vector(pubEntry))

  private val wo1 = WorkOrderId("wo-glue-1")
  private val wo2 = WorkOrderId("wo-glue-2")
  private val lot1 = LotId("lot-glue-1")
  private val lot2 = LotId("lot-glue-2")
  private val origLot1 = OriginalLotId("orig-glue-1")
  private val origLot2 = OriginalLotId("orig-glue-2")
  private val nodeA = NodeId("node-stage-a")
  private val nodeB = NodeId("node-stage-b")

  private val operatorActor = ControlActorContext("op-glue-1", ControlPlaneRole.ControlOperator, "verified-handoff")
  private val readOnlyActor = ControlActorContext("viewer-1", ControlPlaneRole.MonitorReadOnly, "attempt-exit")

  private final class StringPayloadCodec(override val codecTypeId: String)
      extends BoundedPayloadCodec[String](codecSettings) {
    override val currentSchemaVersion: Int = 1
    override val minReadableSchemaVersion: Int = 1

    override protected def encodePayload(value: String): Either[RejectCode, Array[Byte]] =
      Right(value.getBytes(UTF_8))

    override protected def decodePayload(schemaVersion: Int, bytes: Array[Byte]): Either[RejectCode, String] =
      Right(new String(bytes, UTF_8))
  }

  private final class WholeBatchPayloadCodec(override val codecTypeId: String)
      extends BoundedPayloadCodec[WholeBatchInput[String]](codecSettings) {
    override val currentSchemaVersion: Int = 1
    override val minReadableSchemaVersion: Int = 1

    override protected def encodePayload(value: WholeBatchInput[String]): Either[RejectCode, Array[Byte]] = {
      val m = value.manifest
      val wire =
        s"${value.whole}|${m.batchId.value}|${m.originalLotId.value}|${m.lotId.value}|${m.itemCount}|${m.totalAmountMinor}"
      Right(wire.getBytes(UTF_8))
    }

    override protected def decodePayload(
        schemaVersion: Int,
        bytes: Array[Byte]
    ): Either[RejectCode, WholeBatchInput[String]] = {
      val parts = new String(bytes, UTF_8).split("\\|", -1)
      val m = BatchManifest(
        ProcessBatchId(parts(1)),
        OriginalLotId(parts(2)),
        LotId(parts(3)),
        parts(4).toLong,
        parts(5).toLong,
        Vector.empty
      )
      Right(WholeBatchInput(parts(0), m))
    }
  }

  private final class SimpleBehavior[In] extends EquipmentBehavior[In, String] {
    override val capabilities: Set[LifecycleCommandKind] = LifecycleCommandKind.all

    override def prepare(input: In): Future[Either[RejectCode, Unit]] =
      Future.successful(Right(()))

    override def start(input: In, report: Report): Future[Either[RejectCode, Option[ExternalTicketRef]]] =
      Future.successful(Right(Some(ExternalTicketRef("ext-glue-1"))))

    override def pause(): Future[Either[RejectCode, Unit]] = Future.successful(Right(()))
    override def resume(): Future[Either[RejectCode, Unit]] = Future.successful(Right(()))
    override def gracefulStop(): Future[Either[RejectCode, Unit]] = Future.successful(Right(()))
    override def abort(): Future[Either[RejectCode, Unit]] = Future.successful(Right(()))
    override def onPassivate(): Future[Either[RejectCode, Unit]] = Future.successful(Right(()))
    override def onRecoveryCompleted(ctx: RecoveryContext[In]): Future[Either[RejectCode, Unit]] =
      Future.successful(Right(()))
  }

  private def uid(prefix: String): String = s"$prefix-${UUID.randomUUID().toString.take(8)}"

  private def defaultHostSettings(requireCustodyReservation: Boolean): EquipmentHostSettings =
    EquipmentHostSettings
      .create(
        payloadCodecSettings = codecSettings,
        heartbeatTimeout = 5.minutes,
        feedbackAckRetryInterval = 5.minutes,
        passivateRetryBackoff = 50.millis,
        passivateMaxRetries = 1,
        transitionTimeout = None,
        snapshotEvery = 50,
        keepNSnapshots = 2,
        requireCustodyReservation = requireCustodyReservation
      )
      .fold(e => fail(s"Invalid hostSettings: $e"), identity)

  private def makeManagerSettings(
      maxItems: Long = 200L,
      maxBytes: Long = 20000L,
      maxBatchItems: Long = 60L,
      maxConcurrent: Int = 4,
      grouping: GroupingPolicy = GroupingPolicy.WithinWorkOrder()
  ): EquipmentManagerSettings = {
    val cap = Capacity.create(maxItems, maxBytes, maxBatchItems, maxConcurrent).fold(e => fail(e.toString), identity)
    EquipmentManagerSettings
      .create(
        capacity = cap,
        groupingPolicy = grouping,
        maxInAreaRedispatches = 1,
        hostGenAckTimeout = 2.seconds,
        hostGenRetryInterval = 500.millis,
        snapshotEvery = 50,
        keepNSnapshots = 2
      )
      .fold(e => fail(e.toString), identity)
  }

  private def makePoolSettings: CustodyPoolSettings =
    CustodyPoolSettings
      .create(
        defaultReservationLeaseTtl = 60.seconds,
        dwellWarningThreshold = 15.minutes,
        dwellEscalationThreshold = 60.minutes,
        snapshotEvery = 50,
        keepNSnapshots = 2
      )
      .fold(e => fail(e.toString), identity)

  private def makeTransferSettings: DeliveryTransferSettings =
    DeliveryTransferSettings
      .create(
        acquireTimeout = 30.seconds,
        depositTimeout = 30.seconds,
        maxDiverts = 2L,
        snapshotEvery = 50,
        keepNSnapshots = 2
      )
      .fold(e => fail(e.toString), identity)

  private def mintLotToken(wo: WorkOrderId, lot: LotId, areaId: AreaId, now: Instant): FencingToken =
    ControlPlaneLedger()
      .issueToken(LotTokenScope(wo, lot, Some(areaId)), now.plusSeconds(600L), signer, now)
      .fold(e => fail(e.toString), _.token)

  private def makeReg(
      areaId: AreaId,
      pbId: String,
      wo: WorkOrderId = wo1,
      lot: LotId = lot1,
      origLot: OriginalLotId = origLot1,
      items: Long = 25L,
      amountMinor: Long = 2500L,
      bytes: Long = 1000L,
      groupKey: String = "grp-default"
  ): AreaBatchRegistration[WholeBatchInput[String]] = {
    val pid = ProcessBatchId(pbId)
    val manifest = BatchManifest(pid, origLot, lot, items, amountMinor, Vector.empty)
    val input = WholeBatchInput(s"payload-$pbId", manifest)
    val pb = ProcessBatch[WholeBatchInput[String], String](pid, wo, origLot, lot, areaId, input)
    AreaBatchRegistration(pb, bytes, GroupKey(groupKey))
  }

  private def hostView[In](host: ActorRef[EquipmentHostCommand[In, String]]): EquipmentHostView = {
    val p = testKit.createTestProbe[EquipmentHostView]()
    host ! GetHostSnapshot(p.ref)
    p.receiveMessage()
  }

  private def materialDepartedRecordsFor(
      areaId: AreaId,
      eqId: EquipmentId
  ): Vector[EquipmentHostEvent.MaterialDepartedRecorded] =
    PersistenceTestKit(system)
      .persistedInStorage(EquipmentHost.persistenceIdFor(areaId, eqId))
      .collect { case ev: EquipmentHostEvent.MaterialDepartedRecorded => ev }
      .toVector

  private def managerView(
      mgr: ActorRef[EquipmentManagerCommand[WholeBatchInput[String], String]]
  ): EquipmentManagerView = {
    val p = testKit.createTestProbe[EquipmentManagerView]()
    mgr ! GetManagerSnapshot(p.ref)
    p.receiveMessage()
  }

  private def sendPool(
      pool: ActorRef[CustodyPoolCommand],
      build: ActorRef[Either[RejectCode, CustodyPoolView]] => CustodyPoolCommand
  ): Either[RejectCode, CustodyPoolView] = {
    val p = testKit.createTestProbe[Either[RejectCode, CustodyPoolView]]()
    pool ! build(p.ref)
    p.receiveMessage()
  }

  private def sendTransfer(
      xfer: ActorRef[DeliveryTransferCommand],
      build: ActorRef[Either[RejectCode, DeliveryTransferView]] => DeliveryTransferCommand
  ): Either[RejectCode, DeliveryTransferView] = {
    val p = testKit.createTestProbe[Either[RejectCode, DeliveryTransferView]]()
    xfer ! build(p.ref)
    p.receiveMessage()
  }

  "EquipmentHost CustodyHandoffProof + UX-1 itemCount + GracefulStop -> SharedStaging CustodyPool loop" should {

    "fail closed on missing/expired/mismatched/unauthorized handoff proofs and complete GracefulStop unload into SharedStaging CustodyPool" in {
      val clockMs = new AtomicLong(baseEpochMs)
      val clock = () => Instant.ofEpochMilli(clockMs.get())
      val areaId = AreaId(uid("area-gstop"))
      val eqId = EquipmentId(uid("eq-gstop"))
      val poolId = CustodyPoolId(uid("pool-shared"))
      val partId = CustodyPartitionId("part-hold")
      val slotId = CustodySlotId("slot-1")
      val resId = CustodyReservationId(uid("res-gstop"))
      val entryId = CustodyEntryId(uid("ent-gstop"))
      val xferId = TransferId(uid("xfer-gstop"))
      val key = CustodyKey("ck-gstop-01")
      val pbId = ProcessBatchId("pb-gstop-25")

      val mgr = testKit.spawn(
        EquipmentManager[WholeBatchInput[String], String](
          areaId = areaId,
          settings = makeManagerSettings(),
          proofVerifier = verifier,
          clock = clock
        )
      )
      val host = testKit.spawn(
        EquipmentHost[WholeBatchInput[String], String](
          equipmentId = eqId,
          areaId = areaId,
          behavior = new SimpleBehavior[WholeBatchInput[String]](),
          inputCodec = new WholeBatchPayloadCodec("glue.whole.in"),
          rawFeedbackCodec = new StringPayloadCodec("glue.fb"),
          proofVerifier = verifier,
          settings = defaultHostSettings(requireCustodyReservation = true),
          callbacks = EquipmentHostCallbacks[String](
            onCapacityReleased = EquipmentManager.hostCapacityReleaseCallback(mgr, system.ignoreRef)
          ),
          clock = clock
        )
      )
      val pool = testKit.spawn(
        CustodyPool(poolId = poolId, settings = makePoolSettings, clock = clock, autoArmTimers = false)
      )
      val xfer = testKit.spawn(
        DeliveryTransfer(
          transferId = xferId,
          settings = makeTransferSettings,
          clock = clock,
          autoArmTimers = false,
          autoArmDriverOnRecovery = false
        )
      )

      // Initialize SharedStaging CustodyPool (boundAreaId = None)
      val initRes = sendPool(
        pool,
        r =>
          InitializePoolCommand(
            poolId = poolId,
            zoneKindName = CustodyZoneKind.SharedStagingName,
            boundAreaId = None,
            maxBatchSlots = 4L,
            maxTotalItems = 100L,
            partitionCaps = Map(partId -> CustodyPartitionCap(2L, 50L)),
            actor = operatorActor,
            replyTo = r
          )
      )
      initRes.fold(e => fail(e.toString), _.poolPhase) shouldBe CustodyPoolPhaseNames.Active

      // Register & Pull batch into EquipmentHost -> Prepare -> Start -> GracefulStop
      val reg = makeReg(areaId, pbId.value, items = 25L, amountMinor = 2500L)
      val regP = testKit.createTestProbe[Either[RejectCode, EquipmentManagerView]]()
      mgr ! RegisterBatchCommand(reg, eqId, regP.ref)
      regP.receiveMessage().fold(e => fail(e.toString), _.usedItems) shouldBe 25L

      val pullP = testKit.createTestProbe[Either[RejectCode, AreaPullResult]]()
      mgr ! PullBatchCommand(eqId, grouped = false, customBuilder = None, replyTo = pullP.ref)
      val pulled = pullP.receiveMessage().fold(e => fail(e.toString), identity)
      val eabId = pulled.equipmentAreaBatchId

      val token = mintLotToken(wo1, lot1, areaId, clock())
      val hostRp = testKit.createTestProbe[HostCommandReply]()
      host ! PrepareCommand(wo1, lot1, pbId, nodeA, eabId, reg.processBatch.input, token, hostRp.ref)
      hostRp.receiveMessage() shouldBe HostCommandReply.TransitionCompleted(EquipmentState.Ready)
      hostView(host).activeItemCount shouldBe Some(25L)

      host ! StartCommand(token, hostRp.ref)
      hostRp.receiveMessage() shouldBe HostCommandReply.TransitionCompleted(EquipmentState.Running)
      hostView(host).activeItemCount shouldBe Some(25L)

      clockMs.addAndGet(2000L)
      host ! GracefulStopCommand(token, hostRp.ref)
      hostRp.receiveMessage() shouldBe HostCommandReply.TransitionCompleted(EquipmentState.Idle)

      val stoppedView = hostView(host)
      stoppedView.occupancyPhase shouldBe OccupancyPhase.StoppedAwaitingUnload
      stoppedView.activeItemCount shouldBe Some(25L)
      stoppedView.activeWorkOrderId shouldBe Some(wo1)
      stoppedView.activeLotId shouldBe Some(lot1)

      // Single-field perturbation fail-closed negative probes BEFORE reserving destination
      val depP = testKit.createTestProbe[Either[RejectCode, OccupancyTransitionReply]]()
      val depAt = clockMs.addAndGet(1000L)
      val depEvent = MaterialDeparted(eqId, eabId, stoppedView.taskRunEpoch, needsPostConditioning = false, depAt)
      val destLoc = CustodyLocationRef(s"custody:${poolId.value}:${slotId.value}")
      val validLease = depAt + 60000L

      // 1) Missing handoff proof -> UNLOAD_RESERVATION_REQUIRED
      host ! ReportMaterialDeparted(depEvent, depP.ref, custodyHandoff = None)
      depP.receiveMessage() shouldBe Left(CoreRejectCodes.harmless(EquipmentHostRejectCodes.UnloadReservationRequired))

      // 2) Blank reservationId -> UNLOAD_RESERVATION_REQUIRED
      host ! ReportMaterialDeparted(
        depEvent,
        depP.ref,
        Some(CustodyHandoffProof.ReservedDestination(CustodyReservationId("   "), destLoc, pbId, eabId, validLease))
      )
      depP.receiveMessage() shouldBe Left(CoreRejectCodes.harmless(EquipmentHostRejectCodes.UnloadReservationRequired))

      // 3) Blank destinationRef -> UNLOAD_RESERVATION_REQUIRED
      host ! ReportMaterialDeparted(
        depEvent,
        depP.ref,
        Some(CustodyHandoffProof.ReservedDestination(resId, CustodyLocationRef("  "), pbId, eabId, validLease))
      )
      depP.receiveMessage() shouldBe Left(CoreRejectCodes.harmless(EquipmentHostRejectCodes.UnloadReservationRequired))

      // 4) Expired lease against nowMillis (boundary now == leaseExpiresAt) -> RESERVATION_EXPIRED
      host ! ReportMaterialDeparted(
        depEvent,
        depP.ref,
        Some(CustodyHandoffProof.ReservedDestination(resId, destLoc, pbId, eabId, depAt))
      )
      depP.receiveMessage() shouldBe Left(CoreRejectCodes.harmless(EquipmentHostRejectCodes.ReservationExpired))

      // 5) Expired lease against event.atMillis (event.atMillis == leaseExpiresAt while nowMillis < leaseExpiresAt)
      val futureDepEvent = depEvent.copy(atMillis = depAt + 5000L)
      host ! ReportMaterialDeparted(
        futureDepEvent,
        depP.ref,
        Some(CustodyHandoffProof.ReservedDestination(resId, destLoc, pbId, eabId, depAt + 5000L))
      )
      depP.receiveMessage() shouldBe Left(CoreRejectCodes.harmless(EquipmentHostRejectCodes.ReservationExpired))

      // 5b) Expired lease strictly against nowMillis (backdated event.atMillis < leaseExpiresAt == nowMillis)
      val backdatedDepEvent = depEvent.copy(atMillis = depAt - 500L)
      host ! ReportMaterialDeparted(
        backdatedDepEvent,
        depP.ref,
        Some(CustodyHandoffProof.ReservedDestination(resId, destLoc, pbId, eabId, depAt))
      )
      depP.receiveMessage() shouldBe Left(CoreRejectCodes.harmless(EquipmentHostRejectCodes.ReservationExpired))

      // 6) Mismatched processBatchId -> RESERVATION_MISMATCH
      host ! ReportMaterialDeparted(
        depEvent,
        depP.ref,
        Some(
          CustodyHandoffProof.ReservedDestination(resId, destLoc, ProcessBatchId("pb-other"), eabId, validLease)
        )
      )
      depP.receiveMessage() shouldBe Left(CoreRejectCodes.harmless(EquipmentHostRejectCodes.ReservationMismatch))

      // 7) Mismatched equipmentAreaBatchId -> RESERVATION_MISMATCH
      host ! ReportMaterialDeparted(
        depEvent,
        depP.ref,
        Some(
          CustodyHandoffProof.ReservedDestination(resId, destLoc, pbId, EquipmentAreaBatchId("eab-other"), validLease)
        )
      )
      depP.receiveMessage() shouldBe Left(CoreRejectCodes.harmless(EquipmentHostRejectCodes.ReservationMismatch))

      // 8) TerminalVerifiedExit unauthorized role -> CONTROL_PERMISSION_DENIED
      host ! ReportMaterialDeparted(depEvent, depP.ref, Some(CustodyHandoffProof.TerminalVerifiedExit(readOnlyActor)))
      depP.receiveMessage() shouldBe Left(CoreRejectCodes.harmless(CoreRejectCodes.ControlPermissionDenied))

      // 9) TerminalVerifiedExit blank operatorId -> CONTROL_AUDIT_REQUIRED
      host ! ReportMaterialDeparted(
        depEvent,
        depP.ref,
        Some(
          CustodyHandoffProof.TerminalVerifiedExit(
            ControlActorContext("   ", ControlPlaneRole.ControlOperator, "verified-exit")
          )
        )
      )
      depP.receiveMessage() shouldBe Left(CoreRejectCodes.harmless(CoreRejectCodes.ControlAuditRequired))

      // 10) TerminalVerifiedExit blank reason -> CONTROL_AUDIT_REQUIRED
      host ! ReportMaterialDeparted(
        depEvent,
        depP.ref,
        Some(
          CustodyHandoffProof.TerminalVerifiedExit(
            ControlActorContext("op-1", ControlPlaneRole.ControlOperator, "   ")
          )
        )
      )
      depP.receiveMessage() shouldBe Left(CoreRejectCodes.harmless(CoreRejectCodes.ControlAuditRequired))

      // 11) TerminalVerifiedExit blank optional exitRef -> CONTROL_AUDIT_REQUIRED
      host ! ReportMaterialDeparted(
        depEvent,
        depP.ref,
        Some(CustodyHandoffProof.TerminalVerifiedExit(operatorActor, exitRef = Some("   ")))
      )
      depP.receiveMessage() shouldBe Left(CoreRejectCodes.harmless(CoreRejectCodes.ControlAuditRequired))

      // Verify zero state or capacity leak after all 11 rejected unload attempts!
      hostView(host).occupancyPhase shouldBe OccupancyPhase.StoppedAwaitingUnload
      managerView(mgr).usedItems shouldBe 25L

      // Reserve-Before-Unload: reserve SharedStaging CustodyPool slot -> Plan & Acquire DeliveryTransfer
      val reservedPoolView = sendPool(
        pool,
        r =>
          ReserveSlotCommand(
            poolId = poolId,
            slotId = slotId,
            partitionId = partId,
            reservationId = resId,
            processBatchId = pbId,
            workOrderId = wo1,
            lotId = lot1,
            originalLotId = origLot1,
            itemCount = 25L,
            amountMinor = 2500L,
            leaseTtlMillis = Some(60000L),
            duplicateCustodyElsewhere = false,
            replyTo = r
          )
      ).fold(e => fail(e.toString), identity)
      val leaseExpiresAt = reservedPoolView.slots(slotId).leaseExpiresAtMillis.getOrElse(fail("Missing lease"))
      reservedPoolView.reservedItems shouldBe 25L

      val srcLoc = CustodyLocationRef(s"equipment:${areaId.value}:${eqId.value}")
      val plannedView = sendTransfer(
        xfer,
        r =>
          PlanTransferCommand(
            transferId = xferId,
            processBatchId = pbId,
            workOrderId = wo1,
            lotId = lot1,
            sourceLocation = srcLoc,
            destLocation = destLoc,
            destinationReservation = Some(DestinationReservationProof(resId, leaseExpiresAt)),
            itemCount = 25L,
            amountMinor = 2500L,
            conveyanceUnitId = None,
            replyTo = r
          )
      ).fold(e => fail(e.toString), identity)
      plannedView.custodyStage shouldBe DeliveryTransferStageNames.Planned

      val acquiringView = sendTransfer(
        xfer,
        r => BeginAcquireCommand(xferId, sourceReadyForUnload = true, replyTo = r)
      ).fold(e => fail(e.toString), identity)
      acquiringView.custodyStage shouldBe DeliveryTransferStageNames.Acquiring

      // Unload from EquipmentHost with valid ReservedDestination proof (with padding to prove .trim persistence)
      val paddedProof = CustodyHandoffProof.ReservedDestination(
        CustodyReservationId(s"  ${resId.value}  "),
        CustodyLocationRef(s"  ${destLoc.value}  "),
        pbId,
        eabId,
        leaseExpiresAt
      )
      host ! ReportMaterialDeparted(depEvent, depP.ref, Some(paddedProof))
      depP.receiveMessage() match {
        case Right(OccupancyTransitionReply.Applied(lc, true)) =>
          lc.phase shouldBe OccupancyPhase.Available
        case other =>
          fail(s"Expected Applied(Available, capacityReleased=true), got $other")
      }
      materialDepartedRecordsFor(areaId, eqId).map(_.handoffRecord) shouldBe Vector(
        Some(MaterialDepartedHandoffRecord.ReservedDestinationRecord(resId, destLoc))
      )

      val releasedHost = hostView(host)
      releasedHost.occupancyPhase shouldBe OccupancyPhase.Available
      releasedHost.activeItemCount shouldBe None
      releasedHost.activeWorkOrderId shouldBe None
      releasedHost.activeLotId shouldBe None

      eventually {
        val mv = managerView(mgr)
        mv.usedItems shouldBe 0L
        mv.inFlightItems shouldBe 0L
        mv.occupancyMode shouldBe AreaOccupancyMode.Empty
      }

      // Transfer enters InTransit -> Depositing -> ConfirmDeposit into SharedStaging -> Delivered
      val inTransitView = sendTransfer(
        xfer,
        r =>
          RecordMaterialAcquiredCommand(
            xferId,
            acquiringView.attemptEpoch,
            sourceDepartureConfirmed = true,
            replyTo = r
          )
      ).fold(e => fail(e.toString), identity)
      inTransitView.holdsCustody shouldBe true
      inTransitView.custodyStage shouldBe DeliveryTransferStageNames.InTransit

      val depositingView = sendTransfer(
        xfer,
        r => BeginDepositCommand(xferId, key, replyTo = r)
      ).fold(e => fail(e.toString), identity)
      depositingView.custodyStage shouldBe DeliveryTransferStageNames.Depositing

      val depositedPoolView = sendPool(
        pool,
        r =>
          ConfirmDepositCommand(
            poolId = poolId,
            slotId = slotId,
            entryId = entryId,
            reservationId = resId,
            processBatchId = pbId,
            custodyKey = key,
            depositedItemCount = 25L,
            depositedAmountMinor = 2500L,
            duplicateCustodyElsewhere = false,
            replyTo = r
          )
      ).fold(e => fail(e.toString), identity)
      depositedPoolView.occupiedItems shouldBe 25L
      depositedPoolView.occupiedAmountMinor shouldBe 2500L
      depositedPoolView.reservedItems shouldBe 0L
      depositedPoolView.slotStateOf(slotId) shouldBe CustodySlotStateNames.Occupied

      val deliveredView = sendTransfer(
        xfer,
        r => RecordDepositConfirmedCommand(xferId, depositingView.attemptEpoch, "receipt-gstop-1", replyTo = r)
      ).fold(e => fail(e.toString), identity)
      deliveredView.custodyStage shouldBe DeliveryTransferStageNames.Delivered
      deliveredView.holdsCustody shouldBe false
      deliveredView.isTerminal shouldBe true
    }

    "complete normal TerminalReport -> AreaOutput CustodyPool with PostConditioning + R-01 FeedbackAck decoupling and support audited TerminalVerifiedExit" in {
      val clockMs = new AtomicLong(baseEpochMs)
      val clock = () => Instant.ofEpochMilli(clockMs.get())
      val areaId = AreaId(uid("area-out"))
      val eqId = EquipmentId(uid("eq-out"))
      val poolId = CustodyPoolId(uid("pool-area-out"))
      val partId = CustodyPartitionId("part-out")
      val slotId = CustodySlotId("slot-out-1")
      val resId = CustodyReservationId(uid("res-out"))
      val entryId = CustodyEntryId(uid("ent-out"))
      val pb1 = ProcessBatchId("pb-out-1")
      val pb2 = ProcessBatchId("pb-term-exit-2")
      val key = CustodyKey("ck-out-1")

      val mgr = testKit.spawn(
        EquipmentManager[WholeBatchInput[String], String](areaId, makeManagerSettings(), verifier, clock = clock)
      )
      val host = testKit.spawn(
        EquipmentHost[WholeBatchInput[String], String](
          equipmentId = eqId,
          areaId = areaId,
          behavior = new SimpleBehavior[WholeBatchInput[String]](),
          inputCodec = new WholeBatchPayloadCodec("glue.out.in"),
          rawFeedbackCodec = new StringPayloadCodec("glue.out.fb"),
          proofVerifier = verifier,
          settings = defaultHostSettings(requireCustodyReservation = true),
          callbacks = EquipmentHostCallbacks[String](
            onCapacityReleased = EquipmentManager.hostCapacityReleaseCallback(mgr, system.ignoreRef)
          ),
          clock = clock
        )
      )
      val areaOutputPool = testKit.spawn(
        CustodyPool(poolId, makePoolSettings, clock = clock, autoArmTimers = false)
      )

      // Initialize AreaOutput CustodyPool bound strictly to areaId
      sendPool(
        areaOutputPool,
        r =>
          InitializePoolCommand(
            poolId = poolId,
            zoneKindName = CustodyZoneKind.AreaOutputName,
            boundAreaId = Some(areaId),
            maxBatchSlots = 4L,
            maxTotalItems = 100L,
            partitionCaps = Map(partId -> CustodyPartitionCap(4L, 100L)),
            actor = operatorActor,
            replyTo = r
          )
      ).fold(e => fail(e.toString), _.zoneKind) shouldBe Some(CustodyZoneKind.AreaOutput)

      // Batch 1: Register -> Pull -> Prepare -> Start -> TerminalReport -> Reserve AreaOutput -> MaterialDeparted(postCond=true)
      val reg1 = makeReg(areaId, pb1.value, items = 18L, amountMinor = 1800L)
      val regP = testKit.createTestProbe[Either[RejectCode, EquipmentManagerView]]()
      val pullP = testKit.createTestProbe[Either[RejectCode, AreaPullResult]]()
      mgr ! RegisterBatchCommand(reg1, eqId, regP.ref)
      regP.receiveMessage().fold(e => fail(e.toString), _.usedItems) shouldBe 18L
      mgr ! PullBatchCommand(eqId, grouped = false, None, pullP.ref)
      val eab1 = pullP.receiveMessage().fold(e => fail(e.toString), _.equipmentAreaBatchId)

      val tok1 = mintLotToken(wo1, lot1, areaId, clock())
      val hostRp = testKit.createTestProbe[HostCommandReply]()
      host ! PrepareCommand(
        wo1,
        lot1,
        pb1,
        nodeA,
        eab1,
        reg1.processBatch.input,
        tok1,
        hostRp.ref,
        itemCount = Some(18L)
      )
      hostRp.receiveMessage() shouldBe HostCommandReply.TransitionCompleted(EquipmentState.Ready)
      host ! StartCommand(tok1, hostRp.ref)
      hostRp.receiveMessage() shouldBe HostCommandReply.TransitionCompleted(EquipmentState.Running)

      val repP = testKit.createTestProbe[Either[RejectCode, Unit]]()
      host ! ReportFromEquipment(eab1, 1L, TerminalReport("ok-complete"), repP.ref)
      repP.receiveMessage() shouldBe Right(())

      val resView = sendPool(
        areaOutputPool,
        r =>
          ReserveSlotCommand(
            poolId,
            slotId,
            partId,
            resId,
            pb1,
            wo1,
            lot1,
            origLot1,
            18L,
            1800L,
            Some(60000L),
            false,
            r
          )
      ).fold(e => fail(e.toString), identity)
      val leaseExp = resView.slots(slotId).leaseExpiresAtMillis.getOrElse(fail("Missing lease"))
      val outLoc = CustodyLocationRef(s"custody:${poolId.value}:${slotId.value}")

      val depAt = clockMs.addAndGet(1500L)
      val depP = testKit.createTestProbe[Either[RejectCode, OccupancyTransitionReply]]()
      host ! ReportMaterialDeparted(
        MaterialDeparted(eqId, eab1, 1L, needsPostConditioning = true, depAt),
        depP.ref,
        Some(CustodyHandoffProof.ReservedDestination(resId, outLoc, pb1, eab1, leaseExp))
      )
      depP.receiveMessage() match {
        case Right(OccupancyTransitionReply.Applied(lc, false)) => lc.phase shouldBe OccupancyPhase.PostConditioning
        case other => fail(s"Expected PostConditioning, got $other")
      }
      // Area capacity stays held during PostConditioning; deposit into AreaOutput succeeds while FeedbackAck is still pending (R-01)
      managerView(mgr).usedItems shouldBe 18L
      sendPool(
        areaOutputPool,
        r => ConfirmDepositCommand(poolId, slotId, entryId, resId, pb1, key, 18L, 1800L, false, r)
      ).fold(e => fail(e.toString), _.occupiedItems) shouldBe 18L

      // PostConditioningCompleted releases host & area capacity BEFORE FeedbackAck
      val pcAt = clockMs.addAndGet(1000L)
      host ! ReportPostConditioningCompleted(PostConditioningCompleted(eqId, eab1, 1L, pcAt), depP.ref)
      depP.receiveMessage() match {
        case Right(OccupancyTransitionReply.Applied(lc, true)) => lc.phase shouldBe OccupancyPhase.Available
        case other => fail(s"Expected Available, got $other")
      }
      eventually { managerView(mgr).usedItems shouldBe 0L }
      val pendingFb = hostView(host).pendingOutboxIds
      pendingFb.size shouldBe 1

      // Batch 2: RBAC-authorized TerminalVerifiedExit (external final shipment exit)
      val reg2 = makeReg(areaId, pb2.value, wo2, lot2, origLot2, items = 12L, amountMinor = 1200L)
      mgr ! RegisterBatchCommand(reg2, eqId, regP.ref)
      regP.receiveMessage().fold(e => fail(e.toString), _.usedItems) shouldBe 12L
      mgr ! PullBatchCommand(eqId, grouped = false, None, pullP.ref)
      val eab2 = pullP.receiveMessage().fold(e => fail(e.toString), _.equipmentAreaBatchId)

      val tok2 = mintLotToken(wo2, lot2, areaId, clock())
      host ! PrepareCommand(wo2, lot2, pb2, nodeA, eab2, reg2.processBatch.input, tok2, hostRp.ref)
      hostRp.receiveMessage() shouldBe HostCommandReply.TransitionCompleted(EquipmentState.Ready)
      host ! StartCommand(tok2, hostRp.ref)
      hostRp.receiveMessage() shouldBe HostCommandReply.TransitionCompleted(EquipmentState.Running)
      host ! ReportFromEquipment(eab2, 2L, TerminalReport("final-exit"), repP.ref)
      repP.receiveMessage() shouldBe Right(())

      val exitAt = clockMs.addAndGet(1000L)
      val paddedOperator =
        ControlActorContext(s"  ${operatorActor.operatorId}  ", operatorActor.role, s"  ${operatorActor.reason}  ")
      host ! ReportMaterialDeparted(
        MaterialDeparted(eqId, eab2, 2L, needsPostConditioning = false, exitAt),
        depP.ref,
        Some(CustodyHandoffProof.TerminalVerifiedExit(paddedOperator, exitRef = Some("  ship-doc-99  ")))
      )
      depP.receiveMessage() match {
        case Right(OccupancyTransitionReply.Applied(lc, true)) => lc.phase shouldBe OccupancyPhase.Available
        case other => fail(s"Expected Available on TerminalVerifiedExit, got $other")
      }
      materialDepartedRecordsFor(areaId, eqId).map(_.handoffRecord) shouldBe Vector(
        Some(MaterialDepartedHandoffRecord.ReservedDestinationRecord(resId, outLoc)),
        Some(
          MaterialDepartedHandoffRecord.TerminalVerifiedExitRecord(
            operatorActor.operatorId,
            operatorActor.reason,
            Some("ship-doc-99")
          )
        )
      )
      eventually { managerView(mgr).usedItems shouldBe 0L }

      // Late FeedbackAck for Batch 1 clears outbox entry without altering Available phase
      val ackP = testKit.createTestProbe[Either[RejectCode, Unit]]()
      host ! ReceiveFeedbackAck(FeedbackAck(pb1, pendingFb.head), ackP.ref)
      ackP.receiveMessage() shouldBe Right(())
      hostView(host).occupancyPhase shouldBe OccupancyPhase.Available
    }

    "complete direct-transport write-side loop: Area A EquipmentHost -> DeliveryTransfer -> Area B EquipmentManager -> Area B EquipmentHost" in {
      val clockMs = new AtomicLong(baseEpochMs)
      val clock = () => Instant.ofEpochMilli(clockMs.get())
      val areaA = AreaId(uid("area-direct-a"))
      val areaB = AreaId(uid("area-direct-b"))
      val eqA = EquipmentId(uid("eq-direct-a"))
      val eqB = EquipmentId(uid("eq-direct-b"))
      val xferId = TransferId(uid("xfer-direct"))
      val pbId = ProcessBatchId("pb-direct-30")
      val key = CustodyKey("ck-direct-30")

      val mgrA = testKit.spawn(
        EquipmentManager[WholeBatchInput[String], String](areaA, makeManagerSettings(), verifier, clock = clock)
      )
      val mgrB = testKit.spawn(
        EquipmentManager[WholeBatchInput[String], String](areaB, makeManagerSettings(), verifier, clock = clock)
      )
      val hostA = testKit.spawn(
        EquipmentHost[WholeBatchInput[String], String](
          eqA,
          areaA,
          new SimpleBehavior[WholeBatchInput[String]](),
          new WholeBatchPayloadCodec("glue.dir.a"),
          new StringPayloadCodec("glue.dir.fb"),
          verifier,
          defaultHostSettings(requireCustodyReservation = true),
          EquipmentHostCallbacks[String](
            onCapacityReleased = EquipmentManager.hostCapacityReleaseCallback(mgrA, system.ignoreRef)
          ),
          clock
        )
      )
      val hostB = testKit.spawn(
        EquipmentHost[WholeBatchInput[String], String](
          eqB,
          areaB,
          new SimpleBehavior[WholeBatchInput[String]](),
          new WholeBatchPayloadCodec("glue.dir.b"),
          new StringPayloadCodec("glue.dir.fb"),
          verifier,
          defaultHostSettings(requireCustodyReservation = true),
          EquipmentHostCallbacks[String](
            onCapacityReleased = EquipmentManager.hostCapacityReleaseCallback(mgrB, system.ignoreRef)
          ),
          clock
        )
      )
      val xfer = testKit.spawn(
        DeliveryTransfer(
          xferId,
          makeTransferSettings,
          clock = clock,
          autoArmTimers = false,
          autoArmDriverOnRecovery = false
        )
      )

      // Area A completes batch -> StoppedAwaitingUnload
      val regA = makeReg(areaA, pbId.value, items = 30L, amountMinor = 3000L)
      val regP = testKit.createTestProbe[Either[RejectCode, EquipmentManagerView]]()
      val pullP = testKit.createTestProbe[Either[RejectCode, AreaPullResult]]()
      mgrA ! RegisterBatchCommand(regA, eqA, regP.ref)
      regP.receiveMessage().fold(e => fail(e.toString), _.usedItems) shouldBe 30L
      mgrA ! PullBatchCommand(eqA, grouped = false, None, pullP.ref)
      val eabA = pullP.receiveMessage().fold(e => fail(e.toString), _.equipmentAreaBatchId)

      val tokA = mintLotToken(wo1, lot1, areaA, clock())
      val hostRp = testKit.createTestProbe[HostCommandReply]()
      val repP = testKit.createTestProbe[Either[RejectCode, Unit]]()
      hostA ! PrepareCommand(wo1, lot1, pbId, nodeA, eabA, regA.processBatch.input, tokA, hostRp.ref)
      hostRp.receiveMessage() shouldBe HostCommandReply.TransitionCompleted(EquipmentState.Ready)
      hostA ! StartCommand(tokA, hostRp.ref)
      hostRp.receiveMessage() shouldBe HostCommandReply.TransitionCompleted(EquipmentState.Running)
      hostA ! ReportFromEquipment(eabA, 1L, TerminalReport("stage-a-done"), repP.ref)
      repP.receiveMessage() shouldBe Right(())

      // Direct transport: reserve Area B input buffer via RegisterBatchCommand before unloading Area A!
      val regB = makeReg(areaB, pbId.value, items = 30L, amountMinor = 3000L, groupKey = "grp-b-direct")
      mgrB ! RegisterBatchCommand(regB, eqB, regP.ref, priorityTier = 5L)
      regP.receiveMessage().fold(e => fail(e.toString), _.queuedItems) shouldBe 30L

      val directResId = CustodyReservationId(s"area-input:${areaB.value}:${pbId.value}")
      val directDestLoc = CustodyLocationRef(s"area:${areaB.value}")
      val directLease = clockMs.get() + 60000L

      sendTransfer(
        xfer,
        r =>
          PlanTransferCommand(
            transferId = xferId,
            processBatchId = pbId,
            workOrderId = wo1,
            lotId = lot1,
            sourceLocation = CustodyLocationRef(s"equipment:${areaA.value}:${eqA.value}"),
            destLocation = directDestLoc,
            destinationReservation = Some(DestinationReservationProof(directResId, directLease)),
            itemCount = 30L,
            amountMinor = 3000L,
            conveyanceUnitId = Some(ConveyanceUnitId("conveyor-direct-1")),
            replyTo = r
          )
      ).fold(e => fail(e.toString), _.custodyStage) shouldBe DeliveryTransferStageNames.Planned

      val acq = sendTransfer(xfer, r => BeginAcquireCommand(xferId, sourceReadyForUnload = true, r))
        .fold(e => fail(e.toString), identity)

      val depP = testKit.createTestProbe[Either[RejectCode, OccupancyTransitionReply]]()
      val depAt = clockMs.addAndGet(1000L)
      hostA ! ReportMaterialDeparted(
        MaterialDeparted(eqA, eabA, 1L, needsPostConditioning = false, depAt),
        depP.ref,
        Some(CustodyHandoffProof.ReservedDestination(directResId, directDestLoc, pbId, eabA, directLease))
      )
      depP.receiveMessage() match {
        case Right(OccupancyTransitionReply.Applied(lc, true)) => lc.phase shouldBe OccupancyPhase.Available
        case other => fail(s"Expected Area A Available, got $other")
      }
      eventually { managerView(mgrA).usedItems shouldBe 0L }

      sendTransfer(
        xfer,
        r => RecordMaterialAcquiredCommand(xferId, acq.attemptEpoch, sourceDepartureConfirmed = true, r)
      )
        .fold(e => fail(e.toString), _.holdsCustody) shouldBe true
      val depStage = sendTransfer(xfer, r => BeginDepositCommand(xferId, key, r)).fold(e => fail(e.toString), identity)
      sendTransfer(xfer, r => RecordDepositConfirmedCommand(xferId, depStage.attemptEpoch, "area-b-intake-1", r))
        .fold(e => fail(e.toString), _.custodyStage) shouldBe DeliveryTransferStageNames.Delivered

      // Area B pulls & prepares batch directly with activeItemCount auto-derived from WholeBatchInput
      mgrB ! PullBatchCommand(eqB, grouped = false, None, pullP.ref, preferredGroupKey = Some(GroupKey("grp-b-direct")))
      val pulledB = pullP.receiveMessage().fold(e => fail(e.toString), identity)
      pulledB.batches.map(_.processBatchId) shouldBe Vector(pbId)

      val tokB = mintLotToken(wo1, lot1, areaB, clock())
      hostB ! PrepareCommand(
        wo1,
        lot1,
        pbId,
        nodeB,
        pulledB.equipmentAreaBatchId,
        regB.processBatch.input,
        tokB,
        hostRp.ref
      )
      hostRp.receiveMessage() shouldBe HostCommandReply.TransitionCompleted(EquipmentState.Ready)
      val viewB = hostView(hostB)
      viewB.activeItemCount shouldBe Some(30L)
      viewB.activeWorkOrderId shouldBe Some(wo1)
      viewB.activeLotId shouldBe Some(lot1)
    }

    "enforce PrepareCommand itemCount validation, restart recovery persistence, and anti-discard requireCustodyReservation toggle" in {
      val clockMs = new AtomicLong(baseEpochMs)
      val clock = () => Instant.ofEpochMilli(clockMs.get())
      val areaId = AreaId(uid("area-ux1"))
      val eqId = EquipmentId(uid("eq-ux1"))
      val pbId = ProcessBatchId("pb-ux1-1")
      val eabId = EquipmentAreaBatchId("eab-ux1-1")
      val reg = makeReg(areaId, pbId.value, items = 15L, amountMinor = 1500L)
      val tok = mintLotToken(wo1, lot1, areaId, clock())

      // Production default (requireCustodyReservation = true)
      val prodSettings = EquipmentHostSettings
        .create(codecSettings, 5.minutes, 5.minutes, 50.millis, 1, None, 50, 2)
        .fold(e => fail(e.toString), identity)
      prodSettings.requireCustodyReservation shouldBe true

      val host1 = testKit.spawn(
        EquipmentHost[WholeBatchInput[String], String](
          eqId,
          areaId,
          new SimpleBehavior[WholeBatchInput[String]](),
          new WholeBatchPayloadCodec("glue.ux1.in"),
          new StringPayloadCodec("glue.ux1.fb"),
          verifier,
          prodSettings,
          clock = clock
        )
      )
      val rp = testKit.createTestProbe[HostCommandReply]()

      // Reject itemCount <= 0
      host1 ! PrepareCommand(wo1, lot1, pbId, nodeA, eabId, reg.processBatch.input, tok, rp.ref, itemCount = Some(0L))
      rp.receiveMessage() shouldBe HostCommandReply.Rejected(
        CoreRejectCodes.harmless(CoreRejectCodes.EmptyProcessBatch),
        EquipmentState.Idle
      )

      // Reject explicit itemCount disagreeing with BatchInputShape manifest.itemCount
      host1 ! PrepareCommand(wo1, lot1, pbId, nodeA, eabId, reg.processBatch.input, tok, rp.ref, itemCount = Some(14L))
      rp.receiveMessage() shouldBe HostCommandReply.Rejected(
        CoreRejectCodes.harmless(EquipmentHostRejectCodes.PrepareItemCountMismatch),
        EquipmentState.Idle
      )

      // Reject BatchInputShape with zero manifest.itemCount when itemCount = None
      val zeroManifest = BatchManifest(pbId, origLot1, lot1, 0L, 0L, Vector.empty)
      host1 ! PrepareCommand(wo1, lot1, pbId, nodeA, eabId, WholeBatchInput("zero", zeroManifest), tok, rp.ref)
      rp.receiveMessage() shouldBe HostCommandReply.Rejected(
        CoreRejectCodes.harmless(CoreRejectCodes.EmptyProcessBatch),
        EquipmentState.Idle
      )

      // Accept explicit matching itemCount, survive actor restart recovery with activeItemCount preserved
      host1 ! PrepareCommand(wo1, lot1, pbId, nodeA, eabId, reg.processBatch.input, tok, rp.ref, itemCount = Some(15L))
      rp.receiveMessage() shouldBe HostCommandReply.TransitionCompleted(EquipmentState.Ready)
      hostView(host1).activeItemCount shouldBe Some(15L)

      testKit.stop(host1)
      val hostRecovered = testKit.spawn(
        EquipmentHost[WholeBatchInput[String], String](
          eqId,
          areaId,
          new SimpleBehavior[WholeBatchInput[String]](),
          new WholeBatchPayloadCodec("glue.ux1.in"),
          new StringPayloadCodec("glue.ux1.fb"),
          verifier,
          prodSettings,
          clock = clock
        )
      )
      hostView(hostRecovered).activeItemCount shouldBe Some(15L)
      // Complete hostRecovered via TerminalVerifiedExit(exitRef = None) and verify exact journal handoffRecord
      hostRecovered ! StartCommand(tok, rp.ref)
      rp.receiveMessage() shouldBe HostCommandReply.TransitionCompleted(EquipmentState.Running)
      val recRepP = testKit.createTestProbe[Either[RejectCode, Unit]]()
      hostRecovered ! ReportFromEquipment(eabId, 1L, TerminalReport("recovered-done"), recRepP.ref)
      recRepP.receiveMessage() shouldBe Right(())
      val recDepP = testKit.createTestProbe[Either[RejectCode, OccupancyTransitionReply]]()
      hostRecovered ! ReportMaterialDeparted(
        MaterialDeparted(eqId, eabId, 1L, needsPostConditioning = false, clockMs.addAndGet(500L)),
        recDepP.ref,
        Some(CustodyHandoffProof.TerminalVerifiedExit(operatorActor, exitRef = None))
      )
      recDepP.receiveMessage() match {
        case Right(OccupancyTransitionReply.Applied(lc, true)) => lc.phase shouldBe OccupancyPhase.Available
        case other => fail(s"Expected Available on TerminalVerifiedExit(None), got $other")
      }
      materialDepartedRecordsFor(areaId, eqId).map(_.handoffRecord) shouldBe Vector(
        Some(
          MaterialDepartedHandoffRecord.TerminalVerifiedExitRecord(
            operatorActor.operatorId,
            operatorActor.reason,
            None
          )
        )
      )

      // Anti-discard probe on requireCustodyReservation: false permits None handoff on non-BatchInputShape host
      val eqNoRes = EquipmentId(uid("eq-nores"))
      val hostNoRes = testKit.spawn(
        EquipmentHost[String, String](
          eqNoRes,
          areaId,
          new SimpleBehavior[String](),
          new StringPayloadCodec("glue.str.in"),
          new StringPayloadCodec("glue.str.fb"),
          verifier,
          defaultHostSettings(requireCustodyReservation = false),
          clock = clock
        )
      )
      hostNoRes ! PrepareCommand(wo1, lot1, pbId, nodeA, eabId, "plain-str", tok, rp.ref, itemCount = Some(7L))
      rp.receiveMessage() shouldBe HostCommandReply.TransitionCompleted(EquipmentState.Ready)
      hostView(hostNoRes).activeItemCount shouldBe Some(7L)
      hostNoRes ! StartCommand(tok, rp.ref)
      rp.receiveMessage() shouldBe HostCommandReply.TransitionCompleted(EquipmentState.Running)
      val repP = testKit.createTestProbe[Either[RejectCode, Unit]]()
      hostNoRes ! ReportFromEquipment(eabId, 1L, TerminalReport("done"), repP.ref)
      repP.receiveMessage() shouldBe Right(())
      val depP = testKit.createTestProbe[Either[RejectCode, OccupancyTransitionReply]]()
      hostNoRes ! ReportMaterialDeparted(
        MaterialDeparted(eqNoRes, eabId, 1L, needsPostConditioning = false, clockMs.addAndGet(500L)),
        depP.ref,
        custodyHandoff = None
      )
      depP.receiveMessage() match {
        case Right(OccupancyTransitionReply.Applied(lc, true)) => lc.phase shouldBe OccupancyPhase.Available
        case other => fail(s"Expected Available when requireCustodyReservation=false, got $other")
      }
      hostView(hostNoRes).activeItemCount shouldBe None
      materialDepartedRecordsFor(areaId, eqNoRes).map(_.handoffRecord) shouldBe Vector(None)
    }
  }

  "EquipmentManager BatchDispatchComparator pull selection" should {

    "rank queued batches across all 5 comparator levels (priority -> deadline -> contextAffinity -> wait FIFO -> canonical ID) and enforce fail-closed guards" in {
      val clockMs = new AtomicLong(baseEpochMs)
      val clock = () => Instant.ofEpochMilli(clockMs.get())
      val areaId = AreaId(uid("area-rank"))
      val eq1 = EquipmentId("eq-rank-1")
      val mgr = testKit.spawn(
        EquipmentManager[WholeBatchInput[String], String](
          areaId = areaId,
          settings = makeManagerSettings(
            maxItems = 500L,
            maxBytes = 50000L,
            maxBatchItems = 50L,
            maxConcurrent = 10,
            grouping = GroupingPolicy.AcrossWorkOrdersByGroupKey()
          ),
          proofVerifier = verifier,
          clock = clock
        )
      )
      val regP = testKit.createTestProbe[Either[RejectCode, EquipmentManagerView]]()
      val pullP = testKit.createTestProbe[Either[RejectCode, AreaPullResult]]()

      // Negative RegisterBatch metadata validation
      mgr ! RegisterBatchCommand(makeReg(areaId, "pb-neg-prio"), eq1, regP.ref, priorityTier = -1L)
      regP.receiveMessage() shouldBe Left(CoreRejectCodes.harmless(CustodyPoolRejectCodes.ComparatorInvalidPriority))

      mgr ! RegisterBatchCommand(makeReg(areaId, "pb-neg-dl"), eq1, regP.ref, deadlineMillis = Some(-1L))
      regP.receiveMessage() shouldBe Left(CoreRejectCodes.harmless(CustodyPoolRejectCodes.ComparatorInvalidTimestamp))

      mgr ! RegisterBatchCommand(makeReg(areaId, "   "), eq1, regP.ref)
      regP.receiveMessage() shouldBe Left(CoreRejectCodes.harmless(CustodyPoolRejectCodes.ComparatorInvalidBatch))

      // Register 6 batches at known timestamps exercising every tie-breaker level:
      //   t+0:   pb-fifo-early  (prio=1, no deadline, grp-other)
      //   t+10:  pb-affinity    (prio=1, no deadline, grp-preferred) -> beats pb-fifo-early via Level 3 contextAffinity
      //   t+20:  pb-dl-late     (prio=1, dl=t+9000,   grp-other)     -> beats affinity via Level 2 deadline present
      //   t+30:  pb-dl-urgent   (prio=1, dl=t+5000,   grp-other)     -> beats pb-dl-late via Level 2 earlier deadline
      //   t+40:  pb-prio-high   (prio=3, no deadline, grp-other)     -> beats all via Level 1 priorityTier
      //   t+50:  pb-tie-b & pb-tie-a (prio=0, no deadline, same timestamp t+50 -> Level 5 canonical ID: pb-tie-a before pb-tie-b)
      val t0 = clockMs.get()
      mgr ! RegisterBatchCommand(
        makeReg(areaId, "pb-fifo-early", items = 10L, groupKey = "grp-other"),
        eq1,
        regP.ref,
        priorityTier = 1L
      )
      regP.receiveMessage().fold(e => fail(e.toString), _.queuedCount) shouldBe 1

      clockMs.set(t0 + 10L)
      mgr ! RegisterBatchCommand(
        makeReg(areaId, "pb-affinity", items = 10L, groupKey = "grp-preferred"),
        eq1,
        regP.ref,
        priorityTier = 1L
      )
      regP.receiveMessage().fold(e => fail(e.toString), _.queuedCount) shouldBe 2

      clockMs.set(t0 + 20L)
      mgr ! RegisterBatchCommand(
        makeReg(areaId, "pb-dl-late", items = 10L, groupKey = "grp-other"),
        eq1,
        regP.ref,
        priorityTier = 1L,
        deadlineMillis = Some(t0 + 9000L)
      )
      regP.receiveMessage().fold(e => fail(e.toString), _.queuedCount) shouldBe 3

      clockMs.set(t0 + 30L)
      mgr ! RegisterBatchCommand(
        makeReg(areaId, "pb-dl-urgent", items = 10L, groupKey = "grp-other"),
        eq1,
        regP.ref,
        priorityTier = 1L,
        deadlineMillis = Some(t0 + 5000L)
      )
      regP.receiveMessage().fold(e => fail(e.toString), _.queuedCount) shouldBe 4

      clockMs.set(t0 + 40L)
      mgr ! RegisterBatchCommand(
        makeReg(areaId, "pb-prio-high", items = 10L, groupKey = "grp-other"),
        eq1,
        regP.ref,
        priorityTier = 3L
      )
      regP.receiveMessage().fold(e => fail(e.toString), _.queuedCount) shouldBe 5

      clockMs.set(t0 + 50L)
      mgr ! RegisterBatchCommand(
        makeReg(areaId, "pb-tie-b", items = 10L, groupKey = "grp-tie"),
        eq1,
        regP.ref,
        priorityTier = 0L
      )
      regP.receiveMessage().fold(e => fail(e.toString), _.queuedCount) shouldBe 6
      mgr ! RegisterBatchCommand(
        makeReg(areaId, "pb-tie-a", items = 10L, groupKey = "grp-tie"),
        eq1,
        regP.ref,
        priorityTier = 0L
      )
      regP.receiveMessage().fold(e => fail(e.toString), _.queuedCount) shouldBe 7

      // Clock rollback below registeredAtMillis fails closed with DISPATCH_COMPARATOR_CLOCK_SKEW
      clockMs.set(t0 + 25L)
      mgr ! PullBatchCommand(eq1, grouped = false, None, pullP.ref, preferredGroupKey = Some(GroupKey("grp-preferred")))
      pullP.receiveMessage() shouldBe Left(CoreRejectCodes.harmless(CustodyPoolRejectCodes.ComparatorClockSkew))

      // Restore valid clock >= latest registeredAtMillis and pull sequentially verifying strict 5-level total order!
      clockMs.set(t0 + 100L)
      val expectedOrder = Vector(
        "pb-prio-high",
        "pb-dl-urgent",
        "pb-dl-late",
        "pb-affinity",
        "pb-fifo-early",
        "pb-tie-a",
        "pb-tie-b"
      )
      val actualOrder = expectedOrder.map { _ =>
        mgr ! PullBatchCommand(
          eq1,
          grouped = false,
          None,
          pullP.ref,
          preferredGroupKey = Some(GroupKey("grp-preferred"))
        )
        val res = pullP.receiveMessage().fold(e => fail(e.toString), identity)
        res.batches.head.processBatchId.value
      }
      actualOrder shouldBe expectedOrder
    }

    "group compatible cohorts anchored by the highest-ranked BatchDispatchComparator candidate and survive snapshot recovery" in {
      val clockMs = new AtomicLong(baseEpochMs)
      val clock = () => Instant.ofEpochMilli(clockMs.get())
      val areaId = AreaId(uid("area-rank-grp"))
      val eq1 = EquipmentId("eq-grp-1")
      val settings = makeManagerSettings(
        maxItems = 500L,
        maxBytes = 50000L,
        maxBatchItems = 35L,
        maxConcurrent = 4,
        grouping = GroupingPolicy.AcrossWorkOrdersByGroupKey()
      )
      val mgr1 = testKit.spawn(
        EquipmentManager[WholeBatchInput[String], String](areaId, settings, verifier, clock = clock)
      )
      val regP = testKit.createTestProbe[Either[RejectCode, EquipmentManagerView]]()
      val pullP = testKit.createTestProbe[Either[RejectCode, AreaPullResult]]()

      mgr1 ! RegisterBatchCommand(
        makeReg(areaId, "pb-low-1", wo1, lot1, origLot1, items = 15L, groupKey = "grp-a"),
        eq1,
        regP.ref,
        priorityTier = 1L
      )
      regP.receiveMessage().fold(e => fail(e.toString), _.queuedCount) shouldBe 1
      clockMs.addAndGet(10L)
      mgr1 ! RegisterBatchCommand(
        makeReg(areaId, "pb-high-2", wo2, lot2, origLot2, items = 20L, groupKey = "grp-b"),
        eq1,
        regP.ref,
        priorityTier = 5L,
        deadlineMillis = Some(baseEpochMs + 8000L)
      )
      regP.receiveMessage().fold(e => fail(e.toString), _.queuedCount) shouldBe 2
      clockMs.addAndGet(10L)
      mgr1 ! RegisterBatchCommand(
        makeReg(areaId, "pb-mid-3", wo1, lot1, origLot1, items = 15L, groupKey = "grp-b"),
        eq1,
        regP.ref,
        priorityTier = 2L
      )
      regP.receiveMessage().fold(e => fail(e.toString), _.queuedCount) shouldBe 3

      // Restart manager to prove priorityTier & deadlineMillis survived protobuf serialization
      testKit.stop(mgr1)
      val mgr2 = testKit.spawn(
        EquipmentManager[WholeBatchInput[String], String](areaId, settings, verifier, clock = clock)
      )
      clockMs.addAndGet(50L)

      mgr2 ! PullBatchCommand(eq1, grouped = true, None, pullP.ref)
      val grouped = pullP.receiveMessage().fold(e => fail(e.toString), identity)
      grouped.grouped shouldBe true
      grouped.batches.map(_.processBatchId) shouldBe Vector(ProcessBatchId("pb-high-2"), ProcessBatchId("pb-mid-3"))
      grouped.batches.map(b => (b.workOrderId, b.lotId)) shouldBe Vector((wo2, lot2), (wo1, lot1))

      // Remaining batch pb-low-1 is pulled next
      mgr2 ! PullBatchCommand(eq1, grouped = true, None, pullP.ref)
      val single = pullP.receiveMessage().fold(e => fail(e.toString), identity)
      single.grouped shouldBe false
      single.batches.map(_.processBatchId) shouldBe Vector(ProcessBatchId("pb-low-1"))
    }
  }
}

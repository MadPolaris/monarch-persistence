package net.imadz.monarch.persistence.equipment

import akka.actor.testkit.typed.scaladsl.ScalaTestWithActorTestKit
import akka.persistence.testkit.scaladsl.EventSourcedBehaviorTestKit
import com.typesafe.config.ConfigFactory
import net.imadz.monarch.domain._
import net.imadz.monarch.persistence.controlplane.ControlActorContext
import net.imadz.monarch.persistence.custody.{CustodyLocationRef, CustodyPoolRejectCodes, CustodyReservationId}
import net.imadz.monarch.persistence.equipment.EquipmentHostCommand._
import net.imadz.monarch.persistence.equipment.EquipmentManagerCommand._
import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpecLike

import java.nio.charset.StandardCharsets.UTF_8
import java.time.Instant
import java.util.UUID
import java.util.concurrent.atomic.AtomicLong
import scala.concurrent.Future
import scala.concurrent.duration._

/** Boundary and compound-guard unmasking tests for Wave 2b4 Glue 1 (`W2b4-04`):
  *   - Direct package-private `EquipmentHostHandoffValidator.validate` probes (`R-36` compound blank-ID unmasking,
  *     `activeTask = None`, left/right lease-expiry boundary isolation, trim preservation)
  *   - `EquipmentHost.PrepareCommand` negative (`-1L`) itemCount boundaries & non-`BatchInputShape` `None` propagation
  *   - `EquipmentManager.RegisterBatchCommand` clock boundary (`-1L` fail-closed vs `0L` valid) and `deadlineMillis =
  *     Some(0L)` admission & ranking precedence
  */
final class EquipmentCustodyHandoffHardeningSpec
    extends ScalaTestWithActorTestKit(
      ConfigFactory
        .parseString("akka.actor.allow-java-serialization = off")
        .withFallback(EventSourcedBehaviorTestKit.config)
        .withFallback(ConfigFactory.parseResources("equipment-reference.conf"))
        .withFallback(ConfigFactory.load())
    )
    with AnyWordSpecLike
    with Matchers {

  private val baseEpochMs: Long = 1798600000000L
  private val codecSettings: PayloadCodecSettings =
    PayloadCodecSettings.create(4096).fold(e => fail(s"Invalid codecSettings: $e"), identity)

  private val (signer, pubEntry) =
    JcaAsymmetricProof.generateEcdsaP256("cp-harden", "k1").fold(e => fail(s"Keygen failed: $e"), identity)
  private val verifier = new KeyRingProofVerifier("cp-harden", Vector(pubEntry))

  private val wo1 = WorkOrderId("wo-harden-1")
  private val lot1 = LotId("lot-harden-1")
  private val origLot1 = OriginalLotId("orig-harden-1")
  private val node1 = NodeId("node-harden-1")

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
      Right(
        s"${value.whole}|${m.batchId.value}|${m.originalLotId.value}|${m.lotId.value}|${m.itemCount}|${m.totalAmountMinor}"
          .getBytes(UTF_8)
      )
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
    override def prepare(input: In): Future[Either[RejectCode, Unit]] = Future.successful(Right(()))
    override def start(input: In, report: Report): Future[Either[RejectCode, Option[ExternalTicketRef]]] =
      Future.successful(Right(Some(ExternalTicketRef("ext-harden-1"))))
    override def pause(): Future[Either[RejectCode, Unit]] = Future.successful(Right(()))
    override def resume(): Future[Either[RejectCode, Unit]] = Future.successful(Right(()))
    override def gracefulStop(): Future[Either[RejectCode, Unit]] = Future.successful(Right(()))
    override def abort(): Future[Either[RejectCode, Unit]] = Future.successful(Right(()))
    override def onPassivate(): Future[Either[RejectCode, Unit]] = Future.successful(Right(()))
    override def onRecoveryCompleted(ctx: RecoveryContext[In]): Future[Either[RejectCode, Unit]] =
      Future.successful(Right(()))
  }

  private def uid(prefix: String): String = s"$prefix-${UUID.randomUUID().toString.take(8)}"

  private def hostSettings: EquipmentHostSettings =
    EquipmentHostSettings
      .create(codecSettings, 5.minutes, 5.minutes, 50.millis, 1, None, 50, 2, requireCustodyReservation = true)
      .fold(e => fail(e.toString), identity)

  private def managerSettings: EquipmentManagerSettings = {
    val cap = Capacity.create(200L, 20000L, 60L, 4).fold(e => fail(e.toString), identity)
    EquipmentManagerSettings
      .create(cap, GroupingPolicy.WithinWorkOrder(), 1, 2.seconds, 500.millis, 50, 2)
      .fold(e => fail(e.toString), identity)
  }

  private def mintLotToken(areaId: AreaId, now: Instant): FencingToken =
    ControlPlaneLedger()
      .issueToken(LotTokenScope(wo1, lot1, Some(areaId)), now.plusSeconds(600L), signer, now)
      .fold(e => fail(e.toString), _.token)

  private def makeReg(
      areaId: AreaId,
      pbId: String,
      items: Long = 10L
  ): AreaBatchRegistration[WholeBatchInput[String]] = {
    val pid = ProcessBatchId(pbId)
    val manifest = BatchManifest(pid, origLot1, lot1, items, items * 100L, Vector.empty)
    val input = WholeBatchInput(s"payload-$pbId", manifest)
    val pb = ProcessBatch[WholeBatchInput[String], String](pid, wo1, origLot1, lot1, areaId, input)
    AreaBatchRegistration(pb, 512L, GroupKey("grp-harden"))
  }

  "EquipmentHostHandoffValidator" should {
    "unmask compound blank IDs, absent activeTask, and independent nowMillis vs event.atMillis lease expiry" in {
      val eqId = EquipmentId("eq-val-1")
      val pbId = ProcessBatchId("pb-val-1")
      val eabId = EquipmentAreaBatchId("eab-val-1")
      val resId = CustodyReservationId("res-val-1")
      val dest = CustodyLocationRef("custody:pool-1:slot-1")
      val frozen = EncodedPayload.fromBytes("val.codec", 1, "x".getBytes(UTF_8))
      val gens = TokenGenerations(1L, 1L, 1L, 1L)
      val activeTask = HostActiveTaskContext(
        workOrderId = wo1,
        lotId = lot1,
        processBatchId = pbId,
        nodeId = node1,
        equipmentAreaBatchId = eabId,
        startGen = gens,
        frozenPayload = frozen,
        itemCount = Some(10L)
      )
      val depEvent = MaterialDeparted(eqId, eabId, 1L, needsPostConditioning = false, atMillis = 1000L)
      val validProof =
        CustodyHandoffProof.ReservedDestination(resId, dest, pbId, eabId, leaseExpiresAtMillis = 2000L)

      // Exact boundary: both nowMillis and event.atMillis strictly < leaseExpiresAtMillis (1999 < 2000) -> accepted
      EquipmentHostHandoffValidator.validate(
        requireReservation = true,
        proofOpt = Some(validProof),
        event = depEvent.copy(atMillis = 1999L),
        activeTask = Some(activeTask),
        nowMillis = 1999L
      ) shouldBe Right(Some(MaterialDepartedHandoffRecord.ReservedDestinationRecord(resId, dest)))

      // Left operand isolated: nowMillis == leaseExpiresAtMillis while event.atMillis < leaseExpiresAtMillis
      EquipmentHostHandoffValidator.validate(
        requireReservation = true,
        proofOpt = Some(validProof),
        event = depEvent.copy(atMillis = 1000L),
        activeTask = Some(activeTask),
        nowMillis = 2000L
      ) shouldBe Left(CoreRejectCodes.harmless(EquipmentHostRejectCodes.ReservationExpired))

      // Right operand isolated: event.atMillis == leaseExpiresAtMillis while nowMillis < leaseExpiresAtMillis
      EquipmentHostHandoffValidator.validate(
        requireReservation = true,
        proofOpt = Some(validProof),
        event = depEvent.copy(atMillis = 2000L),
        activeTask = Some(activeTask),
        nowMillis = 1000L
      ) shouldBe Left(CoreRejectCodes.harmless(EquipmentHostRejectCodes.ReservationExpired))

      // Isolated blank reservationId (destinationRef valid) -> UNLOAD_RESERVATION_REQUIRED (kills || -> &&)
      EquipmentHostHandoffValidator.validate(
        requireReservation = true,
        proofOpt = Some(validProof.copy(reservationId = CustodyReservationId("   "))),
        event = depEvent,
        activeTask = Some(activeTask),
        nowMillis = 1000L
      ) shouldBe Left(CoreRejectCodes.harmless(EquipmentHostRejectCodes.UnloadReservationRequired))

      // Isolated blank destinationRef (reservationId valid) -> UNLOAD_RESERVATION_REQUIRED (kills || -> &&)
      EquipmentHostHandoffValidator.validate(
        requireReservation = true,
        proofOpt = Some(validProof.copy(destinationRef = CustodyLocationRef("   "))),
        event = depEvent,
        activeTask = Some(activeTask),
        nowMillis = 1000L
      ) shouldBe Left(CoreRejectCodes.harmless(EquipmentHostRejectCodes.UnloadReservationRequired))

      // activeTask = None -> RESERVATION_MISMATCH
      EquipmentHostHandoffValidator.validate(
        requireReservation = true,
        proofOpt = Some(validProof),
        event = depEvent,
        activeTask = None,
        nowMillis = 1000L
      ) shouldBe Left(CoreRejectCodes.harmless(EquipmentHostRejectCodes.ReservationMismatch))

      // R-36 same-value blank processBatchId unmasking (res.processBatchId == task.processBatchId == "   ")
      val blankPb = ProcessBatchId("   ")
      EquipmentHostHandoffValidator.validate(
        requireReservation = true,
        proofOpt = Some(validProof.copy(processBatchId = blankPb)),
        event = depEvent,
        activeTask = Some(activeTask.copy(processBatchId = blankPb)),
        nowMillis = 1000L
      ) shouldBe Left(CoreRejectCodes.harmless(EquipmentHostRejectCodes.ReservationMismatch))

      // R-36 same-value blank equipmentAreaBatchId unmasking (res.equipmentAreaBatchId == event.areaBatchId == "   ")
      val blankEab = EquipmentAreaBatchId("   ")
      EquipmentHostHandoffValidator.validate(
        requireReservation = true,
        proofOpt = Some(validProof.copy(equipmentAreaBatchId = blankEab)),
        event = depEvent.copy(areaBatchId = blankEab),
        activeTask = Some(activeTask.copy(equipmentAreaBatchId = blankEab)),
        nowMillis = 1000L
      ) shouldBe Left(CoreRejectCodes.harmless(EquipmentHostRejectCodes.ReservationMismatch))

      // TerminalVerifiedExit preserves trimmed fields with Some and None exitRef
      val paddedActor = ControlActorContext("  op-1  ", ControlPlaneRole.ControlOperator, "  final-exit  ")
      EquipmentHostHandoffValidator.validate(
        requireReservation = true,
        proofOpt = Some(CustodyHandoffProof.TerminalVerifiedExit(paddedActor, exitRef = Some("  doc-7  "))),
        event = depEvent,
        activeTask = Some(activeTask),
        nowMillis = 1000L
      ) shouldBe Right(
        Some(MaterialDepartedHandoffRecord.TerminalVerifiedExitRecord("op-1", "final-exit", Some("doc-7")))
      )

      EquipmentHostHandoffValidator.validate(
        requireReservation = true,
        proofOpt = Some(CustodyHandoffProof.TerminalVerifiedExit(paddedActor, exitRef = None)),
        event = depEvent,
        activeTask = Some(activeTask),
        nowMillis = 1000L
      ) shouldBe Right(Some(MaterialDepartedHandoffRecord.TerminalVerifiedExitRecord("op-1", "final-exit", None)))
    }
  }

  "EquipmentHost PrepareCommand itemCount boundaries" should {
    "reject negative explicit/manifest itemCount (-1L), accept lower boundary 1L, and keep activeItemCount = None on non-BatchInputShape" in {
      val clock = () => Instant.ofEpochMilli(baseEpochMs)
      val areaId = AreaId(uid("area-prep-bnd"))
      val eqW = EquipmentId(uid("eq-prep-whole"))
      val eqS = EquipmentId(uid("eq-prep-str"))
      val pbId = ProcessBatchId("pb-prep-bnd")
      val eabId = EquipmentAreaBatchId("eab-prep-bnd")
      val tok = mintLotToken(areaId, clock())

      val wholeHost = testKit.spawn(
        EquipmentHost[WholeBatchInput[String], String](
          eqW,
          areaId,
          new SimpleBehavior[WholeBatchInput[String]](),
          new WholeBatchPayloadCodec("harden.whole.in"),
          new StringPayloadCodec("harden.whole.fb"),
          verifier,
          hostSettings,
          clock = clock
        )
      )
      val rp = testKit.createTestProbe[HostCommandReply]()

      val posManifest = BatchManifest(pbId, origLot1, lot1, 1L, 100L, Vector.empty)
      wholeHost ! PrepareCommand(
        wo1,
        lot1,
        pbId,
        node1,
        eabId,
        WholeBatchInput("zero-explicit", posManifest),
        tok,
        rp.ref,
        itemCount = Some(0L)
      )
      rp.receiveMessage() shouldBe HostCommandReply.Rejected(
        CoreRejectCodes.harmless(CoreRejectCodes.EmptyProcessBatch),
        EquipmentState.Idle
      )

      wholeHost ! PrepareCommand(
        wo1,
        lot1,
        pbId,
        node1,
        eabId,
        WholeBatchInput("valid-1", posManifest),
        tok,
        rp.ref,
        itemCount = Some(-1L)
      )
      rp.receiveMessage() shouldBe HostCommandReply.Rejected(
        CoreRejectCodes.harmless(CoreRejectCodes.EmptyProcessBatch),
        EquipmentState.Idle
      )

      val zeroManifest = BatchManifest(pbId, origLot1, lot1, 0L, 100L, Vector.empty)
      wholeHost ! PrepareCommand(
        wo1,
        lot1,
        pbId,
        node1,
        eabId,
        WholeBatchInput("zero-manifest", zeroManifest),
        tok,
        rp.ref,
        itemCount = None
      )
      rp.receiveMessage() shouldBe HostCommandReply.Rejected(
        CoreRejectCodes.harmless(CoreRejectCodes.EmptyProcessBatch),
        EquipmentState.Idle
      )

      val negManifest = BatchManifest(pbId, origLot1, lot1, -1L, 100L, Vector.empty)
      wholeHost ! PrepareCommand(
        wo1,
        lot1,
        pbId,
        node1,
        eabId,
        WholeBatchInput("neg-manifest", negManifest),
        tok,
        rp.ref,
        itemCount = None
      )
      rp.receiveMessage() shouldBe HostCommandReply.Rejected(
        CoreRejectCodes.harmless(CoreRejectCodes.EmptyProcessBatch),
        EquipmentState.Idle
      )

      // Valid lower boundary itemCount = 1L
      wholeHost ! PrepareCommand(
        wo1,
        lot1,
        pbId,
        node1,
        eabId,
        WholeBatchInput("valid-1", posManifest),
        tok,
        rp.ref,
        itemCount = Some(1L)
      )
      rp.receiveMessage() shouldBe HostCommandReply.TransitionCompleted(EquipmentState.Ready)
      val wp = testKit.createTestProbe[EquipmentHostView]()
      wholeHost ! GetHostSnapshot(wp.ref)
      wp.receiveMessage().activeItemCount shouldBe Some(1L)

      // Non-BatchInputShape host with itemCount = None preserves activeItemCount == None in Ready and Running
      val strHost = testKit.spawn(
        EquipmentHost[String, String](
          eqS,
          areaId,
          new SimpleBehavior[String](),
          new StringPayloadCodec("harden.str.in"),
          new StringPayloadCodec("harden.str.fb"),
          verifier,
          hostSettings,
          clock = clock
        )
      )
      strHost ! PrepareCommand(wo1, lot1, pbId, node1, eabId, "plain-payload", tok, rp.ref, itemCount = Some(0L))
      rp.receiveMessage() shouldBe HostCommandReply.Rejected(
        CoreRejectCodes.harmless(CoreRejectCodes.EmptyProcessBatch),
        EquipmentState.Idle
      )

      strHost ! PrepareCommand(wo1, lot1, pbId, node1, eabId, "plain-payload", tok, rp.ref, itemCount = None)
      rp.receiveMessage() shouldBe HostCommandReply.TransitionCompleted(EquipmentState.Ready)
      strHost ! GetHostSnapshot(wp.ref)
      wp.receiveMessage().activeItemCount shouldBe None

      strHost ! StartCommand(tok, rp.ref)
      rp.receiveMessage() shouldBe HostCommandReply.TransitionCompleted(EquipmentState.Running)
      strHost ! GetHostSnapshot(wp.ref)
      wp.receiveMessage().activeItemCount shouldBe None
    }
  }

  "EquipmentManager RegisterBatchCommand timestamp and deadline boundaries" should {
    "fail closed on negative clock (-1L), accept epoch 0L, and accept/rank deadlineMillis = Some(0L) ahead of None" in {
      val clockMs = new AtomicLong(-1L)
      val clock = () => Instant.ofEpochMilli(clockMs.get())
      val areaId = AreaId(uid("area-mgr-bnd"))
      val eq1 = EquipmentId("eq-mgr-bnd-1")
      val mgr = testKit.spawn(
        EquipmentManager[WholeBatchInput[String], String](areaId, managerSettings, verifier, clock = clock)
      )
      val regP = testKit.createTestProbe[Either[RejectCode, EquipmentManagerView]]()
      val pullP = testKit.createTestProbe[Either[RejectCode, AreaPullResult]]()
      val snapP = testKit.createTestProbe[EquipmentManagerView]()

      // Negative clock (-1L) must reject fail-closed BEFORE persisting AreaBatchRegistered
      mgr ! RegisterBatchCommand(makeReg(areaId, "pb-neg-clock"), eq1, regP.ref)
      regP.receiveMessage() shouldBe Left(CoreRejectCodes.harmless(CustodyPoolRejectCodes.ComparatorInvalidTimestamp))
      mgr ! GetManagerSnapshot(snapP.ref)
      val afterReject = snapP.receiveMessage()
      afterReject.queuedCount shouldBe 0
      afterReject.usedItems shouldBe 0L

      // Valid lower-boundary clock = 0L accepts registration without deadline
      clockMs.set(0L)
      mgr ! RegisterBatchCommand(
        makeReg(areaId, "pb-no-dl-t0"),
        eq1,
        regP.ref,
        priorityTier = 1L,
        deadlineMillis = None
      )
      regP.receiveMessage().fold(e => fail(e.toString), _.queuedCount) shouldBe 1

      // Valid lower-boundary deadlineMillis = Some(0L) registered later at t = 10L beats earlier None deadline
      clockMs.set(10L)
      mgr ! RegisterBatchCommand(
        makeReg(areaId, "pb-dl-zero"),
        eq1,
        regP.ref,
        priorityTier = 1L,
        deadlineMillis = Some(0L)
      )
      regP.receiveMessage().fold(e => fail(e.toString), _.queuedCount) shouldBe 2

      mgr ! PullBatchCommand(eq1, grouped = false, customBuilder = None, replyTo = pullP.ref)
      val first = pullP.receiveMessage().fold(e => fail(e.toString), identity)
      first.batches.map(_.processBatchId) shouldBe Vector(ProcessBatchId("pb-dl-zero"))

      mgr ! PullBatchCommand(eq1, grouped = false, customBuilder = None, replyTo = pullP.ref)
      val second = pullP.receiveMessage().fold(e => fail(e.toString), identity)
      second.batches.map(_.processBatchId) shouldBe Vector(ProcessBatchId("pb-no-dl-t0"))
    }
  }

  "EquipmentManagerView and EquipmentManagerState.toView" should {
    "default fanoutHookActive to false and enforce the exact 2x2 safeForPatch truth table" in {
      val areaId = AreaId("area-view-hardening")
      val cap = managerSettings.capacity

      val defaultView = EquipmentManagerView(
        areaId = areaId,
        capacity = cap,
        admissionMode = AreaAdmissionMode.Open,
        occupancyMode = AreaOccupancyMode.Empty,
        genSyncPhase = AreaGenSyncPhase.Idle,
        usedItems = 0L,
        usedBytes = 0L,
        queuedItems = 0L,
        inFlightItems = 0L,
        queuedCount = 0,
        inFlightCount = 0,
        heldVerificationCount = 0,
        waitRatePct = 0,
        authoritativeGenerations = AuthoritativeGenerations(),
        pendingFanoutHosts = Set.empty
      )
      defaultView.fanoutHookActive shouldBe false

      // 2x2 safeForPatch truth table: maintenanceMode == Draining && usedItems == 0L
      defaultView.copy(maintenanceMode = AreaMaintenanceMode.Draining, usedItems = 0L).safeForPatch shouldBe true
      defaultView.copy(maintenanceMode = AreaMaintenanceMode.Normal, usedItems = 0L).safeForPatch shouldBe false
      defaultView.copy(maintenanceMode = AreaMaintenanceMode.Draining, usedItems = 1L).safeForPatch shouldBe false
      defaultView.copy(maintenanceMode = AreaMaintenanceMode.Normal, usedItems = 1L).safeForPatch shouldBe false

      // EquipmentManagerState.toView default fanoutHookActive = false vs explicit true
      val emptyState = EquipmentManagerState.empty(areaId)
      val stateDefaultView = emptyState.toView(cap, AreaAdmissionMode.Open)
      stateDefaultView.fanoutHookActive shouldBe false
      stateDefaultView.safeForPatch shouldBe false

      val stateActiveHookView = emptyState.toView(cap, AreaAdmissionMode.Open, fanoutHookActive = true)
      stateActiveHookView.fanoutHookActive shouldBe true
    }
  }
}

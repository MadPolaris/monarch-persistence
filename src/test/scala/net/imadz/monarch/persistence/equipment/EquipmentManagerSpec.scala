package net.imadz.monarch.persistence.equipment

import akka.actor.testkit.typed.scaladsl.ScalaTestWithActorTestKit
import akka.actor.typed.ActorRef
import com.typesafe.config.ConfigFactory
import net.imadz.monarch.domain._
import net.imadz.monarch.persistence.equipment.EquipmentManagerCommand._
import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpecLike

import java.nio.charset.StandardCharsets.UTF_8
import java.time.Instant
import java.util.UUID
import java.util.concurrent.atomic.AtomicReference
import scala.concurrent.Future
import scala.concurrent.duration._

class EquipmentManagerSpec
    extends ScalaTestWithActorTestKit(
      ConfigFactory
        .parseString("akka.actor.allow-java-serialization = off")
        .withFallback(akka.persistence.testkit.scaladsl.EventSourcedBehaviorTestKit.config)
        .withFallback(ConfigFactory.parseResources("equipment-reference.conf"))
    )
    with AnyWordSpecLike
    with Matchers
    with org.scalatest.concurrent.Eventually {

  private val baseTime = Instant.parse("2026-12-23T09:00:00Z")
  private val wo1      = WorkOrderId("wo-1")
  private val wo2      = WorkOrderId("wo-2")
  private val lot1     = LotId("lot-1")
  private val lot2     = LotId("lot-2")
  private val origLot1 = OriginalLotId("orig-lot-1")
  private val origLot2 = OriginalLotId("orig-lot-2")
  private val node1    = NodeId("node-1")
  private val eq1      = EquipmentId("eq-1")
  private val eq2      = EquipmentId("eq-2")

  private val (signer, pubEntry) = JcaAsymmetricProof.generateEcdsaP256("cp-mgr", "k1").toOption.get
  private val verifier           = new KeyRingProofVerifier("cp-mgr", Vector(pubEntry))

  private def uniqueArea(prefix: String): AreaId =
    AreaId(s"$prefix-${UUID.randomUUID().toString.take(8)}")

  private def makeSettings(
      maxItems: Long = 100L,
      maxBytes: Long = 10000L,
      maxBatchItems: Long = 60L,
      maxConcurrent: Int = 2,
      grouping: GroupingPolicy = GroupingPolicy.WithinWorkOrder(),
      maxRedispatches: Int = 1
  ): EquipmentManagerSettings = {
    val cap = Capacity.create(maxItems, maxBytes, maxBatchItems, maxConcurrent).toOption.get
    EquipmentManagerSettings
      .create(
        capacity = cap,
        groupingPolicy = grouping,
        maxInAreaRedispatches = maxRedispatches,
        hostGenAckTimeout = 2.seconds,
        hostGenRetryInterval = 200.millis,
        snapshotEvery = 10,
        keepNSnapshots = 2
      )
      .toOption
      .get
  }

  private def makeReg(
      areaId: AreaId,
      pbId: String,
      wo: WorkOrderId = wo1,
      lot: LotId = lot1,
      origLot: OriginalLotId = origLot1,
      items: Long = 20L,
      bytes: Long = 1000L,
      groupKey: String = "g-1"
  ): AreaBatchRegistration[WholeBatchInput[String]] = {
    val pid      = ProcessBatchId(pbId)
    val manifest = BatchManifest(pid, origLot, lot, items, items * 10L, Vector.empty)
    val input    = WholeBatchInput(s"payload-$pbId", manifest)
    val pb       = ProcessBatch[WholeBatchInput[String], String](pid, wo, origLot, lot, areaId, input)
    AreaBatchRegistration(pb, bytes, GroupKey(groupKey))
  }

  private def register(
      mgr: ActorRef[EquipmentManagerCommand[WholeBatchInput[String], String]],
      reg: AreaBatchRegistration[WholeBatchInput[String]],
      eq: EquipmentId = eq1
  ): Either[RejectCode, EquipmentManagerView] = {
    val p = testKit.createTestProbe[Either[RejectCode, EquipmentManagerView]]()
    mgr ! RegisterBatchCommand(reg, eq, p.ref)
    p.receiveMessage()
  }

  private def unregister(
      mgr: ActorRef[EquipmentManagerCommand[WholeBatchInput[String], String]],
      pbId: ProcessBatchId
  ): Either[RejectCode, EquipmentManagerView] = {
    val p = testKit.createTestProbe[Either[RejectCode, EquipmentManagerView]]()
    mgr ! UnregisterBatchCommand(pbId, p.ref)
    p.receiveMessage()
  }

  private def pull(
      mgr: ActorRef[EquipmentManagerCommand[WholeBatchInput[String], String]],
      eq: EquipmentId,
      grouped: Boolean = false,
      custom: Option[Vector[ManagerQueuedEntry] => Either[RejectCode, Vector[PulledBatchDescriptor]]] = None
  ): Either[RejectCode, AreaPullResult] = {
    val p = testKit.createTestProbe[Either[RejectCode, AreaPullResult]]()
    mgr ! PullBatchCommand(eq, grouped, custom, p.ref)
    p.receiveMessage()
  }

  private def prepareFailed(
      mgr: ActorRef[EquipmentManagerCommand[WholeBatchInput[String], String]],
      eabId: EquipmentAreaBatchId,
      code: RejectCode
  ): Either[RejectCode, PrepareFailureAction] = {
    val p = testKit.createTestProbe[Either[RejectCode, PrepareFailureAction]]()
    mgr ! AccountPrepareFailedCommand(eabId, code, p.ref)
    p.receiveMessage()
  }

  private def releaseCap(
      mgr: ActorRef[EquipmentManagerCommand[WholeBatchInput[String], String]],
      eabId: EquipmentAreaBatchId,
      reconcileUnstarted: Boolean
  ): Either[RejectCode, EquipmentManagerView] = {
    val p = testKit.createTestProbe[Either[RejectCode, EquipmentManagerView]]()
    mgr ! ReleaseCapacityCommand(eabId, reconcileUnstarted, p.ref)
    p.receiveMessage()
  }

  private def snapshotOf(
      mgr: ActorRef[EquipmentManagerCommand[WholeBatchInput[String], String]]
  ): EquipmentManagerView = {
    val p = testKit.createTestProbe[EquipmentManagerView]()
    mgr ! GetManagerSnapshot(p.ref)
    p.receiveMessage()
  }

  "EquipmentManagerSettings (parameterized blanks, zero hardcoded defaults)" should {
    "reject invalid grouping, retries, durations, and snapshot settings fail-closed" in {
      val cap = Capacity.create(100L, 10000L, 50L, 2).toOption.get
      EquipmentManagerSettings.create(cap, GroupingPolicy.WithinWorkOrder(minGroupItems = 0L), 1, 1.second, 100.millis, 10, 2) shouldBe
        Left(RejectCode(RejectDisposition.Harmless, s"${CoreRejectCodes.InvalidGroupingPolicy}:minGroupItems=0"))
      EquipmentManagerSettings.create(cap, GroupingPolicy.WithinWorkOrder(minGroupItems = 50L), 0, 1.second, 100.millis, 10, 2)
        .toOption
        .get
        .groupingPolicy
        .minGroupItems shouldBe 50L
      EquipmentManagerSettings.create(cap, GroupingPolicy.WithinWorkOrder(minGroupItems = 51L), 1, 1.second, 100.millis, 10, 2) shouldBe
        Left(RejectCode(RejectDisposition.Harmless, s"${CoreRejectCodes.InvalidGroupingPolicy}:minGroupItems=51"))
      EquipmentManagerSettings.create(cap, GroupingPolicy.WithinWorkOrder(), -1, 1.second, 100.millis, 10, 2) shouldBe
        Left(RejectCode(RejectDisposition.Harmless, s"${EquipmentManagerRejectCodes.InvalidManagerSettings}:maxInAreaRedispatches"))
      EquipmentManagerSettings.create(cap, GroupingPolicy.WithinWorkOrder(), 0, 0.millis, 100.millis, 10, 2) shouldBe
        Left(RejectCode(RejectDisposition.Harmless, s"${EquipmentManagerRejectCodes.InvalidManagerSettings}:hostGenAckTimeout"))
      EquipmentManagerSettings.create(cap, GroupingPolicy.WithinWorkOrder(), 0, 1.second, 0.millis, 10, 2) shouldBe
        Left(RejectCode(RejectDisposition.Harmless, s"${EquipmentManagerRejectCodes.InvalidManagerSettings}:hostGenRetryInterval"))
      EquipmentManagerSettings.create(cap, GroupingPolicy.WithinWorkOrder(), 0, 1.second, 100.millis, 0, 2) shouldBe
        Left(RejectCode(RejectDisposition.Harmless, s"${EquipmentManagerRejectCodes.InvalidManagerSettings}:snapshotEvery"))
      EquipmentManagerSettings.create(cap, GroupingPolicy.WithinWorkOrder(), 0, 1.second, 100.millis, 10, 0) shouldBe
        Left(RejectCode(RejectDisposition.Harmless, s"${EquipmentManagerRejectCodes.InvalidManagerSettings}:keepNSnapshots"))
    }
  }

  "W2a2-T1 EquipmentManager Gate-1, atomic deduct, unregister, GroupingPolicy, and Gate-2 3-way capacity accounting" should {
    // @spec: AREA_EXCLUDED, EM_UNREG_NOT_FOUND, EM_UNREG_TO_EMPTY, EM_UNREG_KEEP_MODE
    "enforce Gate-1 before deduction, ExcludedAwaitingSync admission block, and exact unregister refund" in {
      val areaId = uniqueArea("area-gate1")
      val gate1 = new PreAdmissionValidator[WholeBatchInput[String]] {
        override def validate(input: WholeBatchInput[String], a: AreaId, eq: EquipmentId): Either[RejectCode, Unit] =
          if (input.whole == "payload-reject") Left(CoreRejectCodes.harmless(CoreRejectCodes.PreAdmissionRejected))
          else Right(())
      }
      val mgr = testKit.spawn(
        EquipmentManager[WholeBatchInput[String], String](
          areaId = areaId,
          settings = makeSettings(maxItems = 50L, maxBytes = 2000L, maxBatchItems = 30L),
          proofVerifier = verifier,
          preAdmissionValidator = Some(gate1),
          initialExcludedAwaitingSync = true,
          clock = () => baseTime
        )
      )

      // Excluded area blocks registration with 0 capacity deducted
      register(mgr, makeReg(areaId, "pb-ex")) shouldBe
        Left(RejectCode(RejectDisposition.Harmless, CoreRejectCodes.AreaExcludedAwaitingSync))
      snapshotOf(mgr).usedItems shouldBe 0L

      // Sync GEN|v1 (0 active hosts -> immediate Open)
      val genCmd = ControlPlaneLedger()
        .initiateRotation(RotationScope.AreaScope(areaId), Set(areaId), signer, baseTime, proofExpiresAt = Some(baseTime.plusSeconds(60)))
        .toOption
        .get
        .command
      val syncProbe = testKit.createTestProbe[Either[RejectCode, AreaGenerationUpdateAck]]()
      mgr ! SyncAreaGenerationCommand(genCmd, syncProbe.ref)
      syncProbe.receiveMessage() shouldBe
        Right(AreaGenerationUpdateAck(areaId, RotationScope.AreaScope(areaId), 2L, AuthoritativeGenerations(areas = Map(areaId -> 2L))))

      // Gate-1 failure leaves 0 capacity occupied, 0 queued
      register(mgr, makeReg(areaId, "reject")) shouldBe
        Left(RejectCode(RejectDisposition.Harmless, CoreRejectCodes.PreAdmissionRejected))
      snapshotOf(mgr).usedItems shouldBe 0L
      snapshotOf(mgr).queuedCount shouldBe 0

      // Capacity & validation negatives
      register(mgr, makeReg(AreaId("wrong-area"), "pb-w")) shouldBe
        Left(RejectCode(RejectDisposition.Harmless, CoreRejectCodes.TokenScopeAreaMismatch))
      register(mgr, makeReg(areaId, "pb-zero", items = 0L)) shouldBe
        Left(RejectCode(RejectDisposition.Harmless, CoreRejectCodes.EmptyProcessBatch))
      register(mgr, makeReg(areaId, "pb-badbyte", items = 10L, bytes = 0L)) shouldBe
        Left(RejectCode(RejectDisposition.Harmless, s"${CoreRejectCodes.InvalidCapacity}:byteSize=0"))
      register(mgr, makeReg(areaId, "pb-bigbatch", items = 31L, bytes = 500L)) shouldBe
        Left(RejectCode(RejectDisposition.Harmless, CoreRejectCodes.AreaBatchItemLimitExceeded))

      // Admit 2 batches hitting exact maxBatchItems (30), maxItems (50), and maxBytes (2000) boundaries!
      val v1 = register(mgr, makeReg(areaId, "pb-1", items = 30L, bytes = 1200L)).toOption.get
      v1.occupancyMode shouldBe AreaOccupancyMode.QueuedOnly
      v1.usedItems shouldBe 30L
      v1.waitRatePct shouldBe 100

      // Duplicate & over-capacity rejections (1 over exact remaining capacity)
      register(mgr, makeReg(areaId, "pb-1", items = 10L, bytes = 100L)) shouldBe
        Left(RejectCode(RejectDisposition.Harmless, s"${CoreRejectCodes.AreaRegistrationAlreadyExists}:pb-1"))
      register(mgr, makeReg(areaId, "pb-over-items", items = 21L, bytes = 100L)) shouldBe
        Left(RejectCode(RejectDisposition.Harmless, CoreRejectCodes.AreaCapacityExceeded))
      register(mgr, makeReg(areaId, "pb-over-bytes", items = 10L, bytes = 801L)) shouldBe
        Left(RejectCode(RejectDisposition.Harmless, CoreRejectCodes.AreaByteCapacityExceeded))

      val v2 = register(mgr, makeReg(areaId, "pb-2", items = 20L, bytes = 800L)).toOption.get
      v2.queuedCount shouldBe 2
      v2.usedItems shouldBe 50L
      v2.usedBytes shouldBe 2000L

      // Unregister missing -> AREA_REGISTRATION_NOT_FOUND
      unregister(mgr, ProcessBatchId("pb-missing")) shouldBe
        Left(RejectCode(RejectDisposition.Harmless, s"${CoreRejectCodes.AreaRegistrationNotFound}:pb-missing"))

      // Unregister pb-1 keeps QueuedOnly; unregister pb-2 transitions to Empty
      val afterU1 = unregister(mgr, ProcessBatchId("pb-1")).toOption.get
      afterU1.occupancyMode shouldBe AreaOccupancyMode.QueuedOnly
      afterU1.usedItems shouldBe 20L
      afterU1.usedBytes shouldBe 800L

      val afterU2 = unregister(mgr, ProcessBatchId("pb-2")).toOption.get
      afterU2.occupancyMode shouldBe AreaOccupancyMode.Empty
      afterU2.usedItems shouldBe 0L
      afterU2.usedBytes shouldBe 0L
      afterU2.waitRatePct shouldBe 0
    }

    // @spec: EM_PULL_EXCLUDED, EM_PULL_CONCURRENCY_MAX, EM_PULL_QUEUE_EMPTY, EM_PULL_LOT_MUTATED
    // @spec: EM_PULL_GROUPED_ACTIVE, EM_PULL_GROUPED_HELD, EM_PULL_SINGLE_ACTIVE, EM_PULL_SINGLE_HELD
    "enforce GroupingPolicy AcrossWorkOrdersByGroupKey without mutating lotId and respect concurrency and exclusion" in {
      val areaId = uniqueArea("area-group")
      val tickMs = new java.util.concurrent.atomic.AtomicLong(0L)
      val mgr = testKit.spawn(
        EquipmentManager[WholeBatchInput[String], String](
          areaId = areaId,
          settings = makeSettings(
            maxItems = 200L,
            maxBytes = 20000L,
            maxBatchItems = 50L,
            maxConcurrent = 3,
            grouping = GroupingPolicy.AcrossWorkOrdersByGroupKey()
          ),
          proofVerifier = verifier,
          clock = () => baseTime.plusMillis(tickMs.incrementAndGet())
        )
      )

      // Empty queue rejected
      pull(mgr, eq1, grouped = true) shouldBe
        Left(RejectCode(RejectDisposition.Harmless, CoreRejectCodes.AreaQueueEmpty))

      // Register cross-WO batches sharing groupKey "k-shared" (25 + 25 == 50 exact maxBatchItems; 3rd 10L overflows and stays queued!)
      register(mgr, makeReg(areaId, "pb-a", wo1, lot1, origLot1, items = 25L, bytes = 500L, groupKey = "k-shared")).toOption.get
      register(mgr, makeReg(areaId, "pb-b", wo2, lot2, origLot2, items = 25L, bytes = 600L, groupKey = "k-shared")).toOption.get
      register(mgr, makeReg(areaId, "pb-overflow", wo1, lot1, origLot1, items = 10L, bytes = 200L, groupKey = "k-shared")).toOption.get
      register(mgr, makeReg(areaId, "pb-c", wo1, lot1, origLot1, items = 10L, bytes = 200L, groupKey = "k-other")).toOption.get
      register(mgr, makeReg(areaId, "pb-d", wo2, lot2, origLot2, items = 10L, bytes = 200L, groupKey = "k-other")).toOption.get

      // Custom builder attempting to mutate ONLY workOrderId, ONLY lotId, ONLY originalLotId, or drop a batch is rejected fail-closed!
      val badWoOnly: Vector[ManagerQueuedEntry] => Either[RejectCode, Vector[PulledBatchDescriptor]] = cohort =>
        Right(cohort.zipWithIndex.map { case (e, idx) =>
          PulledBatchDescriptor(EquipmentAreaBatchId(s"b-$idx"), e.processBatchId, wo1, e.lotId, e.originalLotId, e.itemCount, e.amountMinor)
        })
      val badLotOnly: Vector[ManagerQueuedEntry] => Either[RejectCode, Vector[PulledBatchDescriptor]] = cohort =>
        Right(cohort.zipWithIndex.map { case (e, idx) =>
          PulledBatchDescriptor(EquipmentAreaBatchId(s"b-$idx"), e.processBatchId, e.workOrderId, lot1, e.originalLotId, e.itemCount, e.amountMinor)
        })
      val badOrigLotOnly: Vector[ManagerQueuedEntry] => Either[RejectCode, Vector[PulledBatchDescriptor]] = cohort =>
        Right(cohort.zipWithIndex.map { case (e, idx) =>
          PulledBatchDescriptor(EquipmentAreaBatchId(s"b-$idx"), e.processBatchId, e.workOrderId, e.lotId, origLot1, e.itemCount, e.amountMinor)
        })
      val droppedBatch: Vector[ManagerQueuedEntry] => Either[RejectCode, Vector[PulledBatchDescriptor]] = cohort =>
        Right(cohort.take(1).map { e =>
          PulledBatchDescriptor(EquipmentAreaBatchId("b-0"), e.processBatchId, e.workOrderId, e.lotId, e.originalLotId, e.itemCount, e.amountMinor)
        })
      pull(mgr, eq1, grouped = true, custom = Some(badWoOnly)) shouldBe
        Left(RejectCode(RejectDisposition.Harmless, CoreRejectCodes.CrossWorkOrderLotMergeForbidden))
      pull(mgr, eq1, grouped = true, custom = Some(badLotOnly)) shouldBe
        Left(RejectCode(RejectDisposition.Harmless, CoreRejectCodes.CrossWorkOrderLotMergeForbidden))
      pull(mgr, eq1, grouped = true, custom = Some(badOrigLotOnly)) shouldBe
        Left(RejectCode(RejectDisposition.Harmless, CoreRejectCodes.CrossWorkOrderLotMergeForbidden))
      pull(mgr, eq1, grouped = true, custom = Some(droppedBatch)) shouldBe
        Left(RejectCode(RejectDisposition.Harmless, CoreRejectCodes.CrossWorkOrderLotMergeForbidden))

      // Custom builder returning duplicate processBatchId (matching cohort.size) is rejected fail-closed
      val dupPbBuilder: Vector[ManagerQueuedEntry] => Either[RejectCode, Vector[PulledBatchDescriptor]] = cohort => {
        val h = cohort.head
        Right(
          Vector(
            PulledBatchDescriptor(EquipmentAreaBatchId("dup-1"), h.processBatchId, h.workOrderId, h.lotId, h.originalLotId, h.itemCount, h.amountMinor),
            PulledBatchDescriptor(EquipmentAreaBatchId("dup-2"), h.processBatchId, h.workOrderId, h.lotId, h.originalLotId, h.itemCount, h.amountMinor)
          )
        )
      }
      pull(mgr, eq1, grouped = true, custom = Some(dupPbBuilder)) shouldBe
        Left(RejectCode(RejectDisposition.Harmless, CoreRejectCodes.CrossWorkOrderLotMergeForbidden))

      // Custom builder returning distinct fabricated unknown processBatchIds is also rejected fail-closed
      val fabricatedBuilder: Vector[ManagerQueuedEntry] => Either[RejectCode, Vector[PulledBatchDescriptor]] = cohort =>
        Right(cohort.zipWithIndex.map { case (e, idx) =>
          PulledBatchDescriptor(
            EquipmentAreaBatchId(s"fab-$idx"),
            ProcessBatchId(s"pb-fabricated-$idx"),
            e.workOrderId,
            e.lotId,
            e.originalLotId,
            e.itemCount,
            e.amountMinor
          )
        })
      pull(mgr, eq1, grouped = true, custom = Some(fabricatedBuilder)) shouldBe
        Left(RejectCode(RejectDisposition.Harmless, CoreRejectCodes.CrossWorkOrderLotMergeForbidden))

      // Valid cross-WO grouped pull emits AreaGroupingLoaded preserving both wo1/lot1 and wo2/lot2 (leaving pb-overflow queued!)
      val g1 = pull(mgr, eq1, grouped = true).toOption.get
      g1.grouped shouldBe true
      g1.equipmentAreaBatchId shouldBe EquipmentAreaBatchId(s"eab-${areaId.value}-1")
      g1.batches.map(_.equipmentAreaBatchId) shouldBe
        Vector(EquipmentAreaBatchId(s"eab-${areaId.value}-1-1"), EquipmentAreaBatchId(s"eab-${areaId.value}-1-2"))
      g1.batches.map(b => (b.processBatchId, b.workOrderId, b.lotId)) shouldBe
        Vector((ProcessBatchId("pb-a"), wo1, lot1), (ProcessBatchId("pb-b"), wo2, lot2))
      snapshotOf(mgr).occupancyMode shouldBe AreaOccupancyMode.InFlightActive

      // Mark g1 as DangerousKeepAlive -> HeldForVerification, then pull single-remaining grouped (pb-overflow -> grouped=false) & grouped (pb-c, pb-d)
      prepareFailed(mgr, g1.equipmentAreaBatchId, CoreRejectCodes.dangerousKeepAlive("UNCERTAIN")).toOption.get shouldBe
        PrepareFailureAction.HoldForVerification(g1.equipmentAreaBatchId, 50L, 1100L)
      snapshotOf(mgr).occupancyMode shouldBe AreaOccupancyMode.HeldForVerification

      val s1 = pull(mgr, eq2, grouped = true).toOption.get
      s1.grouped shouldBe false
      s1.equipmentAreaBatchId shouldBe EquipmentAreaBatchId(s"eab-${areaId.value}-2")
      s1.batches.map(_.equipmentAreaBatchId) shouldBe Vector(s1.equipmentAreaBatchId)
      s1.batches.map(_.processBatchId) shouldBe Vector(ProcessBatchId("pb-overflow"))
      snapshotOf(mgr).occupancyMode shouldBe AreaOccupancyMode.HeldForVerification

      val g2 = pull(mgr, eq2, grouped = true).toOption.get
      g2.grouped shouldBe true
      g2.equipmentAreaBatchId shouldBe EquipmentAreaBatchId(s"eab-${areaId.value}-3")
      g2.batches.map(_.processBatchId) shouldBe Vector(ProcessBatchId("pb-c"), ProcessBatchId("pb-d"))
      snapshotOf(mgr).occupancyMode shouldBe AreaOccupancyMode.HeldForVerification

      // Max concurrent (3) reached
      register(mgr, makeReg(areaId, "pb-f", wo1, lot1, origLot1, items = 10L, bytes = 200L)).toOption.get
      pull(mgr, eq1, grouped = false) shouldBe
        Left(RejectCode(RejectDisposition.Harmless, CoreRejectCodes.AreaConcurrentBatchesExceeded))

      // Single pull from QueuedOnly -> InFlightActive on a fresh area + WithinWorkOrder grouping + Excluded pull guard
      val area2 = uniqueArea("area-single")
      val mgr2 = testKit.spawn(
        EquipmentManager[WholeBatchInput[String], String](area2, makeSettings(maxConcurrent = 2, maxBatchItems = 50L), verifier, clock = () => baseTime)
      )
      register(mgr2, makeReg(area2, "pb-w1a", wo1, lot1, origLot1, items = 10L, bytes = 200L)).toOption.get
      register(mgr2, makeReg(area2, "pb-w2a", wo2, lot2, origLot2, items = 10L, bytes = 200L)).toOption.get
      register(mgr2, makeReg(area2, "pb-w1b", wo1, lot1, origLot1, items = 15L, bytes = 200L)).toOption.get
      val withinGrouped = pull(mgr2, eq1, grouped = true).toOption.get
      withinGrouped.grouped shouldBe true
      withinGrouped.batches.map(_.processBatchId) shouldBe Vector(ProcessBatchId("pb-w1a"), ProcessBatchId("pb-w1b"))
      val pulled = pull(mgr2, eq2, grouped = false).toOption.get
      pulled.grouped shouldBe false
      pulled.batches.map(_.processBatchId) shouldBe Vector(ProcessBatchId("pb-w2a"))
      snapshotOf(mgr2).occupancyMode shouldBe AreaOccupancyMode.InFlightActive

      val markProbe = testKit.createTestProbe[EquipmentManagerView]()
      mgr2 ! MarkExcludedAwaitingSyncCommand(markProbe.ref)
      markProbe.receiveMessage().admissionMode shouldBe AreaAdmissionMode.ExcludedAwaitingSync
      pull(mgr2, eq1, grouped = false) shouldBe
        Left(RejectCode(RejectDisposition.Harmless, CoreRejectCodes.AreaExcludedAwaitingSync))
    }

    // @spec: EM_PREPFAIL_UNKNOWN, EM_PREPFAIL_REDISPATCH, EM_PREPFAIL_HOLD_VERIFY
    // @spec: EM_PREPFAIL_REL_TO_EMPTY, EM_PREPFAIL_REL_TO_QUEUE, EM_PREPFAIL_REL_MORE
    // @spec: EM_REL_UNKNOWN, EM_REL_NOT_HELD, EM_REL_NORMAL_EMPTY, EM_REL_NORMAL_QUEUED, EM_REL_NORMAL_MORE
    // @spec: EM_RECON_TO_EMPTY, EM_RECON_TO_QUEUED, EM_RECON_TO_INFLIGHT, EM_RECON_MORE_HELD
    "enforce Gate-2 3-way accounting, physical release of both normal and held batches, and ConfirmedNotStarted reconcile" in {
      val areaId = uniqueArea("area-gate2")
      val mgr = testKit.spawn(
        EquipmentManager[WholeBatchInput[String], String](
          areaId = areaId,
          settings = makeSettings(maxItems = 200L, maxBytes = 20000L, maxBatchItems = 50L, maxConcurrent = 4, maxRedispatches = 1),
          proofVerifier = verifier,
          clock = () => baseTime
        )
      )

      // Unknown batch rejections
      prepareFailed(mgr, EquipmentAreaBatchId("missing"), CoreRejectCodes.harmless("BAD")) shouldBe
        Left(RejectCode(RejectDisposition.Harmless, s"${CoreRejectCodes.AreaBatchNotInFlight}:missing"))
      releaseCap(mgr, EquipmentAreaBatchId("missing"), reconcileUnstarted = false) shouldBe
        Left(RejectCode(RejectDisposition.Harmless, s"${CoreRejectCodes.AreaBatchNotInFlight}:missing"))

      // 1) Retryable within limit -> RedispatchInArea (retains capacity); exhausted -> ReleaseAndReturnSameStep -> Empty
      register(mgr, makeReg(areaId, "pb-r1", items = 20L, bytes = 500L)).toOption.get
      val p1 = pull(mgr, eq1).toOption.get
      prepareFailed(mgr, p1.equipmentAreaBatchId, CoreRejectCodes.retryable("BUSY")) shouldBe
        Right(PrepareFailureAction.RedispatchInArea(attempt = 1, remainingAttempts = 0))
      snapshotOf(mgr).usedItems shouldBe 20L
      prepareFailed(mgr, p1.equipmentAreaBatchId, CoreRejectCodes.retryable("BUSY_AGAIN")) shouldBe
        Right(PrepareFailureAction.ReleaseAndReturnSameStep(20L, 500L, Vector(ProcessBatchId("pb-r1"))))
      snapshotOf(mgr).occupancyMode shouldBe AreaOccupancyMode.Empty
      snapshotOf(mgr).usedItems shouldBe 0L

      // 2) Harmless release with queued remaining -> QueuedOnly; and with more in-flight -> InFlightActive
      register(mgr, makeReg(areaId, "pb-h1", items = 15L, bytes = 300L)).toOption.get
      register(mgr, makeReg(areaId, "pb-h2", items = 15L, bytes = 300L)).toOption.get
      val ph1 = pull(mgr, eq1).toOption.get
      prepareFailed(mgr, ph1.equipmentAreaBatchId, CoreRejectCodes.harmless("BAD_PARAM")) shouldBe
        Right(PrepareFailureAction.ReleaseAndReturnSameStep(15L, 300L, Vector(ProcessBatchId("pb-h1"))))
      snapshotOf(mgr).occupancyMode shouldBe AreaOccupancyMode.QueuedOnly

      register(mgr, makeReg(areaId, "pb-h3", items = 10L, bytes = 200L)).toOption.get
      val ph2 = pull(mgr, eq1).toOption.get
      val ph3 = pull(mgr, eq2).toOption.get
      prepareFailed(mgr, ph2.equipmentAreaBatchId, CoreRejectCodes.harmless("BAD_PARAM")) shouldBe
        Right(PrepareFailureAction.ReleaseAndReturnSameStep(15L, 300L, Vector(ProcessBatchId("pb-h2"))))
      snapshotOf(mgr).occupancyMode shouldBe AreaOccupancyMode.InFlightActive

      // ReconcileUnstarted on non-held batch -> AREA_BATCH_NOT_HELD
      releaseCap(mgr, ph3.equipmentAreaBatchId, reconcileUnstarted = true) shouldBe
        Left(RejectCode(RejectDisposition.Harmless, s"${CoreRejectCodes.AreaBatchNotHeld}:${ph3.equipmentAreaBatchId.value}"))

      // Normal release transitions: more in-flight -> QueuedOnly -> Empty
      register(mgr, makeReg(areaId, "pb-n1", items = 10L, bytes = 200L)).toOption.get
      register(mgr, makeReg(areaId, "pb-n2", items = 10L, bytes = 200L)).toOption.get
      val pn1 = pull(mgr, eq1).toOption.get
      releaseCap(mgr, ph3.equipmentAreaBatchId, reconcileUnstarted = false).toOption.get.occupancyMode shouldBe
        AreaOccupancyMode.InFlightActive
      releaseCap(mgr, pn1.equipmentAreaBatchId, reconcileUnstarted = false).toOption.get.occupancyMode shouldBe
        AreaOccupancyMode.QueuedOnly
      val pn2 = pull(mgr, eq1).toOption.get
      releaseCap(mgr, pn2.equipmentAreaBatchId, reconcileUnstarted = false).toOption.get.occupancyMode shouldBe
        AreaOccupancyMode.Empty

      // 3) HeldForVerification exits:
      //    - More held remaining -> HeldForVerification
      //    - Last held with normal in-flight remaining -> InFlightActive
      //    - Physical release (reconcileUnstarted = false) after ConfirmedStoppedAwaitingUnload -> MaterialDeparted succeeds!
      //    - Last held with queued remaining -> QueuedOnly
      //    - Last held with nothing remaining -> Empty
      register(mgr, makeReg(areaId, "pb-d1", items = 10L, bytes = 100L)).toOption.get
      register(mgr, makeReg(areaId, "pb-d2", items = 10L, bytes = 100L)).toOption.get
      register(mgr, makeReg(areaId, "pb-d3", items = 10L, bytes = 100L)).toOption.get
      val pd1 = pull(mgr, eq1).toOption.get
      val pd2 = pull(mgr, eq2).toOption.get
      val pd3 = pull(mgr, eq1).toOption.get
      prepareFailed(mgr, pd1.equipmentAreaBatchId, CoreRejectCodes.dangerousKeepAlive("D1")).toOption.get
      prepareFailed(mgr, pd2.equipmentAreaBatchId, CoreRejectCodes.dangerousKeepAlive("D2")).toOption.get
      snapshotOf(mgr).heldVerificationCount shouldBe 2

      // HeldForVerification batch MUST reject subsequent AccountPrepareFailedCommand across all 3 dispositions (EM_PREPFAIL_UNKNOWN)
      val frozenBefore = snapshotOf(mgr)
      prepareFailed(mgr, pd1.equipmentAreaBatchId, CoreRejectCodes.harmless("BYPASS_HARMLESS")) shouldBe
        Left(RejectCode(RejectDisposition.Harmless, s"${CoreRejectCodes.AreaBatchNotInFlight}:${pd1.equipmentAreaBatchId.value}"))
      prepareFailed(mgr, pd1.equipmentAreaBatchId, CoreRejectCodes.retryable("BYPASS_RETRYABLE")) shouldBe
        Left(RejectCode(RejectDisposition.Harmless, s"${CoreRejectCodes.AreaBatchNotInFlight}:${pd1.equipmentAreaBatchId.value}"))
      prepareFailed(mgr, pd1.equipmentAreaBatchId, CoreRejectCodes.dangerousKeepAlive("BYPASS_DANGEROUS")) shouldBe
        Left(RejectCode(RejectDisposition.Harmless, s"${CoreRejectCodes.AreaBatchNotInFlight}:${pd1.equipmentAreaBatchId.value}"))
      val frozenAfter = snapshotOf(mgr)
      frozenAfter.usedItems shouldBe frozenBefore.usedItems
      frozenAfter.usedBytes shouldBe frozenBefore.usedBytes
      frozenAfter.heldVerificationCount shouldBe 2
      frozenAfter.occupancyMode shouldBe AreaOccupancyMode.HeldForVerification

      // Physical departure (reconcileUnstarted = false) cleanly releases pd1 even though heldForVerification = true (Fix #1!)
      val afterPhysHeld = releaseCap(mgr, pd1.equipmentAreaBatchId, reconcileUnstarted = false).toOption.get
      afterPhysHeld.heldVerificationCount shouldBe 1
      afterPhysHeld.occupancyMode shouldBe AreaOccupancyMode.HeldForVerification

      // ReconcileUnstarted releases last held pd2 while pd3 still normal in-flight -> InFlightActive
      val afterReconcileInFlight = releaseCap(mgr, pd2.equipmentAreaBatchId, reconcileUnstarted = true).toOption.get
      afterReconcileInFlight.heldVerificationCount shouldBe 0
      afterReconcileInFlight.occupancyMode shouldBe AreaOccupancyMode.InFlightActive
      releaseCap(mgr, pd3.equipmentAreaBatchId, reconcileUnstarted = false).toOption.get.occupancyMode shouldBe
        AreaOccupancyMode.Empty

      // ReconcileUnstarted -> QueuedOnly, then ReconcileUnstarted -> Empty
      register(mgr, makeReg(areaId, "pb-q1", items = 10L, bytes = 100L)).toOption.get
      register(mgr, makeReg(areaId, "pb-q2", items = 10L, bytes = 100L)).toOption.get
      val pq1 = pull(mgr, eq1).toOption.get
      prepareFailed(mgr, pq1.equipmentAreaBatchId, CoreRejectCodes.dangerousKeepAlive("DQ1")).toOption.get
      releaseCap(mgr, pq1.equipmentAreaBatchId, reconcileUnstarted = true).toOption.get.occupancyMode shouldBe
        AreaOccupancyMode.QueuedOnly

      val pq2 = pull(mgr, eq1).toOption.get
      prepareFailed(mgr, pq2.equipmentAreaBatchId, CoreRejectCodes.dangerousKeepAlive("DQ2")).toOption.get
      val finalView = releaseCap(mgr, pq2.equipmentAreaBatchId, reconcileUnstarted = true).toOption.get
      finalView.occupancyMode shouldBe AreaOccupancyMode.Empty
      finalView.usedItems shouldBe 0L
      finalView.usedBytes shouldBe 0L
    }

    // @spec: EM_GEN_BAD_PROOF, EM_GEN_EXPIRED, EM_GEN_SCOPE_BAD, EM_GEN_REGRESS, EM_GEN_IDEMPOTENT
    // @spec: EM_GEN_SYNC_IMMED, EM_GEN_SYNC_FANOUT, EM_HACK_STALE, EM_HACK_PARTIAL, EM_HACK_COMPLETE
    // @spec: EM_PRE_EXCLUDED, EM_PRE_BAD_PROOF, EM_PRE_EXPIRED, EM_PRE_AREA_MISS
    // @spec: EM_PRE_OPS_ADV, EM_PRE_OPS_ACT, EM_PRE_OPS_TTL, EM_PRE_FUTURE_GEN, EM_PRE_STALE_GEN, EM_PRE_PASSED
    "enforce P5 area generation sync, U-3 STUCK re-sign refresh, active-host fanout, and Stage-1 TOK|v1 pre-check" in {
      val areaId  = uniqueArea("area-p5")
      val nowRef  = new AtomicReference[Instant](baseTime)
      val mgr = testKit.spawn(
        EquipmentManager[WholeBatchInput[String], String](
          areaId = areaId,
          settings = makeSettings(),
          proofVerifier = verifier,
          clock = () => nowRef.get()
        )
      )

      // Pre-sync WorkOrderScope(wo2) gen 2 (with 0 hosts before registering eq1/eq2) so we can verify
      // idempotent WorkOrderScope(wo2) gen 2 during AreaScope gen 2 fanout does NOT collide on newGeneration!
      val cp0 = ControlPlaneLedger()
      val wo2Gen2Cmd = cp0
        .initiateRotation(RotationScope.WorkOrderScope(wo2), Set(areaId), signer, baseTime)
        .toOption
        .get
        .command
      val preWoProbe = testKit.createTestProbe[Either[RejectCode, AreaGenerationUpdateAck]]()
      mgr ! SyncAreaGenerationCommand(wo2Gen2Cmd, preWoProbe.ref)
      preWoProbe.receiveMessage() shouldBe
        Right(AreaGenerationUpdateAck(areaId, RotationScope.WorkOrderScope(wo2), 2L, AuthoritativeGenerations(workOrders = Map(wo2 -> 2L))))

      val host1Probe = testKit.createTestProbe[EquipmentHostCommand[WholeBatchInput[String], String]]()
      val host2Probe = testKit.createTestProbe[EquipmentHostCommand[WholeBatchInput[String], String]]()
      val regProbe   = testKit.createTestProbe[EquipmentManagerView]()
      mgr ! RegisterActiveHostCommand(eq1, host1Probe.ref, regProbe.ref)
      regProbe.receiveMessage()
      host1Probe.expectMessageType[EquipmentHostCommand.ApplyGenerationUpdate[WholeBatchInput[String], String]].cmd shouldBe wo2Gen2Cmd
      mgr ! RegisterActiveHostCommand(eq2, host2Probe.ref, regProbe.ref)
      regProbe.receiveMessage()
      host2Probe.expectMessageType[EquipmentHostCommand.ApplyGenerationUpdate[WholeBatchInput[String], String]].cmd shouldBe wo2Gen2Cmd

      val gen2Cmd = cp0
        .initiateRotation(RotationScope.AreaScope(areaId), Set(areaId), signer, baseTime, proofExpiresAt = Some(baseTime.plusSeconds(30)))
        .toOption
        .get
        .command

      // Bad proof / expired / scope mismatch / regressive rejections
      val syncProbe = testKit.createTestProbe[Either[RejectCode, AreaGenerationUpdateAck]]()
      mgr ! SyncAreaGenerationCommand(gen2Cmd.copy(proof = gen2Cmd.proof.copy(signatureBase64 = "AAAA")), syncProbe.ref)
      syncProbe.receiveMessage() shouldBe Left(RejectCode(RejectDisposition.Harmless, CoreRejectCodes.InvalidIssuerProof))

      val expiredCmd = cp0
        .initiateRotation(RotationScope.AreaScope(areaId), Set(areaId), signer, baseTime.minusSeconds(120), proofExpiresAt = Some(baseTime.minusSeconds(1)))
        .toOption
        .get
        .command
      mgr ! SyncAreaGenerationCommand(expiredCmd, syncProbe.ref)
      syncProbe.receiveMessage() shouldBe Left(RejectCode(RejectDisposition.Harmless, CoreRejectCodes.TokenExpired))

      val wrongScopeCmd = cp0
        .initiateRotation(RotationScope.AreaScope(AreaId("other-area")), Set(AreaId("other-area")), signer, baseTime)
        .toOption
        .get
        .command
      mgr ! SyncAreaGenerationCommand(wrongScopeCmd, syncProbe.ref)
      syncProbe.receiveMessage() shouldBe Left(RejectCode(RejectDisposition.Harmless, CoreRejectCodes.GenerationScopeMismatch))

      // Valid gen 2 fanout to both active hosts
      mgr ! SyncAreaGenerationCommand(gen2Cmd, syncProbe.ref)
      val m1 = host1Probe.expectMessageType[EquipmentHostCommand.ApplyGenerationUpdate[WholeBatchInput[String], String]]
      val m2 = host2Probe.expectMessageType[EquipmentHostCommand.ApplyGenerationUpdate[WholeBatchInput[String], String]]
      m1.cmd shouldBe gen2Cmd
      m2.cmd shouldBe gen2Cmd
      snapshotOf(mgr).genSyncPhase shouldBe AreaGenSyncPhase.FanoutInProgress
      snapshotOf(mgr).pendingFanoutHosts shouldBe Set(eq1, eq2)

      // Host1 acks (partial); stale ack ignored; idempotent sync on DIFFERENT scope (WorkOrderScope(wo2) gen 2 == active gen 2) returns immediate ack without disturbing AreaScope fanout
      val ackViewProbe = testKit.createTestProbe[EquipmentManagerView]()
      mgr ! RecordHostGenerationAckCommand(eq1, gen2Cmd.scope, 999L, Some(ackViewProbe.ref))
      ackViewProbe.receiveMessage().pendingFanoutHosts shouldBe Set(eq1, eq2)

      val wo2SyncProbe = testKit.createTestProbe[Either[RejectCode, AreaGenerationUpdateAck]]()
      mgr ! SyncAreaGenerationCommand(wo2Gen2Cmd, wo2SyncProbe.ref)
      wo2SyncProbe.receiveMessage() shouldBe
        Right(AreaGenerationUpdateAck(areaId, RotationScope.WorkOrderScope(wo2), 2L, AuthoritativeGenerations(workOrders = Map(wo2 -> 2L), areas = Map(areaId -> 2L))))

      m1.replyTo ! Right(GenerationUpdateAck(eq1, gen2Cmd.scope, 2L))
      syncProbe.expectNoMessage(80.millis)

      // U-3 30s STUCK re-sign of SAME gen 2 with fresh proofExpiresAt refreshes cache & re-drives pending eq2!
      nowRef.set(baseTime.plusSeconds(35))
      val resignedGen2 = cp0
        .initiateRotation(RotationScope.AreaScope(areaId), Set(areaId), signer, nowRef.get(), proofExpiresAt = Some(nowRef.get().plusSeconds(30)))
        .toOption
        .get
        .command
      val syncProbe2 = testKit.createTestProbe[Either[RejectCode, AreaGenerationUpdateAck]]()
      mgr ! SyncAreaGenerationCommand(resignedGen2, syncProbe2.ref)
      val refreshedM2 = host2Probe.expectMessageType[EquipmentHostCommand.ApplyGenerationUpdate[WholeBatchInput[String], String]]
      refreshedM2.cmd.proofExpiresAt shouldBe Some(nowRef.get().plusSeconds(30))

      // Host2 acks -> completes fanout and notifies waiting ControlPlane!
      refreshedM2.replyTo ! Right(GenerationUpdateAck(eq2, gen2Cmd.scope, 2L))
      val expectedAuth2 = AuthoritativeGenerations(workOrders = Map(wo2 -> 2L), areas = Map(areaId -> 2L))
      syncProbe.receiveMessage() shouldBe
        Right(AreaGenerationUpdateAck(areaId, gen2Cmd.scope, 2L, expectedAuth2))
      syncProbe2.receiveMessage() shouldBe
        Right(AreaGenerationUpdateAck(areaId, gen2Cmd.scope, 2L, expectedAuth2))
      snapshotOf(mgr).genSyncPhase shouldBe AreaGenSyncPhase.Idle

      // Idempotent duplicate gen 2 when Idle
      mgr ! SyncAreaGenerationCommand(resignedGen2, syncProbe.ref)
      syncProbe.receiveMessage() shouldBe
        Right(AreaGenerationUpdateAck(areaId, gen2Cmd.scope, 2L, expectedAuth2))

      // Regressive gen 1 rejected
      val gen1Cmd = UpdateAuthoritativeGeneration(RotationScope.AreaScope(areaId), 1L, signer.sign(CanonicalProofPayload.forGenerationUpdate(signer.issuerId, RotationScope.AreaScope(areaId), 1L, nowRef.get(), None)).toOption.get, nowRef.get(), None)
      mgr ! SyncAreaGenerationCommand(gen1Cmd, syncProbe.ref)
      syncProbe.receiveMessage() shouldBe Left(RejectCode(RejectDisposition.Harmless, CoreRejectCodes.GenerationNotMonotonic))

      // Stage-1 Manager TOK|v1 pre-check (verify-only, NEVER mutates authGen!)
      val cpGen2 = cp0
        .initiateRotation(RotationScope.AreaScope(areaId), Set(areaId), signer, nowRef.get())
        .toOption
        .get
        .ledger
        .recordAreaAck(areaId, 2L)
        .toOption
        .get
        .ledger
      val cpGen3 = cpGen2
        .initiateRotation(RotationScope.AreaScope(areaId), Set(areaId), signer, nowRef.get())
        .toOption
        .get
        .ledger
        .recordAreaAck(areaId, 3L)
        .toOption
        .get
        .ledger

      val staleTok  = cp0.issueToken(LotTokenScope(wo1, lot1, Some(areaId)), nowRef.get().plusSeconds(60), signer, nowRef.get()).toOption.get.token
      val exactTok  = cpGen2.issueToken(LotTokenScope(wo1, lot1, Some(areaId)), nowRef.get().plusSeconds(60), signer, nowRef.get()).toOption.get.token
      val futureTok = cpGen3.issueToken(LotTokenScope(wo1, lot1, Some(areaId)), nowRef.get().plusSeconds(60), signer, nowRef.get()).toOption.get.token
      val wrongAreaTok = cpGen2.issueToken(LotTokenScope(wo1, lot1, Some(AreaId("other-a"))), nowRef.get().plusSeconds(60), signer, nowRef.get()).toOption.get.token
      val opsScope  = AreaOpsTokenScope.create(areaId, "halt", Set(LifecycleCommandKind.Pause), 2.minutes).toOption.get
      val opsTok    = cpGen2.issueToken(opsScope, nowRef.get().plusSeconds(60), signer, nowRef.get()).toOption.get.token
      val opsOverTtlTok = {
        val longExp = nowRef.get().plusSeconds(300)
        val g       = TokenGenerations(1L, 1L, 1L, 2L)
        val p       = signer.sign(CanonicalProofPayload.forToken(signer.issuerId, opsScope, g, longExp)).toOption.get
        FencingToken(opsScope, g, longExp, p)
      }

      val preProbe = testKit.createTestProbe[Either[RejectCode, Unit]]()
      mgr ! PreCheckAndForwardCommand(eq1, exactTok.copy(proof = exactTok.proof.copy(signatureBase64 = "BAD")), LifecycleCommandKind.Prepare, None, preProbe.ref)
      preProbe.receiveMessage() shouldBe Left(RejectCode(RejectDisposition.Harmless, CoreRejectCodes.InvalidIssuerProof))

      mgr ! PreCheckAndForwardCommand(eq1, exactTok.copy(expiresAt = nowRef.get().minusSeconds(1)), LifecycleCommandKind.Prepare, None, preProbe.ref)
      preProbe.receiveMessage() shouldBe Left(RejectCode(RejectDisposition.Harmless, CoreRejectCodes.InvalidIssuerProof))
      val expSignedTok = cpGen2.issueToken(LotTokenScope(wo1, lot1, Some(areaId)), nowRef.get().plusSeconds(1), signer, nowRef.get()).toOption.get.token
      nowRef.set(nowRef.get().plusSeconds(2))
      mgr ! PreCheckAndForwardCommand(eq1, expSignedTok, LifecycleCommandKind.Prepare, None, preProbe.ref)
      preProbe.receiveMessage() shouldBe Left(RejectCode(RejectDisposition.Harmless, CoreRejectCodes.TokenExpired))

      mgr ! PreCheckAndForwardCommand(eq1, wrongAreaTok, LifecycleCommandKind.Prepare, None, preProbe.ref)
      preProbe.receiveMessage() shouldBe Left(RejectCode(RejectDisposition.Harmless, CoreRejectCodes.TokenScopeAreaMismatch))

      mgr ! PreCheckAndForwardCommand(eq1, opsTok, LifecycleCommandKind.Prepare, None, preProbe.ref)
      preProbe.receiveMessage() shouldBe Left(RejectCode(RejectDisposition.Harmless, CoreRejectCodes.TokenLotScopeRequired))

      mgr ! PreCheckAndForwardCommand(eq1, opsTok, LifecycleCommandKind.Abort, None, preProbe.ref)
      preProbe.receiveMessage() shouldBe Left(RejectCode(RejectDisposition.Harmless, CoreRejectCodes.TokenAreaOpsActionForbidden))

      mgr ! PreCheckAndForwardCommand(eq1, opsOverTtlTok, LifecycleCommandKind.Pause, None, preProbe.ref)
      preProbe.receiveMessage() shouldBe Left(RejectCode(RejectDisposition.Harmless, CoreRejectCodes.TokenAreaOpsTtlExceeded))

      mgr ! PreCheckAndForwardCommand(eq1, futureTok, LifecycleCommandKind.Prepare, None, preProbe.ref)
      preProbe.receiveMessage() shouldBe Left(RejectCode(RejectDisposition.Harmless, CoreRejectCodes.TokenFutureGeneration))
      snapshotOf(mgr).authoritativeGenerations.areaGen(areaId) shouldBe 2L // TOK|v1 NEVER mutates authGen!

      mgr ! PreCheckAndForwardCommand(eq1, staleTok, LifecycleCommandKind.Prepare, None, preProbe.ref)
      preProbe.receiveMessage() shouldBe Left(RejectCode(RejectDisposition.Harmless, CoreRejectCodes.TokenStaleGeneration))

      mgr ! PreCheckAndForwardCommand(eq1, exactTok, LifecycleCommandKind.Prepare, None, preProbe.ref)
      preProbe.receiveMessage() shouldBe Right(())

      // PreCheckAndForwardCommand with hostCommand: forwards to known active host, rejects unknown host
      val hostViewProbe = testKit.createTestProbe[EquipmentHostView]()
      val forwardedCmd  = EquipmentHostCommand.GetHostSnapshot[WholeBatchInput[String], String](hostViewProbe.ref)
      mgr ! PreCheckAndForwardCommand(eq1, exactTok, LifecycleCommandKind.Prepare, Some(forwardedCmd), preProbe.ref)
      preProbe.receiveMessage() shouldBe Right(())
      host1Probe.expectMessage(forwardedCmd)

      mgr ! PreCheckAndForwardCommand(EquipmentId("eq-unknown"), exactTok, LifecycleCommandKind.Prepare, Some(forwardedCmd), preProbe.ref)
      preProbe.receiveMessage() shouldBe
        Left(RejectCode(RejectDisposition.Harmless, s"${EquipmentManagerRejectCodes.UnknownEquipmentHost}:eq-unknown"))

      // Unregister active host removes it from routing; unregistering last pending host during fanout completes fanout
      mgr ! UnregisterActiveHostCommand(eq1, regProbe.ref)
      regProbe.receiveMessage()
      mgr ! PreCheckAndForwardCommand(eq1, exactTok, LifecycleCommandKind.Prepare, Some(forwardedCmd), preProbe.ref)
      preProbe.receiveMessage() shouldBe
        Left(RejectCode(RejectDisposition.Harmless, s"${EquipmentManagerRejectCodes.UnknownEquipmentHost}:eq-1"))

      val gen3Cmd = cpGen2
        .initiateRotation(RotationScope.AreaScope(areaId), Set(areaId), signer, nowRef.get())
        .toOption
        .get
        .command
      mgr ! SyncAreaGenerationCommand(gen3Cmd, syncProbe.ref)
      host2Probe.expectMessageType[EquipmentHostCommand.ApplyGenerationUpdate[WholeBatchInput[String], String]]
      snapshotOf(mgr).pendingFanoutHosts shouldBe Set(eq2)
      mgr ! UnregisterActiveHostCommand(eq2, regProbe.ref)
      regProbe.receiveMessage()
      syncProbe.receiveMessage() shouldBe
        Right(AreaGenerationUpdateAck(areaId, gen3Cmd.scope, 3L, AuthoritativeGenerations(workOrders = Map(wo2 -> 2L), areas = Map(areaId -> 3L))))
      snapshotOf(mgr).genSyncPhase shouldBe AreaGenSyncPhase.Idle

      // Fanout retry tick + ask timeout recovery: first request times out (ignored), retry tick re-drives and completes
      val retryArea = uniqueArea("area-fanout-retry")
      val fastRetrySettings = EquipmentManagerSettings
        .create(
          capacity = Capacity.create(100L, 10000L, 60L, 2).toOption.get,
          groupingPolicy = GroupingPolicy.WithinWorkOrder(),
          maxInAreaRedispatches = 1,
          hostGenAckTimeout = 40.millis,
          hostGenRetryInterval = 60.millis,
          snapshotEvery = 10,
          keepNSnapshots = 2
        )
        .toOption
        .get
      val retryMgr = testKit.spawn(
        EquipmentManager[WholeBatchInput[String], String](retryArea, fastRetrySettings, verifier, clock = () => baseTime)
      )
      val flakyHost = testKit.createTestProbe[EquipmentHostCommand[WholeBatchInput[String], String]]()
      retryMgr ! RegisterActiveHostCommand(eq1, flakyHost.ref, regProbe.ref)
      regProbe.receiveMessage()
      val genRetryCmd = ControlPlaneLedger()
        .initiateRotation(RotationScope.AreaScope(retryArea), Set(retryArea), signer, baseTime)
        .toOption
        .get
        .command
      val retrySyncProbe = testKit.createTestProbe[Either[RejectCode, AreaGenerationUpdateAck]]()
      retryMgr ! SyncAreaGenerationCommand(genRetryCmd, retrySyncProbe.ref)
      // Drop first attempt so ask times out and triggers HostGenReplyAdapted(Left(...))
      flakyHost.expectMessageType[EquipmentHostCommand.ApplyGenerationUpdate[WholeBatchInput[String], String]]
      // Retry tick re-dispatches -> host now responds with Right(ack)
      val retryAttempt = flakyHost.expectMessageType[EquipmentHostCommand.ApplyGenerationUpdate[WholeBatchInput[String], String]](2.seconds)
      retryAttempt.replyTo ! Right(GenerationUpdateAck(eq1, genRetryCmd.scope, 2L))
      retrySyncProbe.receiveMessage() shouldBe
        Right(AreaGenerationUpdateAck(retryArea, genRetryCmd.scope, 2L, AuthoritativeGenerations(areas = Map(retryArea -> 2L))))

      // Defensive EquipmentManagerState replay guards (unknown inFlight & non-advancing generation)
      val emptySt = EquipmentManagerState.empty(areaId)
      emptySt.applyEvent(
        EquipmentManagerEvent.AreaPrepareFailedAccounted(
          EquipmentAreaBatchId("missing"),
          CoreRejectCodes.harmless("ERR"),
          PrepareFailureAction.ReleaseAndReturnSameStep(1L, 1L, Vector.empty),
          10L
        )
      ) shouldBe emptySt
      emptySt.applyEvent(
        EquipmentManagerEvent.AreaCapacityReleased(EquipmentAreaBatchId("missing"), 1L, 1L, reconciledUnstarted = false, 10L)
      ) shouldBe emptySt
      val syncedOnce = emptySt.applyEvent(EquipmentManagerEvent.AreaGenerationSynced(gen3Cmd, Vector.empty, 10L))
      syncedOnce.activeFanoutGeneration shouldBe None
      val syncedWithHost = emptySt.applyEvent(EquipmentManagerEvent.AreaGenerationSynced(gen3Cmd, Vector(eq1), 10L))
      syncedWithHost.activeFanoutGeneration shouldBe Some(3L)
      val syncedSameGen = emptySt.applyEvent(EquipmentManagerEvent.AreaGenerationSynced(gen1Cmd, Vector.empty, 10L))
      syncedSameGen.authoritative shouldBe AuthoritativeGenerations()
      val syncedLower = syncedOnce.applyEvent(EquipmentManagerEvent.AreaGenerationSynced(gen2Cmd, Vector.empty, 11L))
      syncedLower.authoritative.areaGen(areaId) shouldBe 3L

      // Excluded area blocks advance commands in pre-check
      val exactTok3 = cpGen3.issueToken(LotTokenScope(wo1, lot1, Some(areaId)), nowRef.get().plusSeconds(60), signer, nowRef.get()).toOption.get.token
      mgr ! MarkExcludedAwaitingSyncCommand(regProbe.ref)
      regProbe.receiveMessage()
      mgr ! PreCheckAndForwardCommand(eq1, exactTok3, LifecycleCommandKind.Prepare, None, preProbe.ref)
      preProbe.receiveMessage() shouldBe Left(RejectCode(RejectDisposition.Harmless, CoreRejectCodes.AreaExcludedAwaitingSync))
    }

    // @spec: EM_REC_NOOP, EM_REC_REDRIVE_HOSTS, EM_REC_NO_HOSTS_DONE
    "preserve in-flight & held capacity across crash-restart and handle OnRecoveryCompleted fanout recovery" in {
      val areaId = uniqueArea("area-rec")
      val mgr1 = testKit.spawn(
        EquipmentManager[WholeBatchInput[String], String](areaId, makeSettings(), verifier, clock = () => baseTime)
      )
      register(mgr1, makeReg(areaId, "pb-rec", items = 30L, bytes = 1200L)).toOption.get
      val p = pull(mgr1, eq1).toOption.get
      prepareFailed(mgr1, p.equipmentAreaBatchId, CoreRejectCodes.dangerousKeepAlive("HOLD_REC")).toOption.get

      // Crash-restart with Idle fanout -> EM_REC_NOOP, held capacity preserved verbatim!
      testKit.stop(mgr1)
      val mgr2 = testKit.spawn(
        EquipmentManager[WholeBatchInput[String], String](areaId, makeSettings(), verifier, clock = () => baseTime)
      )
      val recovered = snapshotOf(mgr2)
      recovered.usedItems shouldBe 30L
      recovered.usedBytes shouldBe 1200L
      recovered.heldVerificationCount shouldBe 1
      recovered.occupancyMode shouldBe AreaOccupancyMode.HeldForVerification

      // Crash mid-fanout with 1 active host -> restart with 0 active hosts completes immediately (EM_REC_NO_HOSTS_DONE)
      val hostProbe = testKit.createTestProbe[EquipmentHostCommand[WholeBatchInput[String], String]]()
      val regProbe  = testKit.createTestProbe[EquipmentManagerView]()
      mgr2 ! RegisterActiveHostCommand(eq1, hostProbe.ref, regProbe.ref)
      regProbe.receiveMessage()
      val gen2 = ControlPlaneLedger()
        .initiateRotation(RotationScope.AreaScope(areaId), Set(areaId), signer, baseTime)
        .toOption
        .get
        .command
      val syncProbe = testKit.createTestProbe[Either[RejectCode, AreaGenerationUpdateAck]]()
      mgr2 ! SyncAreaGenerationCommand(gen2, syncProbe.ref)
      hostProbe.expectMessageType[EquipmentHostCommand.ApplyGenerationUpdate[WholeBatchInput[String], String]]
      testKit.stop(mgr2)

      val mgr3 = testKit.spawn(
        EquipmentManager[WholeBatchInput[String], String](areaId, makeSettings(), verifier, clock = () => baseTime)
      )
      snapshotOf(mgr3).genSyncPhase shouldBe AreaGenSyncPhase.Idle
      snapshotOf(mgr3).authoritativeGenerations.areaGen(areaId) shouldBe 2L

      // Waking host receives cached raw GEN|v1 proof immediately upon re-registration (EM_REC_REDRIVE_HOSTS semantics)
      val wakingHost = testKit.createTestProbe[EquipmentHostCommand[WholeBatchInput[String], String]]()
      mgr3 ! RegisterActiveHostCommand(eq1, wakingHost.ref, regProbe.ref)
      regProbe.receiveMessage()
      wakingHost.expectMessageType[EquipmentHostCommand.ApplyGenerationUpdate[WholeBatchInput[String], String]].cmd shouldBe gen2

      // Crash mid-fanout -> restart with initialActiveHosts containing pending eq1:
      // onRecoveryCompleted MUST re-drive ApplyGenerationUpdate via ask and close fanout upon Ack!
      val areaRedrive = uniqueArea("area-rec-redrive")
      val slowRetrySettings = EquipmentManagerSettings
        .create(
          capacity = Capacity.create(100L, 10000L, 60L, 2).toOption.get,
          groupingPolicy = GroupingPolicy.WithinWorkOrder(),
          maxInAreaRedispatches = 1,
          hostGenAckTimeout = 2.seconds,
          hostGenRetryInterval = 30.seconds,
          snapshotEvery = 10,
          keepNSnapshots = 2
        )
        .toOption
        .get
      val mgrR1 = testKit.spawn(
        EquipmentManager[WholeBatchInput[String], String](areaRedrive, slowRetrySettings, verifier, clock = () => baseTime)
      )
      val h1Before = testKit.createTestProbe[EquipmentHostCommand[WholeBatchInput[String], String]]()
      val h2Before = testKit.createTestProbe[EquipmentHostCommand[WholeBatchInput[String], String]]()
      mgrR1 ! RegisterActiveHostCommand(eq1, h1Before.ref, regProbe.ref)
      regProbe.receiveMessage()
      mgrR1 ! RegisterActiveHostCommand(eq2, h2Before.ref, regProbe.ref)
      regProbe.receiveMessage()
      val genRedrive = ControlPlaneLedger()
        .initiateRotation(RotationScope.AreaScope(areaRedrive), Set(areaRedrive), signer, baseTime)
        .toOption
        .get
        .command
      mgrR1 ! SyncAreaGenerationCommand(genRedrive, syncProbe.ref)
      h1Before.expectMessageType[EquipmentHostCommand.ApplyGenerationUpdate[WholeBatchInput[String], String]]
      h2Before.expectMessageType[EquipmentHostCommand.ApplyGenerationUpdate[WholeBatchInput[String], String]]
      testKit.stop(mgrR1)

      val h1After = testKit.createTestProbe[EquipmentHostCommand[WholeBatchInput[String], String]]()
      val h2After = testKit.createTestProbe[EquipmentHostCommand[WholeBatchInput[String], String]]()
      val mgrR2 = testKit.spawn(
        EquipmentManager[WholeBatchInput[String], String](
          areaId = areaRedrive,
          settings = slowRetrySettings,
          proofVerifier = verifier,
          clock = () => baseTime,
          initialActiveHosts = Map(eq1 -> h1After.ref, eq2 -> h2After.ref)
        )
      )
      val redrivenH1 = h1After.expectMessageType[EquipmentHostCommand.ApplyGenerationUpdate[WholeBatchInput[String], String]]
      val redrivenH2 = h2After.expectMessageType[EquipmentHostCommand.ApplyGenerationUpdate[WholeBatchInput[String], String]]
      redrivenH1.cmd shouldBe genRedrive
      redrivenH2.cmd shouldBe genRedrive
      snapshotOf(mgrR2).genSyncPhase shouldBe AreaGenSyncPhase.FanoutInProgress
      snapshotOf(mgrR2).pendingFanoutHosts shouldBe Set(eq1, eq2)

      // Host1 acks recovered fanout; Host2 re-registers with a fresh ref (without waiting for 30s retry tick)
      // and handleRegisterActiveHost MUST send via ask so its Ack closes the fanout barrier!
      redrivenH1.replyTo ! Right(GenerationUpdateAck(eq1, genRedrive.scope, 2L))
      eventually {
        snapshotOf(mgrR2).pendingFanoutHosts shouldBe Set(eq2)
      }
      val h2Reborn = testKit.createTestProbe[EquipmentHostCommand[WholeBatchInput[String], String]]()
      mgrR2 ! RegisterActiveHostCommand(eq2, h2Reborn.ref, regProbe.ref)
      regProbe.receiveMessage()
      val rebornMsg = h2Reborn.expectMessageType[EquipmentHostCommand.ApplyGenerationUpdate[WholeBatchInput[String], String]]
      rebornMsg.cmd shouldBe genRedrive
      rebornMsg.replyTo ! Right(GenerationUpdateAck(eq2, genRedrive.scope, 2L))
      eventually {
        val v = snapshotOf(mgrR2)
        v.genSyncPhase shouldBe AreaGenSyncPhase.Idle
        v.pendingFanoutHosts shouldBe Set.empty
      }
      testKit.stop(mgrR2)

      // ExcludedAwaitingSync restart with persisted pendingFanoutHosts & empty initialActiveHosts MUST flip admissionMode -> Open (EM_REC_NO_HOSTS_DONE)
      val areaExclRec = uniqueArea("area-rec-excl-open")
      val mgrEx1 = testKit.spawn(
        EquipmentManager[WholeBatchInput[String], String](
          areaId = areaExclRec,
          settings = slowRetrySettings,
          proofVerifier = verifier,
          initialExcludedAwaitingSync = true,
          clock = () => baseTime
        )
      )
      val exHostBefore = testKit.createTestProbe[EquipmentHostCommand[WholeBatchInput[String], String]]()
      mgrEx1 ! RegisterActiveHostCommand(eq1, exHostBefore.ref, regProbe.ref)
      regProbe.receiveMessage()
      val genExcl = ControlPlaneLedger()
        .initiateRotation(RotationScope.AreaScope(areaExclRec), Set(areaExclRec), signer, baseTime, proofExpiresAt = Some(baseTime.plusSeconds(30)))
        .toOption
        .get
        .command
      mgrEx1 ! SyncAreaGenerationCommand(genExcl, syncProbe.ref)
      exHostBefore.expectMessageType[EquipmentHostCommand.ApplyGenerationUpdate[WholeBatchInput[String], String]]
      testKit.stop(mgrEx1)

      val mgrEx2 = testKit.spawn(
        EquipmentManager[WholeBatchInput[String], String](
          areaId = areaExclRec,
          settings = slowRetrySettings,
          proofVerifier = verifier,
          initialExcludedAwaitingSync = true,
          clock = () => baseTime,
          initialActiveHosts = Map.empty
        )
      )
      val exRecView = snapshotOf(mgrEx2)
      exRecView.admissionMode shouldBe AreaAdmissionMode.Open
      exRecView.genSyncPhase shouldBe AreaGenSyncPhase.Idle
      exRecView.pendingFanoutHosts shouldBe Set.empty
      register(mgrEx2, makeReg(areaExclRec, "pb-after-open", items = 10L, bytes = 200L)).toOption.get.queuedCount shouldBe 1
      testKit.stop(mgrEx2)

      // Completed rotation whose cached proof later expires MUST NOT resurrect ghost fanout on restart with initialActiveHosts,
      // and RegisterActiveHostCommand MUST NOT blindly forward expired cached GEN|v1 proofs.
      val areaGhost  = uniqueArea("area-ghost-fanout")
      val ghostClock = new AtomicReference[Instant](baseTime)
      val fastGhostSettings = EquipmentManagerSettings
        .create(
          capacity = Capacity.create(100L, 10000L, 60L, 2).toOption.get,
          groupingPolicy = GroupingPolicy.WithinWorkOrder(),
          maxInAreaRedispatches = 1,
          hostGenAckTimeout = 40.millis,
          hostGenRetryInterval = 50.millis,
          snapshotEvery = 10,
          keepNSnapshots = 2
        )
        .toOption
        .get
      val mgrG1 = testKit.spawn(
        EquipmentManager[WholeBatchInput[String], String](areaGhost, fastGhostSettings, verifier, clock = () => ghostClock.get())
      )
      val gHost1 = testKit.createTestProbe[EquipmentHostCommand[WholeBatchInput[String], String]]()
      mgrG1 ! RegisterActiveHostCommand(eq1, gHost1.ref, regProbe.ref)
      regProbe.receiveMessage()
      val expGen2 = ControlPlaneLedger()
        .initiateRotation(RotationScope.AreaScope(areaGhost), Set(areaGhost), signer, baseTime, proofExpiresAt = Some(baseTime.plusSeconds(30)))
        .toOption
        .get
        .command
      val gSyncProbe = testKit.createTestProbe[Either[RejectCode, AreaGenerationUpdateAck]]()
      mgrG1 ! SyncAreaGenerationCommand(expGen2, gSyncProbe.ref)
      val gDelivered = gHost1.expectMessageType[EquipmentHostCommand.ApplyGenerationUpdate[WholeBatchInput[String], String]]
      gDelivered.replyTo ! Right(GenerationUpdateAck(eq1, expGen2.scope, 2L))
      gSyncProbe.receiveMessage() shouldBe
        Right(AreaGenerationUpdateAck(areaGhost, expGen2.scope, 2L, AuthoritativeGenerations(areas = Map(areaGhost -> 2L))))
      testKit.stop(mgrG1)

      // Advance clock to exact expiry boundary (proofExpiresAt == clock -> expired) and restart with active eq1
      ghostClock.set(baseTime.plusSeconds(30))
      val gHostAfter = testKit.createTestProbe[EquipmentHostCommand[WholeBatchInput[String], String]]()
      val mgrG2 = testKit.spawn(
        EquipmentManager[WholeBatchInput[String], String](
          areaId = areaGhost,
          settings = fastGhostSettings,
          proofVerifier = verifier,
          clock = () => ghostClock.get(),
          initialActiveHosts = Map(eq1 -> gHostAfter.ref)
        )
      )
      val ghostRecView = snapshotOf(mgrG2)
      ghostRecView.genSyncPhase shouldBe AreaGenSyncPhase.Idle
      ghostRecView.pendingFanoutHosts shouldBe Set.empty
      gHostAfter.expectNoMessage(150.millis)

      // Late waking host registration MUST skip expired historical cached proof (zero guaranteed TOKEN_EXPIRED sends)
      val wakingExpiredHost = testKit.createTestProbe[EquipmentHostCommand[WholeBatchInput[String], String]]()
      mgrG2 ! RegisterActiveHostCommand(eq2, wakingExpiredHost.ref, regProbe.ref)
      regProbe.receiveMessage()
      wakingExpiredHost.expectNoMessage(100.millis)
      testKit.stop(mgrG2)

      // Mid-fanout TOKEN_EXPIRED rejection stops pointless retry spin, preserves pending fanout,
      // and completes cleanly once ControlPlane delivers a freshly re-signed SyncAreaGenerationCommand.
      val areaTokExp  = uniqueArea("area-tok-exp-fanout")
      val expClock    = new AtomicReference[Instant](baseTime)
      val mgrExp = testKit.spawn(
        EquipmentManager[WholeBatchInput[String], String](areaTokExp, fastGhostSettings, verifier, clock = () => expClock.get())
      )
      val expHost = testKit.createTestProbe[EquipmentHostCommand[WholeBatchInput[String], String]]()
      mgrExp ! RegisterActiveHostCommand(eq1, expHost.ref, regProbe.ref)
      regProbe.receiveMessage()
      val cpExp = ControlPlaneLedger()
      val initialExpGen = cpExp
        .initiateRotation(RotationScope.AreaScope(areaTokExp), Set(areaTokExp), signer, baseTime, proofExpiresAt = Some(baseTime.plusSeconds(30)))
        .toOption
        .get
        .command
      val expSyncProbe1 = testKit.createTestProbe[Either[RejectCode, AreaGenerationUpdateAck]]()
      mgrExp ! SyncAreaGenerationCommand(initialExpGen, expSyncProbe1.ref)
      val firstDispatch = expHost.expectMessageType[EquipmentHostCommand.ApplyGenerationUpdate[WholeBatchInput[String], String]]
      firstDispatch.replyTo ! Left(CoreRejectCodes.harmless(CoreRejectCodes.TokenExpired))

      // Retry timer MUST be cancelled immediately (zero further retries across >3x hostGenRetryInterval),
      // while pendingFanoutHosts & FanoutInProgress remain intact waiting for ControlPlane 30s re-sign!
      expHost.expectNoMessage(200.millis)
      val pausedView = snapshotOf(mgrExp)
      pausedView.genSyncPhase shouldBe AreaGenSyncPhase.FanoutInProgress
      pausedView.pendingFanoutHosts shouldBe Set(eq1)

      expClock.set(baseTime.plusSeconds(35))
      val freshGen = cpExp
        .initiateRotation(RotationScope.AreaScope(areaTokExp), Set(areaTokExp), signer, expClock.get(), proofExpiresAt = Some(expClock.get().plusSeconds(30)))
        .toOption
        .get
        .command
      val expSyncProbe2 = testKit.createTestProbe[Either[RejectCode, AreaGenerationUpdateAck]]()
      mgrExp ! SyncAreaGenerationCommand(freshGen, expSyncProbe2.ref)
      val refreshedDispatch = expHost.expectMessageType[EquipmentHostCommand.ApplyGenerationUpdate[WholeBatchInput[String], String]]
      refreshedDispatch.cmd.proofExpiresAt shouldBe Some(expClock.get().plusSeconds(30))
      refreshedDispatch.replyTo ! Right(GenerationUpdateAck(eq1, freshGen.scope, 2L))

      val expectedAck = Right(AreaGenerationUpdateAck(areaTokExp, freshGen.scope, 2L, AuthoritativeGenerations(areas = Map(areaTokExp -> 2L))))
      expSyncProbe1.receiveMessage() shouldBe expectedAck
      expSyncProbe2.receiveMessage() shouldBe expectedAck
      snapshotOf(mgrExp).genSyncPhase shouldBe AreaGenSyncPhase.Idle
      testKit.stop(mgrExp)
    }

    "wire real EquipmentHost VerificationResolved(ConfirmedNotStarted) end-to-end into EquipmentManager AreaCapacityReleased (P0 #25/#51)" in {
      val areaId = uniqueArea("area-e2e-host")
      val mgr = testKit.spawn(
        EquipmentManager[WholeBatchInput[String], String](areaId, makeSettings(), verifier, clock = () => baseTime)
      )
      val codec = new PayloadCodec[WholeBatchInput[String]] {
        override val codecTypeId: String           = "whole-str"
        override val currentSchemaVersion: Int     = 1
        override val minReadableSchemaVersion: Int = 1
        override def encode(value: WholeBatchInput[String]): Either[RejectCode, EncodedPayload] =
          Right(EncodedPayload.fromBytes(codecTypeId, currentSchemaVersion, value.whole.getBytes(UTF_8)))
        override def decode(payload: EncodedPayload): Either[RejectCode, WholeBatchInput[String]] =
          Right(WholeBatchInput(new String(payload.bytes.toArray, UTF_8), BatchManifest(ProcessBatchId("pb-e2e"), origLot1, lot1, 20L, 200L, Vector.empty)))
      }
      val fbCodec = new PayloadCodec[String] {
        override val codecTypeId: String           = "fb-str"
        override val currentSchemaVersion: Int     = 1
        override val minReadableSchemaVersion: Int = 1
        override def encode(value: String): Either[RejectCode, EncodedPayload] =
          Right(EncodedPayload.fromBytes(codecTypeId, currentSchemaVersion, value.getBytes(UTF_8)))
        override def decode(payload: EncodedPayload): Either[RejectCode, String] =
          Right(new String(payload.bytes.toArray, UTF_8))
      }
      val hostBehavior = new EquipmentBehavior[WholeBatchInput[String], String] {
        override val capabilities: Set[LifecycleCommandKind] = LifecycleCommandKind.all
        override def prepare(in: WholeBatchInput[String]): Future[Either[RejectCode, Unit]] =
          Future.successful(Left(CoreRejectCodes.dangerousKeepAlive("PREP_UNCERTAIN")))
        override def start(in: WholeBatchInput[String], report: Report): Future[Either[RejectCode, Option[ExternalTicketRef]]] =
          Future.successful(Right(None))
        override def pause(): Future[Either[RejectCode, Unit]]        = Future.successful(Right(()))
        override def resume(): Future[Either[RejectCode, Unit]]       = Future.successful(Right(()))
        override def gracefulStop(): Future[Either[RejectCode, Unit]] = Future.successful(Right(()))
        override def abort(): Future[Either[RejectCode, Unit]]        = Future.successful(Right(()))
        override def onRecoveryCompleted(ctx: RecoveryContext[WholeBatchInput[String]]): Future[Either[RejectCode, Unit]] =
          Future.successful(Right(()))
      }
      val hostSettings = EquipmentHostSettings
        .create(PayloadCodecSettings.create(65536).toOption.get, 5.seconds, 5.seconds, 50.millis, 1, None, 10, 2, 64)
        .toOption
        .get
      val callbacks = EquipmentHostCallbacks[String](
        onCapacityReleased = EquipmentManager.hostCapacityReleaseCallback(mgr, system.ignoreRef)
      )
      val host = testKit.spawn(
        EquipmentHost[WholeBatchInput[String], String](eq1, areaId, hostBehavior, codec, fbCodec, verifier, hostSettings, callbacks, () => baseTime)
      )

      // Admit & pull batch, simulate Gate-2 DangerousKeepAlive prepare failure on both host & manager
      val reg = makeReg(areaId, "pb-e2e", items = 20L, bytes = 500L)
      register(mgr, reg).toOption.get
      val pulled = pull(mgr, eq1).toOption.get
      val tok    = ControlPlaneLedger().issueToken(LotTokenScope(wo1, lot1, Some(areaId)), baseTime.plusSeconds(300), signer, baseTime).toOption.get.token

      val hostReply = testKit.createTestProbe[HostCommandReply]()
      host ! EquipmentHostCommand.PrepareCommand(
        workOrderId = wo1,
        lotId = lot1,
        processBatchId = ProcessBatchId("pb-e2e"),
        nodeId = node1,
        equipmentAreaBatchId = pulled.equipmentAreaBatchId,
        input = reg.processBatch.input,
        token = tok,
        replyTo = hostReply.ref
      )
      hostReply.receiveMessage() shouldBe HostCommandReply.Rejected(CoreRejectCodes.dangerousKeepAlive("PREP_UNCERTAIN"), EquipmentState.Idle)
      prepareFailed(mgr, pulled.equipmentAreaBatchId, CoreRejectCodes.dangerousKeepAlive("PREP_UNCERTAIN")).toOption.get
      snapshotOf(mgr).heldVerificationCount shouldBe 1

      // Operator resolves verification on Host as ConfirmedNotStarted -> callback releases Manager capacity automatically!
      host ! EquipmentHostCommand.ResolveVerificationCommand(
        resolution = VerificationResolution.ConfirmedNotStarted,
        operatorId = "ops-alice",
        reason = "verified-chamber-empty",
        token = tok,
        replyTo = hostReply.ref
      )
      hostReply.receiveMessage() shouldBe HostCommandReply.TransitionCompleted(EquipmentState.Idle)

      eventually {
        val v = snapshotOf(mgr)
        v.occupancyMode shouldBe AreaOccupancyMode.Empty
        v.usedItems shouldBe 0L
        v.heldVerificationCount shouldBe 0
      }

      // Also verify hostCapacityReleaseCallback releases a normal (non-held) batch with reconcileUnstarted = false
      register(mgr, makeReg(areaId, "pb-e2e-normal", items = 15L, bytes = 300L)).toOption.get
      val normalPulled = pull(mgr, eq1).toOption.get
      snapshotOf(mgr).occupancyMode shouldBe AreaOccupancyMode.InFlightActive
      EquipmentManager.hostCapacityReleaseCallback(mgr, system.ignoreRef)(eq1, normalPulled.equipmentAreaBatchId, 2L)
      eventually {
        val v = snapshotOf(mgr)
        v.occupancyMode shouldBe AreaOccupancyMode.Empty
        v.usedItems shouldBe 0L
      }
    }
  }
}

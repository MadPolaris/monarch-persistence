package net.imadz.monarch.persistence.custody

import akka.actor.testkit.typed.scaladsl.ActorTestKit
import akka.actor.typed.ActorRef
import akka.persistence.testkit.scaladsl.{EventSourcedBehaviorTestKit, PersistenceTestKit}
import com.typesafe.config.ConfigFactory
import net.imadz.monarch.domain._
import net.imadz.monarch.persistence.controlplane.ControlActorContext
import net.imadz.monarch.persistence.custody.CustodyPoolCommand._

import java.time.Instant
import java.util.concurrent.atomic.AtomicLong
import scala.concurrent.duration._

/** Shared live-actor harness wiring ALL 15 locked Wave 2b4 `CustodyPool` Contract TCKs to the real `CustodyPool`
  * EventSourcedBehavior (zero mocks, zero snapshot shortcuts, R-31 PersistenceTestKit journal deltas).
  */
private[custody] object CustodyPoolTckHarness {

  final case class PoolSeed(
      poolPhase: String,
      slotState: String,
      dwellAlertLevel: String,
      maxBatchSlots: Long,
      maxTotalItems: Long,
      occupiedSlots: Long,
      reservedSlots: Long,
      occupiedItems: Long,
      reservedItems: Long,
      partitionMaxBatchSlots: Long,
      partitionMaxTotalItems: Long,
      partitionOccupiedSlots: Long,
      partitionReservedSlots: Long,
      partitionOccupiedItems: Long,
      partitionReservedItems: Long,
      occupiedAmountMinor: Long,
      reservedAmountMinor: Long,
      partitionOccupiedAmountMinor: Long,
      partitionReservedAmountMinor: Long,
      lastComparisonOutcome: String = DispatchComparisonOutcome.NoneName,
      preferredTrackedItems: Option[Long] = None,
      preferredTrackedAmount: Option[Long] = None
  )

  final case class SeededPool(
      poolId: CustodyPoolId,
      ref: ActorRef[CustodyPoolCommand],
      clockMs: AtomicLong,
      trackedResId: CustodyReservationId,
      trackedEntryId: CustodyEntryId,
      trackedBatchId: ProcessBatchId,
      trackedStoredAtMs: Long,
      trackedLeaseExpiresAtMs: Long,
      anyExistingReservationId: Option[CustodyReservationId]
  )

  val TrackedPartition: CustodyPartitionId = CustodyPartitionId("part-tracked")
  val OtherPartition: CustodyPartitionId = CustodyPartitionId("part-other")
  val TrackedSlot: CustodySlotId = CustodySlotId("slot-tracked")
  val TrackedKey: CustodyKey = CustodyKey("ckey-tracked")
  val TrackedWo: WorkOrderId = WorkOrderId("wo-tracked")
  val TrackedReBatch: ReBatchId = ReBatchId("rb-tracked")
  val SeedOpsActor: ControlActorContext = ControlActorContext("tck-ops", ControlPlaneRole.ControlOperator, "tck-seed")
  val DefaultLeaseTtlMs: Long = 60000L

  private val idCounter = new AtomicLong(1L)

  private val TestConfig =
    ConfigFactory
      .parseString("akka.actor.allow-java-serialization = off")
      .withFallback(EventSourcedBehaviorTestKit.config)
      .withFallback(ConfigFactory.load("custody-reference.conf"))

  private val DefaultSettings: CustodyPoolSettings =
    CustodyPoolSettings
      .create(60.seconds, 120.seconds, 240.seconds, snapshotEvery = 200, keepNSnapshots = 2)
      .fold(e => throw new IllegalStateException(e.toString), identity)

  def newTestKit(name: String): ActorTestKit = ActorTestKit(name, TestConfig)

  def actorFor(authorized: Boolean, operatorPresent: Boolean, reasonPresent: Boolean): ControlActorContext =
    ControlActorContext(
      operatorId = if (operatorPresent) "ops-tck" else "   ",
      role = if (authorized) ControlPlaneRole.ControlOperator else ControlPlaneRole.MonitorReadOnly,
      reason = if (reasonPresent) "tck-audit-reason" else "   "
    )

  def canonicalIdForRank(rank: Long): ProcessBatchId =
    ProcessBatchId(f"pb-${rank ^ Long.MinValue}%016x")

  def sendView(
      testKit: ActorTestKit,
      ref: ActorRef[CustodyPoolCommand],
      build: ActorRef[Either[RejectCode, CustodyPoolView]] => CustodyPoolCommand
  ): Either[RejectCode, CustodyPoolView] = {
    val probe = testKit.createTestProbe[Either[RejectCode, CustodyPoolView]]()
    ref ! build(probe.ref)
    probe.receiveMessage()
  }

  def queryView(testKit: ActorTestKit, ref: ActorRef[CustodyPoolCommand]): CustodyPoolView = {
    val probe = testKit.createTestProbe[CustodyPoolView]()
    ref ! GetPoolSnapshot(probe.ref)
    probe.receiveMessage()
  }

  def persistedCount(testKit: ActorTestKit, poolId: CustodyPoolId): Int =
    PersistenceTestKit(testKit.system).persistedInStorage(CustodyPool.persistenceIdFor(poolId)).size

  def persistedDeltaNames(testKit: ActorTestKit, poolId: CustodyPoolId, beforeCount: Int): Vector[String] =
    PersistenceTestKit(testKit.system)
      .persistedInStorage(CustodyPool.persistenceIdFor(poolId))
      .toVector
      .drop(beforeCount)
      .map(_.getClass.getSimpleName)

  def partitionAllocations(
      slotCount: Long,
      totalItems: Long,
      totalAmt: Long,
      prefFirstItems: Option[Long],
      prefFirstAmt: Option[Long]
  ): Vector[(Long, Long)] = {
    if (slotCount <= 0L) Vector.empty
    else {
      val n = slotCount.toInt
      val firstItems = prefFirstItems
        .filter(x => x >= 1L && (if (n == 1) x == totalItems else totalItems - x >= (n - 1).toLong))
        .getOrElse(totalItems - (n - 1).toLong)
      val firstAmt = prefFirstAmt
        .filter(a => a >= 0L && (if (n == 1) a == totalAmt else a <= totalAmt))
        .getOrElse(totalAmt)
      if (n == 1) Vector((firstItems, firstAmt))
      else {
        val remItems = totalItems - firstItems
        val remAmt = totalAmt - firstAmt
        val tail = (1 until n).toVector.map { idx =>
          if (idx == 1) (remItems - (n - 2).toLong, remAmt)
          else (1L, 0L)
        }
        (firstItems, firstAmt) +: tail
      }
    }
  }

  def seedPool(testKit: ActorTestKit, s: PoolSeed): SeededPool = {
    val poolId = CustodyPoolId(s"pool-tck-${idCounter.getAndIncrement()}")
    val clockMs = new AtomicLong(1000000L)
    val ref = testKit.spawn(
      CustodyPool(poolId, DefaultSettings, () => Instant.ofEpochMilli(clockMs.get()), autoArmTimers = false)
    )
    val trackedResId = CustodyReservationId(s"res-tracked-${poolId.value}")
    val trackedEntryId = CustodyEntryId(s"ent-tracked-${poolId.value}")
    val trackedBatchId = ProcessBatchId(s"pb-tracked-${poolId.value}")
    var storedAtMs = clockMs.get()
    var leaseExpMs = clockMs.get() + DefaultLeaseTtlMs
    var anyResId: Option[CustodyReservationId] = None
    var seq = 0

    def nextSeq(): Int = { seq += 1; seq }

    def mustRight(res: Either[RejectCode, CustodyPoolView], step: String): CustodyPoolView =
      res.fold(e => throw new IllegalStateException(s"Seed step '$step' failed: $e"), identity)

    if (s.poolPhase != CustodyPoolPhaseNames.Uninitialized) {
      val caps = Map(
        TrackedPartition -> CustodyPartitionCap(s.partitionMaxBatchSlots, s.partitionMaxTotalItems),
        OtherPartition -> CustodyPartitionCap(s.maxBatchSlots, s.maxTotalItems)
      )
      mustRight(
        sendView(
          testKit,
          ref,
          r =>
            InitializePoolCommand(
              poolId,
              CustodyZoneKind.AreaOutputName,
              Some(AreaId("area-tck")),
              s.maxBatchSlots,
              s.maxTotalItems,
              caps,
              SeedOpsActor,
              r
            )
        ),
        "initialize"
      )

      val trackMat =
        s.slotState == CustodySlotStateNames.Occupied || s.slotState == CustodySlotStateNames.LockedForReBatch
      val partOccAllocs = partitionAllocations(
        s.partitionOccupiedSlots,
        s.partitionOccupiedItems,
        s.partitionOccupiedAmountMinor,
        if (trackMat) s.preferredTrackedItems else None,
        if (trackMat) s.preferredTrackedAmount else None
      )
      partOccAllocs.zipWithIndex.foreach { case ((items, amt), idx) =>
        val isTracked = trackMat && idx == 0
        val sId = if (isTracked) TrackedSlot else CustodySlotId(s"slot-po-${nextSeq()}")
        val rId = if (isTracked) trackedResId else CustodyReservationId(s"res-po-${nextSeq()}")
        val eId = if (isTracked) trackedEntryId else CustodyEntryId(s"ent-po-${nextSeq()}")
        val bId = if (isTracked) trackedBatchId else ProcessBatchId(s"pb-po-${nextSeq()}")
        mustRight(
          sendView(
            testKit,
            ref,
            r =>
              ReserveSlotCommand(
                poolId,
                sId,
                TrackedPartition,
                rId,
                bId,
                TrackedWo,
                LotId(s"lot-${bId.value}"),
                OriginalLotId(s"orig-${bId.value}"),
                items,
                amt,
                Some(DefaultLeaseTtlMs),
                duplicateCustodyElsewhere = false,
                r
              )
          ),
          "seed-part-occ-res"
        )
        if (anyResId.isEmpty) anyResId = Some(rId)
        mustRight(
          sendView(
            testKit,
            ref,
            r =>
              ConfirmDepositCommand(
                poolId,
                sId,
                eId,
                rId,
                bId,
                TrackedKey,
                items,
                amt,
                duplicateCustodyElsewhere = false,
                r
              )
          ),
          "seed-part-occ-dep"
        )
        if (isTracked) {
          storedAtMs = clockMs.get()
          if (s.dwellAlertLevel == DwellAlertLevel.WarningName) {
            mustRight(
              sendView(testKit, ref, r => EscalateDwellAlertCommand(poolId, sId, eId, Some(0L), Some(999999L), r)),
              "seed-dwell-warn"
            )
          } else if (s.dwellAlertLevel == DwellAlertLevel.EscalatedName) {
            mustRight(
              sendView(testKit, ref, r => EscalateDwellAlertCommand(poolId, sId, eId, Some(0L), Some(0L), r)),
              "seed-dwell-esc"
            )
          }
          if (s.slotState == CustodySlotStateNames.LockedForReBatch) {
            mustRight(
              sendView(
                testKit,
                ref,
                r => LockEntryForReBatchCommand(poolId, sId, eId, TrackedReBatch, TrackedKey, TrackedWo, r)
              ),
              "seed-lock"
            )
          }
        }
      }

      val otherOccAllocs = partitionAllocations(
        s.occupiedSlots - s.partitionOccupiedSlots,
        s.occupiedItems - s.partitionOccupiedItems,
        s.occupiedAmountMinor - s.partitionOccupiedAmountMinor,
        None,
        None
      )
      otherOccAllocs.foreach { case (items, amt) =>
        val n = nextSeq()
        val sId = CustodySlotId(s"slot-oo-$n")
        val rId = CustodyReservationId(s"res-oo-$n")
        val eId = CustodyEntryId(s"ent-oo-$n")
        val bId = ProcessBatchId(s"pb-oo-$n")
        mustRight(
          sendView(
            testKit,
            ref,
            r =>
              ReserveSlotCommand(
                poolId,
                sId,
                OtherPartition,
                rId,
                bId,
                TrackedWo,
                LotId(s"lot-$n"),
                OriginalLotId(s"orig-$n"),
                items,
                amt,
                Some(DefaultLeaseTtlMs),
                duplicateCustodyElsewhere = false,
                r
              )
          ),
          "seed-other-occ-res"
        )
        if (anyResId.isEmpty) anyResId = Some(rId)
        mustRight(
          sendView(
            testKit,
            ref,
            r =>
              ConfirmDepositCommand(
                poolId,
                sId,
                eId,
                rId,
                bId,
                CustodyKey(s"ck-oo-$n"),
                items,
                amt,
                duplicateCustodyElsewhere = false,
                r
              )
          ),
          "seed-other-occ-dep"
        )
      }

      val trackRes = s.slotState == CustodySlotStateNames.Reserved
      val partResAllocs = partitionAllocations(
        s.partitionReservedSlots,
        s.partitionReservedItems,
        s.partitionReservedAmountMinor,
        if (trackRes) s.preferredTrackedItems else None,
        if (trackRes) s.preferredTrackedAmount else None
      )
      partResAllocs.zipWithIndex.foreach { case ((items, amt), idx) =>
        val isTracked = trackRes && idx == 0
        val sId = if (isTracked) TrackedSlot else CustodySlotId(s"slot-pr-${nextSeq()}")
        val rId = if (isTracked) trackedResId else CustodyReservationId(s"res-pr-${nextSeq()}")
        val bId = if (isTracked) trackedBatchId else ProcessBatchId(s"pb-pr-${nextSeq()}")
        mustRight(
          sendView(
            testKit,
            ref,
            r =>
              ReserveSlotCommand(
                poolId,
                sId,
                TrackedPartition,
                rId,
                bId,
                TrackedWo,
                LotId(s"lot-${bId.value}"),
                OriginalLotId(s"orig-${bId.value}"),
                items,
                amt,
                Some(DefaultLeaseTtlMs),
                duplicateCustodyElsewhere = false,
                r
              )
          ),
          "seed-part-res"
        )
        if (anyResId.isEmpty) anyResId = Some(rId)
        if (isTracked) leaseExpMs = clockMs.get() + DefaultLeaseTtlMs
      }

      val otherResAllocs = partitionAllocations(
        s.reservedSlots - s.partitionReservedSlots,
        s.reservedItems - s.partitionReservedItems,
        s.reservedAmountMinor - s.partitionReservedAmountMinor,
        None,
        None
      )
      otherResAllocs.foreach { case (items, amt) =>
        val n = nextSeq()
        val sId = CustodySlotId(s"slot-or-$n")
        val rId = CustodyReservationId(s"res-or-$n")
        val bId = ProcessBatchId(s"pb-or-$n")
        mustRight(
          sendView(
            testKit,
            ref,
            r =>
              ReserveSlotCommand(
                poolId,
                sId,
                OtherPartition,
                rId,
                bId,
                TrackedWo,
                LotId(s"lot-$n"),
                OriginalLotId(s"orig-$n"),
                items,
                amt,
                Some(DefaultLeaseTtlMs),
                duplicateCustodyElsewhere = false,
                r
              )
          ),
          "seed-other-res"
        )
        if (anyResId.isEmpty) anyResId = Some(rId)
      }

      if (s.poolPhase == CustodyPoolPhaseNames.Draining || s.poolPhase == CustodyPoolPhaseNames.Closed) {
        mustRight(sendView(testKit, ref, r => BeginDrainCommand(poolId, SeedOpsActor, r)), "seed-drain")
      }
      if (s.poolPhase == CustodyPoolPhaseNames.Closed) {
        mustRight(sendView(testKit, ref, r => ClosePoolCommand(poolId, SeedOpsActor, r)), "seed-close")
      }
    }

    if (s.lastComparisonOutcome != DispatchComparisonOutcome.NoneName) {
      val (pL, pR) = s.lastComparisonOutcome match {
        case DispatchComparisonOutcome.LhsFirstName => (2L, 1L)
        case DispatchComparisonOutcome.RhsFirstName => (1L, 2L)
        case _ => (1L, 1L)
      }
      val candL = BatchDispatchCandidate(ProcessBatchId("pb-seed-cmp"), 1L, pL, None, contextAffinity = false, 0L)
      val candR = BatchDispatchCandidate(ProcessBatchId("pb-seed-cmp"), 1L, pR, None, contextAffinity = false, 0L)
      val p = testKit.createTestProbe[Either[RejectCode, DispatchComparisonOutcome]]()
      ref ! EvaluateDispatchPriorityCommand(candL, candR, 1L, p.ref)
      p.receiveMessage().fold(e => throw new IllegalStateException(s"Seed comparison failed: $e"), _ => ())
    }

    SeededPool(poolId, ref, clockMs, trackedResId, trackedEntryId, trackedBatchId, storedAtMs, leaseExpMs, anyResId)
  }

  def viewCaps(v: CustodyPoolView): (Long, Long, Long, Long, Long, Long, Long, Long, Long, Long) = {
    val gSlots = if (v.poolPhase == CustodyPoolPhaseNames.Uninitialized) 1L else v.maxBatchSlots
    val gItems = if (v.poolPhase == CustodyPoolPhaseNames.Uninitialized) 1L else v.maxTotalItems
    val pOpt = v.partitions.get(TrackedPartition)
    val pMaxSlots = pOpt.map(_.maxBatchSlots).getOrElse(1L)
    val pMaxItems = pOpt.map(_.maxTotalItems).getOrElse(1L)
    val pOccSlots = pOpt.map(_.occupiedSlots).getOrElse(0L)
    val pResSlots = pOpt.map(_.reservedSlots).getOrElse(0L)
    val pOccItems = pOpt.map(_.occupiedItems).getOrElse(0L)
    val pResItems = pOpt.map(_.reservedItems).getOrElse(0L)
    val pOccAmt = pOpt.map(_.occupiedAmountMinor).getOrElse(0L)
    val pResAmt = pOpt.map(_.reservedAmountMinor).getOrElse(0L)
    (gSlots, gItems, pMaxSlots, pMaxItems, pOccSlots, pResSlots, pOccItems, pResItems, pOccAmt, pResAmt)
  }

  def executeAndClassify[O](
      testKit: ActorTestKit,
      seeded: SeededPool,
      build: ActorRef[Either[RejectCode, CustodyPoolView]] => CustodyPoolCommand,
      onRejected: String => O,
      onEmitted: String => O,
      onSucceededEmpty: O
  ): O = {
    val beforeCnt = persistedCount(testKit, seeded.poolId)
    val reply = sendView(testKit, seeded.ref, build)
    val delta = persistedDeltaNames(testKit, seeded.poolId, beforeCnt)
    reply match {
      case Left(err) =>
        assert(delta.isEmpty, s"Rejected command persisted unexpected events: $delta")
        onRejected(err.businessCode)
      case Right(_) =>
        delta match {
          case Vector() => onSucceededEmpty
          case Vector(evCls) => onEmitted(evCls)
          case many => throw new IllegalStateException(s"Expected <= 1 event, got $many")
        }
    }
  }
}

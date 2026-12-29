package net.imadz.monarch.persistence.custody

import akka.actor.testkit.typed.scaladsl.ActorTestKit
import akka.actor.typed.ActorRef
import akka.persistence.testkit.scaladsl.{EventSourcedBehaviorTestKit, PersistenceTestKit, SnapshotTestKit}
import com.typesafe.config.ConfigFactory
import net.imadz.monarch.domain._
import net.imadz.monarch.persistence.controlplane.ControlActorContext
import net.imadz.monarch.persistence.custody.CustodyPoolCommand._
import net.imadz.monarch.persistence.custody.CustodyPoolEvent._
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funsuite.AnyFunSuite

import java.time.Instant
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.atomic.AtomicLong
import scala.concurrent.duration._
import scala.jdk.CollectionConverters._

final class CustodyPoolRuntimeHardeningSpec extends AnyFunSuite with BeforeAndAfterAll {

  private val testKit: ActorTestKit = ActorTestKit(
    "CustodyPoolRuntimeHardeningSpec",
    ConfigFactory
      .parseString("akka.actor.allow-java-serialization = off")
      .withFallback(EventSourcedBehaviorTestKit.config)
      .withFallback(ConfigFactory.load("custody-reference.conf"))
  )

  private val idSeq = new AtomicLong(1L)
  private val opsActor = ControlActorContext("ops-hardening", ControlPlaneRole.ControlOperator, "hardening-test")

  override protected def afterAll(): Unit = {
    testKit.shutdownTestKit()
    super.afterAll()
  }

  private def sendCmd(
      ref: ActorRef[CustodyPoolCommand],
      build: ActorRef[Either[RejectCode, CustodyPoolView]] => CustodyPoolCommand
  ): Either[RejectCode, CustodyPoolView] = {
    val probe = testKit.createTestProbe[Either[RejectCode, CustodyPoolView]]()
    ref ! build(probe.ref)
    probe.receiveMessage()
  }

  private def queryView(ref: ActorRef[CustodyPoolCommand]): CustodyPoolView = {
    val probe = testKit.createTestProbe[CustodyPoolView]()
    ref ! GetPoolSnapshot(probe.ref)
    probe.receiveMessage()
  }

  private def initPool(
      ref: ActorRef[CustodyPoolCommand],
      pId: CustodyPoolId,
      partA: CustodyPartitionId,
      zoneKindName: String = CustodyZoneKind.SharedStagingName,
      boundAreaId: Option[AreaId] = None
  ): CustodyPoolView =
    sendCmd(
      ref,
      r =>
        InitializePoolCommand(
          poolId = pId,
          zoneKindName = zoneKindName,
          boundAreaId = boundAreaId,
          maxBatchSlots = 4L,
          maxTotalItems = 100L,
          partitionCaps = Map(partA -> CustodyPartitionCap(4L, 100L)),
          actor = opsActor,
          replyTo = r
        )
    ).fold(e => fail(s"init failed: $e"), identity)

  test(
    "C-05 anti-discard probe: defaultReservationLeaseTtl governs ReserveSlot & RenewReservation when TTL is None and rejects Long.MaxValue overflow"
  ) {
    val partA = CustodyPartitionId("part-ttl")
    val slot1 = CustodySlotId("slot-ttl-1")
    val now = 200000L

    val shortSettings = CustodyPoolSettings
      .create(10.seconds, 60.seconds, 120.seconds, 50, 2)
      .fold(e => fail(e.toString), identity)
    val longSettings = CustodyPoolSettings
      .create(120.seconds, 60.seconds, 120.seconds, 50, 2)
      .fold(e => fail(e.toString), identity)

    val pShort = CustodyPoolId(s"pool-ttl-short-${idSeq.getAndIncrement()}")
    val refShort = testKit.spawn(
      CustodyPool(pShort, shortSettings, () => Instant.ofEpochMilli(now), autoArmTimers = false)
    )
    initPool(refShort, pShort, partA)
    val resShort = sendCmd(
      refShort,
      r =>
        ReserveSlotCommand(
          pShort,
          slot1,
          partA,
          CustodyReservationId("res-s1"),
          ProcessBatchId("pb-s1"),
          WorkOrderId("wo-s1"),
          LotId("lot-s1"),
          OriginalLotId("orig-s1"),
          5L,
          500L,
          leaseTtlMillis = None,
          duplicateCustodyElsewhere = false,
          replyTo = r
        )
    ).fold(e => fail(e.toString), identity)
    assert(resShort.slots(slot1).leaseExpiresAtMillis == Some(now + 10000L))

    val renewShort = sendCmd(
      refShort,
      r =>
        RenewReservationCommand(
          pShort,
          slot1,
          CustodyReservationId("res-s1"),
          ProcessBatchId("pb-s1"),
          newLeaseTtlMillis = None,
          replyTo = r
        )
    ).fold(e => fail(e.toString), identity)
    assert(renewShort.slots(slot1).leaseExpiresAtMillis == Some(now + 10000L))
    testKit.stop(refShort)

    val pLong = CustodyPoolId(s"pool-ttl-long-${idSeq.getAndIncrement()}")
    val clockLong = new AtomicLong(now)
    val refLong = testKit.spawn(
      CustodyPool(pLong, longSettings, () => Instant.ofEpochMilli(clockLong.get()), autoArmTimers = false)
    )
    initPool(refLong, pLong, partA)
    val resLong = sendCmd(
      refLong,
      r =>
        ReserveSlotCommand(
          pLong,
          slot1,
          partA,
          CustodyReservationId("res-l1"),
          ProcessBatchId("pb-l1"),
          WorkOrderId("wo-l1"),
          LotId("lot-l1"),
          OriginalLotId("orig-l1"),
          5L,
          500L,
          leaseTtlMillis = None,
          duplicateCustodyElsewhere = false,
          replyTo = r
        )
    ).fold(e => fail(e.toString), identity)
    assert(resLong.slots(slot1).leaseExpiresAtMillis == Some(now + 120000L))

    // Default TTL must still fail-closed when nowMs + defaultReservationLeaseTtl overflows Long.MaxValue
    clockLong.set(Long.MaxValue - 5000L)
    assert(
      sendCmd(
        refLong,
        r =>
          ReserveSlotCommand(
            pLong,
            CustodySlotId("slot-ttl-ovf"),
            partA,
            CustodyReservationId("res-l-ovf"),
            ProcessBatchId("pb-l-ovf"),
            WorkOrderId("wo-l1"),
            LotId("lot-l1"),
            OriginalLotId("orig-l1"),
            5L,
            500L,
            leaseTtlMillis = None,
            duplicateCustodyElsewhere = false,
            replyTo = r
          )
      ) == Left(RejectCode(RejectDisposition.Harmless, CustodyPoolRejectCodes.InvalidLeaseTtl))
    )
    testKit.stop(refLong)
  }

  test(
    "post-crash recovery with autoArmTimers=true automatically fires CustodyReservationExpired and CustodyDwellAlertEscalated without manual ticks and invokes live-only callbacks"
  ) {
    val pId = CustodyPoolId(s"pool-rec-auto-${idSeq.getAndIncrement()}")
    val partA = CustodyPartitionId("part-auto")
    val slotRes = CustodySlotId("slot-auto-res")
    val slotOcc = CustodySlotId("slot-auto-occ")
    val clockMs = new AtomicLong(100000L)
    val fastSettings = CustodyPoolSettings
      .create(120.millis, 120.millis, 240.millis, 50, 2)
      .fold(e => fail(e.toString), identity)

    // Spawn initially with autoArmTimers=false so no timers fire before simulated crash
    val ref1 = testKit.spawn(
      CustodyPool(pId, fastSettings, () => Instant.ofEpochMilli(clockMs.get()), autoArmTimers = false)
    )
    initPool(ref1, pId, partA)

    sendCmd(
      ref1,
      r =>
        ReserveSlotCommand(
          pId,
          slotRes,
          partA,
          CustodyReservationId("res-auto-1"),
          ProcessBatchId("pb-auto-1"),
          WorkOrderId("wo-auto"),
          LotId("lot-auto-1"),
          OriginalLotId("orig-auto-1"),
          6L,
          600L,
          leaseTtlMillis = None,
          duplicateCustodyElsewhere = false,
          replyTo = r
        )
    ).fold(e => fail(e.toString), identity)

    sendCmd(
      ref1,
      r =>
        ReserveSlotCommand(
          pId,
          slotOcc,
          partA,
          CustodyReservationId("res-auto-2"),
          ProcessBatchId("pb-auto-2"),
          WorkOrderId("wo-auto"),
          LotId("lot-auto-2"),
          OriginalLotId("orig-auto-2"),
          8L,
          800L,
          leaseTtlMillis = Some(60000L),
          duplicateCustodyElsewhere = false,
          replyTo = r
        )
    ).fold(e => fail(e.toString), identity)

    sendCmd(
      ref1,
      r =>
        ConfirmDepositCommand(
          pId,
          slotOcc,
          CustodyEntryId("ent-auto-2"),
          CustodyReservationId("res-auto-2"),
          ProcessBatchId("pb-auto-2"),
          CustodyKey("ck-auto-2"),
          8L,
          800L,
          duplicateCustodyElsewhere = false,
          replyTo = r
        )
    ).fold(e => fail(e.toString), identity)
    testKit.stop(ref1)

    // Advance clock past both lease expiry (120ms) and dwell escalation (240ms), then respawn with autoArmTimers=true
    clockMs.set(100300L)
    val expiredEvents = new CopyOnWriteArrayList[CustodyReservationExpired]()
    val dwellEvents = new CopyOnWriteArrayList[CustodyDwellAlertEscalated]()
    val callbacks = CustodyPoolCallbacks(
      onReservationExpired = ev => { val _ = expiredEvents.add(ev) },
      onDwellAlertEscalated = ev => { val _ = dwellEvents.add(ev) }
    )

    val ref2 = testKit.spawn(
      CustodyPool(
        pId,
        fastSettings,
        () => Instant.ofEpochMilli(clockMs.get()),
        autoArmTimers = true,
        callbacks = callbacks
      )
    )

    val probe = testKit.createTestProbe[CustodyPoolView]()
    probe.awaitAssert(
      {
        ref2 ! GetPoolSnapshot(probe.ref)
        val v = probe.receiveMessage()
        assert(v.slotStateOf(slotRes) == CustodySlotStateNames.Vacant)
        assert(v.dwellAlertLevelOf(slotOcc) == DwellAlertLevel.Escalated)
      },
      3.seconds,
      25.millis
    )

    val persisted = PersistenceTestKit(testKit.system)
      .persistedInStorage(CustodyPool.persistenceIdFor(pId))
      .toVector
    val persistedExpiredIds = persisted.collect { case e: CustodyReservationExpired => e.reservationId }
    val persistedDwellPairs = persisted.collect { case e: CustodyDwellAlertEscalated => (e.entryId, e.newLevel) }
    assert(persistedExpiredIds == Vector(CustodyReservationId("res-auto-1")))
    assert(persistedDwellPairs == Vector((CustodyEntryId("ent-auto-2"), DwellAlertLevel.Escalated)))
    assert(expiredEvents.asScala.map(_.reservationId) == Seq(CustodyReservationId("res-auto-1")))
    assert(
      dwellEvents.asScala.map(e => (e.entryId, e.newLevel)) ==
        Seq((CustodyEntryId("ent-auto-2"), DwellAlertLevel.Escalated))
    )
    testKit.stop(ref2)

    // Respawn a third time: historical replay MUST NOT re-fire callbacks
    val replayExpired = new CopyOnWriteArrayList[CustodyReservationExpired]()
    val replayDwell = new CopyOnWriteArrayList[CustodyDwellAlertEscalated]()
    val ref3 = testKit.spawn(
      CustodyPool(
        pId,
        fastSettings,
        () => Instant.ofEpochMilli(clockMs.get()),
        autoArmTimers = true,
        callbacks = CustodyPoolCallbacks(
          onReservationExpired = ev => { val _ = replayExpired.add(ev) },
          onDwellAlertEscalated = ev => { val _ = replayDwell.add(ev) }
        )
      )
    )
    val finalView = queryView(ref3)
    assert(finalView.slotStateOf(slotRes) == CustodySlotStateNames.Vacant)
    assert(finalView.dwellAlertLevelOf(slotOcc) == DwellAlertLevel.Escalated)
    assert(replayExpired.isEmpty && replayDwell.isEmpty)
    testKit.stop(ref3)
  }

  test(
    "blank identity fields, boundAreaId trimming, clock-backward dwell safety, and overflow-safe derived full predicates"
  ) {
    val pId = CustodyPoolId(s"pool-edge-${idSeq.getAndIncrement()}")
    val partA = CustodyPartitionId("part-edge")
    val slot1 = CustodySlotId("slot-edge-1")
    val clockMs = new AtomicLong(50000L)
    val settings = CustodyPoolSettings
      .create(30.seconds, 60.seconds, 120.seconds, 50, 2)
      .fold(e => fail(e.toString), identity)

    val ref =
      testKit.spawn(CustodyPool(pId, settings, () => Instant.ofEpochMilli(clockMs.get()), autoArmTimers = false))
    val initView = initPool(ref, pId, partA, CustodyZoneKind.AreaOutputName, Some(AreaId("  area-trimmed  ")))
    assert(initView.boundAreaId == Some(AreaId("area-trimmed")))

    // Blank workOrderId, lotId, originalLotId must each reject with CUSTODY_INVALID_BATCH_IDENTITY
    val badBatchIds: Vector[(String, WorkOrderId, LotId, OriginalLotId)] = Vector(
      ("blank-wo", WorkOrderId("  "), LotId("lot-1"), OriginalLotId("orig-1")),
      ("blank-lot", WorkOrderId("wo-1"), LotId("   "), OriginalLotId("orig-1")),
      ("blank-orig", WorkOrderId("wo-1"), LotId("lot-1"), OriginalLotId(""))
    )
    badBatchIds.foreach { case (label, wo, lot, orig) =>
      assert(
        sendCmd(
          ref,
          r =>
            ReserveSlotCommand(
              pId,
              slot1,
              partA,
              CustodyReservationId(s"res-$label"),
              ProcessBatchId(s"pb-$label"),
              wo,
              lot,
              orig,
              5L,
              100L,
              Some(10000L),
              duplicateCustodyElsewhere = false,
              replyTo = r
            )
        ) == Left(RejectCode(RejectDisposition.Harmless, CustodyPoolRejectCodes.InvalidBatchIdentity)),
        s"Expected reject for $label"
      )
    }

    // Reserve + Deposit, then step clock backward (< storedAtMillis): EscalateDwellAlert with warn=0 must NOT fire
    sendCmd(
      ref,
      r =>
        ReserveSlotCommand(
          pId,
          slot1,
          partA,
          CustodyReservationId("res-clk"),
          ProcessBatchId("pb-clk"),
          WorkOrderId("wo-1"),
          LotId("lot-1"),
          OriginalLotId("orig-1"),
          5L,
          100L,
          Some(10000L),
          duplicateCustodyElsewhere = false,
          replyTo = r
        )
    ).fold(e => fail(e.toString), identity)
    sendCmd(
      ref,
      r =>
        ConfirmDepositCommand(
          pId,
          slot1,
          CustodyEntryId("ent-clk"),
          CustodyReservationId("res-clk"),
          ProcessBatchId("pb-clk"),
          CustodyKey("ck-clk"),
          5L,
          100L,
          duplicateCustodyElsewhere = false,
          replyTo = r
        )
    ).fold(e => fail(e.toString), identity)

    clockMs.set(49000L)
    val backwardView = sendCmd(
      ref,
      r => EscalateDwellAlertCommand(pId, slot1, CustodyEntryId("ent-clk"), Some(0L), Some(0L), r)
    ).fold(e => fail(e.toString), identity)
    assert(backwardView.dwellAlertLevelOf(slot1) == DwellAlertLevel.None)
    testKit.stop(ref)

    // Overflow-safe partitionFull and globalFull at extreme Long.MaxValue boundaries
    val extremeSnap = CustodyPartitionSnapshot(
      partitionId = partA,
      maxBatchSlots = 10L,
      maxTotalItems = Long.MaxValue,
      occupiedSlots = 1L,
      reservedSlots = 1L,
      occupiedItems = Long.MaxValue - 10L,
      reservedItems = 20L,
      occupiedAmountMinor = 0L,
      reservedAmountMinor = 0L
    )
    assert(extremeSnap.partitionFull)

    val extremeView = CustodyPoolView(
      poolId = pId,
      poolPhase = CustodyPoolPhaseNames.Active,
      zoneKind = Some(CustodyZoneKind.SharedStaging),
      boundAreaId = None,
      maxBatchSlots = 10L,
      maxTotalItems = Long.MaxValue,
      occupiedSlots = 1L,
      reservedSlots = 1L,
      occupiedItems = Long.MaxValue - 10L,
      reservedItems = 20L,
      occupiedAmountMinor = 0L,
      reservedAmountMinor = 0L,
      partitions = Map(partA -> extremeSnap),
      slots = Map.empty,
      lastComparisonOutcome = None,
      audit = None
    )
    assert(extremeView.globalFull)
  }

  test(
    "RenewReservation is strictly monotonic under backward clock skew and shorter TTL overrides, and recovers cleanly from Protobuf snapshots"
  ) {
    val pId = CustodyPoolId(s"pool-renew-mono-${idSeq.getAndIncrement()}")
    val partA = CustodyPartitionId("part-mono")
    val slot1 = CustodySlotId("slot-mono-1")
    val clockMs = new AtomicLong(100000L)
    val snapshotEveryOne = CustodyPoolSettings
      .create(30.seconds, 60.seconds, 120.seconds, snapshotEvery = 1, keepNSnapshots = 2)
      .fold(e => fail(e.toString), identity)

    val ref1 = testKit.spawn(
      CustodyPool(pId, snapshotEveryOne, () => Instant.ofEpochMilli(clockMs.get()), autoArmTimers = false)
    )
    initPool(ref1, pId, partA)

    val reservedView = sendCmd(
      ref1,
      r =>
        ReserveSlotCommand(
          pId,
          slot1,
          partA,
          CustodyReservationId("res-mono-1"),
          ProcessBatchId("pb-mono-1"),
          WorkOrderId("wo-mono"),
          LotId("lot-mono"),
          OriginalLotId("orig-mono"),
          5L,
          500L,
          leaseTtlMillis = Some(60000L),
          duplicateCustodyElsewhere = false,
          replyTo = r
        )
    ).fold(e => fail(s"reserve failed: $e"), identity)
    assert(reservedView.slots(slot1).leaseExpiresAtMillis == Some(160000L))

    // Backward NTP clock skew (95000 < reservedAtMillis 100000) with short TTL 3000ms MUST NOT shrink lease below 160000L
    clockMs.set(95000L)
    val afterBackwardSkew = sendCmd(
      ref1,
      r =>
        RenewReservationCommand(
          pId,
          slot1,
          CustodyReservationId("res-mono-1"),
          ProcessBatchId("pb-mono-1"),
          newLeaseTtlMillis = Some(3000L),
          replyTo = r
        )
    ).fold(e => fail(s"backward renew failed: $e"), identity)
    assert(afterBackwardSkew.slots(slot1).leaseExpiresAtMillis == Some(160000L))

    // Forward/same clock with shorter TTL override (100000 + 5000 < 160000) MUST NOT shrink active lease
    clockMs.set(100000L)
    val afterShortOverride = sendCmd(
      ref1,
      r =>
        RenewReservationCommand(
          pId,
          slot1,
          CustodyReservationId("res-mono-1"),
          ProcessBatchId("pb-mono-1"),
          newLeaseTtlMillis = Some(5000L),
          replyTo = r
        )
    ).fold(e => fail(s"short override renew failed: $e"), identity)
    assert(afterShortOverride.slots(slot1).leaseExpiresAtMillis == Some(160000L))

    // Ensure real snapshot persistence completed and round-trips through Protobuf CustodyPoolSerializer without poison pill
    val pid = CustodyPool.persistenceIdFor(pId)
    val snapProbe = testKit.createTestProbe[Unit]()
    snapProbe.awaitAssert(
      {
        val snaps = SnapshotTestKit(testKit.system).persistedInStorage(pid)
        assert(snaps.nonEmpty)
        val latest = snaps.last._2 match {
          case st: CustodyPoolState.Active => st
          case other => fail(s"expected Active snapshot, got: $other")
        }
        assert(latest.ledger.reservedBySlot(slot1).reservedAtMillis == 100000L)
        assert(latest.ledger.reservedBySlot(slot1).leaseExpiresAtMillis == 160000L)
        val ser = new CustodyPoolSerializer()
        val decoded = ser.fromBinary(ser.toBinary(latest), ser.manifest(latest))
        assert(decoded == latest)
      },
      3.seconds,
      25.millis
    )

    // Stop and respawn actor to verify Protobuf snapshot recovery succeeds with leaseExpiresAtMillis > reservedAtMillis
    testKit.stop(ref1)
    val ref2 = testKit.spawn(
      CustodyPool(pId, snapshotEveryOne, () => Instant.ofEpochMilli(clockMs.get()), autoArmTimers = false)
    )
    val recovered = queryView(ref2)
    assert(recovered.slotStateOf(slot1) == CustodySlotStateNames.Reserved)
    assert(recovered.slots(slot1).leaseExpiresAtMillis == Some(160000L))

    // Extending beyond existing deadline advances lease monotonically (120000 + 60000 = 180000 > 160000)
    clockMs.set(120000L)
    val extended = sendCmd(
      ref2,
      r =>
        RenewReservationCommand(
          pId,
          slot1,
          CustodyReservationId("res-mono-1"),
          ProcessBatchId("pb-mono-1"),
          newLeaseTtlMillis = Some(60000L),
          replyTo = r
        )
    ).fold(e => fail(s"forward extend failed: $e"), identity)
    assert(extended.slots(slot1).leaseExpiresAtMillis == Some(180000L))
    testKit.stop(ref2)
  }

  test(
    "stale timer ticks on uninitialized/vacant/closed pools, epoch-0 lease bounds, empty partitionCaps, and extreme timer delay clamping"
  ) {
    val pId = CustodyPoolId(s"pool-timer-edge-${idSeq.getAndIncrement()}")
    val partA = CustodyPartitionId("part-te")
    val slot1 = CustodySlotId("slot-te-1")
    val clockMs = new AtomicLong(0L)
    val settings = CustodyPoolSettings
      .create(30.seconds, 60.seconds, 120.seconds, 50, 2)
      .fold(e => fail(e.toString), identity)

    val ref = testKit.spawn(
      CustodyPool(pId, settings, () => Instant.ofEpochMilli(clockMs.get()), autoArmTimers = true)
    )

    // Uninitialized pool ignores LeaseExpiryTimerTick & DwellAlertTimerTick cleanly
    ref ! LeaseExpiryTimerTick(slot1, CustodyReservationId("res-uninit"))
    ref ! DwellAlertTimerTick(slot1, CustodyEntryId("ent-uninit"))
    val uninitView = queryView(ref)
    assert(uninitView.poolPhase == CustodyPoolPhaseNames.Uninitialized)
    assert(!uninitView.canWithdrawForDelivery(slot1))

    // Empty partitionCaps rejected with CUSTODY_INVALID_CAPACITY_CONFIG
    assert(
      sendCmd(
        ref,
        r =>
          InitializePoolCommand(
            poolId = pId,
            zoneKindName = CustodyZoneKind.SharedStagingName,
            boundAreaId = None,
            maxBatchSlots = 4L,
            maxTotalItems = 100L,
            partitionCaps = Map.empty,
            actor = opsActor,
            replyTo = r
          )
      ) == Left(RejectCode(RejectDisposition.Harmless, CustodyPoolRejectCodes.InvalidCapacityConfig))
    )

    initPool(ref, pId, partA)

    // Vacant slot in Active pool ignores stale LeaseExpiryTimerTick & DwellAlertTimerTick
    ref ! LeaseExpiryTimerTick(slot1, CustodyReservationId("res-vacant"))
    ref ! DwellAlertTimerTick(slot1, CustodyEntryId("ent-vacant"))
    assert(queryView(ref).slotStateOf(slot1) == CustodySlotStateNames.Vacant)

    // Reserve at epoch 0 (nowMs <= 0L branch of maxLeaseTtlMillis)
    val resEpoch0 = sendCmd(
      ref,
      r =>
        ReserveSlotCommand(
          pId,
          slot1,
          partA,
          CustodyReservationId("res-e0"),
          ProcessBatchId("pb-e0"),
          WorkOrderId("wo-e0"),
          LotId("lot-e0"),
          OriginalLotId("orig-e0"),
          5L,
          500L,
          leaseTtlMillis = Some(5000L),
          duplicateCustodyElsewhere = false,
          replyTo = r
        )
    ).fold(e => fail(s"reserve at epoch 0 failed: $e"), identity)
    assert(resEpoch0.slots(slot1).leaseExpiresAtMillis == Some(5000L))
    assert(!resEpoch0.canWithdrawForDelivery(slot1))

    // Deposit at extreme timestamp (storedAtMillis > Long.MaxValue - dwellWarningThreshold) to cover armDwellTimer saturation
    clockMs.set(Long.MaxValue - 100L)
    val extremeDeposit = sendCmd(
      ref,
      r =>
        ConfirmDepositCommand(
          pId,
          slot1,
          CustodyEntryId("ent-e0"),
          CustodyReservationId("res-e0"),
          ProcessBatchId("pb-e0"),
          CustodyKey("ck-e0"),
          5L,
          500L,
          duplicateCustodyElsewhere = false,
          replyTo = r
        )
    )
    assert(extremeDeposit == Left(RejectCode(RejectDisposition.Harmless, CustodyPoolRejectCodes.ReservationExpired)))

    // Cancel expired reservation, re-reserve near Long.MaxValue with short TTL, and deposit near Long.MaxValue
    sendCmd(
      ref,
      r =>
        CancelReservationCommand(
          pId,
          slot1,
          CustodyReservationId("res-e0"),
          ProcessBatchId("pb-e0"),
          "reset",
          5L,
          500L,
          r
        )
    ).fold(e => fail(s"cancel failed: $e"), identity)

    clockMs.set(Long.MaxValue - 500L)
    sendCmd(
      ref,
      r =>
        ReserveSlotCommand(
          pId,
          slot1,
          partA,
          CustodyReservationId("res-max"),
          ProcessBatchId("pb-max"),
          WorkOrderId("wo-e0"),
          LotId("lot-e0"),
          OriginalLotId("orig-e0"),
          5L,
          500L,
          leaseTtlMillis = Some(400L),
          duplicateCustodyElsewhere = false,
          replyTo = r
        )
    ).fold(e => fail(s"reserve near max failed: $e"), identity)

    val depMax = sendCmd(
      ref,
      r =>
        ConfirmDepositCommand(
          pId,
          slot1,
          CustodyEntryId("ent-max"),
          CustodyReservationId("res-max"),
          ProcessBatchId("pb-max"),
          CustodyKey("ck-max"),
          5L,
          500L,
          duplicateCustodyElsewhere = false,
          replyTo = r
        )
    ).fold(e => fail(s"deposit near max failed: $e"), identity)
    assert(depMax.canWithdrawForDelivery(slot1))

    // Step clock back to 1000L and send early DwellAlertTimerTick -> targetAtMs=Long.MaxValue, diff > MaxTimerDelayMillis
    clockMs.set(1000L)
    ref ! DwellAlertTimerTick(slot1, CustodyEntryId("ent-max"))
    assert(queryView(ref).dwellAlertLevelOf(slot1) == DwellAlertLevel.None)

    // Drain while occupied -> Draining view still allows withdraw for delivery
    val drainView = sendCmd(ref, r => BeginDrainCommand(pId, opsActor, r)).fold(e => fail(e.toString), identity)
    assert(drainView.poolPhase == CustodyPoolPhaseNames.Draining)
    assert(drainView.canWithdrawForDelivery(slot1))

    // Withdraw and close pool, then verify Closed view and Closed timer ticks
    sendCmd(
      ref,
      r => WithdrawEntryCommand(pId, slot1, CustodyEntryId("ent-max"), CustodyKey("ck-max"), true, 5L, 500L, r)
    ).fold(e => fail(e.toString), identity)
    val closedView = sendCmd(ref, r => ClosePoolCommand(pId, opsActor, r)).fold(e => fail(e.toString), identity)
    assert(closedView.poolPhase == CustodyPoolPhaseNames.Closed)
    assert(!closedView.canWithdrawForDelivery(slot1))

    ref ! LeaseExpiryTimerTick(slot1, CustodyReservationId("res-closed"))
    ref ! DwellAlertTimerTick(slot1, CustodyEntryId("ent-closed"))
    assert(queryView(ref).poolPhase == CustodyPoolPhaseNames.Closed)
    testKit.stop(ref)
  }

  test("CustodyPoolState & CustodySlotRecord accessors and defensive replay branches are deterministic and total") {
    val pId = CustodyPoolId("pool-state-def")
    val partA = CustodyPartitionId("part-a")
    val slot1 = CustodySlotId("slot-1")
    val slotMissing = CustodySlotId("slot-missing")
    val cfg = CustodyPoolConfig(
      poolId = pId,
      zoneKind = CustodyZoneKind.SharedStaging,
      boundAreaId = None,
      maxBatchSlots = 4L,
      maxTotalItems = 100L,
      partitionCaps = Map(partA -> CustodyPartitionCap(4L, 100L))
    )
    val audit = CustodyPoolAudit("ops-1", "state-test", 1000L)
    val res = ReservedSlot(
      slot1,
      CustodyReservationId("r-1"),
      partA,
      ProcessBatchId("pb-1"),
      WorkOrderId("wo-1"),
      LotId("lot-1"),
      OriginalLotId("orig-1"),
      5L,
      500L,
      1000L,
      5000L
    )
    val occ = OccupiedEntry(
      slot1,
      CustodyEntryId("e-1"),
      CustodyReservationId("r-1"),
      partA,
      ProcessBatchId("pb-1"),
      WorkOrderId("wo-1"),
      LotId("lot-1"),
      OriginalLotId("orig-1"),
      CustodyKey("ck-1"),
      5L,
      500L,
      2000L,
      DwellAlertLevel.None,
      None
    )
    val locked = LockedForReBatchEntry(occ, ReBatchId("rb-1"), 2500L)

    // CustodySlotRecord derived predicates
    assert(!res.slotHoldsMaterial && res.leaseTimerArmed && !res.dwellTimerArmed)
    assert(occ.slotHoldsMaterial && !occ.leaseTimerArmed && occ.dwellTimerArmed)
    assert(locked.slotHoldsMaterial && !locked.leaseTimerArmed && locked.dwellTimerArmed)

    // VacantLifecycleState accessors on Uninitialized and Closed
    val uninit = CustodyPoolState.Uninitialized(pId)
    assert(uninit.poolId == pId)
    assert(uninit.occupiedItems == 0L && uninit.reservedItems == 0L)
    assert(uninit.occupiedAmountMinor == 0L && uninit.reservedAmountMinor == 0L)

    val drainEv = CustodyPoolDrainStarted(pId, "ops-1", "drain", 1001L)
    val cancelEv = CustodyReservationCancelled(
      pId,
      slot1,
      CustodyReservationId("r-1"),
      partA,
      ProcessBatchId("pb-1"),
      5L,
      500L,
      "c",
      1002L
    )
    val withdrawEv =
      CustodyEntryWithdrawn(pId, slot1, CustodyEntryId("e-1"), partA, ProcessBatchId("pb-1"), 5L, 500L, 1003L)
    assert(uninit.applyEvent(drainEv) == uninit)
    assert(uninit.applyEvent(cancelEv) == uninit)
    assert(uninit.applyEvent(withdrawEv) == uninit)

    val closed = CustodyPoolState.Closed(cfg, audit)
    assert(closed.poolId == pId)
    assert(closed.occupiedItems == 0L && closed.reservedItems == 0L)
    assert(closed.occupiedAmountMinor == 0L && closed.reservedAmountMinor == 0L)
    assert(closed.applyEvent(drainEv) == closed)
    assert(closed.applyEvent(cancelEv) == closed)
    assert(closed.applyEvent(withdrawEv) == closed)

    // Operational defensive replay no-ops
    val activeWithOcc = CustodyPoolState.Active(cfg, CustodyPoolLedger(Map.empty, Map(slot1 -> occ)), audit)
    assert(activeWithOcc.poolId == pId)
    val initEv = CustodyPoolInitialized(
      pId,
      CustodyZoneKind.SharedStaging,
      None,
      4L,
      100L,
      cfg.partitionCaps,
      "ops-1",
      "dup",
      1004L
    )
    assert(activeWithOcc.applyEvent(initEv) == activeWithOcc)
    assert(
      activeWithOcc.applyEvent(
        CustodyReservationRenewed(pId, slotMissing, CustodyReservationId("r-x"), ProcessBatchId("pb-x"), 9000L, 1005L)
      ) == activeWithOcc
    )
    assert(
      activeWithOcc.applyEvent(
        CustodyEntryLockedForReBatch(
          pId,
          slotMissing,
          CustodyEntryId("e-x"),
          ReBatchId("rb-x"),
          WorkOrderId("wo-1"),
          1006L
        )
      ) == activeWithOcc
    )
    assert(
      activeWithOcc.applyEvent(
        CustodyReBatchLockReleased(pId, slot1, CustodyEntryId("e-1"), ReBatchId("rb-1"), "not-locked", 1007L)
      ) == activeWithOcc
    )
    assert(
      activeWithOcc.applyEvent(
        CustodyReBatchLockReleased(pId, slotMissing, CustodyEntryId("e-x"), ReBatchId("rb-x"), "missing", 1008L)
      ) == activeWithOcc
    )
    assert(
      activeWithOcc.applyEvent(
        CustodyDwellAlertEscalated(pId, slotMissing, CustodyEntryId("e-x"), DwellAlertLevel.Warning, 1009L)
      ) == activeWithOcc
    )

    val activeWithLocked = CustodyPoolState.Active(cfg, CustodyPoolLedger(Map.empty, Map(slot1 -> locked)), audit)
    assert(
      activeWithLocked.applyEvent(
        CustodyEntryLockedForReBatch(pId, slot1, CustodyEntryId("e-1"), ReBatchId("rb-2"), WorkOrderId("wo-1"), 1010L)
      ) == activeWithLocked
    )
  }

  test(
    "exact boundary hardening: isCapacityFull, timer math, default autoArmTimers, exact lease expiry, mixed occ+res caps, and single-neg dwell threshold"
  ) {
    // 1. Single-source isCapacityFull boundary matrix
    assert(!CustodyPoolLedger.isCapacityFull(0L, 0L, 0L, 0L, 0L, 10L))
    assert(CustodyPoolLedger.isCapacityFull(0L, 3L, 3L, 0L, 1L, 10L))
    assert(CustodyPoolLedger.isCapacityFull(2L, 1L, 3L, 1L, 1L, 10L))
    assert(CustodyPoolLedger.isCapacityFull(0L, 1L, 5L, 0L, 10L, 10L))
    assert(CustodyPoolLedger.isCapacityFull(1L, 1L, 5L, 6L, 4L, 10L))
    assert(!CustodyPoolLedger.isCapacityFull(1L, 1L, 3L, 4L, 5L, 10L))

    // 2. Pure timer helper math & equal warning/escalation settings boundary
    val equalThreshSettings = CustodyPoolSettings
      .create(10.seconds, 20.seconds, 20.seconds, 10, 2)
      .fold(e => fail(s"equal dwell thresholds must be valid: $e"), identity)
    assert(equalThreshSettings.dwellWarningThreshold == 20.seconds)

    val settings = CustodyPoolSettings
      .create(30.seconds, 60.seconds, 120.seconds, 50, 2)
      .fold(e => fail(e.toString), identity)
    assert(CustodyTimerMath.safeDelayMillis(100L, 100L) == 1L)
    assert(CustodyTimerMath.safeDelayMillis(105L, 100L) == 5L)
    assert(CustodyTimerMath.safeDelayMillis(Long.MaxValue, -10L) == CustodyTimerMath.MaxTimerDelayMillis)
    assert(
      CustodyTimerMath.safeDelayMillis(100L + CustodyTimerMath.MaxTimerDelayMillis + 1L, 100L) ==
        CustodyTimerMath.MaxTimerDelayMillis
    )
    assert(CustodyPool.dwellTargetAtMillis(1000L, DwellAlertLevel.None, settings) == 61000L)
    assert(CustodyPool.dwellTargetAtMillis(1000L, DwellAlertLevel.Warning, settings) == 121000L)
    assert(CustodyPool.dwellTargetAtMillis(Long.MaxValue - 10L, DwellAlertLevel.None, settings) == Long.MaxValue)

    // 3. Default autoArmTimers = true (omitted parameter) automatically expires reservation
    val pAuto = CustodyPoolId(s"pool-default-auto-${idSeq.getAndIncrement()}")
    val partA = CustodyPartitionId("part-a")
    val partB = CustodyPartitionId("part-b")
    val slot1 = CustodySlotId("slot-1")
    val slot2 = CustodySlotId("slot-2")
    val slot3 = CustodySlotId("slot-3")
    val autoClock = new AtomicLong(1000L)
    val fastSettings = CustodyPoolSettings
      .create(60.millis, 60.millis, 120.millis, 50, 2)
      .fold(e => fail(e.toString), identity)
    val refAuto = testKit.spawn(CustodyPool(pAuto, fastSettings, () => Instant.ofEpochMilli(autoClock.get())))
    initPool(refAuto, pAuto, partA)
    sendCmd(
      refAuto,
      r =>
        ReserveSlotCommand(
          pAuto,
          slot1,
          partA,
          CustodyReservationId("res-def-auto"),
          ProcessBatchId("pb-def-auto"),
          WorkOrderId("wo-a"),
          LotId("lot-a"),
          OriginalLotId("orig-a"),
          2L,
          20L,
          leaseTtlMillis = None,
          duplicateCustodyElsewhere = false,
          replyTo = r
        )
    ).fold(e => fail(e.toString), identity)
    autoClock.set(1100L)
    val autoProbe = testKit.createTestProbe[CustodyPoolView]()
    autoProbe.awaitAssert(
      {
        refAuto ! GetPoolSnapshot(autoProbe.ref)
        assert(autoProbe.receiveMessage().slotStateOf(slot1) == CustodySlotStateNames.Vacant)
      },
      2.seconds,
      25.millis
    )
    testKit.stop(refAuto)

    // 4. InitializePool non-empty wrong poolId & maxBatchSlots=0 with valid partitionCaps
    val pInit = CustodyPoolId(s"pool-init-edge-${idSeq.getAndIncrement()}")
    val refInit =
      testKit.spawn(CustodyPool(pInit, settings, () => Instant.ofEpochMilli(1000L), autoArmTimers = false))
    assert(
      sendCmd(
        refInit,
        r =>
          InitializePoolCommand(
            poolId = CustodyPoolId("non-empty-wrong-id"),
            zoneKindName = CustodyZoneKind.SharedStagingName,
            boundAreaId = None,
            maxBatchSlots = 4L,
            maxTotalItems = 100L,
            partitionCaps = Map(partA -> CustodyPartitionCap(4L, 100L)),
            actor = opsActor,
            replyTo = r
          )
      ) == Left(RejectCode(RejectDisposition.Harmless, CustodyPoolRejectCodes.InvalidPoolId))
    )
    assert(
      sendCmd(
        refInit,
        r =>
          InitializePoolCommand(
            poolId = pInit,
            zoneKindName = CustodyZoneKind.SharedStagingName,
            boundAreaId = None,
            maxBatchSlots = 0L,
            maxTotalItems = 10L,
            partitionCaps = Map(partA -> CustodyPartitionCap(1L, 1L)),
            actor = opsActor,
            replyTo = r
          )
      ) == Left(RejectCode(RejectDisposition.Harmless, CustodyPoolRejectCodes.InvalidCapacityConfig))
    )
    testKit.stop(refInit)

    // 5. Exact boundaries: negative clock, exact maxLeaseTtl, exact remainingAmountHeadroom, exact leaseExpiresAtMillis
    val pBnd = CustodyPoolId(s"pool-bnd-${idSeq.getAndIncrement()}")
    val bndClock = new AtomicLong(-5L)
    val refBnd =
      testKit.spawn(CustodyPool(pBnd, settings, () => Instant.ofEpochMilli(bndClock.get()), autoArmTimers = false))
    initPool(refBnd, pBnd, partA)

    // Reserve at negative clock with exact remainingAmountHeadroom = Long.MaxValue
    val resMaxAmt = sendCmd(
      refBnd,
      r =>
        ReserveSlotCommand(
          pBnd,
          slot1,
          partA,
          CustodyReservationId("res-max-amt"),
          ProcessBatchId("pb-max-amt"),
          WorkOrderId("wo-b"),
          LotId("lot-b"),
          OriginalLotId("orig-b"),
          1L,
          Long.MaxValue,
          leaseTtlMillis = Some(1000L),
          duplicateCustodyElsewhere = false,
          replyTo = r
        )
    ).fold(e => fail(s"reserve at -5ms with max amount failed: $e"), identity)
    assert(resMaxAmt.reservedAmountMinor == Long.MaxValue)
    assert(resMaxAmt.slots(slot1).leaseExpiresAtMillis == Some(995L))

    // At exact expiration timestamp (nowMs == leaseExpiresAtMillis == 995L): Renew & Confirm reject; Expire succeeds
    bndClock.set(995L)
    assert(
      sendCmd(
        refBnd,
        r =>
          RenewReservationCommand(
            pBnd,
            slot1,
            CustodyReservationId("res-max-amt"),
            ProcessBatchId("pb-max-amt"),
            Some(500L),
            r
          )
      ) == Left(RejectCode(RejectDisposition.Harmless, CustodyPoolRejectCodes.ReservationExpired))
    )
    assert(
      sendCmd(
        refBnd,
        r =>
          ConfirmDepositCommand(
            pBnd,
            slot1,
            CustodyEntryId("ent-exp"),
            CustodyReservationId("res-max-amt"),
            ProcessBatchId("pb-max-amt"),
            CustodyKey("ck-exp"),
            1L,
            Long.MaxValue,
            duplicateCustodyElsewhere = false,
            replyTo = r
          )
      ) == Left(RejectCode(RejectDisposition.Harmless, CustodyPoolRejectCodes.ReservationExpired))
    )
    val expiredAtEq = sendCmd(
      refBnd,
      r => ExpireReservationCommand(pBnd, slot1, CustodyReservationId("res-max-amt"), 1L, Long.MaxValue, r)
    ).fold(e => fail(s"expire at exact boundary failed: $e"), identity)
    assert(expiredAtEq.slotStateOf(slot1) == CustodySlotStateNames.Vacant)

    // Reserve at Long.MaxValue - 5000L with exact maxLeaseTtlMillis = 5000L -> succeeds, then tick expires at Long.MaxValue
    bndClock.set(Long.MaxValue - 5000L)
    val resExactTtl = sendCmd(
      refBnd,
      r =>
        ReserveSlotCommand(
          pBnd,
          slot1,
          partA,
          CustodyReservationId("res-exact-ttl"),
          ProcessBatchId("pb-exact-ttl"),
          WorkOrderId("wo-b"),
          LotId("lot-b"),
          OriginalLotId("orig-b"),
          1L,
          10L,
          leaseTtlMillis = Some(5000L),
          duplicateCustodyElsewhere = false,
          replyTo = r
        )
    ).fold(e => fail(s"exact maxLeaseTtl failed: $e"), identity)
    assert(resExactTtl.slots(slot1).leaseExpiresAtMillis == Some(Long.MaxValue))

    bndClock.set(Long.MaxValue)
    refBnd ! LeaseExpiryTimerTick(slot1, CustodyReservationId("res-exact-ttl"))
    assert(queryView(refBnd).slotStateOf(slot1) == CustodySlotStateNames.Vacant)

    // Single negative warningThresholdMillis with positive escalationThresholdMillis -> CUSTODY_INVALID_DWELL_THRESHOLDS
    bndClock.set(1000L)
    sendCmd(
      refBnd,
      r =>
        ReserveSlotCommand(
          pBnd,
          slot1,
          partA,
          CustodyReservationId("res-dwl"),
          ProcessBatchId("pb-dwl"),
          WorkOrderId("wo-b"),
          LotId("lot-b"),
          OriginalLotId("orig-b"),
          1L,
          10L,
          Some(5000L),
          false,
          r
        )
    ).fold(e => fail(e.toString), identity)
    sendCmd(
      refBnd,
      r =>
        ConfirmDepositCommand(
          pBnd,
          slot1,
          CustodyEntryId("ent-dwl"),
          CustodyReservationId("res-dwl"),
          ProcessBatchId("pb-dwl"),
          CustodyKey("ck-dwl"),
          1L,
          10L,
          false,
          r
        )
    ).fold(e => fail(e.toString), identity)
    assert(
      sendCmd(
        refBnd,
        r => EscalateDwellAlertCommand(pBnd, slot1, CustodyEntryId("ent-dwl"), Some(-1L), Some(100L), r)
      ) ==
        Left(RejectCode(RejectDisposition.Harmless, CustodyPoolRejectCodes.InvalidDwellThresholds))
    )
    testKit.stop(refBnd)

    // 6. Mixed occupied + reserved global and partition slot cap boundaries
    val pCapGlobal = CustodyPoolId(s"pool-cap-g-${idSeq.getAndIncrement()}")
    val refCapG =
      testKit.spawn(CustodyPool(pCapGlobal, settings, () => Instant.ofEpochMilli(1000L), autoArmTimers = false))
    sendCmd(
      refCapG,
      r =>
        InitializePoolCommand(
          pCapGlobal,
          CustodyZoneKind.SharedStagingName,
          None,
          maxBatchSlots = 2L,
          maxTotalItems = 100L,
          partitionCaps = Map(partA -> CustodyPartitionCap(2L, 100L), partB -> CustodyPartitionCap(2L, 100L)),
          opsActor,
          r
        )
    ).fold(e => fail(e.toString), identity)
    sendCmd(
      refCapG,
      r =>
        ReserveSlotCommand(
          pCapGlobal,
          slot1,
          partA,
          CustodyReservationId("r-g1"),
          ProcessBatchId("pb-g1"),
          WorkOrderId("wo"),
          LotId("l1"),
          OriginalLotId("ol1"),
          1L,
          1L,
          Some(5000L),
          false,
          r
        )
    ).fold(e => fail(e.toString), identity)
    sendCmd(
      refCapG,
      r =>
        ConfirmDepositCommand(
          pCapGlobal,
          slot1,
          CustodyEntryId("e-g1"),
          CustodyReservationId("r-g1"),
          ProcessBatchId("pb-g1"),
          CustodyKey("k-g1"),
          1L,
          1L,
          false,
          r
        )
    ).fold(e => fail(e.toString), identity)
    sendCmd(
      refCapG,
      r =>
        ReserveSlotCommand(
          pCapGlobal,
          slot2,
          partB,
          CustodyReservationId("r-g2"),
          ProcessBatchId("pb-g2"),
          WorkOrderId("wo"),
          LotId("l2"),
          OriginalLotId("ol2"),
          1L,
          1L,
          Some(5000L),
          false,
          r
        )
    ).fold(e => fail(e.toString), identity)
    assert(
      sendCmd(
        refCapG,
        r =>
          ReserveSlotCommand(
            pCapGlobal,
            slot3,
            partA,
            CustodyReservationId("r-g3"),
            ProcessBatchId("pb-g3"),
            WorkOrderId("wo"),
            LotId("l3"),
            OriginalLotId("ol3"),
            1L,
            1L,
            Some(5000L),
            false,
            r
          )
      ) == Left(RejectCode(RejectDisposition.Harmless, CustodyPoolRejectCodes.PoolFull))
    )
    testKit.stop(refCapG)

    val pCapPart = CustodyPoolId(s"pool-cap-p-${idSeq.getAndIncrement()}")
    val refCapP =
      testKit.spawn(CustodyPool(pCapPart, settings, () => Instant.ofEpochMilli(1000L), autoArmTimers = false))
    sendCmd(
      refCapP,
      r =>
        InitializePoolCommand(
          pCapPart,
          CustodyZoneKind.SharedStagingName,
          None,
          maxBatchSlots = 5L,
          maxTotalItems = 100L,
          partitionCaps = Map(partA -> CustodyPartitionCap(2L, 100L)),
          opsActor,
          r
        )
    ).fold(e => fail(e.toString), identity)
    sendCmd(
      refCapP,
      r =>
        ReserveSlotCommand(
          pCapPart,
          slot1,
          partA,
          CustodyReservationId("r-p1"),
          ProcessBatchId("pb-p1"),
          WorkOrderId("wo"),
          LotId("l1"),
          OriginalLotId("ol1"),
          1L,
          1L,
          Some(5000L),
          false,
          r
        )
    ).fold(e => fail(e.toString), identity)
    sendCmd(
      refCapP,
      r =>
        ConfirmDepositCommand(
          pCapPart,
          slot1,
          CustodyEntryId("e-p1"),
          CustodyReservationId("r-p1"),
          ProcessBatchId("pb-p1"),
          CustodyKey("k-p1"),
          1L,
          1L,
          false,
          r
        )
    ).fold(e => fail(e.toString), identity)
    sendCmd(
      refCapP,
      r =>
        ReserveSlotCommand(
          pCapPart,
          slot2,
          partA,
          CustodyReservationId("r-p2"),
          ProcessBatchId("pb-p2"),
          WorkOrderId("wo"),
          LotId("l2"),
          OriginalLotId("ol2"),
          1L,
          1L,
          Some(5000L),
          false,
          r
        )
    ).fold(e => fail(e.toString), identity)
    assert(
      sendCmd(
        refCapP,
        r =>
          ReserveSlotCommand(
            pCapPart,
            slot3,
            partA,
            CustodyReservationId("r-p3"),
            ProcessBatchId("pb-p3"),
            WorkOrderId("wo"),
            LotId("l3"),
            OriginalLotId("ol3"),
            1L,
            1L,
            Some(5000L),
            false,
            r
          )
      ) == Left(RejectCode(RejectDisposition.Harmless, CustodyPoolRejectCodes.PartitionFull))
    )
    testKit.stop(refCapP)
  }
}

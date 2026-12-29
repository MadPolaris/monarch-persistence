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
      .map(_.getClass.getSimpleName)
    assert(persisted.contains("CustodyReservationExpired"))
    assert(persisted.contains("CustodyDwellAlertEscalated"))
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
}

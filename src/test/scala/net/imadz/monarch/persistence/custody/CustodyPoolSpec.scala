package net.imadz.monarch.persistence.custody

import akka.actor.testkit.typed.scaladsl.ActorTestKit
import akka.actor.typed.ActorRef
import akka.persistence.testkit.scaladsl.{EventSourcedBehaviorTestKit, PersistenceTestKit}
import com.typesafe.config.ConfigFactory
import net.imadz.monarch.domain._
import net.imadz.monarch.persistence.controlplane.ControlActorContext
import net.imadz.monarch.persistence.custody.CustodyPoolCommand._
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funsuite.AnyFunSuite

import java.time.Instant
import java.util.concurrent.atomic.AtomicLong
import scala.concurrent.duration._
import scala.util.Random

final class CustodyPoolSpec extends AnyFunSuite with BeforeAndAfterAll {

  private val testKit: ActorTestKit = ActorTestKit(
    "CustodyPoolSpec",
    ConfigFactory
      .parseString("akka.actor.allow-java-serialization = off")
      .withFallback(EventSourcedBehaviorTestKit.config)
      .withFallback(ConfigFactory.load("custody-reference.conf"))
  )

  private val idSeq = new AtomicLong(1L)
  private val opsActor = ControlActorContext("ops-1", ControlPlaneRole.ControlOperator, "pool-operation")
  private val readOnlyActor = ControlActorContext("viewer-1", ControlPlaneRole.MonitorReadOnly, "read-only")

  private def defaultSettings: CustodyPoolSettings =
    CustodyPoolSettings
      .create(
        defaultReservationLeaseTtl = 30.seconds,
        dwellWarningThreshold = 60.seconds,
        dwellEscalationThreshold = 120.seconds,
        snapshotEvery = 50,
        keepNSnapshots = 2
      )
      .fold(e => fail(s"Unexpected settings error: $e"), identity)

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

  test("CustodyPoolSettings.create enforces single-field parameterized bounds (zero hardcoded defaults, §9.3)") {
    assert(
      CustodyPoolSettings.create(0.millis, 10.seconds, 20.seconds, 10, 2) ==
        Left(
          RejectCode(
            RejectDisposition.Harmless,
            s"${CustodyPoolRejectCodes.InvalidSettings}:defaultReservationLeaseTtl"
          )
        )
    )
    assert(
      CustodyPoolSettings.create(10.seconds, 0.millis, 20.seconds, 10, 2) ==
        Left(RejectCode(RejectDisposition.Harmless, s"${CustodyPoolRejectCodes.InvalidSettings}:dwellWarningThreshold"))
    )
    assert(
      CustodyPoolSettings.create(10.seconds, 10.seconds, 0.millis, 10, 2) ==
        Left(
          RejectCode(RejectDisposition.Harmless, s"${CustodyPoolRejectCodes.InvalidSettings}:dwellEscalationThreshold")
        )
    )
    assert(
      CustodyPoolSettings.create(10.seconds, 30.seconds, 20.seconds, 10, 2) ==
        Left(RejectCode(RejectDisposition.Harmless, CustodyPoolRejectCodes.InvalidDwellThresholds))
    )
    assert(
      CustodyPoolSettings.create(10.seconds, 10.seconds, 20.seconds, 0, 2) ==
        Left(RejectCode(RejectDisposition.Harmless, s"${CustodyPoolRejectCodes.InvalidSettings}:snapshotEvery"))
    )
    assert(
      CustodyPoolSettings.create(10.seconds, 10.seconds, 20.seconds, 10, 0) ==
        Left(RejectCode(RejectDisposition.Harmless, s"${CustodyPoolRejectCodes.InvalidSettings}:keepNSnapshots"))
    )
  }

  test(
    "end-to-end Reserve -> Renew -> Deposit -> Dwell Escalate -> Lock -> Release -> Consume -> Drain -> Close with Statechart derivedFields"
  ) {
    val pId = CustodyPoolId(s"pool-e2e-${idSeq.getAndIncrement()}")
    val partA = CustodyPartitionId("part-a")
    val partB = CustodyPartitionId("part-b")
    val slot1 = CustodySlotId("slot-1")
    val slot2 = CustodySlotId("slot-2")
    val clockMs = new AtomicLong(100000L)
    val ref =
      testKit.spawn(CustodyPool(pId, defaultSettings, () => Instant.ofEpochMilli(clockMs.get()), autoArmTimers = false))

    val initView = sendCmd(
      ref,
      r =>
        InitializePoolCommand(
          poolId = pId,
          zoneKindName = CustodyZoneKind.AreaOutputName,
          boundAreaId = Some(AreaId("area-1")),
          maxBatchSlots = 3L,
          maxTotalItems = 100L,
          partitionCaps = Map(
            partA -> CustodyPartitionCap(2L, 60L),
            partB -> CustodyPartitionCap(2L, 50L)
          ),
          actor = opsActor,
          replyTo = r
        )
    ).fold(e => fail(s"init failed: $e"), identity)
    assert(initView.poolPhase == CustodyPoolPhaseNames.Active)
    assert(initView.poolEmpty)
    assert(!initView.hasActiveReservations)
    assert(!initView.hasOccupiedEntries)
    assert(!initView.globalFull)
    assert(!initView.canWithdrawForDelivery(slot1))

    // Reserve slot1 in partA
    val resView = sendCmd(
      ref,
      r =>
        ReserveSlotCommand(
          pId,
          slot1,
          partA,
          CustodyReservationId("res-1"),
          ProcessBatchId("pb-1"),
          WorkOrderId("wo-1"),
          LotId("lot-1"),
          OriginalLotId("orig-1"),
          itemCount = 40L,
          amountMinor = 4000L,
          leaseTtlMillis = Some(20000L),
          duplicateCustodyElsewhere = false,
          replyTo = r
        )
    ).fold(e => fail(s"reserve failed: $e"), identity)
    assert(resView.reservedSlots == 1L && resView.reservedItems == 40L && resView.reservedAmountMinor == 4000L)
    assert(resView.hasActiveReservations && !resView.poolEmpty)
    assert(resView.slots(slot1).leaseTimerArmed && !resView.slots(slot1).dwellTimerArmed)

    // Renew reservation extends lease without mutating counters
    clockMs.set(110000L)
    val renewView = sendCmd(
      ref,
      r => RenewReservationCommand(pId, slot1, CustodyReservationId("res-1"), ProcessBatchId("pb-1"), Some(30000L), r)
    ).fold(e => fail(s"renew failed: $e"), identity)
    assert(renewView.slots(slot1).leaseExpiresAtMillis == Some(140000L))
    assert(renewView.reservedSlots == 1L && renewView.reservedItems == 40L && renewView.reservedAmountMinor == 4000L)

    // Partition item cap enforcement: 40 + 25 = 65 > 60 in partA -> CUSTODY_PARTITION_FULL
    assert(
      sendCmd(
        ref,
        r =>
          ReserveSlotCommand(
            pId,
            slot2,
            partA,
            CustodyReservationId("res-2"),
            ProcessBatchId("pb-2"),
            WorkOrderId("wo-1"),
            LotId("lot-2"),
            OriginalLotId("orig-2"),
            itemCount = 25L,
            amountMinor = 2500L,
            leaseTtlMillis = Some(20000L),
            duplicateCustodyElsewhere = false,
            replyTo = r
          )
      ) == Left(RejectCode(RejectDisposition.Harmless, CustodyPoolRejectCodes.PartitionFull))
    )

    // Confirm deposit converts reserved -> occupied with exact dual-dimension conservation
    clockMs.set(120000L)
    val depView = sendCmd(
      ref,
      r =>
        ConfirmDepositCommand(
          pId,
          slot1,
          CustodyEntryId("entry-1"),
          CustodyReservationId("res-1"),
          ProcessBatchId("pb-1"),
          CustodyKey("ckey-1"),
          depositedItemCount = 40L,
          depositedAmountMinor = 4000L,
          duplicateCustodyElsewhere = false,
          replyTo = r
        )
    ).fold(e => fail(s"deposit failed: $e"), identity)
    assert(depView.reservedSlots == 0L && depView.occupiedSlots == 1L)
    assert(depView.occupiedItems == 40L && depView.occupiedAmountMinor == 4000L)
    assert(depView.canWithdrawForDelivery(slot1))
    assert(depView.slots(slot1).slotHoldsMaterial && depView.slots(slot1).dwellTimerArmed)

    // Idempotent deposit retry emits 0 new journal events
    val pid = CustodyPool.persistenceIdFor(pId)
    val beforeIdemEvents = PersistenceTestKit(testKit.system).persistedInStorage(pid).size
    val idemView = sendCmd(
      ref,
      r =>
        ConfirmDepositCommand(
          pId,
          slot1,
          CustodyEntryId("entry-1"),
          CustodyReservationId("res-1"),
          ProcessBatchId("pb-1"),
          CustodyKey("ckey-1"),
          depositedItemCount = 40L,
          depositedAmountMinor = 4000L,
          duplicateCustodyElsewhere = false,
          replyTo = r
        )
    ).fold(e => fail(s"idempotent deposit failed: $e"), identity)
    assert(idemView == depView)
    assert(PersistenceTestKit(testKit.system).persistedInStorage(pid).size == beforeIdemEvents)

    // Dwell escalation: None -> Warning (NEVER evicts material or mutates capacity)
    clockMs.set(185000L)
    val warnView = sendCmd(
      ref,
      r => EscalateDwellAlertCommand(pId, slot1, CustodyEntryId("entry-1"), None, None, r)
    ).fold(e => fail(s"dwell warn failed: $e"), identity)
    assert(warnView.dwellAlertLevelOf(slot1) == DwellAlertLevel.Warning)
    assert(warnView.occupiedSlots == 1L && warnView.occupiedItems == 40L && warnView.occupiedAmountMinor == 4000L)
    assert(warnView.slots(slot1).dwellTimerArmed)

    // Lock for ReBatch preserves dwellAlertLevel & fences WithdrawEntry
    val lockView = sendCmd(
      ref,
      r =>
        LockEntryForReBatchCommand(
          pId,
          slot1,
          CustodyEntryId("entry-1"),
          ReBatchId("rb-1"),
          CustodyKey("ckey-1"),
          WorkOrderId("wo-1"),
          r
        )
    ).fold(e => fail(s"lock failed: $e"), identity)
    assert(lockView.slotStateOf(slot1) == CustodySlotStateNames.LockedForReBatch)
    assert(lockView.dwellAlertLevelOf(slot1) == DwellAlertLevel.Warning)
    assert(!lockView.canWithdrawForDelivery(slot1))

    // Withdraw blocked while locked
    assert(
      sendCmd(
        ref,
        r =>
          WithdrawEntryCommand(
            pId,
            slot1,
            CustodyEntryId("entry-1"),
            CustodyKey("ckey-1"),
            destinationAuthorized = true,
            40L,
            4000L,
            r
          )
      ) == Left(RejectCode(RejectDisposition.Harmless, CustodyPoolRejectCodes.EntryLockedForReBatch))
    )

    // Same-owner idempotent lock retry emits 0 new events; foreign owner rejected
    val beforeIdemLock = PersistenceTestKit(testKit.system).persistedInStorage(pid).size
    assert(
      sendCmd(
        ref,
        r =>
          LockEntryForReBatchCommand(
            pId,
            slot1,
            CustodyEntryId("entry-1"),
            ReBatchId("rb-1"),
            CustodyKey("ckey-1"),
            WorkOrderId("wo-1"),
            r
          )
      ) == Right(lockView)
    )
    assert(PersistenceTestKit(testKit.system).persistedInStorage(pid).size == beforeIdemLock)
    assert(
      sendCmd(
        ref,
        r =>
          LockEntryForReBatchCommand(
            pId,
            slot1,
            CustodyEntryId("entry-1"),
            ReBatchId("rb-other"),
            CustodyKey("ckey-1"),
            WorkOrderId("wo-1"),
            r
          )
      ) == Left(RejectCode(RejectDisposition.Harmless, CustodyPoolRejectCodes.EntryAlreadyLocked))
    )

    // Escalate Warning -> Escalated while LockedForReBatch
    clockMs.set(250000L)
    val escView = sendCmd(
      ref,
      r => EscalateDwellAlertCommand(pId, slot1, CustodyEntryId("entry-1"), None, None, r)
    ).fold(e => fail(s"dwell esc failed: $e"), identity)
    assert(escView.dwellAlertLevelOf(slot1) == DwellAlertLevel.Escalated)
    assert(!escView.slots(slot1).dwellTimerArmed)

    // ReleaseReBatchLock preserves Escalated dwellAlertLevel, then re-lock & consume
    val unlockedView = sendCmd(
      ref,
      r => ReleaseReBatchLockCommand(pId, slot1, CustodyEntryId("entry-1"), ReBatchId("rb-1"), "partial-lock-comp", r)
    ).fold(e => fail(s"unlock failed: $e"), identity)
    assert(unlockedView.slotStateOf(slot1) == CustodySlotStateNames.Occupied)
    assert(unlockedView.dwellAlertLevelOf(slot1) == DwellAlertLevel.Escalated)

    sendCmd(
      ref,
      r =>
        LockEntryForReBatchCommand(
          pId,
          slot1,
          CustodyEntryId("entry-1"),
          ReBatchId("rb-2"),
          CustodyKey("ckey-1"),
          WorkOrderId("wo-1"),
          r
        )
    ).fold(e => fail(s"relock failed: $e"), identity)

    // Drain pool while locked entry exists; ClosePool rejected until consumed
    val drainView =
      sendCmd(ref, r => BeginDrainCommand(pId, opsActor, r)).fold(e => fail(s"drain failed: $e"), identity)
    assert(drainView.poolPhase == CustodyPoolPhaseNames.Draining)
    assert(
      sendCmd(ref, r => ClosePoolCommand(pId, opsActor, r)) ==
        Left(RejectCode(RejectDisposition.Harmless, CustodyPoolRejectCodes.PoolNotEmpty))
    )

    // Consume locked entry after lineage commit
    val consumedView = sendCmd(
      ref,
      r =>
        ConsumeLockedEntryForReBatchCommand(
          pId,
          slot1,
          CustodyEntryId("entry-1"),
          ReBatchId("rb-2"),
          lineageCommitted = true,
          40L,
          4000L,
          r
        )
    ).fold(e => fail(s"consume failed: $e"), identity)
    assert(consumedView.poolEmpty)
    assert(consumedView.slotStateOf(slot1) == CustodySlotStateNames.Vacant)
    assert(consumedView.dwellAlertLevelOf(slot1) == DwellAlertLevel.None)

    // ClosePool succeeds and is terminal (ResumePool rejected)
    val closedView =
      sendCmd(ref, r => ClosePoolCommand(pId, opsActor, r)).fold(e => fail(s"close failed: $e"), identity)
    assert(closedView.poolPhase == CustodyPoolPhaseNames.Closed)
    assert(
      sendCmd(ref, r => ResumePoolCommand(pId, opsActor, r)) ==
        Left(RejectCode(RejectDisposition.Harmless, CustodyPoolRejectCodes.PoolClosed))
    )
    assert(
      sendCmd(ref, r => BeginDrainCommand(pId, readOnlyActor, r)) ==
        Left(RejectCode(RejectDisposition.Harmless, CoreRejectCodes.ControlPermissionDenied))
    )
    testKit.stop(ref)
  }

  test(
    "crash recovery preserves durable ledger/locks/dwellAlertLevel and resets transient lastComparisonOutcome (R-12)"
  ) {
    val pId = CustodyPoolId(s"pool-rec-${idSeq.getAndIncrement()}")
    val partA = CustodyPartitionId("part-rec")
    val slot1 = CustodySlotId("slot-rec-1")
    val clockMs = new AtomicLong(500000L)

    val ref1 =
      testKit.spawn(CustodyPool(pId, defaultSettings, () => Instant.ofEpochMilli(clockMs.get()), autoArmTimers = false))
    sendCmd(
      ref1,
      r =>
        InitializePoolCommand(
          pId,
          CustodyZoneKind.SharedStagingName,
          None,
          4L,
          100L,
          Map(partA -> CustodyPartitionCap(4L, 100L)),
          opsActor,
          r
        )
    ).fold(e => fail(s"init failed: $e"), identity)
    sendCmd(
      ref1,
      r =>
        ReserveSlotCommand(
          pId,
          slot1,
          partA,
          CustodyReservationId("res-r1"),
          ProcessBatchId("pb-r1"),
          WorkOrderId("wo-r1"),
          LotId("lot-r1"),
          OriginalLotId("orig-r1"),
          12L,
          3456L,
          Some(30000L),
          false,
          r
        )
    ).fold(e => fail(s"res failed: $e"), identity)
    sendCmd(
      ref1,
      r =>
        ConfirmDepositCommand(
          pId,
          slot1,
          CustodyEntryId("ent-r1"),
          CustodyReservationId("res-r1"),
          ProcessBatchId("pb-r1"),
          CustodyKey("ck-r1"),
          12L,
          3456L,
          false,
          r
        )
    ).fold(e => fail(s"dep failed: $e"), identity)
    clockMs.set(570000L)
    sendCmd(ref1, r => EscalateDwellAlertCommand(pId, slot1, CustodyEntryId("ent-r1"), None, None, r))
      .fold(e => fail(s"warn failed: $e"), identity)
    sendCmd(
      ref1,
      r =>
        LockEntryForReBatchCommand(
          pId,
          slot1,
          CustodyEntryId("ent-r1"),
          ReBatchId("rb-r1"),
          CustodyKey("ck-r1"),
          WorkOrderId("wo-r1"),
          r
        )
    )
      .fold(e => fail(s"lock failed: $e"), identity)

    val cmpProbe = testKit.createTestProbe[Either[RejectCode, DispatchComparisonOutcome]]()
    val candA = BatchDispatchCandidate(ProcessBatchId("pb-a"), 1L, 5L, None, contextAffinity = false, 1000L)
    val candB = BatchDispatchCandidate(ProcessBatchId("pb-b"), 1L, 1L, None, contextAffinity = false, 1000L)
    ref1 ! EvaluateDispatchPriorityCommand(candA, candB, 2000L, cmpProbe.ref)
    assert(cmpProbe.receiveMessage() == Right(DispatchComparisonOutcome.LhsFirst))
    assert(queryView(ref1).lastComparisonOutcome == Some(DispatchComparisonOutcome.LhsFirst))

    // Simulate JVM crash & recovery
    testKit.stop(ref1)
    val ref2 =
      testKit.spawn(CustodyPool(pId, defaultSettings, () => Instant.ofEpochMilli(clockMs.get()), autoArmTimers = false))
    val recovered = queryView(ref2)
    assert(recovered.poolPhase == CustodyPoolPhaseNames.Active)
    assert(recovered.occupiedSlots == 1L && recovered.occupiedItems == 12L && recovered.occupiedAmountMinor == 3456L)
    assert(recovered.slotStateOf(slot1) == CustodySlotStateNames.LockedForReBatch)
    assert(recovered.dwellAlertLevelOf(slot1) == DwellAlertLevel.Warning)
    assert(recovered.lastComparisonOutcome == None)
    assert(recovered.lastComparisonOutcomeName == DispatchComparisonOutcome.NoneName)
    testKit.stop(ref2)
  }

  test("automatic lease expiry and dwell alert timers handle early-tick clock skew (R-13) and trigger on threshold") {
    val pId = CustodyPoolId(s"pool-timer-${idSeq.getAndIncrement()}")
    val partA = CustodyPartitionId("part-t")
    val slotRes = CustodySlotId("slot-res")
    val slotOcc = CustodySlotId("slot-occ")
    val clockMs = new AtomicLong(10000L)
    val fastSettings = CustodyPoolSettings
      .create(100.millis, 150.millis, 300.millis, 50, 2)
      .fold(e => fail(s"settings failed: $e"), identity)

    val ref =
      testKit.spawn(CustodyPool(pId, fastSettings, () => Instant.ofEpochMilli(clockMs.get()), autoArmTimers = true))
    sendCmd(
      ref,
      r =>
        InitializePoolCommand(
          pId,
          CustodyZoneKind.AreaStagingName,
          Some(AreaId("area-t")),
          4L,
          100L,
          Map(partA -> CustodyPartitionCap(4L, 100L)),
          opsActor,
          r
        )
    ).fold(e => fail(s"init failed: $e"), identity)

    // Reserve slotRes with 100ms lease; simulate early LeaseExpiryTimerTick before deadline -> must NOT expire
    sendCmd(
      ref,
      r =>
        ReserveSlotCommand(
          pId,
          slotRes,
          partA,
          CustodyReservationId("res-t1"),
          ProcessBatchId("pb-t1"),
          WorkOrderId("wo-t"),
          LotId("lot-t"),
          OriginalLotId("orig-t"),
          5L,
          500L,
          Some(100L),
          false,
          r
        )
    ).fold(e => fail(s"res failed: $e"), identity)
    ref ! LeaseExpiryTimerTick(slotRes, CustodyReservationId("res-t1"))
    assert(queryView(ref).slotStateOf(slotRes) == CustodySlotStateNames.Reserved)

    // Advance clock past lease deadline -> tick reclaims empty slot unconditionally
    clockMs.set(10150L)
    ref ! LeaseExpiryTimerTick(slotRes, CustodyReservationId("res-t1"))
    val afterExp = queryView(ref)
    assert(afterExp.slotStateOf(slotRes) == CustodySlotStateNames.Vacant)
    assert(afterExp.reservedSlots == 0L && afterExp.reservedItems == 0L && afterExp.reservedAmountMinor == 0L)

    // Deposit slotOcc and test DwellAlertTimerTick early rearm -> Warning -> Escalated
    sendCmd(
      ref,
      r =>
        ReserveSlotCommand(
          pId,
          slotOcc,
          partA,
          CustodyReservationId("res-t2"),
          ProcessBatchId("pb-t2"),
          WorkOrderId("wo-t"),
          LotId("lot-t"),
          OriginalLotId("orig-t"),
          7L,
          700L,
          Some(5000L),
          false,
          r
        )
    ).fold(e => fail(s"res2 failed: $e"), identity)
    sendCmd(
      ref,
      r =>
        ConfirmDepositCommand(
          pId,
          slotOcc,
          CustodyEntryId("ent-t2"),
          CustodyReservationId("res-t2"),
          ProcessBatchId("pb-t2"),
          CustodyKey("ck-t2"),
          7L,
          700L,
          false,
          r
        )
    ).fold(e => fail(s"dep2 failed: $e"), identity)

    // Early tick (elapsed = 50 < 150) -> stays None
    clockMs.set(10200L)
    ref ! DwellAlertTimerTick(slotOcc, CustodyEntryId("ent-t2"))
    assert(queryView(ref).dwellAlertLevelOf(slotOcc) == DwellAlertLevel.None)

    // Past warning threshold (elapsed = 160 >= 150) -> Warning
    clockMs.set(10310L)
    ref ! DwellAlertTimerTick(slotOcc, CustodyEntryId("ent-t2"))
    assert(queryView(ref).dwellAlertLevelOf(slotOcc) == DwellAlertLevel.Warning)

    // Past escalation threshold (elapsed = 350 >= 300) -> Escalated without evicting material
    clockMs.set(10500L)
    ref ! DwellAlertTimerTick(slotOcc, CustodyEntryId("ent-t2"))
    val afterDwell = queryView(ref)
    assert(afterDwell.dwellAlertLevelOf(slotOcc) == DwellAlertLevel.Escalated)
    assert(afterDwell.occupiedSlots == 1L && afterDwell.occupiedItems == 7L && afterDwell.occupiedAmountMinor == 700L)
    testKit.stop(ref)
  }

  test(
    "deterministic-seed stateful axiom property test preserves all global/partition dual-cap and dual-dimension invariants (R-17)"
  ) {
    val rng = new Random(20261228L)
    val pId = CustodyPoolId(s"pool-prop-${idSeq.getAndIncrement()}")
    val part1 = CustodyPartitionId("part-1")
    val part2 = CustodyPartitionId("part-2")
    val parts = Vector(part1, part2)
    val maxSlots = 6L
    val maxItems = 60L
    val pCap1 = CustodyPartitionCap(4L, 40L)
    val pCap2 = CustodyPartitionCap(3L, 35L)
    val clockMs = new AtomicLong(1000000L)
    val ref =
      testKit.spawn(CustodyPool(pId, defaultSettings, () => Instant.ofEpochMilli(clockMs.get()), autoArmTimers = false))

    sendCmd(
      ref,
      r =>
        InitializePoolCommand(
          pId,
          CustodyZoneKind.SharedStagingName,
          None,
          maxSlots,
          maxItems,
          Map(part1 -> pCap1, part2 -> pCap2),
          opsActor,
          r
        )
    ).fold(e => fail(s"prop init failed: $e"), identity)

    def assertAxioms(v: CustodyPoolView): Unit = {
      assert(v.occupiedSlots >= 0L && v.reservedSlots >= 0L)
      assert(v.occupiedItems >= 0L && v.reservedItems >= 0L)
      assert(v.occupiedAmountMinor >= 0L && v.reservedAmountMinor >= 0L)
      assert(v.occupiedSlots + v.reservedSlots <= v.maxBatchSlots)
      assert(v.occupiedItems + v.reservedItems <= v.maxTotalItems)
      assert(v.occupiedItems >= v.occupiedSlots && v.reservedItems >= v.reservedSlots)
      val sumPartOccSlots = v.partitions.values.map(_.occupiedSlots).sum
      val sumPartResSlots = v.partitions.values.map(_.reservedSlots).sum
      val sumPartOccItems = v.partitions.values.map(_.occupiedItems).sum
      val sumPartResItems = v.partitions.values.map(_.reservedItems).sum
      val sumPartOccAmt = v.partitions.values.map(_.occupiedAmountMinor).sum
      val sumPartResAmt = v.partitions.values.map(_.reservedAmountMinor).sum
      assert(sumPartOccSlots == v.occupiedSlots && sumPartResSlots == v.reservedSlots)
      assert(sumPartOccItems == v.occupiedItems && sumPartResItems == v.reservedItems)
      assert(sumPartOccAmt == v.occupiedAmountMinor && sumPartResAmt == v.reservedAmountMinor)
      v.partitions.values.foreach { ps =>
        assert(ps.occupiedSlots + ps.reservedSlots <= ps.maxBatchSlots)
        assert(ps.occupiedItems + ps.reservedItems <= ps.maxTotalItems)
        assert(ps.occupiedItems >= ps.occupiedSlots && ps.reservedItems >= ps.reservedSlots)
      }
    }

    var seq = 0
    for (_ <- 1 to 120) {
      seq += 1
      clockMs.addAndGet(500L)
      val v = queryView(ref)
      val slotId = CustodySlotId(s"s-${rng.nextInt(8)}")
      val partId = parts(rng.nextInt(parts.size))
      val op = rng.nextInt(7)
      op match {
        case 0 =>
          val items = rng.nextInt(15).toLong + 1L
          val amt = rng.nextInt(500).toLong
          val _ = sendCmd(
            ref,
            r =>
              ReserveSlotCommand(
                pId,
                slotId,
                partId,
                CustodyReservationId(s"r-$seq"),
                ProcessBatchId(s"pb-$seq"),
                WorkOrderId("wo-p"),
                LotId("lot-p"),
                OriginalLotId("orig-p"),
                items,
                amt,
                Some(2000L),
                false,
                r
              )
          )
        case 1 =>
          v.slots.get(slotId).filter(_.slotState == CustodySlotStateNames.Reserved).foreach { s =>
            val _ = sendCmd(
              ref,
              r =>
                ConfirmDepositCommand(
                  pId,
                  slotId,
                  CustodyEntryId(s"e-$seq"),
                  s.reservationId.get,
                  s.processBatchId.get,
                  CustodyKey(s"k-${slotId.value}"),
                  s.itemCount,
                  s.amountMinor,
                  false,
                  r
                )
            )
          }
        case 2 =>
          v.slots.get(slotId).filter(_.slotState == CustodySlotStateNames.Reserved).foreach { s =>
            val _ = sendCmd(
              ref,
              r =>
                CancelReservationCommand(
                  pId,
                  slotId,
                  s.reservationId.get,
                  s.processBatchId.get,
                  "prop-cancel",
                  s.itemCount,
                  s.amountMinor,
                  r
                )
            )
          }
        case 3 =>
          v.slots.get(slotId).filter(_.slotState == CustodySlotStateNames.Reserved).foreach { s =>
            val _ = sendCmd(
              ref,
              r => ExpireReservationCommand(pId, slotId, s.reservationId.get, s.itemCount, s.amountMinor, r)
            )
          }
        case 4 =>
          v.slots.get(slotId).filter(_.slotState == CustodySlotStateNames.Occupied).foreach { s =>
            val _ = sendCmd(
              ref,
              r =>
                WithdrawEntryCommand(
                  pId,
                  slotId,
                  s.entryId.get,
                  CustodyKey(s"k-${slotId.value}"),
                  destinationAuthorized = true,
                  s.itemCount,
                  s.amountMinor,
                  r
                )
            )
          }
        case 5 =>
          v.slots.get(slotId).filter(_.slotState == CustodySlotStateNames.Occupied).foreach { s =>
            val _ = sendCmd(
              ref,
              r =>
                LockEntryForReBatchCommand(
                  pId,
                  slotId,
                  s.entryId.get,
                  ReBatchId(s"rb-$seq"),
                  CustodyKey(s"k-${slotId.value}"),
                  WorkOrderId("wo-p"),
                  r
                )
            )
          }
        case _ =>
          v.slots.get(slotId).filter(_.slotState == CustodySlotStateNames.LockedForReBatch).foreach { s =>
            if (rng.nextBoolean()) {
              val _ = sendCmd(
                ref,
                r => ReleaseReBatchLockCommand(pId, slotId, s.entryId.get, s.reBatchId.get, "prop-unlock", r)
              )
            } else {
              val _ = sendCmd(
                ref,
                r =>
                  ConsumeLockedEntryForReBatchCommand(
                    pId,
                    slotId,
                    s.entryId.get,
                    s.reBatchId.get,
                    lineageCommitted = true,
                    s.itemCount,
                    s.amountMinor,
                    r
                  )
              )
            }
          }
      }
      assertAxioms(queryView(ref))
    }
    testKit.stop(ref)
  }

  test("CustodyPoolState pure Statechart derivedFields match monarch_statecharts.json across all lifecycle phases") {
    val poolId = CustodyPoolId("pool-derived-1")
    val partA = CustodyPartitionId("part-a")
    val partB = CustodyPartitionId("part-b")
    val missingPart = CustodyPartitionId("part-missing")
    val slotRes = CustodySlotId("slot-res")
    val slotOcc = CustodySlotId("slot-occ")
    val slotEsc = CustodySlotId("slot-esc")
    val slotVac = CustodySlotId("slot-vac")

    val uninit = CustodyPoolState.empty(poolId)
    assert(uninit.poolEmpty && !uninit.hasActiveReservations && !uninit.hasOccupiedEntries)
    assert(!uninit.globalFull && !uninit.partitionFull(partA))
    assert(!uninit.toView(None).globalFull)
    assert(!uninit.slotHoldsMaterial(slotOcc) && !uninit.leaseTimerArmed(slotRes) && !uninit.dwellTimerArmed(slotOcc))
    assert(!uninit.canWithdrawForDelivery(slotOcc))

    val cfg = CustodyPoolConfig(
      poolId = poolId,
      zoneKind = CustodyZoneKind.AreaOutput,
      boundAreaId = Some(AreaId("area-1")),
      maxBatchSlots = 3L,
      maxTotalItems = 100L,
      partitionCaps = Map(
        partA -> CustodyPartitionCap(maxBatchSlots = 2L, maxTotalItems = 50L),
        partB -> CustodyPartitionCap(maxBatchSlots = 2L, maxTotalItems = 50L)
      )
    )
    val audit = CustodyPoolAudit("ops-1", "init", 1000L)
    val res = ReservedSlot(
      slotRes,
      CustodyReservationId("r1"),
      partA,
      ProcessBatchId("pb1"),
      WorkOrderId("wo1"),
      LotId("l1"),
      OriginalLotId("ol1"),
      itemCount = 20L,
      amountMinor = 200L,
      reservedAtMillis = 1000L,
      leaseExpiresAtMillis = 5000L
    )
    val occ = OccupiedEntry(
      slotOcc,
      CustodyEntryId("e1"),
      CustodyReservationId("r2"),
      partA,
      ProcessBatchId("pb2"),
      WorkOrderId("wo1"),
      LotId("l2"),
      OriginalLotId("ol2"),
      CustodyKey("ck1"),
      itemCount = 30L,
      amountMinor = 300L,
      storedAtMillis = 1000L,
      dwellAlertLevel = DwellAlertLevel.Warning,
      dwellEscalatedAtMillis = Some(2000L)
    )
    val lockedEsc = LockedForReBatchEntry(
      baseEntry = occ.copy(
        slotId = slotEsc,
        entryId = CustodyEntryId("e2"),
        reservationId = CustodyReservationId("r3"),
        partitionId = partB,
        processBatchId = ProcessBatchId("pb3"),
        itemCount = 50L,
        amountMinor = 500L,
        dwellAlertLevel = DwellAlertLevel.Escalated
      ),
      reBatchId = ReBatchId("rb1"),
      lockedAtMillis = 3000L
    )
    val ledger = CustodyPoolLedger(
      reservedBySlot = Map(slotRes -> res),
      entriesBySlot = Map(slotOcc -> occ, slotEsc -> lockedEsc)
    )
    val active = CustodyPoolState.Active(cfg, ledger, audit)
    assert(!active.poolEmpty && active.hasActiveReservations && active.hasOccupiedEntries)
    assert(active.globalFull && active.toView(None).globalFull)
    assert(active.partitionFull(partA))
    assert(active.partitionFull(partB))
    assert(!active.partitionFull(missingPart))
    assert(active.leaseTimerArmed(slotRes) && !active.leaseTimerArmed(slotOcc))
    assert(!active.slotHoldsMaterial(slotRes) && active.slotHoldsMaterial(slotOcc) && active.slotHoldsMaterial(slotEsc))
    assert(active.dwellTimerArmed(slotOcc) && !active.dwellTimerArmed(slotEsc) && !active.dwellTimerArmed(slotVac))
    assert(
      active.canWithdrawForDelivery(slotOcc) && !active.canWithdrawForDelivery(slotEsc) &&
        !active.canWithdrawForDelivery(slotRes)
    )

    val partialActive = CustodyPoolState.Active(cfg, CustodyPoolLedger(Map(slotRes -> res), Map.empty), audit)
    assert(!partialActive.globalFull && !partialActive.toView(None).globalFull && !partialActive.partitionFull(partA))

    val drainingFull = CustodyPoolState.Draining(cfg, ledger, audit)
    assert(drainingFull.globalFull && drainingFull.toView(None).globalFull)
    val drainingPartial = CustodyPoolState.Draining(cfg, CustodyPoolLedger(Map(slotRes -> res), Map.empty), audit)
    assert(!drainingPartial.globalFull && !drainingPartial.toView(None).globalFull)

    val closed = CustodyPoolState.Closed(cfg, audit)
    assert(closed.poolEmpty && !closed.globalFull && !closed.toView(None).globalFull && !closed.partitionFull(partA))
    assert(!closed.canWithdrawForDelivery(slotOcc) && !closed.slotHoldsMaterial(slotOcc))
  }

  private def mkRes(
      pId: CustodyPoolId,
      sId: CustodySlotId,
      part: CustodyPartitionId,
      resId: String,
      pbId: String,
      items: Long,
      amt: Long,
      ttl: Long
  ): ActorRef[Either[RejectCode, CustodyPoolView]] => CustodyPoolCommand = r =>
    ReserveSlotCommand(
      pId,
      sId,
      part,
      CustodyReservationId(resId),
      ProcessBatchId(pbId),
      WorkOrderId("wo-h"),
      LotId("lot-h"),
      OriginalLotId("orig-h"),
      items,
      amt,
      Some(ttl),
      duplicateCustodyElsewhere = false,
      replyTo = r
    )

  private def mkDep(
      pId: CustodyPoolId,
      sId: CustodySlotId,
      eId: String,
      resId: String,
      pbId: String,
      key: String,
      items: Long,
      amt: Long
  ): ActorRef[Either[RejectCode, CustodyPoolView]] => CustodyPoolCommand = r =>
    ConfirmDepositCommand(
      pId,
      sId,
      CustodyEntryId(eId),
      CustodyReservationId(resId),
      ProcessBatchId(pbId),
      CustodyKey(key),
      items,
      amt,
      duplicateCustodyElsewhere = false,
      replyTo = r
    )

  test("overflow-safe capacity/amount/leaseTtl checks prevent Long wraparound and FiniteDuration poison-pill crashes") {
    val pId = CustodyPoolId(s"pool-ovf-${idSeq.getAndIncrement()}")
    val partA = CustodyPartitionId("part-a")
    val slot1 = CustodySlotId("slot-1")
    val slot2 = CustodySlotId("slot-2")
    val clockMs = new AtomicLong(100000L)
    val ref =
      testKit.spawn(CustodyPool(pId, defaultSettings, () => Instant.ofEpochMilli(clockMs.get()), autoArmTimers = true))

    sendCmd(
      ref,
      r =>
        InitializePoolCommand(
          pId,
          CustodyZoneKind.SharedStagingName,
          None,
          10L,
          100L,
          Map(partA -> CustodyPartitionCap(5L, 50L)),
          opsActor,
          r
        )
    ).fold(e => fail(s"init failed: $e"), identity)
    sendCmd(ref, mkRes(pId, slot1, partA, "res-ovf-1", "pb-ovf-1", 10L, 1000L, 30000L))
      .fold(e => fail(s"res1 failed: $e"), identity)

    assert(
      sendCmd(ref, mkRes(pId, slot2, partA, "res-ovf-items", "pb-ovf-items", Long.MaxValue, 0L, 30000L)) ==
        Left(RejectCode(RejectDisposition.Harmless, CustodyPoolRejectCodes.PoolFull))
    )
    assert(
      sendCmd(ref, mkRes(pId, slot2, partA, "res-ovf-amt", "pb-ovf-amt", 5L, Long.MaxValue, 30000L)) ==
        Left(RejectCode(RejectDisposition.Harmless, CustodyPoolRejectCodes.InvalidAmount))
    )
    assert(
      sendCmd(ref, mkRes(pId, slot2, partA, "res-ovf-ttl1", "pb-ovf-ttl1", 5L, 500L, 10000000000000L)) ==
        Left(RejectCode(RejectDisposition.Harmless, CustodyPoolRejectCodes.InvalidLeaseTtl))
    )
    assert(
      sendCmd(ref, mkRes(pId, slot2, partA, "res-ovf-ttl2", "pb-ovf-ttl2", 5L, 500L, Long.MaxValue)) ==
        Left(RejectCode(RejectDisposition.Harmless, CustodyPoolRejectCodes.InvalidLeaseTtl))
    )
    assert(
      sendCmd(
        ref,
        r =>
          RenewReservationCommand(
            pId,
            slot1,
            CustodyReservationId("res-ovf-1"),
            ProcessBatchId("pb-ovf-1"),
            Some(10000000000000L),
            r
          )
      ) == Left(RejectCode(RejectDisposition.Harmless, CustodyPoolRejectCodes.InvalidLeaseTtl))
    )

    val after = queryView(ref)
    assert(after.reservedSlots == 1L && after.reservedItems == 10L && after.reservedAmountMinor == 1000L)
    testKit.stop(ref)
  }

  test("stale LeaseExpiryTimerTick and DwellAlertTimerTick never cancel newer reservation or entry live timers") {
    val pId = CustodyPoolId(s"pool-stale-timer-${idSeq.getAndIncrement()}")
    val partA = CustodyPartitionId("part-st")
    val slot1 = CustodySlotId("slot-st-1")
    val clockMs = new AtomicLong(10000L)
    val fastSettings = CustodyPoolSettings
      .create(120.millis, 120.millis, 240.millis, 50, 2)
      .fold(e => fail(s"settings failed: $e"), identity)

    val ref =
      testKit.spawn(CustodyPool(pId, fastSettings, () => Instant.ofEpochMilli(clockMs.get()), autoArmTimers = true))
    sendCmd(
      ref,
      r =>
        InitializePoolCommand(
          pId,
          CustodyZoneKind.SharedStagingName,
          None,
          4L,
          100L,
          Map(partA -> CustodyPartitionCap(4L, 100L)),
          opsActor,
          r
        )
    ).fold(e => fail(s"init failed: $e"), identity)

    sendCmd(ref, mkRes(pId, slot1, partA, "res-old", "pb-old", 5L, 500L, 120L))
      .fold(e => fail(s"res-old failed: $e"), identity)
    sendCmd(
      ref,
      r =>
        CancelReservationCommand(
          pId,
          slot1,
          CustodyReservationId("res-old"),
          ProcessBatchId("pb-old"),
          "swap",
          5L,
          500L,
          r
        )
    ).fold(e => fail(s"cancel-old failed: $e"), identity)
    sendCmd(ref, mkRes(pId, slot1, partA, "res-new", "pb-new", 6L, 600L, 120L))
      .fold(e => fail(s"res-new failed: $e"), identity)

    ref ! LeaseExpiryTimerTick(slot1, CustodyReservationId("res-old"))
    assert(queryView(ref).slots(slot1).reservationId == Some(CustodyReservationId("res-new")))

    clockMs.set(10200L)
    val probe = testKit.createTestProbe[CustodyPoolView]()
    probe.awaitAssert(
      {
        ref ! GetPoolSnapshot(probe.ref)
        assert(probe.receiveMessage().slotStateOf(slot1) == CustodySlotStateNames.Vacant)
      },
      2.seconds,
      25.millis
    )

    sendCmd(ref, mkRes(pId, slot1, partA, "res-d1", "pb-d1", 4L, 400L, 5000L))
      .fold(e => fail(s"res-d1 failed: $e"), identity)
    sendCmd(ref, mkDep(pId, slot1, "ent-old", "res-d1", "pb-d1", "ck-d1", 4L, 400L))
      .fold(e => fail(s"dep-old failed: $e"), identity)
    sendCmd(
      ref,
      r => WithdrawEntryCommand(pId, slot1, CustodyEntryId("ent-old"), CustodyKey("ck-d1"), true, 4L, 400L, r)
    ).fold(e => fail(s"withdraw-old failed: $e"), identity)

    sendCmd(ref, mkRes(pId, slot1, partA, "res-d2", "pb-d2", 5L, 500L, 5000L))
      .fold(e => fail(s"res-d2 failed: $e"), identity)
    sendCmd(ref, mkDep(pId, slot1, "ent-new", "res-d2", "pb-d2", "ck-d2", 5L, 500L))
      .fold(e => fail(s"dep-new failed: $e"), identity)

    ref ! DwellAlertTimerTick(slot1, CustodyEntryId("ent-old"))
    assert(queryView(ref).dwellAlertLevelOf(slot1) == DwellAlertLevel.None)

    clockMs.set(10360L)
    probe.awaitAssert(
      {
        ref ! GetPoolSnapshot(probe.ref)
        assert(probe.receiveMessage().dwellAlertLevelOf(slot1) == DwellAlertLevel.Warning)
      },
      2.seconds,
      25.millis
    )
    testKit.stop(ref)
  }

  test(
    "cross-slot reservationId/entryId uniqueness, blank ID guards, idempotent ConfirmDeposit credential checks, and EscalateDwellAlert negative/inverted threshold guards"
  ) {
    val pId = CustodyPoolId(s"pool-uniq-${idSeq.getAndIncrement()}")
    val partA = CustodyPartitionId("part-u")
    val slot1 = CustodySlotId("slot-u1")
    val slot2 = CustodySlotId("slot-u2")
    val clockMs = new AtomicLong(1000L)
    val ref =
      testKit.spawn(CustodyPool(pId, defaultSettings, () => Instant.ofEpochMilli(clockMs.get()), autoArmTimers = false))

    sendCmd(
      ref,
      r =>
        InitializePoolCommand(
          pId,
          CustodyZoneKind.SharedStagingName,
          None,
          4L,
          100L,
          Map(partA -> CustodyPartitionCap(4L, 100L)),
          opsActor,
          r
        )
    ).fold(e => fail(s"init failed: $e"), identity)

    assert(
      sendCmd(ref, mkRes(pId, CustodySlotId("   "), partA, "res-b", "pb-b", 5L, 50L, 10000L)) ==
        Left(RejectCode(RejectDisposition.Harmless, CustodyPoolRejectCodes.InvalidSlotId))
    )
    assert(
      sendCmd(ref, mkRes(pId, slot1, partA, " ", "pb-b", 5L, 50L, 10000L)) ==
        Left(RejectCode(RejectDisposition.Harmless, CustodyPoolRejectCodes.InvalidReservationId))
    )
    assert(
      sendCmd(ref, mkRes(pId, slot1, partA, "res-b", "", 5L, 50L, 10000L)) ==
        Left(RejectCode(RejectDisposition.Harmless, CustodyPoolRejectCodes.InvalidBatchIdentity))
    )

    sendCmd(ref, mkRes(pId, slot1, partA, "res-1", "pb-1", 10L, 100L, 10000L))
      .fold(e => fail(s"res1 failed: $e"), identity)
    sendCmd(ref, mkDep(pId, slot1, "ent-1", "res-1", "pb-1", "ck-1", 10L, 100L))
      .fold(e => fail(s"dep1 failed: $e"), identity)

    assert(
      sendCmd(ref, mkRes(pId, slot2, partA, "res-1", "pb-2", 10L, 100L, 10000L)) ==
        Left(RejectCode(RejectDisposition.Harmless, CustodyPoolRejectCodes.ReservationAlreadyExists))
    )
    assert(
      sendCmd(ref, mkDep(pId, slot1, "ent-1", "res-1", "pb-1", "ck-wrong", 10L, 100L)) ==
        Left(RejectCode(RejectDisposition.Harmless, CustodyPoolRejectCodes.KeyMismatch))
    )
    assert(
      sendCmd(ref, mkDep(pId, slot1, "ent-different", "res-1", "pb-1", "ck-1", 10L, 100L)) ==
        Left(RejectCode(RejectDisposition.Harmless, CustodyPoolRejectCodes.ReservationMismatch))
    )
    assert(
      sendCmd(ref, mkDep(pId, slot1, "   ", "res-1", "pb-1", "ck-1", 10L, 100L)) ==
        Left(RejectCode(RejectDisposition.Harmless, CustodyPoolRejectCodes.InvalidEntryId))
    )

    sendCmd(ref, mkRes(pId, slot2, partA, "res-2", "pb-2", 10L, 100L, 10000L))
      .fold(e => fail(s"res2 failed: $e"), identity)
    assert(
      sendCmd(ref, mkDep(pId, slot2, "  ", "res-2", "pb-2", "ck-2", 10L, 100L)) ==
        Left(RejectCode(RejectDisposition.Harmless, CustodyPoolRejectCodes.InvalidEntryId))
    )
    assert(
      sendCmd(ref, mkDep(pId, slot2, "ent-1", "res-2", "pb-2", "ck-2", 10L, 100L)) ==
        Left(RejectCode(RejectDisposition.Harmless, CustodyPoolRejectCodes.EntryAlreadyExists))
    )

    clockMs.set(2000L)
    assert(
      sendCmd(ref, r => EscalateDwellAlertCommand(pId, slot1, CustodyEntryId("ent-1"), Some(500L), Some(100L), r)) ==
        Left(RejectCode(RejectDisposition.Harmless, CustodyPoolRejectCodes.InvalidDwellThresholds))
    )
    assert(
      sendCmd(ref, r => EscalateDwellAlertCommand(pId, slot1, CustodyEntryId("ent-1"), Some(-100L), Some(-50L), r)) ==
        Left(RejectCode(RejectDisposition.Harmless, CustodyPoolRejectCodes.InvalidDwellThresholds))
    )
    assert(
      sendCmd(ref, r => EscalateDwellAlertCommand(pId, slot1, CustodyEntryId("ent-1"), Some(5000L), Some(2000L), r)) ==
        Left(RejectCode(RejectDisposition.Harmless, CustodyPoolRejectCodes.InvalidDwellThresholds))
    )
    assert(queryView(ref).dwellAlertLevelOf(slot1) == DwellAlertLevel.None)
    testKit.stop(ref)
  }
}

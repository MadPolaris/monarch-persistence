package net.imadz.monarch.persistence.custody

import net.imadz.monarch.domain._
import net.imadz.monarch.persistence.custody.CustodyPoolCommand._
import net.imadz.monarch.persistence.custody.CustodyPoolTckHarness._
import org.scalatest.BeforeAndAfterAll

/** Concrete Driver subclasses wiring ALL 15 locked `CustodyPool*EarsContractSpec` TCKs to the live `CustodyPool` actor.
  * Split into 2 files only if LOC exceeds 1,500; currently compact and well under 1,000 LOC after scalafmt.
  */
final class CustodyPoolInitializePoolContractDriverSpec
    extends CustodyPoolInitializePoolEarsContractSpec
    with BeforeAndAfterAll {
  import CustodyPoolInitializePoolEarsContract._
  private val testKit = newTestKit("CpInitTck")
  override protected def afterAll(): Unit = { testKit.shutdownTestKit(); super.afterAll() }

  private def snap(v: CustodyPoolView): StateSnapshot = {
    val (gS, gI, pMS, pMI, pOS, pRS, pOI, pRI, pOA, pRA) = viewCaps(v)
    StateSnapshot(
      v.dwellAlertLevelOf(TrackedSlot).name,
      gS,
      gI,
      v.occupiedAmountMinor,
      v.occupiedItems,
      v.occupiedSlots,
      pMS,
      pMI,
      pOA,
      pOI,
      pOS,
      pRA,
      pRI,
      pRS,
      v.poolPhase,
      v.reservedAmountMinor,
      v.reservedItems,
      v.reservedSlots,
      v.slotStateOf(TrackedSlot)
    )
  }

  override protected def driveInitializePool(w: Witness): ExecutionResult = {
    val s = w.state
    val seed = PoolSeed(
      s.poolPhase,
      s.slotState,
      s.dwellAlertLevel,
      s.maxBatchSlots,
      s.maxTotalItems,
      s.occupiedSlots,
      s.reservedSlots,
      s.occupiedItems,
      s.reservedItems,
      s.partitionMaxBatchSlots,
      s.partitionMaxTotalItems,
      s.partitionOccupiedSlots,
      s.partitionReservedSlots,
      s.partitionOccupiedItems,
      s.partitionReservedItems,
      s.occupiedAmountMinor,
      s.reservedAmountMinor,
      s.partitionOccupiedAmountMinor,
      s.partitionReservedAmountMinor
    )
    val seeded = seedPool(testKit, seed)
    val before = snap(queryView(testKit, seeded.ref))
    val reqPoolId = if (w.poolIdValid) seeded.poolId else CustodyPoolId("   ")
    val reqZone = if (w.zoneKindValid) CustodyZoneKind.AreaOutputName else "INVALID_ZONE_KIND"
    val reqArea = if (w.boundAreaConsistent) Some(AreaId("area-1")) else None
    val caps = Map(TrackedPartition -> CustodyPartitionCap(w.initPartitionMaxBatchSlots, w.initPartitionMaxTotalItems))
    val actor = actorFor(w.operatorAuthorized, w.operatorPresent, w.reasonPresent)
    val outcome = executeAndClassify(
      testKit,
      seeded,
      r => InitializePoolCommand(reqPoolId, reqZone, reqArea, w.initMaxBatchSlots, w.initMaxTotalItems, caps, actor, r),
      Outcome.Rejected.apply,
      Outcome.Emitted.apply,
      Outcome.SucceededEmpty
    )
    val after = snap(queryView(testKit, seeded.ref))
    testKit.stop(seeded.ref)
    ExecutionResult(before, outcome, after)
  }
}

final class CustodyPoolReserveSlotContractDriverSpec
    extends CustodyPoolReserveSlotEarsContractSpec
    with BeforeAndAfterAll {
  import CustodyPoolReserveSlotEarsContract._
  private val testKit = newTestKit("CpReserveTck")
  override protected def afterAll(): Unit = { testKit.shutdownTestKit(); super.afterAll() }

  private def snap(v: CustodyPoolView): StateSnapshot = {
    val (gS, gI, pMS, pMI, pOS, pRS, pOI, pRI, pOA, pRA) = viewCaps(v)
    StateSnapshot(
      v.dwellAlertLevelOf(TrackedSlot).name,
      gS,
      gI,
      v.occupiedAmountMinor,
      v.occupiedItems,
      v.occupiedSlots,
      pMS,
      pMI,
      pOA,
      pOI,
      pOS,
      pRA,
      pRI,
      pRS,
      v.poolPhase,
      v.reservedAmountMinor,
      v.reservedItems,
      v.reservedSlots,
      v.slotStateOf(TrackedSlot)
    )
  }

  override protected def driveReserveSlot(w: Witness): ExecutionResult = {
    val s = w.state
    val seed = PoolSeed(
      s.poolPhase,
      s.slotState,
      s.dwellAlertLevel,
      s.maxBatchSlots,
      s.maxTotalItems,
      s.occupiedSlots,
      s.reservedSlots,
      s.occupiedItems,
      s.reservedItems,
      s.partitionMaxBatchSlots,
      s.partitionMaxTotalItems,
      s.partitionOccupiedSlots,
      s.partitionReservedSlots,
      s.partitionOccupiedItems,
      s.partitionReservedItems,
      s.occupiedAmountMinor,
      s.reservedAmountMinor,
      s.partitionOccupiedAmountMinor,
      s.partitionReservedAmountMinor
    )
    val seeded = seedPool(testKit, seed)
    val before = snap(queryView(testKit, seeded.ref))
    val reqPoolId = if (w.poolIdMatches) seeded.poolId else CustodyPoolId("pool-mismatch")
    val reqPart = if (w.partitionExists) TrackedPartition else CustodyPartitionId("part-missing")
    val reqResId =
      if (w.duplicateReservation)
        seeded.anyExistingReservationId.getOrElse {
          if (s.occupiedSlots > 0L || s.reservedSlots > 0L)
            fail("R-34: duplicateReservation witness had seeded slots but anyExistingReservationId was None")
          CustodyReservationId("res-unseeded-empty-pool")
        }
      else CustodyReservationId("res-fresh-new")
    val outcome = executeAndClassify(
      testKit,
      seeded,
      r =>
        ReserveSlotCommand(
          reqPoolId,
          TrackedSlot,
          reqPart,
          reqResId,
          ProcessBatchId("pb-fresh-new"),
          TrackedWo,
          LotId("lot-new"),
          OriginalLotId("orig-new"),
          w.itemCount,
          w.amountMinor,
          Some(w.leaseTtlMillis),
          w.duplicateCustodyElsewhere,
          r
        ),
      Outcome.Rejected.apply,
      Outcome.Emitted.apply,
      Outcome.SucceededEmpty
    )
    val after = snap(queryView(testKit, seeded.ref))
    testKit.stop(seeded.ref)
    ExecutionResult(before, outcome, after)
  }
}

final class CustodyPoolRenewReservationContractDriverSpec
    extends CustodyPoolRenewReservationEarsContractSpec
    with BeforeAndAfterAll {
  import CustodyPoolRenewReservationEarsContract._
  private val testKit = newTestKit("CpRenewTck")
  override protected def afterAll(): Unit = { testKit.shutdownTestKit(); super.afterAll() }

  private def snap(v: CustodyPoolView): StateSnapshot = {
    val (gS, gI, pMS, pMI, pOS, pRS, pOI, pRI, pOA, pRA) = viewCaps(v)
    StateSnapshot(
      v.dwellAlertLevelOf(TrackedSlot).name,
      gS,
      gI,
      v.occupiedAmountMinor,
      v.occupiedItems,
      v.occupiedSlots,
      pMS,
      pMI,
      pOA,
      pOI,
      pOS,
      pRA,
      pRI,
      pRS,
      v.poolPhase,
      v.reservedAmountMinor,
      v.reservedItems,
      v.reservedSlots,
      v.slotStateOf(TrackedSlot)
    )
  }

  override protected def driveRenewReservation(w: Witness): ExecutionResult = {
    val s = w.state
    val seed = PoolSeed(
      s.poolPhase,
      s.slotState,
      s.dwellAlertLevel,
      s.maxBatchSlots,
      s.maxTotalItems,
      s.occupiedSlots,
      s.reservedSlots,
      s.occupiedItems,
      s.reservedItems,
      s.partitionMaxBatchSlots,
      s.partitionMaxTotalItems,
      s.partitionOccupiedSlots,
      s.partitionReservedSlots,
      s.partitionOccupiedItems,
      s.partitionReservedItems,
      s.occupiedAmountMinor,
      s.reservedAmountMinor,
      s.partitionOccupiedAmountMinor,
      s.partitionReservedAmountMinor
    )
    val seeded = seedPool(testKit, seed)
    val before = snap(queryView(testKit, seeded.ref))
    if (w.reservationExpired) seeded.clockMs.set(seeded.trackedLeaseExpiresAtMs + 100L)
    val reqPoolId = if (w.poolIdMatches) seeded.poolId else CustodyPoolId("pool-mismatch")
    val reqResId = if (w.reservationExists) seeded.trackedResId else CustodyReservationId("res-unknown")
    val reqBatchId = if (w.batchMatches) seeded.trackedBatchId else ProcessBatchId("pb-wrong")
    val outcome = executeAndClassify(
      testKit,
      seeded,
      r => RenewReservationCommand(reqPoolId, TrackedSlot, reqResId, reqBatchId, Some(w.newLeaseTtlMillis), r),
      Outcome.Rejected.apply,
      Outcome.Emitted.apply,
      Outcome.SucceededEmpty
    )
    val after = snap(queryView(testKit, seeded.ref))
    testKit.stop(seeded.ref)
    ExecutionResult(before, outcome, after)
  }
}

final class CustodyPoolCancelReservationContractDriverSpec
    extends CustodyPoolCancelReservationEarsContractSpec
    with BeforeAndAfterAll {
  import CustodyPoolCancelReservationEarsContract._
  private val testKit = newTestKit("CpCancelTck")
  override protected def afterAll(): Unit = { testKit.shutdownTestKit(); super.afterAll() }

  private def snap(v: CustodyPoolView): StateSnapshot = {
    val (gS, gI, pMS, pMI, pOS, pRS, pOI, pRI, pOA, pRA) = viewCaps(v)
    StateSnapshot(
      v.dwellAlertLevelOf(TrackedSlot).name,
      gS,
      gI,
      v.occupiedAmountMinor,
      v.occupiedItems,
      v.occupiedSlots,
      pMS,
      pMI,
      pOA,
      pOI,
      pOS,
      pRA,
      pRI,
      pRS,
      v.poolPhase,
      v.reservedAmountMinor,
      v.reservedItems,
      v.reservedSlots,
      v.slotStateOf(TrackedSlot)
    )
  }

  override protected def driveCancelReservation(w: Witness): ExecutionResult = {
    val s = w.state
    val seed = PoolSeed(
      s.poolPhase,
      s.slotState,
      s.dwellAlertLevel,
      s.maxBatchSlots,
      s.maxTotalItems,
      s.occupiedSlots,
      s.reservedSlots,
      s.occupiedItems,
      s.reservedItems,
      s.partitionMaxBatchSlots,
      s.partitionMaxTotalItems,
      s.partitionOccupiedSlots,
      s.partitionReservedSlots,
      s.partitionOccupiedItems,
      s.partitionReservedItems,
      s.occupiedAmountMinor,
      s.reservedAmountMinor,
      s.partitionOccupiedAmountMinor,
      s.partitionReservedAmountMinor,
      preferredTrackedItems = Some(w.reservedItemCount),
      preferredTrackedAmount = Some(w.reservedAmountMinor)
    )
    val seeded = seedPool(testKit, seed)
    val before = snap(queryView(testKit, seeded.ref))
    val reqPoolId = if (w.poolIdMatches) seeded.poolId else CustodyPoolId("pool-mismatch")
    val reqResId = if (w.reservationExists) seeded.trackedResId else CustodyReservationId("res-unknown")
    val reqBatchId = if (w.batchMatches) seeded.trackedBatchId else ProcessBatchId("pb-wrong")
    val reqReason = if (w.reasonPresent) "cancel-ok" else "   "
    val outcome = executeAndClassify(
      testKit,
      seeded,
      r =>
        CancelReservationCommand(
          reqPoolId,
          TrackedSlot,
          reqResId,
          reqBatchId,
          reqReason,
          w.reservedItemCount,
          w.reservedAmountMinor,
          r
        ),
      Outcome.Rejected.apply,
      Outcome.Emitted.apply,
      Outcome.SucceededEmpty
    )
    val after = snap(queryView(testKit, seeded.ref))
    testKit.stop(seeded.ref)
    ExecutionResult(before, outcome, after)
  }
}

final class CustodyPoolExpireReservationContractDriverSpec
    extends CustodyPoolExpireReservationEarsContractSpec
    with BeforeAndAfterAll {
  import CustodyPoolExpireReservationEarsContract._
  private val testKit = newTestKit("CpExpireTck")
  override protected def afterAll(): Unit = { testKit.shutdownTestKit(); super.afterAll() }

  private def snap(v: CustodyPoolView): StateSnapshot = {
    val (gS, gI, pMS, pMI, pOS, pRS, pOI, pRI, pOA, pRA) = viewCaps(v)
    StateSnapshot(
      v.dwellAlertLevelOf(TrackedSlot).name,
      gS,
      gI,
      v.occupiedAmountMinor,
      v.occupiedItems,
      v.occupiedSlots,
      pMS,
      pMI,
      pOA,
      pOI,
      pOS,
      pRA,
      pRI,
      pRS,
      v.poolPhase,
      v.reservedAmountMinor,
      v.reservedItems,
      v.reservedSlots,
      v.slotStateOf(TrackedSlot)
    )
  }

  override protected def driveExpireReservation(w: Witness): ExecutionResult = {
    val s = w.state
    val seed = PoolSeed(
      s.poolPhase,
      s.slotState,
      s.dwellAlertLevel,
      s.maxBatchSlots,
      s.maxTotalItems,
      s.occupiedSlots,
      s.reservedSlots,
      s.occupiedItems,
      s.reservedItems,
      s.partitionMaxBatchSlots,
      s.partitionMaxTotalItems,
      s.partitionOccupiedSlots,
      s.partitionReservedSlots,
      s.partitionOccupiedItems,
      s.partitionReservedItems,
      s.occupiedAmountMinor,
      s.reservedAmountMinor,
      s.partitionOccupiedAmountMinor,
      s.partitionReservedAmountMinor,
      preferredTrackedItems = Some(w.reservedItemCount),
      preferredTrackedAmount = Some(w.reservedAmountMinor)
    )
    val seeded = seedPool(testKit, seed)
    val before = snap(queryView(testKit, seeded.ref))
    if (w.leaseElapsed) seeded.clockMs.set(seeded.trackedLeaseExpiresAtMs + 100L)
    val reqPoolId = if (w.poolIdMatches) seeded.poolId else CustodyPoolId("pool-mismatch")
    val reqResId = if (w.reservationExists) seeded.trackedResId else CustodyReservationId("res-unknown")
    val outcome = executeAndClassify(
      testKit,
      seeded,
      r => ExpireReservationCommand(reqPoolId, TrackedSlot, reqResId, w.reservedItemCount, w.reservedAmountMinor, r),
      Outcome.Rejected.apply,
      Outcome.Emitted.apply,
      Outcome.SucceededEmpty
    )
    val after = snap(queryView(testKit, seeded.ref))
    testKit.stop(seeded.ref)
    ExecutionResult(before, outcome, after)
  }
}

final class CustodyPoolConfirmDepositContractDriverSpec
    extends CustodyPoolConfirmDepositEarsContractSpec
    with BeforeAndAfterAll {
  import CustodyPoolConfirmDepositEarsContract._
  private val testKit = newTestKit("CpDepositTck")
  override protected def afterAll(): Unit = { testKit.shutdownTestKit(); super.afterAll() }

  private def snap(v: CustodyPoolView): StateSnapshot = {
    val (gS, gI, pMS, pMI, pOS, pRS, pOI, pRI, pOA, pRA) = viewCaps(v)
    StateSnapshot(
      v.dwellAlertLevelOf(TrackedSlot).name,
      gS,
      gI,
      v.occupiedAmountMinor,
      v.occupiedItems,
      v.occupiedSlots,
      pMS,
      pMI,
      pOA,
      pOI,
      pOS,
      pRA,
      pRI,
      pRS,
      v.poolPhase,
      v.reservedAmountMinor,
      v.reservedItems,
      v.reservedSlots,
      v.slotStateOf(TrackedSlot)
    )
  }

  override protected def driveConfirmDeposit(w: Witness): ExecutionResult = {
    val s = w.state
    val seed = PoolSeed(
      s.poolPhase,
      s.slotState,
      s.dwellAlertLevel,
      s.maxBatchSlots,
      s.maxTotalItems,
      s.occupiedSlots,
      s.reservedSlots,
      s.occupiedItems,
      s.reservedItems,
      s.partitionMaxBatchSlots,
      s.partitionMaxTotalItems,
      s.partitionOccupiedSlots,
      s.partitionReservedSlots,
      s.partitionOccupiedItems,
      s.partitionReservedItems,
      s.occupiedAmountMinor,
      s.reservedAmountMinor,
      s.partitionOccupiedAmountMinor,
      s.partitionReservedAmountMinor,
      preferredTrackedItems = Some(w.depositedItemCount),
      preferredTrackedAmount = Some(w.depositedAmountMinor)
    )
    val seeded = seedPool(testKit, seed)
    val before = snap(queryView(testKit, seeded.ref))
    if (w.reservationExpired) seeded.clockMs.set(seeded.trackedLeaseExpiresAtMs + 100L)
    val reqPoolId = if (w.poolIdMatches) seeded.poolId else CustodyPoolId("pool-mismatch")
    val reqResId =
      if (s.slotState == CustodySlotStateNames.Occupied) {
        if (w.alreadyDepositedSameReservation) seeded.trackedResId else CustodyReservationId("res-other-conflict")
      } else {
        if (w.reservationExists) seeded.trackedResId else CustodyReservationId("res-unknown")
      }
    val reqBatchId = if (w.batchMatches) seeded.trackedBatchId else ProcessBatchId("pb-wrong")
    val reqKey = if (w.custodyKeyValid) TrackedKey else CustodyKey("   ")
    val outcome = executeAndClassify(
      testKit,
      seeded,
      r =>
        ConfirmDepositCommand(
          reqPoolId,
          TrackedSlot,
          seeded.trackedEntryId,
          reqResId,
          reqBatchId,
          reqKey,
          w.depositedItemCount,
          w.depositedAmountMinor,
          w.duplicateCustodyElsewhere,
          r
        ),
      Outcome.Rejected.apply,
      Outcome.Emitted.apply,
      Outcome.SucceededEmpty
    )
    val after = snap(queryView(testKit, seeded.ref))
    testKit.stop(seeded.ref)
    ExecutionResult(before, outcome, after)
  }
}

final class CustodyPoolWithdrawEntryContractDriverSpec
    extends CustodyPoolWithdrawEntryEarsContractSpec
    with BeforeAndAfterAll {
  import CustodyPoolWithdrawEntryEarsContract._
  private val testKit = newTestKit("CpWithdrawTck")
  override protected def afterAll(): Unit = { testKit.shutdownTestKit(); super.afterAll() }

  private def snap(v: CustodyPoolView): StateSnapshot = {
    val (gS, gI, pMS, pMI, pOS, pRS, pOI, pRI, pOA, pRA) = viewCaps(v)
    StateSnapshot(
      v.dwellAlertLevelOf(TrackedSlot).name,
      gS,
      gI,
      v.occupiedAmountMinor,
      v.occupiedItems,
      v.occupiedSlots,
      pMS,
      pMI,
      pOA,
      pOI,
      pOS,
      pRA,
      pRI,
      pRS,
      v.poolPhase,
      v.reservedAmountMinor,
      v.reservedItems,
      v.reservedSlots,
      v.slotStateOf(TrackedSlot)
    )
  }

  override protected def driveWithdrawEntry(w: Witness): ExecutionResult = {
    val s = w.state
    val seed = PoolSeed(
      s.poolPhase,
      s.slotState,
      s.dwellAlertLevel,
      s.maxBatchSlots,
      s.maxTotalItems,
      s.occupiedSlots,
      s.reservedSlots,
      s.occupiedItems,
      s.reservedItems,
      s.partitionMaxBatchSlots,
      s.partitionMaxTotalItems,
      s.partitionOccupiedSlots,
      s.partitionReservedSlots,
      s.partitionOccupiedItems,
      s.partitionReservedItems,
      s.occupiedAmountMinor,
      s.reservedAmountMinor,
      s.partitionOccupiedAmountMinor,
      s.partitionReservedAmountMinor,
      preferredTrackedItems = Some(w.withdrawnItemCount),
      preferredTrackedAmount = Some(w.withdrawnAmountMinor)
    )
    val seeded = seedPool(testKit, seed)
    val before = snap(queryView(testKit, seeded.ref))
    val reqPoolId = if (w.poolIdMatches) seeded.poolId else CustodyPoolId("pool-mismatch")
    val reqEntryId = if (w.entryExists) seeded.trackedEntryId else CustodyEntryId("ent-unknown")
    val reqKey = if (w.custodyKeyMatches) TrackedKey else CustodyKey("ckey-wrong")
    val outcome = executeAndClassify(
      testKit,
      seeded,
      r =>
        WithdrawEntryCommand(
          reqPoolId,
          TrackedSlot,
          reqEntryId,
          reqKey,
          w.destinationAuthorized,
          w.withdrawnItemCount,
          w.withdrawnAmountMinor,
          r
        ),
      Outcome.Rejected.apply,
      Outcome.Emitted.apply,
      Outcome.SucceededEmpty
    )
    val after = snap(queryView(testKit, seeded.ref))
    testKit.stop(seeded.ref)
    ExecutionResult(before, outcome, after)
  }
}

final class CustodyPoolLockEntryForReBatchContractDriverSpec
    extends CustodyPoolLockEntryForReBatchEarsContractSpec
    with BeforeAndAfterAll {
  import CustodyPoolLockEntryForReBatchEarsContract._
  private val testKit = newTestKit("CpLockTck")
  override protected def afterAll(): Unit = { testKit.shutdownTestKit(); super.afterAll() }

  private def snap(v: CustodyPoolView): StateSnapshot = {
    val (gS, gI, pMS, pMI, pOS, pRS, pOI, pRI, pOA, pRA) = viewCaps(v)
    StateSnapshot(
      v.dwellAlertLevelOf(TrackedSlot).name,
      gS,
      gI,
      v.occupiedAmountMinor,
      v.occupiedItems,
      v.occupiedSlots,
      pMS,
      pMI,
      pOA,
      pOI,
      pOS,
      pRA,
      pRI,
      pRS,
      v.poolPhase,
      v.reservedAmountMinor,
      v.reservedItems,
      v.reservedSlots,
      v.slotStateOf(TrackedSlot)
    )
  }

  override protected def driveLockEntryForReBatch(w: Witness): ExecutionResult = {
    val s = w.state
    val seed = PoolSeed(
      s.poolPhase,
      s.slotState,
      s.dwellAlertLevel,
      s.maxBatchSlots,
      s.maxTotalItems,
      s.occupiedSlots,
      s.reservedSlots,
      s.occupiedItems,
      s.reservedItems,
      s.partitionMaxBatchSlots,
      s.partitionMaxTotalItems,
      s.partitionOccupiedSlots,
      s.partitionReservedSlots,
      s.partitionOccupiedItems,
      s.partitionReservedItems,
      s.occupiedAmountMinor,
      s.reservedAmountMinor,
      s.partitionOccupiedAmountMinor,
      s.partitionReservedAmountMinor
    )
    val seeded = seedPool(testKit, seed)
    val before = snap(queryView(testKit, seeded.ref))
    val reqPoolId = if (w.poolIdMatches) seeded.poolId else CustodyPoolId("pool-mismatch")
    val reqEntryId = if (w.entryExists) seeded.trackedEntryId else CustodyEntryId("ent-unknown")
    val reqRbId =
      if (!w.reBatchIdValid) ReBatchId("   ")
      else if (s.slotState == CustodySlotStateNames.LockedForReBatch && !w.sameReBatchOwner)
        ReBatchId("rb-foreign-owner")
      else TrackedReBatch
    val reqKey = if (w.custodyKeyMatches) TrackedKey else CustodyKey("ckey-wrong")
    val reqWo = if (w.sameWorkOrder) TrackedWo else WorkOrderId("wo-other")
    val outcome = executeAndClassify(
      testKit,
      seeded,
      r => LockEntryForReBatchCommand(reqPoolId, TrackedSlot, reqEntryId, reqRbId, reqKey, reqWo, r),
      Outcome.Rejected.apply,
      Outcome.Emitted.apply,
      Outcome.SucceededEmpty
    )
    val after = snap(queryView(testKit, seeded.ref))
    testKit.stop(seeded.ref)
    ExecutionResult(before, outcome, after)
  }
}

final class CustodyPoolReleaseReBatchLockContractDriverSpec
    extends CustodyPoolReleaseReBatchLockEarsContractSpec
    with BeforeAndAfterAll {
  import CustodyPoolReleaseReBatchLockEarsContract._
  private val testKit = newTestKit("CpUnlockTck")
  override protected def afterAll(): Unit = { testKit.shutdownTestKit(); super.afterAll() }

  private def snap(v: CustodyPoolView): StateSnapshot = {
    val (gS, gI, pMS, pMI, pOS, pRS, pOI, pRI, pOA, pRA) = viewCaps(v)
    StateSnapshot(
      v.dwellAlertLevelOf(TrackedSlot).name,
      gS,
      gI,
      v.occupiedAmountMinor,
      v.occupiedItems,
      v.occupiedSlots,
      pMS,
      pMI,
      pOA,
      pOI,
      pOS,
      pRA,
      pRI,
      pRS,
      v.poolPhase,
      v.reservedAmountMinor,
      v.reservedItems,
      v.reservedSlots,
      v.slotStateOf(TrackedSlot)
    )
  }

  override protected def driveReleaseReBatchLock(w: Witness): ExecutionResult = {
    val s = w.state
    val seed = PoolSeed(
      s.poolPhase,
      s.slotState,
      s.dwellAlertLevel,
      s.maxBatchSlots,
      s.maxTotalItems,
      s.occupiedSlots,
      s.reservedSlots,
      s.occupiedItems,
      s.reservedItems,
      s.partitionMaxBatchSlots,
      s.partitionMaxTotalItems,
      s.partitionOccupiedSlots,
      s.partitionReservedSlots,
      s.partitionOccupiedItems,
      s.partitionReservedItems,
      s.occupiedAmountMinor,
      s.reservedAmountMinor,
      s.partitionOccupiedAmountMinor,
      s.partitionReservedAmountMinor
    )
    val seeded = seedPool(testKit, seed)
    val before = snap(queryView(testKit, seeded.ref))
    val reqPoolId = if (w.poolIdMatches) seeded.poolId else CustodyPoolId("pool-mismatch")
    val reqEntryId = if (w.entryExists) seeded.trackedEntryId else CustodyEntryId("ent-unknown")
    val reqRbId = if (w.reBatchIdMatches) TrackedReBatch else ReBatchId("rb-wrong")
    val reqReason = if (w.reasonPresent) "comp-release" else "   "
    val outcome = executeAndClassify(
      testKit,
      seeded,
      r => ReleaseReBatchLockCommand(reqPoolId, TrackedSlot, reqEntryId, reqRbId, reqReason, r),
      Outcome.Rejected.apply,
      Outcome.Emitted.apply,
      Outcome.SucceededEmpty
    )
    val after = snap(queryView(testKit, seeded.ref))
    testKit.stop(seeded.ref)
    ExecutionResult(before, outcome, after)
  }
}

final class CustodyPoolConsumeLockedEntryForReBatchContractDriverSpec
    extends CustodyPoolConsumeLockedEntryForReBatchEarsContractSpec
    with BeforeAndAfterAll {
  import CustodyPoolConsumeLockedEntryForReBatchEarsContract._
  private val testKit = newTestKit("CpConsumeTck")
  override protected def afterAll(): Unit = { testKit.shutdownTestKit(); super.afterAll() }

  private def snap(v: CustodyPoolView): StateSnapshot = {
    val (gS, gI, pMS, pMI, pOS, pRS, pOI, pRI, pOA, pRA) = viewCaps(v)
    StateSnapshot(
      v.dwellAlertLevelOf(TrackedSlot).name,
      gS,
      gI,
      v.occupiedAmountMinor,
      v.occupiedItems,
      v.occupiedSlots,
      pMS,
      pMI,
      pOA,
      pOI,
      pOS,
      pRA,
      pRI,
      pRS,
      v.poolPhase,
      v.reservedAmountMinor,
      v.reservedItems,
      v.reservedSlots,
      v.slotStateOf(TrackedSlot)
    )
  }

  override protected def driveConsumeLockedEntryForReBatch(w: Witness): ExecutionResult = {
    val s = w.state
    val seed = PoolSeed(
      s.poolPhase,
      s.slotState,
      s.dwellAlertLevel,
      s.maxBatchSlots,
      s.maxTotalItems,
      s.occupiedSlots,
      s.reservedSlots,
      s.occupiedItems,
      s.reservedItems,
      s.partitionMaxBatchSlots,
      s.partitionMaxTotalItems,
      s.partitionOccupiedSlots,
      s.partitionReservedSlots,
      s.partitionOccupiedItems,
      s.partitionReservedItems,
      s.occupiedAmountMinor,
      s.reservedAmountMinor,
      s.partitionOccupiedAmountMinor,
      s.partitionReservedAmountMinor,
      preferredTrackedItems = Some(w.consumedItemCount),
      preferredTrackedAmount = Some(w.consumedAmountMinor)
    )
    val seeded = seedPool(testKit, seed)
    val before = snap(queryView(testKit, seeded.ref))
    val reqPoolId = if (w.poolIdMatches) seeded.poolId else CustodyPoolId("pool-mismatch")
    val reqEntryId = if (w.entryExists) seeded.trackedEntryId else CustodyEntryId("ent-unknown")
    val reqRbId = if (w.reBatchIdMatches) TrackedReBatch else ReBatchId("rb-wrong")
    val outcome = executeAndClassify(
      testKit,
      seeded,
      r =>
        ConsumeLockedEntryForReBatchCommand(
          reqPoolId,
          TrackedSlot,
          reqEntryId,
          reqRbId,
          w.lineageCommitted,
          w.consumedItemCount,
          w.consumedAmountMinor,
          r
        ),
      Outcome.Rejected.apply,
      Outcome.Emitted.apply,
      Outcome.SucceededEmpty
    )
    val after = snap(queryView(testKit, seeded.ref))
    testKit.stop(seeded.ref)
    ExecutionResult(before, outcome, after)
  }
}

final class CustodyPoolEscalateDwellAlertContractDriverSpec
    extends CustodyPoolEscalateDwellAlertEarsContractSpec
    with BeforeAndAfterAll {
  import CustodyPoolEscalateDwellAlertEarsContract._
  private val testKit = newTestKit("CpDwellTck")
  override protected def afterAll(): Unit = { testKit.shutdownTestKit(); super.afterAll() }

  private def snap(v: CustodyPoolView): StateSnapshot = {
    val (gS, gI, pMS, pMI, pOS, pRS, pOI, pRI, pOA, pRA) = viewCaps(v)
    StateSnapshot(
      v.dwellAlertLevelOf(TrackedSlot).name,
      gS,
      gI,
      v.occupiedAmountMinor,
      v.occupiedItems,
      v.occupiedSlots,
      pMS,
      pMI,
      pOA,
      pOI,
      pOS,
      pRA,
      pRI,
      pRS,
      v.poolPhase,
      v.reservedAmountMinor,
      v.reservedItems,
      v.reservedSlots,
      v.slotStateOf(TrackedSlot)
    )
  }

  override protected def driveEscalateDwellAlert(w: Witness): ExecutionResult = {
    val s = w.state
    val seed = PoolSeed(
      s.poolPhase,
      s.slotState,
      s.dwellAlertLevel,
      s.maxBatchSlots,
      s.maxTotalItems,
      s.occupiedSlots,
      s.reservedSlots,
      s.occupiedItems,
      s.reservedItems,
      s.partitionMaxBatchSlots,
      s.partitionMaxTotalItems,
      s.partitionOccupiedSlots,
      s.partitionReservedSlots,
      s.partitionOccupiedItems,
      s.partitionReservedItems,
      s.occupiedAmountMinor,
      s.reservedAmountMinor,
      s.partitionOccupiedAmountMinor,
      s.partitionReservedAmountMinor
    )
    val seeded = seedPool(testKit, seed)
    val before = snap(queryView(testKit, seeded.ref))
    seeded.clockMs.set(seeded.trackedStoredAtMs + 1000L)
    val warnMs = if (w.warningThresholdElapsed) 500L else 2000L
    val escMs = if (w.escalatedThresholdElapsed) 800L else 3000L
    val reqPoolId = if (w.poolIdMatches) seeded.poolId else CustodyPoolId("pool-mismatch")
    val reqEntryId = if (w.entryExists) seeded.trackedEntryId else CustodyEntryId("ent-unknown")
    val outcome = executeAndClassify(
      testKit,
      seeded,
      r => EscalateDwellAlertCommand(reqPoolId, TrackedSlot, reqEntryId, Some(warnMs), Some(escMs), r),
      Outcome.Rejected.apply,
      Outcome.Emitted.apply,
      Outcome.SucceededEmpty
    )
    val after = snap(queryView(testKit, seeded.ref))
    testKit.stop(seeded.ref)
    ExecutionResult(before, outcome, after)
  }
}

final class CustodyPoolBeginDrainContractDriverSpec
    extends CustodyPoolBeginDrainEarsContractSpec
    with BeforeAndAfterAll {
  import CustodyPoolBeginDrainEarsContract._
  private val testKit = newTestKit("CpDrainTck")
  override protected def afterAll(): Unit = { testKit.shutdownTestKit(); super.afterAll() }

  private def snap(v: CustodyPoolView): StateSnapshot = {
    val (gS, gI, pMS, pMI, pOS, pRS, pOI, pRI, pOA, pRA) = viewCaps(v)
    StateSnapshot(
      v.dwellAlertLevelOf(TrackedSlot).name,
      gS,
      gI,
      v.occupiedAmountMinor,
      v.occupiedItems,
      v.occupiedSlots,
      pMS,
      pMI,
      pOA,
      pOI,
      pOS,
      pRA,
      pRI,
      pRS,
      v.poolPhase,
      v.reservedAmountMinor,
      v.reservedItems,
      v.reservedSlots,
      v.slotStateOf(TrackedSlot)
    )
  }

  override protected def driveBeginDrain(w: Witness): ExecutionResult = {
    val s = w.state
    val seed = PoolSeed(
      s.poolPhase,
      s.slotState,
      s.dwellAlertLevel,
      s.maxBatchSlots,
      s.maxTotalItems,
      s.occupiedSlots,
      s.reservedSlots,
      s.occupiedItems,
      s.reservedItems,
      s.partitionMaxBatchSlots,
      s.partitionMaxTotalItems,
      s.partitionOccupiedSlots,
      s.partitionReservedSlots,
      s.partitionOccupiedItems,
      s.partitionReservedItems,
      s.occupiedAmountMinor,
      s.reservedAmountMinor,
      s.partitionOccupiedAmountMinor,
      s.partitionReservedAmountMinor
    )
    val seeded = seedPool(testKit, seed)
    val before = snap(queryView(testKit, seeded.ref))
    val reqPoolId = if (w.poolIdMatches) seeded.poolId else CustodyPoolId("pool-mismatch")
    val actor = actorFor(w.operatorAuthorized, w.operatorPresent, w.reasonPresent)
    val outcome = executeAndClassify(
      testKit,
      seeded,
      r => BeginDrainCommand(reqPoolId, actor, r),
      Outcome.Rejected.apply,
      Outcome.Emitted.apply,
      Outcome.SucceededEmpty
    )
    val after = snap(queryView(testKit, seeded.ref))
    testKit.stop(seeded.ref)
    ExecutionResult(before, outcome, after)
  }
}

final class CustodyPoolResumePoolContractDriverSpec
    extends CustodyPoolResumePoolEarsContractSpec
    with BeforeAndAfterAll {
  import CustodyPoolResumePoolEarsContract._
  private val testKit = newTestKit("CpResumeTck")
  override protected def afterAll(): Unit = { testKit.shutdownTestKit(); super.afterAll() }

  private def snap(v: CustodyPoolView): StateSnapshot = {
    val (gS, gI, pMS, pMI, pOS, pRS, pOI, pRI, pOA, pRA) = viewCaps(v)
    StateSnapshot(
      v.dwellAlertLevelOf(TrackedSlot).name,
      gS,
      gI,
      v.occupiedAmountMinor,
      v.occupiedItems,
      v.occupiedSlots,
      pMS,
      pMI,
      pOA,
      pOI,
      pOS,
      pRA,
      pRI,
      pRS,
      v.poolPhase,
      v.reservedAmountMinor,
      v.reservedItems,
      v.reservedSlots,
      v.slotStateOf(TrackedSlot)
    )
  }

  override protected def driveResumePool(w: Witness): ExecutionResult = {
    val s = w.state
    val seed = PoolSeed(
      s.poolPhase,
      s.slotState,
      s.dwellAlertLevel,
      s.maxBatchSlots,
      s.maxTotalItems,
      s.occupiedSlots,
      s.reservedSlots,
      s.occupiedItems,
      s.reservedItems,
      s.partitionMaxBatchSlots,
      s.partitionMaxTotalItems,
      s.partitionOccupiedSlots,
      s.partitionReservedSlots,
      s.partitionOccupiedItems,
      s.partitionReservedItems,
      s.occupiedAmountMinor,
      s.reservedAmountMinor,
      s.partitionOccupiedAmountMinor,
      s.partitionReservedAmountMinor
    )
    val seeded = seedPool(testKit, seed)
    val before = snap(queryView(testKit, seeded.ref))
    val reqPoolId = if (w.poolIdMatches) seeded.poolId else CustodyPoolId("pool-mismatch")
    val actor = actorFor(w.operatorAuthorized, w.operatorPresent, w.reasonPresent)
    val outcome = executeAndClassify(
      testKit,
      seeded,
      r => ResumePoolCommand(reqPoolId, actor, r),
      Outcome.Rejected.apply,
      Outcome.Emitted.apply,
      Outcome.SucceededEmpty
    )
    val after = snap(queryView(testKit, seeded.ref))
    testKit.stop(seeded.ref)
    ExecutionResult(before, outcome, after)
  }
}

final class CustodyPoolClosePoolContractDriverSpec extends CustodyPoolClosePoolEarsContractSpec with BeforeAndAfterAll {
  import CustodyPoolClosePoolEarsContract._
  private val testKit = newTestKit("CpCloseTck")
  override protected def afterAll(): Unit = { testKit.shutdownTestKit(); super.afterAll() }

  private def snap(v: CustodyPoolView): StateSnapshot = {
    val (gS, gI, pMS, pMI, pOS, pRS, pOI, pRI, pOA, pRA) = viewCaps(v)
    StateSnapshot(
      v.dwellAlertLevelOf(TrackedSlot).name,
      gS,
      gI,
      v.occupiedAmountMinor,
      v.occupiedItems,
      v.occupiedSlots,
      pMS,
      pMI,
      pOA,
      pOI,
      pOS,
      pRA,
      pRI,
      pRS,
      v.poolPhase,
      v.reservedAmountMinor,
      v.reservedItems,
      v.reservedSlots,
      v.slotStateOf(TrackedSlot)
    )
  }

  override protected def driveClosePool(w: Witness): ExecutionResult = {
    val s = w.state
    val seed = PoolSeed(
      s.poolPhase,
      s.slotState,
      s.dwellAlertLevel,
      s.maxBatchSlots,
      s.maxTotalItems,
      s.occupiedSlots,
      s.reservedSlots,
      s.occupiedItems,
      s.reservedItems,
      s.partitionMaxBatchSlots,
      s.partitionMaxTotalItems,
      s.partitionOccupiedSlots,
      s.partitionReservedSlots,
      s.partitionOccupiedItems,
      s.partitionReservedItems,
      s.occupiedAmountMinor,
      s.reservedAmountMinor,
      s.partitionOccupiedAmountMinor,
      s.partitionReservedAmountMinor
    )
    val seeded = seedPool(testKit, seed)
    val before = snap(queryView(testKit, seeded.ref))
    val reqPoolId = if (w.poolIdMatches) seeded.poolId else CustodyPoolId("pool-mismatch")
    val actor = actorFor(w.operatorAuthorized, w.operatorPresent, w.reasonPresent)
    val outcome = executeAndClassify(
      testKit,
      seeded,
      r => ClosePoolCommand(reqPoolId, actor, r),
      Outcome.Rejected.apply,
      Outcome.Emitted.apply,
      Outcome.SucceededEmpty
    )
    val after = snap(queryView(testKit, seeded.ref))
    testKit.stop(seeded.ref)
    ExecutionResult(before, outcome, after)
  }
}

final class CustodyPoolEvaluateDispatchPriorityContractDriverSpec
    extends CustodyPoolEvaluateDispatchPriorityEarsContractSpec
    with BeforeAndAfterAll {
  import CustodyPoolEvaluateDispatchPriorityEarsContract._
  private val testKit = newTestKit("CpPriorityTck")
  override protected def afterAll(): Unit = { testKit.shutdownTestKit(); super.afterAll() }

  private def snap(v: CustodyPoolView): StateSnapshot = {
    val (gS, gI, pMS, pMI, pOS, pRS, pOI, pRI, pOA, pRA) = viewCaps(v)
    StateSnapshot(
      v.dwellAlertLevelOf(TrackedSlot).name,
      v.lastComparisonOutcomeName,
      gS,
      gI,
      v.occupiedAmountMinor,
      v.occupiedItems,
      v.occupiedSlots,
      pMS,
      pMI,
      pOA,
      pOI,
      pOS,
      pRA,
      pRI,
      pRS,
      v.poolPhase,
      v.reservedAmountMinor,
      v.reservedItems,
      v.reservedSlots,
      v.slotStateOf(TrackedSlot)
    )
  }

  override protected def driveEvaluateDispatchPriority(w: Witness): ExecutionResult = {
    val s = w.state
    val seed = PoolSeed(
      s.poolPhase,
      s.slotState,
      s.dwellAlertLevel,
      s.maxBatchSlots,
      s.maxTotalItems,
      s.occupiedSlots,
      s.reservedSlots,
      s.occupiedItems,
      s.reservedItems,
      s.partitionMaxBatchSlots,
      s.partitionMaxTotalItems,
      s.partitionOccupiedSlots,
      s.partitionReservedSlots,
      s.partitionOccupiedItems,
      s.partitionReservedItems,
      s.occupiedAmountMinor,
      s.reservedAmountMinor,
      s.partitionOccupiedAmountMinor,
      s.partitionReservedAmountMinor,
      lastComparisonOutcome = s.lastComparisonOutcome
    )
    val seeded = seedPool(testKit, seed)
    val before = snap(queryView(testKit, seeded.ref))
    val lhs = BatchDispatchCandidate(
      canonicalIdForRank(w.lhsIdRank),
      w.lhsItemCount,
      w.lhsPriorityTier,
      if (w.lhsHasDeadline) Some(w.lhsDeadlineMillis) else None,
      w.lhsContextAffinity,
      w.lhsRegisteredAtMillis
    )
    val rhs = BatchDispatchCandidate(
      canonicalIdForRank(w.rhsIdRank),
      w.rhsItemCount,
      w.rhsPriorityTier,
      if (w.rhsHasDeadline) Some(w.rhsDeadlineMillis) else None,
      w.rhsContextAffinity,
      w.rhsRegisteredAtMillis
    )
    val beforeCnt = persistedCount(testKit, seeded.poolId)
    val probe = testKit.createTestProbe[Either[RejectCode, DispatchComparisonOutcome]]()
    seeded.ref ! EvaluateDispatchPriorityCommand(lhs, rhs, w.nowMillis, probe.ref)
    val reply = probe.receiveMessage()
    val delta = persistedDeltaNames(testKit, seeded.poolId, beforeCnt)
    assert(delta.isEmpty, s"EvaluateDispatchPriority MUST NOT persist durable events: $delta")
    val outcome = reply match {
      case Left(err) => Outcome.Rejected(err.businessCode)
      case Right(out) => Outcome.Transitioned("lastComparisonOutcome", out.name)
    }
    val after = snap(queryView(testKit, seeded.ref))
    testKit.stop(seeded.ref)
    ExecutionResult(before, outcome, after)
  }
}

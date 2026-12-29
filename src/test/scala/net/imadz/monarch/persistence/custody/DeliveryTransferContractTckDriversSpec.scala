package net.imadz.monarch.persistence.custody

import net.imadz.monarch.domain._
import net.imadz.monarch.persistence.custody.DeliveryTransferCommand._
import net.imadz.monarch.persistence.custody.DeliveryTransferTckHarness._
import org.scalatest.BeforeAndAfterAll

/** Concrete Driver subclasses wiring ALL 13 locked `DeliveryTransfer*EarsContractSpec` TCKs to the live
  * `DeliveryTransfer` EventSourcedBehavior (`verify-slice-traceability.mjs` enforces 0 `UNWIRED_CONTRACT_TCK`).
  */
final class DeliveryTransferPlanTransferContractDriverSpec
    extends DeliveryTransferPlanTransferEarsContractSpec
    with BeforeAndAfterAll {
  import DeliveryTransferPlanTransferEarsContract._
  private val testKit = newTestKit("DtPlanTck")
  override protected def afterAll(): Unit = { testKit.shutdownTestKit(); super.afterAll() }

  private def snap(v: DeliveryTransferView): StateSnapshot =
    StateSnapshot(
      amountMinor = v.amountMinor,
      attemptEpoch = v.attemptEpoch,
      custodyStage = v.custodyStage,
      destBinding = v.destBinding,
      divertCount = v.divertCount,
      driverHookActive = v.driverHookActive,
      hasConveyanceUnit = v.hasConveyanceUnit,
      itemCount = canonicalItemCount(v),
      verificationStatus = v.verificationStatus
    )

  override protected def drivePlanTransfer(w: Witness): ExecutionResult = {
    val s = w.state
    val seeded = seedTransfer(
      testKit,
      TransferSeed(
        s.custodyStage,
        s.destBinding,
        s.verificationStatus,
        s.driverHookActive,
        s.itemCount,
        s.amountMinor,
        s.attemptEpoch,
        s.divertCount,
        s.hasConveyanceUnit
      )
    )
    val before = snap(queryView(testKit, seeded.ref))
    val reqTransferId = if (w.transferIdValid) seeded.transferId else TransferId("   ")
    val srcLoc = SourceLoc
    val dstLoc = if (w.sourceAndDestValid) InitialDestLoc else SourceLoc
    val resOpt =
      if (w.destReservationValid)
        Some(DestinationReservationProof(CustodyReservationId("res-plan-01"), seeded.clockMs.get() + DefaultLeaseTtlMs))
      else None
    val unitOpt = if (w.assignConveyanceUnit) Some(DefaultUnit) else None
    val outcome = executeAndClassify(
      testKit,
      seeded,
      r =>
        PlanTransferCommand(
          transferId = reqTransferId,
          processBatchId = ProcessBatchId("pb-plan-01"),
          workOrderId = WorkOrderId("wo-plan-01"),
          lotId = LotId("lot-plan-01"),
          sourceLocation = srcLoc,
          destLocation = dstLoc,
          destinationReservation = resOpt,
          itemCount = w.plannedItemCount,
          amountMinor = w.plannedAmountMinor,
          conveyanceUnitId = unitOpt,
          replyTo = r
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

final class DeliveryTransferAbortPlannedTransferContractDriverSpec
    extends DeliveryTransferAbortPlannedTransferEarsContractSpec
    with BeforeAndAfterAll {
  import DeliveryTransferAbortPlannedTransferEarsContract._
  private val testKit = newTestKit("DtAbortTck")
  override protected def afterAll(): Unit = { testKit.shutdownTestKit(); super.afterAll() }

  private def snap(v: DeliveryTransferView): StateSnapshot =
    StateSnapshot(
      v.amountMinor,
      v.attemptEpoch,
      v.custodyStage,
      v.destBinding,
      v.divertCount,
      v.driverHookActive,
      v.hasConveyanceUnit,
      canonicalItemCount(v),
      v.verificationStatus
    )

  override protected def driveAbortPlannedTransfer(w: Witness): ExecutionResult = {
    val s = w.state
    val seeded = seedTransfer(
      testKit,
      TransferSeed(
        s.custodyStage,
        s.destBinding,
        s.verificationStatus,
        s.driverHookActive,
        s.itemCount,
        s.amountMinor,
        s.attemptEpoch,
        s.divertCount,
        s.hasConveyanceUnit
      )
    )
    val before = snap(queryView(testKit, seeded.ref))
    val reqId = if (w.transferIdMatches) seeded.transferId else TransferId("xfer-mismatch")
    val reason = if (w.reasonPresent) "abort-before-unload" else "   "
    val outcome = executeAndClassify(
      testKit,
      seeded,
      r => AbortPlannedTransferCommand(reqId, reason, r),
      Outcome.Rejected.apply,
      Outcome.Emitted.apply,
      Outcome.SucceededEmpty
    )
    val after = snap(queryView(testKit, seeded.ref))
    testKit.stop(seeded.ref)
    ExecutionResult(before, outcome, after)
  }
}

final class DeliveryTransferBeginAcquireContractDriverSpec
    extends DeliveryTransferBeginAcquireEarsContractSpec
    with BeforeAndAfterAll {
  import DeliveryTransferBeginAcquireEarsContract._
  private val testKit = newTestKit("DtBeginAcqTck")
  override protected def afterAll(): Unit = { testKit.shutdownTestKit(); super.afterAll() }

  private def snap(v: DeliveryTransferView): StateSnapshot =
    StateSnapshot(
      v.amountMinor,
      v.attemptEpoch,
      v.custodyStage,
      v.destBinding,
      v.divertCount,
      v.driverHookActive,
      v.hasConveyanceUnit,
      canonicalItemCount(v),
      v.verificationStatus
    )

  override protected def driveBeginAcquire(w: Witness): ExecutionResult = {
    val s = w.state
    val seeded = seedTransfer(
      testKit,
      TransferSeed(
        s.custodyStage,
        s.destBinding,
        s.verificationStatus,
        s.driverHookActive,
        s.itemCount,
        s.amountMinor,
        s.attemptEpoch,
        s.divertCount,
        s.hasConveyanceUnit
      )
    )
    val before = snap(queryView(testKit, seeded.ref))
    if (!w.destReservationFresh) seeded.clockMs.addAndGet(DefaultLeaseTtlMs * 2L)
    val reqId = if (w.transferIdMatches) seeded.transferId else TransferId("xfer-mismatch")
    val outcome = executeAndClassify(
      testKit,
      seeded,
      r => BeginAcquireCommand(reqId, w.sourceReadyForUnload, r),
      Outcome.Rejected.apply,
      Outcome.Emitted.apply,
      Outcome.SucceededEmpty
    )
    val after = snap(queryView(testKit, seeded.ref))
    testKit.stop(seeded.ref)
    ExecutionResult(before, outcome, after)
  }
}

final class DeliveryTransferRecordMaterialAcquiredContractDriverSpec
    extends DeliveryTransferRecordMaterialAcquiredEarsContractSpec
    with BeforeAndAfterAll {
  import DeliveryTransferRecordMaterialAcquiredEarsContract._
  private val testKit = newTestKit("DtMatAcqTck")
  override protected def afterAll(): Unit = { testKit.shutdownTestKit(); super.afterAll() }

  private def snap(v: DeliveryTransferView): StateSnapshot =
    StateSnapshot(
      v.amountMinor,
      v.attemptEpoch,
      v.custodyStage,
      v.destBinding,
      v.divertCount,
      v.driverHookActive,
      v.hasConveyanceUnit,
      canonicalItemCount(v),
      v.verificationStatus
    )

  override protected def driveRecordMaterialAcquired(w: Witness): ExecutionResult = {
    val s = w.state
    val seeded = seedTransfer(
      testKit,
      TransferSeed(
        s.custodyStage,
        s.destBinding,
        s.verificationStatus,
        s.driverHookActive,
        s.itemCount,
        s.amountMinor,
        s.attemptEpoch,
        s.divertCount,
        s.hasConveyanceUnit
      )
    )
    val before = snap(queryView(testKit, seeded.ref))
    val reqId = if (w.transferIdMatches) seeded.transferId else TransferId("xfer-mismatch")
    val outcome = executeAndClassify(
      testKit,
      seeded,
      r => RecordMaterialAcquiredCommand(reqId, w.evEpoch, w.sourceDepartureConfirmed, r),
      Outcome.Rejected.apply,
      Outcome.Emitted.apply,
      Outcome.SucceededEmpty
    )
    val after = snap(queryView(testKit, seeded.ref))
    testKit.stop(seeded.ref)
    ExecutionResult(before, outcome, after)
  }
}

final class DeliveryTransferRecordAcquireFaultContractDriverSpec
    extends DeliveryTransferRecordAcquireFaultEarsContractSpec
    with BeforeAndAfterAll {
  import DeliveryTransferRecordAcquireFaultEarsContract._
  private val testKit = newTestKit("DtAcqFaultTck")
  override protected def afterAll(): Unit = { testKit.shutdownTestKit(); super.afterAll() }

  private def snap(v: DeliveryTransferView): StateSnapshot =
    StateSnapshot(
      v.amountMinor,
      v.attemptEpoch,
      v.custodyStage,
      v.destBinding,
      v.divertCount,
      v.driverHookActive,
      v.hasConveyanceUnit,
      canonicalItemCount(v),
      v.verificationStatus
    )

  override protected def driveRecordAcquireFault(w: Witness): ExecutionResult = {
    val s = w.state
    val seeded = seedTransfer(
      testKit,
      TransferSeed(
        s.custodyStage,
        s.destBinding,
        s.verificationStatus,
        s.driverHookActive,
        s.itemCount,
        s.amountMinor,
        s.attemptEpoch,
        s.divertCount,
        s.hasConveyanceUnit
      )
    )
    val before = snap(queryView(testKit, seeded.ref))
    val reqId = if (w.transferIdMatches) seeded.transferId else TransferId("xfer-mismatch")
    val reason = if (w.reasonPresent) "acquire-boundary-timeout" else "   "
    val outcome = executeAndClassify(
      testKit,
      seeded,
      r => RecordAcquireFaultCommand(reqId, w.evEpoch, reason, r),
      Outcome.Rejected.apply,
      Outcome.Emitted.apply,
      Outcome.SucceededEmpty
    )
    val after = snap(queryView(testKit, seeded.ref))
    testKit.stop(seeded.ref)
    ExecutionResult(before, outcome, after)
  }
}

final class DeliveryTransferRecordInTransitFaultContractDriverSpec
    extends DeliveryTransferRecordInTransitFaultEarsContractSpec
    with BeforeAndAfterAll {
  import DeliveryTransferRecordInTransitFaultEarsContract._
  private val testKit = newTestKit("DtTransitFaultTck")
  override protected def afterAll(): Unit = { testKit.shutdownTestKit(); super.afterAll() }

  private def snap(v: DeliveryTransferView): StateSnapshot =
    StateSnapshot(
      v.amountMinor,
      v.attemptEpoch,
      v.custodyStage,
      v.destBinding,
      v.divertCount,
      v.driverHookActive,
      v.hasConveyanceUnit,
      canonicalItemCount(v),
      v.verificationStatus
    )

  override protected def driveRecordInTransitFault(w: Witness): ExecutionResult = {
    val s = w.state
    val seeded = seedTransfer(
      testKit,
      TransferSeed(
        s.custodyStage,
        s.destBinding,
        s.verificationStatus,
        s.driverHookActive,
        s.itemCount,
        s.amountMinor,
        s.attemptEpoch,
        s.divertCount,
        s.hasConveyanceUnit
      )
    )
    val before = snap(queryView(testKit, seeded.ref))
    val reqId = if (w.transferIdMatches) seeded.transferId else TransferId("xfer-mismatch")
    val reason = if (w.reasonPresent) "carrier-fault-in-transit" else "   "
    val outcome = executeAndClassify(
      testKit,
      seeded,
      r => RecordInTransitFaultCommand(reqId, w.evEpoch, reason, r),
      Outcome.Rejected.apply,
      Outcome.Emitted.apply,
      Outcome.SucceededEmpty
    )
    val after = snap(queryView(testKit, seeded.ref))
    testKit.stop(seeded.ref)
    ExecutionResult(before, outcome, after)
  }
}

final class DeliveryTransferRecordReservationLostInTransitContractDriverSpec
    extends DeliveryTransferRecordReservationLostInTransitEarsContractSpec
    with BeforeAndAfterAll {
  import DeliveryTransferRecordReservationLostInTransitEarsContract._
  private val testKit = newTestKit("DtResLostTck")
  override protected def afterAll(): Unit = { testKit.shutdownTestKit(); super.afterAll() }

  private def snap(v: DeliveryTransferView): StateSnapshot =
    StateSnapshot(
      v.amountMinor,
      v.attemptEpoch,
      v.custodyStage,
      v.destBinding,
      v.divertCount,
      v.driverHookActive,
      v.hasConveyanceUnit,
      canonicalItemCount(v),
      v.verificationStatus
    )

  override protected def driveRecordReservationLostInTransit(w: Witness): ExecutionResult = {
    val s = w.state
    val seeded = seedTransfer(
      testKit,
      TransferSeed(
        s.custodyStage,
        s.destBinding,
        s.verificationStatus,
        s.driverHookActive,
        s.itemCount,
        s.amountMinor,
        s.attemptEpoch,
        s.divertCount,
        s.hasConveyanceUnit
      )
    )
    val before = snap(queryView(testKit, seeded.ref))
    val reqId = if (w.transferIdMatches) seeded.transferId else TransferId("xfer-mismatch")
    val reqResId =
      if (w.reservationIdMatches) seeded.currentReservationId else CustodyReservationId("res-wrong-mismatch")
    val reason = if (w.reasonPresent) "dest-lease-expired-in-transit" else "   "
    val outcome = executeAndClassify(
      testKit,
      seeded,
      r => RecordReservationLostInTransitCommand(reqId, reqResId, reason, r),
      Outcome.Rejected.apply,
      Outcome.Emitted.apply,
      Outcome.SucceededEmpty
    )
    val after = snap(queryView(testKit, seeded.ref))
    testKit.stop(seeded.ref)
    ExecutionResult(before, outcome, after)
  }
}

final class DeliveryTransferBindDivertedReservationContractDriverSpec
    extends DeliveryTransferBindDivertedReservationEarsContractSpec
    with BeforeAndAfterAll {
  import DeliveryTransferBindDivertedReservationEarsContract._
  private val testKit = newTestKit("DtDivertTck")
  override protected def afterAll(): Unit = { testKit.shutdownTestKit(); super.afterAll() }

  private def snap(v: DeliveryTransferView): StateSnapshot =
    StateSnapshot(
      v.amountMinor,
      v.attemptEpoch,
      v.custodyStage,
      v.destBinding,
      v.divertCount,
      v.driverHookActive,
      v.hasConveyanceUnit,
      canonicalItemCount(v),
      v.verificationStatus
    )

  override protected def driveBindDivertedReservation(w: Witness): ExecutionResult = {
    val s = w.state
    val budgetCap = if (w.divertBudgetAvailable) s.divertCount + 1L else s.divertCount
    val seeded = seedTransfer(
      testKit,
      TransferSeed(
        s.custodyStage,
        s.destBinding,
        s.verificationStatus,
        s.driverHookActive,
        s.itemCount,
        s.amountMinor,
        s.attemptEpoch,
        s.divertCount,
        s.hasConveyanceUnit,
        maxDivertsOverride = Some(budgetCap)
      )
    )
    val before = snap(queryView(testKit, seeded.ref))
    val reqId = if (w.transferIdMatches) seeded.transferId else TransferId("xfer-mismatch")
    val newLoc = CustodyLocationRef("loc-dst-diverted-99")
    val newResOpt =
      if (w.newReservationValid)
        Some(
          DestinationReservationProof(CustodyReservationId("res-diverted-99"), seeded.clockMs.get() + DefaultLeaseTtlMs)
        )
      else None
    val outcome = executeAndClassify(
      testKit,
      seeded,
      r => BindDivertedReservationCommand(reqId, newLoc, newResOpt, r),
      Outcome.Rejected.apply,
      Outcome.Emitted.apply,
      Outcome.SucceededEmpty
    )
    val after = snap(queryView(testKit, seeded.ref))
    testKit.stop(seeded.ref)
    ExecutionResult(before, outcome, after)
  }
}

final class DeliveryTransferBeginDepositContractDriverSpec
    extends DeliveryTransferBeginDepositEarsContractSpec
    with BeforeAndAfterAll {
  import DeliveryTransferBeginDepositEarsContract._
  private val testKit = newTestKit("DtBeginDepTck")
  override protected def afterAll(): Unit = { testKit.shutdownTestKit(); super.afterAll() }

  private def snap(v: DeliveryTransferView): StateSnapshot =
    StateSnapshot(
      v.amountMinor,
      v.attemptEpoch,
      v.custodyStage,
      v.destBinding,
      v.divertCount,
      v.driverHookActive,
      v.hasConveyanceUnit,
      canonicalItemCount(v),
      v.verificationStatus
    )

  override protected def driveBeginDeposit(w: Witness): ExecutionResult = {
    val s = w.state
    val seeded = seedTransfer(
      testKit,
      TransferSeed(
        s.custodyStage,
        s.destBinding,
        s.verificationStatus,
        s.driverHookActive,
        s.itemCount,
        s.amountMinor,
        s.attemptEpoch,
        s.divertCount,
        s.hasConveyanceUnit
      )
    )
    val before = snap(queryView(testKit, seeded.ref))
    if (!w.destReservationFresh) seeded.clockMs.addAndGet(DefaultLeaseTtlMs * 2L)
    val reqId = if (w.transferIdMatches) seeded.transferId else TransferId("xfer-mismatch")
    val key = if (w.custodyKeyPresent) CustodyKey("ckey-deposit-01") else CustodyKey("   ")
    val outcome = executeAndClassify(
      testKit,
      seeded,
      r => BeginDepositCommand(reqId, key, r),
      Outcome.Rejected.apply,
      Outcome.Emitted.apply,
      Outcome.SucceededEmpty
    )
    val after = snap(queryView(testKit, seeded.ref))
    testKit.stop(seeded.ref)
    ExecutionResult(before, outcome, after)
  }
}

final class DeliveryTransferRecordDepositConfirmedContractDriverSpec
    extends DeliveryTransferRecordDepositConfirmedEarsContractSpec
    with BeforeAndAfterAll {
  import DeliveryTransferRecordDepositConfirmedEarsContract._
  private val testKit = newTestKit("DtDepConfTck")
  override protected def afterAll(): Unit = { testKit.shutdownTestKit(); super.afterAll() }

  private def snap(v: DeliveryTransferView): StateSnapshot =
    StateSnapshot(
      v.amountMinor,
      v.attemptEpoch,
      v.custodyStage,
      v.destBinding,
      v.divertCount,
      v.driverHookActive,
      v.hasConveyanceUnit,
      canonicalItemCount(v),
      v.verificationStatus
    )

  override protected def driveRecordDepositConfirmed(w: Witness): ExecutionResult = {
    val s = w.state
    val seeded = seedTransfer(
      testKit,
      TransferSeed(
        s.custodyStage,
        s.destBinding,
        s.verificationStatus,
        s.driverHookActive,
        s.itemCount,
        s.amountMinor,
        s.attemptEpoch,
        s.divertCount,
        s.hasConveyanceUnit
      )
    )
    val before = snap(queryView(testKit, seeded.ref))
    val reqId = if (w.transferIdMatches) seeded.transferId else TransferId("xfer-mismatch")
    val receipt = if (w.depositReceiptValid) "rcpt-confirmed-01" else "   "
    val outcome = executeAndClassify(
      testKit,
      seeded,
      r => RecordDepositConfirmedCommand(reqId, w.evEpoch, receipt, r),
      Outcome.Rejected.apply,
      Outcome.Emitted.apply,
      Outcome.SucceededEmpty
    )
    val after = snap(queryView(testKit, seeded.ref))
    testKit.stop(seeded.ref)
    ExecutionResult(before, outcome, after)
  }
}

final class DeliveryTransferRecordDepositFaultContractDriverSpec
    extends DeliveryTransferRecordDepositFaultEarsContractSpec
    with BeforeAndAfterAll {
  import DeliveryTransferRecordDepositFaultEarsContract._
  private val testKit = newTestKit("DtDepFaultTck")
  override protected def afterAll(): Unit = { testKit.shutdownTestKit(); super.afterAll() }

  private def snap(v: DeliveryTransferView): StateSnapshot =
    StateSnapshot(
      v.amountMinor,
      v.attemptEpoch,
      v.custodyStage,
      v.destBinding,
      v.divertCount,
      v.driverHookActive,
      v.hasConveyanceUnit,
      canonicalItemCount(v),
      v.verificationStatus
    )

  override protected def driveRecordDepositFault(w: Witness): ExecutionResult = {
    val s = w.state
    val seeded = seedTransfer(
      testKit,
      TransferSeed(
        s.custodyStage,
        s.destBinding,
        s.verificationStatus,
        s.driverHookActive,
        s.itemCount,
        s.amountMinor,
        s.attemptEpoch,
        s.divertCount,
        s.hasConveyanceUnit
      )
    )
    val before = snap(queryView(testKit, seeded.ref))
    val reqId = if (w.transferIdMatches) seeded.transferId else TransferId("xfer-mismatch")
    val reason = if (w.reasonPresent) "deposit-boundary-timeout" else "   "
    val outcome = executeAndClassify(
      testKit,
      seeded,
      r => RecordDepositFaultCommand(reqId, w.evEpoch, reason, r),
      Outcome.Rejected.apply,
      Outcome.Emitted.apply,
      Outcome.SucceededEmpty
    )
    val after = snap(queryView(testKit, seeded.ref))
    testKit.stop(seeded.ref)
    ExecutionResult(before, outcome, after)
  }
}

final class DeliveryTransferResolveTransferVerificationContractDriverSpec
    extends DeliveryTransferResolveTransferVerificationEarsContractSpec
    with BeforeAndAfterAll {
  import DeliveryTransferResolveTransferVerificationEarsContract._
  private val testKit = newTestKit("DtResolveTck")
  override protected def afterAll(): Unit = { testKit.shutdownTestKit(); super.afterAll() }

  private def snap(v: DeliveryTransferView): StateSnapshot =
    StateSnapshot(
      v.amountMinor,
      v.attemptEpoch,
      v.custodyStage,
      v.destBinding,
      v.divertCount,
      v.driverHookActive,
      v.hasConveyanceUnit,
      canonicalItemCount(v),
      v.verificationStatus
    )

  override protected def driveResolveTransferVerification(w: Witness): ExecutionResult = {
    val s = w.state
    val seeded = seedTransfer(
      testKit,
      TransferSeed(
        s.custodyStage,
        s.destBinding,
        s.verificationStatus,
        s.driverHookActive,
        s.itemCount,
        s.amountMinor,
        s.attemptEpoch,
        s.divertCount,
        s.hasConveyanceUnit
      )
    )
    val before = snap(queryView(testKit, seeded.ref))
    val reqId = if (w.transferIdMatches) seeded.transferId else TransferId("xfer-mismatch")
    val actor = actorFor(w.operatorAuthorized, w.operatorPresent, w.reasonPresent)
    val res = TransferVerificationResolution
      .fromName(w.resolution)
      .getOrElse(throw new IllegalArgumentException(s"Unknown TCK resolution: ${w.resolution}"))
    val outcome = executeAndClassify(
      testKit,
      seeded,
      r => ResolveTransferVerificationCommand(reqId, actor, res, r),
      Outcome.Rejected.apply,
      Outcome.Emitted.apply,
      Outcome.SucceededEmpty
    )
    val after = snap(queryView(testKit, seeded.ref))
    testKit.stop(seeded.ref)
    ExecutionResult(before, outcome, after)
  }
}

final class DeliveryTransferOnRecoveryCompletedContractDriverSpec
    extends DeliveryTransferOnRecoveryCompletedEarsContractSpec
    with BeforeAndAfterAll {
  import DeliveryTransferOnRecoveryCompletedEarsContract._
  private val testKit = newTestKit("DtRecoveryTck")
  override protected def afterAll(): Unit = { testKit.shutdownTestKit(); super.afterAll() }

  private def snap(v: DeliveryTransferView): StateSnapshot =
    StateSnapshot(
      v.amountMinor,
      v.attemptEpoch,
      v.custodyStage,
      v.destBinding,
      v.divertCount,
      v.driverHookActive,
      v.hasConveyanceUnit,
      canonicalItemCount(v),
      v.verificationStatus
    )

  override protected def driveOnRecoveryCompleted(w: Witness): ExecutionResult = {
    val s = w.state
    val seeded = seedTransfer(
      testKit,
      TransferSeed(
        s.custodyStage,
        s.destBinding,
        s.verificationStatus,
        s.driverHookActive,
        s.itemCount,
        s.amountMinor,
        s.attemptEpoch,
        s.divertCount,
        s.hasConveyanceUnit
      )
    )
    val before = snap(queryView(testKit, seeded.ref))
    val beforeCnt = persistedCount(testKit, seeded.transferId)
    val probe = testKit.createTestProbe[DeliveryTransferView]()
    seeded.ref ! ReconcileRecoveryCommand(probe.ref)
    val afterView = probe.receiveMessage()
    val delta = persistedDeltaNames(testKit, seeded.transferId, beforeCnt)
    assert(delta.isEmpty, s"OnRecoveryCompleted persisted unexpected journal events: $delta")
    val after = snap(afterView)
    val outcome: Outcome =
      if (!before.driverHookActive && after.driverHookActive)
        Outcome.Transitioned("driverHookActive", "true")
      else
        Outcome.SucceededEmpty
    testKit.stop(seeded.ref)
    ExecutionResult(before, outcome, after)
  }
}

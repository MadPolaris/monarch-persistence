package net.imadz.monarch.persistence.custody

import net.imadz.monarch.domain._
import net.imadz.monarch.persistence.custody.CustodyReBatchCommand._
import net.imadz.monarch.persistence.custody.CustodyReBatchTckHarness._
import org.scalatest.BeforeAndAfterAll

/** Concrete Driver subclasses wiring ALL 9 locked `CustodyReBatch*EarsContractSpec` TCKs to the live `CustodyReBatch`
  * EventSourcedBehavior (`verify-slice-traceability.mjs` enforces 0 `UNWIRED_CONTRACT_TCK`).
  */
final class CustodyReBatchInitiateReBatchContractDriverSpec
    extends CustodyReBatchInitiateReBatchEarsContractSpec
    with BeforeAndAfterAll {
  import CustodyReBatchInitiateReBatchEarsContract._
  private val testKit = newTestKit("RbInitTck")
  override protected def afterAll(): Unit = { testKit.shutdownTestKit(); super.afterAll() }

  private def snap(v: CustodyReBatchView): StateSnapshot =
    StateSnapshot(
      driverHookActive = v.driverHookActive,
      reBatchPhase = v.reBatchPhase,
      sourceAmountMinorTotal = v.sourceAmountMinorTotal,
      sourceItemsTotal = v.sourceItemsTotal,
      targetAmountMinorTotal = v.targetAmountMinorTotal,
      targetItemsTotal = v.targetItemsTotal,
      verificationStatus = v.verificationStatus
    )

  override protected def driveInitiateReBatch(w: Witness): ExecutionResult = {
    val s = w.state
    val seeded = seedReBatch(
      testKit,
      ReBatchSeed(
        s.reBatchPhase,
        s.verificationStatus,
        s.driverHookActive,
        s.sourceItemsTotal,
        s.sourceAmountMinorTotal,
        s.targetItemsTotal,
        s.targetAmountMinorTotal
      )
    )
    val before = snap(queryView(testKit, seeded.ref))
    val reqId = if (w.reBatchIdValid) seeded.reBatchId else ReBatchId("   ")
    val tgtWo = if (w.sameWorkOrder) seeded.workOrderId else WorkOrderId("wo-cross-tck")
    val tgtLot = if (w.lotIdPreserved) seeded.lotId else LotId("lot-mutated-tck")
    val sources =
      if (w.sourcesNonEmpty)
        Vector(
          buildSourceSpec(
            101L,
            seeded.workOrderId,
            seeded.lotId,
            w.plannedSourceItems,
            w.plannedSourceAmountMinor
          )
        )
      else Vector.empty
    val targets =
      if (w.targetsNonEmpty)
        Vector(
          buildTargetSpec(
            201L,
            tgtWo,
            tgtLot,
            w.plannedTargetItems,
            w.plannedTargetAmountMinor
          )
        )
      else Vector.empty
    val outcome = executeAndClassify(
      testKit,
      seeded,
      r => InitiateReBatchCommand(reqId, seeded.workOrderId, seeded.lotId, sources, targets, r),
      Outcome.Rejected.apply,
      Outcome.Emitted.apply,
      Outcome.SucceededEmpty
    )
    val after = snap(queryView(testKit, seeded.ref))
    testKit.stop(seeded.ref)
    ExecutionResult(before, outcome, after)
  }
}

final class CustodyReBatchRecordSourcesLockedContractDriverSpec
    extends CustodyReBatchRecordSourcesLockedEarsContractSpec
    with BeforeAndAfterAll {
  import CustodyReBatchRecordSourcesLockedEarsContract._
  private val testKit = newTestKit("RbSrcLockedTck")
  override protected def afterAll(): Unit = { testKit.shutdownTestKit(); super.afterAll() }

  private def snap(v: CustodyReBatchView): StateSnapshot =
    StateSnapshot(
      v.driverHookActive,
      v.reBatchPhase,
      v.sourceAmountMinorTotal,
      v.sourceItemsTotal,
      v.targetAmountMinorTotal,
      v.targetItemsTotal,
      v.verificationStatus
    )

  override protected def driveRecordSourcesLocked(w: Witness): ExecutionResult = {
    val s = w.state
    val seeded = seedReBatch(
      testKit,
      ReBatchSeed(
        s.reBatchPhase,
        s.verificationStatus,
        s.driverHookActive,
        s.sourceItemsTotal,
        s.sourceAmountMinorTotal,
        s.targetItemsTotal,
        s.targetAmountMinorTotal
      )
    )
    val before = snap(queryView(testKit, seeded.ref))
    val reqId = if (w.reBatchIdMatches) seeded.reBatchId else ReBatchId("rb-mismatch-tck")
    val outcome = executeAndClassify(
      testKit,
      seeded,
      r => RecordSourcesLockedCommand(reqId, w.lockedItemsTotal, w.lockedAmountMinorTotal, r),
      Outcome.Rejected.apply,
      Outcome.Emitted.apply,
      Outcome.SucceededEmpty
    )
    val after = snap(queryView(testKit, seeded.ref))
    testKit.stop(seeded.ref)
    ExecutionResult(before, outcome, after)
  }
}

final class CustodyReBatchRecordSourceLockFailedContractDriverSpec
    extends CustodyReBatchRecordSourceLockFailedEarsContractSpec
    with BeforeAndAfterAll {
  import CustodyReBatchRecordSourceLockFailedEarsContract._
  private val testKit = newTestKit("RbSrcLockFailTck")
  override protected def afterAll(): Unit = { testKit.shutdownTestKit(); super.afterAll() }

  private def snap(v: CustodyReBatchView): StateSnapshot =
    StateSnapshot(
      v.driverHookActive,
      v.reBatchPhase,
      v.sourceAmountMinorTotal,
      v.sourceItemsTotal,
      v.targetAmountMinorTotal,
      v.targetItemsTotal,
      v.verificationStatus
    )

  override protected def driveRecordSourceLockFailed(w: Witness): ExecutionResult = {
    val s = w.state
    val seeded = seedReBatch(
      testKit,
      ReBatchSeed(
        s.reBatchPhase,
        s.verificationStatus,
        s.driverHookActive,
        s.sourceItemsTotal,
        s.sourceAmountMinorTotal,
        s.targetItemsTotal,
        s.targetAmountMinorTotal
      )
    )
    val before = snap(queryView(testKit, seeded.ref))
    val reqId = if (w.reBatchIdMatches) seeded.reBatchId else ReBatchId("rb-mismatch-tck")
    val reason = if (w.reasonPresent) "source-lock-conflict-tck" else "   "
    val outcome = executeAndClassify(
      testKit,
      seeded,
      r => RecordSourceLockFailedCommand(reqId, w.hasPartialLocks, reason, r),
      Outcome.Rejected.apply,
      Outcome.Emitted.apply,
      Outcome.SucceededEmpty
    )
    val after = snap(queryView(testKit, seeded.ref))
    testKit.stop(seeded.ref)
    ExecutionResult(before, outcome, after)
  }
}

final class CustodyReBatchRecordLineageCommittedContractDriverSpec
    extends CustodyReBatchRecordLineageCommittedEarsContractSpec
    with BeforeAndAfterAll {
  import CustodyReBatchRecordLineageCommittedEarsContract._
  private val testKit = newTestKit("RbLineageTck")
  override protected def afterAll(): Unit = { testKit.shutdownTestKit(); super.afterAll() }

  private def snap(v: CustodyReBatchView): StateSnapshot =
    StateSnapshot(
      v.driverHookActive,
      v.reBatchPhase,
      v.sourceAmountMinorTotal,
      v.sourceItemsTotal,
      v.targetAmountMinorTotal,
      v.targetItemsTotal,
      v.verificationStatus
    )

  override protected def driveRecordLineageCommitted(w: Witness): ExecutionResult = {
    val s = w.state
    val seeded = seedReBatch(
      testKit,
      ReBatchSeed(
        s.reBatchPhase,
        s.verificationStatus,
        s.driverHookActive,
        s.sourceItemsTotal,
        s.sourceAmountMinorTotal,
        s.targetItemsTotal,
        s.targetAmountMinorTotal
      )
    )
    val before = snap(queryView(testKit, seeded.ref))
    val reqId = if (w.reBatchIdMatches) seeded.reBatchId else ReBatchId("rb-mismatch-tck")
    val receipt = if (w.lineageReceiptValid) "lineage-rcpt-tck-01" else "   "
    val outcome = executeAndClassify(
      testKit,
      seeded,
      r => RecordLineageCommittedCommand(reqId, receipt, r),
      Outcome.Rejected.apply,
      Outcome.Emitted.apply,
      Outcome.SucceededEmpty
    )
    val after = snap(queryView(testKit, seeded.ref))
    testKit.stop(seeded.ref)
    ExecutionResult(before, outcome, after)
  }
}

final class CustodyReBatchRecordTargetsMaterializedContractDriverSpec
    extends CustodyReBatchRecordTargetsMaterializedEarsContractSpec
    with BeforeAndAfterAll {
  import CustodyReBatchRecordTargetsMaterializedEarsContract._
  private val testKit = newTestKit("RbTargetsMatTck")
  override protected def afterAll(): Unit = { testKit.shutdownTestKit(); super.afterAll() }

  private def snap(v: CustodyReBatchView): StateSnapshot =
    StateSnapshot(
      v.driverHookActive,
      v.reBatchPhase,
      v.sourceAmountMinorTotal,
      v.sourceItemsTotal,
      v.targetAmountMinorTotal,
      v.targetItemsTotal,
      v.verificationStatus
    )

  override protected def driveRecordTargetsMaterialized(w: Witness): ExecutionResult = {
    val s = w.state
    val seeded = seedReBatch(
      testKit,
      ReBatchSeed(
        s.reBatchPhase,
        s.verificationStatus,
        s.driverHookActive,
        s.sourceItemsTotal,
        s.sourceAmountMinorTotal,
        s.targetItemsTotal,
        s.targetAmountMinorTotal
      )
    )
    val before = snap(queryView(testKit, seeded.ref))
    val reqId = if (w.reBatchIdMatches) seeded.reBatchId else ReBatchId("rb-mismatch-tck")
    val outcome = executeAndClassify(
      testKit,
      seeded,
      r => RecordTargetsMaterializedCommand(reqId, w.materializedItemsTotal, w.materializedAmountMinorTotal, r),
      Outcome.Rejected.apply,
      Outcome.Emitted.apply,
      Outcome.SucceededEmpty
    )
    val after = snap(queryView(testKit, seeded.ref))
    testKit.stop(seeded.ref)
    ExecutionResult(before, outcome, after)
  }
}

final class CustodyReBatchRecordLocksCompensatedContractDriverSpec
    extends CustodyReBatchRecordLocksCompensatedEarsContractSpec
    with BeforeAndAfterAll {
  import CustodyReBatchRecordLocksCompensatedEarsContract._
  private val testKit = newTestKit("RbLocksCompTck")
  override protected def afterAll(): Unit = { testKit.shutdownTestKit(); super.afterAll() }

  private def snap(v: CustodyReBatchView): StateSnapshot =
    StateSnapshot(
      v.driverHookActive,
      v.reBatchPhase,
      v.sourceAmountMinorTotal,
      v.sourceItemsTotal,
      v.targetAmountMinorTotal,
      v.targetItemsTotal,
      v.verificationStatus
    )

  override protected def driveRecordLocksCompensated(w: Witness): ExecutionResult = {
    val s = w.state
    val seeded = seedReBatch(
      testKit,
      ReBatchSeed(
        s.reBatchPhase,
        s.verificationStatus,
        s.driverHookActive,
        s.sourceItemsTotal,
        s.sourceAmountMinorTotal,
        s.targetItemsTotal,
        s.targetAmountMinorTotal
      )
    )
    val before = snap(queryView(testKit, seeded.ref))
    val reqId = if (w.reBatchIdMatches) seeded.reBatchId else ReBatchId("rb-mismatch-tck")
    val outcome = executeAndClassify(
      testKit,
      seeded,
      r => RecordLocksCompensatedCommand(reqId, w.allLocksReleased, r),
      Outcome.Rejected.apply,
      Outcome.Emitted.apply,
      Outcome.SucceededEmpty
    )
    val after = snap(queryView(testKit, seeded.ref))
    testKit.stop(seeded.ref)
    ExecutionResult(before, outcome, after)
  }
}

final class CustodyReBatchRecordReBatchFaultContractDriverSpec
    extends CustodyReBatchRecordReBatchFaultEarsContractSpec
    with BeforeAndAfterAll {
  import CustodyReBatchRecordReBatchFaultEarsContract._
  private val testKit = newTestKit("RbFaultTck")
  override protected def afterAll(): Unit = { testKit.shutdownTestKit(); super.afterAll() }

  private def snap(v: CustodyReBatchView): StateSnapshot =
    StateSnapshot(
      v.driverHookActive,
      v.reBatchPhase,
      v.sourceAmountMinorTotal,
      v.sourceItemsTotal,
      v.targetAmountMinorTotal,
      v.targetItemsTotal,
      v.verificationStatus
    )

  override protected def driveRecordReBatchFault(w: Witness): ExecutionResult = {
    val s = w.state
    val seeded = seedReBatch(
      testKit,
      ReBatchSeed(
        s.reBatchPhase,
        s.verificationStatus,
        s.driverHookActive,
        s.sourceItemsTotal,
        s.sourceAmountMinorTotal,
        s.targetItemsTotal,
        s.targetAmountMinorTotal
      )
    )
    val before = snap(queryView(testKit, seeded.ref))
    val reqId = if (w.reBatchIdMatches) seeded.reBatchId else ReBatchId("rb-mismatch-tck")
    val reason = if (w.reasonPresent) "ambiguous-rebatch-fault-tck" else "   "
    val outcome = executeAndClassify(
      testKit,
      seeded,
      r => RecordReBatchFaultCommand(reqId, reason, r),
      Outcome.Rejected.apply,
      Outcome.Emitted.apply,
      Outcome.SucceededEmpty
    )
    val after = snap(queryView(testKit, seeded.ref))
    testKit.stop(seeded.ref)
    ExecutionResult(before, outcome, after)
  }
}

final class CustodyReBatchResolveReBatchVerificationContractDriverSpec
    extends CustodyReBatchResolveReBatchVerificationEarsContractSpec
    with BeforeAndAfterAll {
  import CustodyReBatchResolveReBatchVerificationEarsContract._
  private val testKit = newTestKit("RbResolveVerTck")
  override protected def afterAll(): Unit = { testKit.shutdownTestKit(); super.afterAll() }

  private def snap(v: CustodyReBatchView): StateSnapshot =
    StateSnapshot(
      v.driverHookActive,
      v.reBatchPhase,
      v.sourceAmountMinorTotal,
      v.sourceItemsTotal,
      v.targetAmountMinorTotal,
      v.targetItemsTotal,
      v.verificationStatus
    )

  override protected def driveResolveReBatchVerification(w: Witness): ExecutionResult = {
    val s = w.state
    val seeded = seedReBatch(
      testKit,
      ReBatchSeed(
        s.reBatchPhase,
        s.verificationStatus,
        s.driverHookActive,
        s.sourceItemsTotal,
        s.sourceAmountMinorTotal,
        s.targetItemsTotal,
        s.targetAmountMinorTotal
      )
    )
    val before = snap(queryView(testKit, seeded.ref))
    val reqId = if (w.reBatchIdMatches) seeded.reBatchId else ReBatchId("rb-mismatch-tck")
    val actor = actorFor(w.operatorAuthorized, w.operatorPresent, w.reasonPresent)
    val res = ReBatchVerificationResolution
      .fromName(w.resolution)
      .getOrElse(throw new IllegalArgumentException(s"Unknown TCK resolution: ${w.resolution}"))
    val outcome = executeAndClassify(
      testKit,
      seeded,
      r =>
        ResolveReBatchVerificationCommand(
          reqId,
          actor,
          res,
          w.verifiedTargetItemsTotal,
          w.verifiedTargetAmountMinorTotal,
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

final class CustodyReBatchOnRecoveryCompletedContractDriverSpec
    extends CustodyReBatchOnRecoveryCompletedEarsContractSpec
    with BeforeAndAfterAll {
  import CustodyReBatchOnRecoveryCompletedEarsContract._
  private val testKit = newTestKit("RbRecoveryTck")
  override protected def afterAll(): Unit = { testKit.shutdownTestKit(); super.afterAll() }

  private def snap(v: CustodyReBatchView): StateSnapshot =
    StateSnapshot(
      v.driverHookActive,
      v.reBatchPhase,
      v.sourceAmountMinorTotal,
      v.sourceItemsTotal,
      v.targetAmountMinorTotal,
      v.targetItemsTotal,
      v.verificationStatus
    )

  override protected def driveOnRecoveryCompleted(w: Witness): ExecutionResult = {
    val s = w.state
    val seeded = seedReBatch(
      testKit,
      ReBatchSeed(
        s.reBatchPhase,
        s.verificationStatus,
        s.driverHookActive,
        s.sourceItemsTotal,
        s.sourceAmountMinorTotal,
        s.targetItemsTotal,
        s.targetAmountMinorTotal
      )
    )
    val before = snap(queryView(testKit, seeded.ref))
    val beforeCnt = persistedCount(testKit, seeded.reBatchId)
    val probe = testKit.createTestProbe[CustodyReBatchView]()
    seeded.ref ! ReconcileReBatchRecoveryCommand(probe.ref)
    val afterView = probe.receiveMessage()
    val delta = persistedDeltaNames(testKit, seeded.reBatchId, beforeCnt)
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

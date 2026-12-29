package net.imadz.monarch.persistence.custody

import akka.actor.typed.ActorSystem
import akka.actor.typed.scaladsl.Behaviors
import com.typesafe.config.ConfigFactory
import net.imadz.monarch.domain._
import net.imadz.monarch.persistence.custody.CustodyReBatchEvent._
import net.imadz.monarch.persistence.custody.CustodyReBatchState._
import net.imadz.monarch.persistence.custody.proto._
import org.scalatest.funsuite.AnyFunSuite

/** Protobuf round-trip (`R-11` non-zero distinct sentinels + `R-35` valid lower-boundary fixtures) and fail-closed
  * branch-unmasked negative decode probe suite for `CustodyReBatchSerializer` (`77102186`).
  */
final class CustodyReBatchSerializerSpec extends AnyFunSuite {

  private val serializer = new CustodyReBatchSerializer()

  private val rbId = ReBatchId("rb-ser-99")
  private val woId = WorkOrderId("wo-ser-301")
  private val lotId = LotId("lot-ser-401")
  private val poolSrc1 = CustodyPoolId("pool-ser-src-1")
  private val poolSrc2 = CustodyPoolId("pool-ser-src-2")
  private val poolTgt1 = CustodyPoolId("pool-ser-tgt-1")
  private val poolTgt2 = CustodyPoolId("pool-ser-tgt-2")
  private val initAt = 1735200100L
  private val updatedAt = 1735209900L

  private val sources = Vector(
    ReBatchSourceSpec(
      poolSrc1,
      CustodySlotId("slot-s-1"),
      CustodyEntryId("ent-s-1"),
      ProcessBatchId("pb-s-1"),
      woId,
      lotId,
      13L,
      32500L
    ),
    ReBatchSourceSpec(
      poolSrc2,
      CustodySlotId("slot-s-2"),
      CustodyEntryId("ent-s-2"),
      ProcessBatchId("pb-s-2"),
      woId,
      lotId,
      7L,
      17500L
    )
  )
  private val targets = Vector(
    ReBatchTargetSpec(poolTgt1, ProcessBatchId("pb-t-1"), woId, lotId, 11L, 27500L),
    ReBatchTargetSpec(poolTgt2, ProcessBatchId("pb-t-2"), woId, lotId, 9L, 22500L)
  )
  private val planInfo = ReBatchPlanInfo(rbId, woId, lotId, sources, targets, 20L, 50000L, initAt)
  private val faultDetail = ReBatchFaultDetail("rpc-boundary-timeout-71", 1735205500L)

  private def roundTripEvent(ev: CustodyReBatchEvent): CustodyReBatchEvent = {
    val m = serializer.manifest(ev)
    assert(m == CustodyReBatchSerializer.EventManifest)
    val bytes = serializer.toBinary(ev)
    assert(bytes.nonEmpty)
    serializer.fromBinary(bytes, m) match {
      case decoded: CustodyReBatchEvent => decoded
      case other => fail(s"Expected CustodyReBatchEvent, got $other")
    }
  }

  private def roundTripState(st: CustodyReBatchState): CustodyReBatchState = {
    val m = serializer.manifest(st)
    assert(m == CustodyReBatchSerializer.StateManifest)
    val bytes = serializer.toBinary(st)
    assert(bytes.nonEmpty)
    serializer.fromBinary(bytes, m) match {
      case decoded: CustodyReBatchState => decoded
      case other => fail(s"Expected CustodyReBatchState, got $other")
    }
  }

  private def expectIllegalArg(label: String)(fn: => Any): Unit = {
    val ex = intercept[IllegalArgumentException](fn)
    assert(ex.getMessage.trim.nonEmpty, s"Empty IllegalArgumentException message for $label")
  }

  test("serializer exposes frozen identifier 77102186 and Akka bindings pass startup validation") {
    assert(serializer.identifier == 77102186)
    val cfg = ConfigFactory.load("custody-reference.conf")
    val sys = ActorSystem(Behaviors.empty[String], "CustodyReBatchSerBindingOk", cfg)
    try {
      assert(CustodyReBatchSerialization.validate(sys) == Right(()))
    } finally {
      sys.terminate()
    }
  }

  test("CustodyReBatchSerialization.validate fails closed when protobuf bindings are missing or wrong") {
    val unboundCfg = ConfigFactory.parseString("""
        |akka.actor.allow-java-serialization = off
        |akka.actor.serialization-bindings {
        |  "net.imadz.monarch.persistence.custody.CustodyReBatchEvent" = none
        |  "net.imadz.monarch.persistence.custody.CustodyReBatchState" = none
        |}
        |""".stripMargin)
    val sysUnbound = ActorSystem(Behaviors.empty[String], "CustodyReBatchSerBindingMissing", unboundCfg)
    try {
      val expectedCode =
        s"${CustodyReBatchRejectCodes.SerializationBindingMissing}:CustodyReBatchEvent:unbound,CustodyReBatchState:unbound"
      assert(CustodyReBatchSerialization.validate(sysUnbound) == Left(CoreRejectCodes.harmless(expectedCode)))
    } finally {
      sysUnbound.terminate()
    }

    val wrongCfg = ConfigFactory.parseString("""
        |akka.actor.allow-java-serialization = off
        |akka.actor.serialization-bindings {
        |  "net.imadz.monarch.persistence.custody.CustodyReBatchEvent" = monarch-custody-pool-proto
        |  "net.imadz.monarch.persistence.custody.CustodyReBatchState" = monarch-custody-pool-proto
        |}
        |""".stripMargin)
    val sysWrong = ActorSystem(Behaviors.empty[String], "CustodyReBatchSerBindingWrong", wrongCfg)
    try {
      val wrongCls = classOf[CustodyPoolSerializer].getName
      val expectedCode =
        s"${CustodyReBatchRejectCodes.SerializationBindingMissing}:CustodyReBatchEvent:$wrongCls,CustodyReBatchState:$wrongCls"
      assert(CustodyReBatchSerialization.validate(sysWrong) == Left(CoreRejectCodes.harmless(expectedCode)))
    } finally {
      sysWrong.terminate()
    }
  }

  test("all 8 canonical CustodyReBatchEvent variants round-trip with non-zero distinct sentinels (R-11)") {
    val allEvents: Vector[CustodyReBatchEvent] = Vector(
      ReBatchInitiated(rbId, woId, lotId, sources, targets, 20L, 50000L, initAt),
      ReBatchSourcesLocked(rbId, 20L, 50000L, initAt + 10L),
      ReBatchSourceLockFailed(rbId, hasPartialLocks = true, "slot-2-busy", initAt + 20L),
      ReBatchSourceLockFailed(rbId, hasPartialLocks = false, "slot-1-not-found", initAt + 25L),
      ReBatchLineageCommitted(rbId, "lin-rcpt-ser-77", initAt + 30L),
      ReBatchTargetsMaterialized(rbId, 20L, 50000L, initAt + 40L),
      ReBatchLocksCompensated(rbId, initAt + 50L),
      ReBatchFaultRecorded(rbId, "materialize-rpc-timeout", initAt + 60L),
      ReBatchVerificationResolved(
        rbId,
        "ops-ser-1",
        "confirmed-complete-audit",
        ReBatchVerificationResolution.ConfirmedCompleted,
        20L,
        50000L,
        initAt + 70L
      ),
      ReBatchVerificationResolved(
        rbId,
        "ops-ser-2",
        "confirmed-aborted-audit",
        ReBatchVerificationResolution.ConfirmedAborted,
        0L,
        0L,
        initAt + 80L
      )
    )
    allEvents.foreach(ev => assert(roundTripEvent(ev) == ev))
  }

  test("all 7 CustodyReBatchState variants & terminal provenances round-trip with non-zero sentinels (R-11)") {
    val verReq = ReBatchVerificationState.VerificationRequired(faultDetail)
    val allStates: Vector[CustodyReBatchState] = Vector(
      Uninitialized(rbId),
      LockingSources(planInfo, updatedAt),
      CommittingLineage(planInfo, ReBatchVerificationState.Clear, updatedAt + 1L),
      CommittingLineage(planInfo, verReq, updatedAt + 2L),
      MaterializingTargets(planInfo, "lin-rcpt-mat-1", ReBatchVerificationState.Clear, updatedAt + 3L),
      MaterializingTargets(planInfo, "lin-rcpt-mat-2", verReq, updatedAt + 4L),
      CompensatingLocks(planInfo, "partial-lock-err-1", ReBatchVerificationState.Clear, updatedAt + 5L),
      CompensatingLocks(planInfo, "partial-lock-err-2", verReq, updatedAt + 6L),
      Completed(
        planInfo,
        Some("lin-rcpt-done"),
        20L,
        50000L,
        ReBatchTerminalRecord.CompletedByMaterialization(updatedAt + 107L),
        updatedAt + 7L
      ),
      Completed(
        planInfo,
        None,
        20L,
        50000L,
        ReBatchTerminalRecord.ResolvedByVerification(
          "ops-3",
          "verified-complete-from-lineage",
          ReBatchVerificationResolution.ConfirmedCompleted,
          updatedAt + 108L
        ),
        updatedAt + 8L
      ),
      Completed(
        planInfo,
        Some("lin-rcpt-ver-done"),
        20L,
        50000L,
        ReBatchTerminalRecord.ResolvedByVerification(
          "ops-4",
          "verified-complete-from-mat",
          ReBatchVerificationResolution.ConfirmedCompleted,
          updatedAt + 109L
        ),
        updatedAt + 9L
      ),
      Aborted(
        planInfo,
        None,
        None,
        ReBatchTerminalRecord.AbortedOnLockFailure("zero-lock-fail", updatedAt + 110L),
        updatedAt + 10L
      ),
      Aborted(
        planInfo,
        None,
        None,
        ReBatchTerminalRecord.AbortedAfterCompensation("partial-lock-comp", updatedAt + 111L),
        updatedAt + 11L
      ),
      Aborted(
        planInfo,
        None,
        None,
        ReBatchTerminalRecord.ResolvedByVerification(
          "ops-5",
          "aborted-from-lineage",
          ReBatchVerificationResolution.ConfirmedAborted,
          updatedAt + 112L
        ),
        updatedAt + 12L
      ),
      Aborted(
        planInfo,
        Some("lin-rcpt-ab"),
        None,
        ReBatchTerminalRecord.ResolvedByVerification(
          "ops-6",
          "aborted-from-mat",
          ReBatchVerificationResolution.ConfirmedAborted,
          updatedAt + 113L
        ),
        updatedAt + 13L
      ),
      Aborted(
        planInfo,
        None,
        Some("lock-err-ab"),
        ReBatchTerminalRecord.ResolvedByVerification(
          "ops-7",
          "aborted-from-comp",
          ReBatchVerificationResolution.ConfirmedAborted,
          updatedAt + 114L
        ),
        updatedAt + 14L
      )
    )
    allStates.foreach(st => assert(roundTripState(st) == st))
  }

  test("valid lower-boundary round-trips (1L itemCount, 0L amountMinor, 0L timestamps) succeed (R-35)") {
    val lowSrc = Vector(
      ReBatchSourceSpec(
        poolSrc1,
        CustodySlotId("slot-low"),
        CustodyEntryId("ent-low"),
        ProcessBatchId("pb-low-s"),
        woId,
        lotId,
        1L,
        0L
      )
    )
    val lowTgt = Vector(ReBatchTargetSpec(poolTgt1, ProcessBatchId("pb-low-t"), woId, lotId, 1L, 0L))
    val lowPlan = ReBatchPlanInfo(rbId, woId, lotId, lowSrc, lowTgt, 1L, 0L, 0L)

    val lowEvents: Vector[CustodyReBatchEvent] = Vector(
      ReBatchInitiated(rbId, woId, lotId, lowSrc, lowTgt, 1L, 0L, 0L),
      ReBatchSourcesLocked(rbId, 1L, 0L, 0L),
      ReBatchTargetsMaterialized(rbId, 1L, 0L, 0L),
      ReBatchVerificationResolved(
        rbId,
        "ops-low",
        "low-complete",
        ReBatchVerificationResolution.ConfirmedCompleted,
        1L,
        0L,
        0L
      )
    )
    lowEvents.foreach(ev => assert(roundTripEvent(ev) == ev))

    val lowCompleted =
      Completed(lowPlan, Some("rcpt-low"), 1L, 0L, ReBatchTerminalRecord.CompletedByMaterialization(0L), 0L)
    assert(roundTripState(lowCompleted) == lowCompleted)
  }

  test("fail-closed negative probes for serializer dispatch, schema version, and all 8 event decoders (R-34, R-35)") {
    expectIllegalArg("unsupported-manifest-type")(serializer.manifest("bad-object"))
    expectIllegalArg("unsupported-toBinary-type")(serializer.toBinary("bad-object"))
    expectIllegalArg("unknown-manifest")(serializer.fromBinary(Array.emptyByteArray, "rebatch.v1.unknown"))

    val okInitPo =
      CustodyReBatchSerializer.eventToProto(ReBatchInitiated(rbId, woId, lotId, sources, targets, 20L, 50000L, initAt))
    expectIllegalArg("event-schema-0")(CustodyReBatchSerializer.eventFromProto(okInitPo.copy(schemaVersion = 0)))
    expectIllegalArg("event-schema-2")(CustodyReBatchSerializer.eventFromProto(okInitPo.copy(schemaVersion = 2)))
    expectIllegalArg("event-empty-oneof")(
      CustodyReBatchSerializer.eventFromProto(CustodyReBatchEventPO(schemaVersion = 1))
    )

    val initBody = okInitPo.event.rebatchInitiated.getOrElse(fail("missing init body"))
    val badInitBodies: Vector[(String, ReBatchInitiatedPO)] = Vector(
      ("blank-rbId", initBody.copy(rebatchId = " ")),
      ("blank-woId", initBody.copy(workOrderId = " ")),
      ("blank-lotId", initBody.copy(lotId = " ")),
      ("empty-sources", initBody.copy(sources = Seq.empty)),
      ("empty-targets", initBody.copy(targets = Seq.empty)),
      (
        "cross-wo-src",
        initBody.copy(sources = initBody.sources.updated(0, initBody.sources.head.copy(workOrderId = "wo-other")))
      ),
      (
        "cross-wo-tgt",
        initBody.copy(targets = initBody.targets.updated(0, initBody.targets.head.copy(workOrderId = "wo-other")))
      ),
      (
        "mutated-lot-src",
        initBody.copy(sources = initBody.sources.updated(0, initBody.sources.head.copy(lotId = "lot-other")))
      ),
      (
        "mutated-lot-tgt",
        initBody.copy(targets = initBody.targets.updated(0, initBody.targets.head.copy(lotId = "lot-other")))
      ),
      (
        "dup-src-entry",
        initBody.copy(sources =
          initBody.sources.updated(1, initBody.sources(1).copy(entryId = initBody.sources.head.entryId))
        )
      ),
      (
        "overlap-pb",
        initBody.copy(targets =
          initBody.targets
            .updated(0, initBody.targets.head.copy(targetProcessBatchId = initBody.sources.head.processBatchId))
        )
      ),
      (
        "zero-src-items",
        initBody.copy(sources = initBody.sources.updated(0, initBody.sources.head.copy(itemCount = 0L)))
      ),
      (
        "neg-src-amt",
        initBody.copy(sources = initBody.sources.updated(0, initBody.sources.head.copy(amountMinor = -1L)))
      ),
      (
        "zero-tgt-items",
        initBody.copy(targets = initBody.targets.updated(0, initBody.targets.head.copy(itemCount = 0L)))
      ),
      (
        "neg-tgt-amt",
        initBody.copy(targets = initBody.targets.updated(0, initBody.targets.head.copy(amountMinor = -1L)))
      ),
      ("src-items-total-drift", initBody.copy(sourceItemsTotal = 19L)),
      (
        "src-items-unmasked-drift",
        initBody.copy(sources = initBody.sources.updated(0, initBody.sources.head.copy(itemCount = 14L)))
      ),
      (
        "tgt-items-total-drift",
        initBody.copy(targets = initBody.targets.updated(0, initBody.targets.head.copy(itemCount = 12L)))
      ),
      ("src-amt-total-drift", initBody.copy(sourceAmountMinorTotal = 49999L)),
      (
        "src-amt-unmasked-drift",
        initBody.copy(sources = initBody.sources.updated(0, initBody.sources.head.copy(amountMinor = 32501L)))
      ),
      (
        "tgt-amt-total-drift",
        initBody.copy(targets = initBody.targets.updated(0, initBody.targets.head.copy(amountMinor = 27501L)))
      ),
      (
        "blank-src-pool",
        initBody.copy(sources = initBody.sources.updated(0, initBody.sources.head.copy(poolId = " ")))
      ),
      (
        "blank-src-slot",
        initBody.copy(sources = initBody.sources.updated(0, initBody.sources.head.copy(slotId = " ")))
      ),
      (
        "blank-src-entry",
        initBody.copy(sources = initBody.sources.updated(0, initBody.sources.head.copy(entryId = " ")))
      ),
      (
        "blank-src-pb",
        initBody.copy(sources = initBody.sources.updated(0, initBody.sources.head.copy(processBatchId = " ")))
      ),
      (
        "blank-src-wo",
        initBody.copy(sources = initBody.sources.updated(0, initBody.sources.head.copy(workOrderId = " ")))
      ),
      (
        "blank-src-lot",
        initBody.copy(sources = initBody.sources.updated(0, initBody.sources.head.copy(lotId = " ")))
      ),
      (
        "blank-tgt-pool",
        initBody.copy(targets = initBody.targets.updated(0, initBody.targets.head.copy(targetPoolId = " ")))
      ),
      (
        "blank-tgt-pb",
        initBody.copy(targets = initBody.targets.updated(0, initBody.targets.head.copy(targetProcessBatchId = " ")))
      ),
      (
        "blank-tgt-wo",
        initBody.copy(targets = initBody.targets.updated(0, initBody.targets.head.copy(workOrderId = " ")))
      ),
      (
        "blank-tgt-lot",
        initBody.copy(targets = initBody.targets.updated(0, initBody.targets.head.copy(lotId = " ")))
      ),
      (
        "dup-src-slot",
        initBody.copy(sources =
          initBody.sources.updated(
            1,
            initBody.sources(1).copy(poolId = initBody.sources.head.poolId, slotId = initBody.sources.head.slotId)
          )
        )
      ),
      (
        "dup-src-pb",
        initBody.copy(sources =
          initBody.sources.updated(1, initBody.sources(1).copy(processBatchId = initBody.sources.head.processBatchId))
        )
      ),
      (
        "dup-tgt-pb",
        initBody.copy(targets =
          initBody.targets
            .updated(1, initBody.targets(1).copy(targetProcessBatchId = initBody.targets.head.targetProcessBatchId))
        )
      ),
      (
        "src-items-64bit-overflow",
        initBody.copy(
          sources = Vector(
            initBody.sources.head.copy(itemCount = Long.MaxValue - 1L),
            initBody.sources(1).copy(itemCount = 5L)
          )
        )
      ),
      (
        "tgt-items-64bit-overflow",
        initBody.copy(
          sources = Vector(initBody.sources.head.copy(itemCount = Long.MaxValue, amountMinor = 50000L)),
          targets = Vector(
            initBody.targets.head.copy(itemCount = Long.MaxValue - 1L, amountMinor = 27500L),
            initBody.targets(1).copy(itemCount = 5L, amountMinor = 22500L)
          ),
          sourceItemsTotal = Long.MaxValue
        )
      ),
      (
        "src-amount-64bit-overflow",
        initBody.copy(
          sources = Vector(
            initBody.sources.head.copy(amountMinor = Long.MaxValue - 1L),
            initBody.sources(1).copy(amountMinor = 5L)
          )
        )
      ),
      (
        "tgt-amount-64bit-overflow",
        initBody.copy(
          sources = Vector(initBody.sources.head.copy(itemCount = 20L, amountMinor = Long.MaxValue)),
          targets = Vector(
            initBody.targets.head.copy(itemCount = 11L, amountMinor = Long.MaxValue - 1L),
            initBody.targets(1).copy(itemCount = 9L, amountMinor = 5L)
          ),
          sourceItemsTotal = 20L,
          sourceAmountMinorTotal = Long.MaxValue
        )
      )
    )
    badInitBodies.foreach { case (label, p) =>
      expectIllegalArg(s"init-$label")(
        CustodyReBatchSerializer.eventFromProto(
          CustodyReBatchEventPO(1, CustodyReBatchEventPO.Event.RebatchInitiated(p))
        )
      )
    }

    // Other 7 events negative probes
    val badOtherEvents: Vector[(String, CustodyReBatchEventPO.Event)] = Vector(
      (
        "locked-zero-items",
        CustodyReBatchEventPO.Event.RebatchSourcesLocked(ReBatchSourcesLockedPO(rbId.value, 0L, 10L, initAt))
      ),
      (
        "locked-neg-amt",
        CustodyReBatchEventPO.Event.RebatchSourcesLocked(ReBatchSourcesLockedPO(rbId.value, 1L, -1L, initAt))
      ),
      (
        "locked-blank-id",
        CustodyReBatchEventPO.Event.RebatchSourcesLocked(ReBatchSourcesLockedPO(" ", 1L, 0L, initAt))
      ),
      (
        "lockfail-blank-id",
        CustodyReBatchEventPO.Event.RebatchSourceLockFailed(ReBatchSourceLockFailedPO(" ", true, "lock-err", initAt))
      ),
      (
        "lockfail-blank-reason",
        CustodyReBatchEventPO.Event.RebatchSourceLockFailed(ReBatchSourceLockFailedPO(rbId.value, true, " ", initAt))
      ),
      (
        "lineage-blank-id",
        CustodyReBatchEventPO.Event.RebatchLineageCommitted(ReBatchLineageCommittedPO(" ", "rcpt-1", initAt))
      ),
      (
        "lineage-blank-receipt",
        CustodyReBatchEventPO.Event.RebatchLineageCommitted(ReBatchLineageCommittedPO(rbId.value, " ", initAt))
      ),
      (
        "mat-blank-id",
        CustodyReBatchEventPO.Event.RebatchTargetsMaterialized(ReBatchTargetsMaterializedPO(" ", 1L, 0L, initAt))
      ),
      (
        "mat-zero-items",
        CustodyReBatchEventPO.Event.RebatchTargetsMaterialized(
          ReBatchTargetsMaterializedPO(rbId.value, 0L, 10L, initAt)
        )
      ),
      (
        "mat-neg-amt",
        CustodyReBatchEventPO.Event.RebatchTargetsMaterialized(
          ReBatchTargetsMaterializedPO(rbId.value, 1L, -1L, initAt)
        )
      ),
      ("comp-blank-id", CustodyReBatchEventPO.Event.RebatchLocksCompensated(ReBatchLocksCompensatedPO(" ", initAt))),
      (
        "fault-blank-id",
        CustodyReBatchEventPO.Event.RebatchFaultRecorded(ReBatchFaultRecordedPO(" ", "fault-rsn", initAt))
      ),
      (
        "fault-blank-reason",
        CustodyReBatchEventPO.Event.RebatchFaultRecorded(ReBatchFaultRecordedPO(rbId.value, " ", initAt))
      ),
      (
        "ver-blank-id",
        CustodyReBatchEventPO.Event.RebatchVerificationResolved(
          ReBatchVerificationResolvedPO(" ", "op", "rsn", 1, 1L, 0L, initAt)
        )
      ),
      (
        "ver-bad-res",
        CustodyReBatchEventPO.Event.RebatchVerificationResolved(
          ReBatchVerificationResolvedPO(rbId.value, "op", "rsn", 9, 1L, 0L, initAt)
        )
      ),
      (
        "ver-blank-op",
        CustodyReBatchEventPO.Event.RebatchVerificationResolved(
          ReBatchVerificationResolvedPO(rbId.value, " ", "rsn", 1, 1L, 0L, initAt)
        )
      ),
      (
        "ver-blank-rsn",
        CustodyReBatchEventPO.Event.RebatchVerificationResolved(
          ReBatchVerificationResolvedPO(rbId.value, "op", " ", 1, 1L, 0L, initAt)
        )
      ),
      (
        "ver-complete-zero-items",
        CustodyReBatchEventPO.Event.RebatchVerificationResolved(
          ReBatchVerificationResolvedPO(rbId.value, "op", "rsn", 1, 0L, 0L, initAt)
        )
      ),
      (
        "ver-complete-neg-amt",
        CustodyReBatchEventPO.Event.RebatchVerificationResolved(
          ReBatchVerificationResolvedPO(rbId.value, "op", "rsn", 1, 1L, -1L, initAt)
        )
      ),
      (
        "ver-abort-nonzero-items",
        CustodyReBatchEventPO.Event.RebatchVerificationResolved(
          ReBatchVerificationResolvedPO(rbId.value, "op", "rsn", 2, 1L, 0L, initAt)
        )
      ),
      (
        "ver-abort-nonzero-amt",
        CustodyReBatchEventPO.Event.RebatchVerificationResolved(
          ReBatchVerificationResolvedPO(rbId.value, "op", "rsn", 2, 0L, 1L, initAt)
        )
      )
    )
    badOtherEvents.foreach { case (label, arm) =>
      expectIllegalArg(label)(CustodyReBatchSerializer.eventFromProto(CustodyReBatchEventPO(1, arm)))
    }
  }

  test("fail-closed branch-unmasked negative probes for all 7 CustodyReBatchState snapshot decoders (R-34, R-35)") {
    val uninitPo = CustodyReBatchSerializer.stateToProto(Uninitialized(rbId))
    val lockPo = CustodyReBatchSerializer.stateToProto(LockingSources(planInfo, updatedAt))
    val linPo =
      CustodyReBatchSerializer.stateToProto(CommittingLineage(planInfo, ReBatchVerificationState.Clear, updatedAt))
    val matPo = CustodyReBatchSerializer.stateToProto(
      MaterializingTargets(planInfo, "rcpt-1", ReBatchVerificationState.Clear, updatedAt)
    )
    val compPo = CustodyReBatchSerializer.stateToProto(
      CompensatingLocks(planInfo, "lock-err", ReBatchVerificationState.Clear, updatedAt)
    )
    val donePo = CustodyReBatchSerializer.stateToProto(
      Completed(
        planInfo,
        Some("rcpt-done"),
        20L,
        50000L,
        ReBatchTerminalRecord.CompletedByMaterialization(updatedAt),
        updatedAt
      )
    )
    val abPo = CustodyReBatchSerializer.stateToProto(
      Aborted(planInfo, None, None, ReBatchTerminalRecord.AbortedOnLockFailure("no-lock", updatedAt), updatedAt)
    )
    val faultPo = ReBatchFaultDetailPO("fault-x", updatedAt)

    val badStates: Vector[(String, CustodyReBatchStatePO)] = Vector(
      ("schema-0", uninitPo.copy(schemaVersion = 0)),
      ("blank-rbId", uninitPo.copy(rebatchId = " ")),
      ("unknown-phase", uninitPo.copy(rebatchPhase = 99)),
      // Uninitialized dirty fields (each tested unmasked)
      ("uninit-ver-req", uninitPo.copy(verificationStatus = 2)),
      ("uninit-planInfo", uninitPo.copy(planInfo = lockPo.planInfo)),
      ("uninit-receipt", uninitPo.copy(lineageReceiptId = Some("r"))),
      ("uninit-lockReason", uninitPo.copy(lockFailureReason = Some("f"))),
      ("uninit-fault", uninitPo.copy(faultDetail = Some(faultPo))),
      ("uninit-term", uninitPo.copy(terminalRecord = donePo.terminalRecord)),
      ("uninit-tgtItems", uninitPo.copy(targetItemsTotal = 1L)),
      ("uninit-tgtAmt", uninitPo.copy(targetAmountMinorTotal = 1L)),
      ("uninit-updatedAt", uninitPo.copy(updatedAtMillis = 1L)),
      // LockingSources invalid fields
      ("lock-ver-req", lockPo.copy(verificationStatus = 2)),
      ("lock-missing-plan", lockPo.copy(planInfo = None)),
      ("lock-plan-blank-id", lockPo.copy(planInfo = lockPo.planInfo.map(_.copy(rebatchId = " ")))),
      ("lock-plan-id-mismatch", lockPo.copy(planInfo = lockPo.planInfo.map(_.copy(rebatchId = "rb-other")))),
      ("lock-plan-blank-wo", lockPo.copy(planInfo = lockPo.planInfo.map(_.copy(workOrderId = " ")))),
      ("lock-plan-blank-lot", lockPo.copy(planInfo = lockPo.planInfo.map(_.copy(lotId = " ")))),
      ("lock-unexpected-receipt", lockPo.copy(lineageReceiptId = Some("r"))),
      ("lock-unexpected-lockReason", lockPo.copy(lockFailureReason = Some("f"))),
      ("lock-unexpected-fault", lockPo.copy(faultDetail = Some(faultPo))),
      ("lock-unexpected-term", lockPo.copy(terminalRecord = donePo.terminalRecord)),
      ("lock-nonzero-tgtItems", lockPo.copy(targetItemsTotal = 1L)),
      ("lock-nonzero-tgtAmt", lockPo.copy(targetAmountMinorTotal = 1L)),
      // CommittingLineage invalid fields
      ("lin-missing-plan", linPo.copy(planInfo = None)),
      ("lin-unexpected-term", linPo.copy(terminalRecord = donePo.terminalRecord)),
      ("lin-nonzero-tgtItems", linPo.copy(targetItemsTotal = 1L)),
      ("lin-nonzero-tgtAmt", linPo.copy(targetAmountMinorTotal = 1L)),
      ("lin-clear-with-fault", linPo.copy(faultDetail = Some(faultPo))),
      ("lin-ver-without-fault", linPo.copy(verificationStatus = 2, faultDetail = None)),
      (
        "lin-ver-blank-fault",
        linPo.copy(verificationStatus = 2, faultDetail = Some(ReBatchFaultDetailPO(" ", updatedAt)))
      ),
      ("lin-bad-ver-code", linPo.copy(verificationStatus = 9)),
      ("lin-unexpected-receipt", linPo.copy(lineageReceiptId = Some("r"))),
      ("lin-unexpected-lockReason", linPo.copy(lockFailureReason = Some("f"))),
      // MaterializingTargets invalid fields
      ("mat-missing-plan", matPo.copy(planInfo = None)),
      ("mat-unexpected-term", matPo.copy(terminalRecord = donePo.terminalRecord)),
      ("mat-nonzero-tgtItems", matPo.copy(targetItemsTotal = 1L)),
      ("mat-nonzero-tgtAmt", matPo.copy(targetAmountMinorTotal = 1L)),
      ("mat-clear-with-fault", matPo.copy(faultDetail = Some(faultPo))),
      ("mat-ver-without-fault", matPo.copy(verificationStatus = 2, faultDetail = None)),
      (
        "mat-ver-blank-fault",
        matPo.copy(verificationStatus = 2, faultDetail = Some(ReBatchFaultDetailPO(" ", updatedAt)))
      ),
      ("mat-missing-receipt", matPo.copy(lineageReceiptId = None)),
      ("mat-blank-receipt", matPo.copy(lineageReceiptId = Some(" "))),
      ("mat-unexpected-lockReason", matPo.copy(lockFailureReason = Some("f"))),
      // CompensatingLocks invalid fields
      ("comp-missing-plan", compPo.copy(planInfo = None)),
      ("comp-unexpected-term", compPo.copy(terminalRecord = donePo.terminalRecord)),
      ("comp-nonzero-tgtItems", compPo.copy(targetItemsTotal = 1L)),
      ("comp-nonzero-tgtAmt", compPo.copy(targetAmountMinorTotal = 1L)),
      ("comp-clear-with-fault", compPo.copy(faultDetail = Some(faultPo))),
      ("comp-ver-without-fault", compPo.copy(verificationStatus = 2, faultDetail = None)),
      (
        "comp-ver-blank-fault",
        compPo.copy(verificationStatus = 2, faultDetail = Some(ReBatchFaultDetailPO(" ", updatedAt)))
      ),
      ("comp-missing-lockReason", compPo.copy(lockFailureReason = None)),
      ("comp-blank-lockReason", compPo.copy(lockFailureReason = Some(" "))),
      ("comp-unexpected-receipt", compPo.copy(lineageReceiptId = Some("r"))),
      // Completed invalid fields
      ("done-ver-req", donePo.copy(verificationStatus = 2)),
      ("done-unexpected-lockReason", donePo.copy(lockFailureReason = Some("lock-err"))),
      ("done-unexpected-fault", donePo.copy(faultDetail = Some(faultPo))),
      ("done-missing-plan", donePo.copy(planInfo = None)),
      ("done-items-mismatch", donePo.copy(targetItemsTotal = 19L)),
      ("done-amt-mismatch", donePo.copy(targetAmountMinorTotal = 49999L)),
      ("done-blank-receipt", donePo.copy(lineageReceiptId = Some(" "))),
      ("done-missing-term", donePo.copy(terminalRecord = None)),
      ("done-mat-missing-receipt", donePo.copy(lineageReceiptId = None)),
      (
        "done-mat-reason-nonempty",
        donePo.copy(terminalRecord = Some(ReBatchTerminalRecordPO(1, "extra", None, None, updatedAt)))
      ),
      (
        "done-mat-whitespace-reason",
        donePo.copy(terminalRecord = Some(ReBatchTerminalRecordPO(1, "   ", None, None, updatedAt)))
      ),
      (
        "done-mat-operator",
        donePo.copy(terminalRecord = Some(ReBatchTerminalRecordPO(1, "", Some("op"), None, updatedAt)))
      ),
      ("done-mat-res", donePo.copy(terminalRecord = Some(ReBatchTerminalRecordPO(1, "", None, Some(1), updatedAt)))),
      (
        "done-resolved-aborted",
        donePo.copy(terminalRecord = Some(ReBatchTerminalRecordPO(4, "rsn", Some("op"), Some(2), updatedAt)))
      ),
      (
        "done-resolved-missing-op",
        donePo.copy(terminalRecord = Some(ReBatchTerminalRecordPO(4, "rsn", None, Some(1), updatedAt)))
      ),
      (
        "done-resolved-blank-op",
        donePo.copy(terminalRecord = Some(ReBatchTerminalRecordPO(4, "rsn", Some(" "), Some(1), updatedAt)))
      ),
      (
        "done-resolved-blank-reason",
        donePo.copy(terminalRecord = Some(ReBatchTerminalRecordPO(4, " ", Some("op"), Some(1), updatedAt)))
      ),
      (
        "done-resolved-missing-res",
        donePo.copy(terminalRecord = Some(ReBatchTerminalRecordPO(4, "rsn", Some("op"), None, updatedAt)))
      ),
      (
        "done-resolved-bad-res",
        donePo.copy(terminalRecord = Some(ReBatchTerminalRecordPO(4, "rsn", Some("op"), Some(9), updatedAt)))
      ),
      (
        "done-aborted-lockfail-rec",
        donePo.copy(terminalRecord = Some(ReBatchTerminalRecordPO(2, "rsn", None, None, updatedAt)))
      ),
      (
        "done-aborted-comp-rec",
        donePo.copy(terminalRecord = Some(ReBatchTerminalRecordPO(3, "rsn", None, None, updatedAt)))
      ),
      (
        "done-unknown-term-kind",
        donePo.copy(terminalRecord = Some(ReBatchTerminalRecordPO(99, "rsn", None, None, updatedAt)))
      ),
      // Aborted invalid fields
      ("ab-ver-req", abPo.copy(verificationStatus = 2)),
      ("ab-unexpected-fault", abPo.copy(faultDetail = Some(faultPo))),
      ("ab-missing-plan", abPo.copy(planInfo = None)),
      ("ab-nonzero-tgtItems", abPo.copy(targetItemsTotal = 1L)),
      ("ab-nonzero-tgtAmt", abPo.copy(targetAmountMinorTotal = 1L)),
      ("ab-missing-term", abPo.copy(terminalRecord = None)),
      (
        "ab-blank-receipt",
        abPo.copy(
          lineageReceiptId = Some(" "),
          terminalRecord = Some(ReBatchTerminalRecordPO(4, "rsn", Some("op"), Some(2), updatedAt))
        )
      ),
      (
        "ab-blank-lockReason",
        abPo.copy(
          lockFailureReason = Some(" "),
          terminalRecord = Some(ReBatchTerminalRecordPO(4, "rsn", Some("op"), Some(2), updatedAt))
        )
      ),
      ("ab-lockfail-with-receipt", abPo.copy(lineageReceiptId = Some("r"))),
      ("ab-lockfail-with-lockReason", abPo.copy(lockFailureReason = Some("f"))),
      (
        "ab-lockfail-blank-reason",
        abPo.copy(terminalRecord = Some(ReBatchTerminalRecordPO(2, " ", None, None, updatedAt)))
      ),
      (
        "ab-lockfail-with-operator",
        abPo.copy(terminalRecord = Some(ReBatchTerminalRecordPO(2, "rsn", Some("op"), None, updatedAt)))
      ),
      (
        "ab-lockfail-with-res",
        abPo.copy(terminalRecord = Some(ReBatchTerminalRecordPO(2, "rsn", None, Some(2), updatedAt)))
      ),
      (
        "ab-comp-blank-reason",
        abPo.copy(terminalRecord = Some(ReBatchTerminalRecordPO(3, " ", None, None, updatedAt)))
      ),
      (
        "ab-comp-with-operator",
        abPo.copy(terminalRecord = Some(ReBatchTerminalRecordPO(3, "rsn", Some("op"), None, updatedAt)))
      ),
      (
        "ab-comp-with-res",
        abPo.copy(terminalRecord = Some(ReBatchTerminalRecordPO(3, "rsn", None, Some(2), updatedAt)))
      ),
      (
        "ab-comp-with-receipt",
        abPo.copy(
          lineageReceiptId = Some("r"),
          terminalRecord = Some(ReBatchTerminalRecordPO(3, "rsn", None, None, updatedAt))
        )
      ),
      (
        "ab-comp-with-lockReason",
        abPo.copy(
          lockFailureReason = Some("f"),
          terminalRecord = Some(ReBatchTerminalRecordPO(3, "rsn", None, None, updatedAt))
        )
      ),
      ("ab-completed-rec", abPo.copy(terminalRecord = Some(ReBatchTerminalRecordPO(1, "", None, None, updatedAt)))),
      (
        "ab-resolved-completed",
        abPo.copy(terminalRecord = Some(ReBatchTerminalRecordPO(4, "rsn", Some("op"), Some(1), updatedAt)))
      ),
      (
        "ab-resolved-missing-op",
        abPo.copy(terminalRecord = Some(ReBatchTerminalRecordPO(4, "rsn", None, Some(2), updatedAt)))
      ),
      (
        "ab-resolved-blank-op",
        abPo.copy(terminalRecord = Some(ReBatchTerminalRecordPO(4, "rsn", Some(" "), Some(2), updatedAt)))
      ),
      (
        "ab-resolved-blank-reason",
        abPo.copy(terminalRecord = Some(ReBatchTerminalRecordPO(4, " ", Some("op"), Some(2), updatedAt)))
      ),
      (
        "ab-resolved-missing-res",
        abPo.copy(terminalRecord = Some(ReBatchTerminalRecordPO(4, "rsn", Some("op"), None, updatedAt)))
      ),
      (
        "ab-resolved-bad-res",
        abPo.copy(terminalRecord = Some(ReBatchTerminalRecordPO(4, "rsn", Some("op"), Some(9), updatedAt)))
      ),
      (
        "ab-resolved-both-receipt-and-lockReason",
        abPo.copy(
          lineageReceiptId = Some("r"),
          lockFailureReason = Some("f"),
          terminalRecord = Some(ReBatchTerminalRecordPO(4, "rsn", Some("op"), Some(2), updatedAt))
        )
      )
    )

    badStates.foreach { case (label, po) =>
      expectIllegalArg(label)(CustodyReBatchSerializer.stateFromProto(po))
    }
  }
}

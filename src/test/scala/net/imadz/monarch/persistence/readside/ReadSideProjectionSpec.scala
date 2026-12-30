package net.imadz.monarch.persistence.readside

import net.imadz.monarch.domain._
import net.imadz.monarch.persistence.controlplane.{BreakpointWaitEscalationLevel, ControlPlaneEvent, TokenAuditRecord}
import net.imadz.monarch.persistence.equipment.{
  EquipmentHostEvent,
  EquipmentManagerEvent,
  HostCompletionKind,
  HostFeedbackEnvelope,
  ManagerQueuedEntry,
  VerificationResolution
}
import net.imadz.monarch.persistence.lot.{LotEvent, LotHoldEntry, LotPendingDispatch}
import net.imadz.monarch.persistence.workorder.{FeederBlockedBy, WorkOrderEvent}
import org.scalatest.funsuite.AnyFunSuite

import java.nio.file.{Files, Path}
import java.time.Instant
import scala.concurrent.duration._

final class ReadSideProjectionSpec extends AnyFunSuite {

  private val BaseTs = 1700000000000L
  private val WoId = WorkOrderId("wo-proj-101")
  private val OrigLotId = OriginalLotId("lot-orig-201")
  private val LotIdVal = LotId("lot-201")
  private val AreaIdVal = AreaId("area-301")
  private val EqId = EquipmentId("eq-401")
  private val EabId = EquipmentAreaBatchId("eab-501")
  private val PbId = ProcessBatchId("pb-601")
  private val PbId2 = ProcessBatchId("pb-602")
  private val NodeA = NodeId("node-a")
  private val NodeB = NodeId("node-b")
  private val ExecTok = ExecutionTokenId("et-701")
  private val CpId = ReadSideConstants.ControlPlaneSingletonId

  private def openH2Store(dir: Path, settings: ReadSideProjectionSettings): JdbcReadSideStore = {
    val url =
      s"jdbc:h2:file:${dir.resolve("monarch_test").toAbsolutePath.toString};MODE=PostgreSQL;DATABASE_TO_LOWER=TRUE;DEFAULT_NULL_ORDERING=HIGH"
    val h2Settings = ReadSideProjectionSettings
      .create(
        timelineRetentionDays = settings.timelineRetentionDays,
        batchCommitSize = settings.batchCommitSize,
        jdbcConnectionTimeoutMillis = settings.jdbcConnectionTimeoutMillis,
        maxTokenAuditRetained = settings.maxTokenAuditRetained,
        jdbcPoolMaxSize = settings.jdbcPoolMaxSize,
        jdbcDialect = JdbcSqlDialect.H2
      )
      .fold(e => fail(s"$e"), identity)
    JdbcReadSideStore.openJdbc(url, "sa", "", h2Settings, autoCreateTables = true).fold(e => fail(s"$e"), identity)
  }

  private val SampleProof: IssuerProof =
    IssuerProof("issuer-cp", "kid-v1", "Ed25519", "c2lnbmF0dXJlLXRlc3Q=")

  private val SampleToken: FencingToken = FencingToken(
    scope = LotTokenScope(WoId, LotIdVal, Some(AreaIdVal)),
    generations = TokenGenerations(1L, 1L, 1L, 1L),
    expiresAt = Instant.ofEpochMilli(BaseTs + 60000L),
    proof = SampleProof
  )

  private val SamplePayload: EncodedPayload =
    EncodedPayload.fromBytes("test.codec", 1, Array[Byte](9, 8, 7))

  private val SampleAttribution: JudgeAttribution =
    JudgeAttribution(JudgeId("judge-1"), RuleVersion("rv-1"), ReasonCode("RISK_HOLD"))

  private val SampleBpAttribution: JudgeAttribution =
    JudgeAttribution(JudgeId("judge-bp"), RuleVersion("rv-bp"), ReasonCode.Breakpoint)

  private def feedbackEnvelope(id: String, kind: HostCompletionKind, ts: Long): HostFeedbackEnvelope =
    HostFeedbackEnvelope(
      feedbackId = FeedbackId(id),
      equipmentId = EqId,
      areaId = AreaIdVal,
      equipmentAreaBatchId = EabId,
      processBatchId = PbId,
      workOrderId = WoId,
      lotId = LotIdVal,
      nodeId = NodeA,
      taskRunEpoch = 1L,
      completionKind = kind,
      rawFeedback = Some(SamplePayload),
      uncertainReason = Some("check-required"),
      completedAtMillis = ts
    )

  private def foldMustSucceed(
      state: ReadSideProjectionState,
      env: ProjectionEnvelope,
      ctx: IngestEnvelopeContext = IngestEnvelopeContext()
  ): ReadSideProjectionState =
    ReadSideFold.ingestEnvelope(state, env, ctx) match {
      case ProjectionOutcome.SucceededEmpty(next) => next
      case ProjectionOutcome.Transitioned(_, _, next) => next
      case ProjectionOutcome.Rejected(code) =>
        fail(s"Expected envelope ${env.eventType} (seq=${env.globalSeq}) to fold cleanly, got Rejected($code)")
    }

  test("P0EventRegistry and ReadSideFold register all 99 versioned events with exact 1:1 parity") {
    assert(P0EventRegistry.AllSpecs.size == 99)
    assert(P0EventRegistry.ByEventType.size == 99)
    assert(ReadSideFold.RegisteredFoldEventTypes == P0EventRegistry.ByEventType.keySet)
    assert(P0EventRegistry.isSchemaSupported(1))
    assert(!P0EventRegistry.isSchemaSupported(2))
    assert(P0EventRegistry.isKnown(P0EventRegistry.WoWorkOrderActivated))
    assert(!P0EventRegistry.isKnown("wo.NotRegistered.v1"))
  }

  test(
    "JournalEnvelopeAdapter + ReadSideFold fold all 65 P0 §2 events across 5 aggregates with canonical 3-lane timeline and zero secret leaks"
  ) {
    val conwipLimit = WorkOrderConwipLimit.create(100L, Some(10000L)).fold(e => fail(s"$e"), v => v)
    val areaOpsScope = AreaOpsTokenScope
      .create(AreaIdVal, "maintenance", Set(LifecycleCommandKind.Pause), 30.seconds)
      .fold(e => fail(s"$e"), v => v)
    val bpScope = BreakpointScope.LotNodesScope.create(WoId, Set(LotIdVal), Set(NodeB)).fold(e => fail(s"$e"), v => v)
    val bpRule = BreakpointRule(BreakpointRuleId("bpr-1"), bpScope, SampleBpAttribution, BaseTs + 79L)
    val pendingDispatch = LotPendingDispatch(
      primaryHoldId = HoldId("hold-bp-1"),
      associatedHoldIds = Set(HoldId("hold-bp-1"), HoldId("hold-bp-2")),
      ruleIds = Vector(BreakpointRuleId("bpr-1")),
      sourceNode = NodeA,
      targetNode = NodeB,
      executionTokenId = ExecTok,
      itemCount = 5L,
      amountMinor = 500L,
      sourceProcessBatchId = Some(PbId),
      sourceFeedbackId = Some(FeedbackId("fb-1")),
      countsTowardConservation = false,
      parkedAtMillis = BaseTs + 15L,
      isDecisionPoint = false
    )
    val bizHold = LotHoldEntry(HoldId("hold-biz-1"), ReasonCode("RISK_HOLD"), SampleAttribution, BaseTs + 10L)
    val bpHold = LotHoldEntry(HoldId("hold-bp-1"), ReasonCode.Breakpoint, SampleBpAttribution, BaseTs + 11L)
    val genCmd = UpdateAuthoritativeGeneration(
      scope = RotationScope.AreaScope(AreaIdVal),
      newGeneration = 2L,
      proof = SampleProof,
      issuedAt = Instant.ofEpochMilli(BaseTs + 20L),
      proofExpiresAt = Some(Instant.ofEpochMilli(BaseTs + 80000L))
    )
    val auditRec = TokenAuditRecord(
      tokenFingerprintSha256 = "sha256-abcdef0123456789",
      issuerId = "issuer-cp",
      keyId = "kid-v1",
      scope = areaOpsScope,
      generations = TokenGenerations(2L, 0L, 0L, 2L),
      expiresAtMillis = BaseTs + 90000L,
      issuedAtMillis = BaseTs + 30L,
      operatorId = "op-cp",
      reason = "ops-maintenance"
    )
    val fenceConfirm = BarrierFenceConfirmation.OldTokensExpired("verified-ttl")

    val woEvents: Vector[WorkOrderEvent] = Vector(
      WorkOrderEvent.WorkOrderActivated(
        ActivationKey("ak-1"),
        WoId,
        "fp-1",
        Some(ActivationKey("ak-0")),
        conwipLimit,
        Some(20L),
        Some(2000L),
        BaseTs + 1L
      ),
      WorkOrderEvent.FeederCursorAdvanced(
        ReadSideConstants.OutcomeDispatched,
        FeederBlockedBy.None,
        FeederCursor("k-1", 1L),
        Some(PbId),
        Some("item-1"),
        10L,
        1000L,
        512L,
        None,
        BaseTs + 2L
      ),
      WorkOrderEvent
        .WorkOrderConwipUpdated(
          -10L,
          0L,
          0L,
          10L,
          0L,
          -1000L,
          0L,
          0L,
          1000L,
          0L,
          -512L,
          FeederBlockedBy.None,
          BaseTs + 3L
        ),
      WorkOrderEvent.WorkOrderPhaseChanged(WorkOrderPhase.Held("audit"), BaseTs + 4L),
      WorkOrderEvent.WorkOrderPhaseChanged(WorkOrderPhase.Terminal("rcpt-1", BaseTs + 5L), BaseTs + 5L),
      WorkOrderEvent.WorkOrderTombstoned(
        ActivationTombstone(ActivationKey("ak-1"), WoId, "fp-1", "rcpt-1", BaseTs + 6L),
        BaseTs + 6L
      )
    )

    val lotEvents: Vector[LotEvent] = Vector(
      LotEvent
        .LotInitialized(OrigLotId, LotIdVal, WoId, 10L, 1000L, NodeA, ExecTok, SampleToken, 65536L, 128, BaseTs + 10L),
      LotEvent.LotSplit(
        BranchId(s"br-${OrigLotId.value}-root"),
        Vector(BranchId("br-c1"), BranchId("br-c2")),
        ForkId("fk-1"),
        10L,
        1000L,
        countsTowardConservation = true,
        1L,
        BaseTs + 11L
      ),
      LotEvent.LotJoinWaitRecorded(ForkId("fk-1"), Vector(BranchId("br-c1")), BaseTs + 12L),
      LotEvent.LotJoined(
        Vector(BranchId("br-c1"), BranchId("br-c2")),
        BranchId("br-joined"),
        10L,
        1000L,
        closesLotTerminal = false,
        BaseTs + 13L
      ),
      LotEvent.ProcessBatchDispatched(
        PbId,
        NodeA,
        ExecTok,
        10L,
        1000L,
        isDecisionPoint = false,
        countsTowardConservation = true,
        BaseTs + 14L
      ),
      LotEvent.FeedbackSettled(
        FeedbackId("fb-1"),
        Some(PbId),
        NodeA,
        SettlementClass.Succeeded,
        10L,
        1000L,
        fromManualDisposition = false,
        clearsDecisionTracking = false,
        closesLotTerminal = false,
        BaseTs + 15L,
        isTerminalSettlement = true
      ),
      LotEvent.LotHeld(bizHold, marksDecisionTimedOut = false, BaseTs + 16L),
      LotEvent.LotHoldReleased(
        bizHold.holdId,
        isBreakpointRelease = false,
        armStepToNextOutcome = false,
        closesLotTerminal = false,
        BaseTs + 17L
      ),
      LotEvent.BreakpointDispatchParked(
        pendingDispatch,
        Vector(bpHold),
        disarmsStepToNextOutcome = false,
        fromUncertainRework = false,
        BaseTs + 18L
      ),
      LotEvent.BreakpointDispositionApplied(
        bpHold.holdId,
        Vector(bpHold.holdId),
        countsTowardConservation = false,
        isTerminalOutcome = false,
        5L,
        500L,
        closesLotTerminal = false,
        SampleBpAttribution,
        BaseTs + 19L,
        Some(NodeB)
      ),
      LotEvent.BreakpointDispatchReleased(Vector(pendingDispatch.primaryHoldId), 0L, 0L, BaseTs + 20L),
      LotEvent.LotTokenAwaitingMarked(BaseTs + 21L),
      LotEvent.LotTokenUpdated(SampleToken, closesLotTerminal = false, BaseTs + 22L),
      LotEvent.LotReworkLooped(NodeB, NodeA, 1, 5L, 500L, BaseTs + 23L)
    )

    val pbId3 = ProcessBatchId("pb-603")
    val areaEvents: Vector[EquipmentManagerEvent] = Vector(
      EquipmentManagerEvent.AreaBatchRegistered(
        ManagerQueuedEntry(pbId3, WoId, LotIdVal, OrigLotId, 2L, 200L, 100L, GroupKey("gk-1"), BaseTs + 30L)
      ),
      EquipmentManagerEvent.AreaBatchUnregistered(pbId3, 2L, 100L, BaseTs + 31L),
      EquipmentManagerEvent.AreaBatchRegistered(
        ManagerQueuedEntry(PbId, WoId, LotIdVal, OrigLotId, 8L, 800L, 400L, GroupKey("gk-1"), BaseTs + 32L)
      ),
      EquipmentManagerEvent.AreaBatchRegistered(
        ManagerQueuedEntry(PbId2, WoId, LotIdVal, OrigLotId, 4L, 400L, 200L, GroupKey("gk-1"), BaseTs + 33L)
      ),
      EquipmentManagerEvent.AreaBatchPulled(EabId, PbId2, WoId, LotIdVal, 4L, 200L, Some(EqId), BaseTs + 34L),
      EquipmentManagerEvent.AreaGroupingLoaded(
        EquipmentAreaBatchId("eab-grp-1"),
        Vector(PbId),
        Vector(WoId),
        Vector(LotIdVal),
        GroupKey("gk-1"),
        8L,
        400L,
        Some(EqId),
        BaseTs + 35L
      ),
      EquipmentManagerEvent.AreaPrepareFailedAccounted(
        EabId,
        CoreRejectCodes.harmless("PREP_FAIL"),
        PrepareFailureAction.RedispatchInArea(1, 2),
        BaseTs + 36L
      ),
      EquipmentManagerEvent.AreaCapacityReleased(EabId, 4L, 200L, reconciledUnstarted = false, BaseTs + 37L),
      EquipmentManagerEvent.AreaGenerationSynced(genCmd, Vector(EqId), BaseTs + 38L),
      EquipmentManagerEvent.AreaMaintenanceDrainStarted("op-maint", "planned-patch", BaseTs + 38L),
      EquipmentManagerEvent.AreaMaintenanceResumed("op-maint", "patch-complete", BaseTs + 39L)
    )

    val hostEvents: Vector[EquipmentHostEvent] = Vector(
      EquipmentHostEvent.HostAuthoritativeGenerationUpdated(RotationScope.SystemScope, 1L, BaseTs + 39L),
      EquipmentHostEvent.HostAuthoritativeGenerationUpdated(RotationScope.WorkOrderScope(WoId), 1L, BaseTs + 39L),
      EquipmentHostEvent.HostAuthoritativeGenerationUpdated(RotationScope.LotScope(WoId, LotIdVal), 1L, BaseTs + 39L),
      EquipmentHostEvent.HostAuthoritativeGenerationUpdated(RotationScope.AreaScope(AreaIdVal), 2L, BaseTs + 40L),
      EquipmentHostEvent.PrepareRequested(
        EqId,
        AreaIdVal,
        EabId,
        WoId,
        LotIdVal,
        PbId,
        NodeA,
        1L,
        1L,
        TokenGenerations(1L, 1L, 1L, 2L),
        SamplePayload,
        BaseTs + 41L
      ),
      EquipmentHostEvent.PrepareSucceeded(EabId, 1L, 1L, BaseTs + 42L),
      EquipmentHostEvent.PrepareRejected(
        EabId,
        1L,
        2L,
        CoreRejectCodes.harmless("PREP_REJ"),
        PrepareFailureDisposition.HoldForVerification,
        BaseTs + 43L
      ),
      EquipmentHostEvent.VerificationResolved(
        EqId,
        AreaIdVal,
        EabId,
        1L,
        3L,
        VerificationResolution.ConfirmedNotStarted,
        "op-h",
        "verified-clean",
        BaseTs + 44L,
        None
      ),
      EquipmentHostEvent.PrepareRequested(
        EqId,
        AreaIdVal,
        EabId,
        WoId,
        LotIdVal,
        PbId,
        NodeA,
        2L,
        4L,
        TokenGenerations(1L, 1L, 1L, 2L),
        SamplePayload,
        BaseTs + 44L
      ),
      EquipmentHostEvent.StartRequested(EabId, 2L, 4L, BaseTs + 45L),
      EquipmentHostEvent.Started(EabId, 2L, 4L, Some(ExternalTicketRef("tkt-1")), BaseTs + 46L),
      EquipmentHostEvent.StartFailed(
        EabId,
        2L,
        5L,
        CoreRejectCodes.dangerousKeepAlive("START_FAIL"),
        feedbackEnvelope("fb-sf", HostCompletionKind.UncertainFault, BaseTs + 47L),
        BaseTs + 47L
      ),
      EquipmentHostEvent.PauseRequested(EabId, 2L, 6L, BaseTs + 48L),
      EquipmentHostEvent.Paused(EabId, 2L, 6L, BaseTs + 49L),
      EquipmentHostEvent
        .PauseFailed(EabId, 2L, 7L, CoreRejectCodes.harmless("PAUSE_FAIL"), enterVerification = true, BaseTs + 50L),
      EquipmentHostEvent.ResumeRequested(EabId, 2L, 8L, BaseTs + 51L),
      EquipmentHostEvent.Resumed(EabId, 2L, 8L, BaseTs + 52L),
      EquipmentHostEvent
        .ResumeFailed(EabId, 2L, 9L, CoreRejectCodes.harmless("RESUME_FAIL"), enterVerification = false, BaseTs + 53L),
      EquipmentHostEvent.GracefulStopRequested(EabId, 2L, 10L, BaseTs + 54L),
      EquipmentHostEvent.GracefulStopFailed(
        EabId,
        2L,
        11L,
        CoreRejectCodes.dangerousKeepAlive("STOP_FAIL"),
        enterVerification = true,
        BaseTs + 55L
      ),
      EquipmentHostEvent.AbortRequested(EabId, 2L, 12L, BaseTs + 56L),
      EquipmentHostEvent.AbortFailed(EabId, 2L, 13L, CoreRejectCodes.dangerousKeepAlive("ABORT_FAIL"), BaseTs + 57L),
      EquipmentHostEvent
        .TransitionTimedOutRecorded(EqId, AreaIdVal, EabId, 2L, 14L, EquipmentState.Aborting, "TIMEOUT", BaseTs + 58L),
      EquipmentHostEvent.HeartbeatLostRecorded(EqId, AreaIdVal, EabId, 2L, "hb-missed", BaseTs + 59L),
      EquipmentHostEvent.ProcessingCompletedRecorded(
        EqId,
        AreaIdVal,
        EabId,
        2L,
        15L,
        feedbackEnvelope("fb-done", HostCompletionKind.TerminalReport, BaseTs + 60L),
        BaseTs + 60L
      ),
      EquipmentHostEvent
        .MaterialDepartedRecorded(EqId, AreaIdVal, EabId, 2L, needsPostConditioning = true, BaseTs + 61L),
      EquipmentHostEvent.PostConditioningCompletedRecorded(EqId, AreaIdVal, EabId, 2L, BaseTs + 62L),
      EquipmentHostEvent.FeedbackAcked(PbId, FeedbackId("fb-done"), BaseTs + 63L),
      EquipmentHostEvent.PassivationRecorded(
        EqId,
        AreaIdVal,
        RejectDisposition.Harmless,
        "PASSIVATE_OK",
        keptAlive = false,
        BaseTs + 64L
      )
    )

    val cpEvents: Vector[ControlPlaneEvent] = Vector(
      ControlPlaneEvent.RotationInitiated(
        RotationScope.SystemScope,
        2L,
        Set(AreaIdVal),
        BaseTs + 90000L,
        "op-cp",
        "scheduled",
        BaseTs + 70L
      ),
      ControlPlaneEvent.AreaRotationAckRecorded(AreaIdVal, 2L, BaseTs + 71L),
      ControlPlaneEvent.RotationStuckMarked(RotationScope.SystemScope, 2L, Set(AreaIdVal), BaseTs + 72L),
      ControlPlaneEvent.RotationEscalated(RotationScope.SystemScope, 2L, Set(AreaIdVal), BaseTs + 73L),
      ControlPlaneEvent.RotationCommitted(RotationScope.SystemScope, 2L, Set(AreaIdVal), BaseTs + 74L),
      ControlPlaneEvent.RotationInitiated(
        RotationScope.SystemScope,
        3L,
        Set(AreaIdVal),
        BaseTs + 95000L,
        "op-cp",
        "scheduled-before-supersede",
        BaseTs + 74L
      ),
      ControlPlaneEvent.RotationSuperseded(
        RotationScope.SystemScope,
        3L,
        RotationScope.WorkOrderScope(WoId),
        3L,
        Set(AreaIdVal),
        "op-cp",
        "urgent",
        BaseTs + 75L
      ),
      ControlPlaneEvent.RotationBarrierUnlockedManually(
        RotationScope.WorkOrderScope(WoId),
        3L,
        Set(AreaIdVal),
        fenceConfirm,
        "op-cp",
        "unlock",
        BaseTs + 76L
      ),
      ControlPlaneEvent.ExcludedAreaRejoined(AreaIdVal, 2L, 3L, BaseTs + 77L),
      ControlPlaneEvent.TokenIssuedAudit(auditRec),
      ControlPlaneEvent.BreakpointPolicyUpserted(bpRule, "op-cp", "debug", BaseTs + 79L),
      ControlPlaneEvent.BreakpointWaitEscalated(
        WoId,
        LotIdVal,
        HoldId("hold-bp-1"),
        NodeB,
        BreakpointWaitEscalationLevel.Remind15m,
        BaseTs + 15L,
        BaseTs + 80L
      ),
      ControlPlaneEvent.BreakpointPolicyRemoved(bpRule.ruleId, "op-cp", "done", BaseTs + 81L)
    )

    val envelopes = Vector.newBuilder[ProjectionEnvelope]
    var gSeq = 0L
    woEvents.zipWithIndex.foreach { case (ev, i) =>
      gSeq += 1L
      envelopes += JournalEnvelopeAdapter.fromWorkOrderEvent(gSeq, s"wo-${WoId.value}", i.toLong + 1L, WoId, ev)
    }
    lotEvents.zipWithIndex.foreach { case (ev, i) =>
      gSeq += 1L
      envelopes += JournalEnvelopeAdapter.fromLotEvent(
        gSeq,
        s"lot-${OrigLotId.value}",
        i.toLong + 1L,
        WoId,
        OrigLotId,
        ev
      )
    }
    areaEvents.zipWithIndex.foreach { case (ev, i) =>
      gSeq += 1L
      envelopes += JournalEnvelopeAdapter.fromEquipmentManagerEvent(
        gSeq,
        s"area-${AreaIdVal.value}",
        i.toLong + 1L,
        AreaIdVal,
        WoId.value,
        ev
      )
    }
    hostEvents.zipWithIndex.foreach { case (ev, i) =>
      gSeq += 1L
      envelopes += JournalEnvelopeAdapter.fromEquipmentHostEvent(
        gSeq,
        s"host-${EqId.value}",
        i.toLong + 1L,
        AreaIdVal,
        EqId,
        WoId.value,
        ev
      )
    }
    cpEvents.zipWithIndex.foreach { case (ev, i) =>
      gSeq += 1L
      envelopes += JournalEnvelopeAdapter.fromControlPlaneEvent(gSeq, s"cp-$CpId", i.toLong + 1L, CpId, ev)
    }

    val allEnvelopes = envelopes.result()
    val coreEventTypes = P0EventRegistry.ByEventType.keySet -- CustodyReadSideConstants.AllSpecs.map(_.eventType).toSet
    assert(allEnvelopes.map(_.eventType).toSet == coreEventTypes)
    val areaCap = Capacity
      .create(maxItems = 100L, maxBytes = 16384L, maxBatchItems = 50L, maxConcurrentBatches = 10)
      .fold(e => fail(s"$e"), identity)
    val initial63State = ReadSideFold.seedAreaCapacity(ReadSideProjectionState(), AreaIdVal, areaCap, BaseTs)
    val finalState = allEnvelopes.foldLeft(initial63State) { (st, env) =>
      foldMustSucceed(st, env)
    }

    // Verify ZERO raw signature bytes / private keys in any persisted read-table JSON representation
    {
      import ReadSideJsonCodecs._
      val cpJson = ReadSideJsonCodecs.encode(finalState.controlPlane)
      assert(!cpJson.contains("signature"))
      assert(!cpJson.contains("PrivateKey"))
      finalState.timeline.foreach { entry =>
        val json = ReadSideJsonCodecs.encode(entry)
        assert(!json.contains("signature"))
        assert(!json.contains("PrivateKey"))
      }
    }

    assert(finalState.lifecycle == ProjectionLifecycle.Running)
    assert(finalState.lastGlobalSeq == allEnvelopes.size.toLong)
    assert(finalState.timeline.size == allEnvelopes.size)
    assert(
      finalState.timeline.map(_.lane).toSet == Set(TimelineLane.Physical, TimelineLane.Judgment, TimelineLane.Control)
    )

    // Verify WorkOrderView folded
    val woView = finalState.workOrders.getOrElse(WoId, fail("Missing WorkOrderView"))
    assert(woView.phase == ReadSideConstants.PhaseTombstoned)
    assert(woView.completedItems == 10L)
    assert(woView.inFlightItems == 0L)
    assert(woView.conservationDeltaItems == 0L)
    assert(woView.conservationDeltaAmountMinor == 0L)

    // Verify LotView folded + C-09 / Must-Fix 6 HistorySummary integrity (manual BreakpointDispositionApplied did NOT alter HistorySummary)
    val lotView = finalState.lots.getOrElse(OrigLotId, fail("Missing LotView"))
    val nodeASummary = lotView.historySummary.getOrElse(NodeA, fail("Missing NodeA historySummary"))
    assert(nodeASummary.visitCount == 1L)
    assert(nodeASummary.totalSucceededItems == 10L)
    assert(nodeASummary.firstEnteredAtMillis == BaseTs + 14L)
    assert(nodeASummary.lastExitedAtMillis == BaseTs + 15L)
    assert(lotView.historySummary.get(NodeB).isEmpty)

    // Verify EquipmentAreaView & EquipmentUnitRow folded + R-01 FeedbackAck did not touch occupancyPhase
    val areaView = finalState.areas.getOrElse(AreaIdVal, fail("Missing EquipmentAreaView"))
    val unitRow = areaView.units.find(_.equipmentId == EqId).getOrElse(fail("Missing EquipmentUnitRow"))
    assert(unitRow.executionState == ReadSideConstants.ExecIdle)
    assert(unitRow.occupancyPhase == ReadSideConstants.OccAvailable)
    assert(unitRow.pendingOutboxCount == 1) // StartFailed (+1) + ProcessingCompleted (+1) - FeedbackAcked (-1) == 1
    assert(areaView.totalUnits == 1)
    assert(areaView.availableUnits == 1)
    assert(areaView.busyUnits == 0)

    // Verify ControlPlaneView folded
    assert(finalState.controlPlane.systemGeneration == 2L)
    assert(finalState.controlPlane.workOrderGenerations.get(WoId).contains(3L))
    assert(finalState.controlPlane.areaGenerations.get(AreaIdVal).contains(3L))
    assert(finalState.controlPlane.excludedAreas.isEmpty)
    assert(finalState.controlPlane.issuedTokenAudits.size == 1)
    assert(finalState.controlPlane.issuedTokenAudits.head.tokenFingerprintSha256 == "sha256-abcdef0123456789")
    assert(finalState.controlPlane.breakpointRules.isEmpty)

    // Verify SplitMergeEdges & GroupingLoad
    assert(
      finalState.splitMergeEdges.map(_.edgeKind).toSet == Set(
        SplitMergeEdgeKind.Split,
        SplitMergeEdgeKind.JoinWait,
        SplitMergeEdgeKind.Join,
        SplitMergeEdgeKind.ReworkLoop,
        SplitMergeEdgeKind.GroupingLoad
      )
    )
    assert(finalState.groupingLoadCount == 1L)

    // Independent I-1..I-10 validation MUST pass on the full 63-event folded state!
    assert(InvariantValidator.findFirstBreach(finalState).isEmpty)
    assert(
      InvariantValidator.validate(finalState, InvariantCheckWitness.Clean, BaseTs + 100L) ==
        ProjectionOutcome.SucceededEmpty(finalState)
    )
  }

  test("Timeline lane routing distinguishes breakpoint LotHeld (CONTROL) from business LotHeld (JUDGMENT)") {
    val initEnv = JournalEnvelopeAdapter.fromLotEvent(
      1L,
      "lot-1",
      1L,
      WoId,
      OrigLotId,
      LotEvent.LotInitialized(
        OrigLotId,
        LotIdVal,
        WoId,
        10L,
        100L,
        NodeA,
        ExecTok,
        SampleToken,
        65536L,
        64,
        BaseTs + 1L
      )
    )
    val bizHoldEnv = JournalEnvelopeAdapter.fromLotEvent(
      2L,
      "lot-1",
      2L,
      WoId,
      OrigLotId,
      LotEvent.LotHeld(
        LotHoldEntry(
          HoldId("h-biz"),
          ReasonCode("RISK"),
          JudgeAttribution(JudgeId("j1"), RuleVersion("v1"), ReasonCode("RISK")),
          BaseTs + 2L
        ),
        marksDecisionTimedOut = false,
        heldAtMillis = BaseTs + 2L
      )
    )
    val bpHoldEnv = JournalEnvelopeAdapter.fromLotEvent(
      3L,
      "lot-1",
      3L,
      WoId,
      OrigLotId,
      LotEvent.LotHeld(
        LotHoldEntry(
          HoldId("h-bp"),
          ReasonCode.Breakpoint,
          JudgeAttribution(JudgeId("j2"), RuleVersion("v1"), ReasonCode.Breakpoint),
          BaseTs + 3L
        ),
        marksDecisionTimedOut = false,
        heldAtMillis = BaseTs + 3L
      )
    )

    val s1 = foldMustSucceed(ReadSideProjectionState(), initEnv)
    val s2 = foldMustSucceed(s1, bizHoldEnv)
    val s3 = foldMustSucceed(s2, bpHoldEnv)
    assert(s3.timeline(1).lane == TimelineLane.Judgment)
    assert(s3.timeline(2).lane == TimelineLane.Control)
  }

  test(
    "IngestEnvelope enforces idempotent replay, fail-closed halt on SEQUENCE_GAP & UNKNOWN_EVENT_TYPE, and preserves Halted across recovery"
  ) {
    val env1 = JournalEnvelopeAdapter.fromControlPlaneEvent(
      1L,
      "cp-1",
      1L,
      CpId,
      ControlPlaneEvent.RotationCommitted(RotationScope.SystemScope, 1L, Set.empty, BaseTs + 1L)
    )
    val s1 = foldMustSucceed(ReadSideProjectionState(), env1)
    assert(s1.lastGlobalSeq == 1L)
    assert(s1.timeline.size == 1)

    // Duplicate replay -> idempotent SucceededEmpty, no duplicate timeline entry
    ReadSideFold.ingestEnvelope(s1, env1) match {
      case ProjectionOutcome.SucceededEmpty(dupNext) =>
        assert(dupNext == s1)
      case other =>
        fail(s"Expected SucceededEmpty on duplicate replay, got $other")
    }

    // Sequence gap (globalSeq = 3 instead of 2) -> fail-closed Halted(SequenceGap) + FATAL_HALT violation
    val gapEnv = env1.copy(globalSeq = 3L, sequenceNr = 2L, occurredAtMillis = BaseTs + 2L)
    val haltedGap = ReadSideFold.ingestEnvelope(s1, gapEnv) match {
      case ProjectionOutcome.Transitioned("projectionPhase", "Halted", next) => next
      case other => fail(s"Expected Transitioned(Halted) on sequence gap, got $other")
    }
    assert(haltedGap.lifecycle == ProjectionLifecycle.Halted(HaltCause.SequenceGap))
    assert(haltedGap.violations.size == 1)
    assert(haltedGap.violations.head.invariantCode == ReadSideConstants.SequenceGapCode)
    assert(haltedGap.violations.head.severity == ReadSideConstants.FatalHaltSeverity)

    // Recovery MUST keep Halted fail-closed (never auto-resume)
    ReadSideFold.onRecoveryCompleted(haltedGap, journalHasLag = false) match {
      case ProjectionOutcome.SucceededEmpty(rec) =>
        assert(rec.lifecycle == ProjectionLifecycle.Halted(HaltCause.SequenceGap))
        assert(rec.journalCursor == JournalCursorStatus.Lagging)
      case other =>
        fail(s"Expected SucceededEmpty preserving Halted, got $other")
    }

    // Unknown event type -> fail-closed Halted(UnknownEventType)
    val unknownEnv = env1.copy(
      globalSeq = 2L,
      sequenceNr = 2L,
      occurredAtMillis = BaseTs + 3L,
      payload = JournalEventPayload.Unknown("wo.FutureEvent.v2", 2)
    )
    ReadSideFold.ingestEnvelope(s1, unknownEnv) match {
      case ProjectionOutcome.Transitioned("projectionPhase", "Halted", next) =>
        assert(next.lifecycle == ProjectionLifecycle.Halted(HaltCause.UnknownEventType))
        assert(next.violations.last.invariantCode == ReadSideConstants.UnknownEventTypeCode)
      case other =>
        fail(s"Expected Transitioned(Halted) on unknown event, got $other")
    }
  }

  test(
    "InvariantValidator catches every single invariant breach I-1 through I-10 with exact invariantCode and halts fail-closed"
  ) {
    val cleanState = ReadSideProjectionContractTckHarness.buildState(
      ReadSideProjectionContractTckHarness.SeedStateInput(
        projectionPhase = ProjectionLifecycle.RunningPhaseName,
        haltReason = HaltCause.NoneName,
        conwipMaxInFlightItems = 20L,
        conwipMaxInFlightBytes = 1000L,
        woTotalRegisteredItems = 10L,
        woUnscannedItems = 2L,
        woScannedItems = 8L,
        woDispatchedItems = 6L,
        woBusinessRejectedItems = 2L,
        woCompletedItems = 2L,
        woFailedItems = 1L,
        woUncertainItems = 1L,
        woInFlightItems = 1L,
        woPendingBreakpointItems = 1L,
        woTotalRegisteredAmountMinor = 1000L,
        woUnscannedAmountMinor = 200L,
        woScannedAmountMinor = 800L,
        woDispatchedAmountMinor = 600L,
        woBusinessRejectedAmountMinor = 200L,
        woCompletedAmountMinor = 200L,
        woFailedAmountMinor = 100L,
        woUncertainAmountMinor = 100L,
        woInFlightAmountMinor = 100L,
        woPendingBreakpointAmountMinor = 100L,
        woActiveWipBytes = 400L,
        lotTotalItems = 10L,
        lotLiveBranchItems = 6L,
        lotTerminalBranchItems = 4L,
        lotTotalAmountMinor = 1000L,
        lotLiveBranchAmountMinor = 600L,
        lotTerminalBranchAmountMinor = 400L,
        areaMaxItems = 10L,
        areaMaxBytes = 500L,
        areaAllocatedItems = 6L,
        areaQueuedItems = 4L,
        areaInFlightItems = 2L,
        areaUsedBytes = 300L
      )
    )

    assert(InvariantValidator.findFirstBreach(cleanState).isEmpty)
    InvariantValidator.validate(cleanState, InvariantCheckWitness.Clean, BaseTs) match {
      case ProjectionOutcome.SucceededEmpty(next) => assert(next == cleanState)
      case other => fail(s"Expected SucceededEmpty for clean state, got $other")
    }

    val wo = cleanState.workOrders(ReadSideProjectionContractTckHarness.SeedWorkOrderId)
    val area = cleanState.areas(ReadSideProjectionContractTckHarness.SeedAreaId)
    val lot = cleanState.lots(ReadSideProjectionContractTckHarness.SeedOriginalLotId)

    val breachCases: Vector[(String, ReadSideProjectionState, InvariantCheckWitness)] = Vector(
      (
        ReadSideConstants.InvariantI1,
        cleanState.copy(workOrders = cleanState.workOrders.updated(wo.workOrderId, wo.copy(unscannedItems = 99L))),
        InvariantCheckWitness.Clean
      ),
      (
        ReadSideConstants.InvariantI1,
        cleanState.copy(workOrders =
          cleanState.workOrders.updated(wo.workOrderId, wo.copy(dispatchedAmountMinor = 999L))
        ),
        InvariantCheckWitness.Clean
      ),
      (
        ReadSideConstants.InvariantI2,
        cleanState.copy(workOrders =
          cleanState.workOrders.updated(wo.workOrderId, wo.copy(conwipMaxInFlightItems = 2L))
        ),
        InvariantCheckWitness.Clean
      ),
      (
        ReadSideConstants.InvariantI2,
        cleanState.copy(workOrders =
          cleanState.workOrders.updated(wo.workOrderId, wo.copy(conwipActiveWipBytes = 2000L))
        ),
        InvariantCheckWitness.Clean
      ),
      (
        ReadSideConstants.InvariantI3,
        cleanState.copy(areas = cleanState.areas.updated(area.areaId, area.copy(allocatedItems = 9L))),
        InvariantCheckWitness.Clean
      ),
      (
        ReadSideConstants.InvariantI3,
        cleanState.copy(areas = cleanState.areas.updated(area.areaId, area.copy(usedBytes = 600L))),
        InvariantCheckWitness.Clean
      ),
      (ReadSideConstants.InvariantI3, cleanState, InvariantCheckWitness(feedbackAckReleasedCapacity = true)),
      (ReadSideConstants.InvariantI4, cleanState, InvariantCheckWitness(pbSumOrLotIdBroken = true)),
      (ReadSideConstants.InvariantI5, cleanState, InvariantCheckWitness(authGenIsolationBroken = true)),
      (ReadSideConstants.InvariantI6, cleanState, InvariantCheckWitness(multiHoldOrthogonalityBroken = true)),
      (ReadSideConstants.InvariantI7, cleanState, InvariantCheckWitness(decisionPointDefaultSucceeded = true)),
      (ReadSideConstants.InvariantI8, cleanState, InvariantCheckWitness(threeTimestampOrIdleBroken = true)),
      (ReadSideConstants.InvariantI9, cleanState, InvariantCheckWitness(activationOrTombstoneBroken = true)),
      (
        ReadSideConstants.InvariantI10,
        cleanState.copy(lots = cleanState.lots.updated(lot.originalLotId, lot.copy(totalItems = 15L))),
        InvariantCheckWitness.Clean
      ),
      (
        ReadSideConstants.InvariantI10,
        cleanState.copy(lots = cleanState.lots.updated(lot.originalLotId, lot.copy(totalAmountMinor = 1500L))),
        InvariantCheckWitness.Clean
      )
    )

    breachCases.foreach { case (expectedCode, st, witness) =>
      InvariantValidator.validate(st, witness, BaseTs + 100L) match {
        case ProjectionOutcome.Transitioned("projectionPhase", "Halted", halted) =>
          assert(halted.lifecycle == ProjectionLifecycle.Halted(HaltCause.InvariantViolation))
          assert(halted.violations.last.invariantCode == expectedCode)
          assert(halted.violations.last.projectionHalted)
        case other =>
          fail(s"Expected Halted($expectedCode), got $other")
      }
    }
  }

  test(
    "Single-Field Perturbation Table (R-14): ReadSideProjectionSettings.create rejects each non-positive parameter individually"
  ) {
    val valid = ReadSideProjectionSettings.create(30, 200, 5000, 100)
    assert(valid.map(_.timelineRetentionMillis) == Right(30L * ReadSideConstants.MillisPerDay))

    val table: Vector[(String, Either[RejectCode, ReadSideProjectionSettings])] = Vector(
      ("timelineRetentionDays", ReadSideProjectionSettings.create(0, 200, 5000, 100)),
      ("batchCommitSize", ReadSideProjectionSettings.create(30, 0, 5000, 100)),
      ("jdbcConnectionTimeoutMillis", ReadSideProjectionSettings.create(30, 200, -1, 100)),
      ("maxTokenAuditRetained", ReadSideProjectionSettings.create(30, 200, 5000, 0))
    )
    table.foreach { case (field, res) =>
      assert(res == Left(CoreRejectCodes.harmless(s"${ReadSideRejectCodes.InvalidReadSideSettings}:$field")))
    }
  }

  test(
    "Single-Field Perturbation Table (R-14): FoldReadTables & IngestEnvelope reject each invalid parallel conservation/guard field individually"
  ) {
    val baseState = ReadSideProjectionContractTckHarness.buildState(
      ReadSideProjectionContractTckHarness.SeedStateInput(
        projectionPhase = ProjectionLifecycle.RunningPhaseName,
        haltReason = HaltCause.NoneName
      )
    )
    val baseCmd = FoldReadTableCommand(
      tableKind = FoldTableKind.WorkOrderView,
      targetId = ReadSideProjectionContractTckHarness.SeedWorkOrderId.value,
      expectedIdentity = ReadSideProjectionContractTckHarness.SeedWorkOrderId.value,
      targetEntryExists = true,
      storedFlagMatches = true,
      countsTowardConservation = true,
      deltaItems = 5L,
      deltaAmountMinor = 500L,
      deltaBytes = 128L,
      zeroItemProcessBatch = false,
      lotIdMutatedOnGrouping = false,
      occurredAtMillis = BaseTs + 1L
    )
    val foldPerturbations: Vector[(FoldReadTableCommand, String)] = Vector(
      (baseCmd.copy(expectedIdentity = "wrong-id"), ReadSideRejectCodes.ProjectionEntityIdentityMismatch),
      (baseCmd.copy(targetEntryExists = false), ReadSideRejectCodes.ProjectionTargetEntryNotFound),
      (baseCmd.copy(storedFlagMatches = false), ReadSideRejectCodes.ProjectionStoredFlagConflict),
      (baseCmd.copy(deltaItems = -1L), ReadSideRejectCodes.ProjectionNegativeItems),
      (baseCmd.copy(deltaAmountMinor = -1L), ReadSideRejectCodes.ProjectionNegativeAmount),
      (baseCmd.copy(deltaBytes = -1L), ReadSideRejectCodes.ProjectionNegativeBytes),
      (
        baseCmd.copy(
          tableKind = FoldTableKind.LotView,
          targetId = ReadSideProjectionContractTckHarness.SeedOriginalLotId.value,
          expectedIdentity = ReadSideProjectionContractTckHarness.SeedOriginalLotId.value,
          zeroItemProcessBatch = true
        ),
        ReadSideRejectCodes.ProjectionZeroItemBatchForbidden
      ),
      (
        baseCmd.copy(
          tableKind = FoldTableKind.GroupingLoad,
          targetId = ReadSideProjectionContractTckHarness.SeedAreaId.value,
          expectedIdentity = ReadSideProjectionContractTckHarness.SeedAreaId.value,
          lotIdMutatedOnGrouping = true
        ),
        ReadSideRejectCodes.ProjectionGroupingLotIdMutation
      )
    )
    foldPerturbations.foreach { case (cmd, expectedCode) =>
      assert(
        ReadSideFold.foldReadTable(baseState, cmd) == ProjectionOutcome.Rejected(CoreRejectCodes.harmless(expectedCode))
      )
    }

    val seedLot = baseState.lots(ReadSideProjectionContractTckHarness.SeedOriginalLotId)
    val flagState = baseState.copy(lots =
      baseState.lots.updated(
        ReadSideProjectionContractTckHarness.SeedOriginalLotId,
        seedLot.copy(pendingBreakpoints =
          Vector(
            PendingBreakpointRow(
              primaryHoldId = HoldId("h-pert"),
              associatedHoldIds = Vector(HoldId("h-pert")),
              ruleIds = Vector("r-1"),
              sourceNode = NodeA,
              targetNode = NodeB,
              itemCount = 0L,
              amountMinor = 0L,
              countsTowardConservation = true,
              parkedAtMillis = BaseTs,
              escalationState = ReadSideConstants.EscalationNormal
            )
          )
        )
      )
    )
    val seedWo = ReadSideProjectionContractTckHarness.SeedWorkOrderId.value
    val seedLotId = ReadSideProjectionContractTckHarness.SeedOriginalLotId.value
    val ingestPerturbations: Vector[(ProjectionEnvelope, String)] = Vector(
      (
        JournalEnvelopeAdapter.fromWorkOrderEvent(
          1L,
          "p-1",
          1L,
          WorkOrderId("wo-missing"),
          WorkOrderEvent.FeederCursorAdvanced(
            ReadSideConstants.OutcomeDispatched,
            FeederBlockedBy.None,
            FeederCursor("k", 1L),
            None,
            None,
            5L,
            500L,
            128L,
            None,
            BaseTs + 1L
          )
        ),
        ReadSideRejectCodes.ProjectionTargetEntryNotFound
      ),
      (
        JournalEnvelopeAdapter.fromLotEvent(
          1L,
          "p-1",
          1L,
          WorkOrderId(seedWo),
          OriginalLotId(seedLotId),
          LotEvent.BreakpointDispositionApplied(
            HoldId("h-pert"),
            Vector(HoldId("h-pert")),
            countsTowardConservation = false,
            isTerminalOutcome = true,
            itemCount = 0L,
            amountMinor = 0L,
            closesLotTerminal = false,
            attribution = SampleBpAttribution,
            appliedAtMillis = BaseTs + 1L
          )
        ),
        ReadSideRejectCodes.ProjectionStoredFlagConflict
      ),
      (
        JournalEnvelopeAdapter.fromWorkOrderEvent(
          1L,
          "p-1",
          1L,
          WorkOrderId(seedWo),
          WorkOrderEvent.FeederCursorAdvanced(
            ReadSideConstants.OutcomeDispatched,
            FeederBlockedBy.None,
            FeederCursor("k", 1L),
            None,
            None,
            -1L,
            500L,
            128L,
            None,
            BaseTs + 1L
          )
        ),
        ReadSideRejectCodes.ProjectionNegativeItems
      ),
      (
        JournalEnvelopeAdapter.fromWorkOrderEvent(
          1L,
          "p-1",
          1L,
          WorkOrderId(seedWo),
          WorkOrderEvent.FeederCursorAdvanced(
            ReadSideConstants.OutcomeDispatched,
            FeederBlockedBy.None,
            FeederCursor("k", 1L),
            None,
            None,
            5L,
            -1L,
            128L,
            None,
            BaseTs + 1L
          )
        ),
        ReadSideRejectCodes.ProjectionNegativeAmount
      ),
      (
        JournalEnvelopeAdapter.fromWorkOrderEvent(
          1L,
          "p-1",
          1L,
          WorkOrderId(seedWo),
          WorkOrderEvent.FeederCursorAdvanced(
            ReadSideConstants.OutcomeDispatched,
            FeederBlockedBy.None,
            FeederCursor("k", 1L),
            None,
            None,
            5L,
            500L,
            -1L,
            None,
            BaseTs + 1L
          )
        ),
        ReadSideRejectCodes.ProjectionNegativeBytes
      )
    )
    ingestPerturbations.foreach { case (env, expectedCode) =>
      assert(
        ReadSideFold.ingestEnvelope(flagState, env) == ProjectionOutcome.Rejected(
          CoreRejectCodes.harmless(expectedCode)
        )
      )
    }
  }

  test(
    "ReadSideProjectionRunner executes end-to-end catchUp, fail-closed halt, single-slot rebuild recovery, and timeline pruning"
  ) {
    val tmpDir: Path = Files.createTempDirectory("monarch-runner-test-")
    val settings = ReadSideProjectionSettings.create(30, 10, 5000, 50).fold(e => fail(s"$e"), identity)
    val store = openH2Store(tmpDir, settings)
    try {
      val oldTs = BaseTs - (40L * ReadSideConstants.MillisPerDay)
      val recentTs = BaseTs - (5L * ReadSideConstants.MillisPerDay)
      val cleanEnvelopes = Vector(
        JournalEnvelopeAdapter.fromControlPlaneEvent(
          1L,
          "cp-1",
          1L,
          CpId,
          ControlPlaneEvent.RotationInitiated(
            RotationScope.SystemScope,
            1L,
            Set(AreaIdVal),
            oldTs + 1000L,
            "op-cp",
            "rot-1",
            oldTs
          )
        ),
        JournalEnvelopeAdapter.fromControlPlaneEvent(
          2L,
          "cp-1",
          2L,
          CpId,
          ControlPlaneEvent.AreaRotationAckRecorded(AreaIdVal, 1L, oldTs + 1L)
        ),
        JournalEnvelopeAdapter.fromControlPlaneEvent(
          3L,
          "cp-1",
          3L,
          CpId,
          ControlPlaneEvent.RotationCommitted(
            RotationScope.SystemScope,
            1L,
            Set(AreaIdVal),
            oldTs + 2L
          )
        ),
        JournalEnvelopeAdapter.fromControlPlaneEvent(
          4L,
          "cp-1",
          4L,
          CpId,
          ControlPlaneEvent.RotationInitiated(
            RotationScope.SystemScope,
            2L,
            Set(AreaIdVal),
            recentTs + 1000L,
            "op-cp",
            "rot-2",
            recentTs
          )
        ),
        JournalEnvelopeAdapter.fromControlPlaneEvent(
          5L,
          "cp-1",
          5L,
          CpId,
          ControlPlaneEvent.AreaRotationAckRecorded(AreaIdVal, 2L, recentTs + 1L)
        ),
        JournalEnvelopeAdapter.fromControlPlaneEvent(
          6L,
          "cp-1",
          6L,
          CpId,
          ControlPlaneEvent.RotationCommitted(
            RotationScope.SystemScope,
            2L,
            Set(AreaIdVal),
            recentTs + 2L
          )
        )
      )
      var feed: Vector[ProjectionEnvelope] = cleanEnvelopes
      val adapter = new JournalEnvelopeAdapter(
        readAfter = (afterSeq, limit) => Right(feed.filter(_.globalSeq > afterSeq).take(limit)),
        readHead = () => Right(feed.lastOption.map(_.globalSeq).getOrElse(0L))
      )
      assert(
        adapter.pollAfter(-1L, 10) == Left(CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionInvalidGlobalSeq))
      )
      assert(adapter.pollAfter(0L, 0) == Left(CoreRejectCodes.harmless(ReadSideRejectCodes.InvalidReadSideSettings)))

      val runner = new ReadSideProjectionRunner(store, adapter, settings)
      val rec0 = runner.recover().fold(e => fail(s"$e"), identity)
      assert(rec0.lifecycle == ProjectionLifecycle.Running)
      assert(rec0.journalCursor == JournalCursorStatus.Lagging)

      val caughtUp = runner.catchUpOnce(BaseTs).fold(e => fail(s"$e"), identity)
      assert(caughtUp.lastGlobalSeq == 6L)
      assert(caughtUp.controlPlane.systemGeneration == 2L)
      assert(caughtUp.journalCursor == JournalCursorStatus.CaughtUp)

      // Prune 40-day-old timeline rows while keeping 5-day-old rows (30-day retention)
      val pruned = runner.pruneExpiredTimeline(BaseTs).fold(e => fail(s"$e"), identity)
      assert(pruned == 3)
      val remainingTl = store.queryTimelineByCorrelation(CpId, 0L, 10).fold(e => fail(s"$e"), identity)
      assert(remainingTl.map(_.globalSeq) == Vector(4L, 5L, 6L))

      // Inject sequence gap -> runner halts fail-closed
      feed = cleanEnvelopes :+ JournalEnvelopeAdapter.fromControlPlaneEvent(
        8L,
        "cp-1",
        7L,
        CpId,
        ControlPlaneEvent.RotationInitiated(
          RotationScope.SystemScope,
          3L,
          Set(AreaIdVal),
          BaseTs + 1000L,
          "op-cp",
          "rot-3",
          BaseTs
        )
      )
      val halted = runner.catchUpOnce(BaseTs).fold(e => fail(s"$e"), identity)
      assert(halted.lifecycle == ProjectionLifecycle.Halted(HaltCause.SequenceGap))

      // Repair feed and run audited single-slot rebuild -> returns Running with exact replayed state
      feed = cleanEnvelopes ++ Vector(
        JournalEnvelopeAdapter.fromControlPlaneEvent(
          7L,
          "cp-1",
          7L,
          CpId,
          ControlPlaneEvent.RotationInitiated(
            RotationScope.SystemScope,
            3L,
            Set(AreaIdVal),
            BaseTs + 1000L,
            "op-cp",
            "rot-3",
            BaseTs
          )
        ),
        JournalEnvelopeAdapter.fromControlPlaneEvent(
          8L,
          "cp-1",
          8L,
          CpId,
          ControlPlaneEvent.AreaRotationAckRecorded(AreaIdVal, 3L, BaseTs + 1L)
        ),
        JournalEnvelopeAdapter.fromControlPlaneEvent(
          9L,
          "cp-1",
          9L,
          CpId,
          ControlPlaneEvent.RotationCommitted(RotationScope.SystemScope, 3L, Set(AreaIdVal), BaseTs + 2L)
        )
      )
      val rebuilt =
        runner.executeSingleSlotRebuild("op-sre", "repaired-gap", BaseTs + 10L).fold(e => fail(s"$e"), identity)
      assert(rebuilt.lifecycle == ProjectionLifecycle.Running)
      assert(rebuilt.lastGlobalSeq == 9L)
      assert(rebuilt.controlPlane.systemGeneration == 3L)
    } finally {
      store.close()
    }
  }

  test(
    "ReadSideProjectionRunner.executeSingleSlotRebuild fails closed when replay verification fails and allows clean retry"
  ) {
    val tmpDir: Path = Files.createTempDirectory("monarch-runner-rollback-")
    val settings = ReadSideProjectionSettings.create(30, 10, 5000, 50).fold(e => fail(s"$e"), identity)
    val store = openH2Store(tmpDir, settings)
    try {
      val env1 = JournalEnvelopeAdapter.fromControlPlaneEvent(
        1L,
        "cp-1",
        1L,
        CpId,
        ControlPlaneEvent.RotationInitiated(
          RotationScope.SystemScope,
          1L,
          Set(AreaIdVal),
          BaseTs + 1000L,
          "op-cp",
          "rot-1",
          BaseTs + 1L
        )
      )
      val brokenGapEnv = JournalEnvelopeAdapter.fromControlPlaneEvent(
        3L,
        "cp-1",
        2L,
        CpId,
        ControlPlaneEvent.AreaRotationAckRecorded(AreaIdVal, 1L, BaseTs + 2L)
      )
      val repairedEnv = JournalEnvelopeAdapter.fromControlPlaneEvent(
        2L,
        "cp-1",
        2L,
        CpId,
        ControlPlaneEvent.AreaRotationAckRecorded(AreaIdVal, 1L, BaseTs + 2L)
      )
      var feed: Vector[ProjectionEnvelope] = Vector(env1, brokenGapEnv)
      val adapter = new JournalEnvelopeAdapter(
        readAfter = (afterSeq, limit) => Right(feed.filter(_.globalSeq > afterSeq).take(limit)),
        readHead = () => Right(feed.lastOption.map(_.globalSeq).getOrElse(0L))
      )
      val runner = new ReadSideProjectionRunner(store, adapter, settings)

      // Catch up halts on SequenceGap
      val halted = runner.catchUpOnce(BaseTs + 10L).fold(e => fail(s"$e"), identity)
      assert(halted.lifecycle == ProjectionLifecycle.Halted(HaltCause.SequenceGap))

      // Attempt rebuild BEFORE fixing journal -> replay verification fails, store MUST NOT stay stuck in Rebuilding
      val failedRebuild = runner.executeSingleSlotRebuild("op-sre", "premature-rebuild", BaseTs + 20L)
      assert(
        failedRebuild == Left(CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionReplayVerificationFailed))
      )
      val afterFailedLoad = store.loadState().fold(e => fail(s"$e"), identity)
      assert(afterFailedLoad.lifecycle == ProjectionLifecycle.Halted(HaltCause.SequenceGap))

      // Repair journal and retry rebuild -> MUST succeed (not rejected with PROJECTION_REBUILD_ALREADY_IN_PROGRESS)
      feed = Vector(env1, repairedEnv)
      val recovered =
        runner.executeSingleSlotRebuild("op-sre", "repaired-retry", BaseTs + 30L).fold(e => fail(s"$e"), identity)
      assert(recovered.lifecycle == ProjectionLifecycle.Running)
      assert(recovered.lastGlobalSeq == 2L)
    } finally {
      store.close()
    }
  }

  test(
    "Fail-closed missing target guards (foldReadTable & ingestEnvelope) and LotFeedbackSettled missing batch / manual disposition fidelity"
  ) {
    val baseState = ReadSideProjectionContractTckHarness.buildState(
      ReadSideProjectionContractTckHarness.SeedStateInput(
        projectionPhase = ProjectionLifecycle.RunningPhaseName,
        haltReason = HaltCause.NoneName
      )
    )

    // 1. foldReadTable with non-existent WorkOrder / Lot / Area MUST reject even if targetEntryExists = true
    val missingFoldTargets: Vector[(FoldTableKind, String)] = Vector(
      (FoldTableKind.WorkOrderView, "wo-missing"),
      (FoldTableKind.LotView, "lot-missing"),
      (FoldTableKind.EquipmentAreaView, "area-missing")
    )
    missingFoldTargets.foreach { case (kind, missingId) =>
      val cmd = FoldReadTableCommand(
        tableKind = kind,
        targetId = missingId,
        expectedIdentity = missingId,
        targetEntryExists = true,
        storedFlagMatches = true,
        countsTowardConservation = true,
        deltaItems = 10L,
        deltaAmountMinor = 1000L,
        deltaBytes = 256L,
        zeroItemProcessBatch = false,
        lotIdMutatedOnGrouping = false,
        occurredAtMillis = BaseTs + 1L
      )
      assert(
        ReadSideFold.foldReadTable(baseState, cmd) == ProjectionOutcome.Rejected(
          CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionTargetEntryNotFound)
        )
      )
    }

    // 2. ingestEnvelope non-root event targeting missing WorkOrder / Lot / Area / Host MUST reject without advancing seq
    val missingEnvs: Vector[ProjectionEnvelope] = Vector(
      JournalEnvelopeAdapter.fromWorkOrderEvent(
        1L,
        "wo-missing",
        1L,
        WorkOrderId("wo-missing"),
        WorkOrderEvent.FeederCursorAdvanced(
          ReadSideConstants.OutcomeDispatched,
          FeederBlockedBy.None,
          FeederCursor("k", 1L),
          None,
          None,
          5L,
          500L,
          64L,
          None,
          BaseTs + 1L
        )
      ),
      JournalEnvelopeAdapter.fromLotEvent(
        1L,
        "lot-missing",
        1L,
        WoId,
        OriginalLotId("lot-missing"),
        LotEvent.LotTokenAwaitingMarked(BaseTs + 1L)
      ),
      JournalEnvelopeAdapter.fromEquipmentManagerEvent(
        1L,
        "area-missing",
        1L,
        AreaId("area-missing"),
        WoId.value,
        EquipmentManagerEvent.AreaCapacityReleased(EabId, 2L, 64L, reconciledUnstarted = false, BaseTs + 1L)
      ),
      JournalEnvelopeAdapter.fromEquipmentHostEvent(
        1L,
        "host-missing",
        1L,
        AreaIdVal,
        EquipmentId("eq-missing"),
        WoId.value,
        EquipmentHostEvent.Started(EabId, 1L, 1L, None, BaseTs + 1L)
      )
    )
    missingEnvs.foreach { env =>
      assert(
        ReadSideFold.ingestEnvelope(ReadSideProjectionState(), env) == ProjectionOutcome.Rejected(
          CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionTargetEntryNotFound)
        )
      )
    }

    // 3. LotFeedbackSettled with missing processBatchId MUST reject fail-closed (never drive inFlightItems negative)
    val initLotEnv = JournalEnvelopeAdapter.fromLotEvent(
      1L,
      "lot-1",
      1L,
      WoId,
      OrigLotId,
      LotEvent
        .LotInitialized(OrigLotId, LotIdVal, WoId, 10L, 1000L, NodeA, ExecTok, SampleToken, 65536L, 128, BaseTs + 1L)
    )
    val sLot1 = foldMustSucceed(ReadSideProjectionState(), initLotEnv)
    val badSettleEnv = JournalEnvelopeAdapter.fromLotEvent(
      2L,
      "lot-1",
      2L,
      WoId,
      OrigLotId,
      LotEvent.FeedbackSettled(
        FeedbackId("fb-miss"),
        Some(ProcessBatchId("pb-missing")),
        NodeA,
        SettlementClass.Succeeded,
        5L,
        500L,
        fromManualDisposition = false,
        clearsDecisionTracking = false,
        closesLotTerminal = false,
        BaseTs + 2L
      )
    )
    assert(
      ReadSideFold.ingestEnvelope(sLot1, badSettleEnv) == ProjectionOutcome.Rejected(
        CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionTargetEntryNotFound)
      )
    )

    // 4. Manual disposition with Some(pbId) MUST decrement uncertainItems (not inFlightItems), matching LotState
    val dispEnv = JournalEnvelopeAdapter.fromLotEvent(
      2L,
      "lot-1",
      2L,
      WoId,
      OrigLotId,
      LotEvent.ProcessBatchDispatched(
        PbId,
        NodeA,
        ExecTok,
        10L,
        1000L,
        isDecisionPoint = false,
        countsTowardConservation = true,
        BaseTs + 2L
      )
    )
    val uncEnv = JournalEnvelopeAdapter.fromLotEvent(
      3L,
      "lot-1",
      3L,
      WoId,
      OrigLotId,
      LotEvent.FeedbackSettled(
        FeedbackId("fb-unc"),
        Some(PbId),
        NodeA,
        SettlementClass.Uncertain,
        10L,
        1000L,
        fromManualDisposition = false,
        clearsDecisionTracking = false,
        closesLotTerminal = false,
        BaseTs + 3L
      )
    )
    val manualEnv = JournalEnvelopeAdapter.fromLotEvent(
      4L,
      "lot-1",
      4L,
      WoId,
      OrigLotId,
      LotEvent.FeedbackSettled(
        FeedbackId("fb-manual"),
        Some(PbId),
        NodeA,
        SettlementClass.Succeeded,
        10L,
        1000L,
        fromManualDisposition = true,
        clearsDecisionTracking = false,
        closesLotTerminal = true,
        BaseTs + 4L
      )
    )
    val sManual = Vector(dispEnv, uncEnv, manualEnv).foldLeft(sLot1)(foldMustSucceed(_, _))
    val settledLot = sManual.lots(OrigLotId)
    assert(settledLot.inFlightItems == 0L)
    assert(settledLot.uncertainItems == 0L)
    assert(settledLot.completedItems == 10L)
    assert(settledLot.completedAmountMinor == 1000L)
    assert(settledLot.lotPhase == ReadSideConstants.PhaseTerminal)
    assert(InvariantValidator.findFirstBreach(sManual).isEmpty)
  }

  test(
    "Write-side fidelity: unbounded WO bytes, AreaPrepareFailedAccounted release, BreakpointDispositionApplied terminal/deferred, BreakpointDispatchParked rework, LotJoined terminal, GroupingLoad truncation, same-ms BranchId"
  ) {
    // 1. Unbounded maxInFlightBytes = None must NOT invent 1L cap
    val unboundedLimit = WorkOrderConwipLimit.create(50L, None).fold(e => fail(s"$e"), identity)
    val woAct = JournalEnvelopeAdapter.fromWorkOrderEvent(
      1L,
      "wo-u",
      1L,
      WoId,
      WorkOrderEvent.WorkOrderActivated(
        ActivationKey("ak-u"),
        WoId,
        "fp-u",
        None,
        unboundedLimit,
        Some(10L),
        Some(1000L),
        BaseTs + 1L
      )
    )
    val woFeed = JournalEnvelopeAdapter.fromWorkOrderEvent(
      2L,
      "wo-u",
      2L,
      WoId,
      WorkOrderEvent.FeederCursorAdvanced(
        ReadSideConstants.OutcomeDispatched,
        FeederBlockedBy.None,
        FeederCursor("k-1", 1L),
        Some(PbId),
        None,
        5L,
        500L,
        4096L,
        None,
        BaseTs + 2L
      )
    )
    val sWo = Vector(woAct, woFeed).foldLeft(ReadSideProjectionState())(foldMustSucceed(_, _))
    assert(sWo.workOrders(WoId).conwipMaxInFlightBytes.isEmpty)
    assert(InvariantValidator.findFirstBreach(sWo).isEmpty)

    // 2. AreaPrepareFailedAccounted(ReleaseAndReturnSameStep) releases capacity faithfully
    val seededAreaCap = Capacity
      .create(maxItems = 100L, maxBytes = 16384L, maxBatchItems = 50L, maxConcurrentBatches = 10)
      .fold(e => fail(s"$e"), identity)
    val sWoWithArea = ReadSideFold.seedAreaCapacity(sWo, AreaIdVal, seededAreaCap, BaseTs + 2L)
    val areaReg = JournalEnvelopeAdapter.fromEquipmentManagerEvent(
      3L,
      "area-1",
      1L,
      AreaIdVal,
      WoId.value,
      EquipmentManagerEvent.AreaBatchRegistered(
        ManagerQueuedEntry(PbId, WoId, LotIdVal, OrigLotId, 10L, 1000L, 512L, GroupKey("g1"), BaseTs + 3L)
      )
    )
    val areaPull = JournalEnvelopeAdapter.fromEquipmentManagerEvent(
      4L,
      "area-1",
      2L,
      AreaIdVal,
      WoId.value,
      EquipmentManagerEvent.AreaBatchPulled(EabId, PbId, WoId, LotIdVal, 10L, 512L, Some(EqId), BaseTs + 4L)
    )
    val areaPrepFailRelease = JournalEnvelopeAdapter.fromEquipmentManagerEvent(
      5L,
      "area-1",
      3L,
      AreaIdVal,
      WoId.value,
      EquipmentManagerEvent.AreaPrepareFailedAccounted(
        EabId,
        CoreRejectCodes.harmless("CONFIG_ERR"),
        PrepareFailureAction.ReleaseAndReturnSameStep(10L, 512L, Vector(PbId)),
        BaseTs + 5L
      )
    )
    val sArea = Vector(areaReg, areaPull, areaPrepFailRelease).foldLeft(sWoWithArea)(foldMustSucceed(_, _))
    assert(sArea.areas(AreaIdVal).allocatedItems == 0L)
    assert(sArea.areas(AreaIdVal).inFlightItems == 0L)
    assert(sArea.areas(AreaIdVal).usedBytes == 0L)
    assert(InvariantValidator.findFirstBreach(sArea).isEmpty)

    // 3. BreakpointDispatchParked(fromUncertainRework=true) + BreakpointDispositionApplied (deferred under bizHold & terminal->Failed + BranchView) + same-ms partial settlements + LotJoined terminal
    val lotInit = JournalEnvelopeAdapter.fromLotEvent(
      6L,
      "lot-f",
      1L,
      WoId,
      OrigLotId,
      LotEvent
        .LotInitialized(OrigLotId, LotIdVal, WoId, 10L, 1000L, NodeA, ExecTok, SampleToken, 65536L, 128, BaseTs + 6L)
    )
    val pbDisp1 = JournalEnvelopeAdapter.fromLotEvent(
      7L,
      "lot-f",
      2L,
      WoId,
      OrigLotId,
      LotEvent.ProcessBatchDispatched(PbId, NodeA, ExecTok, 2L, 200L, false, true, BaseTs + 7L)
    )
    val pbDisp2 = JournalEnvelopeAdapter.fromLotEvent(
      8L,
      "lot-f",
      3L,
      WoId,
      OrigLotId,
      LotEvent.ProcessBatchDispatched(PbId2, NodeA, ExecTok, 4L, 400L, false, true, BaseTs + 8L)
    )
    // Two partial settlements at the EXACT same millisecond BaseTs + 9L must not collide on BranchId
    val settleSameMs1 = JournalEnvelopeAdapter.fromLotEvent(
      9L,
      "lot-f",
      4L,
      WoId,
      OrigLotId,
      LotEvent.FeedbackSettled(
        FeedbackId("fb-p1"),
        Some(PbId),
        NodeA,
        SettlementClass.Succeeded,
        2L,
        200L,
        false,
        false,
        false,
        BaseTs + 9L
      )
    )
    val settleSameMs2 = JournalEnvelopeAdapter.fromLotEvent(
      10L,
      "lot-f",
      5L,
      WoId,
      OrigLotId,
      LotEvent.FeedbackSettled(
        FeedbackId("fb-p2"),
        Some(PbId2),
        NodeA,
        SettlementClass.Uncertain,
        4L,
        400L,
        false,
        false,
        false,
        BaseTs + 9L
      )
    )
    val pb3 = ProcessBatchId("pb-603")
    val pbDisp3 = JournalEnvelopeAdapter.fromLotEvent(
      11L,
      "lot-f",
      6L,
      WoId,
      OrigLotId,
      LotEvent.ProcessBatchDispatched(pb3, NodeA, ExecTok, 4L, 400L, false, true, BaseTs + 9L)
    )
    val settleSameMs3 = JournalEnvelopeAdapter.fromLotEvent(
      12L,
      "lot-f",
      7L,
      WoId,
      OrigLotId,
      LotEvent.FeedbackSettled(
        FeedbackId("fb-p3"),
        Some(pb3),
        NodeA,
        SettlementClass.Succeeded,
        4L,
        400L,
        false,
        false,
        false,
        BaseTs + 9L
      )
    )
    val bizHold = LotHoldEntry(HoldId("h-biz"), ReasonCode("RISK"), SampleAttribution, BaseTs + 10L)
    val holdBizEnv = JournalEnvelopeAdapter.fromLotEvent(
      13L,
      "lot-f",
      8L,
      WoId,
      OrigLotId,
      LotEvent.LotHeld(bizHold, marksDecisionTimedOut = false, BaseTs + 10L)
    )
    val bpHold1 = LotHoldEntry(HoldId("h-bp-1"), ReasonCode.Breakpoint, SampleBpAttribution, BaseTs + 11L)
    val bpHold2 = LotHoldEntry(HoldId("h-bp-2"), ReasonCode.Breakpoint, SampleBpAttribution, BaseTs + 11L)
    val reworkPending = LotPendingDispatch(
      primaryHoldId = bpHold1.holdId,
      associatedHoldIds = Set(bpHold1.holdId, bpHold2.holdId),
      ruleIds = Vector(BreakpointRuleId("bpr-rw")),
      sourceNode = NodeA,
      targetNode = NodeA,
      executionTokenId = ExecTok,
      itemCount = 4L,
      amountMinor = 400L,
      sourceProcessBatchId = Some(PbId2),
      sourceFeedbackId = Some(FeedbackId("fb-p2")),
      countsTowardConservation = true,
      parkedAtMillis = BaseTs + 11L
    )
    val parkReworkEnv = JournalEnvelopeAdapter.fromLotEvent(
      14L,
      "lot-f",
      9L,
      WoId,
      OrigLotId,
      LotEvent.BreakpointDispatchParked(
        reworkPending,
        Vector(bpHold1, bpHold2),
        disarmsStepToNextOutcome = false,
        fromUncertainRework = true,
        BaseTs + 11L
      )
    )
    // Non-terminal disposition while bizHold is active -> stays parked, updates targetNode to NodeB!
    val deferredDispEnv = JournalEnvelopeAdapter.fromLotEvent(
      15L,
      "lot-f",
      10L,
      WoId,
      OrigLotId,
      LotEvent.BreakpointDispositionApplied(
        bpHold1.holdId,
        Vector(bpHold1.holdId, bpHold2.holdId),
        countsTowardConservation = true,
        isTerminalOutcome = false,
        4L,
        400L,
        closesLotTerminal = false,
        SampleBpAttribution,
        BaseTs + 12L,
        Some(NodeB)
      )
    )
    val sDeferred = Vector(
      lotInit,
      pbDisp1,
      pbDisp2,
      settleSameMs1,
      settleSameMs2,
      pbDisp3,
      settleSameMs3,
      holdBizEnv,
      parkReworkEnv,
      deferredDispEnv
    ).foldLeft(sArea)(foldMustSucceed(_, _))

    val lotDef = sDeferred.lots(OrigLotId)
    assert(lotDef.uncertainItems == 0L)
    assert(lotDef.pendingBreakpointItems == 4L)
    assert(lotDef.pendingBreakpoints.size == 1)
    assert(lotDef.pendingBreakpoints.head.targetNode == NodeB)
    assert(lotDef.pendingBreakpoints.head.associatedHoldIds.isEmpty)
    assert(lotDef.activeHolds.map(_.holdId) == Vector(bizHold.holdId))
    assert(InvariantValidator.findFirstBreach(sDeferred).isEmpty)

    // Terminal breakpoint disposition -> credits failedItems (NOT completedItems) and updates BranchView (I-10)
    val termDispEnv = JournalEnvelopeAdapter.fromLotEvent(
      16L,
      "lot-f",
      11L,
      WoId,
      OrigLotId,
      LotEvent.BreakpointDispositionApplied(
        bpHold1.holdId,
        Vector(bpHold1.holdId),
        countsTowardConservation = true,
        isTerminalOutcome = true,
        4L,
        400L,
        closesLotTerminal = false,
        SampleBpAttribution,
        BaseTs + 13L,
        None
      )
    )
    val sTermDisp = foldMustSucceed(sDeferred, termDispEnv)
    val lotTerm = sTermDisp.lots(OrigLotId)
    assert(lotTerm.pendingBreakpointItems == 0L)
    assert(lotTerm.failedItems == 4L)
    assert(lotTerm.failedAmountMinor == 400L)
    assert(lotTerm.completedItems == 6L)
    assert(InvariantValidator.findFirstBreach(sTermDisp).isEmpty)

    // LotJoined(closesLotTerminal = true) updates LotView.lotPhase = PhaseTerminal after items settle
    val origLot2 = OriginalLotId("lot-join-term")
    val pbLot2 = ProcessBatchId("pb-lot-jt-1")
    val lot2Init = JournalEnvelopeAdapter.fromLotEvent(
      17L,
      "lot-jt",
      1L,
      WoId,
      origLot2,
      LotEvent
        .LotInitialized(
          origLot2,
          LotId("lot-jt"),
          WoId,
          4L,
          400L,
          NodeA,
          ExecTok,
          SampleToken,
          65536L,
          128,
          BaseTs + 14L
        )
    )
    val lot2Disp = JournalEnvelopeAdapter.fromLotEvent(
      18L,
      "lot-jt",
      2L,
      WoId,
      origLot2,
      LotEvent.ProcessBatchDispatched(pbLot2, NodeA, ExecTok, 4L, 400L, false, true, BaseTs + 15L)
    )
    val lot2Settle = JournalEnvelopeAdapter.fromLotEvent(
      19L,
      "lot-jt",
      3L,
      WoId,
      origLot2,
      LotEvent.FeedbackSettled(
        FeedbackId("fb-jt-1"),
        Some(pbLot2),
        NodeA,
        SettlementClass.Succeeded,
        4L,
        400L,
        fromManualDisposition = false,
        clearsDecisionTracking = false,
        closesLotTerminal = false,
        BaseTs + 16L,
        isTerminalSettlement = true
      )
    )
    val lot2JoinClose = JournalEnvelopeAdapter.fromLotEvent(
      20L,
      "lot-jt",
      4L,
      WoId,
      origLot2,
      LotEvent.LotJoined(
        Vector(BranchId(s"br-${origLot2.value}-root")),
        BranchId("br-jt-final"),
        4L,
        400L,
        closesLotTerminal = true,
        BaseTs + 17L
      )
    )
    val sJoined = Vector(lot2Init, lot2Disp, lot2Settle, lot2JoinClose).foldLeft(sTermDisp)(foldMustSucceed(_, _))
    assert(sJoined.lots(origLot2).lotPhase == ReadSideConstants.PhaseTerminal)
    assert(InvariantValidator.findFirstBreach(sJoined).isEmpty)

    // AreaGroupingLoaded with truncated lotIds -> detected as I-4 violation
    val regPb1 = JournalEnvelopeAdapter.fromEquipmentManagerEvent(
      21L,
      "area-1",
      4L,
      AreaIdVal,
      WoId.value,
      EquipmentManagerEvent.AreaBatchRegistered(
        ManagerQueuedEntry(
          ProcessBatchId("pb-trunc-1"),
          WoId,
          LotIdVal,
          OrigLotId,
          2L,
          200L,
          64L,
          GroupKey("g-t"),
          BaseTs + 18L
        )
      )
    )
    val regPb2 = JournalEnvelopeAdapter.fromEquipmentManagerEvent(
      22L,
      "area-1",
      5L,
      AreaIdVal,
      WoId.value,
      EquipmentManagerEvent.AreaBatchRegistered(
        ManagerQueuedEntry(
          ProcessBatchId("pb-trunc-2"),
          WoId,
          LotIdVal,
          OrigLotId,
          2L,
          200L,
          64L,
          GroupKey("g-t"),
          BaseTs + 19L
        )
      )
    )
    val truncGrouping = JournalEnvelopeAdapter.fromEquipmentManagerEvent(
      23L,
      "area-1",
      6L,
      AreaIdVal,
      WoId.value,
      EquipmentManagerEvent.AreaGroupingLoaded(
        EquipmentAreaBatchId("eab-bad"),
        Vector(ProcessBatchId("pb-trunc-1"), ProcessBatchId("pb-trunc-2")),
        Vector(WoId),
        Vector(LotIdVal),
        GroupKey("g1"),
        4L,
        128L,
        None,
        BaseTs + 20L
      )
    )
    val sTrunc = Vector(regPb1, regPb2, truncGrouping).foldLeft(sJoined)(foldMustSucceed(_, _))
    assert(InvariantValidator.findFirstBreach(sTrunc).map(_.invariantCode) == Some(ReadSideConstants.InvariantI4))
  }

  test(
    "InvariantValidator detects empty queuedBatches with queuedItems > 0 (I-4), negative counters (I-1/I-2/I-3/I-10), wired I-5 authGen < startGen, wired I-7 decision timeout default-success, and wired I-3 FeedbackAck capacity release"
  ) {
    val clean = ReadSideProjectionContractTckHarness.buildState(
      ReadSideProjectionContractTckHarness.SeedStateInput(
        projectionPhase = ProjectionLifecycle.RunningPhaseName,
        haltReason = HaltCause.NoneName,
        conwipMaxInFlightItems = 20L,
        conwipMaxInFlightBytes = 1000L,
        woTotalRegisteredItems = 10L,
        woUnscannedItems = 2L,
        woScannedItems = 8L,
        woDispatchedItems = 6L,
        woBusinessRejectedItems = 2L,
        woCompletedItems = 2L,
        woFailedItems = 1L,
        woUncertainItems = 1L,
        woInFlightItems = 1L,
        woPendingBreakpointItems = 1L,
        woTotalRegisteredAmountMinor = 1000L,
        woUnscannedAmountMinor = 200L,
        woScannedAmountMinor = 800L,
        woDispatchedAmountMinor = 600L,
        woBusinessRejectedAmountMinor = 200L,
        woCompletedAmountMinor = 200L,
        woFailedAmountMinor = 100L,
        woUncertainAmountMinor = 100L,
        woInFlightAmountMinor = 100L,
        woPendingBreakpointAmountMinor = 100L,
        woActiveWipBytes = 400L,
        lotTotalItems = 10L,
        lotLiveBranchItems = 6L,
        lotTerminalBranchItems = 4L,
        lotTotalAmountMinor = 1000L,
        lotLiveBranchAmountMinor = 600L,
        lotTerminalBranchAmountMinor = 400L,
        areaMaxItems = 20L,
        areaMaxBytes = 500L,
        areaAllocatedItems = 10L,
        areaQueuedItems = 10L,
        areaInFlightItems = 0L,
        areaUsedBytes = 300L
      )
    )
    assert(InvariantValidator.findFirstBreach(clean).isEmpty)

    // I-4: empty queuedBatches while queuedItems == 10L MUST fail I-4!
    val area = clean.areas(ReadSideProjectionContractTckHarness.SeedAreaId)
    val i4EmptyBatches = clean.copy(areas = clean.areas.updated(area.areaId, area.copy(queuedBatches = Vector.empty)))
    assert(
      InvariantValidator.findFirstBreach(i4EmptyBatches).map(_.invariantCode) == Some(ReadSideConstants.InvariantI4)
    )

    // I-1 / I-2 / I-3 negative counters MUST fail even when algebraic sums balance!
    val wo = clean.workOrders(ReadSideProjectionContractTckHarness.SeedWorkOrderId)
    val negUnscanned = clean.copy(workOrders =
      clean.workOrders.updated(
        wo.workOrderId,
        wo.copy(scannedItems = 15L, unscannedItems = -5L, dispatchedItems = 13L, completedItems = 9L)
      )
    )
    assert(InvariantValidator.findFirstBreach(negUnscanned).map(_.invariantCode) == Some(ReadSideConstants.InvariantI1))

    val negInFlight = clean.copy(workOrders =
      clean.workOrders.updated(wo.workOrderId, wo.copy(inFlightItems = -5L, completedItems = 8L))
    )
    assert(InvariantValidator.findFirstBreach(negInFlight).map(_.invariantCode) == Some(ReadSideConstants.InvariantI1))

    val negBytes =
      clean.copy(workOrders = clean.workOrders.updated(wo.workOrderId, wo.copy(conwipActiveWipBytes = -1L)))
    assert(InvariantValidator.findFirstBreach(negBytes).map(_.invariantCode) == Some(ReadSideConstants.InvariantI2))

    val negAreaQueued = clean.copy(areas =
      clean.areas.updated(area.areaId, area.copy(queuedItems = -5L, inFlightItems = 15L, allocatedItems = 10L))
    )
    assert(
      InvariantValidator.findFirstBreach(negAreaQueued).map(_.invariantCode) == Some(ReadSideConstants.InvariantI3)
    )

    // Wired I-5: HostAuthoritativeGenerationUpdated(area=2) + PrepareRequested(startGen.area=5) -> I-5 FATAL_HALT
    val hAuth = JournalEnvelopeAdapter.fromEquipmentHostEvent(
      1L,
      "h-i5",
      1L,
      AreaIdVal,
      EqId,
      WoId.value,
      EquipmentHostEvent.HostAuthoritativeGenerationUpdated(RotationScope.AreaScope(AreaIdVal), 2L, BaseTs + 1L)
    )
    val hPrepBadGen = JournalEnvelopeAdapter.fromEquipmentHostEvent(
      2L,
      "h-i5",
      2L,
      AreaIdVal,
      EqId,
      WoId.value,
      EquipmentHostEvent.PrepareRequested(
        EqId,
        AreaIdVal,
        EabId,
        WoId,
        LotIdVal,
        PbId,
        NodeA,
        1L,
        1L,
        TokenGenerations(1L, 1L, 1L, 5L),
        SamplePayload,
        BaseTs + 2L
      )
    )
    val seededHostBase = ReadSideFold.seedAreaCapacity(
      ReadSideProjectionState(),
      AreaIdVal,
      Capacity.create(100L, 16384L, 50L, 10).fold(e => fail(s"$e"), identity),
      BaseTs
    )
    val sI5 = Vector(hAuth, hPrepBadGen).foldLeft(seededHostBase)(foldMustSucceed(_, _))
    assert(InvariantValidator.findFirstBreach(sI5).map(_.invariantCode) == Some(ReadSideConstants.InvariantI5))

    // Wired I-7: Legal late explicit FeedbackSettled(FeedbackId("fb-late-explicit"), Succeeded) after DECISION_POINT_TIMEOUT
    // MUST NOT trigger false-positive I-7; synthesized default-success (blank feedbackId or fromDecisionTimeout=true) MUST halt I-7.
    val i7Init = JournalEnvelopeAdapter.fromLotEvent(
      1L,
      "lot-i7",
      1L,
      WoId,
      OrigLotId,
      LotEvent
        .LotInitialized(OrigLotId, LotIdVal, WoId, 5L, 500L, NodeA, ExecTok, SampleToken, 65536L, 128, BaseTs + 1L)
    )
    val i7Disp = JournalEnvelopeAdapter.fromLotEvent(
      2L,
      "lot-i7",
      2L,
      WoId,
      OrigLotId,
      LotEvent.ProcessBatchDispatched(PbId, NodeA, ExecTok, 5L, 500L, isDecisionPoint = true, true, BaseTs + 2L)
    )
    val dtHold = LotHoldEntry(
      HoldId("h-dt"),
      ReasonCode(ReadSideConstants.DecisionPointTimeoutReasonCode),
      SampleAttribution,
      BaseTs + 3L,
      isDecisionTimeoutHold = true
    )
    val i7Held = JournalEnvelopeAdapter.fromLotEvent(
      3L,
      "lot-i7",
      3L,
      WoId,
      OrigLotId,
      LotEvent.LotHeld(dtHold, marksDecisionTimedOut = true, BaseTs + 3L)
    )
    val sI7BeforeSettle = Vector(i7Init, i7Disp, i7Held).foldLeft(ReadSideProjectionState())(foldMustSucceed(_, _))

    val i7LegalLateExplicit = JournalEnvelopeAdapter.fromLotEvent(
      4L,
      "lot-i7",
      4L,
      WoId,
      OrigLotId,
      LotEvent.FeedbackSettled(
        FeedbackId("fb-late-explicit"),
        Some(PbId),
        NodeA,
        SettlementClass.Succeeded,
        5L,
        500L,
        fromManualDisposition = false,
        clearsDecisionTracking = true,
        closesLotTerminal = false,
        BaseTs + 4L
      )
    )
    val sI7Legal = foldMustSucceed(sI7BeforeSettle, i7LegalLateExplicit)
    assert(InvariantValidator.findFirstBreach(sI7Legal) == None)

    val i7DefaultNoFeedbackId = JournalEnvelopeAdapter.fromLotEvent(
      4L,
      "lot-i7",
      4L,
      WoId,
      OrigLotId,
      LotEvent.FeedbackSettled(
        FeedbackId(""),
        Some(PbId),
        NodeA,
        SettlementClass.Succeeded,
        5L,
        500L,
        fromManualDisposition = false,
        clearsDecisionTracking = true,
        closesLotTerminal = false,
        BaseTs + 4L
      )
    )
    val sI7Blank = foldMustSucceed(sI7BeforeSettle, i7DefaultNoFeedbackId)
    assert(InvariantValidator.findFirstBreach(sI7Blank).map(_.invariantCode) == Some(ReadSideConstants.InvariantI7))

    val i7BlankAfterTimeout = JournalEnvelopeAdapter.fromLotEvent(
      4L,
      "lot-i7",
      4L,
      WoId,
      OrigLotId,
      LotEvent.FeedbackSettled(
        FeedbackId(" "),
        Some(PbId),
        NodeA,
        SettlementClass.Succeeded,
        5L,
        500L,
        fromManualDisposition = false,
        clearsDecisionTracking = true,
        closesLotTerminal = false,
        BaseTs + 4L,
        isTerminalSettlement = true
      )
    )
    val sI7Flag = foldMustSucceed(sI7BeforeSettle, i7BlankAfterTimeout)
    assert(InvariantValidator.findFirstBreach(sI7Flag).map(_.invariantCode) == Some(ReadSideConstants.InvariantI7))

    // Wired I-3: FeedbackAck NEVER changes occupancyPhase (remains Occupied while pendingOutboxCount decrements)
    val hPrepOk = JournalEnvelopeAdapter.fromEquipmentHostEvent(
      1L,
      "h-i3",
      1L,
      AreaIdVal,
      EqId,
      WoId.value,
      EquipmentHostEvent.PrepareRequested(
        EqId,
        AreaIdVal,
        EabId,
        WoId,
        LotIdVal,
        PbId,
        NodeA,
        1L,
        1L,
        TokenGenerations(0L, 0L, 0L, 0L),
        SamplePayload,
        BaseTs + 1L
      )
    )
    val hCompletedOk = JournalEnvelopeAdapter.fromEquipmentHostEvent(
      2L,
      "h-i3",
      2L,
      AreaIdVal,
      EqId,
      WoId.value,
      EquipmentHostEvent.ProcessingCompletedRecorded(
        EqId,
        AreaIdVal,
        EabId,
        1L,
        2L,
        feedbackEnvelope("fb-i3", HostCompletionKind.TerminalReport, BaseTs + 2L),
        BaseTs + 2L
      )
    )
    val cleanAck = JournalEnvelopeAdapter.fromEquipmentHostEvent(
      3L,
      "h-i3",
      3L,
      AreaIdVal,
      EqId,
      WoId.value,
      EquipmentHostEvent.FeedbackAcked(PbId, FeedbackId("fb-i3"), BaseTs + 3L)
    )
    val sI3Ack = Vector(hPrepOk, hCompletedOk, cleanAck).foldLeft(seededHostBase)(foldMustSucceed(_, _))
    assert(
      sI3Ack.areas(AreaIdVal).units.find(_.equipmentId == EqId).map(_.occupancyPhase) == Some(
        ReadSideConstants.OccStoppedAwaitingUnload
      )
    )
    assert(sI3Ack.areas(AreaIdVal).units.find(_.equipmentId == EqId).map(_.pendingOutboxCount) == Some(0))
    assert(InvariantValidator.findFirstBreach(sI3Ack).isEmpty)
  }

  test(
    "Deterministic-seed stateful axiom property test (R-17): exact I-1..I-10 conservation holds at every single step"
  ) {
    val rng = new scala.util.Random(20260409L)
    val cap = Capacity
      .create(maxItems = 500L, maxBytes = 100000L, maxBatchItems = 50L, maxConcurrentBatches = 20)
      .fold(e => fail(s"$e"), identity)
    val limit = WorkOrderConwipLimit.create(200L, Some(50000L)).fold(e => fail(s"$e"), identity)

    val initState0 = ReadSideFold.seedAreaCapacity(ReadSideProjectionState(), AreaIdVal, cap, BaseTs)
    val woTotalItems = 120L
    val woTotalAmt = 12000L
    val actEnv = JournalEnvelopeAdapter.fromWorkOrderEvent(
      1L,
      "wo-prop",
      1L,
      WoId,
      WorkOrderEvent.WorkOrderActivated(
        ActivationKey("ak-prop"),
        WoId,
        "fp-prop",
        None,
        limit,
        Some(woTotalItems),
        Some(woTotalAmt),
        BaseTs + 1L
      )
    )
    val lotInitEnv = JournalEnvelopeAdapter.fromLotEvent(
      2L,
      "lot-prop",
      1L,
      WoId,
      OrigLotId,
      LotEvent.LotInitialized(
        OrigLotId,
        LotIdVal,
        WoId,
        woTotalItems,
        woTotalAmt,
        NodeA,
        ExecTok,
        SampleToken,
        65536L,
        128,
        BaseTs + 2L
      )
    )
    var state = Vector(actEnv, lotInitEnv).foldLeft(initState0)(foldMustSucceed(_, _))
    var gSeq = 2L
    var woSeq = 1L
    var lotSeq = 1L
    var areaSeq = 0L
    var unscannedRem = woTotalItems
    var pbCounter = 0
    var activePbs = Vector.empty[(ProcessBatchId, Long, Long, Long)]
    var queuedAreaPbs = Vector.empty[(ProcessBatchId, Long, Long)]
    var inFlightAreaEabs = Vector.empty[(EquipmentAreaBatchId, Long, Long)]

    def assertAllAxioms(st: ReadSideProjectionState, step: Int): Unit = {
      assert(InvariantValidator.findFirstBreach(st).isEmpty, s"Invariant breached at step $step")
      assert(
        InvariantValidator.validate(st, InvariantCheckWitness.Clean, BaseTs + gSeq) ==
          ProjectionOutcome.SucceededEmpty(st)
      )
      val wo = st.workOrders(WoId)
      assert(wo.totalRegisteredItems == wo.unscannedItems + wo.scannedItems)
      assert(wo.scannedItems == wo.dispatchedItems + wo.businessRejectedItems)
      assert(wo.conservationDeltaItems == 0L)
      assert(wo.totalRegisteredAmountMinor == wo.unscannedAmountMinor + wo.scannedAmountMinor)
      assert(wo.scannedAmountMinor == wo.dispatchedAmountMinor + wo.businessRejectedAmountMinor)
      assert(wo.conservationDeltaAmountMinor == 0L)

      val lot = st.lots(OrigLotId)
      val conserved =
        st.branches.values.filter(b => b.originalLotId == OrigLotId && b.countsTowardConservation).toVector
      assert(conserved.map(_.itemCount).sum == lot.totalItems)
      assert(conserved.map(_.amountMinor).sum == lot.totalAmountMinor)

      val area = st.areas(AreaIdVal)
      assert(area.allocatedItems == area.queuedItems + area.inFlightItems)
      assert(area.queuedBatches.map(_.itemCount).sum == area.queuedItems)
    }

    assertAllAxioms(state, 0)

    (1 to 80).foreach { step =>
      val ts = BaseTs + 100L + step.toLong
      val choice = rng.nextInt(5)
      if (choice == 0 && unscannedRem >= 2L) {
        val qty = 1L + rng.nextInt(math.min(4, unscannedRem.toInt)).toLong
        val amt = qty * 100L
        val bytes = qty * 32L
        pbCounter += 1
        val pb = ProcessBatchId(s"pb-prop-$pbCounter")
        unscannedRem -= qty
        gSeq += 1L; woSeq += 1L
        val e1 = JournalEnvelopeAdapter.fromWorkOrderEvent(
          gSeq,
          "wo-prop",
          woSeq,
          WoId,
          WorkOrderEvent.FeederCursorAdvanced(
            ReadSideConstants.OutcomeDispatched,
            FeederBlockedBy.None,
            FeederCursor(s"k-$step", step.toLong),
            Some(pb),
            None,
            qty,
            amt,
            bytes,
            None,
            ts
          )
        )
        gSeq += 1L; lotSeq += 1L
        val e2 = JournalEnvelopeAdapter.fromLotEvent(
          gSeq,
          "lot-prop",
          lotSeq,
          WoId,
          OrigLotId,
          LotEvent.ProcessBatchDispatched(pb, NodeA, ExecTok, qty, amt, false, true, ts)
        )
        gSeq += 1L; areaSeq += 1L
        val e3 = JournalEnvelopeAdapter.fromEquipmentManagerEvent(
          gSeq,
          "area-prop",
          areaSeq,
          AreaIdVal,
          WoId.value,
          EquipmentManagerEvent.AreaBatchRegistered(
            ManagerQueuedEntry(pb, WoId, LotIdVal, OrigLotId, qty, amt, bytes, GroupKey("g-prop"), ts)
          )
        )
        state = Vector(e1, e2, e3).foldLeft(state)(foldMustSucceed(_, _))
        activePbs = activePbs :+ (pb, qty, amt, bytes)
        queuedAreaPbs = queuedAreaPbs :+ (pb, qty, bytes)
      } else if (choice == 1 && activePbs.nonEmpty) {
        val (pb, qty, amt, bytes) = activePbs.head
        activePbs = activePbs.tail
        val isFail = rng.nextBoolean()
        val cls = if (isFail) SettlementClass.Failed else SettlementClass.Succeeded
        gSeq += 1L; lotSeq += 1L
        val e1 = JournalEnvelopeAdapter.fromLotEvent(
          gSeq,
          "lot-prop",
          lotSeq,
          WoId,
          OrigLotId,
          LotEvent.FeedbackSettled(
            FeedbackId(s"fb-prop-$step"),
            Some(pb),
            NodeA,
            cls,
            qty,
            amt,
            false,
            false,
            false,
            ts
          )
        )
        gSeq += 1L; woSeq += 1L
        val e2 = JournalEnvelopeAdapter.fromWorkOrderEvent(
          gSeq,
          "wo-prop",
          woSeq,
          WoId,
          WorkOrderEvent.WorkOrderConwipUpdated(
            deltaInFlightItems = -qty,
            deltaUncertainHeldItems = 0L,
            deltaPendingBreakpointItems = 0L,
            deltaCompletedItems = if (isFail) 0L else qty,
            deltaFailedItems = if (isFail) qty else 0L,
            deltaInFlightAmountMinor = -amt,
            deltaUncertainHeldAmountMinor = 0L,
            deltaPendingBreakpointAmountMinor = 0L,
            deltaCompletedAmountMinor = if (isFail) 0L else amt,
            deltaFailedAmountMinor = if (isFail) amt else 0L,
            deltaActiveWipBytes = -bytes,
            nextFeederBlockedBy = FeederBlockedBy.None,
            atMillis = ts
          )
        )
        state = Vector(e1, e2).foldLeft(state)(foldMustSucceed(_, _))
      } else if (choice == 2 && queuedAreaPbs.nonEmpty) {
        val (pb, qty, bytes) = queuedAreaPbs.head
        queuedAreaPbs = queuedAreaPbs.tail
        val eab = EquipmentAreaBatchId(s"eab-prop-$step")
        gSeq += 1L; areaSeq += 1L
        val e = JournalEnvelopeAdapter.fromEquipmentManagerEvent(
          gSeq,
          "area-prop",
          areaSeq,
          AreaIdVal,
          WoId.value,
          EquipmentManagerEvent.AreaBatchPulled(eab, pb, WoId, LotIdVal, qty, bytes, Some(EqId), ts)
        )
        state = foldMustSucceed(state, e)
        inFlightAreaEabs = inFlightAreaEabs :+ (eab, qty, bytes)
      } else if (choice == 3 && inFlightAreaEabs.nonEmpty) {
        val (eab, qty, bytes) = inFlightAreaEabs.head
        inFlightAreaEabs = inFlightAreaEabs.tail
        gSeq += 1L; areaSeq += 1L
        val e = JournalEnvelopeAdapter.fromEquipmentManagerEvent(
          gSeq,
          "area-prop",
          areaSeq,
          AreaIdVal,
          WoId.value,
          EquipmentManagerEvent.AreaCapacityReleased(eab, qty, bytes, reconciledUnstarted = false, ts)
        )
        state = foldMustSucceed(state, e)
      } else if (choice == 4 && queuedAreaPbs.nonEmpty) {
        val (pb, qty, bytes) = queuedAreaPbs.head
        queuedAreaPbs = queuedAreaPbs.tail
        gSeq += 1L; areaSeq += 1L
        val e = JournalEnvelopeAdapter.fromEquipmentManagerEvent(
          gSeq,
          "area-prop",
          areaSeq,
          AreaIdVal,
          WoId.value,
          EquipmentManagerEvent.AreaBatchUnregistered(pb, qty, bytes, ts)
        )
        state = foldMustSucceed(state, e)
      }
      assertAllAxioms(state, step)
    }
  }

  test(
    "Adversarial Regression 1 (AreaGenerationSynced scope dispatch): AreaGenerationSynced tracks per-(areaId, scope) monotonicity without mutating ControlPlaneView, while regression triggers I-5"
  ) {
    def areaSyncEnv(gSeq: Long, aggSeq: Long, scope: RotationScope, gen: Long): ProjectionEnvelope =
      JournalEnvelopeAdapter.fromEquipmentManagerEvent(
        gSeq,
        s"area-${AreaIdVal.value}",
        aggSeq,
        AreaIdVal,
        WoId.value,
        EquipmentManagerEvent.AreaGenerationSynced(
          UpdateAuthoritativeGeneration(
            scope = scope,
            newGeneration = gen,
            proof = SampleProof,
            issuedAt = Instant.ofEpochMilli(BaseTs + gSeq),
            proofExpiresAt = None
          ),
          Vector(EqId),
          BaseTs + gSeq
        )
      )

    val s1 = foldMustSucceed(ReadSideProjectionState(), areaSyncEnv(1L, 1L, RotationScope.AreaScope(AreaIdVal), 5L))
    assert(s1.controlPlane.areaGenerations.isEmpty)
    assert(
      s1.invariantWitness.areaSyncedGenByScope.get(AreaIdVal).flatMap(_.get(s"area:${AreaIdVal.value}")) == Some(5L)
    )
    assert(InvariantValidator.findFirstBreach(s1).isEmpty)

    // SystemScope rotation to 2L when areaGeneration is 5L MUST NOT regress or mutate ControlPlaneView!
    val s2 = foldMustSucceed(s1, areaSyncEnv(2L, 2L, RotationScope.SystemScope, 2L))
    assert(s2.controlPlane.areaGenerations.isEmpty)
    assert(s2.controlPlane.systemGeneration == 0L)
    assert(s2.invariantWitness.areaSyncedGenByScope.get(AreaIdVal).flatMap(_.get("system")) == Some(2L))
    assert(InvariantValidator.findFirstBreach(s2).isEmpty)

    // WorkOrderScope rotation to 3L and SystemScope rotation to 10L track independently per-(areaId, scope)
    val s3 = foldMustSucceed(s2, areaSyncEnv(3L, 3L, RotationScope.WorkOrderScope(WoId), 3L))
    val s4 = foldMustSucceed(s3, areaSyncEnv(4L, 4L, RotationScope.SystemScope, 10L))
    assert(s4.controlPlane.systemGeneration == 0L)
    assert(s4.controlPlane.workOrderGenerations.isEmpty)
    assert(s4.invariantWitness.areaSyncedGenByScope.get(AreaIdVal).flatMap(_.get(s"wo:${WoId.value}")) == Some(3L))
    assert(s4.invariantWitness.areaSyncedGenByScope.get(AreaIdVal).flatMap(_.get("system")) == Some(10L))
    assert(InvariantValidator.findFirstBreach(s4).isEmpty)

    // Regressing SystemScope on the same area (10L -> 9L) MUST trigger I-5 FATAL_HALT
    val sRegressed = foldMustSucceed(s4, areaSyncEnv(5L, 5L, RotationScope.SystemScope, 9L))
    assert(InvariantValidator.findFirstBreach(sRegressed).map(_.invariantCode) == Some(ReadSideConstants.InvariantI5))
  }

  test(
    "Adversarial Regression 2 (I-5 fail-closed): PrepareRequested with startGen > 0 before any HostAuthoritativeGenerationUpdated triggers I-5 FATAL_HALT"
  ) {
    val prepUnauth = JournalEnvelopeAdapter.fromEquipmentHostEvent(
      1L,
      "host-unauth",
      1L,
      AreaIdVal,
      EqId,
      WoId.value,
      EquipmentHostEvent.PrepareRequested(
        EqId,
        AreaIdVal,
        EabId,
        WoId,
        LotIdVal,
        PbId,
        NodeA,
        1L,
        1L,
        TokenGenerations(5L, 5L, 5L, 5L),
        SamplePayload,
        BaseTs + 1L
      )
    )
    val seededI5Base = ReadSideFold.seedAreaCapacity(
      ReadSideProjectionState(),
      AreaIdVal,
      Capacity.create(100L, 16384L, 50L, 10).fold(e => fail(s"$e"), identity),
      BaseTs
    )
    val s = foldMustSucceed(seededI5Base, prepUnauth)
    assert(InvariantValidator.findFirstBreach(s).map(_.invariantCode) == Some(ReadSideConstants.InvariantI5))
  }

  test(
    "Adversarial Regression 3 (deterministic capacity-aware branch settlement): split lot partial settlement never drives a smaller branch negative"
  ) {
    val initEnv = JournalEnvelopeAdapter.fromLotEvent(
      1L,
      "lot-split",
      1L,
      WoId,
      OrigLotId,
      LotEvent
        .LotInitialized(OrigLotId, LotIdVal, WoId, 10L, 1000L, NodeA, ExecTok, SampleToken, 65536L, 128, BaseTs + 1L)
    )
    val splitEnv = JournalEnvelopeAdapter.fromLotEvent(
      2L,
      "lot-split",
      2L,
      WoId,
      OrigLotId,
      LotEvent.LotSplit(
        BranchId(s"br-${OrigLotId.value}-root"),
        Vector(BranchId("br-c1"), BranchId("br-c2")),
        ForkId("fk-split"),
        10L,
        1000L,
        countsTowardConservation = true,
        1L,
        BaseTs + 2L
      )
    )
    val d1 = JournalEnvelopeAdapter.fromLotEvent(
      3L,
      "lot-split",
      3L,
      WoId,
      OrigLotId,
      LotEvent.ProcessBatchDispatched(PbId, NodeA, ExecTok, 3L, 300L, false, true, BaseTs + 3L)
    )
    val s1 = JournalEnvelopeAdapter.fromLotEvent(
      4L,
      "lot-split",
      4L,
      WoId,
      OrigLotId,
      LotEvent
        .FeedbackSettled(
          FeedbackId("fb-s1"),
          Some(PbId),
          NodeA,
          SettlementClass.Succeeded,
          3L,
          300L,
          false,
          false,
          false,
          BaseTs + 4L
        )
    )
    val d2 = JournalEnvelopeAdapter.fromLotEvent(
      5L,
      "lot-split",
      5L,
      WoId,
      OrigLotId,
      LotEvent.ProcessBatchDispatched(PbId2, NodeA, ExecTok, 5L, 500L, false, true, BaseTs + 5L)
    )
    val s2 = JournalEnvelopeAdapter.fromLotEvent(
      6L,
      "lot-split",
      6L,
      WoId,
      OrigLotId,
      LotEvent
        .FeedbackSettled(
          FeedbackId("fb-s2"),
          Some(PbId2),
          NodeA,
          SettlementClass.Succeeded,
          5L,
          500L,
          false,
          false,
          false,
          BaseTs + 6L
        )
    )
    val finalState =
      Vector(initEnv, splitEnv, d1, s1, d2, s2).foldLeft(ReadSideProjectionState())(foldMustSucceed(_, _))
    assert(finalState.branches.values.forall(b => b.itemCount >= 0L && b.amountMinor >= 0L))
    assert(finalState.branches(BranchId("br-c1")).itemCount == 2L)
    assert(finalState.branches(BranchId("br-c2")).status == ReadSideConstants.BranchStatusCompleted)
    assert(finalState.branches(BranchId("br-c2")).itemCount == 5L)
    assert(InvariantValidator.findFirstBreach(finalState).isEmpty)
  }

  test(
    "Adversarial Regression 4 (IngestEnvelope fail-closed validation): cross-aggregate mismatch, payload ID mismatch, negative side-branch quantities, stored flag conflicts, and missing sub-entry targets"
  ) {
    // 1. Cross-aggregate aggregateType vs eventType mismatch & payload ID mismatch
    val crossAggEnv = ProjectionEnvelope(
      1L,
      "wo-1",
      1L,
      WoId.value,
      AggregateKind.WorkOrder,
      WoId.value,
      1,
      BaseTs + 1L,
      None,
      None,
      JournalEventPayload.Lot(
        WoId,
        OrigLotId,
        LotEvent.LotInitialized(
          OrigLotId,
          LotIdVal,
          WoId,
          10L,
          1000L,
          NodeA,
          ExecTok,
          SampleToken,
          65536L,
          64,
          BaseTs + 1L
        )
      )
    )
    assert(
      ReadSideFold.ingestEnvelope(ReadSideProjectionState(), crossAggEnv) == ProjectionOutcome.Rejected(
        CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionInvalidEnvelopeIdentity)
      )
    )

    val payloadIdMismatchEnv = ProjectionEnvelope(
      1L,
      "wo-1",
      1L,
      WoId.value,
      AggregateKind.WorkOrder,
      WoId.value,
      1,
      BaseTs + 1L,
      None,
      None,
      JournalEventPayload.WorkOrder(
        WoId,
        WorkOrderEvent.WorkOrderActivated(
          ActivationKey("ak-1"),
          WorkOrderId("wo-other"),
          "fp-1",
          None,
          WorkOrderConwipLimit.create(10L, None).fold(e => fail(s"$e"), identity),
          Some(10L),
          Some(1000L),
          BaseTs + 1L
        )
      )
    )
    assert(
      ReadSideFold.ingestEnvelope(ReadSideProjectionState(), payloadIdMismatchEnv) == ProjectionOutcome.Rejected(
        CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionInvalidEnvelopeIdentity)
      )
    )

    val hostMissingAreaEnv = JournalEnvelopeAdapter.fromEquipmentHostEvent(
      1L,
      "host-1",
      1L,
      AreaId(""),
      EqId,
      WoId.value,
      EquipmentHostEvent.PassivationRecorded(
        EqId,
        AreaId(""),
        RejectDisposition.Harmless,
        "OK",
        keptAlive = false,
        BaseTs + 1L
      )
    )
    assert(
      ReadSideFold.ingestEnvelope(ReadSideProjectionState(), hostMissingAreaEnv) == ProjectionOutcome.Rejected(
        CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionInvalidEnvelopeIdentity)
      )
    )

    // Seed valid Lot & Area for negative-quantity, flag-conflict, and missing sub-entry checks
    val initLot = JournalEnvelopeAdapter.fromLotEvent(
      1L,
      "lot-r4",
      1L,
      WoId,
      OrigLotId,
      LotEvent
        .LotInitialized(OrigLotId, LotIdVal, WoId, 10L, 1000L, NodeA, ExecTok, SampleToken, 65536L, 128, BaseTs + 1L)
    )
    val initArea = JournalEnvelopeAdapter.fromEquipmentManagerEvent(
      2L,
      "area-r4",
      1L,
      AreaIdVal,
      WoId.value,
      EquipmentManagerEvent.AreaBatchRegistered(
        ManagerQueuedEntry(PbId, WoId, LotIdVal, OrigLotId, 5L, 500L, 128L, GroupKey("g1"), BaseTs + 2L)
      )
    )
    val sSeed = Vector(initLot, initArea).foldLeft(ReadSideProjectionState())(foldMustSucceed(_, _))

    // 2. Negative payload quantities on side branches & rework loops
    val negPayloads: Vector[(ProjectionEnvelope, String)] = Vector(
      (
        JournalEnvelopeAdapter.fromLotEvent(
          3L,
          "lot-r4",
          2L,
          WoId,
          OrigLotId,
          LotEvent.ProcessBatchDispatched(
            ProcessBatchId("pb-neg"),
            NodeA,
            ExecTok,
            5L,
            -500L,
            isDecisionPoint = false,
            countsTowardConservation = false,
            BaseTs + 3L
          )
        ),
        ReadSideRejectCodes.ProjectionNegativeAmount
      ),
      (
        JournalEnvelopeAdapter.fromLotEvent(
          3L,
          "lot-r4",
          2L,
          WoId,
          OrigLotId,
          LotEvent.LotSplit(
            BranchId(s"br-${OrigLotId.value}-root"),
            Vector(BranchId("br-neg")),
            ForkId("fk-1"),
            -5L,
            500L,
            countsTowardConservation = false,
            1L,
            BaseTs + 3L
          )
        ),
        ReadSideRejectCodes.ProjectionNegativeItems
      ),
      (
        JournalEnvelopeAdapter.fromLotEvent(
          3L,
          "lot-r4",
          2L,
          WoId,
          OrigLotId,
          LotEvent.BreakpointDispatchParked(
            LotPendingDispatch(
              HoldId("h-neg"),
              Set.empty,
              Vector.empty,
              NodeA,
              NodeB,
              ExecTok,
              -5L,
              500L,
              None,
              None,
              countsTowardConservation = false,
              BaseTs + 3L
            ),
            Vector.empty,
            disarmsStepToNextOutcome = false,
            fromUncertainRework = false,
            BaseTs + 3L
          )
        ),
        ReadSideRejectCodes.ProjectionNegativeItems
      ),
      (
        JournalEnvelopeAdapter.fromLotEvent(
          3L,
          "lot-r4",
          2L,
          WoId,
          OrigLotId,
          LotEvent.LotReworkLooped(NodeB, NodeA, 1, 5L, -500L, BaseTs + 3L)
        ),
        ReadSideRejectCodes.ProjectionNegativeAmount
      )
    )
    negPayloads.foreach { case (env, expected) =>
      assert(
        ReadSideFold.ingestEnvelope(sSeed, env) == ProjectionOutcome.Rejected(CoreRejectCodes.harmless(expected))
      )
    }

    // 3. Stored-vs-event flag conflict on LotBreakpointDispositionApplied (both true->false and false->true)
    val parkTrue = JournalEnvelopeAdapter.fromLotEvent(
      3L,
      "lot-r4",
      2L,
      WoId,
      OrigLotId,
      LotEvent.BreakpointDispatchParked(
        LotPendingDispatch(
          HoldId("h-true"),
          Set.empty,
          Vector.empty,
          NodeA,
          NodeB,
          ExecTok,
          10L,
          1000L,
          None,
          None,
          countsTowardConservation = true,
          BaseTs + 3L
        ),
        Vector.empty,
        disarmsStepToNextOutcome = false,
        fromUncertainRework = false,
        BaseTs + 3L
      )
    )
    val sParkedTrue = foldMustSucceed(sSeed, parkTrue)
    val badDispFalse = JournalEnvelopeAdapter.fromLotEvent(
      4L,
      "lot-r4",
      3L,
      WoId,
      OrigLotId,
      LotEvent.BreakpointDispositionApplied(
        HoldId("h-true"),
        Vector(HoldId("h-true")),
        countsTowardConservation = false,
        isTerminalOutcome = true,
        itemCount = 10L,
        amountMinor = 1000L,
        closesLotTerminal = false,
        attribution = SampleBpAttribution,
        appliedAtMillis = BaseTs + 4L
      )
    )
    assert(
      ReadSideFold.ingestEnvelope(sParkedTrue, badDispFalse) == ProjectionOutcome.Rejected(
        CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionStoredFlagConflict)
      )
    )

    // 4. Missing sub-entry targets rejected fail-closed
    val missingSubEntries: Vector[ProjectionEnvelope] = Vector(
      JournalEnvelopeAdapter.fromLotEvent(
        3L,
        "lot-r4",
        2L,
        WoId,
        OrigLotId,
        LotEvent.LotHoldReleased(
          HoldId("h-does-not-exist"),
          isBreakpointRelease = false,
          armStepToNextOutcome = false,
          closesLotTerminal = false,
          BaseTs + 3L
        )
      ),
      JournalEnvelopeAdapter.fromLotEvent(
        3L,
        "lot-r4",
        2L,
        WoId,
        OrigLotId,
        LotEvent.BreakpointDispositionApplied(
          HoldId("h-does-not-exist"),
          Vector.empty,
          countsTowardConservation = true,
          isTerminalOutcome = true,
          1L,
          100L,
          closesLotTerminal = false,
          SampleBpAttribution,
          BaseTs + 3L
        )
      ),
      JournalEnvelopeAdapter.fromLotEvent(
        3L,
        "lot-r4",
        2L,
        WoId,
        OrigLotId,
        LotEvent.BreakpointDispatchReleased(Vector(HoldId("h-does-not-exist")), 1L, 100L, BaseTs + 3L)
      ),
      JournalEnvelopeAdapter.fromLotEvent(
        3L,
        "lot-r4",
        2L,
        WoId,
        OrigLotId,
        LotEvent.LotSplit(
          BranchId(""),
          Vector(BranchId("br-c")),
          ForkId("fk-1"),
          1L,
          100L,
          countsTowardConservation = true,
          1L,
          BaseTs + 3L
        )
      ),
      JournalEnvelopeAdapter.fromLotEvent(
        3L,
        "lot-r4",
        2L,
        WoId,
        OrigLotId,
        LotEvent
          .LotJoined(Vector(BranchId("br-missing")), BranchId("br-t"), 1L, 100L, closesLotTerminal = false, BaseTs + 3L)
      ),
      JournalEnvelopeAdapter.fromEquipmentManagerEvent(
        3L,
        "area-r4",
        2L,
        AreaIdVal,
        WoId.value,
        EquipmentManagerEvent.AreaBatchUnregistered(ProcessBatchId("pb-missing"), 1L, 16L, BaseTs + 3L)
      ),
      JournalEnvelopeAdapter.fromEquipmentManagerEvent(
        3L,
        "area-r4",
        2L,
        AreaIdVal,
        WoId.value,
        EquipmentManagerEvent
          .AreaBatchPulled(EabId, ProcessBatchId("pb-missing"), WoId, LotIdVal, 1L, 16L, None, BaseTs + 3L)
      ),
      JournalEnvelopeAdapter.fromEquipmentManagerEvent(
        3L,
        "area-r4",
        2L,
        AreaIdVal,
        WoId.value,
        EquipmentManagerEvent.AreaGroupingLoaded(
          EquipmentAreaBatchId("eab-x"),
          Vector(ProcessBatchId("pb-missing")),
          Vector(WoId),
          Vector(LotIdVal),
          GroupKey("g"),
          1L,
          16L,
          None,
          BaseTs + 3L
        )
      )
    )
    missingSubEntries.foreach { env =>
      assert(
        ReadSideFold.ingestEnvelope(sSeed, env) == ProjectionOutcome.Rejected(
          CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionTargetEntryNotFound)
        )
      )
    }
  }

  test(
    "Adversarial Regression 5 (Lot I-1/Must-Fix 4, Host I-8 fail-closed, CP ExcludedAreaRejoined I-5)"
  ) {
    // 1. Orphaned Lot inFlightItems when activeProcessBatches is empty -> I-1; zero-item activeProcessBatch -> I-4
    val initLot = JournalEnvelopeAdapter.fromLotEvent(
      1L,
      "lot-r5",
      1L,
      WoId,
      OrigLotId,
      LotEvent
        .LotInitialized(OrigLotId, LotIdVal, WoId, 10L, 1000L, NodeA, ExecTok, SampleToken, 65536L, 128, BaseTs + 1L)
    )
    val disp6 = JournalEnvelopeAdapter.fromLotEvent(
      2L,
      "lot-r5",
      2L,
      WoId,
      OrigLotId,
      LotEvent.ProcessBatchDispatched(PbId, NodeA, ExecTok, 6L, 600L, false, true, BaseTs + 2L)
    )
    val partialSettle2 = JournalEnvelopeAdapter.fromLotEvent(
      3L,
      "lot-r5",
      3L,
      WoId,
      OrigLotId,
      LotEvent
        .FeedbackSettled(
          FeedbackId("fb-orphan"),
          Some(PbId),
          NodeA,
          SettlementClass.Succeeded,
          2L,
          200L,
          false,
          false,
          false,
          BaseTs + 3L
        )
    )
    val sDispatched = Vector(initLot, disp6).foldLeft(ReadSideProjectionState())(foldMustSucceed(_, _))
    assert(
      ReadSideFold.ingestEnvelope(sDispatched, partialSettle2) ==
        ProjectionOutcome.Rejected(CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionStoredFlagConflict))
    )
    val sOrphan = sDispatched.copy(
      lots = sDispatched.lots.updated(
        OrigLotId,
        sDispatched.lots(OrigLotId).copy(activeProcessBatches = Vector.empty)
      )
    )
    assert(InvariantValidator.findFirstBreach(sOrphan).map(_.invariantCode) == Some(ReadSideConstants.InvariantI1))

    val sLotBase = foldMustSucceed(ReadSideProjectionState(), initLot)
    val lotWithZeroPb = sLotBase
      .lots(OrigLotId)
      .copy(
        activeProcessBatches = Vector(ProcessBatchRow(PbId, NodeA, None, 0L, 0L, ExecTok, false, true))
      )
    val sZeroPb = sLotBase.copy(lots = sLotBase.lots.updated(OrigLotId, lotWithZeroPb))
    assert(InvariantValidator.findFirstBreach(sZeroPb).map(_.invariantCode) == Some(ReadSideConstants.InvariantI4))

    // 2. Host I-8: MaterialDeparted without prior PrepareRequested anchor, Passivation while Occupied, PostConditioningCompleted while Occupied
    val seededHostState = ReadSideFold.seedAreaCapacity(
      ReadSideProjectionState(),
      AreaIdVal,
      Capacity.create(100L, 16384L, 50L, 10).fold(e => fail(s"$e"), identity),
      BaseTs
    )
    val passivateFirst = JournalEnvelopeAdapter.fromEquipmentHostEvent(
      1L,
      "host-r5",
      1L,
      AreaIdVal,
      EqId,
      WoId.value,
      EquipmentHostEvent.PassivationRecorded(EqId, AreaIdVal, RejectDisposition.Harmless, "OK", false, BaseTs + 1L)
    )
    val departedNoAnchor = JournalEnvelopeAdapter.fromEquipmentHostEvent(
      2L,
      "host-r5",
      2L,
      AreaIdVal,
      EqId,
      WoId.value,
      EquipmentHostEvent.MaterialDepartedRecorded(EqId, AreaIdVal, EabId, 1L, false, BaseTs + 2L)
    )
    val sNoAnchor =
      Vector(passivateFirst, departedNoAnchor).foldLeft(seededHostState)(foldMustSucceed(_, _))
    assert(InvariantValidator.findFirstBreach(sNoAnchor).map(_.invariantCode) == Some(ReadSideConstants.InvariantI8))

    val prepZeroGen = JournalEnvelopeAdapter.fromEquipmentHostEvent(
      1L,
      "host-r5b",
      1L,
      AreaIdVal,
      EqId,
      WoId.value,
      EquipmentHostEvent.PrepareRequested(
        EqId,
        AreaIdVal,
        EabId,
        WoId,
        LotIdVal,
        PbId,
        NodeA,
        1L,
        1L,
        TokenGenerations(0L, 0L, 0L, 0L),
        SamplePayload,
        BaseTs + 1L
      )
    )
    val passivateWhileBusy = JournalEnvelopeAdapter.fromEquipmentHostEvent(
      2L,
      "host-r5b",
      2L,
      AreaIdVal,
      EqId,
      WoId.value,
      EquipmentHostEvent.PassivationRecorded(EqId, AreaIdVal, RejectDisposition.Harmless, "BAD", false, BaseTs + 2L)
    )
    val sBusyPassivate =
      Vector(prepZeroGen, passivateWhileBusy).foldLeft(seededHostState)(foldMustSucceed(_, _))
    assert(
      InvariantValidator.findFirstBreach(sBusyPassivate).map(_.invariantCode) == Some(ReadSideConstants.InvariantI8)
    )

    val postCondWhileOccupied = JournalEnvelopeAdapter.fromEquipmentHostEvent(
      2L,
      "host-r5b",
      2L,
      AreaIdVal,
      EqId,
      WoId.value,
      EquipmentHostEvent.PostConditioningCompletedRecorded(EqId, AreaIdVal, EabId, 1L, BaseTs + 2L)
    )
    val sBadPostCond =
      Vector(prepZeroGen, postCondWhileOccupied).foldLeft(seededHostState)(foldMustSucceed(_, _))
    assert(InvariantValidator.findFirstBreach(sBadPostCond).map(_.invariantCode) == Some(ReadSideConstants.InvariantI8))

    // 3. CP ExcludedAreaRejoined regression on syncedAreaGen or syncedSystemGen -> I-5
    val commitSys5 = JournalEnvelopeAdapter.fromControlPlaneEvent(
      1L,
      s"cp-$CpId",
      1L,
      CpId,
      ControlPlaneEvent.RotationCommitted(RotationScope.SystemScope, 5L, Set(AreaIdVal), BaseTs + 1L)
    )
    val rejoinSysRegress = JournalEnvelopeAdapter.fromControlPlaneEvent(
      2L,
      s"cp-$CpId",
      2L,
      CpId,
      ControlPlaneEvent.ExcludedAreaRejoined(AreaIdVal, syncedSystemGen = 4L, syncedAreaGen = 2L, BaseTs + 2L)
    )
    val sRejoinBad = Vector(commitSys5, rejoinSysRegress).foldLeft(ReadSideProjectionState())(foldMustSucceed(_, _))
    assert(InvariantValidator.findFirstBreach(sRejoinBad).map(_.invariantCode) == Some(ReadSideConstants.InvariantI5))
  }

  test(
    "Adversarial Regression 6 & 7: foldAreaDelta collision-free batch IDs, unbounded WorkOrderActivated(None), Lagging->CaughtUp on empty catchUp, and fail-closed truncated shadow rebuild"
  ) {
    // 1. foldAreaDelta produces unique ProcessBatchId even when timeline is pruned back to same size
    val seededArea = ReadSideProjectionContractTckHarness.buildState(
      ReadSideProjectionContractTckHarness.SeedStateInput(
        projectionPhase = ProjectionLifecycle.RunningPhaseName,
        haltReason = HaltCause.NoneName,
        areaMaxItems = 100L,
        areaMaxBytes = 4096L
      )
    )
    val foldAreaCmd = FoldReadTableCommand(
      tableKind = FoldTableKind.EquipmentAreaView,
      targetId = ReadSideProjectionContractTckHarness.SeedAreaId.value,
      expectedIdentity = ReadSideProjectionContractTckHarness.SeedAreaId.value,
      targetEntryExists = true,
      storedFlagMatches = true,
      countsTowardConservation = true,
      deltaItems = 3L,
      deltaAmountMinor = 0L,
      deltaBytes = 64L,
      zeroItemProcessBatch = false,
      lotIdMutatedOnGrouping = false,
      occurredAtMillis = BaseTs + 10L,
      workOrderId = Some(ReadSideProjectionContractTckHarness.SeedWorkOrderId),
      lotId = Some(ReadSideProjectionContractTckHarness.SeedLotId)
    )
    val a1 = ReadSideFold.foldReadTable(seededArea, foldAreaCmd) match {
      case ProjectionOutcome.SucceededEmpty(next) => next
      case other => fail(s"Expected SucceededEmpty, got $other")
    }
    // Simulate timeline pruning shrinking timelineEntryCount back to 0 before second fold at same ms
    val prunedState = a1.copy(timeline = Vector.empty)
    val a2 = ReadSideFold.foldReadTable(prunedState, foldAreaCmd) match {
      case ProjectionOutcome.SucceededEmpty(next) => next
      case other => fail(s"Expected SucceededEmpty, got $other")
    }
    val batches = a2.areas(ReadSideProjectionContractTckHarness.SeedAreaId).queuedBatches
    assert(batches.size == 2)
    assert(batches.map(_.processBatchId).toSet.size == 2)
    assert(batches.forall(_.workOrderId == ReadSideProjectionContractTckHarness.SeedWorkOrderId))
    assert(batches.forall(_.lotId == ReadSideProjectionContractTckHarness.SeedLotId))

    // 2. WorkOrderActivated with totalRegisteredItems = None & totalRegisteredAmountMinor = None folds cleanly without I-1 false halt
    val unboundedLimit = WorkOrderConwipLimit.create(50L, Some(10000L)).fold(e => fail(s"$e"), identity)
    val woActNone = JournalEnvelopeAdapter.fromWorkOrderEvent(
      1L,
      "wo-open",
      1L,
      WoId,
      WorkOrderEvent.WorkOrderActivated(
        ActivationKey("ak-open"),
        WoId,
        "fp-open",
        None,
        unboundedLimit,
        totalRegisteredItems = None,
        totalRegisteredAmountMinor = None,
        BaseTs + 1L
      )
    )
    val woDisp = JournalEnvelopeAdapter.fromWorkOrderEvent(
      2L,
      "wo-open",
      2L,
      WoId,
      WorkOrderEvent.FeederCursorAdvanced(
        ReadSideConstants.OutcomeDispatched,
        FeederBlockedBy.None,
        FeederCursor("k-1", 1L),
        Some(PbId),
        None,
        5L,
        500L,
        128L,
        None,
        BaseTs + 2L
      )
    )
    val woRej = JournalEnvelopeAdapter.fromWorkOrderEvent(
      3L,
      "wo-open",
      3L,
      WoId,
      WorkOrderEvent.FeederCursorAdvanced(
        ReadSideConstants.OutcomeBusinessRejected,
        FeederBlockedBy.None,
        FeederCursor("k-2", 2L),
        None,
        Some("bad-item"),
        2L,
        200L,
        0L,
        Some(CoreRejectCodes.harmless("BAD_ITEM")),
        BaseTs + 3L
      )
    )
    val sOpen = Vector(woActNone, woDisp, woRej).foldLeft(ReadSideProjectionState())(foldMustSucceed(_, _))
    val woOpenView = sOpen.workOrders(WoId)
    assert(!woOpenView.totalRegisteredItemsKnown)
    assert(!woOpenView.totalRegisteredAmountKnown)
    assert(woOpenView.totalRegisteredItems == 7L)
    assert(woOpenView.unscannedItems == 0L)
    assert(woOpenView.scannedItems == 7L)
    assert(woOpenView.dispatchedItems == 5L)
    assert(woOpenView.businessRejectedItems == 2L)
    assert(woOpenView.totalRegisteredAmountMinor == 700L)
    assert(InvariantValidator.findFirstBreach(sOpen).isEmpty)

    // 3. Runner catchUpOnce transitions Lagging -> CaughtUp when headSeq <= lastGlobalSeq, and replayAllSingleSlot fails closed on truncated tail
    val tmpDir: Path = Files.createTempDirectory("monarch-runner-trunc-")
    val settings = ReadSideProjectionSettings.create(30, 10, 5000, 50).fold(e => fail(s"$e"), identity)
    val store = openH2Store(tmpDir, settings)
    try {
      assert(store.saveState(ReadSideProjectionState(journalCursor = JournalCursorStatus.Lagging)) == Right(()))
      val emptyCaughtUpSource = new JournalEnvelopeAdapter(
        readAfter = (_, _) => Right(Vector.empty),
        readHead = () => Right(0L)
      )
      val runner1 = new ReadSideProjectionRunner(store, emptyCaughtUpSource, settings)
      val caught = runner1.catchUpOnce(BaseTs + 10L).fold(e => fail(s"$e"), identity)
      assert(caught.journalCursor == JournalCursorStatus.CaughtUp)

      // Truncated journal: headGlobalSeq() == 5L, but pollAfter(0L, 10) returns empty -> rebuild MUST fail closed
      val truncatedSource = new JournalEnvelopeAdapter(
        readAfter = (_, _) => Right(Vector.empty),
        readHead = () => Right(5L)
      )
      val runner2 = new ReadSideProjectionRunner(store, truncatedSource, settings)
      val res = runner2.executeSingleSlotRebuild("op-sre", "truncated-test", BaseTs + 20L)
      assert(res == Left(CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionReplayVerificationFailed)))
      assert(store.loadState().map(_.lifecycle) == Right(ProjectionLifecycle.Running))
    } finally {
      store.close()
    }
  }

  test("ReadSideViews derived metrics, enum parsers, and Lot I-1 total/terminal/pendingBreakpoint bounds") {
    // Cover SplitMergeEdgeKind.parse, HaltCause.parseOptional, AggregateKind.parse, TimelineLane.parse, FoldTableKind.parse
    assert(SplitMergeEdgeKind.parse(SplitMergeEdgeKind.SplitName) == Some(SplitMergeEdgeKind.Split))
    assert(SplitMergeEdgeKind.parse(SplitMergeEdgeKind.JoinName) == Some(SplitMergeEdgeKind.Join))
    assert(SplitMergeEdgeKind.parse(SplitMergeEdgeKind.JoinWaitName) == Some(SplitMergeEdgeKind.JoinWait))
    assert(SplitMergeEdgeKind.parse(SplitMergeEdgeKind.ReworkLoopName) == Some(SplitMergeEdgeKind.ReworkLoop))
    assert(SplitMergeEdgeKind.parse(SplitMergeEdgeKind.GroupingLoadName) == Some(SplitMergeEdgeKind.GroupingLoad))
    assert(SplitMergeEdgeKind.parse("InvalidKind").isEmpty)
    assert(HaltCause.parseOptional(HaltCause.NoneName) == Some(None))
    assert(HaltCause.parseOptional(HaltCause.UnknownEventTypeName) == Some(Some(HaltCause.UnknownEventType)))
    assert(HaltCause.parseOptional(HaltCause.SequenceGapName) == Some(Some(HaltCause.SequenceGap)))
    assert(HaltCause.parseOptional(HaltCause.InvariantViolationName) == Some(Some(HaltCause.InvariantViolation)))
    assert(HaltCause.parseOptional("BogusCause").isEmpty)
    assert(AggregateKind.parse("BogusAggregate").isEmpty)
    assert(TimelineLane.parse("BOGUS_LANE").isEmpty)
    assert(FoldTableKind.parse("BogusTable").isEmpty)

    // Cover WorkOrderView.conwipUtilizationPct, EquipmentAreaView.waitRatePct / alertUnits, LotView.isRunnable, RotationBarrierDto.pendingAreas, maxAggregateSeq
    val base = ReadSideProjectionContractTckHarness.buildState(
      ReadSideProjectionContractTckHarness.SeedStateInput(
        projectionPhase = ProjectionLifecycle.RunningPhaseName,
        haltReason = HaltCause.NoneName,
        lastAggregateSeq = 9L,
        conwipMaxInFlightItems = 10L,
        woTotalRegisteredItems = 10L,
        woScannedItems = 10L,
        woDispatchedItems = 10L,
        woCompletedItems = 5L,
        woInFlightItems = 5L,
        areaMaxItems = 20L,
        areaMaxBytes = 1000L,
        areaAllocatedItems = 10L,
        areaQueuedItems = 4L,
        areaInFlightItems = 6L
      )
    )
    assert(base.maxAggregateSeq == 9L)
    val wo = base.workOrders(ReadSideProjectionContractTckHarness.SeedWorkOrderId)
    assert(wo.conwipUtilizationPct == 50)
    assert(wo.copy(conwipMaxInFlightItems = 0L).conwipUtilizationPct == 0)
    val area = base.areas(ReadSideProjectionContractTckHarness.SeedAreaId)
    assert(area.waitRatePct == 40)
    assert(area.copy(allocatedItems = 0L, queuedItems = 0L, inFlightItems = 0L).waitRatePct == 0)
    val alertUnit = EquipmentUnitRow(
      EqId,
      area.areaId,
      ReadSideConstants.ExecRunning,
      ReadSideConstants.OccOccupied,
      Some(EabId),
      1L,
      1L,
      None,
      heartbeatLost = true,
      Some("hb"),
      verificationRequired = false,
      None,
      keepAliveAlert = false,
      0,
      None
    )
    assert(area.copy(units = Vector(alertUnit)).alertUnits == 1)
    assert(base.lots(ReadSideProjectionContractTckHarness.SeedOriginalLotId).isRunnable)
    val barrier = RotationBarrierDto(
      "system",
      2L,
      Set(AreaId("a1"), AreaId("a2")),
      Set(AreaId("a1")),
      ReadSideConstants.BarrierPhaseActive,
      BaseTs,
      None,
      None,
      "op",
      "r"
    )
    assert(barrier.pendingAreas == Set(AreaId("a2")))

    // Cover Lot I-1 pendingBreakpoint mismatch, accounted > total, and terminal lot with active/mismatched totals
    val lot =
      base.lots(ReadSideProjectionContractTckHarness.SeedOriginalLotId).copy(totalItems = 10L, totalAmountMinor = 1000L)
    val stBpMismatch = base.copy(lots = base.lots.updated(lot.originalLotId, lot.copy(pendingBreakpointItems = 3L)))
    assert(InvariantValidator.findFirstBreach(stBpMismatch).map(_.invariantCode) == Some(ReadSideConstants.InvariantI1))
    val stOverAccounted = base.copy(lots = base.lots.updated(lot.originalLotId, lot.copy(completedItems = 11L)))
    assert(
      InvariantValidator.findFirstBreach(stOverAccounted).map(_.invariantCode) == Some(ReadSideConstants.InvariantI1)
    )
    val stTermMismatch = base.copy(lots =
      base.lots.updated(
        lot.originalLotId,
        lot.copy(lotPhase = ReadSideConstants.PhaseTerminal, completedItems = 5L, completedAmountMinor = 500L)
      )
    )
    assert(
      InvariantValidator.findFirstBreach(stTermMismatch).map(_.invariantCode) == Some(ReadSideConstants.InvariantI1)
    )
  }

  test(
    "Adversarial Defect 1 (C-10 deferred park): empty breakpointHolds & associatedHoldIds fabricate zero phantom holds and preserve isRunnable after bizHold release"
  ) {
    val initEnv = JournalEnvelopeAdapter.fromLotEvent(
      1L,
      "lot-c10",
      1L,
      WoId,
      OrigLotId,
      LotEvent
        .LotInitialized(OrigLotId, LotIdVal, WoId, 10L, 1000L, NodeA, ExecTok, SampleToken, 65536L, 128, BaseTs + 1L)
    )
    val bizHold = LotHoldEntry(HoldId("h-biz-c10"), ReasonCode("RISK_REVIEW"), SampleAttribution, BaseTs + 2L)
    val heldEnv = JournalEnvelopeAdapter.fromLotEvent(
      2L,
      "lot-c10",
      2L,
      WoId,
      OrigLotId,
      LotEvent.LotHeld(bizHold, marksDecisionTimedOut = false, BaseTs + 2L)
    )
    val deferredPending = LotPendingDispatch(
      primaryHoldId = HoldId("deferred-c10-1"),
      associatedHoldIds = Set.empty,
      ruleIds = Vector.empty,
      sourceNode = NodeA,
      targetNode = NodeB,
      executionTokenId = ExecTok,
      itemCount = 10L,
      amountMinor = 1000L,
      sourceProcessBatchId = Some(PbId),
      sourceFeedbackId = Some(FeedbackId("fb-c10-1")),
      countsTowardConservation = true,
      parkedAtMillis = BaseTs + 3L,
      isDecisionPoint = false
    )
    val deferredParkEnv = JournalEnvelopeAdapter.fromLotEvent(
      3L,
      "lot-c10",
      3L,
      WoId,
      OrigLotId,
      LotEvent.BreakpointDispatchParked(
        deferredPending,
        breakpointHolds = Vector.empty,
        disarmsStepToNextOutcome = false,
        fromUncertainRework = false,
        BaseTs + 3L
      )
    )
    val sParked = Vector(initEnv, heldEnv, deferredParkEnv).foldLeft(ReadSideProjectionState())(foldMustSucceed(_, _))
    val lotParked = sParked.lots(OrigLotId)
    assert(lotParked.activeHolds.map(_.holdId) == Vector(bizHold.holdId))
    assert(lotParked.pendingBreakpoints.size == 1)
    assert(lotParked.pendingBreakpoints.head.associatedHoldIds.isEmpty)
    assert(!lotParked.isRunnable)

    val releaseBizEnv = JournalEnvelopeAdapter.fromLotEvent(
      4L,
      "lot-c10",
      4L,
      WoId,
      OrigLotId,
      LotEvent.LotHoldReleased(
        bizHold.holdId,
        isBreakpointRelease = false,
        armStepToNextOutcome = false,
        closesLotTerminal = false,
        BaseTs + 4L
      )
    )
    val drainEnv = JournalEnvelopeAdapter.fromLotEvent(
      5L,
      "lot-c10",
      5L,
      WoId,
      OrigLotId,
      LotEvent.BreakpointDispatchReleased(Vector(deferredPending.primaryHoldId), 10L, 1000L, BaseTs + 5L)
    )
    val dispNextEnv = JournalEnvelopeAdapter.fromLotEvent(
      6L,
      "lot-c10",
      6L,
      WoId,
      OrigLotId,
      LotEvent.ProcessBatchDispatched(PbId, NodeB, ExecTok, 10L, 1000L, false, true, BaseTs + 6L)
    )
    val sResumed = Vector(releaseBizEnv, drainEnv, dispNextEnv).foldLeft(sParked)(foldMustSucceed(_, _))
    val lotResumed = sResumed.lots(OrigLotId)
    assert(lotResumed.activeHolds.isEmpty)
    assert(lotResumed.isRunnable)
    assert(lotResumed.pendingBreakpoints.isEmpty)
    assert(lotResumed.inFlightItems == 10L)
    assert(InvariantValidator.findFirstBreach(sResumed).isEmpty)
  }

  test(
    "Adversarial Defect 2 (non-terminal Failed/Uncertain hops): FeedbackSettled(isTerminalSettlement=false) never double-counts failedItems or uncertainItems"
  ) {
    val initEnv = JournalEnvelopeAdapter.fromLotEvent(
      1L,
      "lot-nt",
      1L,
      WoId,
      OrigLotId,
      LotEvent
        .LotInitialized(OrigLotId, LotIdVal, WoId, 10L, 1000L, NodeA, ExecTok, SampleToken, 65536L, 128, BaseTs + 1L)
    )
    val disp1 = JournalEnvelopeAdapter.fromLotEvent(
      2L,
      "lot-nt",
      2L,
      WoId,
      OrigLotId,
      LotEvent.ProcessBatchDispatched(PbId, NodeA, ExecTok, 10L, 1000L, false, true, BaseTs + 2L)
    )
    val settleFailNonTerm = JournalEnvelopeAdapter.fromLotEvent(
      3L,
      "lot-nt",
      3L,
      WoId,
      OrigLotId,
      LotEvent.FeedbackSettled(
        FeedbackId("fb-nt-fail"),
        Some(PbId),
        NodeA,
        SettlementClass.Failed,
        10L,
        1000L,
        fromManualDisposition = false,
        clearsDecisionTracking = false,
        closesLotTerminal = false,
        BaseTs + 3L,
        isTerminalSettlement = false
      )
    )
    val disp2 = JournalEnvelopeAdapter.fromLotEvent(
      4L,
      "lot-nt",
      4L,
      WoId,
      OrigLotId,
      LotEvent.ProcessBatchDispatched(PbId2, NodeB, ExecTok, 10L, 1000L, false, true, BaseTs + 4L)
    )
    val settleUncNonTerm = JournalEnvelopeAdapter.fromLotEvent(
      5L,
      "lot-nt",
      5L,
      WoId,
      OrigLotId,
      LotEvent.FeedbackSettled(
        FeedbackId("fb-nt-unc"),
        Some(PbId2),
        NodeB,
        SettlementClass.Uncertain,
        10L,
        1000L,
        fromManualDisposition = false,
        clearsDecisionTracking = false,
        closesLotTerminal = false,
        BaseTs + 5L,
        isTerminalSettlement = false
      )
    )
    val disp3 = JournalEnvelopeAdapter.fromLotEvent(
      6L,
      "lot-nt",
      6L,
      WoId,
      OrigLotId,
      LotEvent.ProcessBatchDispatched(ProcessBatchId("pb-nt-3"), NodeB, ExecTok, 10L, 1000L, false, true, BaseTs + 6L)
    )
    val sAfter = Vector(initEnv, disp1, settleFailNonTerm, disp2, settleUncNonTerm, disp3)
      .foldLeft(ReadSideProjectionState())(foldMustSucceed(_, _))
    val lot = sAfter.lots(OrigLotId)
    assert(lot.failedItems == 0L)
    assert(lot.failedAmountMinor == 0L)
    assert(lot.uncertainItems == 0L)
    assert(lot.uncertainAmountMinor == 0L)
    assert(lot.inFlightItems == 10L)
    assert(lot.inFlightAmountMinor == 1000L)
    assert(lot.historySummary(NodeA).totalFailedItems == 10L)
    assert(lot.historySummary(NodeB).totalUncertainItems == 10L)
    assert(InvariantValidator.findFirstBreach(sAfter).isEmpty)
  }

  test(
    "Adversarial Defect 3 (I-1 terminal Lot closure): catches zero-accounted terminal lots, unresolved uncertainItems/amounts, and orphaned non-conservation side branches"
  ) {
    val cleanBase = ReadSideProjectionContractTckHarness.buildState(
      ReadSideProjectionContractTckHarness.SeedStateInput(
        projectionPhase = ProjectionLifecycle.RunningPhaseName,
        haltReason = HaltCause.NoneName,
        lotTotalItems = 10L,
        lotLiveBranchItems = 0L,
        lotTerminalBranchItems = 10L,
        lotTotalAmountMinor = 1000L,
        lotLiveBranchAmountMinor = 0L,
        lotTerminalBranchAmountMinor = 1000L
      )
    )
    val origId = ReadSideProjectionContractTckHarness.SeedOriginalLotId
    val termLotBase = cleanBase
      .lots(origId)
      .copy(
        lotPhase = ReadSideConstants.PhaseTerminal,
        completedItems = 10L,
        completedAmountMinor = 1000L
      )
    assert(
      InvariantValidator
        .findFirstBreach(cleanBase.copy(lots = cleanBase.lots.updated(origId, termLotBase)))
        .isEmpty
    )

    // 1. Zero-accounted terminal lot (100% lost items) -> I-1 breach
    val zeroAccounted = termLotBase.copy(completedItems = 0L, completedAmountMinor = 0L)
    assert(
      InvariantValidator
        .findFirstBreach(cleanBase.copy(lots = cleanBase.lots.updated(origId, zeroAccounted)))
        .map(_.invariantCode) == Some(ReadSideConstants.InvariantI1)
    )

    // 2. Unresolved uncertainItems on Terminal lot -> I-1 breach
    val unresolvedUncertain = termLotBase.copy(
      completedItems = 0L,
      completedAmountMinor = 0L,
      uncertainItems = 10L,
      uncertainAmountMinor = 1000L
    )
    assert(
      InvariantValidator
        .findFirstBreach(cleanBase.copy(lots = cleanBase.lots.updated(origId, unresolvedUncertain)))
        .map(_.invariantCode) == Some(ReadSideConstants.InvariantI1)
    )

    // 3. Orphaned conserved batch in activeProcessBatches -> I-1 breach (matches LotState.inFlightBatches 1:1;
    //    non-conservation Fork side-branch drains are not tracked in LotState.inFlightBatches, verified in Regression 18)
    val conservedPb = ProcessBatchRow(
      ProcessBatchId("pb-conserved-orphan"),
      NodeA,
      None,
      4L,
      400L,
      ExecTok,
      isDecisionPoint = false,
      countsTowardConservation = true
    )
    val orphanConservedPbLot = termLotBase.copy(activeProcessBatches = Vector(conservedPb))
    assert(
      InvariantValidator
        .findFirstBreach(cleanBase.copy(lots = cleanBase.lots.updated(origId, orphanConservedPbLot)))
        .map(_.invariantCode) == Some(ReadSideConstants.InvariantI1)
    )

    // 4. Orphaned non-conservation side branch in pendingBreakpoints -> I-1 breach (R-18)
    val sideBp = PendingBreakpointRow(
      HoldId("h-side-orphan"),
      Vector.empty,
      Vector.empty,
      NodeA,
      NodeB,
      4L,
      400L,
      countsTowardConservation = false,
      BaseTs,
      ReadSideConstants.EscalationNormal
    )
    val orphanSideBpLot = termLotBase.copy(pendingBreakpoints = Vector(sideBp))
    assert(
      InvariantValidator
        .findFirstBreach(cleanBase.copy(lots = cleanBase.lots.updated(origId, orphanSideBpLot)))
        .map(_.invariantCode) == Some(ReadSideConstants.InvariantI1)
    )
  }

  test(
    "Adversarial Defect 4 (Blue-Green rebuild I-3 preservation & zero invented area defaults): rebuild preserves seeded area capacities and fails closed on unrepaired I-3 breach"
  ) {
    // Part A: Unseeded area (no seedAreaCapacity) MUST NOT invent Long.MaxValue -> fails closed on I-3
    val unseededReg = JournalEnvelopeAdapter.fromEquipmentManagerEvent(
      1L,
      "area-unseeded",
      1L,
      AreaIdVal,
      WoId.value,
      EquipmentManagerEvent.AreaBatchRegistered(
        ManagerQueuedEntry(PbId, WoId, LotIdVal, OrigLotId, 5L, 500L, 128L, GroupKey("gk"), BaseTs + 1L)
      )
    )
    val sUnseeded = foldMustSucceed(ReadSideProjectionState(), unseededReg)
    assert(sUnseeded.areas(AreaIdVal).maxItems == 0L)
    assert(sUnseeded.areas(AreaIdVal).maxBytes == 0L)
    assert(InvariantValidator.findFirstBreach(sUnseeded).map(_.invariantCode) == Some(ReadSideConstants.InvariantI3))

    // Part B: Seeded area capacity maxItems=10, maxBytes=1024; breach with 15 items halts live projection,
    // and executeFullBlueGreenRebuild MUST fail closed (NOT wipe caps to Long.MaxValue!) until repaired.
    val tmpDir: Path = Files.createTempDirectory("monarch-runner-i3-rebuild-")
    val settings = ReadSideProjectionSettings.create(30, 10, 5000, 50).fold(e => fail(s"$e"), identity)
    val store = openH2Store(tmpDir, settings)
    try {
      val areaCap = Capacity
        .create(maxItems = 10L, maxBytes = 1024L, maxBatchItems = 10L, maxConcurrentBatches = 4)
        .fold(e => fail(s"$e"), identity)
      val seededInitial = ReadSideFold.seedAreaCapacity(ReadSideProjectionState(), AreaIdVal, areaCap, BaseTs)
      assert(store.saveState(seededInitial) == Right(()))

      val breachEnv = JournalEnvelopeAdapter.fromEquipmentManagerEvent(
        1L,
        "area-cap",
        1L,
        AreaIdVal,
        WoId.value,
        EquipmentManagerEvent.AreaBatchRegistered(
          ManagerQueuedEntry(PbId, WoId, LotIdVal, OrigLotId, 15L, 1500L, 512L, GroupKey("gk"), BaseTs + 1L)
        )
      )
      val validEnv = JournalEnvelopeAdapter.fromEquipmentManagerEvent(
        1L,
        "area-cap",
        1L,
        AreaIdVal,
        WoId.value,
        EquipmentManagerEvent.AreaBatchRegistered(
          ManagerQueuedEntry(PbId, WoId, LotIdVal, OrigLotId, 8L, 800L, 512L, GroupKey("gk"), BaseTs + 1L)
        )
      )
      var feed: Vector[ProjectionEnvelope] = Vector(breachEnv)
      val adapter = new JournalEnvelopeAdapter(
        readAfter = (afterSeq, limit) => Right(feed.filter(_.globalSeq > afterSeq).take(limit)),
        readHead = () => Right(feed.lastOption.map(_.globalSeq).getOrElse(0L))
      )
      val runner = new ReadSideProjectionRunner(store, adapter, settings)

      // Live catch-up halts fail-closed on I-3
      val halted = runner.catchUpOnce(BaseTs + 10L).fold(e => fail(s"$e"), identity)
      assert(halted.lifecycle == ProjectionLifecycle.Halted(HaltCause.InvariantViolation))
      assert(halted.violations.lastOption.map(_.invariantCode) == Some(ReadSideConstants.InvariantI3))

      // Rebuild WITHOUT fixing the breach MUST fail replay verification (capacities preserved, NOT wiped!)
      val blockedRebuild = runner.executeSingleSlotRebuild("op-sre", "unrepaired-i3", BaseTs + 20L)
      assert(
        blockedRebuild == Left(CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionReplayVerificationFailed))
      )
      assert(store.loadState().map(_.lifecycle) == Right(ProjectionLifecycle.Halted(HaltCause.InvariantViolation)))

      // Repair breach to 8 <= 10 items and rebuild -> succeeds with exact seeded capacities preserved
      feed = Vector(validEnv)
      val rebuilt =
        runner.executeSingleSlotRebuild("op-sre", "repaired-i3", BaseTs + 30L).fold(e => fail(s"$e"), identity)
      assert(rebuilt.lifecycle == ProjectionLifecycle.Running)
      val rebuiltArea = rebuilt.areas(AreaIdVal)
      assert(rebuiltArea.maxItems == 10L)
      assert(rebuiltArea.maxBytes == 1024L)
      assert(rebuiltArea.maxBatchItems == 10L)
      assert(rebuiltArea.maxConcurrentBatches == 4)
      assert(rebuiltArea.allocatedItems == 8L)

      // Part C: Runner constructed with explicit configuredAreaCapacities enforces capacity on a blank store too
      val tmpDir2: Path = Files.createTempDirectory("monarch-runner-i3-configured-")
      val store2 = openH2Store(tmpDir2, settings)
      try {
        var feed2: Vector[ProjectionEnvelope] = Vector(breachEnv)
        val adapter2 = new JournalEnvelopeAdapter(
          readAfter = (afterSeq, limit) => Right(feed2.filter(_.globalSeq > afterSeq).take(limit)),
          readHead = () => Right(feed2.lastOption.map(_.globalSeq).getOrElse(0L))
        )
        val runner2 = new ReadSideProjectionRunner(
          store2,
          adapter2,
          settings,
          configuredAreaCapacities = Map(AreaIdVal -> areaCap)
        )
        val halted2 = runner2.catchUpOnce(BaseTs + 40L).fold(e => fail(s"$e"), identity)
        assert(halted2.lifecycle == ProjectionLifecycle.Halted(HaltCause.InvariantViolation))
        assert(halted2.violations.lastOption.map(_.invariantCode) == Some(ReadSideConstants.InvariantI3))
        feed2 = Vector(validEnv)
        val rebuilt2 =
          runner2
            .executeSingleSlotRebuild("op-sre", "cfg-cap-rebuild", BaseTs + 50L)
            .fold(e => fail(s"$e"), identity)
        assert(rebuilt2.lifecycle == ProjectionLifecycle.Running)
        assert(rebuilt2.areas(AreaIdVal).maxItems == 10L)
        assert(rebuilt2.areas(AreaIdVal).allocatedItems == 8L)
      } finally {
        store2.close()
      }
    } finally {
      store.close()
    }
  }

  test(
    "Adversarial Defect 5 (EquipmentHost fidelity & I-8 order): enforces Moment 1->2 order, clears keepAliveAlert on VerificationResolved, and propagates transitionEpoch & keepAliveAlert accurately"
  ) {
    val areaCap = Capacity
      .create(maxItems = 100L, maxBytes = 16384L, maxBatchItems = 50L, maxConcurrentBatches = 10)
      .fold(e => fail(s"$e"), identity)
    val base = ReadSideFold.seedAreaCapacity(ReadSideProjectionState(), AreaIdVal, areaCap, BaseTs)

    // 1. MaterialDepartedRecorded arriving while Running+Occupied (skipping Moment 1) -> I-8 FATAL_HALT
    val prep1 = JournalEnvelopeAdapter.fromEquipmentHostEvent(
      1L,
      "h-d5a",
      1L,
      AreaIdVal,
      EqId,
      WoId.value,
      EquipmentHostEvent.PrepareRequested(
        EqId,
        AreaIdVal,
        EabId,
        WoId,
        LotIdVal,
        PbId,
        NodeA,
        1L,
        1L,
        TokenGenerations(0L, 0L, 0L, 0L),
        SamplePayload,
        BaseTs + 1L
      )
    )
    val started1 = JournalEnvelopeAdapter.fromEquipmentHostEvent(
      2L,
      "h-d5a",
      2L,
      AreaIdVal,
      EqId,
      WoId.value,
      EquipmentHostEvent.Started(EabId, 1L, 3L, Some(ExternalTicketRef("tkt-3")), BaseTs + 2L)
    )
    val prematureDepart = JournalEnvelopeAdapter.fromEquipmentHostEvent(
      3L,
      "h-d5a",
      3L,
      AreaIdVal,
      EqId,
      WoId.value,
      EquipmentHostEvent.MaterialDepartedRecorded(
        EqId,
        AreaIdVal,
        EabId,
        1L,
        needsPostConditioning = false,
        BaseTs + 3L
      )
    )
    val sBadDepart = Vector(prep1, started1, prematureDepart).foldLeft(base)(foldMustSucceed(_, _))
    assert(InvariantValidator.findFirstBreach(sBadDepart).map(_.invariantCode) == Some(ReadSideConstants.InvariantI8))

    // 2. ProcessingCompletedRecorded arriving while Available (not Occupied) -> I-8 FATAL_HALT
    val prepRejClean = JournalEnvelopeAdapter.fromEquipmentHostEvent(
      2L,
      "h-d5a",
      2L,
      AreaIdVal,
      EqId,
      WoId.value,
      EquipmentHostEvent.PrepareRejected(
        EabId,
        1L,
        2L,
        CoreRejectCodes.harmless("CFG_ERR"),
        PrepareFailureDisposition.ConfigFixRequired,
        BaseTs + 2L
      )
    )
    val badCompleted = JournalEnvelopeAdapter.fromEquipmentHostEvent(
      3L,
      "h-d5a",
      3L,
      AreaIdVal,
      EqId,
      WoId.value,
      EquipmentHostEvent.ProcessingCompletedRecorded(
        EqId,
        AreaIdVal,
        EabId,
        1L,
        4L,
        feedbackEnvelope("fb-bad-comp", HostCompletionKind.TerminalReport, BaseTs + 3L),
        BaseTs + 3L
      )
    )
    val sBadComp = Vector(prep1, prepRejClean, badCompleted).foldLeft(base)(foldMustSucceed(_, _))
    assert(InvariantValidator.findFirstBreach(sBadComp).map(_.invariantCode) == Some(ReadSideConstants.InvariantI8))

    // 3. Exact keepAliveAlert & transitionEpoch fidelity across all 7 host events + VerificationResolved alert clear
    val seqEvents: Vector[EquipmentHostEvent] = Vector(
      EquipmentHostEvent.PrepareRequested(
        EqId,
        AreaIdVal,
        EabId,
        WoId,
        LotIdVal,
        PbId,
        NodeA,
        1L,
        1L,
        TokenGenerations(0L, 0L, 0L, 0L),
        SamplePayload,
        BaseTs + 1L
      ),
      EquipmentHostEvent.PrepareRejected(
        EabId,
        1L,
        2L,
        CoreRejectCodes.dangerousKeepAlive("PREP_HOLD"),
        PrepareFailureDisposition.HoldForVerification,
        BaseTs + 2L
      ),
      EquipmentHostEvent.VerificationResolved(
        EqId,
        AreaIdVal,
        EabId,
        1L,
        3L,
        VerificationResolution.ConfirmedNotStarted,
        "op-1",
        "verified-not-started",
        BaseTs + 3L,
        None
      ),
      EquipmentHostEvent.PrepareRequested(
        EqId,
        AreaIdVal,
        EabId,
        WoId,
        LotIdVal,
        PbId,
        NodeA,
        2L,
        4L,
        TokenGenerations(0L, 0L, 0L, 0L),
        SamplePayload,
        BaseTs + 4L
      ),
      EquipmentHostEvent.Started(EabId, 2L, 5L, Some(ExternalTicketRef("tkt-5")), BaseTs + 5L),
      EquipmentHostEvent
        .PauseFailed(EabId, 2L, 6L, CoreRejectCodes.harmless("PAUSE_NO_VERIF"), enterVerification = false, BaseTs + 6L),
      EquipmentHostEvent
        .ResumeFailed(EabId, 2L, 7L, CoreRejectCodes.harmless("RES_NO_VERIF"), enterVerification = false, BaseTs + 7L),
      EquipmentHostEvent.GracefulStopFailed(
        EabId,
        2L,
        8L,
        CoreRejectCodes.harmless("GSTOP_SOFT"),
        enterVerification = false,
        BaseTs + 8L
      ),
      EquipmentHostEvent.AbortFailed(EabId, 2L, 9L, CoreRejectCodes.harmless("ABORT_SOFT"), BaseTs + 9L),
      EquipmentHostEvent.StartFailed(
        EabId,
        2L,
        10L,
        CoreRejectCodes.dangerousKeepAlive("START_KEEPALIVE"),
        feedbackEnvelope("fb-sf-10", HostCompletionKind.UncertainFault, BaseTs + 10L),
        BaseTs + 10L
      ),
      EquipmentHostEvent.VerificationResolved(
        EqId,
        AreaIdVal,
        EabId,
        2L,
        11L,
        VerificationResolution.ConfirmedStoppedAwaitingUnload,
        "op-2",
        "confirmed-stopped",
        BaseTs + 11L,
        None
      ),
      EquipmentHostEvent
        .MaterialDepartedRecorded(EqId, AreaIdVal, EabId, 2L, needsPostConditioning = false, BaseTs + 12L),
      EquipmentHostEvent.PrepareRequested(
        EqId,
        AreaIdVal,
        EabId,
        WoId,
        LotIdVal,
        PbId,
        NodeA,
        3L,
        12L,
        TokenGenerations(0L, 0L, 0L, 0L),
        SamplePayload,
        BaseTs + 13L
      ),
      EquipmentHostEvent.ProcessingCompletedRecorded(
        EqId,
        AreaIdVal,
        EabId,
        3L,
        15L,
        feedbackEnvelope("fb-pc-15", HostCompletionKind.TerminalReport, BaseTs + 14L),
        BaseTs + 14L
      ),
      EquipmentHostEvent
        .MaterialDepartedRecorded(EqId, AreaIdVal, EabId, 3L, needsPostConditioning = false, BaseTs + 15L)
    )

    val states = seqEvents.zipWithIndex.scanLeft(base) { case (st, (ev, idx)) =>
      val seq = idx.toLong + 1L
      val env = JournalEnvelopeAdapter.fromEquipmentHostEvent(seq, "h-d5b", seq, AreaIdVal, EqId, WoId.value, ev)
      foldMustSucceed(st, env)
    }
    def unitAt(step: Int): EquipmentUnitRow =
      states(step).areas(AreaIdVal).units.find(_.equipmentId == EqId).getOrElse(fail("missing unit"))

    // Step 2: PrepareRejected(HoldForVerification) sets keepAliveAlert=true & transitionEpoch=2
    assert(unitAt(2).keepAliveAlert)
    assert(unitAt(2).transitionEpoch == 2L)
    // Step 3: VerificationResolved clears keepAliveAlert=false & advances transitionEpoch=3
    assert(!unitAt(3).keepAliveAlert)
    assert(unitAt(3).transitionEpoch == 3L)
    assert(states(3).areas(AreaIdVal).alertUnits == 0)
    // Steps 5..9: Started/PauseFailed/ResumeFailed/GracefulStopFailed(false)/AbortFailed(Harmless) track epoch without false keepAliveAlert
    assert(unitAt(5).transitionEpoch == 5L)
    assert(unitAt(6).transitionEpoch == 6L)
    assert(unitAt(7).transitionEpoch == 7L)
    assert(unitAt(8).transitionEpoch == 8L)
    assert(!unitAt(8).keepAliveAlert)
    assert(unitAt(9).transitionEpoch == 9L)
    assert(!unitAt(9).keepAliveAlert)
    // Step 10: StartFailed(DangerousKeepAlive) raises keepAliveAlert=true & epoch=10
    assert(unitAt(10).keepAliveAlert)
    assert(unitAt(10).transitionEpoch == 10L)
    // Step 11: VerificationResolved clears keepAliveAlert=false & epoch=11
    assert(!unitAt(11).keepAliveAlert)
    assert(unitAt(11).transitionEpoch == 11L)
    assert(states(11).areas(AreaIdVal).alertUnits == 0)
    // Step 14..15: ProcessingCompletedRecorded advances transitionEpoch=15 and clean MaterialDeparted passes I-8
    assert(unitAt(14).transitionEpoch == 15L)
    assert(unitAt(15).executionState == ReadSideConstants.ExecIdle)
    assert(unitAt(15).occupancyPhase == ReadSideConstants.OccAvailable)
    assert(states(15).areas(AreaIdVal).alertUnits == 0)
    assert(InvariantValidator.findFirstBreach(states(15)).isEmpty)
  }

  test(
    "Adversarial Defect 6 (caller-chosen rootBranchId & cross-branch settlement): accepts LotEntity caller rootBranchId, rejects missing post-split branch, and handles cross-branch waterfall settlements without negative underflow"
  ) {
    // Part A: Caller-chosen parentBranchId ("b-root") on first LotSplit works end-to-end
    val initEnv = JournalEnvelopeAdapter.fromLotEvent(
      1L,
      "lot-d6a",
      1L,
      WoId,
      OrigLotId,
      LotEvent
        .LotInitialized(OrigLotId, LotIdVal, WoId, 10L, 1000L, NodeA, ExecTok, SampleToken, 65536L, 128, BaseTs + 1L)
    )
    val splitEnv = JournalEnvelopeAdapter.fromLotEvent(
      2L,
      "lot-d6a",
      2L,
      WoId,
      OrigLotId,
      LotEvent.LotSplit(
        BranchId("b-root"),
        Vector(BranchId("b-1"), BranchId("b-2")),
        ForkId("fk-d6"),
        10L,
        1000L,
        countsTowardConservation = true,
        1L,
        BaseTs + 2L
      )
    )
    val sSplit = Vector(initEnv, splitEnv).foldLeft(ReadSideProjectionState())(foldMustSucceed(_, _))
    assert(sSplit.branches.keySet == Set(BranchId("b-1"), BranchId("b-2")))
    assert(InvariantValidator.findFirstBreach(sSplit).isEmpty)

    // Post-split LotSplit referencing a missing branch MUST reject fail-closed with PROJECTION_TARGET_ENTRY_NOT_FOUND
    val badSplitEnv = JournalEnvelopeAdapter.fromLotEvent(
      3L,
      "lot-d6a",
      3L,
      WoId,
      OrigLotId,
      LotEvent.LotSplit(
        BranchId("br-missing"),
        Vector(BranchId("b-3")),
        ForkId("fk-bad"),
        5L,
        500L,
        countsTowardConservation = true,
        1L,
        BaseTs + 3L
      )
    )
    assert(
      ReadSideFold.ingestEnvelope(sSplit, badSplitEnv) == ProjectionOutcome.Rejected(
        CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionTargetEntryNotFound)
      )
    )

    // Part B: Cross-branch settlement Counterexample A: two (5, 500) branches settling (7, 700) then (3, 300)
    val d7 = JournalEnvelopeAdapter.fromLotEvent(
      3L,
      "lot-d6a",
      3L,
      WoId,
      OrigLotId,
      LotEvent.ProcessBatchDispatched(PbId, NodeA, ExecTok, 7L, 700L, false, true, BaseTs + 3L)
    )
    val set7 = JournalEnvelopeAdapter.fromLotEvent(
      4L,
      "lot-d6a",
      4L,
      WoId,
      OrigLotId,
      LotEvent.FeedbackSettled(
        FeedbackId("fb-d6-7"),
        Some(PbId),
        NodeA,
        SettlementClass.Succeeded,
        7L,
        700L,
        false,
        false,
        false,
        BaseTs + 4L,
        isTerminalSettlement = true
      )
    )
    val d3 = JournalEnvelopeAdapter.fromLotEvent(
      5L,
      "lot-d6a",
      5L,
      WoId,
      OrigLotId,
      LotEvent.ProcessBatchDispatched(PbId2, NodeA, ExecTok, 3L, 300L, false, true, BaseTs + 5L)
    )
    val set3 = JournalEnvelopeAdapter.fromLotEvent(
      6L,
      "lot-d6a",
      6L,
      WoId,
      OrigLotId,
      LotEvent.FeedbackSettled(
        FeedbackId("fb-d6-3"),
        Some(PbId2),
        NodeA,
        SettlementClass.Succeeded,
        3L,
        300L,
        false,
        false,
        true,
        BaseTs + 6L,
        isTerminalSettlement = true
      )
    )
    val sWaterfallA = Vector(d7, set7, d3, set3).foldLeft(sSplit)(foldMustSucceed(_, _))
    assert(sWaterfallA.branches.values.forall(b => b.itemCount >= 0L && b.amountMinor >= 0L))
    assert(InvariantValidator.findFirstBreach(sWaterfallA).isEmpty)

    // Part C: Cross-branch settlement Counterexample B: (5, 200) and (5, 800) settling (5, 600) then (5, 400)
    val sSkewedBranches = sSplit.copy(branches =
      Map(
        BranchId("b-1") -> sSplit.branches(BranchId("b-1")).copy(itemCount = 5L, amountMinor = 200L),
        BranchId("b-2") -> sSplit.branches(BranchId("b-2")).copy(itemCount = 5L, amountMinor = 800L)
      )
    )
    val dSkew1 = JournalEnvelopeAdapter.fromLotEvent(
      3L,
      "lot-d6a",
      3L,
      WoId,
      OrigLotId,
      LotEvent.ProcessBatchDispatched(PbId, NodeA, ExecTok, 5L, 600L, false, true, BaseTs + 3L)
    )
    val setSkew1 = JournalEnvelopeAdapter.fromLotEvent(
      4L,
      "lot-d6a",
      4L,
      WoId,
      OrigLotId,
      LotEvent.FeedbackSettled(
        FeedbackId("fb-skew-1"),
        Some(PbId),
        NodeA,
        SettlementClass.Succeeded,
        5L,
        600L,
        false,
        false,
        false,
        BaseTs + 4L,
        isTerminalSettlement = true
      )
    )
    val dSkew2 = JournalEnvelopeAdapter.fromLotEvent(
      5L,
      "lot-d6a",
      5L,
      WoId,
      OrigLotId,
      LotEvent.ProcessBatchDispatched(PbId2, NodeA, ExecTok, 5L, 400L, false, true, BaseTs + 5L)
    )
    val setSkew2 = JournalEnvelopeAdapter.fromLotEvent(
      6L,
      "lot-d6a",
      6L,
      WoId,
      OrigLotId,
      LotEvent.FeedbackSettled(
        FeedbackId("fb-skew-2"),
        Some(PbId2),
        NodeA,
        SettlementClass.Succeeded,
        5L,
        400L,
        false,
        false,
        true,
        BaseTs + 6L,
        isTerminalSettlement = true
      )
    )
    val sWaterfallB = Vector(dSkew1, setSkew1, dSkew2, setSkew2).foldLeft(sSkewedBranches)(foldMustSucceed(_, _))
    assert(sWaterfallB.branches.values.forall(b => b.itemCount >= 0L && b.amountMinor >= 0L))
    assert(InvariantValidator.findFirstBreach(sWaterfallB).isEmpty)

    // Part D: Non-conserved first LotSplit with caller-chosen "b-root" rebinds synthetic root & keeps I-10 intact
    val sideSplit = JournalEnvelopeAdapter.fromLotEvent(
      2L,
      "lot-d6a",
      2L,
      WoId,
      OrigLotId,
      LotEvent.LotSplit(
        BranchId("b-root"),
        Vector(BranchId("b-side")),
        ForkId("fk-side"),
        4L,
        400L,
        countsTowardConservation = false,
        1L,
        BaseTs + 2L
      )
    )
    val sSideSplit = Vector(initEnv, sideSplit).foldLeft(ReadSideProjectionState())(foldMustSucceed(_, _))
    assert(sSideSplit.branches.keySet == Set(BranchId("b-root"), BranchId("b-side")))
    assert(InvariantValidator.findFirstBreach(sSideSplit).isEmpty)
  }

  test(
    "Adversarial Regression 7 (Defects 2 & 3): empty AreaGroupingLoaded, fail-closed I-4 on queuedBatches, empty identity strings, and enum validation"
  ) {
    val cap = Capacity.create(100L, 16384L, 50L, 10).fold(e => fail(s"$e"), identity)
    val baseArea = ReadSideFold.seedAreaCapacity(ReadSideProjectionState(), AreaIdVal, cap, BaseTs)

    // 1. AreaGroupingLoaded with empty processBatchIds is rejected fail-closed (no vacuous forall bypass)
    val emptyGrouping = JournalEnvelopeAdapter.fromEquipmentManagerEvent(
      1L,
      "area-d2",
      1L,
      AreaIdVal,
      WoId.value,
      EquipmentManagerEvent.AreaGroupingLoaded(
        EquipmentAreaBatchId("eab-empty"),
        Vector.empty,
        Vector(WoId),
        Vector.empty,
        GroupKey("g"),
        0L,
        0L,
        None,
        BaseTs + 1L
      )
    )
    assert(
      ReadSideFold.ingestEnvelope(baseArea, emptyGrouping) == ProjectionOutcome.Rejected(
        CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionTargetEntryNotFound)
      )
    )

    // 2. Fail-closed I-4 when pb exists in queuedBatches (seeded via foldReadTable, absent from pbLotIdMap) with mismatched lotId
    val foldAreaCmd = FoldReadTableCommand(
      tableKind = FoldTableKind.EquipmentAreaView,
      targetId = AreaIdVal.value,
      expectedIdentity = AreaIdVal.value,
      targetEntryExists = true,
      storedFlagMatches = true,
      countsTowardConservation = true,
      deltaItems = 5L,
      deltaAmountMinor = 500L,
      deltaBytes = 128L,
      zeroItemProcessBatch = false,
      lotIdMutatedOnGrouping = false,
      occurredAtMillis = BaseTs + 2L,
      workOrderId = Some(WoId),
      lotId = Some(LotIdVal)
    )
    val afterFoldArea = ReadSideFold.foldReadTable(baseArea, foldAreaCmd) match {
      case ProjectionOutcome.SucceededEmpty(next) => next
      case other => fail(s"Expected SucceededEmpty, got $other")
    }
    val seededPbId = afterFoldArea.areas(AreaIdVal).queuedBatches.head.processBatchId.value
    assert(afterFoldArea.invariantWitness.pbLotIdMap.get(seededPbId) == None)
    val mutatedLotGrouping = JournalEnvelopeAdapter.fromEquipmentManagerEvent(
      1L,
      "area-d2",
      1L,
      AreaIdVal,
      WoId.value,
      EquipmentManagerEvent.AreaGroupingLoaded(
        EquipmentAreaBatchId("eab-mut"),
        Vector(ProcessBatchId(seededPbId)),
        Vector(WoId),
        Vector(LotId("lot-tampered")),
        GroupKey("g"),
        5L,
        128L,
        None,
        BaseTs + 3L
      )
    )
    val afterMutatedGrouping = foldMustSucceed(afterFoldArea, mutatedLotGrouping)
    assert(
      InvariantValidator.findFirstBreach(afterMutatedGrouping).map(_.invariantCode) == Some(
        ReadSideConstants.InvariantI4
      )
    )

    // 3. Explicit empty-string identities in payload are rejected fail-closed
    val emptyIdentityEnvs: Vector[ProjectionEnvelope] = Vector(
      ProjectionEnvelope(
        1L,
        "wo-empty",
        1L,
        WoId.value,
        AggregateKind.WorkOrder,
        WoId.value,
        1,
        BaseTs + 1L,
        None,
        None,
        JournalEventPayload.WorkOrder(
          WorkOrderId(""),
          WorkOrderEvent.WorkOrderActivated(
            ActivationKey("ak-1"),
            WorkOrderId(""),
            "fp-1",
            None,
            WorkOrderConwipLimit.create(10L, None).fold(e => fail(s"$e"), identity),
            None,
            None,
            BaseTs + 1L
          )
        )
      ),
      ProjectionEnvelope(
        1L,
        "lot-empty",
        1L,
        WoId.value,
        AggregateKind.Lot,
        OrigLotId.value,
        1,
        BaseTs + 1L,
        None,
        None,
        JournalEventPayload.Lot(
          WorkOrderId("wo-1"),
          OriginalLotId(""),
          LotEvent.LotInitialized(
            OriginalLotId(""),
            LotIdVal,
            WorkOrderId("wo-1"),
            5L,
            500L,
            NodeA,
            ExecTok,
            SampleToken,
            65536L,
            64,
            BaseTs + 1L
          )
        )
      ),
      ProjectionEnvelope(
        1L,
        "area-empty",
        1L,
        WoId.value,
        AggregateKind.EquipmentManager,
        AreaIdVal.value,
        1,
        BaseTs + 1L,
        None,
        None,
        JournalEventPayload.Area(
          AreaId(""),
          EquipmentManagerEvent.AreaGenerationSynced(
            UpdateAuthoritativeGeneration(RotationScope.SystemScope, 1L, SampleProof),
            Vector.empty,
            BaseTs + 1L
          )
        )
      ),
      ProjectionEnvelope(
        1L,
        "host-empty",
        1L,
        WoId.value,
        AggregateKind.EquipmentHost,
        EqId.value,
        1,
        BaseTs + 1L,
        None,
        None,
        JournalEventPayload.Host(
          AreaIdVal,
          EquipmentId(""),
          EquipmentHostEvent.HostAuthoritativeGenerationUpdated(RotationScope.SystemScope, 1L, BaseTs + 1L)
        )
      )
    )
    emptyIdentityEnvs.foreach { env =>
      assert(
        ReadSideFold.ingestEnvelope(ReadSideProjectionState(), env) == ProjectionOutcome.Rejected(
          CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionInvalidEnvelopeIdentity)
        )
      )
    }

    // 4. Out-of-enum settlementClass, WorkOrder phase/feederBlockedBy, BreakpointWaitEscalated level, and Host resolution fail closed
    val woAct = JournalEnvelopeAdapter.fromWorkOrderEvent(
      1L,
      "wo-d3",
      1L,
      WoId,
      WorkOrderEvent.WorkOrderActivated(
        ActivationKey("ak-d3"),
        WoId,
        "fp-d3",
        None,
        WorkOrderConwipLimit.create(20L, Some(4096L)).fold(e => fail(s"$e"), identity),
        Some(10L),
        Some(1000L),
        BaseTs + 1L
      )
    )
    val lotInit = JournalEnvelopeAdapter.fromLotEvent(
      2L,
      "lot-d3",
      1L,
      WoId,
      OrigLotId,
      LotEvent.LotInitialized(
        OrigLotId,
        LotIdVal,
        WoId,
        10L,
        1000L,
        NodeA,
        ExecTok,
        SampleToken,
        65536L,
        128,
        BaseTs + 2L
      )
    )
    val lotDisp = JournalEnvelopeAdapter.fromLotEvent(
      3L,
      "lot-d3",
      2L,
      WoId,
      OrigLotId,
      LotEvent.ProcessBatchDispatched(PbId, NodeA, ExecTok, 10L, 1000L, isDecisionPoint = false, true, BaseTs + 3L)
    )
    val sEnumBase = Vector(woAct, lotInit, lotDisp).foldLeft(ReadSideProjectionState())(foldMustSucceed(_, _))

    // Typed journal event ADTs make bogus enum strings (SettlementClass, WorkOrderPhase, FeederBlockedBy,
    // BreakpointWaitEscalationLevel) unrepresentable at compile time; verify invalid FeederCursorAdvanced outcomeKind
    // is still rejected fail-closed.
    val badOutcomeEnv = JournalEnvelopeAdapter.fromWorkOrderEvent(
      4L,
      "wo-d3",
      2L,
      WoId,
      WorkOrderEvent.FeederCursorAdvanced(
        "BogusOutcome",
        FeederBlockedBy.None,
        FeederCursor("k", 1L),
        None,
        None,
        1L,
        100L,
        16L,
        None,
        BaseTs + 4L
      )
    )
    assert(
      ReadSideFold.ingestEnvelope(sEnumBase, badOutcomeEnv) == ProjectionOutcome.Rejected(
        CoreRejectCodes.harmless(ReadSideRejectCodes.InvalidPayloadJson)
      )
    )

    // JournalEnvelopeAdapter maps BreakpointWaitEscalationLevel.None -> "Normal" (valid in ValidEscalationStates)
    val adaptedNoneEsc = JournalEnvelopeAdapter.fromControlPlaneEvent(
      4L,
      "cp-d3",
      1L,
      ReadSideConstants.ControlPlaneSingletonId,
      ControlPlaneEvent.BreakpointWaitEscalated(
        WoId,
        LotIdVal,
        HoldId("h-esc-none"),
        NodeA,
        BreakpointWaitEscalationLevel.None,
        BaseTs + 1L,
        BaseTs + 4L
      )
    )
    val sEscOk = foldMustSucceed(sEnumBase, adaptedNoneEsc)
    assert(InvariantValidator.findFirstBreach(sEscOk) == None)
  }

  test(
    "Adversarial Regression 8 (Defect 4): foldReadTable(LotView | SplitMergeEdge) appends ProcessBatchRow and creates live branch when all branches are terminal"
  ) {
    val initEnv = JournalEnvelopeAdapter.fromLotEvent(
      1L,
      "lot-d4",
      1L,
      WoId,
      OrigLotId,
      LotEvent.LotInitialized(
        OrigLotId,
        LotIdVal,
        WoId,
        10L,
        1000L,
        NodeA,
        ExecTok,
        SampleToken,
        65536L,
        128,
        BaseTs + 1L
      )
    )
    val dispEnv = JournalEnvelopeAdapter.fromLotEvent(
      2L,
      "lot-d4",
      2L,
      WoId,
      OrigLotId,
      LotEvent.ProcessBatchDispatched(PbId, NodeA, ExecTok, 10L, 1000L, isDecisionPoint = false, true, BaseTs + 2L)
    )
    val settleEnv = JournalEnvelopeAdapter.fromLotEvent(
      3L,
      "lot-d4",
      3L,
      WoId,
      OrigLotId,
      LotEvent.FeedbackSettled(
        FeedbackId("fb-d4-1"),
        Some(PbId),
        NodeA,
        SettlementClass.Succeeded,
        10L,
        1000L,
        fromManualDisposition = false,
        clearsDecisionTracking = false,
        closesLotTerminal = false,
        BaseTs + 3L,
        isTerminalSettlement = true
      )
    )
    val sAllTerminalBranches =
      Vector(initEnv, dispEnv, settleEnv).foldLeft(ReadSideProjectionState())(foldMustSucceed(_, _))
    assert(sAllTerminalBranches.branches.values.forall(_.isTerminalStatus))

    val cmdLot = FoldReadTableCommand(
      tableKind = FoldTableKind.LotView,
      targetId = OrigLotId.value,
      expectedIdentity = OrigLotId.value,
      targetEntryExists = true,
      storedFlagMatches = true,
      countsTowardConservation = true,
      deltaItems = 5L,
      deltaAmountMinor = 500L,
      deltaBytes = 0L,
      zeroItemProcessBatch = false,
      lotIdMutatedOnGrouping = false,
      occurredAtMillis = BaseTs + 4L
    )
    val afterLotFold = ReadSideFold.foldReadTable(sAllTerminalBranches, cmdLot) match {
      case ProjectionOutcome.SucceededEmpty(next) => next
      case other => fail(s"Expected SucceededEmpty, got $other")
    }
    assert(afterLotFold.lots(OrigLotId).activeProcessBatches.map(_.itemCount).sum == 5L)
    assert(afterLotFold.lots(OrigLotId).inFlightItems == 5L)
    assert(afterLotFold.branches.values.filter(_.isLiveStatus).map(_.itemCount).sum == 5L)
    assert(InvariantValidator.findFirstBreach(afterLotFold) == None)

    val cmdEdge = cmdLot.copy(tableKind = FoldTableKind.SplitMergeEdge, occurredAtMillis = BaseTs + 5L)
    val afterEdgeFold = ReadSideFold.foldReadTable(afterLotFold, cmdEdge) match {
      case ProjectionOutcome.SucceededEmpty(next) => next
      case other => fail(s"Expected SucceededEmpty, got $other")
    }
    assert(afterEdgeFold.lots(OrigLotId).activeProcessBatches.map(_.itemCount).sum == 10L)
    assert(afterEdgeFold.lots(OrigLotId).inFlightItems == 10L)
    assert(InvariantValidator.findFirstBreach(afterEdgeFold) == None)
  }

  test(
    "Adversarial Regression 9 (Defects 5 & 6b): I-9 revival/tombstone/duplicate-activation, terminal Lot holds/token, duplicate side-branch rejection, unknown/duplicate AreaCapacityReleased, and runner Lagging cursor"
  ) {
    // 1. Terminal Lot revival via second LotInitialized -> I-9
    val lotInit1 = JournalEnvelopeAdapter.fromLotEvent(
      1L,
      "lot-d5",
      1L,
      WoId,
      OrigLotId,
      LotEvent.LotInitialized(
        OrigLotId,
        LotIdVal,
        WoId,
        5L,
        500L,
        NodeA,
        ExecTok,
        SampleToken,
        65536L,
        128,
        BaseTs + 1L
      )
    )
    val lotDisp1 = JournalEnvelopeAdapter.fromLotEvent(
      2L,
      "lot-d5",
      2L,
      WoId,
      OrigLotId,
      LotEvent.ProcessBatchDispatched(PbId, NodeA, ExecTok, 5L, 500L, isDecisionPoint = false, true, BaseTs + 2L)
    )
    val lotSettleTerm = JournalEnvelopeAdapter.fromLotEvent(
      3L,
      "lot-d5",
      3L,
      WoId,
      OrigLotId,
      LotEvent.FeedbackSettled(
        FeedbackId("fb-d5-1"),
        Some(PbId),
        NodeA,
        SettlementClass.Succeeded,
        5L,
        500L,
        fromManualDisposition = false,
        clearsDecisionTracking = false,
        closesLotTerminal = true,
        BaseTs + 3L,
        isTerminalSettlement = true
      )
    )
    val lotInitRevive = JournalEnvelopeAdapter.fromLotEvent(
      4L,
      "lot-d5",
      4L,
      WoId,
      OrigLotId,
      LotEvent.LotInitialized(
        OrigLotId,
        LotIdVal,
        WoId,
        5L,
        500L,
        NodeA,
        ExecTok,
        SampleToken,
        65536L,
        128,
        BaseTs + 4L
      )
    )
    val sLotRevived =
      Vector(lotInit1, lotDisp1, lotSettleTerm, lotInitRevive).foldLeft(ReadSideProjectionState())(
        foldMustSucceed(_, _)
      )
    assert(sLotRevived.lots(OrigLotId).lotPhase == ReadSideConstants.PhaseTerminal)
    assert(InvariantValidator.findFirstBreach(sLotRevived).map(_.invariantCode) == Some(ReadSideConstants.InvariantI9))

    // 2. Tombstoned WorkOrder regression Tombstoned -> Terminal -> I-9; duplicate WoWorkOrderActivated preserves progress
    val woAct1 = JournalEnvelopeAdapter.fromWorkOrderEvent(
      1L,
      "wo-d5",
      1L,
      WoId,
      WorkOrderEvent.WorkOrderActivated(
        ActivationKey("ak-d5"),
        WoId,
        "fp-d5",
        None,
        WorkOrderConwipLimit.create(20L, Some(4096L)).fold(e => fail(s"$e"), identity),
        Some(10L),
        Some(1000L),
        BaseTs + 1L
      )
    )
    val woAdv = JournalEnvelopeAdapter.fromWorkOrderEvent(
      2L,
      "wo-d5",
      2L,
      WoId,
      WorkOrderEvent.FeederCursorAdvanced(
        "Dispatched",
        FeederBlockedBy.None,
        FeederCursor("k-1", 1L),
        Some(PbId),
        Some("item-k-1"),
        4L,
        400L,
        128L,
        None,
        BaseTs + 2L
      )
    )
    val woActDup = JournalEnvelopeAdapter.fromWorkOrderEvent(
      3L,
      "wo-d5",
      3L,
      WoId,
      WorkOrderEvent.WorkOrderActivated(
        ActivationKey("ak-d5"),
        WoId,
        "fp-d5",
        None,
        WorkOrderConwipLimit.create(20L, Some(4096L)).fold(e => fail(s"$e"), identity),
        Some(10L),
        Some(1000L),
        BaseTs + 3L
      )
    )
    val sWoDupAct = Vector(woAct1, woAdv, woActDup).foldLeft(ReadSideProjectionState())(foldMustSucceed(_, _))
    assert(sWoDupAct.workOrders(WoId).scannedItems == 4L)
    assert(sWoDupAct.workOrders(WoId).inFlightItems == 4L)
    assert(InvariantValidator.findFirstBreach(sWoDupAct) == None)

    val woSettleAll = JournalEnvelopeAdapter.fromWorkOrderEvent(
      4L,
      "wo-d5",
      4L,
      WoId,
      WorkOrderEvent.WorkOrderConwipUpdated(
        -4L,
        0L,
        0L,
        4L,
        0L,
        -400L,
        0L,
        0L,
        400L,
        0L,
        -128L,
        FeederBlockedBy.None,
        BaseTs + 4L
      )
    )
    val woTerm = JournalEnvelopeAdapter.fromWorkOrderEvent(
      5L,
      "wo-d5",
      5L,
      WoId,
      WorkOrderEvent.WorkOrderPhaseChanged(WorkOrderPhase.Terminal("rcpt-d5", BaseTs + 5L), BaseTs + 5L)
    )
    val woTomb = JournalEnvelopeAdapter.fromWorkOrderEvent(
      6L,
      "wo-d5",
      6L,
      WoId,
      WorkOrderEvent.WorkOrderTombstoned(
        ActivationTombstone(ActivationKey("ak-d5"), WoId, "fp-d5", "rcpt-d5", BaseTs + 6L),
        BaseTs + 6L
      )
    )
    val woRegressTerm = JournalEnvelopeAdapter.fromWorkOrderEvent(
      7L,
      "wo-d5",
      7L,
      WoId,
      WorkOrderEvent.WorkOrderPhaseChanged(WorkOrderPhase.Terminal("rcpt-d5", BaseTs + 7L), BaseTs + 7L)
    )
    val sWoTombClean = Vector(woSettleAll, woTerm, woTomb).foldLeft(sWoDupAct)(foldMustSucceed(_, _))
    assert(InvariantValidator.findFirstBreach(sWoTombClean).isEmpty)
    val sWoRegressed = foldMustSucceed(sWoTombClean, woRegressTerm)
    assert(InvariantValidator.findFirstBreach(sWoRegressed).map(_.invariantCode) == Some(ReadSideConstants.InvariantI9))

    // 3. Terminal Lot with activeHolds or awaitingToken triggers I-1 FATAL_HALT
    val sTermBase = Vector(lotInit1, lotDisp1).foldLeft(ReadSideProjectionState())(foldMustSucceed(_, _))
    val holdEnv = JournalEnvelopeAdapter.fromLotEvent(
      3L,
      "lot-d5",
      3L,
      WoId,
      OrigLotId,
      LotEvent.LotHeld(
        LotHoldEntry(HoldId("h-biz-d5"), ReasonCode("RISK_HOLD"), SampleAttribution, BaseTs + 3L),
        marksDecisionTimedOut = false,
        BaseTs + 3L
      )
    )
    val settleWithHold = JournalEnvelopeAdapter.fromLotEvent(
      4L,
      "lot-d5",
      4L,
      WoId,
      OrigLotId,
      LotEvent.FeedbackSettled(
        FeedbackId("fb-d5-hold"),
        Some(PbId),
        NodeA,
        SettlementClass.Succeeded,
        5L,
        500L,
        fromManualDisposition = false,
        clearsDecisionTracking = false,
        closesLotTerminal = true,
        BaseTs + 4L,
        isTerminalSettlement = true
      )
    )
    val sTermWithHold = Vector(holdEnv, settleWithHold).foldLeft(sTermBase)(foldMustSucceed(_, _))
    assert(
      InvariantValidator.findFirstBreach(sTermWithHold).map(_.invariantCode) == Some(ReadSideConstants.InvariantI1)
    )

    val tokenAwaitEnv = JournalEnvelopeAdapter.fromLotEvent(
      3L,
      "lot-d5",
      3L,
      WoId,
      OrigLotId,
      LotEvent.LotTokenAwaitingMarked(BaseTs + 3L)
    )
    val sTermWithToken = Vector(tokenAwaitEnv, settleWithHold).foldLeft(sTermBase)(foldMustSucceed(_, _))
    assert(
      InvariantValidator.findFirstBreach(sTermWithToken).map(_.invariantCode) == Some(ReadSideConstants.InvariantI1)
    )

    // 4. Duplicate side-branch ProcessBatchDispatched & BreakpointDispatchParked rejected fail-closed
    val sideDisp1 = JournalEnvelopeAdapter.fromLotEvent(
      3L,
      "lot-d5",
      3L,
      WoId,
      OrigLotId,
      LotEvent.ProcessBatchDispatched(
        ProcessBatchId("pb-side-dup"),
        NodeA,
        ExecTok,
        2L,
        200L,
        isDecisionPoint = false,
        countsTowardConservation = false,
        BaseTs + 3L
      )
    )
    val sideDisp2 = JournalEnvelopeAdapter.fromLotEvent(
      4L,
      "lot-d5",
      4L,
      WoId,
      OrigLotId,
      LotEvent.ProcessBatchDispatched(
        ProcessBatchId("pb-side-dup"),
        NodeA,
        ExecTok,
        3L,
        300L,
        isDecisionPoint = false,
        countsTowardConservation = false,
        BaseTs + 4L
      )
    )
    val sAfterSide1 = foldMustSucceed(sTermBase, sideDisp1)
    assert(
      ReadSideFold.ingestEnvelope(sAfterSide1, sideDisp2) == ProjectionOutcome.Rejected(
        CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionDuplicateEntry)
      )
    )
    val bpPark1 = JournalEnvelopeAdapter.fromLotEvent(
      4L,
      "lot-d5",
      4L,
      WoId,
      OrigLotId,
      LotEvent.BreakpointDispatchParked(
        LotPendingDispatch(
          HoldId("h-dup-bp"),
          Set.empty,
          Vector.empty,
          NodeA,
          NodeB,
          ExecTok,
          2L,
          200L,
          None,
          None,
          countsTowardConservation = false,
          BaseTs + 4L
        ),
        Vector.empty,
        disarmsStepToNextOutcome = false,
        fromUncertainRework = false,
        BaseTs + 4L
      )
    )
    val bpPark2 = bpPark1.copy(globalSeq = 5L, sequenceNr = 5L, occurredAtMillis = BaseTs + 5L)
    val sAfterBp1 = foldMustSucceed(sAfterSide1, bpPark1)
    assert(
      ReadSideFold.ingestEnvelope(sAfterBp1, bpPark2) == ProjectionOutcome.Rejected(
        CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionDuplicateEntry)
      )
    )

    // 5. Duplicate or unknown-eabId AreaCapacityReleased rejected fail-closed
    val cap = Capacity.create(100L, 16384L, 50L, 10).fold(e => fail(s"$e"), identity)
    val sArea0 = ReadSideFold.seedAreaCapacity(ReadSideProjectionState(), AreaIdVal, cap, BaseTs)
    val aReg1 = JournalEnvelopeAdapter.fromEquipmentManagerEvent(
      1L,
      "area-d5",
      1L,
      AreaIdVal,
      WoId.value,
      EquipmentManagerEvent.AreaBatchRegistered(
        ManagerQueuedEntry(PbId, WoId, LotIdVal, OrigLotId, 4L, 400L, 128L, GroupKey("gk"), BaseTs + 1L)
      )
    )
    val aReg2 = JournalEnvelopeAdapter.fromEquipmentManagerEvent(
      2L,
      "area-d5",
      2L,
      AreaIdVal,
      WoId.value,
      EquipmentManagerEvent.AreaBatchRegistered(
        ManagerQueuedEntry(PbId2, WoId, LotIdVal, OrigLotId, 4L, 400L, 128L, GroupKey("gk"), BaseTs + 2L)
      )
    )
    val aPull1 = JournalEnvelopeAdapter.fromEquipmentManagerEvent(
      3L,
      "area-d5",
      3L,
      AreaIdVal,
      WoId.value,
      EquipmentManagerEvent.AreaBatchPulled(EabId, PbId, WoId, LotIdVal, 4L, 128L, Some(EqId), BaseTs + 3L)
    )
    val aPull2 = JournalEnvelopeAdapter.fromEquipmentManagerEvent(
      4L,
      "area-d5",
      4L,
      AreaIdVal,
      WoId.value,
      EquipmentManagerEvent.AreaBatchPulled(
        EquipmentAreaBatchId("eab-other"),
        PbId2,
        WoId,
        LotIdVal,
        4L,
        128L,
        Some(EqId),
        BaseTs + 4L
      )
    )
    val aRel1 = JournalEnvelopeAdapter.fromEquipmentManagerEvent(
      5L,
      "area-d5",
      5L,
      AreaIdVal,
      WoId.value,
      EquipmentManagerEvent.AreaCapacityReleased(EabId, 4L, 128L, reconciledUnstarted = false, BaseTs + 5L)
    )
    val sAreaRel1 = Vector(aReg1, aReg2, aPull1, aPull2, aRel1).foldLeft(sArea0)(foldMustSucceed(_, _))
    val aRelDup = JournalEnvelopeAdapter.fromEquipmentManagerEvent(
      6L,
      "area-d5",
      6L,
      AreaIdVal,
      WoId.value,
      EquipmentManagerEvent.AreaCapacityReleased(EabId, 4L, 128L, reconciledUnstarted = false, BaseTs + 6L)
    )
    assert(
      ReadSideFold.ingestEnvelope(sAreaRel1, aRelDup) == ProjectionOutcome.Rejected(
        CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionTargetEntryNotFound)
      )
    )
    val aRelUnknown = JournalEnvelopeAdapter.fromEquipmentManagerEvent(
      6L,
      "area-d5",
      6L,
      AreaIdVal,
      WoId.value,
      EquipmentManagerEvent.AreaCapacityReleased(
        EquipmentAreaBatchId("eab-unknown"),
        4L,
        128L,
        reconciledUnstarted = false,
        BaseTs + 6L
      )
    )
    assert(
      ReadSideFold.ingestEnvelope(sAreaRel1, aRelUnknown) == ProjectionOutcome.Rejected(
        CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionTargetEntryNotFound)
      )
    )

    // 6. ReadSideProjectionRunner.catchUpOnce transitions stale CaughtUp cursor to Lagging when headSeq > lastGlobalSeq and pollAfter is empty
    val tmpDir = java.nio.file.Files.createTempDirectory("monarch-runner-lagging-")
    val settings = ReadSideProjectionSettings
      .create(30, 100, 5000, 50)
      .fold(e => fail(s"$e"), identity)
    val store = openH2Store(tmpDir, settings)
    try {
      assert(store.saveState(ReadSideProjectionState(journalCursor = JournalCursorStatus.CaughtUp)) == Right(()))
      val emptyLagSource = new JournalEnvelopeAdapter(
        readAfter = (_, _) => Right(Vector.empty),
        readHead = () => Right(5L)
      )
      val runner = new ReadSideProjectionRunner(store, emptyLagSource, settings)
      val afterCatchUp = runner.catchUpOnce(BaseTs + 10L).fold(e => fail(s"$e"), identity)
      assert(afterCatchUp.journalCursor == JournalCursorStatus.Lagging)
    } finally {
      store.close()
    }
  }

  test(
    "Adversarial Regression 10 (Round 2 Defect 1): fail-closed branch key uniqueness on LotInitialized/LotSplit/LotJoined and business-hold overwrite protection on LotHeld"
  ) {
    val origLot1 = OriginalLotId("lot-r2-1")
    val origLot2 = OriginalLotId("lot-r2-2")
    val init1 = JournalEnvelopeAdapter.fromLotEvent(
      1L,
      "lot-r2-1",
      1L,
      WoId,
      origLot1,
      LotEvent.LotInitialized(
        origLot1,
        LotId("lot-r2-1"),
        WoId,
        10L,
        1000L,
        NodeA,
        ExecTok,
        SampleToken,
        65536L,
        128,
        BaseTs + 1L
      )
    )
    val init2 = JournalEnvelopeAdapter.fromLotEvent(
      2L,
      "lot-r2-2",
      1L,
      WoId,
      origLot2,
      LotEvent.LotInitialized(
        origLot2,
        LotId("lot-r2-2"),
        WoId,
        10L,
        1000L,
        NodeA,
        ExecTok,
        SampleToken,
        65536L,
        128,
        BaseTs + 2L
      )
    )
    val base = Vector(init1, init2).foldLeft(ReadSideProjectionState())(foldMustSucceed(_, _))

    // 1. Cross-lot childBranchId colliding with lot-1 root branch rejected fail-closed
    val crossLotChildSplit = JournalEnvelopeAdapter.fromLotEvent(
      3L,
      "lot-r2-2",
      2L,
      WoId,
      origLot2,
      LotEvent.LotSplit(
        BranchId(s"br-${origLot2.value}-root"),
        Vector(BranchId(s"br-${origLot1.value}-root")),
        ForkId("fk-1"),
        5L,
        500L,
        countsTowardConservation = false,
        1L,
        BaseTs + 3L
      )
    )
    assert(
      ReadSideFold.ingestEnvelope(base, crossLotChildSplit) == ProjectionOutcome.Rejected(
        CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionDuplicateEntry)
      )
    )

    // 2. Duplicate childBranchIds & empty childBranchIds rejected fail-closed
    val dupChildSplit = crossLotChildSplit.copy(
      payload = JournalEventPayload.Lot(
        WoId,
        origLot2,
        LotEvent.LotSplit(
          BranchId(s"br-${origLot2.value}-root"),
          Vector(BranchId("br-dup"), BranchId("br-dup")),
          ForkId("fk-1"),
          10L,
          1000L,
          countsTowardConservation = true,
          2L,
          BaseTs + 3L
        )
      )
    )
    assert(
      ReadSideFold.ingestEnvelope(base, dupChildSplit) == ProjectionOutcome.Rejected(
        CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionDuplicateEntry)
      )
    )
    val emptyChildSplit = crossLotChildSplit.copy(
      payload = JournalEventPayload.Lot(
        WoId,
        origLot2,
        LotEvent.LotSplit(
          BranchId(s"br-${origLot2.value}-root"),
          Vector.empty,
          ForkId("fk-1"),
          0L,
          0L,
          countsTowardConservation = false,
          0L,
          BaseTs + 3L
        )
      )
    )
    assert(
      ReadSideFold.ingestEnvelope(base, emptyChildSplit) == ProjectionOutcome.Rejected(
        CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionDuplicateEntry)
      )
    )

    // 3. Cross-lot parentBranchId rejected fail-closed (never rebinds lot-1's branch!)
    val crossLotParentSplit = crossLotChildSplit.copy(
      payload = JournalEventPayload.Lot(
        WoId,
        origLot2,
        LotEvent.LotSplit(
          BranchId(s"br-${origLot1.value}-root"),
          Vector(BranchId("br-new-side")),
          ForkId("fk-1"),
          5L,
          500L,
          countsTowardConservation = false,
          1L,
          BaseTs + 3L
        )
      )
    )
    assert(
      ReadSideFold.ingestEnvelope(base, crossLotParentSplit) == ProjectionOutcome.Rejected(
        CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionTargetEntryNotFound)
      )
    )

    // 4. Colliding rootBranchId on brand-new LotInitialized rejected fail-closed (via pre-existing synthetic root branch)
    val origLot3 = OriginalLotId("lot-r2-3")
    val stateWithCollidingRoot = base.copy(
      branches = base.branches.updated(
        LotBranchReadSideHelper.syntheticRootBranchId(origLot3),
        base.branches(LotBranchReadSideHelper.syntheticRootBranchId(origLot1))
      )
    )
    val collidingRootInit = JournalEnvelopeAdapter.fromLotEvent(
      3L,
      "lot-r2-3",
      1L,
      WoId,
      origLot3,
      LotEvent.LotInitialized(
        origLot3,
        LotId("lot-r2-3"),
        WoId,
        5L,
        500L,
        NodeA,
        ExecTok,
        SampleToken,
        65536L,
        64,
        BaseTs + 3L
      )
    )
    assert(
      ReadSideFold.ingestEnvelope(stateWithCollidingRoot, collidingRootInit) == ProjectionOutcome.Rejected(
        CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionDuplicateEntry)
      )
    )

    // 5. Duplicate sourceBranchIds & colliding targetBranchId on LotJoined rejected fail-closed
    val dupSrcJoin = JournalEnvelopeAdapter.fromLotEvent(
      3L,
      "lot-r2-2",
      2L,
      WoId,
      origLot2,
      LotEvent.LotJoined(
        Vector(BranchId(s"br-${origLot2.value}-root"), BranchId(s"br-${origLot2.value}-root")),
        BranchId("br-joined-2"),
        10L,
        1000L,
        closesLotTerminal = false,
        BaseTs + 3L
      )
    )
    assert(
      ReadSideFold.ingestEnvelope(base, dupSrcJoin) == ProjectionOutcome.Rejected(
        CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionTargetEntryNotFound)
      )
    )
    val collidingTargetJoin = dupSrcJoin.copy(
      payload = JournalEventPayload.Lot(
        WoId,
        origLot2,
        LotEvent.LotJoined(
          Vector(BranchId(s"br-${origLot2.value}-root")),
          BranchId(s"br-${origLot1.value}-root"),
          10L,
          1000L,
          closesLotTerminal = false,
          BaseTs + 3L
        )
      )
    )
    assert(
      ReadSideFold.ingestEnvelope(base, collidingTargetJoin) == ProjectionOutcome.Rejected(
        CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionDuplicateEntry)
      )
    )

    // 6. Duplicate LotHeld attempting to overwrite active business hold with isBreakpoint=true rejected fail-closed (I-6)
    val bizHold = JournalEnvelopeAdapter.fromLotEvent(
      3L,
      "lot-r2-1",
      2L,
      WoId,
      origLot1,
      LotEvent.LotHeld(
        LotHoldEntry(HoldId("h-risk-r2"), ReasonCode("RISK_REVIEW"), SampleAttribution, BaseTs + 3L),
        marksDecisionTimedOut = false,
        BaseTs + 3L
      )
    )
    val sWithBizHold = foldMustSucceed(base, bizHold)
    val overwriteHold = JournalEnvelopeAdapter.fromLotEvent(
      4L,
      "lot-r2-1",
      3L,
      WoId,
      origLot1,
      LotEvent.LotHeld(
        LotHoldEntry(HoldId("h-risk-r2"), ReasonCode.Breakpoint, SampleBpAttribution, BaseTs + 4L),
        marksDecisionTimedOut = false,
        BaseTs + 4L
      )
    )
    assert(
      ReadSideFold.ingestEnvelope(sWithBizHold, overwriteHold) == ProjectionOutcome.Rejected(
        CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionDuplicateEntry)
      )
    )
    assert(sWithBizHold.lots(origLot1).activeHolds.head.isBreakpoint == false)
  }

  test(
    "Adversarial Regression 11 (Round 2 Defect 2): AreaPrepareFailedAccounted actionKind/R-13 heldForVerification bypass and per-batch item/byte release fidelity"
  ) {
    val cap = Capacity.create(100L, 16384L, 50L, 10).fold(e => fail(s"$e"), identity)
    val s0 = ReadSideFold.seedAreaCapacity(ReadSideProjectionState(), AreaIdVal, cap, BaseTs)
    val reg1 = JournalEnvelopeAdapter.fromEquipmentManagerEvent(
      1L,
      "area-r2",
      1L,
      AreaIdVal,
      WoId.value,
      EquipmentManagerEvent.AreaBatchRegistered(
        ManagerQueuedEntry(PbId, WoId, LotIdVal, OrigLotId, 10L, 1000L, 1000L, GroupKey("gk"), BaseTs + 1L)
      )
    )
    val reg2 = JournalEnvelopeAdapter.fromEquipmentManagerEvent(
      2L,
      "area-r2",
      2L,
      AreaIdVal,
      WoId.value,
      EquipmentManagerEvent.AreaBatchRegistered(
        ManagerQueuedEntry(PbId2, WoId, LotIdVal, OrigLotId, 10L, 1000L, 1000L, GroupKey("gk"), BaseTs + 2L)
      )
    )
    val sQueued = Vector(reg1, reg2).foldLeft(s0)(foldMustSucceed(_, _))

    // 1. Mismatched refundedBytes on AreaBatchUnregistered rejected fail-closed
    val badUnreg = JournalEnvelopeAdapter.fromEquipmentManagerEvent(
      3L,
      "area-r2",
      3L,
      AreaIdVal,
      WoId.value,
      EquipmentManagerEvent.AreaBatchUnregistered(PbId, 10L, 1500L, BaseTs + 3L)
    )
    assert(
      ReadSideFold.ingestEnvelope(sQueued, badUnreg) == ProjectionOutcome.Rejected(
        CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionStoredFlagConflict)
      )
    )

    val pull1 = JournalEnvelopeAdapter.fromEquipmentManagerEvent(
      3L,
      "area-r2",
      3L,
      AreaIdVal,
      WoId.value,
      EquipmentManagerEvent.AreaBatchPulled(EabId, PbId, WoId, LotIdVal, 10L, 1000L, Some(EqId), BaseTs + 3L)
    )
    val pull2 = JournalEnvelopeAdapter.fromEquipmentManagerEvent(
      4L,
      "area-r2",
      4L,
      AreaIdVal,
      WoId.value,
      EquipmentManagerEvent.AreaBatchPulled(
        EquipmentAreaBatchId("eab-r2-2"),
        PbId2,
        WoId,
        LotIdVal,
        10L,
        1000L,
        Some(EqId),
        BaseTs + 4L
      )
    )
    val sInFlight = Vector(pull1, pull2).foldLeft(sQueued)(foldMustSucceed(_, _))

    // 2. PrepareFailureAction is a sealed ADT (bogus actionKind strings are compile-time impossible).
    //    Verify negative held items on HoldForVerification are rejected fail-closed.
    val negHeldActionEnv = JournalEnvelopeAdapter.fromEquipmentManagerEvent(
      5L,
      "area-r2",
      5L,
      AreaIdVal,
      WoId.value,
      EquipmentManagerEvent.AreaPrepareFailedAccounted(
        EabId,
        CoreRejectCodes.harmless("ERR"),
        PrepareFailureAction.HoldForVerification(EabId, -10L, 0L),
        BaseTs + 5L
      )
    )
    assert(
      ReadSideFold.ingestEnvelope(sInFlight, negHeldActionEnv) == ProjectionOutcome.Rejected(
        CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionNegativeItems)
      )
    )

    // 4. R-13: HoldForVerification freezes batch; subsequent ReleaseAndReturnSameStep bypass rejected fail-closed
    val holdVerif = JournalEnvelopeAdapter.fromEquipmentManagerEvent(
      5L,
      "area-r2",
      5L,
      AreaIdVal,
      WoId.value,
      EquipmentManagerEvent.AreaPrepareFailedAccounted(
        EabId,
        CoreRejectCodes.dangerousKeepAlive("PREP_UNCERTAIN"),
        PrepareFailureAction.HoldForVerification(EabId, 10L, 1000L),
        BaseTs + 5L
      )
    )
    val sHeldVerif = foldMustSucceed(sInFlight, holdVerif)
    val bypassRel = JournalEnvelopeAdapter.fromEquipmentManagerEvent(
      6L,
      "area-r2",
      6L,
      AreaIdVal,
      WoId.value,
      EquipmentManagerEvent.AreaPrepareFailedAccounted(
        EabId,
        CoreRejectCodes.harmless("PREP_RETRY"),
        PrepareFailureAction.ReleaseAndReturnSameStep(10L, 1000L, Vector(PbId)),
        BaseTs + 6L
      )
    )
    assert(
      ReadSideFold.ingestEnvelope(sHeldVerif, bypassRel) == ProjectionOutcome.Rejected(
        CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionStoredFlagConflict)
      )
    )

    // 5. Over-release & zero-release AreaCapacityReleased rejected fail-closed; exact release succeeds
    val overRelease = JournalEnvelopeAdapter.fromEquipmentManagerEvent(
      6L,
      "area-r2",
      6L,
      AreaIdVal,
      WoId.value,
      EquipmentManagerEvent.AreaCapacityReleased(EabId, 15L, 1500L, reconciledUnstarted = false, BaseTs + 6L)
    )
    assert(
      ReadSideFold.ingestEnvelope(sHeldVerif, overRelease) == ProjectionOutcome.Rejected(
        CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionStoredFlagConflict)
      )
    )
    val zeroRelease = JournalEnvelopeAdapter.fromEquipmentManagerEvent(
      6L,
      "area-r2",
      6L,
      AreaIdVal,
      WoId.value,
      EquipmentManagerEvent.AreaCapacityReleased(EabId, 0L, 0L, reconciledUnstarted = false, BaseTs + 6L)
    )
    assert(
      ReadSideFold.ingestEnvelope(sHeldVerif, zeroRelease) == ProjectionOutcome.Rejected(
        CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionStoredFlagConflict)
      )
    )
    val unReconciledRelease = JournalEnvelopeAdapter.fromEquipmentManagerEvent(
      6L,
      "area-r2",
      6L,
      AreaIdVal,
      WoId.value,
      EquipmentManagerEvent.AreaCapacityReleased(EabId, 10L, 1000L, reconciledUnstarted = false, BaseTs + 6L)
    )
    val sPrematureHeldRel = foldMustSucceed(sHeldVerif, unReconciledRelease)
    assert(sPrematureHeldRel.invariantWitness.feedbackAckReleasedCapacity)
    assert(
      InvariantValidator.findFirstBreach(sPrematureHeldRel).map(_.invariantCode) ==
        Some(ReadSideConstants.InvariantI3)
    )

    val exactRelease = JournalEnvelopeAdapter.fromEquipmentManagerEvent(
      6L,
      "area-r2",
      6L,
      AreaIdVal,
      WoId.value,
      EquipmentManagerEvent.AreaCapacityReleased(EabId, 10L, 1000L, reconciledUnstarted = true, BaseTs + 6L)
    )
    val sReleased = foldMustSucceed(sHeldVerif, exactRelease)
    assert(sReleased.areas(AreaIdVal).allocatedItems == 10L)
    assert(sReleased.areas(AreaIdVal).usedBytes == 1000L)
    assert(InvariantValidator.findFirstBreach(sReleased) == None)

    // 6. Direct I-4 byte drift detection in InvariantValidator
    val tamperedBytes = sQueued.copy(
      areas = sQueued.areas.updated(AreaIdVal, sQueued.areas(AreaIdVal).copy(usedBytes = 500L))
    )
    assert(
      InvariantValidator.findFirstBreach(tamperedBytes).map(_.invariantCode) == Some(ReadSideConstants.InvariantI4)
    )
  }

  test(
    "Adversarial Regression 12 (Round 2 Defect 3): HostVerificationResolved preserves heartbeatLost on ConfirmedStoppedAwaitingUnload and I-8 rejects mismatched (eabId, taskRunEpoch)"
  ) {
    val cap = Capacity.create(100L, 16384L, 50L, 10).fold(e => fail(s"$e"), identity)
    val s0 = ReadSideFold.seedAreaCapacity(ReadSideProjectionState(), AreaIdVal, cap, BaseTs)
    val prep = JournalEnvelopeAdapter.fromEquipmentHostEvent(
      1L,
      "host-r2",
      1L,
      AreaIdVal,
      EqId,
      WoId.value,
      EquipmentHostEvent.PrepareRequested(
        EqId,
        AreaIdVal,
        EabId,
        WoId,
        LotIdVal,
        PbId,
        NodeA,
        2L,
        1L,
        TokenGenerations(0L, 0L, 0L, 0L),
        SamplePayload,
        BaseTs + 1L
      )
    )
    val hbLost = JournalEnvelopeAdapter.fromEquipmentHostEvent(
      2L,
      "host-r2",
      2L,
      AreaIdVal,
      EqId,
      WoId.value,
      EquipmentHostEvent.HeartbeatLostRecorded(EqId, AreaIdVal, EabId, 2L, "hb-timeout-r2", BaseTs + 2L)
    )
    val resolveStopped = JournalEnvelopeAdapter.fromEquipmentHostEvent(
      3L,
      "host-r2",
      3L,
      AreaIdVal,
      EqId,
      WoId.value,
      EquipmentHostEvent.VerificationResolved(
        EqId,
        AreaIdVal,
        EabId,
        2L,
        2L,
        VerificationResolution.ConfirmedStoppedAwaitingUnload,
        "op-r2",
        "verified-stopped",
        BaseTs + 3L,
        None
      )
    )
    val sAfterStopped = Vector(prep, hbLost, resolveStopped).foldLeft(s0)(foldMustSucceed(_, _))
    val unitStopped = sAfterStopped.areas(AreaIdVal).units.head
    assert(unitStopped.occupancyPhase == ReadSideConstants.OccStoppedAwaitingUnload)
    assert(unitStopped.verificationRequired == false)
    assert(unitStopped.heartbeatLost == true)
    assert(unitStopped.heartbeatLostReason == Some("hb-timeout-r2"))

    // Wrong eabId / wrong taskRunEpoch on ProcessingCompletedRecorded triggers I-8 & keeps Occupied
    val sPrepped = foldMustSucceed(s0, prep)
    val wrongComp = JournalEnvelopeAdapter.fromEquipmentHostEvent(
      2L,
      "host-r2",
      2L,
      AreaIdVal,
      EqId,
      WoId.value,
      EquipmentHostEvent.ProcessingCompletedRecorded(
        EqId,
        AreaIdVal,
        EquipmentAreaBatchId("eab-WRONG"),
        99L,
        2L,
        feedbackEnvelope("fb-wrong", HostCompletionKind.TerminalReport, BaseTs + 2L),
        BaseTs + 2L
      )
    )
    val sWrongComp = foldMustSucceed(sPrepped, wrongComp)
    assert(sWrongComp.areas(AreaIdVal).units.head.occupancyPhase == ReadSideConstants.OccOccupied)
    assert(InvariantValidator.findFirstBreach(sWrongComp).map(_.invariantCode) == Some(ReadSideConstants.InvariantI8))

    // Wrong eabId / taskRunEpoch on MaterialDepartedRecorded triggers I-8 & does NOT release unit
    val wrongDepart = JournalEnvelopeAdapter.fromEquipmentHostEvent(
      4L,
      "host-r2",
      4L,
      AreaIdVal,
      EqId,
      WoId.value,
      EquipmentHostEvent.MaterialDepartedRecorded(
        EqId,
        AreaIdVal,
        EquipmentAreaBatchId("eab-WRONG"),
        2L,
        needsPostConditioning = false,
        BaseTs + 4L
      )
    )
    val sWrongDepart = foldMustSucceed(sAfterStopped, wrongDepart)
    assert(sWrongDepart.areas(AreaIdVal).units.head.occupancyPhase == ReadSideConstants.OccStoppedAwaitingUnload)
    assert(
      InvariantValidator.findFirstBreach(sWrongDepart).map(_.invariantCode) == Some(ReadSideConstants.InvariantI8)
    )

    // Clean MaterialDeparted(needsPostConditioning=true) clears heartbeatLost; wrong PostConditioningCompleted triggers I-8
    val departPost = JournalEnvelopeAdapter.fromEquipmentHostEvent(
      4L,
      "host-r2",
      4L,
      AreaIdVal,
      EqId,
      WoId.value,
      EquipmentHostEvent.MaterialDepartedRecorded(
        EqId,
        AreaIdVal,
        EabId,
        2L,
        needsPostConditioning = true,
        BaseTs + 4L
      )
    )
    val sPostCond = foldMustSucceed(sAfterStopped, departPost)
    assert(sPostCond.areas(AreaIdVal).units.head.heartbeatLost == false)
    val wrongPostDone = JournalEnvelopeAdapter.fromEquipmentHostEvent(
      5L,
      "host-r2",
      5L,
      AreaIdVal,
      EqId,
      WoId.value,
      EquipmentHostEvent.PostConditioningCompletedRecorded(EqId, AreaIdVal, EabId, 99L, BaseTs + 5L)
    )
    val sWrongPostDone = foldMustSucceed(sPostCond, wrongPostDone)
    assert(sWrongPostDone.areas(AreaIdVal).units.head.occupancyPhase == ReadSideConstants.OccPostConditioning)
    assert(
      InvariantValidator.findFirstBreach(sWrongPostDone).map(_.invariantCode) == Some(ReadSideConstants.InvariantI8)
    )
  }

  test(
    "Adversarial Regression 13 (Round 2 Defects 4 & 5): omitted conwipMaxInFlightItems, out-of-enum outcomeKind, invalid CP scope, cross-lot escalation isolation, and runner independent shadow verification"
  ) {
    // 1. WorkOrderConwipLimit enforces maxInFlightItems > 0 at domain boundary; zero maxInFlightItems in state halts I-2
    val validConwipWo = JournalEnvelopeAdapter.fromWorkOrderEvent(
      1L,
      "wo-r2",
      1L,
      WoId,
      WorkOrderEvent.WorkOrderActivated(
        ActivationKey("ak-r2"),
        WoId,
        "fp-r2",
        None,
        WorkOrderConwipLimit.create(10L, None).fold(e => fail(s"$e"), identity),
        Some(10L),
        Some(1000L),
        BaseTs + 1L
      )
    )
    val sValidWoBase = foldMustSucceed(ReadSideProjectionState(), validConwipWo)
    val sZeroConwip = sValidWoBase.copy(
      workOrders =
        sValidWoBase.workOrders.updated(WoId, sValidWoBase.workOrders(WoId).copy(conwipMaxInFlightItems = 0L))
    )
    assert(sZeroConwip.workOrders(WoId).conwipMaxInFlightItems == 0L)
    assert(
      InvariantValidator.findFirstBreach(sZeroConwip).map(_.invariantCode) == Some(ReadSideConstants.InvariantI2)
    )

    // 2. Out-of-enum outcomeKind and non-zero NotAccepted rejected fail-closed
    val validWo = JournalEnvelopeAdapter.fromWorkOrderEvent(
      1L,
      "wo-r2",
      1L,
      WoId,
      WorkOrderEvent.WorkOrderActivated(
        ActivationKey("ak-r2-ok"),
        WoId,
        "fp-r2-ok",
        None,
        WorkOrderConwipLimit.create(20L, Some(4096L)).fold(e => fail(s"$e"), identity),
        Some(10L),
        Some(1000L),
        BaseTs + 1L
      )
    )
    val sWo = foldMustSucceed(ReadSideProjectionState(), validWo)
    val bogusOutcome = JournalEnvelopeAdapter.fromWorkOrderEvent(
      2L,
      "wo-r2",
      2L,
      WoId,
      WorkOrderEvent.FeederCursorAdvanced(
        "Bogus",
        FeederBlockedBy.None,
        FeederCursor("k", 1L),
        None,
        None,
        10L,
        1000L,
        512L,
        None,
        BaseTs + 2L
      )
    )
    assert(
      ReadSideFold.ingestEnvelope(sWo, bogusOutcome) == ProjectionOutcome.Rejected(
        CoreRejectCodes.harmless(ReadSideRejectCodes.InvalidPayloadJson)
      )
    )
    val nonZeroStarved = JournalEnvelopeAdapter.fromWorkOrderEvent(
      2L,
      "wo-r2",
      2L,
      WoId,
      WorkOrderEvent.FeederCursorAdvanced(
        ReadSideConstants.OutcomeStarved,
        FeederBlockedBy.Starved,
        FeederCursor("k", 1L),
        None,
        None,
        5L,
        0L,
        0L,
        None,
        BaseTs + 2L
      )
    )
    assert(
      ReadSideFold.ingestEnvelope(sWo, nonZeroStarved) == ProjectionOutcome.Rejected(
        CoreRejectCodes.harmless(ReadSideRejectCodes.InvalidPayloadJson)
      )
    )

    // 3. Invalid ControlPlane scope (empty AreaId) rejected fail-closed without mutating systemGeneration
    val badScopeCp = JournalEnvelopeAdapter.fromControlPlaneEvent(
      2L,
      "cp-r2",
      1L,
      CpId,
      ControlPlaneEvent.RotationCommitted(RotationScope.AreaScope(AreaId("")), 9L, Set.empty, BaseTs + 2L)
    )
    assert(
      ReadSideFold.ingestEnvelope(sWo, badScopeCp) == ProjectionOutcome.Rejected(
        CoreRejectCodes.harmless(ReadSideRejectCodes.InvalidPayloadJson)
      )
    )
    assert(sWo.controlPlane.systemGeneration == 0L)

    // 4. Cross-lot CpBreakpointWaitEscalated ONLY mutates matching (workOrderId, lotId)
    val lotA = OriginalLotId("lot-esc-a")
    val lotB = OriginalLotId("lot-esc-b")
    val initA = JournalEnvelopeAdapter.fromLotEvent(
      1L,
      "lot-esc-a",
      1L,
      WoId,
      lotA,
      LotEvent.LotInitialized(
        lotA,
        LotId("lot-esc-a"),
        WoId,
        5L,
        500L,
        NodeA,
        ExecTok,
        SampleToken,
        65536L,
        128,
        BaseTs + 1L
      )
    )
    val initB = JournalEnvelopeAdapter.fromLotEvent(
      2L,
      "lot-esc-b",
      1L,
      WoId,
      lotB,
      LotEvent.LotInitialized(
        lotB,
        LotId("lot-esc-b"),
        WoId,
        5L,
        500L,
        NodeA,
        ExecTok,
        SampleToken,
        65536L,
        128,
        BaseTs + 2L
      )
    )
    val sharedHoldId = HoldId("bp-shared-entry-1")
    val parkA = JournalEnvelopeAdapter.fromLotEvent(
      3L,
      "lot-esc-a",
      2L,
      WoId,
      lotA,
      LotEvent.BreakpointDispatchParked(
        LotPendingDispatch(
          sharedHoldId,
          Set.empty,
          Vector.empty,
          NodeA,
          NodeB,
          ExecTok,
          5L,
          500L,
          None,
          None,
          countsTowardConservation = true,
          BaseTs + 3L
        ),
        Vector.empty,
        disarmsStepToNextOutcome = false,
        fromUncertainRework = false,
        BaseTs + 3L
      )
    )
    val parkB = JournalEnvelopeAdapter.fromLotEvent(
      4L,
      "lot-esc-b",
      2L,
      WoId,
      lotB,
      LotEvent.BreakpointDispatchParked(
        LotPendingDispatch(
          sharedHoldId,
          Set.empty,
          Vector.empty,
          NodeA,
          NodeB,
          ExecTok,
          5L,
          500L,
          None,
          None,
          countsTowardConservation = true,
          BaseTs + 4L
        ),
        Vector.empty,
        disarmsStepToNextOutcome = false,
        fromUncertainRework = false,
        BaseTs + 4L
      )
    )
    val escalateOnlyB = JournalEnvelopeAdapter.fromControlPlaneEvent(
      5L,
      "cp-r2",
      1L,
      CpId,
      ControlPlaneEvent.BreakpointWaitEscalated(
        WoId,
        LotId("lot-esc-b"),
        sharedHoldId,
        NodeA,
        BreakpointWaitEscalationLevel.Escalated60m,
        BaseTs + 4L,
        BaseTs + 5L
      )
    )
    val sEsc = Vector(initA, initB, parkA, parkB, escalateOnlyB).foldLeft(ReadSideProjectionState())(
      foldMustSucceed(_, _)
    )
    assert(sEsc.lots(lotA).pendingBreakpoints.head.escalationState == ReadSideConstants.EscalationNormal)
    assert(sEsc.lots(lotB).pendingBreakpoints.head.escalationState == ReadSideConstants.EscalationEscalated60m)

    // 5. Runner enforces replayed invariants clean even when custom SPI.verifyRebuildState() returns Right(true)
    val tmpDir = java.nio.file.Files.createTempDirectory("monarch-runner-spi-verify-")
    val settings = ReadSideProjectionSettings.create(30, 100, 5000, 50).fold(e => fail(s"$e"), identity)
    val underlying = openH2Store(tmpDir, settings)
    val naiveVerifySpi = new ReadSideStoreSpi {
      override def dialect: JdbcSqlDialect = underlying.dialect
      override def servingStatus(): Either[RejectCode, ReadSideServingStatus] = underlying.servingStatus()
      override def loadState(): Either[RejectCode, ReadSideProjectionState] = underlying.loadState()
      override def loadStateWithoutTimeline(): Either[RejectCode, ReadSideProjectionState] =
        underlying.loadStateWithoutTimeline()
      override def saveState(state: ReadSideProjectionState): Either[RejectCode, Unit] = underlying.saveState(state)
      override def getWorkOrder(workOrderId: WorkOrderId): Either[RejectCode, Option[WorkOrderView]] =
        underlying.getWorkOrder(workOrderId)
      override def listWorkOrders(limit: Int, offset: Int): Either[RejectCode, Vector[WorkOrderView]] =
        underlying.listWorkOrders(limit, offset)
      override def getLot(originalLotId: OriginalLotId): Either[RejectCode, Option[LotView]] =
        underlying.getLot(originalLotId)
      override def listLotsByWorkOrder(
          workOrderId: WorkOrderId,
          limit: Int,
          offset: Int
      ): Either[RejectCode, Vector[LotView]] = underlying.listLotsByWorkOrder(workOrderId, limit, offset)
      override def getControlPlane(): Either[RejectCode, ControlPlaneView] = underlying.getControlPlane()
      override def getEquipmentArea(areaId: AreaId): Either[RejectCode, Option[EquipmentAreaView]] =
        underlying.getEquipmentArea(areaId)
      override def listEquipmentAreas(): Either[RejectCode, Vector[EquipmentAreaView]] = underlying.listEquipmentAreas()
      override def queryTimelineByCorrelation(
          correlationId: String,
          fromSeq: Long,
          limit: Int
      ): Either[RejectCode, Vector[TimelineView]] = underlying.queryTimelineByCorrelation(correlationId, fromSeq, limit)
      override def queryTimelineByAggregate(
          aggregateId: String,
          fromSeq: Long,
          limit: Int
      ): Either[RejectCode, Vector[TimelineView]] = underlying.queryTimelineByAggregate(aggregateId, fromSeq, limit)
      override def pruneTimelineOlderThan(cutoffMillis: Long): Either[RejectCode, Int] =
        underlying.pruneTimelineOlderThan(cutoffMillis)
      override def listViolations(limit: Int, offset: Int): Either[RejectCode, Vector[InvariantViolationView]] =
        underlying.listViolations(limit, offset)
      override def listBranchesByLot(
          originalLotId: OriginalLotId,
          limit: Int,
          offset: Int
      ): Either[RejectCode, (Vector[SplitMergeEdge], Vector[BranchView])] =
        underlying.listBranchesByLot(originalLotId, limit, offset)
      override def getCustodyPool(
          poolId: net.imadz.monarch.persistence.custody.CustodyPoolId
      ): Either[RejectCode, Option[CustodyPoolView]] = underlying.getCustodyPool(poolId)
      override def listCustodyPools(
          boundAreaId: Option[AreaId],
          limit: Int,
          offset: Int
      ): Either[RejectCode, Vector[CustodyPoolView]] = underlying.listCustodyPools(boundAreaId, limit, offset)
      override def getDeliveryTransfer(
          transferId: net.imadz.monarch.persistence.custody.TransferId
      ): Either[RejectCode, Option[DeliveryTransferView]] = underlying.getDeliveryTransfer(transferId)
      override def listDeliveryTransfers(
          workOrderId: Option[WorkOrderId],
          stageFilter: Option[String],
          limit: Int,
          offset: Int
      ): Either[RejectCode, Vector[DeliveryTransferView]] =
        underlying.listDeliveryTransfers(workOrderId, stageFilter, limit, offset)
      override def getCustodyReBatch(
          reBatchId: net.imadz.monarch.persistence.custody.ReBatchId
      ): Either[RejectCode, Option[CustodyReBatchView]] = underlying.getCustodyReBatch(reBatchId)
      override def listCustodyReBatches(
          workOrderId: Option[WorkOrderId],
          limit: Int,
          offset: Int
      ): Either[RejectCode, Vector[CustodyReBatchView]] = underlying.listCustodyReBatches(workOrderId, limit, offset)
      override def beginRebuild(operatorId: String, reason: String): Either[RejectCode, ReadSideProjectionState] =
        underlying.beginRebuild(operatorId, reason)
      override def verifyRebuildState(): Either[RejectCode, Boolean] = Right(true) // Naive storage-only SPI!
      override def completeRebuild(replayVerified: Boolean): Either[RejectCode, ReadSideProjectionState] =
        underlying.completeRebuild(replayVerified)
      override def close(): Unit = underlying.close()
    }
    try {
      val badEnv = ProjectionEnvelope(
        1L,
        "cp-r2",
        1L,
        CpId,
        AggregateKind.ControlPlane,
        CpId,
        1,
        BaseTs + 1L,
        None,
        None,
        JournalEventPayload.Unknown("unknown.Event.v99", 99)
      )
      val haltedSource = new JournalEnvelopeAdapter(
        readAfter = (after, _) => Right(if (after == 0L) Vector(badEnv) else Vector.empty),
        readHead = () => Right(1L)
      )
      val runner = new ReadSideProjectionRunner(naiveVerifySpi, haltedSource, settings)
      val rebuildRes = runner.executeSingleSlotRebuild("op-r2", "must-reject-halted-replay", BaseTs + 20L)
      assert(
        rebuildRes == Left(CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionReplayVerificationFailed))
      )
      val afterFail = underlying.loadState().fold(e => fail(s"$e"), identity)
      assert(afterFail.lifecycle == ProjectionLifecycle.Halted(HaltCause.UnknownEventType))
    } finally {
      naiveVerifySpi.close()
    }
  }

  test(
    "Adversarial Regression 15 (Round 3 Defects 1-5): manual Uncertain rework, side-branch terminal close, I-9 non-revival, HostVerificationResolved I-8 epoch, and no split of Completed branch"
  ) {
    val cap = Capacity.create(100L, 16384L, 50L, 10).fold(e => fail(s"$e"), identity)
    val s0 = ReadSideFold.seedAreaCapacity(ReadSideProjectionState(), AreaIdVal, cap, BaseTs)
    val conwipLimit = WorkOrderConwipLimit.create(100L, Some(10000L)).fold(e => fail(s"$e"), v => v)
    val woAct = JournalEnvelopeAdapter.fromWorkOrderEvent(
      1L,
      "wo-r3",
      1L,
      WoId,
      WorkOrderEvent.WorkOrderActivated(
        ActivationKey("act-r3"),
        WoId,
        "fp-r3",
        None,
        conwipLimit,
        Some(10L),
        Some(1000L),
        BaseTs + 1L
      )
    )
    val lotInit = JournalEnvelopeAdapter.fromLotEvent(
      2L,
      "lot-r3",
      1L,
      WoId,
      OrigLotId,
      LotEvent.LotInitialized(
        OrigLotId,
        LotIdVal,
        WoId,
        10L,
        1000L,
        NodeA,
        ExecTok,
        SampleToken,
        4096L,
        16,
        BaseTs + 2L
      )
    )
    val dispPrimary = JournalEnvelopeAdapter.fromLotEvent(
      3L,
      "lot-r3",
      2L,
      WoId,
      OrigLotId,
      LotEvent.ProcessBatchDispatched(
        ProcessBatchId("pb-r3-main"),
        NodeA,
        ExecTok,
        10L,
        1000L,
        isDecisionPoint = false,
        countsTowardConservation = true,
        BaseTs + 3L
      )
    )
    val dispSide = JournalEnvelopeAdapter.fromLotEvent(
      4L,
      "lot-r3",
      3L,
      WoId,
      OrigLotId,
      LotEvent.ProcessBatchDispatched(
        ProcessBatchId("pb-r3-side"),
        NodeA,
        ExecTok,
        4L,
        400L,
        isDecisionPoint = false,
        countsTowardConservation = false,
        BaseTs + 4L
      )
    )
    val settleUncertain = JournalEnvelopeAdapter.fromLotEvent(
      5L,
      "lot-r3",
      4L,
      WoId,
      OrigLotId,
      LotEvent.FeedbackSettled(
        FeedbackId("fb-r3-unc"),
        Some(ProcessBatchId("pb-r3-main")),
        NodeA,
        SettlementClass.Uncertain,
        10L,
        1000L,
        fromManualDisposition = false,
        clearsDecisionTracking = false,
        closesLotTerminal = false,
        BaseTs + 5L,
        isTerminalSettlement = true
      )
    )
    // Defect 1: Manual rework disposition emits FeedbackSettled(fromManualDisposition=true, settlementClass=Uncertain, isTerminalSettlement=true default)
    val manualReworkUncertain = JournalEnvelopeAdapter.fromLotEvent(
      6L,
      "lot-r3",
      5L,
      WoId,
      OrigLotId,
      LotEvent.FeedbackSettled(
        FeedbackId(""),
        None,
        NodeA,
        SettlementClass.Uncertain,
        10L,
        1000L,
        fromManualDisposition = true,
        clearsDecisionTracking = false,
        closesLotTerminal = false,
        BaseTs + 6L
      )
    )
    val dispRework = JournalEnvelopeAdapter.fromLotEvent(
      7L,
      "lot-r3",
      6L,
      WoId,
      OrigLotId,
      LotEvent.ProcessBatchDispatched(
        ProcessBatchId("pb-r3-rework"),
        NodeA,
        ExecTok,
        10L,
        1000L,
        isDecisionPoint = false,
        countsTowardConservation = true,
        BaseTs + 7L
      )
    )
    // Settle non-conservation side branch pb-r3-side cleanly before terminal close (unsettled side branch halts I-1, see Regression 18)
    val settleSide = JournalEnvelopeAdapter.fromLotEvent(
      8L,
      "lot-r3",
      7L,
      WoId,
      OrigLotId,
      LotEvent.FeedbackSettled(
        FeedbackId("fb-r3-side"),
        Some(ProcessBatchId("pb-r3-side")),
        NodeA,
        SettlementClass.Succeeded,
        4L,
        400L,
        fromManualDisposition = false,
        clearsDecisionTracking = false,
        closesLotTerminal = false,
        BaseTs + 8L,
        isTerminalSettlement = true
      )
    )
    val settleClose = JournalEnvelopeAdapter.fromLotEvent(
      9L,
      "lot-r3",
      8L,
      WoId,
      OrigLotId,
      LotEvent.FeedbackSettled(
        FeedbackId("fb-r3-close"),
        Some(ProcessBatchId("pb-r3-rework")),
        NodeA,
        SettlementClass.Succeeded,
        10L,
        1000L,
        fromManualDisposition = false,
        clearsDecisionTracking = false,
        closesLotTerminal = true,
        BaseTs + 9L,
        isTerminalSettlement = true
      )
    )
    val sClosed = Vector(
      woAct,
      lotInit,
      dispPrimary,
      dispSide,
      settleUncertain,
      manualReworkUncertain,
      dispRework,
      settleSide,
      settleClose
    ).foldLeft(s0)(foldMustSucceed(_, _))
    assert(sClosed.lots(OrigLotId).lotPhase == ReadSideConstants.PhaseTerminal)
    assert(sClosed.lots(OrigLotId).activeProcessBatches.isEmpty)
    assert(InvariantValidator.findFirstBreach(sClosed) == None)

    // Defect 3 (Lot I-9): post-terminal LotTokenUpdated trips I-9
    val postTermToken = JournalEnvelopeAdapter.fromLotEvent(
      10L,
      "lot-r3",
      9L,
      WoId,
      OrigLotId,
      LotEvent.LotTokenUpdated(SampleToken, closesLotTerminal = false, BaseTs + 10L)
    )
    val sLotRevived = foldMustSucceed(sClosed, postTermToken)
    assert(InvariantValidator.findFirstBreach(sLotRevived).map(_.invariantCode) == Some(ReadSideConstants.InvariantI9))

    // Defect 3 (WorkOrder I-9): post-tombstone FeederCursorAdvanced trips I-9
    val woTermR3 = JournalEnvelopeAdapter.fromWorkOrderEvent(
      10L,
      "wo-r3",
      2L,
      WoId,
      WorkOrderEvent.WorkOrderPhaseChanged(WorkOrderPhase.Terminal("rcpt-r3", BaseTs + 10L), BaseTs + 10L)
    )
    val woTomb = JournalEnvelopeAdapter.fromWorkOrderEvent(
      11L,
      "wo-r3",
      3L,
      WoId,
      WorkOrderEvent.WorkOrderTombstoned(
        ActivationTombstone(ActivationKey("act-r3"), WoId, "fp-r3", "rcpt-r3", BaseTs + 11L),
        BaseTs + 11L
      )
    )
    val woFeederAfterTomb = JournalEnvelopeAdapter.fromWorkOrderEvent(
      12L,
      "wo-r3",
      4L,
      WoId,
      WorkOrderEvent.FeederCursorAdvanced(
        ReadSideConstants.OutcomeDispatched,
        FeederBlockedBy.None,
        FeederCursor("k-r3", 2L),
        Some(PbId),
        Some("item-r3"),
        1L,
        100L,
        64L,
        None,
        BaseTs + 11L
      )
    )
    val sWoTombCleanR3 = Vector(woTermR3, woTomb).foldLeft(sClosed)(foldMustSucceed(_, _))
    assert(InvariantValidator.findFirstBreach(sWoTombCleanR3).isEmpty)
    val sWoRevived = foldMustSucceed(sWoTombCleanR3, woFeederAfterTomb)
    assert(InvariantValidator.findFirstBreach(sWoRevived).map(_.invariantCode) == Some(ReadSideConstants.InvariantI9))

    // Defect 4: HostVerificationResolved enforces Occupied + matching (eabId, taskRunEpoch) and invalidates epoch on ConfirmedNotStarted
    val prep = JournalEnvelopeAdapter.fromEquipmentHostEvent(
      1L,
      "host-r3",
      1L,
      AreaIdVal,
      EqId,
      WoId.value,
      EquipmentHostEvent.PrepareRequested(
        EqId,
        AreaIdVal,
        EabId,
        WoId,
        LotIdVal,
        PbId,
        NodeA,
        3L,
        1L,
        TokenGenerations(0L, 0L, 0L, 0L),
        SamplePayload,
        BaseTs + 1L
      )
    )
    val wrongEpochVerify = JournalEnvelopeAdapter.fromEquipmentHostEvent(
      2L,
      "host-r3",
      2L,
      AreaIdVal,
      EqId,
      WoId.value,
      EquipmentHostEvent.VerificationResolved(
        EqId,
        AreaIdVal,
        EabId,
        99L,
        2L,
        VerificationResolution.ConfirmedNotStarted,
        "op-r3",
        "wrong-epoch",
        BaseTs + 2L,
        None
      )
    )
    val sHostBadEpoch = Vector(prep, wrongEpochVerify).foldLeft(s0)(foldMustSucceed(_, _))
    assert(
      InvariantValidator.findFirstBreach(sHostBadEpoch).map(_.invariantCode) == Some(ReadSideConstants.InvariantI8)
    )
    val validVerify = JournalEnvelopeAdapter.fromEquipmentHostEvent(
      2L,
      "host-r3",
      2L,
      AreaIdVal,
      EqId,
      WoId.value,
      EquipmentHostEvent.VerificationResolved(
        EqId,
        AreaIdVal,
        EabId,
        3L,
        2L,
        VerificationResolution.ConfirmedNotStarted,
        "op-r3",
        "confirmed-not-started",
        BaseTs + 2L,
        None
      )
    )
    val sHostVerified = Vector(prep, validVerify).foldLeft(s0)(foldMustSucceed(_, _))
    assert(InvariantValidator.findFirstBreach(sHostVerified) == None)
    assert(sHostVerified.invariantWitness.invalidatedTaskEpochs.get(EqId).exists(_.contains(3L)))

    // Defect 5: Splitting a Completed terminal branch is rejected with PROJECTION_TARGET_ENTRY_NOT_FOUND
    val settleNotTerminal = JournalEnvelopeAdapter.fromLotEvent(
      4L,
      "lot-r3",
      3L,
      WoId,
      OrigLotId,
      LotEvent.FeedbackSettled(
        FeedbackId("fb-r3-settled"),
        Some(ProcessBatchId("pb-r3-main")),
        NodeA,
        SettlementClass.Succeeded,
        10L,
        1000L,
        fromManualDisposition = false,
        clearsDecisionTracking = false,
        closesLotTerminal = false,
        BaseTs + 4L,
        isTerminalSettlement = true
      )
    )
    val sSettledBranch = Vector(woAct, lotInit, dispPrimary, settleNotTerminal).foldLeft(s0)(foldMustSucceed(_, _))
    val completedBranchId = sSettledBranch.branches.values
      .find(b => b.originalLotId == OrigLotId && b.isTerminalStatus)
      .map(_.branchId)
      .getOrElse(fail("Expected terminal branch"))
    val splitCompleted = JournalEnvelopeAdapter.fromLotEvent(
      5L,
      "lot-r3",
      4L,
      WoId,
      OrigLotId,
      LotEvent.LotSplit(
        completedBranchId,
        Vector(BranchId("br-r3-c1"), BranchId("br-r3-c2")),
        ForkId("fork-r3"),
        10L,
        1000L,
        countsTowardConservation = true,
        1L,
        BaseTs + 5L
      )
    )
    assert(
      ReadSideFold.ingestEnvelope(sSettledBranch, splitCompleted) ==
        ProjectionOutcome.Rejected(CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionTargetEntryNotFound))
    )
  }

  test(
    "Adversarial Regression 16 (Round 4 Defects 1-5): U-3 catch-up I-5, settled JoinWait/Join I-10, BreakpointDisposition I-6, cross-WO activationKey I-9, and 17-host-event taskRunEpoch I-8"
  ) {
    val area1 = AreaId("area-r4-1")
    val area2 = AreaId("area-r4-2")
    val fenceConfirm = BarrierFenceConfirmation.OldTokensExpired("verified-ttl-r4")

    // --- Defect 1: U-3 excluded-area monotonic catch-up MUST NOT trigger false-positive I-5 ---
    val cpInit1 = JournalEnvelopeAdapter.fromControlPlaneEvent(
      1L,
      s"cp-$CpId",
      1L,
      CpId,
      ControlPlaneEvent.RotationInitiated(
        RotationScope.SystemScope,
        1L,
        Set(area1, area2),
        BaseTs + 60000L,
        "op-r4",
        "rot-1",
        BaseTs + 1L
      )
    )
    val area1Sync1 = JournalEnvelopeAdapter.fromEquipmentManagerEvent(
      2L,
      s"area-${area1.value}",
      1L,
      area1,
      WoId.value,
      EquipmentManagerEvent.AreaGenerationSynced(
        UpdateAuthoritativeGeneration(
          RotationScope.SystemScope,
          1L,
          SampleProof,
          Instant.ofEpochMilli(BaseTs + 2L),
          None
        ),
        Vector(EqId),
        BaseTs + 2L
      )
    )
    val sAfterArea1Sync1 = Vector(cpInit1, area1Sync1).foldLeft(ReadSideProjectionState())(foldMustSucceed(_, _))
    // AreaGenerationSynced MUST NOT prematurely mutate committed ControlPlaneView.systemGeneration
    assert(sAfterArea1Sync1.controlPlane.systemGeneration == 0L)
    assert(InvariantValidator.findFirstBreach(sAfterArea1Sync1).isEmpty)

    val cpAck1 = JournalEnvelopeAdapter.fromControlPlaneEvent(
      3L,
      s"cp-$CpId",
      2L,
      CpId,
      ControlPlaneEvent.AreaRotationAckRecorded(area1, 1L, BaseTs + 3L)
    )
    val cpUnlock1 = JournalEnvelopeAdapter.fromControlPlaneEvent(
      4L,
      s"cp-$CpId",
      3L,
      CpId,
      ControlPlaneEvent.RotationBarrierUnlockedManually(
        RotationScope.SystemScope,
        1L,
        Set(area2),
        fenceConfirm,
        "op-r4",
        "exclude-area2",
        BaseTs + 4L
      )
    )
    val cpInit2 = JournalEnvelopeAdapter.fromControlPlaneEvent(
      5L,
      s"cp-$CpId",
      4L,
      CpId,
      ControlPlaneEvent.RotationInitiated(
        RotationScope.SystemScope,
        2L,
        Set(area1),
        BaseTs + 120000L,
        "op-r4",
        "rot-2",
        BaseTs + 5L
      )
    )
    val area1Sync2 = JournalEnvelopeAdapter.fromEquipmentManagerEvent(
      6L,
      s"area-${area1.value}",
      2L,
      area1,
      WoId.value,
      EquipmentManagerEvent.AreaGenerationSynced(
        UpdateAuthoritativeGeneration(
          RotationScope.SystemScope,
          2L,
          SampleProof,
          Instant.ofEpochMilli(BaseTs + 6L),
          None
        ),
        Vector(EqId),
        BaseTs + 6L
      )
    )
    val cpCommit2 = JournalEnvelopeAdapter.fromControlPlaneEvent(
      7L,
      s"cp-$CpId",
      5L,
      CpId,
      ControlPlaneEvent.RotationCommitted(RotationScope.SystemScope, 2L, Set(area1), BaseTs + 7L)
    )
    val area2CatchUp1 = JournalEnvelopeAdapter.fromEquipmentManagerEvent(
      8L,
      s"area-${area2.value}",
      1L,
      area2,
      WoId.value,
      EquipmentManagerEvent.AreaGenerationSynced(
        UpdateAuthoritativeGeneration(
          RotationScope.SystemScope,
          1L,
          SampleProof,
          Instant.ofEpochMilli(BaseTs + 8L),
          None
        ),
        Vector(EqId),
        BaseTs + 8L
      )
    )
    val sAfterCatchUp =
      Vector(cpAck1, cpUnlock1, cpInit2, area1Sync2, cpCommit2, area2CatchUp1)
        .foldLeft(sAfterArea1Sync1)(foldMustSucceed(_, _))
    assert(sAfterCatchUp.controlPlane.systemGeneration == 2L)
    assert(sAfterCatchUp.invariantWitness.areaSyncedGenByScope.get(area2).flatMap(_.get("system")) == Some(1L))
    assert(InvariantValidator.findFirstBreach(sAfterCatchUp).isEmpty)

    // --- Defect 2: Settled terminal branches MUST NOT be resurrected by LotJoinWaitRecorded or LotJoined(closesLotTerminal=false) ---
    val origJoin = OriginalLotId("lot-r4-join")
    val lotJoinId = LotId("lot-r4-join-id")
    val pbJ1 = ProcessBatchId("pb-r4-j1")
    val pbJ2 = ProcessBatchId("pb-r4-j2")
    val bizHold = LotHoldEntry(HoldId("hold-biz-r4"), ReasonCode("RISK_HOLD"), SampleAttribution, BaseTs + 10L)
    val joinSeq = Vector(
      JournalEnvelopeAdapter.fromLotEvent(
        1L,
        "lot-r4-j",
        1L,
        WoId,
        origJoin,
        LotEvent.LotInitialized(
          origJoin,
          lotJoinId,
          WoId,
          10L,
          1000L,
          NodeA,
          ExecTok,
          SampleToken,
          65536L,
          128,
          BaseTs + 1L
        )
      ),
      JournalEnvelopeAdapter.fromLotEvent(
        2L,
        "lot-r4-j",
        2L,
        WoId,
        origJoin,
        LotEvent.LotSplit(
          BranchId(s"br-${origJoin.value}-root"),
          Vector(BranchId("br-r4-c1"), BranchId("br-r4-c2")),
          ForkId("fk-r4"),
          10L,
          1000L,
          countsTowardConservation = true,
          1L,
          BaseTs + 2L
        )
      ),
      JournalEnvelopeAdapter.fromLotEvent(
        3L,
        "lot-r4-j",
        3L,
        WoId,
        origJoin,
        LotEvent.ProcessBatchDispatched(pbJ1, NodeA, ExecTok, 5L, 500L, false, true, BaseTs + 3L)
      ),
      JournalEnvelopeAdapter.fromLotEvent(
        4L,
        "lot-r4-j",
        4L,
        WoId,
        origJoin,
        LotEvent.FeedbackSettled(
          FeedbackId("fb-r4-j1"),
          Some(pbJ1),
          NodeA,
          SettlementClass.Succeeded,
          5L,
          500L,
          fromManualDisposition = false,
          clearsDecisionTracking = false,
          closesLotTerminal = false,
          BaseTs + 4L,
          isTerminalSettlement = true
        )
      ),
      JournalEnvelopeAdapter.fromLotEvent(
        5L,
        "lot-r4-j",
        5L,
        WoId,
        origJoin,
        LotEvent.LotJoinWaitRecorded(ForkId("fk-r4"), Vector(BranchId("br-r4-c1")), BaseTs + 5L)
      )
    )
    val sAfterJoinWait = joinSeq.foldLeft(ReadSideProjectionState())(foldMustSucceed(_, _))
    assert(sAfterJoinWait.branches(BranchId("br-r4-c1")).status == ReadSideConstants.BranchStatusCompleted)
    assert(InvariantValidator.findFirstBreach(sAfterJoinWait).isEmpty)

    // Case B: settle br-r4-c2 while orthogonal business hold is active, then LotJoined(closesLotTerminal=false)
    val joinCloseHoldSeq = Vector(
      JournalEnvelopeAdapter.fromLotEvent(
        6L,
        "lot-r4-j",
        6L,
        WoId,
        origJoin,
        LotEvent.LotHeld(bizHold, marksDecisionTimedOut = false, BaseTs + 6L)
      ),
      JournalEnvelopeAdapter.fromLotEvent(
        7L,
        "lot-r4-j",
        7L,
        WoId,
        origJoin,
        LotEvent.ProcessBatchDispatched(pbJ2, NodeA, ExecTok, 5L, 500L, false, true, BaseTs + 7L)
      ),
      JournalEnvelopeAdapter.fromLotEvent(
        8L,
        "lot-r4-j",
        8L,
        WoId,
        origJoin,
        LotEvent.FeedbackSettled(
          FeedbackId("fb-r4-j2"),
          Some(pbJ2),
          NodeA,
          SettlementClass.Succeeded,
          5L,
          500L,
          fromManualDisposition = false,
          clearsDecisionTracking = false,
          closesLotTerminal = false,
          BaseTs + 8L,
          isTerminalSettlement = true
        )
      ),
      JournalEnvelopeAdapter.fromLotEvent(
        9L,
        "lot-r4-j",
        9L,
        WoId,
        origJoin,
        LotEvent.LotJoined(
          Vector(BranchId("br-r4-c1"), BranchId("br-r4-c2")),
          BranchId("br-r4-joined"),
          10L,
          1000L,
          closesLotTerminal = false,
          BaseTs + 9L
        )
      )
    )
    val sAfterJoinedUnderHold = joinCloseHoldSeq.foldLeft(sAfterJoinWait)(foldMustSucceed(_, _))
    assert(sAfterJoinedUnderHold.lots(origJoin).lotPhase == ReadSideConstants.PhaseActive)
    assert(sAfterJoinedUnderHold.branches(BranchId("br-r4-joined")).status == ReadSideConstants.BranchStatusCompleted)
    assert(InvariantValidator.findFirstBreach(sAfterJoinedUnderHold).isEmpty)

    // Mixed live + terminal branch join (closesLotTerminal=false) preserves both terminal and live conservation totals
    val sMixedJoin = foldMustSucceed(
      sAfterJoinWait,
      JournalEnvelopeAdapter.fromLotEvent(
        6L,
        "lot-r4-j",
        6L,
        WoId,
        origJoin,
        LotEvent.LotJoined(
          Vector(BranchId("br-r4-c1"), BranchId("br-r4-c2")),
          BranchId("br-r4-mixed"),
          10L,
          1000L,
          closesLotTerminal = false,
          BaseTs + 6L
        )
      )
    )
    assert(sMixedJoin.branches(BranchId("br-r4-mixed")).status == ReadSideConstants.BranchStatusActive)
    assert(sMixedJoin.branches(BranchId("br-r4-mixed")).itemCount == 5L)
    assert(InvariantValidator.findFirstBreach(sMixedJoin).isEmpty)

    // --- Defect 3: BreakpointDispositionApplied clearing an orthogonal business hold MUST trigger I-6 ---
    val origI6 = OriginalLotId("lot-r4-i6")
    val bpHoldR4 = LotHoldEntry(HoldId("hold-bp-r4"), ReasonCode.Breakpoint, SampleBpAttribution, BaseTs + 2L)
    val pendingBpR4 = LotPendingDispatch(
      primaryHoldId = bpHoldR4.holdId,
      associatedHoldIds = Set(bpHoldR4.holdId),
      ruleIds = Vector(BreakpointRuleId("bpr-r4")),
      sourceNode = NodeA,
      targetNode = NodeB,
      executionTokenId = ExecTok,
      itemCount = 4L,
      amountMinor = 400L,
      sourceProcessBatchId = None,
      sourceFeedbackId = None,
      countsTowardConservation = true,
      parkedAtMillis = BaseTs + 3L,
      isDecisionPoint = false
    )
    val sI6Setup = Vector(
      JournalEnvelopeAdapter.fromLotEvent(
        1L,
        "lot-r4-i6",
        1L,
        WoId,
        origI6,
        LotEvent.LotInitialized(
          origI6,
          LotId("lot-r4-i6-id"),
          WoId,
          10L,
          1000L,
          NodeA,
          ExecTok,
          SampleToken,
          65536L,
          128,
          BaseTs + 1L
        )
      ),
      JournalEnvelopeAdapter.fromLotEvent(
        2L,
        "lot-r4-i6",
        2L,
        WoId,
        origI6,
        LotEvent.LotHeld(bizHold, marksDecisionTimedOut = false, BaseTs + 2L)
      ),
      JournalEnvelopeAdapter.fromLotEvent(
        3L,
        "lot-r4-i6",
        3L,
        WoId,
        origI6,
        LotEvent.BreakpointDispatchParked(pendingBpR4, Vector(bpHoldR4), false, false, BaseTs + 3L)
      )
    ).foldLeft(ReadSideProjectionState())(foldMustSucceed(_, _))
    assert(InvariantValidator.findFirstBreach(sI6Setup).isEmpty)

    val badDispClearsBiz = JournalEnvelopeAdapter.fromLotEvent(
      4L,
      "lot-r4-i6",
      4L,
      WoId,
      origI6,
      LotEvent.BreakpointDispositionApplied(
        bpHoldR4.holdId,
        Vector(bpHoldR4.holdId, bizHold.holdId),
        countsTowardConservation = true,
        isTerminalOutcome = false,
        4L,
        400L,
        closesLotTerminal = false,
        SampleBpAttribution,
        BaseTs + 4L,
        Some(NodeB)
      )
    )
    val sI6Breach = foldMustSucceed(sI6Setup, badDispClearsBiz)
    assert(InvariantValidator.findFirstBreach(sI6Breach).map(_.invariantCode) == Some(ReadSideConstants.InvariantI6))

    // --- Defect 4: I-9 activationKey collision & post-tombstone revival across distinct workOrderIds ---
    val conwipR4 = WorkOrderConwipLimit.create(100L, Some(10000L)).fold(e => fail(s"$e"), identity)
    val wo1 = WorkOrderId("wo-r4-1")
    val wo2 = WorkOrderId("wo-r4-2")
    val wo3 = WorkOrderId("wo-r4-3")
    val akShared = ActivationKey("ak-r4-shared")
    val actWo1 = JournalEnvelopeAdapter.fromWorkOrderEvent(
      1L,
      "wo-r4-1",
      1L,
      wo1,
      WorkOrderEvent.WorkOrderActivated(
        akShared,
        wo1,
        "fp-r4-same",
        None,
        conwipR4,
        Some(10L),
        Some(1000L),
        BaseTs + 1L
      )
    )
    val sWo1 = foldMustSucceed(ReadSideProjectionState(), actWo1)
    assert(InvariantValidator.findFirstBreach(sWo1).isEmpty)

    // Idempotent duplicate on same workOrderId with same (activationKey, paramFingerprint) while Active stays clean
    val actWo1Dup = JournalEnvelopeAdapter.fromWorkOrderEvent(
      2L,
      "wo-r4-1",
      2L,
      wo1,
      WorkOrderEvent.WorkOrderActivated(
        akShared,
        wo1,
        "fp-r4-same",
        None,
        conwipR4,
        Some(10L),
        Some(1000L),
        BaseTs + 2L
      )
    )
    val sWo1Dup = foldMustSucceed(sWo1, actWo1Dup)
    assert(InvariantValidator.findFirstBreach(sWo1Dup).isEmpty)

    // Distinct workOrderId sharing same (activationKey, paramFingerprint) MUST trigger I-9
    val actWo2Collision = JournalEnvelopeAdapter.fromWorkOrderEvent(
      2L,
      "wo-r4-2",
      1L,
      wo2,
      WorkOrderEvent.WorkOrderActivated(
        akShared,
        wo2,
        "fp-r4-same",
        None,
        conwipR4,
        Some(10L),
        Some(1000L),
        BaseTs + 2L
      )
    )
    val sWo2Collision = foldMustSucceed(sWo1, actWo2Collision)
    assert(
      InvariantValidator.findFirstBreach(sWo2Collision).map(_.invariantCode) == Some(ReadSideConstants.InvariantI9)
    )

    // Tombstoned workOrderId revived under distinct workOrderId with same (activationKey, paramFingerprint) MUST trigger I-9
    val termWo1 = JournalEnvelopeAdapter.fromWorkOrderEvent(
      2L,
      "wo-r4-1",
      2L,
      wo1,
      WorkOrderEvent.WorkOrderPhaseChanged(WorkOrderPhase.Terminal("rcpt-r4", BaseTs + 2L), BaseTs + 2L)
    )
    val tombWo1 = JournalEnvelopeAdapter.fromWorkOrderEvent(
      3L,
      "wo-r4-1",
      3L,
      wo1,
      WorkOrderEvent.WorkOrderTombstoned(
        ActivationTombstone(akShared, wo1, "fp-r4-same", "rcpt-r4", BaseTs + 3L),
        BaseTs + 3L
      )
    )
    val actWo3Revive = JournalEnvelopeAdapter.fromWorkOrderEvent(
      4L,
      "wo-r4-3",
      1L,
      wo3,
      WorkOrderEvent.WorkOrderActivated(
        akShared,
        wo3,
        "fp-r4-same",
        None,
        conwipR4,
        Some(10L),
        Some(1000L),
        BaseTs + 4L
      )
    )
    val sWo1Tomb = Vector(termWo1, tombWo1).foldLeft(sWo1)(foldMustSucceed(_, _))
    assert(InvariantValidator.findFirstBreach(sWo1Tomb).isEmpty)
    val sWo3Revived = foldMustSucceed(sWo1Tomb, actWo3Revive)
    assert(InvariantValidator.findFirstBreach(sWo3Revived).map(_.invariantCode) == Some(ReadSideConstants.InvariantI9))

    // --- Defect 5: All 17 EquipmentHostEvent adapters preserve (equipmentAreaBatchId, taskRunEpoch) & I-8 enforces epoch invalidation ---
    val eab1 = EquipmentAreaBatchId("eab-r4-1")
    val eab2 = EquipmentAreaBatchId("eab-r4-2")
    val host17Events: Vector[EquipmentHostEvent] = Vector(
      EquipmentHostEvent.PrepareSucceeded(eab1, 7L, 1L, BaseTs + 1L),
      EquipmentHostEvent.PrepareRejected(
        eab1,
        7L,
        2L,
        CoreRejectCodes.harmless("REJ"),
        PrepareFailureDisposition.RetrySameStep,
        BaseTs + 2L
      ),
      EquipmentHostEvent.StartRequested(eab1, 7L, 3L, BaseTs + 3L),
      EquipmentHostEvent.Started(eab1, 7L, 4L, Some(ExternalTicketRef("tkt-r4")), BaseTs + 4L),
      EquipmentHostEvent.StartFailed(
        eab1,
        7L,
        5L,
        CoreRejectCodes.dangerousKeepAlive("SF"),
        feedbackEnvelope("fb-r4-sf", HostCompletionKind.UncertainFault, BaseTs + 5L),
        BaseTs + 5L
      ),
      EquipmentHostEvent.PauseRequested(eab1, 7L, 6L, BaseTs + 6L),
      EquipmentHostEvent.Paused(eab1, 7L, 7L, BaseTs + 7L),
      EquipmentHostEvent
        .PauseFailed(eab1, 7L, 8L, CoreRejectCodes.harmless("PF"), enterVerification = false, BaseTs + 8L),
      EquipmentHostEvent.ResumeRequested(eab1, 7L, 9L, BaseTs + 9L),
      EquipmentHostEvent.Resumed(eab1, 7L, 10L, BaseTs + 10L),
      EquipmentHostEvent
        .ResumeFailed(eab1, 7L, 11L, CoreRejectCodes.harmless("RF"), enterVerification = false, BaseTs + 11L),
      EquipmentHostEvent.GracefulStopRequested(eab1, 7L, 12L, BaseTs + 12L),
      EquipmentHostEvent.GracefulStopFailed(
        eab1,
        7L,
        13L,
        CoreRejectCodes.dangerousKeepAlive("GSF"),
        enterVerification = true,
        BaseTs + 13L
      ),
      EquipmentHostEvent.AbortRequested(eab1, 7L, 14L, BaseTs + 14L),
      EquipmentHostEvent.AbortFailed(eab1, 7L, 15L, CoreRejectCodes.dangerousKeepAlive("AF"), BaseTs + 15L),
      EquipmentHostEvent.TransitionTimedOutRecorded(
        EqId,
        AreaIdVal,
        eab1,
        7L,
        16L,
        EquipmentState.Aborting,
        "TO",
        BaseTs + 16L
      ),
      EquipmentHostEvent.HeartbeatLostRecorded(EqId, AreaIdVal, eab1, 7L, "hb-r4", BaseTs + 17L)
    )
    host17Events.zipWithIndex.foreach { case (ev, idx) =>
      val env = JournalEnvelopeAdapter.fromEquipmentHostEvent(
        idx.toLong + 1L,
        "host-check",
        idx.toLong + 1L,
        AreaIdVal,
        EqId,
        WoId.value,
        ev
      )
      env.payload match {
        case JournalEventPayload.Host(_, _, hostEv) =>
          assert(JournalEventMetadata.hostEquipmentAreaBatchId(hostEv) == Some(eab1))
        case other =>
          fail(s"Expected JournalEventPayload.Host, got $other")
      }
    }

    val capR4 = Capacity.create(100L, 16384L, 50L, 10).fold(e => fail(s"$e"), identity)
    val sHostBase = ReadSideFold.seedAreaCapacity(ReadSideProjectionState(), AreaIdVal, capR4, BaseTs)

    // 5a: PrepareRejected(ReleaseToAvailable) invalidates taskRunEpoch=1 and blocks stale Started(eab1, 1)
    val sAfterPrepRej = Vector(
      JournalEnvelopeAdapter.fromEquipmentHostEvent(
        1L,
        "host-r4-a",
        1L,
        AreaIdVal,
        EqId,
        WoId.value,
        EquipmentHostEvent.PrepareRequested(
          EqId,
          AreaIdVal,
          eab1,
          WoId,
          LotIdVal,
          PbId,
          NodeA,
          1L,
          1L,
          TokenGenerations(0L, 0L, 0L, 0L),
          SamplePayload,
          BaseTs + 1L
        )
      ),
      JournalEnvelopeAdapter.fromEquipmentHostEvent(
        2L,
        "host-r4-a",
        2L,
        AreaIdVal,
        EqId,
        WoId.value,
        EquipmentHostEvent.PrepareRejected(
          eab1,
          1L,
          2L,
          CoreRejectCodes.harmless("REJ_REL"),
          PrepareFailureDisposition.RetrySameStep,
          BaseTs + 2L
        )
      )
    ).foldLeft(sHostBase)(foldMustSucceed(_, _))
    assert(InvariantValidator.findFirstBreach(sAfterPrepRej).isEmpty)
    assert(sAfterPrepRej.invariantWitness.invalidatedTaskEpochs.get(EqId).exists(_.contains(1L)))
    assert(sAfterPrepRej.areas(AreaIdVal).units.head.occupancyPhase == ReadSideConstants.OccAvailable)

    val sStaleAfterPrepRej = foldMustSucceed(
      sAfterPrepRej,
      JournalEnvelopeAdapter.fromEquipmentHostEvent(
        3L,
        "host-r4-a",
        3L,
        AreaIdVal,
        EqId,
        WoId.value,
        EquipmentHostEvent.Started(eab1, 1L, 3L, Some(ExternalTicketRef("stale-tkt")), BaseTs + 3L)
      )
    )
    assert(sStaleAfterPrepRej.areas(AreaIdVal).units.head.executionState == ReadSideConstants.ExecIdle)
    assert(
      InvariantValidator.findFirstBreach(sStaleAfterPrepRej).map(_.invariantCode) == Some(ReadSideConstants.InvariantI8)
    )

    // 5b: Departed (eab1, epoch=1) -> stale HeartbeatLostRecorded on Available unit MUST NOT mutate unit & MUST trigger I-8
    val sAfterDepart1 = Vector(
      JournalEnvelopeAdapter.fromEquipmentHostEvent(
        1L,
        "host-r4-b",
        1L,
        AreaIdVal,
        EqId,
        WoId.value,
        EquipmentHostEvent.PrepareRequested(
          EqId,
          AreaIdVal,
          eab1,
          WoId,
          LotIdVal,
          PbId,
          NodeA,
          1L,
          1L,
          TokenGenerations(0L, 0L, 0L, 0L),
          SamplePayload,
          BaseTs + 1L
        )
      ),
      JournalEnvelopeAdapter.fromEquipmentHostEvent(
        2L,
        "host-r4-b",
        2L,
        AreaIdVal,
        EqId,
        WoId.value,
        EquipmentHostEvent.ProcessingCompletedRecorded(
          EqId,
          AreaIdVal,
          eab1,
          1L,
          2L,
          feedbackEnvelope("fb-r4-done", HostCompletionKind.TerminalReport, BaseTs + 2L),
          BaseTs + 2L
        )
      ),
      JournalEnvelopeAdapter.fromEquipmentHostEvent(
        3L,
        "host-r4-b",
        3L,
        AreaIdVal,
        EqId,
        WoId.value,
        EquipmentHostEvent.MaterialDepartedRecorded(
          EqId,
          AreaIdVal,
          eab1,
          1L,
          needsPostConditioning = false,
          BaseTs + 3L
        )
      )
    ).foldLeft(sHostBase)(foldMustSucceed(_, _))
    assert(InvariantValidator.findFirstBreach(sAfterDepart1).isEmpty)

    val sStaleHbOnAvailable = foldMustSucceed(
      sAfterDepart1,
      JournalEnvelopeAdapter.fromEquipmentHostEvent(
        4L,
        "host-r4-b",
        4L,
        AreaIdVal,
        EqId,
        WoId.value,
        EquipmentHostEvent.HeartbeatLostRecorded(EqId, AreaIdVal, eab1, 1L, "stale-hb", BaseTs + 4L)
      )
    )
    assert(sStaleHbOnAvailable.areas(AreaIdVal).units.head.heartbeatLost == false)
    assert(
      InvariantValidator.findFirstBreach(sStaleHbOnAvailable).map(_.invariantCode) ==
        Some(ReadSideConstants.InvariantI8)
    )

    // 5c: Live (eab2, epoch=2) running -> stale StartFailed(eab1, epoch=1) MUST NOT corrupt live unit & MUST trigger I-8
    val sLiveEpoch2 = Vector(
      JournalEnvelopeAdapter.fromEquipmentHostEvent(
        4L,
        "host-r4-b",
        4L,
        AreaIdVal,
        EqId,
        WoId.value,
        EquipmentHostEvent.PrepareRequested(
          EqId,
          AreaIdVal,
          eab2,
          WoId,
          LotIdVal,
          PbId2,
          NodeA,
          2L,
          3L,
          TokenGenerations(0L, 0L, 0L, 0L),
          SamplePayload,
          BaseTs + 4L
        )
      ),
      JournalEnvelopeAdapter.fromEquipmentHostEvent(
        5L,
        "host-r4-b",
        5L,
        AreaIdVal,
        EqId,
        WoId.value,
        EquipmentHostEvent.Started(eab2, 2L, 4L, Some(ExternalTicketRef("live-tkt-2")), BaseTs + 5L)
      )
    ).foldLeft(sAfterDepart1)(foldMustSucceed(_, _))
    assert(InvariantValidator.findFirstBreach(sLiveEpoch2).isEmpty)
    val liveUnitBefore = sLiveEpoch2.areas(AreaIdVal).units.head

    val sStaleStartFailOnLive2 = foldMustSucceed(
      sLiveEpoch2,
      JournalEnvelopeAdapter.fromEquipmentHostEvent(
        6L,
        "host-r4-b",
        6L,
        AreaIdVal,
        EqId,
        WoId.value,
        EquipmentHostEvent.StartFailed(
          eab1,
          1L,
          5L,
          CoreRejectCodes.dangerousKeepAlive("STALE_SF"),
          feedbackEnvelope("fb-r4-stale-sf", HostCompletionKind.UncertainFault, BaseTs + 6L),
          BaseTs + 6L
        )
      )
    )
    val liveUnitAfter = sStaleStartFailOnLive2.areas(AreaIdVal).units.head
    assert(liveUnitAfter.executionState == ReadSideConstants.ExecRunning)
    assert(liveUnitAfter.verificationRequired == false)
    assert(liveUnitAfter.pendingOutboxCount == liveUnitBefore.pendingOutboxCount)
    assert(
      InvariantValidator.findFirstBreach(sStaleStartFailOnLive2).map(_.invariantCode) ==
        Some(ReadSideConstants.InvariantI8)
    )
  }

  test(
    "Adversarial Regression 17 (Round 5 Defects 1-4): terminal ApplyDisposition hold-release order, manual non-terminal branch sync, LotSplit side-branch promotion conflict, and PrepareRequested I-5/I-8 bounds"
  ) {
    val cap = Capacity.create(100L, 16384L, 50L, 10).fold(e => fail(s"$e"), v => v)
    val s0 = ReadSideFold.seedAreaCapacity(ReadSideProjectionState(), AreaIdVal, cap, BaseTs)
    val conwipLimit = WorkOrderConwipLimit.create(100L, Some(10000L)).fold(e => fail(s"$e"), v => v)
    val woAct = JournalEnvelopeAdapter.fromWorkOrderEvent(
      1L,
      "wo-r5",
      1L,
      WoId,
      WorkOrderEvent.WorkOrderActivated(
        ActivationKey("act-r5"),
        WoId,
        "fp-r5",
        None,
        conwipLimit,
        Some(10L),
        Some(1000L),
        BaseTs + 1L
      )
    )
    val lotInit = JournalEnvelopeAdapter.fromLotEvent(
      2L,
      "lot-r5",
      1L,
      WoId,
      OrigLotId,
      LotEvent.LotInitialized(
        OrigLotId,
        LotIdVal,
        WoId,
        10L,
        1000L,
        NodeA,
        ExecTok,
        SampleToken,
        4096L,
        16,
        BaseTs + 2L
      )
    )
    val disp = JournalEnvelopeAdapter.fromLotEvent(
      3L,
      "lot-r5",
      2L,
      WoId,
      OrigLotId,
      LotEvent.ProcessBatchDispatched(PbId, NodeA, ExecTok, 10L, 1000L, false, true, BaseTs + 3L)
    )
    val settleUnc = JournalEnvelopeAdapter.fromLotEvent(
      4L,
      "lot-r5",
      3L,
      WoId,
      OrigLotId,
      LotEvent.FeedbackSettled(
        FeedbackId("fb-r5-unc"),
        Some(PbId),
        NodeA,
        SettlementClass.Uncertain,
        10L,
        1000L,
        fromManualDisposition = false,
        clearsDecisionTracking = false,
        closesLotTerminal = false,
        BaseTs + 4L,
        isTerminalSettlement = true
      )
    )
    val verifHold = JournalEnvelopeAdapter.fromLotEvent(
      5L,
      "lot-r5",
      4L,
      WoId,
      OrigLotId,
      LotEvent.LotHeld(
        LotHoldEntry(
          HoldId("hold-verif-r5"),
          ReasonCode("VERIFICATION_BUDGET_EXHAUSTED"),
          SampleAttribution,
          BaseTs + 5L
        ),
        marksDecisionTimedOut = false,
        BaseTs + 5L
      )
    )
    // Defect 1: LotEntity terminal ApplyDisposition emits LotHoldReleased BEFORE closing FeedbackSettled
    val holdRel = JournalEnvelopeAdapter.fromLotEvent(
      6L,
      "lot-r5",
      5L,
      WoId,
      OrigLotId,
      LotEvent.LotHoldReleased(
        HoldId("hold-verif-r5"),
        isBreakpointRelease = false,
        armStepToNextOutcome = false,
        closesLotTerminal = false,
        BaseTs + 6L
      )
    )
    val manualTerm = JournalEnvelopeAdapter.fromLotEvent(
      7L,
      "lot-r5",
      6L,
      WoId,
      OrigLotId,
      LotEvent.FeedbackSettled(
        FeedbackId(""),
        None,
        NodeId("disposition"),
        SettlementClass.Succeeded,
        10L,
        1000L,
        fromManualDisposition = true,
        clearsDecisionTracking = false,
        closesLotTerminal = true,
        BaseTs + 7L,
        isTerminalSettlement = true
      )
    )
    val tmpDir = java.nio.file.Files.createTempDirectory("monarch-r5-runner-")
    val settings = ReadSideProjectionSettings.create(30, 100, 5000, 50).fold(e => fail(s"$e"), identity)
    val store = openH2Store(tmpDir, settings)
    try {
      assert(store.saveState(s0) == Right(()))
      val stream = Vector(woAct, lotInit, disp, settleUnc, verifHold, holdRel, manualTerm)
      val source = new JournalEnvelopeAdapter(
        readAfter = (after, lim) => Right(stream.filter(_.globalSeq > after).take(lim)),
        readHead = () => Right(7L)
      )
      val runner = new ReadSideProjectionRunner(store, source, settings)
      val finalState = runner.catchUpOnce(BaseTs + 10L).fold(e => fail(s"$e"), identity)
      assert(finalState.lifecycle == ProjectionLifecycle.Running)
      assert(finalState.lots(OrigLotId).lotPhase == ReadSideConstants.PhaseTerminal)
      assert(finalState.lots(OrigLotId).activeHolds.isEmpty)
      assert(InvariantValidator.findFirstBreach(finalState) == None)
    } finally {
      store.close()
    }

    // Defect 2: Manual Completed FeedbackSettled with isTerminalSettlement=false keeps BranchView in sync with LotView
    val sUnc = Vector(woAct, lotInit, disp, settleUnc).foldLeft(s0)(foldMustSucceed(_, _))
    val manualNonTermFlag = JournalEnvelopeAdapter.fromLotEvent(
      5L,
      "lot-r5",
      4L,
      WoId,
      OrigLotId,
      LotEvent.FeedbackSettled(
        FeedbackId(""),
        None,
        NodeId("disposition"),
        SettlementClass.Succeeded,
        10L,
        1000L,
        fromManualDisposition = true,
        clearsDecisionTracking = false,
        closesLotTerminal = true,
        BaseTs + 5L,
        isTerminalSettlement = false
      )
    )
    val sSyncedBranch = foldMustSucceed(sUnc, manualNonTermFlag)
    assert(InvariantValidator.findFirstBreach(sSyncedBranch) == None)

    // Defect 3: LotSplit on countsTowardConservation=false parent with event countsTowardConservation=true -> PROJECTION_STORED_FLAG_CONFLICT
    val sInit = Vector(woAct, lotInit).foldLeft(s0)(foldMustSucceed(_, _))
    val splitSide = JournalEnvelopeAdapter.fromLotEvent(
      3L,
      "lot-r5",
      2L,
      WoId,
      OrigLotId,
      LotEvent.LotSplit(
        BranchId(s"br-${OrigLotId.value}-root"),
        Vector(BranchId("br-r5-side")),
        ForkId("fork-r5-side"),
        4L,
        400L,
        countsTowardConservation = false,
        1L,
        BaseTs + 3L
      )
    )
    val sWithSide = foldMustSucceed(sInit, splitSide)
    val promoteSide = JournalEnvelopeAdapter.fromLotEvent(
      4L,
      "lot-r5",
      3L,
      WoId,
      OrigLotId,
      LotEvent.LotSplit(
        BranchId("br-r5-side"),
        Vector(BranchId("br-r5-promoted")),
        ForkId("fork-r5-promote"),
        0L,
        0L,
        countsTowardConservation = true,
        1L,
        BaseTs + 4L
      )
    )
    assert(
      ReadSideFold.ingestEnvelope(sWithSide, promoteSide) ==
        ProjectionOutcome.Rejected(CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionStoredFlagConflict))
    )

    // Defect 4a: Negative startGenSystem on PrepareRequested trips I-5
    val negStartGen = JournalEnvelopeAdapter.fromEquipmentHostEvent(
      1L,
      "host-r5",
      1L,
      AreaIdVal,
      EqId,
      WoId.value,
      EquipmentHostEvent.PrepareRequested(
        EqId,
        AreaIdVal,
        EabId,
        WoId,
        LotIdVal,
        PbId,
        NodeA,
        1L,
        1L,
        TokenGenerations(-5L, 0L, 0L, 0L),
        SamplePayload,
        BaseTs + 1L
      )
    )
    val sNegGen = foldMustSucceed(s0, negStartGen)
    assert(InvariantValidator.findFirstBreach(sNegGen).map(_.invariantCode) == Some(ReadSideConstants.InvariantI5))

    // Defect 4b: Non-positive enteredAtMillis / taskRunEpoch / empty eabId on PrepareRequested trips I-8
    val badPrep = JournalEnvelopeAdapter
      .fromEquipmentHostEvent(
        1L,
        "host-r5",
        1L,
        AreaIdVal,
        EqId,
        WoId.value,
        EquipmentHostEvent.PrepareRequested(
          EqId,
          AreaIdVal,
          EquipmentAreaBatchId(""),
          WoId,
          LotIdVal,
          PbId,
          NodeA,
          0L,
          1L,
          TokenGenerations(0L, 0L, 0L, 0L),
          SamplePayload,
          -100L
        )
      )
      .copy(occurredAtMillis = BaseTs + 1L)
    val sBadPrep = foldMustSucceed(s0, badPrep)
    assert(InvariantValidator.findFirstBreach(sBadPrep).map(_.invariantCode) == Some(ReadSideConstants.InvariantI8))
  }

  test(
    "Adversarial review round-6 regressions: breakpoint hold collision (I-6), pbLotIdMap immutability & AreaBatchPulled (I-4), decision-point blank feedbackId (I-7), and Lot cross-WorkOrder identity guard"
  ) {
    val cap = Capacity.create(100L, 16384L, 50L, 10).fold(e => fail(s"$e"), v => v)
    val s0 = ReadSideFold.seedAreaCapacity(ReadSideProjectionState(), AreaIdVal, cap, BaseTs)
    val conwipLimit = WorkOrderConwipLimit.create(100L, Some(10000L)).fold(e => fail(s"$e"), v => v)
    val woAct = JournalEnvelopeAdapter.fromWorkOrderEvent(
      1L,
      "wo-r6",
      1L,
      WoId,
      WorkOrderEvent.WorkOrderActivated(
        ActivationKey("ak-r6"),
        WoId,
        "fp-r6",
        None,
        conwipLimit,
        Some(10L),
        Some(1000L),
        BaseTs + 1L
      )
    )
    val lotInit = JournalEnvelopeAdapter.fromLotEvent(
      2L,
      "lot-r6",
      1L,
      WoId,
      OrigLotId,
      LotEvent.LotInitialized(
        OrigLotId,
        LotIdVal,
        WoId,
        10L,
        1000L,
        NodeA,
        ExecTok,
        SampleToken,
        65536L,
        128,
        BaseTs + 2L
      )
    )
    val sBase = Vector(woAct, lotInit).foldLeft(s0)(foldMustSucceed(_, _))

    // Defect 1: LotBreakpointDispatchParked MUST NOT overwrite existing business hold in lot.activeHolds
    val bizHold = LotHoldEntry(HoldId("h-biz"), ReasonCode("RISK_REVIEW"), SampleAttribution, BaseTs + 3L)
    val holdBizEnv = JournalEnvelopeAdapter.fromLotEvent(
      3L,
      "lot-r6",
      2L,
      WoId,
      OrigLotId,
      LotEvent.LotHeld(bizHold, marksDecisionTimedOut = false, BaseTs + 3L)
    )
    val sHeld = foldMustSucceed(sBase, holdBizEnv)

    val collidingBreakpointEnvs: Vector[ProjectionEnvelope] = Vector(
      // (a) distinct primaryHoldId, colliding entry inside breakpointHolds
      JournalEnvelopeAdapter.fromLotEvent(
        4L,
        "lot-r6",
        3L,
        WoId,
        OrigLotId,
        LotEvent.BreakpointDispatchParked(
          LotPendingDispatch(
            HoldId("h-bp-1"),
            Set.empty,
            Vector.empty,
            NodeA,
            NodeB,
            ExecTok,
            5L,
            500L,
            None,
            None,
            countsTowardConservation = true,
            BaseTs + 4L
          ),
          Vector(LotHoldEntry(HoldId("h-biz"), ReasonCode.Breakpoint, SampleBpAttribution, BaseTs + 4L)),
          disarmsStepToNextOutcome = false,
          fromUncertainRework = false,
          BaseTs + 4L
        )
      ),
      // (b) breakpointHolds empty and primaryHoldId collides with existing business hold
      JournalEnvelopeAdapter.fromLotEvent(
        4L,
        "lot-r6",
        3L,
        WoId,
        OrigLotId,
        LotEvent.BreakpointDispatchParked(
          LotPendingDispatch(
            HoldId("h-biz"),
            Set.empty,
            Vector.empty,
            NodeA,
            NodeB,
            ExecTok,
            5L,
            500L,
            None,
            None,
            countsTowardConservation = true,
            BaseTs + 4L
          ),
          Vector.empty,
          disarmsStepToNextOutcome = false,
          fromUncertainRework = false,
          BaseTs + 4L
        )
      ),
      // (d) duplicate holdIds inside breakpointHolds
      JournalEnvelopeAdapter.fromLotEvent(
        4L,
        "lot-r6",
        3L,
        WoId,
        OrigLotId,
        LotEvent.BreakpointDispatchParked(
          LotPendingDispatch(
            HoldId("h-bp-dup"),
            Set.empty,
            Vector.empty,
            NodeA,
            NodeB,
            ExecTok,
            5L,
            500L,
            None,
            None,
            countsTowardConservation = true,
            BaseTs + 4L
          ),
          Vector(
            LotHoldEntry(HoldId("h-bp-dup"), ReasonCode.Breakpoint, SampleBpAttribution, BaseTs + 4L),
            LotHoldEntry(HoldId("h-bp-dup"), ReasonCode.Breakpoint, SampleBpAttribution, BaseTs + 4L)
          ),
          disarmsStepToNextOutcome = false,
          fromUncertainRework = false,
          BaseTs + 4L
        )
      ),
      // (e) blank holdId inside breakpointHolds
      JournalEnvelopeAdapter.fromLotEvent(
        4L,
        "lot-r6",
        3L,
        WoId,
        OrigLotId,
        LotEvent.BreakpointDispatchParked(
          LotPendingDispatch(
            HoldId("h-bp-blank"),
            Set.empty,
            Vector.empty,
            NodeA,
            NodeB,
            ExecTok,
            5L,
            500L,
            None,
            None,
            countsTowardConservation = true,
            BaseTs + 4L
          ),
          Vector(LotHoldEntry(HoldId("  "), ReasonCode.Breakpoint, SampleBpAttribution, BaseTs + 4L)),
          disarmsStepToNextOutcome = false,
          fromUncertainRework = false,
          BaseTs + 4L
        )
      )
    )
    collidingBreakpointEnvs.foreach { env =>
      assert(
        ReadSideFold.ingestEnvelope(sHeld, env) ==
          ProjectionOutcome.Rejected(CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionDuplicateEntry))
      )
    }
    // Positive control: distinct breakpoint hold succeeds and preserves business hold untouched
    val freshBpEnv = JournalEnvelopeAdapter.fromLotEvent(
      4L,
      "lot-r6",
      3L,
      WoId,
      OrigLotId,
      LotEvent.BreakpointDispatchParked(
        LotPendingDispatch(
          HoldId("h-bp-clean"),
          Set.empty,
          Vector.empty,
          NodeA,
          NodeB,
          ExecTok,
          5L,
          500L,
          None,
          None,
          countsTowardConservation = true,
          BaseTs + 4L
        ),
        Vector(LotHoldEntry(HoldId("h-bp-clean"), ReasonCode.Breakpoint, SampleBpAttribution, BaseTs + 4L)),
        disarmsStepToNextOutcome = false,
        fromUncertainRework = false,
        BaseTs + 4L
      )
    )
    val sFreshBp = foldMustSucceed(sHeld, freshBpEnv)
    assert(sFreshBp.lots(OrigLotId).activeHolds.find(_.holdId == HoldId("h-biz")).map(_.isBreakpoint) == Some(false))
    assert(
      sFreshBp.lots(OrigLotId).activeHolds.find(_.holdId == HoldId("h-bp-clean")).map(_.isBreakpoint) == Some(true)
    )
    assert(InvariantValidator.findFirstBreach(sFreshBp) == None)

    // Defect 2: pbLotIdMap put-if-absent + mismatch witness on LotProcessBatchDispatched / AreaBatchRegistered / AreaBatchPulled
    val pb1 = ProcessBatchId("pb-r6-1")
    val dispPb1 = JournalEnvelopeAdapter.fromLotEvent(
      3L,
      "lot-r6",
      2L,
      WoId,
      OrigLotId,
      LotEvent.ProcessBatchDispatched(pb1, NodeA, ExecTok, 5L, 500L, isDecisionPoint = false, true, BaseTs + 3L)
    )
    val regPb1Mutated = JournalEnvelopeAdapter.fromEquipmentManagerEvent(
      4L,
      "area-r6",
      1L,
      AreaIdVal,
      WoId.value,
      EquipmentManagerEvent.AreaBatchRegistered(
        ManagerQueuedEntry(
          pb1,
          WoId,
          LotId("lot-MUTATED"),
          OrigLotId,
          5L,
          500L,
          256L,
          GroupKey("gk-r6"),
          BaseTs + 4L
        )
      )
    )
    val grpPb1Mutated = JournalEnvelopeAdapter.fromEquipmentManagerEvent(
      5L,
      "area-r6",
      2L,
      AreaIdVal,
      WoId.value,
      EquipmentManagerEvent.AreaGroupingLoaded(
        EquipmentAreaBatchId("eab-r6-mut"),
        Vector(pb1),
        Vector(WoId),
        Vector(LotId("lot-MUTATED")),
        GroupKey("gk-r6"),
        5L,
        256L,
        Some(EqId),
        BaseTs + 5L
      )
    )
    val sPbMutReg = Vector(dispPb1, regPb1Mutated).foldLeft(sBase)(foldMustSucceed(_, _))
    assert(sPbMutReg.invariantWitness.pbLotIdMap.get(pb1.value) == Some(LotIdVal.value))
    assert(sPbMutReg.invariantWitness.pbSumOrLotIdBroken)
    assert(InvariantValidator.findFirstBreach(sPbMutReg).map(_.invariantCode) == Some(ReadSideConstants.InvariantI4))
    val sPbMutGrp = foldMustSucceed(sPbMutReg, grpPb1Mutated)
    assert(InvariantValidator.findFirstBreach(sPbMutGrp).map(_.invariantCode) == Some(ReadSideConstants.InvariantI4))

    // Reverse direction: AreaBatchRegistered binds pb-r6-2 -> lot-r6-first, then LotProcessBatchDispatched uses different lotId
    val pb2 = ProcessBatchId("pb-r6-2")
    val regPb2 = JournalEnvelopeAdapter.fromEquipmentManagerEvent(
      3L,
      "area-r6-rev",
      1L,
      AreaIdVal,
      WoId.value,
      EquipmentManagerEvent.AreaBatchRegistered(
        ManagerQueuedEntry(
          pb2,
          WoId,
          LotId("lot-r6-first"),
          OrigLotId,
          5L,
          500L,
          256L,
          GroupKey("gk-r6"),
          BaseTs + 3L
        )
      )
    )
    val dispPb2Conflict = JournalEnvelopeAdapter.fromLotEvent(
      4L,
      "lot-r6",
      2L,
      WoId,
      OrigLotId,
      LotEvent.ProcessBatchDispatched(pb2, NodeA, ExecTok, 5L, 500L, isDecisionPoint = false, true, BaseTs + 4L)
    )
    val sRevConflict = Vector(regPb2, dispPb2Conflict).foldLeft(sBase)(foldMustSucceed(_, _))
    assert(sRevConflict.invariantWitness.pbLotIdMap.get(pb2.value) == Some("lot-r6-first"))
    assert(InvariantValidator.findFirstBreach(sRevConflict).map(_.invariantCode) == Some(ReadSideConstants.InvariantI4))

    // AreaBatchPulled lotId mutation & blank lotId MUST trip I-4, while matching lotId stays clean
    val pb3 = ProcessBatchId("pb-r6-3")
    val dispPb3 = JournalEnvelopeAdapter.fromLotEvent(
      3L,
      "lot-r6",
      2L,
      WoId,
      OrigLotId,
      LotEvent.ProcessBatchDispatched(pb3, NodeA, ExecTok, 5L, 500L, isDecisionPoint = false, true, BaseTs + 3L)
    )
    val regPb3Clean = JournalEnvelopeAdapter.fromEquipmentManagerEvent(
      4L,
      "area-r6-pull",
      1L,
      AreaIdVal,
      WoId.value,
      EquipmentManagerEvent.AreaBatchRegistered(
        ManagerQueuedEntry(pb3, WoId, LotIdVal, OrigLotId, 5L, 500L, 256L, GroupKey("gk-r6"), BaseTs + 4L)
      )
    )
    val sBeforePull = Vector(dispPb3, regPb3Clean).foldLeft(sBase)(foldMustSucceed(_, _))
    assert(InvariantValidator.findFirstBreach(sBeforePull) == None)

    val pullMutated = JournalEnvelopeAdapter.fromEquipmentManagerEvent(
      5L,
      "area-r6-pull",
      2L,
      AreaIdVal,
      WoId.value,
      EquipmentManagerEvent.AreaBatchPulled(
        EquipmentAreaBatchId("eab-pull-mut"),
        pb3,
        WoId,
        LotId("lot-MUTATED"),
        5L,
        256L,
        Some(EqId),
        BaseTs + 5L
      )
    )
    val sPullMut = foldMustSucceed(sBeforePull, pullMutated)
    assert(sPullMut.invariantWitness.pbLotIdMap.get(pb3.value) == Some(LotIdVal.value))
    assert(InvariantValidator.findFirstBreach(sPullMut).map(_.invariantCode) == Some(ReadSideConstants.InvariantI4))

    val pullBlankLot = JournalEnvelopeAdapter.fromEquipmentManagerEvent(
      5L,
      "area-r6-pull",
      2L,
      AreaIdVal,
      WoId.value,
      EquipmentManagerEvent.AreaBatchPulled(
        EquipmentAreaBatchId("eab-pull-blank"),
        pb3,
        WoId,
        LotId(""),
        5L,
        256L,
        None,
        BaseTs + 5L
      )
    )
    val sPullBlank = foldMustSucceed(sBeforePull, pullBlankLot)
    assert(InvariantValidator.findFirstBreach(sPullBlank).map(_.invariantCode) == Some(ReadSideConstants.InvariantI4))

    val pullClean = JournalEnvelopeAdapter.fromEquipmentManagerEvent(
      5L,
      "area-r6-pull",
      2L,
      AreaIdVal,
      WoId.value,
      EquipmentManagerEvent.AreaBatchPulled(
        EquipmentAreaBatchId("eab-pull-ok"),
        pb3,
        WoId,
        LotIdVal,
        5L,
        256L,
        Some(EqId),
        BaseTs + 5L
      )
    )
    val sPullClean = foldMustSucceed(sBeforePull, pullClean)
    assert(InvariantValidator.findFirstBreach(sPullClean) == None)

    // Defect 3: Decision-point ProcessBatchRow with non-manual Completed settlement & blank feedbackId MUST trip I-7
    // even when no timeout hold exists and clearsDecisionTracking = false
    val pbDec = ProcessBatchId("pb-r6-dec")
    val dispDec = JournalEnvelopeAdapter.fromLotEvent(
      3L,
      "lot-r6",
      2L,
      WoId,
      OrigLotId,
      LotEvent.ProcessBatchDispatched(pbDec, NodeA, ExecTok, 10L, 1000L, isDecisionPoint = true, true, BaseTs + 3L)
    )
    val sDecDispatched = foldMustSucceed(sBase, dispDec)

    val settleDecBlank = JournalEnvelopeAdapter.fromLotEvent(
      4L,
      "lot-r6",
      3L,
      WoId,
      OrigLotId,
      LotEvent.FeedbackSettled(
        FeedbackId(""),
        Some(pbDec),
        NodeA,
        SettlementClass.Succeeded,
        10L,
        1000L,
        fromManualDisposition = false,
        clearsDecisionTracking = false,
        closesLotTerminal = false,
        BaseTs + 4L
      )
    )
    val sDecBlankBreach = foldMustSucceed(sDecDispatched, settleDecBlank)
    assert(
      InvariantValidator.findFirstBreach(sDecBlankBreach).map(_.invariantCode) == Some(ReadSideConstants.InvariantI7)
    )

    // Explicit feedbackId on decision-point batch MUST NOT false-positive
    val settleDecExplicit = JournalEnvelopeAdapter.fromLotEvent(
      4L,
      "lot-r6",
      3L,
      WoId,
      OrigLotId,
      LotEvent.FeedbackSettled(
        FeedbackId("fb-dec-explicit"),
        Some(pbDec),
        NodeA,
        SettlementClass.Succeeded,
        10L,
        1000L,
        fromManualDisposition = false,
        clearsDecisionTracking = false,
        closesLotTerminal = false,
        BaseTs + 4L
      )
    )
    assert(InvariantValidator.findFirstBreach(foldMustSucceed(sDecDispatched, settleDecExplicit)) == None)

    // Non-Completed (Failed) with blank feedbackId on decision-point batch MUST NOT false-positive
    val settleDecFailedBlank = JournalEnvelopeAdapter.fromLotEvent(
      4L,
      "lot-r6",
      3L,
      WoId,
      OrigLotId,
      LotEvent.FeedbackSettled(
        FeedbackId(""),
        Some(pbDec),
        NodeA,
        SettlementClass.Failed,
        10L,
        1000L,
        fromManualDisposition = false,
        clearsDecisionTracking = false,
        closesLotTerminal = false,
        BaseTs + 4L
      )
    )
    assert(InvariantValidator.findFirstBreach(foldMustSucceed(sDecDispatched, settleDecFailedBlank)) == None)

    // Timeout hold + clearsDecisionTracking=false + blank feedbackId MUST also trip I-7
    val dtHold = LotHoldEntry(
      HoldId("h-dt-r6"),
      ReasonCode(ReadSideConstants.DecisionPointTimeoutReasonCode),
      SampleAttribution,
      BaseTs + 4L,
      isDecisionTimeoutHold = true
    )
    val sNonDecTimedOut = Vector(
      JournalEnvelopeAdapter.fromLotEvent(
        3L,
        "lot-r6",
        2L,
        WoId,
        OrigLotId,
        LotEvent.ProcessBatchDispatched(pb1, NodeA, ExecTok, 10L, 1000L, isDecisionPoint = false, true, BaseTs + 3L)
      ),
      JournalEnvelopeAdapter.fromLotEvent(
        4L,
        "lot-r6",
        3L,
        WoId,
        OrigLotId,
        LotEvent.LotHeld(dtHold, marksDecisionTimedOut = true, BaseTs + 4L)
      )
    ).foldLeft(sBase)(foldMustSucceed(_, _))
    val settleTimeoutBlankNoClear = JournalEnvelopeAdapter.fromLotEvent(
      5L,
      "lot-r6",
      4L,
      WoId,
      OrigLotId,
      LotEvent.FeedbackSettled(
        FeedbackId(""),
        Some(pb1),
        NodeA,
        SettlementClass.Succeeded,
        10L,
        1000L,
        fromManualDisposition = false,
        clearsDecisionTracking = false,
        closesLotTerminal = false,
        BaseTs + 5L
      )
    )
    assert(
      InvariantValidator
        .findFirstBreach(foldMustSucceed(sNonDecTimedOut, settleTimeoutBlankNoClear))
        .map(_.invariantCode) == Some(ReadSideConstants.InvariantI7)
    )

    // Defect 4: Foreign payload.workOrderId on non-init Lot events MUST reject with PROJECTION_INVALID_ENVELOPE_IDENTITY,
    // and omitted payload.workOrderId MUST derive SplitMergeEdge & BranchView workOrderId from authoritative lot.workOrderId.
    val foreignWo = WorkOrderId("wo-FOREIGN")
    val foreignLotEvents: Vector[ProjectionEnvelope] = Vector(
      JournalEnvelopeAdapter.fromLotEvent(
        3L,
        "lot-r6",
        2L,
        foreignWo,
        OrigLotId,
        LotEvent.LotSplit(
          BranchId(s"br-${OrigLotId.value}-root"),
          Vector(BranchId("br-for-a"), BranchId("br-for-b")),
          ForkId("fk-for"),
          10L,
          1000L,
          countsTowardConservation = true,
          1L,
          BaseTs + 3L
        )
      ),
      JournalEnvelopeAdapter.fromLotEvent(
        3L,
        "lot-r6",
        2L,
        foreignWo,
        OrigLotId,
        LotEvent.LotReworkLooped(NodeB, NodeA, 1, 10L, 1000L, BaseTs + 3L)
      ),
      JournalEnvelopeAdapter.fromLotEvent(
        3L,
        "lot-r6",
        2L,
        foreignWo,
        OrigLotId,
        LotEvent.ProcessBatchDispatched(pb1, NodeA, ExecTok, 5L, 500L, isDecisionPoint = false, true, BaseTs + 3L)
      )
    )
    foreignLotEvents.foreach { env =>
      assert(
        ReadSideFold.ingestEnvelope(sBase, env) ==
          ProjectionOutcome.Rejected(CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionInvalidEnvelopeIdentity))
      )
    }

    // Blank workOrderId on non-init LotEvent MUST reject fail-closed with PROJECTION_INVALID_ENVELOPE_IDENTITY
    val splitBlankWo = ProjectionEnvelope(
      3L,
      "lot-r6",
      2L,
      "corr-unrelated",
      AggregateKind.Lot,
      OrigLotId.value,
      1,
      BaseTs + 3L,
      None,
      None,
      JournalEventPayload.Lot(
        WorkOrderId(""),
        OrigLotId,
        LotEvent.LotSplit(
          BranchId(s"br-${OrigLotId.value}-root"),
          Vector(BranchId("br-r6-c1"), BranchId("br-r6-c2")),
          ForkId("fk-r6"),
          10L,
          1000L,
          countsTowardConservation = true,
          2L,
          BaseTs + 3L
        )
      )
    )
    assert(
      ReadSideFold.ingestEnvelope(sBase, splitBlankWo) ==
        ProjectionOutcome.Rejected(CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionInvalidEnvelopeIdentity))
    )

    // Matching workOrderId with unrelated correlationId MUST stamp authoritative lot.workOrderId (WoId) on SplitMergeEdge & BranchView!
    val splitNoWo = splitBlankWo.copy(
      payload = JournalEventPayload.Lot(
        WoId,
        OrigLotId,
        LotEvent.LotSplit(
          BranchId(s"br-${OrigLotId.value}-root"),
          Vector(BranchId("br-r6-c1"), BranchId("br-r6-c2")),
          ForkId("fk-r6"),
          10L,
          1000L,
          countsTowardConservation = true,
          2L,
          BaseTs + 3L
        )
      )
    )
    val joinWaitNoWo = ProjectionEnvelope(
      4L,
      "lot-r6",
      3L,
      "corr-unrelated",
      AggregateKind.Lot,
      OrigLotId.value,
      1,
      BaseTs + 4L,
      None,
      None,
      JournalEventPayload.Lot(
        WoId,
        OrigLotId,
        LotEvent.LotJoinWaitRecorded(ForkId("fk-r6"), Vector(BranchId("br-r6-c1")), BaseTs + 4L)
      )
    )
    val joinNoWo = ProjectionEnvelope(
      5L,
      "lot-r6",
      4L,
      "corr-unrelated",
      AggregateKind.Lot,
      OrigLotId.value,
      1,
      BaseTs + 5L,
      None,
      None,
      JournalEventPayload.Lot(
        WoId,
        OrigLotId,
        LotEvent.LotJoined(
          Vector(BranchId("br-r6-c1"), BranchId("br-r6-c2")),
          BranchId("br-r6-joined"),
          10L,
          1000L,
          closesLotTerminal = false,
          BaseTs + 5L
        )
      )
    )
    val reworkNoWo = ProjectionEnvelope(
      6L,
      "lot-r6",
      5L,
      "corr-unrelated",
      AggregateKind.Lot,
      OrigLotId.value,
      1,
      BaseTs + 6L,
      None,
      None,
      JournalEventPayload.Lot(
        WoId,
        OrigLotId,
        LotEvent.LotReworkLooped(NodeB, NodeA, 1, 10L, 1000L, BaseTs + 6L)
      )
    )
    val sLineage = Vector(splitNoWo, joinWaitNoWo, joinNoWo, reworkNoWo).foldLeft(sBase)(foldMustSucceed(_, _))
    assert(sLineage.splitMergeEdges.size == 4)
    assert(sLineage.splitMergeEdges.forall(_.workOrderId == WoId))
    assert(sLineage.branches(BranchId("br-r6-joined")).workOrderId == WoId)
    assert(InvariantValidator.findFirstBreach(sLineage) == None)

    // Foreign workOrderId on LotJoinWaitRecorded & LotJoined also rejected fail-closed
    val sAfterSplit = foldMustSucceed(sBase, splitNoWo)
    val foreignWait = joinWaitNoWo.copy(
      payload = JournalEventPayload.Lot(
        foreignWo,
        OrigLotId,
        LotEvent.LotJoinWaitRecorded(ForkId("fk-r6"), Vector(BranchId("br-r6-c1")), BaseTs + 4L)
      )
    )
    val foreignJoin = joinNoWo.copy(
      globalSeq = 4L,
      sequenceNr = 3L,
      payload = JournalEventPayload.Lot(
        foreignWo,
        OrigLotId,
        LotEvent.LotJoined(
          Vector(BranchId("br-r6-c1"), BranchId("br-r6-c2")),
          BranchId("br-r6-joined"),
          10L,
          1000L,
          closesLotTerminal = false,
          BaseTs + 5L
        )
      )
    )
    assert(
      ReadSideFold.ingestEnvelope(sAfterSplit, foreignWait) ==
        ProjectionOutcome.Rejected(CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionInvalidEnvelopeIdentity))
    )
    assert(
      ReadSideFold.ingestEnvelope(sAfterSplit, foreignJoin) ==
        ProjectionOutcome.Rejected(CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionInvalidEnvelopeIdentity))
    )
  }

  test(
    "Adversarial Regression 19 (Class-Wide Sweep): split parent-child collision, non-bp hold injection, duplicate bp release, side-branch join, host transitionEpoch/startGen regression, negative CP rotation gen, and Lot I-1 negative guard"
  ) {
    val cap = Capacity
      .create(maxItems = 500L, maxBytes = 100000L, maxBatchItems = 100L, maxConcurrentBatches = 10)
      .fold(e => fail(s"$e"), identity)
    val base0 = ReadSideFold.seedAreaCapacity(ReadSideProjectionState(), AreaIdVal, cap, BaseTs)
    val initLot = JournalEnvelopeAdapter.fromLotEvent(
      1L,
      "lot-r19",
      1L,
      WoId,
      OrigLotId,
      LotEvent.LotInitialized(
        OrigLotId,
        LotIdVal,
        WoId,
        10L,
        1000L,
        NodeA,
        ExecTok,
        SampleToken,
        65536L,
        128,
        BaseTs + 1L
      )
    )
    val sLot = foldMustSucceed(base0, initLot)

    // 1. LotSplit where childBranchIds collides with parentBranchId (even via synthetic root alias) MUST reject
    val splitParentCollision = JournalEnvelopeAdapter.fromLotEvent(
      2L,
      "lot-r19",
      2L,
      WoId,
      OrigLotId,
      LotEvent.LotSplit(
        BranchId("br-alias-root"),
        Vector(BranchId("br-alias-root"), BranchId("br-side-1")),
        ForkId("fk-r19"),
        10L,
        1000L,
        countsTowardConservation = false,
        1L,
        BaseTs + 2L
      )
    )
    assert(
      ReadSideFold.ingestEnvelope(sLot, splitParentCollision) ==
        ProjectionOutcome.Rejected(CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionDuplicateEntry))
    )

    // 2. LotBreakpointDispatchParked injecting non-breakpoint hold inside breakpointHolds MUST reject
    val parkNonBpHold = JournalEnvelopeAdapter.fromLotEvent(
      2L,
      "lot-r19",
      2L,
      WoId,
      OrigLotId,
      LotEvent.BreakpointDispatchParked(
        LotPendingDispatch(
          HoldId("h-bp-r19"),
          Set.empty,
          Vector.empty,
          NodeA,
          NodeB,
          ExecTok,
          5L,
          500L,
          None,
          None,
          countsTowardConservation = true,
          BaseTs + 2L
        ),
        Vector(LotHoldEntry(HoldId("h-bp-r19"), ReasonCode("BIZ"), SampleAttribution, BaseTs + 2L)),
        disarmsStepToNextOutcome = false,
        fromUncertainRework = false,
        BaseTs + 2L
      )
    )
    assert(
      ReadSideFold.ingestEnvelope(sLot, parkNonBpHold) ==
        ProjectionOutcome.Rejected(CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionDuplicateEntry))
    )

    // 3. LotBreakpointDispatchReleased with duplicate releasedPrimaryHoldIds MUST reject
    val validPark = JournalEnvelopeAdapter.fromLotEvent(
      2L,
      "lot-r19",
      2L,
      WoId,
      OrigLotId,
      LotEvent.BreakpointDispatchParked(
        LotPendingDispatch(
          HoldId("h-bp-r19"),
          Set.empty,
          Vector.empty,
          NodeA,
          NodeB,
          ExecTok,
          5L,
          500L,
          None,
          None,
          countsTowardConservation = true,
          BaseTs + 2L
        ),
        Vector.empty,
        disarmsStepToNextOutcome = false,
        fromUncertainRework = false,
        BaseTs + 2L
      )
    )
    val sParked = foldMustSucceed(sLot, validPark)
    val dupRelease = JournalEnvelopeAdapter.fromLotEvent(
      3L,
      "lot-r19",
      3L,
      WoId,
      OrigLotId,
      LotEvent.BreakpointDispatchReleased(
        Vector(HoldId("h-bp-r19"), HoldId("h-bp-r19")),
        5L,
        500L,
        BaseTs + 3L
      )
    )
    assert(
      ReadSideFold.ingestEnvelope(sParked, dupRelease) ==
        ProjectionOutcome.Rejected(CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionTargetEntryNotFound))
    )

    // 4. LotJoined attempting to join a countsTowardConservation=false side branch MUST reject
    val sideSplit = JournalEnvelopeAdapter.fromLotEvent(
      2L,
      "lot-r19",
      2L,
      WoId,
      OrigLotId,
      LotEvent.LotSplit(
        BranchId(s"br-${OrigLotId.value}-root"),
        Vector(BranchId("br-side-r19")),
        ForkId("fk-side-r19"),
        5L,
        500L,
        countsTowardConservation = false,
        1L,
        BaseTs + 2L
      )
    )
    val sSide = foldMustSucceed(sLot, sideSplit)
    val joinSide = JournalEnvelopeAdapter.fromLotEvent(
      3L,
      "lot-r19",
      3L,
      WoId,
      OrigLotId,
      LotEvent.LotJoined(
        Vector(BranchId("br-side-r19")),
        BranchId("br-joined-bad"),
        5L,
        500L,
        closesLotTerminal = false,
        BaseTs + 3L
      )
    )
    assert(
      ReadSideFold.ingestEnvelope(sSide, joinSide) ==
        ProjectionOutcome.Rejected(CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionTargetEntryNotFound))
    )

    // 5. EquipmentHost: negative transitionEpoch on PrepareRequested -> I-8; regressing transitionEpoch on PrepareSucceeded -> I-8;
    //    negative startGenWorkOrder without workOrderId -> I-5.
    val prepNegTrans = JournalEnvelopeAdapter.fromEquipmentHostEvent(
      1L,
      "h-r19-neg",
      1L,
      AreaIdVal,
      EqId,
      WoId.value,
      EquipmentHostEvent.PrepareRequested(
        EqId,
        AreaIdVal,
        EabId,
        WoId,
        LotIdVal,
        PbId,
        NodeA,
        1L,
        -1L,
        TokenGenerations(0L, 0L, 0L, 0L),
        SamplePayload,
        BaseTs + 1L
      )
    )
    assert(
      InvariantValidator.findFirstBreach(foldMustSucceed(base0, prepNegTrans)).map(_.invariantCode) ==
        Some(ReadSideConstants.InvariantI8)
    )

    val prepNegStartGenNoWo = JournalEnvelopeAdapter.fromEquipmentHostEvent(
      1L,
      "h-r19-sg",
      1L,
      AreaIdVal,
      EqId,
      WoId.value,
      EquipmentHostEvent.PrepareRequested(
        EqId,
        AreaIdVal,
        EabId,
        WorkOrderId(""),
        LotIdVal,
        PbId,
        NodeA,
        1L,
        1L,
        TokenGenerations(0L, -2L, 0L, 0L),
        SamplePayload,
        BaseTs + 1L
      )
    )
    assert(
      InvariantValidator.findFirstBreach(foldMustSucceed(base0, prepNegStartGenNoWo)).map(_.invariantCode) ==
        Some(ReadSideConstants.InvariantI5)
    )

    val prepOk = JournalEnvelopeAdapter.fromEquipmentHostEvent(
      1L,
      "h-r19-ok",
      1L,
      AreaIdVal,
      EqId,
      WoId.value,
      EquipmentHostEvent.PrepareRequested(
        EqId,
        AreaIdVal,
        EabId,
        WoId,
        LotIdVal,
        PbId,
        NodeA,
        1L,
        5L,
        TokenGenerations(0L, 0L, 0L, 0L),
        SamplePayload,
        BaseTs + 1L
      )
    )
    val regressedTrans = JournalEnvelopeAdapter.fromEquipmentHostEvent(
      2L,
      "h-r19-ok",
      2L,
      AreaIdVal,
      EqId,
      WoId.value,
      EquipmentHostEvent.PrepareSucceeded(EabId, 1L, 4L, BaseTs + 2L)
    )
    val sHostRegressed = Vector(prepOk, regressedTrans).foldLeft(base0)(foldMustSucceed(_, _))
    assert(
      InvariantValidator.findFirstBreach(sHostRegressed).map(_.invariantCode) ==
        Some(ReadSideConstants.InvariantI8)
    )

    // 6. ControlPlane negative targetGeneration on RotationInitiated & RotationSuperseded -> I-5
    val negRotInit = JournalEnvelopeAdapter.fromControlPlaneEvent(
      1L,
      "cp-r19",
      1L,
      CpId,
      ControlPlaneEvent.RotationInitiated(
        RotationScope.SystemScope,
        -1L,
        Set(AreaIdVal),
        BaseTs + 1000L,
        "op-1",
        "bad-gen",
        BaseTs + 1L
      )
    )
    assert(
      InvariantValidator.findFirstBreach(foldMustSucceed(base0, negRotInit)).map(_.invariantCode) ==
        Some(ReadSideConstants.InvariantI5)
    )
    val negRotSup = JournalEnvelopeAdapter.fromControlPlaneEvent(
      1L,
      "cp-r19-sup",
      1L,
      CpId,
      ControlPlaneEvent.RotationSuperseded(
        RotationScope.SystemScope,
        1L,
        RotationScope.SystemScope,
        -2L,
        Set(AreaIdVal),
        "op-1",
        "bad-sup-gen",
        BaseTs + 1L
      )
    )
    assert(
      InvariantValidator.findFirstBreach(foldMustSucceed(base0, negRotSup)).map(_.invariantCode) ==
        Some(ReadSideConstants.InvariantI5)
    )

    // 7. Lot negative conservation counter (uncertainItems < 0) caught immediately at I-1 (not deferred to I-10)
    val manualOverDebit = JournalEnvelopeAdapter.fromLotEvent(
      2L,
      "lot-r19",
      2L,
      WoId,
      OrigLotId,
      LotEvent.FeedbackSettled(
        FeedbackId(""),
        None,
        NodeA,
        SettlementClass.Succeeded,
        5L,
        500L,
        fromManualDisposition = true,
        clearsDecisionTracking = false,
        closesLotTerminal = false,
        BaseTs + 2L
      )
    )
    val sNegLot = foldMustSucceed(sLot, manualOverDebit)
    assert(
      InvariantValidator.findFirstBreach(sNegLot).map(_.invariantCode) ==
        Some(ReadSideConstants.InvariantI1)
    )
  }

  test(
    "Adversarial Regression 20 (W2b2-01 Reviewer 7-defect closure): I-4 ghost bytes, I-3 premature release, I-8 three-timestamp order, colon-key isolation, CP identity/monotonicity, blank Lot ID & manual-disposition side-branch preservation"
  ) {
    val cap = Capacity.create(100L, 10000L, 50L, 4).fold(e => fail(s"$e"), identity)
    val base0 = ReadSideFold.seedAreaCapacity(ReadSideProjectionState(), AreaIdVal, cap, BaseTs)

    // --- Defect 1: I-4 ghost byte leak & missing in-flight witness ---
    val queuedOnlyGhostBytes = base0.copy(
      areas = Map(
        AreaIdVal -> base0
          .areas(AreaIdVal)
          .copy(
            allocatedItems = 10L,
            queuedItems = 10L,
            inFlightItems = 0L,
            usedBytes = 9999L,
            queuedBatches = Vector(AreaQueuedBatchRow(PbId, WoId, LotIdVal, 10L, 512L))
          )
      )
    )
    assert(
      InvariantValidator.findFirstBreach(queuedOnlyGhostBytes).map(_.invariantCode) == Some(
        ReadSideConstants.InvariantI4
      )
    )

    val emptyAreaGhostBytes = base0.copy(
      areas = Map(
        AreaIdVal -> base0
          .areas(AreaIdVal)
          .copy(
            allocatedItems = 0L,
            queuedItems = 0L,
            inFlightItems = 0L,
            usedBytes = 4096L,
            queuedBatches = Vector.empty
          )
      )
    )
    assert(
      InvariantValidator.findFirstBreach(emptyAreaGhostBytes).map(_.invariantCode) == Some(
        ReadSideConstants.InvariantI4
      )
    )

    val unaccountedInFlight = base0.copy(
      areas = Map(
        AreaIdVal -> base0
          .areas(AreaIdVal)
          .copy(
            allocatedItems = 25L,
            queuedItems = 0L,
            inFlightItems = 25L,
            usedBytes = 2048L,
            queuedBatches = Vector.empty
          )
      )
    )
    assert(
      InvariantValidator.findFirstBreach(unaccountedInFlight).map(_.invariantCode) == Some(
        ReadSideConstants.InvariantI4
      )
    )

    // --- Defect 2: I-3 / R-01 / R-13 feedbackAckReleasedCapacity production wiring ---
    val regEab = JournalEnvelopeAdapter.fromEquipmentManagerEvent(
      1L,
      "area-d2",
      1L,
      AreaIdVal,
      WoId.value,
      EquipmentManagerEvent.AreaBatchRegistered(
        ManagerQueuedEntry(PbId, WoId, LotIdVal, OrigLotId, 10L, 1000L, 256L, GroupKey("g-d2"), BaseTs + 1L)
      )
    )
    val pullEab = JournalEnvelopeAdapter.fromEquipmentManagerEvent(
      2L,
      "area-d2",
      2L,
      AreaIdVal,
      WoId.value,
      EquipmentManagerEvent.AreaBatchPulled(EabId, PbId, WoId, LotIdVal, 10L, 256L, Some(EqId), BaseTs + 2L)
    )
    val prepEab = JournalEnvelopeAdapter.fromEquipmentHostEvent(
      3L,
      "host-d2",
      1L,
      AreaIdVal,
      EqId,
      WoId.value,
      EquipmentHostEvent.PrepareRequested(
        EqId,
        AreaIdVal,
        EabId,
        WoId,
        LotIdVal,
        PbId,
        NodeA,
        1L,
        1L,
        TokenGenerations(0L, 0L, 0L, 0L),
        SamplePayload,
        BaseTs + 3L
      )
    )
    val procDoneEab = JournalEnvelopeAdapter.fromEquipmentHostEvent(
      4L,
      "host-d2",
      2L,
      AreaIdVal,
      EqId,
      WoId.value,
      EquipmentHostEvent.ProcessingCompletedRecorded(
        EqId,
        AreaIdVal,
        EabId,
        1L,
        2L,
        feedbackEnvelope("fb-d2", HostCompletionKind.TerminalReport, BaseTs + 10L),
        BaseTs + 10L
      )
    )
    val fbAckEab = JournalEnvelopeAdapter.fromEquipmentHostEvent(
      5L,
      "host-d2",
      3L,
      AreaIdVal,
      EqId,
      WoId.value,
      EquipmentHostEvent.FeedbackAcked(PbId, FeedbackId("fb-d2"), BaseTs + 11L)
    )
    val sBeforeRelease = Vector(regEab, pullEab, prepEab, procDoneEab, fbAckEab).foldLeft(base0)(foldMustSucceed(_, _))
    assert(InvariantValidator.findFirstBreach(sBeforeRelease).isEmpty)

    // 2a: Premature AreaCapacityReleased while unit is Idle + StoppedAwaitingUnload -> I-3 FATAL_HALT
    val prematureRel = JournalEnvelopeAdapter.fromEquipmentManagerEvent(
      6L,
      "area-d2",
      3L,
      AreaIdVal,
      WoId.value,
      EquipmentManagerEvent.AreaCapacityReleased(EabId, 10L, 256L, reconciledUnstarted = false, BaseTs + 12L)
    )
    val sPremature = foldMustSucceed(sBeforeRelease, prematureRel)
    assert(sPremature.invariantWitness.feedbackAckReleasedCapacity)
    InvariantValidator.validate(sPremature, InvariantCheckWitness.Clean, BaseTs + 13L) match {
      case ProjectionOutcome.Transitioned("projectionPhase", ProjectionLifecycle.HaltedPhaseName, halted) =>
        assert(halted.lifecycle == ProjectionLifecycle.Halted(HaltCause.InvariantViolation))
        assert(halted.violations.last.invariantCode == ReadSideConstants.InvariantI3)
      case other => fail(s"Expected I-3 Halted on premature capacity release, got $other")
    }

    // 2b: Premature AreaCapacityReleased during PostConditioning -> I-3 FATAL_HALT
    val departNeedsPost = JournalEnvelopeAdapter.fromEquipmentHostEvent(
      6L,
      "host-d2",
      4L,
      AreaIdVal,
      EqId,
      WoId.value,
      EquipmentHostEvent.MaterialDepartedRecorded(
        EqId,
        AreaIdVal,
        EabId,
        1L,
        needsPostConditioning = true,
        BaseTs + 15L
      )
    )
    val sInPostCond = foldMustSucceed(sBeforeRelease, departNeedsPost)
    val prematureDuringPost = JournalEnvelopeAdapter.fromEquipmentManagerEvent(
      7L,
      "area-d2",
      3L,
      AreaIdVal,
      WoId.value,
      EquipmentManagerEvent.AreaCapacityReleased(EabId, 10L, 256L, reconciledUnstarted = false, BaseTs + 16L)
    )
    val sPrematurePost = foldMustSucceed(sInPostCond, prematureDuringPost)
    assert(sPrematurePost.invariantWitness.feedbackAckReleasedCapacity)
    assert(
      InvariantValidator.findFirstBreach(sPrematurePost).map(_.invariantCode) == Some(ReadSideConstants.InvariantI3)
    )

    // 2c: R-13 heldForVerification without reconciledUnstarted=true -> I-3 FATAL_HALT, reconciledUnstarted=true -> GREEN
    val sHeldBeforeResolve = Vector(regEab, pullEab, prepEab).foldLeft(base0)(foldMustSucceed(_, _))
    val holdForVerif = JournalEnvelopeAdapter.fromEquipmentManagerEvent(
      4L,
      "area-d2",
      3L,
      AreaIdVal,
      WoId.value,
      EquipmentManagerEvent.AreaPrepareFailedAccounted(
        EabId,
        CoreRejectCodes.dangerousKeepAlive("KEEP_ALIVE"),
        PrepareFailureAction.HoldForVerification(EabId, 10L, 256L),
        BaseTs + 4L
      )
    )
    val verifNotStarted = JournalEnvelopeAdapter.fromEquipmentHostEvent(
      5L,
      "host-d2",
      2L,
      AreaIdVal,
      EqId,
      WoId.value,
      EquipmentHostEvent.VerificationResolved(
        EqId,
        AreaIdVal,
        EabId,
        1L,
        2L,
        VerificationResolution.ConfirmedNotStarted,
        "op-v",
        "confirmed-unstarted",
        BaseTs + 5L,
        None
      )
    )
    val sVerifCleared = Vector(holdForVerif, verifNotStarted).foldLeft(sHeldBeforeResolve)(foldMustSucceed(_, _))
    val relWithoutReconcile = JournalEnvelopeAdapter.fromEquipmentManagerEvent(
      6L,
      "area-d2",
      4L,
      AreaIdVal,
      WoId.value,
      EquipmentManagerEvent.AreaCapacityReleased(EabId, 10L, 256L, reconciledUnstarted = false, BaseTs + 6L)
    )
    val sBypassHold = foldMustSucceed(sVerifCleared, relWithoutReconcile)
    assert(sBypassHold.invariantWitness.feedbackAckReleasedCapacity)
    assert(InvariantValidator.findFirstBreach(sBypassHold).map(_.invariantCode) == Some(ReadSideConstants.InvariantI3))

    val relWithReconcile = JournalEnvelopeAdapter.fromEquipmentManagerEvent(
      6L,
      "area-d2",
      4L,
      AreaIdVal,
      WoId.value,
      EquipmentManagerEvent.AreaCapacityReleased(EabId, 10L, 256L, reconciledUnstarted = true, BaseTs + 6L)
    )
    val sProperReconcile = foldMustSucceed(sVerifCleared, relWithReconcile)
    assert(!sProperReconcile.invariantWitness.feedbackAckReleasedCapacity)
    assert(InvariantValidator.findFirstBreach(sProperReconcile).isEmpty)

    // --- Defect 3: I-8 strict three-timestamp ordering ---
    val prepAt5000 = JournalEnvelopeAdapter.fromEquipmentHostEvent(
      1L,
      "host-d3",
      1L,
      AreaIdVal,
      EqId,
      WoId.value,
      EquipmentHostEvent.PrepareRequested(
        EqId,
        AreaIdVal,
        EabId,
        WoId,
        LotIdVal,
        PbId,
        NodeA,
        1L,
        1L,
        TokenGenerations(0L, 0L, 0L, 0L),
        SamplePayload,
        5000L
      )
    )
    // 3a: completedAt (3000) < enteredAt (5000) -> I-8
    val procAt3000 = JournalEnvelopeAdapter.fromEquipmentHostEvent(
      2L,
      "host-d3",
      2L,
      AreaIdVal,
      EqId,
      WoId.value,
      EquipmentHostEvent.ProcessingCompletedRecorded(
        EqId,
        AreaIdVal,
        EabId,
        1L,
        2L,
        feedbackEnvelope("fb-d3-3000", HostCompletionKind.TerminalReport, 3000L),
        3000L
      )
    )
    val sBadCompleted = Vector(prepAt5000, procAt3000).foldLeft(base0)(foldMustSucceed(_, _))
    assert(
      InvariantValidator.findFirstBreach(sBadCompleted).map(_.invariantCode) == Some(ReadSideConstants.InvariantI8)
    )

    // 3b: entered (5000) <= completed (8000) but departed (6000) < completed (8000) -> I-8
    val procAt8000 = JournalEnvelopeAdapter.fromEquipmentHostEvent(
      2L,
      "host-d3",
      2L,
      AreaIdVal,
      EqId,
      WoId.value,
      EquipmentHostEvent.ProcessingCompletedRecorded(
        EqId,
        AreaIdVal,
        EabId,
        1L,
        2L,
        feedbackEnvelope("fb-d3-8000", HostCompletionKind.TerminalReport, 8000L),
        8000L
      )
    )
    val departAt6000 = JournalEnvelopeAdapter.fromEquipmentHostEvent(
      3L,
      "host-d3",
      3L,
      AreaIdVal,
      EqId,
      WoId.value,
      EquipmentHostEvent.MaterialDepartedRecorded(EqId, AreaIdVal, EabId, 1L, needsPostConditioning = false, 6000L)
    )
    val sBadDepart = Vector(prepAt5000, procAt8000, departAt6000).foldLeft(base0)(foldMustSucceed(_, _))
    assert(InvariantValidator.findFirstBreach(sBadDepart).map(_.invariantCode) == Some(ReadSideConstants.InvariantI8))

    // 3c: departed (8000) > postConditioningCompleted (2000) -> I-8
    val departAt8000Post = JournalEnvelopeAdapter.fromEquipmentHostEvent(
      3L,
      "host-d3",
      3L,
      AreaIdVal,
      EqId,
      WoId.value,
      EquipmentHostEvent.MaterialDepartedRecorded(EqId, AreaIdVal, EabId, 1L, needsPostConditioning = true, 8000L)
    )
    val postAt2000 = JournalEnvelopeAdapter.fromEquipmentHostEvent(
      4L,
      "host-d3",
      4L,
      AreaIdVal,
      EqId,
      WoId.value,
      EquipmentHostEvent.PostConditioningCompletedRecorded(EqId, AreaIdVal, EabId, 1L, 2000L)
    )
    val sBadPostTs = Vector(prepAt5000, procAt8000, departAt8000Post, postAt2000).foldLeft(base0)(foldMustSucceed(_, _))
    assert(InvariantValidator.findFirstBreach(sBadPostTs).map(_.invariantCode) == Some(ReadSideConstants.InvariantI8))

    // 3d: Positive control entered(5000) <= completed(8000) <= departed(8000) <= postCond(9000) -> GREEN
    val postAt9000 = JournalEnvelopeAdapter.fromEquipmentHostEvent(
      4L,
      "host-d3",
      4L,
      AreaIdVal,
      EqId,
      WoId.value,
      EquipmentHostEvent.PostConditioningCompletedRecorded(EqId, AreaIdVal, EabId, 1L, 9000L)
    )
    val sGoodTs = Vector(prepAt5000, procAt8000, departAt8000Post, postAt9000).foldLeft(base0)(foldMustSucceed(_, _))
    assert(InvariantValidator.findFirstBreach(sGoodTs).isEmpty)
    assert(!sGoodTs.invariantWitness.hostCompletedAtByUnit.contains(EqId))

    // --- Defect 4: Colon-containing IDs / prefix collision isolation (C-02 / R-17) ---
    val areaA = AreaId("a")
    val areaAB = AreaId("a:b")
    val pbA = ProcessBatchId("pb-a")
    val pbAB = ProcessBatchId("pb-ab")
    val eabBC = EquipmentAreaBatchId("b:c")
    val eabC = EquipmentAreaBatchId("c")
    val sColonBase = ReadSideFold.seedAreaCapacity(
      ReadSideFold.seedAreaCapacity(ReadSideProjectionState(), areaA, cap, BaseTs),
      areaAB,
      cap,
      BaseTs
    )
    val sABPulled = Vector(
      JournalEnvelopeAdapter.fromEquipmentManagerEvent(
        1L,
        "area-ab",
        1L,
        areaAB,
        WoId.value,
        EquipmentManagerEvent.AreaBatchRegistered(
          ManagerQueuedEntry(pbAB, WoId, LotIdVal, OrigLotId, 10L, 1000L, 100L, GroupKey("g-ab"), BaseTs + 1L)
        )
      ),
      JournalEnvelopeAdapter.fromEquipmentManagerEvent(
        2L,
        "area-ab",
        2L,
        areaAB,
        WoId.value,
        EquipmentManagerEvent.AreaBatchPulled(eabC, pbAB, WoId, LotIdVal, 10L, 100L, None, BaseTs + 2L)
      )
    ).foldLeft(sColonBase)(foldMustSucceed(_, _))
    // AreaId("a") is idle (0 in-flight), AreaId("a:b") has 10 in-flight -> MUST NOT collide or halt I-4
    assert(InvariantValidator.findFirstBreach(sABPulled).isEmpty)

    // AreaId("a") pulls eab "b:c" (same colon concatenation "a:b:c" as AreaId("a:b") + "c") -> MUST NOT collide
    val sBothPulled = Vector(
      JournalEnvelopeAdapter.fromEquipmentManagerEvent(
        3L,
        "area-a",
        1L,
        areaA,
        WoId.value,
        EquipmentManagerEvent.AreaBatchRegistered(
          ManagerQueuedEntry(pbA, WoId, LotIdVal, OrigLotId, 5L, 500L, 50L, GroupKey("g-a"), BaseTs + 3L)
        )
      ),
      JournalEnvelopeAdapter.fromEquipmentManagerEvent(
        4L,
        "area-a",
        2L,
        areaA,
        WoId.value,
        EquipmentManagerEvent.AreaBatchPulled(eabBC, pbA, WoId, LotIdVal, 5L, 50L, None, BaseTs + 4L)
      )
    ).foldLeft(sABPulled)(foldMustSucceed(_, _))
    assert(InvariantValidator.findFirstBreach(sBothPulled).isEmpty)
    assert(sBothPulled.invariantWitness.activeAreaBatches(areaA).keySet == Set(eabBC))
    assert(sBothPulled.invariantWitness.activeAreaBatches(areaAB).keySet == Set(eabC))

    // Releasing (areaA, eabBC) leaves (areaAB, eabC) untouched
    val sRelA = foldMustSucceed(
      sBothPulled,
      JournalEnvelopeAdapter.fromEquipmentManagerEvent(
        5L,
        "area-a",
        3L,
        areaA,
        WoId.value,
        EquipmentManagerEvent.AreaCapacityReleased(eabBC, 5L, 50L, reconciledUnstarted = false, BaseTs + 5L)
      )
    )
    assert(InvariantValidator.findFirstBreach(sRelA).isEmpty)
    assert(!sRelA.invariantWitness.activeAreaBatches.contains(areaA))
    assert(sRelA.invariantWitness.activeAreaBatches(areaAB).keySet == Set(eabC))

    // EquipmentId("eq") vs EquipmentId("eq:1") clearHostStartGens isolation
    val eqPrefix = EquipmentId("eq")
    val eqColon = EquipmentId("eq:1")
    val sHostColon = Vector(
      JournalEnvelopeAdapter.fromEquipmentHostEvent(
        1L,
        "h-eq-colon",
        1L,
        AreaIdVal,
        eqColon,
        WoId.value,
        EquipmentHostEvent.HostAuthoritativeGenerationUpdated(RotationScope.SystemScope, 5L, BaseTs + 1L)
      ),
      JournalEnvelopeAdapter.fromEquipmentHostEvent(
        2L,
        "h-eq-colon",
        2L,
        AreaIdVal,
        eqColon,
        WoId.value,
        EquipmentHostEvent.PrepareRequested(
          eqColon,
          AreaIdVal,
          eabC,
          WoId,
          LotIdVal,
          pbAB,
          NodeA,
          1L,
          1L,
          TokenGenerations(6L, 0L, 0L, 0L),
          SamplePayload,
          BaseTs + 2L
        )
      ),
      JournalEnvelopeAdapter.fromEquipmentHostEvent(
        3L,
        "h-eq-prefix",
        1L,
        AreaIdVal,
        eqPrefix,
        WoId.value,
        EquipmentHostEvent.PrepareRequested(
          eqPrefix,
          AreaIdVal,
          eabBC,
          WoId,
          LotIdVal,
          pbA,
          NodeA,
          1L,
          1L,
          TokenGenerations(0L, 0L, 0L, 0L),
          SamplePayload,
          BaseTs + 3L
        )
      ),
      JournalEnvelopeAdapter.fromEquipmentHostEvent(
        4L,
        "h-eq-prefix",
        2L,
        AreaIdVal,
        eqPrefix,
        WoId.value,
        EquipmentHostEvent.PrepareRejected(
          eabBC,
          1L,
          2L,
          CoreRejectCodes.harmless("REJ_PREFIX"),
          PrepareFailureDisposition.RetrySameStep,
          BaseTs + 4L
        )
      )
    ).foldLeft(base0)(foldMustSucceed(_, _))
    // Clearing eqPrefix MUST NOT wipe eqColon's startGen -> I-5 MUST still detect eqColon startGen(6) > authGen(5)!
    assert(!sHostColon.invariantWitness.hostStartGenByUnit.contains(eqPrefix))
    assert(sHostColon.invariantWitness.hostStartGenByUnit.get(eqColon).flatMap(_.get("system")) == Some(6L))
    assert(InvariantValidator.findFirstBreach(sHostColon).map(_.invariantCode) == Some(ReadSideConstants.InvariantI5))

    // --- Defect 5: ControlPlane envelope identity & rotation target generation monotonicity ---
    val foreignCpEnv = JournalEnvelopeAdapter.fromControlPlaneEvent(
      1L,
      "cp-foreign",
      1L,
      "foreign-cp",
      ControlPlaneEvent.RotationCommitted(RotationScope.SystemScope, 1L, Set.empty, BaseTs + 1L)
    )
    assert(
      ReadSideFold.ingestEnvelope(base0, foreignCpEnv) ==
        ProjectionOutcome.Rejected(CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionInvalidEnvelopeIdentity))
    )

    val sCpGen5 = Vector(
      JournalEnvelopeAdapter.fromControlPlaneEvent(
        1L,
        "cp-d5",
        1L,
        CpId,
        ControlPlaneEvent.RotationInitiated(
          RotationScope.SystemScope,
          5L,
          Set(AreaIdVal),
          BaseTs + 1000L,
          "op-1",
          "init-5",
          BaseTs + 1L
        )
      ),
      JournalEnvelopeAdapter.fromControlPlaneEvent(
        2L,
        "cp-d5",
        2L,
        CpId,
        ControlPlaneEvent.AreaRotationAckRecorded(AreaIdVal, 5L, BaseTs + 2L)
      ),
      JournalEnvelopeAdapter.fromControlPlaneEvent(
        3L,
        "cp-d5",
        3L,
        CpId,
        ControlPlaneEvent.RotationCommitted(RotationScope.SystemScope, 5L, Set(AreaIdVal), BaseTs + 3L)
      )
    ).foldLeft(base0)(foldMustSucceed(_, _))
    assert(InvariantValidator.findFirstBreach(sCpGen5).isEmpty)

    // Initiating lower (2L) or equal (5L) targetGeneration after systemGeneration=5 -> I-5
    val sCpInitRegress = foldMustSucceed(
      sCpGen5,
      JournalEnvelopeAdapter.fromControlPlaneEvent(
        4L,
        "cp-d5",
        4L,
        CpId,
        ControlPlaneEvent.RotationInitiated(
          RotationScope.SystemScope,
          2L,
          Set(AreaIdVal),
          BaseTs + 1000L,
          "op-1",
          "regress",
          BaseTs + 4L
        )
      )
    )
    assert(
      InvariantValidator.findFirstBreach(sCpInitRegress).map(_.invariantCode) == Some(ReadSideConstants.InvariantI5)
    )

    val sCpInitEqual = foldMustSucceed(
      sCpGen5,
      JournalEnvelopeAdapter.fromControlPlaneEvent(
        4L,
        "cp-d5",
        4L,
        CpId,
        ControlPlaneEvent.RotationInitiated(
          RotationScope.SystemScope,
          5L,
          Set(AreaIdVal),
          BaseTs + 1000L,
          "op-1",
          "equal-not-monotonic",
          BaseTs + 4L
        )
      )
    )
    assert(InvariantValidator.findFirstBreach(sCpInitEqual).map(_.invariantCode) == Some(ReadSideConstants.InvariantI5))

    // Superseding with target <= committed (2L) OR same-scope target <= active barrier target (7L -> 6L) -> I-5
    val sCpSupBelowCommitted = foldMustSucceed(
      sCpGen5,
      JournalEnvelopeAdapter.fromControlPlaneEvent(
        4L,
        "cp-d5",
        4L,
        CpId,
        ControlPlaneEvent.RotationSuperseded(
          RotationScope.SystemScope,
          6L,
          RotationScope.SystemScope,
          2L,
          Set(AreaIdVal),
          "op-1",
          "regress-sup",
          BaseTs + 4L
        )
      )
    )
    assert(
      InvariantValidator.findFirstBreach(sCpSupBelowCommitted).map(_.invariantCode) == Some(
        ReadSideConstants.InvariantI5
      )
    )

    val sCpActive7 = foldMustSucceed(
      sCpGen5,
      JournalEnvelopeAdapter.fromControlPlaneEvent(
        4L,
        "cp-d5",
        4L,
        CpId,
        ControlPlaneEvent.RotationInitiated(
          RotationScope.SystemScope,
          7L,
          Set(AreaIdVal),
          BaseTs + 1000L,
          "op-1",
          "active-7",
          BaseTs + 4L
        )
      )
    )
    assert(InvariantValidator.findFirstBreach(sCpActive7).isEmpty)
    val sCpSupBelowActive = foldMustSucceed(
      sCpActive7,
      JournalEnvelopeAdapter.fromControlPlaneEvent(
        5L,
        "cp-d5",
        5L,
        CpId,
        ControlPlaneEvent.RotationSuperseded(
          RotationScope.SystemScope,
          7L,
          RotationScope.SystemScope,
          6L,
          Set(AreaIdVal),
          "op-1",
          "regress-active",
          BaseTs + 5L
        )
      )
    )
    assert(
      InvariantValidator.findFirstBreach(sCpSupBelowActive).map(_.invariantCode) == Some(ReadSideConstants.InvariantI5)
    )

    // --- Defect 6: Blank workOrderId/lotId rejected on LotInitialized + manual disposition preserves side-branch PB ---
    val blankWoLotEnv = ProjectionEnvelope(
      globalSeq = 1L,
      persistenceId = "lot-blank-wo",
      sequenceNr = 1L,
      correlationId = "corr-non-blank",
      aggregateKind = AggregateKind.Lot,
      aggregateId = OrigLotId.value,
      schemaVersion = ReadSideConstants.SupportedSchemaVersion,
      occurredAtMillis = BaseTs + 1L,
      operatorId = None,
      reason = None,
      payload = JournalEventPayload.Lot(
        WorkOrderId(""),
        OrigLotId,
        LotEvent.LotInitialized(
          OrigLotId,
          LotId("lot-ok"),
          WorkOrderId(""),
          10L,
          1000L,
          NodeA,
          ExecTok,
          SampleToken,
          65536L,
          64,
          BaseTs + 1L
        )
      )
    )
    assert(
      ReadSideFold.ingestEnvelope(base0, blankWoLotEnv) ==
        ProjectionOutcome.Rejected(CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionInvalidEnvelopeIdentity))
    )
    val blankLotIdEnv = JournalEnvelopeAdapter.fromLotEvent(
      1L,
      "lot-blank-id",
      1L,
      WoId,
      OrigLotId,
      LotEvent.LotInitialized(
        OrigLotId,
        LotId("   "),
        WoId,
        10L,
        1000L,
        NodeA,
        ExecTok,
        SampleToken,
        65536L,
        64,
        BaseTs + 1L
      )
    )
    assert(
      ReadSideFold.ingestEnvelope(base0, blankLotIdEnv) ==
        ProjectionOutcome.Rejected(CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionInvalidEnvelopeIdentity))
    )

    // Manual disposition settling uncertainItems MUST NOT drop a live side-branch ProcessBatchRow
    val pbMainD6 = ProcessBatchId("pb-d6-main")
    val pbSideD6 = ProcessBatchId("pb-d6-side")
    val sLotWithSide = Vector(
      JournalEnvelopeAdapter.fromLotEvent(
        1L,
        "lot-d6",
        1L,
        WoId,
        OrigLotId,
        LotEvent.LotInitialized(
          OrigLotId,
          LotIdVal,
          WoId,
          10L,
          1000L,
          NodeA,
          ExecTok,
          SampleToken,
          65536L,
          64,
          BaseTs + 1L
        )
      ),
      JournalEnvelopeAdapter.fromLotEvent(
        2L,
        "lot-d6",
        2L,
        WoId,
        OrigLotId,
        LotEvent.ProcessBatchDispatched(
          pbMainD6,
          NodeA,
          ExecTok,
          10L,
          1000L,
          isDecisionPoint = false,
          countsTowardConservation = true,
          BaseTs + 2L
        )
      ),
      JournalEnvelopeAdapter.fromLotEvent(
        3L,
        "lot-d6",
        3L,
        WoId,
        OrigLotId,
        LotEvent.FeedbackSettled(
          FeedbackId("fb-d6-unc"),
          Some(pbMainD6),
          NodeA,
          SettlementClass.Uncertain,
          10L,
          1000L,
          fromManualDisposition = false,
          clearsDecisionTracking = false,
          closesLotTerminal = false,
          BaseTs + 3L
        )
      ),
      JournalEnvelopeAdapter.fromLotEvent(
        4L,
        "lot-d6",
        4L,
        WoId,
        OrigLotId,
        LotEvent.ProcessBatchDispatched(
          pbSideD6,
          NodeB,
          ExecTok,
          4L,
          400L,
          isDecisionPoint = false,
          countsTowardConservation = false,
          BaseTs + 4L
        )
      )
    ).foldLeft(base0)(foldMustSucceed(_, _))
    assert(sLotWithSide.lots(OrigLotId).uncertainItems == 10L)
    assert(sLotWithSide.lots(OrigLotId).activeProcessBatches.map(_.processBatchId) == Vector(pbSideD6))

    val sAfterManualDisp = foldMustSucceed(
      sLotWithSide,
      JournalEnvelopeAdapter.fromLotEvent(
        5L,
        "lot-d6",
        5L,
        WoId,
        OrigLotId,
        LotEvent.FeedbackSettled(
          FeedbackId("fb-d6-manual"),
          Some(pbSideD6),
          NodeA,
          SettlementClass.Succeeded,
          5L,
          500L,
          fromManualDisposition = true,
          clearsDecisionTracking = false,
          closesLotTerminal = false,
          BaseTs + 5L
        )
      )
    )
    val lotAfterManual = sAfterManualDisp.lots(OrigLotId)
    assert(lotAfterManual.uncertainItems == 5L)
    assert(lotAfterManual.completedItems == 5L)
    assert(lotAfterManual.activeProcessBatches.map(_.processBatchId) == Vector(pbSideD6))
    assert(InvariantValidator.findFirstBreach(sAfterManualDisp).isEmpty)
  }

  test(
    "Adversarial Review Round 2 (Defects 1-5): WorkOrderTombstoned & Terminal WIP, Area heldForVerification/in-flight dup/workOrderIds, CP barrier/token gens, Host monotonic taskRunEpoch, and TimelineView cross-refs"
  ) {
    val cap = Capacity.create(100L, 16384L, 50L, 10).fold(e => fail(s"$e"), identity)
    val conwip = WorkOrderConwipLimit.create(100L, Some(16384L)).fold(e => fail(s"$e"), identity)
    val base0 = ReadSideFold.seedAreaCapacity(ReadSideProjectionState(), AreaIdVal, cap, BaseTs)

    // --- Defect 1: WorkOrderTombstoned identity/phase bypass & Terminal/Tombstoned open WIP check ---
    val woInit = JournalEnvelopeAdapter.fromWorkOrderEvent(
      1L,
      "wo-r2",
      1L,
      WoId,
      WorkOrderEvent.WorkOrderActivated(
        ActivationKey("ak-r2"),
        WoId,
        "fp-r2",
        None,
        conwip,
        Some(50L),
        Some(5000L),
        BaseTs + 1L
      )
    )
    val sWoActive = foldMustSucceed(base0, woInit)

    // 1a. Mismatched tombstone.workOrderId rejected with PROJECTION_INVALID_ENVELOPE_IDENTITY
    val foreignTomb = JournalEnvelopeAdapter.fromWorkOrderEvent(
      2L,
      "wo-r2",
      2L,
      WoId,
      WorkOrderEvent.WorkOrderTombstoned(
        ActivationTombstone(ActivationKey("ak-OTHER"), WorkOrderId("wo-OTHER"), "fp-OTHER", "rcpt-other", BaseTs + 2L),
        BaseTs + 2L
      )
    )
    assert(
      ReadSideFold.ingestEnvelope(sWoActive, foreignTomb) ==
        ProjectionOutcome.Rejected(CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionInvalidEnvelopeIdentity))
    )

    // 1b. Active -> Tombstoned lifecycle skip trips I-9
    val skipTermTomb = JournalEnvelopeAdapter.fromWorkOrderEvent(
      2L,
      "wo-r2",
      2L,
      WoId,
      WorkOrderEvent.WorkOrderTombstoned(
        ActivationTombstone(ActivationKey("ak-r2"), WoId, "fp-r2", "rcpt-skip", BaseTs + 2L),
        BaseTs + 2L
      )
    )
    assert(
      InvariantValidator.findFirstBreach(foldMustSucceed(sWoActive, skipTermTomb)).map(_.invariantCode) ==
        Some(ReadSideConstants.InvariantI9)
    )

    // 1c. Terminal -> Tombstoned with mismatched activationKey or paramFingerprint trips I-9
    val sWoTermZero = foldMustSucceed(
      sWoActive,
      JournalEnvelopeAdapter.fromWorkOrderEvent(
        2L,
        "wo-r2",
        2L,
        WoId,
        WorkOrderEvent.WorkOrderPhaseChanged(WorkOrderPhase.Terminal("rcpt-r2", BaseTs + 2L), BaseTs + 2L)
      )
    )
    assert(InvariantValidator.findFirstBreach(sWoTermZero).isEmpty)

    val badKeyTomb = JournalEnvelopeAdapter.fromWorkOrderEvent(
      3L,
      "wo-r2",
      3L,
      WoId,
      WorkOrderEvent.WorkOrderTombstoned(
        ActivationTombstone(ActivationKey("ak-MISMATCH"), WoId, "fp-r2", "rcpt-r2", BaseTs + 3L),
        BaseTs + 3L
      )
    )
    assert(
      InvariantValidator.findFirstBreach(foldMustSucceed(sWoTermZero, badKeyTomb)).map(_.invariantCode) ==
        Some(ReadSideConstants.InvariantI9)
    )

    val badFpTomb = JournalEnvelopeAdapter.fromWorkOrderEvent(
      3L,
      "wo-r2",
      3L,
      WoId,
      WorkOrderEvent.WorkOrderTombstoned(
        ActivationTombstone(ActivationKey("ak-r2"), WoId, "fp-MISMATCH", "rcpt-r2", BaseTs + 3L),
        BaseTs + 3L
      )
    )
    assert(
      InvariantValidator.findFirstBreach(foldMustSucceed(sWoTermZero, badFpTomb)).map(_.invariantCode) ==
        Some(ReadSideConstants.InvariantI9)
    )

    // 1d. Terminal/Tombstoned WorkOrder with open WIP (Single-Field Perturbation Table across all 5 open WIP fields -> I-1)
    val baseTermWo = sWoTermZero.workOrders(WoId)
    val openWipPerturbations: Vector[(String, WorkOrderView)] = Vector(
      (
        "inFlightItems",
        baseTermWo.copy(
          scannedItems = 10L,
          unscannedItems = 40L,
          dispatchedItems = 10L,
          inFlightItems = 10L
        )
      ),
      (
        "conwipActiveWipBytes",
        baseTermWo.copy(conwipActiveWipBytes = 256L)
      ),
      (
        "inFlightAmountMinor",
        baseTermWo.copy(
          scannedAmountMinor = 500L,
          unscannedAmountMinor = 4500L,
          dispatchedAmountMinor = 500L,
          inFlightAmountMinor = 500L
        )
      ),
      (
        "uncertainHeldAmountMinor",
        baseTermWo.copy(
          scannedAmountMinor = 500L,
          unscannedAmountMinor = 4500L,
          dispatchedAmountMinor = 500L,
          uncertainHeldAmountMinor = 500L
        )
      ),
      (
        "pendingBreakpointAmountMinor",
        baseTermWo.copy(
          scannedAmountMinor = 500L,
          unscannedAmountMinor = 4500L,
          dispatchedAmountMinor = 500L,
          pendingBreakpointAmountMinor = 500L
        )
      )
    )
    openWipPerturbations.foreach { case (fieldName, perturbedWo) =>
      val sPerturbed = sWoTermZero.copy(workOrders = Map(WoId -> perturbedWo))
      assert(
        InvariantValidator.findFirstBreach(sPerturbed).map(_.invariantCode) == Some(ReadSideConstants.InvariantI1),
        s"Expected I-1 breach for Terminal WorkOrder open WIP field=$fieldName"
      )
      val sTombPerturbed =
        sWoTermZero.copy(workOrders = Map(WoId -> perturbedWo.copy(phase = ReadSideConstants.PhaseTombstoned)))
      assert(
        InvariantValidator.findFirstBreach(sTombPerturbed).map(_.invariantCode) == Some(ReadSideConstants.InvariantI1),
        s"Expected I-1 breach for Tombstoned WorkOrder open WIP field=$fieldName"
      )
    }

    // --- Defect 2: Area heldForVerification bypass, HoldForVerification qty check, in-flight dup PB, GroupingLoad workOrderIds ---
    val pbA = ProcessBatchId("pb-r2-a")
    val pbB = ProcessBatchId("pb-r2-b")
    val eabA = EquipmentAreaBatchId("eab-r2-a")
    val eabGrp = EquipmentAreaBatchId("eab-r2-grp")
    val sAreaPulled = Vector(
      JournalEnvelopeAdapter.fromEquipmentManagerEvent(
        1L,
        "area-r2",
        1L,
        AreaIdVal,
        WoId.value,
        EquipmentManagerEvent.AreaBatchRegistered(
          ManagerQueuedEntry(pbA, WoId, LotIdVal, OrigLotId, 10L, 1000L, 100L, GroupKey("g-r2"), BaseTs + 1L)
        )
      ),
      JournalEnvelopeAdapter.fromEquipmentManagerEvent(
        2L,
        "area-r2",
        2L,
        AreaIdVal,
        WoId.value,
        EquipmentManagerEvent.AreaBatchPulled(eabA, pbA, WoId, LotIdVal, 10L, 100L, Some(EqId), BaseTs + 2L)
      )
    ).foldLeft(base0)(foldMustSucceed(_, _))

    // 2a. Duplicate AreaBatchRegistered(pbA) while pbA is in-flight -> PROJECTION_DUPLICATE_ENTRY
    val dupInFlightReg = JournalEnvelopeAdapter.fromEquipmentManagerEvent(
      3L,
      "area-r2",
      3L,
      AreaIdVal,
      WoId.value,
      EquipmentManagerEvent.AreaBatchRegistered(
        ManagerQueuedEntry(pbA, WoId, LotIdVal, OrigLotId, 10L, 1000L, 100L, GroupKey("g-r2"), BaseTs + 3L)
      )
    )
    assert(
      ReadSideFold.ingestEnvelope(sAreaPulled, dupInFlightReg) ==
        ProjectionOutcome.Rejected(CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionDuplicateEntry))
    )

    // 2b. HoldForVerification with mismatched quantities -> PROJECTION_STORED_FLAG_CONFLICT
    val badHoldItems = JournalEnvelopeAdapter.fromEquipmentManagerEvent(
      3L,
      "area-r2",
      3L,
      AreaIdVal,
      WoId.value,
      EquipmentManagerEvent.AreaPrepareFailedAccounted(
        eabA,
        CoreRejectCodes.dangerousKeepAlive("PREP_KEEP"),
        PrepareFailureAction.HoldForVerification(eabA, 999L, 100L),
        BaseTs + 3L
      )
    )
    assert(
      ReadSideFold.ingestEnvelope(sAreaPulled, badHoldItems) ==
        ProjectionOutcome.Rejected(CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionStoredFlagConflict))
    )
    val badHoldBytes = JournalEnvelopeAdapter.fromEquipmentManagerEvent(
      3L,
      "area-r2",
      3L,
      AreaIdVal,
      WoId.value,
      EquipmentManagerEvent.AreaPrepareFailedAccounted(
        eabA,
        CoreRejectCodes.dangerousKeepAlive("PREP_KEEP"),
        PrepareFailureAction.HoldForVerification(eabA, 10L, 999L),
        BaseTs + 3L
      )
    )
    assert(
      ReadSideFold.ingestEnvelope(sAreaPulled, badHoldBytes) ==
        ProjectionOutcome.Rejected(CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionStoredFlagConflict))
    )

    // 2c. Once heldForVerification == true, RedispatchInArea and second HoldForVerification are rejected with PROJECTION_STORED_FLAG_CONFLICT
    val sAreaHeld = foldMustSucceed(
      sAreaPulled,
      JournalEnvelopeAdapter.fromEquipmentManagerEvent(
        3L,
        "area-r2",
        3L,
        AreaIdVal,
        WoId.value,
        EquipmentManagerEvent.AreaPrepareFailedAccounted(
          eabA,
          CoreRejectCodes.dangerousKeepAlive("PREP_KEEP"),
          PrepareFailureAction.HoldForVerification(eabA, 10L, 100L),
          BaseTs + 3L
        )
      )
    )
    val redispatchAfterHold = JournalEnvelopeAdapter.fromEquipmentManagerEvent(
      4L,
      "area-r2",
      4L,
      AreaIdVal,
      WoId.value,
      EquipmentManagerEvent.AreaPrepareFailedAccounted(
        eabA,
        CoreRejectCodes.retryable("PREP_RETRY"),
        PrepareFailureAction.RedispatchInArea(1, 2),
        BaseTs + 4L
      )
    )
    assert(
      ReadSideFold.ingestEnvelope(sAreaHeld, redispatchAfterHold) ==
        ProjectionOutcome.Rejected(CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionStoredFlagConflict))
    )
    val secondHold = JournalEnvelopeAdapter.fromEquipmentManagerEvent(
      4L,
      "area-r2",
      4L,
      AreaIdVal,
      WoId.value,
      EquipmentManagerEvent.AreaPrepareFailedAccounted(
        eabA,
        CoreRejectCodes.dangerousKeepAlive("PREP_KEEP_2"),
        PrepareFailureAction.HoldForVerification(eabA, 10L, 100L),
        BaseTs + 4L
      )
    )
    assert(
      ReadSideFold.ingestEnvelope(sAreaHeld, secondHold) ==
        ProjectionOutcome.Rejected(CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionStoredFlagConflict))
    )

    // 2d. AreaGroupingLoaded with mutated workOrderIds (matching lotIds) -> I-4, and in-flight dup PB after GroupingLoad -> DUPLICATE
    val sAreaRegB = foldMustSucceed(
      base0,
      JournalEnvelopeAdapter.fromEquipmentManagerEvent(
        1L,
        "area-r2-grp",
        1L,
        AreaIdVal,
        WoId.value,
        EquipmentManagerEvent.AreaBatchRegistered(
          ManagerQueuedEntry(pbB, WoId, LotIdVal, OrigLotId, 8L, 800L, 128L, GroupKey("g-r2"), BaseTs + 1L)
        )
      )
    )
    val badWoGrp = JournalEnvelopeAdapter.fromEquipmentManagerEvent(
      2L,
      "area-r2-grp",
      2L,
      AreaIdVal,
      WoId.value,
      EquipmentManagerEvent.AreaGroupingLoaded(
        eabGrp,
        Vector(pbB),
        Vector(WorkOrderId("wo-MUTATED")),
        Vector(LotIdVal),
        GroupKey("g-r2"),
        8L,
        128L,
        Some(EqId),
        BaseTs + 2L
      )
    )
    assert(
      InvariantValidator.findFirstBreach(foldMustSucceed(sAreaRegB, badWoGrp)).map(_.invariantCode) ==
        Some(ReadSideConstants.InvariantI4)
    )
    val validGrp = JournalEnvelopeAdapter.fromEquipmentManagerEvent(
      2L,
      "area-r2-grp",
      2L,
      AreaIdVal,
      WoId.value,
      EquipmentManagerEvent.AreaGroupingLoaded(
        eabGrp,
        Vector(pbB),
        Vector(WoId),
        Vector(LotIdVal),
        GroupKey("g-r2"),
        8L,
        128L,
        Some(EqId),
        BaseTs + 2L
      )
    )
    val sAreaGrp = foldMustSucceed(sAreaRegB, validGrp)
    assert(InvariantValidator.findFirstBreach(sAreaGrp).isEmpty)
    val dupAfterGrp = JournalEnvelopeAdapter.fromEquipmentManagerEvent(
      3L,
      "area-r2-grp",
      3L,
      AreaIdVal,
      WoId.value,
      EquipmentManagerEvent.AreaBatchRegistered(
        ManagerQueuedEntry(pbB, WoId, LotIdVal, OrigLotId, 8L, 800L, 128L, GroupKey("g-r2"), BaseTs + 3L)
      )
    )
    assert(
      ReadSideFold.ingestEnvelope(sAreaGrp, dupAfterGrp) ==
        ProjectionOutcome.Rejected(CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionDuplicateEntry))
    )

    // --- Defect 3: ControlPlane rotation barrier ack/commit/orphan checks & TokenIssuedAudit generation checks ---
    val area1 = AreaId("area-cp-1")
    val area2 = AreaId("area-cp-2")
    val rogueArea = AreaId("area-cp-rogue")
    val sBarrierOpen = Vector(
      JournalEnvelopeAdapter.fromControlPlaneEvent(
        1L,
        "cp-r2",
        1L,
        CpId,
        ControlPlaneEvent.RotationInitiated(
          RotationScope.SystemScope,
          2L,
          Set(area1, area2),
          BaseTs + 60000L,
          "op-cp",
          "rotate-2",
          BaseTs + 1L
        )
      ),
      JournalEnvelopeAdapter.fromControlPlaneEvent(
        2L,
        "cp-r2",
        2L,
        CpId,
        ControlPlaneEvent.AreaRotationAckRecorded(area1, 2L, BaseTs + 2L)
      )
    ).foldLeft(base0)(foldMustSucceed(_, _))
    assert(InvariantValidator.findFirstBreach(sBarrierOpen).isEmpty)

    // 3a. Premature RotationCommitted with area2 unacked -> I-5
    val prematureCommit = JournalEnvelopeAdapter.fromControlPlaneEvent(
      3L,
      "cp-r2",
      3L,
      CpId,
      ControlPlaneEvent.RotationCommitted(RotationScope.SystemScope, 2L, Set(area1), BaseTs + 3L)
    )
    assert(
      InvariantValidator.findFirstBreach(foldMustSucceed(sBarrierOpen, prematureCommit)).map(_.invariantCode) ==
        Some(ReadSideConstants.InvariantI5)
    )

    // 3b. Rogue area ack & mismatched generation ack -> I-5 (and rogue area NOT added)
    val rogueAck = JournalEnvelopeAdapter.fromControlPlaneEvent(
      3L,
      "cp-r2",
      3L,
      CpId,
      ControlPlaneEvent.AreaRotationAckRecorded(rogueArea, 2L, BaseTs + 3L)
    )
    val sRogueAck = foldMustSucceed(sBarrierOpen, rogueAck)
    assert(sRogueAck.controlPlane.activeBarrier.exists(!_.ackedAreas.contains(rogueArea)))
    assert(InvariantValidator.findFirstBreach(sRogueAck).map(_.invariantCode) == Some(ReadSideConstants.InvariantI5))

    val wrongGenAck = JournalEnvelopeAdapter.fromControlPlaneEvent(
      3L,
      "cp-r2",
      3L,
      CpId,
      ControlPlaneEvent.AreaRotationAckRecorded(area2, 99L, BaseTs + 3L)
    )
    assert(
      InvariantValidator.findFirstBreach(foldMustSucceed(sBarrierOpen, wrongGenAck)).map(_.invariantCode) ==
        Some(ReadSideConstants.InvariantI5)
    )

    // 3c. Orphan AreaRotationAckRecorded / RotationStuckMarked / RotationEscalated when activeBarrier == None -> I-5
    val orphanAck = JournalEnvelopeAdapter.fromControlPlaneEvent(
      1L,
      "cp-orphan",
      1L,
      CpId,
      ControlPlaneEvent.AreaRotationAckRecorded(area1, 1L, BaseTs + 1L)
    )
    assert(
      InvariantValidator.findFirstBreach(foldMustSucceed(base0, orphanAck)).map(_.invariantCode) ==
        Some(ReadSideConstants.InvariantI5)
    )
    val orphanStuck = JournalEnvelopeAdapter.fromControlPlaneEvent(
      1L,
      "cp-orphan",
      1L,
      CpId,
      ControlPlaneEvent.RotationStuckMarked(RotationScope.SystemScope, 1L, Set(area1), BaseTs + 1L)
    )
    assert(
      InvariantValidator.findFirstBreach(foldMustSucceed(base0, orphanStuck)).map(_.invariantCode) ==
        Some(ReadSideConstants.InvariantI5)
    )
    val orphanEscalated = JournalEnvelopeAdapter.fromControlPlaneEvent(
      1L,
      "cp-orphan",
      1L,
      CpId,
      ControlPlaneEvent.RotationEscalated(RotationScope.SystemScope, 1L, Set(area1), BaseTs + 1L)
    )
    assert(
      InvariantValidator.findFirstBreach(foldMustSucceed(base0, orphanEscalated)).map(_.invariantCode) ==
        Some(ReadSideConstants.InvariantI5)
    )

    // 3d. TokenIssuedAudit with negative or future generation (LotTokenScope & AreaOpsTokenScope) -> I-5
    val lotScope = LotTokenScope(WoId, LotIdVal, Some(AreaIdVal))
    val areaScope = AreaOpsTokenScope
      .create(AreaIdVal, "maint", Set(LifecycleCommandKind.Pause), 30.seconds)
      .fold(e => fail(s"$e"), identity)
    val badTokenAudits = Vector(
      TokenAuditRecord(
        "fp-neg",
        "iss",
        "k1",
        lotScope,
        TokenGenerations(-1L, 0L, 0L, 0L),
        BaseTs + 1000L,
        BaseTs + 1L,
        "op",
        "neg"
      ),
      TokenAuditRecord(
        "fp-fut-sys",
        "iss",
        "k1",
        lotScope,
        TokenGenerations(5L, 0L, 0L, 0L),
        BaseTs + 1000L,
        BaseTs + 1L,
        "op",
        "fut-sys"
      ),
      TokenAuditRecord(
        "fp-fut-wo",
        "iss",
        "k1",
        lotScope,
        TokenGenerations(0L, 2L, 0L, 0L),
        BaseTs + 1000L,
        BaseTs + 1L,
        "op",
        "fut-wo"
      ),
      TokenAuditRecord(
        "fp-fut-area",
        "iss",
        "k1",
        areaScope,
        TokenGenerations(0L, 0L, 0L, 2L),
        BaseTs + 1000L,
        BaseTs + 1L,
        "op",
        "fut-area"
      )
    )
    badTokenAudits.foreach { rec =>
      val env =
        JournalEnvelopeAdapter.fromControlPlaneEvent(1L, "cp-tok", 1L, CpId, ControlPlaneEvent.TokenIssuedAudit(rec))
      assert(
        InvariantValidator.findFirstBreach(foldMustSucceed(base0, env)).map(_.invariantCode) ==
          Some(ReadSideConstants.InvariantI5),
        s"Expected I-5 breach for corrupted TokenIssuedAudit ${rec.tokenFingerprintSha256}"
      )
    }

    // --- Defect 4: HostReadSideFolder.foldPrepareRequested monotonic taskRunEpoch ---
    val hostPrep5 = JournalEnvelopeAdapter.fromEquipmentHostEvent(
      1L,
      "host-mono",
      1L,
      AreaIdVal,
      EqId,
      WoId.value,
      EquipmentHostEvent.PrepareRequested(
        EqId,
        AreaIdVal,
        EabId,
        WoId,
        LotIdVal,
        PbId,
        NodeA,
        taskRunEpoch = 5L,
        transitionEpoch = 1L,
        startGen = TokenGenerations(0L, 0L, 0L, 0L),
        frozenPayload = SamplePayload,
        enteredAtMillis = BaseTs + 10L
      )
    )
    val hostComp5 = JournalEnvelopeAdapter.fromEquipmentHostEvent(
      2L,
      "host-mono",
      2L,
      AreaIdVal,
      EqId,
      WoId.value,
      EquipmentHostEvent.ProcessingCompletedRecorded(
        EqId,
        AreaIdVal,
        EabId,
        taskRunEpoch = 5L,
        transitionEpoch = 2L,
        outboxEntry = HostFeedbackEnvelope(
          FeedbackId("fb-mono-5"),
          EqId,
          AreaIdVal,
          EabId,
          PbId,
          WoId,
          LotIdVal,
          NodeA,
          5L,
          HostCompletionKind.TerminalReport,
          None,
          None,
          BaseTs + 20L
        ),
        completedAtMillis = BaseTs + 20L
      )
    )
    val hostDep5 = JournalEnvelopeAdapter.fromEquipmentHostEvent(
      3L,
      "host-mono",
      3L,
      AreaIdVal,
      EqId,
      WoId.value,
      EquipmentHostEvent.MaterialDepartedRecorded(
        EqId,
        AreaIdVal,
        EabId,
        5L,
        needsPostConditioning = false,
        BaseTs + 30L
      )
    )
    val sHostAfter5 = Vector(hostPrep5, hostComp5, hostDep5).foldLeft(base0)(foldMustSucceed(_, _))
    assert(InvariantValidator.findFirstBreach(sHostAfter5).isEmpty)

    // Regressed epoch 4 (< 5, not in invalidatedTaskEpochs) -> I-8
    val hostPrepRegressed4 = JournalEnvelopeAdapter.fromEquipmentHostEvent(
      4L,
      "host-mono",
      4L,
      AreaIdVal,
      EqId,
      WoId.value,
      EquipmentHostEvent.PrepareRequested(
        EqId,
        AreaIdVal,
        EquipmentAreaBatchId("eab-mono-4"),
        WoId,
        LotIdVal,
        PbId,
        NodeA,
        taskRunEpoch = 4L,
        transitionEpoch = 1L,
        startGen = TokenGenerations(0L, 0L, 0L, 0L),
        frozenPayload = SamplePayload,
        enteredAtMillis = BaseTs + 40L
      )
    )
    assert(
      InvariantValidator.findFirstBreach(foldMustSucceed(sHostAfter5, hostPrepRegressed4)).map(_.invariantCode) ==
        Some(ReadSideConstants.InvariantI8)
    )

    // Monotonic epoch 6 (> 5) -> clean
    val hostPrepOk6 = JournalEnvelopeAdapter.fromEquipmentHostEvent(
      4L,
      "host-mono",
      4L,
      AreaIdVal,
      EqId,
      WoId.value,
      EquipmentHostEvent.PrepareRequested(
        EqId,
        AreaIdVal,
        EquipmentAreaBatchId("eab-mono-6"),
        WoId,
        LotIdVal,
        PbId,
        NodeA,
        taskRunEpoch = 6L,
        transitionEpoch = 1L,
        startGen = TokenGenerations(0L, 0L, 0L, 0L),
        frozenPayload = SamplePayload,
        enteredAtMillis = BaseTs + 40L
      )
    )
    assert(InvariantValidator.findFirstBreach(foldMustSucceed(sHostAfter5, hostPrepOk6)).isEmpty)

    // --- Defect 5: TimelineView cross-reference IDs & zero Some("") on blank WorkOrderId post-init LotEvent ---
    val sLotTlInit = foldMustSucceed(
      base0,
      JournalEnvelopeAdapter.fromLotEvent(
        1L,
        "lot-tl",
        1L,
        WoId,
        OrigLotId,
        LotEvent.LotInitialized(
          OrigLotId,
          LotIdVal,
          WoId,
          10L,
          1000L,
          NodeA,
          ExecTok,
          SampleToken,
          65536L,
          64,
          BaseTs + 1L
        )
      )
    )
    val postInitBlankWoEnv = ProjectionEnvelope(
      globalSeq = 2L,
      persistenceId = "lot-tl",
      sequenceNr = 2L,
      correlationId = WoId.value,
      aggregateKind = AggregateKind.Lot,
      aggregateId = OrigLotId.value,
      schemaVersion = ReadSideConstants.SupportedSchemaVersion,
      occurredAtMillis = BaseTs + 2L,
      operatorId = None,
      reason = None,
      payload = JournalEventPayload.Lot(
        WorkOrderId(""),
        OrigLotId,
        LotEvent.ProcessBatchDispatched(
          ProcessBatchId("pb-tl-1"),
          NodeA,
          ExecTok,
          10L,
          1000L,
          isDecisionPoint = false,
          countsTowardConservation = true,
          BaseTs + 2L
        )
      )
    )
    // Blank WorkOrderId on post-init LotEvent MUST be rejected fail-closed with PROJECTION_INVALID_ENVELOPE_IDENTITY
    assert(
      ReadSideFold.ingestEnvelope(sLotTlInit, postInitBlankWoEnv) ==
        ProjectionOutcome.Rejected(CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionInvalidEnvelopeIdentity))
    )
    val validPostInitDisp = JournalEnvelopeAdapter.fromLotEvent(
      2L,
      "lot-tl",
      2L,
      WoId,
      OrigLotId,
      LotEvent.ProcessBatchDispatched(
        ProcessBatchId("pb-tl-1"),
        NodeA,
        ExecTok,
        10L,
        1000L,
        isDecisionPoint = false,
        countsTowardConservation = true,
        BaseTs + 2L
      )
    )
    val sLotTlDisp = foldMustSucceed(sLotTlInit, validPostInitDisp)
    val dispTl = sLotTlDisp.timeline.last
    assert(dispTl.workOrderId == Some(WoId.value))
    assert(dispTl.originalLotId == Some(OrigLotId.value))
    assert(dispTl.lotId == Some(LotIdVal.value))

    // Verify AreaBatchRegistered, AreaBatchPulled, and Host.PrepareRequested populate workOrderId & lotId on TimelineView
    val areaRegTl = sAreaPulled.timeline.head
    assert(areaRegTl.workOrderId == Some(WoId.value))
    assert(areaRegTl.originalLotId == Some(OrigLotId.value))
    assert(areaRegTl.lotId == Some(LotIdVal.value))
    assert(areaRegTl.areaId == Some(AreaIdVal.value))

    val areaPullTl = sAreaPulled.timeline(1)
    assert(areaPullTl.workOrderId == Some(WoId.value))
    assert(areaPullTl.lotId == Some(LotIdVal.value))
    assert(areaPullTl.equipmentId == Some(EqId.value))
    assert(areaPullTl.equipmentAreaBatchId == Some(eabA.value))

    val hostPrepTl = sHostAfter5.timeline.head
    assert(hostPrepTl.workOrderId == Some(WoId.value))
    assert(hostPrepTl.lotId == Some(LotIdVal.value))
    assert(hostPrepTl.equipmentId == Some(EqId.value))
    assert(hostPrepTl.areaId == Some(AreaIdVal.value))
    assert(hostPrepTl.equipmentAreaBatchId == Some(EabId.value))
  }

  test(
    "Adversarial Regression 22 (7-defect closure): same-WO multi-batch AreaGroupingLoaded, externalTicketRef reset, barrier-less CP commit/unlock I-5, side-branch qty conflict, foldAreaDelta zero-item bytes, and aggregateKind precedence"
  ) {
    val cap = Capacity.create(100L, 16384L, 50L, 4).fold(e => fail(s"$e"), identity)
    val base0 = ReadSideFold.seedAreaCapacity(ReadSideProjectionState(), AreaIdVal, cap, BaseTs)

    // 1. Multi-batch AreaGroupingLoaded sharing a WorkOrderId (matches real EquipmentManager.planPull distinct workOrderIds)
    val pbG1 = ProcessBatchId("pb-grp-1")
    val pbG2 = ProcessBatchId("pb-grp-2")
    val lot2 = LotId("lot-grp-2")
    val eabGrp = EquipmentAreaBatchId("eab-grp-same-wo")
    val sSameWoGroup = Vector(
      JournalEnvelopeAdapter.fromEquipmentManagerEvent(
        1L,
        "area-grp",
        1L,
        AreaIdVal,
        WoId.value,
        EquipmentManagerEvent.AreaBatchRegistered(
          ManagerQueuedEntry(pbG1, WoId, LotIdVal, OrigLotId, 10L, 1000L, 256L, GroupKey("g-wo"), BaseTs + 1L)
        )
      ),
      JournalEnvelopeAdapter.fromEquipmentManagerEvent(
        2L,
        "area-grp",
        2L,
        AreaIdVal,
        WoId.value,
        EquipmentManagerEvent.AreaBatchRegistered(
          ManagerQueuedEntry(
            pbG2,
            WoId,
            lot2,
            OriginalLotId("lot-orig-2"),
            15L,
            1500L,
            512L,
            GroupKey("g-wo"),
            BaseTs + 2L
          )
        )
      ),
      JournalEnvelopeAdapter.fromEquipmentManagerEvent(
        3L,
        "area-grp",
        3L,
        AreaIdVal,
        WoId.value,
        EquipmentManagerEvent.AreaGroupingLoaded(
          equipmentAreaBatchId = eabGrp,
          processBatchIds = Vector(pbG1, pbG2),
          workOrderIds = Vector(WoId), // distinct WO list from real EquipmentManager!
          lotIds = Vector(LotIdVal, lot2),
          groupKey = GroupKey("g-wo"),
          totalItems = 25L,
          totalBytes = 768L,
          assignedEquipmentId = Some(EqId),
          atMillis = BaseTs + 3L
        )
      )
    ).foldLeft(base0)(foldMustSucceed(_, _))
    assert(sSameWoGroup.groupingLoadCount == 1L)
    assert(sSameWoGroup.areas(AreaIdVal).inFlightItems == 25L)
    assert(sSameWoGroup.areas(AreaIdVal).usedBytes == 768L)
    assert(InvariantValidator.findFirstBreach(sSameWoGroup).isEmpty)

    // Wrong distinct workOrderIds set still trips I-4
    val sWrongWoGroup = Vector(
      JournalEnvelopeAdapter.fromEquipmentManagerEvent(
        1L,
        "area-grp-bad",
        1L,
        AreaIdVal,
        WoId.value,
        EquipmentManagerEvent.AreaBatchRegistered(
          ManagerQueuedEntry(pbG1, WoId, LotIdVal, OrigLotId, 10L, 1000L, 256L, GroupKey("g-wo"), BaseTs + 1L)
        )
      ),
      JournalEnvelopeAdapter.fromEquipmentManagerEvent(
        2L,
        "area-grp-bad",
        2L,
        AreaIdVal,
        WoId.value,
        EquipmentManagerEvent.AreaGroupingLoaded(
          equipmentAreaBatchId = eabGrp,
          processBatchIds = Vector(pbG1),
          workOrderIds = Vector(WorkOrderId("wo-corrupt")),
          lotIds = Vector(LotIdVal),
          groupKey = GroupKey("g-wo"),
          totalItems = 10L,
          totalBytes = 256L,
          assignedEquipmentId = None,
          atMillis = BaseTs + 2L
        )
      )
    ).foldLeft(base0)(foldMustSucceed(_, _))
    assert(
      InvariantValidator.findFirstBreach(sWrongWoGroup).map(_.invariantCode) == Some(ReadSideConstants.InvariantI4)
    )

    // 2. EquipmentUnitRow.externalTicketRef resets on MaterialDeparted, PrepareRequested, PrepareRejected(!hold), VerificationResolved(ConfirmedNotStarted)
    val eab2 = EquipmentAreaBatchId("eab-tkt-2")
    val sAfterBatch1Depart = Vector(
      JournalEnvelopeAdapter.fromEquipmentHostEvent(
        1L,
        "h-tkt",
        1L,
        AreaIdVal,
        EqId,
        WoId.value,
        EquipmentHostEvent.PrepareRequested(
          EqId,
          AreaIdVal,
          EabId,
          WoId,
          LotIdVal,
          PbId,
          NodeA,
          1L,
          1L,
          TokenGenerations(0L, 0L, 0L, 0L),
          SamplePayload,
          BaseTs + 1L
        )
      ),
      JournalEnvelopeAdapter.fromEquipmentHostEvent(
        2L,
        "h-tkt",
        2L,
        AreaIdVal,
        EqId,
        WoId.value,
        EquipmentHostEvent.Started(EabId, 1L, 2L, Some(ExternalTicketRef("tkt-batch-1")), BaseTs + 2L)
      ),
      JournalEnvelopeAdapter.fromEquipmentHostEvent(
        3L,
        "h-tkt",
        3L,
        AreaIdVal,
        EqId,
        WoId.value,
        EquipmentHostEvent.ProcessingCompletedRecorded(
          EqId,
          AreaIdVal,
          EabId,
          1L,
          3L,
          feedbackEnvelope("fb-tkt-1", HostCompletionKind.TerminalReport, BaseTs + 3L),
          BaseTs + 3L
        )
      ),
      JournalEnvelopeAdapter.fromEquipmentHostEvent(
        4L,
        "h-tkt",
        4L,
        AreaIdVal,
        EqId,
        WoId.value,
        EquipmentHostEvent.MaterialDepartedRecorded(
          EqId,
          AreaIdVal,
          EabId,
          1L,
          needsPostConditioning = false,
          BaseTs + 4L
        )
      )
    ).foldLeft(base0)(foldMustSucceed(_, _))
    assert(sAfterBatch1Depart.areas(AreaIdVal).units.head.externalTicketRef == None)

    val sBatch2Prep = foldMustSucceed(
      sAfterBatch1Depart,
      JournalEnvelopeAdapter.fromEquipmentHostEvent(
        5L,
        "h-tkt",
        5L,
        AreaIdVal,
        EqId,
        WoId.value,
        EquipmentHostEvent.PrepareRequested(
          EqId,
          AreaIdVal,
          eab2,
          WoId,
          LotIdVal,
          PbId,
          NodeA,
          2L,
          1L,
          TokenGenerations(0L, 0L, 0L, 0L),
          SamplePayload,
          BaseTs + 5L
        )
      )
    )
    assert(sBatch2Prep.areas(AreaIdVal).units.head.externalTicketRef == None)

    // 3. Barrier-less RotationCommitted & RotationBarrierUnlockedManually MUST fail-closed on I-5
    val bareCommit = JournalEnvelopeAdapter.fromControlPlaneEvent(
      1L,
      "cp-bare-commit",
      1L,
      CpId,
      ControlPlaneEvent.RotationCommitted(RotationScope.SystemScope, 5L, Set.empty, BaseTs + 1L)
    )
    assert(
      InvariantValidator.findFirstBreach(foldMustSucceed(base0, bareCommit)).map(_.invariantCode) == Some(
        ReadSideConstants.InvariantI5
      )
    )

    val bareUnlock = JournalEnvelopeAdapter.fromControlPlaneEvent(
      1L,
      "cp-bare-unlock",
      1L,
      CpId,
      ControlPlaneEvent.RotationBarrierUnlockedManually(
        RotationScope.SystemScope,
        5L,
        Set(AreaIdVal),
        BarrierFenceConfirmation.OldTokensExpired("bare-unlock"),
        "op-admin",
        "bare-unlock",
        BaseTs + 1L
      )
    )
    assert(
      InvariantValidator.findFirstBreach(foldMustSucceed(base0, bareUnlock)).map(_.invariantCode) == Some(
        ReadSideConstants.InvariantI5
      )
    )

    // 5. Side-branch FeedbackSettled mismatched (itemCount, amountMinor) rejected with PROJECTION_STORED_FLAG_CONFLICT
    val pbSide = ProcessBatchId("pb-side-mismatch")
    val sWithSide = Vector(
      JournalEnvelopeAdapter.fromLotEvent(
        1L,
        "lot-sb",
        1L,
        WoId,
        OrigLotId,
        LotEvent.LotInitialized(
          OrigLotId,
          LotIdVal,
          WoId,
          10L,
          1000L,
          NodeA,
          ExecTok,
          SampleToken,
          65536L,
          64,
          BaseTs + 1L
        )
      ),
      JournalEnvelopeAdapter.fromLotEvent(
        2L,
        "lot-sb",
        2L,
        WoId,
        OrigLotId,
        LotEvent.ProcessBatchDispatched(
          pbSide,
          NodeA,
          ExecTok,
          5L,
          500L,
          isDecisionPoint = false,
          countsTowardConservation = false,
          BaseTs + 2L
        )
      )
    ).foldLeft(base0)(foldMustSucceed(_, _))
    val badSideSettle = JournalEnvelopeAdapter.fromLotEvent(
      3L,
      "lot-sb",
      3L,
      WoId,
      OrigLotId,
      LotEvent.FeedbackSettled(
        FeedbackId("fb-side-bad"),
        Some(pbSide),
        NodeA,
        SettlementClass.Succeeded,
        999L,
        888L,
        fromManualDisposition = false,
        clearsDecisionTracking = false,
        closesLotTerminal = false,
        BaseTs + 3L
      )
    )
    assert(
      ReadSideFold.ingestEnvelope(sWithSide, badSideSettle) ==
        ProjectionOutcome.Rejected(CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionStoredFlagConflict))
    )

    // 6. foldAreaDelta(deltaItems = 0, deltaBytes > 0) rejected fail-closed so it cannot self-corrupt I-4
    val badAreaDelta = FoldReadTableCommand(
      tableKind = FoldTableKind.EquipmentAreaView,
      targetId = AreaIdVal.value,
      expectedIdentity = AreaIdVal.value,
      targetEntryExists = true,
      storedFlagMatches = true,
      countsTowardConservation = true,
      deltaItems = 0L,
      deltaAmountMinor = 0L,
      deltaBytes = 128L,
      zeroItemProcessBatch = false,
      lotIdMutatedOnGrouping = false,
      occurredAtMillis = BaseTs + 10L
    )
    assert(
      ReadSideFold.foldReadTable(base0, badAreaDelta) ==
        ProjectionOutcome.Rejected(CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionZeroItemBatchForbidden))
    )

    // 7. aggregateKind mismatch MUST reject with PROJECTION_INVALID_ENVELOPE_IDENTITY BEFORE occurredAtMillis/schemaVersion
    val mismatchedKindBadSchema = ProjectionEnvelope(
      globalSeq = 1L,
      persistenceId = "wo-kind-mismatch",
      sequenceNr = 1L,
      correlationId = WoId.value,
      aggregateKind = AggregateKind.WorkOrder,
      aggregateId = OrigLotId.value,
      schemaVersion = 99,
      occurredAtMillis = 0L,
      operatorId = None,
      reason = None,
      payload = JournalEventPayload.Lot(
        WoId,
        OrigLotId,
        LotEvent.LotInitialized(
          OrigLotId,
          LotIdVal,
          WoId,
          10L,
          1000L,
          NodeA,
          ExecTok,
          SampleToken,
          65536L,
          64,
          BaseTs + 1L
        )
      )
    )
    assert(
      ReadSideFold.ingestEnvelope(base0, mismatchedKindBadSchema) ==
        ProjectionOutcome.Rejected(CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionInvalidEnvelopeIdentity))
    )
  }

  test(
    "Adversarial Regression 18: terminal close with unsettled non-conservation side-branch ProcessBatch halts I-1, and BreakpointDispatchReleased rejects side-branch conservation mismatch"
  ) {
    val pbMain = ProcessBatchId("pb-reg18-main")
    val pbSide = ProcessBatchId("pb-reg18-side")
    val initEnv = JournalEnvelopeAdapter.fromLotEvent(
      1L,
      "lot-reg18",
      1L,
      WoId,
      OrigLotId,
      LotEvent.LotInitialized(
        OrigLotId,
        LotIdVal,
        WoId,
        10L,
        1000L,
        NodeA,
        ExecTok,
        SampleToken,
        65536L,
        64,
        BaseTs + 1L
      )
    )
    val dispMain = JournalEnvelopeAdapter.fromLotEvent(
      2L,
      "lot-reg18",
      2L,
      WoId,
      OrigLotId,
      LotEvent.ProcessBatchDispatched(
        pbMain,
        NodeA,
        ExecTok,
        10L,
        1000L,
        isDecisionPoint = false,
        countsTowardConservation = true,
        BaseTs + 2L
      )
    )
    val dispSide = JournalEnvelopeAdapter.fromLotEvent(
      3L,
      "lot-reg18",
      3L,
      WoId,
      OrigLotId,
      LotEvent.ProcessBatchDispatched(
        pbSide,
        NodeA,
        ExecTok,
        10L,
        1000L,
        isDecisionPoint = false,
        countsTowardConservation = false,
        BaseTs + 3L
      )
    )
    val prematureClose = JournalEnvelopeAdapter.fromLotEvent(
      4L,
      "lot-reg18",
      4L,
      WoId,
      OrigLotId,
      LotEvent.FeedbackSettled(
        FeedbackId("fb-reg18-1"),
        Some(pbMain),
        NodeA,
        SettlementClass.Succeeded,
        10L,
        1000L,
        fromManualDisposition = false,
        clearsDecisionTracking = false,
        closesLotTerminal = true,
        BaseTs + 4L,
        isTerminalSettlement = true
      )
    )
    val st3 = Vector(initEnv, dispMain, dispSide).foldLeft(ReadSideProjectionState()) { (acc, env) =>
      ReadSideFold.ingestEnvelope(acc, env) match {
        case ProjectionOutcome.SucceededEmpty(next) => next
        case ProjectionOutcome.Transitioned(_, _, next) => next
        case ProjectionOutcome.Rejected(c) => fail(s"Unexpected reject on setup: $c")
      }
    }
    val st4 = ReadSideFold.ingestEnvelope(st3, prematureClose) match {
      case ProjectionOutcome.SucceededEmpty(next) => next
      case ProjectionOutcome.Transitioned(_, _, next) => next
      case ProjectionOutcome.Rejected(c) => fail(s"Unexpected reject on prematureClose: $c")
    }
    // 1a. Real LotEntity Fork side-branch drain (countsTowardConservation = false) is never tracked in LotState.inFlightBatches,
    //     so primary terminal close while pbSide exists MUST pass I-1 cleanly; an unsettled CONSERVED batch MUST halt I-1!
    assert(st4.lots(OrigLotId).activeProcessBatches.map(_.processBatchId) == Vector(pbSide))
    assert(InvariantValidator.findFirstBreach(st4) == None)

    val pbMain2 = ProcessBatchId("pb-reg18-main-unsettled")
    val dispConservedUnsettled = JournalEnvelopeAdapter.fromLotEvent(
      4L,
      "lot-reg18",
      4L,
      WoId,
      OrigLotId,
      LotEvent.ProcessBatchDispatched(
        pbMain2,
        NodeA,
        ExecTok,
        1L,
        100L,
        isDecisionPoint = false,
        countsTowardConservation = true,
        BaseTs + 4L
      )
    )
    val stConservedBreach = Vector(dispConservedUnsettled, prematureClose.copy(globalSeq = 5L, sequenceNr = 5L))
      .foldLeft(st3) { (acc, env) =>
        ReadSideFold.ingestEnvelope(acc, env) match {
          case ProjectionOutcome.SucceededEmpty(next) => next
          case ProjectionOutcome.Transitioned(_, _, next) => next
          case ProjectionOutcome.Rejected(c) => fail(s"Unexpected reject: $c")
        }
      }
    assert(
      InvariantValidator.findFirstBreach(stConservedBreach).map(_.invariantCode) == Some(ReadSideConstants.InvariantI1)
    )

    // 1b. seedAreaCapacity MUST NOT churn EquipmentAreaView.updatedAtMillis when capacity is unchanged
    val cap = Capacity.create(100L, 16384L, 50L, 4).fold(e => fail(s"$e"), identity)
    val seeded1 = ReadSideFold.seedAreaCapacity(ReadSideProjectionState(), AreaId("area-churn"), cap, BaseTs + 10L)
    val seeded2 = ReadSideFold.seedAreaCapacity(seeded1, AreaId("area-churn"), cap, BaseTs + 9999L)
    assert(seeded2.areas(AreaId("area-churn")).updatedAtMillis == BaseTs + 10L)

    // Defect #5: BreakpointDispatchReleased releasing non-conservation hold h-side MUST NOT accept releasedItems=10
    val hSide = HoldId("h-reg18-side")
    val hMain = HoldId("h-reg18-main")
    val parkedLot = st3
      .lots(OrigLotId)
      .copy(
        inFlightItems = 0L,
        inFlightAmountMinor = 0L,
        pendingBreakpointItems = 10L,
        pendingBreakpointAmountMinor = 1000L,
        activeProcessBatches = Vector.empty,
        pendingBreakpoints = Vector(
          PendingBreakpointRow(
            primaryHoldId = hMain,
            associatedHoldIds = Vector(hMain),
            ruleIds = Vector("bp-rule-1"),
            sourceNode = NodeA,
            targetNode = NodeB,
            itemCount = 10L,
            amountMinor = 1000L,
            countsTowardConservation = true,
            parkedAtMillis = BaseTs + 2L,
            escalationState = ReadSideConstants.EscalationNormal
          ),
          PendingBreakpointRow(
            primaryHoldId = hSide,
            associatedHoldIds = Vector(hSide),
            ruleIds = Vector("bp-rule-2"),
            sourceNode = NodeA,
            targetNode = NodeB,
            itemCount = 10L,
            amountMinor = 1000L,
            countsTowardConservation = false,
            parkedAtMillis = BaseTs + 3L,
            escalationState = ReadSideConstants.EscalationNormal
          )
        )
      )
    val stBp = st3.copy(lots = st3.lots.updated(OrigLotId, parkedLot))
    val badReleaseEnv = JournalEnvelopeAdapter.fromLotEvent(
      4L,
      "lot-reg18",
      4L,
      WoId,
      OrigLotId,
      LotEvent.BreakpointDispatchReleased(
        releasedPrimaryHoldIds = Vector(hSide),
        releasedItems = 10L,
        releasedAmountMinor = 1000L,
        releasedAtMillis = BaseTs + 5L
      )
    )
    assert(
      ReadSideFold.ingestEnvelope(stBp, badReleaseEnv) ==
        ProjectionOutcome.Rejected(CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionStoredFlagConflict))
    )

    // Defect 1 (I-5 baseline authGen = 1L): PrepareRequested with baseline startGen=(1,1,1,1) passes I-5 cleanly,
    // while startGen > 1L on an unrotated scope still trips I-5 fail-closed.
    val areaCap = Capacity.create(100L, 16384L, 50L, 10).fold(e => fail(s"$e"), identity)
    val sHostBase = ReadSideFold.seedAreaCapacity(ReadSideProjectionState(), AreaIdVal, areaCap, BaseTs)
    val prepBaseline = JournalEnvelopeAdapter.fromEquipmentHostEvent(
      1L,
      "host-base-1",
      1L,
      AreaIdVal,
      EqId,
      WoId.value,
      EquipmentHostEvent.PrepareRequested(
        EqId,
        AreaIdVal,
        EabId,
        WoId,
        LotIdVal,
        PbId,
        NodeA,
        1L,
        1L,
        TokenGenerations(1L, 1L, 1L, 1L),
        SamplePayload,
        BaseTs + 1L
      )
    )
    assert(InvariantValidator.findFirstBreach(foldMustSucceed(sHostBase, prepBaseline)) == None)

    val prepUnrotated2 = JournalEnvelopeAdapter.fromEquipmentHostEvent(
      1L,
      "host-base-2",
      1L,
      AreaIdVal,
      EqId,
      WoId.value,
      EquipmentHostEvent.PrepareRequested(
        EqId,
        AreaIdVal,
        EabId,
        WoId,
        LotIdVal,
        PbId,
        NodeA,
        1L,
        1L,
        TokenGenerations(1L, 2L, 1L, 1L),
        SamplePayload,
        BaseTs + 1L
      )
    )
    assert(
      InvariantValidator.findFirstBreach(foldMustSucceed(sHostBase, prepUnrotated2)).map(_.invariantCode) ==
        Some(ReadSideConstants.InvariantI5)
    )
  }

  test(
    "Adversarial Regression 19 (Final Review Defects 1-4): symmetric I-6 breakpoint hold orthogonality, pendingOutboxCount underflow I-8, active-barrier/empty-areas RotationInitiated I-5, and Postgres default dialect"
  ) {
    // 1. Symmetric I-6: LotHoldReleased(isBreakpointRelease = false) against an active breakpoint hold MUST halt I-6
    val hBp = HoldId("hold-bp-sym-1")
    val stLotBp = Vector(
      JournalEnvelopeAdapter.fromLotEvent(
        1L,
        s"lot-${OrigLotId.value}",
        1L,
        WoId,
        OrigLotId,
        LotEvent.LotInitialized(
          OrigLotId,
          LotIdVal,
          WoId,
          10L,
          1000L,
          NodeA,
          ExecTok,
          SampleToken,
          65536L,
          64,
          BaseTs + 1L
        )
      ),
      JournalEnvelopeAdapter.fromLotEvent(
        2L,
        s"lot-${OrigLotId.value}",
        2L,
        WoId,
        OrigLotId,
        LotEvent.LotHeld(
          LotHoldEntry(hBp, ReasonCode.Breakpoint, SampleBpAttribution, BaseTs + 2L),
          marksDecisionTimedOut = false,
          heldAtMillis = BaseTs + 2L
        )
      )
    ).foldLeft(ReadSideProjectionState())(foldMustSucceed(_, _))
    assert(InvariantValidator.findFirstBreach(stLotBp) == None)

    val bizReleaseOnBpHold = JournalEnvelopeAdapter.fromLotEvent(
      3L,
      s"lot-${OrigLotId.value}",
      3L,
      WoId,
      OrigLotId,
      LotEvent.LotHoldReleased(
        holdId = hBp,
        isBreakpointRelease = false,
        armStepToNextOutcome = false,
        closesLotTerminal = false,
        releasedAtMillis = BaseTs + 3L
      )
    )
    assert(
      InvariantValidator.findFirstBreach(foldMustSucceed(stLotBp, bizReleaseOnBpHold)).map(_.invariantCode) ==
        Some(ReadSideConstants.InvariantI6)
    )

    // 2. R-17 / I-8: spurious FeedbackAcked at pendingOutboxCount == 0 MUST decrement to -1 (zero underflow clamp) and halt I-8
    val areaCap = Capacity.create(100L, 16384L, 50L, 10).fold(e => fail(s"$e"), identity)
    val sHostSeeded = ReadSideFold.seedAreaCapacity(ReadSideProjectionState(), AreaIdVal, areaCap, BaseTs)
    val hostPrep = JournalEnvelopeAdapter.fromEquipmentHostEvent(
      1L,
      "host-ack-underflow",
      1L,
      AreaIdVal,
      EqId,
      WoId.value,
      EquipmentHostEvent.PrepareRequested(
        EqId,
        AreaIdVal,
        EabId,
        WoId,
        LotIdVal,
        PbId,
        NodeA,
        1L,
        1L,
        TokenGenerations(1L, 1L, 1L, 1L),
        SamplePayload,
        BaseTs + 1L
      )
    )
    val spuriousAck = JournalEnvelopeAdapter.fromEquipmentHostEvent(
      2L,
      "host-ack-underflow",
      2L,
      AreaIdVal,
      EqId,
      WoId.value,
      EquipmentHostEvent.FeedbackAcked(PbId, FeedbackId("fb-spurious-1"), BaseTs + 2L)
    )
    val sAfterUnderflow = Vector(hostPrep, spuriousAck).foldLeft(sHostSeeded)(foldMustSucceed(_, _))
    assert(sAfterUnderflow.areas(AreaIdVal).units.find(_.equipmentId == EqId).map(_.pendingOutboxCount) == Some(-1))
    assert(
      InvariantValidator.findFirstBreach(sAfterUnderflow).map(_.invariantCode) ==
        Some(ReadSideConstants.InvariantI8)
    )

    // 3a. I-5: RotationInitiated while an active barrier already exists MUST halt I-5 (no silent overwrite)
    val area1 = AreaId("area-r19-1")
    val area2 = AreaId("area-r19-2")
    val sActiveBarrier = Vector(
      JournalEnvelopeAdapter.fromControlPlaneEvent(
        1L,
        "cp-r19-dup",
        1L,
        CpId,
        ControlPlaneEvent.RotationInitiated(
          RotationScope.SystemScope,
          2L,
          Set(area1, area2),
          BaseTs + 60000L,
          "op-1",
          "rot-1",
          BaseTs + 1L
        )
      ),
      JournalEnvelopeAdapter.fromControlPlaneEvent(
        2L,
        "cp-r19-dup",
        2L,
        CpId,
        ControlPlaneEvent.AreaRotationAckRecorded(area1, 2L, BaseTs + 2L)
      )
    ).foldLeft(ReadSideProjectionState())(foldMustSucceed(_, _))
    assert(InvariantValidator.findFirstBreach(sActiveBarrier) == None)

    val overwriteBarrier = JournalEnvelopeAdapter.fromControlPlaneEvent(
      3L,
      "cp-r19-dup",
      3L,
      CpId,
      ControlPlaneEvent.RotationInitiated(
        RotationScope.SystemScope,
        3L,
        Set(area1),
        BaseTs + 90000L,
        "op-1",
        "overwrite-active-barrier",
        BaseTs + 3L
      )
    )
    assert(
      InvariantValidator.findFirstBreach(foldMustSucceed(sActiveBarrier, overwriteBarrier)).map(_.invariantCode) ==
        Some(ReadSideConstants.InvariantI5)
    )

    // 3b. I-5: RotationInitiated with empty expectedAreas MUST halt I-5
    val emptyAreasInit = JournalEnvelopeAdapter.fromControlPlaneEvent(
      1L,
      "cp-r19-empty",
      1L,
      CpId,
      ControlPlaneEvent.RotationInitiated(
        RotationScope.SystemScope,
        2L,
        Set.empty,
        BaseTs + 60000L,
        "op-1",
        "empty-areas",
        BaseTs + 1L
      )
    )
    assert(
      InvariantValidator
        .findFirstBreach(foldMustSucceed(ReadSideProjectionState(), emptyAreasInit))
        .map(_.invariantCode) ==
        Some(ReadSideConstants.InvariantI5)
    )

    // 4. R-23: ReadSideProjectionSettings.create defaults to production PostgreSQL dialect
    val defaultSettings = ReadSideProjectionSettings.create(30, 100, 5000, 50).fold(e => fail(s"$e"), identity)
    assert(defaultSettings.jdbcDialect == JdbcSqlDialect.Postgres)
  }

  test(
    "Adversarial Regression 20 (Defect 3 & 4): uneven partial settlement across split branches folds cleanly into LotJoined (I-10); out-of-enum RotationSuperseded & ExcludedAreaRejoined halt I-5"
  ) {
    // --- Defect 3: LotSplit([br-a, br-b]) -> partial cross-branch FeedbackSettled(7, 700) -> LotJoined (total 10 & live 3) ---
    val lotId = LotId("lot-d3")
    val origId = OriginalLotId("orig-lot-d3")
    val brA = BranchId("br-d3-a")
    val brB = BranchId("br-d3-b")
    val brJoined = BranchId("br-d3-joined")
    val pb1 = ProcessBatchId("pb-d3-1")
    val lotInit = JournalEnvelopeAdapter.fromLotEvent(
      1L,
      "lot-d3",
      1L,
      WoId,
      origId,
      LotEvent.LotInitialized(origId, lotId, WoId, 10L, 1000L, NodeA, ExecTok, SampleToken, 65536L, 64, BaseTs + 1L)
    )
    val lotSplit = JournalEnvelopeAdapter.fromLotEvent(
      2L,
      "lot-d3",
      2L,
      WoId,
      origId,
      LotEvent.LotSplit(
        BranchId("br-main-d3"),
        Vector(brA, brB),
        ForkId("fk-d3"),
        10L,
        1000L,
        countsTowardConservation = true,
        1L,
        BaseTs + 2L
      )
    )
    val pbDispatch = JournalEnvelopeAdapter.fromLotEvent(
      3L,
      "lot-d3",
      3L,
      WoId,
      origId,
      LotEvent.ProcessBatchDispatched(
        pb1,
        NodeA,
        ExecTok,
        7L,
        700L,
        isDecisionPoint = false,
        countsTowardConservation = true,
        BaseTs + 3L
      )
    )
    val pbSettle = JournalEnvelopeAdapter.fromLotEvent(
      4L,
      "lot-d3",
      4L,
      WoId,
      origId,
      LotEvent.FeedbackSettled(
        FeedbackId("fb-d3-1"),
        Some(pb1),
        NodeA,
        SettlementClass.Succeeded,
        7L,
        700L,
        fromManualDisposition = false,
        clearsDecisionTracking = false,
        closesLotTerminal = false,
        BaseTs + 4L,
        isTerminalSettlement = true
      )
    )
    val joinWait = JournalEnvelopeAdapter.fromLotEvent(
      5L,
      "lot-d3",
      5L,
      WoId,
      origId,
      LotEvent.LotJoinWaitRecorded(ForkId("fk-d3"), Vector(brA, brB), BaseTs + 5L)
    )
    val afterPartialSettle =
      Vector(lotInit, lotSplit, pbDispatch, pbSettle, joinWait).foldLeft(ReadSideProjectionState())(
        foldMustSucceed(_, _)
      )
    assert(InvariantValidator.findFirstBreach(afterPartialSettle).isEmpty)
    assert(afterPartialSettle.branches.values.count(b => b.originalLotId == origId && b.isTerminalStatus) == 2)

    // 3a. LotJoined passing total conserved items (10, 1000) -> synthetic br-b-term-* pruned & folded cleanly, I-10 PASS!
    val joinTotal = JournalEnvelopeAdapter.fromLotEvent(
      6L,
      "lot-d3",
      6L,
      WoId,
      origId,
      LotEvent.LotJoined(Vector(brA, brB), brJoined, 10L, 1000L, closesLotTerminal = false, BaseTs + 6L)
    )
    val joinedTotalState = foldMustSucceed(afterPartialSettle, joinTotal)
    assert(InvariantValidator.findFirstBreach(joinedTotalState).isEmpty)
    val totalBranches = joinedTotalState.branches.values.filter(_.originalLotId == origId).toVector
    assert(totalBranches.size == 2)
    assert(totalBranches.filter(_.isLiveStatus).map(_.itemCount).sum == 3L)
    assert(totalBranches.filter(_.isTerminalStatus).map(_.itemCount).sum == 7L)
    assert(totalBranches.map(_.itemCount).sum == 10L)

    // 3b. LotJoined passing remaining live items (3, 300) -> terminal 7 preserved alongside live 3, I-10 PASS!
    val joinLiveOnly = JournalEnvelopeAdapter.fromLotEvent(
      6L,
      "lot-d3",
      6L,
      WoId,
      origId,
      LotEvent.LotJoined(Vector(brA, brB), brJoined, 3L, 300L, closesLotTerminal = false, BaseTs + 6L)
    )
    val joinedLiveState = foldMustSucceed(afterPartialSettle, joinLiveOnly)
    assert(InvariantValidator.findFirstBreach(joinedLiveState).isEmpty)
    val liveBranches = joinedLiveState.branches.values.filter(_.originalLotId == origId).toVector
    assert(liveBranches.size == 2)
    assert(liveBranches.filter(_.isLiveStatus).map(_.itemCount).sum == 3L)
    assert(liveBranches.filter(_.isTerminalStatus).map(_.itemCount).sum == 7L)
    assert(liveBranches.map(_.itemCount).sum == 10L)

    // 3c. Negative: corrupt conservedItems = 9 MUST STILL trip I-10!
    val joinCorrupt = JournalEnvelopeAdapter.fromLotEvent(
      6L,
      "lot-d3",
      6L,
      WoId,
      origId,
      LotEvent.LotJoined(Vector(brA, brB), brJoined, 9L, 900L, closesLotTerminal = false, BaseTs + 6L)
    )
    assert(
      InvariantValidator.findFirstBreach(foldMustSucceed(afterPartialSettle, joinCorrupt)).map(_.invariantCode) ==
        Some(ReadSideConstants.InvariantI10)
    )

    // --- Defect 4: RotationSuperseded & ExcludedAreaRejoined out-of-enum guards (I-5) ---
    val area1 = AreaId("area-d4-1")
    val area2 = AreaId("area-d4-2")
    val fence = BarrierFenceConfirmation.OldTokensExpired("d4-ttl")

    // 4a. RotationSuperseded with NO active barrier -> I-5
    val supNoBarrier = JournalEnvelopeAdapter.fromControlPlaneEvent(
      1L,
      "cp-d4-nobarrier",
      1L,
      CpId,
      ControlPlaneEvent.RotationSuperseded(
        RotationScope.SystemScope,
        2L,
        RotationScope.WorkOrderScope(WoId),
        3L,
        Set(area1),
        "op-1",
        "no-active-barrier",
        BaseTs + 1L
      )
    )
    assert(
      InvariantValidator
        .findFirstBreach(foldMustSucceed(ReadSideProjectionState(), supNoBarrier))
        .map(_.invariantCode) ==
        Some(ReadSideConstants.InvariantI5)
    )

    val initActive = JournalEnvelopeAdapter.fromControlPlaneEvent(
      1L,
      "cp-d4-active",
      1L,
      CpId,
      ControlPlaneEvent.RotationInitiated(
        RotationScope.SystemScope,
        2L,
        Set(area1),
        BaseTs + 60000L,
        "op-1",
        "open-barrier",
        BaseTs + 1L
      )
    )
    val sWithBarrier = foldMustSucceed(ReadSideProjectionState(), initActive)
    assert(InvariantValidator.findFirstBreach(sWithBarrier).isEmpty)

    // 4b. RotationSuperseded with wrong previousScope -> I-5
    val supWrongScope = JournalEnvelopeAdapter.fromControlPlaneEvent(
      2L,
      "cp-d4-active",
      2L,
      CpId,
      ControlPlaneEvent.RotationSuperseded(
        RotationScope.AreaScope(area1),
        2L,
        RotationScope.WorkOrderScope(WoId),
        3L,
        Set(area1),
        "op-1",
        "wrong-prev-scope",
        BaseTs + 2L
      )
    )
    assert(
      InvariantValidator.findFirstBreach(foldMustSucceed(sWithBarrier, supWrongScope)).map(_.invariantCode) ==
        Some(ReadSideConstants.InvariantI5)
    )

    // 4c. RotationSuperseded with wrong previousTargetGeneration -> I-5
    val supWrongGen = JournalEnvelopeAdapter.fromControlPlaneEvent(
      2L,
      "cp-d4-active",
      2L,
      CpId,
      ControlPlaneEvent.RotationSuperseded(
        RotationScope.SystemScope,
        99L,
        RotationScope.WorkOrderScope(WoId),
        3L,
        Set(area1),
        "op-1",
        "wrong-prev-gen",
        BaseTs + 2L
      )
    )
    assert(
      InvariantValidator.findFirstBreach(foldMustSucceed(sWithBarrier, supWrongGen)).map(_.invariantCode) ==
        Some(ReadSideConstants.InvariantI5)
    )

    // 4d. RotationSuperseded with empty expectedAreas -> I-5
    val supEmptyAreas = JournalEnvelopeAdapter.fromControlPlaneEvent(
      2L,
      "cp-d4-active",
      2L,
      CpId,
      ControlPlaneEvent.RotationSuperseded(
        RotationScope.SystemScope,
        2L,
        RotationScope.WorkOrderScope(WoId),
        3L,
        Set.empty,
        "op-1",
        "empty-areas",
        BaseTs + 2L
      )
    )
    assert(
      InvariantValidator.findFirstBreach(foldMustSucceed(sWithBarrier, supEmptyAreas)).map(_.invariantCode) ==
        Some(ReadSideConstants.InvariantI5)
    )

    // 4e. ExcludedAreaRejoined for non-excluded area -> I-5
    val rejoinNotExcluded = JournalEnvelopeAdapter.fromControlPlaneEvent(
      1L,
      "cp-d4-rejoin-bad",
      1L,
      CpId,
      ControlPlaneEvent.ExcludedAreaRejoined(area2, syncedSystemGen = 2L, syncedAreaGen = 2L, BaseTs + 1L)
    )
    assert(
      InvariantValidator
        .findFirstBreach(foldMustSucceed(ReadSideProjectionState(), rejoinNotExcluded))
        .map(_.invariantCode) ==
        Some(ReadSideConstants.InvariantI5)
    )

    // 4f. ExcludedAreaRejoined while an active barrier exists -> I-5
    val unlockExclude = JournalEnvelopeAdapter.fromControlPlaneEvent(
      2L,
      "cp-d4-active",
      2L,
      CpId,
      ControlPlaneEvent.RotationBarrierUnlockedManually(
        RotationScope.SystemScope,
        2L,
        Set(area1),
        fence,
        "op-1",
        "exclude-area1",
        BaseTs + 2L
      )
    )
    val openSecondBarrier = JournalEnvelopeAdapter.fromControlPlaneEvent(
      3L,
      "cp-d4-active",
      3L,
      CpId,
      ControlPlaneEvent.RotationInitiated(
        RotationScope.SystemScope,
        3L,
        Set(area2),
        BaseTs + 90000L,
        "op-1",
        "second-barrier",
        BaseTs + 3L
      )
    )
    val rejoinDuringBarrier = JournalEnvelopeAdapter.fromControlPlaneEvent(
      4L,
      "cp-d4-active",
      4L,
      CpId,
      ControlPlaneEvent.ExcludedAreaRejoined(area1, syncedSystemGen = 2L, syncedAreaGen = 2L, BaseTs + 4L)
    )
    val sRejoinDuringBarrier =
      Vector(unlockExclude, openSecondBarrier, rejoinDuringBarrier).foldLeft(sWithBarrier)(foldMustSucceed(_, _))
    assert(
      InvariantValidator.findFirstBreach(sRejoinDuringBarrier).map(_.invariantCode) ==
        Some(ReadSideConstants.InvariantI5)
    )
  }

  test(
    "Adversarial Regression 21 (Defects 1 & 3): EquipmentHost cross-entity identity drift rejected fail-closed; rebindSyntheticRootIfNeeded reparents synthetic terminal branches for I-10 LotJoined"
  ) {
    // --- Defect 1: Cross-entity identity drift on EquipmentHostEvent via MonarchJdbcProjection.adaptEventEnvelope -> ReadSideFold.ingestEnvelope ---
    val area1 = AreaId("area-id-1")
    val area2 = AreaId("area-id-2")
    val eq1 = EquipmentId("eq-id-1")
    val eq2 = EquipmentId("eq-id-2")
    val authPid = s"${MonarchProjectionTags.EquipmentHostPrefix}${area1.value}|${eq1.value}"
    val areaCap = Capacity.create(100L, 16384L, 50L, 10).fold(e => fail(s"$e"), identity)
    val seededHostState = ReadSideFold.seedAreaCapacity(ReadSideProjectionState(), area1, areaCap, BaseTs)

    val spoofedCases: Vector[(String, EquipmentHostEvent)] = Vector(
      (
        "PrepareRequested areaId mismatch",
        EquipmentHostEvent.PrepareRequested(
          eq1,
          area2,
          EabId,
          WoId,
          LotIdVal,
          PbId,
          NodeA,
          1L,
          1L,
          TokenGenerations(1L, 1L, 1L, 1L),
          SamplePayload,
          BaseTs + 1L
        )
      ),
      (
        "PrepareRequested equipmentId mismatch",
        EquipmentHostEvent.PrepareRequested(
          eq2,
          area1,
          EabId,
          WoId,
          LotIdVal,
          PbId,
          NodeA,
          1L,
          1L,
          TokenGenerations(1L, 1L, 1L, 1L),
          SamplePayload,
          BaseTs + 1L
        )
      ),
      (
        "VerificationResolved cross-entity mismatch",
        EquipmentHostEvent.VerificationResolved(
          eq2,
          area2,
          EabId,
          1L,
          2L,
          VerificationResolution.ConfirmedNotStarted,
          "op-1",
          "spoof",
          BaseTs + 2L,
          None
        )
      ),
      (
        "MaterialDepartedRecorded cross-entity mismatch",
        EquipmentHostEvent.MaterialDepartedRecorded(eq2, area2, EabId, 1L, needsPostConditioning = false, BaseTs + 3L)
      ),
      (
        "PassivationRecorded cross-entity mismatch",
        EquipmentHostEvent.PassivationRecorded(
          eq2,
          area2,
          RejectDisposition.Harmless,
          "PASSIVATE_OK",
          keptAlive = false,
          BaseTs + 4L
        )
      )
    )

    spoofedCases.foreach { case (label, spoofedEv) =>
      val adapted = MonarchJdbcProjection
        .adaptEventEnvelope(
          seededHostState,
          akka.projection.eventsourced.EventEnvelope(
            offset = akka.persistence.query.Sequence(1L),
            persistenceId = authPid,
            sequenceNr = 1L,
            event = spoofedEv,
            timestamp = BaseTs + 1L
          )
        )
        .fold(e => fail(s"Expected adaptEventEnvelope to succeed for $label, got $e"), identity)
      assert(adapted.aggregateId == eq1.value, s"aggregateId must stay persistenceId-derived for $label")
      assert(
        ReadSideFold.ingestEnvelope(seededHostState, adapted) ==
          ProjectionOutcome.Rejected(CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionInvalidEnvelopeIdentity)),
        s"Expected PROJECTION_INVALID_ENVELOPE_IDENTITY for $label"
      )
    }

    // --- Defect 3: LotInitialized -> partial terminal FeedbackSettled -> side-branch LotSplit rebinding synthetic root -> LotJoined ---
    val origD3 = OriginalLotId("orig-lot-rebind-1")
    val lotD3 = LotId("lot-rebind-1")
    val pbD3 = ProcessBatchId("pb-rebind-1")
    val bMain = BranchId("b-main-rebind")
    val bSide = BranchId("b-side-rebind")
    val bJoined = BranchId("b-joined-rebind")
    val syntheticRootId = LotBranchReadSideHelper.syntheticRootBranchId(origD3)

    val initEv = JournalEnvelopeAdapter.fromLotEvent(
      1L,
      s"lot-${origD3.value}",
      1L,
      WoId,
      origD3,
      LotEvent.LotInitialized(
        origD3,
        lotD3,
        WoId,
        100L,
        10000L,
        NodeA,
        ExecTok,
        SampleToken,
        65536L,
        64,
        BaseTs + 1L
      )
    )
    val dispatchEv = JournalEnvelopeAdapter.fromLotEvent(
      2L,
      s"lot-${origD3.value}",
      2L,
      WoId,
      origD3,
      LotEvent.ProcessBatchDispatched(
        pbD3,
        NodeA,
        ExecTok,
        20L,
        2000L,
        isDecisionPoint = false,
        countsTowardConservation = true,
        BaseTs + 2L
      )
    )
    val settlePartialEv = JournalEnvelopeAdapter.fromLotEvent(
      3L,
      s"lot-${origD3.value}",
      3L,
      WoId,
      origD3,
      LotEvent.FeedbackSettled(
        FeedbackId("fb-rebind-1"),
        Some(pbD3),
        NodeA,
        SettlementClass.Succeeded,
        20L,
        2000L,
        fromManualDisposition = false,
        clearsDecisionTracking = false,
        closesLotTerminal = false,
        BaseTs + 3L,
        isTerminalSettlement = true
      )
    )
    val sideSplitEv = JournalEnvelopeAdapter.fromLotEvent(
      4L,
      s"lot-${origD3.value}",
      4L,
      WoId,
      origD3,
      LotEvent.LotSplit(
        parentBranchId = bMain,
        childBranchIds = Vector(bSide),
        forkId = ForkId("fk-rebind-1"),
        itemCount = 10L,
        amountMinor = 1000L,
        countsTowardConservation = false,
        addedBranches = 1L,
        occurredAtMillis = BaseTs + 4L
      )
    )

    val afterRebind =
      Vector(initEv, dispatchEv, settlePartialEv, sideSplitEv).foldLeft(ReadSideProjectionState())(
        foldMustSucceed(_, _)
      )
    assert(InvariantValidator.findFirstBreach(afterRebind) == None)
    assert(!afterRebind.branches.contains(syntheticRootId))
    assert(afterRebind.branches.contains(bMain))
    val rebindBranches = afterRebind.branches.values.filter(_.originalLotId == origD3).toVector
    assert(!rebindBranches.exists(_.parentBranchId == Some(syntheticRootId)))
    val synthTermAfterRebind = rebindBranches.filter(b => b.countsTowardConservation && b.isTerminalStatus)
    assert(synthTermAfterRebind.size == 1)
    assert(synthTermAfterRebind.head.parentBranchId == Some(bMain))
    assert(synthTermAfterRebind.head.itemCount == 20L && synthTermAfterRebind.head.amountMinor == 2000L)

    // LotJoined carrying conserved total (100, 10000): synthetic terminal branch MUST be pruned and reattached cleanly (I-10 PASS)
    val joinTotalEv = JournalEnvelopeAdapter.fromLotEvent(
      5L,
      s"lot-${origD3.value}",
      5L,
      WoId,
      origD3,
      LotEvent.LotJoined(
        sourceBranchIds = Vector(bMain),
        targetBranchId = bJoined,
        conservedItems = 100L,
        conservedAmountMinor = 10000L,
        closesLotTerminal = false,
        joinedAtMillis = BaseTs + 5L
      )
    )
    val joinedTotal = foldMustSucceed(afterRebind, joinTotalEv)
    assert(InvariantValidator.findFirstBreach(joinedTotal) == None)
    val joinedTotalBranches = joinedTotal.branches.values.filter(_.originalLotId == origD3).toVector
    assert(!joinedTotalBranches.exists(_.parentBranchId == Some(syntheticRootId)))
    assert(joinedTotalBranches.filter(b => b.countsTowardConservation && b.isLiveStatus).map(_.itemCount).sum == 80L)
    assert(
      joinedTotalBranches.filter(b => b.countsTowardConservation && b.isLiveStatus).map(_.amountMinor).sum == 8000L
    )
    assert(
      joinedTotalBranches.filter(b => b.countsTowardConservation && b.isTerminalStatus).map(_.itemCount).sum == 20L
    )
    assert(
      joinedTotalBranches.filter(b => b.countsTowardConservation && b.isTerminalStatus).map(_.amountMinor).sum == 2000L
    )

    // LotJoined carrying remaining live items (80, 8000): terminal 20 preserved alongside live 80 (I-10 PASS)
    val joinLiveEv = JournalEnvelopeAdapter.fromLotEvent(
      5L,
      s"lot-${origD3.value}",
      5L,
      WoId,
      origD3,
      LotEvent.LotJoined(
        sourceBranchIds = Vector(bMain),
        targetBranchId = bJoined,
        conservedItems = 80L,
        conservedAmountMinor = 8000L,
        closesLotTerminal = false,
        joinedAtMillis = BaseTs + 5L
      )
    )
    val joinedLive = foldMustSucceed(afterRebind, joinLiveEv)
    assert(InvariantValidator.findFirstBreach(joinedLive) == None)
    val joinedLiveBranches = joinedLive.branches.values.filter(_.originalLotId == origD3).toVector
    assert(!joinedLiveBranches.exists(_.parentBranchId == Some(syntheticRootId)))
    assert(joinedLiveBranches.filter(b => b.countsTowardConservation && b.isLiveStatus).map(_.itemCount).sum == 80L)
    assert(
      joinedLiveBranches.filter(b => b.countsTowardConservation && b.isTerminalStatus).map(_.itemCount).sum == 20L
    )
  }
}

package net.imadz.monarch.persistence.readside

import akka.persistence.query.{NoOffset, Sequence}
import akka.projection.eventsourced.EventEnvelope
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
import scala.util.Using

/** Targeted Tier-2 hardening tests: exact-value coverage for all readside paths, CRAP/branch closure, Single-Field
  * Perturbation Tables (`R-14`), and fail-closed `MonarchJdbcProjection` / `JdbcReadSideStore` probes.
  */
final class ReadSideProjectionHardeningSpec extends AnyFunSuite {

  private val BaseTs: Long = 1700000100000L
  private val WoId: WorkOrderId = WorkOrderId("wo-harden-1")
  private val OrigLotId: OriginalLotId = OriginalLotId("lot-orig-harden-1")
  private val LotIdVal: LotId = LotId("lot-harden-1")
  private val AreaIdVal: AreaId = AreaId("area-harden-1")
  private val EqId: EquipmentId = EquipmentId("eq-harden-1")
  private val EabId: EquipmentAreaBatchId = EquipmentAreaBatchId("eab-harden-1")
  private val PbId1: ProcessBatchId = ProcessBatchId("pb-harden-1")
  private val PbId2: ProcessBatchId = ProcessBatchId("pb-harden-2")
  private val NodeA: NodeId = NodeId("node-a")
  private val NodeB: NodeId = NodeId("node-b")
  private val ExecTok: ExecutionTokenId = ExecutionTokenId("et-harden-1")
  private val CpId: String = ReadSideConstants.ControlPlaneSingletonId

  private val SampleProof: IssuerProof =
    IssuerProof("issuer-cp", "kid-v1", "Ed25519", "c2lnbmF0dXJlLXRlc3Q=")

  private val SampleToken: FencingToken = FencingToken(
    scope = LotTokenScope(WoId, LotIdVal, Some(AreaIdVal)),
    generations = TokenGenerations(1L, 1L, 1L, 1L),
    expiresAt = Instant.ofEpochMilli(BaseTs + 60000L),
    proof = SampleProof
  )

  private val SamplePayload: EncodedPayload =
    EncodedPayload.fromBytes("test.codec", 1, Array[Byte](1, 2, 3))

  private val SampleBpAttribution: JudgeAttribution =
    JudgeAttribution(JudgeId("judge-bp"), RuleVersion("rv-1"), ReasonCode.Breakpoint)

  private val SampleRiskAttribution: JudgeAttribution =
    JudgeAttribution(JudgeId("judge-risk"), RuleVersion("rv-1"), ReasonCode("RISK_HOLD"))

  private val DefaultConwip: WorkOrderConwipLimit =
    WorkOrderConwipLimit.create(100L, Some(10000L)).fold(e => fail(s"$e"), v => v)

  private val DefaultCap: Capacity =
    Capacity.create(100L, 10000L, 100L, 10).fold(e => fail(s"$e"), v => v)

  private def defaultH2Settings: ReadSideProjectionSettings =
    ReadSideProjectionSettings
      .create(30, 50, 5000, 50, jdbcPoolMaxSize = 4, jdbcDialect = JdbcSqlDialect.H2)
      .fold(e => fail(s"$e"), v => v)

  private def openH2Store(dir: Path): JdbcReadSideStore = {
    val url =
      s"jdbc:h2:file:${dir.resolve("monarch_harden").toAbsolutePath.toString};MODE=PostgreSQL;DATABASE_TO_LOWER=TRUE;DEFAULT_NULL_ORDERING=HIGH;DB_CLOSE_DELAY=-1"
    JdbcReadSideStore.openJdbc(url, "sa", "", defaultH2Settings, autoCreateTables = true).fold(e => fail(s"$e"), v => v)
  }

  private def foldOk(state: ReadSideProjectionState, env: ProjectionEnvelope): ReadSideProjectionState =
    ReadSideFold.ingestEnvelope(state, env) match {
      case ProjectionOutcome.SucceededEmpty(next) => next
      case ProjectionOutcome.Transitioned(_, _, next) => next
      case ProjectionOutcome.Rejected(code) => fail(s"Expected fold success for ${env.eventType}, got $code")
    }

  private def foldExpectReject(
      state: ReadSideProjectionState,
      env: ProjectionEnvelope,
      expectedBusinessCode: String
  ): Unit =
    ReadSideFold.ingestEnvelope(state, env) match {
      case ProjectionOutcome.Rejected(code) =>
        assert(code == CoreRejectCodes.harmless(expectedBusinessCode))
      case other =>
        fail(s"Expected reject $expectedBusinessCode for ${env.eventType}, got $other")
    }

  import ReadSideJsonCodecs._

  private def baseWoActivated(seq: Long): ProjectionEnvelope =
    JournalEnvelopeAdapter.fromWorkOrderEvent(
      seq,
      s"wo-${WoId.value}",
      seq,
      WoId,
      WorkOrderEvent.WorkOrderActivated(
        ActivationKey("ak-harden-1"),
        WoId,
        "fp-harden-1",
        None,
        DefaultConwip,
        Some(100L),
        Some(10000L),
        BaseTs + seq
      )
    )

  private def baseLotInitialized(seq: Long): ProjectionEnvelope =
    JournalEnvelopeAdapter.fromLotEvent(
      seq,
      s"lot-${OrigLotId.value}",
      1L,
      WoId,
      OrigLotId,
      LotEvent.LotInitialized(
        OrigLotId,
        LotIdVal,
        WoId,
        100L,
        10000L,
        NodeA,
        ExecTok,
        SampleToken,
        65536L,
        128,
        BaseTs + seq
      )
    )

  private def baseQueuedEntry(
      pbId: ProcessBatchId,
      lotId: LotId = LotIdVal,
      woId: WorkOrderId = WoId,
      items: Long = 30L,
      bytes: Long = 300L,
      amount: Long = 3000L
  ): ManagerQueuedEntry =
    ManagerQueuedEntry(
      pbId,
      woId,
      lotId,
      OrigLotId,
      items,
      amount,
      bytes,
      GroupKey("gk-harden"),
      BaseTs + 10L
    )

  test(
    "AggregateKind.parse, P0EventRegistry.lookup, JournalEventPayload.Unknown and ReadSideJsonCodecs exact branches"
  ) {
    assert(AggregateKind.parse("WorkOrder") == Some(AggregateKind.WorkOrder))
    assert(AggregateKind.parse("Lot") == Some(AggregateKind.Lot))
    assert(AggregateKind.parse("EquipmentManager") == Some(AggregateKind.EquipmentManager))
    assert(AggregateKind.parse("EquipmentHost") == Some(AggregateKind.EquipmentHost))
    assert(AggregateKind.parse("ControlPlane") == Some(AggregateKind.ControlPlane))
    assert(AggregateKind.parse("UnknownKind") == None)
    assert(AggregateKind.parse("") == None)

    assert(P0EventRegistry.lookup("nonexistent.Event.v99") == None)
    assert(
      P0EventRegistry.lookup(P0EventRegistry.WoWorkOrderActivated) ==
        Some(P0EventSpec(P0EventRegistry.WoWorkOrderActivated, AggregateKind.WorkOrder, 1, TimelineLane.Judgment))
    )

    val unknownPayload = JournalEventPayload.Unknown("com.example.BogusEvent", 1)
    assert(unknownPayload.aggregateKind == AggregateKind.ControlPlane)
    assert(unknownPayload.eventType == "com.example.BogusEvent")
    assert(unknownPayload.defaultLane == TimelineLane.Control)

    val unknownEnv = ProjectionEnvelope(
      globalSeq = 1L,
      persistenceId = "unknown-1",
      sequenceNr = 1L,
      correlationId = "corr-1",
      aggregateKind = AggregateKind.ControlPlane,
      aggregateId = "unknown-1",
      schemaVersion = 1,
      occurredAtMillis = BaseTs,
      operatorId = None,
      reason = None,
      payload = unknownPayload
    )
    ReadSideFold.ingestJournalOffsetEnvelope(ReadSideProjectionState(), unknownEnv) match {
      case ProjectionOutcome.Transitioned(
            "projectionPhase",
            ProjectionLifecycle.HaltedPhaseName,
            haltedState
          ) =>
        assert(haltedState.lifecycle == ProjectionLifecycle.Halted(HaltCause.UnknownEventType))
        assert(haltedState.violations.size == 1)
      case other =>
        fail(s"Expected Transitioned to Halted(UnknownEventType), got $other")
    }

    // ReadSideJsonCodecs invalid & valid enum decode branches
    assert(
      ReadSideJsonCodecs.decode[TimelineLane]("\"INVALID_LANE\"") ==
        Left(CoreRejectCodes.harmless(ReadSideRejectCodes.StoreFailure))
    )
    assert(
      ReadSideJsonCodecs.decode[SplitMergeEdgeKind]("\"INVALID_EDGE\"") ==
        Left(CoreRejectCodes.harmless(ReadSideRejectCodes.StoreFailure))
    )
    assert(ReadSideJsonCodecs.decode[TimelineLane]("\"CONTROL\"") == Right(TimelineLane.Control))
    assert(ReadSideJsonCodecs.decode[SplitMergeEdgeKind]("\"GroupingLoad\"") == Right(SplitMergeEdgeKind.GroupingLoad))
  }

  test(
    "WorkOrderReadSideFolder: all 4 FeederBlockedBy values, phase regressions, tombstone mutations & R-14 perturbation"
  ) {
    val s0 = foldOk(ReadSideProjectionState(), baseWoActivated(1L))
    val blockedCases: Vector[(FeederBlockedBy, String)] = Vector(
      (FeederBlockedBy.None, ReadSideConstants.FeederBlockedNone),
      (FeederBlockedBy.Conwip, ReadSideConstants.FeederBlockedConwip),
      (FeederBlockedBy.FirstAreaFull, ReadSideConstants.FeederBlockedFirstAreaFull),
      (FeederBlockedBy.Starved, ReadSideConstants.FeederBlockedStarved)
    )
    val afterAllBlocked = blockedCases.zipWithIndex.foldLeft(s0) { case (acc, ((blocked, expected), idx)) =>
      val seq = 2L + idx.toLong
      val ev = JournalEnvelopeAdapter.fromWorkOrderEvent(
        seq,
        s"wo-${WoId.value}",
        seq,
        WoId,
        WorkOrderEvent.FeederCursorAdvanced(
          ReadSideConstants.OutcomeDispatched,
          blocked,
          FeederCursor(s"k-$idx", idx.toLong + 1L),
          Some(PbId1),
          Some(s"item-$idx"),
          5L,
          500L,
          100L,
          None,
          BaseTs + seq
        )
      )
      val next = foldOk(acc, ev)
      assert(next.workOrders(WoId).feederBlockedBy == expected)
      next
    }
    assert(afterAllBlocked.workOrders(WoId).scannedItems == 20L)

    // R-14 Single-Field Perturbation Table on WorkOrderActivated & FeederCursorAdvanced quantities
    val badWoActivated: Vector[(WorkOrderEvent.WorkOrderActivated, String)] = Vector(
      (
        WorkOrderEvent.WorkOrderActivated(
          ActivationKey("ak-neg-1"),
          WoId,
          "fp-1",
          None,
          DefaultConwip,
          Some(-1L),
          Some(100L),
          BaseTs
        ),
        ReadSideRejectCodes.ProjectionNegativeItems
      ),
      (
        WorkOrderEvent.WorkOrderActivated(
          ActivationKey("ak-neg-2"),
          WoId,
          "fp-1",
          None,
          DefaultConwip,
          Some(10L),
          Some(-1L),
          BaseTs
        ),
        ReadSideRejectCodes.ProjectionNegativeAmount
      )
    )
    badWoActivated.foreach { case (ev, expectedCode) =>
      val env = JournalEnvelopeAdapter.fromWorkOrderEvent(1L, s"wo-${WoId.value}", 1L, WoId, ev)
      foldExpectReject(ReadSideProjectionState(), env, expectedCode)
    }

    val badFeederCases: Vector[(WorkOrderEvent.FeederCursorAdvanced, String)] = Vector(
      (
        WorkOrderEvent.FeederCursorAdvanced(
          ReadSideConstants.OutcomeDispatched,
          FeederBlockedBy.None,
          FeederCursor("k", 1L),
          None,
          None,
          -1L,
          0L,
          0L,
          None,
          BaseTs
        ),
        ReadSideRejectCodes.ProjectionNegativeItems
      ),
      (
        WorkOrderEvent.FeederCursorAdvanced(
          ReadSideConstants.OutcomeDispatched,
          FeederBlockedBy.None,
          FeederCursor("k", 1L),
          None,
          None,
          0L,
          -1L,
          0L,
          None,
          BaseTs
        ),
        ReadSideRejectCodes.ProjectionNegativeAmount
      ),
      (
        WorkOrderEvent.FeederCursorAdvanced(
          ReadSideConstants.OutcomeDispatched,
          FeederBlockedBy.None,
          FeederCursor("k", 1L),
          None,
          None,
          0L,
          0L,
          -1L,
          None,
          BaseTs
        ),
        ReadSideRejectCodes.ProjectionNegativeBytes
      ),
      (
        WorkOrderEvent.FeederCursorAdvanced(
          "INVALID_OUTCOME",
          FeederBlockedBy.None,
          FeederCursor("k", 1L),
          None,
          None,
          0L,
          0L,
          0L,
          None,
          BaseTs
        ),
        ReadSideRejectCodes.InvalidPayloadJson
      )
    )
    badFeederCases.foreach { case (ev, expectedCode) =>
      val env = JournalEnvelopeAdapter.fromWorkOrderEvent(2L, s"wo-${WoId.value}", 2L, WoId, ev)
      foldExpectReject(s0, env, expectedCode)
    }

    // Phase regression Terminal -> Active and Tombstoned -> Terminal -> I-9 breach
    val sTerm = foldOk(
      s0,
      JournalEnvelopeAdapter.fromWorkOrderEvent(
        2L,
        s"wo-${WoId.value}",
        2L,
        WoId,
        WorkOrderEvent.WorkOrderPhaseChanged(WorkOrderPhase.Terminal("rcpt-1", BaseTs + 2L), BaseTs + 2L)
      )
    )
    val sRegressed = foldOk(
      sTerm,
      JournalEnvelopeAdapter.fromWorkOrderEvent(
        3L,
        s"wo-${WoId.value}",
        3L,
        WoId,
        WorkOrderEvent.WorkOrderPhaseChanged(WorkOrderPhase.Active("running"), BaseTs + 3L)
      )
    )
    assert(sRegressed.invariantWitness.activationOrTombstoneBroken)
    assert(InvariantValidator.findFirstBreach(sRegressed).map(_.invariantCode) == Some(ReadSideConstants.InvariantI9))

    val sTomb = foldOk(
      sTerm,
      JournalEnvelopeAdapter.fromWorkOrderEvent(
        3L,
        s"wo-${WoId.value}",
        3L,
        WoId,
        WorkOrderEvent.WorkOrderTombstoned(
          ActivationTombstone(ActivationKey("ak-harden-1"), WoId, "fp-harden-1", "rcpt-1", BaseTs + 3L),
          BaseTs + 3L
        )
      )
    )
    val sTombRegress = foldOk(
      sTomb,
      JournalEnvelopeAdapter.fromWorkOrderEvent(
        4L,
        s"wo-${WoId.value}",
        4L,
        WoId,
        WorkOrderEvent.WorkOrderPhaseChanged(WorkOrderPhase.Terminal("rcpt-2", BaseTs + 4L), BaseTs + 4L)
      )
    )
    assert(sTombRegress.invariantWitness.activationOrTombstoneBroken)

    val sTombMut = foldOk(
      sTomb,
      JournalEnvelopeAdapter.fromWorkOrderEvent(
        4L,
        s"wo-${WoId.value}",
        4L,
        WoId,
        WorkOrderEvent.WorkOrderConwipUpdated(
          0L,
          0L,
          0L,
          0L,
          0L,
          0L,
          0L,
          0L,
          0L,
          0L,
          0L,
          FeederBlockedBy.None,
          BaseTs + 4L
        )
      )
    )
    assert(sTombMut.invariantWitness.activationOrTombstoneBroken)
    assert(InvariantValidator.findFirstBreach(sTombMut).map(_.invariantCode) == Some(ReadSideConstants.InvariantI9))
  }

  test("ControlPlaneReadSideFolder: all 4 RotationScopes, TokenIssuedAudit R-14 perturbation, Rejoin & Escalation") {
    val scopes: Vector[RotationScope] = Vector(
      RotationScope.SystemScope,
      RotationScope.WorkOrderScope(WoId),
      RotationScope.LotScope(WoId, LotIdVal),
      RotationScope.AreaScope(AreaIdVal)
    )
    val (afterScopes, nextSeq) = scopes.foldLeft((ReadSideProjectionState(), 1L)) { case ((acc, seq0), scope) =>
      val init1 = JournalEnvelopeAdapter.fromControlPlaneEvent(
        seq0,
        CpId,
        seq0,
        CpId,
        ControlPlaneEvent.RotationInitiated(scope, 2L, Set(AreaIdVal), BaseTs + 90000L, "op-1", "rot-1", BaseTs + seq0)
      )
      val ack1 = JournalEnvelopeAdapter.fromControlPlaneEvent(
        seq0 + 1L,
        CpId,
        seq0 + 1L,
        CpId,
        ControlPlaneEvent.AreaRotationAckRecorded(AreaIdVal, 2L, BaseTs + seq0 + 1L)
      )
      val com1 = JournalEnvelopeAdapter.fromControlPlaneEvent(
        seq0 + 2L,
        CpId,
        seq0 + 2L,
        CpId,
        ControlPlaneEvent.RotationCommitted(scope, 2L, Set(AreaIdVal), BaseTs + seq0 + 2L)
      )
      val init2 = JournalEnvelopeAdapter.fromControlPlaneEvent(
        seq0 + 3L,
        CpId,
        seq0 + 3L,
        CpId,
        ControlPlaneEvent
          .RotationInitiated(scope, 3L, Set(AreaIdVal), BaseTs + 95000L, "op-1", "rot-2", BaseTs + seq0 + 3L)
      )
      val com2 = JournalEnvelopeAdapter.fromControlPlaneEvent(
        seq0 + 4L,
        CpId,
        seq0 + 4L,
        CpId,
        ControlPlaneEvent.RotationCommitted(scope, 3L, Set(AreaIdVal), BaseTs + seq0 + 4L)
      )
      val sNext = Vector(init1, ack1, com1, init2, com2).foldLeft(acc)(foldOk)
      (sNext, seq0 + 5L)
    }
    assert(afterScopes.controlPlane.systemGeneration == 3L)
    assert(afterScopes.controlPlane.workOrderGenerations(WoId) == 3L)
    assert(afterScopes.controlPlane.lotGenerations(LotIdVal) == 3L)
    assert(afterScopes.controlPlane.areaGenerations(AreaIdVal) == 3L)
    assert(!afterScopes.invariantWitness.authGenIsolationBroken)

    val areaOpsScope = AreaOpsTokenScope
      .create(AreaIdVal, "maintenance", Set(LifecycleCommandKind.Pause), 30.seconds)
      .fold(e => fail(s"$e"), v => v)

    val validAudits: Vector[(TokenScope, TokenGenerations, String)] = Vector(
      (
        LotTokenScope(WoId, LotIdVal, Some(AreaIdVal)),
        TokenGenerations(3L, 3L, 3L, 3L),
        s"lot:${WoId.value}:${LotIdVal.value}:${AreaIdVal.value}"
      ),
      (LotTokenScope(WoId, LotIdVal, None), TokenGenerations(3L, 3L, 3L, 1L), s"lot:${WoId.value}:${LotIdVal.value}"),
      (areaOpsScope, TokenGenerations(3L, 1L, 1L, 3L), s"area:${AreaIdVal.value}:maintenance")
    )
    val (afterValidAudits, seqAfterValid) = validAudits.foldLeft((afterScopes, nextSeq)) {
      case ((acc, seq), (scope, gens, expectedScopeSummary)) =>
        val ev = JournalEnvelopeAdapter.fromControlPlaneEvent(
          seq,
          CpId,
          seq,
          CpId,
          ControlPlaneEvent.TokenIssuedAudit(
            TokenAuditRecord(
              tokenFingerprintSha256 = s"fp-$seq",
              issuerId = "issuer-1",
              keyId = "kid-1",
              scope = scope,
              generations = gens,
              expiresAtMillis = BaseTs + 60000L + seq,
              issuedAtMillis = BaseTs + seq,
              operatorId = "op-tok",
              reason = "issue"
            )
          )
        )
        val next = foldOk(acc, ev)
        assert(!next.invariantWitness.authGenIsolationBroken)
        assert(next.controlPlane.issuedTokenAudits.last.scopeSummary == expectedScopeSummary)
        (next, seq + 1L)
    }

    // R-14 Single-Field Perturbation Table on isTokenAuditGenerationInvalid
    val badAuditGens: Vector[(TokenScope, TokenGenerations)] = Vector(
      (LotTokenScope(WoId, LotIdVal, Some(AreaIdVal)), TokenGenerations(-1L, 1L, 1L, 1L)),
      (LotTokenScope(WoId, LotIdVal, Some(AreaIdVal)), TokenGenerations(1L, -1L, 1L, 1L)),
      (LotTokenScope(WoId, LotIdVal, Some(AreaIdVal)), TokenGenerations(1L, 1L, -1L, 1L)),
      (LotTokenScope(WoId, LotIdVal, Some(AreaIdVal)), TokenGenerations(1L, 1L, 1L, -1L)),
      (LotTokenScope(WoId, LotIdVal, Some(AreaIdVal)), TokenGenerations(4L, 1L, 1L, 1L)),
      (LotTokenScope(WoId, LotIdVal, Some(AreaIdVal)), TokenGenerations(1L, 4L, 1L, 1L)),
      (LotTokenScope(WoId, LotIdVal, Some(AreaIdVal)), TokenGenerations(1L, 1L, 4L, 1L)),
      (LotTokenScope(WoId, LotIdVal, Some(AreaIdVal)), TokenGenerations(1L, 1L, 1L, 4L)),
      (LotTokenScope(WoId, LotIdVal, None), TokenGenerations(1L, 1L, 1L, 2L)),
      (areaOpsScope, TokenGenerations(1L, 2L, 1L, 1L)),
      (areaOpsScope, TokenGenerations(1L, 1L, 2L, 1L)),
      (areaOpsScope, TokenGenerations(1L, 1L, 1L, 4L))
    )
    badAuditGens.foreach { case (scope, gens) =>
      val ev = JournalEnvelopeAdapter.fromControlPlaneEvent(
        seqAfterValid,
        CpId,
        seqAfterValid,
        CpId,
        ControlPlaneEvent.TokenIssuedAudit(
          TokenAuditRecord("fp-bad", "issuer-1", "kid-1", scope, gens, BaseTs + 60000L, BaseTs + 1L, "op", "bad")
        )
      )
      val folded = foldOk(afterValidAudits, ev)
      assert(folded.invariantWitness.authGenIsolationBroken)
    }

    // BreakpointWaitEscalated across all 3 levels (None, Remind15m, Escalated60m)
    val sWithLot = foldOk(afterValidAudits, baseLotInitialized(seqAfterValid))
    val holdId = HoldId("bp-hold-esc-1")
    val parked = foldOk(
      sWithLot,
      JournalEnvelopeAdapter.fromLotEvent(
        seqAfterValid + 1L,
        s"lot-${OrigLotId.value}",
        2L,
        WoId,
        OrigLotId,
        LotEvent.BreakpointDispatchParked(
          pending = LotPendingDispatch(
            primaryHoldId = holdId,
            associatedHoldIds = Set(holdId),
            ruleIds = Vector(BreakpointRuleId("bpr-1")),
            sourceNode = NodeA,
            targetNode = NodeB,
            executionTokenId = ExecTok,
            itemCount = 20L,
            amountMinor = 2000L,
            sourceProcessBatchId = Some(PbId1),
            sourceFeedbackId = None,
            countsTowardConservation = true,
            parkedAtMillis = BaseTs + 100L,
            isDecisionPoint = false
          ),
          breakpointHolds = Vector(LotHoldEntry(holdId, ReasonCode.Breakpoint, SampleBpAttribution, BaseTs + 100L)),
          disarmsStepToNextOutcome = false,
          fromUncertainRework = false,
          parkedAtMillis = BaseTs + 100L
        )
      )
    )
    val escLevels: Vector[(BreakpointWaitEscalationLevel, String)] = Vector(
      (BreakpointWaitEscalationLevel.Remind15m, ReadSideConstants.EscalationRemind15m),
      (BreakpointWaitEscalationLevel.Escalated60m, ReadSideConstants.EscalationEscalated60m),
      (BreakpointWaitEscalationLevel.None, ReadSideConstants.EscalationNormal)
    )
    val _ = escLevels.zipWithIndex.foldLeft(parked) { case (acc, ((lvl, expected), idx)) =>
      val globalSeq = seqAfterValid + 2L + idx.toLong
      val cpSeq = seqAfterValid + idx.toLong
      val next = foldOk(
        acc,
        JournalEnvelopeAdapter.fromControlPlaneEvent(
          globalSeq,
          CpId,
          cpSeq,
          CpId,
          ControlPlaneEvent.BreakpointWaitEscalated(
            WoId,
            LotIdVal,
            holdId,
            NodeB,
            lvl,
            BaseTs + 100L,
            BaseTs + 200L + idx.toLong
          )
        )
      )
      assert(next.lots(OrigLotId).pendingBreakpoints.head.escalationState == expected)
      next
    }
  }

  test(
    "AreaReadSideFolder & AreaReadSideValidator: grouping identity breach, verification hold clear, capacity release & R-14"
  ) {
    val seeded = ReadSideFold.seedAreaCapacity(ReadSideProjectionState(), AreaIdVal, DefaultCap, BaseTs)
    val s1 = foldOk(
      seeded,
      JournalEnvelopeAdapter.fromEquipmentManagerEvent(
        1L,
        s"area-${AreaIdVal.value}",
        1L,
        AreaIdVal,
        WoId.value,
        EquipmentManagerEvent.AreaBatchRegistered(baseQueuedEntry(PbId1, LotIdVal, WoId, 30L, 300L, 3000L))
      )
    )
    val s2 = foldOk(
      s1,
      JournalEnvelopeAdapter.fromEquipmentManagerEvent(
        2L,
        s"area-${AreaIdVal.value}",
        2L,
        AreaIdVal,
        WoId.value,
        EquipmentManagerEvent.AreaBatchRegistered(baseQueuedEntry(PbId2, LotId("lot-harden-2"), WoId, 20L, 200L, 2000L))
      )
    )

    // Grouping load with mismatched lotId triggers isGroupingLotIdMismatch -> pbSumOrLotIdBroken == true -> I-4 breach
    val badGroupLot = foldOk(
      s2,
      JournalEnvelopeAdapter.fromEquipmentManagerEvent(
        3L,
        s"area-${AreaIdVal.value}",
        3L,
        AreaIdVal,
        WoId.value,
        EquipmentManagerEvent.AreaGroupingLoaded(
          EabId,
          Vector(PbId1, PbId2),
          Vector(WoId),
          Vector(LotId("wrong-lot"), LotId("lot-harden-2")),
          GroupKey("gk-harden"),
          50L,
          500L,
          Some(EqId),
          BaseTs + 3L
        )
      )
    )
    assert(badGroupLot.invariantWitness.pbSumOrLotIdBroken)
    assert(InvariantValidator.findFirstBreach(badGroupLot).map(_.invariantCode) == Some(ReadSideConstants.InvariantI4))

    // Valid pull -> HoldForVerification -> premature release without reconciledUnstarted breaches I-5;
    // whereas Host MaterialDeparted clears verification hold -> clean release succeeds!
    val pulled = foldOk(
      s2,
      JournalEnvelopeAdapter.fromEquipmentManagerEvent(
        3L,
        s"area-${AreaIdVal.value}",
        3L,
        AreaIdVal,
        WoId.value,
        EquipmentManagerEvent.AreaBatchPulled(EabId, PbId1, WoId, LotIdVal, 30L, 300L, Some(EqId), BaseTs + 3L)
      )
    )
    val held = foldOk(
      pulled,
      JournalEnvelopeAdapter.fromEquipmentManagerEvent(
        4L,
        s"area-${AreaIdVal.value}",
        4L,
        AreaIdVal,
        WoId.value,
        EquipmentManagerEvent.AreaPrepareFailedAccounted(
          EabId,
          CoreRejectCodes.dangerousKeepAlive("PREP_HOLD"),
          PrepareFailureAction.HoldForVerification(EabId, 30L, 300L),
          BaseTs + 4L
        )
      )
    )
    val prematureRel = foldOk(
      held,
      JournalEnvelopeAdapter.fromEquipmentManagerEvent(
        5L,
        s"area-${AreaIdVal.value}",
        5L,
        AreaIdVal,
        WoId.value,
        EquipmentManagerEvent.AreaCapacityReleased(EabId, 30L, 300L, reconciledUnstarted = false, BaseTs + 5L)
      )
    )
    assert(prematureRel.invariantWitness.feedbackAckReleasedCapacity)
    assert(InvariantValidator.findFirstBreach(prematureRel).map(_.invariantCode) == Some(ReadSideConstants.InvariantI3))

    val cleanRel = foldOk(
      held,
      JournalEnvelopeAdapter.fromEquipmentManagerEvent(
        5L,
        s"area-${AreaIdVal.value}",
        5L,
        AreaIdVal,
        WoId.value,
        EquipmentManagerEvent.AreaCapacityReleased(EabId, 30L, 300L, reconciledUnstarted = true, BaseTs + 5L)
      )
    )
    assert(!cleanRel.invariantWitness.feedbackAckReleasedCapacity)

    // clearBatchVerificationHold via Host MaterialDeparted(needsPostConditioning = false)
    val prepared = foldOk(
      held,
      JournalEnvelopeAdapter.fromEquipmentHostEvent(
        5L,
        s"host-${AreaIdVal.value}|${EqId.value}",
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
          PbId1,
          NodeA,
          1L,
          1L,
          TokenGenerations(1L, 1L, 1L, 1L),
          SamplePayload,
          BaseTs + 5L
        )
      )
    )
    val completed = foldOk(
      prepared,
      JournalEnvelopeAdapter.fromEquipmentHostEvent(
        6L,
        s"host-${AreaIdVal.value}|${EqId.value}",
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
          HostFeedbackEnvelope(
            FeedbackId("fb-1"),
            EqId,
            AreaIdVal,
            EabId,
            PbId1,
            WoId,
            LotIdVal,
            NodeA,
            1L,
            HostCompletionKind.TerminalReport,
            Some(SamplePayload),
            None,
            BaseTs + 6L
          ),
          BaseTs + 6L
        )
      )
    )
    val relWhileOccupied = foldOk(
      completed,
      JournalEnvelopeAdapter.fromEquipmentManagerEvent(
        7L,
        s"area-${AreaIdVal.value}",
        5L,
        AreaIdVal,
        WoId.value,
        EquipmentManagerEvent.AreaCapacityReleased(EabId, 30L, 300L, reconciledUnstarted = true, BaseTs + 7L)
      )
    )
    assert(relWhileOccupied.invariantWitness.feedbackAckReleasedCapacity)

    val departed = foldOk(
      completed,
      JournalEnvelopeAdapter.fromEquipmentHostEvent(
        7L,
        s"host-${AreaIdVal.value}|${EqId.value}",
        3L,
        AreaIdVal,
        EqId,
        WoId.value,
        EquipmentHostEvent
          .MaterialDepartedRecorded(EqId, AreaIdVal, EabId, 1L, needsPostConditioning = false, BaseTs + 7L)
      )
    )
    val relAfterDepart = foldOk(
      departed,
      JournalEnvelopeAdapter.fromEquipmentManagerEvent(
        8L,
        s"area-${AreaIdVal.value}",
        5L,
        AreaIdVal,
        WoId.value,
        EquipmentManagerEvent.AreaCapacityReleased(EabId, 30L, 300L, reconciledUnstarted = false, BaseTs + 8L)
      )
    )
    assert(!relAfterDepart.invariantWitness.feedbackAckReleasedCapacity)

    // AreaReadSideValidator reject cases (storedFlagsConsistent / validateNoDuplicate / validateQuantities)
    foldExpectReject(
      s2,
      JournalEnvelopeAdapter.fromEquipmentManagerEvent(
        3L,
        s"area-${AreaIdVal.value}",
        3L,
        AreaIdVal,
        WoId.value,
        EquipmentManagerEvent.AreaBatchUnregistered(PbId1, 99L, 300L, BaseTs + 3L)
      ),
      ReadSideRejectCodes.ProjectionStoredFlagConflict
    )
    foldExpectReject(
      s2,
      JournalEnvelopeAdapter.fromEquipmentManagerEvent(
        3L,
        s"area-${AreaIdVal.value}",
        3L,
        AreaIdVal,
        WoId.value,
        EquipmentManagerEvent.AreaBatchUnregistered(PbId1, -1L, 300L, BaseTs + 3L)
      ),
      ReadSideRejectCodes.ProjectionNegativeItems
    )
    foldExpectReject(
      held,
      JournalEnvelopeAdapter.fromEquipmentManagerEvent(
        5L,
        s"area-${AreaIdVal.value}",
        5L,
        AreaIdVal,
        WoId.value,
        EquipmentManagerEvent.AreaPrepareFailedAccounted(
          EabId,
          CoreRejectCodes.harmless("RETRY"),
          PrepareFailureAction.RedispatchInArea(1, 2),
          BaseTs + 5L
        )
      ),
      ReadSideRejectCodes.ProjectionStoredFlagConflict
    )
    foldExpectReject(
      pulled,
      JournalEnvelopeAdapter.fromEquipmentManagerEvent(
        4L,
        s"area-${AreaIdVal.value}",
        4L,
        AreaIdVal,
        WoId.value,
        EquipmentManagerEvent.AreaCapacityReleased(EabId, 30L, -1L, reconciledUnstarted = false, BaseTs + 4L)
      ),
      ReadSideRejectCodes.ProjectionNegativeBytes
    )
  }

  test(
    "HostReadSideFolder, HostCompletionReadSideFolder & InvariantValidator I-8 / I-10 / I-1 / I-2 R-14 perturbations"
  ) {
    val seeded = ReadSideFold.seedAreaCapacity(ReadSideProjectionState(), AreaIdVal, DefaultCap, BaseTs)

    // Zero enteredAtMillis is rejected fail-closed at envelope timestamp boundary
    foldExpectReject(
      seeded,
      JournalEnvelopeAdapter.fromEquipmentHostEvent(
        1L,
        s"host-${AreaIdVal.value}|${EqId.value}",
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
          PbId1,
          NodeA,
          1L,
          0L,
          TokenGenerations(1L, 1L, 1L, 1L),
          SamplePayload,
          0L
        )
      ),
      ReadSideRejectCodes.ProjectionInvalidTimestamp
    )

    // R-14 Single-Field Perturbation Table on Host PrepareRequested fields & startGen
    val badPrepares: Vector[(EquipmentHostEvent.PrepareRequested, Boolean, Boolean)] = Vector(
      (
        EquipmentHostEvent.PrepareRequested(
          EqId,
          AreaIdVal,
          EabId,
          WoId,
          LotIdVal,
          PbId1,
          NodeA,
          0L,
          0L,
          TokenGenerations(1L, 1L, 1L, 1L),
          SamplePayload,
          BaseTs
        ),
        true,
        false
      ),
      (
        EquipmentHostEvent.PrepareRequested(
          EqId,
          AreaIdVal,
          EabId,
          WoId,
          LotIdVal,
          PbId1,
          NodeA,
          1L,
          -1L,
          TokenGenerations(1L, 1L, 1L, 1L),
          SamplePayload,
          BaseTs
        ),
        true,
        false
      ),
      (
        EquipmentHostEvent.PrepareRequested(
          EqId,
          AreaIdVal,
          EquipmentAreaBatchId("  "),
          WoId,
          LotIdVal,
          PbId1,
          NodeA,
          1L,
          0L,
          TokenGenerations(1L, 1L, 1L, 1L),
          SamplePayload,
          BaseTs
        ),
        true,
        false
      ),
      (
        EquipmentHostEvent.PrepareRequested(
          EqId,
          AreaIdVal,
          EabId,
          WoId,
          LotIdVal,
          PbId1,
          NodeA,
          1L,
          0L,
          TokenGenerations(-1L, 1L, 1L, 1L),
          SamplePayload,
          BaseTs
        ),
        false,
        true
      ),
      (
        EquipmentHostEvent.PrepareRequested(
          EqId,
          AreaIdVal,
          EabId,
          WoId,
          LotIdVal,
          PbId1,
          NodeA,
          1L,
          0L,
          TokenGenerations(1L, -1L, 1L, 1L),
          SamplePayload,
          BaseTs
        ),
        false,
        true
      ),
      (
        EquipmentHostEvent.PrepareRequested(
          EqId,
          AreaIdVal,
          EabId,
          WoId,
          LotIdVal,
          PbId1,
          NodeA,
          1L,
          0L,
          TokenGenerations(1L, 1L, -1L, 1L),
          SamplePayload,
          BaseTs
        ),
        false,
        true
      ),
      (
        EquipmentHostEvent.PrepareRequested(
          EqId,
          AreaIdVal,
          EabId,
          WoId,
          LotIdVal,
          PbId1,
          NodeA,
          1L,
          0L,
          TokenGenerations(1L, 1L, 1L, -1L),
          SamplePayload,
          BaseTs
        ),
        false,
        true
      )
    )
    badPrepares.foreach { case (ev, expectI8, expectI3) =>
      val s = foldOk(
        seeded,
        JournalEnvelopeAdapter
          .fromEquipmentHostEvent(1L, s"host-${AreaIdVal.value}|${EqId.value}", 1L, AreaIdVal, EqId, WoId.value, ev)
      )
      assert(s.invariantWitness.threeTimestampOrIdleBroken == expectI8)
      assert(s.invariantWitness.authGenIsolationBroken == expectI3)
    }

    // MaterialDeparted with departedAtMillis < completedAtMillis breaches I-8
    val sPrep = foldOk(
      seeded,
      JournalEnvelopeAdapter.fromEquipmentHostEvent(
        1L,
        s"host-${AreaIdVal.value}|${EqId.value}",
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
          PbId1,
          NodeA,
          1L,
          0L,
          TokenGenerations(1L, 1L, 1L, 1L),
          SamplePayload,
          BaseTs + 10L
        )
      )
    )
    val sComp = foldOk(
      sPrep,
      JournalEnvelopeAdapter.fromEquipmentHostEvent(
        2L,
        s"host-${AreaIdVal.value}|${EqId.value}",
        2L,
        AreaIdVal,
        EqId,
        WoId.value,
        EquipmentHostEvent.ProcessingCompletedRecorded(
          EqId,
          AreaIdVal,
          EabId,
          1L,
          1L,
          HostFeedbackEnvelope(
            FeedbackId("fb-ord"),
            EqId,
            AreaIdVal,
            EabId,
            PbId1,
            WoId,
            LotIdVal,
            NodeA,
            1L,
            HostCompletionKind.TerminalReport,
            Some(SamplePayload),
            None,
            BaseTs + 50L
          ),
          BaseTs + 50L
        )
      )
    )
    val sBadDepart = foldOk(
      sComp,
      JournalEnvelopeAdapter.fromEquipmentHostEvent(
        3L,
        s"host-${AreaIdVal.value}|${EqId.value}",
        3L,
        AreaIdVal,
        EqId,
        WoId.value,
        EquipmentHostEvent
          .MaterialDepartedRecorded(EqId, AreaIdVal, EabId, 1L, needsPostConditioning = false, BaseTs + 40L)
      )
    )
    assert(sBadDepart.invariantWitness.threeTimestampOrIdleBroken)

    val sNeedPost = foldOk(
      sComp,
      JournalEnvelopeAdapter.fromEquipmentHostEvent(
        3L,
        s"host-${AreaIdVal.value}|${EqId.value}",
        3L,
        AreaIdVal,
        EqId,
        WoId.value,
        EquipmentHostEvent
          .MaterialDepartedRecorded(EqId, AreaIdVal, EabId, 1L, needsPostConditioning = true, BaseTs + 60L)
      )
    )
    val sBadPost = foldOk(
      sNeedPost,
      JournalEnvelopeAdapter.fromEquipmentHostEvent(
        4L,
        s"host-${AreaIdVal.value}|${EqId.value}",
        4L,
        AreaIdVal,
        EqId,
        WoId.value,
        EquipmentHostEvent.PostConditioningCompletedRecorded(EqId, AreaIdVal, EabId, 1L, BaseTs + 55L)
      )
    )
    assert(sBadPost.invariantWitness.threeTimestampOrIdleBroken)

    // VerificationResolved -> ConfirmedStoppedAwaitingUnload transition
    val sVer = foldOk(
      sPrep,
      JournalEnvelopeAdapter.fromEquipmentHostEvent(
        2L,
        s"host-${AreaIdVal.value}|${EqId.value}",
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
          VerificationResolution.ConfirmedStoppedAwaitingUnload,
          "op-v",
          "verify",
          BaseTs + 20L,
          None
        )
      )
    )
    assert(sVer.areas(AreaIdVal).units.head.occupancyPhase == ReadSideConstants.OccStoppedAwaitingUnload)

    // InvariantValidator.checkI8TimestampsAndIdleAvailable R-14 unit perturbations
    val cleanUnit = EquipmentUnitRow(
      EqId,
      AreaIdVal,
      ReadSideConstants.ExecIdle,
      ReadSideConstants.OccAvailable,
      None,
      1L,
      0L,
      None,
      heartbeatLost = false,
      None,
      verificationRequired = false,
      None,
      keepAliveAlert = false,
      0,
      Some(ProvenanceAnchorDto(EqId, AreaIdVal, EabId, BaseTs + 10L, Some(BaseTs + 20L)))
    )
    val badUnits: Vector[EquipmentUnitRow] = Vector(
      cleanUnit.copy(executionState = ReadSideConstants.ExecRunning),
      cleanUnit.copy(lastProvenanceAnchor = Some(ProvenanceAnchorDto(EqId, AreaIdVal, EabId, 0L, None))),
      cleanUnit.copy(lastProvenanceAnchor =
        Some(ProvenanceAnchorDto(EqId, AreaIdVal, EquipmentAreaBatchId(" "), BaseTs, None))
      ),
      cleanUnit.copy(lastProvenanceAnchor =
        Some(ProvenanceAnchorDto(EqId, AreaIdVal, EabId, BaseTs + 20L, Some(BaseTs + 10L)))
      ),
      cleanUnit
        .copy(occupancyPhase = ReadSideConstants.OccOccupied, taskRunEpoch = 0L, activeAreaBatchId = Some(EabId)),
      cleanUnit.copy(occupancyPhase = ReadSideConstants.OccOccupied, taskRunEpoch = 1L, activeAreaBatchId = None),
      cleanUnit.copy(
        occupancyPhase = ReadSideConstants.OccOccupied,
        taskRunEpoch = 1L,
        activeAreaBatchId = Some(EquipmentAreaBatchId(" "))
      ),
      cleanUnit.copy(pendingOutboxCount = -1)
    )
    badUnits.foreach { u =>
      val st = seeded.copy(areas = Map(AreaIdVal -> seeded.areas(AreaIdVal).copy(units = Vector(u))))
      assert(InvariantValidator.findFirstBreach(st).map(_.invariantCode) == Some(ReadSideConstants.InvariantI8))
    }

    // InvariantValidator checkSingleLotI10 & InvariantCheckRules I-1 amount / I-2 negative breaches
    val sWoLot = foldOk(foldOk(ReadSideProjectionState(), baseWoActivated(1L)), baseLotInitialized(2L))
    val baseLot = sWoLot.lots(OrigLotId)
    val baseBranch = sWoLot.branches.values.head
    assert(
      InvariantValidator
        .findFirstBreach(sWoLot.copy(branches = Map(baseBranch.branchId -> baseBranch.copy(itemCount = -1L))))
        .map(_.invariantCode) == Some(ReadSideConstants.InvariantI10)
    )
    assert(
      InvariantValidator
        .findFirstBreach(sWoLot.copy(branches = Map(baseBranch.branchId -> baseBranch.copy(amountMinor = 9999L))))
        .map(_.invariantCode) == Some(ReadSideConstants.InvariantI10)
    )
    val termBranchMismatch =
      baseBranch.copy(status = ReadSideConstants.BranchStatusCompleted, itemCount = 100L, amountMinor = 10000L)
    assert(
      InvariantValidator
        .findFirstBreach(sWoLot.copy(branches = Map(baseBranch.branchId -> termBranchMismatch)))
        .map(_.invariantCode) == Some(ReadSideConstants.InvariantI10)
    )
    val badWoAmt = sWoLot.workOrders(WoId).copy(unscannedAmountMinor = 9999L)
    assert(
      InvariantValidator
        .findFirstBreach(sWoLot.copy(workOrders = Map(WoId -> badWoAmt)))
        .map(_.invariantCode) == Some(ReadSideConstants.InvariantI1)
    )
    val badWoConwipBytes = sWoLot.workOrders(WoId).copy(conwipActiveWipBytes = 20000L)
    assert(
      InvariantValidator
        .findFirstBreach(sWoLot.copy(workOrders = Map(WoId -> badWoConwipBytes)))
        .map(_.invariantCode) == Some(ReadSideConstants.InvariantI2)
    )
    assert(baseLot.totalItems == 100L)
  }

  test("LotReadSideValidator, LotReadSideFolder, LotBranchReadSideHelper & ReadSideTableFoldHelper coverage") {
    val s0 = foldOk(foldOk(ReadSideProjectionState(), baseWoActivated(1L)), baseLotInitialized(2L))

    val sAwait = foldOk(
      s0,
      JournalEnvelopeAdapter.fromLotEvent(
        3L,
        s"lot-${OrigLotId.value}",
        2L,
        WoId,
        OrigLotId,
        LotEvent.LotTokenAwaitingMarked(BaseTs + 3L)
      )
    )
    assert(sAwait.lots(OrigLotId).awaitingToken)
    val sTokUp = foldOk(
      sAwait,
      JournalEnvelopeAdapter.fromLotEvent(
        4L,
        s"lot-${OrigLotId.value}",
        3L,
        WoId,
        OrigLotId,
        LotEvent.LotTokenUpdated(SampleToken, closesLotTerminal = false, BaseTs + 4L)
      )
    )
    assert(!sTokUp.lots(OrigLotId).awaitingToken)

    val h1 = HoldId("hold-risk-1")
    val h2 = HoldId("hold-risk-2")
    val sHeld2 = Vector(
      JournalEnvelopeAdapter.fromLotEvent(
        5L,
        s"lot-${OrigLotId.value}",
        4L,
        WoId,
        OrigLotId,
        LotEvent.LotHeld(
          LotHoldEntry(h1, ReasonCode("RISK_HOLD"), SampleRiskAttribution, BaseTs + 5L),
          marksDecisionTimedOut = false,
          BaseTs + 5L
        )
      ),
      JournalEnvelopeAdapter.fromLotEvent(
        6L,
        s"lot-${OrigLotId.value}",
        5L,
        WoId,
        OrigLotId,
        LotEvent.LotHeld(
          LotHoldEntry(h2, ReasonCode("RISK_HOLD"), SampleRiskAttribution, BaseTs + 6L),
          marksDecisionTimedOut = false,
          BaseTs + 6L
        )
      )
    ).foldLeft(sTokUp)(foldOk)
    assert(sHeld2.lots(OrigLotId).activeHolds.size == 2)
    val sRel1 = foldOk(
      sHeld2,
      JournalEnvelopeAdapter.fromLotEvent(
        7L,
        s"lot-${OrigLotId.value}",
        6L,
        WoId,
        OrigLotId,
        LotEvent.LotHoldReleased(
          h1,
          isBreakpointRelease = false,
          armStepToNextOutcome = false,
          closesLotTerminal = false,
          BaseTs + 7L
        )
      )
    )
    assert(sRel1.lots(OrigLotId).activeHolds.map(_.holdId) == Vector(h2))
    assert(!sRel1.invariantWitness.multiHoldOrthogonalityBroken)
    val sRelBadKind = foldOk(
      sRel1,
      JournalEnvelopeAdapter.fromLotEvent(
        8L,
        s"lot-${OrigLotId.value}",
        7L,
        WoId,
        OrigLotId,
        LotEvent.LotHoldReleased(
          h2,
          isBreakpointRelease = true,
          armStepToNextOutcome = false,
          closesLotTerminal = false,
          BaseTs + 8L
        )
      )
    )
    assert(sRelBadKind.invariantWitness.multiHoldOrthogonalityBroken)
    val sRel2 = foldOk(
      sRel1,
      JournalEnvelopeAdapter.fromLotEvent(
        8L,
        s"lot-${OrigLotId.value}",
        7L,
        WoId,
        OrigLotId,
        LotEvent.LotHoldReleased(
          h2,
          isBreakpointRelease = false,
          armStepToNextOutcome = false,
          closesLotTerminal = false,
          BaseTs + 8L
        )
      )
    )
    assert(sRel2.lots(OrigLotId).activeHolds.isEmpty)

    val sDispatched = foldOk(
      sRel2,
      JournalEnvelopeAdapter.fromLotEvent(
        9L,
        s"lot-${OrigLotId.value}",
        8L,
        WoId,
        OrigLotId,
        LotEvent.ProcessBatchDispatched(
          PbId1,
          NodeA,
          ExecTok,
          40L,
          4000L,
          isDecisionPoint = false,
          countsTowardConservation = true,
          BaseTs + 9L
        )
      )
    )
    foldExpectReject(
      sDispatched,
      JournalEnvelopeAdapter.fromLotEvent(
        10L,
        s"lot-${OrigLotId.value}",
        9L,
        WoId,
        OrigLotId,
        LotEvent.FeedbackSettled(
          FeedbackId("fb-bad-qty"),
          Some(PbId1),
          NodeA,
          SettlementClass.Succeeded,
          39L,
          4000L,
          fromManualDisposition = false,
          clearsDecisionTracking = false,
          closesLotTerminal = false,
          BaseTs + 10L,
          isTerminalSettlement = true
        )
      ),
      ReadSideRejectCodes.ProjectionStoredFlagConflict
    )
    foldExpectReject(
      sDispatched,
      JournalEnvelopeAdapter.fromLotEvent(
        10L,
        s"lot-${OrigLotId.value}",
        9L,
        WoId,
        OrigLotId,
        LotEvent.ProcessBatchDispatched(
          PbId1,
          NodeA,
          ExecTok,
          10L,
          1000L,
          isDecisionPoint = false,
          countsTowardConservation = true,
          BaseTs + 10L
        )
      ),
      ReadSideRejectCodes.ProjectionDuplicateEntry
    )
    foldExpectReject(
      sDispatched,
      JournalEnvelopeAdapter.fromLotEvent(
        10L,
        s"lot-${OrigLotId.value}",
        9L,
        WoId,
        OrigLotId,
        LotEvent.FeedbackSettled(
          FeedbackId("fb-none-pb"),
          None,
          NodeA,
          SettlementClass.Succeeded,
          40L,
          4000L,
          fromManualDisposition = false,
          clearsDecisionTracking = false,
          closesLotTerminal = false,
          BaseTs + 10L,
          isTerminalSettlement = true
        )
      ),
      ReadSideRejectCodes.ProjectionTargetEntryNotFound
    )

    // LotBranchReadSideHelper: multi-branch settlement splitting across 2 live branches + failed join
    val b1 = BranchId("br-split-1")
    val b2 = BranchId("br-split-2")
    val bJoin = BranchId("br-join-1")
    val rootId = LotBranchReadSideHelper.syntheticRootBranchId(OrigLotId)
    val sSplit = foldOk(
      sDispatched,
      JournalEnvelopeAdapter.fromLotEvent(
        10L,
        s"lot-${OrigLotId.value}",
        9L,
        WoId,
        OrigLotId,
        LotEvent.LotSplit(
          rootId,
          Vector(b1, b2),
          ForkId("fk-1"),
          100L,
          10000L,
          countsTowardConservation = true,
          2L,
          BaseTs + 10L
        )
      )
    )
    val sDispatch2 = foldOk(
      sSplit,
      JournalEnvelopeAdapter.fromLotEvent(
        11L,
        s"lot-${OrigLotId.value}",
        10L,
        WoId,
        OrigLotId,
        LotEvent.ProcessBatchDispatched(
          PbId2,
          NodeA,
          ExecTok,
          60L,
          6000L,
          isDecisionPoint = false,
          countsTowardConservation = true,
          BaseTs + 11L
        )
      )
    )
    val sSettleMulti = foldOk(
      sDispatch2,
      JournalEnvelopeAdapter.fromLotEvent(
        12L,
        s"lot-${OrigLotId.value}",
        11L,
        WoId,
        OrigLotId,
        LotEvent.FeedbackSettled(
          FeedbackId("fb-multi"),
          Some(PbId2),
          NodeA,
          SettlementClass.Failed,
          60L,
          6000L,
          fromManualDisposition = false,
          clearsDecisionTracking = false,
          closesLotTerminal = false,
          BaseTs + 12L,
          isTerminalSettlement = true
        )
      )
    )
    assert(InvariantValidator.findFirstBreach(sSettleMulti) == None)
    val sJoin = foldOk(
      sSettleMulti,
      JournalEnvelopeAdapter.fromLotEvent(
        13L,
        s"lot-${OrigLotId.value}",
        12L,
        WoId,
        OrigLotId,
        LotEvent.LotJoined(Vector(b1, b2), bJoin, 40L, 4000L, closesLotTerminal = false, BaseTs + 13L)
      )
    )
    assert(InvariantValidator.findFirstBreach(sJoin) == None)

    // ReadSideTableFoldHelper: foldLotDelta creating new fold branch + zero delta + foldAreaDelta
    val sNoLiveBranch = ReadSideFold.seedAreaCapacity(s0.copy(branches = Map.empty), AreaIdVal, DefaultCap, BaseTs)
    val foldLotCmd = FoldReadTableCommand(
      tableKind = FoldTableKind.LotView,
      targetId = OrigLotId.value,
      expectedIdentity = OrigLotId.value,
      targetEntryExists = true,
      storedFlagMatches = true,
      countsTowardConservation = true,
      deltaItems = 10L,
      deltaAmountMinor = 1000L,
      deltaBytes = 0L,
      zeroItemProcessBatch = false,
      lotIdMutatedOnGrouping = false,
      occurredAtMillis = BaseTs + 50L,
      workOrderId = Some(WoId),
      lotId = Some(LotIdVal)
    )
    val afterLotFold = ReadSideFold.foldReadTable(sNoLiveBranch, foldLotCmd) match {
      case ProjectionOutcome.SucceededEmpty(next) => next
      case ProjectionOutcome.Transitioned(_, _, next) => next
      case ProjectionOutcome.Rejected(c) => fail(s"Unexpected reject $c")
    }
    assert(afterLotFold.branches.values.exists(b => b.originalLotId == OrigLotId && b.itemCount == 10L))

    val foldLotZero = foldLotCmd.copy(deltaItems = 0L, deltaAmountMinor = 0L)
    val afterLotZero = ReadSideFold.foldReadTable(sNoLiveBranch, foldLotZero) match {
      case ProjectionOutcome.SucceededEmpty(next) => next
      case ProjectionOutcome.Transitioned(_, _, next) => next
      case ProjectionOutcome.Rejected(c) => fail(s"Unexpected reject $c")
    }
    assert(afterLotZero.branches.isEmpty)

    val foldAreaCmd = FoldReadTableCommand(
      tableKind = FoldTableKind.EquipmentAreaView,
      targetId = AreaIdVal.value,
      expectedIdentity = AreaIdVal.value,
      targetEntryExists = true,
      storedFlagMatches = true,
      countsTowardConservation = true,
      deltaItems = 15L,
      deltaAmountMinor = 1500L,
      deltaBytes = 150L,
      zeroItemProcessBatch = false,
      lotIdMutatedOnGrouping = false,
      occurredAtMillis = BaseTs + 60L,
      workOrderId = Some(WoId),
      lotId = Some(LotIdVal)
    )
    val afterAreaFold = ReadSideFold.foldReadTable(sNoLiveBranch, foldAreaCmd) match {
      case ProjectionOutcome.SucceededEmpty(next) => next
      case ProjectionOutcome.Transitioned(_, _, next) => next
      case ProjectionOutcome.Rejected(c) => fail(s"Unexpected reject $c")
    }
    assert(afterAreaFold.areas(AreaIdVal).queuedItems == 15L)
    assert(afterAreaFold.areas(AreaIdVal).queuedBatches.size == 1)
  }

  test(
    "LotReadSideFolder mutation killers: zero-item PB, sideBranchCount, activeNodes, visitCount, I-7 & terminalLotIds"
  ) {
    val s0 = foldOk(foldOk(ReadSideProjectionState(), baseWoActivated(1L)), baseLotInitialized(2L))

    // 1. Re-initializing an origId present ONLY in terminalLotIds (not in lots) flags activationOrTombstoneBroken
    val onlyTermWitness = ReadSideProjectionState(
      invariantWitness = InvariantWitnessState(terminalLotIds = Set(OrigLotId.value))
    )
    val reInitTerm = foldOk(onlyTermWitness, baseLotInitialized(1L))
    assert(reInitTerm.invariantWitness.activationOrTombstoneBroken)

    // 2. ProcessBatchDispatched with itemCount = 0 does not append to activeProcessBatches & sets pbSumOrLotIdBroken
    val sZeroPb = foldOk(
      s0,
      JournalEnvelopeAdapter.fromLotEvent(
        3L,
        s"lot-${OrigLotId.value}",
        2L,
        WoId,
        OrigLotId,
        LotEvent.ProcessBatchDispatched(
          ProcessBatchId("pb-zero"),
          NodeB,
          ExecTok,
          0L,
          0L,
          isDecisionPoint = false,
          countsTowardConservation = true,
          BaseTs + 3L
        )
      )
    )
    assert(sZeroPb.lots(OrigLotId).activeProcessBatches.isEmpty)
    assert(sZeroPb.invariantWitness.pbSumOrLotIdBroken)
    assert(sZeroPb.lots(OrigLotId).activeNodes == Set(NodeA, NodeB))
    assert(sZeroPb.sideBranchCount == 0L)

    // 3. ProcessBatchDispatched side branch (countsTowardConservation = false) increments sideBranchCount by exactly +1
    val sSidePb = foldOk(
      s0,
      JournalEnvelopeAdapter.fromLotEvent(
        3L,
        s"lot-${OrigLotId.value}",
        2L,
        WoId,
        OrigLotId,
        LotEvent.ProcessBatchDispatched(
          ProcessBatchId("pb-side"),
          NodeB,
          ExecTok,
          10L,
          1000L,
          isDecisionPoint = false,
          countsTowardConservation = false,
          BaseTs + 3L
        )
      )
    )
    assert(sSidePb.sideBranchCount == 1L)
    assert(sSidePb.lots(OrigLotId).activeNodes == Set(NodeA, NodeB))

    // 4. visitCount increments +1 on both Succeeded and Failed settlements; closesLotTerminal records terminalLotIds
    val sDispA = foldOk(
      s0,
      JournalEnvelopeAdapter.fromLotEvent(
        3L,
        s"lot-${OrigLotId.value}",
        2L,
        WoId,
        OrigLotId,
        LotEvent.ProcessBatchDispatched(
          PbId1,
          NodeA,
          ExecTok,
          30L,
          3000L,
          isDecisionPoint = false,
          countsTowardConservation = true,
          BaseTs + 3L
        )
      )
    )
    val sDispB = foldOk(
      sDispA,
      JournalEnvelopeAdapter.fromLotEvent(
        4L,
        s"lot-${OrigLotId.value}",
        3L,
        WoId,
        OrigLotId,
        LotEvent.ProcessBatchDispatched(
          PbId2,
          NodeA,
          ExecTok,
          70L,
          7000L,
          isDecisionPoint = false,
          countsTowardConservation = true,
          BaseTs + 4L
        )
      )
    )
    val sSettle1 = foldOk(
      sDispB,
      JournalEnvelopeAdapter.fromLotEvent(
        5L,
        s"lot-${OrigLotId.value}",
        4L,
        WoId,
        OrigLotId,
        LotEvent.FeedbackSettled(
          FeedbackId("fb-v1"),
          Some(PbId1),
          NodeA,
          SettlementClass.Succeeded,
          30L,
          3000L,
          fromManualDisposition = false,
          clearsDecisionTracking = false,
          closesLotTerminal = false,
          BaseTs + 5L,
          isTerminalSettlement = true
        )
      )
    )
    assert(sSettle1.lots(OrigLotId).historySummary(NodeA).visitCount == 1L)
    val sSettle2 = foldOk(
      sSettle1,
      JournalEnvelopeAdapter.fromLotEvent(
        6L,
        s"lot-${OrigLotId.value}",
        5L,
        WoId,
        OrigLotId,
        LotEvent.FeedbackSettled(
          FeedbackId("fb-v2"),
          Some(PbId2),
          NodeA,
          SettlementClass.Failed,
          70L,
          7000L,
          fromManualDisposition = false,
          clearsDecisionTracking = false,
          closesLotTerminal = true,
          BaseTs + 6L,
          isTerminalSettlement = true
        )
      )
    )
    assert(sSettle2.lots(OrigLotId).historySummary(NodeA).visitCount == 2L)
    assert(sSettle2.invariantWitness.terminalLotIds.contains(OrigLotId.value))

    // 5. detectI7Breach with mixed holds (non-timeout + DECISION_TIMEOUT) -> exists != forall
    val sMixedHolds = Vector(
      JournalEnvelopeAdapter.fromLotEvent(
        5L,
        s"lot-${OrigLotId.value}",
        4L,
        WoId,
        OrigLotId,
        LotEvent.LotHeld(
          LotHoldEntry(HoldId("h-risk"), ReasonCode("RISK_HOLD"), SampleRiskAttribution, BaseTs + 5L),
          marksDecisionTimedOut = false,
          BaseTs + 5L
        )
      ),
      JournalEnvelopeAdapter.fromLotEvent(
        6L,
        s"lot-${OrigLotId.value}",
        5L,
        WoId,
        OrigLotId,
        LotEvent.LotHeld(
          LotHoldEntry(
            HoldId("h-to"),
            ReasonCode(ReadSideConstants.DecisionTimeoutReasonCode),
            SampleRiskAttribution,
            BaseTs + 6L
          ),
          marksDecisionTimedOut = true,
          BaseTs + 6L
        )
      )
    ).foldLeft(sDispB)(foldOk)
    val sI7Breach = foldOk(
      sMixedHolds,
      JournalEnvelopeAdapter.fromLotEvent(
        7L,
        s"lot-${OrigLotId.value}",
        6L,
        WoId,
        OrigLotId,
        LotEvent.FeedbackSettled(
          FeedbackId(""),
          Some(PbId1),
          NodeA,
          SettlementClass.Succeeded,
          30L,
          3000L,
          fromManualDisposition = false,
          clearsDecisionTracking = false,
          closesLotTerminal = false,
          BaseTs + 7L,
          isTerminalSettlement = true
        )
      )
    )
    assert(sI7Breach.invariantWitness.decisionPointDefaultSucceeded)

    // 6. BreakpointDispatchParked sideBranchCount (+0 for primary, +1 for side) & closesLotTerminal on HoldReleased/Disposition/TokenUpdated
    val bpMainHold = HoldId("bp-main-m")
    val bpSideHold = HoldId("bp-side-m")
    val sParkMain = foldOk(
      s0,
      JournalEnvelopeAdapter.fromLotEvent(
        3L,
        s"lot-${OrigLotId.value}",
        2L,
        WoId,
        OrigLotId,
        LotEvent.BreakpointDispatchParked(
          LotPendingDispatch(
            bpMainHold,
            Set(bpMainHold),
            Vector(BreakpointRuleId("r1")),
            NodeA,
            NodeB,
            ExecTok,
            20L,
            2000L,
            None,
            None,
            countsTowardConservation = true,
            BaseTs + 3L,
            isDecisionPoint = false
          ),
          Vector(LotHoldEntry(bpMainHold, ReasonCode.Breakpoint, SampleBpAttribution, BaseTs + 3L)),
          disarmsStepToNextOutcome = false,
          fromUncertainRework = false,
          BaseTs + 3L
        )
      )
    )
    assert(sParkMain.sideBranchCount == 0L)
    val sParkSide = foldOk(
      sParkMain,
      JournalEnvelopeAdapter.fromLotEvent(
        4L,
        s"lot-${OrigLotId.value}",
        3L,
        WoId,
        OrigLotId,
        LotEvent.BreakpointDispatchParked(
          LotPendingDispatch(
            bpSideHold,
            Set(bpSideHold),
            Vector(BreakpointRuleId("r2")),
            NodeA,
            NodeB,
            ExecTok,
            5L,
            500L,
            None,
            None,
            countsTowardConservation = false,
            BaseTs + 4L,
            isDecisionPoint = false
          ),
          Vector(LotHoldEntry(bpSideHold, ReasonCode.Breakpoint, SampleBpAttribution, BaseTs + 4L)),
          disarmsStepToNextOutcome = false,
          fromUncertainRework = false,
          BaseTs + 4L
        )
      )
    )
    assert(sParkSide.sideBranchCount == 1L)

    val sTermHoldRel = foldOk(
      sParkMain,
      JournalEnvelopeAdapter.fromLotEvent(
        4L,
        s"lot-${OrigLotId.value}",
        3L,
        WoId,
        OrigLotId,
        LotEvent.LotHoldReleased(
          bpMainHold,
          isBreakpointRelease = true,
          armStepToNextOutcome = false,
          closesLotTerminal = true,
          BaseTs + 4L
        )
      )
    )
    assert(sTermHoldRel.invariantWitness.terminalLotIds.contains(OrigLotId.value))

    val sTermDisp = foldOk(
      sParkMain,
      JournalEnvelopeAdapter.fromLotEvent(
        4L,
        s"lot-${OrigLotId.value}",
        3L,
        WoId,
        OrigLotId,
        LotEvent.BreakpointDispositionApplied(
          bpMainHold,
          Vector(bpMainHold),
          countsTowardConservation = true,
          isTerminalOutcome = true,
          20L,
          2000L,
          closesLotTerminal = true,
          SampleBpAttribution,
          BaseTs + 4L,
          Some(NodeB)
        )
      )
    )
    assert(sTermDisp.invariantWitness.terminalLotIds.contains(OrigLotId.value))

    val sTermTok = foldOk(
      s0,
      JournalEnvelopeAdapter.fromLotEvent(
        3L,
        s"lot-${OrigLotId.value}",
        2L,
        WoId,
        OrigLotId,
        LotEvent.LotTokenUpdated(SampleToken, closesLotTerminal = true, BaseTs + 3L)
      )
    )
    assert(sTermTok.invariantWitness.terminalLotIds.contains(OrigLotId.value))
  }

  test(
    "MonarchJdbcProjectionHandler & adaptEventEnvelope: Halted/Rebuilding/Unknown/InvariantBreach & all 5 event families"
  ) {
    val tmpDir = Files.createTempDirectory("monarch-harden-proj-")
    val store = openH2Store(tmpDir)
    try {
      assert(
        MonarchJdbcProjection.extractSequenceOffset(NoOffset) ==
          Left(CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionInvalidGlobalSeq))
      )
      assert(
        MonarchJdbcProjection.extractSequenceOffset(Sequence(0L)) ==
          Left(CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionInvalidGlobalSeq))
      )
      val baseState = foldOk(foldOk(ReadSideProjectionState(), baseWoActivated(1L)), baseLotInitialized(2L))

      val woEnv = EventEnvelope[AnyRef](
        Sequence(1L),
        s"${MonarchProjectionTags.WorkOrderPrefix}${WoId.value}",
        1L,
        WorkOrderEvent.WorkOrderPhaseChanged(WorkOrderPhase.Held("hold"), BaseTs + 1L),
        BaseTs + 1L
      )
      assert(
        MonarchJdbcProjection.adaptEventEnvelope(baseState, woEnv).map(_.aggregateKind) == Right(
          AggregateKind.WorkOrder
        )
      )

      val lotEnv = EventEnvelope[AnyRef](
        Sequence(2L),
        s"${MonarchProjectionTags.LotPrefix}${OrigLotId.value}",
        2L,
        LotEvent.LotTokenUpdated(SampleToken, closesLotTerminal = false, BaseTs + 2L),
        BaseTs + 2L
      )
      assert(MonarchJdbcProjection.adaptEventEnvelope(baseState, lotEnv).map(_.correlationId) == Right(WoId.value))

      val unknownLotEnv = EventEnvelope[AnyRef](
        Sequence(2L),
        "raw-no-prefix-lot",
        2L,
        LotEvent.LotTokenUpdated(SampleToken, closesLotTerminal = false, BaseTs + 2L),
        BaseTs + 2L
      )
      assert(
        MonarchJdbcProjection
          .adaptEventEnvelope(ReadSideProjectionState(), unknownLotEnv)
          .map(_.aggregateId) == Right("raw-no-prefix-lot")
      )

      val areaRegEnv = EventEnvelope[AnyRef](
        Sequence(3L),
        s"${MonarchProjectionTags.EquipmentManagerPrefix}${AreaIdVal.value}",
        1L,
        EquipmentManagerEvent.AreaBatchRegistered(baseQueuedEntry(PbId1)),
        BaseTs + 3L
      )
      assert(MonarchJdbcProjection.adaptEventEnvelope(baseState, areaRegEnv).map(_.correlationId) == Right(WoId.value))

      val areaPullEnv = EventEnvelope[AnyRef](
        Sequence(4L),
        s"${MonarchProjectionTags.EquipmentManagerPrefix}${AreaIdVal.value}",
        2L,
        EquipmentManagerEvent.AreaBatchPulled(EabId, PbId1, WoId, LotIdVal, 30L, 300L, Some(EqId), BaseTs + 4L),
        BaseTs + 4L
      )
      assert(MonarchJdbcProjection.adaptEventEnvelope(baseState, areaPullEnv).map(_.correlationId) == Right(WoId.value))

      val areaGrpEnv = EventEnvelope[AnyRef](
        Sequence(5L),
        s"${MonarchProjectionTags.EquipmentManagerPrefix}${AreaIdVal.value}",
        3L,
        EquipmentManagerEvent.AreaGroupingLoaded(
          EabId,
          Vector(PbId1),
          Vector(WoId),
          Vector(LotIdVal),
          GroupKey("gk-harden"),
          30L,
          300L,
          Some(EqId),
          BaseTs + 5L
        ),
        BaseTs + 5L
      )
      assert(MonarchJdbcProjection.adaptEventEnvelope(baseState, areaGrpEnv).map(_.correlationId) == Right(WoId.value))

      val areaGrpNoWoEnv = EventEnvelope[AnyRef](
        Sequence(6L),
        s"${MonarchProjectionTags.EquipmentManagerPrefix}${AreaIdVal.value}",
        4L,
        EquipmentManagerEvent.AreaGroupingLoaded(
          EabId,
          Vector(PbId1),
          Vector.empty,
          Vector(LotIdVal),
          GroupKey("gk-harden"),
          30L,
          300L,
          Some(EqId),
          BaseTs + 6L
        ),
        BaseTs + 6L
      )
      assert(
        MonarchJdbcProjection.adaptEventEnvelope(baseState, areaGrpNoWoEnv).map(_.correlationId) == Right(
          AreaIdVal.value
        )
      )

      val areaRelEnv = EventEnvelope[AnyRef](
        Sequence(7L),
        s"${MonarchProjectionTags.EquipmentManagerPrefix}${AreaIdVal.value}",
        5L,
        EquipmentManagerEvent.AreaCapacityReleased(EabId, 30L, 300L, reconciledUnstarted = false, BaseTs + 7L),
        BaseTs + 7L
      )
      assert(
        MonarchJdbcProjection.adaptEventEnvelope(baseState, areaRelEnv).map(_.correlationId) == Right(AreaIdVal.value)
      )

      val hostNoPipeEnv = EventEnvelope[AnyRef](
        Sequence(8L),
        s"${MonarchProjectionTags.EquipmentHostPrefix}${EqId.value}",
        1L,
        EquipmentHostEvent.FeedbackAcked(PbId1, FeedbackId("fb-1"), BaseTs + 8L),
        BaseTs + 8L
      )
      assert(
        MonarchJdbcProjection.adaptEventEnvelope(baseState, hostNoPipeEnv).map(_.aggregateId) == Right(EqId.value)
      )

      val unknownAnyEnv = EventEnvelope[AnyRef](Sequence(9L), "bogus-pid", 1L, "not-a-domain-event", 0L)
      val adaptedUnknown =
        MonarchJdbcProjection.adaptEventEnvelope(baseState, unknownAnyEnv).fold(e => fail(s"$e"), v => v)
      assert(adaptedUnknown.occurredAtMillis == 1L)
      assert(adaptedUnknown.eventType == "java.lang.String")

      // 2. MonarchJdbcProjectionHandler.process: Unknown event -> checkInvariantsOrHalt HaltAndRollback -> saves Halted(UnknownEventType)
      val handler = new MonarchJdbcProjectionHandler(store, BlueGreenSlot.Blue)
      val session1 = new MonarchJdbcSession(store.dataSource)
      val exUnknown = intercept[MonarchProjectionAbortException] {
        handler.process(session1, EventEnvelope[AnyRef](Sequence(1L), "bogus-pid", 1L, "not-a-domain-event", BaseTs))
      }
      assert(exUnknown.code == CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionHalted))
      session1.rollback()
      session1.close()
      val haltedAfterUnknown = store.loadState().fold(e => fail(s"$e"), v => v)
      assert(haltedAfterUnknown.lifecycle == ProjectionLifecycle.Halted(HaltCause.UnknownEventType))
      assert(haltedAfterUnknown.violations.size == 1)

      // 2b. MonarchJdbcProjectionHandler.process: Rejected envelope (sequenceNr = 0) -> buildHaltedAuditState -> saves Halted(InvariantViolation)
      assert(store.saveState(ReadSideProjectionState(activeSlot = BlueGreenSlot.Blue)) == Right(()))
      val session1b = new MonarchJdbcSession(store.dataSource)
      val exRejected = intercept[MonarchProjectionAbortException] {
        handler.process(
          session1b,
          EventEnvelope[AnyRef](
            Sequence(1L),
            s"${MonarchProjectionTags.WorkOrderPrefix}${WoId.value}",
            0L,
            WorkOrderEvent.WorkOrderPhaseChanged(WorkOrderPhase.Held("bad-seq"), BaseTs + 1L),
            BaseTs + 1L
          )
        )
      }
      assert(exRejected.code == CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionInvalidAggregateSeq))
      session1b.rollback()
      session1b.close()
      val haltedAfterReject = store.loadState().fold(e => fail(s"$e"), v => v)
      assert(haltedAfterReject.lifecycle == ProjectionLifecycle.Halted(HaltCause.InvariantViolation))
      assert(haltedAfterReject.violations.size == 1)

      // 3. Handler invoked while Halted -> RollbackOnly(PROJECTION_HALTED)
      val session2 = new MonarchJdbcSession(store.dataSource)
      val exHalted = intercept[MonarchProjectionAbortException] {
        handler.process(session2, woEnv)
      }
      assert(exHalted.code == CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionHalted))
      session2.rollback()
      session2.close()

      // 4. Handler invoked while Rebuilding -> RollbackOnly(PROJECTION_REBUILDING)
      val _ = store.startShadowRebuild("op-rb", "test-rebuilding").fold(e => fail(s"$e"), v => v)
      val session3 = new MonarchJdbcSession(store.dataSource)
      val exRebuilding = intercept[MonarchProjectionAbortException] {
        handler.process(session3, woEnv)
      }
      assert(exRebuilding.code == CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionRebuilding))
      session3.rollback()
      session3.close()

      // 5. abortShadowRebuild restores sticky Halted(InvariantViolation) & rejects when not Rebuilding or wrong slot
      assert(
        store.abortShadowRebuild(BlueGreenSlot.Green) ==
          Left(CoreRejectCodes.harmless(ReadSideRejectCodes.StoreFailure))
      )
      val aborted = store.abortShadowRebuild(BlueGreenSlot.Blue).fold(e => fail(s"$e"), v => v)
      assert(aborted.lifecycle == ProjectionLifecycle.Halted(HaltCause.InvariantViolation))
      assert(
        store.abortShadowRebuild(BlueGreenSlot.Blue) ==
          Left(CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionNotRebuilding))
      )

      // 6. Handler triggers InvariantValidator HALT on real I-9 breach (Terminal -> Active phase regression)
      assert(store.saveState(ReadSideProjectionState(activeSlot = BlueGreenSlot.Blue)) == Right(()))
      val sGood1 = new MonarchJdbcSession(store.dataSource)
      handler.process(
        sGood1,
        EventEnvelope[AnyRef](
          Sequence(1L),
          s"${MonarchProjectionTags.WorkOrderPrefix}${WoId.value}",
          1L,
          WorkOrderEvent.WorkOrderActivated(
            ActivationKey("ak-h1"),
            WoId,
            "fp-1",
            None,
            DefaultConwip,
            Some(100L),
            Some(10000L),
            BaseTs + 1L
          ),
          BaseTs + 1L
        )
      )
      sGood1.commit()
      sGood1.close()

      val sGood2 = new MonarchJdbcSession(store.dataSource)
      handler.process(
        sGood2,
        EventEnvelope[AnyRef](
          Sequence(2L),
          s"${MonarchProjectionTags.WorkOrderPrefix}${WoId.value}",
          2L,
          WorkOrderEvent.WorkOrderPhaseChanged(WorkOrderPhase.Terminal("rcpt-1", BaseTs + 2L), BaseTs + 2L),
          BaseTs + 2L
        )
      )
      sGood2.commit()
      sGood2.close()

      val sBreach = new MonarchJdbcSession(store.dataSource)
      val exBreach = intercept[MonarchProjectionAbortException] {
        handler.process(
          sBreach,
          EventEnvelope[AnyRef](
            Sequence(3L),
            s"${MonarchProjectionTags.WorkOrderPrefix}${WoId.value}",
            3L,
            WorkOrderEvent.WorkOrderPhaseChanged(WorkOrderPhase.Active("running"), BaseTs + 3L),
            BaseTs + 3L
          )
        )
      }
      assert(exBreach.code == CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionHalted))
      sBreach.rollback()
      sBreach.close()
      val haltedByI9 = store.loadState().fold(e => fail(s"$e"), v => v)
      assert(haltedByI9.lifecycle == ProjectionLifecycle.Halted(HaltCause.InvariantViolation))
      assert(haltedByI9.lastGlobalSeq == 2L)
      assert(haltedByI9.violations.exists(_.invariantCode == ReadSideConstants.InvariantI9))
    } finally {
      store.close()
      store.close()
    }
  }

  test("JdbcReadSideStore, JdbcReadSideSchema.decodeLifecycle & JdbcReadSideDdl fail-closed coverage") {
    assert(JdbcReadSideDdl.readSideStatements().fold(e => fail(s"$e"), _.nonEmpty))
    assert(JdbcReadSideDdl.akkaPersistenceStatements(JdbcSqlDialect.H2).fold(e => fail(s"$e"), _.nonEmpty))
    assert(JdbcReadSideDdl.akkaPersistenceStatements(JdbcSqlDialect.Postgres).fold(e => fail(s"$e"), _.nonEmpty))
    assert(JdbcReadSideDdl.akkaProjectionOffsetStatements().fold(e => fail(s"$e"), _.nonEmpty))

    val tmpDir = Files.createTempDirectory("monarch-harden-store-")
    val store = openH2Store(tmpDir)
    try {
      assert(store.getControlPlane().map(_.systemGeneration) == Right(0L))
      val recRunning =
        MonarchJdbcProjection.recoverOnStartup(store, journalHasLag = false).fold(e => fail(s"$e"), v => v)
      assert(recRunning.lifecycle == ProjectionLifecycle.Running)
      assert(recRunning.journalCursor == JournalCursorStatus.CaughtUp)

      val _ = store.startShadowRebuild("op-rec", "crash-test").fold(e => fail(s"$e"), v => v)
      val recAfterCrash =
        MonarchJdbcProjection.recoverOnStartup(store, journalHasLag = true).fold(e => fail(s"$e"), v => v)
      assert(recAfterCrash.lifecycle == ProjectionLifecycle.Running)
      assert(recAfterCrash.journalCursor == JournalCursorStatus.Lagging)

      assert(
        store.markShadowReady(BlueGreenSlot.Green) ==
          Left(CoreRejectCodes.harmless(ReadSideRejectCodes.StoreFailure))
      )
      assert(
        store.commitBlueGreenSwap(BlueGreenSlot.Green) ==
          Left(CoreRejectCodes.harmless(ReadSideRejectCodes.StoreFailure))
      )

      assert(store.saveState(ReadSideProjectionState(activeSlot = BlueGreenSlot.Blue)) == Right(()))
      val badMetaSqls: Vector[String] = Vector(
        "UPDATE monarch_rs_projection_meta SET halt_reason = 'BOGUS_CAUSE' WHERE slot_name = 'Blue'",
        "UPDATE monarch_rs_projection_meta SET projection_phase = 'Running', halt_reason = 'None', rebuild_shadow_ready = 1 WHERE slot_name = 'Blue'",
        "UPDATE monarch_rs_projection_meta SET projection_phase = 'Halted', halt_reason = 'None', rebuild_shadow_ready = 0 WHERE slot_name = 'Blue'",
        "UPDATE monarch_rs_projection_meta SET projection_phase = 'Halted', halt_reason = 'SequenceGap', rebuild_shadow_ready = 1 WHERE slot_name = 'Blue'",
        "UPDATE monarch_rs_projection_meta SET projection_phase = 'Rebuilding', halt_reason = 'None', rebuild_shadow_ready = 0, rebuild_operator_id = '', rebuild_reason = 'ok' WHERE slot_name = 'Blue'",
        "UPDATE monarch_rs_projection_meta SET projection_phase = 'Rebuilding', halt_reason = 'None', rebuild_shadow_ready = 0, rebuild_operator_id = 'op', rebuild_reason = '' WHERE slot_name = 'Blue'",
        "UPDATE monarch_rs_projection_meta SET projection_phase = 'UnknownPhase', halt_reason = 'None', rebuild_shadow_ready = 0 WHERE slot_name = 'Blue'"
      )
      badMetaSqls.foreach { sql =>
        Using.resource(store.dataSource.getConnection()) { conn =>
          Using.resource(conn.createStatement()) { st =>
            val _ = st.executeUpdate(sql)
          }
        }
        assert(store.loadState() == Left(CoreRejectCodes.harmless(ReadSideRejectCodes.StoreFailure)))
      }

      // Mutation Kill Pack (JdbcReadSideStore): loadStateForSlot includes timeline, queryTimeline limit==0 rejected, schema trim/filter
      val tlRow = TimelineView(
        globalSeq = 1L,
        occurredAtMillis = BaseTs + 1L,
        correlationId = WoId.value,
        lane = TimelineLane.Control,
        aggregateType = AggregateKind.ControlPlaneName,
        aggregateId = CpId,
        eventType = P0EventRegistry.CpTokenIssuedAudit,
        summary = "tl-keep",
        workOrderId = Some(WoId.value),
        originalLotId = None,
        lotId = None,
        equipmentId = None,
        areaId = None,
        equipmentAreaBatchId = None,
        operatorId = None,
        reason = None
      )
      assert(
        store.saveState(
          ReadSideProjectionState(activeSlot = BlueGreenSlot.Blue, lastGlobalSeq = 1L, timeline = Vector(tlRow))
        ) == Right(())
      )
      val slotLoaded = store.loadStateForSlot(BlueGreenSlot.Blue).fold(e => fail(s"$e"), v => v)
      assert(slotLoaded.timeline == Vector(tlRow))
      assert(
        store.queryTimelineByCorrelation(WoId.value, 0L, 0) ==
          Left(CoreRejectCodes.harmless(ReadSideRejectCodes.InvalidReadSideSettings))
      )
      val recCaught =
        store.recoverOnStartup(journalHasLag = false).fold(e => fail(s"$e"), v => v)
      assert(recCaught.journalCursor == JournalCursorStatus.CaughtUp)
      assert(store.loadState().map(_.journalCursor) == Right(JournalCursorStatus.CaughtUp))

      val schemaUrl =
        s"jdbc:h2:file:${tmpDir.resolve("monarch_schema_opt").toAbsolutePath.toString};MODE=PostgreSQL;DATABASE_TO_LOWER=TRUE;DEFAULT_NULL_ORDERING=HIGH;DB_CLOSE_DELAY=-1"
      val sPublic = JdbcReadSideStore
        .openJdbc(schemaUrl, "sa", "", defaultH2Settings, schema = Some(" public "), autoCreateTables = true)
        .fold(e => fail(s"$e"), v => v)
      try assert(sPublic.activeSlot() == Right(BlueGreenSlot.Blue))
      finally sPublic.close()
      val sBlankSchema = JdbcReadSideStore
        .openJdbc(schemaUrl, "sa", "", defaultH2Settings, schema = Some("   "), autoCreateTables = false)
        .fold(e => fail(s"$e"), v => v)
      try assert(sBlankSchema.activeSlot() == Right(BlueGreenSlot.Blue))
      finally sBlankSchema.close()
    } finally {
      store.close()
    }
  }

  test("Mutation Kill Pack 1 (InvariantValidator): exact I-3/I-4/I-5/I-8/I-9/I-10 boundary & single-condition probes") {
    val cleanUnit = EquipmentUnitRow(
      equipmentId = EqId,
      areaId = AreaIdVal,
      executionState = ReadSideConstants.ExecIdle,
      occupancyPhase = ReadSideConstants.OccAvailable,
      activeAreaBatchId = None,
      taskRunEpoch = 0L,
      transitionEpoch = 0L,
      externalTicketRef = None,
      heartbeatLost = false,
      heartbeatLostReason = None,
      verificationRequired = false,
      verificationReason = None,
      keepAliveAlert = false,
      pendingOutboxCount = 0,
      lastProvenanceAnchor = None
    )
    val cleanArea = EquipmentAreaView(
      areaId = AreaIdVal,
      maxItems = 10L,
      maxBytes = 100L,
      maxBatchItems = 10L,
      maxConcurrentBatches = 4,
      allocatedItems = 10L,
      queuedItems = 10L,
      inFlightItems = 0L,
      usedBytes = 100L,
      queuedBatches = Vector(AreaQueuedBatchRow(PbId1, WoId, LotIdVal, 10L, 100L, Some(OrigLotId))),
      units = Vector(cleanUnit),
      updatedAtMillis = BaseTs,
      lastGlobalSeq = 1L
    )
    // Exact boundary: allocatedItems == maxItems, usedBytes == maxBytes, lastProvenanceAnchor == None -> CLEAN
    assert(InvariantValidator.findFirstBreach(ReadSideProjectionState(areas = Map(AreaIdVal -> cleanArea))) == None)

    // maxItems == 0L with allocatedItems == 0L -> I-3; maxBytes == 0L with usedBytes == 0L -> I-3
    val zeroMaxItems = cleanArea.copy(
      allocatedItems = 0L,
      maxItems = 0L,
      queuedItems = 0L,
      usedBytes = 0L,
      queuedBatches = Vector.empty
    )
    assert(
      InvariantValidator
        .findFirstBreach(ReadSideProjectionState(areas = Map(AreaIdVal -> zeroMaxItems)))
        .map(_.invariantCode) == Some(ReadSideConstants.InvariantI3)
    )
    val zeroMaxBytes = zeroMaxItems.copy(maxItems = 10L, maxBytes = 0L)
    assert(
      InvariantValidator
        .findFirstBreach(ReadSideProjectionState(areas = Map(AreaIdVal -> zeroMaxBytes)))
        .map(_.invariantCode) == Some(ReadSideConstants.InvariantI3)
    )

    // I-4: valid queuedBatch with byteSize == 0L -> CLEAN; itemCount == 0L -> I-4; tracked itemCount == 0L / byteSize < 0 -> I-4
    val zeroByteClean = cleanArea.copy(
      usedBytes = 0L,
      queuedBatches = Vector(AreaQueuedBatchRow(PbId1, WoId, LotIdVal, 10L, 0L, Some(OrigLotId)))
    )
    assert(InvariantValidator.findFirstBreach(ReadSideProjectionState(areas = Map(AreaIdVal -> zeroByteClean))) == None)
    val zeroItemQueued = cleanArea.copy(
      allocatedItems = 0L,
      queuedItems = 0L,
      usedBytes = 0L,
      queuedBatches = Vector(AreaQueuedBatchRow(PbId1, WoId, LotIdVal, 0L, 0L, Some(OrigLotId)))
    )
    assert(
      InvariantValidator
        .findFirstBreach(ReadSideProjectionState(areas = Map(AreaIdVal -> zeroItemQueued)))
        .map(_.invariantCode) == Some(ReadSideConstants.InvariantI4)
    )
    val zeroTrackedArea = cleanArea.copy(
      allocatedItems = 0L,
      queuedItems = 0L,
      usedBytes = 0L,
      inFlightItems = 0L,
      queuedBatches = Vector.empty
    )
    val zeroTrackedBatch = ActiveAreaBatchWitness(0L, 0L, heldForVerification = false, Vector(PbId1))
    assert(
      InvariantValidator
        .findFirstBreach(
          ReadSideProjectionState(
            areas = Map(AreaIdVal -> zeroTrackedArea),
            invariantWitness =
              InvariantWitnessState(activeAreaBatches = Map(AreaIdVal -> Map(EabId -> zeroTrackedBatch)))
          )
        )
        .map(_.invariantCode) == Some(ReadSideConstants.InvariantI4)
    )
    val negByteTrackedBatch = ActiveAreaBatchWitness(5L, -1L, heldForVerification = false, Vector(PbId1))
    assert(
      InvariantValidator
        .findFirstBreach(
          ReadSideProjectionState(
            areas = Map(AreaIdVal -> zeroTrackedArea.copy(allocatedItems = 5L, inFlightItems = 5L)),
            invariantWitness =
              InvariantWitnessState(activeAreaBatches = Map(AreaIdVal -> Map(EabId -> negByteTrackedBatch)))
          )
        )
        .map(_.invariantCode) == Some(ReadSideConstants.InvariantI4)
    )

    // I-5: 0L across all 6 generation maps -> CLEAN; each single negative map -> I-5 independently
    val allZeroGens = ReadSideProjectionState(
      controlPlane = ControlPlaneView.Empty.copy(
        systemGeneration = 0L,
        workOrderGenerations = Map(WoId -> 0L),
        lotGenerations = Map(LotIdVal -> 0L),
        areaGenerations = Map(AreaIdVal -> 0L)
      ),
      invariantWitness = InvariantWitnessState(
        hostStartGenByUnit = Map(EqId -> Map("system" -> 0L)),
        hostAuthGenByUnit = Map(EqId -> Map("system" -> 0L)),
        areaSyncedGenByScope = Map(AreaIdVal -> Map("system" -> 0L))
      )
    )
    assert(InvariantValidator.findFirstBreach(allZeroGens) == None)

    val i5SingleNegCases: Vector[ReadSideProjectionState] = Vector(
      allZeroGens.copy(controlPlane = allZeroGens.controlPlane.copy(workOrderGenerations = Map(WoId -> -1L))),
      allZeroGens.copy(controlPlane = allZeroGens.controlPlane.copy(lotGenerations = Map(LotIdVal -> -1L))),
      allZeroGens.copy(controlPlane = allZeroGens.controlPlane.copy(areaGenerations = Map(AreaIdVal -> -1L))),
      allZeroGens.copy(invariantWitness =
        allZeroGens.invariantWitness
          .copy(hostStartGenByUnit = Map(EqId -> Map("system" -> 1L), EquipmentId("eq-2") -> Map("system" -> -1L)))
      ),
      allZeroGens.copy(invariantWitness =
        allZeroGens.invariantWitness
          .copy(hostAuthGenByUnit = Map(EqId -> Map("system" -> 1L), EquipmentId("eq-2") -> Map("system" -> -1L)))
      ),
      allZeroGens.copy(invariantWitness =
        allZeroGens.invariantWitness.copy(areaSyncedGenByScope =
          Map(AreaIdVal -> Map("system" -> 1L), AreaId("area-2") -> Map("system" -> -1L))
        )
      )
    )
    i5SingleNegCases.foreach { st =>
      assert(InvariantValidator.findFirstBreach(st).map(_.invariantCode) == Some(ReadSideConstants.InvariantI5))
    }

    // I-8: departedAtMillis == enteredAtMillis -> CLEAN
    val eqAnchor = ProvenanceAnchorDto(
      equipmentId = EqId,
      areaId = AreaIdVal,
      equipmentAreaBatchId = EabId,
      enteredAtMillis = BaseTs,
      departedAtMillis = Some(BaseTs)
    )
    val eqDepartArea = cleanArea.copy(units = Vector(cleanUnit.copy(lastProvenanceAnchor = Some(eqAnchor))))
    assert(InvariantValidator.findFirstBreach(ReadSideProjectionState(areas = Map(AreaIdVal -> eqDepartArea))) == None)

    // I-9: two WOs with empty activationKey do NOT collide
    val woEmpty1 = WorkOrderView(
      workOrderId = WoId,
      activationKey = "",
      paramFingerprint = "fp1",
      parentActivationKey = None,
      phase = ReadSideConstants.PhaseActive,
      terminalReceiptRef = None,
      totalRegisteredItems = 0L,
      scannedItems = 0L,
      unscannedItems = 0L,
      dispatchedItems = 0L,
      businessRejectedItems = 0L,
      completedItems = 0L,
      failedItems = 0L,
      uncertainHeldItems = 0L,
      inFlightItems = 0L,
      pendingBreakpointItems = 0L,
      totalRegisteredAmountMinor = 0L,
      scannedAmountMinor = 0L,
      unscannedAmountMinor = 0L,
      dispatchedAmountMinor = 0L,
      businessRejectedAmountMinor = 0L,
      completedAmountMinor = 0L,
      failedAmountMinor = 0L,
      uncertainHeldAmountMinor = 0L,
      inFlightAmountMinor = 0L,
      pendingBreakpointAmountMinor = 0L,
      conwipMaxInFlightItems = 100L,
      conwipMaxInFlightBytes = Some(1000L),
      conwipActiveWipBytes = 0L,
      feederCursorSortKey = "",
      feederCursorEpoch = 0L,
      feederBlockedBy = ReadSideConstants.FeederBlockedNone,
      updatedAtMillis = BaseTs,
      lastGlobalSeq = 1L
    )
    val woEmpty2 = woEmpty1.copy(workOrderId = WorkOrderId("wo-empty-2"))
    assert(
      InvariantValidator.findFirstBreach(
        ReadSideProjectionState(workOrders = Map(WoId -> woEmpty1, woEmpty2.workOrderId -> woEmpty2))
      ) == None
    )

    // I-10: negative branch itemCount/amountMinor & independent termItems vs termAmt mismatch
    val lotBase = LotView(
      workOrderId = WoId,
      originalLotId = OrigLotId,
      lotId = LotIdVal,
      lotPhase = ReadSideConstants.PhaseActive,
      totalItems = 10L,
      totalAmountMinor = 1000L,
      completedItems = 4L,
      failedItems = 0L,
      uncertainItems = 0L,
      inFlightItems = 6L,
      pendingBreakpointItems = 0L,
      completedAmountMinor = 400L,
      failedAmountMinor = 0L,
      uncertainAmountMinor = 0L,
      inFlightAmountMinor = 600L,
      pendingBreakpointAmountMinor = 0L,
      awaitingToken = false,
      activeHolds = Vector.empty,
      activeNodes = Set.empty,
      activeProcessBatches = Vector(
        ProcessBatchRow(
          PbId1,
          NodeA,
          None,
          6L,
          600L,
          ExecTok,
          isDecisionPoint = false,
          countsTowardConservation = true
        )
      ),
      pendingBreakpoints = Vector.empty,
      historySummary = Map.empty,
      updatedAtMillis = BaseTs,
      lastGlobalSeq = 1L
    )
    val brLive = BranchView(
      WoId,
      OrigLotId,
      BranchId("br-live"),
      ExecTok,
      None,
      None,
      NodeA,
      ReadSideConstants.BranchStatusActive,
      6L,
      600L,
      countsTowardConservation = true,
      BaseTs
    )
    val brTerm = BranchView(
      WoId,
      OrigLotId,
      BranchId("br-term"),
      ExecTok,
      None,
      None,
      NodeA,
      ReadSideConstants.BranchStatusCompleted,
      4L,
      400L,
      countsTowardConservation = true,
      BaseTs
    )
    val stLotOk = ReadSideProjectionState(
      lots = Map(OrigLotId -> lotBase),
      branches = Map(brLive.branchId -> brLive, brTerm.branchId -> brTerm)
    )
    assert(InvariantValidator.findFirstBreach(stLotOk) == None)
    assert(
      InvariantValidator
        .findFirstBreach(
          stLotOk.copy(branches =
            Map(brLive.branchId -> brLive, brTerm.branchId -> brTerm.copy(itemCount = -1L, amountMinor = 400L))
          )
        )
        .map(_.invariantCode) == Some(ReadSideConstants.InvariantI10)
    )
    assert(
      InvariantValidator
        .findFirstBreach(
          stLotOk.copy(branches =
            Map(brLive.branchId -> brLive, brTerm.branchId -> brTerm.copy(itemCount = 4L, amountMinor = -1L))
          )
        )
        .map(_.invariantCode) == Some(ReadSideConstants.InvariantI10)
    )
    assert(
      InvariantValidator
        .findFirstBreach(
          stLotOk.copy(branches =
            Map(
              brLive.branchId -> brLive.copy(itemCount = 7L),
              brTerm.branchId -> brTerm.copy(itemCount = 3L)
            )
          )
        )
        .map(_.invariantCode) == Some(ReadSideConstants.InvariantI10)
    )
    assert(
      InvariantValidator
        .findFirstBreach(
          stLotOk.copy(branches =
            Map(
              brLive.branchId -> brLive.copy(amountMinor = 700L),
              brTerm.branchId -> brTerm.copy(amountMinor = 300L)
            )
          )
        )
        .map(_.invariantCode) == Some(ReadSideConstants.InvariantI10)
    )
  }

  test(
    "Mutation Kill Pack 2 (WorkOrderReadSideFolder): zero bounds, feeder perturbation, conflicts, tombstones & CONWIP deltas"
  ) {
    val zeroLimit = WorkOrderConwipLimit.create(1L, Some(1L)).fold(e => fail(s"$e"), v => v)
    val woZeroEnv = JournalEnvelopeAdapter.fromWorkOrderEvent(
      1L,
      s"wo-${WoId.value}",
      1L,
      WoId,
      WorkOrderEvent.WorkOrderActivated(
        ActivationKey("ak-zero"),
        WoId,
        "fp-zero",
        None,
        zeroLimit,
        Some(0L),
        Some(0L),
        BaseTs + 1L
      )
    )
    val sZero = foldOk(ReadSideProjectionState(), woZeroEnv)
    assert(InvariantValidator.findFirstBreach(sZero) == None)

    // FeederCursorAdvanced(NotAccepted): single-field non-zero itemCount / amountMinor / byteSize each rejected
    val feederNotAccBad: Vector[(Long, Long, Long)] = Vector((1L, 0L, 0L), (0L, 1L, 0L), (0L, 0L, 1L))
    feederNotAccBad.foreach { case (ic, am, bs) =>
      foldExpectReject(
        sZero,
        JournalEnvelopeAdapter.fromWorkOrderEvent(
          2L,
          s"wo-${WoId.value}",
          2L,
          WoId,
          WorkOrderEvent.FeederCursorAdvanced(
            ReadSideConstants.OutcomeNotAccepted,
            FeederBlockedBy.None,
            FeederCursor("k1", 1L),
            None,
            None,
            ic,
            am,
            bs,
            None,
            BaseTs + 2L
          )
        ),
        ReadSideRejectCodes.InvalidPayloadJson
      )
    }

    // WorkOrderConwipUpdated: exact positive delta addition on uncertain & breakpoint items/amountMinor
    val sConwip = foldOk(
      sZero,
      JournalEnvelopeAdapter.fromWorkOrderEvent(
        2L,
        s"wo-${WoId.value}",
        2L,
        WoId,
        WorkOrderEvent.WorkOrderConwipUpdated(
          deltaInFlightItems = 0L,
          deltaUncertainHeldItems = 3L,
          deltaPendingBreakpointItems = 4L,
          deltaCompletedItems = 0L,
          deltaFailedItems = 0L,
          deltaInFlightAmountMinor = 0L,
          deltaUncertainHeldAmountMinor = 300L,
          deltaPendingBreakpointAmountMinor = 400L,
          deltaCompletedAmountMinor = 0L,
          deltaFailedAmountMinor = 0L,
          deltaActiveWipBytes = 70L,
          nextFeederBlockedBy = FeederBlockedBy.None,
          atMillis = BaseTs + 2L
        )
      )
    )
    assert(sConwip.workOrders(WoId).uncertainHeldItems == 3L)
    assert(sConwip.workOrders(WoId).pendingBreakpointItems == 4L)
    assert(sConwip.workOrders(WoId).uncertainHeldAmountMinor == 300L)
    assert(sConwip.workOrders(WoId).pendingBreakpointAmountMinor == 400L)

    // Conflict matrix: fingerprint-only conflict, activationKey-only conflict, other-WO same key
    val sFpConflict = foldOk(
      sZero,
      JournalEnvelopeAdapter.fromWorkOrderEvent(
        2L,
        s"wo-${WoId.value}",
        2L,
        WoId,
        WorkOrderEvent.WorkOrderActivated(
          ActivationKey("ak-zero"),
          WoId,
          "fp-DIFFERENT",
          None,
          zeroLimit,
          Some(0L),
          Some(0L),
          BaseTs + 2L
        )
      )
    )
    assert(InvariantValidator.findFirstBreach(sFpConflict).map(_.invariantCode) == Some(ReadSideConstants.InvariantI9))

    val sKeyConflict = foldOk(
      sZero,
      JournalEnvelopeAdapter.fromWorkOrderEvent(
        2L,
        s"wo-${WoId.value}",
        2L,
        WoId,
        WorkOrderEvent.WorkOrderActivated(
          ActivationKey("ak-DIFFERENT"),
          WoId,
          "fp-zero",
          None,
          zeroLimit,
          Some(0L),
          Some(0L),
          BaseTs + 2L
        )
      )
    )
    assert(InvariantValidator.findFirstBreach(sKeyConflict).map(_.invariantCode) == Some(ReadSideConstants.InvariantI9))

    val wo2 = WorkOrderId("wo-harden-2")
    val sOtherSameKey = foldOk(
      sZero,
      JournalEnvelopeAdapter.fromWorkOrderEvent(
        2L,
        s"wo-${wo2.value}",
        1L,
        wo2,
        WorkOrderEvent.WorkOrderActivated(
          ActivationKey("ak-zero"),
          wo2,
          "fp-2",
          None,
          zeroLimit,
          Some(0L),
          Some(0L),
          BaseTs + 2L
        )
      )
    )
    assert(
      InvariantValidator.findFirstBreach(sOtherSameKey).map(_.invariantCode) == Some(ReadSideConstants.InvariantI9)
    )

    // PhaseChanged -> Completed records terminalWorkOrderIds; terminal -> Active trips I-9
    val sCompleted = foldOk(
      sZero,
      JournalEnvelopeAdapter.fromWorkOrderEvent(
        2L,
        s"wo-${WoId.value}",
        2L,
        WoId,
        WorkOrderEvent.WorkOrderPhaseChanged(WorkOrderPhase.Terminal("rcpt-done", BaseTs + 2L), BaseTs + 2L)
      )
    )
    assert(sCompleted.invariantWitness.terminalWorkOrderIds.contains(WoId.value))
    val sBackToActive = foldOk(
      sCompleted,
      JournalEnvelopeAdapter.fromWorkOrderEvent(
        3L,
        s"wo-${WoId.value}",
        3L,
        WoId,
        WorkOrderEvent.WorkOrderPhaseChanged(WorkOrderPhase.Active("reopen"), BaseTs + 3L)
      )
    )
    assert(
      InvariantValidator.findFirstBreach(sBackToActive).map(_.invariantCode) == Some(ReadSideConstants.InvariantI9)
    )

    val sTombNonEmpty = foldOk(
      sZero,
      JournalEnvelopeAdapter.fromWorkOrderEvent(
        2L,
        s"wo-${WoId.value}",
        2L,
        WoId,
        WorkOrderEvent.WorkOrderTombstoned(
          ActivationTombstone(ActivationKey("ak-zero"), WoId, "fp-zero", "rcpt-final", BaseTs + 2L),
          BaseTs + 2L
        )
      )
    )
    assert(sTombNonEmpty.workOrders(WoId).terminalReceiptRef == Some("rcpt-final"))
    assert(sTombNonEmpty.invariantWitness.terminalWorkOrderIds.contains(WoId.value))

    val sTombEmptyRef = foldOk(
      sZero.copy(workOrders =
        sZero.workOrders.updated(WoId, sZero.workOrders(WoId).copy(terminalReceiptRef = Some("rcpt-prev")))
      ),
      JournalEnvelopeAdapter.fromWorkOrderEvent(
        2L,
        s"wo-${WoId.value}",
        2L,
        WoId,
        WorkOrderEvent.WorkOrderTombstoned(
          ActivationTombstone(ActivationKey("ak-zero"), WoId, "fp-zero", "", BaseTs + 2L),
          BaseTs + 2L
        )
      )
    )
    assert(sTombEmptyRef.workOrders(WoId).terminalReceiptRef == Some("rcpt-prev"))
  }

  test(
    "Mutation Kill Pack 3 (HostReadSideFolder & HostCompletionReadSideFolder): exact flags, timestamps & epoch boundaries"
  ) {
    val sSeed = ReadSideFold.seedAreaCapacity(ReadSideProjectionState(), AreaIdVal, DefaultCap, BaseTs)

    // PassivationRecorded on unseen unit -> clean (None => false) & keptAlive propagates
    val sPassNew = foldOk(
      sSeed,
      JournalEnvelopeAdapter.fromEquipmentHostEvent(
        1L,
        s"host-${EqId.value}",
        1L,
        AreaIdVal,
        EqId,
        WoId.value,
        EquipmentHostEvent.PassivationRecorded(
          EqId,
          AreaIdVal,
          RejectDisposition.Harmless,
          "PASSIVATED",
          keptAlive = true,
          atMillis = BaseTs + 1L
        )
      )
    )
    assert(InvariantValidator.findFirstBreach(sPassNew) == None)
    assert(sPassNew.areas(AreaIdVal).units.find(_.equipmentId == EqId).map(_.keepAliveAlert) == Some(true))

    // HostAuthoritativeGenerationUpdated: equal gen == prev -> clean; lower gen -> I-5
    val sAuth1 = foldOk(
      sSeed,
      JournalEnvelopeAdapter.fromEquipmentHostEvent(
        1L,
        s"host-${EqId.value}",
        1L,
        AreaIdVal,
        EqId,
        WoId.value,
        EquipmentHostEvent.HostAuthoritativeGenerationUpdated(RotationScope.SystemScope, 2L, BaseTs + 1L)
      )
    )
    val sAuthEq = foldOk(
      sAuth1,
      JournalEnvelopeAdapter.fromEquipmentHostEvent(
        2L,
        s"host-${EqId.value}",
        2L,
        AreaIdVal,
        EqId,
        WoId.value,
        EquipmentHostEvent.HostAuthoritativeGenerationUpdated(RotationScope.SystemScope, 2L, BaseTs + 2L)
      )
    )
    assert(InvariantValidator.findFirstBreach(sAuthEq) == None)
    val sAuthDown = foldOk(
      sAuthEq,
      JournalEnvelopeAdapter.fromEquipmentHostEvent(
        3L,
        s"host-${EqId.value}",
        3L,
        AreaIdVal,
        EqId,
        WoId.value,
        EquipmentHostEvent.HostAuthoritativeGenerationUpdated(RotationScope.SystemScope, 1L, BaseTs + 3L)
      )
    )
    assert(InvariantValidator.findFirstBreach(sAuthDown).map(_.invariantCode) == Some(ReadSideConstants.InvariantI5))

    // PrepareRequested: exact false flags, equal timestamp boundaries on Completed/Departed/PostCond
    val prep1 = JournalEnvelopeAdapter.fromEquipmentHostEvent(
      1L,
      s"host-${EqId.value}",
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
        PbId1,
        NodeA,
        1L,
        0L,
        TokenGenerations(1L, 1L, 1L, 1L),
        SamplePayload,
        BaseTs + 10L
      )
    )
    val sPrep = foldOk(sSeed, prep1)
    val uPrep = sPrep.areas(AreaIdVal).units.find(_.equipmentId == EqId).getOrElse(fail("unit missing"))
    assert(!uPrep.heartbeatLost && !uPrep.verificationRequired && !uPrep.keepAliveAlert)
    assert(InvariantValidator.findFirstBreach(sPrep) == None)

    // StartRequested with equal transitionEpoch == 0L -> clean
    val sStartReq = foldOk(
      sPrep,
      JournalEnvelopeAdapter.fromEquipmentHostEvent(
        2L,
        s"host-${EqId.value}",
        2L,
        AreaIdVal,
        EqId,
        WoId.value,
        EquipmentHostEvent.StartRequested(EabId, 1L, 0L, BaseTs + 10L)
      )
    )
    assert(InvariantValidator.findFirstBreach(sStartReq) == None)

    // Equal timestamps: completedAt == enteredAt, departedAt == enteredAt, postCondAt == departedAt -> ALL CLEAN
    val fb = HostFeedbackEnvelope(
      FeedbackId("fb-eq-ts"),
      EqId,
      AreaIdVal,
      EabId,
      PbId1,
      WoId,
      LotIdVal,
      NodeA,
      1L,
      HostCompletionKind.TerminalReport,
      None,
      None,
      BaseTs + 10L
    )
    val sCompEq = foldOk(
      sStartReq,
      JournalEnvelopeAdapter.fromEquipmentHostEvent(
        3L,
        s"host-${EqId.value}",
        3L,
        AreaIdVal,
        EqId,
        WoId.value,
        EquipmentHostEvent.ProcessingCompletedRecorded(EqId, AreaIdVal, EabId, 1L, 0L, fb, BaseTs + 10L)
      )
    )
    val sDepEq = foldOk(
      sCompEq,
      JournalEnvelopeAdapter.fromEquipmentHostEvent(
        4L,
        s"host-${EqId.value}",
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
          BaseTs + 10L
        )
      )
    )
    val sPostEq = foldOk(
      sDepEq,
      JournalEnvelopeAdapter.fromEquipmentHostEvent(
        5L,
        s"host-${EqId.value}",
        5L,
        AreaIdVal,
        EqId,
        WoId.value,
        EquipmentHostEvent.PostConditioningCompletedRecorded(EqId, AreaIdVal, EabId, 1L, BaseTs + 10L)
      )
    )
    assert(InvariantValidator.findFirstBreach(sPostEq) == None)

    // Re-prepare with same taskRunEpoch == 1L -> I-8 (<= vs <)
    val sSameEpoch = foldOk(
      sPostEq,
      JournalEnvelopeAdapter.fromEquipmentHostEvent(
        6L,
        s"host-${EqId.value}",
        6L,
        AreaIdVal,
        EqId,
        WoId.value,
        EquipmentHostEvent.PrepareRequested(
          EqId,
          AreaIdVal,
          EquipmentAreaBatchId("eab-2"),
          WoId,
          LotIdVal,
          PbId2,
          NodeA,
          1L,
          0L,
          TokenGenerations(1L, 1L, 1L, 1L),
          SamplePayload,
          BaseTs + 20L
        )
      )
    )
    assert(InvariantValidator.findFirstBreach(sSameEpoch).map(_.invariantCode) == Some(ReadSideConstants.InvariantI8))

    // PrepareRejected(HoldForVerification), StartFailed, GracefulStopFailed, AbortFailed, TransitionTimedOut -> exact flags
    val sPrepRej = foldOk(
      sPrep,
      JournalEnvelopeAdapter.fromEquipmentHostEvent(
        2L,
        s"host-${EqId.value}",
        2L,
        AreaIdVal,
        EqId,
        WoId.value,
        EquipmentHostEvent.PrepareRejected(
          EabId,
          1L,
          0L,
          RejectCode(RejectDisposition.Harmless, "PREP_HOLD"),
          PrepareFailureDisposition.HoldForVerification,
          BaseTs + 11L
        )
      )
    )
    assert(sPrepRej.areas(AreaIdVal).units.find(_.equipmentId == EqId).map(_.verificationRequired) == Some(true))
    // PassivationRecorded while Idle + Occupied -> I-8
    val sPassOcc = foldOk(
      sPrepRej,
      JournalEnvelopeAdapter.fromEquipmentHostEvent(
        3L,
        s"host-${EqId.value}",
        3L,
        AreaIdVal,
        EqId,
        WoId.value,
        EquipmentHostEvent.PassivationRecorded(
          EqId,
          AreaIdVal,
          RejectDisposition.Harmless,
          "PASSIVATED",
          keptAlive = false,
          atMillis = BaseTs + 12L
        )
      )
    )
    assert(InvariantValidator.findFirstBreach(sPassOcc).map(_.invariantCode) == Some(ReadSideConstants.InvariantI8))
    // VerificationResolved with outboxEntry = Some(...) increments pendingOutboxCount (+1)
    val sVerifOutbox = foldOk(
      sPrepRej,
      JournalEnvelopeAdapter.fromEquipmentHostEvent(
        3L,
        s"host-${EqId.value}",
        3L,
        AreaIdVal,
        EqId,
        WoId.value,
        EquipmentHostEvent.VerificationResolved(
          EqId,
          AreaIdVal,
          EabId,
          1L,
          0L,
          VerificationResolution.ConfirmedStoppedAwaitingUnload,
          "op-v",
          "verified-stopped",
          BaseTs + 12L,
          Some(fb)
        )
      )
    )
    assert(sVerifOutbox.areas(AreaIdVal).units.find(_.equipmentId == EqId).map(_.pendingOutboxCount) == Some(1))
    assert(!sVerifOutbox.invariantWitness.hostCompletedAtByUnit.contains(EqId))

    val sStartFail = foldOk(
      sStartReq,
      JournalEnvelopeAdapter.fromEquipmentHostEvent(
        3L,
        s"host-${EqId.value}",
        3L,
        AreaIdVal,
        EqId,
        WoId.value,
        EquipmentHostEvent.StartFailed(
          EabId,
          1L,
          0L,
          RejectCode(RejectDisposition.Harmless, "START_FAIL"),
          fb,
          BaseTs + 11L
        )
      )
    )
    val uSf = sStartFail.areas(AreaIdVal).units.find(_.equipmentId == EqId).getOrElse(fail("unit missing"))
    assert(uSf.verificationRequired && !uSf.keepAliveAlert)

    val sGsf = foldOk(
      sStartReq,
      JournalEnvelopeAdapter.fromEquipmentHostEvent(
        3L,
        s"host-${EqId.value}",
        3L,
        AreaIdVal,
        EqId,
        WoId.value,
        EquipmentHostEvent.GracefulStopFailed(
          EabId,
          1L,
          0L,
          RejectCode(RejectDisposition.Harmless, "GS_FAIL"),
          enterVerification = true,
          BaseTs + 11L
        )
      )
    )
    val uGsf = sGsf.areas(AreaIdVal).units.find(_.equipmentId == EqId).getOrElse(fail("unit missing"))
    assert(uGsf.verificationRequired && uGsf.keepAliveAlert)

    val sAf = foldOk(
      sStartReq,
      JournalEnvelopeAdapter.fromEquipmentHostEvent(
        3L,
        s"host-${EqId.value}",
        3L,
        AreaIdVal,
        EqId,
        WoId.value,
        EquipmentHostEvent.AbortFailed(
          EabId,
          1L,
          0L,
          RejectCode(RejectDisposition.DangerousKeepAlive, "AB_FAIL"),
          BaseTs + 11L
        )
      )
    )
    val uAf = sAf.areas(AreaIdVal).units.find(_.equipmentId == EqId).getOrElse(fail("unit missing"))
    assert(uAf.verificationRequired && uAf.keepAliveAlert)

    val sTto = foldOk(
      sStartReq,
      JournalEnvelopeAdapter.fromEquipmentHostEvent(
        3L,
        s"host-${EqId.value}",
        3L,
        AreaIdVal,
        EqId,
        WoId.value,
        EquipmentHostEvent.TransitionTimedOutRecorded(
          EqId,
          AreaIdVal,
          EabId,
          1L,
          1L,
          EquipmentState.Starting,
          "timeout",
          BaseTs + 11L
        )
      )
    )
    val uTto = sTto.areas(AreaIdVal).units.find(_.equipmentId == EqId).getOrElse(fail("unit missing"))
    assert(uTto.verificationRequired && uTto.keepAliveAlert)
  }

  test(
    "Mutation Kill Pack 4 (AreaReadSideValidator & LotTopologyReadSideFolder): zero bounds, partial matches & topology edges"
  ) {
    val sSeed = ReadSideFold.seedAreaCapacity(ReadSideProjectionState(), AreaIdVal, DefaultCap, BaseTs)

    // AreaBatchRegistered with amountMinor == 0L, byteSize == 0L -> CLEAN (< vs <=)
    val sReg0 = foldOk(
      sSeed,
      JournalEnvelopeAdapter.fromEquipmentManagerEvent(
        1L,
        s"area-${AreaIdVal.value}",
        1L,
        AreaIdVal,
        WoId.value,
        EquipmentManagerEvent.AreaBatchRegistered(
          ManagerQueuedEntry(PbId1, WoId, LotIdVal, OrigLotId, 5L, 0L, 0L, GroupKey("g0"), BaseTs + 1L)
        )
      )
    )
    assert(InvariantValidator.findFirstBreach(sReg0) == None)

    // AreaGroupingLoaded with 1 present + 1 missing processBatchId -> REJECT (.forall vs .exists)
    foldExpectReject(
      sReg0,
      JournalEnvelopeAdapter.fromEquipmentManagerEvent(
        2L,
        s"area-${AreaIdVal.value}",
        2L,
        AreaIdVal,
        WoId.value,
        EquipmentManagerEvent.AreaGroupingLoaded(
          EabId,
          Vector(PbId1, PbId2),
          Vector(WoId),
          Vector(LotIdVal),
          GroupKey("g0"),
          5L,
          0L,
          Some(EqId),
          BaseTs + 2L
        )
      ),
      ReadSideRejectCodes.ProjectionTargetEntryNotFound
    )

    // Valid GroupingLoaded with 0 bytes -> CLEAN; then release with mismatched byteSize (matching itemCount) -> REJECT (&& vs ||)
    val sGrp0 = foldOk(
      sReg0,
      JournalEnvelopeAdapter.fromEquipmentManagerEvent(
        2L,
        s"area-${AreaIdVal.value}",
        2L,
        AreaIdVal,
        WoId.value,
        EquipmentManagerEvent.AreaGroupingLoaded(
          EabId,
          Vector(PbId1),
          Vector(WoId),
          Vector(LotIdVal),
          GroupKey("g0"),
          5L,
          0L,
          Some(EqId),
          BaseTs + 2L
        )
      )
    )
    foldExpectReject(
      sGrp0,
      JournalEnvelopeAdapter.fromEquipmentManagerEvent(
        3L,
        s"area-${AreaIdVal.value}",
        3L,
        AreaIdVal,
        WoId.value,
        EquipmentManagerEvent.AreaCapacityReleased(EabId, 5L, 99L, reconciledUnstarted = false, BaseTs + 3L)
      ),
      ReadSideRejectCodes.ProjectionStoredFlagConflict
    )

    // Register a second batch pb2 + load eab2 so area has 2 active batches; pull pb1 (present in ONLY 1 of 2 batches -> kills .exists -> .forall)
    val sTwoActive = Vector(
      JournalEnvelopeAdapter.fromEquipmentManagerEvent(
        3L,
        s"area-${AreaIdVal.value}",
        3L,
        AreaIdVal,
        WoId.value,
        EquipmentManagerEvent.AreaBatchRegistered(
          ManagerQueuedEntry(PbId2, WoId, LotIdVal, OrigLotId, 4L, 0L, 0L, GroupKey("g0"), BaseTs + 3L)
        )
      ),
      JournalEnvelopeAdapter.fromEquipmentManagerEvent(
        4L,
        s"area-${AreaIdVal.value}",
        4L,
        AreaIdVal,
        WoId.value,
        EquipmentManagerEvent.AreaGroupingLoaded(
          EquipmentAreaBatchId("eab-2"),
          Vector(PbId2),
          Vector(WoId),
          Vector(LotIdVal),
          GroupKey("g0"),
          4L,
          0L,
          Some(EqId),
          BaseTs + 4L
        )
      )
    ).foldLeft(sGrp0)((acc, e) => foldOk(acc, e))
    // Duplicate AreaBatchRegistered(PbId1) when area has 2 active batches (only 1 contains PbId1) -> REJECT (.exists vs .forall)
    foldExpectReject(
      sTwoActive,
      JournalEnvelopeAdapter.fromEquipmentManagerEvent(
        5L,
        s"area-${AreaIdVal.value}",
        5L,
        AreaIdVal,
        WoId.value,
        EquipmentManagerEvent.AreaBatchRegistered(
          ManagerQueuedEntry(PbId1, WoId, LotIdVal, OrigLotId, 5L, 0L, 0L, GroupKey("g0"), BaseTs + 5L)
        )
      ),
      ReadSideRejectCodes.ProjectionDuplicateEntry
    )
    // AreaBatchPulled on queued PbId1 with 0 bytes -> CLEAN (< vs <=)
    val sPulled = foldOk(
      sReg0,
      JournalEnvelopeAdapter.fromEquipmentManagerEvent(
        2L,
        s"area-${AreaIdVal.value}",
        2L,
        AreaIdVal,
        WoId.value,
        EquipmentManagerEvent.AreaBatchPulled(
          EquipmentAreaBatchId("eab-pull"),
          PbId1,
          WoId,
          LotIdVal,
          5L,
          0L,
          Some(EqId),
          BaseTs + 2L
        )
      )
    )
    assert(sPulled.areas(AreaIdVal).allocatedItems == 5L)

    // AreaPrepareFailedAccounted with zero bytes (ReleaseAndReturnSameStep & HoldForVerification) -> CLEAN (< vs <=)
    val sRelRet = foldOk(
      sGrp0,
      JournalEnvelopeAdapter.fromEquipmentManagerEvent(
        3L,
        s"area-${AreaIdVal.value}",
        3L,
        AreaIdVal,
        WoId.value,
        EquipmentManagerEvent.AreaPrepareFailedAccounted(
          EabId,
          CoreRejectCodes.harmless("PREP_RET"),
          PrepareFailureAction.ReleaseAndReturnSameStep(5L, 0L, Vector(PbId1)),
          BaseTs + 3L
        )
      )
    )
    assert(sRelRet.areas(AreaIdVal).allocatedItems == 0L)
    val sHoldVerif0 = foldOk(
      sGrp0,
      JournalEnvelopeAdapter.fromEquipmentManagerEvent(
        3L,
        s"area-${AreaIdVal.value}",
        3L,
        AreaIdVal,
        WoId.value,
        EquipmentManagerEvent.AreaPrepareFailedAccounted(
          EabId,
          RejectCode(RejectDisposition.Harmless, "PREP_HOLD"),
          PrepareFailureAction.HoldForVerification(EabId, 5L, 0L),
          BaseTs + 3L
        )
      )
    )
    assert(sHoldVerif0.areas(AreaIdVal).allocatedItems == 5L)

    // AreaBatchUnregistered with 0 bytes -> CLEAN; AreaCapacityReleased with 0 bytes -> CLEAN
    val sUnreg0 = foldOk(
      sReg0,
      JournalEnvelopeAdapter.fromEquipmentManagerEvent(
        2L,
        s"area-${AreaIdVal.value}",
        2L,
        AreaIdVal,
        WoId.value,
        EquipmentManagerEvent.AreaBatchUnregistered(PbId1, 5L, 0L, BaseTs + 2L)
      )
    )
    assert(sUnreg0.areas(AreaIdVal).allocatedItems == 0L)
    val sCapRel0 = foldOk(
      sGrp0,
      JournalEnvelopeAdapter.fromEquipmentManagerEvent(
        3L,
        s"area-${AreaIdVal.value}",
        3L,
        AreaIdVal,
        WoId.value,
        EquipmentManagerEvent.AreaCapacityReleased(EabId, 5L, 0L, reconciledUnstarted = false, BaseTs + 3L)
      )
    )
    assert(sCapRel0.areas(AreaIdVal).allocatedItems == 0L)

    // LotTopologyReadSideFolder: exact countsTowardConservation on Split/Join/Rework, terminalLotIds on closesLotTerminal
    val sLot0 = Vector(baseWoActivated(1L), baseLotInitialized(2L)).foldLeft(ReadSideProjectionState())((acc, e) =>
      foldOk(acc, e)
    )
    val sSplitConserved = foldOk(
      sLot0,
      JournalEnvelopeAdapter.fromLotEvent(
        3L,
        s"lot-${OrigLotId.value}",
        2L,
        WoId,
        OrigLotId,
        LotEvent.LotSplit(
          BranchId("br-root-c"),
          Vector(BranchId("br-c1"), BranchId("br-c2")),
          ForkId("fk-c1"),
          100L,
          10000L,
          countsTowardConservation = true,
          addedBranches = 2L,
          occurredAtMillis = BaseTs + 3L
        )
      )
    )
    assert(sSplitConserved.splitMergeEdges.last.countsTowardConservation)

    val sSideSplit = foldOk(
      sSplitConserved,
      JournalEnvelopeAdapter.fromLotEvent(
        4L,
        s"lot-${OrigLotId.value}",
        3L,
        WoId,
        OrigLotId,
        LotEvent.LotSplit(
          BranchId("br-c1"),
          Vector(BranchId("br-side-1")),
          ForkId("fk-side"),
          50L,
          5000L,
          countsTowardConservation = false,
          addedBranches = 1L,
          occurredAtMillis = BaseTs + 4L
        )
      )
    )
    assert(!sSideSplit.splitMergeEdges.last.countsTowardConservation)

    val sRework = foldOk(
      sSideSplit,
      JournalEnvelopeAdapter.fromLotEvent(
        5L,
        s"lot-${OrigLotId.value}",
        4L,
        WoId,
        OrigLotId,
        LotEvent.LotReworkLooped(
          NodeB,
          NodeA,
          1,
          50L,
          5000L,
          BaseTs + 5L
        )
      )
    )
    assert(sRework.splitMergeEdges.last.countsTowardConservation)
    assert(sRework.splitMergeEdges.last.workOrderId == WoId)

    val sJoinedTerm = foldOk(
      sRework,
      JournalEnvelopeAdapter.fromLotEvent(
        6L,
        s"lot-${OrigLotId.value}",
        5L,
        WoId,
        OrigLotId,
        LotEvent.LotJoined(
          Vector(BranchId("br-c1"), BranchId("br-c2")),
          BranchId("br-joined-term"),
          100L,
          10000L,
          closesLotTerminal = true,
          joinedAtMillis = BaseTs + 6L
        )
      )
    )
    assert(sJoinedTerm.splitMergeEdges.last.countsTowardConservation)
    assert(sJoinedTerm.invariantWitness.terminalLotIds.contains(OrigLotId.value))
  }

  test(
    "Mutation Kill Pack 5 (ControlPlaneReadSideFolder & LotBranchReadSideHelper): exact remainder split, mixed join status & CP barrier mismatches"
  ) {
    // 1. Odd LotSplit remainder distribution (7 items / 701 minor across 2 children -> 4/351 + 3/350)
    val sLotOdd = Vector(
      JournalEnvelopeAdapter.fromWorkOrderEvent(
        1L,
        s"wo-${WoId.value}",
        1L,
        WoId,
        WorkOrderEvent.WorkOrderActivated(
          ActivationKey("ak-odd"),
          WoId,
          "fp-odd",
          None,
          DefaultConwip,
          Some(7L),
          Some(701L),
          BaseTs + 1L
        )
      ),
      JournalEnvelopeAdapter.fromLotEvent(
        2L,
        s"lot-${OrigLotId.value}",
        1L,
        WoId,
        OrigLotId,
        LotEvent.LotInitialized(
          OrigLotId,
          LotIdVal,
          WoId,
          7L,
          701L,
          NodeA,
          ExecTok,
          SampleToken,
          65536L,
          64,
          BaseTs + 2L
        )
      ),
      JournalEnvelopeAdapter.fromLotEvent(
        3L,
        s"lot-${OrigLotId.value}",
        2L,
        WoId,
        OrigLotId,
        LotEvent.LotSplit(
          BranchId("br-odd-root"),
          Vector(BranchId("br-odd-1"), BranchId("br-odd-2")),
          ForkId("fk-odd"),
          7L,
          701L,
          countsTowardConservation = true,
          addedBranches = 2L,
          occurredAtMillis = BaseTs + 3L
        )
      )
    ).foldLeft(ReadSideProjectionState())((acc, e) => foldOk(acc, e))
    assert(sLotOdd.branches(BranchId("br-odd-1")).itemCount == 4L)
    assert(sLotOdd.branches(BranchId("br-odd-1")).amountMinor == 351L)
    assert(sLotOdd.branches(BranchId("br-odd-2")).itemCount == 3L)
    assert(sLotOdd.branches(BranchId("br-odd-2")).amountMinor == 350L)

    // Join 2 active branches (hasTerm == false) -> target stays Active
    val sJoinActive = foldOk(
      sLotOdd,
      JournalEnvelopeAdapter.fromLotEvent(
        4L,
        s"lot-${OrigLotId.value}",
        3L,
        WoId,
        OrigLotId,
        LotEvent.LotJoined(
          Vector(BranchId("br-odd-1"), BranchId("br-odd-2")),
          BranchId("br-odd-joined"),
          7L,
          701L,
          closesLotTerminal = false,
          joinedAtMillis = BaseTs + 4L
        )
      )
    )
    assert(sJoinActive.branches(BranchId("br-odd-joined")).status == ReadSideConstants.BranchStatusActive)
    assert(sJoinActive.branches.size == 1)

    // Mixed terminal sources (1 Failed + 1 Completed) joined -> Completed (not Failed, kills .forall -> .exists)
    val sMixedTerm = sLotOdd.copy(branches =
      sLotOdd.branches
        .updated(
          BranchId("br-odd-1"),
          sLotOdd.branches(BranchId("br-odd-1")).copy(status = ReadSideConstants.BranchStatusFailed)
        )
        .updated(
          BranchId("br-odd-2"),
          sLotOdd.branches(BranchId("br-odd-2")).copy(status = ReadSideConstants.BranchStatusCompleted)
        )
    )
    val sJoinMixed = foldOk(
      sMixedTerm,
      JournalEnvelopeAdapter.fromLotEvent(
        4L,
        s"lot-${OrigLotId.value}",
        3L,
        WoId,
        OrigLotId,
        LotEvent.LotJoined(
          Vector(BranchId("br-odd-1"), BranchId("br-odd-2")),
          BranchId("br-odd-mixed"),
          7L,
          701L,
          closesLotTerminal = false,
          joinedAtMillis = BaseTs + 4L
        )
      )
    )
    assert(sJoinMixed.branches(BranchId("br-odd-mixed")).status == ReadSideConstants.BranchStatusCompleted)

    // 2. ControlPlaneReadSideFolder barrier mismatches & equal-generation edge checks
    val area1 = AreaId("area-cp-mk5-1")
    val area2 = AreaId("area-cp-mk5-2")
    val sCpActive = foldOk(
      ReadSideProjectionState(),
      JournalEnvelopeAdapter.fromControlPlaneEvent(
        1L,
        "cp-mk5",
        1L,
        CpId,
        ControlPlaneEvent.RotationInitiated(
          RotationScope.SystemScope,
          2L,
          Set(area1, area2),
          BaseTs + 60000L,
          "op-1",
          "init-2",
          BaseTs + 1L
        )
      )
    )
    // StuckMarked with matching scope + wrong targetGeneration -> I-5
    val sStuckBadGen = foldOk(
      sCpActive,
      JournalEnvelopeAdapter.fromControlPlaneEvent(
        2L,
        "cp-mk5",
        2L,
        CpId,
        ControlPlaneEvent.RotationStuckMarked(RotationScope.SystemScope, 99L, Set(area1, area2), BaseTs + 2L)
      )
    )
    assert(InvariantValidator.findFirstBreach(sStuckBadGen).map(_.invariantCode) == Some(ReadSideConstants.InvariantI5))

    // Escalated with matching scope + wrong targetGeneration -> I-5
    val sEscBadGen = foldOk(
      sCpActive,
      JournalEnvelopeAdapter.fromControlPlaneEvent(
        2L,
        "cp-mk5",
        2L,
        CpId,
        ControlPlaneEvent.RotationEscalated(RotationScope.SystemScope, 99L, Set(area1, area2), BaseTs + 2L)
      )
    )
    assert(InvariantValidator.findFirstBreach(sEscBadGen).map(_.invariantCode) == Some(ReadSideConstants.InvariantI5))

    // Superseded with equal newTargetGeneration == previousTargetGeneration (2L -> 2L) -> I-5
    val sSupEq = foldOk(
      sCpActive,
      JournalEnvelopeAdapter.fromControlPlaneEvent(
        2L,
        "cp-mk5",
        2L,
        CpId,
        ControlPlaneEvent.RotationSuperseded(
          RotationScope.SystemScope,
          2L,
          RotationScope.SystemScope,
          2L,
          Set(area1, area2),
          "op-1",
          "same-gen",
          BaseTs + 2L
        )
      )
    )
    assert(InvariantValidator.findFirstBreach(sSupEq).map(_.invariantCode) == Some(ReadSideConstants.InvariantI5))

    // Manual unlock with matching scope + wrong targetGeneration -> I-5
    val fence = BarrierFenceConfirmation.OldTokensExpired("verified")
    val sUnlockBadGen = foldOk(
      sCpActive,
      JournalEnvelopeAdapter.fromControlPlaneEvent(
        2L,
        "cp-mk5",
        2L,
        CpId,
        ControlPlaneEvent.RotationBarrierUnlockedManually(
          RotationScope.SystemScope,
          99L,
          Set(area1, area2),
          fence,
          "op-1",
          "bad-gen",
          BaseTs + 2L
        )
      )
    )
    assert(
      InvariantValidator.findFirstBreach(sUnlockBadGen).map(_.invariantCode) == Some(ReadSideConstants.InvariantI5)
    )

    // Valid unlock excluding both unacked areas, then ExcludedAreaRejoined with equal syncedAreaGen == 0L & syncedSysGen == 2L -> CLEAN
    val sUnlocked = foldOk(
      sCpActive,
      JournalEnvelopeAdapter.fromControlPlaneEvent(
        2L,
        "cp-mk5",
        2L,
        CpId,
        ControlPlaneEvent.RotationBarrierUnlockedManually(
          RotationScope.SystemScope,
          2L,
          Set(area1, area2),
          fence,
          "op-1",
          "exclude-both",
          BaseTs + 2L
        )
      )
    )
    val sRejoinedEq = foldOk(
      sUnlocked,
      JournalEnvelopeAdapter.fromControlPlaneEvent(
        3L,
        "cp-mk5",
        3L,
        CpId,
        ControlPlaneEvent.ExcludedAreaRejoined(area2, 2L, 0L, BaseTs + 3L)
      )
    )
    assert(InvariantValidator.findFirstBreach(sRejoinedEq) == None)
  }
}

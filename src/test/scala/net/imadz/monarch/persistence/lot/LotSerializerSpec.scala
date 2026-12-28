package net.imadz.monarch.persistence.lot

import akka.actor.testkit.typed.scaladsl.ActorTestKit
import akka.serialization.SerializationExtension
import com.typesafe.config.ConfigFactory
import net.imadz.monarch.domain._
import net.imadz.monarch.persistence.lot.proto._
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funsuite.AnyFunSuite

import java.time.Instant
import scala.concurrent.duration._

/** Round-trip & fail-closed protobuf serialization tests for `LotSerializer`.
  * Enforces R-11: every parameterized field in every event & state fixture uses non-zero,
  * non-empty, mutually distinct sentinel values (zero 0/0L/false/None/empty inputs).
  */
final class LotSerializerSpec extends AnyFunSuite with BeforeAndAfterAll {

  private val testKit = ActorTestKit(
    ConfigFactory.load("lot-reference.conf").withFallback(ConfigFactory.load())
  )

  override protected def afterAll(): Unit = testKit.shutdownTestKit()

  private val serializer: LotSerializer = testKit.system.classicSystem match {
    case ext: akka.actor.ExtendedActorSystem => new LotSerializer(ext)
    case other                               => fail(s"Expected ExtendedActorSystem, got $other")
  }

  private val lotToken = FencingToken(
    scope = LotTokenScope(WorkOrderId("wo-ser-11"), LotId("lot-ser-22"), Some(AreaId("area-ser-33"))),
    generations = TokenGenerations(system = 101L, workOrder = 202L, lot = 303L, area = 404L),
    expiresAt = Instant.ofEpochMilli(1700000123456L),
    proof = IssuerProof("issuer-ser-1", "key-ser-2", "Ed25519", "c2lnbmF0dXJlLXNlci0z")
  )

  private val areaOpsToken = FencingToken(
    scope = AreaOpsTokenScope
      .create(AreaId("area-ops-44"), "maintenance-drain", Set(LifecycleCommandKind.Abort, LifecycleCommandKind.Pause), 90000.millis)
      .fold(c => fail(c.businessCode), identity),
    generations = TokenGenerations(system = 505L, workOrder = 606L, lot = 707L, area = 808L),
    expiresAt = Instant.ofEpochMilli(1700000654321L),
    proof = IssuerProof("issuer-ops-4", "key-ops-5", "Ed25519", "b3BzLXNpZ25hdHVyZS02")
  )

  private val sentinelAttr = JudgeAttribution(
    judgeId = JudgeId("judge-ser-77"),
    ruleVersion = RuleVersion("rv-ser-88"),
    reasonCode = ReasonCode("REASON_SER_99")
  )

  private val sentinelHold = LotHoldEntry(
    holdId = HoldId("hold-ser-12"),
    reasonCode = ReasonCode("HOLD_REASON_SER_13"),
    attribution = sentinelAttr,
    createdAtMillis = 1700000111222L,
    isDecisionTimeoutHold = true
  )

  private val sentinelPending = LotPendingDispatch(
    primaryHoldId = HoldId("bp-primary-14"),
    associatedHoldIds = Set(HoldId("bp-primary-14"), HoldId("bp-assoc-15")),
    ruleIds = Vector(BreakpointRuleId("rule-ser-16"), BreakpointRuleId("rule-ser-17")),
    sourceNode = NodeId("node-src-18"),
    targetNode = NodeId("node-dst-19"),
    executionTokenId = ExecutionTokenId("exec-tok-20"),
    itemCount = 47L,
    amountMinor = 98765L,
    sourceProcessBatchId = Some(ProcessBatchId("pb-src-21")),
    sourceFeedbackId = Some(FeedbackId("fb-src-22")),
    countsTowardConservation = true,
    parkedAtMillis = 1700000222333L,
    isDecisionPoint = true
  )

  private def roundTripEvent(ev: LotEvent): LotEvent = {
    assert(serializer.manifest(ev) == LotSerializer.EventManifest)
    val bytes = serializer.toBinary(ev)
    serializer.fromBinary(bytes, LotSerializer.EventManifest) match {
      case decoded: LotEvent => decoded
      case other             => fail(s"Expected LotEvent, got $other")
    }
  }

  private def roundTripState(st: LotState): LotState = {
    assert(serializer.manifest(st) == LotSerializer.StateManifest)
    val bytes = serializer.toBinary(st)
    serializer.fromBinary(bytes, LotSerializer.StateManifest) match {
      case decoded: LotState => decoded
      case other             => fail(s"Expected LotState, got $other")
    }
  }

  test("LotSerialization.validate binds LotEvent and LotState to LotSerializer") {
    assert(LotSerialization.validate(testKit.system) == Right(()))
    val ext = SerializationExtension(testKit.system)
    assert(ext.serializerFor(classOf[LotEvent]).identifier == LotSerializer.Identifier)
    assert(ext.serializerFor(classOf[LotState]).identifier == LotSerializer.Identifier)
  }

  test("All 14 LotEvent variants round-trip with distinct non-zero sentinel values (R-11)") {
    val events: Vector[LotEvent] = Vector(
      LotEvent.LotInitialized(
        originalLotId = OriginalLotId("orig-1"),
        lotId = LotId("lot-2"),
        workOrderId = WorkOrderId("wo-3"),
        totalItems = 123L,
        totalAmountMinor = 456789L,
        entryNodeId = NodeId("node-entry-4"),
        rootExecutionTokenId = ExecutionTokenId("exec-root-5"),
        token = lotToken,
        envelopeMaxBytes = 654321L,
        idempotencyWindowSize = 2048,
        initializedAtMillis = 1700000001001L
      ),
      LotEvent.ProcessBatchDispatched(
        processBatchId = ProcessBatchId("pb-6"),
        nodeId = NodeId("node-7"),
        executionTokenId = ExecutionTokenId("exec-8"),
        itemCount = 31L,
        amountMinor = 6200L,
        isDecisionPoint = true,
        countsTowardConservation = true,
        dispatchedAtMillis = 1700000002002L
      ),
      LotEvent.FeedbackSettled(
        feedbackId = FeedbackId("fb-9"),
        processBatchId = Some(ProcessBatchId("pb-10")),
        nodeId = NodeId("node-11"),
        settlementClass = SettlementClass.Succeeded,
        itemCount = 19L,
        amountMinor = 3800L,
        fromManualDisposition = true,
        clearsDecisionTracking = true,
        closesLotTerminal = true,
        settledAtMillis = 1700000003003L,
        isTerminalSettlement = true
      ),
      LotEvent.LotHeld(
        hold = sentinelHold,
        marksDecisionTimedOut = true,
        heldAtMillis = 1700000004004L
      ),
      LotEvent.LotHoldReleased(
        holdId = HoldId("hold-rel-12"),
        isBreakpointRelease = true,
        armStepToNextOutcome = true,
        closesLotTerminal = true,
        releasedAtMillis = 1700000005005L
      ),
      LotEvent.BreakpointDispatchParked(
        pending = sentinelPending,
        breakpointHolds = Vector(sentinelHold),
        disarmsStepToNextOutcome = true,
        fromUncertainRework = true,
        parkedAtMillis = 1700000006006L
      ),
      LotEvent.BreakpointDispatchReleased(
        releasedPrimaryHoldIds = Vector(HoldId("bp-rel-13"), HoldId("bp-rel-14")),
        releasedItems = 29L,
        releasedAmountMinor = 5800L,
        releasedAtMillis = 1700000007007L
      ),
      LotEvent.BreakpointDispositionApplied(
        holdId = HoldId("bp-disp-15"),
        clearedHoldIds = Vector(HoldId("bp-disp-15"), HoldId("bp-disp-16")),
        countsTowardConservation = true,
        isTerminalOutcome = true,
        itemCount = 17L,
        amountMinor = 3400L,
        closesLotTerminal = true,
        attribution = sentinelAttr,
        appliedAtMillis = 1700000008008L,
        targetNodeId = Some(NodeId("node-bp-redirect-19"))
      ),
      LotEvent.LotTokenAwaitingMarked(
        markedAtMillis = 1700000009009L
      ),
      LotEvent.LotTokenUpdated(
        token = areaOpsToken,
        closesLotTerminal = true,
        updatedAtMillis = 1700000010010L
      ),
      LotEvent.LotSplit(
        parentBranchId = BranchId("br-parent-17"),
        childBranchIds = Vector(BranchId("br-child-18"), BranchId("br-child-19")),
        forkId = ForkId("fork-20"),
        itemCount = 41L,
        amountMinor = 8200L,
        countsTowardConservation = true,
        addedBranches = 2L,
        occurredAtMillis = 1700000011011L
      ),
      LotEvent.LotJoined(
        sourceBranchIds = Vector(BranchId("br-child-18"), BranchId("br-child-19")),
        targetBranchId = BranchId("br-joined-21"),
        conservedItems = 41L,
        conservedAmountMinor = 8200L,
        closesLotTerminal = true,
        joinedAtMillis = 1700000012012L
      ),
      LotEvent.LotJoinWaitRecorded(
        forkId = ForkId("fork-22"),
        waitingBranchIds = Vector(BranchId("br-wait-23")),
        enteredWaitAtMillis = 1700000013013L
      ),
      LotEvent.LotReworkLooped(
        fromNodeId = NodeId("node-from-24"),
        toNodeId = NodeId("node-to-25"),
        attemptNo = 3,
        itemCount = 13L,
        amountMinor = 2600L,
        occurredAtMillis = 1700000014014L
      )
    )

    events.foreach { ev =>
      assert(roundTripEvent(ev) == ev)
    }

    // Cover remaining SettlementClass variants (Failed, Uncertain)
    val failedFb = LotEvent.FeedbackSettled(
      FeedbackId("fb-fail-26"), Some(ProcessBatchId("pb-fail-27")), NodeId("node-fail-28"),
      SettlementClass.Failed, 5L, 1000L, fromManualDisposition = true, clearsDecisionTracking = true, closesLotTerminal = true, 1700000015015L
    )
    val uncFb = LotEvent.FeedbackSettled(
      FeedbackId("fb-unc-29"), Some(ProcessBatchId("pb-unc-30")), NodeId("node-unc-31"),
      SettlementClass.Uncertain, 7L, 1400L, fromManualDisposition = true, clearsDecisionTracking = true, closesLotTerminal = true, 1700000016016L
    )
    assert(roundTripEvent(failedFb) == failedFb)
    assert(roundTripEvent(uncFb) == uncFb)
  }

  test("LotState round-trips with distinct non-zero sentinel values across all fields and phases (R-11)") {
    val activeState = LotState(
      originalLotId = OriginalLotId("orig-state-1"),
      lotId = LotId("lot-state-2"),
      workOrderId = WorkOrderId("wo-state-3"),
      lotPhase = LotPhase.Active,
      totalItems = 250L,
      totalAmountMinor = 50000L,
      completedItems = 40L,
      completedAmountMinor = 8000L,
      failedItems = 15L,
      failedAmountMinor = 3000L,
      uncertainItems = 25L,
      uncertainAmountMinor = 5000L,
      inFlightBatches = Map(
        ProcessBatchId("pb-st-4") -> LotInFlightBatch(
          ProcessBatchId("pb-st-4"), NodeId("node-st-5"), ExecutionTokenId("exec-st-6"),
          60L, 12000L, isDecisionPoint = true, dispatchedAtMillis = 1700000101010L
        ),
        ProcessBatchId("pb-st-4b") -> LotInFlightBatch(
          ProcessBatchId("pb-st-4b"), NodeId("node-st-5b"), ExecutionTokenId("exec-st-7"),
          20L, 4000L, isDecisionPoint = true, dispatchedAtMillis = 1700000102020L
        )
      ),
      activeExecutionTokenIds = Set(ExecutionTokenId("exec-st-6"), ExecutionTokenId("exec-st-7")),
      token = Some(lotToken),
      awaitingToken = true,
      activeHolds = Map(
        sentinelHold.holdId -> sentinelHold,
        HoldId("hold-ser-12b") -> sentinelHold.copy(holdId = HoldId("hold-ser-12b"), createdAtMillis = 1700000111333L)
      ),
      pendingDispatches = Map(
        sentinelPending.primaryHoldId -> sentinelPending,
        HoldId("bp-primary-14b") -> sentinelPending.copy(
          primaryHoldId = HoldId("bp-primary-14b"),
          associatedHoldIds = Set(HoldId("bp-primary-14b")),
          itemCount = 13L,
          amountMinor = 2345L
        )
      ),
      historySummary = HistorySummary(
        Map(
          NodeId("node-hist-8") -> NodeSummary(
            visitCount = 4,
            lastCategory = OutcomeCategory.Uncertain,
            totalSucceeded = 40L,
            totalFailed = 15L,
            totalUncertain = 25L,
            firstEnteredAtMillis = 1700000050000L,
            lastExitedAtMillis = 1700000090000L
          ),
          NodeId("node-hist-8b") -> NodeSummary(
            visitCount = 2,
            lastCategory = OutcomeCategory.Succeeded,
            totalSucceeded = 30L,
            totalFailed = 5L,
            totalUncertain = 10L,
            firstEnteredAtMillis = 1700000060000L,
            lastExitedAtMillis = 1700000095000L
          )
        )
      ),
      settledFeedbackIds = Vector(FeedbackId("fb-st-9"), FeedbackId("fb-st-10")),
      idempotencyWindowSize = 512,
      envelopeMaxBytes = 131072L,
      decisionTimedOut = true,
      stepToNextOutcomeArmed = true,
      activeBranchCount = 3L,
      waitingJoinCount = 2L,
      updatedAtMillis = 1700000202020L
    )

    assert(roundTripState(activeState) == activeState)
    assert(roundTripState(activeState.copy(lotPhase = LotPhase.Uninitialized)) == activeState.copy(lotPhase = LotPhase.Uninitialized))
    assert(roundTripState(activeState.copy(lotPhase = LotPhase.Terminal)) == activeState.copy(lotPhase = LotPhase.Terminal))
  }

  test("LotSerializer fails closed on unknown manifest, unsupported schema, empty oneof, and invalid enums") {
    intercept[IllegalArgumentException] {
      serializer.manifest("not-a-lot-type")
    }
    intercept[IllegalArgumentException] {
      serializer.toBinary("not-a-lot-type")
    }
    intercept[IllegalArgumentException] {
      serializer.fromBinary(Array.emptyByteArray, "UNKNOWN_MANIFEST")
    }
    intercept[IllegalArgumentException] {
      LotSerializer.eventFromProto(LotEventPO(schemaVersion = 99))
    }
    intercept[IllegalArgumentException] {
      LotSerializer.eventFromProto(LotEventPO(schemaVersion = 1, event = LotEventPO.Event.Empty))
    }
    intercept[IllegalArgumentException] {
      LotSerializer.stateFromProto(LotStatePO(schemaVersion = 99))
    }
    intercept[IllegalArgumentException] {
      LotSerializer.stateFromProto(LotStatePO(schemaVersion = 1, lotPhase = 99))
    }
    intercept[IllegalArgumentException] {
      LotSerializer.eventFromProto(
        LotEventPO(
          schemaVersion = 1,
          event = LotEventPO.Event.FeedbackSettled(LotFeedbackSettledPO(settlementClass = 99))
        )
      )
    }
    intercept[IllegalArgumentException] {
      LotSerializer.eventFromProto(
        LotEventPO(
          schemaVersion = 1,
          event = LotEventPO.Event.LotTokenUpdated(
            LotTokenUpdatedPO(
              token = Some(
                LotFencingTokenPO(
                  scope = Some(LotTokenScopePO(kind = 99)),
                  generations = Some(LotTokenGenerationsPO(1, 1, 1, 1)),
                  expiresAtMillis = 1L,
                  proof = Some(LotIssuerProofPO("i", "k", "a", "s"))
                )
              )
            )
          )
        )
      )
    }
    intercept[IllegalArgumentException] {
      LotSerializer.eventFromProto(
        LotEventPO(schemaVersion = 1, event = LotEventPO.Event.LotTokenUpdated(LotTokenUpdatedPO(token = None)))
      )
    }
    intercept[IllegalArgumentException] {
      LotSerializer.eventFromProto(
        LotEventPO(
          schemaVersion = 1,
          event = LotEventPO.Event.LotTokenUpdated(
            LotTokenUpdatedPO(
              token = Some(
                LotFencingTokenPO(
                  scope = Some(
                    LotTokenScopePO(
                      kind = 2,
                      areaId = Some("area-bad-1"),
                      purpose = "maint",
                      allowedActions = Vector("UNKNOWN_ACTION"),
                      maxTtlMillis = 60000L
                    )
                  ),
                  generations = Some(LotTokenGenerationsPO(1, 1, 1, 1)),
                  expiresAtMillis = 1L,
                  proof = Some(LotIssuerProofPO("i", "k", "a", "s"))
                )
              )
            )
          )
        )
      )
    }
    intercept[IllegalArgumentException] {
      LotSerializer.eventFromProto(
        LotEventPO(
          schemaVersion = 1,
          event = LotEventPO.Event.LotTokenUpdated(
            LotTokenUpdatedPO(
              token = Some(
                LotFencingTokenPO(
                  scope = Some(
                    LotTokenScopePO(
                      kind = 2,
                      areaId = Some("area-bad-2"),
                      purpose = "",
                      allowedActions = Vector("Abort"),
                      maxTtlMillis = 60000L
                    )
                  ),
                  generations = Some(LotTokenGenerationsPO(1, 1, 1, 1)),
                  expiresAtMillis = 1L,
                  proof = Some(LotIssuerProofPO("i", "k", "a", "s"))
                )
              )
            )
          )
        )
      )
    }
  }
}

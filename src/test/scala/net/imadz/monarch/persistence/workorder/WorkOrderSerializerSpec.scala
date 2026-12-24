package net.imadz.monarch.persistence.workorder

import akka.actor.typed.ActorSystem
import akka.actor.typed.scaladsl.Behaviors
import com.typesafe.config.ConfigFactory
import net.imadz.monarch.domain._
import net.imadz.monarch.persistence.workorder.proto._
import org.scalatest.funsuite.AnyFunSuite

final class WorkOrderSerializerSpec extends AnyFunSuite {

  private val serializer = new WorkOrderSerializer(null)

  private val nonZeroLimit: WorkOrderConwipLimit =
    WorkOrderConwipLimit.create(maxInFlightItems = 13L, maxInFlightBytes = Some(4096L)).fold(
      err => fail(s"Unexpected limit creation failure: $err"),
      identity
    )

  private def roundTripEvent(ev: WorkOrderEvent): WorkOrderEvent = {
    val manifest = serializer.manifest(ev)
    assert(manifest == WorkOrderSerializer.EventManifest)
    val bytes = serializer.toBinary(ev)
    serializer.fromBinary(bytes, manifest) match {
      case decoded: WorkOrderEvent => decoded
      case other                   => fail(s"Expected WorkOrderEvent, got $other")
    }
  }

  private def roundTripState(st: WorkOrderState): WorkOrderState = {
    val manifest = serializer.manifest(st)
    assert(manifest == WorkOrderSerializer.StateManifest)
    val bytes = serializer.toBinary(st)
    serializer.fromBinary(bytes, manifest) match {
      case decoded: WorkOrderState => decoded
      case other                   => fail(s"Expected WorkOrderState, got $other")
    }
  }

  test("WorkOrderSerialization.validate succeeds with workorder-reference.conf and fails closed on misbinding") {
    val validSys = ActorSystem(Behaviors.empty[Any], "wo-ser-valid", ConfigFactory.load("workorder-reference.conf"))
    try {
      assert(WorkOrderSerialization.validate(validSys) == Right(()))
    } finally {
      validSys.terminate()
    }

    val wrongConfig = ConfigFactory
      .parseString(
        """
          |akka.actor.serialization-bindings {
          |  "net.imadz.monarch.persistence.workorder.WorkOrderEvent" = none
          |  "net.imadz.monarch.persistence.workorder.WorkOrderState" = none
          |}
          |""".stripMargin
      )
      .withFallback(ConfigFactory.load("workorder-reference.conf"))
    val invalidSys = ActorSystem(Behaviors.empty[Any], "wo-ser-invalid", wrongConfig)
    try {
      assert(
        WorkOrderSerialization.validate(invalidSys) ==
          Left(
            RejectCode(
              RejectDisposition.Harmless,
              s"${WorkOrderRejectCodes.SerializationBindingMissing}:WorkOrderEvent:unbound,WorkOrderState:akka.serialization.DisabledJavaSerializer"
            )
          )
      )
    } finally {
      invalidSys.terminate()
    }
  }

  test("R-11 non-zero sentinel round-trip for all 5 WorkOrderEvent variants") {
    val activated = WorkOrderEvent.WorkOrderActivated(
      activationKey = ActivationKey("act-key-91"),
      workOrderId = WorkOrderId("wo-sentinel-11"),
      paramFingerprint = "sha256-fp-77",
      parentActivationKey = Some(ActivationKey("parent-act-key-42")),
      conwipLimit = nonZeroLimit,
      totalRegisteredItems = Some(250L),
      totalRegisteredAmountMinor = Some(987654L),
      activatedAtMillis = 1710000101L
    )
    assert(roundTripEvent(activated) == activated)

    val phaseActive = WorkOrderEvent.WorkOrderPhaseChanged(WorkOrderPhase.Active("stage-alpha"), 1710000201L)
    val phaseHeld   = WorkOrderEvent.WorkOrderPhaseChanged(WorkOrderPhase.Held("hold-reason-33"), 1710000202L)
    val phaseTerm   = WorkOrderEvent.WorkOrderPhaseChanged(WorkOrderPhase.Terminal("receipt-ref-88", 1710000203L), 1710000204L)
    assert(roundTripEvent(phaseActive) == phaseActive)
    assert(roundTripEvent(phaseHeld) == phaseHeld)
    assert(roundTripEvent(phaseTerm) == phaseTerm)

    val tombstoned = WorkOrderEvent.WorkOrderTombstoned(
      tombstone = ActivationTombstone(
        activationKey = ActivationKey("act-key-91"),
        workOrderId = WorkOrderId("wo-sentinel-11"),
        paramFingerprint = "sha256-fp-77",
        terminalReceiptRef = "receipt-ref-88",
        terminalAtMillis = 1710000203L
      ),
      tombstonedAtMillis = 1710000303L
    )
    assert(roundTripEvent(tombstoned) == tombstoned)

    val feederDispatched = WorkOrderEvent.FeederCursorAdvanced(
      outcomeKind = "Dispatched",
      feederBlockedBy = FeederBlockedBy.FirstAreaFull,
      nextCursor = FeederCursor("cursor-sort-19", 42L),
      processBatchId = Some(ProcessBatchId("pb-sentinel-77")),
      itemKey = Some("item-key-55"),
      itemCount = 5L,
      amountMinor = 12345L,
      byteSize = 2048L,
      rejectCode = Some(RejectCode(RejectDisposition.DangerousKeepAlive, "PROBE_KEEP_ALIVE_99")),
      atMillis = 1710000404L
    )
    assert(roundTripEvent(feederDispatched) == feederDispatched)

    val feederConwip = WorkOrderEvent.FeederCursorAdvanced(
      outcomeKind = "NotAccepted",
      feederBlockedBy = FeederBlockedBy.Conwip,
      nextCursor = FeederCursor("cursor-sort-20", 43L),
      processBatchId = Some(ProcessBatchId("pb-sentinel-78")),
      itemKey = Some("item-key-56"),
      itemCount = 1L,
      amountMinor = 2L,
      byteSize = 3L,
      rejectCode = Some(RejectCode(RejectDisposition.Retryable, CoreRejectCodes.WorkOrderConwipLimitReached)),
      atMillis = 1710000405L
    )
    assert(roundTripEvent(feederConwip) == feederConwip)

    val feederBizRejected = WorkOrderEvent.FeederCursorAdvanced(
      outcomeKind = "BusinessRejected",
      feederBlockedBy = FeederBlockedBy.None,
      nextCursor = FeederCursor("cursor-sort-21", 44L),
      processBatchId = Some(ProcessBatchId("pb-sentinel-79")),
      itemKey = Some("item-key-57"),
      itemCount = 4L,
      amountMinor = 5L,
      byteSize = 6L,
      rejectCode = Some(RejectCode(RejectDisposition.Harmless, "BIZ_REJECT_88")),
      atMillis = 1710000406L
    )
    assert(roundTripEvent(feederBizRejected) == feederBizRejected)

    val feederStarved = WorkOrderEvent.FeederCursorAdvanced(
      outcomeKind = "Starved",
      feederBlockedBy = FeederBlockedBy.Starved,
      nextCursor = FeederCursor("cursor-sort-22", 45L),
      processBatchId = None,
      itemKey = None,
      itemCount = 1L,
      amountMinor = 2L,
      byteSize = 3L,
      rejectCode = None,
      atMillis = 1710000407L
    )
    assert(roundTripEvent(feederStarved) == feederStarved)

    val conwipUpdated = WorkOrderEvent.WorkOrderConwipUpdated(
      deltaInFlightItems = -7L,
      deltaUncertainHeldItems = 2L,
      deltaPendingBreakpointItems = 1L,
      deltaCompletedItems = 3L,
      deltaFailedItems = 1L,
      deltaInFlightAmountMinor = -700L,
      deltaUncertainHeldAmountMinor = 200L,
      deltaPendingBreakpointAmountMinor = 100L,
      deltaCompletedAmountMinor = 300L,
      deltaFailedAmountMinor = 100L,
      deltaActiveWipBytes = -512L,
      nextFeederBlockedBy = FeederBlockedBy.FirstAreaFull,
      atMillis = 1710000505L
    )
    assert(roundTripEvent(conwipUpdated) == conwipUpdated)
  }

  test("R-11 non-zero sentinel round-trip for active and tombstoned WorkOrderState") {
    val activeState = WorkOrderState(
      workOrderId = WorkOrderId("wo-state-17"),
      activationRecord = Some(
        ActivationRecord(
          activationKey = ActivationKey("act-key-17"),
          workOrderId = WorkOrderId("wo-state-17"),
          paramFingerprint = "fp-17",
          phase = WorkOrderPhase.Held("hold-17"),
          parentActivationKey = Some(ActivationKey("parent-17"))
        )
      ),
      tombstone = None,
      conwipLimit = nonZeroLimit,
      feederCursor = FeederCursor("sort-key-17", 17L),
      feederBlockedBy = FeederBlockedBy.Conwip,
      processedItemKeys = Set("item-a", "item-b"),
      totalRegisteredItems = Some(500L),
      totalRegisteredAmountMinor = Some(50000L),
      scannedItems = 26L,
      scannedAmountMinor = 2600L,
      dispatchedItems = 21L,
      dispatchedAmountMinor = 2100L,
      businessRejectedItems = 5L,
      businessRejectedAmountMinor = 500L,
      completedItems = 11L,
      completedAmountMinor = 1100L,
      failedItems = 3L,
      failedAmountMinor = 300L,
      inFlightItems = 4L,
      inFlightAmountMinor = 400L,
      uncertainHeldItems = 2L,
      uncertainHeldAmountMinor = 200L,
      pendingBreakpointItems = 1L,
      pendingBreakpointAmountMinor = 100L,
      activeWipBytes = 1024L,
      updatedAtMillis = 1710000808L
    )
    assert(roundTripState(activeState) == activeState)

    val tombState = activeState.copy(
      activationRecord = None,
      tombstone = Some(
        ActivationTombstone(
          activationKey = ActivationKey("act-key-17"),
          workOrderId = WorkOrderId("wo-state-17"),
          paramFingerprint = "fp-17",
          terminalReceiptRef = "receipt-17",
          terminalAtMillis = 1710000909L
        )
      ),
      feederBlockedBy = FeederBlockedBy.None
    )
    assert(roundTripState(tombState) == tombState)
  }

  test("WorkOrderSerializer fails closed on unknown manifest, schema version, empty oneof, and corrupt enum codes") {
    assert(serializer.identifier == WorkOrderSerializer.Identifier)

    intercept[IllegalArgumentException](serializer.manifest("unsupported"))
    intercept[IllegalArgumentException](serializer.toBinary("unsupported"))
    intercept[IllegalArgumentException](serializer.fromBinary(Array.emptyByteArray, "UNKNOWN_MANIFEST"))

    val badEventVer = WorkOrderEventPO(schemaVersion = 99).toByteArray
    intercept[IllegalArgumentException](serializer.fromBinary(badEventVer, WorkOrderSerializer.EventManifest))

    val emptyOneof = WorkOrderEventPO(schemaVersion = 1).toByteArray
    intercept[IllegalArgumentException](serializer.fromBinary(emptyOneof, WorkOrderSerializer.EventManifest))

    val badStateVer = WorkOrderStatePO(schemaVersion = 99, workOrderId = "wo-1").toByteArray
    intercept[IllegalArgumentException](serializer.fromBinary(badStateVer, WorkOrderSerializer.StateManifest))

    val badPhase = WorkOrderEventPO(
      schemaVersion = 1,
      event = WorkOrderEventPO.Event.WorkOrderPhaseChanged(
        WoWorkOrderPhaseChangedPO(newPhase = Some(WoPhasePO(kind = 99)), changedAtMillis = 10L)
      )
    ).toByteArray
    intercept[IllegalArgumentException](serializer.fromBinary(badPhase, WorkOrderSerializer.EventManifest))

    val missingPhase = WorkOrderEventPO(
      schemaVersion = 1,
      event = WorkOrderEventPO.Event.WorkOrderPhaseChanged(
        WoWorkOrderPhaseChangedPO(newPhase = None, changedAtMillis = 10L)
      )
    ).toByteArray
    intercept[IllegalArgumentException](serializer.fromBinary(missingPhase, WorkOrderSerializer.EventManifest))

    val badBlockedBy = WorkOrderEventPO(
      schemaVersion = 1,
      event = WorkOrderEventPO.Event.WorkOrderConwipUpdated(
        WoWorkOrderConwipUpdatedPO(nextFeederBlockedBy = 99)
      )
    ).toByteArray
    intercept[IllegalArgumentException](serializer.fromBinary(badBlockedBy, WorkOrderSerializer.EventManifest))

    val badOutcomeKind = WorkOrderEventPO(
      schemaVersion = 1,
      event = WorkOrderEventPO.Event.FeederCursorAdvanced(
        WoFeederCursorAdvancedPO(
          outcomeKind = 99,
          feederBlockedBy = 1,
          nextCursor = Some(WoFeederCursorPO("k", 1L))
        )
      )
    ).toByteArray
    intercept[IllegalArgumentException](serializer.fromBinary(badOutcomeKind, WorkOrderSerializer.EventManifest))

    val badDisposition = WorkOrderEventPO(
      schemaVersion = 1,
      event = WorkOrderEventPO.Event.FeederCursorAdvanced(
        WoFeederCursorAdvancedPO(
          outcomeKind = 3,
          feederBlockedBy = 2,
          nextCursor = Some(WoFeederCursorPO("k", 1L)),
          rejectDisposition = Some("BOGUS_DISP"),
          rejectBusinessCode = Some("SOME_CODE")
        )
      )
    ).toByteArray
    intercept[IllegalArgumentException](serializer.fromBinary(badDisposition, WorkOrderSerializer.EventManifest))

    val incompleteReject = WorkOrderEventPO(
      schemaVersion = 1,
      event = WorkOrderEventPO.Event.FeederCursorAdvanced(
        WoFeederCursorAdvancedPO(
          outcomeKind = 3,
          feederBlockedBy = 2,
          nextCursor = Some(WoFeederCursorPO("k", 1L)),
          rejectDisposition = Some("Harmless"),
          rejectBusinessCode = None
        )
      )
    ).toByteArray
    intercept[IllegalArgumentException](serializer.fromBinary(incompleteReject, WorkOrderSerializer.EventManifest))

    val badLimitState = WorkOrderStatePO(
      schemaVersion = 1,
      workOrderId = "wo-1",
      conwipLimit = Some(WoConwipLimitPO(maxInFlightItems = 0L)),
      feederCursor = Some(WoFeederCursorPO("k", 1L)),
      feederBlockedBy = 1
    ).toByteArray
    intercept[IllegalArgumentException](serializer.fromBinary(badLimitState, WorkOrderSerializer.StateManifest))

    val badOutcomeEvent = WorkOrderEvent.FeederCursorAdvanced(
      outcomeKind = "BogusOutcome",
      feederBlockedBy = FeederBlockedBy.None,
      nextCursor = FeederCursor("k", 1L),
      processBatchId = None,
      itemKey = None,
      itemCount = 1L,
      amountMinor = 1L,
      byteSize = 1L,
      rejectCode = None,
      atMillis = 10L
    )
    intercept[IllegalArgumentException](serializer.toBinary(badOutcomeEvent))
  }
}

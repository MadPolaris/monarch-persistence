package net.imadz.monarch.persistence.custody

import akka.actor.typed.ActorSystem
import akka.actor.typed.scaladsl.Behaviors
import com.typesafe.config.ConfigFactory
import net.imadz.monarch.domain._
import net.imadz.monarch.persistence.custody.DeliveryTransferEvent._
import net.imadz.monarch.persistence.custody.DeliveryTransferState._
import net.imadz.monarch.persistence.custody.proto._
import org.scalatest.funsuite.AnyFunSuite

final class DeliveryTransferSerializerSpec extends AnyFunSuite {

  private val serializer = new DeliveryTransferSerializer()

  private val transferId = TransferId("xfer-ser-88")
  private val pbId = ProcessBatchId("pb-ser-101")
  private val woId = WorkOrderId("wo-ser-202")
  private val lotId = LotId("lot-ser-303")
  private val srcLoc = CustodyLocationRef("loc-src-area-07")
  private val dstLoc1 = CustodyLocationRef("loc-dst-pool-19")
  private val dstLoc2 = CustodyLocationRef("loc-dst-pool-23")
  private val resId1 = CustodyReservationId("res-ser-401")
  private val resId2 = CustodyReservationId("res-ser-402")
  private val unitId = ConveyanceUnitId("conv-l2-unit-55")
  private val custodyKey = CustodyKey("ckey-ser-609")
  private val plannedAt = 1735100100L
  private val leaseExp1 = 1735160100L
  private val leaseExp2 = 1735220100L
  private val updatedAt = 1735109900L

  private val planInfoWithUnit = TransferPlanInfo(
    transferId = transferId,
    processBatchId = pbId,
    workOrderId = woId,
    lotId = lotId,
    itemCount = 19L,
    amountMinor = 84250L,
    sourceLocation = srcLoc,
    conveyanceUnitId = Some(unitId),
    plannedAtMillis = plannedAt
  )

  private val planInfoNoUnit = planInfoWithUnit.copy(conveyanceUnitId = None)

  private val res1 = DestinationReservation(dstLoc1, resId1, leaseExp1)
  private val faultDetail = TransferFaultDetail("sensor-link-lost-71", 1735105500L)

  private def roundTripEvent(ev: DeliveryTransferEvent): DeliveryTransferEvent = {
    val m = serializer.manifest(ev)
    assert(m == DeliveryTransferSerializer.EventManifest)
    val bytes = serializer.toBinary(ev)
    assert(bytes.nonEmpty)
    serializer.fromBinary(bytes, m) match {
      case decoded: DeliveryTransferEvent => decoded
      case other => fail(s"Expected DeliveryTransferEvent, got $other")
    }
  }

  private def roundTripState(st: DeliveryTransferState): DeliveryTransferState = {
    val m = serializer.manifest(st)
    assert(m == DeliveryTransferSerializer.StateManifest)
    val bytes = serializer.toBinary(st)
    assert(bytes.nonEmpty)
    serializer.fromBinary(bytes, m) match {
      case decoded: DeliveryTransferState => decoded
      case other => fail(s"Expected DeliveryTransferState, got $other")
    }
  }

  test("serializer exposes frozen identifier 77102184 and Akka bindings pass startup validation") {
    assert(serializer.identifier == 77102184)
    val cfg = ConfigFactory.load("custody-reference.conf")
    val sys = ActorSystem(Behaviors.empty[String], "DeliveryTransferSerBindingOk", cfg)
    try {
      assert(DeliveryTransferSerialization.validate(sys) == Right(()))
    } finally {
      sys.terminate()
    }
  }

  test("DeliveryTransferSerialization.validate fails closed when protobuf bindings are missing or wrong") {
    val unboundCfg = ConfigFactory.parseString("""
        |akka.actor.allow-java-serialization = off
        |akka.actor.serialization-bindings {
        |  "net.imadz.monarch.persistence.custody.DeliveryTransferEvent" = none
        |  "net.imadz.monarch.persistence.custody.DeliveryTransferState" = none
        |}
        |""".stripMargin)
    val sysUnbound = ActorSystem(Behaviors.empty[String], "DeliveryTransferSerBindingMissing", unboundCfg)
    try {
      val result = DeliveryTransferSerialization.validate(sysUnbound)
      val expectedCode =
        s"${DeliveryTransferRejectCodes.SerializationBindingMissing}:DeliveryTransferEvent:unbound,DeliveryTransferState:unbound"
      assert(result == Left(CoreRejectCodes.harmless(expectedCode)))
    } finally {
      sysUnbound.terminate()
    }

    val wrongCfg = ConfigFactory.parseString("""
        |akka.actor.allow-java-serialization = off
        |akka.actor.serialization-bindings {
        |  "net.imadz.monarch.persistence.custody.DeliveryTransferEvent" = monarch-custody-pool-proto
        |  "net.imadz.monarch.persistence.custody.DeliveryTransferState" = monarch-custody-pool-proto
        |}
        |""".stripMargin)
    val sysWrong = ActorSystem(Behaviors.empty[String], "DeliveryTransferSerBindingWrong", wrongCfg)
    try {
      val result = DeliveryTransferSerialization.validate(sysWrong)
      val wrongCls = classOf[CustodyPoolSerializer].getName
      val expectedCode =
        s"${DeliveryTransferRejectCodes.SerializationBindingMissing}:DeliveryTransferEvent:$wrongCls,DeliveryTransferState:$wrongCls"
      assert(result == Left(CoreRejectCodes.harmless(expectedCode)))
    } finally {
      sysWrong.terminate()
    }
  }

  test("all 12 canonical DeliveryTransferEvent variants round-trip with non-zero distinct sentinels (R-11)") {
    val allEvents: Vector[DeliveryTransferEvent] = Vector(
      TransferPlanned(
        transferId,
        pbId,
        woId,
        lotId,
        19L,
        84250L,
        srcLoc,
        dstLoc1,
        resId1,
        leaseExp1,
        Some(unitId),
        plannedAt
      ),
      TransferPlanned(transferId, pbId, woId, lotId, 11L, 0L, srcLoc, dstLoc1, resId1, leaseExp1, None, plannedAt + 5L),
      PlannedTransferAborted(transferId, "operator-cancelled-before-unload", plannedAt + 10L),
      TransferAcquireStarted(transferId, 1L, plannedAt + 20L),
      TransferMaterialAcquired(transferId, 1L, plannedAt + 30L),
      TransferAcquireFaultRecorded(transferId, 2L, "acquire-interlock-fault", plannedAt + 40L),
      TransferInTransitFaultRecorded(transferId, 2L, "carrier-power-fault", plannedAt + 50L),
      TransferReservationLostInTransit(transferId, resId1, "dest-lease-expired", plannedAt + 60L),
      TransferDivertedReservationBound(transferId, dstLoc2, resId2, leaseExp2, 3L, plannedAt + 70L),
      TransferDepositStarted(transferId, custodyKey, 2L, plannedAt + 80L),
      TransferDepositConfirmed(transferId, 2L, "rcpt-pool-991", plannedAt + 90L),
      TransferDepositFaultRecorded(transferId, 3L, "deposit-sensor-timeout", plannedAt + 100L),
      TransferVerificationResolved(
        transferId,
        "ops-auditor-42",
        "confirmed-at-dest-bay",
        TransferVerificationResolution.ConfirmedDelivered,
        plannedAt + 110L
      ),
      TransferVerificationResolved(
        transferId,
        "ops-auditor-43",
        "returned-to-origin-bay",
        TransferVerificationResolution.ConfirmedReturnedToSource,
        plannedAt + 120L
      )
    )
    allEvents.foreach { ev =>
      assert(roundTripEvent(ev) == ev)
    }
  }

  test("all DeliveryTransferState variants round-trip with non-zero distinct sentinels (R-11)") {
    val allStates: Vector[DeliveryTransferState] = Vector(
      Uninitialized(transferId),
      Planned(planInfoWithUnit, res1, updatedAt),
      Planned(planInfoNoUnit, res1, updatedAt + 1L),
      Acquiring(planInfoWithUnit, res1, TransferVerificationState.Clear, 1L, updatedAt + 2L),
      Acquiring(
        planInfoWithUnit,
        res1,
        TransferVerificationState.VerificationRequired(faultDetail),
        2L,
        updatedAt + 3L
      ),
      InTransit(
        planInfoWithUnit,
        TransferDestBinding.Reserved(res1),
        TransferVerificationState.Clear,
        1L,
        2L,
        updatedAt + 4L
      ),
      InTransit(
        planInfoWithUnit,
        TransferDestBinding.Unbound(dstLoc1, "lease-expired-mid-flight", 1735104400L),
        TransferVerificationState.Clear,
        1L,
        3L,
        updatedAt + 5L
      ),
      InTransit(
        planInfoWithUnit,
        TransferDestBinding.Reserved(res1),
        TransferVerificationState.VerificationRequired(faultDetail),
        2L,
        1L,
        updatedAt + 6L
      ),
      InTransit(
        planInfoWithUnit,
        TransferDestBinding.Unbound(dstLoc2, "lease-lost-during-fault", 1735104500L),
        TransferVerificationState.VerificationRequired(faultDetail),
        2L,
        4L,
        updatedAt + 7L
      ),
      Depositing(planInfoWithUnit, res1, custodyKey, TransferVerificationState.Clear, 2L, 2L, updatedAt + 8L),
      Depositing(
        planInfoWithUnit,
        res1,
        custodyKey,
        TransferVerificationState.VerificationRequired(faultDetail),
        3L,
        2L,
        updatedAt + 9L
      ),
      Delivered(
        planInfoWithUnit,
        dstLoc1,
        2L,
        1L,
        TransferTerminalRecord.DeliveredByDeposit("rcpt-final-77", 1735109000L),
        updatedAt + 10L
      ),
      Delivered(
        planInfoWithUnit,
        dstLoc2,
        3L,
        2L,
        TransferTerminalRecord.ResolvedByVerification(
          "ops-9",
          "verified-manual-delivery",
          TransferVerificationResolution.ConfirmedDelivered,
          1735109100L
        ),
        updatedAt + 11L
      ),
      AbortedAtSource(
        planInfoWithUnit,
        dstLoc1,
        0L,
        0L,
        TransferTerminalRecord.AbortedBeforeUnload("cancelled-before-acquire", 1735109200L),
        updatedAt + 12L
      ),
      AbortedAtSource(
        planInfoWithUnit,
        dstLoc2,
        2L,
        1L,
        TransferTerminalRecord.ResolvedByVerification(
          "ops-10",
          "verified-returned-to-source",
          TransferVerificationResolution.ConfirmedReturnedToSource,
          1735109300L
        ),
        updatedAt + 13L
      ),
      Delivered(
        planInfoWithUnit,
        dstLoc1,
        2L,
        0L,
        TransferTerminalRecord.ResolvedByVerification(
          "ops-11",
          "verified-delivered-from-in-transit-fault",
          TransferVerificationResolution.ConfirmedDelivered,
          1735109400L
        ),
        updatedAt + 14L
      ),
      AbortedAtSource(
        planInfoWithUnit,
        dstLoc2,
        3L,
        2L,
        TransferTerminalRecord.ResolvedByVerification(
          "ops-12",
          "verified-returned-from-deposit-fault",
          TransferVerificationResolution.ConfirmedReturnedToSource,
          1735109500L
        ),
        updatedAt + 15L
      ),
      InTransit(
        planInfoWithUnit,
        TransferDestBinding.Reserved(res1),
        TransferVerificationState.Clear,
        1L,
        0L,
        updatedAt + 16L
      ),
      Depositing(
        planInfoWithUnit,
        res1,
        custodyKey,
        TransferVerificationState.Clear,
        2L,
        0L,
        updatedAt + 17L
      )
    )
    allStates.foreach { st =>
      assert(roundTripState(st) == st)
    }
  }

  test("event and state decoders accept exact lower-bound valid values (itemCount=1, amountMinor=0, divertCount=1)") {
    val boundaryEvents: Vector[DeliveryTransferEvent] = Vector(
      TransferPlanned(
        transferId = transferId,
        processBatchId = pbId,
        workOrderId = woId,
        lotId = lotId,
        itemCount = 1L,
        amountMinor = 0L,
        sourceLocation = srcLoc,
        destLocation = dstLoc1,
        reservationId = resId1,
        leaseExpiresAtMillis = 1L,
        conveyanceUnitId = None,
        atMillis = 0L
      ),
      TransferDivertedReservationBound(
        transferId = transferId,
        newDestLocation = dstLoc2,
        newReservationId = resId2,
        newLeaseExpiresAtMillis = 1L,
        divertCount = 1L,
        atMillis = 0L
      )
    )
    boundaryEvents.foreach { ev =>
      assert(roundTripEvent(ev) == ev)
    }

    val boundaryPlanInfo = TransferPlanInfo(
      transferId = transferId,
      processBatchId = pbId,
      workOrderId = woId,
      lotId = lotId,
      itemCount = 1L,
      amountMinor = 0L,
      sourceLocation = srcLoc,
      conveyanceUnitId = None,
      plannedAtMillis = 0L
    )
    val boundaryRes = DestinationReservation(dstLoc2, resId2, 1L)
    val boundaryStates: Vector[DeliveryTransferState] = Vector(
      Planned(boundaryPlanInfo, boundaryRes, 0L),
      InTransit(
        boundaryPlanInfo,
        TransferDestBinding.Reserved(boundaryRes),
        TransferVerificationState.Clear,
        1L,
        1L,
        1L
      ),
      Depositing(
        boundaryPlanInfo,
        boundaryRes,
        custodyKey,
        TransferVerificationState.Clear,
        2L,
        1L,
        1L
      )
    )
    boundaryStates.foreach { st =>
      assert(roundTripState(st) == st)
    }
  }

  test("serializer rejects unknown manifests, unsupported classes, bad schema versions, and empty oneof") {
    intercept[IllegalArgumentException](serializer.manifest("unsupported-string"))
    intercept[IllegalArgumentException](serializer.toBinary("unsupported-string"))
    intercept[IllegalArgumentException](serializer.fromBinary(Array.emptyByteArray, "xfer.v99.unknown"))

    val badEvSchema = DeliveryTransferEventPO(schemaVersion = 2)
    intercept[IllegalArgumentException](DeliveryTransferSerializer.eventFromProto(badEvSchema))

    val emptyOneOf = DeliveryTransferEventPO(schemaVersion = 1)
    intercept[IllegalArgumentException](DeliveryTransferSerializer.eventFromProto(emptyOneOf))

    val badStateSchema = DeliveryTransferStatePO(schemaVersion = 9, transferId = "xfer-1", custodyStage = 1)
    intercept[IllegalArgumentException](DeliveryTransferSerializer.stateFromProto(badStateSchema))
  }

  test("event decoder fails closed on blank IDs, invalid bounds, duplicate locations, and unknown resolution codes") {
    val validPlanned = DeliveryTransferSerializer.eventToProto(
      TransferPlanned(transferId, pbId, woId, lotId, 5L, 100L, srcLoc, dstLoc1, resId1, leaseExp1, Some(unitId), 50L)
    )
    val plannedPo = validPlanned.event.transferPlanned.getOrElse(fail("missing planned po"))

    val invalidEventPayloads: Vector[DeliveryTransferEventPO] = Vector(
      validPlanned.withTransferPlanned(plannedPo.copy(transferId = "  ")),
      validPlanned.withTransferPlanned(plannedPo.copy(processBatchId = "  ")),
      validPlanned.withTransferPlanned(plannedPo.copy(workOrderId = "")),
      validPlanned.withTransferPlanned(plannedPo.copy(lotId = "")),
      validPlanned.withTransferPlanned(plannedPo.copy(sourceLocation = "")),
      validPlanned.withTransferPlanned(plannedPo.copy(destLocation = srcLoc.value)),
      validPlanned.withTransferPlanned(plannedPo.copy(reservationId = "  ")),
      validPlanned.withTransferPlanned(plannedPo.copy(itemCount = 0L)),
      validPlanned.withTransferPlanned(plannedPo.copy(amountMinor = -1L)),
      validPlanned.withTransferPlanned(plannedPo.copy(leaseExpiresAtMillis = 0L)),
      validPlanned.withTransferPlanned(plannedPo.copy(leaseExpiresAtMillis = 50L)),
      validPlanned.withTransferPlanned(plannedPo.copy(leaseExpiresAtMillis = 49L)),
      validPlanned.withTransferPlanned(plannedPo.copy(conveyanceUnitId = Some("  "))),
      DeliveryTransferEventPO(
        1,
        DeliveryTransferEventPO.Event.PlannedTransferAborted(PlannedTransferAbortedPO("x", " ", 1L))
      ),
      DeliveryTransferEventPO(
        1,
        DeliveryTransferEventPO.Event.TransferAcquireStarted(TransferAcquireStartedPO("x", 0L, 1L))
      ),
      DeliveryTransferEventPO(
        1,
        DeliveryTransferEventPO.Event.TransferAcquireStarted(TransferAcquireStartedPO("x", 2L, 1L))
      ),
      DeliveryTransferEventPO(
        1,
        DeliveryTransferEventPO.Event.TransferMaterialAcquired(TransferMaterialAcquiredPO("x", 0L, 1L))
      ),
      DeliveryTransferEventPO(
        1,
        DeliveryTransferEventPO.Event.TransferMaterialAcquired(TransferMaterialAcquiredPO("x", 2L, 1L))
      ),
      DeliveryTransferEventPO(
        1,
        DeliveryTransferEventPO.Event.TransferAcquireFaultRecorded(TransferAcquireFaultRecordedPO("x", 1L, "r", 1L))
      ),
      DeliveryTransferEventPO(
        1,
        DeliveryTransferEventPO.Event.TransferAcquireFaultRecorded(TransferAcquireFaultRecordedPO("x", 3L, "r", 1L))
      ),
      DeliveryTransferEventPO(
        1,
        DeliveryTransferEventPO.Event.TransferAcquireFaultRecorded(TransferAcquireFaultRecordedPO("x", 2L, " ", 1L))
      ),
      DeliveryTransferEventPO(
        1,
        DeliveryTransferEventPO.Event.TransferInTransitFaultRecorded(TransferInTransitFaultRecordedPO("x", 1L, "r", 1L))
      ),
      DeliveryTransferEventPO(
        1,
        DeliveryTransferEventPO.Event.TransferInTransitFaultRecorded(TransferInTransitFaultRecordedPO("x", 3L, "r", 1L))
      ),
      DeliveryTransferEventPO(
        1,
        DeliveryTransferEventPO.Event.TransferInTransitFaultRecorded(TransferInTransitFaultRecordedPO("x", 2L, " ", 1L))
      ),
      DeliveryTransferEventPO(
        1,
        DeliveryTransferEventPO.Event.TransferReservationLostInTransit(
          TransferReservationLostInTransitPO("x", " ", "r", 1L)
        )
      ),
      DeliveryTransferEventPO(
        1,
        DeliveryTransferEventPO.Event.TransferReservationLostInTransit(
          TransferReservationLostInTransitPO("x", "res-1", " ", 1L)
        )
      ),
      DeliveryTransferEventPO(
        1,
        DeliveryTransferEventPO.Event.TransferDivertedReservationBound(
          TransferDivertedReservationBoundPO("x", "d", "r", 0L, 1L, 1L)
        )
      ),
      DeliveryTransferEventPO(
        1,
        DeliveryTransferEventPO.Event.TransferDivertedReservationBound(
          TransferDivertedReservationBoundPO("x", "d", "r", 10L, 1L, 10L)
        )
      ),
      DeliveryTransferEventPO(
        1,
        DeliveryTransferEventPO.Event.TransferDivertedReservationBound(
          TransferDivertedReservationBoundPO("x", "d", "r", 9L, 1L, 10L)
        )
      ),
      DeliveryTransferEventPO(
        1,
        DeliveryTransferEventPO.Event.TransferDivertedReservationBound(
          TransferDivertedReservationBoundPO("x", "d", "r", 10L, 0L, 1L)
        )
      ),
      DeliveryTransferEventPO(
        1,
        DeliveryTransferEventPO.Event.TransferDivertedReservationBound(
          TransferDivertedReservationBoundPO("x", " ", "r", 10L, 1L, 1L)
        )
      ),
      DeliveryTransferEventPO(
        1,
        DeliveryTransferEventPO.Event.TransferDivertedReservationBound(
          TransferDivertedReservationBoundPO("x", "d", " ", 10L, 1L, 1L)
        )
      ),
      DeliveryTransferEventPO(
        1,
        DeliveryTransferEventPO.Event.TransferDepositStarted(TransferDepositStartedPO("x", " ", 2L, 1L))
      ),
      DeliveryTransferEventPO(
        1,
        DeliveryTransferEventPO.Event.TransferDepositStarted(TransferDepositStartedPO("x", "k", 1L, 1L))
      ),
      DeliveryTransferEventPO(
        1,
        DeliveryTransferEventPO.Event.TransferDepositStarted(TransferDepositStartedPO("x", "k", 3L, 1L))
      ),
      DeliveryTransferEventPO(
        1,
        DeliveryTransferEventPO.Event.TransferDepositConfirmed(TransferDepositConfirmedPO("x", 1L, "rcpt", 1L))
      ),
      DeliveryTransferEventPO(
        1,
        DeliveryTransferEventPO.Event.TransferDepositConfirmed(TransferDepositConfirmedPO("x", 3L, "rcpt", 1L))
      ),
      DeliveryTransferEventPO(
        1,
        DeliveryTransferEventPO.Event.TransferDepositConfirmed(TransferDepositConfirmedPO("x", 2L, " ", 1L))
      ),
      DeliveryTransferEventPO(
        1,
        DeliveryTransferEventPO.Event.TransferDepositFaultRecorded(TransferDepositFaultRecordedPO("x", 2L, "r", 1L))
      ),
      DeliveryTransferEventPO(
        1,
        DeliveryTransferEventPO.Event.TransferDepositFaultRecorded(TransferDepositFaultRecordedPO("x", 4L, "r", 1L))
      ),
      DeliveryTransferEventPO(
        1,
        DeliveryTransferEventPO.Event.TransferDepositFaultRecorded(TransferDepositFaultRecordedPO("x", 3L, " ", 1L))
      ),
      DeliveryTransferEventPO(
        1,
        DeliveryTransferEventPO.Event.TransferVerificationResolved(
          TransferVerificationResolvedPO("x", "op", "r", 9, 1L)
        )
      ),
      DeliveryTransferEventPO(
        1,
        DeliveryTransferEventPO.Event.TransferVerificationResolved(TransferVerificationResolvedPO("x", " ", "r", 1, 1L))
      ),
      DeliveryTransferEventPO(
        1,
        DeliveryTransferEventPO.Event.TransferVerificationResolved(
          TransferVerificationResolvedPO("x", "op", " ", 1, 1L)
        )
      )
    )
    invalidEventPayloads.foreach { po =>
      intercept[IllegalArgumentException](DeliveryTransferSerializer.eventFromProto(po))
    }
  }

  test("state decoder fails closed on dirty Uninitialized and cross-stage invariant violations (R-34)") {
    val uninitPo = DeliveryTransferSerializer.stateToProto(Uninitialized(transferId))
    val plannedPo = DeliveryTransferSerializer.stateToProto(Planned(planInfoWithUnit, res1, updatedAt))
    val acqPo = DeliveryTransferSerializer.stateToProto(
      Acquiring(planInfoWithUnit, res1, TransferVerificationState.Clear, 1L, updatedAt)
    )
    val transitResPo = DeliveryTransferSerializer.stateToProto(
      InTransit(
        planInfoWithUnit,
        TransferDestBinding.Reserved(res1),
        TransferVerificationState.Clear,
        1L,
        0L,
        updatedAt
      )
    )
    val transitUnbPo = DeliveryTransferSerializer.stateToProto(
      InTransit(
        planInfoWithUnit,
        TransferDestBinding.Unbound(dstLoc1, "lost-lease", updatedAt),
        TransferVerificationState.Clear,
        1L,
        1L,
        updatedAt
      )
    )
    val depPo = DeliveryTransferSerializer.stateToProto(
      Depositing(planInfoWithUnit, res1, custodyKey, TransferVerificationState.Clear, 2L, 0L, updatedAt)
    )
    val delPo = DeliveryTransferSerializer.stateToProto(
      Delivered(
        planInfoWithUnit,
        dstLoc1,
        2L,
        0L,
        TransferTerminalRecord.DeliveredByDeposit("rcpt-1", updatedAt),
        updatedAt
      )
    )
    val abortPo = DeliveryTransferSerializer.stateToProto(
      AbortedAtSource(
        planInfoWithUnit,
        dstLoc1,
        0L,
        0L,
        TransferTerminalRecord.AbortedBeforeUnload("cancel", updatedAt),
        updatedAt
      )
    )

    val invalidSnapshots: Vector[DeliveryTransferStatePO] = Vector(
      uninitPo.copy(transferId = "  "),
      uninitPo.copy(custodyStage = 99),
      uninitPo.copy(destBinding = 2),
      uninitPo.copy(verificationStatus = 2),
      uninitPo.copy(attemptEpoch = 1L),
      uninitPo.copy(divertCount = 1L),
      uninitPo.copy(updatedAtMillis = 10L),
      uninitPo.copy(planInfo = plannedPo.planInfo),
      uninitPo.copy(activeReservation = plannedPo.activeReservation),
      uninitPo.copy(lastDestLocation = Some(dstLoc1.value)),
      uninitPo.copy(unboundReason = Some("dirty")),
      uninitPo.copy(unboundAtMillis = Some(10L)),
      uninitPo.copy(custodyKey = Some(custodyKey.value)),
      uninitPo.copy(faultDetail = Some(TransferFaultDetailPO("dirty", 1L))),
      uninitPo.copy(terminalRecord = delPo.terminalRecord),
      plannedPo.copy(destBinding = 1),
      plannedPo.copy(verificationStatus = 2),
      plannedPo.copy(attemptEpoch = 1L),
      plannedPo.copy(divertCount = 1L),
      plannedPo.copy(planInfo = None),
      plannedPo.copy(activeReservation = None),
      plannedPo.copy(planInfo = plannedPo.planInfo.map(_.copy(transferId = "  "))),
      plannedPo.copy(planInfo = plannedPo.planInfo.map(_.copy(transferId = "other-id"))),
      plannedPo.copy(planInfo = plannedPo.planInfo.map(_.copy(processBatchId = "  "))),
      plannedPo.copy(planInfo = plannedPo.planInfo.map(_.copy(workOrderId = "  "))),
      plannedPo.copy(planInfo = plannedPo.planInfo.map(_.copy(lotId = "  "))),
      plannedPo.copy(planInfo = plannedPo.planInfo.map(_.copy(sourceLocation = "  "))),
      plannedPo.copy(planInfo = plannedPo.planInfo.map(_.copy(conveyanceUnitId = Some("  ")))),
      plannedPo.copy(planInfo = plannedPo.planInfo.map(_.copy(itemCount = 0L))),
      plannedPo.copy(planInfo = plannedPo.planInfo.map(_.copy(amountMinor = -5L))),
      plannedPo.copy(activeReservation = plannedPo.activeReservation.map(_.copy(destLocation = "  "))),
      plannedPo.copy(activeReservation = plannedPo.activeReservation.map(_.copy(reservationId = "  "))),
      plannedPo.copy(activeReservation = plannedPo.activeReservation.map(_.copy(destLocation = srcLoc.value))),
      plannedPo.copy(activeReservation = plannedPo.activeReservation.map(_.copy(leaseExpiresAtMillis = 0L))),
      plannedPo.copy(activeReservation = plannedPo.activeReservation.map(_.copy(leaseExpiresAtMillis = plannedAt))),
      plannedPo.copy(activeReservation =
        plannedPo.activeReservation.map(_.copy(leaseExpiresAtMillis = plannedAt - 1L))
      ),
      acqPo.copy(destBinding = 1),
      acqPo.copy(divertCount = 1L),
      acqPo.copy(attemptEpoch = 2L),
      acqPo.copy(activeReservation = acqPo.activeReservation.map(_.copy(leaseExpiresAtMillis = plannedAt))),
      acqPo.copy(activeReservation = acqPo.activeReservation.map(_.copy(leaseExpiresAtMillis = plannedAt - 1L))),
      acqPo.copy(verificationStatus = 2, attemptEpoch = 2L, faultDetail = None),
      acqPo.copy(
        verificationStatus = 2,
        attemptEpoch = 2L,
        faultDetail = Some(TransferFaultDetailPO("  ", 1L))
      ),
      acqPo.copy(verificationStatus = 9, attemptEpoch = 2L, faultDetail = None),
      acqPo.copy(faultDetail = Some(TransferFaultDetailPO("err", 1L))),
      transitResPo.copy(destBinding = 9),
      transitResPo.copy(divertCount = -1L),
      transitResPo.copy(attemptEpoch = 3L),
      transitResPo.copy(lastDestLocation = Some(dstLoc1.value)),
      transitResPo.copy(activeReservation =
        transitResPo.activeReservation.map(_.copy(leaseExpiresAtMillis = plannedAt))
      ),
      transitResPo.copy(activeReservation =
        transitResPo.activeReservation.map(_.copy(leaseExpiresAtMillis = plannedAt - 1L))
      ),
      transitResPo.copy(
        divertCount = 1L,
        activeReservation = transitResPo.activeReservation.map(_.copy(leaseExpiresAtMillis = 0L))
      ),
      transitResPo.copy(
        divertCount = 1L,
        activeReservation = transitResPo.activeReservation.map(_.copy(leaseExpiresAtMillis = -1L))
      ),
      transitUnbPo.copy(activeReservation = Some(DestinationReservationPO(dstLoc1.value, "r", 10L))),
      transitUnbPo.copy(lastDestLocation = None),
      transitUnbPo.copy(lastDestLocation = Some("  ")),
      transitUnbPo.copy(lastDestLocation = Some(srcLoc.value)),
      transitUnbPo.copy(unboundReason = None),
      transitUnbPo.copy(unboundReason = Some("   ")),
      transitUnbPo.copy(unboundAtMillis = None),
      depPo.copy(destBinding = 1),
      depPo.copy(divertCount = -1L),
      depPo.copy(custodyKey = None),
      depPo.copy(custodyKey = Some("  ")),
      depPo.copy(attemptEpoch = 1L),
      depPo.copy(activeReservation = depPo.activeReservation.map(_.copy(leaseExpiresAtMillis = plannedAt))),
      depPo.copy(activeReservation = depPo.activeReservation.map(_.copy(leaseExpiresAtMillis = plannedAt - 1L))),
      depPo.copy(
        divertCount = 1L,
        activeReservation = depPo.activeReservation.map(_.copy(leaseExpiresAtMillis = 0L))
      ),
      depPo.copy(
        divertCount = 1L,
        activeReservation = depPo.activeReservation.map(_.copy(leaseExpiresAtMillis = -1L))
      ),
      delPo.copy(destBinding = 2),
      delPo.copy(verificationStatus = 2),
      delPo.copy(divertCount = -1L),
      delPo.copy(lastDestLocation = None),
      delPo.copy(lastDestLocation = Some("  ")),
      delPo.copy(lastDestLocation = Some(srcLoc.value)),
      delPo.copy(terminalRecord = None),
      delPo.copy(activeReservation = plannedPo.activeReservation),
      delPo.copy(custodyKey = Some(custodyKey.value)),
      delPo.copy(faultDetail = Some(TransferFaultDetailPO("dirty", 1L))),
      delPo.copy(unboundReason = Some("dirty")),
      delPo.copy(unboundAtMillis = Some(10L)),
      delPo.copy(attemptEpoch = 1L),
      delPo.copy(attemptEpoch = 3L),
      delPo.copy(terminalRecord =
        Some(
          TransferTerminalRecordPO(
            kind = 1,
            reason = "corrupt-reason",
            depositReceiptId = Some("rcpt-1"),
            completedAtMillis = 1L
          )
        )
      ),
      delPo.copy(terminalRecord =
        Some(
          TransferTerminalRecordPO(
            kind = 1,
            reason = "   ",
            depositReceiptId = Some("rcpt-1"),
            completedAtMillis = 1L
          )
        )
      ),
      delPo.copy(terminalRecord =
        Some(
          TransferTerminalRecordPO(
            kind = 1,
            reason = "",
            depositReceiptId = None,
            completedAtMillis = 1L
          )
        )
      ),
      delPo.copy(terminalRecord =
        Some(
          TransferTerminalRecordPO(
            kind = 1,
            reason = "",
            depositReceiptId = Some("  "),
            completedAtMillis = 1L
          )
        )
      ),
      delPo.copy(terminalRecord =
        Some(
          TransferTerminalRecordPO(
            kind = 1,
            reason = "",
            operatorId = Some("op"),
            depositReceiptId = Some("rcpt-1"),
            completedAtMillis = 1L
          )
        )
      ),
      delPo.copy(terminalRecord =
        Some(
          TransferTerminalRecordPO(
            kind = 1,
            reason = "",
            depositReceiptId = Some("rcpt-1"),
            verificationResolution = Some(1),
            completedAtMillis = 1L
          )
        )
      ),
      delPo.copy(terminalRecord = Some(TransferTerminalRecordPO(kind = 2, reason = "wrong", completedAtMillis = 1L))),
      delPo.copy(
        terminalRecord = Some(
          TransferTerminalRecordPO(
            kind = 3,
            reason = "wrong-res",
            operatorId = Some("op"),
            verificationResolution = Some(2),
            completedAtMillis = 1L
          )
        )
      ),
      delPo.copy(
        terminalRecord = Some(
          TransferTerminalRecordPO(
            kind = 3,
            reason = "ok-reason",
            operatorId = None,
            verificationResolution = Some(1),
            completedAtMillis = 1L
          )
        )
      ),
      delPo.copy(
        terminalRecord = Some(
          TransferTerminalRecordPO(
            kind = 3,
            reason = "ok-reason",
            operatorId = Some("  "),
            verificationResolution = Some(1),
            completedAtMillis = 1L
          )
        )
      ),
      delPo.copy(
        terminalRecord = Some(
          TransferTerminalRecordPO(
            kind = 3,
            reason = "  ",
            operatorId = Some("op"),
            verificationResolution = Some(1),
            completedAtMillis = 1L
          )
        )
      ),
      delPo.copy(
        terminalRecord = Some(
          TransferTerminalRecordPO(
            kind = 3,
            reason = "ok-reason",
            operatorId = Some("op"),
            verificationResolution = None,
            completedAtMillis = 1L
          )
        )
      ),
      delPo.copy(
        terminalRecord = Some(
          TransferTerminalRecordPO(
            kind = 3,
            reason = "ok-reason",
            operatorId = Some("op"),
            verificationResolution = Some(9),
            completedAtMillis = 1L
          )
        )
      ),
      delPo.copy(
        terminalRecord = Some(
          TransferTerminalRecordPO(
            kind = 3,
            reason = "ok-reason",
            operatorId = Some("op"),
            depositReceiptId = Some("rcpt-1"),
            verificationResolution = Some(1),
            completedAtMillis = 1L
          )
        )
      ),
      delPo.copy(terminalRecord =
        Some(TransferTerminalRecordPO(kind = 9, reason = "bad-kind", completedAtMillis = 1L))
      ),
      abortPo.copy(attemptEpoch = 1L),
      abortPo.copy(attemptEpoch = 0L, divertCount = 1L),
      abortPo.copy(
        terminalRecord = Some(TransferTerminalRecordPO(kind = 2, reason = "  ", completedAtMillis = 1L))
      ),
      abortPo.copy(
        terminalRecord = Some(
          TransferTerminalRecordPO(kind = 2, reason = "cancel", operatorId = Some("op"), completedAtMillis = 1L)
        )
      ),
      abortPo.copy(
        terminalRecord = Some(
          TransferTerminalRecordPO(kind = 2, reason = "cancel", depositReceiptId = Some("rcpt"), completedAtMillis = 1L)
        )
      ),
      abortPo.copy(
        terminalRecord = Some(
          TransferTerminalRecordPO(
            kind = 2,
            reason = "cancel",
            verificationResolution = Some(2),
            completedAtMillis = 1L
          )
        )
      ),
      abortPo.copy(
        attemptEpoch = 0L,
        terminalRecord = Some(
          TransferTerminalRecordPO(
            kind = 3,
            reason = "mismatch",
            operatorId = Some("op"),
            verificationResolution = Some(2),
            completedAtMillis = 1L
          )
        )
      ),
      abortPo.copy(
        attemptEpoch = 2L,
        terminalRecord = Some(
          TransferTerminalRecordPO(
            kind = 3,
            reason = "wrong-res",
            operatorId = Some("op"),
            verificationResolution = Some(1),
            completedAtMillis = 1L
          )
        )
      ),
      abortPo.copy(
        attemptEpoch = 2L,
        terminalRecord = Some(
          TransferTerminalRecordPO(
            kind = 1,
            reason = "",
            depositReceiptId = Some("rcpt-1"),
            completedAtMillis = 1L
          )
        )
      ),
      abortPo.copy(attemptEpoch = 2L)
    )

    invalidSnapshots.foreach { po =>
      intercept[IllegalArgumentException](DeliveryTransferSerializer.stateFromProto(po))
    }
  }
}

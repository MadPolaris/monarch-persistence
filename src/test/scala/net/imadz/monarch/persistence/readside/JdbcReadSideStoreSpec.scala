package net.imadz.monarch.persistence.readside

import net.imadz.monarch.domain._
import org.scalatest.funsuite.AnyFunSuite

import java.nio.file.{Files, Path}
import java.util.concurrent.{Callable, Executors, TimeUnit}
import scala.jdk.CollectionConverters._

final class JdbcReadSideStoreSpec extends AnyFunSuite {

  private val BaseTs = 1700000000000L

  private def h2FileUrl(dir: Path, name: String = "monarch"): String =
    s"jdbc:h2:file:${dir.resolve(name).toAbsolutePath.toString};MODE=PostgreSQL;DATABASE_TO_LOWER=TRUE;DEFAULT_NULL_ORDERING=HIGH"

  private def defaultSettings(retentionDays: Int = 30, maxTokenAudit: Int = 50): ReadSideProjectionSettings =
    ReadSideProjectionSettings
      .create(
        timelineRetentionDays = retentionDays,
        batchCommitSize = 100,
        jdbcConnectionTimeoutMillis = 5000,
        maxTokenAuditRetained = maxTokenAudit,
        jdbcPoolMaxSize = 4,
        jdbcDialect = JdbcSqlDialect.H2
      )
      .fold(err => fail(s"Invalid settings: $err"), identity)

  /** Populates strictly non-zero, non-empty, mutually distinct sentinel values across all 7 tables & metadata (R-11).
    */
  private def buildRichSentinelState(witnessBreachFlags: Boolean = true): ReadSideProjectionState = {
    val woId = WorkOrderId("wo-sentinel-11")
    val origLotId = OriginalLotId("lot-orig-sentinel-22")
    val lotId = LotId("lot-sentinel-23")
    val areaId = AreaId("area-sentinel-33")
    val eqId = EquipmentId("eq-sentinel-44")
    val eabId = EquipmentAreaBatchId("eab-sentinel-55")
    val pbId = ProcessBatchId("pb-sentinel-66")
    val nodeA = NodeId("node-sentinel-a")
    val nodeB = NodeId("node-sentinel-b")
    val holdId = HoldId("hold-sentinel-77")
    val bpHoldId = HoldId("hold-bp-sentinel-78")
    val branchId = BranchId("br-sentinel-88")
    val parentBranchId = BranchId("br-parent-87")
    val forkId = ForkId("fk-sentinel-99")
    val execTokId = ExecutionTokenId("et-sentinel-100")

    val wo = WorkOrderView(
      workOrderId = woId,
      activationKey = "ak-sentinel-1",
      paramFingerprint = "fp-sentinel-2",
      parentActivationKey = Some("ak-parent-0"),
      phase = ReadSideConstants.PhaseActive,
      terminalReceiptRef = Some("rcpt-sentinel-3"),
      totalRegisteredItems = 100L,
      scannedItems = 70L,
      unscannedItems = 30L,
      dispatchedItems = 60L,
      businessRejectedItems = 10L,
      completedItems = 25L,
      failedItems = 5L,
      uncertainHeldItems = 8L,
      inFlightItems = 12L,
      pendingBreakpointItems = 10L,
      totalRegisteredAmountMinor = 10000L,
      scannedAmountMinor = 7000L,
      unscannedAmountMinor = 3000L,
      dispatchedAmountMinor = 6000L,
      businessRejectedAmountMinor = 1000L,
      completedAmountMinor = 2500L,
      failedAmountMinor = 500L,
      uncertainHeldAmountMinor = 800L,
      inFlightAmountMinor = 1200L,
      pendingBreakpointAmountMinor = 1000L,
      conwipMaxInFlightItems = 50L,
      conwipMaxInFlightBytes = Some(8192L),
      conwipActiveWipBytes = 2048L,
      feederCursorSortKey = "sort-key-42",
      feederCursorEpoch = 7L,
      feederBlockedBy = ReadSideConstants.FeederBlockedConwip,
      updatedAtMillis = BaseTs + 101L,
      lastGlobalSeq = 42L,
      totalRegisteredItemsKnown = false,
      totalRegisteredAmountKnown = false
    )

    val lot = LotView(
      workOrderId = woId,
      originalLotId = origLotId,
      lotId = lotId,
      lotPhase = ReadSideConstants.PhaseActive,
      totalItems = 60L,
      totalAmountMinor = 6000L,
      completedItems = 25L,
      failedItems = 5L,
      uncertainItems = 8L,
      inFlightItems = 12L,
      pendingBreakpointItems = 10L,
      completedAmountMinor = 2500L,
      failedAmountMinor = 500L,
      uncertainAmountMinor = 800L,
      inFlightAmountMinor = 1200L,
      pendingBreakpointAmountMinor = 1000L,
      awaitingToken = true,
      activeHolds = Vector(
        HoldSummaryDto(holdId, "RISK_HOLD", "judge-1", "rv-1", isBreakpoint = false, BaseTs + 50L),
        HoldSummaryDto(bpHoldId, "BREAKPOINT", "judge-bp", "rv-bp", isBreakpoint = true, BaseTs + 51L)
      ),
      activeNodes = Set(nodeA, nodeB),
      activeProcessBatches = Vector(
        ProcessBatchRow(
          pbId,
          nodeA,
          Some(areaId),
          12L,
          1200L,
          execTokId,
          isDecisionPoint = true,
          countsTowardConservation = true
        ),
        ProcessBatchRow(
          ProcessBatchId("pb-sentinel-side"),
          nodeB,
          Some(areaId),
          4L,
          400L,
          execTokId,
          isDecisionPoint = false,
          countsTowardConservation = false
        )
      ),
      pendingBreakpoints = Vector(
        PendingBreakpointRow(
          bpHoldId,
          Vector(bpHoldId),
          Vector("rule-1"),
          nodeA,
          nodeB,
          10L,
          1000L,
          countsTowardConservation = true,
          BaseTs + 52L,
          ReadSideConstants.EscalationRemind15m
        ),
        PendingBreakpointRow(
          HoldId("hold-bp-side"),
          Vector(HoldId("hold-bp-side")),
          Vector("rule-side"),
          nodeA,
          nodeB,
          3L,
          300L,
          countsTowardConservation = false,
          BaseTs + 53L,
          ReadSideConstants.EscalationNormal
        )
      ),
      historySummary = Map(
        nodeA -> NodeSummaryDto(nodeA, 3L, 25L, 5L, 8L, BaseTs + 10L, BaseTs + 90L)
      ),
      updatedAtMillis = BaseTs + 102L,
      lastGlobalSeq = 42L
    )

    val cp = ControlPlaneView(
      singletonId = ReadSideConstants.ControlPlaneSingletonId,
      systemGeneration = 9L,
      workOrderGenerations = Map(woId -> 4L),
      lotGenerations = Map(lotId -> 5L),
      areaGenerations = Map(areaId -> 6L),
      excludedAreas = Set(AreaId("area-excluded-1")),
      activeBarrier = Some(
        RotationBarrierDto(
          scope = "system",
          targetGeneration = 10L,
          expectedAreas = Set(areaId, AreaId("area-2")),
          ackedAreas = Set(areaId),
          phase = ReadSideConstants.BarrierPhaseStuck,
          initiatedAtMillis = BaseTs + 20L,
          stuckAtMillis = Some(BaseTs + 30L),
          escalatedAtMillis = Some(BaseTs + 40L),
          operatorId = "op-cp-1",
          reason = "rotation-drill"
        )
      ),
      maxIssuedExpiresAtMillis = Map("lot:wo-sentinel-11:lot-sentinel-23" -> (BaseTs + 60000L)),
      issuedTokenAudits = Vector(
        TokenAuditDto(
          tokenFingerprintSha256 = "sha256-sentinel-abc123",
          issuerId = "issuer-cp",
          keyId = "kid-v1",
          scopeSummary = "lot:wo-sentinel-11:lot-sentinel-23",
          generationsSummary = "sys=9,wo=4,lot=5,area=6",
          expiresAtMillis = BaseTs + 60000L,
          issuedAtMillis = BaseTs + 10L,
          operatorId = "op-tok-1",
          reason = "issue-for-lot"
        )
      ),
      breakpointRules = Vector(
        BreakpointRuleDto(
          ruleId = BreakpointRuleId("rule-bp-1"),
          workOrderId = woId,
          lotIds = Set(lotId),
          targetNodes = Set(nodeB),
          judgeId = "judge-bp",
          ruleVersion = "rv-bp-2",
          createdAtMillis = BaseTs + 15L
        )
      ),
      updatedAtMillis = BaseTs + 103L,
      lastGlobalSeq = 42L
    )

    val area = EquipmentAreaView(
      areaId = areaId,
      maxItems = 100L,
      maxBytes = 16384L,
      maxBatchItems = 50L,
      maxConcurrentBatches = 4,
      allocatedItems = 20L,
      queuedItems = 8L,
      inFlightItems = 12L,
      usedBytes = 4096L,
      queuedBatches = Vector(
        AreaQueuedBatchRow(ProcessBatchId("pb-q-1"), woId, lotId, 8L, 1024L)
      ),
      units = Vector(
        EquipmentUnitRow(
          equipmentId = eqId,
          areaId = areaId,
          executionState = ReadSideConstants.ExecRunning,
          occupancyPhase = ReadSideConstants.OccOccupied,
          activeAreaBatchId = Some(eabId),
          taskRunEpoch = 3L,
          transitionEpoch = 5L,
          externalTicketRef = Some("ext-tkt-99"),
          heartbeatLost = true,
          heartbeatLostReason = Some("hb-timeout"),
          verificationRequired = true,
          verificationReason = Some("START_UNCERTAIN"),
          keepAliveAlert = true,
          pendingOutboxCount = 2,
          lastProvenanceAnchor = Some(
            ProvenanceAnchorDto(
              equipmentId = eqId,
              areaId = areaId,
              equipmentAreaBatchId = eabId,
              enteredAtMillis = BaseTs + 60L,
              departedAtMillis = Some(BaseTs + 80L)
            )
          )
        )
      ),
      updatedAtMillis = BaseTs + 104L,
      lastGlobalSeq = 42L
    )

    val tl1 = TimelineView(
      globalSeq = 41L,
      occurredAtMillis = BaseTs + 95L,
      correlationId = woId.value,
      lane = TimelineLane.Physical,
      aggregateType = AggregateKind.EquipmentHostName,
      aggregateId = eqId.value,
      eventType = P0EventRegistry.HostStarted,
      summary = "host-started",
      workOrderId = Some(woId.value),
      originalLotId = Some(origLotId.value),
      lotId = Some(lotId.value),
      equipmentId = Some(eqId.value),
      areaId = Some(areaId.value),
      equipmentAreaBatchId = Some(eabId.value),
      operatorId = Some("op-1"),
      reason = Some("reason-1")
    )
    val tl2 = TimelineView(
      globalSeq = 42L,
      occurredAtMillis = BaseTs + 100L,
      correlationId = woId.value,
      lane = TimelineLane.Control,
      aggregateType = AggregateKind.ControlPlaneName,
      aggregateId = ReadSideConstants.ControlPlaneSingletonId,
      eventType = P0EventRegistry.CpRotationInitiated,
      summary = "cp-rot",
      workOrderId = Some(woId.value),
      originalLotId = None,
      lotId = None,
      equipmentId = None,
      areaId = Some(areaId.value),
      equipmentAreaBatchId = None,
      operatorId = Some("op-cp"),
      reason = Some("drill")
    )

    val vio = InvariantViolationView(
      violationId = "vio-42-1",
      invariantCode = ReadSideConstants.InvariantI3,
      severity = ReadSideConstants.FatalHaltSeverity,
      globalSeq = 42L,
      aggregateType = AggregateKind.EquipmentManagerName,
      aggregateId = areaId.value,
      expectedFormula = "allocated == queued + inFlight",
      actualValuesJson = """{"allocated":20}""",
      detectedAtMillis = BaseTs + 105L,
      projectionHalted = true
    )

    val edge = SplitMergeEdge(
      edgeId = "edge-42",
      workOrderId = woId,
      originalLotId = origLotId,
      edgeKind = SplitMergeEdgeKind.Split,
      fromIds = Vector(parentBranchId.value),
      toIds = Vector(branchId.value),
      forkId = Some(forkId),
      nodeId = Some(nodeA),
      areaId = Some(areaId),
      itemCount = 60L,
      amountMinor = 6000L,
      countsTowardConservation = true,
      occurredAtMillis = BaseTs + 70L,
      globalSeq = 42L
    )
    val sideEdge = SplitMergeEdge(
      edgeId = "edge-42-side",
      workOrderId = woId,
      originalLotId = origLotId,
      edgeKind = SplitMergeEdgeKind.GroupingLoad,
      fromIds = Vector(pbId.value),
      toIds = Vector(eabId.value),
      forkId = None,
      nodeId = Some(nodeB),
      areaId = Some(areaId),
      itemCount = 12L,
      amountMinor = 0L,
      countsTowardConservation = false,
      occurredAtMillis = BaseTs + 71L,
      globalSeq = 42L
    )

    val branch = BranchView(
      workOrderId = woId,
      originalLotId = origLotId,
      branchId = branchId,
      executionTokenId = execTokId,
      parentBranchId = Some(parentBranchId),
      forkId = Some(forkId),
      currentNodeId = nodeA,
      status = ReadSideConstants.BranchStatusHeld,
      itemCount = 30L,
      amountMinor = 3000L,
      countsTowardConservation = true,
      updatedAtMillis = BaseTs + 66L
    )
    val termBranchId = BranchId("br-sentinel-term-89")
    val termBranch = BranchView(
      workOrderId = woId,
      originalLotId = origLotId,
      branchId = termBranchId,
      executionTokenId = execTokId,
      parentBranchId = Some(parentBranchId),
      forkId = Some(forkId),
      currentNodeId = nodeB,
      status = ReadSideConstants.BranchStatusCompleted,
      itemCount = 30L,
      amountMinor = 3000L,
      countsTowardConservation = true,
      updatedAtMillis = BaseTs + 67L
    )
    val sideBranchId = BranchId("br-sentinel-side-90")
    val sideBranch = BranchView(
      workOrderId = woId,
      originalLotId = origLotId,
      branchId = sideBranchId,
      executionTokenId = execTokId,
      parentBranchId = Some(parentBranchId),
      forkId = Some(forkId),
      currentNodeId = nodeB,
      status = ReadSideConstants.BranchStatusActive,
      itemCount = 4L,
      amountMinor = 400L,
      countsTowardConservation = false,
      updatedAtMillis = BaseTs + 68L
    )

    val witness = InvariantWitnessState(
      feedbackAckReleasedCapacity = witnessBreachFlags,
      pbSumOrLotIdBroken = witnessBreachFlags,
      authGenIsolationBroken = witnessBreachFlags,
      multiHoldOrthogonalityBroken = witnessBreachFlags,
      decisionPointDefaultSucceeded = witnessBreachFlags,
      threeTimestampOrIdleBroken = witnessBreachFlags,
      activationOrTombstoneBroken = witnessBreachFlags,
      pbLotIdMap = Map(pbId.value -> lotId.value),
      activationFingerprints = Map("ak-sentinel-1" -> "fp-sentinel-2"),
      activationWorkOrderIds = Map("ak-sentinel-1" -> woId.value),
      terminalWorkOrderIds = Set("wo-done-1"),
      terminalLotIds = Set("lot-done-1"),
      activeAreaBatches = Map(
        areaId -> Map(
          eabId -> ActiveAreaBatchWitness(
            itemCount = 12L,
            byteSize = 3072L,
            heldForVerification = true,
            processBatchIds = Vector(pbId)
          )
        )
      ),
      invalidatedTaskEpochs = Map(eqId -> Set(2L)),
      hostAuthGenByUnit = Map(eqId -> Map("system" -> 7L)),
      hostStartGenByUnit = Map(eqId -> Map("system" -> 6L)),
      areaSyncedGenByScope = Map(areaId -> Map(s"area:${areaId.value}" -> 7L)),
      hostCompletedAtByUnit = Map(eqId -> (BaseTs + 85L))
    )

    ReadSideProjectionState(
      lifecycle = ProjectionLifecycle.Running,
      activeSlot = BlueGreenSlot.Blue,
      journalCursor = JournalCursorStatus.CaughtUp,
      lastGlobalSeq = 42L,
      aggregateVersions = Map("wo-1" -> 5L, "lot-1" -> 12L),
      workOrders = Map(woId -> wo),
      lots = Map(origLotId -> lot),
      controlPlane = cp,
      areas = Map(areaId -> area),
      timeline = Vector(tl1, tl2),
      violations = Vector(vio),
      splitMergeEdges = Vector(edge, sideEdge),
      branches = Map(branchId -> branch, termBranchId -> termBranch, sideBranchId -> sideBranch),
      sideBranchCount = 3L,
      groupingLoadCount = 4L,
      invariantWitness = witness
    )
  }

  test(
    "JdbcReadSideStore (H2 PostgreSQL mode via HikariCP) round-trips all 7 read tables, metadata, and witness with non-zero sentinels across reopen"
  ) {
    val tmpDir: Path = Files.createTempDirectory("monarch-jdbc-roundtrip-")
    val url = h2FileUrl(tmpDir)
    val settings = defaultSettings()
    val expected = buildRichSentinelState()

    val store1 =
      JdbcReadSideStore.openJdbc(url, "sa", "", settings, autoCreateTables = true).fold(e => fail(s"$e"), identity)
    try {
      assert(store1.activeSlot() == Right(BlueGreenSlot.Blue))
      assert(store1.dialect == JdbcSqlDialect.H2)
      assert(store1.saveState(expected) == Right(()))
    } finally {
      store1.close()
    }

    val store2 = JdbcReadSideStore.openJdbc(url, "sa", "", settings).fold(e => fail(s"$e"), identity)
    try {
      val loaded = store2.loadState().fold(e => fail(s"$e"), identity)
      assert(loaded == expected)

      val woId = expected.workOrders.keys.head
      val origLotId = expected.lots.keys.head
      val areaId = expected.areas.keys.head
      assert(store2.getWorkOrder(woId) == Right(Some(expected.workOrders(woId))))
      assert(store2.listWorkOrders(10, 0) == Right(Vector(expected.workOrders(woId))))
      assert(store2.getLot(origLotId) == Right(Some(expected.lots(origLotId))))
      assert(store2.listLotsByWorkOrder(woId, 10, 0) == Right(Vector(expected.lots(origLotId))))
      assert(store2.getControlPlane() == Right(expected.controlPlane))
      assert(store2.getEquipmentArea(areaId) == Right(Some(expected.areas(areaId))))
      assert(store2.listEquipmentAreas() == Right(Vector(expected.areas(areaId))))
      assert(store2.queryTimelineByCorrelation(woId.value, 41L, 10) == Right(expected.timeline))
      assert(
        store2.queryTimelineByAggregate(ReadSideConstants.ControlPlaneSingletonId, 41L, 10) == Right(
          Vector(expected.timeline(1))
        )
      )
      assert(store2.listViolations(10, 0) == Right(expected.violations))
      assert(
        store2.listBranchesByLot(origLotId, 10, 0) == Right(
          (expected.splitMergeEdges, expected.branches.values.toVector.sortBy(_.branchId.value))
        )
      )
      assert(store2.pruneTimelineOlderThan(BaseTs + 98L) == Right(1))
      assert(store2.queryTimelineByCorrelation(woId.value, 0L, 10) == Right(Vector(expected.timeline(1))))
      assert(
        store2.listWorkOrders(0, 0) == Left(CoreRejectCodes.harmless(ReadSideRejectCodes.InvalidReadSideSettings))
      )
      assert(
        store2.queryTimelineByCorrelation(woId.value, -1L, 10) == Left(
          CoreRejectCodes.harmless(ReadSideRejectCodes.InvalidReadSideSettings)
        )
      )
    } finally {
      store2.close()
    }
  }

  test(
    "JdbcReadSideStore atomic ACID blue-green slot swap switches Blue -> Green -> Blue, verifies shadow invariants, and discards incomplete shadow"
  ) {
    val tmpDir: Path = Files.createTempDirectory("monarch-jdbc-bluegreen-")
    val url = h2FileUrl(tmpDir)
    val settings = defaultSettings()
    val store =
      JdbcReadSideStore.openJdbc(url, "sa", "", settings, autoCreateTables = true).fold(e => fail(s"$e"), identity)
    try {
      val blueState = buildRichSentinelState(witnessBreachFlags = false)
      assert(store.saveState(blueState) == Right(()))
      assert(store.activeSlot() == Right(BlueGreenSlot.Blue))

      // Unprepared shadow slot fails verification & commit
      assert(store.verifyShadowSlot() == Right(false))
      assert(store.commitBlueGreenSwap() == Left(CoreRejectCodes.harmless(ReadSideRejectCodes.StoreFailure)))

      // Shadow ready while active slot is still Running (NOT Rebuilding) MUST fail closed on commitBlueGreenSwap!
      assert(store.prepareShadowSlot() == Right(BlueGreenSlot.Green))
      val greenState = blueState.copy(activeSlot = BlueGreenSlot.Green, lastGlobalSeq = 99L)
      assert(store.writeShadowState(greenState) == Right(()))
      assert(store.verifyShadowSlot() == Right(true))
      assert(store.commitBlueGreenSwap() == Left(CoreRejectCodes.harmless(ReadSideRejectCodes.StoreFailure)))
      assert(store.activeSlot() == Right(BlueGreenSlot.Blue))

      // Start audited shadow rebuild (marks Blue Rebuilding/Building and clears Green)
      val (startCur, startShadow, startStatus) =
        store.startShadowRebuild("op-test", "swap-drill").fold(e => fail(s"$e"), identity)
      assert(startCur == BlueGreenSlot.Blue)
      assert(startShadow == BlueGreenSlot.Green)
      assert(
        startStatus == ReadSideServingStatus(
          BlueGreenSlot.Blue,
          ProjectionLifecycle.Rebuilding(None, ShadowBuildStatus.Building, "op-test", "swap-drill"),
          42L,
          Some(BlueGreenSlot.Green)
        )
      )

      // Broken / Halted / Stale shadow MUST fail verifyShadowSlot, markShadowReady & commitBlueGreenSwap fail-closed!
      val brokenShadow = buildRichSentinelState(witnessBreachFlags = true).copy(activeSlot = BlueGreenSlot.Green)
      assert(store.writeShadowState(brokenShadow) == Right(()))
      assert(store.verifyShadowSlot() == Right(false))
      assert(
        store.markShadowReady() == Left(
          CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionShadowVerificationFailed)
        )
      )
      assert(store.commitBlueGreenSwap() == Left(CoreRejectCodes.harmless(ReadSideRejectCodes.StoreFailure)))

      val haltedShadow = greenState.copy(lifecycle = ProjectionLifecycle.Halted(HaltCause.InvariantViolation))
      assert(store.writeShadowState(haltedShadow) == Right(()))
      assert(store.verifyShadowSlot() == Right(false))
      assert(
        store.markShadowReady() == Left(
          CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionShadowVerificationFailed)
        )
      )
      assert(store.commitBlueGreenSwap() == Left(CoreRejectCodes.harmless(ReadSideRejectCodes.StoreFailure)))

      val staleShadow = greenState.copy(lastGlobalSeq = blueState.lastGlobalSeq - 1L)
      assert(store.writeShadowState(staleShadow) == Right(()))
      assert(store.verifyShadowSlot() == Right(false))
      assert(
        store.markShadowReady() == Left(
          CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionShadowVerificationFailed)
        )
      )
      assert(store.commitBlueGreenSwap() == Left(CoreRejectCodes.harmless(ReadSideRejectCodes.StoreFailure)))

      assert(store.discardShadowSlot() == Right(()))
      assert(store.verifyShadowSlot() == Right(false))
      assert(store.activeSlot() == Right(BlueGreenSlot.Blue))

      // Clean Green shadow with watermark >= current: MUST fail commitBlueGreenSwap while Building, then succeed after markShadowReady!
      assert(store.writeShadowState(greenState) == Right(()))
      assert(store.verifyShadowSlot() == Right(true))
      assert(store.commitBlueGreenSwap() == Left(CoreRejectCodes.harmless(ReadSideRejectCodes.StoreFailure)))
      val markedGreen = store.markShadowReady(BlueGreenSlot.Blue).fold(e => fail(s"$e"), identity)
      assert(
        markedGreen.lifecycle == ProjectionLifecycle.Rebuilding(
          None,
          ShadowBuildStatus.Ready,
          "op-test",
          "swap-drill"
        )
      )
      assert(store.commitBlueGreenSwap() == Right(BlueGreenSlot.Green))
      assert(store.activeSlot() == Right(BlueGreenSlot.Green))
      assert(store.loadState().map(_.lastGlobalSeq) == Right(99L))
      assert(store.loadState().map(_.activeSlot) == Right(BlueGreenSlot.Green))
    } finally {
      store.close()
    }

    // Reopen must see Green active slot durably persisted in monarch_rs_active_slot
    val reopened = JdbcReadSideStore.openJdbc(url, "sa", "", settings).fold(e => fail(s"$e"), identity)
    try {
      assert(reopened.activeSlot() == Right(BlueGreenSlot.Green))
      assert(reopened.loadState().map(_.lastGlobalSeq) == Right(99L))

      // Swap back Green -> Blue
      val (backCur, backShadow, backStatus) =
        reopened.startShadowRebuild("op-test", "swap-back").fold(e => fail(s"$e"), identity)
      assert(backCur == BlueGreenSlot.Green)
      assert(backShadow == BlueGreenSlot.Blue)
      assert(backStatus.servingSlot == BlueGreenSlot.Green && backStatus.rebuildTargetSlot == Some(BlueGreenSlot.Blue))
      val backToBlue = buildRichSentinelState(witnessBreachFlags = false)
        .copy(activeSlot = BlueGreenSlot.Blue, lastGlobalSeq = 120L)
      assert(reopened.writeShadowState(backToBlue) == Right(()))
      assert(reopened.verifyShadowSlot() == Right(true))
      val markedBack = reopened.markShadowReady(BlueGreenSlot.Green).fold(e => fail(s"$e"), identity)
      assert(
        markedBack.lifecycle == ProjectionLifecycle.Rebuilding(None, ShadowBuildStatus.Ready, "op-test", "swap-back")
      )
      assert(reopened.commitBlueGreenSwap() == Right(BlueGreenSlot.Blue))
      assert(reopened.activeSlot() == Right(BlueGreenSlot.Blue))
      assert(reopened.loadState().map(_.lastGlobalSeq) == Right(120L))
    } finally {
      reopened.close()
    }
  }

  test("JdbcReadSideStore persists multiple foldReadTable timeline rows sharing lastGlobalSeq without PK collision") {
    val tmpDir: Path = Files.createTempDirectory("monarch-jdbc-timeline-dupseq-")
    val url = h2FileUrl(tmpDir)
    val settings = defaultSettings()
    val store =
      JdbcReadSideStore.openJdbc(url, "sa", "", settings, autoCreateTables = true).fold(e => fail(s"$e"), identity)
    try {
      val base = buildRichSentinelState(witnessBreachFlags = false)
      val woId = base.workOrders.keys.head
      val cmd1 = FoldReadTableCommand(
        tableKind = FoldTableKind.WorkOrderView,
        targetId = woId.value,
        expectedIdentity = woId.value,
        targetEntryExists = true,
        storedFlagMatches = true,
        countsTowardConservation = false,
        deltaItems = 1L,
        deltaAmountMinor = 100L,
        deltaBytes = 0L,
        zeroItemProcessBatch = false,
        lotIdMutatedOnGrouping = false,
        occurredAtMillis = BaseTs + 201L
      )
      val cmd2 = cmd1.copy(occurredAtMillis = BaseTs + 202L)
      val after1 = ReadSideFold.foldReadTable(base, cmd1) match {
        case ProjectionOutcome.SucceededEmpty(next) => next
        case other => fail(s"Unexpected $other")
      }
      val after2 = ReadSideFold.foldReadTable(after1, cmd2) match {
        case ProjectionOutcome.SucceededEmpty(next) => next
        case other => fail(s"Unexpected $other")
      }
      assert(after2.timeline.size == base.timeline.size + 2)
      assert(after2.timeline.takeRight(2).map(_.globalSeq) == Vector(base.lastGlobalSeq, base.lastGlobalSeq))
      assert(store.saveState(after2) == Right(()))
      val reloaded = store.loadState().fold(e => fail(s"$e"), identity)
      assert(reloaded.timeline == after2.timeline)
    } finally {
      store.close()
    }
  }

  test("JdbcReadSideStore fails closed on corrupt lifecycle metadata, invalid active_slot, and invalid view enums") {
    val tmpDir: Path = Files.createTempDirectory("monarch-jdbc-corrupt-meta-")
    val url = h2FileUrl(tmpDir)
    val settings = defaultSettings()
    val store =
      JdbcReadSideStore.openJdbc(url, "sa", "", settings, autoCreateTables = true).fold(e => fail(s"$e"), identity)
    try {
      val base = buildRichSentinelState(witnessBreachFlags = false)
      val storeFailure = Left(CoreRejectCodes.harmless(ReadSideRejectCodes.StoreFailure))

      def corruptAndCheck(sql: String): Unit = {
        assert(store.saveState(base) == Right(()))
        val conn = store.dataSource.getConnection()
        try {
          val st = conn.createStatement()
          try {
            val _ = st.executeUpdate(sql)
          } finally {
            st.close()
          }
        } finally {
          conn.close()
        }
        assert(store.loadState() == storeFailure, s"Expected StoreFailure after: $sql")
      }

      corruptAndCheck("UPDATE monarch_rs_projection_meta SET projection_phase = 'Running', halt_reason = 'SequenceGap'")
      corruptAndCheck("UPDATE monarch_rs_projection_meta SET projection_phase = 'Halted', halt_reason = 'None'")
      corruptAndCheck("UPDATE monarch_rs_projection_meta SET projection_phase = 'UnknownPhase'")
      corruptAndCheck("UPDATE monarch_rs_projection_meta SET active_slot = 'Purple'")
      corruptAndCheck("UPDATE monarch_rs_projection_meta SET active_slot = 'Green'")
      corruptAndCheck("UPDATE monarch_rs_projection_meta SET aggregate_versions_json = 'not-json'")
      corruptAndCheck("UPDATE monarch_rs_work_order_view SET payload_json = '{\"phase\":\"Bogus\"}'")
      corruptAndCheck("UPDATE monarch_rs_lot_view SET payload_json = '{\"lotPhase\":\"Bogus\"}'")
      corruptAndCheck("UPDATE monarch_rs_branch_view SET payload_json = '{\"status\":\"Bogus\"}'")
      corruptAndCheck("UPDATE monarch_rs_invariant_violation_view SET payload_json = '{\"severity\":\"WARN\"}'")

      // Corrupt or missing active_slot MUST fail closed on activeSlot() (zero silent Blue fallback!)
      corruptAndCheck("UPDATE monarch_rs_active_slot SET active_slot = 'Purple' WHERE pointer_id = 'active-slot'")
      assert(store.activeSlot() == storeFailure)
      val c = store.dataSource.getConnection()
      try {
        val st = c.createStatement()
        try {
          val _ = st.executeUpdate("DELETE FROM monarch_rs_active_slot")
        } finally st.close()
      } finally c.close()
      assert(store.activeSlot() == storeFailure)
      assert(store.loadState() == storeFailure)
    } finally {
      store.close()
    }
    // Closed store MUST fail closed on activeSlot() (never silently return Blue)
    assert(store.activeSlot() == Left(CoreRejectCodes.harmless(ReadSideRejectCodes.StoreFailure)))
  }

  test("JdbcReadSideStore supports concurrent multi-reader queries alongside single-writer transactional updates") {
    val tmpDir: Path = Files.createTempDirectory("monarch-jdbc-concurrent-")
    val url = h2FileUrl(tmpDir)
    val settings = defaultSettings()
    val store =
      JdbcReadSideStore.openJdbc(url, "sa", "", settings, autoCreateTables = true).fold(e => fail(s"$e"), identity)
    val pool = Executors.newFixedThreadPool(4)
    try {
      val base = buildRichSentinelState(witnessBreachFlags = false)
      assert(store.saveState(base) == Right(()))

      // 1 sequential transactional writer (matching Akka Projection single-writer per shard) + 3 concurrent reader tasks
      val writerTask = new Callable[Either[RejectCode, Long]] {
        override def call(): Either[RejectCode, Long] =
          (1 to 4).foldLeft[Either[RejectCode, Long]](Right(42L)) { (acc, step) =>
            acc.flatMap { _ =>
              val nextSeq = 42L + step.toLong
              store.saveState(base.copy(lastGlobalSeq = nextSeq)).map(_ => nextSeq)
            }
          }
      }
      val readerTasks = (1 to 12).map { _ =>
        new Callable[Either[RejectCode, Long]] {
          override def call(): Either[RejectCode, Long] =
            store.loadState().map(_.lastGlobalSeq)
        }
      }
      val futures = pool.invokeAll((writerTask +: readerTasks).asJava, 15L, TimeUnit.SECONDS).asScala.toVector
      futures.foreach { f =>
        val seq = f.get().fold(e => fail(s"Unexpected concurrent store failure: $e"), identity)
        assert(seq >= 42L && seq <= 46L)
      }
    } finally {
      pool.shutdownNow()
      store.close()
    }
  }

  test(
    "JdbcReadSideStore multi-store Blue-Green operations resolve authoritative DB active slot (never wipe live slot)"
  ) {
    val tmpDir: Path = Files.createTempDirectory("monarch-jdbc-multistore-")
    val url = h2FileUrl(tmpDir)
    val settings = defaultSettings()
    val storeA =
      JdbcReadSideStore.openJdbc(url, "sa", "", settings, autoCreateTables = true).fold(e => fail(s"$e"), identity)
    val storeB = JdbcReadSideStore.openJdbc(url, "sa", "", settings).fold(e => fail(s"$e"), identity)
    try {
      val base = buildRichSentinelState(witnessBreachFlags = false)
      assert(storeA.saveState(base) == Right(()))
      assert(storeA.activeSlot() == Right(BlueGreenSlot.Blue))
      assert(storeB.activeSlot() == Right(BlueGreenSlot.Blue))

      // Store B starts shadow rebuild, writes healthy Green state, marks ready, and swaps DB active_slot Blue -> Green
      val (curB, shadowB, statusB) =
        storeB.startShadowRebuild("op-b", "multistore-swap").fold(e => fail(s"$e"), identity)
      assert(curB == BlueGreenSlot.Blue && shadowB == BlueGreenSlot.Green)
      assert(statusB.servingSlot == BlueGreenSlot.Blue && statusB.rebuildTargetSlot == Some(BlueGreenSlot.Green))
      assert(storeB.writeShadowState(base.copy(activeSlot = BlueGreenSlot.Green, lastGlobalSeq = 77L)) == Right(()))
      val markedB = storeB.markShadowReady(BlueGreenSlot.Blue).fold(e => fail(s"$e"), identity)
      assert(
        markedB.lifecycle == ProjectionLifecycle.Rebuilding(None, ShadowBuildStatus.Ready, "op-b", "multistore-swap")
      )
      assert(storeB.commitBlueGreenSwap(BlueGreenSlot.Blue) == Right(BlueGreenSlot.Green))

      // Store A (opened when DB was Blue) MUST resolve authoritative DB active_slot=Green:
      // 1. Stale CAS commitBlueGreenSwap(Blue) MUST fail closed
      assert(
        storeA.commitBlueGreenSwap(BlueGreenSlot.Blue) == Left(
          CoreRejectCodes.harmless(ReadSideRejectCodes.StoreFailure)
        )
      )
      // 2. prepareShadowSlot() on Store A MUST clear Blue (opposite of live Green), NEVER wiping live Green!
      assert(storeA.prepareShadowSlot() == Right(BlueGreenSlot.Blue))
      assert(storeA.activeSlot() == Right(BlueGreenSlot.Green))
      assert(storeA.loadState().map(_.lastGlobalSeq) == Right(77L))
      assert(storeB.loadState().map(_.lastGlobalSeq) == Right(77L))
    } finally {
      storeB.close()
      storeA.close()
    }
  }

  test(
    "JdbcReadSideStore abortShadowRebuild & MonarchJdbcProjection.recoverOnStartup preserve sticky Halted (R-20) and discard incomplete shadow"
  ) {
    val tmpDir: Path = Files.createTempDirectory("monarch-jdbc-recovery-")
    val url = h2FileUrl(tmpDir)
    val settings = defaultSettings()
    val store =
      JdbcReadSideStore.openJdbc(url, "sa", "", settings, autoCreateTables = true).fold(e => fail(s"$e"), identity)
    try {
      val base = buildRichSentinelState(witnessBreachFlags = false)
      assert(store.saveState(base) == Right(()))

      // 1. abortShadowRebuild when NOT Rebuilding MUST reject fail-closed
      assert(
        store.abortShadowRebuild(BlueGreenSlot.Blue) ==
          Left(CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionNotRebuilding))
      )

      // 2. Rebuild started from Halted(InvariantViolation): abortShadowRebuild MUST restore sticky Halted (never Running!)
      assert(
        store.saveState(base.copy(lifecycle = ProjectionLifecycle.Halted(HaltCause.InvariantViolation))) == Right(())
      )
      val (oldSlot1, shadow1, _) =
        store.startShadowRebuild("op-sre", "recover-from-halt").fold(e => fail(s"$e"), identity)
      assert(oldSlot1 == BlueGreenSlot.Blue && shadow1 == BlueGreenSlot.Green)
      assert(store.writeShadowState(base.copy(activeSlot = BlueGreenSlot.Green, lastGlobalSeq = 99L)) == Right(()))

      val aborted = store.abortShadowRebuild(BlueGreenSlot.Blue).fold(e => fail(s"$e"), identity)
      assert(aborted.lifecycle == ProjectionLifecycle.Halted(HaltCause.InvariantViolation))
      assert(store.loadState().map(_.lifecycle) == Right(ProjectionLifecycle.Halted(HaltCause.InvariantViolation)))
      assert(store.loadStateForSlot(BlueGreenSlot.Green).map(_.lastGlobalSeq) == Right(0L))

      // 3. Simulated crash mid-rebuild from Running: MonarchJdbcProjection.recoverOnStartup discards shadow & restores Running
      assert(store.saveState(base.copy(lifecycle = ProjectionLifecycle.Running)) == Right(()))
      val (curCrash, shadowCrash, statusCrash) =
        store.startShadowRebuild("op-sre", "crash-mid-rebuild").fold(e => fail(s"$e"), identity)
      assert(curCrash == BlueGreenSlot.Blue && shadowCrash == BlueGreenSlot.Green)
      assert(
        statusCrash.lifecycle == ProjectionLifecycle.Rebuilding(
          None,
          ShadowBuildStatus.Building,
          "op-sre",
          "crash-mid-rebuild"
        )
      )
      assert(store.writeShadowState(base.copy(activeSlot = BlueGreenSlot.Green, lastGlobalSeq = 88L)) == Right(()))

      val recovered =
        MonarchJdbcProjection.recoverOnStartup(store, journalHasLag = true).fold(e => fail(s"$e"), identity)
      assert(recovered.lifecycle == ProjectionLifecycle.Running)
      assert(store.loadState().map(_.lifecycle) == Right(ProjectionLifecycle.Running))
      assert(store.loadStateForSlot(BlueGreenSlot.Green).map(_.lastGlobalSeq) == Right(0L))

      // 4. Defect 2 (R-20 sticky Halted): shadow MUST replay past offending violation globalSeq before verify/markReady/swap succeeds!
      val offendingViolation = InvariantViolationView(
        violationId = "viol-offending-43",
        invariantCode = ReadSideConstants.InvariantI3,
        severity = ReadSideConstants.FatalHaltSeverity,
        globalSeq = 43L,
        aggregateType = AggregateKind.EquipmentManagerName,
        aggregateId = "area-unseeded",
        expectedFormula = "used <= max",
        actualValuesJson = """{"used":10,"max":0}""",
        detectedAtMillis = BaseTs + 43L,
        projectionHalted = true
      )
      val haltedAt42WithOffending43 = base.copy(
        activeSlot = BlueGreenSlot.Blue,
        lifecycle = ProjectionLifecycle.Halted(HaltCause.InvariantViolation),
        lastGlobalSeq = 42L,
        violations = Vector(offendingViolation)
      )
      assert(store.saveState(haltedAt42WithOffending43) == Right(()))
      val (curHalt, shadowHalt, statusHalt) =
        store.startShadowRebuild("op-sre", "fix-offending-43").fold(e => fail(s"$e"), identity)
      assert(curHalt == BlueGreenSlot.Blue && shadowHalt == BlueGreenSlot.Green)
      assert(
        statusHalt.lifecycle == ProjectionLifecycle.Rebuilding(
          Some(HaltCause.InvariantViolation),
          ShadowBuildStatus.Building,
          "op-sre",
          "fix-offending-43"
        )
      )

      // Shadow stops at seq 42 (BEFORE replaying offending event #43): MUST fail verifyShadowSlot, markShadowReady, and commitBlueGreenSwap!
      val shadowStoppedAt42 =
        base.copy(activeSlot = BlueGreenSlot.Green, lastGlobalSeq = 42L, violations = Vector.empty)
      assert(store.writeShadowState(shadowStoppedAt42) == Right(()))
      assert(store.verifyShadowSlot() == Right(false))
      assert(
        store.markShadowReady(BlueGreenSlot.Blue) ==
          Left(CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionShadowVerificationFailed))
      )
      assert(
        store.commitBlueGreenSwap(BlueGreenSlot.Blue) ==
          Left(CoreRejectCodes.harmless(ReadSideRejectCodes.StoreFailure))
      )
      assert(store.activeSlot() == Right(BlueGreenSlot.Blue))

      // Once shadow cleanly replays event #43 -> verifyShadowSlot == true, markShadowReady -> Ready, commitBlueGreenSwap -> Green!
      val shadowPassed43 = shadowStoppedAt42.copy(lastGlobalSeq = 43L)
      assert(store.writeShadowState(shadowPassed43) == Right(()))
      assert(store.verifyShadowSlot() == Right(true))
      assert(
        store.commitBlueGreenSwap(BlueGreenSlot.Blue) ==
          Left(CoreRejectCodes.harmless(ReadSideRejectCodes.StoreFailure))
      )
      val readyFromHalt = store.markShadowReady(BlueGreenSlot.Blue).fold(e => fail(s"$e"), identity)
      assert(
        readyFromHalt.lifecycle == ProjectionLifecycle.Rebuilding(
          Some(HaltCause.InvariantViolation),
          ShadowBuildStatus.Ready,
          "op-sre",
          "fix-offending-43"
        )
      )
      assert(store.commitBlueGreenSwap(BlueGreenSlot.Blue) == Right(BlueGreenSlot.Green))
      assert(store.activeSlot() == Right(BlueGreenSlot.Green))
      assert(store.loadState().map(_.lastGlobalSeq) == Right(43L))
    } finally {
      store.close()
    }
  }

  test(
    "JdbcReadSideStore round-trips Halted & Rebuilding(Some(cause), Ready, op, reason) metadata across reopen and runner.recover() preserves Halted (R-11 / R-20)"
  ) {
    val tmpDir: Path = Files.createTempDirectory("monarch-jdbc-lifecycle-rt-")
    val url = h2FileUrl(tmpDir)
    val settings = defaultSettings()
    val base = buildRichSentinelState(witnessBreachFlags = false)

    val store1 =
      JdbcReadSideStore.openJdbc(url, "sa", "", settings, autoCreateTables = true).fold(e => fail(s"$e"), identity)
    try {
      val haltedState = base.copy(lifecycle = ProjectionLifecycle.Halted(HaltCause.SequenceGap))
      assert(store1.saveState(haltedState) == Right(()))
    } finally {
      store1.close()
    }

    val store2 = JdbcReadSideStore.openJdbc(url, "sa", "", settings).fold(e => fail(s"$e"), identity)
    try {
      val loadedHalted = store2.loadState().fold(e => fail(s"$e"), identity)
      assert(loadedHalted.lifecycle == ProjectionLifecycle.Halted(HaltCause.SequenceGap))
      assert(loadedHalted.lots.values.head.activeProcessBatches.exists(b => !b.countsTowardConservation))
      assert(loadedHalted.lots.values.head.pendingBreakpoints.exists(b => !b.countsTowardConservation))
      assert(loadedHalted.splitMergeEdges.exists(e => !e.countsTowardConservation))
      assert(loadedHalted.branches.values.exists(b => !b.countsTowardConservation))

      val rebuildingState = base.copy(
        lifecycle = ProjectionLifecycle.Rebuilding(
          preservedCause = Some(HaltCause.InvariantViolation),
          shadowStatus = ShadowBuildStatus.Ready,
          operatorId = "op-rb",
          reason = "audit-rebuild"
        )
      )
      assert(store2.prepareShadowSlot() == Right(BlueGreenSlot.Green))
      assert(store2.saveState(rebuildingState) == Right(()))
    } finally {
      store2.close()
    }

    val store3 = JdbcReadSideStore.openJdbc(url, "sa", "", settings).fold(e => fail(s"$e"), identity)
    try {
      val loadedRebuilding = store3.loadState().fold(e => fail(s"$e"), identity)
      assert(
        loadedRebuilding.lifecycle == ProjectionLifecycle.Rebuilding(
          preservedCause = Some(HaltCause.InvariantViolation),
          shadowStatus = ShadowBuildStatus.Ready,
          operatorId = "op-rb",
          reason = "audit-rebuild"
        )
      )
      val emptySource = new JournalEnvelopeAdapter(
        readAfter = (_, _) => Right(Vector.empty),
        readHead = () => Right(base.lastGlobalSeq)
      )
      val runner = new ReadSideProjectionRunner(store3, emptySource, settings)
      val recovered = runner.recover().fold(e => fail(s"$e"), identity)
      assert(recovered.lifecycle == ProjectionLifecycle.Halted(HaltCause.InvariantViolation))
      assert(store3.verifyShadowSlot() == Right(false))
    } finally {
      store3.close()
    }
  }

  test("Rule 21 / R-23: ReadSideProjectionSettings & JdbcSqlDialect validate config parameters fail-closed") {
    assert(JdbcSqlDialect.parse("h2-jdbc") == Some(JdbcSqlDialect.H2))
    assert(JdbcSqlDialect.parse("postgresql") == Some(JdbcSqlDialect.Postgres))
    assert(JdbcSqlDialect.parse("sqlite") == None)
    assert(JdbcSqlDialect.H2.akkaProjectionDialect == "h2-dialect")
    assert(JdbcSqlDialect.Postgres.akkaProjectionDialect == "postgres-dialect")
    assert(JdbcSqlDialect.H2.slickProfile == "slick.jdbc.H2Profile$")
    assert(JdbcSqlDialect.Postgres.slickProfile == "slick.jdbc.PostgresProfile$")

    assert(
      ReadSideProjectionSettings.create(30, 10, 5000, 50).map(_.jdbcDialect) == Right(JdbcSqlDialect.Postgres)
    )
    assert(
      ReadSideProjectionSettings.create(30, 10, 5000, 50, jdbcPoolMaxSize = 0) ==
        Left(CoreRejectCodes.harmless(s"${ReadSideRejectCodes.InvalidReadSideSettings}:jdbcPoolMaxSize"))
    )
    assert(
      JdbcReadSideStore.openJdbc("   ", "sa", "", defaultSettings()) ==
        Left(CoreRejectCodes.harmless(s"${ReadSideRejectCodes.InvalidReadSideSettings}:jdbcUrl"))
    )
    // Production-safe default (R-23): autoCreateTables defaults to false and fails closed on an uninitialized empty DB
    val emptyDir = Files.createTempDirectory("monarch-jdbc-no-autoddls-")
    assert(
      JdbcReadSideStore.openJdbc(h2FileUrl(emptyDir), "sa", "", defaultSettings()) ==
        Left(CoreRejectCodes.harmless(ReadSideRejectCodes.StoreFailure))
    )
  }

  test(
    "Defects 2 & 4: servingStatus uses O(1) active-slot + meta lookup without scanning view/timeline tables; inactive slot fold load rejects with PROJECTION_NOT_REBUILDING unless active slot is Rebuilding"
  ) {
    val tmpDir: Path = Files.createTempDirectory("monarch-jdbc-serving-status-")
    val url = h2FileUrl(tmpDir)
    val settings = defaultSettings()
    val store =
      JdbcReadSideStore.openJdbc(url, "sa", "", settings, autoCreateTables = true).fold(e => fail(s"$e"), identity)
    try {
      // Fresh DB (no meta row yet) -> Running at seq 0, serving Blue, no rebuild target
      assert(
        store.servingStatus() == Right(
          ReadSideServingStatus(BlueGreenSlot.Blue, ProjectionLifecycle.Running, 0L, None)
        )
      )

      val base = buildRichSentinelState(witnessBreachFlags = false)
      assert(store.saveState(base) == Right(()))
      assert(
        store.servingStatus() == Right(
          ReadSideServingStatus(BlueGreenSlot.Blue, ProjectionLifecycle.Running, 42L, None)
        )
      )

      // Inactive slot Green rejected with PROJECTION_NOT_REBUILDING while Blue is Running
      scala.util.Using.resource(store.dataSource.getConnection()) { conn =>
        conn.setAutoCommit(false)
        assert(
          store.loadFoldStateForSlotInConnection(conn, BlueGreenSlot.Green) ==
            Left(CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionNotRebuilding))
        )
        conn.rollback()
      }

      // Corrupt monarch_rs_timeline_view payload_json: loadState() MUST fail closed, while O(1) servingStatus() MUST NOT scan timeline!
      scala.util.Using.resource(store.dataSource.getConnection()) { conn =>
        scala.util.Using.resource(conn.createStatement()) { st =>
          val _ = st.executeUpdate("UPDATE monarch_rs_timeline_view SET payload_json = 'corrupt-not-json'")
        }
      }
      assert(store.loadState() == Left(CoreRejectCodes.harmless(ReadSideRejectCodes.StoreFailure)))
      assert(
        store.servingStatus() == Right(
          ReadSideServingStatus(BlueGreenSlot.Blue, ProjectionLifecycle.Running, 42L, None)
        )
      )

      // Restore clean state, enter Halted -> verify servingStatus & inactive slot rejection
      assert(store.saveState(base.copy(lifecycle = ProjectionLifecycle.Halted(HaltCause.SequenceGap))) == Right(()))
      assert(
        store.servingStatus() == Right(
          ReadSideServingStatus(BlueGreenSlot.Blue, ProjectionLifecycle.Halted(HaltCause.SequenceGap), 42L, None)
        )
      )
      scala.util.Using.resource(store.dataSource.getConnection()) { conn =>
        conn.setAutoCommit(false)
        assert(
          store.loadFoldStateForSlotInConnection(conn, BlueGreenSlot.Green) ==
            Left(CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionNotRebuilding))
        )
        conn.rollback()
      }

      // Start rebuild -> servingStatus exposes rebuildTargetSlot = Some(Green), and inactive slot Green fold load succeeds
      val (_, _, rebuildStatus) = store.startShadowRebuild("op-ss", "status-check").fold(e => fail(s"$e"), identity)
      assert(store.servingStatus() == Right(rebuildStatus))
      scala.util.Using.resource(store.dataSource.getConnection()) { conn =>
        conn.setAutoCommit(false)
        val loadedShadow =
          store.loadFoldStateForSlotInConnection(conn, BlueGreenSlot.Green).fold(e => fail(s"$e"), identity)
        assert(loadedShadow.activeSlot == BlueGreenSlot.Green && loadedShadow.lifecycle == ProjectionLifecycle.Running)
        conn.rollback()
      }
    } finally {
      store.close()
    }
    assert(store.servingStatus() == Left(CoreRejectCodes.harmless(ReadSideRejectCodes.StoreFailure)))
  }
}

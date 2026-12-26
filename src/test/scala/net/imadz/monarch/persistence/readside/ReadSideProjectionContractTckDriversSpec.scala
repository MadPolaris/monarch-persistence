package net.imadz.monarch.persistence.readside

import net.imadz.monarch.domain._
import net.imadz.monarch.persistence.equipment.{EquipmentManagerEvent, ManagerQueuedEntry}
import net.imadz.monarch.persistence.lot.LotEvent
import net.imadz.monarch.persistence.workorder.{FeederBlockedBy, WorkOrderEvent}

/** Shared state-seeding harness wiring all 5 locked `ReadSideProjection*EarsContractSpec` traits directly to the real
  * `ReadSideFold` and `InvariantValidator` implementations.
  */
private[readside] object ReadSideProjectionContractTckHarness {
  val SeedWorkOrderId: WorkOrderId = WorkOrderId("wo-tck-01")
  val SeedOriginalLotId: OriginalLotId = OriginalLotId("lot-tck-01")
  val SeedLotId: LotId = LotId("lot-tck-01")
  val SeedAreaId: AreaId = AreaId("area-tck-01")
  val SeedPersistenceId: String = "monarch-readside-tck-01"
  val SeedLiveBranchId: BranchId = BranchId("br-tck-live")
  val SeedTerminalBranchId: BranchId = BranchId("br-tck-term")
  val SeedOccurredAtMillis: Long = 1700000000000L

  final case class SeedStateInput(
      projectionPhase: String,
      haltReason: String,
      rebuildShadowReady: Boolean,
      activeBlueGreenSlot: String = BlueGreenSlot.BlueName,
      journalCursorCaughtUp: Boolean = false,
      lastGlobalSeq: Long = 0L,
      lastAggregateSeq: Long = 0L,
      violationCount: Long = 0L,
      timelineEntryCount: Long = 0L,
      sideBranchCount: Long = 0L,
      groupingLoadCount: Long = 0L,
      conwipMaxInFlightItems: Long = 1L,
      conwipMaxInFlightBytes: Long = 1L,
      woTotalRegisteredItems: Long = 0L,
      woUnscannedItems: Long = 0L,
      woScannedItems: Long = 0L,
      woDispatchedItems: Long = 0L,
      woBusinessRejectedItems: Long = 0L,
      woCompletedItems: Long = 0L,
      woFailedItems: Long = 0L,
      woUncertainItems: Long = 0L,
      woInFlightItems: Long = 0L,
      woPendingBreakpointItems: Long = 0L,
      woTotalRegisteredAmountMinor: Long = 0L,
      woUnscannedAmountMinor: Long = 0L,
      woScannedAmountMinor: Long = 0L,
      woDispatchedAmountMinor: Long = 0L,
      woBusinessRejectedAmountMinor: Long = 0L,
      woCompletedAmountMinor: Long = 0L,
      woFailedAmountMinor: Long = 0L,
      woUncertainAmountMinor: Long = 0L,
      woInFlightAmountMinor: Long = 0L,
      woPendingBreakpointAmountMinor: Long = 0L,
      woActiveWipBytes: Long = 0L,
      lotTotalItems: Long = 0L,
      lotLiveBranchItems: Long = 0L,
      lotTerminalBranchItems: Long = 0L,
      lotTotalAmountMinor: Long = 0L,
      lotLiveBranchAmountMinor: Long = 0L,
      lotTerminalBranchAmountMinor: Long = 0L,
      areaMaxItems: Long = 1L,
      areaMaxBytes: Long = 1L,
      areaAllocatedItems: Long = 0L,
      areaQueuedItems: Long = 0L,
      areaInFlightItems: Long = 0L,
      areaUsedBytes: Long = 0L,
      totalRegisteredItemsKnown: Boolean = true,
      totalRegisteredAmountKnown: Boolean = true
  )

  def buildState(in: SeedStateInput): ReadSideProjectionState = {
    val causeOpt = HaltCause.parseOptional(in.haltReason).flatten
    val lifecycle: ProjectionLifecycle = in.projectionPhase match {
      case ProjectionLifecycle.RunningPhaseName =>
        ProjectionLifecycle.Running
      case ProjectionLifecycle.HaltedPhaseName =>
        ProjectionLifecycle.Halted(causeOpt.getOrElse(HaltCause.UnknownEventType))
      case ProjectionLifecycle.RebuildingPhaseName =>
        val shadow = if (in.rebuildShadowReady) ShadowBuildStatus.Ready else ShadowBuildStatus.Building
        ProjectionLifecycle.Rebuilding(causeOpt, shadow, "op-tck", "tck-rebuild")
      case other =>
        throw new IllegalArgumentException(s"Unsupported projectionPhase: $other")
    }
    val slot = BlueGreenSlot.parse(in.activeBlueGreenSlot).getOrElse(BlueGreenSlot.Blue)
    val cursor = if (in.journalCursorCaughtUp) JournalCursorStatus.CaughtUp else JournalCursorStatus.Lagging
    val wo = WorkOrderView(
      workOrderId = SeedWorkOrderId,
      activationKey = "act-tck-01",
      paramFingerprint = "fp-tck-01",
      parentActivationKey = None,
      phase = ReadSideConstants.PhaseActive,
      terminalReceiptRef = None,
      totalRegisteredItems = in.woTotalRegisteredItems,
      scannedItems = in.woScannedItems,
      unscannedItems = in.woUnscannedItems,
      dispatchedItems = in.woDispatchedItems,
      businessRejectedItems = in.woBusinessRejectedItems,
      completedItems = in.woCompletedItems,
      failedItems = in.woFailedItems,
      uncertainHeldItems = in.woUncertainItems,
      inFlightItems = in.woInFlightItems,
      pendingBreakpointItems = in.woPendingBreakpointItems,
      totalRegisteredAmountMinor = in.woTotalRegisteredAmountMinor,
      scannedAmountMinor = in.woScannedAmountMinor,
      unscannedAmountMinor = in.woUnscannedAmountMinor,
      dispatchedAmountMinor = in.woDispatchedAmountMinor,
      businessRejectedAmountMinor = in.woBusinessRejectedAmountMinor,
      completedAmountMinor = in.woCompletedAmountMinor,
      failedAmountMinor = in.woFailedAmountMinor,
      uncertainHeldAmountMinor = in.woUncertainAmountMinor,
      inFlightAmountMinor = in.woInFlightAmountMinor,
      pendingBreakpointAmountMinor = in.woPendingBreakpointAmountMinor,
      conwipMaxInFlightItems = in.conwipMaxInFlightItems,
      conwipMaxInFlightBytes = Some(in.conwipMaxInFlightBytes),
      conwipActiveWipBytes = in.woActiveWipBytes,
      feederCursorSortKey = "k-0",
      feederCursorEpoch = 1L,
      feederBlockedBy = ReadSideConstants.FeederBlockedNone,
      updatedAtMillis = SeedOccurredAtMillis,
      lastGlobalSeq = in.lastGlobalSeq,
      totalRegisteredItemsKnown = in.totalRegisteredItemsKnown,
      totalRegisteredAmountKnown = in.totalRegisteredAmountKnown
    )
    val seedCompletedItems =
      if (in.lotTerminalBranchItems >= 0L && in.lotTerminalBranchItems <= in.lotTotalItems) in.lotTerminalBranchItems
      else 0L
    val seedCompletedAmt =
      if (in.lotTerminalBranchAmountMinor >= 0L && in.lotTerminalBranchAmountMinor <= in.lotTotalAmountMinor)
        in.lotTerminalBranchAmountMinor
      else 0L
    val lot = LotView(
      workOrderId = SeedWorkOrderId,
      originalLotId = SeedOriginalLotId,
      lotId = SeedLotId,
      lotPhase = ReadSideConstants.PhaseActive,
      totalItems = in.lotTotalItems,
      totalAmountMinor = in.lotTotalAmountMinor,
      completedItems = seedCompletedItems,
      failedItems = 0L,
      uncertainItems = 0L,
      inFlightItems = 0L,
      pendingBreakpointItems = 0L,
      completedAmountMinor = seedCompletedAmt,
      failedAmountMinor = 0L,
      uncertainAmountMinor = 0L,
      inFlightAmountMinor = 0L,
      pendingBreakpointAmountMinor = 0L,
      awaitingToken = false,
      activeHolds = Vector.empty,
      activeNodes = Set(NodeId("n-entry")),
      activeProcessBatches = Vector.empty,
      pendingBreakpoints = Vector.empty,
      historySummary = Map.empty,
      updatedAtMillis = SeedOccurredAtMillis,
      lastGlobalSeq = in.lastGlobalSeq
    )
    val liveBranch = BranchView(
      workOrderId = SeedWorkOrderId,
      originalLotId = SeedOriginalLotId,
      branchId = SeedLiveBranchId,
      executionTokenId = ExecutionTokenId("et-tck-live"),
      parentBranchId = None,
      forkId = None,
      currentNodeId = NodeId("n-entry"),
      status = ReadSideConstants.BranchStatusActive,
      itemCount = in.lotLiveBranchItems,
      amountMinor = in.lotLiveBranchAmountMinor,
      countsTowardConservation = true,
      updatedAtMillis = SeedOccurredAtMillis
    )
    val termBranch = BranchView(
      workOrderId = SeedWorkOrderId,
      originalLotId = SeedOriginalLotId,
      branchId = SeedTerminalBranchId,
      executionTokenId = ExecutionTokenId("et-tck-term"),
      parentBranchId = None,
      forkId = None,
      currentNodeId = NodeId("n-exit"),
      status = ReadSideConstants.BranchStatusCompleted,
      itemCount = in.lotTerminalBranchItems,
      amountMinor = in.lotTerminalBranchAmountMinor,
      countsTowardConservation = true,
      updatedAtMillis = SeedOccurredAtMillis
    )
    val queuedBytes = if (in.areaQueuedItems > 0L) math.max(0L, in.areaUsedBytes) else 0L
    val inFlightBytes = if (in.areaQueuedItems > 0L) 0L else math.max(0L, in.areaUsedBytes)
    val queuedBatches =
      if (in.areaQueuedItems > 0L)
        Vector(
          AreaQueuedBatchRow(
            processBatchId = ProcessBatchId("pb-tck-queued"),
            workOrderId = SeedWorkOrderId,
            lotId = SeedLotId,
            itemCount = in.areaQueuedItems,
            byteSize = queuedBytes
          )
        )
      else Vector.empty
    val activeAreaBatches =
      if (in.areaInFlightItems > 0L)
        Map(
          SeedAreaId -> Map(
            EquipmentAreaBatchId("eab-tck-inflight") -> ActiveAreaBatchWitness(
              itemCount = in.areaInFlightItems,
              byteSize = inFlightBytes,
              heldForVerification = false
            )
          )
        )
      else Map.empty[AreaId, Map[EquipmentAreaBatchId, ActiveAreaBatchWitness]]
    val area = EquipmentAreaView(
      areaId = SeedAreaId,
      maxItems = in.areaMaxItems,
      maxBytes = in.areaMaxBytes,
      maxBatchItems = math.max(1L, in.areaMaxItems),
      maxConcurrentBatches = 1,
      allocatedItems = in.areaAllocatedItems,
      queuedItems = in.areaQueuedItems,
      inFlightItems = in.areaInFlightItems,
      usedBytes = in.areaUsedBytes,
      queuedBatches = queuedBatches,
      units = Vector.empty,
      updatedAtMillis = SeedOccurredAtMillis,
      lastGlobalSeq = in.lastGlobalSeq
    )
    val timeline = (1L to in.timelineEntryCount).map { seq =>
      TimelineView(
        globalSeq = seq,
        occurredAtMillis = SeedOccurredAtMillis + seq,
        correlationId = SeedWorkOrderId.value,
        lane = TimelineLane.Judgment,
        aggregateType = AggregateKind.WorkOrderName,
        aggregateId = SeedWorkOrderId.value,
        eventType = P0EventRegistry.WoWorkOrderPhaseChanged,
        summary = "seed",
        workOrderId = Some(SeedWorkOrderId.value),
        originalLotId = None,
        lotId = None,
        equipmentId = None,
        areaId = None,
        equipmentAreaBatchId = None,
        operatorId = None,
        reason = None
      )
    }.toVector
    val violations = (1L to in.violationCount).map { idx =>
      InvariantViolationView(
        violationId = s"vio-seed-$idx",
        invariantCode = ReadSideConstants.InvariantI1,
        severity = ReadSideConstants.FatalHaltSeverity,
        globalSeq = in.lastGlobalSeq,
        aggregateType = AggregateKind.WorkOrderName,
        aggregateId = SeedWorkOrderId.value,
        expectedFormula = "seed",
        actualValuesJson = "{}",
        detectedAtMillis = SeedOccurredAtMillis,
        projectionHalted = true
      )
    }.toVector
    ReadSideProjectionState(
      lifecycle = lifecycle,
      activeSlot = slot,
      journalCursor = cursor,
      lastGlobalSeq = in.lastGlobalSeq,
      aggregateVersions = Map(SeedPersistenceId -> in.lastAggregateSeq),
      workOrders = Map(SeedWorkOrderId -> wo),
      lots = Map(SeedOriginalLotId -> lot),
      controlPlane = ControlPlaneView.Empty,
      areas = Map(SeedAreaId -> area),
      timeline = timeline,
      violations = violations,
      splitMergeEdges = Vector.empty,
      branches = Map(SeedLiveBranchId -> liveBranch, SeedTerminalBranchId -> termBranch),
      sideBranchCount = in.sideBranchCount,
      groupingLoadCount = in.groupingLoadCount,
      invariantWitness = InvariantWitnessState(activeAreaBatches = activeAreaBatches)
    )
  }

  def extractMetrics(st: ReadSideProjectionState): SeedStateInput = {
    val wo = st.workOrders(SeedWorkOrderId)
    val lot = st.lots(SeedOriginalLotId)
    val area = st.areas(SeedAreaId)
    val conservedBranches =
      st.branches.values.filter(b => b.originalLotId == SeedOriginalLotId && b.countsTowardConservation).toVector
    val liveBranches = conservedBranches.filter(_.isLiveStatus)
    val termBranches = conservedBranches.filter(_.isTerminalStatus)
    SeedStateInput(
      projectionPhase = st.lifecycle.phaseName,
      haltReason = st.lifecycle.haltReasonName,
      rebuildShadowReady = st.lifecycle.rebuildShadowReady,
      activeBlueGreenSlot = st.activeSlot.name,
      journalCursorCaughtUp = st.journalCursor.isCaughtUp,
      lastGlobalSeq = st.lastGlobalSeq,
      lastAggregateSeq = st.lastAggregateSeqFor(SeedPersistenceId),
      violationCount = st.violationCount,
      timelineEntryCount = st.timelineEntryCount,
      sideBranchCount = st.sideBranchCount,
      groupingLoadCount = st.groupingLoadCount,
      conwipMaxInFlightItems = wo.conwipMaxInFlightItems,
      conwipMaxInFlightBytes = wo.conwipMaxInFlightBytes.getOrElse(0L),
      woTotalRegisteredItems = wo.totalRegisteredItems,
      woUnscannedItems = wo.unscannedItems,
      woScannedItems = wo.scannedItems,
      woDispatchedItems = wo.dispatchedItems,
      woBusinessRejectedItems = wo.businessRejectedItems,
      woCompletedItems = wo.completedItems,
      woFailedItems = wo.failedItems,
      woUncertainItems = wo.uncertainHeldItems,
      woInFlightItems = wo.inFlightItems,
      woPendingBreakpointItems = wo.pendingBreakpointItems,
      woTotalRegisteredAmountMinor = wo.totalRegisteredAmountMinor,
      woUnscannedAmountMinor = wo.unscannedAmountMinor,
      woScannedAmountMinor = wo.scannedAmountMinor,
      woDispatchedAmountMinor = wo.dispatchedAmountMinor,
      woBusinessRejectedAmountMinor = wo.businessRejectedAmountMinor,
      woCompletedAmountMinor = wo.completedAmountMinor,
      woFailedAmountMinor = wo.failedAmountMinor,
      woUncertainAmountMinor = wo.uncertainHeldAmountMinor,
      woInFlightAmountMinor = wo.inFlightAmountMinor,
      woPendingBreakpointAmountMinor = wo.pendingBreakpointAmountMinor,
      woActiveWipBytes = wo.conwipActiveWipBytes,
      lotTotalItems = lot.totalItems,
      lotLiveBranchItems = liveBranches.map(_.itemCount).sum,
      lotTerminalBranchItems = termBranches.map(_.itemCount).sum,
      lotTotalAmountMinor = lot.totalAmountMinor,
      lotLiveBranchAmountMinor = liveBranches.map(_.amountMinor).sum,
      lotTerminalBranchAmountMinor = termBranches.map(_.amountMinor).sum,
      areaMaxItems = area.maxItems,
      areaMaxBytes = area.maxBytes,
      areaAllocatedItems = area.allocatedItems,
      areaQueuedItems = area.queuedItems,
      areaInFlightItems = area.inFlightItems,
      areaUsedBytes = area.usedBytes
    )
  }
}

final class ReadSideProjectionIngestEnvelopeContractDriverSpec
    extends ReadSideProjectionIngestEnvelopeEarsContractSpec {
  import ReadSideProjectionContractTckHarness._
  import ReadSideProjectionIngestEnvelopeEarsContract._

  private def toSnapshot(st: ReadSideProjectionState): StateSnapshot = {
    val m = extractMetrics(st)
    StateSnapshot(
      areaAllocatedItems = m.areaAllocatedItems,
      areaInFlightItems = m.areaInFlightItems,
      areaMaxBytes = m.areaMaxBytes,
      areaMaxItems = m.areaMaxItems,
      areaQueuedItems = m.areaQueuedItems,
      conwipMaxInFlightBytes = m.conwipMaxInFlightBytes,
      conwipMaxInFlightItems = m.conwipMaxInFlightItems,
      groupingLoadCount = m.groupingLoadCount,
      haltReason = m.haltReason,
      journalCursorCaughtUp = m.journalCursorCaughtUp,
      lastAggregateSeq = m.lastAggregateSeq,
      lastGlobalSeq = m.lastGlobalSeq,
      lotLiveBranchAmountMinor = m.lotLiveBranchAmountMinor,
      lotLiveBranchItems = m.lotLiveBranchItems,
      lotTerminalBranchAmountMinor = m.lotTerminalBranchAmountMinor,
      lotTerminalBranchItems = m.lotTerminalBranchItems,
      lotTotalAmountMinor = m.lotTotalAmountMinor,
      lotTotalItems = m.lotTotalItems,
      projectionPhase = m.projectionPhase,
      rebuildShadowReady = m.rebuildShadowReady,
      sideBranchCount = m.sideBranchCount,
      timelineEntryCount = m.timelineEntryCount,
      violationCount = m.violationCount,
      woActiveWipBytes = m.woActiveWipBytes,
      woBusinessRejectedAmountMinor = m.woBusinessRejectedAmountMinor,
      woBusinessRejectedItems = m.woBusinessRejectedItems,
      woCompletedAmountMinor = m.woCompletedAmountMinor,
      woCompletedItems = m.woCompletedItems,
      woDispatchedAmountMinor = m.woDispatchedAmountMinor,
      woDispatchedItems = m.woDispatchedItems,
      woFailedAmountMinor = m.woFailedAmountMinor,
      woFailedItems = m.woFailedItems,
      woInFlightAmountMinor = m.woInFlightAmountMinor,
      woInFlightItems = m.woInFlightItems,
      woPendingBreakpointAmountMinor = m.woPendingBreakpointAmountMinor,
      woPendingBreakpointItems = m.woPendingBreakpointItems,
      woScannedAmountMinor = m.woScannedAmountMinor,
      woScannedItems = m.woScannedItems,
      woTotalRegisteredAmountMinor = m.woTotalRegisteredAmountMinor,
      woTotalRegisteredItems = m.woTotalRegisteredItems,
      woUncertainAmountMinor = m.woUncertainAmountMinor,
      woUncertainItems = m.woUncertainItems,
      woUnscannedAmountMinor = m.woUnscannedAmountMinor,
      woUnscannedItems = m.woUnscannedItems
    )
  }

  override protected def driveIngestEnvelope(w: Witness): ExecutionResult = {
    val s = w.state
    val initial = buildState(
      SeedStateInput(
        projectionPhase = s.projectionPhase,
        haltReason = s.haltReason,
        rebuildShadowReady = s.rebuildShadowReady,
        journalCursorCaughtUp = s.journalCursorCaughtUp,
        lastGlobalSeq = s.lastGlobalSeq,
        lastAggregateSeq = s.lastAggregateSeq,
        violationCount = s.violationCount,
        timelineEntryCount = s.timelineEntryCount,
        sideBranchCount = s.sideBranchCount,
        groupingLoadCount = s.groupingLoadCount,
        conwipMaxInFlightItems = s.conwipMaxInFlightItems,
        conwipMaxInFlightBytes = s.conwipMaxInFlightBytes,
        woTotalRegisteredItems = s.woTotalRegisteredItems,
        woUnscannedItems = s.woUnscannedItems,
        woScannedItems = s.woScannedItems,
        woDispatchedItems = s.woDispatchedItems,
        woBusinessRejectedItems = s.woBusinessRejectedItems,
        woCompletedItems = s.woCompletedItems,
        woFailedItems = s.woFailedItems,
        woUncertainItems = s.woUncertainItems,
        woInFlightItems = s.woInFlightItems,
        woPendingBreakpointItems = s.woPendingBreakpointItems,
        woTotalRegisteredAmountMinor = s.woTotalRegisteredAmountMinor,
        woUnscannedAmountMinor = s.woUnscannedAmountMinor,
        woScannedAmountMinor = s.woScannedAmountMinor,
        woDispatchedAmountMinor = s.woDispatchedAmountMinor,
        woBusinessRejectedAmountMinor = s.woBusinessRejectedAmountMinor,
        woCompletedAmountMinor = s.woCompletedAmountMinor,
        woFailedAmountMinor = s.woFailedAmountMinor,
        woUncertainAmountMinor = s.woUncertainAmountMinor,
        woInFlightAmountMinor = s.woInFlightAmountMinor,
        woPendingBreakpointAmountMinor = s.woPendingBreakpointAmountMinor,
        woActiveWipBytes = s.woActiveWipBytes,
        lotTotalItems = s.lotTotalItems,
        lotLiveBranchItems = s.lotLiveBranchItems,
        lotTerminalBranchItems = s.lotTerminalBranchItems,
        lotTotalAmountMinor = s.lotTotalAmountMinor,
        lotLiveBranchAmountMinor = s.lotLiveBranchAmountMinor,
        lotTerminalBranchAmountMinor = s.lotTerminalBranchAmountMinor,
        areaMaxItems = s.areaMaxItems,
        areaMaxBytes = s.areaMaxBytes,
        areaAllocatedItems = s.areaAllocatedItems,
        areaQueuedItems = s.areaQueuedItems,
        areaInFlightItems = s.areaInFlightItems,
        totalRegisteredItemsKnown = false,
        totalRegisteredAmountKnown = false
      )
    )
    val seededState =
      if (!w.storedFlagMatches && w.targetEntryExists) {
        val lot = initial.lots(SeedOriginalLotId)
        val flagRow = PendingBreakpointRow(
          primaryHoldId = HoldId("h-tck-flag"),
          associatedHoldIds = Vector(HoldId("h-tck-flag")),
          ruleIds = Vector("r-tck"),
          sourceNode = NodeId("n-entry"),
          targetNode = NodeId("n-next"),
          itemCount = 0L,
          amountMinor = 0L,
          countsTowardConservation = true,
          parkedAtMillis = SeedOccurredAtMillis,
          escalationState = ReadSideConstants.EscalationNormal
        )
        initial.copy(lots = initial.lots.updated(SeedOriginalLotId, lot.copy(pendingBreakpoints = Vector(flagRow))))
      } else if (w.isGroupingLoad && w.targetEntryExists) {
        val area = initial.areas(SeedAreaId)
        if (area.queuedBatches.nonEmpty) {
          initial
        } else {
          val seedRow = AreaQueuedBatchRow(
            processBatchId = ProcessBatchId("pb-tck-queued"),
            workOrderId = SeedWorkOrderId,
            lotId = SeedLotId,
            itemCount = w.deltaItems,
            byteSize = math.max(0L, w.deltaBytes)
          )
          initial.copy(areas = initial.areas.updated(SeedAreaId, area.copy(queuedBatches = Vector(seedRow))))
        }
      } else {
        initial
      }
    val (aggKind, targetAggId, typedPayload): (AggregateKind, String, JournalEventPayload) =
      if (!w.eventTypeKnown) {
        (
          AggregateKind.ControlPlane,
          ReadSideConstants.ControlPlaneSingletonId,
          JournalEventPayload.Unknown("unknown.Event.v1", 1)
        )
      } else if (!w.storedFlagMatches && w.targetEntryExists) {
        (
          AggregateKind.Lot,
          SeedOriginalLotId.value,
          JournalEventPayload.Lot(
            SeedWorkOrderId,
            SeedOriginalLotId,
            LotEvent.BreakpointDispositionApplied(
              holdId = HoldId("h-tck-flag"),
              clearedHoldIds = Vector(HoldId("h-tck-flag")),
              countsTowardConservation = false,
              isTerminalOutcome = true,
              itemCount = 0L,
              amountMinor = 0L,
              closesLotTerminal = false,
              attribution = JudgeAttribution(JudgeId("j-tck"), RuleVersion("v1"), ReasonCode.Breakpoint),
              appliedAtMillis = w.occurredAtMillis,
              targetNodeId = None
            )
          )
        )
      } else if (w.deltaItems < 0L || w.deltaAmountMinor < 0L || w.deltaBytes < 0L) {
        val woTarget = if (w.targetEntryExists) SeedWorkOrderId else WorkOrderId("wo-tck-missing")
        (
          AggregateKind.WorkOrder,
          woTarget.value,
          JournalEventPayload.WorkOrder(
            woTarget,
            WorkOrderEvent.FeederCursorAdvanced(
              outcomeKind = ReadSideConstants.OutcomeDispatched,
              feederBlockedBy = FeederBlockedBy.None,
              nextCursor = FeederCursor("k-1", 1L),
              processBatchId = None,
              itemKey = None,
              itemCount = w.deltaItems,
              amountMinor = w.deltaAmountMinor,
              byteSize = w.deltaBytes,
              rejectCode = None,
              atMillis = w.occurredAtMillis
            )
          )
        )
      } else if (w.isGroupingLoad) {
        val areaTarget = if (w.targetEntryExists) SeedAreaId else AreaId("area-tck-missing")
        (
          AggregateKind.EquipmentManager,
          areaTarget.value,
          JournalEventPayload.Area(
            areaTarget,
            EquipmentManagerEvent.AreaGroupingLoaded(
              equipmentAreaBatchId = EquipmentAreaBatchId(s"eab-tck-${w.envelopeGlobalSeq}"),
              processBatchIds = Vector(ProcessBatchId("pb-tck-queued")),
              workOrderIds = Vector(SeedWorkOrderId),
              lotIds = Vector(SeedLotId),
              groupKey = GroupKey("g-tck"),
              totalItems = w.deltaItems,
              totalBytes = w.deltaBytes,
              assignedEquipmentId = None,
              atMillis = w.occurredAtMillis
            )
          )
        )
      } else if (!w.countsTowardConservation) {
        val lotTarget = if (w.targetEntryExists) SeedOriginalLotId else OriginalLotId("lot-tck-missing")
        (
          AggregateKind.Lot,
          lotTarget.value,
          JournalEventPayload.Lot(
            SeedWorkOrderId,
            lotTarget,
            LotEvent.LotSplit(
              parentBranchId = SeedLiveBranchId,
              childBranchIds = Vector(BranchId(s"br-tck-side-${w.envelopeGlobalSeq}")),
              forkId = ForkId("fk-tck"),
              itemCount = w.deltaItems,
              amountMinor = w.deltaAmountMinor,
              countsTowardConservation = false,
              addedBranches = 1L,
              occurredAtMillis = w.occurredAtMillis
            )
          )
        )
      } else {
        val woTarget = if (w.targetEntryExists) SeedWorkOrderId else WorkOrderId("wo-tck-missing")
        (
          AggregateKind.WorkOrder,
          woTarget.value,
          JournalEventPayload.WorkOrder(
            woTarget,
            WorkOrderEvent.FeederCursorAdvanced(
              outcomeKind = ReadSideConstants.OutcomeDispatched,
              feederBlockedBy = FeederBlockedBy.None,
              nextCursor = FeederCursor("k-1", 1L),
              processBatchId = None,
              itemKey = None,
              itemCount = w.deltaItems,
              amountMinor = w.deltaAmountMinor,
              byteSize = w.deltaBytes,
              rejectCode = None,
              atMillis = w.occurredAtMillis
            )
          )
        )
      }
    val aggId = if (!w.identityMatches) "" else targetAggId
    val env = ProjectionEnvelope(
      globalSeq = w.envelopeGlobalSeq,
      persistenceId = SeedPersistenceId,
      sequenceNr = w.envelopeAggregateSeq,
      correlationId = if (w.identityMatches) SeedWorkOrderId.value else "",
      aggregateKind = aggKind,
      aggregateId = aggId,
      schemaVersion = if (w.schemaSupported) ReadSideConstants.SupportedSchemaVersion else 99,
      occurredAtMillis = w.occurredAtMillis,
      operatorId = None,
      reason = None,
      payload = typedPayload
    )
    val ctx = IngestEnvelopeContext(moreJournalPending = w.moreJournalPending)
    val before = toSnapshot(seededState)
    ReadSideFold.ingestEnvelope(seededState, env, ctx) match {
      case ProjectionOutcome.Rejected(code) =>
        ExecutionResult(before, Outcome.Rejected(code.businessCode), before)
      case ProjectionOutcome.SucceededEmpty(next) =>
        ExecutionResult(before, Outcome.SucceededEmpty, toSnapshot(next))
      case ProjectionOutcome.Transitioned(target, value, next) =>
        ExecutionResult(before, Outcome.Transitioned(target, value), toSnapshot(next))
    }
  }

  test(
    "Non-zero sentinel R-18 probe: real payload ingestion applies non-zero items/amountMinor/bytes across WorkOrder, Lot, Area, GroupingLoad, and side-branch without side-channel hooks"
  ) {
    val base = buildState(
      SeedStateInput(
        projectionPhase = ProjectionLifecycle.RunningPhaseName,
        haltReason = HaltCause.NoneName,
        rebuildShadowReady = false,
        journalCursorCaughtUp = false,
        lastGlobalSeq = 20L,
        lastAggregateSeq = 10L,
        timelineEntryCount = 3L,
        sideBranchCount = 2L,
        groupingLoadCount = 1L,
        conwipMaxInFlightItems = 50L,
        conwipMaxInFlightBytes = 4096L,
        woTotalRegisteredItems = 12L,
        woUnscannedItems = 7L,
        woScannedItems = 5L,
        woDispatchedItems = 4L,
        woBusinessRejectedItems = 1L,
        woCompletedItems = 2L,
        woFailedItems = 1L,
        woUncertainItems = 1L,
        woInFlightItems = 0L,
        woPendingBreakpointItems = 0L,
        woTotalRegisteredAmountMinor = 1200L,
        woUnscannedAmountMinor = 700L,
        woScannedAmountMinor = 500L,
        woDispatchedAmountMinor = 400L,
        woBusinessRejectedAmountMinor = 100L,
        woCompletedAmountMinor = 200L,
        woFailedAmountMinor = 100L,
        woUncertainAmountMinor = 100L,
        woInFlightAmountMinor = 0L,
        woPendingBreakpointAmountMinor = 0L,
        woActiveWipBytes = 256L,
        lotTotalItems = 10L,
        lotLiveBranchItems = 7L,
        lotTerminalBranchItems = 3L,
        lotTotalAmountMinor = 1000L,
        lotLiveBranchAmountMinor = 700L,
        lotTerminalBranchAmountMinor = 300L,
        areaMaxItems = 20L,
        areaMaxBytes = 4096L,
        areaAllocatedItems = 4L,
        areaQueuedItems = 2L,
        areaInFlightItems = 2L,
        areaUsedBytes = 512L
      )
    )
    val woEnv = JournalEnvelopeAdapter.fromWorkOrderEvent(
      globalSeq = 21L,
      persistenceId = SeedPersistenceId,
      sequenceNr = 11L,
      workOrderId = SeedWorkOrderId,
      event = WorkOrderEvent.FeederCursorAdvanced(
        outcomeKind = ReadSideConstants.OutcomeDispatched,
        feederBlockedBy = FeederBlockedBy.None,
        nextCursor = FeederCursor("k-21", 2L),
        processBatchId = None,
        itemKey = None,
        itemCount = 5L,
        amountMinor = 500L,
        byteSize = 128L,
        rejectCode = None,
        atMillis = SeedOccurredAtMillis + 50L
      )
    )
    val afterWo = ReadSideFold.ingestEnvelope(base, woEnv) match {
      case ProjectionOutcome.Transitioned("projectionPhase", ProjectionLifecycle.RunningPhaseName, next) => next
      case other => fail(s"Expected Transitioned(Running), got $other")
    }
    val woAfter = afterWo.workOrders(SeedWorkOrderId)
    assert(woAfter.scannedItems == 10L)
    assert(woAfter.unscannedItems == 2L)
    assert(woAfter.dispatchedItems == 9L)
    assert(woAfter.inFlightItems == 5L)
    assert(woAfter.scannedAmountMinor == 1000L)
    assert(woAfter.unscannedAmountMinor == 200L)
    assert(woAfter.dispatchedAmountMinor == 900L)
    assert(woAfter.inFlightAmountMinor == 500L)
    assert(woAfter.conwipActiveWipBytes == 384L)
    assert(afterWo.journalCursor == JournalCursorStatus.CaughtUp)

    val lotEnv = JournalEnvelopeAdapter.fromLotEvent(
      globalSeq = 22L,
      persistenceId = "lot-tck-probe",
      sequenceNr = 1L,
      workOrderId = SeedWorkOrderId,
      originalLotId = SeedOriginalLotId,
      event = LotEvent.ProcessBatchDispatched(
        processBatchId = ProcessBatchId("pb-tck-nz"),
        nodeId = NodeId("n-entry"),
        executionTokenId = ExecutionTokenId("et-tck-nz"),
        itemCount = 5L,
        amountMinor = 500L,
        isDecisionPoint = false,
        countsTowardConservation = true,
        dispatchedAtMillis = SeedOccurredAtMillis + 51L
      )
    )
    val afterLot =
      ReadSideFold.ingestEnvelope(afterWo, lotEnv, IngestEnvelopeContext(moreJournalPending = true)) match {
        case ProjectionOutcome.SucceededEmpty(next) => next
        case other => fail(s"Expected SucceededEmpty(Lagging), got $other")
      }
    assert(afterLot.lots(SeedOriginalLotId).inFlightItems == 5L)
    assert(afterLot.lots(SeedOriginalLotId).inFlightAmountMinor == 500L)
    assert(afterLot.journalCursor == JournalCursorStatus.Lagging)

    val areaEnv = JournalEnvelopeAdapter.fromEquipmentManagerEvent(
      globalSeq = 23L,
      persistenceId = "area-tck-probe",
      sequenceNr = 1L,
      areaId = SeedAreaId,
      correlationId = SeedWorkOrderId.value,
      event = EquipmentManagerEvent.AreaBatchRegistered(
        ManagerQueuedEntry(
          processBatchId = ProcessBatchId("pb-tck-nz"),
          workOrderId = SeedWorkOrderId,
          lotId = SeedLotId,
          originalLotId = SeedOriginalLotId,
          itemCount = 5L,
          amountMinor = 500L,
          byteSize = 128L,
          groupKey = GroupKey("g-tck"),
          registeredAtMillis = SeedOccurredAtMillis + 52L
        )
      )
    )
    val afterArea = ReadSideFold.ingestEnvelope(afterLot, areaEnv) match {
      case ProjectionOutcome.Transitioned("projectionPhase", ProjectionLifecycle.RunningPhaseName, next) => next
      case other => fail(s"Expected Transitioned(Running), got $other")
    }
    assert(afterArea.areas(SeedAreaId).allocatedItems == 9L)
    assert(afterArea.areas(SeedAreaId).queuedItems == 7L)
    assert(afterArea.areas(SeedAreaId).usedBytes == 640L)
    assert(InvariantValidator.findFirstBreach(afterArea).isEmpty)

    // Non-zero sentinel probe through driveIngestEnvelope itself for GroupingLoad, SideBranch, and Primary WO dispatch
    val nonZeroSnap = StateSnapshot(
      areaAllocatedItems = 7L,
      areaInFlightItems = 2L,
      areaMaxBytes = 4096L,
      areaMaxItems = 20L,
      areaQueuedItems = 5L,
      conwipMaxInFlightBytes = 4096L,
      conwipMaxInFlightItems = 50L,
      groupingLoadCount = 1L,
      haltReason = HaltCause.NoneName,
      journalCursorCaughtUp = false,
      lastAggregateSeq = 10L,
      lastGlobalSeq = 20L,
      lotLiveBranchAmountMinor = 700L,
      lotLiveBranchItems = 7L,
      lotTerminalBranchAmountMinor = 300L,
      lotTerminalBranchItems = 3L,
      lotTotalAmountMinor = 1000L,
      lotTotalItems = 10L,
      projectionPhase = ProjectionLifecycle.RunningPhaseName,
      rebuildShadowReady = false,
      sideBranchCount = 2L,
      timelineEntryCount = 3L,
      violationCount = 0L,
      woActiveWipBytes = 256L,
      woBusinessRejectedAmountMinor = 100L,
      woBusinessRejectedItems = 1L,
      woCompletedAmountMinor = 300L,
      woCompletedItems = 3L,
      woDispatchedAmountMinor = 900L,
      woDispatchedItems = 9L,
      woFailedAmountMinor = 100L,
      woFailedItems = 1L,
      woInFlightAmountMinor = 300L,
      woInFlightItems = 3L,
      woPendingBreakpointAmountMinor = 100L,
      woPendingBreakpointItems = 1L,
      woScannedAmountMinor = 1000L,
      woScannedItems = 10L,
      woTotalRegisteredAmountMinor = 1200L,
      woTotalRegisteredItems = 12L,
      woUncertainAmountMinor = 100L,
      woUncertainItems = 1L,
      woUnscannedAmountMinor = 200L,
      woUnscannedItems = 2L
    )
    val groupingRes = driveIngestEnvelope(
      Witness(
        state = nonZeroSnap,
        countsTowardConservation = false,
        deltaAmountMinor = 500L,
        deltaBytes = 128L,
        deltaItems = 5L,
        envelopeAggregateSeq = 11L,
        envelopeGlobalSeq = 21L,
        eventTypeKnown = true,
        identityMatches = true,
        isGroupingLoad = true,
        moreJournalPending = false,
        occurredAtMillis = SeedOccurredAtMillis + 60L,
        schemaSupported = true,
        storedFlagMatches = true,
        targetEntryExists = true
      )
    )
    assert(groupingRes.outcome == Outcome.Transitioned("projectionPhase", ProjectionLifecycle.RunningPhaseName))
    assert(groupingRes.after.groupingLoadCount == nonZeroSnap.groupingLoadCount + 1L)
    assert(groupingRes.after.timelineEntryCount == nonZeroSnap.timelineEntryCount + 1L)
    assert(groupingRes.after.areaQueuedItems == 0L)
    assert(groupingRes.after.areaInFlightItems == 7L)
    assert(groupingRes.after.woDispatchedItems == nonZeroSnap.woDispatchedItems)
    assert(groupingRes.after.lotTotalItems == nonZeroSnap.lotTotalItems)

    val sideRes = driveIngestEnvelope(
      Witness(
        state = nonZeroSnap,
        countsTowardConservation = false,
        deltaAmountMinor = 500L,
        deltaBytes = 128L,
        deltaItems = 5L,
        envelopeAggregateSeq = 11L,
        envelopeGlobalSeq = 21L,
        eventTypeKnown = true,
        identityMatches = true,
        isGroupingLoad = false,
        moreJournalPending = true,
        occurredAtMillis = SeedOccurredAtMillis + 61L,
        schemaSupported = true,
        storedFlagMatches = true,
        targetEntryExists = true
      )
    )
    assert(sideRes.outcome == Outcome.SucceededEmpty)
    assert(sideRes.after.sideBranchCount == nonZeroSnap.sideBranchCount + 1L)
    assert(sideRes.after.woDispatchedItems == nonZeroSnap.woDispatchedItems)
    assert(sideRes.after.lotLiveBranchItems == nonZeroSnap.lotLiveBranchItems)

    val primaryWoRes = driveIngestEnvelope(
      Witness(
        state = nonZeroSnap,
        countsTowardConservation = true,
        deltaAmountMinor = 500L,
        deltaBytes = 128L,
        deltaItems = 5L,
        envelopeAggregateSeq = 11L,
        envelopeGlobalSeq = 21L,
        eventTypeKnown = true,
        identityMatches = true,
        isGroupingLoad = false,
        moreJournalPending = false,
        occurredAtMillis = SeedOccurredAtMillis + 62L,
        schemaSupported = true,
        storedFlagMatches = true,
        targetEntryExists = true
      )
    )
    assert(primaryWoRes.outcome == Outcome.Transitioned("projectionPhase", ProjectionLifecycle.RunningPhaseName))
    assert(primaryWoRes.after.woTotalRegisteredItems == nonZeroSnap.woTotalRegisteredItems + 5L)
    assert(primaryWoRes.after.woScannedItems == nonZeroSnap.woScannedItems + 5L)
    assert(primaryWoRes.after.woDispatchedItems == nonZeroSnap.woDispatchedItems + 5L)
    assert(primaryWoRes.after.woInFlightItems == nonZeroSnap.woInFlightItems + 5L)
    assert(primaryWoRes.after.woUnscannedItems == nonZeroSnap.woUnscannedItems)
    assert(primaryWoRes.after.woTotalRegisteredAmountMinor == nonZeroSnap.woTotalRegisteredAmountMinor + 500L)
    assert(primaryWoRes.after.woScannedAmountMinor == nonZeroSnap.woScannedAmountMinor + 500L)
    assert(primaryWoRes.after.woDispatchedAmountMinor == nonZeroSnap.woDispatchedAmountMinor + 500L)
    assert(primaryWoRes.after.woInFlightAmountMinor == nonZeroSnap.woInFlightAmountMinor + 500L)
    assert(primaryWoRes.after.woActiveWipBytes == nonZeroSnap.woActiveWipBytes + 128L)
  }
}

final class ReadSideProjectionFoldReadTablesContractDriverSpec
    extends ReadSideProjectionFoldReadTablesEarsContractSpec {
  import ReadSideProjectionContractTckHarness._
  import ReadSideProjectionFoldReadTablesEarsContract._

  private def toSnapshot(st: ReadSideProjectionState): StateSnapshot = {
    val m = extractMetrics(st)
    StateSnapshot(
      areaAllocatedItems = m.areaAllocatedItems,
      areaInFlightItems = m.areaInFlightItems,
      areaMaxBytes = m.areaMaxBytes,
      areaMaxItems = m.areaMaxItems,
      areaQueuedItems = m.areaQueuedItems,
      areaUsedBytes = m.areaUsedBytes,
      conwipMaxInFlightBytes = m.conwipMaxInFlightBytes,
      conwipMaxInFlightItems = m.conwipMaxInFlightItems,
      groupingLoadCount = m.groupingLoadCount,
      haltReason = m.haltReason,
      lastAggregateSeq = m.lastAggregateSeq,
      lastGlobalSeq = m.lastGlobalSeq,
      lotLiveBranchAmountMinor = m.lotLiveBranchAmountMinor,
      lotLiveBranchItems = m.lotLiveBranchItems,
      lotTerminalBranchAmountMinor = m.lotTerminalBranchAmountMinor,
      lotTerminalBranchItems = m.lotTerminalBranchItems,
      lotTotalAmountMinor = m.lotTotalAmountMinor,
      lotTotalItems = m.lotTotalItems,
      projectionPhase = m.projectionPhase,
      rebuildShadowReady = m.rebuildShadowReady,
      sideBranchCount = m.sideBranchCount,
      timelineEntryCount = m.timelineEntryCount,
      violationCount = m.violationCount,
      woActiveWipBytes = m.woActiveWipBytes,
      woBusinessRejectedAmountMinor = m.woBusinessRejectedAmountMinor,
      woBusinessRejectedItems = m.woBusinessRejectedItems,
      woCompletedAmountMinor = m.woCompletedAmountMinor,
      woCompletedItems = m.woCompletedItems,
      woDispatchedAmountMinor = m.woDispatchedAmountMinor,
      woDispatchedItems = m.woDispatchedItems,
      woFailedAmountMinor = m.woFailedAmountMinor,
      woFailedItems = m.woFailedItems,
      woInFlightAmountMinor = m.woInFlightAmountMinor,
      woInFlightItems = m.woInFlightItems,
      woPendingBreakpointAmountMinor = m.woPendingBreakpointAmountMinor,
      woPendingBreakpointItems = m.woPendingBreakpointItems,
      woScannedAmountMinor = m.woScannedAmountMinor,
      woScannedItems = m.woScannedItems,
      woTotalRegisteredAmountMinor = m.woTotalRegisteredAmountMinor,
      woTotalRegisteredItems = m.woTotalRegisteredItems,
      woUncertainAmountMinor = m.woUncertainAmountMinor,
      woUncertainItems = m.woUncertainItems,
      woUnscannedAmountMinor = m.woUnscannedAmountMinor,
      woUnscannedItems = m.woUnscannedItems
    )
  }

  override protected def driveFoldReadTables(w: Witness): ExecutionResult = {
    val s = w.state
    val initial = buildState(
      SeedStateInput(
        projectionPhase = s.projectionPhase,
        haltReason = s.haltReason,
        rebuildShadowReady = s.rebuildShadowReady,
        lastGlobalSeq = s.lastGlobalSeq,
        lastAggregateSeq = s.lastAggregateSeq,
        violationCount = s.violationCount,
        timelineEntryCount = s.timelineEntryCount,
        sideBranchCount = s.sideBranchCount,
        groupingLoadCount = s.groupingLoadCount,
        conwipMaxInFlightItems = s.conwipMaxInFlightItems,
        conwipMaxInFlightBytes = s.conwipMaxInFlightBytes,
        woTotalRegisteredItems = s.woTotalRegisteredItems,
        woUnscannedItems = s.woUnscannedItems,
        woScannedItems = s.woScannedItems,
        woDispatchedItems = s.woDispatchedItems,
        woBusinessRejectedItems = s.woBusinessRejectedItems,
        woCompletedItems = s.woCompletedItems,
        woFailedItems = s.woFailedItems,
        woUncertainItems = s.woUncertainItems,
        woInFlightItems = s.woInFlightItems,
        woPendingBreakpointItems = s.woPendingBreakpointItems,
        woTotalRegisteredAmountMinor = s.woTotalRegisteredAmountMinor,
        woUnscannedAmountMinor = s.woUnscannedAmountMinor,
        woScannedAmountMinor = s.woScannedAmountMinor,
        woDispatchedAmountMinor = s.woDispatchedAmountMinor,
        woBusinessRejectedAmountMinor = s.woBusinessRejectedAmountMinor,
        woCompletedAmountMinor = s.woCompletedAmountMinor,
        woFailedAmountMinor = s.woFailedAmountMinor,
        woUncertainAmountMinor = s.woUncertainAmountMinor,
        woInFlightAmountMinor = s.woInFlightAmountMinor,
        woPendingBreakpointAmountMinor = s.woPendingBreakpointAmountMinor,
        woActiveWipBytes = s.woActiveWipBytes,
        lotTotalItems = s.lotTotalItems,
        lotLiveBranchItems = s.lotLiveBranchItems,
        lotTerminalBranchItems = s.lotTerminalBranchItems,
        lotTotalAmountMinor = s.lotTotalAmountMinor,
        lotLiveBranchAmountMinor = s.lotLiveBranchAmountMinor,
        lotTerminalBranchAmountMinor = s.lotTerminalBranchAmountMinor,
        areaMaxItems = s.areaMaxItems,
        areaMaxBytes = s.areaMaxBytes,
        areaAllocatedItems = s.areaAllocatedItems,
        areaQueuedItems = s.areaQueuedItems,
        areaInFlightItems = s.areaInFlightItems,
        areaUsedBytes = s.areaUsedBytes
      )
    )
    val tableKind = FoldTableKind.parse(w.tableKind).getOrElse(FoldTableKind.WorkOrderView)
    val targetId = tableKind match {
      case FoldTableKind.WorkOrderView => SeedWorkOrderId.value
      case FoldTableKind.LotView | FoldTableKind.SplitMergeEdge => SeedOriginalLotId.value
      case FoldTableKind.ControlPlaneView => ReadSideConstants.ControlPlaneSingletonId
      case FoldTableKind.EquipmentAreaView | FoldTableKind.GroupingLoad => SeedAreaId.value
    }
    val cmd = FoldReadTableCommand(
      tableKind = tableKind,
      targetId = targetId,
      expectedIdentity = if (w.identityMatches) targetId else s"$targetId-mismatch",
      targetEntryExists = w.targetEntryExists,
      storedFlagMatches = w.storedFlagMatches,
      countsTowardConservation = w.countsTowardConservation,
      deltaItems = w.deltaItems,
      deltaAmountMinor = w.deltaAmountMinor,
      deltaBytes = w.deltaBytes,
      zeroItemProcessBatch = w.zeroItemProcessBatch,
      lotIdMutatedOnGrouping = w.lotIdMutatedOnGrouping,
      occurredAtMillis = SeedOccurredAtMillis + 1L,
      workOrderId = Some(SeedWorkOrderId),
      lotId = Some(SeedLotId)
    )
    val before = toSnapshot(initial)
    ReadSideFold.foldReadTable(initial, cmd) match {
      case ProjectionOutcome.Rejected(code) =>
        ExecutionResult(before, Outcome.Rejected(code.businessCode), before)
      case ProjectionOutcome.SucceededEmpty(next) =>
        ExecutionResult(before, Outcome.SucceededEmpty, toSnapshot(next))
      case ProjectionOutcome.Transitioned(target, value, next) =>
        ExecutionResult(before, Outcome.Transitioned(target, value), toSnapshot(next))
    }
  }

  test(
    "Non-zero sentinel R-18 probe: driveFoldReadTables applies non-zero (deltaItems, deltaAmountMinor, deltaBytes) across WorkOrderView, LotView, EquipmentAreaView, and SplitMergeEdge"
  ) {
    val base = StateSnapshot(
      areaAllocatedItems = 6L,
      areaInFlightItems = 2L,
      areaMaxBytes = 4096L,
      areaMaxItems = 20L,
      areaQueuedItems = 4L,
      areaUsedBytes = 512L,
      conwipMaxInFlightBytes = 4096L,
      conwipMaxInFlightItems = 50L,
      groupingLoadCount = 1L,
      haltReason = HaltCause.NoneName,
      lastAggregateSeq = 10L,
      lastGlobalSeq = 20L,
      lotLiveBranchAmountMinor = 700L,
      lotLiveBranchItems = 7L,
      lotTerminalBranchAmountMinor = 300L,
      lotTerminalBranchItems = 3L,
      lotTotalAmountMinor = 1000L,
      lotTotalItems = 10L,
      projectionPhase = ProjectionLifecycle.RunningPhaseName,
      rebuildShadowReady = false,
      sideBranchCount = 2L,
      timelineEntryCount = 3L,
      violationCount = 0L,
      woActiveWipBytes = 256L,
      woBusinessRejectedAmountMinor = 100L,
      woBusinessRejectedItems = 1L,
      woCompletedAmountMinor = 300L,
      woCompletedItems = 3L,
      woDispatchedAmountMinor = 900L,
      woDispatchedItems = 9L,
      woFailedAmountMinor = 100L,
      woFailedItems = 1L,
      woInFlightAmountMinor = 300L,
      woInFlightItems = 3L,
      woPendingBreakpointAmountMinor = 100L,
      woPendingBreakpointItems = 1L,
      woScannedAmountMinor = 1000L,
      woScannedItems = 10L,
      woTotalRegisteredAmountMinor = 1200L,
      woTotalRegisteredItems = 12L,
      woUncertainAmountMinor = 100L,
      woUncertainItems = 1L,
      woUnscannedAmountMinor = 200L,
      woUnscannedItems = 2L
    )

    def mkWitness(kind: String, counts: Boolean = true): Witness = Witness(
      state = base,
      countsTowardConservation = counts,
      deltaAmountMinor = 500L,
      deltaBytes = 128L,
      deltaItems = 5L,
      identityMatches = true,
      lotIdMutatedOnGrouping = false,
      storedFlagMatches = true,
      tableKind = kind,
      targetEntryExists = true,
      zeroItemProcessBatch = false
    )

    val woRes = driveFoldReadTables(mkWitness(FoldTableKind.WorkOrderViewName))
    assert(woRes.outcome == Outcome.SucceededEmpty)
    assert(woRes.after.woTotalRegisteredItems == base.woTotalRegisteredItems + 5L)
    assert(woRes.after.woScannedItems == base.woScannedItems + 5L)
    assert(woRes.after.woDispatchedItems == base.woDispatchedItems + 5L)
    assert(woRes.after.woInFlightItems == base.woInFlightItems + 5L)
    assert(woRes.after.woTotalRegisteredAmountMinor == base.woTotalRegisteredAmountMinor + 500L)
    assert(woRes.after.woScannedAmountMinor == base.woScannedAmountMinor + 500L)
    assert(woRes.after.woDispatchedAmountMinor == base.woDispatchedAmountMinor + 500L)
    assert(woRes.after.woInFlightAmountMinor == base.woInFlightAmountMinor + 500L)
    assert(woRes.after.woActiveWipBytes == base.woActiveWipBytes + 128L)
    assert(woRes.after.timelineEntryCount == base.timelineEntryCount + 1L)

    val lotRes = driveFoldReadTables(mkWitness(FoldTableKind.LotViewName))
    assert(lotRes.outcome == Outcome.SucceededEmpty)
    assert(lotRes.after.lotTotalItems == base.lotTotalItems + 5L)
    assert(lotRes.after.lotLiveBranchItems == base.lotLiveBranchItems + 5L)
    assert(lotRes.after.lotTotalAmountMinor == base.lotTotalAmountMinor + 500L)
    assert(lotRes.after.lotLiveBranchAmountMinor == base.lotLiveBranchAmountMinor + 500L)
    assert(lotRes.after.timelineEntryCount == base.timelineEntryCount + 1L)

    val areaRes = driveFoldReadTables(mkWitness(FoldTableKind.EquipmentAreaViewName))
    assert(areaRes.outcome == Outcome.SucceededEmpty)
    assert(areaRes.after.areaAllocatedItems == base.areaAllocatedItems + 5L)
    assert(areaRes.after.areaQueuedItems == base.areaQueuedItems + 5L)
    assert(areaRes.after.areaUsedBytes == base.areaUsedBytes + 128L)
    assert(areaRes.after.timelineEntryCount == base.timelineEntryCount + 1L)

    val edgeRes = driveFoldReadTables(mkWitness(FoldTableKind.SplitMergeEdgeName))
    assert(edgeRes.outcome == Outcome.SucceededEmpty)
    assert(edgeRes.after.lotTotalItems == base.lotTotalItems + 5L)
    assert(edgeRes.after.lotLiveBranchItems == base.lotLiveBranchItems + 5L)
    assert(edgeRes.after.lotTotalAmountMinor == base.lotTotalAmountMinor + 500L)
    assert(edgeRes.after.lotLiveBranchAmountMinor == base.lotLiveBranchAmountMinor + 500L)
    assert(edgeRes.after.timelineEntryCount == base.timelineEntryCount + 1L)

    val sideRes = driveFoldReadTables(mkWitness(FoldTableKind.SplitMergeEdgeName, counts = false))
    assert(sideRes.outcome == Outcome.SucceededEmpty)
    assert(sideRes.after.sideBranchCount == base.sideBranchCount + 1L)
    assert(sideRes.after.lotTotalItems == base.lotTotalItems)
    assert(sideRes.after.lotTotalAmountMinor == base.lotTotalAmountMinor)
  }
}

final class ReadSideProjectionValidateInvariantsContractDriverSpec
    extends ReadSideProjectionValidateInvariantsEarsContractSpec {
  import ReadSideProjectionContractTckHarness._
  import ReadSideProjectionValidateInvariantsEarsContract._

  private def toSnapshot(st: ReadSideProjectionState): StateSnapshot = {
    val m = extractMetrics(st)
    StateSnapshot(
      areaAllocatedItems = m.areaAllocatedItems,
      areaInFlightItems = m.areaInFlightItems,
      areaMaxBytes = m.areaMaxBytes,
      areaMaxItems = m.areaMaxItems,
      areaQueuedItems = m.areaQueuedItems,
      areaUsedBytes = m.areaUsedBytes,
      conwipMaxInFlightBytes = m.conwipMaxInFlightBytes,
      conwipMaxInFlightItems = m.conwipMaxInFlightItems,
      groupingLoadCount = m.groupingLoadCount,
      haltReason = m.haltReason,
      journalCursorCaughtUp = m.journalCursorCaughtUp,
      lastAggregateSeq = m.lastAggregateSeq,
      lastGlobalSeq = m.lastGlobalSeq,
      lotLiveBranchAmountMinor = m.lotLiveBranchAmountMinor,
      lotLiveBranchItems = m.lotLiveBranchItems,
      lotTerminalBranchAmountMinor = m.lotTerminalBranchAmountMinor,
      lotTerminalBranchItems = m.lotTerminalBranchItems,
      lotTotalAmountMinor = m.lotTotalAmountMinor,
      lotTotalItems = m.lotTotalItems,
      projectionPhase = m.projectionPhase,
      rebuildShadowReady = m.rebuildShadowReady,
      sideBranchCount = m.sideBranchCount,
      timelineEntryCount = m.timelineEntryCount,
      violationCount = m.violationCount,
      woActiveWipBytes = m.woActiveWipBytes,
      woBusinessRejectedAmountMinor = m.woBusinessRejectedAmountMinor,
      woBusinessRejectedItems = m.woBusinessRejectedItems,
      woCompletedAmountMinor = m.woCompletedAmountMinor,
      woCompletedItems = m.woCompletedItems,
      woDispatchedAmountMinor = m.woDispatchedAmountMinor,
      woDispatchedItems = m.woDispatchedItems,
      woFailedAmountMinor = m.woFailedAmountMinor,
      woFailedItems = m.woFailedItems,
      woInFlightAmountMinor = m.woInFlightAmountMinor,
      woInFlightItems = m.woInFlightItems,
      woPendingBreakpointAmountMinor = m.woPendingBreakpointAmountMinor,
      woPendingBreakpointItems = m.woPendingBreakpointItems,
      woScannedAmountMinor = m.woScannedAmountMinor,
      woScannedItems = m.woScannedItems,
      woTotalRegisteredAmountMinor = m.woTotalRegisteredAmountMinor,
      woTotalRegisteredItems = m.woTotalRegisteredItems,
      woUncertainAmountMinor = m.woUncertainAmountMinor,
      woUncertainItems = m.woUncertainItems,
      woUnscannedAmountMinor = m.woUnscannedAmountMinor,
      woUnscannedItems = m.woUnscannedItems
    )
  }

  override protected def driveValidateInvariants(w: Witness): ExecutionResult = {
    val s = w.state
    val initial = buildState(
      SeedStateInput(
        projectionPhase = s.projectionPhase,
        haltReason = s.haltReason,
        rebuildShadowReady = s.rebuildShadowReady,
        journalCursorCaughtUp = s.journalCursorCaughtUp,
        lastGlobalSeq = s.lastGlobalSeq,
        lastAggregateSeq = s.lastAggregateSeq,
        violationCount = s.violationCount,
        timelineEntryCount = s.timelineEntryCount,
        sideBranchCount = s.sideBranchCount,
        groupingLoadCount = s.groupingLoadCount,
        conwipMaxInFlightItems = s.conwipMaxInFlightItems,
        conwipMaxInFlightBytes = s.conwipMaxInFlightBytes,
        woTotalRegisteredItems = s.woTotalRegisteredItems,
        woUnscannedItems = s.woUnscannedItems,
        woScannedItems = s.woScannedItems,
        woDispatchedItems = s.woDispatchedItems,
        woBusinessRejectedItems = s.woBusinessRejectedItems,
        woCompletedItems = s.woCompletedItems,
        woFailedItems = s.woFailedItems,
        woUncertainItems = s.woUncertainItems,
        woInFlightItems = s.woInFlightItems,
        woPendingBreakpointItems = s.woPendingBreakpointItems,
        woTotalRegisteredAmountMinor = s.woTotalRegisteredAmountMinor,
        woUnscannedAmountMinor = s.woUnscannedAmountMinor,
        woScannedAmountMinor = s.woScannedAmountMinor,
        woDispatchedAmountMinor = s.woDispatchedAmountMinor,
        woBusinessRejectedAmountMinor = s.woBusinessRejectedAmountMinor,
        woCompletedAmountMinor = s.woCompletedAmountMinor,
        woFailedAmountMinor = s.woFailedAmountMinor,
        woUncertainAmountMinor = s.woUncertainAmountMinor,
        woInFlightAmountMinor = s.woInFlightAmountMinor,
        woPendingBreakpointAmountMinor = s.woPendingBreakpointAmountMinor,
        woActiveWipBytes = s.woActiveWipBytes,
        lotTotalItems = s.lotTotalItems,
        lotLiveBranchItems = s.lotLiveBranchItems,
        lotTerminalBranchItems = s.lotTerminalBranchItems,
        lotTotalAmountMinor = s.lotTotalAmountMinor,
        lotLiveBranchAmountMinor = s.lotLiveBranchAmountMinor,
        lotTerminalBranchAmountMinor = s.lotTerminalBranchAmountMinor,
        areaMaxItems = s.areaMaxItems,
        areaMaxBytes = s.areaMaxBytes,
        areaAllocatedItems = s.areaAllocatedItems,
        areaQueuedItems = s.areaQueuedItems,
        areaInFlightItems = s.areaInFlightItems,
        areaUsedBytes = s.areaUsedBytes
      )
    )
    val external = InvariantCheckWitness(
      feedbackAckReleasedCapacity = w.feedbackAckReleasedCapacity,
      pbSumOrLotIdBroken = w.pbSumOrLotIdBroken,
      authGenIsolationBroken = w.authGenIsolationBroken,
      multiHoldOrthogonalityBroken = w.multiHoldOrthogonalityBroken,
      decisionPointDefaultSucceeded = w.decisionPointDefaultSucceeded,
      threeTimestampOrIdleBroken = w.threeTimestampOrIdleBroken,
      activationOrTombstoneBroken = w.activationOrTombstoneBroken
    )
    val before = toSnapshot(initial)
    InvariantValidator.validate(initial, external, SeedOccurredAtMillis + 1L) match {
      case ProjectionOutcome.Rejected(code) =>
        ExecutionResult(before, Outcome.Rejected(code.businessCode), before)
      case ProjectionOutcome.SucceededEmpty(next) =>
        ExecutionResult(before, Outcome.SucceededEmpty, toSnapshot(next))
      case ProjectionOutcome.Transitioned(target, value, next) =>
        ExecutionResult(before, Outcome.Transitioned(target, value), toSnapshot(next))
    }
  }
}

final class ReadSideProjectionRebuildBlueGreenContractDriverSpec
    extends ReadSideProjectionRebuildBlueGreenEarsContractSpec {
  import ReadSideProjectionContractTckHarness._
  import ReadSideProjectionRebuildBlueGreenEarsContract._

  private def toSnapshot(st: ReadSideProjectionState): StateSnapshot = {
    val m = extractMetrics(st)
    StateSnapshot(
      activeBlueGreenSlot = m.activeBlueGreenSlot,
      areaMaxBytes = m.areaMaxBytes,
      areaMaxItems = m.areaMaxItems,
      conwipMaxInFlightBytes = m.conwipMaxInFlightBytes,
      conwipMaxInFlightItems = m.conwipMaxInFlightItems,
      groupingLoadCount = m.groupingLoadCount,
      haltReason = m.haltReason,
      journalCursorCaughtUp = m.journalCursorCaughtUp,
      lastAggregateSeq = m.lastAggregateSeq,
      lastGlobalSeq = m.lastGlobalSeq,
      projectionPhase = m.projectionPhase,
      rebuildShadowReady = m.rebuildShadowReady,
      sideBranchCount = m.sideBranchCount,
      timelineEntryCount = m.timelineEntryCount,
      violationCount = m.violationCount
    )
  }

  override protected def driveRebuildBlueGreen(w: Witness): ExecutionResult = {
    val s = w.state
    val initial = buildState(
      SeedStateInput(
        projectionPhase = s.projectionPhase,
        haltReason = s.haltReason,
        rebuildShadowReady = s.rebuildShadowReady,
        activeBlueGreenSlot = s.activeBlueGreenSlot,
        journalCursorCaughtUp = s.journalCursorCaughtUp,
        lastGlobalSeq = s.lastGlobalSeq,
        lastAggregateSeq = s.lastAggregateSeq,
        violationCount = s.violationCount,
        timelineEntryCount = s.timelineEntryCount,
        sideBranchCount = s.sideBranchCount,
        groupingLoadCount = s.groupingLoadCount,
        conwipMaxInFlightItems = s.conwipMaxInFlightItems,
        conwipMaxInFlightBytes = s.conwipMaxInFlightBytes,
        areaMaxItems = s.areaMaxItems,
        areaMaxBytes = s.areaMaxBytes
      )
    )
    val action: RebuildBlueGreenAction = w.rebuildAction match {
      case "Start" =>
        RebuildBlueGreenAction.Start(
          operatorId = if (w.operatorPresent) "op-tck" else "",
          reason = if (w.reasonPresent) "audited-rebuild" else ""
        )
      case "MarkShadowReady" =>
        RebuildBlueGreenAction.MarkShadowReady(w.shadowVerified)
      case "CommitSwap" =>
        RebuildBlueGreenAction.CommitSwap
      case other =>
        throw new IllegalArgumentException(s"Unsupported rebuildAction: $other")
    }
    val before = toSnapshot(initial)
    ReadSideFold.rebuildBlueGreen(initial, action) match {
      case ProjectionOutcome.Rejected(code) =>
        ExecutionResult(before, Outcome.Rejected(code.businessCode), before)
      case ProjectionOutcome.SucceededEmpty(next) =>
        ExecutionResult(before, Outcome.SucceededEmpty, toSnapshot(next))
      case ProjectionOutcome.Transitioned(target, value, next) =>
        ExecutionResult(before, Outcome.Transitioned(target, value), toSnapshot(next))
    }
  }
}

final class ReadSideProjectionOnRecoveryCompletedContractDriverSpec
    extends ReadSideProjectionOnRecoveryCompletedEarsContractSpec {
  import ReadSideProjectionContractTckHarness._
  import ReadSideProjectionOnRecoveryCompletedEarsContract._

  private def toSnapshot(st: ReadSideProjectionState): StateSnapshot = {
    val m = extractMetrics(st)
    StateSnapshot(
      areaMaxBytes = m.areaMaxBytes,
      areaMaxItems = m.areaMaxItems,
      conwipMaxInFlightBytes = m.conwipMaxInFlightBytes,
      conwipMaxInFlightItems = m.conwipMaxInFlightItems,
      groupingLoadCount = m.groupingLoadCount,
      haltReason = m.haltReason,
      journalCursorCaughtUp = m.journalCursorCaughtUp,
      lastAggregateSeq = m.lastAggregateSeq,
      lastGlobalSeq = m.lastGlobalSeq,
      projectionPhase = m.projectionPhase,
      rebuildShadowReady = m.rebuildShadowReady,
      sideBranchCount = m.sideBranchCount,
      timelineEntryCount = m.timelineEntryCount,
      violationCount = m.violationCount
    )
  }

  override protected def driveOnRecoveryCompleted(w: Witness): ExecutionResult = {
    val s = w.state
    val initial = buildState(
      SeedStateInput(
        projectionPhase = s.projectionPhase,
        haltReason = s.haltReason,
        rebuildShadowReady = s.rebuildShadowReady,
        journalCursorCaughtUp = s.journalCursorCaughtUp,
        lastGlobalSeq = s.lastGlobalSeq,
        lastAggregateSeq = s.lastAggregateSeq,
        violationCount = s.violationCount,
        timelineEntryCount = s.timelineEntryCount,
        sideBranchCount = s.sideBranchCount,
        groupingLoadCount = s.groupingLoadCount,
        conwipMaxInFlightItems = s.conwipMaxInFlightItems,
        conwipMaxInFlightBytes = s.conwipMaxInFlightBytes,
        areaMaxItems = s.areaMaxItems,
        areaMaxBytes = s.areaMaxBytes
      )
    )
    val before = toSnapshot(initial)
    ReadSideFold.onRecoveryCompleted(initial, journalHasLag = w.journalHasLag) match {
      case ProjectionOutcome.Rejected(code) =>
        ExecutionResult(before, Outcome.Rejected(code.businessCode), before)
      case ProjectionOutcome.SucceededEmpty(next) =>
        ExecutionResult(before, Outcome.SucceededEmpty, toSnapshot(next))
      case ProjectionOutcome.Transitioned(target, value, next) =>
        ExecutionResult(before, Outcome.Transitioned(target, value), toSnapshot(next))
    }
  }
}

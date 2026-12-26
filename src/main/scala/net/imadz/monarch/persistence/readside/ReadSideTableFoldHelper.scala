package net.imadz.monarch.persistence.readside

import net.imadz.monarch.domain._

/** Pure table-level fold helper for `ReadSideProjection.FoldReadTables` (`R-21`, <= 300 LOC, CCN <= 8). */
private[readside] object ReadSideTableFoldHelper {

  def foldReadTable(state: ReadSideProjectionState, cmd: FoldReadTableCommand): ProjectionOutcome =
    state.lifecycle match {
      case ProjectionLifecycle.Halted(_) =>
        ProjectionOutcome.Rejected(CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionHalted))
      case ProjectionLifecycle.Rebuilding(_, _, _, _) =>
        ProjectionOutcome.Rejected(CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionRebuilding))
      case ProjectionLifecycle.Running =>
        validateFoldCommand(state, cmd) match {
          case Left(reject) => ProjectionOutcome.Rejected(reject)
          case Right(()) => ProjectionOutcome.SucceededEmpty(applyFoldTableDelta(state, cmd))
        }
    }

  private def validateFoldCommand(
      state: ReadSideProjectionState,
      cmd: FoldReadTableCommand
  ): Either[RejectCode, Unit] =
    if (cmd.targetId.trim.isEmpty || cmd.targetId != cmd.expectedIdentity) {
      Left(CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionEntityIdentityMismatch))
    } else if (!cmd.targetEntryExists || !targetRowExistsInState(state, cmd)) {
      Left(CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionTargetEntryNotFound))
    } else if (!cmd.storedFlagMatches) {
      Left(CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionStoredFlagConflict))
    } else if (cmd.deltaItems < 0L) {
      Left(CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionNegativeItems))
    } else if (cmd.deltaAmountMinor < 0L) {
      Left(CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionNegativeAmount))
    } else if (cmd.deltaBytes < 0L) {
      Left(CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionNegativeBytes))
    } else {
      validateTableSpecificGuards(cmd)
    }

  private def targetRowExistsInState(state: ReadSideProjectionState, cmd: FoldReadTableCommand): Boolean =
    cmd.tableKind match {
      case FoldTableKind.WorkOrderView => state.workOrders.contains(WorkOrderId(cmd.targetId))
      case FoldTableKind.LotView | FoldTableKind.SplitMergeEdge => state.lots.contains(OriginalLotId(cmd.targetId))
      case FoldTableKind.ControlPlaneView => cmd.targetId == state.controlPlane.singletonId
      case FoldTableKind.EquipmentAreaView | FoldTableKind.GroupingLoad => state.areas.contains(AreaId(cmd.targetId))
    }

  private def validateTableSpecificGuards(cmd: FoldReadTableCommand): Either[RejectCode, Unit] =
    cmd.tableKind match {
      case FoldTableKind.LotView | FoldTableKind.EquipmentAreaView if cmd.zeroItemProcessBatch =>
        Left(CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionZeroItemBatchForbidden))
      case FoldTableKind.EquipmentAreaView if cmd.deltaItems == 0L && cmd.deltaBytes > 0L =>
        Left(CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionZeroItemBatchForbidden))
      case FoldTableKind.GroupingLoad if cmd.lotIdMutatedOnGrouping =>
        Left(CoreRejectCodes.harmless(ReadSideRejectCodes.ProjectionGroupingLotIdMutation))
      case _ =>
        Right(())
    }

  private def applyFoldTableDelta(
      state: ReadSideProjectionState,
      cmd: FoldReadTableCommand
  ): ReadSideProjectionState = {
    val tlEntry = TimelineView(
      globalSeq = state.lastGlobalSeq,
      occurredAtMillis = cmd.occurredAtMillis,
      correlationId = cmd.targetId,
      lane = tableLane(cmd.tableKind),
      aggregateType = cmd.tableKind.name,
      aggregateId = cmd.targetId,
      eventType = s"${ReadSideMessages.FoldEventPrefix}${cmd.tableKind.name}",
      summary = s"${ReadSideMessages.FoldSummaryPrefix}${cmd.tableKind.name}",
      workOrderId = None,
      originalLotId = None,
      lotId = None,
      equipmentId = None,
      areaId = None,
      equipmentAreaBatchId = None,
      operatorId = None,
      reason = None
    )
    val base = state.copy(timeline = state.timeline :+ tlEntry)
    cmd.tableKind match {
      case FoldTableKind.WorkOrderView => foldWorkOrderDelta(base, cmd)
      case FoldTableKind.LotView | FoldTableKind.SplitMergeEdge => foldLotDelta(base, cmd)
      case FoldTableKind.ControlPlaneView => base
      case FoldTableKind.EquipmentAreaView => foldAreaDelta(base, cmd)
      case FoldTableKind.GroupingLoad => base.copy(groupingLoadCount = base.groupingLoadCount + 1L)
    }
  }

  private def tableLane(kind: FoldTableKind): TimelineLane = kind match {
    case FoldTableKind.EquipmentAreaView | FoldTableKind.GroupingLoad => TimelineLane.Physical
    case FoldTableKind.ControlPlaneView => TimelineLane.Control
    case FoldTableKind.WorkOrderView | FoldTableKind.LotView | FoldTableKind.SplitMergeEdge => TimelineLane.Judgment
  }

  private def foldWorkOrderDelta(state: ReadSideProjectionState, cmd: FoldReadTableCommand): ReadSideProjectionState =
    if (!cmd.countsTowardConservation) {
      state.copy(sideBranchCount = state.sideBranchCount + 1L)
    } else {
      val woId = WorkOrderId(cmd.targetId)
      state.workOrders.get(woId) match {
        case None => state
        case Some(wo) =>
          val updated = wo.copy(
            totalRegisteredItems = wo.totalRegisteredItems + cmd.deltaItems,
            scannedItems = wo.scannedItems + cmd.deltaItems,
            dispatchedItems = wo.dispatchedItems + cmd.deltaItems,
            inFlightItems = wo.inFlightItems + cmd.deltaItems,
            totalRegisteredAmountMinor = wo.totalRegisteredAmountMinor + cmd.deltaAmountMinor,
            scannedAmountMinor = wo.scannedAmountMinor + cmd.deltaAmountMinor,
            dispatchedAmountMinor = wo.dispatchedAmountMinor + cmd.deltaAmountMinor,
            inFlightAmountMinor = wo.inFlightAmountMinor + cmd.deltaAmountMinor,
            conwipActiveWipBytes = wo.conwipActiveWipBytes + cmd.deltaBytes,
            updatedAtMillis = cmd.occurredAtMillis
          )
          state.copy(workOrders = state.workOrders.updated(woId, updated))
      }
    }

  private def foldLotDelta(state: ReadSideProjectionState, cmd: FoldReadTableCommand): ReadSideProjectionState =
    if (!cmd.countsTowardConservation) {
      state.copy(sideBranchCount = state.sideBranchCount + 1L)
    } else {
      val origId = OriginalLotId(cmd.targetId)
      val nextLots = state.lots.get(origId) match {
        case None => state.lots
        case Some(lot) =>
          state.lots.updated(origId, applyFoldLotDeltaRow(lot, cmd, state.lastGlobalSeq, state.timelineEntryCount))
      }
      val nextBranches = updatePrimaryBranch(
        state.branches,
        nextLots.get(origId),
        origId,
        cmd.deltaItems,
        cmd.deltaAmountMinor,
        cmd.occurredAtMillis,
        state.lastGlobalSeq,
        state.timelineEntryCount
      )
      state.copy(lots = nextLots, branches = nextBranches)
    }

  private def applyFoldLotDeltaRow(
      lot: LotView,
      cmd: FoldReadTableCommand,
      globalSeq: Long,
      timelineCount: Long
  ): LotView =
    if (cmd.deltaItems > 0L) {
      val pbId = uniqueId(
        lot.activeProcessBatches.map(_.processBatchId.value).toSet,
        s"${ReadSideMessages.FoldLotPbPrefix}$globalSeq-$timelineCount-${cmd.occurredAtMillis}"
      )
      val nodeId = lot.activeNodes.toVector.sortBy(_.value).headOption match {
        case Some(n) => n
        case None => NodeId(ReadSideMessages.FoldNodeName)
      }
      val row = ProcessBatchRow(
        ProcessBatchId(pbId),
        nodeId,
        None,
        cmd.deltaItems,
        cmd.deltaAmountMinor,
        ExecutionTokenId(s"${ReadSideMessages.RootExecTokenPrefix}$pbId"),
        isDecisionPoint = false,
        countsTowardConservation = true
      )
      lot.copy(
        totalItems = lot.totalItems + cmd.deltaItems,
        inFlightItems = lot.inFlightItems + cmd.deltaItems,
        totalAmountMinor = lot.totalAmountMinor + cmd.deltaAmountMinor,
        inFlightAmountMinor = lot.inFlightAmountMinor + cmd.deltaAmountMinor,
        activeProcessBatches = lot.activeProcessBatches :+ row,
        updatedAtMillis = cmd.occurredAtMillis
      )
    } else {
      lot.copy(totalAmountMinor = lot.totalAmountMinor + cmd.deltaAmountMinor, updatedAtMillis = cmd.occurredAtMillis)
    }

  private def updatePrimaryBranch(
      branches: Map[BranchId, BranchView],
      lotOpt: Option[LotView],
      origId: OriginalLotId,
      deltaItems: Long,
      deltaAmountMinor: Long,
      atMillis: Long,
      globalSeq: Long,
      timelineCount: Long
  ): Map[BranchId, BranchView] = {
    val liveOpt = branches.values.toVector
      .filter(b => b.originalLotId == origId && b.countsTowardConservation && b.isLiveStatus)
      .sortBy(_.branchId.value)
      .headOption
    liveOpt match {
      case Some(b) =>
        branches.updated(
          b.branchId,
          b.copy(
            itemCount = b.itemCount + deltaItems,
            amountMinor = b.amountMinor + deltaAmountMinor,
            updatedAtMillis = atMillis
          )
        )
      case None if deltaItems > 0L || deltaAmountMinor > 0L =>
        createFoldPrimaryBranch(
          branches,
          lotOpt,
          origId,
          deltaItems,
          deltaAmountMinor,
          atMillis,
          globalSeq,
          timelineCount
        )
      case None =>
        branches
    }
  }

  private def createFoldPrimaryBranch(
      branches: Map[BranchId, BranchView],
      lotOpt: Option[LotView],
      origId: OriginalLotId,
      deltaItems: Long,
      deltaAmountMinor: Long,
      atMillis: Long,
      globalSeq: Long,
      timelineCount: Long
  ): Map[BranchId, BranchView] = {
    val woId = lotOpt.fold(WorkOrderId(origId.value))(_.workOrderId)
    val nodeId =
      lotOpt.flatMap(_.activeNodes.toVector.sortBy(_.value).headOption).getOrElse(NodeId(ReadSideMessages.FoldNodeName))
    val newIdStr = uniqueId(
      branches.keySet.map(_.value),
      s"${ReadSideMessages.RootBranchPrefix}${origId.value}${ReadSideMessages.FoldBranchInfix}$globalSeq-$timelineCount-$atMillis"
    )
    val newBranchId = BranchId(newIdStr)
    val created = BranchView(
      woId,
      origId,
      newBranchId,
      ExecutionTokenId(s"${ReadSideMessages.RootExecTokenPrefix}$newIdStr"),
      None,
      None,
      nodeId,
      ReadSideConstants.BranchStatusActive,
      deltaItems,
      deltaAmountMinor,
      countsTowardConservation = true,
      atMillis
    )
    branches.updated(newBranchId, created)
  }

  private def foldAreaDelta(state: ReadSideProjectionState, cmd: FoldReadTableCommand): ReadSideProjectionState = {
    val areaId = AreaId(cmd.targetId)
    state.areas.get(areaId) match {
      case None => state
      case Some(area) =>
        val nextQueuedBatches =
          if (cmd.deltaItems > 0L) {
            val woId = cmd.workOrderId.orElse(state.workOrders.keys.toVector.sortBy(_.value).headOption) match {
              case Some(w) => w
              case None => WorkOrderId(cmd.targetId)
            }
            val lotId =
              cmd.lotId.orElse(state.lots.values.toVector.sortBy(_.lotId.value).headOption.map(_.lotId)) match {
                case Some(l) => l
                case None => LotId(cmd.targetId)
              }
            val pbId = uniqueId(
              area.queuedBatches.map(_.processBatchId.value).toSet,
              s"${ReadSideMessages.FoldAreaPbPrefix}${state.lastGlobalSeq}-${state.timelineEntryCount}-${cmd.occurredAtMillis}"
            )
            area.queuedBatches :+ AreaQueuedBatchRow(ProcessBatchId(pbId), woId, lotId, cmd.deltaItems, cmd.deltaBytes)
          } else area.queuedBatches
        val updated = area.copy(
          allocatedItems = area.allocatedItems + cmd.deltaItems,
          queuedItems = area.queuedItems + cmd.deltaItems,
          usedBytes = area.usedBytes + cmd.deltaBytes,
          queuedBatches = nextQueuedBatches,
          updatedAtMillis = cmd.occurredAtMillis
        )
        state.copy(areas = state.areas.updated(areaId, updated))
    }
  }

  private def uniqueId(used: Set[String], base: String): String =
    if (!used.contains(base)) base
    else {
      @annotation.tailrec
      def nextFree(suffix: Int): String = {
        val candidate = s"$base-$suffix"
        if (!used.contains(candidate)) candidate else nextFree(suffix + 1)
      }
      nextFree(1)
    }
}

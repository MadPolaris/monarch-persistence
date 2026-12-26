package net.imadz.monarch.persistence.readside

import net.imadz.monarch.domain._

/** Pure branch topology & settlement helpers for `LotReadSideFolder` (`R-21`, <= 600 LOC, CCN <= 8). */
private[readside] object LotBranchReadSideHelper {

  def syntheticRootBranchId(origId: OriginalLotId): BranchId =
    BranchId(s"${ReadSideMessages.RootBranchPrefix}${origId.value}${ReadSideMessages.RootBranchSuffix}")

  def resolveSplitParentBranch(
      state: ReadSideProjectionState,
      origId: OriginalLotId,
      parentId: BranchId
  ): Option[BranchView] =
    state.branches
      .get(parentId)
      .filter(b => b.originalLotId == origId && b.isLiveStatus)
      .orElse {
        if (parentId.value.trim.isEmpty || state.branches.contains(parentId)) None
        else
          state.branches
            .get(syntheticRootBranchId(origId))
            .filter(b => b.originalLotId == origId && b.parentBranchId.isEmpty && b.forkId.isEmpty && b.isLiveStatus)
      }

  def updateBranchOnSettlement(
      branches: Map[BranchId, BranchView],
      origId: OriginalLotId,
      cls: SettlementClass,
      items: Long,
      amount: Long,
      isTerminalSettle: Boolean,
      counts: Boolean,
      atMillis: Long,
      globalSeq: Long
  ): Map[BranchId, BranchView] =
    if (!counts || !isTerminalSettle || cls == SettlementClass.Uncertain) {
      branches
    } else {
      val candidates = orderedLiveConservedBranches(branches, origId)
      selectSingleBranch(candidates, items, amount) match {
        case Some(live) => applyBranchSettlement(branches, live, cls, items, amount, atMillis, globalSeq)
        case None if candidates.isEmpty => branches
        case None => settleAcrossLiveBranches(branches, candidates, cls, items, amount, atMillis, globalSeq)
      }
    }

  private def orderedLiveConservedBranches(
      branches: Map[BranchId, BranchView],
      origId: OriginalLotId
  ): Vector[BranchView] =
    branches.values
      .filter(b => b.originalLotId == origId && b.countsTowardConservation && b.isLiveStatus)
      .toVector
      .sortBy(_.branchId.value)

  private def selectSingleBranch(
      candidates: Vector[BranchView],
      items: Long,
      amount: Long
  ): Option[BranchView] =
    candidates
      .find(b => b.itemCount == items && b.amountMinor == amount)
      .orElse(candidates.find(b => b.itemCount >= items && b.amountMinor >= amount))

  private def settleAcrossLiveBranches(
      branches: Map[BranchId, BranchView],
      candidates: Vector[BranchView],
      cls: SettlementClass,
      items: Long,
      amount: Long,
      atMillis: Long,
      globalSeq: Long
  ): Map[BranchId, BranchView] = {
    val totalLiveItems = candidates.map(_.itemCount).sum
    val totalLiveAmt = candidates.map(_.amountMinor).sum
    if (totalLiveItems < items || totalLiveAmt < amount) {
      candidates.headOption match {
        case Some(first) => applyBranchSettlement(branches, first, cls, items, amount, atMillis, globalSeq)
        case None => branches
      }
    } else {
      val (_, _, settled) = candidates.foldLeft((items, amount, branches)) {
        case ((0L, 0L, acc), _) => (0L, 0L, acc)
        case ((remItems, remAmt, acc), live) =>
          val takeItems = math.min(remItems, live.itemCount)
          val takeAmt = math.min(remAmt, live.amountMinor)
          if (takeItems == 0L && takeAmt == 0L) (remItems, remAmt, acc)
          else {
            val nextAcc = applyBranchSettlement(acc, live, cls, takeItems, takeAmt, atMillis, globalSeq)
            (remItems - takeItems, remAmt - takeAmt, nextAcc)
          }
      }
      settled
    }
  }

  private def applyBranchSettlement(
      branches: Map[BranchId, BranchView],
      live: BranchView,
      cls: SettlementClass,
      items: Long,
      amount: Long,
      atMillis: Long,
      globalSeq: Long
  ): Map[BranchId, BranchView] = {
    val status = cls match {
      case SettlementClass.Failed => ReadSideConstants.BranchStatusFailed
      case SettlementClass.Succeeded => ReadSideConstants.BranchStatusCompleted
      case SettlementClass.Uncertain => ReadSideConstants.BranchStatusUncertain
    }
    if (live.itemCount == items && live.amountMinor == amount) {
      branches.updated(live.branchId, live.copy(status = status, updatedAtMillis = atMillis))
    } else {
      val termId = uniqueTerminalBranchId(branches, live.branchId, atMillis, globalSeq)
      val remaining = live.copy(
        itemCount = live.itemCount - items,
        amountMinor = live.amountMinor - amount,
        updatedAtMillis = atMillis
      )
      val terminal = live.copy(
        branchId = termId,
        parentBranchId = Some(live.branchId),
        status = status,
        itemCount = items,
        amountMinor = amount,
        updatedAtMillis = atMillis
      )
      branches.updated(live.branchId, remaining).updated(termId, terminal)
    }
  }

  def uniqueTerminalBranchId(
      branches: Map[BranchId, BranchView],
      baseId: BranchId,
      atMillis: Long,
      globalSeq: Long
  ): BranchId = {
    val candidate = BranchId(s"${baseId.value}${ReadSideMessages.TermBranchInfix}$globalSeq-$atMillis")
    if (!branches.contains(candidate)) {
      candidate
    } else {
      @annotation.tailrec
      def nextFree(suffix: Int): BranchId = {
        val next = BranchId(s"${baseId.value}${ReadSideMessages.TermBranchInfix}$globalSeq-$atMillis-$suffix")
        if (!branches.contains(next)) next else nextFree(suffix + 1)
      }
      nextFree(1)
    }
  }

  def buildSplitBranches(
      branches: Map[BranchId, BranchView],
      woId: WorkOrderId,
      origId: OriginalLotId,
      parentId: BranchId,
      resolvedParentOpt: Option[BranchView],
      childIds: Vector[BranchId],
      forkId: ForkId,
      items: Long,
      amount: Long,
      counts: Boolean,
      atMillis: Long
  ): Map[BranchId, BranchView] =
    if (!counts) {
      val rebound = rebindSyntheticRootIfNeeded(branches, parentId, resolvedParentOpt)
      childIds.foldLeft(rebound) { (acc, cid) =>
        acc.updated(
          cid,
          BranchView(
            woId,
            origId,
            cid,
            ExecutionTokenId(cid.value),
            Some(parentId),
            Some(forkId),
            NodeId(ReadSideMessages.ForkSideNodeName),
            ReadSideConstants.BranchStatusActive,
            items,
            amount,
            countsTowardConservation = false,
            atMillis
          )
        )
      }
    } else if (childIds.isEmpty) {
      branches
    } else {
      val parentKeyToRemove = resolvedParentOpt match {
        case Some(p) => p.branchId
        case None => parentId
      }
      val withoutParent = branches.removed(parentKeyToRemove)
      val perChildItems = items / childIds.size.toLong
      val remItems = items % childIds.size.toLong
      val perChildAmt = amount / childIds.size.toLong
      val remAmt = amount % childIds.size.toLong
      childIds.zipWithIndex.foldLeft(withoutParent) { case (acc, (cid, idx)) =>
        val ci = if (idx == 0) perChildItems + remItems else perChildItems
        val ca = if (idx == 0) perChildAmt + remAmt else perChildAmt
        acc.updated(
          cid,
          BranchView(
            woId,
            origId,
            cid,
            ExecutionTokenId(cid.value),
            Some(parentId),
            Some(forkId),
            NodeId(ReadSideMessages.SplitChildNodeName),
            ReadSideConstants.BranchStatusActive,
            ci,
            ca,
            countsTowardConservation = true,
            atMillis
          )
        )
      }
    }

  private def rebindSyntheticRootIfNeeded(
      branches: Map[BranchId, BranchView],
      parentId: BranchId,
      resolvedParentOpt: Option[BranchView]
  ): Map[BranchId, BranchView] =
    resolvedParentOpt match {
      case Some(parent) if parent.branchId != parentId =>
        val oldParentId = parent.branchId
        val reparented = branches.removed(oldParentId).map { case (bid, branch) =>
          val updatedBranch = branch.parentBranchId match {
            case Some(p) if p == oldParentId => branch.copy(parentBranchId = Some(parentId))
            case _ => branch
          }
          bid -> updatedBranch
        }
        reparented.updated(parentId, parent.copy(branchId = parentId))
      case _ =>
        branches
    }

  def buildJoinedBranches(
      branches: Map[BranchId, BranchView],
      woId: WorkOrderId,
      origId: OriginalLotId,
      sources: Vector[BranchId],
      target: BranchId,
      items: Long,
      amount: Long,
      closesTerminal: Boolean,
      atMillis: Long,
      globalSeq: Long
  ): Map[BranchId, BranchView] = {
    val directConserved = sources.flatMap(branches.get).filter(_.countsTowardConservation)
    val directTermSources = directConserved.filter(_.isTerminalStatus)
    val directLiveSources = directConserved.filter(_.isLiveStatus)
    val syntheticTermSources = derivedSyntheticTerminals(branches, origId, sources)
    val allTermSources = directTermSources ++ syntheticTermSources
    val termItems = allTermSources.map(_.itemCount).sum
    val termAmt = allTermSources.map(_.amountMinor).sum
    val liveItems = directLiveSources.map(_.itemCount).sum
    val liveAmt = directLiveSources.map(_.amountMinor).sum
    val pruned = (sources ++ syntheticTermSources.map(_.branchId)).foldLeft(branches)((acc, bid) => acc.removed(bid))
    val terminalStatus = resolveJoinTerminalStatus(allTermSources)
    val closesAllTerminal =
      closesTerminal || isPureTerminalJoin(
        allTermSources.nonEmpty,
        liveItems,
        liveAmt,
        termItems,
        termAmt,
        items,
        amount
      )
    applyJoinedTarget(
      pruned,
      woId,
      origId,
      target,
      items,
      amount,
      liveItems,
      liveAmt,
      termItems,
      termAmt,
      terminalStatus,
      closesAllTerminal,
      atMillis,
      globalSeq
    )
  }

  private def resolveJoinTerminalStatus(allTermSources: Vector[BranchView]): String =
    if (allTermSources.nonEmpty && allTermSources.forall(_.status == ReadSideConstants.BranchStatusFailed))
      ReadSideConstants.BranchStatusFailed
    else ReadSideConstants.BranchStatusCompleted

  private def isPureTerminalJoin(
      hasTermSources: Boolean,
      liveItems: Long,
      liveAmt: Long,
      termItems: Long,
      termAmt: Long,
      items: Long,
      amount: Long
  ): Boolean =
    hasTermSources && liveItems == 0L && liveAmt == 0L && termItems == items && termAmt == amount

  private def applyJoinedTarget(
      pruned: Map[BranchId, BranchView],
      woId: WorkOrderId,
      origId: OriginalLotId,
      target: BranchId,
      items: Long,
      amount: Long,
      liveItems: Long,
      liveAmt: Long,
      termItems: Long,
      termAmt: Long,
      terminalStatus: String,
      closesAllTerminal: Boolean,
      atMillis: Long,
      globalSeq: Long
  ): Map[BranchId, BranchView] = {
    val hasTerm = termItems > 0L || termAmt > 0L
    if (closesAllTerminal) {
      pruned.updated(target, makeJoinedBranch(woId, origId, target, None, terminalStatus, items, amount, atMillis))
    } else if (hasTerm && items == liveItems && amount == liveAmt) {
      attachJoinedTerminalSplit(
        pruned,
        woId,
        origId,
        target,
        items,
        amount,
        terminalStatus,
        termItems,
        termAmt,
        atMillis,
        globalSeq
      )
    } else if (hasTerm && termItems <= items && termAmt <= amount) {
      attachJoinedTerminalSplit(
        pruned,
        woId,
        origId,
        target,
        items - termItems,
        amount - termAmt,
        terminalStatus,
        termItems,
        termAmt,
        atMillis,
        globalSeq
      )
    } else {
      pruned.updated(
        target,
        makeJoinedBranch(woId, origId, target, None, ReadSideConstants.BranchStatusActive, items, amount, atMillis)
      )
    }
  }

  private def derivedSyntheticTerminals(
      branches: Map[BranchId, BranchView],
      origId: OriginalLotId,
      sources: Vector[BranchId]
  ): Vector[BranchView] = {
    val sourceSet = sources.toSet
    val prefixes = sources.map(s => s"${s.value}${ReadSideMessages.TermBranchInfix}")
    branches.values.collect {
      case b
          if b.originalLotId == origId &&
            b.countsTowardConservation &&
            b.isTerminalStatus &&
            !sourceSet.contains(b.branchId) &&
            b.branchId.value.contains(ReadSideMessages.TermBranchInfix) &&
            (b.parentBranchId.exists(sourceSet.contains) || prefixes.exists(b.branchId.value.startsWith)) =>
        b
    }.toVector
  }

  private def attachJoinedTerminalSplit(
      pruned: Map[BranchId, BranchView],
      woId: WorkOrderId,
      origId: OriginalLotId,
      target: BranchId,
      liveTargetItems: Long,
      liveTargetAmt: Long,
      terminalStatus: String,
      termItems: Long,
      termAmt: Long,
      atMillis: Long,
      globalSeq: Long
  ): Map[BranchId, BranchView] = {
    val termId = uniqueTerminalBranchId(pruned, target, atMillis, globalSeq)
    val liveTarget =
      makeJoinedBranch(
        woId,
        origId,
        target,
        None,
        ReadSideConstants.BranchStatusActive,
        liveTargetItems,
        liveTargetAmt,
        atMillis
      )
    val termBranch =
      makeJoinedBranch(woId, origId, termId, Some(target), terminalStatus, termItems, termAmt, atMillis)
    pruned.updated(target, liveTarget).updated(termId, termBranch)
  }

  private def makeJoinedBranch(
      woId: WorkOrderId,
      origId: OriginalLotId,
      branchId: BranchId,
      parentBranchId: Option[BranchId],
      status: String,
      items: Long,
      amount: Long,
      atMillis: Long
  ): BranchView =
    BranchView(
      woId,
      origId,
      branchId,
      ExecutionTokenId(branchId.value),
      parentBranchId,
      None,
      NodeId(ReadSideMessages.JoinTargetNodeName),
      status,
      items,
      amount,
      countsTowardConservation = true,
      atMillis
    )
}

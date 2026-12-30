package net.imadz.monarch.persistence.readside

import net.imadz.monarch.persistence.custody.{
  CustodyPoolPhaseNames,
  CustodyReBatchPhaseNames,
  CustodySlotStateNames,
  CustodyZoneKind,
  DeliveryTransferStageNames,
  DwellAlertLevel,
  ReBatchVerificationResolution,
  ReBatchVerificationStatusNames,
  TransferDestBindingNames,
  TransferVerificationResolution,
  TransferVerificationStatusNames
}
import net.imadz.monarch.persistence.readside.SpatialConservationHelper.{nonNeg6, withinCap}

/** Fail-closed boundary JSON decode validation predicates extracted from `ReadSideJsonCodecs` (`R-21`, `R-32`, `R-34`,
  * `R-37`: `CCN <= 10`, `<= 300` LOC). Enforces non-blank IDs, set-semantics uniqueness, numeric bounds, paired
  * `Option` invariants, and clean `Closed`/terminal state symmetrically across persisted read-side views.
  */
private[readside] object ReadSideJsonCodecValidators {

  def isValidAreaQueuedBatchRow(q: AreaQueuedBatchRow): Boolean =
    q.processBatchId.value.trim.nonEmpty &&
      q.workOrderId.value.trim.nonEmpty &&
      q.lotId.value.trim.nonEmpty &&
      q.originalLotId.forall(_.value.trim.nonEmpty) &&
      q.itemCount > 0L &&
      q.byteSize >= 0L &&
      q.registeredAtMillis >= 0L &&
      q.amountMinor >= 0L

  def isValidEquipmentUnitActiveFields(u: EquipmentUnitRow): Boolean = {
    val activeFieldBounds =
      u.activeWorkOrderId.forall(_.value.trim.nonEmpty) &&
        u.activeLotId.forall(_.value.trim.nonEmpty) &&
        u.activeItemCount.forall(_ > 0L)
    val availableClean =
      if (u.occupancyPhase == ReadSideConstants.OccAvailable)
        u.activeAreaBatchId.isEmpty && u.activeWorkOrderId.isEmpty && u.activeLotId.isEmpty && u.activeItemCount.isEmpty
      else true
    activeFieldBounds && availableClean
  }

  def isValidCustodyPartitionRow(p: CustodyPartitionRow): Boolean =
    p.partitionId.value.trim.nonEmpty &&
      p.maxBatchSlots >= 1L &&
      p.maxTotalItems >= 1L &&
      nonNeg6(
        p.occupiedSlots,
        p.reservedSlots,
        p.occupiedItems,
        p.reservedItems,
        p.occupiedAmountMinor,
        p.reservedAmountMinor
      ) &&
      withinCap(p.occupiedSlots, p.reservedSlots, p.maxBatchSlots) &&
      withinCap(p.occupiedItems, p.reservedItems, p.maxTotalItems)

  def isValidCustodyEntryOptionPair(e: CustodyEntryRow): Boolean =
    if (e.slotState == CustodySlotStateNames.Reserved) isValidReservedEntryFields(e)
    else if (e.slotState == CustodySlotStateNames.Occupied) isValidMaterialEntryFields(e) && e.reBatchId.isEmpty
    else if (e.slotState == CustodySlotStateNames.LockedForReBatch)
      isValidMaterialEntryFields(e) && e.reBatchId.exists(_.value.trim.nonEmpty)
    else false

  def isValidCustodyEntryFields(e: CustodyEntryRow): Boolean =
    isValidCustodyEntryIds(e) &&
      e.itemCount > 0L &&
      e.amountMinor >= 0L &&
      e.dispositionTag.forall(_.trim.nonEmpty) &&
      e.targetNextNode.forall(_.value.trim.nonEmpty)

  private def isValidCustodyEntryIds(e: CustodyEntryRow): Boolean =
    e.slotId.value.trim.nonEmpty &&
      e.partitionId.value.trim.nonEmpty &&
      e.processBatchId.value.trim.nonEmpty &&
      e.workOrderId.value.trim.nonEmpty &&
      e.lotId.value.trim.nonEmpty &&
      e.originalLotId.value.trim.nonEmpty &&
      e.reservationId.value.trim.nonEmpty

  def isValidPoolZoneAndArea(p: CustodyPoolView): Boolean =
    CustodyZoneKind.fromName(p.zoneKind).exists { kind =>
      p.boundAreaId match {
        case Some(a) => kind.requiresBoundArea && a.value.trim.nonEmpty
        case None => !kind.requiresBoundArea
      }
    }

  def isValidPoolPartitions(p: CustodyPoolView): Boolean = {
    val partIds = p.partitions.map(_.partitionId)
    val partIdSet = partIds.toSet
    p.partitions.nonEmpty &&
    partIds.forall(_.value.trim.nonEmpty) &&
    partIds.distinct.size == partIds.size &&
    p.entries.forall(e => partIdSet.contains(e.partitionId)) &&
    p.partitions.forall(SpatialPoolStructuralChecks.isPartitionWithinPool(p, _))
  }

  def isValidPoolFields(p: CustodyPoolView): Boolean =
    isValidPoolCounters(p) &&
      SpatialPoolStructuralChecks.poolEntriesUnique(p) &&
      isValidPoolAuditAndClosed(p) &&
      isNonNegMeta(p.updatedAtMillis, p.lastGlobalSeq)

  private def isValidPoolCounters(p: CustodyPoolView): Boolean =
    p.poolId.value.trim.nonEmpty &&
      p.maxBatchSlots >= 1L &&
      p.maxTotalItems >= 1L &&
      nonNeg6(
        p.occupiedSlots,
        p.reservedSlots,
        p.occupiedItems,
        p.reservedItems,
        p.occupiedAmountMinor,
        p.reservedAmountMinor
      ) &&
      withinCap(p.occupiedSlots, p.reservedSlots, p.maxBatchSlots) &&
      withinCap(p.occupiedItems, p.reservedItems, p.maxTotalItems)

  private def isValidPoolAuditAndClosed(p: CustodyPoolView): Boolean = {
    val auditOk =
      p.auditOperatorId.isDefined == p.auditReason.isDefined &&
        p.auditOperatorId.forall(_.trim.nonEmpty) &&
        p.auditReason.forall(_.trim.nonEmpty)
    val closedOk =
      if (p.poolPhase == CustodyPoolPhaseNames.Closed) SpatialPoolStructuralChecks.isPoolClosedClean(p)
      else true
    auditOk && closedOk
  }

  def isValidTransferDestBindingPair(t: DeliveryTransferView): Boolean =
    if (t.destBinding == TransferDestBindingNames.Reserved)
      t.reservationId.exists(_.value.trim.nonEmpty) && t.leaseExpiresAtMillis.exists(_ > 0L)
    else if (t.destBinding == TransferDestBindingNames.Unbound)
      t.reservationId.isEmpty && t.leaseExpiresAtMillis.isEmpty
    else false

  def isValidTransferStageBindingAndVerif(t: DeliveryTransferView): Boolean = {
    val bindingOk =
      if (t.custodyStage == DeliveryTransferStageNames.InTransit) true
      else if (t.isTerminal) t.destBinding == TransferDestBindingNames.Unbound
      else t.destBinding == TransferDestBindingNames.Reserved
    val verifOk =
      if (t.custodyStage == DeliveryTransferStageNames.Planned || t.isTerminal)
        t.verificationStatus == TransferVerificationStatusNames.Clear
      else true
    bindingOk && verifOk
  }

  def isValidTransferResolution(t: DeliveryTransferView): Boolean = t.resolution match {
    case None => true
    case Some(res) =>
      (t.custodyStage == DeliveryTransferStageNames.Delivered &&
        res == TransferVerificationResolution.ConfirmedDeliveredName) ||
      (t.custodyStage == DeliveryTransferStageNames.AbortedAtSource &&
        res == TransferVerificationResolution.ConfirmedReturnedToSourceName)
  }

  def isValidTransferFields(t: DeliveryTransferView): Boolean =
    isValidTransferIds(t) && isValidTransferBoundsAndFault(t) && isNonNegMeta(t.updatedAtMillis, t.lastGlobalSeq)

  private def isValidTransferIds(t: DeliveryTransferView): Boolean =
    t.transferId.value.trim.nonEmpty &&
      t.processBatchId.value.trim.nonEmpty &&
      t.workOrderId.value.trim.nonEmpty &&
      t.lotId.value.trim.nonEmpty &&
      t.sourceLocation.value.trim.nonEmpty &&
      t.destLocation.value.trim.nonEmpty &&
      t.sourceLocation.value.trim != t.destLocation.value.trim

  private def isValidTransferBoundsAndFault(t: DeliveryTransferView): Boolean = {
    val verifFaultOk =
      if (t.verificationStatus == TransferVerificationStatusNames.VerificationRequired)
        t.faultReason.exists(_.trim.nonEmpty)
      else true
    t.itemCount > 0L &&
    t.amountMinor >= 0L &&
    t.attemptEpoch >= 0L &&
    t.divertCount >= 0L &&
    t.conveyanceUnitId.forall(_.value.trim.nonEmpty) &&
    t.faultReason.forall(_.trim.nonEmpty) &&
    verifFaultOk
  }

  def isValidReBatchPhaseAndVerif(r: CustodyReBatchView): Boolean = {
    val nonVerifiable =
      r.reBatchPhase == CustodyReBatchPhaseNames.LockingSources ||
        r.reBatchPhase == CustodyReBatchPhaseNames.Completed ||
        r.reBatchPhase == CustodyReBatchPhaseNames.Aborted
    if (nonVerifiable) r.verificationStatus == ReBatchVerificationStatusNames.Clear else true
  }

  def isValidReBatchResolution(r: CustodyReBatchView): Boolean = r.resolution match {
    case None => true
    case Some(res) =>
      (r.reBatchPhase == CustodyReBatchPhaseNames.Completed &&
        res == ReBatchVerificationResolution.ConfirmedCompletedName) ||
      (r.reBatchPhase == CustodyReBatchPhaseNames.Aborted &&
        res == ReBatchVerificationResolution.ConfirmedAbortedName)
  }

  def isValidReBatchFields(r: CustodyReBatchView): Boolean =
    isValidReBatchMembers(r) && isValidReBatchTotalsAndAudit(r) && isNonNegMeta(r.updatedAtMillis, r.lastGlobalSeq)

  private def isValidReBatchMembers(r: CustodyReBatchView): Boolean = {
    val srcs = r.sourceProcessBatchIds
    val tgts = r.targetProcessBatchIds
    r.reBatchId.value.trim.nonEmpty &&
    r.workOrderId.value.trim.nonEmpty &&
    r.lotId.value.trim.nonEmpty &&
    srcs.nonEmpty && tgts.nonEmpty &&
    srcs.forall(_.value.trim.nonEmpty) && tgts.forall(_.value.trim.nonEmpty) &&
    srcs.distinct.size == srcs.size && tgts.distinct.size == tgts.size &&
    srcs.toSet.intersect(tgts.toSet).isEmpty
  }

  private def isValidReBatchTotalsAndAudit(r: CustodyReBatchView): Boolean = {
    val targetTotalsOk =
      if (r.reBatchPhase == CustodyReBatchPhaseNames.Completed)
        r.targetItemsTotal == r.sourceItemsTotal && r.targetAmountMinorTotal == r.sourceAmountMinorTotal
      else
        r.targetItemsTotal == 0L && r.targetAmountMinorTotal == 0L
    val verifFaultOk =
      if (r.verificationStatus == ReBatchVerificationStatusNames.VerificationRequired)
        r.faultReason.exists(_.trim.nonEmpty)
      else true
    r.sourceItemsTotal > 0L &&
    r.sourceAmountMinorTotal >= 0L &&
    targetTotalsOk &&
    r.lineageReceiptId.forall(_.trim.nonEmpty) &&
    r.faultReason.forall(_.trim.nonEmpty) &&
    verifFaultOk
  }

  def isValidSpatialConservationSummary(s: SpatialConservationSummary): Boolean = {
    val statusOk =
      s.i11Status == ReadSideApiConstants.InvariantStatusPass ||
        s.i11Status == ReadSideApiConstants.InvariantStatusFailHalted
    val nonNeg =
      s.equipmentQueuedItems >= 0L && s.equipmentActiveItems >= 0L &&
        s.custodyPoolItems >= 0L && s.inTransitItems >= 0L &&
        s.equipmentQueuedAmountMinor >= 0L && s.equipmentActiveAmountMinor >= 0L &&
        s.custodyPoolAmountMinor >= 0L && s.inTransitAmountMinor >= 0L
    statusOk && nonNeg
  }

  private def isValidReservedEntryFields(e: CustodyEntryRow): Boolean =
    e.reservationExpiresAtMillis.exists(_ > 0L) &&
      e.dwellAlertLevel == DwellAlertLevel.NoneName &&
      e.entryId.isEmpty && e.storedAtMillis.isEmpty && e.reBatchId.isEmpty

  private def isValidMaterialEntryFields(e: CustodyEntryRow): Boolean =
    e.entryId.exists(_.value.trim.nonEmpty) && e.storedAtMillis.exists(_ > 0L) && e.reservationExpiresAtMillis.isEmpty

  private def isNonNegMeta(updatedAtMillis: Long, lastGlobalSeq: Long): Boolean =
    updatedAtMillis >= 0L && lastGlobalSeq >= 0L
}

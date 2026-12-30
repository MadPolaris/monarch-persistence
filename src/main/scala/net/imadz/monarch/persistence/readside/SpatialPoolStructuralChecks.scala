package net.imadz.monarch.persistence.readside

import net.imadz.monarch.persistence.custody.{CustodyPoolPhaseNames, CustodySlotStateNames}
import net.imadz.monarch.persistence.readside.SpatialConservationHelper.{i11Breach, nonNeg6, safeSumLongs, withinCap}

/** Single-source structural invariants for `CustodyPoolView` and `CustodyPartitionRow` shared between real-time I-11
  * projection validation and fail-closed JSON boundary codecs (`R-21`, `R-34`, `CCN <= 10`).
  */
private[readside] object SpatialPoolStructuralChecks {

  def checkAllPoolsStructural(state: ReadSideProjectionState): Option[InvariantValidator.BreachDetail] =
    state.custodyPools.values.toVector
      .sortBy(_.poolId.value)
      .iterator
      .flatMap(checkSinglePoolStructural)
      .nextOption()

  def checkSinglePoolStructural(pool: CustodyPoolView): Option[InvariantValidator.BreachDetail] = {
    val closedOk = if (pool.poolPhase == CustodyPoolPhaseNames.Closed) isPoolClosedClean(pool) else true
    val globalOk = closedOk && isPoolGlobalBoundsOk(pool) && isPoolEntriesAndPartitionsOk(pool)
    if (!globalOk) {
      val idJson = ReadSideJsonCodecs.jsonEscape(pool.poolId.value)
      Some(
        i11Breach(
          AggregateKind.CustodyPoolName,
          pool.poolId.value,
          ReadSideMessages.FormulaI11PoolDualCaps,
          s"""{"poolId":$idJson,"occSlots":${pool.occupiedSlots},"resSlots":${pool.reservedSlots},"maxSlots":${pool.maxBatchSlots},"occItems":${pool.occupiedItems},"resItems":${pool.reservedItems},"maxItems":${pool.maxTotalItems}}"""
        )
      )
    } else {
      pool.partitions.iterator.flatMap(checkSinglePartitionStructural(pool, _)).nextOption()
    }
  }

  private def isPoolGlobalBoundsOk(pool: CustodyPoolView): Boolean =
    pool.maxBatchSlots >= 1L && pool.maxTotalItems >= 1L &&
      nonNeg6(
        pool.occupiedSlots,
        pool.reservedSlots,
        pool.occupiedItems,
        pool.reservedItems,
        pool.occupiedAmountMinor,
        pool.reservedAmountMinor
      ) &&
      withinCap(pool.occupiedSlots, pool.reservedSlots, pool.maxBatchSlots) &&
      withinCap(pool.occupiedItems, pool.reservedItems, pool.maxTotalItems)

  private def isPoolEntriesAndPartitionsOk(pool: CustodyPoolView): Boolean =
    poolEntriesUnique(pool) && poolPartitionsConsistent(pool) &&
      entriesMatchCounters(
        pool.entries,
        pool.occupiedSlots,
        pool.reservedSlots,
        pool.occupiedItems,
        pool.reservedItems,
        pool.occupiedAmountMinor,
        pool.reservedAmountMinor
      )

  def isPoolClosedClean(pool: CustodyPoolView): Boolean =
    pool.entries.isEmpty &&
      isZeroUsage6(
        pool.occupiedSlots,
        pool.reservedSlots,
        pool.occupiedItems,
        pool.reservedItems,
        pool.occupiedAmountMinor,
        pool.reservedAmountMinor
      ) &&
      pool.partitions.forall(part =>
        isZeroUsage6(
          part.occupiedSlots,
          part.reservedSlots,
          part.occupiedItems,
          part.reservedItems,
          part.occupiedAmountMinor,
          part.reservedAmountMinor
        )
      )

  private def isZeroUsage6(a: Long, b: Long, c: Long, d: Long, e: Long, f: Long): Boolean =
    a == 0L && b == 0L && c == 0L && d == 0L && e == 0L && f == 0L

  def poolEntriesUnique(pool: CustodyPoolView): Boolean = {
    val es = pool.entries
    val definedEntryIds = es.flatMap(_.entryId)
    es.map(_.slotId).distinct.size == es.size &&
    es.map(_.reservationId).distinct.size == es.size &&
    es.map(_.processBatchId).distinct.size == es.size &&
    definedEntryIds.distinct.size == definedEntryIds.size
  }

  def poolPartitionsConsistent(pool: CustodyPoolView): Boolean = {
    val partIds = pool.partitions.map(_.partitionId)
    val partIdSet = partIds.toSet
    pool.partitions.nonEmpty &&
    partIds.forall(_.value.trim.nonEmpty) &&
    partIds.distinct.size == partIds.size &&
    pool.entries.forall(e => partIdSet.contains(e.partitionId)) &&
    safeSumLongs(pool.partitions.map(_.occupiedSlots)).contains(pool.occupiedSlots) &&
    safeSumLongs(pool.partitions.map(_.reservedSlots)).contains(pool.reservedSlots) &&
    safeSumLongs(pool.partitions.map(_.occupiedItems)).contains(pool.occupiedItems) &&
    safeSumLongs(pool.partitions.map(_.reservedItems)).contains(pool.reservedItems) &&
    safeSumLongs(pool.partitions.map(_.occupiedAmountMinor)).contains(pool.occupiedAmountMinor) &&
    safeSumLongs(pool.partitions.map(_.reservedAmountMinor)).contains(pool.reservedAmountMinor)
  }

  def entriesMatchCounters(
      entries: Vector[CustodyEntryRow],
      occSlots: Long,
      resSlots: Long,
      occItems: Long,
      resItems: Long,
      occAmt: Long,
      resAmt: Long
  ): Boolean = {
    val occEntries = entries.filter(_.holdsMaterial)
    val resEntries = entries.filter(_.slotState == CustodySlotStateNames.Reserved)
    entries.forall(e => e.itemCount > 0L && e.amountMinor >= 0L) &&
    occEntries.size.toLong == occSlots &&
    resEntries.size.toLong == resSlots &&
    safeSumLongs(occEntries.map(_.itemCount)).contains(occItems) &&
    safeSumLongs(resEntries.map(_.itemCount)).contains(resItems) &&
    safeSumLongs(occEntries.map(_.amountMinor)).contains(occAmt) &&
    safeSumLongs(resEntries.map(_.amountMinor)).contains(resAmt)
  }

  def isPartitionWithinPool(pool: CustodyPoolView, part: CustodyPartitionRow): Boolean =
    partStructuralBoundsOk(pool, part) && partStructuralLeGlobalOk(pool, part)

  private def checkSinglePartitionStructural(
      pool: CustodyPoolView,
      part: CustodyPartitionRow
  ): Option[InvariantValidator.BreachDetail] = {
    val ok =
      isPartitionWithinPool(pool, part) &&
        entriesMatchCounters(
          pool.entries.filter(_.partitionId == part.partitionId),
          part.occupiedSlots,
          part.reservedSlots,
          part.occupiedItems,
          part.reservedItems,
          part.occupiedAmountMinor,
          part.reservedAmountMinor
        )
    if (ok) None
    else {
      val idJson = ReadSideJsonCodecs.jsonEscape(part.partitionId.value)
      Some(
        i11Breach(
          AggregateKind.CustodyPoolName,
          s"${pool.poolId.value}:${part.partitionId.value}",
          ReadSideMessages.FormulaI11PoolDualCaps,
          s"""{"partitionId":$idJson,"occSlots":${part.occupiedSlots},"resSlots":${part.reservedSlots},"maxSlots":${part.maxBatchSlots}}"""
        )
      )
    }
  }

  private def partStructuralBoundsOk(pool: CustodyPoolView, part: CustodyPartitionRow): Boolean =
    part.maxBatchSlots >= 1L &&
      part.maxTotalItems >= 1L &&
      part.maxBatchSlots <= pool.maxBatchSlots &&
      part.maxTotalItems <= pool.maxTotalItems &&
      nonNeg6(
        part.occupiedSlots,
        part.reservedSlots,
        part.occupiedItems,
        part.reservedItems,
        part.occupiedAmountMinor,
        part.reservedAmountMinor
      ) &&
      withinCap(part.occupiedSlots, part.reservedSlots, part.maxBatchSlots) &&
      withinCap(part.occupiedItems, part.reservedItems, part.maxTotalItems)

  private def partStructuralLeGlobalOk(pool: CustodyPoolView, part: CustodyPartitionRow): Boolean =
    part.occupiedSlots <= pool.occupiedSlots && part.reservedSlots <= pool.reservedSlots &&
      part.occupiedItems <= pool.occupiedItems && part.reservedItems <= pool.reservedItems &&
      part.occupiedAmountMinor <= pool.occupiedAmountMinor && part.reservedAmountMinor <= pool.reservedAmountMinor
}

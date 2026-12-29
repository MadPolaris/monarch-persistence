package net.imadz.monarch.persistence.custody

import net.imadz.monarch.domain._
import org.scalatest.funsuite.AnyFunSuite

final class BatchDispatchComparatorSpec extends AnyFunSuite {

  private val baseNow: Long = 10000L

  private def candidate(
      id: String,
      items: Long = 5L,
      priority: Long = 2L,
      deadline: Option[Long] = Some(20000L),
      affinity: Boolean = false,
      registeredAt: Long = 5000L
  ): BatchDispatchCandidate =
    BatchDispatchCandidate(
      processBatchId = ProcessBatchId(id),
      itemCount = items,
      priorityTier = priority,
      deadlineMillis = deadline,
      contextAffinity = affinity,
      registeredAtMillis = registeredAt
    )

  test("single-field perturbation table rejects every invalid comparator input with exact RejectCode (R-14)") {
    val validLhs = candidate(id = "pb-a")
    val validRhs = candidate(id = "pb-b")
    assert(BatchDispatchComparator.compare(validLhs, validRhs, baseNow) == Right(DispatchComparisonOutcome.LhsFirst))

    val cases: Vector[(String, BatchDispatchCandidate, BatchDispatchCandidate, Long, String)] = Vector(
      (
        "lhsProcessBatchIdEmpty",
        validLhs.copy(processBatchId = ProcessBatchId("")),
        validRhs,
        baseNow,
        CustodyPoolRejectCodes.ComparatorInvalidBatch
      ),
      (
        "lhsProcessBatchIdBlank",
        validLhs.copy(processBatchId = ProcessBatchId("   ")),
        validRhs,
        baseNow,
        CustodyPoolRejectCodes.ComparatorInvalidBatch
      ),
      (
        "rhsProcessBatchIdBlank",
        validLhs,
        validRhs.copy(processBatchId = ProcessBatchId(" \t ")),
        baseNow,
        CustodyPoolRejectCodes.ComparatorInvalidBatch
      ),
      (
        "lhsItemCount=0",
        validLhs.copy(itemCount = 0L),
        validRhs,
        baseNow,
        CustodyPoolRejectCodes.ComparatorInvalidBatch
      ),
      (
        "lhsItemCount=-3",
        validLhs.copy(itemCount = -3L),
        validRhs,
        baseNow,
        CustodyPoolRejectCodes.ComparatorInvalidBatch
      ),
      (
        "rhsItemCount=0",
        validLhs,
        validRhs.copy(itemCount = 0L),
        baseNow,
        CustodyPoolRejectCodes.ComparatorInvalidBatch
      ),
      (
        "lhsPriorityTier=-1",
        validLhs.copy(priorityTier = -1L),
        validRhs,
        baseNow,
        CustodyPoolRejectCodes.ComparatorInvalidPriority
      ),
      (
        "rhsPriorityTier=-2",
        validLhs,
        validRhs.copy(priorityTier = -2L),
        baseNow,
        CustodyPoolRejectCodes.ComparatorInvalidPriority
      ),
      ("nowMillis=-1", validLhs, validRhs, -1L, CustodyPoolRejectCodes.ComparatorInvalidTimestamp),
      (
        "lhsRegisteredAt=-1",
        validLhs.copy(registeredAtMillis = -1L),
        validRhs,
        baseNow,
        CustodyPoolRejectCodes.ComparatorInvalidTimestamp
      ),
      (
        "rhsRegisteredAt=-1",
        validLhs,
        validRhs.copy(registeredAtMillis = -1L),
        baseNow,
        CustodyPoolRejectCodes.ComparatorInvalidTimestamp
      ),
      (
        "lhsClockSkew",
        validLhs.copy(registeredAtMillis = baseNow + 1L),
        validRhs,
        baseNow,
        CustodyPoolRejectCodes.ComparatorClockSkew
      ),
      (
        "rhsClockSkew",
        validLhs,
        validRhs.copy(registeredAtMillis = baseNow + 1L),
        baseNow,
        CustodyPoolRejectCodes.ComparatorClockSkew
      ),
      (
        "lhsNegDeadline",
        validLhs.copy(deadlineMillis = Some(-1L)),
        validRhs,
        baseNow,
        CustodyPoolRejectCodes.ComparatorInvalidTimestamp
      ),
      (
        "rhsNegDeadlineNoLhs",
        validLhs.copy(deadlineMillis = None),
        validRhs.copy(deadlineMillis = Some(-1L)),
        baseNow,
        CustodyPoolRejectCodes.ComparatorInvalidTimestamp
      ),
      (
        "rhsNegDeadlineWithLhs",
        validLhs.copy(deadlineMillis = Some(15000L)),
        validRhs.copy(deadlineMillis = Some(-5L)),
        baseNow,
        CustodyPoolRejectCodes.ComparatorInvalidTimestamp
      )
    )

    cases.foreach { case (label, l, r, now, expectedCode) =>
      assert(
        BatchDispatchComparator.compare(l, r, now) == Left(RejectCode(RejectDisposition.Harmless, expectedCode)),
        s"Perturbation '$label' failed"
      )
    }
  }

  test("strict 5-level total ordering: priority > deadline > affinity > wait FIFO > canonical ID") {
    val base = candidate(id = "pb-050", priority = 5L, deadline = Some(30000L), affinity = false, registeredAt = 4000L)

    // Level 1: Priority tier dominates tighter deadline, affinity, and earlier registration
    val highPrio = base.copy(
      processBatchId = ProcessBatchId("pb-999"),
      priorityTier = 6L,
      deadlineMillis = None,
      contextAffinity = false,
      registeredAtMillis = 9000L
    )
    val lowPrio = base.copy(
      processBatchId = ProcessBatchId("pb-001"),
      priorityTier = 5L,
      deadlineMillis = Some(10001L),
      contextAffinity = true,
      registeredAtMillis = 100L
    )
    assert(BatchDispatchComparator.compare(highPrio, lowPrio, baseNow) == Right(DispatchComparisonOutcome.LhsFirst))
    assert(BatchDispatchComparator.compare(lowPrio, highPrio, baseNow) == Right(DispatchComparisonOutcome.RhsFirst))

    // Level 2: Deadline presence & tighter slack dominate affinity & wait FIFO
    val withDl = base.copy(
      processBatchId = ProcessBatchId("pb-900"),
      deadlineMillis = Some(50000L),
      contextAffinity = false,
      registeredAtMillis = 9500L
    )
    val noDl = base.copy(
      processBatchId = ProcessBatchId("pb-001"),
      deadlineMillis = None,
      contextAffinity = true,
      registeredAtMillis = 100L
    )
    assert(BatchDispatchComparator.compare(withDl, noDl, baseNow) == Right(DispatchComparisonOutcome.LhsFirst))
    assert(BatchDispatchComparator.compare(noDl, withDl, baseNow) == Right(DispatchComparisonOutcome.RhsFirst))

    val tighterDl = base.copy(deadlineMillis = Some(15000L))
    val looserDl = base.copy(deadlineMillis = Some(25000L))
    assert(BatchDispatchComparator.compare(tighterDl, looserDl, baseNow) == Right(DispatchComparisonOutcome.LhsFirst))
    assert(BatchDispatchComparator.compare(looserDl, tighterDl, baseNow) == Right(DispatchComparisonOutcome.RhsFirst))

    // Level 3: Context affinity dominates wait FIFO & ID
    val affYes =
      base.copy(processBatchId = ProcessBatchId("pb-900"), contextAffinity = true, registeredAtMillis = 9000L)
    val affNo = base.copy(processBatchId = ProcessBatchId("pb-001"), contextAffinity = false, registeredAtMillis = 100L)
    assert(BatchDispatchComparator.compare(affYes, affNo, baseNow) == Right(DispatchComparisonOutcome.LhsFirst))
    assert(BatchDispatchComparator.compare(affNo, affYes, baseNow) == Right(DispatchComparisonOutcome.RhsFirst))

    // Level 4: Wait FIFO (earlier registeredAtMillis = longer wait) dominates canonical ID
    val waitedLonger = base.copy(processBatchId = ProcessBatchId("pb-900"), registeredAtMillis = 2000L)
    val waitedShorter = base.copy(processBatchId = ProcessBatchId("pb-001"), registeredAtMillis = 8000L)
    assert(
      BatchDispatchComparator.compare(waitedLonger, waitedShorter, baseNow) == Right(DispatchComparisonOutcome.LhsFirst)
    )
    assert(
      BatchDispatchComparator.compare(waitedShorter, waitedLonger, baseNow) == Right(DispatchComparisonOutcome.RhsFirst)
    )

    // Level 5: Canonical ProcessBatchId tie-breaker & reflexivity
    val idSmall = base.copy(processBatchId = ProcessBatchId("pb-010"))
    val idLarge = base.copy(processBatchId = ProcessBatchId("pb-020"))
    assert(BatchDispatchComparator.compare(idSmall, idLarge, baseNow) == Right(DispatchComparisonOutcome.LhsFirst))
    assert(BatchDispatchComparator.compare(idLarge, idSmall, baseNow) == Right(DispatchComparisonOutcome.RhsFirst))
    assert(BatchDispatchComparator.compare(idSmall, idSmall, baseNow) == Right(DispatchComparisonOutcome.Equal))
  }

  test("sortCandidates produces deterministic total order and fails closed on invalid input") {
    val c1 = candidate(id = "pb-1", priority = 10L, deadline = None, affinity = false, registeredAt = 9000L)
    val c2 = candidate(id = "pb-2", priority = 5L, deadline = Some(12000L), affinity = false, registeredAt = 8000L)
    val c3 = candidate(id = "pb-3", priority = 5L, deadline = Some(12000L), affinity = true, registeredAt = 8000L)
    val c4 = candidate(id = "pb-4", priority = 5L, deadline = None, affinity = false, registeredAt = 1000L)
    val c5 = candidate(id = "pb-5", priority = 5L, deadline = None, affinity = false, registeredAt = 3000L)

    val unsorted = Vector(c5, c2, c4, c1, c3)
    val expected = Vector(c1, c3, c2, c4, c5)
    assert(BatchDispatchComparator.sortCandidates(Vector.empty, baseNow) == Right(Vector.empty))
    assert(BatchDispatchComparator.sortCandidates(Vector(c1), baseNow) == Right(Vector(c1)))
    assert(BatchDispatchComparator.sortCandidates(unsorted, baseNow) == Right(expected))
    assert(BatchDispatchComparator.sortCandidates(unsorted.reverse, baseNow) == Right(expected))

    // Verify transitivity and antisymmetry over all pairs in expected
    for {
      i <- expected.indices
      j <- expected.indices
    } {
      val res = BatchDispatchComparator.compare(expected(i), expected(j), baseNow)
      val want =
        if (i < j) DispatchComparisonOutcome.LhsFirst
        else if (i > j) DispatchComparisonOutcome.RhsFirst
        else DispatchComparisonOutcome.Equal
      assert(res == Right(want))
    }

    // Fail-closed validation in sortCandidates
    assert(
      BatchDispatchComparator.sortCandidates(Vector(c1), -5L) ==
        Left(RejectCode(RejectDisposition.Harmless, CustodyPoolRejectCodes.ComparatorInvalidTimestamp))
    )
    assert(
      BatchDispatchComparator.sortCandidates(Vector(c1, c2.copy(processBatchId = ProcessBatchId("  "))), baseNow) ==
        Left(RejectCode(RejectDisposition.Harmless, CustodyPoolRejectCodes.ComparatorInvalidBatch))
    )
    assert(
      BatchDispatchComparator.sortCandidates(Vector(c1, c2.copy(itemCount = 0L)), baseNow) ==
        Left(RejectCode(RejectDisposition.Harmless, CustodyPoolRejectCodes.ComparatorInvalidBatch))
    )
    assert(
      BatchDispatchComparator.sortCandidates(Vector(c1, c2.copy(priorityTier = -1L)), baseNow) ==
        Left(RejectCode(RejectDisposition.Harmless, CustodyPoolRejectCodes.ComparatorInvalidPriority))
    )
    assert(
      BatchDispatchComparator.sortCandidates(Vector(c1, c2.copy(registeredAtMillis = -1L)), baseNow) ==
        Left(RejectCode(RejectDisposition.Harmless, CustodyPoolRejectCodes.ComparatorInvalidTimestamp))
    )
    assert(
      BatchDispatchComparator.sortCandidates(Vector(c1, c2.copy(registeredAtMillis = baseNow + 10L)), baseNow) ==
        Left(RejectCode(RejectDisposition.Harmless, CustodyPoolRejectCodes.ComparatorClockSkew))
    )
    assert(
      BatchDispatchComparator.sortCandidates(Vector(c1, c2.copy(deadlineMillis = Some(-2L))), baseNow) ==
        Left(RejectCode(RejectDisposition.Harmless, CustodyPoolRejectCodes.ComparatorInvalidTimestamp))
    )
  }
}
